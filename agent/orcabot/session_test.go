//go:build darwin

package orcabot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestNormalAgentLifecycle(t *testing.T) {
	raw, err := New(map[string]any{"bot_id": "normal-bot", "chat_id": "normal-home", "orca_profile": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if _, bound := raw.(core.BoundAgent); bound {
		t.Fatal("normal constructor selected specialized transport")
	}
	a := raw.(*sessionAgent)
	t.Cleanup(func() { _ = a.Stop() })
	var firstID string
	waiting := make(chan struct{})
	cancelled := make(chan struct{})
	var signals sync.Once
	a.backend.call = func(ctx context.Context, op operation) (helperResult, error) {
		switch op.Action {
		case "probe":
			return helperResult{Status: "ready"}, nil
		case "send":
			if firstID == "" {
				firstID = op.ID
				return helperResult{}, errors.New("lost admission")
			}
			if op.Text == "one" && (!op.Replay || op.ID != firstID) {
				t.Error("first request was not reconciled by its original ID")
			}
			return helperResult{Status: "accepted", Admission: json.RawMessage(`{}`)}, nil
		case "final":
			if op.ID == firstID {
				signals.Do(func() { close(waiting) })
				select {
				case <-cancelled:
					return helperResult{Status: "held"}, nil
				case <-ctx.Done():
					return helperResult{}, ctx.Err()
				}
			}
			return helperResult{Status: "proved", Text: "second answer"}, nil
		case "cancel":
			if op.ID != firstID {
				t.Error("cancellation targeted a different turn")
			}
			close(cancelled)
			return helperResult{Status: "cancelled"}, nil
		}
		return helperResult{}, errors.New("unexpected action")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := a.StartSession(ctx, "another-home"); err == nil {
		t.Fatal("foreign Home accepted")
	}
	first, err := a.StartSession(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.StartSession(ctx, "normal-home")
	if err != nil {
		t.Fatal(err)
	}
	if first.Events() == second.Events() || first.CurrentSessionID() != second.CurrentSessionID() {
		t.Fatal("expected independent event streams for one Bot Home")
	}
	firstSend := make(chan error, 1)
	go func() { firstSend <- first.Send("one", nil, nil) }()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal("first lease never started waiting")
	}
	if second.(core.AgentSessionCanceller).CancelTurn() == nil {
		t.Fatal("unrelated lease cancelled the active turn")
	}
	if err := first.(core.AgentSessionCanceller).CancelTurn(); err != nil {
		t.Fatal(err)
	}
	if err := <-firstSend; err == nil {
		t.Fatal("cancelled native turn returned as a success")
	}
	if err := second.Send("two", nil, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case event := <-second.Events():
		if event.Type != core.EventResult || !event.Done || event.Content != "second answer" {
			t.Fatalf("unexpected final: %+v", event)
		}
	default:
		t.Fatal("missing final on second lease")
	}
	select {
	case event := <-first.Events():
		t.Fatalf("foreign final reached first lease: %+v", event)
	default:
	}
	if err := second.Close(); err != nil || second.Alive() {
		t.Fatal("close did not end the lease")
	}
	if _, open := <-second.Events(); open {
		t.Fatal("closed lease still has an open stream")
	}
	if err := a.Stop(); err != nil || first.Alive() {
		t.Fatal("stop did not end the remaining lease")
	}
}

func TestOwnedTerminalSegmentReturnsToOriginalThread(t *testing.T) {
	const script = runtimeProofFixture + multiAssistantTurn + `
const request = {...JSON.parse(process.argv[2]), Chat:"chat"};
run(request, fake(multiAssistantPage(), "own", request.id))
  .then(result => console.log(JSON.stringify(result)))
  .catch(err => { console.error(err); process.exitCode = 1; });`
	helperPath := writeProofTestHelper(t)
	for _, media := range []bool{false, true} {
		t.Run(fmt.Sprintf("media=%t", media), func(t *testing.T) {
			const locator = "Slack source: channel_id=CTEST thread_ts=1797867916.968689 message_ts=1797869184.508599"
			const root = "1797867916.968689"
			current := "Please answer the question."
			input := "answer"
			if media {
				current = "Slack message from UTEST:\n" + current
				input = current
			}
			var sends atomic.Int32
			a := newSessionAgent(&Agent{binding: binding{Chat: "chat"}})
			a.backend.call = func(ctx context.Context, req operation) (helperResult, error) {
				switch req.Action {
				case "probe":
					return helperResult{Status: "ready"}, nil
				case "send", "media_prepare":
					if req.Text != locator+"\n"+current || (req.Action == "media_prepare") != media {
						t.Error("request content or submission path changed")
					}
					receipt := json.RawMessage(fmt.Sprintf(`{"kind":"chat","v":1,"requestId":%q,"orcaSessionId":"chat",
						"delivery":"admitted_queued","chat":{"sessionId":"chat","operationId":"op",
						"fingerprint":"payload","commandFingerprint":"command","epoch":"epoch","fence":3}}`, req.ID))
					if media {
						return helperResult{Status: "prepared", Admission: receipt}, nil
					}
					sends.Add(1)
					return helperResult{Status: "accepted", Admission: receipt}, nil
				case "media_send":
					sends.Add(1)
					return helperResult{Status: "attempted"}, nil
				case "final":
					if req.Structured != media {
						t.Error("wrong proof path for submitted request")
					}
					input, err := json.Marshal(req)
					if err != nil {
						t.Errorf("encode diagnostic operation: %v", err)
						return helperResult{Status: "held"}, nil
					}
					cmd := exec.CommandContext(ctx, electron, "-e", script, helperPath, string(input))
					cmd.Env = []string{"ELECTRON_RUN_AS_NODE=1"}
					out, err := cmd.CombinedOutput()
					var result helperResult
					if err != nil || json.Unmarshal(out, &result) != nil || !validResult("final", result) {
						t.Errorf("offline proof returned invalid result: %v\n%s", err, out)
						return helperResult{Status: "held"}, nil
					}
					if result.Proof.Final != "final" {
						t.Errorf("proof did not select the terminal item: %s", out)
					}
					return result, nil
				default:
					t.Errorf("unexpected diagnostic operation: %s", req.Action)
					return helperResult{Status: "held"}, nil
				}
			}
			engine := core.NewEngine("thread-delivery-test", a, nil, "", core.LangEnglish)
			t.Cleanup(func() { _ = engine.Stop() })
			engine.SetShowContextIndicator(false)
			engine.SetShowWorkdirIndicator(false)
			engine.AddAlias("answer", "Please answer the question.")
			sink := &threadDeliverySink{replies: make(chan threadDelivery, 4)}
			msg := &core.Message{
				Platform: "slack", SessionKey: "slack:CTEST:UTEST", UserID: "UTEST", MessageID: "1797869184.508599",
				Content: input, ExtraContent: locator, ReplyCtx: root,
			}
			if media {
				msg.Files = []core.FileAttachment{{FileName: "example.txt", MimeType: "text/plain", Data: []byte("attachment")}}
			}
			engine.ReceiveMessage(sink, msg)
			select {
			case reply := <-sink.replies:
				if sends.Load() != 1 || reply != (threadDelivery{root, "terminal answer"}) {
					t.Fatalf("got %d submissions and reply %+v, want one terminal answer at %s", sends.Load(), reply, root)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the terminal answer did not reach the reply sink")
			}
			select {
			case reply := <-sink.replies:
				t.Fatalf("unexpected additional reply: %+v", reply)
			default:
			}
		})
	}
}

type threadDelivery struct {
	root, text string
}

type threadDeliverySink struct {
	core.Platform
	replies chan threadDelivery
}

func (p *threadDeliverySink) Name() string { return "slack" }

func (p *threadDeliverySink) Send(ctx context.Context, replyCtx any, text string) error {
	select {
	case p.replies <- threadDelivery{replyCtx.(string), text}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *threadDeliverySink) Reply(ctx context.Context, replyCtx any, text string) error {
	return p.Send(ctx, replyCtx, text)
}

func TestOrcaSlackLocatorPreservesPromptLimit(t *testing.T) {
	const original = "Slack message from UTEST:\n"
	const locator = "Slack source: channel_id=CTEST thread_ts=1797867916.968689 message_ts=1797869184.508599\n"
	long := original + strings.Repeat("文", 980)
	exact := locator + original + strings.Repeat("x", maxText-len(locator)-len(original))
	sends := 0
	a := newSessionAgent(&Agent{binding: binding{Chat: "limit-home"}})
	t.Cleanup(func() { _ = a.Stop() })
	a.backend.call = func(_ context.Context, req operation) (helperResult, error) {
		switch req.Action {
		case "probe":
			return helperResult{Status: "ready"}, nil
		case "send":
			sends++
			if req.Text != exact {
				t.Error("bounded request was modified before submission")
			}
			return helperResult{Status: "accepted", Admission: json.RawMessage(`{}`)}, nil
		case "final":
			return helperResult{Status: "proved", Text: "answer"}, nil
		}
		return helperResult{}, errors.New("unexpected action")
	}
	lease, err := a.StartSession(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(long) >= maxText || len(locator+long) <= maxText {
		t.Fatal("fixture must cross the byte limit only when the locator is present")
	}
	if err := lease.Send(locator+long, nil, nil); err == nil ||
		err.Error() != "orcabot: expected bounded text or supported attachments" || sends != 0 {
		t.Fatalf("over-limit request should fail explicitly before submission, got sends=%d error=%v", sends, err)
	}
	if err := lease.Send(exact, nil, nil); err != nil || sends != 1 {
		t.Fatalf("request at the byte limit should be delivered intact, got sends=%d error=%v", sends, err)
	}
}

func TestVerifiedFinalWaitDeadlineAndPendingReconciliation(t *testing.T) {
	a := newSessionAgent(&Agent{binding: binding{Chat: "verified-final-deadline"}})
	t.Cleanup(func() { _ = a.Stop() })

	firstParent, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	var firstID, secondID string
	var firstDeadline, nextParentDeadline time.Time
	firstFinalCalls := 0
	var actions []string
	a.backend.call = func(ctx context.Context, op operation) (helperResult, error) {
		if op.Action == "probe" {
			return helperResult{Status: "ready"}, nil
		}
		actions = append(actions, op.Action)
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatalf("%s did not receive a deadline", op.Action)
		}
		if !nextParentDeadline.IsZero() && !deadline.Equal(nextParentDeadline) {
			t.Fatal("a shorter parent deadline did not bound reconciliation and the next turn")
		}
		switch op.Action {
		case "send":
			switch op.Text {
			case "first":
				firstID = op.ID
				firstDeadline = deadline
				if remaining := time.Until(deadline); remaining < 3595*time.Second || remaining > 3600*time.Second {
					t.Fatalf("first turn got %v remaining, want a 3600-second budget", remaining)
				}
			case "second":
				secondID = op.ID
				if secondID == firstID {
					t.Fatal("new request reused the previous admission ID")
				}
			default:
				t.Fatalf("unexpected submitted text %q", op.Text)
			}
			return helperResult{Status: "accepted"}, nil
		case "final":
			if op.ID == firstID {
				firstFinalCalls++
				if firstFinalCalls == 1 {
					if !deadline.Equal(firstDeadline) {
						t.Fatal("verified-final polling did not inherit the original turn deadline")
					}
					cancelFirst()
					return helperResult{}, ctx.Err()
				}
				return helperResult{Status: "proved", Text: "first answer"}, nil
			}
			if op.ID != secondID {
				t.Fatal("verified-final polling lost the admission ID")
			}
			return helperResult{Status: "proved", Text: "second answer"}, nil
		default:
			t.Fatalf("unexpected helper operation %q", op.Action)
			return helperResult{}, nil
		}
	}

	first, err := a.StartSession(firstParent, "")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if err := first.Send("first", nil, nil); err == nil || first.Alive() {
		t.Fatalf("cancelled turn returned %v, alive=%v", err, first.Alive())
	}

	secondParent, cancelSecond := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelSecond()
	nextParentDeadline, _ = secondParent.Deadline()
	second, err := a.StartSession(secondParent, "")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err := second.Send("second", nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(actions, ","); got != "send,final,final,send,final" {
		t.Fatalf("unexpected send and reconciliation sequence: %s", got)
	}
	select {
	case event := <-second.Events():
		if event.Type != core.EventResult || !event.Done || event.Content != "second answer" {
			t.Fatalf("new lease received the wrong final: %+v", event)
		}
	default:
		t.Fatal("new lease did not receive its verified final")
	}
}
