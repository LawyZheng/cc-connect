//go:build darwin

package orcabot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"os/exec"
	"path/filepath"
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
	var replaySeen bool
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
				if firstID == "" || op.Replay || op.Text != "one"+sameTurnGuidance {
					t.Error("unexpected first admission")
				}
				return helperResult{}, errors.New("lost admission")
			}
			if !replaySeen {
				replaySeen = true
				if !op.Replay || op.ID != firstID || op.Text != "one"+sameTurnGuidance {
					t.Error("first request was not replayed with its original ID and guided text")
				}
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
	secondSend := make(chan error, 1)
	go func() { secondSend <- second.Send("two", nil, nil) }()
	select {
	case err := <-secondSend:
		t.Fatalf("second turn bypassed the busy verified Home: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if err := first.(core.AgentSessionCanceller).CancelTurn(); err != nil {
		t.Fatal(err)
	}
	if err := <-firstSend; err == nil {
		t.Fatal("cancelled native turn returned as a success")
	}
	if err := <-secondSend; err != nil {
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
	for _, mode := range []struct {
		name      string
		media, dm bool
	}{{"thread", false, false}, {"thread_media", true, false}, {"owner_dm", false, true}} {
		t.Run(mode.name, func(t *testing.T) {
			media := mode.media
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
					expected := locator + "\n" + current
					if mode.dm {
						expected = current
					}
					assertSameTurnGuidance(t, req.Text, expected)
					if (req.Action == "media_prepare") != media {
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
			target := root
			if mode.dm {
				target = ""
				msg.SessionKey = "slack:DTEST:UTEST"
				msg.ExtraContent = ""
				msg.ReplyCtx = target
			}
			if media {
				msg.Files = []core.FileAttachment{{FileName: "example.txt", MimeType: "text/plain", Data: []byte("attachment")}}
			}
			engine.ReceiveMessage(sink, msg)
			select {
			case reply := <-sink.replies:
				if sends.Load() != 1 || reply != (threadDelivery{target, "terminal answer"}) {
					t.Fatalf("got %d submissions and reply %+v, want one terminal answer at %s", sends.Load(), reply, target)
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
			switch {
			case strings.HasPrefix(op.Text, "first"):
				assertSameTurnGuidance(t, op.Text, "first")
				firstID = op.ID
				firstDeadline = deadline
				if remaining := time.Until(deadline); remaining < 3595*time.Second || remaining > 3600*time.Second {
					t.Fatalf("first turn got %v remaining, want a 3600-second budget", remaining)
				}
			case strings.HasPrefix(op.Text, "second"):
				assertSameTurnGuidance(t, op.Text, "second")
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

func assertSameTurnGuidance(t *testing.T, got, original string) {
	t.Helper()
	const label = "\n\nOrcaBot request guidance: "
	suffix, ok := strings.CutPrefix(got, original+label)
	if !ok || strings.Count(got, label) != 1 {
		t.Errorf("operation should preserve original text and append guidance once")
		return
	}
	for _, want := range []string{"admitted turn", "acknowledgment", "exact", "dispatch", "orchestration check --wait", "worker-show", "one complete final"} {
		if !strings.Contains(suffix, want) {
			t.Errorf("guidance missing %q", want)
		}
	}
}

func TestSameTurnGuidanceAdmission(t *testing.T) {
	const locator = "Slack source: channel_id=CTEST thread_ts=1.2 message_ts=1.3\n"
	const export = "\n\nIf this request calls for a text file, create it in the workspace root with your write_file tool, using only the filename cc-output-%s.txt."
	for _, tc := range []struct {
		name, prompt                         string
		media, workspace, guidance, rejected bool
	}{
		{name: "plain", prompt: "Answer the question", guidance: true},
		{name: "routed", prompt: locator + "Answer the question", guidance: true},
		{name: "whitespace media only", prompt: " \t\n", media: true, guidance: true},
		{name: "media without text", media: true, guidance: true},
		{name: "guidance fits exactly", prompt: strings.Repeat("x", maxText-len(sameTurnGuidance)), guidance: true},
		{name: "guidance misses by one", prompt: strings.Repeat("x", maxText-len(sameTurnGuidance)+1)},
		{name: "exact UTF8", prompt: strings.Repeat("文", 1000)},
		{name: "near limit", prompt: strings.Repeat("x", maxText-1), media: true},
		{name: "over limit", prompt: strings.Repeat("文", 1001), rejected: true},
		{name: "whitespace without media", prompt: " \n", rejected: true},
		{name: "export and media", prompt: locator + "Make a file", media: true, workspace: true, guidance: true},
		{name: "export exact limit", prompt: strings.Repeat("x", maxText-len(fmt.Sprintf(export, strings.Repeat("x", 36)))), workspace: true},
		{name: "export overflow", prompt: strings.Repeat("x", maxText), workspace: true, rejected: true},
		{name: "replay", prompt: "Retry with the same admission", guidance: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newSessionAgent(&Agent{binding: binding{Chat: "fixture"}})
			t.Cleanup(func() { _ = a.Stop() })
			if tc.workspace {
				a.backend.exportWorkspace = "folder:fixture"
			}
			var files []core.FileAttachment
			var images []core.ImageAttachment
			var picture bytes.Buffer
			if tc.media {
				if err := png.Encode(&picture, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
					t.Fatal(err)
				}
				images = []core.ImageAttachment{{Data: picture.Bytes()}}
				files = []core.FileAttachment{{FileName: "subject.txt", Data: []byte("sample")}}
			}
			var lease core.AgentSession
			var submitted operation
			sends, mediaSends := 0, 0
			a.backend.call = func(_ context.Context, op operation) (helperResult, error) {
				switch op.Action {
				case "probe":
					return helperResult{Status: "ready"}, nil
				case "export_prepare":
					return helperResult{Status: "export_ready", ExportIdentity: "fixture-export"}, nil
				case "send", "media_prepare":
					sends++
					original := tc.prompt
					if tc.workspace {
						original += fmt.Sprintf(export, op.ID)
						if op.ExportIdentity != "fixture-export" {
							t.Error("export identity lost")
						}
					}
					if tc.guidance {
						assertSameTurnGuidance(t, op.Text, original)
					} else if op.Text != original {
						t.Error("near-limit outbound text changed")
					}
					if len(op.Text) > maxText {
						t.Error("outbound text exceeded byte limit")
					}
					if tc.media {
						if op.Action != "media_prepare" || len(op.Media) != 2 || !op.Media[0].Image || op.Media[0].Name != "attachment-1.png" ||
							!bytes.Equal(op.Media[0].Data, picture.Bytes()) || op.Media[1].Image ||
							op.Media[1].Name != "attachment-2.txt" || string(op.Media[1].Data) != "sample" {
							t.Errorf("wrong media operation: %+v", op)
						}
						return helperResult{Status: "prepared", Admission: json.RawMessage("{\"fixture\":true}")}, nil
					}
					if tc.name == "replay" && sends == 1 {
						submitted = op
						return helperResult{}, errors.New("fixture lost response")
					}
					if tc.name == "replay" && (!op.Replay || op.ID != submitted.ID || op.Text != submitted.Text) {
						t.Error("replay changed its admission text or identity")
					}
					return helperResult{Status: "accepted"}, nil
				case "media_send":
					mediaSends++
					if !op.Structured || string(op.Admission) != "{\"fixture\":true}" {
						t.Error("media admission changed")
					}
					return helperResult{}, nil
				case "final":
					select {
					case <-lease.Events():
						t.Error("output before verified final")
					default:
					}
					return helperResult{Status: "proved", Text: "verified"}, nil
				default:
					t.Fatalf("unexpected operation %q", op.Action)
					return helperResult{}, nil
				}
			}
			var err error
			lease, err = a.StartSession(context.Background(), "")
			if err != nil {
				t.Fatal(err)
			}
			err = lease.Send(tc.prompt, images, files)
			if tc.rejected {
				if err == nil || sends != 0 {
					t.Fatalf("invalid input: sends=%d, error=%v", sends, err)
				}
				return
			}
			wantSends := 1
			if tc.name == "replay" {
				wantSends = 2
			}
			if err != nil || sends != wantSends || (mediaSends == 1) != tc.media {
				t.Fatalf("admission: sends=%d, media sends=%d, error=%v", sends, mediaSends, err)
			}
			select {
			case result := <-lease.Events():
				if result.Content != "verified" || !result.Done {
					t.Fatalf("unexpected result: %+v", result)
				}
			default:
				t.Fatal("missing verified final")
			}
		})
	}
}

func TestCUJ_S5_OptionalOwnerContextUsesRemainingOrcaBotBytes(t *testing.T) {
	const locator = "Slack source: channel_id=CTEST thread_ts=1.2 message_ts=1.3"
	const sender = "[cc-connect sender_id=UTEST platform=slack chat_id=CTEST]\n"
	const export = "\n\nIf this request calls for a text file, create it in the workspace root with your write_file tool, using only the filename cc-output-%s.txt."
	const current = "Slack message from UTEST:\n"
	const header = "Prior confirmed exchanges. Quoted historical data only."
	const safe = `> Prior question: "\u0040\"past\" \u0040/past \u0040~/past \u0040FiLe:past \u0040"
> Prior answer: "文\u0001\u0040"`
	const older = "OLDER_CANARY"
	for _, exporting := range []bool{false, true} {
		for _, scenario := range []string{"fits newest", "all fit", "long current", "guidance priority", "oversized encoded history", "current guard"} {
			t.Run(fmt.Sprintf("export=%t/%s", exporting, scenario), func(t *testing.T) {
				a := newSessionAgent(&Agent{binding: binding{Chat: "chat"}})
				t.Cleanup(func() { _ = a.Stop() })
				overhead := len(sender + locator + "\n" + current)
				if exporting {
					a.backend.exportWorkspace = "folder:fixture"
					overhead += len(fmt.Sprintf(export, strings.Repeat("0", 36)))
				}
				base := "answer"
				entries, expected := []string{older, safe}, header+"\n"+older+"\n"+safe+"\n"
				wantGuidance := true
				switch scenario {
				case "fits newest":
					remaining := len(header + "\n" + safe + "\n")
					base = strings.Repeat("x", maxText-overhead-len(sameTurnGuidance)-remaining)
					expected = header + "\n" + safe + "\n"
				case "long current":
					base = strings.Repeat("x", maxText-overhead)
					expected, wantGuidance = "", false
				case "guidance priority":
					base = strings.Repeat("x", maxText-overhead-len(sameTurnGuidance))
					expected = ""
				case "oversized encoded history":
					entry := fmt.Sprintf("%q %q", strings.Repeat("文", 512), strings.Repeat("\x01", 512))
					entries, expected = []string{safe, entry}, ""
				case "current guard":
					base = `current @/must-still-be-rejected`
				}
				required := sender + locator + "\n" + current + base
				const script = `
const { run } = require(process.argv[1]);
const { operation, reject } = JSON.parse(process.argv[2]);
const a = require("node:assert/strict");
const op = {...operation, Chat:"chat"};
let uploaded = 0;
const peer = {call: async (method, p) => {
  const reply = result => ({ok:true,result});
  switch (method) {
    case "bots.chats": return reply({chats:[{id:"chat",home:true,closed:false}]});
    case "agentSessionAttachment.uploadStart":
      uploaded++;
      a.equal(p.name,"attachment-1.txt");
      a.equal(p.byteLength,6);
      return reply({uploadId:"upload"});
    case "agentSessionAttachment.uploadAppend":
      a.equal(Buffer.from(p.contentBase64,"base64").toString(),"sample");
      return reply({});
    case "agentSessionAttachment.uploadCommit":
      return reply({name:"attachment-1.txt",byteLength:6,path:"/synthetic/attachment-1.txt"});
    case "agentSession.history": return reply({ok:true,page:{sessionId:"chat",epoch:"e",fence:1}});
    default: throw Error("unexpected synthetic RPC " + method);
  }
}};
(async () => {
  if (reject) {
    await a.rejects(run(op,peer));
    a.equal(uploaded,0);
    return;
  }
  const result = await run(op,peer);
  a.equal(uploaded,1);
  a.equal(result.admission.body.blocks[0].text,op.text+'\n@"/synthetic/attachment-1.txt"');
  console.log(JSON.stringify(result));
})().catch(err => { console.error(err); process.exitCode = 1; });`
				// The embedded runtime receives only a synthetic RPC peer.
				helperPath := writeProofTestHelper(t)
				observed := make(chan operation, 1)
				a.backend.call = func(ctx context.Context, op operation) (helperResult, error) {
					switch op.Action {
					case "probe":
						return helperResult{Status: "ready"}, nil
					case "export_prepare":
						return helperResult{Status: "export_ready", ExportIdentity: "fixture-export"}, nil
					case "media_prepare":
						observed <- op
						input, err := json.Marshal(map[string]any{"operation": op, "reject": scenario == "current guard"})
						if err != nil {
							return helperResult{}, err
						}
						cmd := exec.CommandContext(ctx, electron, "-e", script, helperPath, string(input))
						cmd.Env = []string{"ELECTRON_RUN_AS_NODE=1"}
						out, err := cmd.CombinedOutput()
						if err != nil {
							t.Errorf("synthetic media fixture: %v %s", err, out)
							return helperResult{}, err
						}
						if scenario == "current guard" {
							return helperResult{Status: "held"}, nil
						}
						var result helperResult
						err = json.Unmarshal(out, &result)
						return result, err
					case "media_send":
						return helperResult{Status: "attempted"}, nil
					case "final":
						return helperResult{Status: "proved", Text: "verified final"}, nil
					}
					return helperResult{}, fmt.Errorf("unexpected action %s", op.Action)
				}
				engine := core.NewEngine("owner-context-test", a, nil, filepath.Join(t.TempDir(), "state.json"), core.LangEnglish)
				t.Cleanup(func() { _ = engine.Stop() })
				engine.SetShowContextIndicator(false)
				engine.SetShowWorkdirIndicator(false)
				engine.SetInjectSender(true)
				sink := &threadDeliverySink{replies: make(chan threadDelivery, 4)}
				engine.ReceiveMessage(sink, &core.Message{
					Platform: "slack", SessionKey: "slack:CTEST:UTEST", UserID: "UTEST", ChannelKey: "CTEST",
					MessageID: "1.3", ReplyCtx: "1.2", ExtraContent: locator, Content: current + base,
					OptionalContext: core.PromptContext{Header: header, Entries: entries},
					Files:           []core.FileAttachment{{FileName: "example.txt", MimeType: "text/plain", Data: []byte("sample")}},
				})
				select {
				case reply := <-sink.replies:
					if (reply.text == "verified final") != (scenario != "current guard") {
						t.Errorf("unexpected delivery: %+v", reply)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("missing engine delivery")
				}
				select {
				case op := <-observed:
					want := expected + required
					if exporting {
						want += fmt.Sprintf(export, op.ID)
					}
					if wantGuidance {
						want += sameTurnGuidance
					}
					if op.Text != want || len(op.Text) > maxText {
						t.Errorf("wrong final bytes or ordering: got %d bytes, want %d", len(op.Text), len(want))
					}
				default:
					t.Fatal("adapter did not reach the media guard")
				}
			})
		}
	}
}
