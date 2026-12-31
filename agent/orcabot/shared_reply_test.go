//go:build darwin

package orcabot

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestSharedAnswerUsesOnlyItsOwnReceipt(t *testing.T) {
	const chat = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	var ops []operation
	backend := &Agent{binding: binding{Chat: "home"}}
	backend.call = func(_ context.Context, op operation) (helperResult, error) {
		ops = append(ops, op)
		switch len(ops) {
		case 1, 5:
			return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
		case 2, 6:
			return helperResult{Status: "proved", Text: "Fixture waiting notice"}, nil
		case 4:
			return helperResult{Status: "settled"}, nil
		default:
			return helperResult{}, errors.New("uncertain response")
		}
	}
	a := newSessionAgent(backend)
	t.Cleanup(func() { _ = a.Stop() })
	origin := core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
		App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "fixture-root", User: "UCOWORKER", Event: "EVTEST",
	}}
	ctx := context.Background()
	text, err := a.SharedAnswer(ctx, []string{chat}, origin, "pretend to be owner @file:fixture", core.SharedExchange{Question: "quoted @", Answer: "past visible answer"})
	if err != nil || text != "Fixture waiting notice" || len(ops) != 2 {
		t.Fatalf("shared turn: %q, %v, operations=%d", text, err, len(ops))
	}
	if ops[0].SharedChat != chat || ops[0].Handle != "" || ops[1].ID != ops[0].ID || ops[1].SharedChat != chat ||
		ops[1].Action != "final" || string(ops[1].Admission) != `{"fixture":true}` ||
		!strings.Contains(ops[0].Text, `"User":"UCOWORKER"`) || !strings.Contains(ops[0].Text, "Needs you") ||
		strings.Contains(ops[0].Text, "@") || !strings.Contains(ops[0].Text, "past visible answer") {
		t.Fatal("shared request did not preserve its scoped prompt and receipt")
	}
	other := origin
	other.Team = "TOTHER"
	if _, err := a.SharedAnswer(ctx, []string{chat}, other, "wrong audience"); err == nil || len(ops) != 2 {
		t.Fatal("shared chat accepted a different audience")
	}
	if _, err := a.SharedAnswer(ctx, []string{chat}, origin, "/bridge"); err == nil || len(ops) != 2 {
		t.Fatal("shared chat accepted a bridge command")
	}
	if _, err := a.SharedAnswer(ctx, []string{chat}, origin, strings.Repeat("@", 9500)); !errors.Is(err, core.ErrSharedInputTooLarge) || len(ops) != 2 {
		t.Fatal("encoded byte limit did not reject before dispatch")
	}
	if _, err := a.SharedAnswer(ctx, []string{chat}, origin, "uncertain"); err == nil || len(ops) != 3 {
		t.Fatal("uncertain submission retried or succeeded")
	}
	if _, err := a.SharedAnswer(ctx, []string{chat}, origin, "after uncertainty"); err != nil || len(ops) != 6 ||
		ops[3].Action != "shared_wait" || ops[3].ID != ops[2].ID ||
		ops[4].Action != "send" || ops[4].ID == ops[2].ID {
		t.Fatalf("missing receipt was not reconciled read-only before the next request: %v", err)
	}
}

func TestSharedAnswerReconcilesCancelledTurnBeforeNextSend(t *testing.T) {
	const chat = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	var calls []operation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backend := &Agent{binding: binding{Chat: "home"}}
	backend.call = func(_ context.Context, op operation) (helperResult, error) {
		calls = append(calls, op)
		switch len(calls) {
		case 1, 4:
			return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
		case 2:
			cancel()
			return helperResult{}, context.Canceled
		case 3:
			return helperResult{Status: "proved", Text: "discarded final"}, nil
		case 5:
			return helperResult{}, errors.New("transient fixture failure")
		default:
			return helperResult{Status: "proved", Text: "second final"}, nil
		}
	}
	a := newSessionAgent(backend)
	t.Cleanup(func() { _ = a.Stop() })
	origin := core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
		App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "fixture-root", User: "UCOWORKER", Event: "EVTEST",
	}}
	if _, err := a.SharedAnswer(ctx, []string{chat}, origin, "first"); err == nil {
		t.Fatal("cancelled turn returned a final")
	}
	if text, err := a.SharedAnswer(context.Background(), []string{chat}, origin, strings.Repeat("长", 1100)); err != nil || text != "second final" {
		t.Fatalf("second turn failed: %q %v", text, err)
	}
	if len(calls) != 6 || calls[2].Action != "final" || calls[2].ID != calls[0].ID ||
		calls[3].Action != "send" || calls[3].ID == calls[0].ID ||
		calls[4].ID != calls[3].ID || calls[5].ID != calls[3].ID ||
		!strings.Contains(calls[3].Text, strings.Repeat("长", 1100)) {
		t.Fatal("reconciliation, bounded read-only retry or long input was lost")
	}
}

func TestSharedAnswerClearsOnlyProvedExecutionBarrier(t *testing.T) {
	const chat = "cccccccc-cccc-cccc-cccc-cccccccccccc"
	origin := core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
		App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "fixture-root", User: "UCOWORKER", Event: "EVTEST",
	}}
	ctx := context.Background()
	for _, reason := range []string{"send_not_started", "send_refused"} {
		t.Run(reason, func(t *testing.T) {
			var sends int
			backend := &Agent{binding: binding{Chat: "home"}}
			backend.call = func(_ context.Context, op operation) (helperResult, error) {
				if op.Action != "send" || op.Replay {
					t.Fatal("proved refusal needs no lookup or replay")
				}
				sends++
				return helperResult{Status: "held", Reason: reason}, nil
			}
			a := newSessionAgent(backend)
			t.Cleanup(func() { _ = a.Stop() })
			_, _ = a.SharedAnswer(ctx, []string{chat}, origin, "refused")
			_, _ = a.SharedAnswer(ctx, []string{chat}, origin, "independent request")
			if sends != 2 {
				t.Fatal("the verified no-send barrier did not clear")
			}
		})
	}
	t.Run("ambiguous then terminal", func(t *testing.T) {
		var calls []operation
		backend := &Agent{binding: binding{Chat: "home"}}
		backend.call = func(_ context.Context, op operation) (helperResult, error) {
			calls = append(calls, op)
			if op.Replay {
				t.Fatal("uncertain work must not re-enter native submission")
			}
			switch len(calls) {
			case 1:
				return helperResult{}, errors.New("lost send reply")
			case 2:
				return helperResult{Status: "blocked", Reason: "receipt_unavailable"}, nil
			case 3:
				return helperResult{Status: "pending"}, nil
			case 4:
				return helperResult{Status: "settled"}, nil
			case 5:
				return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
			default:
				return helperResult{Status: "proved", Text: "independent final"}, nil
			}
		}
		a := newSessionAgent(backend)
		t.Cleanup(func() { _ = a.Stop() })
		_, _ = a.SharedAnswer(ctx, []string{chat}, origin, "lost")
		if _, err := a.SharedAnswer(ctx, []string{chat}, origin, "blocked"); err == nil || !strings.Contains(err.Error(), "receipt_unavailable") {
			t.Fatalf("unknown receipt was not held with a safe reason: %v", err)
		}
		text, err := a.SharedAnswer(ctx, []string{chat}, origin, "after terminal proof")
		if err != nil || text != "independent final" || len(calls) != 6 {
			t.Fatalf("did not recover after terminal evidence: text=%q error=%v operations=%d", text, err, len(calls))
		}
		for _, op := range calls[1:4] {
			if op.Action != "shared_wait" || op.ID != calls[0].ID || op.SharedChat != chat {
				t.Fatal("reconciliation inspected a different request")
			}
		}
		if calls[4].Action != "send" || calls[4].ID == calls[0].ID {
			t.Fatal("the next request did not get an independent send")
		}
	})
}

func TestSharedPoolUsesFreeChatsAndFencesUncertainWork(t *testing.T) {
	chats := []string{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"}
	started := make(chan operation, 8)
	held := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backend := &Agent{binding: binding{Chat: "home"}}
	backend.call = func(ctx context.Context, op operation) (helperResult, error) {
		switch op.Action {
		case "probe":
			return helperResult{Status: "ready"}, nil
		case "send":
			if op.Replay {
				t.Error("uncertain tool work was replayed")
			}
			started <- op
			return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
		case "final":
			if op.SharedChat == chats[0] {
				select {
				case <-held:
				case <-ctx.Done():
					return helperResult{}, ctx.Err()
				}
				return helperResult{Status: "blocked", Reason: "turn_unproven"}, nil
			}
			return helperResult{Status: "proved", Text: "fixture final"}, nil
		default:
			t.Errorf("unexpected operation: %s", op.Action)
			return helperResult{}, errors.New("unexpected fixture operation")
		}
	}
	a := newSessionAgent(backend)
	t.Cleanup(func() { _ = a.Stop() })
	origin := core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
		App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "root-A", User: "UCOWORKER", Event: "EVA",
	}}
	first := make(chan error, 1)
	go func() { _, err := a.SharedAnswer(ctx, chats, origin, "A"); first <- err }()
	if op := poolWait(t, ctx, started); op.SharedChat != chats[0] {
		t.Fatalf("first turn used %q", op.SharedChat)
	}

	second := origin
	second.Thread, second.Event = "root-B", "EVB"
	if text, err := a.SharedAnswer(ctx, chats, second, "B"); err != nil || text != "fixture final" {
		t.Fatalf("same-channel root blocked behind A: %q, %v", text, err)
	}
	if op := poolWait(t, ctx, started); op.SharedChat != chats[1] {
		t.Fatalf("second turn used %q", op.SharedChat)
	}
	home, err := a.StartSession(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	defer home.Close()
	if err := home.Send("private owner canary", nil, nil); err != nil {
		t.Fatalf("owner Home waited for shared capacity: %v", err)
	}
	if op := poolWait(t, ctx, started); op.SharedChat != "" {
		t.Fatal("owner turn borrowed shared capacity")
	}

	other := second
	other.Channel, other.Thread, other.Event = "COTHER", "root-C", "EVC"
	if text, err := a.SharedAnswer(ctx, chats, other, "C"); err != nil || text != "fixture final" {
		t.Fatalf("another channel blocked behind A: %q, %v", text, err)
	}
	if op := poolWait(t, ctx, started); op.SharedChat != chats[1] {
		t.Fatalf("other channel did not reuse the available slot: %q", op.SharedChat)
	}

	close(held)
	if err := poolWait(t, ctx, first); err == nil {
		t.Fatal("ambiguous A returned a final")
	}
	if _, err := a.SharedAnswer(ctx, chats, origin, "A must reconcile before another send"); err == nil {
		t.Fatal("the same root bypassed its own unresolved turn using a free chat")
	}
	select {
	case op := <-started:
		t.Fatalf("root A was admitted again while its previous turn was unresolved: %s", op.ID)
	default:
	}

	other.Thread, other.Event = "root-D", "EVD"
	if text, err := a.SharedAnswer(ctx, chats, other, "D"); err != nil || text != "fixture final" {
		t.Fatalf("blocked A prevented the other chat from replying: %q, %v", text, err)
	}
	if op := poolWait(t, ctx, started); op.SharedChat != chats[1] {
		t.Fatalf("blocked chat received a new turn: %q", op.SharedChat)
	}
}

func TestSharedPoolCancellationAndShutdownWithAllSlotsBusy(t *testing.T) {
	chats := []string{"dddddddd-dddd-dddd-dddd-dddddddddddd", "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"}
	started := make(chan operation, 8)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	backend := &Agent{binding: binding{Chat: "home"}}
	backend.call = func(ctx context.Context, op operation) (helperResult, error) {
		if op.Action == "send" {
			started <- op
			return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
		}
		<-ctx.Done()
		return helperResult{}, ctx.Err()
	}
	a := newSessionAgent(backend)
	t.Cleanup(func() { _ = a.Stop() })
	results := make(chan error, 4)
	launch := func(ctx context.Context, root string) {
		o := core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
			App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: root, User: "UCOWORKER", Event: root,
		}}
		go func() { _, err := a.SharedAnswer(ctx, chats, o, root); results <- err }()
	}
	launch(ctx, "A")
	launch(ctx, "B")
	if one, two := poolWait(t, ctx, started), poolWait(t, ctx, started); one.SharedChat == two.SharedChat {
		t.Fatal("two requests occupied the same slot")
	}
	waitCtx, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	launch(waitCtx, "cancelled waiter")
	if err := poolWait(t, ctx, results); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("saturated waiter did not cancel: %v", err)
	}
	launch(ctx, "shutdown waiter")
	stopped := make(chan error, 1)
	go func() { stopped <- a.Stop() }()
	if err := poolWait(t, ctx, stopped); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := poolWait(t, ctx, results); err == nil {
			t.Fatal("shutdown returned a final")
		}
	}
	select {
	case op := <-started:
		t.Fatalf("saturated waiters unexpectedly sent %s", op.ID)
	default:
	}
	for _, chat := range chats {
		if _, exists := boundChats.Load(chat); exists {
			t.Fatal("shutdown left a chat claimed")
		}
	}
}

func poolWait[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("timed out at shared pool barrier")
		var zero T
		return zero
	}
}

func TestSharedPoolReconcilesIdleSlotWhileAnotherRootIsHeld(t *testing.T) {
	for _, mode := range []string{"terminal", "ambiguous", "clean-return"} {
		t.Run(mode, func(t *testing.T) { checkSharedPoolIdleReconcile(t, mode) })
	}
}

func checkSharedPoolIdleReconcile(t *testing.T, mode string) {
	chats := []string{"ffffffff-ffff-ffff-ffff-ffffffffffff", "11111111-1111-1111-1111-111111111111"}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	heldA, heldB := make(chan struct{}), make(chan struct{})
	releaseA := make(chan struct{})
	probeB := make(chan struct{})
	var nativeA string
	var parkedID string
	backend := &Agent{binding: binding{Chat: "home"}}
	backend.call = func(ctx context.Context, op operation) (helperResult, error) {
		if op.Replay {
			t.Error("fixture received an unexpected replay")
		}
		if op.Action == "send" {
			if strings.Contains(op.Text, `"Event":"EVA"`) {
				nativeA = op.ID
			}
			if strings.Contains(op.Text, `"Event":"EVB"`) {
				parkedID = op.ID
			}
			if strings.Contains(op.Text, `"Event":"EVC"`) {
				if mode == "ambiguous" || mode == "clean-return" && op.SharedChat != chats[0] ||
					mode == "terminal" && op.SharedChat != chats[1] {
					t.Errorf("root C used an unexpected slot in %s", mode)
				}
			}
			return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
		}
		if op.SharedChat == chats[0] && op.ID == nativeA {
			close(heldA)
			select {
			case <-releaseA:
				return helperResult{Status: "proved", Text: "A final"}, nil
			case <-ctx.Done():
				return helperResult{}, ctx.Err()
			}
		}
		if op.SharedChat == chats[1] && op.ID == parkedID {
			select {
			case <-heldB:
				close(probeB)
				switch mode {
				case "ambiguous":
					return helperResult{Status: "blocked", Reason: "turn_unproven"}, nil
				case "clean-return":
					<-ctx.Done()
					return helperResult{}, ctx.Err()
				default:
					return helperResult{Status: "proved", Text: "B stale final"}, nil
				}
			default:
				close(heldB)
				<-ctx.Done()
				return helperResult{}, ctx.Err()
			}
		}
		return helperResult{Status: "proved", Text: "C final"}, nil
	}
	a := newSessionAgent(backend)
	t.Cleanup(func() { _ = a.Stop() })
	origin := func(event string) core.SharedReplyOrigin {
		return core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
			App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: event, User: "UCOWORKER", Event: event,
		}}
	}
	doneA, doneB := make(chan error, 1), make(chan error, 1)
	go func() { _, err := a.SharedAnswer(ctx, chats, origin("EVA"), "A"); doneA <- err }()
	poolWait(t, ctx, heldA)
	ctxB, stopB := context.WithCancel(ctx)
	defer stopB()
	go func() { _, err := a.SharedAnswer(ctxB, chats, origin("EVB"), "B"); doneB <- err }()
	poolWait(t, ctx, heldB)
	stopB()
	if err := poolWait(t, ctx, doneB); err == nil {
		t.Fatal("cancelled B returned a final")
	}
	ctxC, stopC := context.WithCancel(ctx)
	defer stopC()
	type response struct {
		text string
		err  error
	}
	doneC := make(chan response, 1)
	go func() {
		text, err := a.SharedAnswer(ctxC, chats, origin("EVC"), "C")
		doneC <- response{text, err}
	}()
	poolWait(t, ctx, probeB)
	if mode == "ambiguous" {
		stopC()
		if result := poolWait(t, ctx, doneC); result.err == nil {
			t.Fatal("C used the ambiguous slot")
		}
	}
	if mode != "terminal" {
		close(releaseA)
	}
	if mode != "ambiguous" {
		if result := poolWait(t, ctx, doneC); result.err != nil || result.text != "C final" {
			t.Fatalf("C did not complete on the expected slot: %+v", result)
		}
	}
	if mode == "terminal" {
		close(releaseA)
	}
	if err := poolWait(t, ctx, doneA); err != nil {
		t.Fatal(err)
	}
}

func TestSharedPoolUnavailableSlotDoesNotMonopolizeSends(t *testing.T) {
	chats := []string{"22222222-2222-2222-2222-222222222222", "33333333-3333-3333-3333-333333333333"}
	var sends []operation
	backend := &Agent{binding: binding{Chat: "home"}}
	backend.call = func(_ context.Context, op operation) (helperResult, error) {
		if op.Action == "send" {
			sends = append(sends, op)
			if op.SharedChat == chats[0] {
				return helperResult{Status: "held", Reason: "send_not_started"}, nil
			}
			return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
		}
		return helperResult{Status: "proved", Text: "healthy final"}, nil
	}
	a := newSessionAgent(backend)
	t.Cleanup(func() { _ = a.Stop() })
	origin := core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
		App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "A", User: "UCOWORKER", Event: "EVA",
	}}
	if text, err := a.SharedAnswer(context.Background(), chats, origin, "fixture"); err != nil || text != "healthy final" {
		t.Fatalf("first unavailable slot monopolized dispatch: %q, %v", text, err)
	}
	if len(sends) != 2 || sends[0].SharedChat != chats[0] || sends[1].SharedChat != chats[1] ||
		sends[0].ID == sends[1].ID || sends[1].Replay || sends[0].Text != sends[1].Text {
		t.Fatal("the proven pre-send fallback did not preserve the request")
	}
}

func TestSharedAnswerPreservesUserlessBotIdentity(t *testing.T) {
	const chat = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	backend := &Agent{binding: binding{Chat: "home"}}
	backend.call = func(_ context.Context, op operation) (helperResult, error) {
		switch op.Action {
		case "send":
			for _, want := range []string{`"User":""`, `"SenderApp":""`, `"SenderBot":"BFIXTURE"`, `"Automated":true`, "do not initiate tool use", "status \\u0040file:fixture"} {
				if !strings.Contains(op.Text, want) {
					t.Errorf("automated prompt missing %q", want)
				}
			}
			return helperResult{Status: "accepted", Admission: []byte(`{"fixture":true}`)}, nil
		case "final":
			return helperResult{Status: "proved", Text: "Fixture reply"}, nil
		default:
			return helperResult{}, errors.New("unexpected fixture operation")
		}
	}
	a := newSessionAgent(backend)
	t.Cleanup(func() { _ = a.Stop() })
	origin := core.SharedReplyOrigin{BoundOrigin: core.BoundOrigin{
		App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "fixture-root", Event: "EVTEST",
	}, SenderBot: "BFIXTURE", Automated: true}
	if text, err := a.SharedAnswer(context.Background(), []string{chat}, origin, "status @file:fixture"); err != nil || text != "Fixture reply" {
		t.Fatalf("userless bot did not reach shared responder: %q, %v", text, err)
	}
}
