//go:build darwin

package orcabot

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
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
