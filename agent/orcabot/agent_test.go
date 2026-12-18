//go:build darwin

package orcabot

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

type capture struct{ delivered []core.BoundOrigin }

func (*capture) SetBoundIngress(core.BoundIngress) {}
func (p *capture) DeliverBound(_ context.Context, o core.BoundOrigin, _ string) (string, error) {
	p.delivered = append(p.delivered, o)
	return o.Timestamp, nil
}

func TestDurableTurnAndReport(t *testing.T) {
	p := &capture{}
	var sent operation
	dir := filepath.Join(t.TempDir(), "private")
	b := binding{"A", "T", "D", "U", "bot", "chat", "profile-a"}
	connect := func() *Agent {
		a := &Agent{binding: b, reports: true, dir: dir, rows: map[string]record{}, wake: make(chan struct{}, 1)}
		a.call = func(_ context.Context, op operation) (helperResult, error) {
			switch op.Action {
			case "probe":
				return helperResult{Status: "ready"}, nil
			case "send":
				if op.Replay && (op.ID != sent.ID || op.Handle != sent.Handle || op.Text != sent.Text) {
					t.Fatal("replay identity changed")
				}
				if !op.Replay {
					sent = op
					return helperResult{}, os.ErrDeadlineExceeded
				}
				return helperResult{Status: "accepted", Admission: json.RawMessage(`{"chat":"chat"}`)}, nil
			default:
				return helperResult{Status: "proved", Text: "final", Proof: turnProof{Turn: "turn"}}, nil
			}
		}
		if _, err := a.BindPlatform(context.Background(), p); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.Stop() })
		return a
	}
	a := connect()
	origin := core.BoundOrigin{App: "A", Team: "T", Channel: "D", User: "U", Kind: "im", Event: "EvMixed", Timestamp: "2", Thread: "1"}
	wrong := origin
	wrong.Kind = "channel"
	if err := a.admit(wrong, "ignore"); err != nil || len(a.rows) != 0 {
		t.Fatal("unauthorized channel admitted")
	}
	if err := a.admit(origin, "original"); err != nil {
		t.Fatal(err)
	}
	key := a.pending()[0]
	a.advance(key)
	if err := a.Stop(); err != nil {
		t.Fatal(err)
	}
	a = connect()
	origin.Event = "EvAnother"
	if err := a.admit(origin, "redelivery"); err != nil || len(a.rows) != 1 {
		t.Fatal("redelivery duplicated the durable request")
	}
	if err := a.SubmitReport(sent.Handle, "later", "pending until proof"); err != nil {
		t.Fatal(err)
	}
	a.advance(key)
	a.advance(key)
	a.advance(key)
	if len(p.delivered) != 1 || p.delivered[0].Thread != "1" {
		t.Fatal("final did not use the original thread")
	}
	if err := a.SubmitReport(sent.Handle, "later", "pending until proof"); err != nil {
		t.Fatal(err)
	}
	if err := a.SubmitReport(sent.Handle, "later", "conflicting retry"); err == nil {
		t.Fatal("conflicting queued report accepted")
	}
	if err := a.SubmitReport(sent.Handle+"bad", "wrong", "wrong parent"); err == nil {
		t.Fatal("wrong parent accepted")
	}
	a.reports = false
	if err := a.SubmitReport(sent.Handle, "revoked", "revoked"); err == nil {
		t.Fatal("revoked capability accepted")
	}
	a.reports = true
	a.advance(key)
	a.advance(key)
	if len(p.delivered) != 2 || p.delivered[1].Thread != "1" {
		t.Fatal("continuation did not use the original thread once")
	}
	if r := a.rows[key].Reports["later"]; r.Text != "" || r.TextHash == "" || r.Stage != "delivered" {
		t.Fatal("delivery did not retain only the digest and receipt")
	}
	a.update(key, func(r *record) {
		r.Reports["legacy"] = report{Stage: "delivered"}
	})
	if err := a.Stop(); err != nil {
		t.Fatal(err)
	}
	a = connect()
	if err := a.SubmitReport(sent.Handle, "later", "pending until proof"); err != nil {
		t.Fatal("exact retry after restart:", err)
	}
	for _, id := range []string{"later", "legacy"} {
		if err := a.SubmitReport(sent.Handle, id, "different after restart"); err == nil {
			t.Fatalf("unverified retry accepted after restart for %s", id)
		}
	}
	if err := a.SubmitReport(sent.Handle, "held", "hold this report"); err != nil {
		t.Fatal(err)
	}
	a.reports = false
	a.advance(key)
	a.reports = true
	if r := a.rows[key].Reports["held"]; r.Text != "" || r.TextHash == "" || r.Stage != "held" {
		t.Fatal("held report did not clear the body and preserve the digest")
	}
	if err := a.SubmitReport(sent.Handle, "held", "hold this report"); err != nil {
		t.Fatal("exact retry of held report:", err)
	}
	if err := a.SubmitReport(sent.Handle, "held", "replacement body"); err == nil {
		t.Fatal("held report accepted replacement body")
	}
	a.update(key, func(r *record) { r.Created = time.Now().Add(-25 * time.Hour) })
	if err := a.SubmitReport(sent.Handle, "expired", "expired"); err == nil {
		t.Fatal("expired handle accepted")
	}
	a.update(key, func(r *record) { r.Stage = "posting" })
	a.advance(key)
	if a.rows[key].Stage != "post-uncertain" || len(p.delivered) != 2 {
		t.Fatal("uncertain post was resent")
	}
}

func TestIntakeWriteFailureFencesQueue(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	a := &Agent{binding: binding{"A", "T", "D", "U", "bot", "chat", "profile-a"}, dir: dir,
		rows: map[string]record{}, wake: make(chan struct{}, 1)}
	if err := a.openState(); err != nil {
		t.Fatal(err)
	}
	defer a.Stop()
	if err := os.Mkdir(filepath.Join(dir, "requests.json"), 0700); err != nil {
		t.Fatal(err)
	}
	o := core.BoundOrigin{App: "A", Team: "T", Channel: "D", User: "U", Kind: "im", Timestamp: "2", Event: "EvMixed"}
	if err := a.admit(o, "text"); err == nil || !a.faulted || len(a.pending()) != 0 {
		t.Fatal("failed durable intake could be acknowledged or dispatched")
	}
}

func TestReplayPayloadSurvivesReportPolicyChange(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{true: "disable", false: "enable"}[enabled], func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "requests")
			b := binding{"A", "T", "D", "U", "bot", "chat", "profile-a"}
			p := &capture{}
			var sent operation
			connect := func(reports bool) *Agent {
				a := &Agent{binding: b, reports: reports, dir: dir, rows: map[string]record{}, wake: make(chan struct{}, 1)}
				a.call = func(_ context.Context, op operation) (helperResult, error) {
					if op.Action == "probe" {
						return helperResult{Status: "ready"}, nil
					}
					if !op.Replay {
						sent = op
						return helperResult{}, os.ErrDeadlineExceeded
					}
					if op.Handle != sent.Handle || op.Text != sent.Text || op.ID != sent.ID {
						t.Fatal("replay changed the operation payload")
					}
					return helperResult{Status: "accepted", Admission: json.RawMessage(`{"chat":"chat"}`)}, nil
				}
				if _, err := a.BindPlatform(context.Background(), p); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = a.Stop() })
				return a
			}
			a := connect(enabled)
			if err := a.admit(core.BoundOrigin{App: "A", Team: "T", Channel: "D", User: "U",
				Kind: "im", Timestamp: "2", Event: "EvMixed"}, "original"); err != nil {
				t.Fatal(err)
			}
			key := a.pending()[0]
			a.advance(key)
			if (sent.Handle != "") != enabled || a.rows[key].Stage != "sending" {
				t.Fatal("initial payload or stored phase does not match intake")
			}
			if err := a.Stop(); err != nil {
				t.Fatal(err)
			}
			restarted := connect(!enabled)
			restarted.Profile = "profile-b"
			if len(restarted.pending()) != 0 {
				t.Fatal("request was selected under a replacement profile")
			}
			restarted.advance(key)
			if restarted.rows[key].Stage != "sending" {
				t.Fatal("request reconciled on a replacement profile")
			}
			restarted.Profile = "profile-a"
			restarted.advance(key)
			if restarted.rows[key].Stage != "waiting" {
				t.Fatal("original operation did not resume")
			}
		})
	}
}

func TestForegroundRequestPrecedesPendingReport(t *testing.T) {
	now := time.Now()
	r := record{Stage: "intake", Created: now}
	a := &Agent{rows: map[string]record{
		"older-report": {Stage: "delivered", Created: now.Add(-time.Hour), Reports: map[string]report{"r": {Stage: "ready"}}},
		"later-key":    r,
		"earlier-key":  r,
	}}
	if got := a.pending(); len(got) != 1 || got[0] != "earlier-key" {
		t.Fatalf("pending = %v, want foreground with stable tie-break", got)
	}
}
