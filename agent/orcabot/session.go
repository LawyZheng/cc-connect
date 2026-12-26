//go:build darwin

package orcabot

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/google/uuid"
)

// verifiedFinalResponseWait bounds submission and reconciliation for one session turn.
const verifiedFinalResponseWait = 3600 * time.Second

const sameTurnGuidance = "\n\nOrcaBot request guidance: Complete the work in this admitted turn. Do not end with an acknowledgment while required work remains. " +
	"If an independent worker is needed, never queue it into this busy chat. Keep its exact Run, task and dispatch IDs. " +
	"Use at most one foreground `orca orchestration check --wait --run <run-id> --timeout-ms 25000 --types worker_done,escalation,question` as the authorized consumer of your own Run. " +
	"If needed, use bounded exact worker-show and Run inbox readback. Verify the matching result before writing one complete final answer. " +
	"If required work cannot finish within the bound, give one truthful final explaining the blocker, cancellation or failure."

// sessionAgent uses the Engine's standard transport and reply routing. The
// legacy bound agent remains a separate concrete type selected by old configs.
type sessionAgent struct {
	backend       *Agent
	ctx           context.Context
	stop          context.CancelFunc
	next          chan struct{}
	mu            sync.Mutex
	claimed       bool
	pending       *sessionTurn // survives an interrupted local lease until reconciled
	shared        map[string]*sharedChat
	sharedChanged chan struct{}
	sharedActive  sync.WaitGroup
}

type sessionTurn struct {
	owner   *sessionLease
	request operation
}

type sessionLease struct {
	agent           *sessionAgent
	ctx             context.Context
	closeContext    context.CancelFunc
	unlink          func() bool
	events          chan core.Event
	mu              sync.Mutex
	closed, sending bool
}

func newSessionAgent(backend *Agent) *sessionAgent {
	ctx, stop := context.WithCancel(context.Background())
	return &sessionAgent{backend: backend, ctx: ctx, stop: stop, next: make(chan struct{}, 1)}
}

func (a *sessionAgent) Name() string { return a.backend.Name() }

func (a *sessionAgent) StartSession(ctx context.Context, id string) (core.AgentSession, error) {
	if id != "" && id != a.backend.Chat {
		return nil, errors.New("orcabot: session is not the configured Bot Home")
	}
	if _, err := a.backend.call(ctx, operation{Action: "probe"}); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ctx.Err() != nil || ctx.Err() != nil {
		return nil, context.Canceled
	}
	if !a.claimed {
		if _, busy := boundChats.LoadOrStore(a.backend.Chat, a); busy {
			return nil, errors.New("orcabot: chat is already used by another agent")
		}
		a.claimed = true
	}
	leaseCtx, closeContext := context.WithCancel(ctx)
	s := &sessionLease{agent: a, ctx: leaseCtx, closeContext: closeContext, events: make(chan core.Event, 1)}
	s.mu.Lock()
	s.unlink = context.AfterFunc(a.ctx, func() { _ = s.Close() })
	s.mu.Unlock()
	return s, nil
}

func (a *sessionAgent) RankPrivateContext(ctx context.Context, candidates []string) ([]int, error) {
	if len(candidates) == 0 || len(candidates) > 32 {
		return nil, errors.New("orcabot: invalid Home rank candidates")
	}
	r, err := a.backend.call(ctx, operation{Action: "rank_home", Candidates: candidates})
	if err != nil {
		return nil, err
	}
	if len(r.Order) != len(candidates) {
		return nil, errors.New("orcabot: incomplete Home rank order")
	}
	seen := make([]bool, len(candidates))
	for _, index := range r.Order {
		if index < 0 || index >= len(candidates) || seen[index] {
			return nil, errors.New("orcabot: invalid Home rank order")
		}
		seen[index] = true
	}
	return r.Order, nil
}

func (a *sessionAgent) ListSessions(ctx context.Context) ([]core.AgentSessionInfo, error) {
	if a.ctx.Err() != nil {
		return nil, context.Canceled
	}
	if _, err := a.backend.call(ctx, operation{Action: "probe"}); err != nil {
		return nil, err
	}
	return []core.AgentSessionInfo{{ID: a.backend.Chat}}, nil
}

func (a *sessionAgent) Stop() error {
	a.mu.Lock()
	a.stop()
	a.mu.Unlock()
	a.sharedActive.Wait()
	a.next <- struct{}{} // Wait for the one active helper sequence to exit.
	defer func() { <-a.next }()
	a.mu.Lock()
	defer a.mu.Unlock()
	for chat := range a.shared {
		boundChats.CompareAndDelete(chat, a)
	}
	if a.claimed {
		boundChats.CompareAndDelete(a.backend.Chat, a)
		a.claimed = false
	}
	return nil
}

func (s *sessionLease) CurrentSessionID() string  { return s.agent.backend.Chat }
func (s *sessionLease) Alive() bool               { return s.ctx.Err() == nil && s.agent.ctx.Err() == nil }
func (s *sessionLease) Events() <-chan core.Event { return s.events }

func (*sessionLease) RespondPermission(string, core.PermissionResult) error {
	return errors.New("orcabot: permission responses are handled by Orca")
}

func (s *sessionLease) CancelTurn() error {
	a := s.agent
	a.mu.Lock()
	turn := a.pending
	if turn == nil || turn.owner != s || turn.request.Action != "final" {
		a.mu.Unlock()
		return core.ErrCancellationUnconfirmed
	}
	op := turn.request
	a.mu.Unlock()
	op.Action = "cancel"
	result, err := a.backend.call(s.ctx, op)
	if err != nil || result.Status != "cancelled" {
		return core.ErrCancellationUnconfirmed
	}
	return nil
}

func (s *sessionLease) Close() error {
	s.closeContext()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.events)
	}
	if s.unlink != nil {
		s.unlink()
	}
	return nil
}

func (s *sessionLease) Send(prompt string, images []core.ImageAttachment, files []core.FileAttachment) error {
	return s.SendWithContext(prompt, core.PromptContext{}, images, files)
}

func (s *sessionLease) SendWithContext(prompt string, optional core.PromptContext, images []core.ImageAttachment, files []core.FileAttachment) error {
	if len(prompt) > maxText || (strings.TrimSpace(prompt) == "" && len(images)+len(files) == 0) {
		return errors.New("orcabot: expected bounded text or supported attachments")
	}
	media, err := collectMedia(images, files)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed || s.sending || !s.Alive() {
		s.mu.Unlock()
		return errors.New("orcabot: session closed or already sending")
	}
	s.sending = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.sending = false
		s.mu.Unlock()
	}()
	a := s.agent
	select {
	case a.next <- struct{}{}:
		defer func() { <-a.next }()
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	if !s.Alive() {
		return context.Canceled
	}
	turnCtx, stop := context.WithTimeout(s.ctx, verifiedFinalResponseWait)
	defer stop()
	a.mu.Lock()
	pending := a.pending
	a.mu.Unlock()
	if pending != nil {
		// A closed/timed-out lease may have submitted work. Reconcile it
		// before another send, without forwarding its final to a new caller.
		if _, settled := a.settle(turnCtx, pending); !settled {
			return errors.New("orcabot: previous request remains unconfirmed")
		}
	}
	turn := &sessionTurn{owner: s, request: operation{Action: "send", ID: uuid.NewString(), Text: prompt}}
	if a.backend.exportWorkspace != "" {
		prep := operation{Action: "export_prepare", ID: turn.request.ID}
		result, err := a.backend.call(turnCtx, prep)
		if err != nil || result.Status != "export_ready" {
			return errors.New("orcabot: workspace export could not be prepared")
		}
		turn.request.ExportIdentity = result.ExportIdentity
		turn.request.Text += "\n\nIf this request calls for a text file, create it in the workspace root with your write_file tool, using only the filename cc-output-" + turn.request.ID + ".txt."
		if len(turn.request.Text) > maxText {
			return errors.New("orcabot: prompt exceeds the workspace export limit")
		}
	}
	// Keep the original input and export instruction intact even when the
	// optional guidance cannot fit the existing byte limit.
	if len(turn.request.Text)+len(sameTurnGuidance) <= maxText {
		turn.request.Text += sameTurnGuidance
	}
	turn.request.Text = optional.Prepend(turn.request.Text, maxText)
	var prepared operation
	if len(media) != 0 {
		prepared = turn.request
		prepared.Action, prepared.Media = "media_prepare", media
		result, err := a.backend.call(turnCtx, prepared)
		if err != nil || result.Status != "prepared" {
			return errors.New("orcabot: attachment upload could not be prepared")
		}
		prepared = operation{Action: "media_send", ID: prepared.ID, Admission: result.Admission, Structured: true, ExportIdentity: prepared.ExportIdentity}
		turn.request = prepared
		// Record the read-only recovery state before issuing the only send.
		turn.request.Action = "final"
		turn.request.InlineImages = true
	}
	a.mu.Lock()
	a.pending = turn
	a.mu.Unlock()
	if prepared.Action == "media_send" {
		_, _ = a.backend.call(turnCtx, prepared)
	}
	final, settled := a.settle(turnCtx, turn)
	if settled && final.Status == "held" {
		slog.Warn("orcabot: session final held", "request_id", turn.request.ID, "reason", final.Reason)
	}
	if !settled || final.Status != "proved" {
		return errors.New("orcabot: no verified final for this request")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.Alive() || s.closed {
		return context.Canceled
	}
	var outputFiles []core.FileAttachment
	if len(final.File) != 0 {
		outputFiles = []core.FileAttachment{{FileName: "orca-output.txt", MimeType: "text/plain", Data: final.File}}
	}
	select {
	case s.events <- core.Event{Type: core.EventResult, Files: outputFiles, Done: true, Content: final.Text, Images: eventImages(final.Images), SessionID: s.CurrentSessionID()}:
		return nil
	default:
		return errors.New("orcabot: previous result was not consumed")
	}
}

func (a *sessionAgent) settle(ctx context.Context, turn *sessionTurn) (helperResult, bool) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		a.mu.Lock()
		op := turn.request
		a.mu.Unlock()
		r, err := a.backend.call(ctx, op)
		a.mu.Lock()
		switch {
		case err == nil && (r.Status == "proved" || r.Status == "held"):
			a.pending = nil
			a.mu.Unlock()
			return r, true
		case op.Action == "send" && err == nil && r.Status == "accepted":
			turn.request = operation{Action: "final", ID: op.ID, Admission: r.Admission, InlineImages: true, ExportIdentity: op.ExportIdentity}
			a.mu.Unlock()
			continue
		case op.Action == "send":
			turn.request.Replay = true
		}
		a.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return helperResult{}, false
}
