//go:build darwin

package orcabot

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/google/uuid"
	"golang.org/x/sys/unix"
)

const maxText = 3000

func init() { core.RegisterAgent("orcabot", New) }

var boundChats sync.Map // configured chat ID → active agent in this service

type binding struct {
	App, Team, Channel, Owner, Bot, Chat, Profile string
}

func (b binding) allows(o core.BoundOrigin) bool {
	return o.App == b.App && o.Team == b.Team && o.Channel == b.Channel &&
		o.User == b.Owner && o.Kind == "im"
}

type record struct {
	ID, Handle, Stage, Text, Receipt, Reason string
	Origin                                   core.BoundOrigin
	Binding                                  binding
	Created                                  time.Time
	Admission                                json.RawMessage
	Proof                                    turnProof
	Reports                                  map[string]report
}

type report struct{ Text, Stage, Receipt, TextHash string }

type Agent struct {
	binding
	profile, dir    string
	exportWorkspace string
	reports         bool
	call            func(context.Context, operation) (helperResult, error)
	post            core.BoundPlatform
	ctx             context.Context
	cancel          context.CancelFunc
	lock            *os.File
	mu              sync.Mutex
	rows            map[string]record
	wake            chan struct{}
	wg              sync.WaitGroup
	faulted         bool
}

func New(opts map[string]any) (core.Agent, error) {
	get := func(key string) string { value, _ := opts[key].(string); return value }
	project, dataDir := get("cc_project"), get("cc_data_dir")
	a := &Agent{
		binding: binding{get("slack_app"), get("slack_team"), get("slack_dm"), get("slack_owner"), get("bot_id"), get("chat_id"), ""},
		profile: get("orca_profile"), wake: make(chan struct{}, 1),
		rows: make(map[string]record),
	}
	a.exportWorkspace = get("export_workspace")
	a.reports, _ = opts["owner_reports"].(bool)
	legacy := a.App != "" || a.Team != "" || a.Owner != "" || a.Channel != "" || a.reports
	if a.Bot == "" || a.Chat == "" || !filepath.IsAbs(a.profile) ||
		(legacy && (project == "" || dataDir == "" || a.App == "" || a.Team == "" || a.Owner == "" || !strings.HasPrefix(a.Channel, "D"))) {
		return nil, errors.New("orcabot: Bot/chat IDs and an absolute local profile are required; legacy mode also requires the full owner DM binding")
	}
	if a.exportWorkspace != "" && (legacy || !strings.HasPrefix(a.exportWorkspace, "folder:")) {
		return nil, errors.New("orcabot: workspace export requires standard Agent mode and a Bot folder ID")
	}
	canonical, err := filepath.EvalSymlinks(a.profile)
	if err != nil {
		return nil, errors.New("orcabot: local profile unavailable")
	}
	a.profile = canonical
	a.Profile, err = profileIdentity(canonical)
	if err != nil {
		return nil, err
	}
	a.dir = filepath.Join(dataDir, fmt.Sprintf("orcabot-%x", sha256.Sum256([]byte(project))))
	a.call = a.runHelper
	if !legacy {
		return newSessionAgent(a), nil
	}
	return a, nil
}

func profileIdentity(path string) (string, error) {
	fi, err := os.Stat(path)
	if err != nil || !fi.IsDir() {
		return "", errors.New("orcabot: local profile unavailable")
	}
	stat := fi.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%s:%d:%d", path, stat.Dev, stat.Ino), nil
}

func (a *Agent) Name() string { return "orcabot" }

func (*Agent) StartSession(context.Context, string) (core.AgentSession, error) {
	return nil, errors.New("orcabot: verified platform ingress required")
}

func (*Agent) ListSessions(context.Context) ([]core.AgentSessionInfo, error) { return nil, nil }

func (a *Agent) BindPlatform(ctx context.Context, p core.BoundPlatform) (core.BoundIngress, error) {
	if _, err := a.call(ctx, operation{Action: "probe"}); err != nil {
		return nil, err
	}
	if _, exists := boundChats.LoadOrStore(a.Chat, a); exists {
		return nil, errors.New("orcabot: chat is already bound in this service")
	}
	if err := a.openState(); err != nil {
		boundChats.CompareAndDelete(a.Chat, a)
		return nil, fmt.Errorf("orcabot: open private state: %w", err)
	}
	a.post = p
	a.ctx, a.cancel = context.WithCancel(ctx)
	return a.admit, nil
}

func (a *Agent) StartBound() {
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		tick := time.NewTicker(5 * time.Second)
		defer tick.Stop()
		for a.ctx.Err() == nil {
			for _, key := range a.pending() {
				if a.ctx.Err() != nil {
					return
				}
				a.advance(key)
			}
			select {
			case <-a.ctx.Done():
			case <-a.wake:
			case <-tick.C:
			}
		}
	}()
}

func (a *Agent) Stop() error {
	defer boundChats.CompareAndDelete(a.Chat, a)
	if a.cancel != nil {
		a.cancel()
		a.wg.Wait()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lock != nil {
		err := a.lock.Close()
		a.lock = nil
		return err
	}
	return nil
}

func (a *Agent) openState() error {
	if err := os.MkdirAll(a.dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(a.dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return errors.New("state directory must be private")
	}
	f, err := os.OpenFile(filepath.Join(a.dir, "lock"), os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return err
	}
	a.lock = f
	file := filepath.Join(a.dir, "requests.json")
	info, err = os.Lstat(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > 16<<20 {
		_ = a.Stop()
		return errors.New("invalid private state file")
	}
	data, err := os.ReadFile(file)
	if err == nil {
		err = json.Unmarshal(data, &a.rows)
	}
	if err != nil || a.rows == nil {
		_ = a.Stop()
		return errors.New("invalid private state contents")
	}
	return nil
}

// saveLocked fences the running writer after any durability failure. A failed
// directory sync can leave the old or the new snapshot after a crash.
func (a *Agent) saveLocked() error {
	if a.faulted || a.lock == nil {
		return errors.New("orcabot: private state unavailable")
	}
	data, err := json.Marshal(a.rows)
	if err == nil && len(data) > 16<<20 {
		err = errors.New("private state exceeds capacity")
	}
	if err == nil {
		err = core.AtomicWriteFile(filepath.Join(a.dir, "requests.json"), data, 0600)
	}
	if err == nil {
		dir, openErr := os.Open(a.dir)
		err = openErr
		if openErr == nil {
			err = errors.Join(dir.Sync(), dir.Close())
		}
	}
	if err != nil {
		a.faulted = true
		slog.Error("orcabot: private state write failed; worker fenced")
	}
	return err
}

func (a *Agent) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (a *Agent) admit(o core.BoundOrigin, text string) error {
	if !a.allows(o) || o.Timestamp == "" || o.Event == "" ||
		strings.TrimSpace(text) == "" || strings.HasPrefix(strings.TrimSpace(text), "/") || len(text) > maxText {
		slog.Debug("orcabot: bound input rejected")
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.faulted || a.lock == nil {
		return errors.New("orcabot: private intake unavailable")
	}
	key := o.App + "/" + o.Team + "/" + o.Channel + "/" + o.Timestamp
	if _, duplicate := a.rows[key]; duplicate {
		return nil
	}
	for _, row := range a.rows {
		if row.Origin.App == o.App && row.Origin.Team == o.Team && row.Origin.Event == o.Event {
			return nil
		}
	}
	var handle string
	if a.reports {
		handle = uuid.NewString() + uuid.NewString()
	}
	a.rows[key] = record{ID: uuid.NewString(), Handle: handle, Stage: "intake", Origin: o,
		Binding: a.binding, Text: text, Created: time.Now().UTC()}
	if err := a.saveLocked(); err != nil {
		return err
	}
	a.signal()
	return nil
}

func (a *Agent) pending() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var oldest string
	var created time.Time
	var foreground bool
	if a.faulted {
		return nil
	}
	for key, row := range a.rows {
		if row.Binding != a.binding {
			continue
		}
		request := row.Stage == "intake" || row.Stage == "sending" || row.Stage == "waiting" ||
			row.Stage == "ready" || row.Stage == "posting"
		if !request && (foreground || !hasPendingReport(row)) {
			continue
		}
		if oldest == "" || (request && !foreground) || row.Created.Before(created) ||
			(row.Created.Equal(created) && key < oldest) {
			oldest, created, foreground = key, row.Created, request
		}
	}
	if oldest == "" {
		return nil
	}
	return []string{oldest}
}

func hasPendingReport(row record) bool {
	for _, r := range row.Reports {
		if r.Stage == "ready" || r.Stage == "posting" {
			return true
		}
	}
	return false
}

func (a *Agent) update(key string, apply func(*record)) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.rows[key]
	previous := r.Stage
	apply(&r)
	a.rows[key] = r
	if a.saveLocked() != nil {
		return false
	}
	if previous != r.Stage {
		a.signal()
	}
	return true
}

func (a *Agent) advance(key string) {
	a.mu.Lock()
	r := a.rows[key]
	failed := a.faulted
	a.mu.Unlock()
	if failed || r.Binding != a.binding || !a.allows(r.Origin) {
		return
	}
	op := operation{ID: r.ID}
	switch r.Stage {
	case "posting":
		slog.Warn("orcabot: recovered uncertain outbound delivery")
		a.update(key, func(r *record) { r.Stage, r.Text = "post-uncertain", "" })
	case "ready":
		result, err := a.call(a.ctx, operation{Action: "final", ID: r.ID, Admission: r.Admission})
		if err != nil || result.Status == "pending" {
			return
		}
		if result.Status != "proved" || result.Proof != r.Proof || result.Text != r.Text {
			a.hold(key, result.Reason)
			return
		}
		if a.update(key, func(r *record) { r.Stage = "posting" }) {
			stage, receipt := a.deliver(r.Origin, r.Text)
			a.update(key, func(r *record) { r.Stage, r.Receipt, r.Text = stage, receipt, "" })
		}
	case "intake", "sending":
		op.Action, op.Text, op.Replay = "send", r.Text, r.Stage == "sending"
		op.Handle = r.Handle
		if r.Stage == "intake" && !a.update(key, func(r *record) { r.Stage = "sending" }) {
			return
		}
		result, err := a.call(a.ctx, op)
		if err != nil {
			return // Replay the same UUID only.
		}
		if result.Status == "held" {
			a.hold(key, result.Reason)
			return
		}
		if result.Status == "accepted" && len(result.Admission) > 0 {
			a.update(key, func(r *record) { r.Stage, r.Admission, r.Text = "waiting", result.Admission, "" })
		}
	case "waiting":
		op.Action, op.Admission = "final", r.Admission
		result, err := a.call(a.ctx, op)
		if err != nil || result.Status == "pending" {
			return
		}
		if result.Status == "proved" && result.Text != "" && len(result.Text) <= maxText &&
			(r.Handle == "" || !strings.Contains(result.Text, r.Handle)) {
			a.update(key, func(r *record) { r.Stage, r.Text, r.Proof = "ready", result.Text, result.Proof })
		} else {
			a.hold(key, result.Reason)
		}
	default:
		a.advanceReport(key, r)
	}
}

func (a *Agent) hold(key, reason string) {
	if reason == "" {
		reason = "binding_changed"
	}
	if a.update(key, func(r *record) { r.Stage, r.Text, r.Reason = "held", "", reason }) {
		slog.Warn("orcabot: request held", "reason", reason)
	}
}

func (a *Agent) deliver(origin core.BoundOrigin, text string) (string, string) {
	ctx, cancel := context.WithTimeout(a.ctx, 15*time.Second)
	defer cancel()
	receipt, err := a.post.DeliverBound(ctx, origin, text)
	if err != nil || receipt == "" {
		slog.Warn("orcabot: outbound delivery uncertain")
		return "post-uncertain", ""
	}
	return "delivered", receipt
}
