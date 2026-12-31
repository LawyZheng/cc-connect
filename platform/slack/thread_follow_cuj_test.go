package slack

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/gorilla/websocket"
)

type followTestPlatform struct {
	*Platform
	api string
}

func (p followTestPlatform) Start(handler core.MessageHandler) error {
	return p.start(handler, p.api)
}

type followTestAgent struct {
	prompts      chan string
	preferred    atomic.Bool
	ownerRelease <-chan struct{}
}

func (a *followTestAgent) Name() string { return "follow-test" }
func (a *followTestAgent) Stop() error  { return nil }
func (a *followTestAgent) ListSessions(context.Context) ([]core.AgentSessionInfo, error) {
	return nil, nil
}
func (a *followTestAgent) RankPrivateContext(_ context.Context, candidates []string) ([]int, error) {
	homeOnly := "alpha HOME_ONLY_CANARY"
	if a.preferred.Load() {
		homeOnly = "beta HOME_ONLY_CANARY"
	}
	order := make([]int, 0, len(candidates))
	for i, value := range candidates {
		if strings.Contains(homeOnly, strings.Fields(value)[0]) {
			order = append(order, i)
		}
	}
	for i := range candidates {
		if !slices.Contains(order, i) {
			order = append(order, i)
		}
	}
	return order, nil
}

func (a *followTestAgent) StartSession(context.Context, string) (core.AgentSession, error) {
	return &followTestSession{agent: a, events: make(chan core.Event, 4)}, nil
}

type followTestSession struct {
	agent   *followTestAgent
	events  chan core.Event
	stopped atomic.Bool
}

func (s *followTestSession) Send(prompt string, _ []core.ImageAttachment, _ []core.FileAttachment) error {
	s.agent.prompts <- prompt
	if strings.Contains(prompt, "slow explicit owner") {
		<-s.agent.ownerRelease
	}
	if strings.Contains(prompt, "fail explicit owner") {
		return fmt.Errorf("synthetic send failure")
	}
	response := "owner tool final"
	switch {
	case strings.HasSuffix(prompt, "WIRE_QUESTION_CANARY"):
		response = "WIRE_ANSWER_CANARY <hello> & hi\r\nsecond line @"
	case strings.HasSuffix(prompt, "BAD_POST_CANARY"):
		response = "uncertain owner answer"
	case strings.HasSuffix(prompt, "SILENT_OWNER_CANARY"):
		response = ""
	}
	if strings.Contains(prompt, "DM_PRIVATE_CANARY") {
		response = "owner DM final"
	} else if !strings.Contains(prompt, "OWNER_HISTORY_CANARY") {
		s.events <- core.Event{Type: core.EventToolUse, ToolName: "synthetic_owner_tool"}
		s.events <- core.Event{Type: core.EventText, Content: "draft must not post"}
	}
	s.events <- core.Event{Type: core.EventResult, Done: true, Content: response}
	return nil
}

func (*followTestSession) RespondPermission(string, core.PermissionResult) error { return nil }
func (s *followTestSession) Events() <-chan core.Event                           { return s.events }
func (*followTestSession) CurrentSessionID() string                              { return "synthetic-session" }
func (s *followTestSession) Alive() bool                                         { return !s.stopped.Load() }
func (s *followTestSession) Close() error                                        { s.stopped.Store(true); return nil }

type followCall struct {
	method, channel, root, trigger, text string
}

type followFixture struct {
	t                                                    *testing.T
	api                                                  *httptest.Server
	socket                                               chan *websocket.Conn
	calls                                                chan followCall
	auditMu                                              sync.Mutex
	audit                                                []followCall
	stalled                                              chan struct{}
	release                                              chan struct{}
	revoking                                             chan struct{}
	releaseRevoking                                      chan struct{}
	unblockRevoking                                      sync.Once
	unblock                                              sync.Once
	inference                                            chan string
	automatedUserForeign                                 atomic.Bool
	sequence                                             atomic.Int64
	metadataSeen, metadataRelease, postSeen, postRelease chan struct{}
	base                                                 time.Time
}

func newFollowFixture(t *testing.T) *followFixture {
	f := &followFixture{t: t, socket: make(chan *websocket.Conn, 4), calls: make(chan followCall, 128),
		stalled: make(chan struct{}), release: make(chan struct{}), revoking: make(chan struct{}), releaseRevoking: make(chan struct{}), inference: make(chan string, 32),
		base: time.Now().Add(-time.Second)}
	f.api = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.api.Close)
	t.Cleanup(func() {
		f.unblock.Do(func() { close(f.release) })
		f.unblockRevoking.Do(func() { close(f.releaseRevoking) })
	})
	return f
}

func (f *followFixture) timestamp(offset int64) string {
	return fmt.Sprintf("%d.%06d", f.base.Unix(), offset)
}

func (f *followFixture) record(call followCall) {
	f.auditMu.Lock()
	f.audit = append(f.audit, call)
	f.auditMu.Unlock()
	f.calls <- call
}

func (f *followFixture) handle(w http.ResponseWriter, req *http.Request) {
	write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	switch req.URL.Path {
	case "/apps.connections.open":
		write(map[string]any{"ok": true, "url": "ws" + strings.TrimPrefix(f.api.URL, "http") + "/ws"})
	case "/ws":
		upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := upgrader.Upgrade(w, req, nil)
		if err == nil {
			_ = conn.WriteJSON(map[string]any{"type": "hello"})
			f.socket <- conn
		}
	case "/auth.test":
		write(map[string]any{"ok": true, "team_id": "TTEST", "user_id": "UBOT", "bot_id": "BTEST"})
	case "/users.info":
		user := req.FormValue("user")
		team := "TTEST"
		if user == "UFOREIGN" || user == "UFOREIGNBOT" || (user == "UFLIPBOT" && f.automatedUserForeign.Load()) {
			team = "TOUTSIDE"
		}
		write(map[string]any{"ok": true, "user": map[string]any{"id": user, "team_id": team,
			"is_bot": user == "UAPP" || user == "UFOREIGNBOT" || user == "UFLIPBOT"}})
	case "/bots.info":
		bot := req.FormValue("bot")
		app, user := "ASENDER", "UAPP"
		if bot != "BSENDER" {
			app, user = "AOTHER", "UOTHERBOT"
		}
		write(map[string]any{"ok": true, "bot": map[string]any{"id": bot, "app_id": app, "user_id": user}})
	case "/conversations.info":
		channel := req.FormValue("channel")
		if f.metadataSeen != nil && channel == "CSLOW" {
			select {
			case f.metadataSeen <- struct{}{}:
			default:
			}
			select {
			case <-f.metadataRelease:
			case <-req.Context().Done():
				return
			}
		}
		write(map[string]any{"ok": true, "channel": map[string]any{
			"id": channel, "is_channel": !strings.HasPrefix(channel, "G"), "is_group": strings.HasPrefix(channel, "G"),
			"is_member": channel != "CNONMEMBER", "is_ext_shared": channel == "CEXT" || channel == "CSHARED",
		}})
	case "/reactions.add", "/reactions.remove":
		f.record(followCall{method: req.URL.Path, channel: req.FormValue("channel"),
			trigger: req.FormValue("timestamp"), text: req.FormValue("name")})
		write(map[string]any{"ok": true})
	case "/chat.postMessage":
		var values struct {
			Channel string `json:"channel"`
			Root    string `json:"thread_ts"`
			Text    string `json:"text"`
		}
		if req.Header.Get("Content-Type") == "application/json" {
			if err := json.NewDecoder(req.Body).Decode(&values); err != nil {
				f.t.Error(err)
			}
		} else {
			values.Channel, values.Root, values.Text = req.FormValue("channel"), req.FormValue("thread_ts"), req.FormValue("text")
		}
		f.record(followCall{method: req.URL.Path, channel: values.Channel, root: values.Root, text: values.Text})
		if f.postSeen != nil && strings.Contains(values.Text, "hold post") {
			f.postSeen <- struct{}{}
			select {
			case <-f.postRelease:
			case <-req.Context().Done():
				return
			}
		}
		ts := f.timestamp(10000 + f.sequence.Add(1))
		root := values.Root
		if strings.Contains(values.Text, "uncertain") {
			root = f.timestamp(998)
		}
		write(map[string]any{"ok": true, "channel": values.Channel, "ts": ts,
			"message": map[string]any{"ts": ts, "thread_ts": root, "user": "UBOT", "text": strings.ReplaceAll(values.Text, "\r\n", "\n")}})
	case "/v1/chat/completions":
		var body struct {
			Model    string                    `json:"model"`
			Messages []followCompletionMessage `json:"messages"`
			Tools    json.RawMessage           `json:"tools"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || len(body.Messages) != 2 ||
			body.Model != "synthetic" || len(body.Tools) != 0 || req.Header.Get("Authorization") != "" {
			f.t.Error("completion authority or schema changed")
			w.WriteHeader(400)
			return
		}
		var content struct {
			Trigger string `json:"trigger"`
		}
		_ = json.Unmarshal([]byte(body.Messages[1].Content), &content)
		prompt := body.Messages[1].Content
		f.inference <- prompt
		if strings.Contains(prompt, "HOME_ONLY_CANARY") || strings.Contains(prompt, "DM_PRIVATE_CANARY") || strings.Contains(prompt, "CROSS_CHANNEL_CANARY") ||
			strings.Contains(prompt, "DENIED_FACT_CANARY") || strings.Contains(prompt, "owner tool final") {
			f.t.Error("private data entered the completion request")
		}
		action, text := "reply", "follow reply: "+content.Trigger
		switch content.Trigger {
		case "stall":
			close(f.stalled)
			select {
			case <-f.release:
			case <-req.Context().Done():
				return
			}
		case "revoke pending":
			close(f.revoking)
			select {
			case <-f.releaseRevoking:
			case <-req.Context().Done():
				return
			}
		case "beta release after restart":
			text += "\r\nsecond line"
		case "thanks":
			action, text = "thanks", ""
		case "read this", participantFileNotice, participantRichNotice:
			action, text = "informational", ""
		case "<@UOWNER> fixture status":
			text = "fixture status reply"
		case "distinct app question":
			text = "second app answer"
		case "ambient aside":
			action, text = "silent", ""
		case "invalid tool":
			write(map[string]any{"choices": []any{map[string]any{"finish_reason": "tool_calls",
				"message": map[string]any{"role": "assistant", "tool_calls": []any{map[string]any{"name": "owner_tool"}}}}}})
			return
		}
		answer, _ := json.Marshal(map[string]string{"action": action, "text": text})
		write(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop",
			"message": map[string]any{"role": "assistant", "content": string(answer)}}}})
	default:
		f.t.Errorf("unexpected Slack request %s", req.URL.Path)
		w.WriteHeader(404)
	}
}

func (f *followFixture) connect(opts map[string]any, agent core.Agent) (*Platform, *core.Engine, *websocket.Conn) {
	f.t.Helper()
	raw, err := New(opts)
	if err != nil {
		f.t.Fatal(err)
	}
	p := raw.(*Platform)
	engine := core.NewEngine("follow-cuj", agent, []core.Platform{followTestPlatform{p, f.api.URL + "/"}},
		filepath.Join(f.t.TempDir(), "engine.json"), core.LangEnglish)
	if err := engine.Start(); err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = engine.Stop() })
	select {
	case socket := <-f.socket:
		f.t.Cleanup(func() { _ = socket.Close() })
		return p, engine, socket
	case <-time.After(5 * time.Second):
		f.t.Fatal("Socket Mode connection was never established")
		return nil, nil, nil
	}
}

func (f *followFixture) send(socket *websocket.Conn, seq, root int64, eventID, channel, user, text, kind string) {
	f.t.Helper()
	f.ack(socket, f.write(socket, seq, root, eventID, channel, user, text, kind))
}

func (f *followFixture) write(socket *websocket.Conn, seq, root int64, eventID, channel, user, text, kind string, fields ...map[string]any) string {
	f.t.Helper()
	ev := map[string]any{"type": kind, "channel": channel, "user": user, "text": text, "ts": f.timestamp(seq)}
	if kind == "thread_broadcast" {
		ev["type"], ev["subtype"] = "message", kind
		kind = "message"
	}
	if kind == "message" {
		ev["channel_type"] = "channel"
		if strings.HasPrefix(channel, "D") {
			ev["channel_type"] = "im"
		}
	}
	if root != 0 {
		ev["thread_ts"] = f.timestamp(root)
	}
	for _, extra := range fields {
		for key, value := range extra {
			if value == nil {
				delete(ev, key)
			} else {
				ev[key] = value
			}
		}
	}
	frame := map[string]any{"type": "events_api", "envelope_id": fmt.Sprintf("ENV%d%s", seq, eventID),
		"payload": map[string]any{"type": "event_callback", "api_app_id": "ATEST", "team_id": "TTEST", "event_id": eventID, "event": ev,
			"is_ext_shared_channel": channel == "CEXT"}}
	_ = socket.SetWriteDeadline(time.Now().Add(4 * time.Second))
	if err := socket.WriteJSON(frame); err != nil {
		f.t.Fatal(err)
	}
	return frame["envelope_id"].(string)
}

func (f *followFixture) ack(socket *websocket.Conn, expected string) {
	f.t.Helper()
	if got := f.readAck(socket); got != expected {
		f.t.Fatalf("Socket Mode acknowledgement %q, want %q", got, expected)
	}
}

func (f *followFixture) readAck(socket *websocket.Conn) string {
	f.t.Helper()
	_ = socket.SetReadDeadline(time.Now().Add(5 * time.Second))
	var ack struct {
		ID string `json:"envelope_id"`
	}
	if err := socket.ReadJSON(&ack); err != nil {
		f.t.Fatalf("Socket Mode acknowledgement: %v", err)
	}
	return ack.ID
}

func followWait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for observed event")
		var zero T
		return zero
	}
}

func (f *followFixture) post(channel, root, content string) {
	f.t.Helper()
	for {
		call := followWait(f.t, f.calls)
		if call.method != "/chat.postMessage" {
			continue
		}
		if call.channel != channel || call.root != root || !strings.Contains(call.text, content) {
			f.t.Fatalf("unexpected post %+v, wanted %s %s %q", call, channel, root, content)
		}
		return
	}
}

func waitFollowState(t *testing.T, p *Platform, seq string, want string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		var state string
		if err := p.follow.store.db.QueryRow("SELECT state FROM follow_messages WHERE ts=?", seq).Scan(&state); err == nil && state == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("follow message %s did not reach %s", seq, want)
}

func (f *followFixture) options() map[string]any {
	t := f.t
	dir, err := os.MkdirTemp(t.TempDir(), "follow-state-")
	if err != nil {
		t.Fatal(err)
	}
	return map[string]any{
		"bot_token": "synthetic-slack", "app_token": "synthetic-app", "allow_from": "UOWNER",
		"strict_app": "ATEST", "strict_team": "TTEST", "strict_owner": "UOWNER", "strict_dm": "DTEST",
		"mention_channels": []any{"CONE", "CTWO", "CSLOW", "CEXT"}, "mention_senders": []any{"UOWNER"},
		"thread_follow": true, "thread_follow_database": filepath.Join(dir, "follow.db"),
		"thread_follow_model_url": f.api.URL + "/v1", "thread_follow_model": "synthetic",
	}
}

func TestCUJ_S1_SlackFollowSocketIsolationAndRestart(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	agent := &followTestAgent{prompts: make(chan string, 16)}
	p, engine, socket := f.connect(opts, agent)
	f.send(socket, 1, 0, "EVSEEDA", "CONE", "UOWNER", "<@UBOT> alpha release", "app_mention")
	var durable int
	if err := p.follow.store.db.QueryRow("SELECT COUNT(*) FROM follow_messages WHERE ts=?", f.timestamp(1)).Scan(&durable); err != nil || durable != 1 {
		t.Fatalf("seed ack preceded durable admission: %d %v", durable, err)
	}
	f.send(socket, 1, 0, "EVDUALSEEDA", "CONE", "UOWNER", "<@UBOT> alpha release", "message")
	f.post("CONE", f.timestamp(1), "owner tool final")
	waitFollowState(t, p, f.timestamp(1), "confirmed")
	if prompt := followWait(t, agent.prompts); !strings.Contains(prompt, "alpha release") {
		t.Fatalf("seed bypassed owner engine: %s", prompt)
	}
	f.send(socket, 2, 0, "EVSEEDB", "CONE", "UOWNER", "<@UBOT> beta release", "message")
	f.post("CONE", f.timestamp(2), "owner tool final")
	waitFollowState(t, p, f.timestamp(2), "confirmed")
	_ = followWait(t, agent.prompts)
	f.send(socket, 3, 0, "EVSEEDX", "CTWO", "UOWNER", "<@UBOT> CROSS_CHANNEL_CANARY release", "app_mention")
	f.post("CTWO", f.timestamp(3), "owner tool final")
	waitFollowState(t, p, f.timestamp(3), "confirmed")
	_ = followWait(t, agent.prompts)

	f.send(socket, 4, 1, "EVSLOW", "CONE", "UCOWORKER", "stall", "message")
	followWait(t, f.stalled)
	f.send(socket, 5, 1, "EVNEXT", "CONE", "UOWNER", "next in A", "message")
	f.send(socket, 6, 2, "EVFAST", "CONE", "UCOWORKER", "beta release", "message")
	f.post("CONE", f.timestamp(2), "follow reply: beta release")
	f.send(socket, 7, 0, "EVDM", "DTEST", "UOWNER", "DM_PRIVATE_CANARY beta", "message")
	f.post("DTEST", "", "owner DM final")
	_ = followWait(t, agent.prompts)
	f.unblock.Do(func() { close(f.release) })
	f.post("CONE", f.timestamp(1), "follow reply: stall")
	f.post("CONE", f.timestamp(1), "follow reply: next in A")
	waitFollowState(t, p, f.timestamp(5), "confirmed")

	f.send(socket, 8, 2, "EVINFORMATIONAL", "CONE", "UCOWORKER", "read this", "thread_broadcast")
	waitFollowState(t, p, f.timestamp(8), "confirmed")
	for {
		call := followWait(t, f.calls)
		if call.trigger != f.timestamp(8) {
			continue
		}
		if call.method != "/reactions.add" || call.text != "heavy_check_mark" {
			t.Fatalf("informational acknowledgement %+v", call)
		}
		break
	}
	f.send(socket, 9, 2, "EVTHANKS", "CONE", "UCOWORKER", "thanks", "message")
	call := followWait(t, f.calls)
	if call.trigger != f.timestamp(9) || call.method != "/reactions.add" || call.text != "+1" {
		t.Fatalf("thanks acknowledgement %+v", call)
	}
	f.send(socket, 10, 2, "EVSILENT", "CONE", "UCOWORKER", "ambient aside", "message")
	waitFollowState(t, p, f.timestamp(10), "confirmed")
	f.send(socket, 11, 2, "EVINVALID", "CONE", "UCOWORKER", "invalid tool", "message")
	waitFollowState(t, p, f.timestamp(11), "uncertain")
	f.send(socket, 12, 2, "EVWRONGTEAM", "CONE", "UFOREIGN", "ambient", "message")
	f.send(socket, 13, 2, "EVBOT", "CONE", "UAPP", "ambient aside", "message")
	waitFollowState(t, p, f.timestamp(13), "confirmed")
	f.send(socket, 14, 2, "EVUNAUTHORIZED", "CONE", "UCOWORKER", "/unfollow", "message")
	f.send(socket, 15, 2, "EVUNCERTAIN", "CONE", "UCOWORKER", "uncertain", "message")
	f.post("CONE", f.timestamp(2), "follow reply: uncertain")
	waitFollowState(t, p, f.timestamp(15), "uncertain")
	if err := engine.Stop(); err != nil {
		t.Fatal(err)
	}
	_ = socket.Close()
	p, _, socket = f.connect(opts, agent)
	f.send(socket, 15, 2, "EVUNCERTAINRETRY", "CONE", "UCOWORKER", "uncertain", "message")
	f.send(socket, 16, 2, "EVRESTART", "CONE", "UCOWORKER", "beta release after restart", "message")
	f.post("CONE", f.timestamp(2), "follow reply: beta release after restart")
	waitFollowState(t, p, f.timestamp(16), "confirmed")
	f.send(socket, 17, 2, "EVPENDINGREVOKE", "CONE", "UCOWORKER", "revoke pending", "message")
	followWait(t, f.revoking)
	f.send(socket, 18, 2, "EVQUEUEDREVOKE", "CONE", "UCOWORKER", "cancel this queued reply", "message")
	f.send(socket, 19, 2, "EVREVOKE", "CONE", "UOWNER", "/unfollow", "message")
	waitFollowState(t, p, f.timestamp(19), "revoked")
	waitFollowState(t, p, f.timestamp(17), "cancelled")
	waitFollowState(t, p, f.timestamp(18), "cancelled")
	f.unblockRevoking.Do(func() { close(f.releaseRevoking) })
	f.send(socket, 20, 2, "EVAFTERREVOKE", "CONE", "UCOWORKER", "should not answer", "message")
	if err := p.follow.store.db.QueryRow("SELECT COUNT(*) FROM follow_messages WHERE ts=?", f.timestamp(20)).Scan(&durable); err != nil || durable != 0 {
		t.Fatalf("revoked thread admitted a message: %d %v", durable, err)
	}
	f.send(socket, 21, 1, "EVAFTERRETRIEVAL", "CONE", "UCOWORKER", "beta release continue", "message")
	f.post("CONE", f.timestamp(1), "follow reply: beta release continue")
	waitFollowState(t, p, f.timestamp(21), "confirmed")
	var positive, revoked, informational bool
	for len(f.inference) > 0 {
		prompt := <-f.inference
		if strings.Contains(prompt, `"trigger":"beta release"`) {
			positive = strings.Contains(prompt, "alpha release")
		}
		if strings.Contains(prompt, `"trigger":"thanks"`) {
			informational = strings.Contains(prompt, `"message":"read this"`)
		}
		if strings.Contains(prompt, `"trigger":"beta release continue"`) {
			revoked = strings.Contains(prompt, "beta release after restart") || strings.Contains(prompt, `"message":"beta release"`)
		}
	}
	if !positive || revoked || !informational {
		t.Fatalf("related context selection: found same-channel candidate=%v, revoked candidate=%v, informational context=%v", positive, revoked, informational)
	}
	f.auditMu.Lock()
	defer f.auditMu.Unlock()
	posts := 0
	reactions := map[string][]string{}
	for _, call := range f.audit {
		if call.method == "/chat.postMessage" {
			posts++
		} else if call.channel == "CONE" || call.channel == "CTWO" {
			reactions[call.trigger] = append(reactions[call.trigger], call.method+" "+call.text)
		}
	}
	if posts != 10 {
		t.Fatalf("unexpected post count %d, audit %+v", posts, f.audit)
	}
	for index, want := range map[int64]string{
		1: "/reactions.add eyes,/reactions.remove eyes",
		2: "/reactions.add eyes,/reactions.remove eyes",
		3: "/reactions.add eyes,/reactions.remove eyes",
		8: "/reactions.add heavy_check_mark", 9: "/reactions.add +1",
		4: "", 5: "", 6: "", 10: "", 11: "", 12: "", 13: "", 14: "", 15: "", 16: "", 17: "", 18: "", 19: "", 20: "", 21: "",
	} {
		if got := strings.Join(reactions[f.timestamp(index)], ","); got != want {
			t.Fatalf("reactions on %d = %q, want %q", index, got, want)
		}
	}
}

func TestCUJ_S3_SlackFollowSocketBarriersAndHomeRanking(t *testing.T) {
	f := newFollowFixture(t)
	f.metadataSeen, f.metadataRelease = make(chan struct{}, 1), make(chan struct{})
	f.postSeen, f.postRelease = make(chan struct{}, 1), make(chan struct{})
	releaseOwner := make(chan struct{})
	defer func() {
		for _, release := range []chan struct{}{f.metadataRelease, f.postRelease, releaseOwner} {
			select {
			case <-release:
			default:
				close(release)
			}
		}
	}()
	agent := &followTestAgent{prompts: make(chan string, 16), ownerRelease: releaseOwner}
	p, _, socket := f.connect(f.options(), agent)
	metadata := f.write(socket, 1, 0, "EVMETA", "CSLOW", "UOWNER", "<@UBOT> metadata seed", "app_mention")
	followWait(t, f.metadataSeen)
	f.send(socket, 2, 0, "EVFAST", "CONE", "UOWNER", "<@UBOT> alpha release", "app_mention")
	f.post("CONE", f.timestamp(2), "owner tool final")
	waitFollowState(t, p, f.timestamp(2), "confirmed")
	close(f.metadataRelease)
	f.ack(socket, metadata)
	f.post("CSLOW", f.timestamp(1), "owner tool final")
	waitFollowState(t, p, f.timestamp(1), "confirmed")
	f.send(socket, 3, 0, "EVBETA", "CONE", "UOWNER", "<@UBOT> beta release", "app_mention")
	f.post("CONE", f.timestamp(3), "owner tool final")
	waitFollowState(t, p, f.timestamp(3), "confirmed")
	f.send(socket, 4, 0, "EVGAMMA", "CONE", "UOWNER", "<@UBOT> gamma release", "app_mention")
	f.post("CONE", f.timestamp(4), "owner tool final")
	waitFollowState(t, p, f.timestamp(4), "confirmed")
	for i := int64(5); i <= 6; i++ {
		agent.preferred.Store(i == 6)
		f.send(socket, i, 4, fmt.Sprintf("EVRANK%d", i), "CONE", "UCOWORKER", "compare release", "message")
		f.post("CONE", f.timestamp(4), "follow reply: compare release")
		context := followWait(t, f.inference)
		alpha, beta := strings.Index(context, "alpha release"), strings.Index(context, "beta release")
		if alpha < 0 || beta < 0 || (alpha < beta) != (i == 5) {
			t.Fatalf("private rank did not change public candidate order: %s", context)
		}
		if strings.Index(context, "gamma release") > min(alpha, beta) {
			t.Fatal("related context displaced the current thread")
		}
	}
	f.send(socket, 7, 2, "EVHOLDPOST", "CONE", "UCOWORKER", "hold post", "message")
	followWait(t, f.postSeen)
	revoke := f.write(socket, 8, 2, "EVSTOP", "CONE", "UOWNER", "/unfollow", "message")
	f.send(socket, 9, 3, "EVOTHER", "CONE", "UCOWORKER", "other room", "message")
	held := followWait(t, f.calls)
	for held.method != "/chat.postMessage" {
		held = followWait(t, f.calls)
	}
	if !strings.Contains(held.text, "hold post") {
		t.Fatalf("unexpected queued post: %+v", held)
	}
	f.post("CONE", f.timestamp(3), "follow reply: other room")
	f.send(socket, 10, 0, "EVDM", "DTEST", "UOWNER", "DM_PRIVATE_CANARY", "message")
	f.post("DTEST", "", "owner DM final")
	// Let the revoke's original admission budget expire before Slack returns.
	time.Sleep(2600 * time.Millisecond)
	close(f.postRelease)
	f.ack(socket, revoke)
	waitFollowState(t, p, f.timestamp(8), "revoked")
	f.send(socket, 11, 0, "EVEXT", "CEXT", "UOWNER", "<@UBOT> external cannot fall back", "app_mention")
	f.send(socket, 12, 0, "EVOWNER", "CONE", "UOWNER", "<@UBOT> slow explicit owner", "app_mention")
	for !strings.Contains(followWait(t, agent.prompts), "slow explicit owner") {
	}
	f.send(socket, 13, 0, "EVDMOTHER", "DTEST", "UOWNER", "DM_PRIVATE_CANARY", "message")
	f.post("DTEST", "", "owner DM final")
	close(releaseOwner)
	f.post("CONE", f.timestamp(12), "owner tool final")
	waitFollowState(t, p, f.timestamp(12), "confirmed")
	f.send(socket, 14, 0, "EVFAILOWNER", "CONE", "UOWNER", "<@UBOT> fail explicit owner", "app_mention")
	waitFollowState(t, p, f.timestamp(14), "uncertain")
}

func TestThreadFollowFinalOnlyRejectsMedia(t *testing.T) {
	p := &Platform{}
	rc := replyContext{final: &followFinal{}}
	if err := p.SendImage(context.Background(), rc, core.ImageAttachment{}); err == nil {
		t.Fatal("image bypassed final delivery")
	}
	if err := p.SendFile(context.Background(), rc, core.FileAttachment{}); err == nil {
		t.Fatal("file bypassed final delivery")
	}
}

func TestCUJ_S4_SlackConfirmedOwnerContext(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	agent := &followTestAgent{prompts: make(chan string, 16)}
	p, engine, socket := f.connect(opts, agent)
	owner := func(seq, root int64, text, answer, state string) string {
		t.Helper()
		f.send(socket, seq, root, fmt.Sprintf("EVOWNER%d", seq), "CONE", "UOWNER", "<@UBOT> "+text, "app_mention")
		prompt := followWait(t, agent.prompts)
		if root == 0 {
			root = seq
		}
		if answer != "" {
			f.post("CONE", f.timestamp(root), answer)
		}
		waitFollowState(t, p, f.timestamp(seq), state)
		return prompt
	}
	owner(1, 0, `@"old" @/tmp/old @~/old @FiLe:old @ WIRE_QUESTION_CANARY`, "WIRE_ANSWER_CANARY &lt;hello&gt; &amp; hi\nsecond line @", "confirmed")
	owner(2, 0, "OTHER_ROOT_CANARY", "owner tool final", "confirmed")
	owner(3, 1, "BAD_POST_CANARY", "uncertain owner answer", "uncertain")
	owner(4, 1, "SILENT_OWNER_CANARY", "", "confirmed")
	f.send(socket, 5, 1, "EVCOWORKER", "CONE", "UCOWORKER", "COWORKER_CANARY", "message")
	f.post("CONE", f.timestamp(1), "follow reply: COWORKER_CANARY")
	waitFollowState(t, p, f.timestamp(5), "confirmed")
	if prompt := followWait(t, f.inference); strings.Contains(prompt, "WIRE_ANSWER_CANARY") {
		t.Fatalf("owner answer entered coworker history: %s", prompt)
	}
	f.send(socket, 6, 0, "EVDM", "DTEST", "UOWNER", "DM_PRIVATE_CANARY", "message")
	_ = followWait(t, agent.prompts)
	f.post("DTEST", "", "owner DM final")

	if err := engine.Stop(); err != nil {
		t.Fatal(err)
	}
	_ = socket.Close()
	p, _, socket = f.connect(opts, agent)
	prompt := owner(7, 1, "CURRENT_OWNER_CANARY", "owner tool final", "confirmed")
	if !strings.Contains(prompt, "WIRE_QUESTION_CANARY") || !strings.Contains(prompt, "WIRE_ANSWER_CANARY &lt;hello&gt; &amp; hi") ||
		!strings.HasSuffix(prompt, "CURRENT_OWNER_CANARY") {
		t.Fatalf("restart lost the confirmed question or Slack wire answer: %q", prompt)
	}
	if strings.Contains(prompt, "@") || !strings.Contains(prompt, `\u0040`) {
		t.Fatalf("historical at signs reached the prompt without escaping: %q", prompt)
	}
	for _, forbidden := range []string{"OTHER_ROOT_CANARY", "BAD_POST_CANARY", "SILENT_OWNER_CANARY", "COWORKER_CANARY", "DM_PRIVATE_CANARY", "draft must not post"} {
		if strings.Contains(prompt, forbidden) {
			t.Fatalf("unexpected %s in owner prompt: %q", forbidden, prompt)
		}
	}
	f.send(socket, 8, 1, "EVREVOKE", "CONE", "UOWNER", "/unfollow", "message")
	waitFollowState(t, p, f.timestamp(8), "revoked")
	if prompt := owner(10, 1, "NEW_EPOCH_CANARY", "owner tool final", "confirmed"); strings.Contains(prompt, "WIRE_QUESTION_CANARY") {
		t.Fatalf("re-follow picked up revoked context: %q", prompt)
	}
	f.send(socket, 9, 1, "EVDELAYEDREVOKE", "CONE", "UOWNER", "/unfollow", "message")
	waitFollowState(t, p, f.timestamp(9), "revoked")
	if prompt := owner(11, 1, "LATEST_CANARY", "owner tool final", "confirmed"); !strings.Contains(prompt, "NEW_EPOCH_CANARY") || strings.Contains(prompt, "WIRE_QUESTION_CANARY") {
		t.Fatalf("delayed revoke did not preserve only the newer context: %q", prompt)
	}
}

func TestCUJ_S6_SlackDelegatedMentionsStayTextOnly(t *testing.T) {
	t.Run("reply echoes remain one-shot", testDelegatedReplyEchoes)
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("follow=%t", enabled), func(t *testing.T) {
			f := newFollowFixture(t)
			opts := f.options()
			opts["thread_follow"] = enabled
			opts["strict_bot_user"] = "UBOT"
			opts["mention_guest_senders"] = []string{"UGUEST"}
			opts["mention_sender_app"] = "ASENDER"
			opts["allow_from"] = "UOWNER,UGUEST,ASENDER"
			agent := &followTestAgent{prompts: make(chan string, 8)}
			p, engine, socket := f.connect(opts, agent)
			deliver := func(seq, root int64, event, channel, user, text, kind string, extra ...map[string]any) {
				f.ack(socket, f.write(socket, seq, root, event, channel, user, text, kind, extra...))
			}
			composer := func(text string) []any {
				return []any{map[string]any{
					"type": "rich_text", "elements": []any{map[string]any{
						"type": "rich_text_section", "elements": []any{
							map[string]any{"type": "user", "user_id": "UBOT"},
							map[string]any{"type": "text", "text": text},
						},
					}},
				}}
			}
			guestBlocks := map[string]any{"blocks": composer(" guest request")}
			deliver(1, 0, "EVGUEST", "CONE", "UGUEST", "<@UBOT> guest request", "app_mention", guestBlocks)
			f.post("CONE", f.timestamp(1), "follow reply: guest request")
			waitFollowState(t, p, f.timestamp(1), "confirmed")
			deliver(1, 0, "EVGUESTDUAL", "CONE", "UGUEST", "<@UBOT> guest request", "message", guestBlocks)
			app := map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER"}
			deliver(2, 0, "EVAPP", "CONE", "UAPP", "<@UBOT> app request", "message", app)
			f.post("CONE", f.timestamp(2), "follow reply: app request")
			waitFollowState(t, p, f.timestamp(2), "confirmed")
			deliver(2, 0, "EVAPPDUAL", "CONE", "UAPP", "<@UBOT> app request", "app_mention", app)
			guestPrompt, appPrompt := followWait(t, f.inference), followWait(t, f.inference)
			if !strings.Contains(guestPrompt, "UGUEST") || !strings.Contains(appPrompt, "ASENDER") ||
				strings.Contains(guestPrompt+appPrompt, "same_channel_history") {
				t.Fatalf("missing verified attribution or unexpected history: %s %s", guestPrompt, appPrompt)
			}
			for _, input := range []struct {
				user, channel, text string
				extra               map[string]any
			}{
				{"UOWNER", "CONE", "<@UBOT> owner spoof", app},
				{"UAPP", "CONE", "<@UBOT> wrong bot", map[string]any{"app_id": "ASENDER", "bot_id": "BOTHER"}},
				{"UAPP", "CONE", "<@UBOT> wrong app", map[string]any{"app_id": "AOTHER", "bot_id": "BSENDER"}},
				{"UAPP", "CONE", "<@UBOT> missing bot", map[string]any{"app_id": "ASENDER"}},
				{"UAPP", "CONE", "<@UBOT> inconsistent profile", map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER", "bot_profile": map[string]any{"app_id": "AOTHER"}}},
				{"UAPP", "CONE", "<@UBOT> app attachment", map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER", "attachments": []any{map[string]any{"text": "forbidden"}}}},
				{"UAPP", "CONE", "<@UBOT> deleted message", map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER", "subtype": "message_deleted"}},
				{"UOTHER", "CONE", "<@UBOT> mismatched bot user", app},
				{"UAPP", "CONE", "<@UBOT> /unfollow", app},
				{"UAPP", "CONE", "app without mention", app},
				{"UAPP", "CONE", "<@UBOT> foreign app", map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER", "team": "TOUTSIDE"}},
				{"UBOT", "CONE", "<@UBOT> self loop", map[string]any{"app_id": "ASENDER", "bot_id": "BTEST"}},
				{"UGUEST", "CONE", "<@UBOT> file", map[string]any{"files": []any{map[string]any{"id": "FTEST"}}}},
				{"UGUEST", "CONE", "<@UBOT> interactive", map[string]any{"blocks": []any{map[string]any{"type": "actions", "elements": []any{map[string]any{"type": "button", "action_id": "synthetic"}}}}}},
				{"UGUEST", "CONE", "<@UBOT> malformed blocks", map[string]any{"blocks": map[string]any{"type": "rich_text"}}},
				{"UGUEST", "CONE", "<@UBOT> malformed rich text", map[string]any{"blocks": []any{map[string]any{"type": "rich_text", "elements": "invalid"}}}},
				{"UGUEST", "CONE", "no explicit mention in text", guestBlocks},
				{"UGUEST", "CONE", "<@UBOT> file with composer blocks", map[string]any{"blocks": composer(" file"), "files": []any{map[string]any{"id": "FTEST"}}}},

				{"UGUEST", "CONE", "<@UBOT> /unfollow", nil},
				{"UGUEST", "COTHER", "<@UBOT> wrong channel", nil},
				{"UGUEST", "DTEST", "<@UBOT> guest DM", nil},
			} {
				seq := 3 + f.sequence.Add(1)
				deliver(seq, 1, fmt.Sprintf("EVBAD%d", seq), input.channel, input.user, input.text, "app_mention", input.extra)
			}
			deliver(30, 2, "EVRATE", "CONE", "UAPP", "<@UBOT> rate limit", "app_mention", app)
			deliver(31, 1, "EVAMBIENT", "CONE", "UCOWORKER", "outside followed root", "message")
			if err := engine.Stop(); err != nil {
				t.Fatal(err)
			}
			_ = socket.Close()
			p, _, socket = f.connect(opts, agent)
			deliver(1, 0, "EVAFTERRESTART", "CONE", "UGUEST", "<@UBOT> guest request", "message")
			deliver(2, 0, "EVAPPRESTART", "CONE", "UAPP", "<@UBOT> app request", "app_mention", app)
			deliver(32, 0, "EVDM", "DTEST", "UOWNER", "DM_PRIVATE_CANARY", "message")
			if prompt := followWait(t, agent.prompts); !strings.Contains(prompt, "DM_PRIVATE_CANARY") {
				t.Fatalf("non-owner reached privileged route: %s", prompt)
			}
			f.post("DTEST", "", "owner DM final")
			var rows int
			if err := p.follow.store.db.QueryRow("SELECT COUNT(*) FROM follow_messages").Scan(&rows); err != nil || rows != 2 {
				t.Fatalf("delegated dedupe or rejection failed: rows=%d %v", rows, err)
			}
			for _, root := range []int64{1, 2} {
				o := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CONE", Thread: f.timestamp(root)}
				if active, err := p.follow.store.active(context.Background(), o); err != nil || active {
					t.Fatalf("delegated mention unexpectedly started a follow: %v %v", active, err)
				}
			}
			deliver(33, 0, "EVOWNER", "CONE", "UOWNER", "<@UBOT> OWNER_HISTORY_CANARY", "app_mention")
			if prompt := followWait(t, agent.prompts); !strings.Contains(prompt, "OWNER_HISTORY_CANARY") {
				t.Fatalf("owner mention did not reach its engine: %q", prompt)
			}
			f.post("CONE", f.timestamp(33), "owner tool final")
			if enabled {
				waitFollowState(t, p, f.timestamp(33), "confirmed")
			}
			blockCanary := map[string]any{"blocks": composer(" IGNORED_BLOCK_CANARY")}
			deliver(34, 33, "EVDELEGATEDACTIVE", "CONE", "UGUEST", "<@UBOT> active root", "message", blockCanary)
			deliver(34, 33, "EVDELEGATEDACTIVEDUAL", "CONE", "UGUEST", "<@UBOT> active root", "app_mention", blockCanary)
			f.post("CONE", f.timestamp(33), "follow reply: active root")
			waitFollowState(t, p, f.timestamp(34), "confirmed")
			if prompt := followWait(t, f.inference); strings.Contains(prompt, "OWNER_HISTORY_CANARY") || strings.Contains(prompt, "owner tool final") || strings.Contains(prompt, "IGNORED_BLOCK_CANARY") {
				t.Fatalf("owner context crossed into delegated inference: %q", prompt)
			}
			deliver(35, 33, "EVINVALIDTOOLS", "CONE", "UGUEST", "<@UBOT> invalid tool", "app_mention")
			waitFollowState(t, p, f.timestamp(35), "uncertain")
			_ = followWait(t, f.inference)
			if enabled {
				deliver(36, 33, "EVGUESTAMBIENT", "CONE", "UGUEST", "guest without mention", "message")
				f.post("CONE", f.timestamp(33), "follow reply: guest without mention")
				if prompt := followWait(t, f.inference); !strings.Contains(prompt, "guest without mention") {
					t.Fatalf("guest reply did not enter ordinary participation: %q", prompt)
				}
				deliver(37, 33, "EVORDINARY", "CONE", "UCOWORKER", "coworker follow-up", "message")
				f.post("CONE", f.timestamp(33), "follow reply: coworker follow-up")
				if prompt := followWait(t, f.inference); strings.Contains(prompt, "active root") {
					t.Fatalf("delegated exchange entered channel retrieval: %q", prompt)
				}
			}
			select {
			case prompt := <-agent.prompts:
				t.Fatalf("unexpected privileged prompt: %s", prompt)
			default:
			}

		})
	}
}

func TestStrictSenderCompatibilityFailsClosedWithoutResponder(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	delete(opts, "thread_follow_model_url")
	opts["thread_follow"] = false
	opts["strict_bot_user"] = "UBOT"
	opts["mention_guest_senders"] = []string{"UGUEST"}
	opts["mention_sender_app"] = "ASENDER"
	opts["allow_from"] = "UOWNER,UGUEST,ASENDER"
	agent := &followTestAgent{prompts: make(chan string, 4)}
	p, _, socket := f.connect(opts, agent)
	if p.follow != nil {
		t.Fatal("unexpected responder without configured transport")
	}
	f.send(socket, 1, 0, "EVGUEST", "CONE", "UGUEST", "<@UBOT> no responder", "app_mention")
	f.ack(socket, f.write(socket, 2, 0, "EVAPP", "CONE", "UAPP", "<@UBOT> no responder", "app_mention",
		map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER"}))
	f.send(socket, 3, 0, "EVOWNER", "DTEST", "UOWNER", "DM_PRIVATE_CANARY", "message")
	if prompt := followWait(t, agent.prompts); !strings.Contains(prompt, "DM_PRIVATE_CANARY") {
		t.Fatalf("non-owner used owner engine without configured responder: %q", prompt)
	}
	f.post("DTEST", "", "owner DM final")
}

func TestStrictSenderCompatibilityPinsAuthenticatedBot(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	opts["strict_bot_user"] = "UOTHERBOT"
	raw, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	p := raw.(*Platform)
	if err := p.start(func(core.Platform, *core.Message) {}, f.api.URL+"/"); err == nil ||
		!strings.Contains(err.Error(), "could not verify") {
		t.Fatalf("mismatched authenticated bot was accepted: %v", err)
	}
}

type sharedFollowAgent struct {
	*followTestAgent
	requests chan core.SharedReplyOrigin
	history  chan []core.SharedExchange
	answer   func(context.Context, string) (string, error)
}

func (a *sharedFollowAgent) SharedAnswer(ctx context.Context, chats []string, origin core.SharedReplyOrigin, text string, history ...core.SharedExchange) (string, error) {
	a.requests <- origin
	a.history <- history
	if len(chats) != 2 {
		return "", fmt.Errorf("unexpected chat capacity %d", len(chats))
	}
	if a.answer != nil {
		return a.answer(ctx, text)
	}
	switch text {
	case "routine status update":
		return "Fixture completed the routine update.", nil
	case "oversized encoded request":
		return "", core.ErrSharedInputTooLarge
	case "sensitive status update":
		return "Fixture waiting for explicit owner confirmation.", nil
	default:
		return "", fmt.Errorf("unexpected shared request")
	}
}

func TestCUJ_S7_SlackSharedBotInitialReplies(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	delete(opts, "thread_follow_model_url")
	delete(opts, "thread_follow_model")
	opts["thread_follow_bot_chats"] = []any{
		"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
		"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
	}
	opts["mention_sender_app"] = "ASENDER"
	opts["allow_from"] = "UOWNER,ASENDER"
	agent := &sharedFollowAgent{
		followTestAgent: &followTestAgent{prompts: make(chan string, 8)},
		requests:        make(chan core.SharedReplyOrigin, 8),
		history:         make(chan []core.SharedExchange, 8),
	}
	p, _, socket := f.connect(opts, agent)
	f.send(socket, 1, 0, "EVSHAREDSEED", "CONE", "UOWNER", "<@UBOT> seed", "app_mention")
	f.post("CONE", f.timestamp(1), "owner tool final")
	waitFollowState(t, p, f.timestamp(1), "confirmed")
	f.send(socket, 2, 1, "EVSHAREDROUTINE", "CONE", "UCOWORKER", "routine status update", "message")
	f.post("CONE", f.timestamp(1), "Fixture completed the routine update.")
	if o := followWait(t, agent.requests); o.User != "UCOWORKER" || o.Event != "EVSHAREDROUTINE" || o.Thread != f.timestamp(1) {
		t.Fatalf("wrong shared origin: %+v", o)
	}
	if history := followWait(t, agent.history); len(history) != 1 || history[0].Question != "seed" || history[0].Answer != "owner tool final" {
		t.Fatalf("missing confirmed seed context: %+v", history)
	}
	f.send(socket, 2, 1, "EVSHAREDDUAL", "CONE", "UCOWORKER", "routine status update", "message")
	f.send(socket, 3, 1, "EVSHAREDSENSITIVE", "CONE", "UCOWORKER", "sensitive status update", "message")
	f.post("CONE", f.timestamp(1), "Fixture waiting for explicit owner confirmation.")
	if o := followWait(t, agent.requests); o.Event != "EVSHAREDSENSITIVE" {
		t.Fatalf("duplicate or wrong request: %+v", o)
	}
	if history := followWait(t, agent.history); len(history) != 2 ||
		history[1].Question != "routine status update" || history[1].Answer != "Fixture completed the routine update." {
		t.Fatalf("missing confirmed same-thread exchange: %+v", history)
	}
	f.send(socket, 4, 0, "EVSHAREDDM", "DTEST", "UOWNER", "DM_PRIVATE_CANARY shared regression", "message")
	f.post("DTEST", "", "owner DM final")
	f.send(socket, 5, 1, "EVSHAREDREVOKE", "CONE", "UOWNER", "/unfollow", "message")
	f.send(socket, 6, 1, "EVSHAREDREVOKED", "CONE", "UCOWORKER", "routine status update", "message")
	app := map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER"}
	f.ack(socket, f.write(socket, 7, 0, "EVSHAREDAPP", "CONE", "UAPP", "<@UBOT> routine status update", "message", app))
	f.post("CONE", f.timestamp(7), "Fixture completed the routine update.")
	if o := followWait(t, agent.requests); o.User != "UAPP" || o.SenderApp != "ASENDER" || o.SenderBot != "BSENDER" {
		t.Fatalf("missing verified app origin: %+v", o)
	}
	f.ack(socket, f.write(socket, 8, 0, "EVSHAREDEXTERNAL", "CEXT", "UAPP", "<@UBOT> routine status update", "message", app))
	f.ack(socket, f.write(socket, 9, 0, "EVUNMAPPED", "CTWO", "UAPP", "<@UBOT> routine status update", "message", app))
	f.post("CTWO", f.timestamp(9), "Fixture completed the routine update.")
	if o := followWait(t, agent.requests); o.Channel != "CTWO" || o.Event != "EVUNMAPPED" {
		t.Fatalf("pool failed to route the additional channel: %+v", o)
	}
	if history := followWait(t, agent.history); len(history) != 0 {
		t.Fatalf("delegated turn received added history: %+v", history)
	}
	var found int
	if err := p.follow.store.db.QueryRow("SELECT count(*) FROM follow_messages WHERE ts=?", f.timestamp(8)).Scan(&found); err != nil || found != 0 {
		t.Fatalf("external app request consumed durable admission: %d, %v", found, err)
	}
	f.send(socket, 10, 0, "EVNEWSEED", "CONE", "UOWNER", "<@UBOT> new seed", "app_mention")
	f.post("CONE", f.timestamp(10), "owner tool final")
	waitFollowState(t, p, f.timestamp(10), "confirmed")
	f.send(socket, 11, 10, "EVTOOLARGE", "CONE", "UCOWORKER", "oversized encoded request", "message")
	f.post("CONE", f.timestamp(10), "This message is too large")
	if o := followWait(t, agent.requests); o.Event != "EVTOOLARGE" {
		t.Fatalf("wrong input limit notice origin: %+v", o)
	}
	if history := followWait(t, agent.history); len(history) != 0 {
		t.Fatalf("delegated turn received added history: %+v", history)
	}
	if history := followWait(t, agent.history); len(history) != 1 || history[0].Question != "new seed" {
		t.Fatalf("context crossed a thread boundary: %+v", history)
	}
	select {
	case o := <-agent.requests:
		t.Fatalf("unexpected request after revoke or from external channel: %+v", o)
	case <-f.inference:
		t.Fatal("unexpected text-only inference")
	case <-time.After(60 * time.Millisecond):
	}
}

func TestCUJ_S8_SlackSharedPoolDispatchesIndependentRoots(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	delete(opts, "thread_follow_model_url")
	delete(opts, "thread_follow_model")
	opts["thread_follow_bot_chats"] = []string{
		"cccccccc-cccc-cccc-cccc-cccccccccccc",
		"dddddddd-dddd-dddd-dddd-dddddddddddd",
	}
	releaseA := make(chan struct{})
	agent := &sharedFollowAgent{
		followTestAgent: &followTestAgent{prompts: make(chan string, 8)},
		requests:        make(chan core.SharedReplyOrigin, 8),
		history:         make(chan []core.SharedExchange, 8),
		answer: func(ctx context.Context, input string) (string, error) {
			if input == "hold A" {
				select {
				case <-releaseA:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			return "fixture " + input, nil
		},
	}
	p, _, socket := f.connect(opts, agent)
	f.send(socket, 1, 0, "EVPOOLSEEDA", "CONE", "UOWNER", "<@UBOT> seed A", "app_mention")
	f.post("CONE", f.timestamp(1), "owner tool final")
	waitFollowState(t, p, f.timestamp(1), "confirmed")
	f.send(socket, 2, 0, "EVPOOLSEEDB", "CONE", "UOWNER", "<@UBOT> seed B", "app_mention")
	f.post("CONE", f.timestamp(2), "owner tool final")
	waitFollowState(t, p, f.timestamp(2), "confirmed")

	f.send(socket, 3, 1, "EVPOOLHOLDA", "CONE", "UCOWORKER", "hold A", "message")
	if o := followWait(t, agent.requests); o.Event != "EVPOOLHOLDA" {
		t.Fatalf("root A did not reach barrier: %+v", o)
	}
	f.send(socket, 4, 1, "EVPOOLNEXTA", "CONE", "UCOWORKER", "next A", "message")
	f.send(socket, 5, 2, "EVPOOLFASTB", "CONE", "UCOWORKER", "fast B", "message")
	if o := followWait(t, agent.requests); o.Event != "EVPOOLFASTB" || o.Thread != f.timestamp(2) {
		t.Fatalf("another root blocked or root A lost FIFO: %+v", o)
	}
	f.post("CONE", f.timestamp(2), "fixture fast B")
	f.send(socket, 6, 0, "EVPOOLDM", "DTEST", "UOWNER", "DM_PRIVATE_CANARY pool overlap", "message")
	f.post("DTEST", "", "owner DM final")

	close(releaseA)
	f.post("CONE", f.timestamp(1), "fixture hold A")
	if o := followWait(t, agent.requests); o.Event != "EVPOOLNEXTA" {
		t.Fatalf("root A's next request lost FIFO: %+v", o)
	}
	f.post("CONE", f.timestamp(1), "fixture next A")
	waitFollowState(t, p, f.timestamp(4), "confirmed")
}

func TestThreadFollowOwnBotReplyThroughSocket(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	opts["mention_channels"] = []any{"CONE", "CTWO", "GPRIVATE", "CEXT", "CSHARED", "CNONMEMBER"}
	p, engine, socket := f.connect(opts, &followTestAgent{prompts: make(chan string, 16)})
	own := map[string]any{"bot_id": "BTEST", "app_id": "ATEST"}
	check := func(p *Platform, channel string, root int64, want bool) {
		t.Helper()
		got, err := p.follow.store.active(context.Background(), core.BoundOrigin{
			App: "ATEST", Team: "TTEST", Channel: channel, Thread: f.timestamp(root),
		})
		if err != nil || got != want {
			t.Fatalf("follow state for %s/%d = %v, %v; want %v", channel, root, got, err, want)
		}
	}
	for i, tc := range []struct {
		channel string
		user    string
		root    int64
		fields  map[string]any
	}{
		{"CONE", "UBOT", 0, own},
		{"CEXT", "UBOT", 1, own},
		{"CSHARED", "UBOT", 1, own},
		{"CNONMEMBER", "UBOT", 1, own},
		{"COTHER", "UBOT", 1, own},
		{"DTEST", "UBOT", 1, own},
		{"CONE", "UBOT", 1, map[string]any{"bot_id": "BOTHER", "app_id": "ATEST"}},
		{"CONE", "UBOT", 1, map[string]any{"bot_id": "BTEST", "app_id": "ASENDER"}},
		{"CONE", "UOWNER", 1, own},
		{"CONE", "UBOT", 1, map[string]any{"bot_id": "BTEST", "source_team": "TOUTSIDE"}},
		{"CONE", "UBOT", 1, map[string]any{"bot_id": "BTEST", "subtype": "message_changed"}},
		{"CONE", "UBOT", 1, map[string]any{"bot_id": "BTEST", "bot_profile": map[string]any{"id": "BOTHER"}}},
	} {
		seq := int64(i + 10)
		f.ack(socket, f.write(socket, seq, tc.root, fmt.Sprintf("EVNEG%d", i), tc.channel, tc.user, "<@UBOT> ignore", "message", tc.fields))
		root := tc.root
		if root == 0 {
			root = seq
		}
		check(p, tc.channel, root, false)
	}
	f.ack(socket, f.write(socket, 30, 1, "EVOWN", "CONE", "UBOT", "<@UBOT> external reply", "message", own))
	check(p, "CONE", 1, true)
	f.ack(socket, f.write(socket, 30, 1, "EVOWNDUP", "CONE", "UBOT", "<@UBOT> external reply", "thread_broadcast", own))
	f.ack(socket, f.write(socket, 31, 2, "EVOWNPRIVATE", "GPRIVATE", "", "second external reply", "message",
		map[string]any{"bot_id": "BTEST", "channel_type": "group", "subtype": "bot_message"}))
	check(p, "GPRIVATE", 2, true)
	var queued int
	if err := p.follow.store.db.QueryRow("SELECT COUNT(*) FROM follow_messages").Scan(&queued); err != nil || queued != 0 {
		t.Fatalf("bot replies wrote %d turns: %v", queued, err)
	}
	f.auditMu.Lock()
	effects := len(f.audit)
	f.auditMu.Unlock()
	if effects != 0 {
		t.Fatalf("bot callbacks produced %d Slack posts or reactions", effects)
	}

	if err := engine.Stop(); err != nil {
		t.Fatal(err)
	}
	p, _, socket = f.connect(opts, &followTestAgent{prompts: make(chan string, 16)})
	check(p, "GPRIVATE", 2, true)
	f.send(socket, 32, 1, "EVHUMAN", "CONE", "UCOWORKER", "follow-up without a mention", "message")
	f.post("CONE", f.timestamp(1), "follow reply: follow-up without a mention")
	waitFollowState(t, p, f.timestamp(32), "confirmed")
	_ = followWait(t, f.inference)
	f.send(socket, 33, 1, "EVTHANKSOWN", "CONE", "UCOWORKER", "thanks", "message")
	if prompt := followWait(t, f.inference); !strings.Contains(prompt, "follow-up without a mention") {
		t.Fatal("follow-up did not use existing thread history")
	}
	waitFollowState(t, p, f.timestamp(33), "confirmed")
	for {
		call := followWait(t, f.calls)
		if call.trigger == f.timestamp(33) && call.method == "/reactions.add" && call.text == "+1" {
			break
		}
	}
	f.send(socket, 35, 1, "EVUNFOLLOWOWN", "CONE", "UOWNER", "/unfollow", "message")
	f.ack(socket, f.write(socket, 34, 1, "EVLATEOWN", "CONE", "UBOT", "delayed echo", "message", own))
	f.ack(socket, f.write(socket, 10001, 1, "EVLOCALECHO", "CONE", "UBOT", "follow reply: follow-up without a mention", "message", own))
	check(p, "CONE", 1, false)
	f.send(socket, 36, 1, "EVAFTERSTOP", "CONE", "UCOWORKER", "should be ignored", "message")
	if err := p.follow.store.db.QueryRow("SELECT COUNT(*) FROM follow_messages WHERE ts=?", f.timestamp(36)).Scan(&queued); err != nil || queued != 0 {
		t.Fatalf("follow-up after unfollow wrote %d turns: %v", queued, err)
	}
}

func testDelegatedReplyEchoes(t *testing.T) {
	for _, tc := range []struct {
		name, user, request, state string
		extra                      map[string]any
		early, restart             bool
	}{
		{name: "guest confirmed", user: "UGUEST", request: "guest request", state: "confirmed"},
		{name: "app early", user: "UAPP", request: "hold post", state: "confirmed", early: true,
			extra: map[string]any{"app_id": "ASENDER", "bot_id": "BSENDER"}},
		{name: "guest early uncertain", user: "UGUEST", request: "hold post uncertain", state: "uncertain", early: true, restart: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFollowFixture(t)
			opts := f.options()
			opts["mention_guest_senders"] = []string{"UGUEST"}
			opts["mention_sender_app"] = "ASENDER"
			opts["allow_from"] = "UOWNER,UGUEST,ASENDER"
			var releasePost func()
			if tc.early {
				f.postSeen, f.postRelease = make(chan struct{}, 1), make(chan struct{})
				var release sync.Once
				releasePost = func() { release.Do(func() { close(f.postRelease) }) }
				defer releasePost()
			}
			testDelegatedReplyEcho(t, f, opts, tc.user, tc.request, tc.state, tc.extra, releasePost, tc.restart)
		})
	}
	t.Run("guest inference failed before posting", func(t *testing.T) {
		f := newFollowFixture(t)
		opts := f.options()
		opts["mention_guest_senders"] = []string{"UGUEST"}
		opts["allow_from"] = "UOWNER,UGUEST"
		p, _, socket := f.connect(opts, &followTestAgent{prompts: make(chan string, 16)})
		f.send(socket, 1, 0, "EVFAIL", "CONE", "UGUEST", "<@UBOT> invalid tool", "message")
		waitFollowState(t, p, f.timestamp(1), "uncertain")
		f.ack(socket, f.write(socket, 2, 1, "EVINDEPENDENT", "CONE", "UBOT", "duty follow-up", "message",
			map[string]any{"bot_id": "BTEST", "app_id": "ATEST"}))
		o := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CONE", Thread: f.timestamp(1)}
		if active, err := p.follow.store.active(context.Background(), o); err != nil || !active {
			t.Fatalf("a failed inference without a post blocked an independent reply: %v, %v", active, err)
		}
	})
}

func testDelegatedReplyEcho(t *testing.T, f *followFixture, opts map[string]any, user, request, state string, extra map[string]any, release func(), restart bool) {
	t.Helper()
	p, engine, socket := f.connect(opts, &followTestAgent{prompts: make(chan string, 16)})
	f.ack(socket, f.write(socket, 5, 1, "EVDELEGATED", "CONE", user, "<@UBOT> "+request, "message", extra))
	echo := "follow reply: " + request
	f.post("CONE", f.timestamp(1), echo)
	own := map[string]any{"bot_id": "BTEST", "app_id": "ATEST"}
	if release != nil {
		followWait(t, f.postSeen)
	} else {
		waitFollowState(t, p, f.timestamp(5), state)
	}
	echoEnvelope := f.write(socket, 10001, 1, "EVECHO", "CONE", "UBOT", echo, "message", own)
	if release == nil {
		f.ack(socket, echoEnvelope)
	} else {
		// A different root reaches ingress while the delegated post still
		// has no receipt. A buggy implementation can acknowledge the echo
		// before the barrier, so accept either order for this check.
		barrier := f.write(socket, 10002, 2, "EVBARRIER", "CTWO", "UBOT", "other root", "message", own)
		first := f.readAck(socket)
		switch first {
		case echoEnvelope:
			f.ack(socket, barrier)
			release()
		case barrier:
			release()
			f.ack(socket, echoEnvelope)
		default:
			t.Fatalf("unexpected acknowledgement %q", first)
		}
	}
	waitFollowState(t, p, f.timestamp(5), state)
	if restart {
		if err := engine.Stop(); err != nil {
			t.Fatal(err)
		}
		p, _, socket = f.connect(opts, &followTestAgent{prompts: make(chan string, 16)})
		f.ack(socket, f.write(socket, 10001, 1, "EVREPLAY", "CONE", "UBOT", echo, "thread_broadcast", own))
	}
	o := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CONE", Thread: f.timestamp(1)}
	if active, err := p.follow.store.active(context.Background(), o); err != nil || active {
		t.Fatalf("delegated reply echo activated ambient follow: %v, %v", active, err)
	}
	f.send(socket, 10003, 1, "EVAMBIENT", "CONE", "UCOWORKER", "ambient after a delegated reply", "message")
	var rows int
	if err := p.follow.store.db.QueryRow("SELECT COUNT(*) FROM follow_messages WHERE ts=?", f.timestamp(10003)).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("ambient turn after delegated reply: %d, %v", rows, err)
	}
	// A different confirmed receipt timestamp, or a Slack timestamp before
	// the delegated request itself, distinguishes an independent post.
	independent := int64(10004)
	if state == "uncertain" {
		independent = 4
	}
	f.ack(socket, f.write(socket, independent, 1, "EVINDEPENDENT", "CONE", "UBOT", echo, "message", own))
	if active, err := p.follow.store.active(context.Background(), o); err != nil || !active {
		t.Fatalf("independent bot reply did not activate follow: %v, %v", active, err)
	}
}

func TestCUJ_S10_SlackFollowEvaluatesParticipants(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	opts["thread_follow_bot_chats"] = []string{
		"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
		"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
	}
	opts["mention_guest_senders"] = []string{"UGUEST"}
	opts["allow_from"] = "UOWNER"
	agent := &sharedFollowAgent{
		followTestAgent: &followTestAgent{prompts: make(chan string, 8)},
		requests:        make(chan core.SharedReplyOrigin, 16),
		history:         make(chan []core.SharedExchange, 16),
		answer: func(_ context.Context, input string) (string, error) {
			switch input {
			case "thanks":
				return core.SharedReplyThanks, nil
			case "[File shared]":
				return core.SharedReplyInformational, nil
			case "quiet update":
				return core.SharedReplySilent, nil
			default:
				return "", fmt.Errorf("unexpected participant input %q", input)
			}
		},
	}
	p, engine, socket := f.connect(opts, agent)
	f.send(socket, 1, 0, "EVPARTSEED", "CONE", "UOWNER", "<@UBOT> seed", "app_mention")
	f.post("CONE", f.timestamp(1), "owner tool final")
	waitFollowState(t, p, f.timestamp(1), "confirmed")
	send := func(seq, root int64, id, user, input string, fields map[string]any) {
		t.Helper()
		f.ack(socket, f.write(socket, seq, root, id, "CONE", user, input, "message", fields))
	}
	bot := map[string]any{"subtype": "bot_message", "bot_id": "BFIXTURE", "app_id": "AFIXTURE", "user": nil,
		"blocks": []any{map[string]any{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": "metadata"}}}}
	assertOrigin := func(event, user, app, bot string) {
		t.Helper()
		o := followWait(t, agent.requests)
		if o.Event != event || o.User != user || o.SenderApp != app || o.SenderBot != bot || o.Thread != f.timestamp(1) ||
			o.Automated != (app != "" || bot != "") {
			t.Fatalf("unexpected participant origin: %+v", o)
		}
	}
	assertSafe := func(trigger string) {
		t.Helper()
		var request struct {
			Trigger string `json:"trigger"`
			Sender  string `json:"verified_sender"`
		}
		payload := followWait(t, f.inference)
		if err := json.Unmarshal([]byte(payload), &request); err != nil || request.Trigger != trigger ||
			request.Sender != "Automated Slack sender AFIXTURE BFIXTURE" {
			t.Fatalf("wrong tool-free request: %q, %v", payload, err)
		}
	}
	send(2, 1, "EVPARTBOT", "", "<@UOWNER> fixture status", bot)
	assertSafe("<@UOWNER> fixture status")
	f.post("CONE", f.timestamp(1), "fixture status reply")
	waitFollowState(t, p, f.timestamp(2), "confirmed")
	if err := engine.Stop(); err != nil {
		t.Fatal(err)
	}
	_ = socket.Close()
	p, _, socket = f.connect(opts, agent)
	send(2, 1, "EVPARTDUP", "", "<@UOWNER> fixture status", bot)
	profileBot := map[string]any{"subtype": "bot_message", "user": nil, "bot_profile": map[string]any{"id": "BFIXTURE", "app_id": "AFIXTURE", "team_id": "TTEST"}}
	send(3, 1, "EVPARTDISTINCT", "", "distinct app question", profileBot)
	assertSafe("distinct app question")
	f.post("CONE", f.timestamp(1), "second app answer")
	waitFollowState(t, p, f.timestamp(3), "confirmed")
	send(4, 1, "EVPARTLOOP", "", "<@UOWNER> fixture status", bot)
	assertSafe("<@UOWNER> fixture status")
	waitFollowState(t, p, f.timestamp(4), "confirmed")
	// Automated reactions do not consume the text reply budget.
	send(17, 1, "EVPARTBOTTHANKS", "", "thanks", bot)
	assertSafe("thanks")
	waitFollowState(t, p, f.timestamp(17), "confirmed")
	botFile := map[string]any{"subtype": "file_share", "app_id": "AFIXTURE", "bot_id": "BFIXTURE", "user": nil,
		"files": []any{map[string]any{"id": "FFIXTURE"}}}
	send(18, 1, "EVPARTBOTFILE", "", "", botFile)
	assertSafe(participantFileNotice)
	waitFollowState(t, p, f.timestamp(18), "confirmed")
	send(19, 1, "EVPARTBOTRICH", "", "", bot)
	assertSafe(participantRichNotice)
	waitFollowState(t, p, f.timestamp(19), "confirmed")
	send(5, 1, "EVPARTGUEST", "UGUEST", "thanks", nil)
	assertOrigin("EVPARTGUEST", "UGUEST", "", "")
	waitFollowState(t, p, f.timestamp(5), "confirmed")
	file := map[string]any{"subtype": "file_share", "files": []any{map[string]any{"id": "FFIXTURE", "url_private": "https://example.invalid/private"}}}
	send(6, 1, "EVPARTFILE", "UCOWORKER", "", file)
	assertOrigin("EVPARTFILE", "UCOWORKER", "", "")
	waitFollowState(t, p, f.timestamp(6), "confirmed")
	for {
		if call := followWait(t, f.calls); call.trigger == f.timestamp(6) {
			break
		}
	}
	send(7, 1, "EVPARTTEXTFILE", "UCOWORKER", "quiet update", file)
	assertOrigin("EVPARTTEXTFILE", "UCOWORKER", "", "")
	waitFollowState(t, p, f.timestamp(7), "confirmed")
	send(8, 1, "EVPARTDIRECT", "", "<@UBOT> automated follow-up", bot)
	send(9, 1, "EVPARTGUESTDIRECT", "UGUEST", "<@UBOT> thanks", nil)
	send(10, 1, "EVPARTCOMMAND", "", "/unfollow", bot)
	own := map[string]any{"subtype": "bot_message", "bot_id": "BTEST", "app_id": "ATEST", "user": nil}
	send(11, 1, "EVPARTOWN", "", "automated follow-up", own)
	send(12, 0, "EVPARTTOP", "", "automated follow-up", bot)
	send(13, 11, "EVPARTINACTIVE", "", "automated follow-up", bot)
	blockMention := map[string]any{"blocks": []any{map[string]any{
		"type": "section", "text": map[string]any{"type": "mrkdwn", "text": "<@UBOT> thanks"},
	}}}
	send(14, 1, "EVPARTBLOCKDIRECT", "UGUEST", "thanks", blockMention)
	revokeBlocks := map[string]any{"blocks": []any{map[string]any{
		"type": "rich_text", "elements": []any{map[string]any{
			"type": "rich_text_section", "elements": []any{map[string]any{"type": "text", "text": "/unfollow"}},
		}},
	}}}
	send(15, 1, "EVPARTREVOKE", "UOWNER", "/unfollow", revokeBlocks)
	waitFollowState(t, p, f.timestamp(15), "revoked")
	send(16, 1, "EVPARTREVOKED", "", "automated follow-up", bot)
	var count int
	if err := p.follow.store.db.QueryRow("SELECT count(*) FROM follow_messages WHERE ts BETWEEN ? AND ? AND state<>'revoked'", f.timestamp(8), f.timestamp(16)).Scan(&count); err != nil || count != 0 {
		t.Fatalf("negative control admitted: count=%d, err=%v", count, err)
	}
	select {
	case o := <-agent.requests:
		t.Fatalf("unexpected shared-pool request: %+v", o)
	default:
	}
	f.auditMu.Lock()
	defer f.auditMu.Unlock()
	outputs := map[string]string{}
	firstReplies := 0
	for _, call := range f.audit {
		if call.method == "/reactions.add" {
			outputs[call.trigger] = call.text
		}
		if call.text == "fixture status reply" {
			firstReplies++
		}
	}
	if firstReplies != 1 {
		t.Errorf("rapid automated repeat produced %d total replies, want 1", firstReplies)
	}
	if outputs[f.timestamp(5)] != "+1" || outputs[f.timestamp(6)] != "heavy_check_mark" ||
		outputs[f.timestamp(17)] != "+1" || outputs[f.timestamp(18)] != "heavy_check_mark" || outputs[f.timestamp(19)] != "heavy_check_mark" {
		t.Fatalf("missing participant reactions: %v", outputs)
	}
}

func TestCUJ_S11_SlackAutomationRevalidatesIdentityBeforeInference(t *testing.T) {
	f := newFollowFixture(t)
	p, _, socket := f.connect(f.options(), &followTestAgent{prompts: make(chan string, 8)})
	f.send(socket, 1, 0, "EVGUARDSEED", "CONE", "UOWNER", "<@UBOT> seed", "app_mention")
	f.post("CONE", f.timestamp(1), "owner tool final")
	waitFollowState(t, p, f.timestamp(1), "confirmed")
	f.send(socket, 2, 1, "EVGUARDWAIT", "CONE", "UCOWORKER", "stall", "message")
	followWait(t, f.stalled)
	_ = followWait(t, f.inference)
	bot := map[string]any{"subtype": "bot_message", "bot_id": "BFIXTURE", "app_id": "AFIXTURE"}
	send := func(seq int64, id, user string, fields map[string]any) {
		t.Helper()
		f.ack(socket, f.write(socket, seq, 1, id, "CONE", user, "thanks", "message", fields))
	}
	send(3, "EVGUARDFLIP", "UFLIPBOT", bot)
	waitFollowState(t, p, f.timestamp(3), "queued")
	f.automatedUserForeign.Store(true)
	send(4, "EVGUARDFOREIGN", "UFOREIGNBOT", bot)
	send(5, "EVGUARDHUMAN", "UOWNER", bot)
	send(6, "EVGUARDEMPTY", "", nil)
	send(7, "EVGUARDPROFILESELF", "", map[string]any{"subtype": "bot_message",
		"bot_profile": map[string]any{"id": "BTEST", "app_id": "ATEST", "team_id": "TTEST"}})
	send(8, "EVGUARDPROFILECONFLICT", "", map[string]any{"subtype": "bot_message", "bot_id": "BFIXTURE",
		"bot_profile": map[string]any{"id": "BOTHER", "app_id": "AFIXTURE", "team_id": "TTEST"}})
	send(9, "EVGUARDATTACHMENT", "UCOWORKER", map[string]any{"attachments": []any{map[string]any{
		"blocks": []any{map[string]any{"type": "section", "fields": []any{
			map[string]any{"type": "mrkdwn", "text": "<@UBOT> thanks"},
		}}},
	}}})
	f.unblock.Do(func() { close(f.release) })
	f.post("CONE", f.timestamp(1), "follow reply: stall")
	waitFollowState(t, p, f.timestamp(3), "uncertain")
	send(10, "EVGUARDVALID", "UAPP", bot)
	waitFollowState(t, p, f.timestamp(10), "confirmed")
	if prompt := followWait(t, f.inference); !strings.Contains(prompt, "Automated Slack sender AFIXTURE BFIXTURE UAPP") {
		t.Fatalf("verified app did not reach the tool-free responder: %s", prompt)
	}
	var count int
	if err := p.follow.store.db.QueryRow("SELECT count(*) FROM follow_messages WHERE ts BETWEEN ? AND ?",
		f.timestamp(4), f.timestamp(9)).Scan(&count); err != nil || count != 0 {
		t.Fatalf("negative control admitted: count=%d, err=%v", count, err)
	}
}

func TestCUJ_S12_SlackAutomationWithoutToolFreeResponderStaysSilent(t *testing.T) {
	f := newFollowFixture(t)
	opts := f.options()
	delete(opts, "thread_follow_model_url")
	delete(opts, "thread_follow_model")
	opts["thread_follow_bot_chats"] = []string{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"}
	agent := &sharedFollowAgent{
		followTestAgent: &followTestAgent{prompts: make(chan string, 8)},
		requests:        make(chan core.SharedReplyOrigin, 8),
		history:         make(chan []core.SharedExchange, 8),
	}
	p, _, socket := f.connect(opts, agent)
	f.send(socket, 1, 0, "EVSAFESEED", "CONE", "UOWNER", "<@UBOT> seed", "app_mention")
	f.post("CONE", f.timestamp(1), "owner tool final")
	waitFollowState(t, p, f.timestamp(1), "confirmed")
	bot := map[string]any{"subtype": "bot_message", "bot_id": "BFIXTURE", "app_id": "AFIXTURE", "user": nil}
	f.ack(socket, f.write(socket, 2, 1, "EVSAFEAUTOMATION", "CONE", "", "routine status update", "message", bot))
	waitFollowState(t, p, f.timestamp(2), "confirmed")
	f.send(socket, 3, 1, "EVSAFEHUMAN", "CONE", "UCOWORKER", "routine status update", "message")
	f.post("CONE", f.timestamp(1), "Fixture completed the routine update.")
	if o := followWait(t, agent.requests); o.Event != "EVSAFEHUMAN" {
		t.Fatalf("automation reached the native shared pool: %+v", o)
	}
}

func TestCUJ_S13_SlackBoundsConsecutiveAutomatedText(t *testing.T) {
	f := newFollowFixture(t)
	p, _, socket := f.connect(f.options(), &followTestAgent{prompts: make(chan string, 8)})
	root := slackTimestampOffset(f.timestamp(1), -140*time.Second)
	f.ack(socket, f.write(socket, 1, 0, "EVRUNSEED", "CONE", "UOWNER", "<@UBOT> seed", "app_mention", map[string]any{"ts": root}))
	f.post("CONE", root, "owner tool final")
	waitFollowState(t, p, root, "confirmed")
	send := func(seq int64, user, input string, reply bool) string {
		t.Helper()
		ts := slackTimestampOffset(f.timestamp(seq), time.Duration(seq*20-160)*time.Second)
		fields := map[string]any{"ts": ts, "thread_ts": root}
		if user == "" {
			fields["subtype"], fields["app_id"], fields["bot_id"], fields["user"] = "bot_message", "AFIXTURE", "BFIXTURE", nil
		}
		f.ack(socket, f.write(socket, seq, 1, fmt.Sprintf("EVRUN%d", seq), "CONE", user, input, "message", fields))
		if payload := followWait(t, f.inference); !strings.Contains(payload, input) {
			t.Fatalf("ordinary reply was not evaluated: %s", payload)
		}
		if reply {
			f.post("CONE", root, "follow reply: "+input)
		}
		waitFollowState(t, p, ts, "confirmed")
		var receipt string
		if err := p.follow.store.db.QueryRow("SELECT receipt FROM follow_messages WHERE ts=?", ts).Scan(&receipt); err != nil || (receipt != "") != reply {
			t.Fatalf("input %q: wrong reply receipt %q, %v", input, receipt, err)
		}
		return ts
	}
	send(2, "", "first automated answer", true)
	send(3, "", "second automated answer", true)
	send(4, "", "third automated answer", true)
	send(5, "", "fourth automated answer", false)
	reacted := send(6, "", "read this", false)
	for {
		if call := followWait(t, f.calls); call.trigger == reacted && call.text == "heavy_check_mark" {
			break
		}
	}
	send(7, "UCOWORKER", "thanks", false)
	send(8, "", "automation after human interaction", true)
}
