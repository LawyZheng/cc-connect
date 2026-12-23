package slack

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
	slackapi "github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

// captureLogs routes slog output to a buffer at the given minimum level for
// the duration of the test.
func captureLogs(t *testing.T, level slog.Level) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: level})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func strictTestPolicy(t *testing.T) *mentionPolicy {
	t.Helper()
	policy, err := parseMentionPolicy(map[string]any{"strict_app": "ATEST", "strict_team": "TTEST", "strict_dm": "DTEST",
		"strict_owner": "UOWNER", "mention_channels": []any{"CONE", "CTWO"}, "mention_senders": []any{"UOWNER"}})
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func strictTestEvent(t *testing.T, eventID, fields string) (slackevents.EventsAPIEvent, json.RawMessage) {
	t.Helper()
	raw := json.RawMessage(fmt.Sprintf(`{"type":"event_callback","api_app_id":"ATEST","team_id":"TTEST","event_id":%q,"event":{%s}}`, eventID, fields))
	event, err := slackevents.ParseEvent(raw, slackevents.OptionNoVerifyToken())
	if err != nil {
		t.Fatal(err)
	}
	return event, raw
}

func TestMentionPolicyDenyReasons(t *testing.T) {
	policy := strictTestPolicy(t)
	base := core.BoundOrigin{App: "ATEST", Team: "TTEST", Kind: "app_mention", Channel: "CONE", User: "UOWNER", Thread: "1.1"}
	with := func(edit func(*core.BoundOrigin)) core.BoundOrigin { o := base; edit(&o); return o }
	for _, tc := range []struct {
		name   string
		origin core.BoundOrigin
		want   string
	}{
		{"allowlisted mention", base, ""},
		{"second allowlisted channel", with(func(o *core.BoundOrigin) { o.Channel = "CTWO" }), ""},
		{"owner dm", with(func(o *core.BoundOrigin) { o.Kind, o.Channel, o.Thread = "im", "DTEST", "" }), ""},
		{"wrong app", with(func(o *core.BoundOrigin) { o.App = "AOTHER" }), "wrong_app"},
		{"wrong team", with(func(o *core.BoundOrigin) { o.Team = "TOTHER" }), "wrong_team"},
		{"other dm", with(func(o *core.BoundOrigin) { o.Kind, o.Channel = "im", "DOTHER" }), "dm_not_allowed"},
		{"dm from non-owner", with(func(o *core.BoundOrigin) { o.Kind, o.Channel, o.User = "im", "DTEST", "UOTHER" }), "dm_sender_not_owner"},
		{"channel chatter", with(func(o *core.BoundOrigin) { o.Kind = "channel" }), "not_addressed"},
		{"unthreaded", with(func(o *core.BoundOrigin) { o.Thread = "" }), "no_thread"},
		{"unlisted channel", with(func(o *core.BoundOrigin) { o.Channel = "COTHER" }), "channel_not_allowlisted"},
		{"unlisted sender", with(func(o *core.BoundOrigin) { o.User = "UOTHER" }), "sender_not_allowlisted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := policy.denyReason(tc.origin); got != tc.want {
				t.Fatalf("denyReason = %q, want %q", got, tc.want)
			}
			if policy.allows(tc.origin) != (tc.want == "") {
				t.Fatalf("allows disagrees with denyReason %q", tc.want)
			}
		})
	}
}

func TestStrictPolicyDropsAreLogged(t *testing.T) {
	now := time.Now().Unix()
	ts := fmt.Sprintf("%d.000002", now)
	root := fmt.Sprintf("%d.000001", now)
	mention := func(channel, user string) string {
		return fmt.Sprintf(`"type":"app_mention","channel":%q,"user":%q,"text":"<@UBOT> secret words","ts":%q,"thread_ts":%q`, channel, user, ts, root)
	}
	for _, tc := range []struct {
		name, fields, outer, wantReason, wantChannel, wantUser string
		wantInfo                                               bool
	}{
		{name: "mention in unlisted channel", fields: mention("COTHER", "UOWNER"),
			wantReason: "channel_not_allowlisted", wantChannel: "COTHER", wantUser: "UOWNER", wantInfo: true},
		{name: "mention from unlisted sender", fields: mention("CONE", "UOTHER"),
			wantReason: "sender_not_allowlisted", wantChannel: "CONE", wantUser: "UOTHER", wantInfo: true},
		{name: "mention in external shared channel", fields: mention("CONE", "UOWNER"), outer: `,"is_ext_shared_channel":true`,
			wantReason: "external_shared_channel", wantChannel: "CONE", wantUser: "UOWNER", wantInfo: true},
		{name: "dm from non-owner", fields: fmt.Sprintf(`"type":"message","channel_type":"im","channel":"DTEST","user":"UOTHER","text":"hi","ts":%q`, ts),
			wantReason: "dm_sender_not_owner", wantChannel: "DTEST", wantUser: "UOTHER", wantInfo: true},
		{name: "ambient channel chatter", fields: fmt.Sprintf(`"type":"message","channel_type":"channel","channel":"CONE","user":"UOWNER","text":"hi","ts":%q`, ts),
			wantReason: "not_addressed", wantChannel: "CONE", wantUser: "UOWNER", wantInfo: false},
		{name: "bot echo in dm", fields: fmt.Sprintf(`"type":"message","channel_type":"im","channel":"DTEST","user":"UBOT","bot_id":"BBOT","text":"hi","ts":%q`, ts),
			wantReason: "unsupported_event", wantChannel: "DTEST", wantUser: "UBOT", wantInfo: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Platform{mentions: strictTestPolicy(t), mentionBot: "UBOT", allowFrom: "UOWNER,UOTHER"}
			data, raw := strictTestEvent(t, "EvDrop", tc.fields)
			if tc.outer != "" {
				raw = json.RawMessage(strings.TrimSuffix(string(raw), "}") + tc.outer + "}")
			}

			info := captureLogs(t, slog.LevelInfo)
			if _, ok := p.admitStrictEvent(data, raw); ok {
				t.Fatal("event was admitted")
			}
			line := info.String()
			if tc.wantInfo != strings.Contains(line, "strict policy dropped event") {
				t.Fatalf("info log presence = %v, want %v: %q", !tc.wantInfo, tc.wantInfo, line)
			}

			debug := captureLogs(t, slog.LevelDebug)
			p.mentionDedupe = core.MessageDedup{}
			_, _ = p.admitStrictEvent(data, raw)
			line = debug.String()
			for _, want := range []string{"reason=" + tc.wantReason, "channel=" + tc.wantChannel, "user=" + tc.wantUser} {
				if !strings.Contains(line, want) {
					t.Fatalf("drop log %q missing %q", line, want)
				}
			}
			if strings.Contains(line, "secret") || strings.Contains(line, "hi\"") {
				t.Fatalf("drop log leaked message text: %q", line)
			}
		})
	}
}

func TestStrictPolicyAdmitsAllowlistedMentionWithoutDropLog(t *testing.T) {
	now := time.Now().Unix()
	fields := fmt.Sprintf(`"type":"app_mention","channel":"CTWO","user":"UOWNER","text":"<@UBOT> hello","ts":"%d.000002","thread_ts":"%d.000001"`, now, now)
	p := &Platform{mentions: strictTestPolicy(t), mentionBot: "UBOT", allowFrom: "UOWNER"}
	data, raw := strictTestEvent(t, "EvAdmit", fields)
	logs := captureLogs(t, slog.LevelDebug)
	msg, ok := p.admitStrictEvent(data, raw)
	if !ok || msg.ChannelID != "CTWO" || msg.UserID != "UOWNER" {
		t.Fatalf("allowlisted mention not admitted: %+v", msg)
	}
	if strings.Contains(logs.String(), "dropped") {
		t.Fatalf("unexpected drop log: %q", logs.String())
	}
	if _, again := p.admitStrictEvent(data, raw); again {
		t.Fatal("redelivered mention admitted twice")
	}
	if !strings.Contains(logs.String(), "reason=duplicate") {
		t.Fatalf("duplicate drop not logged: %q", logs.String())
	}
}

func TestSocketLifecycleLogging(t *testing.T) {
	p := &Platform{botToken: "xoxb-bot-secret", appToken: "xapp-app-secret", mentions: strictTestPolicy(t), mentionBot: "UBOT"}
	logs := captureLogs(t, slog.LevelInfo)

	for _, evt := range []socketmode.Event{
		{Type: socketmode.EventTypeConnecting, Data: &slackapi.ConnectingEvent{Attempt: 1, ConnectionCount: 0}},
		{Type: socketmode.EventTypeConnectionError, Data: &slackapi.ConnectionErrorEvent{Attempt: 1, Backoff: time.Second,
			ErrorObj: errors.New("dial wss://wss-primary.slack.com/link/?ticket=abc123 failed with xapp-app-secret")}},
		{Type: socketmode.EventTypeConnected, Data: &socketmode.ConnectedEvent{ConnectionCount: 1}},
		{Type: socketmode.EventTypeIncomingError, Data: &slackapi.IncomingEventError{ErrorObj: errors.New("read: connection reset")}},
	} {
		if !p.logSocketLifecycle(evt) {
			t.Fatalf("%s not treated as lifecycle event", evt.Type)
		}
	}
	if p.logSocketLifecycle(socketmode.Event{Type: socketmode.EventTypeDisconnect, Request: &socketmode.Request{Reason: "warning"}}) {
		t.Fatal("disconnect must still reach the request handler for acking")
	}
	if p.logSocketLifecycle(socketmode.Event{Type: socketmode.EventTypeEventsAPI}) {
		t.Fatal("events_api treated as lifecycle event")
	}

	out := logs.String()
	for _, want := range []string{
		`level=INFO msg="slack: socket mode connecting" attempt=1`,
		`level=WARN msg="slack: socket mode connection error" attempt=1 backoff=1s`,
		`level=INFO msg="slack: socket mode connected" strict=true connection=1 app=ATEST team=TTEST bot_user=UBOT`,
		`level=WARN msg="slack: socket mode connection lost, reconnecting"`,
		`level=WARN msg="slack: socket mode disconnect requested by Slack, reconnecting" reason=warning`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("lifecycle logs missing %q:\n%s", want, out)
		}
	}
	for _, leak := range []string{"ticket=abc123", "xapp-app-secret", "xoxb-bot-secret"} {
		if strings.Contains(out, leak) {
			t.Fatalf("lifecycle logs leaked %q:\n%s", leak, out)
		}
	}
}
