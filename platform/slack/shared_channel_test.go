package slack

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	slackapi "github.com/slack-go/slack"
)

func ownerAnyChannelPolicy(t *testing.T) *mentionPolicy {
	t.Helper()
	policy, err := parseMentionPolicy(map[string]any{"strict_app": "ATEST", "strict_team": "TTEST", "strict_dm": "DTEST",
		"strict_owner": "UOWNER", "mention_channels": []any{"*"}, "mention_senders": []any{"UOWNER"}})
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func TestMentionChannelWildcardParsing(t *testing.T) {
	base := func(channels, senders []any) map[string]any {
		return map[string]any{"strict_app": "ATEST", "strict_team": "TTEST", "strict_dm": "DTEST",
			"strict_owner": "UOWNER", "mention_channels": channels, "mention_senders": senders}
	}
	if p := ownerAnyChannelPolicy(t); !p.anyChannel || len(p.channels) != 0 {
		t.Fatalf("wildcard not parsed: %+v", p)
	}
	for name, opts := range map[string]map[string]any{
		"wildcard with non-owner sender": base([]any{"*"}, []any{"UOWNER", "UOTHER"}),
		"wildcard mixed with IDs":        base([]any{"*", "CONE"}, []any{"UOWNER"}),
		"wildcard without senders":       base([]any{"*"}, nil),
		"lowercase wildcard lookalike":   base([]any{"all"}, []any{"UOWNER"}),
	} {
		if _, err := parseMentionPolicy(opts); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// fakeConversations serves conversations.info for the given channel JSON (or
// a failure when body is empty) and counts lookups.
func fakeConversations(t *testing.T, body string) (*slackapi.Client, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/conversations.info" {
			t.Errorf("unexpected Slack API call: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		calls.Add(1)
		if body == "" {
			fmt.Fprint(w, `{"ok":false,"error":"missing_scope"}`)
			return
		}
		fmt.Fprintf(w, `{"ok":true,"channel":%s}`, body)
	}))
	t.Cleanup(server.Close)
	return slackapi.New("", slackapi.OptionAPIURL(server.URL+"/"), slackapi.OptionHTTPClient(server.Client())), &calls
}

func TestOwnerMentionAdmittedInAnyChannel(t *testing.T) {
	now := time.Now().Unix()
	ts, root := fmt.Sprintf("%d.000002", now), fmt.Sprintf("%d.000001", now)
	mention := func(channel, user string) string {
		return fmt.Sprintf(`"type":"app_mention","channel":%q,"user":%q,"text":"<@UBOT> status please","ts":%q,"thread_ts":%q`,
			channel, user, ts, root)
	}
	internal := `{"id":"CNEW","is_channel":true,"is_shared":false}`
	for _, tc := range []struct {
		name, conversation, outer string
		wantNotice                bool
	}{
		{name: "previously unlisted internal channel", conversation: internal},
		{name: "Slack Connect flagged on the event", conversation: internal, outer: `,"is_ext_shared_channel":true`, wantNotice: true},
		{name: "Slack Connect per conversations.info", conversation: `{"id":"CNEW","is_channel":true,"is_shared":true,"is_ext_shared":true}`, wantNotice: true},
		{name: "pending external share", conversation: `{"id":"CNEW","is_channel":true,"is_pending_ext_shared":true}`, wantNotice: true},
		{name: "foreign connected team", conversation: `{"id":"CNEW","is_channel":true,"connected_team_ids":["TTEST","TEXTERNAL"]}`, wantNotice: true},
		{name: "sharing status lookup fails", conversation: "", wantNotice: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, calls := fakeConversations(t, tc.conversation)
			p := &Platform{client: client, mentions: ownerAnyChannelPolicy(t), mentionBot: "UBOT", allowFrom: "UOWNER", sessionScope: "thread"}
			data, raw := strictTestEvent(t, "EvAny", mention("CNEW", "UOWNER"))
			if tc.outer != "" {
				raw = json.RawMessage(strings.TrimSuffix(string(raw), "}") + tc.outer + "}")
			}
			logs := captureLogs(t, slog.LevelDebug)
			msg, ok := p.admitStrictEvent(data, raw)
			if !ok {
				t.Fatalf("owner mention dropped: %s", logs.String())
			}
			rc := msg.ReplyCtx.(replyContext)
			if rc.channel != "CNEW" || rc.timestamp != root || rc.reactionTS() != ts || !p.verifiedReply(rc) ||
				msg.SessionKey != "slack:CNEW:t:"+root || msg.Content != "Slack message from UOWNER:\nstatus please" {
				t.Fatalf("routing or content changed: %+v %q %q", rc, msg.SessionKey, msg.Content)
			}
			locator := fmt.Sprintf("Slack source: channel_id=CNEW thread_ts=%s message_ts=%s", root, ts)
			want := locator
			if tc.wantNotice {
				want = sharedChannelNotice + "\n" + locator
			}
			if msg.ExtraContent != want {
				t.Fatalf("context = %q, want %q", msg.ExtraContent, want)
			}
			if strings.Contains(logs.String(), "status please") || strings.Contains(logs.String(), "dropped") {
				t.Fatalf("unexpected log output: %s", logs.String())
			}
			if _, again := p.admitStrictEvent(data, raw); again {
				t.Fatal("redelivered mention admitted twice")
			}
			if tc.outer == "" && tc.conversation != "" {
				// Successful lookups are cached; a fresh mention reuses them.
				next, nextRaw := strictTestEvent(t, "EvAnyNext", strings.Replace(mention("CNEW", "UOWNER"), ts, fmt.Sprintf("%d.000003", now), 1))
				if _, ok := p.admitStrictEvent(next, nextRaw); !ok || calls.Load() != 1 {
					t.Fatalf("second mention admitted=%v lookups=%d, want cached single lookup", ok, calls.Load())
				}
			}
		})
	}
}

func TestOwnerOnlyAdmissionUnderWildcard(t *testing.T) {
	now := time.Now().Unix()
	ts, root := fmt.Sprintf("%d.000002", now), fmt.Sprintf("%d.000001", now)
	for _, tc := range []struct{ name, app, team, fields, wantReason string }{
		{"non-owner mention", "ATEST", "TTEST", fmt.Sprintf(`"type":"app_mention","channel":"CNEW","user":"UOTHER","text":"<@UBOT> hi","ts":%q,"thread_ts":%q`, ts, root), "sender_not_allowlisted"},
		{"external sender team", "ATEST", "TTEST", fmt.Sprintf(`"type":"app_mention","channel":"CNEW","user":"UOWNER","user_team":"TEXTERNAL","text":"<@UBOT> hi","ts":%q`, ts), "unsupported_event"},
		{"wrong app", "AOTHER", "TTEST", fmt.Sprintf(`"type":"app_mention","channel":"CNEW","user":"UOWNER","text":"<@UBOT> hi","ts":%q`, ts), "wrong_app"},
		{"wrong team", "ATEST", "TOTHER", fmt.Sprintf(`"type":"app_mention","channel":"CNEW","user":"UOWNER","text":"<@UBOT> hi","ts":%q`, ts), "wrong_team"},
		{"other bot user mentioned", "ATEST", "TTEST", fmt.Sprintf(`"type":"app_mention","channel":"CNEW","user":"UOWNER","text":"<@UOTHERBOT> hi","ts":%q`, ts), "bot_not_mentioned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, calls := fakeConversations(t, `{"id":"CNEW","is_channel":true}`)
			p := &Platform{client: client, mentions: ownerAnyChannelPolicy(t), mentionBot: "UBOT", allowFrom: "UOWNER,UOTHER"}
			raw := json.RawMessage(fmt.Sprintf(`{"type":"event_callback","api_app_id":%q,"team_id":%q,"event_id":"EvOwner","event":{%s}}`, tc.app, tc.team, tc.fields))
			data := parseStrictTestPayload(t, raw)
			logs := captureLogs(t, slog.LevelInfo)
			if _, ok := p.admitStrictEvent(data, raw); ok {
				t.Fatal("event admitted")
			}
			out := logs.String()
			if !strings.Contains(out, "level=INFO") || !strings.Contains(out, "reason="+tc.wantReason) || strings.Contains(out, "hi\"") {
				t.Fatalf("drop log %q, want INFO reason=%s without text", out, tc.wantReason)
			}
			if calls.Load() != 0 {
				t.Fatal("dropped event triggered a conversations.info lookup")
			}
		})
	}
}

func TestOwnerDMUnchangedUnderWildcard(t *testing.T) {
	now := time.Now().Unix()
	ts := fmt.Sprintf("%d.000002", now)
	client, calls := fakeConversations(t, `{"id":"DTEST"}`)
	p := &Platform{client: client, mentions: ownerAnyChannelPolicy(t), mentionBot: "UBOT", allowFrom: "UOWNER"}
	data, raw := strictTestEvent(t, "EvDM", fmt.Sprintf(`"type":"message","channel_type":"im","channel":"DTEST","user":"UOWNER","text":"hello","ts":%q`, ts))
	msg, ok := p.admitStrictEvent(data, raw)
	if !ok || msg.Content != "hello" || msg.ExtraContent != "" || calls.Load() != 0 {
		t.Fatalf("DM changed: ok=%v msg=%+v lookups=%d", ok, msg, calls.Load())
	}
	other, otherRaw := strictTestEvent(t, "EvDM2", fmt.Sprintf(`"type":"message","channel_type":"im","channel":"DOTHER","user":"UOWNER","text":"hello","ts":"%d.000003"`, now))
	if _, ok := p.admitStrictEvent(other, otherRaw); ok {
		t.Fatal("DM outside strict_dm admitted")
	}
}
