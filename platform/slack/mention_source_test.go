package slack

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

func TestSlackMentionSourceLocator(t *testing.T) {
	now := time.Now().Unix()
	root, trigger := fmt.Sprintf("%d.000001", now), fmt.Sprintf("%d.000009", now)
	nearLimit := strings.Repeat("文", 980)
	for _, tc := range []struct {
		name, kind, channel, user, text, thread, allowFrom string
		strict, dispatch, locator, duplicate               bool
	}{
		{name: "strict thread", thread: root, strict: true, dispatch: true, locator: true, duplicate: true},
		{name: "ordinary thread", thread: root, dispatch: true, locator: true},
		{name: "strict top level", strict: true, dispatch: true, locator: true},
		{name: "ordinary top level", dispatch: true, locator: true},
		{name: "near Orca limit", thread: root, text: nearLimit, strict: true, dispatch: true, locator: true},
		{name: "strict other channel", channel: "COTHER", thread: root, strict: true},
		{name: "strict other sender", user: "UOTHER", thread: root, strict: true},
		{name: "strict allow_from", thread: root, allowFrom: "UOWNER", strict: true},
		{name: "ordinary allow_from", thread: root, allowFrom: "UOWNER"},
		{name: "strict chatter", kind: "message", thread: root, strict: true},
		{name: "strict slash", text: "/stop", thread: root, strict: true},
		{name: "strict DM reply", kind: "message", channel: "DTEST", user: "UOWNER", thread: root, strict: true, dispatch: true},
		{name: "ordinary DM reply", kind: "message", channel: "DTEST", user: "UOWNER", thread: root, dispatch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			channel, user, kind, text := tc.channel, tc.user, tc.kind, tc.text
			if channel == "" {
				channel = "CONE"
			}
			if user == "" {
				user = "UMEMBER"
			}
			if kind == "" {
				kind = "app_mention"
			}
			if text == "" {
				text = "Can you answer it?"
			}
			channelType := "channel"
			if channel == "DTEST" {
				channelType = "im"
			}
			body := text
			if kind == "app_mention" {
				body = "<@UBOT> " + text
			}
			raw := fmt.Sprintf(`{"type":"event_callback","api_app_id":"ATEST","team_id":"TTEST","event_id":"EvSourceTest","event":
				{"type":%q,"channel":%q,"channel_type":%q,"user":%q,"text":%q,"thread_ts":%q,"ts":%q}}`,
				kind, channel, channelType, user, body, tc.thread, trigger)
			data, err := slackevents.ParseEvent(json.RawMessage(raw), slackevents.OptionNoVerifyToken())
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.strict && r.URL.Path == "/conversations.info" {
					fmt.Fprintf(w, `{"ok":true,"channel":{"id":%q,"is_channel":true}}`, channel)
					return
				}
				t.Errorf("unexpected Slack API call: %s", r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
			}))
			defer server.Close()
			client := slack.New("", slack.OptionAPIURL(server.URL+"/"), slack.OptionHTTPClient(server.Client()))
			var received []*core.Message
			p := &Platform{
				client: client, socket: socketmode.New(client), mentionBot: "UBOT",
				sessionScope: "thread", allowFrom: tc.allowFrom,
				channelNameCache: map[string]string{channel: "test channel"},
				handler: func(_ core.Platform, msg *core.Message) {
					received = append(received, msg)
				},
			}
			p.userNameCache.Store(user, user)
			if tc.strict {
				p.mentions = &mentionPolicy{app: "ATEST", team: "TTEST", dm: "DTEST", owner: "UOWNER", channels: []string{"CONE"}, senders: []string{"UMEMBER"}}
			}
			event := socketmode.Event{Type: socketmode.EventTypeEventsAPI, Data: data, Request: &socketmode.Request{EnvelopeID: "test-envelope"}}
			p.handleEvent(event)
			if tc.duplicate {
				p.handleEvent(event)
			}
			if !tc.dispatch {
				if len(received) != 0 {
					t.Fatal("denied event reached the consumer")
				}
				return
			}
			if len(received) != 1 {
				t.Fatalf("consumer received %d messages, want one", len(received))
			}
			msg := received[0]
			wantText := text
			if tc.strict && kind == "app_mention" {
				wantText = "Slack message from " + user + ":\n" + text
			}
			if msg.Content != wantText || msg.UserID != user || msg.MessageID != trigger {
				t.Fatal("trigger text or sender identity changed")
			}
			wantRoot := tc.thread
			if wantRoot == "" {
				wantRoot = trigger
			}
			rc := msg.ReplyCtx.(replyContext)
			if rc.channel != channel || rc.timestamp != wantRoot || rc.reactionTS() != trigger || !p.verifiedReply(rc) ||
				msg.SessionKey != "slack:"+channel+":t:"+wantRoot {
				t.Fatalf("routing changed: reply=%+v session=%q", rc, msg.SessionKey)
			}
			wantLocator := ""
			if tc.locator {
				wantLocator = fmt.Sprintf("Slack source: channel_id=%s thread_ts=%s message_ts=%s", channel, wantRoot, trigger)
			}
			if msg.ExtraContent != wantLocator {
				t.Fatalf("source metadata = %q, want %q", msg.ExtraContent, wantLocator)
			}
			if tc.text == nearLimit && (len(msg.Content) >= 3000 || len(msg.ExtraContent)+1+len(msg.Content) <= 3000) {
				t.Fatal("expected the complete near-limit request and locator to exceed the existing Orca limit")
			}
		})
	}
}
