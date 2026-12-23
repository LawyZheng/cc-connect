package slack

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack/slackevents"
)

func TestStrictSlackMentionAdmissions(t *testing.T) {
	opts := map[string]any{"strict_app": "ATEST", "strict_team": "TTEST", "strict_dm": "DTEST",
		"strict_owner": "UOWNER", "mention_channels": []any{"CONE", "GTWO"}, "mention_senders": []any{"UMEMBER"}}
	policy, err := parseMentionPolicy(opts)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	top := fmt.Sprintf("%d.000002", now)
	root := fmt.Sprintf("%d.000001", now)
	base := fmt.Sprintf(`"type":"app_mention","channel":"CONE","user":"UMEMBER","text":"<@UBOT> ask <@UOTHER>","ts":%q`, top)
	parse := func(t *testing.T, eventID, app, team, fields string) slackevents.EventsAPIEvent {
		t.Helper()
		raw := fmt.Sprintf(`{"type":"event_callback","api_app_id":%q,"team_id":%q,"event_id":%q,"event":{%s}}`, app, team, eventID, fields)
		event, err := slackevents.ParseEvent(json.RawMessage(raw), slackevents.OptionNoVerifyToken())
		if err != nil {
			t.Fatal(err)
		}
		return event
	}
	for _, tc := range []struct{ name, fields, app, team, want string }{
		{"top-level mention", base, "ATEST", "TTEST", top},
		{"threaded mention", strings.Replace(base, "CONE", "GTWO", 1) + fmt.Sprintf(`,"thread_ts":%q`, root), "ATEST", "TTEST", root},
		{"wrong app", base, "AOTHER", "TTEST", ""},
		{"wrong team", base, "ATEST", "TOTHER", ""},
		{"foreign source", base + `,"source_team":"TOTHER"`, "ATEST", "TTEST", ""},
		{"foreign inner team", base + `,"team":"TOTHER"`, "ATEST", "TTEST", ""},
		{"case mismatch", strings.Replace(base, "UMEMBER", "umember", 1), "ATEST", "TTEST", ""},
		{"unlisted actor", strings.Replace(base, "UMEMBER", "UOTHER", 1), "ATEST", "TTEST", ""},
		{"unlisted channel", strings.Replace(base, "CONE", "COTHER", 1), "ATEST", "TTEST", ""},
		{"unlisted channel threaded", strings.Replace(base, "CONE", "COTHER", 1) + fmt.Sprintf(`,"thread_ts":%q`, root), "ATEST", "TTEST", ""},
		{"self", strings.Replace(base, "UMEMBER", "UBOT", 1), "ATEST", "TTEST", ""},
		{"other bot", base + `,"bot_id":"BOTHER"`, "ATEST", "TTEST", ""},
		{"wrong mention", strings.Replace(base, "<@UBOT>", "<@UBOTOTHER>", 1), "ATEST", "TTEST", ""},
		{"chatter", strings.Replace(base, "app_mention", "message", 1), "ATEST", "TTEST", ""},
		{"edit", base + `,"subtype":"message_changed"`, "ATEST", "TTEST", ""},
		{"delete", base + `,"subtype":"message_deleted"`, "ATEST", "TTEST", ""},
		{"file-bearing", base + `,"files":[{"id":"FTEST"}]`, "ATEST", "TTEST", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Platform{mentions: policy, mentionBot: "UBOT"}
			msg, ok := p.strictMessage(parse(t, "EvMixedCase", tc.app, tc.team, tc.fields))
			if ok != (tc.want != "") {
				t.Fatalf("admitted=%v, want thread %q", ok, tc.want)
			}
			if !ok {
				return
			}
			rc := msg.ReplyCtx.(replyContext)
			if rc.timestamp != tc.want || !p.verifiedReply(rc) || rc.origin.Event != "EvMixedCase" ||
				msg.Content != "Slack message from UMEMBER:\nask <@UOTHER>" {
				t.Fatalf("unexpected context: %+v %q", rc, msg.Content)
			}
			if _, again := p.strictMessage(parse(t, "EvAnother", tc.app, tc.team, tc.fields)); again {
				t.Fatal("duplicate message with a different event ID passed")
			}
			if _, again := p.strictMessage(parse(t, "EvMixedCase", tc.app, tc.team, strings.Replace(tc.fields, top, root, 1))); again {
				t.Fatal("duplicate event ID with a different timestamp passed")
			}
			withoutSender := *policy
			withoutSender.senders = nil
			p.mentions = &withoutSender
			if p.verifiedReply(rc) {
				t.Fatal("original reply survived sender revocation")
			}
		})
	}
}
