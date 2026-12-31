package slack

import (
	"encoding/json"
	"testing"
)

func TestDirectParticipantMentionRenderShapes(t *testing.T) {
	for _, tc := range []struct {
		name, blocks, attachments string
		blocked                   bool
	}{
		{"root object", `{"type":"section"}`, "", true},
		{"nested root array", `[[{"type":"section","text":"update"}]]`, "", true},
		{"nested element array", `[{"type":"rich_text","elements":[[{"type":"text","text":"update"}]]}]`, "", true},
		{"malformed rows", `[{"type":"table","rows":{"text":"update"}}]`, "", true},
		{"malformed text", `[{"type":"section","text":[{"type":"mrkdwn","text":"<@UBOT>"}]}]`, "", true},
		{"nested table mention", `[{"type":"table","rows":[[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"user","user_id":"UBOT"}]}]}]]}]`, "", true},
		{"legacy attachment heading", "", `[{"pretext":"<@UBOT|fixture> update"}]`, true},
		{"legacy attachment field", "", `[{"fields":[{"title":"Status","value":"<@UBOT> ready"}]}]`, true},
		{"ordinary rich block", `[{"type":"section","text":{"type":"mrkdwn","text":"<@UOTHER> update"}}]`, "", false},
		{"ordinary attachment", "", `[{"fields":[{"title":"Status","value":"ready","short":true}]}]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := slackSenderEvent{Text: "ordinary update", Blocks: json.RawMessage(tc.blocks), Attachments: json.RawMessage(tc.attachments)}
			if got := directParticipantMention(event, "UBOT"); got != tc.blocked {
				t.Fatalf("blocked = %t, want %t", got, tc.blocked)
			}
		})
	}
}
