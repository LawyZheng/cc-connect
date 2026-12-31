package slack

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/slack-go/slack/slackevents"
)

const (
	participantFileNotice = "[File shared]"
	participantRichNotice = "[Message with rich content]"
)

// participantInput handles ordinary replies before the direct-mention policies.
// The authenticated callback supplies routing and sender identity. Files, blocks
// and attachments are never passed to the responder or dereferenced.
func (r *followRuntime) participantInput(data slackevents.EventsAPIEvent, payload json.RawMessage) (followInput, bool) {
	p := r.platform
	policy := p.mentions
	cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent)
	if !ok || cb.InnerEvent == nil || data.Type != slackevents.CallbackEvent ||
		cb.APIAppID != policy.app || cb.TeamID != policy.team || !boundEventID.MatchString(cb.EventID) {
		return followInput{}, false
	}
	var event slackSenderEvent
	var outer struct {
		External bool `json:"is_ext_shared_channel"`
	}
	if json.Unmarshal(*cb.InnerEvent, &event) != nil || event.Type != "message" ||
		directParticipantMention(event, p.mentionBot) ||
		(event.ChannelType != "" && event.ChannelType != "channel" && event.ChannelType != "group") ||
		!validPolicyID(event.Channel, "CG") || (!policy.anyChannel && !slices.Contains(policy.channels, event.Channel)) ||
		!boundTimestamp.MatchString(event.Timestamp) || !boundTimestamp.MatchString(event.Thread) || event.Thread >= event.Timestamp ||
		(event.Team != "" && event.Team != cb.TeamID) ||
		(event.UserTeam != "" && event.UserTeam != cb.TeamID) ||
		(event.SourceTeam != "" && event.SourceTeam != cb.TeamID) ||
		event.Hidden || presentJSON(event.Edited) ||
		(len(payload) > 0 && json.Unmarshal(payload, &outer) != nil) || outer.External {
		return followInput{}, false
	}
	hasFiles := presentJSON(event.Files)
	switch event.Subtype {
	case "", "thread_broadcast", "bot_message":
	case "file_share":
		if !hasFiles {
			return followInput{}, false
		}
	default:
		return followInput{}, false
	}
	sender, ok := p.participantSender(event, cb.TeamID)
	if !ok {
		return followInput{}, false
	}
	text := strings.TrimSpace(event.Text)
	if (sender != nil || hasFiles || event.Upload || presentJSON(event.Attachments)) && strings.HasPrefix(text, "/") {
		return followInput{}, false
	}
	if text == "" {
		switch {
		case hasFiles:
			text = participantFileNotice
		case presentJSON(event.Blocks) || presentJSON(event.Attachments):
			text = participantRichNotice
		default:
			return followInput{}, false
		}
	}
	if len(text) > 16000 || !slackEventInWindow(followTimestamp(event.Timestamp), time.Now(), 5*time.Minute) {
		return followInput{}, false
	}
	return followInput{origin: core.BoundOrigin{App: cb.APIAppID, Team: cb.TeamID,
		Channel: event.Channel, Thread: event.Thread, Timestamp: event.Timestamp,
		Event: cb.EventID, Kind: event.ChannelType, User: event.User},
		text: text, participant: true, automated: sender}, true
}

// Rendered mentions and malformed render containers cannot enter the ordinary
// participant route. The content is inspected only for routing.
func directParticipantMention(event slackSenderEvent, bot string) bool {
	tagged := func(text string) bool {
		return strings.Contains(text, "<@"+bot+">") || strings.Contains(text, "<@"+bot+"|")
	}
	var renderedMention func(any, int) bool
	renderedMention = func(node any, depth int) bool {
		if depth > 64 {
			return true
		}
		switch value := node.(type) {
		case map[string]any:
			if value["type"] == "user" {
				user, ok := value["user_id"].(string)
				if !ok || user == bot {
					return true
				}
			}
			for key, child := range value {
				switch key {
				case "blocks", "elements", "fields", "attachments":
					items, ok := child.([]any)
					if child != nil && (!ok || renderedMention(items, depth+1)) {
						return true
					}
				case "rows":
					rows, ok := child.([]any)
					if child != nil && !ok {
						return true
					}
					for _, row := range rows {
						cells, ok := row.([]any)
						if !ok || renderedMention(cells, depth+1) {
							return true
						}
					}
				case "accessory", "text", "title", "pretext", "fallback", "footer", "author_name", "value":
					switch child.(type) {
					case nil, string, map[string]any:
						if renderedMention(child, depth+1) {
							return true
						}
					default:
						return true
					}
				}
			}
		case []any:
			for _, item := range value {
				object, ok := item.(map[string]any)
				if !ok || renderedMention(object, depth+1) {
					return true
				}
			}
		case string:
			return tagged(value)
		}
		return false
	}
	if tagged(event.Text) {
		return true
	}
	for _, raw := range []json.RawMessage{event.Blocks, event.Attachments} {
		var nodes []any
		if presentJSON(raw) && (json.Unmarshal(raw, &nodes) != nil || renderedMention(nodes, 0)) {
			return true
		}
	}
	return false
}

func (p *Platform) participantSender(event slackSenderEvent, team string) (*delegatedSender, bool) {
	hasProfile := len(event.BotProfile) != 0 && string(event.BotProfile) != "null"
	if hasProfile {
		var profile struct {
			ID   string `json:"id"`
			App  string `json:"app_id"`
			Team string `json:"team_id"`
		}
		if json.Unmarshal(event.BotProfile, &profile) != nil || (profile.ID != "" && event.Bot != "" && profile.ID != event.Bot) ||
			(profile.App != "" && event.App != "" && profile.App != event.App) || (profile.Team != "" && profile.Team != team) {
			return nil, false
		}
		if event.Bot == "" {
			event.Bot = profile.ID
		}
		if event.App == "" {
			event.App = profile.App
		}
	}
	if (event.User != "" && (!validPolicyID(event.User, "UW") || event.User == p.mentionBot)) ||
		(event.App != "" && (!validPolicyID(event.App, "A") || event.App == p.mentions.app)) ||
		(event.Bot != "" && (!validPolicyID(event.Bot, "B") || event.Bot == p.mentionBotID)) {
		return nil, false
	}
	if event.App != "" || event.Bot != "" || event.Subtype == "bot_message" || hasProfile {
		return &delegatedSender{app: event.App, botID: event.Bot}, event.User != "" || event.App != "" || event.Bot != ""
	}
	return nil, event.User != ""
}

func followTimestamp(ts string) time.Time {
	seconds, _ := strconv.ParseInt(ts[:10], 10, 64)
	micros, _ := strconv.ParseInt(ts[11:], 10, 64)
	return time.Unix(seconds, micros*1000)
}

func slackTimestampOffset(ts string, offset time.Duration) string {
	at := followTimestamp(ts).Add(offset)
	return fmt.Sprintf("%010d.%06d", at.Unix(), at.Nanosecond()/1000)
}
