package slack

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
	slackapi "github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
)

type delegatedSender struct {
	app   string
	botID string
}

type slackSenderEvent struct {
	Type, Subtype, User, Team, Channel, Text string
	ChannelType                              string          `json:"channel_type"`
	App                                      string          `json:"app_id"`
	Bot                                      string          `json:"bot_id"`
	Timestamp                                string          `json:"ts"`
	Thread                                   string          `json:"thread_ts"`
	UserTeam                                 string          `json:"user_team"`
	SourceTeam                               string          `json:"source_team"`
	BotProfile                               json.RawMessage `json:"bot_profile"`
	Edited                                   json.RawMessage `json:"edited"`
	Upload                                   bool            `json:"upload"`
	Files                                    json.RawMessage `json:"files"`
	Attachments                              json.RawMessage `json:"attachments"`
	Blocks                                   json.RawMessage `json:"blocks"`
	Hidden                                   bool            `json:"hidden"`
}

// delegatedInput consumes callbacks claiming a delegated identity before any
// platform handler can submit them to the owner-capable engine.
func (p *Platform) delegatedInput(data slackevents.EventsAPIEvent) (followInput, bool) {
	policy := p.mentions
	cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent)
	if !ok || cb.InnerEvent == nil {
		return followInput{}, false
	}
	var event slackSenderEvent
	if json.Unmarshal(*cb.InnerEvent, &event) != nil {
		return followInput{}, false
	}
	before, after, addressed := strings.Cut(event.Text, "<@"+p.mentionBot+">")
	bot := event.Bot != "" || event.App != "" || presentJSON(event.BotProfile) || event.Subtype == "bot_message"
	guest := slices.Contains(policy.guests, event.User)
	if !bot && !guest {
		return followInput{}, false
	}
	if !addressed || data.Type != slackevents.CallbackEvent || !boundEventID.MatchString(cb.EventID) ||
		cb.APIAppID != policy.app || cb.TeamID != policy.team ||
		(event.Type != "app_mention" && event.Type != "message") ||
		(event.Type == "message" && event.ChannelType != "channel" && event.ChannelType != "group") ||
		(event.Team != "" && event.Team != cb.TeamID) ||
		(event.UserTeam != "" && event.UserTeam != cb.TeamID) ||
		(event.SourceTeam != "" && event.SourceTeam != cb.TeamID) ||
		!validPolicyID(event.Channel, "CG") || (!policy.anyChannel && !slices.Contains(policy.channels, event.Channel)) ||
		!validPolicyID(event.User, "UW") || event.User == policy.owner || event.User == p.mentionBot ||
		!boundTimestamp.MatchString(event.Timestamp) ||
		(event.Thread != "" && (!boundTimestamp.MatchString(event.Thread) || event.Thread > event.Timestamp)) ||
		event.Hidden || event.Upload || presentJSON(event.Edited) || presentJSON(event.Files) ||
		presentJSON(event.Attachments) || !delegatedComposerBlocks(event.Blocks) {
		return followInput{}, true
	}
	if bot {
		if event.App == "" || event.App != policy.senderApp || !validPolicyID(event.Bot, "B") ||
			event.Bot == p.mentionBotID || !core.AllowList(p.allowFrom, event.App) ||
			(event.Subtype != "" && event.Subtype != "bot_message") {
			return followInput{}, true
		}
		if presentJSON(event.BotProfile) {
			var profile struct {
				ID   string `json:"id"`
				App  string `json:"app_id"`
				Team string `json:"team_id"`
			}
			if json.Unmarshal(event.BotProfile, &profile) != nil || (profile.ID != "" && profile.ID != event.Bot) ||
				(profile.App != "" && profile.App != event.App) || (profile.Team != "" && profile.Team != cb.TeamID) {
				return followInput{}, true
			}
		}
	} else if event.Subtype != "" || !core.AllowList(p.allowFrom, event.User) {
		return followInput{}, true
	}
	seconds, _ := strconv.ParseInt(event.Timestamp[:10], 10, 64)
	micros, _ := strconv.ParseInt(event.Timestamp[11:], 10, 64)
	at := time.Unix(seconds, micros*1000)
	text := strings.TrimSpace(before + after)
	if core.IsOldMessage(at) || !slackEventInWindow(at, time.Now(), slackStrictMaxAge) ||
		text == "" || strings.HasPrefix(text, "/") || len(text) > 16000 {
		return followInput{}, true
	}
	return followInput{
		origin: core.BoundOrigin{App: cb.APIAppID, Team: cb.TeamID, Channel: event.Channel,
			Thread: threadRootTS(event.Thread, event.Timestamp), Timestamp: event.Timestamp,
			Event: cb.EventID, Kind: "app_mention", User: event.User},
		text: text, delegated: &delegatedSender{app: event.App, botID: event.Bot},
	}, true
}

// delegatedComposerBlocks checks the shape of passive composer metadata.
// Mention detection and inference use only the callback's text field.
func delegatedComposerBlocks(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return true
	}
	type element struct {
		Type     string
		Elements json.RawMessage
	}
	var blocks []element
	if json.Unmarshal(raw, &blocks) != nil {
		return false
	}
	passiveSection := func(section element) bool {
		var inlines []element
		if json.Unmarshal(section.Elements, &inlines) != nil || inlines == nil {
			return false
		}
		for _, inline := range inlines {
			switch inline.Type {
			case "text", "link", "emoji", "user", "usergroup", "channel", "broadcast", "date", "color":
				if presentJSON(inline.Elements) {
					return false
				}
			default:
				return false
			}
		}
		return true
	}
	for _, block := range blocks {
		var groups []element
		if block.Type != "rich_text" || json.Unmarshal(block.Elements, &groups) != nil || groups == nil {
			return false
		}
		for _, group := range groups {
			switch group.Type {
			case "rich_text_section", "rich_text_quote", "rich_text_preformatted":
				if !passiveSection(group) {
					return false
				}
			case "rich_text_list":
				var sections []element
				if json.Unmarshal(group.Elements, &sections) != nil || sections == nil {
					return false
				}
				for _, section := range sections {
					if section.Type != "rich_text_section" || !passiveSection(section) {
						return false
					}
				}
			default:
				return false
			}
		}
	}
	return true
}

func (r *followRuntime) verifiedDelegated(ctx context.Context, o core.BoundOrigin, sender delegatedSender) (bool, error) {
	p := r.platform
	if o.User == p.mentions.owner || o.User == p.mentionBot {
		return false, nil
	}
	if sender.app == "" {
		if !slices.Contains(p.mentions.guests, o.User) || !core.AllowList(p.allowFrom, o.User) {
			return false, nil
		}
		return r.verifiedHuman(ctx, o)
	}
	if sender.app != p.mentions.senderApp || sender.botID == p.mentionBotID || !core.AllowList(p.allowFrom, sender.app) {
		return false, nil
	}
	bot, err := p.client.GetBotInfoContext(ctx, slackapi.GetBotInfoParameters{Bot: sender.botID, TeamID: o.Team})
	if err != nil {
		var slackErr slackapi.SlackErrorResponse
		if errors.As(err, &slackErr) {
			switch slackErr.Err {
			case "bot_not_found":
				return false, nil
			case "missing_scope":
				return false, errors.New("slack: installed app lacks bot identity lookup access")
			}
		}
		return false, err
	}
	if bot == nil || bot.Deleted || bot.ID != sender.botID || bot.AppID != sender.app || bot.UserID != o.User {
		return false, nil
	}
	user, err := p.client.GetUserInfoContext(ctx, o.User)
	if err != nil {
		return false, err
	}
	return user != nil && user.ID == o.User && user.TeamID == o.Team && user.IsBot &&
		!user.Deleted && !user.IsStranger && !user.IsInvitedUser, nil
}
