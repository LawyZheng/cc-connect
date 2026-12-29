package slack

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/slack-go/slack/slackevents"
)

// ownThreadReply recognizes Slack's echo of a posted reply, regardless of
// which process used the installed bot identity to send it.
func (p *Platform) ownThreadReply(data slackevents.EventsAPIEvent, payload json.RawMessage) (core.BoundOrigin, bool) {
	cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent)
	if !ok || cb.InnerEvent == nil || data.Type != slackevents.CallbackEvent ||
		cb.APIAppID != p.mentions.app || cb.TeamID != p.mentions.team || !boundEventID.MatchString(cb.EventID) {
		return core.BoundOrigin{}, false
	}
	var event struct {
		Type, Subtype, User, Team, Channel string
		ChannelType                        string `json:"channel_type"`
		App                                string `json:"app_id"`
		Bot                                string `json:"bot_id"`
		Timestamp                          string `json:"ts"`
		Thread                             string `json:"thread_ts"`
		UserTeam                           string `json:"user_team"`
		SourceTeam                         string `json:"source_team"`
		Hidden                             bool
		Edited                             json.RawMessage
		BotProfile                         *struct {
			ID   string `json:"id"`
			App  string `json:"app_id"`
			Team string `json:"team_id"`
		} `json:"bot_profile"`
	}
	var outer struct {
		External bool `json:"is_ext_shared_channel"`
	}
	if json.Unmarshal(*cb.InnerEvent, &event) != nil || event.Type != "message" ||
		(event.Subtype != "" && event.Subtype != "bot_message" && event.Subtype != "thread_broadcast") ||
		(event.ChannelType != "" && event.ChannelType != "channel" && event.ChannelType != "group") ||
		!validPolicyID(event.Channel, "CG") ||
		(!p.mentions.anyChannel && !slices.Contains(p.mentions.channels, event.Channel)) || event.Hidden || presentJSON(event.Edited) ||
		p.mentionBotID == "" || event.Bot != p.mentionBotID ||
		(event.User != "" && event.User != p.mentionBot) || (event.App != "" && event.App != cb.APIAppID) ||
		(event.Team != "" && event.Team != cb.TeamID) || (event.UserTeam != "" && event.UserTeam != cb.TeamID) ||
		(event.SourceTeam != "" && event.SourceTeam != cb.TeamID) ||
		!boundTimestamp.MatchString(event.Timestamp) || !boundTimestamp.MatchString(event.Thread) ||
		event.Thread >= event.Timestamp || (len(payload) > 0 && json.Unmarshal(payload, &outer) != nil) || outer.External {
		return core.BoundOrigin{}, false
	}
	if profile := event.BotProfile; profile != nil &&
		((profile.ID != "" && profile.ID != p.mentionBotID) || (profile.App != "" && profile.App != cb.APIAppID) ||
			(profile.Team != "" && profile.Team != cb.TeamID)) {
		return core.BoundOrigin{}, false
	}
	seconds, _ := strconv.ParseInt(event.Timestamp[:10], 10, 64)
	micros, _ := strconv.ParseInt(event.Timestamp[11:], 10, 64)
	if !slackEventInWindow(time.Unix(seconds, micros*1000), time.Now(), 5*time.Minute) {
		return core.BoundOrigin{}, false
	}
	return core.BoundOrigin{App: cb.APIAppID, Team: cb.TeamID, Channel: event.Channel, Thread: event.Thread, Timestamp: event.Timestamp}, true
}

func (r *followRuntime) followOwnReply(o core.BoundOrigin) error {
	ctx, cancel := context.WithTimeout(r.ctx, 2500*time.Millisecond)
	defer cancel()
	ok, err := r.internalChannel(ctx, o)
	if err != nil || !ok {
		return err
	}
	// A Socket Mode echo can arrive before chat.postMessage returns.
	// Wait for the same delivery gate used to record the receipt.
	gate := r.gate(o)
	gate.Lock()
	defer gate.Unlock()
	commit, done := context.WithTimeout(r.ctx, 2500*time.Millisecond)
	defer done()
	return r.store.activateFromBotReply(commit, o)
}
