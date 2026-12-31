package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

const (
	slackFutureTolerance = 30 * time.Second
	slackStrictMaxAge    = time.Minute
)

func slackEventInWindow(at, now time.Time, maxAge time.Duration) bool {
	return !at.After(now.Add(slackFutureTolerance)) && now.Sub(at) < maxAge
}

var policyID = regexp.MustCompile(`^[A-Z][A-Z0-9]+$`)
var literalSlackText = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// anyMentionChannel in mention_channels admits owner mentions from every
// channel the bot is already a member of.
const anyMentionChannel = "*"

type mentionPolicy struct {
	app, team, dm, owner string
	botUser, senderApp   string
	guests               []string
	channels, senders    []string
	anyChannel           bool
}

// mentionChannels parses mention_channels: either exact channel IDs or the
// single wildcard "*".
func mentionChannels(raw any) ([]string, bool, error) {
	switch list := raw.(type) {
	case []string:
		if len(list) == 1 && list[0] == anyMentionChannel {
			return nil, true, nil
		}
	case []any:
		if len(list) == 1 && list[0] == anyMentionChannel {
			return nil, true, nil
		}
	}
	ids, err := policyIDs(raw, "CG")
	return ids, false, err
}

func policyIDs(raw any, prefixes string) ([]string, error) {
	var ids []string
	switch list := raw.(type) {
	case nil:
	case []string:
		ids = slices.Clone(list)
	case []any:
		for _, item := range list {
			id, ok := item.(string)
			if !ok {
				return nil, errors.New("expected Slack ID")
			}
			ids = append(ids, id)
		}
	default:
		return nil, errors.New("expected an array of Slack IDs")
	}
	for _, id := range ids {
		if !validPolicyID(id, prefixes) {
			return nil, errors.New("expected exact Slack IDs")
		}
	}
	return ids, nil
}

func validPolicyID(id, prefixes string) bool {
	return policyID.MatchString(id) && strings.IndexByte(prefixes, id[0]) >= 0
}

func parseMentionPolicy(opts map[string]any) (*mentionPolicy, error) {
	keys := []string{"strict_app", "strict_team", "strict_dm", "strict_owner", "mention_channels", "mention_senders", "strict_bot_user", "mention_guest_senders", "mention_sender_app"}
	enabled := false
	for _, key := range keys {
		_, exists := opts[key]
		enabled = enabled || exists
	}
	if !enabled {
		return nil, nil
	}
	app, _ := opts["strict_app"].(string)
	team, _ := opts["strict_team"].(string)
	dm, _ := opts["strict_dm"].(string)
	owner, _ := opts["strict_owner"].(string)
	channels, anyChannel, channelErr := mentionChannels(opts["mention_channels"])
	senders, senderErr := policyIDs(opts["mention_senders"], "UW")
	if !validPolicyID(app, "A") || !validPolicyID(team, "T") ||
		!validPolicyID(dm, "D") || !validPolicyID(owner, "UW") ||
		channelErr != nil || senderErr != nil || (len(channels) == 0 && !anyChannel) != (len(senders) == 0) {
		return nil, errors.New("slack: strict mode requires exact app, team, owner and DM IDs, and paired mention allowlists")
	}
	// Admitting every channel never widens sender authority beyond the owner.
	if anyChannel && slices.ContainsFunc(senders, func(id string) bool { return id != owner }) {
		return nil, errors.New(`slack: mention_channels = ["*"] requires mention_senders to list only strict_owner`)
	}
	guests, err := policyIDs(opts["mention_guest_senders"], "UW")
	if err != nil || slices.Contains(guests, owner) || (len(guests) != 0 && len(senders) == 0) {
		return nil, errors.New("slack: mention_guest_senders requires exact non-owner Slack user IDs and enabled mention channels")
	}
	botUser, _ := opts["strict_bot_user"].(string)
	if _, set := opts["strict_bot_user"]; set && (!validPolicyID(botUser, "UW") || botUser == owner || slices.Contains(guests, botUser)) {
		return nil, errors.New("slack: strict_bot_user must identify a distinct Slack bot user")
	}
	senderApp, _ := opts["mention_sender_app"].(string)
	if _, set := opts["mention_sender_app"]; set && (!validPolicyID(senderApp, "A") || senderApp == app || len(senders) == 0) {
		return nil, errors.New("slack: mention_sender_app requires a distinct Slack app and enabled mention channels")
	}
	return &mentionPolicy{app: app, team: team, dm: dm, owner: owner, channels: channels, senders: senders,
		anyChannel: anyChannel, botUser: botUser, guests: guests, senderApp: senderApp}, nil
}

func (policy *mentionPolicy) allows(o core.BoundOrigin) bool {
	return policy.denyReason(o) == ""
}

// denyReason explains why an origin falls outside the strict policy; it
// returns "" when the origin is admitted.
func (policy *mentionPolicy) denyReason(o core.BoundOrigin) string {
	switch {
	case o.App != policy.app:
		return "wrong_app"
	case o.Team != policy.team:
		return "wrong_team"
	case o.Kind == "im":
		if o.Channel != policy.dm {
			return "dm_not_allowed"
		}
		if o.User != policy.owner {
			return "dm_sender_not_owner"
		}
		return ""
	case o.Kind != "app_mention":
		return "not_addressed"
	case o.Thread == "":
		return "no_thread"
	case !policy.anyChannel && !slices.Contains(policy.channels, o.Channel):
		return "channel_not_allowlisted"
	case !slices.Contains(policy.senders, o.User):
		return "sender_not_allowlisted"
	case policy.anyChannel && o.User != policy.owner:
		return "sender_not_owner"
	}
	return ""
}

func (p *Platform) verifiedReply(rc replyContext) bool {
	return p.mentions == nil || (p.mentions.allows(rc.origin) && rc.origin.Channel == rc.channel &&
		rc.origin.Thread == rc.timestamp && core.AllowList(p.allowFrom, rc.origin.User))
}

func (p *Platform) verifyMentionBot(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	auth, err := p.client.AuthTestContext(ctx)
	if err != nil || auth == nil || auth.TeamID != p.mentions.team || auth.BotID == "" || !validPolicyID(auth.UserID, "UW") ||
		auth.UserID == p.mentions.owner || (p.mentions.botUser != "" && auth.UserID != p.mentions.botUser) {
		return errors.New("slack: strict mode could not verify the configured workspace and bot")
	}
	p.mentionBot, p.mentionBotID = auth.UserID, auth.BotID
	return nil
}

func (p *Platform) strictMessage(data slackevents.EventsAPIEvent) (*core.Message, bool) {
	msg, _, reason := p.strictInput(data, false)
	return msg, reason == ""
}

// strictInput admits one Events API callback under the strict policy. It
// returns a non-empty drop reason (and no message) when the event is rejected.
func (p *Platform) strictInput(data slackevents.EventsAPIEvent, withFiles bool) (*core.Message, []string, string) {
	cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent)
	if !ok || cb.InnerEvent == nil {
		return nil, nil, "malformed_event"
	}
	var identity struct {
		Team       string          `json:"team"`
		AppID      string          `json:"app_id"`
		BotProfile json.RawMessage `json:"bot_profile"`
		Files      []struct {
			ID string `json:"id"`
		} `json:"files"`
	}
	if json.Unmarshal(*cb.InnerEvent, &identity) != nil {
		return nil, nil, "malformed_event"
	}
	if identity.AppID != "" || presentJSON(identity.BotProfile) || (identity.Team != "" && identity.Team != cb.TeamID) {
		return nil, nil, "foreign_team"
	}
	origin, text, valid := messageInput(data, withFiles)
	if !valid {
		origin, text, valid = mentionInput(data, withFiles)
	}
	if !valid {
		return nil, nil, "unsupported_event"
	}
	if reason := p.mentions.denyReason(origin); reason != "" {
		return nil, nil, reason
	}
	switch {
	case !core.AllowList(p.allowFrom, origin.User):
		return nil, nil, "allow_from_denied"
	case slices.Contains(p.mentions.guests, origin.User):
		return nil, nil, "guest_requires_text_responder"
	case origin.User == p.mentionBot:
		return nil, nil, "self"
	case !validPolicyID(origin.User, "UW"):
		return nil, nil, "invalid_user"
	}
	var files []string
	if len(identity.Files) > 4 || (!withFiles && len(identity.Files) != 0) {
		return nil, nil, "files_not_allowed"
	}
	for _, file := range identity.Files {
		if !validPolicyID(file.ID, "F") || slices.Contains(files, file.ID) {
			return nil, nil, "invalid_file"
		}
		files = append(files, file.ID)
	}
	seconds, _ := strconv.ParseInt(origin.Timestamp[:10], 10, 64)
	micros, _ := strconv.ParseInt(origin.Timestamp[11:], 10, 64)
	at := time.Unix(seconds, micros*1000)
	// The acceptance window is no longer than the in-process dedupe window.
	if core.IsOldMessage(at) || !slackEventInWindow(at, time.Now(), slackStrictMaxAge) {
		return nil, nil, "outside_time_window"
	}
	shared := origin.Kind == "app_mention"
	if shared {
		before, after, mentioned := strings.Cut(text, "<@"+p.mentionBot+">")
		if !mentioned {
			return nil, nil, "bot_not_mentioned"
		}
		text = before + after
	}
	text = strings.TrimSpace(text)
	if (text == "" && len(files) == 0) || (strings.HasPrefix(text, "/") &&
		(shared || len(files) != 0 || (text != "/stop" && text != "/cancel"))) {
		return nil, nil, "empty_or_command"
	}
	retention := slackStrictMaxAge + slackFutureTolerance
	if p.mentionDedupe.IsDuplicateWithRetention("event:"+origin.Event, retention) ||
		p.mentionDedupe.IsDuplicateWithRetention("message:"+origin.Channel+":"+origin.Timestamp, retention) {
		return nil, nil, "duplicate"
	}
	if shared {
		text = fmt.Sprintf("Slack message from %s:\n%s", origin.User, text)
	}
	return &core.Message{
		SessionKey: p.buildSessionKey(origin.Channel, origin.User, origin.Thread),
		Platform:   "slack", UserID: origin.User, ChannelID: origin.Channel, ChannelKey: origin.Channel,
		MessageID: origin.Timestamp, UserMessageTimeMs: at.UnixMilli(),
		Content: text, ReplyCtx: replyContext{channel: origin.Channel, timestamp: origin.Thread, msgTS: origin.Timestamp, origin: origin},
	}, files, ""
}

func mentionInput(data slackevents.EventsAPIEvent, allowFiles bool) (core.BoundOrigin, string, bool) {
	cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent)
	if data.Type != slackevents.CallbackEvent || !ok || cb.InnerEvent == nil || !boundEventID.MatchString(cb.EventID) {
		return core.BoundOrigin{}, "", false
	}
	ev, ok := data.InnerEvent.Data.(*slackevents.AppMentionEvent)
	if !ok || ev.Type != "app_mention" || ev.Edited != nil || ev.BotID != "" ||
		!validPolicyID(ev.Channel, "CG") || !boundTimestamp.MatchString(ev.TimeStamp) ||
		(ev.ThreadTimeStamp != "" && (!boundTimestamp.MatchString(ev.ThreadTimeStamp) || ev.ThreadTimeStamp > ev.TimeStamp)) ||
		(ev.UserTeam != "" && ev.UserTeam != cb.TeamID) || (ev.SourceTeam != "" && ev.SourceTeam != cb.TeamID) {
		return core.BoundOrigin{}, "", false
	}
	// slack-go's AppMentionEvent does not decode files, attachments or subtype.
	var extra struct {
		Subtype            string          `json:"subtype"`
		AppID              string          `json:"app_id"`
		BotProfile         json.RawMessage `json:"bot_profile"`
		Upload             bool            `json:"upload"`
		Files, Attachments []json.RawMessage
	}
	if json.Unmarshal(*cb.InnerEvent, &extra) != nil ||
		(extra.Subtype != "" && !(allowFiles && extra.Subtype == "file_share" && len(extra.Files) != 0)) ||
		extra.AppID != "" || len(extra.BotProfile) != 0 || (extra.Upload && !(allowFiles && len(extra.Files) != 0)) ||
		(!allowFiles && len(extra.Files) != 0) || len(extra.Attachments) != 0 {
		return core.BoundOrigin{}, "", false
	}
	return core.BoundOrigin{App: cb.APIAppID, Team: cb.TeamID, Channel: ev.Channel, User: ev.User,
		Kind: ev.Type, Event: cb.EventID, Timestamp: ev.TimeStamp, Thread: threadRootTS(ev.ThreadTimeStamp, ev.TimeStamp)}, ev.Text, true
}

func (p *Platform) handleStrictEvent(evt socketmode.Event) {
	if evt.Request == nil || evt.Request.EnvelopeID == "" {
		return
	}
	ack := func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := p.socket.AckCtx(ctx, evt.Request.EnvelopeID, nil); err != nil {
			slog.Warn("slack: strict socket acknowledgement failed")
		}
	}
	if data, ok := evt.Data.(slackevents.EventsAPIEvent); ok && evt.Type == socketmode.EventTypeEventsAPI {
		p.dispatchStrictEvent(data, evt.Request.Payload, ack)
		return
	}
	ack()

}

func (p *Platform) dispatchStrictEvent(data slackevents.EventsAPIEvent, payload json.RawMessage, ack func()) {
	legacy := func() {
		ack()
		if message, ok := p.admitStrictEvent(data, payload); ok {
			p.handler(p, message)
		}
	}
	if p.follow != nil && p.followConfig.enabled {
		if origin, ok := p.ownThreadReply(data, payload); ok {
			p.follow.enqueue(followRoot{origin.Channel, origin.Thread}, func() {
				if err := p.follow.followOwnReply(origin); err != nil {
					slog.Warn("slack: bot reply follow activation unavailable")
					return
				}
				ack()
			})
			return
		}
	}
	if p.follow != nil && p.followConfig.enabled {
		if input, ok := p.follow.participantInput(data, payload); ok {
			p.enqueueFollow(input, ack)
			return
		}
	}
	if input, delegated := p.delegatedInput(data); delegated {
		if p.follow == nil || input.delegated == nil {
			ack()
			return
		}
		p.follow.enqueue(followRoot{input.origin.Channel, input.origin.Thread}, func() {
			if err := p.follow.admit(input); err != nil {
				slog.Warn("slack: delegated mention admission unavailable")
				return
			}
			ack()
		})
		return
	}
	if p.follow == nil || !p.followConfig.enabled {
		legacy()
		return
	}
	if dm, ok := data.InnerEvent.Data.(*slackevents.MessageEvent); ok && dm.ChannelType == "im" && dm.Channel == p.mentions.dm {
		p.follow.enqueue(followRoot{channel: dm.Channel}, legacy)
		return
	}
	input, ok := p.follow.ownerFollowInput(data, payload)
	if !ok {
		ack()
		return
	}
	p.enqueueFollow(input, ack)
}

func (p *Platform) enqueueFollow(input followInput, ack func()) {
	p.follow.enqueue(followRoot{input.origin.Channel, input.origin.Thread}, func() {
		if err := p.follow.admit(input); err != nil {
			slog.Warn("slack: follow admission unavailable")
			return
		}
		ack()
	})
}

// admitStrictEvent runs the strict policy over one Events API callback and
// logs every dropped event with its channel, user and reason (never its text).
func (p *Platform) admitStrictEvent(data slackevents.EventsAPIEvent, payload json.RawMessage) (*core.Message, bool) {
	message, files, reason := p.strictInput(data, true)
	if reason != "" {
		logStrictDrop(data, p.mentionBot, reason)
		return nil, false
	}
	if len(files) != 0 && p.loadStrictFiles(message, files) != nil {
		logStrictDrop(data, p.mentionBot, "attachment_rejected")
		return nil, false
	}
	if rc := message.ReplyCtx.(replyContext); rc.origin.Kind == "app_mention" {
		var parts []string
		if p.sharedChannel(rc.origin.Channel, payload) {
			parts = append(parts, sharedChannelNotice)
		}
		if source := rc.mentionSource(); source != "" {
			parts = append(parts, source)
		}
		message.ExtraContent = strings.Join(parts, "\n")
	}
	return message, true
}

// strictEventSummary is the non-sensitive subset of an inner event used for
// drop diagnostics.
type strictEventSummary struct {
	Type        string `json:"type"`
	Subtype     string `json:"subtype"`
	Channel     string `json:"channel"`
	ChannelType string `json:"channel_type"`
	User        string `json:"user"`
	BotID       string `json:"bot_id"`
}

func summarizeStrictEvent(data slackevents.EventsAPIEvent) strictEventSummary {
	var s strictEventSummary
	if cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent); ok && cb.InnerEvent != nil {
		_ = json.Unmarshal(*cb.InnerEvent, &s)
	}
	return s
}

// addressedToBot reports whether a dropped event was aimed at the bot (a
// mention or a human DM), which is when a silent drop would surprise the
// sender. Ambient channel chatter and bot echoes stay at debug level.
func (s strictEventSummary) addressedToBot(bot string) bool {
	if s.BotID != "" || (bot != "" && s.User == bot) {
		return false
	}
	return s.Type == "app_mention" || (s.Type == "message" && s.ChannelType == "im")
}

func logStrictDrop(data slackevents.EventsAPIEvent, bot, reason string) {
	s := summarizeStrictEvent(data)
	level := slog.LevelDebug
	if s.addressedToBot(bot) {
		level = slog.LevelInfo
	}
	kind := s.Type
	if s.Type == "message" && s.ChannelType != "" {
		kind = s.Type + ":" + s.ChannelType
	}
	attrs := []any{"reason", reason, "kind", kind, "channel", s.Channel, "user", s.User}
	if s.Subtype != "" {
		attrs = append(attrs, "subtype", s.Subtype)
	}
	slog.Log(context.Background(), level, "slack: strict policy dropped event", attrs...)
}
