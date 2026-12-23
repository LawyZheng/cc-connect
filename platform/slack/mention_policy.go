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

var policyID = regexp.MustCompile(`^[A-Z][A-Z0-9]+$`)
var literalSlackText = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

type mentionPolicy struct {
	app, team, dm, owner string
	channels, senders    []string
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
	keys := []string{"strict_app", "strict_team", "strict_dm", "strict_owner", "mention_channels", "mention_senders"}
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
	channels, channelErr := policyIDs(opts["mention_channels"], "CG")
	senders, senderErr := policyIDs(opts["mention_senders"], "UW")
	if !validPolicyID(app, "A") || !validPolicyID(team, "T") ||
		!validPolicyID(dm, "D") || !validPolicyID(owner, "UW") ||
		channelErr != nil || senderErr != nil || (len(channels) == 0) != (len(senders) == 0) {
		return nil, errors.New("slack: strict mode requires exact app, team, owner and DM IDs, and paired mention allowlists")
	}
	return &mentionPolicy{app: app, team: team, dm: dm, owner: owner, channels: channels, senders: senders}, nil
}

func (policy *mentionPolicy) allows(o core.BoundOrigin) bool {
	if o.App != policy.app || o.Team != policy.team {
		return false
	}
	if o.Kind == "im" {
		return o.Channel == policy.dm && o.User == policy.owner
	}
	return o.Kind == "app_mention" && o.Thread != "" &&
		slices.Contains(policy.channels, o.Channel) && slices.Contains(policy.senders, o.User)
}

func (p *Platform) verifiedReply(rc replyContext) bool {
	return p.mentions == nil || (p.mentions.allows(rc.origin) && rc.origin.Channel == rc.channel &&
		rc.origin.Thread == rc.timestamp && core.AllowList(p.allowFrom, rc.origin.User))
}

func (p *Platform) verifyMentionBot(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	auth, err := p.client.AuthTestContext(ctx)
	if err != nil || auth == nil || auth.TeamID != p.mentions.team || auth.BotID == "" || !validPolicyID(auth.UserID, "UW") {
		return errors.New("slack: strict mode could not verify the configured workspace and bot")
	}
	p.mentionBot = auth.UserID
	return nil
}

func (p *Platform) strictMessage(data slackevents.EventsAPIEvent) (*core.Message, bool) {
	msg, _, ok := p.strictInput(data, false)
	return msg, ok
}

func (p *Platform) strictInput(data slackevents.EventsAPIEvent, withFiles bool) (*core.Message, []string, bool) {
	cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent)
	if !ok || cb.InnerEvent == nil {
		return nil, nil, false
	}
	var identity struct {
		Team  string `json:"team"`
		Files []struct {
			ID string `json:"id"`
		} `json:"files"`
	}
	if json.Unmarshal(*cb.InnerEvent, &identity) != nil || (identity.Team != "" && identity.Team != cb.TeamID) {
		return nil, nil, false
	}
	origin, text, valid := messageInput(data, withFiles)
	if !valid {
		origin, text, valid = mentionInput(data, withFiles)
	}
	if !valid || !p.mentions.allows(origin) || !core.AllowList(p.allowFrom, origin.User) ||
		origin.User == p.mentionBot || !validPolicyID(origin.User, "UW") {
		return nil, nil, false
	}
	var files []string
	if len(identity.Files) > 4 || (!withFiles && len(identity.Files) != 0) {
		return nil, nil, false
	}
	for _, file := range identity.Files {
		if !validPolicyID(file.ID, "F") || slices.Contains(files, file.ID) {
			return nil, nil, false
		}
		files = append(files, file.ID)
	}
	seconds, _ := strconv.ParseInt(origin.Timestamp[:10], 10, 64)
	micros, _ := strconv.ParseInt(origin.Timestamp[11:], 10, 64)
	at := time.Unix(seconds, micros*1000)
	// The acceptance window is no longer than the in-process dedupe window.
	if core.IsOldMessage(at) || time.Since(at) >= time.Minute || at.After(time.Now().Add(2*time.Second)) {
		return nil, nil, false
	}
	shared := origin.Kind == "app_mention"
	if shared {
		before, after, mentioned := strings.Cut(text, "<@"+p.mentionBot+">")
		if !mentioned {
			return nil, nil, false
		}
		text = before + after
	}
	text = strings.TrimSpace(text)
	if (text == "" && len(files) == 0) || (strings.HasPrefix(text, "/") &&
		(shared || len(files) != 0 || (text != "/stop" && text != "/cancel"))) {
		return nil, nil, false
	}
	if p.mentionDedupe.IsDuplicate("event:"+origin.Event) ||
		p.mentionDedupe.IsDuplicate("message:"+origin.Channel+":"+origin.Timestamp) {
		return nil, nil, false
	}
	if shared {
		text = fmt.Sprintf("Slack message from %s:\n%s", origin.User, text)
	}
	return &core.Message{
		SessionKey: p.buildSessionKey(origin.Channel, origin.User, origin.Thread),
		Platform:   "slack", UserID: origin.User, ChannelID: origin.Channel, ChannelKey: origin.Channel,
		MessageID: origin.Timestamp, UserMessageTimeMs: at.UnixMilli(),
		Content: text, ReplyCtx: replyContext{channel: origin.Channel, timestamp: origin.Thread, msgTS: origin.Timestamp, origin: origin},
	}, files, true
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
	if evt.Request != nil {
		p.socket.Ack(*evt.Request)
	}
	if evt.Type == socketmode.EventTypeEventsAPI && evt.Request != nil {
		if data, ok := evt.Data.(slackevents.EventsAPIEvent); ok {
			if message, files, valid := p.strictInput(data, true); valid {
				if len(files) != 0 && p.loadStrictFiles(message, files) != nil {
					slog.Warn("slack: strict attachment rejected")
					return
				}
				if rc := message.ReplyCtx.(replyContext); rc.origin.Kind == "app_mention" {
					message.ExtraContent = rc.mentionSource()
				}
				p.handler(p, message)
			}
		}
	}
}
