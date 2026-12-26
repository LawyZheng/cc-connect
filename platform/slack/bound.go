package slack

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"

	"github.com/chenhg5/cc-connect/core"
	slackapi "github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

var boundTimestamp = regexp.MustCompile(`^[0-9]{10}\.[0-9]{6}$`)
var boundEventID = regexp.MustCompile(`^[A-Za-z0-9]{1,128}$`)

func (p *Platform) SetBoundIngress(ingress core.BoundIngress) {
	p.boundIngress = ingress
}

func boundInput(data slackevents.EventsAPIEvent) (core.BoundOrigin, string, bool) {
	return messageInput(data, false)
}

func messageInput(data slackevents.EventsAPIEvent, allowFiles bool) (core.BoundOrigin, string, bool) {
	return messageInputWithBroadcast(data, allowFiles, false)
}

func messageInputWithBroadcast(data slackevents.EventsAPIEvent, allowFiles, allowBroadcast bool) (core.BoundOrigin, string, bool) {
	cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent)
	if data.Type != slackevents.CallbackEvent || !ok || !boundEventID.MatchString(cb.EventID) {
		return core.BoundOrigin{}, "", false
	}
	ev, ok := data.InnerEvent.Data.(*slackevents.MessageEvent)
	if !ok || ev.Type != "message" ||
		(ev.SubType != "" && !(allowFiles && ev.SubType == "file_share" && len(ev.Files) != 0) &&
			!(allowBroadcast && ev.SubType == "thread_broadcast" && ev.ThreadTimeStamp != "" &&
				ev.ThreadTimeStamp != ev.TimeStamp && len(ev.Files) == 0)) || ev.Edited != nil ||
		ev.BotID != "" || ev.User == "" || ev.Channel == "" || (ev.Upload && !(allowFiles && len(ev.Files) != 0)) ||
		(!allowFiles && len(ev.Files) != 0) || len(ev.Attachments) != 0 || !boundTimestamp.MatchString(ev.TimeStamp) ||
		(ev.ThreadTimeStamp != "" && (!boundTimestamp.MatchString(ev.ThreadTimeStamp) || ev.ThreadTimeStamp > ev.TimeStamp)) ||
		(ev.UserTeam != "" && ev.UserTeam != cb.TeamID) || (ev.SourceTeam != "" && ev.SourceTeam != cb.TeamID) {
		return core.BoundOrigin{}, "", false
	}
	return core.BoundOrigin{
		App: cb.APIAppID, Team: cb.TeamID, Channel: ev.Channel, User: ev.User,
		Kind: ev.ChannelType, Event: cb.EventID, Timestamp: ev.TimeStamp, Thread: ev.ThreadTimeStamp,
	}, ev.Text, true
}

func (p *Platform) handleBoundEvent(evt socketmode.Event) {
	if evt.Request == nil {
		return
	}
	if evt.Type == socketmode.EventTypeEventsAPI {
		if data, ok := evt.Data.(slackevents.EventsAPIEvent); ok {
			origin, text, valid := boundInput(data)
			if valid && core.AllowList(p.allowFrom, origin.User) {
				if err := p.boundIngress(origin, text); err != nil {
					slog.Warn("slack: bound intake unavailable")
					return // Slack may redeliver because admission was not acknowledged.
				}
			} else {
				slog.Debug("slack: bound callback rejected")
			}
		}
	}
	p.socket.Ack(*evt.Request)
}

func (p *Platform) DeliverBound(ctx context.Context, origin core.BoundOrigin, text string) (string, error) {
	channel, ts, err := p.postText(ctx, replyContext{channel: origin.Channel, timestamp: origin.Thread}, text, true)
	if err != nil {
		var limited *slackapi.RateLimitedError
		switch {
		case errors.As(err, &limited):
			return "", fmt.Errorf("slack: bound post rate limited")
		case ctx.Err() != nil:
			return "", fmt.Errorf("slack: bound post interrupted")
		default:
			return "", fmt.Errorf("slack: bound post failed")
		}
	}
	if channel != origin.Channel || !boundTimestamp.MatchString(ts) {
		return "", fmt.Errorf("slack: bound post receipt unconfirmed")
	}
	return ts, nil
}

func (p *Platform) postText(ctx context.Context, rc replyContext, text string, bound bool) (string, string, error) {
	if !bound && !p.verifiedReply(rc) {
		return "", "", errors.New("slack: reply destination not authorized")
	}
	inert := rc.origin.Kind == "app_mention"
	payload := renderOutgoing(text, inert, true)
	var opts []slackapi.MsgOption
	if inert {
		opts = append(opts, slackapi.MsgOptionParse(false))
	}
	if rc.timestamp != "" {
		opts = append(opts, slackapi.MsgOptionTS(rc.timestamp))
	}
	if bound || inert {
		opts = append(opts, slackapi.MsgOptionDisableLinkUnfurl(), slackapi.MsgOptionDisableMediaUnfurl())
	}
	return payload.post(ctx, p.client, rc.channel, opts)
}
