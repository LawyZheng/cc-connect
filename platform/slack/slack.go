package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

func init() {
	core.RegisterPlatform("slack", New)
}

type replyContext struct {
	channel   string
	timestamp string           // thread_ts for threading replies
	msgTS     string           // ts of the message that triggered this turn (reaction target)
	origin    core.BoundOrigin // set only by authenticated strict policy intake
	final     *followFinal
}

func (rc replyContext) FinalTextOnly() bool { return rc.final != nil }

type followFinal struct {
	ctx    context.Context
	once   sync.Once
	result chan string
}

func (rc replyContext) FinalTextContext() context.Context {
	if rc.final != nil {
		return rc.final.ctx
	}
	return nil
}

func (rc replyContext) FinishFinalText() {
	if rc.final != nil {
		rc.final.once.Do(func() { close(rc.final.result) })
	}
}

func (rc replyContext) ConsumeFinalText(text string, silent bool) {
	rc.final.once.Do(func() {
		if !silent {
			rc.final.result <- text
		} else {
			rc.final.result <- ""
		}
		close(rc.final.result)
	})
}

// reactionTS returns the timestamp reactions should target: the triggering
// message itself when known, otherwise the thread root. This matters in
// threads, where the root can be an unrelated message posted days earlier by
// someone else — the working indicator belongs on the message that summoned
// the bot.
func (rc replyContext) reactionTS() string {
	if rc.msgTS != "" {
		return rc.msgTS
	}
	return rc.timestamp
}

func (rc replyContext) mentionSource() string {
	if !validPolicyID(rc.channel, "CG") || !boundTimestamp.MatchString(rc.timestamp) ||
		!boundTimestamp.MatchString(rc.msgTS) || rc.timestamp > rc.msgTS {
		return ""
	}
	return fmt.Sprintf("Slack source: channel_id=%s thread_ts=%s message_ts=%s", rc.channel, rc.timestamp, rc.msgTS)
}

type Platform struct {
	botToken          string
	appToken          string
	allowFrom         string
	sessionScope      string // "user" (default) | "channel" | "thread"
	client            *slack.Client
	socket            *socketmode.Client
	handler           core.MessageHandler
	boundIngress      core.BoundIngress
	sharedReply       core.SharedReply
	followConfig      *followConfig
	rankFollowHistory core.ScopedHistoryRanker
	follow            *followRuntime
	eventWG           sync.WaitGroup
	mentions          *mentionPolicy
	mentionBot        string
	mentionBotID      string
	mentionDedupe     core.MessageDedup
	sharedStatus      sharedStatusCache
	cancel            context.CancelFunc
	channelNameCache  map[string]string
	channelCacheMu    sync.RWMutex
	userNameCache     sync.Map // userID -> display name
}

func New(opts map[string]any) (core.Platform, error) {
	botToken, _ := opts["bot_token"].(string)
	appToken, _ := opts["app_token"].(string)
	allowFrom, _ := opts["allow_from"].(string)
	core.CheckAllowFrom("slack", allowFrom)
	shareSessionInChannel, _ := opts["share_session_in_channel"].(bool)
	if botToken == "" || appToken == "" {
		return nil, fmt.Errorf("slack: bot_token and app_token are required")
	}
	mentions, err := parseMentionPolicy(opts)
	if err != nil {
		return nil, err
	}
	followConfig, err := parseFollowConfig(opts, mentions)
	if err != nil {
		return nil, err
	}
	scope := normalizeSessionScope(opts["session_scope"], shareSessionInChannel)
	if scope == "thread" {
		slog.Warn("slack: session_scope=thread gives each Slack thread its own session; " +
			"if your agent runtime is tmux, also set window_per_session=true — " +
			"without it, concurrent threads share a single pane and their output will interleave")
	}
	return &Platform{
		botToken:         botToken,
		appToken:         appToken,
		allowFrom:        allowFrom,
		mentions:         mentions,
		followConfig:     followConfig,
		sessionScope:     scope,
		channelNameCache: make(map[string]string),
	}, nil
}

// normalizeSessionScope resolves the configured session_scope option to one of
// "user" | "channel" | "thread". For backward compatibility, when session_scope
// is unset, share_session_in_channel = true maps to "channel"; otherwise the
// default is "user". Unknown values fall back to the share-derived default.
func normalizeSessionScope(raw any, shareInChannel bool) string {
	fallback := "user"
	if shareInChannel {
		fallback = "channel"
	}
	s, _ := raw.(string)
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "user":
		return "user"
	case "channel":
		return "channel"
	case "thread":
		return "thread"
	case "":
		return fallback
	default:
		slog.Warn("slack: unknown session_scope, falling back", "session_scope", s, "using", fallback)
		return fallback
	}
}

// buildSessionKey derives the engine session key for an incoming Slack event
// according to the configured session_scope:
//   - "channel": one session per channel            -> slack:<channel>
//   - "thread":  one session per thread (parent ts)  -> slack:<channel>:t:<threadTS>
//   - "user":    one session per (channel, user)     -> slack:<channel>:<user>  (default)
//
// threadTS must be the thread root timestamp; pass "" when no thread context is
// available (e.g. slash commands), in which case "thread" falls back to "user".
func (p *Platform) buildSessionKey(channel, user, threadTS string) string {
	switch p.sessionScope {
	case "channel":
		return fmt.Sprintf("slack:%s", channel)
	case "thread":
		if threadTS != "" {
			return fmt.Sprintf("slack:%s:t:%s", channel, threadTS)
		}
		return fmt.Sprintf("slack:%s:%s", channel, user)
	default:
		return fmt.Sprintf("slack:%s:%s", channel, user)
	}
}

// threadRootTS returns the thread parent timestamp for an event: the existing
// thread_ts when the message is already in a thread, otherwise the message's
// own ts (which becomes the thread root once the bot replies in-thread).
func threadRootTS(threadTS, msgTS string) string {
	if threadTS != "" {
		return threadTS
	}
	return msgTS
}

func (p *Platform) Name() string { return "slack" }

func (p *Platform) SetSharedReply(agent core.SharedReply) {
	p.sharedReply = agent
}

func (p *Platform) SetScopedHistoryRanker(rank core.ScopedHistoryRanker) {
	p.rankFollowHistory = rank
}

func (p *Platform) Start(handler core.MessageHandler) error {
	return p.start(handler, slackAPIEndpoint())
}

func (p *Platform) start(handler core.MessageHandler, api string) error {
	p.handler = handler
	if p.followConfig != nil && len(p.followConfig.sharedChats) > 0 && p.sharedReply == nil {
		return fmt.Errorf("slack: shared follow chats require a compatible agent")
	}

	p.client = slack.New(p.botToken,
		slack.OptionAppLevelToken(p.appToken),
		slack.OptionAPIURL(api),
	)
	if p.mentions != nil {
		if p.boundIngress != nil {
			return fmt.Errorf("slack: strict platform policy cannot be combined with legacy bound ingress")
		}
		if err := p.verifyMentionBot(context.Background()); err != nil {
			return err
		}
	}
	if p.mentions != nil && (len(p.mentions.guests) != 0 || p.mentions.senderApp != "") && p.followConfig == nil {
		slog.Warn("slack: delegated mentions require a configured text-only responder")
	}
	p.socket = socketmode.New(p.client)

	ctx, cancel := context.WithCancel(context.Background())
	if p.followConfig != nil {
		follow, err := p.startFollow(ctx, api)
		if err != nil {
			cancel()
			return err
		}
		p.follow = follow
	}
	p.cancel = cancel

	p.eventWG.Add(1)
	go func() {
		defer p.eventWG.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case evt, ok := <-p.socket.Events:
				if !ok {
					return
				}
				p.handleEvent(evt)
			}
		}
	}()

	go func() {
		if err := p.socket.RunContext(ctx); err != nil && ctx.Err() == nil {
			slog.Error("slack: socket mode stopped", "error", p.redactSocketError(err))
		}
	}()

	slog.Info("slack: socket mode starting", "strict", p.mentions != nil, "bot_user", p.mentionBot)
	return nil
}

// socketURL matches websocket URLs, whose query carries a connection ticket.
var socketURL = regexp.MustCompile(`wss?://\S+`)

func (p *Platform) redactSocketError(err error) string {
	if err == nil {
		return ""
	}
	msg := core.RedactToken(core.RedactToken(err.Error(), p.botToken), p.appToken)
	return socketURL.ReplaceAllString(msg, "wss://[REDACTED]")
}

// logSocketLifecycle records socket-mode connection state at INFO/WARN so a
// silent connection failure is visible without debug logging. It reports
// whether the event is purely a lifecycle event with nothing left to handle.
func (p *Platform) logSocketLifecycle(evt socketmode.Event) bool {
	switch evt.Type {
	case socketmode.EventTypeConnecting:
		attrs := []any{}
		if ce, ok := evt.Data.(*slack.ConnectingEvent); ok && ce != nil {
			attrs = append(attrs, "attempt", ce.Attempt, "connection", ce.ConnectionCount)
		}
		slog.Info("slack: socket mode connecting", attrs...)
	case socketmode.EventTypeConnected:
		attrs := []any{"strict", p.mentions != nil}
		if ce, ok := evt.Data.(*socketmode.ConnectedEvent); ok && ce != nil {
			attrs = append(attrs, "connection", ce.ConnectionCount)
		}
		if p.mentions != nil {
			attrs = append(attrs, "app", p.mentions.app, "team", p.mentions.team, "bot_user", p.mentionBot)
		}
		slog.Info("slack: socket mode connected", attrs...)
	case socketmode.EventTypeConnectionError:
		attrs := []any{}
		if ce, ok := evt.Data.(*slack.ConnectionErrorEvent); ok && ce != nil {
			attrs = append(attrs, "attempt", ce.Attempt, "backoff", ce.Backoff, "error", p.redactSocketError(ce.ErrorObj))
		}
		slog.Warn("slack: socket mode connection error", attrs...)
	case socketmode.EventTypeInvalidAuth:
		slog.Error("slack: socket mode invalid auth")
	case socketmode.EventTypeIncomingError:
		attrs := []any{}
		if ie, ok := evt.Data.(*slack.IncomingEventError); ok && ie != nil {
			attrs = append(attrs, "error", p.redactSocketError(ie.ErrorObj))
		}
		slog.Warn("slack: socket mode connection lost, reconnecting", attrs...)
	case socketmode.EventTypeDisconnect:
		attrs := []any{}
		if evt.Request != nil {
			attrs = append(attrs, "reason", evt.Request.Reason)
		}
		slog.Warn("slack: socket mode disconnect requested by Slack, reconnecting", attrs...)
		return false
	case socketmode.EventTypeHello:
		attrs := []any{}
		if evt.Request != nil {
			attrs = append(attrs, "connections", evt.Request.NumConnections)
		}
		slog.Info("slack: socket mode hello", attrs...)
		return false
	default:
		return false
	}
	return true
}

func (p *Platform) handleEvent(evt socketmode.Event) {
	if p.logSocketLifecycle(evt) {
		return
	}
	if p.boundIngress != nil {
		p.handleBoundEvent(evt)
		return
	}
	if p.mentions != nil {
		p.handleStrictEvent(evt)
		return
	}

	slog.Debug("slack: raw event received", "type", evt.Type)
	switch evt.Type {
	case socketmode.EventTypeEventsAPI:
		data, ok := evt.Data.(slackevents.EventsAPIEvent)
		if !ok {
			slog.Debug("slack: EventsAPI type assertion failed")
			return
		}
		slog.Debug("slack: EventsAPI event", "outer_type", data.Type, "inner_type", data.InnerEvent.Type)
		if evt.Request != nil {
			p.socket.Ack(*evt.Request)
		}

		if data.Type == slackevents.CallbackEvent {
			switch ev := data.InnerEvent.Data.(type) {
			case *slackevents.AppMentionEvent:
				if ev.BotID != "" || ev.User == "" {
					return
				}

				if ts := ev.TimeStamp; ts != "" {
					if dotIdx := strings.IndexByte(ts, '.'); dotIdx > 0 {
						if sec, err := strconv.ParseInt(ts[:dotIdx], 10, 64); err == nil {
							if core.IsOldMessage(time.Unix(sec, 0)) {
								slog.Debug("slack: ignoring old app_mention after restart", "ts", ts)
								return
							}
						}
					}
				}

				slog.Debug("slack: app_mention received", "user", ev.User, "channel", ev.Channel)

				if !core.AllowList(p.allowFrom, ev.User) {
					slog.Debug("slack: app_mention from unauthorized user", "user", ev.User)
					return
				}

				threadTS := threadRootTS(ev.ThreadTimeStamp, ev.TimeStamp)
				sessionKey := p.buildSessionKey(ev.Channel, ev.User, threadTS)

				var shareFiles []slackevents.File
				if cb, ok := data.Data.(*slackevents.EventsAPICallbackEvent); ok {
					shareFiles = parseSlackInnerEventFiles(cb.InnerEvent)
				}
				images, audio, docFiles := p.processSlackFileShares(shareFiles)
				content := stripAppMentionText(ev.Text)
				if content == "" && len(images) == 0 && audio == nil && len(docFiles) == 0 {
					return
				}
				rc := replyContext{channel: ev.Channel, timestamp: threadTS, msgTS: ev.TimeStamp}
				msg := &core.Message{
					SessionKey: sessionKey, Platform: "slack",
					UserID: ev.User, UserName: p.resolveUserName(ev.User),
					ChatName:     p.resolveChannelNameForMsg(ev.Channel),
					Content:      content,
					ExtraContent: rc.mentionSource(),
					Images:       images,
					Files:        docFiles,
					Audio:        audio,
					MessageID:    ev.TimeStamp,
					ReplyCtx:     rc,
				}
				p.handler(p, msg)

			case *slackevents.AssistantThreadStartedEvent:
				// User opened a Slack Assistant Chat thread for this app.
				// Subsequent messages arrive with ThreadTimeStamp set;
				// assistantOrThreadTS() routes replies into that thread (Chat tab UI).
				slog.Info("slack: assistant_thread_started",
					"user", ev.AssistantThread.UserID,
					"channel", ev.AssistantThread.ChannelID,
					"thread_ts", ev.AssistantThread.ThreadTimeStamp)
				_ = p.client.SetAssistantThreadsStatus(slack.AssistantThreadsSetStatusParameters{
					ChannelID: ev.AssistantThread.ChannelID,
					ThreadTS:  ev.AssistantThread.ThreadTimeStamp,
					Status:    "",
				})

			case *slackevents.MessageEvent:
				if ev.BotID != "" || ev.User == "" {
					return
				}

				if ts := ev.TimeStamp; ts != "" {
					if dotIdx := strings.IndexByte(ts, '.'); dotIdx > 0 {
						if sec, err := strconv.ParseInt(ts[:dotIdx], 10, 64); err == nil {
							if core.IsOldMessage(time.Unix(sec, 0)) {
								slog.Debug("slack: ignoring old message after restart", "ts", ts)
								return
							}
						}
					}
				}

				slog.Debug("slack: message received", "user", ev.User, "channel", ev.Channel)

				if !core.AllowList(p.allowFrom, ev.User) {
					slog.Debug("slack: message from unauthorized user", "user", ev.User)
					return
				}

				// Use the same timestamp the reply will be routed to
				// (assistantOrThreadTS): thread root in a thread, the message ts
				// for a top-level channel message, and "" for a top-level DM —
				// so DMs fall back to the user-scoped key and stay continuous.
				threadTS := assistantOrThreadTS(ev)
				sessionKey := p.buildSessionKey(ev.Channel, ev.User, threadTS)
				ts := ev.TimeStamp

				images, audio, docFiles := p.processSlackFileShares(ev.Files)

				if ev.Text == "" && len(images) == 0 && audio == nil && len(docFiles) == 0 {
					return
				}

				msg := &core.Message{
					SessionKey: sessionKey, Platform: "slack",
					UserID: ev.User, UserName: p.resolveUserName(ev.User),
					ChatName: p.resolveChannelNameForMsg(ev.Channel),
					Content:  ev.Text, Images: images, Files: docFiles, Audio: audio,
					MessageID: ts,
					ReplyCtx:  replyContext{channel: ev.Channel, timestamp: threadTS, msgTS: ts},
				}
				p.handler(p, msg)
			}
		}

	case socketmode.EventTypeSlashCommand:
		cmd, ok := evt.Data.(slack.SlashCommand)
		if !ok {
			slog.Debug("slack: slash command type assertion failed")
			return
		}
		if evt.Request != nil {
			p.socket.Ack(*evt.Request)
		}

		if !core.AllowList(p.allowFrom, cmd.UserID) {
			slog.Debug("slack: slash command from unauthorized user", "user", cmd.UserID)
			return
		}

		// Convert slash command to a regular message with / prefix so the
		// engine's command handling picks it up.
		cmdName := strings.TrimPrefix(cmd.Command, "/")
		content := "/" + cmdName
		if cmd.Text != "" {
			content += " " + cmd.Text
		}

		sessionKey := p.buildSessionKey(cmd.ChannelID, cmd.UserID, "")

		msg := &core.Message{
			SessionKey: sessionKey, Platform: "slack",
			UserID: cmd.UserID, UserName: cmd.UserName,
			Content:  content,
			ReplyCtx: replyContext{channel: cmd.ChannelID},
		}
		slog.Debug("slack: slash command", "command", cmd.Command, "text", cmd.Text, "user", cmd.UserID)
		p.handler(p, msg)
	}
}

func stripAppMentionText(text string) string {
	if idx := strings.Index(text, "> "); idx != -1 && strings.HasPrefix(text, "<@") {
		return strings.TrimSpace(text[idx+2:])
	}
	return text
}

// parseSlackInnerEventFiles extracts the files array from a raw Events API inner
// event. AppMentionEvent is unmarshaled without a Files field in slack-go, but
// Slack still includes "files" in the JSON when a mention is sent with uploads.
func parseSlackInnerEventFiles(raw *json.RawMessage) []slackevents.File {
	if raw == nil || len(*raw) == 0 {
		return nil
	}
	var wrapper struct {
		Files []slackevents.File `json:"files"`
	}
	if err := json.Unmarshal(*raw, &wrapper); err != nil {
		slog.Debug("slack: parse inner event files", "error", err)
		return nil
	}
	return wrapper.Files
}

// processSlackFileShares downloads Slack file shares and maps them to core
// attachments. Non-audio/non-image types (e.g. PDF, text) become FileAttachment
// so the engine can persist them and pass paths to the agent.
func (p *Platform) processSlackFileShares(files []slackevents.File) (images []core.ImageAttachment, audio *core.AudioAttachment, docFiles []core.FileAttachment) {
	for _, f := range files {
		fileURL := f.URLPrivateDownload
		if fileURL == "" {
			fileURL = f.URLPrivate
		}
		if fileURL == "" {
			slog.Warn("slack: file has no download URL", "file_id", f.ID, "name", f.Name)
			continue
		}

		mt := strings.TrimSpace(strings.ToLower(f.Mimetype))
		switch {
		case strings.HasPrefix(mt, "audio/"):
			data, err := p.downloadSlackFile(fileURL)
			if err != nil {
				slog.Error("slack: download audio failed", "error", err, "url", core.RedactToken(fileURL, p.botToken))
				continue
			}
			format := "mp3"
			if parts := strings.SplitN(mt, "/", 2); len(parts) == 2 {
				format = parts[1]
			}
			audioMime := f.Mimetype
			if audioMime == "" {
				audioMime = mt
			}
			audio = &core.AudioAttachment{
				MimeType: audioMime, Data: data, Format: format,
			}
		case strings.HasPrefix(mt, "image/"):
			imgData, err := p.downloadSlackFile(fileURL)
			if err != nil {
				slog.Error("slack: download image failed", "error", err, "url", core.RedactToken(fileURL, p.botToken))
				continue
			}
			images = append(images, core.ImageAttachment{
				MimeType: f.Mimetype, Data: imgData, FileName: slackFileDisplayName(f),
			})
		default:
			data, err := p.downloadSlackFile(fileURL)
			if err != nil {
				slog.Error("slack: download file failed", "error", err, "url", core.RedactToken(fileURL, p.botToken))
				continue
			}
			if mt == "" {
				mt = "application/octet-stream"
			}
			docFiles = append(docFiles, core.FileAttachment{
				MimeType: mt,
				Data:     data,
				FileName: slackFileDisplayName(f),
			})
		}
	}
	return images, audio, docFiles
}

func slackFileDisplayName(f slackevents.File) string {
	if f.Name != "" {
		return f.Name
	}
	return f.Title
}

// assistantOrThreadTS returns the thread_ts to use for the bot's reply.
//
// For Slack Assistant apps (Agent toggle on), the user's "Chat" tab is a
// dedicated thread. Messages typed there arrive as message.im events with
// ThreadTimeStamp set to the assistant thread's root ts. The bot's reply
// MUST include that thread_ts on chat.postMessage to land in the Chat tab
// — without it, the reply goes to the DM root and surfaces in the History
// tab feed instead, breaking the conversational UX.
//
// For regular channel messages (not DM, not already in a thread): use the
// message's own TimeStamp so replies are threaded under the user's message,
// preserving the old behavior of keeping conversations in threads.
//
// For DM messages (channel_type=im) that are not in an Assistant thread:
// return empty so replies go top-level (natural 1-on-1 conversation).
func assistantOrThreadTS(ev *slackevents.MessageEvent) string {
	if ev.ThreadTimeStamp != "" {
		// Already in a thread (Assistant Chat tab or regular thread reply).
		return ev.ThreadTimeStamp
	}
	// For non-DM channels, thread under the user's message.
	if ev.ChannelType != "im" {
		return ev.TimeStamp
	}
	// DM top-level: top-level reply is natural.
	return ""
}

func (p *Platform) Reply(ctx context.Context, rctx any, content string) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("slack: invalid reply context type %T", rctx)
	}

	if rc.FinalTextOnly() {
		return nil
	}
	_, _, err := p.postText(ctx, rc, content, false)
	if err != nil {
		return fmt.Errorf("slack: send: %w", err)
	}
	return nil
}

// Send sends a new message (or threaded reply if rctx has timestamp).
// Patched 2026-05-03: use thread_ts when present so replies in Slack Assistant
// Chat tab land in the right thread (not the History tab feed).
func (p *Platform) Send(ctx context.Context, rctx any, content string) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("slack: invalid reply context type %T", rctx)
	}

	if rc.FinalTextOnly() {
		return nil
	}
	_, _, err := p.postText(ctx, rc, content, false)
	if err != nil {
		return fmt.Errorf("slack: send: %w", err)
	}
	return nil
}

// SendImage uploads and sends an image to the channel.
// Implements core.ImageSender.
func (p *Platform) SendImage(ctx context.Context, rctx any, img core.ImageAttachment) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("slack: SendImage: invalid reply context type %T", rctx)
	}
	if rc.FinalTextOnly() || !p.verifiedReply(rc) {
		return fmt.Errorf("slack: image destination not authorized")
	}

	name := img.FileName
	if name == "" {
		name = "image.png"
	}

	_, err := p.client.UploadFileV2Context(ctx, slack.UploadFileV2Parameters{
		Reader:          bytes.NewReader(img.Data),
		FileSize:        len(img.Data),
		Filename:        name,
		Channel:         rc.channel,
		ThreadTimestamp: rc.timestamp,
	})
	if err != nil {
		return fmt.Errorf("slack: send image: %w", err)
	}
	return nil
}

var _ core.ImageSender = (*Platform)(nil)
var _ core.ObserverTarget = (*Platform)(nil)

// SendObservation implements core.ObserverTarget for terminal session observation.
func (p *Platform) SendObservation(ctx context.Context, channelID, text string) error {
	if p.mentions != nil {
		return fmt.Errorf("slack: strict mode requires an authenticated reply context")
	}
	_, _, err := p.client.PostMessageContext(ctx, channelID,
		slack.MsgOptionText(text, false),
		slack.MsgOptionDisableLinkUnfurl(),
	)
	if err != nil {
		return fmt.Errorf("slack: send observation: %w", err)
	}
	return nil
}

// SendFile uploads and sends a generic file to the channel.
// Implements core.FileSender.
func (p *Platform) SendFile(ctx context.Context, rctx any, file core.FileAttachment) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("slack: SendFile: invalid reply context type %T", rctx)
	}
	if rc.FinalTextOnly() || !p.verifiedReply(rc) {
		return fmt.Errorf("slack: file destination not authorized")
	}

	name := file.FileName
	if name == "" {
		name = "attachment"
	}

	_, err := p.client.UploadFileV2Context(ctx, slack.UploadFileV2Parameters{
		Reader:          bytes.NewReader(file.Data),
		FileSize:        len(file.Data),
		Filename:        name,
		Channel:         rc.channel,
		ThreadTimestamp: rc.timestamp,
	})
	if err != nil {
		return fmt.Errorf("slack: send file: %w", err)
	}
	return nil
}

var _ core.FileSender = (*Platform)(nil)

func (p *Platform) downloadSlackFile(url string) ([]byte, error) {
	if url == "" {
		return nil, fmt.Errorf("empty URL")
	}
	req, _ := http.NewRequest("GET", url, nil)
	req.Header.Set("Authorization", "Bearer "+p.botToken)
	resp, err := core.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s", core.RedactToken(err.Error(), p.botToken))
	}
	defer resp.Body.Close()

	// Check if we got an unexpected status code (e.g., redirect to login page)
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("download failed with status %d: %s", resp.StatusCode, string(body))
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}

	// Basic sanity check: detect if we received HTML instead of binary data
	if len(data) > 0 && (bytes.HasPrefix(data, []byte("<!DOCTYPE")) || bytes.HasPrefix(data, []byte("<html"))) {
		return nil, fmt.Errorf("received HTML response (likely missing auth); first 100 bytes: %s", string(data[:min(100, len(data))]))
	}

	return data, nil
}

func (p *Platform) ReconstructReplyCtx(sessionKey string) (any, error) {
	if p.boundIngress != nil {
		return nil, fmt.Errorf("slack: bound delivery requires its original route")
	}
	// slack:{channel}:{user}  |  slack:{channel}:t:{threadTS}  |  slack:{channel}
	parts := strings.SplitN(sessionKey, ":", 3)
	if len(parts) < 2 || parts[0] != "slack" {
		return nil, fmt.Errorf("slack: invalid session key %q", sessionKey)
	}
	rc := replyContext{channel: parts[1]}
	// Thread-scoped keys carry the thread root ts as a "t:<ts>" suffix; preserve
	// it so proactive replies (cron, send-to-session, restart/model/delete
	// notifications) post into the original thread instead of the channel root.
	if len(parts) == 3 && strings.HasPrefix(parts[2], "t:") {
		rc.timestamp = strings.TrimPrefix(parts[2], "t:")
	}
	return rc, nil
}

func (p *Platform) resolveUserName(userID string) string {
	if cached, ok := p.userNameCache.Load(userID); ok {
		return cached.(string)
	}
	user, err := p.client.GetUserInfo(userID)
	if err != nil {
		slog.Debug("slack: resolve user name failed", "user", userID, "error", err)
		return userID
	}
	name := user.RealName
	if name == "" {
		name = user.Profile.DisplayName
	}
	if name == "" {
		name = userID
	}
	p.userNameCache.Store(userID, name)
	return name
}

func (p *Platform) resolveChannelNameForMsg(channelID string) string {
	name, err := p.ResolveChannelName(channelID)
	if err != nil || name == "" {
		return channelID
	}
	return name
}

func (p *Platform) ResolveChannelName(channelID string) (string, error) {
	p.channelCacheMu.RLock()
	if name, ok := p.channelNameCache[channelID]; ok {
		p.channelCacheMu.RUnlock()
		return name, nil
	}
	p.channelCacheMu.RUnlock()

	info, err := p.client.GetConversationInfo(&slack.GetConversationInfoInput{
		ChannelID: channelID,
	})
	if err != nil {
		return "", fmt.Errorf("slack: resolve channel name for %s: %w", channelID, err)
	}

	p.channelCacheMu.Lock()
	p.channelNameCache[channelID] = info.Name
	p.channelCacheMu.Unlock()

	return info.Name, nil
}

// FormattingInstructions returns Slack mrkdwn formatting guidance for the agent.
func (p *Platform) FormattingInstructions() string {
	return `You are responding in Slack. Use Slack's mrkdwn format, NOT standard Markdown:
- Bold: *text* (single asterisks, not double)
- Italic: _text_
- Strikethrough: ~text~
- Code: ` + "`text`" + `
- Code block: ` + "```text```" + `
- Blockquote: > text
- Lists: use bullet (•) or numbered lists normally
- Links: <url|display text>
- Do NOT use ## headings — Slack does not render them. Use *bold text* on its own line instead.`
}

// StartTyping adds emoji reactions to the user's message as a heartbeat
// indicator so the user knows the bot is still working.
//
// Timeline:
//   - Immediately: eyes
//   - After 2 minutes: clock
//   - Every 5 minutes after that: one more emoji (sequential from extras list)
//
// All reactions are removed when the returned stop function is called.
func (p *Platform) StartTyping(ctx context.Context, rctx any) (stop func()) {
	rc, ok := rctx.(replyContext)
	if !ok || rc.FinalTextOnly() || rc.channel == "" || rc.reactionTS() == "" {
		return func() {}
	}

	ref := slack.ItemRef{Channel: rc.channel, Timestamp: rc.reactionTS()}
	var mu sync.Mutex
	var added []string

	addReaction := func(emoji string) {
		if err := p.client.AddReaction(emoji, ref); err != nil {
			slog.Debug("slack: add reaction failed", "emoji", emoji, "error", err)
			return
		}
		mu.Lock()
		added = append(added, emoji)
		mu.Unlock()
	}

	// Immediately add eyes
	addReaction("eyes")

	extras := []string{
		"hourglass_flowing_sand", "hourglass", "gear", "hammer_and_wrench",
		"mag", "bulb", "rocket", "zap", "fire", "sparkles",
		"brain", "crystal_ball", "jigsaw", "microscope", "satellite",
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()

		// After 2 minutes, add clock
		timer := time.NewTimer(2 * time.Minute)
		defer timer.Stop()
		select {
		case <-timer.C:
			addReaction("clock1")
		case <-done:
			return
		}

		// Every 5 minutes, add a random extra emoji
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		idx := 0
		for {
			select {
			case <-ticker.C:
				if idx < len(extras) {
					addReaction(extras[idx])
					idx++
				}
			case <-done:
				return
			}
		}
	}()

	return func() {
		close(done)
		wg.Wait()
		mu.Lock()
		emojis := make([]string, len(added))
		copy(emojis, added)
		mu.Unlock()
		for _, emoji := range emojis {
			if err := p.client.RemoveReaction(emoji, ref); err != nil {
				slog.Debug("slack: remove reaction failed", "emoji", emoji, "error", err)
			}
		}
	}
}

func (p *Platform) Stop() error {
	if p.cancel != nil {
		p.cancel()
	}
	p.eventWG.Wait()
	if p.follow != nil {
		return p.follow.close()
	}
	return nil
}
