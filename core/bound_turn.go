package core

import (
	"context"
	"errors"
)

// BoundOrigin is supplied by the authenticated platform adapter before generic message processing.
type BoundOrigin struct {
	App, Team, Channel, User, Kind, Event, Timestamp, Thread string
}

// SharedReplyOrigin adds the verified app attribution when the sender is a bot.
type SharedReplyOrigin struct {
	BoundOrigin
	SenderApp, SenderBot string
	Automated            bool
}

// SharedReply takes a platform-authorized text request and an explicit chat pool.
type SharedReply interface {
	SharedAnswer(context.Context, []string, SharedReplyOrigin, string, ...SharedExchange) (string, error)
}

type SharedExchange struct {
	Question, Answer string
}

var ErrSharedInputTooLarge = errors.New("shared request exceeds encoded input limit")

// Reserved whole-answer responses for shared follow turns without text.
const (
	SharedReplySilent        = "[CC_CONNECT_SILENT]"
	SharedReplyThanks        = "[CC_CONNECT_THANKS]"
	SharedReplyInformational = "[CC_CONNECT_INFORMATIONAL]"
)

type SharedReplyPlatform interface {
	SetSharedReply(SharedReply)
}

type BoundIngress func(BoundOrigin, string) error

type BoundPlatform interface {
	SetBoundIngress(BoundIngress)
	DeliverBound(context.Context, BoundOrigin, string) (string, error)
}

type BoundAgent interface {
	BindPlatform(context.Context, BoundPlatform) (BoundIngress, error)
	StartBound()
	SubmitReport(handle, reportID, text string) error
}
