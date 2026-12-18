package core

import "context"

// BoundOrigin is supplied by the authenticated platform adapter before generic message processing.
type BoundOrigin struct {
	App, Team, Channel, User, Kind, Event, Timestamp, Thread string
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
