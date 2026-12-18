package slack

import (
	"testing"

	"github.com/slack-go/slack/slackevents"
)

func TestBoundSlackPreservesOpaqueEventAndThread(t *testing.T) {
	data := slackevents.EventsAPIEvent{
		Type: slackevents.CallbackEvent,
		Data: &slackevents.EventsAPICallbackEvent{APIAppID: "A", TeamID: "T", EventID: "EvMixedCase"},
	}
	ev := &slackevents.MessageEvent{Type: "message", User: "U", Channel: "D", ChannelType: "im", Text: "text",
		TimeStamp: "1700000002.000001", ThreadTimeStamp: "1700000001.000001"}
	data.InnerEvent.Data = ev
	o, text, ok := boundInput(data)
	if !ok || o.Event != "EvMixedCase" || o.Thread != ev.ThreadTimeStamp || text != ev.Text {
		t.Fatal("valid request lost source or reply identity")
	}
	ev.SubType = "message_changed"
	if _, _, ok := boundInput(data); ok {
		t.Fatal("message edit reached bound intake")
	}
}
