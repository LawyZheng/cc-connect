//go:build slack_smoke

package slack

import (
	"net"
	"net/url"
	"os"

	"github.com/slack-go/slack"
)

func apiEndpointOption() func(*slack.Client) {
	u, err := url.Parse(os.Getenv("CC_SLACK_SMOKE_URL"))
	if err != nil || u.Scheme != "http" || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		panic("Slack smoke build requires a loopback endpoint")
	}
	return slack.OptionAPIURL(u.String())
}
