//go:build slack_smoke

package slack

import (
	"net"
	"net/url"
	"os"
)

func smokeSlackURL() *url.URL {
	u, err := url.Parse(os.Getenv("CC_SLACK_SMOKE_URL"))
	if err != nil || u.Scheme != "http" || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		panic("Slack smoke build requires a loopback endpoint")
	}
	return u
}

func strictFileEndpoint(u *url.URL) bool {
	base := smokeSlackURL()
	return u.Scheme == base.Scheme && u.Host == base.Host
}

func slackAPIEndpoint() string { return smokeSlackURL().String() }
