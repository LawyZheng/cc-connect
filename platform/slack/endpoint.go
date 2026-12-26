//go:build !slack_smoke

package slack

import (
	"net/url"

	"github.com/slack-go/slack"
)

func strictFileEndpoint(u *url.URL) bool { return u.Scheme == "https" && u.Host == "files.slack.com" }

func slackAPIEndpoint() string { return slack.APIURL }
