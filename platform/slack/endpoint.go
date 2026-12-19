//go:build !slack_smoke

package slack

import (
	"net/url"

	"github.com/slack-go/slack"
)

func apiEndpointOption() func(*slack.Client) { return slack.OptionAPIURL(slack.APIURL) }

func strictFileEndpoint(u *url.URL) bool { return u.Scheme == "https" && u.Host == "files.slack.com" }
