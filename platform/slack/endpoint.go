//go:build !slack_smoke

package slack

import "github.com/slack-go/slack"

func apiEndpointOption() func(*slack.Client) { return slack.OptionAPIURL(slack.APIURL) }
