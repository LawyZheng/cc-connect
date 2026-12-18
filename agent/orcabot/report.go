//go:build darwin

package orcabot

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"time"
)

var reportIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

const reportLifetime = 24 * time.Hour
const reportAllowance = 4

func (a *Agent) SubmitReport(handle, reportID, text string) error {
	rejected := errors.New("orcabot: report unavailable")
	if !a.reports || len(handle) != 72 || !reportIDPattern.MatchString(reportID) ||
		strings.TrimSpace(text) == "" || len(text) > maxText || strings.Contains(text, handle) {
		return rejected
	}
	digest := sha256.Sum256([]byte(text))
	textHash := hex.EncodeToString(digest[:])
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lock == nil || a.faulted {
		return rejected
	}
	for key, r := range a.rows {
		if subtle.ConstantTimeCompare([]byte(r.Handle), []byte(handle)) != 1 {
			continue
		}
		if r.Binding != a.binding || !a.allows(r.Origin) || time.Since(r.Created) > reportLifetime ||
			(r.Stage != "sending" && r.Stage != "waiting" && r.Stage != "ready" && r.Stage != "delivered") {
			return rejected
		}
		if existing, duplicate := r.Reports[reportID]; duplicate {
			if existing.TextHash == textHash {
				return nil
			}
			return rejected
		}
		if len(r.Reports) >= reportAllowance {
			return rejected
		}
		if r.Reports == nil {
			r.Reports = make(map[string]report)
		}
		r.Reports[reportID] = report{Text: text, Stage: "ready", TextHash: textHash}
		a.rows[key] = r
		if err := a.saveLocked(); err != nil {
			return rejected
		}
		a.signal()
		return nil
	}
	return rejected
}

func (a *Agent) advanceReport(key string, parent record) {
	a.mu.Lock()
	var id string
	var r report
	for candidate, item := range a.rows[key].Reports {
		if item.Stage == "ready" || item.Stage == "posting" {
			id, r = candidate, item
			break
		}
	}
	a.mu.Unlock()
	if id == "" {
		return
	}
	set := func(stage, receipt, text string) bool {
		return a.update(key, func(parent *record) {
			item := parent.Reports[id]
			item.Stage, item.Receipt, item.Text = stage, receipt, text
			parent.Reports[id] = item
		})
	}
	if r.Stage == "posting" {
		set("post-uncertain", "", "")
		return
	}
	if !a.reports || parent.Stage != "delivered" || time.Since(parent.Created) > reportLifetime {
		set("held", "", "")
		return
	}
	result, err := a.call(a.ctx, operation{Action: "final", ID: parent.ID, Admission: parent.Admission})
	if err != nil || result.Status == "pending" {
		return
	}
	if result.Status != "proved" || result.Proof != parent.Proof {
		set("held", "", "")
		return
	}
	if set("posting", "", r.Text) {
		stage, receipt := a.deliver(parent.Origin, r.Text)
		set(stage, receipt, "")
	}
}
