//go:build darwin

package orcabot

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const electron = "/Applications/Orca.app/Contents/MacOS/Orca"

//go:embed runtime.cjs
var helper string

type operation struct {
	Action       string          `json:"action"`
	ID           string          `json:"id,omitempty"`
	Text         string          `json:"text,omitempty"`
	Handle       string          `json:"handle,omitempty"`
	Replay       bool            `json:"replay,omitempty"`
	Admission    json.RawMessage `json:"admission,omitempty"`
	Media        []mediaFile     `json:"media,omitempty"`
	Structured   bool            `json:"structured,omitempty"`
	InlineImages bool            `json:"inlineImages,omitempty"`
}

type turnProof struct {
	Fence, AcceptedSequence                        int64
	ProviderItemID, HandoverOperation, Turn, Final string
}

type helperResult struct {
	Status    string          `json:"status"`
	Text      string          `json:"text,omitempty"`
	Admission json.RawMessage `json:"admission,omitempty"`
	Proof     turnProof       `json:"proof,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	Images    []outputImage   `json:"images,omitempty"`
}

type boundedOutput struct {
	bytes.Buffer
	limit int
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	if len(p)+b.Len() > b.limit {
		return 0, errors.New("helper output limit")
	}
	return b.Buffer.Write(p)
}

func (a *Agent) runHelper(parent context.Context, op operation) (helperResult, error) {
	if a.Profile != "" {
		current, err := profileIdentity(a.profile)
		if err != nil || current != a.Profile {
			return helperResult{}, errors.New("orcabot: local profile identity changed")
		}
	}
	ctx, cancel := context.WithTimeout(parent, 25*time.Second)
	defer cancel()
	frame, err := json.Marshal(struct {
		operation
		Profile, Bot, Chat string
	}{op, a.profile, a.Bot, a.Chat})
	if err != nil {
		return helperResult{}, errors.New("orcabot: invalid helper request")
	}
	cmd := exec.CommandContext(ctx, electron, "-e", helper)
	cmd.Env = []string{"ELECTRON_RUN_AS_NODE=1", "HOME=" + os.Getenv("HOME"), "PATH=/usr/bin:/bin"}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		} else {
			return err
		}
	}
	cmd.WaitDelay = time.Second
	cmd.Stdin = bytes.NewReader(frame)
	out := boundedOutput{limit: 32768}
	if op.Action == "final" && op.InlineImages {
		out.limit = 704 << 10
	}
	cmd.Stdout = &out
	var result helperResult
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return helperResult{}, ctx.Err()
		}
		return helperResult{}, errors.New("orcabot: authenticated helper unavailable")
	}
	if json.Unmarshal(out.Bytes(), &result) != nil || !validResult(op.Action, result) {
		return helperResult{}, errors.New("orcabot: incompatible helper result")
	}
	if len(result.Images) != 0 {
		if !op.InlineImages || op.Action != "final" || result.Status != "proved" {
			return helperResult{}, errors.New("orcabot: unexpected image output")
		}
		if !validOutputImages(result.Images) {
			return helperResult{Status: "held", Reason: "invalid_evidence"}, nil
		}
	}
	return result, nil
}

func validResult(action string, r helperResult) bool {
	switch action {
	case "probe":
		return r.Status == "ready"
	case "cancel":
		return r.Status == "cancelled" || r.Status == "not_cancelled"
	case "send":
		return (r.Status == "accepted" && len(r.Admission) > 0) ||
			(r.Status == "held" && r.Reason == "send_refused")
	case "media_prepare":
		return r.Status == "prepared" && len(r.Admission) > 0
	case "media_send":
		return r.Status == "attempted"
	case "final":
		switch r.Status {
		case "pending":
			return true
		case "proved":
			return (r.Text != "" || len(r.Images) != 0) && r.Proof.ProviderItemID != "" && r.Proof.HandoverOperation != "" &&
				r.Proof.Turn != "" && r.Proof.Final != "" && r.Proof.Fence >= 0 && r.Proof.AcceptedSequence >= 0
		case "held":
			switch r.Reason {
			case "turn_unproven", "history_reset", "history_budget", "invalid_evidence", "output_limit":
				return true
			}
		}
	}
	return false
}
