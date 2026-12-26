package slack

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

//go:embed thread_follow_hermes.py
var followHermesScript string

type followHermesConfig struct {
	python, workspace, profile, provider, baseURL string
}

func parseFollowHermes(opts map[string]any) (*followHermesConfig, error) {
	value := func(key string) string {
		s, _ := opts["thread_follow_hermes_"+key].(string)
		return s
	}
	provider := value("provider")
	if provider == "" {
		return nil, nil
	}
	c := &followHermesConfig{value("python"), value("workspace"), value("profile"), provider, value("base_url")}
	base, err := url.Parse(c.baseURL)
	if err != nil || base.User != nil || base.RawQuery != "" || base.Fragment != "" || base.Hostname() == "" ||
		(base.Scheme != "https" && base.Scheme != "http") || !net.ParseIP(base.Hostname()).IsLoopback() ||
		!filepath.IsAbs(c.python) || !filepath.IsAbs(c.workspace) || !filepath.IsAbs(c.profile) ||
		!strings.HasPrefix(provider, "custom:") || len(provider) == len("custom:") {
		return nil, errors.New("slack: invalid Hermes follow provider binding")
	}
	return c, nil
}

type followHelperOutput struct{ bytes.Buffer }

func (b *followHelperOutput) Write(p []byte) (int, error) {
	if len(p)+b.Len() > 64*1024 {
		return 0, errors.New("follow helper output limit")
	}
	return b.Buffer.Write(p)
}

func followHermesContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, 40*time.Second)
}

func (c *followHermesConfig) complete(ctx context.Context, model string, body, result any) error {
	frame, err := json.Marshal(body)
	if err != nil {
		return err
	}
	ctx, cancel := followHermesContext(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.python, "-I", "-B", "-c", followHermesScript,
		c.workspace, c.profile, c.provider, model, c.baseURL)
	cmd.Env = []string{"HOME=" + c.profile}
	cmd.WaitDelay = time.Second
	cmd.Stdin = bytes.NewReader(frame)
	out := &followHelperOutput{}
	cmd.Stdout = out
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("slack: pinned Hermes completion unavailable")
	}
	if err := json.Unmarshal(out.Bytes(), result); err != nil {
		return errors.New("slack: invalid pinned Hermes completion")
	}
	return nil
}
