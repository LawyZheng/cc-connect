package slack

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
	slackapi "github.com/slack-go/slack"
)

const strictFileLimit = 2 << 20

var strictFileClient = &http.Client{
	Transport:     &http.Transport{IdleConnTimeout: 30 * time.Second},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func sharedWithMessage(f *slackapi.File, origin core.BoundOrigin) bool {
	for _, group := range []map[string][]slackapi.ShareFileInfo{f.Shares.Public, f.Shares.Private} {
		for _, share := range group[origin.Channel] {
			if share.Ts == origin.Timestamp {
				return true
			}
		}
	}
	return false
}

func (p *Platform) loadStrictFiles(msg *core.Message, ids []string) error {
	return p.loadStrictFilesContext(context.Background(), msg, ids)
}

func (p *Platform) loadStrictFilesContext(parent context.Context, msg *core.Message, ids []string) error {
	rc := msg.ReplyCtx.(replyContext)
	ctx, cancel := context.WithTimeout(parent, 12*time.Second)
	defer cancel()
	total := 0
	var images []core.ImageAttachment
	var files []core.FileAttachment
	for _, id := range ids {
		f, _, _, err := p.client.GetFileInfoContext(ctx, id, 0, 0)
		if err != nil || f == nil || f.ID != id || f.IsExternal || f.Mode != "hosted" || f.User != rc.origin.User ||
			f.Size <= 0 || f.Size > strictFileLimit-total || !sharedWithMessage(f, rc.origin) {
			return errors.New("slack: file not verified for this message")
		}
		contentType, _, _ := mime.ParseMediaType(f.Mimetype)
		isImage := contentType == "image/png" || contentType == "image/jpeg"
		ext := strings.ToLower(filepath.Ext(f.Name))
		if !isImage && (ext != ".txt" && ext != ".md" && ext != ".csv") {
			return errors.New("slack: unsupported attachment type")
		}
		raw := f.URLPrivateDownload
		if raw == "" {
			raw = f.URLPrivate
		}
		target, err := url.Parse(raw)
		if err != nil || target.User != nil || target.Fragment != "" || target.Opaque != "" ||
			!strings.HasPrefix(target.EscapedPath(), "/files-pri/") || !strictFileEndpoint(target) {
			return errors.New("slack: unapproved attachment endpoint")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
		if err != nil {
			return errors.New("slack: invalid attachment request")
		}
		req.Header.Set("Authorization", "Bearer "+p.botToken)
		resp, err := strictFileClient.Do(req)
		if err != nil {
			return errors.New("slack: attachment request failed")
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(f.Size)+1))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || readErr != nil || len(data) != f.Size {
			return errors.New("slack: attachment download was incomplete")
		}
		total += len(data)
		if isImage {
			images = append(images, core.ImageAttachment{MimeType: contentType, FileName: f.Name, Data: data})
		} else {
			files = append(files, core.FileAttachment{MimeType: contentType, FileName: f.Name, Data: data})
		}
	}
	msg.Images, msg.Files = images, files
	return nil
}
