//go:build darwin

package orcabot

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"net/http"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/core"
)

const maxMediaBytes = 2 << 20

type outputImage struct {
	MimeType string `json:"mimeType"`
	Data     []byte `json:"data"`
}

func validOutputImages(images []outputImage) bool {
	if len(images) > 2 {
		return false
	}
	for _, img := range images {
		if len(img.Data) > 256<<10 || (img.MimeType != "image/png" && img.MimeType != "image/jpeg") ||
			http.DetectContentType(img.Data) != img.MimeType {
			return false
		}
		info, _, err := image.DecodeConfig(bytes.NewReader(img.Data))
		if err != nil || info.Width <= 0 || info.Height <= 0 || info.Width > 2048 || info.Height > 2048 {
			return false
		}
		if _, _, err := image.Decode(bytes.NewReader(img.Data)); err != nil {
			return false
		}
	}
	return true
}

func eventImages(images []outputImage) []core.ImageAttachment {
	var attachments []core.ImageAttachment
	for i, img := range images {
		ext := ".png"
		if img.MimeType == "image/jpeg" {
			ext = ".jpg"
		}
		attachments = append(attachments, core.ImageAttachment{
			MimeType: img.MimeType, Data: img.Data, FileName: fmt.Sprintf("orca-image-%d%s", i+1, ext),
		})
	}
	return attachments
}

type mediaFile struct {
	Name   string `json:"name"`
	Image  bool   `json:"image"`
	Data   []byte `json:"data"`
	Digest string `json:"digest"`
}

func collectMedia(images []core.ImageAttachment, files []core.FileAttachment) ([]mediaFile, error) {
	if len(images)+len(files) > 4 {
		return nil, errors.New("orcabot: too many attachments")
	}
	var result []mediaFile
	total := 0
	add := func(isImage bool, data []byte, ext string) error {
		total += len(data)
		if len(data) == 0 || total > maxMediaBytes {
			return errors.New("orcabot: attachment size exceeds the supported limit")
		}
		result = append(result, mediaFile{Name: fmt.Sprintf("attachment-%d%s", len(result)+1, ext),
			Image: isImage, Data: bytes.Clone(data), Digest: fmt.Sprintf("%x", sha256.Sum256(data))})
		return nil
	}
	for _, item := range images {
		if len(item.Data) > maxMediaBytes {
			return nil, errors.New("orcabot: attachment size exceeds the supported limit")
		}
		format := http.DetectContentType(item.Data)
		ext := ""
		switch format {
		case "image/png":
			ext = ".png"
		case "image/jpeg":
			ext = ".jpg"
		}
		info, _, err := image.DecodeConfig(bytes.NewReader(item.Data))
		if err != nil || ext == "" || info.Width <= 0 || info.Height <= 0 || info.Width > 4096 || info.Height > 4096 {
			return nil, errors.New("orcabot: expected a supported PNG or JPEG image")
		}
		if err := add(true, item.Data, ext); err != nil {
			return nil, err
		}
	}
	for _, item := range files {
		ext := strings.ToLower(filepath.Ext(item.FileName))
		if (ext != ".txt" && ext != ".md" && ext != ".csv") || !utf8.Valid(item.Data) ||
			bytes.IndexByte(item.Data, 0) >= 0 {
			return nil, errors.New("orcabot: expected a UTF-8 TXT, Markdown or CSV file")
		}
		if err := add(false, item.Data, ext); err != nil {
			return nil, err
		}
	}
	return result, nil
}
