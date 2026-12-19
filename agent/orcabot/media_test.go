//go:build darwin

package orcabot

import (
	"bytes"
	"image"
	"image/png"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

func TestOrcaMediaOwnsExactAttachmentBytes(t *testing.T) {
	var picture bytes.Buffer
	if err := png.Encode(&picture, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	payload := []byte("private UTF-8 challenge")
	media, err := collectMedia([]core.ImageAttachment{{Data: picture.Bytes(), FileName: "foreign.png"}},
		[]core.FileAttachment{{Data: payload, FileName: "../../private.txt"}})
	if err != nil || len(media) != 2 {
		t.Fatalf("invalid collected media: %v", err)
	}
	payload[0] = 'X'
	if media[0].Name != "attachment-1.png" || !media[0].Image || !bytes.Equal(media[0].Data, picture.Bytes()) ||
		media[1].Name != "attachment-2.txt" || media[1].Image || string(media[1].Data) != "private UTF-8 challenge" {
		t.Fatal("attachment bytes, ownership or generated name changed")
	}
	if _, err := collectMedia([]core.ImageAttachment{{Data: []byte("not an image")}}, nil); err == nil {
		t.Fatal("invalid image entered an upload")
	}
	if _, err := collectMedia(nil, []core.FileAttachment{{FileName: "fake.txt", Data: []byte{0, 0xff}}}); err == nil {
		t.Fatal("binary document entered the UTF-8 upload path")
	}
}

func TestOrcaMediaValidatesFinalImages(t *testing.T) {
	picture := func(width int) []byte {
		t.Helper()
		var encoded bytes.Buffer
		if err := png.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, width, 1))); err != nil {
			t.Fatal(err)
		}
		return encoded.Bytes()
	}
	valid := outputImage{MimeType: "image/png", Data: picture(1)}
	if !validOutputImages([]outputImage{valid}) {
		t.Fatal("valid PNG refused")
	}
	for _, invalid := range [][]outputImage{
		{{MimeType: "image/png", Data: picture(2049)}},
		{{MimeType: "image/png", Data: valid.Data[:len(valid.Data)-20]}},
		{{MimeType: "image/jpeg", Data: valid.Data}},
		{{MimeType: "image/png", Data: append(bytes.Clone(valid.Data), make([]byte, 256<<10)...)}},
		{valid, valid, valid},
	} {
		if validOutputImages(invalid) {
			t.Fatal("unsupported final image accepted")
		}
	}
}
