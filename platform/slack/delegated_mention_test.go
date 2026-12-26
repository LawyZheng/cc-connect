package slack

import (
	"encoding/json"
	"testing"
)

func TestDelegatedComposerBlocks(t *testing.T) {
	for _, tc := range []struct {
		name, blocks string
		allow        bool
	}{
		{"absent", "", true},
		{"empty", "[]", true},
		{"passive composer", `[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"user","user_id":"UBOT"},{"type":"text","text":" hello","style":{"bold":true}}]},{"type":"rich_text_list","style":"bullet","elements":[{"type":"rich_text_section","elements":[{"type":"link","url":"https://example.test"}]}]}]}]`, true},
		{"mixed interactive", `[{"type":"rich_text","elements":[]},{"type":"actions","elements":[{"type":"button"}]}]`, false},
		{"nested interactive", `[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"button"}]}]}]`, false},
		{"malformed list", `[{"type":"rich_text","elements":[{"type":"rich_text_list","elements":[null]}]}]`, false},
		{"malformed nested elements", `[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":{"type":"text"}}]}]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := delegatedComposerBlocks(json.RawMessage(tc.blocks)); got != tc.allow {
				t.Fatalf("accepted=%t, want %t", got, tc.allow)
			}
		})
	}
}
