package slack

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	slackapi "github.com/slack-go/slack"
)

type outgoingRequest struct {
	Method string          `json:"method"`
	Fields url.Values      `json:"fields"`
	Blocks json.RawMessage `json:"blocks,omitempty"`
}

func captureOutgoing(t *testing.T, respond func(outgoingRequest) string) (*slackapi.Client, <-chan outgoingRequest) {
	t.Helper()
	requests := make(chan outgoingRequest, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		fields := r.PostForm
		q := outgoingRequest{Method: r.URL.Path, Fields: fields, Blocks: json.RawMessage(fields.Get("blocks"))}
		fields.Del("blocks")
		fields.Del("token")
		requests <- q
		if respond != nil {
			switch body := respond(q); body {
			case "rate-limit":
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			case "gateway-error":
				w.WriteHeader(http.StatusBadGateway)
				return
			case "":
			default:
				fmt.Fprint(w, body)
				return
			}
		}
		blocks := string(q.Blocks)
		if blocks == "" {
			blocks = "[]"
		}
		fmt.Fprintf(w, `{"ok":true,"channel":%q,"ts":"1700000001.000001","message":{"blocks":%s}}`, fields.Get("channel"), blocks)
	}))
	t.Cleanup(server.Close)
	return slackapi.New("test-token", slackapi.OptionAPIURL(server.URL+"/")), requests
}

func nextOutgoing(t *testing.T, requests <-chan outgoingRequest) outgoingRequest {
	t.Helper()
	select {
	case request := <-requests:
		return request
	default:
		t.Fatal("missing Slack request")
		return outgoingRequest{}
	}
}

func strictOutgoingContext(t *testing.T, p *Platform) replyContext {
	t.Helper()
	p.mentions = ownerAnyChannelPolicy(t)
	p.mentionBot = "UBOT"
	p.allowFrom = "UOWNER"
	now := time.Now().Unix()
	event, _ := strictTestEvent(t, "EvRender", fmt.Sprintf(`"type":"app_mention","channel":"CNEW","user":"UOWNER","text":"<@UBOT> render","ts":"%d.000002","thread_ts":"%d.000001"`, now, now))
	msg, ok := p.strictMessage(event)
	if !ok {
		t.Fatal("failed to admit strict mention fixture")
	}
	return msg.ReplyCtx.(replyContext)
}

const structuredReply = "Report **ready** for ACCT_PROD. <@UOTHER> <!channel> [report](https://example.test/report)\n\n" +
	"- **First** [details](https://example.test/details)\n- Second\n\n" +
	"| Customer | Runs |\n| --- | --- |\n| ACCT_PROD | 550 |\n\n" +
	"`a|b`\n\n```text\nx|y **literal**\n```"

func TestStrictMentionReplyRendersOutgoingMarkdown(t *testing.T) {
	client, requests := captureOutgoing(t, nil)
	p := &Platform{client: client}
	rc := strictOutgoingContext(t, p)
	if err := p.Reply(context.Background(), rc, structuredReply); err != nil {
		t.Fatal(err)
	}
	q := nextOutgoing(t, requests)
	f := q.Fields
	if q.Method != "/chat.postMessage" || f.Get("channel") != rc.channel || f.Get("thread_ts") != rc.timestamp ||
		f.Get("unfurl_links") != "false" || f.Get("unfurl_media") != "false" || f.Get("parse") != "none" ||
		f.Get("link_names") == "1" || f.Get("mrkdwn") == "false" {
		t.Fatalf("unexpected Slack form: %v", f)
	}
	for _, want := range []string{"*ready*", "ACCT_PROD", "&lt;@UOTHER&gt;", "&lt;!channel&gt;", "<https://example.test/report|report>", "Customer: ACCT_PROD, Runs: 550", "`a|b`", "x|y **literal**"} {
		if !strings.Contains(f.Get("text"), want) {
			t.Errorf("missing %q in fallback %q", want, f.Get("text"))
		}
	}
	for _, want := range []string{`"type":"table"`, `"type":"rich_text_list"`, `"type":"link"`, `"text":"550"`} {
		if !strings.Contains(string(q.Blocks), want) {
			t.Errorf("missing %s in %s", want, q.Blocks)
		}
	}
	if strings.Contains(f.Get("text"), "| ---") {
		t.Fatal("table delimiters leaked to fallback")
	}
	if err := validateStrictBlocks(q.Blocks); err != nil {
		t.Fatalf("strict reply contains an unsafe structured block: %v", err)
	}
	saveOutgoingExample(t, "strict", q)
}

func saveOutgoingExample(t *testing.T, name string, q outgoingRequest) {
	t.Helper()
	if dir := os.Getenv("CC_SLACK_RENDER_EVIDENCE"); dir != "" {
		b, err := json.MarshalIndent(q, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name+".json"), append(b, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSlackOutgoingTableFallback(t *testing.T) {
	table := "| Customer | Runs |\n| --- | --- |\n| ACCT_PROD | 550 |"
	for _, tc := range []struct {
		name, response string
		overflow       bool
	}{
		{name: "explicit rejection", response: `{"ok":false,"error":"invalid_blocks"}`},
		{name: "oversized table", overflow: true},
		{name: "ambiguous HTTP failure", response: "gateway-error"},
		{name: "rate limit", response: "rate-limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, requests := captureOutgoing(t, func(q outgoingRequest) string {
				if len(q.Blocks) != 0 {
					return tc.response
				}
				return ""
			})
			p := &Platform{client: client}
			rc := strictOutgoingContext(t, p)
			content := table
			if tc.overflow {
				content += strings.Repeat("\n| EXAMPLE | 1 |", 100)
			}
			err := p.Send(context.Background(), rc, content)
			wantError := tc.response == "gateway-error" || tc.response == "rate-limit"
			if (err != nil) != wantError {
				t.Fatalf("Send error = %v, want error %v", err, wantError)
			}
			first := nextOutgoing(t, requests)
			q := first
			if tc.response == `{"ok":false,"error":"invalid_blocks"}` {
				q = nextOutgoing(t, requests)
				if !strings.Contains(string(first.Blocks), `"type":"table"`) {
					t.Fatalf("missing original table: %s", first.Blocks)
				}
				saveOutgoingExample(t, "table-rejection-fallback", q)
			}
			if !wantError && len(q.Blocks) != 0 {
				t.Fatalf("expected text-only fallback, got %s", q.Blocks)
			}
			if strings.Contains(q.Fields.Get("text"), "|") || !strings.Contains(q.Fields.Get("text"), "Customer: ACCT_PROD, Runs: 550") ||
				q.Fields.Get("thread_ts") != rc.timestamp || q.Fields.Get("channel") != rc.channel ||
				q.Fields.Get("unfurl_links") != "false" || q.Fields.Get("unfurl_media") != "false" ||
				q.Fields.Get("parse") != "none" || q.Fields.Get("mrkdwn") == "false" {
				t.Fatalf("invalid fallback: %v", q.Fields)
			}
			if len(requests) != 0 {
				t.Fatal("unexpected extra send")
			}
		})
	}
}

func TestSlackOutgoingOrdinaryAndStrictBoundaries(t *testing.T) {
	client, requests := captureOutgoing(t, nil)
	ctx := context.Background()
	rc := replyContext{channel: "DTEST", timestamp: "1700000000.000001"}
	p := &Platform{client: client}
	for _, send := range []func(context.Context, any, string) error{p.Reply, p.Send} {
		if err := send(ctx, rc, "**See** <@UTRUSTED> for ACCT_PROD"); err != nil {
			t.Fatal(err)
		}
		q := nextOutgoing(t, requests)
		if q.Fields.Get("text") != "*See* <@UTRUSTED> for ACCT_PROD" || q.Fields.Get("thread_ts") != rc.timestamp ||
			q.Fields.Get("channel") != rc.channel || q.Fields.Get("mrkdwn") == "false" || q.Fields.Get("link_names") != "" {
			t.Fatalf("ordinary fields: %v", q.Fields)
		}
	}
	strict := strictOutgoingContext(t, p)
	if _, err := p.SendPreviewStart(ctx, strict, "no preview"); err == nil {
		t.Fatal("strict mode allowed a preview")
	}
	if _, err := p.CreateStreamingCard(ctx, strict); err == nil {
		t.Fatal("strict mode allowed a streaming card")
	}
	bad := strict
	bad.channel = "COTHER"
	if err := p.Reply(ctx, bad, "no unauthorized reply"); err == nil || len(requests) != 0 {
		t.Fatal("strict mode sent to an unverified destination")
	}
	if err := p.Reply(ctx, strict, "**Safe** [bad](!channel) <@UOTHER> <!subteam^SOME> <#COTHER> @here <https://example.test|<@UOTHER>>\n\n- <@UOTHER> [payload](https://example.test/%3E)"); err != nil {
		t.Fatal(err)
	}
	q := nextOutgoing(t, requests)
	if hasSlackControls(q.Fields.Get("text")) {
		t.Fatalf("active control in strict fallback: %s", q.Fields.Get("text"))
	}
	if err := validateStrictBlocks(q.Blocks); err != nil {
		t.Fatal(err)
	}
	if q.Fields.Get("parse") != "none" || q.Fields.Get("link_names") != "" ||
		strings.Contains(string(q.Blocks), `"type":"user"`) || q.Fields.Get("username") != "" {
		t.Fatalf("unsafe mention or sender options: %+v", q)
	}
}

func TestSlackOutgoingPreviewAndCardFinalization(t *testing.T) {
	client, requests := captureOutgoing(t, nil)
	ctx := context.Background()
	p := &Platform{client: client}
	rc := replyContext{channel: "CNEW", timestamp: "1700000000.000001"}
	handle, err := p.SendPreviewStart(ctx, rc, "**Preview**")
	if err != nil {
		t.Fatal(err)
	}
	q := nextOutgoing(t, requests)
	if q.Method != "/chat.postMessage" || q.Fields.Get("thread_ts") != rc.timestamp || q.Fields.Get("text") != "*Preview*" ||
		q.Fields.Get("mrkdwn") == "false" {
		t.Fatalf("unexpected preview post: %+v", q)
	}
	if err := p.UpdateMessage(ctx, handle, structuredReply); err != nil {
		t.Fatal(err)
	}
	q = nextOutgoing(t, requests)
	if q.Method != "/chat.update" || q.Fields.Get("ts") != "1700000001.000001" || q.Fields.Get("channel") != rc.channel ||
		strings.Contains(q.Fields.Get("text"), "| ---") || len(q.Blocks) != 0 {
		t.Fatalf("unexpected preview update: %+v", q)
	}

	card, err := p.CreateStreamingCard(ctx, rc)
	if err != nil {
		t.Fatal(err)
	}
	if err := card.Update(ctx, structuredReply); err != nil {
		t.Fatal(err)
	}
	q = nextOutgoing(t, requests)
	if q.Method != "/chat.postMessage" || q.Fields.Get("thread_ts") != rc.timestamp || len(q.Blocks) != 0 {
		t.Fatalf("unexpected card preview: %+v", q)
	}
	if err := card.Finalize(ctx, structuredReply); err != nil {
		t.Fatal(err)
	}
	q = nextOutgoing(t, requests)
	if q.Method != "/chat.update" || q.Fields.Get("ts") != "1700000001.000001" ||
		q.Fields.Get("channel") != rc.channel || !strings.Contains(string(q.Blocks), `"type":"table"`) {
		t.Fatalf("expected native table on final edit: %+v", q)
	}
	saveOutgoingExample(t, "card-final-edit", q)
	if err := card.Finalize(ctx, structuredReply); err != nil || len(requests) != 0 {
		t.Fatal("duplicate finalization sent another request", err)
	}
}

func TestSlackOutgoingMixedDialect(t *testing.T) {
	const prose = "*Slack bold* **Markdown bold** _italic_ <https://example.test/slack|Slack link> [Markdown link](https://example.test/md)"
	content := prose + "\n\n- *List bold* <https://example.test/list|List link>" +
		"\n\n<https://example.test/control|<@UINSIDE><!channel>>"
	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("strict=%v", strict), func(t *testing.T) {
			client, requests := captureOutgoing(t, nil)
			p := &Platform{client: client}
			rc := replyContext{channel: "CNEW", timestamp: "1700000000.000001"}
			if strict {
				rc = strictOutgoingContext(t, p)
			}
			ctx := context.Background()
			if err := p.Reply(ctx, rc, content); err != nil {
				t.Fatal(err)
			}
			q := nextOutgoing(t, requests)
			for _, want := range []string{"*Slack bold* *Markdown bold* _italic_", "<https://example.test/slack|Slack link>",
				"<https://example.test/md|Markdown link>", "*List bold* <https://example.test/list|List link>"} {
				if !strings.Contains(q.Fields.Get("text"), want) {
					t.Errorf("missing %q in %s", want, q.Fields.Get("text"))
				}
			}
			if hasSlackControls(q.Fields.Get("text")) {
				t.Errorf("native link label leaked a control in %q", q.Fields.Get("text"))
			}
			if !strings.Contains(string(q.Blocks), `"text":"List bold","style":{"bold":true}`) ||
				!strings.Contains(string(q.Blocks), `"url":"https://example.test/list","text":"List link"`) {
				t.Errorf("list lost its native bold or link: %s", q.Blocks)
			}
			if !strict {
				handle, err := p.SendPreviewStart(ctx, rc, content)
				if err != nil {
					t.Fatal(err)
				}
				preview := nextOutgoing(t, requests)
				if err := p.UpdateMessage(ctx, handle, content); err != nil {
					t.Fatal(err)
				}
				edit := nextOutgoing(t, requests)
				if preview.Fields.Get("text") != q.Fields.Get("text") || edit.Fields.Get("text") != q.Fields.Get("text") {
					t.Error("preview, edit and final reply rendered different fallback text")
				}
			} else {
				saveOutgoingExample(t, "mixed-dialect", q)
			}
		})
	}
}

func TestSlackOutgoingTableFallbackPreservesLinksAndCode(t *testing.T) {
	client, requests := captureOutgoing(t, func(q outgoingRequest) string {
		if len(q.Blocks) != 0 {
			return `{"ok":false,"error":"invalid_blocks"}`
		}
		return ""
	})
	p := &Platform{client: client}
	content := "| Example | Report |\n| --- | --- |\n| **`a\\|b`** | [report](https://example.test/report) |"
	rc := replyContext{channel: "CNEW", timestamp: "1700000000.000001"}
	ctx := context.Background()
	if _, err := p.SendPreviewStart(ctx, rc, content); err != nil {
		t.Fatal(err)
	}
	preview := nextOutgoing(t, requests)
	rc = strictOutgoingContext(t, p)
	if err := p.Reply(ctx, rc, content); err != nil {
		t.Fatal(err)
	}
	first := nextOutgoing(t, requests)
	fallback := nextOutgoing(t, requests)
	for _, item := range []outgoingRequest{preview, first, fallback} {
		body := item.Fields.Get("text")
		if !strings.Contains(body, "Example: `a|b`, Report: report (https://example.test/report)") ||
			strings.Count(body, "|") != 1 {
			t.Errorf("wire fallback lost data: %q", body)
		}
	}
	saveOutgoingExample(t, "table-links-code-fallback", fallback)
}

func TestSlackOutgoingInitiallyOversizedCardFinalizesOnce(t *testing.T) {
	client, requests := captureOutgoing(t, nil)
	ctx := context.Background()
	p := &Platform{client: client}
	card, err := p.CreateStreamingCard(ctx, replyContext{channel: "CNEW", timestamp: "1700000000.000001"})
	if err != nil {
		t.Fatal(err)
	}
	content := strings.Repeat(strings.Repeat("oversized ", 195)+"\n\n", 2) + "- Native list"
	if err := card.Update(ctx, content); err != nil {
		t.Fatal(err)
	}
	first := nextOutgoing(t, requests)
	if err := card.Finalize(ctx, content); err != nil {
		t.Fatal(err)
	}
	if first.Method != "/chat.postMessage" || len(first.Fields.Get("text")) <= slackUpdateMaxText || len(requests) != 0 {
		t.Fatalf("expected only the full first post, got length %d with %d extra requests", len(first.Fields.Get("text")), len(requests))
	}
}

func TestSlackOutgoingEmptyLabelsAndHTML(t *testing.T) {
	client, requests := captureOutgoing(t, nil)
	p := &Platform{client: client}
	rc := strictOutgoingContext(t, p)
	content := "[](https://example.test/empty)\n\n<!--\nkeep this\n-->\n\n" +
		"- [](!channel) and [](https://example.test/list)\n\n" +
		"| Label | Empty |\n| --- | --- |\n| **![](https://example.test/image)** | |"
	if err := p.Reply(context.Background(), rc, content); err != nil {
		t.Fatal(err)
	}
	q := nextOutgoing(t, requests)
	body := q.Fields.Get("text")
	if !strings.Contains(body, "<https://example.test/empty>") || !strings.Contains(body, "keep this\n--&gt;") ||
		strings.Contains(body, "|>") {
		t.Errorf("missing address or HTML closure, or malformed link: %q", body)
	}
	if err := validateStrictBlocks(q.Blocks); err != nil {
		t.Error(err)
	}
	if !strings.Contains(string(q.Blocks), `"type":"raw_text","text":""`) ||
		!strings.Contains(string(q.Blocks), `"type":"link","url":"https://example.test/list"`) {
		t.Errorf("missing empty raw cell or unlabeled native link: %s", q.Blocks)
	}
	saveOutgoingExample(t, "empty-labels", q)
}

func validateStrictBlocks(raw json.RawMessage) error {
	type block struct {
		Type     string          `json:"type"`
		Text     json.RawMessage `json:"text"`
		URL      string          `json:"url"`
		Elements []block         `json:"elements"`
		Rows     [][]block       `json:"rows"`
	}
	var blocks []block
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return err
	}
	var check func(block, ...string) error
	check = func(b block, allowed ...string) error {
		if !slices.Contains(allowed, b.Type) {
			return fmt.Errorf("unexpected Slack Block Kit type %q, want one of %v", b.Type, allowed)
		}
		switch b.Type {
		case "section":
			var text block
			if err := json.Unmarshal(b.Text, &text); err != nil {
				return err
			}
			return check(text, "mrkdwn")
		case "mrkdwn", "text", "raw_text":
			var value string
			if err := json.Unmarshal(b.Text, &value); err != nil {
				return err
			}
			if b.Type == "mrkdwn" && hasSlackControls(value) {
				return fmt.Errorf("active Slack control in mrkdwn %q", value)
			}
			if b.Type == "text" && value == "" {
				return fmt.Errorf("empty rich text element")
			}
		case "link":
			if !safeSlackLink(b.URL) {
				return fmt.Errorf("unsafe rich text URL %q", b.URL)
			}
		case "rich_text", "rich_text_list", "rich_text_section":
			childTypes := []string{"rich_text_section", "rich_text_list"}
			if b.Type == "rich_text_list" {
				childTypes = []string{"rich_text_section"}
			} else if b.Type == "rich_text_section" {
				childTypes = []string{"text", "link"}
			}
			if len(b.Elements) == 0 {
				return fmt.Errorf("empty block %q", b.Type)
			}
			for _, item := range b.Elements {
				if err := check(item, childTypes...); err != nil {
					return err
				}
			}
		case "table":
			for _, row := range b.Rows {
				for _, cell := range row {
					if err := check(cell, "raw_text", "rich_text"); err != nil {
						return err
					}
				}
			}
		default:
			return fmt.Errorf("unexpected Slack Block Kit type %q", b.Type)
		}
		return nil
	}
	for _, b := range blocks {
		if err := check(b, "section", "rich_text", "table"); err != nil {
			return err
		}
	}
	return nil
}

func TestSlackOutgoingStrictBlockAssertionDetectsWireEscapedControl(t *testing.T) {
	for _, mutation := range []json.RawMessage{
		json.RawMessage(`[{"type":"section","text":{"type":"mrkdwn","text":"\u003c!channel\u003e"}}]`),
		json.RawMessage(`[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"user","user_id":"UOTHER"}]}]}]`),
		json.RawMessage(`[{"type":"table","rows":[[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"link","url":"javascript:unsafe"}]}]}]]}]`),
	} {
		if err := validateStrictBlocks(mutation); err == nil {
			t.Errorf("decoded block validator accepted %s", mutation)
		}
	}
}
