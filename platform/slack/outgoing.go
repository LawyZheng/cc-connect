package slack

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/core"
	slackapi "github.com/slack-go/slack"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	gfm "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/parser"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

var slackMarkdown = goldmark.New(
	goldmark.WithExtensions(extension.Table, extension.Strikethrough, extension.Linkify),
	goldmark.WithParserOptions(parser.WithInlineParsers(
		util.Prioritized(nativeSlackLinkParser{}, 250),
		util.Prioritized(slackBoldParser{}, 450),
	)),
)

// Recognize Slack's explicit HTTP(S) links before CommonMark autolinks
// or bare-URL linkification split the destination and label.
type nativeSlackLinkParser struct{}

const nativeSlackLinkAttribute = "slack-native-link"

func (nativeSlackLinkParser) Trigger() []byte { return []byte{'<'} }

func (nativeSlackLinkParser) Parse(parent ast.Node, reader text.Reader, _ parser.Context) ast.Node {
	line, _ := reader.PeekLine()
	value := string(line)
	if len(value) < 8 || (!strings.EqualFold(value[:8], "<http://") && !strings.EqualFold(value[:min(9, len(value))], "<https://")) {
		return nil
	}
	firstClose := strings.IndexByte(value, '>')
	if firstClose < 0 {
		return nil
	}
	separator := strings.IndexByte(value[:firstClose], '|')
	if separator < 0 {
		return nil
	}
	end := firstClose
	// Model output can contain control-shaped text inside the label. Consume
	// nested angles as part of the inert label, including on ordinary paths.
	depth := 0
	for i := separator + 1; i <= end; i++ {
		if value[i] == '<' {
			depth++
		}
		if value[i] == '>' && depth > 0 {
			depth--
			if next := strings.IndexByte(value[i+1:], '>'); next >= 0 {
				end = i + 1 + next
			}
		}
	}
	destination, label := value[1:separator], value[separator+1:end]
	if parent.Kind() == gfm.KindTableCell {
		destination = strings.TrimSuffix(destination, "\\")
	}
	node := ast.NewLink()
	node.Destination = []byte(destination)
	node.SetAttributeString(nativeSlackLinkAttribute, true)
	node.AppendChild(node, ast.NewString([]byte(label)))
	reader.Advance(end + 1)
	return node
}

// Keep Goldmark's delimiter matching and interpret a single Slack asterisk
// like double Markdown asterisks. Single underscores retain italic semantics.
type slackBoldParser struct{}

func (slackBoldParser) Trigger() []byte { return []byte{'*'} }

func (slackBoldParser) Parse(parent ast.Node, reader text.Reader, pc parser.Context) ast.Node {
	node := parser.NewEmphasisParser().Parse(parent, reader, pc)
	if delimiter, ok := node.(*parser.Delimiter); ok && delimiter.OriginalLength == 1 {
		delimiter.Processor = slackBoldDelimiter{}
	}
	return node
}

type slackBoldDelimiter struct{}

func (slackBoldDelimiter) IsDelimiter(b byte) bool { return b == '*' }
func (slackBoldDelimiter) CanOpenCloser(open, close *parser.Delimiter) bool {
	return open.Char == close.Char
}
func (slackBoldDelimiter) OnMatch(_ int) ast.Node { return ast.NewEmphasis(2) }

type outgoingPayload struct {
	text   string
	blocks []slackapi.Block
}

func (p outgoingPayload) options(base []slackapi.MsgOption, blocks bool) []slackapi.MsgOption {
	opts := append(append([]slackapi.MsgOption(nil), base...), slackapi.MsgOptionText(p.text, false))
	if blocks && len(p.blocks) != 0 {
		opts = append(opts, slackapi.MsgOptionBlocks(p.blocks...))
	}
	return opts
}

// Retry only a Slack API response explicitly rejecting the submitted blocks.
// A request that failed at the HTTP or transport layer may already have posted.
func (p outgoingPayload) rejectedBlocks(err error) bool {
	var response slackapi.SlackErrorResponse
	return len(p.blocks) != 0 && errors.As(err, &response) &&
		(response.Err == "invalid_blocks" || response.Err == "invalid_blocks_format")
}

func (p outgoingPayload) post(ctx context.Context, client *slackapi.Client, channel string, opts []slackapi.MsgOption) (string, string, error) {
	postedChannel, ts, err := client.PostMessageContext(ctx, channel, p.options(opts, true)...)
	if p.rejectedBlocks(err) {
		return client.PostMessageContext(ctx, channel, p.options(opts, false)...)
	}
	return postedChannel, ts, err
}

func (p outgoingPayload) update(ctx context.Context, client *slackapi.Client, channel, ts string) error {
	_, _, _, err := client.UpdateMessageContext(ctx, channel, ts, p.options(nil, true)...)
	if p.rejectedBlocks(err) {
		_, _, _, err = client.UpdateMessageContext(ctx, channel, ts, p.options(nil, false)...)
	}
	return err
}

func renderOutgoing(content string, inert, native bool) outgoingPayload {
	r := slackRenderer{source: []byte(content), inert: inert}
	doc := slackMarkdown.Parser().Parse(text.NewReader(r.source))
	if !inert && !needsSlackRenderer(doc) {
		return outgoingPayload{text: core.MarkdownToSlackMrkdwn(content)}
	}

	var fallback []string
	var blocks []slackapi.Block
	structured := false
	tableCharacters := 0
	for n := doc.FirstChild(); n != nil; n = n.NextSibling() {
		body := r.block(n)
		if body == "" {
			continue
		}
		fallback = append(fallback, body)
		if !native {
			continue
		}

		switch node := n.(type) {
		case *gfm.Table:
			if inert || !hasSlackControls(body) {
				if table, count := r.table(node, 10000-tableCharacters); table != nil {
					structured = true
					tableCharacters += count
					blocks = append(blocks, table)
					continue
				}
			}
		case *ast.List:
			// Keep existing explicit mention controls on ordinary outgoing paths.
			// The rich list emits only text and link elements, so use mrkdwn here
			// when an ordinary list already contains a Slack control sequence.
			if inert || !hasSlackControls(body) {
				if elements := r.richList(node); len(elements) != 0 {
					structured = true
					blocks = append(blocks, slackapi.NewRichTextBlock("", elements...))
					continue
				}
			}
		}
		// A section allows at most 3000 characters. Preserve the whole
		// message as text when a block would exceed the limit.
		if utf8.RuneCountInString(body) > 3000 {
			native = false
			continue
		}
		blocks = append(blocks, slackapi.NewSectionBlock(slackapi.NewTextBlockObject("mrkdwn", body, false, true), nil, nil))
	}
	if !native || !structured || len(blocks) > 50 {
		blocks = nil
	}
	return outgoingPayload{text: strings.Join(fallback, "\n\n"), blocks: blocks}
}

func hasSlackControls(s string) bool {
	return strings.Contains(s, "<@") || strings.Contains(s, "<!") || strings.Contains(s, "<#")
}

func needsSlackRenderer(n ast.Node) bool {
	switch n.(type) {
	case *gfm.Table, *ast.List:
		return true
	case *ast.Link:
		if _, native := n.AttributeString(nativeSlackLinkAttribute); native {
			return true
		}
	}
	for child := n.FirstChild(); child != nil; child = child.NextSibling() {
		if needsSlackRenderer(child) {
			return true
		}
	}
	return false
}

type slackRenderer struct {
	source []byte
	inert  bool
}

func (r slackRenderer) block(n ast.Node) string {
	switch node := n.(type) {
	case *gfm.Table:
		return r.tableSummary(node)
	case *ast.List:
		var items []string
		index := node.Start
		for item := node.FirstChild(); item != nil; item = item.NextSibling() {
			prefix := "• "
			if node.IsOrdered() {
				prefix = strconv.Itoa(index) + ". "
				index++
			}
			body := r.blockChildren(item, "\n")
			items = append(items, prefix+strings.ReplaceAll(body, "\n", "\n  "))
		}
		return strings.Join(items, "\n")
	case *ast.Blockquote:
		return "> " + strings.ReplaceAll(r.blockChildren(node, "\n\n"), "\n", "\n> ")
	case *ast.FencedCodeBlock, *ast.CodeBlock:
		code := r.escape(string(n.Lines().Value(r.source)))
		if code != "" && !strings.HasSuffix(code, "\n") {
			code += "\n"
		}
		return "```\n" + code + "```"
	case *ast.Heading:
		return "*" + r.inline(n) + "*"
	case *ast.ThematicBreak:
		return "────"
	case *ast.HTMLBlock:
		return r.escape(string(node.Text(r.source)))
	default:
		return r.inline(n)
	}
}

func (r slackRenderer) blockChildren(n ast.Node, separator string) string {
	var parts []string
	for child := n.FirstChild(); child != nil; child = child.NextSibling() {
		parts = append(parts, r.block(child))
	}
	return strings.Join(parts, separator)
}

func (r slackRenderer) escape(s string) string {
	if r.inert {
		return literalSlackText.Replace(s)
	}
	return s
}

func safeSlackLink(destination string) bool {
	u, err := url.Parse(destination)
	return err == nil && u.Hostname() != "" && u.User == nil &&
		(strings.EqualFold(u.Scheme, "https") || strings.EqualFold(u.Scheme, "http")) &&
		!strings.ContainsAny(destination, "|<>\\ \t\r\n")
}

func (r slackRenderer) inline(n ast.Node) string {
	var b strings.Builder
	for child := n.FirstChild(); child != nil; child = child.NextSibling() {
		switch node := child.(type) {
		case *ast.Emphasis:
			marker := "_"
			if node.Level == 2 {
				marker = "*"
			}
			if body := r.inline(node); body != "" {
				b.WriteString(marker + body + marker)
			}
		case *gfm.Strikethrough:
			b.WriteString("~" + r.inline(node) + "~")
		case *ast.CodeSpan:
			b.WriteString(r.codeSpan(node))
		case *ast.Link:
			b.WriteString(r.link(string(node.Destination), r.plain(node)))
		case *ast.AutoLink:
			b.WriteString(r.link(string(node.URL(r.source)), string(node.Text(r.source))))
		case *ast.Image:
			b.WriteString(r.escape(r.plain(node)))
		default:
			b.WriteString(r.escape(r.inlineLiteral(node)))
		}
	}
	return b.String()
}

func (r slackRenderer) codeSpan(n *ast.CodeSpan) string {
	code := r.escape(r.plain(n))
	fence := "`"
	for strings.Contains(code, fence) {
		fence += "`"
	}
	return fence + code + fence
}

func (r slackRenderer) link(destination, label string) string {
	cleanLabel := literalSlackText.Replace(strings.NewReplacer("|", " / ", "\n", " ", "\r", "").Replace(label))
	if !safeSlackLink(destination) {
		return cleanLabel
	}
	destination = literalSlackText.Replace(destination)
	if cleanLabel == "" {
		return "<" + destination + ">"
	}
	return "<" + destination + "|" + cleanLabel + ">"
}

func (r slackRenderer) inlineLiteral(n ast.Node) string {
	switch node := n.(type) {
	case *ast.Text:
		value := string(node.Value(r.source))
		if node.HardLineBreak() || node.SoftLineBreak() {
			value += "\n"
		}
		return value
	case *ast.String:
		return string(node.Value)
	case *ast.AutoLink:
		return string(node.Text(r.source))
	case *ast.RawHTML:
		return string(node.Text(r.source))
	default:
		return r.plain(n)
	}
}

func (r slackRenderer) plain(n ast.Node) string {
	var b strings.Builder
	for child := n.FirstChild(); child != nil; child = child.NextSibling() {
		b.WriteString(r.inlineLiteral(child))
	}
	return b.String()
}

func (r slackRenderer) richInline(n ast.Node, style slackapi.RichTextSectionTextStyle) []slackapi.RichTextSectionElement {
	var result []slackapi.RichTextSectionElement
	for child := n.FirstChild(); child != nil; child = child.NextSibling() {
		switch node := child.(type) {
		case *ast.Emphasis:
			nested := style
			nested.Bold = nested.Bold || node.Level == 2
			nested.Italic = nested.Italic || node.Level == 1
			result = append(result, r.richInline(node, nested)...)
		case *gfm.Strikethrough:
			nested := style
			nested.Strike = true
			result = append(result, r.richInline(node, nested)...)
		case *ast.CodeSpan:
			nested := style
			nested.Code = true
			result = append(result, slackapi.NewRichTextSectionTextElement(r.plain(node), &nested))
		case *ast.Link:
			if link := richLink(string(node.Destination), r.plain(node), &style); link != nil {
				result = append(result, link)
			}
		case *ast.AutoLink:
			if link := richLink(string(node.URL(r.source)), string(node.Text(r.source)), &style); link != nil {
				result = append(result, link)
			}
		default:
			if value := r.inlineLiteral(node); value != "" {
				result = append(result, slackapi.NewRichTextSectionTextElement(value, &style))
			}
		}
	}
	return result
}

func richLink(destination, label string, style *slackapi.RichTextSectionTextStyle) slackapi.RichTextSectionElement {
	if safeSlackLink(destination) {
		return slackapi.NewRichTextSectionLinkElement(destination, label, style)
	}
	if label == "" {
		return nil
	}
	return slackapi.NewRichTextSectionTextElement(label, style)
}

func (r slackRenderer) richList(list *ast.List) []slackapi.RichTextElement {
	style := slackapi.RTEListBullet
	if list.IsOrdered() {
		// This SDK cannot preserve a non-default start offset.
		if list.Start != 1 {
			return nil
		}
		style = slackapi.RTEListOrdered
	}
	var sections []slackapi.RichTextElement
	for item := list.FirstChild(); item != nil; item = item.NextSibling() {
		block := item.FirstChild()
		if block == nil || block.NextSibling() != nil ||
			(block.Kind() != ast.KindParagraph && block.Kind() != ast.KindTextBlock) {
			// Complex/nested entries retain full content as mrkdwn.
			return nil
		}
		element := r.richInline(block, slackapi.RichTextSectionTextStyle{})
		if len(element) == 0 {
			return nil
		}
		sections = append(sections, slackapi.NewRichTextSection(element...))
	}
	return []slackapi.RichTextElement{slackapi.NewRichTextList(style, 0, sections...)}
}

// slackTable implements the Block interface for the pinned SDK, which has no
// outgoing table type. Cells use only raw text or inert rich-text elements.
type slackTable struct {
	Type string             `json:"type"`
	Rows [][]slackTableCell `json:"rows"`
}

type slackTableCell struct {
	Type     string                     `json:"type"`
	Text     *string                    `json:"text,omitempty"`
	Elements []slackapi.RichTextElement `json:"elements,omitempty"`
}

func (*slackTable) BlockType() slackapi.MessageBlockType { return "table" }
func (*slackTable) ID() string                           { return "" }

func (r slackRenderer) table(n *gfm.Table, remaining int) (*slackTable, int) {
	if n.ChildCount() > 100 || len(n.Alignments) > 20 {
		return nil, 0
	}
	table := &slackTable{Type: "table"}
	count := 0
	for row := n.FirstChild(); row != nil; row = row.NextSibling() {
		var cells []slackTableCell
		for cell := row.FirstChild(); cell != nil; cell = cell.NextSibling() {
			value := r.plain(cell)
			count += utf8.RuneCountInString(value)
			if count > remaining {
				return nil, 0
			}
			if r.inline(cell) != r.escape(value) {
				elements := r.richInline(cell, slackapi.RichTextSectionTextStyle{})
				if len(elements) != 0 {
					cells = append(cells, slackTableCell{Type: "rich_text", Elements: []slackapi.RichTextElement{slackapi.NewRichTextSection(elements...)}})
					continue
				}
			}
			cells = append(cells, slackTableCell{Type: "raw_text", Text: &value})
		}
		table.Rows = append(table.Rows, cells)
	}
	return table, count
}

func (r slackRenderer) tableSummary(n *gfm.Table) string {
	header := n.FirstChild()
	var labels []string
	for cell := header.FirstChild(); cell != nil; cell = cell.NextSibling() {
		labels = append(labels, r.summaryCell(cell))
	}
	var rows []string
	for row := header.NextSibling(); row != nil; row = row.NextSibling() {
		var fields []string
		for i, cell := 0, row.FirstChild(); cell != nil; i, cell = i+1, cell.NextSibling() {
			label := fmt.Sprintf("Column %d", i+1)
			if i < len(labels) && labels[i] != "" {
				label = labels[i]
			}
			fields = append(fields, label+": "+r.summaryCell(cell))
		}
		rows = append(rows, strings.Join(fields, ", "))
	}
	if len(rows) == 0 {
		return strings.Join(labels, ", ")
	}
	return strings.Join(rows, "\n")
}

func (r slackRenderer) summaryCell(cell ast.Node) string {
	var b strings.Builder
	for n := cell.FirstChild(); n != nil; n = n.NextSibling() {
		switch node := n.(type) {
		case *ast.CodeSpan:
			b.WriteString(r.codeSpan(node))
		case *ast.Link:
			b.WriteString(r.summaryLink(string(node.Destination), r.summaryCell(node)))
		case *ast.AutoLink:
			b.WriteString(r.summaryLink(string(node.URL(r.source)), r.summaryText(string(node.Text(r.source)))))
		case *ast.Emphasis, *gfm.Strikethrough:
			b.WriteString(r.summaryCell(n))
		default:
			b.WriteString(r.summaryText(r.inlineLiteral(n)))
		}
	}
	return b.String()
}

func (r slackRenderer) summaryText(value string) string {
	return r.escape(strings.ReplaceAll(value, "|", " / "))
}

func (r slackRenderer) summaryLink(destination, label string) string {
	if !safeSlackLink(destination) {
		return label
	}
	if label == "" || label == destination {
		return literalSlackText.Replace(destination)
	}
	return label + " (" + literalSlackText.Replace(destination) + ")"
}
