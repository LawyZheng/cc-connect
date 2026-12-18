package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

const reportMCPTool = "submit_report"

var mcpReportID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type mcpReportInput struct {
	Handle   string `json:"handle"`
	ReportID string `json:"report_id"`
	Text     string `json:"text"`
}

func runReportMCP(args []string) int {
	flags := flag.NewFlagSet("report-mcp", flag.ContinueOnError)
	project := flags.String("project", "", "CC-Connect project")
	socket := flags.String("socket", "", "absolute CC-Connect Unix socket path")
	if flags.Parse(args) != nil || flags.NArg() != 0 || strings.TrimSpace(*project) == "" || !filepath.IsAbs(*socket) {
		fmt.Fprintln(os.Stderr, "report-mcp requires --project and an absolute --socket")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	transport := &http.Transport{DisableKeepAlives: true, MaxResponseHeaderBytes: 8192, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", *socket)
	}}
	client := &http.Client{Transport: transport, Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	lines := make(chan []byte)
	type activeRequest struct {
		id     json.RawMessage
		cancel context.CancelFunc
	}
	armed := make(chan activeRequest)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(os.Stdin)
		scanner.Buffer(make([]byte, 4096), 32768)
		var active activeRequest
		for scanner.Scan() {
			var notice struct {
				Version string `json:"jsonrpc"`
				Method  string
				ID      json.RawMessage
				Params  struct {
					RequestID json.RawMessage `json:"requestId"`
				}
			}
			if json.Unmarshal(scanner.Bytes(), &notice) == nil && notice.Version == "2.0" &&
				notice.Method == "notifications/cancelled" && len(notice.ID) == 0 {
				if len(active.id) != 0 && bytes.Equal(active.id, notice.Params.RequestID) {
					active.cancel()
				}
				continue
			}
			select {
			case lines <- bytes.Clone(scanner.Bytes()):
			case <-ctx.Done():
				return
			}
			select {
			case active = <-armed:
			case <-ctx.Done():
				return
			}
		}
		if scanner.Err() != nil {
			fmt.Fprintln(os.Stderr, "report-mcp: input frame unreadable or oversized")
		}
	}()
	out := json.NewEncoder(os.Stdout)
	initialized := false
	for {
		select {
		case <-ctx.Done():
			return 0
		case line, ok := <-lines:
			if !ok {
				return 0
			}
			var req struct {
				Version string          `json:"jsonrpc"`
				ID      json.RawMessage `json:"id"`
				Method  string          `json:"method"`
				Params  json.RawMessage `json:"params"`
			}
			parseErr := json.Unmarshal(line, &req)
			callCtx, cancel := context.WithCancel(ctx)
			select {
			case armed <- activeRequest{req.ID, cancel}:
			case <-ctx.Done():
				cancel()
				return 0
			}
			var result any
			code, message := 0, ""
			switch {
			case !json.Valid(line):
				code, message = -32700, "Parse error"
			case parseErr != nil || req.Version != "2.0" || req.Method == "" ||
				(len(req.ID) != 0 && !mcpRequestID(req.ID)):
				req.ID, code, message = nil, -32600, "Invalid request"
			case len(req.ID) == 0:
				cancel()
				continue // Notifications never invoke a tool or get a response.
			case req.Method == "initialize" && !initialized:
				var params struct{ ProtocolVersion string }
				if json.Unmarshal(req.Params, &params) != nil || params.ProtocolVersion == "" {
					code, message = -32602, "Invalid parameters"
					break
				}
				protocol := params.ProtocolVersion
				switch protocol {
				case "2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25":
				default:
					protocol = "2025-06-18"
				}
				result = map[string]any{"protocolVersion": protocol, "serverInfo": map[string]string{"name": "cc-connect-report", "version": "1"}, "capabilities": map[string]any{"tools": struct{}{}}}
				initialized = true
			case req.Method == "ping":
				result = struct{}{}
			case !initialized:
				code, message = -32000, "Initialize first"
			case req.Method == "tools/list":
				result = json.RawMessage(`{"tools":[{"name":"submit_report","description":"Submit caller-provided text for the original request destination. Acceptance does not confirm delivery.","inputSchema":{"type":"object","additionalProperties":false,"required":["handle","report_id","text"],"properties":{"handle":{"type":"string","minLength":72,"maxLength":72},"report_id":{"type":"string","pattern":"^[A-Za-z0-9_-]{1,64}$"},"text":{"type":"string","minLength":1,"maxLength":3000}}}}]}`)
			case req.Method == "tools/call":
				var call struct {
					Name      string          `json:"name"`
					Arguments mcpReportInput  `json:"arguments"`
					Meta      json.RawMessage `json:"_meta"`
				}
				dec := json.NewDecoder(bytes.NewReader(req.Params))
				dec.DisallowUnknownFields()
				in := &call.Arguments
				if dec.Decode(&call) != nil || call.Name != reportMCPTool || len(in.Handle) != 72 ||
					!mcpReportID.MatchString(in.ReportID) || strings.TrimSpace(in.Text) == "" ||
					len(in.Text) > 3000 || strings.Contains(in.Text, in.Handle) {
					code, message = -32602, "Invalid report tool or arguments"
					break
				}
				result = sendMCPReport(callCtx, client, *project, *in)
			default:
				code, message = -32601, "Method not found"
			}
			cancel()
			response := map[string]any{"jsonrpc": "2.0", "id": req.ID}
			if code != 0 {
				response["error"] = map[string]any{"code": code, "message": message}
			} else {
				response["result"] = result
			}
			if out.Encode(response) != nil {
				return 1
			}
		}
	}
}

func mcpRequestID(id json.RawMessage) bool {
	return id[0] == '"' || id[0] == '-' || (id[0] >= '0' && id[0] <= '9')
}

func sendMCPReport(ctx context.Context, client *http.Client, project string, in mcpReportInput) any {
	body, _ := json.Marshal(struct {
		Project string `json:"project"`
		mcpReportInput
	}{project, in})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://unix/bound/report", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	status, failed := "Report unavailable or refused. If retrying, reuse the exact report ID and text.", true
	if resp, err := client.Do(req); err == nil {
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusAccepted {
			status, failed = "Report accepted for processing. Delivery is unconfirmed.", false
		}
	}
	return map[string]any{"isError": failed, "content": []map[string]string{{"type": "text", "text": status}}}
}
