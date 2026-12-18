package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCompiledReportMCP(t *testing.T) {
	binary := os.Getenv("CC_REPORT_MCP_TEST_BINARY")
	if binary == "" {
		t.Skip("set CC_REPORT_MCP_TEST_BINARY to run the compiled CLI")
	}
	dir, err := os.MkdirTemp("/tmp", "cc-report-mcp-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "api.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	const init = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}` + "\n" +
		`{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n"
	handle := strings.Repeat("a", 72)
	call := func(id, tool, fields string) string {
		return `{"jsonrpc":"2.0","id":` + id + `,"method":"tools/call","params":{"name":"` + tool + `","arguments":{"handle":"` + handle +
			`","report_id":"stable",` + fields + "}}}\n"
	}
	type request struct {
		Project string
		mcpReportInput
	}
	requests := make(chan request, 16)
	started := make(chan struct{})
	canceled := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in request
		if r.URL.RequestURI() != "/bound/report" || r.Method != "POST" ||
			json.NewDecoder(r.Body).Decode(&in) != nil {
			t.Error("unexpected HTTP request")
			w.WriteHeader(500)
			return
		}
		requests <- in
		switch in.Text {
		case "report\nbody":
			w.WriteHeader(202)
		case "cancel":
			<-r.Context().Done()
		case "block":
			close(started)
			<-r.Context().Done()
			close(canceled)
		default:
			w.WriteHeader(403)
		}
	})}
	go server.Serve(listener)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	command := func(path, input string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, binary, "report-mcp", "--project", "fixture", "--socket", path)
		cmd.Stdin = strings.NewReader(input)
		cmd.Env = []string{"PATH=/usr/bin:/bin"}
		return cmd
	}
	outer := func(frame, fields string) string {
		return strings.Replace(frame, `,"arguments":`, ","+fields+`,"arguments":`, 1)
	}
	good := `"text":"report\nbody"`
	input := "broken json\n" + init + `{"jsonrpc":"2.0","id":"list","method":"tools/list"}` + "\n" +
		call("2", "submit_report", good) + outer(call("3", "submit_report", good), `"_meta":{"progressToken":"native","project":"other"}`) +
		call("4", "submit_report", `"text":"different"`) + call("5", "send", good) +
		call("6", "submit_report", good+`,"destination":"other"`) +
		call("7", "submit_report", good+`,"project":"other","socket":"/tmp/other"`) +
		call("10", "submit_report", good+`,"_meta":{"progressToken":"wrong-level"}`) +
		outer(call("11", "submit_report", good), `"socket":"/tmp/other"`) +
		`{"jsonrpc":"2.0","id":8,"method":"unknown"}` + "\n" + strings.Repeat(" ", 33000) + "\n" +
		call("9", "submit_report", good)
	check := func(cmd *exec.Cmd, want []string) {
		t.Helper()
		out, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		dec := json.NewDecoder(bytes.NewReader(out))
		for _, fragment := range want {
			var frame json.RawMessage
			if dec.Decode(&frame) != nil || !bytes.Contains(frame, []byte(fragment)) {
				t.Fatalf("missing expected protocol response %s", fragment)
			}
		}
		if dec.Decode(new(any)) != io.EOF {
			t.Fatal("unexpected stdout after protocol frames")
		}
	}
	check(command(socket, input), []string{`"code":-32700`, `"protocolVersion":"2025-06-18"`,
		`"name":"submit_report"`, `"isError":false`, `"isError":false`, `"isError":true`,
		`"code":-32602`, `"code":-32602`, `"code":-32602`, `"code":-32602`, `"code":-32602`, `"code":-32601`})
	expected := []string{"report\nbody", "report\nbody", "different"}
	if len(requests) != len(expected) {
		t.Fatalf("fixture received %d HTTP requests, want %d", len(requests), len(expected))
	}
	for _, text := range expected {
		if got := <-requests; got != (request{"fixture", mcpReportInput{handle, "stable", text}}) {
			t.Fatal("typed report payload changed in transit")
		}
	}
	check(command(filepath.Join(dir, "absent.sock"), init+call("2", "submit_report", good)),
		[]string{`"protocolVersion":"2025-06-18"`, `"isError":true`})

	check(command(socket, init+call("2", "submit_report", `"text":"cancel"`)+
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2}}`+"\n"),
		[]string{`"protocolVersion":"2025-06-18"`, `"isError":true`})

	child := command(socket, init+call("2", "submit_report", `"text":"block"`))
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer child.Process.Kill()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("blocking fixture was never called")
	}
	if err := child.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("cancellation did not close the Unix request")
	}
}
