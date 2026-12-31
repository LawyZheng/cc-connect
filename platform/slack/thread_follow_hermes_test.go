package slack

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestThreadFollowHermesNamedProviderSubprocess(t *testing.T) {
	started := time.Now()
	budget, stop := followHermesContext(context.Background())
	defer stop()
	if deadline, ok := budget.Deadline(); !ok || deadline.Sub(started) < 40*time.Second || deadline.Sub(started) > 41*time.Second {
		t.Fatalf("unexpected subprocess cap: %v", deadline.Sub(started))
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is unavailable")
	}
	var calls, redirects atomic.Int32
	cancelRequest := make(chan context.CancelFunc, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/redirected" {
			redirects.Add(1)
			return
		}
		if req.URL.Path != "/v1/chat/completions" {
			t.Error("unexpected provider destination")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		calls.Add(1)
		var frame map[string]json.RawMessage
		if err := json.NewDecoder(req.Body).Decode(&frame); err != nil ||
			string(frame["model"]) != `"pinned"` || string(frame["stream"]) != "false" ||
			string(frame["max_tokens"]) != "1200" || len(frame) != 4 {
			t.Errorf("unexpected provider request: %v", frame)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var messages []followCompletionMessage
		_ = json.Unmarshal(frame["messages"], &messages)
		if len(messages) != 2 || messages[0].Role != "system" || messages[1].Role != "user" {
			t.Error("invalid provider message roles")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mode := messages[1].Content
		switch mode {
		case "delayed":
			select {
			case <-time.After(11 * time.Second):
			case <-req.Context().Done():
				return
			}
		case "cancel":
			(<-cancelRequest)()
			<-req.Context().Done()
			return
		case "redirect":
			http.Redirect(w, req, "/redirected", http.StatusTemporaryRedirect)
			return
		case "unavailable":
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if strings.Contains(mode, "synthetic paired update") {
			if !strings.Contains(mode, "Automated Slack sender AFIXTURE BFIXTURE") || strings.Contains(mode, "same_channel_history") {
				t.Error("automated identity or tool-free context did not reach the pinned model")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"model": "pinned", "choices": []any{
				map[string]any{"finish_reason": "stop", "message": map[string]any{
					"role": "assistant", "content": `{"action":"reply","text":"pinned automated reply"}`,
					"tool_calls": nil, "function_call": nil,
				}},
			}})
			return
		}
		model, finish := "pinned", "stop"
		msg := map[string]any{"role": "assistant", "content": `{"action":"silent","text":""}`,
			"tool_calls": nil, "function_call": nil}
		switch mode {
		case "wrong-model":
			model = "other"
		case "tool":
			msg["tool_calls"] = []string{"unsafe"}
		case "truncated":
			finish = "length"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": model, "choices": []any{
			map[string]any{"message": msg, "finish_reason": finish},
		}})
	}))
	defer server.Close()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "agent"), 0700); err != nil {
		t.Fatal(err)
	}
	poison := t.TempDir()
	t.Setenv("PYTHONPATH", poison)
	t.Setenv("FOLLOW_UNRELATED_CANARY", "synthetic")
	write := func(path, value string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(poison, "httpx.py"), `raise RuntimeError("ambient import reached")`)
	write(filepath.Join(root, "httpx.py"), `
import json
from types import SimpleNamespace
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs): return None

class HTTPTransport:
    def __init__(self, *, retries, trust_env):
        assert retries == 0 and not trust_env
    def handle_request(self, request):
        wire = Request(request.url, request.read(), {"Content-Type":"application/json"}, method=request.method)
        with build_opener(ProxyHandler({}), NoRedirect()).open(wire, timeout=request.timeout.read) as response:
            return json.load(response, object_hook=lambda v: SimpleNamespace(**v))

class Timeout:
    def __init__(self, read, *, connect):
        assert read == 30 and connect == 3
        self.read = read

class Client:
    def __init__(self, *, transport, follow_redirects, trust_env, timeout):
        assert not follow_redirects and not trust_env and timeout.read == 30
        self.timeout = timeout
        self.transport = transport
    def __enter__(self): return self
    def __exit__(self, *args): pass
`)
	write(filepath.Join(root, "openai.py"), `
import json
from types import SimpleNamespace

class OpenAI:
    def __init__(self, base_url):
        self.base_url = base_url
        self.chat = SimpleNamespace(completions=self)
    def with_options(self, *, http_client, max_retries, timeout):
        assert max_retries == 0 and timeout is http_client.timeout
        self.timeout = timeout
        self.transport = http_client.transport
        return self
    def create(self, *, model, messages, stream, timeout, max_tokens):
        assert timeout is self.timeout
        mode = messages[1]["content"]
        body = dict(model=model, messages=messages, stream=stream, max_tokens=max_tokens)
        if mode == "wire-extra":
            body["tools"] = []
        if mode == "wire-model":
            body["model"] = "other"
        if mode == "wire-messages":
            body["messages"] = []
        data = json.dumps(body).encode()
        if mode == "wire-duplicate":
            data = b'{"stream":false,' + data[1:]
        url = self.base_url + ("/redirected" if mode == "wire-path" else "/chat/completions")
        method = "GET" if mode == "wire-method" else "POST"
        request = SimpleNamespace(url=url, method=method, read=lambda: data, timeout=timeout)
        response = self.transport.handle_request(request)
        if mode == "wire-repeat":
            self.transport.handle_request(request)
        return response
`)
	write(filepath.Join(root, "embedded-helper.txt"), followHermesScript)
	write(filepath.Join(root, "hermes_bootstrap.py"), `
import os
import sys

assert os.environ["HOME"] == os.environ["HERMES_HOME"]
assert sys.flags.isolated and sys.dont_write_bytecode and sys.argv[0] == "-c"
try:
    sys.audit("open", os.path.join(os.environ["HERMES_HOME"], ".env"), "r", 0)
except PermissionError:
    pass
else:
    raise AssertionError("bootstrap ran before the file guard")
with open(os.path.join(os.environ["HERMES_HOME"], "bootstrap-trace.txt"), "a") as trace:
    trace.write("replacement\n" if os.environ.get("FOLLOW_TEST_REEXEC") else "exec\n")
if not os.environ.get("FOLLOW_TEST_REEXEC"):
    os.environ["FOLLOW_TEST_REEXEC"] = "1"
    # Python 3.9 exposes the script arguments via sys.argv, without orig_argv.
    with open(os.path.join(os.environ["HERMES_HOME"], "embedded-helper.txt"), encoding="utf-8") as source:
        script = source.read()
    os.execv(sys.executable, [sys.executable, "-I", "-B", "-c", script, *sys.argv[1:]])
`)
	write(filepath.Join(root, "agent", "auxiliary_client.py"), `
import os
import sys
from openai import OpenAI

def resolve_provider_client(provider, model):
    import hermes_bootstrap
    assert provider in ("custom:synthetic", "custom:wrong")
    assert model == "pinned"
    assert "FOLLOW_UNRELATED_CANARY" not in os.environ
    try:
        sys.audit("open", os.path.join(os.environ["HERMES_HOME"], ".env"), "r", 0)
    except PermissionError:
        pass
    else:
        raise AssertionError("dotenv audit guard did not run")
    return OpenAI("`+server.URL+`/v1" + ("/wrong" if provider.endswith("wrong") else "")), model
`)
	for _, endpoint := range []string{"https://example.invalid/v1", "http://localhost:1234/v1", "http://192.0.2.1/v1"} {
		if _, err := parseFollowHermes(map[string]any{
			"thread_follow_hermes_provider": "custom:synthetic", "thread_follow_hermes_base_url": endpoint,
			"thread_follow_hermes_python": python, "thread_follow_hermes_workspace": root, "thread_follow_hermes_profile": root,
		}); err == nil {
			t.Fatalf("accepted a non-pinned loopback URL: %s", endpoint)
		}
	}
	config := followHermesConfig{python, root, root, "custom:synthetic", server.URL + "/v1"}
	type frame struct {
		Model     string                    `json:"model"`
		Messages  []followCompletionMessage `json:"messages"`
		MaxTokens int                       `json:"max_tokens"`
	}
	for _, mode := range []string{"ok", "delayed", "cancel", "wrong-model", "tool", "truncated", "redirect", "unavailable", "wrong-destination", "wire-method", "wire-path", "wire-extra", "wire-model", "wire-messages", "wire-duplicate", "wire-repeat"} {
		t.Run(mode, func(t *testing.T) {
			selected := config
			if mode == "wrong-destination" {
				selected.provider = "custom:wrong"
			}
			before := calls.Load()
			trace := filepath.Join(root, "bootstrap-trace.txt")
			if err := os.WriteFile(trace, nil, 0600); err != nil {
				t.Fatal(err)
			}
			var got json.RawMessage
			ctx := context.Background()
			start := time.Now()
			if mode == "cancel" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				cancelRequest <- cancel
			}
			err := selected.complete(ctx, "pinned", frame{
				"pinned", []followCompletionMessage{{"system", "test"}, {"user", mode}}, 1200,
			}, &got)
			if mode == "cancel" && (!errors.Is(err, context.Canceled) || time.Since(start) >= 3*time.Second) {
				t.Fatalf("in-flight cancellation did not stop the child promptly: %v", err)
			}
			if (err == nil) != (mode == "ok" || mode == "delayed") {
				recorded, _ := os.ReadFile(trace)
				t.Fatalf("mode %s: result %s, error %v, bootstrap trace %q, requests %d",
					mode, got, err, recorded, calls.Load()-before)
			}
			if recorded, err := os.ReadFile(trace); err != nil || string(recorded) != "exec\nreplacement\n" {
				t.Fatalf("expected exactly one real bootstrap re-exec: %q, %v", recorded, err)
			}
			want := int32(1)
			if mode == "wrong-destination" || (strings.HasPrefix(mode, "wire-") && mode != "wire-repeat") {
				want = 0
			}
			if calls.Load()-before != want || redirects.Load() != 0 {
				t.Fatal("helper retried, redirected or sent to an unbound destination")
			}
		})
	}
	t.Run("shared_pool_routing", func(t *testing.T) {
		f := newFollowFixture(t)
		opts := f.options()
		opts["thread_follow_bot_chats"] = []string{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"}
		opts["thread_follow_model"] = "pinned"
		opts["thread_follow_hermes_provider"] = config.provider
		opts["thread_follow_hermes_python"] = config.python
		opts["thread_follow_hermes_workspace"] = config.workspace
		opts["thread_follow_hermes_profile"] = config.profile
		opts["thread_follow_hermes_base_url"] = config.baseURL
		if _, err := New(opts); err == nil {
			t.Fatal("pool accepted both text transports")
		}
		delete(opts, "thread_follow_model_url")
		delete(opts, "thread_follow_model")
		if _, err := New(opts); err == nil {
			t.Fatal("pool accepted pinned provider without a model")
		}
		opts["thread_follow_model"] = "pinned"
		agent := &sharedFollowAgent{
			followTestAgent: &followTestAgent{prompts: make(chan string, 8)},
			requests:        make(chan core.SharedReplyOrigin, 8),
			history:         make(chan []core.SharedExchange, 8),
		}
		p, _, socket := f.connect(opts, agent)
		f.send(socket, 1, 0, "EVPAIRSEED", "CONE", "UOWNER", "<@UBOT> seed", "app_mention")
		f.post("CONE", f.timestamp(1), "owner tool final")
		waitFollowState(t, p, f.timestamp(1), "confirmed")
		before := calls.Load()
		f.ack(socket, f.write(socket, 2, 1, "EVPAIRBOT", "CONE", "", "synthetic paired update", "message",
			map[string]any{"subtype": "bot_message", "app_id": "AFIXTURE", "bot_id": "BFIXTURE", "user": nil}))
		f.post("CONE", f.timestamp(1), "pinned automated reply")
		waitFollowState(t, p, f.timestamp(2), "confirmed")
		f.send(socket, 3, 1, "EVPAIRHUMAN", "CONE", "UCOWORKER", "routine status update", "message")
		f.post("CONE", f.timestamp(1), "Fixture completed the routine update.")
		if o := followWait(t, agent.requests); o.Event != "EVPAIRHUMAN" || calls.Load() != before+1 {
			t.Fatalf("model and pool routing crossed: %+v, pinned requests=%d", o, calls.Load()-before)
		}
	})
}
