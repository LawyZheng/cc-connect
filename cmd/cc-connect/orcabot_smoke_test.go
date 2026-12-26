//go:build darwin && slack_smoke && !no_orcabot

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type fixtureJSON = map[string]any

const workspaceOutput = "CC-OUTPUT-V49-FILE\n"

const strictSmokeQueueNotice = "📬 Message received — will process after the current task finishes."
const strictSmokeHeld = "❌ Error: orcabot: no verified final for this request"

type strictSmokeOperation struct {
	event, id string
	media     bool
}

func strictSmokeFinal(event string, shared bool) string {
	if shared {
		return "normal result " + event + " &lt;!channel&gt; &lt;@UTEST&gt; javascript:unsafe / link"
	}
	return "normal result " + event + " <!channel> <@UTEST> <javascript:unsafe|link>"
}

func checkStrictSmokePost(form url.Values, channel, root, text string) error {
	if form.Get("channel") != channel || form.Get("thread_ts") != root {
		return fmt.Errorf("reply for %q went to %s/%s, want %s/%s", text,
			form.Get("channel"), form.Get("thread_ts"), channel, root)
	}
	if form.Get("text") != text || form.Get("blocks") != "" {
		return fmt.Errorf("unexpected fallback text or blocks for %s/%s: %q, %q",
			channel, root, form.Get("text"), form.Get("blocks"))
	}
	if channel != "DTEST" && (form.Get("parse") != "none" || form.Get("unfurl_links") != "false" ||
		form.Get("unfurl_media") != "false" || form.Get("link_names") != "") {
		return fmt.Errorf("unexpected strict parsing or expansion options for %s/%s", channel, root)
	}
	return nil
}

func TestStrictSmokePostRejectsMisroutingAndUnsafeMarkup(t *testing.T) {
	text := strictSmokeFinal("A", true)
	valid := func() url.Values {
		return url.Values{"channel": {"CFIRST"}, "thread_ts": {"1.2"}, "text": {text},
			"parse": {"none"}, "unfurl_links": {"false"}, "unfurl_media": {"false"}}
	}
	if err := checkStrictSmokePost(valid(), "CFIRST", "1.2", text); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ key, value string }{
		{"channel", "DTEST"}, {"thread_ts", "1.3"}, {"text", "normal result B" + strings.TrimPrefix(text, "normal result A")},
		{"text", "normal result A <!channel> <@UTEST> <javascript:unsafe|link>"},
		{"text", strings.Replace(text, "javascript:unsafe / link", "<javascript:unsafe|link>", 1)},
		{"blocks", `[{"type":"section","text":{"type":"mrkdwn","text":"<!channel>"}}]`},
		{"link_names", "1"}, {"parse", ""}, {"unfurl_links", "true"}, {"unfurl_media", "true"},
	} {
		form := valid()
		form.Set(tc.key, tc.value)
		if err := checkStrictSmokePost(form, "CFIRST", "1.2", text); err == nil {
			t.Errorf("accepted unsafe or misrouted %s=%q", tc.key, tc.value)
		}
	}
}

func TestOrcaBotCompiledSocketSmoke(t *testing.T) {
	t.Run("normal", func(t *testing.T) { runOrcaBotSocketSmoke(t, true, false, "") })
	t.Run("strict", func(t *testing.T) {
		for _, order := range []string{"media-first", "dm-first"} {
			t.Run(order, func(t *testing.T) { runOrcaBotSocketSmoke(t, true, true, order) })
		}
	})
	t.Run("legacy", func(t *testing.T) { runOrcaBotSocketSmoke(t, false, false, "") })
}

func runOrcaBotSocketSmoke(t *testing.T, normal, strict bool, order string) {
	var pixels bytes.Buffer
	if err := png.Encode(&pixels, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	inlinePNG := "data:image/png;base64," + base64.StdEncoding.EncodeToString(pixels.Bytes())

	binary := os.Getenv("CC_ORCABOT_SMOKE_BINARY")
	if !filepath.IsAbs(binary) {
		t.Fatal("set CC_ORCABOT_SMOKE_BINARY to the absolute path of a slack_smoke build")
	}
	profile, err := os.MkdirTemp("/tmp", "cc-orca-smoke-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(profile)
	workspace, err := filepath.EvalSymlinks(profile)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := filepath.Join(profile, "r.sock")
	runtime, err := net.Listen("unix", endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	write := func(path string, text []byte) {
		t.Helper()
		if err := os.WriteFile(path, text, 0600); err != nil {
			t.Fatal(err)
		}
	}
	meta, _ := json.Marshal(fixtureJSON{"runtimeId": "synthetic-runtime", "pid": os.Getpid(),
		"authToken": "synthetic-auth", "transports": []fixtureJSON{{"kind": "unix", "endpoint": endpoint}}})
	write(filepath.Join(profile, "orca-runtime.json"), meta)

	mutations := make(chan string, 8)
	strictMutations := make(chan strictSmokeOperation, 8)
	strictPosts := make(chan url.Values, 16)
	events := make(map[string]string)
	var interruptedID string
	handles := make(chan string, 16)
	driftRetries := make(chan string, 4)
	driftInjected := false
	const document = "concealed file content"
	mediaDigests := map[string]string{}
	var uploaded []byte
	fixtureErrors := make(chan string, 8)
	var receipts = make(map[string]fixtureJSON)
	var admitted []string
	var releaseFirst atomic.Bool
	var recoveryReads atomic.Int32
	var mu sync.Mutex
	go func() {
		for {
			conn, err := runtime.Accept()
			if err != nil {
				return
			}
			func() {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
				var request fixtureJSON
				if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&request); err != nil {
					return
				}
				if request["authToken"] != "synthetic-auth" {
					fixtureErrors <- "unexpected runtime authorization"
					return
				}
				params, _ := request["params"].(map[string]any)
				var result any
				switch request["method"] {
				case "status.get":
					result = fixtureJSON{"capabilities": []string{"orchestration.contract.v1", "orchestration.replay-only-retry.v1"}}
				case "bots.chats":
					if params["botId"] != "bot" {
						fixtureErrors <- "wrong Bot"
					}
					result = fixtureJSON{"chats": []fixtureJSON{{"id": "chat", "home": true, "closed": false}}}
				case "agent.show":
					result = fixtureJSON{"places": []fixtureJSON{{"kind": "chat", "worktreeId": "folder:fixture"}}}
				case "worktree.show":
					result = fixtureJSON{"botOwned": true, "worktree": fixtureJSON{"path": workspace, "id": "folder:fixture"}}
				case "files.readChunk":
					if params["worktree"] != "folder:fixture" || len(admitted) == 0 || params["relativePath"] != "cc-output-"+admitted[0]+".txt" {
						fixtureErrors <- "unexpected workspace file lookup"
						return
					}
					result = fixtureJSON{"eof": true, "contentBase64": base64.StdEncoding.EncodeToString([]byte(workspaceOutput))}
				case "agent.send":
					if strict && interruptedID != "" && recoveryReads.Load() < 3 {
						fixtureErrors <- "new turn bypassed incomplete structured recovery"
					}
					id, _ := request["orchestrationRequestId"].(string)
					mu.Lock()
					receipt, known := receipts[id]
					if !known {
						epoch := "epoch"
						if !normal && len(admitted) >= 6 {
							epoch = "new-epoch"
						}
						receipt = fixtureJSON{"v": 1, "kind": "chat", "requestId": id, "orcaSessionId": "chat", "delivery": "admitted_queued",
							"chat": fixtureJSON{"sessionId": "chat", "operationId": id, "fingerprint": id,
								"commandFingerprint": "command", "epoch": epoch, "fence": 3}}
						receipts[id] = receipt
						admitted = append(admitted, id)
					}
					first := len(receipts) == 1
					mu.Unlock()
					if known && (request["orchestrationContractVersion"] != float64(2) || !first) {
						fixtureErrors <- "ambiguous recovery did not use replay-only"
					}
					if !known {
						text, _ := params["text"].(string)
						if strict {
							_, marker, _ := strings.Cut(text, "fixture-event=")
							if fields := strings.Fields(marker); len(fields) != 0 {
								events[id] = fields[0]
							}
							strictMutations <- strictSmokeOperation{event: events[id], id: id}
						} else {
							mutations <- id
						}
						_, handle, _ := strings.Cut(text, "capability (never include in a reply): ")
						handles <- handle
						if first {
							if strict {
								if !strings.Contains(text, "cc-output-"+id+".txt") {
									fixtureErrors <- "missing request-specific filename"
								}
								if err := os.WriteFile(filepath.Join(workspace, "cc-output-"+id+".txt"), []byte(workspaceOutput), 0600); err != nil {
									fixtureErrors <- "could not create fixture export"
								}
							}
							return // Lose the response after durable fake admission.
						}
					}
					result = fixtureJSON{"status": "accepted", "receipt": receipt}
				case "agentSessionAttachment.uploadStart":
					if !strict || params["sessionId"] != "chat" || params["byteLength"] != float64(len(document)) {
						fixtureErrors <- "unexpected attachment upload"
					}
					result = fixtureJSON{"uploadId": "fixture-upload"}
				case "agentSessionAttachment.uploadAppend":
					uploaded, _ = base64.StdEncoding.DecodeString(params["contentBase64"].(string))
					if string(uploaded) != document {
						fixtureErrors <- "native upload changed file bytes"
					}
					result = fixtureJSON{}
				case "agentSessionAttachment.uploadCommit":
					result = fixtureJSON{"name": "attachment-1.txt", "path": "/fixture/attachment-1.txt", "byteLength": len(uploaded)}
				case "agentSession.send":
					envelope := params["envelope"].(map[string]any)
					id := envelope["clientOperationId"].(string)
					body, _ := json.Marshal(params["body"])
					if string(uploaded) != document || !strings.Contains(string(body), `attachment-1.txt`) {
						fixtureErrors <- "structured send did not use committed content"
					}
					fields := fixtureJSON{"body": params["body"], "delivery": "queue-if-active"}
					if params["delivery"] != "queue-if-active" || envelope["payloadFingerprint"] != syntheticSendFingerprint(fields) {
						fixtureErrors <- "structured send did not bind non-steering queue delivery"
					}
					delete(fields, "delivery")
					mu.Lock()
					if _, duplicate := mediaDigests[id]; duplicate {
						fixtureErrors <- "uncertain structured send was repeated"
					}
					mediaDigests[id] = syntheticSendFingerprint(fields)
					admitted = append(admitted, id)
					mu.Unlock()
					if strict {
						// Media-only mentions carry their source timestamp in the
						// structured prompt even though the user supplied no text.
						blocks := params["body"].(map[string]any)["blocks"].([]any)
						prompt := blocks[0].(map[string]any)["text"].(string)
						_, source, _ := strings.Cut(prompt, "message_ts=")
						timestamp, _, _ := strings.Cut(source, "\n")
						switch {
						case strings.HasSuffix(timestamp, ".000011"):
							events[id] = "MediaFile"
						case strings.HasSuffix(timestamp, ".000012"):
							events[id], interruptedID = "InterruptedMedia", id
						}
						strictMutations <- strictSmokeOperation{event: events[id], id: id, media: true}
					} else {
						mutations <- id
					}
					// Lose the answer after native recording. Recovery must
					// prove this operation entirely through history reads.
					return
				case "agent.wait":
					if strict && params["requestId"] == admitted[0] && !releaseFirst.Load() {
						result = fixtureJSON{"requestId": params["requestId"], "orcaSessionId": "chat", "status": "timed_out"}
						break
					}
					if len(admitted) == 7 && driftInjected {
						driftRetries <- params["requestId"].(string)
					}
					result = fixtureJSON{"requestId": params["requestId"], "orcaSessionId": "chat", "status": "done", "turn": "own", "outcome": "success"}
				case "agentSession.history":
					if strict && interruptedID != "" && recoveryReads.Load() < 3 {
						switch recoveryReads.Add(1) {
						case 1:
							// A read error cannot prove the old send is settled.
							_ = json.NewEncoder(conn).Encode(fixtureJSON{"ok": false, "id": request["id"]})
							return
						case 2:
							// A complete journal without an accepted submission
							// is still pending for an ambiguous structured write.
							prior := make([]string, 0, len(admitted)-1)
							for _, id := range admitted {
								if id != interruptedID {
									prior = append(prior, id)
								}
							}
							result = syntheticJournal(prior, params, normal, strict, mediaDigests, inlinePNG, workspace, events)
							page := result.(fixtureJSON)["page"].(fixtureJSON)
							page["hasOlder"] = false
							break
						}
						if result != nil {
							break
						}
					}
					switch {
					case !normal && len(admitted) >= 9:
						result = syntheticBudgetPage(params)
					case !normal && len(admitted) == 6:
						result = fixtureJSON{"ok": true, "page": fixtureJSON{
							"sessionId": "chat", "epoch": "new-epoch", "direction": "tail", "fence": 4,
							"liveCursor": fixtureJSON{"epoch": "new-epoch", "sequence": 0},
							"hasOlder":   false, "hasNewer": false, "items": []fixtureJSON{},
							"submissions": []fixtureJSON{}, "removedItemIds": []string{},
						}}
					case !normal && len(admitted) >= 7:
						result = syntheticJournal(admitted[6:], params, normal, strict, mediaDigests, inlinePNG, workspace, events)
						if len(admitted) == 7 && params["direction"] == "before" && !driftInjected {
							page := result.(fixtureJSON)["page"].(fixtureJSON)
							cursor := page["liveCursor"].(fixtureJSON)
							cursor["sequence"] = cursor["sequence"].(int) + 1
							page["fence"] = 5
							driftInjected = true
						}
					default:
						result = syntheticJournal(admitted, params, normal, strict, mediaDigests, inlinePNG, workspace, events)
						if normal && !strict {
							result = syntheticDeepHomeJournal(admitted, params)
						}
					}
					if !normal && len(admitted) >= 7 {
						page := result.(fixtureJSON)["page"].(fixtureJSON)
						page["epoch"] = "new-epoch"
						page["liveCursor"].(fixtureJSON)["epoch"] = "new-epoch"
						if window, ok := page["window"].(fixtureJSON); ok {
							window["nextCursor"].(fixtureJSON)["epoch"] = "new-epoch"
						}
					}
				default:
					fixtureErrors <- "unexpected runtime method"
					return
				}
				_ = json.NewEncoder(conn).Encode(fixtureJSON{"ok": true, "id": request["id"], "result": result,
					"_meta": fixtureJSON{"runtimeId": "synthetic-runtime"}})
			}()
		}
	}()

	connections := make(chan *websocket.Conn, 3)
	posted := make(chan string, 8)
	acks := make(chan string, 8)
	serve := http.NewServeMux()
	serve.HandleFunc("/auth.test", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "team_id": "TTEST", "user_id": "UBOT", "bot_id": "BTEST"})
	})
	imagesPosted := make(chan string, 3)
	outputDigests := make(chan string, 2)
	serve.HandleFunc("/files.getUploadURLExternal", func(w http.ResponseWriter, r *http.Request) {
		if name := r.FormValue("filename"); name != "orca-image-1.png" && name != "orca-output.txt" {
			fixtureErrors <- "unexpected inline image name"
		}
		_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "upload_url": "http://" + r.Host + "/upload-output", "file_id": "FOUTPUT"})
	})
	serve.HandleFunc("/upload-output", func(w http.ResponseWriter, r *http.Request) {
		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, "missing image", http.StatusBadRequest)
			return
		}
		defer file.Close()
		data, err := io.ReadAll(file)
		if err != nil {
			http.Error(w, "image read failed", http.StatusBadRequest)
			return
		}
		outputDigests <- fmt.Sprintf("%x", sha256.Sum256(data))
	})
	serve.HandleFunc("/files.completeUploadExternal", func(w http.ResponseWriter, r *http.Request) {
		imagesPosted <- r.FormValue("channel_id") + "|" + r.FormValue("thread_ts") + "|" + <-outputDigests
		_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "files": []fixtureJSON{{"id": "FOUTPUT", "title": "orca-image-1.png"}}})
	})
	var mediaTS atomic.Value
	serve.HandleFunc("/files.info", func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("file") != "FMEDIA" {
			_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": false, "error": "file_not_found"})
			return
		}
		_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "file": fixtureJSON{
			"id": "FMEDIA", "name": "file.txt", "mimetype": "text/plain", "size": len(document),
			"mode": "hosted", "user": "UMEMBER", "url_private": "http://" + r.Host + "/files-pri/document",
			"shares": fixtureJSON{"public": fixtureJSON{"CFIRST": []fixtureJSON{{"ts": mediaTS.Load()}}}},
		}})
	})
	serve.HandleFunc("/files-pri/document", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer xoxb-fixture" {
			fixtureErrors <- "missing authorized file request"
		}
		_, _ = w.Write([]byte(document))
	})
	serve.HandleFunc("/apps.connections.open", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "url": "ws://" + r.Host + "/socket"})
	})
	serve.HandleFunc("/socket", func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool {
			return r.Header.Get("Origin") == "https://api.slack.com"
		}}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.WriteJSON(fixtureJSON{"type": "hello"})
		connections <- conn
		for {
			var ack fixtureJSON
			if conn.ReadJSON(&ack) != nil {
				return
			}
			if id, ok := ack["envelope_id"].(string); ok && id != "" {
				acks <- id
			}
		}
	})
	serve.HandleFunc("/chat.postMessage", func(w http.ResponseWriter, r *http.Request) {
		channel := r.FormValue("channel")
		if normal && !strict && r.FormValue("text") == "❌ Error: orcabot: no verified final for this request" {
			posted <- "unverified final"
			_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "channel": channel, "ts": "1700000010.000001"})
			return
		}
		if strict {
			_ = r.ParseForm()
			strictPosts <- r.PostForm
			_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "channel": channel, "ts": "1700000010.000001"})
			return
		}
		if channel != "DTEST" {
			fixtureErrors <- "post text or destination differs"
		}
		switch r.FormValue("text") {
		case "verified final", "later report":
			posted <- r.FormValue("thread_ts")
		default:
			if normal && strings.HasPrefix(r.FormValue("text"), "normal result ") {
				posted <- r.FormValue("thread_ts") + "|" + r.FormValue("text")
			} else if !normal || strings.Contains(r.FormValue("text"), "must never be posted") || (strict && r.FormValue("text") == "(empty response)") {
				fixtureErrors <- "post text or destination differs"
			}
		}
		_ = json.NewEncoder(w).Encode(fixtureJSON{"ok": true, "channel": "DTEST", "ts": "1700000010.000001"})
	})
	slack := httptest.NewServer(serve)
	defer slack.Close()

	config := filepath.Join(profile, "test.toml")
	legacy := `slack_app = "ATEST"
slack_team = "TTEST"
slack_dm = "DTEST"
slack_owner = "UTEST"
owner_reports = true`
	if normal {
		legacy = ""
		if strict {
			legacy = `export_workspace = "folder:fixture"`
		}
	}
	policy := `allow_from = "UTEST"`
	if strict {
		policy = `allow_from = "*"
strict_app = "ATEST"
strict_team = "TTEST"
strict_owner = "UTEST"
strict_dm = "DTEST"
mention_channels = ["CFIRST", "GSECOND"]
mention_senders = ["UMEMBER"]`
	}
	write(config, []byte(fmt.Sprintf(`data_dir = %q
[[projects]]
name = "fixture"
[projects.agent]
type = "orcabot"
[projects.agent.options]
bot_id = "bot"
chat_id = "chat"
orca_profile = %q
%s
[[projects.platforms]]
type = "slack"
[projects.platforms.options]
bot_token = "xoxb-fixture"
app_token = "xapp-fixture"
%s
`, filepath.Join(profile, "cc"), profile, legacy, policy)))

	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	start := func() *exec.Cmd {
		cmd := exec.CommandContext(ctx, binary, "-config", config)
		cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + profile, "CC_SLACK_SMOKE_URL=" + slack.URL + "/"}
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		return cmd
	}
	sendEvent := func(conn *websocket.Conn, envelope, team string, event fixtureJSON) {
		t.Helper()
		if text, ok := event["text"].(string); strict && ok && text != "<@UBOT>" {
			tagged := make(fixtureJSON, len(event))
			for k, v := range event {
				tagged[k] = v
			}
			tagged["text"] = text + " fixture-event=" + envelope
			event = tagged
		}
		err := conn.WriteJSON(fixtureJSON{"type": "events_api", "envelope_id": envelope, "payload": fixtureJSON{
			"type": "event_callback", "team_id": team, "api_app_id": "ATEST", "event_id": "Ev" + envelope, "event": event,
		}})
		if err != nil || smokeReceive(t, ctx, acks) != envelope {
			t.Fatalf("socket message was not acknowledged: %v", err)
		}
	}
	send := func(conn *websocket.Conn, envelope, ts, thread string) {
		t.Helper()
		sendEvent(conn, envelope, "TTEST", fixtureJSON{"type": "message", "channel_type": "im", "channel": "DTEST", "user": "UTEST",
			"text": "input", "ts": ts, "thread_ts": thread})
	}
	first := start()
	socket := smokeReceive(t, ctx, connections)
	if strict {
		now := time.Now().Unix()
		ts := func(n int) string { return fmt.Sprintf("%d.%06d", now, n) }
		mention := func(channel, user string, n int, thread string) fixtureJSON {
			return fixtureJSON{"type": "app_mention", "channel": channel, "user": user, "text": "<@UBOT> same input",
				"ts": ts(n), "thread_ts": thread}
		}
		seen := make(map[string]string)
		expectAdmission := func(operation strictSmokeOperation, event string, media bool) {
			t.Helper()
			if operation.event != event || operation.media != media || operation.id == "" || seen[operation.id] != "" {
				t.Fatalf("wrong or duplicate native operation for %s: %+v", event, operation)
			}
			seen[operation.id] = event
		}
		waitAdmission := func(waitCtx context.Context, event string, media bool) {
			t.Helper()
			expectAdmission(smokeReceive(t, waitCtx, strictMutations), event, media)
		}
		expectPost := func(channel, root, text string) {
			t.Helper()
			if err := checkStrictSmokePost(smokeReceive(t, ctx, strictPosts), channel, root, text); err != nil {
				t.Fatal(err)
			}
		}

		a := mention("CFIRST", "UMEMBER", 3, "")
		sendEvent(socket, "A", "TTEST", a)
		waitAdmission(ctx, "A", false)
		sendEvent(socket, "DuplicateA", "TTEST", a)
		chatter := mention("CFIRST", "UMEMBER", 4, ts(3))
		chatter["type"] = "message"
		sendEvent(socket, "Chatter", "TTEST", chatter)
		sendEvent(socket, "WrongTeam", "TOTHER", mention("CFIRST", "UMEMBER", 5, ts(3)))
		sendEvent(socket, "Unauthorized", "TTEST", mention("CFIRST", "UOTHER", 6, ts(3)))
		media := mention("CFIRST", "UMEMBER", 7, ts(3))
		media["files"] = []fixtureJSON{{"id": "FTEST"}}
		sendEvent(socket, "UnsupportedMedia", "TTEST", media)
		sendEvent(socket, "B", "TTEST", mention("GSECOND", "UMEMBER", 8, ts(1)))
		sendEvent(socket, "AAgain", "TTEST", mention("CFIRST", "UMEMBER", 9, ts(3)))
		expectPost("CFIRST", ts(3), strictSmokeQueueNotice)
		send(socket, "OwnerDM", ts(10), "")
		releaseFirst.Store(true)
		expectPost("CFIRST", ts(3), strictSmokeFinal("A", true))
		digest := fmt.Sprintf("%x", sha256.Sum256(pixels.Bytes()))
		if got := smokeReceive(t, ctx, imagesPosted); got != "CFIRST|"+ts(3)+"|"+digest {
			t.Fatalf("mixed image output went to %q", got)
		}
		exportDigest := fmt.Sprintf("%x", sha256.Sum256([]byte(workspaceOutput)))
		if got := smokeReceive(t, ctx, imagesPosted); got != "CFIRST|"+ts(3)+"|"+exportDigest {
			t.Fatalf("file output sent with wrong bytes or thread: %s", got)
		}
		routes := map[string][2]string{"AAgain": {"CFIRST", ts(3)}, "B": {"GSECOND", ts(1)}, "OwnerDM": {"DTEST", ""}}
		for range 3 {
			op := smokeReceive(t, ctx, strictMutations)
			if _, ok := routes[op.event]; !ok {
				t.Fatalf("unexpected admission: %+v", op)
			}
			expectAdmission(op, op.event, false)
		}
		for range 3 {
			post := smokeReceive(t, ctx, strictPosts)
			fields := strings.Fields(post.Get("text"))
			if len(fields) < 3 {
				t.Fatalf("unexpected queued reply text: %q", post.Get("text"))
			}
			event := fields[2]
			want, ok := routes[event]
			if !ok {
				t.Fatalf("unexpected or duplicate queued reply for %q", event)
			}
			if err := checkStrictSmokePost(post, want[0], want[1], strictSmokeFinal(event, want[0] != "DTEST")); err != nil {
				t.Fatal(err)
			}
			delete(routes, event)
		}
		mediaTS.Store(ts(11))
		file := mention("CFIRST", "UMEMBER", 11, ts(3))
		file["text"] = "<@UBOT>"
		file["files"] = []fixtureJSON{{"id": "FMEDIA"}}
		sendEvent(socket, "MediaFile", "TTEST", file)
		waitAdmission(ctx, "MediaFile", true)
		expectPost("CFIRST", ts(3), strictSmokeFinal("MediaFile", true))

		followupCtx, cancelFollowup := context.WithTimeout(ctx, 8*time.Second)
		defer cancelFollowup()
		sendInterrupted := func() {
			mediaTS.Store(ts(12))
			file["ts"] = ts(12)
			sendEvent(socket, "InterruptedMedia", "TTEST", file)
			waitAdmission(followupCtx, "InterruptedMedia", true)
		}
		sendFollowup := func() {
			send(socket, "AfterInterruptedMedia", ts(13), ts(2))
			waitAdmission(followupCtx, "AfterInterruptedMedia", false)
		}
		if order == "media-first" {
			sendInterrupted()
			sendFollowup()
		} else {
			sendFollowup()
			sendInterrupted()
		}
		followupText := strictSmokeFinal("AfterInterruptedMedia", false)
		destinations := map[string][2]string{
			strictSmokeHeld: {"CFIRST", ts(3)},
			followupText:    {"DTEST", ts(2)},
		}
		for range 2 {
			post := smokeReceive(t, followupCtx, strictPosts)
			text := post.Get("text")
			want, ok := destinations[text]
			if !ok {
				t.Fatalf("unexpected or duplicate interruption/follow-up reply: %q", text)
			}
			if err := checkStrictSmokePost(post, want[0], want[1], text); err != nil {
				t.Fatal(err)
			}
			delete(destinations, text)
		}

		send(socket, "ImageOnly", ts(14), ts(1))
		waitAdmission(followupCtx, "ImageOnly", false)
		if got := smokeReceive(t, followupCtx, imagesPosted); got != "DTEST|"+ts(1)+"|"+digest {
			t.Fatalf("image-only output went to %q", got)
		}
		// The follow-up post can reach the fixture before the engine
		// unlocks the DM session. Allow one notice only on ImageOnly's
		// exact DM root in that ordering.
		select {
		case notice := <-strictPosts:
			if err := checkStrictSmokePost(notice, "DTEST", ts(1), strictSmokeQueueNotice); err != nil {
				t.Fatal(err)
			}
		default:
		}
		for range 6 {
			if handle := smokeReceive(t, ctx, handles); handle != "" {
				t.Fatal("strict normal mode issued a legacy report grant")
			}
		}
		select {
		case err := <-fixtureErrors:
			t.Fatal(err)
		case extra := <-strictPosts:
			t.Fatalf("unexpected post after image-only reply: %v", extra)
		case extra := <-imagesPosted:
			t.Fatalf("unexpected extra image: %s", extra)
		case extra := <-strictMutations:
			t.Fatalf("unexpected extra native operation: %+v", extra)
		default:
		}
		if recoveryReads.Load() != 3 {
			t.Fatalf("interrupted media did not perform the expected read-only recovery")
		}
		mu.Lock()
		defer mu.Unlock()
		if len(receipts) != 6 || len(mediaDigests) != 2 || len(admitted) != 8 {
			t.Fatalf("got %d text and %d structured native operations (%d total)", len(receipts), len(mediaDigests), len(admitted))
		}
		return
	}
	if normal {
		// Normal Slack intake has an age gate and derives reply context from
		// each event. The normal agent has no Slack settings or report grants.
		now := time.Now().Unix()
		for i, root := range []string{fmt.Sprintf("%d.000001", now), fmt.Sprintf("%d.000002", now), ""} {
			send(socket, fmt.Sprintf("Normal%d", i), fmt.Sprintf("%d.%06d", now, i+3), root)
			_ = smokeReceive(t, ctx, mutations)
			if handle := smokeReceive(t, ctx, handles); handle != "" {
				t.Fatal("normal agent issued a legacy report grant")
			}
			want := fmt.Sprintf("%s|normal result %d", root, i)
			if reply := smokeReceive(t, ctx, posted); reply != want {
				t.Fatalf("got reply %q, want %q", reply, want)
			}
		}
		send(socket, "AmbiguousDeepHome", fmt.Sprintf("%d.000006", now), "")
		_ = smokeReceive(t, ctx, mutations)
		if reply := smokeReceive(t, ctx, posted); reply != "unverified final" {
			t.Fatalf("deep conflicting submission posted a response: %q", reply)
		}
		send(socket, "OverJournalPageCap", fmt.Sprintf("%d.000007", now), "")
		_ = smokeReceive(t, ctx, mutations)
		if reply := smokeReceive(t, ctx, posted); reply != "unverified final" {
			t.Fatalf("journal exceeding the page cap posted a response: %q", reply)
		}
		select {
		case err := <-fixtureErrors:
			t.Fatal(err)
		default:
		}
		return
	}
	send(socket, "First", "1700000002.000001", "1700000001.000001")
	if smokeReceive(t, ctx, mutations) == "" {
		t.Fatal("missing initial request ID")
	}
	_ = first.Process.Kill()
	_ = first.Wait()
	start()
	socket = smokeReceive(t, ctx, connections)
	send(socket, "Duplicate", "1700000002.000001", "1700000001.000001")
	if got := smokeReceive(t, ctx, posted); got != "1700000001.000001" {
		t.Fatalf("restart lost first thread: %s", got)
	}
	handle := smokeReceive(t, ctx, handles)
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(profile, "cc", "run", "api.sock"))
		},
	}}
	report := func(handle, text string, want int) {
		body, _ := json.Marshal(fixtureJSON{"project": "fixture", "handle": handle, "report_id": "later", "text": text})
		res, err := client.Post("http://unix/bound/report", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("report returned %d, want %d", res.StatusCode, want)
		}
	}
	send(socket, "Second", "1700000004.000001", "1700000003.000001")
	_ = smokeReceive(t, ctx, mutations)
	if got := smokeReceive(t, ctx, posted); got != "1700000003.000001" {
		t.Fatalf("second turn lost its thread: %s", got)
	}
	report(handle+"wrong", "later report", http.StatusForbidden)
	report(handle, "later report", http.StatusAccepted)
	report(handle, "later report", http.StatusAccepted)
	if got := smokeReceive(t, ctx, posted); got != "1700000001.000001" {
		t.Fatalf("continuation lost the original thread: %s", got)
	}

	report(handle, "conflicting report", http.StatusForbidden)

	// Both terminal rejections must leave the queue so the top-level DM can finish.
	for _, event := range []struct{ id, ts string }{
		{"Oversized", "1700000005.000001"}, {"Ambiguous", "1700000006.000001"}, {"TopLevel", "1700000007.000001"},
	} {
		send(socket, event.id, event.ts, "")
		_ = smokeReceive(t, ctx, mutations)
	}
	if got := smokeReceive(t, ctx, posted); got != "" {
		t.Fatalf("top-level DM unexpectedly sent to thread %s", got)
	}
	select {
	case extra := <-posted:
		t.Fatalf("unexpected extra Slack post to %q", extra)
	default:
	}

	send(socket, "Reset", "1700000008.000001", "1700000001.000001")
	_ = smokeReceive(t, ctx, mutations)
	send(socket, "Drift", "1700000009.000001", "1700000003.000001")
	driftID := smokeReceive(t, ctx, mutations)
	if got := smokeReceive(t, ctx, driftRetries); got != driftID {
		t.Fatalf("page drift reconciled request %q, want %q", got, driftID)
	}
	if got := smokeReceive(t, ctx, posted); got != "1700000003.000001" {
		t.Fatalf("cursor drift or reset posted to unexpected destination %q", got)
	}
	send(socket, "AfterDrift", "1700000010.000001", "")
	_ = smokeReceive(t, ctx, mutations)
	if got := smokeReceive(t, ctx, posted); got != "" {
		t.Fatalf("following top-level message posted to unexpected thread %q", got)
	}

	for _, event := range []struct{ id, ts string }{
		{"Budget", "1700000011.000001"}, {"AfterBudget", "1700000012.000001"},
	} {
		send(socket, event.id, event.ts, "")
		_ = smokeReceive(t, ctx, mutations)
	}

	select {
	case err := <-fixtureErrors:
		t.Fatal(err)
	default:
	}
	mu.Lock()
	defer mu.Unlock()
	if len(receipts) != 10 {
		t.Fatal("redelivery created an extra Orca operation")
	}
}

func smokeReceive[T any](t *testing.T, ctx context.Context, values <-chan T) T {
	t.Helper()
	select {
	case v := <-values:
		return v
	case <-ctx.Done():
		t.Fatalf("fixture timed out at expected %T event", *new(T))
		return *new(T)
	}
}

func syntheticJournal(admitted []string, params fixtureJSON, normal, strict bool, mediaDigests map[string]string, inlinePNG, workspace string, events map[string]string) fixtureJSON {
	item := func(id string, seq int, scope string, body fixtureJSON) fixtureJSON {
		return fixtureJSON{"itemId": id, "sequence": seq, "revision": 1, "observedAt": 1, "turnScope": fixtureJSON{"kind": "turn", "turnItemId": scope}, "body": body}
	}
	message := func(text string) fixtureJSON {
		return fixtureJSON{"kind": "message", "role": "assistant", "blocks": []fixtureJSON{{"type": "text", "text": text}}}
	}
	var items, submissions []fixtureJSON
	seq := 0
	for index, id := range admitted {
		final := message("verified final")
		if normal {
			text := fmt.Sprintf("normal result %d", index)
			if strict {
				text = strictSmokeFinal(events[id], false)
			}
			final = message(text)
			if strict && (events[id] == "A" || events[id] == "ImageOnly") {
				image := fixtureJSON{"type": "image-ref", "url": inlinePNG}
				if events[id] == "A" {
					final["blocks"] = append(final["blocks"].([]fixtureJSON), image)
				} else {
					final["blocks"] = []fixtureJSON{image}
				}
			}
		} else if index == 2 {
			final = message(strings.Repeat("a", 3001))
		}
		if !normal && index == 3 {
			final["blocks"] = []fixtureJSON{{"type": "image"}}
		}
		state, outcome := "completed", "success"
		if strict && events[id] == "InterruptedMedia" {
			state, outcome = "interrupted", "cancellation"
		}
		items = append(items,
			item("orca:dispatch-"+id, seq+1, "turn-"+id, fixtureJSON{"kind": "message", "role": "user", "blocks": []fixtureJSON{{"type": "text", "text": "input"}}}),
			item("turn-"+id, seq+2, "", fixtureJSON{"kind": "turn", "turnId": "turn-" + id,
				"userItemId": "provider-" + id, "state": state, "outcome": outcome}),
			item("final-"+id, seq+3, "turn-"+id, final))
		digest := id
		if mediaDigests[id] != "" {
			digest = mediaDigests[id]
		}
		submissions = append(submissions, fixtureJSON{"clientMessageId": "dispatch-" + id, "queuedMessageId": id,
			"payloadFingerprint": digest, "dispatchState": "accepted", "handoverRecorded": true, "acceptedSequence": seq + 1,
			"handedOverAt": 100, "submittedAt": 99, "fence": 4, "providerItemId": "provider-" + id})
		seq += 3
		if strict && events[id] == "A" {
			seq++
			items[len(items)-1]["sequence"] = seq
			items = append(items, item("tool-"+id, seq-1, "turn-"+id, fixtureJSON{"kind": "tool-call", "name": "write_file", "state": "completed",
				"input": fixtureJSON{"file_path": filepath.Join(workspace, "cc-output-"+id+".txt"), "content": workspaceOutput}}))
			items[len(items)-2], items[len(items)-1] = items[len(items)-1], items[len(items)-2]
		}
	}
	items = append(items, item("unrelated", seq+1, "unrelated-turn", message("must never be posted")))
	page := fixtureJSON{"sessionId": "chat", "epoch": "epoch", "direction": params["direction"],
		"fence": 4, "liveCursor": fixtureJSON{"epoch": "epoch", "sequence": seq + 1}, "removedItemIds": []string{}}
	if params["direction"] == "tail" {
		page["items"], page["submissions"] = items[len(items)-1:], []fixtureJSON{}
		page["window"] = fixtureJSON{"nextCursor": fixtureJSON{"epoch": "epoch", "sequence": seq + 1}}
		page["hasOlder"], page["hasNewer"] = true, false
	} else {
		page["items"], page["submissions"] = items[:len(items)-1], submissions
		page["hasOlder"], page["hasNewer"] = false, true
	}
	return fixtureJSON{"ok": true, "page": page}
}

func syntheticSendFingerprint(fields fixtureJSON) string {
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(fixtureJSON{"fields": fields, "method": "agentSession.send", "sessionId": "chat"})
	return fmt.Sprintf("%x", sha256.Sum256(bytes.TrimSpace(body.Bytes())))
}

func syntheticBudgetPage(params fixtureJSON) fixtureJSON {
	seq := 100
	tail := params["direction"] == "tail"
	if !tail {
		seq = int(params["cursor"].(map[string]any)["sequence"].(float64)) - 1
	}
	return fixtureJSON{"ok": true, "page": fixtureJSON{
		"sessionId": "chat", "epoch": "epoch", "direction": params["direction"], "fence": 4,
		"liveCursor": fixtureJSON{"epoch": "epoch", "sequence": 100},
		"window":     fixtureJSON{"nextCursor": fixtureJSON{"epoch": "epoch", "sequence": seq}},
		"hasOlder":   true, "hasNewer": !tail, "removedItemIds": []string{}, "submissions": []fixtureJSON{},
		"items": []fixtureJSON{{"itemId": fmt.Sprintf("old-%d", seq), "sequence": seq, "revision": 1, "observedAt": 1,
			"body": fixtureJSON{"kind": "message", "role": "assistant", "blocks": []fixtureJSON{{"type": "text", "text": "old"}}}}},
	}}
}

// The requested turn and a newer unrelated reply are on the tail page.
// Twelve older pages must still be checked for conflicting evidence.
func syntheticDeepHomeJournal(admitted []string, params fixtureJSON) fixtureJSON {
	archive := syntheticJournal(admitted, fixtureJSON{"direction": "before"}, true, false, nil, "", "", nil)
	page := archive["page"].(fixtureJSON)
	page["direction"] = params["direction"]
	olderPages := 12
	if len(admitted) == 5 {
		olderPages = 24
	}
	tailSequence := olderPages + 1 + 3*len(admitted)
	page["liveCursor"] = fixtureJSON{"epoch": "epoch", "sequence": tailSequence}
	if params["direction"] == "tail" {
		items := page["items"].([]fixtureJSON)
		for _, item := range items {
			item["sequence"] = item["sequence"].(int) + olderPages
		}
		for _, submission := range page["submissions"].([]fixtureJSON) {
			submission["acceptedSequence"] = submission["acceptedSequence"].(int) + olderPages
		}
		items = append(items, fixtureJSON{"itemId": "later-unrelated", "sequence": tailSequence,
			"turnScope": fixtureJSON{"kind": "turn", "turnItemId": "unrelated-turn"},
			"body":      fixtureJSON{"kind": "message", "role": "assistant", "blocks": []fixtureJSON{{"type": "text", "text": "must never be posted"}}}})
		page["items"], page["hasOlder"], page["hasNewer"] = items, true, false
		page["window"] = fixtureJSON{"nextCursor": fixtureJSON{"epoch": "epoch", "sequence": olderPages + 1}}
		return archive
	}
	sequence := int(params["cursor"].(map[string]any)["sequence"].(float64)) - 1
	page["items"] = []fixtureJSON{{"itemId": fmt.Sprintf("older-%d", sequence), "sequence": sequence,
		"body": fixtureJSON{"kind": "message", "role": "assistant", "blocks": []fixtureJSON{{"type": "text", "text": "old unrelated reply"}}}}}
	page["submissions"] = []fixtureJSON{}
	if len(admitted) == 4 && sequence == 1 {
		id := admitted[3]
		page["items"].([]fixtureJSON)[0]["itemId"] = "orca:conflicting-dispatch"
		page["submissions"] = []fixtureJSON{{"clientMessageId": "conflicting-dispatch", "queuedMessageId": id,
			"payloadFingerprint": id, "dispatchState": "accepted", "providerItemId": "other-provider",
			"handoverRecorded": true, "acceptedSequence": 1, "handedOverAt": 100, "submittedAt": 99, "fence": 4}}
	}
	page["hasOlder"], page["hasNewer"] = sequence > 1, true
	page["window"] = fixtureJSON{"nextCursor": fixtureJSON{"epoch": "epoch", "sequence": sequence}}
	return archive
}
