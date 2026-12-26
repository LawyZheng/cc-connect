//go:build darwin

package orcabot

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCancelRuntimeHelperClosesAuthenticatedSocket(t *testing.T) {
	checkHelperSocketCancellation(t, operation{Action: "probe"})
}

func TestSharedLongPromptReachesPackagedHelperSocket(t *testing.T) {
	checkHelperSocketCancellation(t, operation{
		Action: "send", SharedChat: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
		ID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", Text: strings.Repeat("长", 6500),
	})
}

func checkHelperSocketCancellation(t *testing.T, op operation) {
	t.Helper()
	if _, err := os.Stat(electron); os.IsNotExist(err) {
		t.Skip("packaged Orca runtime is unavailable")
	}
	profile, err := os.MkdirTemp("/tmp", "cc-orca-cancel-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(profile)
	endpoint := filepath.Join(profile, "runtime.sock")
	listener, err := net.Listen("unix", endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	meta, err := json.Marshal(map[string]any{
		"authToken": "fixture-only", "runtimeId": "fixture", "pid": os.Getpid(),
		"transports": []map[string]string{{"kind": "unix", "endpoint": endpoint}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(profile, "orca-runtime.json"), meta, 0600); err != nil {
		t.Fatal(err)
	}
	read := make(chan error, 1)
	exited := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			read <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		var req struct{ AuthToken, Method string }
		if err := json.NewDecoder(conn).Decode(&req); err != nil {
			read <- err
			return
		}
		if req.AuthToken != "fixture-only" || req.Method != "bots.chats" {
			read <- errors.New("unexpected helper request")
			return
		}
		read <- nil
		_, err = io.Copy(io.Discard, conn)
		exited <- err
	}()
	a := &Agent{profile: profile, binding: binding{Bot: "fixture", Chat: "fixture"}}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := a.runHelper(ctx, op)
		result <- err
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("runtime helper never authenticated to the fixture")
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("helper returned %v, expected cancellation", err)
	}
	if err := <-exited; err != nil {
		t.Fatalf("runtime socket stayed open after cancellation: %v", err)
	}
}
