package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

const (
	runtimeConfigFixtureEnv   = "CC_TEST_CODEX_RUNTIME_CONFIG_FIXTURE"
	runtimeConfigFixtureReady = "codex-runtime-config-fixture-ready\n"
)

func TestMain(m *testing.M) {
	mode := os.Getenv(runtimeConfigFixtureEnv)
	if mode == "" {
		os.Exit(m.Run())
	}
	if mode != "1" || len(os.Args) != 2 {
		os.Exit(2)
	}
	switch os.Args[1] {
	case "--fixture-ready":
		if _, err := fmt.Print(runtimeConfigFixtureReady); err != nil {
			os.Exit(1)
		}
	case "app-server":
		if err := serveRuntimeConfigFixture(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	default:
		os.Exit(2)
	}
	os.Exit(0)
}

func serveRuntimeConfigFixture() error {
	steps := []struct {
		method   string
		id       int
		response string
	}{
		{"initialize", 1, `{"id":1,"result":{"protocolVersion":"2"}}`},
		{"initialized", 0, ""},
		{"config/read", 2, `{"id":2,"result":{"config":{"model":"gpt-5.4","model_reasoning_effort":"xhigh"},"origins":{}}}`},
	}
	input := bufio.NewReader(os.Stdin)
	for _, step := range steps {
		line, err := input.ReadBytes('\n')
		if err != nil {
			return fmt.Errorf("fixture read %s: %w", step.method, err)
		}
		var request struct {
			JSONRPC string          `json:"jsonrpc"`
			Method  string          `json:"method"`
			ID      json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(line, &request); err != nil {
			return fmt.Errorf("fixture decode %s: %w", step.method, err)
		}
		wantID := ""
		if step.id != 0 {
			wantID = fmt.Sprint(step.id)
		}
		if request.JSONRPC != "2.0" || request.Method != step.method || string(request.ID) != wantID {
			return fmt.Errorf("fixture expected %s with ID %q", step.method, wantID)
		}
		if step.response != "" {
			if _, err := fmt.Println(step.response); err != nil {
				return fmt.Errorf("fixture reply to %s: %w", step.method, err)
			}
		}
	}
	return nil
}

func prepareNativeRuntimeConfigFixture(t *testing.T, binDir, workDir string) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("locate fixture executable: %v", err)
	}
	fixture := filepath.Join(binDir, "codex")
	if err := os.Symlink(executable, fixture); err != nil {
		t.Fatalf("link fixture executable: %v", err)
	}
	t.Setenv("PATH", binDir)
	t.Setenv(runtimeConfigFixtureEnv, "1")
	resolved, err := exec.LookPath("codex")
	if err != nil || resolved != fixture {
		t.Fatalf("resolve private fixture: %q, %v", resolved, err)
	}

	// Check fixture readiness before the real loader starts its timed child.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, resolved, "--fixture-ready")
	cmd.Dir = workDir
	output, err := cmd.Output()
	if err != nil || string(output) != runtimeConfigFixtureReady {
		t.Fatalf("fixture readiness: output %q, error %v", output, err)
	}
}
