package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/mem9-ai/drive9/pkg/mcp"
)

func TestParseMCPArgs(t *testing.T) {
	opts, err := parseMCPArgs([]string{"--context", "work", "--root=/workspace", "--read-only", "--max-read-bytes", "4096"})
	if err != nil {
		t.Fatalf("parseMCPArgs: %v", err)
	}
	if opts.ContextName != "work" || opts.RootPrefix != "/workspace" || !opts.ReadOnly || opts.MaxReadBytes != 4096 {
		t.Fatalf("unexpected opts: %+v", opts)
	}

	if _, err := parseMCPArgs([]string{"--max-read-bytes", "0"}); err == nil {
		t.Fatalf("expected error for --max-read-bytes 0")
	}
	if _, err := parseMCPArgs([]string{"--context", ""}); err == nil {
		t.Fatalf("expected error for empty --context \"\"")
	}
	if _, err := parseMCPArgs([]string{"--context="}); err == nil {
		t.Fatalf("expected error for empty --context=")
	}
	if _, err := parseMCPArgs([]string{"--context=   "}); err == nil {
		t.Fatalf("expected error for whitespace --context")
	}
	if _, err := parseMCPArgs([]string{"--unknown"}); err == nil {
		t.Fatalf("expected error for unknown flag")
	}
}

func TestRunMCPRejectsExplicitEmptyContextWithoutFallback(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setResolverEnv(t, map[string]string{
		EnvAPIKey: "placeholder-owner-key",
		EnvServer: "http://127.0.0.1:9009",
	})

	for _, argv := range [][]string{{"--context", ""}, {"--context="}} {
		var stdout, stderr bytes.Buffer
		err := runMCP(context.Background(), argv, strings.NewReader(""), &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "non-empty context name") {
			t.Fatalf("runMCP(%v) err = %v, want non-empty context error without env fallback", argv, err)
		}
	}
	if _, err := resolveMCPClient("", true); err == nil || !strings.Contains(err.Error(), "non-empty context name") {
		t.Fatalf("resolveMCPClient(\"\", true) err = %v, want non-empty context error", err)
	}
}

func TestRunMCPHelpWritesToStderrNotStdout(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := runMCP(context.Background(), []string{"--help"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("runMCP --help: %v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout on --help, got %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "usage: drive9 mcp") {
		t.Fatalf("stderr = %q, want usage text", stderr.String())
	}
}

func TestRunMCPFailsClosedWithoutCredentials(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setResolverEnv(t, nil)

	var stdout, stderr bytes.Buffer
	err := runMCP(context.Background(), nil, strings.NewReader(""), &stdout, &stderr)
	if err == nil {
		t.Fatalf("expected error when no credentials are configured")
	}
	if !strings.Contains(err.Error(), "drive9 create") {
		t.Fatalf("err = %q, want actionable setup hint", err.Error())
	}
}

func TestRunMCPRejectsDelegatedVaultToken(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setResolverEnv(t, map[string]string{
		EnvVaultToken: "jwt-placeholder-delegated-token",
	})

	var stdout, stderr bytes.Buffer
	err := runMCP(context.Background(), nil, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "delegated") {
		t.Fatalf("err = %v, want delegated context rejection", err)
	}
}

func TestRunMCPInitializeWithEnvCredentials(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setResolverEnv(t, map[string]string{
		EnvAPIKey: "placeholder-owner-key",
		EnvServer: "http://127.0.0.1:9009",
	})

	var stdout, stderr bytes.Buffer
	req := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}` + "\n"
	if err := runMCP(context.Background(), []string{"--read-only"}, strings.NewReader(req), &stdout, &stderr); err != nil {
		t.Fatalf("runMCP initialize: %v", err)
	}
	var resp mcp.Response
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal response %q: %v", stdout.String(), err)
	}
	if resp.Error != nil {
		t.Fatalf("unexpected error response: %+v", resp.Error)
	}
}

func TestRunMCPRejectsInvalidServerURL(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setResolverEnv(t, map[string]string{
		EnvAPIKey: "placeholder-owner-key",
		EnvServer: "not-a-valid-url",
	})

	var stdout, stderr bytes.Buffer
	err := runMCP(context.Background(), []string{"--read-only"}, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "invalid drive9 server URL") {
		t.Fatalf("err = %v, want invalid server URL error", err)
	}
}
