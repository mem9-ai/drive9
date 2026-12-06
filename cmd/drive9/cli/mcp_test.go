package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/mcp"
)

func setIsolatedHome(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("USERPROFILE", dir)
}

func TestParseMCPArgs(t *testing.T) {
	opts, err := parseMCPArgs([]string{"--context", "work", "--root=/workspace-1", "--read-only", "--max-read-bytes", "4096"})
	if err != nil {
		t.Fatalf("parseMCPArgs: %v", err)
	}
	if opts.ContextName != "work" || !opts.ContextSet || opts.RootPrefix != "/workspace-1" || !opts.ReadOnly || opts.MaxReadBytes != 4096 {
		t.Errorf("unexpected opts: %+v", opts)
	}

	// Explicit '/', hyphenated directory names, dash-prefixed non-option operands,
	// and =form double-dash names must succeed.
	for _, valid := range [][]string{
		{"--root", "/", "--read-only"},
		{"--root=/", "--read-only"},
		{"--root", "/team-alpha/sub-dir", "--read-only"},
		{"--root", "/-leading-dash", "--read-only"},
		{"--root", "-leading-dash", "--read-only"},
		{"--root=-leading-dash", "--read-only"},
		{"--root=--double-dash", "--read-only"},
		{"--root", "help", "--read-only"},
		{"--context", "-work", "--root", "/", "--read-only"},
		{"--context=--double-dash", "--root", "/", "--read-only"},
		{"--context", "help", "--root", "/", "--read-only"},
	} {
		got, err := parseMCPArgs(valid)
		if err != nil {
			t.Errorf("parseMCPArgs(%v) unexpected error: %v", valid, err)
			continue
		}
		if !got.ReadOnly || got.RootPrefix == "" {
			t.Errorf("parseMCPArgs(%v) = %+v, want ReadOnly=true and non-empty RootPrefix", valid, got)
		}
	}

	for _, bad := range [][]string{
		{"--max-read-bytes", "0"},
		{"--max-read-bytes", "--read-only"},
		{"--max-read-bytes", "-h"},
		{"--context"},
		{"--context", ""},
		{"--context", "   "},
		{"--context="},
		{"--context=   "},
		{"--context", "--read-only"},
		{"--context", "-h"},
		{"--root"},
		{"--root", ""},
		{"--root", "   "},
		{"--root="},
		{"--root=   "},
		{"--root", "--read-only"},
		{"--root", "-h"},
		{"--unknown"},
	} {
		if _, err := parseMCPArgs(bad); err == nil {
			t.Errorf("expected error for invalid args %v", bad)
		}
	}
	if _, err := parseMCPArgs([]string{"--max-read-bytes", "--read-only"}); err == nil || !strings.Contains(err.Error(), "got option") {
		t.Errorf("--max-read-bytes --read-only err = %v, want swallowed-option diagnostic", err)
	}
}

func TestRunMCPRejectsMalformedScopeAndContextBeforeCredentialsOrNetwork(t *testing.T) {
	setIsolatedHome(t)
	var hits atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)

	setResolverEnv(t, map[string]string{
		EnvAPIKey: "placeholder-owner-key",
		EnvServer: ts.URL,
	})

	for _, argv := range [][]string{
		{"--root", "--read-only"},
		{"--root", ""},
		{"--root="},
		{"--context", "--read-only"},
		{"--context", ""},
		{"--context", "   "},
		{"--context="},
		{"--context=   "},
	} {
		var stdout, stderr bytes.Buffer
		err := runMCP(context.Background(), argv, strings.NewReader(""), &stdout, &stderr)
		if err == nil {
			t.Errorf("runMCP(%v) unexpectedly succeeded", argv)
		}
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("malformed flags triggered %d network requests before failing", got)
	}
	if _, err := resolveMCPClient("", true); err == nil || !strings.Contains(err.Error(), "non-empty context name") {
		t.Errorf("resolveMCPClient(\"\", true) err = %v, want non-empty context error", err)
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
	setIsolatedHome(t)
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
	setIsolatedHome(t)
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
	setIsolatedHome(t)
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
	if resp.JSONRPC != mcp.JSONRPCVersion || string(resp.ID) != "1" {
		t.Fatalf("unexpected envelope: jsonrpc=%q id=%s", resp.JSONRPC, resp.ID)
	}
	resBytes, err := json.Marshal(resp.Result)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	var initRes mcp.InitializeResult
	if err := json.Unmarshal(resBytes, &initRes); err != nil {
		t.Fatalf("unmarshal InitializeResult: %v", err)
	}
	if initRes.ProtocolVersion != "2025-03-26" {
		t.Errorf("protocolVersion = %q, want 2025-03-26", initRes.ProtocolVersion)
	}
}

func TestRunMCPRejectsInvalidServerURL(t *testing.T) {
	setIsolatedHome(t)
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
