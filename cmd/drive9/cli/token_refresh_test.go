package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func refreshTokenTestServer(t *testing.T, assert func(r *http.Request)) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/tokens/refresh" {
			http.NotFound(w, r)
			return
		}
		if assert != nil {
			assert(r)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"token": "dat9_new",
			"token_id": "key_1",
			"tenant_id": "tenant-1",
			"scope_kind": "owner",
			"expires_at": "2026-12-03T00:00:00Z",
			"grace_seconds": 3600,
			"previous_expires_at": "2026-12-02T09:00:00Z"
		}`))
	}))
}

func TestTokenRefreshRotatesActiveContext(t *testing.T) {
	var gotAuth string
	var gotBody map[string]any
	srv := refreshTokenTestServer(t, func(r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Fatalf("decode request: %v", err)
		}
	})
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	cfg := &Config{Server: srv.URL, Contexts: map[string]*Context{}}
	if _, err := ctxAdd(cfg, "owner", &Context{Type: PrincipalOwner, Server: srv.URL, APIKey: "owner-old"}); err != nil {
		t.Fatal(err)
	}
	cfg.CurrentContext = "owner"
	if err := saveConfig(cfg); err != nil {
		t.Fatal(err)
	}
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	var stderr string
	stdout, err := captureStdoutE(t, func() error {
		var inner error
		stderr, inner = captureStderrE(t, func() error {
			return TokenRefresh([]string{"--grace", "1h"})
		})
		return inner
	})
	if err != nil {
		t.Fatalf("TokenRefresh: %v", err)
	}
	if gotAuth != "Bearer owner-old" {
		t.Fatalf("Authorization = %q, want the old bearer", gotAuth)
	}
	if gotBody["grace_seconds"] != float64(3600) {
		t.Fatalf("request body = %#v, want grace_seconds 3600", gotBody)
	}
	if _, ok := gotBody["ttl_seconds"]; ok {
		t.Fatalf("request body carries an unrequested ttl: %#v", gotBody)
	}
	for _, want := range []string{
		"token=dat9_new",
		"expires_at=2026-12-03T00:00:00Z",
		"grace_seconds=3600",
		"previous_expires_at=2026-12-02T09:00:00Z",
		"context=owner",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout)
		}
	}
	if strings.TrimSpace(stderr) != "" {
		t.Fatalf("stderr = %q, want no note for a stored context", stderr)
	}
	updated := loadConfig().Contexts["owner"]
	if updated == nil || updated.APIKey != "dat9_new" {
		t.Fatalf("context not updated: %+v", updated)
	}
	if want := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC); !updated.ExpiresAt.Equal(want) {
		t.Fatalf("expires_at = %s, want %s", updated.ExpiresAt, want)
	}
}

func TestTokenRefreshNamedScopedContextSendsTTLAndKeepsScopes(t *testing.T) {
	var gotBody map[string]any
	srv := refreshTokenTestServer(t, func(r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Fatalf("decode request: %v", err)
		}
	})
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	cfg := &Config{Server: srv.URL, Contexts: map[string]*Context{}}
	if _, err := ctxAdd(cfg, "ci", &Context{
		Type:      PrincipalFSScoped,
		Server:    srv.URL,
		APIKey:    "dat9_scoped_old",
		Scope:     []string{"/scratch:read,list"},
		ExpiresAt: time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatal(err)
	}
	cfg.CurrentContext = "ci"
	if err := saveConfig(cfg); err != nil {
		t.Fatal(err)
	}
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	stdout, err := captureStdoutE(t, func() error {
		return TokenRefresh([]string{"ci", "--ttl", "24h", "--grace-seconds", "600"})
	})
	if err != nil {
		t.Fatalf("TokenRefresh: %v", err)
	}
	if gotBody["ttl_seconds"] != float64(86400) || gotBody["grace_seconds"] != float64(600) {
		t.Fatalf("request body = %#v", gotBody)
	}
	if !strings.Contains(stdout, "context=ci") {
		t.Fatalf("stdout = %q, want the context note", stdout)
	}
	updated := loadConfig().Contexts["ci"]
	if updated == nil || updated.APIKey != "dat9_new" {
		t.Fatalf("context not updated: %+v", updated)
	}
	if len(updated.Scope) != 1 || updated.Scope[0] != "/scratch:read,list" {
		t.Fatalf("scopes changed across the rotation: %+v", updated.Scope)
	}
}

func TestTokenRefreshPrintOutputsOnlyTheToken(t *testing.T) {
	srv := refreshTokenTestServer(t, nil)
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, srv.URL)
	t.Setenv(EnvAPIKey, "owner-old")
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	var stderr string
	stdout, err := captureStdoutE(t, func() error {
		var inner error
		stderr, inner = captureStderrE(t, func() error {
			return TokenRefresh([]string{"--print"})
		})
		return inner
	})
	if err != nil {
		t.Fatalf("TokenRefresh --print: %v", err)
	}
	if strings.TrimSpace(stdout) != "dat9_new" {
		t.Fatalf("stdout = %q, want only the token", stdout)
	}
	if !strings.Contains(stderr, "came from the environment") {
		t.Fatalf("stderr = %q, want the environment-credential note", stderr)
	}
}

func TestTokenRefreshJSONOutput(t *testing.T) {
	srv := refreshTokenTestServer(t, nil)
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, srv.URL)
	t.Setenv(EnvAPIKey, "owner-old")
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	stdout, err := captureStdoutE(t, func() error {
		return TokenRefresh([]string{"--json", "--grace", "1h"})
	})
	if err != nil {
		t.Fatalf("TokenRefresh --json: %v", err)
	}
	var out struct {
		Token             string `json:"token"`
		GraceSeconds      int64  `json:"grace_seconds"`
		PreviousExpiresAt string `json:"previous_expires_at"`
	}
	if err := json.Unmarshal([]byte(stdout), &out); err != nil {
		t.Fatalf("decode JSON output: %v\n%s", err, stdout)
	}
	if out.Token != "dat9_new" || out.GraceSeconds != 3600 || out.PreviousExpiresAt == "" {
		t.Fatalf("unexpected JSON output: %+v", out)
	}
}

func TestTokenRefreshRejectsBadFlags(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	for _, tc := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "grace over 24h", args: []string{"--grace", "25h"}, wantErr: "--grace must be at most 24h0m0s"},
		{name: "negative grace", args: []string{"--grace", "-1h"}, wantErr: "--grace must not be negative"},
		{name: "grace and grace-seconds", args: []string{"--grace", "1h", "--grace-seconds", "60"}, wantErr: "not both"},
		{name: "negative grace seconds", args: []string{"--grace-seconds", "-1"}, wantErr: "--grace-seconds must be a non-negative integer"},
		{name: "grace seconds over the cap", args: []string{"--grace-seconds", "86401"}, wantErr: "--grace-seconds must be at most 86400"},
		{name: "zero ttl", args: []string{"--ttl", "0s"}, wantErr: "--ttl must be at least 1s"},
		{name: "bad ttl", args: []string{"--ttl", "tomorrow"}, wantErr: "invalid --ttl"},
		{name: "json and print", args: []string{"--json", "--print"}, wantErr: "mutually exclusive"},
		{name: "unknown flag", args: []string{"--rotate"}, wantErr: "unknown flag"},
		{name: "two names", args: []string{"a", "b"}, wantErr: "unexpected argument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := captureStdoutE(t, func() error { return TokenRefresh(tc.args) })
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestTokenRefreshRequiresRefreshableCredential(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	clearProvisionEnv(t)

	_, err := captureStdoutE(t, func() error { return TokenRefresh(nil) })
	if err == nil || !strings.Contains(err.Error(), "needs an owner or fs_scoped credential") {
		t.Fatalf("error = %v, want the credential error", err)
	}
}

func TestTokenRefreshRejectsDelegatedContext(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg := &Config{Contexts: map[string]*Context{}}
	if _, err := ctxAdd(cfg, "agent", &Context{Type: PrincipalDelegated, Server: "http://example.invalid", Token: "jwt"}); err != nil {
		t.Fatal(err)
	}
	cfg.CurrentContext = "agent"
	if err := saveConfig(cfg); err != nil {
		t.Fatal(err)
	}
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	_, err := captureStdoutE(t, func() error { return TokenRefresh([]string{"agent"}) })
	if err == nil || !strings.Contains(err.Error(), "only owner and fs_scoped credentials can be refreshed") {
		t.Fatalf("error = %v, want the delegated rejection", err)
	}
}

func TestTokenRefreshSurfacesAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": "token is no longer valid"})
	}))
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, srv.URL)
	t.Setenv(EnvAPIKey, "owner-old")
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	_, err := captureStdoutE(t, func() error { return TokenRefresh(nil) })
	if err == nil {
		t.Fatal("error = nil, want the API error")
	}
	for _, want := range []string{"token refresh failed", "token is no longer valid"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want it to contain %q", err, want)
		}
	}
}

func TestTokenRefreshHelpDocumentsGrace(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	stdout, err := captureStdoutE(t, func() error { return TokenRefresh([]string{"--help"}) })
	if err != nil {
		t.Fatalf("TokenRefresh --help: %v", err)
	}
	for _, want := range []string{
		"usage: drive9 token refresh",
		"--grace DURATION",
		"--grace-seconds N",
		"--ttl DURATION",
		"--print",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("help missing %q:\n%s", want, stdout)
		}
	}
}
