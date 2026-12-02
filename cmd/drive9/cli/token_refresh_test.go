package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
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
		{name: "grace under a second", args: []string{"--grace", "500ms"}, wantErr: "--grace must be at least 1s"},
		{name: "empty grace", args: []string{"--grace", ""}, wantErr: "--grace must not be empty"},
		{name: "blank grace", args: []string{"--grace", "   "}, wantErr: "--grace must not be empty"},
		{name: "empty grace seconds", args: []string{"--grace-seconds", ""}, wantErr: "--grace-seconds must not be empty"},
		{name: "empty ttl", args: []string{"--ttl", ""}, wantErr: "--ttl must not be empty"},
		{name: "grace plus empty grace-seconds", args: []string{"--grace", "1h", "--grace-seconds", ""}, wantErr: "not both"},
		{name: "bearer in argv", args: []string{"dat9_secret"}, wantErr: "refusing a token secret in argv"},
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

func TestTokenRefreshPrintsTheTokenWhenTheContextCannotBeSaved(t *testing.T) {
	srv := refreshTokenTestServer(t, nil)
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

	// A config the process can read but not rewrite is exactly the failure the
	// command has to survive: the server has already rotated by then. root ignores
	// the mode, so there is nothing to pin there.
	if os.Geteuid() == 0 {
		t.Skip("root can rewrite a 0400 file")
	}
	if err := os.Chmod(configPath(), 0o400); err != nil {
		t.Fatalf("chmod config: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(configPath(), 0o600) })

	stdout, err := captureStdoutE(t, func() error { return TokenRefresh([]string{"--grace", "1h"}) })
	if err == nil {
		t.Fatal("error = nil, want the save failure")
	}
	if !strings.Contains(err.Error(), "could not be saved") || !strings.Contains(err.Error(), "server-side rotation is committed") {
		t.Fatalf("error = %q, want the save-failure summary", err)
	}
	// The replacement must still reach the caller, and only a saved context
	// claims to have been updated.
	if !strings.Contains(stdout, "token=dat9_new") {
		t.Fatalf("stdout = %q, want the replacement token", stdout)
	}
	if strings.Contains(stdout, "context=owner") {
		t.Fatalf("stdout = %q, want no context line when the save failed", stdout)
	}
	if got := loadConfig().Contexts["owner"]; got == nil || got.APIKey != "owner-old" {
		t.Fatalf("context = %+v, want the unchanged old credential", got)
	}
}

// TestTokenRefreshNamedContextUsesItsOwnServer pins the credential-routing rule: a
// named context that inherits its server must take it from DRIVE9_SERVER, never
// from whichever context happens to be active.
func TestTokenRefreshNamedContextUsesItsOwnServer(t *testing.T) {
	var decoyHits int32
	decoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&decoyHits, 1)
		http.Error(w, "decoy", http.StatusTeapot)
	}))
	defer decoy.Close()

	var gotAuth string
	realSrv := refreshTokenTestServer(t, func(r *http.Request) { gotAuth = r.Header.Get("Authorization") })
	defer realSrv.Close()

	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, realSrv.URL)
	cfg := &Config{Contexts: map[string]*Context{}}
	if _, err := ctxAdd(cfg, "decoy", &Context{Type: PrincipalOwner, Server: decoy.URL, APIKey: "decoy-key"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ctxAdd(cfg, "ci", &Context{Type: PrincipalOwner, APIKey: "ci-key"}); err != nil {
		t.Fatal(err)
	}
	cfg.CurrentContext = "decoy"
	if err := saveConfig(cfg); err != nil {
		t.Fatal(err)
	}
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	stdout, err := captureStdoutE(t, func() error { return TokenRefresh([]string{"ci", "--grace", "1h"}) })
	if err != nil {
		t.Fatalf("TokenRefresh: %v", err)
	}
	if got := atomic.LoadInt32(&decoyHits); got != 0 {
		t.Fatalf("active context server received %d requests; the named context's secret must not go there", got)
	}
	if gotAuth != "Bearer ci-key" {
		t.Fatalf("Authorization = %q, want the named context's bearer", gotAuth)
	}
	if !strings.Contains(stdout, "context=ci") {
		t.Fatalf("stdout = %q, want the named context note", stdout)
	}
}

func TestTokenRefreshReportsAStdoutFailureAfterRotating(t *testing.T) {
	srv := refreshTokenTestServer(t, nil)
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, srv.URL)
	t.Setenv(EnvAPIKey, "owner-old")
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	closed, err := os.CreateTemp(t.TempDir(), "closed-stdout")
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	orig := os.Stdout
	os.Stdout = closed
	t.Cleanup(func() { os.Stdout = orig })

	err = TokenRefresh([]string{"--print"})
	if err == nil {
		t.Fatal("error = nil, want the stdout write failure")
	}
	if !strings.Contains(err.Error(), "writing the replacement token to stdout failed") {
		t.Fatalf("error = %q, want the write failure", err)
	}
	// The documented pipeline redirects stdout to a file; an empty or truncated
	// secret file must not exit 0.
	if strings.Contains(err.Error(), "dat9_new") {
		t.Fatalf("error = %q, must not echo the token", err)
	}
}

func TestTokenRefreshDoesNotRewriteAReplacedContext(t *testing.T) {
	const otherServer = "http://other.invalid"
	replaced := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/tokens/refresh" {
			http.NotFound(w, r)
			return
		}
		// Another drive9 process removes the context and adds a new one under the
		// same name while the rotation is in flight.
		if err := os.Remove(configPath()); err != nil {
			t.Errorf("remove config: %v", err)
		}
		cfg := &Config{Server: otherServer, Contexts: map[string]*Context{}}
		if _, err := ctxAdd(cfg, "owner", &Context{Type: PrincipalOwner, Server: otherServer, APIKey: "someone-elses-key"}); err != nil {
			t.Errorf("ctxAdd replacement: %v", err)
		}
		if err := saveConfig(cfg); err != nil {
			t.Errorf("save replacement config: %v", err)
		}
		close(replaced)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"token":"dat9_new","scope_kind":"owner","expires_at":"2026-12-03T00:00:00Z","grace_seconds":0}`))
	}))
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

	_, err := captureStdoutE(t, func() error { return TokenRefresh(nil) })
	<-replaced
	if err == nil || !strings.Contains(err.Error(), "changed while the token was being rotated") {
		t.Fatalf("error = %v, want the replaced-context rejection", err)
	}
	if got := loadConfig().Contexts["owner"]; got == nil || got.APIKey != "someone-elses-key" {
		t.Fatalf("context = %+v, want the replacement left untouched", got)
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
