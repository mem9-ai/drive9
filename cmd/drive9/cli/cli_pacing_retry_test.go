package cli

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// TestCLICommandsWaitOutAPacingRefusal proves the wiring, not just the client:
// the client NewFromEnv builds opts into the bounded pacing retry, so a one-shot
// command survives a transient admission refusal instead of failing.
func TestCLICommandsWaitOutAPacingRefusal(t *testing.T) {
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/fs/retry.txt" {
			http.NotFound(w, r)
			return
		}
		if hits.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"read budget exhausted; retry after 1s","code":"rate_limited"}`))
			return
		}
		_, _ = w.Write([]byte("payload"))
	}))
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, srv.URL)
	t.Setenv(EnvAPIKey, "owner-key")

	out, err := captureStdoutE(t, func() error {
		return Cat(NewFromEnv(), []string{":/retry.txt"})
	})
	if err != nil {
		t.Fatalf("Cat: %v", err)
	}
	if out != "payload" {
		t.Fatalf("stdout = %q, want the file body", out)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("requests = %d, want 2 (one refusal plus one retry)", got)
	}
}

// TestCLICommandReportsThePacingHintWhenRetriesRunOut keeps the failure path
// honest: the surface the user sees is the server's own message, which already
// names the wait.
func TestCLICommandReportsThePacingHintWhenRetriesRunOut(t *testing.T) {
	resetCredentialCacheForTest()
	t.Cleanup(resetCredentialCacheForTest)

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Retry-After", "0")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"read budget exhausted; retry after 3s","code":"rate_limited"}`))
	}))
	defer srv.Close()

	t.Setenv("HOME", t.TempDir())
	t.Setenv(EnvServer, srv.URL)
	t.Setenv(EnvAPIKey, "owner-key")

	_, err := captureStdoutE(t, func() error {
		return Cat(NewFromEnv(), []string{":/retry.txt"})
	})
	if err == nil {
		t.Fatal("error = nil, want the exhausted refusal")
	}
	if !strings.Contains(err.Error(), "read budget exhausted; retry after 3s") {
		t.Fatalf("error = %q, want the server's pacing message", err)
	}
	if got := hits.Load(); got != 3 {
		t.Fatalf("requests = %d, want 3 (the request plus two retries)", got)
	}
}
