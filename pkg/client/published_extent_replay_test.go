package client

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
)

// Captured from the FS published handleRead path on 2026-12-19 after
// view selection. This negative fixture does not exercise gateway auth.
func TestPublishedExtentRejectsRawPlanResponse(t *testing.T) {
	var wire struct {
		Headers http.Header
		Body    string
	}
	raw, err := os.ReadFile("testdata/published-extent-raw-plan.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Body != "abcdefgh" || wire.Headers.Get("Content-Range") != "bytes 0-7/8" {
		t.Fatal("unexpected captured range")
	}
	var served atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/published-fs/A/v1/fs/tool" ||
			r.Header.Get("Range") != "bytes=0-7" || r.Header.Get("X-Dat9-Extent-Read-Plan") != "1" {
			t.Errorf("unexpected plan request %s %s range=%q", r.Method, r.URL.Path, r.Header.Get("Range"))
		}
		for k, values := range wire.Headers {
			for _, value := range values {
				w.Header().Add(k, value)
			}
		}
		served.Store(true)
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, wire.Body)
	}))
	defer srv.Close()

	c, err := New(srv.URL, "consumer").WithPublishedFS("A")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	read, seed, err := c.OpenPublishedReadRange(ctx, "/tool", wire.Headers.Get("X-Dat9-Resource-ID"), 8, 8)
	if !served.Load() {
		t.Fatalf("open did not reach the captured response: %v", err)
	}
	if seed.Plan != nil || len(seed.Inline) != 0 || seed.Redirect != nil {
		t.Fatal("raw plan response populated the initial read cache")
	}
	if err != nil {
		t.Logf("open rejected invalid representation: %v", err)
		return
	}
	plan, planErr := read.GetExtentReadPlanBounded(ctx, 0, 7)
	n, readErr := read.ReadAt(ctx, make([]byte, 8), 0)
	t.Logf("plan error=%v, ReadAt n=%d err=%v", planErr, n, readErr)
	if plan != nil || planErr == nil || n != 0 || readErr == nil {
		t.Fatal("raw bytes must never satisfy a plan request")
	}
}
