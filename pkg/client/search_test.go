//go:build !integration

package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
)

func TestGrepCtxAndFindCtx(t *testing.T) {
	var (
		mu           sync.Mutex
		lastRawQuery string
		failStatus   bool
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastRawQuery = r.URL.RawQuery
		shouldFail := failStatus
		mu.Unlock()
		if shouldFail {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "bad search query"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]SearchResult{
			{Path: "/docs/a.md", Name: "a.md", SizeBytes: 42},
		})
	}))
	t.Cleanup(ts.Close)

	c := New(ts.URL, "placeholder-key")

	grepOut, err := c.GrepCtx(context.Background(), "hello world", "/docs", 15)
	if err != nil {
		t.Fatalf("GrepCtx: %v", err)
	}
	if len(grepOut) != 1 || grepOut[0].Path != "/docs/a.md" {
		t.Fatalf("GrepCtx results = %+v", grepOut)
	}
	mu.Lock()
	gotGrepQuery := lastRawQuery
	mu.Unlock()
	if gotGrepQuery != "grep=hello+world&limit=15" {
		t.Errorf("GrepCtx rawQuery = %q, want grep=hello+world&limit=15", gotGrepQuery)
	}

	callerParams := url.Values{"name": {"*.md"}}
	findOut, err := c.FindCtx(context.Background(), "/docs", callerParams)
	if err != nil {
		t.Fatalf("FindCtx: %v", err)
	}
	if len(findOut) != 1 || findOut[0].Name != "a.md" {
		t.Fatalf("FindCtx results = %+v", findOut)
	}
	if callerParams.Has("find") {
		t.Fatalf("FindCtx mutated caller url.Values: %+v", callerParams)
	}
	mu.Lock()
	gotFindQuery := lastRawQuery
	failStatus = true
	mu.Unlock()
	if gotFindQuery != "find=&name=%2A.md" {
		t.Errorf("FindCtx rawQuery = %q, want find=&name=%%2A.md", gotFindQuery)
	}

	if _, err := c.GrepCtx(context.Background(), "bad", "/", 0); err == nil {
		t.Fatal("expected GrepCtx HTTP 400 error")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.FindCtx(ctx, "/", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled FindCtx err = %v, want context.Canceled", err)
	}
}
