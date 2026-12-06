//go:build !integration

package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestGrepCtxAndFindCtx(t *testing.T) {
	var lastRawQuery string
	var failStatus bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastRawQuery = r.URL.RawQuery
		if failStatus {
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
	if lastRawQuery != "grep=hello+world&limit=15" {
		t.Errorf("GrepCtx rawQuery = %q, want grep=hello+world&limit=15", lastRawQuery)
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
	if lastRawQuery != "find=&name=%2A.md" {
		t.Errorf("FindCtx rawQuery = %q, want find=&name=%%2A.md", lastRawQuery)
	}

	failStatus = true
	if _, err := c.GrepCtx(context.Background(), "bad", "/", 0); err == nil {
		t.Fatal("expected GrepCtx HTTP 400 error")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.FindCtx(ctx, "/", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled FindCtx err = %v, want context.Canceled", err)
	}
}
