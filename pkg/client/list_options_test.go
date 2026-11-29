//go:build !integration

package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// queryLog records the raw queries the client sent. The handlers run on the
// server's goroutines, so every access is behind a mutex.
type queryLog struct {
	mu      sync.Mutex
	queries []string
}

func (l *queryLog) add(query string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.queries = append(l.queries, query)
}

func (l *queryLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.queries...)
}

func TestListWithOptionsCtxAcceptsCompleteBoundedResponse(t *testing.T) {
	body := `{"entries":[{"name":"a","size":1,"revision":2}]}`
	server := newListResponseServer(t, body)
	defer server.Close()

	result, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{
		MaxResponseBytes: int64(len(body)),
	})
	if err != nil {
		t.Fatalf("ListWithOptionsCtx error = %v", err)
	}
	if result.ResponseBytes != int64(len(body)) {
		t.Fatalf("response bytes = %d, want %d", result.ResponseBytes, len(body))
	}
	if len(result.Entries) != 1 || result.Entries[0].Name != "a" {
		t.Fatalf("entries = %+v, want a", result.Entries)
	}
}

func TestListWithOptionsCtxRejectsOversizedResponse(t *testing.T) {
	body := `{"entries":[{"name":"oversized","size":1}]}`
	server := newListResponseServer(t, body)
	defer server.Close()

	_, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{
		MaxResponseBytes: int64(len(body) - 1),
	})
	if !errors.Is(err, ErrListResponseTooLarge) {
		t.Fatalf("ListWithOptionsCtx error = %v, want ErrListResponseTooLarge", err)
	}
}

func TestListWithOptionsCtxRejectsTruncatedResponse(t *testing.T) {
	body := `{"entries":[{"name":"broken"}`
	server := newListResponseServer(t, body)
	defer server.Close()

	_, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{
		MaxResponseBytes: 1024,
	})
	if err == nil || errors.Is(err, ErrListResponseTooLarge) {
		t.Fatalf("ListWithOptionsCtx error = %v, want non-size decode error", err)
	}
}

func TestListWithOptionsCtxBoundsErrorResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(strings.Repeat("x", 2048)))
	}))
	defer server.Close()

	_, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{MaxResponseBytes: 1024})
	if !errors.Is(err, ErrListResponseTooLarge) {
		t.Fatalf("ListWithOptionsCtx error = %v, want ErrListResponseTooLarge", err)
	}
}

// TestListWithOptionsCtxBoundsEachPage pins the MaxResponseBytes contract: it
// bounds one response, so a walk whose pages each fit still completes even when
// together they exceed the bound, and a refused 413 body does not eat into the
// budget of the pages that follow.
func TestListWithOptionsCtxBoundsEachPage(t *testing.T) {
	// Every body below fits the bound on its own; the walk's three responses
	// together do not.
	const (
		pageBound = 64
		refusal   = `{"error":"x"}`
		firstPage = `{"entries":[{"name":"a"}],"next":"a"}`
		lastPage  = `{"entries":[{"name":"b"}]}`
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		query := request.URL.Query()
		if query.Get("limit") == "" {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(refusal))
			return
		}
		if query.Get("after") == "" {
			_, _ = w.Write([]byte(firstPage))
			return
		}
		_, _ = w.Write([]byte(lastPage))
	}))
	defer server.Close()

	result, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{MaxResponseBytes: pageBound})
	if err != nil {
		t.Fatalf("ListWithOptionsCtx error = %v, want a completed walk", err)
	}
	if len(result.Entries) != 2 || result.Entries[0].Name != "a" || result.Entries[1].Name != "b" {
		t.Fatalf("entries = %+v, want a,b", result.Entries)
	}
	if want := int64(len(refusal) + len(firstPage) + len(lastPage)); result.ResponseBytes != want {
		t.Fatalf("ResponseBytes = %d, want %d (refusal and both pages)", result.ResponseBytes, want)
	}
}

func TestListCtxKeepsUnboundedForegroundBehavior(t *testing.T) {
	body := `{"entries":[{"name":"` + strings.Repeat("x", 2048) + `"}]}`
	server := newListResponseServer(t, body)
	defer server.Close()

	entries, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if err != nil {
		t.Fatalf("ListCtx error = %v", err)
	}
	if len(entries) != 1 || len(entries[0].Name) != 2048 {
		t.Fatalf("entries = %+v, want one 2048-byte name", entries)
	}
}

func newListResponseServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.Path != "/v1/fs/dir" || request.URL.Query().Get("list") != "1" {
			t.Errorf("request = %s %s?%s, want GET /v1/fs/dir?list=1", request.Method, request.URL.Path, request.URL.RawQuery)
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
}

// TestListWithOptionsCtxWalksPagesAboveTheResponseBound pins the client half of
// the server's 413 contract: a server that refuses an unpaged listing of a large
// directory answers pages instead, and the client must still return the whole
// directory — the callers behind ListCtx (ls, readdir, WebDAV, recursive copy, the
// migration inventory) depend on a complete listing.
func TestListWithOptionsCtxWalksPagesAboveTheResponseBound(t *testing.T) {
	const pageLimit = 2
	all := []string{"a", "b", "c", "d", "e"}
	var log queryLog
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		log.add(request.URL.RawQuery)
		if request.URL.Path != "/v1/fs/dir" || query.Get("list") != "1" {
			t.Errorf("request = %s %s?%s, want a listing of /v1/fs/dir", request.Method, request.URL.Path, request.URL.RawQuery)
		}
		if query.Get("limit") == "" {
			// Bounded server: an unpaged listing of this directory is refused.
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(`{"error":"directory has more entries than one response carries"}`))
			return
		}
		if query.Get("limit") != strconv.Itoa(listPageSize) {
			t.Errorf("limit = %q, want %d", query.Get("limit"), listPageSize)
		}
		start := 0
		if after := query.Get("after"); after != "" {
			for i, name := range all {
				if name == after {
					start = i + 1
					break
				}
			}
		}
		end := start + pageLimit
		if end > len(all) {
			end = len(all)
		}
		body := map[string]any{"entries": []map[string]any{}}
		entries := body["entries"].([]map[string]any)
		for _, name := range all[start:end] {
			entries = append(entries, map[string]any{"name": name})
		}
		body["entries"] = entries
		if end < len(all) {
			body["next"] = all[end-1]
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}))
	defer server.Close()

	result, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if err != nil {
		t.Fatalf("ListCtx error = %v", err)
	}
	got := make([]string, 0, len(result))
	for _, entry := range result {
		got = append(got, entry.Name)
	}
	if strings.Join(got, ",") != strings.Join(all, ",") {
		t.Fatalf("entries = %v, want %v", got, all)
	}
	// One refused unpaged request, then one page per two entries (plus the final
	// short page): the walk must go bare first, ask for the full page size, and
	// carry each accepted cursor as ?after.
	want := []string{
		"list=1",
		"list=1&limit=10000",
		"list=1&limit=10000&after=b",
		"list=1&limit=10000&after=d",
	}
	if got := log.all(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("queries = %v, want %v", got, want)
	}
}

// TestListWithOptionsCtxStopsOnRepeatedCursor pins the walk against a server that
// keeps returning the same cursor, which would otherwise spin forever.
func TestListWithOptionsCtxStopsOnRepeatedCursor(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if requests.Add(1) > 5 {
			t.Errorf("walk did not stop after %d requests", requests.Load())
			w.WriteHeader(http.StatusTeapot)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"entries":[{"name":"a"}],"next":"a"}`))
	}))
	defer server.Close()

	_, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if err == nil || !strings.Contains(err.Error(), "repeated the cursor") {
		t.Fatalf("ListCtx error = %v, want a repeated-cursor error", err)
	}
}

// TestListWithOptionsCtxStopsOnCursorCycle pins the walk against a server whose
// cursors cycle a->b->a: no step repeats its own predecessor, so only keeping
// every accepted cursor ends the walk.
func TestListWithOptionsCtxStopsOnCursorCycle(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if requests.Add(1) > 5 {
			t.Errorf("walk did not stop after %d requests", requests.Load())
			w.WriteHeader(http.StatusTeapot)
			return
		}
		next := "a"
		if request.URL.Query().Get("after") == "a" {
			next = "b"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"entries":[{"name":"x"}],"next":%q}`, next)
	}))
	defer server.Close()

	_, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if err == nil || !strings.Contains(err.Error(), "repeated the cursor") {
		t.Fatalf("ListCtx error = %v, want a repeated-cursor error", err)
	}
}

// TestListWithOptionsCtxFollowsCursorFromABareResponse pins the forward-compatible
// arm: a server that answers the bare request with a page still gets walked.
func TestListWithOptionsCtxFollowsCursorFromABareResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if request.URL.Query().Get("after") == "" {
			_, _ = w.Write([]byte(`{"entries":[{"name":"a"}],"next":"a"}`))
			return
		}
		if request.URL.Query().Get("limit") == "" {
			t.Errorf("cursor sent without a limit: %s", request.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"entries":[{"name":"b"}]}`))
	}))
	defer server.Close()

	entries, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if err != nil {
		t.Fatalf("ListCtx error = %v", err)
	}
	if len(entries) != 2 || entries[0].Name != "a" || entries[1].Name != "b" {
		t.Fatalf("entries = %+v, want a,b", entries)
	}
}

// TestListWithOptionsCtxHonorsSinglePage pins the option on the filesystem arm:
// a caller that asks for one page gets the refusal plus one page, not the whole
// directory.
func TestListWithOptionsCtxHonorsSinglePage(t *testing.T) {
	var log queryLog
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		log.add(request.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		if request.URL.Query().Get("limit") == "" {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(`{"error":"x"}`))
			return
		}
		_, _ = w.Write([]byte(`{"entries":[{"name":"a"},{"name":"b"}],"next":"b"}`))
	}))
	defer server.Close()

	result, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{SinglePage: true})
	if err != nil {
		t.Fatalf("ListWithOptionsCtx error = %v", err)
	}
	if len(result.Entries) != 2 {
		t.Fatalf("entries = %+v, want the single page", result.Entries)
	}
	want := []string{"list=1", "list=1&limit=10000"}
	if got := log.all(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("queries = %v, want %v", got, want)
	}
}

// TestListWithOptionsCtxPageSizeFollowsLimit pins that a caller who wants few
// entries is not charged a full page for them.
func TestListWithOptionsCtxPageSizeFollowsLimit(t *testing.T) {
	var log queryLog
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		log.add(request.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		if request.URL.Query().Get("limit") == "" {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(`{"error":"x"}`))
			return
		}
		_, _ = w.Write([]byte(`{"entries":[{"name":"a"},{"name":"b"}],"next":"b"}`))
	}))
	defer server.Close()

	result, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{Limit: 1})
	if err != nil {
		t.Fatalf("ListWithOptionsCtx error = %v", err)
	}
	if len(result.Entries) != 1 || result.Entries[0].Name != "a" {
		t.Fatalf("entries = %+v, want just a", result.Entries)
	}
	want := []string{"list=1", "list=1&limit=1"}
	if got := log.all(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("queries = %v, want %v", got, want)
	}
}

// TestListWithOptionsCtxStopsWhenPagedRequestIsRefused pins the one retry: a
// server that also refuses the paged request ends the walk instead of being
// retried until the caller's deadline.
func TestListWithOptionsCtxStopsWhenPagedRequestIsRefused(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if requests.Add(1) > 3 {
			t.Errorf("walk retried %d times", requests.Load())
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_, _ = w.Write([]byte(`{"error":"directory has more entries than one response carries"}`))
	}))
	defer server.Close()

	_, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if !isListRefusal(err) {
		t.Fatalf("ListCtx error = %v, want the server's 413", err)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests = %d, want one refused bare request and one refused page", got)
	}
}

// TestListWithOptionsCtxEscapesCursor pins the cursor plumbing: a name with a
// slash must survive as one query value.
func TestListWithOptionsCtxEscapesCursor(t *testing.T) {
	var log queryLog
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		log.add(request.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		if request.URL.Query().Get("after") == "" {
			_, _ = w.Write([]byte(`{"entries":[],"next":"a/b"}`))
			return
		}
		_, _ = w.Write([]byte(`{"entries":[{"name":"a/b"}]}`))
	}))
	defer server.Close()

	entries, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if err != nil {
		t.Fatalf("ListCtx error = %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "a/b" {
		t.Fatalf("entries = %+v, want a/b", entries)
	}
	got := log.all()
	if want := "list=1&limit=10000&after=a%2Fb"; len(got) != 2 || got[1] != want {
		t.Fatalf("queries = %v, want a bare request then %q", got, want)
	}
}

// TestListWithOptionsCtxCountsRefusedBody pins ResponseBytes: the body of the
// refusal that starts a walk is part of what the walk consumed.
func TestListWithOptionsCtxCountsRefusedBody(t *testing.T) {
	const (
		refusal = `{"error":"directory has more entries than one response carries"}`
		page    = `{"entries":[{"name":"a"}]}`
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if request.URL.Query().Get("limit") == "" {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(refusal))
			return
		}
		_, _ = w.Write([]byte(page))
	}))
	defer server.Close()

	result, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{})
	if err != nil {
		t.Fatalf("ListWithOptionsCtx error = %v", err)
	}
	if want := int64(len(refusal) + len(page)); result.ResponseBytes != want {
		t.Fatalf("ResponseBytes = %d, want %d (refusal and page)", result.ResponseBytes, want)
	}
}

// TestListWithOptionsCtxDoesNotRetryOtherErrors pins the retry to 413: a 404 on
// the bare request costs exactly one request.
func TestListWithOptionsCtxDoesNotRetryOtherErrors(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"not found"}`))
	}))
	defer server.Close()

	_, err := New(server.URL, "").ListCtx(context.Background(), "/dir")
	if err == nil {
		t.Fatal("ListCtx error = nil, want the server's 404")
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("requests = %d, want exactly one", got)
	}
}

// TestListWithOptionsCtxCapsEachPageByRemainingLimit pins the page ask: a caller
// with Limit 3 and two entries in hand must not pay for a full second page.
func TestListWithOptionsCtxCapsEachPageByRemainingLimit(t *testing.T) {
	all := []string{"a", "b", "c"}
	var log queryLog
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		log.add(request.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		if query.Get("limit") == "" {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = w.Write([]byte(`{"error":"x"}`))
			return
		}
		start := 0
		if after := query.Get("after"); after != "" {
			for i, name := range all {
				if name == after {
					start = i + 1
					break
				}
			}
		}
		// The server answers at most two entries per page whatever the asked size,
		// so the walk reaches a page where one entry is still missing.
		end := start + 2
		if end > len(all) {
			end = len(all)
		}
		body := map[string]any{"entries": []map[string]any{}}
		entries := body["entries"].([]map[string]any)
		for _, name := range all[start:end] {
			entries = append(entries, map[string]any{"name": name})
		}
		body["entries"] = entries
		if end < len(all) {
			body["next"] = all[end-1]
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	defer server.Close()

	result, err := New(server.URL, "").ListWithOptionsCtx(context.Background(), "/dir", ListOptions{Limit: 3})
	if err != nil {
		t.Fatalf("ListWithOptionsCtx error = %v", err)
	}
	if len(result.Entries) != 3 || result.Entries[2].Name != "c" {
		t.Fatalf("entries = %+v, want a,b,c", result.Entries)
	}
	want := []string{"list=1", "list=1&limit=3", "list=1&limit=1&after=b"}
	if got := log.all(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("queries = %v, want %v", got, want)
	}
}
