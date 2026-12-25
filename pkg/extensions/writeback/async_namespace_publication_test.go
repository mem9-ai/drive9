package writeback

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestAsyncNamespaceReadOnlyRefusalIsTerminal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enqueue func(*asyncNamespaceQueue) error
	}{
		{"mkdir", func(q *asyncNamespaceQueue) error { return q.EnqueueMkdir("/target", 0o700) }},
		{"unlink", func(q *asyncNamespaceQueue) error { return q.EnqueueDelete("/target") }},
		{"rmdir", func(q *asyncNamespaceQueue) error { return q.EnqueueRmdir("/target") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mutations, statusGets, refused atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/status" {
					statusGets.Add(1)
					http.Error(w, "status probe must not run", http.StatusInternalServerError)
					return
				}
				mutations.Add(1)
				w.WriteHeader(http.StatusForbidden)
				_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
			}))
			defer srv.Close()

			q := newAsyncNamespaceQueue(client.New(srv.URL, "test"), "/", 2, nil)
			q.onReadOnly = func(error) { refused.Add(1) }
			defer q.Stop()
			if err := tc.enqueue(q); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := q.WaitIdle(ctx); !isFSReadOnlyError(err) {
				t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
			}
			if err := q.WaitPath(ctx, "/target"); !isFSReadOnlyError(err) {
				t.Fatalf("WaitPath = %v, want FS_READ_ONLY", err)
			}
			if mutations.Load() != 1 || statusGets.Load() != 0 || refused.Load() != 1 {
				t.Fatalf("mutations=%d status=%d refused=%d", mutations.Load(), statusGets.Load(), refused.Load())
			}
			if q.FailedCount() != 1 || q.PendingCount() != 0 {
				t.Fatalf("failed=%d pending=%d, want 1/0", q.FailedCount(), q.PendingCount())
			}

			if err := tc.enqueue(q); err != nil {
				t.Fatal(err)
			}
			if err := q.WaitIdle(ctx); !isFSReadOnlyError(err) {
				t.Fatalf("second WaitIdle = %v, want FS_READ_ONLY", err)
			}
			if mutations.Load() != 1 {
				t.Fatalf("retried remote mutation after refusal: %d", mutations.Load())
			}
		})
	}
}

func TestAsyncNamespaceChmodRefusalDoesNotReplayMkdir(t *testing.T) {
	var mutations, statusGets, refused atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			statusGets.Add(1)
			http.Error(w, "status probe must not run", http.StatusInternalServerError)
			return
		}
		mutations.Add(1)
		if r.URL.Query().Has("mkdir") {
			w.WriteHeader(http.StatusConflict)
			_, _ = fmt.Fprint(w, `{"error":"directory exists"}`)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
	}))
	defer srv.Close()

	q := newAsyncNamespaceQueue(client.New(srv.URL, "test"), "/", 2, nil)
	q.onReadOnly = func(error) { refused.Add(1) }
	defer q.Stop()
	if err := q.EnqueueMkdir("/target", 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := q.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
	}
	if mutations.Load() != 2 || statusGets.Load() != 0 || refused.Load() != 1 {
		t.Fatalf("mutations=%d status=%d refused=%d, want 2/0/1", mutations.Load(), statusGets.Load(), refused.Load())
	}
}

func TestAsyncNamespaceQueuedOpsStopAfterRefusal(t *testing.T) {
	var mutations, statusGets, refused atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			statusGets.Add(1)
			http.Error(w, "status probe must not run", http.StatusInternalServerError)
			return
		}
		mutations.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
	}))
	defer srv.Close()

	q := newAsyncNamespaceQueue(client.New(srv.URL, "test"), "/", 2, nil)
	q.onReadOnly = func(error) { refused.Add(1) }
	defer q.Stop()
	if err := q.EnqueueDelete("/target"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := q.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
	}
	if err := q.EnqueueMkdir("/other", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := q.WaitIdle(ctx); !isFSReadOnlyError(err) {
		t.Fatalf("second WaitIdle = %v, want FS_READ_ONLY", err)
	}
	if mutations.Load() != 1 || statusGets.Load() != 0 || refused.Load() != 1 || q.FailedCount() != 2 {
		t.Fatalf("mutations=%d status=%d refused=%d failed=%d", mutations.Load(), statusGets.Load(), refused.Load(), q.FailedCount())
	}
}
