package writeback

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
)

func TestAsyncNamespacePublicationRetry(t *testing.T) {
	old := publishedReadOnlyRetryDelay
	publishedReadOnlyRetryDelay = 20 * time.Millisecond
	t.Cleanup(func() { publishedReadOnlyRetryDelay = old })
	for _, tc := range []struct {
		name string
		want []string
	}{
		{"shared mkdir", []string{"mkdir"}},
		{"shared unlink", []string{"file"}},
		{"shared rmdir", []string{"dir"}},
		{"direct mkdir", []string{"mkdir", "mkdir"}},
		{"direct rmdir", []string{"dir", "dir"}},
		{"delete before recreate", []string{"file", "file", "mkdir"}},
		{"chmod only", []string{"mkdir", "chmod", "chmod"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes atomic.Int32
			var active, confirmed, refused atomic.Bool
			outage := make(chan struct{})
			var mu sync.Mutex
			var ops []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/status" {
					n := probes.Add(1)
					switch {
					case active.Load():
						confirmed.Store(true)
						_, _ = fmt.Fprint(w, `{"status":"active"}`)
					case n == 1:
						_, _ = fmt.Fprint(w, `{"status":"publishing"}`)
					default:
						if n == 2 {
							close(outage)
						}
						w.WriteHeader(503)
					}
					return
				}
				op := r.URL.Query().Get("kind")
				if r.URL.Query().Has("mkdir") {
					op = "mkdir"
				}
				if r.URL.Query().Has("chmod") {
					op = "chmod"
				}
				mu.Lock()
				ops = append(ops, op)
				n := len(ops)
				mu.Unlock()
				if op == "mkdir" && tc.name == "chmod only" {
					w.WriteHeader(409)
					_, _ = fmt.Fprint(w, `{"error":"conflict"}`)
					return
				}
				if !confirmed.Load() {
					if refused.Swap(true) || probes.Load() != 0 || n > len(tc.want)-1 {
						t.Errorf("premature mutation %q", op)
					}
					w.WriteHeader(403)
					_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
					return
				}
				w.WriteHeader(200)
			}))
			defer srv.Close()
			wb, err := New(Options{Policy: PolicyWriteBack, Exclusive: true, Client: client.New(srv.URL, "test"), WriteCacheDir: t.TempDir(), WriteCacheFreeRatio: -1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = wb.Stop(context.Background()) }()
			q := wb.asyncNS
			if len(tc.want) == 1 {
				wb.uploader.refusal.note(&client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY"}, nil)
			}
			const p = "/target"
			dc := dircache.New(time.Hour)
			wb.SetNamespaceCache(dc)
			remote := func(context.Context, *fs.Op) (fs.Result, error) {
				return fs.Result{}, errors.New("unexpected synchronous fallback")
			}
			switch tc.name {
			case "shared mkdir", "direct mkdir", "chmod only":
				dc.MarkNegative("/", "target")
				_, err = wb.Do(t.Context(), &fs.Op{Kind: fs.OpMkdir, Path: p, Mode: 0700}, remote)
			case "shared rmdir", "direct rmdir":
				// Only a known-empty directory qualifies for asynchronous rmdir.
				dc.Put(p, nil)
				_, err = wb.Do(t.Context(), &fs.Op{Kind: fs.OpRmdir, Path: p}, remote)
			default:
				_, err = wb.Do(t.Context(), &fs.Op{Kind: fs.OpUnlink, Path: p}, remote)
			}
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-outage:
			case <-time.After(2 * time.Second):
				t.Fatal("missing retry status probe")
			}
			if tc.name == "delete before recreate" {
				if _, err := wb.Do(t.Context(), &fs.Op{Kind: fs.OpMkdir, Path: p, Mode: 0700}, remote); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
			defer cancel()
			if err := q.WaitPath(ctx, p); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("blocked WaitPath: %v", err)
			}
			wantPending := 1
			if tc.name == "delete before recreate" {
				wantPending++
			}
			if err := wb.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("blocked drain = %v", err)
			}
			if q.PendingCount() != wantPending || q.FailedCount() != 0 {
				t.Fatalf("pending=%d failed=%d", q.PendingCount(), q.FailedCount())
			}
			if tc.name == "shared unlink" || tc.name == "shared rmdir" || tc.name == "direct rmdir" {
				if !q.IsTombstoned(p) {
					t.Fatal("lost tombstone")
				}
			} else if mode, ok := q.IsPendingDir(p); !ok || mode != 0700 {
				t.Fatalf("pending mode=%o found=%v", mode, ok)
			}
			active.Store(true)
			drain, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			if err := wb.Drain(drain); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if !confirmed.Load() || refused.Load() != (len(tc.want) > 1) {
				t.Fatalf("active confirmed=%v direct refusal=%v", confirmed.Load(), refused.Load())
			}
			if !slices.Equal(ops, tc.want) {
				t.Fatalf("mutations %v, want %v", ops, tc.want)
			}
			if _, ok := q.IsPendingDir(p); ok || q.IsTombstoned(p) || q.PendingCount() != 0 || q.FailedCount() != 0 {
				t.Fatal("work left after recovery")
			}
			t.Logf("status=%d operations=%v", probes.Load(), ops)
		})
	}
}

func TestAsyncNamespacePublicationExit(t *testing.T) {
	for _, exit := range []string{"published", "Stop", "Abandon", "writeback Stop"} {
		t.Run(exit, func(t *testing.T) {
			entered := make(chan struct{})
			var probes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/status" {
					t.Errorf("unexpected mutation: %s", r.URL)
					w.WriteHeader(500)
					return
				}
				if probes.Add(1) == 1 {
					close(entered)
				}
				switch exit {
				case "published":
					_, _ = fmt.Fprint(w, `{"status":"published"}`)
				case "Abandon", "writeback Stop":
					<-r.Context().Done()
				default:
					w.WriteHeader(503)
				}
			}))
			defer srv.Close()
			q := newAsyncNamespaceQueue(client.New(srv.URL, "test"), "/", 2, nil)
			defer q.Abandon()
			q.refusal.note(&client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY"}, nil)
			if err := q.EnqueueDelete("/delete"); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("no status probe")
			}
			done := make(chan error, 1)
			go func() {
				switch exit {
				case "published":
					done <- q.WaitIdle(t.Context())
				case "Stop":
					q.Stop()
					done <- q.TerminalError()
				case "Abandon":
					q.Abandon()
					done <- nil
				case "writeback Stop":
					done <- (&Writeback{asyncNS: q}).Stop(context.Background())
				}
			}()
			select {
			case err := <-done:
				if exit != "Abandon" && !isFSReadOnlyError(err) {
					t.Fatalf("terminal refusal lost: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("worker did not exit publication wait")
			}
			if q.PendingCount() != 0 || probes.Load() != 1 {
				t.Fatalf("pending=%d probes=%d", q.PendingCount(), probes.Load())
			}
		})
	}
}
