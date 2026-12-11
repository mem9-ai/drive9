package writeback

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestReleaseTimeoutScalesForConcurrentLargeUploads(t *testing.T) {
	cases := []struct {
		name string
		size int64
		want time.Duration
	}{
		{"negative", -1, 60 * time.Second},
		{"zero", 0, 60 * time.Second},
		{"small_40kb", 40 << 10, 60 * time.Second},
		{"ten_mib", 10 << 20, 70 * time.Second},
		{"two_hundred_mib", 200 << 20, 260 * time.Second},
		{"cap_at_15m", 2 << 30, 15 * time.Minute},
		{"max_int64_no_overflow", math.MaxInt64, 15 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := releaseTimeout(tc.size); got != tc.want {
				t.Fatalf("releaseTimeout(%d) = %v, want %v", tc.size, got, tc.want)
			}
		})
	}
}

func TestCloseSyncFlushMapsHTTPStatusErrors(t *testing.T) {
	cases := []struct {
		name   string
		code   int
		body   string
		wantSt gofuse.Status
	}{
		{"503_to_eagain", http.StatusServiceUnavailable, `{"error":"unavailable"}`, gofuse.Status(syscall.EAGAIN)},
		{"429_to_eagain", http.StatusTooManyRequests, `{"error":"rate limited"}`, gofuse.Status(syscall.EAGAIN)},
		{"413_to_efbig", http.StatusRequestEntityTooLarge, `{"error":"too large"}`, gofuse.Status(syscall.EFBIG)},
		{"403_to_eacces", http.StatusForbidden, `{"error":"forbidden"}`, gofuse.EACCES},
		{"409_revision_conflict_to_eio", http.StatusConflict, `{"error":"revision conflict: base path exists"}`, gofuse.EIO},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodHead:
					http.NotFound(w, r)
				case http.MethodPut:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.code)
					_, _ = io.WriteString(w, tc.body)
				default:
					http.NotFound(w, r)
				}
			}))
			defer ts.Close()

			cl := client.New(ts.URL, "")
			cl.SetSmallFileThresholdForTests(1 << 20)
			wbCache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			wb, err := New(Options{
				Policy:     PolicyCloseSync,
				Client:     cl,
				WriteCache: wbCache,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := wb.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = wb.Stop(context.Background()) }()

			terminal, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			ch, err := fs.NewChain(wb, terminal)
			if err != nil {
				t.Fatal(err)
			}

			ctx := context.Background()
			res, err := ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/sample.mp3",
				Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC),
				Mode:  0o644,
			})
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			if err := res.Handle.Write(ctx, 0, []byte("audio-bytes")); err != nil {
				t.Fatalf("write: %v", err)
			}
			flushErr := res.Handle.Flush(ctx)
			if got := fs.StatusOf(flushErr); got != tc.wantSt {
				t.Fatalf("Flush status = %v (err=%v), want %v", got, flushErr, tc.wantSt)
			}
			_ = res.Handle.Release(ctx)
		})
	}
}

func TestCloseSyncFlushConflictDoesNotRePutOrStrandOnRelease(t *testing.T) {
	var (
		mu       sync.Mutex
		rev      int64 = 1
		data           = []byte("foreign-v1")
		putCount int
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodHead:
			// Simulate initial create seeing a stale 404 before a foreign writer
			// created the file, then returning the live rev after the first conflict.
			if putCount == 0 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("X-Dat9-IsDir", "false")
			w.Header().Set("X-Dat9-Revision", strconv.FormatInt(rev, 10))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			w.Header().Set("X-Dat9-Revision", strconv.FormatInt(rev, 10))
			_, _ = w.Write(data)
		case http.MethodPut:
			putCount++
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			exp, err := strconv.ParseInt(r.Header.Get("X-Dat9-Expected-Revision"), 10, 64)
			if err != nil {
				exp = -1
			}
			if exp == 0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":"revision conflict: base path exists"}`)
				return
			}
			if exp > 0 && exp != rev {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":"revision conflict: base revision changed"}`)
				return
			}
			data = append(data[:0], body...)
			rev++
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]int64{"revision": rev})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	cl.SetSmallFileThresholdForTests(1 << 20)
	wbCache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{
		Policy:     PolicyCloseSync,
		Client:     cl,
		WriteCache: wbCache,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wb.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wb.Stop(context.Background()) }()

	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/51.mp3",
		Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("attempt-1")); err != nil {
		t.Fatalf("write: %v", err)
	}
	flushErr := res.Handle.Flush(ctx)
	if got := fs.StatusOf(flushErr); got != gofuse.EIO {
		t.Fatalf("Flush status = %v (err=%v), want EIO", got, flushErr)
	}
	if wbCache.HasMeta("/51.mp3") {
		t.Fatal("rejected close-sync conflict left stale .meta stranded in wbCache")
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release after conflict: %v", err)
	}
	wb.uploader.WaitPath("/51.mp3")

	mu.Lock()
	putsAfterRelease := putCount
	mu.Unlock()
	if putsAfterRelease != 1 {
		t.Fatalf("PUT count after failed Flush + Release = %d, want 1 (no duplicate 409 re-PUT)", putsAfterRelease)
	}

	// Retry open(O_TRUNC) + write + close must succeed cleanly without tripping
	// over any stranded wbCache conflict entry.
	retryRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/51.mp3",
		Flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC),
	})
	if err != nil {
		t.Fatalf("retry open: %v", err)
	}
	if err := retryRes.Handle.Write(ctx, 0, []byte("retry-ok")); err != nil {
		t.Fatalf("retry write: %v", err)
	}
	if err := retryRes.Handle.Flush(ctx); err != nil {
		t.Fatalf("retry Flush: %v", err)
	}
	if err := retryRes.Handle.Release(ctx); err != nil {
		t.Fatalf("retry Release: %v", err)
	}

	mu.Lock()
	gotData := string(data)
	gotRev := rev
	mu.Unlock()
	if gotData != "retry-ok" || gotRev != 2 {
		t.Fatalf("final server state = (%q, rev=%d), want (%q, rev=2)", gotData, gotRev, "retry-ok")
	}
}

func TestCommitQueueDoesNotStarveWorkersOnHotPath(t *testing.T) {
	hotFirstStarted := make(chan struct{})
	releaseHotFirst := make(chan struct{})
	unrelatedDone := make(chan struct{})

	var (
		mu          sync.Mutex
		hotSeq      []string
		hotStarted  atomic.Bool
		unrelatedOK atomic.Bool
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/hot.log"):
			if hotStarted.CompareAndSwap(false, true) {
				close(hotFirstStarted)
				<-releaseHotFirst
			}
			mu.Lock()
			hotSeq = append(hotSeq, string(body))
			rev := int64(len(hotSeq))
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]int64{"revision": rev})
		case strings.HasSuffix(r.URL.Path, "/unrelated.txt"):
			unrelatedOK.Store(true)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]int64{"revision": 1})
			select {
			case <-unrelatedDone:
			default:
				close(unrelatedDone)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	cl.SetSmallFileThresholdForTests(1 << 20)
	shadow, err := staging.NewShadowStoreWithQuota(t.TempDir(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer shadow.Close()
	pending, err := staging.NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Only 2 workers: enqueue 6 entries on /hot.log so the old blocking
	// beginInFlight loop would pin all workers on /hot.log and starve /unrelated.txt.
	cq := NewCommitQueue(cl, shadow, pending, nil, 2, 32)
	defer cq.DrainAll()

	enqueue := func(path, payload string, kind staging.PendingKind, baseRev int64) {
		t.Helper()
		if err := shadow.WriteFull(path, []byte(payload), baseRev); err != nil {
			t.Fatal(err)
		}
		gen, err := pending.PutWithBaseRev(path, int64(len(payload)), kind, baseRev)
		if err != nil {
			t.Fatal(err)
		}
		entry := &CommitEntry{
			Path:            path,
			Size:            int64(len(payload)),
			Kind:            kind,
			BaseRev:         baseRev,
			ShadowGen:       shadow.ActiveGeneration(path),
			PendingIndexGen: gen,
		}
		if err := cq.Enqueue(entry); err != nil {
			t.Fatal(err)
		}
	}

	enqueue("/hot.log", "h1", staging.PendingNew, 0)
	select {
	case <-hotFirstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first /hot.log upload did not start")
	}

	for i := 2; i <= 6; i++ {
		enqueue("/hot.log", "h"+strconv.Itoa(i), staging.PendingOverwrite, int64(i-1))
	}
	enqueue("/unrelated.txt", "cold", staging.PendingNew, 0)

	// /unrelated.txt must complete while /hot.log #1 is still blocked.
	select {
	case <-unrelatedDone:
	case <-time.After(3 * time.Second):
		close(releaseHotFirst)
		t.Fatal("CommitQueue workers starved on /hot.log; /unrelated.txt did not make progress")
	}
	if !unrelatedOK.Load() {
		t.Fatal("/unrelated.txt did not succeed")
	}

	close(releaseHotFirst)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cq.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle after releasing /hot.log: %v", err)
	}

	mu.Lock()
	gotHot := append([]string(nil), hotSeq...)
	mu.Unlock()
	if len(gotHot) == 0 || gotHot[0] != "h1" {
		t.Fatalf("/hot.log commits = %v, want first entry h1", gotHot)
	}
}

func TestCommitInlineAllowsConcurrentDistinctPaths(t *testing.T) {
	b := testbackend.NewBackend()
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var slowOnce sync.Once

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/slow.bin") {
			slowOnce.Do(func() {
				close(slowStarted)
				<-releaseSlow
			})
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	cl.SetSmallFileThresholdForTests(1 << 20)
	wb, err := New(Options{Policy: PolicyCloseSync, Client: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	slowH := open(t, ch, "/slow.bin")
	if err := slowH.Write(ctx, 0, []byte("slow-data")); err != nil {
		t.Fatal(err)
	}
	slowDone := make(chan error, 1)
	go func() {
		slowDone <- slowH.Flush(ctx)
	}()

	select {
	case <-slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("/slow.bin PUT did not start")
	}

	fastH := open(t, ch, "/fast.bin")
	if err := fastH.Write(ctx, 0, []byte("fast-data")); err != nil {
		t.Fatal(err)
	}
	fastDone := make(chan error, 1)
	go func() {
		fastDone <- fastH.Flush(ctx)
	}()

	select {
	case err := <-fastDone:
		if err != nil {
			close(releaseSlow)
			t.Fatalf("/fast.bin Flush failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		close(releaseSlow)
		t.Fatal("/fast.bin Flush was blocked by /slow.bin inline commit")
	}

	close(releaseSlow)
	if err := <-slowDone; err != nil {
		t.Fatalf("/slow.bin Flush failed: %v", err)
	}
	_ = fastH.Release(ctx)
	_ = slowH.Release(ctx)
}

func TestFsyncMapsWriteCacheHTTPStatusErrors(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			http.NotFound(w, r)
		case http.MethodPut:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":"rate limited"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	cl.SetSmallFileThresholdForTests(1 << 20)
	wbCache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{
		Policy:     PolicyWriteBack,
		Client:     cl,
		WriteCache: wbCache,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wb.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wb.Stop(context.Background()) }()

	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/fsync-429.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	// Stage into wbCache via Flush (PolicyWriteBack keeps it local), then Sync
	// uploads synchronously via uploadSyncWithMetadata.
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	syncErr := res.Handle.Sync(ctx)
	if got := fs.StatusOf(syncErr); got != gofuse.Status(syscall.EAGAIN) {
		t.Fatalf("Sync status = %v (err=%v), want EAGAIN", got, syncErr)
	}
	_ = res.Handle.Release(ctx)
}
