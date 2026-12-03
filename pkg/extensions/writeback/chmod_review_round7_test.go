package writeback

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestQueueToCacheLineagePreservesAcceptedModeOnRestage(t *testing.T) {
	ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w, h := chmodTestHandle(t, ledger)
	h.isNew = false
	h.landed = true
	h.baseRev = 1
	cl, remote := chmodCommitClient(t)
	remote.Store(0o640)
	w.opts.Client = cl
	w.wbCache = cache
	w.queue = NewCommitQueue(cl, ledger.Shadow, ledger.Pending, nil, 1, 8)
	t.Cleanup(w.queue.DrainAll)

	// Stage and land through the queue track so the handle retains
	// supersededPendingSource == pendingGenQueue.
	if err := h.Write(context.Background(), 0, []byte("q")); err != nil {
		t.Fatal(err)
	}
	if err := h.stageAndEnqueueOpt(context.Background(), true, false, false); err != nil {
		t.Fatal(err)
	}
	w.queue.DrainAll()
	if h.supersededPendingSource != pendingGenQueue {
		t.Fatalf("expected queue supersession source after queue stage, got %v", h.supersededPendingSource)
	}

	// Switch the same handle to the write-back cache track, accept fchmod(0600),
	// then write and restage to the cache before uploading.
	if err := h.Write(context.Background(), 1, []byte("c")); err != nil {
		t.Fatal(err)
	}
	if _, err := h.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("unexpected backend fallback")
		return fs.Result{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	meta, ok := cache.GetMeta("/mode")
	if !ok || !meta.HasMode || meta.Mode != 0o600 {
		t.Fatalf("expected cache mode 0600 before restage, got ok=%v meta=%+v", ok, meta)
	}
	if err := h.Write(context.Background(), 2, []byte("2")); err != nil {
		t.Fatal(err)
	}
	if _, err := h.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
		t.Fatal(err)
	}
	up := NewWriteBackUploader(cl, cache, 1)
	t.Cleanup(up.DrainAll)
	if err := up.UploadSync(context.Background(), "/mode"); err != nil {
		t.Fatal(err)
	}
	if remote.Load() != 0o600 {
		t.Fatalf("accepted chmod lost across queue-to-cache lineage restage: got %04o want 0600", remote.Load())
	}

	// Ensure unrelated newer cache payloads are still rejected on queue-derived handles.
	h.mu.Lock()
	_, borrowed := h.stagingModeLocked(&staging.WriteBackMeta{
		Kind:          staging.PendingOverwrite,
		Generation:    meta.PutGen() + 99,
		PutGeneration: meta.PutGen() + 99,
		Mode:          0o777,
		HasMode:       true,
	}, pendingGenCache)
	h.mu.Unlock()
	if borrowed {
		t.Fatal("queue-derived handle borrowed mode from unrelated newer cache payload")
	}
}

func TestChmodHandleForMatchesReadOnlyCreatAndTrunc(t *testing.T) {
	cases := []struct {
		name         string
		flags        uint32
		isNew        bool
		trunc        bool
		baseSize     int64
		wantSelected bool
		wantSize     int64
	}{
		{
			name:         "rdonly-creat",
			flags:        uint32(syscall.O_RDONLY | syscall.O_CREAT),
			isNew:        true,
			wantSelected: true,
			wantSize:     0,
		},
		{
			name:         "rdonly-trunc",
			flags:        uint32(syscall.O_RDONLY | syscall.O_TRUNC),
			trunc:        true,
			baseSize:     128,
			wantSelected: true,
			wantSize:     0,
		},
		{
			name:         "plain-rdonly",
			flags:        uint32(syscall.O_RDONLY),
			baseSize:     128,
			wantSelected: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := &Writeback{
				liveByPath: make(map[string]map[*bufferingHandle]struct{}),
				liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
			}
			h := &bufferingHandle{
				w:        w,
				path:     "/mode",
				flags:    tc.flags,
				isNew:    tc.isNew,
				trunc:    tc.trunc,
				baseSize: tc.baseSize,
			}
			w.track(h)
			got := w.chmodHandleFor("/mode")
			if tc.wantSelected && got != h {
				t.Fatalf("chmodHandleFor=%v want handle %p", got, h)
			}
			if !tc.wantSelected && got != nil {
				t.Fatalf("chmodHandleFor=%p want nil for plain O_RDONLY", got)
			}
			fallbackCalled := false
			res, err := w.Do(context.Background(), &fs.Op{
				Kind:    fs.OpSetAttr,
				Path:    "/mode",
				HasMode: true,
				Mode:    0o600,
			}, func(context.Context, *fs.Op) (fs.Result, error) {
				fallbackCalled = true
				return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o600, Size: tc.baseSize}}, nil
			})
			if err != nil {
				t.Fatalf("OpSetAttr failed: %v", err)
			}
			if tc.wantSelected {
				if fallbackCalled {
					t.Fatal("pathname chmod fell through to backend despite live writable-capable handle")
				}
				if res.Attr == nil || res.Attr.Mode != 0o600 || res.Attr.Size != tc.wantSize {
					t.Fatalf("unexpected attr: %+v", res.Attr)
				}
				h.mu.Lock()
				has, mode := h.hasPendingMode, h.pendingMode
				h.mu.Unlock()
				if !has || mode != 0o600 {
					t.Fatalf("deferred mode not recorded on handle: has=%v mode=%04o", has, mode)
				}
			} else if !fallbackCalled {
				t.Fatal("plain O_RDONLY handle intercepted pathname chmod")
			}
		})
	}
}

func TestWriteCacheSupersedingPendingConflictUploadsAndReadsCacheBytes(t *testing.T) {
	ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)

	var mu sync.Mutex
	var uploaded []byte
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			uploaded = append([]byte(nil), body...)
			mu.Unlock()
			rw.Header().Set("X-Dat9-Revision", "5")
			rw.WriteHeader(http.StatusOK)
		case http.MethodPost:
			rw.Header().Set("X-Dat9-Revision", "5")
			rw.WriteHeader(http.StatusOK)
		default:
			rw.Header().Set("X-Dat9-Revision", "5")
			rw.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(server.Close)
	cl := newTestClient(server.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)

	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w, err := New(Options{
		Client:            cl,
		Policy:            PolicyCloseSync,
		Staging:           ledger,
		WriteCache:        cache,
		UploadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		w.uploader.DrainAll()
		w.queue.DrainAll()
	})

	// Seed a stationary PendingConflict in PendingIndex + stale shadow bytes.
	if err := ledger.Shadow.WriteFull("/conflict.txt", []byte("old-shadow"), 1); err != nil {
		t.Fatal(err)
	}
	qGen, err := ledger.Pending.PutWithBaseRev("/conflict.txt", int64(len("old-shadow")), staging.PendingOverwrite, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Pending.MarkConflict("/conflict.txt"); err != nil {
		t.Fatal(err)
	}

	// Stage a superseding wbCache image over the stationary PendingConflict.
	want := []byte("new-cache-bytes")
	if err := w.wbCache.PutWithBaseRevAndMode("/conflict.txt", want, int64(len(want)), staging.PendingOverwrite, 2, 0o640, true); err != nil {
		t.Fatal(err)
	}
	wbMeta, ok := w.wbCache.GetMeta("/conflict.txt")
	if !ok {
		t.Fatal("missing wbCache meta")
	}
	w.wbCache.MarkSupersedesPendingGen("/conflict.txt", qGen, wbMeta.PutGen())

	if w.isLedgerOwned("/conflict.txt") {
		t.Fatal("isLedgerOwned returned true despite superseding wbCache image")
	}
	if w.uploader.LedgerOwned("/conflict.txt") {
		t.Fatal("up.LedgerOwned returned true for stationary superseded PendingConflict")
	}

	// Clean handle Read must serve the superseding wbCache bytes, not stale shadow bytes.
	rh := &bufferingHandle{
		w:      w,
		path:   "/conflict.txt",
		flags:  uint32(syscall.O_RDONLY),
		landed: true,
	}
	buf := make([]byte, len(want))
	n, err := rh.Read(context.Background(), 0, buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if !bytes.Equal(buf[:n], want) {
		t.Fatalf("Read served %q want %q", string(buf[:n]), string(want))
	}

	// Sync on the rewritten handle must upload the superseding wbCache image
	// instead of failing with errLedgerOwned, and retire the PendingConflict.
	wh := &bufferingHandle{
		w:              w,
		path:           "/conflict.txt",
		flags:          uint32(syscall.O_RDWR),
		landed:         true,
		baseRev:        2,
		stagedToCache:  true,
		stagedCacheGen: wbMeta.PutGen(),
	}
	w.track(wh)
	if err := wh.Sync(context.Background()); err != nil {
		t.Fatalf("Sync failed on superseding wbCache image: %v", err)
	}
	mu.Lock()
	gotUploaded := append([]byte(nil), uploaded...)
	mu.Unlock()
	if !bytes.Equal(gotUploaded, want) {
		t.Fatalf("uploaded %q want %q", string(gotUploaded), string(want))
	}
	if ledger.Pending.HasPending("/conflict.txt") {
		t.Fatal("superseded PendingConflict was not retired after superseding wbCache upload")
	}
}

func TestCleanHandleInlineAndPatchedCommitKeepAcceptedPendingMode(t *testing.T) {
	t.Run("commitInline", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w, h := chmodTestHandle(t, ledger)
		h.isNew = false
		h.landed = true
		h.baseRev = 1
		cl, remote := chmodCommitClient(t)
		remote.Store(0o640)
		w.opts.Client = cl
		w.wbCache = cache

		if err := cache.PutWithBaseRevAndMode("/mode", []byte("a"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/mode")
		h.supersededPendingGen, h.supersededPendingSource = meta.PutGen(), pendingGenCache
		h.stagedCacheGen = meta.PutGen()

		if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
			t.Error("unexpected backend fallback")
			return fs.Result{}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if h.hasPendingMode {
			t.Fatal("expected clean handle pendingMode cleared after updating staged cache record")
		}

		if err := h.Write(context.Background(), 0, []byte("inline-new")); err != nil {
			t.Fatal(err)
		}
		if err := h.commitInline(context.Background()); err != nil {
			t.Fatalf("commitInline failed: %v", err)
		}
		if cache.HasMeta("/mode") {
			t.Fatal("superseded wbCache entry not removed by commitInline")
		}
		if remote.Load() != 0o600 {
			t.Fatalf("accepted chmod lost on commitInline: got %04o want 0600", remote.Load())
		}
	})

	t.Run("commitPatched", func(t *testing.T) {
		const threshold = int64(1024)
		const fileSize = int64(2048)
		var patchCalls atomic.Int32
		var remoteMode atomic.Uint32
		remoteMode.Store(0o640)
		var serverURL string
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodHead:
				rw.Header().Set("X-Dat9-Revision", "3")
				rw.Header().Set("X-Dat9-Storage-Type", string(client.StorageTypeS3))
				rw.Header().Set("X-Dat9-Mode", strconv.FormatUint(uint64(remoteMode.Load()), 10))
				rw.Header().Set("Content-Length", strconv.FormatInt(fileSize, 10))
				rw.WriteHeader(http.StatusOK)
			case r.Method == http.MethodGet:
				rw.Header().Set("X-Dat9-Revision", "3")
				rw.Header().Set("X-Dat9-Storage-Type", string(client.StorageTypeS3))
				rw.WriteHeader(http.StatusOK)
				_, _ = rw.Write(bytes.Repeat([]byte("a"), int(fileSize)))
			case r.Method == http.MethodPatch:
				patchCalls.Add(1)
				rw.Header().Set("Content-Type", "application/json")
				rw.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(rw).Encode(map[string]any{
					"upload_id": "u-patch",
					"upload_parts": []map[string]any{
						{"number": 1, "size": fileSize, "url": serverURL + "/patch-part/1"},
					},
					"copied_parts": []int{},
				})
			case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/patch-part/"):
				_, _ = io.Copy(io.Discard, r.Body)
				rw.Header().Set("ETag", `"etag-1"`)
				rw.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/uploads/") && strings.HasSuffix(r.URL.Path, "/complete"):
				rw.Header().Set("X-Dat9-Revision", "4")
				rw.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && r.URL.RawQuery == "chmod":
				var req struct {
					Mode uint32 `json:"mode"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
				}
				remoteMode.Store(req.Mode)
				rw.Header().Set("X-Dat9-Revision", "4")
				rw.WriteHeader(http.StatusOK)
			default:
				t.Errorf("unexpected HTTP request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
				rw.WriteHeader(http.StatusNotFound)
			}
		}))
		serverURL = server.URL
		t.Cleanup(server.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(threshold)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w := &Writeback{
			opts:       Options{Client: cl, Policy: PolicyCloseSync},
			wbCache:    cache,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		h := &bufferingHandle{
			w:            w,
			path:         "/mode",
			flags:        uint32(syscall.O_RDWR),
			isNew:        false,
			landed:       true,
			baseRev:      3,
			baseSize:     fileSize,
			storageClass: client.StorageTypeS3,
		}
		w.track(h)

		if err := cache.PutWithBaseRevAndMode("/mode", bytes.Repeat([]byte("a"), int(fileSize)), fileSize, staging.PendingOverwrite, 3, 0o640, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/mode")
		if updated, err := cache.MarkChmodPending("/mode", meta.Generation); err != nil || !updated {
			t.Fatalf("MarkChmodPending: updated=%v err=%v", updated, err)
		}
		h.supersededPendingGen, h.supersededPendingSource = meta.PutGen(), pendingGenCache
		h.stagedCacheGen = meta.PutGen()

		if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
			t.Error("unexpected backend fallback")
			return fs.Result{}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if h.hasPendingMode {
			t.Fatal("expected clean handle pendingMode cleared after updating staged cache record")
		}

		if err := h.Write(context.Background(), 0, []byte("patched!")); err != nil {
			t.Fatal(err)
		}
		if err := h.commitLocked(context.Background()); err != nil {
			t.Fatalf("commitLocked (commitPatched) failed: %v", err)
		}
		if patchCalls.Load() != 1 {
			t.Fatalf("expected 1 PATCH call, got %d", patchCalls.Load())
		}
		if cache.HasMeta("/mode") {
			t.Fatal("superseded wbCache entry not removed by commitPatched")
		}
		if remoteMode.Load() != 0o600 {
			t.Fatalf("accepted chmod lost on commitPatched: got %04o want 0600", remoteMode.Load())
		}
	})
}

func TestChmodRejectsPathTerminalFailureAndRetriesQueuedWriteCache(t *testing.T) {
	t.Run("handleless-view-loss", func(t *testing.T) {
		dir := t.TempDir()
		cache, err := staging.NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/lost.txt", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
			t.Fatal(err)
		}
		// Remove .dat so Get prunes the pair and writes a durable .lost marker.
		if err := os.Remove(cache.DatFile("/lost.txt")); err != nil {
			t.Fatal(err)
		}
		cache, err = staging.NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := cache.Get("/lost.txt"); ok {
			t.Fatal("expected Get to prune missing-dat entry")
		}
		w := &Writeback{
			wbCache:    cache,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		nextCalled := false
		_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/lost.txt", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
			nextCalled = true
			return fs.Result{}, nil
		})
		if err == nil {
			t.Fatal("handle-less chmod succeeded despite durable view loss")
		}
		if nextCalled {
			t.Fatal("handle-less chmod mutated remote backend despite pathTerminalFailure")
		}
	})

	t.Run("clean-handle-terminal-failure", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		var chmodCalls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
				chmodCalls.Add(1)
			}
			rw.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(server.Close)
		cl := newTestClient(server.URL)

		w, h := chmodTestHandle(t, ledger)
		h.isNew = false
		h.landed = true
		h.baseRev = 1
		w.opts.Client = cl
		w.queue = NewCommitQueue(cl, ledger.Shadow, ledger.Pending, nil, 1, 8)
		t.Cleanup(w.queue.DrainAll)
		w.queue.RecordTerminalFailureForPath("/mode", errors.New("terminal queue failure"))

		_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
			t.Error("unexpected fallback")
			return fs.Result{}, nil
		})
		if err == nil {
			t.Fatal("clean-handle chmod succeeded despite queue pathTerminalFailure")
		}
		if chmodCalls.Load() != 0 {
			t.Fatalf("clean-handle chmod sent %d remote ChmodCtx calls despite pathTerminalFailure", chmodCalls.Load())
		}
	})

	t.Run("enoent-retries-queued-wbcache", func(t *testing.T) {
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w := &Writeback{
			wbCache:    cache,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		attempts := 0
		res, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/raced.txt", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
			attempts++
			if attempts == 1 {
				// Simulate an async Release staging a PendingNew wbCache entry
				// right before the backend returns ENOENT (before any worker pops it).
				if perr := cache.PutWithBaseRevAndMode("/raced.txt", []byte("hi"), 2, staging.PendingNew, 0, 0o644, true); perr != nil {
					t.Fatal(perr)
				}
				return fs.Result{}, fs.StatusErrorOf(gofuse.ENOENT)
			}
			t.Error("unexpected second backend call after wbCache entry appeared")
			return fs.Result{}, nil
		})
		if err != nil {
			t.Fatalf("chmod failed instead of retrying queued wbCache entry: %v", err)
		}
		if attempts != 1 {
			t.Fatalf("expected 1 backend attempt before retry hit wbCache, got %d", attempts)
		}
		if res.Attr == nil || res.Attr.Mode != 0o600 || res.Attr.Size != 2 {
			t.Fatalf("unexpected attr after retry: %+v", res.Attr)
		}
		meta, ok := cache.GetMeta("/raced.txt")
		if !ok || !meta.HasMode || meta.Mode != 0o600 {
			t.Fatalf("expected retried chmod to update wbCache mode to 0600, got ok=%v meta=%+v", ok, meta)
		}
	})
}

func TestChmodPropagatesDeferredModeAcrossCoOpenUnlandedSiblings(t *testing.T) {
	t.Run("close-sync-unwritten-reopen-propagates-to-creator", func(t *testing.T) {
		cl, remote := chmodCommitClient(t)
		remote.Store(0o644)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync})
		if err != nil {
			t.Fatal(err)
		}
		h1 := &bufferingHandle{
			w:              w,
			path:           "/coopen.txt",
			flags:          uint32(syscall.O_RDWR | syscall.O_CREAT),
			isNew:          true,
			objGen:         42,
			pendingMode:    0o644,
			hasPendingMode: true,
		}
		w.track(h1)
		h2 := &bufferingHandle{
			w:               w,
			path:            "/coopen.txt",
			flags:           uint32(syscall.O_RDWR),
			isNew:           true,
			reopenedNoCreat: true,
			objGen:          42,
			pendingMode:     0o644,
			hasPendingMode:  true,
		}
		w.track(h2) // h2 is now w.live["/coopen.txt"]

		if _, err := w.Do(context.Background(), &fs.Op{
			Kind:    fs.OpSetAttr,
			Path:    "/coopen.txt",
			HasMode: true,
			Mode:    0o600,
		}, func(context.Context, *fs.Op) (fs.Result, error) {
			t.Error("unexpected backend fallback")
			return fs.Result{}, nil
		}); err != nil {
			t.Fatalf("chmod failed: %v", err)
		}

		// Close unwritten reopened sibling h2 first, then creator h1.
		if err := h2.Release(context.Background()); err != nil {
			t.Fatalf("h2.Release failed: %v", err)
		}
		if err := h1.Write(context.Background(), 0, []byte("hello")); err != nil {
			t.Fatal(err)
		}
		if err := h1.Release(context.Background()); err != nil {
			t.Fatalf("h1.Release failed: %v", err)
		}
		if remote.Load() != 0o600 {
			t.Fatalf("creator published stale create mode after reopened sibling received chmod: got %04o want 0600", remote.Load())
		}
	})

	t.Run("writeback-staged-pending-propagates-to-dirty-creator", func(t *testing.T) {
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/coopen-wb.txt", []byte("a"), 1, staging.PendingNew, 0, 0o644, true); err != nil {
			t.Fatal(err)
		}
		w := &Writeback{
			wbCache:    cache,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		h1 := &bufferingHandle{
			w:              w,
			path:           "/coopen-wb.txt",
			flags:          uint32(syscall.O_RDWR | syscall.O_CREAT),
			isNew:          true,
			dirty:          true,
			objGen:         99,
			pendingMode:    0o644,
			hasPendingMode: true,
		}
		w.track(h1)
		h2 := &bufferingHandle{
			w:               w,
			path:            "/coopen-wb.txt",
			flags:           uint32(syscall.O_RDWR),
			isNew:           true,
			reopenedNoCreat: true,
			objGen:          99,
			pendingMode:     0o644,
			hasPendingMode:  true,
		}
		w.track(h2)

		if _, err := w.Do(context.Background(), &fs.Op{
			Kind:    fs.OpSetAttr,
			Path:    "/coopen-wb.txt",
			Handle:  h2,
			HasMode: true,
			Mode:    0o600,
		}, func(context.Context, *fs.Op) (fs.Result, error) {
			t.Error("unexpected backend fallback")
			return fs.Result{}, nil
		}); err != nil {
			t.Fatalf("fchmod on h2 failed: %v", err)
		}

		meta, _ := cache.GetMeta("/coopen-wb.txt")
		h1.mu.Lock()
		gotMode, hasMode := h1.stagingModeLocked(meta, pendingGenCache)
		h1.mu.Unlock()
		if !hasMode || gotMode != 0o600 {
			t.Fatalf("creator kept stale pendingMode instead of propagated 0600: has=%v mode=%04o", hasMode, gotMode)
		}
	})
}
