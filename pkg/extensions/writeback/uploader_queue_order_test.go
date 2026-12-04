package writeback

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestUploadSyncSupersedingActiveAndUnwindingQueueDoesNotFailLedgerOwned(t *testing.T) {
	t.Run("active-queue-superseded-by-wbCache-sync", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("base-v0"))

		queueEntered := make(chan struct{})
		releaseQueue := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		var putCount atomic.Int32

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/f") {
				if putCount.Add(1) == 1 {
					enterOnce.Do(func() { close(queueEntered) })
					<-releaseQueue
				}
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() { releaseOnce.Do(func() { close(releaseQueue) }) })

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
			releaseOnce.Do(func() { close(releaseQueue) })
			w.uploader.DrainAll()
			w.queue.DrainAll()
		})

		if err := ledger.Shadow.WriteFull("/f", []byte("queue-v1"), 1); err != nil {
			t.Fatal(err)
		}
		qGen, err := ledger.Pending.PutWithBaseRev("/f", int64(len("queue-v1")), staging.PendingOverwrite, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.queue.Enqueue(&CommitEntry{
			Path:            "/f",
			Size:            int64(len("queue-v1")),
			Kind:            staging.PendingOverwrite,
			BaseRev:         1,
			PendingIndexGen: qGen,
		}); err != nil {
			t.Fatal(err)
		}

		select {
		case <-queueEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for CommitQueue worker to enter PUT")
		}

		// Stage a superseding wbCache payload while CommitQueue is still in flight.
		want := []byte("cache-v2")
		if err := w.wbCache.PutWithBaseRevAndMode("/f", want, int64(len(want)), staging.PendingOverwrite, 1, 0o600, true); err != nil {
			t.Fatal(err)
		}
		wbMeta, ok := w.wbCache.GetMeta("/f")
		if !ok {
			t.Fatal("missing wbCache meta")
		}
		w.wbCache.MarkSupersedesPendingGen("/f", qGen, wbMeta.PutGen())

		if !w.queue.HasPath("/f") {
			t.Fatal("expected CommitQueue to still report HasPath(/f)")
		}
		if w.isLedgerOwned("/f") {
			t.Fatal("isLedgerOwned returned true for superseding wbCache entry")
		}
		if w.uploader.LedgerOwned("/f") {
			t.Fatal("uploader.LedgerOwned diverged from w.isLedgerOwned")
		}

		type syncRes struct {
			rev  int64
			meta *staging.WriteBackMeta
			err  error
		}
		done := make(chan syncRes, 1)
		go func() {
			rev, meta, uerr := w.uploader.uploadSyncWithMetadata(context.Background(), "/f")
			done <- syncRes{rev: rev, meta: meta, err: uerr}
		}()

		// Release the older CommitQueue worker; WaitBeforeSync must wait for it,
		// rebase wbCache onto its committed revision, and upload "cache-v2".
		releaseOnce.Do(func() { close(releaseQueue) })

		var sr syncRes
		select {
		case sr = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for uploadSyncWithMetadata")
		}
		if sr.err != nil {
			t.Fatalf("uploadSyncWithMetadata failed: %v", sr.err)
		}
		if sr.meta == nil {
			t.Fatal("uploadSyncWithMetadata did not upload wbCache entry")
		}
		got, err := cl.ReadCtx(context.Background(), "/f")
		if err != nil {
			t.Fatalf("ReadCtx failed: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("remote content = %q, want %q", string(got), string(want))
		}
		st, err := cl.StatCtx(context.Background(), "/f")
		if err != nil {
			t.Fatalf("StatCtx failed: %v", err)
		}
		if st.Mode&0o777 != 0o600 {
			t.Fatalf("remote mode = %04o, want 0600", st.Mode&0o777)
		}
	})

	t.Run("hardlink-survivor-unlink-uploads-superseding-wbCache", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		backend := testbackend.NewBackend()
		backend.Seed("/victim", []byte("base-v0"))

		queueEntered := make(chan struct{})
		releaseQueue := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		var victimPuts atomic.Int32

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/victim") {
				if victimPuts.Add(1) == 1 {
					enterOnce.Do(func() { close(queueEntered) })
					<-releaseQueue
				}
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() { releaseOnce.Do(func() { close(releaseQueue) }) })

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w, err := New(Options{
			Client:            cl,
			Policy:            PolicyWriteBack,
			Staging:           ledger,
			WriteCache:        cache,
			UploadConcurrency: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(releaseQueue) })
			w.uploader.DrainAll()
			w.queue.DrainAll()
		})
		w.SetSurvivorLookup(func(path string) (string, bool) {
			if path == "/victim" {
				return "/survivor", true
			}
			return "", false
		})

		if err := ledger.Shadow.WriteFull("/victim", []byte("queue-v1"), 1); err != nil {
			t.Fatal(err)
		}
		qGen, err := ledger.Pending.PutWithBaseRev("/victim", int64(len("queue-v1")), staging.PendingOverwrite, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.queue.Enqueue(&CommitEntry{
			Path:            "/victim",
			Size:            int64(len("queue-v1")),
			Kind:            staging.PendingOverwrite,
			BaseRev:         1,
			PendingIndexGen: qGen,
		}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-queueEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for queue PUT")
		}

		want := []byte("survivor-authoritative-v2")
		if err := w.wbCache.PutWithBaseRev("/victim", want, int64(len(want)), staging.PendingOverwrite, 1); err != nil {
			t.Fatal(err)
		}
		wbMeta, _ := w.wbCache.GetMeta("/victim")
		w.wbCache.MarkSupersedesPendingGen("/victim", qGen, wbMeta.PutGen())

		h := &bufferingHandle{
			w:              w,
			path:           "/victim",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			baseRev:        1,
			stagedToCache:  true,
			stagedCacheGen: wbMeta.PutGen(),
		}
		w.track(h)

		unlinkDone := make(chan error, 1)
		var lastUploaded []byte
		var uploadMu sync.Mutex
		go func() {
			_, uerr := w.Do(context.Background(), &fs.Op{Kind: fs.OpUnlink, Path: "/victim"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
				data, rerr := cl.ReadCtx(ctx, "/victim")
				if rerr == nil {
					uploadMu.Lock()
					lastUploaded = append([]byte(nil), data...)
					uploadMu.Unlock()
				}
				return fs.Result{}, cl.DeleteCtx(ctx, "/victim")
			})
			unlinkDone <- uerr
		}()

		releaseOnce.Do(func() { close(releaseQueue) })

		select {
		case uerr := <-unlinkDone:
			if uerr != nil {
				t.Fatalf("OpUnlink failed: %v", uerr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for OpUnlink")
		}

		uploadMu.Lock()
		gotBeforeDelete := append([]byte(nil), lastUploaded...)
		uploadMu.Unlock()
		if !bytes.Equal(gotBeforeDelete, want) {
			t.Fatalf("OpUnlink deleted /victim before uploading superseding wbCache: got %q want %q", string(gotBeforeDelete), string(want))
		}
	})
}

func TestBackgroundUploaderWaitsForSupersededCommitQueue(t *testing.T) {
	t.Run("single-worker-release-while-older-queue-entry-pending-and-in-flight", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		backend := testbackend.NewBackend()
		for _, p := range []string{"/f", "/u", "/q"} {
			backend.Seed(p, []byte("base"))
		}
		type gate struct {
			entered chan struct{}
			resume  chan struct{}
			once    sync.Once
		}
		gates := map[string]*gate{}
		for _, p := range []string{"/f", "/u", "/q"} {
			gates[p] = &gate{entered: make(chan struct{}), resume: make(chan struct{})}
		}
		resume := func(p string) {
			g := gates[p]
			g.once.Do(func() { close(g.resume) })
		}
		waitGate := func(ch chan struct{}, label string) {
			t.Helper()
			select {
			case <-ch:
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for %s", label)
			}
		}

		var fPuts atomic.Int32
		var conflictSaw atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			g := gates[strings.TrimPrefix(r.URL.Path, "/v1/fs")]
			if g == nil || r.Method != http.MethodPut {
				backend.ServeHTTP(rw, r)
				return
			}
			rec := httptest.NewRecorder()
			backend.ServeHTTP(rec, r)
			if g != gates["/f"] || fPuts.Add(1) == 1 {
				close(g.entered)
				<-g.resume
			} else if rec.Code == http.StatusConflict {
				conflictSaw.Add(1)
			}
			for k, vs := range rec.Header() {
				for _, v := range vs {
					rw.Header().Add(k, v)
				}
			}
			rw.WriteHeader(rec.Code)
			_, _ = rw.Write(rec.Body.Bytes())
		}))
		t.Cleanup(server.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyWriteBack, Staging: ledger, WriteCache: cache, UploadConcurrency: 1})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for _, p := range []string{"/q", "/u", "/f"} {
				resume(p)
			}
			w.queue.DrainAll()
			w.uploader.DrainAll()
		})

		enqueueOld := func(p string) uint64 {
			if serr := ledger.Shadow.WriteFull(p, []byte("old"), 1); serr != nil {
				t.Fatal(serr)
			}
			qGen, perr := ledger.Pending.PutWithBaseRev(p, 3, staging.PendingOverwrite, 1)
			if perr != nil {
				t.Fatal(perr)
			}
			if eerr := w.queue.Enqueue(&CommitEntry{Path: p, Size: 3, Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: qGen}); eerr != nil {
				t.Fatal(eerr)
			}
			return qGen
		}

		enqueueOld("/q")
		waitGate(gates["/q"].entered, "queue /q")
		if err := cache.PutWithBaseRev("/u", []byte("new"), 3, staging.PendingOverwrite, 1); err != nil {
			t.Fatal(err)
		}
		w.uploader.Submit("/u")
		waitGate(gates["/u"].entered, "uploader /u")

		q := enqueueOld("/f")
		if err := cache.PutWithBaseRev("/f", []byte("new"), 3, staging.PendingOverwrite, 1); err != nil {
			t.Fatal(err)
		}
		m, _ := cache.GetMeta("/f")
		cache.MarkSupersedesPendingGen("/f", q, m.PutGen())

		h := &bufferingHandle{w: w, path: "/f", flags: uint32(syscall.O_RDWR), landed: true, baseRev: 1, stagedToCache: true, stagedCacheGen: m.PutGen()}
		w.track(h)
		if err := h.Release(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Let CommitQueue start PUT /f ("old") and hold its HTTP reply while
		// unblocking WriteBackUploader so it pops /f concurrently.
		waitEntered := make(chan struct{})
		var waitOnce sync.Once
		origWait := w.uploader.WaitBeforeBackground
		w.uploader.WaitBeforeBackground = func(ctx context.Context, localPath string) bool {
			if localPath == "/f" {
				waitOnce.Do(func() { close(waitEntered) })
			}
			return origWait(ctx, localPath)
		}

		resume("/q")
		waitGate(gates["/f"].entered, "queue /f PUT")
		resume("/u")
		waitGate(waitEntered, "uploader waiting on queue /f")
		resume("/f")

		w.queue.WaitPath("/f")
		w.uploader.WaitQueuedOrActive("/f")

		got, err := cl.ReadCtx(context.Background(), "/f")
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "new" {
			t.Fatalf("remote /f = %q, want %q (puts=%d conflicts=%d)", string(got), "new", fPuts.Load(), conflictSaw.Load())
		}
		if cache.HasMeta("/f") {
			t.Fatal("wbCache /f should be retired after background uploader converged")
		}
		if conflictSaw.Load() != 0 {
			t.Fatalf("expected 0 premature 409 conflicts on /f, got %d", conflictSaw.Load())
		}
	})

	t.Run("batched-worker-defers-queue-dependent-item-without-conflict", func(t *testing.T) {
		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}

		backend := testbackend.NewBackend()
		for _, p := range []string{"/f", "/g", "/k", "/u"} {
			backend.Seed(p, []byte("base"))
		}

		uEntered := make(chan struct{})
		releaseU := make(chan struct{})
		fOldEntered := make(chan struct{})
		releaseFOld := make(chan struct{})
		var uOnce, fOnce sync.Once
		var batchCalls atomic.Int32

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/batch-write") {
				batchCalls.Add(1)
				backend.ServeHTTP(rw, r)
				return
			}
			if r.Method == http.MethodPut {
				p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
				switch p {
				case "/u":
					uOnce.Do(func() { close(uEntered) })
					<-releaseU
				case "/f":
					rec := httptest.NewRecorder()
					backend.ServeHTTP(rec, r)
					fOnce.Do(func() {
						close(fOldEntered)
						<-releaseFOld
					})
					for k, vs := range rec.Header() {
						for _, v := range vs {
							rw.Header().Add(k, v)
						}
					}
					rw.WriteHeader(rec.Code)
					_, _ = rw.Write(rec.Body.Bytes())
					return
				}
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() {
			for _, ch := range []chan struct{}{releaseU, releaseFOld} {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
		})

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyWriteBack, Staging: ledger, WriteCache: cache, UploadConcurrency: 1})
		if err != nil {
			t.Fatal(err)
		}
		w.uploader.ConfigureBatchWrite(5*time.Millisecond, 8, 1<<20)
		t.Cleanup(func() {
			w.queue.DrainAll()
			w.uploader.DrainAll()
		})

		// Occupy the single uploader worker on /u while queueing ["/f", "/g", "/k"].
		if err := cache.PutWithBaseRev("/u", []byte("u1"), 2, staging.PendingOverwrite, 1); err != nil {
			t.Fatal(err)
		}
		w.uploader.Submit("/u")
		select {
		case <-uEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for /u PUT")
		}

		// Start older CommitQueue entry for /f and hold its HTTP reply.
		if err := ledger.Shadow.WriteFull("/f", []byte("old"), 1); err != nil {
			t.Fatal(err)
		}
		qGen, err := ledger.Pending.PutWithBaseRev("/f", 3, staging.PendingOverwrite, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.queue.Enqueue(&CommitEntry{Path: "/f", Size: 3, Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: qGen}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-fOldEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for CommitQueue /f PUT")
		}

		// Stage superseding wbCache /f plus independent /g and /k for batching.
		if err := cache.PutWithBaseRev("/f", []byte("new-f"), 5, staging.PendingOverwrite, 1); err != nil {
			t.Fatal(err)
		}
		fm, _ := cache.GetMeta("/f")
		cache.MarkSupersedesPendingGen("/f", qGen, fm.PutGen())
		for _, p := range []string{"/g", "/k"} {
			if err := cache.PutWithBaseRev(p, []byte("batch-"+p[1:]), 7, staging.PendingOverwrite, 1); err != nil {
				t.Fatal(err)
			}
		}
		w.uploader.Submit("/f")
		w.uploader.Submit("/g")
		w.uploader.Submit("/k")

		waitEntered := make(chan struct{})
		var waitOnce sync.Once
		origWait := w.uploader.WaitBeforeBackground
		w.uploader.WaitBeforeBackground = func(ctx context.Context, localPath string) bool {
			if localPath == "/f" {
				waitOnce.Do(func() { close(waitEntered) })
			}
			return origWait(ctx, localPath)
		}

		close(releaseU)
		select {
		case <-waitEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for batched fallback uploadOne(/f) to wait on CommitQueue")
		}
		// /g and /k should already be retired before /f's CommitQueue reply is released!
		if cache.HasMeta("/g") || cache.HasMeta("/k") {
			t.Fatalf("expected independent batch items /g and /k to finish before /f queue wait resolved")
		}

		close(releaseFOld)
		w.queue.WaitPath("/f")
		w.uploader.WaitQueuedOrActive("/f")

		for p, want := range map[string]string{"/f": "new-f", "/g": "batch-g", "/k": "batch-k"} {
			got, rerr := cl.ReadCtx(context.Background(), p)
			if rerr != nil || string(got) != want {
				t.Fatalf("remote %s = %q (err=%v), want %q", p, string(got), rerr, want)
			}
			if cache.HasMeta(p) {
				t.Fatalf("wbCache %s still pending", p)
			}
		}
	})
}

func TestUploadSyncRechecksNeedsQueueWaitAfterAcquiringPathGate(t *testing.T) {
	ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	backend := testbackend.NewBackend()
	backend.Seed("/ordered", []byte("v0"))

	queuePutEntered := make(chan struct{})
	releaseQueuePut := make(chan struct{})
	var putOrder []string
	var putMu sync.Mutex
	var firstQueueOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/ordered" {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			putMu.Lock()
			putOrder = append(putOrder, string(body))
			putMu.Unlock()
			if string(body) == "queued-v1" {
				firstQueueOnce.Do(func() { close(queuePutEntered) })
				<-releaseQueuePut
			}
		}
		backend.ServeHTTP(rw, r)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		select {
		case <-releaseQueuePut:
		default:
			close(releaseQueuePut)
		}
	})

	cl := newTestClient(server.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)
	w, err := New(Options{Client: cl, Policy: PolicyWriteBack, Staging: ledger, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	// Stage a superseding wbCache entry BEFORE CommitQueue has anything queued,
	// and hold the uploader path gate so UploadSync passes its initial
	// WaitBeforeSync check and parks on acquirePathContext.
	if err := cache.PutWithBaseRev("/ordered", []byte("cached-v2"), 9, staging.PendingOverwrite, 1); err != nil {
		t.Fatal(err)
	}
	cacheMeta, _ := cache.GetMeta("/ordered")

	parkedOnGate := make(chan struct{})
	var parkOnce sync.Once
	heldGate := w.uploader.acquirePath("/ordered")
	releasedGate := false
	t.Cleanup(func() {
		if !releasedGate {
			heldGate()
		}
	})

	// Sub-check 1: context cancellation while parked on acquirePathContext returns promptly.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.uploader.UploadSync(cancelCtx, "/ordered"); err == nil {
		t.Fatal("expected canceled UploadSync to fail while path gate held")
	}

	// Sub-check 2: UploadSync parked on acquirePathContext re-checks NeedsQueueWait
	// after acquiring the gate when a superseded CommitQueue upload started in the meantime.
	syncDone := make(chan error, 1)
	origWait := w.uploader.WaitBeforeSync
	var waitCalls atomic.Int32
	w.uploader.WaitBeforeSync = func(ctx context.Context, p string) error {
		n := waitCalls.Add(1)
		if n == 1 {
			parkOnce.Do(func() { close(parkedOnGate) })
			return nil
		}
		return origWait(ctx, p)
	}

	go func() {
		syncDone <- w.uploader.UploadSync(context.Background(), "/ordered")
	}()

	select {
	case <-parkedOnGate:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for UploadSync initial WaitBeforeSync")
	}

	// Now stage + enqueue the older v1 upload on CommitQueue and link cacheMeta's
	// SupersedesPendingGen to it so ledgerOwnedRefused stays false while
	// NeedsQueueWait("/ordered") becomes true!
	if err := ledger.Shadow.WriteFull("/ordered", []byte("queued-v1"), 1); err != nil {
		t.Fatal(err)
	}
	qGen, err := ledger.Pending.PutWithBaseRev("/ordered", 9, staging.PendingOverwrite, 1)
	if err != nil {
		t.Fatal(err)
	}
	cache.MarkSupersedesPendingGen("/ordered", qGen, cacheMeta.Generation)
	if err := w.queue.Enqueue(&CommitEntry{
		Path:            "/ordered",
		Size:            9,
		Kind:            staging.PendingOverwrite,
		BaseRev:         1,
		PendingIndexGen: qGen,
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-queuePutEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for CommitQueue PUT to enter")
	}

	// Release the uploader path gate while CommitQueue PUT is still in flight!
	// UploadSync must re-check NeedsQueueWait, release the gate, and block in WaitBeforeSync.
	heldGate()
	releasedGate = true

	select {
	case earlyErr := <-syncDone:
		t.Fatalf("UploadSync finished (%v) before in-flight CommitQueue PUT completed", earlyErr)
	default:
	}

	close(releaseQueuePut)

	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatalf("UploadSync failed after queue finished: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for UploadSync completion")
	}
	if waitCalls.Load() < 2 {
		t.Fatalf("WaitBeforeSync calls = %d, want >= 2 (re-checked after acquiring path gate)", waitCalls.Load())
	}
	putMu.Lock()
	gotOrder := append([]string(nil), putOrder...)
	putMu.Unlock()
	if len(gotOrder) != 2 || gotOrder[0] != "queued-v1" || gotOrder[1] != "cached-v2" {
		t.Fatalf("PUT order = %v, want [queued-v1 cached-v2]", gotOrder)
	}
	node, ok := backend.Node("/ordered")
	if !ok || string(node.Data) != "cached-v2" {
		t.Fatalf("final remote data = %q (ok=%v), want cached-v2", string(node.Data), ok)
	}
}

func TestAcknowledgeUploadedCreateAdvancesSupersededQueueGenBaseRev(t *testing.T) {
	w := &Writeback{
		liveByPath: make(map[string]map[*bufferingHandle]struct{}),
		liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
	}
	h := &bufferingHandle{
		w:                       w,
		path:                    "/created",
		flags:                   uint32(syscall.O_RDWR),
		baseRev:                 0,
		supersededPendingGen:    12,
		supersededPendingSource: pendingGenCache,
		supersededQueueGen:      5,
	}
	w.track(h)

	w.acknowledgeUploadedCreate("/created", 7, 5, pendingGenQueue, 0)
	if h.baseRev != 7 || h.supersededQueueGen != 0 {
		t.Fatalf("after queue create ack: baseRev=%d supersededQueueGen=%d, want 7 and 0", h.baseRev, h.supersededQueueGen)
	}

	// Never regress a handle whose baseRev already advanced further.
	h.supersededQueueGen = 6
	h.baseRev = 11
	w.acknowledgeUploadedCreate("/created", 9, 6, pendingGenQueue, 0)
	if h.baseRev != 11 {
		t.Fatalf("acknowledgeUploadedCreate regressed baseRev to %d, want 11", h.baseRev)
	}
}

func TestCommitQueueOnSuccessSkipsSeedAndEventWhenSupersededByWriteCache(t *testing.T) {
	ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	backend := testbackend.NewBackend()
	putEntered := make(chan struct{})
	releasePut := make(chan struct{})
	var putOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/sup.txt" {
			putOnce.Do(func() { close(putEntered) })
			<-releasePut
		}
		backend.ServeHTTP(rw, r)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		select {
		case <-releasePut:
		default:
			close(releasePut)
		}
	})

	bus := fs.NewEventBus()
	var landedEvents atomic.Int32
	bus.On(fs.EventLanded, func(e fs.Event) {
		if e.Path == "/sup.txt" {
			landedEvents.Add(1)
		}
	})

	cl := newTestClient(server.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)
	w, err := New(Options{Client: cl, Policy: PolicyWriteBack, Staging: ledger, WriteCache: cache, Events: bus})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	var seededCalls atomic.Int32
	w.SetCommitSeeder(func(path string, data []byte, rev int64) {
		if path == "/sup.txt" {
			seededCalls.Add(1)
		}
	})

	if err := ledger.Shadow.WriteFull("/sup.txt", []byte("older-v1"), 1); err != nil {
		t.Fatal(err)
	}
	qGen, err := ledger.Pending.Put("/sup.txt", 8, staging.PendingNew)
	if err != nil {
		t.Fatal(err)
	}

	h := &bufferingHandle{
		w:                       w,
		path:                    "/sup.txt",
		flags:                   uint32(syscall.O_RDWR),
		supersededPendingGen:    99,
		supersededPendingSource: pendingGenCache,
		supersededQueueGen:      qGen,
	}
	w.track(h)

	if err := w.queue.Enqueue(&CommitEntry{
		Path:            "/sup.txt",
		Size:            8,
		Kind:            staging.PendingNew,
		PendingIndexGen: qGen,
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-putEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for CommitQueue PUT")
	}

	// Install a superseding wbCache payload before CommitQueue finishes so
	// q.OnSuccess sees !isLedgerOwned("/sup.txt").
	if err := cache.Put("/sup.txt", []byte("newer-v2-staged"), 15, staging.PendingNew); err != nil {
		t.Fatal(err)
	}
	cmeta, _ := cache.GetMeta("/sup.txt")
	cache.MarkSupersedesPendingGen("/sup.txt", qGen, cmeta.Generation)

	close(releasePut)
	if !w.queue.WaitPathDeadline("/sup.txt", 5*time.Second) {
		t.Fatal("timed out waiting for CommitQueue completion")
	}

	if h.baseRev <= 0 {
		t.Fatalf("expected acknowledgeUploadedCreate to rebase h.baseRev > 0, got %d", h.baseRev)
	}
	if seededCalls.Load() != 0 {
		t.Fatalf("commitSeeder called %d times with superseded v1 payload, want 0", seededCalls.Load())
	}
	if landedEvents.Load() != 0 {
		t.Fatalf("EventLanded emitted %d times for superseded v1 upload, want 0", landedEvents.Load())
	}
}

func TestRegisterExistingOpenHandleSkipsTerminalWitnessAndTruncate(t *testing.T) {
	rewriteMeta := func(t *testing.T, cacheDir string, cache *staging.WriteBackCache, mutate func(*staging.WriteBackMeta)) *staging.WriteBackCache {
		m, ok := cache.GetMeta("/f")
		if !ok {
			t.Fatal("missing /f meta")
		}
		mutate(m)
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cacheDir, staging.HashPath("/f")+".meta"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		reloaded, err := staging.NewWriteBackCache(cacheDir)
		if err != nil {
			t.Fatal(err)
		}
		return reloaded
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, dir string, cache *staging.WriteBackCache) *staging.WriteBackCache
	}{
		{
			name: "pending-conflict",
			setup: func(t *testing.T, _ string, cache *staging.WriteBackCache) *staging.WriteBackCache {
				if err := cache.PutWithBaseRev("/f", []byte("bad"), 3, staging.PendingConflict, 2); err != nil {
					t.Fatal(err)
				}
				return cache
			},
		},
		{
			name: "witness-only",
			setup: func(t *testing.T, dir string, cache *staging.WriteBackCache) *staging.WriteBackCache {
				if err := cache.PutWithBaseRev("/f", []byte("x"), 1, staging.PendingOverwrite, 2); err != nil {
					t.Fatal(err)
				}
				return rewriteMeta(t, dir, cache, func(m *staging.WriteBackMeta) { m.WitnessOnly = true })
			},
		},
		{
			name: "mode-outcome-unknown",
			setup: func(t *testing.T, dir string, cache *staging.WriteBackCache) *staging.WriteBackCache {
				if err := cache.PutWithBaseRev("/f", []byte("x"), 1, staging.PendingOverwrite, 2); err != nil {
					t.Fatal(err)
				}
				return rewriteMeta(t, dir, cache, func(m *staging.WriteBackMeta) { m.ModeOutcomeUnknown = true })
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, trunc := range []bool{false, true} {
				dir := t.TempDir()
				cache, err := staging.NewWriteBackCache(dir)
				if err != nil {
					t.Fatal(err)
				}
				cache = tc.setup(t, dir, cache)
				w := &Writeback{
					wbCache:    cache,
					liveByPath: make(map[string]map[*bufferingHandle]struct{}),
					liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
				}
				h := &bufferingHandle{
					w:       w,
					path:    "/f",
					flags:   uint32(syscall.O_RDWR),
					baseRev: 2,
					trunc:   trunc,
				}
				w.registerExistingOpenHandle(h, true, pendingOverwriteSnap{})
				if h.supersededPendingGen != 0 || h.cacheLineageGen != 0 || len(h.cacheAncestorGens) != 0 || h.hasPendingMode {
					t.Fatalf("trunc=%v: handle unexpectedly bound to excluded cache entry: gen=%d lineage=%d ancestors=%v hasMode=%v",
						trunc, h.supersededPendingGen, h.cacheLineageGen, h.cacheAncestorGens, h.hasPendingMode)
				}
			}
		})
	}
}
