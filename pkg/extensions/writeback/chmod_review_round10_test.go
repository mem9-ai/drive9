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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

func TestCommitPatchedSkipsUnlandedMultiPartPayloadAndTerminalFence(t *testing.T) {
	t.Run("multipart-unlanded-wbCache-preserves-untouched-part", func(t *testing.T) {
		const threshold = int64(1024)
		const partSize = int64(64 << 10)
		const fileSize = 2 * partSize

		var patchCalls atomic.Int32
		backend := testbackend.NewBackend()
		initial := append(bytes.Repeat([]byte("A"), int(partSize)), bytes.Repeat([]byte("B"), int(partSize))...)
		backend.Seed("/multi.bin", initial)

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPatch {
				patchCalls.Add(1)
			}
			if r.Method == http.MethodHead {
				rw.Header().Set("X-Dat9-Storage-Type", string(client.StorageTypeS3))
			}
			backend.ServeHTTP(rw, r)
		}))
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
			preload:    fileSize,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}

		// Stage an unuploaded overwrite touching both Part 1 and Part 2 into wbCache,
		// with buffer dirty bits cleared (matching stageToWriteCache -> ClearDirty).
		stagedPart1 := bytes.Repeat([]byte("1"), int(partSize))
		stagedPart2 := bytes.Repeat([]byte("2"), int(partSize))
		stagedFull := append(append([]byte(nil), stagedPart1...), stagedPart2...)
		if err := cache.PutWithBaseRevAndMode("/multi.bin", stagedFull, fileSize, staging.PendingOverwrite, 1, 0o640, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/multi.bin")

		wb := writebuffer.NewWriteBuffer("/multi.bin", 0, partSize)
		if _, err := wb.Write(0, stagedFull); err != nil {
			t.Fatal(err)
		}
		wb.ClearDirty()

		h := &bufferingHandle{
			w:                       w,
			path:                    "/multi.bin",
			flags:                   uint32(syscall.O_RDWR),
			isNew:                   false,
			landed:                  true,
			baseLoaded:              true,
			baseRev:                 1,
			baseSize:                fileSize,
			storageClass:            client.StorageTypeS3,
			buf:                     wb,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)

		// Dirty ONLY Part 1, then run commitLocked -> must NOT take commitPatched!
		if err := h.Write(context.Background(), 0, []byte("part1-edit:")); err != nil {
			t.Fatal(err)
		}
		if err := h.commitLocked(context.Background()); err != nil {
			t.Fatalf("commitLocked failed: %v", err)
		}
		if patchCalls.Load() != 0 {
			t.Fatalf("commitPatched ran %d times despite unlanded wbCache PendingOverwrite", patchCalls.Load())
		}
		if cache.HasMeta("/multi.bin") {
			t.Fatal("wbCache entry should be retired after full commitInline")
		}
		got, err := cl.ReadCtx(context.Background(), "/multi.bin")
		if err != nil {
			t.Fatalf("ReadCtx failed: %v", err)
		}
		want := append([]byte(nil), stagedFull...)
		copy(want, []byte("part1-edit:"))
		if !bytes.Equal(got, want) {
			t.Fatalf("uploaded file lost Part 2 bytes (got part2[0]=%q want %q)", got[partSize], want[partSize])
		}
		st, err := cl.StatCtx(context.Background(), "/multi.bin")
		if err != nil {
			t.Fatalf("StatCtx failed: %v", err)
		}
		if st.Mode&0o777 != 0o640 {
			t.Fatalf("mode = %04o, want 0640", st.Mode&0o777)
		}
	})

	for _, unknown := range []bool{false, true} {
		name := "terminal-conflict"
		if unknown {
			name = "terminal-mode-outcome-unknown"
		}
		t.Run(name, func(t *testing.T) {
			const threshold = int64(1024)
			const fileSize = int64(2048)
			var patchCalls atomic.Int32

			backend := testbackend.NewBackend()
			// Advance backend to rev=4 (simulating a foreign write past baseRev=3).
			for i := 0; i < 4; i++ {
				backend.Seed("/conflict-s3", bytes.Repeat([]byte{byte('a' + i)}, int(fileSize)))
			}
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPatch {
					patchCalls.Add(1)
				}
				if r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/initiate" {
					bodyBytes, _ := io.ReadAll(r.Body)
					var req struct {
						ExpectedRevision *int64 `json:"expected_revision"`
					}
					_ = json.Unmarshal(bodyBytes, &req)
					if req.ExpectedRevision != nil && *req.ExpectedRevision != 4 {
						http.Error(rw, `{"error":"revision conflict"}`, http.StatusConflict)
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
				}
				if r.Method == http.MethodHead {
					rw.Header().Set("X-Dat9-Storage-Type", string(client.StorageTypeS3))
					rw.Header().Set("X-Dat9-Revision", "4")
					rw.Header().Set("Content-Length", strconv.FormatInt(fileSize, 10))
					rw.WriteHeader(http.StatusOK)
					return
				}
				backend.ServeHTTP(rw, r)
			}))
			t.Cleanup(server.Close)

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(threshold)
			cacheDir := t.TempDir()
			cache, err := staging.NewWriteBackCache(cacheDir)
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.PutWithBaseRevAndMode("/conflict-s3", bytes.Repeat([]byte("x"), int(fileSize)), fileSize, staging.PendingConflict, 3, 0o640, true); err != nil {
				t.Fatal(err)
			}
			if unknown {
				meta, _ := cache.GetMeta("/conflict-s3")
				meta.ModeOutcomeUnknown = true
				raw, merr := json.Marshal(meta)
				if merr != nil {
					t.Fatal(merr)
				}
				if merr := os.WriteFile(filepath.Join(cacheDir, staging.HashPath("/conflict-s3")+".meta"), raw, 0o600); merr != nil {
					t.Fatal(merr)
				}
				cache, err = staging.NewWriteBackCache(cacheDir)
				if err != nil {
					t.Fatal(err)
				}
			}

			w := &Writeback{
				opts:       Options{Client: cl, Policy: PolicyCloseSync},
				wbCache:    cache,
				preload:    fileSize,
				liveByPath: make(map[string]map[*bufferingHandle]struct{}),
				liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
			}
			wb := writebuffer.NewWriteBuffer("/conflict-s3", 0, writebuffer.DefaultPartSize)
			if _, err := wb.Write(0, bytes.Repeat([]byte("z"), int(fileSize))); err != nil {
				t.Fatal(err)
			}
			h := &bufferingHandle{
				w:            w,
				path:         "/conflict-s3",
				flags:        uint32(syscall.O_RDWR),
				isNew:        false,
				landed:       true,
				baseLoaded:   true,
				baseRev:      3,
				baseSize:     fileSize,
				storageClass: client.StorageTypeS3,
				buf:          wb,
			}
			w.track(h)

			if err := h.Write(context.Background(), 0, []byte("patch-over-foreign")); err != nil {
				t.Fatal(err)
			}
			if err := h.commitLocked(context.Background()); err == nil {
				t.Fatal("commitLocked succeeded over foreign revision with terminal wbCache fence")
			}
			if patchCalls.Load() != 0 {
				t.Fatalf("commitPatched ran %d times despite terminal wbCache fence", patchCalls.Load())
			}
			gotMeta, ok := cache.GetMeta("/conflict-s3")
			if !ok || gotMeta.Kind != staging.PendingConflict || gotMeta.ModeOutcomeUnknown != unknown {
				t.Fatalf("terminal wbCache fence lost or mutated: ok=%v meta=%+v", ok, gotMeta)
			}
		})
	}
}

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

func TestInlineAndPatchedCommitPreserveConcurrentExistingFileChmodAndRetryFailure(t *testing.T) {
	for _, hadInitialMode := range []bool{true, false} {
		name := "commitInline-with-initial-mode"
		if !hadInitialMode {
			name = "commitInline-without-initial-mode"
		}
		t.Run(name, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}

			var remoteMode atomic.Uint32
			remoteMode.Store(0o644)
			putEntered := make(chan struct{})
			releasePut := make(chan struct{})
			chmod700Entered := make(chan struct{})
			releaseChmod700 := make(chan struct{})
			var putOnce, chmodOnce sync.Once

			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPut:
					_, _ = io.Copy(io.Discard, r.Body)
					putOnce.Do(func() { close(putEntered) })
					<-releasePut
					rw.Header().Set("X-Dat9-Revision", "2")
					rw.WriteHeader(http.StatusOK)
				case r.Method == http.MethodPost && r.URL.RawQuery == "chmod":
					var req struct {
						Mode uint32 `json:"mode"`
					}
					if derr := json.NewDecoder(r.Body).Decode(&req); derr != nil {
						t.Error(derr)
					}
					if req.Mode == 0o700 {
						chmodOnce.Do(func() { close(chmod700Entered) })
						<-releaseChmod700
					}
					remoteMode.Store(req.Mode)
					rw.Header().Set("X-Dat9-Revision", "2")
					rw.WriteHeader(http.StatusOK)
				default:
					rw.Header().Set("X-Dat9-Revision", "2")
					rw.WriteHeader(http.StatusOK)
				}
			}))
			t.Cleanup(server.Close)
			t.Cleanup(func() {
				closeIfOpen := func(ch chan struct{}) {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
				closeIfOpen(releasePut)
				closeIfOpen(releaseChmod700)
			})

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(1 << 20)
			w := &Writeback{
				opts:       Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger},
				wbCache:    cache,
				preload:    1 << 20,
				liveByPath: make(map[string]map[*bufferingHandle]struct{}),
				liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
			}

			if hadInitialMode {
				if err := cache.PutWithBaseRevAndMode("/mode", []byte("cached"), 6, staging.PendingOverwrite, 1, 0o600, true); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := cache.PutWithBaseRev("/mode", []byte("cached"), 6, staging.PendingOverwrite, 1); err != nil {
					t.Fatal(err)
				}
			}
			meta, _ := cache.GetMeta("/mode")

			// Two existing-file handles sharing objGen == 0.
			hA := &bufferingHandle{
				w:                       w,
				path:                    "/mode",
				flags:                   uint32(syscall.O_RDWR),
				isNew:                   false,
				landed:                  true,
				baseRev:                 1,
				baseSize:                6,
				objGen:                  0,
				stagedCacheGen:          meta.PutGen(),
				supersededPendingGen:    meta.PutGen(),
				supersededPendingSource: pendingGenCache,
			}
			hB := &bufferingHandle{
				w:        w,
				path:     "/mode",
				flags:    uint32(syscall.O_RDWR),
				isNew:    false,
				landed:   true,
				baseRev:  1,
				baseSize: 6,
				objGen:   0,
			}
			w.track(hA)
			w.track(hB)

			if err := hA.Write(context.Background(), 0, []byte("inline-v2")); err != nil {
				t.Fatal(err)
			}

			commitDone := make(chan error, 1)
			go func() {
				commitDone <- hA.commitInline(context.Background())
			}()

			select {
			case <-putEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for hA PUT")
			}

			// Issue fchmod(hB, 0700) while hA's PUT is in flight.
			if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: hB, HasMode: true, Mode: 0o700}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected backend fallback during cached fchmod")
				return fs.Result{}, nil
			}); err != nil {
				t.Fatalf("fchmod(hB, 0700) failed: %v", err)
			}
			curMeta, ok := cache.GetMeta("/mode")
			if !ok || curMeta.Mode != 0o700 {
				t.Fatalf("wbCache mode after fchmod(hB, 0700) = %+v (ok=%v), want 0700", curMeta, ok)
			}

			// Release hA's PUT and hold ChmodCtx(0700) so we ALSO race a pathname chmod(0750)
			// while ChmodCtx(0700) is on the wire!
			close(releasePut)
			select {
			case <-chmod700Entered:
			case err := <-commitDone:
				t.Fatalf("commitInline returned before publishing concurrent 0700 mode: %v (remote=%04o)", err, remoteMode.Load())
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for ChmodCtx(0700)")
			}

			if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o750}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected backend fallback during in-flight ChmodCtx")
				return fs.Result{}, nil
			}); err != nil {
				t.Fatalf("pathname chmod(0750) failed: %v", err)
			}
			close(releaseChmod700)

			select {
			case err := <-commitDone:
				if err != nil {
					t.Fatalf("commitInline failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for commitInline completion")
			}

			if cache.HasMeta("/mode") {
				t.Fatal("wbCache entry should be retired after newest concurrent mode landed")
			}
			if got := remoteMode.Load(); got != 0o750 {
				t.Fatalf("final remote mode = %04o, want 0750", got)
			}
		})
	}

	t.Run("commitPatched-concurrent-existing-file-fchmod", func(t *testing.T) {
		const threshold = int64(1024)
		const fileSize = int64(2048)

		var remoteMode atomic.Uint32
		remoteMode.Store(0o640)
		patchEntered := make(chan struct{})
		releasePatch := make(chan struct{})
		var patchOnce sync.Once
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
				patchOnce.Do(func() { close(patchEntered) })
				<-releasePatch
				rw.Header().Set("ETag", `"etag-1"`)
				rw.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/uploads/") && strings.HasSuffix(r.URL.Path, "/complete"):
				rw.Header().Set("X-Dat9-Revision", "4")
				rw.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPost && r.URL.RawQuery == "chmod":
				var req struct {
					Mode uint32 `json:"mode"`
				}
				if derr := json.NewDecoder(r.Body).Decode(&req); derr != nil {
					t.Error(derr)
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
		t.Cleanup(func() {
			select {
			case <-releasePatch:
			default:
				close(releasePatch)
			}
		})

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(threshold)
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		w := &Writeback{
			opts:       Options{Client: cl, Policy: PolicyCloseSync},
			wbCache:    cache,
			preload:    fileSize,
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}

		if err := cache.PutWithBaseRevAndMode("/mode", bytes.Repeat([]byte("a"), int(fileSize)), fileSize, staging.PendingOverwrite, 3, 0o600, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/mode")
		if updated, merr := cache.MarkChmodPending("/mode", meta.Generation); merr != nil || !updated {
			t.Fatalf("MarkChmodPending: updated=%v err=%v", updated, merr)
		}

		hA := &bufferingHandle{
			w:                       w,
			path:                    "/mode",
			flags:                   uint32(syscall.O_RDWR),
			isNew:                   false,
			landed:                  true,
			baseRev:                 3,
			baseSize:                fileSize,
			objGen:                  0,
			storageClass:            client.StorageTypeS3,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		hB := &bufferingHandle{
			w:        w,
			path:     "/mode",
			flags:    uint32(syscall.O_RDWR),
			isNew:    false,
			landed:   true,
			baseRev:  3,
			baseSize: fileSize,
			objGen:   0,
		}
		w.track(hA)
		w.track(hB)

		if err := hA.Write(context.Background(), 0, []byte("patched!")); err != nil {
			t.Fatal(err)
		}

		commitDone := make(chan error, 1)
		go func() {
			commitDone <- hA.commitLocked(context.Background())
		}()

		select {
		case <-patchEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for patch part PUT")
		}

		if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: hB, HasMode: true, Mode: 0o700}, func(context.Context, *fs.Op) (fs.Result, error) {
			t.Error("unexpected backend fallback")
			return fs.Result{}, nil
		}); err != nil {
			t.Fatalf("fchmod(hB, 0700) failed: %v", err)
		}
		close(releasePatch)

		select {
		case err := <-commitDone:
			if err != nil {
				t.Fatalf("commitLocked failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for commitLocked")
		}
		if cache.HasMeta("/mode") {
			t.Fatal("wbCache entry should be retired after commitPatched mode publish")
		}
		if got := remoteMode.Load(); got != 0o700 {
			t.Fatalf("remote mode = %04o, want 0700", got)
		}
	})

	for _, boundary := range []string{"Sync", "Flush", "DrainFlush", "Release"} {
		t.Run("post-commit-chmod-failure-retries-on-"+boundary, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}

			var failChmod atomic.Bool
			failChmod.Store(true)
			var remoteMode atomic.Uint32
			remoteMode.Store(0o644)

			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPut:
					_, _ = io.Copy(io.Discard, r.Body)
					rw.Header().Set("X-Dat9-Revision", "2")
					rw.WriteHeader(http.StatusOK)
				case r.Method == http.MethodPost && r.URL.RawQuery == "chmod":
					if failChmod.Load() {
						http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
						return
					}
					var req struct {
						Mode uint32 `json:"mode"`
					}
					if derr := json.NewDecoder(r.Body).Decode(&req); derr != nil {
						t.Error(derr)
					}
					remoteMode.Store(req.Mode)
					rw.Header().Set("X-Dat9-Revision", "2")
					rw.WriteHeader(http.StatusOK)
				default:
					rw.Header().Set("X-Dat9-Revision", "2")
					rw.WriteHeader(http.StatusOK)
				}
			}))
			t.Cleanup(server.Close)

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(1 << 20)
			w := &Writeback{
				opts:       Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger},
				wbCache:    cache,
				preload:    1 << 20,
				liveByPath: make(map[string]map[*bufferingHandle]struct{}),
				liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
			}

			if err := cache.PutWithBaseRevAndMode("/mode", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o700, true); err != nil {
				t.Fatal(err)
			}
			meta, _ := cache.GetMeta("/mode")

			h := &bufferingHandle{
				w:                       w,
				path:                    "/mode",
				flags:                   uint32(syscall.O_RDWR),
				isNew:                   false,
				landed:                  true,
				baseRev:                 1,
				baseSize:                2,
				stagedCacheGen:          meta.PutGen(),
				supersededPendingGen:    meta.PutGen(),
				supersededPendingSource: pendingGenCache,
			}
			w.track(h)

			if err := h.Write(context.Background(), 0, []byte("v2")); err != nil {
				t.Fatal(err)
			}
			if err := h.commitInline(context.Background()); err == nil {
				t.Fatal("commitInline succeeded despite ChmodCtx 500 failure")
			}

			retained, ok := cache.GetMeta("/mode")
			if !ok || retained.Kind != staging.PendingChmod || retained.Mode != 0o700 {
				t.Fatalf("wbCache after ChmodCtx failure = %+v (ok=%v), want PendingChmod 0700", retained, ok)
			}
			if h.dirty {
				t.Fatal("expected h.dirty to be false after payload PUT succeeded")
			}

			failChmod.Store(false)
			var retryErr error
			switch boundary {
			case "Sync":
				retryErr = h.Sync(context.Background())
			case "Flush":
				retryErr = h.Flush(context.Background())
			case "DrainFlush":
				retryErr = h.DrainFlush(context.Background())
			case "Release":
				retryErr = h.Release(context.Background())
			}
			if retryErr != nil {
				t.Fatalf("%s retry failed: %v", boundary, retryErr)
			}
			if got := remoteMode.Load(); got != 0o700 {
				t.Fatalf("remote mode after %s retry = %04o, want 0700", boundary, got)
			}
			if cache.HasMeta("/mode") {
				t.Fatalf("wbCache PendingChmod not retired after %s retry succeeded", boundary)
			}
		})
	}

	t.Run("applyPendingModeGuarded-does-not-clobber-newer-sibling-modeSeq", func(t *testing.T) {
		chmodEntered := make(chan struct{})
		releaseChmod := make(chan struct{})
		var enterOnce sync.Once

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
				enterOnce.Do(func() { close(chmodEntered) })
				<-releaseChmod
			}
			rw.Header().Set("X-Dat9-Revision", "2")
			rw.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() {
			select {
			case <-releaseChmod:
			default:
				close(releaseChmod)
			}
		})

		cl := newTestClient(server.URL)
		w := &Writeback{
			opts:       Options{Client: cl, Policy: PolicyCloseSync},
			liveByPath: make(map[string]map[*bufferingHandle]struct{}),
			liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
		}
		hA := &bufferingHandle{
			w:      w,
			path:   "/mode",
			flags:  uint32(syscall.O_RDWR),
			landed: true,
			objGen: 7,
		}
		hB := &bufferingHandle{
			w:              w,
			path:           "/mode",
			flags:          uint32(syscall.O_RDWR),
			landed:         true,
			dirty:          true,
			objGen:         7,
			pendingMode:    0o755,
			hasPendingMode: true,
		}
		w.track(hA)
		w.track(hB)

		reqMode := uint32(0o600)
		done := make(chan error, 1)
		go func() {
			_, gerr := hA.applyPendingModeGuarded(context.Background(), true, "", &reqMode)
			done <- gerr
		}()

		select {
		case <-chmodEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for ChmodCtx")
		}

		// Simulate a newer sibling mode update advancing hA.modeSeq while hA's RPC is on the wire.
		w.propagateSiblingDeferredMode(7, hB, 0o755, false)
		close(releaseChmod)

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("applyPendingModeGuarded failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for applyPendingModeGuarded")
		}

		hB.mu.Lock()
		gotMode, gotHas := hB.pendingMode, hB.hasPendingMode
		hB.mu.Unlock()
		if !gotHas || gotMode != 0o755 {
			t.Fatalf("stale applyPendingModeGuarded overwrote newer sibling mode: has=%v mode=%04o, want 0755", gotHas, gotMode)
		}
	})
}
