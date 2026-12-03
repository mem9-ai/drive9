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
	"github.com/mem9-ai/drive9/pkg/extensions/core"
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

			chmod750Done := make(chan error, 1)
			go func() {
				_, cerr := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o750}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
					if err := cl.ChmodCtx(ctx, "/mode", op.Mode&0o777); err != nil {
						return fs.Result{}, err
					}
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: op.Mode & 0o7777, Size: 9}}, nil
				})
				chmod750Done <- cerr
			}()
			close(releaseChmod700)

			select {
			case err := <-commitDone:
				if err != nil {
					t.Fatalf("commitInline failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for commitInline completion")
			}
			select {
			case err := <-chmod750Done:
				if err != nil {
					t.Fatalf("pathname chmod(0750) failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for pathname chmod(0750)")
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

			backend := testbackend.NewBackend()
			backend.Seed("/mode", []byte("v0"))
			var failChmod atomic.Bool
			failChmod.Store(true)

			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
					http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
					return
				}
				backend.ServeHTTP(rw, r)
			}))
			t.Cleanup(server.Close)

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(1 << 20)
			w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = w.Stop(context.Background())
			})
			term, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			chain, err := fs.NewChain(w, term)
			if err != nil {
				t.Fatal(err)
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

			const wantPayload = "v2-longer-contents!"
			if err := h.Write(context.Background(), 0, []byte(wantPayload)); err != nil {
				t.Fatal(err)
			}
			if err := h.commitInline(context.Background()); err == nil {
				t.Fatal("commitInline succeeded despite ChmodCtx 500 failure")
			}

			retained, ok := cache.GetMeta("/mode")
			if !ok || retained.Kind != staging.PendingChmod || retained.Mode != 0o700 || retained.Size != int64(len(wantPayload)) {
				t.Fatalf("wbCache after ChmodCtx failure = %+v (ok=%v), want PendingChmod 0700 size=%d", retained, ok, len(wantPayload))
			}
			if _, hasStaleData := cache.Get("/mode"); hasStaleData {
				t.Fatal("wbCache retained superseded v1 payload after transitioning to PendingChmod")
			}
			if h.dirty {
				t.Fatal("expected h.dirty to be false after payload PUT succeeded")
			}

			// Clean sibling handle Read must see landed v2, never stale cached v1.
			siblingReader := &bufferingHandle{
				w:        w,
				path:     "/mode",
				flags:    uint32(syscall.O_RDONLY),
				landed:   true,
				baseRev:  2,
				baseSize: int64(len(wantPayload)),
			}
			w.track(siblingReader)
			readBuf := make([]byte, 64)
			n, readErr := siblingReader.Read(context.Background(), 0, readBuf)
			if readErr != nil || string(readBuf[:n]) != wantPayload {
				t.Fatalf("sibling Read got %q (err=%v), want %q", string(readBuf[:n]), readErr, wantPayload)
			}

			// Fresh O_RDONLY open via chain must read remote v2 while seeing pending mode 0700 and size 19.
			openRes, openErr := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: "/mode", Flags: uint32(syscall.O_RDONLY)})
			if openErr != nil {
				t.Fatalf("O_RDONLY open failed: %v", openErr)
			}
			if openRes.Attr == nil || openRes.Attr.Mode&0o777 != 0o700 || openRes.Attr.Size != int64(len(wantPayload)) {
				t.Fatalf("O_RDONLY open attr = %+v, want mode 0700 size %d", openRes.Attr, len(wantPayload))
			}
			openBuf := make([]byte, 64)
			on, oerr := openRes.Handle.Read(context.Background(), 0, openBuf)
			_ = openRes.Handle.Release(context.Background())
			if oerr != nil || string(openBuf[:on]) != wantPayload {
				t.Fatalf("O_RDONLY open Read got %q (err=%v), want %q", string(openBuf[:on]), oerr, wantPayload)
			}

			// GetAttr must report updated size 19 and pending mode 0700.
			statRes, statErr := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/mode"})
			if statErr != nil || statRes.Attr == nil || statRes.Attr.Size != int64(len(wantPayload)) || statRes.Attr.Mode&0o777 != 0o700 {
				t.Fatalf("OpGetAttr = %+v (err=%v), want mode 0700 size %d", statRes.Attr, statErr, len(wantPayload))
			}

			// Writable sibling preload (ensureBuffer) must also load v2, never stale v1.
			if boundary == "Flush" {
				rwSibling := &bufferingHandle{
					w:        w,
					path:     "/mode",
					flags:    uint32(syscall.O_RDWR),
					landed:   true,
					baseRev:  2,
					baseSize: int64(len(wantPayload)),
				}
				w.track(rwSibling)
				if err := rwSibling.ensureBuffer(context.Background()); err != nil {
					t.Fatalf("rwSibling ensureBuffer failed: %v", err)
				}
				if gotPreload := string(rwSibling.buf.Bytes()); gotPreload != wantPayload {
					t.Fatalf("rwSibling ensureBuffer preloaded %q, want %q", gotPreload, wantPayload)
				}
				_ = rwSibling.Release(context.Background())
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
			node, nok := backend.Node("/mode")
			if !nok || node.Mode&0o777 != 0o700 || string(node.Data) != wantPayload {
				t.Fatalf("remote node after %s retry = %+v (ok=%v), want mode 0700 data %q", boundary, node, nok, wantPayload)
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

func TestPostCommitModeGenerationPreservesNewerHandleModeAndRecoversConflict(t *testing.T) {
	t.Run("newer-handle-mode-survives-non-mode-cache-gen-bump-and-chmod-500", func(t *testing.T) {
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
		var failChmod atomic.Bool
		failChmod.Store(true)
		putEntered := make(chan struct{})
		releasePut := make(chan struct{})
		var putOnce sync.Once

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				putOnce.Do(func() { close(putEntered) })
				<-releasePut
			}
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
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

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		if err := cache.PutWithBaseRevAndMode("/mode", []byte("v1"), 2, staging.PendingNew, 0, 0o600, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/mode")

		h := &bufferingHandle{
			w:                       w,
			path:                    "/mode",
			flags:                   uint32(syscall.O_RDWR),
			isNew:                   true,
			baseSize:                2,
			pendingMode:             0o755,
			hasPendingMode:          true,
			modeSeq:                 2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v2-exec")); err != nil {
			t.Fatal(err)
		}

		commitDone := make(chan error, 1)
		go func() {
			commitDone <- h.commitInline(context.Background())
		}()
		select {
		case <-putEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for PUT")
		}

		// Non-mode Generation bump on the cached entry while PUT is in flight:
		// must NOT clobber h's newer pendingMode 0755 back to cached 0600.
		if err := cache.RebasePendingNew("/mode", 1); err != nil {
			t.Fatal(err)
		}
		close(releasePut)

		select {
		case cerr := <-commitDone:
			if cerr == nil {
				t.Fatal("expected commitInline to fail when ChmodCtx returns 500")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for commitInline")
		}

		retained, ok := cache.GetMeta("/mode")
		if !ok || retained.Kind != staging.PendingChmod || retained.Mode != 0o755 {
			t.Fatalf("wbCache after ChmodCtx 500 = %+v (ok=%v), want PendingChmod 0755", retained, ok)
		}

		failChmod.Store(false)
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("Flush retry failed: %v", err)
		}
		node, nok := backend.Node("/mode")
		if !nok || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote node after Flush retry = %+v (ok=%v), want mode 0755", node, nok)
		}
		if cache.HasMeta("/mode") {
			t.Fatal("wbCache PendingChmod should be retired after retry succeeded")
		}
	})

	t.Run("uploader-consumes-pending-chmod-then-newer-remote-chmod-not-clobbered", func(t *testing.T) {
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
		backend.Seed("/mode", []byte("v0"))
		var failChmod atomic.Bool
		failChmod.Store(true)

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })
		term, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		chain, err := fs.NewChain(w, term)
		if err != nil {
			t.Fatal(err)
		}

		if err := cache.PutWithBaseRevAndMode("/mode", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o700, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/mode")

		h := &bufferingHandle{
			w:                       w,
			path:                    "/mode",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v2-body")); err != nil {
			t.Fatal(err)
		}
		if err := h.commitInline(context.Background()); err == nil {
			t.Fatal("expected ChmodCtx 500 failure")
		}

		// Uploader consumes PendingChmod(0700) and retires wbCache, then a clean
		// pathname chmod(0644) updates the remote mode to 0644.
		failChmod.Store(false)
		if err := w.uploader.UploadSync(context.Background(), "/mode"); err != nil {
			t.Fatalf("uploader UploadSync failed: %v", err)
		}
		if _, err := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o644}); err != nil {
			t.Fatalf("pathname chmod(0644) failed: %v", err)
		}

		// Subsequent handle Flush/Sync must NOT overwrite 0644 with stale 0700.
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("Flush after uploader retirement failed: %v", err)
		}
		if err := h.Sync(context.Background()); err != nil {
			t.Fatalf("Sync after uploader retirement failed: %v", err)
		}
		node, nok := backend.Node("/mode")
		if !nok || node.Mode&0o777 != 0o644 {
			t.Fatalf("remote mode after handle retry = %+v (ok=%v), want 0644", node, nok)
		}
	})

	t.Run("recovering-pending-conflict-transitions-to-pending-chmod-and-retires", func(t *testing.T) {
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
		backend.Seed("/conflict", []byte("v0"))
		var failChmod atomic.Bool
		failChmod.Store(true)

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
			}
			backend.ServeHTTP(rw, r)
		}))
		t.Cleanup(server.Close)

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		if err := cache.PutWithBaseRevAndMode("/conflict", []byte("conflicted-v1"), 13, staging.PendingConflict, 1, 0o700, true); err != nil {
			t.Fatal(err)
		}
		conflictMeta, _ := cache.GetMeta("/conflict")

		h := &bufferingHandle{
			w:                       w,
			path:                    "/conflict",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                13,
			stagedCacheGen:          conflictMeta.PutGen(),
			supersededPendingGen:    conflictMeta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("recovered-v2-full")); err != nil {
			t.Fatal(err)
		}

		if err := h.commitInline(context.Background()); err == nil {
			t.Fatal("expected ChmodCtx 500 failure after recovering PUT")
		}
		afterPut, ok := cache.GetMeta("/conflict")
		if !ok || afterPut.Kind != staging.PendingChmod || afterPut.Mode != 0o700 {
			t.Fatalf("wbCache after recovering PUT + ChmodCtx 500 = %+v (ok=%v), want PendingChmod 0700", afterPut, ok)
		}

		failChmod.Store(false)
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("retry Flush after recovering PendingConflict failed: %v", err)
		}
		if cache.HasMeta("/conflict") {
			t.Fatal("wbCache entry should be retired after retry Flush succeeded")
		}
		node, nok := backend.Node("/conflict")
		if !nok || string(node.Data) != "recovered-v2-full" || node.Mode&0o777 != 0o700 {
			t.Fatalf("remote node = %+v (ok=%v), want recovered-v2-full mode 0700", node, nok)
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

func TestPostCommitModeContextCancellationAndRetargetSafety(t *testing.T) {
	for _, lockKind := range []string{"uploader-gate", "path-lock"} {
		t.Run("retry-flush-respects-ctx-on-"+lockKind, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed("/f", []byte("new"))
			server := httptest.NewServer(backend)
			t.Cleanup(server.Close)

			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.PutWithBaseRevAndMode("/f", []byte("old"), 3, staging.PendingOverwrite, 1, 0o700, true); err != nil {
				t.Fatal(err)
			}
			m, _ := cache.GetMeta("/f")
			if ok, _, _, _, merr := cache.MarkChmodPendingIfPutGeneration("/f", m.PutGen(), 3, 0o700, true, m.ModeGeneration); merr != nil || !ok {
				t.Fatalf("MarkChmodPendingIfPutGeneration = %v, %v", ok, merr)
			}
			afterMark, _ := cache.GetMeta("/f")

			cl := newTestClient(server.URL)
			w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			h := &bufferingHandle{
				w:                      w,
				path:                   "/f",
				flags:                  uint32(syscall.O_RDWR),
				landed:                 true,
				postCommitModePending:  true,
				postCommitCachePutGen:  m.PutGen(),
				postCommitOrigCacheGen: m.Generation,
				postCommitCacheModeGen: afterMark.ModeGeneration,
				postCommitLandedSize:   3,
				postCommitModePath:     "/f",
			}
			w.track(h)

			var releaseHeld func()
			if lockKind == "uploader-gate" {
				releaseHeld = w.uploader.acquirePath("/f")
			} else {
				releaseHeld = w.pathLocks.lock("/f")
			}
			released := false
			t.Cleanup(func() {
				if !released {
					releaseHeld()
				}
			})

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			done := make(chan error, 1)
			go func() {
				done <- h.Flush(ctx)
			}()
			select {
			case ferr := <-done:
				if ferr == nil {
					t.Fatal("expected canceled Flush to return non-nil error")
				}
			case <-time.After(200 * time.Millisecond):
				t.Fatalf("canceled Flush blocked on held %s", lockKind)
			}

			// Obligation must remain intact after canceled foreground wait.
			if !cache.HasMeta("/f") {
				t.Fatal("wbCache PendingChmod was prematurely dropped on canceled Flush")
			}
			releaseHeld()
			released = true

			if err := h.Flush(context.Background()); err != nil {
				t.Fatalf("follow-up Flush after releasing %s failed: %v", lockKind, err)
			}
			node, nok := backend.Node("/f")
			if !nok || node.Mode&0o777 != 0o700 {
				t.Fatalf("remote node after retry = %+v (ok=%v), want mode 0700", node, nok)
			}
			if cache.HasMeta("/f") {
				t.Fatal("wbCache PendingChmod not retired after successful retry")
			}
		})
	}

	t.Run("initial-commitInline-ctx-canceled-at-lock-wait-cleans-stale-cache-and-arms-retry", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o700, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/f")

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache, InterruptibleCommits: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		reachedLockWait := make(chan struct{})
		var gateOnce sync.Once
		gateHook := func(gate string) {
			if gate == "chmod:afterUploaderLock" {
				gateOnce.Do(func() { close(reachedLockWait) })
			}
		}
		w.testGateHook.Store(&gateHook)
		t.Cleanup(func() { w.testGateHook.Store(nil) })

		h := &bufferingHandle{
			w:                       w,
			path:                    "/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		const want = "v2-after-cancel!"
		if err := h.Write(context.Background(), 0, []byte(want)); err != nil {
			t.Fatal(err)
		}

		// Hold pathLocks("/f") so PUT succeeds (PUT does not hold pathLocks)
		// and reconcilePostCommitMode blocks at lockChmodTarget until ctx cancels.
		heldUnlock := w.pathLocks.lock("/f")
		heldReleased := false
		t.Cleanup(func() {
			if !heldReleased {
				heldUnlock()
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		commitErrCh := make(chan error, 1)
		go func() {
			commitErrCh <- h.commitInline(ctx)
		}()
		select {
		case <-reachedLockWait:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for reconcilePostCommitMode lock wait")
		}
		cancel()

		select {
		case cerr := <-commitErrCh:
			if cerr == nil {
				t.Fatal("expected commitInline to fail when ctx canceled before ChmodCtx")
			}
		case <-time.After(200 * time.Millisecond):
			t.Fatal("commitInline blocked on pathLocks despite canceled ctx")
		}

		// Even though lockChmodTarget was interrupted by ctx, stale v1 must be
		// dropped and PendingChmod(0700) + postCommitModePending must be armed!
		if _, hasStale := cache.Get("/f"); hasStale {
			t.Fatal("stale v1 payload remained in wbCache after initial commitInline lock-wait cancel")
		}
		retained, ok := cache.GetMeta("/f")
		if !ok || retained.Kind != staging.PendingChmod || retained.Mode != 0o700 || retained.Size != int64(len(want)) {
			t.Fatalf("wbCache after cancel = %+v (ok=%v), want PendingChmod 0700 size=%d", retained, ok, len(want))
		}

		heldUnlock()
		heldReleased = true

		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("retry Flush failed: %v", err)
		}
		node, nok := backend.Node("/f")
		if !nok || string(node.Data) != want || node.Mode&0o777 != 0o700 {
			t.Fatalf("remote node = %+v (ok=%v), want %q mode 0700", node, nok, want)
		}
		if cache.HasMeta("/f") {
			t.Fatal("wbCache PendingChmod not retired after retry Flush")
		}
	})

	t.Run("retargeted-handle-chmod-failure-does-not-mutate-old-commitPath-cache", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/old", []byte("v0"))
		backend.Seed("/moved", []byte("v2"))
		var failChmod atomic.Bool
		failChmod.Store(true)
		putDone := make(chan struct{})
		allowAfterPut := make(chan struct{})
		var putOnce sync.Once

		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
				http.Error(rw, "transient chmod failure", http.StatusInternalServerError)
				return
			}
			backend.ServeHTTP(rw, r)
			if r.Method == http.MethodPut {
				putOnce.Do(func() {
					close(putDone)
					<-allowAfterPut
				})
			}
		}))
		t.Cleanup(server.Close)
		t.Cleanup(func() {
			select {
			case <-allowAfterPut:
			default:
				close(allowAfterPut)
			}
		})

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/old", []byte("replacement"), 11, staging.PendingNew, 0, 0o600, true); err != nil {
			t.Fatal(err)
		}
		oldMeta, _ := cache.GetMeta("/old")

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:                       w,
			path:                    "/old",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			pendingMode:             0o755,
			hasPendingMode:          true,
			modeSeq:                 1,
			stagedCacheGen:          oldMeta.PutGen(),
			supersededPendingGen:    oldMeta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v2")); err != nil {
			t.Fatal(err)
		}

		commitErrCh := make(chan error, 1)
		go func() {
			commitErrCh <- h.commitInline(context.Background())
		}()
		select {
		case <-putDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for PUT")
		}

		// Simulate h being retargeted to /moved before reconcilePostCommitMode runs,
		// while /old in wbCache still happens to hold oldMeta.PutGen().
		h.mu.Lock()
		h.path = "/moved"
		h.mu.Unlock()
		close(allowAfterPut)

		select {
		case cerr := <-commitErrCh:
			if cerr == nil {
				t.Fatal("expected ChmodCtx 500 failure on /moved")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for commitInline")
		}

		// /old's wbCache entry MUST remain PendingNew ("replacement") — never
		// mutated or deleted without holding /old's path lock!
		stillOld, ok := cache.GetMeta("/old")
		if !ok || stillOld.Kind != staging.PendingNew || stillOld.Mode != 0o600 {
			t.Fatalf("/old wbCache mutated across retarget = %+v (ok=%v), want PendingNew 0600", stillOld, ok)
		}
		if gotOldData, ok := cache.Get("/old"); !ok || string(gotOldData) != "replacement" {
			t.Fatalf("/old wbCache payload = %q (ok=%v), want replacement", string(gotOldData), ok)
		}

		failChmod.Store(false)
		if err := h.Flush(context.Background()); err != nil {
			t.Fatalf("retry Flush on /moved failed: %v", err)
		}
		movedNode, mok := backend.Node("/moved")
		if !mok || movedNode.Mode&0o777 != 0o755 {
			t.Fatalf("remote /moved = %+v (ok=%v), want mode 0755", movedNode, mok)
		}
	})

	t.Run("default-non-interruptible-initial-commitInline-with-pending-mode-detaches-from-canceled-caller", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode("/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o755, true); err != nil {
			t.Fatal(err)
		}
		meta, _ := cache.GetMeta("/f")

		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		h := &bufferingHandle{
			w:                       w,
			path:                    "/f",
			flags:                   uint32(syscall.O_RDWR),
			landed:                  true,
			baseRev:                 1,
			baseSize:                2,
			stagedCacheGen:          meta.PutGen(),
			supersededPendingGen:    meta.PutGen(),
			supersededPendingSource: pendingGenCache,
		}
		w.track(h)
		const want = "durable-with-mode"
		if err := h.Write(context.Background(), 0, []byte(want)); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := h.commitInline(ctx); err != nil {
			t.Fatalf("default non-interruptible commitInline failed with canceled caller: %v", err)
		}
		node, ok := backend.Node("/f")
		if !ok || string(node.Data) != want || node.Mode&0o777 != 0o755 {
			t.Fatalf("remote /f = %+v (ok=%v), want %q mode 0755", node, ok, want)
		}
		if cache.HasMeta("/f") {
			t.Fatal("wbCache entry should be retired after detached non-interruptible commit")
		}
	})

	t.Run("commit-queue-reconciles-newer-mode-generation-after-batch-mode-snapshot", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/q", []byte("seed"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ledger.Close)

		if err := ledger.Shadow.WriteFull("/q", []byte("queued"), 1); err != nil {
			t.Fatal(err)
		}
		putGen, err := ledger.Pending.PutWithBaseRevAndMode("/q", 6, staging.PendingOverwrite, 1, 0o600, true)
		if err != nil {
			t.Fatal(err)
		}
		beforeMeta, _ := ledger.Pending.GetMeta("/q")

		// Simulate a concurrent UpdateModeIfPutGeneration landing after BatchWrite
		// already captured beforeMeta.ModeGeneration (0600 -> 0644).
		updated, err := ledger.Pending.UpdateModeIfPutGeneration("/q", putGen, 0o644)
		if err != nil || !updated {
			t.Fatalf("UpdateModeIfPutGeneration = (%v, %v), want (true, nil)", updated, err)
		}

		cl := newTestClient(server.URL)
		if err := cl.ChmodCtx(context.Background(), "/q", 0o600); err != nil {
			t.Fatal(err)
		}
		cq := NewCommitQueue(cl, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
		t.Cleanup(cq.DrainAll)

		entry := &CommitEntry{
			Path:            "/q",
			BaseRev:         1,
			Size:            6,
			Kind:            staging.PendingOverwrite,
			Mode:            0o600,
			HasMode:         true,
			PendingIndexGen: putGen,
		}
		if err := cq.onCommitSuccessWithAppliedModeGen(entry, 1, 2, true, beforeMeta.ModeGeneration); err != nil {
			t.Fatalf("onCommitSuccessWithAppliedModeGen failed: %v", err)
		}
		node, ok := backend.Node("/q")
		if !ok || node.Mode&0o777 != 0o644 {
			t.Fatalf("remote /q mode = %04o (ok=%v), want 0644", node.Mode&0o777, ok)
		}
		if ledger.Pending.HasPending("/q") {
			t.Fatal("expected /q pending index retired after commit success")
		}
	})
}

func TestLookupDuringPendingOverwriteLandingPreservesCommittedSizeAndRev(t *testing.T) {
	backend := testbackend.NewBackend()
	backend.Seed("/config.lock", []byte{})

	headObservedPrePut := make(chan struct{})
	allowHeadReturn := make(chan struct{})
	var headOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		backend.ServeHTTP(rw, r)
		if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/config.lock" {
			headOnce.Do(func() {
				close(headObservedPrePut)
				<-allowHeadReturn
			})
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		select {
		case <-allowHeadReturn:
		default:
			close(allowHeadReturn)
		}
	})

	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const payload = "[core]\n\trepositoryformatversion = 0\n"
	if err := cache.PutWithBaseRevAndMode("/config.lock", []byte(payload), int64(len(payload)), staging.PendingOverwrite, 1, 0, false); err != nil {
		t.Fatal(err)
	}

	cl := newTestClient(server.URL)
	w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	type lookupOutcome struct {
		res fs.Result
		err error
	}
	lookupCh := make(chan lookupOutcome, 1)
	go func() {
		res, lerr := w.Do(context.Background(), &fs.Op{Kind: fs.OpLookup, Path: "/config.lock"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			st, serr := cl.StatCtx(ctx, op.Path)
			if serr != nil {
				return fs.Result{}, serr
			}
			return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: st.Mode & 0o7777, Size: st.Size, Rev: st.Revision}}, nil
		})
		lookupCh <- lookupOutcome{res: res, err: lerr}
	}()

	select {
	case <-headObservedPrePut:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Lookup HEAD against pre-PUT remote row")
	}

	if err := w.uploader.UploadSync(context.Background(), "/config.lock"); err != nil {
		t.Fatalf("UploadSync failed: %v", err)
	}
	if cache.HasMeta("/config.lock") {
		t.Fatal("expected UploadSync to retire /config.lock from wbCache")
	}

	node, ok := backend.Node("/config.lock")
	if !ok || node.Rev <= 1 {
		t.Fatalf("remote /config.lock = %+v (ok=%v), want committed rev > 1", node, ok)
	}

	close(allowHeadReturn)

	select {
	case out := <-lookupCh:
		if out.err != nil {
			t.Fatalf("OpLookup failed: %v", out.err)
		}
		if out.res.Attr == nil || out.res.Attr.Size != int64(len(payload)) || out.res.Attr.Rev != node.Rev {
			t.Fatalf("OpLookup attr = %+v, want Size=%d Rev=%d", out.res.Attr, len(payload), node.Rev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for OpLookup completion")
	}

	t.Run("foreign-same-path-replacement-preserves-replacement-attr", func(t *testing.T) {
		for _, opKind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
			backend := testbackend.NewBackend()
			backend.Seed("/f", []byte{})
			backend.Seed("/b", []byte("b"))

			headEntered := make(chan struct{})
			allowHeadReturn := make(chan struct{})
			var hooked atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead && r.URL.Path == "/v1/fs/f" && hooked.CompareAndSwap(false, true) {
					close(headEntered)
					<-allowHeadReturn
				}
				backend.ServeHTTP(rw, r)
			}))
			t.Cleanup(server.Close)
			t.Cleanup(func() {
				select {
				case <-allowHeadReturn:
				default:
					close(allowHeadReturn)
				}
			})

			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const fileA = "[core]\n\trepositoryformatversion = 0\n"
			if err := cache.PutWithBaseRevAndMode("/f", []byte(fileA), int64(len(fileA)), staging.PendingOverwrite, 1, 0, false); err != nil {
				t.Fatal(err)
			}

			cl := newTestClient(server.URL)
			w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			type statOut struct {
				res fs.Result
				err error
			}
			outCh := make(chan statOut, 1)
			go func() {
				res, serr := w.Do(context.Background(), &fs.Op{Kind: opKind, Path: "/f"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
					st, rerr := cl.StatCtx(ctx, op.Path)
					if rerr != nil {
						return fs.Result{}, rerr
					}
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: st.Mode & 0o7777, Size: st.Size, Rev: st.Revision, ResourceID: st.ResourceID}}, nil
				})
				outCh <- statOut{res: res, err: serr}
			}()

			select {
			case <-headEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for first HEAD")
			}

			// File A finishes uploading (populating w.landed["/f"] = {size: 36, rev: 10}),
			// and then another client renames 1-byte File B (rev = 1) onto "/f".
			if err := w.uploader.UploadSync(context.Background(), "/f"); err != nil {
				t.Fatalf("UploadSync A failed: %v", err)
			}
			stA, err := cl.StatCtx(context.Background(), "/f")
			if err != nil {
				t.Fatalf("StatCtx A failed: %v", err)
			}
			if err := cl.RenameCtx(context.Background(), "/b", "/f"); err != nil {
				t.Fatalf("foreign RenameCtx(/b -> /f) failed: %v", err)
			}
			stB, err := cl.StatCtx(context.Background(), "/f")
			if err != nil || stB.Revision != 1 || stB.Size != 1 || stB.ResourceID == "" || stB.ResourceID == stA.ResourceID {
				t.Fatalf("replaced stB = %+v (err=%v, stA=%+v), want 1 byte rev=1 distinct ResourceID", stB, err, stA)
			}

			close(allowHeadReturn)

			select {
			case out := <-outCh:
				if out.err != nil {
					t.Fatalf("%v failed: %v", opKind, out.err)
				}
				if out.res.Attr == nil || out.res.Attr.Size != 1 || out.res.Attr.Rev != 1 || out.res.Attr.ResourceID != stB.ResourceID {
					t.Fatalf("%v attr = %+v, want Size=1 Rev=1 ResourceID=%q", opKind, out.res.Attr, stB.ResourceID)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for stat completion")
			}
		}
	})

	t.Run("refetch-propagates-error-and-rejects-nil-attr", func(t *testing.T) {
		for _, opKind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
			for _, refetchErr := range []error{fs.ErrNotFound, syscall.EIO, nil} {
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				if err := cache.PutWithBaseRev("/f", []byte("landed"), 6, staging.PendingOverwrite, 1); err != nil {
					t.Fatal(err)
				}
				w := &Writeback{opts: Options{Client: newTestClient("http://127.0.0.1:1"), Policy: PolicyCloseSync}, wbCache: cache}
				w.landed = map[string]landedInfo{"/f": {rev: 10, size: 6, at: time.Now()}}
				calls := 0
				res, gotErr := w.Do(context.Background(), &fs.Op{Kind: opKind, Path: "/f"}, func(context.Context, *fs.Op) (fs.Result, error) {
					calls++
					if calls == 1 {
						cache.Remove("/f")
						return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 0, Rev: 0}}, nil
					}
					if refetchErr == nil {
						return fs.Result{}, nil
					}
					return fs.Result{}, refetchErr
				})
				if calls != 2 {
					t.Fatalf("%v calls = %d, want 2", opKind, calls)
				}
				wantErr := refetchErr
				if wantErr == nil {
					wantErr = syscall.EIO
				}
				if !errors.Is(gotErr, wantErr) {
					t.Fatalf("%v refetch err = %v (attr=%+v), want %v", opKind, gotErr, res.Attr, wantErr)
				}
			}
		}
	})

	t.Run("retire-during-post-stat-inode-probe-refetches-committed-attr", func(t *testing.T) {
		for _, opKind := range []fs.OpKind{fs.OpLookup, fs.OpGetAttr} {
			backend := testbackend.NewBackend()
			backend.Seed("/config.lock", []byte{})

			probeEntered := make(chan struct{})
			allowProbeResume := make(chan struct{})
			gate := &gatedInodeTable{entered: probeEntered, resume: allowProbeResume}
			server := httptest.NewServer(backend)
			t.Cleanup(server.Close)
			t.Cleanup(func() {
				select {
				case <-allowProbeResume:
				default:
					close(allowProbeResume)
				}
			})

			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			const payload = "[core]\n\trepositoryformatversion = 0\n"
			if err := cache.PutWithBaseRevAndMode("/config.lock", []byte(payload), int64(len(payload)), staging.PendingOverwrite, 1, 0, false); err != nil {
				t.Fatal(err)
			}

			cl := newTestClient(server.URL)
			w, err := New(Options{Client: cl, Policy: PolicyWriteBack, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })
			w.SetInodeTable(gate)

			var armOnce sync.Once
			type statOut struct {
				res fs.Result
				err error
			}
			outCh := make(chan statOut, 1)
			go func() {
				res, serr := w.Do(context.Background(), &fs.Op{Kind: opKind, Path: "/config.lock"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
					st, rerr := cl.StatCtx(ctx, op.Path)
					if rerr != nil {
						return fs.Result{}, rerr
					}
					armOnce.Do(func() { gate.armed.Store(true) })
					return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: st.Mode & 0o7777, Size: st.Size, Rev: st.Revision, ResourceID: st.ResourceID}}, nil
				})
				outCh <- statOut{res: res, err: serr}
			}()

			select {
			case <-probeEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for post-stat inode probe")
			}

			if err := w.uploader.UploadSync(context.Background(), "/config.lock"); err != nil {
				t.Fatalf("UploadSync failed: %v", err)
			}
			node, ok := backend.Node("/config.lock")
			if !ok || node.Rev <= 1 {
				t.Fatalf("remote /config.lock = %+v (ok=%v), want committed rev > 1", node, ok)
			}

			close(allowProbeResume)

			select {
			case out := <-outCh:
				if out.err != nil {
					t.Fatalf("%v failed: %v", opKind, out.err)
				}
				if out.res.Attr == nil || out.res.Attr.Size != int64(len(payload)) || out.res.Attr.Rev != node.Rev {
					t.Fatalf("%v attr = %+v, want Size=%d Rev=%d", opKind, out.res.Attr, len(payload), node.Rev)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for stat completion")
			}
		}
	})
}

type gatedInodeTable struct {
	fakeInodeTable
	armed           atomic.Bool
	entered, resume chan struct{}
}

func (g *gatedInodeTable) Ino(p string) (uint64, bool) {
	if g.armed.CompareAndSwap(true, false) {
		close(g.entered)
		<-g.resume
	}
	return g.fakeInodeTable.Ino(p)
}
