package writeback

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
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
)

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
		w.propagateSiblingDeferredMode(7, "/mode", hB, 0o755, false)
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

func TestPostCommitDoesNotReapplyConcurrentlyRetiredInheritedMode(t *testing.T) {
	for _, track := range []string{"wbCache", "PendingIndex"} {
		t.Run(track, func(t *testing.T) {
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
			backend.Seed("/retired", []byte("v0"))

			putEntered := make(chan struct{})
			releasePut := make(chan struct{})
			var putOnce sync.Once
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/retired" {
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

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(1 << 20)
			w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			var putGen uint64
			var src pendingGenSource
			if track == "wbCache" {
				if err := cache.PutWithBaseRevAndMode("/retired", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o600, true); err != nil {
					t.Fatal(err)
				}
				m, _ := cache.GetMeta("/retired")
				putGen = m.PutGen()
				src = pendingGenCache
			} else {
				if err := ledger.Shadow.WriteFull("/retired", []byte("v1"), 1); err != nil {
					t.Fatal(err)
				}
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/retired", 2, staging.PendingOverwrite, 1, 0o600, true); err != nil {
					t.Fatal(err)
				}
				m, _ := ledger.Pending.GetMeta("/retired")
				putGen = m.PutGen()
				src = pendingGenQueue
			}

			// h never called fchmod itself (hasPendingMode == false); it only observed
			// the pre-upload pending record at capturePostCommitModeSnap time.
			h := &bufferingHandle{
				w:                       w,
				path:                    "/retired",
				flags:                   uint32(syscall.O_RDWR),
				landed:                  true,
				baseRev:                 1,
				baseSize:                2,
				supersededPendingGen:    putGen,
				supersededPendingSource: src,
			}
			w.track(h)
			if err := h.Write(context.Background(), 0, []byte("v2-inline")); err != nil {
				t.Fatal(err)
			}

			commitDone := make(chan error, 1)
			go func() {
				commitDone <- h.commitInline(context.Background())
			}()

			select {
			case <-putEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for inline PUT")
			}

			// While h's PUT is on the wire, the older staged 0600 entry lands & retires,
			// and a subsequent chmod sets remote mode to 0755!
			if track == "wbCache" {
				cache.Remove("/retired")
			} else {
				ledger.Pending.Remove("/retired")
			}
			if err := cl.ChmodCtx(context.Background(), "/retired", 0o755); err != nil {
				t.Fatalf("ChmodCtx(0755) failed: %v", err)
			}

			close(releasePut)
			select {
			case cerr := <-commitDone:
				if cerr != nil {
					t.Fatalf("commitInline failed: %v", cerr)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for commitInline")
			}

			node, ok := backend.Node("/retired")
			if !ok || node.Mode&0o777 != 0o755 {
				t.Fatalf("remote mode after retired %s = %04o (ok=%v), want 0755 (not clobbered by stale 0600)", track, node.Mode&0o777, ok)
			}
		})
	}
}

func TestPostCommitReleaseTransientChmodFailureDrainsCleanly(t *testing.T) {
	for _, tc := range []struct {
		name           string
		withPriorCache bool
	}{
		{name: "flush-and-release-503-with-prior-cache", withPriorCache: true},
		{name: "release-503-without-prior-cache-installs-pending-chmod", withPriorCache: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			backend := testbackend.NewBackend()
			backend.Seed("/rel", []byte("v0"))

			var failChmod atomic.Bool
			failChmod.Store(true)
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" && failChmod.Load() {
					http.Error(rw, "transient 503", http.StatusServiceUnavailable)
					return
				}
				backend.ServeHTTP(rw, r)
			}))
			t.Cleanup(server.Close)

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(1 << 20)
			w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			stopped := false
			t.Cleanup(func() {
				if !stopped {
					_ = w.Stop(context.Background())
				}
			})

			h := &bufferingHandle{
				w:              w,
				path:           "/rel",
				flags:          uint32(syscall.O_RDWR),
				landed:         true,
				baseRev:        1,
				baseSize:       2,
				pendingMode:    0o700,
				hasPendingMode: true,
			}
			if tc.withPriorCache {
				if err := cache.PutWithBaseRevAndMode("/rel", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o700, true); err != nil {
					t.Fatal(err)
				}
				m, _ := cache.GetMeta("/rel")
				h.stagedCacheGen = m.PutGen()
				h.supersededPendingGen = m.PutGen()
				h.supersededPendingSource = pendingGenCache
			}
			w.track(h)
			if err := h.Write(context.Background(), 0, []byte("v2-release-body")); err != nil {
				t.Fatal(err)
			}

			if tc.withPriorCache {
				if ferr := h.commitInline(context.Background()); ferr == nil {
					t.Fatal("expected initial commitInline to fail on 503 chmod")
				}
			}
			// Release ALSO encounters 503 on chmod; it must persist PendingChmod and
			// submit to WriteBackUploader before closing h so DrainAll settles it!
			if rerr := h.Release(context.Background()); rerr == nil {
				t.Fatal("expected Release to report transient 503 chmod error")
			}

			// Server recovers; Stop() -> uploader.DrainAll() must apply 0700 and clear wbCache!
			failChmod.Store(false)
			if err := w.Stop(context.Background()); err != nil {
				t.Fatalf("Stop failed: %v", err)
			}
			stopped = true

			if reason, count := w.DrainPending(); reason != "" || count != 0 {
				t.Fatalf("DrainPending after Stop = (%q, %d), want empty", reason, count)
			}
			node, ok := backend.Node("/rel")
			if !ok || string(node.Data) != "v2-release-body" || node.Mode&0o777 != 0o700 {
				t.Fatalf("remote /rel = %+v (ok=%v), want v2-release-body mode 0700", node, ok)
			}
		})
	}
}

func TestPolicyCloseSyncFlushRetriesPendingWriteCacheAndChmod(t *testing.T) {
	for _, failStep := range []string{"put-503", "chmod-503"} {
		t.Run(failStep, func(t *testing.T) {
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			backend := testbackend.NewBackend()
			backend.Seed("/cs", []byte("v0"))

			var injectFail atomic.Bool
			injectFail.Store(true)
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if injectFail.Load() {
					if failStep == "put-503" && r.Method == http.MethodPut && r.URL.Path == "/v1/fs/cs" {
						http.Error(rw, "put 503", http.StatusServiceUnavailable)
						return
					}
					if failStep == "chmod-503" && r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
						http.Error(rw, "chmod 503", http.StatusServiceUnavailable)
						return
					}
				}
				backend.ServeHTTP(rw, r)
			}))
			t.Cleanup(server.Close)

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(1 << 20)
			w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			h := &bufferingHandle{
				w:              w,
				path:           "/cs",
				flags:          uint32(syscall.O_RDWR),
				landed:         true,
				baseRev:        1,
				baseSize:       2,
				pendingMode:    0o750,
				hasPendingMode: true,
			}
			w.track(h)
			if err := h.Write(context.Background(), 0, []byte("close-sync-v1")); err != nil {
				t.Fatal(err)
			}
			if ferr := h.Flush(context.Background()); ferr == nil {
				t.Fatalf("expected first Flush to fail on %s", failStep)
			}

			injectFail.Store(false)
			if ferr := h.Flush(context.Background()); ferr != nil {
				t.Fatalf("second Flush retry failed: %v", ferr)
			}
			if cache.HasMeta("/cs") {
				t.Fatal("expected second Flush to retire wbCache entry")
			}
			node, ok := backend.Node("/cs")
			if !ok || string(node.Data) != "close-sync-v1" || node.Mode&0o777 != 0o750 {
				t.Fatalf("remote /cs = %+v (ok=%v), want close-sync-v1 mode 0750", node, ok)
			}
		})
	}
}

func TestPostCommitLedgerPendingModeWinsOverShadowedWriteCache(t *testing.T) {
	for _, ledgerHasMode := range []bool{false, true} {
		name := "ledger-no-mode"
		if ledgerHasMode {
			name = "ledger-explicit-0640"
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

			backend := testbackend.NewBackend()
			backend.Seed("/shadowed", []byte("v0"))
			server := httptest.NewServer(backend)
			t.Cleanup(server.Close)

			cl := newTestClient(server.URL)
			cl.SetSmallFileThresholdForTests(1 << 20)
			if err := cl.ChmodCtx(context.Background(), "/shadowed", 0o600); err != nil {
				t.Fatal(err)
			}

			w, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			// Older shadowed wbCache entry carries stale 0777 mode (without SupersedesPendingGen).
			if err := cache.PutWithBaseRevAndMode("/shadowed", []byte("old-wb"), 6, staging.PendingOverwrite, 1, 0o777, true); err != nil {
				t.Fatal(err)
			}
			if err := ledger.Shadow.WriteFull("/shadowed", []byte("new-wb"), 1); err != nil {
				t.Fatal(err)
			}
			// Newer authoritative ledger.Pending entry owns /shadowed.
			if ledgerHasMode {
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/shadowed", 6, staging.PendingOverwrite, 1, 0o640, true); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := ledger.Pending.PutWithBaseRev("/shadowed", 6, staging.PendingOverwrite, 1); err != nil {
					t.Fatal(err)
				}
			}
			pmeta, _ := ledger.Pending.GetMeta("/shadowed")

			h := &bufferingHandle{
				w:                       w,
				path:                    "/shadowed",
				flags:                   uint32(syscall.O_RDWR),
				landed:                  true,
				baseRev:                 1,
				baseSize:                6,
				supersededPendingGen:    pmeta.PutGen(),
				supersededPendingSource: pendingGenQueue,
				supersededQueueGen:      pmeta.PutGen(),
			}
			w.track(h)
			if err := h.Write(context.Background(), 0, []byte("latest-inline")); err != nil {
				t.Fatal(err)
			}
			if err := h.commitInline(context.Background()); err != nil {
				t.Fatalf("commitInline failed: %v", err)
			}
			if cache.HasMeta("/shadowed") {
				t.Fatal("expected shadowed wbCache entry to be retired after commitInline")
			}

			wantMode := uint32(0o600)
			if ledgerHasMode {
				wantMode = 0o640
			}
			node, ok := backend.Node("/shadowed")
			if !ok || node.Mode&0o777 != wantMode {
				t.Fatalf("remote mode = %04o (ok=%v), want %04o (never shadowed wbCache 0777)", node.Mode&0o777, ok, wantMode)
			}
		})
	}
}
