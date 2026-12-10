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

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

func TestChmodRechecksLazyReplacementHandle(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, old := chmodTestHandle(t, ledger)
	replacement := &bufferingHandle{w: w, path: "/mode", isNew: true, flags: uint32(syscall.O_RDWR)}
	var once sync.Once
	w.testBeforeSetAttrPendingLock = func(string) {
		once.Do(func() { old.mu.Lock(); old.unlinked = true; old.mu.Unlock(); w.track(replacement) })
	}
	_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) { return fs.Result{}, fs.StatusErrorOf(gofuse.ENOENT) })
	if err != nil {
		t.Fatal(err)
	}
	if !replacement.hasPendingMode || replacement.pendingMode != 0o600 || old.hasPendingMode {
		t.Fatal("chmod did not belong to the replacement handle")
	}
}

func TestPendingMetaTrackDoesNotTreatSiblingsAsDescendants(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	meta, _ := ledger.Pending.GetMeta("/mode")
	meta.SupersedesPendingGen = gen
	meta.PutGeneration = gen + 1
	meta.Generation = gen + 1
	raw, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath("/mode")+".meta"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Pending.RecoverFromDisk(); err != nil {
		t.Fatal(err)
	}
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("y"), 1, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	cm, _ := cache.GetMeta("/mode")
	if !cache.MarkSupersedesPendingGen("/mode", gen, cm.Generation) {
		t.Fatal("mark ancestor")
	}
	w, _ := chmodTestHandle(t, ledger)
	w.wbCache = cache
	got, source := w.pendingMetaTrack("/mode")
	if source != pendingGenQueue || got.PutGen() != meta.PutGen() {
		t.Fatalf("shared ancestor falsely preferred sibling: source=%v meta=%+v", source, got)
	}
}

type chmodCheckedContext struct {
	context.Context
	once    sync.Once
	checked chan struct{}
}

func (c *chmodCheckedContext) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.checked) })
	return err
}
func TestUploaderCannotGrantLeaseAfterContextExpiresAtMutex(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	u := NewWriteBackUploader(nil, cache, 1)
	t.Cleanup(u.DrainAll)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &chmodCheckedContext{Context: parent, checked: make(chan struct{})}
	u.inflightMu.Lock()
	done := make(chan error, 1)
	go func() {
		release, err := u.acquirePathContext(ctx, "/mode")
		if release != nil {
			release()
		}
		done <- err
	}()
	<-ctx.checked
	cancel()
	u.inflightMu.Unlock()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("issued lease past cancellation: %v", err)
	}
	if u.InFlight("/mode") {
		t.Fatal("lease leaked")
	}
}

func TestPendingModeOpenKeepsPayloadLineageAfterChmod(t *testing.T) {
	for _, hasMode := range []bool{true, false} {
		t.Run(map[bool]string{true: "mode", false: "no-mode"}[hasMode], func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			if err := ledger.Shadow.WriteFull("/mode", []byte("x"), 0); err != nil {
				t.Fatal(err)
			}
			gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := ledger.Pending.UpdateMode("/mode", 0o600); err != nil {
				t.Fatal(err)
			}
			if !hasMode {
				meta, _ := ledger.Pending.GetMeta("/mode")
				meta.HasMode = false
				raw, err := json.Marshal(meta)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath("/mode")+".meta"), raw, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := ledger.Pending.RecoverFromDisk(); err != nil {
					t.Fatal(err)
				}
			}
			w := &Writeback{opts: Options{Staging: ledger}, liveByPath: make(map[string]map[*bufferingHandle]struct{})}
			result, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: "/mode", Flags: uint32(syscall.O_RDONLY)}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Fatal("pending image reached backend")
				return fs.Result{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			h := result.Handle.(*bufferingHandle)
			if h.supersededPendingGen != gen {
				t.Fatalf("metadata revision used as payload lineage: %d want %d", h.supersededPendingGen, gen)
			}
			w.acknowledgeUploadedCreate("/mode", 2, gen, pendingGenQueue, 0)
			if h.baseRev != 2 {
				t.Fatalf("matching payload acknowledgement missed: %d", h.baseRev)
			}
		})
	}
}

func TestChmodQueueAppearsAfterNotFoundReportsWaitTimeout(t *testing.T) {
	cq := NewCommitQueue(nil, nil, nil, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	w := &Writeback{opts: Options{RemoteCommitWaitTimeout: time.Millisecond}, queue: cq}
	_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		cq.mu.Lock()
		cq.inFlight["/mode"] = &CommitEntry{Path: "/mode"}
		cq.mu.Unlock()
		return fs.Result{}, fs.StatusErrorOf(gofuse.ENOENT)
	})
	cq.mu.Lock()
	delete(cq.inFlight, "/mode")
	cq.mu.Unlock()
	if fs.StatusOf(err) != gofuse.EAGAIN {
		t.Fatalf("busy queue reported %v, want EAGAIN", err)
	}
}

func TestCacheChmodPayloadLineageMatchesUploadAcknowledgement(t *testing.T) {
	cl, _ := chmodCommitClient(t)
	w, err := New(Options{Client: cl, WriteCacheDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })
	if err := w.wbCache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 0, 0o640, true); err != nil {
		t.Fatal(err)
	}
	first, _ := w.wbCache.GetMeta("/mode")
	if err := w.wbCache.UpdateMode("/mode", 0o600); err != nil {
		t.Fatal(err)
	}
	current, _ := w.wbCache.GetMeta("/mode")
	if current.Generation == first.PutGen() {
		t.Fatal("fixture did not advance metadata")
	}
	result, ok := w.openPendingWritable(&fs.Op{Path: "/mode", Flags: uint32(syscall.O_RDWR | syscall.O_APPEND)})
	if !ok {
		t.Fatal("append did not reopen pending image")
	}
	appendHandle := result.Handle.(*bufferingHandle)
	registered := &bufferingHandle{w: w, path: "/mode"}
	w.registerExistingOpenHandle(registered, true, pendingOverwriteSnap{})
	for _, h := range []*bufferingHandle{appendHandle, registered} {
		if h.supersededPendingGen != first.PutGen() || h.cacheLineageGen != first.PutGen() {
			t.Fatalf("cache payload metadata mixed: %+v", h.infoSnapshot())
		}
	}
	w.uploader.OnSuccess(*current, 2, StagingGens{})
	for _, h := range []*bufferingHandle{appendHandle, registered} {
		if h.baseRev != 2 {
			t.Fatalf("cache upload acknowledgement missed payload lineage: %d", h.baseRev)
		}
	}
}

type chmodPathWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *chmodPathWaitContext) Done() <-chan struct{} {
	// lockChmodPath first owns the uploader gate, then evaluates Done while
	// selecting on the held writeback path lock. No timeout guessing is needed.
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}
func TestChmodPathTimeoutReleasesOwnedUploaderGate(t *testing.T) {
	w, _ := chmodTestHandle(t, nil)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	up := NewWriteBackUploader(nil, cache, 1)
	t.Cleanup(up.DrainAll)
	w.wbCache, w.uploader = cache, up
	unlockPath := w.pathLocks.lock("/mode")
	defer unlockPath()
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &chmodPathWaitContext{Context: parent, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		unlock, err := w.lockChmodTarget(ctx, "/mode")
		if unlock != nil {
			unlock()
		}
		done <- err
	}()
	<-ctx.waiting
	if !up.InFlight("/mode") {
		t.Fatal("fixture never acquired uploader gate")
	}
	cancel()
	if err := <-done; fs.StatusOf(err) != gofuse.EAGAIN {
		t.Fatalf("canceled path wait=%v", err)
	}
	if up.InFlight("/mode") {
		t.Fatal("path timeout leaked owned uploader gate")
	}
}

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

func TestUploaderPendingChmodReadAfterRemoteUpdate(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	backend := testbackend.NewBackend()
	backend.Seed("/f", []byte("old"))
	var fail atomic.Bool
	fail.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if fail.Load() && r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
			http.Error(rw, "failed", http.StatusServiceUnavailable)
			return
		}
		backend.ServeHTTP(rw, r)
	}))
	defer srv.Close()

	cl := newTestClient(srv.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)
	w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		fail.Store(false)
		_ = w.Stop(context.Background())
	}()

	if err = cache.PutWithBaseRevAndMode("/f", []byte("landed"), 6, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err = w.uploader.uploadSyncWithMetadata(context.Background(), "/f"); err == nil {
		t.Fatal("expected chmod failure")
	}
	m, _ := cache.GetMeta("/f")
	if m == nil || m.Kind != staging.PendingChmod || m.DataBound {
		t.Fatalf("expected unbound PendingChmod, got %+v", m)
	}

	req, err := http.NewRequest(http.MethodPut, srv.URL+"/v1/fs/f", strings.NewReader("newest"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("concurrent update status %d", resp.StatusCode)
	}

	term, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chain, err := fs.NewChain(w, term)
	if err != nil {
		t.Fatal(err)
	}
	res, err := chain.Dispatch(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDONLY)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Handle.Release(context.Background()) }()
	buf := make([]byte, 6)
	n, err := res.Handle.Read(context.Background(), 0, buf)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if string(buf[:n]) != "newest" {
		t.Fatalf("fresh readonly open served stale uploaded bytes %q; want remote newest", buf[:n])
	}
}

func TestTruncateOpenAdoptsRebaseLineageWithoutPendingPayloadContainment(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/f", []byte("old-payload"), 11, staging.PendingOverwrite, 2, 0o640, true); err != nil {
		t.Fatal(err)
	}
	meta, ok := cache.GetMeta("/f")
	if !ok || meta == nil {
		t.Fatal("missing PendingOverwrite meta")
	}
	w := &Writeback{
		wbCache:    cache,
		liveByPath: make(map[string]map[*bufferingHandle]struct{}),
		liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
	}
	h := &bufferingHandle{
		w:       w,
		path:    "/f",
		flags:   uint32(syscall.O_WRONLY | syscall.O_TRUNC),
		baseRev: 2,
		trunc:   true,
	}
	w.registerExistingOpenHandle(h, true, pendingOverwriteSnap{})

	if h.supersededPendingGen != 0 || h.supersededQueueGen != 0 || h.supersededPendingSource != pendingGenNone {
		t.Fatalf("truncate handle inherited pending payload containment: gen=%d qgen=%d src=%v",
			h.supersededPendingGen, h.supersededQueueGen, h.supersededPendingSource)
	}
	if h.containsPendingPayloadLocked(meta, pendingGenCache) {
		t.Fatal("truncate handle falsely claims to contain PendingOverwrite payload")
	}
	if h.cacheLineageGen != meta.PutGen() || !cacheGenInList(h.cacheAncestorGens, meta.PutGen()) {
		t.Fatalf("truncate handle rebase lineage = (root=%d, ancestors=%v), want PutGen=%d",
			h.cacheLineageGen, h.cacheAncestorGens, meta.PutGen())
	}
}

func TestPersistFailedPostCommitChmodDoesNotInstallOverRetiredCachePutGen(t *testing.T) {
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/f", []byte("v1"), 2, staging.PendingOverwrite, 1, 0o600, true); err != nil {
		t.Fatal(err)
	}
	origMeta, _ := cache.GetMeta("/f")
	retiredPutGen := origMeta.PutGen()

	// Simulate WriteBackUploader / concurrent chmod retiring retiredPutGen cleanly.
	cache.RemoveIfGeneration("/f", origMeta.Generation)

	w := &Writeback{
		wbCache:    cache,
		liveByPath: make(map[string]map[*bufferingHandle]struct{}),
		liveByObj:  make(map[uint64]map[*bufferingHandle]struct{}),
	}
	h := &bufferingHandle{w: w, path: "/f", landed: true}

	persistedGen, perr := h.persistFailedPostCommitChmod("/f", retiredPutGen, origMeta.Generation, 0, 4, 0o600, origMeta.ModeGeneration, 0)
	if perr != nil || persistedGen != 0 {
		t.Fatalf("persistFailedPostCommitChmod over retired PutGen = (%d, %v), want (0, nil)", persistedGen, perr)
	}
	if cache.HasMeta("/f") {
		t.Fatalf("retired cachePutGen fallback installed stale PendingChmod: %+v", cache)
	}
}

func TestPostCommitWaitAdmissionAndStopRace(t *testing.T) {
	t.Run("concurrent-schedule-wait-and-stop", func(t *testing.T) {
		for round := 0; round < 20; round++ {
			w := &Writeback{}
			h := &bufferingHandle{w: w}
			var done sync.WaitGroup
			done.Add(3)
			go func() {
				defer done.Done()
				for i := 0; i < 400; i++ {
					h.scheduleDetachedPostCommitReconcile(0, postCommitModeSnap{})
				}
			}()
			go func() {
				defer done.Done()
				for i := 0; i < 400; i++ {
					ctx, cancel := context.WithCancel(context.Background())
					if i%3 == 0 {
						cancel()
					}
					_ = w.waitPostCommitReconcile(ctx)
					cancel()
				}
			}()
			go func() {
				defer done.Done()
				for i := 0; i < 200; i++ {
					_ = w.waitPostCommitReconcile(context.Background())
				}
				w.stopPostCommitReconcile()
			}()
			done.Wait()
			w.stopPostCommitReconcile()
			h.scheduleDetachedPostCommitReconcile(0, postCommitModeSnap{})
			if got := w.postCommitActiveCount(); got != 0 {
				t.Fatalf("postCommitActiveCount after stop = %d, want 0", got)
			}
		}
	})

	t.Run("subsequent-commitLocked-serializes-behind-detached-reconcile", func(t *testing.T) {
		backend := testbackend.NewBackend()
		backend.Seed("/f", []byte("v0"))
		server := httptest.NewServer(backend)
		t.Cleanup(server.Close)

		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		cl := newTestClient(server.URL)
		cl.SetSmallFileThresholdForTests(1 << 20)
		w, err := New(Options{Client: cl, Policy: PolicyCloseSync, WriteCache: cache, InterruptibleCommits: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop(context.Background()) })

		reached := make(chan struct{})
		var gateOnce sync.Once
		hook := func(g string) {
			if g == "chmod:afterUploaderLock" {
				gateOnce.Do(func() { close(reached) })
			}
		}
		w.testGateHook.Store(&hook)
		t.Cleanup(func() { w.testGateHook.Store(nil) })

		h := &bufferingHandle{w: w, path: "/f", flags: uint32(syscall.O_RDWR), landed: true, baseRev: 1, baseSize: 2, pendingMode: 0o700, hasPendingMode: true}
		w.track(h)
		if err := h.Write(context.Background(), 0, []byte("v1")); err != nil {
			t.Fatal(err)
		}
		heldUnlock := w.pathLocks.lock("/f")
		released := false
		t.Cleanup(func() {
			if !released {
				heldUnlock()
			}
		})

		ctx1, cancel1 := context.WithCancel(context.Background())
		err1Ch := make(chan error, 1)
		go func() { err1Ch <- h.commitLocked(ctx1) }()
		<-reached
		cancel1()
		if cerr := <-err1Ch; cerr == nil {
			t.Fatal("expected first commitLocked to return error on canceled lock wait")
		}

		// Immediately write v2 and start a second commitLocked while pathLocks is still held:
		// it must wait behind the detached post-commit reconciliation instead of racing it.
		if err := h.Write(context.Background(), 0, []byte("v2-final")); err != nil {
			t.Fatal(err)
		}
		err2Ch := make(chan error, 1)
		go func() { err2Ch <- h.commitLocked(context.Background()) }()

		heldUnlock()
		released = true
		if cerr := <-err2Ch; cerr != nil {
			t.Fatalf("second commitLocked failed: %v", cerr)
		}
		node, ok := backend.Node("/f")
		if !ok || string(node.Data) != "v2-final" || node.Mode&0o777 != 0o700 {
			t.Fatalf("remote /f = %+v (ok=%v), want v2-final mode 0700", node, ok)
		}
	})
}

func TestMultiStageOverwriteBeforeTruncateRebasesCleanly(t *testing.T) {
	for _, mode := range []string{"second-flush-same-handle", "queued-middle-handle"} {
		for _, tc := range []struct {
			name   string
			oTrunc bool
		}{
			{name: "open-then-setattr-zero", oTrunc: false},
			{name: "open-o-trunc", oTrunc: true},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				b := testbackend.NewBackend()
				b.Seed("/alpha/hard.txt", []byte("initial-seed"))
				entered, allow := make(chan struct{}), make(chan struct{})
				var enteredOnce, allowOnce sync.Once
				unblock := func() { allowOnce.Do(func() { close(allow) }) }
				defer unblock()

				var putCount atomic.Int32
				srv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/alpha/hard.txt") {
						if putCount.Add(1) == 1 {
							enteredOnce.Do(func() { close(entered) })
							select {
							case <-allow:
							case <-ctx.Done():
								return
							}
						}
					}
					b.ServeHTTP(w, r)
				})
				chain, wb := newReviewDrainStack(t, srv, nil)

				h1 := dispatchOpen(t, chain, "/alpha/hard.txt", uint32(syscall.O_WRONLY))
				if err := h1.Write(ctx, 0, []byte("hardlink-payload")); err != nil {
					t.Fatal(err)
				}
				if err := h1.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				if mode == "second-flush-same-handle" {
					if err := h1.Write(ctx, 0, []byte("second-image")); err != nil {
						t.Fatal(err)
					}
					if err := h1.Flush(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if err := h1.Release(ctx); err != nil {
					t.Fatal(err)
				}
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("first overwrite PUT did not start")
				}

				if mode == "queued-middle-handle" {
					middle := dispatchOpen(t, chain, "/alpha/hard.txt", uint32(syscall.O_WRONLY))
					if err := middle.Write(ctx, 0, []byte("middle-image")); err != nil {
						t.Fatal(err)
					}
					if err := middle.Flush(ctx); err != nil {
						t.Fatal(err)
					}
					if err := middle.Release(ctx); err != nil {
						t.Fatal(err)
					}
				}

				meta, ok := wb.wbCache.GetMeta("/alpha/hard.txt")
				if !ok || meta.CacheLineageGen == 0 || meta.PutGen() == meta.CacheLineageGen {
					t.Fatalf("fixture requires distinct PutGen and CacheLineageGen, got %+v", meta)
				}

				openFlags := uint32(syscall.O_WRONLY)
				if tc.oTrunc {
					openFlags |= uint32(syscall.O_TRUNC)
				}
				h2 := dispatchOpen(t, chain, "/alpha/hard.txt", openFlags)
				if !tc.oTrunc {
					if _, err := chain.Dispatch(ctx, &fs.Op{
						Kind: fs.OpSetAttr, Path: "/alpha/hard.txt", Size: 0, HasSize: true, Handle: h2,
					}); err != nil {
						t.Fatalf("ftruncate to 0: %v", err)
					}
				}
				if err := h2.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				if err := h2.Release(ctx); err != nil {
					t.Fatal(err)
				}

				unblock()
				if err := wb.Drain(ctx); err != nil {
					t.Fatalf("Drain failed (conflicted entry stranded): %v", err)
				}
				if pending := wb.wbCache.ListPendingMetas(); len(pending) != 0 {
					t.Fatalf("uploader_cached entries stranded after Drain: %+v", pending)
				}
				node, ok := b.Node("/alpha/hard.txt")
				if !ok || len(node.Data) != 0 {
					t.Fatalf("remote /alpha/hard.txt = %q (ok=%v), want 0-byte truncated file", node.Data, ok)
				}
			})
		}
	}
}
