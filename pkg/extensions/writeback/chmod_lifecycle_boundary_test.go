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
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

func TestTerminalCacheFailsDurabilityBoundaries(t *testing.T) {
	for _, boundary := range []string{"sync-strict", "sync-interactive", "drain"} {
		t.Run(boundary, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			h.isNew = false
			h.landed = true
			dir := t.TempDir()
			cache, err := staging.NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
				t.Fatal(err)
			}
			meta, _ := cache.GetMeta("/mode")
			meta.Kind, meta.ModeOutcomeUnknown = staging.PendingConflict, true
			raw, err := json.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cache.MetaFile("/mode"), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			cache, err = staging.NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			w.wbCache = cache
			w.uploader = NewWriteBackUploader(nil, cache, 1)
			t.Cleanup(w.uploader.DrainAll)
			if boundary == "sync-interactive" {
				w.interactive = true
				w.queue = NewCommitQueue(nil, ledger.Shadow, ledger.Pending, nil, 1, 8)
				t.Cleanup(w.queue.DrainAll)
			}
			if boundary == "drain" {
				w.untrack(h)
				err = w.Drain(context.Background())
			} else {
				err = h.Sync(context.Background())
			}
			if err == nil {
				t.Error("durability boundary certified terminal cache state")
			}
			if w.pathTerminalFailure("/mode") == nil {
				t.Error("terminal cache metadata absent from path failure lookup")
			}
			if err := cache.PutWithBaseRevAndMode("/mode", []byte("y"), 1, staging.PendingOverwrite, 1, 0o600, true); err != nil {
				t.Fatal(err)
			}
			if err := w.pathTerminalFailure("/mode"); err != nil {
				t.Fatalf("new payload inherited old terminal failure: %v", err)
			}
		})
	}
}

func TestCancelPrefixIgnoresMetadataOnlyGenerationChanges(t *testing.T) {
	for _, gate := range []string{"cancelPrefix:afterSnapshot", "cancelPrefix:afterEligibility"} {
		t.Run(gate, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			if err := ledger.Shadow.WriteFull("/sub/file", []byte("x"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.Pending.PutWithBaseRevAndMode("/sub/file", 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
				t.Fatal(err)
			}
			cq := NewCommitQueue(nil, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
			t.Cleanup(cq.DrainAll)
			cq.testGate = func(current string) {
				if current == gate {
					if err := ledger.Pending.UpdateMode("/sub/file", 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			cq.CancelPrefix("/sub/")
			if ledger.Pending.HasPending("/sub/file") || ledger.Shadow.Has("/sub/file") {
				t.Fatal("cancelled payload stranded metadata or shadow after chmod")
			}
		})
	}
}

func TestCleanHandleDoesNotRepublishJournaledMode(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	h.isNew = false
	h.landed = true
	cl, remote := chmodCommitClient(t)
	w.opts.Client = cl
	gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("unexpected fallback")
		return fs.Result{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	cq := NewCommitQueue(cl, nil, ledger.Pending, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	if err := cq.onCommitSuccess(&CommitEntry{Path: "/mode", Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: gen, Mode: 0o640, HasMode: true, Size: 1}, 1, 2); err != nil {
		t.Fatal(err)
	}
	remote.Store(0o700)
	if err := h.applyPendingMode(context.Background()); err != nil {
		t.Fatal(err)
	}
	if remote.Load() != 0o700 {
		t.Fatalf("clean old handle restored consumed mode: %04o", remote.Load())
	}
}

func TestReopenDoesNotAdoptLandingOnMetadataOnlyChange(t *testing.T) {
	w, _ := chmodTestHandle(t, nil)
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
		t.Fatal(err)
	}
	up := NewWriteBackUploader(nil, cache, 1)
	t.Cleanup(up.DrainAll)
	w.wbCache, w.uploader = cache, up
	release := up.acquirePath("/mode")
	defer release()
	w.landed = map[string]landedInfo{"/mode": {rev: 2, size: 1}}
	pre := w.snapshotPendingOverwrite("/mode", true)
	if !pre.inFlight {
		t.Fatal("fixture did not capture an in-flight path")
	}
	if err := cache.UpdateMode("/mode", 0o600); err != nil {
		t.Fatal(err)
	}
	h := &bufferingHandle{w: w, path: "/mode", flags: uint32(syscall.O_RDWR), baseRev: 1}
	w.registerExistingOpenHandle(h, true, pre)
	if h.baseRev != 1 {
		t.Fatalf("chmod changed reopen's payload base: %d", h.baseRev)
	}
}

func TestUnlinkContentStampIgnoresModeOnlyUpdate(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, _ := chmodTestHandle(t, ledger)
	if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
		t.Fatal(err)
	}
	before := w.currentUnlinkContentStamp("/mode")
	if err := ledger.Pending.UpdateMode("/mode", 0o600); err != nil {
		t.Fatal(err)
	}
	if after := w.currentUnlinkContentStamp("/mode"); after != before {
		t.Fatalf("chmod changed unlink payload stamp: before=%+v after=%+v", before, after)
	}
}

func TestChmodRechecksTerminalStateAfterNotFoundWait(t *testing.T) {
	for _, route := range []string{"queue", "uploader"} {
		t.Run(route, func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			w.untrack(h)
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			up := NewWriteBackUploader(nil, cache, 1)
			t.Cleanup(up.DrainAll)
			w.wbCache, w.uploader = cache, up
			cq := &CommitQueue{inFlight: make(map[string]*CommitEntry)}
			if route == "queue" {
				w.queue = cq
			}
			var release func()
			hook := func(gate string) {
				if gate == "chmod:beforeCommitWait" || gate == "chmod:beforeUploaderWait" {
					if err := ledger.Pending.MarkConflict("/mode"); err != nil {
						t.Fatal(err)
					}
					cq.mu.Lock()
					delete(cq.inFlight, "/mode")
					cq.mu.Unlock()
					if release != nil {
						release()
						release = nil
					}
				}
			}
			w.testGateHook.Store(&hook)
			t.Cleanup(func() {
				w.testGateHook.Store(nil)
				if release != nil {
					release()
				}
			})
			calls := 0
			_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
				calls++
				if calls > 1 {
					return fs.Result{}, nil
				}
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
					t.Fatal(err)
				}
				if route == "queue" {
					cq.mu.Lock()
					cq.inFlight["/mode"] = &CommitEntry{Path: "/mode"}
					cq.mu.Unlock()
				} else {
					release = up.acquirePath("/mode")
				}
				return fs.Result{}, fs.StatusErrorOf(gofuse.ENOENT)
			})
			if !errors.Is(err, errCommitTerminalRecovered) || calls != 1 {
				t.Fatalf("chmod bypassed post-wait terminal state: err=%v calls=%d", err, calls)
			}
		})
	}
}

func TestCleanHandleRestageKeepsAcceptedPendingMode(t *testing.T) {
	for _, track := range []string{"cache", "queue", "queue-cache-cache", "queue-cache-queue"} {
		t.Run(track, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			h.isNew = false
			h.landed = true
			h.baseRev = 1
			cl, remote := chmodCommitClient(t)
			remote.Store(0o640)
			w.opts.Client = cl
			var cache *staging.WriteBackCache
			if track == "cache" {
				cache, err = staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
					t.Fatal(err)
				}
				w.wbCache = cache
				meta, _ := cache.GetMeta("/mode")
				h.supersededPendingGen, h.supersededPendingSource = meta.PutGen(), pendingGenCache
			} else {
				if err := ledger.Shadow.WriteFull("/mode", []byte("x"), 1); err != nil {
					t.Fatal(err)
				}
				gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
				if err != nil {
					t.Fatal(err)
				}
				h.supersededPendingGen, h.supersededQueueGen, h.supersededPendingSource = gen, gen, pendingGenQueue
				w.queue = NewCommitQueue(cl, ledger.Shadow, ledger.Pending, nil, 1, 8)
				t.Cleanup(w.queue.DrainAll)
			}
			if track == "queue-cache-cache" || track == "queue-cache-queue" {
				if err := h.ensureBuffer(context.Background()); err != nil {
					t.Fatal(err)
				}
				gen := h.supersededPendingGen
				if err := w.queue.onCommitSuccess(&CommitEntry{Path: "/mode", Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: gen, Mode: 0o640, HasMode: true, Size: 1}, 1, 2); err != nil {
					t.Fatal(err)
				}
				w.acknowledgeUploadedCreate("/mode", 2, gen, pendingGenQueue, 0)
				cache, err = staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				w.wbCache = cache
				if err := h.Write(context.Background(), 1, []byte("z")); err != nil {
					t.Fatal(err)
				}
				if _, err := h.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected fallback")
				return fs.Result{}, nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := h.Write(context.Background(), 1, []byte("y")); err != nil {
				t.Fatal(err)
			}
			if track == "cache" || track == "queue-cache-cache" {
				if _, err := h.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
					t.Fatal(err)
				}
				up := NewWriteBackUploader(cl, cache, 1)
				t.Cleanup(up.DrainAll)
				if err := up.UploadSync(context.Background(), "/mode"); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := h.stageAndEnqueueOpt(context.Background(), true, false, false); err != nil {
					t.Fatal(err)
				}
				w.queue.DrainAll()
			}
			if remote.Load() != 0o600 {
				t.Fatalf("accepted pending chmod lost on a later content stage: %04o", remote.Load())
			}
		})
	}
}

func TestStagingModeRequiresMatchingPendingPayload(t *testing.T) {
	for _, scenario := range []string{
		"matching",
		"recorded-current-cache",
		"sibling-current-cache",
		"sibling-current-queue",
		"contained-conflict",
		"renamed-conflict-queue",
		"shared-root-only",
		"queue-with-cache-counter",
		"newer-payload",
		"other-source",
		"unbound",
		"conflict",
		"unknown",
	} {
		t.Run(scenario, func(t *testing.T) {
			h := &bufferingHandle{supersededPendingGen: 10, supersededPendingSource: pendingGenCache}
			meta := &staging.WriteBackMeta{Kind: staging.PendingOverwrite, Generation: 11, PutGeneration: 10, Mode: 0o600, HasMode: true}
			source := pendingGenCache
			switch scenario {
			case "recorded-current-cache":
				h.supersededPendingSource, h.supersededPendingGen = pendingGenQueue, 99
				h.cacheAncestorGens = []uint64{10}
			case "sibling-current-cache":
				h.supersededPendingSource, h.supersededPendingGen = pendingGenNone, 0
				h.cacheAncestorGens = []uint64{10}
			case "sibling-current-queue":
				source = pendingGenQueue
				h.supersededPendingSource, h.supersededPendingGen = pendingGenNone, 0
				h.supersededQueueGen = 10
			case "contained-conflict":
				meta.Kind = staging.PendingConflict
			case "renamed-conflict-queue":
				source = pendingGenQueue
				h.supersededPendingSource, h.supersededPendingGen = pendingGenQueue, 10
				meta.Kind = staging.PendingConflict
				meta.PutGeneration = 15
				meta.SupersedesPendingGen = 10
			case "shared-root-only":
				meta.PutGeneration, meta.CacheLineageGen = 11, 10
				h.cacheLineageGen = 10
				h.cacheAncestorGens = []uint64{10}
			case "queue-with-cache-counter":
				source = pendingGenQueue
				h.cacheAncestorGens = []uint64{10}
			case "newer-payload":
				meta.PutGeneration = 11
			case "other-source":
				source = pendingGenQueue
			case "unbound":
				h.supersededPendingGen = 0
			case "conflict":
				h.supersededPendingGen = 0
				meta.Kind = staging.PendingConflict
			case "unknown":
				meta.ModeOutcomeUnknown = true
			}
			mode, has := h.stagingModeLocked(meta, source)
			if scenario == "matching" || scenario == "recorded-current-cache" || scenario == "sibling-current-cache" || scenario == "sibling-current-queue" || scenario == "contained-conflict" || scenario == "renamed-conflict-queue" {
				if !has || mode != 0o600 {
					t.Fatal("matching pending permission lost")
				}
			} else if has {
				t.Fatalf("borrowed mode from %s", scenario)
			}
		})
	}
}

func TestSiblingRestageKeepsCurrentObjectMode(t *testing.T) {
	for _, target := range []string{"cache", "queue", "ledger-cache", "ledger-queue", "queue-stage-to-inline", "queue-stage-to-queue"} {
		t.Run(target, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, first := chmodTestHandle(t, ledger)
			w.untrack(first)
			w.liveByObj = make(map[uint64]map[*bufferingHandle]struct{})
			cl, remote := chmodCommitClient(t)
			remote.Store(0o640)
			w.opts.Client = cl
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			w.wbCache = cache
			sibling := &bufferingHandle{w: w, path: "/mode", flags: uint32(syscall.O_RDWR), objGen: 1, baseRev: 1, landed: true}
			first.objGen, first.isNew, first.landed, first.baseRev = 1, false, true, 1
			for _, h := range []*bufferingHandle{first, sibling} {
				h.buf = writebuffer.NewWriteBuffer("/mode", 1<<20, 0)
				if _, err := h.buf.Write(0, []byte("x")); err != nil {
					t.Fatal(err)
				}
				h.buf.ClearDirty()
				h.baseLoaded = true
				w.track(h)
			}
			if target == "queue-stage-to-inline" || target == "queue-stage-to-queue" {
				// Occupy the single worker on "/blocker" so "/mode" stays queued in
				// PendingIndex without holding "/mode" pathLocks while chmod and sibling
				// restaging execute.
				blockStarted := make(chan struct{}, 1)
				blockDone := make(chan struct{})
				var unblockOnce sync.Once
				unblock := func() { unblockOnce.Do(func() { close(blockDone) }) }
				var remoteMode sync.Mutex
				curMode := uint32(0o640)
				srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/blocker") {
						select {
						case blockStarted <- struct{}{}:
						default:
						}
						<-blockDone
						rw.Header().Set("X-Dat9-Revision", "2")
						rw.WriteHeader(http.StatusOK)
						return
					}
					if r.Method == http.MethodPost && r.URL.RawQuery == "chmod" {
						var req struct {
							Mode uint32 `json:"mode"`
						}
						_ = json.NewDecoder(r.Body).Decode(&req)
						remoteMode.Lock()
						curMode = req.Mode
						remoteMode.Unlock()
						rw.Header().Set("X-Dat9-Revision", "3")
						rw.WriteHeader(http.StatusOK)
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					rw.Header().Set("X-Dat9-Revision", "2")
					rw.WriteHeader(http.StatusOK)
				}))
				t.Cleanup(srv.Close)
				gcl := newTestClient(srv.URL)
				gcl.SetSmallFileThresholdForTests(1 << 20)
				w.opts.Client = gcl
				w.queue = NewCommitQueue(gcl, ledger.Shadow, ledger.Pending, nil, 1, 8)
				t.Cleanup(func() {
					unblock()
					w.queue.DrainAll()
				})
				if err := ledger.Shadow.WriteFull("/blocker", []byte("b"), 1); err != nil {
					t.Fatal(err)
				}
				bGen, err := ledger.Pending.PutWithBaseRev("/blocker", 1, staging.PendingOverwrite, 1)
				if err != nil {
					t.Fatal(err)
				}
				if err := w.queue.Enqueue(&CommitEntry{Path: "/blocker", Size: 1, Kind: staging.PendingOverwrite, BaseRev: 1, ShadowGen: ledger.Shadow.ActiveGeneration("/blocker"), PendingIndexGen: bGen}); err != nil {
					t.Fatal(err)
				}
				select {
				case <-blockStarted:
				case <-time.After(3 * time.Second):
					t.Fatal("blocker entry did not start upload")
				}
				first.dirty = true
				if err := first.stageAndEnqueueOpt(context.Background(), true, false, false); err != nil {
					t.Fatal(err)
				}
				if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: sibling, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
					t.Error("unexpected fallback")
					return fs.Result{}, nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := sibling.Write(context.Background(), 1, []byte("y")); err != nil {
					t.Fatal(err)
				}
				if target == "queue-stage-to-inline" {
					if err := sibling.commitInline(context.Background()); err != nil {
						t.Fatal(err)
					}
					remoteMode.Lock()
					inlineMode := curMode
					remoteMode.Unlock()
					if inlineMode != 0o600 {
						t.Fatalf("sibling commitInline over queued entry lost accepted chmod before queue drain: got %04o want 0600", inlineMode)
					}
					unblock()
					w.queue.DrainAll()
				} else {
					if err := sibling.stageAndEnqueueOpt(context.Background(), true, false, false); err != nil {
						t.Fatal(err)
					}
					unblock()
					w.queue.DrainAll()
				}
				remoteMode.Lock()
				got := curMode
				remoteMode.Unlock()
				if got != 0o600 {
					t.Fatalf("sibling restage over queue entry lost accepted chmod: got %04o want 0600", got)
				}
				return
			}
			if target == "ledger-cache" || target == "ledger-queue" {
				gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
				if err != nil {
					t.Fatal(err)
				}
				if err := ledger.Pending.MarkConflict("/mode"); err != nil {
					t.Fatal(err)
				}
				if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
					t.Fatal(err)
				}
				meta, _ := cache.GetMeta("/mode")
				if !cache.MarkSupersedesPendingGen("/mode", gen, meta.Generation) {
					t.Fatal("fixture queue ancestry")
				}
				first.supersededPendingGen, first.supersededPendingSource = meta.PutGen(), pendingGenCache
				first.supersededQueueGen = gen
			}
			first.dirty = true
			if _, err := first.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
				t.Fatal(err)
			}
			if sibling.dirty {
				t.Fatal("fixture sibling must be clean before chmod")
			}
			if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: sibling, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected fallback")
				return fs.Result{}, nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := sibling.Write(context.Background(), 1, []byte("y")); err != nil {
				t.Fatal(err)
			}
			if target == "cache" || target == "ledger-cache" {
				if _, err := sibling.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
					t.Fatal(err)
				}
				if meta, source := w.pendingMetaTrack("/mode"); meta == nil || source != pendingGenCache || meta.Mode != 0o600 {
					t.Fatalf("sibling dropped the current cache's queue ancestry: meta=%+v source=%v", meta, source)
				}
				up := NewWriteBackUploader(cl, cache, 1)
				t.Cleanup(up.DrainAll)
				if err := up.UploadSync(context.Background(), "/mode"); err != nil {
					t.Fatal(err)
				}
			} else {
				w.queue = NewCommitQueue(cl, ledger.Shadow, ledger.Pending, nil, 1, 8)
				t.Cleanup(w.queue.DrainAll)
				if err := sibling.stageAndEnqueueOpt(context.Background(), true, false, false); err != nil {
					t.Fatal(err)
				}
				w.queue.DrainAll()
			}
			if remote.Load() != 0o600 {
				t.Fatalf("sibling staging lost accepted object permission: %04o", remote.Load())
			}
		})
	}
}

func TestInteractiveSyncReportsAllTerminalSources(t *testing.T) {
	for _, source := range []string{"ledger-conflict", "ledger-unknown-overwrite", "cache-view-loss", "idle-queue-failure"} {
		t.Run(source, func(t *testing.T) {
			ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			h.isNew, h.landed = false, true
			w.interactive = true
			w.queue = NewCommitQueue(nil, ledger.Shadow, ledger.Pending, nil, 1, 8)
			t.Cleanup(w.queue.DrainAll)
			switch source {
			case "cache-view-loss":
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				w.wbCache = cache
				if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
					t.Fatal(err)
				}
				cache.DropInMemoryPayload("/mode")
				if err := os.Remove(cache.DatFile("/mode")); err != nil {
					t.Fatal(err)
				}
				if _, ok := cache.Get("/mode"); ok {
					t.Fatal("fixture did not lose staged data")
				}
			case "idle-queue-failure":
				w.queue.RecordTerminalFailureForPath("/mode", errors.New("terminal remote failure"))
			case "ledger-conflict":
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
					t.Fatal(err)
				}
				if err := ledger.Pending.MarkConflict("/mode"); err != nil {
					t.Fatal(err)
				}
			case "ledger-unknown-overwrite":
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true); err != nil {
					t.Fatal(err)
				}
				meta, _ := ledger.Pending.GetMeta("/mode")
				meta.ModeOutcomeUnknown = true
				raw, err := json.Marshal(meta)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(ledger.Pending.Dir()+"/"+staging.HashPath("/mode")+".meta", raw, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := ledger.Pending.RecoverFromDisk(); err != nil {
					t.Fatal(err)
				}
				// Verify CommitQueue recovery also preserves ModeOutcomeUnknown without shadow.
				if entry := w.queue.recoveredEntry("/mode"); entry != nil {
					t.Fatalf("recoveredEntry re-enqueued terminal ModeOutcomeUnknown record: %+v", entry)
				}
				if !ledger.Pending.HasPending("/mode") {
					t.Fatal("recoveredEntry pruned missing-shadow ModeOutcomeUnknown fence")
				}
			}
			if w.pathTerminalFailure("/mode") == nil {
				t.Fatal("fixture has no known path failure")
			}
			if err := h.Sync(context.Background()); err == nil {
				t.Fatal("interactive fsync certified a known terminal path")
			}
		})
	}
}

func TestInteractiveSyncRecoveryWriteSucceedsWhileInFlightOverPriorFailure(t *testing.T) {
	ledger, err := staging.NewStagingWithQuota(t.TempDir(), 0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)

	putStarted := make(chan struct{}, 1)
	allowPut := make(chan struct{})
	var mu sync.Mutex
	var remotePayload []byte
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			body, _ := io.ReadAll(r.Body)
			select {
			case putStarted <- struct{}{}:
			default:
			}
			<-allowPut
			mu.Lock()
			remotePayload = append([]byte(nil), body...)
			mu.Unlock()
			rw.Header().Set("X-Dat9-Revision", "2")
			rw.WriteHeader(http.StatusOK)
			return
		}
		rw.Header().Set("X-Dat9-Revision", "2")
		rw.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	cl := newTestClient(server.URL)
	cl.SetSmallFileThresholdForTests(1 << 20)

	w, h := chmodTestHandle(t, ledger)
	h.isNew, h.landed, h.baseRev = false, true, 1
	w.interactive = true
	w.opts.Client = cl
	w.queue = NewCommitQueue(cl, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(allowPut) }) }
	t.Cleanup(func() {
		unblock()
		w.queue.DrainAll()
	})

	// Seed both a durable PendingConflict and an in-memory queue terminal failure.
	if err := ledger.Shadow.WriteFull("/mode", []byte("failed-v1"), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Pending.PutWithBaseRev("/mode", 9, staging.PendingOverwrite, 1); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Pending.MarkConflict("/mode"); err != nil {
		t.Fatal(err)
	}
	w.queue.RecordTerminalFailureForPath("/mode", errors.New("earlier remote failure"))

	// Clean interactive Sync BEFORE recovery write must fail closed.
	if err := h.Sync(context.Background()); err == nil {
		t.Fatal("clean interactive Sync succeeded despite unresolved terminal failure")
	}

	// Dirty recovery write + interactive Sync must succeed locally while the
	// replacement upload is still blocked in flight over the network.
	want := []byte("recovered-v2")
	if err := h.Write(context.Background(), 0, want); err != nil {
		t.Fatal(err)
	}
	if err := h.Sync(context.Background()); err != nil {
		t.Fatalf("recovering interactive Sync failed against stale failure state: %v", err)
	}
	select {
	case <-putStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("replacement upload did not enter flight")
	}
	// Clean interactive Sync while replacement is still in flight stays green.
	if err := h.Sync(context.Background()); err != nil {
		t.Fatalf("interactive Sync while replacement commit in flight failed: %v", err)
	}

	unblock()
	if !w.queue.WaitPathDeadline("/mode", 3*time.Second) {
		t.Fatal("replacement upload did not settle")
	}
	if err := h.Sync(context.Background()); err != nil {
		t.Fatalf("clean interactive Sync after replacement landed failed: %v", err)
	}
	mu.Lock()
	got := append([]byte(nil), remotePayload...)
	mu.Unlock()
	if !bytes.Equal(got, want) {
		t.Fatalf("remote payload = %q, want %q", string(got), string(want))
	}
}
