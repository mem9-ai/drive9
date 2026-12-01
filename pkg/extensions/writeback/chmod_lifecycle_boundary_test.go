package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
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
	for _, track := range []string{"cache", "queue"} {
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
			if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected fallback")
				return fs.Result{}, nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := h.Write(context.Background(), 1, []byte("y")); err != nil {
				t.Fatal(err)
			}
			if track == "cache" {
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
	for _, scenario := range []string{"matching", "newer-payload", "other-source", "unbound", "conflict", "unknown"} {
		t.Run(scenario, func(t *testing.T) {
			h := &bufferingHandle{supersededPendingGen: 10, supersededPendingSource: pendingGenCache}
			meta := &staging.WriteBackMeta{Kind: staging.PendingOverwrite, Generation: 11, PutGeneration: 10, Mode: 0o600, HasMode: true}
			source := pendingGenCache
			switch scenario {
			case "newer-payload":
				meta.PutGeneration = 11
			case "other-source":
				source = pendingGenQueue
			case "unbound":
				h.supersededPendingGen = 0
			case "conflict":
				meta.Kind = staging.PendingConflict
			case "unknown":
				meta.ModeOutcomeUnknown = true
			}
			mode, has := h.stagingModeLocked(meta, source)
			if scenario == "matching" {
				if !has || mode != 0o600 {
					t.Fatal("matching pending permission lost")
				}
			} else if has {
				t.Fatalf("borrowed mode from %s", scenario)
			}
		})
	}
}
