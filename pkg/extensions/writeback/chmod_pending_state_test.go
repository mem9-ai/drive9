package writeback

import (
	"context"
	"sync"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestFchmodRetargetReacquiresDestinationFence(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	w.opts.RemoteCommitWaitTimeout = 20 * time.Millisecond
	if _, err := ledger.Pending.PutWithBaseRevAndMode("/moved", 1, staging.PendingNew, 0, 0o640, true); err != nil {
		t.Fatal(err)
	}
	unlock := w.pathLocks.lock("/moved")
	defer unlock()
	var once sync.Once
	w.testAfterChmodPathLock = func(string) { once.Do(func() { w.retarget("/mode", "/moved") }) }
	_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("unexpected fallback")
		return fs.Result{}, nil
	})
	if fs.StatusOf(err) != gofuse.EAGAIN {
		t.Fatalf("retarget skipped destination path fence: %v", err)
	}
	meta, _ := ledger.Pending.GetMeta("/moved")
	if meta.Mode != 0o640 {
		t.Fatal("modified destination without its path fence")
	}
}

func TestAnonymousFchmodDoesNotWaitForReplacementUpload(t *testing.T) {
	w, h := chmodTestHandle(t, nil)
	w.opts.RemoteCommitWaitTimeout = 20 * time.Millisecond
	h.unlinked = true
	cache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	up := NewWriteBackUploader(nil, cache, 1)
	t.Cleanup(up.DrainAll)
	w.wbCache, w.uploader = cache, up
	release := up.acquirePath("/mode")
	defer release()
	_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("anonymous descriptor touched replacement")
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !h.hasPendingMode || h.pendingMode != 0o600 {
		t.Fatal("anonymous chmod was not accepted locally")
	}
}

func TestChmodWithoutHandleUsesPendingLedger(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "pending", true: "conflict"}[conflict], func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			w.untrack(h)
			if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o640, true); err != nil {
				t.Fatal(err)
			}
			if conflict {
				if err := ledger.Pending.MarkConflict("/mode"); err != nil {
					t.Fatal(err)
				}
			}
			remoteCalls := 0
			res, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) { remoteCalls++; return fs.Result{}, nil })
			if remoteCalls != 0 {
				t.Fatalf("pending chmod escaped to remote: %d calls", remoteCalls)
			}
			if conflict {
				if err == nil {
					t.Fatal("accepted conflicted metadata")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			meta, _ := ledger.Pending.GetMeta("/mode")
			if meta.Mode != 0o600 || res.Attr == nil || res.Attr.Mode != 0o600 {
				t.Fatalf("mode not journaled: meta=%+v result=%+v", meta, res)
			}
		})
	}
}

func TestChmodSkipsClosingHandleForLiveSibling(t *testing.T) {
	w, closing := chmodTestHandle(t, nil)
	_, sibling := chmodTestHandle(t, nil)
	sibling.w = w
	w.track(sibling)
	w.live.Store("/mode", closing)
	closing.closed = true
	_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("skipped lazy sibling")
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !sibling.hasPendingMode || sibling.pendingMode != 0o600 {
		t.Fatal("live sibling did not receive chmod")
	}
}

func TestChmodLazyTruncationPreservesZeroSize(t *testing.T) {
	for _, descriptor := range []bool{false, true} {
		t.Run(map[bool]string{false: "path", true: "descriptor"}[descriptor], func(t *testing.T) {
			w, h := chmodTestHandle(t, nil)
			cl, remote := chmodCommitClient(t)
			w.opts.Client = cl
			h.isNew = false
			h.trunc = true
			h.baseSize = 123
			h.landed = false
			op := &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}
			if descriptor {
				op.Handle = h
			}
			res, err := w.Do(context.Background(), op, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected fallback")
				return fs.Result{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if res.Attr == nil || res.Attr.Size != 0 {
				t.Fatalf("truncated size lost: %+v", res.Attr)
			}
			if !h.hasPendingMode || h.pendingMode != 0o600 || remote.Load() != 0o640 {
				t.Fatal("chmod escaped ahead of pending truncation")
			}
		})
	}
}

func TestStaleDuplicateProofUsesCurrentPendingMode(t *testing.T) {
	for _, remoteMode := range []uint32{0o600, 0o640} {
		t.Run(map[uint32]string{0o600: "current", 0o640: "stale"}[remoteMode], func(t *testing.T) {
			const path = "/current-mode"
			payload := []byte("same payload")
			server, ts := newModeAwareServer(t, path, 1, payload, remoteMode, true)
			defer ts.Close()
			_, shadow, pending, entry := newStaleEntryFixture(t, path, payload, 0o640, true)
			if _, err := pending.UpdateModeIfPutGeneration(path, entry.PendingIndexGen, 0o600); err != nil {
				t.Fatal(err)
			}
			cq := NewCommitQueue(newTestClient(ts.URL), shadow, pending, nil, 1, 8)
			defer cq.DrainAll()
			resolved, err := cq.resolveStalePayloadAsIdempotent(context.Background(), entry)
			if err != nil {
				t.Fatal(err)
			}
			if resolved != (remoteMode == 0o600) {
				t.Fatalf("resolved=%v for remote mode %04o", resolved, remoteMode)
			}
			if got := server.mutationsSeen(); len(got) != 0 {
				t.Fatalf("proof mutated remote permissions: %v", got)
			}
		})
	}
}

func TestChmodResolvesLazyHandleAfterPathWait(t *testing.T) {
	w, h := chmodTestHandle(t, nil)
	w.untrack(h)
	var once sync.Once
	w.testAfterChmodPathLock = func(string) {
		once.Do(func() { w.track(h) })
	}
	_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o600}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("lazy handle created during path wait was bypassed")
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.hasPendingMode || h.pendingMode != 0o600 {
		t.Fatal("new lazy handle lost pathname chmod")
	}
}
