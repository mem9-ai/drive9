package extent

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
)

// TestExtentUnlinkRecreateWaitsNamespaceAndClearsTombstone verifies the exact
// SQLite rollback-journal sequence under --profile coding-agent --exclusive:
// after an async Unlink enqueues a remote DELETE and arms a writeback
// tombstone, an immediate extent OpCreate must wait for that DELETE to finish
// before calling StatLocal (so it does not open the doomed pre-unlink extent
// object) and must clear writeback's tombstone once the fresh extent file is
// created.
func TestExtentUnlinkRecreateWaitsNamespaceAndClearsTombstone(t *testing.T) {
	f := newFakeV2(t)
	eng := NewEngine(EngineConfig{
		Client:     client.New(f.URL, ""),
		RemoteRoot: "/",
		CacheDir:   engineCacheDir(t),
	})
	bus := fs.NewEventBus()
	h := New(Options{
		Engine:    eng,
		Threshold: 1,
		Patterns:  []string{"*.db-journal"},
		Events:    bus,
		Exclusive: true,
	})
	t.Cleanup(func() {
		h.mu.Lock()
		var open []*engineHandle
		for _, list := range h.handles {
			open = append(open, list...)
		}
		h.mu.Unlock()
		for _, eh := range open {
			_ = eh.Release(context.Background())
		}
		_ = h.Stop(context.Background())
	})

	// Seed an existing remote extent journal file (8192 bytes) representing txn 0.
	oldBody := string(make([]byte, 8192))
	f.seedExtent(t, "/test.db-journal", oldBody)

	// Simulate writeback's asyncNamespaceQueue: an in-flight async DELETE on
	// /test.db-journal plus an armed tombstone that causes lower-layer GetAttr
	// to return ENOENT until cleared.
	deleteStarted := make(chan struct{})
	allowDelete := make(chan struct{})
	deleteDone := make(chan struct{})
	var releaseOnce sync.Once
	releaseDelete := func() { releaseOnce.Do(func() { close(allowDelete) }) }
	t.Cleanup(releaseDelete)

	var tombstoned atomic.Bool
	tombstoned.Store(true)
	var waitCalls atomic.Int32
	var clearCalls atomic.Int32

	go func() {
		close(deleteStarted)
		<-allowDelete
		f.mu.Lock()
		delete(f.extent, "/test.db-journal")
		delete(f.ids, "/test.db-journal")
		f.mu.Unlock()
		close(deleteDone)
	}()
	<-deleteStarted

	h.SetNamespaceWaiter(func(ctx context.Context, path string) error {
		if path != "/test.db-journal" {
			return nil
		}
		waitCalls.Add(1)
		select {
		case <-deleteDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	h.SetTombstoneClearer(func(path string) {
		if path == "/test.db-journal" {
			clearCalls.Add(1)
			tombstoned.Store(false)
		}
	})

	// Start OpCreate for txn 1 while the async DELETE is still in flight.
	ctx := context.Background()
	type createOutcome struct {
		res fs.Result
		err error
	}
	createDone := make(chan createOutcome, 1)
	go func() {
		res, err := h.Do(ctx, &fs.Op{
			Kind:    fs.OpCreate,
			Path:    "/test.db-journal",
			Flags:   uint32(syscall.O_CREAT | syscall.O_RDWR),
			Mode:    0o644,
			HasMode: true,
		}, func(context.Context, *fs.Op) (fs.Result, error) {
			t.Errorf("unexpected fallthrough to next on *.db-journal extent create")
			return fs.Result{}, nil
		})
		createDone <- createOutcome{res: res, err: err}
	}()

	// OpCreate must stay blocked until the async DELETE finishes rather than
	// opening the pre-unlink 8192-byte extent file.
	select {
	case out := <-createDone:
		t.Fatalf("OpCreate returned before pending async DELETE finished: attr=%+v err=%v", out.res.Attr, out.err)
	case <-time.After(60 * time.Millisecond):
	}

	releaseDelete()
	out := <-createDone
	if out.err != nil {
		t.Fatalf("OpCreate after DELETE: %v", out.err)
	}
	if out.res.Handle == nil {
		t.Fatal("OpCreate returned nil handle")
	}
	if out.res.Attr == nil || out.res.Attr.Size != 0 {
		t.Errorf("fresh OpCreate attr = %+v, want Size=0 (not stale pre-unlink 8192)", out.res.Attr)
	}
	if waitCalls.Load() == 0 {
		t.Errorf("expected waitNamespace to be called for /test.db-journal")
	}
	if clearCalls.Load() == 0 || tombstoned.Load() {
		t.Errorf("expected tombstone to be cleared after fresh create (clearCalls=%d, tombstoned=%v)", clearCalls.Load(), tombstoned.Load())
	}

	// Write 4096 bytes and Sync (commits the fresh extent file to fakeV2).
	newBody := make([]byte, 4096)
	for i := range newBody {
		newBody[i] = byte('A' + (i % 26))
	}
	if err := out.res.Handle.Write(ctx, 0, newBody); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := out.res.Handle.Sync(ctx); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Post-commit OpGetAttr falls through to lower layer; because tombstone was
	// cleared, it must NOT hit ENOENT.
	getRes, err := h.Do(ctx, &fs.Op{
		Kind: fs.OpGetAttr,
		Path: "/test.db-journal",
	}, func(context.Context, *fs.Op) (fs.Result, error) {
		if tombstoned.Load() {
			return fs.Result{}, fs.ErrNotFound
		}
		return fs.Result{Attr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: int64(len(newBody))}}, nil
	})
	if err != nil {
		t.Fatalf("OpGetAttr after Sync: %v", err)
	}
	if getRes.Attr == nil || getRes.Attr.Size != int64(len(newBody)) {
		t.Errorf("OpGetAttr attr = %+v, want Size=%d", getRes.Attr, len(newBody))
	}
	if err := out.res.Handle.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func TestExtentEngineHandleSyncWaitsForNamespaceChmod(t *testing.T) {
	f := newFakeV2(t)
	eng := NewEngine(EngineConfig{
		Client:     client.New(f.URL, ""),
		RemoteRoot: "/",
		CacheDir:   engineCacheDir(t),
	})
	h := New(Options{
		Engine:    eng,
		Threshold: 1,
		Patterns:  []string{"*.db"},
	})
	t.Cleanup(func() {
		h.mu.Lock()
		var open []*engineHandle
		for _, list := range h.handles {
			open = append(open, list...)
		}
		h.mu.Unlock()
		for _, eh := range open {
			_ = eh.Release(context.Background())
		}
		_ = h.Stop(context.Background())
	})

	f.seedExtent(t, "/app.db", string(make([]byte, 4096)))

	chmodGate := make(chan struct{})
	var gateOnce sync.Once
	unlockChmod := func() { gateOnce.Do(func() { close(chmodGate) }) }
	t.Cleanup(unlockChmod)

	var (
		waitMu     sync.Mutex
		waitErr    error
		waitHit    = make(chan struct{}, 2)
		gateActive atomic.Bool
	)
	h.SetNamespaceWaiter(func(ctx context.Context, path string) error {
		if path != "/app.db" {
			return nil
		}
		if gateActive.Load() {
			select {
			case waitHit <- struct{}{}:
			default:
			}
			select {
			case <-chmodGate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		waitMu.Lock()
		err := waitErr
		waitMu.Unlock()
		return err
	})

	ctx := context.Background()
	openRes, err := h.Do(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/app.db",
		Flags: uint32(syscall.O_RDWR),
	}, func(context.Context, *fs.Op) (fs.Result, error) {
		t.Fatalf("unexpected fallthrough on existing extent open")
		return fs.Result{}, nil
	})
	if err != nil || openRes.Handle == nil {
		t.Fatalf("open landed extent file: res=%+v err=%v", openRes, err)
	}

	// 1. Sync must wait for an in-flight async chmod on /app.db before returning.
	gateActive.Store(true)
	syncDone := make(chan error, 1)
	go func() {
		syncDone <- openRes.Handle.Sync(ctx)
	}()
	select {
	case <-waitHit:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for engineHandle.Sync to call waitNamespace")
	}
	select {
	case err := <-syncDone:
		t.Fatalf("engineHandle.Sync returned before pending chmod finished (err=%v)", err)
	case <-time.After(60 * time.Millisecond):
	}
	unlockChmod()
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatalf("engineHandle.Sync after chmod settled: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("engineHandle.Sync did not return after chmod settled")
	}

	// 2. Sync must surface a permanent chmod failure recorded in asyncNS.
	wantErr := errors.New("async chmod failed: HTTP 500")
	waitMu.Lock()
	waitErr = wantErr
	waitMu.Unlock()
	if err := openRes.Handle.Sync(ctx); !errors.Is(err, wantErr) {
		t.Fatalf("engineHandle.Sync error = %v, want %v", err, wantErr)
	}
}

func TestDeferredUnlinkWaitsForExtentCloseBeforeConditionalDelete(t *testing.T) {
	h := New(Options{})
	const path = "/file"
	id := "original"
	h.handles[path] = []*engineHandle{{}}
	op := &fs.Op{Kind: fs.OpUnlink, Path: path, DeferredUnlinkID: &id}
	calls := 0
	next := func(_ context.Context, got *fs.Op) (fs.Result, error) {
		calls++
		if got.DeferredUnlinkID == nil || *got.DeferredUnlinkID != "original" {
			t.Fatal("lost deferred identity")
		}
		return fs.Result{}, nil
	}
	if _, err := h.Do(t.Context(), op, next); !errors.Is(err, syscall.EAGAIN) || calls != 0 {
		t.Fatalf("open: err=%v calls=%d", err, calls)
	}
	delete(h.handles, path)
	if _, err := h.Do(t.Context(), op, next); err != nil || calls != 1 {
		t.Fatalf("closed: err=%v calls=%d", err, calls)
	}
}

func TestDeferredUnlinkUnknownIDPreservesConditionalGuard(t *testing.T) {
	h := New(Options{})
	const path = "/file"
	empty := ""
	h.handles[path] = []*engineHandle{{}}
	op := &fs.Op{Kind: fs.OpUnlink, Path: path, DeferredUnlinkID: &empty}
	calls := 0
	next := func(_ context.Context, got *fs.Op) (fs.Result, error) {
		calls++
		if got.DeferredUnlinkID == nil || *got.DeferredUnlinkID != "" || got.DeferredUnlinkNeverPublished {
			t.Fatalf("extent lost unknown conditional identity: id=%v neverPublished=%v", got.DeferredUnlinkID, got.DeferredUnlinkNeverPublished)
		}
		return fs.Result{}, nil
	}
	if _, err := h.Do(t.Context(), op, next); !errors.Is(err, syscall.EAGAIN) || calls != 0 {
		t.Fatalf("open: err=%v calls=%d", err, calls)
	}
	delete(h.handles, path)
	if _, err := h.Do(t.Context(), op, next); err != nil || calls != 1 {
		t.Fatalf("closed: err=%v calls=%d", err, calls)
	}
}

func TestDeferredUnlinkMismatchForgetsExtentState(t *testing.T) {
	f := newFakeV2(t)
	eng := NewEngine(EngineConfig{
		Client:     client.New(f.URL, ""),
		RemoteRoot: "/",
		CacheDir:   engineCacheDir(t),
	})
	h := New(Options{Engine: eng, Events: fs.NewEventBus()})
	const path = "/replaced.bin"
	h.classic.mark(path, 1, "res-1")
	eng.Bridge.RememberPathForTest(inoFor(eng.Bridge.fullPath(path)), path)
	id := "res-1"
	_, err := h.Do(t.Context(), &fs.Op{Kind: fs.OpUnlink, Path: path, DeferredUnlinkID: &id}, func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{}, client.ErrResourceMismatch
	})
	if !errors.Is(err, client.ErrResourceMismatch) {
		t.Fatalf("unlink error = %v, want ErrResourceMismatch", err)
	}
	if h.IsKnownClassic(path, 1) {
		t.Fatal("classic layout cache kept stale state after resource mismatch")
	}
	if got := eng.Bridge.PathsOf(path); got != "" {
		t.Fatalf("bridge path mapping = %q, want cleared", got)
	}
}
