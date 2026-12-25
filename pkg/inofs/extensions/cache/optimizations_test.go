package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Instrumented Backend Helpers for Optimization Tests */

type hookedFS struct {
	*countingFS

	onReadDir   func(ctx context.Context, ino uint64)
	onReadAtDst func(ctx context.Context, ino uint64, off int64, dstLen int)
}

func newHookedFS() *hookedFS {
	return &hookedFS{countingFS: newCountingFS()}
}

func (h *hookedFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	h.readDirs.Add(1)
	if h.onReadDir != nil {
		h.onReadDir(ctx, ino)
	}
	return h.mem.ReadDir(ctx, ino)
}

func (h *hookedFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	h.readAts.Add(1)
	if h.onReadAtDst != nil {
		h.onReadAtDst(ctx, ino, off, len(dst))
	}
	if h.onReadAt != nil {
		h.onReadAt(ctx, ino, off)
	}
	return h.mem.ReadAt(ctx, ino, off, dst)
}

func (h *hookedFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	return h.mem.BatchCreate(ctx, items)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

/* Task 1: DirTTL Independent of NegativeTTL */

func TestCacheDirTTLDefaultsAndNegativeIndependence(t *testing.T) {
	// Default checks across shared, short-EntryTTL, exclusive, and disabled modes.
	sharedDefault := (Config{}).withDefaults()
	if sharedDefault.DirTTL != defaultSharedDirTTL {
		t.Fatalf("shared default DirTTL = %v, want %v", sharedDefault.DirTTL, defaultSharedDirTTL)
	}
	sharedProdEntry := (Config{EntryTTL: 60 * time.Second, NegativeTTL: 2 * time.Second}).withDefaults()
	if sharedProdEntry.DirTTL != defaultSharedDirTTL {
		t.Fatalf("shared EntryTTL=60s DirTTL = %v, want %v", sharedProdEntry.DirTTL, defaultSharedDirTTL)
	}
	sharedShortEntry := (Config{EntryTTL: 20 * time.Millisecond, NegativeTTL: 20 * time.Millisecond}).withDefaults()
	if sharedShortEntry.DirTTL != 20*time.Millisecond {
		t.Fatalf("shared short EntryTTL DirTTL = %v, want 20ms", sharedShortEntry.DirTTL)
	}
	exclDefault := (Config{Exclusive: true}).withDefaults()
	if exclDefault.DirTTL != defaultExclusiveTTL {
		t.Fatalf("exclusive default DirTTL = %v, want %v", exclDefault.DirTTL, defaultExclusiveTTL)
	}
	disabledDir := (Config{DirTTL: -1}).withDefaults()
	if newMetaCache(disabledDir).dirEnabled() {
		t.Fatalf("DirTTL < 0 must disable dir caching")
	}

	ctx := context.Background()
	backend := newHookedFS()
	_, f, err := backend.mem.Create(ctx, inofs.RootIno, "keep.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create keep: %v", err)
	}
	_ = f.Release(ctx)

	cfs := New(backend, Config{
		AttrTTL:                  5 * time.Second,
		EntryTTL:                 5 * time.Second,
		NegativeTTL:              25 * time.Millisecond,
		DirTTL:                   400 * time.Millisecond,
		DisableLookupDirPrefetch: true,
		ReadaheadBlocks:          -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Populate complete dir snapshot via ReadDir.
	if entries, err := cfs.ReadDir(ctx, inofs.RootIno); err != nil || len(entries) != 1 {
		t.Fatalf("initial ReadDir: len=%d err=%v", len(entries), err)
	}
	// Also create a new empty subdir to verify markDirEmpty uses DirTTL, not NegativeTTL.
	subAttr, err := cfs.Mkdir(ctx, inofs.RootIno, "sub", 0o755)
	if err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}

	// Wait past NegativeTTL (25ms), well before DirTTL (400ms).
	time.Sleep(60 * time.Millisecond)

	// Dir snapshot MUST still be fresh for ReadDir and serve negative Lookups in 0 RTT!
	readDirsBefore := backend.readDirs.Load()
	lookupsBefore := backend.lookups.Load()

	if entries, err := cfs.ReadDir(ctx, inofs.RootIno); err != nil || len(entries) != 2 {
		t.Fatalf("cached ReadDir past NegativeTTL: len=%d err=%v", len(entries), err)
	}
	for _, missing := range []string{"nope-1.txt", "nope-2.txt", "nope-3.txt"} {
		if _, err := cfs.Lookup(ctx, inofs.RootIno, missing); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(%s): err=%v, want ErrNotFound", missing, err)
		}
	}
	// Newly created empty dir also survives past NegativeTTL and serves negative hits in 0 RTT.
	if _, err := cfs.Lookup(ctx, subAttr.Ino, "absent-in-sub"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup in empty sub: err=%v, want ErrNotFound", err)
	}
	if backend.readDirs.Load() != readDirsBefore || backend.lookups.Load() != lookupsBefore {
		t.Fatalf("expected 0 backend RPCs past NegativeTTL within DirTTL: readDirs=%d lookups=%d",
			backend.readDirs.Load()-readDirsBefore, backend.lookups.Load()-lookupsBefore)
	}

	// Lock files in shared mode are STILL never negative-cached even with fresh dirMap!
	if _, err := cfs.Lookup(ctx, inofs.RootIno, "index.lock"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup(index.lock): err=%v, want ErrNotFound", err)
	}
	if backend.lookups.Load() != lookupsBefore+1 {
		t.Fatalf("expected lock file lookup to hit backend in shared mode, delta=%d", backend.lookups.Load()-lookupsBefore)
	}

	// BatchCreate updates dirMap incrementally WITHOUT invalidating parent's complete listing!
	res, err := cfs.BatchCreate(ctx, []inofs.BatchCreateItem{
		{ParentIno: subAttr.Ino, Name: "b1.txt", Mode: 0o644, Data: []byte("hello")},
		{ParentIno: subAttr.Ino, Name: "b2.txt", Mode: 0o644, Data: []byte("world")},
	})
	if err != nil || len(res) != 2 || res[0].Err != nil || res[1].Err != nil {
		t.Fatalf("BatchCreate: res=%+v err=%v", res, err)
	}
	lookupsBefore = backend.lookups.Load()
	readDirsBefore = backend.readDirs.Load()
	if got, err := cfs.Lookup(ctx, subAttr.Ino, "b1.txt"); err != nil || got.Ino != res[0].Attr.Ino {
		t.Fatalf("Lookup(b1.txt) after BatchCreate: attr=%+v err=%v", got, err)
	}
	if _, err := cfs.Lookup(ctx, subAttr.Ino, "still-absent"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup(still-absent) after BatchCreate: err=%v", err)
	}
	if subEntries, err := cfs.ReadDir(ctx, subAttr.Ino); err != nil || len(subEntries) != 2 {
		t.Fatalf("ReadDir(sub) after BatchCreate: len=%d err=%v", len(subEntries), err)
	}
	if backend.lookups.Load() != lookupsBefore || backend.readDirs.Load() != readDirsBefore {
		t.Fatalf("BatchCreate unexpectedly invalidated parent dir listing: lookups=%d readDirs=%d",
			backend.lookups.Load()-lookupsBefore, backend.readDirs.Load()-readDirsBefore)
	}

	// NegativeTTL < 0 still disables negative lookups even when DirTTL > 0.
	noNegBackend := newHookedFS()
	noNegFS := New(noNegBackend, Config{
		DirTTL:                   5 * time.Second,
		NegativeTTL:              -1,
		DisableLookupDirPrefetch: true,
		ReadaheadBlocks:          -1,
	})
	t.Cleanup(func() { _ = noNegFS.Stop(ctx) })
	if _, err := noNegFS.ReadDir(ctx, inofs.RootIno); err != nil {
		t.Fatalf("noNeg ReadDir: %v", err)
	}
	if _, err := noNegFS.Lookup(ctx, inofs.RootIno, "missing"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("noNeg Lookup: %v", err)
	}
	if noNegBackend.lookups.Load() != 1 {
		t.Fatalf("expected NegativeTTL < 0 to bypass negative dir snapshot, lookups=%d", noNegBackend.lookups.Load())
	}

	// Once DirTTL elapses, ReadDir refreshes from backend.
	time.Sleep(380 * time.Millisecond)
	readDirsBefore = backend.readDirs.Load()
	if _, err := cfs.ReadDir(ctx, inofs.RootIno); err != nil {
		t.Fatalf("post-DirTTL ReadDir: %v", err)
	}
	if backend.readDirs.Load() != readDirsBefore+1 {
		t.Fatalf("expected backend ReadDir after DirTTL expiry, delta=%d", backend.readDirs.Load()-readDirsBefore)
	}
}

/* Task 2: Directory-Neighborhood Lookup-Miss Prefetcher */

func TestCacheLookupMissDirPrefetchAndRaceSafeFencing(t *testing.T) {
	ctx := context.Background()

	// Part 1: 2 distinct misses trigger 1 background ReadDir; subsequent misses hit in 0 RTT.
	backend := newHookedFS()
	dirAttr, err := backend.mem.Mkdir(ctx, inofs.RootIno, "work", 0o755)
	if err != nil {
		t.Fatalf("mkdir work: %v", err)
	}
	for _, name := range []string{"exist-1.txt", "exist-2.txt"} {
		_, f, cerr := backend.mem.Create(ctx, dirAttr.Ino, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if cerr != nil {
			t.Fatalf("create %s: %v", name, cerr)
		}
		_ = f.Release(ctx)
	}

	cfs := New(backend, Config{
		AttrTTL:         5 * time.Second,
		EntryTTL:        5 * time.Second,
		NegativeTTL:     2 * time.Second,
		DirTTL:          10 * time.Second,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Miss #1 does not trigger prefetch yet.
	if _, err := cfs.Lookup(ctx, dirAttr.Ino, "miss-a"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("miss-a: %v", err)
	}
	// Repeating the same name or looking up lock files must not trigger prefetch.
	if _, err := cfs.Lookup(ctx, dirAttr.Ino, "miss-a"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("repeat miss-a: %v", err)
	}
	if _, err := cfs.Lookup(ctx, dirAttr.Ino, "work.lock"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("lock miss: %v", err)
	}
	time.Sleep(25 * time.Millisecond)
	if got := backend.readDirs.Load(); got != 0 {
		t.Fatalf("expected 0 ReadDir before 2nd distinct non-lock miss, got %d", got)
	}

	// Miss #2 (distinct) triggers exactly 1 background ReadDir.
	if _, err := cfs.Lookup(ctx, dirAttr.Ino, "miss-b"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("miss-b: %v", err)
	}
	waitUntil(t, 2*time.Second, "lookup-miss dir prefetch to populate dirMap", func() bool {
		return backend.readDirs.Load() == 1 && cfs.meta.hasFreshDir(dirAttr.Ino, time.Now())
	})

	// Subsequent 20 misses AND lookups of existing siblings resolve with 0 backend calls!
	lookupsBefore := backend.lookups.Load()
	getAttrsBefore := backend.getAttrs.Load()
	for i := range 20 {
		name := fmt.Sprintf("new-file-%02d", i)
		if _, err := cfs.Lookup(ctx, dirAttr.Ino, name); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(%s): %v, want ErrNotFound", name, err)
		}
	}
	for _, name := range []string{"exist-1.txt", "exist-2.txt"} {
		if _, err := cfs.Lookup(ctx, dirAttr.Ino, name); err != nil {
			t.Fatalf("Lookup(%s): %v", name, err)
		}
	}
	if backend.lookups.Load() != lookupsBefore || backend.getAttrs.Load() != getAttrsBefore {
		t.Fatalf("expected 0 backend calls after dir prefetch: lookups=%d getAttrs=%d",
			backend.lookups.Load()-lookupsBefore, backend.getAttrs.Load()-getAttrsBefore)
	}
	if backend.readDirs.Load() != 1 {
		t.Fatalf("expected exactly 1 background ReadDir, got %d", backend.readDirs.Load())
	}

	// Part 2: Unrelated mutations in another directory must NOT fence prefetch of dirA!
	dirA, err := backend.mem.Mkdir(ctx, inofs.RootIno, "dirA", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirA: %v", err)
	}
	dirB, err := backend.mem.Mkdir(ctx, inofs.RootIno, "dirB", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirB: %v", err)
	}

	aEntered := make(chan struct{})
	aRelease := make(chan struct{})
	var aOnce sync.Once
	backend.onReadDir = func(_ context.Context, ino uint64) {
		if ino == dirA.Ino {
			aOnce.Do(func() {
				close(aEntered)
				<-aRelease
			})
		}
	}

	_, _ = cfs.Lookup(ctx, dirA.Ino, "a-miss-1")
	_, _ = cfs.Lookup(ctx, dirA.Ino, "a-miss-2")
	<-aEntered

	// Mutate unrelated dirB (bumps global cacheGen, NOT dirMutGen[dirA]).
	_, bf, err := cfs.Create(ctx, dirB.Ino, "unrelated.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create in dirB: %v", err)
	}
	_ = bf.Release(ctx)

	close(aRelease)
	waitUntil(t, 2*time.Second, "dirA prefetch installed despite unrelated dirB write", func() bool {
		return cfs.meta.hasFreshDir(dirA.Ino, time.Now())
	})
	lookupsBefore = backend.lookups.Load()
	if _, err := cfs.Lookup(ctx, dirA.Ino, "a-miss-3"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("dirA negative hit: %v", err)
	}
	if backend.lookups.Load() != lookupsBefore {
		t.Fatalf("expected 0 backend lookups on dirA after prefetch, delta=%d", backend.lookups.Load()-lookupsBefore)
	}

	// Part 3: Concurrent mutation on the SAME parent fences stale background ReadDir!
	dirC, err := backend.mem.Mkdir(ctx, inofs.RootIno, "dirC", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirC: %v", err)
	}
	cEntered := make(chan struct{})
	cRelease := make(chan struct{})
	var cOnce sync.Once
	backend.onReadDir = func(_ context.Context, ino uint64) {
		if ino == dirC.Ino {
			cOnce.Do(func() {
				close(cEntered)
				<-cRelease
			})
		}
	}

	_, _ = cfs.Lookup(ctx, dirC.Ino, "c-miss-1")
	_, _ = cfs.Lookup(ctx, dirC.Ino, "c-miss-2")
	<-cEntered

	// While background ReadDir(dirC) is paused before returning, Create a child in dirC.
	createdC, cf, err := cfs.Create(ctx, dirC.Ino, "concurrent.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("concurrent create in dirC: %v", err)
	}
	_ = cf.Release(ctx)
	close(cRelease)

	// Wait for background prefetch goroutine to complete and release its inflight marker.
	waitUntil(t, 2*time.Second, "dirC prefetch goroutine exit", func() bool {
		cfs.dirPrefetch.mu.Lock()
		_, busy := cfs.dirPrefetch.inflight[dirC.Ino]
		cfs.dirPrefetch.mu.Unlock()
		return !busy
	})

	// Stale ReadDir must NOT have been installed or dropped concurrent.txt!
	if cfs.meta.hasFreshDir(dirC.Ino, time.Now()) {
		t.Fatalf("stale dirC snapshot should have been fenced by concurrent Create")
	}
	gotC, err := cfs.Lookup(ctx, dirC.Ino, "concurrent.txt")
	if err != nil || gotC.Ino != createdC.Ino {
		t.Fatalf("concurrent.txt lost after fenced prefetch: attr=%+v err=%v", gotC, err)
	}

	// Part 4: Concurrent child data change during prefetch ReadDir must NOT reinsert stale attr!
	dirD, err := backend.mem.Mkdir(ctx, inofs.RootIno, "dirD", 0o755)
	if err != nil {
		t.Fatalf("mkdir dirD: %v", err)
	}
	childD, df, err := backend.mem.Create(ctx, dirD.Ino, "data.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create data.txt: %v", err)
	}
	_, _ = df.WriteAt(ctx, 0, []byte("v1"))
	_ = df.Release(ctx)

	dReadDone := make(chan struct{})
	dRelease := make(chan struct{})
	var dOnce sync.Once
	// Wrap backend via a child-attr race: ReadDir returns snapshot with old Size=2, then pauses.
	raceBackend := &postReadDirHookFS{
		hookedFS: backend,
		afterReadDir: func(ino uint64) {
			if ino == dirD.Ino {
				dOnce.Do(func() {
					close(dReadDone)
					<-dRelease
				})
			}
		},
	}
	raceFS := New(raceBackend, Config{
		AttrTTL:         5 * time.Second,
		EntryTTL:        5 * time.Second,
		NegativeTTL:     2 * time.Second,
		DirTTL:          10 * time.Second,
		Events:          backend.mem,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = raceFS.Stop(ctx) })

	_, _ = raceFS.Lookup(ctx, dirD.Ino, "d-miss-1")
	_, _ = raceFS.Lookup(ctx, dirD.Ino, "d-miss-2")
	<-dReadDone

	// Child mutates remotely and emits EventDataChanged while stale ReadDir(dirD) is about to publish!
	if _, err := backend.mem.WriteAt(ctx, childD.Ino, 0, []byte("v2-longer")); err != nil {
		t.Fatalf("write v2-longer: %v", err)
	}
	backend.mem.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: childD.Ino})
	close(dRelease)

	waitUntil(t, 2*time.Second, "dirD prefetch completion", func() bool {
		return raceFS.meta.hasFreshDir(dirD.Ino, time.Now())
	})
	gotD, err := raceFS.GetAttr(ctx, childD.Ino)
	if err != nil || gotD.Size != int64(len("v2-longer")) {
		t.Fatalf("stale child attr installed by prefetch: size=%d err=%v, want %d", gotD.Size, err, len("v2-longer"))
	}

	// Part 5: DisableLookupDirPrefetch suppresses all background ReadDirs.
	disBackend := newHookedFS()
	disFS := New(disBackend, Config{
		DisableLookupDirPrefetch: true,
		ReadaheadBlocks:          -1,
	})
	t.Cleanup(func() { _ = disFS.Stop(ctx) })
	for i := range 5 {
		_, _ = disFS.Lookup(ctx, inofs.RootIno, fmt.Sprintf("dis-%d", i))
	}
	time.Sleep(25 * time.Millisecond)
	if disBackend.readDirs.Load() != 0 {
		t.Fatalf("expected 0 ReadDir when DisableLookupDirPrefetch=true, got %d", disBackend.readDirs.Load())
	}
}

type postReadDirHookFS struct {
	*hookedFS
	afterReadDir func(ino uint64)
}

func (p *postReadDirHookFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	entries, err := p.mem.ReadDir(ctx, ino)
	if p.afterReadDir != nil {
		p.afterReadDir(ino)
	}
	return entries, err
}

/* Task 3: Adaptive 16 MiB Concurrent Readahead & 1 MiB Small-File Pooling */

func TestCacheReadaheadPlanRampAndStripeOrdering(t *testing.T) {
	const bs = 1024 * 1024 // 1 MiB
	dc := newDataCache((Config{
		BlockSize:    bs,
		MaxDataBytes: 64 * 1024 * 1024,
	}).withDefaults(), nil)

	if got := dc.maxReadaheadBlocks(); got != 16 {
		t.Fatalf("default 16 MiB maxReadaheadBlocks for 1 MiB blocks = %d, want 16", got)
	}

	// Sequential reads from block 0 ramp: 2 -> 4 -> 8 -> 16 -> 16.
	fileSize := int64(64 * bs)
	wantAhead := []int{2, 4, 8, 16, 16}
	for blk, want := range wantAhead {
		start, count := dc.planReadahead(100, int64(blk), int64(blk), bs, fileSize)
		if start != int64(blk+1) || count != want {
			t.Fatalf("blk %d: planReadahead = (%d, %d), want (%d, %d)", blk, start, count, blk+1, want)
		}
	}

	// Out-of-order kernel readahead (blk 6 before blk 5) keeps streak intact without reset.
	if start, count := dc.planReadahead(100, 6, 6, bs, fileSize); start != 7 || count != 16 {
		t.Fatalf("out-of-order blk 6: got (%d, %d), want (7, 16)", start, count)
	}
	if _, count := dc.planReadahead(100, 5, 5, bs, fileSize); count != 0 {
		t.Fatalf("behind-frontier blk 5: count=%d, want 0", count)
	}
	if start, count := dc.planReadahead(100, 7, 7, bs, fileSize); start != 8 || count != 16 {
		t.Fatalf("post-ooo blk 7: got (%d, %d), want (8, 16)", start, count)
	}

	// Random jump far away resets streak cleanly.
	if _, count := dc.planReadahead(100, 40, 40, bs, fileSize); count != 0 {
		t.Fatalf("random seek blk 40: count=%d, want 0", count)
	}

	// Mid-file sequential ramp from block 40: 1 -> 2 -> 4 -> 8 -> 16.
	midWant := []int{1, 2, 4, 8, 16}
	for i, want := range midWant {
		blk := int64(41 + i)
		start, count := dc.planReadahead(100, blk, blk, bs, fileSize)
		if start != blk+1 || count != want {
			t.Fatalf("mid-file blk %d: got (%d, %d), want (%d, %d)", blk, start, count, blk+1, want)
		}
	}

	// Stripe ordering interleaves across 4 MiB S3 objects while keeping immediate next block first.
	seq := make([]int64, 16)
	for i := range seq {
		seq[i] = int64(4 + i)
	}
	ordered := orderReadaheadBlocks(seq, bs)
	wantFirstWave := []int64{4, 8, 12, 16}
	for i, want := range wantFirstWave {
		if ordered[i] != want {
			t.Fatalf("ordered[%d] = %d, want %d (full=%v)", i, ordered[i], want, ordered)
		}
	}

	// Explicit ReadaheadBlocks > 0 caps window; < 0 disables readahead.
	dcCap := newDataCache((Config{BlockSize: bs, ReadaheadBlocks: 3}).withDefaults(), nil)
	if got := dcCap.maxReadaheadBlocks(); got != 3 {
		t.Fatalf("explicit ReadaheadBlocks=3 maxReadaheadBlocks = %d, want 3", got)
	}
	dcOff := newDataCache((Config{BlockSize: bs, ReadaheadBlocks: -1}).withDefaults(), nil)
	if got := dcOff.maxReadaheadBlocks(); got != 0 {
		t.Fatalf("ReadaheadBlocks=-1 maxReadaheadBlocks = %d, want 0", got)
	}
	dcBytesOff := newDataCache((Config{BlockSize: bs, ReadaheadMaxBytes: -1}).withDefaults(), nil)
	if got := dcBytesOff.maxReadaheadBlocks(); got != 0 {
		t.Fatalf("ReadaheadMaxBytes=-1 maxReadaheadBlocks = %d, want 0", got)
	}
}

func TestCacheAdaptiveConcurrentReadahead16MiB(t *testing.T) {
	ctx := context.Background()
	const (
		bs       = 1024 * 1024 // 1 MiB blocks
		numBlks  = 20          // 20 MiB file (5 x 4 MiB stripes)
		fileSize = numBlks * bs
	)
	backend := newHookedFS()
	payload := makePatternPayload(fileSize)
	attr, f, err := backend.mem.Create(ctx, inofs.RootIno, "big20m.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, payload); err != nil {
		t.Fatalf("write 20 MiB: %v", err)
	}
	_ = f.Release(ctx)

	var inFlight atomic.Int64
	var maxConcurrent atomic.Int64
	backend.onReadAt = func(_ context.Context, _ uint64, off int64) {
		// Delay background readahead blocks (>= 4 MiB) so concurrent workers overlap deterministically.
		if off >= 4*bs {
			cur := inFlight.Add(1)
			recordMaxAtomic(&maxConcurrent, cur)
			time.Sleep(25 * time.Millisecond)
			inFlight.Add(-1)
		}
	}

	cfs := New(backend, Config{
		BlockSize:               bs,
		MaxDataBytes:            64 * 1024 * 1024,
		ParallelReadConcurrency: 4,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	if _, err := cfs.GetAttr(ctx, attr.Ino); err != nil {
		t.Fatalf("getattr: %v", err)
	}

	// Sequential reads of blocks 0..3 ramp readahead window to 16 MiB (blocks 4..19)
	// and spawn up to 4 concurrent readahead workers pulling blocks in parallel!
	buf := make([]byte, bs)
	for blk := range 4 {
		n, err := cfs.ReadAt(ctx, attr.Ino, int64(blk)*bs, buf)
		if err != nil || n != bs {
			t.Fatalf("read blk %d: n=%d err=%v", blk, n, err)
		}
		if !bytes.Equal(buf, payload[blk*bs:(blk+1)*bs]) {
			t.Fatalf("blk %d content mismatch", blk)
		}
	}

	waitUntil(t, 5*time.Second, "concurrent readahead to cache remaining blocks", func() bool {
		return maxConcurrent.Load() >= 2 && cfs.data.hasBlock(attr.Ino, numBlks-1)
	})

	if got := maxConcurrent.Load(); got < 2 || got > 4 {
		t.Fatalf("concurrent readahead maxConcurrent = %d, want in [2, 4]", got)
	}

	// Reading the remaining 16 MiB must verify byte-exact and hit L1 with 0 extra backend calls!
	waitUntil(t, 5*time.Second, "all 20 blocks cached in L1", func() bool {
		for blk := int64(4); blk < numBlks; blk++ {
			if !cfs.data.hasBlock(attr.Ino, blk) {
				return false
			}
		}
		return true
	})
	readsBefore := backend.readAts.Load()
	for blk := 4; blk < numBlks; blk++ {
		n, err := cfs.ReadAt(ctx, attr.Ino, int64(blk)*bs, buf)
		if err != nil || n != bs || !bytes.Equal(buf, payload[blk*bs:(blk+1)*bs]) {
			t.Fatalf("cached read blk %d: n=%d err=%v", blk, n, err)
		}
	}
	if delta := backend.readAts.Load() - readsBefore; delta != 0 {
		t.Fatalf("expected 0 backend reads after 16 MiB readahead completed, got %d", delta)
	}
}

func TestCache1MiBBlockSizeSmallFileNoOverAlloc(t *testing.T) {
	ctx := context.Background()
	const bs = 1024 * 1024 // 1 MiB
	backend := newHookedFS()

	// Case 1: 4 KiB file read with BlockSize = 1 MiB.
	smallPayload := makePatternPayload(4096)
	smallAttr, sf, err := backend.mem.Create(ctx, inofs.RootIno, "tiny4k.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create tiny4k: %v", err)
	}
	if _, err := sf.WriteAt(ctx, 0, smallPayload); err != nil {
		t.Fatalf("write tiny4k: %v", err)
	}
	_ = sf.Release(ctx)

	// Case 2: 1 MiB + 4 KiB file: tail block 1 must allocate 4 KiB, not 1 MiB.
	tailPayload := makePatternPayload(bs + 4096)
	tailAttr, tf, err := backend.mem.Create(ctx, inofs.RootIno, "tail.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create tail: %v", err)
	}
	if _, err := tf.WriteAt(ctx, 0, tailPayload); err != nil {
		t.Fatalf("write tail: %v", err)
	}
	_ = tf.Release(ctx)

	var mu sync.Mutex
	seenReadLens := make(map[blockKey]int)
	backend.onReadAtDst = func(_ context.Context, ino uint64, off int64, dstLen int) {
		mu.Lock()
		seenReadLens[blockKey{ino: ino, blockIdx: off / bs}] = dstLen
		mu.Unlock()
	}

	cfs := New(backend, Config{
		BlockSize:       bs,
		MaxDataBytes:    64 * 1024 * 1024,
		ReadaheadBlocks: -1,
	})
	t.Cleanup(func() { _ = cfs.Stop(ctx) })

	// Populate known sizes via GetAttr (matches FUSE Lookup/GetAttr before Read).
	if _, err := cfs.GetAttr(ctx, smallAttr.Ino); err != nil {
		t.Fatalf("getattr small: %v", err)
	}
	if _, err := cfs.GetAttr(ctx, tailAttr.Ino); err != nil {
		t.Fatalf("getattr tail: %v", err)
	}

	dst := make([]byte, 4096)
	n, err := cfs.ReadAt(ctx, smallAttr.Ino, 0, dst)
	if err != nil || n != 4096 || !bytes.Equal(dst, smallPayload) {
		t.Fatalf("read tiny4k: n=%d err=%v", n, err)
	}

	mu.Lock()
	gotSmallDstLen := seenReadLens[blockKey{ino: smallAttr.Ino, blockIdx: 0}]
	mu.Unlock()
	if gotSmallDstLen != 4096 {
		t.Fatalf("4 KiB file with 1 MiB BlockSize allocated backend read buf of %d bytes, want 4096", gotSmallDstLen)
	}

	// Verify pooled L1 block backing is 4 KiB class (class 0), never 1 MiB (class 4).
	blkRef, hit, stale := cfs.data.getRef(smallAttr.Ino, 0, 0, time.Now())
	if !hit || stale {
		t.Fatalf("expected tiny4k cached in L1: hit=%v stale=%v", hit, stale)
	}
	if blkRef.classIdx != 0 || blkRef.backing == nil || len(*blkRef.backing) != 4096 {
		t.Fatalf("tiny4k pooled buf classIdx=%d backingLen=%d, want classIdx=0 backingLen=4096",
			blkRef.classIdx, len(*blkRef.backing))
	}
	blkRef.Release()

	// Verify tail block of 1 MiB + 4 KiB file also allocates only 4 KiB!
	tailDst := make([]byte, 4096)
	n, err = cfs.ReadAt(ctx, tailAttr.Ino, bs, tailDst)
	if err != nil || n != 4096 || !bytes.Equal(tailDst, tailPayload[bs:]) {
		t.Fatalf("read tail block: n=%d err=%v", n, err)
	}
	mu.Lock()
	gotTailDstLen := seenReadLens[blockKey{ino: tailAttr.Ino, blockIdx: 1}]
	mu.Unlock()
	if gotTailDstLen != 4096 {
		t.Fatalf("tail 4 KiB block allocated backend read buf of %d bytes, want 4096", gotTailDstLen)
	}
}
