package writeback

import (
	"context"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

func createRealBindingTestInode(t *testing.T, spy *spyFS, name string) uint64 {
	t.Helper()
	ctx := context.Background()
	attr, f, err := spy.mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("release %s: %v", name, err)
	}
	return attr.Ino
}

func waitForBindingTestState(t *testing.T, what string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ready() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestInodeBufHasPendingFlushCoversBindingStates(t *testing.T) {
	mode := uint32(0o600)
	tests := []struct {
		name string
		set  func(*inodeBuf)
		want bool
	}{
		{name: "empty", set: func(*inodeBuf) {}, want: false},
		{name: "dirty", set: func(b *inodeBuf) { b.intervals.insert(0, []byte("dirty")) }, want: true},
		{name: "in-flight-data", set: func(b *inodeBuf) { b.inFlight.insert(0, []byte("flight")) }, want: true},
		{name: "truncate", set: func(b *inodeBuf) { b.hasTruncate = true }, want: true},
		{name: "pending-size", set: func(b *inodeBuf) { b.hasPendingSize = true }, want: true},
		{name: "metadata", set: func(b *inodeBuf) { b.meta = &dirtyMeta{mode: &mode} }, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf inodeBuf
			tt.set(&buf)
			if got := buf.hasPendingFlush(); got != tt.want {
				t.Fatalf("hasPendingFlush = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPendingSnapshotIncludesPendingStatesAndIsImmutable(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	wb, err := New(spy, Config{Policy: PolicyWriteBack})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	dirtyIno := createRealBindingTestInode(t, spy, "dirty.txt")
	if _, err := wb.WriteAt(ctx, dirtyIno, 0, []byte("dirty")); err != nil {
		t.Fatalf("dirty write: %v", err)
	}
	metaIno := createRealBindingTestInode(t, spy, "meta.txt")
	mode := uint32(0o600)
	if _, err := wb.SetAttr(ctx, metaIno, inofs.SetAttrRequest{Mode: &mode}); err != nil {
		t.Fatalf("metadata set: %v", err)
	}
	truncIno := createRealBindingTestInode(t, spy, "trunc.txt")
	zero := int64(0)
	if _, err := wb.SetAttr(ctx, truncIno, inofs.SetAttrRequest{Size: &zero}); err != nil {
		t.Fatalf("truncate set: %v", err)
	}
	tempAttr, tempFile, err := wb.Create(ctx, inofs.RootIno, "deferred.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("deferred create: %v", err)
	}
	if err := tempFile.Release(ctx); err != nil {
		t.Fatalf("release deferred: %v", err)
	}

	for _, ino := range []uint64{dirtyIno, metaIno, truncIno, tempAttr.Ino} {
		if !wb.HasPendingWrite(ino) {
			t.Fatalf("missing pending inode %d at Forget", ino)
		}
	}
	wantInodes := []PendingInode{
		{Ino: dirtyIno},
		{Ino: metaIno},
		{Ino: truncIno},
	}
	sort.Slice(wantInodes, func(i, j int) bool { return wantInodes[i].Ino < wantInodes[j].Ino })
	want := PendingSnapshot{
		Inodes: wantInodes,
		Dentries: []PendingDentry{{
			ParentIno: inofs.RootIno,
			Name:      "deferred.txt",
			TempIno:   tempAttr.Ino,
		}},
	}

	writesBefore := spy.writeSegs.Load()
	batchesBefore := spy.batchCreates.Load()
	snap := wb.PendingSnapshot()
	if spy.writeSegs.Load() != writesBefore || spy.batchCreates.Load() != batchesBefore {
		t.Fatal("PendingSnapshot performed backend I/O")
	}
	if !reflect.DeepEqual(snap, want) {
		t.Fatalf("snapshot = %+v, want %+v", snap, want)
	}

	snap.Inodes[0].Ino = 0
	snap.Dentries[0].Name = "mutated"
	snap.Inodes = append(snap.Inodes, PendingInode{Ino: 99})
	if again := wb.PendingSnapshot(); !reflect.DeepEqual(again, want) {
		t.Fatalf("mutating returned snapshot changed state: got %+v, want %+v", again, want)
	}
}

func TestPendingSnapshotMarksInFlightCreateAndFlush(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	cacheDir := t.TempDir()
	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		SyncMode:            SyncStrict,
		CacheDir:            cacheDir,
		WriteCacheDir:       t.TempDir(),
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			_ = wb.Stop(context.Background())
		}
	})

	createBlock := make(chan struct{})
	createBlockClosed := false
	closeCreateBlock := func() {
		if !createBlockClosed {
			createBlockClosed = true
			close(createBlock)
		}
	}
	t.Cleanup(closeCreateBlock)
	spy.mu.Lock()
	spy.blockCh = createBlock
	spy.mu.Unlock()

	tempAttr, tempFile, err := wb.Create(ctx, inofs.RootIno, "inflight-create.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("deferred create: %v", err)
	}
	if err := tempFile.Release(ctx); err != nil {
		t.Fatalf("release deferred: %v", err)
	}
	wantDentry := PendingDentry{ParentIno: inofs.RootIno, Name: "inflight-create.txt", TempIno: tempAttr.Ino}
	if got := wb.PendingSnapshot(); len(got.Dentries) != 1 || got.Dentries[0] != wantDentry {
		t.Fatalf("deferred snapshot = %+v, want dentry %+v", got, wantDentry)
	}

	createDone := make(chan error, 1)
	go func() { createDone <- wb.materializeTempInoNoInline(ctx, tempAttr.Ino, 0) }()
	waitForBindingTestState(t, "in-flight create", func() bool {
		wb.mu.Lock()
		defer wb.mu.Unlock()
		_, ok := wb.inFlightCreates[tempAttr.Ino]
		return ok
	})
	wantDentry.InFlight = true
	if got := wb.PendingSnapshot(); len(got.Dentries) != 1 || got.Dentries[0] != wantDentry {
		t.Fatalf("in-flight create snapshot = %+v, want dentry %+v", got, wantDentry)
	}
	closeCreateBlock()
	select {
	case err := <-createDone:
		if err != nil {
			t.Fatalf("materialize create: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for create materialization")
	}
	if got := wb.PendingSnapshot(); len(got.Dentries) != 0 {
		t.Fatalf("snapshot after materialization = %+v, want no deferred dentry", got)
	}

	realIno := createRealBindingTestInode(t, spy, "inflight-flush.txt")
	if _, err := wb.WriteAt(ctx, realIno, 0, []byte("flush-me")); err != nil {
		t.Fatalf("write: %v", err)
	}
	flushBlock := make(chan struct{})
	flushBlockClosed := false
	closeFlushBlock := func() {
		if !flushBlockClosed {
			flushBlockClosed = true
			close(flushBlock)
		}
	}
	t.Cleanup(closeFlushBlock)
	spy.mu.Lock()
	spy.blockCh = flushBlock
	spy.mu.Unlock()

	flushDone := make(chan error, 1)
	go func() { flushDone <- wb.flushInode(ctx, realIno) }()
	waitForBindingTestState(t, "in-flight flush", func() bool {
		wb.mu.Lock()
		defer wb.mu.Unlock()
		buf := wb.inodes[realIno]
		return buf != nil && buf.inFlightOpID != ""
	})
	wantFlush := PendingSnapshot{Inodes: []PendingInode{{Ino: realIno, InFlight: true}}}
	if got := wb.PendingSnapshot(); !reflect.DeepEqual(got, wantFlush) {
		t.Fatalf("in-flight flush snapshot = %+v, want %+v", got, wantFlush)
	}
	closeFlushBlock()
	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatalf("flush: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for flush")
	}
	if got := wb.PendingSnapshot(); len(got.Inodes) != 0 {
		t.Fatalf("snapshot after flush = %+v, want no pending inode", got)
	}

	if err := wb.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	stopped = true
}

func TestPendingSnapshotUsesVisibleInoAfterTempMaterialization(t *testing.T) {
	ctx := context.Background()
	spy := newSpyFS()
	wb, err := New(spy, Config{
		Policy:              PolicyWriteBack,
		Exclusive:           true,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(ctx) })

	tempAttr, f, err := wb.Create(ctx, inofs.RootIno, "materialized-dirty.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("pending")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := wb.materializeTempInoNoInline(ctx, tempAttr.Ino, 0); err != nil {
		t.Fatalf("materialize: %v", err)
	}

	lookedUp, err := wb.Lookup(ctx, inofs.RootIno, "materialized-dirty.txt")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if lookedUp.Ino != tempAttr.Ino {
		t.Fatalf("visible ino = %d, want temp ino %d", lookedUp.Ino, tempAttr.Ino)
	}
	want := PendingSnapshot{Inodes: []PendingInode{{Ino: tempAttr.Ino}}}
	if got := wb.PendingSnapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot = %+v, want %+v", got, want)
	}
}
