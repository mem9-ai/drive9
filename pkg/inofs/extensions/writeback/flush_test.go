package writeback

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
)

// toctouHookFS wraps MemFS with per-method hooks and an InodePinner tracker
// so tests can deterministically pause Inner.GetAttr / Lookup / ReadDir /
// ReadDirPage right after snapshotting pre-flush attributes and resume them
// strictly after Fsync/SetAttr/Unlink completes.
type toctouHookFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu               sync.Mutex
	pins             map[uint64]int
	getAttrCalls     map[uint64]int
	lookupCalls      int
	readDirCalls     int
	readDirPgCalls   int
	onGetAttr        func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error)
	onLookup         func(ctx context.Context, parent uint64, name string, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error)
	onReadDir        func(ctx context.Context, ino uint64, callNum int, base func() ([]inofs.DirEntry, error)) ([]inofs.DirEntry, error)
	onReadDirPage    func(ctx context.Context, ino uint64, cursor string, limit int, callNum int, base func() (inofs.DirPage, error)) (inofs.DirPage, error)
	onCopyFileRange  func(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64, base func() (int64, error)) (int64, error)
	onSetAttr        func(ctx context.Context, ino uint64, req inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error)
	onFallocate      func(ctx context.Context, ino uint64, off, length int64, mode uint32, base func() error) error
	onWriteAt        func(ctx context.Context, ino uint64, off int64, data []byte, base func() (int, error)) (int, error)
	onWriteSegments  func(ctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64, base func() (inofs.Attr, error)) (inofs.Attr, error)
	onBeforeReadAt   func(ctx context.Context, ino uint64, off int64, dstLen int)
	onAfterCreate    func(ctx context.Context, parent uint64, name string, flags uint32, attr inofs.Attr)
	onAfterCreateErr func(ctx context.Context, parent uint64, name string, flags uint32, attr inofs.Attr) error
	onBatchCreate    func(ctx context.Context, items []inofs.BatchCreateItem, base func() ([]inofs.BatchCreateResult, error)) ([]inofs.BatchCreateResult, error)
	pinOnReadLookup  atomic.Bool
}

var (
	_ inofs.Filesystem  = (*toctouHookFS)(nil)
	_ inofs.DirStreamFS = (*toctouHookFS)(nil)
	_ inofs.CopyRangeFS = (*toctouHookFS)(nil)
	_ inofs.FallocateFS = (*toctouHookFS)(nil)
	_ inofs.InodePinner = (*toctouHookFS)(nil)
)

func newToctouHookFS() *toctouHookFS {
	mem := inofs.NewMemFS()
	return &toctouHookFS{
		BaseFS:       inofs.BaseFS{Inner: mem},
		mem:          mem,
		pins:         make(map[uint64]int),
		getAttrCalls: make(map[uint64]int),
	}
}

func (h *toctouHookFS) PinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	h.mu.Lock()
	h.pins[ino]++
	h.mu.Unlock()
}

func (h *toctouHookFS) UnpinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	h.mu.Lock()
	h.pins[ino]--
	if h.pins[ino] == 0 {
		delete(h.pins, ino)
	}
	h.mu.Unlock()
}

func (h *toctouHookFS) pinCount(ino uint64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pins[ino]
}

func (h *toctouHookFS) getAttrCount(ino uint64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.getAttrCalls[ino]
}

func (h *toctouHookFS) recordPinIfRequested(ctx context.Context, ino uint64) {
	if !h.pinOnReadLookup.Load() || ino <= inofs.RootIno {
		return
	}
	if receipt := inofs.LookupPinFrom(ctx); receipt != nil {
		h.PinIno(ino)
		receipt.RecordPinned(ino)
	}
}

func (h *toctouHookFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	h.mu.Lock()
	h.getAttrCalls[ino]++
	callNum := h.getAttrCalls[ino]
	fn := h.onGetAttr
	h.mu.Unlock()
	base := func() (inofs.Attr, error) {
		return h.mem.GetAttr(ctx, ino)
	}
	if fn != nil {
		return fn(ctx, ino, callNum, base)
	}
	return base()
}

func (h *toctouHookFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	h.mu.Lock()
	h.lookupCalls++
	callNum := h.lookupCalls
	fn := h.onLookup
	h.mu.Unlock()
	base := func() (inofs.Attr, error) {
		attr, err := h.mem.Lookup(ctx, parent, name)
		if err == nil {
			h.recordPinIfRequested(ctx, attr.Ino)
		}
		return attr, err
	}
	if fn != nil {
		return fn(ctx, parent, name, callNum, base)
	}
	return base()
}

func (h *toctouHookFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	h.mu.Lock()
	h.readDirCalls++
	callNum := h.readDirCalls
	fn := h.onReadDir
	h.mu.Unlock()
	base := func() ([]inofs.DirEntry, error) {
		entries, err := h.mem.ReadDir(ctx, ino)
		if err == nil {
			for i := range entries {
				h.recordPinIfRequested(ctx, entries[i].Ino)
			}
		}
		return entries, err
	}
	if fn != nil {
		return fn(ctx, ino, callNum, base)
	}
	return base()
}

func (h *toctouHookFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	h.mu.Lock()
	h.readDirPgCalls++
	callNum := h.readDirPgCalls
	fn := h.onReadDirPage
	h.mu.Unlock()
	base := func() (inofs.DirPage, error) {
		page, err := h.mem.ReadDirPage(ctx, ino, cursor, limit)
		if err == nil {
			for i := range page.Entries {
				h.recordPinIfRequested(ctx, page.Entries[i].Ino)
			}
		}
		return page, err
	}
	if fn != nil {
		return fn(ctx, ino, cursor, limit, callNum, base)
	}
	return base()
}

func (h *toctouHookFS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	h.mu.Lock()
	fn := h.onCopyFileRange
	h.mu.Unlock()
	base := func() (int64, error) {
		return h.mem.CopyFileRange(ctx, srcIno, srcOff, dstIno, dstOff, length)
	}
	if fn != nil {
		return fn(ctx, srcIno, srcOff, dstIno, dstOff, length, base)
	}
	return base()
}

func (h *toctouHookFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	h.mu.Lock()
	fn := h.onSetAttr
	h.mu.Unlock()
	base := func() (inofs.Attr, error) {
		return h.mem.SetAttr(ctx, ino, req)
	}
	if fn != nil {
		return fn(ctx, ino, req, base)
	}
	return base()
}

func (h *toctouHookFS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	h.mu.Lock()
	fn := h.onFallocate
	h.mu.Unlock()
	base := func() error {
		return h.mem.Fallocate(ctx, ino, off, length, mode)
	}
	if fn != nil {
		return fn(ctx, ino, off, length, mode, base)
	}
	return base()
}

func (h *toctouHookFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	h.mu.Lock()
	fn := h.onBeforeReadAt
	h.mu.Unlock()
	if fn != nil {
		fn(ctx, ino, off, len(dst))
	}
	return h.mem.ReadAt(ctx, ino, off, dst)
}

func (h *toctouHookFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	h.mu.Lock()
	fn := h.onWriteAt
	h.mu.Unlock()
	base := func() (int, error) {
		return h.mem.WriteAt(ctx, ino, off, data)
	}
	if fn != nil {
		return fn(ctx, ino, off, data, base)
	}
	return base()
}

func (h *toctouHookFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, file, err := h.mem.Create(ctx, parent, name, mode, flags)
	if err == nil {
		h.mu.Lock()
		fn := h.onAfterCreate
		errFn := h.onAfterCreateErr
		h.mu.Unlock()
		if fn != nil {
			fn(ctx, parent, name, flags, attr)
		}
		if errFn != nil {
			if cerr := errFn(ctx, parent, name, flags, attr); cerr != nil {
				if file != nil {
					_ = file.Release(ctx)
				}
				return inofs.Attr{}, nil, cerr
			}
		}
		h.recordPinIfRequested(ctx, attr.Ino)
	}
	return attr, file, err
}

func (h *toctouHookFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	h.mu.Lock()
	fn := h.onWriteSegments
	h.mu.Unlock()
	base := func() (inofs.Attr, error) {
		return h.mem.WriteSegments(ctx, ino, segments, expectedSize)
	}
	if fn != nil {
		return fn(ctx, ino, segments, expectedSize, base)
	}
	return base()
}

func (h *toctouHookFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	h.mu.Lock()
	cb := h.onBatchCreate
	h.mu.Unlock()
	base := func() ([]inofs.BatchCreateResult, error) {
		return h.mem.BatchCreate(ctx, items)
	}
	var (
		results []inofs.BatchCreateResult
		err     error
	)
	if cb != nil {
		results, err = cb(ctx, items, base)
	} else {
		results, err = base()
	}
	if err == nil && h.pinOnReadLookup.Load() {
		for i := range results {
			if results[i].Err == nil {
				h.recordPinIfRequested(ctx, results[i].Attr.Ino)
			}
		}
	}
	return results, err
}

func (h *toctouHookFS) ResolveNodeID(ino uint64) (string, bool) {
	return h.mem.ResolveNodeID(ino)
}

func (h *toctouHookFS) InternNodeID(ctx context.Context, nodeID string) (uint64, error) {
	return h.mem.InternNodeID(ctx, nodeID)
}

func newTOCTOUTestWB(t *testing.T, hook *toctouHookFS) *FS {
	t.Helper()
	wb, err := New(hook, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncStrict,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("new writeback FS: %v", err)
	}
	t.Cleanup(func() {
		_ = wb.Stop(context.Background())
	})
	return wb
}

func setupFile27Dirty54(t *testing.T, ctx context.Context, wb *FS, name string) (visIno, realIno uint64, f inofs.File) {
	t.Helper()
	attr, f, err := wb.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	t.Cleanup(func() { _ = f.Release(ctx) })

	payload1 := []byte("012345678901234567890123456") // 27 bytes
	if len(payload1) != 27 {
		t.Fatalf("payload1 len = %d, want 27", len(payload1))
	}
	if _, err := f.WriteAt(ctx, 0, payload1); err != nil {
		t.Fatalf("write1 %s: %v", name, err)
	}
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatalf("fsync1 %s: %v", name, err)
	}
	visIno = attr.Ino
	realIno = resolveBackendIno(wb, visIno)

	payload2 := []byte("abcdefghijklmnopqrstuvwxyz\n") // 27 bytes -> total 54
	if len(payload2) != 27 {
		t.Fatalf("payload2 len = %d, want 27", len(payload2))
	}
	if _, err := f.WriteAt(ctx, 27, payload2); err != nil {
		t.Fatalf("write2 %s: %v", name, err)
	}
	return visIno, realIno, f
}

func TestGetAttrRetriesWhenFlushCompletesDuringInnerGetAttr(t *testing.T) {
	t.Run("grow_27_to_54", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb := newTOCTOUTestWB(t, hook)

		visIno, realIno, f := setupFile27Dirty54(t, ctx, wb, "w1.log")

		staleSnapshotted := make(chan struct{})
		flushCompleted := make(chan struct{})

		hook.mu.Lock()
		hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			if ino != realIno || callNum != 1 {
				return base()
			}
			// Snapshot pre-flush Size=27 BEFORE Fsync runs.
			staleAttr, err := base()
			if err != nil {
				return inofs.Attr{}, err
			}
			if staleAttr.Size != 27 {
				t.Errorf("pre-flush Inner.GetAttr size = %d, want 27", staleAttr.Size)
			}
			close(staleSnapshotted)
			<-flushCompleted
			return staleAttr, nil
		}
		hook.mu.Unlock()

		type getAttrRes struct {
			attr inofs.Attr
			err  error
		}
		resCh := make(chan getAttrRes, 1)
		go func() {
			a, err := wb.GetAttr(inofs.WithBypassCache(ctx), visIno)
			resCh <- getAttrRes{attr: a, err: err}
		}()

		<-staleSnapshotted
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync2: %v", err)
		}
		wb.mu.Lock()
		_, stillInMap := wb.inodes[realIno]
		wb.mu.Unlock()
		if stillInMap {
			t.Fatalf("expected w.inodes[%d] deleted after Fsync", realIno)
		}
		close(flushCompleted)

		res := <-resCh
		if res.err != nil {
			t.Fatalf("GetAttr returned error: %v", res.err)
		}
		if res.attr.Size != 54 {
			t.Fatalf("GetAttr returned stale Size=%d, want 54", res.attr.Size)
		}
		if res.attr.Ino != visIno {
			t.Fatalf("GetAttr Ino = %d, want %d", res.attr.Ino, visIno)
		}
		if got := hook.getAttrCount(realIno); got != 2 {
			t.Fatalf("Inner.GetAttr calls = %d, want 2 (stale + retry)", got)
		}
	})

	t.Run("truncate_54_to_10", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb := newTOCTOUTestWB(t, hook)

		visIno, realIno, f := setupFile27Dirty54(t, ctx, wb, "trunc.log")
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync 54B: %v", err)
		}
		sz10 := int64(10)
		if _, err := wb.SetAttr(ctx, visIno, inofs.SetAttrRequest{Size: &sz10}); err != nil {
			t.Fatalf("setattr truncate 10: %v", err)
		}

		staleSnapshotted := make(chan struct{})
		flushCompleted := make(chan struct{})

		hook.mu.Lock()
		hook.getAttrCalls[realIno] = 0
		hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			if ino != realIno || callNum != 1 {
				return base()
			}
			staleAttr, err := base()
			if err != nil {
				return inofs.Attr{}, err
			}
			if staleAttr.Size != 54 {
				t.Errorf("pre-flush Inner.GetAttr size = %d, want 54", staleAttr.Size)
			}
			close(staleSnapshotted)
			<-flushCompleted
			return staleAttr, nil
		}
		hook.mu.Unlock()

		type getAttrRes struct {
			attr inofs.Attr
			err  error
		}
		resCh := make(chan getAttrRes, 1)
		go func() {
			a, err := wb.GetAttr(inofs.WithBypassCache(ctx), visIno)
			resCh <- getAttrRes{attr: a, err: err}
		}()

		<-staleSnapshotted
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync truncate: %v", err)
		}
		close(flushCompleted)

		res := <-resCh
		if res.err != nil {
			t.Fatalf("GetAttr returned error: %v", res.err)
		}
		if res.attr.Size != 10 {
			t.Fatalf("GetAttr returned stale Size=%d after truncate flush, want 10", res.attr.Size)
		}
	})

	t.Run("unlinked_during_inner_getattr", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb := newTOCTOUTestWB(t, hook)

		attr, f, err := wb.Create(ctx, inofs.RootIno, "gone.log", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("hello")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync: %v", err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
		visIno := attr.Ino
		realIno := resolveBackendIno(wb, visIno)

		staleSnapshotted := make(chan struct{})
		unlinkEnqueued := make(chan struct{})

		hook.mu.Lock()
		hook.getAttrCalls[realIno] = 0
		hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			if ino != realIno || callNum != 1 {
				return base()
			}
			staleAttr, err := base()
			if err != nil {
				return inofs.Attr{}, err
			}
			close(staleSnapshotted)
			<-unlinkEnqueued
			return staleAttr, nil
		}
		hook.mu.Unlock()

		errCh := make(chan error, 1)
		go func() {
			_, gerr := wb.GetAttr(ctx, visIno)
			errCh <- gerr
		}()

		<-staleSnapshotted
		if err := wb.Unlink(ctx, inofs.RootIno, "gone.log"); err != nil {
			t.Fatalf("unlink: %v", err)
		}
		close(unlinkEnqueued)

		if gerr := <-errCh; !errors.Is(gerr, inofs.ErrNotFound) {
			t.Fatalf("GetAttr after concurrent async unlink = %v, want ErrNotFound", gerr)
		}
	})
}

func TestLookupRetriesWhenFlushCompletesDuringInnerLookup(t *testing.T) {
	ctx := context.Background()
	hook := newToctouHookFS()
	hook.pinOnReadLookup.Store(true)
	wb := newTOCTOUTestWB(t, hook)

	visIno, realIno, f := setupFile27Dirty54(t, ctx, wb, "w1.log")

	staleSnapshotted := make(chan struct{})
	flushCompleted := make(chan struct{})

	hook.mu.Lock()
	hook.lookupCalls = 0
	hook.onLookup = func(ctx context.Context, parent uint64, name string, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
		if name != "w1.log" || callNum != 1 {
			return base()
		}
		// Snapshot pre-flush Size=27 (and acquire lookup pin on inner receipt) BEFORE Fsync runs.
		staleAttr, err := base()
		if err != nil {
			return inofs.Attr{}, err
		}
		if staleAttr.Size != 27 {
			t.Errorf("pre-flush Inner.Lookup size = %d, want 27", staleAttr.Size)
		}
		close(staleSnapshotted)
		<-flushCompleted
		return staleAttr, nil
	}
	hook.mu.Unlock()

	outerReceipt := inofs.NewLookupPinReceipt()
	lookupCtx := inofs.WithLookupPin(ctx, outerReceipt)

	type lookupRes struct {
		attr inofs.Attr
		err  error
	}
	resCh := make(chan lookupRes, 1)
	go func() {
		a, err := wb.Lookup(lookupCtx, inofs.RootIno, "w1.log")
		resCh <- lookupRes{attr: a, err: err}
	}()

	<-staleSnapshotted
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatalf("fsync2: %v", err)
	}
	wb.mu.Lock()
	_, stillInMap := wb.inodes[realIno]
	wb.mu.Unlock()
	if stillInMap {
		t.Fatalf("expected w.inodes[%d] deleted after Fsync", realIno)
	}
	close(flushCompleted)

	res := <-resCh
	if res.err != nil {
		t.Fatalf("Lookup returned error: %v", res.err)
	}
	if res.attr.Size != 54 {
		t.Fatalf("Lookup returned stale Size=%d, want 54", res.attr.Size)
	}
	if res.attr.Ino != visIno {
		t.Fatalf("Lookup Ino = %d, want %d", res.attr.Ino, visIno)
	}
	hook.mu.Lock()
	calls := hook.lookupCalls
	hook.mu.Unlock()
	if calls != 2 {
		t.Fatalf("Inner.Lookup calls = %d, want 2 (stale + retry)", calls)
	}

	// Verify zero lookup-pin leaks across the retried 1st Lookup attempt.
	// Note f is still open so wb holds 1 pin for openCounts + externalPins;
	// releasing both outerReceipt and f must bring inner pin count back to 0.
	if !outerReceipt.Take(visIno) {
		t.Fatalf("expected outerReceipt to carry pin for visIno %d", visIno)
	}
	wb.UnpinIno(visIno)
	outerReceipt.ReleaseAll(wb)
	if err := f.Release(ctx); err != nil {
		t.Fatalf("release f: %v", err)
	}
	if pins := hook.pinCount(realIno); pins != 0 {
		t.Fatalf("inner pin leak after Lookup retry: pinCount(%d) = %d, want 0", realIno, pins)
	}
}

func TestReadDirRefreshesAttrWhenFlushCompletesDuringInnerReadDir(t *testing.T) {
	t.Run("ReadDir", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb := newTOCTOUTestWB(t, hook)

		visIno, realIno, f := setupFile27Dirty54(t, ctx, wb, "w1.log")

		// Create a second clean file whose attr must NOT trigger any extra GetAttr RPC.
		uAttr, uf, err := wb.Create(ctx, inofs.RootIno, "untouched.log", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create untouched.log: %v", err)
		}
		t.Cleanup(func() { _ = uf.Release(ctx) })
		if _, err := uf.WriteAt(ctx, 0, []byte("0123456789")); err != nil {
			t.Fatalf("write untouched.log: %v", err)
		}
		if err := uf.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync untouched.log: %v", err)
		}
		untouchedRealIno := resolveBackendIno(wb, uAttr.Ino)

		staleSnapshotted := make(chan struct{})
		flushCompleted := make(chan struct{})

		hook.mu.Lock()
		hook.getAttrCalls[realIno] = 0
		hook.getAttrCalls[untouchedRealIno] = 0
		hook.onReadDir = func(ctx context.Context, ino uint64, callNum int, base func() ([]inofs.DirEntry, error)) ([]inofs.DirEntry, error) {
			if callNum != 1 {
				return base()
			}
			staleEntries, err := base()
			if err != nil {
				return nil, err
			}
			close(staleSnapshotted)
			<-flushCompleted
			return staleEntries, nil
		}
		hook.mu.Unlock()

		type rdRes struct {
			entries []inofs.DirEntry
			err     error
		}
		resCh := make(chan rdRes, 1)
		go func() {
			entries, err := wb.ReadDir(ctx, inofs.RootIno)
			resCh <- rdRes{entries: entries, err: err}
		}()

		<-staleSnapshotted
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync2: %v", err)
		}
		wb.mu.Lock()
		_, stillInMap := wb.inodes[realIno]
		wb.mu.Unlock()
		if stillInMap {
			t.Fatalf("expected w.inodes[%d] deleted after Fsync", realIno)
		}
		close(flushCompleted)

		res := <-resCh
		if res.err != nil {
			t.Fatalf("ReadDir returned error: %v", res.err)
		}
		byName := make(map[string]inofs.DirEntry, len(res.entries))
		for _, e := range res.entries {
			byName[e.Name] = e
		}
		w1Entry, ok := byName["w1.log"]
		if !ok || w1Entry.Attr == nil {
			t.Fatalf("missing w1.log entry or nil attr: %+v", w1Entry)
		}
		if w1Entry.Ino != visIno || w1Entry.Attr.Ino != visIno {
			t.Fatalf("w1.log ino mismatch: entry=%d attr=%d want=%d", w1Entry.Ino, w1Entry.Attr.Ino, visIno)
		}
		if w1Entry.Attr.Size != 54 {
			t.Fatalf("ReadDir returned stale w1.log Size=%d, want 54", w1Entry.Attr.Size)
		}
		uEntry, ok := byName["untouched.log"]
		if !ok || uEntry.Attr == nil || uEntry.Attr.Size != 10 {
			t.Fatalf("untouched.log mismatch: %+v", uEntry)
		}
		if got := hook.getAttrCount(realIno); got != 0 {
			t.Fatalf("Inner.GetAttr calls for flushed w1.log = %d, want 0 (cached commit)", got)
		}
		if got := hook.getAttrCount(untouchedRealIno); got != 0 {
			t.Fatalf("Inner.GetAttr calls for clean untouched.log = %d, want 0", got)
		}
	})

	t.Run("ReadDirPage", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		hook.pinOnReadLookup.Store(true)
		wb := newTOCTOUTestWB(t, hook)

		visIno, realIno, f := setupFile27Dirty54(t, ctx, wb, "w1.log")

		uAttr, uf, err := wb.Create(ctx, inofs.RootIno, "untouched.log", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create untouched.log: %v", err)
		}
		if _, err := uf.WriteAt(ctx, 0, []byte("0123456789")); err != nil {
			t.Fatalf("write untouched.log: %v", err)
		}
		if err := uf.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync untouched.log: %v", err)
		}
		untouchedRealIno := resolveBackendIno(wb, uAttr.Ino)

		staleSnapshotted := make(chan struct{})
		flushCompleted := make(chan struct{})

		hook.mu.Lock()
		hook.getAttrCalls[realIno] = 0
		hook.getAttrCalls[untouchedRealIno] = 0
		hook.onReadDirPage = func(ctx context.Context, ino uint64, cursor string, limit int, callNum int, base func() (inofs.DirPage, error)) (inofs.DirPage, error) {
			if callNum != 1 {
				return base()
			}
			stalePage, err := base()
			if err != nil {
				return inofs.DirPage{}, err
			}
			close(staleSnapshotted)
			<-flushCompleted
			return stalePage, nil
		}
		hook.mu.Unlock()

		outerReceipt := inofs.NewLookupPinReceipt()
		pageCtx := inofs.WithLookupPin(ctx, outerReceipt)

		type pageRes struct {
			page inofs.DirPage
			err  error
		}
		resCh := make(chan pageRes, 1)
		go func() {
			pg, err := wb.ReadDirPage(pageCtx, inofs.RootIno, "", 100)
			resCh <- pageRes{page: pg, err: err}
		}()

		<-staleSnapshotted
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync2: %v", err)
		}
		wb.mu.Lock()
		_, stillInMap := wb.inodes[realIno]
		wb.mu.Unlock()
		if stillInMap {
			t.Fatalf("expected w.inodes[%d] deleted after Fsync", realIno)
		}
		close(flushCompleted)

		res := <-resCh
		if res.err != nil {
			t.Fatalf("ReadDirPage returned error: %v", res.err)
		}
		byName := make(map[string]inofs.DirEntry, len(res.page.Entries))
		for _, e := range res.page.Entries {
			byName[e.Name] = e
		}
		w1Entry, ok := byName["w1.log"]
		if !ok || w1Entry.Attr == nil {
			t.Fatalf("missing w1.log entry or nil attr: %+v", w1Entry)
		}
		if w1Entry.Ino != visIno || w1Entry.Attr.Ino != visIno {
			t.Fatalf("w1.log ino mismatch: entry=%d attr=%d want=%d", w1Entry.Ino, w1Entry.Attr.Ino, visIno)
		}
		if w1Entry.Attr.Size != 54 {
			t.Fatalf("ReadDirPage returned stale w1.log Size=%d, want 54", w1Entry.Attr.Size)
		}
		uEntry, ok := byName["untouched.log"]
		if !ok || uEntry.Attr == nil || uEntry.Attr.Size != 10 {
			t.Fatalf("untouched.log mismatch: %+v", uEntry)
		}
		if got := hook.getAttrCount(realIno); got != 0 {
			t.Fatalf("Inner.GetAttr calls for flushed w1.log = %d, want 0 (cached commit)", got)
		}
		if got := hook.getAttrCount(untouchedRealIno); got != 0 {
			t.Fatalf("Inner.GetAttr calls for clean untouched.log = %d, want 0", got)
		}

		// Release all pins and open handles and verify zero leaked pins on Inner.
		outerReceipt.ReleaseAll(wb)
		_ = f.Release(ctx)
		_ = uf.Release(ctx)
		if pins := hook.pinCount(realIno); pins != 0 {
			t.Fatalf("inner pin leak on w1.log: pinCount(%d) = %d, want 0", realIno, pins)
		}
		if pins := hook.pinCount(untouchedRealIno); pins != 0 {
			t.Fatalf("inner pin leak on untouched.log: pinCount(%d) = %d, want 0", untouchedRealIno, pins)
		}
	})

	t.Run("ReadDirPage_OmitNotFoundAndFallbackNilOnError", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		hook.pinOnReadLookup.Store(true)
		wb := newTOCTOUTestWB(t, hook)

		goneVis, goneReal, goneFile := setupFile27Dirty54(t, ctx, wb, "gone.log")
		errVis, errReal, errFile := setupFile27Dirty54(t, ctx, wb, "err.log")

		staleSnapshotted := make(chan struct{})
		flushCompleted := make(chan struct{})

		hook.mu.Lock()
		hook.onReadDirPage = func(ctx context.Context, ino uint64, cursor string, limit int, callNum int, base func() (inofs.DirPage, error)) (inofs.DirPage, error) {
			if callNum != 1 {
				return base()
			}
			stalePage, err := base()
			if err != nil {
				return inofs.DirPage{}, err
			}
			close(staleSnapshotted)
			<-flushCompleted
			return stalePage, nil
		}
		hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			switch ino {
			case goneReal:
				return inofs.Attr{}, inofs.ErrNotFound
			case errReal:
				return inofs.Attr{}, errors.New("simulated backend error")
			default:
				return base()
			}
		}
		hook.mu.Unlock()

		outerReceipt := inofs.NewLookupPinReceipt()
		pageCtx := inofs.WithLookupPin(inofs.WithBypassCache(ctx), outerReceipt)

		type pageRes struct {
			page inofs.DirPage
			err  error
		}
		resCh := make(chan pageRes, 1)
		go func() {
			pg, err := wb.ReadDirPage(pageCtx, inofs.RootIno, "", 100)
			resCh <- pageRes{page: pg, err: err}
		}()

		<-staleSnapshotted
		if err := goneFile.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync goneFile: %v", err)
		}
		if err := errFile.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync errFile: %v", err)
		}
		close(flushCompleted)

		res := <-resCh
		if res.err != nil {
			t.Fatalf("ReadDirPage returned error: %v", res.err)
		}
		if len(res.page.Entries) != 1 || res.page.Entries[0].Name != "err.log" {
			t.Fatalf("expected only err.log (gone.log omitted), got %+v", res.page.Entries)
		}
		if res.page.Entries[0].Ino != errVis {
			t.Fatalf("err.log Ino = %d, want %d", res.page.Entries[0].Ino, errVis)
		}
		if res.page.Entries[0].Attr != nil {
			t.Fatalf("expected err.log Attr = nil after non-NotFound refresh error, got %+v", res.page.Entries[0].Attr)
		}
		// gone.log was omitted so its pin must already have been dropped from outerReceipt!
		if outerReceipt.Take(goneVis) {
			t.Fatalf("omitted entry gone.log still had a pin in outerReceipt")
		}
		outerReceipt.ReleaseAll(wb)
		_ = goneFile.Release(ctx)
		_ = errFile.Release(ctx)
		if pins := hook.pinCount(goneReal); pins != 0 {
			t.Fatalf("pin leak for omitted gone.log: pinCount = %d, want 0", pins)
		}
		if pins := hook.pinCount(errReal); pins != 0 {
			t.Fatalf("pin leak for err.log: pinCount = %d, want 0", pins)
		}
	})
}

func TestInodeFlushGenBoundedCapacityFallback(t *testing.T) {
	hook := newToctouHookFS()
	wb := newTOCTOUTestWB(t, hook)

	wb.mu.Lock()
	defer wb.mu.Unlock()

	pre0 := wb.flushCommitGen
	if wb.inodeFlushedSinceLocked(42, pre0) {
		t.Fatalf("expected false before any flush")
	}

	wb.recordInodeFlushCommitLocked(100)
	if wb.inodeFlushedSinceLocked(42, pre0) {
		t.Fatalf("unrelated inode 100 flush should not mark inode 42 stale")
	}
	if !wb.inodeFlushedSinceLocked(100, pre0) {
		t.Fatalf("expected inode 100 marked flushed after record")
	}

	// Fill map up to maxTrackedFlushGens, then insert one more distinct inode
	// to trigger bounded clear + flushGenFloor elevation.
	preCap := wb.flushCommitGen
	for i := uint64(1); i <= maxTrackedFlushGens; i++ {
		wb.recordInodeFlushCommitLocked(10_000 + i)
	}
	if len(wb.inodeFlushGen) > maxTrackedFlushGens {
		t.Fatalf("inodeFlushGen exceeded cap: len=%d cap=%d", len(wb.inodeFlushGen), maxTrackedFlushGens)
	}
	if !wb.inodeFlushedSinceLocked(42, preCap) {
		t.Fatalf("expected flushGenFloor fallback to report true for pre-clear snapshot")
	}
	afterClear := wb.flushCommitGen
	if wb.inodeFlushedSinceLocked(42, afterClear) {
		t.Fatalf("expected false for snapshot taken after map clear")
	}
}

func TestCopyFileRangePartialErrorRecordsFlushCommit(t *testing.T) {
	partialErr := errors.New("simulated partial copy error")

	cases := []struct {
		name      string
		cfg       Config
		dirtySrc  bool
		copyBytes int64
	}{
		{
			name:      "PolicyWriteSync",
			cfg:       Config{Policy: PolicyWriteSync},
			dirtySrc:  false,
			copyBytes: 20,
		},
		{
			name: "CleanPassThrough",
			cfg: Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncStrict,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				StreamingChunkBytes: -1,
			},
			dirtySrc:  false,
			copyBytes: 20,
		},
		{
			name: "StreamingFlushPath",
			cfg: Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncStrict,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				StreamingChunkBytes: 64,
			},
			dirtySrc:  true,
			copyBytes: 64,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			wb, err := New(hook, tc.cfg)
			if err != nil {
				t.Fatalf("new writeback FS: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })

			srcAttr, sf, err := wb.Create(ctx, inofs.RootIno, "src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create src: %v", err)
			}
			t.Cleanup(func() { _ = sf.Release(ctx) })
			srcPayload := make([]byte, tc.copyBytes)
			for i := range srcPayload {
				srcPayload[i] = byte('A' + (i % 26))
			}
			if _, err := sf.WriteAt(ctx, 0, srcPayload); err != nil {
				t.Fatalf("write src: %v", err)
			}
			if !tc.dirtySrc {
				if err := sf.Fsync(ctx, false); err != nil {
					t.Fatalf("fsync src: %v", err)
				}
			}

			dstAttr, df, err := wb.Create(ctx, inofs.RootIno, "dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create dst: %v", err)
			}
			t.Cleanup(func() { _ = df.Release(ctx) })
			if _, err := df.WriteAt(ctx, 0, []byte("012345678901234567890123456")); err != nil { // 27B
				t.Fatalf("write dst: %v", err)
			}
			if err := df.Fsync(ctx, false); err != nil {
				t.Fatalf("fsync dst: %v", err)
			}

			dstVis := dstAttr.Ino
			dstReal := resolveBackendIno(wb, dstVis)

			const partialBytes int64 = 10
			staleSnapshotted := make(chan struct{})
			copyCompleted := make(chan struct{})

			hook.mu.Lock()
			hook.getAttrCalls[dstReal] = 0
			hook.onCopyFileRange = func(
				ctx context.Context,
				srcIno uint64,
				srcOff int64,
				dstIno uint64,
				dstOff int64,
				length int64,
				_ func() (int64, error),
			) (int64, error) {
				// Commit a partial prefix to dst on the backend and return (partialBytes, partialErr).
				n, cerr := hook.mem.CopyFileRange(ctx, srcIno, srcOff, dstIno, dstOff, partialBytes)
				if cerr != nil {
					return n, cerr
				}
				return n, partialErr
			}
			hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				if ino != dstReal || callNum != 1 {
					return base()
				}
				staleAttr, gerr := base()
				if gerr != nil {
					return inofs.Attr{}, gerr
				}
				if staleAttr.Size != 27 {
					t.Errorf("pre-copy Inner.GetAttr size = %d, want 27", staleAttr.Size)
				}
				close(staleSnapshotted)
				<-copyCompleted
				return staleAttr, nil
			}
			hook.mu.Unlock()

			type getAttrRes struct {
				attr inofs.Attr
				err  error
			}
			resCh := make(chan getAttrRes, 1)
			go func() {
				a, gerr := wb.GetAttr(inofs.WithBypassCache(ctx), dstVis)
				resCh <- getAttrRes{attr: a, err: gerr}
			}()

			<-staleSnapshotted
			copied, cerr := wb.CopyFileRange(ctx, srcAttr.Ino, 0, dstVis, 27, tc.copyBytes)
			if copied != partialBytes || !errors.Is(cerr, partialErr) {
				close(copyCompleted)
				t.Fatalf("CopyFileRange = (%d, %v), want (%d, %v)", copied, cerr, partialBytes, partialErr)
			}
			close(copyCompleted)

			res := <-resCh
			if res.err != nil {
				t.Fatalf("GetAttr returned error: %v", res.err)
			}
			wantSize := int64(27) + partialBytes
			if res.attr.Size != wantSize {
				t.Fatalf("GetAttr returned stale Size=%d after partial CopyFileRange error, want %d", res.attr.Size, wantSize)
			}
			if got := hook.getAttrCount(dstReal); got != 2 {
				t.Fatalf("Inner.GetAttr calls = %d, want 2 (stale + retry)", got)
			}
		})
	}
}

func TestGetAttrRetryExhaustionReturnsErrAgain(t *testing.T) {
	ctx := context.Background()
	hook := newToctouHookFS()
	wb := newTOCTOUTestWB(t, hook)

	visIno, realIno, _ := setupFile27Dirty54(t, ctx, wb, "exhaust_getattr.log")

	hook.mu.Lock()
	hook.getAttrCalls[realIno] = 0
	hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
		if ino != realIno {
			return base()
		}
		staleAttr, err := base()
		if err != nil {
			return inofs.Attr{}, err
		}
		// Simulate a flush commit completing during every Inner.GetAttr attempt.
		wb.mu.Lock()
		wb.recordInodeFlushCommitLocked(realIno)
		wb.mu.Unlock()
		return staleAttr, nil
	}
	hook.mu.Unlock()

	attr, err := wb.GetAttr(inofs.WithBypassCache(ctx), visIno)
	if !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("GetAttr exhaustion err = %v (attr=%+v), want ErrAgain", err, attr)
	}
	if attr.Size != 0 {
		t.Fatalf("GetAttr exhaustion returned non-zero attr size %d, want 0", attr.Size)
	}
	if got := hook.getAttrCount(realIno); got != maxFlushAttrRetries {
		t.Fatalf("Inner.GetAttr calls = %d, want %d", got, maxFlushAttrRetries)
	}
}

func TestLookupRetryExhaustionReturnsErrAgainAndReleasesPins(t *testing.T) {
	ctx := context.Background()
	hook := newToctouHookFS()
	hook.pinOnReadLookup.Store(true)
	wb := newTOCTOUTestWB(t, hook)

	attr0, f, err := wb.Create(ctx, inofs.RootIno, "exhaust_lookup.log", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("012345678901234567890123456")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatalf("fsync: %v", err)
	}
	visIno := attr0.Ino
	realIno := resolveBackendIno(wb, visIno)
	if err := f.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if pins := hook.pinCount(realIno); pins != 0 {
		t.Fatalf("baseline pinCount(%d) = %d, want 0", realIno, pins)
	}

	hook.mu.Lock()
	hook.lookupCalls = 0
	hook.onLookup = func(ctx context.Context, parent uint64, name string, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
		if name != "exhaust_lookup.log" {
			return base()
		}
		staleAttr, lerr := base()
		if lerr != nil {
			return inofs.Attr{}, lerr
		}
		// Simulate a flush commit completing during every Inner.Lookup attempt.
		wb.mu.Lock()
		wb.recordInodeFlushCommitLocked(realIno)
		wb.mu.Unlock()
		return staleAttr, nil
	}
	hook.mu.Unlock()

	outerReceipt := inofs.NewLookupPinReceipt()
	lookupCtx := inofs.WithLookupPin(ctx, outerReceipt)

	attr, err := wb.Lookup(lookupCtx, inofs.RootIno, "exhaust_lookup.log")
	if !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("Lookup exhaustion err = %v (attr=%+v), want ErrAgain", err, attr)
	}
	if attr.Size != 0 {
		t.Fatalf("Lookup exhaustion returned non-zero attr size %d, want 0", attr.Size)
	}
	hook.mu.Lock()
	calls := hook.lookupCalls
	hook.mu.Unlock()
	if calls != maxFlushAttrRetries {
		t.Fatalf("Inner.Lookup calls = %d, want %d", calls, maxFlushAttrRetries)
	}
	if outerReceipt.Take(visIno) {
		t.Fatalf("Lookup exhaustion must not adopt a pin into outerReceipt")
	}
	outerReceipt.ReleaseAll(wb)
	if pins := hook.pinCount(realIno); pins != 0 {
		t.Fatalf("inner lookup pin leak after Lookup exhaustion: pinCount(%d) = %d, want 0", realIno, pins)
	}
}

func TestPolicyWriteSyncWriteAtAdvancesFlushGenForMetadataReads(t *testing.T) {
	seed27 := []byte("012345678901234567890123456")
	append27 := []byte("abcdefghijklmnopqrstuvwxyz!")

	newStack := func(t *testing.T, withCache bool) (*toctouHookFS, *FS) {
		t.Helper()
		hook := newToctouHookFS()
		var inner inofs.Filesystem = hook
		if withCache {
			c := cache.New(hook, cache.Config{
				Exclusive:       true,
				AttrTTL:         time.Hour,
				EntryTTL:        time.Hour,
				DirTTL:          time.Hour,
				BlockSize:       4096,
				ReadaheadBlocks: -1,
			})
			t.Cleanup(func() { _ = c.Stop(context.Background()) })
			inner = c
		}
		wb, err := New(inner, Config{Policy: PolicyWriteSync})
		if err != nil {
			t.Fatalf("new PolicyWriteSync writeback FS: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		return hook, wb
	}

	for _, withCache := range []bool{false, true} {
		layer := "direct"
		if withCache {
			layer = "with_cache"
		}

		t.Run(layer+"_getattr_retries_after_sync_writeat", func(t *testing.T) {
			ctx := context.Background()
			hook, wb := newStack(t, withCache)

			// Seed 27B directly on backend so the initial GetAttr reaches backend
			// even when cache.FS sits between writeback and hook.
			attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, "sync_getattr.log", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := f0.WriteAt(ctx, 0, seed27); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			_ = f0.Release(ctx)

			staleCaptured := make(chan struct{})
			writeDone := make(chan struct{})
			var doneOnce sync.Once
			unblock := func() { doneOnce.Do(func() { close(writeDone) }) }
			t.Cleanup(unblock)

			hook.mu.Lock()
			hook.getAttrCalls[attr0.Ino] = 0
			hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				if ino != attr0.Ino || callNum != 1 {
					return base()
				}
				staleAttr, gerr := base()
				if gerr != nil {
					return inofs.Attr{}, gerr
				}
				if staleAttr.Size != 27 {
					t.Errorf("pre-write Inner.GetAttr size = %d, want 27", staleAttr.Size)
				}
				close(staleCaptured)
				<-writeDone
				return staleAttr, nil
			}
			hook.mu.Unlock()

			type resT struct {
				attr inofs.Attr
				err  error
			}
			resCh := make(chan resT, 1)
			go func() {
				a, gerr := wb.GetAttr(ctx, attr0.Ino)
				resCh <- resT{attr: a, err: gerr}
			}()

			<-staleCaptured
			if n, err := wb.WriteAt(ctx, attr0.Ino, 27, append27); err != nil || n != len(append27) {
				unblock()
				t.Fatalf("PolicyWriteSync WriteAt = (%d, %v)", n, err)
			}
			unblock()

			res := <-resCh
			if res.err != nil {
				t.Fatalf("GetAttr failed: %v", res.err)
			}
			if res.attr.Size != 54 {
				t.Fatalf("GetAttr returned stale Size=%d after PolicyWriteSync WriteAt, want 54", res.attr.Size)
			}
			// Subsequent GetAttr must also see 54 (cache must not have installed stale 27).
			after, err := wb.GetAttr(ctx, attr0.Ino)
			if err != nil || after.Size != 54 {
				t.Fatalf("post-write GetAttr = (%+v, %v), want Size=54", after, err)
			}
		})

		t.Run(layer+"_lookup_readdir_readdirpage_refresh_after_sync_writeat", func(t *testing.T) {
			for _, op := range []string{"lookup", "readdir", "readdirpage"} {
				t.Run(op, func(t *testing.T) {
					ctx := context.Background()
					hook, wb := newStack(t, withCache)

					name := "sync_" + op + ".log"
					attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("seed create: %v", err)
					}
					if _, err := f0.WriteAt(ctx, 0, seed27); err != nil {
						t.Fatalf("seed write: %v", err)
					}
					_ = f0.Release(ctx)

					fh, err := wb.Open(ctx, attr0.Ino, uint32(os.O_RDWR))
					if err != nil {
						t.Fatalf("Open: %v", err)
					}
					t.Cleanup(func() { _ = fh.Release(ctx) })

					staleCaptured := make(chan struct{})
					writeDone := make(chan struct{})
					var capOnce, doneOnce sync.Once
					unblock := func() { doneOnce.Do(func() { close(writeDone) }) }
					t.Cleanup(unblock)

					hook.mu.Lock()
					switch op {
					case "lookup":
						hook.onLookup = func(ctx context.Context, parent uint64, n string, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
							if n != name || callNum != 1 {
								return base()
							}
							staleAttr, lerr := base()
							if lerr != nil {
								return inofs.Attr{}, lerr
							}
							capOnce.Do(func() { close(staleCaptured) })
							<-writeDone
							return staleAttr, nil
						}
					case "readdir":
						hook.onReadDir = func(ctx context.Context, ino uint64, callNum int, base func() ([]inofs.DirEntry, error)) ([]inofs.DirEntry, error) {
							if ino != inofs.RootIno || callNum != 1 {
								return base()
							}
							entries, derr := base()
							if derr != nil {
								return nil, derr
							}
							capOnce.Do(func() { close(staleCaptured) })
							<-writeDone
							return entries, nil
						}
					case "readdirpage":
						hook.onReadDirPage = func(ctx context.Context, ino uint64, cursor string, limit int, callNum int, base func() (inofs.DirPage, error)) (inofs.DirPage, error) {
							if ino != inofs.RootIno || callNum != 1 {
								return base()
							}
							page, derr := base()
							if derr != nil {
								return inofs.DirPage{}, derr
							}
							capOnce.Do(func() { close(staleCaptured) })
							<-writeDone
							return page, nil
						}
					}
					hook.mu.Unlock()

					sizeCh := make(chan int64, 1)
					errCh := make(chan error, 1)
					go func() {
						switch op {
						case "lookup":
							a, lerr := wb.Lookup(ctx, inofs.RootIno, name)
							if lerr != nil {
								errCh <- lerr
								return
							}
							sizeCh <- a.Size
						case "readdir":
							entries, derr := wb.ReadDir(ctx, inofs.RootIno)
							if derr != nil {
								errCh <- derr
								return
							}
							for _, e := range entries {
								if e.Name == name {
									if e.Attr == nil {
										errCh <- errors.New("nil Attr after ReadDir refresh")
										return
									}
									sizeCh <- e.Attr.Size
									return
								}
							}
							errCh <- errors.New("entry missing from ReadDir")
						case "readdirpage":
							page, derr := wb.ReadDirPage(ctx, inofs.RootIno, "", 16)
							if derr != nil {
								errCh <- derr
								return
							}
							for _, e := range page.Entries {
								if e.Name == name {
									if e.Attr == nil {
										errCh <- errors.New("nil Attr after ReadDirPage refresh")
										return
									}
									sizeCh <- e.Attr.Size
									return
								}
							}
							errCh <- errors.New("entry missing from ReadDirPage")
						}
					}()

					<-staleCaptured
					if n, err := fh.WriteAt(ctx, 27, append27); err != nil || n != len(append27) {
						unblock()
						t.Fatalf("wbFile.WriteAt = (%d, %v)", n, err)
					}
					unblock()

					select {
					case rerr := <-errCh:
						t.Fatalf("%s failed: %v", op, rerr)
					case gotSize := <-sizeCh:
						if gotSize != 54 {
							t.Fatalf("%s returned stale Size=%d after PolicyWriteSync WriteAt, want 54", op, gotSize)
						}
					}
				})
			}
		})
	}

	t.Run("partial_writeat_error_records_flush_commit", func(t *testing.T) {
		ctx := context.Background()
		hook, wb := newStack(t, false)

		attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, "sync_partial.log", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := f0.WriteAt(ctx, 0, seed27); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = f0.Release(ctx)

		partialErr := errors.New("simulated partial write error")
		const partialBytes = 10
		staleCaptured := make(chan struct{})
		writeDone := make(chan struct{})
		var doneOnce sync.Once
		unblock := func() { doneOnce.Do(func() { close(writeDone) }) }
		t.Cleanup(unblock)

		hook.mu.Lock()
		hook.getAttrCalls[attr0.Ino] = 0
		hook.onWriteAt = func(ctx context.Context, ino uint64, off int64, data []byte, _ func() (int, error)) (int, error) {
			n, werr := hook.mem.WriteAt(ctx, ino, off, data[:partialBytes])
			if werr != nil {
				return n, werr
			}
			return n, partialErr
		}
		hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			if ino != attr0.Ino || callNum != 1 {
				return base()
			}
			staleAttr, gerr := base()
			if gerr != nil {
				return inofs.Attr{}, gerr
			}
			close(staleCaptured)
			<-writeDone
			return staleAttr, nil
		}
		hook.mu.Unlock()

		type resT struct {
			attr inofs.Attr
			err  error
		}
		resCh := make(chan resT, 1)
		go func() {
			a, gerr := wb.GetAttr(ctx, attr0.Ino)
			resCh <- resT{attr: a, err: gerr}
		}()

		<-staleCaptured
		n, werr := wb.WriteAt(ctx, attr0.Ino, 27, append27)
		if n != partialBytes || !errors.Is(werr, partialErr) {
			unblock()
			t.Fatalf("partial WriteAt = (%d, %v), want (%d, %v)", n, werr, partialBytes, partialErr)
		}
		unblock()

		res := <-resCh
		if res.err != nil {
			t.Fatalf("GetAttr failed: %v", res.err)
		}
		if res.attr.Size != 27+partialBytes {
			t.Fatalf("GetAttr returned stale Size=%d after partial WriteAt error, want %d", res.attr.Size, 27+partialBytes)
		}
	})

	t.Run("create_otrunc_records_flush_commit", func(t *testing.T) {
		ctx := context.Background()
		hook, wb := newStack(t, true)

		const name = "sync_create_trunc.log"
		attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := f0.WriteAt(ctx, 0, append(append([]byte{}, seed27...), append27...)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = f0.Release(ctx)

		staleCaptured := make(chan struct{})
		truncDone := make(chan struct{})
		var doneOnce sync.Once
		unblock := func() { doneOnce.Do(func() { close(truncDone) }) }
		t.Cleanup(unblock)

		hook.mu.Lock()
		hook.getAttrCalls[attr0.Ino] = 0
		hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			if ino != attr0.Ino || callNum != 1 {
				return base()
			}
			staleAttr, gerr := base()
			if gerr != nil {
				return inofs.Attr{}, gerr
			}
			close(staleCaptured)
			<-truncDone
			return staleAttr, nil
		}
		hook.mu.Unlock()

		type resT struct {
			attr inofs.Attr
			err  error
		}
		resCh := make(chan resT, 1)
		go func() {
			a, gerr := wb.GetAttr(ctx, attr0.Ino)
			resCh <- resT{attr: a, err: gerr}
		}()

		<-staleCaptured
		_, fh, err := wb.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
		if err != nil {
			unblock()
			t.Fatalf("Create O_TRUNC: %v", err)
		}
		_ = fh.Release(ctx)
		unblock()

		res := <-resCh
		if res.err != nil {
			t.Fatalf("GetAttr failed: %v", res.err)
		}
		if res.attr.Size != 0 {
			t.Fatalf("GetAttr returned stale Size=%d after PolicyWriteSync Create(O_TRUNC), want 0", res.attr.Size)
		}
	})

	t.Run("create_otrunc_lost_reply_error_retries_overlapping_getattr", func(t *testing.T) {
		ctx := context.Background()
		hook, wb := newStack(t, true)

		const name = "sync_create_trunc_lost_reply.log"
		attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("seed create: %v", err)
		}
		if _, err := f0.WriteAt(ctx, 0, append(append([]byte{}, seed27...), append27...)); err != nil {
			t.Fatalf("seed write: %v", err)
		}
		_ = f0.Release(ctx)

		lostReplyErr := errors.New("simulated lost reply after server truncate")
		staleCaptured := make(chan struct{})
		truncDone := make(chan struct{})
		var doneOnce sync.Once
		unblock := func() { doneOnce.Do(func() { close(truncDone) }) }
		t.Cleanup(unblock)

		hook.mu.Lock()
		hook.getAttrCalls[attr0.Ino] = 0
		hook.onAfterCreateErr = func(_ context.Context, _ uint64, n string, flags uint32, _ inofs.Attr) error {
			if n == name && int(flags)&os.O_TRUNC != 0 {
				return lostReplyErr
			}
			return nil
		}
		hook.onGetAttr = func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			if ino != attr0.Ino || callNum != 1 {
				return base()
			}
			staleAttr, gerr := base()
			if gerr != nil {
				return inofs.Attr{}, gerr
			}
			close(staleCaptured)
			<-truncDone
			return staleAttr, nil
		}
		hook.mu.Unlock()

		type resT struct {
			attr inofs.Attr
			err  error
		}
		resCh := make(chan resT, 1)
		go func() {
			a, gerr := wb.GetAttr(ctx, attr0.Ino)
			resCh <- resT{attr: a, err: gerr}
		}()

		<-staleCaptured
		if _, _, err := wb.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC)); !errors.Is(err, lostReplyErr) {
			unblock()
			t.Fatalf("Create(O_TRUNC) err = %v, want %v", err, lostReplyErr)
		}
		unblock()

		res := <-resCh
		if res.err != nil {
			t.Fatalf("GetAttr failed: %v", res.err)
		}
		if res.attr.Size != 0 {
			t.Fatalf("GetAttr returned stale Size=%d after lost-reply Create(O_TRUNC), want 0", res.attr.Size)
		}
	})

	t.Run("lost_reply_direct_mutations_retry_overlapping_getattr", func(t *testing.T) {
		lostReplyErr := errors.New("simulated 502 lost reply after remote commit")
		full54 := append(append([]byte{}, seed27...), append27...)

		newCachedWB := func(t *testing.T, policy Policy) (*toctouHookFS, *FS) {
			t.Helper()
			hook := newToctouHookFS()
			c := cache.New(hook, cache.Config{
				Exclusive:       true,
				AttrTTL:         time.Hour,
				EntryTTL:        time.Hour,
				DirTTL:          time.Hour,
				BlockSize:       4096,
				ReadaheadBlocks: -1,
			})
			t.Cleanup(func() { _ = c.Stop(context.Background()) })
			wbCfg := Config{Policy: policy}
			if policy == PolicyWriteBack {
				wbCfg.SyncMode = SyncStrict
				wbCfg.Exclusive = true
				wbCfg.FlushInterval = time.Hour
				wbCfg.StreamingChunkBytes = -1
			}
			wb, err := New(c, wbCfg)
			if err != nil {
				t.Fatalf("new writeback FS (%v): %v", policy, err)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			return hook, wb
		}

		for _, tc := range []struct {
			name     string
			policy   Policy
			initData []byte
			wantSize int64
			wantMode uint32
			mutate   func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error
		}{
			{
				name:     "writesync_setattr_truncate_502",
				policy:   PolicyWriteSync,
				initData: full54,
				wantSize: 0,
				mutate: func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error {
					hook.mu.Lock()
					hook.onSetAttr = func(_ context.Context, ino uint64, req inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
						if ino == targetIno && req.Size != nil {
							if _, err := base(); err != nil {
								return inofs.Attr{}, err
							}
							return inofs.Attr{}, lostReplyErr
						}
						return base()
					}
					hook.mu.Unlock()
					zero := int64(0)
					_, err := wb.SetAttr(ctx, targetIno, inofs.SetAttrRequest{Size: &zero})
					return err
				},
			},
			{
				name:     "closesync_setattr_truncate_502",
				policy:   PolicyCloseSync,
				initData: full54,
				wantSize: 0,
				mutate: func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error {
					hook.mu.Lock()
					hook.onSetAttr = func(_ context.Context, ino uint64, req inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
						if ino == targetIno && req.Size != nil {
							if _, err := base(); err != nil {
								return inofs.Attr{}, err
							}
							return inofs.Attr{}, lostReplyErr
						}
						return base()
					}
					hook.mu.Unlock()
					zero := int64(0)
					_, err := wb.SetAttr(ctx, targetIno, inofs.SetAttrRequest{Size: &zero})
					return err
				},
			},
			{
				name:     "writeback_clean_setattr_mode_502",
				policy:   PolicyWriteBack,
				initData: full54,
				wantSize: int64(len(full54)),
				wantMode: 0o600,
				mutate: func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error {
					curAttr, err := hook.mem.GetAttr(ctx, targetIno)
					if err != nil {
						t.Fatalf("seed GetAttr: %v", err)
					}
					hook.mu.Lock()
					hook.onSetAttr = func(_ context.Context, ino uint64, req inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
						if ino == targetIno && req.Mode != nil {
							if _, err := base(); err != nil {
								return inofs.Attr{}, err
							}
							return inofs.Attr{}, lostReplyErr
						}
						return base()
					}
					hook.mu.Unlock()
					mode := uint32(0o600)
					_, err = wb.SetAttr(ctx, targetIno, inofs.SetAttrRequest{Mode: &mode, ExpectedRevision: curAttr.Revision})
					return err
				},
			},
			{
				name:     "writeback_clean_copyfilerange_502",
				policy:   PolicyWriteBack,
				initData: nil,
				wantSize: int64(len(full54)),
				mutate: func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error {
					srcAttr, sf, err := hook.mem.Create(ctx, inofs.RootIno, "cfr_src_wb.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("seed src: %v", err)
					}
					if _, err := sf.WriteAt(ctx, 0, full54); err != nil {
						t.Fatalf("write src: %v", err)
					}
					_ = sf.Release(ctx)

					hook.mu.Lock()
					hook.onCopyFileRange = func(_ context.Context, _ uint64, _ int64, dstIno uint64, _ int64, _ int64, base func() (int64, error)) (int64, error) {
						if dstIno == targetIno {
							if _, err := base(); err != nil {
								return 0, err
							}
							return 0, lostReplyErr
						}
						return base()
					}
					hook.mu.Unlock()
					_, err = wb.CopyFileRange(ctx, srcAttr.Ino, 0, targetIno, 0, int64(len(full54)))
					return err
				},
			},
			{
				name:     "writesync_copyfilerange_502",
				policy:   PolicyWriteSync,
				initData: nil,
				wantSize: int64(len(full54)),
				mutate: func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error {
					srcAttr, sf, err := hook.mem.Create(ctx, inofs.RootIno, "cfr_src_sync.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("seed src: %v", err)
					}
					if _, err := sf.WriteAt(ctx, 0, full54); err != nil {
						t.Fatalf("write src: %v", err)
					}
					_ = sf.Release(ctx)

					hook.mu.Lock()
					hook.onCopyFileRange = func(_ context.Context, _ uint64, _ int64, dstIno uint64, _ int64, _ int64, base func() (int64, error)) (int64, error) {
						if dstIno == targetIno {
							if _, err := base(); err != nil {
								return 0, err
							}
							return 0, lostReplyErr
						}
						return base()
					}
					hook.mu.Unlock()
					_, err = wb.CopyFileRange(ctx, srcAttr.Ino, 0, targetIno, 0, int64(len(full54)))
					return err
				},
			},
			{
				name:     "writesync_writeat_502",
				policy:   PolicyWriteSync,
				initData: seed27,
				wantSize: int64(len(full54)),
				mutate: func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error {
					hook.mu.Lock()
					hook.onWriteAt = func(_ context.Context, ino uint64, _ int64, _ []byte, base func() (int, error)) (int, error) {
						if ino == targetIno {
							if _, err := base(); err != nil {
								return 0, err
							}
							return 0, lostReplyErr
						}
						return base()
					}
					hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
						if ino == targetIno {
							if _, err := base(); err != nil {
								return inofs.Attr{}, err
							}
							return inofs.Attr{}, lostReplyErr
						}
						return base()
					}
					hook.mu.Unlock()
					_, err := wb.WriteAt(ctx, targetIno, int64(len(seed27)), append27)
					return err
				},
			},
			{
				name:     "writesync_fallocate_502",
				policy:   PolicyWriteSync,
				initData: seed27,
				wantSize: 100,
				mutate: func(t *testing.T, ctx context.Context, hook *toctouHookFS, wb *FS, targetIno uint64) error {
					hook.mu.Lock()
					hook.onFallocate = func(_ context.Context, ino uint64, _, _ int64, _ uint32, base func() error) error {
						if ino == targetIno {
							if err := base(); err != nil {
								return err
							}
							return lostReplyErr
						}
						return base()
					}
					hook.mu.Unlock()
					return wb.Fallocate(ctx, targetIno, 0, 100, 0)
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				hook, wb := newCachedWB(t, tc.policy)

				attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, tc.name+".bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("seed create: %v", err)
				}
				if len(tc.initData) > 0 {
					if _, err := f0.WriteAt(ctx, 0, tc.initData); err != nil {
						t.Fatalf("seed write: %v", err)
					}
				}
				_ = f0.Release(ctx)

				staleCaptured := make(chan struct{})
				mutDone := make(chan struct{})
				var doneOnce sync.Once
				unblock := func() { doneOnce.Do(func() { close(mutDone) }) }
				t.Cleanup(unblock)

				hook.mu.Lock()
				hook.getAttrCalls[attr0.Ino] = 0
				hook.onGetAttr = func(_ context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					if ino != attr0.Ino || callNum != 1 {
						return base()
					}
					staleAttr, gerr := base()
					if gerr != nil {
						return inofs.Attr{}, gerr
					}
					close(staleCaptured)
					<-mutDone
					return staleAttr, nil
				}
				hook.mu.Unlock()

				type resT struct {
					attr inofs.Attr
					err  error
				}
				resCh := make(chan resT, 1)
				go func() {
					a, gerr := wb.GetAttr(ctx, attr0.Ino)
					resCh <- resT{attr: a, err: gerr}
				}()

				<-staleCaptured
				mutErr := tc.mutate(t, ctx, hook, wb, attr0.Ino)
				if !errors.Is(mutErr, lostReplyErr) {
					unblock()
					t.Fatalf("%s mutate err = %v, want %v", tc.name, mutErr, lostReplyErr)
				}
				unblock()

				res := <-resCh
				if res.err != nil {
					t.Fatalf("GetAttr failed: %v", res.err)
				}
				if res.attr.Size != tc.wantSize {
					t.Fatalf("GetAttr returned stale Size=%d after lost-reply %s, want %d", res.attr.Size, tc.name, tc.wantSize)
				}
				if tc.wantMode != 0 && res.attr.Mode&0o777 != tc.wantMode {
					t.Fatalf("GetAttr returned stale Mode=%#o after lost-reply %s, want %#o", res.attr.Mode&0o777, tc.name, tc.wantMode)
				}
				after, err := wb.GetAttr(ctx, attr0.Ino)
				if err != nil || after.Size != tc.wantSize {
					t.Fatalf("post-mutation GetAttr = (%+v, %v), want Size=%d", after, err, tc.wantSize)
				}
				if tc.wantMode != 0 && after.Mode&0o777 != tc.wantMode {
					t.Fatalf("post-mutation GetAttr Mode=%#o, want %#o", after.Mode&0o777, tc.wantMode)
				}
			})
		}
	})
}

func TestWritebackCleanReadDelegatingToCacheNeverMixesVersions(t *testing.T) {
	const blockSize = 4096

	for _, concurrency := range []int{4, 1} {
		mode := "parallel"
		if concurrency == 1 {
			mode = "sequential"
		}
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			c := cache.New(hook, cache.Config{
				Exclusive:               true,
				AttrTTL:                 time.Hour,
				EntryTTL:                time.Hour,
				DirTTL:                  time.Hour,
				BlockSize:               blockSize,
				ParallelReadConcurrency: concurrency,
				ReadaheadBlocks:         -1,
			})
			t.Cleanup(func() { _ = c.Stop(context.Background()) })

			wb, err := New(c, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncStrict,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("new writeback FS: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })

			// Seed 2-block file of 'A' directly on backend so writeback has no dirty
			// buffer and cache starts cold; warm ONLY block 0 in cache L1.
			attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, "wb_clean_read.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
			if _, err := f0.WriteAt(ctx, 0, seedA); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			_ = f0.Release(ctx)

			if _, err := wb.GetAttr(ctx, attr0.Ino); err != nil {
				t.Fatalf("warm GetAttr: %v", err)
			}
			blk0 := make([]byte, blockSize)
			if n, err := wb.ReadAt(ctx, attr0.Ino, 0, blk0); err != nil || n != blockSize {
				t.Fatalf("warm block 0 ReadAt = (%d, %v)", n, err)
			}

			tailMissEntered := make(chan struct{})
			releaseTailMiss := make(chan struct{})
			var missOnce, releaseOnce sync.Once
			unblockMiss := func() { releaseOnce.Do(func() { close(releaseTailMiss) }) }
			t.Cleanup(unblockMiss)

			hook.mu.Lock()
			hook.onBeforeReadAt = func(_ context.Context, ino uint64, off int64, _ int) {
				if ino == attr0.Ino && off == blockSize {
					missOnce.Do(func() {
						close(tailMissEntered)
						<-releaseTailMiss
					})
				}
			}
			hook.mu.Unlock()

			type readRes struct {
				data []byte
				err  error
			}
			readCh := make(chan readRes, 1)
			go func() {
				buf := make([]byte, 2*blockSize)
				n, rerr := wb.ReadAt(ctx, attr0.Ino, 0, buf)
				readCh <- readRes{data: buf[:n], err: rerr}
			}()
			<-tailMissEntered

			// Writeback write + flush starts AFTER clean wb.ReadAt delegated to cache
			// and retained block 0 ('A') from L1 while block 1 missed.
			payloadB := bytes.Repeat([]byte{'B'}, 2*blockSize)
			if _, err := wb.WriteAt(ctx, attr0.Ino, 0, payloadB); err != nil {
				unblockMiss()
				t.Fatalf("wb.WriteAt 'B': %v", err)
			}
			if err := wb.Fsync(ctx, attr0.Ino, false); err != nil {
				unblockMiss()
				t.Fatalf("wb.Fsync: %v", err)
			}
			unblockMiss()

			res := <-readCh
			if res.err != nil {
				t.Fatalf("wb.ReadAt failed: %v", res.err)
			}
			if !bytes.Equal(res.data, payloadB) {
				t.Fatalf("wb.ReadAt returned mixed/stale bytes: len=%d blk0=%q blk1=%q, want 8KiB of 'B'",
					len(res.data), res.data[:1], res.data[blockSize:blockSize+1])
			}
		})

		t.Run(mode+"_passthrough_create_otrunc_inflight", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			c := cache.New(hook, cache.Config{
				Exclusive:               true,
				AttrTTL:                 time.Hour,
				EntryTTL:                time.Hour,
				DirTTL:                  time.Hour,
				BlockSize:               blockSize,
				ParallelReadConcurrency: concurrency,
				ReadaheadBlocks:         -1,
			})
			t.Cleanup(func() { _ = c.Stop(context.Background()) })

			wb, err := New(c, Config{Policy: PolicyWriteSync})
			if err != nil {
				t.Fatalf("new PolicyWriteSync writeback FS: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })

			const fname = "wb_sync_create_trunc.bin"
			attr0, f0, err := hook.mem.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("seed create: %v", err)
			}
			seedA := bytes.Repeat([]byte{'A'}, 2*blockSize)
			if _, err := f0.WriteAt(ctx, 0, seedA); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			_ = f0.Release(ctx)

			if _, err := wb.GetAttr(ctx, attr0.Ino); err != nil {
				t.Fatalf("warm GetAttr: %v", err)
			}
			blk0 := make([]byte, blockSize)
			if n, err := wb.ReadAt(ctx, attr0.Ino, 0, blk0); err != nil || n != blockSize {
				t.Fatalf("warm block 0 ReadAt = (%d, %v)", n, err)
			}

			tailMissEntered := make(chan struct{})
			releaseTailMiss := make(chan struct{})
			createTruncated := make(chan struct{})
			releaseCreate := make(chan struct{})
			var missOnce, releaseMissOnce, createOnce, releaseCreateOnce sync.Once
			unblockMiss := func() { releaseMissOnce.Do(func() { close(releaseTailMiss) }) }
			unblockCreate := func() { releaseCreateOnce.Do(func() { close(releaseCreate) }) }
			t.Cleanup(func() {
				unblockMiss()
				unblockCreate()
			})

			hook.mu.Lock()
			hook.onBeforeReadAt = func(_ context.Context, ino uint64, off int64, _ int) {
				if ino == attr0.Ino && off == blockSize {
					missOnce.Do(func() {
						close(tailMissEntered)
						<-releaseTailMiss
					})
				}
			}
			hook.onAfterCreate = func(_ context.Context, _ uint64, n string, flags uint32, _ inofs.Attr) {
				if n == fname && int(flags)&os.O_TRUNC != 0 {
					createOnce.Do(func() {
						close(createTruncated)
						<-releaseCreate
					})
				}
			}
			hook.mu.Unlock()

			type readRes struct {
				n   int
				err error
			}
			readCh := make(chan readRes, 1)
			go func() {
				buf := make([]byte, 2*blockSize)
				n, rerr := wb.ReadAt(ctx, attr0.Ino, 0, buf)
				readCh <- readRes{n: n, err: rerr}
			}()
			<-tailMissEntered

			createErr := make(chan error, 1)
			go func() {
				_, cf, cerr := wb.Create(ctx, inofs.RootIno, fname, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
				if cf != nil {
					_ = cf.Release(ctx)
				}
				createErr <- cerr
			}()
			<-createTruncated

			unblockMiss()
			res := <-readCh
			unblockCreate()
			if cerr := <-createErr; cerr != nil {
				t.Fatalf("wb.Create(O_TRUNC) failed: %v", cerr)
			}
			if res.err != nil || res.n != 0 {
				t.Fatalf("wb.ReadAt overlapping in-flight pass-through Create(O_TRUNC) = (%d, %v), want (0, nil)", res.n, res.err)
			}
		})
	}
}

func TestTransientCommitErrors(t *testing.T) {
	for _, err := range []error{
		syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.EPIPE, syscall.EHOSTUNREACH,
		syscall.ENETUNREACH, syscall.ETIMEDOUT, &net.DNSError{Err: "unreachable"},
		&url.Error{Op: "POST", Err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}},
		&client.V2MetaError{StatusCode: 429}, &client.V2MetaError{StatusCode: 500},
		&client.V2MetaError{StatusCode: 503}, inofs.ErrAgain, inofs.ErrConflictRevision,
	} {
		if !isTransientCommitErr(err) {
			t.Errorf("expected transient commit error: %v", err)
		}
	}
	for _, err := range []error{context.Canceled, inofs.ErrNoSpace, syscall.ENOSPC, &client.V2MetaError{StatusCode: 507}, inofs.ErrAccess} {
		if isTransientCommitErr(err) {
			t.Errorf("unexpected retry for %v", err)
		}
	}
}

type outageFS struct{ *spyFS }

func (s *outageFS) Unlink(ctx context.Context, parent uint64, name string) error {
	if err := s.maybeBlock(ctx); err != nil {
		return err
	}
	return s.spyFS.Unlink(ctx, parent, name)
}

func TestBackgroundFlushRecoversAfterConnectionRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		spy := &outageFS{newSpyFS()}
		spy.failNext = &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		counters := perf.NewCounters(true)
		wb, err := New(spy, Config{
			Policy: PolicyWriteBack, SyncMode: SyncInteractive, Exclusive: true,
			CacheDir: t.TempDir(), WriteCacheFreeRatio: -1, SpillThresholdBytes: 32,
			StreamingChunkBytes: -1, Perf: counters,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = wb.Stop(ctx) }()

		createMaterializedFile(t, spy.mem, inofs.RootIno, "unlink", nil)
		if err := wb.Unlink(ctx, inofs.RootIno, "unlink"); err != nil {
			t.Fatal(err)
		}
		files := map[string][]byte{
			"dirty": []byte("buffered"), "spill": bytes.Repeat([]byte("spill"), 32),
			"inline": []byte("new"), "deferred": bytes.Repeat([]byte("create"), 32),
		}
		for name, data := range files {
			var f inofs.File
			if name == "dirty" || name == "spill" {
				a := createMaterializedFile(t, spy.mem, inofs.RootIno, name, nil)
				f, err = wb.Open(ctx, a.Ino, uint32(os.O_RDWR))
			} else {
				var a inofs.Attr
				a, f, err = wb.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err == nil && !IsTempIno(a.Ino) {
					t.Fatalf("%s was not deferred", name)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if n, err := f.WriteAt(ctx, 0, data); err != nil || n != len(data) {
				t.Fatalf("write %s = %d, %v", name, n, err)
			}
			if err := f.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.Release(ctx); err != nil {
				t.Fatal(err)
			}
		}

		// Advance the fake clock through many failed background flushes.
		<-time.After(9 * time.Second)
		synctest.Wait()
		snap := wb.PendingSnapshot()
		if len(snap.Inodes) != 2 || len(snap.Dentries) != 3 || wb.SpilledBytes() == 0 || wb.StagedCount() == 0 {
			t.Fatalf("lost pending work during outage: %+v, spill=%d staged=%d", snap, wb.SpilledBytes(), wb.StagedCount())
		}
		raw, _ := counters.SnapshotJSON()
		var stats struct{ Counters map[string]uint64 }
		if err := json.Unmarshal(raw, &stats); err != nil {
			t.Fatal(err)
		}
		if stats.Counters["commit_retry"] < 10 || stats.Counters["commit_failure"] != 0 {
			t.Fatalf("unexpected counters during outage: %v", stats.Counters)
		}

		// A waiter arriving just before recovery must survive a refused flush.
		waiter := make(chan error, 1)
		go func() {
			waiter <- wb.spill.reserveCtx(ctx, wb.spill.maxBytes, true, nil)
		}()
		synctest.Wait()
		wb.wakeWorkers()
		synctest.Wait()
		if !wb.spill.HasWaiters() {
			t.Fatal("transient flush error failed the spill waiter")
		}

		spy.mu.Lock()
		spy.failNext = nil
		spy.mu.Unlock()
		// Include the capped async-unlink backoff. No Drain or foreground
		// operation prompts the retries.
		<-time.After(6 * time.Second)
		synctest.Wait()
		select {
		case err := <-waiter:
			if err != nil {
				t.Fatal(err)
			}
			wb.spill.releaseBytes(wb.spill.maxBytes)
		default:
			t.Fatal("spill waiter did not resume")
		}
		if snap := wb.PendingSnapshot(); len(snap.Inodes)+len(snap.Dentries) != 0 || wb.StagedCount() != 0 || wb.SpilledBytes() != 0 {
			t.Fatalf("pending after recovery: %+v, spill=%d staged=%d", snap, wb.SpilledBytes(), wb.StagedCount())
		}
		if _, err := spy.mem.Lookup(ctx, inofs.RootIno, "unlink"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("unlink after recovery: %v", err)
		}
		for name, want := range files {
			a, err := spy.mem.Lookup(ctx, inofs.RootIno, name)
			if err != nil {
				t.Fatal(err)
			}
			got, err := spy.mem.BatchRead(ctx, []uint64{a.Ino})
			if err != nil || !bytes.Equal(got[a.Ino], want) {
				t.Errorf("recovered %s = %q, %v, want %q", name, got[a.Ino], err, want)
			}
		}
	})
}

func TestDrainWaitsForBackgroundSpillRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wb, err := New(newSpyFS(), Config{Policy: PolicyWriteBack, CacheDir: t.TempDir(), WriteCacheFreeRatio: -1})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		defer func() { _ = wb.Stop(ctx) }()
		if err := wb.spill.tryReserve(1024); err != nil {
			t.Fatal(err)
		}
		// The background RPC has succeeded and removed the dirty inode.
		// Hold its final reference until after Drain observes the empty list.
		release := make(chan struct{})
		go func() {
			wb.mu.Lock()
			wb.finishFlushLocked(func() {
				<-release
				wb.spill.releaseBytes(1024)
			})
		}()
		synctest.Wait()
		done := make(chan error, 1)
		go func() { done <- wb.Drain(ctx) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Error("Drain returned before spill cleanup")
		}
		close(release)
		if err := <-done; err != nil || wb.SpilledBytes() != 0 {
			t.Fatalf("drain = %v, spilled bytes = %d", err, wb.SpilledBytes())
		}
	})
}

// Drive flushes explicitly, without background workers. Hooks can run a
// second operation between a backend commit and delivery of its reply.
func newOpenAttrTestFS(t *testing.T, inner inofs.Filesystem, policy Policy, exclusive bool) *FS {
	t.Helper()
	w, err := New(inner, Config{
		Policy: policy, SyncMode: SyncStrict, Exclusive: exclusive,
		CacheDir: t.TempDir(), WriteCacheFreeRatio: -1, StreamingChunkBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })
	return w
}

func createOpenAttrFile(t *testing.T, w *FS, name string, flags int) (uint64, inofs.File) {
	t.Helper()
	a, f, err := w.Create(t.Context(), inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE|flags))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Release(context.Background()) })
	return a.Ino, f
}

func TestExclusiveOpenAttrHotWrites(t *testing.T) {
	ctx := t.Context()
	hook := newToctouHookFS()
	w := newOpenAttrTestFS(t, hook, PolicyWriteBack, true)
	ino, f := createOpenAttrFile(t, w, "hot", 0)
	checkSize := func(want int64) {
		t.Helper()
		got, err := w.GetAttr(ctx, ino)
		if err != nil || got.Size != want || got.Ino != ino {
			t.Fatalf("GetAttr = (%+v, %v), want ino %d size %d", got, err, ino, want)
		}
	}
	if _, err := f.WriteAt(ctx, 0, bytes.Repeat([]byte("x"), 4096)); err != nil {
		t.Fatal(err)
	}
	calls := 0
	hook.onWriteSegments = func(_ context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
		calls++
		if calls == 1 {
			checkSize(4096)
			if _, err := f.WriteAt(ctx, 4096, []byte("tail")); err != nil {
				t.Fatal(err)
			}
		}
		checkSize(4100)
		return base()
	}
	w.streamFlushInode(ctx, ino, w.inodes[ino])
	if calls != 1 {
		t.Fatalf("streaming writes = %d, want 1", calls)
	}
	checkSize(4100)
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatal(err)
	}
	hook.onWriteSegments = nil
	real := w.resolveIno(ino)
	if calls != 2 || w.inodes[real] != nil {
		t.Fatalf("expected one streaming and one regular flush, got %d writes", calls)
	}
	checkSize(4100)
	remote, err := hook.mem.GetAttr(ctx, real)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, 4100, []byte("!")); err != nil {
		t.Fatal(err)
	}
	checkSize(4101)
	if err := f.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	meta, _ := readSingleWALMeta(t, w.stage)
	if meta.BaseRevision != remote.Revision || w.inodes[real].baseSize != remote.Size {
		t.Fatalf("WAL base = %d/%d, want %d/%d", meta.BaseRevision, w.inodes[real].baseSize, remote.Revision, remote.Size)
	}
	if n := hook.getAttrCount(real); n != 0 {
		t.Fatalf("hot write/flush GetAttr RPCs = %d, want 0", n)
	}
	if _, err := w.GetAttr(inofs.WithBypassCache(ctx), ino); err != nil || hook.getAttrCount(real) != 1 {
		t.Fatalf("bypass did not reach backend exactly once: %v", err)
	}
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx); err != nil || len(w.openAttr) != 0 {
		t.Fatalf("last Release: err=%v cache=%v", err, w.openAttr)
	}
}

func TestExclusiveOpenAttrMutationFence(t *testing.T) {
	for _, op := range []string{"link", "unlink", "async_unlink", "rename", "open_trunc", "create_trunc", "fallocate", "copy", "recover", "failed_link"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			hook := newToctouHookFS()
			policy := PolicyWriteBack
			if op == "unlink" {
				policy = PolicyCloseSync
			}
			w := newOpenAttrTestFS(t, hook, policy, true)
			ino, _ := createOpenAttrFile(t, w, "file", os.O_SYNC)
			const root = inofs.RootIno
			if op == "unlink" {
				if _, err := w.Link(ctx, ino, root, "alias"); err != nil {
					t.Fatal(err)
				}
			}
			other, f := createOpenAttrFile(t, w, "other", os.O_SYNC)
			if _, err := f.WriteAt(ctx, 0, []byte("data")); err != nil {
				t.Fatal(err)
			}
			if err := f.Fsync(ctx, false); err != nil {
				t.Fatal(err)
			}
			if err := f.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := w.GetAttr(ctx, ino); err != nil || w.openAttr[ino].Ino != ino {
				t.Fatalf("cache warmup: %v", err)
			}

			// Snapshot before the operation and return only after it completes.
			// GetAttr may retry if the operation also recorded a flush commit.
			beforeCalls := hook.getAttrCount(ino)
			var ran bool
			hook.onGetAttr = func(_ context.Context, target uint64, _ int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				snap, err := base()
				if target != ino || ran || err != nil {
					return snap, err
				}
				ran = true
				before := w.openAttrMutGen
				switch op {
				case "link":
					_, err = w.Link(ctx, ino, root, "alias")
				case "unlink":
					err = w.Unlink(ctx, root, "alias")
				case "async_unlink":
					err = w.Unlink(ctx, root, "other")
					if err == nil && len(w.pendingUnlinks) != 1 {
						t.Fatal("unlink was not queued")
					}
				case "rename":
					err = w.Rename(ctx, root, "file", root, "renamed", 0)
				case "open_trunc":
					var h inofs.File
					h, err = w.Open(ctx, ino, uint32(os.O_RDWR|os.O_TRUNC))
					if err == nil {
						err = h.Release(ctx)
					}
				case "create_trunc":
					createOpenAttrFile(t, w, "file", os.O_SYNC|os.O_TRUNC)
				case "fallocate":
					err = w.Fallocate(ctx, ino, 0, 16, 0)
				case "copy":
					_, err = w.CopyFileRange(ctx, other, 0, ino, 0, 4)
				case "recover":
					err = w.Recover(ctx)
				case "failed_link":
					if _, e := w.Link(ctx, ino, root, "other"); !errors.Is(e, inofs.ErrExist) {
						t.Fatalf("link error = %v", e)
					}
				}
				if err != nil {
					t.Fatal(err)
				}
				if _, ok := w.openAttr[ino]; ok || w.openAttrMutGen == before || w.inFlightOpenAttrMut != 0 {
					t.Fatalf("mutation did not invalidate cache and complete its fence: %v", w.openAttr)
				}
				return snap, nil
			}
			if _, err := w.GetAttr(inofs.WithBypassCache(ctx), ino); err != nil || !ran {
				t.Fatalf("delayed GetAttr: ran=%v err=%v", ran, err)
			}
			if hook.getAttrCount(ino) == beforeCalls+1 && w.openAttr[ino].Ino != 0 {
				t.Fatal("delayed response populated the cache")
			}
			want, err := hook.mem.GetAttr(ctx, ino)
			if err != nil {
				t.Fatal(err)
			}
			got, err := w.GetAttr(ctx, ino)
			if err != nil || got.Nlink != want.Nlink || got.Size != want.Size || got.Revision != want.Revision {
				t.Fatalf("GetAttr = (%+v, %v), want %+v", got, err, want)
			}
			if op == "async_unlink" {
				before := w.openAttrMutGen
				if err := w.flushAllPendingUnlinks(ctx); err != nil || w.openAttrMutGen == before || len(w.openAttr) != 0 {
					t.Fatalf("async commit failed to invalidate cache: %v %v", err, w.openAttr)
				}
			}
		})
	}
}

func TestExclusiveOpenAttrOutOfOrderSetAttr(t *testing.T) {
	for _, field := range []string{"size", "mode"} {
		t.Run(field, func(t *testing.T) {
			ctx := t.Context()
			hook := newToctouHookFS()
			w := newOpenAttrTestFS(t, hook, PolicyCloseSync, true)
			ino, _ := createOpenAttrFile(t, w, "file", os.O_SYNC)
			request := func(value int64) inofs.SetAttrRequest {
				if field == "size" {
					return inofs.SetAttrRequest{Size: &value}
				}
				mode := uint32(value)
				return inofs.SetAttrRequest{Mode: &mode, ExpectedRevision: 1}
			}
			var calls int
			hook.onSetAttr = func(_ context.Context, _ uint64, _ inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				first, err := base()
				calls++
				if calls == 1 && err == nil {
					if _, err := w.SetAttr(ctx, ino, request(7)); err != nil {
						t.Fatal(err)
					}
					if _, err := w.GetAttr(ctx, ino); err != nil || len(w.openAttr) != 0 {
						t.Fatalf("GetAttr during first SetAttr: err=%v cache=%v", err, w.openAttr)
					}
				}
				return first, err
			}
			if _, err := w.SetAttr(ctx, ino, request(3)); err != nil {
				t.Fatal(err)
			}
			if calls != 2 || len(w.openAttr) != 0 || w.inFlightOpenAttrMut != 0 {
				t.Fatalf("out-of-order replies: calls=%d cache=%v", calls, w.openAttr)
			}
			a, err := w.GetAttr(ctx, ino)
			if err != nil || (field == "size" && a.Size != 7) || (field == "mode" && a.Mode != 7) {
				t.Fatalf("superseded reply: %+v, %v", a, err)
			}
		})
	}
}

func TestExclusiveOpenAttrDelayedFlush(t *testing.T) {
	for _, op := range []string{"flush_open", "flush_create", "stream_write", "stream_truncate"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			hook := newToctouHookFS()
			w := newOpenAttrTestFS(t, hook, PolicyWriteBack, true)
			ino, f := createOpenAttrFile(t, w, "file", os.O_SYNC)
			if _, err := f.WriteAt(ctx, 0, bytes.Repeat([]byte("x"), 4096)); err != nil {
				t.Fatal(err)
			}
			// Run the truncate after the backend commit but before writeback
			// sees its reply. Open leaves a pending truncate on the buffer.
			var truncated bool
			delay := func(base func() (inofs.Attr, error)) (inofs.Attr, error) {
				stale, err := base()
				if err != nil || truncated {
					return stale, err
				}
				truncated = true
				if op == "flush_create" || op == "stream_truncate" {
					createOpenAttrFile(t, w, "file", os.O_SYNC|os.O_TRUNC)
				} else {
					h, err := w.Open(ctx, ino, uint32(os.O_TRUNC|os.O_RDWR))
					if err != nil {
						t.Fatal(err)
					}
					_ = h.Release(ctx)
				}
				return stale, nil
			}
			if op == "stream_truncate" {
				if err := f.Fsync(ctx, false); err != nil {
					t.Fatal(err)
				}
				size := int64(2)
				if _, err := w.SetAttr(ctx, ino, inofs.SetAttrRequest{Size: &size}); err != nil {
					t.Fatal(err)
				}
				hook.onSetAttr = func(_ context.Context, _ uint64, _ inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					return delay(base)
				}
				buf := w.inodes[ino]
				if !buf.flushMu.tryLock() {
					t.Fatal("flush lock busy")
				}
				func() {
					defer buf.flushMu.unlock()
					w.streamFlushBatch(ctx, ino, buf, w.streamingBatchLimit())
				}()
			} else {
				hook.onWriteSegments = func(_ context.Context, _ uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					return delay(base)
				}
				if op == "stream_write" {
					w.streamFlushInode(ctx, ino, w.inodes[ino])
				} else if err := f.Fsync(ctx, false); err != nil {
					t.Fatal(err)
				}
			}
			if !truncated || len(w.openAttr) != 0 {
				t.Fatalf("truncated=%v cache=%v", truncated, w.openAttr)
			}
			remote, err := hook.mem.GetAttr(ctx, ino)
			if err != nil || remote.Size != 0 {
				t.Fatalf("remote truncate: %+v, %v", remote, err)
			}
			if op == "flush_open" || op == "stream_write" {
				buf := w.inodes[ino]
				if buf == nil || !buf.hasBaseRevision || buf.baseRevision != remote.Revision || !buf.hasBaseSize || buf.baseSize != 0 {
					t.Fatalf("delayed commit rolled back post-truncate base: buf=%+v want rev=%d size=0", buf, remote.Revision)
				}
				// No intervening WriteAt and no extra GetAttr needed: WAL stages directly with post-truncate revision.
				beforeStageGetAttr := hook.getAttrCount(ino)
				if err := f.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				if got := hook.getAttrCount(ino); got != beforeStageGetAttr {
					t.Fatalf("WAL stage issued %d GetAttr RPCs, want 0", got-beforeStageGetAttr)
				}
				meta, _ := readSingleWALMeta(t, w.stage)
				if meta.BaseRevision != remote.Revision {
					t.Fatalf("WAL base = %d, want %d", meta.BaseRevision, remote.Revision)
				}
			}
			got, err := w.GetAttr(ctx, ino)
			if err != nil || got.Size != 0 || got.Revision != remote.Revision {
				t.Fatalf("GetAttr = (%+v, %v), want %+v", got, err, remote)
			}
			if _, err := f.WriteAt(ctx, 0, []byte("new")); err != nil {
				t.Fatal(err)
			}
			if buf := w.inodes[ino]; buf.baseRevision != remote.Revision || buf.baseSize != 0 {
				t.Fatalf("next base = %d/%d, want %d/0", buf.baseRevision, buf.baseSize, remote.Revision)
			}
		})
	}
}

func TestExclusiveOpenAttrDelayedBatchCreate(t *testing.T) {
	ctx := t.Context()
	mem := inofs.NewMemFS()
	gate := newGatedBatchCreateFS(mem)
	w := newOpenAttrTestFS(t, gate, PolicyWriteBack, true)
	ino, f := createOpenAttrFile(t, w, "batch", 0)
	if _, err := f.WriteAt(ctx, 0, []byte("old")); err != nil {
		t.Fatal(err)
	}
	gate.onBatchCreate = func(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
		results, err := mem.BatchCreate(ctx, items)
		if err != nil || results[0].Err != nil {
			return results, err
		}
		h, err := w.Open(ctx, results[0].Attr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatal(err)
		}
		_ = h.Release(ctx)
		return results, nil
	}
	if err := w.materializeTempIno(ctx, ino, 0); err != nil {
		t.Fatal(err)
	}
	real := w.resolveIno(ino)
	if len(w.openAttr) != 0 {
		t.Fatalf("delayed BatchCreate published pre-truncate attributes into openAttr: %+v", w.openAttr)
	}
	remote, err := mem.GetAttr(ctx, real)
	if err != nil || remote.Size != 0 {
		t.Fatalf("remote after truncate = (%+v, %v), want size 0", remote, err)
	}
	got, err := w.GetAttr(ctx, ino)
	if err != nil || got.Size != 0 || got.Revision != remote.Revision {
		t.Fatalf("GetAttr after delayed BatchCreate = (%+v, %v), want %+v", got, err, remote)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	meta, _ := readSingleWALMeta(t, w.stage)
	if meta.BaseRevision != remote.Revision {
		t.Fatalf("batch WAL base = %d, want post-truncate %d", meta.BaseRevision, remote.Revision)
	}
}

func TestOpenAttrDisabled(t *testing.T) {
	for _, tc := range []struct {
		name      string
		policy    Policy
		exclusive bool
		peerEdit  bool
	}{
		{"shared_replay", PolicyWriteBack, false, false},
		{"shared_conflict", PolicyWriteBack, false, true},
		{"write_sync", PolicyWriteSync, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			hook := newToctouHookFS()
			w := newOpenAttrTestFS(t, hook, tc.policy, tc.exclusive)
			ino, f := createOpenAttrFile(t, w, "file", os.O_SYNC)
			if _, err := w.Link(ctx, ino, inofs.RootIno, "alias"); err != nil {
				t.Fatal(err)
			}
			for i := range 2 {
				if _, err := hook.mem.WriteAt(ctx, ino, int64(i), []byte("p")); err != nil {
					t.Fatal(err)
				}
				a, err := w.GetAttr(ctx, ino)
				if err != nil || a.Size != int64(i+1) || hook.getAttrCount(ino) != i+1 {
					t.Fatalf("GetAttr #%d = (%+v, %v), backend calls=%d", i, a, err, hook.getAttrCount(ino))
				}
			}
			base, err := hook.mem.GetAttr(ctx, ino)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt(ctx, 0, []byte("mine")); err != nil {
				t.Fatal(err)
			}
			if err := f.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if w.openAttr != nil || w.openAttrMutGen != 0 || w.inFlightOpenAttrMut != 0 {
				t.Fatal("disabled mount allocated cache or used mutation fence")
			}
			if tc.policy == PolicyWriteSync {
				if w.StagedCount() != 0 || hook.getAttrCount(ino) != 2 {
					t.Fatal("write-sync unexpectedly staged or fetched a base")
				}
				return
			}
			meta, _ := readSingleWALMeta(t, w.stage)
			if meta.BaseRevision != base.Revision || hook.getAttrCount(ino) != 3 {
				t.Fatalf("shared WAL base=%d, want fresh revision %d", meta.BaseRevision, base.Revision)
			}
			if tc.peerEdit {
				if _, err := hook.mem.WriteAt(ctx, ino, 0, []byte("peer")); err != nil {
					t.Fatal(err)
				}
			}
			restarted, err := New(hook, w.cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = restarted.Stop(context.Background()) })
			err = restarted.Recover(ctx)
			want := "mine"
			if tc.peerEdit {
				want = "peer"
				if !errors.Is(err, ErrRecoveryConflict) || restarted.StagedCount() != 1 {
					t.Fatalf("expected conflict and retained WAL, got %v", err)
				}
			} else if err != nil || restarted.StagedCount() != 0 {
				t.Fatalf("expected successful recovery and retired WAL, got %v", err)
			}
			data := make([]byte, 4)
			if _, err := hook.mem.ReadAt(ctx, ino, 0, data); err != nil || string(data) != want {
				t.Fatalf("recovered %q, %v, want %q", data, err, want)
			}
		})
	}
}

func TestExclusiveFlushPreservesBaseAcrossUnrelatedOps(t *testing.T) {
	ops := []string{
		"unrelated_link",
		"same_inode_link",
		"unrelated_unlink",
		"unrelated_async_unlink",
		"unrelated_rename",
		"unrelated_open_trunc",
		"unrelated_create_trunc",
		"unrelated_setattr",
		"unrelated_fallocate",
		"unrelated_copy",
	}
	for _, flushKind := range []string{"flush", "stream"} {
		for _, op := range ops {
			t.Run(flushKind+"/"+op, func(t *testing.T) {
				ctx := t.Context()
				hook := newToctouHookFS()
				w, err := New(hook, Config{
					Policy: PolicyWriteBack, SyncMode: SyncInteractive, Exclusive: true,
					CacheDir: t.TempDir(), WriteCacheFreeRatio: -1, StreamingChunkBytes: 4096,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = w.Stop(context.Background()) })

				const root = inofs.RootIno
				inoA, fA := createOpenAttrFile(t, w, "file-a", os.O_SYNC)
				inoB, fB := createOpenAttrFile(t, w, "file-b", os.O_SYNC)
				inoC, fC := createOpenAttrFile(t, w, "file-c", os.O_SYNC)
				if _, err := fB.WriteAt(ctx, 0, []byte("bbbb")); err != nil {
					t.Fatal(err)
				}
				if _, err := fC.WriteAt(ctx, 0, []byte("cccc")); err != nil {
					t.Fatal(err)
				}
				if err := w.flushInodeWithTimeout(ctx, inoB, time.Second); err != nil {
					t.Fatal(err)
				}
				if err := w.flushInodeWithTimeout(ctx, inoC, time.Second); err != nil {
					t.Fatal(err)
				}
				if err := fB.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if err := fC.Release(ctx); err != nil {
					t.Fatal(err)
				}

				if _, err := fA.WriteAt(ctx, 0, bytes.Repeat([]byte("a"), 4096)); err != nil {
					t.Fatal(err)
				}

				var (
					committed inofs.Attr
					intervened bool
				)
				hook.onWriteSegments = func(_ context.Context, target uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					attr, err := base()
					if err != nil || target != inoA || intervened {
						return attr, err
					}
					intervened = true
					committed = attr

					// Buffer newer bytes on A while A's flush reply is still in flight.
					if _, werr := fA.WriteAt(ctx, 4096, []byte("newer")); werr != nil {
						t.Fatal(werr)
					}

					// Complete the unrelated (or link-only) operation before A's reply is applied.
					switch op {
					case "unrelated_link":
						if _, oerr := w.Link(ctx, inoB, root, "file-b-link"); oerr != nil {
							t.Fatal(oerr)
						}
					case "same_inode_link":
						if _, oerr := w.Link(ctx, inoA, root, "file-a-link"); oerr != nil {
							t.Fatal(oerr)
						}
					case "unrelated_unlink":
						if oerr := w.Unlink(ctx, root, "file-b"); oerr != nil {
							t.Fatal(oerr)
						}
					case "unrelated_async_unlink":
						if oerr := w.Unlink(ctx, root, "file-b"); oerr != nil {
							t.Fatal(oerr)
						}
						if oerr := w.flushAllPendingUnlinks(ctx); oerr != nil {
							t.Fatal(oerr)
						}
					case "unrelated_rename":
						if oerr := w.Rename(ctx, root, "file-b", root, "file-b-renamed", 0); oerr != nil {
							t.Fatal(oerr)
						}
					case "unrelated_open_trunc":
						h, oerr := w.Open(ctx, inoB, uint32(os.O_RDWR|os.O_TRUNC))
						if oerr != nil {
							t.Fatal(oerr)
						}
						_ = h.Release(ctx)
					case "unrelated_create_trunc":
						createOpenAttrFile(t, w, "file-b", os.O_SYNC|os.O_TRUNC)
					case "unrelated_setattr":
						bAttr, gerr := hook.mem.GetAttr(ctx, inoB)
						if gerr != nil {
							t.Fatal(gerr)
						}
						mode := uint32(0o600)
						if _, oerr := w.SetAttr(ctx, inoB, inofs.SetAttrRequest{Mode: &mode, ExpectedRevision: bAttr.Revision}); oerr != nil {
							t.Fatal(oerr)
						}
					case "unrelated_fallocate":
						if oerr := w.Fallocate(ctx, inoB, 0, 16, 0); oerr != nil {
							t.Fatal(oerr)
						}
					case "unrelated_copy":
						if _, oerr := w.CopyFileRange(ctx, inoC, 0, inoB, 0, 4); oerr != nil {
							t.Fatal(oerr)
						}
					}
					return attr, nil
				}

				if flushKind == "stream" {
					w.streamFlushInode(ctx, inoA, w.inodes[inoA])
				} else {
					buf := w.inodes[inoA]
					if !buf.flushMu.tryLock() {
						t.Fatal("flush lock busy")
					}
					err = func() error {
						defer buf.flushMu.unlock()
						return w.flushLockedBuf(ctx, inoA, buf)
					}()
					if err != nil {
						t.Fatal(err)
					}
				}
				hook.onWriteSegments = nil

				if !intervened || committed.Revision <= 0 {
					t.Fatalf("flush did not commit as expected: intervened=%v attr=%+v", intervened, committed)
				}
				buf := w.inodes[inoA]
				if buf == nil || !buf.hasBaseRevision || buf.baseRevision != committed.Revision ||
					!buf.hasBaseSize || buf.baseSize != committed.Size {
					t.Fatalf("confirmed flush base discarded: buf=%+v want rev=%d size=%d", buf, committed.Revision, committed.Size)
				}

				// Make the server unreachable for GetAttr and verify interactive Fsync
				// stages the remaining bytes locally with zero server RPCs.
				beforeGetAttr := hook.getAttrCount(inoA)
				errOffline := errors.New("server unreachable")
				hook.onGetAttr = func(_ context.Context, _ uint64, _ int, _ func() (inofs.Attr, error)) (inofs.Attr, error) {
					return inofs.Attr{}, errOffline
				}
				if err := fA.Fsync(ctx, false); err != nil {
					t.Fatalf("interactive Fsync failed while server unreachable: %v", err)
				}
				if got := hook.getAttrCount(inoA); got != beforeGetAttr {
					t.Fatalf("interactive Fsync issued %d GetAttr RPCs, want 0", got-beforeGetAttr)
				}
				if !buf.stagedOnDisk || buf.stageFile == "" {
					t.Fatalf("interactive Fsync did not stage WAL file for A: %+v", buf)
				}
				rd, err := w.stage.verifyAndOpen(buf.stageFile)
				if err != nil {
					t.Fatalf("verifyAndOpen(%s): %v", buf.stageFile, err)
				}
				meta := rd.meta
				rd.close()
				if meta.BaseRevision != committed.Revision {
					t.Fatalf("WAL BaseRevision = %d, want %d", meta.BaseRevision, committed.Revision)
				}

				hook.onGetAttr = nil
				if op == "same_inode_link" {
					// Same-inode Link must still prevent stale Nlink caching in openAttr.
					if _, cached := w.openAttr[inoA]; cached {
						t.Fatalf("same-inode Link allowed stale pre-link attr in openAttr: %+v", w.openAttr[inoA])
					}
					got, err := w.GetAttr(ctx, inoA)
					if err != nil || got.Nlink != 2 {
						t.Fatalf("GetAttr after same-inode Link = (%+v, %v), want Nlink=2", got, err)
					}
				}
			})
		}
	}
}

func TestExclusiveBatchCreatePreservesBaseAcrossUnrelatedOps(t *testing.T) {
	for _, op := range []string{"unrelated_link", "unrelated_unlink", "unrelated_create_trunc"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			hook := newToctouHookFS()
			w, err := New(hook, Config{
				Policy: PolicyWriteBack, SyncMode: SyncInteractive, Exclusive: true,
				CacheDir: t.TempDir(), WriteCacheFreeRatio: -1, StreamingChunkBytes: 4096,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			const root = inofs.RootIno
			inoB, fB := createOpenAttrFile(t, w, "other", os.O_SYNC)
			if err := fB.Release(ctx); err != nil {
				t.Fatal(err)
			}

			inoA, fA := createOpenAttrFile(t, w, "batch-a", 0)
			if _, err := fA.WriteAt(ctx, 0, []byte("old")); err != nil {
				t.Fatal(err)
			}
			var committed inofs.Attr
			hook.onBatchCreate = func(_ context.Context, _ []inofs.BatchCreateItem, base func() ([]inofs.BatchCreateResult, error)) ([]inofs.BatchCreateResult, error) {
				results, err := base()
				if err != nil || results[0].Err != nil {
					return results, err
				}
				committed = results[0].Attr
				if _, werr := fA.WriteAt(ctx, 3, []byte("new")); werr != nil {
					t.Fatal(werr)
				}
				switch op {
				case "unrelated_link":
					if _, oerr := w.Link(ctx, inoB, root, "other-link"); oerr != nil {
						t.Fatal(oerr)
					}
				case "unrelated_unlink":
					if oerr := w.Unlink(ctx, root, "other"); oerr != nil {
						t.Fatal(oerr)
					}
				case "unrelated_create_trunc":
					createOpenAttrFile(t, w, "other", os.O_SYNC|os.O_TRUNC)
				}
				return results, nil
			}
			if err := w.materializeTempIno(ctx, inoA, 0); err != nil {
				t.Fatal(err)
			}
			realA := w.resolveIno(inoA)
			buf := w.inodes[realA]
			if buf == nil || !buf.hasBaseRevision || buf.baseRevision != committed.Revision {
				t.Fatalf("BatchCreate base discarded across %s: buf=%+v want rev=%d", op, buf, committed.Revision)
			}

			beforeGetAttr := hook.getAttrCount(realA)
			errOffline := errors.New("server unreachable")
			hook.onGetAttr = func(_ context.Context, _ uint64, _ int, _ func() (inofs.Attr, error)) (inofs.Attr, error) {
				return inofs.Attr{}, errOffline
			}
			if err := fA.Fsync(ctx, false); err != nil {
				t.Fatalf("interactive Fsync failed while server unreachable: %v", err)
			}
			if got := hook.getAttrCount(realA); got != beforeGetAttr {
				t.Fatalf("interactive Fsync issued %d GetAttr RPCs, want 0", got-beforeGetAttr)
			}
			if !buf.stagedOnDisk || buf.stageFile == "" {
				t.Fatalf("interactive Fsync did not stage WAL file for A: %+v", buf)
			}
			rd, err := w.stage.verifyAndOpen(buf.stageFile)
			if err != nil {
				t.Fatalf("verifyAndOpen(%s): %v", buf.stageFile, err)
			}
			meta := rd.meta
			rd.close()
			if meta.BaseRevision != committed.Revision {
				t.Fatalf("WAL BaseRevision = %d, want %d", meta.BaseRevision, committed.Revision)
			}
		})
	}
}

func TestExclusiveInFlightCreateTruncDoesNotBlockUnrelatedInteractiveFsync(t *testing.T) {
	for _, kind := range []string{"flush", "stream", "batch"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			hook := newToctouHookFS()
			w, err := New(hook, Config{
				Policy: PolicyWriteBack, SyncMode: SyncInteractive, Exclusive: true,
				CacheDir: t.TempDir(), WriteCacheFreeRatio: -1, StreamingChunkBytes: 4096,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Stop(context.Background()) })

			const root = inofs.RootIno
			_, fB := createOpenAttrFile(t, w, "file-b", os.O_SYNC)
			if err := fB.Release(ctx); err != nil {
				t.Fatal(err)
			}

			var inoA uint64
			var fA inofs.File
			if kind == "batch" {
				inoA, fA = createOpenAttrFile(t, w, "file-a", 0)
				if _, err := fA.WriteAt(ctx, 0, []byte("old")); err != nil {
					t.Fatal(err)
				}
			} else {
				inoA, fA = createOpenAttrFile(t, w, "file-a", os.O_SYNC)
				if _, err := fA.WriteAt(ctx, 0, bytes.Repeat([]byte("a"), 4096)); err != nil {
					t.Fatal(err)
				}
			}

			// Start B's non-deferred Create(O_TRUNC) and hold its reply until AFTER A
			// handles its flush/BatchCreate response and completes offline interactive Fsync.
			createEntered := make(chan struct{})
			releaseCreate := make(chan struct{})
			createDone := make(chan error, 1)
			hook.mu.Lock()
			hook.onAfterCreate = func(_ context.Context, _ uint64, name string, _ uint32, _ inofs.Attr) {
				if name == "file-b" {
					close(createEntered)
					<-releaseCreate
				}
			}
			hook.mu.Unlock()

			startHeldCreateB := func() {
				go func() {
					_, h, cerr := w.Create(ctx, root, "file-b", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_SYNC|os.O_TRUNC))
					if cerr == nil && h != nil {
						_ = h.Release(ctx)
					}
					createDone <- cerr
				}()
				<-createEntered
			}

			var (
				committed  inofs.Attr
				intervened bool
			)
			if kind == "batch" {
				hook.onBatchCreate = func(_ context.Context, _ []inofs.BatchCreateItem, base func() ([]inofs.BatchCreateResult, error)) ([]inofs.BatchCreateResult, error) {
					results, berr := base()
					if berr != nil || results[0].Err != nil || intervened {
						return results, berr
					}
					intervened = true
					committed = results[0].Attr
					if _, werr := fA.WriteAt(ctx, 3, []byte("newer")); werr != nil {
						t.Fatal(werr)
					}
					startHeldCreateB()
					return results, nil
				}
				if err := w.materializeTempIno(ctx, inoA, 0); err != nil {
					t.Fatal(err)
				}
			} else {
				hook.onWriteSegments = func(_ context.Context, target uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					attr, werr := base()
					if werr != nil || target != inoA || intervened {
						return attr, werr
					}
					intervened = true
					committed = attr
					if _, werr := fA.WriteAt(ctx, 4096, []byte("newer")); werr != nil {
						t.Fatal(werr)
					}
					startHeldCreateB()
					return attr, nil
				}
				if kind == "stream" {
					w.streamFlushInode(ctx, inoA, w.inodes[inoA])
				} else {
					buf := w.inodes[inoA]
					if !buf.flushMu.tryLock() {
						t.Fatal("flush lock busy")
					}
					err = func() error {
						defer buf.flushMu.unlock()
						return w.flushLockedBuf(ctx, inoA, buf)
					}()
					if err != nil {
						t.Fatal(err)
					}
				}
			}

			realA := w.resolveIno(inoA)
			buf := w.inodes[realA]
			if !intervened || buf == nil || !buf.hasBaseRevision || buf.baseRevision != committed.Revision {
				close(releaseCreate)
				<-createDone
				t.Fatalf("in-flight Create(O_TRUNC) on B discarded A's confirmed base: buf=%+v want rev=%d", buf, committed.Revision)
			}

			// While B's Create(O_TRUNC) is STILL in flight AND server GetAttr is offline,
			// interactive Fsync on A must stage locally with 0 GetAttr RPCs.
			beforeGetAttr := hook.getAttrCount(realA)
			hook.mu.Lock()
			hook.onGetAttr = func(_ context.Context, _ uint64, _ int, _ func() (inofs.Attr, error)) (inofs.Attr, error) {
				return inofs.Attr{}, errors.New("server unreachable")
			}
			hook.mu.Unlock()

			fsyncErr := fA.Fsync(ctx, false)
			close(releaseCreate)
			if cerr := <-createDone; cerr != nil {
				t.Fatalf("Create(O_TRUNC) on B failed: %v", cerr)
			}
			if fsyncErr != nil {
				t.Fatalf("interactive Fsync on A failed while B's Create(O_TRUNC) was in flight: %v", fsyncErr)
			}
			if got := hook.getAttrCount(realA); got != beforeGetAttr {
				t.Fatalf("interactive Fsync issued %d GetAttr RPCs, want 0", got-beforeGetAttr)
			}
			rd, err := w.stage.verifyAndOpen(buf.stageFile)
			if err != nil {
				t.Fatalf("verifyAndOpen(%s): %v", buf.stageFile, err)
			}
			meta := rd.meta
			rd.close()
			if meta.BaseRevision != committed.Revision {
				t.Fatalf("WAL BaseRevision = %d, want %d", meta.BaseRevision, committed.Revision)
			}
		})
	}
}

func TestExclusiveCreateTruncDoesNotRestampPreTruncateStagedBytes(t *testing.T) {
	ctx := t.Context()
	hook := newToctouHookFS()
	w, err := New(hook, Config{
		Policy: PolicyWriteBack, SyncMode: SyncInteractive, Exclusive: true,
		CacheDir: t.TempDir(), WriteCacheFreeRatio: -1, StreamingChunkBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	// Create an existing nonempty file on the backend at revision R.
	ino, f := createOpenAttrFile(t, w, "file", os.O_SYNC)
	if _, err := f.WriteAt(ctx, 0, []byte("seed")); err != nil {
		t.Fatal(err)
	}
	if err := w.flushInodeWithTimeout(ctx, ino, time.Second); err != nil {
		t.Fatal(err)
	}
	preTruncRemote, err := hook.mem.GetAttr(ctx, ino)
	if err != nil || preTruncRemote.Size != 4 || preTruncRemote.Revision <= 0 {
		t.Fatalf("pre-truncate remote = (%+v, %v)", preTruncRemote, err)
	}

	// Buffer and stage pre-truncate bytes locally (not yet uploaded remotely).
	if _, err := f.WriteAt(ctx, 0, []byte("pre-trunc-bytes")); err != nil {
		t.Fatal(err)
	}
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatal(err)
	}
	buf := w.inodes[ino]
	if buf == nil || !buf.hasBaseRevision || buf.baseRevision != preTruncRemote.Revision {
		t.Fatalf("staged buf before truncate = %+v, want baseRev=%d", buf, preTruncRemote.Revision)
	}

	// A non-deferred Create(O_TRUNC) truncates the same file remotely to R+1, size 0.
	_, fTrunc, err := w.Create(ctx, inofs.RootIno, "file", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_SYNC|os.O_TRUNC))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fTrunc.Release(context.Background()) })

	postTruncRemote, err := hook.mem.GetAttr(ctx, ino)
	if err != nil || postTruncRemote.Size != 0 || postTruncRemote.Revision <= preTruncRemote.Revision {
		t.Fatalf("post-truncate remote = (%+v, %v), want size=0 rev>%d", postTruncRemote, err, preTruncRemote.Revision)
	}
	if len(w.openAttr) != 0 {
		t.Fatalf("Create(O_TRUNC) left stale openAttr: %+v", w.openAttr)
	}
	if buf.baseRevision != preTruncRemote.Revision {
		t.Fatalf("Create(O_TRUNC) re-stamped pre-truncate buffer base to %d, want %d", buf.baseRevision, preTruncRemote.Revision)
	}

	// A subsequent Fsync on the existing handle without any post-truncate write
	// must NOT re-stamp those old bytes onto R+1.
	if err := f.Fsync(ctx, false); err != nil {
		t.Fatal(err)
	}
	meta, _ := readSingleWALMeta(t, w.stage)
	if meta.BaseRevision != preTruncRemote.Revision {
		t.Fatalf("WAL BaseRevision after Create(O_TRUNC)+Fsync = %d, want original %d (must not re-stamp to %d)",
			meta.BaseRevision, preTruncRemote.Revision, postTruncRemote.Revision)
	}

	// Crash recovery must detect the revision conflict instead of restoring
	// pre-truncate bytes over the truncated file.
	restarted, err := New(hook.mem, w.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Stop(context.Background()) })
	if err := restarted.Recover(ctx); !errors.Is(err, ErrRecoveryConflict) {
		t.Fatalf("Recover after Create(O_TRUNC) = %v, want ErrRecoveryConflict", err)
	}
	afterRecover, err := hook.mem.GetAttr(ctx, ino)
	if err != nil || afterRecover.Size != 0 || afterRecover.Revision != postTruncRemote.Revision {
		t.Fatalf("remote after recovery = (%+v, %v), want untouched truncated file %+v", afterRecover, err, postTruncRemote)
	}
}

func TestExclusiveFailedCreateTruncDoesNotClearUnrelatedOfflineWAL(t *testing.T) {
	ctx := t.Context()
	hook := newToctouHookFS()
	w, err := New(hook, Config{
		Policy: PolicyWriteBack, SyncMode: SyncInteractive, Exclusive: true,
		CacheDir: t.TempDir(), WriteCacheFreeRatio: -1, StreamingChunkBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(context.Background()) })

	// Create two files A and B.
	inoA, fA := createOpenAttrFile(t, w, "file-a", os.O_SYNC)
	_, fB := createOpenAttrFile(t, w, "file-b", os.O_SYNC)
	if err := fB.Release(ctx); err != nil {
		t.Fatal(err)
	}

	// Buffer and durably stage A's write locally.
	if _, err := fA.WriteAt(ctx, 0, []byte("durable-a")); err != nil {
		t.Fatal(err)
	}
	if err := fA.Fsync(ctx, false); err != nil {
		t.Fatal(err)
	}
	bufA := w.inodes[inoA]
	if bufA == nil || !bufA.hasBaseRevision || !bufA.stagedOnDisk || !bufA.stagedSynced || bufA.stagedDirtyGen != bufA.dirtyGen {
		t.Fatalf("file A WAL state before outage = %+v", bufA)
	}
	origBaseRev := bufA.baseRevision

	// Simulate a backend outage: GetAttr fails and an ambiguous Create(O_TRUNC)
	// on unrelated file B fails with a transport error.
	errTransport := errors.New("connection reset by peer")
	hook.mu.Lock()
	hook.onAfterCreateErr = func(_ context.Context, _ uint64, name string, _ uint32, _ inofs.Attr) error {
		if name == "file-b" {
			return errTransport
		}
		return nil
	}
	hook.onGetAttr = func(_ context.Context, _ uint64, _ int, _ func() (inofs.Attr, error)) (inofs.Attr, error) {
		return inofs.Attr{}, errTransport
	}
	hook.mu.Unlock()

	if _, _, cerr := w.Create(ctx, inofs.RootIno, "file-b", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_SYNC|os.O_TRUNC)); !errors.Is(cerr, errTransport) {
		t.Fatalf("Create(O_TRUNC) on B err = %v, want %v", cerr, errTransport)
	}
	if len(w.openAttr) != 0 {
		t.Fatalf("ambiguous Create(O_TRUNC) error left openAttr populated: %+v", w.openAttr)
	}
	if !bufA.hasBaseRevision || bufA.baseRevision != origBaseRev || bufA.stagedDirtyGen != bufA.dirtyGen {
		t.Fatalf("unrelated Create(O_TRUNC) error disturbed file A WAL state: hasBase=%v rev=%d (want %d) stagedDirtyGen=%d dirtyGen=%d",
			bufA.hasBaseRevision, bufA.baseRevision, origBaseRev, bufA.stagedDirtyGen, bufA.dirtyGen)
	}

	// Interactive Fsync on A during the same outage must succeed from its synced
	// WAL with zero backend GetAttr RPCs.
	beforeGetAttr := hook.getAttrCount(inoA)
	if err := fA.Fsync(ctx, false); err != nil {
		t.Fatalf("offline interactive Fsync on A failed after unrelated Create(O_TRUNC) error: %v", err)
	}
	if got := hook.getAttrCount(inoA); got != beforeGetAttr {
		t.Fatalf("offline interactive Fsync on A issued %d GetAttr RPCs, want 0", got-beforeGetAttr)
	}
	meta, _ := readSingleWALMeta(t, w.stage)
	if meta.BaseRevision != origBaseRev {
		t.Fatalf("file A WAL BaseRevision = %d, want %d", meta.BaseRevision, origBaseRev)
	}
}
