package writeback

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	onOpen           func(ctx context.Context, ino uint64, flags uint32, base func(context.Context) (inofs.File, error)) (inofs.File, error)
	onAfterCreate    func(ctx context.Context, parent uint64, name string, flags uint32, attr inofs.Attr)
	onAfterCreateErr func(ctx context.Context, parent uint64, name string, flags uint32, attr inofs.Attr) error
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

func (h *toctouHookFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	h.mu.Lock()
	fn := h.onOpen
	h.mu.Unlock()
	base := func(c context.Context) (inofs.File, error) {
		return h.mem.Open(c, ino, flags)
	}
	if fn != nil {
		return fn(ctx, ino, flags, base)
	}
	return base(ctx)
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
	results, err := h.mem.BatchCreate(ctx, items)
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
	return newTOCTOUTestWBWithExclusive(t, hook, true)
}

func newTOCTOUTestWBWithExclusive(t *testing.T, hook *toctouHookFS, exclusive bool) *FS {
	t.Helper()
	wb, err := New(hook, Config{
		Policy:              PolicyWriteBack,
		SyncMode:            SyncStrict,
		Exclusive:           exclusive,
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
		wb := newTOCTOUTestWBWithExclusive(t, hook, false)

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
			a, err := wb.GetAttr(ctx, visIno)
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
		wb := newTOCTOUTestWBWithExclusive(t, hook, false)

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
			a, err := wb.GetAttr(ctx, visIno)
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
	for _, exclusive := range []bool{false, true} {
		mode := "shared"
		wantGetAttr := 1
		if exclusive {
			mode = "exclusive"
			wantGetAttr = 0
		}

		t.Run("ReadDir_"+mode, func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			wb := newTOCTOUTestWBWithExclusive(t, hook, exclusive)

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
			if got := hook.getAttrCount(realIno); got != wantGetAttr {
				t.Fatalf("Inner.GetAttr calls for flushed w1.log = %d, want %d", got, wantGetAttr)
			}
			if got := hook.getAttrCount(untouchedRealIno); got != 0 {
				t.Fatalf("Inner.GetAttr calls for clean untouched.log = %d, want 0", got)
			}
		})

		t.Run("ReadDirPage_"+mode, func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			hook.pinOnReadLookup.Store(true)
			wb := newTOCTOUTestWBWithExclusive(t, hook, exclusive)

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
			if got := hook.getAttrCount(realIno); got != wantGetAttr {
				t.Fatalf("Inner.GetAttr calls for flushed w1.log = %d, want %d", got, wantGetAttr)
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
	}

	t.Run("ReadDirPage_OmitNotFoundAndFallbackNilOnError", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		hook.pinOnReadLookup.Store(true)
		wb := newTOCTOUTestWBWithExclusive(t, hook, false)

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
			// Release dst handle so Exclusive openAttr is cold and concurrent
			// GetAttr enters Inner.GetAttr to exercise the TOCTOU retry path.
			if err := df.Release(ctx); err != nil {
				t.Fatalf("release dst: %v", err)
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
				a, gerr := wb.GetAttr(ctx, dstVis)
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
	for _, exclusive := range []bool{false, true} {
		mode := "shared"
		if exclusive {
			mode = "exclusive_cold"
		}
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			wb := newTOCTOUTestWBWithExclusive(t, hook, exclusive)

			visIno, realIno, f := setupFile27Dirty54(t, ctx, wb, "exhaust_getattr.log")
			if exclusive {
				// Flush & close so openAttr is evicted and GetAttr reaches Inner.GetAttr.
				if err := f.Fsync(ctx, false); err != nil {
					t.Fatalf("fsync: %v", err)
				}
				if err := f.Release(ctx); err != nil {
					t.Fatalf("release: %v", err)
				}
			}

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

			attr, err := wb.GetAttr(ctx, visIno)
			if !errors.Is(err, inofs.ErrAgain) {
				t.Fatalf("GetAttr exhaustion err = %v (attr=%+v), want ErrAgain", err, attr)
			}
			if attr.Size != 0 {
				t.Fatalf("GetAttr exhaustion returned non-zero attr size %d, want 0", attr.Size)
			}
			if got := hook.getAttrCount(realIno); got != maxFlushAttrRetries {
				t.Fatalf("Inner.GetAttr calls = %d, want %d", got, maxFlushAttrRetries)
			}
		})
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

func TestExclusiveOpenAttrCacheEliminatesGetAttrStormAndInvalidates(t *testing.T) {
	t.Run("zero_getattr_during_active_writes_flushes_and_base_rev_capture", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		cacheDir := t.TempDir()
		wb, err := New(hook, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncStrict,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: 4096,
			CacheDir:            cacheDir,
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatalf("start wb: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr0, f, err := wb.Create(ctx, inofs.RootIno, "hot-write.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		// Pause WriteSegments mid-flight to verify GetAttr serves from openAttr + overlay
		// with zero Inner.GetAttr calls while a remote flush is active.
		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		unblockWrite := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
		t.Cleanup(unblockWrite)

		hook.mu.Lock()
		hook.onWriteSegments = func(ctx context.Context, ino uint64, segs []inofs.WriteSegment, expectedSize *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			enterOnce.Do(func() { close(writeEntered) })
			<-releaseWrite
			return base()
		}
		hook.mu.Unlock()

		// Write 4 KiB to trigger streaming materialization + WriteSegments.
		chunk1 := bytes.Repeat([]byte{'A'}, 4096)
		if _, err := f.WriteAt(ctx, 0, chunk1); err != nil {
			t.Fatalf("write chunk1: %v", err)
		}
		select {
		case <-writeEntered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for streaming WriteSegments")
		}
		realIno := resolveBackendIno(wb, attr0.Ino)

		// Write a second 4 KiB chunk while chunk1 is in-flight, and call GetAttr repeatedly.
		chunk2 := bytes.Repeat([]byte{'B'}, 4096)
		if _, err := f.WriteAt(ctx, 4096, chunk2); err != nil {
			t.Fatalf("write chunk2: %v", err)
		}
		for i := range 5 {
			ga, gerr := wb.GetAttr(ctx, attr0.Ino)
			if gerr != nil {
				t.Fatalf("in-flight GetAttr #%d: %v", i, gerr)
			}
			if ga.Size != 8192 {
				t.Fatalf("in-flight GetAttr #%d size = %d, want 8192", i, ga.Size)
			}
		}
		if got := hook.getAttrCount(realIno); got != 0 {
			t.Fatalf("Inner.GetAttr calls during in-flight streaming = %d, want 0", got)
		}

		// Finish streaming & flush so w.inodes[realIno] is deleted while f stays open.
		unblockWrite()
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync: %v", err)
		}
		wb.mu.Lock()
		_, dirtyExists := wb.inodes[realIno]
		cachedAttr, hasOpenAttr := wb.openAttr[realIno]
		wb.mu.Unlock()
		if dirtyExists {
			t.Fatalf("expected w.inodes[%d] deleted after Fsync", realIno)
		}
		if !hasOpenAttr || cachedAttr.Size != 8192 || cachedAttr.Revision <= 0 {
			t.Fatalf("openAttr after Fsync = (%+v, ok=%v), want Size=8192 Revision>0", cachedAttr, hasOpenAttr)
		}

		// Subsequent WriteAt must capture baseRevision from openAttr (0 Inner.GetAttr calls),
		// and subsequent Flush WAL must carry that exact BaseRevision.
		if _, err := f.WriteAt(ctx, 8192, []byte("tail")); err != nil {
			t.Fatalf("post-flush WriteAt: %v", err)
		}
		ga, err := wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Size != 8196 {
			t.Fatalf("post-flush GetAttr = (%+v, %v), want Size=8196", ga, err)
		}
		if got := hook.getAttrCount(realIno); got != 0 {
			t.Fatalf("Inner.GetAttr calls after post-flush WriteAt+GetAttr = %d, want 0", got)
		}
		wb.mu.Lock()
		buf := wb.inodes[realIno]
		gotBaseRev := buf.baseRevision
		gotBaseSize := buf.baseSize
		wb.mu.Unlock()
		if gotBaseRev != cachedAttr.Revision || gotBaseSize != 8192 {
			t.Fatalf("captured baseRev/baseSize = (%d, %d), want (%d, 8192)", gotBaseRev, gotBaseSize, cachedAttr.Revision)
		}

		// WithBypassCache must still reach Inner.GetAttr.
		if _, err := wb.GetAttr(inofs.WithBypassCache(ctx), attr0.Ino); err != nil {
			t.Fatalf("bypass GetAttr: %v", err)
		}
		if got := hook.getAttrCount(realIno); got != 1 {
			t.Fatalf("Inner.GetAttr calls after WithBypassCache = %d, want 1", got)
		}

		// Closing after flushing must evict openAttr so closed inodes never leak or go stale.
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("final fsync: %v", err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
		wb.mu.Lock()
		_, leaked := wb.openAttr[realIno]
		wb.mu.Unlock()
		if leaked {
			t.Fatalf("openAttr[%d] leaked after final Release on clean inode", realIno)
		}
	})

	t.Run("shared_mode_never_short_circuits_open_attr", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb, err := New(hook, Config{
			Policy:              PolicyWriteBack,
			SyncMode:            SyncStrict,
			Exclusive:           false,
			FlushInterval:       time.Hour,
			FlushDebounce:       time.Hour,
			StreamingChunkBytes: -1,
			CacheDir:            t.TempDir(),
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr0, f, err := wb.Create(ctx, inofs.RootIno, "shared.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		t.Cleanup(func() { _ = f.Release(ctx) })
		if _, err := f.WriteAt(ctx, 0, []byte("hello")); err != nil {
			t.Fatalf("write1: %v", err)
		}
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync1: %v", err)
		}
		realIno := resolveBackendIno(wb, attr0.Ino)

		hook.mu.Lock()
		hook.getAttrCalls[realIno] = 0
		hook.mu.Unlock()

		if _, err := wb.GetAttr(ctx, attr0.Ino); err != nil {
			t.Fatalf("GetAttr: %v", err)
		}
		if got := hook.getAttrCount(realIno); got != 1 {
			t.Fatalf("shared GetAttr calls = %d, want 1", got)
		}
		// WriteAt after clean flush must also call Inner.GetAttr for baseRevision in shared mode.
		if _, err := f.WriteAt(ctx, 5, []byte("world")); err != nil {
			t.Fatalf("write2: %v", err)
		}
		if got := hook.getAttrCount(realIno); got != 2 {
			t.Fatalf("shared WriteAt baseRev GetAttr calls = %d, want 2", got)
		}
	})

	t.Run("invalidations_on_link_unlink_rename_fallocate_copy_otrunc_and_flush_error", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb := newTOCTOUTestWB(t, hook)

		attr0, f, err := wb.Create(ctx, inofs.RootIno, "mut.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		t.Cleanup(func() { _ = f.Release(ctx) })
		if _, err := f.WriteAt(ctx, 0, []byte("0123456789")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync: %v", err)
		}
		realIno := resolveBackendIno(wb, attr0.Ino)

		// 1. Link invalidates openAttr -> GetAttr observes Nlink=2.
		if _, err := wb.Link(ctx, attr0.Ino, inofs.RootIno, "mut-link.bin"); err != nil {
			t.Fatalf("Link: %v", err)
		}
		ga, err := wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 2 {
			t.Fatalf("GetAttr after Link = (%+v, %v), want Nlink=2", ga, err)
		}

		// 2. Unlink hardlink invalidates openAttr -> GetAttr observes Nlink=1.
		if err := wb.Unlink(ctx, inofs.RootIno, "mut-link.bin"); err != nil {
			t.Fatalf("Unlink hardlink: %v", err)
		}
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 1 {
			t.Fatalf("GetAttr after Unlink = (%+v, %v), want Nlink=1", ga, err)
		}

		// 3. Fallocate invalidates openAttr -> GetAttr observes extended Size=64.
		if err := wb.Fallocate(ctx, attr0.Ino, 0, 64, 0); err != nil {
			t.Fatalf("Fallocate: %v", err)
		}
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Size != 64 {
			t.Fatalf("GetAttr after Fallocate = (%+v, %v), want Size=64", ga, err)
		}

		// 4. CopyFileRange invalidates openAttr -> GetAttr observes updated Size=100.
		srcAttr, sf, err := wb.Create(ctx, inofs.RootIno, "cfr-src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create src: %v", err)
		}
		t.Cleanup(func() { _ = sf.Release(ctx) })
		if _, err := sf.WriteAt(ctx, 0, bytes.Repeat([]byte{'X'}, 36)); err != nil {
			t.Fatalf("write src: %v", err)
		}
		if err := sf.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync src: %v", err)
		}
		if _, err := wb.CopyFileRange(ctx, srcAttr.Ino, 0, attr0.Ino, 64, 36); err != nil {
			t.Fatalf("CopyFileRange: %v", err)
		}
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Size != 100 {
			t.Fatalf("GetAttr after CopyFileRange = (%+v, %v), want Size=100", ga, err)
		}

		// 5. Open(O_TRUNC) invalidates openAttr -> GetAttr observes Size=0.
		tf, err := wb.Open(ctx, attr0.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(O_TRUNC): %v", err)
		}
		_ = tf.Release(ctx)
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Size != 0 {
			t.Fatalf("GetAttr after Open(O_TRUNC) = (%+v, %v), want Size=0", ga, err)
		}

		// 6. Failed flush invalidates openAttr.
		if _, err := f.WriteAt(ctx, 0, []byte("fail-flush")); err != nil {
			t.Fatalf("write before failed flush: %v", err)
		}
		flushErr := errors.New("simulated WriteSegments error")
		hook.mu.Lock()
		hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
			if ino == realIno {
				return inofs.Attr{}, flushErr
			}
			return base()
		}
		hook.mu.Unlock()
		if err := f.Fsync(ctx, false); !errors.Is(err, flushErr) {
			t.Fatalf("Fsync error = %v, want %v", err, flushErr)
		}
		wb.mu.Lock()
		_, cachedAfterErr := wb.openAttr[realIno]
		wb.mu.Unlock()
		if cachedAfterErr {
			t.Fatalf("openAttr[%d] was not invalidated after failed flush", realIno)
		}
		hook.mu.Lock()
		hook.onWriteSegments = nil
		hook.mu.Unlock()
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("retry Fsync: %v", err)
		}

		// 7. Rename overwriting a hardlinked open file invalidates openAttr -> Nlink drops 2 -> 1;
		//    overwriting the last link invalidates openAttr -> MemFS returns ErrNotFound instead of stale openAttr.
		if _, err := wb.Link(ctx, attr0.Ino, inofs.RootIno, "mut-keep.bin"); err != nil {
			t.Fatalf("Link mut-keep.bin: %v", err)
		}
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 2 {
			t.Fatalf("GetAttr after Link mut-keep.bin = (%+v, %v), want Nlink=2", ga, err)
		}
		if err := wb.Rename(ctx, inofs.RootIno, "cfr-src.bin", inofs.RootIno, "mut.bin", 0); err != nil {
			t.Fatalf("Rename overwrite: %v", err)
		}
		wb.mu.Lock()
		_, cachedAfterRename := wb.openAttr[realIno]
		wb.mu.Unlock()
		if cachedAfterRename {
			t.Fatalf("openAttr[%d] was not cleared on Rename", realIno)
		}
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 1 {
			t.Fatalf("GetAttr after overwriting Rename of hardlinked file = (%+v, %v), want Nlink=1", ga, err)
		}
		if err := wb.Rename(ctx, inofs.RootIno, "mut.bin", inofs.RootIno, "mut-keep.bin", 0); err != nil {
			t.Fatalf("Rename overwrite final link: %v", err)
		}
		if _, err := wb.GetAttr(ctx, attr0.Ino); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("GetAttr after final-link overwriting Rename = %v, want ErrNotFound", err)
		}

		// 8. Directories are never cached in openAttr even when dirty via SetAttr.
		dirAttr, err := wb.Mkdir(ctx, inofs.RootIno, "subdir", 0o755)
		if err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		mode700 := uint32(0o700)
		if _, err := wb.SetAttr(ctx, dirAttr.Ino, inofs.SetAttrRequest{Mode: &mode700}); err != nil {
			t.Fatalf("SetAttr dir: %v", err)
		}
		wb.mu.Lock()
		_, dirCached := wb.openAttr[dirAttr.Ino]
		wb.mu.Unlock()
		if dirCached {
			t.Fatalf("directory inode %d must never be cached in openAttr", dirAttr.Ino)
		}
	})

	t.Run("closesync_exclusive_unlink_invalidates_open_attr", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb, err := New(hook, Config{
			Policy:              PolicyCloseSync,
			Exclusive:           true,
			FlushInterval:       time.Hour,
			StreamingChunkBytes: -1,
		})
		if err != nil {
			t.Fatalf("new wb: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(ctx) })

		attr0, f, err := wb.Create(ctx, inofs.RootIno, "cs.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		t.Cleanup(func() { _ = f.Release(ctx) })
		if _, err := f.WriteAt(ctx, 0, []byte("hello")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := f.Flush(ctx); err != nil {
			t.Fatalf("flush: %v", err)
		}
		if _, err := wb.Link(ctx, attr0.Ino, inofs.RootIno, "cs-link.bin"); err != nil {
			t.Fatalf("Link: %v", err)
		}
		ga, err := wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 2 {
			t.Fatalf("GetAttr after Link = (%+v, %v), want Nlink=2", ga, err)
		}
		// Unlink in CloseSync takes the !async direct Inner.Unlink path; must clear openAttr.
		if err := wb.Unlink(ctx, inofs.RootIno, "cs-link.bin"); err != nil {
			t.Fatalf("Unlink: %v", err)
		}
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 1 {
			t.Fatalf("GetAttr after CloseSync Unlink = (%+v, %v), want Nlink=1", ga, err)
		}
	})

	t.Run("delayed_getattr_cannot_repopulate_after_link_unlink_or_rename", func(t *testing.T) {
		ctx := context.Background()
		hook := newToctouHookFS()
		wb := newTOCTOUTestWB(t, hook)

		attr0, f, err := wb.Create(ctx, inofs.RootIno, "race-ns.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		t.Cleanup(func() { _ = f.Release(ctx) })
		if _, err := f.WriteAt(ctx, 0, []byte("hello")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync: %v", err)
		}
		realIno := resolveBackendIno(wb, attr0.Ino)

		// Helper: start a bypass GetAttr that captures the pre-mutation Attr from
		// backend, pauses before returning, runs mutate() to completion, then
		// releases the delayed GetAttr reply.
		runDelayedGetAttrAcross := func(label string, mutate func()) {
			t.Helper()
			captured := make(chan struct{})
			release := make(chan struct{})
			var capOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)

			hook.mu.Lock()
			hook.onGetAttr = func(_ context.Context, ino uint64, _ int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, gerr := base()
				if ino == realIno && gerr == nil {
					capOnce.Do(func() {
						close(captured)
						<-release
					})
				}
				return a, gerr
			}
			hook.mu.Unlock()

			done := make(chan error, 1)
			go func() {
				_, gerr := wb.GetAttr(inofs.WithBypassCache(ctx), attr0.Ino)
				done <- gerr
			}()
			<-captured

			hook.mu.Lock()
			hook.onGetAttr = nil
			hook.mu.Unlock()

			mutate()
			unblock()
			if gerr := <-done; gerr != nil {
				t.Fatalf("%s: delayed bypass GetAttr err=%v", label, gerr)
			}
		}

		// 1. Link completes while bypass GetAttr holds pre-link Nlink=1 reply.
		runDelayedGetAttrAcross("link", func() {
			if _, err := wb.Link(ctx, attr0.Ino, inofs.RootIno, "race-ns-link.bin"); err != nil {
				t.Fatalf("Link: %v", err)
			}
		})
		ga, err := wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 2 {
			t.Fatalf("GetAttr after delayed-GetAttr + Link = (Nlink=%d, err=%v), want Nlink=2", ga.Nlink, err)
		}

		// 2. Direct Unlink (CloseSync) completes while bypass GetAttr holds Nlink=2 reply.
		runDelayedGetAttrAcross("unlink", func() {
			if err := wb.Unlink(ctx, inofs.RootIno, "race-ns-link.bin"); err != nil {
				t.Fatalf("Unlink: %v", err)
			}
		})
		ga, err = wb.GetAttr(ctx, attr0.Ino)
		if err != nil || ga.Nlink != 1 {
			t.Fatalf("GetAttr after delayed-GetAttr + Unlink = (Nlink=%d, err=%v), want Nlink=1", ga.Nlink, err)
		}

		// 3. Overwriting Rename removes the final link while bypass GetAttr holds live reply.
		_, rf, err := wb.Create(ctx, inofs.RootIno, "race-ns-over.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create over: %v", err)
		}
		if err := rf.Fsync(ctx, false); err != nil {
			t.Fatalf("fsync over: %v", err)
		}
		_ = rf.Release(ctx)
		runDelayedGetAttrAcross("rename_overwrite", func() {
			if err := wb.Rename(ctx, inofs.RootIno, "race-ns-over.bin", inofs.RootIno, "race-ns.bin", 0); err != nil {
				t.Fatalf("Rename overwrite: %v", err)
			}
		})
		if got, err := wb.GetAttr(ctx, attr0.Ino); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("GetAttr after delayed-GetAttr + overwriting Rename = (%+v, %v), want ErrNotFound", got, err)
		}
	})

	t.Run("delayed_flush_reply_cannot_overwrite_after_open_otrunc_or_sync_create", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			viaCreate   bool
			pendingData bool
		}{
			{name: "open_otrunc_clean_branch", viaCreate: false, pendingData: false},
			{name: "open_otrunc_pending_branch", viaCreate: false, pendingData: true},
			{name: "sync_create_otrunc_clean_branch", viaCreate: true, pendingData: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				hook := newToctouHookFS()
				cacheDir := t.TempDir()
				wb, err := New(hook, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           true,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb: %v", err)
				}
				t.Cleanup(func() { _ = wb.Stop(ctx) })

				attr0, f, err := wb.Create(ctx, inofs.RootIno, "stale-flush.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("create: %v", err)
				}
				t.Cleanup(func() { _ = f.Release(ctx) })
				if _, err := f.WriteAt(ctx, 0, []byte("seed")); err != nil {
					t.Fatalf("seed write: %v", err)
				}
				if err := wb.Drain(ctx); err != nil {
					t.Fatalf("seed drain: %v", err)
				}
				realIno := resolveBackendIno(wb, attr0.Ino)

				// Buffer 4 bytes and start a flush whose WriteSegments commits on
				// backend (rev R, size 4) and then pauses before returning to flushLockedBuf.
				if _, err := f.WriteAt(ctx, 0, []byte("abcd")); err != nil {
					t.Fatalf("write abcd: %v", err)
				}
				committed := make(chan struct{})
				release := make(chan struct{})
				var commitOnce, relOnce sync.Once
				unblock := func() { relOnce.Do(func() { close(release) }) }
				t.Cleanup(unblock)
				var staleRev int64
				hook.mu.Lock()
				hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					a, werr := base()
					if ino == realIno && werr == nil {
						commitOnce.Do(func() {
							staleRev = a.Revision
							close(committed)
							<-release
						})
					}
					return a, werr
				}
				hook.mu.Unlock()

				flushDone := make(chan error, 1)
				go func() {
					flushDone <- wb.flushInode(ctx, attr0.Ino)
				}()
				<-committed
				hook.mu.Lock()
				hook.onWriteSegments = nil
				hook.mu.Unlock()

				// Truncate via Open(O_TRUNC) or sync Create(O_TRUNC|O_SYNC) while the flush
				// reply is delayed. Backend moves to rev > staleRev, size 0.
				if tc.viaCreate {
					_, cf, cerr := wb.Create(ctx, inofs.RootIno, "stale-flush.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC))
					if cerr != nil {
						unblock()
						t.Fatalf("sync Create(O_TRUNC|O_SYNC): %v", cerr)
					}
					_ = cf.Release(ctx)
				} else {
					tf, oerr := wb.Open(ctx, attr0.Ino, uint32(os.O_RDWR|os.O_TRUNC))
					if oerr != nil {
						unblock()
						t.Fatalf("Open(O_TRUNC): %v", oerr)
					}
					_ = tf.Release(ctx)
					if !tc.pendingData {
						// Clear buf.hasTruncate so flushLockedBuf enters its !buf.hasPendingFlush() branch.
						wb.mu.Lock()
						if b := wb.inodes[realIno]; b != nil {
							b.hasTruncate = false
						}
						wb.mu.Unlock()
					}
				}
				backendAfterTrunc, err := hook.mem.GetAttr(ctx, realIno)
				if err != nil {
					unblock()
					t.Fatalf("backend GetAttr: %v", err)
				}
				if backendAfterTrunc.Size != 0 || backendAfterTrunc.Revision <= staleRev {
					unblock()
					t.Fatalf("backend after trunc = (rev=%d, size=%d), want rev>%d size=0",
						backendAfterTrunc.Revision, backendAfterTrunc.Size, staleRev)
				}

				// Now release the delayed flush reply (staleRev, size 4).
				unblock()
				if err := <-flushDone; err != nil {
					t.Fatalf("delayed flush: %v", err)
				}

				// Cached openAttr must NEVER be overwritten with stale (staleRev, size 4).
				ga, err := wb.GetAttr(ctx, attr0.Ino)
				if err != nil {
					t.Fatalf("GetAttr after delayed flush: %v", err)
				}
				if ga.Size != 0 || ga.Revision != backendAfterTrunc.Revision {
					t.Fatalf("GetAttr after delayed flush = (rev=%d, size=%d), want (rev=%d, size=0)",
						ga.Revision, ga.Size, backendAfterTrunc.Revision)
				}

				// Next write + WAL stage must record the current post-truncate revision,
				// never staleRev, so crash recovery succeeds without ErrConflictRevision.
				if _, err := f.WriteAt(ctx, 0, []byte("xy")); err != nil {
					t.Fatalf("post-trunc write: %v", err)
				}
				if err := f.Fsync(ctx, false); err != nil {
					t.Fatalf("post-trunc fsync: %v", err)
				}
				wb.mu.Lock()
				buf := wb.inodes[realIno]
				var stageFile string
				if buf != nil {
					stageFile = buf.stageFile
				}
				wb.mu.Unlock()
				if stageFile == "" {
					t.Fatalf("expected WAL stage file after post-trunc Fsync")
				}
				rd, err := wb.stage.verifyAndOpen(stageFile)
				if err != nil {
					t.Fatalf("verifyAndOpen: %v", err)
				}
				rd.close()
				if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != backendAfterTrunc.Revision {
					t.Fatalf("WAL BaseRevision = %d (has=%v), want %d (staleRev was %d)",
						rd.meta.BaseRevision, rd.meta.hasBaseRevision(), backendAfterTrunc.Revision, staleRev)
				}

				// Simulate crash recovery on a fresh writeback instance against the same backend & cacheDir.
				wb2, err := New(hook.mem, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           true,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb2: %v", err)
				}
				t.Cleanup(func() { _ = wb2.Stop(ctx) })
				if err := wb2.Recover(ctx); err != nil {
					t.Fatalf("Recover after delayed flush + O_TRUNC failed: %v", err)
				}
				gotData := make([]byte, 2)
				n, rerr := hook.mem.ReadAt(ctx, realIno, 0, gotData)
				if rerr != nil || n != 2 || string(gotData) != "xy" {
					t.Fatalf("recovered payload = (%q, %d, %v), want xy", gotData[:n], n, rerr)
				}
			})
		}
	})

	t.Run("flush_paused_before_commit_invalidates_otrunc_captured_base_rev_for_recovery", func(t *testing.T) {
		for _, streaming := range []bool{false, true} {
			name := "flush_locked_buf"
			if streaming {
				name = "stream_flush_batch"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				hook := newToctouHookFS()
				cacheDir := t.TempDir()
				const chunk = 4096
				streamChunk := int64(-1)
				if streaming {
					streamChunk = chunk
				}
				wb, err := New(hook, Config{
					Policy:                 PolicyWriteBack,
					SyncMode:               SyncInteractive,
					Exclusive:              true,
					FlushInterval:          time.Hour,
					FlushDebounce:          time.Hour,
					StreamingChunkBytes:    streamChunk,
					StreamingMaxBatchBytes: chunk,
					CacheDir:               cacheDir,
					WriteCacheFreeRatio:    -1,
				})
				if err != nil {
					t.Fatalf("new wb: %v", err)
				}
				t.Cleanup(func() { _ = wb.Stop(ctx) })

				attr0, f, err := wb.Create(ctx, inofs.RootIno, "precommit-race.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("create: %v", err)
				}
				t.Cleanup(func() { _ = f.Release(ctx) })
				if _, err := f.WriteAt(ctx, 0, []byte("seed")); err != nil {
					t.Fatalf("seed write: %v", err)
				}
				if err := wb.Drain(ctx); err != nil {
					t.Fatalf("seed drain: %v", err)
				}
				realIno := resolveBackendIno(wb, attr0.Ino)

				// 1. Buffer data and pause WriteSegments BEFORE it applies on backend.
				if streaming {
					if _, err := f.WriteAt(ctx, 0, bytes.Repeat([]byte{'S'}, chunk+64)); err != nil {
						t.Fatalf("stream write: %v", err)
					}
				} else {
					if _, err := f.WriteAt(ctx, 0, []byte("abcd")); err != nil {
						t.Fatalf("write abcd: %v", err)
					}
				}
				entered := make(chan struct{})
				release := make(chan struct{})
				var enterOnce, relOnce sync.Once
				unblock := func() { relOnce.Do(func() { close(release) }) }
				t.Cleanup(unblock)
				hook.mu.Lock()
				hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					if ino == realIno {
						enterOnce.Do(func() {
							close(entered)
							<-release
						})
					}
					return base()
				}
				hook.mu.Unlock()

				wb.mu.Lock()
				buf := wb.inodes[realIno]
				wb.mu.Unlock()
				flushDone := make(chan error, 1)
				go func() {
					if streaming {
						if lerr := buf.flushMu.lock(ctx, 5*time.Second); lerr != nil {
							flushDone <- lerr
							return
						}
						defer buf.flushMu.unlock()
						wb.streamFlushBatch(ctx, realIno, buf, chunk)
						flushDone <- nil
					} else {
						flushDone <- wb.flushInode(ctx, attr0.Ino)
					}
				}()
				<-entered
				hook.mu.Lock()
				hook.onWriteSegments = nil
				hook.mu.Unlock()

				// 2. Complete Open(O_TRUNC) while WriteSegments has NOT yet applied on backend.
				//    Open(O_TRUNC) moves backend to rev R_trunc and captures baseRevision=R_trunc.
				tf, err := wb.Open(ctx, attr0.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				if err != nil {
					unblock()
					t.Fatalf("Open(O_TRUNC): %v", err)
				}
				_ = tf.Release(ctx)
				truncAttr, err := hook.mem.GetAttr(ctx, realIno)
				if err != nil {
					unblock()
					t.Fatalf("backend GetAttr after O_TRUNC: %v", err)
				}
				if _, err := f.WriteAt(ctx, 0, []byte("xy")); err != nil {
					unblock()
					t.Fatalf("post-trunc write: %v", err)
				}

				// 3. Resume the paused WriteSegments; backend advances to rev > R_trunc.
				unblock()
				if err := <-flushDone; err != nil {
					t.Fatalf("paused flush: %v", err)
				}
				backendNow, err := hook.mem.GetAttr(ctx, realIno)
				if err != nil {
					t.Fatalf("backend GetAttr after resumed flush: %v", err)
				}
				if backendNow.Revision <= truncAttr.Revision {
					t.Fatalf("expected resumed WriteSegments to advance backend rev past %d, got %d",
						truncAttr.Revision, backendNow.Revision)
				}

				// 4. Interactive Fsync must refetch current backend rev (NOT retain R_trunc)
				//    so the WAL carries BaseRevision == backendNow.Revision and Recover succeeds.
				if err := f.Fsync(ctx, false); err != nil {
					t.Fatalf("interactive Fsync: %v", err)
				}
				wb.mu.Lock()
				var stageFile string
				if cur := wb.inodes[realIno]; cur != nil {
					stageFile = cur.stageFile
				}
				wb.mu.Unlock()
				if stageFile == "" {
					t.Fatalf("expected WAL stage file after interactive Fsync")
				}
				rd, err := wb.stage.verifyAndOpen(stageFile)
				if err != nil {
					t.Fatalf("verifyAndOpen: %v", err)
				}
				rd.close()
				if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != backendNow.Revision {
					t.Fatalf("WAL BaseRevision = %d (has=%v), want %d (superseded truncRev=%d)",
						rd.meta.BaseRevision, rd.meta.hasBaseRevision(), backendNow.Revision, truncAttr.Revision)
				}

				wb2, err := New(hook.mem, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           true,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb2: %v", err)
				}
				t.Cleanup(func() { _ = wb2.Stop(ctx) })
				if err := wb2.Recover(ctx); err != nil {
					t.Fatalf("Recover after superseded O_TRUNC base revision failed: %v", err)
				}
				gotData := make([]byte, 2)
				n, rerr := hook.mem.ReadAt(ctx, realIno, 0, gotData)
				if rerr != nil || n != 2 || string(gotData) != "xy" {
					t.Fatalf("recovered payload = (%q, %d, %v), want xy", gotData[:n], n, rerr)
				}
			})
		}
	})

	t.Run("delayed_streaming_publishers_cannot_overwrite_after_open_otrunc", func(t *testing.T) {
		t.Run("streaming_write_publisher", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			const chunk = 4096
			wb, err := New(hook, Config{
				Policy:                 PolicyWriteBack,
				SyncMode:               SyncInteractive,
				Exclusive:              true,
				FlushInterval:          time.Hour,
				FlushDebounce:          time.Hour,
				StreamingChunkBytes:    chunk,
				StreamingMaxBatchBytes: chunk,
				CacheDir:               t.TempDir(),
				WriteCacheFreeRatio:    -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attr0, f, err := wb.Create(ctx, inofs.RootIno, "stream-write.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = f.Release(ctx) })
			if _, err := f.WriteAt(ctx, 0, []byte("init")); err != nil {
				t.Fatalf("init write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("init drain: %v", err)
			}
			realIno := resolveBackendIno(wb, attr0.Ino)

			// Write 1 full chunk + tail so streaming upload runs while dirty tail remains.
			if _, err := f.WriteAt(ctx, 0, bytes.Repeat([]byte{'S'}, chunk+64)); err != nil {
				t.Fatalf("chunk write: %v", err)
			}
			wb.mu.Lock()
			buf := wb.inodes[realIno]
			wb.mu.Unlock()
			if buf == nil {
				t.Fatalf("expected active inodeBuf")
			}

			committed := make(chan struct{})
			release := make(chan struct{})
			var commitOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var staleRev int64
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, werr := base()
				if ino == realIno && werr == nil {
					commitOnce.Do(func() {
						staleRev = a.Revision
						close(committed)
						<-release
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			streamDone := make(chan struct{})
			go func() {
				defer close(streamDone)
				if err := buf.flushMu.lock(ctx, 5*time.Second); err != nil {
					return
				}
				defer buf.flushMu.unlock()
				wb.streamFlushBatch(ctx, realIno, buf, chunk)
			}()
			<-committed
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.mu.Unlock()

			tf, err := wb.Open(ctx, attr0.Ino, uint32(os.O_RDWR|os.O_TRUNC))
			if err != nil {
				unblock()
				t.Fatalf("Open(O_TRUNC): %v", err)
			}
			_ = tf.Release(ctx)
			backendAfterTrunc, err := hook.mem.GetAttr(ctx, realIno)
			if err != nil {
				unblock()
				t.Fatalf("backend GetAttr: %v", err)
			}

			unblock()
			<-streamDone

			ga, err := wb.GetAttr(ctx, attr0.Ino)
			if err != nil {
				t.Fatalf("GetAttr after delayed stream write: %v", err)
			}
			if ga.Size != 0 || ga.Revision != backendAfterTrunc.Revision || ga.Revision == staleRev {
				t.Fatalf("GetAttr after delayed stream write = (rev=%d, size=%d), want (rev=%d, size=0)",
					ga.Revision, ga.Size, backendAfterTrunc.Revision)
			}
			wb.mu.Lock()
			if cur := wb.inodes[realIno]; cur != nil && cur.hasBaseRevision && cur.baseRevision <= staleRev {
				wb.mu.Unlock()
				t.Fatalf("buf.baseRevision regressed to stale %d (want > %d)", cur.baseRevision, staleRev)
			}
			wb.mu.Unlock()
		})

		t.Run("streaming_truncate_publisher", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			const chunk = 4096
			wb, err := New(hook, Config{
				Policy:                 PolicyWriteBack,
				SyncMode:               SyncInteractive,
				Exclusive:              true,
				FlushInterval:          time.Hour,
				FlushDebounce:          time.Hour,
				StreamingChunkBytes:    chunk,
				StreamingMaxBatchBytes: chunk,
				CacheDir:               t.TempDir(),
				WriteCacheFreeRatio:    -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attr0, f, err := wb.Create(ctx, inofs.RootIno, "stream-trunc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = f.Release(ctx) })
			if _, err := f.WriteAt(ctx, 0, bytes.Repeat([]byte{'A'}, 100)); err != nil {
				t.Fatalf("init write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("init drain: %v", err)
			}
			realIno := resolveBackendIno(wb, attr0.Ino)

			// Buffered truncate to 50 sets buf.hasTruncate=true, truncateFloor=50.
			sz50 := int64(50)
			if _, err := wb.SetAttr(ctx, attr0.Ino, inofs.SetAttrRequest{Size: &sz50}); err != nil {
				t.Fatalf("buffered SetAttr(Size=50): %v", err)
			}
			wb.mu.Lock()
			buf := wb.inodes[realIno]
			wb.mu.Unlock()
			if buf == nil {
				t.Fatalf("expected active inodeBuf")
			}

			committed := make(chan struct{})
			release := make(chan struct{})
			var commitOnce, relOnce sync.Once
			unblock := func() { relOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var staleRev int64
			hook.mu.Lock()
			hook.onSetAttr = func(_ context.Context, ino uint64, req inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, serr := base()
				if ino == realIno && serr == nil && req.Size != nil && *req.Size == 50 {
					commitOnce.Do(func() {
						staleRev = a.Revision
						close(committed)
						<-release
					})
				}
				return a, serr
			}
			hook.mu.Unlock()

			streamDone := make(chan struct{})
			go func() {
				defer close(streamDone)
				if err := buf.flushMu.lock(ctx, 5*time.Second); err != nil {
					return
				}
				defer buf.flushMu.unlock()
				wb.streamFlushBatch(ctx, realIno, buf, chunk)
			}()
			<-committed
			hook.mu.Lock()
			hook.onSetAttr = nil
			hook.mu.Unlock()

			// Truncate to 0 via Open(O_TRUNC) while streamFlushBatch's SetAttr(50) reply is delayed.
			tf, err := wb.Open(ctx, attr0.Ino, uint32(os.O_RDWR|os.O_TRUNC))
			if err != nil {
				unblock()
				t.Fatalf("Open(O_TRUNC): %v", err)
			}
			_ = tf.Release(ctx)
			backendAfterTrunc, err := hook.mem.GetAttr(ctx, realIno)
			if err != nil {
				unblock()
				t.Fatalf("backend GetAttr: %v", err)
			}

			unblock()
			<-streamDone

			finalBackend, err := hook.mem.GetAttr(ctx, realIno)
			if err != nil {
				t.Fatalf("final backend GetAttr: %v", err)
			}
			ga, err := wb.GetAttr(ctx, attr0.Ino)
			if err != nil {
				t.Fatalf("GetAttr after delayed stream trunc: %v", err)
			}
			if ga.Size != 0 || ga.Revision != finalBackend.Revision || ga.Revision < backendAfterTrunc.Revision || ga.Revision == staleRev {
				t.Fatalf("GetAttr after delayed stream trunc = (rev=%d, size=%d), want (rev=%d>=%d, size=0, staleRev=%d)",
					ga.Revision, ga.Size, finalBackend.Revision, backendAfterTrunc.Revision, staleRev)
			}
			wb.mu.Lock()
			if cur := wb.inodes[realIno]; cur != nil && cur.hasBaseRevision && cur.baseRevision <= staleRev {
				wb.mu.Unlock()
				t.Fatalf("buf.baseRevision regressed to stale %d (want > %d)", cur.baseRevision, staleRev)
			}
			wb.mu.Unlock()
		})
	})

	t.Run("out_of_order_concurrent_setattr_replies_do_not_install_superseded_attr", func(t *testing.T) {
		// Covers both direct SetAttr branches:
		// 1) non-size direct branch (PolicyCloseSync + ExpectedRevision / non-coalesced SetAttr)
		// 2) size direct branch (PolicyCloseSync + SetAttr(Size))
		t.Run("non_size_direct_branch", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			wb, err := New(hook, Config{
				Policy:              PolicyCloseSync,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attr0, f, err := wb.Create(ctx, inofs.RootIno, "ooo-mode.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = f.Release(ctx) })
			if err := f.Flush(ctx); err != nil {
				t.Fatalf("flush: %v", err)
			}
			realIno := resolveBackendIno(wb, attr0.Ino)

			// Use ExpectedRevision to force both SetAttr calls onto the direct non-size branch
			// (non-size without ExpectedRevision coalesces in Exclusive mode).
			modeA := uint32(0o600)
			modeB := uint32(0o640)
			aApplied := make(chan struct{})
			releaseA := make(chan struct{})
			var aOnce, relOnce sync.Once
			unblockA := func() { relOnce.Do(func() { close(releaseA) }) }
			t.Cleanup(unblockA)

			hook.mu.Lock()
			hook.onSetAttr = func(_ context.Context, ino uint64, req inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				if ino == realIno && req.Mode != nil && *req.Mode == modeA {
					// Apply A on backend (strip ExpectedRevision so memfs applies both A then B),
					// then pause A's reply until B has both applied AND returned!
					reqNoCAS := req
					reqNoCAS.ExpectedRevision = 0
					a, serr := hook.mem.SetAttr(ctx, ino, reqNoCAS)
					aOnce.Do(func() {
						close(aApplied)
						<-releaseA
					})
					return a, serr
				}
				if ino == realIno && req.Mode != nil && *req.Mode == modeB {
					reqNoCAS := req
					reqNoCAS.ExpectedRevision = 0
					return hook.mem.SetAttr(ctx, ino, reqNoCAS)
				}
				return base()
			}
			hook.mu.Unlock()

			doneA := make(chan error, 1)
			go func() {
				_, serr := wb.SetAttr(ctx, attr0.Ino, inofs.SetAttrRequest{Mode: &modeA, ExpectedRevision: 1})
				doneA <- serr
			}()
			<-aApplied

			// B applies AFTER A and returns BEFORE A returns.
			if _, err := wb.SetAttr(ctx, attr0.Ino, inofs.SetAttrRequest{Mode: &modeB, ExpectedRevision: 1}); err != nil {
				unblockA()
				t.Fatalf("SetAttr B: %v", err)
			}
			unblockA()
			if err := <-doneA; err != nil {
				t.Fatalf("SetAttr A: %v", err)
			}

			ga, err := wb.GetAttr(ctx, attr0.Ino)
			if err != nil {
				t.Fatalf("GetAttr after out-of-order SetAttr: %v", err)
			}
			if ga.Mode&0o777 != modeB {
				t.Fatalf("GetAttr mode = %#o, want %#o (superseded A=%#o leaked into openAttr)",
					ga.Mode&0o777, modeB, modeA)
			}
		})

		t.Run("size_direct_branch", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			wb, err := New(hook, Config{
				Policy:              PolicyCloseSync,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				StreamingChunkBytes: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attr0, f, err := wb.Create(ctx, inofs.RootIno, "ooo-size.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = f.Release(ctx) })
			if err := f.Flush(ctx); err != nil {
				t.Fatalf("flush: %v", err)
			}
			realIno := resolveBackendIno(wb, attr0.Ino)

			sizeA := int64(11)
			sizeB := int64(22)
			aApplied := make(chan struct{})
			releaseA := make(chan struct{})
			var aOnce, relOnce sync.Once
			unblockA := func() { relOnce.Do(func() { close(releaseA) }) }
			t.Cleanup(unblockA)

			hook.mu.Lock()
			hook.onSetAttr = func(_ context.Context, ino uint64, req inofs.SetAttrRequest, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, serr := base()
				if ino == realIno && serr == nil && req.Size != nil && *req.Size == sizeA {
					aOnce.Do(func() {
						close(aApplied)
						<-releaseA
					})
				}
				return a, serr
			}
			hook.mu.Unlock()

			doneA := make(chan error, 1)
			go func() {
				_, serr := wb.SetAttr(ctx, attr0.Ino, inofs.SetAttrRequest{Size: &sizeA})
				doneA <- serr
			}()
			<-aApplied

			if _, err := wb.SetAttr(ctx, attr0.Ino, inofs.SetAttrRequest{Size: &sizeB}); err != nil {
				unblockA()
				t.Fatalf("SetAttr B: %v", err)
			}
			unblockA()
			if err := <-doneA; err != nil {
				t.Fatalf("SetAttr A: %v", err)
			}

			ga, err := wb.GetAttr(ctx, attr0.Ino)
			if err != nil {
				t.Fatalf("GetAttr after out-of-order SetAttr(Size): %v", err)
			}
			if ga.Size != sizeB {
				t.Fatalf("GetAttr size = %d, want %d (superseded A=%d leaked into openAttr)",
					ga.Size, sizeB, sizeA)
			}
		})
	})

	t.Run("shared_mount_unrelated_namespace_mut_preserves_wal_base_revision_and_detects_peer_conflict", func(t *testing.T) {
		for _, mode := range []struct {
			name      string
			streaming bool
		}{
			{name: "flush_locked_buf", streaming: false},
			{name: "stream_flush_batch", streaming: true},
		} {
			for _, mutKind := range []string{"unrelated_rename", "unrelated_sync_unlink", "unrelated_create_otrunc"} {
				t.Run(mode.name+"/"+mutKind, func(t *testing.T) {
					ctx := context.Background()
					hook := newToctouHookFS()
					cacheDir := t.TempDir()
					const chunk = 4096
					streamChunk := int64(-1)
					if mode.streaming {
						streamChunk = chunk
					}
					wb, err := New(hook, Config{
						Policy:                 PolicyWriteBack,
						SyncMode:               SyncInteractive,
						Exclusive:              false, // shared mount: peer writes must be detected via WAL CAS
						FlushInterval:          time.Hour,
						FlushDebounce:          time.Hour,
						StreamingChunkBytes:    streamChunk,
						StreamingMaxBatchBytes: chunk,
						CacheDir:               cacheDir,
						WriteCacheFreeRatio:    -1,
					})
					if err != nil {
						t.Fatalf("new wb: %v", err)
					}
					t.Cleanup(func() { _ = wb.Stop(ctx) })

					// Create target inode A and unrelated inode B.
					attrA, fA, err := wb.Create(ctx, inofs.RootIno, "target.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("create target: %v", err)
					}
					t.Cleanup(func() { _ = fA.Release(ctx) })
					if _, err := fA.WriteAt(ctx, 0, []byte("seed-target")); err != nil {
						t.Fatalf("seed target: %v", err)
					}
					_, fB, err := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("create other: %v", err)
					}
					if _, err := fB.WriteAt(ctx, 0, []byte("seed-other")); err != nil {
						_ = fB.Release(ctx)
						t.Fatalf("seed other: %v", err)
					}
					_ = fB.Release(ctx)
					if err := wb.Drain(ctx); err != nil {
						t.Fatalf("seed drain: %v", err)
					}
					realA := resolveBackendIno(wb, attrA.Ino)

					// 1. Buffer W1 on A and start a flush whose WriteSegments commits
					//    revision N on the backend and then delays its reply.
					if mode.streaming {
						if _, err := fA.WriteAt(ctx, 0, bytes.Repeat([]byte{'1'}, chunk)); err != nil {
							t.Fatalf("write W1 stream: %v", err)
						}
					} else {
						if _, err := fA.WriteAt(ctx, 0, []byte("W1-commit")); err != nil {
							t.Fatalf("write W1: %v", err)
						}
					}

					committed := make(chan struct{})
					release := make(chan struct{})
					var commitOnce, relOnce sync.Once
					unblock := func() { relOnce.Do(func() { close(release) }) }
					t.Cleanup(unblock)
					var committedRev int64
					hook.mu.Lock()
					hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
						a, werr := base()
						if ino == realA && werr == nil {
							commitOnce.Do(func() {
								committedRev = a.Revision
								close(committed)
								<-release
							})
						}
						return a, werr
					}
					hook.mu.Unlock()

					wb.mu.Lock()
					bufA := wb.inodes[realA]
					wb.mu.Unlock()
					flushDone := make(chan error, 1)
					go func() {
						if mode.streaming {
							if lerr := bufA.flushMu.lock(ctx, 5*time.Second); lerr != nil {
								flushDone <- lerr
								return
							}
							defer bufA.flushMu.unlock()
							wb.streamFlushBatch(ctx, realA, bufA, chunk)
							flushDone <- nil
						} else {
							flushDone <- wb.flushInode(ctx, attrA.Ino)
						}
					}()
					<-committed
					hook.mu.Lock()
					hook.onWriteSegments = nil
					hook.mu.Unlock()

					// 2. While A's flush reply is delayed, append another local write W2
					//    on A (kept pending in buf.intervals) and mutate unrelated inode B.
					if _, err := fA.WriteAt(ctx, 0, []byte("LOCAL-W2")); err != nil {
						unblock()
						t.Fatalf("write W2: %v", err)
					}
					switch mutKind {
					case "unrelated_rename":
						if err := wb.Rename(ctx, inofs.RootIno, "other.bin", inofs.RootIno, "other-moved.bin", 0); err != nil {
							unblock()
							t.Fatalf("unrelated Rename: %v", err)
						}
					case "unrelated_sync_unlink":
						if err := wb.Unlink(ctx, inofs.RootIno, "other.bin"); err != nil {
							unblock()
							t.Fatalf("unrelated Unlink: %v", err)
						}
					case "unrelated_create_otrunc":
						_, cf, cerr := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC))
						if cerr != nil {
							unblock()
							t.Fatalf("unrelated Create(O_TRUNC): %v", cerr)
						}
						_ = cf.Release(ctx)
					}

					peerPayload := []byte("PEER-WIN")
					if mode.streaming {
						// For streaming, apply the peer edit BEFORE releasing the delayed
						// reply so streamFlushBatch's immediate post-commit WAL refresh
						// also sees peer revision N+1 on backend and must NOT adopt it.
						if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
							unblock()
							t.Fatalf("peer write before stream reply: %v", err)
						}
					}

					// 3. Release the delayed flush reply for A. The unrelated mutation on B
					//    must NOT have cleared A's attributable revision N.
					unblock()
					if err := <-flushDone; err != nil {
						t.Fatalf("delayed flush: %v", err)
					}
					wb.mu.Lock()
					curBuf := wb.inodes[realA]
					gotHasBase := curBuf != nil && curBuf.hasBaseRevision
					gotBaseRev := int64(0)
					if curBuf != nil {
						gotBaseRev = curBuf.baseRevision
					}
					wb.mu.Unlock()
					if !gotHasBase || gotBaseRev != committedRev {
						t.Fatalf("buf baseRevision after unrelated %s = (%v, %d), want (true, %d)",
							mutKind, gotHasBase, gotBaseRev, committedRev)
					}

					if !mode.streaming {
						// Peer writes overlapping bytes at revision N+1 before the next WAL Fsync.
						if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
							t.Fatalf("peer write: %v", err)
						}
					}
					peerAttr, err := hook.mem.GetAttr(ctx, realA)
					if err != nil {
						t.Fatalf("peer GetAttr: %v", err)
					}
					if peerAttr.Revision <= committedRev {
						t.Fatalf("peer revision = %d, want > committedRev %d", peerAttr.Revision, committedRev)
					}

					// 4. Local WAL Fsync must keep BaseRevision == N (never refetch N+1).
					if err := fA.Fsync(ctx, false); err != nil {
						t.Fatalf("interactive Fsync: %v", err)
					}
					wb.mu.Lock()
					stageFile := ""
					if cur := wb.inodes[realA]; cur != nil {
						stageFile = cur.stageFile
					}
					wb.mu.Unlock()
					if stageFile == "" {
						t.Fatalf("expected WAL stage file after interactive Fsync")
					}
					rd, err := wb.stage.verifyAndOpen(stageFile)
					if err != nil {
						t.Fatalf("verifyAndOpen: %v", err)
					}
					rd.close()
					if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != committedRev {
						t.Fatalf("WAL BaseRevision = %d (has=%v), want committedRev %d (peerRev=%d)",
							rd.meta.BaseRevision, rd.meta.hasBaseRevision(), committedRev, peerAttr.Revision)
					}

					// 5. Simulate crash + recovery: strict CAS must detect the peer edit
					//    at N+1 instead of silently overwriting it.
					wb2, err := New(hook.mem, Config{
						Policy:              PolicyWriteBack,
						SyncMode:            SyncInteractive,
						Exclusive:           false,
						FlushInterval:       time.Hour,
						FlushDebounce:       time.Hour,
						StreamingChunkBytes: -1,
						CacheDir:            cacheDir,
						WriteCacheFreeRatio: -1,
					})
					if err != nil {
						t.Fatalf("new wb2: %v", err)
					}
					t.Cleanup(func() { _ = wb2.Stop(ctx) })
					recErr := wb2.Recover(ctx)
					if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
						t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
					}
					if wb2.StagedCount() != 1 {
						t.Fatalf("WAL should stay preserved on conflict, staged=%d", wb2.StagedCount())
					}
					gotData := make([]byte, len(peerPayload))
					n, rerr := hook.mem.ReadAt(ctx, realA, 0, gotData)
					if rerr != nil || n != len(peerPayload) || !bytes.Equal(gotData, peerPayload) {
						t.Fatalf("backend payload after conflict = (%q, %d, %v), want peer edit %q preserved",
							gotData[:n], n, rerr, peerPayload)
					}
				})
			}
		}
	})

	t.Run("shared_mount_same_inode_otrunc_preserves_wal_base_when_older_flush_returns", func(t *testing.T) {
		for _, mode := range []struct {
			name      string
			streaming bool
		}{
			{name: "flush_locked_buf", streaming: false},
			{name: "stream_flush_batch", streaming: true},
		} {
			t.Run(mode.name+"/older_flush_reply_after_otrunc_and_peer_write", func(t *testing.T) {
				ctx := context.Background()
				hook := newToctouHookFS()
				cacheDir := t.TempDir()
				const chunk = 4096
				streamChunk := int64(-1)
				if mode.streaming {
					streamChunk = chunk
				}
				wb, err := New(hook, Config{
					Policy:                 PolicyWriteBack,
					SyncMode:               SyncInteractive,
					Exclusive:              false,
					FlushInterval:          time.Hour,
					FlushDebounce:          time.Hour,
					StreamingChunkBytes:    streamChunk,
					StreamingMaxBatchBytes: chunk,
					CacheDir:               cacheDir,
					WriteCacheFreeRatio:    -1,
				})
				if err != nil {
					t.Fatalf("new wb: %v", err)
				}
				t.Cleanup(func() { _ = wb.Stop(ctx) })

				attrA, fA, err := wb.Create(ctx, inofs.RootIno, "same-inode.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("create: %v", err)
				}
				t.Cleanup(func() { _ = fA.Release(ctx) })
				if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
					t.Fatalf("seed write: %v", err)
				}
				if err := wb.Drain(ctx); err != nil {
					t.Fatalf("seed drain: %v", err)
				}
				realA := resolveBackendIno(wb, attrA.Ino)

				// 1. Buffer W1 and pause its WriteSegments reply AFTER committing rev N.
				if mode.streaming {
					if _, err := fA.WriteAt(ctx, 0, bytes.Repeat([]byte{'1'}, chunk)); err != nil {
						t.Fatalf("write W1 stream: %v", err)
					}
				} else {
					if _, err := fA.WriteAt(ctx, 0, []byte("W1-old")); err != nil {
						t.Fatalf("write W1: %v", err)
					}
				}
				committed := make(chan struct{})
				release := make(chan struct{})
				var commitOnce, relOnce sync.Once
				unblock := func() { relOnce.Do(func() { close(release) }) }
				t.Cleanup(unblock)
				var oldFlushRev int64
				hook.mu.Lock()
				hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					a, werr := base()
					if ino == realA && werr == nil {
						commitOnce.Do(func() {
							oldFlushRev = a.Revision
							close(committed)
							<-release
						})
					}
					return a, werr
				}
				hook.mu.Unlock()

				wb.mu.Lock()
				bufA := wb.inodes[realA]
				wb.mu.Unlock()
				flushDone := make(chan error, 1)
				go func() {
					if mode.streaming {
						if lerr := bufA.flushMu.lock(ctx, 5*time.Second); lerr != nil {
							flushDone <- lerr
							return
						}
						defer bufA.flushMu.unlock()
						wb.streamFlushBatch(ctx, realA, bufA, chunk)
						flushDone <- nil
					} else {
						flushDone <- wb.flushInode(ctx, attrA.Ino)
					}
				}()
				<-committed
				hook.mu.Lock()
				hook.onWriteSegments = nil
				hook.mu.Unlock()

				// 2. Open(O_TRUNC) on the SAME inode commits rev N+1 and captures baseRevision=N+1,
				//    then buffers a new local write against rev N+1.
				tf, err := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				if err != nil {
					unblock()
					t.Fatalf("Open(O_TRUNC): %v", err)
				}
				t.Cleanup(func() { _ = tf.Release(ctx) })
				truncAttr, err := hook.mem.GetAttr(ctx, realA)
				if err != nil {
					unblock()
					t.Fatalf("backend GetAttr after O_TRUNC: %v", err)
				}
				if truncAttr.Revision <= oldFlushRev {
					unblock()
					t.Fatalf("truncAttr.Revision = %d, want > oldFlushRev %d", truncAttr.Revision, oldFlushRev)
				}
				if _, err := tf.WriteAt(ctx, 0, []byte("LOCAL-NEW")); err != nil {
					unblock()
					t.Fatalf("post-trunc write: %v", err)
				}

				// 3. Peer writes overlapping bytes on the backend at rev N+2 BEFORE the
				//    delayed older flush reply returns.
				peerPayload := []byte("PEER-DATA-N+2")
				if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
					unblock()
					t.Fatalf("peer write: %v", err)
				}
				peerAttr, err := hook.mem.GetAttr(ctx, realA)
				if err != nil {
					unblock()
					t.Fatalf("peer GetAttr: %v", err)
				}
				if peerAttr.Revision <= truncAttr.Revision {
					unblock()
					t.Fatalf("peerAttr.Revision = %d, want > truncAttr.Revision %d", peerAttr.Revision, truncAttr.Revision)
				}

				// 4. Release the delayed older flush reply (rev N < N+1). Because
				//    oldFlushRev < buf.baseRevision (N+1), the verified N+1 base must
				//    be preserved instead of cleared.
				unblock()
				if err := <-flushDone; err != nil {
					t.Fatalf("delayed flush: %v", err)
				}
				wb.mu.Lock()
				curBuf := wb.inodes[realA]
				gotHasBase := curBuf != nil && curBuf.hasBaseRevision
				gotBaseRev := int64(0)
				if curBuf != nil {
					gotBaseRev = curBuf.baseRevision
				}
				wb.mu.Unlock()
				if !gotHasBase || gotBaseRev != truncAttr.Revision {
					t.Fatalf("buf baseRevision after older flush reply = (%v, %d), want (true, %d) (old=%d, peer=%d)",
						gotHasBase, gotBaseRev, truncAttr.Revision, oldFlushRev, peerAttr.Revision)
				}

				// 5. Interactive Fsync must stage WAL with BaseRevision == N+1 (never N+2).
				if err := tf.Fsync(ctx, false); err != nil {
					t.Fatalf("interactive Fsync: %v", err)
				}
				wb.mu.Lock()
				stageFile := ""
				if cur := wb.inodes[realA]; cur != nil {
					stageFile = cur.stageFile
				}
				wb.mu.Unlock()
				if stageFile == "" {
					t.Fatalf("expected WAL stage file after interactive Fsync")
				}
				rd, err := wb.stage.verifyAndOpen(stageFile)
				if err != nil {
					t.Fatalf("verifyAndOpen: %v", err)
				}
				rd.close()
				if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != truncAttr.Revision {
					t.Fatalf("WAL BaseRevision = %d (has=%v), want truncAttr.Revision %d (peerRev=%d)",
						rd.meta.BaseRevision, rd.meta.hasBaseRevision(), truncAttr.Revision, peerAttr.Revision)
				}

				// 6. Crash recovery strict CAS must detect conflict against rev N+2
				//    and leave the peer's data intact.
				wb2, err := New(hook.mem, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           false,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb2: %v", err)
				}
				t.Cleanup(func() { _ = wb2.Stop(ctx) })
				recErr := wb2.Recover(ctx)
				if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
					t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
				}
				if wb2.StagedCount() != 1 {
					t.Fatalf("WAL should stay preserved on conflict, staged=%d", wb2.StagedCount())
				}
				gotData := make([]byte, len(peerPayload))
				n, rerr := hook.mem.ReadAt(ctx, realA, 0, gotData)
				if rerr != nil || n != len(peerPayload) || !bytes.Equal(gotData, peerPayload) {
					t.Fatalf("backend payload after conflict = (%q, %d, %v), want peer edit %q preserved",
						gotData[:n], n, rerr, peerPayload)
				}
			})
		}

		// Also verify the complementary shared-mount case: when a paused non-CAS
		// flush commits AFTER Open(O_TRUNC), the shared mount cannot prove no peer
		// wrote between O_TRUNC and that flush, so it fails closed on interactive
		// Fsync rather than advancing buf.baseRevision and preserves peer edits.
		t.Run("paused_flush_commits_after_otrunc_fails_closed_and_preserves_peer_edit", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "post-otrunc-peer.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			if _, err := fA.WriteAt(ctx, 0, []byte("W1-paused")); err != nil {
				t.Fatalf("write W1: %v", err)
			}
			beforeCommit := make(chan struct{})
			allowCommit := make(chan struct{})
			afterCommit := make(chan struct{})
			allowReply := make(chan struct{})
			var bOnce, aOnce, acOnce, arOnce sync.Once
			unblockAll := func() {
				acOnce.Do(func() { close(allowCommit) })
				arOnce.Do(func() { close(allowReply) })
			}
			t.Cleanup(unblockAll)
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				if ino == realA {
					bOnce.Do(func() {
						close(beforeCommit)
						<-allowCommit
					})
				}
				a, werr := base()
				if ino == realA && werr == nil {
					aOnce.Do(func() {
						close(afterCommit)
						<-allowReply
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, attrA.Ino)
			}()
			<-beforeCommit

			// Open(O_TRUNC) commits rev N+1 and buffers local write W2.
			tf, err := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
			if err != nil {
				unblockAll()
				t.Fatalf("Open(O_TRUNC): %v", err)
			}
			t.Cleanup(func() { _ = tf.Release(ctx) })
			if _, err := tf.WriteAt(ctx, 0, []byte("LOCAL-W2")); err != nil {
				unblockAll()
				t.Fatalf("post-trunc write: %v", err)
			}

			// Let paused flush commit AFTER O_TRUNC at rev N+2, pausing before its reply returns.
			acOnce.Do(func() { close(allowCommit) })
			<-afterCommit
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.mu.Unlock()

			// Peer writes overlapping bytes at rev N+3 before the flush reply returns.
			peerPayload := []byte("PEER-DATA-N+3")
			if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
				unblockAll()
				t.Fatalf("peer write: %v", err)
			}
			arOnce.Do(func() { close(allowReply) })
			if err := <-flushDone; err != nil {
				t.Fatalf("late flush: %v", err)
			}

			wb.mu.Lock()
			curBuf := wb.inodes[realA]
			gotHas := curBuf != nil && curBuf.hasBaseRevision
			gotUntrusted := curBuf != nil && curBuf.baseRevUntrusted
			wb.mu.Unlock()
			if gotHas || !gotUntrusted {
				t.Fatalf("buf base state = (has=%v, untrusted=%v), want (false, true)", gotHas, gotUntrusted)
			}
			if err := tf.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync = %v, want ErrStale (fail closed)", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged count = %d, want 0", wb.StagedCount())
			}

			wb2, err := New(hook.mem, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb2: %v", err)
			}
			t.Cleanup(func() { _ = wb2.Stop(ctx) })
			if err := wb2.Recover(ctx); err != nil {
				t.Fatalf("Recover err = %v, want nil", err)
			}
			gotData := make([]byte, len(peerPayload))
			n, rerr := hook.mem.ReadAt(ctx, realA, 0, gotData)
			if rerr != nil || n != len(peerPayload) || !bytes.Equal(gotData, peerPayload) {
				t.Fatalf("backend payload = (%q, %d, %v), want peer edit %q preserved",
					gotData[:n], n, rerr, peerPayload)
			}
		})
	})

	t.Run("ambiguous_failed_create_otrunc_fails_closed_and_scopes_exclusive_lookup", func(t *testing.T) {
		t.Run("shared_same_inode_lost_reply_fails_closed_and_preserves_peer_edit", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "lost-reply-trunc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			// 1. Flush commits rev 3 on backend and delays its reply.
			if _, err := fA.WriteAt(ctx, 0, []byte("W1-old")); err != nil {
				t.Fatalf("write W1: %v", err)
			}
			committed := make(chan struct{})
			release := make(chan struct{})
			var cOnce, rOnce sync.Once
			unblock := func() { rOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var oldRev int64
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, werr := base()
				if ino == realA && werr == nil {
					cOnce.Do(func() {
						oldRev = a.Revision
						close(committed)
						<-release
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, attrA.Ino)
			}()
			<-committed
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.onAfterCreateErr = func(_ context.Context, _ uint64, name string, _ uint32, _ inofs.Attr) error {
				if name == "lost-reply-trunc.bin" {
					return errors.New("simulated lost reply after server truncate")
				}
				return nil
			}
			hook.mu.Unlock()

			// 2. Non-deferred Create(O_TRUNC|O_SYNC) truncates on server (rev 4), then returns an ambiguous error.
			if _, cf, cerr := wb.Create(ctx, inofs.RootIno, "lost-reply-trunc.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC)); cerr == nil {
				_ = cf.Release(ctx)
				unblock()
				t.Fatalf("expected simulated lost-reply error from Create(O_TRUNC|O_SYNC)")
			}
			hook.mu.Lock()
			hook.onAfterCreateErr = nil
			hook.mu.Unlock()

			postTruncAttr, err := hook.mem.GetAttr(ctx, realA)
			if err != nil {
				unblock()
				t.Fatalf("backend GetAttr: %v", err)
			}
			if postTruncAttr.Revision <= oldRev || postTruncAttr.Size != 0 {
				unblock()
				t.Fatalf("post-trunc backend = (rev=%d, size=%d), want rev>%d size=0",
					postTruncAttr.Revision, postTruncAttr.Size, oldRev)
			}

			// 3. Peer writes after the truncation (rev 5). Local handle buffers "xy"
			//    and delayed flush reply (rev 3) returns: neither may install oldRev
			//    nor adopt the peer's rev 5.
			peerPayload := []byte("PEER-POST-TRUNC")
			if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
				unblock()
				t.Fatalf("peer write: %v", err)
			}
			if _, err := fA.WriteAt(ctx, 0, []byte("xy")); err != nil {
				unblock()
				t.Fatalf("post-trunc write: %v", err)
			}
			unblock()
			if err := <-flushDone; err != nil {
				t.Fatalf("delayed flush: %v", err)
			}

			wb.mu.Lock()
			curBuf := wb.inodes[realA]
			gotHas := curBuf != nil && curBuf.hasBaseRevision
			gotUntrusted := curBuf != nil && curBuf.baseRevUntrusted
			wb.mu.Unlock()
			if gotHas || !gotUntrusted {
				t.Fatalf("buf base state after lost-reply Create(O_TRUNC) = (has=%v, untrusted=%v), want (false, true)",
					gotHas, gotUntrusted)
			}

			// 4. Interactive Fsync MUST fail closed (ErrStale) instead of adopting
			//    the peer's revision via GetAttr, so Recover preserves peerPayload.
			if err := fA.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync err = %v, want ErrStale (fail closed)", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged WAL count = %d, want 0 after fail-closed Fsync", wb.StagedCount())
			}

			wb2, err := New(hook.mem, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb2: %v", err)
			}
			t.Cleanup(func() { _ = wb2.Stop(ctx) })
			if err := wb2.Recover(ctx); err != nil {
				t.Fatalf("Recover with no untrusted WAL failed: %v", err)
			}
			got := make([]byte, len(peerPayload))
			n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
			if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
				t.Fatalf("backend payload after fail-closed recovery = (%q, %d, %v), want peer %q preserved",
					got[:n], n, rerr, peerPayload)
			}
		})

		t.Run("shared_peer_rename_before_error_handler_still_fences_original_inode", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "rename-target.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			if _, err := fA.WriteAt(ctx, 0, []byte("W1-old")); err != nil {
				t.Fatalf("write W1: %v", err)
			}
			committed := make(chan struct{})
			release := make(chan struct{})
			var cOnce, rOnce sync.Once
			unblock := func() { rOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, werr := base()
				if ino == realA && werr == nil {
					cOnce.Do(func() {
						close(committed)
						<-release
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, attrA.Ino)
			}()
			<-committed
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.onAfterCreateErr = func(c context.Context, parent uint64, name string, _ uint32, _ inofs.Attr) error {
				if name == "rename-target.bin" {
					// Peer renames the truncated inode before the error handler runs;
					// any post-failure Lookup("rename-target.bin") would get ErrNotFound.
					if rerr := hook.mem.Rename(c, parent, name, parent, "moved-by-peer.bin", 0); rerr != nil {
						return fmt.Errorf("peer rename failed: %w", rerr)
					}
					return errors.New("simulated lost reply after server truncate and peer rename")
				}
				return nil
			}
			hook.mu.Unlock()

			if _, cf, cerr := wb.Create(ctx, inofs.RootIno, "rename-target.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC)); cerr == nil {
				_ = cf.Release(ctx)
				unblock()
				t.Fatalf("expected simulated lost-reply error")
			}
			hook.mu.Lock()
			hook.onAfterCreateErr = nil
			hook.mu.Unlock()

			peerPayload := []byte("PEER-MOVED-EDIT")
			if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
				unblock()
				t.Fatalf("peer write: %v", err)
			}
			if _, err := fA.WriteAt(ctx, 0, []byte("local")); err != nil {
				unblock()
				t.Fatalf("local write: %v", err)
			}
			unblock()
			if err := <-flushDone; err != nil {
				t.Fatalf("delayed flush: %v", err)
			}

			wb.mu.Lock()
			curBuf := wb.inodes[realA]
			gotHas := curBuf != nil && curBuf.hasBaseRevision
			gotUntrusted := curBuf != nil && curBuf.baseRevUntrusted
			wb.mu.Unlock()
			if gotHas || !gotUntrusted {
				t.Fatalf("renamed target buf base = (has=%v, untrusted=%v), want (false, true)", gotHas, gotUntrusted)
			}
			if err := fA.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync after peer rename = %v, want ErrStale", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged count = %d, want 0", wb.StagedCount())
			}
			got := make([]byte, len(peerPayload))
			n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
			if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
				t.Fatalf("backend payload = (%q, %d, %v), want peer %q preserved", got[:n], n, rerr, peerPayload)
			}
		})

		t.Run("shared_peer_replacement_before_error_handler_fails_closed_for_both_inodes", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "replace-a.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create A: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seedA")); err != nil {
				t.Fatalf("seedA: %v", err)
			}
			attrB, fB, err := wb.Create(ctx, inofs.RootIno, "replace-b.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create B: %v", err)
			}
			t.Cleanup(func() { _ = fB.Release(ctx) })
			if _, err := fB.WriteAt(ctx, 0, []byte("seedB")); err != nil {
				t.Fatalf("seedB: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)
			realB := resolveBackendIno(wb, attrB.Ino)

			// Buffer local dirty data on B, and hold a delayed flush on A.
			if _, err := fB.WriteAt(ctx, 0, []byte("LOCAL-B")); err != nil {
				t.Fatalf("write B: %v", err)
			}
			if _, err := fA.WriteAt(ctx, 0, []byte("W1-A")); err != nil {
				t.Fatalf("write A: %v", err)
			}
			committed := make(chan struct{})
			release := make(chan struct{})
			var cOnce, rOnce sync.Once
			unblock := func() { rOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, werr := base()
				if ino == realA && werr == nil {
					cOnce.Do(func() {
						close(committed)
						<-release
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, attrA.Ino)
			}()
			<-committed
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.onAfterCreateErr = func(c context.Context, parent uint64, name string, _ uint32, _ inofs.Attr) error {
				if name == "replace-a.bin" {
					// Peer replaces "replace-a.bin" with inode B before the error handler runs.
					if rerr := hook.mem.Rename(c, parent, "replace-a.bin", parent, "replace-a-old.bin", 0); rerr != nil {
						return fmt.Errorf("peer move A failed: %w", rerr)
					}
					if rerr := hook.mem.Rename(c, parent, "replace-b.bin", parent, "replace-a.bin", 0); rerr != nil {
						return fmt.Errorf("peer replace with B failed: %w", rerr)
					}
					return errors.New("simulated lost reply after server truncate and peer replacement")
				}
				return nil
			}
			hook.mu.Unlock()

			if _, cf, cerr := wb.Create(ctx, inofs.RootIno, "replace-a.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC)); cerr == nil {
				_ = cf.Release(ctx)
				unblock()
				t.Fatalf("expected simulated lost-reply error")
			}
			hook.mu.Lock()
			hook.onAfterCreateErr = nil
			hook.mu.Unlock()

			peerA := []byte("PEER-A-DATA")
			peerB := []byte("PEER-B-DATA")
			if _, err := hook.mem.WriteAt(ctx, realA, 0, peerA); err != nil {
				unblock()
				t.Fatalf("peer write A: %v", err)
			}
			if _, err := hook.mem.WriteAt(ctx, realB, 0, peerB); err != nil {
				unblock()
				t.Fatalf("peer write B: %v", err)
			}
			if _, err := fA.WriteAt(ctx, 0, []byte("LOCAL-A2")); err != nil {
				unblock()
				t.Fatalf("local write A2: %v", err)
			}
			unblock()
			if err := <-flushDone; err != nil {
				t.Fatalf("delayed flush A: %v", err)
			}

			// Both A (original truncated inode) and B (replacement inode) must fail closed:
			// A cannot install its delayed flush rev, and B cannot adopt peerB's rev.
			if err := fA.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync A = %v, want ErrStale", err)
			}
			if err := fB.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync B = %v, want ErrStale", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged count = %d, want 0", wb.StagedCount())
			}

			gotA := make([]byte, len(peerA))
			if n, rerr := hook.mem.ReadAt(ctx, realA, 0, gotA); rerr != nil || n != len(peerA) || !bytes.Equal(gotA, peerA) {
				t.Fatalf("backend A = (%q, %d, %v), want %q", gotA[:n], n, rerr, peerA)
			}
			gotB := make([]byte, len(peerB))
			if n, rerr := hook.mem.ReadAt(ctx, realB, 0, gotB); rerr != nil || n != len(peerB) || !bytes.Equal(gotB, peerB) {
				t.Fatalf("backend B = (%q, %d, %v), want %q", gotB[:n], n, rerr, peerB)
			}
		})

		t.Run("shared_unrelated_dirty_inode_fails_closed_and_preserves_peer_edit", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "target.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create target: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seedA")); err != nil {
				t.Fatalf("seedA: %v", err)
			}
			_, fB, err := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create other: %v", err)
			}
			if _, err := fB.WriteAt(ctx, 0, []byte("seedB")); err != nil {
				_ = fB.Release(ctx)
				t.Fatalf("seedB: %v", err)
			}
			_ = fB.Release(ctx)
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			if _, err := fA.WriteAt(ctx, 0, []byte("W1-A")); err != nil {
				t.Fatalf("write W1: %v", err)
			}
			committed := make(chan struct{})
			release := make(chan struct{})
			var cOnce, rOnce sync.Once
			unblock := func() { rOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, werr := base()
				if ino == realA && werr == nil {
					cOnce.Do(func() {
						close(committed)
						<-release
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, attrA.Ino)
			}()
			<-committed
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.onAfterCreateErr = func(_ context.Context, _ uint64, name string, _ uint32, _ inofs.Attr) error {
				if name == "other.bin" {
					return errors.New("simulated lost reply on unrelated file")
				}
				return nil
			}
			hook.mu.Unlock()

			if _, err := fA.WriteAt(ctx, 0, []byte("LOCAL-A2")); err != nil {
				unblock()
				t.Fatalf("write A2: %v", err)
			}
			if _, cf, cerr := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC)); cerr == nil {
				_ = cf.Release(ctx)
				unblock()
				t.Fatalf("expected simulated lost-reply error on other.bin")
			}
			hook.mu.Lock()
			hook.onAfterCreateErr = nil
			hook.mu.Unlock()

			unblock()
			if err := <-flushDone; err != nil {
				t.Fatalf("delayed flush A: %v", err)
			}

			peerPayload := []byte("PEER-WIN")
			if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
				t.Fatalf("peer write A: %v", err)
			}
			if err := fA.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync A = %v, want ErrStale (fail closed without adopting peer rev)", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged count = %d, want 0", wb.StagedCount())
			}

			wb2, err := New(hook.mem, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb2: %v", err)
			}
			t.Cleanup(func() { _ = wb2.Stop(ctx) })
			if err := wb2.Recover(ctx); err != nil {
				t.Fatalf("Recover err = %v, want nil", err)
			}
			got := make([]byte, len(peerPayload))
			n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
			if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
				t.Fatalf("backend payload = (%q, %d, %v), want peer %q preserved", got[:n], n, rerr, peerPayload)
			}
		})

		t.Run("exclusive_default_zero_timeout_lookup_fences_only_target_preserving_unrelated_inode", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:                  PolicyWriteBack,
				SyncMode:                SyncInteractive,
				Exclusive:               true,
				RemoteCommitWaitTimeout: 0, // default unbounded wait: lookupCtx must still have a positive deadline
				FlushInterval:           time.Hour,
				FlushDebounce:           time.Hour,
				StreamingChunkBytes:     -1,
				CacheDir:                cacheDir,
				WriteCacheFreeRatio:     -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "target.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create target: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seedA")); err != nil {
				t.Fatalf("seedA: %v", err)
			}
			attrB, fB, err := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create other: %v", err)
			}
			t.Cleanup(func() { _ = fB.Release(ctx) })
			if _, err := fB.WriteAt(ctx, 0, []byte("seedB")); err != nil {
				t.Fatalf("seedB: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)
			realB := resolveBackendIno(wb, attrB.Ino)

			if _, err := fB.WriteAt(ctx, 0, []byte("LOCAL-B")); err != nil {
				t.Fatalf("write B: %v", err)
			}
			if _, err := fA.WriteAt(ctx, 0, []byte("W1-A")); err != nil {
				t.Fatalf("write W1: %v", err)
			}
			committed := make(chan struct{})
			release := make(chan struct{})
			var cOnce, rOnce sync.Once
			unblock := func() { rOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var revA int64
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, werr := base()
				if ino == realA && werr == nil {
					cOnce.Do(func() {
						revA = a.Revision
						close(committed)
						<-release
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, attrA.Ino)
			}()
			<-committed
			var lookupSawValidDeadline atomic.Bool
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.onLookup = func(lctx context.Context, _ uint64, name string, _ int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				// Enforce context expiration exactly like remote.V2MetaLookup.
				if err := lctx.Err(); err != nil {
					return inofs.Attr{}, err
				}
				if name == "other.bin" {
					if dl, ok := lctx.Deadline(); ok && time.Until(dl) > 0 {
						lookupSawValidDeadline.Store(true)
					}
				}
				return base()
			}
			hook.onAfterCreateErr = func(_ context.Context, _ uint64, name string, _ uint32, _ inofs.Attr) error {
				if name == "other.bin" {
					return errors.New("simulated lost reply on other.bin")
				}
				return nil
			}
			hook.mu.Unlock()

			if _, err := fA.WriteAt(ctx, 0, []byte("LOCAL-A2")); err != nil {
				unblock()
				t.Fatalf("write A2: %v", err)
			}
			if _, cf, cerr := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC)); cerr == nil {
				_ = cf.Release(ctx)
				unblock()
				t.Fatalf("expected simulated lost-reply error on other.bin")
			}
			hook.mu.Lock()
			hook.onAfterCreateErr = nil
			hook.onLookup = nil
			hook.mu.Unlock()

			if !lookupSawValidDeadline.Load() {
				unblock()
				t.Fatalf("fence Lookup did not receive a non-expired positive deadline under default RemoteCommitWaitTimeout=0")
			}

			unblock()
			if err := <-flushDone; err != nil {
				t.Fatalf("delayed flush A: %v", err)
			}

			// Target B was fenced and must fail closed.
			wb.mu.Lock()
			bUntrusted := wb.inodes[realB] != nil && wb.inodes[realB].baseRevUntrusted && !wb.inodes[realB].hasBaseRevision
			wb.mu.Unlock()
			if !bUntrusted {
				t.Fatalf("target B should be invalidated after ambiguous Create(O_TRUNC)")
			}
			if err := fB.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("target B Fsync = %v, want ErrStale", err)
			}

			// Unrelated target A kept its trusted WAL base revision revA and stages cleanly.
			if err := fA.Fsync(ctx, false); err != nil {
				t.Fatalf("unrelated target A Fsync = %v, want nil", err)
			}
			wb.mu.Lock()
			stageFileA := ""
			if cur := wb.inodes[realA]; cur != nil {
				stageFileA = cur.stageFile
			}
			wb.mu.Unlock()
			rd, err := wb.stage.verifyAndOpen(stageFileA)
			if err != nil {
				t.Fatalf("verifyAndOpen A: %v", err)
			}
			rd.close()
			if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != revA {
				t.Fatalf("unrelated target A WAL BaseRevision = %d (has=%v), want revA %d",
					rd.meta.BaseRevision, rd.meta.hasBaseRevision(), revA)
			}
		})

		t.Run("exclusive_lookup_error_double_fault_fails_closed", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "target.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create target: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seedA")); err != nil {
				t.Fatalf("seedA: %v", err)
			}
			_, fB, err := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create other: %v", err)
			}
			if _, err := fB.WriteAt(ctx, 0, []byte("seedB")); err != nil {
				_ = fB.Release(ctx)
				t.Fatalf("seedB: %v", err)
			}
			_ = fB.Release(ctx)
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			if _, err := fA.WriteAt(ctx, 0, []byte("LOCAL-A")); err != nil {
				t.Fatalf("write A: %v", err)
			}
			hook.mu.Lock()
			hook.onAfterCreateErr = func(_ context.Context, _ uint64, name string, _ uint32, _ inofs.Attr) error {
				if name == "other.bin" {
					return errors.New("simulated lost create reply")
				}
				return nil
			}
			hook.onLookup = func(_ context.Context, _ uint64, name string, _ int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				if name == "other.bin" {
					return inofs.Attr{}, errors.New("simulated lookup failure")
				}
				return base()
			}
			hook.mu.Unlock()

			if _, cf, cerr := wb.Create(ctx, inofs.RootIno, "other.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_SYNC)); cerr == nil {
				_ = cf.Release(ctx)
				t.Fatalf("expected simulated lost-reply error")
			}
			hook.mu.Lock()
			hook.onAfterCreateErr = nil
			hook.onLookup = nil
			hook.mu.Unlock()

			peerPayload := []byte("EXTERNAL-EDIT")
			if _, err := hook.mem.WriteAt(ctx, realA, 0, peerPayload); err != nil {
				t.Fatalf("external edit: %v", err)
			}
			if err := fA.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync after double-fault fallback = %v, want ErrStale", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged count = %d, want 0", wb.StagedCount())
			}
		})
	})

	t.Run("noop_direct_copy_and_fallocate_with_overlapping_flush_preserves_flush_rev_and_detects_peer_conflict", func(t *testing.T) {
		for _, opKind := range []string{"copy_eof_clean", "fallocate_keep_size"} {
			for _, mode := range []struct {
				name      string
				streaming bool
			}{
				{name: "flush_locked_buf", streaming: false},
				{name: "stream_flush_batch", streaming: true},
			} {
				t.Run(opKind+"/"+mode.name, func(t *testing.T) {
					ctx := context.Background()
					hook := newToctouHookFS()
					cacheDir := t.TempDir()
					const chunk = 4096
					streamChunk := int64(-1)
					if mode.streaming {
						streamChunk = chunk
					}
					wb, err := New(hook, Config{
						Policy:                 PolicyWriteBack,
						SyncMode:               SyncInteractive,
						Exclusive:              false,
						FlushInterval:          time.Hour,
						FlushDebounce:          time.Hour,
						StreamingChunkBytes:    streamChunk,
						StreamingMaxBatchBytes: chunk,
						CacheDir:               cacheDir,
						WriteCacheFreeRatio:    -1,
					})
					if err != nil {
						t.Fatalf("new wb: %v", err)
					}
					t.Cleanup(func() { _ = wb.Stop(ctx) })

					srcAttr, fSrc, err := wb.Create(ctx, inofs.RootIno, "src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("create src: %v", err)
					}
					if _, err := fSrc.WriteAt(ctx, 0, []byte("abcd")); err != nil {
						_ = fSrc.Release(ctx)
						t.Fatalf("write src: %v", err)
					}
					_ = fSrc.Release(ctx)

					dstAttr, fDst, err := wb.Create(ctx, inofs.RootIno, "dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("create dst: %v", err)
					}
					t.Cleanup(func() { _ = fDst.Release(ctx) })
					if _, err := fDst.WriteAt(ctx, 0, []byte("seed!")); err != nil {
						t.Fatalf("write dst: %v", err)
					}
					if err := wb.Drain(ctx); err != nil {
						t.Fatalf("seed drain: %v", err)
					}
					realDst := resolveBackendIno(wb, dstAttr.Ino)

					// 1. Start no-op CopyFileRange(EOF) or Fallocate(FallocKeepSize) on clean dst and hold its reply.
					opEntered := make(chan struct{})
					opRelease := make(chan struct{})
					var opEnterOnce, opRelOnce sync.Once
					unblockOp := func() { opRelOnce.Do(func() { close(opRelease) }) }
					t.Cleanup(unblockOp)

					hook.mu.Lock()
					if opKind == "copy_eof_clean" {
						hook.onCopyFileRange = func(_ context.Context, _ uint64, _ int64, dstIno uint64, _ int64, _ int64, base func() (int64, error)) (int64, error) {
							n, cerr := base()
							if dstIno == realDst {
								opEnterOnce.Do(func() {
									close(opEntered)
									<-opRelease
								})
							}
							return n, cerr
						}
					} else {
						hook.onFallocate = func(_ context.Context, ino uint64, _, _ int64, _ uint32, base func() error) error {
							ferr := base()
							if ino == realDst {
								opEnterOnce.Do(func() {
									close(opEntered)
									<-opRelease
								})
							}
							return ferr
						}
					}
					hook.mu.Unlock()

					opDone := make(chan error, 1)
					go func() {
						if opKind == "copy_eof_clean" {
							n, cerr := wb.CopyFileRange(ctx, srcAttr.Ino, 4, dstAttr.Ino, 0, 4)
							if cerr == nil && n != 0 {
								cerr = fmt.Errorf("expected 0 copied bytes at EOF, got %d", n)
							}
							opDone <- cerr
						} else {
							opDone <- wb.Fallocate(ctx, dstAttr.Ino, 0, 4, inofs.FallocKeepSize)
						}
					}()
					<-opEntered
					hook.mu.Lock()
					hook.onCopyFileRange = nil
					hook.onFallocate = nil
					hook.mu.Unlock()

					// 2. While the no-op token is active, buffer W1 against R, start flush (commits R+1),
					//    buffer W2 before flush reply is processed, and finish the flush WHILE the token is STILL active.
					if mode.streaming {
						if _, err := fDst.WriteAt(ctx, 0, bytes.Repeat([]byte{'A'}, chunk)); err != nil {
							unblockOp()
							t.Fatalf("write W1 stream: %v", err)
						}
					} else {
						if _, err := fDst.WriteAt(ctx, 0, []byte("W1-bg")); err != nil {
							unblockOp()
							t.Fatalf("write W1: %v", err)
						}
					}

					flushCommitted := make(chan struct{})
					flushRelease := make(chan struct{})
					var fcOnce, frOnce sync.Once
					unblockFlush := func() { frOnce.Do(func() { close(flushRelease) }) }
					t.Cleanup(unblockFlush)
					var flushRev int64
					hook.mu.Lock()
					hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
						a, werr := base()
						if ino == realDst && werr == nil {
							fcOnce.Do(func() {
								flushRev = a.Revision
								close(flushCommitted)
								<-flushRelease
							})
						}
						return a, werr
					}
					hook.mu.Unlock()

					wb.mu.Lock()
					bufDst := wb.inodes[realDst]
					wb.mu.Unlock()
					flushDone := make(chan error, 1)
					go func() {
						if mode.streaming {
							if lerr := bufDst.flushMu.lock(ctx, 5*time.Second); lerr != nil {
								flushDone <- lerr
								return
							}
							defer bufDst.flushMu.unlock()
							wb.streamFlushBatch(ctx, realDst, bufDst, chunk)
							flushDone <- nil
						} else {
							flushDone <- wb.flushInode(ctx, dstAttr.Ino)
						}
					}()
					<-flushCommitted
					hook.mu.Lock()
					hook.onWriteSegments = nil
					hook.mu.Unlock()

					// Buffer W2 so buf remains dirty after the flush completes.
					if _, err := fDst.WriteAt(ctx, 0, []byte("W2-rem")); err != nil {
						unblockFlush()
						unblockOp()
						t.Fatalf("write W2: %v", err)
					}

					// Let flush reply complete WHILE the copy/fallocate token is STILL active!
					unblockFlush()
					if err := <-flushDone; err != nil {
						unblockOp()
						t.Fatalf("overlapping flush: %v", err)
					}

					// 3. Peer writes R+2 while the no-op token is still active, then the no-op op completes.
					peerPayload := []byte("PEER-R+2-EDIT")
					if _, err := hook.mem.WriteAt(ctx, realDst, 0, peerPayload); err != nil {
						unblockOp()
						t.Fatalf("peer write: %v", err)
					}

					unblockOp()
					if err := <-opDone; err != nil {
						t.Fatalf("no-op %s: %v", opKind, err)
					}

					// Destination must retain flushRev (R+1), NOT cleared or refreshed to R+2.
					wb.mu.Lock()
					curBuf := wb.inodes[realDst]
					gotHas := curBuf != nil && curBuf.hasBaseRevision
					gotRev := int64(0)
					if curBuf != nil {
						gotRev = curBuf.baseRevision
					}
					wb.mu.Unlock()
					if !gotHas || gotRev != flushRev || flushRev == 0 {
						t.Fatalf("buf baseRevision after overlapping flush + no-op %s = (%v, %d), want (true, %d)",
							opKind, gotHas, gotRev, flushRev)
					}

					if err := fDst.Fsync(ctx, false); err != nil {
						t.Fatalf("interactive Fsync: %v", err)
					}
					wb.mu.Lock()
					stageFile := ""
					if cur := wb.inodes[realDst]; cur != nil {
						stageFile = cur.stageFile
					}
					wb.mu.Unlock()
					rd, err := wb.stage.verifyAndOpen(stageFile)
					if err != nil {
						t.Fatalf("verifyAndOpen: %v", err)
					}
					rd.close()
					if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != flushRev {
						t.Fatalf("WAL BaseRevision = %d (has=%v), want flushRev %d",
							rd.meta.BaseRevision, rd.meta.hasBaseRevision(), flushRev)
					}

					wb2, err := New(hook.mem, Config{
						Policy:              PolicyWriteBack,
						SyncMode:            SyncInteractive,
						Exclusive:           false,
						FlushInterval:       time.Hour,
						FlushDebounce:       time.Hour,
						StreamingChunkBytes: -1,
						CacheDir:            cacheDir,
						WriteCacheFreeRatio: -1,
					})
					if err != nil {
						t.Fatalf("new wb2: %v", err)
					}
					t.Cleanup(func() { _ = wb2.Stop(ctx) })
					recErr := wb2.Recover(ctx)
					if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
						t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
					}
					got := make([]byte, len(peerPayload))
					n, rerr := hook.mem.ReadAt(ctx, realDst, 0, got)
					if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
						t.Fatalf("backend payload = (%q, %d, %v), want peer %q preserved",
							got[:n], n, rerr, peerPayload)
					}
				})
			}
		}

		t.Run("mutating_copy_with_overlapping_flush_fails_closed_and_preserves_peer_edit", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			srcAttr, fSrc, err := wb.Create(ctx, inofs.RootIno, "src-mut.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create src: %v", err)
			}
			if _, err := fSrc.WriteAt(ctx, 0, []byte("COPY")); err != nil {
				_ = fSrc.Release(ctx)
				t.Fatalf("write src: %v", err)
			}
			_ = fSrc.Release(ctx)

			dstAttr, fDst, err := wb.Create(ctx, inofs.RootIno, "dst-mut.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create dst: %v", err)
			}
			t.Cleanup(func() { _ = fDst.Release(ctx) })
			if _, err := fDst.WriteAt(ctx, 0, []byte("seed!")); err != nil {
				t.Fatalf("write dst: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realDst := resolveBackendIno(wb, dstAttr.Ino)

			opEntered := make(chan struct{})
			opRelease := make(chan struct{})
			var opEnterOnce, opRelOnce sync.Once
			unblockOp := func() { opRelOnce.Do(func() { close(opRelease) }) }
			t.Cleanup(unblockOp)

			hook.mu.Lock()
			hook.onCopyFileRange = func(_ context.Context, _ uint64, _ int64, dstIno uint64, _ int64, _ int64, base func() (int64, error)) (int64, error) {
				n, cerr := base()
				if dstIno == realDst {
					opEnterOnce.Do(func() {
						close(opEntered)
						<-opRelease
					})
				}
				return n, cerr
			}
			hook.mu.Unlock()

			opDone := make(chan error, 1)
			go func() {
				n, cerr := wb.CopyFileRange(ctx, srcAttr.Ino, 0, dstAttr.Ino, 0, 4)
				if cerr == nil && n != 4 {
					cerr = fmt.Errorf("expected 4 copied bytes, got %d", n)
				}
				opDone <- cerr
			}()
			<-opEntered
			hook.mu.Lock()
			hook.onCopyFileRange = nil
			hook.mu.Unlock()

			if _, err := fDst.WriteAt(ctx, 0, []byte("W1-bg")); err != nil {
				unblockOp()
				t.Fatalf("write W1: %v", err)
			}
			flushCommitted := make(chan struct{})
			flushRelease := make(chan struct{})
			var fcOnce, frOnce sync.Once
			unblockFlush := func() { frOnce.Do(func() { close(flushRelease) }) }
			t.Cleanup(unblockFlush)
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				a, werr := base()
				if ino == realDst && werr == nil {
					fcOnce.Do(func() {
						close(flushCommitted)
						<-flushRelease
					})
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, dstAttr.Ino)
			}()
			<-flushCommitted
			hook.mu.Lock()
			hook.onWriteSegments = nil
			hook.mu.Unlock()

			if _, err := fDst.WriteAt(ctx, 0, []byte("W2-rem")); err != nil {
				unblockFlush()
				unblockOp()
				t.Fatalf("write W2: %v", err)
			}
			unblockFlush()
			if err := <-flushDone; err != nil {
				unblockOp()
				t.Fatalf("overlapping flush: %v", err)
			}

			peerPayload := []byte("PEER-MUT-COPY")
			if _, err := hook.mem.WriteAt(ctx, realDst, 0, peerPayload); err != nil {
				unblockOp()
				t.Fatalf("peer write: %v", err)
			}
			unblockOp()
			if err := <-opDone; err != nil {
				t.Fatalf("mutating copy: %v", err)
			}

			// Mutating copy must invalidate the base so Fsync fails closed instead of adopting peer's rev.
			if err := fDst.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync after mutating copy = %v, want ErrStale", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged count = %d, want 0", wb.StagedCount())
			}
			got := make([]byte, len(peerPayload))
			n, rerr := hook.mem.ReadAt(ctx, realDst, 0, got)
			if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
				t.Fatalf("backend payload = (%q, %d, %v), want peer %q preserved",
					got[:n], n, rerr, peerPayload)
			}
		})
	})

	t.Run("noop_direct_copy_and_fallocate_preserve_trusted_wal_base_and_detect_peer_conflict", func(t *testing.T) {
		for _, opKind := range []string{"copy_eof_clean", "fallocate_keep_size", "fallocate_within_size"} {
			t.Run(opKind, func(t *testing.T) {
				ctx := context.Background()
				hook := newToctouHookFS()
				cacheDir := t.TempDir()
				wb, err := New(hook, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           false,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb: %v", err)
				}
				t.Cleanup(func() { _ = wb.Stop(ctx) })

				srcAttr, fSrc, err := wb.Create(ctx, inofs.RootIno, "src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("create src: %v", err)
				}
				if _, err := fSrc.WriteAt(ctx, 0, []byte("abcd")); err != nil {
					_ = fSrc.Release(ctx)
					t.Fatalf("write src: %v", err)
				}
				_ = fSrc.Release(ctx)

				dstAttr, fDst, err := wb.Create(ctx, inofs.RootIno, "dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("create dst: %v", err)
				}
				t.Cleanup(func() { _ = fDst.Release(ctx) })
				if _, err := fDst.WriteAt(ctx, 0, []byte("seed!")); err != nil {
					t.Fatalf("write dst: %v", err)
				}
				if err := wb.Drain(ctx); err != nil {
					t.Fatalf("seed drain: %v", err)
				}
				realDst := resolveBackendIno(wb, dstAttr.Ino)
				baseAttr, err := hook.mem.GetAttr(ctx, realDst)
				if err != nil {
					t.Fatalf("base GetAttr: %v", err)
				}

				entered := make(chan struct{})
				release := make(chan struct{})
				var enterOnce, relOnce sync.Once
				unblock := func() { relOnce.Do(func() { close(release) }) }
				t.Cleanup(unblock)

				hook.mu.Lock()
				if opKind == "copy_eof_clean" {
					hook.onCopyFileRange = func(_ context.Context, _ uint64, _ int64, dstIno uint64, _ int64, _ int64, base func() (int64, error)) (int64, error) {
						n, cerr := base()
						if dstIno == realDst {
							enterOnce.Do(func() {
								close(entered)
								<-release
							})
						}
						return n, cerr
					}
				} else {
					hook.onFallocate = func(_ context.Context, ino uint64, _, _ int64, _ uint32, base func() error) error {
						ferr := base()
						if ino == realDst {
							enterOnce.Do(func() {
								close(entered)
								<-release
							})
						}
						return ferr
					}
				}
				hook.mu.Unlock()

				opDone := make(chan error, 1)
				go func() {
					switch opKind {
					case "copy_eof_clean":
						n, cerr := wb.CopyFileRange(ctx, srcAttr.Ino, 4, dstAttr.Ino, 0, 4)
						if cerr == nil && n != 0 {
							cerr = fmt.Errorf("expected 0 copied bytes at EOF, got %d", n)
						}
						opDone <- cerr
					case "fallocate_keep_size":
						opDone <- wb.Fallocate(ctx, dstAttr.Ino, 0, 4, inofs.FallocKeepSize)
					case "fallocate_within_size":
						opDone <- wb.Fallocate(ctx, dstAttr.Ino, 0, 4, 0)
					}
				}()
				<-entered
				hook.mu.Lock()
				hook.onCopyFileRange = nil
				hook.onFallocate = nil
				hook.mu.Unlock()

				// Buffer LOCAL against trusted rev 2 while the no-op direct op is paused,
				// then let a peer commit PEER! at rev 3.
				if _, err := fDst.WriteAt(ctx, 0, []byte("LOCAL")); err != nil {
					unblock()
					t.Fatalf("write LOCAL: %v", err)
				}
				peerPayload := []byte("PEER!")
				if _, err := hook.mem.WriteAt(ctx, realDst, 0, peerPayload); err != nil {
					unblock()
					t.Fatalf("peer write: %v", err)
				}

				unblock()
				if err := <-opDone; err != nil {
					t.Fatalf("no-op %s: %v", opKind, err)
				}

				wb.mu.Lock()
				curBuf := wb.inodes[realDst]
				gotHasBase := curBuf != nil && curBuf.hasBaseRevision
				gotBaseRev := int64(0)
				if curBuf != nil {
					gotBaseRev = curBuf.baseRevision
				}
				wb.mu.Unlock()
				if !gotHasBase || gotBaseRev != baseAttr.Revision {
					t.Fatalf("buf baseRevision after no-op %s = (%v, %d), want (true, %d)",
						opKind, gotHasBase, gotBaseRev, baseAttr.Revision)
				}

				if err := fDst.Fsync(ctx, false); err != nil {
					t.Fatalf("interactive Fsync: %v", err)
				}
				wb2, err := New(hook.mem, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           false,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb2: %v", err)
				}
				t.Cleanup(func() { _ = wb2.Stop(ctx) })
				recErr := wb2.Recover(ctx)
				if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
					t.Fatalf("Recover err after no-op %s = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", opKind, recErr)
				}
				got := make([]byte, len(peerPayload))
				n, rerr := hook.mem.ReadAt(ctx, realDst, 0, got)
				if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
					t.Fatalf("backend payload after no-op %s = (%q, %d, %v), want peer %q preserved",
						opKind, got[:n], n, rerr, peerPayload)
				}
			})
		}
	})

	t.Run("shared_mount_open_otrunc_uses_truncate_receipt_and_detects_peer_write", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			viaCache        bool
			writeLocalAfter bool
		}{
			{name: "truncate_only", viaCache: false, writeLocalAfter: false},
			{name: "truncate_plus_local_write", viaCache: false, writeLocalAfter: true},
			{name: "via_cache_layer_truncate_plus_local_write", viaCache: true, writeLocalAfter: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				hook := newToctouHookFS()
				var inner inofs.Filesystem = hook
				if tc.viaCache {
					inner = cache.New(hook, cache.Config{Exclusive: false})
				}
				cacheDir := t.TempDir()
				wb, err := New(inner, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           false,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb: %v", err)
				}
				t.Cleanup(func() { _ = wb.Stop(ctx) })

				attrA, fA, err := wb.Create(ctx, inofs.RootIno, "open-trunc-peer.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("create: %v", err)
				}
				t.Cleanup(func() { _ = fA.Release(ctx) })
				if _, err := fA.WriteAt(ctx, 0, []byte("seed-data")); err != nil {
					t.Fatalf("seed write: %v", err)
				}
				if err := wb.Drain(ctx); err != nil {
					t.Fatalf("seed drain: %v", err)
				}
				realA := resolveBackendIno(wb, attrA.Ino)

				// Keep an existing dirty buffer on realA (at rev R).
				if _, err := fA.WriteAt(ctx, 0, []byte("buffered-local")); err != nil {
					t.Fatalf("buffer write: %v", err)
				}

				// Hook Open(O_TRUNC): let MemFS truncate at R+1 and populate OpenAttrReceipt,
				// then IMMEDIATELY let a peer write PEER-R+2 at R+2 before Open returns.
				peerPayload := []byte("PEER-R+2-DATA")
				var truncRev, peerRev int64
				hook.mu.Lock()
				getAttrBefore := hook.getAttrCalls[realA]
				hook.onOpen = func(octx context.Context, ino uint64, flags uint32, base func(context.Context) (inofs.File, error)) (inofs.File, error) {
					f, oerr := base(octx)
					if oerr == nil && ino == realA && int(flags)&os.O_TRUNC != 0 {
						tAttr, gerr := hook.mem.GetAttr(octx, realA)
						if gerr != nil {
							return nil, gerr
						}
						truncRev = tAttr.Revision
						if _, werr := hook.mem.WriteAt(octx, realA, 0, peerPayload); werr != nil {
							return nil, werr
						}
						pAttr, gerr := hook.mem.GetAttr(octx, realA)
						if gerr != nil {
							return nil, gerr
						}
						peerRev = pAttr.Revision
					}
					return f, oerr
				}
				hook.mu.Unlock()

				tf, err := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				hook.mu.Lock()
				hook.onOpen = nil
				getAttrAfter := hook.getAttrCalls[realA]
				hook.mu.Unlock()
				if err != nil {
					t.Fatalf("Open(O_TRUNC): %v", err)
				}
				t.Cleanup(func() { _ = tf.Release(ctx) })

				if getAttrAfter != getAttrBefore {
					t.Fatalf("Open(O_TRUNC) issued %d follow-up GetAttr RPCs, want 0 when OpenAttrReceipt is populated",
						getAttrAfter-getAttrBefore)
				}
				if truncRev <= 0 || peerRev <= truncRev {
					t.Fatalf("revisions = (trunc=%d, peer=%d), want 0 < trunc < peer", truncRev, peerRev)
				}

				wb.mu.Lock()
				curBuf := wb.inodes[realA]
				gotHas := curBuf != nil && curBuf.hasBaseRevision
				gotRev := int64(0)
				if curBuf != nil {
					gotRev = curBuf.baseRevision
				}
				wb.mu.Unlock()
				if !gotHas || gotRev != truncRev {
					t.Fatalf("buf baseRevision after Open(O_TRUNC) = (%v, %d), want (true, truncRev=%d) (peerRev=%d)",
						gotHas, gotRev, truncRev, peerRev)
				}

				if tc.writeLocalAfter {
					if _, err := tf.WriteAt(ctx, 0, []byte("xy")); err != nil {
						t.Fatalf("post-trunc write: %v", err)
					}
				}

				if err := tf.Fsync(ctx, false); err != nil {
					t.Fatalf("interactive Fsync: %v", err)
				}
				wb.mu.Lock()
				stageFile := ""
				if cur := wb.inodes[realA]; cur != nil {
					stageFile = cur.stageFile
				}
				wb.mu.Unlock()
				rd, err := wb.stage.verifyAndOpen(stageFile)
				if err != nil {
					t.Fatalf("verifyAndOpen: %v", err)
				}
				rd.close()
				if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != truncRev {
					t.Fatalf("WAL BaseRevision = %d (has=%v), want truncRev %d (peerRev=%d)",
						rd.meta.BaseRevision, rd.meta.hasBaseRevision(), truncRev, peerRev)
				}

				wb2, err := New(hook.mem, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           false,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb2: %v", err)
				}
				t.Cleanup(func() { _ = wb2.Stop(ctx) })
				recErr := wb2.Recover(ctx)
				if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
					t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
				}
				got := make([]byte, len(peerPayload))
				n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
				if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
					t.Fatalf("backend payload after conflict = (%q, %d, %v), want peer %q preserved (not truncated)",
						got[:n], n, rerr, peerPayload)
				}
			})
		}

		t.Run("without_receipt_fails_closed_on_peer_write", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "open-trunc-noreceipt.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			if _, err := fA.WriteAt(ctx, 0, []byte("buffered-local")); err != nil {
				t.Fatalf("buffer write: %v", err)
			}

			peerPayload := []byte("PEER-NO-RECEIPT")
			hook.mu.Lock()
			getAttrBefore := hook.getAttrCalls[realA]
			hook.onOpen = func(_ context.Context, ino uint64, flags uint32, base func(context.Context) (inofs.File, error)) (inofs.File, error) {
				// Strip OpenAttrReceipt to simulate a custom backend that does not report truncate Attr.
				f, oerr := base(context.Background())
				if oerr == nil && ino == realA && int(flags)&os.O_TRUNC != 0 {
					if _, werr := hook.mem.WriteAt(context.Background(), realA, 0, peerPayload); werr != nil {
						return nil, werr
					}
				}
				return f, oerr
			}
			hook.mu.Unlock()

			tf, err := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
			hook.mu.Lock()
			hook.onOpen = nil
			getAttrAfter := hook.getAttrCalls[realA]
			hook.mu.Unlock()
			if err != nil {
				t.Fatalf("Open(O_TRUNC): %v", err)
			}
			t.Cleanup(func() { _ = tf.Release(ctx) })

			if getAttrAfter != getAttrBefore {
				t.Fatalf("shared-mount Open(O_TRUNC) without receipt called GetAttr %d times, want 0 (fail closed)",
					getAttrAfter-getAttrBefore)
			}
			if _, err := tf.WriteAt(ctx, 0, []byte("xy")); err != nil {
				t.Fatalf("post-trunc write: %v", err)
			}
			if err := tf.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
				t.Fatalf("interactive Fsync = %v, want ErrStale (fail closed)", err)
			}
			if wb.StagedCount() != 0 {
				t.Fatalf("staged count = %d, want 0", wb.StagedCount())
			}
			got := make([]byte, len(peerPayload))
			n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
			if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
				t.Fatalf("backend payload = (%q, %d, %v), want peer %q preserved",
					got[:n], n, rerr, peerPayload)
			}
		})

		t.Run("clean_inode_concurrent_write_at_peer_rev_uses_trunc_rev", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "clean-open-race.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			peerPayload := []byte("PEER-CLEAN-RACE")
			truncDone := make(chan struct{})
			resumeOpen := make(chan struct{})
			var tdOnce, roOnce sync.Once
			unblock := func() { roOnce.Do(func() { close(resumeOpen) }) }
			t.Cleanup(unblock)
			var truncRev int64
			hook.mu.Lock()
			hook.onOpen = func(octx context.Context, ino uint64, flags uint32, base func(context.Context) (inofs.File, error)) (inofs.File, error) {
				f, oerr := base(octx)
				if oerr == nil && ino == realA && int(flags)&os.O_TRUNC != 0 {
					tdOnce.Do(func() {
						tAttr, _ := hook.mem.GetAttr(octx, realA)
						truncRev = tAttr.Revision
						_, _ = hook.mem.WriteAt(octx, realA, 0, peerPayload)
						close(truncDone)
						<-resumeOpen
					})
				}
				return f, oerr
			}
			hook.mu.Unlock()

			openRes := make(chan struct {
				f   inofs.File
				err error
			}, 1)
			go func() {
				f, oerr := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				openRes <- struct {
					f   inofs.File
					err error
				}{f, oerr}
			}()
			<-truncDone
			hook.mu.Lock()
			hook.onOpen = nil
			hook.mu.Unlock()

			// Concurrent WriteAt on clean inode creates buf capturing peer's R+2 while Open(O_TRUNC) is paused.
			if _, err := fA.WriteAt(ctx, 0, []byte("concurrent")); err != nil {
				unblock()
				t.Fatalf("concurrent WriteAt: %v", err)
			}
			unblock()
			res := <-openRes
			if res.err != nil {
				t.Fatalf("Open(O_TRUNC): %v", res.err)
			}
			t.Cleanup(func() { _ = res.f.Release(ctx) })

			// Open(O_TRUNC) wiped buf and set truncateFloor=0; baseRevision must be truncRev (R+1), NOT peer's R+2.
			if err := res.f.Fsync(ctx, false); err != nil {
				t.Fatalf("interactive Fsync: %v", err)
			}
			wb.mu.Lock()
			stageFile := ""
			if cur := wb.inodes[realA]; cur != nil {
				stageFile = cur.stageFile
			}
			wb.mu.Unlock()
			rd, err := wb.stage.verifyAndOpen(stageFile)
			if err != nil {
				t.Fatalf("verifyAndOpen: %v", err)
			}
			rd.close()
			if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != truncRev {
				t.Fatalf("WAL BaseRevision = %d (has=%v), want truncRev %d",
					rd.meta.BaseRevision, rd.meta.hasBaseRevision(), truncRev)
			}

			wb2, err := New(hook.mem, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           false,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb2: %v", err)
			}
			t.Cleanup(func() { _ = wb2.Stop(ctx) })
			recErr := wb2.Recover(ctx)
			if !errors.Is(recErr, ErrRecoveryConflict) || !errors.Is(recErr, inofs.ErrConflictRevision) {
				t.Fatalf("Recover err = %v, want ErrRecoveryConflict wrapping ErrConflictRevision", recErr)
			}
			got := make([]byte, len(peerPayload))
			n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
			if rerr != nil || n != len(peerPayload) || !bytes.Equal(got, peerPayload) {
				t.Fatalf("backend payload = (%q, %d, %v), want peer %q preserved",
					got[:n], n, rerr, peerPayload)
			}
		})
	})

	t.Run("shared_mount_paused_flush_after_open_otrunc_fails_closed_and_preserves_peer_tail", func(t *testing.T) {
		for _, mode := range []struct {
			name      string
			streaming bool
		}{
			{name: "flush_locked_buf", streaming: false},
			{name: "stream_flush_batch", streaming: true},
		} {
			for _, finishFlushBeforeOpenLock := range []bool{true, false} {
				orderName := "flush_reply_after_open"
				if finishFlushBeforeOpenLock {
					orderName = "flush_reply_before_open_lock"
				}
				t.Run(mode.name+"/"+orderName, func(t *testing.T) {
					ctx := context.Background()
					hook := newToctouHookFS()
					cacheDir := t.TempDir()
					const chunk = 4096
					const peerTailOff = int64(8192)
					streamChunk := int64(-1)
					if mode.streaming {
						streamChunk = chunk
					}
					wb, err := New(hook, Config{
						Policy:                 PolicyWriteBack,
						SyncMode:               SyncInteractive,
						Exclusive:              false,
						FlushInterval:          time.Hour,
						FlushDebounce:          time.Hour,
						StreamingChunkBytes:    streamChunk,
						StreamingMaxBatchBytes: chunk,
						CacheDir:               cacheDir,
						WriteCacheFreeRatio:    -1,
					})
					if err != nil {
						t.Fatalf("new wb: %v", err)
					}
					t.Cleanup(func() { _ = wb.Stop(ctx) })

					attrA, fA, err := wb.Create(ctx, inofs.RootIno, "paused-flush-peer-tail.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
					if err != nil {
						t.Fatalf("create: %v", err)
					}
					t.Cleanup(func() { _ = fA.Release(ctx) })
					if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
						t.Fatalf("seed write: %v", err)
					}
					if err := wb.Drain(ctx); err != nil {
						t.Fatalf("seed drain: %v", err)
					}
					realA := resolveBackendIno(wb, attrA.Ino)

					// 1. Buffer a prefix write and pause its non-CAS flush BEFORE backend commit.
					if mode.streaming {
						if _, err := fA.WriteAt(ctx, 0, bytes.Repeat([]byte{'P'}, chunk)); err != nil {
							t.Fatalf("write prefix stream: %v", err)
						}
					} else {
						if _, err := fA.WriteAt(ctx, 0, []byte("PREFIX-W1")); err != nil {
							t.Fatalf("write prefix: %v", err)
						}
					}
					beforeCommit := make(chan struct{})
					allowCommit := make(chan struct{})
					afterCommit := make(chan struct{})
					allowReply := make(chan struct{})
					var bOnce, aOnce, acOnce, arOnce sync.Once
					unblockAll := func() {
						acOnce.Do(func() { close(allowCommit) })
						arOnce.Do(func() { close(allowReply) })
					}
					t.Cleanup(unblockAll)

					hook.mu.Lock()
					hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
						if ino == realA {
							bOnce.Do(func() {
								close(beforeCommit)
								<-allowCommit
							})
						}
						a, werr := base()
						if ino == realA && werr == nil {
							aOnce.Do(func() {
								close(afterCommit)
								<-allowReply
							})
						}
						return a, werr
					}
					hook.mu.Unlock()

					wb.mu.Lock()
					bufA := wb.inodes[realA]
					wb.mu.Unlock()
					flushDone := make(chan error, 1)
					go func() {
						if mode.streaming {
							if lerr := bufA.flushMu.lock(ctx, 5*time.Second); lerr != nil {
								flushDone <- lerr
								return
							}
							defer bufA.flushMu.unlock()
							wb.streamFlushBatch(ctx, realA, bufA, chunk)
							flushDone <- nil
						} else {
							flushDone <- wb.flushInode(ctx, attrA.Ino)
						}
					}()
					<-beforeCommit

					if finishFlushBeforeOpenLock {
						// Keep buf alive across flush completion with a second local write.
						if _, err := fA.WriteAt(ctx, 0, []byte("keep-buf")); err != nil {
							unblockAll()
							t.Fatalf("keep-buf write: %v", err)
						}
					}

					// 2. Open(O_TRUNC) commits R+1; peer IMMEDIATELY writes a disjoint tail at R+2
					//    BEFORE the paused local prefix flush commits at R+3 (leaving the peer tail intact!).
					peerTail := []byte("PEER-DISJOINT-TAIL-R+2")
					var openOnce sync.Once
					var earlyFlushErr error
					var peerWriteErr error
					hook.mu.Lock()
					hook.onOpen = func(octx context.Context, ino uint64, flags uint32, base func(context.Context) (inofs.File, error)) (inofs.File, error) {
						f, oerr := base(octx)
						if oerr == nil && ino == realA && int(flags)&os.O_TRUNC != 0 {
							openOnce.Do(func() {
								_, peerWriteErr = hook.mem.WriteAt(octx, realA, peerTailOff, peerTail)
								acOnce.Do(func() { close(allowCommit) })
								<-afterCommit
								if finishFlushBeforeOpenLock {
									arOnce.Do(func() { close(allowReply) })
									earlyFlushErr = <-flushDone
								}
							})
						}
						return f, oerr
					}
					hook.mu.Unlock()

					tf, err := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
					hook.mu.Lock()
					hook.onOpen = nil
					hook.onWriteSegments = nil
					hook.mu.Unlock()
					if err != nil {
						unblockAll()
						t.Fatalf("Open(O_TRUNC): %v", err)
					}
					if peerWriteErr != nil {
						_ = tf.Release(ctx)
						unblockAll()
						t.Fatalf("peer tail write: %v", peerWriteErr)
					}
					if earlyFlushErr != nil {
						_ = tf.Release(ctx)
						unblockAll()
						t.Fatalf("early flush: %v", earlyFlushErr)
					}
					t.Cleanup(func() { _ = tf.Release(ctx) })

					if _, err := tf.WriteAt(ctx, 0, []byte("LOCAL-POST")); err != nil {
						unblockAll()
						t.Fatalf("post-trunc write: %v", err)
					}
					if !finishFlushBeforeOpenLock {
						arOnce.Do(func() { close(allowReply) })
						if err := <-flushDone; err != nil {
							t.Fatalf("delayed flush: %v", err)
						}
					}

					// 3. Buffer must NOT adopt R+3 alongside its zero truncate floor; interactive Fsync
					//    must fail closed (ErrStale) so Recover never truncates the peer tail at R+2.
					wb.mu.Lock()
					curBuf := wb.inodes[realA]
					gotHas := curBuf != nil && curBuf.hasBaseRevision
					gotUntrusted := curBuf != nil && curBuf.baseRevUntrusted
					wb.mu.Unlock()
					if gotHas || !gotUntrusted {
						t.Fatalf("buf base state = (has=%v, untrusted=%v), want (false, true)", gotHas, gotUntrusted)
					}
					if err := tf.Fsync(ctx, false); !errors.Is(err, inofs.ErrStale) {
						t.Fatalf("interactive Fsync = %v, want ErrStale (fail closed)", err)
					}
					if wb.StagedCount() != 0 {
						t.Fatalf("staged count = %d, want 0", wb.StagedCount())
					}

					wb2, err := New(hook.mem, Config{
						Policy:              PolicyWriteBack,
						SyncMode:            SyncInteractive,
						Exclusive:           false,
						FlushInterval:       time.Hour,
						FlushDebounce:       time.Hour,
						StreamingChunkBytes: -1,
						CacheDir:            cacheDir,
						WriteCacheFreeRatio: -1,
					})
					if err != nil {
						t.Fatalf("new wb2: %v", err)
					}
					t.Cleanup(func() { _ = wb2.Stop(ctx) })
					if err := wb2.Recover(ctx); err != nil {
						t.Fatalf("Recover err = %v, want nil", err)
					}
					gotTail := make([]byte, len(peerTail))
					n, rerr := hook.mem.ReadAt(ctx, realA, peerTailOff, gotTail)
					if rerr != nil || n != len(peerTail) || !bytes.Equal(gotTail, peerTail) {
						t.Fatalf("backend peer tail = (%q, %d, %v), want %q preserved (not truncated)",
							gotTail[:n], n, rerr, peerTail)
					}
				})
			}
		}

		t.Run("exclusive_paused_flush_before_open_lock_advances_to_flush_rev", func(t *testing.T) {
			ctx := context.Background()
			hook := newToctouHookFS()
			cacheDir := t.TempDir()
			wb, err := New(hook, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb: %v", err)
			}
			t.Cleanup(func() { _ = wb.Stop(ctx) })

			attrA, fA, err := wb.Create(ctx, inofs.RootIno, "excl-early-flush.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = fA.Release(ctx) })
			if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("seed drain: %v", err)
			}
			realA := resolveBackendIno(wb, attrA.Ino)

			if _, err := fA.WriteAt(ctx, 0, []byte("W1-paused")); err != nil {
				t.Fatalf("write W1: %v", err)
			}
			beforeCommit := make(chan struct{})
			allowCommit := make(chan struct{})
			var bOnce, acOnce sync.Once
			unblock := func() { acOnce.Do(func() { close(allowCommit) }) }
			t.Cleanup(unblock)
			var lateFlushRev atomic.Int64
			hook.mu.Lock()
			hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
				if ino == realA {
					bOnce.Do(func() {
						close(beforeCommit)
						<-allowCommit
					})
				}
				a, werr := base()
				if ino == realA && werr == nil {
					lateFlushRev.Store(a.Revision)
				}
				return a, werr
			}
			hook.mu.Unlock()

			flushDone := make(chan error, 1)
			go func() {
				flushDone <- wb.flushInode(ctx, attrA.Ino)
			}()
			<-beforeCommit
			if _, err := fA.WriteAt(ctx, 0, []byte("keep-buf")); err != nil {
				unblock()
				t.Fatalf("keep-buf write: %v", err)
			}

			var openOnce sync.Once
			var earlyFlushErr error
			hook.mu.Lock()
			hook.onOpen = func(octx context.Context, ino uint64, flags uint32, base func(context.Context) (inofs.File, error)) (inofs.File, error) {
				f, oerr := base(octx)
				if oerr == nil && ino == realA && int(flags)&os.O_TRUNC != 0 {
					openOnce.Do(func() {
						acOnce.Do(func() { close(allowCommit) })
						earlyFlushErr = <-flushDone
					})
				}
				return f, oerr
			}
			hook.mu.Unlock()

			tf, err := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
			hook.mu.Lock()
			hook.onOpen = nil
			hook.onWriteSegments = nil
			hook.mu.Unlock()
			if err != nil {
				unblock()
				t.Fatalf("Open(O_TRUNC): %v", err)
			}
			if earlyFlushErr != nil {
				_ = tf.Release(ctx)
				t.Fatalf("early flush: %v", earlyFlushErr)
			}
			t.Cleanup(func() { _ = tf.Release(ctx) })

			if _, err := tf.WriteAt(ctx, 0, []byte("xy")); err != nil {
				t.Fatalf("post-trunc write: %v", err)
			}
			if err := tf.Fsync(ctx, false); err != nil {
				t.Fatalf("interactive Fsync: %v", err)
			}
			wantRev := lateFlushRev.Load()
			wb.mu.Lock()
			stageFile := ""
			if cur := wb.inodes[realA]; cur != nil {
				stageFile = cur.stageFile
			}
			wb.mu.Unlock()
			rd, err := wb.stage.verifyAndOpen(stageFile)
			if err != nil {
				t.Fatalf("verifyAndOpen: %v", err)
			}
			rd.close()
			if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != wantRev {
				t.Fatalf("WAL BaseRevision = %d (has=%v), want lateFlushRev %d",
					rd.meta.BaseRevision, rd.meta.hasBaseRevision(), wantRev)
			}

			wb2, err := New(hook.mem, Config{
				Policy:              PolicyWriteBack,
				SyncMode:            SyncInteractive,
				Exclusive:           true,
				FlushInterval:       time.Hour,
				FlushDebounce:       time.Hour,
				StreamingChunkBytes: -1,
				CacheDir:            cacheDir,
				WriteCacheFreeRatio: -1,
			})
			if err != nil {
				t.Fatalf("new wb2: %v", err)
			}
			t.Cleanup(func() { _ = wb2.Stop(ctx) })
			if err := wb2.Recover(ctx); err != nil {
				t.Fatalf("Recover err = %v, want nil", err)
			}
			got := make([]byte, 2)
			n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
			if rerr != nil || n != 2 || string(got) != "xy" {
				t.Fatalf("recovered payload = (%q, %d, %v), want xy", got[:n], n, rerr)
			}
		})
	})

	t.Run("exclusive_mount_equal_rev_flush_and_otrunc_fallback_stat_preserves_wal_base", func(t *testing.T) {
		for _, mode := range []struct {
			name      string
			streaming bool
		}{
			{name: "flush_locked_buf", streaming: false},
			{name: "stream_flush_batch", streaming: true},
		} {
			t.Run(mode.name, func(t *testing.T) {
				ctx := context.Background()
				hook := newToctouHookFS()
				cacheDir := t.TempDir()
				const chunk = 4096
				streamChunk := int64(-1)
				if mode.streaming {
					streamChunk = chunk
				}
				wb, err := New(hook, Config{
					Policy:                 PolicyWriteBack,
					SyncMode:               SyncInteractive,
					Exclusive:              true,
					FlushInterval:          time.Hour,
					FlushDebounce:          time.Hour,
					StreamingChunkBytes:    streamChunk,
					StreamingMaxBatchBytes: chunk,
					CacheDir:               cacheDir,
					WriteCacheFreeRatio:    -1,
				})
				if err != nil {
					t.Fatalf("new wb: %v", err)
				}
				t.Cleanup(func() { _ = wb.Stop(ctx) })

				attrA, fA, err := wb.Create(ctx, inofs.RootIno, "equal-rev.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
				if err != nil {
					t.Fatalf("create: %v", err)
				}
				t.Cleanup(func() { _ = fA.Release(ctx) })
				if _, err := fA.WriteAt(ctx, 0, []byte("seed")); err != nil {
					t.Fatalf("seed write: %v", err)
				}
				if err := wb.Drain(ctx); err != nil {
					t.Fatalf("seed drain: %v", err)
				}
				realA := resolveBackendIno(wb, attrA.Ino)

				// 1. Buffer W1 and pause WriteSegments BEFORE backend commit, then pause
				//    again AFTER committing rev N+2 while holding the reply.
				if mode.streaming {
					if _, err := fA.WriteAt(ctx, 0, bytes.Repeat([]byte{'E'}, chunk)); err != nil {
						t.Fatalf("write W1 stream: %v", err)
					}
				} else {
					if _, err := fA.WriteAt(ctx, 0, []byte("W1-paused")); err != nil {
						t.Fatalf("write W1: %v", err)
					}
				}
				beforeCommit := make(chan struct{})
				allowCommit := make(chan struct{})
				afterCommit := make(chan struct{})
				allowReply := make(chan struct{})
				var bOnce, aOnce, acOnce, arOnce sync.Once
				unblockAll := func() {
					acOnce.Do(func() { close(allowCommit) })
					arOnce.Do(func() { close(allowReply) })
				}
				t.Cleanup(unblockAll)

				var lateFlushRev atomic.Int64
				hook.mu.Lock()
				hook.onWriteSegments = func(_ context.Context, ino uint64, _ []inofs.WriteSegment, _ *int64, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					if ino == realA {
						bOnce.Do(func() {
							close(beforeCommit)
							<-allowCommit
						})
					}
					a, werr := base()
					if ino == realA && werr == nil {
						aOnce.Do(func() {
							lateFlushRev.Store(a.Revision)
							close(afterCommit)
							<-allowReply
						})
					}
					return a, werr
				}
				hook.mu.Unlock()

				wb.mu.Lock()
				bufA := wb.inodes[realA]
				wb.mu.Unlock()
				flushDone := make(chan error, 1)
				go func() {
					if mode.streaming {
						if lerr := bufA.flushMu.lock(ctx, 5*time.Second); lerr != nil {
							flushDone <- lerr
							return
						}
						defer bufA.flushMu.unlock()
						wb.streamFlushBatch(ctx, realA, bufA, chunk)
						flushDone <- nil
					} else {
						flushDone <- wb.flushInode(ctx, attrA.Ino)
					}
				}()
				<-beforeCommit

				// 2. Strip OpenAttrReceipt so exclusive-mode Open(O_TRUNC) exercises the
				//    fallback GetAttr path; let paused flush commit rev N+2 AFTER Open(O_TRUNC)
				//    committed rev N+1 and BEFORE GetAttr runs so GetAttr observes rev N+2 == lateFlushRev.
				var gaOnce sync.Once
				hook.mu.Lock()
				hook.onOpen = func(_ context.Context, _ uint64, _ uint32, base func(context.Context) (inofs.File, error)) (inofs.File, error) {
					return base(context.Background())
				}
				hook.onGetAttr = func(_ context.Context, ino uint64, _ int, base func() (inofs.Attr, error)) (inofs.Attr, error) {
					if ino == realA {
						gaOnce.Do(func() {
							acOnce.Do(func() { close(allowCommit) })
							<-afterCommit
						})
					}
					return base()
				}
				hook.mu.Unlock()

				tf, err := wb.Open(ctx, attrA.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				hook.mu.Lock()
				hook.onOpen = nil
				hook.onGetAttr = nil
				hook.onWriteSegments = nil
				hook.mu.Unlock()
				if err != nil {
					unblockAll()
					t.Fatalf("Open(O_TRUNC): %v", err)
				}
				t.Cleanup(func() { _ = tf.Release(ctx) })

				// Verify Open(O_TRUNC) captured exact revision N+2 == lateFlushRev.
				wantRev := lateFlushRev.Load()
				wb.mu.Lock()
				capHas := wb.inodes[realA] != nil && wb.inodes[realA].hasBaseRevision
				capRev := int64(0)
				if wb.inodes[realA] != nil {
					capRev = wb.inodes[realA].baseRevision
				}
				wb.mu.Unlock()
				if !capHas || capRev != wantRev || wantRev == 0 {
					unblockAll()
					t.Fatalf("Open(O_TRUNC) captured base = (%v, %d), want (true, %d)", capHas, capRev, wantRev)
				}

				// 3. Buffer new local write against rev N+2, then release delayed flush reply (rev N+2 == N+2).
				if _, err := tf.WriteAt(ctx, 0, []byte("LOCAL-EQ")); err != nil {
					unblockAll()
					t.Fatalf("post-trunc write: %v", err)
				}
				arOnce.Do(func() { close(allowReply) })
				if err := <-flushDone; err != nil {
					t.Fatalf("delayed equal-rev flush: %v", err)
				}

				wb.mu.Lock()
				gotHas := wb.inodes[realA] != nil && wb.inodes[realA].hasBaseRevision
				gotRev := int64(0)
				if wb.inodes[realA] != nil {
					gotRev = wb.inodes[realA].baseRevision
				}
				wb.mu.Unlock()
				if !gotHas || gotRev != wantRev {
					t.Fatalf("buf baseRevision after equal-rev flush reply = (%v, %d), want (true, %d)",
						gotHas, gotRev, wantRev)
				}

				// 4. Interactive Fsync must stage BaseRevision == N+2 and recover cleanly.
				if err := tf.Fsync(ctx, false); err != nil {
					t.Fatalf("interactive Fsync: %v", err)
				}
				wb.mu.Lock()
				stageFile := ""
				if cur := wb.inodes[realA]; cur != nil {
					stageFile = cur.stageFile
				}
				wb.mu.Unlock()
				rd, err := wb.stage.verifyAndOpen(stageFile)
				if err != nil {
					t.Fatalf("verifyAndOpen: %v", err)
				}
				rd.close()
				if !rd.meta.hasBaseRevision() || rd.meta.BaseRevision != wantRev {
					t.Fatalf("WAL BaseRevision = %d (has=%v), want lateFlushRev %d",
						rd.meta.BaseRevision, rd.meta.hasBaseRevision(), wantRev)
				}

				wb2, err := New(hook.mem, Config{
					Policy:              PolicyWriteBack,
					SyncMode:            SyncInteractive,
					Exclusive:           true,
					FlushInterval:       time.Hour,
					FlushDebounce:       time.Hour,
					StreamingChunkBytes: -1,
					CacheDir:            cacheDir,
					WriteCacheFreeRatio: -1,
				})
				if err != nil {
					t.Fatalf("new wb2: %v", err)
				}
				t.Cleanup(func() { _ = wb2.Stop(ctx) })
				if err := wb2.Recover(ctx); err != nil {
					t.Fatalf("Recover after equal-rev fallback stat failed: %v", err)
				}
				got := make([]byte, len("LOCAL-EQ"))
				n, rerr := hook.mem.ReadAt(ctx, realA, 0, got)
				if rerr != nil || n != len("LOCAL-EQ") || string(got) != "LOCAL-EQ" {
					t.Fatalf("recovered payload = (%q, %d, %v), want LOCAL-EQ", got[:n], n, rerr)
				}
			})
		}
	})
}
