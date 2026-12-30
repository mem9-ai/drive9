package writeback

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

// toctouHookFS wraps MemFS with per-method hooks and an InodePinner tracker
// so tests can deterministically pause Inner.GetAttr / Lookup / ReadDir /
// ReadDirPage right after snapshotting pre-flush attributes and resume them
// strictly after Fsync/SetAttr/Unlink completes.
type toctouHookFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu              sync.Mutex
	pins            map[uint64]int
	getAttrCalls    map[uint64]int
	lookupCalls     int
	readDirCalls    int
	readDirPgCalls  int
	onGetAttr       func(ctx context.Context, ino uint64, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error)
	onLookup        func(ctx context.Context, parent uint64, name string, callNum int, base func() (inofs.Attr, error)) (inofs.Attr, error)
	onReadDir       func(ctx context.Context, ino uint64, callNum int, base func() ([]inofs.DirEntry, error)) ([]inofs.DirEntry, error)
	onReadDirPage   func(ctx context.Context, ino uint64, cursor string, limit int, callNum int, base func() (inofs.DirPage, error)) (inofs.DirPage, error)
	onCopyFileRange func(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64, base func() (int64, error)) (int64, error)
	pinOnReadLookup atomic.Bool
}

var (
	_ inofs.Filesystem  = (*toctouHookFS)(nil)
	_ inofs.DirStreamFS = (*toctouHookFS)(nil)
	_ inofs.CopyRangeFS = (*toctouHookFS)(nil)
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

func (h *toctouHookFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	return h.mem.WriteSegments(ctx, ino, segments, expectedSize)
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
		if got := hook.getAttrCount(realIno); got != 1 {
			t.Fatalf("Inner.GetAttr calls for flushed w1.log = %d, want 1", got)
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
		if got := hook.getAttrCount(realIno); got != 1 {
			t.Fatalf("Inner.GetAttr calls for flushed w1.log = %d, want 1", got)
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
