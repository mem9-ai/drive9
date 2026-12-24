package posix

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type hookFS struct {
	inofs.BaseFS
	mem *inofs.MemFS

	mu       sync.Mutex
	onUnlink func(ctx context.Context, parent uint64, name string) (bool, error)
	onRename func(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) (bool, error)
}

func newHookFS() *hookFS {
	mem := inofs.NewMemFS()
	return &hookFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		mem:    mem,
	}
}

func (h *hookFS) Unlink(ctx context.Context, parent uint64, name string) error {
	h.mu.Lock()
	cb := h.onUnlink
	h.mu.Unlock()
	if cb != nil {
		if handled, err := cb(ctx, parent, name); handled {
			return err
		}
	}
	return h.mem.Unlink(ctx, parent, name)
}

func (h *hookFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	h.mu.Lock()
	cb := h.onRename
	h.mu.Unlock()
	if cb != nil {
		if handled, err := cb(ctx, oldParent, oldName, newParent, newName, flags); handled {
			return err
		}
	}
	return h.mem.Rename(ctx, oldParent, oldName, newParent, newName, flags)
}

func TestPosixConcurrentFailingUnlinkPreservesWriteAndFsync(t *testing.T) {
	ctx := context.Background()
	hfs := newHookFS()
	pfs := New(hfs, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	attr, f, err := pfs.Create(ctx, inofs.RootIno, "target.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("old")); err != nil {
		t.Fatalf("seed write: %v", err)
	}

	entered := make(chan struct{})
	proceed := make(chan struct{})
	hfs.onUnlink = func(context.Context, uint64, string) (bool, error) {
		close(entered)
		<-proceed
		return true, inofs.ErrAccess
	}

	unlinkErrCh := make(chan error, 1)
	go func() {
		unlinkErrCh <- pfs.Unlink(ctx, inofs.RootIno, "target.txt")
	}()

	<-entered

	// Concurrent WriteAt + Fsync must block until Unlink finishes, then write cleanly to live backend.
	writeDone := make(chan error, 1)
	go func() {
		if _, werr := f.WriteAt(ctx, 0, []byte("new")); werr != nil {
			writeDone <- werr
			return
		}
		writeDone <- f.Fsync(ctx, false)
	}()

	// Give writer a brief moment to queue on rlockIno; it must NOT finish while Inner.Unlink is blocked.
	select {
	case err := <-writeDone:
		t.Fatalf("WriteAt+Fsync completed prematurely during in-flight Unlink (err=%v)", err)
	case <-time.After(25 * time.Millisecond):
	}

	close(proceed)

	if err := <-unlinkErrCh; !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Unlink err = %v, want ErrAccess", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("concurrent WriteAt+Fsync err = %v, want nil", err)
	}
	if pfs.Orphans().Len() != 0 {
		t.Fatalf("failed Unlink leaked %d orphan entries", pfs.Orphans().Len())
	}

	// Both open handle and backend must contain "new".
	gotHandle := make([]byte, 16)
	n, err := f.ReadAt(ctx, 0, gotHandle)
	if err != nil || string(gotHandle[:n]) != "new" {
		t.Fatalf("handle ReadAt = %q err=%v, want \"new\"", gotHandle[:n], err)
	}
	gotBackend := make([]byte, 16)
	bn, err := hfs.mem.ReadAt(ctx, attr.Ino, 0, gotBackend)
	if err != nil || string(gotBackend[:bn]) != "new" {
		t.Fatalf("backend ReadAt = %q err=%v, want \"new\"", gotBackend[:bn], err)
	}

	if err := f.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	pfs.inoLocksMu.Lock()
	leakedLocks := len(pfs.inoLocks)
	pfs.inoLocksMu.Unlock()
	if leakedLocks != 0 {
		t.Fatalf("leaked %d inoLock entries", leakedLocks)
	}
}

func TestPosixConcurrentSucceedingUnlinkPreservesWriteAndFsync(t *testing.T) {
	ctx := context.Background()
	hfs := newHookFS()
	pfs := New(hfs, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	attr, f, err := pfs.Create(ctx, inofs.RootIno, "target.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("old")); err != nil {
		t.Fatalf("seed write: %v", err)
	}

	entered := make(chan struct{})
	proceed := make(chan struct{})
	hfs.onUnlink = func(ctx context.Context, parent uint64, name string) (bool, error) {
		close(entered)
		<-proceed
		return true, hfs.mem.Unlink(ctx, parent, name)
	}

	unlinkErrCh := make(chan error, 1)
	go func() {
		unlinkErrCh <- pfs.Unlink(ctx, inofs.RootIno, "target.txt")
	}()

	<-entered

	writeDone := make(chan error, 1)
	go func() {
		if _, werr := f.WriteAt(ctx, 0, []byte("new")); werr != nil {
			writeDone <- werr
			return
		}
		writeDone <- f.Fsync(ctx, false)
	}()

	select {
	case err := <-writeDone:
		t.Fatalf("WriteAt+Fsync completed prematurely during in-flight Unlink (err=%v)", err)
	case <-time.After(25 * time.Millisecond):
	}

	close(proceed)

	if err := <-unlinkErrCh; err != nil {
		t.Fatalf("Unlink err = %v, want nil", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("concurrent WriteAt+Fsync err = %v, want nil", err)
	}

	if _, err := hfs.mem.Lookup(ctx, inofs.RootIno, "target.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("expected target.txt unlinked from backend, err=%v", err)
	}
	if !pfs.Orphans().Contains(attr.Ino) {
		t.Fatalf("expected inode %d in OrphanTable", attr.Ino)
	}

	gotHandle := make([]byte, 16)
	n, err := f.ReadAt(ctx, 0, gotHandle)
	if err != nil || string(gotHandle[:n]) != "new" {
		t.Fatalf("orphan ReadAt = %q err=%v, want \"new\"", gotHandle[:n], err)
	}

	if err := f.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if pfs.Orphans().Len() != 0 {
		t.Fatalf("orphan leaked after release: len=%d", pfs.Orphans().Len())
	}
}

func TestPosixConcurrentFailingOverwritingRenamePreservesWriteAndFsync(t *testing.T) {
	ctx := context.Background()
	hfs := newHookFS()
	pfs := New(hfs, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	// 1. Regular-over-regular failing Rename.
	dstAttr, dstF, err := pfs.Create(ctx, inofs.RootIno, "dst.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create dst: %v", err)
	}
	if _, err := dstF.WriteAt(ctx, 0, []byte("old")); err != nil {
		t.Fatalf("write dst: %v", err)
	}
	_, srcF, err := pfs.Create(ctx, inofs.RootIno, "src.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create src: %v", err)
	}
	if _, err := srcF.WriteAt(ctx, 0, []byte("src")); err != nil {
		t.Fatalf("write src: %v", err)
	}
	_ = srcF.Release(ctx)

	entered := make(chan struct{})
	proceed := make(chan struct{})
	hfs.onRename = func(context.Context, uint64, string, uint64, string, uint32) (bool, error) {
		close(entered)
		<-proceed
		return true, inofs.ErrAccess
	}

	renameErrCh := make(chan error, 1)
	go func() {
		renameErrCh <- pfs.Rename(ctx, inofs.RootIno, "src.txt", inofs.RootIno, "dst.txt", 0)
	}()

	<-entered

	writeDone := make(chan error, 1)
	go func() {
		if _, werr := dstF.WriteAt(ctx, 0, []byte("new")); werr != nil {
			writeDone <- werr
			return
		}
		writeDone <- dstF.Fsync(ctx, false)
	}()

	select {
	case err := <-writeDone:
		t.Fatalf("WriteAt+Fsync completed prematurely during in-flight Rename (err=%v)", err)
	case <-time.After(25 * time.Millisecond):
	}

	close(proceed)

	if err := <-renameErrCh; !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Rename err = %v, want ErrAccess", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("concurrent WriteAt+Fsync err = %v, want nil", err)
	}
	if pfs.Orphans().Len() != 0 {
		t.Fatalf("failed Rename leaked %d orphan entries", pfs.Orphans().Len())
	}

	gotHandle := make([]byte, 16)
	n, err := dstF.ReadAt(ctx, 0, gotHandle)
	if err != nil || string(gotHandle[:n]) != "new" {
		t.Fatalf("dst handle ReadAt = %q err=%v, want \"new\"", gotHandle[:n], err)
	}
	gotBackend := make([]byte, 16)
	bn, err := hfs.mem.ReadAt(ctx, dstAttr.Ino, 0, gotBackend)
	if err != nil || string(gotBackend[:bn]) != "new" {
		t.Fatalf("dst backend ReadAt = %q err=%v, want \"new\"", gotBackend[:bn], err)
	}

	// 2. Special-over-regular failing Rename (Inner.Unlink fails).
	if _, err := pfs.Mknod(ctx, inofs.RootIno, "pipe", syscall.S_IFIFO|0o644, 0); err != nil {
		t.Fatalf("mknod pipe: %v", err)
	}
	entered2 := make(chan struct{})
	proceed2 := make(chan struct{})
	hfs.mu.Lock()
	hfs.onRename = nil
	hfs.onUnlink = func(context.Context, uint64, string) (bool, error) {
		close(entered2)
		<-proceed2
		return true, inofs.ErrAccess
	}
	hfs.mu.Unlock()

	specRenameErrCh := make(chan error, 1)
	go func() {
		specRenameErrCh <- pfs.Rename(ctx, inofs.RootIno, "pipe", inofs.RootIno, "dst.txt", 0)
	}()

	<-entered2

	writeDone2 := make(chan error, 1)
	go func() {
		if _, werr := dstF.WriteAt(ctx, 0, []byte("ne2")); werr != nil {
			writeDone2 <- werr
			return
		}
		writeDone2 <- dstF.Fsync(ctx, false)
	}()

	select {
	case err := <-writeDone2:
		t.Fatalf("WriteAt+Fsync completed prematurely during special-over-regular Rename (err=%v)", err)
	case <-time.After(25 * time.Millisecond):
	}

	close(proceed2)

	if err := <-specRenameErrCh; !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("special-over-regular Rename err = %v, want ErrAccess", err)
	}
	if err := <-writeDone2; err != nil {
		t.Fatalf("concurrent WriteAt+Fsync (special rename) err = %v, want nil", err)
	}
	if pfs.Orphans().Len() != 0 {
		t.Fatalf("failed special-over-regular Rename leaked %d orphans", pfs.Orphans().Len())
	}
	n2, err := dstF.ReadAt(ctx, 0, gotHandle)
	if err != nil || string(gotHandle[:n2]) != "ne2" {
		t.Fatalf("dst handle after special rename = %q err=%v, want \"ne2\"", gotHandle[:n2], err)
	}
	bn2, err := hfs.mem.ReadAt(ctx, dstAttr.Ino, 0, gotBackend)
	if err != nil || string(gotBackend[:bn2]) != "ne2" {
		t.Fatalf("dst backend after special rename = %q err=%v, want \"ne2\"", gotBackend[:bn2], err)
	}

	_ = dstF.Release(ctx)
}

func TestPosixConcurrentOpenUnlinkReleaseRaceStress(t *testing.T) {
	ctx := context.Background()
	nonRootCtx := inofs.WithCaller(ctx, 1000, 1000)
	mem := inofs.NewMemFS()
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := New(mem, Config{
		SpillDir:   t.TempDir(),
		DefaultUID: &defUID,
		DefaultGID: &defGID,
	})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	const iterations = 60
	var unexpectedErrs atomic.Int64

	for i := range iterations {
		name := fmt.Sprintf("race-%03d.txt", i)
		mode := uint32(0o644)
		if i%3 == 0 {
			// Exercise clearSetIDOnWriteLocked under concurrent Unlink contention!
			mode = 0o4644
		}
		attr, initF, err := pfs.Create(nonRootCtx, inofs.RootIno, name, mode, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("iter %d create: %v", i, err)
		}
		if _, err := initF.WriteAt(ctx, 0, []byte("init-data")); err != nil {
			t.Fatalf("iter %d init write: %v", i, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup

		// Goroutine 1: release initial handle.
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := initF.Release(nonRootCtx); err != nil {
				t.Errorf("iter %d initF.Release: %v", i, err)
				unexpectedErrs.Add(1)
			}
		}()

		// Goroutine 2: unlink the file.
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := pfs.Unlink(nonRootCtx, inofs.RootIno, name); err != nil && !errors.Is(err, inofs.ErrNotFound) {
				t.Errorf("iter %d Unlink: %v", i, err)
				unexpectedErrs.Add(1)
			}
		}()

		// Goroutines 3..6: race Open -> ReadAt / WriteAt / GetAttr / Fsync / Release.
		for w := range 4 {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				<-start
				fh, oerr := pfs.Open(nonRootCtx, attr.Ino, uint32(os.O_RDWR))
				if oerr != nil {
					if !errors.Is(oerr, inofs.ErrNotFound) {
						t.Errorf("iter %d w=%d Open: %v", i, worker, oerr)
						unexpectedErrs.Add(1)
					}
					return
				}
				defer func() {
					if rerr := fh.Release(nonRootCtx); rerr != nil {
						t.Errorf("iter %d w=%d Release: %v", i, worker, rerr)
						unexpectedErrs.Add(1)
					}
				}()
				buf := make([]byte, 32)
				if _, rerr := fh.ReadAt(nonRootCtx, 0, buf); rerr != nil {
					t.Errorf("iter %d w=%d ReadAt: %v", i, worker, rerr)
					unexpectedErrs.Add(1)
				}
				if _, werr := fh.WriteAt(nonRootCtx, int64(worker*4), []byte("abcd")); werr != nil {
					t.Errorf("iter %d w=%d WriteAt: %v", i, worker, werr)
					unexpectedErrs.Add(1)
				}
				if _, gerr := pfs.GetAttr(nonRootCtx, attr.Ino); gerr != nil {
					t.Errorf("iter %d w=%d GetAttr: %v", i, worker, gerr)
					unexpectedErrs.Add(1)
				}
				if serr := fh.Fsync(nonRootCtx, false); serr != nil {
					t.Errorf("iter %d w=%d Fsync: %v", i, worker, serr)
					unexpectedErrs.Add(1)
				}
			}(w)
		}

		close(start)
		wg.Wait()

		if pfs.OpenHandleCount(attr.Ino) != 0 {
			t.Fatalf("iter %d leaked open handles: %d", i, pfs.OpenHandleCount(attr.Ino))
		}
		if pfs.Orphans().Contains(attr.Ino) {
			t.Fatalf("iter %d leaked orphan entry for ino %d", i, attr.Ino)
		}
	}

	if got := unexpectedErrs.Load(); got != 0 {
		t.Fatalf("encountered %d unexpected errors during Open/Unlink/Release stress", got)
	}
	if pfs.Orphans().Len() != 0 {
		t.Fatalf("orphans leaked after stress: len=%d", pfs.Orphans().Len())
	}
	pfs.inoLocksMu.Lock()
	leakedLocks := len(pfs.inoLocks)
	pfs.inoLocksMu.Unlock()
	if leakedLocks != 0 {
		t.Fatalf("inoLocks leaked after stress: len=%d", leakedLocks)
	}
}
