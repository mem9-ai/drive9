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
	onLookup func(ctx context.Context, parent uint64, name string) (bool, inofs.Attr, error)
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

func (h *hookFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	h.mu.Lock()
	cb := h.onLookup
	h.mu.Unlock()
	if cb != nil {
		if handled, attr, err := cb(ctx, parent, name); handled {
			return attr, err
		}
	}
	return h.mem.Lookup(ctx, parent, name)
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
	if pfs.OrphanCount() != 0 {
		t.Fatalf("failed Unlink leaked %d orphan entries", pfs.OrphanCount())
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
	if !pfs.orphans.contains(attr.Ino) {
		t.Fatalf("expected inode %d in orphanTable", attr.Ino)
	}

	gotHandle := make([]byte, 16)
	n, err := f.ReadAt(ctx, 0, gotHandle)
	if err != nil || string(gotHandle[:n]) != "new" {
		t.Fatalf("orphan ReadAt = %q err=%v, want \"new\"", gotHandle[:n], err)
	}

	if err := f.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if pfs.OrphanCount() != 0 {
		t.Fatalf("orphan leaked after release: len=%d", pfs.OrphanCount())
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
	if pfs.OrphanCount() != 0 {
		t.Fatalf("failed Rename leaked %d orphan entries", pfs.OrphanCount())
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
	if pfs.OrphanCount() != 0 {
		t.Fatalf("failed special-over-regular Rename leaked %d orphans", pfs.OrphanCount())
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
		if pfs.orphans.contains(attr.Ino) {
			t.Fatalf("iter %d leaked orphan entry for ino %d", i, attr.Ino)
		}
	}

	if got := unexpectedErrs.Load(); got != 0 {
		t.Fatalf("encountered %d unexpected errors during Open/Unlink/Release stress", got)
	}
	if pfs.OrphanCount() != 0 {
		t.Fatalf("orphans leaked after stress: len=%d", pfs.OrphanCount())
	}
	pfs.inoLocksMu.Lock()
	leakedLocks := len(pfs.inoLocks)
	pfs.inoLocksMu.Unlock()
	if leakedLocks != 0 {
		t.Fatalf("inoLocks leaked after stress: len=%d", leakedLocks)
	}
}

func TestPosixConcurrentUnlinkBothHardlinksPreservesOpenFD(t *testing.T) {
	ctx := context.Background()

	// 1. Deterministic barrier test: BOTH Unlink calls observe Nlink == 2 in
	// their initial Lookup before either acquires lockIno.
	t.Run("deterministic_nlink2_barrier", func(t *testing.T) {
		hfs := newHookFS()
		pfs := New(hfs, Config{SpillDir: t.TempDir()})
		t.Cleanup(func() { _ = pfs.Stop(ctx) })

		subDir, err := pfs.Mkdir(ctx, inofs.RootIno, "hard-dir", 0o755)
		if err != nil {
			t.Fatalf("mkdir hard-dir: %v", err)
		}
		attr, f, err := pfs.Create(ctx, inofs.RootIno, "r-hard1", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("create r-hard1: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("hardlink-payload")); err != nil {
			t.Fatalf("write: %v", err)
		}
		linkAttr, err := pfs.Link(ctx, attr.Ino, subDir.Ino, "r-hard2")
		if err != nil {
			t.Fatalf("link r-hard2: %v", err)
		}
		if linkAttr.Nlink != 2 {
			t.Fatalf("Nlink after Link = %d, want 2", linkAttr.Nlink)
		}

		// Synchronize the first Lookup of each Unlink so both observe Nlink == 2
		// simultaneously before either locks the inode.
		var arrived atomic.Int32
		bothLookedUp := make(chan struct{})
		var closeOnce sync.Once
		hfs.mu.Lock()
		hfs.onLookup = func(ctx context.Context, parent uint64, name string) (bool, inofs.Attr, error) {
			if (parent == inofs.RootIno && name == "r-hard1") || (parent == subDir.Ino && name == "r-hard2") {
				a, lerr := hfs.mem.Lookup(ctx, parent, name)
				if lerr == nil && a.Nlink == 2 && arrived.Add(1) <= 2 {
					if arrived.Load() == 2 {
						closeOnce.Do(func() { close(bothLookedUp) })
					}
					select {
					case <-bothLookedUp:
					case <-time.After(5 * time.Second):
						return true, inofs.Attr{}, errors.New("barrier timeout")
					}
				}
				return true, a, lerr
			}
			return false, inofs.Attr{}, nil
		}
		hfs.mu.Unlock()

		var wg sync.WaitGroup
		err1Ch := make(chan error, 1)
		err2Ch := make(chan error, 1)
		wg.Add(2)
		go func() {
			defer wg.Done()
			err1Ch <- pfs.Unlink(ctx, inofs.RootIno, "r-hard1")
		}()
		go func() {
			defer wg.Done()
			err2Ch <- pfs.Unlink(ctx, subDir.Ino, "r-hard2")
		}()
		wg.Wait()

		if err := <-err1Ch; err != nil {
			t.Fatalf("Unlink r-hard1 failed: %v", err)
		}
		if err := <-err2Ch; err != nil {
			t.Fatalf("Unlink r-hard2 failed: %v", err)
		}

		// Both directory links must be gone, yet the open FD must remain intact via orphanTable.
		if _, err := hfs.mem.Lookup(ctx, inofs.RootIno, "r-hard1"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("r-hard1 still exists: err=%v", err)
		}
		if _, err := hfs.mem.Lookup(ctx, subDir.Ino, "r-hard2"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("r-hard2 still exists: err=%v", err)
		}
		if !pfs.orphans.contains(attr.Ino) {
			t.Fatalf("expected inode %d in orphanTable after concurrent hardlink unlinks", attr.Ino)
		}

		got := make([]byte, 64)
		n, err := f.ReadAt(ctx, 0, got)
		if err != nil || string(got[:n]) != "hardlink-payload" {
			t.Fatalf("open FD ReadAt = %q err=%v, want %q", got[:n], err, "hardlink-payload")
		}
		if _, err := f.WriteAt(ctx, 0, []byte("still-writable")); err != nil {
			t.Fatalf("open FD WriteAt failed: %v", err)
		}
		if err := f.Fsync(ctx, false); err != nil {
			t.Fatalf("open FD Fsync failed: %v", err)
		}
		st, err := pfs.GetAttr(ctx, attr.Ino)
		if err != nil || st.Nlink != 0 {
			t.Fatalf("orphan GetAttr = %+v err=%v, want Nlink=0", st, err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
		if pfs.OrphanCount() != 0 {
			t.Fatalf("orphan leaked after release: len=%d", pfs.OrphanCount())
		}
		pfs.inoLocksMu.Lock()
		leaked := len(pfs.inoLocks)
		pfs.inoLocksMu.Unlock()
		if leaked != 0 {
			t.Fatalf("inoLocks leaked: %d", leaked)
		}
	})

	// 2. Concurrent Unlink of the exact same dentry: one succeeds, one gets ErrNotFound, open FD survives.
	t.Run("same_dentry_concurrent_unlink", func(t *testing.T) {
		hfs := newHookFS()
		pfs := New(hfs, Config{SpillDir: t.TempDir()})
		t.Cleanup(func() { _ = pfs.Stop(ctx) })

		attr, f, err := pfs.Create(ctx, inofs.RootIno, "dup.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("create: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("same-dentry")); err != nil {
			t.Fatalf("write: %v", err)
		}

		var arrived atomic.Int32
		bothLookedUp := make(chan struct{})
		var closeOnce sync.Once
		hfs.mu.Lock()
		hfs.onLookup = func(ctx context.Context, parent uint64, name string) (bool, inofs.Attr, error) {
			if parent == inofs.RootIno && name == "dup.txt" {
				a, lerr := hfs.mem.Lookup(ctx, parent, name)
				if lerr == nil && arrived.Add(1) <= 2 {
					if arrived.Load() == 2 {
						closeOnce.Do(func() { close(bothLookedUp) })
					}
					select {
					case <-bothLookedUp:
					case <-time.After(5 * time.Second):
						return true, inofs.Attr{}, errors.New("barrier timeout")
					}
				}
				return true, a, lerr
			}
			return false, inofs.Attr{}, nil
		}
		hfs.mu.Unlock()

		err1Ch := make(chan error, 1)
		err2Ch := make(chan error, 1)
		go func() { err1Ch <- pfs.Unlink(ctx, inofs.RootIno, "dup.txt") }()
		go func() { err2Ch <- pfs.Unlink(ctx, inofs.RootIno, "dup.txt") }()
		e1, e2 := <-err1Ch, <-err2Ch
		okCount := 0
		notFoundCount := 0
		for _, e := range []error{e1, e2} {
			if e == nil {
				okCount++
			} else if errors.Is(e, inofs.ErrNotFound) {
				notFoundCount++
			} else {
				t.Fatalf("unexpected concurrent Unlink err: %v", e)
			}
		}
		if okCount != 1 || notFoundCount != 1 {
			t.Fatalf("expected 1 nil + 1 ErrNotFound, got e1=%v e2=%v", e1, e2)
		}
		if !pfs.orphans.contains(attr.Ino) {
			t.Fatalf("expected inode %d preserved in orphanTable", attr.Ino)
		}
		buf := make([]byte, 32)
		n, err := f.ReadAt(ctx, 0, buf)
		if err != nil || string(buf[:n]) != "same-dentry" {
			t.Fatalf("ReadAt = %q err=%v", buf[:n], err)
		}
		_ = f.Release(ctx)
		if pfs.OrphanCount() != 0 {
			t.Fatalf("orphan leaked after release")
		}
	})
}

func TestPosixConcurrentUnlinkAndOverwritingRenameHardlinksPreservesOpenFD(t *testing.T) {
	ctx := context.Background()

	t.Run("unlink_races_overwriting_rename_with_barrier", func(t *testing.T) {
		hfs := newHookFS()
		pfs := New(hfs, Config{SpillDir: t.TempDir()})
		t.Cleanup(func() { _ = pfs.Stop(ctx) })

		subDir, err := pfs.Mkdir(ctx, inofs.RootIno, "hard-dir", 0o755)
		if err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		attr, f, err := pfs.Create(ctx, inofs.RootIno, "r-hard1", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("create target: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("original-hardlink-data")); err != nil {
			t.Fatalf("write target: %v", err)
		}
		if _, err := pfs.Link(ctx, attr.Ino, subDir.Ino, "r-hard2"); err != nil {
			t.Fatalf("link r-hard2: %v", err)
		}

		_, srcF, err := pfs.Create(ctx, inofs.RootIno, "replacement", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("create replacement: %v", err)
		}
		if _, err := srcF.WriteAt(ctx, 0, []byte("replacement-data")); err != nil {
			t.Fatalf("write replacement: %v", err)
		}
		_ = srcF.Release(ctx)

		// Force BOTH Unlink(root, "r-hard1") and Rename(root, "replacement", subDir, "r-hard2")
		// to observe Nlink == 2 before either acquires lockIno(attr.Ino).
		var arrived atomic.Int32
		bothLookedUp := make(chan struct{})
		var closeOnce sync.Once
		hfs.mu.Lock()
		hfs.onLookup = func(ctx context.Context, parent uint64, name string) (bool, inofs.Attr, error) {
			if (parent == inofs.RootIno && name == "r-hard1") || (parent == subDir.Ino && name == "r-hard2") {
				a, lerr := hfs.mem.Lookup(ctx, parent, name)
				if lerr == nil && a.Nlink == 2 && arrived.Add(1) <= 2 {
					if arrived.Load() == 2 {
						closeOnce.Do(func() { close(bothLookedUp) })
					}
					select {
					case <-bothLookedUp:
					case <-time.After(5 * time.Second):
						return true, inofs.Attr{}, errors.New("barrier timeout")
					}
				}
				return true, a, lerr
			}
			return false, inofs.Attr{}, nil
		}
		hfs.mu.Unlock()

		unlinkErrCh := make(chan error, 1)
		renameErrCh := make(chan error, 1)
		go func() {
			unlinkErrCh <- pfs.Unlink(ctx, inofs.RootIno, "r-hard1")
		}()
		go func() {
			renameErrCh <- pfs.Rename(ctx, inofs.RootIno, "replacement", subDir.Ino, "r-hard2", 0)
		}()

		if err := <-unlinkErrCh; err != nil {
			t.Fatalf("Unlink r-hard1 failed: %v", err)
		}
		if err := <-renameErrCh; err != nil {
			t.Fatalf("Rename onto r-hard2 failed: %v", err)
		}

		// Open FD on original inode must survive in orphanTable with original content.
		if !pfs.orphans.contains(attr.Ino) {
			t.Fatalf("expected original inode %d detached into orphanTable", attr.Ino)
		}
		got := make([]byte, 64)
		n, err := f.ReadAt(ctx, 0, got)
		if err != nil || string(got[:n]) != "original-hardlink-data" {
			t.Fatalf("open FD ReadAt = %q err=%v, want %q", got[:n], err, "original-hardlink-data")
		}
		if _, err := f.WriteAt(ctx, 0, []byte("orphan-updated")); err != nil {
			t.Fatalf("open FD WriteAt failed: %v", err)
		}

		// /hard-dir/r-hard2 must now point to replacement-data.
		newAttr, err := pfs.Lookup(ctx, subDir.Ino, "r-hard2")
		if err != nil {
			t.Fatalf("lookup replaced r-hard2: %v", err)
		}
		if newAttr.Ino == attr.Ino {
			t.Fatalf("r-hard2 still points to old inode %d", attr.Ino)
		}
		newBuf := make([]byte, 64)
		nn, err := pfs.ReadAt(ctx, newAttr.Ino, 0, newBuf)
		if err != nil || string(newBuf[:nn]) != "replacement-data" {
			t.Fatalf("replaced r-hard2 content = %q err=%v, want %q", newBuf[:nn], err, "replacement-data")
		}

		if err := f.Release(ctx); err != nil {
			t.Fatalf("release: %v", err)
		}
		if pfs.OrphanCount() != 0 {
			t.Fatalf("orphan leaked after release: len=%d", pfs.OrphanCount())
		}
		pfs.inoLocksMu.Lock()
		leaked := len(pfs.inoLocks)
		pfs.inoLocksMu.Unlock()
		if leaked != 0 {
			t.Fatalf("inoLocks leaked: %d", leaked)
		}
	})

	t.Run("two_overwriting_renames_on_both_hardlinks", func(t *testing.T) {
		hfs := newHookFS()
		pfs := New(hfs, Config{SpillDir: t.TempDir()})
		t.Cleanup(func() { _ = pfs.Stop(ctx) })

		attr, f, err := pfs.Create(ctx, inofs.RootIno, "link-a", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
		if err != nil {
			t.Fatalf("create link-a: %v", err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("keep-alive")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, err := pfs.Link(ctx, attr.Ino, inofs.RootIno, "link-b"); err != nil {
			t.Fatalf("link link-b: %v", err)
		}
		for _, src := range []string{"src-a", "src-b"} {
			_, sf, cerr := pfs.Create(ctx, inofs.RootIno, src, 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
			if cerr != nil {
				t.Fatalf("create %s: %v", src, cerr)
			}
			_ = sf.Release(ctx)
		}

		var arrived atomic.Int32
		bothLookedUp := make(chan struct{})
		var closeOnce sync.Once
		hfs.mu.Lock()
		hfs.onLookup = func(ctx context.Context, parent uint64, name string) (bool, inofs.Attr, error) {
			if parent == inofs.RootIno && (name == "link-a" || name == "link-b") {
				a, lerr := hfs.mem.Lookup(ctx, parent, name)
				if lerr == nil && a.Nlink == 2 && arrived.Add(1) <= 2 {
					if arrived.Load() == 2 {
						closeOnce.Do(func() { close(bothLookedUp) })
					}
					select {
					case <-bothLookedUp:
					case <-time.After(5 * time.Second):
						return true, inofs.Attr{}, errors.New("barrier timeout")
					}
				}
				return true, a, lerr
			}
			return false, inofs.Attr{}, nil
		}
		hfs.mu.Unlock()

		e1Ch := make(chan error, 1)
		e2Ch := make(chan error, 1)
		go func() { e1Ch <- pfs.Rename(ctx, inofs.RootIno, "src-a", inofs.RootIno, "link-a", 0) }()
		go func() { e2Ch <- pfs.Rename(ctx, inofs.RootIno, "src-b", inofs.RootIno, "link-b", 0) }()
		if err := <-e1Ch; err != nil {
			t.Fatalf("rename src-a -> link-a: %v", err)
		}
		if err := <-e2Ch; err != nil {
			t.Fatalf("rename src-b -> link-b: %v", err)
		}

		if !pfs.orphans.contains(attr.Ino) {
			t.Fatalf("expected inode %d preserved in orphanTable", attr.Ino)
		}
		got := make([]byte, 32)
		n, err := f.ReadAt(ctx, 0, got)
		if err != nil || string(got[:n]) != "keep-alive" {
			t.Fatalf("open FD ReadAt = %q err=%v, want %q", got[:n], err, "keep-alive")
		}
		_ = f.Release(ctx)
		if pfs.OrphanCount() != 0 {
			t.Fatalf("orphan leaked after release")
		}
	})
}

func TestPosixConcurrentOpenDirAndRemoveRaceStress(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	const iterations = 40
	var unexpectedErrs atomic.Int64

	for i := range iterations {
		dstName := fmt.Sprintf("dir-dst-%03d", i)
		dstAttr, err := pfs.Mkdir(ctx, inofs.RootIno, dstName, 0o755)
		if err != nil {
			t.Fatalf("iter %d mkdir dst: %v", i, err)
		}
		useRename := i%2 == 0
		srcName := fmt.Sprintf("dir-src-%03d", i)
		if useRename {
			if _, err := pfs.Mkdir(ctx, inofs.RootIno, srcName, 0o755); err != nil {
				t.Fatalf("iter %d mkdir src: %v", i, err)
			}
		}

		// Hold an initial handle while racing additional OpenDirHandle/GetAttr/ReadDir/ReleaseDirHandle against Rmdir/Rename.
		if err := pfs.OpenDirHandle(ctx, dstAttr.Ino); err != nil {
			t.Fatalf("iter %d OpenDirHandle: %v", i, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var rerr error
			if useRename {
				rerr = pfs.Rename(ctx, inofs.RootIno, srcName, inofs.RootIno, dstName, 0)
			} else {
				rerr = pfs.Rmdir(ctx, inofs.RootIno, dstName)
			}
			if rerr != nil {
				t.Errorf("iter %d remove dir: %v", i, rerr)
				unexpectedErrs.Add(1)
			}
		}()

		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if oerr := pfs.OpenDirHandle(ctx, dstAttr.Ino); oerr != nil {
					t.Errorf("iter %d concurrent OpenDirHandle: %v", i, oerr)
					unexpectedErrs.Add(1)
					return
				}
				defer pfs.ReleaseDirHandle(dstAttr.Ino)
				if _, gerr := pfs.GetAttr(ctx, dstAttr.Ino); gerr != nil {
					t.Errorf("iter %d concurrent GetAttr: %v", i, gerr)
					unexpectedErrs.Add(1)
				}
				if _, derr := pfs.ReadDir(ctx, dstAttr.Ino); derr != nil {
					t.Errorf("iter %d concurrent ReadDir: %v", i, derr)
					unexpectedErrs.Add(1)
				}
			}()
		}

		close(start)
		wg.Wait()

		// Initial handle is still open -> dir must be orphaned with Nlink == 0.
		got, err := pfs.GetAttr(ctx, dstAttr.Ino)
		if err != nil || got.Nlink != 0 || got.Kind != inofs.KindDir {
			t.Fatalf("iter %d GetAttr after race = (%+v, %v), want KindDir Nlink=0", i, got, err)
		}
		pfs.ReleaseDirHandle(dstAttr.Ino)

		if pfs.OpenHandleCount(dstAttr.Ino) != 0 {
			t.Fatalf("iter %d leaked dir handle count: %d", i, pfs.OpenHandleCount(dstAttr.Ino))
		}
		if pfs.orphans.contains(dstAttr.Ino) {
			t.Fatalf("iter %d leaked dir orphan", i)
		}
		if useRename {
			_ = pfs.Rmdir(ctx, inofs.RootIno, dstName)
		}
	}

	if got := unexpectedErrs.Load(); got != 0 {
		t.Fatalf("encountered %d unexpected errors", got)
	}
	if pfs.OrphanCount() != 0 {
		t.Fatalf("orphans leaked: %d", pfs.OrphanCount())
	}
	pfs.inoLocksMu.Lock()
	leakedLocks := len(pfs.inoLocks)
	pfs.inoLocksMu.Unlock()
	if leakedLocks != 0 {
		t.Fatalf("inoLocks leaked: %d", leakedLocks)
	}
}
