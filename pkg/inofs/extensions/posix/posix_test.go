package posix

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type drainGuardFS struct {
	inofs.BaseFS
	drains    atomic.Int64
	fsyncDirs atomic.Int64
}

func (d *drainGuardFS) Drain(ctx context.Context) error {
	d.drains.Add(1)
	return d.Inner.Drain(ctx)
}

func (d *drainGuardFS) FsyncDir(ctx context.Context, ino uint64) error {
	d.fsyncDirs.Add(1)
	return d.Inner.FsyncDir(ctx, ino)
}

func TestPosixDeletedOpenInMemoryAndMultiHandle(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	attr, f1, err := pfs.Create(ctx, inofs.RootIno, "temp.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := f1.WriteAt(ctx, 0, []byte("hello world")); err != nil {
		t.Fatalf("write: %v", err)
	}
	f2, err := pfs.Open(ctx, attr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("second open: %v", err)
	}

	// Unlink while 2 handles are open detaches inode into in-memory OrphanTable.
	if err := pfs.Unlink(ctx, inofs.RootIno, "temp.txt"); err != nil {
		t.Fatalf("unlink: %v", err)
	}
	if _, err := pfs.Lookup(ctx, inofs.RootIno, "temp.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("lookup after unlink: got %v, want ErrNotFound", err)
	}
	if !pfs.Orphans().Contains(attr.Ino) || pfs.Orphans().IsSpilled(attr.Ino) {
		t.Fatalf("expected in-memory orphan (contains=%v spilled=%v)",
			pfs.Orphans().Contains(attr.Ino), pfs.Orphans().IsSpilled(attr.Ino))
	}

	gotAttr, err := pfs.GetAttr(ctx, attr.Ino)
	if err != nil || gotAttr.Nlink != 0 || gotAttr.Size != 11 {
		t.Fatalf("orphan getattr: attr=%+v err=%v", gotAttr, err)
	}

	// Mutate orphaned file via f1, read back via f2, chmod + truncate via SetAttr.
	if _, err := f1.WriteAt(ctx, 6, []byte("posix!")); err != nil {
		t.Fatalf("orphan write: %v", err)
	}
	buf := make([]byte, 32)
	n, err := f2.ReadAt(ctx, 0, buf)
	if err != nil || string(buf[:n]) != "hello posix!" {
		t.Fatalf("orphan read: %q err=%v", buf[:n], err)
	}
	newMode := uint32(0o600)
	newSize := int64(5)
	updated, err := pfs.SetAttr(ctx, attr.Ino, inofs.SetAttrRequest{Mode: &newMode, Size: &newSize})
	if err != nil || updated.Mode != 0o600 || updated.Size != 5 || updated.Nlink != 0 {
		t.Fatalf("orphan setattr: attr=%+v err=%v", updated, err)
	}

	// Releasing first handle keeps orphan alive; releasing last handle frees it.
	if err := f1.Release(ctx); err != nil {
		t.Fatalf("release f1: %v", err)
	}
	if !pfs.Orphans().Contains(attr.Ino) {
		t.Fatalf("orphan removed prematurely while f2 still open")
	}
	if err := f2.Release(ctx); err != nil {
		t.Fatalf("release f2: %v", err)
	}
	if pfs.Orphans().Contains(attr.Ino) {
		t.Fatalf("orphan leaked after last handle released")
	}
}

func TestPosixDeletedOpenDiskSpillOver4MiBAndAutoSpill(t *testing.T) {
	ctx := context.Background()
	spillDir := t.TempDir()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: spillDir})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	// 1. Direct > 4 MiB deleted-open file spills straight to disk.
	const bigSize = 5 * 1024 * 1024 // 5 MiB > DefaultSpillThreshold (4 MiB)
	attr, f, err := pfs.Create(ctx, inofs.RootIno, "big.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create big: %v", err)
	}
	payload := make([]byte, bigSize)
	for i := range payload {
		payload[i] = byte(i*31 + 7)
	}
	if _, err := f.WriteAt(ctx, 0, payload); err != nil {
		t.Fatalf("write big: %v", err)
	}

	if err := pfs.Unlink(ctx, inofs.RootIno, "big.bin"); err != nil {
		t.Fatalf("unlink big: %v", err)
	}
	if !pfs.Orphans().Contains(attr.Ino) || !pfs.Orphans().IsSpilled(attr.Ino) {
		t.Fatalf("expected 5 MiB orphan to spill to disk (contains=%v spilled=%v)",
			pfs.Orphans().Contains(attr.Ino), pfs.Orphans().IsSpilled(attr.Ino))
	}

	// Spill file is immediately unlinked on creation so SpillDir stays empty!
	dirEntries, err := os.ReadDir(spillDir)
	if err != nil || len(dirEntries) != 0 {
		t.Fatalf("expected SpillDir empty (auto-unlinked), got %d entries (err=%v)", len(dirEntries), err)
	}

	// Verify reads & writes on the 5 MiB spilled file.
	tail := make([]byte, 4096)
	n, err := f.ReadAt(ctx, bigSize-4096, tail)
	if err != nil || n != 4096 || !bytes.Equal(tail, payload[bigSize-4096:]) {
		t.Fatalf("spilled tail read mismatch: n=%d err=%v", n, err)
	}
	if _, err := f.WriteAt(ctx, bigSize, []byte("EXTRA")); err != nil {
		t.Fatalf("spilled append: %v", err)
	}
	gotExtra := make([]byte, 5)
	if n, err := f.ReadAt(ctx, bigSize, gotExtra); err != nil || n != 5 || string(gotExtra) != "EXTRA" {
		t.Fatalf("spilled append read: %q err=%v", gotExtra[:n], err)
	}
	_ = f.Release(ctx)
	if pfs.Orphans().Len() != 0 {
		t.Fatalf("expected 0 orphans after release, got %d", pfs.Orphans().Len())
	}

	// 2. Replacing Rename detaches small open file, which auto-spills when grown > 4 MiB.
	dstAttr, dstF, err := pfs.Create(ctx, inofs.RootIno, "dst.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create dst: %v", err)
	}
	_, _ = dstF.WriteAt(ctx, 0, []byte("small"))
	_, srcF, err := pfs.Create(ctx, inofs.RootIno, "src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create src: %v", err)
	}
	_ = srcF.Release(ctx)

	if err := pfs.Rename(ctx, inofs.RootIno, "src.bin", inofs.RootIno, "dst.bin", 0); err != nil {
		t.Fatalf("replacing rename: %v", err)
	}
	if !pfs.Orphans().Contains(dstAttr.Ino) || pfs.Orphans().IsSpilled(dstAttr.Ino) {
		t.Fatalf("expected small replaced file in memory initially")
	}
	growSz := int64(DefaultSpillThreshold + 1024)
	if _, err := pfs.SetAttr(ctx, dstAttr.Ino, inofs.SetAttrRequest{Size: &growSz}); err != nil {
		t.Fatalf("grow orphan past threshold: %v", err)
	}
	if !pfs.Orphans().IsSpilled(dstAttr.Ino) {
		t.Fatalf("expected grown orphan to auto-spill to disk")
	}
	_ = dstF.Release(ctx)
}

func TestPosixLocksDeadlockXattrSpecialsAndFsyncDir(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	guard := &drainGuardFS{BaseFS: inofs.BaseFS{Inner: mem}}
	pfs := New(guard, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	// 1. FsyncDir delegates without triggering Drain.
	if err := pfs.FsyncDir(ctx, inofs.RootIno); err != nil {
		t.Fatalf("fsyncdir: %v", err)
	}
	if guard.fsyncDirs.Load() != 1 || guard.drains.Load() != 0 {
		t.Fatalf("fsyncdir=%d drains=%d, want 1, 0", guard.fsyncDirs.Load(), guard.drains.Load())
	}

	// 2. Byte-range locks: conflict, split, blocking wake, and deadlock detection.
	const inoA, inoB uint64 = 10, 20
	if err := pfs.SetLk(ctx, inoA, inofs.FileLock{Start: 0, End: 100, Type: inofs.LockWrite, Owner: 1, PID: 101}, false); err != nil {
		t.Fatalf("lock A by 1: %v", err)
	}
	conflict, hasConflict, err := pfs.GetLk(ctx, inoA, inofs.FileLock{Start: 50, End: 60, Type: inofs.LockRead, Owner: 2, PID: 102})
	if err != nil || !hasConflict || conflict.PID != 101 || conflict.Type != inofs.LockWrite {
		t.Fatalf("getlk conflict: conflict=%+v has=%v err=%v", conflict, hasConflict, err)
	}
	if err := pfs.SetLk(ctx, inoA, inofs.FileLock{Start: 50, End: 60, Type: inofs.LockRead, Owner: 2, PID: 102}, false); !errors.Is(err, inofs.ErrAgain) {
		t.Fatalf("non-blocking conflict: got %v, want ErrAgain", err)
	}
	// Partial unlock [40..60] by owner 1 splits into [0..39] and [61..100], allowing owner 2 on [45..55].
	if err := pfs.SetLk(ctx, inoA, inofs.FileLock{Start: 40, End: 60, Type: inofs.LockUnlock, Owner: 1}, false); err != nil {
		t.Fatalf("partial unlock: %v", err)
	}
	if err := pfs.SetLk(ctx, inoA, inofs.FileLock{Start: 45, End: 55, Type: inofs.LockWrite, Owner: 2, PID: 102}, false); err != nil {
		t.Fatalf("acquire unlocked middle: %v", err)
	}

	// Deadlock detection: owner 2 holds inoB, owner 1 blocks on inoB, then owner 2 tries blocking on inoA [0..10].
	if err := pfs.SetLk(ctx, inoB, inofs.FileLock{Start: 0, End: 10, Type: inofs.LockWrite, Owner: 2, PID: 102}, false); err != nil {
		t.Fatalf("lock B by 2: %v", err)
	}
	waitCtx, cancelWait := context.WithCancel(ctx)
	owner1Done := make(chan error, 1)
	go func() {
		owner1Done <- pfs.SetLk(waitCtx, inoB, inofs.FileLock{Start: 0, End: 10, Type: inofs.LockWrite, Owner: 1, PID: 101}, true)
	}()
	// Wait deterministically until owner 1 is registered in the lock table's waiters map.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		pfs.locks.mu.Lock()
		waiting := len(pfs.locks.waiters[1]) > 0
		pfs.locks.mu.Unlock()
		if waiting {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := pfs.SetLk(ctx, inoA, inofs.FileLock{Start: 0, End: 10, Type: inofs.LockWrite, Owner: 2, PID: 102}, true); !errors.Is(err, inofs.ErrDeadlock) {
		t.Fatalf("expected ErrDeadlock, got %v", err)
	}
	cancelWait()
	if err := <-owner1Done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled waiter, got %v", err)
	}

	// 3. Session-local xattrs.
	fAttr, f, err := pfs.Create(ctx, inofs.RootIno, "x.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create x: %v", err)
	}
	_ = f.Release(ctx)
	if err := pfs.SetXattr(ctx, fAttr.Ino, "user.tag", []byte("v1"), inofs.XattrReplace); !errors.Is(err, inofs.ErrNoAttr) {
		t.Fatalf("replace missing xattr: got %v, want ErrNoAttr", err)
	}
	if err := pfs.SetXattr(ctx, fAttr.Ino, "user.tag", []byte("v1"), inofs.XattrCreate); err != nil {
		t.Fatalf("create xattr: %v", err)
	}
	if err := pfs.SetXattr(ctx, fAttr.Ino, "user.tag", []byte("v2"), inofs.XattrCreate); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("duplicate create xattr: got %v, want ErrExist", err)
	}
	if err := pfs.SetXattr(ctx, fAttr.Ino, "user.tag", []byte("v2"), inofs.XattrReplace); err != nil {
		t.Fatalf("replace xattr: %v", err)
	}
	val, err := pfs.GetXattr(ctx, fAttr.Ino, "user.tag")
	if err != nil || string(val) != "v2" {
		t.Fatalf("getxattr: %q err=%v", val, err)
	}
	names, err := pfs.ListXattr(ctx, fAttr.Ino)
	if err != nil || len(names) != 1 || names[0] != "user.tag" {
		t.Fatalf("listxattr: %v err=%v", names, err)
	}
	if err := pfs.RemoveXattr(ctx, fAttr.Ino, "user.tag"); err != nil {
		t.Fatalf("removexattr: %v", err)
	}

	// 4. Mount-local special files (FIFO) merged in ReadDir & blocking Rmdir.
	subDir, err := pfs.Mkdir(ctx, inofs.RootIno, "pipes", 0o755)
	if err != nil {
		t.Fatalf("mkdir pipes: %v", err)
	}
	fifoAttr, err := pfs.Mknod(ctx, subDir.Ino, "myfifo", syscall.S_IFIFO|0o644, 0)
	if err != nil || fifoAttr.Kind != inofs.KindFifo || !IsSpecialIno(fifoAttr.Ino) {
		t.Fatalf("mknod fifo: attr=%+v err=%v", fifoAttr, err)
	}
	entries, err := pfs.ReadDir(ctx, subDir.Ino)
	if err != nil || len(entries) != 1 || entries[0].Name != "myfifo" || entries[0].Kind != inofs.KindFifo {
		t.Fatalf("readdir with fifo: %+v err=%v", entries, err)
	}
	if err := pfs.Rmdir(ctx, inofs.RootIno, "pipes"); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("rmdir containing fifo: got %v, want ErrNotEmpty", err)
	}
	if err := pfs.Unlink(ctx, subDir.Ino, "myfifo"); err != nil {
		t.Fatalf("unlink fifo: %v", err)
	}
	if err := pfs.Rmdir(ctx, inofs.RootIno, "pipes"); err != nil {
		t.Fatalf("rmdir empty pipes: %v", err)
	}
}
