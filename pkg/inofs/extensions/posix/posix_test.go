package posix

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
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

	// Unlink while 2 handles are open detaches inode into in-memory orphanTable.
	if err := pfs.Unlink(ctx, inofs.RootIno, "temp.txt"); err != nil {
		t.Fatalf("unlink: %v", err)
	}
	if _, err := pfs.Lookup(ctx, inofs.RootIno, "temp.txt"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("lookup after unlink: got %v, want ErrNotFound", err)
	}
	if !pfs.orphans.contains(attr.Ino) || pfs.orphans.isSpilled(attr.Ino) {
		t.Fatalf("expected in-memory orphan (contains=%v spilled=%v)",
			pfs.orphans.contains(attr.Ino), pfs.orphans.isSpilled(attr.Ino))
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
	if !pfs.orphans.contains(attr.Ino) {
		t.Fatalf("orphan removed prematurely while f2 still open")
	}
	if err := f2.Release(ctx); err != nil {
		t.Fatalf("release f2: %v", err)
	}
	if pfs.orphans.contains(attr.Ino) {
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
	if !pfs.orphans.contains(attr.Ino) || !pfs.orphans.isSpilled(attr.Ino) {
		t.Fatalf("expected 5 MiB orphan to spill to disk (contains=%v spilled=%v)",
			pfs.orphans.contains(attr.Ino), pfs.orphans.isSpilled(attr.Ino))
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
	if pfs.OrphanCount() != 0 {
		t.Fatalf("expected 0 orphans after release, got %d", pfs.OrphanCount())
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
	if !pfs.orphans.contains(dstAttr.Ino) || pfs.orphans.isSpilled(dstAttr.Ino) {
		t.Fatalf("expected small replaced file in memory initially")
	}
	growSz := int64(DefaultSpillThreshold + 1024)
	if _, err := pfs.SetAttr(ctx, dstAttr.Ino, inofs.SetAttrRequest{Size: &growSz}); err != nil {
		t.Fatalf("grow orphan past threshold: %v", err)
	}
	if !pfs.orphans.isSpilled(dstAttr.Ino) {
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

type setAttrCountFS struct {
	inofs.BaseFS
	setAttrs atomic.Int64
}

func (s *setAttrCountFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	s.setAttrs.Add(1)
	return s.Inner.SetAttr(ctx, ino, req)
}

func TestPosixOwnershipSGIDChownChmodAndWriteClearSetID(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	spy := &setAttrCountFS{BaseFS: inofs.BaseFS{Inner: mem}}
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := New(spy, Config{
		SpillDir:   t.TempDir(),
		DefaultUID: &defUID,
		DefaultGID: &defGID,
	})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	// Inject supplementary groups for PID 4242 -> [65532, 65531].
	origGroups := lookupSupplementaryGroups
	lookupSupplementaryGroups = func(pid uint32) []uint32 {
		if pid == 4242 {
			return []uint32{65532, 65531}
		}
		return nil
	}
	t.Cleanup(func() { lookupSupplementaryGroups = origGroups })

	rootCtx := inofs.WithCaller(ctx, 0, 0)
	userCtx := inofs.WithCallerPID(ctx, 65534, 65533, 4242)

	// 1. Caller UID/GID propagation (including explicit 0:0 even when DefaultUID=1000).
	dir, err := pfs.Mkdir(rootCtx, inofs.RootIno, "sgid-dir", 0o2777)
	if err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if !dir.HasOwner || dir.UID != 0 || dir.GID != 0 || dir.Mode != 0o2777 {
		t.Fatalf("root mkdir attr = %+v, want 0:0 mode 02777 HasOwner=true", dir)
	}
	// Chown sgid-dir to 0:65531 (fast local chown: 0 backend SetAttr RPCs!).
	gid65531 := uint32(65531)
	beforeSetAttrs := spy.setAttrs.Load()
	dir, err = pfs.SetAttr(rootCtx, dir.Ino, inofs.SetAttrRequest{GID: &gid65531})
	if err != nil || dir.GID != 65531 || dir.UID != 0 || !dir.HasOwner {
		t.Fatalf("chown dir: attr=%+v err=%v", dir, err)
	}
	if spy.setAttrs.Load() != beforeSetAttrs {
		t.Fatalf("pure local chown hit backend SetAttr %d times, want 0", spy.setAttrs.Load()-beforeSetAttrs)
	}

	// 2. S_ISGID inheritance: child subdir inherits parent GID (65531) AND 02000 bit!
	subDir, err := pfs.Mkdir(userCtx, dir.Ino, "sub", 0o755)
	if err != nil {
		t.Fatalf("mkdir under sgid: %v", err)
	}
	if subDir.UID != 65534 || subDir.GID != 65531 || subDir.Mode != 0o2755 {
		t.Fatalf("sgid subdir = %+v, want uid=65534 gid=65531 mode=02755", subDir)
	}

	// Child file under sgid-dir inherits parent GID (65531).
	// For a non-root caller NOT in gid 65531, S_ISGID on file creation is stripped.
	otherUserCtx := inofs.WithCaller(ctx, 65534, 65533)
	childFile, f, err := pfs.Create(otherUserCtx, dir.Ino, "f.txt", 0o2755, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create under sgid: %v", err)
	}
	_ = f.Release(ctx)
	if childFile.UID != 65534 || childFile.GID != 65531 || childFile.Mode != 0o0755 {
		t.Fatalf("sgid file = %+v, want uid=65534 gid=65531 mode=0755", childFile)
	}

	// Symlink and Mknod under sgid-dir also inherit parent GID.
	sym, err := pfs.Symlink(otherUserCtx, dir.Ino, "sym", "f.txt")
	if err != nil || sym.UID != 65534 || sym.GID != 65531 {
		t.Fatalf("symlink under sgid: attr=%+v err=%v", sym, err)
	}
	fifo, err := pfs.Mknod(otherUserCtx, dir.Ino, "fifo", syscall.S_IFIFO|0o644, 0)
	if err != nil || fifo.UID != 65534 || fifo.GID != 65531 || !fifo.HasOwner {
		t.Fatalf("mknod under sgid: attr=%+v err=%v", fifo, err)
	}

	// ReadDir and ReadDirPage overlay mount-local ownership onto entries.
	entries, err := pfs.ReadDir(rootCtx, dir.Ino)
	if err != nil || len(entries) != 4 {
		t.Fatalf("readdir: len=%d err=%v", len(entries), err)
	}
	for _, e := range entries {
		if e.Attr == nil || !e.Attr.HasOwner || e.Attr.UID != 65534 || e.Attr.GID != 65531 {
			t.Fatalf("readdir entry %q owner = %+v, want 65534:65531", e.Name, e.Attr)
		}
	}

	// 3. chown(-1,-1) by non-owner succeeds and does NOT advance ctime.
	preserve := ^uint32(0)
	f2, fh2, err := pfs.Create(rootCtx, inofs.RootIno, "suid.bin", 0o6555, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create suid: %v", err)
	}
	_ = fh2.Release(ctx)
	ctimeBefore := f2.Ctime
	time.Sleep(5 * time.Millisecond)
	afterNoop, err := pfs.SetAttr(otherUserCtx, f2.Ino, inofs.SetAttrRequest{UID: &preserve, GID: &preserve})
	if err != nil {
		t.Fatalf("non-owner chown(-1,-1): %v", err)
	}
	if !afterNoop.Ctime.Equal(ctimeBefore) || afterNoop.UID != 0 || afterNoop.GID != 0 {
		t.Fatalf("chown(-1,-1) mutated attr: before=%v after=%+v", ctimeBefore, afterNoop)
	}

	// 4. Non-root non-owner chown fails with ErrPermission.
	u65534 := uint32(65534)
	if _, err := pfs.SetAttr(otherUserCtx, f2.Ino, inofs.SetAttrRequest{UID: &u65534}); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("non-owner chown = %v, want ErrPermission", err)
	}

	// 5. Root chown to 65534:65533 on 06555 file clears S_ISUID & S_ISGID and persists cleared mode to backend!
	g65533 := uint32(65533)
	beforeBackend := spy.setAttrs.Load()
	chowned, err := pfs.SetAttr(rootCtx, f2.Ino, inofs.SetAttrRequest{UID: &u65534, GID: &g65533})
	if err != nil {
		t.Fatalf("root chown suid file: %v", err)
	}
	if chowned.UID != 65534 || chowned.GID != 65533 || chowned.Mode != 0o0555 {
		t.Fatalf("chowned suid file = %+v, want uid=65534 gid=65533 mode=0555", chowned)
	}
	if spy.setAttrs.Load() != beforeBackend+1 {
		t.Fatalf("expected SUID/SGID-clearing chown to persist mode via backend SetAttr")
	}

	// Non-root owner changes GID to supplementary group 65532 (succeeds, fast local chown!).
	g65532 := uint32(65532)
	beforeFast := spy.setAttrs.Load()
	chowned2, err := pfs.SetAttr(userCtx, f2.Ino, inofs.SetAttrRequest{GID: &g65532})
	if err != nil || chowned2.GID != 65532 {
		t.Fatalf("owner supplementary-group chown: attr=%+v err=%v", chowned2, err)
	}
	if spy.setAttrs.Load() != beforeFast {
		t.Fatalf("expected fast local chown with 0 backend SetAttr RPCs, got %d", spy.setAttrs.Load()-beforeFast)
	}
	// Non-root owner changing GID to group not in supplementary groups fails with ErrPermission.
	g9999 := uint32(9999)
	if _, err := pfs.SetAttr(userCtx, f2.Ino, inofs.SetAttrRequest{GID: &g9999}); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("non-member gid chown = %v, want ErrPermission", err)
	}

	// 6. Non-root owner chmod 02755 when not in file's group clears S_ISGID; non-owner write clears SUID/SGID.
	m2755 := uint32(0o2755)
	chmodded, err := pfs.SetAttr(otherUserCtx, f2.Ino, inofs.SetAttrRequest{Mode: &m2755})
	if err != nil || chmodded.Mode != 0o0755 {
		t.Fatalf("non-member chmod 02755: attr=%+v err=%v, want mode 0755", chmodded, err)
	}
	m6777 := uint32(0o6777)
	if _, err := pfs.SetAttr(rootCtx, f2.Ino, inofs.SetAttrRequest{Mode: &m6777}); err != nil {
		t.Fatalf("root chmod 06777: %v", err)
	}
	// Non-root write clears SUID+SGID.
	wf, err := pfs.Open(otherUserCtx, f2.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := wf.WriteAt(otherUserCtx, 0, []byte("x")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = wf.Release(otherUserCtx)
	afterWrite, err := pfs.GetAttr(rootCtx, f2.Ino)
	if err != nil || afterWrite.Mode != 0o0777 {
		t.Fatalf("after non-root write: mode=%#o (err=%v), want 0777", afterWrite.Mode, err)
	}
}

func TestPosixRenameSpecialNonEmptyMknodAndHardlinkCtime(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	// 1. rename_20.t: renaming a dir onto a backend dir containing a mount-local special returns ErrNotEmpty.
	dSrc, err := pfs.Mkdir(ctx, inofs.RootIno, "dsrc", 0o755)
	if err != nil {
		t.Fatalf("mkdir dsrc: %v", err)
	}
	dDst, err := pfs.Mkdir(ctx, inofs.RootIno, "ddst", 0o755)
	if err != nil {
		t.Fatalf("mkdir ddst: %v", err)
	}
	beforeMknod := dDst.Ctime
	time.Sleep(10 * time.Millisecond)

	// 2. mknod_11.t: mknod updates new special's atime/mtime/ctime AND parent's mtime/ctime.
	devAttr, err := pfs.Mknod(ctx, dDst.Ino, "chr0", syscall.S_IFCHR|0o755, 0x0102)
	if err != nil {
		t.Fatalf("mknod char: %v", err)
	}
	if !devAttr.Atime.After(beforeMknod) || !devAttr.Mtime.After(beforeMknod) || !devAttr.Ctime.After(beforeMknod) {
		t.Fatalf("mknod child times did not advance past %v: %+v", beforeMknod, devAttr)
	}
	parentAfterMknod, err := pfs.GetAttr(ctx, dDst.Ino)
	if err != nil {
		t.Fatalf("getattr ddst: %v", err)
	}
	if !parentAfterMknod.Mtime.After(beforeMknod) || !parentAfterMknod.Ctime.After(beforeMknod) {
		t.Fatalf("mknod parent mtime/ctime did not advance past %v: mtime=%v ctime=%v",
			beforeMknod, parentAfterMknod.Mtime, parentAfterMknod.Ctime)
	}

	if err := pfs.Rename(ctx, inofs.RootIno, "dsrc", inofs.RootIno, "ddst", 0); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("rename dir onto dir containing special = %v, want ErrNotEmpty", err)
	}
	// Unsupported rename flags return ErrInvalid (never ErrNoSys).
	if err := pfs.Rename(ctx, inofs.RootIno, "dsrc", inofs.RootIno, "ddst", inofs.RenameWhiteout); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("RenameWhiteout = %v, want ErrInvalid", err)
	}
	if err := pfs.Rename(ctx, dDst.Ino, "chr0", inofs.RootIno, "dsrc", inofs.RenameExchange); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("cross-special RenameExchange = %v, want ErrInvalid", err)
	}
	_ = dSrc

	// 3. link_00.t, unlink_00.t, rename_23.t: surviving hardlink nlink & ctime for BOTH regular and special files.
	regA, fhA, err := pfs.Create(ctx, inofs.RootIno, "regA", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create regA: %v", err)
	}
	_ = fhA.Release(ctx)
	regCtime1 := regA.Ctime
	time.Sleep(10 * time.Millisecond)

	linked, err := pfs.Link(ctx, regA.Ino, inofs.RootIno, "regB")
	if err != nil || linked.Nlink != 2 || !linked.Ctime.After(regCtime1) {
		t.Fatalf("link regular: attr=%+v err=%v", linked, err)
	}
	regCtime2 := linked.Ctime
	time.Sleep(10 * time.Millisecond)

	// Unlink regB (0 open handles): regA's nlink drops to 1 and ctime advances.
	if err := pfs.Unlink(ctx, inofs.RootIno, "regB"); err != nil {
		t.Fatalf("unlink regB: %v", err)
	}
	surviving, err := pfs.GetAttr(ctx, regA.Ino)
	if err != nil || surviving.Nlink != 1 || !surviving.Ctime.After(regCtime2) {
		t.Fatalf("after unlink hardlink: attr=%+v (prev ctime=%v) err=%v", surviving, regCtime2, err)
	}

	// Re-link regA -> regB, then rename src over regB (rename_23.t): regA nlink drops to 1 and ctime advances.
	if _, err := pfs.Link(ctx, regA.Ino, inofs.RootIno, "regB"); err != nil {
		t.Fatalf("relink regB: %v", err)
	}
	_, fhSrc, err := pfs.Create(ctx, inofs.RootIno, "regSrc", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create regSrc: %v", err)
	}
	_ = fhSrc.Release(ctx)
	beforeRename, _ := pfs.GetAttr(ctx, regA.Ino)
	time.Sleep(10 * time.Millisecond)
	if err := pfs.Rename(ctx, inofs.RootIno, "regSrc", inofs.RootIno, "regB", 0); err != nil {
		t.Fatalf("rename over hardlink: %v", err)
	}
	afterRename, err := pfs.GetAttr(ctx, regA.Ino)
	if err != nil || afterRename.Nlink != 1 || !afterRename.Ctime.After(beforeRename.Ctime) {
		t.Fatalf("regular rename_23: attr=%+v (before=%v) err=%v", afterRename, beforeRename.Ctime, err)
	}

	// Same rename_23.t check for mount-local special files!
	specSrc, err := pfs.Mknod(ctx, inofs.RootIno, "specSrc", syscall.S_IFIFO|0o644, 0)
	if err != nil {
		t.Fatalf("mknod specSrc: %v", err)
	}
	specDst, err := pfs.Mknod(ctx, inofs.RootIno, "specDst", syscall.S_IFIFO|0o644, 0)
	if err != nil {
		t.Fatalf("mknod specDst: %v", err)
	}
	if _, err := pfs.Link(ctx, specDst.Ino, inofs.RootIno, "specDstLnk"); err != nil {
		t.Fatalf("link specDst: %v", err)
	}
	specBefore, _ := pfs.GetAttr(ctx, specDst.Ino)
	time.Sleep(10 * time.Millisecond)
	if err := pfs.Rename(ctx, inofs.RootIno, "specSrc", inofs.RootIno, "specDst", 0); err != nil {
		t.Fatalf("rename special over special hardlink: %v", err)
	}
	specAfter, err := pfs.GetAttr(ctx, specDst.Ino)
	if err != nil || specAfter.Nlink != 1 || !specAfter.Ctime.After(specBefore.Ctime) {
		t.Fatalf("special rename_23: attr=%+v (before=%v) err=%v", specAfter, specBefore.Ctime, err)
	}
	_ = specSrc

	// 4. Orphan Fallocate supports FallocZeroRange and returns ErrNotSup (not ErrNoSys) for unsupported modes.
	oAttr, oF, err := pfs.Create(ctx, inofs.RootIno, "orph.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create orph: %v", err)
	}
	_, _ = oF.WriteAt(ctx, 0, []byte("abcdef"))
	if err := pfs.Unlink(ctx, inofs.RootIno, "orph.bin"); err != nil {
		t.Fatalf("unlink orph: %v", err)
	}
	if err := pfs.Fallocate(ctx, oAttr.Ino, 2, 8, inofs.FallocZeroRange); err != nil {
		t.Fatalf("orphan FallocZeroRange: %v", err)
	}
	oBuf := make([]byte, 12)
	n, err := oF.ReadAt(ctx, 0, oBuf)
	wantO := append([]byte("ab"), make([]byte, 8)...)
	if err != nil || n != 10 || !bytes.Equal(oBuf[:n], wantO) {
		t.Fatalf("orphan after zero_range = %v (err=%v), want %v", oBuf[:n], err, wantO)
	}
	if err := pfs.Fallocate(ctx, oAttr.Ino, 0, 2, 0x08); !errors.Is(err, inofs.ErrNotSup) || errors.Is(err, inofs.ErrNoSys) {
		t.Fatalf("orphan unsupported fallocate = %v, want ErrNotSup", err)
	}
	_ = oF.Release(ctx)
}

func TestPosixAccessAndPermissionEnforcement(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := New(mem, Config{
		SpillDir:           t.TempDir(),
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: false,
	})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	origGroups := lookupSupplementaryGroups
	lookupSupplementaryGroups = func(pid uint32) []uint32 {
		if pid == 7001 {
			return []uint32{2000}
		}
		return nil
	}
	t.Cleanup(func() { lookupSupplementaryGroups = origGroups })

	rootCtx := inofs.WithCaller(ctx, 0, 0)
	ownerCtx := inofs.WithCaller(ctx, 1000, 1000)
	groupCtx := inofs.WithCallerPID(ctx, 1001, 1001, 7001)
	otherCtx := inofs.WithCaller(ctx, 1002, 1002)

	// 1. Access checks across owner / supplementary group / other / root.
	fAttr, fh, err := pfs.Create(ownerCtx, inofs.RootIno, "perm.txt", 0o640, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create perm.txt: %v", err)
	}
	_ = fh.Release(ownerCtx)
	g2000 := uint32(2000)
	if _, err := pfs.SetAttr(rootCtx, fAttr.Ino, inofs.SetAttrRequest{GID: &g2000}); err != nil {
		t.Fatalf("chown group 2000: %v", err)
	}

	if err := pfs.Access(ownerCtx, fAttr.Ino, inofs.AccessR|inofs.AccessW); err != nil {
		t.Fatalf("owner R|W: %v", err)
	}
	if err := pfs.Access(ownerCtx, fAttr.Ino, inofs.AccessX); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("owner X on 0640 = %v, want ErrAccess", err)
	}
	if err := pfs.Access(groupCtx, fAttr.Ino, inofs.AccessR); err != nil {
		t.Fatalf("supp group R: %v", err)
	}
	if err := pfs.Access(groupCtx, fAttr.Ino, inofs.AccessW); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("supp group W on 0640 = %v, want ErrAccess", err)
	}
	if err := pfs.Access(otherCtx, fAttr.Ino, inofs.AccessR); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("other R on 0640 = %v, want ErrAccess", err)
	}
	if err := pfs.Access(otherCtx, fAttr.Ino, 0); err != nil {
		t.Fatalf("other F_OK on 0640 = %v, want nil", err)
	}
	if err := pfs.Access(rootCtx, fAttr.Ino, inofs.AccessR|inofs.AccessW); err != nil {
		t.Fatalf("root R|W on 0640: %v", err)
	}
	if err := pfs.Access(rootCtx, fAttr.Ino, inofs.AccessX); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("root X on non-exec regular file = %v, want ErrAccess", err)
	}

	// 2. Create with mode 0000 / 0444 returns writable fd, while subsequent Open enforces mode.
	roAttr, roF, err := pfs.Create(ownerCtx, inofs.RootIno, "ro.txt", 0o444, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create 0444 file: %v", err)
	}
	if _, err := roF.WriteAt(ownerCtx, 0, []byte("created-data")); err != nil {
		t.Fatalf("write to creating fd of 0444 file: %v", err)
	}
	// fd-based ftruncate (ByFH=true) succeeds on 0444 file; path-based truncate (ByFH=false) fails EACCES!
	sz5 := int64(5)
	if _, err := pfs.SetAttr(ownerCtx, roAttr.Ino, inofs.SetAttrRequest{Size: &sz5, ByFH: true}); err != nil {
		t.Fatalf("ftruncate (ByFH=true) on 0444 = %v, want nil", err)
	}
	sz2 := int64(2)
	if _, err := pfs.SetAttr(ownerCtx, roAttr.Ino, inofs.SetAttrRequest{Size: &sz2, ByFH: false}); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("truncate (ByFH=false) on 0444 = %v, want ErrAccess", err)
	}
	_ = roF.Release(ownerCtx)

	if _, err := pfs.Open(ownerCtx, roAttr.Ino, uint32(os.O_WRONLY)); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Open(O_WRONLY) on 0444 = %v, want ErrAccess", err)
	}
	if _, err := pfs.Open(ownerCtx, roAttr.Ino, uint32(os.O_RDONLY|os.O_TRUNC)); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Open(O_RDONLY|O_TRUNC) on 0444 = %v, want ErrAccess", err)
	}
	rf, err := pfs.Open(ownerCtx, roAttr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("Open(O_RDONLY) on 0444: %v", err)
	}
	_ = rf.Release(ownerCtx)

	// 3. Directory permissions: Lookup needs X_OK; Create/Mkdir/Symlink/Mknod/Link/Unlink/Rmdir/Rename need W_OK|X_OK.
	roDir, err := pfs.Mkdir(ownerCtx, inofs.RootIno, "rodir", 0o755)
	if err != nil {
		t.Fatalf("mkdir rodir: %v", err)
	}
	child, cf, err := pfs.Create(ownerCtx, roDir.Ino, "inside.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create inside.txt: %v", err)
	}
	_ = cf.Release(ownerCtx)
	m555 := uint32(0o555)
	if _, err := pfs.SetAttr(ownerCtx, roDir.Ino, inofs.SetAttrRequest{Mode: &m555}); err != nil {
		t.Fatalf("chmod rodir 0555: %v", err)
	}
	if _, err := pfs.Lookup(ownerCtx, roDir.Ino, "inside.txt"); err != nil {
		t.Fatalf("lookup inside 0555 dir: %v", err)
	}
	if _, _, err := pfs.Create(ownerCtx, roDir.Ino, "new.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Create in 0555 dir = %v, want ErrAccess", err)
	}
	if _, err := pfs.Mkdir(ownerCtx, roDir.Ino, "sub", 0o755); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Mkdir in 0555 dir = %v, want ErrAccess", err)
	}
	if _, err := pfs.Symlink(ownerCtx, roDir.Ino, "sym", "inside.txt"); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Symlink in 0555 dir = %v, want ErrAccess", err)
	}
	if _, err := pfs.Mknod(ownerCtx, roDir.Ino, "fifo", syscall.S_IFIFO|0o644, 0); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Mknod in 0555 dir = %v, want ErrAccess", err)
	}
	if _, err := pfs.Link(ownerCtx, child.Ino, roDir.Ino, "hard"); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Link in 0555 dir = %v, want ErrAccess", err)
	}
	if err := pfs.Unlink(ownerCtx, roDir.Ino, "inside.txt"); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Unlink in 0555 dir = %v, want ErrAccess", err)
	}
	if err := pfs.Rename(ownerCtx, roDir.Ino, "inside.txt", inofs.RootIno, "moved.txt", 0); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Rename from 0555 dir = %v, want ErrAccess", err)
	}
	// Open(dir, O_WRONLY) returns ErrIsDir, not ErrAccess.
	if _, err := pfs.Open(ownerCtx, roDir.Ino, uint32(os.O_WRONLY)); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("Open(0555 dir, O_WRONLY) = %v, want ErrIsDir", err)
	}

	// Non-searchable dir (0000): Lookup fails EACCES for non-root, succeeds for root!
	m000 := uint32(0o000)
	if _, err := pfs.SetAttr(ownerCtx, roDir.Ino, inofs.SetAttrRequest{Mode: &m000}); err != nil {
		t.Fatalf("chmod rodir 0000: %v", err)
	}
	if _, err := pfs.Lookup(ownerCtx, roDir.Ino, "inside.txt"); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("Lookup in 0000 dir as owner = %v, want ErrAccess", err)
	}
	if _, err := pfs.Lookup(rootCtx, roDir.Ino, "inside.txt"); err != nil {
		t.Fatalf("Lookup in 0000 dir as root = %v, want nil", err)
	}
	if err := pfs.Access(rootCtx, roDir.Ino, inofs.AccessX); err != nil {
		t.Fatalf("root X_OK on 0000 dir = %v, want nil", err)
	}
	// Lookup under regular file still returns ErrNotDir, not ErrAccess.
	if _, err := pfs.Lookup(ownerCtx, roAttr.Ino, "child"); !errors.Is(err, inofs.ErrNotDir) {
		t.Fatalf("Lookup under regular file = %v, want ErrNotDir", err)
	}

	// 4. Sticky bit (01777) enforcement on Unlink, Rmdir, and Rename.
	stickyDir, err := pfs.Mkdir(rootCtx, inofs.RootIno, "tmp", 0o1777)
	if err != nil {
		t.Fatalf("mkdir sticky: %v", err)
	}
	_, u1f, err := pfs.Create(ownerCtx, stickyDir.Ino, "u1.txt", 0o666, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create u1.txt: %v", err)
	}
	_ = u1f.Release(ownerCtx)
	_, u2f, err := pfs.Create(otherCtx, stickyDir.Ino, "u2.txt", 0o666, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create u2.txt: %v", err)
	}
	_ = u2f.Release(otherCtx)
	if _, err := pfs.Mkdir(ownerCtx, stickyDir.Ino, "u1dir", 0o777); err != nil {
		t.Fatalf("mkdir u1dir: %v", err)
	}

	if err := pfs.Unlink(otherCtx, stickyDir.Ino, "u1.txt"); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("other unlink u1.txt in sticky dir = %v, want ErrPermission", err)
	}
	if err := pfs.Rmdir(otherCtx, stickyDir.Ino, "u1dir"); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("other rmdir u1dir in sticky dir = %v, want ErrPermission", err)
	}
	if err := pfs.Rename(otherCtx, stickyDir.Ino, "u1.txt", stickyDir.Ino, "stolen.txt", 0); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("other rename u1.txt in sticky dir = %v, want ErrPermission", err)
	}
	if err := pfs.Rename(otherCtx, stickyDir.Ino, "u2.txt", stickyDir.Ino, "u1.txt", 0); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("other overwrite u1.txt in sticky dir = %v, want ErrPermission", err)
	}
	// Owner of file and owner of dir (root) can unlink/rmdir.
	if err := pfs.Unlink(ownerCtx, stickyDir.Ino, "u1.txt"); err != nil {
		t.Fatalf("owner unlink u1.txt in sticky dir: %v", err)
	}
	if err := pfs.Rmdir(ownerCtx, stickyDir.Ino, "u1dir"); err != nil {
		t.Fatalf("owner rmdir u1dir in sticky dir: %v", err)
	}

	// 5. DefaultPermissions=true bypasses userspace Open/Lookup/Mkdir checks, while Access still enforces mode.
	dpfs := New(mem, Config{
		SpillDir:           t.TempDir(),
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: true,
	})
	t.Cleanup(func() { _ = dpfs.Stop(ctx) })
	if _, err := dpfs.Open(ownerCtx, roAttr.Ino, uint32(os.O_WRONLY)); err != nil {
		t.Fatalf("DefaultPermissions=true Open should delegate to kernel, got %v", err)
	}
	if err := dpfs.Access(ownerCtx, roAttr.Ino, inofs.AccessW); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("DefaultPermissions=true Access should still check mode, got %v", err)
	}
}

func TestPosixCopyFileRangeOverlapAndSetIDMtimeCleanup(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := New(mem, Config{
		SpillDir:   t.TempDir(),
		DefaultUID: &defUID,
		DefaultGID: &defGID,
	})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	rootCtx := inofs.WithCaller(ctx, 0, 0)
	nonRootCtx := inofs.WithCaller(ctx, 1000, 1000)

	// 1. Overlapping forward self-copy (> 256 KiB buffer) on a detached orphan must not corrupt bytes.
	oAttr, oF, err := pfs.Create(rootCtx, inofs.RootIno, "orphan-ov.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create orphan-ov: %v", err)
	}
	orig := make([]byte, 600*1024)
	for i := range orig {
		orig[i] = byte(i*17 + 3)
	}
	if _, err := oF.WriteAt(rootCtx, 0, orig); err != nil {
		t.Fatalf("write orphan-ov: %v", err)
	}
	if err := pfs.Unlink(rootCtx, inofs.RootIno, "orphan-ov.bin"); err != nil {
		t.Fatalf("unlink orphan-ov: %v", err)
	}
	if pfs.OrphanCount() != 1 {
		t.Fatalf("OrphanCount = %d, want 1", pfs.OrphanCount())
	}

	const copyLen = 512 * 1024
	const dstOff = 100 * 1024
	nOv, err := pfs.CopyFileRange(rootCtx, oAttr.Ino, 0, oAttr.Ino, dstOff, copyLen)
	if err != nil || nOv != copyLen {
		t.Fatalf("orphan overlapping self-copy: n=%d err=%v", nOv, err)
	}
	wantOv := make([]byte, dstOff+copyLen)
	copy(wantOv, orig)
	copy(wantOv[dstOff:], orig[:copyLen])
	gotOv := make([]byte, len(wantOv))
	if n, err := oF.ReadAt(rootCtx, 0, gotOv); err != nil || n != len(wantOv) || !bytes.Equal(gotOv, wantOv) {
		t.Fatalf("orphan overlapping self-copy corrupted data: n=%d err=%v", n, err)
	}
	_ = oF.Release(rootCtx)
	if pfs.OrphanCount() != 0 {
		t.Fatalf("OrphanCount after release = %d, want 0", pfs.OrphanCount())
	}

	// 2. CopyFileRange on regular file clears explicit mtime and clears SUID/SGID for non-root caller.
	srcAttr, srcF, err := pfs.Create(rootCtx, inofs.RootIno, "cfr-src.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create cfr-src: %v", err)
	}
	if _, err := srcF.WriteAt(rootCtx, 0, []byte("payload-bytes")); err != nil {
		t.Fatalf("write cfr-src: %v", err)
	}
	_ = srcF.Release(rootCtx)

	dstAttr, dstF, err := pfs.Create(rootCtx, inofs.RootIno, "cfr-dst.bin", 0o6777, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create cfr-dst: %v", err)
	}
	_ = dstF.Release(rootCtx)

	oldMtime := time.Unix(1_600_000_000, 0)
	if _, err := pfs.SetAttr(rootCtx, dstAttr.Ino, inofs.SetAttrRequest{Mtime: &oldMtime}); err != nil {
		t.Fatalf("set explicit mtime on cfr-dst: %v", err)
	}
	copied, err := pfs.CopyFileRange(nonRootCtx, srcAttr.Ino, 0, dstAttr.Ino, 0, 7)
	if err != nil || copied != 7 {
		t.Fatalf("CopyFileRange: copied=%d err=%v", copied, err)
	}
	afterCFR, err := pfs.GetAttr(rootCtx, dstAttr.Ino)
	if err != nil {
		t.Fatalf("getattr after CopyFileRange: %v", err)
	}
	if afterCFR.Mode != 0o0777 {
		t.Fatalf("CopyFileRange did not clear SUID/SGID: mode=%#o, want 0777", afterCFR.Mode)
	}
	if !afterCFR.Mtime.After(oldMtime) {
		t.Fatalf("CopyFileRange kept stale explicit mtime %v (got %v)", oldMtime, afterCFR.Mtime)
	}

	// 3. Fallocate on regular file clears explicit mtime and clears SUID/SGID for non-root caller.
	faAttr, faF, err := pfs.Create(rootCtx, inofs.RootIno, "falloc-suid.bin", 0o6777, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create falloc-suid: %v", err)
	}
	if _, err := faF.WriteAt(rootCtx, 0, []byte("abcdef")); err != nil {
		t.Fatalf("write falloc-suid: %v", err)
	}
	_ = faF.Release(rootCtx)
	if _, err := pfs.SetAttr(rootCtx, faAttr.Ino, inofs.SetAttrRequest{Mtime: &oldMtime}); err != nil {
		t.Fatalf("set explicit mtime on falloc-suid: %v", err)
	}
	if err := pfs.Fallocate(nonRootCtx, faAttr.Ino, 1, 3, inofs.FallocPunchHole|inofs.FallocKeepSize); err != nil {
		t.Fatalf("Fallocate punch hole: %v", err)
	}
	afterFA, err := pfs.GetAttr(rootCtx, faAttr.Ino)
	if err != nil {
		t.Fatalf("getattr after Fallocate: %v", err)
	}
	if afterFA.Mode != 0o0777 {
		t.Fatalf("Fallocate did not clear SUID/SGID: mode=%#o, want 0777", afterFA.Mode)
	}
	if !afterFA.Mtime.After(oldMtime) {
		t.Fatalf("Fallocate kept stale explicit mtime %v (got %v)", oldMtime, afterFA.Mtime)
	}

	// 4. Special inode partition bounds delegate to [inofs.SpecialInoBase, inofs.SpecialInoEnd).
	if !IsSpecialIno(inofs.SpecialInoBase) || !IsSpecialIno(inofs.SpecialInoEnd-1) {
		t.Fatalf("expected SpecialInoBase..SpecialInoEnd-1 to satisfy IsSpecialIno")
	}
	if IsSpecialIno(inofs.SpecialInoBase-1) || IsSpecialIno(inofs.SpecialInoEnd) || IsSpecialIno(inofs.TempInoBase) {
		t.Fatalf("out-of-range inodes must not satisfy IsSpecialIno")
	}
}

func TestDirOrphanRenameOverwrite(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	srcDir, err := pfs.Mkdir(ctx, inofs.RootIno, "src-dir", 0o755)
	if err != nil {
		t.Fatalf("mkdir src-dir: %v", err)
	}
	dstDir, err := pfs.Mkdir(ctx, inofs.RootIno, "dst-dir", 0o750)
	if err != nil {
		t.Fatalf("mkdir dst-dir: %v", err)
	}
	if err := pfs.SetXattr(ctx, dstDir.Ino, "user.dirtag", []byte("keep"), 0); err != nil {
		t.Fatalf("setxattr dst-dir: %v", err)
	}

	// Open two directory handles on dst-dir.
	if err := pfs.OpenDirHandle(ctx, dstDir.Ino); err != nil {
		t.Fatalf("OpenDirHandle(1): %v", err)
	}
	if err := pfs.OpenDirHandle(ctx, dstDir.Ino); err != nil {
		t.Fatalf("OpenDirHandle(2): %v", err)
	}

	// Overwrite dst-dir with src-dir via Rename.
	if err := pfs.Rename(ctx, inofs.RootIno, "src-dir", inofs.RootIno, "dst-dir", 0); err != nil {
		t.Fatalf("Rename dir overwrite: %v", err)
	}

	// New "dst-dir" points to srcDir's inode, while old dstDir.Ino stays alive as an orphan dir.
	nowDst, err := pfs.Lookup(ctx, inofs.RootIno, "dst-dir")
	if err != nil || nowDst.Ino != srcDir.Ino {
		t.Fatalf("Lookup(dst-dir) = (%+v, %v), want ino %d", nowDst, err, srcDir.Ino)
	}
	if pfs.OrphanCount() != 1 {
		t.Fatalf("OrphanCount = %d, want 1", pfs.OrphanCount())
	}

	attr, err := pfs.GetAttr(ctx, dstDir.Ino)
	if err != nil || attr.Kind != inofs.KindDir || attr.Nlink != 0 || attr.Mode&0o777 != 0o750 {
		t.Fatalf("orphan dir GetAttr = (%+v, %v), want KindDir Nlink=0 Mode=0750", attr, err)
	}
	entries, err := pfs.ReadDir(ctx, dstDir.Ino)
	if err != nil || len(entries) != 0 {
		t.Fatalf("orphan dir ReadDir = (%+v, %v), want empty", entries, err)
	}
	page, err := pfs.ReadDirPage(ctx, dstDir.Ino, "", 16)
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("orphan dir ReadDirPage = (%+v, %v), want empty", page, err)
	}
	if err := pfs.FsyncDir(ctx, dstDir.Ino); err != nil {
		t.Fatalf("orphan dir FsyncDir = %v, want nil", err)
	}

	// Namespace operations under the orphaned dir return ErrNotFound (ENOENT).
	if _, err := pfs.Lookup(ctx, dstDir.Ino, "child"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup in orphan dir = %v, want ErrNotFound", err)
	}
	if _, _, err := pfs.Create(ctx, dstDir.Ino, "child", 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Create in orphan dir = %v, want ErrNotFound", err)
	}
	if _, err := pfs.Mkdir(ctx, dstDir.Ino, "sub", 0o755); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Mkdir in orphan dir = %v, want ErrNotFound", err)
	}
	if _, err := pfs.Symlink(ctx, dstDir.Ino, "sym", "target"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Symlink in orphan dir = %v, want ErrNotFound", err)
	}
	if _, err := pfs.Mknod(ctx, dstDir.Ino, "fifo", syscall.S_IFIFO|0o644, 0); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Mknod in orphan dir = %v, want ErrNotFound", err)
	}
	if err := pfs.Unlink(ctx, dstDir.Ino, "child"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Unlink in orphan dir = %v, want ErrNotFound", err)
	}
	if err := pfs.Rmdir(ctx, dstDir.Ino, "sub"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Rmdir in orphan dir = %v, want ErrNotFound", err)
	}
	regAttr, rf, err := pfs.Create(ctx, inofs.RootIno, "reg.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create reg.txt: %v", err)
	}
	_ = rf.Release(ctx)
	if _, err := pfs.Link(ctx, regAttr.Ino, dstDir.Ino, "hard"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Link into orphan dir = %v, want ErrNotFound", err)
	}

	// SetAttr(Size) on orphan dir returns ErrIsDir; chmod/timestamps/xattr succeed with Nlink=0.
	sz := int64(10)
	if _, err := pfs.SetAttr(ctx, dstDir.Ino, inofs.SetAttrRequest{Size: &sz}); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("SetAttr(Size) on orphan dir = %v, want ErrIsDir", err)
	}
	newMode := uint32(0o700)
	ts := time.Unix(1_700_000_000, 0)
	updated, err := pfs.SetAttr(ctx, dstDir.Ino, inofs.SetAttrRequest{Mode: &newMode, Atime: &ts, Mtime: &ts})
	if err != nil || updated.Mode != 0o700 || updated.Nlink != 0 || !updated.Mtime.Equal(ts) {
		t.Fatalf("SetAttr(Mode/Time) on orphan dir = (%+v, %v)", updated, err)
	}
	if val, err := pfs.GetXattr(ctx, dstDir.Ino, "user.dirtag"); err != nil || string(val) != "keep" {
		t.Fatalf("GetXattr on orphan dir = (%q, %v), want keep", val, err)
	}

	// Releasing first handle keeps orphan alive; releasing second reclaims orphan & xattrs.
	pfs.ReleaseDirHandle(dstDir.Ino)
	if pfs.OrphanCount() != 1 {
		t.Fatalf("OrphanCount after 1st release = %d, want 1", pfs.OrphanCount())
	}
	if a, err := pfs.GetAttr(ctx, dstDir.Ino); err != nil || a.Nlink != 0 {
		t.Fatalf("GetAttr after 1st release = (%+v, %v), want Nlink=0", a, err)
	}

	pfs.ReleaseDirHandle(dstDir.Ino)
	if pfs.OrphanCount() != 0 {
		t.Fatalf("OrphanCount after final release = %d, want 0", pfs.OrphanCount())
	}
	if pfs.XattrCount() != 0 {
		t.Fatalf("XattrCount after final release = %d, want 0", pfs.XattrCount())
	}
	if _, err := pfs.GetAttr(ctx, dstDir.Ino); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("GetAttr after final release = %v, want ErrNotFound", err)
	}
}

func TestDirOrphanRmdir(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	// 1. Non-empty directory rmdir fails and does NOT create an orphan.
	nonEmpty, err := pfs.Mkdir(ctx, inofs.RootIno, "non-empty", 0o755)
	if err != nil {
		t.Fatalf("mkdir non-empty: %v", err)
	}
	_, cf, err := pfs.Create(ctx, nonEmpty.Ino, "inside.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create inside.txt: %v", err)
	}
	_ = cf.Release(ctx)
	if err := pfs.OpenDirHandle(ctx, nonEmpty.Ino); err != nil {
		t.Fatalf("OpenDirHandle non-empty: %v", err)
	}
	if err := pfs.Rmdir(ctx, inofs.RootIno, "non-empty"); !errors.Is(err, inofs.ErrNotEmpty) {
		t.Fatalf("Rmdir non-empty = %v, want ErrNotEmpty", err)
	}
	if pfs.OrphanCount() != 0 {
		t.Fatalf("failed Rmdir created orphan: count=%d", pfs.OrphanCount())
	}
	pfs.ReleaseDirHandle(nonEmpty.Ino)

	// 2. Empty open directory rmdir preserves fstat with Nlink=0 until closed.
	dir, err := pfs.Mkdir(ctx, inofs.RootIno, "empty-open", 0o755)
	if err != nil {
		t.Fatalf("mkdir empty-open: %v", err)
	}
	if err := pfs.OpenDirHandle(ctx, dir.Ino); err != nil {
		t.Fatalf("OpenDirHandle empty-open: %v", err)
	}
	if err := pfs.Rmdir(ctx, inofs.RootIno, "empty-open"); err != nil {
		t.Fatalf("Rmdir empty-open: %v", err)
	}
	if _, err := pfs.Lookup(ctx, inofs.RootIno, "empty-open"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup removed dir = %v, want ErrNotFound", err)
	}
	got, err := pfs.GetAttr(ctx, dir.Ino)
	if err != nil || got.Kind != inofs.KindDir || got.Nlink != 0 {
		t.Fatalf("orphan rmdir GetAttr = (%+v, %v), want KindDir Nlink=0", got, err)
	}
	entries, err := pfs.ReadDir(ctx, dir.Ino)
	if err != nil || len(entries) != 0 {
		t.Fatalf("orphan rmdir ReadDir = (%+v, %v), want empty", entries, err)
	}
	if _, err := pfs.Lookup(ctx, dir.Ino, "x"); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Lookup in rmdir orphan = %v, want ErrNotFound", err)
	}
	if _, _, err := pfs.Create(ctx, dir.Ino, "x", 0o644, uint32(os.O_RDWR|os.O_CREATE)); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("Create in rmdir orphan = %v, want ErrNotFound", err)
	}
	sz := int64(1)
	if _, err := pfs.SetAttr(ctx, dir.Ino, inofs.SetAttrRequest{Size: &sz}); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("SetAttr(Size) on rmdir orphan = %v, want ErrIsDir", err)
	}

	// Opening another handle on the already-orphaned dir increments handle refcount.
	if err := pfs.OpenDirHandle(ctx, dir.Ino); err != nil {
		t.Fatalf("OpenDirHandle on orphan: %v", err)
	}
	pfs.ReleaseDirHandle(dir.Ino)
	if pfs.OrphanCount() != 1 {
		t.Fatalf("OrphanCount after 1st release = %d, want 1", pfs.OrphanCount())
	}
	pfs.ReleaseDirHandle(dir.Ino)
	if pfs.OrphanCount() != 0 {
		t.Fatalf("OrphanCount after 2nd release = %d, want 0", pfs.OrphanCount())
	}
	if _, err := pfs.GetAttr(ctx, dir.Ino); !errors.Is(err, inofs.ErrNotFound) {
		t.Fatalf("GetAttr after release = %v, want ErrNotFound", err)
	}
}

func TestPosixUtimensatPermissionMatrix(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := New(mem, Config{
		SpillDir:           t.TempDir(),
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: false,
	})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	rootCtx := inofs.WithCaller(ctx, 0, 0)
	ownerCtx := inofs.WithCaller(ctx, 1000, 1000)
	otherCtx := inofs.WithCaller(ctx, 1002, 1002)

	fAttr, fh, err := pfs.Create(ownerCtx, inofs.RootIno, "utime.txt", 0o444, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create utime.txt: %v", err)
	}
	_ = fh.Release(ownerCtx)

	explicit := time.Unix(1_650_000_000, 0)
	now := time.Now()

	// Case 1: Owner sets explicit timestamps on read-only (0444) file -> OK.
	got, err := pfs.SetAttr(ownerCtx, fAttr.Ino, inofs.SetAttrRequest{Atime: &explicit, Mtime: &explicit})
	if err != nil || !got.Atime.Equal(explicit) || !got.Mtime.Equal(explicit) {
		t.Fatalf("owner explicit on 0444 = (%+v, %v), want explicit times", got, err)
	}

	// Case 2: Owner sets UTIME_NOW (both with nil time pointers and with non-nil) on 0444 file -> OK.
	got, err = pfs.SetAttr(ownerCtx, fAttr.Ino, inofs.SetAttrRequest{AtimeNow: true, MtimeNow: true})
	if err != nil || !got.Atime.After(explicit) || !got.Mtime.After(explicit) {
		t.Fatalf("owner NOW(nil) on 0444 = (%+v, %v), want refreshed times", got, err)
	}

	// Case 3: Non-owner WITHOUT write perm (0444) sets UTIME_NOW -> ErrAccess (EACCES).
	if _, err := pfs.SetAttr(otherCtx, fAttr.Ino, inofs.SetAttrRequest{
		Atime:    &now,
		Mtime:    &now,
		AtimeNow: true,
		MtimeNow: true,
	}); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("non-owner NOW on 0444 = %v, want ErrAccess", err)
	}

	// Case 4: Non-owner WITHOUT write perm (0444) sets explicit timestamp -> ErrPermission (EPERM).
	if _, err := pfs.SetAttr(otherCtx, fAttr.Ino, inofs.SetAttrRequest{Mtime: &explicit}); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("non-owner explicit on 0444 = %v, want ErrPermission", err)
	}

	// Make file world-writable (0666).
	m666 := uint32(0o666)
	if _, err := pfs.SetAttr(ownerCtx, fAttr.Ino, inofs.SetAttrRequest{Mode: &m666}); err != nil {
		t.Fatalf("chmod 0666: %v", err)
	}

	// Case 5: Non-owner WITH write perm (0666) sets UTIME_NOW -> OK.
	now2 := time.Now()
	if _, err := pfs.SetAttr(otherCtx, fAttr.Ino, inofs.SetAttrRequest{
		Atime:    &now2,
		Mtime:    &now2,
		AtimeNow: true,
		MtimeNow: true,
	}); err != nil {
		t.Fatalf("non-owner NOW on 0666 = %v, want nil", err)
	}

	// Case 6: Non-owner WITH write perm (0666) sets explicit timestamp (or mixed explicit+NOW) -> ErrPermission (EPERM).
	if _, err := pfs.SetAttr(otherCtx, fAttr.Ino, inofs.SetAttrRequest{Atime: &explicit, Mtime: &explicit}); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("non-owner explicit on 0666 = %v, want ErrPermission", err)
	}
	if _, err := pfs.SetAttr(otherCtx, fAttr.Ino, inofs.SetAttrRequest{
		Atime:    &now2,
		AtimeNow: true,
		Mtime:    &explicit,
	}); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("non-owner mixed(AtimeNow + explicit Mtime) on 0666 = %v, want ErrPermission", err)
	}

	// Root can set explicit and NOW timestamps even on mode 0000.
	m000 := uint32(0o000)
	if _, err := pfs.SetAttr(ownerCtx, fAttr.Ino, inofs.SetAttrRequest{Mode: &m000}); err != nil {
		t.Fatalf("chmod 0000: %v", err)
	}
	if _, err := pfs.SetAttr(rootCtx, fAttr.Ino, inofs.SetAttrRequest{Atime: &explicit, Mtime: &explicit}); err != nil {
		t.Fatalf("root explicit on 0000 = %v, want nil", err)
	}
	if _, err := pfs.SetAttr(rootCtx, fAttr.Ino, inofs.SetAttrRequest{AtimeNow: true, MtimeNow: true}); err != nil {
		t.Fatalf("root NOW on 0000 = %v, want nil", err)
	}
}

type frozenTimeFS struct {
	inofs.BaseFS
	fixedTime time.Time
}

func (f *frozenTimeFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	attr, err := f.Inner.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	attr.Atime = f.fixedTime
	attr.Mtime = f.fixedTime
	attr.Ctime = f.fixedTime
	return attr, nil
}

func (f *frozenTimeFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	attr, err := f.Inner.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	attr.Atime = f.fixedTime
	attr.Mtime = f.fixedTime
	attr.Ctime = f.fixedTime
	return attr, nil
}

func TestPosixRenameAndWriteCtimeUpdates(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	frozen := &frozenTimeFS{
		BaseFS:    inofs.BaseFS{Inner: mem},
		fixedTime: time.Unix(1_600_000_000, 0),
	}
	pfs := New(frozen, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	// 1. Rename onto a non-existent destination bumps src ctime (generic/003).
	f1, fh1, err := pfs.Create(ctx, inofs.RootIno, "file1", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create file1: %v", err)
	}
	ctimeBeforeRename := f1.Ctime
	time.Sleep(10 * time.Millisecond)

	if err := pfs.Rename(ctx, inofs.RootIno, "file1", inofs.RootIno, "file1_renamed", 0); err != nil {
		t.Fatalf("rename file1 -> file1_renamed: %v", err)
	}
	afterRename, err := pfs.GetAttr(ctx, f1.Ino)
	if err != nil || !afterRename.Ctime.After(ctimeBeforeRename) {
		t.Fatalf("rename did not advance src ctime: before=%v after=%v err=%v", ctimeBeforeRename, afterRename.Ctime, err)
	}

	// 2. RENAME_EXCHANGE bumps ctime on BOTH swapped nodes without deleting dst metadata.
	f2, fh2, err := pfs.Create(ctx, inofs.RootIno, "file2", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create file2: %v", err)
	}
	_ = fh2.Release(ctx)
	if err := pfs.SetXattr(ctx, f2.Ino, "user.keep", []byte("yes"), 0); err != nil {
		t.Fatalf("setxattr file2: %v", err)
	}
	c1Before, _ := pfs.GetAttr(ctx, f1.Ino)
	c2Before, _ := pfs.GetAttr(ctx, f2.Ino)
	time.Sleep(10 * time.Millisecond)

	if err := pfs.Rename(ctx, inofs.RootIno, "file1_renamed", inofs.RootIno, "file2", inofs.RenameExchange); err != nil {
		t.Fatalf("RENAME_EXCHANGE: %v", err)
	}
	c1After, err := pfs.GetAttr(ctx, f1.Ino)
	if err != nil || !c1After.Ctime.After(c1Before.Ctime) {
		t.Fatalf("exchange did not advance src ctime: before=%v after=%v err=%v", c1Before.Ctime, c1After.Ctime, err)
	}
	c2After, err := pfs.GetAttr(ctx, f2.Ino)
	if err != nil || !c2After.Ctime.After(c2Before.Ctime) {
		t.Fatalf("exchange did not advance dst ctime: before=%v after=%v err=%v", c2Before.Ctime, c2After.Ctime, err)
	}
	if val, err := pfs.GetXattr(ctx, f2.Ino, "user.keep"); err != nil || string(val) != "yes" {
		t.Fatalf("exchange dropped dst xattr: val=%q err=%v", val, err)
	}

	// 3. posixFile.WriteAt and FS.WriteAt advance BOTH mtime and ctime even when backend timestamps are frozen.
	beforeFileWrite, _ := pfs.GetAttr(ctx, f1.Ino)
	time.Sleep(10 * time.Millisecond)
	if _, err := fh1.WriteAt(ctx, 0, []byte("hello")); err != nil {
		t.Fatalf("fh1.WriteAt: %v", err)
	}
	afterFileWrite, err := pfs.GetAttr(ctx, f1.Ino)
	if err != nil || !afterFileWrite.Mtime.After(beforeFileWrite.Mtime) || !afterFileWrite.Ctime.After(beforeFileWrite.Ctime) {
		t.Fatalf("posixFile.WriteAt did not advance mtime/ctime: before=(%v,%v) after=(%v,%v) err=%v",
			beforeFileWrite.Mtime, beforeFileWrite.Ctime, afterFileWrite.Mtime, afterFileWrite.Ctime, err)
	}
	_ = fh1.Release(ctx)

	time.Sleep(10 * time.Millisecond)
	if _, err := pfs.WriteAt(ctx, f1.Ino, 5, []byte(" world")); err != nil {
		t.Fatalf("pfs.WriteAt: %v", err)
	}
	afterFSWrite, err := pfs.GetAttr(ctx, f1.Ino)
	if err != nil || !afterFSWrite.Mtime.After(afterFileWrite.Mtime) || !afterFSWrite.Ctime.After(afterFileWrite.Ctime) {
		t.Fatalf("FS.WriteAt did not advance mtime/ctime: before=(%v,%v) after=(%v,%v) err=%v",
			afterFileWrite.Mtime, afterFileWrite.Ctime, afterFSWrite.Mtime, afterFSWrite.Ctime, err)
	}

	// 4. Fallocate(modifiesData) advances BOTH mtime and ctime.
	time.Sleep(10 * time.Millisecond)
	if err := pfs.Fallocate(ctx, f1.Ino, 0, 32, 0); err != nil {
		t.Fatalf("Fallocate: %v", err)
	}
	afterFalloc, err := pfs.GetAttr(ctx, f1.Ino)
	if err != nil || !afterFalloc.Mtime.After(afterFSWrite.Mtime) || !afterFalloc.Ctime.After(afterFSWrite.Ctime) {
		t.Fatalf("Fallocate did not advance mtime/ctime: before=(%v,%v) after=(%v,%v) err=%v",
			afterFSWrite.Mtime, afterFSWrite.Ctime, afterFalloc.Mtime, afterFalloc.Ctime, err)
	}
}

func TestPosixRejectsACLXattrs(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	fAttr, fh, err := pfs.Create(ctx, inofs.RootIno, "acl.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create acl.txt: %v", err)
	}
	_ = fh.Release(ctx)

	for _, name := range []string{"system.posix_acl_access", "system.posix_acl_default"} {
		if _, err := pfs.GetXattr(ctx, fAttr.Ino, name); !errors.Is(err, inofs.ErrNotSup) {
			t.Fatalf("GetXattr(%q) = %v, want ErrNotSup", name, err)
		}
		if err := pfs.SetXattr(ctx, fAttr.Ino, name, []byte{2, 0, 0, 0}, 0); !errors.Is(err, inofs.ErrNotSup) {
			t.Fatalf("SetXattr(%q) = %v, want ErrNotSup", name, err)
		}
		if err := pfs.RemoveXattr(ctx, fAttr.Ino, name); !errors.Is(err, inofs.ErrNotSup) {
			t.Fatalf("RemoveXattr(%q) = %v, want ErrNotSup", name, err)
		}
	}

	// Non-ACL xattrs keep working as before.
	for _, tc := range []struct {
		name string
		val  string
	}{
		{"user.foo", "bar"},
		{"trusted.baz", "qux"},
		{"security.custom", "val"},
	} {
		if err := pfs.SetXattr(ctx, fAttr.Ino, tc.name, []byte(tc.val), 0); err != nil {
			t.Fatalf("SetXattr(%q): %v", tc.name, err)
		}
		got, err := pfs.GetXattr(ctx, fAttr.Ino, tc.name)
		if err != nil || string(got) != tc.val {
			t.Fatalf("GetXattr(%q) = (%q, %v), want %q", tc.name, got, err, tc.val)
		}
		if err := pfs.RemoveXattr(ctx, fAttr.Ino, tc.name); err != nil {
			t.Fatalf("RemoveXattr(%q): %v", tc.name, err)
		}
	}
}

func TestPosixNonOwnerTruncateWithKernelMtimeAllowed(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	pfs := New(mem, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	rootCtx := inofs.WithCaller(ctx, 0, 0)
	dirMode := uint32(0o777)
	if _, err := pfs.SetAttr(rootCtx, inofs.RootIno, inofs.SetAttrRequest{Mode: &dirMode}); err != nil {
		t.Fatalf("chmod root: %v", err)
	}

	ownerCtx := inofs.WithCaller(ctx, 99, 99)
	writerCtx := inofs.WithCaller(ctx, 100, 99)
	fAttr, fh, err := pfs.Create(ownerCtx, inofs.RootIno, "shared-trunc.txt", 0o660, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := fh.WriteAt(ownerCtx, 0, []byte("0123456789")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = fh.Release(ownerCtx)

	// Linux FUSE with FUSE_CAP_WRITEBACK_CACHE sends Size + explicit Mtime (no MTIME_NOW)
	// on ftruncate. Non-owner with write access must succeed.
	sz := int64(4)
	explicitMT := time.Unix(1700000555, 0).UTC()
	got, err := pfs.SetAttr(writerCtx, fAttr.Ino, inofs.SetAttrRequest{
		Size:  &sz,
		Mtime: &explicitMT,
		ByFH:  true,
	})
	if err != nil {
		t.Fatalf("non-owner ftruncate with kernel mtime failed: %v", err)
	}
	if got.Size != 4 {
		t.Fatalf("size after ftruncate = %d, want 4", got.Size)
	}

	// Standalone utimensat with explicit Mtime (Size == nil) by non-owner must still fail with EPERM.
	if _, err := pfs.SetAttr(writerCtx, fAttr.Ino, inofs.SetAttrRequest{
		Mtime: &explicitMT,
	}); !errors.Is(err, inofs.ErrPermission) {
		t.Fatalf("standalone non-owner explicit mtime err = %v, want ErrPermission", err)
	}
}

func TestPosixDefaultPermissionsAllowsKernelWritebackStrippedUtimensat(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	defUID, defGID := uint32(99), uint32(99)
	pfs := New(mem, Config{
		SpillDir:           t.TempDir(),
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: true,
	})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	ownerCtx := inofs.WithCaller(ctx, 99, 99)
	groupWriterCtx := inofs.WithCaller(ctx, 100, 99)
	fAttr, fh, err := pfs.Create(ownerCtx, inofs.RootIno, "g087.txt", 0o660, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = fh.Release(ownerCtx)

	ts := time.Unix(1_700_000_999, 0).UTC()
	got, err := pfs.SetAttr(groupWriterCtx, fAttr.Ino, inofs.SetAttrRequest{
		Atime: &ts,
		Mtime: &ts,
	})
	if err != nil {
		t.Fatalf("DefaultPermissions=true non-owner explicit timestamp (kernel-validated UTIME_NOW): %v", err)
	}
	if !got.Mtime.Equal(ts) {
		t.Fatalf("Mtime = %v, want %v", got.Mtime, ts)
	}
}

type delayedMaterializeCtimeFS struct {
	inofs.BaseFS
	mu       sync.Mutex
	override map[uint64]inofs.Attr
}

func (f *delayedMaterializeCtimeFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	f.mu.Lock()
	ov, ok := f.override[ino]
	f.mu.Unlock()
	if ok {
		return ov, nil
	}
	return f.Inner.GetAttr(ctx, ino)
}

func TestPosixCreateCtimePinnedAcrossDelayedBatchCreateMaterialization(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	inner := &delayedMaterializeCtimeFS{
		BaseFS:   inofs.BaseFS{Inner: mem},
		override: make(map[uint64]inofs.Attr),
	}
	pfs := New(inner, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfs.Stop(ctx) })

	rootCtx := inofs.WithCaller(ctx, 0, 0)
	fAttr, fh, err := pfs.Create(rootCtx, inofs.RootIno, "deferred.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = fh.Release(rootCtx)
	origCtime := fAttr.Ctime

	// Simulate writeback BatchCreate materializing the file 3s later on the server:
	// Revision stays 1, while server Ctime jumps forward to server_now.
	delayed := fAttr
	delayed.Revision = 1
	delayed.Ctime = origCtime.Add(3 * time.Second)
	inner.mu.Lock()
	inner.override[fAttr.Ino] = delayed
	inner.mu.Unlock()

	got, err := pfs.GetAttr(rootCtx, fAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr after delayed materialization: %v", err)
	}
	if !got.Ctime.Equal(origCtime) {
		t.Fatalf("ctime jumped across delayed materialization: got %v, want %v", got.Ctime, origCtime)
	}

	// Once a real mutation advances Revision > 1, server Ctime updates normally.
	mutated := delayed
	mutated.Revision = 2
	mutated.Ctime = origCtime.Add(5 * time.Second)
	inner.mu.Lock()
	inner.override[fAttr.Ino] = mutated
	inner.mu.Unlock()

	got2, err := pfs.GetAttr(rootCtx, fAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr after revision advance: %v", err)
	}
	if !got2.Ctime.Equal(mutated.Ctime) {
		t.Fatalf("ctime after revision 2 = %v, want %v", got2.Ctime, mutated.Ctime)
	}
	if origCtime.Nanosecond()%int(time.Millisecond) != 0 {
		t.Fatalf("created ctime should be ms-aligned: ctime=%v", origCtime)
	}

	// With a ms-aligned backend (like writeback + remote v2/meta), posix local
	// mtime/ctime floors must not reintroduce sub-millisecond nanoseconds.
	msInner := &frozenTimeFS{
		BaseFS:    inofs.BaseFS{Inner: inofs.NewMemFS()},
		fixedTime: time.Unix(1_700_000_000, 0),
	}
	pfsMS := New(msInner, Config{SpillDir: t.TempDir()})
	t.Cleanup(func() { _ = pfsMS.Stop(ctx) })
	msAttr, msFH, err := pfsMS.Create(rootCtx, inofs.RootIno, "ms.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create ms.txt: %v", err)
	}
	if _, err := msFH.WriteAt(rootCtx, 0, []byte("abc")); err != nil {
		t.Fatalf("write ms.txt: %v", err)
	}
	_ = msFH.Release(rootCtx)
	gotMS, err := pfsMS.GetAttr(rootCtx, msAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr ms.txt: %v", err)
	}
	if gotMS.Mtime.Nanosecond()%int(time.Millisecond) != 0 || gotMS.Ctime.Nanosecond()%int(time.Millisecond) != 0 {
		t.Fatalf("ms-aligned backend timestamps polluted with sub-ms ns: mtime=%v ctime=%v", gotMS.Mtime, gotMS.Ctime)
	}
}
