package published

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
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/posix"
)

type optionalMain struct {
	*fakeMain
	accessCalls      atomic.Int32
	getXattrCalls    atomic.Int32
	setXattrCalls    atomic.Int32
	listXattrCalls   atomic.Int32
	removeXattrCalls atomic.Int32
	mknodCalls       atomic.Int32
	syncCalls        atomic.Int32
	syncErr          error
	mainLocks        inofs.LockFS
	getLkCalls       atomic.Int32
	setLkCalls       atomic.Int32
}

func (m *optionalMain) Access(ctx context.Context, ino uint64, mask uint32) error {
	m.accessCalls.Add(1)
	_, err := m.GetAttr(ctx, ino)
	return err
}

func (m *optionalMain) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	m.getXattrCalls.Add(1)
	if _, err := m.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	if name == "user.missing" {
		return nil, inofs.ErrNoAttr
	}
	return []byte("main-value"), nil
}

func (m *optionalMain) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	m.setXattrCalls.Add(1)
	_, err := m.GetAttr(ctx, ino)
	return err
}

func (m *optionalMain) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	m.listXattrCalls.Add(1)
	if _, err := m.GetAttr(ctx, ino); err != nil {
		return nil, err
	}
	return []string{"user.k"}, nil
}

func (m *optionalMain) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	m.removeXattrCalls.Add(1)
	_, err := m.GetAttr(ctx, ino)
	return err
}

func (m *optionalMain) Mknod(ctx context.Context, parent uint64, name string, mode, rdev uint32) (inofs.Attr, error) {
	m.mknodCalls.Add(1)
	if inofs.KindFromMode(mode) != inofs.KindRegular {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	attr, fh, err := m.mem.Create(ctx, parent, name, mode&0o7777, uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL))
	if err != nil {
		return inofs.Attr{}, err
	}
	if fh != nil {
		_ = fh.Release(ctx)
	}
	return attr, nil
}

func (m *optionalMain) SyncRemote(context.Context, uint64) error {
	m.syncCalls.Add(1)
	return m.syncErr
}

func (m *optionalMain) GetLk(ctx context.Context, ino uint64, lk inofs.FileLock) (inofs.FileLock, bool, error) {
	m.getLkCalls.Add(1)
	return m.mainLocks.GetLk(ctx, ino, lk)
}

func (m *optionalMain) SetLk(ctx context.Context, ino uint64, lk inofs.FileLock, blocking bool) error {
	m.setLkCalls.Add(1)
	return m.mainLocks.SetLk(ctx, ino, lk, blocking)
}

type countingBatchMain struct {
	*fakeMain
	batchCreateCalls atomic.Int32
	batchWriteCalls  atomic.Int32
	batchReadCalls   atomic.Int32
	mu               sync.Mutex
	lastBatch        []inofs.BatchCreateItem
	lastBatchRead    []uint64
}

func (m *countingBatchMain) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	m.batchCreateCalls.Add(1)
	m.mu.Lock()
	m.lastBatch = append([]inofs.BatchCreateItem(nil), items...)
	m.mu.Unlock()
	return m.mem.BatchCreate(ctx, items)
}

func (m *countingBatchMain) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	m.batchWriteCalls.Add(1)
	return m.mem.WriteSegments(ctx, ino, segments, expectedSize)
}

func (m *countingBatchMain) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	m.batchReadCalls.Add(1)
	m.mu.Lock()
	m.lastBatchRead = append([]uint64(nil), inos...)
	m.mu.Unlock()
	return m.mem.BatchRead(ctx, inos)
}

type batchReadSpyBranch struct {
	*fakeBranch
	reads    atomic.Int32
	mu       sync.Mutex
	lastInos []uint64
}

type mainReadOnlyErrFS struct {
	*fakeMain
	writeCalls atomic.Int32
}

func (m *mainReadOnlyErrFS) WriteAt(context.Context, uint64, int64, []byte) (int, error) {
	m.writeCalls.Add(1)
	return 0, inofs.ErrReadOnly
}

func (b *batchReadSpyBranch) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	b.reads.Add(1)
	b.mu.Lock()
	b.lastInos = append([]uint64(nil), inos...)
	b.mu.Unlock()
	return b.mem.BatchRead(ctx, inos)
}

func newCustomTestRouter(t *testing.T, main inofs.Filesystem, branches ...inofs.Filesystem) *Router {
	t.Helper()
	var next atomic.Int32
	cfg := Config{
		Main: main,
		newBranch: func(spec TargetSpec) (inofs.Filesystem, error) {
			i := int(next.Add(1) - 1)
			if i >= len(branches) {
				return nil, fmt.Errorf("unexpected target %s generation %d", spec.FSID, spec.Generation)
			}
			return branches[i], nil
		},
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("published.New: %v", err)
	}
	t.Cleanup(func() { _ = r.Stop(context.Background()) })
	return r
}

func bindCustomTarget(t *testing.T, r *Router, path string) *Target {
	t.Helper()
	target, err := r.NewTarget(TargetSpec{FSID: "drive_a"})
	if err != nil {
		t.Fatalf("NewTarget: %v", err)
	}
	plan, err := r.ResolveBindingPath(context.Background(), path)
	if err != nil {
		t.Fatalf("ResolveBindingPath(%s): %v", path, err)
	}
	if err := r.ActivateBindingPlan(target, plan); err != nil {
		t.Fatalf("ActivateBindingPlan(%s): %v", path, err)
	}
	return target
}

func TestPublishedAccessAndXattrInterfaces(t *testing.T) {
	ctx := context.Background()
	uid, gid := uint32(1000), uint32(1000)
	ownerCtx := inofs.WithCaller(ctx, uid, gid)
	otherCtx := inofs.WithCaller(ctx, 2000, 2000)

	t.Run("published and synthetic read-only semantics", func(t *testing.T) {
		main := newFakeMain()
		seedMainDir(t, main, inofs.RootIno, "outer")
		branch := newFakeBranch()
		tool := seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
		mode := uint32(0o400)
		if _, err := branch.mem.SetAttr(ctx, tool.Ino, inofs.SetAttrRequest{Mode: &mode}); err != nil {
			t.Fatalf("chmod branch tool: %v", err)
		}
		readOnly := NewReadOnlyState(false)
		r := newTestRouter(t, main, func(cfg *Config) {
			cfg.DefaultUID = &uid
			cfg.DefaultGID = &gid
			cfg.ReadOnly = readOnly
		}, branch)
		bindTestTarget(t, r, branch, "/outer/go")
		outerAttr, _ := r.Lookup(ctx, inofs.RootIno, "outer")
		pRoot, _ := r.Lookup(ctx, outerAttr.Ino, "go")
		pubTool, _ := r.Lookup(ctx, pRoot.Ino, "tool.txt")

		if err := r.Access(ownerCtx, pubTool.Ino, inofs.AccessR); err != nil {
			t.Fatalf("owner Access(R) published = %v, want nil", err)
		}
		requireErr(t, "other Access(R) published", r.Access(otherCtx, pubTool.Ino, inofs.AccessR), inofs.ErrAccess)
		requireErr(t, "owner Access(W) published", r.Access(ownerCtx, pubTool.Ino, inofs.AccessW), inofs.ErrReadOnly)
		if err := r.Access(ctx, pubTool.Ino, inofs.AccessR); err != nil {
			t.Fatalf("callerless Access(R) published = %v, want nil", err)
		}
		requireErr(t, "callerless Access(W) published", r.Access(ctx, pubTool.Ino, inofs.AccessW), inofs.ErrReadOnly)
		if err := r.Access(ownerCtx, pRoot.Ino, inofs.AccessR|inofs.AccessX); err != nil {
			t.Fatalf("Access(RX) P root = %v, want nil", err)
		}
		requireErr(t, "Access(W) P root", r.Access(ownerCtx, pRoot.Ino, inofs.AccessW), inofs.ErrReadOnly)

		if _, err := r.GetXattr(ctx, pubTool.Ino, "user.k"); !errors.Is(err, inofs.ErrNoAttr) {
			t.Fatalf("GetXattr published = %v, want ErrNoAttr", err)
		}
		requireErr(t, "GetXattr published empty name", func() error {
			_, err := r.GetXattr(ctx, pubTool.Ino, "")
			return err
		}(), inofs.ErrInvalid)
		names, err := r.ListXattr(ctx, pubTool.Ino)
		if err != nil || len(names) != 0 {
			t.Fatalf("ListXattr published = (%v, %v), want empty nil", names, err)
		}
		requireErr(t, "SetXattr published", r.SetXattr(ctx, pubTool.Ino, "user.k", []byte("v"), 0), inofs.ErrReadOnly)
		requireErr(t, "RemoveXattr published", r.RemoveXattr(ctx, pubTool.Ino, "user.k"), inofs.ErrReadOnly)

		unknown := uint64(inofs.PublishedInoBase + 10)
		if _, err := r.GetXattr(ctx, unknown, "user.k"); !errors.Is(err, inofs.ErrStale) {
			t.Fatalf("GetXattr unknown published = %v, want ErrStale", err)
		}
		if _, err := r.ListXattr(ctx, unknown); !errors.Is(err, inofs.ErrStale) {
			t.Fatalf("ListXattr unknown published = %v, want ErrStale", err)
		}
		requireErr(t, "SetXattr unknown published", r.SetXattr(ctx, unknown, "user.k", nil, 0), inofs.ErrReadOnly)

		readOnly.Latch()
		requireErr(t, "Access(W) Main after latch", r.Access(ownerCtx, inofs.RootIno, inofs.AccessW), inofs.ErrReadOnly)
		if err := r.Access(ownerCtx, inofs.RootIno, inofs.AccessR); err != nil {
			t.Fatalf("Access(R) Main after latch = %v, want nil", err)
		}
	})

	t.Run("synthetic ancestor", func(t *testing.T) {
		main := newFakeMain()
		branch := newFakeBranch()
		seedFile(t, branch.mem, inofs.RootIno, "tool", "tool")
		r := newTestRouter(t, main, func(cfg *Config) {
			cfg.DefaultUID = &uid
			cfg.DefaultGID = &gid
		}, branch)
		bindTestTarget(t, r, branch, "/missing/go")
		synth, _ := r.Lookup(ctx, inofs.RootIno, "missing")
		if err := r.Access(ownerCtx, synth.Ino, inofs.AccessR|inofs.AccessX); err != nil {
			t.Fatalf("Access(RX) synthetic = %v, want nil", err)
		}
		requireErr(t, "Access(W) synthetic", r.Access(ownerCtx, synth.Ino, inofs.AccessW), inofs.ErrReadOnly)
		if _, err := r.GetXattr(ctx, synth.Ino, "user.k"); !errors.Is(err, inofs.ErrNoAttr) {
			t.Fatalf("GetXattr synthetic = %v, want ErrNoAttr", err)
		}
		if names, err := r.ListXattr(ctx, synth.Ino); err != nil || len(names) != 0 {
			t.Fatalf("ListXattr synthetic = (%v, %v), want empty nil", names, err)
		}
		requireErr(t, "SetXattr synthetic", r.SetXattr(ctx, synth.Ino, "user.k", nil, 0), inofs.ErrReadOnly)
		requireErr(t, "RemoveXattr synthetic", r.RemoveXattr(ctx, synth.Ino, "user.k"), inofs.ErrReadOnly)
	})

	t.Run("main capability forwarding and fallback", func(t *testing.T) {
		main := &optionalMain{fakeMain: newFakeMain()}
		file := seedFile(t, main.mem, inofs.RootIno, "main.txt", "main")
		readOnly := NewReadOnlyState(false)
		r := newTestRouter(t, main, func(cfg *Config) { cfg.ReadOnly = readOnly })

		if err := r.Access(ownerCtx, file.Ino, inofs.AccessR); err != nil {
			t.Fatalf("Main Access(R) = %v, want nil", err)
		}
		if got := main.accessCalls.Load(); got != 1 {
			t.Fatalf("Main AccessFS calls = %d, want 1", got)
		}
		if err := r.Access(ownerCtx, file.Ino, inofs.AccessW); err != nil {
			t.Fatalf("Main Access(W) = %v, want nil", err)
		}
		if got := main.accessCalls.Load(); got != 2 {
			t.Fatalf("Main AccessFS calls = %d, want 2", got)
		}

		val, err := r.GetXattr(ctx, file.Ino, "user.k")
		if err != nil || string(val) != "main-value" {
			t.Fatalf("Main GetXattr = (%q, %v), want main-value", val, err)
		}
		if _, err := r.GetXattr(ctx, file.Ino, "user.missing"); !errors.Is(err, inofs.ErrNoAttr) {
			t.Fatalf("Main missing GetXattr = %v, want ErrNoAttr", err)
		}
		if got := main.getXattrCalls.Load(); got != 2 {
			t.Fatalf("Main GetXattr calls = %d, want 2", got)
		}
		names, err := r.ListXattr(ctx, file.Ino)
		if err != nil || len(names) != 1 || names[0] != "user.k" {
			t.Fatalf("Main ListXattr = (%v, %v)", names, err)
		}
		if err := r.SetXattr(ctx, file.Ino, "user.k", []byte("v"), 0); err != nil {
			t.Fatalf("Main SetXattr = %v", err)
		}
		if err := r.RemoveXattr(ctx, file.Ino, "user.k"); err != nil {
			t.Fatalf("Main RemoveXattr = %v", err)
		}
		if main.setXattrCalls.Load() != 1 || main.removeXattrCalls.Load() != 1 || main.listXattrCalls.Load() != 1 {
			t.Fatalf("Main xattr calls set=%d remove=%d list=%d", main.setXattrCalls.Load(), main.removeXattrCalls.Load(), main.listXattrCalls.Load())
		}

		readOnly.Latch()
		requireErr(t, "Main Access(W) after latch", r.Access(ownerCtx, file.Ino, inofs.AccessW), inofs.ErrReadOnly)
		if got := main.accessCalls.Load(); got != 2 {
			t.Fatalf("Main AccessFS called after latch: %d", got)
		}
		requireErr(t, "Main SetXattr after latch", r.SetXattr(ctx, file.Ino, "user.k", nil, 0), inofs.ErrReadOnly)
		requireErr(t, "Main RemoveXattr after latch", r.RemoveXattr(ctx, file.Ino, "user.k"), inofs.ErrReadOnly)
		if main.setXattrCalls.Load() != 1 || main.removeXattrCalls.Load() != 1 {
			t.Fatal("Main Set/RemoveXattr reached Main after latch")
		}
		if _, err := r.GetXattr(ctx, file.Ino, "user.k"); err != nil {
			t.Fatalf("Main GetXattr after latch = %v", err)
		}

		plain := newFakeMain()
		plainFile := seedFile(t, plain.mem, inofs.RootIno, "plain.txt", "x")
		rp := newTestRouter(t, plain, nil)
		if _, err := rp.GetXattr(ctx, plainFile.Ino, "user.k"); !errors.Is(err, inofs.ErrNoAttr) {
			t.Fatalf("fallback GetXattr = %v, want ErrNoAttr", err)
		}
		if names, err := rp.ListXattr(ctx, plainFile.Ino); err != nil || len(names) != 0 {
			t.Fatalf("fallback ListXattr = (%v, %v)", names, err)
		}
		if err := rp.SetXattr(ctx, plainFile.Ino, "user.k", nil, 0); !errors.Is(err, inofs.ErrNotSup) {
			t.Fatalf("fallback SetXattr = %v, want ErrNotSup", err)
		}
		if err := rp.RemoveXattr(ctx, plainFile.Ino, "user.k"); !errors.Is(err, inofs.ErrNoAttr) {
			t.Fatalf("fallback RemoveXattr = %v, want ErrNoAttr", err)
		}
	})
}

func TestPublishedMknodAndFallocateInterfaces(t *testing.T) {
	ctx := context.Background()

	t.Run("guards, priority, and Main forwarding", func(t *testing.T) {
		main := newFakeMain()
		outer := seedMainDir(t, main, inofs.RootIno, "outer")
		oldP := seedMainDir(t, main, outer.Ino, "go")
		oldFile := seedFile(t, main.mem, oldP.Ino, "old.txt", "old")
		outside := seedFile(t, main.mem, outer.Ino, "outside.txt", "outside")
		branch := newFakeBranch()
		seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
		readOnly := NewReadOnlyState(false)
		r := newTestRouter(t, main, func(cfg *Config) { cfg.ReadOnly = readOnly }, branch)
		for _, path := range [][]string{{"outer"}, {"outer", "go"}, {"outer", "go", "old.txt"}} {
			cur := inofs.RootIno
			for _, part := range path {
				attr, err := r.Lookup(ctx, cur, part)
				if err != nil {
					t.Fatalf("observe %v: %v", path, err)
				}
				cur = attr.Ino
			}
		}
		r.PinIno(oldP.Ino)
		r.PinIno(oldFile.Ino)
		bindTestTarget(t, r, branch, "/outer/go")
		pRoot, _ := r.Lookup(ctx, outer.Ino, "go")
		tool, _ := r.Lookup(ctx, pRoot.Ino, "tool.txt")

		_, err := r.Mknod(ctx, outer.Ino, "go", syscall.S_IFREG|0o644, 0)
		requireErr(t, "Mknod at P", err, inofs.ErrExist)
		_, err = r.Mknod(ctx, pRoot.Ino, "x", syscall.S_IFREG|0o644, 0)
		requireErr(t, "Mknod under Published", err, inofs.ErrReadOnly)
		_, err = r.Mknod(ctx, oldP.Ino, "x", syscall.S_IFREG|0o644, 0)
		requireErr(t, "Mknod under shadowed Main", err, inofs.ErrReadOnly)
		_, err = r.Mknod(ctx, outer.Ino, "bad/name", syscall.S_IFREG|0o644, 0)
		requireErr(t, "Mknod invalid name", err, inofs.ErrInvalid)
		_, err = r.Mknod(ctx, outer.Ino, "fifo", syscall.S_IFIFO|0o644, 0)
		requireErr(t, "Mknod unsupported Main special", err, inofs.ErrNoSys)

		created, err := r.Mknod(ctx, outer.Ino, "regular.txt", syscall.S_IFREG|0o644, 0)
		if err != nil || created.Ino == 0 || inofs.IsPublishedIno(created.Ino) {
			t.Fatalf("Mknod regular = (%+v, %v), want Main inode", created, err)
		}
		if _, err := main.mem.Lookup(ctx, outer.Ino, "regular.txt"); err != nil {
			t.Fatalf("Mknod regular file missing from Main: %v", err)
		}

		requireErr(t, "Fallocate Published", r.Fallocate(ctx, tool.Ino, 0, 4096, 0), inofs.ErrReadOnly)
		requireErr(t, "Fallocate Published directory", r.Fallocate(ctx, pRoot.Ino, 0, 4096, 0), inofs.ErrReadOnly)
		requireErr(t, "Fallocate shadowed Main", r.Fallocate(ctx, oldFile.Ino, 0, 4096, 0), inofs.ErrReadOnly)
		if err := r.Fallocate(ctx, outside.Ino, 0, 4096, 0); err != nil {
			t.Fatalf("Fallocate Main = %v, want nil", err)
		}
		attr, _ := main.mem.GetAttr(ctx, outside.Ino)
		if attr.Size != 4096 {
			t.Fatalf("Fallocate Main size = %d, want 4096", attr.Size)
		}

		readOnly.Latch()
		_, err = r.Mknod(ctx, outer.Ino, "blocked", syscall.S_IFREG|0o644, 0)
		requireErr(t, "Mknod after latch", err, inofs.ErrReadOnly)
		requireErr(t, "Fallocate after latch", r.Fallocate(ctx, outside.Ino, 0, 4096, 0), inofs.ErrReadOnly)
	})

	t.Run("synthetic parent and optional SpecialFS forwarding", func(t *testing.T) {
		main := &optionalMain{fakeMain: newFakeMain()}
		outer := seedMainDir(t, main.fakeMain, inofs.RootIno, "outer")
		readOnly := NewReadOnlyState(false)
		r := newCustomTestRouter(t, main)
		r.readOnly = readOnly
		if _, err := r.Mknod(ctx, outer.Ino, "via-special.txt", syscall.S_IFREG|0o644, 0); err != nil {
			t.Fatalf("Mknod optional Main = %v", err)
		}
		if got := main.mknodCalls.Load(); got != 1 {
			t.Fatalf("optional Main Mknod calls = %d, want 1", got)
		}
		if _, err := main.mem.Lookup(ctx, outer.Ino, "via-special.txt"); err != nil {
			t.Fatalf("optional Main Mknod file missing: %v", err)
		}
		readOnly.Latch()
		_, err := r.Mknod(ctx, outer.Ino, "blocked.txt", syscall.S_IFREG|0o644, 0)
		requireErr(t, "optional Main Mknod after latch", err, inofs.ErrReadOnly)
		if got := main.mknodCalls.Load(); got != 1 {
			t.Fatalf("optional Main Mknod called after latch: %d", got)
		}

		main2 := newFakeMain()
		branch := newFakeBranch()
		r2 := newTestRouter(t, main2, nil, branch)
		bindTestTarget(t, r2, branch, "/missing/go")
		synth, _ := r2.Lookup(ctx, inofs.RootIno, "missing")
		_, err = r2.Mknod(ctx, synth.Ino, "x", syscall.S_IFREG|0o644, 0)
		requireErr(t, "Mknod under synthetic", err, inofs.ErrReadOnly)
	})
}

func TestPublishedLockInterface(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	outer := seedMainDir(t, main, inofs.RootIno, "outer")
	oldP := seedMainDir(t, main, outer.Ino, "go")
	oldFile := seedFile(t, main.mem, oldP.Ino, "old.txt", "old")
	outside := seedFile(t, main.mem, inofs.RootIno, "outside.txt", "outside")
	unseenDir := seedMainDir(t, main, inofs.RootIno, "unseen")
	unseenFile := seedFile(t, main.mem, unseenDir.Ino, "file.txt", "unseen")
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
	readOnly := NewReadOnlyState(false)
	r := newTestRouter(t, main, func(cfg *Config) { cfg.ReadOnly = readOnly }, branch)
	for _, path := range [][]string{{"outer"}, {"outer", "go"}, {"outer", "go", "old.txt"}} {
		cur := inofs.RootIno
		for _, part := range path {
			attr, err := r.Lookup(ctx, cur, part)
			if err != nil {
				t.Fatalf("observe %v: %v", path, err)
			}
			cur = attr.Ino
		}
	}
	r.PinIno(oldFile.Ino)
	r.PinIno(unseenDir.Ino)
	r.PinIno(unseenFile.Ino)
	bindTestTarget(t, r, branch, "/outer/go")
	pRoot, _ := r.Lookup(ctx, outer.Ino, "go")
	pubTool, _ := r.Lookup(ctx, pRoot.Ino, "tool.txt")

	rangeLock := func(typ inofs.LockType, owner uint64) inofs.FileLock {
		return inofs.FileLock{Start: 0, End: 99, Type: typ, PID: uint32(owner), Owner: owner}
	}
	requireErr(t, "Published write SetLk", r.SetLk(ctx, pubTool.Ino, rangeLock(inofs.LockWrite, 1), false), inofs.ErrReadOnly)
	if err := r.SetLk(ctx, pubTool.Ino, rangeLock(inofs.LockRead, 1), false); err != nil {
		t.Fatalf("Published read SetLk = %v", err)
	}
	conflict, found, err := r.GetLk(ctx, pubTool.Ino, rangeLock(inofs.LockWrite, 2))
	if err != nil || !found || conflict.Type != inofs.LockRead || conflict.Owner != 1 || conflict.Start != 0 || conflict.End != 99 {
		t.Fatalf("Published GetLk conflict = (%+v, %v, %v)", conflict, found, err)
	}
	if _, found, err := r.GetLk(ctx, pubTool.Ino, rangeLock(inofs.LockRead, 2)); err != nil || found {
		t.Fatalf("Published GetLk shared = (%v, %v), want no conflict", found, err)
	}
	if err := r.SetLk(ctx, pubTool.Ino, rangeLock(inofs.LockRead, 2), false); err != nil {
		t.Fatalf("Published second read SetLk = %v", err)
	}
	badType := rangeLock(inofs.LockRead, 1)
	badType.Type = 99
	requireErr(t, "invalid lock type", r.SetLk(ctx, pubTool.Ino, badType, false), inofs.ErrInvalid)
	badRange := rangeLock(inofs.LockRead, 1)
	badRange.Start, badRange.End = 10, 9
	requireErr(t, "invalid lock range", r.SetLk(ctx, pubTool.Ino, badRange, false), inofs.ErrInvalid)
	if err := r.SetLk(ctx, pubTool.Ino, rangeLock(inofs.LockUnlock, 1), false); err != nil {
		t.Fatalf("Published unlock owner 1 = %v", err)
	}
	if err := r.SetLk(ctx, pubTool.Ino, rangeLock(inofs.LockUnlock, 2), false); err != nil {
		t.Fatalf("Published unlock owner 2 = %v", err)
	}

	if err := r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockWrite, 1), false); err != nil {
		t.Fatalf("Main write SetLk = %v", err)
	}
	if _, found, err := r.GetLk(ctx, outside.Ino, rangeLock(inofs.LockRead, 2)); err != nil || !found {
		t.Fatalf("Main GetLk conflict = (%v, %v), want true", found, err)
	}
	requireErr(t, "Main conflicting read SetLk", r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockRead, 2), false), inofs.ErrAgain)
	_, foundAfter, err := r.GetLk(ctx, outside.Ino, rangeLock(inofs.LockRead, 2))
	if err != nil || !foundAfter {
		t.Fatalf("GetLk modified lock state: found=%v err=%v", foundAfter, err)
	}

	done := make(chan error, 1)
	go func() {
		done <- r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockRead, 2), true)
	}()
	select {
	case err := <-done:
		t.Fatalf("blocking SetLk returned before unlock: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if err := r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockUnlock, 1), false); err != nil {
		t.Fatalf("Main unlock = %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("blocking SetLk after unlock = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocking SetLk did not wake after unlock")
	}
	if err := r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockUnlock, 2), false); err != nil {
		t.Fatalf("Main unlock reader = %v", err)
	}

	waitCtx, cancel := context.WithCancel(ctx)
	if err := r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockWrite, 2), false); err != nil {
		t.Fatalf("Main write SetLk for cancel test = %v", err)
	}
	done = make(chan error, 1)
	go func() {
		done <- r.SetLk(waitCtx, outside.Ino, rangeLock(inofs.LockRead, 3), true)
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled blocking SetLk = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled blocking SetLk did not return")
	}
	if err := r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockUnlock, 2), false); err != nil {
		t.Fatalf("Main unlock after cancel test = %v", err)
	}

	requireErr(t, "shadowed Main write lock", r.SetLk(ctx, oldFile.Ino, rangeLock(inofs.LockWrite, 1), false), inofs.ErrReadOnly)
	if err := r.SetLk(ctx, oldFile.Ino, rangeLock(inofs.LockRead, 1), false); err != nil {
		t.Fatalf("shadowed Main read lock = %v, want nil", err)
	}
	_ = r.SetLk(ctx, oldFile.Ino, rangeLock(inofs.LockUnlock, 1), false)
	requireErr(t, "ambiguous Main write lock", r.SetLk(ctx, unseenFile.Ino, rangeLock(inofs.LockWrite, 1), false), inofs.ErrStale)

	readOnly.Latch()
	requireErr(t, "Main write lock after latch", r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockWrite, 1), false), inofs.ErrReadOnly)
	if err := r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockRead, 1), false); err != nil {
		t.Fatalf("Main read lock after latch = %v, want nil", err)
	}
	if err := r.SetLk(ctx, outside.Ino, rangeLock(inofs.LockUnlock, 1), false); err != nil {
		t.Fatalf("Main unlock after latch = %v, want nil", err)
	}

	t.Run("main lock table carries global locks", func(t *testing.T) {
		lockedMain := &optionalMain{fakeMain: newFakeMain(), mainLocks: posix.New(inofs.NewMemFS(), posix.Config{})}
		lockedFile := seedFile(t, lockedMain.mem, inofs.RootIno, "locked.txt", "data")
		lockedBranch := newFakeBranch()
		seedFile(t, lockedBranch.mem, inofs.RootIno, "pub.txt", "pub")
		lockedRouter := newCustomTestRouter(t, lockedMain, lockedBranch)
		bindCustomTarget(t, lockedRouter, "/pub")
		pubRoot, err := lockedRouter.Lookup(ctx, inofs.RootIno, "pub")
		if err != nil {
			t.Fatalf("lookup P root: %v", err)
		}
		pubFile, err := lockedRouter.Lookup(ctx, pubRoot.Ino, "pub.txt")
		if err != nil {
			t.Fatalf("lookup published file: %v", err)
		}

		requireErr(t, "Published write lock does not delegate", lockedRouter.SetLk(ctx, pubFile.Ino, rangeLock(inofs.LockWrite, 1), false), inofs.ErrReadOnly)
		if got := lockedMain.setLkCalls.Load(); got != 0 {
			t.Fatalf("Published write lock reached Main lock table: %d", got)
		}
		if err := lockedRouter.SetLk(ctx, pubFile.Ino, rangeLock(inofs.LockRead, 1), false); err != nil {
			t.Fatalf("Published read lock = %v", err)
		}
		if err := lockedRouter.SetLk(ctx, lockedFile.Ino, rangeLock(inofs.LockWrite, 2), false); err != nil {
			t.Fatalf("Main write lock through router = %v", err)
		}
		if got := lockedMain.setLkCalls.Load(); got != 2 {
			t.Fatalf("Main lock table SetLk calls = %d, want 2", got)
		}
		if _, found, err := lockedRouter.GetLk(ctx, pubFile.Ino, rangeLock(inofs.LockWrite, 2)); err != nil || !found {
			t.Fatalf("Published lock query through Main table = (%v, %v), want conflict", found, err)
		}
		if got := lockedMain.getLkCalls.Load(); got != 1 {
			t.Fatalf("Main lock table GetLk calls = %d, want 1", got)
		}
	})
}

func TestRouterLocalHeldLockCount(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
	r := newTestRouter(t, main, nil, branch)
	bindTestTarget(t, r, branch, "/outer/go")
	pRoot, err := r.Lookup(ctx, inofs.RootIno, "outer")
	if err != nil {
		t.Fatalf("Lookup outer: %v", err)
	}
	pRoot, err = r.Lookup(ctx, pRoot.Ino, "go")
	if err != nil {
		t.Fatalf("Lookup go: %v", err)
	}
	tool, err := r.Lookup(ctx, pRoot.Ino, "tool.txt")
	if err != nil {
		t.Fatalf("Lookup tool.txt: %v", err)
	}
	lock := inofs.FileLock{Start: 0, End: 9, Type: inofs.LockRead, Owner: 7, PID: 7}
	if err := r.SetLk(ctx, tool.Ino, lock, false); err != nil {
		t.Fatalf("SetLk Published read: %v", err)
	}
	if got := r.LocalHeldLockCount(); got != 1 {
		t.Fatalf("LocalHeldLockCount after read lock = %d, want 1", got)
	}
	lock.Type = inofs.LockUnlock
	if err := r.SetLk(ctx, tool.Ino, lock, false); err != nil {
		t.Fatalf("SetLk unlock: %v", err)
	}
	if got := r.LocalHeldLockCount(); got != 0 {
		t.Fatalf("LocalHeldLockCount after unlock = %d, want 0", got)
	}
}

func TestPublishedBatchAndReadInterfaces(t *testing.T) {
	ctx := context.Background()
	main := &countingBatchMain{fakeMain: newFakeMain()}
	outer := seedMainDir(t, main.fakeMain, inofs.RootIno, "outer")
	oldP := seedMainDir(t, main.fakeMain, outer.Ino, "go")
	oldFile := seedFile(t, main.mem, oldP.Ino, "old.txt", "old")
	docs := seedMainDir(t, main.fakeMain, inofs.RootIno, "docs")
	writeSafe := seedFile(t, main.mem, docs.Ino, "write.txt", "abcde")
	shadowedWrite := seedFile(t, main.mem, oldP.Ino, "shadowed.txt", "shadowed")
	unseenDir := seedMainDir(t, main.fakeMain, inofs.RootIno, "unseen")
	unseenFile := seedFile(t, main.mem, unseenDir.Ino, "file.txt", "unseen")

	branch := &batchReadSpyBranch{fakeBranch: newFakeBranch()}
	tool1 := seedFile(t, branch.mem, inofs.RootIno, "tool1.txt", "tool1")
	tool2 := seedFile(t, branch.mem, inofs.RootIno, "tool2.txt", "tool2")
	if _, err := branch.mem.Mkdir(ctx, inofs.RootIno, "sub", 0o755); err != nil {
		t.Fatalf("branch Mkdir sub: %v", err)
	}

	r := newCustomTestRouter(t, main, branch)
	for _, path := range [][]string{
		{"outer"}, {"outer", "go"}, {"outer", "go", "old.txt"}, {"outer", "go", "shadowed.txt"},
		{"docs"}, {"docs", "write.txt"},
	} {
		cur := inofs.RootIno
		for _, part := range path {
			attr, err := r.Lookup(ctx, cur, part)
			if err != nil {
				t.Fatalf("observe %v: %v", path, err)
			}
			cur = attr.Ino
		}
	}
	r.PinIno(oldP.Ino)
	r.PinIno(oldFile.Ino)
	r.PinIno(shadowedWrite.Ino)
	r.PinIno(unseenDir.Ino)
	r.PinIno(unseenFile.Ino)
	bindCustomTarget(t, r, "/outer/go")
	outerAttr, _ := r.Lookup(ctx, inofs.RootIno, "outer")
	pRoot, _ := r.Lookup(ctx, outerAttr.Ino, "go")
	pubTool1, _ := r.Lookup(ctx, pRoot.Ino, "tool1.txt")
	pubTool2, _ := r.Lookup(ctx, pRoot.Ino, "tool2.txt")
	pubSub, _ := r.Lookup(ctx, pRoot.Ino, "sub")

	items := []inofs.BatchCreateItem{
		{ParentIno: outer.Ino, Name: "safe.txt", Kind: inofs.KindRegular, Mode: 0o644, Data: []byte("hello")},
		{ParentIno: outer.Ino, Name: "go", Kind: inofs.KindRegular, Mode: 0o644},
		{ParentIno: pRoot.Ino, Name: "x", Kind: inofs.KindRegular, Mode: 0o644},
		{ParentIno: oldP.Ino, Name: "x", Kind: inofs.KindRegular, Mode: 0o644},
		{ParentIno: unseenDir.Ino, Name: "x", Kind: inofs.KindRegular, Mode: 0o644},
		{ParentIno: outer.Ino, Name: "bad/name", Kind: inofs.KindRegular, Mode: 0o644},
		{ParentIno: docs.Ino, Name: "safe-dir", Kind: inofs.KindDir, Mode: 0o755},
	}
	results, err := r.BatchCreate(ctx, items)
	if err != nil {
		t.Fatalf("BatchCreate: %v", err)
	}
	if len(results) != len(items) {
		t.Fatalf("BatchCreate results len=%d, want %d", len(results), len(items))
	}
	for i, want := range []error{nil, inofs.ErrExist, inofs.ErrReadOnly, inofs.ErrReadOnly, inofs.ErrStale, inofs.ErrInvalid, nil} {
		if want == nil && results[i].Err != nil {
			t.Fatalf("BatchCreate item %d err=%v, want nil", i, results[i].Err)
		} else if want != nil && !errors.Is(results[i].Err, want) {
			t.Fatalf("BatchCreate item %d err=%v, want %v", i, results[i].Err, want)
		}
	}
	if got := main.batchCreateCalls.Load(); got != 1 {
		t.Fatalf("Main BatchCreate calls = %d, want 1", got)
	}
	main.mu.Lock()
	lastBatch := append([]inofs.BatchCreateItem(nil), main.lastBatch...)
	main.mu.Unlock()
	if len(lastBatch) != 2 || lastBatch[0].Name != "safe.txt" || lastBatch[1].Name != "safe-dir" {
		t.Fatalf("Main received batch = %+v, want only safe.txt and safe-dir", lastBatch)
	}
	if _, err := main.mem.Lookup(ctx, outer.Ino, "safe.txt"); err != nil {
		t.Fatalf("safe batch file missing: %v", err)
	}
	if _, err := main.mem.Lookup(ctx, docs.Ino, "safe-dir"); err != nil {
		t.Fatalf("safe batch dir missing: %v", err)
	}

	requireErr(t, "WriteSegments Published", func() error {
		_, err := r.WriteSegments(ctx, pubTool1.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("x")}}, nil)
		return err
	}(), inofs.ErrReadOnly)
	requireErr(t, "WriteSegments shadowed", func() error {
		_, err := r.WriteSegments(ctx, shadowedWrite.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("x")}}, nil)
		return err
	}(), inofs.ErrReadOnly)
	requireErr(t, "WriteSegments ambiguous", func() error {
		_, err := r.WriteSegments(ctx, unseenFile.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("x")}}, nil)
		return err
	}(), inofs.ErrStale)
	if got := main.batchWriteCalls.Load(); got != 0 {
		t.Fatalf("unsafe WriteSegments reached Main: calls=%d", got)
	}
	updated, err := r.WriteSegments(ctx, writeSafe.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("hello")}}, nil)
	if err != nil || updated.Ino != writeSafe.Ino {
		t.Fatalf("safe WriteSegments = (%+v, %v)", updated, err)
	}
	if got := main.batchWriteCalls.Load(); got != 1 {
		t.Fatalf("Main WriteSegments calls = %d, want 1", got)
	}
	buf := make([]byte, 5)
	if n, err := main.mem.ReadAt(ctx, writeSafe.Ino, 0, buf); err != nil || n != 5 || string(buf) != "hello" {
		t.Fatalf("Main WriteSegments data = (%d, %q, %v)", n, buf[:n], err)
	}

	readData, err := r.BatchRead(ctx, []uint64{writeSafe.Ino, pubTool1.Ino, pubTool2.Ino, pRoot.Ino, pubSub.Ino})
	if err != nil {
		t.Fatalf("BatchRead mixed = %v", err)
	}
	if len(readData) != 3 || string(readData[writeSafe.Ino]) != "hello" || string(readData[pubTool1.Ino]) != "tool1" || string(readData[pubTool2.Ino]) != "tool2" {
		t.Fatalf("BatchRead mixed result = %v", readData)
	}
	main.mu.Lock()
	mainReadInos := append([]uint64(nil), main.lastBatchRead...)
	main.mu.Unlock()
	if len(mainReadInos) != 1 || mainReadInos[0] != writeSafe.Ino {
		t.Fatalf("Main BatchRead received %v, want only %d", mainReadInos, writeSafe.Ino)
	}
	branch.mu.Lock()
	branchReadInos := append([]uint64(nil), branch.lastInos...)
	branch.mu.Unlock()
	if len(branchReadInos) != 2 || branchReadInos[0] != tool1.Ino || branchReadInos[1] != tool2.Ino {
		t.Fatalf("branch BatchRead received %v, want branch-local %d/%d", branchReadInos, tool1.Ino, tool2.Ino)
	}
	if _, leaked := readData[tool1.Ino]; leaked {
		t.Fatal("branch-local inode leaked in BatchRead result")
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.BatchRead(canceledCtx, []uint64{writeSafe.Ino}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled BatchRead = %v, want context.Canceled", err)
	}

	if off, err := r.Lseek(ctx, writeSafe.Ino, 0, inofs.SeekData); err != nil || off != 0 {
		t.Fatalf("Main Lseek(SeekData) = (%d, %v)", off, err)
	}
	if off, err := r.Lseek(ctx, writeSafe.Ino, 0, inofs.SeekHole); err != nil || off != 5 {
		t.Fatalf("Main Lseek(SeekHole) = (%d, %v), want 5", off, err)
	}
	if off, err := r.Lseek(ctx, pubTool1.Ino, 0, inofs.SeekData); err != nil || off != 0 {
		t.Fatalf("Published Lseek(SeekData) = (%d, %v)", off, err)
	}
	if off, err := r.Lseek(ctx, pubTool1.Ino, 0, inofs.SeekHole); err != nil || off != 5 {
		t.Fatalf("Published Lseek(SeekHole) = (%d, %v), want 5", off, err)
	}
	if _, err := r.Lseek(ctx, pRoot.Ino, 0, inofs.SeekData); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("Published root Lseek = %v, want ErrIsDir", err)
	}
	if _, err := r.Lseek(ctx, pubSub.Ino, 0, inofs.SeekData); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("Published subdir Lseek = %v, want ErrIsDir", err)
	}
	if _, err := r.Lseek(ctx, pubTool1.Ino, 5, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("Published Lseek EOF = %v, want ErrNXIO", err)
	}
	if _, err := r.Lseek(ctx, pubTool1.Ino, -1, inofs.SeekData); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("Published Lseek negative = %v, want ErrInvalid", err)
	}
	if _, err := r.Lseek(ctx, pubTool1.Ino, 0, 99); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("Published Lseek bad whence = %v, want ErrInvalid", err)
	}

	r.readOnly.Latch()
	requireErr(t, "WriteSegments after latch", func() error {
		_, err := r.WriteSegments(ctx, writeSafe.Ino, []inofs.WriteSegment{{Offset: 0, Data: []byte("z")}}, nil)
		return err
	}(), inofs.ErrReadOnly)
	if got := main.batchWriteCalls.Load(); got != 1 {
		t.Fatalf("Main WriteSegments after latch = %d, want 1", got)
	}
	latchResults, err := r.BatchCreate(ctx, []inofs.BatchCreateItem{{ParentIno: docs.Ino, Name: "latch-blocked", Kind: inofs.KindRegular, Mode: 0o644}})
	if err != nil || len(latchResults) != 1 || !errors.Is(latchResults[0].Err, inofs.ErrReadOnly) {
		t.Fatalf("BatchCreate after latch = (%+v, %v), want EROFS", latchResults, err)
	}
	if got := main.batchCreateCalls.Load(); got != 1 {
		t.Fatalf("Main BatchCreate after latch = %d, want 1", got)
	}
	if data, err := r.BatchRead(ctx, []uint64{pubTool1.Ino}); err != nil || string(data[pubTool1.Ino]) != "tool1" {
		t.Fatalf("BatchRead after latch = (%v, %v)", data, err)
	}
	if off, err := r.Lseek(ctx, pubTool1.Ino, 0, inofs.SeekHole); err != nil || off != 5 {
		t.Fatalf("Lseek after latch = (%d, %v)", off, err)
	}

	synthMain := &countingBatchMain{fakeMain: newFakeMain()}
	synthBranch := &batchReadSpyBranch{fakeBranch: newFakeBranch()}
	synthRouter := newCustomTestRouter(t, synthMain, synthBranch)
	bindCustomTarget(t, synthRouter, "/missing/go")
	synthDir, err := synthRouter.Lookup(ctx, inofs.RootIno, "missing")
	if err != nil || !inofs.IsPublishedIno(synthDir.Ino) {
		t.Fatalf("synthetic parent lookup = (%+v, %v)", synthDir, err)
	}
	synthResults, err := synthRouter.BatchCreate(ctx, []inofs.BatchCreateItem{{
		ParentIno: synthDir.Ino, Name: "x", Kind: inofs.KindRegular, Mode: 0o644,
	}})
	if err != nil || len(synthResults) != 1 || !errors.Is(synthResults[0].Err, inofs.ErrReadOnly) {
		t.Fatalf("BatchCreate under synthetic = (%+v, %v), want EROFS", synthResults, err)
	}
	if got := synthMain.batchCreateCalls.Load(); got != 0 {
		t.Fatalf("BatchCreate synthetic reached Main: %d", got)
	}
}

func TestPublishedCopyRangePriorityAndRemoteSync(t *testing.T) {
	ctx := context.Background()
	main := newFakeMain()
	outer := seedMainDir(t, main, inofs.RootIno, "outer")
	oldP := seedMainDir(t, main, outer.Ino, "go")
	oldFile := seedFile(t, main.mem, oldP.Ino, "old.txt", "old")
	docs := seedMainDir(t, main, inofs.RootIno, "docs")
	outside := seedFile(t, main.mem, docs.Ino, "outside.txt", "outside")
	safeCopy := seedFile(t, main.mem, docs.Ino, "safe.txt", "abcdefg")
	unseenFile := seedFile(t, main.mem, docs.Ino, "unseen.txt", "unseen")
	branch := newFakeBranch()
	tool := seedFile(t, branch.mem, inofs.RootIno, "tool.txt", "tool")
	seedFile(t, branch.mem, inofs.RootIno, "tool2.txt", "tool2")
	if _, err := branch.mem.Mkdir(ctx, inofs.RootIno, "sub", 0o755); err != nil {
		t.Fatalf("branch Mkdir sub: %v", err)
	}
	readOnly := NewReadOnlyState(false)
	r := newTestRouter(t, main, func(cfg *Config) { cfg.ReadOnly = readOnly }, branch)
	for _, path := range [][]string{
		{"outer"}, {"outer", "go"}, {"outer", "go", "old.txt"}, {"docs"}, {"docs", "outside.txt"}, {"docs", "safe.txt"},
	} {
		cur := inofs.RootIno
		for _, part := range path {
			attr, err := r.Lookup(ctx, cur, part)
			if err != nil {
				t.Fatalf("observe %v: %v", path, err)
			}
			cur = attr.Ino
		}
	}
	r.PinIno(oldFile.Ino)
	r.PinIno(unseenFile.Ino)
	bindTestTarget(t, r, branch, "/outer/go")
	pRoot, _ := r.Lookup(ctx, outer.Ino, "go")
	pubTool, _ := r.Lookup(ctx, pRoot.Ino, "tool.txt")
	pubTool2, _ := r.Lookup(ctx, pRoot.Ino, "tool2.txt")
	pubSub, _ := r.Lookup(ctx, pRoot.Ino, "sub")

	requireCopyErr := func(what string, src, dst uint64, want error) {
		t.Helper()
		_, err := r.CopyFileRange(ctx, src, 0, dst, 0, 2)
		requireErr(t, what, err, want)
	}
	requireCopyErr("Main->Published file", outside.Ino, pubTool.Ino, inofs.ErrReadOnly)
	requireCopyErr("Main->Published root dir", outside.Ino, pRoot.Ino, inofs.ErrIsDir)
	requireCopyErr("Main->Published sub dir", outside.Ino, pubSub.Ino, inofs.ErrIsDir)
	requireCopyErr("Published->Main file", pubTool.Ino, outside.Ino, inofs.ErrCrossDev)
	requireCopyErr("Published->Main dir", pubTool.Ino, docs.Ino, inofs.ErrIsDir)
	requireCopyErr("Published dir->Main", pubSub.Ino, outside.Ino, inofs.ErrIsDir)
	requireCopyErr("Published->shadowed Main", pubTool.Ino, oldFile.Ino, inofs.ErrReadOnly)
	requireCopyErr("Published->ambiguous Main", pubTool.Ino, unseenFile.Ino, inofs.ErrStale)
	requireCopyErr("Main->shadowed Main", outside.Ino, oldFile.Ino, inofs.ErrReadOnly)
	requireCopyErr("Main->ambiguous Main", outside.Ino, unseenFile.Ino, inofs.ErrStale)
	requireCopyErr("Published->Published file", pubTool.Ino, pubTool2.Ino, inofs.ErrReadOnly)
	requireCopyErr("Published->Published dir", pubTool.Ino, pubSub.Ino, inofs.ErrIsDir)

	if _, err := r.CopyFileRange(ctx, outside.Ino, -1, safeCopy.Ino, 0, 2); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative src offset = %v, want ErrInvalid", err)
	}
	if _, err := r.CopyFileRange(ctx, outside.Ino, 0, safeCopy.Ino, 0, -1); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative length = %v, want ErrInvalid", err)
	}
	if n, err := r.CopyFileRange(ctx, outside.Ino, 0, safeCopy.Ino, 0, 0); err != nil || n != 0 {
		t.Fatalf("zero-length CopyFileRange = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := r.CopyFileRange(ctx, outside.Ino, 0, safeCopy.Ino, 0, 7); err != nil || n != 7 {
		t.Fatalf("Main->Main CopyFileRange = (%d, %v), want (7, nil)", n, err)
	}
	buf := make([]byte, 7)
	if n, err := main.mem.ReadAt(ctx, safeCopy.Ino, 0, buf); err != nil || n != 7 || string(buf) != "outside" {
		t.Fatalf("Main->Main copied data = (%d, %q, %v)", n, buf[:n], err)
	}
	pubBuf := make([]byte, 4)
	if n, err := branch.mem.ReadAt(ctx, tool.Ino, 0, pubBuf); err != nil || string(pubBuf[:n]) != "tool" {
		t.Fatalf("Published content changed: (%d, %q, %v)", n, pubBuf[:n], err)
	}

	readOnly.Latch()
	requireCopyErr("Main->Main after latch", outside.Ino, safeCopy.Ino, inofs.ErrReadOnly)
	requireCopyErr("Published->Main after latch", pubTool.Ino, safeCopy.Ino, inofs.ErrReadOnly)

	syncMain := &optionalMain{fakeMain: newFakeMain(), syncErr: errors.New("sync failed")}
	syncFile := seedFile(t, syncMain.mem, inofs.RootIno, "sync.txt", "sync")
	syncBranch := newFakeBranch()
	seedFile(t, syncBranch.mem, inofs.RootIno, "remote.txt", "remote")
	syncRouter := newCustomTestRouter(t, syncMain, syncBranch)
	bindCustomTarget(t, syncRouter, "/sync")
	syncRoot, _ := syncRouter.Lookup(ctx, inofs.RootIno, "sync")
	syncPub, _ := syncRouter.Lookup(ctx, syncRoot.Ino, "remote.txt")
	requireErr(t, "SyncRemote Published", syncRouter.SyncRemote(ctx, syncPub.Ino), inofs.ErrReadOnly)
	if got := syncMain.syncCalls.Load(); got != 0 {
		t.Fatalf("SyncRemote Published reached Main: %d", got)
	}
	if err := syncRouter.SyncRemote(ctx, syncFile.Ino); !errors.Is(err, syncMain.syncErr) {
		t.Fatalf("SyncRemote Main = %v, want forwarded sync error", err)
	}
	if got := syncMain.syncCalls.Load(); got != 1 {
		t.Fatalf("SyncRemote Main calls = %d, want 1", got)
	}

	plain := newFakeMain()
	plainFile := seedFile(t, plain.mem, inofs.RootIno, "plain.txt", "plain")
	plainRouter := newTestRouter(t, plain, nil)
	if err := plainRouter.SyncRemote(ctx, plainFile.Ino); err != nil {
		t.Fatalf("SyncRemote fallback Fsync = %v, want nil", err)
	}
}

func TestRouterLatchesOnMainReadOnlyButNotPublishedErrors(t *testing.T) {
	ctx := context.Background()
	state := NewReadOnlyState(false)
	main := &mainReadOnlyErrFS{fakeMain: newFakeMain()}
	mainFileAttr := seedFile(t, main.mem, inofs.RootIno, "main.txt", "main")
	branch := newFakeBranch()
	seedFile(t, branch.mem, inofs.RootIno, "pub.txt", "pub")
	r := newTestRouter(t, main, func(cfg *Config) { cfg.ReadOnly = state }, branch)
	bindTestTarget(t, r, branch, "/pub")
	pubRoot, err := r.Lookup(ctx, inofs.RootIno, "pub")
	if err != nil {
		t.Fatalf("lookup P root: %v", err)
	}
	pubFile, err := r.Lookup(ctx, pubRoot.Ino, "pub.txt")
	if err != nil {
		t.Fatalf("lookup published file: %v", err)
	}

	_, err = r.WriteAt(ctx, pubFile.Ino, 0, []byte("x"))
	requireErr(t, "Published WriteAt", err, inofs.ErrReadOnly)
	if state.Latched() || state.Active() {
		t.Fatal("Published local EROFS changed mount read-only state")
	}

	openMain, err := r.Open(ctx, mainFileAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("open Main before latch: %v", err)
	}
	_, err = r.WriteAt(ctx, mainFileAttr.Ino, 0, []byte("x"))
	requireErr(t, "Main WriteAt READ_ONLY", err, inofs.ErrReadOnly)
	if !state.Latched() || !state.Active() {
		t.Fatal("Main READ_ONLY did not latch mount")
	}
	if got := main.writeCalls.Load(); got != 1 {
		t.Fatalf("Main WriteAt calls = %d, want 1", got)
	}
	_, err = r.WriteAt(ctx, mainFileAttr.Ino, 0, []byte("y"))
	requireErr(t, "Main WriteAt after latch", err, inofs.ErrReadOnly)
	_, err = openMain.WriteAt(ctx, 0, []byte("z"))
	requireErr(t, "open Main handle WriteAt after latch", err, inofs.ErrReadOnly)
	if got := main.writeCalls.Load(); got != 1 {
		t.Fatalf("latched mount forwarded Main writes: calls=%d, want 1", got)
	}
	if _, err := openMain.ReadAt(ctx, 0, make([]byte, 4)); err != nil {
		t.Fatalf("open Main handle read after latch = %v, want nil", err)
	}
	_ = openMain.Release(ctx)
}
