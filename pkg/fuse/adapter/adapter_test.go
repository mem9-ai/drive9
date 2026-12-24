package adapter

import (
	"bytes"
	"context"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/posix"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

type notifyCall struct {
	kind   string
	node   uint64
	parent uint64
	child  uint64
	name   string
	off    int64
	length int64
}

type mockNotifier struct {
	mu    sync.Mutex
	calls []notifyCall
	gate  chan struct{}
}

func (m *mockNotifier) waitGate() {
	if m.gate != nil {
		<-m.gate
	}
}

func (m *mockNotifier) InodeNotify(node uint64, off int64, length int64) gofuse.Status {
	m.waitGate()
	m.mu.Lock()
	m.calls = append(m.calls, notifyCall{kind: "inode", node: node, off: off, length: length})
	m.mu.Unlock()
	return gofuse.OK
}

func (m *mockNotifier) EntryNotify(parent uint64, name string) gofuse.Status {
	m.waitGate()
	m.mu.Lock()
	m.calls = append(m.calls, notifyCall{kind: "entry", parent: parent, name: name})
	m.mu.Unlock()
	return gofuse.OK
}

func (m *mockNotifier) DeleteNotify(parent uint64, child uint64, name string) gofuse.Status {
	m.waitGate()
	m.mu.Lock()
	m.calls = append(m.calls, notifyCall{kind: "delete", parent: parent, child: child, name: name})
	m.mu.Unlock()
	return gofuse.OK
}

func TestFullStackRawFuseSyscalls(t *testing.T) {
	ctx := context.Background()
	budget := membudget.New(16*1024*1024, membudget.ModeEnforce, nil)
	counters := perf.NewCounters(true)

	mem := inofs.NewMemFS()
	cfs := cache.New(mem, cache.Config{
		Exclusive: true,
		Budget:    budget,
		Perf:      counters,
	})
	wb, err := writeback.New(cfs, writeback.Config{
		Policy:    writeback.PolicyWriteBack,
		SyncMode:  writeback.SyncStrict,
		Exclusive: true,
		Budget:    budget,
		Perf:      counters,
	})
	if err != nil {
		t.Fatalf("new writeback: %v", err)
	}
	pfs := posix.New(wb, posix.Config{SpillDir: t.TempDir()})

	zeroUID := uint32(0)
	zeroGID := uint32(0)
	adapter := New(pfs, Config{
		FSName:      "drive9-test",
		Exclusive:   true,
		AttrTTL:     5 * time.Second,
		EntryTTL:    7 * time.Second,
		NegEntryTTL: 3 * time.Second,
		DefaultUID:  &zeroUID,
		DefaultGID:  &zeroGID,
		Perf:        counters,
	})
	if err := adapter.Start(ctx); err != nil {
		t.Fatalf("start adapter: %v", err)
	}
	if adapter.StartErr() != nil {
		t.Fatalf("StartErr = %v", adapter.StartErr())
	}
	t.Cleanup(func() { _ = adapter.Stop(ctx) })

	// Negative lookup sets NegEntryTTL and returns ENOENT.
	var negOut gofuse.EntryOut
	st := adapter.Lookup(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "missing", &negOut)
	if st != gofuse.ENOENT {
		t.Fatalf("missing lookup status = %v, want ENOENT", st)
	}
	if negOut.EntryTimeout() != 3*time.Second {
		t.Fatalf("neg EntryTimeout = %v, want 3s", negOut.EntryTimeout())
	}

	// Create file with explicit 0:0 default ownership, FOPEN_KEEP_CACHE, and custom TTLs.
	var createOut gofuse.CreateOut
	st = adapter.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
		Mode:     0o644,
	}, "hello.txt", &createOut)
	if st != gofuse.OK {
		t.Fatalf("create status = %v", st)
	}
	if adapter.HandleCount() != 1 {
		t.Fatalf("HandleCount = %d, want 1", adapter.HandleCount())
	}
	if createOut.OpenFlags&gofuse.FOPEN_KEEP_CACHE == 0 {
		t.Fatalf("expected FOPEN_KEEP_CACHE set")
	}
	if createOut.EntryTimeout() != 7*time.Second || createOut.AttrTimeout() != 5*time.Second {
		t.Fatalf("unexpected TTLs: entry=%v attr=%v", createOut.EntryTimeout(), createOut.AttrTimeout())
	}
	if createOut.Uid != 0 || createOut.Gid != 0 {
		t.Fatalf("explicit 0:0 owner not preserved: %+v", createOut.Owner)
	}

	ino := createOut.NodeId
	fh := createOut.Fh

	// Write & Read via FUSE syscalls.
	written, st := adapter.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: ino},
		Fh:       fh,
		Offset:   0,
	}, []byte("hello inode fuse!"))
	if st != gofuse.OK || written != 17 {
		t.Fatalf("write = (%d, %v)", written, st)
	}
	readBuf := make([]byte, 32)
	res, st := adapter.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: ino},
		Fh:       fh,
		Offset:   0,
		Size:     32,
	}, readBuf)
	if st != gofuse.OK {
		t.Fatalf("read status = %v", st)
	}
	gotBytes, st := res.Bytes(readBuf)
	if st != gofuse.OK || string(gotBytes) != "hello inode fuse!" {
		t.Fatalf("read bytes = %q (%v)", gotBytes, st)
	}

	// SetAttr chmod + Fsync + SyncFs (Drain).
	var attrOut gofuse.AttrOut
	st = adapter.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: ino},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o600,
		},
	}, &attrOut)
	if st != gofuse.OK || attrOut.Mode&0o7777 != 0o600 {
		t.Fatalf("setattr mode: st=%v mode=%o", st, attrOut.Mode)
	}
	if st := adapter.Fsync(nil, &gofuse.FsyncIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh}); st != gofuse.OK {
		t.Fatalf("fsync status = %v", st)
	}
	if st := adapter.SyncFs(nil, &gofuse.InHeader{NodeId: inofs.RootIno}); st != gofuse.OK {
		t.Fatalf("syncfs status = %v", st)
	}

	// Xattrs: Set, Get size probe, ERANGE check, Get, List, Remove.
	if st := adapter.SetXAttr(nil, &gofuse.SetXAttrIn{InHeader: gofuse.InHeader{NodeId: ino}}, "user.k", []byte("val123")); st != gofuse.OK {
		t.Fatalf("setxattr: %v", st)
	}
	if sz, st := adapter.GetXAttr(nil, &gofuse.InHeader{NodeId: ino}, "user.k", nil); st != gofuse.OK || sz != 6 {
		t.Fatalf("getxattr probe: sz=%d st=%v", sz, st)
	}
	if sz, st := adapter.GetXAttr(nil, &gofuse.InHeader{NodeId: ino}, "user.k", make([]byte, 2)); st != gofuse.ERANGE || sz != 6 {
		t.Fatalf("getxattr short buf: sz=%d st=%v, want 6 ERANGE", sz, st)
	}
	xbuf := make([]byte, 16)
	if sz, st := adapter.GetXAttr(nil, &gofuse.InHeader{NodeId: ino}, "user.k", xbuf); st != gofuse.OK || string(xbuf[:sz]) != "val123" {
		t.Fatalf("getxattr: %q st=%v", xbuf[:sz], st)
	}
	lbuf := make([]byte, 32)
	if sz, st := adapter.ListXAttr(nil, &gofuse.InHeader{NodeId: ino}, lbuf); st != gofuse.OK || !bytes.Equal(lbuf[:sz], []byte("user.k\x00")) {
		t.Fatalf("listxattr: %q st=%v", lbuf[:sz], st)
	}
	if st := adapter.RemoveXAttr(nil, &gofuse.InHeader{NodeId: ino}, "user.k"); st != gofuse.OK {
		t.Fatalf("removexattr: %v", st)
	}
	if _, st := adapter.GetXAttr(nil, &gofuse.InHeader{NodeId: ino}, "user.k", nil); st != gofuse.ENOATTR {
		t.Fatalf("getxattr missing: st=%v, want ENOATTR", st)
	}

	// Byte-range locks + interruptible SetLkw cancel -> EINTR.
	if st := adapter.SetLk(nil, &gofuse.LkIn{
		InHeader: gofuse.InHeader{NodeId: ino},
		Owner:    11,
		Lk:       gofuse.FileLock{Start: 0, End: 100, Typ: uint32(syscall.F_WRLCK), Pid: 500},
	}); st != gofuse.OK {
		t.Fatalf("setlk owner 11: %v", st)
	}
	var lkOut gofuse.LkOut
	if st := adapter.GetLk(nil, &gofuse.LkIn{
		InHeader: gofuse.InHeader{NodeId: ino},
		Owner:    22,
		Lk:       gofuse.FileLock{Start: 10, End: 20, Typ: uint32(syscall.F_RDLCK), Pid: 600},
	}, &lkOut); st != gofuse.OK || lkOut.Lk.Pid != 500 || lkOut.Lk.Typ != uint32(syscall.F_WRLCK) {
		t.Fatalf("getlk conflict: st=%v lk=%+v", st, lkOut.Lk)
	}
	cancelCh := make(chan struct{})
	close(cancelCh)
	if st := adapter.SetLkw(cancelCh, &gofuse.LkIn{
		InHeader: gofuse.InHeader{NodeId: ino},
		Owner:    22,
		Lk:       gofuse.FileLock{Start: 10, End: 20, Typ: uint32(syscall.F_WRLCK), Pid: 600},
	}); st != gofuse.EINTR {
		t.Fatalf("canceled setlkw: st=%v, want EINTR", st)
	}

	// Mknod FIFO, Symlink + Readlink, OpenDir + ReadDir + ReadDirPlus + ReleaseDir.
	var fifoOut gofuse.EntryOut
	if st := adapter.Mknod(nil, &gofuse.MknodIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Mode:     syscall.S_IFIFO | 0o644,
	}, "pipe1", &fifoOut); st != gofuse.OK {
		t.Fatalf("mknod fifo: %v", st)
	}
	var symOut gofuse.EntryOut
	if st := adapter.Symlink(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "hello.txt", "sym1", &symOut); st != gofuse.OK {
		t.Fatalf("symlink: %v", st)
	}
	if tgt, st := adapter.Readlink(nil, &gofuse.InHeader{NodeId: symOut.NodeId}); st != gofuse.OK || string(tgt) != "hello.txt" {
		t.Fatalf("readlink: %q st=%v", tgt, st)
	}

	var dirOut gofuse.OpenOut
	if st := adapter.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
		t.Fatalf("opendir: %v", st)
	}
	if adapter.DirCount() != 1 {
		t.Fatalf("DirCount = %d, want 1", adapter.DirCount())
	}
	dirBuf := make([]byte, 4096)
	dlist := gofuse.NewDirEntryList(dirBuf, 0)
	if st := adapter.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Fh: dirOut.Fh, Offset: 0}, dlist); st != gofuse.OK {
		t.Fatalf("readdirplus: %v", st)
	}
	if dlist.Offset != 5 { // ".", "..", "hello.txt", "pipe1", "sym1"
		t.Fatalf("readdirplus entries offset = %d, want 5", dlist.Offset)
	}
	adapter.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})
	if adapter.DirCount() != 0 {
		t.Fatalf("DirCount after ReleaseDir = %d, want 0", adapter.DirCount())
	}

	// Deleted-open over FUSE: Unlink hello.txt while open, verify nlink==0 and readable until Release.
	if st := adapter.Unlink(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "hello.txt"); st != gofuse.OK {
		t.Fatalf("unlink open file: %v", st)
	}
	var orphanAttr gofuse.AttrOut
	if st := adapter.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: ino}}, &orphanAttr); st != gofuse.OK || orphanAttr.Nlink != 0 {
		t.Fatalf("orphan getattr: st=%v nlink=%d", st, orphanAttr.Nlink)
	}
	res2, st := adapter.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh, Size: 32}, readBuf)
	if st != gofuse.OK {
		t.Fatalf("orphan read: %v", st)
	}
	b2, _ := res2.Bytes(readBuf)
	if string(b2) != "hello inode fuse!" {
		t.Fatalf("orphan content = %q", b2)
	}

	adapter.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh, LockOwner: 11})
	if adapter.HandleCount() != 0 {
		t.Fatalf("HandleCount after Release = %d, want 0", adapter.HandleCount())
	}

	// StatFs and PerfCounters check.
	var statOut gofuse.StatfsOut
	if st := adapter.StatFs(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, &statOut); st != gofuse.OK || statOut.Blocks == 0 {
		t.Fatalf("statfs: st=%v out=%+v", st, statOut)
	}
	if adapter.PerfCounters() != counters || len(counters.PerfLines()) == 0 {
		t.Fatalf("expected perf counters recorded")
	}
}

func TestAdapterKernelInvalidationAsyncAndDrain(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	adapter := New(mem, Config{})

	gate := make(chan struct{})
	mock := &mockNotifier{gate: gate}
	adapter.mu.Lock()
	adapter.notifier = mock
	adapter.mu.Unlock()

	if err := adapter.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Stop(ctx) })

	hub := mem.EventHub()
	// Non-kernel event must be ignored.
	hub.Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: 99, KernelInvalidate: false})

	// Publish all kernel-invalidating event kinds while notifier is gated.
	hub.Publish(inofs.CacheEvent{Kind: inofs.EventAttrChanged, Ino: 10, KernelInvalidate: true})
	hub.Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: 11, KernelInvalidate: true})
	hub.Publish(inofs.CacheEvent{Kind: inofs.EventEntryChanged, ParentIno: 1, Name: "e1", KernelInvalidate: true})
	hub.Publish(inofs.CacheEvent{Kind: inofs.EventInodeRemoved, ParentIno: 1, Ino: 12, Name: "gone", KernelInvalidate: true})
	hub.Publish(inofs.CacheEvent{Kind: inofs.EventResetAll, KernelInvalidate: true})

	// Drain must wait for gated async notifications to finish.
	drainDone := make(chan error, 1)
	go func() {
		drainDone <- adapter.Drain(ctx)
	}()

	select {
	case err := <-drainDone:
		t.Fatalf("Drain returned before async kernel notifications completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(gate)
	select {
	case err := <-drainDone:
		if err != nil {
			t.Fatalf("Drain failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Drain timed out waiting for kernel notifications")
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.calls) != 5 {
		t.Fatalf("expected 5 kernel notify calls, got %d: %+v", len(mock.calls), mock.calls)
	}

	seen := make(map[string]bool)
	for _, c := range mock.calls {
		switch {
		case c.kind == "inode" && c.node == 10 && c.off == 0 && c.length == 0:
			seen["attr"] = true
		case c.kind == "inode" && c.node == 11 && c.off == 0 && c.length == -1:
			seen["data"] = true
		case c.kind == "entry" && c.parent == 1 && c.name == "e1":
			seen["entry"] = true
		case c.kind == "delete" && c.parent == 1 && c.child == 12 && c.name == "gone":
			seen["delete"] = true
		case c.kind == "inode" && c.node == inofs.RootIno:
			seen["reset"] = true
		}
	}
	for _, k := range []string{"attr", "data", "entry", "delete", "reset"} {
		if !seen[k] {
			t.Fatalf("missing expected kernel notification %q in %+v", k, mock.calls)
		}
	}
}

func TestAdapterReadOnlyRejectsMutations(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	adapter := New(mem, Config{ReadOnly: true})
	if err := adapter.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Stop(ctx) })

	var out gofuse.EntryOut
	if st := adapter.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "d", &out); st != gofuse.EROFS {
		t.Fatalf("ro mkdir = %v, want EROFS", st)
	}
	if st := adapter.Access(nil, &gofuse.AccessIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mask: gofuse.W_OK}); st != gofuse.EROFS {
		t.Fatalf("ro access W_OK = %v, want EROFS", st)
	}
	if st := adapter.Access(nil, &gofuse.AccessIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mask: gofuse.R_OK}); st != gofuse.OK {
		t.Fatalf("ro access R_OK = %v, want OK", st)
	}
}

func TestAdapterPOSIXComplianceFallocateRenameCallerAndZeroMode(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	cfs := cache.New(mem, cache.Config{Exclusive: true})
	wb, err := writeback.New(cfs, writeback.Config{
		Policy:    writeback.PolicyWriteBack,
		SyncMode:  writeback.SyncStrict,
		Exclusive: true,
	})
	if err != nil {
		t.Fatalf("new writeback: %v", err)
	}
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := posix.New(wb, posix.Config{
		SpillDir:   t.TempDir(),
		DefaultUID: &defUID,
		DefaultGID: &defGID,
	})
	a := New(pfs, Config{
		FSName:     "drive9-posix-test",
		Exclusive:  true,
		DefaultUID: &defUID,
		DefaultGID: &defGID,
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	// 1. Explicit mode 0000 create as root (0:0) when DefaultUID/GID is 1000:1000!
	var cOut gofuse.CreateOut
	st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{
			NodeId: inofs.RootIno,
			Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 0, Gid: 0}},
		},
		Flags: uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
		Mode:  0,
	}, "zero.txt", &cOut)
	if st != gofuse.OK {
		t.Fatalf("create zero.txt: %v", st)
	}
	if cOut.Mode&0o7777 != 0 {
		t.Fatalf("create mode 0000 returned %#o, want 0", cOut.Mode&0o7777)
	}
	if cOut.Uid != 0 || cOut.Gid != 0 {
		t.Fatalf("explicit root owner clobbered to %d:%d, want 0:0", cOut.Uid, cOut.Gid)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: cOut.NodeId}, Fh: cOut.Fh})

	// Persist through Drain (BatchCreate -> Cache -> MemFS) and verify mode 0000 + 0:0 survives!
	if err := a.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	var lOut gofuse.EntryOut
	if st := a.Lookup(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "zero.txt", &lOut); st != gofuse.OK {
		t.Fatalf("lookup zero.txt after drain: %v", st)
	}
	if lOut.Mode&0o7777 != 0 || lOut.Uid != 0 || lOut.Gid != 0 {
		t.Fatalf("after drain lookup: mode=%#o owner=%d:%d, want 0 and 0:0", lOut.Mode&0o7777, lOut.Uid, lOut.Gid)
	}

	// 2. Caller propagation & chown preserve sentinel (^uint32(0)).
	var sOut gofuse.AttrOut
	st = a.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{
				NodeId: cOut.NodeId,
				Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 0, Gid: 0}},
			},
			Valid: gofuse.FATTR_UID | gofuse.FATTR_GID,
			Owner: gofuse.Owner{Uid: 65534, Gid: 65533},
		},
	}, &sOut)
	if st != gofuse.OK || sOut.Uid != 65534 || sOut.Gid != 65533 {
		t.Fatalf("chown 65534:65533: st=%v owner=%d:%d", st, sOut.Uid, sOut.Gid)
	}
	// Non-owner chown(-1, -1) succeeds without modifying owner.
	st = a.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{
				NodeId: cOut.NodeId,
				Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 1234, Gid: 1234}},
			},
			Valid: gofuse.FATTR_UID | gofuse.FATTR_GID,
			Owner: gofuse.Owner{Uid: ^uint32(0), Gid: ^uint32(0)},
		},
	}, &sOut)
	if st != gofuse.OK || sOut.Uid != 65534 || sOut.Gid != 65533 {
		t.Fatalf("chown(-1,-1): st=%v owner=%d:%d", st, sOut.Uid, sOut.Gid)
	}

	// 3. Fallocate: FallocZeroRange works, unsupported flag returns EOPNOTSUPP (NEVER ENOSYS),
	//    and subsequent Fallocate(mode=0) still works!
	var fOut gofuse.CreateOut
	st = a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "falloc.bin", &fOut)
	if st != gofuse.OK {
		t.Fatalf("create falloc.bin: %v", st)
	}
	if _, st := a.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: fOut.NodeId}, Fh: fOut.Fh}, []byte("abcdef")); st != gofuse.OK {
		t.Fatalf("write falloc.bin: %v", st)
	}
	if st := a.Fallocate(nil, &gofuse.FallocateIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId},
		Offset:   2,
		Length:   8,
		Mode:     inofs.FallocZeroRange,
	}); st != gofuse.OK {
		t.Fatalf("fallocate zero_range = %v, want OK", st)
	}
	// Unsupported FALLOC_FL_COLLAPSE_RANGE (0x08) must return EOPNOTSUPP, NOT ENOSYS.
	if st := a.Fallocate(nil, &gofuse.FallocateIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId},
		Offset:   0,
		Length:   4,
		Mode:     0x08,
	}); st != gofuse.Status(syscall.EOPNOTSUPP) || st == gofuse.ENOSYS {
		t.Fatalf("unsupported fallocate = %v, want EOPNOTSUPP (never ENOSYS)", st)
	}
	if st := a.Fallocate(nil, &gofuse.FallocateIn{
		InHeader: gofuse.InHeader{NodeId: fOut.NodeId},
		Offset:   0,
		Length:   16,
		Mode:     0,
	}); st != gofuse.OK {
		t.Fatalf("subsequent fallocate(mode=0) = %v, want OK", st)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fOut.NodeId}, Fh: fOut.Fh})

	// 4. Rename with RENAME_WHITEOUT returns EINVAL (never ENOSYS).
	if st := a.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Newdir:   inofs.RootIno,
		Flags:    inofs.RenameWhiteout,
	}, "falloc.bin", "falloc2.bin"); st != gofuse.EINVAL || st == gofuse.ENOSYS {
		t.Fatalf("rename whiteout = %v, want EINVAL (never ENOSYS)", st)
	}
}

func TestAdapterAccessOpenDirAndTruncatePermissions(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := posix.New(mem, posix.Config{
		SpillDir:           t.TempDir(),
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: false,
	})
	a := New(pfs, Config{
		FSName:             "drive9-perm-test",
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: false,
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	user := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}

	// Create 0444 file and write on the creating fd.
	var cOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno, Caller: user},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o444,
	}, "ro.txt", &cOut); st != gofuse.OK {
		t.Fatalf("create ro.txt: %v", st)
	}
	if _, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: user},
		Fh:       cOut.Fh,
	}, []byte("abcdef")); st != gofuse.OK {
		t.Fatalf("write ro.txt: %v", st)
	}

	// Access checks W_OK -> EACCES, R_OK -> OK, X_OK -> EACCES.
	if st := a.Access(nil, &gofuse.AccessIn{
		InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: user},
		Mask:     gofuse.W_OK,
	}); st != gofuse.EACCES {
		t.Fatalf("Access(W_OK) on 0444 = %v, want EACCES", st)
	}
	if st := a.Access(nil, &gofuse.AccessIn{
		InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: user},
		Mask:     gofuse.R_OK,
	}); st != gofuse.OK {
		t.Fatalf("Access(R_OK) on 0444 = %v, want OK", st)
	}

	// Path-based truncate (no FATTR_FH, Fh==0) fails with EACCES; fd-based ftruncate (FATTR_FH) succeeds!
	var attrOut gofuse.AttrOut
	if st := a.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: user},
			Valid:    gofuse.FATTR_SIZE,
			Size:     2,
		},
	}, &attrOut); st != gofuse.EACCES {
		t.Fatalf("truncate (no FH) on 0444 = %v, want EACCES", st)
	}
	if st := a.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: user},
			Valid:    gofuse.FATTR_SIZE | gofuse.FATTR_FH,
			Fh:       cOut.Fh,
			Size:     3,
		},
	}, &attrOut); st != gofuse.OK || attrOut.Size != 3 {
		t.Fatalf("ftruncate (with FH) on 0444 = (%v, size=%d), want (OK, 3)", st, attrOut.Size)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: user}, Fh: cOut.Fh})

	// OpenDir on chmod 0000 dir returns EACCES; chmod 0444 dir returns OK.
	var dOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno, Caller: user},
		Mode:     0o755,
	}, "secret", &dOut); st != gofuse.OK {
		t.Fatalf("mkdir secret: %v", st)
	}
	if st := a.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: user},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o000,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("chmod secret 0000: %v", st)
	}
	var openDirOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: user},
	}, &openDirOut); st != gofuse.EACCES {
		t.Fatalf("OpenDir on 0000 dir = %v, want EACCES", st)
	}
	if st := a.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: user},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o444,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("chmod secret 0444: %v", st)
	}
	if st := a.OpenDir(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: dOut.NodeId, Caller: user},
	}, &openDirOut); st != gofuse.OK {
		t.Fatalf("OpenDir on 0444 dir = %v, want OK", st)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: openDirOut.Fh})
}

type pinnerSpyFS struct {
	inofs.BaseFS

	mu       sync.Mutex
	pins     map[uint64]int
	pinOps   int
	unpinOps int
}

var _ inofs.InodePinner = (*pinnerSpyFS)(nil)

func (p *pinnerSpyFS) PinIno(ino uint64) {
	p.mu.Lock()
	p.pins[ino]++
	p.pinOps++
	p.mu.Unlock()
}

func (p *pinnerSpyFS) UnpinIno(ino uint64) {
	p.mu.Lock()
	p.pins[ino]--
	p.unpinOps++
	p.mu.Unlock()
}

func (p *pinnerSpyFS) pinCount(ino uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pins[ino]
}

func TestAdapterInodePinnerLookupForgetAndStop(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	spy := &pinnerSpyFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		pins:   make(map[uint64]int),
	}
	cfs := cache.New(spy, cache.Config{Exclusive: true})
	a := New(cfs, Config{FSName: "drive9-pin-test", Exclusive: true})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	// Create file -> nlookup=1 -> PinIno called once.
	var cOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
		Mode:     0o644,
	}, "pinned.txt", &cOut); st != gofuse.OK {
		t.Fatalf("create: %v", st)
	}
	fileIno := cOut.NodeId
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fileIno}, Fh: cOut.Fh})

	if got := spy.pinCount(fileIno); got != 1 {
		t.Fatalf("after Create: pinCount=%d, want 1", got)
	}
	if got := spy.pinCount(inofs.RootIno); got != 0 {
		t.Fatalf("root inode must never be pinned, got %d", got)
	}

	// Two additional Lookups increment kernel nlookup to 3 without calling PinIno again.
	var lOut gofuse.EntryOut
	for range 2 {
		if st := a.Lookup(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "pinned.txt", &lOut); st != gofuse.OK {
			t.Fatalf("lookup: %v", st)
		}
	}
	if got := spy.pinCount(fileIno); got != 1 {
		t.Fatalf("after extra Lookups: pinCount=%d, want 1", got)
	}

	// Partial Forget(1) leaves nlookup=2 -> still pinned.
	a.Forget(fileIno, 1)
	if got := spy.pinCount(fileIno); got != 1 {
		t.Fatalf("after partial Forget: pinCount=%d, want 1", got)
	}

	// Oversized Forget(10) drops nlookup to 0 -> UnpinIno called exactly once (no underflow).
	a.Forget(fileIno, 10)
	if got := spy.pinCount(fileIno); got != 0 {
		t.Fatalf("after full Forget: pinCount=%d, want 0", got)
	}
	// Duplicate Forget after count is already 0 is a no-op.
	a.Forget(fileIno, 5)
	if got := spy.pinCount(fileIno); got != 0 {
		t.Fatalf("after duplicate Forget: pinCount=%d, want 0", got)
	}

	// Create a directory left pinned at Stop -> Stop must unpin cleanly once.
	var dOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Mode:     0o755,
	}, "dir-pin", &dOut); st != gofuse.OK {
		t.Fatalf("mkdir: %v", st)
	}
	if got := spy.pinCount(dOut.NodeId); got != 1 {
		t.Fatalf("after Mkdir: pinCount=%d, want 1", got)
	}

	if err := a.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if got := spy.pinCount(dOut.NodeId); got != 0 {
		t.Fatalf("after Stop: pinCount=%d, want 0", got)
	}
	// Late Forget after Stop must not underflow.
	a.Forget(dOut.NodeId, 1)
	if got := spy.pinCount(dOut.NodeId); got != 0 {
		t.Fatalf("after post-Stop Forget: pinCount=%d, want 0", got)
	}
}
