package adapter

import (
	"bytes"
	"context"
	"errors"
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

// evictingMax1FS simulates a remote.FS node table with MaxNodes=1, implementing
// inofs.TryInodePinner and atomic LookupPinReceipt pinning under its table lock.
type evictingMax1FS struct {
	inofs.BaseFS

	mu        sync.Mutex
	maxNodes  int
	nextIno   uint64
	files     map[string][]byte
	byIno     map[uint64]string
	byName    map[string]uint64
	pins      map[uint64]int
	lruOrder  []uint64 // oldest first; contains ONLY unpinned non-root inodes
	afterLook func(name string, ino uint64)
}

var _ inofs.TryInodePinner = (*evictingMax1FS)(nil)

func newEvictingMax1FS(files map[string][]byte) *evictingMax1FS {
	cp := make(map[string][]byte, len(files))
	for k, v := range files {
		cp[k] = append([]byte(nil), v...)
	}
	return &evictingMax1FS{
		BaseFS:   inofs.BaseFS{Inner: inofs.NewMemFS()},
		maxNodes: 1,
		nextIno:  2,
		files:    cp,
		byIno:    make(map[uint64]string),
		byName:   make(map[string]uint64),
		pins:     make(map[uint64]int),
	}
}

func (f *evictingMax1FS) removeLRULocked(ino uint64) {
	for i, cur := range f.lruOrder {
		if cur == ino {
			f.lruOrder = append(f.lruOrder[:i], f.lruOrder[i+1:]...)
			return
		}
	}
}

func (f *evictingMax1FS) evictLocked() {
	for len(f.lruOrder) > f.maxNodes {
		victim := f.lruOrder[0]
		f.lruOrder = f.lruOrder[1:]
		if f.pins[victim] > 0 {
			continue
		}
		if name, ok := f.byIno[victim]; ok {
			delete(f.byIno, victim)
			if f.byName[name] == victim {
				delete(f.byName, name)
			}
		}
	}
}

func (f *evictingMax1FS) internLocked(name string, pin bool) uint64 {
	if ino, ok := f.byName[name]; ok {
		if pin {
			f.pins[ino]++
			f.removeLRULocked(ino)
		} else if f.pins[ino] == 0 {
			f.removeLRULocked(ino)
			f.lruOrder = append(f.lruOrder, ino)
		}
		return ino
	}
	ino := f.nextIno
	f.nextIno++
	f.byIno[ino] = name
	f.byName[name] = ino
	if pin {
		f.pins[ino] = 1
	} else {
		f.lruOrder = append(f.lruOrder, ino)
		f.evictLocked()
	}
	return ino
}

func (f *evictingMax1FS) PinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.byIno[ino]; !ok {
		return
	}
	f.pins[ino]++
	f.removeLRULocked(ino)
}

func (f *evictingMax1FS) TryPinIno(ino uint64) bool {
	if ino == 0 {
		return false
	}
	if ino == inofs.RootIno {
		return true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.byIno[ino]; !ok {
		return false
	}
	f.pins[ino]++
	f.removeLRULocked(ino)
	return true
}

func (f *evictingMax1FS) UnpinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pins[ino] <= 0 {
		return
	}
	f.pins[ino]--
	if f.pins[ino] == 0 {
		if _, ok := f.byIno[ino]; ok {
			f.lruOrder = append(f.lruOrder, ino)
			f.evictLocked()
		}
	}
}

func (f *evictingMax1FS) pinCount(ino uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pins[ino]
}

func (f *evictingMax1FS) isLive(ino uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.byIno[ino]
	return ok
}

func (f *evictingMax1FS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if name == "." || name == ".." {
		return inofs.Attr{Ino: inofs.RootIno, Kind: inofs.KindDir, Mode: 0o755, Nlink: 2, Revision: 1}, nil
	}
	f.mu.Lock()
	data, ok := f.files[name]
	if !ok {
		f.mu.Unlock()
		return inofs.Attr{}, inofs.ErrNotFound
	}
	receipt := inofs.LookupPinFrom(ctx)
	ino := f.internLocked(name, receipt != nil)
	if receipt != nil && ino > inofs.RootIno {
		receipt.RecordPinned(ino)
	}
	hook := f.afterLook
	f.mu.Unlock()

	if hook != nil {
		hook(name, ino)
	}
	return inofs.Attr{
		Ino:      ino,
		Kind:     inofs.KindRegular,
		Size:     int64(len(data)),
		Mode:     0o644,
		Nlink:    1,
		Revision: 1,
	}, nil
}

func (f *evictingMax1FS) GetAttr(_ context.Context, ino uint64) (inofs.Attr, error) {
	if ino == inofs.RootIno {
		return inofs.Attr{Ino: inofs.RootIno, Kind: inofs.KindDir, Mode: 0o755, Nlink: 2, Revision: 1}, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	name, ok := f.byIno[ino]
	if !ok {
		return inofs.Attr{}, inofs.ErrStale
	}
	return inofs.Attr{
		Ino:      ino,
		Kind:     inofs.KindRegular,
		Size:     int64(len(f.files[name])),
		Mode:     0o644,
		Nlink:    1,
		Revision: 1,
	}, nil
}

func (f *evictingMax1FS) Open(_ context.Context, ino uint64, _ uint32) (inofs.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.byIno[ino]; !ok {
		return nil, inofs.ErrStale
	}
	f.pins[ino]++
	f.removeLRULocked(ino)
	return &evictingMax1File{fs: f, ino: ino}, nil
}

func (f *evictingMax1FS) ReadDir(_ context.Context, ino uint64) ([]inofs.DirEntry, error) {
	if ino != inofs.RootIno {
		return nil, inofs.ErrNotDir
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]inofs.DirEntry, 0, len(f.files))
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		data, ok := f.files[name]
		if !ok {
			continue
		}
		// ReadDir interns WITHOUT pinning, just like remote.FS.ReadDirPage!
		childIno := f.internLocked(name, false)
		attr := inofs.Attr{
			Ino:      childIno,
			Kind:     inofs.KindRegular,
			Size:     int64(len(data)),
			Mode:     0o644,
			Nlink:    1,
			Revision: 1,
		}
		out = append(out, inofs.DirEntry{
			Ino:  childIno,
			Name: name,
			Kind: inofs.KindRegular,
			Attr: &attr,
		})
	}
	return out, nil
}

type evictingMax1File struct {
	fs          *evictingMax1FS
	ino         uint64
	releaseOnce sync.Once
}

func (h *evictingMax1File) Ino() uint64 { return h.ino }
func (h *evictingMax1File) ReadAt(_ context.Context, off int64, dst []byte) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	name, ok := h.fs.byIno[h.ino]
	if !ok {
		return 0, inofs.ErrStale
	}
	data := h.fs.files[name]
	if off >= int64(len(data)) {
		return 0, nil
	}
	return copy(dst, data[off:]), nil
}
func (h *evictingMax1File) WriteAt(context.Context, int64, []byte) (int, error) {
	return 0, inofs.ErrReadOnly
}
func (h *evictingMax1File) Flush(context.Context) error       { return nil }
func (h *evictingMax1File) Fsync(context.Context, bool) error { return nil }
func (h *evictingMax1File) Release(context.Context) error {
	h.releaseOnce.Do(func() { h.fs.UnpinIno(h.ino) })
	return nil
}

func TestAdapterAtomicLookupPinHandoffMaxNodes1Race(t *testing.T) {
	ctx := context.Background()
	backend := newEvictingMax1FS(map[string][]byte{
		"a.txt": []byte("alpha"),
		"b.txt": []byte("bravo"),
		"c.txt": []byte("charlie"),
	})

	// Pause right after inner Lookup("a.txt") returns — BEFORE Adapter calls
	// notifyEntryLookupWithReceipt — and run Lookup("b.txt") + Lookup("c.txt")
	// concurrently to force LRU eviction with MaxNodes=1!
	lookupAReturned := make(chan struct{})
	releaseLookupA := make(chan struct{})
	var gateOnce sync.Once
	backend.afterLook = func(name string, _ uint64) {
		if name == "a.txt" {
			gateOnce.Do(func() {
				close(lookupAReturned)
				<-releaseLookupA
			})
		}
	}

	cfs := cache.New(backend, cache.Config{
		Exclusive: true,
		AttrTTL:   time.Minute,
		EntryTTL:  time.Minute,
		DirTTL:    time.Minute,
	})
	a := New(cfs, Config{FSName: "drive9-max1-race-test", Exclusive: true})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	// 1. Start Adapter.Lookup("a.txt") and wait until inner Lookup("a.txt") has returned.
	var (
		outA gofuse.EntryOut
		stA  gofuse.Status
		wg   sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		stA = a.Lookup(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "a.txt", &outA)
	}()

	select {
	case <-lookupAReturned:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Lookup(a.txt) barrier")
	}

	// 2. While Lookup(a.txt) is paused before notifyEntryLookupWithReceipt, run
	//    unpinned backend Lookups for b.txt and c.txt (forcing LRU eviction under MaxNodes=1).
	if _, err := backend.Lookup(ctx, inofs.RootIno, "b.txt"); err != nil {
		close(releaseLookupA)
		t.Fatalf("concurrent Lookup(b.txt): %v", err)
	}
	if _, err := backend.Lookup(ctx, inofs.RootIno, "c.txt"); err != nil {
		close(releaseLookupA)
		t.Fatalf("concurrent Lookup(c.txt): %v", err)
	}

	// 3. Unblock Lookup(a.txt) and verify A was NEVER evicted!
	close(releaseLookupA)
	wg.Wait()
	if stA != gofuse.OK {
		t.Fatalf("Lookup(a.txt) = %v, want OK", stA)
	}
	inoA := outA.NodeId
	if got := backend.pinCount(inoA); got != 1 {
		t.Fatalf("after Lookup(a.txt): pinCount=%d, want 1", got)
	}

	// 4. GetAttr(A) and Open(A) + Read(A) MUST succeed (NO ESTALE!).
	var attrA gofuse.AttrOut
	if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: inoA}}, &attrA); st != gofuse.OK {
		t.Fatalf("GetAttr(A) = %v, want OK (must not be ESTALE)", st)
	}
	var openOut gofuse.OpenOut
	if st := a.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inoA}, Flags: uint32(os.O_RDONLY)}, &openOut); st != gofuse.OK {
		t.Fatalf("Open(A) = %v, want OK (must not be ESTALE)", st)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: inoA}, Fh: openOut.Fh})

	// 5. Second Lookup(a.txt) hits cache.FS -> TryPinIno -> Adapter releases redundant
	//    pre-pin so backend pinCount remains 1 while nlookup becomes 2.
	var outA2 gofuse.EntryOut
	if st := a.Lookup(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "a.txt", &outA2); st != gofuse.OK || outA2.NodeId != inoA {
		t.Fatalf("second Lookup(a.txt) = (%v, ino=%d), want (OK, %d)", st, outA2.NodeId, inoA)
	}
	if got := backend.pinCount(inoA); got != 1 {
		t.Fatalf("after 2nd Lookup(a.txt): pinCount=%d, want 1 (no redundant pin leak)", got)
	}

	// 6. Forget(A, 2) releases the pin cleanly so A can be evicted afterward.
	a.Forget(inoA, 2)
	if got := backend.pinCount(inoA); got != 0 {
		t.Fatalf("after Forget(A, 2): pinCount=%d, want 0", got)
	}
	// Evict A by touching b.txt and c.txt unpinned.
	_, _ = backend.Lookup(ctx, inofs.RootIno, "b.txt")
	_, _ = backend.Lookup(ctx, inofs.RootIno, "c.txt")
	if backend.isLive(inoA) {
		t.Fatalf("expected evicted A (ino=%d) to leave node table after Forget", inoA)
	}

	// 7. cache.FS.Lookup hit on the now-evicted A MUST detect TryPinIno==false and re-intern cleanly!
	var outA3 gofuse.EntryOut
	if st := a.Lookup(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "a.txt", &outA3); st != gofuse.OK {
		t.Fatalf("post-eviction Lookup(a.txt) = %v, want OK", st)
	}
	if outA3.NodeId == inoA {
		t.Fatalf("post-eviction Lookup returned stale evicted ino %d", outA3.NodeId)
	}
	if !backend.isLive(outA3.NodeId) || backend.pinCount(outA3.NodeId) != 1 {
		t.Fatalf("re-interned A (ino=%d): live=%v pinCount=%d, want true, 1", outA3.NodeId, backend.isLive(outA3.NodeId), backend.pinCount(outA3.NodeId))
	}
	a.Forget(outA3.NodeId, 1)
}

func TestAdapterReadDirPlusReinternsEvictedAndNoPinLeakOnFullBuffer(t *testing.T) {
	ctx := context.Background()
	backend := newEvictingMax1FS(map[string][]byte{
		"a.txt": []byte("alpha"),
		"b.txt": []byte("bravo"),
		"c.txt": []byte("charlie"),
	})
	cfs := cache.New(backend, cache.Config{
		Exclusive: true,
		AttrTTL:   time.Minute,
		EntryTTL:  time.Minute,
		DirTTL:    time.Minute,
	})
	a := New(cfs, Config{FSName: "drive9-rdp-pin-test", Exclusive: true})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	// OpenDir calls ReadDir without pinning; with MaxNodes=1, a.txt and b.txt are
	// evicted by the time c.txt is interned!
	var dirOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}

	// Find the exact buffer size that fits ".", "..", and "a.txt", then rejects "b.txt".
	var exact3Len int
	for sz := 64; sz <= 4096; sz += 8 {
		probe := gofuse.NewDirEntryList(make([]byte, sz), 0)
		ok1 := probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 1, Name: ".", Mode: syscall.S_IFDIR, Off: 1}) != nil
		ok2 := ok1 && probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 1, Name: "..", Mode: syscall.S_IFDIR, Off: 2}) != nil
		ok3 := ok2 && probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 2, Name: "a.txt", Mode: syscall.S_IFREG, Off: 3}) != nil
		ok4 := ok3 && probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 3, Name: "b.txt", Mode: syscall.S_IFREG, Off: 4}) != nil
		if ok3 && !ok4 {
			exact3Len = sz
			break
		}
	}
	if exact3Len == 0 {
		t.Fatal("failed to determine 3-entry DirEntryList buffer size")
	}

	smallBuf := make([]byte, exact3Len)
	dlist1 := gofuse.NewDirEntryList(smallBuf, 0)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Fh: dirOut.Fh, Offset: 0}, dlist1); st != gofuse.OK {
		t.Fatalf("ReadDirPlus(small): %v", st)
	}
	if dlist1.Offset != 3 {
		t.Fatalf("small ReadDirPlus offset = %d, want 3 ('.', '..', 'a.txt')", dlist1.Offset)
	}

	// Only a.txt should be pinned; b.txt was rejected by full buffer and MUST NOT leak a pin!
	backend.mu.Lock()
	inoA := backend.byName["a.txt"]
	inoB := backend.byName["b.txt"]
	pinA := backend.pins[inoA]
	pinB := backend.pins[inoB]
	backend.mu.Unlock()
	if inoA == 0 || pinA != 1 {
		t.Fatalf("a.txt after partial ReadDirPlus: ino=%d pin=%d, want live & pin=1", inoA, pinA)
	}
	if pinB != 0 {
		t.Fatalf("buffer-full rejected b.txt leaked pin: pinCount=%d, want 0", pinB)
	}

	// Second ReadDirPlus from Offset=3 emits "b.txt" and "c.txt" cleanly and pins both!
	bigBuf := make([]byte, 4096)
	dlist2 := gofuse.NewDirEntryList(bigBuf, dlist1.Offset)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Fh: dirOut.Fh, Offset: dlist1.Offset}, dlist2); st != gofuse.OK {
		t.Fatalf("ReadDirPlus(rest): %v", st)
	}
	if dlist2.Offset != 5 {
		t.Fatalf("rest ReadDirPlus offset = %d, want 5", dlist2.Offset)
	}

	// All three entries MUST now be live and pinned (no ESTALE on GetAttr!).
	backend.mu.Lock()
	finalInos := map[string]uint64{
		"a.txt": backend.byName["a.txt"],
		"b.txt": backend.byName["b.txt"],
		"c.txt": backend.byName["c.txt"],
	}
	backend.mu.Unlock()
	for name, ino := range finalInos {
		if ino == 0 || backend.pinCount(ino) != 1 {
			t.Fatalf("%s after ReadDirPlus: ino=%d pinCount=%d, want live & 1", name, ino, backend.pinCount(ino))
		}
		var attrOut gofuse.AttrOut
		if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: ino}}, &attrOut); st != gofuse.OK {
			t.Fatalf("GetAttr(%s, ino=%d) = %v, want OK", name, ino, st)
		}
		a.Forget(ino, 1)
		if got := backend.pinCount(ino); got != 0 {
			t.Fatalf("after Forget(%s): pinCount=%d, want 0", name, got)
		}
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})
}

func TestAdapterReadDirPlusDoesNotPoisonDcacheAfterRename(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	for _, name := range []string{"a.txt", "b.tmp", "c.txt"} {
		_, f, err := mem.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("Create(%s): %v", name, err)
		}
		_ = f.Release(ctx)
	}

	var lookups []string
	var mu sync.Mutex
	a := New(mem, Config{
		EntryTTL: 30 * time.Second,
		AttrTTL:  30 * time.Second,
		OnEntryLookup: func(parent, child uint64, name string) {
			mu.Lock()
			lookups = append(lookups, name)
			mu.Unlock()
		},
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = a.Stop(ctx) }()

	// Scenario 1: OpenDir -> Rename("b.tmp" -> "b.final") -> ReadDirPlus(Offset=0).
	// ReadDirPlus MUST rewind the stale OpenDir snapshot and NEVER emit "b.tmp"
	// into kernel dcache!
	var openOut1 gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &openOut1); st != gofuse.OK {
		t.Fatalf("OpenDir(1): %v", st)
	}
	if st := a.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Newdir:   inofs.RootIno,
	}, "b.tmp", "b.final"); st != gofuse.OK {
		t.Fatalf("Rename(b.tmp -> b.final): %v", st)
	}

	buf1 := make([]byte, 4096)
	dlist1 := gofuse.NewDirEntryList(buf1, 0)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Fh: openOut1.Fh, Offset: 0}, dlist1); st != gofuse.OK {
		t.Fatalf("ReadDirPlus(1): %v", st)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: openOut1.Fh})

	mu.Lock()
	got1 := append([]string(nil), lookups...)
	lookups = nil
	mu.Unlock()
	for _, n := range got1 {
		if n == "b.tmp" {
			t.Fatalf("ReadDirPlus(Offset=0) after Rename resurrected stale dentry %q in lookups=%v", n, got1)
		}
	}
	foundFinal := false
	for _, n := range got1 {
		if n == "b.final" {
			foundFinal = true
		}
	}
	if !foundFinal {
		t.Fatalf("ReadDirPlus(Offset=0) after Rename did not emit refreshed entry b.final; lookups=%v", got1)
	}

	// Scenario 2: Multi-page ReadDirPlus(Offset=0, page 1) -> Rename("b.final" -> "b.v2")
	// -> ReadDirPlus(Offset>0, page 2). Remaining entries from the pre-rename snapshot
	// MUST be emitted with entryOut.NodeId == 0 (no OnEntryLookup / no kernel dcache link).
	var openOut2 gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &openOut2); st != gofuse.OK {
		t.Fatalf("OpenDir(2): %v", st)
	}

	// Size smallBuf to hold exactly '.', '..', and 'a.txt' (offset 3), leaving 'b.final' and 'c.txt' for page 2.
	var smallBuf []byte
	for sz := 128; sz <= 4096; sz += 8 {
		probe := gofuse.NewDirEntryList(make([]byte, sz), 0)
		ok1 := probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 1, Name: ".", Mode: syscall.S_IFDIR, Off: 1}) != nil
		ok2 := ok1 && probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 1, Name: "..", Mode: syscall.S_IFDIR, Off: 2}) != nil
		ok3 := ok2 && probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 2, Name: "a.txt", Mode: syscall.S_IFREG, Off: 3}) != nil
		ok4 := ok3 && probe.AddDirLookupEntry(gofuse.DirEntry{Ino: 3, Name: "b.final", Mode: syscall.S_IFREG, Off: 4}) != nil
		if ok3 && !ok4 {
			smallBuf = make([]byte, sz)
			break
		}
	}
	if len(smallBuf) == 0 {
		t.Fatal("failed to determine 3-entry DirEntryList buffer size")
	}

	dlist2a := gofuse.NewDirEntryList(smallBuf, 0)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Fh: openOut2.Fh, Offset: 0}, dlist2a); st != gofuse.OK {
		t.Fatalf("ReadDirPlus(2a): %v", st)
	}
	if dlist2a.Offset != 3 {
		t.Fatalf("page 1 offset = %d, want 3", dlist2a.Offset)
	}
	mu.Lock()
	lookups = nil
	mu.Unlock()

	if st := a.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Newdir:   inofs.RootIno,
	}, "b.final", "b.v2"); st != gofuse.OK {
		t.Fatalf("Rename(b.final -> b.v2): %v", st)
	}

	dlist2b := gofuse.NewDirEntryList(make([]byte, 4096), dlist2a.Offset)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Fh: openOut2.Fh, Offset: dlist2a.Offset}, dlist2b); st != gofuse.OK {
		t.Fatalf("ReadDirPlus(2b): %v", st)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: openOut2.Fh})

	mu.Lock()
	got2 := append([]string(nil), lookups...)
	mu.Unlock()
	if len(got2) != 0 {
		t.Fatalf("multi-page ReadDirPlus after Rename must suppress kernel dcache EntryOut (NodeId=0), got lookups=%v", got2)
	}
}

type interruptedOpenFS struct {
	inofs.BaseFS
	err error
}

func (f *interruptedOpenFS) Open(context.Context, uint64, uint32) (inofs.File, error) {
	return nil, f.err
}

func TestPublishedOpenPermissionInterrupt(t *testing.T) {
	cancel := make(chan struct{})
	close(cancel)
	fs := &interruptedOpenFS{BaseFS: inofs.BaseFS{Inner: inofs.NewMemFS()}}
	a := New(fs, Config{})
	for _, tc := range []struct {
		err  error
		want gofuse.Status
	}{
		{errors.Join(inofs.ErrLocalCanceled, syscall.ECANCELED), gofuse.EINTR},
		{syscall.ECANCELED, gofuse.Status(syscall.ECANCELED)},
	} {
		fs.err = tc.err
		if got := a.Open(cancel, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.PublishedInoBase}}, &gofuse.OpenOut{}); got != tc.want {
			t.Errorf("got %v want %v", got, tc.want)
		}
	}
}

func TestAdapterDeletedOpenDirRenameOverwriteAndStop(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS() // No InodePinner -> ensures ReleaseDir runs dirTracker even when a.pinner == nil.
	pfs := posix.New(mem, posix.Config{SpillDir: t.TempDir()})
	a := New(pfs, Config{FSName: "drive9-orphan-dir-test"})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	var srcOut, dstOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "dir1", &srcOut); st != gofuse.OK {
		t.Fatalf("Mkdir dir1: %v", st)
	}
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "dir2", &dstOut); st != gofuse.OK {
		t.Fatalf("Mkdir dir2: %v", st)
	}

	var dirOpen gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: dstOut.NodeId}}, &dirOpen); st != gofuse.OK {
		t.Fatalf("OpenDir dir2: %v", st)
	}
	if pfs.OpenHandleCount(dstOut.NodeId) != 1 {
		t.Fatalf("OpenHandleCount(dir2) = %d, want 1", pfs.OpenHandleCount(dstOut.NodeId))
	}

	if st := a.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Newdir:   inofs.RootIno,
	}, "dir1", "dir2"); st != gofuse.OK {
		t.Fatalf("Rename dir1 -> dir2: %v", st)
	}

	// fstat on the open deleted directory must succeed with Nlink == 0 (generic/035).
	var attrOut gofuse.AttrOut
	if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: dstOut.NodeId}}, &attrOut); st != gofuse.OK {
		t.Fatalf("GetAttr(orphaned dir2) = %v, want OK", st)
	}
	if attrOut.Nlink != 0 || attrOut.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		t.Fatalf("orphaned dir2 attr: nlink=%d mode=%#o, want nlink=0 S_IFDIR", attrOut.Nlink, attrOut.Mode)
	}

	// Closing the directory handle reclaims the orphan so GetAttr returns ENOENT.
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOpen.Fh})
	if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: dstOut.NodeId}}, &attrOut); st != gofuse.ENOENT {
		t.Fatalf("GetAttr(dir2) after ReleaseDir = %v, want ENOENT", st)
	}
	if pfs.OrphanCount() != 0 || pfs.OpenHandleCount(dstOut.NodeId) != 0 {
		t.Fatalf("after ReleaseDir: orphans=%d handles=%d, want 0, 0", pfs.OrphanCount(), pfs.OpenHandleCount(dstOut.NodeId))
	}

	// Open another dir, rmdir it, then Stop adapter without ReleaseDir: Stop must release tracked handles cleanly.
	var d3 gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "dir3", &d3); st != gofuse.OK {
		t.Fatalf("Mkdir dir3: %v", st)
	}
	var d3Open gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: d3.NodeId}}, &d3Open); st != gofuse.OK {
		t.Fatalf("OpenDir dir3: %v", st)
	}
	if st := a.Rmdir(nil, &gofuse.InHeader{NodeId: inofs.RootIno}, "dir3"); st != gofuse.OK {
		t.Fatalf("Rmdir dir3: %v", st)
	}
	if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: d3.NodeId}}, &attrOut); st != gofuse.OK || attrOut.Nlink != 0 {
		t.Fatalf("GetAttr(rmdir orphan dir3) = (%v, nlink=%d), want (OK, 0)", st, attrOut.Nlink)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if pfs.OpenHandleCount(d3.NodeId) != 0 || pfs.OrphanCount() != 0 {
		t.Fatalf("after Stop: handles=%d orphans=%d, want 0, 0", pfs.OpenHandleCount(d3.NodeId), pfs.OrphanCount())
	}
	// Late ReleaseDir after Stop must be a safe no-op.
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: d3Open.Fh})
}

type setAttrCaptureFS struct {
	inofs.BaseFS
	mu   sync.Mutex
	reqs []inofs.SetAttrRequest
}

func (s *setAttrCaptureFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	s.mu.Lock()
	s.reqs = append(s.reqs, req)
	s.mu.Unlock()
	return s.Inner.SetAttr(ctx, ino, req)
}

func TestAdapterSetAttrTimeNowFlagOrderAndUtimensat(t *testing.T) {
	ctx := context.Background()

	// 1. Verify Adapter checks FATTR_ATIME_NOW/FATTR_MTIME_NOW before GetATime/GetMTime
	//    when Linux sends FATTR_ATIME|FATTR_ATIME_NOW and FATTR_MTIME|FATTR_MTIME_NOW together.
	mem := inofs.NewMemFS()
	capFS := &setAttrCaptureFS{BaseFS: inofs.BaseFS{Inner: mem}}
	aCap := New(capFS, Config{FSName: "drive9-setattr-cap"})
	if err := aCap.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = aCap.Stop(ctx) })

	var cOut gofuse.CreateOut
	if st := aCap.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "t.txt", &cOut); st != gofuse.OK {
		t.Fatalf("Create: %v", st)
	}
	aCap.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: cOut.NodeId}, Fh: cOut.Fh})

	beforeNow := time.Now().Add(-time.Second)
	var attrOut gofuse.AttrOut
	if st := aCap.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: cOut.NodeId},
			Valid:    gofuse.FATTR_ATIME | gofuse.FATTR_ATIME_NOW | gofuse.FATTR_MTIME | gofuse.FATTR_MTIME_NOW,
			Atime:    1000,
			Mtime:    2000,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("SetAttr(ATIME_NOW|MTIME_NOW): %v", st)
	}

	if st := aCap.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: cOut.NodeId},
			Valid:    gofuse.FATTR_ATIME | gofuse.FATTR_MTIME,
			Atime:    1_650_000_000,
			Mtime:    1_650_000_123,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("SetAttr(explicit): %v", st)
	}

	capFS.mu.Lock()
	reqs := append([]inofs.SetAttrRequest(nil), capFS.reqs...)
	capFS.mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("captured %d SetAttr calls, want 2", len(reqs))
	}
	if !reqs[0].AtimeNow || !reqs[0].MtimeNow || reqs[0].Atime == nil || reqs[0].Mtime == nil {
		t.Fatalf("req[0] lost *_NOW flags: %+v", reqs[0])
	}
	if reqs[0].Atime.Before(beforeNow) || reqs[0].Mtime.Before(beforeNow) {
		t.Fatalf("req[0] used stale wire timestamp instead of time.Now(): atime=%v mtime=%v", reqs[0].Atime, reqs[0].Mtime)
	}
	if reqs[1].AtimeNow || reqs[1].MtimeNow || reqs[1].Atime == nil || reqs[1].Mtime == nil {
		t.Fatalf("req[1] unexpectedly set *_NOW flags: %+v", reqs[1])
	}
	if reqs[1].Atime.Unix() != 1_650_000_000 || reqs[1].Mtime.Unix() != 1_650_000_123 {
		t.Fatalf("req[1] explicit times mismatch: atime=%v mtime=%v", reqs[1].Atime, reqs[1].Mtime)
	}

	// 2. End-to-end Adapter -> posix.FS (DefaultPermissions=false) generic/087 checks.
	defUID, defGID := uint32(1000), uint32(1000)
	pfs := posix.New(inofs.NewMemFS(), posix.Config{
		SpillDir:           t.TempDir(),
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: false,
	})
	aPosix := New(pfs, Config{
		FSName:             "drive9-utimensat-test",
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: false,
	})
	if err := aPosix.Start(ctx); err != nil {
		t.Fatalf("Start aPosix: %v", err)
	}
	t.Cleanup(func() { _ = aPosix.Stop(ctx) })

	owner := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}
	other := gofuse.Caller{Owner: gofuse.Owner{Uid: 1002, Gid: 1002}}

	var pOut gofuse.CreateOut
	if st := aPosix.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno, Caller: owner},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o666,
	}, "u.txt", &pOut); st != gofuse.OK {
		t.Fatalf("Create u.txt: %v", st)
	}
	aPosix.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: pOut.NodeId, Caller: owner}, Fh: pOut.Fh})

	// Non-owner with write perm (0666) + FATTR_ATIME|FATTR_ATIME_NOW|FATTR_MTIME|FATTR_MTIME_NOW -> OK.
	if st := aPosix.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: pOut.NodeId, Caller: other},
			Valid:    gofuse.FATTR_ATIME | gofuse.FATTR_ATIME_NOW | gofuse.FATTR_MTIME | gofuse.FATTR_MTIME_NOW,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("non-owner NOW on 0666 = %v, want OK", st)
	}

	// Non-owner with write perm (0666) + explicit timestamp -> EPERM.
	if st := aPosix.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: pOut.NodeId, Caller: other},
			Valid:    gofuse.FATTR_ATIME | gofuse.FATTR_MTIME,
			Atime:    1_650_000_000,
			Mtime:    1_650_000_000,
		},
	}, &attrOut); st != gofuse.EPERM {
		t.Fatalf("non-owner explicit on 0666 = %v, want EPERM", st)
	}

	// Chmod 0644 -> non-owner NOW returns EACCES, explicit returns EPERM.
	if st := aPosix.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: pOut.NodeId, Caller: owner},
			Valid:    gofuse.FATTR_MODE,
			Mode:     0o644,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("chmod 0644: %v", st)
	}
	if st := aPosix.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: pOut.NodeId, Caller: other},
			Valid:    gofuse.FATTR_ATIME | gofuse.FATTR_ATIME_NOW | gofuse.FATTR_MTIME | gofuse.FATTR_MTIME_NOW,
		},
	}, &attrOut); st != gofuse.EACCES {
		t.Fatalf("non-owner NOW on 0644 = %v, want EACCES", st)
	}
	if st := aPosix.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: pOut.NodeId, Caller: other},
			Valid:    gofuse.FATTR_MTIME,
			Mtime:    1_650_000_000,
		},
	}, &attrOut); st != gofuse.EPERM {
		t.Fatalf("non-owner explicit on 0644 = %v, want EPERM", st)
	}
}

func TestAdapterReadDirRewindsAfterDirMutationBeforeFirstRead(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	a := New(mem, Config{
		FSName:    "drive9-readdir-rewind-test",
		Exclusive: true,
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	// 1. Create an empty directory (mirrors concurrency.t src-002).
	var mkOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Mode:     0o755,
	}, "src-002", &mkOut); st != gofuse.OK {
		t.Fatalf("Mkdir src-002: %v", st)
	}
	dirIno := mkOut.NodeId

	// 2. Concurrent reader calls OpenDir before any child exists. In exclusive
	// mode OpenDir returns FOPEN_CACHE_DIR, so the first ReadDir(offset=0)
	// response is cached by the Linux kernel for the directory's lifetime.
	var openOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: dirIno}}, &openOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}
	defer a.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dirIno}, Fh: openOut.Fh})
	if openOut.OpenFlags&gofuse.FOPEN_CACHE_DIR == 0 {
		t.Fatalf("expected FOPEN_CACHE_DIR in exclusive mode, got flags=%#x", openOut.OpenFlags)
	}

	// 3. Writer creates payload.txt.tmp, renames to payload.txt, and renames dir src-002 -> dst-002.
	var cOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: dirIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "payload.txt.tmp", &cOut); st != gofuse.OK {
		t.Fatalf("Create payload.txt.tmp: %v", st)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: cOut.NodeId}, Fh: cOut.Fh})
	if st := a.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: dirIno},
		Newdir:   dirIno,
	}, "payload.txt.tmp", "payload.txt"); st != gofuse.OK {
		t.Fatalf("Rename payload.txt.tmp -> payload.txt: %v", st)
	}
	if st := a.Rename(nil, &gofuse.RenameIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Newdir:   inofs.RootIno,
	}, "src-002", "dst-002"); st != gofuse.OK {
		t.Fatalf("Rename src-002 -> dst-002: %v", st)
	}

	// 4. First plain ReadDir(offset=0) on the pre-opened dir stream MUST detect
	// the intervening dirMut change and rewind instead of serving the stale empty
	// snapshot (which would poison kernel FOPEN_CACHE_DIR for future os.walk calls).
	dirBuf := make([]byte, 4096)
	entryList := gofuse.NewDirEntryList(dirBuf, 0)
	if st := a.ReadDir(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: dirIno},
		Fh:       openOut.Fh,
		Offset:   0,
		Size:     uint32(len(dirBuf)),
	}, entryList); st != gofuse.OK {
		t.Fatalf("ReadDir: %v", st)
	}
	if entryList.Offset != 3 {
		t.Fatalf("ReadDir(offset=0) returned offset=%d, want 3 ('.', '..', 'payload.txt')", entryList.Offset)
	}
	if !bytes.Contains(dirBuf, []byte("payload.txt")) {
		t.Fatalf("ReadDir(offset=0) returned stale empty snapshot without payload.txt")
	}
}

func TestAdapterDefaultPermissionsWritebackCacheNonOwnerUtimensat(t *testing.T) {
	ctx := context.Background()
	defUID, defGID := uint32(99), uint32(99)
	pfs := posix.New(inofs.NewMemFS(), posix.Config{
		SpillDir:           t.TempDir(),
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: true,
	})
	a := New(pfs, Config{
		FSName:             "drive9-kwb-utimensat-test",
		DefaultUID:         &defUID,
		DefaultGID:         &defGID,
		DefaultPermissions: true,
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	owner := gofuse.Caller{Owner: gofuse.Owner{Uid: 99, Gid: 99}}
	groupWriter := gofuse.Caller{Owner: gofuse.Owner{Uid: 100, Gid: 99}}

	var cOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno, Caller: owner},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o660,
	}, "f660.txt", &cOut); st != gofuse.OK {
		t.Fatalf("Create f660.txt: %v", st)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: owner}, Fh: cOut.Fh})

	// Under Linux default_permissions + FUSE_CAP_WRITEBACK_CACHE, the kernel
	// validates UTIME_NOW write permission in setattr_prepare() and then strips
	// FATTR_ATIME_NOW/FATTR_MTIME_NOW before forwarding explicit timestamps.
	var attrOut gofuse.AttrOut
	if st := a.SetAttr(nil, &gofuse.SetAttrIn{
		SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: cOut.NodeId, Caller: groupWriter},
			Valid:    gofuse.FATTR_ATIME | gofuse.FATTR_MTIME,
			Atime:    1_700_000_123,
			Mtime:    1_700_000_123,
		},
	}, &attrOut); st != gofuse.OK {
		t.Fatalf("DefaultPermissions non-owner writeback-stripped UTIME_NOW = %v, want OK", st)
	}
	if attrOut.Mtime != 1_700_000_123 {
		t.Fatalf("Mtime = %d, want 1700000123", attrOut.Mtime)
	}
}
