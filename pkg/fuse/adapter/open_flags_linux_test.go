//go:build linux

package adapter

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type syncSpyFS struct {
	inofs.BaseFS
	fsyncCalls atomic.Int32
	lastData   atomic.Bool
	fsyncErr   error
}

type syncSpyFile struct {
	inofs.File
	fs *syncSpyFS
}

func (f *syncSpyFile) Fsync(ctx context.Context, dataSync bool) error {
	f.fs.fsyncCalls.Add(1)
	f.fs.lastData.Store(dataSync)
	if f.fs.fsyncErr != nil {
		return f.fs.fsyncErr
	}
	return f.File.Fsync(ctx, dataSync)
}

func (s *syncSpyFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, f, err := s.BaseFS.Create(ctx, parent, name, mode, flags)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	return attr, &syncSpyFile{File: f, fs: s}, nil
}

func (s *syncSpyFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	f, err := s.BaseFS.Open(ctx, ino, flags)
	if err != nil {
		return nil, err
	}
	return &syncSpyFile{File: f, fs: s}, nil
}

func TestAdapterDirectIOSyncWriteDurabilityAndErrorPropagation(t *testing.T) {
	if !hasSyncWriteFlag(uint32(syscall.O_DSYNC)) || hasFullSyncFlag(uint32(syscall.O_DSYNC)) {
		t.Fatalf("unexpected O_DSYNC classification")
	}
	if !hasSyncWriteFlag(uint32(syscall.O_SYNC)) || !hasFullSyncFlag(uint32(syscall.O_SYNC)) {
		t.Fatalf("unexpected O_SYNC classification")
	}

	ctx := context.Background()
	mem := inofs.NewMemFS()
	spy := &syncSpyFS{BaseFS: inofs.BaseFS{Inner: mem}}
	kc := true
	a := New(spy, Config{Exclusive: true, KeepCache: &kc, EnableDirectIOMmap: true})
	a.directIOAllowMmap.Store(true)
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start adapter: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	// 1. O_DIRECT|O_DSYNC write triggers Fsync(dataSync=true).
	var dsyncOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR|os.O_CREATE|os.O_EXCL) | directOpenFlag | uint32(syscall.O_DSYNC),
		Mode:     0o644,
	}, "dsync.bin", &dsyncOut); st != gofuse.OK {
		t.Fatalf("create dsync: %v", st)
	}
	if dsyncOut.OpenFlags&gofuse.FOPEN_DIRECT_IO == 0 {
		t.Fatalf("expected FOPEN_DIRECT_IO on O_DIRECT|O_DSYNC create, got %#x", dsyncOut.OpenFlags)
	}
	if n, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId},
		Fh:       dsyncOut.Fh,
		Offset:   0,
		Flags:    uint32(os.O_RDWR) | directOpenFlag | uint32(syscall.O_DSYNC),
	}, []byte("hello")); st != gofuse.OK || n != 5 {
		t.Fatalf("dsync write = (%d, %v), want (5, OK)", n, st)
	}
	if spy.fsyncCalls.Load() != 1 || !spy.lastData.Load() {
		t.Fatalf("dsync fsyncCalls=%d lastData=%v, want (1, true)", spy.fsyncCalls.Load(), spy.lastData.Load())
	}

	// 2. O_DIRECT|O_SYNC write triggers Fsync(dataSync=false) and propagates Fsync error.
	var syncOut gofuse.OpenOut
	if st := a.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId},
		Flags:    uint32(os.O_RDWR) | directOpenFlag | uint32(syscall.O_SYNC),
	}, &syncOut); st != gofuse.OK {
		t.Fatalf("open sync: %v", st)
	}
	if n, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId},
		Fh:       syncOut.Fh,
		Offset:   5,
		Flags:    uint32(os.O_RDWR) | directOpenFlag | uint32(syscall.O_SYNC),
	}, []byte("world")); st != gofuse.OK || n != 5 {
		t.Fatalf("sync write = (%d, %v), want (5, OK)", n, st)
	}
	if spy.fsyncCalls.Load() != 2 || spy.lastData.Load() {
		t.Fatalf("sync fsyncCalls=%d lastData=%v, want (2, false)", spy.fsyncCalls.Load(), spy.lastData.Load())
	}

	// 3. Per-write RWF_DSYNC/O_DSYNC propagated via WriteIn.Flags on a plain O_DIRECT
	//    handle also runs Fsync and returns its error on failure.
	var plainDirectOut gofuse.OpenOut
	if st := a.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId},
		Flags:    uint32(os.O_RDWR) | directOpenFlag,
	}, &plainDirectOut); st != gofuse.OK {
		t.Fatalf("open plain direct: %v", st)
	}
	spy.fsyncErr = syscall.EIO
	if n, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId},
		Fh:       plainDirectOut.Fh,
		Offset:   0,
		Flags:    uint32(os.O_RDWR) | directOpenFlag | uint32(syscall.O_DSYNC),
	}, []byte("fail")); st != gofuse.EIO || n != 0 {
		t.Fatalf("failing sync write = (%d, %v), want (0, EIO)", n, st)
	}
	if spy.fsyncCalls.Load() != 3 {
		t.Fatalf("expected 3rd fsync call, got %d", spy.fsyncCalls.Load())
	}

	// 4. Plain O_DIRECT write without O_SYNC/O_DSYNC does NOT invoke Fsync.
	spy.fsyncErr = errors.New("should not be called")
	if n, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId},
		Fh:       plainDirectOut.Fh,
		Offset:   0,
		Flags:    uint32(os.O_RDWR) | directOpenFlag,
	}, []byte("fast")); st != gofuse.OK || n != 4 {
		t.Fatalf("plain direct write = (%d, %v), want (4, OK)", n, st)
	}
	if spy.fsyncCalls.Load() != 3 {
		t.Fatalf("plain direct write unexpectedly called Fsync: count=%d", spy.fsyncCalls.Load())
	}

	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId}, Fh: plainDirectOut.Fh})
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId}, Fh: syncOut.Fh})
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: dsyncOut.NodeId}, Fh: dsyncOut.Fh})
}
