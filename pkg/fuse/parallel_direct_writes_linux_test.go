//go:build linux

package fuse

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/mem9-ai/drive9/pkg/fuse/adapter"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

// parallelWriteObserverFS wraps *adapter.Adapter to record kernel-facing Open
// and Create reply flags and deterministically gate concurrent Write dispatches
// to prove the Linux FUSE kernel holds a shared inode lock for O_DIRECT writes.
type parallelWriteObserverFS struct {
	*adapter.Adapter

	mu               sync.Mutex
	lastOpenFlags    uint32
	lastCreateFlags  uint32
	gateActive       bool
	gateTargetNodeID uint64
	gateEntered      chan struct{}
	gateRelease      chan struct{}
	gateReleaseOnce  sync.Once
	inFlightWrites   atomic.Int32
	maxInFlight      atomic.Int32
}

func (o *parallelWriteObserverFS) Create(cancel <-chan struct{}, input *gofuse.CreateIn, name string, out *gofuse.CreateOut) gofuse.Status {
	st := o.Adapter.Create(cancel, input, name, out)
	if st == gofuse.OK {
		o.mu.Lock()
		o.lastCreateFlags = out.OpenFlags
		o.mu.Unlock()
	}
	return st
}

func (o *parallelWriteObserverFS) Open(cancel <-chan struct{}, input *gofuse.OpenIn, out *gofuse.OpenOut) gofuse.Status {
	st := o.Adapter.Open(cancel, input, out)
	if st == gofuse.OK {
		o.mu.Lock()
		o.lastOpenFlags = out.OpenFlags
		o.mu.Unlock()
	}
	return st
}

func (o *parallelWriteObserverFS) enableWriteBarrier(nodeID uint64) {
	o.mu.Lock()
	o.gateActive = true
	o.gateTargetNodeID = nodeID
	o.gateEntered = make(chan struct{}, 2)
	o.gateRelease = make(chan struct{})
	o.gateReleaseOnce = sync.Once{}
	o.inFlightWrites.Store(0)
	o.maxInFlight.Store(0)
	o.mu.Unlock()
}

func (o *parallelWriteObserverFS) releaseWriteBarrier() {
	o.mu.Lock()
	o.gateActive = false
	ch := o.gateRelease
	if ch != nil {
		o.gateReleaseOnce.Do(func() { close(ch) })
	}
	o.mu.Unlock()
}

func (o *parallelWriteObserverFS) Write(cancel <-chan struct{}, input *gofuse.WriteIn, data []byte) (uint32, gofuse.Status) {
	o.mu.Lock()
	gated := o.gateActive && (o.gateTargetNodeID == 0 || o.gateTargetNodeID == input.NodeId)
	enteredCh := o.gateEntered
	releaseCh := o.gateRelease
	o.mu.Unlock()

	if gated {
		cur := o.inFlightWrites.Add(1)
		defer o.inFlightWrites.Add(-1)
		for {
			prev := o.maxInFlight.Load()
			if cur <= prev || o.maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		select {
		case enteredCh <- struct{}{}:
		default:
		}
		if cur >= 2 {
			o.mu.Lock()
			o.gateReleaseOnce.Do(func() { close(releaseCh) })
			o.mu.Unlock()
		} else {
			select {
			case <-releaseCh:
			case <-cancel:
			case <-time.After(3 * time.Second):
			}
		}
	}
	return o.Adapter.Write(cancel, input, data)
}

func linuxKernelAtLeast(wantMajor, wantMinor int) (bool, string) {
	var uts unix.Utsname
	if err := unix.Uname(&uts); err != nil {
		return false, err.Error()
	}
	rel := string(bytes.TrimRight(uts.Release[:], "\x00"))
	parts := strings.SplitN(rel, ".", 3)
	if len(parts) < 2 {
		return false, rel
	}
	major, err1 := strconv.Atoi(parts[0])
	minorStr := parts[1]
	for i := 0; i < len(minorStr); i++ {
		if minorStr[i] < '0' || minorStr[i] > '9' {
			minorStr = minorStr[:i]
			break
		}
	}
	minor, err2 := strconv.Atoi(minorStr)
	if err1 != nil || err2 != nil {
		return false, rel
	}
	if major > wantMajor || (major == wantMajor && minor >= wantMinor) {
		return true, rel
	}
	return false, rel
}

func alignedDirectBuf(size int, fill byte) []byte {
	const align = 4096
	raw := make([]byte, size+align)
	addr := uintptr(unsafe.Pointer(&raw[0]))
	rem := int(addr % align)
	off := 0
	if rem != 0 {
		off = align - rem
	}
	buf := raw[off : off+size]
	for i := range buf {
		buf[i] = fill
	}
	return buf
}

// TestV2ParallelDirectWritesKernel mounts the V2 FUSE adapter on a real Linux
// FUSE mountpoint and verifies end-to-end that:
//  1. O_DIRECT opens receive FOPEN_DIRECT_IO | FOPEN_PARALLEL_DIRECT_WRITES
//     (and no FOPEN_KEEP_CACHE), allowing the Linux kernel to dispatch two
//     non-extending concurrent pwrite(2) calls simultaneously into userspace.
//  2. Coexisting O_RDONLY|O_DIRECT handles receive FOPEN_DIRECT_IO (never
//     entering FUSE_I_CACHE_IO_MODE) so parallel direct writes stay enabled.
//  3. Ordinary buffered opens preserve FOPEN_KEEP_CACHE without setting
//     FOPEN_DIRECT_IO or FOPEN_PARALLEL_DIRECT_WRITES.
func TestV2ParallelDirectWritesKernel(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		if os.Getenv("DRIVE9_REQUIRE_KERNEL_FUSE") == "1" {
			t.Fatal(err)
		}
		t.Skipf("Linux FUSE unavailable: %v", err)
	}
	if ok, rel := linuxKernelAtLeast(6, 6); !ok {
		t.Skipf("Linux kernel %s < 6.6 (CAP_DIRECT_IO_ALLOW_MMAP unsupported)", rel)
	}

	ctx := context.Background()
	mem := inofs.NewMemFS()
	wb, err := writeback.New(mem, writeback.Config{
		Policy:              writeback.PolicyWriteBack,
		SyncMode:            writeback.SyncStrict,
		Exclusive:           true,
		FlushInterval:       time.Hour,
		FlushDebounce:       time.Hour,
		StreamingChunkBytes: -1,
	})
	if err != nil {
		t.Fatalf("new writeback: %v", err)
	}
	kc := true
	ad := adapter.New(wb, adapter.Config{
		Exclusive:          true,
		KeepCache:          &kc,
		EnableDirectIOMmap: true,
		AttrTTL:            30 * time.Second,
		EntryTTL:           30 * time.Second,
	})
	if err := ad.Start(ctx); err != nil {
		t.Fatalf("start adapter: %v", err)
	}
	t.Cleanup(func() { _ = ad.Stop(ctx) })

	obs := &parallelWriteObserverFS{Adapter: ad}
	mp := t.TempDir()
	srv, err := gofuse.NewServer(obs, mp, &gofuse.MountOptions{
		FsName:             "drive9-pdw",
		Name:               "drive9",
		MaxReadAhead:       8 << 20,
		MaxWrite:           1024 * 1024,
		MaxBackground:      32,
		EnableLocks:        true,
		EnableDirectIoMmap: true,
		DirectMountStrict:  os.Geteuid() == 0,
	})
	if err != nil {
		if os.Getenv("DRIVE9_REQUIRE_KERNEL_FUSE") == "1" {
			t.Fatal(err)
		}
		t.Skipf("cannot mount Linux FUSE: %v", err)
	}
	go srv.Serve()
	t.Cleanup(func() {
		obs.releaseWriteBarrier()
		if err := srv.Unmount(); err != nil {
			t.Error(err)
		}
	})
	if err := srv.WaitMount(); err != nil {
		t.Fatalf("WaitMount: %v", err)
	}

	// 1. Ordinary buffered create + pre-size must use FOPEN_KEEP_CACHE only.
	targetPath := filepath.Join(mp, "parallel-direct.bin")
	initBuf := bytes.Repeat([]byte{'0'}, 16*4096)
	bf, err := os.OpenFile(targetPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("buffered create: %v", err)
	}
	obs.mu.Lock()
	gotBufCreateFlags := obs.lastCreateFlags
	obs.mu.Unlock()
	if gotBufCreateFlags != gofuse.FOPEN_KEEP_CACHE {
		_ = bf.Close()
		t.Fatalf("buffered Create OpenFlags = %#x, want FOPEN_KEEP_CACHE (%#x)", gotBufCreateFlags, gofuse.FOPEN_KEEP_CACHE)
	}
	if _, err := bf.Write(initBuf); err != nil {
		_ = bf.Close()
		t.Fatalf("buffered pre-size write: %v", err)
	}
	if err := bf.Close(); err != nil {
		t.Fatalf("buffered close: %v", err)
	}

	// Verify ordinary buffered Open also preserves FOPEN_KEEP_CACHE only.
	bf2, err := os.OpenFile(targetPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("buffered open: %v", err)
	}
	obs.mu.Lock()
	gotBufOpenFlags := obs.lastOpenFlags
	obs.mu.Unlock()
	if err := bf2.Close(); err != nil {
		t.Fatalf("buffered open close: %v", err)
	}
	if gotBufOpenFlags != gofuse.FOPEN_KEEP_CACHE {
		t.Fatalf("buffered Open OpenFlags = %#x, want FOPEN_KEEP_CACHE (%#x)", gotBufOpenFlags, gofuse.FOPEN_KEEP_CACHE)
	}

	// 2. Direct create (O_CREAT|O_RDWR|O_DIRECT) must reply FOPEN_DIRECT_IO | FOPEN_PARALLEL_DIRECT_WRITES.
	directCreatePath := filepath.Join(mp, "direct-create.bin")
	dcFD, err := unix.Open(directCreatePath, unix.O_CREAT|unix.O_EXCL|unix.O_RDWR|unix.O_DIRECT, 0o644)
	if err != nil {
		t.Fatalf("direct create open: %v", err)
	}
	_ = unix.Close(dcFD)
	obs.mu.Lock()
	gotDirectCreateFlags := obs.lastCreateFlags
	obs.mu.Unlock()
	wantDirectRW := uint32(gofuse.FOPEN_DIRECT_IO | gofuse.FOPEN_PARALLEL_DIRECT_WRITES)
	if gotDirectCreateFlags != wantDirectRW {
		t.Fatalf("O_DIRECT Create OpenFlags = %#x, want %#x", gotDirectCreateFlags, wantDirectRW)
	}

	// 3. Open targetPath with O_RDONLY|O_DIRECT (must set FOPEN_DIRECT_IO only,
	//    avoiding FUSE_I_CACHE_IO_MODE) alongside O_RDWR|O_DIRECT.
	roFD, err := unix.Open(targetPath, unix.O_RDONLY|unix.O_DIRECT, 0)
	if err != nil {
		t.Fatalf("open O_RDONLY|O_DIRECT: %v", err)
	}
	defer func() { _ = unix.Close(roFD) }()
	obs.mu.Lock()
	gotDirectROFlags := obs.lastOpenFlags
	obs.mu.Unlock()
	if gotDirectROFlags != gofuse.FOPEN_DIRECT_IO {
		t.Fatalf("O_RDONLY|O_DIRECT OpenFlags = %#x, want FOPEN_DIRECT_IO (%#x)", gotDirectROFlags, gofuse.FOPEN_DIRECT_IO)
	}

	rwFD, err := unix.Open(targetPath, unix.O_RDWR|unix.O_DIRECT, 0)
	if err != nil {
		t.Fatalf("open O_RDWR|O_DIRECT: %v", err)
	}
	defer func() { _ = unix.Close(rwFD) }()
	obs.mu.Lock()
	gotDirectRWFlags := obs.lastOpenFlags
	obs.mu.Unlock()
	if gotDirectRWFlags != wantDirectRW {
		t.Fatalf("O_RDWR|O_DIRECT OpenFlags = %#x, want %#x", gotDirectRWFlags, wantDirectRW)
	}

	// 4. Enable barrier and dispatch two concurrent non-extending O_DIRECT
	//    pwrite(2) calls on disjoint 4 KiB blocks. Only if the kernel kept
	//    FOPEN_PARALLEL_DIRECT_WRITES (shared inode lock) can both reach
	//    Adapter.Write concurrently (maxInFlight >= 2) and unblock the barrier.
	obs.enableWriteBarrier(0)
	defer obs.releaseWriteBarrier()

	blkA := alignedDirectBuf(4096, 'A')
	blkB := alignedDirectBuf(4096, 'B')
	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		n, perr := unix.Pwrite(rwFD, blkA, 0)
		if perr != nil || n != len(blkA) {
			errCh <- fmt.Errorf("pwrite A: n=%d err=%v", n, perr)
		}
	}()
	go func() {
		defer wg.Done()
		n, perr := unix.Pwrite(rwFD, blkB, 4096)
		if perr != nil || n != len(blkB) {
			errCh <- fmt.Errorf("pwrite B: n=%d err=%v", n, perr)
		}
	}()
	wg.Wait()
	close(errCh)
	for werr := range errCh {
		t.Fatal(werr)
	}

	if gotMax := obs.maxInFlight.Load(); gotMax < 2 {
		t.Fatalf("kernel serialized O_DIRECT writes: maxInFlight = %d, want >= 2", gotMax)
	}

	// Verify written blocks read back cleanly via O_DIRECT pread.
	readBuf := alignedDirectBuf(8192, 0)
	n, err := unix.Pread(roFD, readBuf, 0)
	if err != nil || n != len(readBuf) {
		t.Fatalf("direct pread: n=%d err=%v", n, err)
	}
	if !bytes.Equal(readBuf[:4096], blkA) || !bytes.Equal(readBuf[4096:], blkB) {
		t.Fatalf("readback mismatch after parallel O_DIRECT writes")
	}

	// 5. Verify mmap(MAP_SHARED) works on the FOPEN_DIRECT_IO handle (CAP_DIRECT_IO_ALLOW_MMAP).
	mapped, err := unix.Mmap(rwFD, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		t.Fatalf("mmap(MAP_SHARED) on O_DIRECT handle failed: %v", err)
	}
	if !bytes.Equal(mapped, blkA) {
		_ = unix.Munmap(mapped)
		t.Fatalf("mmap(MAP_SHARED) contents mismatch")
	}
	if err := unix.Munmap(mapped); err != nil {
		t.Fatalf("munmap: %v", err)
	}

	// 6. Verify O_DIRECT|O_DSYNC and O_DIRECT|O_SYNC writes enforce the
	//    durability barrier (flushing to mem backend before pwrite returns)
	//    even under PolicyWriteBack with FlushInterval=time.Hour.
	for _, tc := range []struct {
		name  string
		flags int
		fill  byte
	}{
		{name: "o_direct_dsync", flags: unix.O_RDWR | unix.O_DIRECT | unix.O_DSYNC, fill: 'D'},
		{name: "o_direct_sync", flags: unix.O_RDWR | unix.O_DIRECT | unix.O_SYNC, fill: 'S'},
	} {
		syncPath := filepath.Join(mp, tc.name+".bin")
		syncFD, serr := unix.Open(syncPath, unix.O_CREAT|unix.O_EXCL|tc.flags, 0o644)
		if serr != nil {
			t.Fatalf("%s open: %v", tc.name, serr)
		}
		payload := alignedDirectBuf(4096, tc.fill)
		wn, werr := unix.Pwrite(syncFD, payload, 0)
		if werr != nil || wn != len(payload) {
			_ = unix.Close(syncFD)
			t.Fatalf("%s pwrite: n=%d err=%v", tc.name, wn, werr)
		}
		// Immediately inspect underlying mem backend BEFORE closing or draining!
		memAttr, lerr := mem.Lookup(ctx, inofs.RootIno, tc.name+".bin")
		if lerr != nil {
			_ = unix.Close(syncFD)
			t.Fatalf("%s backend Lookup before close/drain: %v", tc.name, lerr)
		}
		gotMem := make([]byte, len(payload))
		rn, rerr := mem.ReadAt(ctx, memAttr.Ino, 0, gotMem)
		_ = unix.Close(syncFD)
		if rerr != nil || rn != len(payload) || !bytes.Equal(gotMem, payload) {
			t.Fatalf("%s write was NOT durable before pwrite returned: n=%d err=%v", tc.name, rn, rerr)
		}
	}

	// 7. Verify mounting without EnableDirectIoMmap (modeling a kernel without
	//    CAP_DIRECT_IO_ALLOW_MMAP) keeps O_DIRECT opens on FOPEN_KEEP_CACHE.
	adNoCap := adapter.New(wb, adapter.Config{
		Exclusive:          true,
		KeepCache:          &kc,
		EnableDirectIOMmap: false,
		AttrTTL:            30 * time.Second,
		EntryTTL:           30 * time.Second,
	})
	if err := adNoCap.Start(ctx); err != nil {
		t.Fatalf("start adNoCap: %v", err)
	}
	t.Cleanup(func() { _ = adNoCap.Stop(ctx) })
	obsNoCap := &parallelWriteObserverFS{Adapter: adNoCap}
	mpNoCap := t.TempDir()
	srvNoCap, err := gofuse.NewServer(obsNoCap, mpNoCap, &gofuse.MountOptions{
		FsName:             "drive9-pdw-nocap",
		Name:               "drive9",
		MaxWrite:           1024 * 1024,
		EnableDirectIoMmap: false,
		DirectMountStrict:  os.Geteuid() == 0,
	})
	if err != nil {
		t.Fatalf("mount no-cap server: %v", err)
	}
	go srvNoCap.Serve()
	t.Cleanup(func() {
		if err := srvNoCap.Unmount(); err != nil {
			t.Error(err)
		}
	})
	if err := srvNoCap.WaitMount(); err != nil {
		t.Fatalf("WaitMount no-cap: %v", err)
	}
	ncFD, err := unix.Open(filepath.Join(mpNoCap, "parallel-direct.bin"), unix.O_RDWR|unix.O_DIRECT, 0)
	if err != nil {
		t.Fatalf("no-cap O_DIRECT open: %v", err)
	}
	_ = unix.Close(ncFD)
	obsNoCap.mu.Lock()
	gotNoCapFlags := obsNoCap.lastOpenFlags
	obsNoCap.mu.Unlock()
	if gotNoCapFlags != gofuse.FOPEN_KEEP_CACHE {
		t.Fatalf("no-cap O_DIRECT OpenFlags = %#x, want FOPEN_KEEP_CACHE (%#x)", gotNoCapFlags, gofuse.FOPEN_KEEP_CACHE)
	}
}
