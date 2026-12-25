package adapter

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/localize"
)

/* OpenDir Flags (FOPEN_CACHE_DIR) Tests */

func TestAdapterOpenDirFlagsExclusiveVsShared(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()

	excl := New(mem, Config{Exclusive: true})
	if err := excl.Start(ctx); err != nil {
		t.Fatalf("start exclusive: %v", err)
	}
	t.Cleanup(func() { _ = excl.Stop(ctx) })

	var exclOut gofuse.OpenOut
	if st := excl.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &exclOut); st != gofuse.OK {
		t.Fatalf("exclusive OpenDir: %v", st)
	}
	wantExcl := uint32(gofuse.FOPEN_KEEP_CACHE | gofuse.FOPEN_CACHE_DIR)
	if exclOut.OpenFlags != wantExcl {
		t.Fatalf("exclusive OpenDir OpenFlags = %#x, want %#x", exclOut.OpenFlags, wantExcl)
	}
	excl.ReleaseDir(&gofuse.ReleaseIn{Fh: exclOut.Fh})

	shared := New(mem, Config{Exclusive: false})
	if err := shared.Start(ctx); err != nil {
		t.Fatalf("start shared: %v", err)
	}
	t.Cleanup(func() { _ = shared.Stop(ctx) })

	var sharedOut gofuse.OpenOut
	if st := shared.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &sharedOut); st != gofuse.OK {
		t.Fatalf("shared OpenDir: %v", st)
	}
	if sharedOut.OpenFlags != 0 {
		t.Fatalf("shared OpenDir OpenFlags = %#x, want 0", sharedOut.OpenFlags)
	}
	shared.ReleaseDir(&gofuse.ReleaseIn{Fh: sharedOut.Fh})
}

/* Streaming Cursor-Paginated ReadDir / ReadDirPlus + Rewind Tests */

type spyPagedFS struct {
	*inofs.MemFS
	pageCalls atomic.Int64
	readDirs  atomic.Int64
}

func (s *spyPagedFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	s.readDirs.Add(1)
	return s.MemFS.ReadDir(ctx, ino)
}

func (s *spyPagedFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	s.pageCalls.Add(1)
	return s.MemFS.ReadDirPage(ctx, ino, cursor, limit)
}

func parseFuseDirNames(buf []byte, stopOff uint64) []string {
	// FUSE wire dirent layout: Ino(u64), Off(u64), NameLen(u32), Typ(u32), Name, 8-byte pad.
	const headerSize = 24
	var names []string
	for pos := 0; pos+headerSize <= len(buf); {
		off := binary.LittleEndian.Uint64(buf[pos+8 : pos+16])
		nameLen := int(binary.LittleEndian.Uint32(buf[pos+16 : pos+20]))
		if nameLen == 0 || pos+headerSize+nameLen > len(buf) {
			break
		}
		names = append(names, string(buf[pos+headerSize:pos+headerSize+nameLen]))
		pad := (8 - (nameLen & 7)) & 7
		pos += headerSize + nameLen + pad
		if off >= stopOff {
			break
		}
	}
	return names
}

func drainReadDir(t *testing.T, a *Adapter, ino, fh uint64, bufSize int) []string {
	t.Helper()
	var names []string
	var off uint64
	for {
		buf := make([]byte, bufSize)
		dlist := gofuse.NewDirEntryList(buf, off)
		if st := a.ReadDir(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: ino},
			Fh:       fh,
			Offset:   off,
		}, dlist); st != gofuse.OK {
			t.Fatalf("ReadDir(off=%d): %v", off, st)
		}
		if dlist.Offset == off {
			break
		}
		parsed := parseFuseDirNames(buf, dlist.Offset)
		if len(parsed) == 0 {
			break
		}
		names = append(names, parsed...)
		off = dlist.Offset
	}
	return names
}

func TestAdapterStreamingDirPaginationAndRewind(t *testing.T) {
	ctx := context.Background()
	spy := &spyPagedFS{MemFS: inofs.NewMemFS()}
	const totalFiles = 11
	for i := 0; i < totalFiles; i++ {
		name := fmt.Sprintf("file-%02d.txt", i)
		_, f, err := spy.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		_ = f.Release(ctx)
	}

	// Page size 3 -> 11 files span 4 pages (3 + 3 + 3 + 2).
	a := New(spy, Config{DirPageSize: 3})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	var openOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &openOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}
	if spy.pageCalls.Load() != 1 {
		t.Fatalf("OpenDir fetched %d pages, want 1 (lazy pagination)", spy.pageCalls.Load())
	}

	// Drain across small buffers so multiple ReadDir calls cross page boundaries.
	names := drainReadDir(t, a, inofs.RootIno, openOut.Fh, 128)
	if len(names) != totalFiles+2 {
		t.Fatalf("got %d entries (%v), want %d", len(names), names, totalFiles+2)
	}
	if names[0] != "." || names[1] != ".." || names[2] != "file-00.txt" || names[len(names)-1] != "file-10.txt" {
		t.Fatalf("unexpected entry order: %v", names)
	}
	if got := spy.pageCalls.Load(); got != 4 {
		t.Fatalf("ReadDirPage calls across 11 entries (page=3) = %d, want 4", got)
	}

	// Add a new file and rewinddir (Offset == 0) on the same fh.
	_, f, err := spy.Create(ctx, inofs.RootIno, "file-11.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create file-11: %v", err)
	}
	_ = f.Release(ctx)

	rewound := drainReadDir(t, a, inofs.RootIno, openOut.Fh, 256)
	if len(rewound) != totalFiles+3 {
		t.Fatalf("rewound entries = %d (%v), want %d", len(rewound), rewound, totalFiles+3)
	}
	if rewound[len(rewound)-1] != "file-11.txt" {
		t.Fatalf("rewound last entry = %q, want file-11.txt", rewound[len(rewound)-1])
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: openOut.Fh})

	// Also verify ReadDirPlus pagination across 3+ pages.
	spy.pageCalls.Store(0)
	var plusOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &plusOut); st != gofuse.OK {
		t.Fatalf("OpenDir for ReadDirPlus: %v", st)
	}
	var plusOff uint64
	for {
		buf := make([]byte, 512)
		dlist := gofuse.NewDirEntryList(buf, plusOff)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       plusOut.Fh,
			Offset:   plusOff,
		}, dlist); st != gofuse.OK {
			t.Fatalf("ReadDirPlus(off=%d): %v", plusOff, st)
		}
		if dlist.Offset == plusOff {
			break
		}
		plusOff = dlist.Offset
	}
	if plusOff != uint64(totalFiles+3) {
		t.Fatalf("ReadDirPlus final offset = %d, want %d", plusOff, totalFiles+3)
	}
	if spy.pageCalls.Load() < 4 {
		t.Fatalf("ReadDirPlus pageCalls = %d, want >= 4", spy.pageCalls.Load())
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: plusOut.Fh})
}

type mergedOverlayFS struct {
	inofs.BaseFS
	extraEntry inofs.DirEntry
}

func (m *mergedOverlayFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	base, err := m.BaseFS.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
	return append(base, m.extraEntry), nil
}

func TestAdapterDoesNotBypassOverlayWithDirStreamAs(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	_, f, err := mem.Create(ctx, inofs.RootIno, "remote.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create remote.txt: %v", err)
	}
	_ = f.Release(ctx)

	// Wrap MemFS (which implements DirStreamFS) in an overlay that does NOT
	// implement DirStreamFS. Adapter must call overlay.ReadDir, not unwrap via inofs.As.
	overlay := &mergedOverlayFS{
		BaseFS:     inofs.BaseFS{Inner: mem},
		extraEntry: inofs.DirEntry{Ino: 7777, Name: "overlay-only.txt", Kind: inofs.KindRegular},
	}
	a := New(overlay, Config{})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	var openOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &openOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}
	names := drainReadDir(t, a, inofs.RootIno, openOut.Fh, 4096)
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: openOut.Fh})

	foundOverlay := false
	for _, n := range names {
		if n == "overlay-only.txt" {
			foundOverlay = true
		}
	}
	if !foundOverlay {
		t.Fatalf("overlay entry missing (Adapter bypassed overlay via inofs.As?): %v", names)
	}
}

/* Zero-Copy ReadResultFd Tests */

type fdOnlyFile struct {
	f           *os.File
	ino         uint64
	readAtCalls atomic.Int64
}

func (f *fdOnlyFile) Ino() uint64 { return f.ino }
func (f *fdOnlyFile) BackingFD() (uintptr, bool) {
	return f.f.Fd(), true
}
func (f *fdOnlyFile) ReadAt(context.Context, int64, []byte) (int, error) {
	f.readAtCalls.Add(1)
	return 0, inofs.ErrNoSys
}
func (f *fdOnlyFile) WriteAt(context.Context, int64, []byte) (int, error) { return 0, inofs.ErrNoSys }
func (f *fdOnlyFile) Flush(context.Context) error                         { return nil }
func (f *fdOnlyFile) Fsync(context.Context, bool) error                   { return nil }
func (f *fdOnlyFile) Release(context.Context) error                       { return f.f.Close() }

type fdOnlyFS struct {
	inofs.BaseFS
	hostPath string
	opened   *fdOnlyFile
}

func (fs *fdOnlyFS) Open(_ context.Context, ino uint64, _ uint32) (inofs.File, error) {
	f, err := os.Open(fs.hostPath)
	if err != nil {
		return nil, err
	}
	fs.opened = &fdOnlyFile{f: f, ino: ino}
	return fs.opened, nil
}

func TestAdapterZeroCopyReadResultFdOnLocalizeAndSpy(t *testing.T) {
	ctx := context.Background()

	// 1. Spy test proving BackingFDProvider bypasses File.ReadAt completely.
	tmpFile, err := os.CreateTemp(t.TempDir(), "splice-*")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	if _, err := tmpFile.WriteString("zero-copy-payload"); err != nil {
		t.Fatalf("write temp: %v", err)
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()

	spyFS := &fdOnlyFS{BaseFS: inofs.BaseFS{Inner: inofs.NewMemFS()}, hostPath: tmpPath}
	spyAdapter := New(spyFS, Config{})
	if err := spyAdapter.Start(ctx); err != nil {
		t.Fatalf("start spy adapter: %v", err)
	}
	t.Cleanup(func() { _ = spyAdapter.Stop(ctx) })

	var openOut gofuse.OpenOut
	if st := spyAdapter.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: 42}, Flags: uint32(os.O_RDONLY)}, &openOut); st != gofuse.OK {
		t.Fatalf("Open spy: %v", st)
	}
	buf := make([]byte, 64)
	res, st := spyAdapter.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: 42},
		Fh:       openOut.Fh,
		Offset:   0,
		Size:     64,
	}, buf)
	if st != gofuse.OK {
		t.Fatalf("Read spy: %v", st)
	}
	if spyFS.opened.readAtCalls.Load() != 0 {
		t.Fatalf("ReadAt called %d times, expected 0 (zero-copy ReadResultFd path)", spyFS.opened.readAtCalls.Load())
	}
	got, st := res.Bytes(buf)
	if st != gofuse.OK || string(got) != "zero-copy-payload" {
		t.Fatalf("ReadResultFd Bytes = (%q, %v), want (\"zero-copy-payload\", OK)", got, st)
	}
	spyAdapter.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: 42}, Fh: openOut.Fh})

	// 2. End-to-end with localize.FS: full read, offset read, partial EOF read,
	// past-EOF read, and O_WRONLY RMW read.
	mem := inofs.NewMemFS()
	loc, err := localize.New(mem, localize.Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
		FreeRatio:         -1,
	})
	if err != nil {
		t.Fatalf("localize.New: %v", err)
	}
	a := New(loc, Config{Exclusive: true})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start localize adapter: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	var dirOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "node_modules", &dirOut); st != gofuse.OK {
		t.Fatalf("Mkdir node_modules: %v", st)
	}
	var createOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: dirOut.NodeId},
		Flags:    uint32(os.O_WRONLY | os.O_CREATE | os.O_TRUNC),
		Mode:     0o644,
	}, "data.bin", &createOut); st != gofuse.OK {
		t.Fatalf("Create O_WRONLY local file: %v", st)
	}

	payload := []byte("0123456789ABCDEF")
	if wn, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
	}, payload); st != gofuse.OK || wn != uint32(len(payload)) {
		t.Fatalf("Write = (%d, %v)", wn, st)
	}

	// ReadResultFd returns Size() == requested Size (64), while Bytes() returns exact EOF-clamped slice.
	readBuf := make([]byte, 64)
	res, st = a.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
		Size:     64,
	}, readBuf)
	if st != gofuse.OK {
		t.Fatalf("Read full on O_WRONLY local handle: %v", st)
	}
	if res.Size() != 64 {
		t.Fatalf("expected ReadResultFd Size()==64, got %d", res.Size())
	}
	data, st := res.Bytes(readBuf)
	if st != gofuse.OK || !bytes.Equal(data, payload) {
		t.Fatalf("full read = (%q, %v), want %q", data, st, payload)
	}

	// Partial read near EOF.
	partBuf := make([]byte, 16)
	res, st = a.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   12,
		Size:     16,
	}, partBuf)
	if st != gofuse.OK {
		t.Fatalf("partial read status: %v", st)
	}
	part, st := res.Bytes(partBuf)
	if st != gofuse.OK || string(part) != "CDEF" {
		t.Fatalf("partial read = (%q, %v), want (\"CDEF\", OK)", part, st)
	}

	// Read at/past EOF returns empty slice with OK.
	eofBuf := make([]byte, 16)
	res, st = a.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   64,
		Size:     16,
	}, eofBuf)
	if st != gofuse.OK {
		t.Fatalf("past-EOF read status: %v", st)
	}
	eofBytes, st := res.Bytes(eofBuf)
	if st != gofuse.OK || len(eofBytes) != 0 {
		t.Fatalf("past-EOF read = (%q, %v), want empty OK", eofBytes, st)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
}

/* CopyFileRange and Lseek FUSE Syscall Tests */

type minimalFS struct {
	inofs.BaseFS
}

func TestAdapterCopyFileRangeAndLseek(t *testing.T) {
	ctx := context.Background()

	// Top FS without CopyRangeFS / LseekFS returns ENOSYS.
	minAdapter := New(&minimalFS{BaseFS: inofs.BaseFS{Inner: inofs.NewMemFS()}}, Config{})
	if err := minAdapter.Start(ctx); err != nil {
		t.Fatalf("start minimal: %v", err)
	}
	t.Cleanup(func() { _ = minAdapter.Stop(ctx) })

	if _, st := minAdapter.CopyFileRange(nil, &gofuse.CopyFileRangeIn{
		InHeader:  gofuse.InHeader{NodeId: 2},
		NodeIdOut: 3,
		Len:       10,
	}); st != gofuse.ENOSYS {
		t.Fatalf("unsupported CopyFileRange status = %v, want ENOSYS", st)
	}
	var lseekOut gofuse.LseekOut
	if st := minAdapter.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: 2},
		Whence:   inofs.SeekData,
	}, &lseekOut); st != gofuse.ENOSYS {
		t.Fatalf("unsupported Lseek status = %v, want ENOSYS", st)
	}

	// Read-only adapter rejects CopyFileRange with EROFS.
	roAdapter := New(inofs.NewMemFS(), Config{ReadOnly: true})
	if _, st := roAdapter.CopyFileRange(nil, &gofuse.CopyFileRangeIn{
		InHeader:  gofuse.InHeader{NodeId: 2},
		NodeIdOut: 3,
		Len:       10,
	}); st != gofuse.EROFS {
		t.Fatalf("readonly CopyFileRange status = %v, want EROFS", st)
	}

	// Full CopyFileRange + Lseek through Adapter over localize.FS + MemFS.
	mem := inofs.NewMemFS()
	loc, err := localize.New(mem, localize.Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
		FreeRatio:         -1,
	})
	if err != nil {
		t.Fatalf("localize.New: %v", err)
	}
	a := New(loc, Config{Exclusive: true})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start adapter: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	var srcOut, dstOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "src.bin", &srcOut); st != gofuse.OK {
		t.Fatalf("create src: %v", st)
	}
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE),
		Mode:     0o644,
	}, "dst.bin", &dstOut); st != gofuse.OK {
		t.Fatalf("create dst: %v", st)
	}
	if _, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: srcOut.NodeId},
		Fh:       srcOut.Fh,
	}, []byte("hello world!")); st != gofuse.OK {
		t.Fatalf("write src: %v", st)
	}

	// CopyFileRange with Len > MaxUint32 clamps cleanly and copies available bytes.
	copied, st := a.CopyFileRange(nil, &gofuse.CopyFileRangeIn{
		InHeader:  gofuse.InHeader{NodeId: srcOut.NodeId},
		FhIn:      srcOut.Fh,
		OffIn:     6,
		NodeIdOut: dstOut.NodeId,
		FhOut:     dstOut.Fh,
		OffOut:    0,
		Len:       uint64(math.MaxUint32) + 1024,
	})
	if st != gofuse.OK || copied != 6 {
		t.Fatalf("CopyFileRange = (%d, %v), want (6, OK)", copied, st)
	}
	readBuf := make([]byte, 16)
	res, st := a.Read(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Fh:       dstOut.Fh,
		Size:     16,
	}, readBuf)
	if st != gofuse.OK {
		t.Fatalf("read dst: %v", st)
	}
	gotDst, _ := res.Bytes(readBuf)
	if string(gotDst) != "world!" {
		t.Fatalf("dst content = %q, want \"world!\"", gotDst)
	}

	// Non-zero flags return EINVAL.
	if _, st := a.CopyFileRange(nil, &gofuse.CopyFileRangeIn{
		InHeader:  gofuse.InHeader{NodeId: srcOut.NodeId},
		NodeIdOut: dstOut.NodeId,
		Len:       4,
		Flags:     1,
	}); st != gofuse.EINVAL {
		t.Fatalf("CopyFileRange nonzero flags = %v, want EINVAL", st)
	}

	// Lseek SEEK_DATA, SEEK_HOLE, ENXIO at EOF, and EINVAL on bad whence/offset.
	if st := a.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Fh:       dstOut.Fh,
		Offset:   2,
		Whence:   inofs.SeekData,
	}, &lseekOut); st != gofuse.OK || lseekOut.Offset != 2 {
		t.Fatalf("Lseek SEEK_DATA = (%d, %v), want (2, OK)", lseekOut.Offset, st)
	}
	if st := a.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Fh:       dstOut.Fh,
		Offset:   2,
		Whence:   inofs.SeekHole,
	}, &lseekOut); st != gofuse.OK || lseekOut.Offset != 6 {
		t.Fatalf("Lseek SEEK_HOLE = (%d, %v), want (6, OK)", lseekOut.Offset, st)
	}
	if st := a.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Fh:       dstOut.Fh,
		Offset:   6,
		Whence:   inofs.SeekData,
	}, &lseekOut); st != gofuse.Status(syscall.ENXIO) {
		t.Fatalf("Lseek at EOF status = %v, want ENXIO", st)
	}
	if st := a.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Fh:       dstOut.Fh,
		Offset:   0,
		Whence:   0,
	}, &lseekOut); st != gofuse.EINVAL {
		t.Fatalf("Lseek invalid whence = %v, want EINVAL", st)
	}
	if st := a.Lseek(nil, &gofuse.LseekIn{
		InHeader: gofuse.InHeader{NodeId: dstOut.NodeId},
		Fh:       dstOut.Fh,
		Offset:   math.MaxUint64,
		Whence:   inofs.SeekData,
	}, &lseekOut); st != gofuse.EINVAL {
		t.Fatalf("Lseek negative offset = %v, want EINVAL", st)
	}
}
