package localize

import (
	"bytes"
	"context"
	"errors"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Zero-Copy BackingFD and O_WRONLY Writeback Upgrade Tests */

func TestLocalFileBackingFDLifecycleAndRace(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	dirAttr, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	attr, f, err := l.Create(ctx, dirAttr.Ino, "bundle.js", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := f.WriteAt(ctx, 0, []byte("console.log(1);")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	fdp, ok := f.(inofs.BackingFDProvider)
	if !ok {
		t.Fatalf("localFile does not implement inofs.BackingFDProvider")
	}
	fd, valid := fdp.BackingFD()
	if !valid || fd == ^uintptr(0) {
		t.Fatalf("BackingFD() = (%d, %v), want valid fd", fd, valid)
	}

	// Concurrent BackingFD calls racing with Release must be race-free and never
	// return a bogus fd after close.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				gotFD, gotOK := fdp.BackingFD()
				if gotOK && gotFD == ^uintptr(0) {
					t.Errorf("BackingFD returned invalid sentinel fd")
				}
			}
		}()
	}
	if err := f.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}
	wg.Wait()

	if _, valid := fdp.BackingFD(); valid {
		t.Fatalf("BackingFD() = true after Release, want false")
	}

	// Re-open O_RDONLY and verify BackingFD is valid and WriteAt is rejected.
	rf, err := l.Open(ctx, attr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("Open O_RDONLY: %v", err)
	}
	defer func() { _ = rf.Release(ctx) }()
	if _, valid := rf.(inofs.BackingFDProvider).BackingFD(); !valid {
		t.Fatalf("O_RDONLY handle BackingFD() = false, want true")
	}
	if _, err := rf.WriteAt(ctx, 0, []byte("nope")); !errors.Is(err, inofs.ErrAccess) {
		t.Fatalf("O_RDONLY WriteAt err = %v, want ErrAccess", err)
	}
}

func TestLocalFileWriteOnlyUpgradeForWritebackRMW(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	dirAttr, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	// Create with O_WRONLY upgrades to O_RDWR so RMW ReadAt and BackingFD work.
	attr, cf, err := l.Create(ctx, dirAttr.Ino, "rmw.bin", 0o644, uint32(os.O_WRONLY|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create O_WRONLY: %v", err)
	}
	if _, err := cf.WriteAt(ctx, 0, []byte("abcdef")); err != nil {
		t.Fatalf("WriteAt on O_WRONLY create: %v", err)
	}
	buf := make([]byte, 16)
	n, err := cf.ReadAt(ctx, 0, buf)
	if err != nil || string(buf[:n]) != "abcdef" {
		t.Fatalf("ReadAt on O_WRONLY create = (%q, %v), want (\"abcdef\", nil)", buf[:n], err)
	}
	if _, valid := cf.(inofs.BackingFDProvider).BackingFD(); !valid {
		t.Fatalf("upgraded O_WRONLY create handle BackingFD() = false, want true")
	}
	if err := cf.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Create with O_WRONLY|O_CREATE|O_EXCL on existing file still returns ErrExist.
	if _, _, err := l.Create(ctx, dirAttr.Ino, "rmw.bin", 0o644, uint32(os.O_WRONLY|os.O_CREATE|os.O_EXCL)); !errors.Is(err, inofs.ErrExist) {
		t.Fatalf("Create O_EXCL existing err = %v, want ErrExist", err)
	}

	// Open with O_WRONLY on a 0644 file upgrades to O_RDWR for RMW reads.
	wf, err := l.Open(ctx, attr.Ino, uint32(os.O_WRONLY))
	if err != nil {
		t.Fatalf("Open O_WRONLY: %v", err)
	}
	n, err = wf.ReadAt(ctx, 0, buf)
	if err != nil || string(buf[:n]) != "abcdef" {
		t.Fatalf("ReadAt on O_WRONLY open = (%q, %v), want (\"abcdef\", nil)", buf[:n], err)
	}
	if _, err := wf.WriteAt(ctx, 3, []byte("XYZ")); err != nil {
		t.Fatalf("WriteAt on O_WRONLY open: %v", err)
	}
	if err := wf.Release(ctx); err != nil {
		t.Fatalf("Release wf: %v", err)
	}
	if got := string(mustReadFile(t, l, attr.Ino)); got != "abcXYZ" {
		t.Fatalf("file content = %q, want \"abcXYZ\"", got)
	}

	// Write-only mode 0200 fallback: O_RDWR fails with EACCES and falls back to O_WRONLY.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		woAttr := mustWriteFile(t, l, dirAttr.Ino, "wonly.bin", []byte("init"))
		mode := uint32(0o200)
		if _, err := l.SetAttr(ctx, woAttr.Ino, inofs.SetAttrRequest{Mode: &mode}); err != nil {
			t.Fatalf("chmod 0200: %v", err)
		}
		f, err := l.Open(ctx, woAttr.Ino, uint32(os.O_WRONLY))
		if err != nil {
			t.Fatalf("Open O_WRONLY on 0200 file failed: %v", err)
		}
		if _, valid := f.(inofs.BackingFDProvider).BackingFD(); valid {
			t.Fatalf("non-readable fallback O_WRONLY handle BackingFD() = true, want false")
		}
		if _, err := f.WriteAt(ctx, 0, []byte("OVER")); err != nil {
			t.Fatalf("WriteAt on 0200 fallback handle: %v", err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("Release 0200 handle: %v", err)
		}
		modeRestore := uint32(0o644)
		if _, err := l.SetAttr(ctx, woAttr.Ino, inofs.SetAttrRequest{Mode: &modeRestore}); err != nil {
			t.Fatalf("chmod 0644: %v", err)
		}
		if got := string(mustReadFile(t, l, woAttr.Ino)); got != "OVER" {
			t.Fatalf("0200 fallback content = %q, want \"OVER\"", got)
		}
	}
}

/* LseekFS and CopyRangeFS Tests */

func TestLocalizeLseekLocalAndRemote(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	// Remote file delegates through ForwardLseek to MemFS.
	remAttr := mustWriteFile(t, l, inofs.RootIno, "remote.txt", []byte("0123456789"))
	off, err := l.Lseek(ctx, remAttr.Ino, 2, inofs.SeekData)
	if err != nil || off != 2 {
		t.Fatalf("remote SEEK_DATA = (%d, %v), want (2, nil)", off, err)
	}
	off, err = l.Lseek(ctx, remAttr.Ino, 2, inofs.SeekHole)
	if err != nil || off != 10 {
		t.Fatalf("remote SEEK_HOLE = (%d, %v), want (10, nil)", off, err)
	}
	if _, err := l.Lseek(ctx, remAttr.Ino, 10, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("remote SEEK_DATA at EOF err = %v, want ErrNXIO", err)
	}

	// Local sparse file: hole at [0, 512 KiB), data at [512 KiB, 512 KiB + 4 KiB), trailing hole to 1 MiB.
	dirAttr, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	locAttr, lf, err := l.Create(ctx, dirAttr.Ino, "sparse.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create sparse.bin: %v", err)
	}
	const (
		dataOff  = 512 * 1024
		dataLen  = 4096
		fileSize = 1024 * 1024
	)
	sz := int64(fileSize)
	if _, err := l.SetAttr(ctx, locAttr.Ino, inofs.SetAttrRequest{Size: &sz}); err != nil {
		t.Fatalf("SetAttr size: %v", err)
	}
	if _, err := lf.WriteAt(ctx, dataOff, bytes.Repeat([]byte("A"), dataLen)); err != nil {
		t.Fatalf("WriteAt sparse data: %v", err)
	}

	dataStart, err := l.Lseek(ctx, locAttr.Ino, 0, inofs.SeekData)
	if err != nil {
		t.Fatalf("local SEEK_DATA(0): %v", err)
	}
	if dataStart < 0 || dataStart > dataOff {
		t.Fatalf("local SEEK_DATA(0) = %d, want in [0, %d]", dataStart, dataOff)
	}
	holeAfterData, err := l.Lseek(ctx, locAttr.Ino, dataOff, inofs.SeekHole)
	if err != nil {
		t.Fatalf("local SEEK_HOLE(dataOff): %v", err)
	}
	if holeAfterData < dataOff+dataLen || holeAfterData > fileSize {
		t.Fatalf("local SEEK_HOLE(dataOff) = %d, want in [%d, %d]", holeAfterData, dataOff+dataLen, fileSize)
	}
	if _, err := l.Lseek(ctx, locAttr.Ino, fileSize, inofs.SeekData); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("local SEEK_DATA at EOF err = %v, want ErrNXIO", err)
	}
	if _, err := l.Lseek(ctx, locAttr.Ino, fileSize+4096, inofs.SeekHole); !errors.Is(err, inofs.ErrNXIO) {
		t.Fatalf("local SEEK_HOLE past EOF err = %v, want ErrNXIO", err)
	}

	// Unlinked-while-open local file still supports Lseek via open handle.
	if err := l.Unlink(ctx, dirAttr.Ino, "sparse.bin"); err != nil {
		t.Fatalf("Unlink sparse.bin: %v", err)
	}
	unlinkedData, err := l.Lseek(ctx, locAttr.Ino, dataOff, inofs.SeekData)
	if err != nil || unlinkedData != dataOff {
		t.Fatalf("unlinked local SEEK_DATA(dataOff) = (%d, %v), want (%d, nil)", unlinkedData, err, dataOff)
	}
	_ = lf.Release(ctx)

	// Directory and invalid arguments.
	if _, err := l.Lseek(ctx, dirAttr.Ino, 0, inofs.SeekData); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("local dir Lseek err = %v, want ErrIsDir", err)
	}
	if _, err := l.Lseek(ctx, remAttr.Ino, -1, inofs.SeekData); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative offset Lseek err = %v, want ErrInvalid", err)
	}
	if _, err := l.Lseek(ctx, remAttr.Ino, 0, 99); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("invalid whence Lseek err = %v, want ErrInvalid", err)
	}
}

type spyCopyRangeFS struct {
	*inofs.MemFS
	copyCalls atomic.Int64
}

func (s *spyCopyRangeFS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	s.copyCalls.Add(1)
	return s.MemFS.CopyFileRange(ctx, srcIno, srcOff, dstIno, dstOff, length)
}

func TestLocalizeCopyFileRangePlanesAndQuota(t *testing.T) {
	ctx := context.Background()
	spy := &spyCopyRangeFS{MemFS: inofs.NewMemFS()}
	l := mustNewLocalize(t, spy, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
		QuotaBytes:        1024,
	})

	dirAttr, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	// 1. Remote -> Remote delegates directly to inner CopyRangeFS.
	remSrc := mustWriteFile(t, l, inofs.RootIno, "rsrc.txt", []byte("0123456789"))
	remDst := mustWriteFile(t, l, inofs.RootIno, "rdst.txt", nil)
	n, err := l.CopyFileRange(ctx, remSrc.Ino, 2, remDst.Ino, 0, 5)
	if err != nil || n != 5 {
		t.Fatalf("remote->remote CopyFileRange = (%d, %v), want (5, nil)", n, err)
	}
	if spy.copyCalls.Load() != 1 {
		t.Fatalf("inner CopyFileRange calls = %d, want 1", spy.copyCalls.Load())
	}
	if got := string(mustReadFile(t, l, remDst.Ino)); got != "23456" {
		t.Fatalf("rdst content = %q, want \"23456\"", got)
	}

	// 2. Local -> Local (including overlapping same-inode copy).
	locSrc := mustWriteFile(t, l, dirAttr.Ino, "lsrc.txt", []byte("ABCDEFGHIJ"))
	locDst := mustWriteFile(t, l, dirAttr.Ino, "ldst.txt", []byte("0000000000"))
	n, err = l.CopyFileRange(ctx, locSrc.Ino, 3, locDst.Ino, 2, 4)
	if err != nil || n != 4 {
		t.Fatalf("local->local CopyFileRange = (%d, %v), want (4, nil)", n, err)
	}
	if got := string(mustReadFile(t, l, locDst.Ino)); got != "00DEFG0000" {
		t.Fatalf("ldst content = %q, want \"00DEFG0000\"", got)
	}
	n, err = l.CopyFileRange(ctx, locSrc.Ino, 0, locSrc.Ino, 2, 6)
	if err != nil || n != 6 {
		t.Fatalf("local overlapping CopyFileRange = (%d, %v), want (6, nil)", n, err)
	}
	if got := string(mustReadFile(t, l, locSrc.Ino)); got != "ABABCDEF"[:8]+"IJ" {
		t.Fatalf("lsrc overlapping content = %q, want \"ABABCDEFIJ\"", got)
	}

	// 3. Cross-plane: Remote -> Local and Local -> Remote.
	locFromRem := mustWriteFile(t, l, dirAttr.Ino, "from_rem.txt", nil)
	n, err = l.CopyFileRange(ctx, remSrc.Ino, 0, locFromRem.Ino, 0, 100)
	if err != nil || n != 10 {
		t.Fatalf("remote->local CopyFileRange = (%d, %v), want (10, nil)", n, err)
	}
	if got := string(mustReadFile(t, l, locFromRem.Ino)); got != "0123456789" {
		t.Fatalf("from_rem content = %q, want \"0123456789\"", got)
	}

	remFromLoc := mustWriteFile(t, l, inofs.RootIno, "from_loc.txt", nil)
	n, err = l.CopyFileRange(ctx, locFromRem.Ino, 4, remFromLoc.Ino, 0, 6)
	if err != nil || n != 6 {
		t.Fatalf("local->remote CopyFileRange = (%d, %v), want (6, nil)", n, err)
	}
	if got := string(mustReadFile(t, l, remFromLoc.Ino)); got != "456789" {
		t.Fatalf("from_loc content = %q, want \"456789\"", got)
	}

	// 4. Quota enforcement on local destination (QuotaBytes = 1024).
	bigRem := mustWriteFile(t, l, inofs.RootIno, "big.bin", bytes.Repeat([]byte("Z"), 2048))
	locQuotaDst := mustWriteFile(t, l, dirAttr.Ino, "quota.bin", nil)
	if _, err := l.CopyFileRange(ctx, bigRem.Ino, 0, locQuotaDst.Ino, 0, 2048); !errors.Is(err, inofs.ErrNoSpace) {
		t.Fatalf("over-quota CopyFileRange err = %v, want ErrNoSpace", err)
	}

	// 5. Validation errors.
	if _, err := l.CopyFileRange(ctx, dirAttr.Ino, 0, locDst.Ino, 0, 4); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("dir src CopyFileRange err = %v, want ErrIsDir", err)
	}
	if _, err := l.CopyFileRange(ctx, locSrc.Ino, 0, dirAttr.Ino, 0, 4); !errors.Is(err, inofs.ErrIsDir) {
		t.Fatalf("dir dst CopyFileRange err = %v, want ErrIsDir", err)
	}
	if _, err := l.CopyFileRange(ctx, locSrc.Ino, -1, locDst.Ino, 0, 4); !errors.Is(err, inofs.ErrInvalid) {
		t.Fatalf("negative srcOff err = %v, want ErrInvalid", err)
	}
	if n, err := l.CopyFileRange(ctx, locSrc.Ino, 0, locDst.Ino, 0, 0); err != nil || n != 0 {
		t.Fatalf("zero-len CopyFileRange = (%d, %v), want (0, nil)", n, err)
	}
}

func TestLocalizeCopyFileRangeLargeOverlappingSelfCopy(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	dirAttr, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	// Build a 600 KiB deterministic payload (> 256 KiB copy chunk size) so the
	// backward overlapping loop exercises multiple chunks.
	const totalSize = 600 * 1024
	orig := make([]byte, totalSize)
	for i := range orig {
		orig[i] = byte((i*31 + 7) & 0xff)
	}
	fAttr := mustWriteFile(t, l, dirAttr.Ino, "overlap.bin", orig)

	// Forward overlapping self-copy: [0, 400 KiB) -> [128 KiB, 528 KiB).
	const (
		copyLen = 400 * 1024
		shift   = 128 * 1024
	)
	n, err := l.CopyFileRange(ctx, fAttr.Ino, 0, fAttr.Ino, shift, copyLen)
	if err != nil || n != copyLen {
		t.Fatalf("forward overlapping CopyFileRange = (%d, %v), want (%d, nil)", n, err, copyLen)
	}
	want := append([]byte(nil), orig...)
	copy(want[shift:shift+copyLen], orig[:copyLen])
	got := mustReadFile(t, l, fAttr.Ino)
	if !bytes.Equal(got, want) {
		t.Fatalf("forward overlapping CopyFileRange corrupted bytes (len got=%d want=%d)", len(got), len(want))
	}

	// Backward overlapping self-copy: [128 KiB, 528 KiB) -> [0, 400 KiB).
	n, err = l.CopyFileRange(ctx, fAttr.Ino, shift, fAttr.Ino, 0, copyLen)
	if err != nil || n != copyLen {
		t.Fatalf("backward overlapping CopyFileRange = (%d, %v), want (%d, nil)", n, err, copyLen)
	}
	want2 := append([]byte(nil), want...)
	copy(want2[:copyLen], want[shift:shift+copyLen])
	got2 := mustReadFile(t, l, fAttr.Ino)
	if !bytes.Equal(got2, want2) {
		t.Fatalf("backward overlapping CopyFileRange corrupted bytes (len got=%d want=%d)", len(got2), len(want2))
	}
}

func TestLocalFileConcurrentReadWriteFsyncReleaseRace(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	l := mustNewLocalize(t, mem, Config{
		LocalRoot:         t.TempDir(),
		LocalOnlyPatterns: []string{"node_modules"},
	})

	dirAttr, err := l.Mkdir(ctx, inofs.RootIno, "node_modules", 0o755)
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	for iter := 0; iter < 15; iter++ {
		_, f, err := l.Create(ctx, dirAttr.Ino, "race.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE|os.O_TRUNC))
		if err != nil {
			t.Fatalf("iter %d Create: %v", iter, err)
		}
		if _, err := f.WriteAt(ctx, 0, []byte("initial-payload")); err != nil {
			t.Fatalf("iter %d seed WriteAt: %v", iter, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			<-start
			buf := make([]byte, 32)
			for i := 0; i < 100; i++ {
				if _, rerr := f.ReadAt(ctx, 0, buf); rerr != nil && !errors.Is(rerr, inofs.ErrStale) {
					t.Errorf("ReadAt unexpected err: %v", rerr)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 100; i++ {
				if _, werr := f.WriteAt(ctx, 0, []byte("updated-payload")); werr != nil && !errors.Is(werr, inofs.ErrStale) {
					t.Errorf("WriteAt unexpected err: %v", werr)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 50; i++ {
				if serr := f.Fsync(ctx, true); serr != nil && !errors.Is(serr, inofs.ErrStale) {
					t.Errorf("Fsync unexpected err: %v", serr)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			if rerr := f.Release(ctx); rerr != nil {
				t.Errorf("Release unexpected err: %v", rerr)
			}
		}()
		close(start)
		wg.Wait()

		// Post-Release operations must deterministically fail with ErrStale.
		if _, rerr := f.ReadAt(ctx, 0, make([]byte, 8)); !errors.Is(rerr, inofs.ErrStale) {
			t.Fatalf("post-Release ReadAt err = %v, want ErrStale", rerr)
		}
		if _, werr := f.WriteAt(ctx, 0, []byte("x")); !errors.Is(werr, inofs.ErrStale) {
			t.Fatalf("post-Release WriteAt err = %v, want ErrStale", werr)
		}
		if serr := f.Fsync(ctx, false); !errors.Is(serr, inofs.ErrStale) {
			t.Fatalf("post-Release Fsync err = %v, want ErrStale", serr)
		}
	}
}
