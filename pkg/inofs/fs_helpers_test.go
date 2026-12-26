package inofs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
)

func TestInodePartitionsAreDisjoint(t *testing.T) {
	if RemoteInoMax >= GitInoBase {
		t.Fatalf("RemoteInoMax (%#x) overlaps GitInoBase (%#x)", RemoteInoMax, GitInoBase)
	}
	if GitInoEnd > LocalInoBase {
		t.Fatalf("GitInoEnd (%#x) overlaps LocalInoBase (%#x)", GitInoEnd, LocalInoBase)
	}
	if LocalInoEnd > SpecialInoBase {
		t.Fatalf("LocalInoEnd (%#x) overlaps SpecialInoBase (%#x)", LocalInoEnd, SpecialInoBase)
	}
	if SpecialInoEnd > TempInoBase {
		t.Fatalf("SpecialInoEnd (%#x) overlaps TempInoBase (%#x)", SpecialInoEnd, TempInoBase)
	}
	if PublishedInoBase != SpecialInoEnd {
		t.Fatalf("PublishedInoBase (%#x) must start after SpecialInoEnd (%#x)", PublishedInoBase, SpecialInoEnd)
	}
	if PublishedInoEnd != TempInoBase {
		t.Fatalf("PublishedInoEnd (%#x) must end at TempInoBase (%#x)", PublishedInoEnd, TempInoBase)
	}

	samples := []struct {
		ino                       uint64
		git, loc, spec, pub, temp bool
	}{
		{RootIno, false, false, false, false, false},
		{RemoteInoMin, false, false, false, false, false},
		{RemoteInoMax, false, false, false, false, false},
		{GitInoBase, true, false, false, false, false},
		{GitInoEnd - 1, true, false, false, false, false},
		{LocalInoBase, false, true, false, false, false},
		{LocalInoEnd - 1, false, true, false, false, false},
		{SpecialInoBase, false, false, true, false, false},
		{SpecialInoEnd - 1, false, false, true, false, false},
		{PublishedInoBase, false, false, false, true, false},
		{PublishedInoEnd - 1, false, false, false, true, false},
		{TempInoBase, false, false, false, false, true},
		{TempInoEnd - 1, false, false, false, false, true},
	}
	for _, tc := range samples {
		if IsGitIno(tc.ino) != tc.git ||
			IsLocalIno(tc.ino) != tc.loc ||
			IsSpecialIno(tc.ino) != tc.spec ||
			IsPublishedIno(tc.ino) != tc.pub ||
			IsTempIno(tc.ino) != tc.temp {
			t.Fatalf("ino %#x classification mismatch: git=%v loc=%v spec=%v pub=%v temp=%v",
				tc.ino, IsGitIno(tc.ino), IsLocalIno(tc.ino), IsSpecialIno(tc.ino), IsPublishedIno(tc.ino), IsTempIno(tc.ino))
		}
	}
}

func TestForwardHelpersNilFS(t *testing.T) {
	ctx := context.Background()
	if err := ForwardAccess(ctx, nil, RootIno, AccessR); !errors.Is(err, ErrNoSys) {
		t.Fatalf("ForwardAccess(nil) = %v, want ErrNoSys", err)
	}
	if _, err := ForwardBatchCreate(ctx, nil, nil); !errors.Is(err, ErrNoSys) {
		t.Fatalf("ForwardBatchCreate(nil) = %v, want ErrNoSys", err)
	}
	if _, err := ForwardWriteSegments(ctx, nil, RootIno, nil, nil); !errors.Is(err, ErrNoSys) {
		t.Fatalf("ForwardWriteSegments(nil) = %v, want ErrNoSys", err)
	}
	if err := ForwardFallocate(ctx, nil, RootIno, 0, 10, 0); !errors.Is(err, ErrNoSys) {
		t.Fatalf("ForwardFallocate(nil) = %v, want ErrNoSys", err)
	}
	if _, err := ForwardCopyFileRange(ctx, nil, RootIno, 0, RootIno, 0, 4); !errors.Is(err, ErrNoSys) {
		t.Fatalf("ForwardCopyFileRange(nil) = %v, want ErrNoSys", err)
	}
	if _, err := CopyFileRangeFallback(ctx, nil, RootIno, 0, RootIno, 0, 4); !errors.Is(err, ErrNoSys) {
		t.Fatalf("CopyFileRangeFallback(nil) = %v, want ErrNoSys", err)
	}
	if _, err := ForwardLseek(ctx, nil, RootIno, 0, SeekData); !errors.Is(err, ErrNoSys) {
		t.Fatalf("ForwardLseek(nil) = %v, want ErrNoSys", err)
	}
}

func TestCopyFileRangeFallbackOverlappingSelfCopy(t *testing.T) {
	ctx := context.Background()
	m := NewMemFS()
	attr, f, err := m.Create(ctx, RootIno, "overlap.bin", 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	_ = f.Release(ctx)

	// Build a payload > 256 KiB so the backward chunked loop executes multiple chunks.
	orig := make([]byte, 600*1024)
	for i := range orig {
		orig[i] = byte((i*31 + 7) & 0xff)
	}
	if _, err := m.WriteAt(ctx, attr.Ino, 0, orig); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Copy [0, 500 KiB) -> [100 KiB, 600 KiB) on the same inode (overlapping forward).
	const copyLen = 500 * 1024
	const dstOff = 100 * 1024
	n, err := CopyFileRangeFallback(ctx, m, attr.Ino, 0, attr.Ino, dstOff, copyLen)
	if err != nil || n != copyLen {
		t.Fatalf("CopyFileRangeFallback = (%d, %v), want (%d, nil)", n, err, copyLen)
	}

	got := make([]byte, len(orig))
	rn, err := m.ReadAt(ctx, attr.Ino, 0, got)
	if err != nil || rn != len(orig) {
		t.Fatalf("ReadAt = (%d, %v)", rn, err)
	}
	want := make([]byte, len(orig))
	copy(want, orig)
	copy(want[dstOff:], orig[:copyLen])
	if !bytes.Equal(got, want) {
		t.Fatalf("overlapping self-copy corrupted bytes")
	}
}

func TestCheckAccess(t *testing.T) {
	defUID, defGID := uint32(1000), uint32(2000)
	attr := Attr{Kind: KindRegular, Mode: 0o640}
	if err := CheckAccess(attr, Caller{UID: 1000, GID: 9999}, AccessR|AccessW, &defUID, &defGID, nil); err != nil {
		t.Fatalf("owner rw expected nil, got %v", err)
	}
	if err := CheckAccess(attr, Caller{UID: 1001, GID: 9999}, AccessR, &defUID, &defGID, func(_ Caller, gid uint32) bool { return gid == 2000 }); err != nil {
		t.Fatalf("supplementary group read expected nil, got %v", err)
	}
	if err := CheckAccess(attr, Caller{UID: 1001, GID: 2000}, AccessW, &defUID, &defGID, nil); !errors.Is(err, ErrAccess) {
		t.Fatalf("group write expected ErrAccess, got %v", err)
	}
	if err := CheckAccess(attr, Caller{UID: 0, GID: 0}, AccessX, &defUID, &defGID, nil); !errors.Is(err, ErrAccess) {
		t.Fatalf("root exec on non-exec file expected ErrAccess, got %v", err)
	}
}
