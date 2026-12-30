package adapter

import (
	"context"
	"encoding/binary"
	"os"
	"testing"
	"unsafe"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
)

type parsedPlusDirEntry struct {
	name      string
	direntIno uint64
	nodeID    uint64
	entryOut  gofuse.EntryOut
	off       uint64
}

func createTestFile(t *testing.T, mem *inofs.MemFS, parent uint64, name, contents string) inofs.Attr {
	t.Helper()
	attr, fh, err := mem.Create(context.Background(), parent, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	if contents != "" {
		if _, err := fh.WriteAt(context.Background(), 0, []byte(contents)); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	_ = fh.Release(context.Background())
	return attr
}

func parseFuseDirPlusEntries(buf []byte) []parsedPlusDirEntry {
	const direntSize = 24
	entryOutSize := int(unsafe.Sizeof(gofuse.EntryOut{}))
	var out []parsedPlusDirEntry
	for pos := 0; pos+entryOutSize+direntSize <= len(buf); {
		var eo gofuse.EntryOut
		copy(unsafe.Slice((*byte)(unsafe.Pointer(&eo)), entryOutSize), buf[pos:pos+entryOutSize])
		dp := pos + entryOutSize
		ino := binary.LittleEndian.Uint64(buf[dp : dp+8])
		off := binary.LittleEndian.Uint64(buf[dp+8 : dp+16])
		nameLen := int(binary.LittleEndian.Uint32(buf[dp+16 : dp+20]))
		if off == 0 || nameLen == 0 || nameLen > inofs.MaxNameLen || dp+direntSize+nameLen > len(buf) {
			break
		}
		name := string(buf[dp+direntSize : dp+direntSize+nameLen])
		out = append(out, parsedPlusDirEntry{
			name:      name,
			direntIno: ino,
			nodeID:    eo.NodeId,
			entryOut:  eo,
			off:       off,
		})
		padding := (8 - (nameLen & 7)) & 7
		pos = dp + direntSize + nameLen + padding
	}
	return out
}

func TestAdapterOpenDirPinsIndependentFromLookupAndStop(t *testing.T) {
	ctx := context.Background()
	mem := inofs.NewMemFS()
	spy := &pinnerSpyFS{
		BaseFS: inofs.BaseFS{Inner: mem},
		pins:   make(map[uint64]int),
	}
	cfs := cache.New(spy, cache.Config{Exclusive: true})
	a := New(cfs, Config{FSName: "drive9-opendir-pin-test", Exclusive: true})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	var rootOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &rootOut); st != gofuse.OK {
		t.Fatalf("OpenDir root: %v", st)
	}
	if got := spy.pinCount(inofs.RootIno); got != 0 {
		t.Fatalf("root OpenDir pinned root: %d", got)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: rootOut.Fh})

	var mkdirOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "d", &mkdirOut); st != gofuse.OK {
		t.Fatalf("Mkdir: %v", st)
	}
	if got := spy.pinCount(mkdirOut.NodeId); got != 1 {
		t.Fatalf("lookup pin count = %d, want 1", got)
	}

	var dirOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId}}, &dirOut); st != gofuse.OK {
		t.Fatalf("OpenDir d: %v", st)
	}
	if got := spy.pinCount(mkdirOut.NodeId); got != 2 {
		t.Fatalf("open-dir pin count = %d, want 2", got)
	}
	a.Forget(mkdirOut.NodeId, 1)
	if got := spy.pinCount(mkdirOut.NodeId); got != 1 {
		t.Fatalf("pin count after Forget = %d, want open-dir pin 1", got)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})
	if got := spy.pinCount(mkdirOut.NodeId); got != 0 {
		t.Fatalf("pin count after ReleaseDir = %d, want 0", got)
	}

	var dirOut1, dirOut2 gofuse.OpenOut
	for _, out := range []*gofuse.OpenOut{&dirOut1, &dirOut2} {
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: mkdirOut.NodeId}}, out); st != gofuse.OK {
			t.Fatalf("OpenDir d again: %v", st)
		}
	}
	if got := spy.pinCount(mkdirOut.NodeId); got != 2 {
		t.Fatalf("two open-dir pins = %d, want 2", got)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := spy.pinCount(mkdirOut.NodeId); got != 0 {
		t.Fatalf("pin count after Stop = %d, want 0", got)
	}
	spy.mu.Lock()
	pinOps, unpinOps := spy.pinOps, spy.unpinOps
	spy.mu.Unlock()
	if pinOps != unpinOps {
		t.Fatalf("pin/unpin mismatch after Stop: pin=%d unpin=%d", pinOps, unpinOps)
	}
}

func TestAdapterMarkDirsStaleRewindsNonZeroOffsets(t *testing.T) {
	ctx := context.Background()
	spy := &spyPagedFS{MemFS: inofs.NewMemFS()}
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		_, f, err := spy.Create(ctx, inofs.RootIno, name, 0o644, uint32(os.O_RDWR|os.O_CREATE))
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		_ = f.Release(ctx)
	}
	a := New(spy, Config{DirPageSize: 100})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(context.Background()) })

	var openOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &openOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}
	_ = drainReadDir(t, a, inofs.RootIno, openOut.Fh, 4096)
	beforePages := spy.pageCalls.Load()
	if _, f, err := spy.Create(ctx, inofs.RootIno, "d.txt", 0o644, uint32(os.O_RDWR|os.O_CREATE)); err != nil {
		t.Fatalf("create d.txt: %v", err)
	} else {
		_ = f.Release(ctx)
	}
	a.MarkDirsStale([]uint64{inofs.RootIno})

	buf := make([]byte, 4096)
	dlist := gofuse.NewDirEntryList(buf, 2)
	if st := a.ReadDir(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Fh:       openOut.Fh,
		Offset:   2,
	}, dlist); st != gofuse.OK {
		t.Fatalf("ReadDir at non-zero offset after MarkDirsStale: %v", st)
	}
	names := parseFuseDirNames(buf, dlist.Offset)
	foundD := false
	for _, name := range names {
		if name == "d.txt" {
			foundD = true
		}
	}
	if !foundD {
		t.Fatalf("stale non-zero ReadDir did not reload d.txt: %v", names)
	}
	if spy.pageCalls.Load() <= beforePages {
		t.Fatalf("stale ReadDir did not re-read the directory page: before=%d after=%d", beforePages, spy.pageCalls.Load())
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: openOut.Fh})

	var plusOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &plusOut); st != gofuse.OK {
		t.Fatalf("OpenDir ReadDirPlus: %v", st)
	}
	firstBuf := make([]byte, 4096)
	firstList := gofuse.NewDirEntryList(firstBuf, 0)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Fh:       plusOut.Fh,
		Offset:   0,
	}, firstList); st != gofuse.OK {
		t.Fatalf("ReadDirPlus initial: %v", st)
	}
	oldB, err := spy.Lookup(ctx, inofs.RootIno, "b.txt")
	if err != nil {
		t.Fatalf("lookup old b.txt: %v", err)
	}
	if err := spy.Unlink(ctx, inofs.RootIno, "b.txt"); err != nil {
		t.Fatalf("unlink b.txt: %v", err)
	}
	newB := createTestFile(t, spy.MemFS, inofs.RootIno, "b.txt", "replacement")
	if newB.Ino == oldB.Ino {
		t.Fatal("replacement b.txt reused old inode")
	}
	beforePlusPages := spy.pageCalls.Load()
	a.MarkDirsStale([]uint64{inofs.RootIno})
	plusBuf := make([]byte, 4096)
	plusList := gofuse.NewDirEntryList(plusBuf, 2)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Fh:       plusOut.Fh,
		Offset:   2,
	}, plusList); st != gofuse.OK {
		t.Fatalf("ReadDirPlus at non-zero offset after MarkDirsStale: %v", st)
	}
	parsed := parseFuseDirPlusEntries(plusBuf)
	foundNewB := false
	for _, entry := range parsed {
		if entry.direntIno == oldB.Ino || (entry.nodeID != 0 && entry.nodeID == oldB.Ino) {
			t.Fatalf("stale ReadDirPlus published old inode %d: %+v", oldB.Ino, entry)
		}
		if entry.name == "b.txt" {
			foundNewB = true
			if entry.direntIno != newB.Ino || entry.nodeID != newB.Ino {
				t.Fatalf("reloaded b.txt = %+v, want inode %d", entry, newB.Ino)
			}
		}
	}
	if !foundNewB {
		t.Fatalf("stale ReadDirPlus did not reload b.txt: %+v", parsed)
	}
	if spy.pageCalls.Load() <= beforePlusPages {
		t.Fatalf("stale ReadDirPlus did not re-read the directory: before=%d after=%d", beforePlusPages, spy.pageCalls.Load())
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: plusOut.Fh})
}
