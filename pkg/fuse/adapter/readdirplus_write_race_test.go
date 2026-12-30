package adapter

import (
	"context"
	"encoding/binary"
	"os"
	"sync"
	"testing"
	"time"
	"unsafe"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

type parsedPlusEntryWithAttr struct {
	name      string
	direntIno uint64
	entryOut  gofuse.EntryOut
	off       uint64
}

func parseFuseDirPlusEntriesWithAttr(buf []byte) []parsedPlusEntryWithAttr {
	const direntSize = 24
	entryOutSize := int(unsafe.Sizeof(gofuse.EntryOut{}))
	var out []parsedPlusEntryWithAttr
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
		out = append(out, parsedPlusEntryWithAttr{
			name:      name,
			direntIno: ino,
			entryOut:  eo,
			off:       off,
		})
		padding := (8 - (nameLen & 7)) & 7
		pos = dp + direntSize + nameLen + padding
	}
	return out
}

func findParsedPlusEntry(t *testing.T, entries []parsedPlusEntryWithAttr, name string) parsedPlusEntryWithAttr {
	t.Helper()
	for _, e := range entries {
		if e.name == name {
			return e
		}
	}
	t.Fatalf("entry %q not found in ReadDirPlus output: %+v", name, entries)
	return parsedPlusEntryWithAttr{}
}

// gatedTryPinnerFS wraps a MemFS with TryInodePinner accounting and optional
// deterministic synchronization hooks on WriteAt, GetAttr, Lookup, and ReadDir.
type gatedTryPinnerFS struct {
	*inofs.MemFS

	mu            sync.Mutex
	pins          map[uint64]int
	pinOps        int
	unpinOps      int
	stripDirAttrs bool
	zeroDirInoFor map[string]bool

	onWriteAt func(ino uint64)
	onGetAttr func(ino uint64)
	onLookup  func(name string)
}

var _ inofs.TryInodePinner = (*gatedTryPinnerFS)(nil)

func newGatedTryPinnerFS() *gatedTryPinnerFS {
	return &gatedTryPinnerFS{
		MemFS: inofs.NewMemFS(),
		pins:  make(map[uint64]int),
	}
}

func (g *gatedTryPinnerFS) PinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	g.mu.Lock()
	g.pins[ino]++
	g.pinOps++
	g.mu.Unlock()
}

func (g *gatedTryPinnerFS) TryPinIno(ino uint64) bool {
	if ino == 0 {
		return false
	}
	if ino == inofs.RootIno {
		return true
	}
	g.mu.Lock()
	g.pins[ino]++
	g.pinOps++
	g.mu.Unlock()
	return true
}

func (g *gatedTryPinnerFS) UnpinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	g.mu.Lock()
	g.pins[ino]--
	g.unpinOps++
	g.mu.Unlock()
}

func (g *gatedTryPinnerFS) pinCount(ino uint64) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pins[ino]
}

func (g *gatedTryPinnerFS) pinTotals() (pinOps, unpinOps int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pinOps, g.unpinOps
}

type gatedFile struct {
	inofs.File
	fs  *gatedTryPinnerFS
	ino uint64
}

func (f *gatedFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	f.fs.mu.Lock()
	hook := f.fs.onWriteAt
	f.fs.mu.Unlock()
	if hook != nil {
		hook(f.ino)
	}
	return f.File.WriteAt(ctx, off, data)
}

func (g *gatedTryPinnerFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	attr, f, err := g.MemFS.Create(ctx, parent, name, mode, flags)
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	if receipt := inofs.LookupPinFrom(ctx); receipt != nil && attr.Ino > inofs.RootIno {
		g.PinIno(attr.Ino)
		receipt.RecordPinned(attr.Ino)
	}
	return attr, &gatedFile{File: f, fs: g, ino: attr.Ino}, nil
}

func (g *gatedTryPinnerFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	f, err := g.MemFS.Open(ctx, ino, flags)
	if err != nil {
		return nil, err
	}
	return &gatedFile{File: f, fs: g, ino: ino}, nil
}

func (g *gatedTryPinnerFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	g.mu.Lock()
	hook := g.onWriteAt
	g.mu.Unlock()
	if hook != nil {
		hook(ino)
	}
	return g.MemFS.WriteAt(ctx, ino, off, data)
}

func (g *gatedTryPinnerFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	g.mu.Lock()
	hook := g.onGetAttr
	g.mu.Unlock()
	if hook != nil {
		hook(ino)
	}
	return g.MemFS.GetAttr(ctx, ino)
}

func (g *gatedTryPinnerFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	g.mu.Lock()
	hook := g.onLookup
	g.mu.Unlock()
	if hook != nil {
		hook(name)
	}
	attr, err := g.MemFS.Lookup(ctx, parent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	if receipt := inofs.LookupPinFrom(ctx); receipt != nil && attr.Ino > inofs.RootIno {
		g.PinIno(attr.Ino)
		receipt.RecordPinned(attr.Ino)
	}
	return attr, nil
}

func (g *gatedTryPinnerFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	entries, err := g.MemFS.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	strip := g.stripDirAttrs
	zeroFor := g.zeroDirInoFor
	g.mu.Unlock()
	if !strip && len(zeroFor) == 0 {
		return entries, nil
	}
	out := make([]inofs.DirEntry, len(entries))
	for i, e := range entries {
		if strip {
			e.Attr = nil
		}
		if zeroFor[e.Name] {
			e.Ino = 0
			e.Attr = nil
		}
		out[i] = e
	}
	return out, nil
}

func (g *gatedTryPinnerFS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	entries, err := g.ReadDir(ctx, ino)
	if err != nil {
		return inofs.DirPage{}, err
	}
	return inofs.PaginateDirEntries(entries, cursor, limit)
}

func TestReadDirPlusSkipsStaleEntryOutAfterConcurrentWrite(t *testing.T) {
	ctx := context.Background()
	fs := newGatedTryPinnerFS()

	var (
		lookupsMu sync.Mutex
		lookups   []string
	)
	a := New(fs, Config{
		FSName:    "drive9-rdp-write-race",
		Exclusive: true,
		AttrTTL:   time.Hour,
		EntryTTL:  time.Hour,
		OnEntryLookup: func(_, _ uint64, name string) {
			lookupsMu.Lock()
			lookups = append(lookups, name)
			lookupsMu.Unlock()
		},
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	// Create w1.log (27 bytes) and unmodified sibling.log (15 bytes).
	var w1Out, sibOut gofuse.CreateOut
	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
		Mode:     0o644,
	}, "w1.log", &w1Out); st != gofuse.OK {
		t.Fatalf("Create w1.log: %v", st)
	}
	chunk1 := []byte("0123456789abcdef0123456789\n")
	if len(chunk1) != 27 {
		t.Fatalf("test fixture chunk1 len = %d, want 27", len(chunk1))
	}
	if n, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: w1Out.NodeId},
		Fh:       w1Out.Fh,
		Offset:   0,
	}, chunk1); st != gofuse.OK || n != 27 {
		t.Fatalf("initial Write w1.log = (%d, %v), want (27, OK)", n, st)
	}
	if st := a.Fsync(nil, &gofuse.FsyncIn{
		InHeader: gofuse.InHeader{NodeId: w1Out.NodeId},
		Fh:       w1Out.Fh,
	}); st != gofuse.OK {
		t.Fatalf("initial Fsync w1.log: %v", st)
	}

	if st := a.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
		Mode:     0o644,
	}, "sibling.log", &sibOut); st != gofuse.OK {
		t.Fatalf("Create sibling.log: %v", st)
	}
	sibPayload := []byte("sibling-static\n")
	if n, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: sibOut.NodeId},
		Fh:       sibOut.Fh,
		Offset:   0,
	}, sibPayload); st != gofuse.OK || n != uint32(len(sibPayload)) {
		t.Fatalf("initial Write sibling.log = (%d, %v)", n, st)
	}
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: sibOut.NodeId}, Fh: sibOut.Fh})

	// Drop Create lookup pins so we can assert exact ReadDirPlus pin deltas.
	a.Forget(w1Out.NodeId, 1)
	a.Forget(sibOut.NodeId, 1)
	lookupsMu.Lock()
	lookups = nil
	lookupsMu.Unlock()

	// 1. OpenDir snapshots w1.log with Size=27 and sibling.log with Size=15.
	var dirOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}

	// 2. Another writer appends 27 more bytes to w1.log (Size 27 -> 54) + Fsync.
	//    Parent directory is NOT mutated.
	chunk2 := []byte("ABCDEFGHIJKLMNOPQRSTUVWXYZ\n")
	if n, st := a.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: w1Out.NodeId},
		Fh:       w1Out.Fh,
		Offset:   27,
	}, chunk2); st != gofuse.OK || n != 27 {
		t.Fatalf("append Write w1.log = (%d, %v), want (27, OK)", n, st)
	}
	if st := a.Fsync(nil, &gofuse.FsyncIn{
		InHeader: gofuse.InHeader{NodeId: w1Out.NodeId},
		Fh:       w1Out.Fh,
	}); st != gofuse.OK {
		t.Fatalf("append Fsync w1.log: %v", st)
	}

	// 3. ReadDirPlus on the pre-write stream must emit w1.log with EntryOut.NodeId == 0
	//    so Linux fuse_direntplus_link never rolls i_size back from 54 to 27, while
	//    unmodified sibling.log still gets full EntryOut with NodeId != 0.
	buf := make([]byte, 4096)
	dlist := gofuse.NewDirEntryList(buf, 0)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Fh:       dirOut.Fh,
		Offset:   0,
	}, dlist); st != gofuse.OK {
		t.Fatalf("ReadDirPlus: %v", st)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})

	entries := parseFuseDirPlusEntriesWithAttr(buf)
	w1Entry := findParsedPlusEntry(t, entries, "w1.log")
	if w1Entry.direntIno != w1Out.NodeId {
		t.Fatalf("w1.log direntIno = %d, want %d", w1Entry.direntIno, w1Out.NodeId)
	}
	if w1Entry.entryOut.NodeId != 0 {
		t.Fatalf("w1.log EntryOut.NodeId = %d (Size=%d), want 0 to prevent i_size rollback",
			w1Entry.entryOut.NodeId, w1Entry.entryOut.Size)
	}
	if got := fs.pinCount(w1Out.NodeId); got != 0 {
		t.Fatalf("w1.log leaked lookup pin: pinCount=%d, want 0", got)
	}

	sibEntry := findParsedPlusEntry(t, entries, "sibling.log")
	if sibEntry.entryOut.NodeId != sibOut.NodeId {
		t.Fatalf("sibling.log EntryOut.NodeId = %d, want %d", sibEntry.entryOut.NodeId, sibOut.NodeId)
	}
	if sibEntry.entryOut.Size != uint64(len(sibPayload)) {
		t.Fatalf("sibling.log EntryOut.Attr.Size = %d, want %d", sibEntry.entryOut.Size, len(sibPayload))
	}
	if sibEntry.entryOut.AttrTimeout() != time.Hour {
		t.Fatalf("sibling.log AttrTimeout = %v, want 1h", sibEntry.entryOut.AttrTimeout())
	}
	if got := fs.pinCount(sibOut.NodeId); got != 1 {
		t.Fatalf("sibling.log pinCount = %d, want 1", got)
	}

	lookupsMu.Lock()
	gotLookups := append([]string(nil), lookups...)
	lookupsMu.Unlock()
	if len(gotLookups) != 1 || gotLookups[0] != "sibling.log" {
		t.Fatalf("OnEntryLookup = %v, want [sibling.log]", gotLookups)
	}
	a.Forget(sibOut.NodeId, 1)

	// 4. A fresh OpenDir after the write completes emits full EntryOut with Size=54.
	var dirOut2 gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut2); st != gofuse.OK {
		t.Fatalf("second OpenDir: %v", st)
	}
	buf2 := make([]byte, 4096)
	dlist2 := gofuse.NewDirEntryList(buf2, 0)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Fh:       dirOut2.Fh,
		Offset:   0,
	}, dlist2); st != gofuse.OK {
		t.Fatalf("second ReadDirPlus: %v", st)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut2.Fh})

	entries2 := parseFuseDirPlusEntriesWithAttr(buf2)
	w1Fresh := findParsedPlusEntry(t, entries2, "w1.log")
	if w1Fresh.entryOut.NodeId != w1Out.NodeId || w1Fresh.entryOut.Size != 54 {
		t.Fatalf("post-write ReadDirPlus w1.log = (NodeId=%d, Size=%d), want (%d, 54)",
			w1Fresh.entryOut.NodeId, w1Fresh.entryOut.Size, w1Out.NodeId)
	}
	a.Forget(w1Out.NodeId, 1)
	a.Forget(sibOut.NodeId, 1)
	a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: w1Out.NodeId}, Fh: w1Out.Fh})

	if pinOps, unpinOps := fs.pinTotals(); pinOps != unpinOps {
		t.Fatalf("pin/unpin mismatch: pinOps=%d unpinOps=%d", pinOps, unpinOps)
	}
}

func TestReadDirPlusSkipsEntryOutWhileWriteInFlight(t *testing.T) {
	ctx := context.Background()

	t.Run("EmbeddedAttr", func(t *testing.T) {
		fs := newGatedTryPinnerFS()
		a := New(fs, Config{
			FSName:    "drive9-rdp-inflight-embedded",
			Exclusive: true,
			AttrTTL:   time.Hour,
			EntryTTL:  time.Hour,
		})
		if err := a.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })

		var activeOut, idleOut gofuse.CreateOut
		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "active.log", &activeOut); st != gofuse.OK {
			t.Fatalf("Create active.log: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: activeOut.NodeId},
			Fh:       activeOut.Fh,
		}, []byte("initial-27-byte-contents!!\n")); st != gofuse.OK {
			t.Fatalf("initial Write active.log: %v", st)
		}

		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "idle.log", &idleOut); st != gofuse.OK {
			t.Fatalf("Create idle.log: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: idleOut.NodeId},
			Fh:       idleOut.Fh,
		}, []byte("idle-data\n")); st != gofuse.OK {
			t.Fatalf("initial Write idle.log: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: idleOut.NodeId}, Fh: idleOut.Fh})
		a.Forget(activeOut.NodeId, 1)
		a.Forget(idleOut.NodeId, 1)

		var dirOut gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
			t.Fatalf("OpenDir: %v", st)
		}

		writeEntered := make(chan struct{})
		releaseWrite := make(chan struct{})
		var enterOnce sync.Once
		fs.mu.Lock()
		fs.onWriteAt = func(ino uint64) {
			if ino == activeOut.NodeId {
				enterOnce.Do(func() {
					close(writeEntered)
					<-releaseWrite
				})
			}
		}
		fs.mu.Unlock()

		writeDone := make(chan gofuse.Status, 1)
		go func() {
			_, st := a.Write(nil, &gofuse.WriteIn{
				InHeader: gofuse.InHeader{NodeId: activeOut.NodeId},
				Fh:       activeOut.Fh,
				Offset:   27,
			}, []byte("in-flight-append-27-bytes!\n"))
			writeDone <- st
		}()

		select {
		case <-writeEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Write to enter WriteAt")
		}

		// ReadDirPlus while Write is actively in flight must skip EntryOut for
		// active.log and leak 0 lookup pins, while still populating idle.log.
		buf := make([]byte, 4096)
		dlist := gofuse.NewDirEntryList(buf, 0)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       dirOut.Fh,
			Offset:   0,
		}, dlist); st != gofuse.OK {
			close(releaseWrite)
			t.Fatalf("ReadDirPlus: %v", st)
		}

		// Also open a second dir stream WHILE Write is in flight; even after
		// Write completes, ReadDirPlus on that stream must still skip EntryOut.
		var dirDuringOut gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirDuringOut); st != gofuse.OK {
			close(releaseWrite)
			t.Fatalf("OpenDir during write: %v", st)
		}

		entries := parseFuseDirPlusEntriesWithAttr(buf)
		activeEntry := findParsedPlusEntry(t, entries, "active.log")
		if activeEntry.entryOut.NodeId != 0 {
			close(releaseWrite)
			t.Fatalf("active.log during in-flight Write had EntryOut.NodeId=%d, want 0", activeEntry.entryOut.NodeId)
		}
		if got := fs.pinCount(activeOut.NodeId); got != 0 {
			close(releaseWrite)
			t.Fatalf("active.log leaked lookup pin during in-flight Write: pinCount=%d, want 0", got)
		}
		idleEntry := findParsedPlusEntry(t, entries, "idle.log")
		if idleEntry.entryOut.NodeId != idleOut.NodeId || idleEntry.entryOut.Size != 10 {
			close(releaseWrite)
			t.Fatalf("idle.log = (NodeId=%d, Size=%d), want (%d, 10)", idleEntry.entryOut.NodeId, idleEntry.entryOut.Size, idleOut.NodeId)
		}

		close(releaseWrite)
		if st := <-writeDone; st != gofuse.OK {
			t.Fatalf("in-flight Write status = %v, want OK", st)
		}

		// Now run ReadDirPlus on dirDuringOut (opened while Write was in flight).
		bufDuring := make([]byte, 4096)
		dlistDuring := gofuse.NewDirEntryList(bufDuring, 0)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       dirDuringOut.Fh,
			Offset:   0,
		}, dlistDuring); st != gofuse.OK {
			t.Fatalf("ReadDirPlus(dirDuringOut): %v", st)
		}
		entriesDuring := parseFuseDirPlusEntriesWithAttr(bufDuring)
		activeDuring := findParsedPlusEntry(t, entriesDuring, "active.log")
		if activeDuring.entryOut.NodeId != 0 {
			t.Fatalf("dir opened mid-Write emitted active.log EntryOut.NodeId=%d (Size=%d), want 0",
				activeDuring.entryOut.NodeId, activeDuring.entryOut.Size)
		}
		if got := fs.pinCount(activeOut.NodeId); got != 0 {
			t.Fatalf("active.log leaked pin after mid-Write ReadDirPlus: pinCount=%d, want 0", got)
		}

		a.Forget(idleOut.NodeId, 2)
		a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})
		a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirDuringOut.Fh})
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: activeOut.NodeId}, Fh: activeOut.Fh})

		if pinOps, unpinOps := fs.pinTotals(); pinOps != unpinOps {
			t.Fatalf("pin/unpin mismatch: pinOps=%d unpinOps=%d", pinOps, unpinOps)
		}
	})

	t.Run("FallbackGetAttrAndLookupRaceReleasesPins", func(t *testing.T) {
		fs := newGatedTryPinnerFS()
		fs.stripDirAttrs = true
		fs.zeroDirInoFor = map[string]bool{"by-lookup.log": true}

		a := New(fs, Config{
			FSName:    "drive9-rdp-fallback-race",
			Exclusive: true,
			AttrTTL:   time.Hour,
			EntryTTL:  time.Hour,
		})
		if err := a.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })

		var getAttrOut, lookupOut, stableOut gofuse.CreateOut
		for _, spec := range []struct {
			name string
			out  *gofuse.CreateOut
		}{
			{"by-getattr.log", &getAttrOut},
			{"by-lookup.log", &lookupOut},
			{"stable.log", &stableOut},
		} {
			if st := a.Create(nil, &gofuse.CreateIn{
				InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
				Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
				Mode:     0o644,
			}, spec.name, spec.out); st != gofuse.OK {
				t.Fatalf("Create %s: %v", spec.name, st)
			}
			if _, st := a.Write(nil, &gofuse.WriteIn{
				InHeader: gofuse.InHeader{NodeId: spec.out.NodeId},
				Fh:       spec.out.Fh,
			}, []byte("seed")); st != gofuse.OK {
				t.Fatalf("Write %s: %v", spec.name, st)
			}
			a.Forget(spec.out.NodeId, 1)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: stableOut.NodeId}, Fh: stableOut.Fh})

		var dirOut gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
			t.Fatalf("OpenDir: %v", st)
		}

		// Trigger a concurrent Write right while ReadDirPlus's fallback GetAttr
		// (for by-getattr.log) and fallback Lookup (for by-lookup.log) are executing.
		var getAttrOnce, lookupOnce sync.Once
		fs.mu.Lock()
		fs.onGetAttr = func(ino uint64) {
			if ino == getAttrOut.NodeId {
				getAttrOnce.Do(func() {
					if _, st := a.Write(nil, &gofuse.WriteIn{
						InHeader: gofuse.InHeader{NodeId: getAttrOut.NodeId},
						Fh:       getAttrOut.Fh,
						Offset:   4,
					}, []byte("-raced")); st != gofuse.OK {
						t.Errorf("concurrent Write during GetAttr: %v", st)
					}
				})
			}
		}
		fs.onLookup = func(name string) {
			if name == "by-lookup.log" {
				lookupOnce.Do(func() {
					if _, st := a.Write(nil, &gofuse.WriteIn{
						InHeader: gofuse.InHeader{NodeId: lookupOut.NodeId},
						Fh:       lookupOut.Fh,
						Offset:   4,
					}, []byte("-raced")); st != gofuse.OK {
						t.Errorf("concurrent Write during Lookup: %v", st)
					}
				})
			}
		}
		fs.mu.Unlock()

		buf := make([]byte, 4096)
		dlist := gofuse.NewDirEntryList(buf, 0)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       dirOut.Fh,
			Offset:   0,
		}, dlist); st != gofuse.OK {
			t.Fatalf("ReadDirPlus: %v", st)
		}
		a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})

		entries := parseFuseDirPlusEntriesWithAttr(buf)
		gaEntry := findParsedPlusEntry(t, entries, "by-getattr.log")
		if gaEntry.entryOut.NodeId != 0 {
			t.Fatalf("by-getattr.log racing Write emitted EntryOut.NodeId=%d, want 0", gaEntry.entryOut.NodeId)
		}
		if got := fs.pinCount(getAttrOut.NodeId); got != 0 {
			t.Fatalf("by-getattr.log leaked TryPinIno pin: pinCount=%d, want 0", got)
		}

		luEntry := findParsedPlusEntry(t, entries, "by-lookup.log")
		if luEntry.entryOut.NodeId != 0 {
			t.Fatalf("by-lookup.log racing Write emitted EntryOut.NodeId=%d, want 0", luEntry.entryOut.NodeId)
		}
		if got := fs.pinCount(lookupOut.NodeId); got != 0 {
			t.Fatalf("by-lookup.log leaked LookupPinReceipt pin: pinCount=%d, want 0", got)
		}

		stEntry := findParsedPlusEntry(t, entries, "stable.log")
		if stEntry.entryOut.NodeId != stableOut.NodeId || stEntry.entryOut.Size != 4 {
			t.Fatalf("stable.log = (NodeId=%d, Size=%d), want (%d, 4)", stEntry.entryOut.NodeId, stEntry.entryOut.Size, stableOut.NodeId)
		}
		a.Forget(stableOut.NodeId, 1)
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: getAttrOut.NodeId}, Fh: getAttrOut.Fh})
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: lookupOut.NodeId}, Fh: lookupOut.Fh})

		if pinOps, unpinOps := fs.pinTotals(); pinOps != unpinOps {
			t.Fatalf("pin/unpin mismatch: pinOps=%d unpinOps=%d", pinOps, unpinOps)
		}
	})
}

func TestReadDirPlusSkipsEntryOutAfterConcurrentTruncate(t *testing.T) {
	ctx := context.Background()

	t.Run("SetAttrSizeZero", func(t *testing.T) {
		fs := newGatedTryPinnerFS()
		a := New(fs, Config{
			FSName:    "drive9-rdp-setattr-trunc",
			Exclusive: true,
			AttrTTL:   time.Hour,
			EntryTTL:  time.Hour,
		})
		if err := a.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })

		var truncOut, keepOut gofuse.CreateOut
		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "trunc.log", &truncOut); st != gofuse.OK {
			t.Fatalf("Create trunc.log: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: truncOut.NodeId},
			Fh:       truncOut.Fh,
		}, []byte("0123456789abcdef0123456789\n")); st != gofuse.OK {
			t.Fatalf("Write trunc.log: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: truncOut.NodeId}, Fh: truncOut.Fh})

		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "keep.log", &keepOut); st != gofuse.OK {
			t.Fatalf("Create keep.log: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: keepOut.NodeId},
			Fh:       keepOut.Fh,
		}, []byte("keep-content")); st != gofuse.OK {
			t.Fatalf("Write keep.log: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: keepOut.NodeId}, Fh: keepOut.Fh})
		a.Forget(truncOut.NodeId, 1)
		a.Forget(keepOut.NodeId, 1)

		var dirOut gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
			t.Fatalf("OpenDir: %v", st)
		}

		// Concurrent SetAttr(Size=0) truncates trunc.log after OpenDir snapshotted Size=27.
		var attrOut gofuse.AttrOut
		if st := a.SetAttr(nil, &gofuse.SetAttrIn{
			SetAttrInCommon: gofuse.SetAttrInCommon{
				InHeader: gofuse.InHeader{NodeId: truncOut.NodeId},
				Valid:    gofuse.FATTR_SIZE,
				Size:     0,
			},
		}, &attrOut); st != gofuse.OK || attrOut.Size != 0 {
			t.Fatalf("SetAttr(Size=0) = (%v, size=%d), want (OK, 0)", st, attrOut.Size)
		}

		buf := make([]byte, 4096)
		dlist := gofuse.NewDirEntryList(buf, 0)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       dirOut.Fh,
			Offset:   0,
		}, dlist); st != gofuse.OK {
			t.Fatalf("ReadDirPlus: %v", st)
		}
		a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})

		entries := parseFuseDirPlusEntriesWithAttr(buf)
		truncEntry := findParsedPlusEntry(t, entries, "trunc.log")
		if truncEntry.entryOut.NodeId != 0 {
			t.Fatalf("trunc.log after SetAttr(Size=0) emitted EntryOut.NodeId=%d (Size=%d), want 0",
				truncEntry.entryOut.NodeId, truncEntry.entryOut.Size)
		}
		if got := fs.pinCount(truncOut.NodeId); got != 0 {
			t.Fatalf("trunc.log leaked pin: %d", got)
		}

		keepEntry := findParsedPlusEntry(t, entries, "keep.log")
		if keepEntry.entryOut.NodeId != keepOut.NodeId || keepEntry.entryOut.Size != 12 {
			t.Fatalf("keep.log = (NodeId=%d, Size=%d), want (%d, 12)", keepEntry.entryOut.NodeId, keepEntry.entryOut.Size, keepOut.NodeId)
		}
		a.Forget(keepOut.NodeId, 1)

		if pinOps, unpinOps := fs.pinTotals(); pinOps != unpinOps {
			t.Fatalf("pin/unpin mismatch: pinOps=%d unpinOps=%d", pinOps, unpinOps)
		}
	})

	t.Run("OpenOTrunc", func(t *testing.T) {
		fs := newGatedTryPinnerFS()
		a := New(fs, Config{
			FSName:    "drive9-rdp-open-trunc",
			Exclusive: true,
			AttrTTL:   time.Hour,
			EntryTTL:  time.Hour,
		})
		if err := a.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })

		var truncOut, rdOnlyOut gofuse.CreateOut
		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "otrunc.log", &truncOut); st != gofuse.OK {
			t.Fatalf("Create otrunc.log: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: truncOut.NodeId},
			Fh:       truncOut.Fh,
		}, []byte("0123456789abcdef0123456789\n")); st != gofuse.OK {
			t.Fatalf("Write otrunc.log: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: truncOut.NodeId}, Fh: truncOut.Fh})

		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "readonly-opened.log", &rdOnlyOut); st != gofuse.OK {
			t.Fatalf("Create readonly-opened.log: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: rdOnlyOut.NodeId},
			Fh:       rdOnlyOut.Fh,
		}, []byte("unchanged")); st != gofuse.OK {
			t.Fatalf("Write readonly-opened.log: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: rdOnlyOut.NodeId}, Fh: rdOnlyOut.Fh})
		a.Forget(truncOut.NodeId, 1)
		a.Forget(rdOnlyOut.NodeId, 1)

		var dirOut gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
			t.Fatalf("OpenDir: %v", st)
		}

		// Open otrunc.log with O_WRONLY|O_TRUNC, and open readonly-opened.log with O_RDONLY.
		var openTruncOut, openROOut gofuse.OpenOut
		if st := a.Open(nil, &gofuse.OpenIn{
			InHeader: gofuse.InHeader{NodeId: truncOut.NodeId},
			Flags:    uint32(os.O_WRONLY | os.O_TRUNC),
		}, &openTruncOut); st != gofuse.OK {
			t.Fatalf("Open(O_WRONLY|O_TRUNC): %v", st)
		}
		if st := a.Open(nil, &gofuse.OpenIn{
			InHeader: gofuse.InHeader{NodeId: rdOnlyOut.NodeId},
			Flags:    uint32(os.O_RDONLY),
		}, &openROOut); st != gofuse.OK {
			t.Fatalf("Open(O_RDONLY): %v", st)
		}

		buf := make([]byte, 4096)
		dlist := gofuse.NewDirEntryList(buf, 0)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       dirOut.Fh,
			Offset:   0,
		}, dlist); st != gofuse.OK {
			t.Fatalf("ReadDirPlus: %v", st)
		}
		a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: truncOut.NodeId}, Fh: openTruncOut.Fh})
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: rdOnlyOut.NodeId}, Fh: openROOut.Fh})

		entries := parseFuseDirPlusEntriesWithAttr(buf)
		truncEntry := findParsedPlusEntry(t, entries, "otrunc.log")
		if truncEntry.entryOut.NodeId != 0 {
			t.Fatalf("otrunc.log after Open(O_TRUNC) emitted EntryOut.NodeId=%d (Size=%d), want 0",
				truncEntry.entryOut.NodeId, truncEntry.entryOut.Size)
		}
		if got := fs.pinCount(truncOut.NodeId); got != 0 {
			t.Fatalf("otrunc.log leaked pin: %d", got)
		}

		roEntry := findParsedPlusEntry(t, entries, "readonly-opened.log")
		if roEntry.entryOut.NodeId != rdOnlyOut.NodeId || roEntry.entryOut.Size != 9 {
			t.Fatalf("readonly-opened.log = (NodeId=%d, Size=%d), want (%d, 9)",
				roEntry.entryOut.NodeId, roEntry.entryOut.Size, rdOnlyOut.NodeId)
		}
		a.Forget(rdOnlyOut.NodeId, 1)

		if pinOps, unpinOps := fs.pinTotals(); pinOps != unpinOps {
			t.Fatalf("pin/unpin mismatch: pinOps=%d unpinOps=%d", pinOps, unpinOps)
		}
	})
}

func TestReadDirPlusSkipsEntryOutOnCacheEventsAndBoundedTrackerReset(t *testing.T) {
	ctx := context.Background()
	fs := newGatedTryPinnerFS()
	a := New(fs, Config{
		FSName:    "drive9-rdp-events-bound",
		Exclusive: true,
		AttrTTL:   time.Hour,
		EntryTTL:  time.Hour,
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })

	var dataOut, attrOut, copyDstOut, untouchedOut gofuse.CreateOut
	for _, spec := range []struct {
		name string
		out  *gofuse.CreateOut
	}{
		{"data-ev.log", &dataOut},
		{"attr-ev.log", &attrOut},
		{"copy-dst.log", &copyDstOut},
		{"untouched.log", &untouchedOut},
	} {
		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, spec.name, spec.out); st != gofuse.OK {
			t.Fatalf("Create %s: %v", spec.name, st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: spec.out.NodeId},
			Fh:       spec.out.Fh,
		}, []byte("hello")); st != gofuse.OK {
			t.Fatalf("Write %s: %v", spec.name, st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: spec.out.NodeId}, Fh: spec.out.Fh})
		a.Forget(spec.out.NodeId, 1)
	}

	var dirOut gofuse.OpenOut
	if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
		t.Fatalf("OpenDir: %v", st)
	}

	// Deliver EventDataChanged, EventAttrChanged, and CopyFileRange after OpenDir.
	fs.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventDataChanged, Ino: dataOut.NodeId})
	fs.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventAttrChanged, Ino: attrOut.NodeId})
	if n, st := a.CopyFileRange(nil, &gofuse.CopyFileRangeIn{
		InHeader:  gofuse.InHeader{NodeId: untouchedOut.NodeId},
		OffIn:     0,
		NodeIdOut: copyDstOut.NodeId,
		OffOut:    5,
		Len:       5,
	}); st != gofuse.OK || n != 5 {
		t.Fatalf("CopyFileRange = (%d, %v), want (5, OK)", n, st)
	}

	buf := make([]byte, 4096)
	dlist := gofuse.NewDirEntryList(buf, 0)
	if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Fh:       dirOut.Fh,
		Offset:   0,
	}, dlist); st != gofuse.OK {
		t.Fatalf("ReadDirPlus: %v", st)
	}
	a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})

	entries := parseFuseDirPlusEntriesWithAttr(buf)
	for _, name := range []string{"data-ev.log", "attr-ev.log", "copy-dst.log"} {
		e := findParsedPlusEntry(t, entries, name)
		if e.entryOut.NodeId != 0 {
			t.Fatalf("%s emitted EntryOut.NodeId=%d, want 0", name, e.entryOut.NodeId)
		}
	}
	unEntry := findParsedPlusEntry(t, entries, "untouched.log")
	if unEntry.entryOut.NodeId != untouchedOut.NodeId || unEntry.entryOut.Size != 5 {
		t.Fatalf("untouched.log = (NodeId=%d, Size=%d), want (%d, 5)",
			unEntry.entryOut.NodeId, unEntry.entryOut.Size, untouchedOut.NodeId)
	}
	a.Forget(untouchedOut.NodeId, 1)

	// Verify EventResetAll invalidates all pre-reset snapshots.
	preSeq, preReset := a.snapshotInoWrite()
	if !a.inoWriteUnchanged(untouchedOut.NodeId, preSeq, preReset) {
		t.Fatal("expected untouched inode unchanged before EventResetAll")
	}
	fs.EventHub().Publish(inofs.CacheEvent{Kind: inofs.EventResetAll})
	if a.inoWriteUnchanged(untouchedOut.NodeId, preSeq, preReset) {
		t.Fatal("expected EventResetAll to invalidate prior snapshot")
	}

	// Verify map bound reset at maxInoWriteEntries bumps inoWriteResetGen and clears map.
	snapSeq, snapReset := a.snapshotInoWrite()
	for i := uint64(1); i <= maxInoWriteEntries+1; i++ {
		a.bumpInoWrite(100_000 + i)
	}
	a.inoMutMu.Lock()
	mapLen := len(a.inoWriteGen)
	resetGen := a.inoWriteResetGen
	a.inoMutMu.Unlock()
	if mapLen > maxInoWriteEntries {
		t.Fatalf("inoWriteGen grew past bound: len=%d max=%d", mapLen, maxInoWriteEntries)
	}
	if resetGen == snapReset {
		t.Fatalf("expected inoWriteResetGen to advance past %d after exceeding bound", snapReset)
	}
	if a.inoWriteUnchanged(untouchedOut.NodeId, snapSeq, snapReset) {
		t.Fatal("expected bounded map reset to invalidate earlier snapshot")
	}
}

func TestInoWriteTrackerBoundedWhileWriteActive(t *testing.T) {
	a := New(inofs.NewMemFS(), Config{FSName: "drive9-tracker-bound-active"})

	const (
		activeIno uint64 = 42
		idleIno   uint64 = 99
	)
	// Hold an active in-flight write on activeIno across more than maxInoWriteEntries
	// distinct inode writes.
	endActive := a.beginInoWrite(activeIno)
	snapBeforeSeq, snapBeforeReset := a.snapshotInoWrite()

	for i := uint64(1); i <= maxInoWriteEntries+5; i++ {
		ino := 200_000 + i
		if i%2 == 0 {
			a.beginInoWrite(ino)()
		} else {
			a.bumpInoWrite(ino)
		}
	}

	a.inoMutMu.Lock()
	mapLen := len(a.inoWriteGen)
	activeCount := a.inoActiveWrites[activeIno]
	resetGen := a.inoWriteResetGen
	a.inoMutMu.Unlock()

	if mapLen > maxInoWriteEntries {
		t.Fatalf("inoWriteGen exceeded bound while another write was active: len=%d max=%d", mapLen, maxInoWriteEntries)
	}
	if mapLen > 16 {
		t.Fatalf("inoWriteGen did not reset after passing bound: len=%d, want small post-reset count", mapLen)
	}
	if activeCount != 1 {
		t.Fatalf("inoActiveWrites[activeIno] = %d, want 1", activeCount)
	}
	if resetGen == snapBeforeReset {
		t.Fatalf("expected inoWriteResetGen to advance past %d", snapBeforeReset)
	}

	// Pre-reset snapshots fail conservatively for every inode.
	if a.inoWriteUnchanged(activeIno, snapBeforeSeq, snapBeforeReset) {
		t.Fatal("expected activeIno unchanged==false against pre-reset snapshot")
	}
	if a.inoWriteUnchanged(idleIno, snapBeforeSeq, snapBeforeReset) {
		t.Fatal("expected idleIno unchanged==false against pre-reset snapshot")
	}

	// Even against a post-reset snapshot, activeIno must STILL report unchanged==false
	// because inoActiveWrites[activeIno] > 0 remained intact across the reset.
	snapDuringSeq, snapDuringReset := a.snapshotInoWrite()
	if a.inoWriteUnchanged(activeIno, snapDuringSeq, snapDuringReset) {
		t.Fatal("expected activeIno unchanged==false while still in-flight after map reset")
	}
	if !a.inoWriteUnchanged(idleIno, snapDuringSeq, snapDuringReset) {
		t.Fatal("expected unrelated idleIno unchanged==true against post-reset snapshot")
	}

	// Completing the active write advances inoWriteGen[activeIno], so the
	// mid-flight snapshot stays invalidated while a fresh post-write snapshot succeeds.
	endActive()
	if a.inoWriteUnchanged(activeIno, snapDuringSeq, snapDuringReset) {
		t.Fatal("expected activeIno unchanged==false for mid-flight snapshot after write completed")
	}
	snapAfterSeq, snapAfterReset := a.snapshotInoWrite()
	if !a.inoWriteUnchanged(activeIno, snapAfterSeq, snapAfterReset) {
		t.Fatal("expected activeIno unchanged==true for fresh snapshot after write completed")
	}
}

func TestReadDirPlusRevalidatesEarlierEntryOutMutatedWhileResolvingLaterEntry(t *testing.T) {
	ctx := context.Background()

	t.Run("MutateEarlierEntryDuringLaterGetAttr", func(t *testing.T) {
		fs := newGatedTryPinnerFS()
		fs.stripDirAttrs = true

		var (
			lookupsMu sync.Mutex
			lookups   []string
		)
		a := New(fs, Config{
			FSName:    "drive9-rdp-revalidate-getattr",
			Exclusive: true,
			AttrTTL:   time.Hour,
			EntryTTL:  time.Hour,
			OnEntryLookup: func(_, _ uint64, name string) {
				lookupsMu.Lock()
				lookups = append(lookups, name)
				lookupsMu.Unlock()
			},
		})
		if err := a.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })

		var aOut, bOut gofuse.CreateOut
		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "a", &aOut); st != gofuse.OK {
			t.Fatalf("Create a: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: aOut.NodeId},
			Fh:       aOut.Fh,
		}, []byte("abc")); st != gofuse.OK {
			t.Fatalf("Write a: %v", st)
		}

		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "b", &bOut); st != gofuse.OK {
			t.Fatalf("Create b: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: bOut.NodeId},
			Fh:       bOut.Fh,
		}, []byte("bbbb")); st != gofuse.OK {
			t.Fatalf("Write b: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: bOut.NodeId}, Fh: bOut.Fh})
		a.Forget(aOut.NodeId, 1)
		a.Forget(bOut.NodeId, 1)
		lookupsMu.Lock()
		lookups = nil
		lookupsMu.Unlock()

		var dirOut gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
			t.Fatalf("OpenDir: %v", st)
		}

		// Entry "a" is serialized first with Size=3. While resolving later entry "b",
		// mutate "a" from size 3 to 6 and fire EventDataChanged for "a".
		var once sync.Once
		fs.mu.Lock()
		fs.onGetAttr = func(ino uint64) {
			if ino == bOut.NodeId {
				once.Do(func() {
					if _, st := a.Write(nil, &gofuse.WriteIn{
						InHeader: gofuse.InHeader{NodeId: aOut.NodeId},
						Fh:       aOut.Fh,
						Offset:   3,
					}, []byte("def")); st != gofuse.OK {
						t.Errorf("concurrent Write a during b GetAttr: %v", st)
					}
					fs.EventHub().Publish(inofs.CacheEvent{
						Kind: inofs.EventDataChanged,
						Ino:  aOut.NodeId,
					})
				})
			}
		}
		fs.mu.Unlock()

		buf := make([]byte, 4096)
		dlist := gofuse.NewDirEntryList(buf, 0)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       dirOut.Fh,
			Offset:   0,
		}, dlist); st != gofuse.OK {
			t.Fatalf("ReadDirPlus: %v", st)
		}
		a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: aOut.NodeId}, Fh: aOut.Fh})

		entries := parseFuseDirPlusEntriesWithAttr(buf)
		entryA := findParsedPlusEntry(t, entries, "a")
		if entryA.direntIno != aOut.NodeId {
			t.Fatalf("a direntIno = %d, want %d", entryA.direntIno, aOut.NodeId)
		}
		if entryA.entryOut.NodeId != 0 || entryA.entryOut.Size != 0 {
			t.Fatalf("a mutated during b resolution must have zeroed EntryOut, got NodeId=%d Size=%d",
				entryA.entryOut.NodeId, entryA.entryOut.Size)
		}
		if got := fs.pinCount(aOut.NodeId); got != 0 {
			t.Fatalf("a leaked lookup pin after post-loop invalidation: pinCount=%d, want 0", got)
		}

		entryB := findParsedPlusEntry(t, entries, "b")
		if entryB.entryOut.NodeId != bOut.NodeId || entryB.entryOut.Size != 4 {
			t.Fatalf("b = (NodeId=%d, Size=%d), want (%d, 4)",
				entryB.entryOut.NodeId, entryB.entryOut.Size, bOut.NodeId)
		}
		if got := fs.pinCount(bOut.NodeId); got != 1 {
			t.Fatalf("b pinCount = %d, want 1", got)
		}

		lookupsMu.Lock()
		gotLookups := append([]string(nil), lookups...)
		lookupsMu.Unlock()
		if len(gotLookups) != 1 || gotLookups[0] != "b" {
			t.Fatalf("OnEntryLookup = %v, want [b]", gotLookups)
		}

		a.Forget(bOut.NodeId, 1)
		if pinOps, unpinOps := fs.pinTotals(); pinOps != unpinOps {
			t.Fatalf("pin/unpin mismatch: pinOps=%d unpinOps=%d", pinOps, unpinOps)
		}
	})

	t.Run("EventDataChangedOnlyDuringLaterLookup", func(t *testing.T) {
		fs := newGatedTryPinnerFS()
		fs.zeroDirInoFor = map[string]bool{"b": true}

		a := New(fs, Config{
			FSName:    "drive9-rdp-revalidate-lookup-event",
			Exclusive: true,
			AttrTTL:   time.Hour,
			EntryTTL:  time.Hour,
		})
		if err := a.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })

		var aOut, bOut gofuse.CreateOut
		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "a", &aOut); st != gofuse.OK {
			t.Fatalf("Create a: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: aOut.NodeId},
			Fh:       aOut.Fh,
		}, []byte("abc")); st != gofuse.OK {
			t.Fatalf("Write a: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: aOut.NodeId}, Fh: aOut.Fh})

		if st := a.Create(nil, &gofuse.CreateIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Flags:    uint32(os.O_RDWR | os.O_CREATE | os.O_EXCL),
			Mode:     0o644,
		}, "b", &bOut); st != gofuse.OK {
			t.Fatalf("Create b: %v", st)
		}
		if _, st := a.Write(nil, &gofuse.WriteIn{
			InHeader: gofuse.InHeader{NodeId: bOut.NodeId},
			Fh:       bOut.Fh,
		}, []byte("bbbb")); st != gofuse.OK {
			t.Fatalf("Write b: %v", st)
		}
		a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: bOut.NodeId}, Fh: bOut.Fh})
		a.Forget(aOut.NodeId, 1)
		a.Forget(bOut.NodeId, 1)

		var dirOut gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}}, &dirOut); st != gofuse.OK {
			t.Fatalf("OpenDir: %v", st)
		}

		// "a" uses embedded e.Attr (Size=3). While resolving "b" via Lookup,
		// simulate a remote update to "a" (Size 3 -> 6) + EventDataChanged.
		var once sync.Once
		fs.mu.Lock()
		fs.onLookup = func(name string) {
			if name == "b" {
				once.Do(func() {
					if _, err := fs.MemFS.WriteAt(ctx, aOut.NodeId, 3, []byte("def")); err != nil {
						t.Errorf("backend WriteAt a: %v", err)
					}
					fs.EventHub().Publish(inofs.CacheEvent{
						Kind: inofs.EventDataChanged,
						Ino:  aOut.NodeId,
					})
				})
			}
		}
		fs.mu.Unlock()

		buf := make([]byte, 4096)
		dlist := gofuse.NewDirEntryList(buf, 0)
		if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
			InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
			Fh:       dirOut.Fh,
			Offset:   0,
		}, dlist); st != gofuse.OK {
			t.Fatalf("ReadDirPlus: %v", st)
		}
		a.ReleaseDir(&gofuse.ReleaseIn{Fh: dirOut.Fh})

		entries := parseFuseDirPlusEntriesWithAttr(buf)
		entryA := findParsedPlusEntry(t, entries, "a")
		if entryA.entryOut.NodeId != 0 || entryA.entryOut.Size != 0 {
			t.Fatalf("a invalidated by EventDataChanged during b Lookup had NodeId=%d Size=%d, want 0, 0",
				entryA.entryOut.NodeId, entryA.entryOut.Size)
		}
		if got := fs.pinCount(aOut.NodeId); got != 0 {
			t.Fatalf("a leaked lookup pin: pinCount=%d, want 0", got)
		}

		entryB := findParsedPlusEntry(t, entries, "b")
		if entryB.entryOut.NodeId != bOut.NodeId || entryB.entryOut.Size != 4 {
			t.Fatalf("b = (NodeId=%d, Size=%d), want (%d, 4)",
				entryB.entryOut.NodeId, entryB.entryOut.Size, bOut.NodeId)
		}
		a.Forget(bOut.NodeId, 1)

		if pinOps, unpinOps := fs.pinTotals(); pinOps != unpinOps {
			t.Fatalf("pin/unpin mismatch: pinOps=%d unpinOps=%d", pinOps, unpinOps)
		}
	})
}
