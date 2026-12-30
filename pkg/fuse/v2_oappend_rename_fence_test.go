package fuse

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fuse/adapter"
	"github.com/mem9-ai/drive9/pkg/inofs"
	inofscache "github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	inofsposix "github.com/mem9-ai/drive9/pkg/inofs/extensions/posix"
	inofswb "github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

// delayedWriteSegmentsFS adds a small latency to remote writes and implements
// BatchWriter so the full adapter -> posix -> writeback -> cache stack exercises
// the real WriteSegments + flushInode + GetAttr/ReadDirPlus overlap window.
type delayedWriteSegmentsFS struct {
	*inofs.MemFS
	writeDelay time.Duration
}

var _ inofs.BatchWriter = (*delayedWriteSegmentsFS)(nil)

func (d *delayedWriteSegmentsFS) WriteSegments(
	ctx context.Context,
	ino uint64,
	segments []inofs.WriteSegment,
	expectedSize *int64,
) (inofs.Attr, error) {
	if d.writeDelay > 0 {
		timer := time.NewTimer(d.writeDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return inofs.Attr{}, ctx.Err()
		}
	}
	for _, seg := range segments {
		if _, err := d.WriteAt(ctx, ino, seg.Offset, seg.Data); err != nil {
			return inofs.Attr{}, err
		}
	}
	if expectedSize != nil {
		if _, err := d.SetAttr(ctx, ino, inofs.SetAttrRequest{Size: expectedSize}); err != nil {
			return inofs.Attr{}, err
		}
	}
	return d.GetAttr(ctx, ino)
}

func parseAdapterDirPlusEntries(buf []byte) []struct {
	name string
	out  gofuse.EntryOut
} {
	const direntSize = 24
	entryOutSize := int(unsafe.Sizeof(gofuse.EntryOut{}))
	var res []struct {
		name string
		out  gofuse.EntryOut
	}
	for pos := 0; pos+entryOutSize+direntSize <= len(buf); {
		var eo gofuse.EntryOut
		copy(unsafe.Slice((*byte)(unsafe.Pointer(&eo)), entryOutSize), buf[pos:pos+entryOutSize])
		dp := pos + entryOutSize
		off := binary.LittleEndian.Uint64(buf[dp+8 : dp+16])
		nameLen := int(binary.LittleEndian.Uint32(buf[dp+16 : dp+20]))
		if off == 0 || nameLen == 0 || nameLen > inofs.MaxNameLen || dp+direntSize+nameLen > len(buf) {
			break
		}
		name := string(buf[dp+direntSize : dp+direntSize+nameLen])
		res = append(res, struct {
			name string
			out  gofuse.EntryOut
		}{name: name, out: eo})
		padding := (8 - (nameLen & 7)) & 7
		pos = dp + direntSize + nameLen + padding
	}
	return res
}

func buildExclusiveV2Stack(t *testing.T, backend inofs.Filesystem) *adapter.Adapter {
	t.Helper()
	ctx := context.Background()

	cacheFS := inofscache.New(backend, inofscache.Config{
		Exclusive:   true,
		AttrTTL:     time.Hour,
		EntryTTL:    time.Hour,
		DirTTL:      time.Hour,
		NegativeTTL: time.Hour,
	})
	wbFS, err := inofswb.New(cacheFS, inofswb.Config{
		Policy:    inofswb.PolicyWriteBack,
		SyncMode:  inofswb.SyncStrict,
		Exclusive: true,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	posixFS := inofsposix.New(wbFS, inofsposix.Config{})
	a := adapter.New(posixFS, adapter.Config{
		FSName:    "drive9-v2-stack-test",
		Exclusive: true,
		AttrTTL:   time.Hour,
		EntryTTL:  time.Hour,
	})
	if err := a.Start(ctx); err != nil {
		t.Fatalf("adapter.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = a.Stop(stopCtx)
	})
	return a
}

// TestV2FullStackAppendNeverRegressesSizeUnderConcurrentGetAttrAndReadDirPlus
// exercises the full adapter -> posix -> writeback -> cache stack under
// exclusive mode (AttrTTL=1h, SyncStrict, non-KWB) and verifies that concurrent
// GetAttr and ReadDirPlus calls during Fsync never report a pre-flush size that
// would roll kernel i_size backwards and corrupt O_APPEND writes.
func TestV2FullStackAppendNeverRegressesSizeUnderConcurrentGetAttrAndReadDirPlus(t *testing.T) {
	backend := &delayedWriteSegmentsFS{
		MemFS:      inofs.NewMemFS(),
		writeDelay: 2 * time.Millisecond,
	}
	a := buildExclusiveV2Stack(t, backend)

	var appendDirOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{
		InHeader: gofuse.InHeader{NodeId: inofs.RootIno},
		Mode:     0o755,
	}, "append", &appendDirOut); st != gofuse.OK {
		t.Fatalf("Mkdir append: %v", st)
	}

	const (
		workers   = 4
		appendCnt = 12
	)
	type fileState struct {
		mu        sync.Mutex
		ino       uint64
		committed uint64 // kernel i_size committed by sequential O_APPEND + Fsync
		name      string
	}
	files := make([]fileState, workers)
	for w := range workers {
		files[w].name = fmt.Sprintf("w%d.log", w)
	}

	var (
		stopReaders atomic.Bool
		readDirOps  atomic.Int64
		getAttrOps  atomic.Int64
		errMu       sync.Mutex
		errs        []string
		wgReaders   sync.WaitGroup
	)
	recordErr := func(format string, args ...any) {
		errMu.Lock()
		errs = append(errs, fmt.Sprintf(format, args...))
		errMu.Unlock()
	}

	// Concurrent readers hammering OpenDir+ReadDirPlus and GetAttr on append/.
	for range 2 {
		wgReaders.Add(1)
		go func() {
			defer wgReaders.Done()
			buf := make([]byte, 8192)
			for !stopReaders.Load() {
				var committedSnap [workers]uint64
				for i := range files {
					files[i].mu.Lock()
					committedSnap[i] = files[i].committed
					files[i].mu.Unlock()
				}
				var dirOut gofuse.OpenOut
				if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId}}, &dirOut); st != gofuse.OK {
					recordErr("reader OpenDir failed: %v", st)
				} else {
					clear(buf)
					dlist := gofuse.NewDirEntryList(buf, 0)
					if st := a.ReadDirPlus(nil, &gofuse.ReadIn{
						InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId},
						Fh:       dirOut.Fh,
						Offset:   0,
					}, dlist); st != gofuse.OK {
						recordErr("reader ReadDirPlus failed: %v", st)
					} else {
						readDirOps.Add(1)
						for _, pe := range parseAdapterDirPlusEntries(buf) {
							if pe.out.NodeId == 0 {
								continue
							}
							for i := range files {
								if pe.name != files[i].name {
									continue
								}
								if pe.out.Size < committedSnap[i] {
									recordErr("ReadDirPlus returned stale EntryOut for %s: size=%d < committed=%d", pe.name, pe.out.Size, committedSnap[i])
								}
							}
						}
					}
					a.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId}, Fh: dirOut.Fh})
				}

				for i := range files {
					files[i].mu.Lock()
					ino := files[i].ino
					committedBefore := files[i].committed
					files[i].mu.Unlock()
					if ino == 0 {
						continue
					}
					var attrOut gofuse.AttrOut
					if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: ino}}, &attrOut); st != gofuse.OK {
						recordErr("reader GetAttr(%s) failed: %v", files[i].name, st)
					} else {
						getAttrOps.Add(1)
						if attrOut.Size < committedBefore {
							recordErr("GetAttr regressed size for %s: got %d < committedBefore %d", files[i].name, attrOut.Size, committedBefore)
						}
					}
				}
			}
		}()
	}

	var wgWriters sync.WaitGroup
	for w := range workers {
		wgWriters.Add(1)
		go func(worker int) {
			defer wgWriters.Done()
			var expected bytes.Buffer
			for i := range appendCnt {
				line := fmt.Appendf(nil, "worker=%d index=%02d append-ok\n", worker, i)
				var fh uint64
				var ino uint64
				if i == 0 {
					var cOut gofuse.CreateOut
					if st := a.Create(nil, &gofuse.CreateIn{
						InHeader: gofuse.InHeader{NodeId: appendDirOut.NodeId},
						Flags:    uint32(os.O_WRONLY | os.O_CREATE | os.O_APPEND),
						Mode:     0o644,
					}, files[worker].name, &cOut); st != gofuse.OK {
						recordErr("worker %d Create: %v", worker, st)
						return
					}
					ino = cOut.NodeId
					fh = cOut.Fh
					files[worker].mu.Lock()
					files[worker].ino = ino
					files[worker].mu.Unlock()
				} else {
					files[worker].mu.Lock()
					ino = files[worker].ino
					files[worker].mu.Unlock()
					var oOut gofuse.OpenOut
					if st := a.Open(nil, &gofuse.OpenIn{
						InHeader: gofuse.InHeader{NodeId: ino},
						Flags:    uint32(os.O_WRONLY | os.O_APPEND),
					}, &oOut); st != gofuse.OK {
						recordErr("worker %d Open iter %d: %v", worker, i, st)
						return
					}
					fh = oOut.Fh
				}

				// Simulate kernel computing O_APPEND offset from GetAttr.
				var attrOut gofuse.AttrOut
				if st := a.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: ino}}, &attrOut); st != gofuse.OK {
					recordErr("worker %d GetAttr iter %d: %v", worker, i, st)
					return
				}
				off := attrOut.Size
				if n, st := a.Write(nil, &gofuse.WriteIn{
					InHeader: gofuse.InHeader{NodeId: ino},
					Fh:       fh,
					Offset:   off,
				}, line); st != gofuse.OK || int(n) != len(line) {
					recordErr("worker %d Write iter %d: (%d, %v)", worker, i, n, st)
					return
				}
				if st := a.Fsync(nil, &gofuse.FsyncIn{
					InHeader: gofuse.InHeader{NodeId: ino},
					Fh:       fh,
				}); st != gofuse.OK {
					recordErr("worker %d Fsync iter %d: %v", worker, i, st)
					return
				}
				expected.Write(line)
				files[worker].mu.Lock()
				files[worker].committed = uint64(expected.Len())
				files[worker].mu.Unlock()
				a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh})
			}

			// Verify full persisted file content matches expected byte-for-byte.
			files[worker].mu.Lock()
			ino := files[worker].ino
			files[worker].mu.Unlock()
			var rOut gofuse.OpenOut
			if st := a.Open(nil, &gofuse.OpenIn{
				InHeader: gofuse.InHeader{NodeId: ino},
				Flags:    uint32(os.O_RDONLY),
			}, &rOut); st != gofuse.OK {
				recordErr("worker %d final Open: %v", worker, st)
				return
			}
			defer a.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: rOut.Fh})
			rr, st := a.Read(nil, &gofuse.ReadIn{
				InHeader: gofuse.InHeader{NodeId: ino},
				Fh:       rOut.Fh,
				Offset:   0,
				Size:     uint32(expected.Len() + 128),
			}, make([]byte, expected.Len()+128))
			if st != gofuse.OK {
				recordErr("worker %d final Read: %v", worker, st)
				return
			}
			got, _ := rr.Bytes(nil)
			if !bytes.Equal(got, expected.Bytes()) {
				recordErr("worker %d content mismatch: got %d bytes, want %d bytes", worker, len(got), expected.Len())
			}
		}(w)
	}

	wgWriters.Wait()
	stopReaders.Store(true)
	wgReaders.Wait()

	if len(errs) > 0 {
		t.Fatalf("full-stack O_APPEND + concurrent GetAttr/ReadDirPlus failures (%d): %s", len(errs), errs[0])
	}
	if readDirOps.Load() == 0 || getAttrOps.Load() == 0 {
		t.Fatalf("expected concurrent reads to exercise assertions: readDirOps=%d getAttrOps=%d", readDirOps.Load(), getAttrOps.Load())
	}
}

// TestV2FullStackDeepMkdirOpenDirRmdirUnderSiblingRenameLoop reproduces the
// pjdfstest rename/02.t + rename/09.t concurrency pattern across the full
// adapter -> posix -> writeback -> cache stack and verifies zero EAGAIN errors.
func TestV2FullStackDeepMkdirOpenDirRmdirUnderSiblingRenameLoop(t *testing.T) {
	backend := inofs.NewMemFS()
	a := buildExclusiveV2Stack(t, backend)

	var sibDir, deepRoot, dAOut gofuse.EntryOut
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "sibling", &sibDir); st != gofuse.OK {
		t.Fatalf("Mkdir sibling: %v", st)
	}
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: sibDir.NodeId}, Mode: 0o755}, "dA", &dAOut); st != gofuse.OK {
		t.Fatalf("Mkdir dA: %v", st)
	}
	if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: inofs.RootIno}, Mode: 0o755}, "deep", &deepRoot); st != gofuse.OK {
		t.Fatalf("Mkdir deep: %v", st)
	}

	var (
		stop      atomic.Bool
		renames   atomic.Int64
		renameErr atomic.Value
		wg        sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		from, to := "dA", "dB"
		for !stop.Load() {
			if st := a.Rename(nil, &gofuse.RenameIn{
				InHeader: gofuse.InHeader{NodeId: sibDir.NodeId},
				Newdir:   sibDir.NodeId,
			}, from, to); st != gofuse.OK {
				renameErr.Store(fmt.Sprintf("sibling Rename(%s -> %s): %v", from, to, st))
				return
			}
			from, to = to, from
			renames.Add(1)
		}
	}()

	// Wait until sibling renames are actively running.
	deadline := time.Now().Add(2 * time.Second)
	for renames.Load() < 5 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	const (
		rounds = 5
		depth  = 15
	)
	buf := make([]byte, 4096)
	for round := range rounds {
		parent := deepRoot.NodeId
		chain := make([]struct {
			parent uint64
			ino    uint64
			name   string
		}, 0, depth)

		for lvl := range depth {
			name := fmt.Sprintf("r%d_l%02d", round, lvl)
			var out gofuse.EntryOut
			if st := a.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: parent}, Mode: 0o755}, name, &out); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d level %d Mkdir(%s): %v", round, lvl, name, st)
			}
			// Mimic GNU mkdir -p opening each newly created directory via O_DIRECTORY.
			var dirOut gofuse.OpenOut
			if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}}, &dirOut); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d level %d OpenDir(%s): %v (must not return EAGAIN)", round, lvl, name, st)
			}
			dlist := gofuse.NewDirEntryList(buf, 0)
			if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: dirOut.Fh, Offset: 0}, dlist); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d level %d ReadDirPlus(%s): %v", round, lvl, name, st)
			}
			a.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: dirOut.Fh})
			chain = append(chain, struct {
				parent uint64
				ino    uint64
				name   string
			}{parent: parent, ino: out.NodeId, name: name})
			parent = out.NodeId
		}

		// Mimic GNU rm -rf walking bottom-up with OpenDir + ReadDirPlus + Rmdir.
		for i := len(chain) - 1; i >= 0; i-- {
			node := chain[i]
			var dirOut gofuse.OpenOut
			if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: node.ino}}, &dirOut); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d rm-rf OpenDir(%s): %v", round, node.name, st)
			}
			dlist := gofuse.NewDirEntryList(buf, 0)
			if st := a.ReadDirPlus(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: node.ino}, Fh: dirOut.Fh, Offset: 0}, dlist); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d rm-rf ReadDirPlus(%s): %v", round, node.name, st)
			}
			a.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: node.ino}, Fh: dirOut.Fh})
			if st := a.Rmdir(nil, &gofuse.InHeader{NodeId: node.parent}, node.name); st != gofuse.OK {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d Rmdir(%s): %v", round, node.name, st)
			}
		}
	}

	stop.Store(true)
	wg.Wait()
	if errMsg, ok := renameErr.Load().(string); ok && errMsg != "" {
		t.Fatalf("sibling rename worker failed: %s", errMsg)
	}
	if renames.Load() == 0 {
		t.Fatal("expected concurrent sibling renames to run")
	}
}
