// Package posix provides single-mount POSIX semantics on top of an
// inofs.Filesystem: open handle tracking, deleted-open orphan files with
// automatic 4 MiB disk spill, mount-local byte-range locks, session-local
// extended attributes, and mount-local special files (FIFOs/sockets/devices).
package posix

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Deleted-Open Orphan File Table With Disk Spill */

// DefaultSpillThreshold is the byte cutoff above which detached deleted-open
// files spill to an immediately-unlinked temporary file under SpillDir.
const DefaultSpillThreshold int64 = 4 * 1024 * 1024

const orphanChunkSize = 256 * 1024

type orphanEntry struct {
	mu   sync.Mutex
	attr inofs.Attr
	mem  []byte
	file *os.File
}

// orphanTable stores detached regular files and directories whose last
// directory link was removed while one or more handles remained open.
type orphanTable struct {
	spillDir       string
	spillThreshold int64

	mu      sync.RWMutex
	entries map[uint64]*orphanEntry
}

// newOrphanTable constructs an orphanTable with optional spillDir and threshold.
func newOrphanTable(spillDir string, spillThreshold int64) *orphanTable {
	if spillDir == "" {
		spillDir = os.TempDir()
	}
	if spillThreshold <= 0 {
		spillThreshold = DefaultSpillThreshold
	}
	return &orphanTable{
		spillDir:       spillDir,
		spillThreshold: spillThreshold,
		entries:        make(map[uint64]*orphanEntry),
	}
}

func (t *orphanTable) createUnlinkedTempFile() (*os.File, error) {
	if err := os.MkdirAll(t.spillDir, 0o755); err != nil {
		return nil, fmt.Errorf("create orphan spill dir: %w", err)
	}
	f, err := os.CreateTemp(t.spillDir, ".drive9-orphan-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("create orphan spill file: %w", err)
	}
	// Immediately unlink so the kernel reclaims disk blocks automatically on Close or crash.
	_ = os.Remove(f.Name())
	return f, nil
}

// prepareFrom streams the contents of attr.Ino from src into either an
// in-memory buffer (<= spillThreshold) or an immediately-unlinked spill file
// (> spillThreshold) without holding orphanTable locks during I/O.
func (t *orphanTable) prepareFrom(ctx context.Context, src inofs.Filesystem, attr inofs.Attr) (*orphanEntry, error) {
	now := time.Now()
	attr.Nlink = 0
	attr.Ctime = now

	entry := &orphanEntry{attr: attr}
	useFile := attr.Size > t.spillThreshold
	if useFile {
		f, err := t.createUnlinkedTempFile()
		if err != nil {
			return nil, err
		}
		entry.file = f
	} else if attr.Size > 0 {
		entry.mem = make([]byte, 0, attr.Size)
	}

	buf := make([]byte, orphanChunkSize)
	var off int64
	for {
		n, err := src.ReadAt(ctx, attr.Ino, off, buf)
		if err != nil {
			if entry.file != nil {
				_ = entry.file.Close()
			}
			return nil, err
		}
		if n == 0 {
			break
		}
		if entry.file == nil && off+int64(n) > t.spillThreshold {
			// File grew past threshold while snapshotting; spill to disk seamlessly.
			f, serr := t.createUnlinkedTempFile()
			if serr != nil {
				return nil, serr
			}
			if len(entry.mem) > 0 {
				if _, werr := f.WriteAt(entry.mem, 0); werr != nil {
					_ = f.Close()
					return nil, fmt.Errorf("orphan spill copy: %w", werr)
				}
			}
			entry.mem = nil
			entry.file = f
		}
		if entry.file != nil {
			if _, werr := entry.file.WriteAt(buf[:n], off); werr != nil {
				_ = entry.file.Close()
				return nil, fmt.Errorf("orphan spill write: %w", werr)
			}
		} else {
			entry.mem = append(entry.mem, buf[:n]...)
		}
		off += int64(n)
	}

	// Preserve exact logical size if the file had trailing sparse holes.
	if attr.Size > off {
		if entry.file != nil {
			if err := entry.file.Truncate(attr.Size); err != nil {
				_ = entry.file.Close()
				return nil, fmt.Errorf("orphan spill truncate: %w", err)
			}
		} else {
			grown := make([]byte, attr.Size)
			copy(grown, entry.mem)
			entry.mem = grown
		}
	} else {
		entry.attr.Size = off
		entry.attr.Blocks = inofs.CalcBlocks(off)
	}

	return entry, nil
}

// prepareDir builds a detached orphan entry for a deleted-open directory with
// Nlink=0 and no data buffer or spill file.
func (t *orphanTable) prepareDir(attr inofs.Attr) *orphanEntry {
	attr.Kind = inofs.KindDir
	attr.Nlink = 0
	attr.Ctime = time.Now()
	return &orphanEntry{attr: attr}
}

func (t *orphanTable) insertPrepared(e *orphanEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, ok := t.entries[e.attr.Ino]; ok && prev != e {
		prev.close()
	}
	t.entries[e.attr.Ino] = e
}

func (e *orphanEntry) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.file != nil {
		_ = e.file.Close()
		e.file = nil
	}
	e.mem = nil
}

func (e *orphanEntry) spillLocked(t *orphanTable) error {
	if e.file != nil {
		return nil
	}
	f, err := t.createUnlinkedTempFile()
	if err != nil {
		return err
	}
	if len(e.mem) > 0 {
		if _, err := f.WriteAt(e.mem, 0); err != nil {
			_ = f.Close()
			return fmt.Errorf("orphan spill write: %w", err)
		}
	}
	e.file = f
	e.mem = nil
	return nil
}

func (t *orphanTable) get(ino uint64) (*orphanEntry, bool) {
	t.mu.RLock()
	e, ok := t.entries[ino]
	t.mu.RUnlock()
	return e, ok
}

// contains reports whether ino is currently detached in the orphan table.
func (t *orphanTable) contains(ino uint64) bool {
	_, ok := t.get(ino)
	return ok
}

// isSpilled reports whether ino is an orphan backed by an unlinked disk spill file.
func (t *orphanTable) isSpilled(ino uint64) bool {
	e, ok := t.get(ino)
	if !ok {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.file != nil
}

// len returns the number of active orphaned inodes.
func (t *orphanTable) len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.entries)
}

// remove deletes ino from the table and closes any associated spill file.
func (t *orphanTable) remove(ino uint64) {
	t.mu.Lock()
	e, ok := t.entries[ino]
	delete(t.entries, ino)
	t.mu.Unlock()
	if ok {
		e.close()
	}
}

// closeAll removes and closes all orphaned entries.
func (t *orphanTable) closeAll() {
	t.mu.Lock()
	entries := t.entries
	t.entries = make(map[uint64]*orphanEntry)
	t.mu.Unlock()
	for _, e := range entries {
		e.close()
	}
}

func (t *orphanTable) getAttr(ino uint64) (inofs.Attr, bool) {
	e, ok := t.get(ino)
	if !ok {
		return inofs.Attr{}, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.attr, true
}

func (t *orphanTable) readAt(ino uint64, off int64, dst []byte) (int, bool, error) {
	e, ok := t.get(ino)
	if !ok {
		return 0, false, nil
	}
	if off < 0 {
		return 0, true, inofs.ErrInvalid
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.attr.Kind == inofs.KindDir {
		return 0, true, inofs.ErrIsDir
	}
	if len(dst) == 0 || off >= e.attr.Size {
		return 0, true, nil
	}
	avail := min(int64(len(dst)), e.attr.Size-off)
	if e.file != nil {
		n, err := e.file.ReadAt(dst[:avail], off)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		return n, true, err
	}
	if off >= int64(len(e.mem)) {
		clear(dst[:avail])
		return int(avail), true, nil
	}
	n := copy(dst[:avail], e.mem[off:])
	if int64(n) < avail {
		clear(dst[n:avail])
	}
	return int(avail), true, nil
}

func (t *orphanTable) writeAt(ino uint64, off int64, data []byte) (int, bool, error) {
	e, ok := t.get(ino)
	if !ok {
		return 0, false, nil
	}
	if off < 0 {
		return 0, true, inofs.ErrInvalid
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.attr.Kind == inofs.KindDir {
		return 0, true, inofs.ErrIsDir
	}

	end := off + int64(len(data))
	if e.file == nil && end > t.spillThreshold {
		if err := e.spillLocked(t); err != nil {
			return 0, true, err
		}
	}
	if e.file != nil {
		if _, err := e.file.WriteAt(data, off); err != nil {
			return 0, true, err
		}
	} else {
		if end > int64(len(e.mem)) {
			grown := make([]byte, end)
			copy(grown, e.mem)
			e.mem = grown
		}
		copy(e.mem[off:], data)
	}
	if end > e.attr.Size {
		e.attr.Size = end
		e.attr.Blocks = inofs.CalcBlocks(end)
	}
	now := time.Now()
	e.attr.Mtime = now
	e.attr.Ctime = now
	e.attr.Revision++
	return len(data), true, nil
}

func (t *orphanTable) setAttr(ino uint64, req inofs.SetAttrRequest) (inofs.Attr, bool, error) {
	e, ok := t.get(ino)
	if !ok {
		return inofs.Attr{}, false, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	now := time.Now()
	if req.Size != nil {
		if e.attr.Kind == inofs.KindDir {
			return inofs.Attr{}, true, inofs.ErrIsDir
		}
		newSz := *req.Size
		if newSz < 0 {
			return inofs.Attr{}, true, inofs.ErrInvalid
		}
		if e.file == nil && newSz > t.spillThreshold {
			if err := e.spillLocked(t); err != nil {
				return inofs.Attr{}, true, err
			}
		}
		if e.file != nil {
			if err := e.file.Truncate(newSz); err != nil {
				return inofs.Attr{}, true, err
			}
		} else {
			if newSz < int64(len(e.mem)) {
				e.mem = append([]byte(nil), e.mem[:newSz]...)
			} else if newSz > int64(len(e.mem)) {
				grown := make([]byte, newSz)
				copy(grown, e.mem)
				e.mem = grown
			}
		}
		e.attr.Size = newSz
		e.attr.Blocks = inofs.CalcBlocks(newSz)
		e.attr.Mtime = now
		e.attr.Revision++
	}
	if req.Mode != nil {
		mode := *req.Mode & 0o7777
		if req.KillSUIDGID {
			mode &^= 0o6000
		}
		e.attr.Mode = mode
	} else if req.KillSUIDGID {
		e.attr.Mode &^= 0o4000
		if e.attr.Mode&0o0010 != 0 {
			e.attr.Mode &^= 0o2000
		}
	}
	if req.UID != nil {
		e.attr.UID = *req.UID
		e.attr.HasOwner = true
	}
	if req.GID != nil {
		e.attr.GID = *req.GID
		e.attr.HasOwner = true
	}
	if req.Atime != nil {
		e.attr.Atime = *req.Atime
	}
	if req.Mtime != nil {
		e.attr.Mtime = *req.Mtime
	}
	if req.Ctime != nil {
		e.attr.Ctime = *req.Ctime
	} else {
		e.attr.Ctime = now
	}
	return e.attr, true, nil
}

func (t *orphanTable) fallocate(ino uint64, off, length int64, mode uint32) (bool, error) {
	e, ok := t.get(ino)
	if !ok {
		return false, nil
	}
	if off < 0 || length < 0 {
		return true, inofs.ErrInvalid
	}
	if mode&^(inofs.FallocKeepSize|inofs.FallocPunchHole|inofs.FallocZeroRange) != 0 {
		return true, inofs.ErrNotSup
	}
	if mode&inofs.FallocPunchHole != 0 && mode&inofs.FallocZeroRange != 0 {
		return true, inofs.ErrNotSup
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.attr.Kind == inofs.KindDir {
		return true, inofs.ErrIsDir
	}
	if length == 0 {
		return true, nil
	}
	now := time.Now()
	if mode&inofs.FallocPunchHole != 0 {
		if mode&inofs.FallocKeepSize == 0 {
			return true, inofs.ErrInvalid
		}
		end := min(off+length, e.attr.Size)
		if off < end {
			if err := e.zeroRangeLocked(off, end); err != nil {
				return true, err
			}
			e.attr.Mtime = now
			e.attr.Ctime = now
			e.attr.Revision++
		}
		return true, nil
	}
	end := off + length
	if mode&inofs.FallocZeroRange != 0 {
		mutated := false
		zeroEnd := min(end, e.attr.Size)
		if off < zeroEnd {
			if err := e.zeroRangeLocked(off, zeroEnd); err != nil {
				return true, err
			}
			mutated = true
		}
		if mode&inofs.FallocKeepSize == 0 && end > e.attr.Size {
			if e.file == nil && end > t.spillThreshold {
				if err := e.spillLocked(t); err != nil {
					return true, err
				}
			}
			if e.file != nil {
				if err := e.file.Truncate(end); err != nil {
					return true, err
				}
			} else {
				grown := make([]byte, end)
				copy(grown, e.mem)
				e.mem = grown
			}
			e.attr.Size = end
			e.attr.Blocks = inofs.CalcBlocks(end)
			mutated = true
		}
		if mutated {
			e.attr.Mtime = now
			e.attr.Ctime = now
			e.attr.Revision++
		}
		return true, nil
	}
	if mode&inofs.FallocKeepSize == 0 && end > e.attr.Size {
		if e.file == nil && end > t.spillThreshold {
			if err := e.spillLocked(t); err != nil {
				return true, err
			}
		}
		if e.file != nil {
			if err := e.file.Truncate(end); err != nil {
				return true, err
			}
		} else {
			grown := make([]byte, end)
			copy(grown, e.mem)
			e.mem = grown
		}
		e.attr.Size = end
		e.attr.Blocks = inofs.CalcBlocks(end)
		e.attr.Mtime = now
		e.attr.Ctime = now
		e.attr.Revision++
	}
	return true, nil
}

func (e *orphanEntry) zeroRangeLocked(off, end int64) error {
	if e.file != nil {
		zeros := make([]byte, 64*1024)
		for pos := off; pos < end; {
			step := min(end-pos, int64(len(zeros)))
			if _, err := e.file.WriteAt(zeros[:step], pos); err != nil {
				return err
			}
			pos += step
		}
		return nil
	}
	if off < int64(len(e.mem)) {
		clear(e.mem[off:min(end, int64(len(e.mem)))])
	}
	return nil
}
