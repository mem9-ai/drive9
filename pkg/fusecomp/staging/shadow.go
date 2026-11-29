package staging

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

// defaultWriteCacheFreeRatio is the default minimum free-space ratio for
// the cache-dir partition. When the ratio would drop below this after a
// write, ShadowStore refuses the write with ENOSPC.
const defaultWriteCacheFreeRatio = 0.10

// cache in MiB. It bounds current-process written coverage; holes and shadows
// left by a previous process are not charged until written in this process.

// diskCheckInterval is the minimum time between disk space checks.
const diskCheckInterval = 5 * time.Second

const (
	// Ordinary cleanup is not proof that the retired bytes match a commit.
	// Keep the fd alive for in-flight reads, but require future reads to repin.
	shadowRetiredInvalidated shadowRetirementReason = "invalidated"
	// Explicit WAL resets and inode snapshots (unlink/rename-overwrite) keep
	// this lifetime. Rename records it while replacing the destination pin.
	shadowRetiredSnapshot shadowRetirementReason = "snapshot"
)

// quotaCopyBufSize is the chunk size for quota-aware streaming copies.
const quotaCopyBufSize = 32 << 10 // 32KB

// ShadowFile represents a per-path local shadow file with extent tracking.
type ShadowFile struct {
	fd           *os.File
	size         int64
	contentGen   ContentGen // changes with every mutation; pin tokens only identify the fd
	baseRev      int64      // server revision at open/write time
	localNew     bool       // initialized locally at revision 0; never set by recovery
	written      shadowWrittenRanges
	writtenBytes int64 // current-process coverage; zero for recovered shadows
}

// DirtyExtent tracks a dirty region in a shadow file.
type DirtyExtent struct {
	Offset int64
	Length int64
}

// ShadowStore manages per-path shadow files for local staging of writes.
// Shadow files live at <dir>/<hash>.shadow and support pread/pwrite for
// efficient partial I/O without full-file materialization.
type ShadowStore struct {
	dir   string
	mu    sync.RWMutex
	files map[string]*ShadowFile // remote path → active shadow file

	// Generation-based pin for safe concurrent reads during commit cleanup.
	// Pin/PinIfExists return a generation token. Remove on a pinned path
	// retires the shadow (removes from files, moves fd to retired map) so
	// new writers get a fresh shadow. Old readers use their gen token to
	// read/unpin the retired fd.
	nextGen PinGen                    // monotonic, 0 is reserved (no pin)
	active  map[string]PinGen         // path → lifecycle generation of current active shadow
	genFile map[PinGen]*ShadowFile    // generation → active ShadowFile (for ReadAtGen on active gens)
	refs    map[PinGen]int32          // generation → active pin count
	retired map[PinGen]*retiredShadow // generation → retired shadow awaiting unpin

	// writeGen tracks the content generation of each shadow file — bumped on
	// every mutating write (WriteFull/WriteAt/Ensure/WriteStream/Truncate). It
	// lets post-upload cleanup verify the shadow has not been overwritten by a
	// concurrent same-path write since the upload started, so a stale upload
	// does not remove a fresher shadow.
	nextWriteGen atomic.Uint64         // monotonic content generation counter
	writeGen     map[string]ContentGen // path → content generation

	// Write-back disk protection: configurable free-space ratio guard and
	// optional byte quota. See CheckWriteBackQuota.
	writeCacheFreeRatio float64      // minimum free-space ratio (default 0.10); 0 disables
	writeCacheMaxBytes  int64        // byte quota for write-back pending (0 = disabled)
	pendingBytes        atomic.Int64 // logical shadow sizes, including holes and recovered files
	quotaBytes          atomic.Int64 // current-process written coverage of active shadows only

	// quotaNotifyMu / quotaNotifyCh wake backpressure waiters whenever
	// quotaBytes decreases (Remove, Truncate, overwrite shrink).
	quotaNotifyMu sync.Mutex
	quotaNotifyCh chan struct{}

	// Accounted disk-only sizes from the startup scan, keyed by disk path.
	// This avoids rescanning the entire directory when Open discards one orphan.
	recoveredSizes map[string]int64

	// Throttled disk space check state (atomic for lock-free fast path).
	lastDiskCheck    atomic.Int64 // unix nano of last check
	cachedFreeBytes  atomic.Int64 // cached Statfs free bytes (Bavail*Bsize)
	cachedTotalBytes atomic.Int64 // cached Statfs total bytes (Blocks*Bsize)

	// pathLocks serializes all disk+memory mutations per remote path, so a
	// generation-checked removal (RemoveIfGeneration) cannot delete or retire
	// the on-disk shadow of a fresher same-path write that already passed the
	// in-memory generation check. Lock order: path lock (outer) → s.mu (inner).
	pathLocks map[string]*shadowPathLock
}

type shadowRetirementReason string

// retiredShadow holds a shadow file that has been logically removed from the
// active path map but still has pinned readers. When the last reader Unpins,
// the fd is closed and disk file deleted.
type retiredShadow struct {
	fd       *os.File
	diskPath string
	size     int64
	// cleanupDone closes after the active shadow is renamed (or removed). A
	// final Unpin waits so it cannot orphan the retired disk path.
	cleanupDone chan struct{}
	reason      shadowRetirementReason
	// debited records whether the logical pending-byte counter already
	// dropped this file's size (the Remove paths debit at retire time);
	// a rotation-retired file is still pending until its final Unpin, so
	// THAT transition performs the debit.
	debited bool
}

// shadowPathLock is a refcounted per-path mutex, mirroring WriteBackCache's
// pathLockEntry.
type shadowPathLock struct {
	mu      sync.Mutex
	waiters int
}

// shadowRemoveCleanup captures the disk cleanup work remaining after the
// per-path maps have been updated under s.mu. Callers perform these filesystem
// operations after releasing the lock to avoid holding s.mu over slow I/O.
type shadowRemoveCleanup struct {
	// removedSize is the shadow size to subtract from pendingBytes (after unlock).
	removedSize int64

	// For the retire path: rename srcDiskPath → retiredPath so Has() and
	// ensureShadowFile don't see the stale data while pinned readers keep
	// using the retired fd. If rename fails, fall back to os.Remove(srcDiskPath).
	retire      bool
	srcDiskPath string
	retiredPath string
	retired     *retiredShadow

	// For the immediate path: unconditionally os.Remove the disk shadow.
	immediatePath string
}

// NewShadowStore creates a ShadowStore rooted at dir.
func NewShadowStore(dir string) (*ShadowStore, error) {
	return NewShadowStoreWithQuota(dir, defaultWriteCacheFreeRatio, 0)
}

// NewShadowStoreWithQuota creates a ShadowStore with configurable write-back
// disk protection. freeRatio is the minimum free-space ratio on the cache-dir
// partition (0 disables the check). maxBytes is an optional byte quota for
// total pending write-back data (0 disables).
func NewShadowStoreWithQuota(dir string, freeRatio float64, maxBytes int64) (*ShadowStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("shadow store dir: %w", err)
	}
	// Sweep retired shadows leaked by a previous process that died while
	// pinned readers still held them — pins cannot survive a restart, and
	// nothing else ever deletes these files. Also sweep orphaned .shadow.unlinkbak
	// files that have no paired .meta.unlinkbak recovery record in ../pending.
	pendingSiblingDir := filepath.Join(filepath.Dir(dir), "pending")
	if entries, err := os.ReadDir(dir); err == nil {
		for _, e := range entries {
			name := e.Name()
			if strings.Contains(name, ".shadow.retired.") || strings.HasSuffix(name, ".shadow.tmp") {
				_ = os.Remove(filepath.Join(dir, name))
				continue
			}
			if strings.HasSuffix(name, ".shadow.unlinkbak") {
				hash := strings.TrimSuffix(name, ".shadow.unlinkbak")
				if _, merr := os.Stat(filepath.Join(pendingSiblingDir, hash+".meta.unlinkbak")); errors.Is(merr, os.ErrNotExist) {
					_ = os.Remove(filepath.Join(dir, name))
				}
			}
		}
	}
	ss := &ShadowStore{
		dir:                 dir,
		files:               make(map[string]*ShadowFile),
		active:              make(map[string]PinGen),
		genFile:             make(map[PinGen]*ShadowFile),
		refs:                make(map[PinGen]int32),
		retired:             make(map[PinGen]*retiredShadow),
		writeGen:            make(map[string]ContentGen),
		writeCacheFreeRatio: freeRatio,
		writeCacheMaxBytes:  maxBytes,
		quotaNotifyCh:       make(chan struct{}),
		pathLocks:           make(map[string]*shadowPathLock),
	}
	return ss, nil
}

// Dir returns the on-disk directory backing this shadow store.
func (s *ShadowStore) Dir() string {
	if s == nil {
		return ""
	}
	return s.dir
}

// CheckWriteBackQuota checks whether a write of requiredBytes would violate
// the write-back disk protection policy. Returns nil if the write is allowed,
// or syscall.ENOSPC if it would breach either the free-space ratio or the
// current-process byte quota.
//
// For external callers (non-shadow write paths like WriteBackCache snapshots),
// requiredBytes is the full write size. For internal shadow writes, the
// ShadowStore methods check the change in runtime written coverage.
func (s *ShadowStore) CheckWriteBackQuota(requiredBytes int64) error {
	if err := s.checkByteQuota(requiredBytes); err != nil {
		return err
	}
	return s.checkFreeRatio(requiredBytes)
}

// CheckWriteBackQuotaThrottled is a throttled version of CheckWriteBackQuota.
// The byte quota check always runs fresh (cheap atomic load). The free-ratio
// check is throttled via checkFreeRatioThrottled (Statfs cached for
// diskCheckInterval).
func (s *ShadowStore) CheckWriteBackQuotaThrottled(requiredBytes int64) error {
	if err := s.checkByteQuota(requiredBytes); err != nil {
		return err
	}
	return s.checkFreeRatioThrottled(requiredBytes)
}

// AddPendingBytes is a no-op. Pending byte accounting is now managed
// internally by ShadowStore write/remove methods.
// Deprecated: do not call; kept for backward compatibility.
func (s *ShadowStore) AddPendingBytes(n int64) {}

// SubPendingBytes is a no-op. Pending byte accounting is now managed
// internally by ShadowStore write/remove methods.
// Deprecated: do not call; kept for backward compatibility.
func (s *ShadowStore) SubPendingBytes(n int64) {}

// PendingBytes returns logical shadow bytes for reporting. Quota enforcement
// uses quotaBytes (current-process written coverage), not this recovered total.
// RecoverPendingBytes remains the cold startup reconciliation path.
func (s *ShadowStore) PendingBytes() int64 {
	return s.pendingBytes.Load()
}

// QuotaBytes returns the current-process written byte coverage counted against
// the write-back byte quota.
func (s *ShadowStore) QuotaBytes() int64 {
	if s == nil {
		return 0
	}
	return s.quotaBytes.Load()
}

// ReserveTempBytes checks write-back disk protection (byte quota and throttled
// free-space ratio) for n bytes of transient local staging in s.Dir() (such as
// an oversize co-open sibling snapshot file) and charges n against quotaBytes.
func (s *ShadowStore) ReserveTempBytes(n int64) error {
	if s == nil || n <= 0 {
		return nil
	}
	if err := s.CheckWriteBackQuotaThrottled(n); err != nil {
		return err
	}
	s.quotaBytes.Add(n)
	return nil
}

// ReleaseTempBytes returns n bytes previously charged via ReserveTempBytes and
// wakes any quota backpressure waiters.
func (s *ShadowStore) ReleaseTempBytes(n int64) {
	if s == nil || n <= 0 {
		return
	}
	s.quotaBytes.Add(-n)
	s.notifyQuotaReleased()
}

// MaxByteQuota returns the configured write-back byte quota (0 when disabled).
func (s *ShadowStore) MaxByteQuota() int64 {
	if s == nil {
		return 0
	}
	return s.writeCacheMaxBytes
}

// ByteQuotaAvailable reports whether requiredBytes fits within the current
// byte quota without logging or failing.
func (s *ShadowStore) ByteQuotaAvailable(requiredBytes int64) bool {
	if s == nil || s.writeCacheMaxBytes <= 0 || requiredBytes <= 0 {
		return true
	}
	return requiredBytes <= s.writeCacheMaxBytes-s.quotaBytes.Load()
}

// QuotaChanged returns a channel that is closed the next time quotaBytes
// decreases, allowing backpressure callers to wake immediately when background
// commits reclaim shadow space.
func (s *ShadowStore) QuotaChanged() <-chan struct{} {
	s.quotaNotifyMu.Lock()
	if s.quotaNotifyCh == nil {
		s.quotaNotifyCh = make(chan struct{})
	}
	ch := s.quotaNotifyCh
	s.quotaNotifyMu.Unlock()
	return ch
}

func (s *ShadowStore) notifyQuotaReleased() {
	s.quotaNotifyMu.Lock()
	if s.quotaNotifyCh != nil {
		close(s.quotaNotifyCh)
	}
	s.quotaNotifyCh = make(chan struct{})
	s.quotaNotifyMu.Unlock()
}

// PathsWithPrefix returns active in-memory shadow paths under prefix.
func (s *ShadowStore) PathsWithPrefix(prefix string) []string {
	if s == nil || prefix == "" {
		return nil
	}
	s.mu.RLock()
	var out []string
	for p := range s.files {
		if strings.HasPrefix(p, prefix) {
			out = append(out, p)
		}
	}
	s.mu.RUnlock()
	return out
}

// RecoverPendingBytes scans the shadow directory and sets the pending byte
// counter to the sum of all shadow file sizes. Called once at startup after
// crash recovery to restore the accurate byte count.
func (s *ShadowStore) RecoverPendingBytes() {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	var total int64
	sizes := make(map[string]int64)
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".shadow" {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		total += fi.Size()
		sizes[filepath.Join(s.dir, e.Name())] = fi.Size()
	}
	s.mu.Lock()
	for path := range s.files {
		diskPath := s.shadowPath(path)
		if strings.HasPrefix(path, "__hash:") {
			diskPath = filepath.Join(s.dir, strings.TrimPrefix(path, "__hash:")+".shadow")
		}
		delete(sizes, diskPath)
	}
	s.recoveredSizes = sizes
	s.pendingBytes.Store(total)
	s.mu.Unlock()
}

// CheckDiskSpace returns true if there is sufficient disk space for writes.
// Deprecated: use CheckWriteBackQuota for configurable protection.
func (s *ShadowStore) CheckDiskSpace() bool {
	return s.CheckWriteBackQuota(0) == nil
}

// CheckDiskSpaceThrottled returns the cached disk space result, refreshing at
// most once per diskCheckInterval. Safe for hot-path use (lock-free fast path).
// Deprecated: use CheckWriteBackQuotaThrottled for configurable protection.
func (s *ShadowStore) CheckDiskSpaceThrottled() bool {
	return s.CheckWriteBackQuotaThrottled(0) == nil
}

// Ensure creates or opens a shadow file and makes its logical size match size.
// This is used to establish a local writable source of truth for new or
// truncating handles before any user writes arrive.
func (s *ShadowStore) Ensure(remotePath string, size int64, baseRev int64) error {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	sf, err := s.ensureShadowFile(remotePath)
	if err != nil {
		return err
	}

	s.mu.RLock()
	oldSize := sf.size
	s.mu.RUnlock()
	delta := size - oldSize
	if delta > 0 {
		if err := s.checkFreeRatio(delta); err != nil {
			return err
		}
	}

	s.mu.Lock()
	if err := sf.fd.Truncate(size); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("shadow ensure truncate: %w", err)
	}
	sf.size = size
	s.resizeWrittenLocked(sf, size)
	// Resizing an existing image does not prove its bytes came from a
	// newer revision. Only initialization or a content write sets baseRev.
	if size == 0 || oldSize == 0 {
		// A successful empty reset (Create), or extension of an empty
		// image with zeros, establishes all bytes locally. Merely opening
		// or partially resizing recovered contents cannot establish this.
		sf.establishProvenance(baseRev, true)
	}
	s.bumpWriteGenLocked(remotePath)
	s.mu.Unlock()
	s.pendingBytes.Add(delta)
	return nil
}

// WriteAt writes user data directly into the shadow file without syncing.
// The caller decides when the shadow needs durable persistence.
func (s *ShadowStore) WriteAt(remotePath string, offset int64, data []byte, baseRev int64) (int, error) {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	sf, err := s.ensureShadowFile(remotePath)
	if err != nil {
		return 0, err
	}

	writeLen := int64(len(data))
	end := offset + writeLen
	if offset < 0 || end < offset {
		return 0, syscall.EINVAL
	}
	s.mu.RLock()
	added := sf.written.addedBytes(offset, writeLen)
	s.mu.RUnlock()
	if err := s.checkByteQuota(added); err != nil {
		return 0, err
	}
	// Newly covered bytes can allocate disk blocks even without EOF growth
	// (filling a hole). Do not charge the hole preceding a sparse write.
	if added > 0 {
		if err := s.checkFreeRatio(writeLen); err != nil {
			return 0, err
		}
	}
	// Rotation only AFTER the quota gates: a rejected write must leave the
	// acknowledged pinned image and its generation exactly as they were.
	// The rotation copies the image, so this partial write composes with
	// the existing bytes on the private copy.
	if err := s.rotatePinnedIfNeeded(remotePath); err != nil {
		return 0, err
	}
	if sf2, err2 := s.ensureShadowFile(remotePath); err2 == nil {
		sf = sf2
	}

	n, err := writeShadowAt(sf.fd, data, offset)
	s.recordWrite(remotePath, sf, offset, n, baseRev)
	if err != nil {
		return n, fmt.Errorf("shadow write at %d: %w", offset, err)
	}
	return n, nil
}

// WriteFull replaces the shadow contents with a full snapshot.
// Returns ENOSPC if the write would breach disk protection limits.
func (s *ShadowStore) WriteFull(remotePath string, data []byte, baseRev int64) error {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	sf, err := s.ensureShadowFile(remotePath)
	if err != nil {
		return err
	}

	newSize := int64(len(data))
	s.mu.RLock()
	oldWritten := sf.writtenBytes
	s.mu.RUnlock()
	delta := newSize - oldWritten
	if err := s.checkQuotaForDelta(delta); err != nil {
		return err
	}
	// Rotation only AFTER the quota gate: a rejected replacement must
	// leave the acknowledged pinned image and its generation intact. The
	// rotation's copy is discarded by the truncate below — the content
	// preservation matters for WriteAt/Truncate, not for this full
	// replacement, but the uniform primitive keeps one code path.
	if err := s.rotatePinnedIfNeeded(remotePath); err != nil {
		return err
	}
	if sf2, err2 := s.ensureShadowFile(remotePath); err2 == nil {
		sf = sf2
	}

	if err := sf.fd.Truncate(0); err != nil {
		return fmt.Errorf("shadow reset truncate: %w", err)
	}
	s.mu.Lock()
	s.pendingBytes.Add(-sf.size)
	sf.size = 0
	s.resizeWrittenLocked(sf, 0)
	s.bumpWriteGenLocked(remotePath)
	s.mu.Unlock()
	if len(data) > 0 {
		n, err := writeShadowAt(sf.fd, data, 0)
		s.recordWrite(remotePath, sf, 0, n, baseRev)
		if err != nil {
			return fmt.Errorf("shadow write full: %w", err)
		}
		if n != len(data) {
			return fmt.Errorf("shadow write full: short write %d/%d", n, len(data))
		}
	}
	if err := sf.fd.Truncate(newSize); err != nil {
		return fmt.Errorf("shadow final truncate: %w", err)
	}

	s.mu.Lock()
	sf.size = newSize
	sf.establishProvenance(baseRev, true)
	s.bumpWriteGenLocked(remotePath)
	s.mu.Unlock()
	return nil
}

// WriteStream replaces the shadow contents by streaming from r.
// Returns ENOSPC if the streamed data would breach disk protection limits.
// Both byte quota and free-ratio are checked incrementally during streaming
// via quotaCopy (byte quota every chunk, free-ratio throttled via cached
// Statfs values). On quota breach the temp file is removed and the original
// shadow is untouched.
//
// Concurrency note: WriteStream swaps sf.fd under full Lock and closes the
// old fd after releasing the lock. This is safe because ReadAt/ReadAll
// perform the actual fd.ReadAt call under RLock, so no concurrent reader
// can be using the old fd when WriteStream releases Lock.
func (s *ShadowStore) WriteStream(remotePath string, r io.Reader, baseRev int64) (int64, error) {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	sf, err := s.ensureShadowFile(remotePath)
	if err != nil {
		return 0, err
	}

	s.mu.RLock()
	oldSize := sf.size
	oldWritten := sf.writtenBytes
	s.mu.RUnlock()

	// Stream to a temp file so the original shadow is untouched on failure.
	tmpPath := s.shadowPath(remotePath) + ".tmp"
	tmpFd, err := os.Create(tmpPath)
	if err != nil {
		return 0, fmt.Errorf("shadow stream tmp create: %w", err)
	}

	// Use a quota-aware copy: check byte quota + free-ratio every chunk so
	// the temp file never grows far beyond the protection limit.
	n, err := s.quotaCopy(tmpFd, r, oldWritten)
	if err != nil {
		_ = tmpFd.Close()
		_ = os.Remove(tmpPath)
		if errors.Is(err, syscall.ENOSPC) {
			return 0, err
		}
		return n, fmt.Errorf("shadow write stream: %w", err)
	}
	if err := tmpFd.Sync(); err != nil {
		_ = tmpFd.Close()
		_ = os.Remove(tmpPath)
		return n, fmt.Errorf("shadow stream sync: %w", err)
	}
	_ = tmpFd.Close()

	delta := n - oldSize

	// Commit: swap temp file over the shadow file.
	shadowFile := s.shadowPath(remotePath)
	if err := os.Rename(tmpPath, shadowFile); err != nil {
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("shadow stream rename: %w", err)
	}

	// Reopen the fd for the shadow file.
	newFd, err := os.OpenFile(shadowFile, os.O_RDWR, 0o644)
	if err != nil {
		return 0, fmt.Errorf("shadow stream reopen: %w", err)
	}

	s.mu.Lock()
	oldFd := sf.fd
	sf.fd = newFd
	sf.size = n
	quotaDelta := n - sf.writtenBytes
	s.quotaBytes.Add(quotaDelta)
	sf.written = shadowWrittenRanges{}
	sf.written.add(0, n)
	sf.writtenBytes = n
	sf.establishProvenance(baseRev, true)
	s.bumpWriteGenLocked(remotePath)
	s.mu.Unlock()
	if quotaDelta < 0 {
		s.notifyQuotaReleased()
	}
	// Safe to close: ReadAt/ReadAll hold RLock during the actual fd.ReadAt
	// call, and WriteStream holds full Lock during the swap, so no concurrent
	// reader can be using oldFd after we release Lock.
	_ = oldFd.Close()
	s.pendingBytes.Add(delta)
	return n, nil
}

// Truncate updates the shadow file length without syncing it.
// Returns ENOSPC if the growth would breach disk protection limits.
func (s *ShadowStore) Truncate(remotePath string, size int64, baseRev int64) error {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	sf, err := s.ensureShadowFile(remotePath)
	if err != nil {
		return err
	}

	s.mu.RLock()
	oldSize := sf.size
	s.mu.RUnlock()
	delta := size - oldSize
	if delta > 0 {
		if err := s.checkFreeRatio(delta); err != nil {
			return err
		}
	}
	// Rotation only AFTER the quota gate; the copy preserves the prefix a
	// shrink keeps, so the pinned generation's image survives intact.
	if err := s.rotatePinnedIfNeeded(remotePath); err != nil {
		return err
	}
	if sf2, err2 := s.ensureShadowFile(remotePath); err2 == nil {
		sf = sf2
	}

	if err := sf.fd.Truncate(size); err != nil {
		return fmt.Errorf("shadow truncate: %w", err)
	}

	s.mu.Lock()
	sf.size = size
	s.resizeWrittenLocked(sf, size)
	sf.establishProvenance(baseRev, size == 0 || oldSize == 0)
	s.bumpWriteGenLocked(remotePath)
	s.mu.Unlock()
	s.pendingBytes.Add(delta)
	return nil
}

// Sync makes the shadow file durable on local disk.
func (s *ShadowStore) Sync(remotePath string) error {
	sf, err := s.ensureShadowFile(remotePath)
	if err != nil {
		return err
	}
	if err := sf.fd.Sync(); err != nil {
		return fmt.Errorf("shadow sync: %w", err)
	}
	return nil
}

// WriteExtents writes only dirty parts from a WriteBuffer to a shadow file.
// Each dirty part is written at its correct offset via pwrite.
// This avoids full-file materialization — cost is O(dirty_parts) syscalls.
func (s *ShadowStore) WriteExtents(remotePath string, wb *writebuffer.WriteBuffer, baseRev int64) error {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	sf, err := s.ensureShadowFile(remotePath)
	if err != nil {
		return err
	}

	newSize := wb.Size()
	var extents []DirtyExtent
	partSize := wb.PartSize()
	smallData, small := wb.SmallFileBytes()
	if small {
		if len(smallData) > 0 {
			extents = append(extents, DirtyExtent{Length: int64(len(smallData))})
		}
	} else {
		for _, pn := range wb.DirtyPartNumbers() {
			if data := wb.PartData(pn); len(data) > 0 {
				extents = append(extents, DirtyExtent{Offset: int64(pn-1) * partSize, Length: int64(len(data))})
			}
		}
	}

	// Preflight the union before any I/O, including filling existing holes.
	s.mu.RLock()
	planned := sf.written.clone()
	oldWritten := sf.writtenBytes
	s.mu.RUnlock()
	for _, e := range extents {
		planned.add(e.Offset, e.Length)
	}
	if err := s.checkQuotaForDelta(planned.truncate(newSize) - oldWritten); err != nil {
		return err
	}
	for _, e := range extents {
		data := smallData
		if !small {
			data = wb.PartData(int(e.Offset/partSize) + 1)
		}
		n, err := writeShadowAt(sf.fd, data, e.Offset)
		s.recordWrite(remotePath, sf, e.Offset, n, baseRev)
		if err != nil {
			return fmt.Errorf("shadow pwrite at %d: %w", e.Offset, err)
		}
	}
	if err := sf.fd.Truncate(newSize); err != nil {
		return fmt.Errorf("shadow truncate: %w", err)
	}
	s.mu.Lock()
	oldSize := sf.size
	sf.size = newSize
	s.resizeWrittenLocked(sf, newSize)
	// Accumulated written coverage can verify a supplied base, but does not
	// mean this partial operation created a new revision-zero incarnation.
	sf.establishProvenance(baseRev, newSize == 0 || (baseRev != 0 && sf.writtenBytes == newSize))
	s.bumpWriteGenLocked(remotePath)
	s.mu.Unlock()
	s.pendingBytes.Add(newSize - oldSize)

	// Fsync the shadow file for durability.
	if err := sf.fd.Sync(); err != nil {
		return fmt.Errorf("shadow sync: %w", err)
	}

	return nil
}

// ContentGen identifies a shadow file's CONTENT generation: bumped by every
// mutating write, so a caller can prove the bytes it is about to upload are
// still the ones it staged.
//
// PinGen identifies a shadow file's LIFECYCLE generation: minted by Pin and
// released by Unpin, so a reader keeps its image readable even after the
// path's active shadow is retired or replaced.
//
// These are DIFFERENT number spaces drawn from different counters, and mixing
// them up is silent: an id from one space simply does not resolve in the
// other. They are distinct types so the compiler rejects a mix-up instead of
// letting a lookup fail at runtime.
type (
	ContentGen uint64
	PinGen     uint64
)

// ReadAtGen reads from a shadow file identified by its PIN token.
// Works for both active generations (shadow still in files map) and retired
// generations (shadow moved to retired map by Remove). Returns (0, error)
// if the generation is unknown.
// The read is performed under RLock to prevent WriteStream from swapping
// the fd mid-read on active generations.
func (s *ShadowStore) ReadAtGen(gen PinGen, offset int64, buf []byte) (int, error) {
	s.mu.RLock()
	if sf, ok := s.genFile[gen]; ok {
		n, err := sf.fd.ReadAt(buf, offset)
		s.mu.RUnlock()
		return n, err
	}
	rt, ok := s.retired[gen]
	if ok {
		n, err := rt.fd.ReadAt(buf, offset)
		s.mu.RUnlock()
		return n, err
	}
	s.mu.RUnlock()
	return 0, fmt.Errorf("shadow gen %d not found", gen)
}

// SizeGen returns the size of a shadow file by generation token. Works for
// both active and retired generations. Returns -1 if the generation is unknown.
func (s *ShadowStore) SizeGen(gen PinGen) int64 {
	s.mu.RLock()
	if sf, ok := s.genFile[gen]; ok {
		sz := sf.size
		s.mu.RUnlock()
		return sz
	}
	rt, ok := s.retired[gen]
	s.mu.RUnlock()
	if !ok {
		return -1
	}
	return rt.size
}

// ReadAt reads from a shadow file at the given offset. Uses pread for
// efficient partial reads without seeking.
// The read is performed under RLock to prevent WriteStream from closing the
// fd mid-read (pread is safe under RLock as it doesn't modify fd state).
func (s *ShadowStore) ReadAt(remotePath string, offset int64, buf []byte) (int, error) {
	s.mu.RLock()
	sf, ok := s.files[remotePath]
	if ok {
		n, err := sf.fd.ReadAt(buf, offset)
		s.mu.RUnlock()
		return n, err
	}
	s.mu.RUnlock()

	// Not in memory — try opening from disk.
	sp := s.shadowPath(remotePath)
	fd, err := os.Open(sp)
	if err != nil {
		return 0, fmt.Errorf("shadow file not found: %s", remotePath)
	}
	s.mu.Lock()
	// Re-check after acquiring write lock.
	if existingSf, exists := s.files[remotePath]; exists {
		_ = fd.Close()
		sf = existingSf
	} else {
		fi, err := fd.Stat()
		if err != nil {
			_ = fd.Close()
			s.mu.Unlock()
			return 0, fmt.Errorf("shadow stat: %w", err)
		}
		sf = &ShadowFile{fd: fd, size: fi.Size()}
		s.files[remotePath] = sf
	}
	// Perform read under lock so fd stays valid.
	n, readErr := sf.fd.ReadAt(buf, offset)
	s.mu.Unlock()
	return n, readErr
}

// ReadAll reads the entire shadow file for the given path.
// The read is performed under RLock to prevent WriteStream from closing the
// fd mid-read.
func (s *ShadowStore) ReadAll(remotePath string) ([]byte, error) {
	s.mu.RLock()
	sf, ok := s.files[remotePath]
	if ok {
		data := make([]byte, sf.size)
		_, err := sf.fd.ReadAt(data, 0)
		s.mu.RUnlock()
		if err != nil {
			return nil, err
		}
		return data, nil
	}
	s.mu.RUnlock()

	// Try reading from disk.
	sp := s.shadowPath(remotePath)
	return os.ReadFile(sp)
}

// ReadAllIfGeneration reads the active shadow only if its current content
// generation still matches expectedGen. Generation 0 preserves the historical
// path-based fallback for recovered legacy entries that were created before
// CommitEntry carried generation tokens.
func (s *ShadowStore) ReadAllIfGeneration(remotePath string, expectedGen ContentGen) ([]byte, error) {
	if expectedGen == 0 {
		return s.ReadAll(remotePath)
	}
	if s == nil {
		return nil, fmt.Errorf("nil shadow store")
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	s.mu.RLock()
	if s.writeGen[remotePath] != expectedGen {
		s.mu.RUnlock()
		return nil, fmt.Errorf("%w: shadow %s generation changed", errCommitPayloadStale, remotePath)
	}
	sf, ok := s.files[remotePath]
	if !ok {
		s.mu.RUnlock()
		return nil, fmt.Errorf("%w: shadow %s generation not active", errCommitPayloadStale, remotePath)
	}
	data := make([]byte, sf.size)
	_, err := sf.fd.ReadAt(data, 0)
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return data, nil
}

// ReadAtIfGeneration reads [offset, offset+len(buf)) from the active shadow
// only while its content generation still matches expectedGen. Unlike
// ReadAllIfGeneration it never materializes the whole image: a four-byte READ
// on a multi-GiB spill must not allocate the file.
func (s *ShadowStore) ReadAtIfGeneration(remotePath string, expectedGen ContentGen, offset int64, buf []byte) (int, error) {
	if expectedGen == 0 {
		return s.ReadAt(remotePath, offset, buf)
	}
	if s == nil {
		return 0, fmt.Errorf("nil shadow store")
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	s.mu.RLock()
	if s.writeGen[remotePath] != expectedGen {
		s.mu.RUnlock()
		return 0, fmt.Errorf("%w: shadow %s generation changed", errCommitPayloadStale, remotePath)
	}
	sf, ok := s.files[remotePath]
	if !ok {
		s.mu.RUnlock()
		return 0, fmt.Errorf("%w: shadow %s generation not active", errCommitPayloadStale, remotePath)
	}
	n, err := sf.fd.ReadAt(buf, offset)
	s.mu.RUnlock()
	if err == io.EOF && n > 0 {
		err = nil
	}
	return n, err
}

// SyncIfGeneration fsyncs the active shadow only if its current content
// generation still matches expectedGen. Generation 0 preserves the historical
// path-based fallback for recovered legacy entries.
func (s *ShadowStore) SyncIfGeneration(remotePath string, expectedGen ContentGen) error {
	if s == nil {
		return fmt.Errorf("nil shadow store")
	}
	if expectedGen == 0 {
		return s.Sync(remotePath)
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	s.mu.RLock()
	if s.writeGen[remotePath] != expectedGen {
		s.mu.RUnlock()
		return fmt.Errorf("%w: shadow %s generation changed", errCommitPayloadStale, remotePath)
	}
	sf, ok := s.files[remotePath]
	if !ok {
		s.mu.RUnlock()
		return fmt.Errorf("%w: shadow %s generation not active", errCommitPayloadStale, remotePath)
	}
	err := sf.fd.Sync()
	s.mu.RUnlock()
	if err != nil {
		return fmt.Errorf("shadow sync: %w", err)
	}
	return nil
}

// Open opens the current shadow file for remotePath for streaming reads.
// The caller owns the returned file descriptor.
func (s *ShadowStore) Open(remotePath string) (*os.File, int64, error) {
	if s == nil {
		return nil, 0, fmt.Errorf("nil shadow store")
	}
	s.mu.RLock()
	sf, ok := s.files[remotePath]
	var size int64
	if ok {
		size = sf.size
	}
	s.mu.RUnlock()

	sp := s.shadowPath(remotePath)
	fd, err := os.Open(sp)
	if err != nil {
		return nil, 0, fmt.Errorf("shadow open stream: %w", err)
	}
	if ok {
		return fd, size, nil
	}
	fi, err := fd.Stat()
	if err != nil {
		_ = fd.Close()
		return nil, 0, fmt.Errorf("shadow stream stat: %w", err)
	}
	return fd, fi.Size(), nil
}

// OpenIfGeneration opens a streaming fd for the active shadow only if its
// current content generation still matches expectedGen. The returned release
// function must be called after the upload/streaming read is done. For a
// nonzero generation it holds the path-local shadow lock for the caller, so the
// opened fd cannot observe concurrent same-path shadow mutations while it is
// being streamed to a remote commit.
func (s *ShadowStore) OpenIfGeneration(remotePath string, expectedGen ContentGen) (*os.File, int64, func(), error) {
	if expectedGen == 0 {
		fd, size, err := s.Open(remotePath)
		return fd, size, func() {}, err
	}
	if s == nil {
		return nil, 0, func() {}, fmt.Errorf("nil shadow store")
	}
	pl := s.acquirePathLock(remotePath)
	release := func() {
		s.releasePathLock(remotePath, pl)
	}

	s.mu.RLock()
	if s.writeGen[remotePath] != expectedGen {
		s.mu.RUnlock()
		release()
		return nil, 0, func() {}, fmt.Errorf("%w: shadow %s generation changed", errCommitPayloadStale, remotePath)
	}
	sf, ok := s.files[remotePath]
	if !ok {
		s.mu.RUnlock()
		release()
		return nil, 0, func() {}, fmt.Errorf("%w: shadow %s generation not active", errCommitPayloadStale, remotePath)
	}
	size := sf.size
	sp := s.shadowPath(remotePath)
	s.mu.RUnlock()

	fd, err := os.Open(sp)
	if err != nil {
		release()
		return nil, 0, func() {}, fmt.Errorf("shadow open stream: %w", err)
	}
	return fd, size, release, nil
}

// Size returns the size of a shadow file, or -1 if not found.
func (s *ShadowStore) Size(remotePath string) int64 {
	s.mu.RLock()
	sf, ok := s.files[remotePath]
	var size int64
	if ok {
		size = sf.size
	}
	s.mu.RUnlock()

	if ok {
		return size
	}

	// Check disk.
	sp := s.shadowPath(remotePath)
	fi, err := os.Stat(sp)
	if err != nil {
		return -1
	}
	return fi.Size()
}

// BaseRev returns the base revision of a shadow file, or 0 if not found.
func (s *ShadowStore) BaseRev(remotePath string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if sf, ok := s.files[remotePath]; ok {
		return sf.baseRev
	}
	return 0
}

// Pin increments the reference count for the active shadow at remotePath and
// returns a generation token. The caller must pass this token to Unpin on
// Release. Use after creating a new shadow (e.g. ShadowSpill O_TRUNC).
func (s *ShadowStore) Pin(remotePath string) PinGen {
	// The path lock excludes the writers' rotate+mutate window: a pin
	// taken here either sees the pre-rotation generation (whose fd the
	// rotation then retires immutably) or the post-rotation fresh file —
	// never a check-then-mutate race on the same fd.
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)
	s.mu.Lock()
	defer s.mu.Unlock()
	gen := s.active[remotePath]
	if gen == 0 {
		s.nextGen++
		gen = s.nextGen
		s.active[remotePath] = gen
		if sf, ok := s.files[remotePath]; ok {
			s.genFile[gen] = sf
		}
	}
	s.refs[gen]++
	return gen
}

// PinIfExists atomically checks whether an active shadow file exists for
// the given path (in memory or on disk) and, if so, increments its reference
// count. Returns a generation token and true, or (0, false) if no shadow
// exists. Loading from disk handles post-crash recovery where pending
// shadows are on disk but not yet in the files map.
func (s *ShadowStore) PinIfExists(remotePath string) (PinGen, bool) {
	// Same path-lock exclusion as Pin — see the comment there.
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)
	s.mu.Lock()
	defer s.mu.Unlock()
	sf, ok := s.files[remotePath]
	if !ok {
		// Try loading from disk (e.g. after crash/restart recovery).
		sp := s.shadowPath(remotePath)
		fd, err := os.OpenFile(sp, os.O_RDWR, 0o644)
		if err != nil {
			return 0, false
		}
		fi, err := fd.Stat()
		if err != nil {
			_ = fd.Close()
			return 0, false
		}
		sf = &ShadowFile{fd: fd, size: fi.Size()}
		s.files[remotePath] = sf
	}
	gen := s.active[remotePath]
	if gen == 0 {
		s.nextGen++
		gen = s.nextGen
		s.active[remotePath] = gen
		s.genFile[gen] = sf
	}
	s.refs[gen]++
	return gen, true
}

// discardDiskOnly removes an unverified restart orphan at Open, never on the
// repeated Read path. The path lock excludes a concurrent staging writer.

// hasResident is a memory-only candidate check. It provides no read authority;
// acquisition must still check the revision or pending metadata.

// PinResident atomically checks revision eligibility and pins a resident
// shadow. Misses do no disk I/O and take no path lock, so Read can retry when
// a writer publishes a fresh shadow even without a committed-revision change.
// Rejected images remain available to their staging owner.
func (s *ShadowStore) PinResident(remotePath string, minRevision int64) (PinGen, bool) {
	return s.pinReadable(remotePath, minRevision, 0)
}

// Unpin decrements the reference count for the given generation. If the
// generation was retired (Remove called while pinned) and the count reaches
// zero, the retired fd is closed and the disk file deleted. Generation 0
// is a no-op (handle was never pinned).
func (s *ShadowStore) Unpin(gen PinGen) {
	if gen == 0 {
		return
	}
	s.mu.Lock()
	s.refs[gen]--
	r := s.refs[gen]
	if r <= 0 {
		delete(s.refs, gen)
		r = 0
	}
	rt, isRetired := s.retired[gen]
	if isRetired && r == 0 {
		delete(s.retired, gen)
	}
	s.mu.Unlock()

	if isRetired && r == 0 && rt != nil {
		if rt.cleanupDone != nil {
			<-rt.cleanupDone
		}
		_ = rt.fd.Close()
		_ = os.Remove(rt.diskPath)
		if !rt.debited {
			// A rotation-retired file was never debited (the Remove paths
			// debit at retire time via debited=true); its bytes were
			// pending the whole time the pinned reader held them.
			s.pendingBytes.Add(-rt.size)
		}
	}
}

// Remove removes a shadow file from memory and disk. If the path has active
// pins, the shadow is "retired" — removed from the active files map so new
// writers get a fresh shadow. The fd stays alive until the last Unpin for
// in-flight reads, but future read-source checks reject this invalidated pin.
// Use retireSnapshot only when an old inode/WAL generation must stay readable.
//
// The per-path lock is held across map removal AND disk cleanup so a
// concurrent same-path write cannot open/reuse the shared disk path in
// between.
func (s *ShadowStore) Remove(remotePath string) {
	s.remove(remotePath, 0, shadowRetiredInvalidated)
}

// retireSnapshot explicitly preserves read pins across a WAL reset or unlink.
// Ordinary commit cleanup must use Remove/RemoveIfGeneration instead.

// RemoveIfGeneration removes the shadow file for remotePath only if its current
// content generation matches expectedGen, and does so atomically: the
// generation check and the map deletions/retirement run under a single s.mu
// hold so a concurrent same-path WriteFull/WriteAt/Ensure cannot bump writeGen
// between the check and the actual removal. Returns true only if the entry was
// removed. This prevents a stale upload from removing a fresher shadow that
// was written while the old upload was in flight.
//
// The per-path lock is additionally held across the disk cleanup (retire
// rename or immediate remove), closing the window where a replacement write
// could create its new shadow at the shared disk path after the in-memory
// check but before the stale cleanup removed/renamed it.
func (s *ShadowStore) RemoveIfGeneration(remotePath string, expectedGen ContentGen) bool {
	return s.remove(remotePath, expectedGen, shadowRetiredInvalidated)
}

// RemoveIfGenerationDurable removes the shadow and makes the removal durable
// before returning: the unlink (or the retire rename) is followed by a
// directory sync. A caller whose crash-recovery reasoning depends on the shadow
// staying gone — a commit marker that could not be fsynced — must use this
// instead of RemoveIfGeneration, whose cleanup discards its errors and never
// syncs the directory.
//
// removed reports whether this call removed the expected generation; err is
// non-nil when the removal happened but could not be made durable.
func (s *ShadowStore) RemoveIfGenerationDurable(remotePath string, expectedGen ContentGen) (removed bool, err error) {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)
	s.mu.Lock()
	cleanup, ok := s.removeCoreLocked(remotePath, expectedGen, shadowRetiredInvalidated)
	s.mu.Unlock()
	if !ok {
		return false, nil
	}
	// The unlink/retire verdict comes back under the path lock the removal
	// took: checking for the file afterwards would race a concurrent spill that
	// legitimately created a fresher shadow.
	removedOnDisk, rerr := s.runRemoveCleanupChecked(cleanup)
	if rerr != nil {
		return true, fmt.Errorf("remove shadow %s: %w", remotePath, rerr)
	}
	if !removedOnDisk {
		// Nothing was on disk: a clean path (or a wbCache-only staged image)
		// must not pay a shadow-directory fsync.
		return true, nil
	}
	if derr := fsyncDir(s.dir); derr != nil {
		return true, fmt.Errorf("shadow dir sync after removing %s: %w", remotePath, derr)
	}
	return true, nil
}

// ActiveGeneration returns the current content generation for remotePath, or 0
// if no shadow exists. Bumped on every mutating write (WriteFull/WriteAt/
// Ensure/WriteStream/Truncate) so callers can snapshot it before an upload and
// verify the shadow has not been overwritten by a concurrent same-path write.
func (s *ShadowStore) ActiveGeneration(remotePath string) ContentGen {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeGen[remotePath]
}

// MaxContentGeneration returns the highest content generation allocated so far.
func (s *ShadowStore) MaxContentGeneration() ContentGen {
	if s == nil {
		return 0
	}
	return ContentGen(s.nextWriteGen.Load())
}

// EnsureActiveGeneration loads the active shadow for remotePath, including a
// hash-keyed shadow recovered from disk, and returns a nonzero content
// generation for it. Recovered shadows start without memory-only writeGen
// state; CommitQueue must mint one before binding a recovered CommitEntry so
// later uploads and cleanup remain generation-scoped instead of path-wide.
func (s *ShadowStore) EnsureActiveGeneration(remotePath string) ContentGen {
	return s.ensureActiveGeneration(remotePath, 0)
}

// Rename moves a shadow file from oldPath to newPath. If a shadow already
// exists at newPath, it is replaced and its size is subtracted from
// pendingBytes (the replacement shadow's disk file is overwritten by the
// os.Rename).
func (s *ShadowStore) Rename(oldPath, newPath string) bool {
	pla, plb := s.acquireTwoPathLocks(oldPath, newPath)
	defer s.releaseTwoPathLocks(oldPath, newPath, pla, plb)

	s.mu.Lock()

	oldHashKey := "__hash:" + HashPath(oldPath)
	sf, ok := s.files[oldPath]
	if !ok {
		if recovered, rOK := s.files[oldHashKey]; rOK {
			sf = recovered
			delete(s.files, oldHashKey)
			s.files[oldPath] = sf
			ok = true
		}
	} else if staleOldHashSF, rOK := s.files[oldHashKey]; rOK {
		if staleOldHashSF != nil && staleOldHashSF != sf && staleOldHashSF.fd != nil {
			_ = staleOldHashSF.fd.Close()
		}
		delete(s.files, oldHashKey)
	}
	if !ok {
		s.mu.Unlock()
		return false
	}
	if oldPath == newPath {
		s.mu.Unlock()
		return true
	}

	oldSP := s.shadowPath(oldPath)
	newSP := s.shadowPath(newPath)
	if err := os.Rename(oldSP, newSP); err != nil {
		s.mu.Unlock()
		return false
	}

	replacedSF := s.files[newPath]
	newHashKey := "__hash:" + HashPath(newPath)
	if replacedSF == nil {
		if recoveredDst, rOK := s.files[newHashKey]; rOK {
			replacedSF = recoveredDst
			delete(s.files, newHashKey)
		}
	} else if staleHashSF, rOK := s.files[newHashKey]; rOK {
		if staleHashSF != nil && staleHashSF != replacedSF && staleHashSF.fd != nil {
			_ = staleHashSF.fd.Close()
		}
		delete(s.files, newHashKey)
	}
	replacedGen := s.active[newPath]
	replacedSize := s.recoveredSizes[newSP]
	delete(s.recoveredSizes, oldSP)
	delete(s.recoveredSizes, newSP)
	if replacedSF != nil {
		replacedSize = replacedSF.size
		s.resizeWrittenLocked(replacedSF, 0)
	}

	delete(s.files, oldPath)
	s.files[newPath] = sf
	// Transfer content generation to new path so a pending upload snapshot
	// stays valid across rename.
	oldWriteGen := s.writeGen[oldPath]
	if oldWriteGen != 0 {
		s.writeGen[newPath] = oldWriteGen
		delete(s.writeGen, oldPath)
	} else {
		delete(s.writeGen, newPath)
	}
	// Transfer generation mapping to new path.
	oldGen := s.active[oldPath]
	if oldGen != 0 {
		s.active[newPath] = oldGen
		delete(s.active, oldPath)
	} else if replacedGen != 0 {
		delete(s.active, newPath)
	}
	if replacedGen != 0 && replacedGen != oldGen {
		delete(s.genFile, replacedGen)
		if s.refs[replacedGen] > 0 && replacedSF != nil {
			s.retired[replacedGen] = &retiredShadow{
				fd:      replacedSF.fd,
				size:    replacedSF.size,
				reason:  shadowRetiredSnapshot,
				debited: true, // replacedSize was debited above
			}
		} else {
			delete(s.refs, replacedGen)
			if replacedSF != nil {
				_ = replacedSF.fd.Close()
			}
		}
	} else if replacedSF != nil && replacedSF != sf {
		_ = replacedSF.fd.Close()
	}
	s.mu.Unlock()

	// Adjust pendingBytes: the replaced shadow's disk file is gone.
	if replacedSize > 0 {
		s.pendingBytes.Add(-replacedSize)
	}
	return true
}

// Has reports whether a shadow file exists for the path.
// ContentSize reports the current shadow content length for remotePath, if
// the shadow file is known (memory index or on disk). Used by WAL replay to
// detect torn content after un-fsynced staging (issue #964).
func (s *ShadowStore) ContentSize(remotePath string) (int64, bool) {
	s.mu.RLock()
	sf, ok := s.files[remotePath]
	var size int64
	if ok {
		size = sf.size
	}
	s.mu.RUnlock()
	if ok {
		return size, true
	}
	sp := s.shadowPath(remotePath)
	if st, err := os.Stat(sp); err == nil && !st.IsDir() {
		return st.Size(), true
	}
	return 0, false
}

// Has reports whether a shadow payload exists for the path.
func (s *ShadowStore) Has(remotePath string) bool {
	s.mu.RLock()
	_, ok := s.files[remotePath]
	s.mu.RUnlock()
	if ok {
		return true
	}
	// Check disk.
	sp := s.shadowPath(remotePath)
	_, err := os.Stat(sp)
	return err == nil
}

// VerifyRemoved reports an error unless the path's shadow payload is
// CONFIRMED absent: an in-memory entry or a stat-able file means it is
// still present, and a stat failure other than not-exist (EACCES, EIO)
// means its absence cannot be proven. Callers must not treat that latter
// case as a successful removal — a read-only or failing cache filesystem
// can leave the durable shadow behind while rejecting every probe
// (Has alone cannot make the distinction: it returns false for any stat
// error).
func (s *ShadowStore) VerifyRemoved(remotePath string) error {
	if s == nil || remotePath == "" {
		return nil
	}
	s.mu.RLock()
	_, active := s.files[remotePath]
	s.mu.RUnlock()
	if active {
		return fmt.Errorf("shadow for %s is still active", remotePath)
	}
	if _, err := os.Stat(s.shadowPath(remotePath)); err == nil {
		return fmt.Errorf("shadow for %s still exists on disk", remotePath)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("absence of shadow for %s cannot be verified: %w", remotePath, err)
	}
	return nil
}

// Close closes all open shadow file descriptors.
func (s *ShadowStore) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, sf := range s.files {
		_ = sf.fd.Close()
	}
	for _, rt := range s.retired {
		_ = rt.fd.Close()
	}
	s.files = make(map[string]*ShadowFile)
	s.active = make(map[string]PinGen)
	s.genFile = make(map[PinGen]*ShadowFile)
	s.refs = make(map[PinGen]int32)
	s.retired = make(map[PinGen]*retiredShadow)
}

// RecoverFromDisk scans the shadow directory and loads shadow files into memory.
func (s *ShadowStore) RecoverFromDisk() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, e := range entries {
		if !isRegular(e) || filepath.Ext(e.Name()) != ".shadow" {
			continue
		}
		sp := filepath.Join(s.dir, e.Name())
		fi, err := e.Info()
		if err != nil {
			continue
		}
		fd, err := os.OpenFile(sp, os.O_RDWR, 0o644)
		if err != nil {
			// Corrupt shadow file — remove it.
			_ = os.Remove(sp)
			continue
		}
		// We don't know the remote path from the hash filename.
		// Shadow files recovered from disk will be matched via PendingIndex.
		// Store by the hash (filename without extension) temporarily.
		name := strings.TrimSuffix(e.Name(), ".shadow")
		s.files["__hash:"+name] = &ShadowFile{
			fd:   fd,
			size: fi.Size(),
		}
	}
	return nil
}

// establishProvenance records successful initialization or refreshes an
// already-known image after mutation. A partial edit never verifies recovered
// bytes, and an absent revision never erases a known base on a partial edit.
// The caller holds the store mutex.
func (sf *ShadowFile) establishProvenance(baseRev int64, coversWholeImage bool) {
	if !coversWholeImage && (baseRev == 0 || (sf.baseRev == 0 && !sf.localNew)) {
		return
	}
	sf.baseRev = baseRev
	sf.localNew = baseRev == 0
}

// readableAtRevision applies to reads without pending metadata. Revision zero
// is readable only for explicitly initialized local new-file staging with no
// known remote commit; loading recovered bytes never provides that authority.
func (sf *ShadowFile) readableAtRevision(minRevision int64) bool {
	return sf != nil && (sf.baseRev >= max(1, minRevision) ||
		(sf.localNew && sf.baseRev == 0 && minRevision == 0))
}

func (sf *ShadowFile) readableWithPending(minRevision int64, pendingGeneration ContentGen) bool {
	return sf != nil && ((pendingGeneration != 0 && sf.contentGen == pendingGeneration) || sf.readableAtRevision(minRevision))
}

// canReadGeneration checks resident content authority and explicit snapshot
// lifetime. Pending metadata never validates a different or retired image.

func (s *ShadowStore) acquirePathLock(remotePath string) *shadowPathLock {
	s.mu.Lock()
	pl, ok := s.pathLocks[remotePath]
	if !ok {
		pl = &shadowPathLock{}
		s.pathLocks[remotePath] = pl
	}
	pl.waiters++
	s.mu.Unlock()

	pl.mu.Lock()
	return pl
}

func (s *ShadowStore) releasePathLock(remotePath string, pl *shadowPathLock) {
	s.mu.Lock()
	pl.waiters--
	if pl.waiters == 0 {
		delete(s.pathLocks, remotePath)
	}
	s.mu.Unlock()
	pl.mu.Unlock()
}

// acquireTwoPathLocks locks both paths in a stable (lexicographic) order so
// Rename cannot deadlock against a concurrent opposite-direction Rename.
// The returned locks correspond to the SORTED names: pla protects first,
// plb protects second.
func (s *ShadowStore) acquireTwoPathLocks(a, b string) (pla, plb *shadowPathLock) {
	if a == b {
		pla = s.acquirePathLock(a)
		return pla, nil
	}
	first, second := a, b
	if second < first {
		first, second = second, first
	}
	pla = s.acquirePathLock(first)
	plb = s.acquirePathLock(second)
	return pla, plb
}

func (s *ShadowStore) releaseTwoPathLocks(a, b string, pla, plb *shadowPathLock) {
	// Release against the same SORTED names used by acquireTwoPathLocks:
	// pla protects the lexicographically smaller path, plb the larger one.
	// Releasing against the original unsorted names crosses the lock/path
	// pairing for reverse-ordered renames and can delete a live lock's map
	// entry, splitting one path into two mutexes.
	first, second := a, b
	if second < first {
		first, second = second, first
	}
	if plb != nil {
		s.releasePathLock(second, plb)
	}
	s.releasePathLock(first, pla)
}

// shadowPath returns the filesystem path for a shadow file.
func (s *ShadowStore) shadowPath(remotePath string) string {
	return filepath.Join(s.dir, HashPath(remotePath)+".shadow")
}

// checkByteQuota checks the byte quota only (cheap, no syscall).
// Note: this is a best-effort soft limit. The check is not serialized with
// quotaBytes.Add, so concurrent writers on different paths may both
// pass the check and then both Add, briefly exceeding the quota. This is
// acceptable because the quota is a safety margin, not a hard guarantee,
// and concurrent writes may overshoot it.
func (s *ShadowStore) checkByteQuota(requiredBytes int64) error {
	if s.writeCacheMaxBytes > 0 && requiredBytes > 0 {
		currentPending := s.quotaBytes.Load()
		if requiredBytes > s.writeCacheMaxBytes-currentPending {
			safeLogPrintf("write-back quota rejected: cache_dir=%s runtime_written_bytes=%d required_bytes=%d quota_bytes=%d reason=byte_quota_exceeded",
				s.dir, currentPending, requiredBytes, s.writeCacheMaxBytes)
			return syscall.ENOSPC
		}
	}
	return nil
}

// checkFreeRatio checks the free-space ratio (requires Statfs syscall).
// Also caches the Statfs values for use by checkFreeRatioThrottled.
func (s *ShadowStore) checkFreeRatio(requiredBytes int64) error {
	if s.writeCacheFreeRatio > 0 {
		var stat syscall.Statfs_t
		if err := syscall.Statfs(s.dir, &stat); err == nil {
			totalBytes := int64(stat.Blocks) * int64(stat.Bsize)
			freeBytes := int64(stat.Bavail) * int64(stat.Bsize)
			s.cachedFreeBytes.Store(freeBytes)
			s.cachedTotalBytes.Store(totalBytes)
			return s.evalFreeRatio(freeBytes, totalBytes, requiredBytes)
		}
		// If Statfs fails, allow the write (cannot check).
	}
	return nil
}

// evalFreeRatio evaluates the free-ratio check against given capacity values.
func (s *ShadowStore) evalFreeRatio(freeBytes, totalBytes, requiredBytes int64) error {
	freeAfterWrite := freeBytes - requiredBytes
	if totalBytes > 0 {
		ratioAfterWrite := float64(freeAfterWrite) / float64(totalBytes)
		if ratioAfterWrite < s.writeCacheFreeRatio {
			safeLogPrintf("write-back quota rejected: cache_dir=%s free_bytes=%d required_bytes=%d free_ratio=%.4f threshold=%.4f reason=free_ratio_exceeded",
				s.dir, freeBytes, requiredBytes, ratioAfterWrite, s.writeCacheFreeRatio)
			return syscall.ENOSPC
		}
	}
	return nil
}

// checkQuotaForDelta checks growth in runtime written coverage. For writes
// whose temporary disk usage differs, check the free-space guard separately.
func (s *ShadowStore) checkQuotaForDelta(delta int64) error {
	if delta > 0 {
		if err := s.checkByteQuota(delta); err != nil {
			return err
		}
		return s.checkFreeRatio(delta)
	}
	return nil
}

func (s *ShadowStore) ensureShadowFile(remotePath string) (*ShadowFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if sf, ok := s.files[remotePath]; ok {
		// Do not update baseRev here — callers update it in their
		// success path after the write and quota check pass.
		return sf, nil
	}

	sp := s.shadowPath(remotePath)
	fd, err := os.OpenFile(sp, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("shadow open: %w", err)
	}
	fi, err := fd.Stat()
	if err != nil {
		_ = fd.Close()
		return nil, fmt.Errorf("shadow stat: %w", err)
	}
	sf := &ShadowFile{
		fd:   fd,
		size: fi.Size(),
	}
	s.files[remotePath] = sf
	delete(s.recoveredSizes, sp)
	// New shadow file — assign a content generation so callers can snapshot it
	// before an upload and detect concurrent overwrites.
	s.bumpWriteGenLocked(remotePath)
	return sf, nil
}

// quotaCopy copies from r to dst, checking both byte quota and free-ratio
// incrementally. During streaming the old shadow file still exists on disk
// alongside the growing temp file, so peak disk usage is oldSize + tempSize.
// The byte quota charges the replacement's net coverage; the free-space guard
// includes the full temporary file alongside the old shadow.
// The byte quota check runs on every chunk (cheap atomic load). The
// free-ratio check is throttled via checkFreeRatioThrottled (Statfs cached
// for diskCheckInterval, re-evaluated against current requiredBytes).
func (s *ShadowStore) quotaCopy(dst io.Writer, r io.Reader, oldWritten int64) (int64, error) {
	buf := make([]byte, quotaCopyBufSize)
	var written int64
	for {
		nr, readErr := r.Read(buf)
		if nr > 0 {
			// Preserve disk protection for the temporary copy while charging
			// only the net increase of the eventual active shadow.
			tmpSize := written + int64(nr)
			if tmpSize > 0 {
				if err := s.checkByteQuota(tmpSize - oldWritten); err != nil {
					return written, err
				}
				if err := s.checkFreeRatioThrottled(tmpSize); err != nil {
					return written, err
				}
			}
			nw, writeErr := dst.Write(buf[:nr])
			written += int64(nw)
			if writeErr != nil {
				return written, writeErr
			}
			if nw != nr {
				return written, io.ErrShortWrite
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				return written, nil
			}
			return written, readErr
		}
	}
}

// checkFreeRatioThrottled checks the free-ratio guard using cached Statfs
// values. Within the throttle window, re-evaluates the ratio using the
// cached free/total bytes against the current requiredBytes so that
// increasing write sizes are correctly bounded without a fresh Statfs.
// Outside the window, performs a fresh Statfs and caches the result.
func (s *ShadowStore) checkFreeRatioThrottled(requiredBytes int64) error {
	if s.writeCacheFreeRatio <= 0 {
		return nil
	}
	now := time.Now().UnixNano()
	last := s.lastDiskCheck.Load()
	if now-last < int64(diskCheckInterval) {
		// Within throttle window: re-evaluate with cached capacity.
		freeBytes := s.cachedFreeBytes.Load()
		totalBytes := s.cachedTotalBytes.Load()
		if totalBytes > 0 {
			return s.evalFreeRatio(freeBytes, totalBytes, requiredBytes)
		}
		// No cached values yet — allow (first call will populate).
		return nil
	}
	if s.lastDiskCheck.CompareAndSwap(last, now) {
		return s.checkFreeRatio(requiredBytes)
	}
	// CAS loser: use cached capacity values.
	freeBytes := s.cachedFreeBytes.Load()
	totalBytes := s.cachedTotalBytes.Load()
	if totalBytes > 0 {
		return s.evalFreeRatio(freeBytes, totalBytes, requiredBytes)
	}
	return nil
}

func (s *ShadowStore) pinReadable(remotePath string, minRevision int64, pendingGeneration ContentGen) (PinGen, bool) {
	if s == nil {
		return 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sf := s.files[remotePath]
	if !sf.readableWithPending(minRevision, pendingGeneration) {
		return 0, false
	}
	gen := s.active[remotePath]
	if gen == 0 {
		s.nextGen++
		gen = s.nextGen
		s.active[remotePath] = gen
		s.genFile[gen] = sf
	}
	s.refs[gen]++
	return gen, true
}

// removeCoreLocked performs all in-memory map removal for remotePath under
// s.mu and returns the disk cleanup to run after unlocking. If expectedGen is
// nonzero, the removal is skipped (returns false) when the current writeGen
// does not match. This makes the generation check + retirement/removal atomic
// so a concurrent same-path write cannot bump writeGen between the check and
// the actual map deletions.
func (s *ShadowStore) removeCoreLocked(remotePath string, expectedGen ContentGen, reason shadowRetirementReason) (shadowRemoveCleanup, bool) {
	if expectedGen != 0 && s.writeGen[remotePath] != expectedGen {
		return shadowRemoveCleanup{}, false
	}

	var cleanup shadowRemoveCleanup
	diskPath := s.shadowPath(remotePath)
	cleanup.removedSize = s.recoveredSizes[diskPath]
	delete(s.recoveredSizes, diskPath)

	hashKey := "__hash:" + HashPath(remotePath)
	if _, ok := s.files[remotePath]; !ok {
		if recovered, rOK := s.files[hashKey]; rOK {
			delete(s.files, hashKey)
			s.files[remotePath] = recovered
		}
	} else if staleHashSF, rOK := s.files[hashKey]; rOK {
		if staleHashSF != nil && staleHashSF != s.files[remotePath] && staleHashSF.fd != nil {
			_ = staleHashSF.fd.Close()
		}
		delete(s.files, hashKey)
	}

	gen := s.active[remotePath]
	if gen != 0 && s.refs[gen] > 0 {
		// Retire: remove from active maps, keep fd alive for pinned readers.
		sf := s.files[remotePath]
		delete(s.files, remotePath)
		delete(s.active, remotePath)
		delete(s.genFile, gen)
		delete(s.writeGen, remotePath)
		// Rename disk file so Has() / ensureShadowFile don't see stale data.
		// If rename fails, delete the original to avoid new writers reusing
		// stale content via O_CREATE|O_RDWR. The retired fd remains valid
		// (unix: open fd survives unlink).
		retiredPath := fmt.Sprintf("%s.retired.%d", diskPath, gen)
		cleanup.retire = true
		cleanup.srcDiskPath = diskPath
		cleanup.retiredPath = retiredPath
		if sf != nil {
			cleanup.removedSize = sf.size
			s.resizeWrittenLocked(sf, 0)
			retired := &retiredShadow{
				fd:          sf.fd,
				diskPath:    retiredPath,
				size:        sf.size,
				cleanupDone: make(chan struct{}),
				reason:      reason,
				debited:     true, // runRemoveCleanup debits removedSize
			}
			s.retired[gen] = retired
			cleanup.retired = retired
		}
		return cleanup, true
	}

	// No active pins — remove immediately.
	if gen != 0 {
		delete(s.active, remotePath)
		delete(s.genFile, gen)
		delete(s.refs, gen)
	}
	delete(s.writeGen, remotePath)
	if sf, ok := s.files[remotePath]; ok {
		cleanup.removedSize = sf.size
		s.resizeWrittenLocked(sf, 0)
		_ = sf.fd.Close()
		delete(s.files, remotePath)
	}
	cleanup.immediatePath = diskPath
	return cleanup, true
}

// runRemoveCleanup performs the disk cleanup returned by removeCoreLocked and
// accounts the pendingBytes delta. Must be called after releasing s.mu.
// rotatePinnedIfNeeded replaces a pinned active file with a private copy the
// caller may mutate. A pin token identifies the file descriptor, not an
// immutable content version, so an in-place mutation (WriteFull's
// truncate+rewrite, WriteAt, Truncate) would silently change what pinned
// readers observe. The rotation is a complete, all-or-nothing primitive:
//
//   - the replacement COPIES the current image, so partial-update callers
//     (WriteAt, Truncate) keep the untouched bytes around their mutation;
//   - every failure (open, copy, rename) leaves the old file, its
//     generation, and the pending-byte counter exactly as they were — the
//     caller's write fails instead of tearing a durable pending image;
//   - the swap happens under s.mu with the caller holding the path lock,
//     and Pin/PinIfExists take the same path lock, so no pin can be
//     acquired between the pinned-check and the mutation;
//   - the retired original keeps its fd readable through ReadAtGen until
//     the last Unpin, which also debits its pending bytes (they were
//     pending the whole time — rotation only superseded the writer's
//     view, the pinned reader's copy is still work in flight).
//
// Callers must have passed their quota checks BEFORE rotating: a rejected
// write then leaves the acknowledged image fully intact.
// rotatePrePublishHook is a test-only seam at the copy-window exit: the
// window between the initial refs snapshot and the publication below is
// exactly where a racing last-Unpin lands, and tests interleave there
// deterministically through it. Nil in production.
var rotatePrePublishHook func()

func (s *ShadowStore) rotatePinnedIfNeeded(remotePath string) error {
	// Snapshot the pinned state under s.mu, including the written-coverage
	// charge (it transfers to the copy so the byte quota neither leaks the
	// old charge nor double-charges the replacement).
	s.mu.Lock()
	gen := s.active[remotePath]
	if gen == 0 || s.refs[gen] <= 0 {
		s.mu.Unlock()
		return nil
	}
	old, ok := s.files[remotePath]
	if !ok || old == nil {
		s.mu.Unlock()
		return nil
	}
	oldSize := old.size
	oldFD := old.fd
	oldWritten := old.written.clone()
	oldWrittenBytes := old.writtenBytes
	s.mu.Unlock()

	// The copy duplicates the image's ACTUAL data: the disk guard and the
	// copy both use the filesystem's own data extents (SEEK_DATA/
	// SEEK_HOLE) — not the logical size, and not this process's written-
	// coverage map. Reserving the logical size would reject valid
	// low-allocation updates on sparse files; trusting the coverage map
	// would zero ranges a recovered file actually holds (its content
	// extends beyond anything the current process wrote). Filesystems
	// without extent seeking reserve the full size (dense fallback).
	if oldSize > 0 {
		guardBytes := oldSize
		if data, dense, err := shadowDataExtents(oldFD, oldSize); err == nil {
			if !dense {
				guardBytes = data
			}
		}
		if guardBytes > 0 {
			if err := s.checkFreeRatio(guardBytes); err != nil {
				return fmt.Errorf("shadow rotate %s: %w", remotePath, err)
			}
		}
	}

	// Copy the current image to a private disk file. Nothing observable
	// changes until the publication below succeeds.
	diskPath := s.shadowPath(remotePath)
	tmpPath := fmt.Sprintf("%s.cow.%d", diskPath, gen)
	if err := copyShadowFile(tmpPath, oldFD, oldSize); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("shadow rotate %s: %w", remotePath, err)
	}
	retiredPath := fmt.Sprintf("%s.retired.%d", diskPath, gen)
	if err := os.Rename(diskPath, retiredPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("shadow rotate %s: retire rename: %w", remotePath, err)
	}
	if err := os.Rename(tmpPath, diskPath); err != nil {
		// Canonical no longer exists here — a plain rename restores it.
		_ = os.Rename(retiredPath, diskPath)
		_ = os.Remove(tmpPath)
		return fmt.Errorf("shadow rotate %s: promote rename: %w", remotePath, err)
	}
	if rotatePrePublishHook != nil {
		rotatePrePublishHook()
	}
	nfd, err := os.OpenFile(diskPath, os.O_RDWR, 0o644)
	if err != nil {
		// The copy sits at the canonical path; rename(2) over it ATOMICALLY
		// replaces it with the retired original. A remove-then-rename here
		// would delete the restored original instead (the prior bug).
		if rerr := os.Rename(retiredPath, diskPath); rerr != nil {
			return fmt.Errorf("shadow rotate %s: reopen: %w (restore failed: %v)", remotePath, err, rerr)
		}
		return fmt.Errorf("shadow rotate %s: reopen: %w", remotePath, err)
	}
	sf := &ShadowFile{fd: nfd, size: oldSize}

	s.mu.Lock()
	// Publication re-checks the reference count: a reader whose LAST Unpin
	// ran during the copy window has already dropped refs[gen] to zero and
	// found no retired entry to clean — nobody would ever Unpin again. That
	// case cleans up inline below (no retired entry, no pending-byte add);
	// the copy becomes the only image.
	refsAlive := s.refs[gen] > 0
	// Transfer the written-coverage charge: the copy carries the same
	// coverage as the original, and the retired original keeps none — the
	// byte-quota total is unchanged, so the caller's post-rotation delta
	// math matches the un-rotated behavior exactly.
	old.written = shadowWrittenRanges{}
	old.writtenBytes = 0
	sf.written = oldWritten
	sf.writtenBytes = oldWrittenBytes
	s.files[remotePath] = sf
	delete(s.active, remotePath)
	delete(s.genFile, gen)
	delete(s.writeGen, remotePath)
	if refsAlive {
		rt := &retiredShadow{
			fd:          oldFD,
			diskPath:    retiredPath,
			size:        oldSize,
			cleanupDone: make(chan struct{}),
			reason:      shadowRetiredSnapshot,
		}
		// The retire work (both renames) already happened synchronously —
		// release the final-Unpin waiter immediately.
		close(rt.cleanupDone)
		s.retired[gen] = rt
		// The copy is a NEW logical pending image (the old image's bytes
		// stay counted until the retired copy's final Unpin debits them):
		// the counter briefly holds both, exactly like any two-image
		// overlap.
		s.pendingBytes.Add(oldSize)
	} else {
		// No reader remains (the last Unpin raced the copy window): clean
		// the retired original up inline — nobody will ever Unpin it. The
		// fd close and disk remove happen after the unlock, mirroring
		// Unpin's own ordering.
		s.mu.Unlock()
		_ = oldFD.Close()
		_ = os.Remove(retiredPath)
		return nil
	}
	s.mu.Unlock()
	return nil
}

// copyShadowFile reproduces the source image at dst, walking the
// filesystem's data extents (SEEK_DATA/SEEK_HOLE) and reproducing them —
// holes stay holes, and a recovered file's full content (beyond anything
// the current process wrote) is preserved: the extent walk is the
// filesystem's own content map, complete regardless of process coverage
// tracking. Filesystems without extent seeking get a dense copy; the
// caller reserved the full size for exactly that fallback.
func copyShadowFile(dst string, src *os.File, size int64) error {
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()
	if size == 0 {
		return nil
	}
	if err := out.Truncate(size); err != nil {
		return err
	}
	if err := copyFileExtents(out, src, size); err != nil {
		if err == errExtentSeekUnsupported {
			return copyFileDense(out, src, size)
		}
		return err
	}
	return nil
}

// errExtentSeekUnsupported reports that SEEK_DATA/SEEK_HOLE are unusable on
// this file/filesystem; callers fall back to a dense copy.
var errExtentSeekUnsupported = errors.New("extent seeking unsupported")

// copyFileExtents copies each data extent [data, hole) reported by the
// filesystem, leaving the gaps as holes in dst.
func copyFileExtents(out *os.File, src *os.File, size int64) error {
	conn, err := src.SyscallConn()
	if err != nil {
		return errExtentSeekUnsupported
	}
	var seekErr error
	_ = conn.Control(func(fd uintptr) {
		seekErr = copyFileExtentsFD(out, int(fd), size)
	})
	return seekErr
}

func copyFileExtentsFD(out *os.File, fd int, size int64) error {
	buf := make([]byte, 64<<10)
	off := int64(0)
	for off < size {
		data, err := unix.Seek(fd, off, unix.SEEK_DATA)
		if err != nil {
			if err == unix.ENXIO {
				return nil // the rest is a hole
			}
			return extentSeekFallback(err)
		}
		hole, err := unix.Seek(fd, data, unix.SEEK_HOLE)
		if err != nil {
			if err == unix.ENXIO {
				hole = size
			} else {
				return extentSeekFallback(err)
			}
		}
		if hole > size {
			hole = size
		}
		for at := data; at < hole; at += int64(len(buf)) {
			end := at + int64(len(buf))
			if end > hole {
				end = hole
			}
			chunk := buf[:end-at]
			if err := preadFull(fd, chunk, at); err != nil {
				return err
			}
			if _, err := out.WriteAt(chunk, at); err != nil {
				return err
			}
		}
		off = hole
	}
	return nil
}

func extentSeekFallback(err error) error {
	if err == unix.ENOSYS || err == unix.EINVAL || err == unix.ENOTTY {
		return errExtentSeekUnsupported
	}
	return err
}

// preadFull fills dst completely from fd at off. pread(2) may legitimately
// return fewer bytes than requested with a nil error — the raw syscall
// wrapper forwards that — so a short read is retried until the buffer is
// full; EOF inside a range the caller knows holds data is a torn image, an
// error, never a silent zero-fill of the remainder.
func preadFull(fd int, dst []byte, off int64) error {
	for len(dst) > 0 {
		n, err := unix.Pread(fd, dst, off)
		if n > 0 {
			dst = dst[n:]
			off += int64(n)
		}
		if err != nil {
			if err == syscall.EINTR {
				continue
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

// copyFileDense is the whole-image fallback for filesystems without extent
// seeking.
func copyFileDense(out *os.File, src *os.File, size int64) error {
	buf := make([]byte, 64<<10)
	for off := int64(0); off < size; off += int64(len(buf)) {
		end := off + int64(len(buf))
		if end > size {
			end = size
		}
		chunk := buf[:end-off]
		if _, err := src.ReadAt(chunk, off); err != nil {
			return err
		}
		if _, err := out.WriteAt(chunk, off); err != nil {
			return err
		}
	}
	return nil
}

// shadowDataExtents reports the image's real data bytes; dense=true means
// extent seeking is unavailable and the whole size should be reserved.
func shadowDataExtents(src *os.File, size int64) (dataBytes int64, dense bool, err error) {
	conn, err := src.SyscallConn()
	if err != nil {
		return 0, true, nil
	}
	var total int64
	var seekErr error
	_ = conn.Control(func(fd uintptr) {
		seekErr = shadowDataExtentsFD(int(fd), size, &total)
	})
	if seekErr == errExtentSeekUnsupported {
		return 0, true, nil
	}
	if seekErr != nil {
		return 0, false, seekErr
	}
	return total, false, nil
}

func shadowDataExtentsFD(fd int, size int64, total *int64) error {
	off := int64(0)
	for off < size {
		data, e := unix.Seek(fd, off, unix.SEEK_DATA)
		if e != nil {
			if e == unix.ENXIO {
				return nil // the rest is a hole
			}
			return extentSeekFallback(e)
		}
		hole, e := unix.Seek(fd, data, unix.SEEK_HOLE)
		if e != nil && e != unix.ENXIO {
			return extentSeekFallback(e)
		}
		if e == unix.ENXIO || hole > size {
			hole = size
		}
		*total += hole - data
		off = hole
	}
	return nil
}

func (s *ShadowStore) runRemoveCleanup(cleanup shadowRemoveCleanup) {
	// The legacy callers only need the bookkeeping; the on-disk verdict is
	// discarded here by design (Remove/RemoveIfGeneration are best effort).
	_, _ = s.runRemoveCleanupChecked(cleanup)
}

// runRemoveCleanupChecked is runRemoveCleanup with the on-disk verdict: it
// reports why the bytes may still be there, for callers whose crash reasoning
// depends on the removal actually having happened.
func (s *ShadowStore) runRemoveCleanupChecked(cleanup shadowRemoveCleanup) (removedOnDisk bool, err error) {
	if cleanup.removedSize > 0 {
		s.pendingBytes.Add(-cleanup.removedSize)
	}
	if cleanup.retire {
		if rerr := os.Rename(cleanup.srcDiskPath, cleanup.retiredPath); rerr != nil {
			if rmErr := os.Remove(cleanup.srcDiskPath); rmErr != nil {
				if cleanup.retired != nil {
					close(cleanup.retired.cleanupDone)
				}
				if errors.Is(rmErr, os.ErrNotExist) {
					return false, nil
				}
				return false, rmErr
			}
			removedOnDisk = true
		} else {
			removedOnDisk = true
		}
		if cleanup.retired != nil {
			close(cleanup.retired.cleanupDone)
		}
		return removedOnDisk, nil
	}
	if cleanup.immediatePath != "" {
		if rerr := os.Remove(cleanup.immediatePath); rerr != nil {
			if errors.Is(rerr, os.ErrNotExist) {
				return false, nil
			}
			return false, rerr
		}
		return true, nil
	}
	return false, nil
}

func (s *ShadowStore) remove(remotePath string, expectedGen ContentGen, reason shadowRetirementReason) bool {
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)
	s.mu.Lock()
	cleanup, ok := s.removeCoreLocked(remotePath, expectedGen, reason)
	s.mu.Unlock()
	if ok {
		s.runRemoveCleanup(cleanup)
	}
	return ok
}

func (s *ShadowStore) ensureActiveGeneration(remotePath string, minSize int64) ContentGen {
	if s == nil || remotePath == "" {
		return 0
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	s.mu.Lock()
	defer s.mu.Unlock()

	sf, ok := s.files[remotePath]
	if !ok {
		hashKey := "__hash:" + HashPath(remotePath)
		if recovered, recoveredOK := s.files[hashKey]; recoveredOK {
			sf = recovered
			delete(s.files, hashKey)
			s.files[remotePath] = sf
		} else {
			fd, err := os.OpenFile(s.shadowPath(remotePath), os.O_RDWR, 0o644)
			if err != nil {
				return 0
			}
			fi, err := fd.Stat()
			if err != nil {
				_ = fd.Close()
				return 0
			}
			sf = &ShadowFile{fd: fd, size: fi.Size()}
			s.files[remotePath] = sf
		}
	}
	if sf == nil || sf.size < minSize {
		return 0
	}
	if gen := s.writeGen[remotePath]; gen != 0 {
		return gen
	}
	// Minting a token does not verify recovered bytes. Their authority stays
	// in pending metadata; do not turn them into a revision-verified cache.
	return s.bumpWriteGenLocked(remotePath)
}

// bumpWriteGenLocked increments the content generation for remotePath. Called
// under s.mu on every mutating write so ActiveGeneration reflects the latest
// write. Returns the new generation.
func (s *ShadowStore) bumpWriteGenLocked(remotePath string) ContentGen {
	g := s.nextWriteGen.Add(1)
	s.writeGen[remotePath] = ContentGen(g)
	if sf := s.files[remotePath]; sf != nil {
		sf.contentGen = ContentGen(g)
	}
	return ContentGen(g)
}

func (s *ShadowStore) shadowTransferBackupPath(remotePath string) string {
	return s.shadowPath(remotePath) + ".unlinkbak"
}

// BackupForTransfer stashes remotePath's active shadow under a non-.shadow
// backup file (<hash>.shadow.unlinkbak) and removes remotePath from active
// accounting so MovePayloadReversible can reversibly replace a live destination
// without leaving orphan .shadow bytes in PendingBytes() across crashes.
func (s *ShadowStore) BackupForTransfer(remotePath string) (bool, error) {
	if s == nil || remotePath == "" {
		return false, nil
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	s.mu.Lock()
	sf, ok := s.files[remotePath]
	if !ok {
		hashKey := "__hash:" + HashPath(remotePath)
		if recovered, recoveredOK := s.files[hashKey]; recoveredOK {
			sf = recovered
			delete(s.files, hashKey)
			s.files[remotePath] = sf
			ok = true
		} else {
			fd, err := os.OpenFile(s.shadowPath(remotePath), os.O_RDWR, 0o644)
			if err != nil {
				s.mu.Unlock()
				if errors.Is(err, os.ErrNotExist) {
					return false, nil
				}
				return false, err
			}
			fi, serr := fd.Stat()
			if serr != nil {
				_ = fd.Close()
				s.mu.Unlock()
				return false, serr
			}
			sf = &ShadowFile{fd: fd, size: fi.Size()}
			s.files[remotePath] = sf
			ok = true
		}
	}
	if !ok || sf == nil {
		s.mu.Unlock()
		return false, nil
	}
	diskPath := s.shadowPath(remotePath)
	backupPath := s.shadowTransferBackupPath(remotePath)
	_ = os.Remove(backupPath)

	gen := s.active[remotePath]
	if gen != 0 && s.refs[gen] > 0 {
		oldFD := sf.fd
		oldSize := sf.size
		s.mu.Unlock()
		if err := copyShadowFile(backupPath, oldFD, oldSize); err != nil {
			_ = os.Remove(backupPath)
			return false, err
		}
		s.mu.Lock()
		cleanup, removed := s.removeCoreLocked(remotePath, 0, shadowRetiredSnapshot)
		s.mu.Unlock()
		if removed {
			if _, rerr := s.runRemoveCleanupChecked(cleanup); rerr != nil {
				_ = os.Remove(backupPath)
				return false, rerr
			}
		}
		return true, nil
	}

	if err := os.Rename(diskPath, backupPath); err != nil {
		s.mu.Unlock()
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	removedSize := sf.size
	if rec, hadRec := s.recoveredSizes[diskPath]; hadRec && removedSize == 0 {
		removedSize = rec
	}
	delete(s.recoveredSizes, diskPath)
	s.resizeWrittenLocked(sf, 0)
	_ = sf.fd.Close()
	delete(s.files, remotePath)
	if gen != 0 {
		delete(s.active, remotePath)
		delete(s.genFile, gen)
		delete(s.refs, gen)
	}
	delete(s.writeGen, remotePath)
	s.mu.Unlock()

	if removedSize > 0 {
		s.pendingBytes.Add(-removedSize)
	}
	return true, nil
}

// RestoreTransferBackup restores <hash>.shadow.unlinkbak back to <hash>.shadow
// when remotePath has no active shadow payload.
func (s *ShadowStore) RestoreTransferBackup(remotePath string) error {
	if s == nil || remotePath == "" {
		return nil
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	diskPath := s.shadowPath(remotePath)
	backupPath := s.shadowTransferBackupPath(remotePath)
	if err := os.Rename(backupPath, diskPath); err != nil {
		return err
	}
	fd, err := os.OpenFile(diskPath, os.O_RDWR, 0o644)
	if err != nil {
		_ = os.Rename(diskPath, backupPath)
		return err
	}
	fi, serr := fd.Stat()
	if serr != nil {
		_ = fd.Close()
		_ = os.Rename(diskPath, backupPath)
		return serr
	}

	s.mu.Lock()
	if old, ok := s.files[remotePath]; ok && old != nil {
		s.resizeWrittenLocked(old, 0)
		_ = old.fd.Close()
	}
	delete(s.recoveredSizes, diskPath)
	s.files[remotePath] = &ShadowFile{fd: fd, size: fi.Size()}
	s.bumpWriteGenLocked(remotePath)
	s.mu.Unlock()

	if fi.Size() > 0 {
		s.pendingBytes.Add(fi.Size())
	}
	return nil
}

// DiscardTransferBackup removes any stashed <hash>.shadow.unlinkbak for remotePath.
func (s *ShadowStore) DiscardTransferBackup(remotePath string) {
	if s == nil || remotePath == "" {
		return
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)
	_ = os.Remove(s.shadowTransferBackupPath(remotePath))
}

// AdoptRecoveredPath registers <dir>/<hash>.shadow directly under remotePath,
// migrating or closing any "__hash:"+hash placeholder loaded by RecoverFromDisk
// before PendingIndex reconciled a mid-transfer .unlinkbak backup.
func (s *ShadowStore) AdoptRecoveredPath(remotePath string) error {
	if s == nil || remotePath == "" {
		return nil
	}
	pl := s.acquirePathLock(remotePath)
	defer s.releasePathLock(remotePath, pl)

	sp := s.shadowPath(remotePath)
	hashKey := "__hash:" + HashPath(remotePath)

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, exists := s.files[remotePath]; exists && existing != nil {
		if staleHashSF, hOK := s.files[hashKey]; hOK {
			if staleHashSF != nil && staleHashSF != existing && staleHashSF.fd != nil {
				_ = staleHashSF.fd.Close()
			}
			delete(s.files, hashKey)
		}
		delete(s.recoveredSizes, sp)
		return nil
	}
	if recovered, rOK := s.files[hashKey]; rOK && recovered != nil {
		delete(s.files, hashKey)
		s.files[remotePath] = recovered
		delete(s.recoveredSizes, sp)
		return nil
	}
	fd, err := os.OpenFile(sp, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	fi, serr := fd.Stat()
	if serr != nil {
		_ = fd.Close()
		return serr
	}
	s.files[remotePath] = &ShadowFile{fd: fd, size: fi.Size()}
	delete(s.recoveredSizes, sp)
	return nil
}

func isRegular(e os.DirEntry) bool {
	return !e.IsDir()
}
