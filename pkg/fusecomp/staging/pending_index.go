package staging

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

// PendingIndex is an in-memory authoritative index for pending file metadata.
// All metadata reads are served from memory (O(1), no disk I/O, no JSON parse).
// Disk writes happen on Put/Remove/Rename for durability and crash recovery.
//
// Concurrency: mutating operations hold a per-path lock across both the disk
// write and the in-memory publish/removal, so a same-path Put and a
// generation-checked RemoveIfGeneration cannot interleave disk state — e.g. a
// replacement Put's new .meta must never be deleted by a stale owner's
// remove that already passed its generation check in memory.
type PendingIndex struct {
	mu           sync.RWMutex
	items        map[string]*WriteBackMeta // path → metadata
	fences       map[string]CommittedFence // path → landed replay fence (never a pending entry)
	fenceMask    map[string]struct{}       // hashes of fences that could not be read
	fenceLoadMu  sync.Mutex
	fencesLoaded bool
	fencesErr    error
	dir          string // directory for .meta persistence
	nextGen      atomic.Uint64
	pathLocks    map[string]*pendingPathLock
	// journal, when set, is the durable publication channel for new pending
	// entries: one group-committed WAL fsync replaces the per-entry
	// atomicWrite (tmp fsync + dir fsync). Callers must have made the entry's
	// content durable (shadow fsync / durable snapshot) BEFORE Put, which the
	// staging paths already guarantee.
	journal *Journal
	// journalSyncOnPut controls whether Put fsyncs the WAL frame it appends.
	// Legacy (true): every close pays a group-committed fsync. Lazy staging
	// (issue #964, false): the frame lands in the kernel page cache and a
	// background SyncLoop / fsync(2) / umount make it durable.
	journalSyncOnPut bool
	shadows          *ShadowStore // wired once before staging/recovery
	// writeMu is the leaf lock for every disk write this index performs, and the
	// guard for closed. Teardown closes the index so a worker that is still
	// finishing a commit cannot create .meta/.fence/.tmp files in a directory the
	// caller is about to remove (t.TempDir cleanup, unmount); Close waits for the
	// in-flight writers to leave before it returns.
	writeMu sync.RWMutex
	closed  bool
}

// pendingPathLock is a refcounted per-path mutex, mirroring WriteBackCache's
// pathLockEntry. Lock order: path lock (outer) → idx.mu (inner).
type pendingPathLock struct {
	mu      sync.Mutex
	waiters int
}

// NewPendingIndex creates a PendingIndex backed by the given directory.
// The directory is created if it does not exist.
func NewPendingIndex(dir string) (*PendingIndex, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("pending index dir: %w", err)
	}
	idx := &PendingIndex{
		items:     make(map[string]*WriteBackMeta),
		fences:    make(map[string]CommittedFence),
		fenceMask: make(map[string]struct{}),
		dir:       dir,
		pathLocks: make(map[string]*pendingPathLock),
	}
	return idx, nil
}

// Close stops the index from writing to disk. It is idempotent, and every
// subsequent writer returns os.ErrClosed instead of creating files under the
// index directory; an in-flight write that already passed the fence is awaited,
// so no file appears after Close returns. Readers keep working, so an in-flight
// recovery over the same index still sees its state.
func (idx *PendingIndex) Close() {
	if idx == nil {
		return
	}
	idx.writeMu.Lock()
	idx.closed = true
	idx.writeMu.Unlock()
}

// writeFile is the single choke point for the index's durable writes: it takes
// the leaf write lock (so Close can drain it) and refuses after Close. Every
// .meta/.fence writer must go through it.
func (idx *PendingIndex) writeFile(path string, data []byte) error {
	idx.writeMu.RLock()
	defer idx.writeMu.RUnlock()
	if idx.closed {
		return os.ErrClosed
	}
	return atomicWrite(path, data)
}

// Dir reports the index's on-disk directory (recovery and tests rebuild a
// fresh index over it).
func (idx *PendingIndex) Dir() string {
	if idx == nil {
		return ""
	}
	return idx.dir
}

// SetJournal wires the WAL used for durable pending-meta publication. It is
// wired once during mount init, before the first Put.
func (idx *PendingIndex) SetJournal(j *Journal) {
	if idx == nil || j == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.journal == nil {
		idx.journal = j
		idx.journalSyncOnPut = true
	}
}

// SetJournalSyncOnPut toggles per-Put WAL fsyncs (see journalSyncOnPut).
func (idx *PendingIndex) SetJournalSyncOnPut(on bool) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	idx.journalSyncOnPut = on
	idx.mu.Unlock()
}

// RecoverFromDisk scans .meta files in the directory and rebuilds in-memory
// state. It is idempotent: mount recovery runs it as the first step of the
// staging pipeline, and a later caller (the write-back facade's Start) may run
// it again over the same directory.
//
// Two invariants make the repeat safe:
//   - a generation is never rewound. The counter, the entries WAL replay
//     recreated and the landed fences all advance it monotonically, so a Put
//     after recovery cannot reuse a live generation;
//   - a fenced generation never comes back as a pending entry. The surviving
//     .meta of a landed image (a crash between the fence write and the .meta
//     unlink) is removed instead of loaded, so recovery cannot resurrect an
//     image whose fence already declared it landed.
func (idx *PendingIndex) RecoverFromDisk() error {
	// Fences first: a fence from a crashed process must be honored by replay
	// (which may already have run), and it must never be turned back into a
	// pending entry by a surviving .meta file. An unreadable fence is a
	// durability hole, not a "no fence": surface it instead of replaying blind.
	if err := idx.loadCommittedFences(); err != nil {
		return err
	}
	if err := idx.reconcileTransferBackups(); err != nil {
		return err
	}
	entries, err := os.ReadDir(idx.dir)
	if err != nil {
		return fmt.Errorf("pending index recovery: %w", err)
	}

	var eclipsed []string
	// Read before taking the index lock. Publish the recovered metadata
	// together so readers see a consistent snapshot of the scan.
	type record struct {
		name string
		meta *WriteBackMeta
	}
	var records []record
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".meta") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(idx.dir, name))
		if err != nil {
			continue
		}
		meta := WriteBackMeta{recovered: true}
		if err := json.Unmarshal(raw, &meta); err != nil {
			// Corrupt meta — remove it.
			eclipsed = append(eclipsed, filepath.Join(idx.dir, name))
			continue
		}
		records = append(records, record{name, &meta})
	}

	idx.mu.Lock()
	// Monotonic: start from whatever replay/fences already established.
	maxGen := idx.nextGen.Load()
	for _, meta := range idx.items {
		if meta != nil && meta.Generation > maxGen {
			maxGen = meta.Generation
		}
	}
	for _, fence := range idx.fences {
		if fence.Generation > maxGen {
			maxGen = fence.Generation
		}
	}
	for _, rec := range records {
		meta := rec.meta
		if fence, fenced := idx.fences[meta.Path]; fenced && meta.Generation <= fence.Generation {
			// The image landed: its fence outranks this file.
			eclipsed = append(eclipsed, filepath.Join(idx.dir, rec.name))
			continue
		}
		if _, masked := idx.fenceMask[HashPath(meta.Path)]; masked {
			// Fail closed: the fence cannot be decoded, so this entry cannot be
			// proven to be newer than it. Keep both on disk for inspection.
			continue
		}
		// A WAL-replayed entry may be newer than this .meta (replay can run
		// before disk recovery): never downgrade it to the surviving file.
		// A reservation advances the WAL without changing Generation.
		// A surviving conflict marker still outranks that reservation.
		if current, ok := idx.items[meta.Path]; ok && (current.Generation > meta.Generation ||
			current.Generation == meta.Generation &&
				(current.HasCreate() && meta.Kind == PendingNew || current.ReservedOverwriteResource() != "" && meta.Kind == PendingOverwrite) &&
				current.Mtime.After(meta.Mtime)) {
			if current.Generation > maxGen {
				maxGen = current.Generation
			}
			continue
		}
		idx.items[meta.Path] = meta
		if meta.Generation > maxGen {
			maxGen = meta.Generation
		}
	}
	idx.mu.Unlock()

	idx.advanceNextGen(maxGen)
	removed := false
	for _, p := range eclipsed {
		if err := os.Remove(p); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("pending index recovery remove %s: %w", p, err)
			}
			continue
		}
		removed = true
	}
	if removed {
		// A settled fence must not be bypassed by an eclipsed .meta that a power
		// loss could restore.
		if err := fsyncDir(idx.dir); err != nil {
			return fmt.Errorf("pending index recovery sync: %w", err)
		}
	}
	return nil
}

// advanceNextGen raises the generation counter to at least gen, never lowering
// it (concurrent publishers may already be past it).
func (idx *PendingIndex) advanceNextGen(gen uint64) {
	for {
		cur := idx.nextGen.Load()
		if gen <= cur || idx.nextGen.CompareAndSwap(cur, gen) {
			return
		}
	}
}

// Put stores metadata for the given path in both memory and disk.
func (idx *PendingIndex) Put(remotePath string, size int64, kind PendingKind) (uint64, error) {
	return idx.PutWithBaseRev(remotePath, size, kind, 0)
}

// PutWithBaseRev stores metadata for the given path together with the base
// revision observed when the local edit session started.
func (idx *PendingIndex) PutWithBaseRev(remotePath string, size int64, kind PendingKind, baseRev int64) (uint64, error) {
	return idx.PutWithBaseRevAndMode(remotePath, size, kind, baseRev, 0, false)
}

// PutWithBaseRevAndMode stores metadata for the given path together with the
// file mode that must be applied after the pending data commits remotely.
func (idx *PendingIndex) PutWithBaseRevAndMode(remotePath string, size int64, kind PendingKind, baseRev int64, mode uint32, hasMode bool) (uint64, error) {
	return idx.PutWithBaseRevAndModeAndLineage(remotePath, size, kind, baseRev, mode, hasMode, "", "", false)
}

// PutWithBaseRevAndModeAndLineage attaches process-local causal identity to
// the durable metadata. The IDs are intentionally excluded from JSON; empty
// lineage is accepted but can never authorize a growth rebase.
func (idx *PendingIndex) PutWithBaseRevAndModeAndLineage(remotePath string, size int64, kind PendingKind, baseRev int64, mode uint32, hasMode bool, snapshotID, parentSnapshotID string, lineageTrusted bool, liveAncestors ...string) (uint64, error) {
	return idx.putInternal(WriteBackMeta{Path: remotePath, Size: size, Kind: kind, BaseRev: baseRev, Mode: mode, HasMode: hasMode, SnapshotID: snapshotID, ParentSnapshotID: parentSnapshotID, lineageTrusted: lineageTrusted, liveAncestors: liveAncestors})
}

// PutShadowSpill is like PutWithBaseRev but marks the entry as ShadowSpill
// so that crash recovery (RecoverPending) reconstructs it with the correct
// upload path (streaming from shadow, not full-memory ReadAll).
func (idx *PendingIndex) PutShadowSpill(remotePath string, size int64, kind PendingKind, baseRev int64) (uint64, error) {
	return idx.PutShadowSpillWithMode(remotePath, size, kind, baseRev, 0, false)
}

// PutShadowSpillWithMode is like PutShadowSpill, but also persists file mode
// metadata for the eventual remote chmod.
func (idx *PendingIndex) PutShadowSpillWithMode(remotePath string, size int64, kind PendingKind, baseRev int64, mode uint32, hasMode bool) (uint64, error) {
	return idx.PutShadowSpillWithModeAndLineage(remotePath, size, kind, baseRev, mode, hasMode, "", "", false)
}

// PutShadowSpillWithModeAndLineage is the spill equivalent of
// PutWithBaseRevAndModeAndLineage.
func (idx *PendingIndex) PutShadowSpillWithModeAndLineage(remotePath string, size int64, kind PendingKind, baseRev int64, mode uint32, hasMode bool, snapshotID, parentSnapshotID string, lineageTrusted bool, liveAncestors ...string) (uint64, error) {
	return idx.putInternal(WriteBackMeta{Path: remotePath, Size: size, Kind: kind, BaseRev: baseRev, Mode: mode, HasMode: hasMode, SnapshotID: snapshotID, ParentSnapshotID: parentSnapshotID, lineageTrusted: lineageTrusted, liveAncestors: liveAncestors, ShadowSpill: true})
}

// PutLiveSnapshot publishes a writer's shadow and its overwrite preconditions
// in one pending record. Only the snapshot lineage is process-local.
func (idx *PendingIndex) PutLiveSnapshot(meta WriteBackMeta) (uint64, error) {
	meta.recovered = false
	meta.lineageTrusted = true
	return idx.putInternal(meta)
}

// GetMeta reads metadata from memory only. O(1), no disk I/O.
func (idx *PendingIndex) GetMeta(remotePath string) (*WriteBackMeta, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	meta, ok := idx.items[remotePath]
	if !ok {
		return nil, false
	}
	cp := cloneWriteBackMeta(meta)
	return &cp, true
}

// HasPending reports whether a pending entry exists for the path. A landed
// replay fence is not an entry: it lives in the committed-fence map, so every
// reader of items sees the path as clean.
func (idx *PendingIndex) HasPending(remotePath string) bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	_, ok := idx.items[remotePath]
	return ok
}

// Remove deletes metadata for the given path from memory and disk.
func (idx *PendingIndex) Remove(remotePath string) {
	pl := idx.acquirePathLock(remotePath)
	idx.mu.Lock()
	delete(idx.items, remotePath)
	// The name's incarnation ended: a landed-replay fence would otherwise keep
	// a later re-creation of this path from being recovered.
	cleared := idx.clearCommittedFencesLocked(remotePath)
	idx.mu.Unlock()

	metaPath := filepath.Join(idx.dir, HashPath(remotePath)+".meta")
	_ = os.Remove(metaPath)
	idx.removeFenceFiles(cleared)
	idx.releasePathLock(remotePath, pl)
}

// RemoveIfGeneration atomically checks that the current generation matches
// expectedGen before removing the entry. Returns true if the entry was
// removed. This prevents a stale upload from removing a fresher pending entry
// that was created (via a newer Put) while the old upload was in flight.
//
// The per-path lock is held across the generation check, the map removal AND
// the disk .meta removal, so a concurrent same-path Put cannot publish its new
// generation in between and have its fresh .meta deleted by this stale remove.
func (idx *PendingIndex) RemoveIfGeneration(remotePath string, expectedGen uint64) bool {
	return idx.removeIf(remotePath, matchGeneration(expectedGen))
}

// RemoveIfPutGeneration retires the same payload across in-place mode changes.
func (idx *PendingIndex) RemoveIfPutGeneration(remotePath string, putGen uint64) bool {
	return idx.removeIf(remotePath, matchPutGeneration(putGen))
}

// Keep exact metadata checks separate from payload ownership checks. Both
// must run under the path lock that protects the subsequent disk mutation.
func matchGeneration(gen uint64) func(*WriteBackMeta) bool {
	return func(m *WriteBackMeta) bool { return m.Generation == gen }
}

func matchPutGeneration(gen uint64) func(*WriteBackMeta) bool {
	return func(m *WriteBackMeta) bool { return gen != 0 && m.PutGen() == gen }
}

func (idx *PendingIndex) removeIf(remotePath string, matches func(*WriteBackMeta) bool) bool {
	pl := idx.acquirePathLock(remotePath)
	idx.mu.Lock()
	meta, ok := idx.items[remotePath]
	if !ok || !matches(meta) {
		idx.mu.Unlock()
		idx.releasePathLock(remotePath, pl)
		return false
	}
	delete(idx.items, remotePath)
	cleared := idx.clearCommittedFencesLocked(remotePath)
	idx.mu.Unlock()

	metaPath := filepath.Join(idx.dir, HashPath(remotePath)+".meta")
	_ = os.Remove(metaPath)
	idx.removeFenceFiles(cleared)
	idx.releasePathLock(remotePath, pl)
	return true
}

// Generation returns the current generation for a path, or 0 if not found.
func (idx *PendingIndex) Generation(remotePath string) uint64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if meta, ok := idx.items[remotePath]; ok {
		return meta.Generation
	}
	return 0
}

// MaxGeneration returns the highest pending-index generation allocated so far.
func (idx *PendingIndex) MaxGeneration() uint64 {
	if idx == nil {
		return 0
	}
	return idx.nextGen.Load()
}

// ReparentSnapshotIfGeneration path-compresses one exact process-local
// pending snapshot after its direct queued parent is coalesced. The put generation
// and snapshot checks prevent an older queue entry from rewriting newer
// in-memory metadata. Lineage is deliberately not persisted across restart.
func (idx *PendingIndex) ReparentSnapshotIfGeneration(remotePath string, expectedGen uint64, snapshotID, expectedParentID, newParentID string) (bool, error) {
	if idx == nil || remotePath == "" || expectedGen == 0 || snapshotID == "" || expectedParentID == "" {
		return false, nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	meta, ok := idx.items[remotePath]
	if !ok || meta.PutGen() != expectedGen || meta.SnapshotID != snapshotID || meta.ParentSnapshotID != expectedParentID {
		return false, nil
	}
	meta.ParentSnapshotID = newParentID
	return true, nil
}

// RenamePending atomically moves a pending entry from oldPath to newPath.
// Returns true if there was a pending entry to rename.
func (idx *PendingIndex) RenamePending(oldPath, newPath string) bool {
	pla, plb := idx.acquireTwoPathLocks(oldPath, newPath)
	defer idx.releaseTwoPathLocks(oldPath, newPath, pla, plb)

	idx.mu.RLock()
	meta, ok := idx.items[oldPath]
	if !ok {
		idx.mu.RUnlock()
		return false
	}
	// Copy fields under read lock.
	newMeta := cloneWriteBackMeta(meta)
	newMeta.rename(newPath, idx.nextGen.Add(1))
	idx.mu.RUnlock()

	// Persist new meta to disk BEFORE updating memory so that crash
	// recovery always has a consistent view.
	metaBytes, _ := json.Marshal(&newMeta)
	newMetaPath := filepath.Join(idx.dir, HashPath(newPath)+".meta")
	if err := idx.writeFile(newMetaPath, metaBytes); err != nil {
		return false
	}

	idx.mu.Lock()
	delete(idx.items, oldPath)
	idx.items[newPath] = &newMeta
	// Both names changed incarnation: a landed fence at either endpoint would
	// mask the entry that now lives there.
	cleared := idx.clearCommittedFencesLocked(oldPath, newPath)
	idx.mu.Unlock()

	oldMetaPath := filepath.Join(idx.dir, HashPath(oldPath)+".meta")
	_ = os.Remove(oldMetaPath)
	idx.removeFenceFiles(cleared)

	return true
}

// PendingConflictTransfer is a fenced, two-phase move of a conflict-marked
// pending entry — metadata AND payload — from one pathname to another. It
// holds BOTH endpoint path locks for its whole lifetime, so no same-path
// publication (or a caller's own staging) can slip a newer generation in
// between the prepare and the payload move: whatever generation the
// destination ends up paired with is the one the transaction fenced on.
//
// Phase order is chosen so a crash at any point leaves every surviving .meta
// paired with the bytes that actually sit beside it:
//   - prepare: when the destination has no entry, its .meta is persisted
//     FIRST, while the old name keeps both its .meta and its payload;
//   - move: a LIVE destination first loses its own payload (its object
//     incarnation was already replaced by the remote rename that precedes
//     this transaction) and then receives the prepared .meta — only then is
//     the source payload renamed over it, so the prepared meta can never be
//     observed beside the dead bytes it does not describe;
//   - commit: the destination .meta is (re)written to describe the moved
//     payload, memory is published, and the old .meta is removed.
//
// A destination that already carried an entry is deliberately NOT touched at
// prepare time: its own .meta and payload stay exactly as they were until the
// move, so an abort before the move has nothing to restore and a crash leaves
// both sides describing their own bytes.
type PendingConflictTransfer struct {
	idx     *PendingIndex
	shadows *ShadowStore
	oldPath string
	newPath string
	locks   [2]*pendingPathLock
	// prepared is the source entry re-homed under newPath with a fresh
	// generation. It is only published by Commit (or PublishDestination).
	prepared *WriteBackMeta
	// destWasLive records that newPath carried an entry when the transfer
	// began; its .meta and payload stay untouched until the move.
	destWasLive bool
	// destReplaced records that MovePayload already retired the live
	// destination's own payload and persisted the prepared .meta there: from
	// that point the destination durably describes the source image, so
	// PublishDestination publishes it instead of skipping, and Abort can no
	// longer restore the dead entry.
	destReplaced bool
	// destMetaPersisted records that the prepared .meta is durable at the
	// destination path (written at prepare for an empty destination, at the
	// move for a live one).
	destMetaPersisted bool
	// payloadMoved records that the source payload was renamed to the
	// destination: the durable state already describes the committed pairing,
	// so Abort degenerates into finishing the publication.
	payloadMoved   bool
	origDst        *WriteBackMeta
	hasDstBackup   bool
	expectedOldGen uint64
	expectedNewGen uint64
	closed         bool
}

// BeginConflictTransfer opens a fenced transfer and, when the destination is
// empty, persists its prepared .meta so a crash before the caller's payload
// move leaves both names recoverable. It reports (nil, false, nil) when either
// endpoint no longer matches the generations the caller captured, and a
// non-nil error only when the prepared metadata could not be persisted.
//
// A LIVE source entry (a queued image, not a terminal-failure marker) is
// durably flipped to PendingConflict BEFORE the destination is prepared: a
// crash between the two writes must leave recovery skipping the old name —
// preserved, never re-driven at the dead path the successful remote rename
// left behind — instead of re-uploading it there through the 404/create
// retry. The prepared destination keeps the entry's LIVE kind: the
// obligation it carries is still a landing, not a terminal failure.
func (idx *PendingIndex) BeginConflictTransfer(oldPath, newPath string, expectedOldGen, expectedNewGen uint64, shadows *ShadowStore) (*PendingConflictTransfer, bool, error) {
	if idx == nil || oldPath == newPath || expectedOldGen == 0 {
		return nil, false, nil
	}
	idx.mu.RLock()
	srcKind := PendingConflict
	if m, ok := idx.items[oldPath]; ok && m != nil {
		srcKind = m.Kind
	}
	idx.mu.RUnlock()
	if srcKind != PendingConflict {
		if _, err := idx.MarkConflictIfGeneration(oldPath, expectedOldGen); err != nil {
			return nil, false, err
		}
	}
	pla, plb := idx.acquireTwoPathLocks(oldPath, newPath)
	prepared, origDst, ok, destWasLive, err := idx.prepareConflictTransferLocked(oldPath, newPath, expectedOldGen, expectedNewGen, srcKind)
	if err != nil || !ok {
		idx.releaseTwoPathLocks(oldPath, newPath, pla, plb)
		return nil, false, err
	}
	return &PendingConflictTransfer{
		idx:               idx,
		shadows:           shadows,
		oldPath:           oldPath,
		newPath:           newPath,
		locks:             [2]*pendingPathLock{pla, plb},
		prepared:          prepared,
		origDst:           origDst,
		destWasLive:       destWasLive,
		destMetaPersisted: !destWasLive,
		expectedOldGen:    expectedOldGen,
		expectedNewGen:    expectedNewGen,
	}, true, nil
}

// prepareConflictTransferLocked fences both endpoints and builds the prepared
// meta. The caller holds both path locks. It returns the prepared meta, any
// pre-existing destination meta copy, ok, whether the destination was live,
// and an error when the prepared file could not be persisted.
func (idx *PendingIndex) prepareConflictTransferLocked(oldPath, newPath string, expectedOldGen, expectedNewGen uint64, keepKind PendingKind) (*WriteBackMeta, *WriteBackMeta, bool, bool, error) {
	idx.mu.RLock()
	src, hasSrc := idx.items[oldPath]
	dst, hasDst := idx.items[newPath]
	idx.mu.RUnlock()
	if !hasSrc || src == nil || src.Generation != expectedOldGen {
		return nil, nil, false, false, nil
	}
	var origDst *WriteBackMeta
	if hasDst {
		if dst == nil || dst.Generation != expectedNewGen {
			return nil, nil, false, false, nil
		}
		dstCopy := cloneWriteBackMeta(dst)
		origDst = &dstCopy
	} else if expectedNewGen != 0 {
		return nil, nil, false, false, nil
	}
	clone := cloneWriteBackMeta(src)
	clone.rename(newPath, idx.nextGen.Add(1))
	// A live source was flipped to a marker at Begin so recovery cannot
	// re-drive the old name; the prepared clone keeps the LIVE kind the
	// destination must carry.
	clone.Kind = keepKind
	if src.Kind == PendingConflict {
		// The moved marker describes the same failed image the source entry
		// described: remember that image's generation, so a landing which
		// superseded the SOURCE generation — what every retained handle and
		// pre-staged cache snapshot recorded before the move — recovers the
		// marker even though the move itself minted a newer generation.
		clone.SupersedesPendingGen = src.Generation
	}
	prepared := &clone
	if !hasDst {
		if err := idx.writePreparedWitness(prepared); err != nil {
			return nil, nil, false, false, err
		}
	}
	return prepared, origDst, true, hasDst, nil
}

// writePreparedWitness persists the prepared entry at the destination as a
// CONFLICT-kind witness while the transaction is in flight: every crash
// point before the commit must leave the destination either empty or
// carrying a durable EIO marker — recovery preserves shadowless conflict
// entries precisely so this witness survives restart instead of being
// pruned like an orphaned live entry. The commit rewrites the entry with
// its true kind (live for a moved queued image) once the payload sits
// beside it.
func (idx *PendingIndex) writePreparedWitness(prepared *WriteBackMeta) error {
	witness := cloneWriteBackMeta(prepared)
	witness.Kind = PendingConflict
	return idx.writeMetaFile(&witness)
}

// MovePayload moves the preserved shadow bytes to the new name. It reports
// false when the source has no payload to move or the move failed; the
// transaction is then still open and must be aborted or published.
//
// For a destination that carried its own entry, the move runs in a fixed
// order — retire the dead destination payload, persist the prepared .meta,
// then rename the source payload over it — so every intermediate crash state
// keeps each surviving .meta paired with the bytes beside it: the old
// destination .meta can only ever be observed WITHOUT its bytes (pruned on
// recovery), and the prepared .meta can only ever be observed without bytes
// or beside the source's bytes, never beside the dead destination's.
func (t *PendingConflictTransfer) MovePayload() bool {
	if t == nil || t.closed || t.prepared == nil {
		return false
	}
	if t.shadows == nil {
		return true // metadata-only transfer: there are no preserved bytes
	}
	if t.destWasLive && !t.destReplaced {
		if !t.shadows.Has(t.oldPath) {
			// No preserved bytes to pair with the marker: leave the
			// destination's own entry untouched for PublishDestination.
			return false
		}
		// The destination's own pending image belongs to an object incarnation
		// the completed remote rename already replaced: retire its payload
		// BEFORE the prepared .meta can describe this path, so no crash can
		// pair that .meta with the dead bytes. Remove's cleanup ignores disk
		// errors, so the retirement must be CONFIRMED (VerifyRemoved) before
		// the relabel: with the payload still beside the path, writing the
		// prepared .meta would pair the source's size/base revision with the
		// dead destination's bytes — durably, surviving a restart, exactly
		// the mismatch this ordering exists to prevent.
		t.shadows.Remove(t.newPath)
		if verr := t.shadows.VerifyRemoved(t.newPath); verr != nil {
			return false
		}
		t.destReplaced = true
		if err := t.idx.writePreparedWitness(t.prepared); err != nil {
			return false
		}
		t.destMetaPersisted = true
	}
	if t.shadows.Rename(t.oldPath, t.newPath) {
		t.payloadMoved = true
		return true
	}
	return false
}

// Commit re-verifies both fences, publishes the destination metadata (durable
// first), and removes the old name's entry. It reports false when a fence was
// lost; nothing is changed in that case. A non-nil error means the
// destination metadata could not be persisted — the payload has already
// moved, so the caller must surface the failure.
// PreparedGeneration reports the generation the prepared destination entry
// will carry once committed: the rename flow records it so its own second
// pass can distinguish the entry IT installed from anything else published
// at the destination meanwhile.
func (t *PendingConflictTransfer) PreparedGeneration() uint64 {
	if t == nil || t.prepared == nil {
		return 0
	}
	return t.prepared.Generation
}

func (t *PendingConflictTransfer) Commit() (bool, error) {
	if t == nil || t.closed || t.prepared == nil {
		return false, nil
	}
	defer t.release()

	if ok := t.fencesHold(); !ok {
		return false, nil
	}
	if err := t.idx.writeMetaFile(t.prepared); err != nil {
		return false, err
	}
	t.idx.mu.Lock()
	cp := *t.prepared
	t.idx.items[t.newPath] = &cp
	delete(t.idx.items, t.oldPath)
	// Both names changed incarnation: a landed fence at either endpoint would
	// mask the marker that now lives at the destination (or the dead source).
	cleared := t.idx.clearCommittedFencesLocked(t.oldPath, t.newPath)
	t.idx.mu.Unlock()

	_ = os.Remove(filepath.Join(t.idx.dir, HashPath(t.oldPath)+".meta"))
	t.discardDstBackupLocked()
	t.idx.removeFenceFiles(cleared)
	safeLogPrintf("pending: conflict marker moved %s -> %s (gen %d -> %d)", t.oldPath, t.newPath, t.expectedOldGen, t.prepared.Generation)
	return true, nil
}

func (idx *PendingIndex) metaBackupFilePath(remotePath string) string {
	return filepath.Join(idx.dir, HashPath(remotePath)+".meta.unlinkbak")
}

func (idx *PendingIndex) writeMetaBackupFile(meta *WriteBackMeta) error {
	if idx == nil || meta == nil {
		return nil
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("marshal pending backup meta for %s: %w", meta.Path, err)
	}
	if err := idx.writeFile(idx.metaBackupFilePath(meta.Path), raw); err != nil {
		return fmt.Errorf("persist pending backup meta for %s: %w", meta.Path, err)
	}
	return nil
}

func (idx *PendingIndex) removeMetaBackupFile(remotePath string) {
	if idx == nil || remotePath == "" {
		return
	}
	_ = os.Remove(idx.metaBackupFilePath(remotePath))
}

func (idx *PendingIndex) reconcileTransferBackups() error {
	entries, err := os.ReadDir(idx.dir)
	if err != nil {
		return fmt.Errorf("pending index backup scan: %w", err)
	}
	mutatedDir := false
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".meta.unlinkbak") {
			continue
		}
		hash := strings.TrimSuffix(name, ".meta.unlinkbak")
		metaBakPath := filepath.Join(idx.dir, name)
		metaPath := filepath.Join(idx.dir, hash+".meta")
		raw, rerr := os.ReadFile(metaBakPath)
		if rerr != nil {
			return fmt.Errorf("pending index read backup meta %s: %w", metaBakPath, rerr)
		}
		var bakMeta WriteBackMeta
		if uerr := json.Unmarshal(raw, &bakMeta); uerr != nil || bakMeta.Path == "" || HashPath(bakMeta.Path) != hash {
			if uerr != nil {
				return fmt.Errorf("pending index decode backup meta %s: %w", metaBakPath, uerr)
			}
			return fmt.Errorf("pending index invalid backup meta %s for hash %s", metaBakPath, hash)
		}
		if idx.shadows != nil && idx.shadows.Dir() != "" {
			shadowDir := idx.shadows.Dir()
			shadowPath := filepath.Join(shadowDir, hash+".shadow")
			shadowBakPath := filepath.Join(shadowDir, hash+".shadow.unlinkbak")
			_, bakErr := os.Stat(shadowBakPath)
			if bakErr != nil && !errors.Is(bakErr, os.ErrNotExist) {
				return fmt.Errorf("pending index stat shadow backup %s: %w", shadowBakPath, bakErr)
			}
			_, curErr := os.Stat(shadowPath)
			if curErr != nil && !errors.Is(curErr, os.ErrNotExist) {
				return fmt.Errorf("pending index stat shadow %s: %w", shadowPath, curErr)
			}
			if bakErr == nil && errors.Is(curErr, os.ErrNotExist) {
				// Persist original destination .meta BEFORE restoring .shadow.unlinkbak
				// so a crash or I/O error never pairs restored bytes with a prepared
				// witness .meta, and fsync shadowDir BEFORE removing .meta.unlinkbak.
				if werr := idx.writeFile(metaPath, raw); werr != nil {
					return fmt.Errorf("pending index restore backup meta %s: %w", metaPath, werr)
				}
				if rerr := os.Rename(shadowBakPath, shadowPath); rerr != nil {
					return fmt.Errorf("pending index restore shadow backup %s: %w", shadowBakPath, rerr)
				}
				if ferr := fsyncDir(shadowDir); ferr != nil {
					return fmt.Errorf("pending index fsync shadow backup restore %s: %w", shadowDir, ferr)
				}
				if aerr := idx.shadows.AdoptRecoveredPath(bakMeta.Path); aerr != nil {
					return fmt.Errorf("pending index adopt restored shadow %s: %w", shadowPath, aerr)
				}
			} else if curErr == nil {
				if aerr := idx.shadows.AdoptRecoveredPath(bakMeta.Path); aerr != nil {
					return fmt.Errorf("pending index adopt existing shadow %s: %w", shadowPath, aerr)
				}
				if bakErr == nil {
					if rmErr := os.Remove(shadowBakPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
						return fmt.Errorf("pending index remove superseded shadow backup %s: %w", shadowBakPath, rmErr)
					}
				}
				if ferr := fsyncDir(shadowDir); ferr != nil {
					return fmt.Errorf("pending index fsync shadow backup cleanup %s: %w", shadowDir, ferr)
				}
			}
		}
		if rmErr := os.Remove(metaBakPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("pending index remove backup meta %s: %w", metaBakPath, rmErr)
		}
		mutatedDir = true
	}
	if idx.shadows != nil && idx.shadows.Dir() != "" {
		shadowDir := idx.shadows.Dir()
		sEntries, serr := os.ReadDir(shadowDir)
		if serr != nil {
			return fmt.Errorf("pending index shadow backup scan: %w", serr)
		}
		mutatedShadowDir := false
		for _, se := range sEntries {
			if !strings.HasSuffix(se.Name(), ".shadow.unlinkbak") {
				continue
			}
			hash := strings.TrimSuffix(se.Name(), ".shadow.unlinkbak")
			if _, mErr := os.Stat(filepath.Join(idx.dir, hash+".meta.unlinkbak")); mErr == nil {
				continue
			} else if !errors.Is(mErr, os.ErrNotExist) {
				return fmt.Errorf("pending index stat paired backup meta for %s: %w", se.Name(), mErr)
			}
			if rmErr := os.Remove(filepath.Join(shadowDir, se.Name())); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return fmt.Errorf("pending index remove orphan shadow backup %s: %w", se.Name(), rmErr)
			}
			mutatedShadowDir = true
		}
		if mutatedShadowDir {
			if ferr := fsyncDir(shadowDir); ferr != nil {
				return fmt.Errorf("pending index fsync orphan shadow backup cleanup %s: %w", shadowDir, ferr)
			}
		}
	}
	if mutatedDir {
		if ferr := fsyncDir(idx.dir); ferr != nil {
			return fmt.Errorf("pending index fsync backup recovery: %w", ferr)
		}
	}
	return nil
}

// RestoreKindIfGeneration restores path's Kind when its generation still
// matches expectedGen. Used to undo pre-publication MarkConflictIfGeneration
// when BeginConflictTransfer fails before moving any payload.
func (idx *PendingIndex) RestoreKindIfGeneration(path string, expectedGen uint64, kind PendingKind) {
	if idx == nil || expectedGen == 0 || kind == PendingConflict {
		return
	}
	pl := idx.acquirePathLock(path)
	defer idx.releasePathLock(path, pl)
	var snapshot *WriteBackMeta
	idx.mu.RLock()
	if src, ok := idx.items[path]; ok && src != nil && src.Generation == expectedGen {
		cp := cloneWriteBackMeta(src)
		cp.Kind = kind
		snapshot = &cp
	}
	idx.mu.RUnlock()
	if snapshot == nil {
		return
	}
	if err := idx.writeMetaFile(snapshot); err != nil {
		return
	}
	idx.mu.Lock()
	if src, ok := idx.items[path]; ok && src != nil && src.Generation == expectedGen {
		src.Kind = kind
	}
	idx.mu.Unlock()
}

// restoreSourceKindLocked restores oldPath's pre-transfer Kind on disk first
// and then in memory while both endpoint path locks are held.
func (t *PendingConflictTransfer) restoreSourceKindLocked() {
	if t == nil || t.prepared == nil || t.prepared.Kind == PendingConflict {
		return
	}
	var snapshot *WriteBackMeta
	t.idx.mu.RLock()
	if src, ok := t.idx.items[t.oldPath]; ok && src != nil && src.Generation == t.expectedOldGen {
		cp := cloneWriteBackMeta(src)
		cp.Kind = t.prepared.Kind
		snapshot = &cp
	}
	t.idx.mu.RUnlock()
	if snapshot == nil {
		return
	}
	if err := t.idx.writeMetaFile(snapshot); err != nil {
		return
	}
	t.idx.mu.Lock()
	if src, ok := t.idx.items[t.oldPath]; ok && src != nil && src.Generation == t.expectedOldGen {
		src.Kind = t.prepared.Kind
	}
	t.idx.mu.Unlock()
}

func (t *PendingConflictTransfer) discardDstBackupLocked() {
	if t == nil {
		return
	}
	if t.hasDstBackup && t.shadows != nil {
		t.shadows.DiscardTransferBackup(t.newPath)
		t.hasDstBackup = false
	}
	if t.idx != nil {
		t.idx.removeMetaBackupFile(t.newPath)
	}
}

// MovePayloadReversible moves the source shadow bytes to newPath while
// stashing any pre-existing destination shadow + metadata under non-.shadow
// .unlinkbak files so pre-publication failures and mid-transfer crashes can
// restore both endpoints losslessly without inflating PendingBytes().
func (t *PendingConflictTransfer) MovePayloadReversible() bool {
	if t == nil || t.closed || t.prepared == nil {
		return false
	}
	if t.shadows == nil {
		return true
	}
	if !t.shadows.Has(t.oldPath) {
		return false
	}
	t.shadows.EnsureActiveGeneration(t.oldPath)
	if t.destWasLive && !t.destReplaced {
		if t.origDst != nil {
			if err := t.idx.writeMetaBackupFile(t.origDst); err != nil {
				return false
			}
		}
		backedUp, berr := t.shadows.BackupForTransfer(t.newPath)
		if berr != nil {
			t.idx.removeMetaBackupFile(t.newPath)
			return false
		}
		if verr := t.shadows.VerifyRemoved(t.newPath); verr != nil {
			if backedUp {
				_ = t.shadows.RestoreTransferBackup(t.newPath)
			}
			t.idx.removeMetaBackupFile(t.newPath)
			return false
		}
		t.hasDstBackup = backedUp
		if err := t.idx.writePreparedWitness(t.prepared); err != nil {
			if t.hasDstBackup {
				_ = t.shadows.RestoreTransferBackup(t.newPath)
				t.hasDstBackup = false
			}
			t.idx.removeMetaBackupFile(t.newPath)
			return false
		}
		t.destReplaced = true
		t.destMetaPersisted = true
	}
	if t.shadows.Rename(t.oldPath, t.newPath) {
		t.payloadMoved = true
		return true
	}
	return false
}

func (t *PendingConflictTransfer) rollbackReversibleLocked() {
	if t.payloadMoved && t.shadows != nil {
		t.shadows.EnsureActiveGeneration(t.newPath)
		if t.shadows.Rename(t.newPath, t.oldPath) {
			t.payloadMoved = false
		}
	}
	if t.destWasLive {
		if t.destReplaced {
			restoredDst := false
			if t.origDst != nil && !t.payloadMoved {
				if err := t.idx.writeMetaFile(t.origDst); err == nil {
					shadowOK := true
					if t.hasDstBackup && t.shadows != nil {
						if rerr := t.shadows.RestoreTransferBackup(t.newPath); rerr != nil {
							shadowOK = false
						} else {
							t.hasDstBackup = false
						}
					}
					if shadowOK {
						t.idx.removeMetaBackupFile(t.newPath)
						t.idx.mu.Lock()
						cp := cloneWriteBackMeta(t.origDst)
						t.idx.items[t.newPath] = &cp
						t.idx.mu.Unlock()
						restoredDst = true
					} else if t.prepared != nil {
						_ = t.idx.writePreparedWitness(t.prepared)
					}
				}
			}
			if !restoredDst {
				t.discardDstBackupLocked()
				t.idx.mu.Lock()
				if t.prepared != nil {
					cp := cloneWriteBackMeta(t.prepared)
					cp.Kind = PendingConflict
					t.idx.items[t.newPath] = &cp
				} else if cur, ok := t.idx.items[t.newPath]; ok && cur != nil {
					cur.Kind = PendingConflict
				}
				t.idx.mu.Unlock()
			}
		} else {
			t.discardDstBackupLocked()
		}
	} else if !t.payloadMoved {
		_ = os.Remove(filepath.Join(t.idx.dir, HashPath(t.newPath)+".meta"))
		t.idx.mu.Lock()
		delete(t.idx.items, t.newPath)
		t.idx.mu.Unlock()
	} else if t.prepared != nil {
		t.idx.mu.Lock()
		cp := cloneWriteBackMeta(t.prepared)
		cp.Kind = PendingConflict
		t.idx.items[t.newPath] = &cp
		t.idx.mu.Unlock()
	}
	if !t.payloadMoved && (t.shadows == nil || t.shadows.Has(t.oldPath)) {
		t.restoreSourceKindLocked()
	}
}

// RollbackPrePublish undoes an uncommitted pre-publication transfer (including
// reversing an already-renamed shadow payload and restoring any stashed
// destination incumbent) and restores the source entry's original Kind.
func (t *PendingConflictTransfer) RollbackPrePublish() {
	if t == nil || t.closed {
		return
	}
	defer t.release()
	t.rollbackReversibleLocked()
}

// CommitReversible commits a pre-publication transfer like Commit, except if
// fences fail or persisting the destination .meta fails, it reverses the
// payload move back to oldPath, restores any stashed destination incumbent (or
// removes the prepared witness when the destination was empty), and restores
// oldPath's original Kind.
func (t *PendingConflictTransfer) CommitReversible() (bool, error) {
	if t == nil || t.closed || t.prepared == nil {
		return false, nil
	}
	defer t.release()

	if ok := t.fencesHold(); !ok {
		t.rollbackReversibleLocked()
		return false, nil
	}
	if err := t.idx.writeMetaFile(t.prepared); err != nil {
		t.rollbackReversibleLocked()
		return false, err
	}
	t.idx.mu.Lock()
	cp := *t.prepared
	t.idx.items[t.newPath] = &cp
	delete(t.idx.items, t.oldPath)
	cleared := t.idx.clearCommittedFencesLocked(t.oldPath, t.newPath)
	t.idx.mu.Unlock()

	t.discardDstBackupLocked()
	_ = os.Remove(filepath.Join(t.idx.dir, HashPath(t.oldPath)+".meta"))
	t.idx.removeFenceFiles(cleared)
	safeLogPrintf("pending: reversible entry moved %s -> %s (gen %d -> %d)", t.oldPath, t.newPath, t.expectedOldGen, t.prepared.Generation)
	return true, nil
}

// Abort rolls the transaction back. Before any payload move it is exact: an
// empty destination only needs the prepared file removed, a live destination
// was never touched, and the old name keeps its entry and payload either way.
// Once the payload has moved, the durable state already describes the
// committed pairing and a rollback would strand the moved bytes without
// metadata — Abort then degenerates into finishing the publication.
func (t *PendingConflictTransfer) Abort() {
	if t == nil || t.closed {
		return
	}
	if t.payloadMoved {
		_, _ = t.Commit()
		return
	}
	defer t.release()
	t.discardDstBackupLocked()
	if t.destReplaced {
		// The move retired the destination's own payload (its incarnation was
		// replaced by the remote rename) and may have persisted the prepared
		// .meta beside no bytes: restore silence at the destination so no
		// surviving .meta describes missing bytes. The source keeps its entry
		// and payload — the rename of the shadow never happened.
		_ = os.Remove(filepath.Join(t.idx.dir, HashPath(t.newPath)+".meta"))
		t.idx.mu.Lock()
		delete(t.idx.items, t.newPath)
		t.idx.mu.Unlock()
		return
	}
	if !t.destWasLive {
		_ = os.Remove(filepath.Join(t.idx.dir, HashPath(t.newPath)+".meta"))
	}
}

// PublishDestination installs the prepared marker at the destination WITHOUT
// a payload move: the caller's payload move failed after the pathname had
// already moved remotely, so the new name must not report durability for
// bytes that are still only under the old name. The old name keeps its own
// entry — and the payload — so the data stays recoverable when the
// destination's own entry is pruned on restart (it has no shadow).
//
// A destination that was live and was NOT yet replaced (the move was refused
// before it could start) keeps its own entry: it still describes its own
// bytes, and overwriting it would mislabel them — the caller must record the
// failure in memory instead. Once the move has replaced the destination, the
// prepared marker is (or must become) its durable state and is published.
func (t *PendingConflictTransfer) PublishDestination() error {
	if t == nil || t.closed || t.prepared == nil {
		if t != nil && !t.closed {
			t.discardDstBackupLocked()
			t.release()
		}
		return nil
	}
	if t.destWasLive && !t.destReplaced {
		// A live destination still carries its own marker describing its own
		// bytes; overwriting it would mislabel them.
		t.discardDstBackupLocked()
		t.release()
		return nil
	}
	defer t.release()
	if !t.destMetaPersisted {
		if err := t.idx.writeMetaFile(t.prepared); err != nil {
			t.discardDstBackupLocked()
			return err
		}
	}
	t.discardDstBackupLocked()
	t.idx.mu.Lock()
	cp := *t.prepared
	t.idx.items[t.newPath] = &cp
	// The destination's previous incarnation is replaced by this marker, so a
	// landed fence (or an undecodable one) for the name must go — Commit does the
	// same for both endpoints.
	cleared := t.idx.clearCommittedFencesLocked(t.newPath)
	t.idx.mu.Unlock()
	t.idx.removeFenceFiles(cleared)
	safeLogPrintf("pending: conflict marker published at %s (payload stayed at %s)", t.newPath, t.oldPath)
	return nil
}

// fencesHold re-checks both endpoints under the held locks: a same-path
// publication cannot interleave, so this is defence in depth against a
// caller that mutated the index by other means.
func (t *PendingConflictTransfer) fencesHold() bool {
	t.idx.mu.RLock()
	src, hasSrc := t.idx.items[t.oldPath]
	dst, hasDst := t.idx.items[t.newPath]
	t.idx.mu.RUnlock()
	if !hasSrc || src == nil || src.Generation != t.expectedOldGen {
		safeLogPrintf("pending: conflict transfer %s -> %s lost its source fence (generation advanced)", t.oldPath, t.newPath)
		return false
	}
	if hasDst {
		if dst == nil || dst.Generation != t.expectedNewGen {
			safeLogPrintf("pending: conflict transfer %s -> %s lost its destination fence (generation advanced)", t.oldPath, t.newPath)
			return false
		}
	} else if t.expectedNewGen != 0 {
		return false
	}
	return true
}

func (t *PendingConflictTransfer) release() {
	if t.closed {
		return
	}
	t.closed = true
	t.idx.releaseTwoPathLocks(t.oldPath, t.newPath, t.locks[0], t.locks[1])
}

// writeMetaFile persists one pending entry's .meta under the index directory.
func (idx *PendingIndex) writeMetaFile(meta *WriteBackMeta) error {
	raw, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("marshal pending meta for %s: %w", meta.Path, err)
	}
	if err := idx.writeFile(filepath.Join(idx.dir, HashPath(meta.Path)+".meta"), raw); err != nil {
		return fmt.Errorf("persist pending meta for %s: %w", meta.Path, err)
	}
	return nil
}

// PrepareRename is phase one of a crash-safe rename: it persists the pending
// entry under newPath on disk while oldPath stays authoritative in memory and
// on disk. With both .meta files durable, a crash leaves the data reachable
// no matter whether the shadow file has moved yet — recovery prunes whichever
// side has no shadow. Returns the prepared meta for CommitRename, nil meta
// (with nil error) when there is no pending entry for oldPath, and a non-nil
// error when persisting the prepared meta fails.
func (idx *PendingIndex) PrepareRename(oldPath, newPath string) (*WriteBackMeta, error) {
	pla, plb := idx.acquireTwoPathLocks(oldPath, newPath)
	defer idx.releaseTwoPathLocks(oldPath, newPath, pla, plb)

	idx.mu.RLock()
	meta, ok := idx.items[oldPath]
	if !ok {
		idx.mu.RUnlock()
		return nil, nil
	}
	newMeta := cloneWriteBackMeta(meta)
	newMeta.rename(newPath, idx.nextGen.Add(1))
	idx.mu.RUnlock()

	metaBytes, err := json.Marshal(&newMeta)
	if err != nil {
		return nil, fmt.Errorf("marshal prepared meta for %s: %w", newPath, err)
	}
	if err := idx.writeFile(filepath.Join(idx.dir, HashPath(newPath)+".meta"), metaBytes); err != nil {
		return nil, fmt.Errorf("persist prepared meta for %s: %w", newPath, err)
	}
	return &newMeta, nil
}

// CommitRename completes a rename prepared by PrepareRename after the shadow
// file has moved: newPath becomes authoritative in memory, oldPath is removed
// from memory and disk.
func (idx *PendingIndex) CommitRename(oldPath string, newMeta *WriteBackMeta) {
	pla, plb := idx.acquireTwoPathLocks(oldPath, newMeta.Path)
	defer idx.releaseTwoPathLocks(oldPath, newMeta.Path, pla, plb)

	idx.mu.Lock()
	delete(idx.items, oldPath)
	idx.items[newMeta.Path] = newMeta
	cleared := idx.clearCommittedFencesLocked(oldPath, newMeta.Path)
	idx.mu.Unlock()

	_ = os.Remove(filepath.Join(idx.dir, HashPath(oldPath)+".meta"))
	idx.removeFenceFiles(cleared)
}

// AbortRename rolls back PrepareRename by deleting the prepared on-disk meta
// for newPath. It refuses to touch disk when newPath is live in memory, so an
// unrelated pending entry at the target path cannot be destroyed.
func (idx *PendingIndex) AbortRename(newPath string) {
	pl := idx.acquirePathLock(newPath)
	defer idx.releasePathLock(newPath, pl)

	idx.mu.RLock()
	_, live := idx.items[newPath]
	idx.mu.RUnlock()
	if live {
		return
	}
	_ = os.Remove(filepath.Join(idx.dir, HashPath(newPath)+".meta"))
}

// ListPendingPaths returns the set of remote paths that have pending entries.
func (idx *PendingIndex) ListPendingPaths() map[string]struct{} {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(idx.items) == 0 {
		return nil
	}
	result := make(map[string]struct{}, len(idx.items))
	for k := range idx.items {
		result[k] = struct{}{}
	}
	return result
}

// ListUncommittedPaths excludes clean Layer overlays without hiding conflicts
// or legacy records whose durability is unknown.
func (idx *PendingIndex) ListUncommittedPaths() map[string]struct{} {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	paths := make(map[string]struct{})
	for path, meta := range idx.items {
		if !meta.LayerClean || meta.Kind == PendingConflict {
			paths[path] = struct{}{}
		}
	}
	return paths
}

// ConflictSummary reports pending entries preserved for manual recovery after
// terminal commit failure.
func (idx *PendingIndex) ConflictSummary() (count int, bytes int64, firstPath string) {
	if idx == nil {
		return 0, 0, ""
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	for path, meta := range idx.items {
		if meta == nil || meta.Kind != PendingConflict {
			continue
		}
		if firstPath == "" {
			firstPath = path
		}
		count++
		bytes += meta.Size
	}
	return count, bytes, firstPath
}

// ListByPrefix returns metadata for all paths with the given prefix.
func (idx *PendingIndex) ListByPrefix(prefix string) []*WriteBackMeta {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	var result []*WriteBackMeta
	for p, meta := range idx.items {
		if strings.HasPrefix(p, prefix) {
			cp := cloneWriteBackMeta(meta)
			result = append(result, &cp)
		}
	}
	return result
}

// UpdateSize updates only the size field for an existing entry.
func (idx *PendingIndex) UpdateSize(remotePath string, size int64) {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if meta, ok := idx.items[remotePath]; ok {
		meta.Size = size
		meta.Mtime = time.Now()
	}
}

// MarkUploaded makes subsequent UpdateMode calls chmod-only, including those
// racing the commit marker. If a chmod is outstanding, persist it before the
// RPC. Otherwise the queue's normal commit marker is the only sync needed.
func (idx *PendingIndex) MarkUploaded(remotePath string, putGen uint64, committedRev int64, resourceID string, appliedMode *uint32) error {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.Lock()
	meta := idx.items[remotePath]
	if meta == nil || meta.PutGen() != putGen || meta.Kind == PendingConflict {
		idx.mu.Unlock()
		return nil
	}
	if meta.overwriteTargetChanged(resourceID) {
		// A data-only PUT may have been unbound. Leave the original identity
		// intact so a racing UpdateMode cannot checkpoint the replacement.
		defer idx.mu.Unlock()
		if meta.HasMode {
			return client.ErrResourceMismatch
		}
		return nil
	}
	updated := meta.withUploadedFile(committedRev, resourceID)
	if !updated.HasMode || (appliedMode != nil && updated.Mode == *appliedMode) {
		idx.items[remotePath] = &updated
		idx.mu.Unlock()
		return nil
	}
	updated.PutGeneration = putGen
	updated.Generation = idx.nextGen.Add(1)
	updated.Mtime = time.Now()
	journal := idx.journal
	idx.mu.Unlock()

	if err := idx.publishMode(&updated, journal); err != nil {
		idx.mu.Lock()
		if cur := idx.items[remotePath]; cur != nil && cur.PutGen() == putGen && cur.Kind != PendingConflict {
			fallback := cur.withUploadedFile(committedRev, resourceID)
			idx.items[remotePath] = &fallback
		}
		idx.mu.Unlock()
		return err
	}
	return nil
}

// UpdateMode advances the metadata generation while preserving the payload's
// PutGeneration. cloneWriteBackMeta also captures it for legacy entries.
func (idx *PendingIndex) UpdateMode(remotePath string, mode uint32) error {
	_, err := idx.UpdateModeIfPending(remotePath, mode)
	return err
}

// UpdateModeIfPending reports whether a publishable entry accepted the mode.
// The path lock orders this decision against RemoveIfGeneration.
func (idx *PendingIndex) UpdateModeIfPending(remotePath string, mode uint32) (bool, error) {
	return idx.UpdateModeIfImage(remotePath, 0, mode)
}

// UpdateModeIfImage checks the descriptor's image under the same lock as
// Put and rename. A zero imageGen selects the current pathname.
func (idx *PendingIndex) UpdateModeIfImage(remotePath string, imageGen uint64, mode uint32) (bool, error) {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.RLock()
	meta, ok := idx.items[remotePath]
	if !ok || meta.Kind == PendingConflict || meta.LayerClean || imageGen != 0 && meta.ImageGen() != imageGen {
		idx.mu.RUnlock()
		return false, nil
	}
	updated := cloneWriteBackMeta(meta)
	journal := idx.journal
	idx.mu.RUnlock()

	updated.Mode = mode & posixPermissionModeMask
	updated.HasMode = true
	updated.Generation = idx.nextGen.Add(1)
	updated.Mtime = time.Now()
	err := idx.publishMode(&updated, journal)
	return err == nil, err
}

// RecordCreateIfGeneration attaches a reservation to the staged payload,
// preserving any newer mode and metadata generation from UpdateMode.
func (idx *PendingIndex) RecordCreateIfGeneration(remotePath string, putGen uint64, createID string, created client.CreateFileResult) error {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.RLock()
	meta := idx.items[remotePath]
	clearing := createID == "" && created == (client.CreateFileResult{})
	if meta == nil || meta.PutGen() != putGen || meta.Kind != PendingNew || !clearing && meta.CreateID != "" && meta.CreateID != createID {
		idx.mu.RUnlock()
		return fmt.Errorf("pending create: %s generation %d replaced", remotePath, putGen)
	}
	updated := meta.withCreatedFile(createID, created)
	journal := idx.journal
	idx.mu.RUnlock()
	if updated == nil {
		return nil
	}
	// WAL replay compares publication times against a surviving .meta.
	// Reserving an inode must not change the payload's generation.
	updated.Mtime = time.Now()
	return idx.publishMode(updated, journal)
}

// RecordCreateAttemptIfGeneration records the image about to be uploaded
// against a reserved create (or rebased reserved overwrite) so a restaged
// successor can verify whether it landed after a lost reply.
func (idx *PendingIndex) RecordCreateAttemptIfGeneration(remotePath string, putGen uint64, size int64, sum [sha256.Size]byte) error {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.RLock()
	meta := idx.items[remotePath]
	if meta == nil || meta.PutGen() != putGen {
		idx.mu.RUnlock()
		return fmt.Errorf("pending create attempt: %s generation %d replaced", remotePath, putGen)
	}
	if _, _, _, ok := meta.ReservedBase(); !ok {
		idx.mu.RUnlock()
		return fmt.Errorf("pending create attempt: %s generation %d replaced", remotePath, putGen)
	}
	updated := meta.withCreatedAttempt(size, sum)
	journal := idx.journal
	idx.mu.RUnlock()
	if updated == nil {
		return nil
	}
	updated.Mtime = time.Now()
	return idx.publishMode(updated, journal)
}

// RebaseCreatedLandingIfGeneration advances a reserved create (or rebased
// reserved overwrite) to the verified landing revision while preserving
// PutGeneration.
func (idx *PendingIndex) RebaseCreatedLandingIfGeneration(remotePath string, putGen uint64, landedRev int64, resourceID string) error {
	if landedRev <= 0 {
		return fmt.Errorf("pending rebase create: %s invalid revision %d", remotePath, landedRev)
	}
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.RLock()
	meta := idx.items[remotePath]
	if meta == nil || meta.PutGen() != putGen {
		idx.mu.RUnlock()
		return fmt.Errorf("pending rebase create: %s generation %d replaced", remotePath, putGen)
	}
	if _, _, _, ok := meta.ReservedBase(); !ok {
		idx.mu.RUnlock()
		return fmt.Errorf("pending rebase create: %s generation %d replaced", remotePath, putGen)
	}
	updated := meta.WithRebasedCreatedLanding(landedRev, resourceID)
	journal := idx.journal
	idx.mu.RUnlock()
	updated.Generation = idx.nextGen.Add(1)
	updated.Mtime = time.Now()
	return idx.publishMode(&updated, journal)
}

// The caller holds the path lock across persistence and publication.
func (idx *PendingIndex) publishMode(updated *WriteBackMeta, journal *Journal) error {
	if err := idx.persistMode(updated, journal); err != nil {
		return err
	}
	idx.mu.Lock()
	// Queue coalescing can reparent a live snapshot under idx.mu alone.
	// Preserve that process-local change across the disk write.
	if cur := idx.items[updated.Path]; cur != nil && cur.PutGen() == updated.PutGen() {
		updated.ParentSnapshotID = cur.ParentSnapshotID
	}
	idx.items[updated.Path] = updated
	idx.mu.Unlock()
	return nil
}

func (idx *PendingIndex) persistMode(meta *WriteBackMeta, journal *Journal) error {
	if journal == nil {
		return idx.writeMetaFile(meta)
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("pending index marshal mode: %w", err)
	}
	if err := journal.AppendSync(JournalEntry{Op: JournalPendingMeta, Path: meta.Path, Meta: raw}); err != nil {
		if meta.Kind == PendingChmod {
			// The data already landed. Supersede the old upload record
			// on disk even when the WAL cannot be synced.
			return idx.writeMetaFile(meta)
		}
		return fmt.Errorf("pending index journal mode: %w", err)
	}
	return nil
}

// MarkConflict marks a pending entry as conflicted so that RecoverPending
// skips it on restart. The entry is kept on disk for manual recovery.
// The in-memory state is only updated after the disk write succeeds to
// ensure crash recovery sees a consistent view.
func (idx *PendingIndex) MarkConflict(remotePath string) error {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.RLock()
	meta, ok := idx.items[remotePath]
	if !ok {
		idx.mu.RUnlock()
		return nil
	}
	// Build a copy with the conflict marker for disk persistence.
	conflicted := *meta
	conflicted.Kind = PendingConflict
	idx.mu.RUnlock()

	// Persist to disk first so crash recovery also sees the conflict marker.
	metaBytes, err := json.Marshal(&conflicted)
	if err != nil {
		return fmt.Errorf("pending index marshal conflict: %w", err)
	}
	metaPath := filepath.Join(idx.dir, HashPath(remotePath)+".meta")
	if err := idx.writeFile(metaPath, metaBytes); err != nil {
		return fmt.Errorf("pending index write conflict: %w", err)
	}

	// Only update in-memory state after disk write succeeds.
	idx.mu.Lock()
	if m, exists := idx.items[remotePath]; exists {
		m.Kind = PendingConflict
	}
	idx.mu.Unlock()
	return nil
}

// EnsureConflictMarker installs a shadowless conflict marker at remotePath
// when the index holds no entry there: a rename's standalone failure record
// (its unlanded image preserved under a different, now-dead name) has no
// pending entry of its own to carry the state, and recovery preserves
// shadowless conflict markers precisely so this witness survives restart —
// a fresh process answers EIO from it instead of certifying the stale
// destination image. An existing entry (any kind) is left untouched: the
// caller's own markers are richer than this minimal witness.
func (idx *PendingIndex) EnsureConflictMarker(remotePath string) error {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.RLock()
	_, exists := idx.items[remotePath]
	idx.mu.RUnlock()
	if exists {
		return nil
	}
	meta := WriteBackMeta{
		Path:        remotePath,
		Kind:        PendingConflict,
		WitnessOnly: true,
		LayerClean:  false,
	}
	gen := idx.nextGen.Add(1)
	meta.Generation = gen
	if err := idx.writeMetaFile(&meta); err != nil {
		return fmt.Errorf("pending index witness marker for %s: %w", remotePath, err)
	}
	idx.mu.Lock()
	if _, exists := idx.items[remotePath]; !exists {
		cp := meta
		idx.items[remotePath] = &cp
		cleared := idx.clearCommittedFencesLocked(remotePath)
		idx.mu.Unlock()
		idx.removeFenceFiles(cleared)
		return nil
	}
	idx.mu.Unlock()
	return nil
}

// MarkConflictIfGeneration is MarkConflict scoped to a specific pending-entry
// generation. It returns false without touching disk or memory when a newer
// same-path Put has already replaced the entry, so a stale commit failure does
// not poison fresher pending data.
func (idx *PendingIndex) MarkConflictIfGeneration(remotePath string, expectedGen uint64) (bool, error) {
	if expectedGen == 0 {
		return true, idx.MarkConflict(remotePath)
	}
	return idx.markConflictIf(remotePath, matchGeneration(expectedGen))
}

// MarkConflictIfPutGeneration preserves the latest metadata for a failed upload.
func (idx *PendingIndex) MarkConflictIfPutGeneration(remotePath string, putGen uint64) (bool, error) {
	return idx.markConflictIf(remotePath, matchPutGeneration(putGen))
}

func (idx *PendingIndex) markConflictIf(remotePath string, matches func(*WriteBackMeta) bool) (bool, error) {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.RLock()
	meta, ok := idx.items[remotePath]
	if !ok {
		idx.mu.RUnlock()
		return true, nil
	}
	if !matches(meta) {
		idx.mu.RUnlock()
		return false, nil
	}
	conflicted := *meta
	conflicted.Kind = PendingConflict
	idx.mu.RUnlock()

	metaBytes, err := json.Marshal(&conflicted)
	if err != nil {
		return false, fmt.Errorf("pending index marshal conflict: %w", err)
	}
	metaPath := filepath.Join(idx.dir, HashPath(remotePath)+".meta")
	if err := idx.writeFile(metaPath, metaBytes); err != nil {
		return false, fmt.Errorf("pending index write conflict: %w", err)
	}

	idx.mu.Lock()
	if m, exists := idx.items[remotePath]; exists && m.Generation == conflicted.Generation {
		m.Kind = PendingConflict
		idx.mu.Unlock()
		return true, nil
	}
	idx.mu.Unlock()
	return false, nil
}

// AppendCommitIfGeneration orders the path-wide commit marker with Put and
// UpdateMode. A false result means the caller must re-read the pending metadata.
func (idx *PendingIndex) AppendCommitIfGeneration(remotePath string, expectedGen uint64, journal *Journal) (bool, error) {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	if gen, ok := idx.pendingGeneration(remotePath); !ok || gen != expectedGen {
		return false, nil
	}
	return true, journal.AppendSync(JournalEntry{Op: JournalCommit, Path: remotePath})
}

// MarkCommittedIfGeneration records the landed-image replay fence for a path
// whose commit marker could not be made durable. It writes a dedicated fence
// record and then deletes the pending entry, so no live reader can observe the
// landed image as pending work, and the fence cannot be clobbered by, or
// clobber, a newer WAL publication on the next recovery.
//
// The fence is durable before the entry is dropped: if the write fails the
// entry stays pending for a retry, which is what keeps a crash from losing the
// local image without a fence.
func (idx *PendingIndex) MarkCommittedIfGeneration(remotePath string, expectedGen uint64, shadowGen ContentGen) (bool, error) {
	if expectedGen == 0 {
		return false, nil
	}
	return idx.markCommittedIf(remotePath, matchGeneration(expectedGen), shadowGen)
}

// MarkCommittedIfPutGeneration fences all metadata frames for this payload,
// including mode changes made since the upload began.
func (idx *PendingIndex) MarkCommittedIfPutGeneration(remotePath string, putGen uint64, shadowGen ContentGen) (bool, error) {
	return idx.markCommittedIf(remotePath, matchPutGeneration(putGen), shadowGen)
}

func (idx *PendingIndex) markCommittedIf(remotePath string, matches func(*WriteBackMeta) bool, shadowGen ContentGen) (bool, error) {
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)

	idx.mu.Lock()
	meta, ok := idx.items[remotePath]
	if !ok || !matches(meta) {
		idx.mu.Unlock()
		return false, nil
	}
	fence := CommittedFence{Path: remotePath, Generation: meta.Generation, ShadowGen: shadowGen}
	journal := idx.journal
	idx.mu.Unlock()

	if journal != nil {
		fence.JournalSeq = journal.CurrentSeq()
	}
	raw, err := json.Marshal(&fence)
	if err != nil {
		return false, fmt.Errorf("pending index marshal committed fence: %w", err)
	}
	if err := idx.writeFile(idx.fenceFile(remotePath), raw); err != nil {
		return false, fmt.Errorf("pending index write committed fence: %w", err)
	}

	idx.mu.Lock()
	if m, exists := idx.items[remotePath]; exists && m.Generation == fence.Generation {
		delete(idx.items, remotePath)
		// This fence replaces whatever an earlier (unreadable) file described for
		// the hash, so the mask must not survive it.
		if idx.fenceMask != nil {
			delete(idx.fenceMask, HashPath(remotePath))
		}
		idx.fences[remotePath] = fence
		idx.mu.Unlock()
		// The entry is gone from memory under the same path lock the fence
		// write took, so this disk removal cannot race a newer .meta.
		_ = os.Remove(filepath.Join(idx.dir, HashPath(remotePath)+".meta"))
		return true, nil
	}
	idx.mu.Unlock()
	return false, nil
}

// Count returns the number of pending entries.
func (idx *PendingIndex) Count() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.items)
}

// discardLayerCache removes only the captured clean publication. The WAL
// tombstone is serialized with Put, so restart cannot resurrect the cache or
// accidentally suppress a newer dirty publication. Newer shadow bytes survive.

// uncommittedGenerations snapshots publication identities as well as paths:
// replacing one unsent write with another is progress, even at the same path.

func (idx *PendingIndex) acquirePathLock(remotePath string) *pendingPathLock {
	idx.mu.Lock()
	pl, ok := idx.pathLocks[remotePath]
	if !ok {
		pl = &pendingPathLock{}
		idx.pathLocks[remotePath] = pl
	}
	pl.waiters++
	loaded := idx.fencesLoaded
	idx.mu.Unlock()

	// Mutations can supersede a fence. Finish the cold scan before a
	// caller allocates a generation or changes the in-memory fence map.
	if !loaded {
		_ = idx.loadCommittedFences()
	}
	pl.mu.Lock()
	return pl
}

func (idx *PendingIndex) releasePathLock(remotePath string, pl *pendingPathLock) {
	idx.mu.Lock()
	pl.waiters--
	if pl.waiters == 0 {
		delete(idx.pathLocks, remotePath)
	}
	idx.mu.Unlock()
	pl.mu.Unlock()
}

// acquireTwoPathLocks locks both paths in a stable (lexicographic) order so
// rename operations cannot deadlock against each other.
func (idx *PendingIndex) acquireTwoPathLocks(a, b string) (pla, plb *pendingPathLock) {
	if a == b {
		pla = idx.acquirePathLock(a)
		return pla, nil
	}
	first, second := a, b
	if second < first {
		first, second = second, first
	}
	pla = idx.acquirePathLock(first)
	plb = idx.acquirePathLock(second)
	return pla, plb
}

func (idx *PendingIndex) releaseTwoPathLocks(a, b string, pla, plb *pendingPathLock) {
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
		idx.releasePathLock(second, plb)
	}
	idx.releasePathLock(first, pla)
}

func (idx *PendingIndex) putInternal(meta WriteBackMeta) (uint64, error) {
	meta.Mode &= posixPermissionModeMask
	meta.liveAncestors = append([]string(nil), meta.liveAncestors...)
	remotePath := meta.Path
	pl := idx.acquirePathLock(remotePath)
	defer idx.releasePathLock(remotePath, pl)
	idx.mu.RLock()
	if previous := idx.items[remotePath]; previous != nil {
		if previous.Kind == PendingConflict {
			meta.Kind = PendingConflict
		} else if meta.Kind == PendingNew && meta.BaseRev == 0 && !meta.HasCreate() &&
			(previous.HasCreate() || previous.Kind == PendingOverwrite && previous.BaseRev > 0 && previous.BaseResourceID != "") &&
			meta.succeedsPending(previous) {
			meta.inheritFromPrevious(previous)
		}
	}
	idx.mu.RUnlock()
	if (meta.HasCreate() || meta.ReservedOverwriteResource() != "") && meta.createLineageID == "" && meta.lineageTrusted {
		meta.createLineageID = meta.SnapshotID
	}
	meta.Mtime = time.Now()
	meta.CreatedAt = meta.Mtime
	gen := idx.nextGen.Add(1)
	meta.Generation = gen
	meta.PutGeneration = gen

	// Durable publication first, then the in-memory publish.
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return 0, fmt.Errorf("pending index marshal: %w", err)
	}
	idx.mu.RLock()
	journal := idx.journal
	syncOnPut := idx.journalSyncOnPut
	idx.mu.RUnlock()
	if journal != nil {
		// WAL route: one group-committed fsync covers this record (and any
		// records other closers appended concurrently). Ordering is safe —
		// callers fsync the content (shadow / durable snapshot) before Put,
		// and JournalPendingMeta replay rebuilds this entry after a crash.
		if err := journal.Append(JournalEntry{
			Op:        JournalPendingMeta,
			Path:      remotePath,
			Timestamp: time.Now().Unix(),
			Meta:      metaBytes,
		}); err != nil {
			return 0, fmt.Errorf("pending index journal append: %w", err)
		}
		if syncOnPut {
			if err := journal.FsyncShared(); err != nil {
				return 0, fmt.Errorf("pending index journal fsync: %w", err)
			}
		}
	} else {
		metaPath := filepath.Join(idx.dir, HashPath(remotePath)+".meta")
		if err := idx.writeFile(metaPath, metaBytes); err != nil {
			return 0, fmt.Errorf("pending index put meta: %w", err)
		}
	}

	idx.mu.Lock()
	idx.items[remotePath] = &meta
	// A newer staging supersedes a landed-replay fence for the path: the fence
	// only masks frames at or below its own generation, and leaving it would
	// keep suppressing nothing while still pinning a stale shadow at settle.
	cleared := idx.clearCommittedFencesLocked(remotePath)
	idx.mu.Unlock()
	idx.removeFenceFiles(cleared)

	return gen, nil
}

// publishRecoveredMeta installs a pending entry unmarshaled from a WAL frame
// during crash recovery. It is in-memory only: the WAL record remains on disk
// until compaction drops it behind the path's commit marker, so re-publishing
// the .meta file would be redundant.
func (idx *PendingIndex) publishRecoveredMeta(metaBytes []byte) error {
	meta := WriteBackMeta{recovered: true}
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return fmt.Errorf("recovered meta unmarshal: %w", err)
	}
	if meta.Path == "" {
		return fmt.Errorf("recovered meta has empty path")
	}
	idx.ensureCommittedFencesLoaded()
	idx.mu.Lock()
	if !idx.fencesLoaded {
		// Directory scan failed: fail closed for every path.
		idx.mu.Unlock()
		return nil
	}
	if _, masked := idx.fenceMask[HashPath(meta.Path)]; masked {
		// Fail closed: an undecodable fence may mask any generation of this path.
		idx.mu.Unlock()
		return nil
	}
	if fence, fenced := idx.fences[meta.Path]; fenced && meta.Generation != 0 && meta.Generation <= fence.Generation {
		// The image landed and the fence outranks this frame: never reinstall
		// it as pending work, whatever order replay and disk recovery ran in.
		idx.mu.Unlock()
		return nil
	}
	idx.items[meta.Path] = &meta
	// Future publication must not reuse a generation restored from the WAL.
	for previous := idx.nextGen.Load(); previous < meta.Generation; previous = idx.nextGen.Load() {
		if idx.nextGen.CompareAndSwap(previous, meta.Generation) {
			break
		}
	}
	idx.mu.Unlock()
	return nil
}
