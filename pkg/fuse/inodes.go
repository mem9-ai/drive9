package fuse

import (
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
)

// InodeEntry holds metadata for a single inode in the FUSE filesystem.
type InodeEntry struct {
	Ino           uint64
	Path          string
	Paths         map[string]struct{}
	ResourceID    string // directory identities are recorded but excluded from byID
	PublishedFSID string // immutable published version; empty for ordinary Main views
	Nlink         uint32
	IsDir         bool
	Nlookup       int64 // kernel lookup reference count
	Size          int64
	Atime         time.Time
	Mtime         time.Time
	Ctime         time.Time
	Uid           uint32
	Gid           uint32
	HasUID        bool
	HasGID        bool
	Mode          uint32 // permission bits
	HasMode       bool   // true when mode is explicitly known (including 0)
	// PermissionSeq is odd while a guarded SETATTR is unsettled.
	PermissionSeq uint64

	// A trusted create echo is available to an unlink waiting for a landing.
	createdResourceID string
	// Ordinary writes may still be active when LINK adds a protected alias.
	unscopedPermissionSeq    uint64
	unscopedPermissionWrites uint32

	Rdev     uint32
	Revision int64 // server-side revision for cache validation
	Unlinked bool  // path was removed while open handles still reference this inode
	// Detached marks a name taken over by a different-kind object while
	// this inode may still be referenced (tombstone). Pathname resolution
	// refuses the entry: the recorded Path names an object this inode no
	// longer owns, and a later reclaim can point it at yet another one.
	// Only descriptor-served operations may continue through their handle.
	Detached bool
	// ProjectedDir records the server projection shape before local metadata defaults.
	ProjectedDir bool
	// OverlayRetired marks a published inode whose aliases must all revalidate.
	// It may remain live for descriptor and kernel lookup references.
	OverlayRetired bool
	// ExtentIno is the JuiceFS inode for content_layout=extent files.
	// Shared across hardlink aliases of the same FUSE inode.
	ExtentIno uint64
	// MtimeOverride/AtimeOverride hold times explicitly set by a time-only
	// SetAttr (utimensat/futimens), including while the file's content commit
	// is still pending. While armed, derived refreshes (async commit
	// completion, remote stat, directory re-listings) must not clobber them;
	// a later local data mutation (write, truncate — see markDirtySize) or a
	// remote identity replacement clears them. Mode-only changes (chmod) do
	// not: POSIX does not advance mtime for them. The pointed-to values are
	// immutable once published; holders only replace the pointer, never
	// mutate through it.
	MtimeOverride *time.Time
	AtimeOverride *time.Time
	// metaSeq tracks the latest local/authoritative metadata mutation sequence
	// on this inode so stale directory-listing snapshots cannot overwrite a
	// completed chmod, append, or commit that occurred after the snapshot.
	metaSeq uint64
	// invalidatedSeq records the metaClock when EventInvalidated cleared
	// Revision to 0 so directory snapshots captured before the invalidation
	// cannot restore the pre-invalidation revision or size.
	invalidatedSeq uint64
	// modeRevertGen advances whenever an async chmod rollback reverts or clears
	// this inode's optimistic mode (used by FS.GetAttr). modeRevertSeq records
	// the highest async-chmod sequence number reverted on this inode so
	// FS.SetAttr only suppresses publication if its own async chmod (or a newer
	// one) reverted—never when an earlier chmod reverted before a newer chmod.
	modeRevertGen uint64
	modeRevertSeq uint64
}

// Opaque resource IDs identify hardlinks only within one drive.
type inodeIdentity struct {
	fsID, resourceID string
}

// InodeToPath provides a bidirectional mapping between inode numbers and
// filesystem paths. It is safe for concurrent use.
type InodeToPath struct {
	mu        sync.RWMutex
	byInode   map[uint64]*InodeEntry
	byPath    map[string]uint64
	byID      map[inodeIdentity]uint64
	nextIno   uint64
	metaClock uint64

	// HasLiveUse, when set, vetoes releasing a detached unreferenced entry
	// while something still resolves through the inode: an open descriptor
	// whose dentry was already forgotten (Nlookup 0 via ForgetKeepMapping)
	// keeps dispatching by nodeid and needs GetPath until it closes. Nil
	// disables the veto (no descriptor tracking).
	HasLiveUse func(ino uint64) bool

	// budget, when set, is charged a fixed per-entry estimate for every live
	// inode. The charge is forced: aborting a lookup on a full budget would
	// break the namespace, so an over-limit inode table squeezes the caches
	// and the write buffers instead.
	budget *membudget.Budget
}

// inodeTableEntryBytes is the per-entry estimate charged to the process
// memory budget: the InodeEntry struct, its slots in the byInode/byPath maps
// and the short path strings most entries carry. Long paths and hardlink
// aliases are not counted, so the inode table is charged as a lower bound —
// the point is that a large namespace shows up in the budget at all, not that
// the estimate is exact per path.
const inodeTableEntryBytes = 384

// NewInodeToPath creates a new InodeToPath initialized with the root inode
// (inode 1, corresponding to go-fuse FUSE_ROOT_ID).
func NewInodeToPath() *InodeToPath {
	root := &InodeEntry{
		Ino:     1,
		Path:    "/",
		Paths:   map[string]struct{}{"/": {}},
		IsDir:   true,
		Nlink:   2,
		Mode:    syscall.S_IFDIR | 0o755,
		HasMode: true,
		Nlookup: 1,
	}
	return &InodeToPath{
		byInode:   map[uint64]*InodeEntry{1: root},
		byPath:    map[string]uint64{"/": 1},
		byID:      make(map[inodeIdentity]uint64),
		nextIno:   2,
		metaClock: 1, // non-zero so the first listing captures a fenceable sequence (> 0)
	}
}

// SetMemoryBudget wires the process-wide memory budget the inode table charges
// its live entries to. A nil budget disables the charge.
func (m *InodeToPath) SetMemoryBudget(b *membudget.Budget) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.budget == b {
		return
	}
	n := int64(len(m.byInode))
	if m.budget != nil && n > 0 {
		m.budget.Release(membudget.ClassInodeTable, n*inodeTableEntryBytes)
	}
	m.budget = b
	if m.budget != nil && n > 0 {
		m.budget.ForceCharge(membudget.ClassInodeTable, n*inodeTableEntryBytes)
	}
}

// MemoryBudget reports the budget the table charges, if any.
func (m *InodeToPath) MemoryBudget() *membudget.Budget {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.budget
}

// Entries reports how many inodes the table currently holds.
func (m *InodeToPath) Entries() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.byInode)
}

// Lookup returns the inode for the given path. If the path already exists, its
// Nlookup count is incremented and its size/mtime are updated. If the path
// does not exist, a new inode is allocated and an entry is created.
func (m *InodeToPath) Lookup(path string, isDir bool, size int64, mtime time.Time) uint64 {
	return m.LookupWithIdentity(path, "", 0, isDir, size, mtime)
}

// LookupWithIdentity is like Lookup, but non-directory entries with a stable
// resourceID share one FUSE inode across all known hardlink paths.
func (m *InodeToPath) LookupWithIdentity(path, resourceID string, nlink uint32, isDir bool, size int64, mtime time.Time) uint64 {
	return m.lookupWithFSID(path, resourceID, "", nlink, isDir, size, mtime)
}

func (m *InodeToPath) lookupWithFSID(path, resourceID, fsID string, nlink uint32, isDir bool, size int64, mtime time.Time) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino := m.ensureInodeWithIdentityLocked(path, resourceID, fsID, nlink, isDir, size, mtime)
	m.byInode[ino].Nlookup++
	return ino
}

func (m *InodeToPath) SetPublishedFSID(ino uint64, fsID string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry := m.byInode[ino]; entry != nil && !entry.OverlayRetired && entry.PublishedFSID != fsID {
		m.unindexLocked(entry)
		entry.PublishedFSID = fsID
		if !entry.IsDir && entry.ResourceID != "" {
			m.byID[inodeIdentity{fsID, entry.ResourceID}] = ino
		}
	}
}

// EnsureInode returns the inode for the given path, allocating one if it does
// not exist. Unlike Lookup, it does NOT increment the Nlookup counter. Use
// this for readdir entries where the kernel does not track a lookup reference.
func (m *InodeToPath) EnsureInode(path string, isDir bool, size int64, mtime time.Time) uint64 {
	return m.EnsureInodeWithIdentity(path, "", 0, isDir, size, mtime)
}

// EnsureInodeWithIdentity is like EnsureInode, but preserves hardlink identity
// for non-directory entries when resourceID is known.
func (m *InodeToPath) EnsureInodeWithIdentity(path, resourceID string, nlink uint32, isDir bool, size int64, mtime time.Time) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ensureInodeWithIdentityLocked(path, resourceID, "", nlink, isDir, size, mtime)
}

func (m *InodeToPath) ensureInodeWithIdentityLocked(path, resourceID, fsID string, nlink uint32, isDir bool, size int64, mtime time.Time) uint64 {
	if ino := m.reusableInoAtLocked(path, resourceID, fsID, isDir); ino != 0 {
		entry := m.byInode[ino]
		m.updateEntryLocked(entry, path, resourceID, nlink, isDir, size, mtime)
		return ino
	}
	if key := inodeResourceKey(resourceID, isDir); key != "" {
		if entry := m.byInode[m.byID[inodeIdentity{fsID, key}]]; entry != nil && !entry.OverlayRetired {
			ino := entry.Ino
			m.addPathLocked(entry, path)
			m.updateEntryLocked(entry, path, resourceID, nlink, isDir, size, mtime)
			return ino
		}
	}

	ino := m.nextIno
	m.nextIno++

	entry := &InodeEntry{
		Ino:           ino,
		Path:          path,
		Paths:         map[string]struct{}{path: {}},
		ResourceID:    resourceID,
		PublishedFSID: fsID,
		Nlink:         nlink,
		IsDir:         isDir,
		Nlookup:       0, // no kernel lookup reference yet
		Size:          size,
		Mtime:         mtime,
	}
	if entry.Nlink == 0 && !entry.IsDir {
		entry.Nlink = 1
	}
	m.byInode[ino] = entry
	m.byPath[path] = ino
	if key := inodeResourceKey(resourceID, isDir); key != "" {
		m.byID[inodeIdentity{fsID, key}] = ino
	}
	m.chargeEntry()
	return ino
}

// CurrentMetaSeq returns the current monotonic metadata mutation sequence.
// Directory handles capture this before building a listing snapshot so later
// replays of that snapshot cannot clobber newer revisions, sizes, or chmods.
func (m *InodeToPath) CurrentMetaSeq() uint64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	seq := m.metaClock
	m.mu.RUnlock()
	return seq
}

func (m *InodeToPath) bumpMetaLocked(entry *InodeEntry) {
	if entry == nil {
		return
	}
	m.metaClock++
	entry.metaSeq = m.metaClock
}

// EnsureInodeFromListing atomically resolves or allocates the inode for a
// directory listing entry and applies its observed metadata under a single
// lock acquisition. When an existing inode for the same object already carries
// a newer committed revision or a metadata mutation newer than snapshotSeq
// (for example a local append or chmod after the listing snapshot was taken),
// the stale listing row's size, revision, mode, and mtime are rejected as a
// unit so size and revision can never split into a mismatched pair.
func (m *InodeToPath) EnsureInodeFromListing(path string, a *fs.Attr, snapshotSeq uint64) (ino uint64, size int64, rev int64, mode uint32, hasMode bool) {
	if m == nil || a == nil {
		return 0, 0, 0, 0, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ensureInodeFromListingLocked(path, a, snapshotSeq)
}

func (m *InodeToPath) ensureInodeFromListingLocked(path string, a *fs.Attr, snapshotSeq uint64) (ino uint64, size int64, rev int64, mode uint32, hasMode bool) {
	isDir := a.IsDir()
	resKey := inodeResourceKey(a.ResourceID, isDir)
	var entry *InodeEntry
	if existing := m.reusableInoAtLocked(path, a.ResourceID, a.PublishedFSID, isDir); existing != 0 {
		ino = existing
		entry = m.byInode[ino]
	} else if existing := m.byInode[m.byID[inodeIdentity{a.PublishedFSID, resKey}]]; resKey != "" && existing != nil && !existing.OverlayRetired {
		ino, entry = existing.Ino, existing
		m.addPathLocked(entry, path)
	}

	if entry != nil {
		sameObj := entry.IsDir == isDir && !identityReplacedLocked(entry, resKey)
		revStale := sameObj && entry.Revision > 0 && (a.Rev == 0 || a.Rev < entry.Revision)
		seqStale := sameObj && snapshotSeq > 0 && entry.metaSeq > snapshotSeq && (a.Rev == 0 || a.Rev <= entry.Revision)
		invStale := sameObj && snapshotSeq > 0 && entry.invalidatedSeq > snapshotSeq
		if revStale || seqStale || invStale {
			// Preserve coherent (Size, Revision, Mode, Mtime) on the inode;
			// only fill missing owner/extent metadata and keep path alias linked.
			m.addPathLocked(entry, path)
			applyMissingOwnerLocked(entry, a)
			if entry.ExtentIno == 0 && a.ExtentIno != 0 {
				entry.ExtentIno = a.ExtentIno
			}
			return ino, entry.Size, entry.Revision, entry.Mode, entry.HasMode
		}

		// Preserve live non-zero inode size over a lagging zero-size listing row,
		// except when the row carries a verified newer revision (either strictly
		// above a positive stored revision, or a fresh post-invalidation listing
		// carrying a positive revision after InvalidateRevision cleared Revision to 0).
		applySize := a.Size
		newerVerifiedRev := sameObj && a.Rev > 0 &&
			((entry.Revision > 0 && a.Rev > entry.Revision) ||
				(entry.Revision == 0 && entry.invalidatedSeq > 0 && (snapshotSeq == 0 || snapshotSeq >= entry.invalidatedSeq)))
		localMutatedAfterSnap := sameObj && snapshotSeq > 0 && entry.metaSeq > snapshotSeq
		if sameObj && applySize == 0 && entry.Size > 0 && !newerVerifiedRev {
			applySize = entry.Size
		}
		if localMutatedAfterSnap && applySize < entry.Size {
			// A local mutation (such as UpdateSize on an uncommitted write)
			// raised entry.Size after this listing snapshot was taken; do not
			// let the pre-write listing shrink it back down.
			applySize = entry.Size
		}
		m.updateEntryLocked(entry, path, a.ResourceID, a.Nlink, isDir, applySize, a.Mtime)
		if !isDir && (newerVerifiedRev || !sameObj) && (!localMutatedAfterSnap || applySize >= entry.Size) {
			// updateEntryLocked refuses to shrink extent-backed inodes against
			// lagging size=0 rows, so explicitly apply accepted newer-revision
			// or replaced-object sizes when no later local mutation raised it.
			entry.Size = applySize
		}
		applyMissingOwnerLocked(entry, a)
		if a.Rev > 0 {
			entry.Revision = a.Rev
		}
		if a.ExtentIno != 0 {
			entry.ExtentIno = a.ExtentIno
		}
		entry.Mode = normalizeObservedModeLocked(entry, true, a)
		entry.HasMode = true
		entry.ProjectedDir = a.IsProjectedDirectory()
		return ino, entry.Size, entry.Revision, entry.Mode, entry.HasMode
	}

	ino = m.nextIno
	m.nextIno++
	entry = &InodeEntry{
		Ino:           ino,
		Path:          path,
		Paths:         map[string]struct{}{path: {}},
		ResourceID:    a.ResourceID,
		PublishedFSID: a.PublishedFSID,
		ProjectedDir:  a.IsProjectedDirectory(),
		Nlink:         a.Nlink,
		IsDir:         isDir,
		Nlookup:       0,
		Size:          a.Size,
		Mtime:         a.Mtime,
		Revision:      a.Rev,
		ExtentIno:     a.ExtentIno,
	}
	if entry.Nlink == 0 && !entry.IsDir {
		entry.Nlink = 1
	}
	applyMissingOwnerLocked(entry, a)
	entry.Mode = normalizeObservedModeLocked(entry, false, a)
	entry.HasMode = true
	m.byInode[ino] = entry
	m.byPath[path] = ino
	if resKey != "" {
		m.byID[inodeIdentity{a.PublishedFSID, resKey}] = ino
	}
	m.chargeEntry()
	return ino, entry.Size, entry.Revision, entry.Mode, entry.HasMode
}

// ApplyObservedOpenStat atomically persists size, revision, mode, extent inode,
// and missing ownership from FS.Open's fallback OpGetAttr under one lock
// acquisition. When an intervening commit/landing or invalidation superseded
// beforeSeq (or the inode already holds a newer revision for the same object),
// the stale size/revision pair is rejected as a unit so OpenAttr never pairs
// an older size with a newer revision.
func (m *InodeToPath) ApplyObservedOpenStat(ino uint64, a *fs.Attr, beforeSeq uint64, fallbackUid, fallbackGid uint32) (mode uint32, uid, gid uint32) {
	uid, gid = fallbackUid, fallbackGid
	if a != nil {
		mode = a.Mode & 0o777
		if a.HasUID || (a.HasOwner && !a.HasGID) {
			uid = a.Uid
		}
		if a.HasGID || (a.HasOwner && !a.HasUID) {
			gid = a.Gid
		}
	}
	if m == nil || ino == 0 || a == nil {
		return mode, uid, gid
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.OverlayRetired || entry.Detached || publishedIdentityChanged(entry.ResourceID, entry.PublishedFSID, a.ResourceID, a.PublishedFSID) {
		return mode, uid, gid
	}
	isDir := a.IsDir()
	resKey := inodeResourceKey(a.ResourceID, isDir)
	sameObj := entry.IsDir == isDir && !identityReplacedLocked(entry, resKey)
	revStale := sameObj && entry.Revision > 0 && (a.Rev == 0 || a.Rev < entry.Revision)
	seqStale := sameObj && beforeSeq > 0 && entry.metaSeq > beforeSeq && (a.Rev == 0 || a.Rev <= entry.Revision)
	invStale := sameObj && beforeSeq > 0 && entry.invalidatedSeq > beforeSeq

	applyMissingOwnerLocked(entry, a)
	if entry.HasUID {
		uid = entry.Uid
	}
	if entry.HasGID {
		gid = entry.Gid
	}
	if revStale || seqStale || invStale {
		if entry.ExtentIno == 0 && a.ExtentIno != 0 {
			entry.ExtentIno = a.ExtentIno
		}
		if entry.HasMode {
			return entry.Mode & 0o777, uid, gid
		}
		if invStale {
			return normalizeObservedModeLocked(entry, true, a) & 0o777, uid, gid
		}
		entry.Mode = normalizeObservedModeLocked(entry, true, a)
		entry.HasMode = true
		return entry.Mode & 0o777, uid, gid
	}

	m.updateEntryLocked(entry, entry.Path, a.ResourceID, a.Nlink, isDir, a.Size, a.Mtime)
	if !isDir {
		// This observation already passed staleness checks; apply its exact
		// size even when shrinking an extent-backed inode so OpenAttr pairs
		// the accepted revision with its matching size.
		entry.Size = a.Size
	}
	if a.Rev > 0 {
		entry.Revision = a.Rev
	}
	if a.ExtentIno != 0 {
		entry.ExtentIno = a.ExtentIno
	}
	entry.Mode = normalizeObservedModeLocked(entry, true, a)
	entry.HasMode = true
	m.bumpMetaLocked(entry)
	return entry.Mode & 0o777, uid, gid
}

// ApplyObservedAttr atomically persists mode, revision, extent inode, and
// missing ownership from an authoritative stat (Lookup/GetAttr/Open) under one
// lock acquisition so concurrent commits cannot be overwritten by a stale copy.
func (m *InodeToPath) ApplyObservedAttr(ino uint64, a *fs.Attr) {
	if m == nil || ino == 0 || a == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.OverlayRetired || entry.Detached || publishedIdentityChanged(entry.ResourceID, entry.PublishedFSID, a.ResourceID, a.PublishedFSID) {
		return
	}
	applyMissingOwnerLocked(entry, a)
	if a.Rev > 0 {
		sameObj := entry.IsDir == a.IsDir() && !identityReplacedLocked(entry, inodeResourceKey(a.ResourceID, a.IsDir()))
		if !sameObj || entry.Revision == 0 || a.Rev >= entry.Revision {
			entry.Revision = a.Rev
		}
	}
	if a.ExtentIno != 0 {
		entry.ExtentIno = a.ExtentIno
	}
	entry.Mode = normalizeObservedModeLocked(entry, true, a)
	entry.HasMode = true
}

func applyMissingOwnerLocked(entry *InodeEntry, a *fs.Attr) {
	hasUID, hasGID := ownerPresence(a)
	if hasUID && !entry.HasUID {
		entry.Uid = a.Uid
		entry.HasUID = true
	}
	if hasGID && !entry.HasGID {
		entry.Gid = a.Gid
		entry.HasGID = true
	}
}

func normalizeObservedModeLocked(entry *InodeEntry, hasEntry bool, a *fs.Attr) uint32 {
	mode := a.Mode
	if mode&syscall.S_IFMT == 0 || mode&syscall.S_IFMT == syscall.S_IFREG {
		if a.Kind == fs.KindSymlink {
			mode = syscall.S_IFLNK | mode&0o777
		}
	}
	if mode&syscall.S_IFMT == 0 {
		if hasEntry && entry.HasMode && entry.Mode&syscall.S_IFMT != 0 {
			mode |= entry.Mode & syscall.S_IFMT
		} else if a.IsDir() {
			mode |= syscall.S_IFDIR
		} else if a.Kind == fs.KindSymlink {
			mode |= syscall.S_IFLNK
		} else {
			mode |= syscall.S_IFREG
		}
	} else if mode&syscall.S_IFMT == syscall.S_IFREG && hasEntry && entry.HasMode {
		switch entry.Mode & syscall.S_IFMT {
		case syscall.S_IFLNK, syscall.S_IFIFO, syscall.S_IFCHR,
			syscall.S_IFBLK, syscall.S_IFSOCK, syscall.S_IFDIR:
			mode = entry.Mode&syscall.S_IFMT | mode&0o777
		}
	}
	// Preserve mount-local SUID/SGID/sticky bits when the server's 0o777
	// permission bits still match the recorded entry.
	if hasEntry && entry.HasMode && entry.Mode&0o7000 != 0 && mode&0o7000 == 0 && entry.Mode&0o777 == mode&0o777 {
		mode |= entry.Mode & 0o7000
	}
	return mode
}

// emitListingInode keeps stale listing rows from replacing a published lookup.
// Ordinary pages reuse their snapshot inode (#918); only a successful plus
// emission grants a kernel lookup reference.
func (m *InodeToPath) emitListingInode(path string, row *fs.Entry, snapshotSeq uint64, plus bool, emit func(uint64) bool) (uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if live := m.byInode[m.byPath[path]]; live != nil && fs.HasPublishedFSIdentity(live.ResourceID, live.PublishedFSID) {
		return 0, emit(0)
	}
	ino := row.Ino
	if inode := m.byInode[ino]; inode != nil && inode.OverlayRetired {
		return 0, emit(0)
	}
	if ino == 0 || (plus && m.byInode[ino] == nil) {
		var size, rev int64
		var mode uint32
		var hasMode bool
		ino, size, rev, mode, hasMode = m.ensureInodeFromListingLocked(path, &row.Attr, snapshotSeq)
		row.Ino, row.Attr.Size = ino, size
		if rev > 0 {
			row.Attr.Rev = rev
		}
		if hasMode {
			row.Attr.Mode = mode
		}
	}
	emitted := emit(ino)
	if plus && emitted {
		m.byInode[ino].Nlookup++
	}
	return ino, emitted
}

// EnsureInodeNoUpdate returns the inode for path, allocating one if needed.
// Unlike EnsureInode, an existing mapping is returned without mutating its
// cached metadata. Use this when recovering stale snapshot references.
func (m *InodeToPath) EnsureInodeNoUpdate(path string, isDir bool, size int64, mtime time.Time) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	if ino := m.reusableInoAtLocked(path, "", "", isDir); ino != 0 {
		return ino
	}

	ino := m.nextIno
	m.nextIno++

	entry := &InodeEntry{
		Ino:     ino,
		Path:    path,
		Paths:   map[string]struct{}{path: {}},
		IsDir:   isDir,
		Nlink:   1,
		Nlookup: 0,
		Size:    size,
		Mtime:   mtime,
	}
	m.byInode[ino] = entry
	m.byPath[path] = ino
	m.chargeEntry()
	return ino
}

// IncrementLookup adds one kernel lookup reference to an existing inode.
// Returns false if the inode does not exist.
func (m *InodeToPath) IncrementLookup(ino uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return false
	}
	entry.Nlookup++
	return true
}

// GetPath returns the path associated with the given inode number. The second
// return value is false if the inode is not found.
func (m *InodeToPath) GetPath(ino uint64) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return "", false
	}
	// Shared path-resolution contract for every inode-addressed operation:
	// a detached tombstone owns no name — its recorded Path names an object
	// it no longer owns (and a later reclaim can hand that name to yet
	// another object). Name-level callers answer ENOENT; only operations
	// served through a live descriptor may continue, via the handle's own
	// recorded path.
	if entry.Detached {
		return "", false
	}
	return entry.Path, true
}

// CollectDetached releases an already-detached entry once its kernel
// lookup references AND live descriptor references have both ended. The
// descriptor release paths (FS.Release / FS.ReleaseDir) call it: the final
// FORGET may have arrived before the detach, so nothing else would reap
// the tombstone.
func (m *InodeToPath) CollectDetached(ino uint64) {
	if ino == 1 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.byInode[ino]
	if !ok || !entry.Detached || entry.Nlookup > 0 {
		return
	}
	if shouldKeepForgetMapping(entry) {
		return
	}
	if m.HasLiveUse != nil && m.HasLiveUse(ino) {
		return
	}
	m.removeEntryLocked(ino, entry)
}

// GetInode returns the inode number associated with the given path. The second
// return value is false if the path is not found.
func (m *InodeToPath) GetInode(path string) (uint64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	ino, ok := m.byPath[path]
	return ino, ok
}

// GetRevision reads the revision without copying the inode's paths or metadata.
// Zero means either no known server revision or no inode entry.
func (m *InodeToPath) GetRevision(ino uint64) int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if entry := m.byInode[ino]; entry != nil {
		return entry.Revision
	}
	return 0
}

// GetEntry returns a copy of the InodeEntry for the given inode number. A copy
// is returned to avoid data races. The second return value is false if the
// inode is not found.
func (m *InodeToPath) GetEntry(ino uint64) (*InodeEntry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return nil, false
	}
	return copyInodeEntryLocked(entry), true
}

// DirInodesUnderPrefix returns the inode numbers of directories mapped at
// dirPath or strictly beneath dirPath+"/".
func (m *InodeToPath) DirInodesUnderPrefix(dirPath string) []uint64 {
	if m == nil || dirPath == "" {
		return nil
	}
	sub := strings.TrimSuffix(dirPath, "/") + "/"
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []uint64
	for ino, e := range m.byInode {
		if e == nil || !e.IsDir {
			continue
		}
		if e.Path == dirPath || strings.HasPrefix(e.Path, sub) {
			out = append(out, ino)
		}
	}
	return out
}

// LookupCount returns the current kernel positive lookup reference count for
// ino, or 0 if ino is absent or unreferenced.
func (m *InodeToPath) LookupCount(ino uint64) int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.Nlookup <= 0 {
		return 0
	}
	return entry.Nlookup
}

// ForgetReclaim atomically decrements Nlookup for ino under m.mu and returns
// a snapshot of the entry with droppedToZero == true iff ino != 1 and Nlookup
// reached <= 0 during this call. When keepMapping is true (or
// shouldKeepForgetMapping applies), the inode/path mapping is retained with
// Nlookup clamped to 0.
func (m *InodeToPath) ForgetReclaim(ino uint64, nlookup uint64, keepMapping bool) (*InodeEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return nil, false
	}

	entry.Nlookup -= int64(nlookup)
	if entry.Nlookup > 0 || ino == 1 {
		return nil, false
	}
	snap := copyInodeEntryLocked(entry)
	if m.keepForgottenLocked(entry, keepMapping) {
		entry.Nlookup = 0
		return snap, true
	}
	m.removeEntryLocked(ino, entry)
	return snap, true
}

// Forget decrements the Nlookup count for the given inode by nlookup. Some
// visible mappings are retained after lookup refs drop so later lookups can
// preserve POSIX inode identity and local owner metadata across rename.
func (m *InodeToPath) Forget(ino uint64, nlookup uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return
	}

	entry.Nlookup -= int64(nlookup)
	if entry.Nlookup <= 0 && ino != 1 {
		if m.keepForgottenLocked(entry, false) {
			entry.Nlookup = 0
			return
		}
		m.removeEntryLocked(ino, entry)
	}
}

func (m *InodeToPath) keepForgottenLocked(entry *InodeEntry, keepMapping bool) bool {
	if entry.OverlayRetired {
		return m.HasLiveUse != nil && m.HasLiveUse(entry.Ino)
	}
	return keepMapping || shouldKeepForgetMapping(entry)
}

// shouldKeepForgetMapping reports whether an entry whose last kernel lookup
// reference is being forgotten must stay in the table anyway: it still owns
// a name (a later LOOKUP on that path must find the same identity), or a
// retention flag deliberately pins it.
func shouldKeepForgetMapping(entry *InodeEntry) bool {
	if entry == nil || entry.OverlayRetired {
		return false
	}
	// A tombstone — its last name was detached to a different-kind object
	// (detachPathLocked) or removed under live handles — owns no name
	// anymore. Once the kernel's last reference is forgotten nothing can
	// reach it: release it instead of keeping a pathless entry forever.
	// JuiceFS-backed inodes keep their identity mapping (rule below).
	if entry.Unlinked && len(entry.Paths) == 0 && entry.ExtentIno == 0 {
		return false
	}
	if entry.IsDir || entry.ResourceID != "" {
		// A pathless entry has nothing left to serve once the kernel's last
		// reference is forgotten — release it instead of leaking one entry
		// per replaced directory.
		return entry.Path != ""
	}
	if entry.HasUID || entry.HasGID {
		return true
	}
	// JuiceFS uses the juicefs inode as the FUSE nodeid, so Forget cannot
	// drop the identity. Dat9FS allocates its own nodeids and must keep the
	// juicefs Ino mapping (and last known length) across kernel Forget.
	if entry.ExtentIno != 0 {
		return true
	}
	// Metadata-only special nodes (FIFO/CHR/BLK/SOCK) have no other
	// backing: the identity must survive kernel Forget.
	return entry.HasMode && entry.Mode&0170000 != syscall.S_IFREG &&
		entry.Mode&0170000 != 0 && entry.Mode&0170000 != syscall.S_IFDIR &&
		entry.Mode&0170000 != syscall.S_IFLNK
}

// ForgetKeepMapping decrements the kernel lookup count without removing the
// inode/path mapping. Use this when a regular file is still represented by
// local open or pending state even though the kernel dropped its lookup ref.
func (m *InodeToPath) ForgetKeepMapping(ino uint64, nlookup uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return
	}
	entry.Nlookup -= int64(nlookup)
	if entry.Nlookup < 0 {
		entry.Nlookup = 0
	}
}

// RemoveFileIfUnreferenced removes a regular-file mapping only when the kernel
// no longer holds lookup refs. Directory and root mappings are intentionally
// preserved because later directory operations may still reference them.
func (m *InodeToPath) RemoveFileIfUnreferenced(ino uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return false
	}
	if ino == 1 || entry.IsDir || entry.Nlookup > 0 {
		return false
	}
	m.removeEntryLocked(ino, entry)
	return true
}

// AddAlias maps path to an existing inode and increments its lookup count for
// the new kernel dentry returned by a successful FUSE Link call.
func (m *InodeToPath) AddAlias(ino uint64, path, resourceID string, nlink uint32, isDir bool, size int64, mtime time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.OverlayRetired {
		return false
	}
	if replaced, exists := m.byPath[path]; exists && replaced != ino {
		m.removePathLocked(path, false, false)
	}
	m.addPathLocked(entry, path)
	entry.Path = path
	entry.Nlookup++
	m.updateEntryLocked(entry, path, resourceID, nlink, isDir, size, mtime)
	return true
}

// AddAliasIfAbsent maps path to an existing inode only when path is still free.
func (m *InodeToPath) AddAliasIfAbsent(ino uint64, path, resourceID string, nlink uint32, isDir bool, size int64, mtime time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.byPath[path]; exists {
		return false
	}
	entry, ok := m.byInode[ino]
	if !ok || entry.OverlayRetired {
		return false
	}
	m.addPathLocked(entry, path)
	entry.Path = path
	entry.Nlookup++
	m.updateEntryLocked(entry, path, resourceID, nlink, isDir, size, mtime)
	return true
}

// SetExtentIno records the JuiceFS inode for a FUSE inode. Hardlink aliases
// share the FUSE inode, so one update covers every path.
func (m *InodeToPath) SetExtentIno(ino uint64, extentIno uint64) {
	if m == nil || extentIno == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry, ok := m.byInode[ino]; ok {
		entry.ExtentIno = extentIno
		m.bumpMetaLocked(entry)
	}
}

// ClearExtentIno drops the JuiceFS inode recorded for a FUSE inode. Callers
// use it when the path stops being the extent file that inode belonged to.
func (m *InodeToPath) ClearExtentIno(ino uint64) {
	if m == nil || ino == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry, ok := m.byInode[ino]; ok {
		entry.ExtentIno = 0
	}
}

// FindByExtentIno returns the FUSE inode that already owns this JuiceFS
// inode, so Lookup after rename/hardlink reuses the same nodeid.
func (m *InodeToPath) FindByExtentIno(extentIno uint64) (uint64, bool) {
	if m == nil || extentIno == 0 {
		return 0, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for ino, entry := range m.byInode {
		if entry != nil && !entry.IsDir && entry.ExtentIno == extentIno {
			return ino, true
		}
	}
	return 0, false
}

// FindPathInDir locates a child by basename under dir, ignoring extra slashes
// so finishLocalRename still finds the source after childPath normalization.
func (m *InodeToPath) FindPathInDir(dir, name string) (uint64, string, bool) {
	if m == nil || name == "" {
		return 0, "", false
	}
	dir = path.Clean("/" + strings.TrimPrefix(strings.TrimSuffix(dir, "/"), "/"))
	if dir == "." {
		dir = "/"
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for p, ino := range m.byPath {
		trimmed := strings.TrimSuffix(p, "/")
		if path.Base(trimmed) != name {
			continue
		}
		parent := path.Dir(trimmed)
		if parent == "." {
			parent = "/"
		}
		if parent == dir {
			return ino, p, true
		}
	}
	return 0, "", false
}

// FindByBaseName returns the unique path with this basename. pjdfstest
// names are unique hashes; rename can then find the source even when the
// parent path string does not match GetPath.
func (m *InodeToPath) FindByBaseName(name string) (uint64, string, bool) {
	if m == nil || name == "" || name == "/" || name == "." {
		return 0, "", false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	found := 0
	var ino uint64
	var pth string
	for p, i := range m.byPath {
		if path.Base(strings.TrimSuffix(p, "/")) != name {
			continue
		}
		found++
		ino, pth = i, p
		if found > 1 {
			return 0, "", false
		}
	}
	if found != 1 {
		return 0, "", false
	}
	return ino, pth, true
}

// SetIdentity records a stable resource identity for an existing inode.
func (m *InodeToPath) SetIdentity(ino uint64, resourceID string, nlink uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.OverlayRetired {
		return
	}
	m.setIdentityLocked(entry, resourceID)
	if nlink > 0 {
		entry.Nlink = nlink
	}
}

// adoptCreatedResource records a commit echo only for its still-bound local inode.
func (m *InodeToPath) adoptCreatedResource(path string, ino uint64, id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.byInode[ino]
	if id == "" || m.byPath[path] != ino || e == nil || e.Detached || e.IsDir || e.OverlayRetired || e.PublishedFSID != "" ||
		(e.ResourceID != "" && e.ResourceID != id) {
		return false
	}
	if existing := m.byID[inodeIdentity{"", id}]; existing != 0 && existing != ino {
		return false
	}
	m.setIdentityLocked(e, id)
	e.createdResourceID = id
	return true
}

// UpdateLinkCount updates the known hardlink count for an inode.
func (m *InodeToPath) UpdateLinkCount(ino uint64, nlink uint32) {
	if nlink == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Nlink = nlink
	}
}

// AdjustLinkCount atomically adjusts the known link count for an inode.
func (m *InodeToPath) AdjustLinkCount(ino uint64, delta int32) (*InodeEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok || !entry.IsDir {
		return nil, false
	}
	nlink := entry.Nlink
	if nlink == 0 {
		nlink = 2
	}
	next := int64(nlink) + int64(delta)
	if next < 2 {
		next = 2
	}
	entry.Nlink = uint32(next)
	return copyInodeEntryLocked(entry), true
}

// UpdateSize updates the size of the entry identified by the given inode.
func (m *InodeToPath) UpdateSize(ino uint64, size int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Size = size
		m.bumpMetaLocked(entry)
	}
}

// UpdateMtime updates the mtime of the entry identified by the given inode.
// This is the user-mutation variant: the new time is authoritative, so any
// armed local time override is cleared.
func (m *InodeToPath) UpdateMtime(ino uint64, mtime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Mtime = mtime
		entry.MtimeOverride = nil
	}
}

// UpdateAtime updates the atime of the entry identified by the given inode.
// This is the user-mutation variant: the new time is authoritative, so any
// armed local time override is cleared.
func (m *InodeToPath) UpdateAtime(ino uint64, atime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Atime = atime
		entry.AtimeOverride = nil
	}
}

// SetLocalMtime records an mtime explicitly requested via SetAttr and arms
// the local override so derived refreshes (commit completion, stat, listings)
// cannot clobber it until the next local mutation clears it.
func (m *InodeToPath) SetLocalMtime(ino uint64, mtime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Mtime = mtime
		t := mtime
		entry.MtimeOverride = &t
	}
}

// SetLocalAtime records an atime explicitly requested via SetAttr and arms
// the local override so derived refreshes cannot clobber it.
func (m *InodeToPath) SetLocalAtime(ino uint64, atime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Atime = atime
		t := atime
		entry.AtimeOverride = &t
	}
}

// MtimeOverride returns the armed local mtime override, if any.
func (m *InodeToPath) MtimeOverride(ino uint64) (time.Time, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.MtimeOverride == nil {
		return time.Time{}, false
	}
	return *entry.MtimeOverride, true
}

// HasMtimeOverride reports whether a local mtime override is armed.
func (m *InodeToPath) HasMtimeOverride(ino uint64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	return ok && entry.MtimeOverride != nil
}

// HasAtimeOverride reports whether a local atime override is armed.
func (m *InodeToPath) HasAtimeOverride(ino uint64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	return ok && entry.AtimeOverride != nil
}

// UpdateMtimeDerived updates the mtime from a derived source (async commit
// completion, remote stat refresh). An armed local override wins.
func (m *InodeToPath) UpdateMtimeDerived(ino uint64, mtime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.MtimeOverride != nil {
		return
	}
	entry.Mtime = mtime
}

// ClearLocalTimes drops any armed local time overrides without changing the
// current times. It marks the canonical user-mutation point (a local data
// write/truncate, see markDirtySize): later commit settles and stat
// refreshes become authoritative again, so utimensat-then-write cannot leave
// the mtime frozen at the explicitly requested value.
func (m *InodeToPath) ClearLocalTimes(ino uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		clearTimeOverridesLocked(entry)
	}
}

// MarkDataMutation is the local data-write boundary (v1 markDirtySize): a
// successful Write (or the chain's fallback write path) drops the explicit
// times a prior utimens/SetAttr armed and forgets the user-set mtime, so the
// post-landing server mtime governs again. Without it, a same-length
// overwrite kept serving the old explicit mtime forever (size+mtime
// incremental tools saw no change).
func (m *InodeToPath) MarkDataMutation(ino uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return
	}
	if entry.MtimeOverride != nil {
		// The override WAS the served mtime; drop it so the landed stat
		// (or fillAttr's now fallback) provides the new one.
		entry.Mtime = time.Time{}
	}
	clearTimeOverridesLocked(entry)
	m.bumpMetaLocked(entry)
}

// clearTimeOverridesLocked drops both local time overrides on an entry the
// caller holds locked. Used at every point where the inode's object or
// mutation history invalidates explicitly SetAttr'd times: local data
// mutations, kind changes, and remote identity replacements.
func clearTimeOverridesLocked(entry *InodeEntry) {
	entry.MtimeOverride = nil
	entry.AtimeOverride = nil
}

// localTimeOverrides is a snapshot of the armed local time overrides. The
// pointed-to values are immutable once published, so sharing the pointers
// is safe.
type localTimeOverrides struct {
	mtime *time.Time
	atime *time.Time
}

// SnapshotLocalTimes captures the armed local time overrides as a rollback
// point. A write-sync attempt clears them at its dirty-mutation hook; if
// the write fails and the content rolls back, the snapshot re-arms them.
func (m *InodeToPath) SnapshotLocalTimes(ino uint64) *localTimeOverrides {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	if !ok || (entry.MtimeOverride == nil && entry.AtimeOverride == nil) {
		return nil
	}
	return &localTimeOverrides{mtime: entry.MtimeOverride, atime: entry.AtimeOverride}
}

// RestoreLocalTimes re-arms overrides from a snapshot taken before a failed
// mutation. A slot armed after the snapshot (a newer concurrent utimensat)
// wins and is kept; a nil snapshot is a no-op.
func (m *InodeToPath) RestoreLocalTimes(ino uint64, snap *localTimeOverrides) {
	if snap == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return
	}
	if snap.mtime != nil && entry.MtimeOverride == nil {
		entry.MtimeOverride = snap.mtime
	}
	if snap.atime != nil && entry.AtimeOverride == nil {
		entry.AtimeOverride = snap.atime
	}
}

// ReplacesIdentity reports whether binding the observed resourceID/isDir to
// the inode would replace a known identity — i.e. a different drive9 object
// (kind change or both resource ids known and different) now owns the path.
func (m *InodeToPath) ReplacesIdentity(ino uint64, resourceID string, isDir bool) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return false
	}
	if entry.IsDir != isDir {
		return true
	}
	return identityReplacedLocked(entry, inodeResourceKey(resourceID, isDir))
}

func (m *InodeToPath) unindexLocked(entry *InodeEntry) {
	key := inodeIdentity{entry.PublishedFSID, entry.ResourceID}
	if entry.ResourceID != "" && m.byID[key] == entry.Ino {
		delete(m.byID, key)
	}
}

// dropIdentityLocked removes the identity index entry for an object that no
// longer owns this inode, so a stale byID mapping cannot rejoin the inode
// from the old resource id at another path.
func (m *InodeToPath) dropIdentityLocked(entry *InodeEntry) {
	if entry.ResourceID != "" {
		m.unindexLocked(entry)
		entry.ResourceID = ""
		entry.createdResourceID = ""
	}
}

// SetIdentityWithKind is SetIdentity with the object kind of the incoming
// observation. A kind change or a known-and-different resource id means a
// different drive9 object now owns this inode: the old identity index entry
// and the previous object's explicit time overrides are dropped so the
// replacement's metadata is adopted.
func (m *InodeToPath) SetIdentityWithKind(ino uint64, resourceID string, nlink uint32, isDir bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok || entry.OverlayRetired {
		return
	}
	if entry.IsDir != isDir || identityReplacedLocked(entry, inodeResourceKey(resourceID, isDir)) {
		m.dropIdentityLocked(entry)
		clearTimeOverridesLocked(entry)
	}
	entry.IsDir = isDir
	m.setIdentityLocked(entry, resourceID)
	if nlink > 0 {
		entry.Nlink = nlink
	}
}

// UpdateCtime updates the ctime of the entry identified by the given inode.
func (m *InodeToPath) UpdateCtime(ino uint64, ctime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Ctime = ctime
	}
}

func (m *InodeToPath) setProjectedDir(ino uint64, projected bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry := m.byInode[ino]; entry != nil {
		entry.ProjectedDir = projected
	}
}

// UpdateOwner updates the uid/gid of the entry identified by the given inode.
func (m *InodeToPath) UpdateOwner(ino uint64, uid, gid uint32, hasUID, hasGID bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		m.updateInodeOwnerLocked(entry, uid, gid, hasUID, hasGID)
	}
}

func (m *InodeToPath) updateInodeOwnerLocked(entry *InodeEntry, uid, gid uint32, hasUID, hasGID bool) {
	if hasUID {
		entry.Uid = uid
		entry.HasUID = true
	}
	if hasGID {
		entry.Gid = gid
		entry.HasGID = true
	}
	if hasUID || hasGID {
		m.bumpMetaLocked(entry)
	}
}

// UpdateRevision updates the server revision of the entry identified by ino.
func (m *InodeToPath) UpdateRevision(ino uint64, revision int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Revision = revision
		if revision > 0 {
			m.bumpMetaLocked(entry)
		}
	}
}

// InvalidateRevision clears an inode's cached revision on EventInvalidated and
// records an invalidation sequence so directory snapshots captured before the
// invalidation cannot restore stale pre-invalidation revisions or sizes.
func (m *InodeToPath) InvalidateRevision(ino uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Revision = 0
		m.bumpMetaLocked(entry)
		entry.invalidatedSeq = entry.metaSeq
	}
}

// UpdateMode updates the permission bits of the entry identified by ino.
func (m *InodeToPath) UpdateMode(ino uint64, mode uint32) {
	m.SetModeState(ino, mode, true)
}

// ClearMode marks an inode's cached permission bits as non-authoritative
// (preserving file-type bits) so subsequent lookups/opens re-read the remote mode.
func (m *InodeToPath) ClearMode(ino uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Mode &= syscall.S_IFMT
		entry.HasMode = false
		m.bumpMetaLocked(entry)
	}
}

// RestoreMode restores an inode's cached permission bits to mode (preserving
// file-type bits) and keeps HasMode authoritative — used when reverting a
// rejected optimistic async chmod without forcing a remote directory stat.
func (m *InodeToPath) RestoreMode(ino uint64, mode uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Mode = (entry.Mode & syscall.S_IFMT) | (mode & 0o7777)
		entry.HasMode = true
		m.bumpMetaLocked(entry)
	}
}

// ModeRevertGen returns the per-inode async-chmod rollback generation.
func (m *InodeToPath) ModeRevertGen(ino uint64) uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if entry, ok := m.byInode[ino]; ok {
		return entry.modeRevertGen
	}
	return 0
}

// ModeRevertSeq returns the highest async-chmod sequence number reverted on ino.
func (m *InodeToPath) ModeRevertSeq(ino uint64) uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if entry, ok := m.byInode[ino]; ok {
		return entry.modeRevertSeq
	}
	return 0
}

// RecordModeRevert advances the per-inode async-chmod rollback generation and
// records seq (when non-zero and newer than previously recorded).
func (m *InodeToPath) RecordModeRevert(ino, seq uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.modeRevertGen++
		if seq > entry.modeRevertSeq {
			entry.modeRevertSeq = seq
		}
	}
}

// UpdateRdev updates the device number of the entry identified by ino.
func (m *InodeToPath) UpdateRdev(ino uint64, rdev uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Rdev = rdev
	}
}

// SetModeState updates both permission bits and whether they are authoritative.
func (m *InodeToPath) SetModeState(ino uint64, mode uint32, hasMode bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if entry, ok := m.byInode[ino]; ok {
		entry.Mode = mode
		entry.HasMode = hasMode
		m.bumpMetaLocked(entry)
	}
}

// Rename updates the path mapping when a file or directory is moved from
// oldPath to newPath. If the entry is a directory, all descendant entries
// whose paths have the prefix oldPath+"/" are also updated.
func (m *InodeToPath) Rename(oldPath, newPath string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	ino, ok := m.byPath[oldPath]
	if !ok {
		return
	}

	entry := m.byInode[ino]

	// Update the entry itself.
	delete(m.byPath, oldPath)
	if replacedIno, ok := m.byPath[newPath]; ok && replacedIno != ino {
		m.removePathLocked(newPath, true, true)
	}
	m.byPath[newPath] = ino
	if entry.Paths == nil {
		entry.Paths = make(map[string]struct{})
	}
	delete(entry.Paths, oldPath)
	entry.Paths[newPath] = struct{}{}
	entry.Path = newPath

	// If it is a directory, update all children with a matching prefix.
	if entry.IsDir {
		oldPrefix := oldPath + "/"
		// Collect children first to avoid modifying the map during iteration.
		type child struct {
			oldChildPath string
			childIno     uint64
		}
		var children []child
		for p, cIno := range m.byPath {
			if strings.HasPrefix(p, oldPrefix) {
				children = append(children, child{oldChildPath: p, childIno: cIno})
			}
		}
		for _, c := range children {
			newChildPath := newPath + "/" + strings.TrimPrefix(c.oldChildPath, oldPrefix)
			delete(m.byPath, c.oldChildPath)
			m.byPath[newChildPath] = c.childIno
			childEntry := m.byInode[c.childIno]
			if childEntry.Paths == nil {
				childEntry.Paths = make(map[string]struct{})
			}
			delete(childEntry.Paths, c.oldChildPath)
			childEntry.Paths[newChildPath] = struct{}{}
			childEntry.Path = newChildPath
		}
	}
}

// Snapshot returns a copy of all entries. The caller can iterate outside
// the lock, avoiding holding the read-lock during expensive callbacks
// (e.g. kernel inode/entry notifications).
func (m *InodeToPath) Snapshot() []InodeEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries := make([]InodeEntry, 0, len(m.byInode))
	for _, e := range m.byInode {
		cp := *e
		if e.Paths != nil {
			cp.Paths = make(map[string]struct{}, len(e.Paths))
			for p := range e.Paths {
				cp.Paths[p] = struct{}{}
			}
		}
		entries = append(entries, cp)
	}
	return entries
}

// Remove deletes the entry for the given path from both maps.
func (m *InodeToPath) Remove(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.removePathLocked(path, false, false)
}

// detachBindingPaths separates new directory lookups from inodes still held by old descriptors.
func (m *InodeToPath) detachBindingPaths(paths []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, path := range paths {
		if entry := m.byInode[m.byPath[path]]; entry != nil {
			m.detachPathLocked(entry, path)
		}
	}
}

type retiredOverlayAlias struct {
	path      string
	parentIno uint64
}

// retirePublishedForOverlay retires a published inode only if path still owns
// the expected identity. OPEN cannot identify which hardlink alias the caller
// used, so every alias of the old inode must revalidate together.
func (m *InodeToPath) retirePublishedForOverlay(path string, ino uint64, resourceID string) []retiredOverlayAlias {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.retirePublishedForOverlayLocked(path, ino, resourceID)
}

func (m *InodeToPath) retirePublishedForOverlayLocked(path string, ino uint64, resourceID string) []retiredOverlayAlias {
	entry := m.byInode[ino]
	if ino == 1 || m.byPath[path] != ino || entry == nil || entry.OverlayRetired ||
		entry.ResourceID != resourceID || !fs.HasPublishedFSIdentity(resourceID, entry.PublishedFSID) {
		return nil
	}

	aliases := make([]retiredOverlayAlias, 0, len(entry.Paths))
	for alias := range entry.Paths {
		if m.byPath[alias] == ino {
			aliases = append(aliases, retiredOverlayAlias{alias, m.byPath[parentDir(alias)]})
		}
	}
	roots := aliases
	if entry.IsDir {
		// Capture every kernel parent before any pathname is detached.
		for child := range m.byPath {
			for _, root := range roots {
				if child != root.path && bindingContains(root.path, child) {
					aliases = append(aliases, retiredOverlayAlias{child, m.byPath[parentDir(child)]})
					break
				}
			}
		}
	}
	for _, root := range roots {
		delete(m.byPath, root.path)
	}
	for _, child := range aliases[len(roots):] {
		childIno := m.byPath[child.path]
		if descendant := m.byInode[childIno]; descendant != nil {
			// Hardlink aliases outside the retired subtree still own their name.
			if len(descendant.Paths) == 1 && fs.HasPublishedFSIdentity(descendant.ResourceID, descendant.PublishedFSID) {
				descendant.OverlayRetired = true
				m.unindexLocked(descendant)
			}
			m.detachPathLocked(descendant, child.path)
		}
	}
	m.unindexLocked(entry)
	entry.Paths = nil
	entry.Unlinked = true
	entry.Detached = true
	entry.OverlayRetired = true
	if entry.Nlookup <= 0 && !m.keepForgottenLocked(entry, false) {
		m.removeEntryLocked(ino, entry)
	}
	return aliases
}

// SurvivorOfInode returns a remaining path of ino other than doomed: the
// unlink-survivor target for handles keyed at the doomed name. byPath may
// already have dropped doomed; the inode's path set still knows its
// aliases, so the deferred-delete bookkeeping can rebind handles even
// after the mapping is gone.
func (m *InodeToPath) SurvivorOfInode(ino uint64, doomed string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	entry, ok := m.byInode[ino]
	if !ok {
		return "", false
	}
	for p := range entry.Paths {
		if p != doomed {
			return p, true
		}
	}
	return "", false
}

// RemoveLink removes one path mapping for a successful unlink-like operation.
func (m *InodeToPath) RemoveLink(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.removePathLocked(path, true, false)
}

// SurvivingAliases lists the entry's remaining paths after a link-count
// change (caller refreshes their cached rows so a stale link count never
// answers a later stat).
func (m *InodeToPath) SurvivingAliases(path string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino, ok := m.byPath[path]
	if !ok {
		return nil
	}
	entry, ok := m.byInode[ino]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(entry.Paths))
	for p := range entry.Paths {
		out = append(out, p)
	}
	return out
}

// RemoveLinkPreserve removes one visible path mapping while preserving the
// inode entry if this was the last link and an open file handle still needs it.
func (m *InodeToPath) RemoveLinkPreserve(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.removePathLocked(path, true, true)
}

// RestoreLinkPreserve reverses RemoveLinkPreserve for an open-file unlink
// whose WAL fence failed before returning to the caller.
func (m *InodeToPath) RestoreLinkPreserve(path string, ino uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry, ok := m.byInode[ino]
	if !ok {
		return
	}
	m.byPath[path] = ino
	if entry.Paths == nil {
		entry.Paths = make(map[string]struct{}, 1)
	}
	entry.Paths[path] = struct{}{}
	if entry.Path == "" {
		entry.Path = path
	}
	entry.Unlinked = false
	entry.Nlink++
}

// RemoveDirLink removes one directory name after a successful rmdir. Unlike
// RemoveLink it keeps the inode as a tombstone while any kernel or descriptor
// reference can still reach it (an open descriptor, a process cwd) — the entry
// answers inode-addressed operations but no longer OWNS the name. An entry
// with no such reference is released immediately, so a directory that nobody
// holds leaves nothing behind.
//
// The name must be detached, not left mapped: a later mkdir of the same name
// would otherwise reuse the removed directory's nodeid (reusableInoAtLocked
// only rejects a KIND change), and every pathname operation the tombstone
// answers would resolve to whatever object took the recycled name — an open
// directory descriptor silently switching to a different directory is the
// visible consequence. POSIX gives a rmdir'd directory no links, so the
// entry's count drops to 0.
func (m *InodeToPath) RemoveDirLink(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	ino, ok := m.byPath[path]
	if !ok {
		return
	}
	entry, ok := m.byInode[ino]
	if !ok {
		delete(m.byPath, path)
		return
	}
	entry.Nlink = 0
	entry.Ctime = time.Now()
	m.detachPathLocked(entry, path)
}

func inodeResourceKey(resourceID string, isDir bool) string {
	if isDir || resourceID == "" {
		return ""
	}
	return resourceID
}

// reusableInoAtLocked returns the inode a path's current mapping may be
// reused for, or 0 when the mapping is stale or must not be reused for an
// object of the requested kind. A kind change means a different object owns
// the name now (create/mknod/symlink after rmdir, mkdir after a preserved
// unlink): the kernel keeps the old nodeid alive until FORGET, and a
// CREATE/MKNOD/SYMLINK/MKDIR reply that hands that nodeid back with a
// different file type is rejected with EIO — so the name is detached from
// the old entry and the caller allocates a fresh inode.
func (m *InodeToPath) reusableInoAtLocked(path, resourceID, fsID string, isDir bool) uint64 {
	ino, ok := m.byPath[path]
	if !ok {
		return 0
	}
	entry, ok := m.byInode[ino]
	if !ok || entry.OverlayRetired {
		delete(m.byPath, path)
		return 0
	}
	if ino != 1 && (entry.IsDir != isDir || publishedIdentityChanged(entry.ResourceID, entry.PublishedFSID, resourceID, fsID)) {
		m.detachPathLocked(entry, path)
		return 0
	}
	return ino
}

// detachPathLocked removes one path→inode binding while keeping the inode
// entry itself: the kernel may still hold lookup references on the old
// object (a rmdir'd directory is only FORGETten later), so the entry must
// keep answering inode→path for them — it just no longer owns the name.
func (m *InodeToPath) detachPathLocked(entry *InodeEntry, path string) {
	delete(m.byPath, path)
	delete(entry.Paths, path)
	if len(entry.Paths) == 0 {
		if entry.Path == path {
			// Tombstone: the kernel may still hold references on the old
			// nodeid (open fds on the removed directory), and an EMPTY
			// Path must never surface as a dispatch path — pathutil
			// canonicalizes "" to the mount root, redirecting descriptor
			// operations there. Keep the old path so those operations
			// answer for the gone name (ENOENT), and let Forget release
			// the tombstone.
			entry.Path = path
		}
		entry.Unlinked = true
		entry.Detached = true
		// A READDIR-seeded entry (EnsureInode*, Nlookup == 0) never gets a
		// FORGET: release it here instead of leaking a pathless entry —
		// unless a live descriptor still resolves through the inode (its
		// dentry can be forgotten, Nlookup 0, while the fd stays open).
		if entry.Nlookup <= 0 && !shouldKeepForgetMapping(entry) &&
			(m.HasLiveUse == nil || !m.HasLiveUse(entry.Ino)) {
			m.removeEntryLocked(entry.Ino, entry)
		}
		return
	}
	if entry.Path == path {
		entry.Path = ""
		for p := range entry.Paths {
			entry.Path = p
			break
		}
	}
}

func (m *InodeToPath) addPathLocked(entry *InodeEntry, path string) {
	if entry.Paths == nil {
		entry.Paths = make(map[string]struct{})
		if entry.Path != "" && !entry.Unlinked {
			// Seed with the primary path only while it is a live alias; a
			// detached entry's Path is a tombstone name it no longer owns.
			entry.Paths[entry.Path] = struct{}{}
		}
	}
	entry.Paths[path] = struct{}{}
	m.byPath[path] = entry.Ino
	if entry.Path == "" || (entry.Unlinked && len(entry.Paths) == 1) {
		// Reattaching a detached entry (tombstone or preserved-unlinked):
		// the path just added is its only live name — adopt it as the
		// primary and clear the detached marker, or inode-addressed
		// operations keep dispatching through the stale tombstone path.
		entry.Path = path
		entry.Unlinked = false
		entry.Detached = false
	}
}

func (m *InodeToPath) updateEntryLocked(entry *InodeEntry, path, resourceID string, nlink uint32, isDir bool, size int64, mtime time.Time) {
	m.addPathLocked(entry, path)
	// A kind change means a different object owns this path now. setIdentityLocked
	// below cannot see it (its key is "" for a directory), so drop the old
	// JuiceFS routing here rather than leave a file inode's routing on a
	// directory.
	if entry.IsDir != isDir {
		entry.ExtentIno = 0
		// The new object must not inherit the previous object's explicitly
		// SetAttr'd times, and the old identity index entry must go too:
		// the replacement (a directory here) has an empty identity key, so
		// setIdentityLocked would early-return and leave the stale byID
		// mapping able to rejoin this inode from the old resource id.
		m.dropIdentityLocked(entry)
		clearTimeOverridesLocked(entry)
	}
	entry.IsDir = isDir
	// Listing/create-cache often still has size=0 after JuiceFS writes.
	// Shrinking an extent inode here makes ReadDirPlus publish i_size=0 so
	// the kernel returns EOF without FUSE READ. Truncate uses UpdateSize.
	if entry.ExtentIno == 0 || isDir || size >= entry.Size {
		entry.Size = size
	}
	// Clear the previous object's time overrides BEFORE the mtime line
	// below: an identity replacement (different drive9 file at this path)
	// adopts the incoming listing metadata instead.
	replaced := identityReplacedLocked(entry, inodeResourceKey(resourceID, isDir))
	if replaced {
		clearTimeOverridesLocked(entry)
	}
	// A listing reseed is a derived refresh: keep an explicitly SetAttr'd
	// time (still pending or diverged from the server view) instead of the
	// listing mtime, which for a just-committed file is the commit time.
	// Same identity never rewinds (a stale row must not clobber a locally
	// advanced clock); an identity replacement adopts the row time
	// unconditionally — the local time belongs to the previous object and
	// the replacement's mtime is authoritative even when older (v1).
	if entry.MtimeOverride == nil {
		switch {
		case mtime.IsZero():
			// A no-mtime row (a listing or layer reply that carries no
			// timestamp) must not wipe the clock: fillAttr then serves
			// now() and the stat flaps on every such reseed — git flags
			// the file modified once per cycle.
		case replaced, mtime.After(entry.Mtime), entry.Mtime.IsZero():
			entry.Mtime = mtime
		}
	}
	m.setIdentityLocked(entry, resourceID)
	if nlink > 0 {
		entry.Nlink = nlink
	} else if entry.Nlink == 0 && !isDir {
		entry.Nlink = 1
	}
}

// identityReplacedLocked reports whether both the entry's current identity
// and the incoming key are known and differ — i.e. a different drive9 object
// now owns this path.
func identityReplacedLocked(entry *InodeEntry, key string) bool {
	return entry.ResourceID != "" && key != "" && entry.ResourceID != key
}

func (m *InodeToPath) setIdentityLocked(entry *InodeEntry, resourceID string) {
	if resourceID == "" || entry.ResourceID == resourceID {
		return
	}
	m.unindexLocked(entry)
	// A *different* drive9 file now owns this path, so a JuiceFS inode recorded
	// for the previous one is stale and would route later opens to a replaced
	// (possibly drained) extent inode. Only clear when both identities are
	// known: create-shaped entries carry no resource id yet and must keep the
	// routing this mount just stamped.
	key := inodeResourceKey(resourceID, entry.IsDir)
	if identityReplacedLocked(entry, key) {
		entry.ExtentIno = 0
		// The new object also must not inherit the previous object's
		// explicitly SetAttr'd times: drop the local time overrides so the
		// incoming listing/stat metadata is adopted instead. (updateEntryLocked
		// clears these before applying a listing mtime; this covers identity
		// updates that arrive through SetIdentity/stat refreshes.)
		clearTimeOverridesLocked(entry)
	}
	entry.ResourceID = resourceID
	entry.createdResourceID = ""
	if key != "" {
		m.byID[inodeIdentity{entry.PublishedFSID, key}] = entry.Ino
	}
}

func (m *InodeToPath) removeEntryLocked(ino uint64, entry *InodeEntry) {
	for p := range entry.Paths {
		if m.byPath[p] == ino {
			delete(m.byPath, p)
		}
	}
	// An unlinked inode can retain its old display path after a new inode
	// takes that name. Forget/Release must only remove mappings it owns.
	if entry.Path != "" && m.byPath[entry.Path] == ino {
		delete(m.byPath, entry.Path)
	}
	m.unindexLocked(entry)
	delete(m.byInode, ino)
	m.releaseEntry()
}

// chargeEntry records one new live inode against the process memory budget.
// Forced: a lookup cannot fail because the budget is full.
func (m *InodeToPath) chargeEntry() {
	if m.budget != nil {
		m.budget.ForceCharge(membudget.ClassInodeTable, inodeTableEntryBytes)
	}
}

// releaseEntry returns one inode's estimate to the budget.
func (m *InodeToPath) releaseEntry() {
	if m.budget != nil {
		m.budget.Release(membudget.ClassInodeTable, inodeTableEntryBytes)
	}
}

// ReleaseMemoryBudget returns all remaining inode-table charges to the shared
// mount memory budget and detaches m.budget when retiring an old view runtime.
func (m *InodeToPath) ReleaseMemoryBudget() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.budget == nil {
		return
	}
	if n := len(m.byInode); n > 0 {
		m.budget.Release(membudget.ClassInodeTable, int64(n)*inodeTableEntryBytes)
	}
	m.budget = nil
}

func (m *InodeToPath) removePathLocked(path string, consumeLink bool, preserveIfLast bool) {
	ino, ok := m.byPath[path]
	if !ok {
		return
	}
	entry, ok := m.byInode[ino]
	if !ok {
		delete(m.byPath, path)
		return
	}
	delete(m.byPath, path)
	delete(entry.Paths, path)
	if consumeLink && !entry.IsDir {
		if entry.Nlink > 1 {
			entry.Nlink--
		} else if preserveIfLast {
			entry.Nlink = 0
		}
		entry.Ctime = time.Now()
	}
	if entry.Path == path {
		entry.Path = ""
		for p := range entry.Paths {
			entry.Path = p
			break
		}
	}
	if entry.Path == "" && len(entry.Paths) == 0 {
		if preserveIfLast && !entry.IsDir {
			entry.Path = path
			entry.Unlinked = true
			entry.Nlink = 0
			return
		}
		m.removeEntryLocked(ino, entry)
		return
	}
	entry.Unlinked = false
}

func copyInodeEntryLocked(entry *InodeEntry) *InodeEntry {
	cp := *entry
	if entry.Paths != nil {
		cp.Paths = make(map[string]struct{}, len(entry.Paths))
		for p := range entry.Paths {
			cp.Paths[p] = struct{}{}
		}
	}
	return &cp
}

// PathsSnapshot returns every live path (for InvalidateAll's kernel sweep).
func (m *InodeToPath) PathsSnapshot() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.byPath))
	for p := range m.byPath {
		out = append(out, p)
	}
	return out
}

// epochTable layers per-path mutation epochs on InodeToPath to satisfy
// fs.InodeTable (framework Context slot).
type epochTable struct {
	m     *InodeToPath
	mu    sync.Mutex
	epoch map[string]uint64
}

func (e *epochTable) Ino(path string) (uint64, bool) { return e.m.GetInode(path) }
func (e *epochTable) Path(ino uint64) (string, bool) { return e.m.GetPath(ino) }

// Aliases returns every path currently bound to ino (the hardlink view) —
// writeback's alias-truncate sync walks it (v1 fileHandlesForInode).
func (e *epochTable) Aliases(ino uint64) []string {
	entry, ok := e.m.GetEntry(ino)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(entry.Paths))
	for p := range entry.Paths {
		out = append(out, p)
	}
	return out
}

func (e *epochTable) Epoch(path string) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.epoch[path]
}

func (e *epochTable) NextEpoch(path string) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.epoch[path]++
	return e.epoch[path]
}
