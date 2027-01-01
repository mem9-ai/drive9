package cache

import (
	"container/list"
	"sort"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Bounded Inode-Keyed Metadata Cache */

type dentryKey struct {
	parent uint64
	name   string
}

type attrEntry struct {
	ino       uint64
	attr      inofs.Attr
	expiresAt time.Time
}

type dentryEntry struct {
	key       dentryKey
	positive  bool
	childIno  uint64
	nodeID    string
	dirGen    uint64
	expiresAt time.Time
}

// Name is already the map key. A Published child keeps its stable ID for
// the original metadata TTL even when no batch hint could be charged.
type dirChild struct {
	Ino          uint64
	Kind         inofs.NodeKind
	Attr         *inofs.Attr
	nodeID       string
	attrResetGen uint64
	attrMutSeq   uint64
}

type dirEntryCache struct {
	dirIno    uint64
	dirGen    uint64
	entries   map[string]dirChild
	expiresAt time.Time
}

const (
	maxTrackedDirMutGens = 65_536
	maxTrackedAttrMutSeq = 65_536
)

type dirPrefetchFence struct {
	resetGen     uint64
	dirMutReset  uint64
	dirMutGen    uint64
	dirMutSeq    uint64
	attrResetGen uint64
	attrMutSeq   uint64
}

type attrFence struct {
	resetGen     uint64
	attrResetGen uint64
	inoAttrSeq   uint64
}

type renameParentsMetaSnap struct {
	resetGen       uint64
	dirMutResetGen uint64
	oldParentGen   uint64
	newParentGen   uint64
}

type renamePreCommitFence struct {
	parentsValidBeforeBump bool
	parents                renameParentsMetaSnap
	hasSrcAttr             bool
	srcAttr                inofs.Attr
	srcAttrFence           attrFence
}

type renameInodeRef struct {
	valid    bool
	ino      uint64
	maybeDir bool
}

type renameIdentities struct {
	oldParent           uint64
	oldName             string
	newParent           uint64
	newName             string
	exchange            bool
	identitiesValid     bool
	hadConcurrentDirMut bool
	invSrc              renameInodeRef
	src                 renameInodeRef
	invDst              renameInodeRef
	dst                 renameInodeRef
	sameInoDst          bool
	dstKnownAbsent      bool
}

type metaCache struct {
	cfg      Config
	resolver inofs.NodeIDResolver
	data     *dataCache

	mu      sync.Mutex
	nextGen uint64
	dirGens map[uint64]uint64

	dirMutResetGen uint64
	nextDirMutSeq  uint64
	dirMutGen      map[uint64]uint64
	activeDirMut   map[uint64]int

	attrResetGen   uint64
	nextAttrMutSeq uint64
	inoAttrMutSeq  map[uint64]uint64
	inoMaxRev      map[uint64]int64

	attrMap  map[uint64]*list.Element
	attrLRU  *list.List
	dentMap  map[dentryKey]*list.Element
	dentLRU  *list.List
	dirMap   map[uint64]*list.Element
	dirLRU   *list.List
	resetGen uint64
}

func newMetaCache(cfg Config) *metaCache {
	return &metaCache{
		cfg:            cfg,
		nextGen:        1,
		dirGens:        make(map[uint64]uint64),
		dirMutResetGen: 1,
		dirMutGen:      make(map[uint64]uint64),
		activeDirMut:   make(map[uint64]int),
		attrResetGen:   1,
		inoAttrMutSeq:  make(map[uint64]uint64),
		inoMaxRev:      make(map[uint64]int64),
		attrMap:        make(map[uint64]*list.Element),
		attrLRU:        list.New(),
		dentMap:        make(map[dentryKey]*list.Element),
		dentLRU:        list.New(),
		dirMap:         make(map[uint64]*list.Element),
		dirLRU:         list.New(),
		resetGen:       1,
	}
}

func (m *metaCache) attrEnabled() bool {
	return m.cfg.AttrTTL > 0 && m.cfg.MaxAttrEntries > 0
}

func (m *metaCache) posEntryEnabled() bool {
	return m.cfg.EntryTTL > 0 && m.cfg.MaxEntryEntries > 0
}

func (m *metaCache) negEntryEnabled(name string) bool {
	if m.cfg.NegativeTTL <= 0 || m.cfg.MaxEntryEntries <= 0 {
		return false
	}
	if !m.cfg.Exclusive && isLockFileName(name) {
		return false
	}
	return true
}

func (m *metaCache) dirEnabled() bool {
	return m.cfg.DirTTL > 0 && m.cfg.MaxDirEntries > 0
}

func (m *metaCache) dirPrefetchSnapshot(dirIno uint64) dirPrefetchFence {
	m.mu.Lock()
	defer m.mu.Unlock()
	return dirPrefetchFence{
		resetGen:     m.resetGen,
		dirMutReset:  m.dirMutResetGen,
		dirMutGen:    m.dirMutGen[dirIno],
		dirMutSeq:    m.nextDirMutSeq,
		attrResetGen: m.attrResetGen,
		attrMutSeq:   m.nextAttrMutSeq,
	}
}

func (m *metaCache) bumpAndSnapshotDirMut(dirIno uint64) dirPrefetchFence {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bumpDirMutGenLocked(dirIno)
	return dirPrefetchFence{
		resetGen:     m.resetGen,
		dirMutReset:  m.dirMutResetGen,
		dirMutGen:    m.dirMutGen[dirIno],
		dirMutSeq:    m.nextDirMutSeq,
		attrResetGen: m.attrResetGen,
		attrMutSeq:   m.nextAttrMutSeq,
	}
}

func (m *metaCache) snapshotAttrFence(ino uint64) attrFence {
	m.mu.Lock()
	defer m.mu.Unlock()
	return attrFence{
		resetGen:     m.resetGen,
		attrResetGen: m.attrResetGen,
		inoAttrSeq:   m.inoAttrMutSeq[ino],
	}
}

func (m *metaCache) snapshotRenameParents(oldParent, newParent uint64) renameParentsMetaSnap {
	m.mu.Lock()
	defer m.mu.Unlock()
	return renameParentsMetaSnap{
		resetGen:       m.resetGen,
		dirMutResetGen: m.dirMutResetGen,
		oldParentGen:   m.dirMutGen[oldParent],
		newParentGen:   m.dirMutGen[newParent],
	}
}

func (m *metaCache) renameParentsUnchanged(oldParent, newParent uint64, snap renameParentsMetaSnap) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resetGen == snap.resetGen &&
		m.dirMutResetGen == snap.dirMutResetGen &&
		m.dirMutGen[oldParent] == snap.oldParentGen &&
		m.dirMutGen[newParent] == snap.newParentGen
}

func (m *metaCache) beginDirMut(dirInos ...uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	hadConcurrent := false
	for i, dirIno := range dirInos {
		if dirIno == 0 {
			continue
		}
		dup := false
		for j := range i {
			if dirInos[j] == dirIno {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		if m.activeDirMut[dirIno] > 0 {
			hadConcurrent = true
		}
		m.activeDirMut[dirIno]++
	}
	return hadConcurrent
}

func (m *metaCache) beginBatchDirMut(items []inofs.BatchCreateItem) []uint64 {
	if len(items) == 0 {
		return nil
	}
	var parents []uint64
	for i := range items {
		p := items[i].ParentIno
		if p == 0 {
			continue
		}
		dup := false
		for _, prev := range parents {
			if prev == p {
				dup = true
				break
			}
		}
		if !dup {
			parents = append(parents, p)
		}
	}
	if len(parents) > 0 {
		m.beginDirMut(parents...)
	}
	return parents
}

func (m *metaCache) endDirMutLocked(dirInos ...uint64) {
	for i, dirIno := range dirInos {
		if dirIno == 0 {
			continue
		}
		dup := false
		for j := range i {
			if dirInos[j] == dirIno {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		if c := m.activeDirMut[dirIno]; c <= 1 {
			delete(m.activeDirMut, dirIno)
		} else {
			m.activeDirMut[dirIno] = c - 1
		}
	}
}

func (m *metaCache) endDirMut(dirInos ...uint64) {
	if len(dirInos) == 0 {
		return
	}
	m.mu.Lock()
	m.endDirMutLocked(dirInos...)
	m.mu.Unlock()
}

// prepareRename atomically captures any fresh srcAttr (when requested), bumps
// parent dirMutGens and affected inode mutation sequences, and snapshots the
// post-bump fences used by commitRename to detect concurrent mutations during
// Inner.Rename.
func (m *metaCache) prepareRename(
	preSnap renameParentsMetaSnap,
	id renameIdentities,
	wantSrcAttr bool,
	now time.Time,
) renamePreCommitFence {
	m.mu.Lock()
	defer m.mu.Unlock()

	var res renamePreCommitFence
	noOtherActive := !id.hadConcurrentDirMut &&
		m.activeDirMut[id.oldParent] == 1 &&
		(id.newParent == id.oldParent || m.activeDirMut[id.newParent] == 1)
	res.parentsValidBeforeBump = noOtherActive &&
		m.resetGen == preSnap.resetGen &&
		m.dirMutResetGen == preSnap.dirMutResetGen &&
		m.dirMutGen[id.oldParent] == preSnap.oldParentGen &&
		m.dirMutGen[id.newParent] == preSnap.newParentGen

	if wantSrcAttr && res.parentsValidBeforeBump && id.src.valid && id.src.ino != 0 && m.attrEnabled() {
		if elem, ok := m.attrMap[id.src.ino]; ok {
			item := elem.Value.(*attrEntry)
			if !now.After(item.expiresAt) && item.attr.Kind != inofs.KindDir {
				res.srcAttr = item.attr
				res.hasSrcAttr = true
			}
		}
	}

	m.bumpDirMutGenLocked(id.oldParent)
	if id.newParent != id.oldParent {
		m.bumpDirMutGenLocked(id.newParent)
	}
	bumpInode := func(ref renameInodeRef) {
		m.bumpInoAttrMutLocked(ref.ino)
		if ref.maybeDir || !id.identitiesValid {
			m.bumpDirMutGenLocked(ref.ino)
		}
	}
	if id.invSrc.valid {
		bumpInode(id.invSrc)
	}
	if id.src.valid && (!id.invSrc.valid || id.src.ino != id.invSrc.ino) {
		bumpInode(id.src)
	}
	if id.invDst.valid {
		bumpInode(id.invDst)
	}
	if id.dst.valid && (!id.invDst.valid || id.dst.ino != id.invDst.ino) {
		bumpInode(id.dst)
	}

	res.parents = renameParentsMetaSnap{
		resetGen:       m.resetGen,
		dirMutResetGen: m.dirMutResetGen,
		oldParentGen:   m.dirMutGen[id.oldParent],
		newParentGen:   m.dirMutGen[id.newParent],
	}
	if res.hasSrcAttr {
		res.srcAttrFence = attrFence{
			resetGen:     m.resetGen,
			attrResetGen: m.attrResetGen,
			inoAttrSeq:   m.inoAttrMutSeq[id.src.ino],
		}
	}
	return res
}

// commitRename applies post-Rename invalidations and, on successful
// non-exchange renames on exclusive mounts whose parent/inode fences remained
// uncontested, preserves the moved positive dentry at (newParent, newName) and
// (when permitted) the moved regular/symlink inode's attribute with updated
// Ctime. Shared mounts leave the destination invalidated because another client
// may have replaced oldName between caching and Rename.
func (m *metaCache) commitRename(
	id renameIdentities,
	renameErr error,
	preCommit renamePreCommitFence,
	allowPreserveSrcAttr bool,
	now time.Time,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.endDirMutLocked(id.oldParent, id.newParent)

	oldParentClean := m.activeDirMut[id.oldParent] == 0 &&
		m.resetGen == preCommit.parents.resetGen &&
		m.dirMutResetGen == preCommit.parents.dirMutResetGen &&
		m.dirMutGen[id.oldParent] == preCommit.parents.oldParentGen
	newParentClean := m.activeDirMut[id.newParent] == 0 &&
		m.resetGen == preCommit.parents.resetGen &&
		m.dirMutResetGen == preCommit.parents.dirMutResetGen &&
		m.dirMutGen[id.newParent] == preCommit.parents.newParentGen
	parentsClean := preCommit.parentsValidBeforeBump && oldParentClean && newParentClean
	samePath := id.oldParent == id.newParent && id.oldName == id.newName
	knownNoOp := samePath || id.sameInoDst
	maybeSameInoDst := !knownNoOp && !id.dst.valid && !id.dstKnownAbsent &&
		(!preCommit.hasSrcAttr || preCommit.srcAttr.Nlink > 1)
	srcAttrClean := allowPreserveSrcAttr &&
		!maybeSameInoDst &&
		parentsClean &&
		preCommit.hasSrcAttr &&
		m.resetGen == preCommit.srcAttrFence.resetGen &&
		m.attrResetGen == preCommit.srcAttrFence.attrResetGen &&
		m.inoAttrMutSeq[id.src.ino] == preCommit.srcAttrFence.inoAttrSeq &&
		(preCommit.srcAttr.Revision == 0 || m.inoMaxRev[id.src.ino] <= preCommit.srcAttr.Revision)

	m.invalidateAttrLocked(id.oldParent)
	if id.newParent != id.oldParent {
		m.invalidateAttrLocked(id.newParent)
	}
	m.invalidateDentryLocked(id.oldParent, id.oldName)
	m.invalidateDentryLocked(id.newParent, id.newName)
	m.invalidateDirListingOnlyLocked(id.oldParent)
	if id.newParent != id.oldParent {
		m.invalidateDirListingOnlyLocked(id.newParent)
	}

	if id.invSrc.valid && (!id.src.valid || id.invSrc.ino != id.src.ino) {
		m.invalidateAttrLocked(id.invSrc.ino)
		if id.invSrc.maybeDir || !id.identitiesValid {
			m.invalidateDirListingOnlyLocked(id.invSrc.ino)
		}
	}
	if id.src.valid {
		if srcAttrClean {
			m.bumpInoAttrMutLocked(id.src.ino)
			preserved := preCommit.srcAttr
			if !knownNoOp && now.After(preserved.Ctime) {
				preserved.Ctime = now
			}
			m.putAttrIfNewerLocked(preserved, now)
		} else {
			m.invalidateAttrLocked(id.src.ino)
		}
		if id.src.maybeDir || !id.identitiesValid {
			m.invalidateDirListingOnlyLocked(id.src.ino)
		}
	}

	if renameErr == nil && !id.exchange {
		if m.cfg.Exclusive && !knownNoOp && !maybeSameInoDst && oldParentClean {
			if m.negEntryEnabled(id.oldName) && id.oldName != "." && id.oldName != ".." {
				m.putDentryLocked(id.oldParent, id.oldName, false, 0, now.Add(m.cfg.NegativeTTL))
			}
		}
		if m.cfg.Exclusive && id.src.valid && id.src.ino != 0 && id.identitiesValid && parentsClean && id.newName != "." && id.newName != ".." {
			if m.cfg.PreparePublishedPage != nil {
				m.bumpDirObservedLocked(id.newParent)
			}
			if m.posEntryEnabled() {
				m.putDentryLocked(id.newParent, id.newName, true, id.src.ino, now.Add(m.cfg.EntryTTL))
			}
		}
	}
}

// bumpDirObservedLocked advances only dirMutGen[dirIno] without touching
// inoAttrMutSeq. Published directories use this when Lookup or a partial page
// observes children so an in-flight older listing cannot install as complete,
// without consuming attribute-mutation tracking slots for unrelated dirs.
func (m *metaCache) bumpDirObservedLocked(dirIno uint64) {
	if dirIno == 0 {
		return
	}
	if _, exists := m.dirMutGen[dirIno]; !exists && len(m.dirMutGen) >= maxTrackedDirMutGens {
		m.dirMutResetGen++
		clear(m.dirMutGen)
	}
	m.nextDirMutSeq++
	m.dirMutGen[dirIno] = m.nextDirMutSeq
}

func (m *metaCache) bumpDirMutGenLocked(dirIno uint64) {
	if dirIno == 0 {
		return
	}
	m.bumpDirObservedLocked(dirIno)
	m.bumpInoAttrMutLocked(dirIno)
}

func (m *metaCache) bumpAllDirMutGens() {
	m.mu.Lock()
	m.dirMutResetGen++
	clear(m.dirMutGen)
	m.mu.Unlock()
}

func (m *metaCache) bumpDirMutGen(dirIno uint64) {
	if dirIno == 0 {
		return
	}
	m.mu.Lock()
	m.bumpDirMutGenLocked(dirIno)
	m.mu.Unlock()
}

func (m *metaCache) bumpBatchParentMutGens(items []inofs.BatchCreateItem) {
	if len(items) == 0 {
		return
	}
	m.mu.Lock()
	for i := range items {
		m.bumpDirMutGenLocked(items[i].ParentIno)
	}
	m.mu.Unlock()
}

func (m *metaCache) bumpInoAttrMutLocked(ino uint64) {
	if ino == 0 {
		return
	}
	if _, exists := m.inoAttrMutSeq[ino]; !exists && len(m.inoAttrMutSeq) >= maxTrackedAttrMutSeq {
		m.attrResetGen++
		clear(m.inoAttrMutSeq)
	}
	m.nextAttrMutSeq++
	m.inoAttrMutSeq[ino] = m.nextAttrMutSeq
}

func (m *metaCache) bumpInoAttrMut(ino uint64) {
	if ino == 0 {
		return
	}
	m.mu.Lock()
	m.bumpInoAttrMutLocked(ino)
	m.mu.Unlock()
}

func (m *metaCache) observeRevLocked(ino uint64, rev int64) bool {
	if ino == 0 || rev <= 0 {
		return false
	}
	if cur, exists := m.inoMaxRev[ino]; exists {
		if rev > cur {
			m.inoMaxRev[ino] = rev
			return true
		}
		return false
	}
	if len(m.inoMaxRev) >= maxTrackedAttrMutSeq {
		clear(m.inoMaxRev)
	}
	m.inoMaxRev[ino] = rev
	return false
}

func (m *metaCache) observeRev(ino uint64, rev int64) bool {
	if ino == 0 || rev <= 0 {
		return false
	}
	m.mu.Lock()
	advanced := m.observeRevLocked(ino, rev)
	m.mu.Unlock()
	return advanced
}

func (m *metaCache) maxRev(ino uint64) int64 {
	if ino == 0 {
		return 0
	}
	m.mu.Lock()
	rev := m.inoMaxRev[ino]
	m.mu.Unlock()
	return rev
}

func (m *metaCache) forgetInoRev(ino uint64) {
	if ino == 0 {
		return
	}
	m.mu.Lock()
	delete(m.inoMaxRev, ino)
	m.mu.Unlock()
}

func (m *metaCache) hasFreshDir(dirIno uint64, now time.Time) bool {
	if !m.dirEnabled() {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	elem, ok := m.dirMap[dirIno]
	if !ok {
		return false
	}
	dir := elem.Value.(*dirEntryCache)
	if dir.dirGen != m.dirGens[dirIno] || now.After(dir.expiresAt) {
		m.dirLRU.Remove(elem)
		delete(m.dirMap, dirIno)
		return false
	}
	return true
}

func (m *metaCache) getAttr(ino uint64, now time.Time) (inofs.Attr, bool) {
	if !m.attrEnabled() {
		return inofs.Attr{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	elem, ok := m.attrMap[ino]
	if !ok {
		return inofs.Attr{}, false
	}
	item := elem.Value.(*attrEntry)
	if now.After(item.expiresAt) {
		m.attrLRU.Remove(elem)
		delete(m.attrMap, ino)
		return inofs.Attr{}, false
	}
	m.attrLRU.MoveToFront(elem)
	return item.attr, true
}

// An explicit batch may have advanced the inode after an observation left
// Remote, even when the previous Attr has already expired or been evicted.
func (m *metaCache) stalePublishedAttr(a inofs.Attr) bool {
	if m.cfg.PublishedSnapshot == nil {
		return false
	}
	_, live, ok := m.cfg.PublishedSnapshot(a.Ino)
	return ok && !inofs.PublishedAttrMatches(live, a)
}

// putAttrIfNewer caches attr unless a strictly newer revision has already been
// observed or cached. Returns true if a cached revision advanced so callers
// invalidate stale data blocks for that inode.
func (m *metaCache) putAttrIfNewer(attr inofs.Attr, now time.Time) bool {
	if !m.attrEnabled() {
		return m.observeRev(attr.Ino, attr.Revision)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.putAttrIfNewerLocked(attr, now)
}

func (m *metaCache) putAttrIfUnchanged(attr inofs.Attr, fence attrFence, now time.Time) (bool, bool) {
	if !m.attrEnabled() {
		return m.observeRev(attr.Ino, attr.Revision), false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.resetGen != fence.resetGen || m.attrResetGen != fence.attrResetGen || m.inoAttrMutSeq[attr.Ino] != fence.inoAttrSeq {
		return false, false
	}
	return m.putAttrIfNewerLocked(attr, now), true
}

func (m *metaCache) putAttrIfNewerLocked(attr inofs.Attr, now time.Time) bool {
	if m.stalePublishedAttr(attr) {
		return false
	}
	revAdvanced := false
	if attr.Revision > 0 {
		if maxRev := m.inoMaxRev[attr.Ino]; maxRev > attr.Revision {
			return false
		}
		if m.observeRevLocked(attr.Ino, attr.Revision) {
			revAdvanced = true
		}
	}
	if !m.attrEnabled() {
		return revAdvanced
	}
	if elem, ok := m.attrMap[attr.Ino]; ok {
		item := elem.Value.(*attrEntry)
		if attr.Revision > 0 && item.attr.Revision > attr.Revision {
			return false
		}
		if item.attr.Revision > 0 && attr.Revision > item.attr.Revision {
			revAdvanced = true
		}
		item.attr = attr
		item.expiresAt = now.Add(m.cfg.AttrTTL)
		m.attrLRU.MoveToFront(elem)
		return revAdvanced
	}

	item := &attrEntry{
		ino:       attr.Ino,
		attr:      attr,
		expiresAt: now.Add(m.cfg.AttrTTL),
	}
	elem := m.attrLRU.PushFront(item)
	m.attrMap[attr.Ino] = elem
	for m.attrLRU.Len() > m.cfg.MaxAttrEntries {
		back := m.attrLRU.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*attrEntry)
		delete(m.attrMap, ev.ino)
		m.attrLRU.Remove(back)
	}
	return revAdvanced
}

func (m *metaCache) invalidateAttr(ino uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.invalidateAttrLocked(ino)
}

// takeAttr atomically reads any fresh cached attribute and observed revision
// high-water mark for ino, then invalidates ino's cached attribute and bumps
// its attribute-mutation sequence.
func (m *metaCache) takeAttr(ino uint64, now time.Time) (inofs.Attr, bool, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var attr inofs.Attr
	var ok bool
	if m.attrEnabled() {
		if elem, exists := m.attrMap[ino]; exists {
			item := elem.Value.(*attrEntry)
			if !now.After(item.expiresAt) {
				attr = item.attr
				ok = true
			}
		}
	}
	maxRev := m.inoMaxRev[ino]
	m.invalidateAttrLocked(ino)
	return attr, ok, maxRev
}

func (m *metaCache) invalidateAttrLocked(ino uint64) {
	m.bumpInoAttrMutLocked(ino)
	if elem, ok := m.attrMap[ino]; ok {
		m.attrLRU.Remove(elem)
		delete(m.attrMap, ino)
	}
}

// invalidateAllAttrs clears all cached attributes and advances attrResetGen so
// concurrent attribute fetches and cached directory embedded attributes cannot
// serve or install pre-mutation sizes, while preserving inoMaxRev high-water
// marks for existing inodes.
func (m *metaCache) invalidateAllAttrs() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attrResetGen++
	clear(m.inoAttrMutSeq)
	clear(m.attrMap)
	m.attrLRU.Init()
}

func (m *metaCache) touchParentAttr(parentIno uint64, nlinkDelta int, now time.Time) {
	if !m.attrEnabled() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.touchParentAttrLocked(parentIno, nlinkDelta, now)
}

func (m *metaCache) touchParentAttrLocked(parentIno uint64, nlinkDelta int, now time.Time) {
	if !m.attrEnabled() {
		return
	}
	elem, ok := m.attrMap[parentIno]
	if !ok {
		return
	}
	item := elem.Value.(*attrEntry)
	if now.After(item.expiresAt) {
		m.attrLRU.Remove(elem)
		delete(m.attrMap, parentIno)
		return
	}
	item.attr.Mtime = now
	item.attr.Ctime = now
	if nlinkDelta > 0 {
		item.attr.Nlink += uint32(nlinkDelta)
	} else if nlinkDelta < 0 {
		dec := uint32(-nlinkDelta)
		if item.attr.Nlink > dec {
			item.attr.Nlink -= dec
		}
	}
	item.expiresAt = now.Add(m.cfg.AttrTTL)
	m.attrLRU.MoveToFront(elem)
}

type lookupResult uint8

const (
	lookupMiss lookupResult = iota
	lookupHitPositive
	lookupHitNegative
)

func (m *metaCache) getDentry(parent uint64, name string, now time.Time) (uint64, lookupResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ino, _, hit := m.getDentryLocked(parent, name, now, false)
	return ino, hit
}

func (m *metaCache) matchesPublishedLocked(prior uint64, id string, a inofs.Attr, now time.Time) bool {
	owner, ok := m.data.matchesPublishedHint(prior, id, a)
	if !ok {
		return false
	}
	if owner == 0 {
		owner = prior
	}
	if el := m.attrMap[owner]; el != nil {
		old := el.Value.(*attrEntry)
		if !now.After(old.expiresAt) && !inofs.PublishedAttrMatches(old.attr, a) {
			return false
		}
	}
	return true
}

// checkPage consults a live listing for conflicts independently of Lookup caching.
func (m *metaCache) getDentryLocked(parent uint64, name string, now time.Time, checkPage bool) (uint64, string, lookupResult) {
	curGen := m.dirGens[parent]
	key := dentryKey{parent: parent, name: name}
	if elem, ok := m.dentMap[key]; ok {
		item := elem.Value.(*dentryEntry)
		if item.dirGen != curGen || now.After(item.expiresAt) {
			m.dentLRU.Remove(elem)
			delete(m.dentMap, key)
		} else {
			m.dentLRU.MoveToFront(elem)
			if item.positive {
				return item.childIno, item.nodeID, lookupHitPositive
			}
			return 0, "", lookupHitNegative
		}
	}

	// Consult complete cached directory snapshot if fresh and valid.
	if elem, ok := m.dirMap[parent]; ok {
		dir := elem.Value.(*dirEntryCache)
		if dir.dirGen != curGen || now.After(dir.expiresAt) {
			m.dirLRU.Remove(elem)
			delete(m.dirMap, parent)
		} else if name != "." && name != ".." {
			m.dirLRU.MoveToFront(elem)
			if child, exists := dir.entries[name]; exists {
				if checkPage || m.posEntryEnabled() {
					return child.Ino, child.nodeID, lookupHitPositive
				}
			} else if checkPage || m.negEntryEnabled(name) {
				return 0, "", lookupHitNegative
			}
		}
	}

	return 0, "", lookupMiss
}

func (m *metaCache) peekChildForInvalidation(parent uint64, name string) (uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if elem, ok := m.dirMap[parent]; ok {
		dir := elem.Value.(*dirEntryCache)
		if child, exists := dir.entries[name]; exists {
			return child.Ino, true
		}
	}
	key := dentryKey{parent: parent, name: name}
	if elem, ok := m.dentMap[key]; ok {
		item := elem.Value.(*dentryEntry)
		if item.positive && item.childIno != 0 {
			return item.childIno, true
		}
	}
	return 0, false
}

// peekFreshChild returns the cached child inode for (parent, name) only when
// backed by a non-expired, generation-matching dentry or directory snapshot.
// Unlike peekChildForInvalidation, expired entries are treated as cold so
// rename fencing and dirParent tracking never treat stale dentries as live.
func (m *metaCache) peekFreshDentry(parent uint64, name string, now time.Time) (uint64, lookupResult) {
	if name == "." || name == ".." {
		return 0, lookupMiss
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	curGen := m.dirGens[parent]
	key := dentryKey{parent: parent, name: name}
	if elem, ok := m.dentMap[key]; ok {
		item := elem.Value.(*dentryEntry)
		if item.dirGen == curGen && !now.After(item.expiresAt) {
			if item.positive && item.childIno != 0 {
				return item.childIno, lookupHitPositive
			}
			if !item.positive {
				return 0, lookupHitNegative
			}
			return 0, lookupMiss
		}
	}
	if elem, ok := m.dirMap[parent]; ok {
		dir := elem.Value.(*dirEntryCache)
		if dir.dirGen == curGen && !now.After(dir.expiresAt) {
			if child, exists := dir.entries[name]; exists && child.Ino != 0 {
				return child.Ino, lookupHitPositive
			}
			return 0, lookupHitNegative
		}
	}
	return 0, lookupMiss
}

func (m *metaCache) peekFreshChild(parent uint64, name string, now time.Time) (uint64, bool) {
	ino, res := m.peekFreshDentry(parent, name, now)
	return ino, res == lookupHitPositive
}

func (m *metaCache) putDentryPositive(parent uint64, name string, childIno uint64, now time.Time) {
	if name == "." || name == ".." || (!m.posEntryEnabled() && m.cfg.PreparePublishedPage == nil) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cfg.PreparePublishedPage != nil {
		m.bumpDirObservedLocked(parent)
	}
	if m.posEntryEnabled() {
		m.putDentryLocked(parent, name, true, childIno, now.Add(m.cfg.EntryTTL))
	}
}

func (m *metaCache) putDentryNegative(parent uint64, name string, now time.Time) {
	if !m.negEntryEnabled(name) || name == "." || name == ".." {
		m.invalidateDentry(parent, name)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putDentryLocked(parent, name, false, 0, now.Add(m.cfg.NegativeTTL))
}

func (m *metaCache) putDentryNegativeIfUnchanged(parent uint64, name string, fence dirPrefetchFence, now time.Time) {
	if name == "." || name == ".." {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.resetGen != fence.resetGen || m.dirMutResetGen != fence.dirMutReset || m.dirMutGen[parent] != fence.dirMutGen {
		return
	}
	if !m.negEntryEnabled(name) {
		m.invalidateDentryLocked(parent, name)
		return
	}
	m.putDentryLocked(parent, name, false, 0, now.Add(m.cfg.NegativeTTL))
}

func (m *metaCache) putLookupPositiveIfUnchanged(
	parent uint64,
	name string,
	attr inofs.Attr,
	fence dirPrefetchFence,
	allowAttr bool,
	now time.Time,
) (dirUnchanged bool, revAdvanced bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cfg.PreparePublishedPage != nil {
		if m.resetGen != fence.resetGen {
			return false, false
		}
		if name != "." && name != ".." {
			m.bumpDirObservedLocked(parent)
			if m.posEntryEnabled() {
				m.putDentryLocked(parent, name, true, attr.Ino, now.Add(m.cfg.EntryTTL))
			}
		}
		if allowAttr && m.attrResetGen == fence.attrResetGen && m.inoAttrMutSeq[attr.Ino] <= fence.attrMutSeq {
			revAdvanced = m.putAttrIfNewerLocked(attr, now)
		}
		return true, revAdvanced
	}
	if m.resetGen != fence.resetGen || m.dirMutResetGen != fence.dirMutReset || m.dirMutGen[parent] != fence.dirMutGen {
		return false, false
	}
	if m.posEntryEnabled() && name != "." && name != ".." {
		m.putDentryLocked(parent, name, true, attr.Ino, now.Add(m.cfg.EntryTTL))
	}
	if allowAttr && m.attrResetGen == fence.attrResetGen && m.inoAttrMutSeq[attr.Ino] <= fence.attrMutSeq {
		revAdvanced = m.putAttrIfNewerLocked(attr, now)
	}
	return true, revAdvanced
}

func (m *metaCache) publishedID(ino uint64) string {
	if m.resolver == nil || ino == 0 {
		return ""
	}
	id, _ := m.resolver.ResolveNodeID(ino)
	return id
}

func (m *metaCache) putDentryLocked(parent uint64, name string, positive bool, childIno uint64, expiresAt time.Time) {
	key := dentryKey{parent: parent, name: name}
	dirGen := m.dirGens[parent]
	if elem, ok := m.dentMap[key]; ok {
		item := elem.Value.(*dentryEntry)
		item.positive = positive
		item.childIno = childIno
		item.nodeID = m.publishedID(childIno)
		item.dirGen = dirGen
		item.expiresAt = expiresAt
		m.dentLRU.MoveToFront(elem)
		return
	}
	item := &dentryEntry{
		key:       key,
		positive:  positive,
		childIno:  childIno,
		nodeID:    m.publishedID(childIno),
		dirGen:    dirGen,
		expiresAt: expiresAt,
	}
	elem := m.dentLRU.PushFront(item)
	m.dentMap[key] = elem
	for m.dentLRU.Len() > m.cfg.MaxEntryEntries {
		back := m.dentLRU.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*dentryEntry)
		delete(m.dentMap, ev.key)
		m.dentLRU.Remove(back)
	}
}

func (m *metaCache) invalidateDentry(parent uint64, name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.invalidateDentryLocked(parent, name)
}

func (m *metaCache) invalidateDentryLocked(parent uint64, name string) {
	key := dentryKey{parent: parent, name: name}
	if elem, ok := m.dentMap[key]; ok {
		m.dentLRU.Remove(elem)
		delete(m.dentMap, key)
	}
}

func (m *metaCache) getDir(dirIno uint64, now time.Time) ([]inofs.DirEntry, bool) {
	if !m.dirEnabled() {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	elem, ok := m.dirMap[dirIno]
	if !ok {
		return nil, false
	}
	dir := elem.Value.(*dirEntryCache)
	if dir.dirGen != m.dirGens[dirIno] || now.After(dir.expiresAt) {
		m.dirLRU.Remove(elem)
		delete(m.dirMap, dirIno)
		return nil, false
	}
	m.dirLRU.MoveToFront(elem)

	out := make([]inofs.DirEntry, 0, len(dir.entries))
	attrEnabled := m.attrEnabled()
	for name, entry := range dir.entries {
		cp := inofs.DirEntry{Name: name, Ino: entry.Ino, Kind: entry.Kind}
		if attrEnabled {
			if ae, ok := m.attrMap[entry.Ino]; ok {
				item := ae.Value.(*attrEntry)
				if !now.After(item.expiresAt) {
					attrCopy := item.attr
					cp.Attr = &attrCopy
				} else {
					m.attrLRU.Remove(ae)
					delete(m.attrMap, entry.Ino)
				}
			}
		} else if entry.Attr != nil &&
			m.attrResetGen == entry.attrResetGen &&
			m.inoAttrMutSeq[entry.Ino] == entry.attrMutSeq {
			attrCopy := *entry.Attr
			cp.Attr = &attrCopy
		}
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, true
}

func (m *metaCache) warmDirEntriesIfUnchanged(
	dirIno uint64,
	entries []inofs.DirEntry,
	fence dirPrefetchFence,
	activeWrites map[uint64]struct{},
	now time.Time,
) ([]uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.resetGen != fence.resetGen || m.dirMutResetGen != fence.dirMutReset || m.dirMutGen[dirIno] != fence.dirMutGen {
		return nil, false
	}
	if len(entries) == 0 {
		return nil, true
	}
	revAdvanced := m.warmDirEntriesLocked(dirIno, entries, now, func(ino uint64) bool {
		if activeWrites != nil {
			if _, all := activeWrites[0]; all {
				return false
			}
			if _, active := activeWrites[ino]; active {
				return false
			}
		}
		return m.attrResetGen == fence.attrResetGen && m.inoAttrMutSeq[ino] <= fence.attrMutSeq
	})
	return revAdvanced, true
}

func (m *metaCache) warmDirEntriesLocked(dirIno uint64, entries []inofs.DirEntry, now time.Time, childAttrAllowed func(uint64) bool) []uint64 {
	var revAdvancedInos []uint64
	for _, entry := range entries {
		if entry.Name == "." || entry.Name == ".." {
			continue
		}
		if entry.Attr != nil && m.attrEnabled() && (childAttrAllowed == nil || childAttrAllowed(entry.Ino)) {
			if entry.Attr.Revision > 0 && entry.Attr.Revision < m.inoMaxRev[entry.Ino] {
				// Stale revision behind observed high-water mark; do not install.
			} else {
				advanced := false
				if entry.Attr.Revision > 0 && m.observeRevLocked(entry.Ino, entry.Attr.Revision) {
					advanced = true
				}
				if elem, ok := m.attrMap[entry.Ino]; ok {
					item := elem.Value.(*attrEntry)
					if entry.Attr.Revision == 0 || item.attr.Revision <= entry.Attr.Revision {
						if item.attr.Revision > 0 && entry.Attr.Revision > item.attr.Revision {
							advanced = true
						}
						item.attr = *entry.Attr
						item.expiresAt = now.Add(m.cfg.AttrTTL)
						m.attrLRU.MoveToFront(elem)
					}
				} else {
					ae := &attrEntry{ino: entry.Ino, attr: *entry.Attr, expiresAt: now.Add(m.cfg.AttrTTL)}
					m.attrMap[entry.Ino] = m.attrLRU.PushFront(ae)
				}
				if advanced {
					revAdvancedInos = append(revAdvancedInos, entry.Ino)
				}
			}
		}
		if m.posEntryEnabled() {
			m.putDentryLocked(dirIno, entry.Name, true, entry.Ino, now.Add(m.cfg.EntryTTL))
		}
	}
	for m.attrLRU.Len() > m.cfg.MaxAttrEntries {
		back := m.attrLRU.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*attrEntry)
		delete(m.attrMap, ev.ino)
		m.attrLRU.Remove(back)
	}
	return revAdvancedInos
}

func (m *metaCache) putDir(dirIno uint64, entries []inofs.DirEntry, now time.Time) []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.installDirLocked(dirIno, entries, now, nil)
}

// Published sources are frozen. Reject a page that contradicts live proof
// instead of inferring a new namespace from request order.
func (m *metaCache) validPageLocked(parent uint64, entries []inofs.DirEntry, fence dirPrefetchFence, now time.Time) bool {
	if m.resetGen != fence.resetGen || m.attrResetGen != fence.attrResetGen {
		return false
	}
	for _, e := range entries {
		ino, priorID, hit := m.getDentryLocked(parent, e.Name, now, true)
		if hit == lookupHitNegative || e.Attr != nil && m.stalePublishedAttr(*e.Attr) {
			return false
		}
		if hit == lookupHitPositive && ino != e.Ino {
			// Branch numbers can change after eviction of the original NodeID mapping.
			if m.resolver == nil {
				return false
			}
			if _, live := m.resolver.ResolveNodeID(ino); live {
				return false
			}
			id, live := m.resolver.ResolveNodeID(e.Ino)
			a := inofs.Attr{Kind: e.Kind, Size: -1}
			if e.Attr != nil {
				a = *e.Attr
			}
			if !live || (priorID != "" && priorID != id) || !m.matchesPublishedLocked(ino, id, a, now) {
				return false
			}
		}
		if el := m.attrMap[e.Ino]; e.Attr != nil && el != nil {
			item := el.Value.(*attrEntry)
			if !now.After(item.expiresAt) && !inofs.PublishedAttrMatches(item.attr, *e.Attr) {
				return false
			}
		}
	}
	return true
}

// Sharing a fetch does not make its first receiver the authority for later streams.
func (m *metaCache) deliverPage(parent uint64, page inofs.DirPage, fence dirPrefetchFence) (inofs.DirPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	if m.dirMutResetGen != fence.dirMutReset || !m.validPageLocked(parent, page.Entries, fence, now) {
		return inofs.DirPage{}, inofs.ErrAgain
	}
	copied := false
	for i, e := range page.Entries {
		if e.Attr == nil {
			if el := m.attrMap[e.Ino]; el != nil && !now.After(el.Value.(*attrEntry).expiresAt) {
				if !copied {
					page.Entries = append([]inofs.DirEntry(nil), page.Entries...)
					copied = true
				}
				a := el.Value.(*attrEntry).attr
				page.Entries[i].Attr = &a
			}
		}
	}
	return page, nil
}

func (m *metaCache) putDirIfUnchanged(dirIno uint64, entries []inofs.DirEntry, fence dirPrefetchFence, now time.Time, complete bool) ([]uint64, bool) {
	return m.putDirIfUnchangedWithActiveWrites(dirIno, entries, fence, nil, now, complete)
}

func (m *metaCache) putDirIfUnchangedWithActiveWrites(
	dirIno uint64,
	entries []inofs.DirEntry,
	fence dirPrefetchFence,
	activeWrites map[uint64]struct{},
	now time.Time,
	complete bool,
) ([]uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cfg.PreparePublishedPage != nil {
		if !m.validPageLocked(dirIno, entries, fence, now) {
			return nil, false
		}
		// A late subset cannot prove that a concurrently seen child is absent.
		complete = complete && m.dirMutResetGen == fence.dirMutReset && m.dirMutGen[dirIno] == fence.dirMutGen
		m.bumpDirObservedLocked(dirIno)
		if !complete {
			return m.warmDirEntriesLocked(dirIno, entries, now, nil), true
		}
	} else if m.resetGen != fence.resetGen || m.dirMutResetGen != fence.dirMutReset || m.dirMutGen[dirIno] != fence.dirMutGen {
		return nil, false
	}
	revAdvanced := m.installDirLocked(dirIno, entries, now, func(ino uint64) bool {
		if activeWrites != nil {
			if _, all := activeWrites[0]; all {
				return false
			}
			if _, active := activeWrites[ino]; active {
				return false
			}
		}
		return m.attrResetGen == fence.attrResetGen && m.inoAttrMutSeq[ino] <= fence.attrMutSeq
	})
	return revAdvanced, true
}

func (m *metaCache) installDirLocked(dirIno uint64, entries []inofs.DirEntry, now time.Time, childAttrAllowed func(uint64) bool) []uint64 {
	revAdvancedInos := m.warmDirEntriesLocked(dirIno, entries, now, childAttrAllowed)

	if !m.dirEnabled() || len(entries) > defaultMaxDirChildren {
		return revAdvancedInos
	}

	attrEnabled := m.attrEnabled()
	ttl := m.cfg.DirTTL
	children := make(map[string]dirChild, len(entries))
	for _, entry := range entries {
		if entry.Name == "." || entry.Name == ".." {
			continue
		}
		cp := dirChild{
			Ino:          entry.Ino,
			Kind:         entry.Kind,
			nodeID:       m.publishedID(entry.Ino),
			attrResetGen: m.attrResetGen,
			attrMutSeq:   m.inoAttrMutSeq[entry.Ino],
		}
		// Do not duplicate Published permissions beyond the lifetime of the attr cache,
		// and do not store frozen embedded attrs when attrMap is enabled.
		if m.cfg.PreparePublishedPage == nil && !attrEnabled && entry.Attr != nil && (childAttrAllowed == nil || childAttrAllowed(entry.Ino)) {
			if entry.Attr.Revision == 0 || entry.Attr.Revision >= m.inoMaxRev[entry.Ino] {
				if entry.Attr.Revision > 0 && m.observeRevLocked(entry.Ino, entry.Attr.Revision) {
					revAdvancedInos = append(revAdvancedInos, entry.Ino)
				}
				attrCopy := *entry.Attr
				cp.Attr = &attrCopy
			}
		}
		children[entry.Name] = cp
	}
	dirGen := m.dirGens[dirIno]
	if elem, ok := m.dirMap[dirIno]; ok {
		dir := elem.Value.(*dirEntryCache)
		dir.dirGen = dirGen
		dir.entries = children
		dir.expiresAt = now.Add(ttl)
		m.dirLRU.MoveToFront(elem)
		return revAdvancedInos
	}

	dir := &dirEntryCache{
		dirIno:    dirIno,
		dirGen:    dirGen,
		entries:   children,
		expiresAt: now.Add(ttl),
	}
	m.dirMap[dirIno] = m.dirLRU.PushFront(dir)
	for m.dirLRU.Len() > m.cfg.MaxDirEntries {
		back := m.dirLRU.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*dirEntryCache)
		delete(m.dirMap, ev.dirIno)
		m.dirLRU.Remove(back)
	}
	return revAdvancedInos
}

func (m *metaCache) dirAddChild(parentIno uint64, name string, attr inofs.Attr, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dirAddChildLocked(parentIno, name, attr, now)
}

func (m *metaCache) dirAddChildLocked(parentIno uint64, name string, attr inofs.Attr, now time.Time) {
	elem, ok := m.dirMap[parentIno]
	if !ok {
		return
	}
	dir := elem.Value.(*dirEntryCache)
	if dir.dirGen != m.dirGens[parentIno] || now.After(dir.expiresAt) {
		m.dirLRU.Remove(elem)
		delete(m.dirMap, parentIno)
		return
	}
	if _, exists := dir.entries[name]; !exists && len(dir.entries) >= defaultMaxDirChildren {
		m.dirLRU.Remove(elem)
		delete(m.dirMap, parentIno)
		return
	}
	var attrPtr *inofs.Attr
	if m.cfg.PreparePublishedPage == nil && !m.attrEnabled() {
		attrCopy := attr
		attrPtr = &attrCopy
	}
	dir.entries[name] = dirChild{
		Ino:          attr.Ino,
		Kind:         attr.Kind,
		Attr:         attrPtr,
		nodeID:       m.publishedID(attr.Ino),
		attrResetGen: m.attrResetGen,
		attrMutSeq:   m.inoAttrMutSeq[attr.Ino],
	}
}

func (m *metaCache) dirRemoveChild(parentIno uint64, name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	elem, ok := m.dirMap[parentIno]
	if !ok {
		return
	}
	dir := elem.Value.(*dirEntryCache)
	delete(dir.entries, name)
}

func (m *metaCache) markDirEmptyLocked(dirIno uint64, now time.Time) {
	if !m.dirEnabled() {
		return
	}
	dir := &dirEntryCache{
		dirIno:    dirIno,
		dirGen:    m.dirGens[dirIno],
		entries:   make(map[string]dirChild),
		expiresAt: now.Add(m.cfg.DirTTL),
	}
	if elem, ok := m.dirMap[dirIno]; ok {
		m.dirLRU.Remove(elem)
	}
	m.dirMap[dirIno] = m.dirLRU.PushFront(dir)
	for m.dirLRU.Len() > m.cfg.MaxDirEntries {
		back := m.dirLRU.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*dirEntryCache)
		delete(m.dirMap, ev.dirIno)
		m.dirLRU.Remove(back)
	}
}

func (m *metaCache) commitMkdir(parent uint64, name string, attr inofs.Attr, fence dirPrefetchFence, now time.Time) (bool, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	parentClean := m.resetGen == fence.resetGen &&
		m.dirMutResetGen == fence.dirMutReset &&
		m.dirMutGen[parent] == fence.dirMutGen
	childClean := m.resetGen == fence.resetGen &&
		m.dirMutResetGen == fence.dirMutReset &&
		m.dirMutGen[attr.Ino] <= fence.dirMutSeq &&
		m.attrResetGen == fence.attrResetGen &&
		m.inoAttrMutSeq[attr.Ino] <= fence.attrMutSeq

	m.bumpDirMutGenLocked(parent)
	m.bumpInoAttrMutLocked(attr.Ino)
	m.touchParentAttrLocked(parent, 1, now)

	if parentClean {
		if m.posEntryEnabled() && name != "." && name != ".." {
			m.putDentryLocked(parent, name, true, attr.Ino, now.Add(m.cfg.EntryTTL))
		}
		m.dirAddChildLocked(parent, name, attr, now)
	} else {
		m.invalidateDentryLocked(parent, name)
		m.invalidateDirListingOnlyLocked(parent)
	}

	if parentClean && childClean {
		m.markDirEmptyLocked(attr.Ino, now)
		revAdvanced := m.putAttrIfNewerLocked(attr, now)
		return true, revAdvanced
	}

	m.observeRevLocked(attr.Ino, attr.Revision)
	m.invalidateAttrLocked(attr.Ino)
	m.invalidateDirLocked(attr.Ino)
	return false, false
}

func (m *metaCache) invalidateDir(dirIno uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.invalidateDirLocked(dirIno)
}

func (m *metaCache) invalidateDirLocked(dirIno uint64) {
	m.nextGen++
	m.dirGens[dirIno] = m.nextGen
	m.bumpDirMutGenLocked(dirIno)
	if elem, ok := m.dirMap[dirIno]; ok {
		m.dirLRU.Remove(elem)
		delete(m.dirMap, dirIno)
	}
}

func (m *metaCache) invalidateDirListingOnly(dirIno uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.invalidateDirListingOnlyLocked(dirIno)
}

func (m *metaCache) invalidateDirListingOnlyLocked(dirIno uint64) {
	m.bumpDirMutGenLocked(dirIno)
	if elem, ok := m.dirMap[dirIno]; ok {
		m.dirLRU.Remove(elem)
		delete(m.dirMap, dirIno)
	}
}

func (m *metaCache) resetAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.resetGen++
	m.nextGen++
	m.dirGens = make(map[uint64]uint64)
	m.dirMutResetGen++
	m.dirMutGen = make(map[uint64]uint64)
	m.attrResetGen++
	m.inoAttrMutSeq = make(map[uint64]uint64)
	m.inoMaxRev = make(map[uint64]int64)
	m.attrMap = make(map[uint64]*list.Element)
	m.attrLRU.Init()
	m.dentMap = make(map[dentryKey]*list.Element)
	m.dentLRU.Init()
	m.dirMap = make(map[uint64]*list.Element)
	m.dirLRU.Init()
}
