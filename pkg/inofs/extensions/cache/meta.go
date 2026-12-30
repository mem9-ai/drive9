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
	dirGen    uint64
	expiresAt time.Time
}

type cachedDirChild struct {
	entry        inofs.DirEntry
	attrResetGen uint64
	attrMutSeq   uint64
}

type dirEntryCache struct {
	dirIno    uint64
	dirGen    uint64
	entries   map[string]cachedDirChild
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

type metaCache struct {
	cfg Config

	mu      sync.Mutex
	nextGen uint64
	dirGens map[uint64]uint64

	dirMutResetGen uint64
	nextDirMutSeq  uint64
	dirMutGen      map[uint64]uint64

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

func (m *metaCache) bumpDirMutGenLocked(dirIno uint64) {
	if dirIno == 0 {
		return
	}
	if _, exists := m.dirMutGen[dirIno]; !exists && len(m.dirMutGen) >= maxTrackedDirMutGens {
		m.dirMutResetGen++
		clear(m.dirMutGen)
	}
	m.nextDirMutSeq++
	m.dirMutGen[dirIno] = m.nextDirMutSeq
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

func (m *metaCache) bumpDirMutGens(dirInos ...uint64) {
	m.mu.Lock()
	for _, ino := range dirInos {
		m.bumpDirMutGenLocked(ino)
	}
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
				return item.childIno, lookupHitPositive
			}
			return 0, lookupHitNegative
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
				if m.posEntryEnabled() {
					return child.entry.Ino, lookupHitPositive
				}
			} else if m.negEntryEnabled(name) {
				return 0, lookupHitNegative
			}
		}
	}

	return 0, lookupMiss
}

func (m *metaCache) peekChildForInvalidation(parent uint64, name string) (uint64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if elem, ok := m.dirMap[parent]; ok {
		dir := elem.Value.(*dirEntryCache)
		if child, exists := dir.entries[name]; exists {
			return child.entry.Ino, true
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
func (m *metaCache) peekFreshChild(parent uint64, name string, now time.Time) (uint64, bool) {
	if name == "." || name == ".." {
		return 0, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	curGen := m.dirGens[parent]
	key := dentryKey{parent: parent, name: name}
	if elem, ok := m.dentMap[key]; ok {
		item := elem.Value.(*dentryEntry)
		if item.dirGen == curGen && !now.After(item.expiresAt) {
			if item.positive && item.childIno != 0 {
				return item.childIno, true
			}
			return 0, false
		}
	}
	if elem, ok := m.dirMap[parent]; ok {
		dir := elem.Value.(*dirEntryCache)
		if dir.dirGen == curGen && !now.After(dir.expiresAt) {
			if child, exists := dir.entries[name]; exists && child.entry.Ino != 0 {
				return child.entry.Ino, true
			}
		}
	}
	return 0, false
}

func (m *metaCache) putDentryPositive(parent uint64, name string, childIno uint64, now time.Time) {
	if !m.posEntryEnabled() || name == "." || name == ".." {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putDentryLocked(parent, name, true, childIno, now.Add(m.cfg.EntryTTL))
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

func (m *metaCache) putDentryLocked(parent uint64, name string, positive bool, childIno uint64, expiresAt time.Time) {
	key := dentryKey{parent: parent, name: name}
	dirGen := m.dirGens[parent]
	if elem, ok := m.dentMap[key]; ok {
		item := elem.Value.(*dentryEntry)
		item.positive = positive
		item.childIno = childIno
		item.dirGen = dirGen
		item.expiresAt = expiresAt
		m.dentLRU.MoveToFront(elem)
		return
	}
	item := &dentryEntry{
		key:       key,
		positive:  positive,
		childIno:  childIno,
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
	for _, cached := range dir.entries {
		cp := cached.entry
		cp.Attr = nil
		if attrEnabled {
			if ae, ok := m.attrMap[cp.Ino]; ok {
				item := ae.Value.(*attrEntry)
				if !now.After(item.expiresAt) {
					attrCopy := item.attr
					cp.Attr = &attrCopy
				} else {
					m.attrLRU.Remove(ae)
					delete(m.attrMap, cp.Ino)
				}
			}
		} else if cached.entry.Attr != nil &&
			m.attrResetGen == cached.attrResetGen &&
			m.inoAttrMutSeq[cp.Ino] == cached.attrMutSeq {
			attrCopy := *cached.entry.Attr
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

func (m *metaCache) putDirIfUnchanged(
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
	children := make(map[string]cachedDirChild, len(entries))
	for _, entry := range entries {
		if entry.Name == "." || entry.Name == ".." {
			continue
		}
		cp := entry
		cp.Attr = nil
		if !attrEnabled && entry.Attr != nil && (childAttrAllowed == nil || childAttrAllowed(entry.Ino)) {
			if entry.Attr.Revision == 0 || entry.Attr.Revision >= m.inoMaxRev[entry.Ino] {
				if entry.Attr.Revision > 0 && m.observeRevLocked(entry.Ino, entry.Attr.Revision) {
					revAdvancedInos = append(revAdvancedInos, entry.Ino)
				}
				attrCopy := *entry.Attr
				cp.Attr = &attrCopy
			}
		}
		children[entry.Name] = cachedDirChild{
			entry:        cp,
			attrResetGen: m.attrResetGen,
			attrMutSeq:   m.inoAttrMutSeq[entry.Ino],
		}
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
	if !m.attrEnabled() {
		attrCopy := attr
		attrPtr = &attrCopy
	}
	dir.entries[name] = cachedDirChild{
		entry: inofs.DirEntry{
			Ino:  attr.Ino,
			Name: name,
			Kind: attr.Kind,
			Attr: attrPtr,
		},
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
		entries:   make(map[string]cachedDirChild),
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
