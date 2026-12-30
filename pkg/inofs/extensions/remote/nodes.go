package remote

import (
	"container/list"
	"sort"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Pure Ino <-> NodeID Bijective Table */

// maxRemoteIno keeps remote-assigned inode numbers strictly below the virtual
// inode partitions (git, localize, posix special, writeback temp).
const maxRemoteIno uint64 = inofs.RemoteInoMax

type nodeEntry struct {
	ino              uint64
	nodeID           string
	parentIno        uint64
	kind             inofs.NodeKind
	size             int64
	revision         int64
	mode             uint32
	explicitZeroMode bool
	hasMode          bool
	nlink            uint32
	storageType      string
	contentLayout    string
	mtimeMs          int64
	hasMtimeMs       bool
	ctimeMs          int64
	virtual          bool
	pinned           bool
	pinCount         int
	lruElem          *list.Element
}

type nodeMeta struct {
	ino              uint64
	nodeID           string
	parentIno        uint64
	kind             inofs.NodeKind
	size             int64
	revision         int64
	mode             uint32
	explicitZeroMode bool
	storageType      string
	contentLayout    string
}

type dentryHintKey struct {
	parentIno uint64
	name      string
}

type nodeTable struct {
	published   bool
	mu          sync.Mutex
	maxNodes    int
	defaultUID  uint32
	defaultGID  uint32
	nextIno     uint64
	byIno       map[uint64]*nodeEntry
	byNodeID    map[string]uint64
	dentryHints map[dentryHintKey]uint64
	lru         *list.List
}

func newNodeTable(maxNodes int, defaultUID, defaultGID uint32) *nodeTable {
	if maxNodes <= 0 {
		maxNodes = defaultMaxNodes
	}
	return &nodeTable{
		maxNodes:    maxNodes,
		defaultUID:  defaultUID,
		defaultGID:  defaultGID,
		nextIno:     inofs.RootIno + 1,
		byIno:       make(map[uint64]*nodeEntry),
		byNodeID:    make(map[string]uint64),
		dentryHints: make(map[dentryHintKey]uint64),
		lru:         list.New(),
	}
}

func (t *nodeTable) pinRoot(nodeID string, attr client.V2MetaAttr) inofs.Attr {
	t.mu.Lock()
	defer t.mu.Unlock()

	if nodeID == "" {
		nodeID = attr.NodeID
	}
	if nodeID == "" {
		nodeID = "root"
	}
	attr.NodeID = nodeID
	if attr.Kind == "" {
		attr.Kind = client.V2MetaKindDir
	}

	if old, ok := t.byIno[inofs.RootIno]; ok && old.nodeID != nodeID {
		delete(t.byNodeID, old.nodeID)
	}
	if prevIno, ok := t.byNodeID[nodeID]; ok && prevIno != inofs.RootIno {
		if prev := t.byIno[prevIno]; prev != nil {
			if prev.lruElem != nil {
				t.lru.Remove(prev.lruElem)
			}
			delete(t.byIno, prevIno)
		}
	}

	entry := &nodeEntry{
		ino:       inofs.RootIno,
		nodeID:    nodeID,
		parentIno: inofs.RootIno,
		pinned:    true,
	}
	entry.applyV2Attr(attr, false)
	t.byIno[inofs.RootIno] = entry
	t.byNodeID[nodeID] = inofs.RootIno
	return t.toInofsAttr(entry)
}

func (t *nodeTable) intern(attr client.V2MetaAttr, parentHint uint64) inofs.Attr {
	out, _ := t.internWithPrevRevMode(attr, parentHint, false)
	return out
}

func (t *nodeTable) internWithPrevRevMode(attr client.V2MetaAttr, parentHint uint64, expectZeroMode bool) (inofs.Attr, int64) {
	return t.internWithOptions(attr, parentHint, expectZeroMode, false)
}

func (t *nodeTable) internWithOptions(attr client.V2MetaAttr, parentHint uint64, expectZeroMode, pin bool) (inofs.Attr, int64) {
	pins := 0
	if pin {
		pins = 1
	}
	return t.internWithPins(attr, parentHint, expectZeroMode, pins)
}

func (t *nodeTable) internWithPins(attr client.V2MetaAttr, parentHint uint64, expectZeroMode bool, pins int) (inofs.Attr, int64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.internWithPinsLocked(attr, parentHint, expectZeroMode, pins)
}

func (t *nodeTable) observeLocked(entry *nodeEntry, attr client.V2MetaAttr, expectZeroMode bool) {
	// Unknown Published revisions may restrict permissions, but cannot
	// erase the version against which subsequent read plans are checked.
	if t.published && entry.kind == inofs.KindRegular && entry.revision > 0 && attr.Revision == 0 {
		if attr.HasMode {
			entry.mode &= attr.Mode
			entry.explicitZeroMode = entry.mode == 0
			entry.hasMode = true
		}
		return
	}
	entry.applyV2Attr(attr, expectZeroMode)
}

func (t *nodeTable) internWithPinsLocked(attr client.V2MetaAttr, parentHint uint64, expectZeroMode bool, pins int) (inofs.Attr, int64) {
	if existingIno, ok := t.byNodeID[attr.NodeID]; ok {
		entry := t.byIno[existingIno]
		prevRev := entry.revision
		t.observeLocked(entry, attr, expectZeroMode)
		if !entry.pinned && parentHint != 0 {
			entry.parentIno = parentHint
		}
		if pins > 0 && !entry.pinned {
			entry.pinCount += pins
			if entry.lruElem != nil {
				t.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
		} else if entry.pinCount == 0 && !entry.pinned && entry.lruElem != nil {
			t.lru.MoveToFront(entry.lruElem)
		}
		return t.toInofsAttr(entry), prevRev
	}

	return t.insertLocked(attr, parentHint, expectZeroMode, pins), 0
}

func (t *nodeTable) internNameLocked(attr client.V2MetaAttr, parent uint64) uint64 {
	if ino, ok := t.byNodeID[attr.NodeID]; ok {
		if el := t.byIno[ino].lruElem; el != nil {
			t.lru.MoveToFront(el)
		}
		return ino
	}
	return t.insertLocked(attr, parent, false, 0).Ino
}

func (t *nodeTable) insertLocked(attr client.V2MetaAttr, parentHint uint64, expectZeroMode bool, pins int) inofs.Attr {
	ino := t.allocInoLocked()
	entry := &nodeEntry{
		ino:       ino,
		nodeID:    attr.NodeID,
		parentIno: parentHint,
	}
	entry.applyV2Attr(attr, expectZeroMode)
	t.byIno[ino] = entry
	t.byNodeID[attr.NodeID] = ino
	if pins > 0 {
		entry.pinCount = pins
	} else {
		entry.lruElem = t.lru.PushFront(entry)
		t.evictLocked()
	}
	return t.toInofsAttr(entry)
}

func (t *nodeTable) pinIno(ino uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry := t.byIno[ino]
	if entry == nil || entry.pinned {
		return
	}
	entry.pinCount++
	if entry.lruElem != nil {
		t.lru.Remove(entry.lruElem)
		entry.lruElem = nil
	}
}

func (t *nodeTable) tryPinIno(ino uint64) bool {
	if ino == 0 {
		return false
	}
	if ino == inofs.RootIno {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok {
		return false
	}
	if !entry.pinned {
		entry.pinCount++
		if entry.lruElem != nil {
			t.lru.Remove(entry.lruElem)
			entry.lruElem = nil
		}
	}
	return true
}

func (t *nodeTable) unpinIno(ino uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry := t.byIno[ino]
	if entry == nil || entry.pinned || entry.pinCount <= 0 {
		return
	}
	entry.pinCount--
	if entry.pinCount == 0 && entry.lruElem == nil {
		entry.lruElem = t.lru.PushFront(entry)
		t.evictLocked()
	}
}

func (t *nodeTable) allocInoLocked() uint64 {
	for {
		ino := t.nextIno
		if ino < inofs.RootIno+1 || ino > maxRemoteIno {
			ino = inofs.RootIno + 1
		}
		t.nextIno = ino + 1
		if _, busy := t.byIno[ino]; !busy {
			return ino
		}
	}
}

func (t *nodeTable) evictLocked() {
	for t.lru.Len() > t.maxNodes {
		back := t.lru.Back()
		if back == nil {
			return
		}
		entry := back.Value.(*nodeEntry)
		t.lru.Remove(back)
		entry.lruElem = nil
		if entry.pinned || entry.pinCount > 0 {
			continue
		}
		delete(t.byIno, entry.ino)
		if cur, ok := t.byNodeID[entry.nodeID]; ok && cur == entry.ino {
			delete(t.byNodeID, entry.nodeID)
		}
	}
}

func (t *nodeTable) nodeID(ino uint64) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok {
		return "", false
	}
	if entry.pinCount == 0 && !entry.pinned && entry.lruElem != nil {
		t.lru.MoveToFront(entry.lruElem)
	}
	return entry.nodeID, true
}

func (t *nodeTable) inoOf(nodeID string) (uint64, bool) {
	if nodeID == "" {
		return 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	ino, ok := t.byNodeID[nodeID]
	return ino, ok
}

func (e *nodeEntry) toNodeMeta() nodeMeta {
	return nodeMeta{
		ino:              e.ino,
		nodeID:           e.nodeID,
		parentIno:        e.parentIno,
		kind:             e.kind,
		size:             e.size,
		revision:         e.revision,
		mode:             e.mode,
		explicitZeroMode: e.explicitZeroMode,
		storageType:      e.storageType,
		contentLayout:    e.contentLayout,
	}
}

func (t *nodeTable) metaOf(ino uint64) (nodeMeta, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok {
		return nodeMeta{}, false
	}
	if entry.pinCount == 0 && !entry.pinned && entry.lruElem != nil {
		t.lru.MoveToFront(entry.lruElem)
	}
	return entry.toNodeMeta(), true
}

func (t *nodeTable) attrOf(ino uint64) (inofs.Attr, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok {
		return inofs.Attr{}, false
	}
	return t.toInofsAttr(entry), true
}

func (t *nodeTable) attrFromV2(ino uint64, a client.V2MetaAttr, rev int64) inofs.Attr {
	entry := &nodeEntry{ino: ino}
	entry.applyV2Attr(a, false)
	if rev > 0 {
		entry.revision = rev
	}
	return t.toInofsAttr(entry)
}

func (t *nodeTable) pinMetaOf(ino uint64) (nodeMeta, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok {
		return nodeMeta{}, false
	}
	if !entry.pinned {
		entry.pinCount++
		if entry.lruElem != nil {
			t.lru.Remove(entry.lruElem)
			entry.lruElem = nil
		}
	}
	return entry.toNodeMeta(), true
}

func (t *nodeTable) parentOf(ino uint64) uint64 {
	if ino == inofs.RootIno {
		return inofs.RootIno
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok || entry.parentIno == 0 {
		return ino
	}
	return entry.parentIno
}

func (t *nodeTable) setParentHint(ino, parentIno uint64) {
	if ino == inofs.RootIno || parentIno == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if entry, ok := t.byIno[ino]; ok && !entry.pinned {
		entry.parentIno = parentIno
	}
}

// Compare with live local mappings before earlier pages of a delayed listing
// can displace the conflicting name from a smaller cache.
func (t *nodeTable) checkPublishedNamesLocked(parent uint64, entries []client.V2MetaDirEntry) error {
	for _, e := range entries {
		old := t.byIno[t.dentryHints[dentryHintKey{parentIno: parent, name: e.Name}]]
		id := e.NodeID
		if old != nil && old.nodeID != id {
			return inofs.ErrAgain
		}
		if current := t.byIno[t.byNodeID[id]]; current != nil && (current.revision > 0 || current.hasMode) {
			if !inofs.PublishedAttrMatches(t.toInofsAttr(current), publishedEntryAttr(e)) {
				return inofs.ErrAgain
			}
		}
	}
	return nil
}

func (t *nodeTable) setDentryHint(parentIno uint64, name string, childIno uint64) {
	if parentIno == 0 || name == "" || childIno == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	t.setDentryHintLocked(parentIno, name, childIno)
}

func (t *nodeTable) setDentryHintLocked(parentIno uint64, name string, childIno uint64) {
	if len(t.dentryHints) >= t.maxNodes {
		clear(t.dentryHints)
	}
	t.dentryHints[dentryHintKey{parentIno: parentIno, name: name}] = childIno
}

func (t *nodeTable) takeDentryHint(parentIno uint64, name string) (uint64, bool) {
	if parentIno == 0 || name == "" {
		return 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	key := dentryHintKey{parentIno: parentIno, name: name}
	ino, ok := t.dentryHints[key]
	if ok {
		delete(t.dentryHints, key)
	}
	return ino, ok
}

func (t *nodeTable) updateRevision(ino uint64, revision, size int64) (accepted, advanced bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok {
		return false, false
	}
	if revision > 0 && entry.revision > revision {
		return false, false
	}
	if t.published && revision > 0 && entry.revision == revision && size >= 0 && entry.size != size {
		return false, false
	}
	advanced = revision > entry.revision
	if advanced {
		entry.revision = revision
	}
	if size >= 0 {
		entry.size = size
	}
	return true, advanced
}

// updateExistingV2Attr refreshes metadata/revision for an already-tracked
// node_id without allocating a new inode. Batch responses can carry optional
// attrs without changing the existing BatchReader contract.
func (t *nodeTable) updateExistingV2Attr(ino uint64, attr client.V2MetaAttr) (inofs.Attr, inofs.Attr, bool) {
	if attr.NodeID == "" {
		return inofs.Attr{}, inofs.Attr{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.byNodeID[attr.NodeID] != ino {
		return inofs.Attr{}, inofs.Attr{}, false
	}
	entry := t.byIno[ino]
	if entry == nil {
		return inofs.Attr{}, inofs.Attr{}, false
	}
	// A concurrent refresh may have established this revision after batch validation.
	if t.published && attr.Revision > 0 {
		if entry.revision > attr.Revision || (entry.revision == attr.Revision && entry.size != attr.Size) {
			return inofs.Attr{}, inofs.Attr{}, false
		}
	}
	prior := t.toInofsAttr(entry)
	t.observeLocked(entry, attr, false)
	return t.toInofsAttr(entry), prior, true
}

func (t *nodeTable) forgetIno(ino uint64) {
	if ino == inofs.RootIno {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	entry, ok := t.byIno[ino]
	if !ok || entry.pinned || entry.pinCount > 0 {
		return
	}
	if entry.lruElem != nil {
		t.lru.Remove(entry.lruElem)
		entry.lruElem = nil
	}
	delete(t.byIno, ino)
	if cur, ok := t.byNodeID[entry.nodeID]; ok && cur == ino {
		delete(t.byNodeID, entry.nodeID)
	}
}

func (t *nodeTable) snapshotInos() []uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	out := make([]uint64, 0, len(t.byIno))
	for ino := range t.byIno {
		out = append(out, ino)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (t *nodeTable) count() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.byIno)
}

func (e *nodeEntry) applyV2Attr(a client.V2MetaAttr, expectZeroMode bool) {
	if e.revision > 0 && a.Revision > 0 && a.Revision < e.revision {
		return
	}
	e.kind = v2KindToInofs(a.Kind)
	e.size = a.Size
	e.revision = a.Revision
	e.hasMode = a.HasMode
	if perm := a.Mode & 0o7777; perm != 0 {
		e.mode = perm
		e.explicitZeroMode = false
	} else if a.HasMode || expectZeroMode || e.explicitZeroMode {
		e.mode = 0
		e.explicitZeroMode = true
	} else {
		e.mode = normalizeMode(e.kind, a.Mode)
	}
	e.nlink = normalizeNlink(e.kind, a.Nlink)
	if a.StorageType != "" {
		e.storageType = a.StorageType
	}
	if a.ContentLayout != "" {
		e.contentLayout = a.ContentLayout
	}
	if a.HasMtimeMs || a.MtimeMs != 0 {
		e.mtimeMs = a.MtimeMs
		e.hasMtimeMs = true
	}
	if a.CtimeMs != 0 {
		e.ctimeMs = a.CtimeMs
	} else if e.ctimeMs == 0 && e.hasMtimeMs && e.mtimeMs != 0 {
		e.ctimeMs = e.mtimeMs
	}
	e.virtual = a.Virtual
}

func (t *nodeTable) toInofsAttr(e *nodeEntry) inofs.Attr {
	var mtime time.Time
	if e.hasMtimeMs {
		mtime = time.UnixMilli(e.mtimeMs)
	} else {
		mtime = unixMilliTime(e.mtimeMs)
	}
	ctime := unixMilliTime(e.ctimeMs)
	if ctime.IsZero() {
		ctime = mtime
	}
	return inofs.Attr{
		Ino:           e.ino,
		Kind:          e.kind,
		Size:          e.size,
		Blocks:        inofs.CalcBlocks(e.size),
		Mode:          e.mode,
		Nlink:         e.nlink,
		UID:           t.defaultUID,
		GID:           t.defaultGID,
		Atime:         mtime,
		Mtime:         mtime,
		Ctime:         ctime,
		Revision:      e.revision,
		StorageType:   e.storageType,
		ContentLayout: e.contentLayout,
		Virtual:       e.virtual,
	}
}

func v2KindToInofs(k client.V2MetaKind) inofs.NodeKind {
	switch k {
	case client.V2MetaKindDir:
		return inofs.KindDir
	case client.V2MetaKindSymlink:
		return inofs.KindSymlink
	default:
		return inofs.KindRegular
	}
}

func inofsKindToV2(k inofs.NodeKind) client.V2MetaKind {
	switch k {
	case inofs.KindDir:
		return client.V2MetaKindDir
	case inofs.KindSymlink:
		return client.V2MetaKindSymlink
	default:
		return client.V2MetaKindFile
	}
}

func normalizeMode(kind inofs.NodeKind, mode uint32) uint32 {
	perm := mode & 0o7777
	if perm != 0 {
		return perm
	}
	switch kind {
	case inofs.KindDir:
		return 0o755
	case inofs.KindSymlink:
		return 0o777
	default:
		return 0o644
	}
}

func normalizeNlink(kind inofs.NodeKind, nlink uint32) uint32 {
	if nlink > 0 {
		return nlink
	}
	if kind == inofs.KindDir {
		return 2
	}
	return 1
}

func unixMilliTime(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}
