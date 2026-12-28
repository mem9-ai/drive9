package published

import (
	"container/list"
	"context"
	"sort"
	"sync"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

// CheckBindBusy performs the in-memory D8 preflight for binding at rawPath.
// It performs no Main I/O and is also safe to call from the mount's atIdle
// recheck before committing a route swap.
func (r *Router) CheckBindBusy(ctx context.Context, rawPath string) error {
	if r == nil {
		return inofs.ErrStale
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	path, _, err := validateBindingPath(rawPath)
	if err != nil {
		return err
	}

	r.mu.Lock()
	writable := make([]uint64, 0, len(r.mainWritable))
	for ino := range r.mainWritable {
		writable = append(writable, ino)
	}
	r.mu.Unlock()

	var pending writeback.PendingSnapshot
	if r.cfg.WritebackSnapshot != nil {
		pending = r.cfg.WritebackSnapshot()
	}

	pathsAt := func(ino uint64) ([]string, bool) {
		if ino == inofs.RootIno {
			return []string{"/"}, false
		}
		return r.index.aliases(ino, 64)
	}
	for _, inode := range pending.Inodes {
		writable = append(writable, inode.Ino)
	}
	for _, ino := range writable {
		paths, unknown := pathsAt(ino)
		if len(paths) == 0 || unknown {
			return inofs.ErrBusy
		}
		for _, alias := range paths {
			if pathAtOrUnder(alias, path) {
				return inofs.ErrBusy
			}
		}
	}
	for _, dentry := range pending.Dentries {
		if dentry.Name == "" || dentry.Name == "." || dentry.Name == ".." {
			return inofs.ErrBusy
		}
		parentPaths, unknown := pathsAt(dentry.ParentIno)
		if len(parentPaths) == 0 || unknown {
			return inofs.ErrBusy
		}
		for _, parentPath := range parentPaths {
			childPath := joinProjectedPath(parentPath, dentry.Name)
			if pathAtOrUnder(childPath, path) || pathIsAncestorOf(childPath, path) {
				return inofs.ErrBusy
			}
		}
	}
	return nil
}

// RecordKernelEntry captures handles opened from READDIRPLUS without another Lookup.
func (r *Router) RecordKernelEntry(parent, child uint64, name string) {
	if !inofs.IsPublishedIno(parent) && !inofs.IsPublishedIno(child) {
		r.index.record(parent, name, child, false, 0)
	}
}

type dentryKey struct {
	parent uint64
	name   string
}

type dentryRecord struct {
	key   dentryKey
	child uint64
	isDir bool
	nlink uint32
	elem  *list.Element
}

type aliasSet struct {
	keys map[dentryKey]struct{}
	lost bool // History overflow invalidated the link counts of all surviving edges.
}

// mainDentryIndex is the small, bounded Main-only index used for bind control
// and shadowed-handle inheritance. It is never used for normal FUSE routing.
type mainDentryIndex struct {
	mu            sync.Mutex
	maxNodes      int
	maxEdges      int
	edges         map[dentryKey]*dentryRecord
	byChild       map[uint64]aliasSet
	incomplete    map[uint64]bool
	aliasOverflow bool
	protected     map[uint64]bool
	nodeRefs      map[uint64]int
	order         *list.List
}

func newMainDentryIndex(maxNodes, maxEdges int) *mainDentryIndex {
	if maxNodes <= 0 {
		maxNodes = 65_536
	}
	if maxEdges <= 0 {
		maxEdges = 131_072
	}
	return &mainDentryIndex{
		maxNodes:   maxNodes,
		maxEdges:   maxEdges,
		edges:      make(map[dentryKey]*dentryRecord),
		byChild:    make(map[uint64]aliasSet),
		incomplete: make(map[uint64]bool),
		protected:  make(map[uint64]bool),
		nodeRefs:   make(map[uint64]int),
		order:      list.New(),
	}
}

func (idx *mainDentryIndex) setProtected(ino uint64, protected bool) {
	if idx == nil || ino == 0 {
		return
	}
	idx.mu.Lock()
	if protected {
		idx.protected[ino] = true
	} else {
		delete(idx.protected, ino)
	}
	idx.mu.Unlock()
}

func (idx *mainDentryIndex) needsLinkProof(ino uint64) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.incomplete[ino] || idx.aliasOverflow
}

func (idx *mainDentryIndex) forgetCleanFile(ino uint64) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	set := idx.byChild[ino]
	if idx.protected[ino] || len(set.keys) != 1 || idx.incomplete[ino] || set.lost {
		return
	}
	for key := range set.keys {
		if rec := idx.edges[key]; !rec.isDir && rec.nlink <= 1 {
			idx.loseEdgeLocked(rec)
		}
	}
}

func (idx *mainDentryIndex) record(parent uint64, name string, child uint64, isDir bool, nlink uint32) {
	if idx == nil || parent == 0 || child == 0 || name == "" || name == "." || name == ".." || parent == child {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.recordEdgeLocked(dentryKey{parent, name}, child, isDir, nlink)
	// Only an observation can restore a complete alias set. Rename just moves edges.
	set := idx.byChild[child]
	if !isDir && nlink > 0 && (idx.incomplete[child] || set.lost) && int(nlink) == len(set.keys) {
		delete(idx.incomplete, child)
		if set.lost {
			set.lost = false
			idx.byChild[child] = set
		}
	}
	idx.enforceLimitsLocked()
}

func (idx *mainDentryIndex) recordEdgeLocked(key dentryKey, child uint64, isDir bool, nlink uint32) {
	if existing := idx.edges[key]; existing != nil {
		if existing.child == child {
			existing.isDir = existing.isDir || isDir
			if nlink != 0 {
				existing.nlink = nlink
			}
			if existing.elem != nil {
				idx.order.MoveToFront(existing.elem)
			}
			return
		}
		idx.removeEdgeLocked(existing)
	}
	rec := &dentryRecord{key: key, child: child, isDir: isDir, nlink: nlink}
	rec.elem = idx.order.PushFront(rec)
	idx.edges[key] = rec
	set := idx.byChild[child]
	if set.keys == nil {
		set.keys = make(map[dentryKey]struct{}, 1)
		idx.byChild[child] = set
	}
	set.keys[key] = struct{}{}
	idx.nodeRefs[key.parent]++
	idx.nodeRefs[child]++
}

func (idx *mainDentryIndex) removeEdgeLocked(rec *dentryRecord) {
	if rec == nil {
		return
	}
	delete(idx.edges, rec.key)
	keys := idx.byChild[rec.child].keys
	delete(keys, rec.key)
	if len(keys) == 0 {
		delete(idx.byChild, rec.child)
	}
	if rec.elem != nil {
		idx.order.Remove(rec.elem)
		rec.elem = nil
	}
	for _, ino := range [...]uint64{rec.key.parent, rec.child} {
		if idx.nodeRefs[ino] <= 1 {
			delete(idx.nodeRefs, ino)
		} else {
			idx.nodeRefs[ino]--
		}
	}
}

// A cache invalidation or eviction is not evidence of an unlink. Remember
// lost hardlinks even after the last edge leaves the index.
func (idx *mainDentryIndex) loseEdgeLocked(rec *dentryRecord) {
	set := idx.byChild[rec.child]
	if !rec.isDir && (rec.nlink != 1 || len(set.keys) > 1 || set.lost) {
		if idx.incomplete[rec.child] || len(idx.incomplete) < idx.maxNodes {
			idx.incomplete[rec.child] = true
		} else {
			idx.aliasOverflow = true
			// Invalidate the set once instead of rescanning all aliases for each eviction.
			if !set.lost && len(set.keys) > 1 {
				set.lost = true
				idx.byChild[rec.child] = set
			}
		}
	}
	idx.removeEdgeLocked(rec)
}

func (idx *mainDentryIndex) enforceLimitsLocked() {
	for len(idx.edges) > idx.maxEdges || len(idx.nodeRefs) > idx.maxNodes {
		victim := idx.pickVictimLocked()
		if victim == nil {
			return
		}
		idx.loseEdgeLocked(victim)
	}
}

func (idx *mainDentryIndex) pickVictimLocked() *dentryRecord {
	if idx.order.Len() == 0 {
		return nil
	}
	var fallbackProtected, fallbackAny *dentryRecord
	for elem := idx.order.Back(); elem != nil; elem = elem.Prev() {
		rec := elem.Value.(*dentryRecord)
		if !rec.isDir && !idx.protected[rec.child] {
			return rec
		}
		if !idx.protected[rec.child] && fallbackProtected == nil {
			fallbackProtected = rec
		}
		if fallbackAny == nil {
			fallbackAny = rec
		}
	}
	if fallbackProtected != nil {
		return fallbackProtected
	}
	return fallbackAny
}

func (idx *mainDentryIndex) removeKey(parent uint64, name string) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	if rec := idx.edges[dentryKey{parent: parent, name: name}]; rec != nil {
		idx.removeEdgeLocked(rec)
	}
	idx.mu.Unlock()
}

func (idx *mainDentryIndex) removeParent(parent uint64) {
	if idx == nil || parent == 0 {
		return
	}
	idx.mu.Lock()
	var victims []*dentryRecord
	for key, rec := range idx.edges {
		if key.parent == parent {
			victims = append(victims, rec)
		}
	}
	for _, rec := range victims {
		idx.loseEdgeLocked(rec)
	}
	idx.mu.Unlock()
}

func (idx *mainDentryIndex) removeInode(ino uint64) {
	if idx == nil || ino == 0 {
		return
	}
	idx.mu.Lock()
	var victims []*dentryRecord
	for key, rec := range idx.edges {
		if key.parent == ino || rec.child == ino {
			victims = append(victims, rec)
		}
	}
	for _, rec := range victims {
		idx.loseEdgeLocked(rec)
	}
	idx.mu.Unlock()
}

func (idx *mainDentryIndex) clear() {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	for _, rec := range idx.edges {
		idx.loseEdgeLocked(rec)
	}
	idx.mu.Unlock()
}

// Only the record identity and immutable child can be used outside idx.mu.
func (idx *mainDentryIndex) renameSources(oldKey, newKey dentryKey, exchange bool) (src, dst *dentryRecord) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if exchange {
		dst = idx.edges[newKey]
	}
	return idx.edges[oldKey], dst
}

func (idx *mainDentryIndex) rename(oldKey, newKey dentryKey, src, dst *dentryRecord) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	// Removing the last edge drops its alias set. Carry uncertainty across the move
	// so a fresh observation of any sibling can still complete the set.
	lost := func(rec *dentryRecord) bool {
		return rec != nil && !rec.isDir && (idx.byChild[rec.child].lost ||
			(idx.aliasOverflow && idx.edges[rec.key] != rec))
	}
	srcLost, dstLost := lost(src), lost(dst)
	idx.removeEdgeLocked(idx.edges[oldKey])
	idx.removeEdgeLocked(idx.edges[newKey])
	move := func(key dentryKey, rec *dentryRecord, wasLost bool) {
		if rec == nil || key.parent == 0 || rec.child == key.parent {
			return
		}
		idx.recordEdgeLocked(key, rec.child, rec.isDir, rec.nlink)
		if wasLost {
			set := idx.byChild[rec.child]
			set.lost = true
			idx.byChild[rec.child] = set
		}
	}
	move(oldKey, dst, dstLost)
	move(newKey, src, srcLost)
	idx.enforceLimitsLocked()
}

func (idx *mainDentryIndex) aliases(ino uint64, maxPaths int) ([]string, bool) {
	if idx == nil {
		return nil, true
	}
	if ino == inofs.RootIno {
		return []string{"/"}, false
	}
	if maxPaths <= 0 {
		maxPaths = 64
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if len(idx.byChild[ino].keys) == 0 {
		return nil, true
	}
	var paths []string
	hasUnknown := false
	visited := make(map[uint64]bool)
	var walk func(cur uint64, suffix string, depth int)
	walk = func(cur uint64, suffix string, depth int) {
		if len(paths) >= maxPaths || depth > 256 {
			hasUnknown = true
			return
		}
		if cur == inofs.RootIno {
			if suffix == "" {
				paths = append(paths, "/")
			} else {
				paths = append(paths, suffix)
			}
			return
		}
		if visited[cur] {
			hasUnknown = true
			return
		}
		set := idx.byChild[cur]
		if idx.incomplete[cur] || set.lost {
			hasUnknown = true
		}
		if len(set.keys) == 0 {
			hasUnknown = true
			return
		}
		keys := make([]dentryKey, 0, len(set.keys))
		for key := range set.keys {
			if rec := idx.edges[key]; idx.aliasOverflow && !rec.isDir && (rec.nlink == 0 || int(rec.nlink) > len(set.keys)) {
				hasUnknown = true
			}
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].parent != keys[j].parent {
				return keys[i].parent < keys[j].parent
			}
			return keys[i].name < keys[j].name
		})
		visited[cur] = true
		for _, key := range keys {
			walk(key.parent, "/"+key.name+suffix, depth+1)
		}
		delete(visited, cur)
	}
	walk(ino, "", 0)
	if len(paths) == 0 {
		hasUnknown = true
	}
	sort.Strings(paths)
	out := paths[:0]
	for _, path := range paths {
		if len(out) == 0 || out[len(out)-1] != path {
			out = append(out, path)
		}
	}
	return out, hasUnknown
}

func (idx *mainDentryIndex) invalidateEvent(ev inofs.CacheEvent) {
	if idx == nil {
		return
	}
	switch ev.Kind {
	case inofs.EventResetAll:
		idx.clear()
	case inofs.EventInodeRemoved:
		if ev.ParentIno != 0 && ev.Name != "" {
			idx.removeKey(ev.ParentIno, ev.Name)
		}
		if ev.Ino != 0 {
			idx.removeInode(ev.Ino)
		}
	case inofs.EventEntryChanged, inofs.EventDirChanged:
		if ev.ParentIno != 0 {
			if ev.Name != "" {
				idx.mu.Lock()
				if rec := idx.edges[dentryKey{ev.ParentIno, ev.Name}]; rec != nil {
					idx.loseEdgeLocked(rec)
				}
				idx.mu.Unlock()
			} else {
				idx.removeParent(ev.ParentIno)
			}
		}
	}
}
