package cache

import (
	"container/list"
	"strings"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
)

const (
	defaultReadCacheMaxSize = 128 << 20        // 128MB
	defaultReadCacheTTL     = 30 * time.Second // 30s
	readCacheNoExpiryTTL    = -1
	// Positive kernel caches stay bounded for generic mounts. The coding-agent
	// profile uses a shorter attribute TTL while leaving entry caching unchanged.
	// defaultSmallFileThreshold is the local fallback used when no server
	// value has been negotiated yet. The authoritative value is fetched from
	// //status on the dat9 client and propagated through FS.smallFileMax.
	// defaultReadCacheMaxFileSize is deliberately larger than the inline
	// fallback so medium files do not miss userspace cache solely because
	// their server inline threshold is lower. The aggregate cache cap still
	// bounds memory use. This threshold also gates the whole-file
	// single-request read path in Read: files at or below it are fetched
	// with one GET instead of block-split range reads + prefetch, so it is
	// sized to cover common small-object workloads (e.g. 2MiB media chunks)
	// without turning the cache into an unbounded object store.
	defaultReadCacheMaxFileSize = 4 << 20
)

// ReadCache is a thread-safe LRU + TTL read cache for small and medium files.
// It only caches files whose size does not exceed the per-cache maxFile limit.
// Entries are evicted when the total cached size exceeds maxSize or when
// their TTL expires. A negative TTL disables time-based expiry.
type ReadCache struct {
	mu      sync.Mutex
	items   map[string]*cacheEntry
	order   *list.List // front = most recently used
	size    int64      // current total bytes cached
	maxSize int64
	maxFile int64
	ttl     time.Duration
	// budget, when set, is charged for the bytes this cache retains. A short
	// budget degrades the cache (entries are not retained); it never fails
	// the read that was being cached.
	budget *membudget.Budget
}

// cacheEntry holds a single cached file's data and metadata.
type cacheEntry struct {
	path     string
	data     []byte
	charge   int64
	revision int64 // dat9 file revision for invalidation
	pending  bool  // true only for locally staged pending seeds (PutPendingOwned)
	expires  time.Time
	elem     *list.Element // position in LRU list
}

// NewReadCache creates a ReadCache with the given capacity and TTL.
// If maxSize <= 0, defaultReadCacheMaxSize (128MB) is used.
// If ttl == 0, defaultReadCacheTTL (30s) is used.
// If ttl < 0, entries do not expire by time.
func NewReadCache(maxSize int64, ttl time.Duration) *ReadCache {
	return NewReadCacheWithMaxFileSize(maxSize, ttl, 0)
}

// NewReadCacheWithMaxFileSize creates a ReadCache with an explicit per-file
// admission limit. If maxFileSize <= 0, defaultReadCacheMaxFileSize is used.
func NewReadCacheWithMaxFileSize(maxSize int64, ttl time.Duration, maxFileSize int64) *ReadCache {
	if maxSize <= 0 {
		maxSize = defaultReadCacheMaxSize
	}
	if ttl == 0 {
		ttl = defaultReadCacheTTL
	}
	if maxFileSize <= 0 {
		maxFileSize = defaultReadCacheMaxFileSize
	}
	return &ReadCache{
		items:   make(map[string]*cacheEntry),
		order:   list.New(),
		maxSize: maxSize,
		maxFile: maxFileSize,
		ttl:     ttl,
	}
}

// SetMemoryBudget wires the process-wide memory budget this cache charges its
// retained payloads to. A nil budget disables the charge (the local maxSize
// LRU still applies).
func (rc *ReadCache) SetMemoryBudget(b *membudget.Budget) {
	if rc == nil {
		return
	}
	rc.mu.Lock()
	rc.budget = b
	rc.mu.Unlock()
	if b != nil {
		// Cached read images are the cheapest bytes to give back when a
		// write buffer needs room.
		b.RegisterReclaimer(membudget.ClassReadCache, rc.ReclaimBytes)
	}
}

// ReclaimBytes evicts LRU entries until at least target bytes are freed and
// reports how many bytes it actually freed. It is the budget's reclaimer hook
// for this cache.
func (rc *ReadCache) ReclaimBytes(target int64) int64 {
	if rc == nil || target <= 0 {
		return 0
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	var freed int64
	for freed < target {
		tail := rc.order.Back()
		if tail == nil {
			break
		}
		entry, ok := tail.Value.(*cacheEntry)
		if !ok {
			break
		}
		freed += entry.charge
		rc.evict(entry)
	}
	return freed
}

// releaseLocked returns the budget charge of bytes this cache no longer
// retains (a replaced entry). The caller must hold rc.mu.
func (rc *ReadCache) releaseLocked(n int64) {
	if rc.budget == nil || n <= 0 {
		return
	}
	rc.budget.Release(membudget.ClassReadCache, n)
}

// Size reports the bytes currently retained.
func (rc *ReadCache) Size() int64 {
	if rc == nil {
		return 0
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.size
}

// MaxFileSize returns the largest payload admitted into this cache.
func (rc *ReadCache) MaxFileSize() int64 {
	if rc == nil || rc.maxFile <= 0 {
		return defaultReadCacheMaxFileSize
	}
	return rc.maxFile
}

// Get returns cached data for the given path if the entry exists, has not
// expired, and its revision matches currentRevision. If currentRevision <= 0
// the revision check is skipped. On a hit the entry is promoted to the front
// of the LRU list. On a miss or stale entry, the entry is removed and
// (nil, false) is returned.
func (rc *ReadCache) Get(path string, currentRevision int64) ([]byte, bool) {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	entry, ok := rc.items[path]
	if !ok {
		return nil, false
	}

	if !entry.expires.IsZero() && time.Now().After(entry.expires) {
		rc.evict(entry)
		return nil, false
	}

	// Check revision if caller supplied a positive revision.
	if currentRevision > 0 && currentRevision != entry.revision {
		rc.evict(entry)
		return nil, false
	}

	// Cache hit — promote to front of LRU.
	rc.order.MoveToFront(entry.elem)

	// Return the cached data directly. The caller (FUSE Read) treats this
	// as read-only and copies it into the kernel response buffer via
	// gofuse.ReadResultData, so the cached data is never mutated. If the
	// entry is evicted after this returns, the slice remains valid because
	// the returned slice still keeps the backing array reachable for the GC.
	return entry.data, true
}

// GetPending returns the path's locally staged pending seed planted by
// PutPendingOwned. It outranks any revision a handle pinned, and excludes
// ordinary remote revision-0 entries cached by path-addressed reads.
func (rc *ReadCache) GetPending(path string) ([]byte, bool) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	entry, ok := rc.items[path]
	if !ok || !entry.pending {
		return nil, false
	}
	if !entry.expires.IsZero() && time.Now().After(entry.expires) {
		rc.evict(entry)
		return nil, false
	}
	rc.order.MoveToFront(entry.elem)
	return entry.data, true
}

// Put stores data in the cache for the given path and revision. Only files
// whose size does not exceed the cache's per-file limit are cached. The cache
// limit is intentionally a static memory-pressure cap rather than a mirror
// of the server's inline_threshold; raising the latter should not silently
// expand FUSE's per-mount RAM footprint. If an entry for the path already
// exists it is updated in place. After insertion, LRU eviction runs until
// the total cached size is within maxSize.
func (rc *ReadCache) Put(path string, data []byte, revision int64) {
	rc.put(path, data, revision, true, rc.ttl, 0)
}

// PutOwned stores data in the cache without cloning it.
// Callers must pass a fresh slice that will not be mutated after this call.
func (rc *ReadCache) PutOwned(path string, data []byte, revision int64) {
	rc.put(path, data, revision, false, rc.ttl, 0)
}

// PutPendingOwned stores the path's unversioned pending seed, bypassing
// the whole-file admission cap.
func (rc *ReadCache) PutPendingOwned(path string, data []byte) {
	rc.putUncapped(path, data, 0, false, true, rc.ttl, 0)
}

// Rename moves cached images along a rename: the objects under oldPath (and
// its subtree, when it is a directory) keep their bytes and revisions, so
// their images follow the name. The name they move TO was replaced by the
// rename, so whatever image that name — and its subtree — held describes a
// destroyed object and is dropped.
//
// The destination is dropped UNCONDITIONALLY, including when the source had
// no cached image at all: the rename still replaced the destination, and the
// replacement's revision can equal the revision the destination already had
// (a per-file revision counter restarts at 1), so a surviving image would
// look current and be served silently.
func (rc *ReadCache) Rename(oldPath, newPath string) {
	if rc == nil || oldPath == "" || oldPath == newPath {
		return
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()

	oldPrefix := strings.TrimSuffix(oldPath, "/") + "/"
	newPrefix := strings.TrimSuffix(newPath, "/") + "/"

	// Drop the replaced destination first: the moved source entries take
	// exactly those keys.
	var replaced []*cacheEntry
	for p, entry := range rc.items {
		if p == newPath || strings.HasPrefix(p, newPrefix) {
			replaced = append(replaced, entry)
		}
	}
	for _, entry := range replaced {
		rc.evict(entry)
	}

	// Then move the source's images. Evicting a replaced entry releases its
	// bytes and its LRU node, so a moved entry can never be shadowed by a
	// stale list element sharing the new name. The moves are collected before
	// they are applied: inserting into the map being ranged over has no
	// defined visit order.
	type move struct {
		from, to string
		entry    *cacheEntry
	}
	var moves []move
	for p, entry := range rc.items {
		switch {
		case p == oldPath:
			moves = append(moves, move{from: oldPath, to: newPath, entry: entry})
		case strings.HasPrefix(p, oldPrefix):
			moves = append(moves, move{from: p, to: newPath + strings.TrimPrefix(p, oldPath), entry: entry})
		}
	}
	for _, m := range moves {
		delete(rc.items, m.from)
		m.entry.path = m.to
		rc.items[m.to] = m.entry
	}
}

// Invalidate removes a specific path from the cache.
func (rc *ReadCache) Invalidate(path string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	if entry, ok := rc.items[path]; ok {
		rc.evict(entry)
	}
}

// InvalidateStable removes any non-pending cached entry for path (both
// revision-keyed images and ordinary rev-0 path reads), while preserving
// locally staged pending seeds planted by PutPendingOwned.
func (rc *ReadCache) InvalidateStable(path string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	if entry, ok := rc.items[path]; ok && !entry.pending {
		rc.evict(entry)
	}
}

// InvalidatePrefix removes all entries whose path starts with prefix.
// This is useful for directory-level invalidation (e.g. after a rename or
// delete of an entire subtree).
func (rc *ReadCache) InvalidatePrefix(prefix string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	for p, entry := range rc.items {
		if strings.HasPrefix(p, prefix) {
			rc.evict(entry)
		}
	}
}

// InvalidateAll removes all entries from the cache.
func (rc *ReadCache) InvalidateAll() { rc.invalidateView(false) }

func (rc *ReadCache) invalidateView(workspaceOnly bool) {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	if workspaceOnly {
		for key, entry := range rc.items {
			// Published composite keys contain NUL, which workspace paths cannot.
			if strings.IndexByte(key, 0) < 0 {
				rc.evict(entry)
			}
		}
		return
	}
	rc.items = make(map[string]*cacheEntry)
	rc.order.Init()
	if rc.budget != nil {
		rc.budget.Release(membudget.ClassReadCache, rc.size)
	}
	rc.size = 0
}

func (rc *ReadCache) put(path string, data []byte, revision int64, clone bool, ttl time.Duration, overhead int64) {
	if int64(len(data)) > rc.MaxFileSize() {
		return
	}
	rc.putUncapped(path, data, revision, clone, false, ttl, overhead)
}

// putUncapped stores without the whole-file admission cap: the write
// plane's pending seed is authoritative bytes, not a heuristic admission
// (its memory bound is the staging's, which already caps the image).
func (rc *ReadCache) putUncapped(path string, data []byte, revision int64, clone, pending bool, ttl time.Duration, overhead int64) {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	dataLen := int64(len(data))
	charge := dataLen + overhead
	// Charge the new entry first: a cache insert is allowed to degrade
	// (the entry is simply not retained), never to fail. chargeLocked may
	// evict this cache's own LRU tail, so the entry is looked up again below
	// and a surviving replaced entry gives its old bytes back then.
	if charge > rc.maxSize && overhead != 0 || !rc.chargeLocked(charge) {
		return
	}

	stored := data
	if clone {
		stored = make([]byte, dataLen)
		copy(stored, data)
	}

	var expires time.Time
	if ttl > 0 {
		expires = time.Now().Add(ttl)
	}

	if existing, ok := rc.items[path]; ok {
		// Update existing entry.
		rc.size -= existing.charge
		rc.releaseLocked(existing.charge)
		existing.data = stored
		existing.charge = charge
		existing.revision = revision
		existing.pending = pending
		existing.expires = expires
		rc.size += charge
		rc.order.MoveToFront(existing.elem)
	} else {
		// New entry.
		entry := &cacheEntry{
			path:     path,
			data:     stored,
			charge:   charge,
			revision: revision,
			pending:  pending,
			expires:  expires,
		}
		entry.elem = rc.order.PushFront(entry)
		rc.items[path] = entry
		rc.size += charge
	}

	// Evict LRU entries until we are within budget.
	for rc.size > rc.maxSize && rc.order.Len() > 0 {
		tail := rc.order.Back()
		if tail == nil {
			break
		}
		rc.evict(tail.Value.(*cacheEntry))
	}
}

// evict removes an entry from the items map, the LRU list, and decrements
// the total cached size. The caller must hold rc.mu.
func (rc *ReadCache) evict(entry *cacheEntry) {
	delete(rc.items, entry.path)
	rc.order.Remove(entry.elem)
	size := entry.charge
	rc.size -= size
	if rc.budget != nil {
		rc.budget.Release(membudget.ClassReadCache, size)
	}
}

// chargeLocked reserves n bytes of the process memory budget, evicting this
// cache's own LRU tail while the budget is short. It reports whether the
// payload may be retained. The caller must hold rc.mu; the budget call is
// Charge (never Acquire) so no reclaimer can re-enter this lock.
func (rc *ReadCache) chargeLocked(n int64) bool {
	if rc.budget == nil || n <= 0 {
		return true
	}
	for {
		if rc.budget.Charge(membudget.ClassReadCache, n) == nil {
			return true
		}
		tail := rc.order.Back()
		if tail == nil {
			return false
		}
		rc.evict(tail.Value.(*cacheEntry))
	}
}
