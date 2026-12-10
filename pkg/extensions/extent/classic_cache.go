package extent

import (
	"container/list"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/mem9-ai/drive9/pkg/client"
)

const (
	maxKnownClassicEntries = 32768
	classicEpochBuckets    = 1024
)

func classicPathBucket(path string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(path); i++ {
		h ^= uint32(path[i])
		h *= 16777619
	}
	return h & (classicEpochBuckets - 1)
}

type classicEntry struct {
	path       string
	rev        int64
	resourceID string
	fromLanded bool
	elem       *list.Element
}

// classicLayoutCache remembers mount-local paths recently verified as
// non-extent (classic) at a specific (revision, resourceID). Every mutation,
// invalidation, checkout, or stream disconnect advances the path's bucket
// sequence or global sequence and evicts affected entries so a classic->extent
// promotion or foreign replacement is never hidden behind a stale hit.
type classicLayoutCache struct {
	mu         sync.Mutex
	items      map[string]*classicEntry
	order      *list.List
	maxEntries int
	nextSeq    atomic.Uint64
	globalSeq  uint64
	bucketSeq  [classicEpochBuckets]uint64
	unverified atomic.Bool
}

func newClassicLayoutCache(maxEntries int) *classicLayoutCache {
	if maxEntries <= 0 {
		maxEntries = maxKnownClassicEntries
	}
	c := &classicLayoutCache{
		items:      make(map[string]*classicEntry),
		order:      list.New(),
		maxEntries: maxEntries,
	}
	c.nextSeq.Store(1)
	return c
}

func (c *classicLayoutCache) currentEpoch() uint64 {
	if c == nil {
		return 0
	}
	return c.nextSeq.Load()
}

func (c *classicLayoutCache) mark(path string, rev int64, resourceID string) {
	if c == nil || path == "" || rev <= 0 || c.unverified.Load() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unverified.Load() {
		return
	}
	c.putLocked(path, rev, resourceID, false)
}

func (c *classicLayoutCache) markAtEpoch(path string, rev int64, resourceID string, epoch uint64) {
	c.markAtEpochMode(path, rev, resourceID, epoch, false)
}

func (c *classicLayoutCache) markLandedAtEpoch(path string, rev int64, resourceID string, epoch uint64) {
	c.markAtEpochMode(path, rev, resourceID, epoch, true)
}

func (c *classicLayoutCache) markAtEpochMode(path string, rev int64, resourceID string, epoch uint64, fromLanded bool) {
	if c == nil || path == "" || rev <= 0 || epoch == 0 || c.unverified.Load() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unverified.Load() || c.globalSeq > epoch || c.bucketSeq[classicPathBucket(path)] > epoch {
		if fromLanded {
			if entry, ok := c.items[path]; ok {
				delete(c.items, path)
				c.order.Remove(entry.elem)
			}
		}
		return
	}
	c.putLocked(path, rev, resourceID, fromLanded)
}

func (c *classicLayoutCache) putLocked(path string, rev int64, resourceID string, fromLanded bool) {
	if existing, ok := c.items[path]; ok {
		existing.rev = rev
		existing.resourceID = resourceID
		existing.fromLanded = fromLanded
		c.order.MoveToBack(existing.elem)
		return
	}
	if len(c.items) >= c.maxEntries {
		if front := c.order.Front(); front != nil {
			evict := front.Value.(*classicEntry)
			delete(c.items, evict.path)
			c.order.Remove(front)
		}
	}
	entry := &classicEntry{path: path, rev: rev, resourceID: resourceID, fromLanded: fromLanded}
	entry.elem = c.order.PushBack(entry)
	c.items[path] = entry
}

func (c *classicLayoutCache) matches(path string, rev int64, resourceID string) bool {
	if c == nil || path == "" || rev <= 0 || c.unverified.Load() {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unverified.Load() {
		return false
	}
	entry, ok := c.items[path]
	if !ok || entry.rev != rev {
		return false
	}
	if entry.resourceID != "" && resourceID != "" && entry.resourceID != resourceID {
		return false
	}
	c.order.MoveToBack(entry.elem)
	return true
}

func (c *classicLayoutCache) forgetLocked(path string, global bool) {
	if entry, ok := c.items[path]; ok {
		delete(c.items, path)
		c.order.Remove(entry.elem)
	}
	seq := c.nextSeq.Load() + 1
	if global {
		c.globalSeq = seq
	} else {
		c.bucketSeq[classicPathBucket(path)] = seq
	}
	c.nextSeq.Store(seq)
}

func (c *classicLayoutCache) forget(path string) {
	if c == nil || path == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetLocked(path, false)
}

func (c *classicLayoutCache) forgetExtent(path string) {
	if c == nil || path == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetLocked(path, true)
}

// onLanded handles EventLanded: a classic landing that just passed epoch
// validation via markLandedAtEpoch preserves its freshly recorded entry for
// the matching revision, while extent landings and rejected stale landings
// evict any cached entry and advance the path's fence sequence.
func (c *classicLayoutCache) onLanded(path string, rev int64) {
	if c == nil || path == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.items[path]; ok && entry.fromLanded && rev > 0 && entry.rev == rev {
		entry.fromLanded = false
		// Advance the path fence without evicting the freshly landed entry so
		// a delayed pre-landing HEAD for an older revision cannot overwrite it.
		seq := c.nextSeq.Load() + 1
		c.bucketSeq[classicPathBucket(path)] = seq
		c.nextSeq.Store(seq)
		return
	}
	c.forgetLocked(path, false)
}

func (c *classicLayoutCache) forgetPrefix(path string) {
	if c == nil || path == "" {
		return
	}
	if path == "/" {
		c.clear()
		return
	}
	prefix := strings.TrimSuffix(path, "/") + "/"
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.items[path]; ok {
		delete(c.items, path)
		c.order.Remove(entry.elem)
	}
	for p, entry := range c.items {
		if strings.HasPrefix(p, prefix) {
			delete(c.items, p)
			c.order.Remove(entry.elem)
		}
	}
	seq := c.nextSeq.Load() + 1
	c.globalSeq = seq
	c.nextSeq.Store(seq)
}

func (c *classicLayoutCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items = make(map[string]*classicEntry)
	c.order.Init()
	seq := c.nextSeq.Load() + 1
	c.globalSeq = seq
	c.nextSeq.Store(seq)
}

func (c *classicLayoutCache) setUnverified(unverified bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unverified.Store(unverified)
	if unverified {
		c.items = make(map[string]*classicEntry)
		c.order.Init()
	}
	seq := c.nextSeq.Load() + 1
	c.globalSeq = seq
	c.nextSeq.Store(seq)
}

func (c *classicLayoutCache) markVerifiedIfUnverified() {
	if c == nil || !c.unverified.Load() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.unverified.Load() {
		return
	}
	c.unverified.Store(false)
	seq := c.nextSeq.Load() + 1
	c.globalSeq = seq
	c.nextSeq.Store(seq)
}

// ClassicEpoch returns the current invalidation epoch for fencing external
// classic-layout observations (such as core.Core HEAD stats).
func (h *Handler) ClassicEpoch() uint64 {
	if h == nil {
		return 0
	}
	return h.classic.currentEpoch()
}

// MarkClassicVerified marks an SSE-backed classic-layout cache verified after
// the stream's initial catch-up completes. Steady-state calls while already
// verified are lock-free no-ops.
func (h *Handler) MarkClassicVerified() {
	if h == nil {
		return
	}
	h.classic.markVerifiedIfUnverified()
}

// ClassicVerified reports whether the classic-layout cache is enabled and
// currently verified against foreign invalidations.
func (h *Handler) ClassicVerified() bool {
	return h != nil && h.classic != nil && !h.classic.unverified.Load()
}

// MarkClassic records that path at (rev, resourceID) was authoritatively
// observed with non-extent layout (for example via batch-read-small or a
// classic writeback landing).
func (h *Handler) MarkClassic(path string, rev int64, resourceID string) {
	if h == nil || path == "" || rev <= 0 {
		return
	}
	if h.opts.Engine != nil && h.opts.Engine.Bridge != nil && h.opts.Engine.Bridge.EmptyPlaceholderFor(path) {
		return
	}
	h.classic.mark(path, rev, resourceID)
}

// MarkClassicAt records a classic-layout observation only if no invalidation
// or mutation occurred since epoch.
func (h *Handler) MarkClassicAt(path string, rev int64, resourceID string, epoch uint64) {
	if h == nil || path == "" || rev <= 0 {
		return
	}
	if h.opts.Engine != nil && h.opts.Engine.Bridge != nil && h.opts.Engine.Bridge.EmptyPlaceholderFor(path) {
		return
	}
	h.classic.markAtEpoch(path, rev, resourceID, epoch)
}

// MarkClassicLandedAt records a classic writeback landing only if no
// invalidation or conflicting mutation occurred since epoch (captured before
// the upload RPC). When admitted, the immediately following EventLanded for
// the same (path, rev) preserves the entry instead of evicting it.
func (h *Handler) MarkClassicLandedAt(path string, rev int64, resourceID string, epoch uint64) {
	if h == nil || path == "" || rev <= 0 {
		return
	}
	if h.opts.Engine != nil && h.opts.Engine.Bridge != nil && h.opts.Engine.Bridge.EmptyPlaceholderFor(path) {
		return
	}
	h.classic.markLandedAtEpoch(path, rev, resourceID, epoch)
}

// IsKnownClassic reports whether path at rev was authoritatively observed as a
// non-extent (classic) file since the last invalidation.
func (h *Handler) IsKnownClassic(path string, rev int64) bool {
	if h == nil || h.classic == nil {
		return false
	}
	return h.classic.matches(path, rev, "")
}

// ForgetClassic drops any cached classic-layout entry for path.
func (h *Handler) ForgetClassic(path string) {
	if h == nil {
		return
	}
	h.classic.forget(path)
}

// ObserveRemoteStat feeds a server-authoritative HEAD result (captured at
// epoch) into the classic-layout cache.
func (h *Handler) ObserveRemoteStat(path string, st *client.StatResult, epoch uint64) {
	if h == nil || st == nil || path == "" {
		return
	}
	if st.ContentLayout == client.ContentLayoutExtent {
		h.classic.forgetExtent(path)
		return
	}
	if st.IsDir || st.Revision <= 0 {
		return
	}
	if st.Size == 0 && h.opts.Engine != nil && h.opts.Engine.Bridge != nil && h.opts.Engine.Bridge.MatchesEmptyPlaceholder(path, st) {
		return
	}
	h.classic.markAtEpoch(path, st.Revision, st.ResourceID, epoch)
}
