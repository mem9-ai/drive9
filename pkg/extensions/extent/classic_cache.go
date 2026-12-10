package extent

import (
	"container/list"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/mem9-ai/drive9/pkg/client"
)

const maxKnownClassicEntries = 32768

type classicEntry struct {
	path       string
	rev        int64
	resourceID string
	elem       *list.Element
}

// classicLayoutCache remembers mount-local paths recently verified as
// non-extent (classic) at a specific (revision, resourceID). Every mutation,
// invalidation, checkout, or stream disconnect advances epoch and evicts the
// affected entries so a classic->extent promotion or foreign replacement is
// never hidden behind a stale hit.
type classicLayoutCache struct {
	mu         sync.Mutex
	items      map[string]*classicEntry
	order      *list.List
	maxEntries int
	epoch      atomic.Uint64
	unverified atomic.Bool
}

func newClassicLayoutCache(maxEntries int) *classicLayoutCache {
	if maxEntries <= 0 {
		maxEntries = maxKnownClassicEntries
	}
	return &classicLayoutCache{
		items:      make(map[string]*classicEntry),
		order:      list.New(),
		maxEntries: maxEntries,
	}
}

func (c *classicLayoutCache) currentEpoch() uint64 {
	if c == nil {
		return 0
	}
	return c.epoch.Load()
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
	c.putLocked(path, rev, resourceID)
}

func (c *classicLayoutCache) markAtEpoch(path string, rev int64, resourceID string, epoch uint64) {
	if c == nil || path == "" || rev <= 0 || c.unverified.Load() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unverified.Load() || c.epoch.Load() != epoch {
		return
	}
	c.putLocked(path, rev, resourceID)
}

func (c *classicLayoutCache) putLocked(path string, rev int64, resourceID string) {
	if existing, ok := c.items[path]; ok {
		existing.rev = rev
		existing.resourceID = resourceID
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
	entry := &classicEntry{path: path, rev: rev, resourceID: resourceID}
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

func (c *classicLayoutCache) forget(path string) {
	if c == nil || path == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch.Add(1)
	if entry, ok := c.items[path]; ok {
		delete(c.items, path)
		c.order.Remove(entry.elem)
	}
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
	c.epoch.Add(1)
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
}

func (c *classicLayoutCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch.Add(1)
	c.items = make(map[string]*classicEntry)
	c.order.Init()
}

func (c *classicLayoutCache) setUnverified(unverified bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unverified.Store(unverified)
	c.epoch.Add(1)
	if unverified {
		c.items = make(map[string]*classicEntry)
		c.order.Init()
	}
}

// ClassicEpoch returns the current invalidation epoch for fencing external
// classic-layout observations (such as core.Core HEAD stats).
func (h *Handler) ClassicEpoch() uint64 {
	if h == nil {
		return 0
	}
	return h.classic.currentEpoch()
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
		h.classic.forget(path)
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
