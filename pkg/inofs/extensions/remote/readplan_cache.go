package remote

import (
	"container/list"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

/* Chunk-Level Read-Plan Cache */

const (
	readPlanDefaultTTL    = 4 * time.Minute
	readPlanExpiryMargin  = 30 * time.Second
	maxTrackedReadPlanGen = 65_536
)

type readPlanKey struct {
	ino      uint64
	chunkIdx int64
}

type readPlanInflightKey struct {
	ino       uint64
	chunkIdx  int64
	globalGen uint64
	inoGen    uint64
}

type cachedReadPlan struct {
	nodeID        string
	key           readPlanKey
	chunkStart    int64
	chunkEnd      int64
	revision      int64
	fileSize      int64
	storageType   string
	contentLayout string
	inlineData    []byte
	hasInline     bool
	extents       []client.V2MetaReadExtent
	nextOffset    int64
	expiresAt     time.Time
	elem          *list.Element
}

type readPlanFlight struct {
	done  chan struct{}
	entry *cachedReadPlan
	err   error
}

type readPlanCache struct {
	maxEntries int
	nowFn      func() time.Time

	mu        sync.Mutex
	entries   map[readPlanKey]*list.Element
	byIno     map[uint64]map[int64]*list.Element
	lru       *list.List
	gen       uint64
	inoGen    map[uint64]uint64
	inoMinRev map[uint64]int64
	inflight  map[readPlanInflightKey]*readPlanFlight
}

func newReadPlanCache(maxEntries int) *readPlanCache {
	if maxEntries <= 0 {
		return nil
	}
	return &readPlanCache{
		maxEntries: maxEntries,
		nowFn:      time.Now,
		entries:    make(map[readPlanKey]*list.Element),
		byIno:      make(map[uint64]map[int64]*list.Element),
		lru:        list.New(),
		inoGen:     make(map[uint64]uint64),
		inoMinRev:  make(map[uint64]int64),
		inflight:   make(map[readPlanInflightKey]*readPlanFlight),
	}
}

func (c *readPlanCache) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

// computeReadPlanExpiry converts a server ExpiresAtMs into a safe local expiry.
// When ExpiresAtMs is 0 (e.g. inline db9 plans), falls back to 4 minutes. When
// ExpiresAtMs is more than 30s away, subtracts a 30s safety margin; when within
// 30s, uses half the remaining duration so short-TTL test servers still cache
// briefly unless already expired.
func computeReadPlanExpiry(now time.Time, expiresAtMs int64) time.Time {
	if expiresAtMs <= 0 {
		return now.Add(readPlanDefaultTTL)
	}
	rawExp := time.UnixMilli(expiresAtMs)
	rem := rawExp.Sub(now)
	if rem <= 0 {
		return time.Time{}
	}
	if rem > readPlanExpiryMargin {
		return rawExp.Add(-readPlanExpiryMargin)
	}
	half := rem / 2
	if half <= 0 {
		return time.Time{}
	}
	return now.Add(half)
}

func buildCachedReadPlan(
	key readPlanKey,
	chunkStart, chunkEnd int64,
	plan *client.V2MetaReadPlanResponse,
	now time.Time,
) (*cachedReadPlan, error) {
	var (
		inlineData []byte
		hasInline  bool
	)
	if plan.InlineDataBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(plan.InlineDataBase64)
		if err != nil {
			return nil, fmt.Errorf("decode inline read-plan: %w", err)
		}
		inlineData = decoded
		hasInline = true
	}
	extents := sortExtentsIfNeeded(plan.Extents)
	return &cachedReadPlan{
		nodeID:        plan.Attr.NodeID,
		key:           key,
		chunkStart:    chunkStart,
		chunkEnd:      chunkEnd,
		revision:      plan.Attr.Revision,
		fileSize:      plan.Attr.Size,
		storageType:   plan.Attr.StorageType,
		contentLayout: plan.Attr.ContentLayout,
		inlineData:    inlineData,
		hasInline:     hasInline,
		extents:       extents,
		nextOffset:    plan.NextOffset,
		expiresAt:     computeReadPlanExpiry(now, plan.ExpiresAtMs),
	}, nil
}

func sortExtentsIfNeeded(extents []client.V2MetaReadExtent) []client.V2MetaReadExtent {
	if len(extents) <= 1 {
		return extents
	}
	sorted := true
	for i := 1; i < len(extents); i++ {
		if extents[i].FileOffset < extents[i-1].FileOffset {
			sorted = false
			break
		}
	}
	if sorted {
		return extents
	}
	cp := make([]client.V2MetaReadExtent, len(extents))
	copy(cp, extents)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].FileOffset < cp[j].FileOffset
	})
	return cp
}

func (e *cachedReadPlan) covers(off int64) bool {
	if e == nil {
		return false
	}
	if off < e.chunkStart || off >= e.chunkEnd {
		return false
	}
	if e.fileSize <= off {
		return true
	}
	if e.nextOffset > 0 && off >= e.nextOffset {
		return false
	}
	return true
}

func (c *readPlanCache) getLocked(key readPlanKey, now time.Time) (*cachedReadPlan, bool) {
	elem, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*cachedReadPlan)
	if !entry.expiresAt.After(now) {
		c.removeElemLocked(elem)
		return nil, false
	}
	c.lru.MoveToFront(elem)
	return entry, true
}

func (c *readPlanCache) get(ino uint64, chunkIdx int64) (*cachedReadPlan, bool) {
	if c == nil {
		return nil, false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getLocked(readPlanKey{ino: ino, chunkIdx: chunkIdx}, now)
}

func (c *readPlanCache) getOrFetch(
	ctx context.Context,
	ino uint64,
	chunkIdx int64,
	fetch func(ctx context.Context) (*cachedReadPlan, error),
) (*cachedReadPlan, error) {
	if c == nil {
		return fetch(ctx)
	}

	key := readPlanKey{ino: ino, chunkIdx: chunkIdx}
	for {
		now := c.now()
		c.mu.Lock()
		if entry, ok := c.getLocked(key, now); ok {
			c.mu.Unlock()
			return entry, nil
		}
		globalGen := c.gen
		inoGen := c.inoGen[ino]
		flightKey := readPlanInflightKey{
			ino:       ino,
			chunkIdx:  chunkIdx,
			globalGen: globalGen,
			inoGen:    inoGen,
		}
		if existing, ok := c.inflight[flightKey]; ok {
			c.mu.Unlock()
			select {
			case <-existing.done:
				if existing.err != nil && ctx.Err() == nil &&
					(errors.Is(existing.err, context.Canceled) || errors.Is(existing.err, context.DeadlineExceeded)) {
					continue
				}
				return existing.entry, existing.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		flight := &readPlanFlight{done: make(chan struct{})}
		c.inflight[flightKey] = flight
		c.mu.Unlock()

		entry, err := func() (*cachedReadPlan, error) {
			defer func() {
				c.mu.Lock()
				delete(c.inflight, flightKey)
				c.mu.Unlock()
				close(flight.done)
			}()

			fetched, ferr := fetch(ctx)
			if ferr == nil && fetched != nil {
				c.put(fetched, globalGen, inoGen)
			}
			flight.entry = fetched
			flight.err = ferr
			return fetched, ferr
		}()
		return entry, err
	}
}

func (c *readPlanCache) put(entry *cachedReadPlan, expectedGlobalGen, expectedInoGen uint64) {
	if c == nil || entry == nil || entry.expiresAt.IsZero() {
		return
	}
	now := c.now()
	if !entry.expiresAt.After(now) {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.gen != expectedGlobalGen || c.inoGen[entry.key.ino] != expectedInoGen {
		return
	}
	if entry.revision > 0 && entry.revision < c.inoMinRev[entry.key.ino] {
		return
	}
	if entry.revision > c.inoMinRev[entry.key.ino] && len(c.inoMinRev) < maxTrackedReadPlanGen {
		c.inoMinRev[entry.key.ino] = entry.revision
	}

	// Evict any cached chunks of the same inode from an older revision.
	if entry.revision > 0 {
		if chunks, ok := c.byIno[entry.key.ino]; ok {
			var stale []*list.Element
			for _, elem := range chunks {
				existing := elem.Value.(*cachedReadPlan)
				if existing.revision > 0 && existing.revision < entry.revision {
					stale = append(stale, elem)
				}
			}
			for _, elem := range stale {
				c.removeElemLocked(elem)
			}
		}
	}

	if existing, ok := c.entries[entry.key]; ok {
		c.removeElemLocked(existing)
	}

	elem := c.lru.PushFront(entry)
	entry.elem = elem
	c.entries[entry.key] = elem
	if c.byIno[entry.key.ino] == nil {
		c.byIno[entry.key.ino] = make(map[int64]*list.Element)
	}
	c.byIno[entry.key.ino][entry.key.chunkIdx] = elem

	for c.lru.Len() > c.maxEntries {
		back := c.lru.Back()
		if back == nil {
			break
		}
		c.removeElemLocked(back)
	}
}

func (c *readPlanCache) discard(entry *cachedReadPlan) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// An invalidated fetch can finish after its replacement is already cached.
	if entry.elem != nil && c.entries[entry.key] == entry.elem {
		c.removeElemLocked(entry.elem)
	}
}

func (c *readPlanCache) invalidateIno(ino uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidateInoLocked(ino)
}

func (c *readPlanCache) invalidateOlderRevision(ino uint64, observedRev int64) {
	if c == nil || observedRev <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	var stale []*list.Element
	if chunks, ok := c.byIno[ino]; ok {
		for _, elem := range chunks {
			entry := elem.Value.(*cachedReadPlan)
			if entry.revision < observedRev {
				stale = append(stale, elem)
			}
		}
	}
	revAdvanced := observedRev > c.inoMinRev[ino]
	if len(stale) == 0 && !revAdvanced {
		return
	}
	if revAdvanced {
		if len(c.inoMinRev) >= maxTrackedReadPlanGen {
			c.gen++
			clear(c.inoGen)
			clear(c.inoMinRev)
		}
		c.inoMinRev[ino] = observedRev
	}
	c.bumpInoGenLocked(ino)
	for _, elem := range stale {
		c.removeElemLocked(elem)
	}
}

func (c *readPlanCache) clearAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	c.gen++
	clear(c.inoGen)
	clear(c.inoMinRev)
	c.entries = make(map[readPlanKey]*list.Element)
	c.byIno = make(map[uint64]map[int64]*list.Element)
	c.lru.Init()
}

func (c *readPlanCache) invalidateInoLocked(ino uint64) {
	c.bumpInoGenLocked(ino)
	delete(c.inoMinRev, ino)
	chunks, ok := c.byIno[ino]
	if !ok {
		return
	}
	elems := make([]*list.Element, 0, len(chunks))
	for _, elem := range chunks {
		elems = append(elems, elem)
	}
	for _, elem := range elems {
		c.removeElemLocked(elem)
	}
}

func (c *readPlanCache) bumpInoGenLocked(ino uint64) {
	if len(c.inoGen) >= maxTrackedReadPlanGen {
		c.gen++
		clear(c.inoGen)
		clear(c.inoMinRev)
	}
	c.inoGen[ino]++
}

func (c *readPlanCache) removeElemLocked(elem *list.Element) {
	if elem == nil {
		return
	}
	entry := elem.Value.(*cachedReadPlan)
	c.lru.Remove(elem)
	entry.elem = nil
	delete(c.entries, entry.key)
	if chunks, ok := c.byIno[entry.key.ino]; ok {
		delete(chunks, entry.key.chunkIdx)
		if len(chunks) == 0 {
			delete(c.byIno, entry.key.ino)
		}
	}
}

func (c *readPlanCache) len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Len()
}
