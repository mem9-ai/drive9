package cache

import (
	"container/list"
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

const publishedIndexLimit = 8 << 20

// Protected by dataCache.inflightMu. This index is not evidence of existence
// or permissions. A detached group stays charged while a fetch uses it.
type publishedIndex struct {
	flights map[inflightKey]*publishedFlight
	groups  list.List
	byIno   map[uint64]*publishedHint
	byID    map[string]uint64
	used    int64
	stopped bool
}

type publishedGroup struct {
	files      []inofs.PublishedRead
	elem       *list.Element
	live, refs int
	cost       int64
}

type publishedHint struct {
	group *publishedGroup
	at    int
	hot   bool
}

func (d *dataCache) releaseGroupLocked(g *publishedGroup) {
	g.refs--
	if g.refs == 0 {
		d.published.used -= g.cost
		d.cfg.Budget.Release(membudget.ClassInodeTable, g.cost)
	}
}

func (d *dataCache) removeGroupLocked(g *publishedGroup) {
	p := d.published
	p.groups.Remove(g.elem)
	g.elem = nil
	for _, f := range g.files {
		if h := p.byIno[f.Ino]; h != nil && h.group == g {
			delete(p.byIno, f.Ino)
			delete(p.byID, f.NodeID)
		}
	}
	d.releaseGroupLocked(g)
}

func (d *dataCache) forgetPublishedLocked(ino uint64) {
	p := d.published
	if h := p.byIno[ino]; h != nil {
		delete(p.byIno, ino)
		delete(p.byID, h.group.files[h.at].NodeID)
		h.group.live--
		if h.group.live == 0 {
			d.removeGroupLocked(h.group)
		}
	}
}

func (d *dataCache) stopPublished() {
	p := d.published
	if p == nil {
		return
	}
	d.inflightMu.Lock()
	defer d.inflightMu.Unlock()
	p.stopped = true
	for p.groups.Len() > 0 {
		d.removeGroupLocked(p.groups.Front().Value.(*publishedGroup))
	}
}

func (c *FS) publishedLimit() int64 {
	limit := min(c.cfg.PrefetchMaxFileBytes, 50000, int64(c.cfg.BlockSize), c.cfg.PrefetchMaxBytes)
	if c.cfg.MaxFileSize > 0 {
		limit = min(limit, c.cfg.MaxFileSize)
	}
	return limit
}

func inlineFile(a inofs.Attr) bool {
	return a.Kind == inofs.KindRegular && !a.Virtual && a.Revision > 0 && a.Size >= 0 && a.StorageType == "db9" && a.ContentLayout == "single"
}

func (c *FS) rememberPublished(entries []inofs.DirEntry, gen uint64) {
	d := c.data
	if d.published == nil || len(entries) == 0 {
		return
	}
	maxCount := min(128, c.cfg.PrefetchMaxFiles)
	maxBytes := min(int64(1<<20), c.cfg.PrefetchMaxBytes)
	limit := c.publishedLimit()
	if maxCount <= 0 || limit <= 0 {
		return
	}

	var files []inofs.PublishedRead
	var keys []inflightKey
	var largest int64
	seen := make(map[string]bool)
	flush := func() {
		if len(files) != 0 {
			c.indexGroup(files, keys, gen)
		}
		files, keys = files[:0], keys[:0]
		largest = 0
		clear(seen)
	}
	for _, e := range entries {
		if e.Attr == nil || e.Kind != inofs.KindRegular || e.Ino <= inofs.RootIno || e.Ino != e.Attr.Ino || !inlineFile(*e.Attr) || e.Attr.Size > limit {
			continue
		}
		d.inflightMu.Lock()
		key := d.currentInflightKeyLocked(e.Ino, 0)
		var prior inofs.PublishedRead
		if h := d.published.byIno[e.Ino]; h != nil {
			prior = h.group.files[h.at]
		}
		d.inflightMu.Unlock()
		id, a, ok := c.cfg.PublishedSnapshot(e.Ino)
		if !ok || id == "" || a.Ino != e.Ino || !inlineFile(a) || a.Revision != e.Attr.Revision || a.Size != e.Attr.Size || seen[id] {
			continue
		}
		file := inofs.PublishedRead{Ino: e.Ino, NodeID: id, Revision: a.Revision, Size: a.Size}
		if file == prior {
			continue
		}
		// Reserve for the largest member in every slot, as in V1.
		if len(files) == maxCount || max(int64(1), largest, a.Size)*int64(len(files)+1) > maxBytes {
			flush()
		}
		largest = max(largest, a.Size)
		seen[id] = true
		files = append(files, file)
		keys = append(keys, key)
	}
	flush()
}

func (c *FS) indexGroup(files []inofs.PublishedRead, keys []inflightKey, gen uint64) {
	d, p := c.data, c.data.published
	d.inflightMu.Lock()
	// An unpinned directory entry can be re-interned while the page is being grouped.
	for i, f := range files {
		if old := p.byID[f.NodeID]; old != 0 && old != f.Ino {
			d.inflightMu.Unlock()
			id, a, ok := c.cfg.PublishedSnapshot(f.Ino)
			d.inflightMu.Lock()
			if !ok || id != f.NodeID || a.Ino != f.Ino || a.Revision != f.Revision || a.Size != f.Size || !inlineFile(a) || p.byID[f.NodeID] != old || d.currentInflightKeyLocked(f.Ino, 0) != keys[i] || p.stopped || c.cacheGen.Load() != gen {
				keys[i] = inflightKey{}
				continue
			}
			d.forgetPublishedLocked(old)
		}
	}
	defer d.inflightMu.Unlock()
	if p.stopped || c.cacheGen.Load() != gen {
		return
	}
	keep := files[:0]
	cost := int64(128)
	for i, f := range files {
		if d.currentInflightKeyLocked(f.Ino, 0) != keys[i] {
			continue
		}
		if owner := p.byID[f.NodeID]; owner != 0 && owner != f.Ino {
			continue
		}
		if h := p.byIno[f.Ino]; h != nil {
			old := h.group.files[h.at]
			if old.NodeID == f.NodeID && old.Revision >= f.Revision {
				continue
			}
			d.forgetPublishedLocked(f.Ino)
		}
		keep = append(keep, f)
		cost += 128 + int64(len(f.NodeID))
	}
	if len(keep) == 0 || cost > publishedIndexLimit {
		return
	}
	for p.used+cost > publishedIndexLimit {
		if p.groups.Len() == 0 {
			return
		}
		d.removeGroupLocked(p.groups.Front().Value.(*publishedGroup))
	}
	if d.cfg.Budget.Charge(membudget.ClassInodeTable, cost) != nil {
		return
	}
	p.used += cost
	g := &publishedGroup{files: slices.Clone(keep), live: len(keep), refs: 1, cost: cost}
	g.elem = p.groups.PushBack(g)
	for i, f := range g.files {
		p.byIno[f.Ino] = &publishedHint{group: g, at: i}
		p.byID[f.NodeID] = f.Ino
	}
}

// A retained hint can contradict a page after inode eviction. It cannot
// supply a mapping, permissions or proof that the file still exists.
func (d *dataCache) matchesPublishedHint(prior uint64, id string, a inofs.Attr) (uint64, bool) {
	p := d.published
	if p == nil {
		return 0, true
	}
	d.inflightMu.Lock()
	defer d.inflightMu.Unlock()
	if h := p.byIno[prior]; h != nil && h.group.files[h.at].NodeID != id {
		return 0, false
	}
	owner := p.byID[id]
	if h := p.byIno[owner]; h != nil && a.Size >= 0 {
		old := h.group.files[h.at]
		if a.Revision == 0 {
			return owner, a.Size == old.Size
		}
		return owner, a.Revision > old.Revision || a.Revision == old.Revision && a.Size == old.Size
	}
	return owner, true
}

// RefreshPublished is called after an explicit BatchRead changed a live inode.
// Replace only an existing Attr, without extending its original permission TTL.
func (c *FS) RefreshPublished(a inofs.Attr) {
	m, d := c.meta, c.data
	m.mu.Lock()
	defer m.mu.Unlock()
	_, current, ok := c.cfg.PublishedSnapshot(a.Ino)
	if !ok || current.Revision != a.Revision || current.Size != a.Size || current.Mode != a.Mode {
		return
	}
	m.bumpInoAttrMutLocked(a.Ino)
	if el := m.attrMap[a.Ino]; el != nil {
		el.Value.(*attrEntry).attr = a
	}
	if d.published == nil {
		return
	}
	d.inflightMu.Lock()
	d.bumpReadGenLocked(a.Ino)
	if h := d.published.byIno[a.Ino]; h != nil {
		old := h.group.files[h.at]
		if a.Revision == 0 || old.Revision < a.Revision || old.Revision == a.Revision && old.Size != a.Size {
			d.forgetPublishedLocked(a.Ino)
		}
	}
	d.inflightMu.Unlock()
	d.mu.Lock()
	for _, el := range d.byIno[a.Ino] {
		b := el.Value.(*cachedBlock)
		if a.Revision == 0 || b.revision < a.Revision {
			d.removeElemLocked(el)
		}
	}
	d.mu.Unlock()
}

func (c *FS) publishedFile(ino uint64) (inofs.PublishedRead, bool) {
	id, a, ok := c.cfg.PublishedSnapshot(ino)
	return inofs.PublishedRead{Ino: ino, NodeID: id, Revision: a.Revision, Size: a.Size}, ok && a.Ino == ino && id != "" && a.Kind == inofs.KindRegular && a.Revision > 0 && a.Size >= 0
}

func (c *FS) currentPublished(file inofs.PublishedRead, key inflightKey) bool {
	p, ok := c.publishedFile(file.Ino)
	return ok && p == file && c.data.isReadEpochCurrent(file.Ino, key.inoGen, key.resetGen)
}

func (c *FS) readPublishedBlock(ctx context.Context, file inofs.PublishedRead, off int64, dst []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off >= file.Size {
		return 0, nil
	}
	key := inflightKey{ino: file.Ino}
	key.inoGen, key.resetGen = c.data.readEpoch(file.Ino)
	buf, hit, _ := c.data.getRef(file.Ino, 0, file.Revision, time.Now())
	c.recordCacheHit("read", hit)
	if !hit {
		var err error
		buf, err = c.fetchBlockUncached(ctx, file.Ino, 0)
		if err != nil {
			return 0, err
		}
	}
	defer buf.Release()
	if !c.currentPublished(file, key) || int64(buf.Len()) != file.Size {
		return 0, inofs.ErrConflictRevision
	}
	return copy(dst, buf.Bytes()[off:]), nil
}

// A validated response is not evidence that the original mapping still exists.
func (c *FS) installPublished(file inofs.PublishedRead, key inflightKey, gen uint64, data []byte, observed time.Time) {
	if len(data) == 0 || int64(len(data)) != file.Size || !c.currentPublished(file, key) {
		return
	}
	d := c.data
	buf := d.pool.copyFrom(data)
	defer buf.Release()
	if d.putBufL1IfEpoch(file.Ino, 0, file.Revision, file.Size, buf, observed, &c.cacheGen, gen, key.inoGen, key.resetGen) && !c.currentPublished(file, key) {
		d.mu.Lock()
		if e := d.blocks[blockKey{ino: file.Ino}]; e != nil && e.Value.(*cachedBlock).buf == buf {
			d.removeElemLocked(e)
		}
		d.mu.Unlock()
	}
}

// A slow waiter may outlive the task and its budget. Keep only completion
// status here, never the group's files or their contents.
type publishedFlight struct {
	done  chan struct{}
	items map[uint64]error
	err   error
}

func (f *publishedFlight) wait(ctx context.Context, ino uint64) error {
	select {
	case <-f.done:
	case <-ctx.Done():
		select {
		case <-f.done:
		default:
			return ctx.Err()
		}
	}
	err, completed := f.items[ino]
	if !completed {
		err = f.err
	}
	if err != nil && err != inofs.ErrAgain {
		return err
	}
	return ctx.Err()
}

func (c *FS) publishedFirstBlock(ino uint64) (inofs.PublishedRead, bool) {
	// A single read may start before the first directory observation.
	id, a, ok := c.cfg.PublishedSnapshot(ino)
	return inofs.PublishedRead{Ino: ino, NodeID: id, Revision: a.Revision, Size: a.Size}, ok && id != "" && a.Ino == ino && inlineFile(a) && a.Size <= c.publishedLimit() && c.cfg.PrefetchMaxFiles > 0
}

func (c *FS) hasPublished(file inofs.PublishedRead) bool {
	buf, hit, _ := c.data.getRef(file.Ino, 0, file.Revision, time.Now())
	defer buf.Release()
	return hit && int64(buf.Len()) == file.Size
}

func (c *FS) demandPublished(ctx context.Context, ino uint64, retryRead *atomic.Bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	file, ok := c.publishedFirstBlock(ino)
	if !ok || file.Size == 0 || c.hasPublished(file) {
		if retryRead != nil {
			retryRead.Store(false)
		}
		return false, nil
	}
	f, retry, err := c.startPublished(file, nil, c.cacheGen.Load(), retryRead)
	if err != nil || f == nil {
		return retry, err
	}
	if err := f.wait(ctx, ino); err != nil {
		return false, err
	}
	fallback := retryRead == nil && !c.hasPublished(file)
	d := c.data
	d.inflightMu.Lock()
	defer d.inflightMu.Unlock()
	if d.published.stopped {
		return false, inofs.ErrStale
	}
	if h := d.published.byIno[ino]; fallback && h != nil && h.group.files[h.at] == file {
		h.hot = true
	}
	return false, nil
}

// Register only missing owners. Active prefetch supplies its normal candidate
// range. Demand takes one reference to the currently indexed group.
func (c *FS) startPublished(trigger inofs.PublishedRead, files []inofs.PublishedRead, gen uint64, retryRead *atomic.Bool) (*publishedFlight, bool, error) {
	d, p := c.data, c.data.published
	demand := trigger.Ino != 0
	c.bgMu.Lock()
	defer c.bgMu.Unlock()
	if c.bgStopped || c.cacheGen.Load() != gen {
		return nil, false, inofs.ErrStale
	}
	var group *publishedGroup
	d.inflightMu.Lock()
	if demand {
		h := p.byIno[trigger.Ino]
		match := h != nil && h.group.files[h.at] == trigger
		if retryRead == nil && match && h.hot {
			d.inflightMu.Unlock()
			return nil, true, nil
		}
		// Consume a hot FD's opportunity under the ownership lock, so a
		// second concurrent Read cannot enter singleflight in between.
		if retryRead != nil && !retryRead.Swap(false) {
			d.inflightMu.Unlock()
			return nil, false, nil
		}
		key := d.currentInflightKeyLocked(trigger.Ino, 0)
		if f := p.flights[key]; f != nil || d.inflight[key] != nil || !match || retryRead != nil && !h.hot {
			d.inflightMu.Unlock()
			return f, false, nil
		}
		group = h.group
		group.refs++
		files = group.files
	}
	f := &publishedFlight{done: make(chan struct{}), items: make(map[uint64]error, len(files))}
	keys := make(map[uint64]inflightKey, len(files))
	work := make([]inofs.PublishedRead, 0, len(files))
	for _, file := range files {
		if demand {
			if h := p.byIno[file.Ino]; h == nil || h.group != group {
				continue
			}
		}
		key := d.currentInflightKeyLocked(file.Ino, 0)
		if d.inflight[key] != nil || p.flights[key] != nil {
			continue
		}
		p.flights[key] = f
		keys[file.Ino] = key
		work = append(work, file)
	}
	d.inflightMu.Unlock()
	finish := func() {
		d.inflightMu.Lock()
		for ino, key := range keys {
			if p.flights[key] == f {
				delete(p.flights, key)
			}
			if f.items[ino] == inofs.ErrAgain && d.currentInflightKeyLocked(ino, 0) == key {
				d.forgetPublishedLocked(ino)
			}
		}
		if group != nil {
			d.releaseGroupLocked(group)
		}
		d.inflightMu.Unlock()
		close(f.done)
	}
	sem, timeout := c.bgSem, 2*time.Second
	if demand {
		sem, timeout = c.cfg.DemandSlots, 5*time.Second
	}
	if len(work) == 0 || !c.spawnBGLocked(sem, func(bg context.Context) {
		ctx, cancel := context.WithTimeout(bg, timeout)
		defer cancel()
		c.runPublished(ctx, f, work, keys, trigger.Ino, gen)
	}, finish) {
		finish()
	}
	return f, false, nil
}

func (c *FS) runPublished(ctx context.Context, f *publishedFlight, work []inofs.PublishedRead, keys map[uint64]inflightKey, trigger, gen uint64) {
	pending := work[:0]
	for _, file := range work {
		if !c.currentPublished(file, keys[file.Ino]) || c.hasPublished(file) {
			f.items[file.Ino] = nil
			continue
		}
		pending = append(pending, file)
	}
	if len(pending) == 0 {
		return
	}
	var opener inofs.PublishedResult
	var received time.Time
	err := c.cfg.PublishedBatchRead(ctx, pending, trigger != 0, func(results []inofs.PublishedResult) {
		now := time.Now()
		for _, r := range results {
			f.items[r.Ino] = r.Err
			if r.Err != nil || ctx.Err() != nil {
				continue
			}
			if r.Ino == trigger {
				// Keep just this result in the worker until the last shard.
				opener, received = r, now
			} else {
				c.installPublished(r.PublishedRead, keys[r.Ino], gen, r.Data, now)
			}
		}
		// Commit each shard independently, giving the opener priority if a
		// later shard displaced it from a small cache.
		if opener.Ino != 0 && ctx.Err() == nil && !c.hasPublished(opener.PublishedRead) &&
			(c.cfg.DataTTL <= 0 || !now.After(received.Add(c.cfg.DataTTL))) {
			c.installPublished(opener.PublishedRead, keys[trigger], gen, opener.Data, received)
		}
	})
	if client.CanFallbackPublishedBatch(err) {
		return
	}
	f.err = err
}

// pinPublished keeps this instance across eviction and rebind. A refresh may
// have raced the L1 lookup, so verify again before returning the new handle.
func (c *FS) pinPublished(ino uint64) *cachedBlock {
	file, ok := c.publishedFirstBlock(ino)
	if !ok || file.Size == 0 {
		return nil
	}
	d := c.data
	d.mu.Lock()
	blk, _ := d.blockLocked(ino, 0, file.Revision, time.Now())
	if blk == nil || int64(blk.buf.Len()) != file.Size {
		d.mu.Unlock()
		return nil
	}
	key := inflightKey{ino: ino}
	key.inoGen, key.resetGen = d.readEpoch(ino)
	blk.users++
	d.mu.Unlock()
	if current, ok := c.publishedFirstBlock(ino); ok && current == file && d.isReadEpochCurrent(ino, key.inoGen, key.resetGen) {
		return blk
	}
	d.mu.Lock()
	if elem := d.blocks[blk.key]; elem != nil && elem.Value == blk {
		d.removeElemLocked(elem)
	}
	d.dropUserLocked(blk)
	d.mu.Unlock()
	return nil
}

func (f *cachedFile) readPinned(ctx context.Context, b *cachedBlock, off int64, dst []byte) (int, error) {
	d := f.fs.data
	defer func() {
		d.mu.Lock()
		d.dropUserLocked(b)
		d.mu.Unlock()
	}()
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if off >= int64(b.buf.Len()) {
		return 0, nil
	}
	return copy(dst, b.buf.Bytes()[off:]), nil
}
