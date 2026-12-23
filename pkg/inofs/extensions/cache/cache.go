package cache

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Inode-Keyed Caching Filesystem Middleware */

// CacheFS wraps an inofs.Filesystem with generation-fenced metadata, dentry,
// directory, and LRU data block caches invalidated strictly by inode events.
type CacheFS struct {
	inofs.BaseFS

	cfg  Config
	meta *metaCache
	data *dataCache

	cacheGen atomic.Uint64

	bgMu      sync.Mutex
	bgStopped bool
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	bgWG      sync.WaitGroup
	bgSem     chan struct{}

	unsubMu sync.Mutex
	unsub   func()
}

var (
	_ inofs.Filesystem   = (*CacheFS)(nil)
	_ inofs.BatchCreator = (*CacheFS)(nil)
	_ inofs.BatchWriter  = (*CacheFS)(nil)
	_ inofs.BatchReader  = (*CacheFS)(nil)
	_ inofs.FallocateFS  = (*CacheFS)(nil)
)

// New builds a CacheFS wrapping inner with the provided configuration.
func New(inner inofs.Filesystem, cfg Config) *CacheFS {
	cfg = cfg.withDefaults()
	bgCtx, bgCancel := context.WithCancel(context.Background())
	c := &CacheFS{
		BaseFS:   inofs.BaseFS{Inner: inner},
		cfg:      cfg,
		meta:     newMetaCache(cfg),
		data:     newDataCache(cfg),
		bgCtx:    bgCtx,
		bgCancel: bgCancel,
		bgSem:    make(chan struct{}, 8),
	}
	c.cacheGen.Store(1)

	if cfg.Budget != nil {
		cfg.Budget.RegisterReclaimer(membudget.ClassReadCache, c.data.reclaim)
	}

	evSource := cfg.Events
	if evSource == nil && !cfg.Exclusive {
		if src, ok := inofs.As[inofs.EventSource](inner); ok {
			evSource = src
		}
	}
	if evSource != nil {
		c.unsub = evSource.Subscribe(c.onEvent)
	}
	return c
}

// CacheGen returns the current invalidation generation counter (for diagnostics/tests).
func (c *CacheFS) CacheGen() uint64 { return c.cacheGen.Load() }

func (c *CacheFS) recordCacheHit(kind string, hit bool) {
	if c.cfg.Perf != nil {
		c.cfg.Perf.RecordCacheHit(kind, hit)
	}
}

func (c *CacheFS) spawnBG(fn func(context.Context)) {
	c.bgMu.Lock()
	if c.bgStopped {
		c.bgMu.Unlock()
		return
	}
	select {
	case c.bgSem <- struct{}{}:
	default:
		c.bgMu.Unlock()
		return
	}
	c.bgWG.Add(1)
	c.bgMu.Unlock()

	go func() {
		defer func() {
			<-c.bgSem
			c.bgWG.Done()
		}()
		fn(c.bgCtx)
	}()
}

func (c *CacheFS) onEvent(ev inofs.CacheEvent) {
	c.cacheGen.Add(1)
	switch ev.Kind {
	case inofs.EventAttrChanged:
		if ev.Ino != 0 {
			c.meta.invalidateAttr(ev.Ino)
		}
	case inofs.EventDataChanged:
		if ev.Ino != 0 {
			c.meta.invalidateAttr(ev.Ino)
			c.data.invalidateInode(ev.Ino)
		}
	case inofs.EventEntryChanged:
		if ev.ParentIno != 0 {
			if ev.Name != "" {
				c.meta.invalidateDentry(ev.ParentIno, ev.Name)
			} else {
				c.meta.invalidateDir(ev.ParentIno)
			}
			c.meta.invalidateDirListingOnly(ev.ParentIno)
			c.meta.invalidateAttr(ev.ParentIno)
		}
		if ev.Ino != 0 {
			c.meta.invalidateAttr(ev.Ino)
		}
	case inofs.EventDirChanged:
		dirIno := ev.ParentIno
		if dirIno == 0 {
			dirIno = ev.Ino
		}
		if dirIno != 0 {
			c.meta.invalidateAttr(dirIno)
			c.meta.invalidateDir(dirIno)
		}
	case inofs.EventInodeRemoved:
		if ev.ParentIno != 0 {
			if ev.Name != "" {
				c.meta.invalidateDentry(ev.ParentIno, ev.Name)
			}
			c.meta.invalidateDirListingOnly(ev.ParentIno)
			c.meta.invalidateAttr(ev.ParentIno)
		}
		if ev.Ino != 0 {
			c.meta.invalidateAttr(ev.Ino)
			c.meta.invalidateDir(ev.Ino)
			c.data.invalidateInode(ev.Ino)
		}
	case inofs.EventResetAll:
		c.meta.resetAll()
		c.data.resetL1()
	}
	c.cacheGen.Add(1)
}

func (c *CacheFS) putAttrIfNewer(attr inofs.Attr, now time.Time) {
	if c.meta.putAttrIfNewer(attr, now) {
		c.data.invalidateInode(attr.Ino)
	}
}

/* Core Filesystem Operations */

func (c *CacheFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if len(name) > inofs.MaxNameLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}
	now := time.Now()
	childIno, res := c.meta.getDentry(parent, name, now)
	switch res {
	case lookupHitNegative:
		return inofs.Attr{}, inofs.ErrNotFound
	case lookupHitPositive:
		if attr, ok := c.meta.getAttr(childIno, now); ok {
			return attr, nil
		}
		attr, err := c.GetAttr(ctx, childIno)
		if err == nil {
			return attr, nil
		}
		if !errors.Is(err, inofs.ErrNotFound) {
			return inofs.Attr{}, err
		}
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
	}

	startGen := c.cacheGen.Load()
	attr, err := c.Inner.Lookup(ctx, parent, name)
	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) && c.cacheGen.Load() == startGen {
			c.meta.putDentryNegative(parent, name, time.Now())
		}
		return inofs.Attr{}, err
	}
	if c.cacheGen.Load() == startGen {
		ts := time.Now()
		c.meta.putDentryPositive(parent, name, attr.Ino, ts)
		c.putAttrIfNewer(attr, ts)
	}
	return attr, nil
}

func (c *CacheFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	now := time.Now()
	if attr, ok := c.meta.getAttr(ino, now); ok {
		return attr, nil
	}
	startGen := c.cacheGen.Load()
	attr, err := c.Inner.GetAttr(ctx, ino)
	if err != nil {
		return inofs.Attr{}, err
	}
	if c.cacheGen.Load() == startGen {
		c.putAttrIfNewer(attr, time.Now())
	}
	return attr, nil
}

func (c *CacheFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	attr, err := c.Inner.SetAttr(ctx, ino, req)
	if err != nil {
		c.meta.invalidateAttr(ino)
		if req.Size != nil {
			c.data.invalidateInode(ino)
		}
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	if req.Size != nil {
		c.data.invalidateInode(ino)
	}
	c.putAttrIfNewer(attr, time.Now())
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *CacheFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	now := time.Now()
	if entries, ok := c.meta.getDir(ino, now); ok {
		c.recordCacheHit("dir", true)
		return entries, nil
	}
	c.recordCacheHit("dir", false)

	startGen := c.cacheGen.Load()
	entries, err := c.Inner.ReadDir(ctx, ino)
	if err != nil {
		return nil, err
	}
	if c.cacheGen.Load() == startGen {
		revAdvanced := c.meta.putDir(ino, entries, time.Now())
		for _, changedIno := range revAdvanced {
			c.data.invalidateInode(changedIno)
		}
		c.maybeSpawnReadDirPrefetch(entries, startGen)
	}
	return entries, nil
}

func (c *CacheFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	c.cacheGen.Add(1)
	attr, innerFile, err := c.Inner.Create(ctx, parent, name, mode, flags)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, nil, err
	}
	now := time.Now()
	c.meta.touchParentAttr(parent, 0, now)
	c.meta.putDentryPositive(parent, name, attr.Ino, now)
	c.meta.dirAddChild(parent, name, attr, now)
	c.data.invalidateInode(attr.Ino)
	c.putAttrIfNewer(attr, now)
	c.cacheGen.Add(1)
	return attr, &cachedFile{fs: c, ino: attr.Ino, inner: innerFile, writable: inofs.IsWriteFlags(flags | uint32(os.O_RDWR))}, nil
}

func (c *CacheFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	trunc := int(flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(flags)
	if trunc {
		c.cacheGen.Add(1)
	}
	innerFile, err := c.Inner.Open(ctx, ino, flags)
	if err != nil {
		if trunc {
			c.meta.invalidateAttr(ino)
			c.data.invalidateInode(ino)
			c.cacheGen.Add(1)
		}
		return nil, err
	}
	if trunc {
		c.meta.invalidateAttr(ino)
		c.data.invalidateInode(ino)
		c.cacheGen.Add(1)
	}
	return &cachedFile{fs: c, ino: ino, inner: innerFile, writable: inofs.IsWriteFlags(flags)}, nil
}

func (c *CacheFS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	attr, err := c.Inner.Mkdir(ctx, parent, name, mode)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	now := time.Now()
	c.meta.touchParentAttr(parent, 1, now)
	c.meta.putDentryPositive(parent, name, attr.Ino, now)
	c.meta.dirAddChild(parent, name, attr, now)
	c.meta.markDirEmpty(attr.Ino, now)
	c.putAttrIfNewer(attr, now)
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *CacheFS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	attr, err := c.Inner.Symlink(ctx, parent, name, target)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	now := time.Now()
	c.meta.touchParentAttr(parent, 0, now)
	c.meta.putDentryPositive(parent, name, attr.Ino, now)
	c.meta.dirAddChild(parent, name, attr, now)
	c.putAttrIfNewer(attr, now)
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *CacheFS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	attr, err := c.Inner.Link(ctx, ino, newParent, newName)
	if err != nil {
		c.meta.invalidateAttr(ino)
		c.meta.invalidateDentry(newParent, newName)
		c.meta.invalidateDirListingOnly(newParent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	now := time.Now()
	c.meta.touchParentAttr(newParent, 0, now)
	c.meta.putDentryPositive(newParent, newName, attr.Ino, now)
	c.meta.dirAddChild(newParent, newName, attr, now)
	c.putAttrIfNewer(attr, now)
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *CacheFS) Unlink(ctx context.Context, parent uint64, name string) error {
	now := time.Now()
	childIno, _, hasChild := c.meta.peekChild(parent, name, now)
	c.cacheGen.Add(1)
	err := c.Inner.Unlink(ctx, parent, name)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return err
	}
	ts := time.Now()
	c.meta.touchParentAttr(parent, 0, ts)
	c.meta.dirRemoveChild(parent, name)
	c.meta.putDentryNegative(parent, name, ts)
	if hasChild {
		c.meta.invalidateAttr(childIno)
		c.data.invalidateInode(childIno)
	}
	c.cacheGen.Add(1)
	return nil
}

func (c *CacheFS) Rmdir(ctx context.Context, parent uint64, name string) error {
	now := time.Now()
	childIno, _, hasChild := c.meta.peekChild(parent, name, now)
	c.cacheGen.Add(1)
	err := c.Inner.Rmdir(ctx, parent, name)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return err
	}
	ts := time.Now()
	c.meta.touchParentAttr(parent, -1, ts)
	c.meta.dirRemoveChild(parent, name)
	c.meta.putDentryNegative(parent, name, ts)
	if hasChild {
		c.meta.invalidateAttr(childIno)
		c.meta.invalidateDir(childIno)
	}
	c.cacheGen.Add(1)
	return nil
}

func (c *CacheFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	now := time.Now()
	srcIno, _, hasSrc := c.meta.peekChild(oldParent, oldName, now)
	dstIno, _, hasDst := c.meta.peekChild(newParent, newName, now)

	c.cacheGen.Add(1)
	err := c.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags)
	c.meta.invalidateAttr(oldParent)
	c.meta.invalidateAttr(newParent)
	c.meta.invalidateDentry(oldParent, oldName)
	c.meta.invalidateDentry(newParent, newName)
	c.meta.invalidateDirListingOnly(oldParent)
	c.meta.invalidateDirListingOnly(newParent)
	if hasSrc {
		c.meta.invalidateAttr(srcIno)
	}
	if hasDst && (!hasSrc || dstIno != srcIno) {
		c.meta.invalidateAttr(dstIno)
		c.meta.invalidateDir(dstIno)
		c.data.invalidateInode(dstIno)
	}
	if err == nil && flags&inofs.RenameExchange == 0 && (oldParent != newParent || oldName != newName) {
		c.meta.putDentryNegative(oldParent, oldName, time.Now())
	}
	c.cacheGen.Add(1)
	return err
}

type blockResult struct {
	data    []byte
	err     error
	fetched bool
}

func (c *CacheFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if !c.data.enabled() {
		return c.Inner.ReadAt(ctx, ino, off, dst)
	}
	bs := c.data.blockSize()
	bypassLimit := max(c.cfg.MaxDataBytes/4, int64(c.cfg.ParallelReadConcurrency)*bs)
	if int64(len(dst)) > bypassLimit {
		return c.Inner.ReadAt(ctx, ino, off, dst)
	}

	firstBlock := off / bs
	lastBlock := (off + int64(len(dst)) - 1) / bs
	if firstBlock == lastBlock || c.cfg.ParallelReadConcurrency <= 1 {
		return c.readBlocksSequential(ctx, ino, off, dst, firstBlock, lastBlock, bs)
	}

	now := time.Now()
	var knownRev int64
	var knownSize int64
	if attr, ok := c.meta.getAttr(ino, now); ok {
		knownRev = attr.Revision
		knownSize = attr.Size
		if knownSize > 0 {
			maxBlk := (knownSize - 1) / bs
			if maxBlk >= firstBlock && lastBlock > maxBlk {
				lastBlock = maxBlk
			}
		}
	}
	if firstBlock == lastBlock {
		return c.readBlocksSequential(ctx, ino, off, dst, firstBlock, lastBlock, bs)
	}

	numBlocks := int(lastBlock - firstBlock + 1)
	results := make([]blockResult, numBlocks)
	misses := make([]int, 0, numBlocks)

	// Fast L1 probe before launching parallel fetches.
	for i := range numBlocks {
		blkIdx := firstBlock + int64(i)
		data, hit, stale := c.data.get(ino, blkIdx, knownRev, now)
		if stale {
			c.data.invalidateInode(ino)
			misses = misses[:0]
			for j := range numBlocks {
				results[j] = blockResult{}
				misses = append(misses, j)
			}
			break
		}
		if hit {
			c.recordCacheHit("read", true)
			results[i] = blockResult{data: data, fetched: true}
			if len(misses) == 0 && int64(len(data)) < bs {
				numBlocks = i + 1
				results = results[:numBlocks]
				break
			}
			continue
		}
		misses = append(misses, i)
	}

	if len(misses) == 1 {
		idx := misses[0]
		c.recordCacheHit("read", false)
		data, err := c.fetchBlockUncached(ctx, ino, firstBlock+int64(idx), knownRev, knownSize)
		results[idx] = blockResult{data: data, err: err, fetched: true}
	} else if len(misses) > 1 {
		workers := min(c.cfg.ParallelReadConcurrency, len(misses))
		jobs := make(chan int, len(misses))
		for _, idx := range misses {
			jobs <- idx
		}
		close(jobs)

		var firstFailed atomic.Bool
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for idx := range jobs {
					if firstFailed.Load() {
						return
					}
					if err := ctx.Err(); err != nil {
						results[idx] = blockResult{err: err, fetched: true}
						return
					}
					c.recordCacheHit("read", false)
					blkIdx := firstBlock + int64(idx)
					data, err := c.fetchBlockUncached(ctx, ino, blkIdx, knownRev, knownSize)
					results[idx] = blockResult{data: data, err: err, fetched: true}
					if err != nil && idx == 0 {
						firstFailed.Store(true)
					}
				}
			}()
		}
		wg.Wait()
	}

	written := 0
	actualLast := firstBlock
	var actualLastLen int64
	for i := range numBlocks {
		res := results[i]
		if !res.fetched {
			if written > 0 {
				break
			}
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			break
		}
		if res.err != nil {
			if written > 0 {
				break
			}
			return 0, res.err
		}
		blkIdx := firstBlock + int64(i)
		actualLast = blkIdx
		actualLastLen = int64(len(res.data))
		inBlkOff := int64(0)
		if blkIdx == firstBlock {
			inBlkOff = off - blkIdx*bs
		}
		if inBlkOff >= int64(len(res.data)) {
			break
		}
		n := copy(dst[written:], res.data[inBlkOff:])
		written += n
		if written >= len(dst) || int64(len(res.data)) < bs {
			break
		}
	}

	if written > 0 {
		c.maybeSpawnReadahead(ino, firstBlock, actualLast, actualLastLen)
	}
	return written, nil
}

func (c *CacheFS) readBlocksSequential(ctx context.Context, ino uint64, off int64, dst []byte, firstBlock, lastBlock, bs int64) (int, error) {
	written := 0
	actualLast := firstBlock
	var actualLastLen int64

	for blkIdx := firstBlock; blkIdx <= lastBlock; blkIdx++ {
		blk, err := c.fetchBlock(ctx, ino, blkIdx, true)
		if err != nil {
			if written > 0 {
				return written, nil
			}
			return 0, err
		}
		actualLast = blkIdx
		actualLastLen = int64(len(blk))
		inBlkOff := int64(0)
		if blkIdx == firstBlock {
			inBlkOff = off - blkIdx*bs
		}
		if inBlkOff >= int64(len(blk)) {
			break
		}
		n := copy(dst[written:], blk[inBlkOff:])
		written += n
		if written >= len(dst) || int64(len(blk)) < bs {
			break
		}
	}

	if written > 0 {
		c.maybeSpawnReadahead(ino, firstBlock, actualLast, actualLastLen)
	}
	return written, nil
}

func (c *CacheFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	c.cacheGen.Add(1)
	n, err := c.Inner.WriteAt(ctx, ino, off, data)
	c.meta.invalidateAttr(ino)
	c.data.invalidateInode(ino)
	c.cacheGen.Add(1)
	return n, err
}

func (c *CacheFS) Stop(ctx context.Context) error {
	c.unsubMu.Lock()
	unsub := c.unsub
	c.unsub = nil
	c.unsubMu.Unlock()
	if unsub != nil {
		unsub()
	}

	c.bgMu.Lock()
	c.bgStopped = true
	c.bgMu.Unlock()
	c.bgCancel()
	c.bgWG.Wait()

	c.meta.resetAll()
	c.data.resetL1()
	if c.cfg.Budget != nil {
		c.cfg.Budget.RegisterReclaimer(membudget.ClassReadCache, nil)
	}
	return c.Inner.Stop(ctx)
}

/* Optional Interface Pass-Through With Coherent Cache Maintenance */

func (c *CacheFS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	c.cacheGen.Add(1)
	results, err := inofs.ForwardBatchCreate(ctx, c.Inner, items)
	now := time.Now()
	for i, item := range items {
		if err != nil || i >= len(results) || results[i].Err != nil {
			c.meta.invalidateDentry(item.ParentIno, item.Name)
			c.meta.invalidateDirListingOnly(item.ParentIno)
			continue
		}
		attr := results[i].Attr
		c.meta.touchParentAttr(item.ParentIno, 0, now)
		c.meta.putDentryPositive(item.ParentIno, item.Name, attr.Ino, now)
		c.meta.dirAddChild(item.ParentIno, item.Name, attr, now)
		c.data.invalidateInode(attr.Ino)
		c.putAttrIfNewer(attr, now)
		if len(item.Data) > 0 && int64(len(item.Data)) <= c.data.blockSize() && attr.Size == int64(len(item.Data)) {
			c.data.put(attr.Ino, 0, attr.Revision, attr.Size, item.Data, now)
		}
	}
	c.cacheGen.Add(1)
	return results, err
}

func (c *CacheFS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	attr, err := inofs.ForwardWriteSegments(ctx, c.Inner, ino, segments, expectedSize)
	c.data.invalidateInode(ino)
	if err != nil {
		c.meta.invalidateAttr(ino)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	c.putAttrIfNewer(attr, time.Now())
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *CacheFS) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
	if br, ok := inofs.As[inofs.BatchReader](c.Inner); ok {
		return br.BatchRead(ctx, inos)
	}
	out := make(map[uint64][]byte, len(inos))
	buf := make([]byte, c.data.blockSize())
	for _, ino := range inos {
		n, err := c.ReadAt(ctx, ino, 0, buf)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) || errors.Is(err, inofs.ErrIsDir) {
				continue
			}
			return nil, err
		}
		cp := make([]byte, n)
		copy(cp, buf[:n])
		out[ino] = cp
	}
	return out, nil
}

func (c *CacheFS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	c.cacheGen.Add(1)
	err := inofs.ForwardFallocate(ctx, c.Inner, ino, off, length, mode)
	c.meta.invalidateAttr(ino)
	c.data.invalidateInode(ino)
	c.cacheGen.Add(1)
	return err
}

/* Cached File Handle */

type cachedFile struct {
	fs       *CacheFS
	ino      uint64
	inner    inofs.File
	writable bool
}

func (f *cachedFile) Ino() uint64 { return f.ino }

func (f *cachedFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return f.fs.ReadAt(ctx, f.ino, off, dst)
}

func (f *cachedFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !f.writable {
		return 0, inofs.ErrAccess
	}
	f.fs.cacheGen.Add(1)
	n, err := f.inner.WriteAt(ctx, off, data)
	f.fs.meta.invalidateAttr(f.ino)
	f.fs.data.invalidateInode(f.ino)
	f.fs.cacheGen.Add(1)
	return n, err
}

func (f *cachedFile) Flush(ctx context.Context) error {
	return f.inner.Flush(ctx)
}

func (f *cachedFile) Fsync(ctx context.Context, dataSync bool) error {
	return f.inner.Fsync(ctx, dataSync)
}

func (f *cachedFile) Release(ctx context.Context) error {
	return f.inner.Release(ctx)
}
