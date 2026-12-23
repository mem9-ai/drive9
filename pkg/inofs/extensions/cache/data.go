package cache

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Bounded LRU Block Data Cache, Optional Disk L2, and Prefetcher */

const (
	diskFreeCheckInterval = time.Second
	diskFreeCheckEveryPut = 16
	maxTrackedDiskInoGens = 65_536
)

// diskFreeRatioFn probes host free-space ratio for diskBlockCache.
// Tests may replace this hook before constructing CacheFS to simulate low disk space.
var diskFreeRatioFn = hostDiskFreeRatio

type blockKey struct {
	ino      uint64
	blockIdx int64
}

type cachedBlock struct {
	key       blockKey
	revision  int64
	data      []byte
	expiresAt time.Time
	inoElem   *list.Element
}

type inflightFetch struct {
	done chan struct{}
	data []byte
	err  error
}

type readSeqState struct {
	lastBlock int64
	streak    int
}

type dataCache struct {
	cfg Config

	mu        sync.Mutex
	blocks    map[blockKey]*list.Element
	byIno     map[uint64]map[int64]*list.Element
	inoLRU    map[uint64]*list.List
	inoBytes  map[uint64]int64
	lru       *list.List
	usedBytes int64

	inflightMu sync.Mutex
	inflight   map[blockKey]*inflightFetch

	seqMu   sync.Mutex
	readSeq map[uint64]readSeqState

	disk *diskBlockCache
}

func newDataCache(cfg Config) *dataCache {
	var disk *diskBlockCache
	if cfg.DiskCacheDir != "" && cfg.DiskCacheMaxBytes > 0 {
		d, err := openDiskBlockCache(cfg.DiskCacheDir, cfg.DiskCacheMaxBytes, cfg.DiskCacheFreeRatio)
		if err != nil {
			cfg.Logger.Warn("failed to initialize L2 disk cache, continuing memory-only",
				zap.String("dir", cfg.DiskCacheDir), zap.Error(err))
		} else {
			disk = d
		}
	}
	return &dataCache{
		cfg:      cfg,
		blocks:   make(map[blockKey]*list.Element),
		byIno:    make(map[uint64]map[int64]*list.Element),
		inoLRU:   make(map[uint64]*list.List),
		inoBytes: make(map[uint64]int64),
		lru:      list.New(),
		inflight: make(map[blockKey]*inflightFetch),
		readSeq:  make(map[uint64]readSeqState),
		disk:     disk,
	}
}

func (d *dataCache) enabled() bool {
	return d.cfg.MaxDataBytes > 0
}

func (d *dataCache) blockSize() int64 {
	return int64(d.cfg.BlockSize)
}

func (d *dataCache) exceedsMaxFileSize(blockIdx int64, fileSize int64, blockLen int) bool {
	if d.cfg.MaxFileSize <= 0 {
		return false
	}
	if fileSize > d.cfg.MaxFileSize {
		return true
	}
	observedEnd := blockIdx*d.blockSize() + int64(blockLen)
	return observedEnd > d.cfg.MaxFileSize
}

func (d *dataCache) get(ino uint64, blockIdx int64, knownRev int64, now time.Time) ([]byte, bool, bool) {
	if !d.enabled() {
		return nil, false, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	key := blockKey{ino: ino, blockIdx: blockIdx}
	elem, ok := d.blocks[key]
	if !ok {
		return nil, false, false
	}
	blk := elem.Value.(*cachedBlock)
	if !blk.expiresAt.IsZero() && now.After(blk.expiresAt) {
		d.removeElemLocked(elem)
		return nil, false, false
	}
	if knownRev > 0 && blk.revision > 0 && blk.revision != knownRev {
		// Revision mismatch: signal caller to invalidate entire inode data.
		return nil, false, true
	}
	d.lru.MoveToFront(elem)
	if il := d.inoLRU[ino]; il != nil && blk.inoElem != nil {
		il.MoveToFront(blk.inoElem)
	}
	return blk.data, true, false
}

func (d *dataCache) hasBlock(ino uint64, blockIdx int64) bool {
	if !d.enabled() {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.blocks[blockKey{ino: ino, blockIdx: blockIdx}]
	return ok
}

func (d *dataCache) put(ino uint64, blockIdx int64, revision int64, fileSize int64, data []byte, now time.Time) {
	if !d.enabled() || len(data) == 0 {
		return
	}
	d.putL1(ino, blockIdx, revision, fileSize, data, now)
	if d.disk != nil && revision > 0 {
		d.disk.put(ino, revision, blockIdx, data)
	}
}

func (d *dataCache) putL1(ino uint64, blockIdx int64, revision int64, fileSize int64, data []byte, now time.Time) {
	if !d.enabled() || len(data) == 0 || int64(len(data)) > d.cfg.MaxDataBytes {
		return
	}
	if d.exceedsMaxFileSize(blockIdx, fileSize, len(data)) {
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)

	d.mu.Lock()
	defer d.mu.Unlock()

	key := blockKey{ino: ino, blockIdx: blockIdx}
	if existing, ok := d.blocks[key]; ok {
		d.removeElemLocked(existing)
	}

	sz := int64(len(cp))
	perInodeCap := max(d.cfg.MaxDataBytes/4, d.blockSize())
	for d.usedBytes+sz > d.cfg.MaxDataBytes && d.lru.Len() > 0 {
		// Scan resistance: once L1 is full and this inode already holds at least
		// its per-inode share, evict its own oldest block before disturbing hot
		// blocks belonging to other files.
		if d.inoBytes[ino]+sz > perInodeCap {
			if il := d.inoLRU[ino]; il != nil && il.Len() > 0 {
				d.removeElemLocked(il.Back().Value.(*list.Element))
				continue
			}
		}
		d.removeElemLocked(d.lru.Back())
	}

	if d.cfg.Budget != nil {
		if err := d.cfg.Budget.Charge(membudget.ClassReadCache, sz); err != nil {
			// Shed our own LRU entries to make room, then try once more.
			d.evictLocked(sz)
			if err := d.cfg.Budget.Charge(membudget.ClassReadCache, sz); err != nil {
				return
			}
		}
	}

	var exp time.Time
	if d.cfg.DataTTL > 0 {
		exp = now.Add(d.cfg.DataTTL)
	}
	blk := &cachedBlock{
		key:       key,
		revision:  revision,
		data:      cp,
		expiresAt: exp,
	}
	elem := d.lru.PushFront(blk)
	d.blocks[key] = elem
	if d.byIno[ino] == nil {
		d.byIno[ino] = make(map[int64]*list.Element)
	}
	d.byIno[ino][blockIdx] = elem
	if d.inoLRU[ino] == nil {
		d.inoLRU[ino] = list.New()
	}
	blk.inoElem = d.inoLRU[ino].PushFront(elem)
	d.inoBytes[ino] += sz
	d.usedBytes += sz
}

func (d *dataCache) invalidateInode(ino uint64) {
	d.seqMu.Lock()
	delete(d.readSeq, ino)
	d.seqMu.Unlock()

	d.mu.Lock()
	if blkMap, ok := d.byIno[ino]; ok {
		elems := make([]*list.Element, 0, len(blkMap))
		for _, elem := range blkMap {
			elems = append(elems, elem)
		}
		for _, elem := range elems {
			d.removeElemLocked(elem)
		}
		delete(d.byIno, ino)
	}
	d.mu.Unlock()

	if d.disk != nil {
		d.disk.invalidateInode(ino)
	}
}

// resetL1 clears all in-memory data blocks and releases charged budget bytes.
// L2 disk cache remains valid because it is keyed by (ino, revision, blockIdx).
func (d *dataCache) resetL1() {
	d.seqMu.Lock()
	d.readSeq = make(map[uint64]readSeqState)
	d.seqMu.Unlock()

	d.mu.Lock()
	freed := d.usedBytes
	d.blocks = make(map[blockKey]*list.Element)
	d.byIno = make(map[uint64]map[int64]*list.Element)
	d.inoLRU = make(map[uint64]*list.List)
	d.inoBytes = make(map[uint64]int64)
	d.lru.Init()
	d.usedBytes = 0
	if freed > 0 && d.cfg.Budget != nil {
		d.cfg.Budget.Release(membudget.ClassReadCache, freed)
	}
	d.mu.Unlock()
}

// reclaim implements membudget.Reclaimer. Safe to call under Budget.acquireMu
// because it only acquires d.mu and calls Budget.Release (never Acquire/Charge).
func (d *dataCache) reclaim(target int64) int64 {
	if target <= 0 {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.evictLocked(target)
}

func (d *dataCache) evictLocked(target int64) int64 {
	var freed int64
	for freed < target && d.lru.Len() > 0 {
		back := d.lru.Back()
		if back == nil {
			break
		}
		blk := back.Value.(*cachedBlock)
		sz := int64(len(blk.data))
		d.removeElemLocked(back)
		freed += sz
	}
	return freed
}

func (d *dataCache) removeElemLocked(elem *list.Element) {
	if elem == nil {
		return
	}
	blk := elem.Value.(*cachedBlock)
	d.lru.Remove(elem)
	delete(d.blocks, blk.key)
	if m, ok := d.byIno[blk.key.ino]; ok {
		delete(m, blk.key.blockIdx)
		if len(m) == 0 {
			delete(d.byIno, blk.key.ino)
		}
	}
	if il, ok := d.inoLRU[blk.key.ino]; ok {
		if blk.inoElem != nil {
			il.Remove(blk.inoElem)
			blk.inoElem = nil
		}
		if il.Len() == 0 {
			delete(d.inoLRU, blk.key.ino)
		}
	}
	sz := int64(len(blk.data))
	if cur := d.inoBytes[blk.key.ino] - sz; cur > 0 {
		d.inoBytes[blk.key.ino] = cur
	} else {
		delete(d.inoBytes, blk.key.ino)
	}
	d.usedBytes -= sz
	if d.usedBytes < 0 {
		d.usedBytes = 0
	}
	if d.cfg.Budget != nil {
		d.cfg.Budget.Release(membudget.ClassReadCache, sz)
	}
}

func (d *dataCache) planReadahead(ino uint64, firstBlock, lastBlock int64, lastLen int64, knownSize int64) (int64, int) {
	if d.cfg.ReadaheadBlocks <= 0 || !d.enabled() {
		return 0, 0
	}
	bs := d.blockSize()
	if lastLen < bs {
		return 0, 0
	}

	d.seqMu.Lock()
	if len(d.readSeq) >= 4096 {
		if _, ok := d.readSeq[ino]; !ok {
			d.readSeq = make(map[uint64]readSeqState)
		}
	}
	st, exists := d.readSeq[ino]
	ahead := 0
	switch {
	case exists && firstBlock <= st.lastBlock+1 && lastBlock > st.lastBlock:
		st.streak++
		st.lastBlock = lastBlock
		d.readSeq[ino] = st
		ahead = min(d.cfg.ReadaheadBlocks, 1+st.streak)
	case exists && lastBlock == st.lastBlock:
		ahead = 0
	default:
		d.readSeq[ino] = readSeqState{lastBlock: lastBlock, streak: 0}
		if firstBlock == 0 {
			ahead = 1
		}
	}
	d.seqMu.Unlock()

	if ahead <= 0 {
		return 0, 0
	}
	nextBlock := lastBlock + 1
	if knownSize > 0 {
		totalBlocks := (knownSize + bs - 1) / bs
		if nextBlock >= totalBlocks {
			return 0, 0
		}
		rem := int(totalBlocks - nextBlock)
		if rem < ahead {
			ahead = rem
		}
	}
	return nextBlock, ahead
}

/* Optional L2 Disk Block Cache */

type diskBlockEntry struct {
	name string
	size int64
	elem *list.Element
}

type diskBlockCache struct {
	dir         string
	maxBytes    int64
	freeRatio   float64
	freeRatioFn func(string) (float64, bool)
	tmpSeq      atomic.Uint64

	mu               sync.Mutex
	files            map[string]*diskBlockEntry
	order            *list.List
	total            int64
	genEpoch         uint64
	inoGen           map[uint64]uint64
	putsSinceCheck   int
	lastFreeCheck    time.Time
	lastFreeRatio    float64
	lastFreeRatioOK  bool
	lastCheckedTotal int64
}

func openDiskBlockCache(dir string, maxBytes int64, freeRatio float64) (*diskBlockCache, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if freeRatio < 0 {
		freeRatio = 0
	}
	dc := &diskBlockCache{
		dir:         dir,
		maxBytes:    maxBytes,
		freeRatio:   freeRatio,
		freeRatioFn: diskFreeRatioFn,
		files:       make(map[string]*diskBlockEntry),
		order:       list.New(),
		inoGen:      make(map[uint64]uint64),
	}

	type recoveredFile struct {
		name  string
		size  int64
		mtime time.Time
	}
	var recovered []recoveredFile
	entries, err := os.ReadDir(dir)
	if err == nil {
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			if strings.Contains(name, ".tmp.") {
				_ = os.Remove(filepath.Join(dir, name))
				continue
			}
			if !strings.HasSuffix(name, ".blk") {
				continue
			}
			if info, ierr := e.Info(); ierr == nil {
				recovered = append(recovered, recoveredFile{
					name:  name,
					size:  info.Size(),
					mtime: info.ModTime(),
				})
			}
		}
	}
	sort.Slice(recovered, func(i, j int) bool {
		if recovered[i].mtime.Equal(recovered[j].mtime) {
			return recovered[i].name < recovered[j].name
		}
		return recovered[i].mtime.Before(recovered[j].mtime)
	})

	dc.mu.Lock()
	for _, item := range recovered {
		entry := &diskBlockEntry{name: item.name, size: item.size}
		entry.elem = dc.order.PushFront(entry)
		dc.files[item.name] = entry
		dc.total += item.size
	}
	dc.evictToMaxLocked()
	if dc.freeRatio > 0 && dc.freeRatioFn != nil {
		ratio, ok := dc.freeRatioFn(dc.dir)
		dc.lastFreeCheck = time.Now()
		dc.lastFreeRatio = ratio
		dc.lastFreeRatioOK = ok
		if ok && ratio < dc.freeRatio {
			dc.evictForFreeSpaceLocked()
		}
	}
	dc.lastCheckedTotal = dc.total
	dc.mu.Unlock()
	return dc, nil
}

func diskFileName(ino uint64, rev int64, blk int64) string {
	return fmt.Sprintf("b-%d-%d-%d.blk", ino, rev, blk)
}

func (dc *diskBlockCache) get(ino uint64, rev int64, blk int64) ([]byte, bool) {
	name := diskFileName(ino, rev, blk)
	data, err := os.ReadFile(filepath.Join(dc.dir, name))
	if err != nil {
		dc.mu.Lock()
		if entry, ok := dc.files[name]; ok {
			delete(dc.files, name)
			if entry.elem != nil {
				dc.order.Remove(entry.elem)
				entry.elem = nil
			}
			dc.total -= entry.size
			if dc.total < 0 {
				dc.total = 0
			}
			if dc.total < dc.lastCheckedTotal {
				dc.lastCheckedTotal = dc.total
			}
		}
		dc.mu.Unlock()
		return nil, false
	}
	dc.mu.Lock()
	if entry, ok := dc.files[name]; ok && entry.elem != nil {
		dc.order.MoveToFront(entry.elem)
	}
	dc.mu.Unlock()
	return data, true
}

func (dc *diskBlockCache) put(ino uint64, rev int64, blk int64, data []byte) {
	sz := int64(len(data))
	if sz == 0 || sz > dc.maxBytes {
		return
	}
	name := diskFileName(ino, rev, blk)
	now := time.Now()

	dc.mu.Lock()
	epoch := dc.genEpoch
	gen := dc.inoGen[ino]
	if dc.freeRatio > 0 && dc.freeRatioFn != nil {
		var prevSize int64
		if existing, ok := dc.files[name]; ok {
			prevSize = existing.size
		}
		projectedTotal := min(dc.total-prevSize+sz, dc.maxBytes)
		needCheck := dc.lastFreeCheck.IsZero() ||
			projectedTotal > dc.lastCheckedTotal ||
			dc.putsSinceCheck >= diskFreeCheckEveryPut ||
			now.Sub(dc.lastFreeCheck) >= diskFreeCheckInterval ||
			(dc.lastFreeRatioOK && dc.lastFreeRatio < dc.freeRatio)
		if needCheck {
			ratio, ok := dc.freeRatioFn(dc.dir)
			dc.lastFreeCheck = now
			dc.putsSinceCheck = 0
			dc.lastFreeRatio = ratio
			dc.lastFreeRatioOK = ok
			if ok && ratio < dc.freeRatio {
				dc.evictForFreeSpaceLocked()
				dc.lastCheckedTotal = dc.total
				dc.mu.Unlock()
				return
			}
			dc.lastCheckedTotal = projectedTotal
		} else {
			dc.putsSinceCheck++
		}
	}
	dc.mu.Unlock()

	dst := filepath.Join(dc.dir, name)
	tmp := fmt.Sprintf("%s.tmp.%d", dst, dc.tmpSeq.Add(1))
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		_ = os.Remove(tmp)
		return
	}

	dc.mu.Lock()
	defer dc.mu.Unlock()
	if dc.genEpoch != epoch || dc.inoGen[ino] != gen ||
		(dc.freeRatio > 0 && dc.lastFreeRatioOK && dc.lastFreeRatio < dc.freeRatio) {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if existing, ok := dc.files[name]; ok {
		dc.total -= existing.size
		existing.size = sz
		dc.total += sz
		dc.order.MoveToFront(existing.elem)
	} else {
		entry := &diskBlockEntry{name: name, size: sz}
		entry.elem = dc.order.PushFront(entry)
		dc.files[name] = entry
		dc.total += sz
	}
	dc.evictToMaxLocked()
}

func (dc *diskBlockCache) invalidateInode(ino uint64) {
	prefix := fmt.Sprintf("b-%d-", ino)
	dc.mu.Lock()
	if len(dc.inoGen) >= maxTrackedDiskInoGens {
		dc.genEpoch++
		clear(dc.inoGen)
	}
	dc.inoGen[ino]++
	var remove []string
	for name, entry := range dc.files {
		if strings.HasPrefix(name, prefix) {
			remove = append(remove, name)
			if entry.elem != nil {
				dc.order.Remove(entry.elem)
				entry.elem = nil
			}
			dc.total -= entry.size
			delete(dc.files, name)
		}
	}
	if dc.total < 0 {
		dc.total = 0
	}
	if dc.total < dc.lastCheckedTotal {
		dc.lastCheckedTotal = dc.total
	}
	dc.mu.Unlock()

	for _, name := range remove {
		_ = os.Remove(filepath.Join(dc.dir, name))
	}
}

func (dc *diskBlockCache) evictToMaxLocked() {
	for dc.total > dc.maxBytes && dc.order.Len() > 0 {
		back := dc.order.Back()
		if back == nil {
			break
		}
		dc.removeEntryLocked(back.Value.(*diskBlockEntry))
	}
}

func (dc *diskBlockCache) evictForFreeSpaceLocked() {
	for dc.order.Len() > 0 {
		back := dc.order.Back()
		if back == nil {
			break
		}
		dc.removeEntryLocked(back.Value.(*diskBlockEntry))
		ratio, ok := dc.freeRatioFn(dc.dir)
		dc.lastFreeRatio = ratio
		dc.lastFreeRatioOK = ok
		dc.lastFreeCheck = time.Now()
		if !ok || ratio >= dc.freeRatio {
			break
		}
	}
}

func (dc *diskBlockCache) removeEntryLocked(entry *diskBlockEntry) {
	if entry == nil {
		return
	}
	delete(dc.files, entry.name)
	if entry.elem != nil {
		dc.order.Remove(entry.elem)
		entry.elem = nil
	}
	dc.total -= entry.size
	if dc.total < 0 {
		dc.total = 0
	}
	_ = os.Remove(filepath.Join(dc.dir, entry.name))
}

/* Fetch With Singleflight and Generation Fencing */

func (c *CacheFS) fetchBlock(ctx context.Context, ino uint64, blockIdx int64, recordPerf bool) ([]byte, error) {
	now := time.Now()
	var knownRev int64
	var knownSize int64
	if attr, ok := c.meta.getAttr(ino, now); ok {
		knownRev = attr.Revision
		knownSize = attr.Size
	}

	data, hit, stale := c.data.get(ino, blockIdx, knownRev, now)
	if stale {
		c.data.invalidateInode(ino)
	} else if hit {
		if recordPerf {
			c.recordCacheHit("read", true)
		}
		return data, nil
	}

	if recordPerf {
		c.recordCacheHit("read", false)
	}

	return c.fetchBlockUncached(ctx, ino, blockIdx, knownRev, knownSize)
}

func (c *CacheFS) fetchBlockUncached(ctx context.Context, ino uint64, blockIdx int64, knownRev int64, knownSize int64) ([]byte, error) {
	key := blockKey{ino: ino, blockIdx: blockIdx}
	c.data.inflightMu.Lock()
	if existing, ok := c.data.inflight[key]; ok {
		c.data.inflightMu.Unlock()
		select {
		case <-existing.done:
			return existing.data, existing.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	flight := &inflightFetch{done: make(chan struct{})}
	c.data.inflight[key] = flight
	c.data.inflightMu.Unlock()

	defer func() {
		c.data.inflightMu.Lock()
		delete(c.data.inflight, key)
		c.data.inflightMu.Unlock()
		close(flight.done)
	}()

	// Re-check L1 after claiming singleflight leadership in case a sibling
	// populated the block just before we acquired inflightMu.
	if data, hit, stale := c.data.get(ino, blockIdx, knownRev, time.Now()); hit {
		flight.data = data
		return data, nil
	} else if stale {
		c.data.invalidateInode(ino)
	}

	startGen := c.cacheGen.Load()

	// Check L2 disk cache if revision is known.
	if knownRev > 0 && c.data.disk != nil {
		if diskData, ok := c.data.disk.get(ino, knownRev, blockIdx); ok {
			if c.cacheGen.Load() == startGen {
				c.data.putL1(ino, blockIdx, knownRev, knownSize, diskData, time.Now())
			}
			flight.data = diskData
			return diskData, nil
		}
	}

	bs := c.data.blockSize()
	buf := make([]byte, bs)
	n, err := c.Inner.ReadAt(ctx, ino, blockIdx*bs, buf)
	if err != nil {
		flight.err = err
		return nil, err
	}
	res := buf[:n]

	rev := knownRev
	size := knownSize
	if attr, ok := c.meta.getAttr(ino, time.Now()); ok {
		if attr.Revision > 0 {
			rev = attr.Revision
		}
		if attr.Size > 0 {
			size = attr.Size
		}
	}
	if n > 0 && c.cacheGen.Load() == startGen {
		c.data.put(ino, blockIdx, rev, size, res, time.Now())
	}
	flight.data = res
	return res, nil
}

func (c *CacheFS) maybeSpawnReadahead(ino uint64, firstBlock, lastBlock int64, lastLen int64) {
	var knownSize int64
	if attr, ok := c.meta.getAttr(ino, time.Now()); ok {
		knownSize = attr.Size
	}
	startBlock, count := c.data.planReadahead(ino, firstBlock, lastBlock, lastLen, knownSize)
	if count <= 0 {
		return
	}

	blocks := make([]int64, 0, count)
	for i := range count {
		blk := startBlock + int64(i)
		if !c.data.hasBlock(ino, blk) {
			blocks = append(blocks, blk)
		}
	}
	if len(blocks) == 0 {
		return
	}

	c.spawnBG(func(ctx context.Context) {
		bs := c.data.blockSize()
		for _, blk := range blocks {
			if ctx.Err() != nil {
				return
			}
			if c.cfg.Budget != nil && !c.cfg.Budget.CanFit(bs) {
				return
			}
			data, err := c.fetchBlock(ctx, ino, blk, false)
			if err != nil || int64(len(data)) < bs {
				return
			}
		}
	})
}

func (c *CacheFS) maybeSpawnReadDirPrefetch(entries []inofs.DirEntry, startGen uint64) {
	if !*c.cfg.PrefetchOnReadDir || !c.data.enabled() || c.cfg.PrefetchMaxFiles <= 0 {
		return
	}
	br, ok := inofs.As[inofs.BatchReader](c.Inner)
	if !ok {
		return
	}

	maxFile := c.cfg.PrefetchMaxFileBytes
	if bs := c.data.blockSize(); bs < maxFile {
		maxFile = bs
	}
	if c.cfg.MaxFileSize > 0 && c.cfg.MaxFileSize < maxFile {
		maxFile = c.cfg.MaxFileSize
	}
	if c.cfg.PrefetchMaxBytes > 0 && c.cfg.PrefetchMaxBytes < maxFile {
		maxFile = c.cfg.PrefetchMaxBytes
	}

	var inos []uint64
	var totalBytes int64
	for _, entry := range entries {
		if len(inos) >= c.cfg.PrefetchMaxFiles {
			break
		}
		if entry.Attr == nil || entry.Attr.Kind != inofs.KindRegular {
			continue
		}
		sz := entry.Attr.Size
		if sz <= 0 || sz > maxFile || c.data.hasBlock(entry.Ino, 0) {
			continue
		}
		if c.cfg.PrefetchMaxBytes > 0 && totalBytes+sz > c.cfg.PrefetchMaxBytes {
			break
		}
		totalBytes += sz
		inos = append(inos, entry.Ino)
	}
	if len(inos) == 0 {
		return
	}

	c.spawnBG(func(ctx context.Context) {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if c.cacheGen.Load() != startGen {
			return
		}
		payloads, err := br.BatchRead(pctx, inos)
		if err != nil && !errors.Is(err, context.Canceled) {
			return
		}
		if c.cacheGen.Load() != startGen {
			return
		}
		now := time.Now()
		for _, ino := range inos {
			if c.cacheGen.Load() != startGen {
				return
			}
			raw, ok := payloads[ino]
			if !ok || len(raw) == 0 {
				continue
			}
			var rev int64
			var sz int64
			if attr, ok := c.meta.getAttr(ino, now); ok {
				rev = attr.Revision
				sz = attr.Size
			}
			c.data.put(ino, 0, rev, sz, raw, now)
		}
	})
}
