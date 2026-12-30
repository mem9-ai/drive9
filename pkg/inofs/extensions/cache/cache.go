package cache

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Inode-Keyed Caching Filesystem Middleware */

const (
	maxTrackedExtInvGens = 65_536
	maxRecentDirRenames  = 256
	cacheDirCursorPrefix = "cache-idx:"
)

type activeDirRename struct {
	srcIno uint64
	done   chan struct{}
}

type completedDirRename struct {
	seq    uint64
	srcIno uint64
}

// FS wraps an inofs.Filesystem with generation-fenced metadata, dentry,
// directory, and LRU data block caches invalidated strictly by inode events.
type FS struct {
	inofs.BaseFS

	cfg            Config
	meta           *metaCache
	data           *dataCache
	pinner         inofs.InodePinner
	reclaimerToken membudget.ReclaimerToken

	cacheGen atomic.Uint64

	dirRenameMu          sync.Mutex
	dirRenameNextID      uint64
	dirRenameSeq         uint64
	dirRenameEvictedSeq  uint64
	dirParentEpoch       uint64
	dirRenameActive      map[uint64]activeDirRename
	dirRenameRecent      []completedDirRename
	dirParent            map[uint64]uint64
	dirRenameWaitTimeout time.Duration

	inoMutMu       sync.Mutex
	inoExtGen      map[uint64]uint64
	inoActiveWrite map[uint64]int
	inoWriteSeq    map[uint64]uint64
	extResetGen    atomic.Uint64

	bgMu            sync.Mutex
	bgStopped       bool
	bgNextID        uint64
	bgCancels       map[uint64]context.CancelFunc
	bgWG            sync.WaitGroup
	bgSem           chan struct{}
	readaheadSem    chan struct{}
	dirPrefetch     *lookupDirPrefetcher
	seedPrefetchGen atomic.Uint64

	unsubMu sync.Mutex
	unsub   func()
}

var (
	_ inofs.Filesystem   = (*FS)(nil)
	_ inofs.BatchCreator = (*FS)(nil)
	_ inofs.BatchWriter  = (*FS)(nil)
	_ inofs.BatchReader  = (*FS)(nil)
	_ inofs.FallocateFS  = (*FS)(nil)
	_ inofs.DirStreamFS  = (*FS)(nil)
	_ inofs.LseekFS      = (*FS)(nil)
	_ inofs.CopyRangeFS  = (*FS)(nil)
)

// New builds an FS wrapping inner with the provided configuration.
func New(inner inofs.Filesystem, cfg Config) *FS {
	cfg = cfg.withDefaults()
	resolver, _ := inofs.As[inofs.NodeIDResolver](inner)
	pinner, _ := inofs.As[inofs.InodePinner](inner)
	c := &FS{
		BaseFS:               inofs.BaseFS{Inner: inner},
		cfg:                  cfg,
		meta:                 newMetaCache(cfg),
		data:                 newDataCache(cfg, resolver),
		pinner:               pinner,
		dirRenameActive:      make(map[uint64]activeDirRename),
		dirParent:            make(map[uint64]uint64),
		dirRenameWaitTimeout: 5 * time.Second,
		inoExtGen:            make(map[uint64]uint64),
		inoActiveWrite:       make(map[uint64]int),
		inoWriteSeq:          make(map[uint64]uint64),
		bgCancels:            make(map[uint64]context.CancelFunc),
		bgSem:                make(chan struct{}, 8),
		readaheadSem:         make(chan struct{}, max(4, cfg.ParallelReadConcurrency*2)),
		dirPrefetch:          newLookupDirPrefetcher(),
	}
	if cfg.PreparePublishedPage != nil {
		c.meta.resolver = resolver
		c.meta.data = c.data
	}
	if cfg.PublishedBatchRead != nil && cfg.PublishedSnapshot != nil && cfg.DemandSlots != nil && c.data.enabled() {
		c.data.published = &publishedIndex{byIno: make(map[uint64]*publishedHint), byID: make(map[string]uint64), flights: make(map[inflightKey]*publishedFlight)}
	}
	c.cacheGen.Store(1)
	c.extResetGen.Store(1)

	if cfg.Budget != nil {
		c.reclaimerToken = cfg.Budget.RegisterReclaimer(membudget.ClassReadCache, c.data.reclaim)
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

func (c *FS) recordCacheHit(kind string, hit bool) {
	if c.cfg.Perf != nil {
		c.cfg.Perf.RecordCacheHit(kind, hit)
	}
}

func (c *FS) spawnBG(fn func(context.Context)) {
	_ = c.spawnBGWithSem(c.bgSem, fn)
}

func (c *FS) spawnBGWithSem(sem chan struct{}, fn func(context.Context)) bool {
	c.bgMu.Lock()
	defer c.bgMu.Unlock()
	return c.spawnBGLocked(sem, fn, nil)
}

// Callers that also register flight ownership serialize admission with Stop.
func (c *FS) spawnBGLocked(sem chan struct{}, fn func(context.Context), finish func()) bool {
	if c.bgStopped {
		return false
	}
	select {
	case sem <- struct{}{}:
	default:
		return false
	}
	bgCtx, cancel := context.WithCancel(context.Background())
	c.bgNextID++
	id := c.bgNextID
	if c.bgCancels == nil {
		c.bgCancels = make(map[uint64]context.CancelFunc)
	}
	c.bgCancels[id] = cancel
	c.bgWG.Add(1)

	go func() {
		defer func() {
			cancel()
			c.bgMu.Lock()
			delete(c.bgCancels, id)
			c.bgMu.Unlock()
			<-sem
			if finish != nil {
				finish()
			}
			c.bgWG.Done()
		}()
		fn(bgCtx)
	}()
	return true
}

type inodeWriteToken struct {
	extGen     uint64
	resetGen   uint64
	seq        uint64
	overlapped bool
}

func (c *FS) bumpInodeExtGen(ino uint64) {
	if ino == 0 {
		return
	}
	c.inoMutMu.Lock()
	if len(c.inoExtGen) >= maxTrackedExtInvGens {
		c.extResetGen.Add(1)
		clear(c.inoExtGen)
	}
	c.inoExtGen[ino]++
	c.inoMutMu.Unlock()
}

func (c *FS) bumpResetGen() {
	c.inoMutMu.Lock()
	c.extResetGen.Add(1)
	c.inoMutMu.Unlock()
}

func (c *FS) beginInodeWrite(ino uint64) inodeWriteToken {
	c.inoMutMu.Lock()
	defer c.inoMutMu.Unlock()
	if len(c.inoWriteSeq) >= maxTrackedExtInvGens && len(c.inoActiveWrite) == 0 {
		c.extResetGen.Add(1)
		clear(c.inoWriteSeq)
	}
	c.inoWriteSeq[ino]++
	seq := c.inoWriteSeq[ino]
	c.inoActiveWrite[ino]++
	return inodeWriteToken{
		extGen:     c.inoExtGen[ino],
		resetGen:   c.extResetGen.Load(),
		seq:        seq,
		overlapped: c.inoActiveWrite[ino] > 1,
	}
}

func (c *FS) endInodeWriteError(ino uint64) {
	c.inoMutMu.Lock()
	if c.inoActiveWrite[ino] > 1 {
		c.inoActiveWrite[ino]--
	} else {
		delete(c.inoActiveWrite, ino)
	}
	if len(c.inoExtGen) >= maxTrackedExtInvGens {
		c.extResetGen.Add(1)
		clear(c.inoExtGen)
	}
	c.inoExtGen[ino]++
	c.inoMutMu.Unlock()
}

func (c *FS) isInodeClean(ino uint64, tok inodeWriteToken) bool {
	c.inoMutMu.Lock()
	clean := c.inoExtGen[ino] == tok.extGen && c.extResetGen.Load() == tok.resetGen
	c.inoMutMu.Unlock()
	return clean
}

func (c *FS) commitWriteThrough(
	ino uint64,
	tok inodeWriteToken,
	prevAttr inofs.Attr,
	hasPrevAttr bool,
	attr inofs.Attr,
	segments []inofs.WriteSegment,
) {
	now := time.Now()
	var normalized []inofs.WriteSegment
	var touched []touchedBlock
	if attr.Revision > 0 && attr.Size > 0 && len(segments) > 0 {
		normalized = normalizeWriteSegments(segments, attr.Size)
		touched = buildTouchedBlocks(normalized, attr.Size, c.data.blockSize())
	}

	var l2Writes []l2BlockWrite
	var invalidateL2 bool
	var concurrentExt bool

	c.inoMutMu.Lock()
	if c.inoActiveWrite[ino] > 1 {
		c.inoActiveWrite[ino]--
	} else {
		delete(c.inoActiveWrite, ino)
	}
	concurrentLocal := tok.overlapped || c.inoWriteSeq[ino] != tok.seq || c.inoActiveWrite[ino] > 0
	concurrentExt = c.inoExtGen[ino] != tok.extGen || c.extResetGen.Load() != tok.resetGen

	switch {
	case concurrentExt:
		c.meta.invalidateAttr(ino)
		c.data.invalidateInodeL1(ino)
		invalidateL2 = true
	case attr.Revision <= 0:
		c.data.invalidateInodeL1(ino)
		invalidateL2 = true
		c.meta.putAttrIfNewer(attr, now)
	default:
		if curAttr, ok := c.meta.getAttr(ino, now); ok && curAttr.Revision > attr.Revision {
			c.inoMutMu.Unlock()
			return
		}
		prevRev := int64(0)
		if hasPrevAttr {
			prevRev = prevAttr.Revision
		}
		if len(normalized) == 0 && hasPrevAttr && prevAttr.Size == attr.Size && prevRev == attr.Revision && !concurrentLocal {
			c.meta.putAttrIfNewer(attr, now)
		} else {
			hasSizeChange := !hasPrevAttr || prevAttr.Size != attr.Size
			// Require strictly contiguous revision advancement (prevRev+1) before
			// reusing untouched cached blocks or patching partial blocks: a CAS
			// retry after a concurrent client's mutation jumps by >=2 revisions,
			// so stale prevRev bytes must never be merged with our partial write.
			contiguous := prevRev > 0 && attr.Revision == prevRev+1 && !concurrentLocal && (len(normalized) > 0 || hasSizeChange)
			l2Writes, invalidateL2 = c.data.applyWriteThroughL1(
				ino, prevRev, attr.Revision, attr.Size, normalized, touched, contiguous, now,
			)
			c.meta.putAttrIfNewer(attr, now)
		}
	}
	c.inoMutMu.Unlock()

	if invalidateL2 {
		c.data.invalidateInodeL2(ino)
	}
	if len(l2Writes) > 0 {
		defer func() {
			for _, w := range l2Writes {
				w.buf.Release()
			}
		}()
		if !concurrentExt && c.data.disk != nil && attr.Revision > 0 {
			if diskKey, ok := c.data.disk.resolveKey(ino); ok {
				for _, w := range l2Writes {
					if !c.isInodeClean(ino, tok) {
						break
					}
					c.data.disk.put(ino, diskKey, attr.Revision, w.blockIdx, w.buf.Bytes())
				}
			}
		}
	}
}

func (c *FS) onEvent(ev inofs.CacheEvent) {
	c.cacheGen.Add(1)
	switch ev.Kind {
	case inofs.EventAttrChanged:
		if ev.Ino != 0 {
			c.bumpInodeExtGen(ev.Ino)
			c.meta.invalidateAttr(ev.Ino)
			c.data.bumpInodeReadGen(ev.Ino)
			c.deleteDirParent(ev.Ino)
		}
	case inofs.EventDataChanged:
		if ev.Ino != 0 {
			c.bumpInodeExtGen(ev.Ino)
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
			c.bumpInodeExtGen(ev.Ino)
			c.meta.invalidateAttr(ev.Ino)
		}
		c.resetDirParents()
	case inofs.EventDirChanged:
		dirIno := ev.ParentIno
		if dirIno == 0 {
			dirIno = ev.Ino
		}
		if dirIno != 0 {
			c.meta.invalidateAttr(dirIno)
			c.meta.invalidateDir(dirIno)
		}
		c.resetDirParents()
	case inofs.EventInodeRemoved:
		if ev.ParentIno != 0 {
			if ev.Name != "" {
				c.meta.invalidateDentry(ev.ParentIno, ev.Name)
			}
			c.meta.invalidateDirListingOnly(ev.ParentIno)
			c.meta.invalidateAttr(ev.ParentIno)
		}
		if ev.Ino != 0 {
			c.bumpInodeExtGen(ev.Ino)
			c.meta.invalidateAttr(ev.Ino)
			c.meta.invalidateDir(ev.Ino)
			c.data.invalidateInode(ev.Ino)
		}
		c.resetDirParents()
	case inofs.EventResetAll:
		c.bumpResetGen()
		c.meta.resetAll()
		c.data.resetL1()
		c.resetDirParents()
		if c.dirPrefetch != nil {
			c.dirPrefetch.reset()
		}
	}
	c.cacheGen.Add(1)
}

func (c *FS) putAttrIfNewer(attr inofs.Attr, now time.Time) {
	if c.meta.putAttrIfNewer(attr, now) {
		c.data.invalidateInode(attr.Ino)
	}
}

/* Core Filesystem Operations */

func (c *FS) tryAcquireLookupPin(ctx context.Context, ino uint64) bool {
	receipt := inofs.LookupPinFrom(ctx)
	if receipt == nil || ino <= inofs.RootIno || c.pinner == nil {
		return true
	}
	if tp, ok := c.pinner.(inofs.TryInodePinner); ok {
		if !tp.TryPinIno(ino) {
			return false
		}
		receipt.RecordPinned(ino)
		return true
	}
	c.pinner.PinIno(ino)
	receipt.RecordPinned(ino)
	return true
}

func (c *FS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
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
			if c.tryAcquireLookupPin(ctx, attr.Ino) {
				return attr, nil
			}
			c.meta.invalidateDentry(parent, name)
			c.meta.invalidateAttr(childIno)
			c.meta.invalidateDirListingOnly(parent)
			break
		}
		if !c.tryAcquireLookupPin(ctx, childIno) {
			c.meta.invalidateDentry(parent, name)
			c.meta.invalidateAttr(childIno)
			c.meta.invalidateDirListingOnly(parent)
			break
		}
		attr, err := c.GetAttr(ctx, childIno)
		if err == nil {
			return attr, nil
		}
		if receipt := inofs.LookupPinFrom(ctx); receipt != nil && childIno > inofs.RootIno && c.pinner != nil {
			if receipt.Take(childIno) {
				c.pinner.UnpinIno(childIno)
			}
		}
		if !errors.Is(err, inofs.ErrNotFound) && !errors.Is(err, inofs.ErrStale) {
			return inofs.Attr{}, err
		}
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateAttr(childIno)
		c.meta.invalidateDirListingOnly(parent)
	}

	startGen := c.cacheGen.Load()
	parentSeq, parentBusy := c.snapshotDirParentGen()
	attr, err := c.Inner.Lookup(ctx, parent, name)
	if err != nil {
		if errors.Is(err, inofs.ErrNotFound) {
			if c.cacheGen.Load() == startGen {
				c.meta.putDentryNegative(parent, name, time.Now())
			}
			c.noteLookupMiss(parent, name)
		}
		return inofs.Attr{}, err
	}
	if c.cacheGen.Load() == startGen {
		ts := time.Now()
		c.meta.putDentryPositive(parent, name, attr.Ino, ts)
		c.putAttrIfNewer(attr, ts)
		if attr.Kind == inofs.KindDir && name != "." && name != ".." {
			c.recordDirParentIfUnchanged(attr.Ino, parent, parentSeq, parentBusy)
		}
	}
	c.noteLookupMiss(parent, name)
	return attr, nil
}

// SeedMountRoot runs before Start. A truncated page can warm attributes and
// dentries but must never answer a complete directory listing.
func (c *FS) SeedMountRoot(root inofs.Attr, page inofs.DirPage, start time.Time) {
	c.putAttrIfNewer(root, start)
	seq, busy := c.snapshotDirParentGen()
	if page.NextCursor == "" {
		c.meta.putDir(root.Ino, page.Entries, start)
		c.seedPrefetchGen.Store(c.cacheGen.Load())
	} else {
		c.meta.warmDirEntries(root.Ino, page.Entries, start)
	}
	c.recordDirChildrenParentsIfUnchanged(root.Ino, page.Entries, seq, busy)
}

// A seed bypasses the usual directory miss. Preserve the first listing's
// optional data prefetch, without starting any work during construction.
func (c *FS) prefetchSeed(ino uint64, entries []inofs.DirEntry) {
	if ino == inofs.RootIno && c.seedPrefetchGen.Load() != 0 {
		if gen := c.seedPrefetchGen.Swap(0); gen != 0 && gen == c.cacheGen.Load() {
			c.maybeSpawnReadDirPrefetch(entries, gen)
		}
	}
}

// SeedPublishedRoot populates the ordinary attribute cache during target startup.
// Time spent probing and installing the binding counts against the original TTL.
func (c *FS) SeedPublishedRoot(root inofs.Attr, probeStart time.Time) {
	if root.Ino == inofs.RootIno && root.Kind == inofs.KindDir {
		c.putAttrIfNewer(root, probeStart)
	}
}

func (c *FS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	bypass := inofs.BypassCacheFrom(ctx)
	if !bypass {
		now := time.Now()
		if attr, ok := c.meta.getAttr(ino, now); ok {
			return attr, nil
		}
	}
	startGen := c.cacheGen.Load()
	attr, err := c.Inner.GetAttr(ctx, ino)
	if err != nil {
		if bypass && errors.Is(err, inofs.ErrNotFound) {
			c.meta.invalidateAttr(ino)
		}
		return inofs.Attr{}, err
	}
	if c.cacheGen.Load() == startGen {
		c.putAttrIfNewer(attr, time.Now())
	}
	if c.meta.stalePublishedAttr(attr) {
		return inofs.Attr{}, inofs.ErrAgain
	}
	return attr, nil
}

func (c *FS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	c.meta.bumpInoAttrMut(ino)
	if req.Size == nil {
		attr, err := c.Inner.SetAttr(ctx, ino, req)
		if err != nil {
			c.meta.invalidateAttr(ino)
			c.cacheGen.Add(1)
			return inofs.Attr{}, err
		}
		c.meta.bumpInoAttrMut(ino)
		c.putAttrIfNewer(attr, time.Now())
		c.cacheGen.Add(1)
		return attr, nil
	}

	prevAttr, hasPrevAttr := c.meta.getAttr(ino, time.Now())
	tok := c.beginInodeWrite(ino)
	attr, err := c.Inner.SetAttr(ctx, ino, req)
	if err != nil {
		c.endInodeWriteError(ino)
		c.meta.invalidateAttr(ino)
		c.data.invalidateInode(ino)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	c.meta.bumpInoAttrMut(ino)
	c.commitWriteThrough(ino, tok, prevAttr, hasPrevAttr, attr, nil)
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *FS) snapshotDirParentGen() (uint64, bool) {
	c.dirRenameMu.Lock()
	epoch := c.dirParentEpoch
	busy := len(c.dirRenameActive) > 0
	c.dirRenameMu.Unlock()
	return epoch, busy
}

type renameFenceEntry struct {
	id     uint64
	srcIno uint64
	done   chan struct{}
}

type renameFence struct {
	fs              *FS
	ownActive       int
	identitiesValid bool
	snapIntervened  bool
	postRegEpoch    uint64
	entries         []renameFenceEntry
}

func (f *renameFence) finish() {
	if f == nil || len(f.entries) == 0 {
		return
	}
	c := f.fs
	c.dirRenameMu.Lock()
	c.dirRenameSeq++
	c.dirParentEpoch++
	endSeq := c.dirRenameSeq
	for _, e := range f.entries {
		delete(c.dirRenameActive, e.id)
		c.dirRenameRecent = append(c.dirRenameRecent, completedDirRename{seq: endSeq, srcIno: e.srcIno})
	}
	if len(c.dirRenameRecent) > maxRecentDirRenames {
		drop := len(c.dirRenameRecent) - maxRecentDirRenames
		c.dirRenameEvictedSeq = c.dirRenameRecent[drop-1].seq
		c.dirRenameRecent = append(c.dirRenameRecent[:0], c.dirRenameRecent[drop:]...)
	}
	c.dirRenameMu.Unlock()
	for _, e := range f.entries {
		close(e.done)
	}
}

// beginRenameFence validates that dirParentEpoch did not advance between
// capturing cached src/dst identities and registering active dir-rename fences.
// When an intervening event or rename invalidated the pre-read identities, it
// conservatively registers a wildcard fence (srcIno=0) regardless of the stale
// kind check and marks identitiesValid=false so applyRenameDirParents will not
// publish parent links from stale identities.
func (c *FS) beginRenameFence(
	preEpoch, preCacheGen uint64,
	hasSrc, isPotentialDir bool, srcIno uint64,
	exchange, hasDst, isPotentialDstDir bool, dstIno uint64,
) *renameFence {
	c.dirRenameMu.Lock()
	defer c.dirRenameMu.Unlock()
	identitiesValid := c.dirParentEpoch == preEpoch && c.cacheGen.Load() == preCacheGen
	hadOtherActive := len(c.dirRenameActive) > 0
	var entries []renameFenceEntry
	addActive := func(ino uint64) {
		done := make(chan struct{})
		c.dirRenameSeq++
		c.dirParentEpoch++
		c.dirRenameNextID++
		id := c.dirRenameNextID
		if c.dirRenameActive == nil {
			c.dirRenameActive = make(map[uint64]activeDirRename)
		}
		c.dirRenameActive[id] = activeDirRename{srcIno: ino, done: done}
		entries = append(entries, renameFenceEntry{id: id, srcIno: ino, done: done})
	}
	if !identitiesValid {
		addActive(0)
	} else {
		if isPotentialDir {
			var renameSrcIno uint64
			if hasSrc {
				renameSrcIno = srcIno
			}
			addActive(renameSrcIno)
		}
		if exchange && isPotentialDstDir {
			var renameDstIno uint64
			if hasDst {
				renameDstIno = dstIno
			}
			addActive(renameDstIno)
		}
	}
	return &renameFence{
		fs:              c,
		ownActive:       len(entries),
		identitiesValid: identitiesValid,
		snapIntervened:  !identitiesValid || hadOtherActive,
		postRegEpoch:    c.dirParentEpoch,
		entries:         entries,
	}
}

func (c *FS) applyRenameDirParents(
	oldParent, newParent uint64,
	hasSrc, isPotentialDir bool, srcIno uint64,
	hasDst, isPotentialDstDir bool, dstIno uint64,
	hasInvSrc bool, invSrcIno uint64,
	hasInvDst bool, invDstIno uint64,
	exchange bool,
	fence *renameFence,
) {
	c.dirRenameMu.Lock()
	defer c.dirRenameMu.Unlock()
	if !fence.identitiesValid {
		// Cached src/dst identities raced with an intervening namespace mutation;
		// never publish links from stale identities and drop cached ancestry.
		c.dirParentEpoch++
		clear(c.dirParent)
		return
	}
	clean := !fence.snapIntervened && c.dirParentEpoch == fence.postRegEpoch && len(c.dirRenameActive) == fence.ownActive
	if isPotentialDir {
		if hasSrc {
			if clean && srcIno != 0 && srcIno != inofs.RootIno && newParent != 0 && srcIno != newParent {
				if c.dirParent == nil {
					c.dirParent = make(map[uint64]uint64)
				} else if len(c.dirParent) >= maxTrackedExtInvGens {
					clear(c.dirParent)
				}
				c.dirParent[srcIno] = newParent
			} else if srcIno != 0 && srcIno != inofs.RootIno {
				// Another rename or remote event intervened: drop any cached parent edge
				// so future listings fall back to conservative fencing instead of a stale chain.
				delete(c.dirParent, srcIno)
				c.dirParentEpoch++
			}
		} else {
			// Source identity was cold or expired: never publish a link for an
			// expired entry, drop any stale link for invSrcIno, and drop cached
			// parent links under oldParent when moving across parents.
			if hasInvSrc && invSrcIno != 0 && invSrcIno != inofs.RootIno {
				delete(c.dirParent, invSrcIno)
				c.dirParentEpoch++
			}
			if oldParent != newParent && oldParent != 0 {
				c.dirParentEpoch++
				for child, p := range c.dirParent {
					if p == oldParent {
						delete(c.dirParent, child)
					}
				}
			}
		}
	}
	if exchange {
		if isPotentialDstDir {
			if hasDst {
				if clean && dstIno != 0 && dstIno != inofs.RootIno && oldParent != 0 && dstIno != oldParent {
					if c.dirParent == nil {
						c.dirParent = make(map[uint64]uint64)
					} else if len(c.dirParent) >= maxTrackedExtInvGens {
						clear(c.dirParent)
					}
					c.dirParent[dstIno] = oldParent
				} else if dstIno != 0 && dstIno != inofs.RootIno {
					delete(c.dirParent, dstIno)
					c.dirParentEpoch++
				}
			} else {
				if hasInvDst && invDstIno != 0 && invDstIno != inofs.RootIno {
					delete(c.dirParent, invDstIno)
					c.dirParentEpoch++
				}
				if oldParent != newParent && newParent != 0 {
					c.dirParentEpoch++
					for child, p := range c.dirParent {
						if p == newParent {
							delete(c.dirParent, child)
						}
					}
				}
			}
		}
	} else {
		if hasDst && (!hasSrc || dstIno != srcIno) && dstIno != 0 && dstIno != inofs.RootIno {
			delete(c.dirParent, dstIno)
			c.dirParentEpoch++
		}
		if hasInvDst && (!hasSrc || invDstIno != srcIno) && invDstIno != 0 && invDstIno != inofs.RootIno {
			delete(c.dirParent, invDstIno)
			c.dirParentEpoch++
		}
	}
}

func (c *FS) recordDirParentIfUnchanged(childIno, parentIno, snapEpoch uint64, snapBusy bool) {
	if snapBusy || childIno == 0 || childIno == inofs.RootIno || parentIno == 0 || childIno == parentIno {
		return
	}
	c.dirRenameMu.Lock()
	if c.dirParentEpoch == snapEpoch && len(c.dirRenameActive) == 0 {
		if c.dirParent == nil {
			c.dirParent = make(map[uint64]uint64)
		} else if len(c.dirParent) >= maxTrackedExtInvGens {
			clear(c.dirParent)
		}
		c.dirParent[childIno] = parentIno
	}
	c.dirRenameMu.Unlock()
}

func (c *FS) recordDirChildrenParentsIfUnchanged(parentIno uint64, entries []inofs.DirEntry, snapEpoch uint64, snapBusy bool) {
	if snapBusy || parentIno == 0 || len(entries) == 0 {
		return
	}
	hasDir := false
	for i := range entries {
		e := entries[i]
		if e.Kind == inofs.KindDir && e.Name != "." && e.Name != ".." && e.Ino != 0 && e.Ino != inofs.RootIno && e.Ino != parentIno {
			hasDir = true
			break
		}
	}
	if !hasDir {
		return
	}
	c.dirRenameMu.Lock()
	if c.dirParentEpoch == snapEpoch && len(c.dirRenameActive) == 0 {
		if c.dirParent == nil {
			c.dirParent = make(map[uint64]uint64)
		} else if len(c.dirParent) >= maxTrackedExtInvGens {
			clear(c.dirParent)
		}
		for i := range entries {
			e := entries[i]
			if e.Kind == inofs.KindDir && e.Name != "." && e.Name != ".." && e.Ino != 0 && e.Ino != inofs.RootIno && e.Ino != parentIno {
				c.dirParent[e.Ino] = parentIno
			}
		}
	}
	c.dirRenameMu.Unlock()
}

func (c *FS) deleteDirParent(dirIno uint64) {
	if dirIno == 0 || dirIno == inofs.RootIno {
		return
	}
	c.dirRenameMu.Lock()
	c.dirParentEpoch++
	delete(c.dirParent, dirIno)
	c.dirRenameMu.Unlock()
}

func (c *FS) resetDirParents() {
	c.dirRenameMu.Lock()
	c.dirParentEpoch++
	clear(c.dirParent)
	c.dirRenameMu.Unlock()
}

// canDirRenameAffectLocked reports whether renaming srcIno (0 if unknown) could
// change the path of dirIno (either dirIno itself or any ancestor of dirIno).
// Unrelated sibling subtrees whose ancestor chain reaches RootIno without
// crossing srcIno return false; unknown ancestry conservatively returns true.
func (c *FS) canDirRenameAffectLocked(dirIno, srcIno uint64) bool {
	if dirIno == inofs.RootIno {
		return false
	}
	if srcIno == 0 {
		return true
	}
	cur := dirIno
	for range 128 {
		if cur == srcIno {
			return true
		}
		if cur == inofs.RootIno {
			return false
		}
		parent, ok := c.dirParent[cur]
		if !ok || parent == 0 || parent == cur {
			return true
		}
		cur = parent
	}
	return true
}

func (c *FS) snapshotDirRenameFor(dirIno uint64) (uint64, []chan struct{}) {
	c.dirRenameMu.Lock()
	seq := c.dirRenameSeq
	var affecting []chan struct{}
	for _, a := range c.dirRenameActive {
		if c.canDirRenameAffectLocked(dirIno, a.srcIno) {
			affecting = append(affecting, a.done)
		}
	}
	c.dirRenameMu.Unlock()
	return seq, affecting
}

// checkDirRenameOverlap checks whether any active or recently-completed dir
// rename that can affect dirIno overlapped with a listing starting at startSeq.
// Only renames affecting dirIno (itself, ancestors, or unknown ancestry) match;
// unrelated sibling renames never consume retries or trigger ErrAgain.
func (c *FS) checkDirRenameOverlap(dirIno, startSeq uint64, affectingBefore []chan struct{}) (bool, []chan struct{}) {
	c.dirRenameMu.Lock()
	overlapped := len(affectingBefore) > 0 || startSeq < c.dirRenameEvictedSeq
	var waitChans []chan struct{}
	if len(affectingBefore) > 0 {
		waitChans = append(waitChans, affectingBefore...)
	}
	for _, a := range c.dirRenameActive {
		if c.canDirRenameAffectLocked(dirIno, a.srcIno) {
			overlapped = true
			waitChans = append(waitChans, a.done)
		}
	}
	if !overlapped {
		for _, r := range c.dirRenameRecent {
			if r.seq > startSeq && c.canDirRenameAffectLocked(dirIno, r.srcIno) {
				overlapped = true
				break
			}
		}
	}
	c.dirRenameMu.Unlock()
	return overlapped, waitChans
}

func (c *FS) waitDirRenames(ctx context.Context, chans []chan struct{}) error {
	if len(chans) == 0 {
		return nil
	}
	timeout := c.dirRenameWaitTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for _, ch := range chans {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return inofs.ErrAgain
		}
	}
	return nil
}

func (c *FS) cachedDir(ino uint64, now time.Time) ([]inofs.DirEntry, bool) {
	entries, ok := c.meta.getDir(ino, now)
	if ok && c.meta.resolver != nil {
		for _, entry := range entries {
			if _, live := c.meta.resolver.ResolveNodeID(entry.Ino); !live {
				return nil, false
			}
		}
	}
	return entries, ok
}

func (c *FS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	startGen := c.cacheGen.Load()
	now := time.Now()
	if entries, ok := c.cachedDir(ino, now); ok {
		c.recordCacheHit("dir", true)
		if c.data.published != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			c.rememberPublished(entries, startGen)
		} else {
			c.prefetchSeed(ino, entries)
		}
		return entries, nil
	}
	c.recordCacheHit("dir", false)
	// Published directories are immutable within a target. Validate their
	// snapshot on admission; only Main needs the rename retry loop below.
	if c.cfg.PreparePublishedPage != nil || c.data.published != nil {
		startGen = c.cacheGen.Load()
		var fence dirPrefetchFence
		if c.cfg.PreparePublishedPage != nil {
			fence = c.meta.dirPrefetchSnapshot(ino)
		}
		entries, err := c.Inner.ReadDir(ctx, ino)
		if err != nil {
			return nil, err
		}
		if c.cfg.PreparePublishedPage != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		page, err := c.observePage(ino, "", inofs.DirPage{Entries: entries}, startGen, fence, entries)
		return page.Entries, err
	}

	const maxDirRenameRetries = 3
	var waitChans []chan struct{}
	for attempt := range maxDirRenameRetries {
		if attempt > 0 {
			if err := c.waitDirRenames(ctx, waitChans); err != nil {
				return nil, err
			}
			if entries, ok := c.meta.getDir(ino, time.Now()); ok {
				return entries, nil
			}
		}
		startGen := c.cacheGen.Load()
		parentSeq, parentBusy := c.snapshotDirParentGen()
		startRenameSeq, affectingBefore := c.snapshotDirRenameFor(ino)
		entries, err := c.Inner.ReadDir(ctx, ino)
		if err != nil {
			return nil, err
		}
		if overlapped, nextWait := c.checkDirRenameOverlap(ino, startRenameSeq, affectingBefore); overlapped {
			waitChans = nextWait
			if attempt+1 < maxDirRenameRetries {
				continue
			}
			// Never return or cache a potentially torn listing.
			return nil, inofs.ErrAgain
		}
		if c.cacheGen.Load() == startGen {
			revAdvanced := c.meta.putDir(ino, entries, time.Now())
			for _, changedIno := range revAdvanced {
				c.data.invalidateInode(changedIno)
			}
			c.recordDirChildrenParentsIfUnchanged(ino, entries, parentSeq, parentBusy)
			c.maybeSpawnReadDirPrefetch(entries, startGen)
		}
		return entries, nil
	}
	return nil, inofs.ErrAgain
}

func (c *FS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	c.cacheGen.Add(1)
	c.meta.bumpDirMutGen(parent)
	attr, innerFile, err := c.Inner.Create(ctx, parent, name, mode, flags)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, nil, err
	}
	now := time.Now()
	c.bumpInodeExtGen(attr.Ino)
	c.meta.bumpDirMutGen(parent)
	c.meta.bumpInoAttrMut(attr.Ino)
	c.meta.touchParentAttr(parent, 0, now)
	c.meta.putDentryPositive(parent, name, attr.Ino, now)
	c.meta.dirAddChild(parent, name, attr, now)
	c.data.invalidateInode(attr.Ino)
	c.putAttrIfNewer(attr, now)
	c.cacheGen.Add(1)
	return attr, &cachedFile{
		fs:         c,
		ino:        attr.Ino,
		inner:      innerFile,
		writable:   inofs.IsWriteFlags(flags | uint32(os.O_RDWR)),
		appendMode: int(flags)&os.O_APPEND != 0,
	}, nil
}

func (c *FS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	trunc := int(flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(flags)
	if trunc {
		c.cacheGen.Add(1)
		c.bumpInodeExtGen(ino)
		c.meta.bumpInoAttrMut(ino)
	}
	innerFile, err := c.Inner.Open(ctx, ino, flags)
	if err != nil {
		if trunc {
			c.bumpInodeExtGen(ino)
			c.meta.invalidateAttr(ino)
			c.data.invalidateInode(ino)
			c.cacheGen.Add(1)
		}
		return nil, err
	}
	if trunc {
		c.bumpInodeExtGen(ino)
		c.meta.invalidateAttr(ino)
		c.data.invalidateInode(ino)
		c.cacheGen.Add(1)
	}
	f := &cachedFile{
		fs:         c,
		ino:        ino,
		inner:      innerFile,
		writable:   inofs.IsWriteFlags(flags),
		appendMode: int(flags)&os.O_APPEND != 0,
	}
	if c.data.published != nil && !f.writable {
		retry, err := c.demandPublished(ctx, ino, nil)
		if err != nil {
			_ = innerFile.Release(context.WithoutCancel(ctx))
			return nil, err
		}
		f.retry.Store(retry)
		f.block = c.pinPublished(ino)
	}
	return f, nil
}

func (c *FS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	parentEpoch, parentBusy := c.snapshotDirParentGen()
	myGen := c.cacheGen.Add(1)
	c.meta.bumpDirMutGen(parent)
	attr, err := c.Inner.Mkdir(ctx, parent, name, mode)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	now := time.Now()
	c.meta.bumpDirMutGen(parent)
	c.meta.bumpInoAttrMut(attr.Ino)
	c.meta.touchParentAttr(parent, 1, now)
	if c.cacheGen.Load() == myGen {
		c.meta.putDentryPositive(parent, name, attr.Ino, now)
		c.meta.dirAddChild(parent, name, attr, now)
		c.meta.markDirEmpty(attr.Ino, now)
		c.putAttrIfNewer(attr, now)
		c.recordDirParentIfUnchanged(attr.Ino, parent, parentEpoch, parentBusy)
	} else {
		// Another local mutation or SSE event raced with Mkdir: do not leave a
		// stale negative dentry or cached empty parent listing behind, and do
		// not mark the new dir empty or record a potentially stale dirParent.
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.meta.invalidateAttr(attr.Ino)
		c.meta.invalidateDir(attr.Ino)
		c.deleteDirParent(attr.Ino)
	}
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *FS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	c.meta.bumpDirMutGen(parent)
	attr, err := c.Inner.Symlink(ctx, parent, name, target)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	now := time.Now()
	c.meta.bumpDirMutGen(parent)
	c.meta.bumpInoAttrMut(attr.Ino)
	c.meta.touchParentAttr(parent, 0, now)
	c.meta.putDentryPositive(parent, name, attr.Ino, now)
	c.meta.dirAddChild(parent, name, attr, now)
	c.putAttrIfNewer(attr, now)
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *FS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	c.cacheGen.Add(1)
	c.meta.bumpDirMutGen(newParent)
	c.meta.bumpInoAttrMut(ino)
	attr, err := c.Inner.Link(ctx, ino, newParent, newName)
	if err != nil {
		c.meta.invalidateAttr(ino)
		c.meta.invalidateDentry(newParent, newName)
		c.meta.invalidateDirListingOnly(newParent)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	now := time.Now()
	c.meta.bumpDirMutGen(newParent)
	c.meta.bumpInoAttrMut(ino)
	c.meta.touchParentAttr(newParent, 0, now)
	c.meta.putDentryPositive(newParent, newName, attr.Ino, now)
	c.meta.dirAddChild(newParent, newName, attr, now)
	c.putAttrIfNewer(attr, now)
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *FS) Unlink(ctx context.Context, parent uint64, name string) error {
	childIno, hasChild := c.meta.peekChildForInvalidation(parent, name)
	c.cacheGen.Add(1)
	c.meta.bumpDirMutGen(parent)
	if hasChild {
		c.meta.bumpInoAttrMut(childIno)
	}
	err := c.Inner.Unlink(ctx, parent, name)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return err
	}
	ts := time.Now()
	c.meta.bumpDirMutGen(parent)
	c.meta.touchParentAttr(parent, 0, ts)
	c.meta.dirRemoveChild(parent, name)
	c.meta.putDentryNegative(parent, name, ts)
	if hasChild {
		c.bumpInodeExtGen(childIno)
		c.meta.invalidateAttr(childIno)
		c.data.invalidateInode(childIno)
	}
	c.cacheGen.Add(1)
	return nil
}

func (c *FS) Rmdir(ctx context.Context, parent uint64, name string) error {
	childIno, hasChild := c.meta.peekChildForInvalidation(parent, name)
	c.cacheGen.Add(1)
	c.meta.bumpDirMutGen(parent)
	if hasChild {
		c.meta.bumpDirMutGen(childIno)
	}
	err := c.Inner.Rmdir(ctx, parent, name)
	if err != nil {
		c.meta.invalidateDentry(parent, name)
		c.meta.invalidateDirListingOnly(parent)
		c.cacheGen.Add(1)
		return err
	}
	ts := time.Now()
	c.meta.bumpDirMutGen(parent)
	c.meta.touchParentAttr(parent, -1, ts)
	c.meta.dirRemoveChild(parent, name)
	c.meta.putDentryNegative(parent, name, ts)
	if hasChild {
		c.meta.invalidateAttr(childIno)
		c.meta.invalidateDir(childIno)
		c.deleteDirParent(childIno)
	}
	c.cacheGen.Add(1)
	return nil
}

func (c *FS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	// Keep TTL-ignoring peekChildForInvalidation strictly for cache invalidation.
	invSrcIno, hasInvSrc := c.meta.peekChildForInvalidation(oldParent, oldName)
	invDstIno, hasInvDst := c.meta.peekChildForInvalidation(newParent, newName)

	// Capture dirParentEpoch/cacheGen before reading fresh identities for rename
	// fencing and dirParent updates so expired or raced dentries fall back to
	// unknown ancestry (srcIno=0) and never publish stale parent edges.
	preEpoch, _ := c.snapshotDirParentGen()
	preCacheGen := c.cacheGen.Load()
	now := time.Now()
	srcIno, hasSrc := c.meta.peekFreshChild(oldParent, oldName, now)
	dstIno, hasDst := c.meta.peekFreshChild(newParent, newName, now)

	isPotentialDir := !hasSrc
	if hasSrc {
		if srcAttr, ok := c.meta.getAttr(srcIno, now); !ok || srcAttr.Kind == inofs.KindDir {
			isPotentialDir = true
		}
	}
	exchange := flags&inofs.RenameExchange != 0
	isPotentialDstDir := false
	if exchange {
		isPotentialDstDir = !hasDst
		if hasDst {
			if dstAttr, ok := c.meta.getAttr(dstIno, now); !ok || dstAttr.Kind == inofs.KindDir {
				isPotentialDstDir = true
			}
		}
	}
	fence := c.beginRenameFence(
		preEpoch, preCacheGen,
		hasSrc, isPotentialDir, srcIno,
		exchange, hasDst, isPotentialDstDir, dstIno,
	)
	defer fence.finish()

	c.cacheGen.Add(1)
	c.meta.bumpDirMutGens(oldParent, newParent)
	if hasInvSrc {
		c.meta.bumpInoAttrMut(invSrcIno)
		if isPotentialDir || !fence.identitiesValid || !hasSrc || invSrcIno != srcIno {
			c.meta.bumpDirMutGen(invSrcIno)
		}
	}
	if hasSrc && (!hasInvSrc || srcIno != invSrcIno) {
		c.meta.bumpInoAttrMut(srcIno)
		if isPotentialDir || !fence.identitiesValid {
			c.meta.bumpDirMutGen(srcIno)
		}
	}
	if hasInvDst {
		c.meta.bumpInoAttrMut(invDstIno)
		if isPotentialDstDir || !fence.identitiesValid || !hasDst || invDstIno != dstIno {
			c.meta.bumpDirMutGen(invDstIno)
		}
	}
	if hasDst && (!hasInvDst || dstIno != invDstIno) {
		c.meta.bumpInoAttrMut(dstIno)
		if isPotentialDstDir || !fence.identitiesValid {
			c.meta.bumpDirMutGen(dstIno)
		}
	}
	err := c.Inner.Rename(ctx, oldParent, oldName, newParent, newName, flags)
	c.meta.invalidateAttr(oldParent)
	c.meta.invalidateAttr(newParent)
	c.meta.invalidateDentry(oldParent, oldName)
	c.meta.invalidateDentry(newParent, newName)
	c.meta.invalidateDirListingOnly(oldParent)
	c.meta.invalidateDirListingOnly(newParent)
	invalidateMoved := func(ino uint64, maybeDir bool) {
		c.meta.invalidateAttr(ino)
		if maybeDir || !fence.identitiesValid {
			c.meta.invalidateDirListingOnly(ino)
		}
	}
	if hasInvSrc {
		invalidateMoved(invSrcIno, isPotentialDir || !hasSrc || invSrcIno != srcIno)
	}
	if hasSrc && (!hasInvSrc || srcIno != invSrcIno) {
		invalidateMoved(srcIno, isPotentialDir)
	}
	invalidateDst := func(ino uint64, maybeDir bool) {
		if exchange {
			invalidateMoved(ino, maybeDir)
			return
		}
		c.bumpInodeExtGen(ino)
		c.meta.invalidateAttr(ino)
		c.meta.invalidateDir(ino)
		c.data.invalidateInode(ino)
	}
	if hasInvDst && (!hasSrc || invDstIno != srcIno) && (!hasInvSrc || invDstIno != invSrcIno) {
		invalidateDst(invDstIno, isPotentialDstDir || !hasDst || invDstIno != dstIno)
	}
	if hasDst && (!hasSrc || dstIno != srcIno) && (!hasInvDst || dstIno != invDstIno) {
		invalidateDst(dstIno, isPotentialDstDir)
	}
	if err == nil && !exchange && (oldParent != newParent || oldName != newName) {
		c.meta.putDentryNegative(oldParent, oldName, time.Now())
	}
	if err == nil {
		c.applyRenameDirParents(
			oldParent, newParent,
			hasSrc, isPotentialDir, srcIno,
			hasDst, isPotentialDstDir, dstIno,
			hasInvSrc, invSrcIno,
			hasInvDst, invDstIno,
			exchange,
			fence,
		)
	}
	c.cacheGen.Add(1)
	return err
}

type blockResult struct {
	buf     *blockBuf
	err     error
	fetched bool
}

func (c *FS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if !c.data.enabled() {
		return c.Inner.ReadAt(ctx, ino, off, dst)
	}
	n, err := c.readAt(ctx, ino, off, dst)
	if err == errPublishedPlanAdvanced {
		// The first plan advanced the snapshot. Recompute the whole range once.
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		n, err = c.readAt(ctx, ino, off, dst)
		if err == errPublishedPlanAdvanced {
			return 0, inofs.ErrConflictRevision
		}
	}
	return n, err
}

func (c *FS) readAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	bs := c.data.blockSize()
	bypassLimit := max(c.cfg.MaxDataBytes/4, int64(c.cfg.ParallelReadConcurrency)*bs)
	var file inofs.PublishedRead
	var epoch inflightKey
	if c.data.published != nil {
		snapshot := c.publishedFile
		if int64(len(dst)) > bypassLimit {
			snapshot = c.publishedFirstBlock
		}
		var ok bool
		file, ok = snapshot(ino)
		if !ok {
			return c.Inner.ReadAt(ctx, ino, off, dst)
		}
		if file.Size <= bs {
			return c.readPublishedBlock(ctx, file, off, dst)
		}
		if off >= file.Size {
			return 0, nil
		}
		epoch.inoGen, epoch.resetGen = c.data.readEpoch(ino)
	}
	if int64(len(dst)) > bypassLimit {
		return c.Inner.ReadAt(ctx, ino, off, dst)
	}

	now := time.Now()
	var knownRev int64
	var knownSize int64
	var hasKnownAttr bool
	if c.data.published != nil {
		knownRev, knownSize, hasKnownAttr = file.Revision, file.Size, true
	} else if attr, ok := c.meta.getAttr(ino, now); ok {
		if attr.Kind == inofs.KindRegular && !attr.Virtual && off >= attr.Size {
			return 0, nil
		}
		hasKnownAttr = true
		knownRev = attr.Revision
		if !attr.Virtual {
			knownSize = attr.Size
		}
	}

	firstBlock := off / bs
	lastBlock := (off + int64(len(dst)) - 1) / bs
	if hasKnownAttr && knownSize > 0 {
		maxBlk := (knownSize - 1) / bs
		if maxBlk >= firstBlock && lastBlock > maxBlk {
			lastBlock = maxBlk
		}
	}
	// Retain Published blocks until the entire read can be accepted, even
	// with one worker. Main keeps its streaming sequential path.
	if c.data.published == nil && (firstBlock == lastBlock || c.cfg.ParallelReadConcurrency <= 1) {
		return c.readBlocksSequential(ctx, ino, off, dst, firstBlock, lastBlock, bs)
	}

	numBlocks := int(lastBlock - firstBlock + 1)
	var stackResults [8]blockResult
	var stackMisses [8]int
	var results []blockResult
	var misses []int
	if numBlocks <= len(stackResults) {
		results = stackResults[:numBlocks]
		misses = stackMisses[:0]
	} else {
		results = make([]blockResult, numBlocks)
		misses = make([]int, 0, numBlocks)
	}
	defer func() {
		for i := range results {
			if results[i].buf != nil {
				results[i].buf.Release()
				results[i].buf = nil
			}
		}
	}()

	// Fast L1 probe before launching parallel fetches.
	for i := range numBlocks {
		blkIdx := firstBlock + int64(i)
		buf, hit, stale := c.data.getRef(ino, blkIdx, knownRev, now)
		if stale {
			c.data.invalidateInode(ino)
			for j := range i {
				if results[j].buf != nil {
					results[j].buf.Release()
				}
				results[j] = blockResult{}
			}
			misses = misses[:0]
			for j := range numBlocks {
				misses = append(misses, j)
			}
			break
		}
		if hit {
			c.recordCacheHit("read", true)
			results[i] = blockResult{buf: buf, fetched: true}
			if len(misses) == 0 && int64(buf.Len()) < bs {
				numBlocks = i + 1
				results = results[:numBlocks]
				break
			}
			continue
		}
		misses = append(misses, i)
	}

	if len(misses) == 1 || c.cfg.ParallelReadConcurrency <= 1 {
		for _, idx := range misses {
			c.recordCacheHit("read", false)
			buf, err := c.fetchBlockUncached(ctx, ino, firstBlock+int64(idx))
			results[idx] = blockResult{buf: buf, err: err, fetched: true}
			if err != nil {
				break
			}
		}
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
					buf, err := c.fetchBlockUncached(ctx, ino, blkIdx)
					results[idx] = blockResult{buf: buf, err: err, fetched: true}
					if err != nil && idx == 0 {
						firstFailed.Store(true)
					}
				}
			}()
		}
		wg.Wait()
	}

	if c.data.published != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		for _, res := range results {
			if errors.Is(res.err, inofs.ErrConflictRevision) {
				return 0, res.err
			}
		}
		if !c.currentPublished(file, epoch) {
			return 0, inofs.ErrConflictRevision
		}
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
		data := res.buf.Bytes()
		blkIdx := firstBlock + int64(i)
		actualLast = blkIdx
		actualLastLen = int64(len(data))
		inBlkOff := int64(0)
		if blkIdx == firstBlock {
			inBlkOff = off - blkIdx*bs
		}
		if inBlkOff >= int64(len(data)) {
			break
		}
		n := copy(dst[written:], data[inBlkOff:])
		written += n
		if written >= len(dst) || int64(len(data)) < bs {
			break
		}
	}

	if written > 0 {
		c.maybeSpawnReadahead(ino, firstBlock, actualLast, actualLastLen)
	}
	return written, nil
}

func (c *FS) readBlocksSequential(ctx context.Context, ino uint64, off int64, dst []byte, firstBlock, lastBlock, bs int64) (int, error) {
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
		data := blk.Bytes()
		actualLast = blkIdx
		actualLastLen = int64(len(data))
		inBlkOff := int64(0)
		if blkIdx == firstBlock {
			inBlkOff = off - blkIdx*bs
		}
		if inBlkOff >= int64(len(data)) {
			blk.Release()
			break
		}
		n := copy(dst[written:], data[inBlkOff:])
		blk.Release()
		written += n
		if written >= len(dst) || actualLastLen < bs {
			break
		}
	}

	if written > 0 {
		c.maybeSpawnReadahead(ino, firstBlock, actualLast, actualLastLen)
	}
	return written, nil
}

func (c *FS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if c.Inner == nil {
		return 0, inofs.ErrNoSys
	}
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	casOpts, hasCAS := inofs.WriteCASFrom(ctx)
	strictCAS := hasCAS && casOpts.Strict
	if len(data) > 0 {
		if _, ok := c.Inner.(inofs.BatchWriter); ok {
			if _, err := c.WriteSegments(ctx, ino, []inofs.WriteSegment{{Offset: off, Data: data}}, nil); err != nil {
				return 0, err
			}
			return len(data), nil
		}
	}
	c.cacheGen.Add(1)
	c.bumpInodeExtGen(ino)
	c.meta.bumpInoAttrMut(ino)
	n, err := c.Inner.WriteAt(ctx, ino, off, data)
	c.bumpInodeExtGen(ino)
	c.meta.invalidateAttr(ino)
	if strictCAS || err != nil || n == 0 {
		c.data.invalidateInode(ino)
	} else {
		c.data.invalidateRange(ino, off, off+int64(n))
	}
	c.cacheGen.Add(1)
	return n, err
}

func (c *FS) Stop(ctx context.Context) error {
	c.unsubMu.Lock()
	unsub := c.unsub
	c.unsub = nil
	c.unsubMu.Unlock()
	if unsub != nil {
		unsub()
	}

	c.bgMu.Lock()
	c.bgStopped = true
	if p := c.data.published; p != nil {
		c.data.inflightMu.Lock()
		p.stopped = true
		c.data.inflightMu.Unlock()
	}
	if c.cfg.PreparePublishedPage != nil {
		c.cacheGen.Add(1)
	}
	cancels := c.bgCancels
	c.bgCancels = nil
	c.bgMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	c.bgWG.Wait()
	c.data.stopPublished()

	c.bumpResetGen()
	c.meta.resetAll()
	c.data.resetL1()
	if c.dirPrefetch != nil {
		c.dirPrefetch.reset()
	}
	if c.cfg.Budget != nil {
		c.cfg.Budget.UnregisterReclaimer(c.reclaimerToken)
		c.reclaimerToken = membudget.ReclaimerToken{}
	}
	return c.BaseFS.Stop(ctx)
}

/* Optional Interface Pass-Through With Coherent Cache Maintenance */

func (c *FS) BatchCreate(ctx context.Context, items []inofs.BatchCreateItem) ([]inofs.BatchCreateResult, error) {
	c.cacheGen.Add(1)
	c.meta.bumpBatchParentMutGens(items)
	results, err := inofs.ForwardBatchCreate(ctx, c.Inner, items)
	c.meta.bumpBatchParentMutGens(items)
	now := time.Now()
	for i, item := range items {
		if err != nil || i >= len(results) || results[i].Err != nil {
			c.meta.invalidateDentry(item.ParentIno, item.Name)
			c.meta.invalidateDirListingOnly(item.ParentIno)
			continue
		}
		attr := results[i].Attr
		c.bumpInodeExtGen(attr.Ino)
		c.meta.bumpInoAttrMut(attr.Ino)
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

func (c *FS) WriteSegments(ctx context.Context, ino uint64, segments []inofs.WriteSegment, expectedSize *int64) (inofs.Attr, error) {
	if c.Inner == nil {
		return inofs.Attr{}, inofs.ErrNoSys
	}
	if casOpts, ok := inofs.WriteCASFrom(ctx); ok && casOpts.Strict {
		// Strict-CAS writes (e.g. WAL recovery / idempotent replay) may resolve
		// to an earlier committed revision while remote state has already moved
		// ahead. Never write-through segments or historical attrs into L1/L2.
		c.cacheGen.Add(1)
		c.bumpInodeExtGen(ino)
		c.meta.bumpInoAttrMut(ino)
		attr, err := inofs.ForwardWriteSegments(ctx, c.Inner, ino, segments, expectedSize)
		c.bumpInodeExtGen(ino)
		c.meta.invalidateAttr(ino)
		c.data.invalidateInode(ino)
		c.cacheGen.Add(1)
		return attr, err
	}
	c.cacheGen.Add(1)
	c.meta.bumpInoAttrMut(ino)
	prevAttr, hasPrevAttr := c.meta.getAttr(ino, time.Now())
	tok := c.beginInodeWrite(ino)
	attr, err := inofs.ForwardWriteSegments(ctx, c.Inner, ino, segments, expectedSize)
	if err != nil {
		c.endInodeWriteError(ino)
		c.meta.invalidateAttr(ino)
		c.data.invalidateInode(ino)
		c.cacheGen.Add(1)
		return inofs.Attr{}, err
	}
	c.meta.bumpInoAttrMut(ino)
	c.commitWriteThrough(ino, tok, prevAttr, hasPrevAttr, attr, segments)
	c.cacheGen.Add(1)
	return attr, nil
}

func (c *FS) BatchRead(ctx context.Context, inos []uint64) (map[uint64][]byte, error) {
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

func (c *FS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	c.cacheGen.Add(1)
	c.bumpInodeExtGen(ino)
	c.meta.bumpInoAttrMut(ino)
	err := inofs.ForwardFallocate(ctx, c.Inner, ino, off, length, mode)
	c.bumpInodeExtGen(ino)
	c.meta.invalidateAttr(ino)
	c.data.invalidateInode(ino)
	c.cacheGen.Add(1)
	return err
}

func parseCacheDirCursor(cursor string) (int, bool, error) {
	if cursor == "" {
		return 0, true, nil
	}
	if strings.HasPrefix(cursor, cacheDirCursorPrefix) {
		idx, err := strconv.Atoi(strings.TrimPrefix(cursor, cacheDirCursorPrefix))
		if err != nil || idx < 0 {
			return 0, true, inofs.ErrInvalid
		}
		return idx, true, nil
	}
	return 0, false, nil
}

func sliceDirPage(entries []inofs.DirEntry, start int, limit int) inofs.DirPage {
	if start >= len(entries) {
		return inofs.DirPage{}
	}
	end := len(entries)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	nextCursor := ""
	if end < len(entries) {
		nextCursor = cacheDirCursorPrefix + strconv.Itoa(end)
	}
	page := make([]inofs.DirEntry, end-start)
	copy(page, entries[start:end])
	return inofs.DirPage{Entries: page, NextCursor: nextCursor}
}

func (c *FS) ReadDirPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, error) {
	return c.readDirPage(ctx, ino, cursor, limit, nil)
}

// WithPublishedPage keeps live cache evidence stable until the local node table
// has committed the page. The callback does no I/O.
func (c *FS) WithPublishedPage(parent uint64, apply func(inofs.PublishedNameCheck) error) error {
	m := c.meta
	if m.data == nil {
		return inofs.ErrNoSys
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	return apply(func(name, id string, a inofs.Attr) bool {
		prior, priorID, hit := m.getDentryLocked(parent, name, now, true)
		if hit == lookupHitNegative || (priorID != "" && priorID != id) {
			return false
		}
		if prior != 0 && priorID == "" {
			if m.resolver == nil {
				return false
			}
			if old, live := m.resolver.ResolveNodeID(prior); live && old != id {
				return false
			}
		}
		return m.matchesPublishedLocked(prior, id, a, now)
	})
}

// PreparePublishedPage returns the cursor now and a shared, one-shot admission
// for the first stream that accepts it.
func (c *FS) PreparePublishedPage(ctx context.Context, ino uint64, cursor string, limit int) (inofs.DirPage, inofs.PublishedPageAction, error) {
	var accept inofs.PublishedPageAction
	page, err := c.readDirPage(ctx, ino, cursor, limit, &accept)
	return page, accept, err
}

func (c *FS) readDirPage(ctx context.Context, ino uint64, cursor string, limit int, pending *inofs.PublishedPageAction) (inofs.DirPage, error) {
	if c.Inner == nil {
		return inofs.DirPage{}, inofs.ErrNoSys
	}
	// Escape backend tokens that collide with the cache's own cursor namespace.
	escaped := c.cfg.PreparePublishedPage != nil && strings.HasPrefix(cursor, cacheDirCursorPrefix+":")
	var startIdx int
	var isCacheCursor bool
	var err error
	if escaped {
		cursor = strings.TrimPrefix(cursor, cacheDirCursorPrefix+":")
	} else {
		startIdx, isCacheCursor, err = parseCacheDirCursor(cursor)
	}
	if err != nil {
		return inofs.DirPage{}, err
	}

	startGen := c.cacheGen.Load()
	now := time.Now()
	if isCacheCursor {
		var fence dirPrefetchFence
		// Published metadata still needs validation when content caching is off.
		deferred := pending != nil && (c.cfg.PreparePublishedPage != nil || c.data.published != nil)
		if deferred {
			fence = c.meta.dirPrefetchSnapshot(ino)
		}
		entries, hit := c.cachedDir(ino, now)
		if hit || cursor != "" {
			if c.data.published == nil && !deferred {
				if hit {
					c.recordCacheHit("dir", true)
					c.prefetchSeed(ino, entries)
				} else {
					entries, err = c.ReadDir(ctx, ino)
					if err != nil {
						return inofs.DirPage{}, err
					}
				}
				return sliceDirPage(entries, startIdx, limit), nil
			}
			// A synthetic cursor can outlive its listing. Refresh the snapshot,
			// but only the requested slice belongs to this traversal.
			c.recordCacheHit("dir", hit)
			if !hit {
				startGen = c.cacheGen.Load()
				fence = c.meta.dirPrefetchSnapshot(ino)
				entries, err = c.Inner.ReadDir(ctx, ino)
				if err != nil {
					return inofs.DirPage{}, err
				}
			}
			if err := ctx.Err(); err != nil {
				return inofs.DirPage{}, err
			}
			page := sliceDirPage(entries, startIdx, limit)
			if hit && deferred {
				// Validate each receiver independently, but index the shared page once.
				var remember sync.Once
				*pending = func(commit bool, _ map[string]inofs.Attr) (inofs.DirPage, error) {
					if !commit {
						return page, nil
					}
					current, err := c.meta.deliverPage(ino, page, fence)
					if err == nil {
						remember.Do(func() { c.rememberPublished(current.Entries, startGen) })
					}
					return current, err
				}
				return page, nil
			}
			accept := func() (inofs.DirPage, error) {
				if !hit {
					if _, err := c.observePage(ino, "", inofs.DirPage{Entries: entries}, startGen, fence, page.Entries); err != nil {
						return inofs.DirPage{}, err
					}
					if deferred {
						fence.dirMutReset = c.meta.dirPrefetchSnapshot(ino).dirMutReset
					}
				} else {
					c.rememberPublished(page.Entries, startGen)
				}
				return page, nil
			}
			if pending == nil {
				return accept()
			}
			once := sync.OnceValues(accept)
			*pending = func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
				if !commit {
					return page, nil
				}
				accepted, err := once()
				if err != nil {
					return inofs.DirPage{}, err
				}
				return c.meta.deliverPage(ino, accepted, fence)
			}
			return page, nil
		}
	}

	if ds, ok := c.Inner.(inofs.DirStreamFS); ok {
		c.recordCacheHit("dir", false)
		if prepare := c.cfg.PreparePublishedPage; prepare != nil {
			startGen := c.cacheGen.Load()
			fence := c.meta.dirPrefetchSnapshot(ino)
			preview, apply, err := prepare(ctx, ino, cursor, limit)
			if err != nil {
				return inofs.DirPage{}, err
			}
			if strings.HasPrefix(preview.NextCursor, cacheDirCursorPrefix) {
				preview.NextCursor = cacheDirCursorPrefix + ":" + preview.NextCursor
			}
			accept := func() (inofs.DirPage, error) {
				page, err := apply(true, nil)
				if err != nil {
					return inofs.DirPage{}, err
				}
				page.NextCursor = preview.NextCursor
				accepted, err := c.observePage(ino, cursor, page, startGen, fence, page.Entries)
				if err == nil && pending != nil {
					fence.dirMutReset = c.meta.dirPrefetchSnapshot(ino).dirMutReset
				}
				return accepted, err
			}
			if pending != nil {
				once := sync.OnceValues(accept)
				*pending = func(commit bool, aliases map[string]inofs.Attr) (inofs.DirPage, error) {
					if !commit {
						return apply(false, aliases)
					}
					page, err := once()
					if err != nil {
						return inofs.DirPage{}, err
					}
					return c.meta.deliverPage(ino, page, fence)
				}
				return preview, nil
			}
			if err := ctx.Err(); err != nil {
				return inofs.DirPage{}, err
			}
			return accept()
		}
		const maxDirRenameRetries = 3
		var waitChans []chan struct{}
		for attempt := range maxDirRenameRetries {
			if attempt > 0 {
				if werr := c.waitDirRenames(ctx, waitChans); werr != nil {
					return inofs.DirPage{}, werr
				}
				if isCacheCursor {
					if entries, hit := c.meta.getDir(ino, time.Now()); hit {
						return sliceDirPage(entries, startIdx, limit), nil
					}
				}
			}
			startGen := c.cacheGen.Load()
			parentSeq, parentBusy := c.snapshotDirParentGen()
			startRenameSeq, affectingBefore := c.snapshotDirRenameFor(ino)
			page, derr := ds.ReadDirPage(ctx, ino, cursor, limit)
			if derr != nil {
				return inofs.DirPage{}, derr
			}
			if overlapped, nextWait := c.checkDirRenameOverlap(ino, startRenameSeq, affectingBefore); overlapped {
				waitChans = nextWait
				if attempt+1 < maxDirRenameRetries {
					continue
				}
				// Never return or cache a potentially torn page.
				return inofs.DirPage{}, inofs.ErrAgain
			}
			if c.cacheGen.Load() == startGen {
				ts := time.Now()
				var revAdvanced []uint64
				if cursor == "" && page.NextCursor == "" {
					revAdvanced = c.meta.putDir(ino, page.Entries, ts)
					c.maybeSpawnReadDirPrefetch(page.Entries, startGen)
				} else {
					revAdvanced = c.meta.warmDirEntries(ino, page.Entries, ts)
				}
				c.recordDirChildrenParentsIfUnchanged(ino, page.Entries, parentSeq, parentBusy)
				for _, changedIno := range revAdvanced {
					c.data.invalidateInode(changedIno)
				}
			}
			return page, nil
		}
		return inofs.DirPage{}, inofs.ErrAgain
	}

	if !isCacheCursor {
		idx, perr := strconv.Atoi(cursor)
		if perr != nil || idx < 0 {
			return inofs.DirPage{}, inofs.ErrInvalid
		}
		startIdx = idx
	}
	entries, rerr := c.ReadDir(ctx, ino)
	if rerr != nil {
		return inofs.DirPage{}, rerr
	}
	return sliceDirPage(entries, startIdx, limit), nil
}

func (c *FS) observePage(ino uint64, cursor string, page inofs.DirPage, startGen uint64, fence dirPrefetchFence, candidates []inofs.DirEntry) (inofs.DirPage, error) {
	if c.cacheGen.Load() != startGen {
		return page, nil
	}
	complete := cursor == "" && page.NextCursor == ""
	now := time.Now()
	var changed []uint64
	if c.cfg.PreparePublishedPage != nil {
		var ok bool
		changed, ok = c.meta.putDirIfUnchanged(ino, page.Entries, fence, now, complete)
		if !ok {
			return inofs.DirPage{}, inofs.ErrAgain
		}
	} else {
		changed = c.meta.putDir(ino, page.Entries, now)
	}
	for _, child := range changed {
		c.data.invalidateInode(child)
	}
	c.rememberPublished(candidates, startGen)
	if complete {
		c.maybeSpawnReadDirPrefetch(page.Entries, startGen)
	}
	return page, nil
}

func (c *FS) Lseek(ctx context.Context, ino uint64, offset int64, whence int) (int64, error) {
	if c.Inner == nil {
		return 0, inofs.ErrNoSys
	}
	return inofs.ForwardLseek(ctx, c.Inner, ino, offset, whence)
}

func (c *FS) CopyFileRange(ctx context.Context, srcIno uint64, srcOff int64, dstIno uint64, dstOff int64, length int64) (int64, error) {
	if c.Inner == nil {
		return 0, inofs.ErrNoSys
	}
	if srcOff < 0 || dstOff < 0 || length < 0 {
		return 0, inofs.ErrInvalid
	}
	if length == 0 {
		return 0, nil
	}
	c.cacheGen.Add(1)
	c.bumpInodeExtGen(dstIno)
	c.meta.bumpInoAttrMut(dstIno)
	copied, err := inofs.ForwardCopyFileRange(ctx, c.Inner, srcIno, srcOff, dstIno, dstOff, length)
	if copied > 0 || err != nil {
		c.bumpInodeExtGen(dstIno)
		c.meta.invalidateAttr(dstIno)
		c.data.invalidateInode(dstIno)
	}
	c.cacheGen.Add(1)
	return copied, err
}

/* Cached File Handle */

type cachedFile struct {
	block      *cachedBlock // protected by fs.data.mu
	released   bool
	retry      atomic.Bool
	fs         *FS
	ino        uint64
	inner      inofs.File
	writable   bool
	appendMode bool
}

func (f *cachedFile) Ino() uint64 { return f.ino }

func (f *cachedFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	if d := f.fs.data; d.published != nil {
		d.mu.Lock()
		if f.released {
			d.mu.Unlock()
			return 0, inofs.ErrStale
		}
		blk := f.block
		if blk != nil {
			blk.users++
		}
		d.mu.Unlock()
		if blk != nil {
			return f.readPinned(ctx, blk, off, dst)
		}
	}
	if len(dst) > 0 && off >= 0 && f.retry.Load() {
		if p, ok := f.fs.publishedFile(f.ino); ok && off < p.Size {
			if _, err := f.fs.demandPublished(ctx, f.ino, &f.retry); err != nil {
				return 0, err
			}
		}
	}
	return f.fs.ReadAt(ctx, f.ino, off, dst)
}

func (f *cachedFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !f.writable {
		return 0, inofs.ErrAccess
	}
	casOpts, hasCAS := inofs.WriteCASFrom(ctx)
	strictCAS := hasCAS && casOpts.Strict
	f.fs.cacheGen.Add(1)
	f.fs.bumpInodeExtGen(f.ino)
	f.fs.meta.bumpInoAttrMut(f.ino)
	n, err := f.inner.WriteAt(ctx, off, data)
	f.fs.bumpInodeExtGen(f.ino)
	f.fs.meta.invalidateAttr(f.ino)
	if strictCAS || err != nil || n == 0 || f.appendMode {
		f.fs.data.invalidateInode(f.ino)
	} else {
		f.fs.data.invalidateRange(f.ino, off, off+int64(n))
	}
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
	if d := f.fs.data; d.published != nil {
		d.mu.Lock()
		if f.released {
			d.mu.Unlock()
			return nil
		}
		f.released = true
		if f.block != nil {
			d.dropUserLocked(f.block)
			f.block = nil
		}
		d.mu.Unlock()
	}
	return f.inner.Release(ctx)
}
