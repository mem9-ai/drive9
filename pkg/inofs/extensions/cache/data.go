package cache

import (
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/internal/diskutil"
)

/* Bounded LRU Block Data Cache, Optional Disk L2, and Prefetcher */

const (
	diskFreeCheckInterval = time.Second
	diskFreeCheckEveryPut = 16
	maxTrackedDiskInoGens = 65_536
	maxTrackedReadInoGens = 65_536
	readaheadStripeBytes  = 4 * 1024 * 1024

	diskFilePrefixV2   = "v2-"
	diskNodeKeyPrefix  = "n-"
	diskSessKeyPrefix  = "s-"
	diskNodeHashHexLen = 32 // 16-byte / 128-bit SHA-256 prefix
)

var diskSessionFallbackSeq atomic.Uint64

// diskFreeRatioFn probes host free-space ratio for diskBlockCache.
// Tests may replace this hook before constructing FS to simulate low disk space.
var diskFreeRatioFn = diskutil.FreeRatio

type blockKey struct {
	ino      uint64
	blockIdx int64
}

type inflightKey struct {
	ino      uint64
	blockIdx int64
	inoGen   uint64
	resetGen uint64
}

type cachedBlock struct {
	users     int // Published FDs and copies in progress, under dataCache.mu
	key       blockKey
	revision  int64
	buf       *blockBuf
	expiresAt time.Time
	inoElem   *list.Element
}

type inflightFetch struct {
	published *inofs.PublishedRead
	done      chan struct{}
	doneFlag  bool
	remaining int
	buf       *blockBuf
	err       error
}

type readSeqState struct {
	lastBlock int64
	streak    int
}

type readaheadState struct {
	blocks   []int64
	eofBlock int64
	active   int
}

type dataCache struct {
	cfg  Config
	pool *blockBufPool

	mu            sync.Mutex
	blocks        map[blockKey]*list.Element
	byIno         map[uint64]map[int64]*list.Element
	inoLRU        map[uint64]*list.List
	inoBytes      map[uint64]int64
	lru           *list.List
	usedBytes     int64
	detachedBytes int64

	inflightMu   sync.Mutex
	published    *publishedIndex
	inflight     map[inflightKey]*inflightFetch
	inoReadGen   map[uint64]uint64
	readResetGen uint64

	seqMu   sync.Mutex
	readSeq map[uint64]readSeqState

	raMu     sync.Mutex
	raStates map[uint64]*readaheadState

	disk *diskBlockCache
}

func newDataCache(cfg Config, resolver inofs.NodeIDResolver) *dataCache {
	var disk *diskBlockCache
	if cfg.DiskCacheDir != "" && cfg.DiskCacheMaxBytes > 0 {
		d, err := openDiskBlockCache(cfg.DiskCacheDir, cfg.DiskCacheMaxBytes, cfg.DiskCacheFreeRatio, int64(cfg.BlockSize), resolver)
		if err != nil {
			cfg.Logger.Warn("failed to initialize L2 disk cache, continuing memory-only",
				zap.String("dir", cfg.DiskCacheDir), zap.Error(err))
		} else {
			disk = d
		}
	}
	return &dataCache{
		cfg:          cfg,
		pool:         newBlockBufPool(),
		blocks:       make(map[blockKey]*list.Element),
		byIno:        make(map[uint64]map[int64]*list.Element),
		inoLRU:       make(map[uint64]*list.List),
		inoBytes:     make(map[uint64]int64),
		lru:          list.New(),
		inflight:     make(map[inflightKey]*inflightFetch),
		inoReadGen:   make(map[uint64]uint64),
		readResetGen: 1,
		readSeq:      make(map[uint64]readSeqState),
		raStates:     make(map[uint64]*readaheadState),
		disk:         disk,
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

// getRef looks up a cached L1 block and returns a retained refcounted buffer.
// Callers must call Release on the returned *blockBuf when done reading.
func (d *dataCache) getRef(ino uint64, blockIdx int64, knownRev int64, now time.Time) (*blockBuf, bool, bool) {
	if !d.enabled() {
		return nil, false, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	blk, stale := d.blockLocked(ino, blockIdx, knownRev, now)
	if blk == nil {
		return nil, false, stale
	}
	return blk.buf.Retain(), true, false
}

// getRefExactRev looks up a cached L1 block only when its recorded revision
// strictly equals exactRev (> 0). Used by active-write non-overlapping L1 reads
// so unversioned (revision == 0) or mismatched-revision blocks are never served
// and newer blocks are never evicted.
func (d *dataCache) getRefExactRev(ino uint64, blockIdx int64, exactRev int64, now time.Time) (*blockBuf, bool) {
	if !d.enabled() || exactRev <= 0 {
		return nil, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	elem, ok := d.blocks[blockKey{ino: ino, blockIdx: blockIdx}]
	if !ok {
		return nil, false
	}
	blk := elem.Value.(*cachedBlock)
	if !blk.expiresAt.IsZero() && now.After(blk.expiresAt) {
		d.removeElemLocked(elem)
		return nil, false
	}
	if blk.revision != exactRev {
		return nil, false
	}
	d.lru.MoveToFront(elem)
	if il := d.inoLRU[ino]; il != nil && blk.inoElem != nil {
		il.MoveToFront(blk.inoElem)
	}
	return blk.buf.Retain(), true
}

func (d *dataCache) blockLocked(ino uint64, blockIdx, knownRev int64, now time.Time) (*cachedBlock, bool) {
	key := blockKey{ino: ino, blockIdx: blockIdx}
	elem, ok := d.blocks[key]
	if !ok {
		return nil, false
	}
	blk := elem.Value.(*cachedBlock)
	if !blk.expiresAt.IsZero() && now.After(blk.expiresAt) {
		d.removeElemLocked(elem)
		return nil, false
	}
	if d.published != nil && (knownRev <= 0 || blk.revision != knownRev) {
		if blk.revision < knownRev {
			d.removeElemLocked(elem)
		}
		return nil, false
	}
	if knownRev > 0 && blk.revision > 0 {
		if blk.revision < knownRev {
			// Stale cached block behind knownRev: signal caller to invalidate entire inode data.
			return nil, true
		}
		if blk.revision > knownRev {
			// Cached block is strictly newer than the caller's knownRev snapshot
			// (e.g., a concurrent write-through already advanced L1). Do not serve
			// it under an older read fence and do not invalidate newer L1/L2 data.
			return nil, false
		}
	}
	d.lru.MoveToFront(elem)
	if il := d.inoLRU[ino]; il != nil && blk.inoElem != nil {
		il.MoveToFront(blk.inoElem)
	}
	return blk, false
}

// get returns an independent copy of a cached L1 block (used by white-box tests).
func (d *dataCache) get(ino uint64, blockIdx int64, knownRev int64, now time.Time) ([]byte, bool, bool) {
	buf, hit, stale := d.getRef(ino, blockIdx, knownRev, now)
	if !hit {
		return nil, false, stale
	}
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	buf.Release()
	return out, true, false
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

func (d *dataCache) currentInflightKeyLocked(ino uint64, blockIdx int64) inflightKey {
	return inflightKey{
		ino:      ino,
		blockIdx: blockIdx,
		inoGen:   d.inoReadGen[ino],
		resetGen: d.readResetGen,
	}
}

func (d *dataCache) readEpoch(ino uint64) (inoGen, resetGen uint64) {
	d.inflightMu.Lock()
	inoGen = d.inoReadGen[ino]
	resetGen = d.readResetGen
	d.inflightMu.Unlock()
	return inoGen, resetGen
}

func (d *dataCache) isReadEpochCurrent(ino, inoGen, resetGen uint64) bool {
	curInoGen, curResetGen := d.readEpoch(ino)
	return curInoGen == inoGen && curResetGen == resetGen
}

func (d *dataCache) bumpInodeReadGen(ino uint64) {
	if ino == 0 {
		return
	}
	d.inflightMu.Lock()
	d.bumpReadGenLocked(ino)
	if d.published != nil {
		d.forgetPublishedLocked(ino)
	}
	d.inflightMu.Unlock()
}

func (d *dataCache) bumpReadGenLocked(ino uint64) {
	if _, exists := d.inoReadGen[ino]; !exists && len(d.inoReadGen) >= maxTrackedReadInoGens {
		d.readResetGen++
		clear(d.inoReadGen)
	}
	d.inoReadGen[ino]++
}

func (d *dataCache) bumpReadResetGen() {
	d.inflightMu.Lock()
	d.readResetGen++
	clear(d.inoReadGen)
	d.inflightMu.Unlock()
}

func (d *dataCache) isInflight(ino uint64, blockIdx int64) bool {
	d.inflightMu.Lock()
	_, ok := d.inflight[d.currentInflightKeyLocked(ino, blockIdx)]
	d.inflightMu.Unlock()
	return ok
}

func (d *dataCache) put(ino uint64, blockIdx int64, revision int64, fileSize int64, data []byte, now time.Time) {
	if !d.enabled() || len(data) == 0 {
		return
	}
	buf := d.pool.copyFrom(data)
	defer buf.Release()
	d.putBuf(ino, blockIdx, revision, fileSize, buf, now)
}

func (d *dataCache) putBuf(ino uint64, blockIdx int64, revision int64, fileSize int64, buf *blockBuf, now time.Time) {
	if !d.enabled() || buf.Len() == 0 {
		return
	}
	d.putBufL1(ino, blockIdx, revision, fileSize, buf, now)
	if d.disk != nil && revision > 0 {
		if diskKey, ok := d.disk.resolveKey(ino); ok {
			d.disk.put(ino, diskKey, revision, blockIdx, buf.Bytes())
		}
	}
}

func (d *dataCache) putBufL1(ino uint64, blockIdx int64, revision int64, fileSize int64, buf *blockBuf, now time.Time) {
	if !d.enabled() || buf.Len() == 0 || int64(buf.Len()) > d.cfg.MaxDataBytes {
		return
	}
	if d.exceedsMaxFileSize(blockIdx, fileSize, buf.Len()) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.putBufL1Locked(ino, blockIdx, revision, fileSize, buf, now)
}

// putBufL1IfEpoch inserts buf into L1 only if cacheGen still matches startGen
// and the inode's read epoch still matches (inoGen, resetGen). Checking the
// read epoch under d.mu while invalidators bump readGen before acquiring d.mu
// prevents check-then-insert races from installing stale blocks after an
// invalidation. Returns true if the epoch was still current.
func (d *dataCache) putBufL1IfEpoch(
	ino uint64,
	blockIdx int64,
	revision int64,
	fileSize int64,
	buf *blockBuf,
	now time.Time,
	cacheGen *atomic.Uint64,
	startGen uint64,
	inoGen uint64,
	resetGen uint64,
) bool {
	if !d.enabled() || buf.Len() == 0 {
		return false
	}
	if int64(buf.Len()) > d.cfg.MaxDataBytes || d.exceedsMaxFileSize(blockIdx, fileSize, buf.Len()) {
		return (cacheGen == nil || cacheGen.Load() == startGen) && d.isReadEpochCurrent(ino, inoGen, resetGen)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if (cacheGen != nil && cacheGen.Load() != startGen) || !d.isReadEpochCurrent(ino, inoGen, resetGen) {
		return false
	}
	d.putBufL1Locked(ino, blockIdx, revision, fileSize, buf, now)
	return true
}

func (d *dataCache) putBufIfEpoch(
	ino uint64,
	blockIdx int64,
	revision int64,
	fileSize int64,
	buf *blockBuf,
	now time.Time,
	cacheGen *atomic.Uint64,
	startGen uint64,
	inoGen uint64,
	resetGen uint64,
) {
	if !d.putBufL1IfEpoch(ino, blockIdx, revision, fileSize, buf, now, cacheGen, startGen, inoGen, resetGen) {
		return
	}
	if d.disk != nil && revision > 0 {
		if (cacheGen != nil && cacheGen.Load() != startGen) || !d.isReadEpochCurrent(ino, inoGen, resetGen) {
			return
		}
		if diskKey, ok := d.disk.resolveKey(ino); ok {
			d.disk.put(ino, diskKey, revision, blockIdx, buf.Bytes())
		}
	}
}

func (d *dataCache) putBufL1Locked(ino uint64, blockIdx int64, revision int64, fileSize int64, buf *blockBuf, now time.Time) bool {
	if !d.enabled() || buf.Len() == 0 || int64(buf.Len()) > d.cfg.MaxDataBytes {
		return false
	}
	if d.exceedsMaxFileSize(blockIdx, fileSize, buf.Len()) {
		return false
	}

	key := blockKey{ino: ino, blockIdx: blockIdx}
	if existing, ok := d.blocks[key]; ok {
		d.removeElemLocked(existing)
	}

	sz := int64(buf.Len())
	perInodeCap := max(d.cfg.MaxDataBytes/4, d.blockSize())
	for d.usedBytes+d.detachedBytes+sz > d.cfg.MaxDataBytes && d.lru.Len() > 0 {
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

	if d.usedBytes+d.detachedBytes+sz > d.cfg.MaxDataBytes {
		return false
	}
	if d.cfg.Budget != nil {
		if err := d.cfg.Budget.Charge(membudget.ClassReadCache, sz); err != nil {
			// Shed our own LRU entries to make room, then try once more.
			d.evictLocked(sz)
			if err := d.cfg.Budget.Charge(membudget.ClassReadCache, sz); err != nil {
				return false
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
		buf:       buf.Retain(),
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
	return true
}

func (d *dataCache) invalidateInode(ino uint64) {
	d.invalidateInodeL1(ino)
	d.invalidateInodeL2(ino)
}

func (d *dataCache) clearReadaheadBlocks(ino uint64) {
	d.raMu.Lock()
	if st := d.raStates[ino]; st != nil {
		st.blocks = nil
		st.eofBlock = math.MaxInt64
		if st.active <= 0 {
			delete(d.raStates, ino)
		}
	}
	d.raMu.Unlock()
}

func (d *dataCache) clearAllReadaheadBlocks() {
	d.raMu.Lock()
	for ino, st := range d.raStates {
		st.blocks = nil
		st.eofBlock = math.MaxInt64
		if st.active <= 0 {
			delete(d.raStates, ino)
		}
	}
	d.raMu.Unlock()
}

func (d *dataCache) invalidateInodeL1(ino uint64) {
	d.bumpInodeReadGen(ino)
	d.seqMu.Lock()
	delete(d.readSeq, ino)
	d.seqMu.Unlock()
	d.clearReadaheadBlocks(ino)

	d.mu.Lock()
	d.removeInodeBlocksLocked(ino)
	d.mu.Unlock()
}

func (d *dataCache) removeInodeBlocksLocked(ino uint64) {
	blkMap, ok := d.byIno[ino]
	if !ok {
		return
	}
	elems := make([]*list.Element, 0, len(blkMap))
	for _, elem := range blkMap {
		elems = append(elems, elem)
	}
	for _, elem := range elems {
		d.removeElemLocked(elem)
	}
	delete(d.byIno, ino)
}

func (d *dataCache) invalidateInodeL2(ino uint64) {
	if d.disk != nil {
		diskKey, _ := d.disk.resolveKey(ino)
		d.disk.invalidateInode(ino, diskKey)
	}
}

// invalidateRange removes L1 blocks overlapping [startOff, endOff) along with
// any cached partial block preceding startOff (which a write past old EOF may
// have zero-extended), and invalidates L2 for the inode.
func (d *dataCache) invalidateRange(ino uint64, startOff, endOff int64) {
	if endOff <= startOff {
		return
	}
	d.bumpInodeReadGen(ino)
	d.seqMu.Lock()
	delete(d.readSeq, ino)
	d.seqMu.Unlock()
	d.clearReadaheadBlocks(ino)

	bs := d.blockSize()
	firstBlk := startOff / bs
	lastBlk := (endOff - 1) / bs

	d.mu.Lock()
	if blkMap, ok := d.byIno[ino]; ok {
		var toRemove []*list.Element
		for blkIdx, elem := range blkMap {
			if (blkIdx >= firstBlk && blkIdx <= lastBlk) ||
				(blkIdx < firstBlk && int64(elem.Value.(*cachedBlock).buf.Len()) < bs) {
				toRemove = append(toRemove, elem)
			}
		}
		for _, elem := range toRemove {
			d.removeElemLocked(elem)
		}
	}
	d.mu.Unlock()

	d.invalidateInodeL2(ino)
}

/* Localized Write-Through Maintenance */

type touchedBlock struct {
	blockIdx int64
	segStart int
	segEnd   int
	covered  int64
}

type l2BlockWrite struct {
	blockIdx int64
	buf      *blockBuf
}

// normalizeWriteSegments clips segments to [0, maxSize), drops empty ones,
// and resolves any overlapping ranges in arrival order (later writes win)
// without copying segment payloads.
func normalizeWriteSegments(segments []inofs.WriteSegment, maxSize int64) []inofs.WriteSegment {
	if maxSize <= 0 || len(segments) == 0 {
		return nil
	}
	filtered := make([]inofs.WriteSegment, 0, len(segments))
	nonOverlappingSorted := true
	var prevEnd int64
	for _, seg := range segments {
		if len(seg.Data) == 0 || seg.Offset < 0 || seg.Offset >= maxSize {
			continue
		}
		data := seg.Data
		if seg.Offset+int64(len(data)) > maxSize {
			data = data[:maxSize-seg.Offset]
		}
		if len(filtered) > 0 && seg.Offset < prevEnd {
			nonOverlappingSorted = false
		}
		prevEnd = seg.Offset + int64(len(data))
		filtered = append(filtered, inofs.WriteSegment{Offset: seg.Offset, Data: data})
	}
	if len(filtered) <= 1 || nonOverlappingSorted {
		return filtered
	}
	merged := make([]inofs.WriteSegment, 0, len(filtered))
	for _, seg := range filtered {
		merged = insertSegmentOverwrite(merged, seg)
	}
	return merged
}

func insertSegmentOverwrite(merged []inofs.WriteSegment, seg inofs.WriteSegment) []inofs.WriteSegment {
	s := seg.Offset
	e := s + int64(len(seg.Data))

	i := sort.Search(len(merged), func(idx int) bool {
		return merged[idx].Offset+int64(len(merged[idx].Data)) > s
	})
	j := i
	for j < len(merged) && merged[j].Offset < e {
		j++
	}

	var repl [3]inofs.WriteSegment
	rn := 0
	if i < j {
		first := merged[i]
		if first.Offset < s {
			repl[rn] = inofs.WriteSegment{
				Offset: first.Offset,
				Data:   first.Data[:s-first.Offset],
			}
			rn++
		}
	}
	repl[rn] = seg
	rn++
	if i < j {
		last := merged[j-1]
		lastEnd := last.Offset + int64(len(last.Data))
		if lastEnd > e {
			repl[rn] = inofs.WriteSegment{
				Offset: e,
				Data:   last.Data[e-last.Offset:],
			}
			rn++
		}
	}

	tailLen := len(merged) - j
	newLen := i + rn + tailLen
	if newLen <= cap(merged) {
		out := merged[:newLen]
		copy(out[i+rn:], merged[j:])
		copy(out[i:i+rn], repl[:rn])
		return out
	}
	out := make([]inofs.WriteSegment, newLen)
	copy(out[:i], merged[:i])
	copy(out[i:i+rn], repl[:rn])
	copy(out[i+rn:], merged[j:])
	return out
}

func buildTouchedBlocks(segs []inofs.WriteSegment, newSize, bs int64) []touchedBlock {
	if len(segs) == 0 || newSize <= 0 {
		return nil
	}
	var touched []touchedBlock
	for segIdx, seg := range segs {
		s := seg.Offset
		e := s + int64(len(seg.Data))
		firstBlk := s / bs
		lastBlk := (e - 1) / bs
		for blkIdx := firstBlk; blkIdx <= lastBlk; blkIdx++ {
			blkStart := blkIdx * bs
			blkEnd := min(blkStart+bs, newSize)
			ovStart := max(s, blkStart)
			ovEnd := min(e, blkEnd)
			ov := ovEnd - ovStart
			if ov <= 0 {
				continue
			}
			if len(touched) > 0 && touched[len(touched)-1].blockIdx == blkIdx {
				touched[len(touched)-1].segEnd = segIdx + 1
				touched[len(touched)-1].covered += ov
			} else {
				touched = append(touched, touchedBlock{
					blockIdx: blkIdx,
					segStart: segIdx,
					segEnd:   segIdx + 1,
					covered:  ov,
				})
			}
		}
	}
	return touched
}

func isBlockTouched(touched []touchedBlock, blkIdx int64) bool {
	if len(touched) == 0 {
		return false
	}
	idx := sort.Search(len(touched), func(i int) bool {
		return touched[i].blockIdx >= blkIdx
	})
	return idx < len(touched) && touched[idx].blockIdx == blkIdx
}

// applyWriteThroughL1 updates L1 blocks in place for a completed mutation
// returning (newRev, newSize) and returns retained L2 block writes to persist
// outside locks along with whether L2 should first be invalidated for ino.
func (d *dataCache) applyWriteThroughL1(
	ino uint64,
	prevRev int64,
	newRev int64,
	newSize int64,
	segs []inofs.WriteSegment,
	touched []touchedBlock,
	contiguous bool,
	now time.Time,
) ([]l2BlockWrite, bool) {
	if newSize <= 0 {
		d.invalidateInodeL1(ino)
		return nil, true
	}
	d.bumpInodeReadGen(ino)

	bs := d.blockSize()
	enabled := d.enabled()
	exceedsMax := d.exceedsMaxFileSize(0, newSize, 0)
	wantL2 := d.disk != nil && newRev > 0
	var l2Writes []l2BlockWrite

	d.mu.Lock()
	defer d.mu.Unlock()

	if !enabled || exceedsMax {
		d.removeInodeBlocksLocked(ino)
	} else if blkMap, ok := d.byIno[ino]; ok && len(blkMap) > 0 {
		existingIdxs := make([]int64, 0, len(blkMap))
		for blkIdx := range blkMap {
			existingIdxs = append(existingIdxs, blkIdx)
		}
		for _, blkIdx := range existingIdxs {
			if isBlockTouched(touched, blkIdx) {
				continue
			}
			elem, exists := d.blocks[blockKey{ino: ino, blockIdx: blkIdx}]
			if !exists {
				continue
			}
			blk := elem.Value.(*cachedBlock)
			blkStart := blkIdx * bs
			if blkStart >= newSize {
				d.removeElemLocked(elem)
				continue
			}
			if !contiguous || blk.revision != prevRev || (!blk.expiresAt.IsZero() && now.After(blk.expiresAt)) {
				d.removeElemLocked(elem)
				continue
			}
			expectedLen := min(bs, newSize-blkStart)
			oldData := blk.buf.Bytes()
			oldLen := int64(len(oldData))
			switch {
			case oldLen == expectedLen:
				blk.revision = newRev
				if d.cfg.DataTTL > 0 {
					blk.expiresAt = now.Add(d.cfg.DataTTL)
				} else {
					blk.expiresAt = time.Time{}
				}
			case oldLen > expectedLen:
				newBuf := d.pool.copyFrom(oldData[:expectedLen])
				d.putBufL1Locked(ino, blkIdx, newRev, newSize, newBuf, now)
				if wantL2 {
					l2Writes = append(l2Writes, l2BlockWrite{blockIdx: blkIdx, buf: newBuf.Retain()})
				}
				newBuf.Release()
			default:
				newBuf := d.pool.getZeroed(int(expectedLen))
				copy(newBuf.data, oldData)
				d.putBufL1Locked(ino, blkIdx, newRev, newSize, newBuf, now)
				if wantL2 {
					l2Writes = append(l2Writes, l2BlockWrite{blockIdx: blkIdx, buf: newBuf.Retain()})
				}
				newBuf.Release()
			}
		}
	}

	for _, tb := range touched {
		blkIdx := tb.blockIdx
		blkStart := blkIdx * bs
		blkEnd := min(blkStart+bs, newSize)
		expectedLen := int(blkEnd - blkStart)
		if expectedLen <= 0 {
			continue
		}
		fullCover := tb.covered == int64(expectedLen)
		existingElem, hasExisting := d.blocks[blockKey{ino: ino, blockIdx: blkIdx}]

		if fullCover {
			admitL1 := enabled && !exceedsMax && int64(expectedLen) <= d.cfg.MaxDataBytes
			if !admitL1 && !wantL2 {
				if hasExisting {
					d.removeElemLocked(existingElem)
				}
				continue
			}
			newBuf := d.pool.get(expectedLen)
			for _, seg := range segs[tb.segStart:tb.segEnd] {
				ovStart := max(seg.Offset, blkStart)
				ovEnd := min(seg.Offset+int64(len(seg.Data)), blkEnd)
				copy(newBuf.data[ovStart-blkStart:ovEnd-blkStart], seg.Data[ovStart-seg.Offset:ovEnd-seg.Offset])
			}
			if admitL1 {
				d.putBufL1Locked(ino, blkIdx, newRev, newSize, newBuf, now)
			} else if hasExisting {
				d.removeElemLocked(existingElem)
			}
			if wantL2 {
				l2Writes = append(l2Writes, l2BlockWrite{blockIdx: blkIdx, buf: newBuf.Retain()})
			}
			newBuf.Release()
			continue
		}

		canPatch := false
		var oldBlk *cachedBlock
		if enabled && !exceedsMax && int64(expectedLen) <= d.cfg.MaxDataBytes && contiguous && hasExisting {
			oldBlk = existingElem.Value.(*cachedBlock)
			if oldBlk.revision == prevRev && (oldBlk.expiresAt.IsZero() || !now.After(oldBlk.expiresAt)) {
				canPatch = true
			}
		}
		if canPatch {
			oldData := oldBlk.buf.Bytes()
			var newBuf *blockBuf
			if expectedLen > len(oldData) {
				newBuf = d.pool.getZeroed(expectedLen)
				copy(newBuf.data, oldData)
			} else {
				newBuf = d.pool.get(expectedLen)
				copy(newBuf.data, oldData[:expectedLen])
			}
			for _, seg := range segs[tb.segStart:tb.segEnd] {
				ovStart := max(seg.Offset, blkStart)
				ovEnd := min(seg.Offset+int64(len(seg.Data)), blkEnd)
				copy(newBuf.data[ovStart-blkStart:ovEnd-blkStart], seg.Data[ovStart-seg.Offset:ovEnd-seg.Offset])
			}
			d.putBufL1Locked(ino, blkIdx, newRev, newSize, newBuf, now)
			if wantL2 {
				l2Writes = append(l2Writes, l2BlockWrite{blockIdx: blkIdx, buf: newBuf.Retain()})
			}
			newBuf.Release()
		} else if hasExisting {
			d.removeElemLocked(existingElem)
		}
	}

	return l2Writes, !contiguous
}

// resetL1 drops all resident blocks. FD-held contents remain charged.
// L2 disk cache remains valid because it is keyed by (diskKey, blockSize, revision, blockIdx).
func (d *dataCache) resetL1() {
	d.bumpReadResetGen()
	d.seqMu.Lock()
	d.readSeq = make(map[uint64]readSeqState)
	d.seqMu.Unlock()
	d.clearAllReadaheadBlocks()

	d.mu.Lock()
	for d.lru.Len() != 0 {
		d.removeElemLocked(d.lru.Front())
	}
	d.blocks = make(map[blockKey]*list.Element)
	d.byIno = make(map[uint64]map[int64]*list.Element)
	d.inoLRU = make(map[uint64]*list.List)
	d.inoBytes = make(map[uint64]int64)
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
		freed += d.removeElemLocked(d.lru.Back())
	}
	return freed
}

func (d *dataCache) removeElemLocked(elem *list.Element) int64 {
	if elem == nil {
		return 0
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
	sz := int64(blk.buf.Len())
	if cur := d.inoBytes[blk.key.ino] - sz; cur > 0 {
		d.inoBytes[blk.key.ino] = cur
	} else {
		delete(d.inoBytes, blk.key.ino)
	}
	d.usedBytes -= sz
	if d.usedBytes < 0 {
		d.usedBytes = 0
	}
	if blk.users != 0 {
		d.detachedBytes += sz
		return 0
	}
	return d.freeBlockLocked(blk)
}

func (d *dataCache) freeBlockLocked(blk *cachedBlock) int64 {
	sz := int64(blk.buf.Len())
	blk.buf.Release()
	blk.buf = nil
	d.cfg.Budget.Release(membudget.ClassReadCache, sz)
	return sz
}

func (d *dataCache) dropUserLocked(blk *cachedBlock) {
	blk.users--
	if blk.users == 0 && blk.inoElem == nil {
		d.detachedBytes -= d.freeBlockLocked(blk)
	}
}

func (d *dataCache) maxReadaheadBlocks() int {
	if !d.enabled() {
		return 0
	}
	if d.cfg.ReadaheadBlocks < 0 || d.cfg.ReadaheadMaxBytes < 0 {
		return 0
	}
	bs := d.blockSize()
	if d.cfg.ReadaheadBlocks > 0 {
		maxBlks := d.cfg.ReadaheadBlocks
		if d.cfg.ReadaheadMaxBytes > 0 {
			byBytes := max(1, int(d.cfg.ReadaheadMaxBytes/bs))
			if byBytes < maxBlks {
				maxBlks = byBytes
			}
		}
		return maxBlks
	}
	if d.cfg.ReadaheadMaxBytes <= 0 {
		return 0
	}
	return max(1, int(d.cfg.ReadaheadMaxBytes/bs))
}

func aheadForStreak(streak, maxAhead int) int {
	if streak <= 0 || maxAhead <= 0 {
		return 0
	}
	shift := min(streak-1, 30)
	ahead := 1 << shift
	if ahead > maxAhead {
		return maxAhead
	}
	return ahead
}

func (d *dataCache) planReadahead(ino uint64, firstBlock, lastBlock int64, lastLen int64, knownSize int64) (int64, int) {
	maxAhead := d.maxReadaheadBlocks()
	if maxAhead <= 0 {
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
	curWindow := int64(max(2, aheadForStreak(st.streak, maxAhead)))
	switch {
	case exists && firstBlock <= st.lastBlock+curWindow && lastBlock > st.lastBlock:
		if st.streak < 31 {
			st.streak++
		}
		st.lastBlock = lastBlock
		d.readSeq[ino] = st
		ahead = aheadForStreak(st.streak, maxAhead)
	case exists && lastBlock <= st.lastBlock && firstBlock >= st.lastBlock-curWindow:
		ahead = 0
	default:
		if firstBlock == 0 {
			initAhead := min(maxAhead, max(2, int(lastBlock-firstBlock+1)))
			initStreak := 2
			for aheadForStreak(initStreak, maxAhead) < initAhead && initStreak < 31 {
				initStreak++
			}
			d.readSeq[ino] = readSeqState{lastBlock: lastBlock, streak: initStreak}
			ahead = initAhead
		} else {
			d.readSeq[ino] = readSeqState{lastBlock: lastBlock, streak: 0}
			ahead = 0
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
	name    string
	diskKey string
	size    int64
	elem    *list.Element
}

type diskBlockCache struct {
	dir         string
	maxBytes    int64
	blockSize   int64
	freeRatio   float64
	freeRatioFn func(string) (float64, bool)
	resolver    inofs.NodeIDResolver
	sessionID   string
	tmpSeq      atomic.Uint64

	mu               sync.Mutex
	files            map[string]*diskBlockEntry
	byKey            map[string]map[string]*diskBlockEntry
	order            *list.List
	total            int64
	genEpoch         uint64
	keyGen           map[string]uint64
	inoToKey         map[uint64]string
	putsSinceCheck   int
	lastFreeCheck    time.Time
	lastFreeRatio    float64
	lastFreeRatioOK  bool
	lastCheckedTotal int64
}

func newDiskSessionID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	v := uint64(time.Now().UnixNano()) ^ (diskSessionFallbackSeq.Add(1) * 0x9e3779b97f4a7c15)
	return fmt.Sprintf("%016x", v)
}

func nodeDiskKey(nodeID string) string {
	sum := sha256.Sum256([]byte(nodeID))
	return diskNodeKeyPrefix + hex.EncodeToString(sum[:16])
}

func diskFileName(diskKey string, blockSize, rev, blk int64) string {
	return fmt.Sprintf("%s%s-%d-%d-%d.blk", diskFilePrefixV2, diskKey, blockSize, rev, blk)
}

func parseNodeDiskBlockKey(name string) (string, bool) {
	if !strings.HasPrefix(name, diskFilePrefixV2+diskNodeKeyPrefix) || !strings.HasSuffix(name, ".blk") {
		return "", false
	}
	body := name[len(diskFilePrefixV2) : len(name)-len(".blk")]
	keyLen := len(diskNodeKeyPrefix) + diskNodeHashHexLen
	if len(body) <= keyLen+1 || body[keyLen] != '-' {
		return "", false
	}
	hexPart := body[len(diskNodeKeyPrefix):keyLen]
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", false
		}
	}
	parts := strings.Split(body[keyLen+1:], "-")
	if len(parts) != 3 {
		return "", false
	}
	bs, err1 := strconv.ParseInt(parts[0], 10, 64)
	rev, err2 := strconv.ParseInt(parts[1], 10, 64)
	blk, err3 := strconv.ParseInt(parts[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || bs <= 0 || rev <= 0 || blk < 0 {
		return "", false
	}
	return body[:keyLen], true
}

func openDiskBlockCache(
	dir string,
	maxBytes int64,
	freeRatio float64,
	blockSize int64,
	resolver inofs.NodeIDResolver,
) (*diskBlockCache, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if freeRatio < 0 {
		freeRatio = 0
	}
	dc := &diskBlockCache{
		dir:         dir,
		maxBytes:    maxBytes,
		blockSize:   blockSize,
		freeRatio:   freeRatio,
		freeRatioFn: diskFreeRatioFn,
		resolver:    resolver,
		files:       make(map[string]*diskBlockEntry),
		byKey:       make(map[string]map[string]*diskBlockEntry),
		order:       list.New(),
		keyGen:      make(map[string]uint64),
		inoToKey:    make(map[uint64]string),
	}
	if resolver == nil {
		dc.sessionID = newDiskSessionID()
	}

	type recoveredFile struct {
		name    string
		diskKey string
		size    int64
		mtime   time.Time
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
			// Remove legacy volatile-ino files (b-*.blk) and stale session-scoped
			// files (v2-s-*.blk) so prior mounts can never collide or waste quota.
			if strings.HasPrefix(name, "b-") || strings.HasPrefix(name, diskFilePrefixV2+diskSessKeyPrefix) {
				_ = os.Remove(filepath.Join(dir, name))
				continue
			}
			diskKey, ok := parseNodeDiskBlockKey(name)
			if !ok {
				continue
			}
			if info, ierr := e.Info(); ierr == nil {
				recovered = append(recovered, recoveredFile{
					name:    name,
					diskKey: diskKey,
					size:    info.Size(),
					mtime:   info.ModTime(),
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
		entry := &diskBlockEntry{name: item.name, diskKey: item.diskKey, size: item.size}
		entry.elem = dc.order.PushFront(entry)
		dc.files[item.name] = entry
		dc.addByKeyLocked(entry)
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

func (dc *diskBlockCache) resolveKey(ino uint64) (string, bool) {
	if dc == nil {
		return "", false
	}
	if dc.resolver != nil {
		nodeID, ok := dc.resolver.ResolveNodeID(ino)
		if !ok || nodeID == "" {
			return "", false
		}
		return nodeDiskKey(nodeID), true
	}
	return fmt.Sprintf("%s%s-%d", diskSessKeyPrefix, dc.sessionID, ino), true
}

func (dc *diskBlockCache) addByKeyLocked(entry *diskBlockEntry) {
	m := dc.byKey[entry.diskKey]
	if m == nil {
		m = make(map[string]*diskBlockEntry)
		dc.byKey[entry.diskKey] = m
	}
	m[entry.name] = entry
}

func (dc *diskBlockCache) delByKeyLocked(entry *diskBlockEntry) {
	if m, ok := dc.byKey[entry.diskKey]; ok {
		delete(m, entry.name)
		if len(m) == 0 {
			delete(dc.byKey, entry.diskKey)
		}
	}
}

func (dc *diskBlockCache) recordInoKeyLocked(ino uint64, diskKey string) {
	if ino == 0 || diskKey == "" {
		return
	}
	if _, exists := dc.inoToKey[ino]; !exists && len(dc.inoToKey) >= maxTrackedDiskInoGens {
		for k, dk := range dc.inoToKey {
			if _, active := dc.byKey[dk]; !active {
				delete(dc.inoToKey, k)
			}
		}
		if len(dc.inoToKey) >= maxTrackedDiskInoGens {
			clear(dc.inoToKey)
		}
	}
	dc.inoToKey[ino] = diskKey
}

func (dc *diskBlockCache) getBuf(pool *blockBufPool, ino uint64, diskKey string, rev int64, blk int64) (*blockBuf, bool) {
	if diskKey == "" {
		return nil, false
	}
	name := diskFileName(diskKey, dc.blockSize, rev, blk)
	f, err := os.Open(filepath.Join(dc.dir, name))
	if err != nil {
		dc.dropMissing(name)
		return nil, false
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil || info.Size() <= 0 || info.Size() > dc.maxBytes || (dc.blockSize > 0 && info.Size() > dc.blockSize) {
		return nil, false
	}
	buf := pool.get(int(info.Size()))
	if _, err := io.ReadFull(f, buf.data); err != nil {
		buf.Release()
		return nil, false
	}
	dc.mu.Lock()
	dc.recordInoKeyLocked(ino, diskKey)
	if entry, ok := dc.files[name]; ok && entry.elem != nil {
		dc.order.MoveToFront(entry.elem)
	}
	dc.mu.Unlock()
	return buf, true
}

func (dc *diskBlockCache) dropMissing(name string) {
	dc.mu.Lock()
	if entry, ok := dc.files[name]; ok {
		delete(dc.files, name)
		dc.delByKeyLocked(entry)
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
}

func (dc *diskBlockCache) put(ino uint64, diskKey string, rev int64, blk int64, data []byte) {
	sz := int64(len(data))
	if diskKey == "" || sz == 0 || sz > dc.maxBytes {
		return
	}
	name := diskFileName(diskKey, dc.blockSize, rev, blk)
	now := time.Now()

	dc.mu.Lock()
	dc.recordInoKeyLocked(ino, diskKey)
	epoch := dc.genEpoch
	gen := dc.keyGen[diskKey]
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
	if dc.genEpoch != epoch || dc.keyGen[diskKey] != gen ||
		(dc.freeRatio > 0 && dc.lastFreeRatioOK && dc.lastFreeRatio < dc.freeRatio) {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return
	}
	dc.recordInoKeyLocked(ino, diskKey)
	if existing, ok := dc.files[name]; ok {
		dc.total -= existing.size
		existing.size = sz
		dc.total += sz
		dc.order.MoveToFront(existing.elem)
	} else {
		entry := &diskBlockEntry{name: name, diskKey: diskKey, size: sz}
		entry.elem = dc.order.PushFront(entry)
		dc.files[name] = entry
		dc.addByKeyLocked(entry)
		dc.total += sz
	}
	dc.evictToMaxLocked()
}

func (dc *diskBlockCache) invalidateInode(ino uint64, diskKey string) {
	dc.mu.Lock()
	var keys [2]string
	nKeys := 0
	if diskKey != "" {
		keys[nKeys] = diskKey
		nKeys++
	}
	if prevKey, ok := dc.inoToKey[ino]; ok {
		delete(dc.inoToKey, ino)
		if prevKey != "" && (nKeys == 0 || keys[0] != prevKey) {
			keys[nKeys] = prevKey
			nKeys++
		}
	}
	if nKeys == 0 {
		dc.mu.Unlock()
		return
	}

	var remove []string
	for i := range nKeys {
		k := keys[i]
		if len(dc.keyGen) >= maxTrackedDiskInoGens {
			dc.genEpoch++
			clear(dc.keyGen)
		}
		dc.keyGen[k]++
		if entries, ok := dc.byKey[k]; ok {
			for name, entry := range entries {
				remove = append(remove, name)
				if entry.elem != nil {
					dc.order.Remove(entry.elem)
					entry.elem = nil
				}
				dc.total -= entry.size
				delete(dc.files, name)
			}
			delete(dc.byKey, k)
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
	dc.delByKeyLocked(entry)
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

func (c *FS) fetchBlock(ctx context.Context, ino uint64, blockIdx int64, recordPerf bool) (*blockBuf, error) {
	now := time.Now()
	writeActive := c.isWriteActive(ino)
	knownRev := c.meta.maxRev(ino)
	if attr, ok := c.meta.getAttr(ino, now); ok && attr.Revision > knownRev {
		knownRev = attr.Revision
	}

	buf, hit, stale := c.data.getRef(ino, blockIdx, knownRev, now)
	if stale {
		c.data.invalidateInode(ino)
	} else if hit {
		if !writeActive {
			if recordPerf {
				c.recordCacheHit("read", true)
			}
			return buf, nil
		}
		buf.Release()
	}

	if recordPerf {
		c.recordCacheHit("read", false)
	}

	return c.fetchBlockUncached(ctx, ino, blockIdx)
}

func (c *FS) fetchBlockUncached(ctx context.Context, ino uint64, blockIdx int64) (*blockBuf, error) {
retry:
	p := c.data.published
	join := false
	if p != nil && blockIdx == 0 {
		_, join = c.publishedFirstBlock(ino)
	}
	c.data.inflightMu.Lock()
	if p != nil && p.stopped {
		c.data.inflightMu.Unlock()
		return nil, inofs.ErrStale
	}
	key := c.data.currentInflightKeyLocked(ino, blockIdx)
	if join {
		if batch := p.flights[key]; batch != nil {
			c.data.inflightMu.Unlock()
			if err := batch.wait(ctx, ino); err != nil {
				return nil, err
			}
			// Recheck L1 under ordinary singleflight ownership. Never retry a batch here.
			goto retry
		}
	}
	if existing, ok := c.data.inflight[key]; ok {
		existing.remaining++
		c.data.inflightMu.Unlock()
		buf, err := c.waitInflight(ctx, existing)
		if errors.Is(err, inofs.ErrLocalCanceled) && ctx.Err() == nil {
			goto retry
		}
		return c.deliverBlock(ctx, key, existing, buf, err)
	}
	flight := &inflightFetch{
		done:      make(chan struct{}),
		remaining: 1,
	}
	c.data.inflight[key] = flight
	c.data.inflightMu.Unlock()

	completed := false
	defer func() {
		if !completed {
			_, _ = c.finishInflight(key, flight, nil, context.Canceled)
		}
	}()

	if c.data.published != nil {
		if file, ok := c.publishedFile(ino); ok {
			flight.published = &file
		}
	}
	resBuf, resErr := c.loadBlockForSingleflight(ctx, key, flight.published)
	completed = true
	buf, err := c.finishInflight(key, flight, resBuf, resErr)
	return c.deliverBlock(ctx, key, flight, buf, err)
}

// A waiter may resume after finishInflight and an intervening revision change.
func (c *FS) deliverBlock(ctx context.Context, key inflightKey, flight *inflightFetch, buf *blockBuf, err error) (*blockBuf, error) {
	if err == nil && c.data.published != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		} else if flight.published == nil || !c.currentPublished(*flight.published, key) {
			err = inofs.ErrConflictRevision
		}
		if err != nil {
			buf.Release()
			return nil, err
		}
	}
	return buf, err
}

func (c *FS) waitInflight(ctx context.Context, existing *inflightFetch) (*blockBuf, error) {
	select {
	case <-existing.done:
		c.data.inflightMu.Lock()
		var outBuf *blockBuf
		if existing.buf != nil {
			outBuf = existing.buf.Retain()
		}
		outErr := existing.err
		existing.remaining--
		if existing.remaining == 0 && existing.buf != nil {
			existing.buf.Release()
			existing.buf = nil
		}
		c.data.inflightMu.Unlock()
		return outBuf, outErr
	case <-ctx.Done():
		c.data.inflightMu.Lock()
		existing.remaining--
		if existing.doneFlag && existing.remaining == 0 && existing.buf != nil {
			existing.buf.Release()
			existing.buf = nil
		}
		c.data.inflightMu.Unlock()
		return nil, ctx.Err()
	}
}

func (c *FS) finishInflight(key inflightKey, flight *inflightFetch, resBuf *blockBuf, resErr error) (*blockBuf, error) {
	c.data.inflightMu.Lock()
	if c.data.inflight[key] == flight {
		delete(c.data.inflight, key)
	}
	flight.doneFlag = true
	flight.buf = resBuf
	flight.err = resErr

	var leaderBuf *blockBuf
	if resBuf != nil {
		leaderBuf = resBuf.Retain()
	}
	flight.remaining--
	if flight.remaining == 0 && flight.buf != nil {
		flight.buf.Release()
		flight.buf = nil
	}
	close(flight.done)
	c.data.inflightMu.Unlock()
	return leaderBuf, resErr
}

var errPublishedPlanAdvanced = fmt.Errorf("published plan advanced: %w", inofs.ErrConflictRevision)

func (c *FS) loadBlockForSingleflight(ctx context.Context, key inflightKey, file *inofs.PublishedRead) (*blockBuf, error) {
	ino := key.ino
	blockIdx := key.blockIdx

	startGen := c.cacheGen.Load()
	now := time.Now()
	writeActive := c.isWriteActive(ino)
	staleCheckRev := c.meta.maxRev(ino)
	var liveAttrRev int64
	var knownSize int64
	if c.data.published != nil {
		if file == nil || !c.currentPublished(*file, key) {
			return nil, inofs.ErrConflictRevision
		}
		staleCheckRev, liveAttrRev, knownSize = file.Revision, file.Revision, file.Size
	} else if attr, ok := c.meta.getAttr(ino, now); ok {
		liveAttrRev = attr.Revision
		if attr.Revision > staleCheckRev {
			staleCheckRev = attr.Revision
		}
		if !writeActive && !attr.Virtual {
			knownSize = attr.Size
		}
	}

	// Re-check L1 after claiming singleflight leadership in case a sibling
	// populated the block just before we acquired inflightMu.
	if buf, hit, stale := c.data.getRef(ino, blockIdx, staleCheckRev, now); hit {
		if !writeActive {
			return buf, nil
		}
		buf.Release()
	} else if stale {
		c.data.invalidateInode(ino)
	}

	// Check L2 disk cache only when a live (non-expired) cached attribute
	// authorizes the revision and no write is active on ino. Historical
	// inoMaxRev survives TTL expiry and must only reject stale L1 blocks,
	// never authorize L2 reads or label newly fetched bytes.
	if !writeActive && liveAttrRev > 0 && c.data.disk != nil {
		if diskKey, ok := c.data.disk.resolveKey(ino); ok {
			if diskBuf, hit := c.data.disk.getBuf(c.data.pool, ino, diskKey, liveAttrRev, blockIdx); hit {
				c.data.putBufL1IfEpoch(ino, blockIdx, liveAttrRev, knownSize, diskBuf, time.Now(), &c.cacheGen, startGen, key.inoGen, key.resetGen)
				return diskBuf, nil
			}
		}
	}

	bs := c.data.blockSize()
	blockOff := blockIdx * bs
	readLen := bs
	if knownSize > blockOff {
		if rem := knownSize - blockOff; rem < readLen {
			readLen = rem
		}
	}
	readBuf := c.data.pool.get(int(readLen))
	n, err := c.Inner.ReadAt(ctx, ino, blockOff, readBuf.data)
	if err != nil {
		readBuf.Release()
		return nil, err
	}
	if file != nil {
		// A successful first plan can advance the snapshot even to an empty file.
		// Reject the old range before testing its length or accepting EOF.
		if !c.currentPublished(*file, key) {
			readBuf.Release()
			if live, ok := c.publishedFile(ino); ok && live.NodeID == file.NodeID && live.Revision > file.Revision {
				return nil, errPublishedPlanAdvanced
			}
			return nil, inofs.ErrConflictRevision
		}
		if knownSize > blockOff && int64(n) != readLen {
			readBuf.Release()
			return nil, inofs.ErrConflictRevision
		}
	}
	if n == 0 {
		readBuf.Release()
		return nil, nil
	}

	resBuf := readBuf
	if classForSize(n) != readBuf.classIdx {
		resBuf = c.data.pool.copyFrom(readBuf.data[:n])
		readBuf.Release()
	} else {
		resBuf.data = resBuf.data[:n:n]
	}

	if !writeActive && !c.isWriteActive(ino) {
		rev := liveAttrRev
		size := knownSize
		revMoved := false
		if file == nil {
			if attr, ok := c.meta.getAttr(ino, time.Now()); ok {
				if attr.Revision > 0 {
					if (rev > 0 && attr.Revision > rev) || (staleCheckRev > 0 && attr.Revision > staleCheckRev) {
						revMoved = true
					} else {
						rev = attr.Revision
					}
				}
				if !attr.Virtual && attr.Size > 0 {
					size = attr.Size
				}
			}
			if !revMoved {
				if maxRev := c.meta.maxRev(ino); maxRev > 0 &&
					((rev > 0 && maxRev > rev) || (staleCheckRev > 0 && maxRev > staleCheckRev)) {
					revMoved = true
				}
			}
		}
		if !revMoved {
			c.data.putBufIfEpoch(ino, blockIdx, rev, size, resBuf, time.Now(), &c.cacheGen, startGen, key.inoGen, key.resetGen)
		}
	}
	return resBuf, nil
}

// orderReadaheadBlocks interleaves blocks round-robin across 4 MiB extent
// stripes so concurrent readahead workers pull distinct 4 MiB S3 objects in
// parallel instead of piling onto the same singleflight object fetch, while
// always dispatching blocks[0] (the immediate next block) first.
func orderReadaheadBlocks(blocks []int64, bs int64) []int64 {
	if len(blocks) <= 2 || bs <= 0 || bs >= readaheadStripeBytes {
		return blocks
	}
	blocksPerStripe := readaheadStripeBytes / bs
	if blocksPerStripe <= 1 {
		return blocks
	}
	firstStripe := blocks[0] / blocksPerStripe
	lastStripe := blocks[len(blocks)-1] / blocksPerStripe
	if firstStripe == lastStripe {
		return blocks
	}

	var stripes [][]int64
	start := 0
	curStripe := firstStripe
	for i := 1; i < len(blocks); i++ {
		s := blocks[i] / blocksPerStripe
		if s != curStripe {
			stripes = append(stripes, blocks[start:i])
			start = i
			curStripe = s
		}
	}
	stripes = append(stripes, blocks[start:])

	out := make([]int64, 0, len(blocks))
	for round := 0; len(out) < len(blocks); round++ {
		for _, st := range stripes {
			if round < len(st) {
				out = append(out, st[round])
			}
		}
	}
	return out
}

func (c *FS) maybeSpawnReadahead(ino uint64, firstBlock, lastBlock int64, lastLen int64) {
	var knownSize int64
	if attr, ok := c.meta.getAttr(ino, time.Now()); ok && !attr.Virtual {
		knownSize = attr.Size
	}
	startBlock, count := c.data.planReadahead(ino, firstBlock, lastBlock, lastLen, knownSize)
	if count <= 0 {
		return
	}

	blocks := make([]int64, 0, count)
	for i := range count {
		blk := startBlock + int64(i)
		if !c.data.hasBlock(ino, blk) && !c.data.isInflight(ino, blk) {
			blocks = append(blocks, blk)
		}
	}
	if len(blocks) == 0 {
		return
	}

	bs := c.data.blockSize()
	blocks = orderReadaheadBlocks(blocks, bs)
	maxWorkers := min(c.cfg.ParallelReadConcurrency, len(blocks))
	if maxWorkers <= 0 {
		maxWorkers = 1
	}

	c.data.raMu.Lock()
	st := c.data.raStates[ino]
	if st == nil {
		st = &readaheadState{eofBlock: math.MaxInt64}
		c.data.raStates[ino] = st
	}
	st.blocks = blocks
	if st.active == 0 {
		st.eofBlock = math.MaxInt64
	}
	need := maxWorkers - st.active
	if need < 0 {
		need = 0
	}
	st.active += need
	c.data.raMu.Unlock()

	if need == 0 {
		return
	}

	spawned := 0
	for range need {
		if !c.spawnBGWithSem(c.readaheadSem, func(ctx context.Context) {
			c.runReadaheadWorker(ctx, ino, bs)
		}) {
			break
		}
		spawned++
	}
	if unspawned := need - spawned; unspawned > 0 {
		c.data.raMu.Lock()
		if cur := c.data.raStates[ino]; cur != nil {
			cur.active -= unspawned
			if cur.active <= 0 {
				delete(c.data.raStates, ino)
			}
		}
		c.data.raMu.Unlock()
	}
}

func (c *FS) runReadaheadWorker(ctx context.Context, ino uint64, bs int64) {
	defer func() {
		c.data.raMu.Lock()
		if st := c.data.raStates[ino]; st != nil {
			st.active--
			if st.active <= 0 {
				delete(c.data.raStates, ino)
			}
		}
		c.data.raMu.Unlock()
	}()

	for {
		if ctx.Err() != nil {
			return
		}
		c.data.raMu.Lock()
		st := c.data.raStates[ino]
		var blk int64
		var ok bool
		for st != nil && len(st.blocks) > 0 {
			cand := st.blocks[0]
			st.blocks = st.blocks[1:]
			if cand < st.eofBlock {
				blk = cand
				ok = true
				break
			}
		}
		c.data.raMu.Unlock()
		if !ok {
			return
		}
		if c.isWriteActive(ino) {
			c.data.clearReadaheadBlocks(ino)
			return
		}
		if c.cfg.Budget != nil && !c.cfg.Budget.CanFit(bs) {
			c.data.clearReadaheadBlocks(ino)
			return
		}
		if c.data.hasBlock(ino, blk) || c.data.isInflight(ino, blk) {
			continue
		}
		buf, err := c.fetchBlock(ctx, ino, blk, false)
		if err != nil {
			c.data.clearReadaheadBlocks(ino)
			return
		}
		n := int64(buf.Len())
		buf.Release()
		if n < bs {
			c.data.raMu.Lock()
			if st := c.data.raStates[ino]; st != nil && blk < st.eofBlock {
				st.eofBlock = blk
			}
			c.data.raMu.Unlock()
		}
	}
}

func (c *FS) maybeSpawnReadDirPrefetch(entries []inofs.DirEntry, startGen uint64) {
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
	var files []inofs.PublishedRead
	var totalBytes int64
	for _, entry := range entries {
		if len(inos)+len(files) >= c.cfg.PrefetchMaxFiles {
			break
		}
		if entry.Attr == nil || entry.Attr.Kind != inofs.KindRegular {
			continue
		}
		sz := entry.Attr.Size
		if sz <= 0 || sz > maxFile {
			continue
		}
		var file inofs.PublishedRead
		if c.data.published != nil {
			file, ok = c.publishedFile(entry.Ino)
			if !ok || file.Size != sz || file.Revision != entry.Attr.Revision || c.hasPublished(file) {
				continue
			}
		} else if c.data.hasBlock(entry.Ino, 0) {
			continue
		}
		if c.cfg.PrefetchMaxBytes > 0 && totalBytes+sz > c.cfg.PrefetchMaxBytes {
			break
		}
		totalBytes += sz
		if c.data.published != nil {
			files = append(files, file)
		} else {
			inos = append(inos, entry.Ino)
		}
	}
	if len(files) > 0 {
		_, _, _ = c.startPublished(inofs.PublishedRead{}, files, startGen, nil)
		return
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
