package remote

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/inofs/internal/diskutil"
)

/* Immutable Content-Addressed BlockKey L2 Disk Cache */

const (
	blockFreeCheckInterval   = time.Second
	blockFreeCheckEveryPut   = 16
	maxPresignedErrBodyBytes = 64 << 10

	blockExtRaw        = ".blk"
	blockExtCRC        = ".blkc"
	blockCRCHeaderSize = 16
	blockCRCVersion    = uint16(1)
	blockCRCFlagsNone  = uint16(0)
)

var (
	// blockCacheFreeRatioFn probes host free-space ratio for blockCache.
	// Tests may replace this hook before constructing FS to simulate low disk space.
	blockCacheFreeRatioFn = diskutil.FreeRatio

	blockCRCMagic = [4]byte{'D', '9', 'B', 'K'}
	crc32cTable   = crc32.MakeTable(crc32.Castagnoli)

	crcVerifyBufPool = sync.Pool{
		New: func() any {
			buf := make([]byte, 64<<10)
			return &buf
		},
	}

	errBlockTooLarge    = errors.New("remote: presigned block exceeds max block size")
	errBlockCorrupt     = errors.New("remote: cached block failed integrity check")
	errBlockCacheClosed = errors.New("remote: block cache closed")
)

type blockCacheOptions struct {
	dirs        []string
	maxBytes    int64
	freeRatio   float64
	maxOpenFDs  int
	verifyCRC   bool
	freeRatioFn func(string) (float64, bool)
}

type blockCacheEntry struct {
	hash        string
	relPath     string
	dirIdx      int
	diskSize    int64
	payloadSize int64
	elem        *list.Element
}

type blockDirState struct {
	dir              string
	total            int64
	putsSinceCheck   int
	lastFreeCheck    time.Time
	lastFreeRatio    float64
	lastFreeRatioOK  bool
	lastCheckedTotal int64
}

type openBlockFD struct {
	f           *os.File
	hash        string
	path        string
	payloadSize int64
	crc32c      uint32
	refs        atomic.Int32
	closed      atomic.Bool
	lruElem     *list.Element
}

type blockFlight struct {
	done chan struct{}
	data []byte
	err  error
}

type blockCache struct {
	dirs        []string
	maxBytes    int64
	freeRatio   float64
	maxOpenFDs  int
	verifyCRC   bool
	ext         string
	freeRatioFn func(string) (float64, bool)
	tmpSeq      atomic.Uint64

	// Lock ordering: always acquire mu before fdMu when both are held.
	mu        sync.Mutex
	closed    bool
	entries   map[string]*blockCacheEntry
	order     *list.List
	total     int64
	dirStates []blockDirState

	fdMu     sync.Mutex
	fdClosed bool
	fdMap    map[string]*openBlockFD
	fdLRU    *list.List

	inflightMu sync.Mutex
	inflight   map[string]*blockFlight
}

func openBlockCache(dir string, maxBytes int64, freeRatio float64) (*blockCache, error) {
	return openBlockCacheWithOptions(blockCacheOptions{
		dirs:        normalizeBlockCacheDirs(dir, nil),
		maxBytes:    maxBytes,
		freeRatio:   freeRatio,
		maxOpenFDs:  defaultBlockCacheMaxOpenFDs,
		verifyCRC:   false,
		freeRatioFn: blockCacheFreeRatioFn,
	})
}

func openBlockCacheWithOptions(opts blockCacheOptions) (*blockCache, error) {
	dirs := normalizeBlockCacheDirs("", opts.dirs)
	if len(dirs) == 0 {
		return nil, errors.New("remote: block cache requires at least one directory")
	}
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	freeRatio := opts.freeRatio
	if freeRatio < 0 {
		freeRatio = 0
	}
	maxOpenFDs := opts.maxOpenFDs
	if maxOpenFDs == 0 {
		maxOpenFDs = defaultBlockCacheMaxOpenFDs
	} else if maxOpenFDs < 0 {
		maxOpenFDs = 0
	}
	freeRatioFn := opts.freeRatioFn
	if freeRatioFn == nil {
		freeRatioFn = blockCacheFreeRatioFn
	}
	ext := blockExtRaw
	if opts.verifyCRC {
		ext = blockExtCRC
	}

	dirStates := make([]blockDirState, len(dirs))
	for i, d := range dirs {
		dirStates[i] = blockDirState{dir: d}
	}

	bc := &blockCache{
		dirs:        dirs,
		maxBytes:    opts.maxBytes,
		freeRatio:   freeRatio,
		maxOpenFDs:  maxOpenFDs,
		verifyCRC:   opts.verifyCRC,
		ext:         ext,
		freeRatioFn: freeRatioFn,
		entries:     make(map[string]*blockCacheEntry),
		order:       list.New(),
		dirStates:   dirStates,
		fdMap:       make(map[string]*openBlockFD),
		fdLRU:       list.New(),
		inflight:    make(map[string]*blockFlight),
	}

	type recoveredBlock struct {
		hash        string
		relPath     string
		dirIdx      int
		diskSize    int64
		payloadSize int64
		mtime       time.Time
	}
	var recovered []recoveredBlock
	for dirIdx, dir := range dirs {
		_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil || d.IsDir() {
				return nil
			}
			name := d.Name()
			if strings.Contains(name, ".tmp.") {
				_ = os.Remove(path)
				return nil
			}
			if !strings.HasSuffix(name, ext) {
				return nil
			}
			hash := strings.TrimSuffix(name, ext)
			if !isHexSHA256(hash) {
				return nil
			}
			rel, rerr := filepath.Rel(dir, path)
			if rerr != nil || rel != blockCacheRelPathWithExt(hash, ext) {
				return nil
			}
			info, ierr := d.Info()
			if ierr != nil {
				return nil
			}
			diskSize := info.Size()
			payloadSize := diskSize
			if opts.verifyCRC {
				if diskSize <= blockCRCHeaderSize {
					_ = os.Remove(path)
					return nil
				}
				payloadSize = diskSize - blockCRCHeaderSize
			} else if diskSize <= 0 {
				_ = os.Remove(path)
				return nil
			}
			recovered = append(recovered, recoveredBlock{
				hash:        hash,
				relPath:     rel,
				dirIdx:      dirIdx,
				diskSize:    diskSize,
				payloadSize: payloadSize,
				mtime:       info.ModTime(),
			})
			return nil
		})
	}

	sort.Slice(recovered, func(i, j int) bool {
		if recovered[i].mtime.Equal(recovered[j].mtime) {
			if recovered[i].hash == recovered[j].hash {
				return recovered[i].dirIdx < recovered[j].dirIdx
			}
			return recovered[i].hash < recovered[j].hash
		}
		return recovered[i].mtime.Before(recovered[j].mtime)
	})

	bc.mu.Lock()
	for _, item := range recovered {
		if dup, exists := bc.entries[item.hash]; exists {
			bc.removeEntryLocked(dup)
		}
		entry := &blockCacheEntry{
			hash:        item.hash,
			relPath:     item.relPath,
			dirIdx:      item.dirIdx,
			diskSize:    item.diskSize,
			payloadSize: item.payloadSize,
		}
		entry.elem = bc.order.PushFront(entry)
		bc.entries[item.hash] = entry
		bc.addTotalLocked(item.dirIdx, item.diskSize)
	}
	bc.evictToMaxLocked()
	if bc.freeRatio > 0 && bc.freeRatioFn != nil {
		now := time.Now()
		for dirIdx := range bc.dirStates {
			ds := &bc.dirStates[dirIdx]
			ratio, ok := bc.freeRatioFn(ds.dir)
			ds.lastFreeCheck = now
			ds.lastFreeRatio = ratio
			ds.lastFreeRatioOK = ok
			if ok && ratio < bc.freeRatio {
				bc.evictForFreeSpaceLocked(dirIdx)
			}
			ds.lastCheckedTotal = ds.total
		}
	} else {
		for dirIdx := range bc.dirStates {
			bc.dirStates[dirIdx].lastCheckedTotal = bc.dirStates[dirIdx].total
		}
	}
	bc.mu.Unlock()
	return bc, nil
}

func blockCacheDigest(blockKey string) ([sha256.Size]byte, string) {
	sum := sha256.Sum256([]byte(blockKey))
	return sum, hex.EncodeToString(sum[:])
}

func blockCacheHash(blockKey string) string {
	_, hash := blockCacheDigest(blockKey)
	return hash
}

func blockCacheRelPathWithExt(hash, ext string) string {
	return filepath.Join(hash[:2], hash[2:4], hash+ext)
}

func (bc *blockCache) dirIdxForSum(sum [sha256.Size]byte) int {
	if len(bc.dirs) <= 1 {
		return 0
	}
	return int(binary.BigEndian.Uint32(sum[:4]) % uint32(len(bc.dirs)))
}

func (bc *blockCache) entryPathLocked(entry *blockCacheEntry) string {
	return filepath.Join(bc.dirs[entry.dirIdx], entry.relPath)
}

func (bc *blockCache) addTotalLocked(dirIdx int, diskSize int64) {
	bc.total += diskSize
	if dirIdx >= 0 && dirIdx < len(bc.dirStates) {
		bc.dirStates[dirIdx].total += diskSize
	}
}

func (bc *blockCache) subTotalLocked(dirIdx int, diskSize int64) {
	bc.total -= diskSize
	if bc.total < 0 {
		bc.total = 0
	}
	if dirIdx >= 0 && dirIdx < len(bc.dirStates) {
		ds := &bc.dirStates[dirIdx]
		ds.total -= diskSize
		if ds.total < 0 {
			ds.total = 0
		}
		if ds.total < ds.lastCheckedTotal {
			ds.lastCheckedTotal = ds.total
		}
	}
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func encodeBlockCRCHeader(payload []byte) [blockCRCHeaderSize]byte {
	var hdr [blockCRCHeaderSize]byte
	copy(hdr[0:4], blockCRCMagic[:])
	binary.BigEndian.PutUint16(hdr[4:6], blockCRCVersion)
	binary.BigEndian.PutUint16(hdr[6:8], blockCRCFlagsNone)
	binary.BigEndian.PutUint32(hdr[8:12], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[12:16], crc32.Checksum(payload, crc32cTable))
	return hdr
}

func verifyBlockCRCHeader(hdr []byte, expectedPayloadSize int64) (uint32, error) {
	if len(hdr) != blockCRCHeaderSize {
		return 0, errBlockCorrupt
	}
	if hdr[0] != blockCRCMagic[0] || hdr[1] != blockCRCMagic[1] ||
		hdr[2] != blockCRCMagic[2] || hdr[3] != blockCRCMagic[3] {
		return 0, errBlockCorrupt
	}
	if binary.BigEndian.Uint16(hdr[4:6]) != blockCRCVersion {
		return 0, errBlockCorrupt
	}
	if binary.BigEndian.Uint16(hdr[6:8]) != blockCRCFlagsNone {
		return 0, errBlockCorrupt
	}
	if int64(binary.BigEndian.Uint32(hdr[8:12])) != expectedPayloadSize {
		return 0, errBlockCorrupt
	}
	return binary.BigEndian.Uint32(hdr[12:16]), nil
}

func verifyBlockCRCFile(f *os.File, expectedPayloadSize int64) (uint32, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() != blockCRCHeaderSize+expectedPayloadSize {
		return 0, errBlockCorrupt
	}
	var hdr [blockCRCHeaderSize]byte
	if n, err := f.ReadAt(hdr[:], 0); err != nil || n != blockCRCHeaderSize {
		return 0, errBlockCorrupt
	}
	wantCRC, err := verifyBlockCRCHeader(hdr[:], expectedPayloadSize)
	if err != nil {
		return 0, err
	}
	h := crc32.New(crc32cTable)
	bufPtr := crcVerifyBufPool.Get().(*[]byte)
	defer crcVerifyBufPool.Put(bufPtr)
	sr := io.NewSectionReader(f, blockCRCHeaderSize, expectedPayloadSize)
	n, err := io.CopyBuffer(h, sr, *bufPtr)
	if err != nil || n != expectedPayloadSize {
		return 0, errBlockCorrupt
	}
	if h.Sum32() != wantCRC {
		return 0, errBlockCorrupt
	}
	return wantCRC, nil
}

func writeBlockFileAtomic(tmpPath string, verifyCRC bool, data []byte) error {
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	var writeErr error
	if verifyCRC {
		hdr := encodeBlockCRCHeader(data)
		if _, err := f.Write(hdr[:]); err != nil {
			writeErr = err
		}
	}
	if writeErr == nil {
		if _, err := f.Write(data); err != nil {
			writeErr = err
		}
	}
	closeErr := f.Close()
	if writeErr != nil {
		_ = os.Remove(tmpPath)
		return writeErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return closeErr
	}
	return nil
}

func releaseFD(bfd *openBlockFD) {
	if bfd == nil {
		return
	}
	if bfd.refs.Add(-1) == 0 && bfd.closed.CompareAndSwap(false, true) {
		_ = bfd.f.Close()
	}
}

func (bc *blockCache) detachFD(hash string) *openBlockFD {
	bc.fdMu.Lock()
	bfd, ok := bc.fdMap[hash]
	if ok {
		delete(bc.fdMap, hash)
		if bfd.lruElem != nil {
			bc.fdLRU.Remove(bfd.lruElem)
			bfd.lruElem = nil
		}
	}
	bc.fdMu.Unlock()
	return bfd
}

func (bc *blockCache) acquireFD(entry *blockCacheEntry, fullPath string) (*openBlockFD, error) {
	hash := entry.hash
	payloadSize := entry.payloadSize

	if bc.maxOpenFDs > 0 {
		var stale *openBlockFD
		bc.fdMu.Lock()
		if bc.fdClosed {
			bc.fdMu.Unlock()
			return nil, errBlockCacheClosed
		}
		if bfd, ok := bc.fdMap[hash]; ok {
			if bfd.path == fullPath && bfd.payloadSize == payloadSize {
				bc.fdLRU.MoveToFront(bfd.lruElem)
				bfd.refs.Add(1)
				bc.fdMu.Unlock()
				return bfd, nil
			}
			delete(bc.fdMap, hash)
			if bfd.lruElem != nil {
				bc.fdLRU.Remove(bfd.lruElem)
				bfd.lruElem = nil
			}
			stale = bfd
		}
		bc.fdMu.Unlock()
		releaseFD(stale)
	} else {
		bc.fdMu.Lock()
		closed := bc.fdClosed
		bc.fdMu.Unlock()
		if closed {
			return nil, errBlockCacheClosed
		}
	}

	f, err := os.Open(fullPath)
	if err != nil {
		return nil, err
	}

	var verifiedCRC uint32
	if bc.verifyCRC {
		crcVal, verr := verifyBlockCRCFile(f, payloadSize)
		if verr != nil {
			_ = f.Close()
			return nil, verr
		}
		verifiedCRC = crcVal
	}

	if bc.maxOpenFDs <= 0 {
		bfd := &openBlockFD{
			f:           f,
			hash:        hash,
			path:        fullPath,
			payloadSize: payloadSize,
			crc32c:      verifiedCRC,
		}
		bfd.refs.Store(1)
		return bfd, nil
	}

	var evicted []*openBlockFD
	bc.mu.Lock()
	stillPresent := !bc.closed && bc.entries[hash] == entry
	bc.fdMu.Lock()
	if bc.fdClosed {
		bc.fdMu.Unlock()
		bc.mu.Unlock()
		_ = f.Close()
		return nil, errBlockCacheClosed
	}
	if !stillPresent {
		bc.fdMu.Unlock()
		bc.mu.Unlock()
		bfd := &openBlockFD{
			f:           f,
			hash:        hash,
			path:        fullPath,
			payloadSize: payloadSize,
			crc32c:      verifiedCRC,
		}
		bfd.refs.Store(1)
		return bfd, nil
	}
	if existing, ok := bc.fdMap[hash]; ok && existing.path == fullPath && existing.payloadSize == payloadSize {
		bc.fdLRU.MoveToFront(existing.lruElem)
		existing.refs.Add(1)
		bc.fdMu.Unlock()
		bc.mu.Unlock()
		_ = f.Close()
		return existing, nil
	}
	if existing, ok := bc.fdMap[hash]; ok {
		delete(bc.fdMap, hash)
		if existing.lruElem != nil {
			bc.fdLRU.Remove(existing.lruElem)
			existing.lruElem = nil
		}
		evicted = append(evicted, existing)
	}

	bfd := &openBlockFD{
		f:           f,
		hash:        hash,
		path:        fullPath,
		payloadSize: payloadSize,
		crc32c:      verifiedCRC,
	}
	// Hold 1 ref for the FD pool and 1 ref for the caller.
	bfd.refs.Store(2)
	bfd.lruElem = bc.fdLRU.PushFront(bfd)
	bc.fdMap[hash] = bfd
	for len(bc.fdMap) > bc.maxOpenFDs {
		back := bc.fdLRU.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*openBlockFD)
		bc.fdLRU.Remove(back)
		victim.lruElem = nil
		delete(bc.fdMap, victim.hash)
		evicted = append(evicted, victim)
	}
	bc.fdMu.Unlock()
	bc.mu.Unlock()

	for _, v := range evicted {
		releaseFD(v)
	}
	return bfd, nil
}

// Close releases and closes all pooled block file descriptors. Any in-flight
// pread finishes safely and closes its descriptor upon release.
func (bc *blockCache) Close() {
	if bc == nil {
		return
	}
	bc.mu.Lock()
	bc.closed = true
	bc.fdMu.Lock()
	bc.fdClosed = true
	evicted := make([]*openBlockFD, 0, len(bc.fdMap))
	for hash, bfd := range bc.fdMap {
		delete(bc.fdMap, hash)
		bfd.lruElem = nil
		evicted = append(evicted, bfd)
	}
	bc.fdLRU.Init()
	bc.fdMu.Unlock()
	bc.mu.Unlock()

	for _, bfd := range evicted {
		releaseFD(bfd)
	}
}

func (bc *blockCache) Has(blockKey string) bool {
	if bc == nil || blockKey == "" {
		return false
	}
	hash := blockCacheHash(blockKey)
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if bc.closed {
		return false
	}
	_, ok := bc.entries[hash]
	return ok
}

func (bc *blockCache) ReadRange(blockKey string, objOff, length int64, dst []byte) bool {
	if bc == nil || blockKey == "" || objOff < 0 || length < 0 || int64(len(dst)) < length {
		return false
	}
	if length == 0 {
		return bc.Has(blockKey)
	}
	return bc.readRangeHash(blockCacheHash(blockKey), objOff, length, dst)
}

func (bc *blockCache) readRangeHash(hash string, objOff, length int64, dst []byte) bool {
	bc.mu.Lock()
	if bc.closed {
		bc.mu.Unlock()
		return false
	}
	entry, ok := bc.entries[hash]
	if !ok || objOff+length > entry.payloadSize {
		bc.mu.Unlock()
		return false
	}
	bc.order.MoveToFront(entry.elem)
	fullPath := bc.entryPathLocked(entry)
	payloadSize := entry.payloadSize
	bc.mu.Unlock()

	bfd, err := bc.acquireFD(entry, fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			bc.dropMissing(hash, entry)
		} else if errors.Is(err, errBlockCorrupt) {
			bc.evictCorrupt(hash, entry)
		}
		return false
	}
	defer func() {
		releaseFD(bfd)
	}()

	readOff := objOff
	if bc.verifyCRC {
		var hdr [blockCRCHeaderSize]byte
		hn, herr := bfd.f.ReadAt(hdr[:], 0)
		if herr != nil || hn != blockCRCHeaderSize {
			releaseFD(bfd)
			bfd = nil
			bc.evictCorrupt(hash, entry)
			return false
		}
		hdrCRC, verr := verifyBlockCRCHeader(hdr[:], payloadSize)
		if verr != nil || hdrCRC != bfd.crc32c {
			releaseFD(bfd)
			bfd = nil
			bc.evictCorrupt(hash, entry)
			return false
		}
		readOff = blockCRCHeaderSize + objOff
	}

	n, err := bfd.f.ReadAt(dst[:length], readOff)
	if err != nil || int64(n) != length {
		releaseFD(bfd)
		bfd = nil
		if bc.verifyCRC || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			bc.evictCorrupt(hash, entry)
		}
		return false
	}
	if bc.verifyCRC && objOff == 0 && length == payloadSize {
		if crc32.Checksum(dst[:length], crc32cTable) != bfd.crc32c {
			releaseFD(bfd)
			bfd = nil
			bc.evictCorrupt(hash, entry)
			return false
		}
	}
	return true
}

func (bc *blockCache) readFull(blockKey string) ([]byte, bool) {
	if bc == nil || blockKey == "" {
		return nil, false
	}
	hash := blockCacheHash(blockKey)

	bc.mu.Lock()
	if bc.closed {
		bc.mu.Unlock()
		return nil, false
	}
	entry, ok := bc.entries[hash]
	if !ok || entry.payloadSize <= 0 {
		bc.mu.Unlock()
		return nil, false
	}
	payloadSize := entry.payloadSize
	bc.mu.Unlock()

	buf := make([]byte, payloadSize)
	if !bc.readRangeHash(hash, 0, payloadSize, buf) {
		return nil, false
	}
	return buf, true
}

func (bc *blockCache) dropMissing(hash string, expected *blockCacheEntry) {
	var victimFD *openBlockFD
	bc.mu.Lock()
	if cur, ok := bc.entries[hash]; ok && cur == expected {
		delete(bc.entries, hash)
		if cur.elem != nil {
			bc.order.Remove(cur.elem)
			cur.elem = nil
		}
		bc.subTotalLocked(cur.dirIdx, cur.diskSize)
		victimFD = bc.detachFD(hash)
	}
	bc.mu.Unlock()
	releaseFD(victimFD)
}

func (bc *blockCache) evictCorrupt(hash string, expected *blockCacheEntry) {
	var (
		victimFD   *openBlockFD
		removePath string
	)
	bc.mu.Lock()
	if cur, ok := bc.entries[hash]; ok && cur == expected {
		delete(bc.entries, hash)
		if cur.elem != nil {
			bc.order.Remove(cur.elem)
			cur.elem = nil
		}
		bc.subTotalLocked(cur.dirIdx, cur.diskSize)
		removePath = bc.entryPathLocked(cur)
		victimFD = bc.detachFD(hash)
	}
	bc.mu.Unlock()

	releaseFD(victimFD)
	if removePath != "" {
		_ = os.Remove(removePath)
	}
}

func (bc *blockCache) Put(blockKey string, data []byte) bool {
	if bc == nil || blockKey == "" {
		return false
	}
	payloadSize := int64(len(data))
	if payloadSize == 0 {
		return false
	}
	if bc.verifyCRC && uint64(payloadSize) > math.MaxUint32 {
		return false
	}
	diskSize := payloadSize
	if bc.verifyCRC {
		diskSize += blockCRCHeaderSize
	}
	if diskSize > bc.maxBytes {
		return false
	}
	sum, hash := blockCacheDigest(blockKey)
	dirIdx := bc.dirIdxForSum(sum)
	relPath := blockCacheRelPathWithExt(hash, bc.ext)
	now := time.Now()

	bc.mu.Lock()
	if bc.closed {
		bc.mu.Unlock()
		return false
	}
	if existing, ok := bc.entries[hash]; ok && existing.payloadSize == payloadSize && existing.diskSize == diskSize {
		bc.order.MoveToFront(existing.elem)
		bc.mu.Unlock()
		return true
	}
	ds := &bc.dirStates[dirIdx]
	if bc.freeRatio > 0 && bc.freeRatioFn != nil {
		var prevDirSize int64
		if existing, ok := bc.entries[hash]; ok && existing.dirIdx == dirIdx {
			prevDirSize = existing.diskSize
		}
		projectedDirTotal := min(ds.total-prevDirSize+diskSize, bc.maxBytes)
		if projectedDirTotal < 0 {
			projectedDirTotal = 0
		}
		needCheck := ds.lastFreeCheck.IsZero() ||
			projectedDirTotal > ds.lastCheckedTotal ||
			ds.putsSinceCheck >= blockFreeCheckEveryPut ||
			now.Sub(ds.lastFreeCheck) >= blockFreeCheckInterval ||
			(ds.lastFreeRatioOK && ds.lastFreeRatio < bc.freeRatio)
		if needCheck {
			ratio, ok := bc.freeRatioFn(ds.dir)
			ds.lastFreeCheck = now
			ds.putsSinceCheck = 0
			ds.lastFreeRatio = ratio
			ds.lastFreeRatioOK = ok
			if ok && ratio < bc.freeRatio {
				bc.evictForFreeSpaceLocked(dirIdx)
				ds.lastCheckedTotal = ds.total
				bc.mu.Unlock()
				return false
			}
			ds.lastCheckedTotal = projectedDirTotal
		} else {
			ds.putsSinceCheck++
		}
	}
	bc.mu.Unlock()

	dstPath := filepath.Join(bc.dirs[dirIdx], relPath)
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return false
	}
	tmpPath := fmt.Sprintf("%s.tmp.%d", dstPath, bc.tmpSeq.Add(1))
	if err := writeBlockFileAtomic(tmpPath, bc.verifyCRC, data); err != nil {
		return false
	}

	bc.mu.Lock()
	defer bc.mu.Unlock()
	if bc.closed {
		_ = os.Remove(tmpPath)
		return false
	}
	ds = &bc.dirStates[dirIdx]
	if bc.freeRatio > 0 && ds.lastFreeRatioOK && ds.lastFreeRatio < bc.freeRatio {
		_ = os.Remove(tmpPath)
		return false
	}
	if existing, ok := bc.entries[hash]; ok && existing.payloadSize == payloadSize && existing.diskSize == diskSize {
		_ = os.Remove(tmpPath)
		bc.order.MoveToFront(existing.elem)
		return true
	}
	if existing, ok := bc.entries[hash]; ok {
		releaseFD(bc.detachFD(hash))
		if existing.dirIdx != dirIdx {
			_ = os.Remove(bc.entryPathLocked(existing))
		}
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return false
	}
	if existing, ok := bc.entries[hash]; ok {
		bc.subTotalLocked(existing.dirIdx, existing.diskSize)
		existing.dirIdx = dirIdx
		existing.relPath = relPath
		existing.diskSize = diskSize
		existing.payloadSize = payloadSize
		bc.addTotalLocked(dirIdx, diskSize)
		bc.order.MoveToFront(existing.elem)
	} else {
		entry := &blockCacheEntry{
			hash:        hash,
			relPath:     relPath,
			dirIdx:      dirIdx,
			diskSize:    diskSize,
			payloadSize: payloadSize,
		}
		entry.elem = bc.order.PushFront(entry)
		bc.entries[hash] = entry
		bc.addTotalLocked(dirIdx, diskSize)
	}
	bc.evictToMaxLocked()
	return true
}

func (bc *blockCache) fetchSingleflight(
	ctx context.Context,
	blockKey string,
	fetch func(ctx context.Context) ([]byte, error),
) ([]byte, error) {
	for {
		bc.inflightMu.Lock()
		if existing, ok := bc.inflight[blockKey]; ok {
			bc.inflightMu.Unlock()
			select {
			case <-existing.done:
				if existing.err != nil && ctx.Err() == nil &&
					(errors.Is(existing.err, context.Canceled) || errors.Is(existing.err, context.DeadlineExceeded)) {
					continue
				}
				return existing.data, existing.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		flight := &blockFlight{done: make(chan struct{})}
		bc.inflight[blockKey] = flight
		bc.inflightMu.Unlock()

		data, err := func() ([]byte, error) {
			defer func() {
				bc.inflightMu.Lock()
				delete(bc.inflight, blockKey)
				bc.inflightMu.Unlock()
				close(flight.done)
			}()
			if cached, ok := bc.readFull(blockKey); ok {
				flight.data = cached
				return cached, nil
			}
			d, ferr := fetch(ctx)
			if ferr == nil && len(d) > 0 {
				bc.Put(blockKey, d)
			}
			flight.data = d
			flight.err = ferr
			return d, ferr
		}()
		return data, err
	}
}

func (bc *blockCache) evictToMaxLocked() {
	for bc.total > bc.maxBytes && bc.order.Len() > 0 {
		back := bc.order.Back()
		if back == nil {
			break
		}
		bc.removeEntryLocked(back.Value.(*blockCacheEntry))
	}
}

func (bc *blockCache) evictForFreeSpaceLocked(dirIdx int) {
	if dirIdx < 0 || dirIdx >= len(bc.dirStates) || bc.freeRatioFn == nil {
		return
	}
	ds := &bc.dirStates[dirIdx]
	for elem := bc.order.Back(); elem != nil; {
		prev := elem.Prev()
		entry := elem.Value.(*blockCacheEntry)
		if entry.dirIdx != dirIdx {
			elem = prev
			continue
		}
		bc.removeEntryLocked(entry)
		ratio, ok := bc.freeRatioFn(ds.dir)
		ds.lastFreeRatio = ratio
		ds.lastFreeRatioOK = ok
		ds.lastFreeCheck = time.Now()
		if !ok || ratio >= bc.freeRatio {
			break
		}
		elem = prev
	}
}

func (bc *blockCache) removeEntryLocked(entry *blockCacheEntry) {
	if entry == nil {
		return
	}
	delete(bc.entries, entry.hash)
	if entry.elem != nil {
		bc.order.Remove(entry.elem)
		entry.elem = nil
	}
	bc.subTotalLocked(entry.dirIdx, entry.diskSize)
	victimFD := bc.detachFD(entry.hash)
	releaseFD(victimFD)
	_ = os.Remove(bc.entryPathLocked(entry))
}

func (bc *blockCache) stats() (count int, totalBytes int64) {
	if bc == nil {
		return 0, 0
	}
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return len(bc.entries), bc.total
}

func (bc *blockCache) openFDCount() int {
	if bc == nil {
		return 0
	}
	bc.fdMu.Lock()
	defer bc.fdMu.Unlock()
	return len(bc.fdMap)
}

func (bc *blockCache) dirCounts() []int {
	if bc == nil {
		return nil
	}
	bc.mu.Lock()
	defer bc.mu.Unlock()
	counts := make([]int, len(bc.dirs))
	for _, entry := range bc.entries {
		if entry.dirIdx >= 0 && entry.dirIdx < len(counts) {
			counts[entry.dirIdx]++
		}
	}
	return counts
}

/* Direct Presigned Full-Block HTTP Fetcher */

func newPresignedHTTPClient() *http.Client {
	var transport *http.Transport
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = t.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 64
	transport.TLSHandshakeTimeout = 15 * time.Second
	transport.ResponseHeaderTimeout = 60 * time.Second
	transport.IdleConnTimeout = 90 * time.Second
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 0 && (req.URL.Scheme != via[0].URL.Scheme || req.URL.Host != via[0].URL.Host) {
				req.Header.Del("Authorization")
				req.Header.Del("X-Dat9-Actor")
			}
			if len(via) >= 10 {
				return errors.New("too many redirects")
			}
			return nil
		},
	}
}

func (f *FS) fetchPresignedBlock(
	ctx context.Context,
	presignedURL string,
	headers map[string]string,
	maxBytes int64,
) ([]byte, error) {
	if presignedURL == "" {
		return nil, errors.New("v2/meta presigned block GET: URL is required")
	}
	if maxBytes <= 0 {
		maxBytes = defaultMaxBlockSize
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, presignedURL, nil)
	if err != nil {
		return nil, fmt.Errorf("v2/meta presigned block GET: create request: %w", redactPresignedErr(err))
	}
	for k, v := range headers {
		if isForbiddenBlockHeader(k) {
			continue
		}
		req.Header.Set(k, v)
	}

	httpClient := f.presignedHTTP
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("v2/meta presigned block GET: %w", redactPresignedErr(err))
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
		if rerr != nil {
			return nil, fmt.Errorf("v2/meta presigned block GET read: %w", rerr)
		}
		if int64(len(data)) > maxBytes {
			return nil, errBlockTooLarge
		}
		return data, nil
	case http.StatusForbidden:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxPresignedErrBodyBytes))
		return nil, fmt.Errorf("v2/meta presigned block GET: HTTP 403: %s (presign expired)", string(body))
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxPresignedErrBodyBytes))
		return nil, fmt.Errorf("v2/meta presigned block GET: HTTP %d: %s", resp.StatusCode, string(body))
	}
}

func isForbiddenBlockHeader(key string) bool {
	return strings.EqualFold(key, "host") ||
		strings.EqualFold(key, "authorization") ||
		strings.EqualFold(key, "x-dat9-actor") ||
		strings.EqualFold(key, "range")
}

func redactPresignedErr(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	cleanURL := urlErr.URL
	if i := strings.IndexByte(cleanURL, '?'); i >= 0 {
		cleanURL = cleanURL[:i] + "?[redacted]"
	}
	return &url.Error{Op: urlErr.Op, URL: cleanURL, Err: urlErr.Err}
}
