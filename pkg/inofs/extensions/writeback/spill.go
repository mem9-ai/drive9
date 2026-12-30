package writeback

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/internal/diskutil"
)

/* Spill-to-Disk Store and Refcounted Spill Files */

const (
	spillDiskCheckInterval      = time.Second
	maxSpillWaitTransientErrors = 5
	spillTransientRetryBase     = 50 * time.Millisecond
	spillTransientRetryCap      = 500 * time.Millisecond
)

var errSpillFrozen = errors.New("writeback: spill file frozen")

// spillStore manages per-inode spilled dirty write buffers under WriteCacheDir
// while enforcing both a total byte cap (WriteCacheSizeMB) and a host
// filesystem free-space ratio guard (WriteCacheFreeRatio).
type spillStore struct {
	dir       string
	maxBytes  int64
	freeRatio float64
	logger    *zap.Logger

	seq       atomic.Uint64
	usedBytes atomic.Int64
	waiters   atomic.Int32
	releasing sync.WaitGroup // successful flushes releasing their final spill references

	lastDiskCheck    atomic.Int64
	cachedFreeBytes  atomic.Int64
	cachedTotalBytes atomic.Int64
	diskSpaceFn      func(string) (int64, int64, error)

	mu             sync.Mutex
	active         map[string]*spillFile
	closed         bool
	notify         chan struct{}
	releaseSeq     uint64
	flushErr       error
	flushErrSeq    uint64
	flushErrSevere bool
}

func openSpillStore(dir string, maxBytes int64, freeRatio float64, log *zap.Logger) (*spillStore, error) {
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create writecache dir %s: %w", dir, err)
	}
	if log == nil {
		log = zap.NewNop()
	}
	return &spillStore{
		dir:         dir,
		maxBytes:    maxBytes,
		freeRatio:   freeRatio,
		logger:      log,
		diskSpaceFn: diskutil.SpaceStats,
		active:      make(map[string]*spillFile),
		notify:      make(chan struct{}),
	}, nil
}

// UsedBytes returns the total disk bytes currently occupied by active spill files.
func (s *spillStore) UsedBytes() int64 {
	if s == nil {
		return 0
	}
	return s.usedBytes.Load()
}

// HasWaiters reports whether any writer is currently blocked waiting for spill space.
func (s *spillStore) HasWaiters() bool {
	return s != nil && s.waiters.Load() > 0
}

// HighWater reports whether spill usage has crossed the proactive background
// flush watermark (50% of maxBytes).
func (s *spillStore) HighWater() bool {
	if s == nil || s.maxBytes <= 0 {
		return false
	}
	return s.usedBytes.Load() >= s.maxBytes/2
}

func (s *spillStore) broadcastLocked() {
	if s.notify != nil {
		close(s.notify)
		s.notify = make(chan struct{})
	}
}

// checkFreeRatio enforces the configured WriteCacheFreeRatio guard against the
// host filesystem hosting s.dir.
func (s *spillStore) checkFreeRatio(requiredBytes int64) error {
	if s == nil || s.freeRatio <= 0 {
		return nil
	}
	now := time.Now().UnixNano()
	last := s.lastDiskCheck.Load()
	var availBytes, totalBytes int64
	if last != 0 && now-last < int64(spillDiskCheckInterval) {
		availBytes = s.cachedFreeBytes.Load()
		totalBytes = s.cachedTotalBytes.Load()
	} else {
		avail, total, err := s.diskSpaceFn(s.dir)
		if err != nil {
			// If statfs cannot be queried, allow the write rather than falsely failing I/O.
			return nil
		}
		s.cachedFreeBytes.Store(avail)
		s.cachedTotalBytes.Store(total)
		s.lastDiskCheck.Store(now)
		availBytes = avail
		totalBytes = total
	}
	if totalBytes <= 0 {
		return nil
	}
	freeAfter := availBytes - requiredBytes
	if freeAfter < 0 || float64(freeAfter)/float64(totalBytes) < s.freeRatio {
		s.logger.Warn("writeback spill rejected by host disk free ratio",
			zap.String("dir", s.dir),
			zap.Int64("avail_bytes", availBytes),
			zap.Int64("total_bytes", totalBytes),
			zap.Int64("required_bytes", requiredBytes),
			zap.Float64("min_free_ratio", s.freeRatio),
		)
		return inofs.ErrNoSpace
	}
	return nil
}

func (s *spillStore) tryReserve(n int64) error {
	return s.reserveCtx(context.Background(), n, false, nil)
}

// reserveCtx reserves n bytes of spill quota. When canWait is true and spill
// capacity is temporarily saturated by in-flight/buffered files, it invokes
// onWait (waking background flushers) and blocks until space is released, ctx
// is cancelled, a terminal/persistent remote flush error prevents draining, or
// the store closes.
//
// Fast-fails with inofs.ErrNoSpace when s.closed, n > maxBytes, usedBytes == 0,
// !canWait, or host disk free ratio is violated.
func (s *spillStore) reserveCtx(ctx context.Context, n int64, canWait bool, onWait func()) error {
	if s == nil || n <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkFreeRatio(n); err != nil {
		return err
	}

	waited := false
	defer func() {
		if waited {
			s.waiters.Add(-1)
		}
	}()

	var (
		initialized    bool
		seenReleaseSeq uint64
		seenErrSeq     uint64
		transientErrs  int
	)

	for {
		var retryBackoff time.Duration

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return inofs.ErrNoSpace
		}
		cur := s.usedBytes.Load()
		if s.maxBytes <= 0 || cur+n <= s.maxBytes {
			s.usedBytes.Store(cur + n)
			s.mu.Unlock()
			return nil
		}
		if n > s.maxBytes || cur == 0 || !canWait {
			s.mu.Unlock()
			return inofs.ErrNoSpace
		}
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return err
		}
		if !initialized {
			seenReleaseSeq = s.releaseSeq
			seenErrSeq = s.flushErrSeq
			initialized = true
		} else if s.releaseSeq != seenReleaseSeq {
			seenReleaseSeq = s.releaseSeq
			seenErrSeq = s.flushErrSeq
			transientErrs = 0
		} else if s.flushErrSeq != seenErrSeq && s.flushErr != nil {
			err := s.flushErr
			severe := s.flushErrSevere
			seenErrSeq = s.flushErrSeq
			if severe {
				s.mu.Unlock()
				return err
			}
			transientErrs++
			if transientErrs >= maxSpillWaitTransientErrors {
				s.mu.Unlock()
				return err
			}
			retryBackoff = spillTransientRetryBase << (transientErrs - 1)
			if retryBackoff > spillTransientRetryCap {
				retryBackoff = spillTransientRetryCap
			}
		}
		if !waited {
			s.waiters.Add(1)
			waited = true
		}
		ch := s.notify
		s.mu.Unlock()

		if retryBackoff > 0 {
			timer := time.NewTimer(retryBackoff)
			select {
			case <-ch:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				continue
			case <-timer.C:
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				return ctx.Err()
			}
		}

		if onWait != nil {
			onWait()
		}

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}

		if err := s.checkFreeRatio(n); err != nil {
			return err
		}
	}
}

func (s *spillStore) recordFlushError(err error, terminal bool) {
	if s == nil || err == nil || errors.Is(err, context.Canceled) {
		return
	}
	s.mu.Lock()
	s.flushErr = err
	s.flushErrSeq++
	s.flushErrSevere = terminal
	if terminal || s.waiters.Load() > 0 {
		s.broadcastLocked()
	}
	s.mu.Unlock()
}

func (s *spillStore) clearFlushError() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.flushErr = nil
	s.flushErrSevere = false
	s.mu.Unlock()
}

func (s *spillStore) releaseBytes(n int64) {
	if s == nil || n <= 0 {
		return
	}
	s.mu.Lock()
	cur := s.usedBytes.Load()
	next := cur - n
	if next < 0 {
		next = 0
	}
	s.usedBytes.Store(next)
	s.releaseSeq++
	s.flushErr = nil
	s.flushErrSevere = false
	s.broadcastLocked()
	s.mu.Unlock()
}

// createFile opens a new refcounted spill file (starting with refcount = 1).
func (s *spillStore) createFile(ino uint64) (*spillFile, error) {
	if s == nil {
		return nil, inofs.ErrNoSpace
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return nil, inofs.ErrNoSpace
	}
	seq := s.seq.Add(1)
	name := fmt.Sprintf("spill-%d-%d.dat", ino, seq)
	path := filepath.Join(s.dir, name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create spill file %s: %w", path, err)
	}
	sf := &spillFile{
		store: s,
		name:  name,
		path:  path,
		f:     f,
	}
	sf.refs.Store(1)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = f.Close()
		_ = os.Remove(path)
		return nil, inofs.ErrNoSpace
	}
	s.active[name] = sf
	s.mu.Unlock()
	return sf, nil
}

// sweepOrphans deletes leftover spill-*.dat files from prior crashed runs that
// are not actively owned by this process.
func (s *spillStore) sweepOrphans() int {
	if s == nil {
		return 0
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0
	}
	removed := 0
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasPrefix(name, "spill-") || !strings.HasSuffix(name, ".dat") {
			continue
		}
		s.mu.Lock()
		_, live := s.active[name]
		s.mu.Unlock()
		if live {
			continue
		}
		if err := os.Remove(filepath.Join(s.dir, name)); err == nil {
			removed++
		}
	}
	if removed > 0 {
		s.logger.Info("swept orphan writeback spill files",
			zap.String("dir", s.dir),
			zap.Int("removed", removed),
		)
	}
	return removed
}

// closeAll forcibly closes and deletes any remaining live spill files during Stop
// and wakes any blocked reserveCtx waiters with inofs.ErrNoSpace.
func (s *spillStore) closeAll() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.closed = true
	s.broadcastLocked()
	files := make([]*spillFile, 0, len(s.active))
	for _, sf := range s.active {
		files = append(files, sf)
	}
	s.active = make(map[string]*spillFile)
	s.mu.Unlock()

	for _, sf := range files {
		sf.destroy()
	}
}

/* Refcounted Per-Inode Spill File */

type spillFile struct {
	store *spillStore
	name  string
	path  string

	refs   atomic.Int32
	frozen atomic.Bool

	mu         sync.RWMutex
	f          *os.File
	closed     bool
	writeOff   int64
	quotaBytes int64
}

func (sf *spillFile) retain() {
	if sf == nil {
		return
	}
	sf.refs.Add(1)
}

func (sf *spillFile) release() {
	if sf == nil {
		return
	}
	if sf.refs.Add(-1) == 0 {
		sf.destroy()
	}
}

func (sf *spillFile) isFrozen() bool {
	return sf == nil || sf.frozen.Load()
}

// freeze prevents any further in-place writes or appends to sf so an in-flight
// flush can stream from it without interference.
func (sf *spillFile) freeze() {
	if sf == nil {
		return
	}
	sf.mu.Lock()
	sf.frozen.Store(true)
	sf.mu.Unlock()
}

func (sf *spillFile) destroy() {
	sf.mu.Lock()
	if sf.closed {
		sf.mu.Unlock()
		return
	}
	sf.closed = true
	sf.frozen.Store(true)
	f := sf.f
	sf.f = nil
	freed := sf.quotaBytes
	sf.quotaBytes = 0
	sf.mu.Unlock()

	if f != nil {
		_ = f.Close()
	}
	_ = os.Remove(sf.path)
	if sf.store != nil {
		sf.store.mu.Lock()
		if cur, ok := sf.store.active[sf.name]; ok && cur == sf {
			delete(sf.store.active, sf.name)
		}
		sf.store.mu.Unlock()
		sf.store.releaseBytes(freed)
	}
}

// append reserves disk quota non-blockingly and appends data at the end of sf,
// returning the file offset where data was written.
func (sf *spillFile) append(data []byte) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	nBytes := int64(len(data))
	if err := sf.store.tryReserve(nBytes); err != nil {
		return 0, err
	}
	off, err := sf.appendReserved(data)
	if err != nil {
		sf.store.releaseBytes(nBytes)
		return 0, err
	}
	return off, nil
}

// appendReserved writes data at the end of sf using quota already reserved from
// sf.store by the caller. On success, quota ownership transfers to sf.quotaBytes
// (released when sf is destroyed). On error, the caller retains ownership of
// the reservation.
func (sf *spillFile) appendReserved(data []byte) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	nBytes := int64(len(data))
	sf.mu.Lock()
	if sf.closed || sf.f == nil || sf.frozen.Load() {
		sf.mu.Unlock()
		return 0, errSpillFrozen
	}
	off := sf.writeOff
	nw, err := sf.f.WriteAt(data, off)
	if err != nil {
		sf.mu.Unlock()
		return 0, fmt.Errorf("write spill %s at %d: %w", sf.name, off, err)
	}
	if nw != len(data) {
		sf.mu.Unlock()
		return 0, io.ErrShortWrite
	}
	sf.writeOff = off + nBytes
	sf.quotaBytes += nBytes
	sf.mu.Unlock()
	return off, nil
}

// writeInPlace overwrites an already-allocated range inside sf while sf is not
// frozen, consuming zero additional disk quota.
func (sf *spillFile) writeInPlace(fileOff int64, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	sf.mu.Lock()
	defer sf.mu.Unlock()
	if sf.closed || sf.f == nil || sf.frozen.Load() {
		return errSpillFrozen
	}
	nw, err := sf.f.WriteAt(data, fileOff)
	if err != nil {
		return fmt.Errorf("overwrite spill %s at %d: %w", sf.name, fileOff, err)
	}
	if nw != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

// readAt reads len(dst) bytes from fileOff in sf.
func (sf *spillFile) readAt(fileOff int64, dst []byte) error {
	if len(dst) == 0 {
		return nil
	}
	sf.mu.RLock()
	defer sf.mu.RUnlock()
	if sf.closed || sf.f == nil {
		return inofs.ErrStale
	}
	var readTotal int
	for readTotal < len(dst) {
		n, err := sf.f.ReadAt(dst[readTotal:], fileOff+int64(readTotal))
		readTotal += n
		if err != nil {
			if errors.Is(err, io.EOF) && readTotal == len(dst) {
				return nil
			}
			return fmt.Errorf("read spill %s at %d: %w", sf.name, fileOff+int64(readTotal), err)
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}
