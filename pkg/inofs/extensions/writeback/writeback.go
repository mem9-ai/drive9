package writeback

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

/* Bounded Per-Inode Flush Lock */

type flushLock chan struct{}

func newFlushLock() flushLock {
	return make(chan struct{}, 1)
}

func (l flushLock) tryLock() bool {
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l flushLock) lock(ctx context.Context, timeout time.Duration) error {
	select {
	case l <- struct{}{}:
		return nil
	default:
	}
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case l <- struct{}{}:
			return nil
		case <-timer.C:
			return inofs.ErrAgain
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	select {
	case l <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l flushLock) unlock() {
	<-l
}

func waitForChan(ctx context.Context, ch <-chan struct{}, timeout time.Duration) error {
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-ch:
			return nil
		case <-timer.C:
			return inofs.ErrAgain
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

/* Per-Inode Dirty Writeback State */

type inodeBuf struct {
	flushMu      flushLock
	flushWaiters atomic.Int32
	stageMu      sync.Mutex

	intervals      dirtyIntervals
	inFlight       dirtyIntervals
	activeSpill    *spillFile
	hasLogicalSize bool
	logicalSize    int64
	hasTruncate    bool
	truncateFloor  int64
	hasPendingSize bool
	pendingSize    int64
	meta           *dirtyMeta
	metaGen        uint64
	dirtyGen           uint64
	intervalGen        uint64
	flushGen           uint64
	contentMutGen      uint64
	maxFlushRev        int64
	maxFlushAttr       inofs.Attr
	hasMaxFlushAttr    bool
	unknownFlushRevGen uint64
	flushed            bool

	stagedOnDisk           bool
	stagedSynced           bool
	stageFile              string
	stagedDirtyGen         uint64
	stagedIsTemp           bool
	baseRevision           int64
	hasBaseRevision        bool
	baseSize               int64
	hasBaseSize            bool
	baseRevUntrusted       bool
	baseRevErr             error
	stageOpID              string
	inFlightOpID           string
	inFlightDirtyGen       uint64
	inFlightRefs           []spanRef // non-owning view of flushLockedBuf's/streamFlushBatch's refs; cleared under w.mu before releaseRefs()
	inFlightPartial        bool
	inFlightStreaming      bool
	inFlightBaseRev        int64
	inFlightBaseSize       int64
	inFlightHasBaseSize    bool
	inFlightLogicalSize    int64
	inFlightHasTruncate    bool
	inFlightTruncateFloor  int64
	inFlightHasPendingSize bool
	inFlightPendingSize    int64

	budgetCharged      int64
	dirtyAccounted     int64
	lastDirtyAt        time.Time
	lastWriteAt        time.Time
	bypassDebounce     bool
	lastModTime        time.Time
	hasLastModTime     bool
	streamReady        bool
	streamingActive    bool
	streamBackoffUntil time.Time
	streamFailCount    int
}

func (b *inodeBuf) hasDirtyData() bool {
	return !b.intervals.isEmpty() || !b.inFlight.isEmpty()
}

func (b *inodeBuf) recordFlushCommittedAttrLocked(attr inofs.Attr, hasAttr, hadContentCommit bool) {
	if hasAttr && attr.Revision > 0 {
		if attr.Revision > b.maxFlushRev {
			b.maxFlushRev = attr.Revision
			b.maxFlushAttr = attr
			b.hasMaxFlushAttr = true
		}
		return
	}
	if hadContentCommit {
		b.unknownFlushRevGen++
	}
}

// recordDataModTimeLocked updates lastModTime for a data mutation (WriteAt,
// truncate/size change, O_TRUNC, Fallocate) and invalidates any earlier pending
// explicit mtime so chronological ordering (SetAttr(past) -> WriteAt -> Drain)
// preserves the later write's timestamp instead of replaying the older utimens.
func (b *inodeBuf) recordDataModTimeLocked(now time.Time) {
	b.lastModTime = now.Truncate(time.Millisecond)
	b.hasLastModTime = true
	if b.meta != nil && (b.meta.mtime != nil || b.meta.mtimeNow) {
		b.meta.mtime = nil
		b.meta.mtimeNow = false
		b.metaGen++
		if b.meta.isEmpty() {
			b.meta = nil
		}
	}
}

func (b *inodeBuf) hasPendingFlush() bool {
	return b.hasDirtyData() ||
		b.hasTruncate || b.inFlightHasTruncate ||
		b.hasPendingSize || b.inFlightHasPendingSize ||
		!b.meta.isEmpty()
}

func (b *inodeBuf) hasInFlightFlush() bool {
	return b.inFlightOpID != "" || !b.inFlight.isEmpty() ||
		b.inFlightHasTruncate || b.inFlightHasPendingSize ||
		len(b.flushMu) > 0 || b.flushWaiters.Load() > 0
}

// effectiveTruncateFloor returns the lowest uncommitted truncate floor across
// both dirty (not-yet-flushed) and in-flight flush state so concurrent ReadAt,
// Lseek, GetAttr, and WAL snapshots never observe stale remote bytes past an
// uncommitted shrink.
func (b *inodeBuf) effectiveTruncateFloor() (int64, bool) {
	var (
		floor int64
		ok    bool
	)
	if b.hasTruncate {
		floor = b.truncateFloor
		ok = true
	}
	if b.inFlightHasTruncate {
		if !ok || b.inFlightTruncateFloor < floor {
			floor = b.inFlightTruncateFloor
			ok = true
		}
	}
	return floor, ok
}

// restoreInFlightTruncateLocked merges detached in-flight truncate/size state
// back into the dirty fields on flush failure. When remoteTruncateApplied is
// true, the remote backend already applied the in-flight shrink so an older
// truncate floor is never replayed on top of newer writes or extensions.
func (b *inodeBuf) restoreInFlightTruncateLocked(remoteTruncateApplied bool) {
	if !remoteTruncateApplied && b.inFlightHasTruncate {
		if !b.hasTruncate || b.inFlightTruncateFloor < b.truncateFloor {
			b.hasTruncate = true
			b.truncateFloor = b.inFlightTruncateFloor
		}
	}
	if b.inFlightHasPendingSize && !b.hasPendingSize {
		b.hasPendingSize = true
		b.pendingSize = b.inFlightPendingSize
	}
	b.inFlightHasTruncate = false
	b.inFlightTruncateFloor = 0
	b.inFlightHasPendingSize = false
	b.inFlightPendingSize = 0
}

func (b *inodeBuf) effectiveDirtySize() int64 {
	var sz int64
	if b.hasPendingSize && b.pendingSize > sz {
		sz = b.pendingSize
	} else if !b.hasPendingSize && !b.hasTruncate && b.inFlightHasPendingSize && b.inFlightPendingSize > sz {
		sz = b.inFlightPendingSize
	}
	if b.hasLogicalSize && b.logicalSize > sz {
		sz = b.logicalSize
	}
	if end, ok := b.inFlight.maxEnd(); ok && end > sz {
		sz = end
	}
	if end, ok := b.intervals.maxEnd(); ok && end > sz {
		sz = end
	}
	return sz
}

func (b *inodeBuf) effectiveSize(remoteSize int64) int64 {
	if _, hasTrunc := b.effectiveTruncateFloor(); hasTrunc {
		return b.effectiveDirtySize()
	}
	if b.hasDirtyData() || b.hasPendingSize || b.inFlightHasPendingSize || b.hasLogicalSize {
		return max(remoteSize, b.effectiveDirtySize())
	}
	return remoteSize
}

func (b *inodeBuf) totalBufferedBytes() int64 {
	return b.intervals.dirtyBytes() + b.inFlight.dirtyBytes()
}

func (b *inodeBuf) isReadyForBGFlush(now time.Time, debounce time.Duration, spillThreshold int64) bool {
	if debounce <= 0 || b.bypassDebounce {
		return true
	}
	if b.activeSpill != nil || b.intervals.hasSpilled() || b.inFlight.hasSpilled() {
		return true
	}
	if spillThreshold > 0 && b.totalBufferedBytes() > spillThreshold {
		return true
	}
	if b.lastWriteAt.IsZero() {
		return true
	}
	return now.Sub(b.lastWriteAt) >= debounce
}

func (b *inodeBuf) detachActiveSpillLocked() {
	if b.activeSpill != nil {
		b.activeSpill.freeze()
		b.activeSpill.release()
		b.activeSpill = nil
	}
}

func (b *inodeBuf) clearStageLocked() string {
	name := b.stageFile
	b.stageFile = ""
	b.stagedOnDisk = false
	b.stagedSynced = false
	b.stagedIsTemp = false
	b.stagedDirtyGen = 0
	return name
}

func (b *inodeBuf) markDirtyLocked() {
	b.dirtyGen++
	b.stageOpID = newStageOpID()
}

func (b *inodeBuf) clearInFlightMetaLocked() {
	b.inFlightOpID = ""
	b.inFlightDirtyGen = 0
	b.inFlightRefs = nil
	b.inFlightPartial = false
	b.inFlightStreaming = false
	b.inFlightBaseRev = 0
	b.inFlightBaseSize = 0
	b.inFlightHasBaseSize = false
	b.inFlightLogicalSize = 0
	b.inFlightHasTruncate = false
	b.inFlightTruncateFloor = 0
	b.inFlightHasPendingSize = false
	b.inFlightPendingSize = 0
}

const (
	maxTrackedFlushGens = 65_536
	maxFlushAttrRetries = 16
)

/* FS Implementation */

// FS wraps an inofs.Filesystem with inode-keyed write buffering,
// spill-to-disk under memory pressure, CRC32-protected crash-recovery WAL
// staging, configurable durability policies, debounce coalescing, bounded
// remote commit waits, and exclusive-mode deferred create batching.
//
// Lock ordering (strictly enforced):
// drainMu -> inodeBuf.flushMu -> inodeBuf.stageMu -> mu -> spillFile.mu -> spillStore.mu / stageStore.mu
// (and leaf InodePinner lock under mu).
type FS struct {
	inofs.BaseFS

	cfg    Config
	stage  *stageStore
	spill  *spillStore
	pinner inofs.InodePinner

	drainMu      sync.Mutex
	recoverRunMu sync.Mutex

	recoverStatsMu sync.RWMutex
	recoverStats   RecoveryStats

	mu                     sync.Mutex
	inodes                 map[uint64]*inodeBuf
	nextTempSeq            uint64
	tempNodes              map[uint64]*tempNode
	tempOrder              []uint64
	pendingDentries        map[dentryKey]uint64
	pendingUnlinks         map[dentryKey]*pendingUnlink
	pendingUnlinkOrder     []*pendingUnlink
	pendingParentUnlink    map[uint64]int
	unlinkedInos           map[uint64]bool
	nsBusy                 map[dentryKey]chan struct{}
	inFlightCreates        map[uint64]chan struct{}
	inFlightUnlinkEnqueues int
	inFlightLinks          map[uint64]int
	linkGen                uint64
	inFlightOpens          map[uint64]int
	inFlightDirectMut      map[uint64]int
	inFlightGlobalMut      int
	directMutGen           uint64
	directMutFloor         uint64
	inodeDirectMutGen      map[uint64]uint64
	inFlightContentMut     map[uint64]int
	inFlightRecoverMut     int
	openAttr               map[uint64]inofs.Attr
	tempToReal             map[uint64]uint64
	realToTemp             map[uint64]uint64
	openCounts             map[uint64]int
	externalPins           map[uint64]int
	pinnedInos             map[uint64]bool
	stagedTempRealInos     map[uint64]struct{}
	flushDoneSeq           uint64
	flushCommitGen         uint64
	flushGenFloor          uint64
	inodeFlushGen          map[uint64]uint64

	totalDirty       atomic.Int64
	totalMemDirty    atomic.Int64
	inFlightOps      atomic.Int64
	completedOps     atomic.Int64
	failedOps        atomic.Int64
	batchesFlushed   atomic.Int64
	streamingFlushes atomic.Int64
	streamingBytes   atomic.Int64

	bgMu           sync.Mutex
	bgStarted      bool
	bgStopped      bool
	reclaimerToken membudget.ReclaimerToken
	bgCancel       context.CancelFunc
	bgWake         chan struct{}
	streamCh       chan struct{}
	bgBatchSem     chan struct{}
	bgUploadSem    chan struct{}
	bgStreamSem    chan struct{}
	bgWG           sync.WaitGroup
}

var (
	_ inofs.Filesystem     = (*FS)(nil)
	_ inofs.FallocateFS    = (*FS)(nil)
	_ inofs.QueueMetrics   = (*FS)(nil)
	_ inofs.RemoteSyncer   = (*FS)(nil)
	_ inofs.LseekFS        = (*FS)(nil)
	_ inofs.CopyRangeFS    = (*FS)(nil)
	_ inofs.DirStreamFS    = (*FS)(nil)
	_ inofs.InodePinner    = (*FS)(nil)
	_ inofs.TryInodePinner = (*FS)(nil)
)

// New constructs an FS wrapping inner. Call Start to run crash recovery,
// sweep orphan spill files, register the memory-budget reclaimer, and launch
// background flush workers when needed.
func New(inner inofs.Filesystem, cfg Config) (*FS, error) {
	cfg = cfg.withDefaults()
	stage, err := openStageStore(cfg.stageDir(), cfg.Logger)
	if err != nil {
		return nil, err
	}
	spill, err := openSpillStore(cfg.WriteCacheDir, cfg.writeCacheMaxBytes(), cfg.effectiveFreeRatio(), cfg.Logger)
	if err != nil {
		return nil, err
	}
	pinner, _ := inofs.As[inofs.InodePinner](inner)
	return &FS{
		BaseFS:              inofs.BaseFS{Inner: inner},
		cfg:                 cfg,
		stage:               stage,
		spill:               spill,
		pinner:              pinner,
		inodes:              make(map[uint64]*inodeBuf),
		nextTempSeq:         1,
		tempNodes:           make(map[uint64]*tempNode),
		pendingDentries:     make(map[dentryKey]uint64),
		pendingUnlinks:      make(map[dentryKey]*pendingUnlink),
		pendingParentUnlink: make(map[uint64]int),
		unlinkedInos:        make(map[uint64]bool),
		nsBusy:              make(map[dentryKey]chan struct{}),
		inFlightCreates:     make(map[uint64]chan struct{}),
		inFlightLinks:       make(map[uint64]int),
		inFlightOpens:       make(map[uint64]int),
		inFlightDirectMut:   make(map[uint64]int),
		inodeDirectMutGen:   make(map[uint64]uint64),
		inFlightContentMut:  make(map[uint64]int),
		openAttr:            make(map[uint64]inofs.Attr),
		tempToReal:          make(map[uint64]uint64),
		realToTemp:          make(map[uint64]uint64),
		openCounts:          make(map[uint64]int),
		externalPins:        make(map[uint64]int),
		pinnedInos:          make(map[uint64]bool),
		stagedTempRealInos:  make(map[uint64]struct{}),
		inodeFlushGen:       make(map[uint64]uint64),
		bgCancel:            func() {},
		bgWake:              make(chan struct{}, 1),
		streamCh:            make(chan struct{}, 1),
		bgBatchSem:          make(chan struct{}, min(8, max(1, cfg.UploadConcurrency))),
		bgUploadSem:         make(chan struct{}, cfg.UploadConcurrency),
		bgStreamSem:         make(chan struct{}, cfg.streamConcurrency()),
	}, nil
}

// Start initializes Inner, sweeps orphan spill files, replays any
// crash-recovery WAL files persisted on disk, registers the memory budget
// reclaimer, and starts background flush workers when needed.
func (w *FS) Start(ctx context.Context) error {
	if err := w.BaseFS.Start(ctx); err != nil {
		return err
	}
	if w.spill != nil {
		w.spill.sweepOrphans()
	}
	if err := w.Recover(ctx); err != nil {
		_ = w.BaseFS.Stop(context.Background())
		return err
	}
	w.registerReclaimer()
	w.startWorkers()
	return nil
}

func (w *FS) registerReclaimer() {
	if w.cfg.Budget == nil || w.spill == nil {
		return
	}
	w.bgMu.Lock()
	defer w.bgMu.Unlock()
	if w.reclaimerToken != (membudget.ReclaimerToken{}) || w.bgStopped {
		return
	}
	w.reclaimerToken = w.cfg.Budget.RegisterReclaimer(membudget.ClassWriteCache, w.reclaimRAM)
}

func (w *FS) unregisterReclaimer() {
	if w.cfg.Budget == nil {
		return
	}
	w.bgMu.Lock()
	token := w.reclaimerToken
	w.reclaimerToken = membudget.ReclaimerToken{}
	w.bgMu.Unlock()
	w.cfg.Budget.UnregisterReclaimer(token)
}

func (w *FS) startWorkers() {
	needBG := w.cfg.asyncWorkers()
	needStream := w.cfg.streamingEnabled()
	needStageSync := w.stage != nil && w.cfg.LazyStaging && w.cfg.SyncWindow > 0
	if !needBG && !needStream && !needStageSync {
		return
	}
	w.bgMu.Lock()
	if w.bgStarted || w.bgStopped {
		w.bgMu.Unlock()
		return
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	w.bgCancel = bgCancel
	w.bgStarted = true
	if needBG {
		w.bgWG.Add(1)
	}
	if needStream {
		w.bgWG.Add(1)
	}
	if needStageSync {
		w.bgWG.Add(1)
	}
	w.bgMu.Unlock()

	if needBG {
		go w.bgLoop(bgCtx)
	}
	if needStream {
		go w.streamLoop(bgCtx)
	}
	if needStageSync {
		go w.stageSyncLoop(bgCtx)
	}
}

func (w *FS) stageSyncLoop(bgCtx context.Context) {
	defer w.bgWG.Done()
	ticker := time.NewTicker(w.cfg.SyncWindow)
	defer ticker.Stop()
	for {
		select {
		case <-bgCtx.Done():
			return
		case <-ticker.C:
			if err := w.stage.SyncPending(); err != nil && bgCtx.Err() == nil {
				w.cfg.Logger.Warn("writeback background stage sync failed", zap.Error(err))
			}
		}
	}
}

func (w *FS) wakeWorkers() {
	select {
	case w.bgWake <- struct{}{}:
	default:
	}
}

/* Telemetry Helpers */

// QueueStats returns current writeback queue depth and flush counters.
func (w *FS) QueueStats() inofs.Stats {
	w.mu.Lock()
	pending := int64(w.pendingCountLocked())
	w.mu.Unlock()
	return inofs.Stats{
		PendingOps:     pending,
		PendingBytes:   w.totalDirty.Load(),
		InFlightOps:    w.inFlightOps.Load(),
		CompletedOps:   w.completedOps.Load(),
		FailedOps:      w.failedOps.Load(),
		BatchesFlushed: w.batchesFlushed.Load(),
	}
}

// RecoverStats returns a snapshot of the most recent WAL crash-recovery run.
func (w *FS) RecoverStats() RecoveryStats {
	w.recoverStatsMu.RLock()
	defer w.recoverStatsMu.RUnlock()
	return w.recoverStats
}

func (w *FS) setRecoverStats(stats RecoveryStats) {
	w.recoverStatsMu.Lock()
	w.recoverStats = stats
	w.recoverStatsMu.Unlock()
}

// SpilledBytes returns the disk bytes currently occupied by active spill files.
func (w *FS) SpilledBytes() int64 {
	return w.spill.UsedBytes()
}

// StagedCount returns the number of durable .wal staging files currently on disk.
func (w *FS) StagedCount() int {
	return w.stage.Count()
}

// StreamingStats returns the number of proactive streaming chunk uploads
// completed and the total bytes uploaded via streaming chunks.
func (w *FS) StreamingStats() (flushes int64, bytes int64) {
	return w.streamingFlushes.Load(), w.streamingBytes.Load()
}

// HasLocalStage reports whether a durable local staging file currently exists
// for ino (useful in tests verifying SyncInteractive Fsync or Flush durability).
func (w *FS) HasLocalStage(ino uint64) bool {
	if w.stage == nil {
		return false
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	var stageFile string
	if buf := w.inodes[resolved]; buf != nil {
		stageFile = buf.stageFile
	} else if buf := w.inodes[ino]; buf != nil {
		stageFile = buf.stageFile
	}
	w.mu.Unlock()
	return stageFile != "" && w.stage.ExistsFile(stageFile)
}

func (w *FS) resolveInoLocked(ino uint64) uint64 {
	if IsTempIno(ino) {
		if realIno, ok := w.tempToReal[ino]; ok {
			return realIno
		}
	}
	return ino
}

func (w *FS) resolveIno(ino uint64) uint64 {
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	w.mu.Unlock()
	return resolved
}

func (w *FS) visibleInoLocked(ino uint64) uint64 {
	if !IsTempIno(ino) {
		if temp, ok := w.realToTemp[ino]; ok {
			return temp
		}
	}
	return ino
}

// recordInodeFlushCommitLocked advances the monotonic flush-commit generation
// for ino under w.mu so concurrent GetAttr, Lookup, ReadDir, and ReadDirPage
// calls that observed pre-commit remote attributes before a dirty overlay was
// retired can detect the TOCTOU window and refresh.
func (w *FS) recordInodeFlushCommitLocked(ino uint64) {
	w.flushCommitGen++
	if ino == 0 {
		clear(w.inodeFlushGen)
		w.flushGenFloor = w.flushCommitGen
		return
	}
	if w.inodeFlushGen == nil {
		w.inodeFlushGen = make(map[uint64]uint64)
	}
	if _, exists := w.inodeFlushGen[ino]; !exists && len(w.inodeFlushGen) >= maxTrackedFlushGens {
		clear(w.inodeFlushGen)
		w.flushGenFloor = w.flushCommitGen
	}
	w.inodeFlushGen[ino] = w.flushCommitGen
}

// inodeFlushedSinceLocked reports whether ino (or a map-capacity eviction
// floor) recorded a remote commit or dirty-buffer retirement after since.
func (w *FS) inodeFlushedSinceLocked(ino, since uint64) bool {
	return w.flushGenFloor > since || w.inodeFlushGen[ino] > since
}

// recordDirectMutLocked advances the monotonic direct/namespace mutation
// generation for ino under w.mu (0 advances the global floor across all
// inodes) so in-flight metadata reads and background flushes cannot publish
// stale openAttr entries across an intervening metadata or namespace mutation.
func (w *FS) recordDirectMutLocked(ino uint64) {
	w.directMutGen++
	if ino == 0 {
		clear(w.inodeDirectMutGen)
		w.directMutFloor = w.directMutGen
		return
	}
	if w.inodeDirectMutGen == nil {
		w.inodeDirectMutGen = make(map[uint64]uint64)
	}
	if _, exists := w.inodeDirectMutGen[ino]; !exists && len(w.inodeDirectMutGen) >= maxTrackedFlushGens {
		clear(w.inodeDirectMutGen)
		w.directMutFloor = w.directMutGen
	}
	w.inodeDirectMutGen[ino] = w.directMutGen
}

func (w *FS) inodeDirectMutSinceLocked(ino, since uint64) bool {
	return w.directMutFloor > since || w.inodeDirectMutGen[ino] > since
}

func (w *FS) hasActiveDirectMutLocked(realIno uint64) bool {
	if realIno == 0 {
		return w.inFlightGlobalMut > 0
	}
	return w.inFlightGlobalMut > 0 || w.inFlightLinks[realIno] > 0 || w.inFlightDirectMut[realIno] > 0
}

type directMutSnap struct {
	gen    uint64
	active bool
}

func (w *FS) snapshotDirectMutLocked(realIno uint64) directMutSnap {
	return directMutSnap{
		gen:    w.directMutGen,
		active: w.hasActiveDirectMutLocked(realIno),
	}
}

func (w *FS) directMutIntervenedLocked(realIno uint64, snap directMutSnap) bool {
	return snap.active || w.hasActiveDirectMutLocked(realIno) || w.inodeDirectMutSinceLocked(realIno, snap.gen)
}

// contentMutSnap and contentMutToken fence per-inode direct content/revision
// mutations (Open(O_TRUNC), Create(O_TRUNC) on the target inode, SetAttr(Size),
// Fallocate, CopyFileRange, and startup Recover) for WAL base-revision state.
// Unlike directMut (which also covers global namespace mutations like Rename
// and Unlink for openAttr invalidation), contentMut is strictly per-inode so
// unrelated namespace or metadata operations never discard another inode's
// attributable WAL base revision.
type contentMutSnap struct {
	gen    uint64
	active bool
}

type contentMutToken struct {
	buf                *inodeBuf
	gen                uint64
	bufFlushGen        uint64
	unknownFlushRevGen uint64
	flushGen           uint64
	overlapped         bool
}

func (w *FS) hasActiveContentMutLocked(realIno uint64) bool {
	if w.inFlightRecoverMut > 0 {
		return true
	}
	if realIno == 0 {
		return false
	}
	return w.inFlightContentMut[realIno] > 0
}

func (w *FS) snapshotContentMutLocked(realIno uint64, buf *inodeBuf) contentMutSnap {
	var gen uint64
	if buf != nil {
		gen = buf.contentMutGen
	}
	return contentMutSnap{
		gen:    gen,
		active: w.hasActiveContentMutLocked(realIno),
	}
}

func (w *FS) contentMutIntervenedLocked(realIno uint64, buf *inodeBuf, snap contentMutSnap) bool {
	if snap.active || w.hasActiveContentMutLocked(realIno) {
		return true
	}
	return buf != nil && buf.contentMutGen != snap.gen
}

func (w *FS) recordContentMutLocked(realIno uint64) {
	w.flushDoneSeq++
	if realIno == 0 {
		for _, buf := range w.inodes {
			buf.contentMutGen++
		}
		return
	}
	if buf := w.inodes[realIno]; buf != nil {
		buf.contentMutGen++
	}
}

func (w *FS) beginContentMutLocked(realIno uint64) contentMutToken {
	if realIno == 0 {
		overlapped := w.inFlightRecoverMut > 0 || len(w.inFlightContentMut) > 0
		w.inFlightRecoverMut++
		w.recordContentMutLocked(0)
		return contentMutToken{
			flushGen:   w.flushCommitGen,
			overlapped: overlapped,
		}
	}
	overlapped := w.hasActiveContentMutLocked(realIno)
	w.inFlightContentMut[realIno]++
	w.recordContentMutLocked(realIno)
	buf := w.inodes[realIno]
	var gen, bufFlushGen, unknownFlushRevGen uint64
	if buf != nil {
		gen = buf.contentMutGen
		bufFlushGen = buf.flushGen
		unknownFlushRevGen = buf.unknownFlushRevGen
	}
	return contentMutToken{
		buf:                buf,
		gen:                gen,
		bufFlushGen:        bufFlushGen,
		unknownFlushRevGen: unknownFlushRevGen,
		flushGen:           w.flushCommitGen,
		overlapped:         overlapped,
	}
}

func (w *FS) endContentMutLocked(realIno uint64, tok contentMutToken) bool {
	clean, _ := w.endContentMutStatusLocked(realIno, tok)
	return clean
}

func (w *FS) endContentMutStatusLocked(realIno uint64, tok contentMutToken) (clean bool, noOtherContentMut bool) {
	if realIno == 0 {
		if w.inFlightRecoverMut > 0 {
			w.inFlightRecoverMut--
		}
		w.recordContentMutLocked(0)
		return false, false
	}
	if c := w.inFlightContentMut[realIno]; c <= 1 {
		delete(w.inFlightContentMut, realIno)
	} else {
		w.inFlightContentMut[realIno] = c - 1
	}
	buf := w.inodes[realIno]
	noOtherActive := !tok.overlapped && !w.hasActiveContentMutLocked(realIno)
	sameBufNoMut := buf != nil && tok.buf == buf && buf.contentMutGen == tok.gen
	newBufNoMut := buf != nil && tok.buf == nil && buf.contentMutGen == 0 && !w.inodeFlushedSinceLocked(realIno, tok.flushGen)
	noOtherContentMut = noOtherActive && (buf == nil || sameBufNoMut || newBufNoMut)
	clean = noOtherActive &&
		(buf == nil || (sameBufNoMut && buf.flushGen == tok.bufFlushGen)) &&
		(tok.buf != nil || !w.inodeFlushedSinceLocked(realIno, tok.flushGen))
	w.recordContentMutLocked(realIno)
	return clean, noOtherContentMut
}

// abortContentMutLocked releases an in-flight content mutation token when the
// remote operation is proven to have changed no content, size, or revision
// (e.g. CopyFileRange returning (0, nil) or a no-op Fallocate), leaving
// buf.contentMutGen, buf.baseRevision, and flushDoneSeq undisturbed.
func (w *FS) abortContentMutLocked(realIno uint64) {
	if realIno == 0 {
		if w.inFlightRecoverMut > 0 {
			w.inFlightRecoverMut--
		}
		return
	}
	if c := w.inFlightContentMut[realIno]; c <= 1 {
		delete(w.inFlightContentMut, realIno)
	} else {
		w.inFlightContentMut[realIno] = c - 1
	}
}

func isNonMutatingCreateErr(err error) bool {
	return errors.Is(err, inofs.ErrNotFound) ||
		errors.Is(err, inofs.ErrExist) ||
		errors.Is(err, inofs.ErrNotDir) ||
		errors.Is(err, inofs.ErrIsDir) ||
		errors.Is(err, inofs.ErrPermission) ||
		errors.Is(err, inofs.ErrAccess) ||
		errors.Is(err, inofs.ErrInvalid) ||
		errors.Is(err, inofs.ErrNameTooLong) ||
		errors.Is(err, inofs.ErrNoSys) ||
		errors.Is(err, inofs.ErrNotSup) ||
		errors.Is(err, inofs.ErrReadOnly)
}

const defaultFenceLookupTimeout = 5 * time.Second

func (w *FS) fenceLookupTimeout() time.Duration {
	if d := w.cfg.commitWaitTimeout(); d > 0 {
		return d
	}
	return defaultFenceLookupTimeout
}

func (w *FS) fenceAmbiguousCreateTruncateError(
	ctx context.Context,
	resParent uint64,
	name string,
	mutTok directMutToken,
	createErr error,
) {
	if isNonMutatingCreateErr(createErr) {
		w.mu.Lock()
		w.endDirectMutLocked(0, mutTok, nil)
		w.recordInodeFlushCommitLocked(0)
		w.mu.Unlock()
		return
	}

	// On a shared mount, a peer can rename or replace (resParent, name) before a
	// follow-up Lookup runs, making post-failure path lookup unreliable. Fail
	// closed across all dirty inodes so neither the truncated inode nor a moved
	// or replaced inode can install a stale flush reply or adopt an unattributed
	// remote revision.
	if !w.cfg.Exclusive {
		w.mu.Lock()
		w.endDirectMutLocked(0, mutTok, nil)
		w.recordInodeFlushCommitLocked(0)
		w.recordContentMutLocked(0)
		for _, buf := range w.inodes {
			invalidateBufBaseAttrLocked(buf)
		}
		w.mu.Unlock()
		return
	}

	// Exclusive mount: acquireNSKeys(resParent, name) serializes local namespace
	// mutations and no peers exist, so a bounded Lookup reliably identifies the
	// target inode without disturbing unrelated dirty inodes.
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.fenceLookupTimeout())
	targetAttr, lerr := w.Inner.Lookup(lookupCtx, resParent, name)
	cancel()

	w.mu.Lock()
	w.endDirectMutLocked(0, mutTok, nil)
	w.recordInodeFlushCommitLocked(0)
	switch {
	case lerr == nil && targetAttr.Ino > inofs.RootIno:
		w.recordContentMutLocked(targetAttr.Ino)
		if buf := w.inodes[targetAttr.Ino]; buf != nil {
			invalidateBufBaseAttrLocked(buf)
		}
	case lerr != nil && !errors.Is(lerr, inofs.ErrNotFound):
		// Double-fault fallback: neither Create nor Lookup identified the target.
		w.recordContentMutLocked(0)
		for _, buf := range w.inodes {
			invalidateBufBaseAttrLocked(buf)
		}
	}
	w.mu.Unlock()
}

func fallocateLeavesBufUnchanged(mode uint32, off, end int64, buf *inodeBuf, err error) bool {
	if err != nil {
		return false
	}
	if mode&inofs.FallocPunchHole != 0 {
		return buf != nil && buf.hasBaseSize && buf.baseSize >= 0 && off >= buf.baseSize
	}
	if mode&inofs.FallocZeroRange != 0 {
		return mode&inofs.FallocKeepSize != 0 && buf != nil && buf.hasBaseSize && buf.baseSize >= 0 && off >= buf.baseSize
	}
	// Plain preallocation (neither PUNCH_HOLE nor ZERO_RANGE): FallocKeepSize
	// never mutates content, size, or revision; without FallocKeepSize it is a
	// no-op when end <= existing file size.
	if mode&inofs.FallocKeepSize != 0 {
		return true
	}
	return buf != nil && buf.hasBaseSize && buf.baseSize >= 0 && end <= buf.baseSize
}

type openAttrFillSnap struct {
	flushGen  uint64
	directGen uint64
	activeMut bool
}

func (w *FS) snapshotOpenAttrFillLocked(realIno uint64) openAttrFillSnap {
	return openAttrFillSnap{
		flushGen:  w.flushCommitGen,
		directGen: w.directMutGen,
		activeMut: w.hasActiveDirectMutLocked(realIno),
	}
}

func (w *FS) setOpenAttrIfFreshLocked(realIno uint64, attr inofs.Attr, snap openAttrFillSnap) bool {
	if !w.useOpenAttr() || realIno <= inofs.RootIno || IsTempIno(realIno) {
		return false
	}
	if snap.activeMut ||
		w.hasActiveDirectMutLocked(realIno) ||
		w.inodeFlushedSinceLocked(realIno, snap.flushGen) ||
		w.inodeDirectMutSinceLocked(realIno, snap.directGen) {
		return false
	}
	w.setOpenAttrLocked(realIno, attr)
	return true
}

func (w *FS) useOpenAttr() bool {
	return w.cfg.Exclusive && w.cfg.Policy != PolicyWriteSync
}

func (w *FS) setOpenAttrLocked(realIno uint64, attr inofs.Attr) {
	if !w.useOpenAttr() || realIno <= inofs.RootIno || IsTempIno(realIno) {
		return
	}
	if attr.Kind != inofs.KindRegular || w.unlinkedInos[realIno] {
		return
	}
	if w.hasActiveDirectMutLocked(realIno) {
		delete(w.openAttr, realIno)
		return
	}
	if w.openCounts[realIno] == 0 && w.inodes[realIno] == nil {
		delete(w.openAttr, realIno)
		return
	}
	if attr.Ino == 0 {
		attr.Ino = realIno
	}
	w.openAttr[realIno] = attr
}

func (w *FS) canReadOpenAttrLocked(realIno uint64) (inofs.Attr, bool) {
	if !w.useOpenAttr() || realIno <= inofs.RootIno || IsTempIno(realIno) {
		return inofs.Attr{}, false
	}
	if w.hasActiveDirectMutLocked(realIno) {
		return inofs.Attr{}, false
	}
	a, ok := w.openAttr[realIno]
	if !ok || a.Kind != inofs.KindRegular {
		return inofs.Attr{}, false
	}
	return a, true
}

func (w *FS) deleteOpenAttrLocked(realIno uint64) {
	if realIno == 0 {
		clear(w.openAttr)
		return
	}
	delete(w.openAttr, realIno)
}

func (w *FS) gcOpenAttrLocked(realIno uint64) {
	if w.openCounts[realIno] == 0 && w.inodes[realIno] == nil {
		delete(w.openAttr, realIno)
	}
}

type directMutToken struct {
	directGen  uint64
	flushGen   uint64
	overlapped bool
}

func (w *FS) beginDirectMutLocked(realIno uint64) directMutToken {
	var overlapped bool
	if realIno == 0 {
		overlapped = w.inFlightGlobalMut > 0 || len(w.inFlightDirectMut) > 0 || len(w.inFlightLinks) > 0
		w.inFlightGlobalMut++
		clear(w.openAttr)
	} else {
		overlapped = w.hasActiveDirectMutLocked(realIno)
		w.inFlightDirectMut[realIno]++
		delete(w.openAttr, realIno)
	}
	w.recordDirectMutLocked(realIno)
	return directMutToken{
		directGen:  w.directMutGen,
		flushGen:   w.flushCommitGen,
		overlapped: overlapped,
	}
}

func (w *FS) endDirectMutLocked(realIno uint64, tok directMutToken, fresh *inofs.Attr) bool {
	if realIno == 0 {
		if w.inFlightGlobalMut > 0 {
			w.inFlightGlobalMut--
		}
	} else {
		if c := w.inFlightDirectMut[realIno]; c <= 1 {
			delete(w.inFlightDirectMut, realIno)
		} else {
			w.inFlightDirectMut[realIno] = c - 1
		}
	}

	target := realIno
	if target == 0 && fresh != nil {
		target = fresh.Ino
	}
	clean := !tok.overlapped &&
		fresh != nil &&
		fresh.Kind == inofs.KindRegular &&
		target > inofs.RootIno &&
		!IsTempIno(target) &&
		!w.unlinkedInos[target] &&
		!w.hasActiveDirectMutLocked(target) &&
		!w.inodeDirectMutSinceLocked(target, tok.directGen) &&
		!w.inodeFlushedSinceLocked(target, tok.flushGen)

	w.recordDirectMutLocked(realIno)
	w.deleteOpenAttrLocked(realIno)
	if clean {
		w.setOpenAttrLocked(target, *fresh)
	}
	return clean
}

func applyBufOverlayToAttrLocked(buf *inodeBuf, attr *inofs.Attr) {
	if buf == nil || attr == nil {
		return
	}
	attr.Size = buf.effectiveSize(attr.Size)
	attr.Blocks = inofs.CalcBlocks(attr.Size)
	if buf.hasLastModTime && buf.lastModTime.After(attr.Mtime) {
		attr.Mtime = buf.lastModTime
		if attr.Mtime.After(attr.Ctime) {
			attr.Ctime = attr.Mtime
		}
	}
	if buf.meta != nil {
		buf.meta.applyToAttr(attr)
	}
}

// PinIno records an external inode pin (such as a FUSE kernel lookup ref)
// and propagates it to the underlying InodePinner once the inode is backed by
// a real remote inode (including across deferred tempIno materialization).
func (w *FS) PinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	w.externalPins[resolved]++
	w.syncInoPinLocked(resolved)
	w.mu.Unlock()
}

// TryPinIno implements inofs.TryInodePinner, atomically pinning ino only when
// its identity is currently live (either a live deferred tempIno or a live
// underlying inode).
func (w *FS) TryPinIno(ino uint64) bool {
	if ino <= inofs.RootIno {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	resolved := w.resolveInoLocked(ino)
	if w.unlinkedInos[resolved] {
		return false
	}
	if IsTempIno(resolved) {
		if _, ok := w.tempNodes[resolved]; ok {
			w.externalPins[resolved]++
			return true
		}
		return false
	}
	if w.pinnedInos[resolved] {
		w.externalPins[resolved]++
		return true
	}
	if !w.tryPinInnerLocked(resolved) {
		return false
	}
	w.pinnedInos[resolved] = true
	w.externalPins[resolved]++
	return true
}

func (w *FS) tryPinInnerLocked(ino uint64) bool {
	if w.pinner == nil {
		return true
	}
	if tp, ok := w.pinner.(inofs.TryInodePinner); ok {
		return tp.TryPinIno(ino)
	}
	w.pinner.PinIno(ino)
	return true
}

// UnpinIno releases one external inode pin previously acquired via PinIno.
func (w *FS) UnpinIno(ino uint64) {
	if ino <= inofs.RootIno {
		return
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	if c := w.externalPins[resolved]; c <= 1 {
		delete(w.externalPins, resolved)
	} else {
		w.externalPins[resolved] = c - 1
	}
	w.syncInoPinLocked(resolved)
	w.mu.Unlock()
}

func (w *FS) wrapLookupPinCtx(ctx context.Context, outerReceipt *inofs.LookupPinReceipt) (context.Context, *inofs.LookupPinReceipt) {
	if outerReceipt == nil {
		return ctx, nil
	}
	innerReceipt := inofs.NewLookupPinReceipt()
	return inofs.WithLookupPin(ctx, innerReceipt), innerReceipt
}

func (w *FS) adoptInnerLookupPinLocked(
	innerReceipt, outerReceipt *inofs.LookupPinReceipt,
	realIno, visibleIno uint64,
) {
	if innerReceipt == nil || outerReceipt == nil || realIno <= inofs.RootIno {
		return
	}
	if !innerReceipt.Take(realIno) {
		return
	}
	w.externalPins[realIno]++
	if !w.pinnedInos[realIno] {
		w.pinnedInos[realIno] = true
	} else if w.pinner != nil {
		w.pinner.UnpinIno(realIno)
	}
	outerReceipt.RecordPinned(visibleIno)
}

func (w *FS) needPinLocked(ino uint64) bool {
	return w.inodes[ino] != nil || w.openCounts[ino] > 0 || w.externalPins[ino] > 0 || w.pendingParentUnlink[ino] > 0
}

func (w *FS) syncInoPinLocked(ino uint64) {
	if ino == 0 || ino == inofs.RootIno || IsTempIno(ino) {
		return
	}
	needPin := w.needPinLocked(ino)
	if needPin && !w.pinnedInos[ino] {
		w.pinnedInos[ino] = true
		if w.pinner != nil {
			w.pinner.PinIno(ino)
		}
	} else if !needPin && w.pinnedInos[ino] {
		delete(w.pinnedInos, ino)
		if w.pinner != nil {
			w.pinner.UnpinIno(ino)
		}
	}
}

func (w *FS) clearBufStageLocked(ino uint64, buf *inodeBuf) string {
	delete(w.stagedTempRealInos, ino)
	return buf.clearStageLocked()
}

func (w *FS) getOrCreateBufLocked(key uint64) *inodeBuf {
	buf, ok := w.inodes[key]
	if !ok {
		buf = &inodeBuf{
			flushMu:   newFlushLock(),
			stageOpID: newStageOpID(),
		}
		w.inodes[key] = buf
		w.syncInoPinLocked(key)
	} else if buf.stageOpID == "" {
		buf.stageOpID = newStageOpID()
	}
	return buf
}

func (w *FS) needsBaseRevision() bool {
	return w.stage != nil && w.cfg.Policy == PolicyWriteBack
}

func (w *FS) captureBaseRevisionIfClean(ctx context.Context, ino uint64) (int64, int64, bool, uint64, error) {
	if !w.needsBaseRevision() {
		return 0, 0, false, 0, nil
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	_, isTemp := w.tempNodes[resolved]
	buf := w.inodes[resolved]
	snapSeq := w.flushDoneSeq
	fillSnap := w.snapshotOpenAttrFillLocked(resolved)
	needFetch := !isTemp && !IsTempIno(resolved) && (buf == nil || (!buf.hasBaseRevision && !buf.baseRevUntrusted && buf.baseRevErr == nil))
	if needFetch {
		if a, ok := w.canReadOpenAttrLocked(resolved); ok && a.Revision > 0 {
			w.mu.Unlock()
			return a.Revision, a.Size, true, snapSeq, nil
		}
	}
	w.mu.Unlock()
	if !needFetch {
		return 0, 0, false, snapSeq, nil
	}
	attr, err := w.Inner.GetAttr(ctx, resolved)
	if err != nil {
		return 0, 0, false, snapSeq, err
	}
	if w.useOpenAttr() {
		w.mu.Lock()
		if attr.Ino == resolved {
			w.setOpenAttrIfFreshLocked(resolved, attr, fillSnap)
		}
		w.mu.Unlock()
	}
	if attr.Revision <= 0 {
		return 0, 0, false, snapSeq, nil
	}
	return attr.Revision, attr.Size, true, snapSeq, nil
}

// refreshBaseRevLocked re-fetches Inner.GetAttr outside w.mu if ino is a clean
// real inode whose baseRevision was not yet captured (or was captured before a
// concurrent flush completed). Caller holds w.mu on entry and exit.
func (w *FS) refreshBaseRevLocked(
	ctx context.Context,
	ino uint64,
	baseRev int64,
	baseSize int64,
	hasBaseRev bool,
	snapSeq uint64,
) (uint64, int64, int64, bool, error) {
	for {
		resolved := w.resolveInoLocked(ino)
		if !w.needsBaseRevision() {
			return resolved, 0, 0, false, nil
		}
		_, isTemp := w.tempNodes[resolved]
		if isTemp || IsTempIno(resolved) {
			return resolved, baseRev, baseSize, hasBaseRev, nil
		}
		if buf := w.inodes[resolved]; buf != nil {
			if buf.hasBaseRevision {
				return resolved, buf.baseRevision, buf.baseSize, true, nil
			}
			if buf.baseRevUntrusted || buf.baseRevErr != nil {
				return resolved, 0, 0, false, nil
			}
		}
		if hasBaseRev && w.flushDoneSeq == snapSeq {
			return resolved, baseRev, baseSize, true, nil
		}
		if a, ok := w.canReadOpenAttrLocked(resolved); ok && a.Revision > 0 {
			return resolved, a.Revision, a.Size, true, nil
		}
		target := resolved
		seqBefore := w.flushDoneSeq
		fillSnap := w.snapshotOpenAttrFillLocked(target)
		w.mu.Unlock()
		attr, err := w.Inner.GetAttr(ctx, target)
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		if buf := w.inodes[resolved]; buf != nil {
			if buf.hasBaseRevision {
				return resolved, buf.baseRevision, buf.baseSize, true, nil
			}
			if buf.baseRevUntrusted || buf.baseRevErr != nil {
				return resolved, 0, 0, false, nil
			}
		}
		if err != nil {
			return resolved, 0, 0, false, err
		}
		if w.flushDoneSeq != seqBefore {
			snapSeq = w.flushDoneSeq
			hasBaseRev = false
			continue
		}
		if attr.Ino == resolved {
			w.setOpenAttrIfFreshLocked(resolved, attr, fillSnap)
		}
		if attr.Revision > 0 {
			return resolved, attr.Revision, attr.Size, true, nil
		}
		return resolved, 0, 0, false, nil
	}
}

// clearBufBaseAttrLocked resets buf's WAL base metadata right before an
// immediately following trusted capture (e.g. Open(O_TRUNC) after wiping
// buffered intervals).
func clearBufBaseAttrLocked(buf *inodeBuf) {
	buf.hasBaseRevision = false
	buf.baseRevision = 0
	buf.hasBaseSize = false
	buf.baseSize = 0
	buf.baseRevUntrusted = false
	buf.baseRevErr = nil
	if buf.stagedOnDisk {
		buf.stagedDirtyGen = 0
	}
}

// invalidateBufBaseAttrLocked clears buf's WAL base revision and marks its
// provenance untrusted so subsequent writes and WAL staging fail closed instead
// of adopting an unattributed backend revision (which could belong to a peer
// edit). Trusted provenance is restored only when a later non-stale local
// commit succeeds, Open(O_TRUNC) wipes and re-stats buf, or buf flushes
// completely and is retired.
func invalidateBufBaseAttrLocked(buf *inodeBuf) {
	buf.hasBaseRevision = false
	buf.baseRevision = 0
	buf.hasBaseSize = false
	buf.baseSize = 0
	buf.baseRevUntrusted = true
	buf.baseRevErr = nil
	if buf.stagedOnDisk {
		buf.stagedDirtyGen = 0
	}
}

// reconcileStaleFlushBaseAttrLocked reconciles buf's WAL base revision when a
// remote content commit finishes after an intervening content mutation on the
// same inode (staleContentReply == true).
//
// Because backend revisions increase strictly monotonically per content commit:
//   - committedAttr.Revision <= buf.baseRevision proves the backend state at
//     buf.baseRevision already includes (or supersedes) this flush commit—either
//     an intervening local truncate/mutation committed later (<), or Open(O_TRUNC)'s
//     follow-up GetAttr already observed this flush's committed revision (==).
//     Preserve buf.baseRevision so any subsequent peer edit is still detected
//     during WAL crash recovery.
//   - committedAttr.Revision > buf.baseRevision (outside startup Recover):
//       * On exclusive mounts (no remote peers), or when no actual content
//         mutation bumped buf.contentMutGen (i.e. only an in-flight direct op
//         token such as a no-op EOF CopyFileRange or no-op Fallocate overlapped
//         the flush), advance buf.baseRevision to committedAttr.Revision so
//         later peer edits are still fenced while preserving single-client and
//         overlapping no-op recovery. (If an active direct op actually mutates
//         the inode or fails, its completion path calls
//         invalidateBufBaseAttrLocked(buf) to fail closed.)
//       * On shared mounts when a content mutation actually intervened
//         (contentMutGenChanged == true, e.g. Open(O_TRUNC)), an ordinary
//         non-CAS flush committing after the truncate can land on top of an
//         intervening peer write (e.g. a disjoint tail). Do NOT absorb that
//         revision into a buffer carrying a truncate floor—fail closed instead.
//   - Otherwise (missing revision, unverified/invalidated buf base, or startup
//     Recover in flight), invalidate buf's base revision so WAL staging fails
//     closed rather than adopting an unattributed remote revision.
//
// Returns true when buf's base revision/size state was updated or invalidated.
func (w *FS) reconcileStaleFlushBaseAttrLocked(
	buf *inodeBuf,
	committedAttr inofs.Attr,
	hasCommittedAttr bool,
	contentMutGenChanged bool,
) bool {
	if buf.hasBaseRevision && buf.baseRevision > 0 && hasCommittedAttr && committedAttr.Revision > 0 {
		if committedAttr.Revision <= buf.baseRevision {
			return false
		}
		if committedAttr.Revision > buf.baseRevision &&
			w.inFlightRecoverMut == 0 &&
			(w.cfg.Exclusive || !contentMutGenChanged) {
			updateBufCommittedAttrLocked(buf, committedAttr)
			return true
		}
	}
	invalidateBufBaseAttrLocked(buf)
	return true
}

func (w *FS) setBufBaseRevisionLocked(buf *inodeBuf, rev, size int64, hasRev bool) {
	if !hasRev || rev <= 0 || buf.hasBaseRevision || buf.baseRevUntrusted || buf.baseRevErr != nil {
		return
	}
	buf.baseRevision = rev
	buf.hasBaseRevision = true
	buf.baseSize = size
	buf.hasBaseSize = size >= 0
	buf.baseRevErr = nil
	if buf.stageOpID == "" {
		buf.stageOpID = newStageOpID()
	}
}

func updateBufBaseRevisionLocked(buf *inodeBuf, attr inofs.Attr) {
	if attr.Revision <= 0 {
		return
	}
	buf.baseRevision = attr.Revision
	buf.hasBaseRevision = true
	buf.baseSize = attr.Size
	buf.hasBaseSize = attr.Size >= 0
	buf.baseRevUntrusted = false
	buf.baseRevErr = nil
}

func updateBufCommittedAttrLocked(buf *inodeBuf, attr inofs.Attr) {
	if attr.Size >= 0 {
		buf.baseSize = attr.Size
		buf.hasBaseSize = true
	}
	if attr.Revision > 0 {
		updateBufBaseRevisionLocked(buf, attr)
	}
}

// syncBufAccountingLocked reconciles buf's RAM budget charge and total dirty
// byte counters against buf's current intervals and inFlight spans.
func (w *FS) syncBufAccountingLocked(buf *inodeBuf) {
	targetMem := buf.intervals.memBytes() + buf.inFlight.memBytes()
	targetTotal := buf.totalBufferedBytes()

	if targetMem != buf.budgetCharged {
		diff := targetMem - buf.budgetCharged
		buf.budgetCharged = targetMem
		w.totalMemDirty.Add(diff)
		if w.cfg.Budget != nil {
			if diff < 0 {
				w.cfg.Budget.Release(membudget.ClassWriteBuffer, -diff)
			} else {
				w.cfg.Budget.ForceCharge(membudget.ClassWriteBuffer, diff)
			}
		}
	}
	if targetTotal != buf.dirtyAccounted {
		diff := targetTotal - buf.dirtyAccounted
		buf.dirtyAccounted = targetTotal
		w.totalDirty.Add(diff)
	}
}

func (w *FS) pendingCountLocked() int {
	n := len(w.tempNodes) + len(w.pendingUnlinks)
	for ino, b := range w.inodes {
		if _, isTemp := w.tempNodes[ino]; isTemp {
			continue
		}
		if b.hasPendingFlush() {
			n++
		}
	}
	return n
}

// PendingInode describes a real inode with uncommitted writeback state or an
// in-flight flush. Ino is the visible inode number returned to upper layers.
type PendingInode struct {
	Ino      uint64
	InFlight bool
}

// PendingDentry describes a deferred create that has not materialized yet.
type PendingDentry struct {
	ParentIno uint64
	Name      string
	TempIno   uint64
	InFlight  bool
}

// PendingSnapshot is an immutable point-in-time view of writeback state that
// a published bind could hide. All inode numbers are visible upper-layer IDs.
type PendingSnapshot struct {
	Inodes   []PendingInode
	Dentries []PendingDentry
}

// HasPendingWrite checks one visible inode at Forget without copying the full snapshot.
func (w *FS) HasPendingWrite(ino uint64) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	ino = w.resolveInoLocked(ino)
	if w.tempNodes[ino] != nil {
		return true
	}
	if w.unlinkedInos[ino] || w.pendingParentUnlink[ino] > 0 {
		return true
	}
	buf := w.inodes[ino]
	return buf != nil && (buf.hasPendingFlush() || buf.hasInFlightFlush())
}

// PendingSnapshot returns a consistent, sorted copy of pending writeback state
// without performing I/O or exposing internal maps and slices.
func (w *FS) PendingSnapshot() PendingSnapshot {
	if w == nil {
		return PendingSnapshot{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	var snap PendingSnapshot
	for ino, buf := range w.inodes {
		if buf == nil {
			continue
		}
		if _, isTemp := w.tempNodes[ino]; isTemp {
			continue
		}
		inFlight := buf.hasInFlightFlush()
		if !buf.hasPendingFlush() && !inFlight {
			continue
		}
		snap.Inodes = append(snap.Inodes, PendingInode{
			Ino:      w.visibleInoLocked(ino),
			InFlight: inFlight,
		})
	}
	for dk, tempIno := range w.pendingDentries {
		_, inFlight := w.inFlightCreates[tempIno]
		snap.Dentries = append(snap.Dentries, PendingDentry{
			ParentIno: w.visibleInoLocked(dk.parent),
			Name:      dk.name,
			TempIno:   tempIno,
			InFlight:  inFlight,
		})
	}
	for dk, u := range w.pendingUnlinks {
		snap.Dentries = append(snap.Dentries, PendingDentry{
			ParentIno: w.visibleInoLocked(dk.parent),
			Name:      dk.name,
			InFlight:  u.inFlight,
		})
	}
	sort.Slice(snap.Inodes, func(i, j int) bool {
		return snap.Inodes[i].Ino < snap.Inodes[j].Ino
	})
	sort.Slice(snap.Dentries, func(i, j int) bool {
		if snap.Dentries[i].ParentIno != snap.Dentries[j].ParentIno {
			return snap.Dentries[i].ParentIno < snap.Dentries[j].ParentIno
		}
		return snap.Dentries[i].Name < snap.Dentries[j].Name
	})
	return snap
}

/* Spill-to-Disk Memory Reclaimer and Write Path */

// reclaimRAM implements membudget.Reclaimer. It spills dirty in-memory write
// buffers to WriteCacheDir to free up to target RAM bytes without ever calling
// Budget.Acquire/Charge or acquiring flushMu/drainMu.
func (w *FS) reclaimRAM(target int64) int64 {
	if w.spill == nil || target <= 0 {
		return 0
	}
	type candidate struct {
		ino         uint64
		memBytes    int64
		lastDirtyAt time.Time
	}

	w.mu.Lock()
	var list []candidate
	for ino, buf := range w.inodes {
		if m := buf.intervals.memBytes(); m > 0 {
			list = append(list, candidate{
				ino:         ino,
				memBytes:    m,
				lastDirtyAt: buf.lastDirtyAt,
			})
		}
	}
	w.mu.Unlock()

	if len(list) == 0 {
		return 0
	}
	// Spill largest / oldest buffers first so pressure resolves quickly.
	sort.Slice(list, func(i, j int) bool {
		if list[i].memBytes != list[j].memBytes {
			return list[i].memBytes > list[j].memBytes
		}
		return list[i].lastDirtyAt.Before(list[j].lastDirtyAt)
	})

	var totalFreed int64
	for _, c := range list {
		if totalFreed >= target {
			break
		}
		freed, err := w.spillInodeMem(context.Background(), c.ino, false)
		if err != nil {
			if errors.Is(err, inofs.ErrNoSpace) {
				break
			}
			continue
		}
		totalFreed += freed
	}
	return totalFreed
}

func (w *FS) bgLoopActive() bool {
	if !w.cfg.asyncWorkers() {
		return false
	}
	w.bgMu.Lock()
	active := w.bgStarted && !w.bgStopped
	w.bgMu.Unlock()
	return active
}

func (w *FS) onSpillPressure() {
	w.wakeStreaming()
	w.wakeWorkers()
}

// reserveSpillSpace reserves n bytes from w.spill without holding any writeback
// lock or spillFile refcount. When background flush workers are active, it
// blocks with context-aware backpressure and wakes flushers immediately; in
// PolicyCloseSync without a background loop, it synchronously flushes one
// spilled inode at a time to reclaim spill quota.
func (w *FS) reserveSpillSpace(ctx context.Context, n int64) error {
	if w.spill == nil || n <= 0 {
		return nil
	}
	if w.bgLoopActive() {
		return w.spill.reserveCtx(ctx, n, true, w.onSpillPressure)
	}
	for {
		err := w.spill.tryReserve(n)
		if err == nil || !errors.Is(err, inofs.ErrNoSpace) {
			return err
		}
		if w.cfg.Policy != PolicyCloseSync || (w.spill.maxBytes > 0 && n > w.spill.maxBytes) || w.spill.UsedBytes() == 0 {
			return inofs.ErrNoSpace
		}
		flushed, ferr := w.flushOneSpilledInode(ctx)
		if ferr != nil {
			return ferr
		}
		if !flushed {
			return inofs.ErrNoSpace
		}
	}
}

// spillInodeMem spills currently unspilled in-memory spans of ino into a disk
// spillFile, releasing the RAM bytes back to membudget.Budget. When allowWait
// is true, spill quota saturation applies context-aware backpressure while
// holding zero writeback locks and zero spillFile references.
func (w *FS) spillInodeMem(ctx context.Context, ino uint64, allowWait bool) (int64, error) {
	if w.spill == nil {
		return 0, inofs.ErrNoSpace
	}

	var (
		resolved   uint64
		candidates []memSpillCandidate
		sf         *spillFile
		reserved   int64
		totalBytes int64
	)
	defer func() {
		if reserved > 0 {
			w.spill.releaseBytes(reserved)
		}
	}()

	for {
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		buf := w.inodes[resolved]
		if buf == nil {
			w.mu.Unlock()
			return 0, nil
		}
		needBytes := buf.intervals.memBytes()
		w.mu.Unlock()
		if needBytes <= 0 {
			return 0, nil
		}
		if w.spill.maxBytes > 0 && needBytes > w.spill.maxBytes {
			needBytes = w.spill.maxBytes
		}

		if allowWait {
			if err := w.reserveSpillSpace(ctx, needBytes); err != nil {
				return 0, err
			}
		} else {
			if err := w.spill.tryReserve(needBytes); err != nil {
				if errors.Is(err, inofs.ErrNoSpace) {
					w.onSpillPressure()
				}
				return 0, err
			}
		}
		reserved = needBytes

		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		buf = w.inodes[resolved]
		if buf == nil || buf.intervals.memBytes() == 0 {
			w.mu.Unlock()
			return 0, nil
		}
		candidates = buf.intervals.markMemSpansForSpillLimit(reserved)
		if len(candidates) == 0 {
			smallest := buf.intervals.minUnspilledMemSpan()
			w.mu.Unlock()
			w.spill.releaseBytes(reserved)
			reserved = 0
			if smallest <= 0 {
				return 0, nil
			}
			if w.spill.maxBytes > 0 && smallest > w.spill.maxBytes {
				return 0, inofs.ErrNoSpace
			}
			continue
		}
		totalBytes = 0
		for _, c := range candidates {
			totalBytes += int64(len(c.data))
		}
		sf = buf.activeSpill
		if sf != nil && sf.isFrozen() {
			sf = nil
		}
		if sf != nil {
			sf.retain()
		}
		w.mu.Unlock()

		if excess := reserved - totalBytes; excess > 0 {
			w.spill.releaseBytes(excess)
			reserved = totalBytes
		}
		break
	}

	clearFlags := func() {
		w.mu.Lock()
		if cur := w.inodes[w.resolveInoLocked(ino)]; cur != nil {
			cur.intervals.clearSpillingFlags(candidates)
		}
		w.mu.Unlock()
	}

	var heldFiles []*spillFile
	if sf != nil {
		heldFiles = append(heldFiles, sf)
	}
	releaseHeld := func() {
		for _, h := range heldFiles {
			h.release()
		}
	}

	var err error
	if sf == nil {
		sf, err = w.spill.createFile(resolved)
		if err != nil {
			clearFlags()
			return 0, err
		}
		heldFiles = append(heldFiles, sf)
	}

	reps := make([]spilledMemReplacement, 0, len(candidates))
	for _, c := range candidates {
		fileOff, werr := sf.appendReserved(c.data)
		if errors.Is(werr, errSpillFrozen) {
			sf, err = w.spill.createFile(resolved)
			if err != nil {
				releaseHeld()
				clearFlags()
				return 0, err
			}
			heldFiles = append(heldFiles, sf)
			fileOff, werr = sf.appendReserved(c.data)
		}
		if werr != nil {
			releaseHeld()
			clearFlags()
			return 0, werr
		}
		reserved -= int64(len(c.data))
		reps = append(reps, spilledMemReplacement{
			start:   c.start,
			data:    c.data,
			spill:   sf,
			fileOff: fileOff,
		})
	}

	w.mu.Lock()
	resolved = w.resolveInoLocked(ino)
	buf := w.inodes[resolved]
	var freedRAM int64
	if buf != nil {
		freedRAM = buf.intervals.commitSpilledMemSpans(reps)
		if freedRAM > 0 && (buf.activeSpill == nil || buf.activeSpill.isFrozen()) {
			buf.detachActiveSpillLocked()
			sf.retain()
			buf.activeSpill = sf
		}
		buf.intervalGen++
		w.syncBufAccountingLocked(buf)
	}
	w.mu.Unlock()

	releaseHeld()
	if w.spill.HighWater() {
		w.wakeStreaming()
		w.wakeWorkers()
	}
	return freedRAM, nil
}

func (w *FS) writeToSpill(ctx context.Context, ino uint64, off int64, data []byte, baseRev, baseSize int64, hasBaseRev bool, snapSeq uint64) (int, error) {
	reqBytes := int64(len(data))
	var reserved int64
	defer func() {
		if reserved > 0 {
			w.spill.releaseBytes(reserved)
		}
	}()

	for {
		w.mu.Lock()
		resolved, curBaseRev, curBaseSize, curHasBaseRev, revErr := w.refreshBaseRevLocked(ctx, ino, baseRev, baseSize, hasBaseRev, snapSeq)
		if revErr != nil {
			w.mu.Unlock()
			return 0, revErr
		}
		baseRev, baseSize, hasBaseRev = curBaseRev, curBaseSize, curHasBaseRev
		ioSnapSeq := w.flushDoneSeq
		buf := w.getOrCreateBufLocked(resolved)
		w.setBufBaseRevisionLocked(buf, baseRev, baseSize, hasBaseRev)
		sf := buf.activeSpill
		snapGen := buf.intervalGen
		if reserved == 0 && sf != nil && !sf.isFrozen() {
			if fileOff, ok := buf.intervals.findInPlaceSpill(off, reqBytes, sf); ok {
				sf.retain()
				w.mu.Unlock()

				err := sf.writeInPlace(fileOff, data)
				if err == nil {
					now := time.Now()
					w.mu.Lock()
					resolved, curBaseRev, curBaseSize, curHasBaseRev, revErr = w.refreshBaseRevLocked(ctx, ino, baseRev, baseSize, hasBaseRev, ioSnapSeq)
					if revErr != nil {
						w.mu.Unlock()
						sf.release()
						return 0, revErr
					}
					cur := w.getOrCreateBufLocked(resolved)
					w.setBufBaseRevisionLocked(cur, curBaseRev, curBaseSize, curHasBaseRev)
					if cur.intervalGen != snapGen {
						cur.intervals.insertSpilled(off, reqBytes, sf, fileOff)
						cur.intervalGen++
						w.syncBufAccountingLocked(cur)
					}
					end := off + reqBytes
					if !cur.hasLogicalSize || end > cur.logicalSize {
						cur.hasLogicalSize = true
						cur.logicalSize = end
					}
					cur.markDirtyLocked()
					cur.lastDirtyAt = now
					cur.lastWriteAt = now
					cur.recordDataModTimeLocked(now)
					if tn, ok := w.tempNodes[resolved]; ok {
						tn.touchDataModTime(now)
					}
					streamReady := w.maybeSignalStreamLocked(cur)
					w.mu.Unlock()

					sf.release()
					highWater := w.spill.HighWater()
					if streamReady || highWater {
						w.wakeStreaming()
					}
					if w.cfg.Policy == PolicyWriteBack || highWater {
						w.wakeWorkers()
					}
					return len(data), nil
				}
				sf.release()
				if errors.Is(err, errSpillFrozen) {
					continue
				}
				return 0, err
			}
		}
		if reserved == 0 {
			// Release w.mu while holding zero spillFile refs before waiting for
			// spill space so background flushes can destroy spill files freely.
			w.mu.Unlock()
			if err := w.reserveSpillSpace(ctx, reqBytes); err != nil {
				return 0, err
			}
			reserved = reqBytes
			continue
		}
		if sf != nil && sf.isFrozen() {
			sf = nil
		}
		if sf != nil {
			sf.retain()
		}
		w.mu.Unlock()

		createdNew := false
		if sf == nil {
			var err error
			sf, err = w.spill.createFile(resolved)
			if err != nil {
				return 0, err
			}
			createdNew = true
		}

		fileOff, err := sf.appendReserved(data)
		if err != nil {
			sf.release()
			if errors.Is(err, errSpillFrozen) {
				continue
			}
			return 0, err
		}
		reserved = 0

		now := time.Now()
		w.mu.Lock()
		resolved, curBaseRev, curBaseSize, curHasBaseRev, revErr = w.refreshBaseRevLocked(ctx, ino, baseRev, baseSize, hasBaseRev, ioSnapSeq)
		if revErr != nil {
			w.mu.Unlock()
			sf.release()
			return 0, revErr
		}
		buf = w.getOrCreateBufLocked(resolved)
		w.setBufBaseRevisionLocked(buf, curBaseRev, curBaseSize, curHasBaseRev)
		if createdNew && (buf.activeSpill == nil || buf.activeSpill.isFrozen()) {
			buf.detachActiveSpillLocked()
			sf.retain()
			buf.activeSpill = sf
		}
		buf.intervals.insertSpilled(off, reqBytes, sf, fileOff)
		end := off + reqBytes
		if !buf.hasLogicalSize || end > buf.logicalSize {
			buf.hasLogicalSize = true
			buf.logicalSize = end
		}
		buf.markDirtyLocked()
		buf.intervalGen++
		buf.lastDirtyAt = now
		buf.lastWriteAt = now
		buf.recordDataModTimeLocked(now)
		if tn, ok := w.tempNodes[resolved]; ok {
			tn.touchDataModTime(now)
		}
		w.syncBufAccountingLocked(buf)
		streamReady := w.maybeSignalStreamLocked(buf)
		w.mu.Unlock()

		sf.release()
		highWater := w.spill.HighWater()
		if streamReady || highWater {
			w.wakeStreaming()
		}
		if w.cfg.Policy == PolicyWriteBack || highWater {
			w.wakeWorkers()
		}
		return len(data), nil
	}
}

/* Core Filesystem Operations */

func (w *FS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if len(name) > inofs.MaxNameLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}

	outerReceipt := inofs.LookupPinFrom(ctx)
	for attempt := 0; attempt < maxFlushAttrRetries; attempt++ {
		w.mu.Lock()
		resParent := w.resolveInoLocked(parent)
		dk := dentryKey{parent: resParent, name: name}
		if tempIno, ok := w.pendingDentries[dk]; ok {
			tn := w.tempNodes[tempIno]
			buf := w.inodes[tempIno]
			var sz int64
			var meta *dirtyMeta
			if buf != nil {
				sz = buf.effectiveDirtySize()
				meta = buf.meta
			}
			attr := tn.attr(sz, meta)
			if outerReceipt != nil {
				w.externalPins[tempIno]++
				outerReceipt.RecordPinned(tempIno)
			}
			w.mu.Unlock()
			return attr, nil
		}
		if _, unlinking := w.pendingUnlinks[dk]; unlinking {
			w.mu.Unlock()
			return inofs.Attr{}, inofs.ErrNotFound
		}
		fillSnap := w.snapshotOpenAttrFillLocked(0)
		w.mu.Unlock()

		innerCtx, innerReceipt := w.wrapLookupPinCtx(ctx, outerReceipt)
		attr, err := w.Inner.Lookup(innerCtx, resParent, name)
		if err != nil {
			if innerReceipt != nil {
				innerReceipt.ReleaseAll(w.pinner)
			}
			return inofs.Attr{}, err
		}

		out, retry, oerr := w.overlayLookupAttrWithPin(
			dk, attr, fillSnap, innerReceipt, outerReceipt,
		)
		if innerReceipt != nil {
			innerReceipt.ReleaseAll(w.pinner)
		}
		if retry {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return inofs.Attr{}, ctxErr
			}
			continue
		}
		return out, oerr
	}
	return inofs.Attr{}, inofs.ErrAgain
}

func (w *FS) overlayLookupAttrWithPin(
	dk dentryKey,
	attr inofs.Attr,
	fillSnap openAttrFillSnap,
	innerReceipt, outerReceipt *inofs.LookupPinReceipt,
) (inofs.Attr, bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, unlinking := w.pendingUnlinks[dk]; unlinking || w.unlinkedInos[attr.Ino] {
		return inofs.Attr{}, false, inofs.ErrNotFound
	}
	if _, pending := w.pendingDentries[dk]; pending || w.inodeFlushedSinceLocked(attr.Ino, fillSnap.flushGen) {
		return inofs.Attr{}, true, nil
	}
	w.setOpenAttrIfFreshLocked(attr.Ino, attr, fillSnap)
	return w.overlayAttrLocked(attr, innerReceipt, outerReceipt), false, nil
}

func (w *FS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	bypass := inofs.BypassCacheFrom(ctx)
	for attempt := 0; attempt < maxFlushAttrRetries; attempt++ {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if w.unlinkedInos[resolved] {
			w.mu.Unlock()
			return inofs.Attr{}, inofs.ErrNotFound
		}
		if tn, ok := w.tempNodes[resolved]; ok {
			buf := w.inodes[resolved]
			var sz int64
			var meta *dirtyMeta
			if buf != nil {
				sz = buf.effectiveDirtySize()
				meta = buf.meta
			}
			attr := tn.attr(sz, meta)
			w.mu.Unlock()
			return attr, nil
		}
		if !bypass {
			if baseAttr, ok := w.canReadOpenAttrLocked(resolved); ok {
				out := w.overlayAttrLocked(baseAttr, nil, nil)
				w.mu.Unlock()
				return out, nil
			}
		}
		fillSnap := w.snapshotOpenAttrFillLocked(resolved)
		w.mu.Unlock()

		attr, err := w.Inner.GetAttr(ctx, resolved)
		if err != nil {
			if errors.Is(err, inofs.ErrNotFound) {
				w.mu.Lock()
				w.deleteOpenAttrLocked(resolved)
				w.mu.Unlock()
			}
			return inofs.Attr{}, err
		}

		w.mu.Lock()
		curResolved := w.resolveInoLocked(ino)
		if w.unlinkedInos[curResolved] || w.unlinkedInos[attr.Ino] {
			w.deleteOpenAttrLocked(curResolved)
			if attr.Ino != curResolved {
				w.deleteOpenAttrLocked(attr.Ino)
			}
			w.mu.Unlock()
			return inofs.Attr{}, inofs.ErrNotFound
		}
		stale := w.inodeFlushedSinceLocked(resolved, fillSnap.flushGen) ||
			(attr.Ino != resolved && w.inodeFlushedSinceLocked(attr.Ino, fillSnap.flushGen)) ||
			(curResolved != resolved && w.inodeFlushedSinceLocked(curResolved, fillSnap.flushGen))
		if stale {
			w.mu.Unlock()
			if ctxErr := ctx.Err(); ctxErr != nil {
				return inofs.Attr{}, ctxErr
			}
			continue
		}
		if attr.Ino == curResolved {
			w.setOpenAttrIfFreshLocked(curResolved, attr, fillSnap)
		}
		out := w.overlayAttrLocked(attr, nil, nil)
		w.mu.Unlock()
		return out, nil
	}
	return inofs.Attr{}, inofs.ErrAgain
}

func (w *FS) overlayAttrWithPin(
	attr inofs.Attr,
	innerReceipt, outerReceipt *inofs.LookupPinReceipt,
) inofs.Attr {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.overlayAttrLocked(attr, innerReceipt, outerReceipt)
}

func (w *FS) overlayAttrLocked(
	attr inofs.Attr,
	innerReceipt, outerReceipt *inofs.LookupPinReceipt,
) inofs.Attr {
	realIno := attr.Ino
	if buf, ok := w.inodes[realIno]; ok {
		applyBufOverlayToAttrLocked(buf, &attr)
	}
	attr.Ino = w.visibleInoLocked(realIno)
	w.adoptInnerLookupPinLocked(innerReceipt, outerReceipt, realIno, attr.Ino)
	return attr
}

func (w *FS) Mkdir(ctx context.Context, parent uint64, name string, mode uint32) (inofs.Attr, error) {
	w.mu.Lock()
	resParent := w.resolveInoLocked(parent)
	w.mu.Unlock()

	releaseNS, err := w.acquireNSKeys(ctx, dentryKey{parent: resParent, name: name})
	if err != nil {
		return inofs.Attr{}, err
	}
	defer releaseNS()

	if err := w.waitPendingUnlinkKey(ctx, resParent, name, w.cfg.commitWaitTimeout()); err != nil {
		return inofs.Attr{}, err
	}

	outerReceipt := inofs.LookupPinFrom(ctx)
	innerCtx, innerReceipt := w.wrapLookupPinCtx(ctx, outerReceipt)
	if innerReceipt != nil {
		defer innerReceipt.ReleaseAll(w.pinner)
	}
	attr, err := w.Inner.Mkdir(innerCtx, resParent, name, mode)
	if err != nil {
		return inofs.Attr{}, err
	}
	return w.overlayAttrWithPin(attr, innerReceipt, outerReceipt), nil
}

func (w *FS) Symlink(ctx context.Context, parent uint64, name, target string) (inofs.Attr, error) {
	w.mu.Lock()
	resParent := w.resolveInoLocked(parent)
	w.mu.Unlock()

	releaseNS, err := w.acquireNSKeys(ctx, dentryKey{parent: resParent, name: name})
	if err != nil {
		return inofs.Attr{}, err
	}
	defer releaseNS()

	if err := w.waitPendingUnlinkKey(ctx, resParent, name, w.cfg.commitWaitTimeout()); err != nil {
		return inofs.Attr{}, err
	}

	outerReceipt := inofs.LookupPinFrom(ctx)
	innerCtx, innerReceipt := w.wrapLookupPinCtx(ctx, outerReceipt)
	if innerReceipt != nil {
		defer innerReceipt.ReleaseAll(w.pinner)
	}
	attr, err := w.Inner.Symlink(innerCtx, resParent, name, target)
	if err != nil {
		return inofs.Attr{}, err
	}
	return w.overlayAttrWithPin(attr, innerReceipt, outerReceipt), nil
}

func (w *FS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if req.Size != nil && *req.Size < 0 {
		return inofs.Attr{}, inofs.ErrInvalid
	}

	// PolicyWriteSync passes straight through (no temp nodes exist in WriteSync).
	if w.cfg.Policy == PolicyWriteSync {
		attr, err := w.Inner.SetAttr(ctx, ino, req)
		w.mu.Lock()
		w.recordInodeFlushCommitLocked(ino)
		if err == nil && attr.Ino != 0 && attr.Ino != ino {
			w.recordInodeFlushCommitLocked(attr.Ino)
		}
		w.mu.Unlock()
		if err != nil {
			return inofs.Attr{}, err
		}
		return attr, nil
	}
	if w.isUnlinkedIno(ino) {
		return inofs.Attr{}, inofs.ErrNotFound
	}

	var (
		baseRev    int64
		baseSize   int64
		hasBaseRev bool
		snapSeq    uint64
		revErr     error
	)
	if req.Size != nil || (req.ExpectedRevision == 0 && (w.cfg.Exclusive || w.cfg.Policy == PolicyWriteBack)) {
		baseRev, baseSize, hasBaseRev, snapSeq, revErr = w.captureBaseRevisionIfClean(ctx, ino)
		if revErr != nil {
			return inofs.Attr{}, revErr
		}
	}

	now := time.Now()
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	if w.unlinkedInos[resolved] {
		w.mu.Unlock()
		return inofs.Attr{}, inofs.ErrNotFound
	}

	// Unmaterialized temp node: update completely in local state.
	if tn, ok := w.tempNodes[resolved]; ok {
		buf := w.getOrCreateBufLocked(resolved)
		if req.Size != nil {
			newSz := *req.Size
			curSize := buf.effectiveDirtySize()
			if newSz < curSize {
				buf.intervals.truncate(newSz)
				buf.inFlight.truncate(newSz)
				if newSz == 0 && buf.intervals.isEmpty() && buf.inFlight.isEmpty() {
					buf.detachActiveSpillLocked()
				}
				if !buf.hasTruncate || newSz < buf.truncateFloor {
					buf.hasTruncate = true
					buf.truncateFloor = newSz
				}
				buf.intervalGen++
				buf.streamReady = w.hasStreamableChunkLocked(buf)
			}
			buf.hasLogicalSize = true
			buf.logicalSize = newSz
			buf.hasPendingSize = true
			buf.pendingSize = newSz
			buf.markDirtyLocked()
			buf.recordDataModTimeLocked(now)
			tn.touchDataModTime(now)
			buf.lastDirtyAt = now
			buf.lastWriteAt = now
			w.syncBufAccountingLocked(buf)
		}
		if hasMetaFields(req) {
			if buf.meta == nil {
				buf.meta = &dirtyMeta{}
			}
			buf.meta.merge(req, now)
			buf.metaGen++
			buf.markDirtyLocked()
			buf.lastDirtyAt = now
			buf.lastWriteAt = now
		}
		attr := tn.attr(buf.effectiveDirtySize(), buf.meta)
		w.mu.Unlock()
		w.wakeWorkers()
		return attr, nil
	}

	// Non-size metadata-only SetAttr in Exclusive / WriteBack mode: coalesce locally.
	metaOnly := req.Size == nil && req.ExpectedRevision == 0 && (w.cfg.Exclusive || w.cfg.Policy == PolicyWriteBack)
	if metaOnly {
		if !hasMetaFields(req) {
			w.mu.Unlock()
			return w.GetAttr(ctx, ino)
		}
		resolved, baseRev, baseSize, hasBaseRev, revErr = w.refreshBaseRevLocked(ctx, ino, baseRev, baseSize, hasBaseRev, snapSeq)
		if revErr != nil {
			w.mu.Unlock()
			return inofs.Attr{}, revErr
		}
		buf := w.getOrCreateBufLocked(resolved)
		w.setBufBaseRevisionLocked(buf, baseRev, baseSize, hasBaseRev)
		if buf.meta == nil {
			buf.meta = &dirtyMeta{}
		}
		buf.meta.merge(req, now)
		buf.metaGen++
		buf.markDirtyLocked()
		buf.lastDirtyAt = now
		buf.lastWriteAt = now
		w.mu.Unlock()
		w.wakeWorkers()
		return w.GetAttr(ctx, ino)
	}

	// Size change (truncate or extend): update dirty intervals & truncate floor.
	if req.Size != nil {
		newSz := *req.Size
		resolved, baseRev, baseSize, hasBaseRev, revErr = w.refreshBaseRevLocked(ctx, ino, baseRev, baseSize, hasBaseRev, snapSeq)
		if revErr != nil {
			w.mu.Unlock()
			return inofs.Attr{}, revErr
		}
		buf := w.getOrCreateBufLocked(resolved)
		w.setBufBaseRevisionLocked(buf, baseRev, baseSize, hasBaseRev)

		// Determine current effective size so pure size extensions (newSz >= curSize)
		// never set hasTruncate or move truncateFloor backward.
		var curSize int64
		if _, hasTrunc := buf.effectiveTruncateFloor(); hasTrunc {
			curSize = buf.effectiveDirtySize()
		} else if buf.hasBaseSize {
			curSize = buf.effectiveSize(buf.baseSize)
		} else if a, ok := w.canReadOpenAttrLocked(resolved); ok && a.Size >= 0 {
			buf.baseSize = a.Size
			buf.hasBaseSize = true
			curSize = buf.effectiveSize(a.Size)
		} else {
			target := resolved
			curBuf := buf
			snapBufFlushGen := buf.flushGen
			sizeContentSnap := w.snapshotContentMutLocked(target, buf)
			fillSnap := w.snapshotOpenAttrFillLocked(target)
			w.mu.Unlock()
			remoteAttr, gerr := w.Inner.GetAttr(ctx, target)
			w.mu.Lock()
			if gerr != nil {
				if w.inodes[target] == buf && !buf.hasPendingFlush() && !buf.hasInFlightFlush() && !buf.hasLogicalSize {
					delete(w.inodes, target)
					w.gcOpenAttrLocked(target)
					w.syncInoPinLocked(target)
				}
				w.mu.Unlock()
				return inofs.Attr{}, gerr
			}
			resolved = w.resolveInoLocked(ino)
			if w.unlinkedInos[resolved] {
				w.mu.Unlock()
				return inofs.Attr{}, inofs.ErrNotFound
			}
			buf = w.getOrCreateBufLocked(resolved)
			if remoteAttr.Ino == resolved {
				w.setOpenAttrIfFreshLocked(resolved, remoteAttr, fillSnap)
			}
			if !buf.hasBaseSize && buf == curBuf && buf.flushGen == snapBufFlushGen &&
				!w.contentMutIntervenedLocked(target, buf, sizeContentSnap) &&
				remoteAttr.Size >= 0 {
				buf.baseSize = remoteAttr.Size
				buf.hasBaseSize = true
			}
			if _, hasTrunc := buf.effectiveTruncateFloor(); hasTrunc {
				curSize = buf.effectiveDirtySize()
			} else if buf.hasBaseSize {
				curSize = buf.effectiveSize(buf.baseSize)
			} else {
				curSize = buf.effectiveSize(remoteAttr.Size)
			}
		}

		if newSz < curSize {
			buf.intervals.truncate(newSz)
			buf.inFlight.truncate(newSz)
			if newSz == 0 && buf.intervals.isEmpty() && buf.inFlight.isEmpty() {
				buf.detachActiveSpillLocked()
			}
			if !buf.hasTruncate || newSz < buf.truncateFloor {
				buf.hasTruncate = true
				buf.truncateFloor = newSz
			}
			buf.intervalGen++
			buf.streamReady = w.hasStreamableChunkLocked(buf)
		}
		buf.hasLogicalSize = true
		buf.logicalSize = newSz
		buf.hasPendingSize = true
		buf.pendingSize = newSz
		buf.markDirtyLocked()
		buf.recordDataModTimeLocked(now)
		buf.lastDirtyAt = now
		buf.lastWriteAt = now
		w.syncBufAccountingLocked(buf)
		if w.cfg.Policy == PolicyWriteBack && req.ExpectedRevision == 0 {
			if hasMetaFields(req) {
				if buf.meta == nil {
					buf.meta = &dirtyMeta{}
				}
				buf.meta.merge(req, now)
				buf.metaGen++
			}
			w.mu.Unlock()
			w.wakeWorkers()
			return w.GetAttr(ctx, ino)
		}
		w.mu.Unlock()
		// CloseSync: flush pending writes then commit truncate synchronously.
		if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
			return inofs.Attr{}, err
		}
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		mutTok := w.beginDirectMutLocked(resolved)
		contentTok := w.beginContentMutLocked(resolved)
		w.mu.Unlock()
		attr, err := w.Inner.SetAttr(ctx, resolved, req)
		if err != nil {
			w.mu.Lock()
			w.endDirectMutLocked(resolved, mutTok, nil)
			w.endContentMutLocked(resolved, contentTok)
			if buf := w.inodes[resolved]; buf != nil {
				invalidateBufBaseAttrLocked(buf)
			}
			w.recordInodeFlushCommitLocked(resolved)
			w.mu.Unlock()
			return inofs.Attr{}, err
		}
		w.mu.Lock()
		w.endDirectMutLocked(resolved, mutTok, &attr)
		contentClean := w.endContentMutLocked(resolved, contentTok)
		if buf := w.inodes[resolved]; buf != nil {
			if contentClean && attr.Revision > 0 {
				updateBufCommittedAttrLocked(buf, attr)
			} else if !w.cfg.Exclusive && buf.hasBaseRevision && attr.Revision > 0 && attr.Revision < buf.baseRevision {
				invalidateBufBaseAttrLocked(buf)
			} else {
				w.reconcileStaleFlushBaseAttrLocked(buf, attr, attr.Revision > 0, false)
			}
		}
		w.recordInodeFlushCommitLocked(resolved)
		if attr.Ino != 0 && attr.Ino != resolved {
			w.recordDirectMutLocked(attr.Ino)
			w.recordContentMutLocked(attr.Ino)
			w.deleteOpenAttrLocked(attr.Ino)
			if buf := w.inodes[attr.Ino]; buf != nil {
				invalidateBufBaseAttrLocked(buf)
			}
			w.recordInodeFlushCommitLocked(attr.Ino)
		}
		out := w.overlayAttrLocked(attr, nil, nil)
		w.mu.Unlock()
		return out, nil
	}
	mutTok := w.beginDirectMutLocked(resolved)
	w.mu.Unlock()

	attr, err := w.Inner.SetAttr(ctx, resolved, req)
	if err != nil {
		w.mu.Lock()
		w.endDirectMutLocked(resolved, mutTok, nil)
		w.recordInodeFlushCommitLocked(resolved)
		w.mu.Unlock()
		return inofs.Attr{}, err
	}
	w.mu.Lock()
	w.endDirectMutLocked(resolved, mutTok, &attr)
	w.recordInodeFlushCommitLocked(resolved)
	if attr.Ino != 0 && attr.Ino != resolved {
		w.recordDirectMutLocked(attr.Ino)
		w.deleteOpenAttrLocked(attr.Ino)
		w.recordInodeFlushCommitLocked(attr.Ino)
	}
	out := w.overlayAttrLocked(attr, nil, nil)
	w.mu.Unlock()
	return out, nil
}

func (w *FS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	const maxUnlinkIdentityRetries = 3
	outerReceipt := inofs.LookupPinFrom(ctx)
	var (
		resDir          uint64
		snapUnlinks     map[string]pendingUnlinkSnap
		preFlushGen     uint64
		entries         []inofs.DirEntry
		resolvedNodeIDs map[uint64]string
		innerReceipt    *inofs.LookupPinReceipt
	)
	for attempt := range maxUnlinkIdentityRetries {
		w.mu.Lock()
		resDir = w.resolveInoLocked(ino)
		snapUnlinks = w.snapshotPendingUnlinksInDirLocked(resDir)
		preFlushGen = w.flushCommitGen
		w.mu.Unlock()

		var innerCtx context.Context
		innerCtx, innerReceipt = w.wrapLookupPinCtx(ctx, outerReceipt)
		var err error
		entries, err = w.Inner.ReadDir(innerCtx, resDir)
		if err != nil {
			if innerReceipt != nil {
				innerReceipt.ReleaseAll(w.pinner)
			}
			return nil, err
		}
		var ambiguous bool
		resolvedNodeIDs, ambiguous = w.resolveSnapUnlinkNodeIDs(entries, snapUnlinks)
		if !ambiguous {
			break
		}
		if innerReceipt != nil {
			innerReceipt.ReleaseAll(w.pinner)
			innerReceipt = nil
		}
		if attempt+1 == maxUnlinkIdentityRetries {
			return nil, inofs.ErrAgain
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
	}
	if innerReceipt != nil {
		defer innerReceipt.ReleaseAll(w.pinner)
	}

	w.mu.Lock()
	byName := make(map[string]inofs.DirEntry, len(entries))
	var innerRealInoByName map[string]uint64
	if innerReceipt != nil {
		innerRealInoByName = make(map[string]uint64, len(entries))
	}
	var staleByName map[string]uint64
	for _, e := range entries {
		if w.isEntryFilteredByUnlinkLocked(resDir, e.Name, e.Ino, snapUnlinks, resolvedNodeIDs) {
			continue
		}
		cp := e
		visIno := w.visibleInoLocked(e.Ino)
		cp.Ino = visIno
		if e.Attr != nil {
			if w.inodeFlushedSinceLocked(e.Ino, preFlushGen) {
				if staleByName == nil {
					staleByName = make(map[string]uint64)
				}
				staleByName[cp.Name] = visIno
				cp.Attr = nil
			} else {
				a := *e.Attr
				if buf, ok := w.inodes[e.Ino]; ok {
					applyBufOverlayToAttrLocked(buf, &a)
				}
				a.Ino = visIno
				cp.Attr = &a
			}
		}
		byName[cp.Name] = cp
		if innerRealInoByName != nil {
			innerRealInoByName[cp.Name] = e.Ino
		}
	}
	for dk, tempIno := range w.pendingDentries {
		if dk.parent != resDir {
			continue
		}
		tn, ok := w.tempNodes[tempIno]
		if !ok {
			continue
		}
		var sz int64
		var meta *dirtyMeta
		if buf := w.inodes[tempIno]; buf != nil {
			sz = buf.effectiveDirtySize()
			meta = buf.meta
		}
		a := tn.attr(sz, meta)
		byName[dk.name] = inofs.DirEntry{
			Ino:  tempIno,
			Name: dk.name,
			Kind: inofs.KindRegular,
			Attr: &a,
		}
		if innerRealInoByName != nil {
			delete(innerRealInoByName, dk.name)
		}
		if staleByName != nil {
			delete(staleByName, dk.name)
		}
		if outerReceipt != nil {
			w.externalPins[tempIno]++
			outerReceipt.RecordPinned(tempIno)
		}
	}
	for name, realIno := range innerRealInoByName {
		w.adoptInnerLookupPinLocked(innerReceipt, outerReceipt, realIno, byName[name].Ino)
	}
	w.mu.Unlock()

	for name, visIno := range staleByName {
		freshAttr, gerr := w.GetAttr(ctx, visIno)
		if gerr == nil {
			cp := byName[name]
			a := freshAttr
			cp.Attr = &a
			byName[name] = cp
		} else if errors.Is(gerr, inofs.ErrNotFound) {
			delete(byName, name)
			if outerReceipt != nil && outerReceipt.Take(visIno) {
				w.UnpinIno(visIno)
			}
		} else {
			cp := byName[name]
			cp.Attr = nil
			byName[name] = cp
		}
	}

	out := make([]inofs.DirEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func canDeferCreateName(name string) bool {
	canon, err := pathutil.Canonicalize("/" + name)
	return err == nil && canon == "/"+name
}

func (w *FS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	// Enforce NameTooLong / invalid names BEFORE creating any local state.
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}

	resParent := w.resolveIno(parent)
	releaseNS, err := w.acquireNSKeys(ctx, dentryKey{parent: resParent, name: name})
	if err != nil {
		return inofs.Attr{}, nil, err
	}
	defer releaseNS()

	outerReceipt := inofs.LookupPinFrom(ctx)
	if !w.cfg.canDeferCreate(flags) || !canDeferCreateName(name) {
		for {
			w.mu.Lock()
			resParent := w.resolveInoLocked(parent)
			dk := dentryKey{parent: resParent, name: name}
			_, hasUnlink := w.pendingUnlinks[dk]
			existingTemp, hasPending := w.pendingDentries[dk]
			w.mu.Unlock()
			if hasUnlink {
				if err := w.waitPendingUnlinkKey(ctx, resParent, name, w.cfg.commitWaitTimeout()); err != nil {
					return inofs.Attr{}, nil, err
				}
				continue
			}
			if hasPending {
				if int(flags)&os.O_EXCL != 0 {
					return inofs.Attr{}, nil, inofs.ErrExist
				}
				if err := w.materializeTempIno(ctx, existingTemp, w.cfg.commitWaitTimeout()); err != nil {
					return inofs.Attr{}, nil, err
				}
				continue
			}
			innerCtx, innerReceipt := w.wrapLookupPinCtx(ctx, outerReceipt)
			if innerReceipt != nil {
				defer innerReceipt.ReleaseAll(w.pinner)
			}
			mayTruncExisting := int(flags)&os.O_TRUNC != 0 && int(flags)&os.O_EXCL == 0
			var (
				mutTok   directMutToken
				fillSnap openAttrFillSnap
			)
			w.mu.Lock()
			if mayTruncExisting {
				mutTok = w.beginDirectMutLocked(0)
			} else {
				fillSnap = w.snapshotOpenAttrFillLocked(0)
			}
			w.mu.Unlock()
			attr, innerFile, err := w.Inner.Create(innerCtx, resParent, name, mode, flags)
			if err != nil {
				if mayTruncExisting {
					w.fenceAmbiguousCreateTruncateError(ctx, resParent, name, mutTok, err)
				}
				return inofs.Attr{}, nil, err
			}
			realIno := attr.Ino
			w.mu.Lock()
			w.openCounts[realIno]++
			w.syncInoPinLocked(realIno)
			if mayTruncExisting {
				w.endDirectMutLocked(0, mutTok, &attr)
				contentClean := !w.hasActiveContentMutLocked(realIno) &&
					!w.inodeFlushedSinceLocked(realIno, mutTok.flushGen)
				w.recordContentMutLocked(realIno)
				if buf := w.inodes[realIno]; buf != nil {
					if contentClean && attr.Revision > 0 {
						updateBufCommittedAttrLocked(buf, attr)
					} else if !w.cfg.Exclusive && buf.hasBaseRevision && attr.Revision > 0 && attr.Revision < buf.baseRevision {
						invalidateBufBaseAttrLocked(buf)
					} else {
						w.reconcileStaleFlushBaseAttrLocked(buf, attr, attr.Revision > 0, false)
					}
				}
				w.recordInodeFlushCommitLocked(realIno)
			} else {
				canCache := !fillSnap.activeMut &&
					!w.hasActiveDirectMutLocked(realIno) &&
					!w.inodeDirectMutSinceLocked(realIno, fillSnap.directGen) &&
					!w.inodeFlushedSinceLocked(realIno, fillSnap.flushGen)
				if int(flags)&os.O_TRUNC != 0 {
					w.recordDirectMutLocked(realIno)
					contentClean := !w.hasActiveContentMutLocked(realIno) &&
						!w.inodeFlushedSinceLocked(realIno, fillSnap.flushGen)
					w.recordContentMutLocked(realIno)
					w.recordInodeFlushCommitLocked(realIno)
					if buf := w.inodes[realIno]; buf != nil {
						if contentClean && attr.Revision > 0 {
							updateBufCommittedAttrLocked(buf, attr)
						} else {
							invalidateBufBaseAttrLocked(buf)
						}
					}
				}
				if canCache {
					w.setOpenAttrLocked(realIno, attr)
				} else if int(flags)&os.O_TRUNC != 0 {
					w.deleteOpenAttrLocked(realIno)
				}
			}
			attr = w.overlayAttrLocked(attr, innerReceipt, outerReceipt)
			w.mu.Unlock()
			return attr, &wbFile{fs: w, ino: attr.Ino, inner: innerFile, writable: inofs.IsWriteFlags(flags | uint32(os.O_RDWR))}, nil
		}
	}

	// Backpressure when commit queue exceeds CommitQueueMaxPending.
	w.mu.Lock()
	tooMany := len(w.tempNodes)+len(w.inodes) >= w.cfg.CommitQueueMaxPending &&
		w.pendingCountLocked() >= w.cfg.CommitQueueMaxPending
	w.mu.Unlock()
	if tooMany {
		if err := w.flushTempBatch(ctx, w.cfg.MaxBatchCreates, false); err != nil {
			w.cfg.Perf.RecordCommitEnqueueError()
			return inofs.Attr{}, nil, err
		}
	}

	for {
		now := time.Now()
		w.mu.Lock()
		resParent := w.resolveInoLocked(parent)
		dk := dentryKey{parent: resParent, name: name}
		if _, hasUnlink := w.pendingUnlinks[dk]; hasUnlink {
			w.mu.Unlock()
			if err := w.waitPendingUnlinkKey(ctx, resParent, name, w.cfg.commitWaitTimeout()); err != nil {
				return inofs.Attr{}, nil, err
			}
			continue
		}
		if existingTemp, ok := w.pendingDentries[dk]; ok {
			if int(flags)&os.O_EXCL != 0 {
				w.mu.Unlock()
				return inofs.Attr{}, nil, inofs.ErrExist
			}
			tn := w.tempNodes[existingTemp]
			buf := w.getOrCreateBufLocked(existingTemp)
			if int(flags)&os.O_TRUNC != 0 {
				_, creating := w.inFlightCreates[existingTemp]
				hadInFlight := !buf.inFlight.isEmpty() || buf.hasTruncate || buf.inFlightHasTruncate || creating
				buf.intervals.clear()
				buf.inFlight.clear()
				buf.detachActiveSpillLocked()
				buf.hasLogicalSize = true
				buf.logicalSize = 0
				if hadInFlight {
					buf.hasTruncate = true
					buf.truncateFloor = 0
				} else {
					buf.hasTruncate = false
					buf.truncateFloor = 0
				}
				buf.hasPendingSize = true
				buf.pendingSize = 0
				buf.markDirtyLocked()
				buf.intervalGen++
				buf.lastDirtyAt = now
				buf.lastWriteAt = now
				buf.recordDataModTimeLocked(now)
				tn.touchDataModTime(now)
				buf.streamReady = false
				w.syncBufAccountingLocked(buf)
			}
			attr := tn.attr(buf.effectiveDirtySize(), buf.meta)
			w.openCounts[existingTemp]++
			if outerReceipt != nil {
				w.externalPins[existingTemp]++
				outerReceipt.RecordPinned(existingTemp)
			}
			w.mu.Unlock()
			return attr, &wbFile{fs: w, ino: existingTemp, writable: true}, nil
		}

		tempIno := inofs.TempInoBase + w.nextTempSeq
		if tempIno >= inofs.TempInoEnd {
			w.mu.Unlock()
			w.cfg.Perf.RecordCommitEnqueueError()
			return inofs.Attr{}, nil, inofs.ErrNoSpace
		}
		w.nextTempSeq++
		tn := newTempNode(tempIno, resParent, name, mode, int(flags)&os.O_EXCL != 0, now)
		w.tempNodes[tempIno] = tn
		w.tempOrder = append(w.tempOrder, tempIno)
		w.pendingDentries[dk] = tempIno
		buf := w.getOrCreateBufLocked(tempIno)
		buf.hasLogicalSize = true
		buf.logicalSize = 0
		buf.markDirtyLocked()
		buf.lastDirtyAt = now
		buf.lastWriteAt = now
		w.openCounts[tempIno]++
		if outerReceipt != nil {
			w.externalPins[tempIno]++
			outerReceipt.RecordPinned(tempIno)
		}
		attr := tn.attr(0, nil)
		w.mu.Unlock()

		w.wakeWorkers()
		return attr, &wbFile{fs: w, ino: tempIno, writable: true}, nil
	}
}

func (w *FS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	now := time.Now()
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	if w.unlinkedInos[resolved] {
		w.mu.Unlock()
		return nil, inofs.ErrNotFound
	}
	if _, isTemp := w.tempNodes[resolved]; isTemp {
		if int(flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(flags) {
			buf := w.getOrCreateBufLocked(resolved)
			_, creating := w.inFlightCreates[resolved]
			hadInFlight := !buf.inFlight.isEmpty() || buf.hasTruncate || buf.inFlightHasTruncate || creating
			buf.intervals.clear()
			buf.inFlight.clear()
			buf.detachActiveSpillLocked()
			buf.hasLogicalSize = true
			buf.logicalSize = 0
			if hadInFlight {
				buf.hasTruncate = true
				buf.truncateFloor = 0
			} else {
				buf.hasTruncate = false
				buf.truncateFloor = 0
			}
			buf.hasPendingSize = true
			buf.pendingSize = 0
			buf.markDirtyLocked()
			buf.intervalGen++
			buf.lastDirtyAt = now
			buf.lastWriteAt = now
			buf.recordDataModTimeLocked(now)
			if tn, ok := w.tempNodes[resolved]; ok {
				tn.touchDataModTime(now)
			}
			buf.streamReady = false
			w.syncBufAccountingLocked(buf)
		}
		w.openCounts[resolved]++
		w.mu.Unlock()
		return &wbFile{fs: w, ino: ino, writable: inofs.IsWriteFlags(flags)}, nil
	}
	isTrunc := int(flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(flags)
	w.inFlightOpens[resolved]++
	var (
		mutTok          directMutToken
		contentTok      contentMutToken
		openAttrReceipt *inofs.OpenAttrReceipt
	)
	openCtx := ctx
	if isTrunc {
		mutTok = w.beginDirectMutLocked(resolved)
		contentTok = w.beginContentMutLocked(resolved)
		openAttrReceipt = inofs.NewOpenAttrReceipt()
		openCtx = inofs.WithOpenAttrReceipt(ctx, openAttrReceipt)
	}
	w.mu.Unlock()
	directMutActive := isTrunc
	defer func() {
		w.mu.Lock()
		if directMutActive {
			w.endDirectMutLocked(resolved, mutTok, nil)
			w.endContentMutLocked(resolved, contentTok)
		}
		if c := w.inFlightOpens[resolved]; c <= 1 {
			delete(w.inFlightOpens, resolved)
		} else {
			w.inFlightOpens[resolved] = c - 1
		}
		w.mu.Unlock()
	}()

	innerFile, err := w.Inner.Open(openCtx, resolved, flags)
	if err != nil {
		if isTrunc {
			w.mu.Lock()
			directMutActive = false
			w.endDirectMutLocked(resolved, mutTok, nil)
			w.endContentMutLocked(resolved, contentTok)
			if buf := w.inodes[resolved]; buf != nil {
				invalidateBufBaseAttrLocked(buf)
			}
			w.recordInodeFlushCommitLocked(resolved)
			w.mu.Unlock()
		}
		return nil, err
	}
	if isTrunc {
		truncAttr, hasTruncAttr := openAttrReceipt.Attr()
		validTruncAttr := hasTruncAttr && truncAttr.Ino == resolved && truncAttr.Revision > 0
		if validTruncAttr {
			if outerReceipt := inofs.OpenAttrReceiptFrom(ctx); outerReceipt != nil {
				outerReceipt.RecordAttr(truncAttr)
			}
		}
		var (
			needFallbackGetAttr    bool
			truncBuf               *inodeBuf
			snapBufFlushGen        uint64
			snapUnknownFlushRevGen uint64
			fillSnap               openAttrFillSnap
			revContentSnap         contentMutSnap
		)
		w.mu.Lock()
		directMutActive = false
		w.endDirectMutLocked(resolved, mutTok, nil)
		_, noOtherContentMut := w.endContentMutStatusLocked(resolved, contentTok)
		if buf, ok := w.inodes[resolved]; ok {
			truncBuf = buf
			buf.intervals.clear()
			buf.inFlight.clear()
			buf.detachActiveSpillLocked()
			buf.hasLogicalSize = true
			buf.logicalSize = 0
			buf.hasTruncate = true
			buf.truncateFloor = 0
			buf.hasPendingSize = false
			buf.pendingSize = 0
			buf.markDirtyLocked()
			buf.intervalGen++
			buf.lastDirtyAt = now
			buf.lastWriteAt = now
			buf.recordDataModTimeLocked(now)
			buf.streamReady = false
			w.syncBufAccountingLocked(buf)

			if validTruncAttr {
				unknownFlush := (contentTok.buf == buf && buf.unknownFlushRevGen != contentTok.unknownFlushRevGen) ||
					(contentTok.buf == nil && buf.unknownFlushRevGen != 0)
				flushNewer := contentTok.buf == buf && buf.flushGen != contentTok.bufFlushGen && buf.maxFlushRev > truncAttr.Revision
				if noOtherContentMut && !unknownFlush {
					if flushNewer {
						if w.cfg.Exclusive && buf.hasMaxFlushAttr && buf.maxFlushAttr.Revision > truncAttr.Revision {
							updateBufBaseRevisionLocked(buf, buf.maxFlushAttr)
							buf.stageOpID = newStageOpID()
							if buf.stagedOnDisk {
								buf.stagedDirtyGen = 0
							}
						} else {
							// On a shared mount, a non-CAS flush committing after
							// Open(O_TRUNC) may have landed on top of an intervening
							// peer edit (e.g. a disjoint tail). Do not adopt its
							// revision alongside this zero truncate floor—fail closed.
							invalidateBufBaseAttrLocked(buf)
						}
					} else {
						updateBufBaseRevisionLocked(buf, truncAttr)
						buf.stageOpID = newStageOpID()
						if buf.stagedOnDisk {
							buf.stagedDirtyGen = 0
						}
					}
				} else {
					invalidateBufBaseAttrLocked(buf)
				}
			} else if !w.cfg.Exclusive {
				// On a shared mount, if the backend did not return an attributable
				// post-truncate revision from Open(O_TRUNC), a follow-up GetAttr
				// could observe a newer peer write and pair it with this truncate
				// floor. Fail closed instead of adopting an unattributed revision.
				invalidateBufBaseAttrLocked(buf)
			} else {
				clearBufBaseAttrLocked(buf)
				needFallbackGetAttr = w.needsBaseRevision()
			}
		}
		w.recordInodeFlushCommitLocked(resolved)
		if needFallbackGetAttr {
			fillSnap = w.snapshotOpenAttrFillLocked(resolved)
			snapBufFlushGen = truncBuf.flushGen
			snapUnknownFlushRevGen = truncBuf.unknownFlushRevGen
			revContentSnap = w.snapshotContentMutLocked(resolved, truncBuf)
		}
		w.mu.Unlock()
		if needFallbackGetAttr {
			fallbackAttr, gerr := w.Inner.GetAttr(ctx, resolved)
			w.mu.Lock()
			attrFresh := gerr == nil &&
				fallbackAttr.Ino == resolved &&
				!w.inodeFlushedSinceLocked(resolved, fillSnap.flushGen) &&
				!w.directMutIntervenedLocked(resolved, directMutSnap{gen: fillSnap.directGen, active: fillSnap.activeMut})
			if buf, ok := w.inodes[resolved]; ok && buf == truncBuf {
				contentIntervened := w.contentMutIntervenedLocked(resolved, buf, revContentSnap)
				unknownFlush := buf.unknownFlushRevGen != snapUnknownFlushRevGen
				flushNewer := buf.flushGen != snapBufFlushGen && buf.maxFlushRev > fallbackAttr.Revision
				if gerr != nil {
					if !contentIntervened || !buf.hasBaseRevision {
						invalidateBufBaseAttrLocked(buf)
						buf.baseRevErr = gerr
					}
				} else if fallbackAttr.Ino == resolved && !contentIntervened && !unknownFlush {
					if flushNewer && buf.hasMaxFlushAttr && buf.maxFlushAttr.Revision > fallbackAttr.Revision {
						updateBufBaseRevisionLocked(buf, buf.maxFlushAttr)
						buf.stageOpID = newStageOpID()
						if buf.stagedOnDisk {
							buf.stagedDirtyGen = 0
						}
					} else if !flushNewer && fallbackAttr.Revision > 0 {
						updateBufBaseRevisionLocked(buf, fallbackAttr)
						buf.stageOpID = newStageOpID()
						if buf.stagedOnDisk {
							buf.stagedDirtyGen = 0
						}
					} else {
						invalidateBufBaseAttrLocked(buf)
					}
				} else if !buf.hasBaseRevision {
					invalidateBufBaseAttrLocked(buf)
				}
			}
			if attrFresh {
				w.setOpenAttrLocked(resolved, fallbackAttr)
			}
			w.mu.Unlock()
		}
	}
	w.incOpen(ino)
	return &wbFile{fs: w, ino: ino, inner: innerFile, writable: inofs.IsWriteFlags(flags)}, nil
}

func (w *FS) incOpen(ino uint64) {
	w.mu.Lock()
	key := w.resolveInoLocked(ino)
	w.openCounts[key]++
	w.syncInoPinLocked(key)
	w.mu.Unlock()
}

func (w *FS) decOpen(ino uint64) {
	w.mu.Lock()
	key := w.resolveInoLocked(ino)
	if c := w.openCounts[key]; c <= 1 {
		delete(w.openCounts, key)
	} else {
		w.openCounts[key] = c - 1
	}
	w.gcOpenAttrLocked(key)
	w.syncInoPinLocked(key)
	w.mu.Unlock()
}

func (w *FS) Unlink(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	resParent := w.resolveIno(parent)
	releaseNS, err := w.acquireNSKeys(ctx, dentryKey{parent: resParent, name: name})
	if err != nil {
		return err
	}
	defer releaseNS()

	for {
		w.mu.Lock()
		resParent = w.resolveInoLocked(parent)
		dk := dentryKey{parent: resParent, name: name}
		tempIno, isPending := w.pendingDentries[dk]
		if !isPending {
			if _, alreadyUnlinking := w.pendingUnlinks[dk]; alreadyUnlinking {
				w.mu.Unlock()
				return inofs.ErrNotFound
			}
			async := w.canAsyncUnlink()
			w.mu.Unlock()
			if err := w.ensurePendingMaterializedStagesRewritten(); err != nil {
				return err
			}
			if !async {
				w.mu.Lock()
				mutTok := w.beginDirectMutLocked(0)
				w.mu.Unlock()
				uerr := w.Inner.Unlink(ctx, resParent, name)
				w.mu.Lock()
				w.endDirectMutLocked(0, mutTok, nil)
				w.mu.Unlock()
				return uerr
			}
			retry, err := w.enqueueAsyncUnlink(ctx, resParent, name)
			if retry {
				continue
			}
			return err
		}
		if waitCh, inFlight := w.inFlightCreates[tempIno]; inFlight {
			w.mu.Unlock()
			if err := waitForChan(ctx, waitCh, w.cfg.commitWaitTimeout()); err != nil {
				return err
			}
			continue
		}
		// Never materialized remotely: discard purely local temp node with zero RPCs.
		delete(w.pendingDentries, dk)
		delete(w.tempNodes, tempIno)
		var stageFile string
		if buf, ok := w.inodes[tempIno]; ok {
			buf.detachActiveSpillLocked()
			buf.intervals.clear()
			buf.inFlight.clear()
			buf.hasTruncate = false
			buf.hasPendingSize = false
			buf.meta = nil
			buf.flushed = true
			buf.streamReady = false
			stageFile = w.clearBufStageLocked(tempIno, buf)
			w.syncBufAccountingLocked(buf)
			delete(w.inodes, tempIno)
			w.syncInoPinLocked(tempIno)
		}
		w.recordInodeFlushCommitLocked(tempIno)
		w.mu.Unlock()
		if stageFile != "" && w.stage != nil {
			w.stage.RemoveFile(stageFile)
		}
		return nil
	}
}

func (w *FS) hasPendingChildInDirLocked(dirIno uint64) bool {
	for _, tn := range w.tempNodes {
		if w.resolveInoLocked(tn.parentIno) == dirIno {
			return true
		}
	}
	return false
}

func (w *FS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	resParent := w.resolveIno(parent)
	releaseNS, err := w.acquireNSKeys(ctx, dentryKey{parent: resParent, name: name})
	if err != nil {
		return err
	}
	defer releaseNS()

	w.mu.Lock()
	resParent = w.resolveInoLocked(parent)
	if _, unlinking := w.pendingUnlinks[dentryKey{parent: resParent, name: name}]; unlinking {
		w.mu.Unlock()
		return inofs.ErrNotFound
	}
	hasPendingNS := len(w.tempNodes) > 0 || len(w.pendingUnlinks) > 0
	w.mu.Unlock()

	// Only check whether the target directory itself contains pending deferred
	// creates or pending async unlinks — never flush unrelated directories on Rmdir.
	if hasPendingNS {
		if targetAttr, err := w.Inner.Lookup(ctx, resParent, name); err == nil && targetAttr.Kind == inofs.KindDir {
			w.mu.Lock()
			nonEmpty := w.hasPendingChildInDirLocked(targetAttr.Ino)
			hasUnlinks := w.hasPendingUnlinkInDirLocked(targetAttr.Ino)
			w.mu.Unlock()
			if nonEmpty {
				return inofs.ErrNotEmpty
			}
			if hasUnlinks {
				if err := w.flushPendingUnlinksForDir(ctx, targetAttr.Ino, w.cfg.commitWaitTimeout()); err != nil {
					return err
				}
			}
		}
	}
	return w.Inner.Rmdir(ctx, resParent, name)
}

func (w *FS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	if w.isUnlinkedIno(ino) {
		return inofs.Attr{}, inofs.ErrNotFound
	}
	if IsTempIno(ino) {
		if err := w.materializeTempIno(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
			return inofs.Attr{}, err
		}
	}
	if err := w.ensureNodeStageRewritten(ino); err != nil {
		return inofs.Attr{}, err
	}
	w.mu.Lock()
	resIno := w.resolveInoLocked(ino)
	resParent := w.resolveInoLocked(newParent)
	if w.unlinkedInos[resIno] {
		w.mu.Unlock()
		return inofs.Attr{}, inofs.ErrNotFound
	}
	w.mu.Unlock()

	releaseNS, err := w.acquireNSKeys(ctx, dentryKey{parent: resParent, name: newName})
	if err != nil {
		return inofs.Attr{}, err
	}
	defer releaseNS()

	if err := w.waitPendingUnlinkKey(ctx, resParent, newName, w.cfg.commitWaitTimeout()); err != nil {
		return inofs.Attr{}, err
	}

	w.mu.Lock()
	resIno = w.resolveInoLocked(ino)
	if w.unlinkedInos[resIno] {
		w.mu.Unlock()
		return inofs.Attr{}, inofs.ErrNotFound
	}
	w.inFlightLinks[resIno]++
	w.linkGen++
	w.recordDirectMutLocked(resIno)
	w.deleteOpenAttrLocked(resIno)
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.recordDirectMutLocked(resIno)
		w.deleteOpenAttrLocked(resIno)
		if c := w.inFlightLinks[resIno]; c <= 1 {
			delete(w.inFlightLinks, resIno)
		} else {
			w.inFlightLinks[resIno] = c - 1
		}
		w.linkGen++
		w.mu.Unlock()
	}()

	outerReceipt := inofs.LookupPinFrom(ctx)
	innerCtx, innerReceipt := w.wrapLookupPinCtx(ctx, outerReceipt)
	if innerReceipt != nil {
		defer innerReceipt.ReleaseAll(w.pinner)
	}
	attr, err := w.Inner.Link(innerCtx, resIno, resParent, newName)
	if err != nil {
		return inofs.Attr{}, err
	}
	return w.overlayAttrWithPin(attr, innerReceipt, outerReceipt), nil
}

func (w *FS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	if flags&^(inofs.RenameNoReplace|inofs.RenameExchange) != 0 {
		return inofs.ErrInvalid
	}
	if flags&inofs.RenameNoReplace != 0 && flags&inofs.RenameExchange != 0 {
		return inofs.ErrInvalid
	}
	w.mu.Lock()
	resOld := w.resolveInoLocked(oldParent)
	resNew := w.resolveInoLocked(newParent)
	w.mu.Unlock()

	// Serialize against concurrent async Unlink lookup->publish windows on
	// source/destination dentries so Unlink cannot discard a buffer for an
	// inode that Rename moved to another name.
	releaseNS, err := w.acquireNSKeys(
		ctx,
		dentryKey{parent: resOld, name: oldName},
		dentryKey{parent: resNew, name: newName},
	)
	if err != nil {
		return err
	}
	defer releaseNS()

	w.mu.Lock()
	if _, srcUnlinking := w.pendingUnlinks[dentryKey{parent: resOld, name: oldName}]; srcUnlinking {
		w.mu.Unlock()
		return inofs.ErrNotFound
	}
	w.mu.Unlock()

	if err := w.waitPendingUnlinkKey(ctx, resNew, newName, w.cfg.commitWaitTimeout()); err != nil {
		return err
	}

	w.mu.Lock()
	resOld = w.resolveInoLocked(oldParent)
	resNew = w.resolveInoLocked(newParent)
	if _, srcUnlinking := w.pendingUnlinks[dentryKey{parent: resOld, name: oldName}]; srcUnlinking {
		w.mu.Unlock()
		return inofs.ErrNotFound
	}
	srcTemp, hasSrcTemp := w.pendingDentries[dentryKey{parent: resOld, name: oldName}]
	dstTemp, hasDstTemp := w.pendingDentries[dentryKey{parent: resNew, name: newName}]
	w.mu.Unlock()

	if hasSrcTemp {
		if err := w.materializeTempIno(ctx, srcTemp, w.cfg.commitWaitTimeout()); err != nil {
			return err
		}
		if err := w.ensureNodeStageRewritten(srcTemp); err != nil {
			return err
		}
	}
	if hasDstTemp {
		if err := w.materializeTempIno(ctx, dstTemp, w.cfg.commitWaitTimeout()); err != nil {
			return err
		}
		if err := w.ensureNodeStageRewritten(dstTemp); err != nil {
			return err
		}
	}
	if err := w.ensurePendingMaterializedStagesRewritten(); err != nil {
		return err
	}
	if flags&inofs.RenameNoReplace == 0 {
		w.mu.Lock()
		hasPendingNS := len(w.tempNodes) > 0 || len(w.pendingUnlinks) > 0
		w.mu.Unlock()
		if hasPendingNS {
			if dstAttr, err := w.Inner.Lookup(ctx, resNew, newName); err == nil && dstAttr.Kind == inofs.KindDir {
				w.mu.Lock()
				nonEmpty := w.hasPendingChildInDirLocked(dstAttr.Ino)
				hasUnlinks := w.hasPendingUnlinkInDirLocked(dstAttr.Ino)
				w.mu.Unlock()
				if nonEmpty {
					if srcAttr, serr := w.Inner.Lookup(ctx, resOld, oldName); serr == nil && srcAttr.Kind != inofs.KindDir {
						return inofs.ErrIsDir
					}
					return inofs.ErrNotEmpty
				}
				if hasUnlinks {
					if err := w.flushPendingUnlinksForDir(ctx, dstAttr.Ino, w.cfg.commitWaitTimeout()); err != nil {
						return err
					}
				}
			}
		}
	}
	w.mu.Lock()
	mutTok := w.beginDirectMutLocked(0)
	w.mu.Unlock()
	rerr := w.Inner.Rename(ctx, resOld, oldName, resNew, newName, flags)
	w.mu.Lock()
	w.endDirectMutLocked(0, mutTok, nil)
	w.mu.Unlock()
	return rerr
}

func (w *FS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}

	const (
		maxOptimisticRetries = 4
		maxTotalReadAttempts = 12
	)
	var (
		base      []byte
		lockedBuf *inodeBuf
	)
	unlockFlush := func() {
		if lockedBuf != nil {
			b := lockedBuf
			lockedBuf = nil
			b.flushMu.unlock()
			if w.cfg.streamingEnabled() {
				w.mu.Lock()
				reStream := b.streamReady
				w.mu.Unlock()
				if reStream {
					w.wakeStreaming()
				}
			}
			if w.cfg.Policy == PolicyWriteBack {
				w.wakeWorkers()
			}
		}
	}
	defer unlockFlush()

	for attempt := 0; attempt < maxTotalReadAttempts; attempt++ {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		_, isTemp := w.tempNodes[resolved]
		buf := w.inodes[resolved]

		if lockedBuf != nil && buf != lockedBuf {
			w.mu.Unlock()
			unlockFlush()
			continue
		}

		if buf == nil || (!isTemp && !buf.hasDirtyData() && !buf.hasTruncate && !buf.inFlightHasTruncate && !buf.hasPendingSize && !buf.inFlightHasPendingSize) {
			w.mu.Unlock()
			unlockFlush()
			return w.Inner.ReadAt(ctx, resolved, off, dst)
		}

		// Purely local unmaterialized temp node: serve 100% from local buffer / spill.
		if isTemp {
			logicalSize := buf.effectiveDirtySize()
			if off >= logicalSize {
				w.mu.Unlock()
				return 0, nil
			}
			want := min(int64(len(dst)), logicalSize-off)
			return w.readLocalOverlayLocked(buf, off, dst[:want], true)
		}

		// Fast path: requested range is 100% covered by local dirty intervals (zero remote RPC).
		readEnd := off + int64(len(dst))
		if buf.intervals.coversUnion(&buf.inFlight, off, readEnd) {
			return w.readLocalOverlayLocked(buf, off, dst, false)
		}

		// Fast path: file was truncated locally below off, so remote bytes >= floor are logically zero.
		preBuf := buf
		preFlushGen := buf.flushGen
		preTruncFloor, preHasTrunc := buf.effectiveTruncateFloor()
		if preHasTrunc && off >= preTruncFloor {
			logicalSize := buf.effectiveDirtySize()
			if off >= logicalSize {
				w.mu.Unlock()
				return 0, nil
			}
			want := min(int64(len(dst)), logicalSize-off)
			return w.readLocalOverlayLocked(buf, off, dst[:want], true)
		}

		// After maxOptimisticRetries concurrent flush invalidations, serialize
		// briefly on preBuf.flushMu (strict lock order: flushMu before w.mu) so
		// no concurrent flush or streaming batch can retire preBuf's overlay
		// while Inner.ReadAt is in flight.
		if attempt >= maxOptimisticRetries && lockedBuf == nil {
			w.mu.Unlock()
			preBuf.flushWaiters.Add(1)
			lerr := preBuf.flushMu.lock(ctx, w.cfg.commitWaitTimeout())
			preBuf.flushWaiters.Add(-1)
			if lerr != nil {
				return 0, lerr
			}
			lockedBuf = preBuf
			continue
		}
		w.mu.Unlock()

		// Mixed read: fetch base bytes from Inner, then overlay dirty ranges (RAM + spill).
		if base == nil {
			base = make([]byte, len(dst))
		}
		baseN, err := w.Inner.ReadAt(ctx, resolved, off, base)
		if err != nil {
			return 0, err
		}

		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		buf = w.inodes[resolved]
		if buf == nil || buf != preBuf || buf.flushGen != preFlushGen {
			// A flush or streaming batch retired or replaced preBuf while
			// Inner.ReadAt was in flight. Never return a known-stale snapshot.
			w.mu.Unlock()
			unlockFlush()
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			continue
		}

		remoteEnd := off + int64(baseN)
		truncFloor, hasTrunc := buf.effectiveTruncateFloor()
		if preHasTrunc && (!hasTrunc || preTruncFloor < truncFloor) {
			truncFloor = preTruncFloor
			hasTrunc = true
		}
		if hasTrunc && remoteEnd > truncFloor {
			validBase := max(int64(0), truncFloor-off)
			if validBase < int64(baseN) {
				baseN = int(validBase)
			}
		}

		effEnd := off + int64(baseN)
		if dirtySize := buf.effectiveDirtySize(); dirtySize > effEnd {
			effEnd = dirtySize
		}
		if off >= effEnd {
			w.mu.Unlock()
			return 0, nil
		}
		want := min(int64(len(dst)), effEnd-off)
		clear(dst[:want])
		copy(dst[:min(int64(baseN), want)], base[:min(int64(baseN), want)])
		return w.readLocalOverlayLocked(buf, off, dst[:want], false)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return 0, inofs.ErrAgain
}

// readLocalOverlayLocked overlays buf.inFlight then buf.intervals into dst and
// always releases w.mu before returning.
func (w *FS) readLocalOverlayLocked(buf *inodeBuf, off int64, dst []byte, zeroFirst bool) (int, error) {
	want := int64(len(dst))
	if !buf.inFlight.hasSpilledInRange(off, off+want) && !buf.intervals.hasSpilledInRange(off, off+want) {
		if zeroFirst {
			clear(dst)
		}
		buf.inFlight.overlayInto(off, dst)
		buf.intervals.overlayInto(off, dst)
		w.mu.Unlock()
		return len(dst), nil
	}

	var ops []overlayOp
	ops = buf.inFlight.collectOverlayOps(off, want, ops)
	ops = buf.intervals.collectOverlayOps(off, want, ops)
	w.mu.Unlock()

	defer releaseOverlayOps(ops)
	if zeroFirst {
		clear(dst)
	}
	if err := applyOverlayOps(dst, ops); err != nil {
		return 0, err
	}
	return len(dst), nil
}

func (w *FS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}

	if w.cfg.Policy == PolicyWriteSync {
		resolved := w.resolveIno(ino)
		n, err := w.Inner.WriteAt(ctx, resolved, off, data)
		if n > 0 || err != nil {
			w.mu.Lock()
			w.recordInodeFlushCommitLocked(resolved)
			w.mu.Unlock()
		}
		return n, err
	}

	reqBytes := int64(len(data))
	baseRev, baseSize, hasBaseRev, snapSeq, revErr := w.captureBaseRevisionIfClean(ctx, ino)
	if revErr != nil {
		return 0, revErr
	}

	// Spill path: inode is already spilled or exceeds SpillThresholdBytes.
	if w.spill != nil {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		buf := w.inodes[resolved]
		alreadySpilled := buf != nil && buf.activeSpill != nil && !buf.activeSpill.isFrozen()
		exceedsThreshold := w.cfg.SpillThresholdBytes > 0 &&
			(reqBytes > w.cfg.SpillThresholdBytes ||
				(buf != nil && buf.intervals.memBytes()+reqBytes > w.cfg.SpillThresholdBytes))
		hasMemToSpill := buf != nil && buf.intervals.memBytes() > 0
		w.mu.Unlock()

		if alreadySpilled || exceedsThreshold {
			if hasMemToSpill {
				if _, err := w.spillInodeMem(ctx, resolved, true); err != nil {
					return 0, err
				}
			}
			return w.writeToSpill(ctx, ino, off, data, baseRev, baseSize, hasBaseRev, snapSeq)
		}
	}

	// Acquire memory budget and enforce dirty-byte backpressure BEFORE taking w.mu
	// so membudget.Budget.Acquire can safely invoke read-cache & writeback reclaimers.
	useSpill, err := w.ensureWriteRoom(ctx, ino, reqBytes)
	if err != nil {
		return 0, err
	}
	if useSpill {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		hasMem := w.inodes[resolved] != nil && w.inodes[resolved].intervals.memBytes() > 0
		w.mu.Unlock()
		if hasMem {
			if _, serr := w.spillInodeMem(ctx, resolved, true); serr != nil {
				return 0, serr
			}
		}
		return w.writeToSpill(ctx, ino, off, data, baseRev, baseSize, hasBaseRev, snapSeq)
	}

	now := time.Now()
	w.mu.Lock()
	resolved, baseRev, baseSize, hasBaseRev, revErr := w.refreshBaseRevLocked(ctx, ino, baseRev, baseSize, hasBaseRev, snapSeq)
	if revErr != nil {
		w.mu.Unlock()
		if w.cfg.Budget != nil {
			w.cfg.Budget.Release(membudget.ClassWriteBuffer, reqBytes)
		}
		return 0, revErr
	}
	buf := w.getOrCreateBufLocked(resolved)
	w.setBufBaseRevisionLocked(buf, baseRev, baseSize, hasBaseRev)
	buf.intervals.insert(off, data)
	end := off + reqBytes
	if !buf.hasLogicalSize || end > buf.logicalSize {
		buf.hasLogicalSize = true
		buf.logicalSize = end
	}
	buf.markDirtyLocked()
	buf.intervalGen++
	buf.lastDirtyAt = now
	buf.lastWriteAt = now
	buf.recordDataModTimeLocked(now)
	if tn, ok := w.tempNodes[resolved]; ok {
		tn.touchDataModTime(now)
	}

	// Credit the pre-acquired Budget reservation so syncBufAccountingLocked releases
	// any excess if this write overlapped existing dirty RAM bytes.
	if w.cfg.Budget != nil {
		buf.budgetCharged += reqBytes
		w.totalMemDirty.Add(reqBytes)
	}
	w.syncBufAccountingLocked(buf)
	streamReady := w.maybeSignalStreamLocked(buf)
	shouldSpillNow := w.spill != nil && w.cfg.SpillThresholdBytes > 0 && buf.intervals.memBytes() > w.cfg.SpillThresholdBytes
	w.mu.Unlock()

	if streamReady {
		w.wakeStreaming()
	}

	if shouldSpillNow {
		if _, serr := w.spillInodeMem(ctx, resolved, false); serr != nil && !errors.Is(serr, inofs.ErrNoSpace) {
			w.cfg.Logger.Warn("post-write spill failed", zap.Uint64("ino", resolved), zap.Error(serr))
		}
	}

	if w.cfg.Policy == PolicyWriteBack {
		w.wakeWorkers()
	}
	return len(data), nil
}

func (w *FS) ensureWriteRoom(ctx context.Context, ino uint64, reqBytes int64) (useSpill bool, err error) {
	if w.totalMemDirty.Load()+reqBytes > w.cfg.MaxDirtyBytes {
		if w.spill != nil {
			w.reclaimRAM(reqBytes)
			if w.totalMemDirty.Load()+reqBytes > w.cfg.MaxDirtyBytes {
				return true, nil
			}
		} else {
			if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
				return false, err
			}
			if w.totalMemDirty.Load()+reqBytes > w.cfg.MaxDirtyBytes {
				_ = w.flushOneDirtyInode(ctx)
			}
		}
	}

	if w.cfg.Budget == nil {
		return false, nil
	}

	// Budget.Acquire invokes registered reclaimers (read cache first, then writeback spill).
	if err := w.cfg.Budget.Acquire(membudget.ClassWriteBuffer, reqBytes); err == nil {
		return false, nil
	}

	if w.spill != nil {
		// In case Start() was not called (reclaimer not registered), spill directly.
		if freed := w.reclaimRAM(reqBytes); freed > 0 {
			if err := w.cfg.Budget.Acquire(membudget.ClassWriteBuffer, reqBytes); err == nil {
				return false, nil
			}
		}
		// Route directly to disk spill instead of returning ENOMEM.
		return true, nil
	}

	// No spill directory configured: flush dirty inodes to remote to reclaim RAM.
	if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
		return false, err
	}
	_ = w.flushOneDirtyInode(ctx)
	if err := w.cfg.Budget.Acquire(membudget.ClassWriteBuffer, reqBytes); err != nil {
		return false, inofs.ErrNoMem
	}
	return false, nil
}

func (w *FS) Flush(ctx context.Context, ino uint64) error {
	switch w.cfg.Policy {
	case PolicyWriteSync:
		return w.Inner.Flush(ctx, ino)
	case PolicyCloseSync:
		if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
			return err
		}
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		w.mu.Unlock()
		return w.Inner.Flush(ctx, resolved)
	case PolicyWriteBack:
		// Persist closed dirty file to local WAL so kill -9 / power loss before
		// background upload completes never drops closed user data.
		if w.stage != nil {
			if err := w.persistStageForInodeCtx(ctx, ino, !w.cfg.LazyStaging); err != nil {
				return err
			}
		}
		w.wakeWorkers()
		return nil
	default:
		return nil
	}
}

func (w *FS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if w.cfg.Policy == PolicyWriteSync {
		return w.Inner.Fsync(ctx, ino, dataSync)
	}

	if w.cfg.Policy == PolicyWriteBack && w.cfg.SyncMode == SyncInteractive {
		if err := w.persistStageForInodeCtx(ctx, ino, true); err != nil {
			return err
		}
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if buf := w.inodes[resolved]; buf != nil {
			buf.bypassDebounce = true
		}
		w.mu.Unlock()
		w.wakeWorkers()
		return nil
	}

	// CloseSync or WriteBack + SyncStrict: flush durably to Inner and fsync.
	if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
		return err
	}
	return w.Inner.Fsync(ctx, w.resolveIno(ino), dataSync)
}

// SyncRemote implements inofs.RemoteSyncer, forcing all buffered dirty data,
// metadata, and deferred creation state for ino to be durably committed to
// Inner regardless of Policy or SyncMode.
func (w *FS) SyncRemote(ctx context.Context, ino uint64) error {
	if w.cfg.Policy == PolicyWriteSync {
		if w.Inner == nil {
			return nil
		}
		return w.Inner.Fsync(ctx, w.resolveIno(ino), false)
	}
	if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
		return err
	}
	if w.Inner != nil {
		return w.Inner.Fsync(ctx, w.resolveIno(ino), false)
	}
	return nil
}

func (w *FS) FsyncDir(ctx context.Context, ino uint64) error {
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	w.mu.Unlock()
	if IsTempIno(resolved) {
		if err := w.materializeTempIno(ctx, resolved, w.cfg.commitWaitTimeout()); err != nil {
			return err
		}
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		w.mu.Unlock()
	}
	if err := w.materializeDirTempCreates(ctx, resolved, w.cfg.commitWaitTimeout()); err != nil {
		return err
	}
	if err := w.flushPendingUnlinksForDir(ctx, resolved, w.cfg.commitWaitTimeout()); err != nil {
		return err
	}
	return w.Inner.FsyncDir(ctx, resolved)
}

func (w *FS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	if off < 0 || length < 0 {
		return inofs.ErrInvalid
	}
	if mode&^(inofs.FallocKeepSize|inofs.FallocPunchHole|inofs.FallocZeroRange) != 0 {
		return inofs.ErrNotSup
	}
	if mode&inofs.FallocPunchHole != 0 && mode&inofs.FallocZeroRange != 0 {
		return inofs.ErrNotSup
	}
	if w.cfg.Policy == PolicyWriteSync {
		err := inofs.ForwardFallocate(ctx, w.Inner, ino, off, length, mode)
		w.mu.Lock()
		w.recordInodeFlushCommitLocked(ino)
		w.mu.Unlock()
		return err
	}
	if w.isUnlinkedIno(ino) {
		return inofs.ErrNotFound
	}
	if length == 0 {
		return nil
	}
	now := time.Now()
	if mode&inofs.FallocPunchHole != 0 {
		if mode&inofs.FallocKeepSize == 0 {
			return inofs.ErrInvalid
		}
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if _, isTemp := w.tempNodes[resolved]; isTemp && w.inFlightCreates[resolved] == nil &&
			(w.inodes[resolved] == nil || w.inodes[resolved].inFlight.isEmpty()) {
			buf := w.getOrCreateBufLocked(resolved)
			prevSize := buf.effectiveDirtySize()
			buf.intervals.punchRange(off, off+length)
			if prevSize > 0 {
				buf.hasLogicalSize = true
				buf.logicalSize = prevSize
				buf.hasPendingSize = true
				buf.pendingSize = prevSize
			}
			buf.markDirtyLocked()
			buf.intervalGen++
			buf.lastDirtyAt = now
			buf.lastWriteAt = now
			buf.recordDataModTimeLocked(now)
			if tn, ok := w.tempNodes[resolved]; ok {
				tn.touchDataModTime(now)
			}
			buf.streamReady = w.hasStreamableChunkLocked(buf)
			w.syncBufAccountingLocked(buf)
			w.mu.Unlock()
			return nil
		}
		w.mu.Unlock()
		if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
			return err
		}
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		mutTok := w.beginDirectMutLocked(resolved)
		contentTok := w.beginContentMutLocked(resolved)
		w.mu.Unlock()
		err := inofs.ForwardFallocate(ctx, w.Inner, resolved, off, length, mode)
		w.mu.Lock()
		w.endDirectMutLocked(resolved, mutTok, nil)
		if fallocateLeavesBufUnchanged(mode, off, off+length, w.inodes[resolved], err) {
			w.abortContentMutLocked(resolved)
		} else {
			w.endContentMutLocked(resolved, contentTok)
			if buf := w.inodes[resolved]; buf != nil {
				invalidateBufBaseAttrLocked(buf)
			}
			w.recordInodeFlushCommitLocked(resolved)
		}
		w.mu.Unlock()
		return err
	}

	end := off + length
	if mode&inofs.FallocZeroRange != 0 {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if _, isTemp := w.tempNodes[resolved]; isTemp && w.inFlightCreates[resolved] == nil &&
			(w.inodes[resolved] == nil || w.inodes[resolved].inFlight.isEmpty()) {
			buf := w.getOrCreateBufLocked(resolved)
			targetSize := buf.effectiveDirtySize()
			buf.intervals.punchRange(off, end)
			if mode&inofs.FallocKeepSize == 0 && end > targetSize {
				targetSize = end
			}
			if targetSize > 0 {
				buf.hasLogicalSize = true
				buf.logicalSize = targetSize
				buf.hasPendingSize = true
				buf.pendingSize = targetSize
			}
			buf.markDirtyLocked()
			buf.intervalGen++
			buf.lastDirtyAt = now
			buf.lastWriteAt = now
			buf.recordDataModTimeLocked(now)
			if tn, ok := w.tempNodes[resolved]; ok {
				tn.touchDataModTime(now)
			}
			buf.streamReady = w.hasStreamableChunkLocked(buf)
			w.syncBufAccountingLocked(buf)
			w.mu.Unlock()
			return nil
		}
		w.mu.Unlock()
		if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
			return err
		}
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		mutTok := w.beginDirectMutLocked(resolved)
		contentTok := w.beginContentMutLocked(resolved)
		w.mu.Unlock()
		err := inofs.ForwardFallocate(ctx, w.Inner, resolved, off, length, mode)
		w.mu.Lock()
		w.endDirectMutLocked(resolved, mutTok, nil)
		if fallocateLeavesBufUnchanged(mode, off, end, w.inodes[resolved], err) {
			w.abortContentMutLocked(resolved)
		} else {
			w.endContentMutLocked(resolved, contentTok)
			if buf := w.inodes[resolved]; buf != nil {
				invalidateBufBaseAttrLocked(buf)
			}
			w.recordInodeFlushCommitLocked(resolved)
		}
		w.mu.Unlock()
		return err
	}

	if mode&inofs.FallocKeepSize == 0 {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if _, isTemp := w.tempNodes[resolved]; isTemp && w.inFlightCreates[resolved] == nil &&
			(w.inodes[resolved] == nil || w.inodes[resolved].inFlight.isEmpty()) {
			buf := w.getOrCreateBufLocked(resolved)
			if end > buf.effectiveDirtySize() {
				buf.hasLogicalSize = true
				buf.logicalSize = end
				buf.hasPendingSize = true
				buf.pendingSize = end
				buf.markDirtyLocked()
				buf.lastDirtyAt = now
				buf.lastWriteAt = now
				buf.recordDataModTimeLocked(now)
				if tn, ok := w.tempNodes[resolved]; ok {
					tn.touchDataModTime(now)
				}
			}
			w.mu.Unlock()
			return nil
		}
		w.mu.Unlock()
	}
	if err := w.flushInodeWithTimeout(ctx, ino, w.cfg.commitWaitTimeout()); err != nil {
		return err
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	mutTok := w.beginDirectMutLocked(resolved)
	contentTok := w.beginContentMutLocked(resolved)
	w.mu.Unlock()
	err := inofs.ForwardFallocate(ctx, w.Inner, resolved, off, length, mode)
	w.mu.Lock()
	w.endDirectMutLocked(resolved, mutTok, nil)
	if fallocateLeavesBufUnchanged(mode, off, end, w.inodes[resolved], err) {
		w.abortContentMutLocked(resolved)
	} else {
		w.endContentMutLocked(resolved, contentTok)
		if buf := w.inodes[resolved]; buf != nil {
			invalidateBufBaseAttrLocked(buf)
		}
		w.recordInodeFlushCommitLocked(resolved)
	}
	w.mu.Unlock()
	return err
}

// ensureNodeStageRewritten guarantees that if ino has already materialized to
// a real inode and still has a stageKindCreate WAL on disk, it is atomically
// rewritten to a stageKindNode WAL before any namespace mutation proceeds.
func (w *FS) ensureNodeStageRewritten(ino uint64) error {
	if w.stage == nil {
		return nil
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	_, isTemp := w.tempNodes[resolved]
	buf := w.inodes[resolved]
	needRewrite := !isTemp && buf != nil && buf.stagedOnDisk && buf.stagedIsTemp
	syncNow := false
	if needRewrite {
		syncNow = buf.stagedSynced
	}
	w.mu.Unlock()
	if !needRewrite {
		return nil
	}
	return w.persistStageForInode(resolved, syncNow)
}

func (w *FS) ensurePendingMaterializedStagesRewritten() error {
	if w.stage == nil {
		return nil
	}
	w.mu.Lock()
	if len(w.stagedTempRealInos) == 0 {
		w.mu.Unlock()
		return nil
	}
	inos := make([]uint64, 0, len(w.stagedTempRealInos))
	for ino := range w.stagedTempRealInos {
		inos = append(inos, ino)
	}
	w.mu.Unlock()

	for _, ino := range inos {
		if err := w.ensureNodeStageRewritten(ino); err != nil {
			return err
		}
	}
	return nil
}

const inFlightCreateStageWait = 250 * time.Millisecond

func (w *FS) persistStageForInode(ino uint64, syncNow bool) error {
	return w.persistStageForInodeCtx(context.Background(), ino, syncNow)
}

func (w *FS) persistStageForInodeCtx(ctx context.Context, ino uint64, syncNow bool) error {
	if w.stage == nil {
		return nil
	}
	resolver, hasResolver := inofs.As[inofs.NodeIDResolver](w.Inner)
	if !hasResolver {
		return nil
	}

	waitedInFlightCreate := false
	waitCreate := func(ch <-chan struct{}) error {
		timer := time.NewTimer(inFlightCreateStageWait)
		defer timer.Stop()
		select {
		case <-ch:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			waitedInFlightCreate = true
			return nil
		}
	}

	for {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if w.unlinkedInos[resolved] {
			w.mu.Unlock()
			return nil
		}
		_, isTemp := w.tempNodes[resolved]
		buf := w.inodes[resolved]
		if !isTemp && (buf == nil || !buf.hasPendingFlush()) {
			w.mu.Unlock()
			return nil
		}
		if buf != nil && buf.stagedOnDisk && buf.stageFile != "" &&
			buf.stagedDirtyGen == buf.dirtyGen && buf.stagedIsTemp == isTemp &&
			(!syncNow || buf.stagedSynced) {
			w.mu.Unlock()
			return nil
		}
		if isTemp && !waitedInFlightCreate {
			if doneCh := w.inFlightCreates[resolved]; doneCh != nil {
				w.mu.Unlock()
				if err := waitCreate(doneCh); err != nil {
					return err
				}
				continue
			}
		}
		if buf == nil {
			buf = w.getOrCreateBufLocked(resolved)
		}
		w.mu.Unlock()

		done, waitCh, err := w.persistStageLockedBuf(ctx, resolver, ino, buf, syncNow, !waitedInFlightCreate)
		if waitCh != nil {
			if err := waitCreate(waitCh); err != nil {
				return err
			}
			continue
		}
		if err != nil || done {
			return err
		}
	}
}

func (w *FS) persistStageLockedBuf(
	ctx context.Context,
	resolver inofs.NodeIDResolver,
	ino uint64,
	buf *inodeBuf,
	syncNow bool,
	waitInFlightCreate bool,
) (bool, <-chan struct{}, error) {
	buf.stageMu.Lock()
	defer buf.stageMu.Unlock()
	return w.persistStageWithStageMuLocked(ctx, resolver, ino, buf, syncNow, waitInFlightCreate, false)
}

func (w *FS) persistStageWithStageMuLocked(
	ctx context.Context,
	resolver inofs.NodeIDResolver,
	ino uint64,
	buf *inodeBuf,
	syncNow bool,
	waitInFlightCreate bool,
	forceRewrite bool,
) (bool, <-chan struct{}, error) {
	for {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if w.unlinkedInos[resolved] {
			w.mu.Unlock()
			return true, nil, nil
		}
		tn, isTemp := w.tempNodes[resolved]
		curBuf := w.inodes[resolved]
		if curBuf != buf {
			if !isTemp && (curBuf == nil || !curBuf.hasPendingFlush()) {
				w.mu.Unlock()
				return true, nil, nil
			}
			w.mu.Unlock()
			return false, nil, nil
		}
		if !isTemp && !buf.hasPendingFlush() {
			w.mu.Unlock()
			return true, nil, nil
		}
		if !forceRewrite && buf.stagedOnDisk && buf.stageFile != "" && buf.stagedDirtyGen == buf.dirtyGen && buf.stagedIsTemp == isTemp {
			if !syncNow || buf.stagedSynced {
				w.mu.Unlock()
				return true, nil, nil
			}
			if isTemp && waitInFlightCreate {
				if doneCh := w.inFlightCreates[resolved]; doneCh != nil {
					w.mu.Unlock()
					return false, doneCh, nil
				}
			}
			existingFile := buf.stageFile
			w.mu.Unlock()

			existed, err := w.stage.SyncFile(existingFile)
			if err != nil {
				return true, nil, err
			}
			if existed {
				w.mu.Lock()
				if buf.stageFile == existingFile {
					buf.stagedSynced = true
				}
				w.mu.Unlock()
				return true, nil, nil
			}
			// Staged file was removed before sync; re-check under w.mu and
			// persist a fresh durable WAL if dirty data still remains.
			w.mu.Lock()
			if buf.stageFile == existingFile {
				_ = w.clearBufStageLocked(resolved, buf)
			}
			w.mu.Unlock()
			continue
		}
		if isTemp && waitInFlightCreate {
			if doneCh := w.inFlightCreates[resolved]; doneCh != nil {
				w.mu.Unlock()
				return false, doneCh, nil
			}
		}
		forceRewrite = false

		meta, err := buildStageRecordMeta(resolver, resolved, tn, isTemp, buf)
		if err != nil {
			w.mu.Unlock()
			return true, nil, err
		}
		var priorRefs []spanRef
		if meta.hasPrior() {
			priorRefs = cloneSpanRefsLocked(buf.inFlightRefs)
		}
		refs := mergedSpanRefs(&buf.inFlight, &buf.intervals)
		snapDirtyGen := buf.dirtyGen
		snapIsTemp := isTemp
		snapBaseRev := buf.baseRevision
		snapInFlightOpID := buf.inFlightOpID
		w.mu.Unlock()

		newFile, err := w.stage.persistStreamWithPrior(meta, priorRefs, refs, syncNow)
		releaseSpanRefs(priorRefs)
		releaseSpanRefs(refs)
		if err != nil {
			return true, nil, err
		}

		var prevFile string
		var discardNew bool
		var retryWAL bool
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		_, stillTemp := w.tempNodes[resolved]
		if w.unlinkedInos[resolved] || (!stillTemp && (w.inodes[resolved] != buf || (buf.flushed && !buf.hasPendingFlush()))) {
			discardNew = true
		} else if snapIsTemp && !stillTemp {
			// The temp inode materialized while persistStream was writing a
			// stageKindCreate WAL. Discard the stale create WAL and retry so we
			// persist a stageKindNode WAL keyed by the real persistent NodeID.
			discardNew = true
			retryWAL = true
		} else if !snapIsTemp && !stillTemp &&
			(buf.baseRevision != snapBaseRev || (buf.inFlightOpID != "" && buf.inFlightOpID != snapInFlightOpID)) {
			// A background flush/stream advanced baseRevision or started a new
			// in-flight upload while we were writing newFile. Discard the stale
			// snapshot and retry so the installed WAL carries the latest
			// BaseRevision and PriorOpID provenance.
			discardNew = true
			retryWAL = true
		} else {
			prevFile = buf.stageFile
			buf.stageFile = newFile
			buf.stagedOnDisk = true
			buf.stagedSynced = syncNow
			buf.stagedDirtyGen = snapDirtyGen
			buf.stagedIsTemp = snapIsTemp
			if !snapIsTemp {
				delete(w.stagedTempRealInos, resolved)
			}
		}
		w.mu.Unlock()

		if discardNew {
			w.stage.RemoveFile(newFile)
			if retryWAL {
				continue
			}
			return true, nil, nil
		}
		if prevFile != "" && prevFile != newFile {
			w.stage.RemoveFile(prevFile)
		}
		return true, nil, nil
	}
}

func buildStageRecordMeta(
	resolver inofs.NodeIDResolver,
	resolved uint64,
	tn *tempNode,
	isTemp bool,
	buf *inodeBuf,
) (stageRecordMeta, error) {
	var m stageRecordMeta
	inFlightExactMatch := buf.inFlightOpID != "" &&
		!buf.inFlightPartial &&
		buf.dirtyGen == buf.inFlightDirtyGen &&
		buf.intervals.isEmpty() &&
		!buf.hasTruncate &&
		!buf.hasPendingSize
	if inFlightExactMatch {
		m.OpID = buf.inFlightOpID
	} else {
		if buf.stageOpID == "" || buf.stageOpID == buf.inFlightOpID {
			buf.stageOpID = newStageOpID()
		}
		m.OpID = buf.stageOpID
	}
	if isTemp {
		parentNodeID, ok := resolver.ResolveNodeID(tn.parentIno)
		if !ok {
			return m, fmt.Errorf("resolve parent node_id for ino %d: %w", tn.parentIno, inofs.ErrStale)
		}
		m.Kind = stageKindCreate
		m.ParentNodeID = parentNodeID
		m.Name = tn.name
		m.Mode = tn.mode
		m.UID = tn.uid
		m.GID = tn.gid
		m.LogicalSize = buf.effectiveDirtySize()
		if tn.exclusive {
			m.Flags |= stageFlagExclusive
		}
	} else {
		nodeID, ok := resolver.ResolveNodeID(resolved)
		if !ok {
			return m, fmt.Errorf("resolve node_id for ino %d: %w", resolved, inofs.ErrStale)
		}
		if !buf.hasBaseRevision || buf.baseRevision <= 0 {
			if buf.baseRevErr != nil {
				return m, fmt.Errorf("stage durable write for ino %d without base revision: %w", resolved, buf.baseRevErr)
			}
			return m, fmt.Errorf("stage durable write for ino %d without trusted base revision: %w", resolved, inofs.ErrStale)
		}
		m.Kind = stageKindNode
		m.NodeID = nodeID
		m.LogicalSize = buf.effectiveDirtySize()
		if effFloor, hasTrunc := buf.effectiveTruncateFloor(); hasTrunc {
			m.Flags |= stageFlagHasTruncate
			m.TruncateSize = effFloor
		}
		if buf.hasPendingSize || buf.inFlightHasPendingSize {
			m.Flags |= stageFlagHasPendingSize
		}
		m.BaseRevision = buf.baseRevision
		m.Flags |= stageFlagHasBaseRev
		if buf.inFlightOpID != "" &&
			!inFlightExactMatch &&
			len(buf.inFlightRefs) > 0 &&
			buf.inFlightBaseRev > 0 &&
			buf.baseRevision == buf.inFlightBaseRev {
			m.Flags |= stageFlagHasPrior
			m.PriorOpID = buf.inFlightOpID
			m.PriorLogicalSize = buf.inFlightLogicalSize
			if buf.inFlightHasTruncate {
				m.PriorFlags |= stageFlagHasTruncate
				m.PriorTruncateSize = buf.inFlightTruncateFloor
			}
			if buf.inFlightHasPendingSize {
				m.PriorFlags |= stageFlagHasPendingSize
			}
			if buf.inFlightHasBaseSize && buf.inFlightBaseSize >= 0 {
				m.PriorFlags |= stagePriorFlagHasBaseSize
				m.PriorBaseSize = buf.inFlightBaseSize
			}
			if buf.inFlightStreaming {
				m.PriorFlags |= stagePriorFlagStreaming
			}
		}
	}

	if dm := buf.meta; dm != nil {
		if dm.mode != nil {
			m.Flags |= stageFlagHasMode
			m.Mode = *dm.mode
		}
		if dm.uid != nil {
			m.Flags |= stageFlagHasUID
			m.UID = *dm.uid
		}
		if dm.gid != nil {
			m.Flags |= stageFlagHasGID
			m.GID = *dm.gid
		}
		if dm.atime != nil {
			m.Flags |= stageFlagHasAtime
			m.Atime = *dm.atime
		}
		if dm.mtime != nil {
			m.Flags |= stageFlagHasMtime
			m.Mtime = *dm.mtime
		}
		if dm.ctimeExplicit && dm.ctime != nil {
			m.Flags |= stageFlagHasCtime
			m.Ctime = *dm.ctime
		}
		if dm.killSUIDGID {
			m.Flags |= stageFlagKillSUIDGID
		}
	}
	return m, nil
}

func cloneSpanRefsLocked(src []spanRef) []spanRef {
	if len(src) == 0 {
		return nil
	}
	out := make([]spanRef, len(src))
	for i, r := range src {
		if r.spill != nil {
			r.spill.retain()
		}
		out[i] = r
	}
	return out
}

/* Writeback File Handle */

type wbFile struct {
	fs       *FS
	ino      uint64
	inner    inofs.File
	writable bool
	released atomic.Bool
}

func (f *wbFile) Ino() uint64 { return f.ino }

func (f *wbFile) ReadAt(ctx context.Context, off int64, dst []byte) (int, error) {
	return f.fs.ReadAt(ctx, f.ino, off, dst)
}

func (f *wbFile) WriteAt(ctx context.Context, off int64, data []byte) (int, error) {
	if !f.writable {
		return 0, inofs.ErrAccess
	}
	return f.fs.WriteAt(ctx, f.ino, off, data)
}

func (f *wbFile) Flush(ctx context.Context) error {
	return f.fs.Flush(ctx, f.ino)
}

func (f *wbFile) Fsync(ctx context.Context, dataSync bool) error {
	return f.fs.Fsync(ctx, f.ino, dataSync)
}

func (f *wbFile) Release(ctx context.Context) error {
	if f.released.Swap(true) {
		return nil
	}
	defer f.fs.decOpen(f.ino)
	var flushErr error
	if f.fs.cfg.Policy == PolicyCloseSync {
		flushErr = f.fs.flushInodeWithTimeout(ctx, f.ino, f.fs.cfg.commitWaitTimeout())
	}
	var relErr error
	if f.inner != nil {
		relErr = f.inner.Release(ctx)
	}
	if flushErr != nil {
		return flushErr
	}
	return relErr
}
