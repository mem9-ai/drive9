package writeback

import (
	"context"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Per-Inode Dirty Writeback State */

type inodeBuf struct {
	flushMu sync.Mutex

	intervals      DirtyIntervals
	inFlight       DirtyIntervals
	hasLogicalSize bool
	logicalSize    int64
	hasTruncate    bool
	truncateFloor  int64
	hasPendingSize bool
	pendingSize    int64
	truncGen       uint64
	meta           *dirtyMeta
	metaGen        uint64
	stagedOnDisk   bool
	budgetCharged  int64
	lastDirtyAt    time.Time
	lastModTime    time.Time
	hasLastModTime bool
}

func (b *inodeBuf) hasDirtyData() bool {
	return !b.intervals.IsEmpty() || !b.inFlight.IsEmpty()
}

func (b *inodeBuf) hasPendingFlush() bool {
	return b.hasDirtyData() || b.hasTruncate || b.hasPendingSize || !b.meta.isEmpty()
}

func (b *inodeBuf) effectiveDirtySize() int64 {
	var sz int64
	if b.hasPendingSize && b.pendingSize > sz {
		sz = b.pendingSize
	}
	if b.hasLogicalSize && b.logicalSize > sz {
		sz = b.logicalSize
	}
	if end, ok := b.inFlight.MaxEnd(); ok && end > sz {
		sz = end
	}
	if end, ok := b.intervals.MaxEnd(); ok && end > sz {
		sz = end
	}
	return sz
}

func (b *inodeBuf) effectiveSize(remoteSize int64) int64 {
	if b.hasTruncate {
		return b.effectiveDirtySize()
	}
	if b.hasDirtyData() || b.hasPendingSize || b.hasLogicalSize {
		return max(remoteSize, b.effectiveDirtySize())
	}
	return remoteSize
}

func (b *inodeBuf) totalBufferedBytes() int64 {
	return b.intervals.DirtyBytes() + b.inFlight.DirtyBytes()
}

/* WritebackFS Implementation */

// WritebackFS wraps an inofs.Filesystem with inode-keyed write buffering,
// durability policies, bounded async flushing, and exclusive-mode deferred
// create batching.
//
// Lock ordering (strictly enforced): drainMu -> inodeBuf.flushMu -> mu.
type WritebackFS struct {
	inofs.BaseFS

	cfg   Config
	stage *stageStore

	drainMu sync.Mutex

	mu              sync.Mutex
	inodes          map[uint64]*inodeBuf
	nextTempSeq     uint64
	tempNodes       map[uint64]*tempNode
	tempOrder       []uint64
	pendingDentries map[dentryKey]uint64
	inFlightCreates map[uint64]chan struct{}
	tempToReal      map[uint64]uint64
	realToTemp      map[uint64]uint64
	openCounts      map[uint64]int

	totalDirty     atomic.Int64
	inFlightOps    atomic.Int64
	completedOps   atomic.Int64
	failedOps      atomic.Int64
	batchesFlushed atomic.Int64

	bgMu      sync.Mutex
	bgStarted bool
	bgStopped bool
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	bgWake    chan struct{}
	bgWG      sync.WaitGroup
}

var (
	_ inofs.Filesystem   = (*WritebackFS)(nil)
	_ inofs.FallocateFS  = (*WritebackFS)(nil)
	_ inofs.QueueMetrics = (*WritebackFS)(nil)
)

// New constructs a WritebackFS wrapping inner. Call Start to launch background
// flush workers when using PolicyWriteBack or Exclusive deferred creates.
func New(inner inofs.Filesystem, cfg Config) (*WritebackFS, error) {
	cfg = cfg.withDefaults()
	stage, err := openStageStore(cfg.CacheDir)
	if err != nil {
		return nil, err
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &WritebackFS{
		BaseFS:          inofs.BaseFS{Inner: inner},
		cfg:             cfg,
		stage:           stage,
		inodes:          make(map[uint64]*inodeBuf),
		nextTempSeq:     1,
		tempNodes:       make(map[uint64]*tempNode),
		pendingDentries: make(map[dentryKey]uint64),
		inFlightCreates: make(map[uint64]chan struct{}),
		tempToReal:      make(map[uint64]uint64),
		realToTemp:      make(map[uint64]uint64),
		openCounts:      make(map[uint64]int),
		bgCtx:           bgCtx,
		bgCancel:        bgCancel,
		bgWake:          make(chan struct{}, 1),
	}, nil
}

// Start initializes Inner and starts background flush workers when needed.
func (w *WritebackFS) Start(ctx context.Context) error {
	if err := w.Inner.Start(ctx); err != nil {
		return err
	}
	if !w.cfg.asyncWorkers() {
		return nil
	}
	w.bgMu.Lock()
	if w.bgStarted || w.bgStopped {
		w.bgMu.Unlock()
		return nil
	}
	w.bgStarted = true
	w.bgWG.Add(1)
	w.bgMu.Unlock()

	go w.bgLoop()
	return nil
}

func (w *WritebackFS) wakeWorkers() {
	select {
	case w.bgWake <- struct{}{}:
	default:
	}
}

// QueueStats returns current writeback queue depth and flush counters.
func (w *WritebackFS) QueueStats() inofs.Stats {
	w.mu.Lock()
	pending := int64(len(w.tempNodes))
	for _, buf := range w.inodes {
		if buf.hasPendingFlush() {
			pending++
		}
	}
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

// HasLocalStage reports whether a durable local staging file exists for ino
// (useful in tests verifying SyncInteractive Fsync durability).
func (w *WritebackFS) HasLocalStage(ino uint64) bool {
	if w.stage == nil {
		return false
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	w.mu.Unlock()
	return w.stage.Exists(resolved) || w.stage.Exists(ino)
}

func (w *WritebackFS) resolveInoLocked(ino uint64) uint64 {
	if IsTempIno(ino) {
		if real, ok := w.tempToReal[ino]; ok {
			return real
		}
	}
	return ino
}

func (w *WritebackFS) visibleInoLocked(ino uint64) uint64 {
	if !IsTempIno(ino) {
		if temp, ok := w.realToTemp[ino]; ok {
			return temp
		}
	}
	return ino
}

func (w *WritebackFS) getOrCreateBufLocked(key uint64) *inodeBuf {
	buf, ok := w.inodes[key]
	if !ok {
		buf = &inodeBuf{}
		w.inodes[key] = buf
	}
	return buf
}

func (w *WritebackFS) adjustAccountingLocked(buf *inodeBuf, target int64) {
	if target == buf.budgetCharged {
		return
	}
	if target < buf.budgetCharged {
		freed := buf.budgetCharged - target
		buf.budgetCharged = target
		w.totalDirty.Add(-freed)
		if w.cfg.Budget != nil {
			w.cfg.Budget.Release(membudget.ClassWriteBuffer, freed)
		}
		return
	}
	added := target - buf.budgetCharged
	buf.budgetCharged = target
	w.totalDirty.Add(added)
	if w.cfg.Budget != nil {
		w.cfg.Budget.ForceCharge(membudget.ClassWriteBuffer, added)
	}
}

func (w *WritebackFS) pendingCountLocked() int {
	n := len(w.tempNodes)
	for _, b := range w.inodes {
		if b.hasPendingFlush() {
			n++
		}
	}
	return n
}

/* Core Filesystem Operations */

func (w *WritebackFS) Lookup(ctx context.Context, parent uint64, name string) (inofs.Attr, error) {
	if len(name) > inofs.MaxNameLen {
		return inofs.Attr{}, inofs.ErrNameTooLong
	}

	w.mu.Lock()
	resParent := w.resolveInoLocked(parent)
	if tempIno, ok := w.pendingDentries[dentryKey{parent: resParent, name: name}]; ok {
		tn := w.tempNodes[tempIno]
		buf := w.inodes[tempIno]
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
	w.mu.Unlock()

	attr, err := w.Inner.Lookup(ctx, resParent, name)
	if err != nil {
		return inofs.Attr{}, err
	}
	return w.overlayAttr(attr), nil
}

func (w *WritebackFS) GetAttr(ctx context.Context, ino uint64) (inofs.Attr, error) {
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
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
	w.mu.Unlock()

	attr, err := w.Inner.GetAttr(ctx, resolved)
	if err != nil {
		return inofs.Attr{}, err
	}
	return w.overlayAttr(attr), nil
}

func (w *WritebackFS) overlayAttr(attr inofs.Attr) inofs.Attr {
	w.mu.Lock()
	defer w.mu.Unlock()

	if buf, ok := w.inodes[attr.Ino]; ok {
		attr.Size = buf.effectiveSize(attr.Size)
		attr.Blocks = inofs.CalcBlocks(attr.Size)
		if buf.hasLastModTime && buf.lastModTime.After(attr.Mtime) {
			attr.Mtime = buf.lastModTime
			if attr.Mtime.After(attr.Ctime) {
				attr.Ctime = attr.Mtime
			}
		}
		if buf.meta != nil {
			buf.meta.applyToAttr(&attr)
		}
	}
	attr.Ino = w.visibleInoLocked(attr.Ino)
	return attr
}

func (w *WritebackFS) SetAttr(ctx context.Context, ino uint64, req inofs.SetAttrRequest) (inofs.Attr, error) {
	if req.Size != nil && *req.Size < 0 {
		return inofs.Attr{}, inofs.ErrInvalid
	}

	// PolicyWriteSync passes straight through (no temp nodes exist in WriteSync).
	if w.cfg.Policy == PolicyWriteSync {
		return w.Inner.SetAttr(ctx, ino, req)
	}

	now := time.Now()
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)

	// Unmaterialized temp node: update completely in local state.
	if tn, ok := w.tempNodes[resolved]; ok {
		buf := w.getOrCreateBufLocked(resolved)
		if req.Size != nil {
			newSz := *req.Size
			buf.intervals.Truncate(newSz)
			buf.inFlight.Truncate(newSz)
			buf.hasLogicalSize = true
			buf.logicalSize = newSz
			buf.hasTruncate = true
			buf.truncateFloor = newSz
			buf.hasPendingSize = true
			buf.pendingSize = newSz
			buf.truncGen++
			buf.lastModTime = now
			buf.hasLastModTime = true
			buf.lastDirtyAt = now
			w.adjustAccountingLocked(buf, buf.totalBufferedBytes())
		}
		if req.Mode != nil || req.UID != nil || req.GID != nil || req.Atime != nil || req.Mtime != nil || req.Ctime != nil || req.KillSUIDGID {
			if buf.meta == nil {
				buf.meta = &dirtyMeta{}
			}
			buf.meta.merge(req, now)
			buf.metaGen++
			buf.lastDirtyAt = now
		}
		attr := tn.attr(buf.effectiveDirtySize(), buf.meta)
		w.mu.Unlock()
		w.wakeWorkers()
		return attr, nil
	}

	// Non-size metadata-only SetAttr in Exclusive / WriteBack mode: coalesce locally.
	metaOnly := req.Size == nil && req.ExpectedRevision == 0 && (w.cfg.Exclusive || w.cfg.Policy == PolicyWriteBack)
	if metaOnly {
		buf := w.getOrCreateBufLocked(resolved)
		if buf.meta == nil {
			buf.meta = &dirtyMeta{}
		}
		buf.meta.merge(req, now)
		buf.metaGen++
		buf.lastDirtyAt = now
		w.mu.Unlock()
		w.wakeWorkers()
		return w.GetAttr(ctx, ino)
	}

	// Size change (truncate): update dirty intervals & truncate floor.
	if req.Size != nil {
		newSz := *req.Size
		buf := w.getOrCreateBufLocked(resolved)
		buf.intervals.Truncate(newSz)
		buf.inFlight.Truncate(newSz)
		buf.hasLogicalSize = true
		buf.logicalSize = newSz
		if !buf.hasTruncate || newSz < buf.truncateFloor {
			buf.hasTruncate = true
			buf.truncateFloor = newSz
		}
		buf.hasPendingSize = true
		buf.pendingSize = newSz
		buf.truncGen++
		buf.lastModTime = now
		buf.hasLastModTime = true
		buf.lastDirtyAt = now
		w.adjustAccountingLocked(buf, buf.totalBufferedBytes())
		if w.cfg.Policy == PolicyWriteBack && req.ExpectedRevision == 0 {
			if req.Mode != nil || req.UID != nil || req.GID != nil || req.Atime != nil || req.Mtime != nil || req.Ctime != nil || req.KillSUIDGID {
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
		if err := w.flushInode(ctx, ino); err != nil {
			return inofs.Attr{}, err
		}
		attr, err := w.Inner.SetAttr(ctx, resolved, req)
		if err != nil {
			return inofs.Attr{}, err
		}
		return w.overlayAttr(attr), nil
	}
	w.mu.Unlock()

	attr, err := w.Inner.SetAttr(ctx, resolved, req)
	if err != nil {
		return inofs.Attr{}, err
	}
	return w.overlayAttr(attr), nil
}

func (w *WritebackFS) ReadDir(ctx context.Context, ino uint64) ([]inofs.DirEntry, error) {
	w.mu.Lock()
	resDir := w.resolveInoLocked(ino)
	w.mu.Unlock()

	entries, err := w.Inner.ReadDir(ctx, resDir)
	if err != nil {
		return nil, err
	}

	w.mu.Lock()
	byName := make(map[string]inofs.DirEntry, len(entries))
	for _, e := range entries {
		cp := e
		visIno := w.visibleInoLocked(e.Ino)
		cp.Ino = visIno
		if e.Attr != nil {
			a := *e.Attr
			if buf, ok := w.inodes[e.Ino]; ok {
				a.Size = buf.effectiveSize(a.Size)
				a.Blocks = inofs.CalcBlocks(a.Size)
				if buf.meta != nil {
					buf.meta.applyToAttr(&a)
				}
			}
			a.Ino = visIno
			cp.Attr = &a
		}
		byName[cp.Name] = cp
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
	}
	w.mu.Unlock()

	out := make([]inofs.DirEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (w *WritebackFS) Create(ctx context.Context, parent uint64, name string, mode uint32, flags uint32) (inofs.Attr, inofs.File, error) {
	// Enforce NameTooLong / invalid names BEFORE creating any local state.
	if err := inofs.ValidateName(name); err != nil {
		return inofs.Attr{}, nil, err
	}

	if !w.cfg.deferCreates() {
		attr, innerFile, err := w.Inner.Create(ctx, parent, name, mode, flags)
		if err != nil {
			return inofs.Attr{}, nil, err
		}
		w.incOpen(attr.Ino)
		return attr, &wbFile{fs: w, ino: attr.Ino, inner: innerFile, writable: inofs.IsWriteFlags(flags | uint32(os.O_RDWR))}, nil
	}

	// Backpressure when commit queue exceeds CommitQueueMaxPending.
	w.mu.Lock()
	tooMany := w.pendingCountLocked() >= w.cfg.CommitQueueMaxPending
	w.mu.Unlock()
	if tooMany {
		if err := w.flushTempBatch(ctx, w.cfg.MaxBatchCreates); err != nil {
			return inofs.Attr{}, nil, err
		}
	}

	now := time.Now()
	w.mu.Lock()
	resParent := w.resolveInoLocked(parent)
	dk := dentryKey{parent: resParent, name: name}
	if existingTemp, ok := w.pendingDentries[dk]; ok {
		if int(flags)&os.O_EXCL != 0 {
			w.mu.Unlock()
			return inofs.Attr{}, nil, inofs.ErrExist
		}
		tn := w.tempNodes[existingTemp]
		buf := w.getOrCreateBufLocked(existingTemp)
		if int(flags)&os.O_TRUNC != 0 {
			buf.intervals.Clear()
			buf.inFlight.Clear()
			buf.hasLogicalSize = true
			buf.logicalSize = 0
			buf.hasTruncate = true
			buf.truncateFloor = 0
			buf.hasPendingSize = true
			buf.pendingSize = 0
			w.adjustAccountingLocked(buf, 0)
		}
		attr := tn.attr(buf.effectiveDirtySize(), buf.meta)
		w.openCounts[existingTemp]++
		w.mu.Unlock()
		return attr, &wbFile{fs: w, ino: existingTemp, writable: true}, nil
	}

	tempIno := TempInoBit | w.nextTempSeq
	w.nextTempSeq++
	tn := &tempNode{
		tempIno:   tempIno,
		parentIno: resParent,
		name:      name,
		mode:      mode & 0o7777,
		exclusive: int(flags)&os.O_EXCL != 0,
		atime:     now,
		mtime:     now,
		ctime:     now,
	}
	w.tempNodes[tempIno] = tn
	w.tempOrder = append(w.tempOrder, tempIno)
	w.pendingDentries[dk] = tempIno
	buf := w.getOrCreateBufLocked(tempIno)
	buf.hasLogicalSize = true
	buf.logicalSize = 0
	buf.lastDirtyAt = now
	w.openCounts[tempIno]++
	attr := tn.attr(0, nil)
	w.mu.Unlock()

	w.wakeWorkers()
	return attr, &wbFile{fs: w, ino: tempIno, writable: true}, nil
}

func (w *WritebackFS) Open(ctx context.Context, ino uint64, flags uint32) (inofs.File, error) {
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	if _, isTemp := w.tempNodes[resolved]; isTemp {
		if int(flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(flags) {
			buf := w.getOrCreateBufLocked(resolved)
			buf.intervals.Clear()
			buf.inFlight.Clear()
			buf.hasLogicalSize = true
			buf.logicalSize = 0
			buf.hasTruncate = true
			buf.truncateFloor = 0
			buf.hasPendingSize = true
			buf.pendingSize = 0
			w.adjustAccountingLocked(buf, 0)
		}
		w.openCounts[resolved]++
		w.mu.Unlock()
		return &wbFile{fs: w, ino: ino, writable: inofs.IsWriteFlags(flags)}, nil
	}
	w.mu.Unlock()

	innerFile, err := w.Inner.Open(ctx, resolved, flags)
	if err != nil {
		return nil, err
	}
	if int(flags)&os.O_TRUNC != 0 && inofs.IsWriteFlags(flags) {
		w.mu.Lock()
		if buf, ok := w.inodes[resolved]; ok {
			buf.intervals.Clear()
			buf.inFlight.Clear()
			buf.hasLogicalSize = true
			buf.logicalSize = 0
			buf.hasTruncate = true
			buf.truncateFloor = 0
			buf.hasPendingSize = false
			w.adjustAccountingLocked(buf, 0)
		}
		w.mu.Unlock()
	}
	w.incOpen(ino)
	return &wbFile{fs: w, ino: ino, inner: innerFile, writable: inofs.IsWriteFlags(flags)}, nil
}

func (w *WritebackFS) incOpen(ino uint64) {
	w.mu.Lock()
	key := w.resolveInoLocked(ino)
	w.openCounts[key]++
	w.mu.Unlock()
}

func (w *WritebackFS) decOpen(ino uint64) {
	w.mu.Lock()
	key := w.resolveInoLocked(ino)
	if c := w.openCounts[key]; c <= 1 {
		delete(w.openCounts, key)
	} else {
		w.openCounts[key] = c - 1
	}
	w.mu.Unlock()
}

func (w *WritebackFS) Unlink(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	for {
		w.mu.Lock()
		resParent := w.resolveInoLocked(parent)
		dk := dentryKey{parent: resParent, name: name}
		tempIno, isPending := w.pendingDentries[dk]
		if !isPending {
			w.mu.Unlock()
			return w.Inner.Unlink(ctx, resParent, name)
		}
		if waitCh, inFlight := w.inFlightCreates[tempIno]; inFlight {
			w.mu.Unlock()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// Never materialized remotely: discard purely local temp node with zero RPCs.
		delete(w.pendingDentries, dk)
		delete(w.tempNodes, tempIno)
		if buf, ok := w.inodes[tempIno]; ok {
			buf.intervals.Clear()
			buf.inFlight.Clear()
			w.adjustAccountingLocked(buf, 0)
			delete(w.inodes, tempIno)
		}
		w.mu.Unlock()
		if w.stage != nil {
			w.stage.Remove(tempIno)
		}
		return nil
	}
}

func (w *WritebackFS) Rmdir(ctx context.Context, parent uint64, name string) error {
	if err := inofs.ValidateName(name); err != nil {
		return err
	}
	// Ensure no unflushed temp creates remain inside the target directory.
	if err := w.flushAllTempCreates(ctx); err != nil {
		return err
	}
	w.mu.Lock()
	resParent := w.resolveInoLocked(parent)
	w.mu.Unlock()
	return w.Inner.Rmdir(ctx, resParent, name)
}

func (w *WritebackFS) Link(ctx context.Context, ino, newParent uint64, newName string) (inofs.Attr, error) {
	if err := inofs.ValidateName(newName); err != nil {
		return inofs.Attr{}, err
	}
	if IsTempIno(ino) {
		if err := w.materializeTempIno(ctx, ino); err != nil {
			return inofs.Attr{}, err
		}
	}
	w.mu.Lock()
	resIno := w.resolveInoLocked(ino)
	resParent := w.resolveInoLocked(newParent)
	w.mu.Unlock()
	attr, err := w.Inner.Link(ctx, resIno, resParent, newName)
	if err != nil {
		return inofs.Attr{}, err
	}
	return w.overlayAttr(attr), nil
}

func (w *WritebackFS) Rename(ctx context.Context, oldParent uint64, oldName string, newParent uint64, newName string, flags uint32) error {
	if err := inofs.ValidateName(oldName); err != nil {
		return err
	}
	if err := inofs.ValidateName(newName); err != nil {
		return err
	}
	w.mu.Lock()
	resOld := w.resolveInoLocked(oldParent)
	resNew := w.resolveInoLocked(newParent)
	srcTemp, hasSrcTemp := w.pendingDentries[dentryKey{parent: resOld, name: oldName}]
	dstTemp, hasDstTemp := w.pendingDentries[dentryKey{parent: resNew, name: newName}]
	w.mu.Unlock()

	if hasSrcTemp {
		if err := w.materializeTempIno(ctx, srcTemp); err != nil {
			return err
		}
	}
	if hasDstTemp {
		if err := w.materializeTempIno(ctx, dstTemp); err != nil {
			return err
		}
	}
	return w.Inner.Rename(ctx, resOld, oldName, resNew, newName, flags)
}

func (w *WritebackFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(dst) == 0 {
		return 0, nil
	}

	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	_, isTemp := w.tempNodes[resolved]
	buf := w.inodes[resolved]

	if buf == nil || (!isTemp && !buf.hasDirtyData() && !buf.hasTruncate && !buf.hasPendingSize) {
		w.mu.Unlock()
		return w.Inner.ReadAt(ctx, resolved, off, dst)
	}

	// Purely local unmaterialized temp node: serve 100% from memory.
	if isTemp {
		logicalSize := buf.effectiveDirtySize()
		if off >= logicalSize {
			w.mu.Unlock()
			return 0, nil
		}
		want := min(int64(len(dst)), logicalSize-off)
		clear(dst[:want])
		buf.inFlight.OverlayInto(off, dst[:want])
		buf.intervals.OverlayInto(off, dst[:want])
		w.mu.Unlock()
		return int(want), nil
	}

	// Fast path: requested range is 100% covered by local dirty intervals (zero remote RPC).
	readEnd := off + int64(len(dst))
	if buf.intervals.CoversUnion(&buf.inFlight, off, readEnd) {
		buf.inFlight.OverlayInto(off, dst)
		buf.intervals.OverlayInto(off, dst)
		w.mu.Unlock()
		return len(dst), nil
	}

	// Fast path: file was truncated locally below off, so remote bytes >= floor are logically zero.
	if buf.hasTruncate && off >= buf.truncateFloor {
		logicalSize := buf.effectiveDirtySize()
		if off >= logicalSize {
			w.mu.Unlock()
			return 0, nil
		}
		want := min(int64(len(dst)), logicalSize-off)
		clear(dst[:want])
		buf.inFlight.OverlayInto(off, dst[:want])
		buf.intervals.OverlayInto(off, dst[:want])
		w.mu.Unlock()
		return int(want), nil
	}
	w.mu.Unlock()

	// Mixed read: fetch base bytes from Inner, then overlay dirty ranges under lock.
	base := make([]byte, len(dst))
	baseN, err := w.Inner.ReadAt(ctx, resolved, off, base)
	if err != nil {
		return 0, err
	}

	w.mu.Lock()
	resolved = w.resolveInoLocked(ino)
	buf = w.inodes[resolved]
	if buf == nil {
		w.mu.Unlock()
		copy(dst[:baseN], base[:baseN])
		return baseN, nil
	}

	remoteEnd := off + int64(baseN)
	if buf.hasTruncate && remoteEnd > buf.truncateFloor {
		validBase := max(int64(0), buf.truncateFloor-off)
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
	buf.inFlight.OverlayInto(off, dst[:want])
	buf.intervals.OverlayInto(off, dst[:want])
	w.mu.Unlock()
	return int(want), nil
}

func (w *WritebackFS) WriteAt(ctx context.Context, ino uint64, off int64, data []byte) (int, error) {
	if off < 0 {
		return 0, inofs.ErrInvalid
	}
	if len(data) == 0 {
		return 0, nil
	}

	if w.cfg.Policy == PolicyWriteSync {
		return w.Inner.WriteAt(ctx, ino, off, data)
	}

	// Acquire memory budget and enforce dirty-byte backpressure BEFORE taking w.mu
	// so membudget.Budget.Acquire can safely reclaim read cache without deadlock.
	reqBytes := int64(len(data))
	if err := w.ensureWriteRoom(ctx, ino, reqBytes); err != nil {
		return 0, err
	}

	now := time.Now()
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	buf := w.getOrCreateBufLocked(resolved)
	delta := buf.intervals.Insert(off, data)
	end := off + int64(len(data))
	if !buf.hasLogicalSize || end > buf.logicalSize {
		buf.hasLogicalSize = true
		buf.logicalSize = end
	}
	buf.lastDirtyAt = now
	buf.lastModTime = now
	buf.hasLastModTime = true

	// Reconcile budget accounting: we already pre-acquired reqBytes from Budget;
	// release any excess (when write overwrote existing dirty bytes, delta < reqBytes).
	if w.cfg.Budget != nil {
		if delta < reqBytes {
			w.cfg.Budget.Release(membudget.ClassWriteBuffer, reqBytes-delta)
		}
		buf.budgetCharged += delta
		w.totalDirty.Add(delta)
	} else {
		buf.budgetCharged += delta
		w.totalDirty.Add(delta)
	}
	w.mu.Unlock()

	if w.cfg.Policy == PolicyWriteBack {
		w.wakeWorkers()
	}
	return len(data), nil
}

func (w *WritebackFS) ensureWriteRoom(ctx context.Context, ino uint64, reqBytes int64) error {
	if w.totalDirty.Load()+reqBytes > w.cfg.MaxDirtyBytes {
		if err := w.flushInode(ctx, ino); err != nil {
			return err
		}
		if w.totalDirty.Load()+reqBytes > w.cfg.MaxDirtyBytes {
			_ = w.flushOneDirtyInode(ctx)
		}
	}
	if w.cfg.Budget == nil {
		return nil
	}
	if err := w.cfg.Budget.Acquire(membudget.ClassWriteBuffer, reqBytes); err == nil {
		return nil
	}
	// Budget exceeded: flush this inode and one more dirty inode to reclaim write buffers.
	if err := w.flushInode(ctx, ino); err != nil {
		return err
	}
	_ = w.flushOneDirtyInode(ctx)
	if err := w.cfg.Budget.Acquire(membudget.ClassWriteBuffer, reqBytes); err != nil {
		return inofs.ErrNoMem
	}
	return nil
}

func (w *WritebackFS) Flush(ctx context.Context, ino uint64) error {
	switch w.cfg.Policy {
	case PolicyWriteSync:
		return w.Inner.Flush(ctx, ino)
	case PolicyCloseSync:
		if err := w.flushInode(ctx, ino); err != nil {
			return err
		}
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		w.mu.Unlock()
		return w.Inner.Flush(ctx, resolved)
	case PolicyWriteBack:
		// WriteBack mode does not block close(2) on remote upload; wake workers.
		w.wakeWorkers()
		return nil
	default:
		return nil
	}
}

func (w *WritebackFS) Fsync(ctx context.Context, ino uint64, dataSync bool) error {
	if w.cfg.Policy == PolicyWriteSync {
		return w.Inner.Fsync(ctx, ino, dataSync)
	}

	if w.cfg.Policy == PolicyWriteBack && w.cfg.SyncMode == SyncInteractive {
		if err := w.persistStageForInode(ino); err != nil {
			return err
		}
		w.wakeWorkers()
		return nil
	}

	// CloseSync or WriteBack + SyncStrict: flush durably to Inner and fsync.
	if err := w.flushInode(ctx, ino); err != nil {
		return err
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	w.mu.Unlock()
	return w.Inner.Fsync(ctx, resolved, dataSync)
}

func (w *WritebackFS) FsyncDir(ctx context.Context, ino uint64) error {
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	w.mu.Unlock()
	return w.Inner.FsyncDir(ctx, resolved)
}

func (w *WritebackFS) Fallocate(ctx context.Context, ino uint64, off, length int64, mode uint32) error {
	if off < 0 || length < 0 {
		return inofs.ErrInvalid
	}
	if mode&^(inofs.FallocKeepSize|inofs.FallocPunchHole) != 0 {
		return inofs.ErrNoSys
	}
	if w.cfg.Policy == PolicyWriteSync {
		return inofs.ForwardFallocate(ctx, w.Inner, ino, off, length, mode)
	}
	if length == 0 {
		return nil
	}
	if mode&inofs.FallocPunchHole != 0 {
		if mode&inofs.FallocKeepSize == 0 {
			return inofs.ErrInvalid
		}
		// Flush pending writes before punching a hole, or zero dirty range if temp node.
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if _, isTemp := w.tempNodes[resolved]; isTemp {
			buf := w.getOrCreateBufLocked(resolved)
			buf.intervals.PunchRange(off, off+length)
			w.adjustAccountingLocked(buf, buf.totalBufferedBytes())
			w.mu.Unlock()
			return nil
		}
		w.mu.Unlock()
		if err := w.flushInode(ctx, ino); err != nil {
			return err
		}
		w.mu.Lock()
		resolved = w.resolveInoLocked(ino)
		w.mu.Unlock()
		return inofs.ForwardFallocate(ctx, w.Inner, resolved, off, length, mode)
	}

	end := off + length
	if mode&inofs.FallocKeepSize == 0 {
		w.mu.Lock()
		resolved := w.resolveInoLocked(ino)
		if _, isTemp := w.tempNodes[resolved]; isTemp {
			buf := w.getOrCreateBufLocked(resolved)
			if end > buf.effectiveDirtySize() {
				buf.hasLogicalSize = true
				buf.logicalSize = end
				buf.hasPendingSize = true
				buf.pendingSize = end
			}
			w.mu.Unlock()
			return nil
		}
		w.mu.Unlock()
	}
	if err := w.flushInode(ctx, ino); err != nil {
		return err
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	w.mu.Unlock()
	return inofs.ForwardFallocate(ctx, w.Inner, resolved, off, length, mode)
}

func (w *WritebackFS) persistStageForInode(ino uint64) error {
	if w.stage == nil {
		return nil
	}
	w.mu.Lock()
	resolved := w.resolveInoLocked(ino)
	buf := w.inodes[resolved]
	if buf == nil || !buf.hasPendingFlush() {
		w.mu.Unlock()
		return nil
	}
	segs := buf.intervals.SnapshotSegments(w.cfg.MaxSegmentBytes)
	logicalSize := buf.effectiveDirtySize()
	hasTrunc := buf.hasTruncate
	truncSz := buf.truncateFloor
	buf.stagedOnDisk = true
	w.mu.Unlock()

	return w.stage.Persist(resolved, segs, logicalSize, hasTrunc, truncSz)
}

/* Writeback File Handle */

type wbFile struct {
	fs       *WritebackFS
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
		flushErr = f.fs.flushInode(ctx, f.ino)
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
