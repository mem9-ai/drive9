package writeback

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func (w *Writeback) beginPostCommitReconcile() (chan struct{}, func(), bool) {
	if w == nil {
		return nil, nil, false
	}
	w.postCommitMu.Lock()
	defer w.postCommitMu.Unlock()
	if w.postCommitStopped {
		return nil, nil, false
	}
	if w.postCommitStop == nil {
		w.postCommitStop = make(chan struct{})
	}
	if w.postCommitActive == 0 {
		w.postCommitIdle = make(chan struct{})
	}
	w.postCommitActive++
	stopCh := w.postCommitStop
	var once sync.Once
	done := func() {
		once.Do(func() {
			w.postCommitMu.Lock()
			w.postCommitActive--
			if w.postCommitActive == 0 && w.postCommitIdle != nil {
				close(w.postCommitIdle)
				w.postCommitIdle = nil
			}
			w.postCommitMu.Unlock()
		})
	}
	return stopCh, done, true
}

func (w *Writeback) postCommitActiveCount() int {
	if w == nil {
		return 0
	}
	w.postCommitMu.Lock()
	defer w.postCommitMu.Unlock()
	return w.postCommitActive
}

func (w *Writeback) stopPostCommitReconcile() {
	if w == nil {
		return
	}
	w.postCommitMu.Lock()
	if !w.postCommitStopped {
		w.postCommitStopped = true
		if w.postCommitStop != nil {
			close(w.postCommitStop)
		}
	}
	idle := w.postCommitIdle
	active := w.postCommitActive
	w.postCommitMu.Unlock()
	if active > 0 && idle != nil {
		<-idle
	}
}

func (w *Writeback) waitPostCommitReconcile(ctx context.Context) error {
	if w == nil {
		return nil
	}
	w.postCommitMu.Lock()
	idle := w.postCommitIdle
	active := w.postCommitActive
	w.postCommitMu.Unlock()
	if active == 0 || idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// postCommitModeSnap records the staging incarnation and handle mode epoch
// observed before an inline or partial-patch data upload hits the wire.
type postCommitModeSnap struct {
	commitPath         string
	commitMode         uint32
	hasCommitMode      bool
	shadowedPutGen     uint64
	shadowedCacheGen   uint64
	inheritedTrack     pendingGenSource
	inheritedPutGen    uint64
	inheritedGen       uint64
	inheritedModeGen   uint64
	inheritedMode      uint32
	hasInherited       bool
	origModeSeq        uint64
	supersedesQueueGen uint64
	failureSeq         uint64
	landBoundGen       uint64
}

func (h *bufferingHandle) capturePostCommitModeSnap(commitPath string) postCommitModeSnap {
	pendingMeta, pendingTrack := h.w.pendingMetaTrack(commitPath)
	var cacheMeta *staging.WriteBackMeta
	var landBoundGen uint64
	if h.w.wbCache != nil {
		if meta, ok := h.w.wbCache.GetMeta(commitPath); ok && meta != nil {
			cacheMeta = meta
			landBoundGen = meta.Generation
		}
		landBoundGen = h.w.wbCache.LossGenerationBound(commitPath, landBoundGen)
	}
	var failureSeq uint64
	if h.w.queue != nil {
		failureSeq = h.w.queue.PathTerminalFailureSeq(commitPath)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	snap := postCommitModeSnap{
		commitPath:         commitPath,
		commitMode:         h.pendingMode & 0o7777,
		hasCommitMode:      !h.unlinked && h.hasPendingMode,
		origModeSeq:        h.modeSeq,
		supersedesQueueGen: h.supersededQueueGen,
		failureSeq:         failureSeq,
		landBoundGen:       landBoundGen,
	}
	if snap.supersedesQueueGen == 0 && h.supersededPendingSource == pendingGenQueue {
		snap.supersedesQueueGen = h.supersededPendingGen
	}
	if cacheMeta != nil && !cacheMeta.ModeOutcomeUnknown &&
		(cacheMeta.Kind != staging.PendingConflict || h.containsPendingPayloadLocked(cacheMeta, pendingGenCache)) {
		if pendingTrack != pendingGenCache {
			snap.shadowedPutGen = cacheMeta.PutGen()
			snap.shadowedCacheGen = cacheMeta.Generation
		}
	}
	if pendingMeta != nil && !pendingMeta.ModeOutcomeUnknown &&
		(pendingMeta.Kind != staging.PendingConflict || h.containsPendingPayloadLocked(pendingMeta, pendingTrack)) {
		snap.inheritedTrack = pendingTrack
		snap.inheritedPutGen = pendingMeta.PutGen()
		snap.inheritedGen = pendingMeta.Generation
		snap.inheritedModeGen = pendingMeta.ModeGeneration
		if pendingTrack == pendingGenQueue && h.containsPendingPayloadLocked(pendingMeta, pendingGenQueue) && pendingMeta.PutGen() > snap.supersedesQueueGen {
			snap.supersedesQueueGen = pendingMeta.PutGen()
		} else if pendingTrack == pendingGenCache && pendingMeta.SupersedesPendingGen > snap.supersedesQueueGen &&
			(h.containsPendingPayloadLocked(pendingMeta, pendingGenCache) || (!h.isNew && pendingMeta.Kind == staging.PendingChmod)) {
			snap.supersedesQueueGen = pendingMeta.SupersedesPendingGen
		}
		if !pendingMeta.WitnessOnly && pendingMeta.HasMode &&
			(!h.isNew || h.containsPendingPayloadLocked(pendingMeta, pendingTrack)) {
			snap.inheritedMode = pendingMeta.Mode
			snap.hasInherited = true
		}
	}
	return snap
}

func (w *Writeback) retireSnapQueueState(targetPath string, failureSeq, supersedesQueueGen uint64) {
	if w == nil || w.queue == nil || targetPath == "" {
		return
	}
	w.queue.ClearTerminalFailureIfSeq(targetPath, failureSeq)
	if supersedesQueueGen != 0 {
		w.queue.ResolveSupersededConflict(targetPath, supersedesQueueGen)
	}
}

type postCommitStagingView struct {
	matchedCache       bool
	cachePutGen        uint64
	allowConflictGen   uint64
	observedCacheGen   uint64
	observedModeGen    uint64
	supersedesQueueGen uint64
	liveInheritedMode  uint32
	hasLiveInherited   bool
}

func (h *bufferingHandle) inspectPostCommitStaging(lockedPath string, snap postCommitModeSnap) (postCommitStagingView, error) {
	view := postCommitStagingView{
		allowConflictGen:   snap.inheritedGen,
		supersedesQueueGen: snap.supersedesQueueGen,
	}
	if lockedPath == snap.commitPath {
		if snap.inheritedPutGen == 0 {
			return view, nil
		}
		switch snap.inheritedTrack {
		case pendingGenCache:
			if h.w.wbCache != nil && !h.w.isLedgerOwned(lockedPath) {
				if cur, ok := h.w.wbCache.GetMeta(lockedPath); ok && cur != nil && cur.PutGen() == snap.inheritedPutGen {
					if cur.ModeOutcomeUnknown || (cur.Kind == staging.PendingConflict && (snap.inheritedGen == 0 || cur.Generation > snap.inheritedGen)) {
						cause := staging.ErrPendingConflict
						if cur.ModeOutcomeUnknown {
							cause = errors.Join(cause, staging.ErrModeUpdateOutcomeUnknown)
						}
						return view, fmt.Errorf("%w: %s: %w", errCommitTerminalRecovered, lockedPath, cause)
					}
					view.matchedCache = true
					view.cachePutGen = snap.inheritedPutGen
					view.observedCacheGen = cur.Generation
					view.observedModeGen = cur.ModeGeneration
					if cur.SupersedesPendingGen > view.supersedesQueueGen {
						view.supersedesQueueGen = cur.SupersedesPendingGen
					}
					if !cur.WitnessOnly && cur.HasMode {
						view.liveInheritedMode = cur.Mode
						view.hasLiveInherited = true
					}
				}
			}
		case pendingGenQueue:
			if h.w.opts.Staging != nil && h.w.opts.Staging.Pending != nil {
				if cur, ok := h.w.opts.Staging.Pending.GetMeta(lockedPath); ok && cur != nil && cur.PutGen() == snap.inheritedPutGen {
					if cur.ModeOutcomeUnknown || (cur.Kind == staging.PendingConflict && (snap.inheritedGen == 0 || cur.Generation > snap.inheritedGen)) {
						cause := staging.ErrPendingConflict
						if cur.ModeOutcomeUnknown {
							cause = errors.Join(cause, staging.ErrModeUpdateOutcomeUnknown)
						}
						return view, fmt.Errorf("%w: %s: %w", errCommitTerminalRecovered, lockedPath, cause)
					}
					view.observedModeGen = cur.ModeGeneration
					if !cur.WitnessOnly && cur.HasMode {
						view.liveInheritedMode = cur.Mode
						view.hasLiveInherited = true
					}
				}
			}
		}
		return view, nil
	}

	if snap.inheritedTrack == pendingGenCache && snap.inheritedPutGen != 0 && h.w.wbCache != nil && !h.w.isLedgerOwned(lockedPath) {
		if cur, ok := h.w.wbCache.GetMeta(lockedPath); ok && cur != nil && cur.OriginPutGen() == snap.inheritedPutGen {
			if cur.ModeOutcomeUnknown || (cur.Kind == staging.PendingConflict && (snap.inheritedGen == 0 || cur.Generation > cur.PutGen())) {
				cause := staging.ErrPendingConflict
				if cur.ModeOutcomeUnknown {
					cause = errors.Join(cause, staging.ErrModeUpdateOutcomeUnknown)
				}
				return view, fmt.Errorf("%w: %s: %w", errCommitTerminalRecovered, lockedPath, cause)
			}
			if cur.Kind == staging.PendingConflict {
				view.allowConflictGen = cur.Generation
			}
			view.matchedCache = true
			view.cachePutGen = cur.PutGen()
			view.observedCacheGen = cur.Generation
			view.observedModeGen = cur.ModeGeneration
			if cur.SupersedesPendingGen > view.supersedesQueueGen {
				view.supersedesQueueGen = cur.SupersedesPendingGen
			}
			if !cur.WitnessOnly && cur.HasMode {
				view.liveInheritedMode = cur.Mode
				view.hasLiveInherited = true
			}
			return view, nil
		}
	}
	if snap.inheritedTrack == pendingGenQueue && snap.inheritedPutGen != 0 && h.w.opts.Staging != nil && h.w.opts.Staging.Pending != nil {
		if cur, ok := h.w.opts.Staging.Pending.GetMeta(lockedPath); ok && cur != nil &&
			(cur.PutGen() == snap.inheritedPutGen || (cur.Kind == staging.PendingConflict && cur.SupersedesPendingGen == snap.inheritedPutGen)) {
			if cur.ModeOutcomeUnknown {
				return view, fmt.Errorf("%w: %s: %w", errCommitTerminalRecovered, lockedPath, errors.Join(staging.ErrPendingConflict, staging.ErrModeUpdateOutcomeUnknown))
			}
			view.observedModeGen = cur.ModeGeneration
			if !cur.WitnessOnly && cur.HasMode {
				view.liveInheritedMode = cur.Mode
				view.hasLiveInherited = true
			}
		}
	}
	return view, nil
}

// reconcilePostCommitMode publishes any mode owed after a handle's inline or
// patched data commit succeeded, retiring wbCache only once the current
// payload's newest mode has landed. When w.wbCache != nil, transient failures
// persist PendingChmod in wbCache as the single durable retry source.
func (h *bufferingHandle) reconcilePostCommitMode(
	ctx context.Context,
	landedSize int64,
	snap postCommitModeSnap,
	detachCtx bool,
) error {
	h.mu.Lock()
	unlinked := h.unlinked
	hasHandleMode := !unlinked && h.hasPendingMode
	curModeSeq := h.modeSeq
	h.mu.Unlock()
	if unlinked {
		return nil
	}
	if !hasHandleMode && !snap.hasCommitMode && curModeSeq == snap.origModeSeq &&
		!snap.hasInherited && snap.inheritedPutGen == 0 && snap.shadowedPutGen == 0 &&
		snap.failureSeq == 0 && snap.supersedesQueueGen == 0 {
		return nil
	}

	modeCtx := ctx
	if detachCtx {
		var detachCancel context.CancelFunc
		modeCtx, detachCancel = h.w.detachCommitContext(ctx, landedSize)
		defer detachCancel()
	}

	lockedPath, unlockTarget, lerr := h.w.lockBoundChmodTarget(modeCtx, h, snap.commitPath, false, nil)
	if lerr != nil {
		retErr := lerr
		if cerr := modeCtx.Err(); cerr != nil {
			retErr = mapErr(cerr)
		}
		if detachCtx {
			h.scheduleDetachedPostCommitReconcile(landedSize, snap)
		}
		return retErr
	}
	if lockedPath == "" {
		unlockTarget()
		return nil
	}
	defer func() {
		if unlockTarget != nil {
			unlockTarget()
		}
	}()

	if lockedPath == snap.commitPath && snap.shadowedPutGen != 0 && h.w.wbCache != nil {
		if sm, ok := h.w.wbCache.GetMeta(lockedPath); ok && sm != nil &&
			sm.PutGen() == snap.shadowedPutGen && sm.Generation == snap.shadowedCacheGen &&
			!sm.ModeOutcomeUnknown && sm.Kind != staging.PendingConflict {
			h.w.wbCache.RemoveIfGeneration(lockedPath, sm.Generation)
		}
	}

	view, termErr := h.inspectPostCommitStaging(lockedPath, snap)
	if termErr != nil {
		return termErr
	}
	preApplyModeGen := view.observedModeGen

	needApply, modeSnapshot, seqSnapshot, err := h.applyPostCommitMode(modeCtx, snap, view.hasLiveInherited, view.liveInheritedMode, preApplyModeGen)

	h.mu.Lock()
	unlinked = h.unlinked
	curPath := h.path
	h.mu.Unlock()
	if unlinked || curPath == "" {
		return nil
	}
	if curPath != lockedPath {
		unlockTarget()
		unlockTarget = nil
		relockCtx := modeCtx
		var relockCancel context.CancelFunc
		if relockCtx.Err() != nil {
			relockCtx, relockCancel = h.w.detachCommitContext(context.Background(), landedSize)
			defer relockCancel()
		}
		newPath, newUnlock, relockErr := h.w.lockBoundChmodTarget(relockCtx, h, curPath, false, nil)
		if relockErr != nil {
			if needApply && err != nil && !client.IsForbidden(err) {
				h.mu.Lock()
				if !h.unlinked && !h.dirty && !h.hasPendingMode && h.modeSeq == seqSnapshot {
					h.pendingMode, h.hasPendingMode = modeSnapshot&0o7777, true
				}
				h.mu.Unlock()
				if detachCtx {
					h.scheduleDetachedPostCommitReconcile(landedSize, postCommitModeSnap{
						commitPath:         curPath,
						commitMode:         modeSnapshot & 0o7777,
						hasCommitMode:      true,
						origModeSeq:        snap.origModeSeq,
						supersedesQueueGen: view.supersedesQueueGen,
						failureSeq:         snap.failureSeq,
					})
				}
				return err
			}
			return relockErr
		}
		if newPath == "" {
			newUnlock()
			return nil
		}
		lockedPath = newPath
		unlockTarget = newUnlock
		var postTermErr error
		view, postTermErr = h.inspectPostCommitStaging(lockedPath, snap)
		if postTermErr != nil {
			return postTermErr
		}
	}

	if needApply {
		if err != nil {
			if client.IsForbidden(err) {
				if view.matchedCache && h.w.wbCache != nil {
					h.w.wbCache.RemoveIfGeneration(lockedPath, view.observedCacheGen)
				}
				h.w.retireSnapQueueState(lockedPath, snap.failureSeq, view.supersedesQueueGen)
				return err
			}
			ownMode := snap.hasCommitMode || seqSnapshot > snap.origModeSeq
			cachePutGen := view.cachePutGen
			if cachePutGen == 0 && !ownMode && lockedPath == snap.commitPath && snap.inheritedTrack == pendingGenCache && snap.inheritedPutGen != 0 {
				cachePutGen = snap.inheritedPutGen
			}
			baselineModeGen := snap.inheritedModeGen
			if preApplyModeGen > baselineModeGen {
				baselineModeGen = preApplyModeGen
			}
			persistedPutGen, persistErr := h.persistFailedPostCommitChmod(lockedPath, cachePutGen, view.allowConflictGen, landedSize, modeSnapshot, baselineModeGen, view.supersedesQueueGen)
			if persistErr == nil && persistedPutGen == 0 && cachePutGen != 0 && ownMode {
				h.mu.Lock()
				sameSeq := !h.unlinked && h.modeSeq == seqSnapshot
				h.mu.Unlock()
				if sameSeq {
					persistedPutGen, persistErr = h.persistFailedPostCommitChmod(lockedPath, 0, view.allowConflictGen, landedSize, modeSnapshot, baselineModeGen, view.supersedesQueueGen)
				}
			}
			if persistErr != nil {
				err = fmt.Errorf("%w; persist chmod pending: %v", err, persistErr)
			}
			var shouldSubmit bool
			h.mu.Lock()
			if !h.unlinked {
				if persistedPutGen != 0 {
					h.noteSettledModeSeqLocked(seqSnapshot)
					if (h.dirty || h.landed || (!h.isNew && !h.trunc)) && h.modeSeq == seqSnapshot {
						h.pendingMode, h.hasPendingMode = 0, false
					}
					if h.releasing || h.closed || h.dirty {
						shouldSubmit = true
					} else {
						h.stagedToCache = true
						h.stagedCacheGen = persistedPutGen
					}
				} else if !h.dirty && !h.hasPendingMode && h.modeSeq == seqSnapshot {
					h.pendingMode, h.hasPendingMode = modeSnapshot&0o7777, true
				}
			}
			h.mu.Unlock()
			unlockTarget()
			unlockTarget = nil
			if shouldSubmit && h.w.uploader != nil {
				h.w.uploader.Submit(lockedPath)
			}
			return err
		}
		h.w.clearCleanSiblingPendingMode(h.objGen, lockedPath, h)
	} else if h.objGen != 0 {
		h.w.clearCleanSiblingPendingMode(h.objGen, lockedPath, h)
	}

	if view.matchedCache && h.w.wbCache != nil {
		if preApplyModeGen != 0 && view.observedModeGen > preApplyModeGen {
			var shouldSubmit bool
			updated, _, _, _, merr := h.w.wbCache.MarkChmodPendingIfPutGeneration(lockedPath, view.cachePutGen, view.allowConflictGen, landedSize, 0, false, preApplyModeGen)
			if merr != nil {
				return merr
			}
			if updated {
				h.mu.Lock()
				if h.releasing || h.closed || h.dirty {
					shouldSubmit = true
				} else {
					h.stagedToCache = true
					h.stagedCacheGen = view.cachePutGen
				}
				h.mu.Unlock()
				if h.w.queue != nil {
					h.w.queue.ClearTerminalFailureIfSeq(lockedPath, snap.failureSeq)
				}
			} else {
				h.w.retireSnapQueueState(lockedPath, snap.failureSeq, view.supersedesQueueGen)
			}
			unlockTarget()
			unlockTarget = nil
			if shouldSubmit && h.w.uploader != nil {
				h.w.uploader.Submit(lockedPath)
			}
			return nil
		}
		h.w.wbCache.RemoveIfGeneration(lockedPath, view.observedCacheGen)
		h.mu.Lock()
		if !h.dirty && h.stagedCacheGen == view.cachePutGen {
			h.stagedToCache = false
		}
		h.mu.Unlock()
	}
	h.w.retireSnapQueueState(lockedPath, snap.failureSeq, view.supersedesQueueGen)
	return nil
}

func (h *bufferingHandle) applyPostCommitMode(
	ctx context.Context,
	snap postCommitModeSnap,
	hasLiveInherited bool,
	liveInheritedMode uint32,
	observedModeGen uint64,
) (bool, uint32, uint64, error) {
	h.modeMu.Lock()
	defer h.modeMu.Unlock()
	h.mu.Lock()
	if h.unlinked {
		h.mu.Unlock()
		return false, 0, 0, nil
	}
	var needApply bool
	var modeSnapshot uint32
	var seqSnapshot uint64
	if h.dirty {
		settledNewer := h.settledModeSeq > snap.origModeSeq
		switch {
		case hasLiveInherited && observedModeGen > snap.inheritedModeGen:
			modeSnapshot, needApply = liveInheritedMode&0o7777, true
		case h.hasPendingMode && h.modeSeq == snap.origModeSeq:
			modeSnapshot, needApply = h.pendingMode&0o7777, true
		case !settledNewer && snap.hasCommitMode:
			modeSnapshot, needApply = snap.commitMode&0o7777, true
		case !settledNewer && snap.hasInherited && hasLiveInherited:
			modeSnapshot, needApply = liveInheritedMode&0o7777, true
		}
		seqSnapshot = snap.origModeSeq
	} else {
		if hasLiveInherited && observedModeGen > snap.inheritedModeGen {
			if !h.hasPendingMode || h.modeSeq == snap.origModeSeq {
				h.modeSeq++
				h.pendingMode, h.hasPendingMode = liveInheritedMode&0o7777, true
			}
		} else if snap.hasInherited && hasLiveInherited && !h.hasPendingMode && h.modeSeq == snap.origModeSeq {
			h.pendingMode, h.hasPendingMode = liveInheritedMode&0o7777, true
		} else if snap.hasCommitMode && !h.hasPendingMode && h.modeSeq == snap.origModeSeq {
			h.pendingMode, h.hasPendingMode = snap.commitMode&0o7777, true
		}
		needApply = h.hasPendingMode
		modeSnapshot = h.pendingMode & 0o7777
		seqSnapshot = h.modeSeq
		if needApply {
			h.pendingMode, h.hasPendingMode = 0, false
		}
	}
	h.mu.Unlock()
	if !needApply {
		return false, 0, seqSnapshot, nil
	}
	err := h.applyRemoteModeForHandle(ctx, modeSnapshot)
	if errors.Is(err, errHandleUnlinkedDuringChmod) {
		return true, modeSnapshot, seqSnapshot, nil
	}
	if err != nil && !client.IsForbidden(err) {
		h.mu.Lock()
		if !h.dirty && !h.hasPendingMode && h.modeSeq == seqSnapshot {
			h.pendingMode, h.hasPendingMode = modeSnapshot, true
		}
		h.mu.Unlock()
	} else {
		h.mu.Lock()
		h.noteSettledModeSeqLocked(seqSnapshot)
		if h.modeSeq == seqSnapshot {
			h.pendingMode, h.hasPendingMode = 0, false
		}
		h.mu.Unlock()
	}
	return true, modeSnapshot, seqSnapshot, err
}

func (h *bufferingHandle) persistFailedPostCommitChmod(
	path string,
	cachePutGen uint64,
	allowConflictUpToGen uint64,
	landedSize int64,
	mode uint32,
	baselineModeGen uint64,
	supersedesQueueGen uint64,
) (uint64, error) {
	if h.w.wbCache == nil {
		return 0, nil
	}
	if h.w.isLedgerOwned(path) {
		if supersedesQueueGen == 0 || h.w.opts.Staging == nil || h.w.opts.Staging.Pending == nil {
			return 0, nil
		}
		lmeta, ok := h.w.opts.Staging.Pending.GetMeta(path)
		if !ok || lmeta == nil || lmeta.ModeOutcomeUnknown {
			return 0, nil
		}
		superseded := lmeta.PutGen() == supersedesQueueGen ||
			(lmeta.Kind == staging.PendingConflict && lmeta.SupersedesPendingGen != 0 && lmeta.SupersedesPendingGen <= supersedesQueueGen)
		if !superseded {
			return 0, nil
		}
	}
	if cachePutGen != 0 {
		updated, _, _, _, err := h.w.wbCache.MarkChmodPendingIfPutGeneration(path, cachePutGen, allowConflictUpToGen, landedSize, mode, true, baselineModeGen)
		if err != nil || !updated {
			return 0, err
		}
		return cachePutGen, nil
	}
	putGen, installed, err := h.w.wbCache.InstallPendingChmod(path, landedSize, mode, supersedesQueueGen)
	if err != nil || !installed {
		return 0, err
	}
	return putGen, nil
}

func (h *bufferingHandle) scheduleDetachedPostCommitReconcile(landedSize int64, snap postCommitModeSnap) {
	if h == nil || h.w == nil {
		return
	}
	stopCh, doneMount, ok := h.w.beginPostCommitReconcile()
	if !ok {
		return
	}
	h.mu.Lock()
	if h.postCommitActive == 0 {
		h.postCommitIdle = make(chan struct{})
	}
	h.postCommitActive++
	h.mu.Unlock()
	go func() {
		defer func() {
			var cleanup func()
			h.mu.Lock()
			h.postCommitActive--
			if h.postCommitActive == 0 {
				if h.postCommitIdle != nil {
					close(h.postCommitIdle)
					h.postCommitIdle = nil
				}
				if h.postCommitCleanup != nil {
					h.closed = true
					cleanup = h.postCommitCleanup
					h.postCommitCleanup = nil
				}
			}
			h.mu.Unlock()
			if cleanup != nil {
				cleanup()
			}
			doneMount()
		}()
		bgCtx, cancel := context.WithTimeout(context.Background(), releaseTimeout(landedSize))
		defer cancel()
		stopDone := make(chan struct{})
		go func() {
			select {
			case <-stopCh:
				cancel()
			case <-stopDone:
			}
		}()
		defer close(stopDone)
		h.inlineCommitMu.Lock()
		defer h.inlineCommitMu.Unlock()
		_ = h.reconcilePostCommitMode(bgCtx, landedSize, snap, false)
	}()
}

func (h *bufferingHandle) deferCloseUntilDetachedDone(cleanup func()) bool {
	if h == nil || cleanup == nil {
		return false
	}
	h.mu.Lock()
	if h.postCommitActive > 0 {
		prev := h.postCommitCleanup
		h.postCommitCleanup = func() {
			if prev != nil {
				prev()
			}
			cleanup()
		}
		h.mu.Unlock()
		return true
	}
	h.mu.Unlock()
	return false
}

func (h *bufferingHandle) hasDetachedPostCommit() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	active := h.postCommitActive > 0
	h.mu.Unlock()
	return active
}

func (h *bufferingHandle) waitPostCommitReconcile(ctx context.Context) error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	idle := h.postCommitIdle
	active := h.postCommitActive
	h.mu.Unlock()
	if active == 0 || idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *bufferingHandle) lockInlineCommitAfterDetached(waitCtx context.Context) error {
	for {
		if err := h.waitPostCommitReconcile(waitCtx); err != nil {
			return err
		}
		h.inlineCommitMu.Lock()
		if !h.hasDetachedPostCommit() {
			return nil
		}
		h.inlineCommitMu.Unlock()
	}
}

func (h *bufferingHandle) retryPostCommitMode(ctx context.Context, syncCacheUpload, detachCtx bool) error {
	waitCtx := ctx
	if detachCtx {
		var cancel context.CancelFunc
		waitCtx, cancel = h.w.detachCommitContext(ctx, 0)
		defer cancel()
	}
	if err := h.lockInlineCommitAfterDetached(waitCtx); err != nil {
		return mapErr(err)
	}
	defer h.inlineCommitMu.Unlock()
	return h.retryPostCommitModeLocked(ctx, syncCacheUpload, detachCtx)
}

func (h *bufferingHandle) retryPostCommitModeLocked(ctx context.Context, syncCacheUpload, detachCtx bool) error {
	h.mu.Lock()
	if h.closed || h.unlinked {
		h.mu.Unlock()
		return nil
	}
	staged := h.stagedToCache
	curPath := h.path
	curModeSeq := h.modeSeq
	hasMemMode := !h.dirty && !h.isNew && h.landed && h.hasPendingMode
	size := h.baseSize
	if h.buf != nil {
		size = h.buf.Size()
	}
	h.mu.Unlock()
	if curPath == "" {
		return nil
	}

	if h.w.wbCache != nil && !h.w.isLedgerOwned(curPath) {
		if meta, ok := h.w.wbCache.GetMeta(curPath); ok && meta != nil {
			if meta.Kind == staging.PendingChmod {
				var failureSeq uint64
				if h.w.queue != nil {
					failureSeq = h.w.queue.PathTerminalFailureSeq(curPath)
				}
				snap := postCommitModeSnap{
					commitPath:         curPath,
					inheritedTrack:     pendingGenCache,
					inheritedPutGen:    meta.PutGen(),
					inheritedGen:       meta.Generation,
					inheritedModeGen:   meta.ModeGeneration,
					inheritedMode:      meta.Mode,
					hasInherited:       meta.HasMode,
					origModeSeq:        curModeSeq,
					supersedesQueueGen: meta.SupersedesPendingGen,
					failureSeq:         failureSeq,
				}
				return h.reconcilePostCommitMode(ctx, meta.Size, snap, detachCtx)
			}
			if syncCacheUpload && staged && h.w.uploader != nil {
				upCtx := ctx
				if detachCtx && !h.w.opts.InterruptibleCommits {
					var cancel context.CancelFunc
					upCtx, cancel = h.w.detachCommitContext(ctx, size)
					defer cancel()
				}
				supersedesGen, failureSeq := h.stagedLandingFence(curPath)
				rev, landedMeta, err := h.w.uploader.uploadSyncWithMetadata(upCtx, curPath)
				if err != nil {
					return err
				}
				h.w.resolveLandedStaging(curPath, rev, supersedesGen, failureSeq)
				h.mu.Lock()
				if h.path == curPath {
					if landedMeta == nil || h.stagedCacheGen == landedMeta.PutGen() {
						h.stagedToCache = false
					}
					if landedMeta != nil {
						h.markLandedLocked(rev)
					}
				}
				h.mu.Unlock()
				return nil
			}
		}
	}

	if hasMemMode {
		return h.reconcilePostCommitMode(ctx, size, postCommitModeSnap{commitPath: curPath, origModeSeq: curModeSeq}, detachCtx)
	}
	return nil
}

// rebindMovedCacheGen updates every live handle bound to path when
// wbCache.RenamePending moves an entry and allocates a fresh PutGeneration.
func (w *Writeback) rebindMovedCacheGen(path string, fromGen, toGen uint64) {
	if fromGen == 0 || toGen == 0 {
		return
	}
	w.regMu.Lock()
	cands := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for cand := range w.liveByPath[path] {
		cands = append(cands, cand)
	}
	w.regMu.Unlock()
	for _, cand := range cands {
		cand.mu.Lock()
		if cand.path == path {
			if cand.stagedCacheGen == fromGen {
				cand.stagedCacheGen = toGen
			}
			if cand.supersededPendingSource == pendingGenCache && cand.supersededPendingGen == fromGen {
				cand.supersededPendingGen = toGen
			}
			if cand.adoptedModeSource == pendingGenCache && cand.adoptedModePutGen == fromGen {
				cand.adoptedModePutGen = toGen
			}
			if cand.cacheLineageGen == fromGen {
				cand.cacheLineageGen = toGen
			}
			for i, g := range cand.cacheAncestorGens {
				if g == fromGen {
					cand.cacheAncestorGens[i] = toGen
				}
			}
			for i, g := range cand.truncExcludedGens {
				if g == fromGen {
					cand.truncExcludedGens[i] = toGen
				}
			}
		}
		cand.mu.Unlock()
	}
}

func (w *Writeback) livePendingHandleMode(path string) (uint32, bool) {
	if w == nil || path == "" {
		return 0, false
	}
	aliasPaths := w.inodeAliasPaths(w.fileInoOf(path, 0, true), path)
	w.regMu.Lock()
	seen := make(map[*bufferingHandle]struct{})
	var cands []*bufferingHandle
	for _, p := range aliasPaths {
		for h := range w.liveByPath[p] {
			if _, dup := seen[h]; dup {
				continue
			}
			seen[h] = struct{}{}
			cands = append(cands, h)
		}
	}
	w.regMu.Unlock()
	var bestMode uint32
	var bestSeq uint64
	var hasBest bool
	var fallbackMode uint32
	var fallbackSeq uint64
	var hasFallback bool
	for _, h := range cands {
		h.mu.Lock()
		ok := !h.closed && !h.unlinked && pathInList(h.path, aliasPaths) && h.isWritableCapableLocked() && h.hasPendingMode
		uncomm := ok && (h.dirty || h.isNew || (!h.landed && h.trunc))
		mode := h.pendingMode & 0o7777
		seq := h.modeSeq
		h.mu.Unlock()
		if uncomm && (!hasBest || seq >= bestSeq) {
			bestMode, bestSeq, hasBest = mode, seq, true
		} else if ok && (!hasFallback || seq >= fallbackSeq) {
			fallbackMode, fallbackSeq, hasFallback = mode, seq, true
		}
	}
	if hasBest {
		return bestMode, true
	}
	return fallbackMode, hasFallback
}
