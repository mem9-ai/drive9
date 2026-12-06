package writeback

import (
	"context"
	"errors"
	"fmt"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

// postCommitModeSnap records the staging incarnation and handle mode epoch
// observed before an inline or partial-patch data upload hits the wire.
type postCommitModeSnap struct {
	commitPath            string
	commitMode            uint32
	hasCommitMode         bool
	shadowedPutGen        uint64
	shadowedCacheGen      uint64
	inheritedTrack        pendingGenSource
	inheritedPutGen       uint64
	inheritedOriginPutGen uint64
	inheritedGen          uint64
	inheritedModeGen      uint64
	inheritedMode         uint32
	hasInherited          bool
	origModeSeq           uint64
	supersedesQueueGen    uint64
	failureSeq            uint64
	landBoundGen          uint64
	landedRev             int64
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
	if cacheMeta != nil && !cacheMeta.ModeOutcomeUnknown && h.compatibleCacheMetaLocked(cacheMeta) &&
		(cacheMeta.Kind != staging.PendingConflict || h.containsPendingPayloadLocked(cacheMeta, pendingGenCache)) {
		if pendingTrack != pendingGenCache {
			snap.shadowedPutGen = cacheMeta.PutGen()
			snap.shadowedCacheGen = cacheMeta.Generation
		}
	}
	if pendingMeta != nil && !pendingMeta.ModeOutcomeUnknown &&
		(pendingTrack != pendingGenCache || h.compatibleCacheMetaLocked(pendingMeta)) &&
		(pendingMeta.Kind != staging.PendingConflict || h.containsPendingPayloadLocked(pendingMeta, pendingTrack)) {
		snap.inheritedTrack = pendingTrack
		snap.inheritedPutGen = pendingMeta.PutGen()
		snap.inheritedOriginPutGen = pendingMeta.OriginPutGen()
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

func (w *Writeback) retireSnapQueueState(targetPath, commitPath string, failureSeq, supersedesQueueGen uint64) {
	if w == nil || w.queue == nil {
		return
	}
	retireOne := func(p string) {
		if p == "" {
			return
		}
		w.queue.ClearTerminalFailureIfSeq(p, failureSeq)
		if supersedesQueueGen != 0 {
			w.queue.ResolveSupersededConflict(p, supersedesQueueGen)
		}
	}
	retireOne(targetPath)
	if commitPath != "" && commitPath != targetPath {
		retireOne(commitPath)
	}
}

func (h *bufferingHandle) recordDeferredPostCommitLocked(mode uint32, hasMode bool, seqFence, failureSeq, supersedesGen uint64) bool {
	if h.unlinked || h.releasing || h.closed {
		return false
	}
	armed := false
	if hasMode && !h.hasPendingMode && h.modeSeq == seqFence {
		h.pendingMode, h.hasPendingMode = mode&0o7777, true
		h.adoptedModePutGen, h.adoptedModeOriginGen, h.adoptedModeGen, h.adoptedModeSource = 0, 0, 0, pendingGenNone
		armed = true
	} else if hasMode && h.hasPendingMode && h.modeSeq >= seqFence {
		armed = true
	}
	if failureSeq > h.postCommitFailureSeq {
		h.postCommitFailureSeq = failureSeq
	}
	if supersedesGen > h.postCommitSupersedesGen {
		h.postCommitSupersedesGen = supersedesGen
	}
	return armed
}

func (h *bufferingHandle) commitPathNeedsCacheRetirement(snap postCommitModeSnap) bool {
	if snap.commitPath == "" || h.w == nil || h.w.wbCache == nil || (snap.shadowedPutGen == 0 && snap.inheritedPutGen == 0) {
		return false
	}
	cur, ok := h.w.wbCache.GetMeta(snap.commitPath)
	if !ok || cur == nil {
		return false
	}
	if snap.shadowedPutGen != 0 && cur.PutGen() == snap.shadowedPutGen && cur.Generation == snap.shadowedCacheGen {
		return true
	}
	return snap.inheritedPutGen != 0 && cur.MatchesPayloadGen(snap.inheritedPutGen)
}

func (h *bufferingHandle) finalizePersistedPostCommitChmod(lockedPath, commitPath string, putGen, failureSeq uint64, retireCommitPath func(), unlockTarget *func()) {
	if retireCommitPath != nil {
		retireCommitPath()
	}
	var shouldSubmit bool
	h.mu.Lock()
	if h.releasing || h.closed || h.dirty {
		shouldSubmit = true
	} else {
		h.stagedToCache = true
		h.stagedCacheGen = putGen
	}
	h.mu.Unlock()
	if h.w.queue != nil {
		h.w.queue.ClearTerminalFailureIfSeq(lockedPath, failureSeq)
		if commitPath != "" && commitPath != lockedPath {
			h.w.queue.ClearTerminalFailureIfSeq(commitPath, failureSeq)
		}
	}
	if unlockTarget != nil && *unlockTarget != nil {
		(*unlockTarget)()
		*unlockTarget = nil
	}
	if shouldSubmit && h.w.uploader != nil {
		h.w.uploader.Submit(lockedPath)
	}
}

type postCommitStagingView struct {
	matchedCache        bool
	matchedAtCommitPath bool
	cachePutGen         uint64
	allowConflictGen    uint64
	observedCacheGen    uint64
	observedModeGen     uint64
	supersedesQueueGen  uint64
	liveInheritedMode   uint32
	hasLiveInherited    bool
}

func (h *bufferingHandle) inspectPostCommitStaging(lockedPath string, snap postCommitModeSnap) (postCommitStagingView, error) {
	view := postCommitStagingView{
		allowConflictGen:   snap.inheritedGen,
		supersedesQueueGen: snap.supersedesQueueGen,
	}
	if snap.inheritedPutGen == 0 {
		return view, nil
	}
	samePath := lockedPath == snap.commitPath
	switch snap.inheritedTrack {
	case pendingGenCache:
		if h.w.wbCache == nil {
			return view, nil
		}
		recordCache := func(cur *staging.WriteBackMeta, targetPath string, atCommitPath bool) error {
			h.mu.Lock()
			contained := h.containsPendingPayloadLocked(cur, pendingGenCache)
			h.mu.Unlock()
			if cur.ModeOutcomeUnknown || (cur.Kind == staging.PendingConflict && !contained) {
				return postCommitTerminalErr(targetPath, cur.ModeOutcomeUnknown)
			}
			if atCommitPath {
				view.matchedAtCommitPath = true
			} else {
				view.matchedCache = true
				view.cachePutGen = cur.PutGen()
				view.observedCacheGen = cur.Generation
				if cur.Kind == staging.PendingConflict {
					view.allowConflictGen = cur.Generation
				}
			}
			view.observedModeGen = cur.ModeGeneration
			if cur.SupersedesPendingGen > view.supersedesQueueGen {
				view.supersedesQueueGen = cur.SupersedesPendingGen
			}
			if !cur.WitnessOnly && cur.HasMode {
				view.liveInheritedMode = cur.Mode
				view.hasLiveInherited = true
			}
			return nil
		}
		if samePath {
			if !h.w.isLedgerOwned(lockedPath) {
				if cur, ok := h.w.wbCache.GetMeta(lockedPath); ok && cur != nil && cur.PutGen() == snap.inheritedPutGen {
					return view, recordCache(cur, lockedPath, false)
				}
			}
			return view, nil
		}
		wantOrigin := snap.inheritedOriginPutGen
		if wantOrigin == 0 {
			wantOrigin = snap.inheritedPutGen
		}
		if !h.w.isLedgerOwned(lockedPath) {
			if cur, ok := h.w.wbCache.GetMeta(lockedPath); ok && cur != nil && cur.MatchesPayloadGen(wantOrigin) {
				return view, recordCache(cur, lockedPath, false)
			}
		}
		if !h.w.isLedgerOwned(snap.commitPath) {
			if oldCur, ok := h.w.wbCache.GetMeta(snap.commitPath); ok && oldCur != nil && oldCur.MatchesPayloadGen(snap.inheritedPutGen) {
				return view, recordCache(oldCur, snap.commitPath, true)
			}
		}
	case pendingGenQueue:
		if h.w.opts.Staging != nil && h.w.opts.Staging.Pending != nil {
			wantOrigin := snap.inheritedOriginPutGen
			if wantOrigin == 0 {
				wantOrigin = snap.inheritedPutGen
			}
			recordQueue := func(cur *staging.WriteBackMeta, targetPath string, atCommitPath bool) (bool, error) {
				matched := cur.PutGen() == snap.inheritedPutGen || (!atCommitPath && !samePath && cur.SupersededByQueueGen(snap.inheritedPutGen, wantOrigin))
				if !matched {
					return false, nil
				}
				h.mu.Lock()
				contained := h.containsPendingPayloadLocked(cur, pendingGenQueue)
				h.mu.Unlock()
				if cur.ModeOutcomeUnknown || (cur.Kind == staging.PendingConflict && !contained) {
					return true, postCommitTerminalErr(targetPath, cur.ModeOutcomeUnknown)
				}
				if contained && cur.PutGen() > view.supersedesQueueGen {
					view.supersedesQueueGen = cur.PutGen()
				}
				view.observedModeGen = cur.ModeGeneration
				if !cur.WitnessOnly && cur.HasMode {
					view.liveInheritedMode = cur.Mode
					view.hasLiveInherited = true
				}
				return true, nil
			}
			if cur, ok := h.w.opts.Staging.Pending.GetMeta(lockedPath); ok && cur != nil {
				if matched, qerr := recordQueue(cur, lockedPath, false); matched {
					return view, qerr
				}
			}
			if !samePath {
				if oldCur, ok := h.w.opts.Staging.Pending.GetMeta(snap.commitPath); ok && oldCur != nil {
					if matched, qerr := recordQueue(oldCur, snap.commitPath, true); matched {
						return view, qerr
					}
				}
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
		} else {
			h.mu.Lock()
			h.recordDeferredPostCommitLocked(snap.commitMode, snap.hasCommitMode, snap.origModeSeq, snap.failureSeq, snap.supersedesQueueGen)
			h.mu.Unlock()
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
	preApplyHasInherited := view.hasLiveInherited
	baselineModeGen := snap.inheritedModeGen
	if preApplyModeGen > baselineModeGen {
		baselineModeGen = preApplyModeGen
	}

	needApply, modeSnapshot, seqSnapshot, err := h.applyPostCommitMode(modeCtx, snap, view.hasLiveInherited, view.liveInheritedMode, preApplyModeGen)

	h.mu.Lock()
	unlinked = h.unlinked
	curPath := h.path
	h.mu.Unlock()
	if unlinked || curPath == "" {
		return nil
	}

	var extraRelockCancels []context.CancelFunc
	defer func() {
		for _, c := range extraRelockCancels {
			c()
		}
	}()
	nextRelockCtx := func() context.Context {
		if modeCtx.Err() == nil {
			return modeCtx
		}
		rc, cancel := h.w.detachCommitContext(context.Background(), landedSize)
		extraRelockCancels = append(extraRelockCancels, cancel)
		return rc
	}
	handleRelockFailure := func(relockErr error) error {
		if needApply && err != nil && !client.IsForbidden(err) {
			h.mu.Lock()
			superseded := h.settledModeSeq > seqSnapshot
			if !superseded && !h.unlinked {
				if !h.dirty && h.hasPendingMode && h.modeSeq > seqSnapshot {
					modeSnapshot, seqSnapshot = h.pendingMode&0o7777, h.modeSeq
				}
				h.recordDeferredPostCommitLocked(modeSnapshot, true, seqSnapshot, snap.failureSeq, view.supersedesQueueGen)
			}
			h.mu.Unlock()
			if !superseded {
				if detachCtx {
					h.scheduleDetachedPostCommitReconcile(landedSize, postCommitModeSnap{
						commitPath:         curPath,
						commitMode:         modeSnapshot & 0o7777,
						hasCommitMode:      true,
						origModeSeq:        snap.origModeSeq,
						supersedesQueueGen: view.supersedesQueueGen,
						failureSeq:         snap.failureSeq,
						landedRev:          snap.landedRev,
					})
				}
				return err
			}
		}
		return relockErr
	}
	relockCurrentTarget := func() (bool, error) {
		if unlockTarget != nil {
			unlockTarget()
			unlockTarget = nil
		}
		newPath, newUnlock, relockErr := h.w.lockBoundChmodTarget(nextRelockCtx(), h, curPath, false, nil)
		if relockErr != nil {
			return false, handleRelockFailure(relockErr)
		}
		if newPath == "" {
			newUnlock()
			return false, nil
		}
		lockedPath = newPath
		unlockTarget = newUnlock
		return true, nil
	}

	if curPath != lockedPath {
		if ok, rerr := relockCurrentTarget(); !ok {
			return rerr
		}
	}

	var carriedOldChmod bool
	var carriedOldMode uint32
	var carriedOldModeGen uint64
	var oldInheritedGen uint64
	needCommitPathLock := lockedPath != snap.commitPath && h.commitPathNeedsCacheRetirement(snap)
	if needCommitPathLock {
		for {
			if unlockTarget != nil {
				unlockTarget()
				unlockTarget = nil
			}
			pairUnlock, pairErr := h.w.lockChmodTargetPair(nextRelockCtx(), lockedPath, snap.commitPath)
			if pairErr != nil {
				return handleRelockFailure(pairErr)
			}
			h.mu.Lock()
			unlinked = h.unlinked
			curPath = h.path
			h.mu.Unlock()
			if unlinked || curPath == "" {
				pairUnlock()
				return nil
			}
			if curPath == lockedPath {
				unlockTarget = pairUnlock
				break
			}
			pairUnlock()
			if ok, rerr := relockCurrentTarget(); !ok {
				return rerr
			}
			if lockedPath == snap.commitPath || !h.commitPathNeedsCacheRetirement(snap) {
				needCommitPathLock = false
				break
			}
		}
	}

	prevSupersedes := view.supersedesQueueGen
	if view, termErr = h.inspectPostCommitStaging(lockedPath, snap); termErr != nil {
		return termErr
	}
	if prevSupersedes > view.supersedesQueueGen {
		view.supersedesQueueGen = prevSupersedes
	}

	if needCommitPathLock && lockedPath != snap.commitPath && !h.w.isLedgerOwned(snap.commitPath) {
		if oldMeta, ok := h.w.wbCache.GetMeta(snap.commitPath); ok && oldMeta != nil && oldMeta.MatchesPayloadGen(snap.inheritedPutGen) {
			h.mu.Lock()
			contained := h.containsPendingPayloadLocked(oldMeta, pendingGenCache)
			h.mu.Unlock()
			if oldMeta.ModeOutcomeUnknown || (oldMeta.Kind == staging.PendingConflict && !contained) {
				return postCommitTerminalErr(snap.commitPath, oldMeta.ModeOutcomeUnknown)
			}
			if oldMeta.SupersedesPendingGen > view.supersedesQueueGen {
				view.supersedesQueueGen = oldMeta.SupersedesPendingGen
			}
			if oldMeta.ModeGeneration > baselineModeGen && !oldMeta.WitnessOnly && oldMeta.HasMode {
				carriedOldChmod, carriedOldMode, carriedOldModeGen = true, oldMeta.Mode, oldMeta.ModeGeneration
			}
			oldInheritedGen = oldMeta.Generation
		}
	}
	retireCommitPathCache := func() {
		if !needCommitPathLock || lockedPath == snap.commitPath || h.w.wbCache == nil {
			return
		}
		if snap.shadowedPutGen != 0 {
			if sm, ok := h.w.wbCache.GetMeta(snap.commitPath); ok && sm != nil &&
				sm.PutGen() == snap.shadowedPutGen && sm.Generation == snap.shadowedCacheGen &&
				!sm.ModeOutcomeUnknown && sm.Kind != staging.PendingConflict {
				h.w.wbCache.RemoveIfGeneration(snap.commitPath, sm.Generation)
			}
		}
		if oldInheritedGen != 0 && !h.w.isLedgerOwned(snap.commitPath) {
			h.w.wbCache.RemoveIfGeneration(snap.commitPath, oldInheritedGen)
			oldInheritedGen = 0
		}
	}

	if needApply {
		if err != nil {
			if client.IsForbidden(err) {
				retireCommitPathCache()
				if view.matchedCache && h.w.wbCache != nil {
					h.w.wbCache.RemoveIfGeneration(lockedPath, view.observedCacheGen)
				}
				h.mu.Lock()
				h.postCommitFailureSeq, h.postCommitSupersedesGen = 0, 0
				h.mu.Unlock()
				h.w.retireSnapQueueState(lockedPath, snap.commitPath, snap.failureSeq, view.supersedesQueueGen)
				return err
			}
			h.mu.Lock()
			modeSuperseded := h.settledModeSeq > seqSnapshot
			if !modeSuperseded && !h.unlinked {
				if !h.dirty && h.hasPendingMode && h.modeSeq > seqSnapshot {
					modeSnapshot, seqSnapshot = h.pendingMode&0o7777, h.modeSeq
				} else if carriedOldChmod && !snap.hasCommitMode && seqSnapshot <= snap.origModeSeq {
					modeSnapshot = carriedOldMode
				}
			}
			h.mu.Unlock()
			if !modeSuperseded {
				ownMode := snap.hasCommitMode || seqSnapshot > snap.origModeSeq
				return h.persistOrDeferPostCommitMode(
					modeCtx, lockedPath, landedSize, snap, view,
					modeSnapshot, seqSnapshot, baselineModeGen, 0,
					ownMode, false, false, err, retireCommitPathCache, &unlockTarget,
				)
			}
		} else {
			h.w.clearCleanSiblingPendingMode(h.currentObjGen(), lockedPath, h)
		}
	} else if objGen := h.currentObjGen(); objGen != 0 {
		h.w.clearCleanSiblingPendingMode(objGen, lockedPath, h)
	}

	h.mu.Lock()
	settledAfterApply := h.settledModeSeq > seqSnapshot
	armedNewerMode := !h.unlinked && h.hasPendingMode && h.modeSeq > seqSnapshot
	unmodifiedModeEpoch := !h.hasPendingMode && h.modeSeq == snap.origModeSeq && h.settledModeSeq <= snap.origModeSeq
	deferRetireToNewerMode := armedNewerMode && !h.dirty
	if deferRetireToNewerMode {
		h.recordDeferredPostCommitLocked(0, false, 0, snap.failureSeq, view.supersedesQueueGen)
	} else {
		h.postCommitFailureSeq, h.postCommitSupersedesGen = 0, 0
	}
	h.mu.Unlock()

	if carriedOldChmod && !view.matchedCache && !settledAfterApply && !armedNewerMode && h.w.wbCache != nil {
		return h.persistOrDeferPostCommitMode(
			modeCtx, lockedPath, landedSize, snap, view,
			carriedOldMode, seqSnapshot, baselineModeGen, carriedOldModeGen,
			false, true, deferRetireToNewerMode, nil, retireCommitPathCache, &unlockTarget,
		)
	}

	retireCommitPathCache()
	if view.matchedCache && h.w.wbCache != nil {
		keepLiveInherited := !needApply && !preApplyHasInherited && snap.hasInherited && view.hasLiveInherited && unmodifiedModeEpoch
		if (view.observedModeGen > baselineModeGen || keepLiveInherited) && !settledAfterApply && !armedNewerMode {
			updated, _, _, _, merr := h.w.wbCache.MarkChmodPendingIfPutGeneration(lockedPath, view.cachePutGen, view.allowConflictGen, landedSize, 0, false, baselineModeGen)
			if merr != nil {
				return merr
			}
			if updated {
				h.finalizePersistedPostCommitChmod(lockedPath, snap.commitPath, view.cachePutGen, snap.failureSeq, nil, &unlockTarget)
				return nil
			}
			h.w.retireSnapQueueState(lockedPath, snap.commitPath, snap.failureSeq, view.supersedesQueueGen)
			return nil
		}
		h.w.wbCache.RemoveIfGeneration(lockedPath, view.observedCacheGen)
		h.mu.Lock()
		if !h.dirty && h.stagedCacheGen == view.cachePutGen {
			h.stagedToCache = false
		}
		h.mu.Unlock()
	}
	if !deferRetireToNewerMode {
		h.w.retireSnapQueueState(lockedPath, snap.commitPath, snap.failureSeq, view.supersedesQueueGen)
	}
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
	err := h.applyRemoteModeForHandle(ctx, modeSnapshot, "")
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

func (h *bufferingHandle) tryJournalPostCommitModeToDst(lockedPath string, mode uint32, minDstModeGen, baselineModeGen, supersedesQueueGen uint64, ownMode bool) (uint64, pendingGenSource, bool, error) {
	dstMeta, dstTrack := h.w.pendingMetaTrack(lockedPath)
	if dstMeta == nil {
		return 0, pendingGenNone, false, nil
	}
	h.mu.Lock()
	dstContained := h.containsPendingPayloadLocked(dstMeta, dstTrack)
	dstCompatible := dstContained || dstTrack != pendingGenCache || h.compatibleCacheMetaLocked(dstMeta)
	h.mu.Unlock()
	if !dstContained && dstTrack == pendingGenQueue && supersedesQueueGen != 0 {
		dstContained = dstMeta.SupersededByQueueGen(supersedesQueueGen, 0)
	}
	if dstMeta.ModeOutcomeUnknown || (dstMeta.Kind == staging.PendingConflict && !dstContained) {
		return 0, dstTrack, false, postCommitTerminalErr(lockedPath, dstMeta.ModeOutcomeUnknown)
	}
	if !dstCompatible {
		return 0, dstTrack, false, nil
	}
	if !dstMeta.IsTerminal() && dstMeta.HasLiveMode() {
		if (minDstModeGen != 0 && dstMeta.ModeGeneration >= minDstModeGen) ||
			(minDstModeGen == 0 && !ownMode && dstMeta.ModeGeneration > baselineModeGen) {
			return 0, dstTrack, true, nil
		}
	}
	if dstMeta.WitnessOnly || dstMeta.IsTerminal() || dstMeta.Kind == staging.PendingNew ||
		(dstMeta.HasLiveMode() && minDstModeGen == 0) {
		return 0, dstTrack, false, nil
	}
	dstPutGen := dstMeta.PutGen()
	var updated bool
	var uerr error
	if dstTrack == pendingGenCache && h.w.wbCache != nil {
		_, updated, uerr = h.w.wbCache.UpdateModeMetaIfPutGeneration(lockedPath, dstPutGen, mode&0o7777)
	} else if dstTrack == pendingGenQueue && h.w.opts.Staging != nil && h.w.opts.Staging.Pending != nil {
		_, updated, uerr = h.w.opts.Staging.Pending.UpdateModeMetaIfPutGeneration(lockedPath, dstPutGen, mode&0o7777)
	}
	if uerr != nil {
		return 0, dstTrack, false, uerr
	}
	return dstPutGen, dstTrack, updated, nil
}

func (h *bufferingHandle) persistOrDeferPostCommitMode(
	modeCtx context.Context,
	lockedPath string,
	landedSize int64,
	snap postCommitModeSnap,
	view postCommitStagingView,
	mode uint32,
	seqSnapshot uint64,
	baselineModeGen uint64,
	minDstModeGen uint64,
	ownMode bool,
	tryRemoteIfClosing bool,
	deferRetireToNewerMode bool,
	applyErr error,
	retireCommitPathCache func(),
	unlockTarget *func(),
) error {
	var cachePutGen uint64
	if minDstModeGen == 0 {
		cachePutGen = view.cachePutGen
		if cachePutGen == 0 && !ownMode && lockedPath == snap.commitPath && snap.inheritedTrack == pendingGenCache && snap.inheritedPutGen != 0 {
			cachePutGen = snap.inheritedPutGen
		}
	}
	persistedPutGen, persistErr := h.persistFailedPostCommitChmod(lockedPath, cachePutGen, view.allowConflictGen, snap.landedRev, landedSize, mode, baselineModeGen, view.supersedesQueueGen)
	if persistErr == nil && persistedPutGen == 0 && cachePutGen != 0 && ownMode {
		h.mu.Lock()
		sameSeq := !h.unlinked && h.modeSeq == seqSnapshot && h.settledModeSeq <= seqSnapshot
		h.mu.Unlock()
		if sameSeq {
			persistedPutGen, persistErr = h.persistFailedPostCommitChmod(lockedPath, 0, view.allowConflictGen, snap.landedRev, landedSize, mode, baselineModeGen, view.supersedesQueueGen)
		}
	}
	if persistErr != nil {
		if applyErr != nil {
			applyErr = fmt.Errorf("%w; persist chmod pending: %v", applyErr, persistErr)
		} else {
			applyErr = persistErr
		}
	}
	markHandleSettled := func() {
		h.mu.Lock()
		if !h.unlinked {
			h.postCommitFailureSeq, h.postCommitSupersedesGen = 0, 0
			if minDstModeGen == 0 {
				h.noteSettledModeSeqLocked(seqSnapshot)
				if (h.dirty || h.landed || (!h.isNew && !h.trunc)) && h.modeSeq == seqSnapshot {
					h.pendingMode, h.hasPendingMode = 0, false
				}
			}
		}
		h.mu.Unlock()
	}
	if persistedPutGen != 0 {
		markHandleSettled()
		h.finalizePersistedPostCommitChmod(lockedPath, snap.commitPath, persistedPutGen, snap.failureSeq, retireCommitPathCache, unlockTarget)
		return applyErr
	}
	if persistErr == nil {
		journalPutGen, dstTrack, journaled, jerr := h.tryJournalPostCommitModeToDst(lockedPath, mode, minDstModeGen, baselineModeGen, view.supersedesQueueGen, ownMode)
		if jerr != nil {
			if applyErr == nil || errors.Is(jerr, errCommitTerminalRecovered) {
				return jerr
			}
			return fmt.Errorf("%w; journal chmod pending: %v", applyErr, jerr)
		}
		if journaled {
			markHandleSettled()
			if dstTrack == pendingGenCache && journalPutGen != 0 {
				h.finalizePersistedPostCommitChmod(lockedPath, snap.commitPath, journalPutGen, snap.failureSeq, retireCommitPathCache, unlockTarget)
			} else {
				retireCommitPathCache()
				if !deferRetireToNewerMode {
					h.w.retireSnapQueueState(lockedPath, snap.commitPath, snap.failureSeq, view.supersedesQueueGen)
				}
			}
			return applyErr
		}
	}
	h.mu.Lock()
	unlinked := h.unlinked
	closing := h.releasing || h.closed
	tookHandleOwnership := false
	if !unlinked && !closing {
		settled := h.settledModeSeq > seqSnapshot
		armed := false
		if !settled {
			armed = h.recordDeferredPostCommitLocked(mode, true, seqSnapshot, snap.failureSeq, view.supersedesQueueGen)
		}
		tookHandleOwnership = settled || armed
	} else if !unlinked && closing && !h.dirty && h.w.wbCache == nil {
		h.postCommitFailureSeq, h.postCommitSupersedesGen = 0, 0
	}
	h.mu.Unlock()
	if unlinked {
		return applyErr
	}
	if tookHandleOwnership {
		if persistErr == nil {
			retireCommitPathCache()
		}
		return applyErr
	}
	if tryRemoteIfClosing && persistErr == nil {
		rerr := h.applyRemoteModeForHandle(modeCtx, mode&0o7777, "")
		if rerr == nil || errors.Is(rerr, errHandleUnlinkedDuringChmod) || client.IsForbidden(rerr) {
			retireCommitPathCache()
			if !deferRetireToNewerMode {
				h.w.retireSnapQueueState(lockedPath, snap.commitPath, snap.failureSeq, view.supersedesQueueGen)
			}
			if client.IsForbidden(rerr) {
				return rerr
			}
			return nil
		}
		return rerr
	}
	if h.w.wbCache == nil && closing {
		h.w.retireSnapQueueState(lockedPath, snap.commitPath, snap.failureSeq, view.supersedesQueueGen)
	}
	return applyErr
}

func (h *bufferingHandle) persistFailedPostCommitChmod(
	path string,
	cachePutGen uint64,
	allowConflictUpToGen uint64,
	landedRev int64,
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
		if !ok || lmeta == nil || lmeta.ModeOutcomeUnknown || !lmeta.SupersededByQueueGen(supersedesQueueGen, 0) {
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
	putGen, installed, err := h.w.wbCache.InstallPendingChmodWithRevAndOrigin(path, landedRev, landedSize, mode, supersedesQueueGen, h.originProvenance())
	if err != nil || !installed {
		return 0, err
	}
	return putGen, nil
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
	releasing := h.releasing
	curPath := h.path
	curModeSeq := h.modeSeq
	hasMemMode := !h.dirty && !h.isNew && h.landed && h.hasPendingMode
	memFailureSeq := h.postCommitFailureSeq
	memSupersedesGen := h.postCommitSupersedesGen
	hasDeferredRetire := !h.dirty && h.landed && (h.postCommitFailureSeq != 0 || h.postCommitSupersedesGen != 0)
	waitAdoptedQueue := syncCacheUpload && h.w.queue != nil && h.adoptedModeSource == pendingGenQueue && h.adoptedModePutGen != 0
	var memLandedRev int64
	if !h.dirty && h.landed {
		memLandedRev = h.baseRev
	}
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
				if memFailureSeq > failureSeq {
					failureSeq = memFailureSeq
				}
				supersedesGen := meta.SupersedesPendingGen
				if memSupersedesGen > supersedesGen {
					supersedesGen = memSupersedesGen
				}
				landedRev := meta.LandedRev
				if landedRev == 0 {
					landedRev = memLandedRev
				}
				snap := postCommitModeSnap{
					commitPath:            curPath,
					inheritedTrack:        pendingGenCache,
					inheritedPutGen:       meta.PutGen(),
					inheritedOriginPutGen: meta.OriginPutGen(),
					inheritedGen:          meta.Generation,
					inheritedModeGen:      meta.ModeGeneration,
					inheritedMode:         meta.Mode,
					hasInherited:          meta.HasMode,
					origModeSeq:           curModeSeq,
					supersedesQueueGen:    supersedesGen,
					failureSeq:            failureSeq,
					landedRev:             landedRev,
				}
				return h.reconcilePostCommitMode(ctx, meta.Size, snap, detachCtx)
			}
			matchesCache := staged || h.matchesCacheObligation(meta)
			if syncCacheUpload && matchesCache && h.w.uploader != nil {
				_, err := h.settleSyncCacheUpload(ctx, curPath, size, 0, detachCtx, nil)
				return err
			}
			if !syncCacheUpload && releasing && matchesCache && h.w.uploader != nil && !h.w.hasUnclosedStagedCacheOwner(curPath) {
				h.w.uploader.Submit(curPath)
			}
		}
	}

	if hasMemMode || hasDeferredRetire {
		if err := h.reconcilePostCommitMode(ctx, size, postCommitModeSnap{
			commitPath:         curPath,
			origModeSeq:        curModeSeq,
			supersedesQueueGen: memSupersedesGen,
			failureSeq:         memFailureSeq,
			landedRev:          memLandedRev,
		}, detachCtx); err != nil {
			return err
		}
	}
	if waitAdoptedQueue {
		return h.waitQueuedCommit(ctx)
	}
	return nil
}
