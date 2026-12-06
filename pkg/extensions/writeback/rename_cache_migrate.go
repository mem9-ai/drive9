package writeback

import (
	"context"
	"fmt"
	"strings"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

type exactOriginVerdict uint8

const (
	originMoved exactOriginVerdict = iota
	originReplacement
	originUnknown
)

type exactRenameScope struct {
	isDir           bool
	srcID           string
	srcNlink        uint32
	preRenameObjGen uint64
	followers       map[*bufferingHandle]struct{}
	followerSeqs    map[uint64]struct{}

	probed         bool
	dstKnown       bool
	dstID          string
	dstNlink       uint32
	dstNotFound    bool
	curSrcKnown    bool
	curSrcID       string
	curSrcNlink    uint32
	curSrcNotFound bool
}

type openWindow struct {
	w            *Writeback
	id           uint64
	startEpoch   uint64
	cursorEpoch  uint64
	origPath     string
	dirDecisions map[uint64]exactOriginVerdict
}

type openWindowEntry struct {
	startEpoch uint64
	path       string
}

type recentRenameEntry struct {
	epoch     uint64
	oldPath   string
	newPath   string
	isDir     bool
	landedRev int64
	scope     *exactRenameScope
}

type ambiguousEndpointPair struct {
	oldPath     string
	newPath     string
	modeUnknown bool
}

func (h *bufferingHandle) isAmbiguousRenameFenced() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	fenced := h.ambiguousRenameFence
	h.mu.Unlock()
	return fenced
}

func (h *bufferingHandle) originProvenanceLocked() staging.OriginProvenance {
	return staging.OriginProvenance{
		ResourceID:        h.openResourceID,
		BornAfterCacheGen: h.bornAfterCacheGen,
		LazyBirthGen:      h.lazyBirthGen,
		HandleBirthSeq:    h.birthSeq,
	}
}

func (h *bufferingHandle) originProvenance() staging.OriginProvenance {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.originProvenanceLocked()
}

func (h *bufferingHandle) adoptOriginLocked(o staging.OriginProvenance) {
	if h.openResourceID == "" && o.ResourceID != "" {
		h.openResourceID = o.ResourceID
	}
	if h.lazyBirthGen == 0 && o.LazyBirthGen != 0 {
		h.lazyBirthGen = o.LazyBirthGen
	}
	if h.bornAfterCacheGen == 0 && o.BornAfterCacheGen != 0 {
		h.bornAfterCacheGen = o.BornAfterCacheGen
	}
	if h.birthSeq == 0 && o.HandleBirthSeq != 0 {
		h.birthSeq = o.HandleBirthSeq
	}
}

func (w *Writeback) liveOriginAtPath(path string) staging.OriginProvenance {
	if w == nil || path == "" {
		return staging.OriginProvenance{}
	}
	if h := w.handleFor(path); h != nil {
		return h.originProvenance()
	}
	w.regMu.Lock()
	var anyH *bufferingHandle
	for h := range w.liveByPath[path] {
		anyH = h
		break
	}
	w.regMu.Unlock()
	if anyH != nil {
		return anyH.originProvenance()
	}
	return staging.OriginProvenance{}
}

func (w *Writeback) snapshotPreRenameFollowers(path string, srcStat *client.StatResult) (map[*bufferingHandle]struct{}, map[uint64]struct{}) {
	w.regMu.Lock()
	handles := make(map[*bufferingHandle]struct{}, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles[h] = struct{}{}
	}
	w.regMu.Unlock()

	seqs := make(map[uint64]struct{}, len(handles))
	var srcID string
	if srcStat != nil && !srcStat.IsDir {
		srcID = srcStat.ResourceID
	}
	for h := range handles {
		h.mu.Lock()
		if h.path == path {
			if srcID != "" && h.openResourceID == "" {
				h.openResourceID = srcID
			}
			if h.birthSeq != 0 {
				seqs[h.birthSeq] = struct{}{}
			}
		}
		h.mu.Unlock()
	}
	return handles, seqs
}

func newExactRenameScope(srcStat *client.StatResult, preRenameObjGen uint64, followers map[*bufferingHandle]struct{}, followerSeqs map[uint64]struct{}) *exactRenameScope {
	s := &exactRenameScope{
		preRenameObjGen: preRenameObjGen,
		followers:       followers,
		followerSeqs:    followerSeqs,
	}
	if srcStat != nil {
		s.isDir = srcStat.IsDir
		if !srcStat.IsDir {
			s.srcID = srcStat.ResourceID
			s.srcNlink = srcStat.Nlink
		}
	}
	return s
}

func (s *exactRenameScope) hasFollowerSeq(seq uint64) bool {
	if s == nil || seq == 0 || s.followerSeqs == nil {
		return false
	}
	_, ok := s.followerSeqs[seq]
	return ok
}

func (s *exactRenameScope) hasNonPreHandle(w *Writeback, path string) bool {
	if s == nil || s.isDir {
		return false
	}
	w.regMu.Lock()
	defer w.regMu.Unlock()
	for h := range w.liveByPath[path] {
		if _, pre := s.followers[h]; !pre {
			return true
		}
	}
	return false
}

func (s *exactRenameScope) probeDst(ctx context.Context, w *Writeback, srcPath, dstPath string) {
	if s == nil || s.isDir || s.probed || w == nil || w.opts.Client == nil {
		return
	}
	s.probed = true
	probeCtx := context.WithoutCancel(ctx)
	dstStat, dstErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(dstPath))
	if dstErr == nil && dstStat != nil && !dstStat.IsDir {
		s.dstKnown = true
		s.dstID = dstStat.ResourceID
		s.dstNlink = dstStat.Nlink
	} else if client.IsNotFound(dstErr) {
		s.dstNotFound = true
	}
	if !s.dstKnown || s.srcID == "" || s.dstID != s.srcID || s.dstNlink > 1 {
		if curSrc, serr := w.opts.Client.StatCtx(probeCtx, w.remotePath(srcPath)); serr == nil && curSrc != nil && !curSrc.IsDir {
			s.curSrcKnown = true
			s.curSrcID = curSrc.ResourceID
			s.curSrcNlink = curSrc.Nlink
		} else if client.IsNotFound(serr) {
			s.curSrcNotFound = true
		}
	}
}

func (s *exactRenameScope) classifyOrigin(origin staging.OriginProvenance, isPreHandle, unlandedNew bool) exactOriginVerdict {
	if s == nil || s.isDir || isPreHandle {
		return originMoved
	}
	if origin.ResourceID != "" {
		if s.dstKnown && s.dstNlink <= 1 && s.dstID != "" && origin.ResourceID == s.dstID {
			return originMoved
		}
		if s.srcID != "" && s.srcNlink <= 1 && origin.ResourceID == s.srcID {
			if !s.curSrcKnown || s.curSrcID != s.srcID {
				return originMoved
			}
		}
		if s.dstKnown && s.dstNlink <= 1 && s.srcID != "" && s.dstID == s.srcID && origin.ResourceID != s.dstID {
			return originReplacement
		}
		if s.curSrcKnown && s.curSrcNlink <= 1 && s.curSrcID != "" && origin.ResourceID == s.curSrcID && origin.ResourceID != s.srcID {
			return originReplacement
		}
		return originUnknown
	}
	if origin.LazyBirthGen > 0 && origin.LazyBirthGen > s.preRenameObjGen {
		if unlandedNew {
			return originReplacement
		}
		if s.srcID != "" && s.dstKnown && s.dstNlink <= 1 && s.dstID == s.srcID {
			return originReplacement
		}
	}
	return originUnknown
}

func (s *exactRenameScope) classifyMeta(m *staging.WriteBackMeta) exactOriginVerdict {
	if m == nil {
		return originMoved
	}
	origin := m.Origin()
	return s.classifyOrigin(origin, s.hasFollowerSeq(origin.HandleBirthSeq), m.Kind == staging.PendingNew)
}

// migrateRenamedCacheEntry moves one staged write-cache entry from entry.Path
// to target after a rename moved its handles, rebinding their cache
// generations. It reports whether target should be submitted for upload.
func (w *Writeback) migrateRenamedCacheEntry(entry *staging.WriteBackMeta, target string, watchGen uint64) bool {
	unlock, _ := w.lockChmodTargetPair(context.Background(), entry.Path, target)
	if unlock == nil {
		unlock = w.lockRenamePaths(entry.Path, target)
	}
	defer unlock()
	return w.migrateRenamedCacheEntryLocked(entry, target, watchGen)
}

func (w *Writeback) migrateRenamedCacheEntryLocked(entry *staging.WriteBackMeta, target string, watchGen uint64) bool {
	oldGen := entry.PutGen()
	var prevDstGen uint64
	if prevDst, ok := w.wbCache.GetMeta(target); ok && prevDst != nil && prevDst.PutGen() > oldGen {
		prevDstGen = prevDst.PutGen()
	}
	if w.wbCache.RenamePendingDescendant(entry.Path, target, watchGen) {
		if dstMeta, ok := w.wbCache.GetMeta(target); ok && dstMeta != nil {
			newPutGen := dstMeta.PutGen()
			w.rebindMovedCacheGen(target, oldGen, newPutGen)
			if prevDstGen != 0 && prevDstGen != newPutGen {
				w.rebindMovedCacheGen(target, prevDstGen, newPutGen)
			}
		}
		if w.opts.Staging != nil {
			_ = w.opts.Staging.Shadow.Rename(entry.Path, target)
		}
	} else if srcMeta, ok := w.wbCache.GetMeta(entry.Path); ok && srcMeta != nil {
		w.recordTransferFailure(target, fmt.Errorf("writeback: a newer cached image already sits at %s; preserved source entry at %s", target, entry.Path))
	}
	if w.uploader == nil || w.hasUnclosedStagedCacheOwner(target) {
		return false
	}
	dstMeta, ok := w.wbCache.GetMeta(target)
	return ok && dstMeta != nil && dstMeta.Kind != staging.PendingConflict && !dstMeta.ModeOutcomeUnknown
}

func (w *Writeback) beginOpenWindow(path string) *openWindow {
	if w == nil {
		return nil
	}
	w.regMu.Lock()
	w.nextOpenWinID++
	id := w.nextOpenWinID
	epoch := w.renameEpoch
	if w.activeOpenWins == nil {
		w.activeOpenWins = make(map[uint64]openWindowEntry)
	}
	w.activeOpenWins[id] = openWindowEntry{startEpoch: epoch, path: path}
	w.regMu.Unlock()
	return &openWindow{
		w:           w,
		id:          id,
		startEpoch:  epoch,
		cursorEpoch: epoch,
		origPath:    path,
	}
}

func (ow *openWindow) End() {
	if ow == nil || ow.w == nil {
		return
	}
	w := ow.w
	w.regMu.Lock()
	delete(w.activeOpenWins, ow.id)
	if len(w.activeOpenWins) == 0 {
		w.recentRenames = nil
		w.regMu.Unlock()
		return
	}
	minEpoch := ^uint64(0)
	for _, entry := range w.activeOpenWins {
		if entry.startEpoch < minEpoch {
			minEpoch = entry.startEpoch
		}
	}
	cut := 0
	for cut < len(w.recentRenames) && w.recentRenames[cut].epoch <= minEpoch {
		cut++
	}
	if cut > 0 {
		w.recentRenames = append([]recentRenameEntry(nil), w.recentRenames[cut:]...)
	}
	w.regMu.Unlock()
}

func (w *Writeback) hasActiveOpenWindowAt(path string) bool {
	if w == nil || path == "" {
		return false
	}
	w.regMu.Lock()
	defer w.regMu.Unlock()
	for _, entry := range w.activeOpenWins {
		if entry.path == path {
			return true
		}
	}
	return false
}

func (w *Writeback) recordRecentRenameLocked(oldPath, newPath string, scope *exactRenameScope, landedRev int64) {
	if scope == nil || oldPath == "" || newPath == "" || oldPath == newPath {
		return
	}
	w.renameEpoch++
	if len(w.activeOpenWins) == 0 {
		return
	}
	w.recentRenames = append(w.recentRenames, recentRenameEntry{
		epoch:     w.renameEpoch,
		oldPath:   oldPath,
		newPath:   newPath,
		isDir:     scope.isDir,
		landedRev: landedRev,
		scope:     scope,
	})
}

func (w *Writeback) fenceAmbiguousRenameEndpoints(oldPath, newPath string, modeUnknown bool) {
	if w == nil || oldPath == "" || newPath == "" || oldPath == newPath {
		return
	}
	ambiguousErr := fmt.Errorf("writeback: ambiguous in-window handle provenance across rename %s -> %s", oldPath, newPath)
	if w.wbCache != nil {
		w.wbCache.FenceAmbiguousRenamePaths(oldPath, newPath, modeUnknown)
	}
	w.recordTransferFailure(oldPath, ambiguousErr)
	w.recordTransferFailure(newPath, ambiguousErr)
}

func (w *Writeback) probeLateDirRename(ctx context.Context, curPath string, entry recentRenameEntry, resID string) exactOriginVerdict {
	if resID == "" || w == nil || w.opts.Client == nil {
		return originUnknown
	}
	cand := entry.newPath + strings.TrimPrefix(curPath, entry.oldPath)
	probeCtx := context.WithoutCancel(ctx)
	dstStat, dstErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(cand))
	if dstErr == nil && dstStat != nil && !dstStat.IsDir && dstStat.Nlink <= 1 && dstStat.ResourceID == resID {
		return originMoved
	}
	srcStat, srcErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(curPath))
	if srcErr == nil && srcStat != nil && !srcStat.IsDir && srcStat.Nlink <= 1 && srcStat.ResourceID == resID {
		return originReplacement
	}
	if client.IsNotFound(srcErr) && client.IsNotFound(dstErr) {
		return originMoved
	}
	return originUnknown
}

func (w *Writeback) prepareLateOpenDirProbes(ctx context.Context, h *bufferingHandle, ow *openWindow) {
	if w == nil || h == nil || ow == nil {
		return
	}
	for {
		w.regMu.Lock()
		if w.renameEpoch <= ow.cursorEpoch || len(w.recentRenames) == 0 {
			w.regMu.Unlock()
			return
		}
		var pending []recentRenameEntry
		for _, entry := range w.recentRenames {
			if entry.epoch > ow.cursorEpoch {
				pending = append(pending, entry)
			}
		}
		w.regMu.Unlock()
		if len(pending) == 0 {
			return
		}

		h.mu.Lock()
		simPath := h.path
		origin := h.originProvenanceLocked()
		unlandedNew := h.isNew && !h.landed
		h.mu.Unlock()

		probedDir := false
		for _, entry := range pending {
			if !entry.isDir {
				if simPath == entry.oldPath && entry.scope.classifyOrigin(origin, false, unlandedNew) == originMoved {
					simPath = entry.newPath
				}
				continue
			}
			prefix := strings.TrimSuffix(entry.oldPath, "/") + "/"
			if !strings.HasPrefix(simPath, prefix) {
				continue
			}
			if _, ok := ow.dirDecisions[entry.epoch]; !ok {
				if ow.dirDecisions == nil {
					ow.dirDecisions = make(map[uint64]exactOriginVerdict)
				}
				ow.dirDecisions[entry.epoch] = w.probeLateDirRename(ctx, simPath, entry, origin.ResourceID)
				probedDir = true
			}
			if ow.dirDecisions[entry.epoch] == originMoved {
				simPath = entry.newPath + strings.TrimPrefix(simPath, entry.oldPath)
			}
		}
		if !probedDir {
			return
		}
	}
}

func (w *Writeback) applyLateRenamesLocked(h *bufferingHandle, ow *openWindow) (needDirProbe bool, fences []ambiguousEndpointPair) {
	if w == nil || h == nil || ow == nil || w.renameEpoch <= ow.cursorEpoch || len(w.recentRenames) == 0 {
		return false, nil
	}
	h.mu.Lock()
	curPath := h.path
	origin := h.originProvenanceLocked()
	unlandedNew := h.isNew && !h.landed
	writable := h.isWritableCapableLocked() || h.dirty || h.hasPendingMode
	hasMode := h.hasPendingMode
	for _, entry := range w.recentRenames {
		if entry.epoch <= ow.cursorEpoch {
			continue
		}
		if !entry.isDir {
			if curPath != entry.oldPath {
				ow.cursorEpoch = entry.epoch
				continue
			}
			switch entry.scope.classifyOrigin(origin, false, unlandedNew) {
			case originMoved:
				curPath = entry.newPath
				if entry.landedRev > h.baseRev {
					h.baseRev = entry.landedRev
				}
			case originReplacement:
				// Replacement stays at curPath.
			case originUnknown:
				h.ambiguousRenameFence = true
				if writable {
					fences = append(fences, ambiguousEndpointPair{oldPath: curPath, newPath: entry.newPath, modeUnknown: hasMode})
				}
			}
			ow.cursorEpoch = entry.epoch
			continue
		}
		prefix := strings.TrimSuffix(entry.oldPath, "/") + "/"
		if !strings.HasPrefix(curPath, prefix) {
			ow.cursorEpoch = entry.epoch
			continue
		}
		verdict, ok := ow.dirDecisions[entry.epoch]
		if !ok {
			h.path = curPath
			if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
				rt.RetargetTo(curPath)
			}
			h.mu.Unlock()
			return true, fences
		}
		cand := entry.newPath + strings.TrimPrefix(curPath, entry.oldPath)
		switch verdict {
		case originMoved:
			curPath = cand
		case originReplacement:
		case originUnknown:
			h.ambiguousRenameFence = true
			if writable {
				fences = append(fences, ambiguousEndpointPair{oldPath: curPath, newPath: cand, modeUnknown: hasMode})
			}
		}
		ow.cursorEpoch = entry.epoch
	}
	h.path = curPath
	if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
		rt.RetargetTo(curPath)
	}
	h.mu.Unlock()
	return false, fences
}

func (w *Writeback) trackOpenHandleWithFences(ctx context.Context, h *bufferingHandle, ow *openWindow) (string, []ambiguousEndpointPair) {
	var allFences []ambiguousEndpointPair
	for {
		w.prepareLateOpenDirProbes(ctx, h, ow)
		w.regMu.Lock()
		needDirProbe, fences := w.applyLateRenamesLocked(h, ow)
		allFences = append(allFences, fences...)
		if needDirProbe {
			w.regMu.Unlock()
			continue
		}
		w.trackLocked(h)
		effPath := h.infoSnapshot().path
		w.regMu.Unlock()
		return effPath, allFences
	}
}

func (w *Writeback) trackOpenHandle(ctx context.Context, h *bufferingHandle, ow *openWindow) string {
	effPath, fences := w.trackOpenHandleWithFences(ctx, h, ow)
	for _, f := range fences {
		w.fenceAmbiguousRenameEndpoints(f.oldPath, f.newPath, f.modeUnknown)
	}
	return effPath
}

func (w *Writeback) reconcileOpenHandlePath(ctx context.Context, h *bufferingHandle, ow *openWindow) ([]ambiguousEndpointPair, string) {
	var allFences []ambiguousEndpointPair
	for {
		w.prepareLateOpenDirProbes(ctx, h, ow)
		w.regMu.Lock()
		needDirProbe, fences := w.applyLateRenamesLocked(h, ow)
		allFences = append(allFences, fences...)
		if needDirProbe {
			w.regMu.Unlock()
			continue
		}
		h.mu.Lock()
		effPath := h.path
		h.mu.Unlock()
		w.regMu.Unlock()
		return allFences, effPath
	}
}

// settleExactRenamedCachePath atomically classifies and migrates (or conflict-
// fences) any write-cache entry at oldPath under the (oldPath, newPath) lock
// pair, propagates moved-object view-loss records onto newPath independently of
// staying replacements, and marks renameIntent.ExcludeSourceExact when no
// unmigrated moved-object obligation remains at oldPath.
func (w *Writeback) settleExactRenamedCachePath(
	ctx context.Context,
	oldPath, newPath string,
	watchGen uint64,
	renameIntent *staging.RenameIntent,
	scope *exactRenameScope,
	ambiguousHandle bool,
	ambiguousMode bool,
) bool {
	if w.wbCache == nil {
		return false
	}
	if m, ok := w.wbCache.GetMeta(oldPath); ok && m != nil && scope != nil && !scope.hasFollowerSeq(m.OriginHandleBirthSeq) {
		scope.probeDst(ctx, w, oldPath, newPath)
	}
	if lossOrigin, hasLoss := w.wbCache.ViewLossOrigin(oldPath); hasLoss && scope != nil && !scope.hasFollowerSeq(lossOrigin.HandleBirthSeq) {
		scope.probeDst(ctx, w, oldPath, newPath)
	}

	var unlock func()
	lockPair := func() {
		u, _ := w.lockChmodTargetPair(context.Background(), oldPath, newPath)
		if u == nil {
			u = w.lockRenamePaths(oldPath, newPath)
		}
		unlock = u
	}
	lockPair()
	if scope != nil && !scope.isDir && !scope.probed {
		needProbe := false
		if m, ok := w.wbCache.GetMeta(oldPath); ok && m != nil && !scope.hasFollowerSeq(m.OriginHandleBirthSeq) {
			needProbe = true
		} else if lossOrigin, hasLoss := w.wbCache.ViewLossOrigin(oldPath); hasLoss && !scope.hasFollowerSeq(lossOrigin.HandleBirthSeq) {
			needProbe = true
		}
		if needProbe {
			unlock()
			unlock = nil
			scope.probeDst(ctx, w, oldPath, newPath)
			lockPair()
		}
	}
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()

	submitDst := false
	fencedAmbiguous := false
	if m, ok := w.wbCache.GetMeta(oldPath); ok && m != nil {
		switch scope.classifyMeta(m) {
		case originMoved:
			submitDst = w.migrateRenamedCacheEntryLocked(m, newPath, watchGen)
		case originReplacement:
			// Replacement entry stays at oldPath.
		case originUnknown:
			fencedAmbiguous = true
			ambiguousErr := fmt.Errorf("writeback: ambiguous in-window cache entry provenance across rename %s -> %s", oldPath, newPath)
			w.wbCache.FenceAmbiguousRenamePaths(oldPath, newPath, ambiguousMode || m.ModeOutcomeUnknown || m.HasLiveMode())
			w.recordTransferFailure(oldPath, ambiguousErr)
			w.recordTransferFailure(newPath, ambiguousErr)
		}
	}
	if ambiguousHandle && !fencedAmbiguous {
		submitDst = false
		ambiguousErr := fmt.Errorf("writeback: ambiguous in-window handle provenance across rename %s -> %s", oldPath, newPath)
		w.wbCache.FenceAmbiguousRenamePaths(oldPath, newPath, ambiguousMode)
		w.recordTransferFailure(oldPath, ambiguousErr)
		w.recordTransferFailure(newPath, ambiguousErr)
	}

	if renameIntent != nil {
		renameIntent.ApplyDisplacedLosses()
	}
	movedLossStayedOnSrc := false
	if lossOrigin, hasLoss := w.wbCache.ViewLossOrigin(oldPath); hasLoss {
		isPre := scope == nil || scope.hasFollowerSeq(lossOrigin.HandleBirthSeq)
		if scope == nil || scope.classifyOrigin(lossOrigin, isPre, false) != originReplacement {
			w.wbCache.RekeyViewLoss(oldPath, newPath)
			if _, stillHas := w.wbCache.ViewLossOrigin(oldPath); stillHas {
				movedLossStayedOnSrc = true
			}
		}
	}
	if renameIntent != nil && !ambiguousHandle && !fencedAmbiguous && !movedLossStayedOnSrc && (scope == nil || !scope.isDir) {
		if w.wbCache.CanExcludeSourceExact(oldPath, func(cur *staging.WriteBackMeta) bool {
			return scope == nil || scope.classifyMeta(cur) != originReplacement
		}) {
			renameIntent.ExcludeSourceExact()
		}
	}
	return submitDst
}
