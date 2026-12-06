package writeback

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

type openWindow struct {
	w               *Writeback
	id              uint64
	startEpoch      uint64
	cursorEpoch     uint64
	probedEpoch     uint64
	origPath        string
	dirDecisions    map[uint64]exactOriginVerdict
	targetDecisions map[uint64]targetOverwriteVerdict
}

type targetOverwriteVerdict uint8

const (
	targetSurvived targetOverwriteVerdict = iota
	targetOverwritten
	targetAmbiguous
)

type replacedTargetSnap struct {
	resID    string
	data     []byte
	captured bool
}

type openWindowEntry struct {
	startEpoch uint64
	path       string
}

type recentRenameEntry struct {
	epoch      uint64
	oldPath    string
	newPath    string
	isDir      bool
	landedRev  int64
	scope      *exactRenameScope
	targetSnap *replacedTargetSnap
}

type ambiguousEndpointPair struct {
	oldPath     string
	newPath     string
	modeUnknown bool
}

const maxPreTargetSnapBytes = 16 << 20

func (w *Writeback) beginOpenWindow(p string) *openWindow {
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
	w.activeOpenWins[id] = openWindowEntry{startEpoch: epoch, path: p}
	w.regMu.Unlock()
	return &openWindow{
		w:           w,
		id:          id,
		startEpoch:  epoch,
		cursorEpoch: epoch,
		origPath:    p,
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

func (w *Writeback) currentRenameEpoch() uint64 {
	if w == nil {
		return 0
	}
	w.regMu.Lock()
	ep := w.renameEpoch
	w.regMu.Unlock()
	return ep
}

func (w *Writeback) hasActiveOpenWindowForRename(srcPath, dstPath string) bool {
	if w == nil {
		return false
	}
	w.regMu.Lock()
	defer w.regMu.Unlock()
	if len(w.activeOpenWins) == 0 {
		return false
	}
	for _, win := range w.activeOpenWins {
		if win.path == srcPath || win.path == dstPath || w.windowReachesPathLocked(win, srcPath) || w.windowReachesPathLocked(win, dstPath) {
			return true
		}
	}
	return false
}

func (w *Writeback) hasActiveOpenWindowTouchingDst(dstPath string) bool {
	if w == nil || dstPath == "" {
		return false
	}
	dstPrefix := strings.TrimSuffix(dstPath, "/") + "/"
	w.regMu.Lock()
	defer w.regMu.Unlock()
	if len(w.activeOpenWins) == 0 {
		return false
	}
	for _, win := range w.activeOpenWins {
		if win.path == dstPath || strings.HasPrefix(win.path, dstPrefix) || w.windowReachesPathOrPrefixLocked(win, dstPath, dstPrefix) {
			return true
		}
	}
	return false
}

func (w *Writeback) windowReachesPathLocked(win openWindowEntry, target string) bool {
	if target == "" {
		return false
	}
	return w.windowReachesPathOrPrefixLocked(win, target, "")
}

func (w *Writeback) windowReachesPathOrPrefixLocked(win openWindowEntry, target, targetPrefix string) bool {
	cands := map[string]struct{}{win.path: {}}
	for _, r := range w.recentRenames {
		if r.epoch <= win.startEpoch {
			continue
		}
		if !r.isDir {
			if _, ok := cands[r.oldPath]; ok {
				cands[r.newPath] = struct{}{}
			}
		} else {
			oldPrefix := strings.TrimSuffix(r.oldPath, "/") + "/"
			var additions []string
			for c := range cands {
				if strings.HasPrefix(c, oldPrefix) {
					additions = append(additions, r.newPath+strings.TrimPrefix(c, r.oldPath))
				}
			}
			for _, add := range additions {
				cands[add] = struct{}{}
			}
		}
		if _, ok := cands[target]; ok {
			return true
		}
		if targetPrefix != "" {
			for c := range cands {
				if strings.HasPrefix(c, targetPrefix) {
					return true
				}
			}
		}
	}
	return false
}

func (w *Writeback) capturePreRenameTargetSnap(ctx context.Context, dstPath string) *replacedTargetSnap {
	if w == nil || w.opts.Client == nil || dstPath == "" {
		return nil
	}
	probeCtx := context.WithoutCancel(ctx)
	data, resID, tooLarge, err := w.opts.Client.ReadIdentifiedBoundedCtx(probeCtx, w.remotePath(dstPath), maxPreTargetSnapBytes)
	if err != nil || resID == "" {
		return nil
	}
	if tooLarge {
		return &replacedTargetSnap{resID: resID}
	}
	return &replacedTargetSnap{resID: resID, data: data, captured: true}
}

func (w *Writeback) recordRecentRenameLocked(oldPath, newPath string, scope *exactRenameScope, landedRev int64, targetSnap *replacedTargetSnap) {
	if scope == nil || oldPath == "" || newPath == "" || oldPath == newPath {
		return
	}
	w.renameEpoch++
	if len(w.activeOpenWins) == 0 {
		return
	}
	w.recentRenames = append(w.recentRenames, recentRenameEntry{
		epoch:      w.renameEpoch,
		oldPath:    oldPath,
		newPath:    newPath,
		isDir:      scope.isDir,
		landedRev:  landedRev,
		scope:      scope,
		targetSnap: targetSnap,
	})
}

func (w *Writeback) fenceAmbiguousRenameEndpoints(oldPath, newPath string, modeUnknown bool) {
	if w == nil || oldPath == "" {
		return
	}
	if newPath == "" || oldPath == newPath {
		ambiguousErr := fmt.Errorf("writeback: ambiguous in-window target handle provenance at %s", oldPath)
		if w.wbCache != nil {
			w.wbCache.FenceAmbiguousPath(oldPath, modeUnknown)
		}
		w.recordTransferFailure(oldPath, ambiguousErr)
		return
	}
	ambiguousErr := fmt.Errorf("writeback: ambiguous in-window handle provenance across rename %s -> %s", oldPath, newPath)
	if w.wbCache != nil {
		w.wbCache.FenceAmbiguousRenamePaths(oldPath, newPath, modeUnknown)
	}
	w.recordTransferFailure(oldPath, ambiguousErr)
	w.recordTransferFailure(newPath, ambiguousErr)
}

func downstreamCandidates(start string, later []recentRenameEntry) []string {
	seen := map[string]struct{}{start: {}}
	ordered := []string{start}
	add := func(p string) {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			ordered = append(ordered, p)
		}
	}
	for _, r := range later {
		if !r.isDir {
			if _, ok := seen[r.oldPath]; ok {
				add(r.newPath)
			}
		} else {
			oldPrefix := strings.TrimSuffix(r.oldPath, "/") + "/"
			snapshot := append([]string(nil), ordered...)
			for _, c := range snapshot {
				if strings.HasPrefix(c, oldPrefix) {
					add(r.newPath + strings.TrimPrefix(c, r.oldPath))
				}
			}
		}
	}
	return ordered
}

func (w *Writeback) probeLateDirRename(
	ctx context.Context,
	curPath string,
	entry recentRenameEntry,
	later []recentRenameEntry,
	origin staging.OriginProvenance,
	unlandedNew bool,
) exactOriginVerdict {
	if entry.scope != nil && entry.scope.isPreOrigin(origin) {
		return originMoved
	}
	if w == nil || w.opts.Client == nil {
		return originUnknown
	}
	cand := entry.newPath + strings.TrimPrefix(curPath, entry.oldPath)
	cands := downstreamCandidates(cand, later)
	probeCtx := context.WithoutCancel(ctx)

	if origin.ResourceID != "" {
		for _, dc := range cands {
			dstStat, dstErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(dc))
			if dstErr == nil && dstStat != nil && !dstStat.IsDir && dstStat.Nlink <= 1 && dstStat.ResourceID == origin.ResourceID {
				return originMoved
			}
		}
		srcStat, srcErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(curPath))
		if srcErr == nil && srcStat != nil && !srcStat.IsDir && srcStat.Nlink <= 1 && srcStat.ResourceID == origin.ResourceID {
			return originReplacement
		}
		return originUnknown
	}

	if unlandedNew {
		curDir := path.Dir(curPath)
		curDirStat, curDirErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(curDir))
		dstDirExists := false
		for _, dc := range cands {
			d := path.Dir(dc)
			if dStat, dErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(d)); dErr == nil && dStat != nil && dStat.IsDir {
				dstDirExists = true
				break
			}
		}
		if client.IsNotFound(curDirErr) && dstDirExists {
			return originMoved
		}
		if curDirErr == nil && curDirStat != nil && curDirStat.IsDir &&
			entry.scope != nil && origin.LazyBirthGen > 0 && origin.LazyBirthGen > entry.scope.preRenameObjGen {
			return originReplacement
		}
	}
	return originUnknown
}

func (w *Writeback) probeLateTargetOverwrite(ctx context.Context, curPath string, entry recentRenameEntry, later []recentRenameEntry, resID string) targetOverwriteVerdict {
	if resID == "" || w == nil || w.opts.Client == nil {
		return targetAmbiguous
	}
	cands := downstreamCandidates(curPath, later)
	probeCtx := context.WithoutCancel(ctx)
	var curStat *client.StatResult
	var curErr error
	downstreamUncertain := false
	for idx, dc := range cands {
		st, err := w.opts.Client.StatCtx(probeCtx, w.remotePath(dc))
		if idx == 0 {
			curStat, curErr = st, err
		}
		if err == nil && st != nil && !st.IsDir {
			if st.ResourceID == resID {
				if st.Nlink <= 1 {
					return targetSurvived
				}
				return targetAmbiguous
			}
			continue
		}
		if err != nil && !client.IsNotFound(err) && idx > 0 {
			downstreamUncertain = true
		}
	}
	if downstreamUncertain {
		return targetAmbiguous
	}
	if !entry.isDir && curPath == entry.newPath &&
		entry.scope != nil && entry.scope.srcID != "" && entry.scope.srcNlink <= 1 &&
		curErr == nil && curStat != nil && !curStat.IsDir && curStat.Nlink <= 1 &&
		curStat.ResourceID == entry.scope.srcID && resID != entry.scope.srcID {
		return targetOverwritten
	}
	return targetAmbiguous
}

func classifyFastTargetOverwrite(entry recentRenameEntry, origin staging.OriginProvenance, unlandedNew bool) (targetOverwriteVerdict, bool) {
	if origin.ResourceID == "" {
		if unlandedNew && entry.scope != nil && origin.LazyBirthGen > entry.scope.preRenameObjGen {
			return targetSurvived, true
		}
		return targetAmbiguous, true
	}
	if entry.isDir {
		return targetAmbiguous, false
	}
	if entry.scope != nil && entry.scope.matchesTargetSurvived(origin.ResourceID) {
		return targetSurvived, true
	}
	if entry.targetSnap != nil && entry.targetSnap.resID != "" && origin.ResourceID == entry.targetSnap.resID {
		return targetOverwritten, true
	}
	return targetAmbiguous, false
}

func matchesRenameDst(curPath string, entry recentRenameEntry) bool {
	if curPath == entry.newPath {
		return true
	}
	dstPrefix := strings.TrimSuffix(entry.newPath, "/") + "/"
	return strings.HasPrefix(curPath, dstPrefix)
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
		snapEpoch := w.renameEpoch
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
		if ow.probedEpoch != snapEpoch {
			for ep, d := range ow.dirDecisions {
				if d == originUnknown {
					delete(ow.dirDecisions, ep)
				}
			}
			for ep, td := range ow.targetDecisions {
				if td != targetSurvived {
					delete(ow.targetDecisions, ep)
				}
			}
			ow.probedEpoch = snapEpoch
		}

		h.mu.Lock()
		simPath := h.path
		simUnlinked := h.unlinked
		origin := h.originProvenanceLocked()
		unlandedNew := h.isUnlandedNewLocked()
		h.mu.Unlock()
		if simUnlinked {
			return
		}

		probed := false
		for i, entry := range pending {
			if !entry.isDir {
				if simPath == entry.oldPath {
					isPre := entry.scope != nil && entry.scope.isPreOrigin(origin)
					if !isPre && entry.scope != nil && !entry.scope.isProbed() && entry.scope.needsDstProbeForOrigin(origin) {
						entry.scope.probeDst(ctx, w, entry.oldPath, entry.newPath)
						probed = true
					}
					if entry.scope.classifyOrigin(origin, isPre, unlandedNew) == originMoved {
						simPath = entry.newPath
					}
					continue
				}
			} else {
				prefix := strings.TrimSuffix(entry.oldPath, "/") + "/"
				if strings.HasPrefix(simPath, prefix) {
					if _, ok := ow.dirDecisions[entry.epoch]; !ok {
						if ow.dirDecisions == nil {
							ow.dirDecisions = make(map[uint64]exactOriginVerdict)
						}
						ow.dirDecisions[entry.epoch] = w.probeLateDirRename(ctx, simPath, entry, pending[i+1:], origin, unlandedNew)
						probed = true
					}
					if ow.dirDecisions[entry.epoch] == originMoved {
						simPath = entry.newPath + strings.TrimPrefix(simPath, entry.oldPath)
					}
					continue
				}
			}
			if matchesRenameDst(simPath, entry) {
				tv, decided := classifyFastTargetOverwrite(entry, origin, unlandedNew)
				if !decided {
					var ok bool
					tv, ok = ow.targetDecisions[entry.epoch]
					if !ok {
						if ow.targetDecisions == nil {
							ow.targetDecisions = make(map[uint64]targetOverwriteVerdict)
						}
						tv = w.probeLateTargetOverwrite(ctx, simPath, entry, pending[i+1:], origin.ResourceID)
						ow.targetDecisions[entry.epoch] = tv
						probed = true
					}
				}
				if tv == targetOverwritten {
					break
				}
			}
		}
		if !probed {
			return
		}
	}
}

func (w *Writeback) applyLateRenamesLocked(h *bufferingHandle, ow *openWindow) (needProbe bool, fences []ambiguousEndpointPair, detachedInner fs.Handle) {
	if w == nil || h == nil || ow == nil || w.renameEpoch <= ow.cursorEpoch || len(w.recentRenames) == 0 {
		return false, nil, nil
	}
	h.mu.Lock()
	if h.unlinked {
		ow.cursorEpoch = w.renameEpoch
		h.mu.Unlock()
		return false, nil, nil
	}
	curPath := h.path
	origin := h.originProvenanceLocked()
	unlandedNew := h.isUnlandedNewLocked()
	writable := h.isWritableCapableLocked() || h.dirty || h.hasPendingMode
	hasMode := h.hasPendingMode
	for _, entry := range w.recentRenames {
		if entry.epoch <= ow.cursorEpoch {
			continue
		}
		if !entry.isDir && curPath == entry.oldPath {
			isPre := entry.scope != nil && entry.scope.isPreOrigin(origin)
			if !isPre && entry.scope != nil && !entry.scope.isProbed() && entry.scope.needsDstProbeForOrigin(origin) {
				h.path = curPath
				if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
					rt.RetargetTo(curPath)
				}
				h.mu.Unlock()
				return true, fences, detachedInner
			}
			switch entry.scope.classifyOrigin(origin, isPre, unlandedNew) {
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
		if entry.isDir {
			prefix := strings.TrimSuffix(entry.oldPath, "/") + "/"
			if strings.HasPrefix(curPath, prefix) {
				verdict, ok := ow.dirDecisions[entry.epoch]
				if !ok || (verdict == originUnknown && ow.probedEpoch != w.renameEpoch) {
					h.path = curPath
					if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
						rt.RetargetTo(curPath)
					}
					h.mu.Unlock()
					return true, fences, detachedInner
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
				continue
			}
		}
		if matchesRenameDst(curPath, entry) {
			tv, decided := classifyFastTargetOverwrite(entry, origin, unlandedNew)
			if !decided {
				var ok bool
				tv, ok = ow.targetDecisions[entry.epoch]
				if !ok || (tv != targetSurvived && ow.probedEpoch != w.renameEpoch) {
					h.path = curPath
					if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
						rt.RetargetTo(curPath)
					}
					h.mu.Unlock()
					return true, fences, detachedInner
				}
			}
			switch tv {
			case targetSurvived:
			case targetOverwritten:
				provenTarget := !entry.isDir && curPath == entry.newPath && origin.ResourceID != "" &&
					((entry.targetSnap != nil && entry.targetSnap.resID == origin.ResourceID) ||
						(entry.scope != nil && entry.scope.srcID != "" && entry.scope.srcNlink <= 1 && origin.ResourceID != entry.scope.srcID))
				h.unlinked = true
				h.wakeStageNameWaitersLocked()
				detachedInner = h.inner
				h.inner = nil
				if (h.baseSize == 0 || h.trunc) && provenTarget {
					if h.pendingImage == nil {
						h.pendingImage = []byte{}
					}
				} else if provenTarget && entry.targetSnap != nil && entry.targetSnap.captured &&
					entry.targetSnap.resID == origin.ResourceID {
					h.pendingImage = append([]byte(nil), entry.targetSnap.data...)
				} else {
					h.ambiguousRenameFence = true
				}
				ow.cursorEpoch = w.renameEpoch
				h.path = curPath
				h.mu.Unlock()
				return false, fences, detachedInner
			case targetAmbiguous:
				h.ambiguousRenameFence = true
				if writable {
					fences = append(fences, ambiguousEndpointPair{oldPath: curPath, newPath: "", modeUnknown: hasMode})
				}
			}
		}
		ow.cursorEpoch = entry.epoch
	}
	h.path = curPath
	if rt, ok := h.inner.(interface{ RetargetTo(newPath string) }); ok {
		rt.RetargetTo(curPath)
	}
	h.mu.Unlock()
	return false, fences, detachedInner
}

func (w *Writeback) trackOpenHandleWithFences(ctx context.Context, h *bufferingHandle, ow *openWindow) (string, []ambiguousEndpointPair) {
	var allFences []ambiguousEndpointPair
	for {
		w.prepareLateOpenDirProbes(ctx, h, ow)
		w.regMu.Lock()
		needProbe, fences, detachedInner := w.applyLateRenamesLocked(h, ow)
		allFences = append(allFences, fences...)
		if needProbe {
			w.regMu.Unlock()
			if detachedInner != nil {
				_ = detachedInner.Release(ctx)
			}
			continue
		}
		w.trackLocked(h)
		effPath := h.infoSnapshot().path
		w.regMu.Unlock()
		if detachedInner != nil {
			_ = detachedInner.Release(ctx)
		}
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

func (w *Writeback) reconcileOpenHandlePath(ctx context.Context, h *bufferingHandle, ow *openWindow) ([]ambiguousEndpointPair, string, uint64) {
	var allFences []ambiguousEndpointPair
	for {
		w.prepareLateOpenDirProbes(ctx, h, ow)
		w.regMu.Lock()
		needProbe, fences, detachedInner := w.applyLateRenamesLocked(h, ow)
		allFences = append(allFences, fences...)
		if needProbe {
			w.regMu.Unlock()
			if detachedInner != nil {
				_ = detachedInner.Release(ctx)
			}
			continue
		}
		seenEpoch := w.renameEpoch
		h.mu.Lock()
		effPath := h.path
		h.mu.Unlock()
		w.regMu.Unlock()
		if detachedInner != nil {
			_ = detachedInner.Release(ctx)
		}
		return allFences, effPath, seenEpoch
	}
}
