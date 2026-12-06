package writeback

import (
	"context"
	"fmt"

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
	preRenameObjGen uint64
	followers       map[*bufferingHandle]struct{}
	followerSeqs    map[uint64]struct{}

	probed      bool
	dstKnown    bool
	dstID       string
	dstNotFound bool
	curSrcID    string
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
	if dstErr == nil && dstStat != nil {
		s.dstKnown = true
		s.dstID = dstStat.ResourceID
		return
	}
	if client.IsNotFound(dstErr) {
		s.dstNotFound = true
		if curSrc, serr := w.opts.Client.StatCtx(probeCtx, w.remotePath(srcPath)); serr == nil && curSrc != nil && curSrc.Nlink <= 1 {
			s.curSrcID = curSrc.ResourceID
		}
	}
}

func (s *exactRenameScope) classifyOrigin(origin staging.OriginProvenance, isPreHandle, unlandedNew bool) exactOriginVerdict {
	if s == nil || s.isDir {
		return originMoved
	}
	if isPreHandle {
		if s.dstKnown && s.dstID != "" && origin.ResourceID != "" {
			if origin.ResourceID == s.dstID {
				return originMoved
			}
			return originReplacement
		}
		return originMoved
	}
	if origin.ResourceID != "" {
		if s.dstKnown && s.dstID != "" {
			if origin.ResourceID == s.dstID {
				return originMoved
			}
			return originReplacement
		}
		if s.dstNotFound && s.srcID != "" {
			if s.curSrcID != "" && origin.ResourceID == s.curSrcID && origin.ResourceID != s.srcID {
				return originReplacement
			}
			if origin.ResourceID == s.srcID {
				return originMoved
			}
		}
		return originUnknown
	}
	if origin.LazyBirthGen > 0 {
		if unlandedNew {
			return originReplacement
		}
		if origin.LazyBirthGen > s.preRenameObjGen && s.srcID != "" && s.dstKnown && s.dstID == s.srcID {
			return originReplacement
		}
		return originUnknown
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
	if m, ok := w.wbCache.GetMeta(oldPath); ok && m != nil {
		switch scope.classifyMeta(m) {
		case originMoved:
			submitDst = w.migrateRenamedCacheEntryLocked(m, newPath, watchGen)
		case originReplacement:
			// Replacement entry stays at oldPath.
		case originUnknown:
			ambiguousErr := fmt.Errorf("writeback: ambiguous in-window cache entry provenance across rename %s -> %s", oldPath, newPath)
			w.wbCache.FenceAmbiguousRenameEntry(oldPath, newPath, m.PutGen())
			w.recordTransferFailure(oldPath, ambiguousErr)
			w.recordTransferFailure(newPath, ambiguousErr)
		}
	} else if ambiguousHandle {
		ambiguousErr := fmt.Errorf("writeback: ambiguous in-window handle provenance across rename %s -> %s", oldPath, newPath)
		w.recordTransferFailure(oldPath, ambiguousErr)
		w.recordTransferFailure(newPath, ambiguousErr)
	}

	if renameIntent != nil {
		renameIntent.ApplyDisplacedLosses()
	}
	if lossOrigin, hasLoss := w.wbCache.ViewLossOrigin(oldPath); hasLoss {
		isPre := scope == nil || scope.hasFollowerSeq(lossOrigin.HandleBirthSeq)
		if scope == nil || scope.classifyOrigin(lossOrigin, isPre, false) != originReplacement {
			w.wbCache.RekeyViewLoss(oldPath, newPath)
		}
	}
	if renameIntent != nil && (scope == nil || !scope.isDir) {
		if w.wbCache.CanExcludeSourceExact(oldPath, func(cur *staging.WriteBackMeta) bool {
			return scope == nil || scope.classifyMeta(cur) != originReplacement
		}) {
			renameIntent.ExcludeSourceExact()
		}
	}
	return submitDst
}
