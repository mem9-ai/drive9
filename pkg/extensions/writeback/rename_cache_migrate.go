package writeback

import (
	"context"
	"fmt"
	"strings"
	"sync"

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

	probeMu        sync.Mutex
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

func (h *bufferingHandle) isAmbiguousRenameFenced() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	fenced := h.ambiguousRenameFence
	h.mu.Unlock()
	return fenced
}

func (h *bufferingHandle) isLinkedActiveLocked() bool {
	return !h.unlinked && !h.closed && !h.ambiguousRenameFence
}

type handleIdentitySnap struct {
	path       string
	ino        uint64
	objGen     uint64
	origin     staging.OriginProvenance
	hasOrigin  bool
	aliasPaths []string
}

func hasPathInSlice(paths []string, target string) bool {
	for _, p := range paths {
		if p == target {
			return true
		}
	}
	return false
}

func (h *bufferingHandle) snapshotIdentityLocked() handleIdentitySnap {
	o := h.originProvenanceLocked()
	var aliases []string
	if h.path != "" {
		aliases = []string{h.path}
	}
	return handleIdentitySnap{
		path:       h.path,
		ino:        h.ino,
		objGen:     h.objGen,
		origin:     o,
		hasOrigin:  !isUnstampedOrigin(o),
		aliasPaths: aliases,
	}
}

func (h *bufferingHandle) snapshotIdentity() handleIdentitySnap {
	if h == nil {
		return handleIdentitySnap{}
	}
	h.mu.Lock()
	s := h.snapshotIdentityLocked()
	h.mu.Unlock()
	return s
}

func (w *Writeback) snapshotHandleIdentity(h *bufferingHandle, hintIno uint64, hintPath string) handleIdentitySnap {
	if h == nil {
		var effIno uint64
		var aliases []string
		if w != nil && hintPath != "" {
			effIno = w.fileInoOf(hintPath, hintIno, hintIno != 0)
			aliases = w.inodeAliasPaths(effIno, hintPath)
		}
		return handleIdentitySnap{path: hintPath, ino: effIno, aliasPaths: aliases}
	}
	id := h.snapshotIdentity()
	if id.path == "" {
		id.path = hintPath
	}
	if id.ino == 0 && !id.origin.UnlandedNew && w != nil {
		if id.path != "" && w.inodes != nil {
			if resolved, ok := w.inodes.Ino(id.path); ok && resolved != 0 {
				id.ino = resolved
			}
		}
		if id.ino == 0 && hintIno != 0 && (hintPath == "" || id.path == hintPath) {
			id.ino = hintIno
		}
	}
	if w != nil && id.path != "" {
		if id.origin.UnlandedNew {
			id.aliasPaths = []string{id.path}
		} else {
			id.aliasPaths = w.inodeAliasPaths(id.ino, id.path)
		}
	}
	return id
}

func (sib *bufferingHandle) matchesSiblingIdentityLocked(id handleIdentitySnap) bool {
	if !sib.isLinkedActiveLocked() {
		return false
	}
	if id.ino != 0 && sib.ino != 0 && sib.ino != id.ino {
		return false
	}
	if id.objGen != 0 && sib.objGen != 0 {
		return id.objGen == sib.objGen
	}
	if sib.path != id.path {
		if id.origin.UnlandedNew || sib.isUnlandedNewLocked() {
			return false
		}
		return sib.path != "" && hasPathInSlice(id.aliasPaths, sib.path)
	}
	return !id.hasOrigin || sib.compatibleOriginLocked(id.origin, 0)
}

func (h *bufferingHandle) currentObjGen() uint64 {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	gen := h.objGen
	h.mu.Unlock()
	return gen
}

func (h *bufferingHandle) isUnlandedNewLocked() bool {
	return (h.isNew || (h.lazyBirthGen > 0 && h.baseRev == 0 && h.openResourceID == "")) && !h.landed
}

func (h *bufferingHandle) originProvenanceLocked() staging.OriginProvenance {
	return staging.OriginProvenance{
		ResourceID:        h.openResourceID,
		BornAfterCacheGen: h.bornAfterCacheGen,
		LazyBirthGen:      h.lazyBirthGen,
		HandleBirthSeq:    h.birthSeq,
		UnlandedNew:       h.isUnlandedNewLocked(),
	}
}

func (h *bufferingHandle) originProvenance() staging.OriginProvenance {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.originProvenanceLocked()
}

func isUnstampedOrigin(o staging.OriginProvenance) bool {
	return o.ResourceID == "" && o.LazyBirthGen == 0 && o.HandleBirthSeq == 0 && o.BornAfterCacheGen == 0
}

func compatibleMetaAckOrigin(meta *staging.WriteBackMeta, ackOrigin staging.OriginProvenance) bool {
	if meta == nil || isUnstampedOrigin(ackOrigin) {
		return true
	}
	mo := meta.Origin()
	if isUnstampedOrigin(mo) {
		return true
	}
	if mo.ResourceID != "" && ackOrigin.ResourceID != "" && mo.ResourceID != ackOrigin.ResourceID {
		return false
	}
	if mo.LazyBirthGen != 0 && ackOrigin.LazyBirthGen != 0 && mo.LazyBirthGen != ackOrigin.LazyBirthGen {
		return false
	}
	sameLazy := mo.LazyBirthGen != 0 && ackOrigin.LazyBirthGen != 0 && mo.LazyBirthGen == ackOrigin.LazyBirthGen
	if !sameLazy && ((mo.UnlandedNew && mo.ResourceID == "" && ackOrigin.ResourceID != "") ||
		(ackOrigin.UnlandedNew && ackOrigin.ResourceID == "" && mo.ResourceID != "")) {
		return false
	}
	return true
}

func (h *bufferingHandle) compatibleOriginLocked(o staging.OriginProvenance, entryPutGen uint64) bool {
	if isUnstampedOrigin(o) {
		return true
	}
	if h.openResourceID != "" && o.ResourceID != "" && h.openResourceID != o.ResourceID {
		return false
	}
	if h.lazyBirthGen != 0 && o.LazyBirthGen != 0 && h.lazyBirthGen != o.LazyBirthGen {
		return false
	}
	sameLazyLineage := h.lazyBirthGen != 0 && o.LazyBirthGen != 0 && h.lazyBirthGen == o.LazyBirthGen
	if !sameLazyLineage {
		if (h.openResourceID != "" && o.UnlandedNew && o.ResourceID == "") ||
			(o.ResourceID != "" && h.isUnlandedNewLocked() && h.openResourceID == "") {
			return false
		}
		if h.isUnlandedNewLocked() {
			if o.ResourceID != "" {
				return false
			}
			if h.lazyBirthGen != 0 && o.LazyBirthGen != h.lazyBirthGen {
				return false
			}
		}
	}
	if h.isUnlandedNewLocked() && h.bornAfterCacheGen != 0 && entryPutGen != 0 && entryPutGen <= h.bornAfterCacheGen {
		return false
	}
	if h.bornAfterCacheGen != 0 && entryPutGen != 0 && entryPutGen <= h.bornAfterCacheGen &&
		((h.openResourceID != "" && o.ResourceID == "") || (h.lazyBirthGen != 0 && o.LazyBirthGen == 0)) {
		return false
	}
	return true
}

func (h *bufferingHandle) compatibleCacheMetaLocked(meta *staging.WriteBackMeta) bool {
	if meta == nil {
		return false
	}
	return h.compatibleOriginLocked(meta.Origin(), meta.PutGen())
}

func (h *bufferingHandle) adoptObjectOriginLocked(o staging.OriginProvenance) {
	if !h.compatibleOriginLocked(o, 0) {
		return
	}
	if h.openResourceID == "" && o.ResourceID != "" {
		h.openResourceID = o.ResourceID
	}
	if h.lazyBirthGen == 0 && o.LazyBirthGen != 0 {
		h.lazyBirthGen = o.LazyBirthGen
	}
	if h.bornAfterCacheGen == 0 && o.BornAfterCacheGen != 0 {
		h.bornAfterCacheGen = o.BornAfterCacheGen
	}
}

func (h *bufferingHandle) adoptOriginLocked(o staging.OriginProvenance) {
	if !h.compatibleOriginLocked(o, 0) {
		return
	}
	h.adoptObjectOriginLocked(o)
	if h.birthSeq == 0 && o.HandleBirthSeq != 0 {
		h.birthSeq = o.HandleBirthSeq
	}
}

func (w *Writeback) liveOriginAtPath(path string) staging.OriginProvenance {
	if w == nil || path == "" {
		return staging.OriginProvenance{}
	}
	if h := w.handleFor(path); h != nil {
		h.mu.Lock()
		ok := h.path == path && h.isLinkedActiveLocked()
		o := h.originProvenanceLocked()
		h.mu.Unlock()
		if ok {
			return o
		}
	}
	w.regMu.Lock()
	cands := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		cands = append(cands, h)
	}
	w.regMu.Unlock()
	for _, h := range cands {
		h.mu.Lock()
		ok := h.path == path && h.isLinkedActiveLocked()
		o := h.originProvenanceLocked()
		h.mu.Unlock()
		if ok {
			return o
		}
	}
	return staging.OriginProvenance{}
}

func (w *Writeback) liveUnlandedCreateLineageAtPath(path string) (objGen, lazyBirthGen, bornAfterGen uint64, ok bool) {
	if w == nil || path == "" {
		return 0, 0, 0, false
	}
	w.regMu.Lock()
	cands := make([]*bufferingHandle, 0, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		cands = append(cands, h)
	}
	w.regMu.Unlock()
	for _, h := range cands {
		h.mu.Lock()
		match := h.path == path && h.isLinkedActiveLocked() &&
			h.isUnlandedNewLocked() && h.objGen != 0 && h.lazyBirthGen != 0
		if match {
			objGen = h.objGen
			lazyBirthGen = h.lazyBirthGen
			bornAfterGen = h.bornAfterCacheGen
		}
		h.mu.Unlock()
		if match {
			return objGen, lazyBirthGen, bornAfterGen, true
		}
	}
	return 0, 0, 0, false
}

func (w *Writeback) snapshotPreRenameFollowers(path string, srcStat *client.StatResult) (map[*bufferingHandle]struct{}, map[uint64]struct{}) {
	isDir := srcStat != nil && srcStat.IsDir
	prefix := strings.TrimSuffix(path, "/") + "/"

	w.regMu.Lock()
	handles := make(map[*bufferingHandle]struct{}, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		handles[h] = struct{}{}
	}
	var descendants []*bufferingHandle
	if isDir {
		for p, set := range w.liveByPath {
			if strings.HasPrefix(p, prefix) {
				for h := range set {
					descendants = append(descendants, h)
				}
			}
		}
	}
	w.regMu.Unlock()

	seqs := make(map[uint64]struct{}, len(handles)+len(descendants))
	var srcID string
	if srcStat != nil && !srcStat.IsDir {
		srcID = srcStat.ResourceID
	}
	for h := range handles {
		h.mu.Lock()
		if h.path == path {
			if srcID != "" && h.openResourceID == "" && !h.isUnlandedNewLocked() {
				h.openResourceID = srcID
			}
			if h.birthSeq != 0 {
				seqs[h.birthSeq] = struct{}{}
			}
		}
		h.mu.Unlock()
	}
	for _, h := range descendants {
		h.mu.Lock()
		if strings.HasPrefix(h.path, prefix) && h.birthSeq != 0 {
			seqs[h.birthSeq] = struct{}{}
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

func (s *exactRenameScope) isPreOrigin(origin staging.OriginProvenance) bool {
	if s == nil {
		return true
	}
	if !s.hasFollowerSeq(origin.HandleBirthSeq) {
		return false
	}
	return origin.ResourceID == "" || s.srcID == "" || origin.ResourceID == s.srcID
}

func (s *exactRenameScope) needsDstProbeForOrigin(origin staging.OriginProvenance) bool {
	if s == nil || s.isDir {
		return false
	}
	return !s.isPreOrigin(origin)
}

func (s *exactRenameScope) isProbed() bool {
	if s == nil {
		return true
	}
	s.probeMu.Lock()
	probed := s.probed
	s.probeMu.Unlock()
	return probed
}

func (s *exactRenameScope) matchesTargetSurvived(resID string) bool {
	if s == nil || resID == "" {
		return false
	}
	s.probeMu.Lock()
	dstKnown, dstNlink, dstID := s.dstKnown, s.dstNlink, s.dstID
	s.probeMu.Unlock()
	if dstKnown && dstNlink <= 1 && dstID != "" && resID == dstID {
		return true
	}
	return s.srcID != "" && s.srcNlink <= 1 && resID == s.srcID
}

func (s *exactRenameScope) hasNonPreHandle(w *Writeback, path string) bool {
	if s == nil || s.isDir {
		return false
	}
	w.regMu.Lock()
	defer w.regMu.Unlock()
	for h := range w.liveByPath[path] {
		_, prePtr := s.followers[h]
		h.mu.Lock()
		seq := h.birthSeq
		resID := h.openResourceID
		h.mu.Unlock()
		isPre := (prePtr || s.hasFollowerSeq(seq)) && (resID == "" || s.srcID == "" || resID == s.srcID)
		if !isPre {
			return true
		}
	}
	return false
}

func (s *exactRenameScope) probeDst(ctx context.Context, w *Writeback, srcPath, dstPath string) {
	if s == nil || s.isDir || s.isProbed() || w == nil || w.opts.Client == nil {
		return
	}
	probeCtx := context.WithoutCancel(ctx)
	var (
		dstKnown, dstNotFound       bool
		dstID                       string
		dstNlink                    uint32
		curSrcKnown, curSrcNotFound bool
		curSrcID                    string
		curSrcNlink                 uint32
	)
	dstStat, dstErr := w.opts.Client.StatCtx(probeCtx, w.remotePath(dstPath))
	if dstErr == nil && dstStat != nil && !dstStat.IsDir {
		dstKnown = true
		dstID = dstStat.ResourceID
		dstNlink = dstStat.Nlink
	} else if client.IsNotFound(dstErr) {
		dstNotFound = true
	}
	if !dstKnown || s.srcID == "" || dstID != s.srcID || dstNlink > 1 {
		if curSrc, serr := w.opts.Client.StatCtx(probeCtx, w.remotePath(srcPath)); serr == nil && curSrc != nil && !curSrc.IsDir {
			curSrcKnown = true
			curSrcID = curSrc.ResourceID
			curSrcNlink = curSrc.Nlink
		} else if client.IsNotFound(serr) {
			curSrcNotFound = true
		}
	}
	s.probeMu.Lock()
	if !s.probed {
		s.probed = true
		s.dstKnown = dstKnown
		s.dstID = dstID
		s.dstNlink = dstNlink
		s.dstNotFound = dstNotFound
		s.curSrcKnown = curSrcKnown
		s.curSrcID = curSrcID
		s.curSrcNlink = curSrcNlink
		s.curSrcNotFound = curSrcNotFound
	}
	s.probeMu.Unlock()
}

func (s *exactRenameScope) classifyOrigin(origin staging.OriginProvenance, isPreHandle, unlandedNew bool) exactOriginVerdict {
	if s == nil || s.isDir || isPreHandle {
		return originMoved
	}
	s.probeMu.Lock()
	dstKnown, dstNlink, dstID := s.dstKnown, s.dstNlink, s.dstID
	curSrcKnown, curSrcNlink, curSrcID := s.curSrcKnown, s.curSrcNlink, s.curSrcID
	s.probeMu.Unlock()

	if origin.ResourceID != "" {
		if dstKnown && dstNlink <= 1 && dstID != "" && origin.ResourceID == dstID {
			return originMoved
		}
		if s.srcID != "" && s.srcNlink <= 1 && origin.ResourceID == s.srcID {
			if !curSrcKnown || curSrcID != s.srcID {
				return originMoved
			}
		}
		if dstKnown && dstNlink <= 1 && s.srcID != "" && dstID == s.srcID && origin.ResourceID != dstID {
			return originReplacement
		}
		if curSrcKnown && curSrcNlink <= 1 && curSrcID != "" && origin.ResourceID == curSrcID && origin.ResourceID != s.srcID {
			return originReplacement
		}
		return originUnknown
	}
	if origin.LazyBirthGen > 0 && origin.LazyBirthGen > s.preRenameObjGen {
		if unlandedNew {
			return originReplacement
		}
		if s.srcID != "" && dstKnown && dstNlink <= 1 && dstID == s.srcID {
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
	return s.classifyOrigin(origin, s.isPreOrigin(origin), m.Kind == staging.PendingNew)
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
	ambiguousMode bool,
) bool {
	if w.wbCache == nil {
		return false
	}
	if m, ok := w.wbCache.GetMeta(oldPath); ok && m != nil && scope != nil && scope.needsDstProbeForOrigin(m.Origin()) {
		scope.probeDst(ctx, w, oldPath, newPath)
	}
	if lossOrigin, hasLoss := w.wbCache.ViewLossOrigin(oldPath); hasLoss && scope != nil && scope.needsDstProbeForOrigin(lossOrigin) {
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
	if scope != nil && !scope.isDir && !scope.isProbed() {
		needProbe := false
		if m, ok := w.wbCache.GetMeta(oldPath); ok && m != nil && scope.needsDstProbeForOrigin(m.Origin()) {
			needProbe = true
		} else if lossOrigin, hasLoss := w.wbCache.ViewLossOrigin(oldPath); hasLoss && scope.needsDstProbeForOrigin(lossOrigin) {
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
		isPre := scope == nil || scope.isPreOrigin(lossOrigin)
		if scope == nil || scope.classifyOrigin(lossOrigin, isPre, lossOrigin.UnlandedNew) != originReplacement {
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
