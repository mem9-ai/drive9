package staging

import (
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
)

func cloneRenameIntentRecord(rec renameIntentRecord) renameIntentRecord {
	cp := rec
	if len(rec.DisplacedLosses) > 0 {
		cp.DisplacedLosses = make(map[string]uint64, len(rec.DisplacedLosses))
		for k, v := range rec.DisplacedLosses {
			cp.DisplacedLosses[k] = v
		}
	}
	return cp
}

// ApplyDisplacedLosses materializes any source view-loss markers that were
// displaced at the old pathname during the rename window onto their mapped
// destination paths before Complete retires the intent.
func (ri *RenameIntent) ApplyDisplacedLosses() {
	if ri == nil || ri.cache == nil {
		return
	}
	ri.mu.Lock()
	if len(ri.rec.DisplacedLosses) == 0 {
		ri.mu.Unlock()
		return
	}
	losses := make(map[string]uint64, len(ri.rec.DisplacedLosses))
	for k, v := range ri.rec.DisplacedLosses {
		losses[k] = v
	}
	ri.mu.Unlock()
	c := ri.cache
	paths := make([]string, 0, len(losses))
	for p := range losses {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, dstPath := range paths {
		gen := losses[dstPath]
		pl := c.AcquirePathLock(dstPath)
		c.installPropagatedViewLossPathLocked(dstPath, gen)
		c.ReleasePathLock(dstPath, pl)
	}
}

func (c *WriteBackCache) installPropagatedViewLossPathLocked(dstPath string, gen uint64) bool {
	if gen == ^uint64(0) || gen == 0 {
		marker := ViewLoss{Path: dstPath, Error: "unreadable view loss marker"}
		written := false
		if raw, merr := json.Marshal(&marker); merr == nil {
			written = atomicWrite(c.lostFile(dstPath), raw) == nil
		}
		c.mu.Lock()
		delete(c.lostGens, dstPath)
		delete(c.lostOrigins, dstPath)
		c.markLostUnknownLocked(lostHash(dstPath))
		c.mu.Unlock()
		return written
	}
	c.mu.Lock()
	curGen, hasCur := c.lostGens[dstPath]
	_, hasUnk := c.lostUnknown[lostHash(dstPath)]
	c.mu.Unlock()
	if hasUnk || (hasCur && curGen >= gen) {
		return true
	}
	loss := ViewLoss{Path: dstPath, Generation: gen, Error: os.ErrNotExist.Error()}
	written := false
	if raw, merr := json.Marshal(&loss); merr == nil {
		written = atomicWrite(c.lostFile(dstPath), raw) == nil
	}
	c.mu.Lock()
	if cur, ok := c.lostGens[dstPath]; !ok || cur < gen {
		c.recordViewLossLocked(dstPath, gen)
	}
	c.mu.Unlock()
	return written
}

func isIntentReplacementOrigin(origin OriginProvenance, rec renameIntentRecord, preRenameObjGen uint64) bool {
	if rec.SrcResourceID == "" {
		return false
	}
	if origin.ResourceID != "" {
		return origin.ResourceID != rec.SrcResourceID
	}
	if preRenameObjGen != 0 && origin.LazyBirthGen > preRenameObjGen {
		return true
	}
	return rec.IntentGen != 0 && origin.BornAfterCacheGen >= rec.IntentGen
}

func isIntentMovedOrigin(origin OriginProvenance, ri *RenameIntent) bool {
	if origin.HandleBirthSeq != 0 && ri.followerSeqs != nil {
		if _, ok := ri.followerSeqs[origin.HandleBirthSeq]; ok {
			return true
		}
	}
	return ri.rec.SrcResourceID != "" && origin.ResourceID != "" && origin.ResourceID == ri.rec.SrcResourceID
}

func isIntentReplacementMeta(meta *WriteBackMeta, rec renameIntentRecord) bool {
	if meta == nil || rec.SrcResourceID == "" {
		return false
	}
	if meta.OriginResourceID != "" {
		return meta.OriginResourceID != rec.SrcResourceID
	}
	if rec.IntentGen != 0 && meta.OriginBornAfterCacheGen >= rec.IntentGen {
		return true
	}
	return meta.Kind == PendingNew
}

func (c *WriteBackCache) preserveDisplacedIntentLoss(
	remotePath string,
	diskOK bool,
	diskLoss ViewLoss,
	clearOrigin OriginProvenance,
	hasClearOrigin bool,
) {
	c.mu.Lock()
	if len(c.activeIntents) == 0 {
		c.mu.Unlock()
		return
	}
	memGen, memOK := c.lostGens[remotePath]
	lossOrigin := c.lostOrigins[remotePath]
	_, unkOK := c.lostUnknown[lostHash(remotePath)]
	intents := make([]*RenameIntent, 0, len(c.activeIntents))
	for _, ri := range c.activeIntents {
		intents = append(intents, ri)
	}
	c.mu.Unlock()

	var effGen uint64
	switch {
	case unkOK || (diskOK && diskLoss.Generation == ^uint64(0)):
		effGen = ^uint64(0)
	case memOK && memGen > 0:
		effGen = memGen
	case diskOK && diskLoss.Generation > 0:
		effGen = diskLoss.Generation
	default:
		return
	}
	if lossOrigin == (OriginProvenance{}) && diskOK && (diskLoss.OriginResourceID != "" || diskLoss.OriginBornAfterCacheGen != 0) {
		lossOrigin = OriginProvenance{
			ResourceID:        diskLoss.OriginResourceID,
			BornAfterCacheGen: diskLoss.OriginBornAfterCacheGen,
		}
	}
	for _, ri := range intents {
		ri.mu.Lock()
		if ri.rec.Aborted || ri.rec.CompletedGen != 0 {
			ri.mu.Unlock()
			continue
		}
		dstPath, mapped := mapIntentSrcToDst(remotePath, ri.rec)
		if !mapped {
			ri.mu.Unlock()
			continue
		}
		srcExact := strings.TrimSuffix(ri.rec.SrcPrefix, "/")
		if remotePath == srcExact && isIntentReplacementOrigin(lossOrigin, ri.rec, ri.preRenameObjGen) {
			ri.mu.Unlock()
			continue
		}
		if hasClearOrigin && isIntentMovedOrigin(clearOrigin, ri) {
			ri.mu.Unlock()
			continue
		}
		if ri.rec.DisplacedLosses == nil {
			ri.rec.DisplacedLosses = make(map[string]uint64)
		}
		prev, exists := ri.rec.DisplacedLosses[dstPath]
		if !exists || (prev != ^uint64(0) && (effGen == ^uint64(0) || effGen > prev)) {
			ri.rec.DisplacedLosses[dstPath] = effGen
			if raw, merr := json.Marshal(ri.rec); merr == nil {
				if werr := atomicWrite(ri.filePath, raw); werr != nil {
					_ = persistRawInPlace(ri.filePath, raw)
				}
			}
		}
		ri.mu.Unlock()
	}
}

// FenceAmbiguousRenameEntry fences both oldPath and newPath when an in-window
// cache entry at oldPath has unknown object provenance across a completed
// rename, preserving oldPath's staged bytes as PendingConflict.
func (c *WriteBackCache) FenceAmbiguousRenameEntry(oldPath, newPath string, srcPutGen uint64) {
	if c == nil || oldPath == newPath || srcPutGen == 0 {
		return
	}
	first, second := oldPath, newPath
	if second < first {
		first, second = second, first
	}
	pf := c.AcquirePathLock(first)
	ps := c.AcquirePathLock(second)
	defer c.ReleasePathLock(second, ps)
	defer c.ReleasePathLock(first, pf)
	c.fenceFailedDescendantMove(oldPath, newPath, srcPutGen)
}

// CanExcludeSourceExact reports whether srcPath has no remaining unsynced
// terminal fence, deferred metadata removal, or moved-source metadata entry, so
// RenameIntent.ExcludeSourceExact may safely decouple future replacements at
// srcPath from the rename intent before Complete runs.
func (c *WriteBackCache) CanExcludeSourceExact(srcPath string, isMovedSource func(*WriteBackMeta) bool) bool {
	if c == nil || srcPath == "" {
		return false
	}
	pl := c.AcquirePathLock(srcPath)
	defer c.ReleasePathLock(srcPath, pl)
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, hasFence := c.unsyncedFences[srcPath]; hasFence {
		return false
	}
	if _, hasRm := c.pendingMetaRemovals[srcPath]; hasRm {
		return false
	}
	meta := c.metas[srcPath]
	if meta == nil {
		return true
	}
	if isMovedSource == nil {
		return false
	}
	return !isMovedSource(meta)
}

func (c *WriteBackCache) recoverIntentViewLossesLocked(rec renameIntentRecord, remoteConfirmed bool) bool {
	allPersisted := true
	if len(rec.DisplacedLosses) > 0 {
		dstPaths := make([]string, 0, len(rec.DisplacedLosses))
		for p := range rec.DisplacedLosses {
			dstPaths = append(dstPaths, p)
		}
		sort.Strings(dstPaths)
		for _, dstPath := range dstPaths {
			if !c.persistRecoveredViewLossLocked(dstPath, rec.DisplacedLosses[dstPath]) {
				allPersisted = false
			}
		}
	}
	srcExact := strings.TrimSuffix(rec.SrcPrefix, "/")
	var lostSrcPaths []string
	for p := range c.lostGens {
		if _, ok := mapIntentSrcToDst(p, rec); !ok {
			continue
		}
		if p == srcExact && isIntentReplacementOrigin(c.lostOrigins[p], rec, 0) {
			continue
		}
		lostSrcPaths = append(lostSrcPaths, p)
	}
	sort.Strings(lostSrcPaths)
	for _, oldPath := range lostSrcPaths {
		newPath, _ := mapIntentSrcToDst(oldPath, rec)
		gen := c.lostGens[oldPath]
		if !c.persistRecoveredViewLossLocked(newPath, gen) {
			allPersisted = false
			continue
		}
		if remoteConfirmed || (oldPath == srcExact && isIntentReplacementMeta(c.metas[oldPath], rec)) {
			if err := os.Remove(c.lostFile(oldPath)); err == nil || errors.Is(err, os.ErrNotExist) {
				c.forgetViewLossLocked(oldPath)
			}
		}
	}
	if srcExact != "" && !rec.ExcludeSrcExact {
		if _, unk := c.lostUnknown[lostHash(srcExact)]; unk {
			dstExact := strings.TrimSuffix(rec.DstPrefix, "/")
			if !c.persistRecoveredViewLossLocked(dstExact, ^uint64(0)) {
				allPersisted = false
			}
		}
	}
	return allPersisted
}

func (c *WriteBackCache) persistRecoveredViewLossLocked(dstPath string, gen uint64) bool {
	if gen == ^uint64(0) || gen == 0 {
		marker := ViewLoss{Path: dstPath, Error: "unreadable view loss marker"}
		written := false
		if raw, merr := json.Marshal(&marker); merr == nil {
			written = atomicWrite(c.lostFile(dstPath), raw) == nil
		}
		delete(c.lostGens, dstPath)
		delete(c.lostOrigins, dstPath)
		c.markLostUnknownLocked(lostHash(dstPath))
		return written
	}
	if cur, ok := c.lostGens[dstPath]; ok && cur >= gen {
		return true
	}
	if _, hasUnk := c.lostUnknown[lostHash(dstPath)]; hasUnk {
		return true
	}
	loss := ViewLoss{Path: dstPath, Generation: gen, Error: os.ErrNotExist.Error()}
	written := false
	if raw, merr := json.Marshal(&loss); merr == nil {
		written = atomicWrite(c.lostFile(dstPath), raw) == nil
	}
	c.recordViewLossLocked(dstPath, gen)
	return written
}
