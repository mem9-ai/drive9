package staging

import (
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
	"time"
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

func (c *WriteBackCache) recordUnsyncedLossLocked(remotePath string, gen uint64) {
	if remotePath == "" {
		return
	}
	if gen == 0 {
		gen = ^uint64(0)
	}
	if c.unsyncedLosses == nil {
		c.unsyncedLosses = make(map[string]uint64)
	}
	prev, exists := c.unsyncedLosses[remotePath]
	if !exists || (prev != ^uint64(0) && (gen == ^uint64(0) || gen > prev)) {
		c.unsyncedLosses[remotePath] = gen
	}
}

func (c *WriteBackCache) clearUnsyncedLossAtOrBelowLocked(remotePath string, gen uint64) {
	if c.unsyncedLosses == nil {
		return
	}
	prev, exists := c.unsyncedLosses[remotePath]
	if !exists {
		return
	}
	if gen == ^uint64(0) || (prev != ^uint64(0) && prev <= gen) {
		delete(c.unsyncedLosses, remotePath)
	}
}

func (c *WriteBackCache) installPropagatedViewLossPathLocked(dstPath string, gen uint64) bool {
	if gen == ^uint64(0) || gen == 0 {
		marker := ViewLoss{Path: dstPath, Error: "unreadable view loss marker"}
		written := false
		if raw, merr := json.Marshal(&marker); merr == nil {
			written = atomicWrite(c.lostFile(dstPath), raw) == nil
		}
		if written {
			_ = fsyncDir(c.dir)
		}
		c.mu.Lock()
		delete(c.lostGens, dstPath)
		delete(c.lostOrigins, dstPath)
		delete(c.pendingLossRemovals, dstPath)
		c.markLostUnknownLocked(lostHash(dstPath))
		if written {
			c.clearUnsyncedLossAtOrBelowLocked(dstPath, ^uint64(0))
		} else {
			c.recordUnsyncedLossLocked(dstPath, ^uint64(0))
		}
		c.mu.Unlock()
		return written
	}
	c.mu.Lock()
	curGen, hasCur := c.lostGens[dstPath]
	_, hasUnk := c.lostUnknown[lostHash(dstPath)]
	_, unsynced := c.unsyncedLosses[dstPath]
	_, hadPendingRm := c.pendingLossRemovals[dstPath]
	delete(c.pendingLossRemovals, dstPath)
	c.mu.Unlock()
	if !unsynced && !hadPendingRm && (hasUnk || (hasCur && curGen >= gen)) {
		return true
	}
	writeGen := gen
	if hasCur && curGen > writeGen {
		writeGen = curGen
	}
	loss := ViewLoss{Path: dstPath, Generation: writeGen, Error: os.ErrNotExist.Error()}
	written := false
	if raw, merr := json.Marshal(&loss); merr == nil {
		written = atomicWrite(c.lostFile(dstPath), raw) == nil
	}
	if written {
		_ = fsyncDir(c.dir)
	}
	c.mu.Lock()
	delete(c.pendingLossRemovals, dstPath)
	if cur, ok := c.lostGens[dstPath]; !ok || cur < writeGen {
		c.recordViewLossLocked(dstPath, writeGen)
	}
	if written {
		c.clearUnsyncedLossAtOrBelowLocked(dstPath, writeGen)
	} else {
		c.recordUnsyncedLossLocked(dstPath, writeGen)
	}
	c.mu.Unlock()
	return written
}

func (c *WriteBackCache) flushSingleUnsyncedLossLocked(remotePath string) error {
	c.mu.Lock()
	uGen, pending := c.unsyncedLosses[remotePath]
	if !pending {
		c.mu.Unlock()
		return nil
	}
	liveGen, hasLive := c.lostGens[remotePath]
	origin := c.lostOrigins[remotePath]
	_, hasUnk := c.lostUnknown[lostHash(remotePath)]
	if !hasLive && !hasUnk {
		delete(c.unsyncedLosses, remotePath)
		c.mu.Unlock()
		return nil
	}
	var marker ViewLoss
	effGen := liveGen
	if hasUnk || uGen == ^uint64(0) || liveGen == 0 {
		effGen = ^uint64(0)
		marker = ViewLoss{Path: remotePath, Error: "unreadable view loss marker"}
	} else {
		marker = ViewLoss{
			Path:                    remotePath,
			Generation:              liveGen,
			Error:                   os.ErrNotExist.Error(),
			OriginResourceID:        origin.ResourceID,
			OriginBornAfterCacheGen: origin.BornAfterCacheGen,
			OriginUnlandedNew:       origin.UnlandedNew,
		}
	}
	c.mu.Unlock()

	raw, merr := json.Marshal(&marker)
	if merr != nil {
		return merr
	}
	if werr := atomicWrite(c.lostFile(remotePath), raw); werr != nil {
		return werr
	}
	_ = fsyncDir(c.dir)
	c.mu.Lock()
	c.clearUnsyncedLossAtOrBelowLocked(remotePath, effGen)
	c.mu.Unlock()
	return nil
}

func (c *WriteBackCache) tryFlushUnsyncedLosses(skipPath string) {
	c.mu.Lock()
	if len(c.unsyncedLosses) == 0 {
		c.mu.Unlock()
		return
	}
	paths := make([]string, 0, len(c.unsyncedLosses))
	for p := range c.unsyncedLosses {
		if p != skipPath {
			paths = append(paths, p)
		}
	}
	c.mu.Unlock()
	sort.Strings(paths)
	for _, p := range paths {
		c.mu.Lock()
		pl, ok := c.pathLocks[p]
		if !ok {
			pl = &PathLockEntry{}
			c.pathLocks[p] = pl
		}
		pl.waiters++
		c.mu.Unlock()
		if pl.mu.TryLock() {
			_ = c.flushSingleUnsyncedLossLocked(p)
			pl.mu.Unlock()
		}
		c.mu.Lock()
		pl.waiters--
		if pl.waiters == 0 {
			delete(c.pathLocks, p)
		}
		c.mu.Unlock()
	}
}

func (c *WriteBackCache) flushUnsyncedLosses() error {
	c.mu.Lock()
	if len(c.unsyncedLosses) == 0 {
		c.mu.Unlock()
		return nil
	}
	paths := make([]string, 0, len(c.unsyncedLosses))
	for p := range c.unsyncedLosses {
		paths = append(paths, p)
	}
	c.mu.Unlock()
	sort.Strings(paths)
	var joined error
	for _, p := range paths {
		pl := c.AcquirePathLock(p)
		err := c.flushSingleUnsyncedLossLocked(p)
		c.ReleasePathLock(p, pl)
		if err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

func (c *WriteBackCache) recordPendingLossRemovalLocked(remotePath string, gen uint64) {
	if remotePath == "" {
		return
	}
	if gen == 0 {
		gen = ^uint64(0)
	}
	if c.pendingLossRemovals == nil {
		c.pendingLossRemovals = make(map[string]uint64)
	}
	if prev, ok := c.pendingLossRemovals[remotePath]; !ok || (prev != ^uint64(0) && (gen == ^uint64(0) || gen > prev)) {
		c.pendingLossRemovals[remotePath] = gen
	}
}

func (c *WriteBackCache) flushSinglePendingLossRemovalLocked(remotePath string) error {
	c.mu.Lock()
	rmGen, pending := c.pendingLossRemovals[remotePath]
	if !pending {
		c.mu.Unlock()
		return nil
	}
	liveGen, hasLive := c.lostGens[remotePath]
	_, hasUnk := c.lostUnknown[lostHash(remotePath)]
	if rmGen != ^uint64(0) && ((hasLive && liveGen > rmGen) || hasUnk) {
		delete(c.pendingLossRemovals, remotePath)
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	if rmGen != ^uint64(0) {
		if diskLoss, hasDisk := c.readViewLoss(remotePath); hasDisk && (diskLoss.Generation == ^uint64(0) || diskLoss.Generation > rmGen) {
			c.mu.Lock()
			if curRm, ok := c.pendingLossRemovals[remotePath]; ok && curRm == rmGen {
				delete(c.pendingLossRemovals, remotePath)
			}
			c.mu.Unlock()
			return nil
		}
	}

	err := os.Remove(c.lostFile(remotePath))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	_ = fsyncDir(c.dir)
	c.mu.Lock()
	liveGen, hasLive = c.lostGens[remotePath]
	_, hasUnk = c.lostUnknown[lostHash(remotePath)]
	if (!hasLive || rmGen == ^uint64(0) || liveGen <= rmGen) && (!hasUnk || rmGen == ^uint64(0)) {
		c.forgetViewLossLocked(remotePath)
	} else if curRm, ok := c.pendingLossRemovals[remotePath]; ok && curRm == rmGen {
		delete(c.pendingLossRemovals, remotePath)
	}
	c.mu.Unlock()
	return nil
}

func (c *WriteBackCache) tryFlushPendingLossRemovals(skipPath string) {
	c.mu.Lock()
	if len(c.pendingLossRemovals) == 0 {
		c.mu.Unlock()
		return
	}
	paths := make([]string, 0, len(c.pendingLossRemovals))
	for p := range c.pendingLossRemovals {
		if p != skipPath {
			paths = append(paths, p)
		}
	}
	c.mu.Unlock()
	sort.Strings(paths)
	for _, p := range paths {
		c.mu.Lock()
		pl, ok := c.pathLocks[p]
		if !ok {
			pl = &PathLockEntry{}
			c.pathLocks[p] = pl
		}
		pl.waiters++
		c.mu.Unlock()
		if pl.mu.TryLock() {
			_ = c.flushSinglePendingLossRemovalLocked(p)
			pl.mu.Unlock()
		}
		c.mu.Lock()
		pl.waiters--
		if pl.waiters == 0 {
			delete(c.pathLocks, p)
		}
		c.mu.Unlock()
	}
}

func (c *WriteBackCache) flushPendingLossRemovals() error {
	c.mu.Lock()
	if len(c.pendingLossRemovals) == 0 {
		c.mu.Unlock()
		return nil
	}
	paths := make([]string, 0, len(c.pendingLossRemovals))
	for p := range c.pendingLossRemovals {
		paths = append(paths, p)
	}
	c.mu.Unlock()
	sort.Strings(paths)
	var joined error
	for _, p := range paths {
		pl := c.AcquirePathLock(p)
		err := c.flushSinglePendingLossRemovalLocked(p)
		c.ReleasePathLock(p, pl)
		if err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

func isIntentReplacementOrigin(origin OriginProvenance, rec renameIntentRecord, preRenameObjGen uint64) bool {
	if rec.SrcResourceID == "" {
		return false
	}
	if origin.ResourceID != "" {
		return origin.ResourceID != rec.SrcResourceID
	}
	if !origin.UnlandedNew {
		return false
	}
	if preRenameObjGen != 0 && origin.LazyBirthGen != 0 {
		return origin.LazyBirthGen > preRenameObjGen
	}
	return rec.IntentGen != 0 && origin.BornAfterCacheGen >= rec.IntentGen
}

func sameSelfRecoveryOrigin(lossOrigin, clearOrigin OriginProvenance) bool {
	if lossOrigin.ResourceID != "" && clearOrigin.ResourceID != "" {
		return lossOrigin.ResourceID == clearOrigin.ResourceID
	}
	if lossOrigin.ResourceID != "" || clearOrigin.ResourceID != "" {
		return false
	}
	if lossOrigin.LazyBirthGen != 0 && clearOrigin.LazyBirthGen != 0 {
		return lossOrigin.LazyBirthGen == clearOrigin.LazyBirthGen
	}
	if lossOrigin.HandleBirthSeq != 0 && clearOrigin.HandleBirthSeq != 0 {
		return lossOrigin.HandleBirthSeq == clearOrigin.HandleBirthSeq
	}
	return false
}

func isIntentMovedOrigin(origin OriginProvenance, ri *RenameIntent) bool {
	if ri.rec.SrcResourceID != "" && origin.ResourceID != "" {
		return origin.ResourceID == ri.rec.SrcResourceID
	}
	if origin.HandleBirthSeq != 0 && ri.followerSeqs != nil {
		if _, ok := ri.followerSeqs[origin.HandleBirthSeq]; ok {
			return true
		}
	}
	return false
}

func isIntentReplacementMeta(meta *WriteBackMeta, rec renameIntentRecord) bool {
	if meta == nil || rec.SrcResourceID == "" {
		return false
	}
	if meta.OriginResourceID != "" {
		return meta.OriginResourceID != rec.SrcResourceID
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
	if lossOrigin == (OriginProvenance{}) && diskOK && (diskLoss.OriginResourceID != "" || diskLoss.OriginBornAfterCacheGen != 0 || diskLoss.OriginUnlandedNew) {
		lossOrigin = OriginProvenance{
			ResourceID:        diskLoss.OriginResourceID,
			BornAfterCacheGen: diskLoss.OriginBornAfterCacheGen,
			UnlandedNew:       diskLoss.OriginUnlandedNew,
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
		if hasClearOrigin && (isIntentMovedOrigin(clearOrigin, ri) || sameSelfRecoveryOrigin(lossOrigin, clearOrigin)) {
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

// FenceAmbiguousPath fences remotePath when an in-window handle at that path
// has unknown object provenance, preserving any existing cached payload as
// PendingConflict or installing a durable WitnessOnly conflict marker.
func (c *WriteBackCache) FenceAmbiguousPath(remotePath string, modeUnknown bool) {
	if c == nil || remotePath == "" {
		return
	}
	pl := c.AcquirePathLock(remotePath)
	defer c.ReleasePathLock(remotePath, pl)
	c.fenceAmbiguousEndpointLocked(remotePath, modeUnknown, 0, 0)
}

// FenceAmbiguousRenamePaths fences both oldPath and newPath when an in-window
// handle or cache entry at oldPath has unknown object provenance across a
// completed rename, preserving any existing cached payload as PendingConflict
// and installing a durable WitnessOnly conflict marker on any empty endpoint.
func (c *WriteBackCache) FenceAmbiguousRenamePaths(oldPath, newPath string, modeUnknown bool) {
	if c == nil || oldPath == "" || newPath == "" || oldPath == newPath {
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

	c.mu.Lock()
	var srcSup, srcOrigin uint64
	unk := modeUnknown
	if curSrc := c.metas[oldPath]; curSrc != nil {
		if curSrc.ModeOutcomeUnknown || curSrc.HasLiveMode() {
			unk = true
		}
		srcSup = curSrc.SupersedesPendingGen
		srcOrigin = curSrc.OriginPutGen()
	}
	c.mu.Unlock()

	c.fenceAmbiguousEndpointLocked(oldPath, unk, 0, 0)
	c.fenceAmbiguousEndpointLocked(newPath, unk, srcSup, srcOrigin)
}

func (c *WriteBackCache) fenceAmbiguousEndpointLocked(remotePath string, modeUnknown bool, minSupersedes, originGen uint64) {
	c.mu.Lock()
	if cur, ok := c.metas[remotePath]; ok && cur != nil {
		putGen := cur.PutGen()
		unk := modeUnknown || cur.ModeOutcomeUnknown || cur.HasLiveMode()
		c.mu.Unlock()
		c.fenceCachedEntryIfPutGen(remotePath, putGen, true, unk, minSupersedes)
		return
	}
	now := time.Now()
	wGen := c.nextGen.Add(1)
	if originGen == 0 {
		originGen = wGen
	}
	witness := WriteBackMeta{
		Path:                 remotePath,
		Kind:                 PendingConflict,
		UncontainedFence:     true,
		WitnessOnly:          true,
		ModeOutcomeUnknown:   modeUnknown,
		SupersedesPendingGen: minSupersedes,
		Generation:           wGen,
		PutGeneration:        wGen,
		OriginPutGeneration:  originGen,
		Mtime:                now,
		CreatedAt:            now,
	}
	c.setMetaLocked(remotePath, &witness)
	metaPath := c.MetaFile(remotePath)
	c.mu.Unlock()

	if err := persistTerminalFenceMeta(metaPath, &witness); err != nil {
		c.mu.Lock()
		if latest, ok := c.metas[remotePath]; ok && latest != nil && latest.PutGen() == wGen {
			c.unsyncedFences[remotePath] = wGen
		}
		c.mu.Unlock()
	}
}

// CanExcludeSourceExact reports whether srcPath has no remaining unsynced
// terminal fence, unsynced view loss, deferred metadata removal, or
// moved-source metadata entry, so RenameIntent.ExcludeSourceExact may safely
// decouple future replacements at srcPath from the rename intent before
// Complete runs.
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
	if _, hasLoss := c.unsyncedLosses[srcPath]; hasLoss {
		return false
	}
	if _, hasLossRm := c.pendingLossRemovals[srcPath]; hasLossRm {
		return false
	}
	if _, unk := c.lostUnknown[lostHash(srcPath)]; unk {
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
			} else {
				c.recordPendingLossRemovalLocked(oldPath, gen)
				allPersisted = false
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
		if written {
			_ = fsyncDir(c.dir)
		}
		delete(c.lostGens, dstPath)
		delete(c.lostOrigins, dstPath)
		delete(c.pendingLossRemovals, dstPath)
		c.markLostUnknownLocked(lostHash(dstPath))
		if written {
			c.clearUnsyncedLossAtOrBelowLocked(dstPath, ^uint64(0))
		} else {
			c.recordUnsyncedLossLocked(dstPath, ^uint64(0))
		}
		return written
	}
	_, unsynced := c.unsyncedLosses[dstPath]
	_, hadPendingRm := c.pendingLossRemovals[dstPath]
	delete(c.pendingLossRemovals, dstPath)
	if cur, ok := c.lostGens[dstPath]; ok && cur >= gen && !unsynced && !hadPendingRm {
		return true
	}
	if _, hasUnk := c.lostUnknown[lostHash(dstPath)]; hasUnk && !unsynced && !hadPendingRm {
		return true
	}
	writeGen := gen
	if cur, ok := c.lostGens[dstPath]; ok && cur > writeGen {
		writeGen = cur
	}
	loss := ViewLoss{Path: dstPath, Generation: writeGen, Error: os.ErrNotExist.Error()}
	written := false
	if raw, merr := json.Marshal(&loss); merr == nil {
		written = atomicWrite(c.lostFile(dstPath), raw) == nil
	}
	if written {
		_ = fsyncDir(c.dir)
	}
	delete(c.pendingLossRemovals, dstPath)
	if cur, ok := c.lostGens[dstPath]; !ok || cur < writeGen {
		c.recordViewLossLocked(dstPath, writeGen)
	}
	if written {
		c.clearUnsyncedLossAtOrBelowLocked(dstPath, writeGen)
	} else {
		c.recordUnsyncedLossLocked(dstPath, writeGen)
	}
	return written
}
