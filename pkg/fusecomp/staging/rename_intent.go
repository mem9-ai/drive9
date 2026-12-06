package staging

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

type renameIntentRecord struct {
	ID             uint64 `json:"id"`
	SrcPrefix      string `json:"src_prefix"`
	DstPrefix      string `json:"dst_prefix"`
	SrcResourceID  string `json:"src_resource_id,omitempty"`
	IntentGen      uint64 `json:"intent_gen"`
	CompletedGen   uint64 `json:"completed_gen,omitempty"`
	RecoverySealed bool   `json:"recovery_sealed,omitempty"`
	MetaLoss       bool   `json:"meta_loss,omitempty"`
	Aborted        bool   `json:"aborted,omitempty"`
	// ExcludeSrcExact marks the entry left at the exact source path as an
	// independent replacement's, not the moved object's: completion and
	// recovery ignore it.
	ExcludeSrcExact bool `json:"exclude_src_exact,omitempty"`
	// DisplacedLosses records destination paths -> lost generations when an
	// active source path's view-loss marker was cleared by a replacement Put or
	// Remove before the rename completed (^uint64(0) = unattributable loss).
	DisplacedLosses map[string]uint64 `json:"displaced_losses,omitempty"`
}

// RenameIntent is a durable pre-rename journal marker written before a remote
// directory or regular-file rename runs so a crash or read-only metadata
// failure before cache migration completes is detected fail-closed by the next
// mount.
type RenameIntent struct {
	cache           *WriteBackCache
	filePath        string
	mu              sync.Mutex
	rec             renameIntentRecord
	preRenameObjGen uint64
	followerSeqs    map[uint64]struct{}
	done            sync.Once
}

// BeginRenameIntent durably records an in-flight subtree rename from srcPath to
// dstPath before the remote rename RPC executes.
func (c *WriteBackCache) BeginRenameIntent(srcPath, dstPath string) (*RenameIntent, error) {
	return c.BeginRenameIntentWithSource(srcPath, dstPath, "", 0, nil)
}

// BeginRenameIntentWithSource is BeginRenameIntent carrying the pre-rename
// source object's ResourceID, lazy-birth cutoff, and pre-existing handle birth
// sequences so displaced source view-losses and post-intent replacements at the
// exact source path are attributed across crashes.
func (c *WriteBackCache) BeginRenameIntentWithSource(
	srcPath, dstPath, srcResourceID string,
	preRenameObjGen uint64,
	followerSeqs map[uint64]struct{},
) (*RenameIntent, error) {
	if c == nil {
		return nil, nil
	}
	srcPrefix := strings.TrimSuffix(srcPath, "/") + "/"
	dstPrefix := strings.TrimSuffix(dstPath, "/") + "/"
	if srcPrefix == dstPrefix {
		return nil, nil
	}
	id := c.nextGen.Add(1)
	rec := renameIntentRecord{
		ID:            id,
		SrcPrefix:     srcPrefix,
		DstPrefix:     dstPrefix,
		SrcResourceID: srcResourceID,
		IntentGen:     id,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	filePath := filepath.Join(c.dir, fmt.Sprintf("rename-%016x.intent", id))
	if err := atomicWrite(filePath, raw); err != nil {
		return nil, err
	}
	ri := &RenameIntent{
		cache:           c,
		filePath:        filePath,
		rec:             rec,
		preRenameObjGen: preRenameObjGen,
		followerSeqs:    followerSeqs,
	}
	c.mu.Lock()
	if c.activeIntents == nil {
		c.activeIntents = make(map[uint64]*RenameIntent)
	}
	c.activeIntents[id] = ri
	c.mu.Unlock()
	return ri, nil
}

// ExcludeSourceExact records that no moved-object entry or unsynced fence
// remains at the exact source path. Call it before Complete so a persisted
// record carries it.
func (ri *RenameIntent) ExcludeSourceExact() {
	if ri == nil {
		return
	}
	ri.mu.Lock()
	ri.rec.ExcludeSrcExact = true
	ri.mu.Unlock()
}

// Abort retires the rename intent after the remote rename RPC failed.
func (ri *RenameIntent) Abort() {
	if ri == nil || ri.cache == nil {
		return
	}
	ri.done.Do(func() {
		c := ri.cache
		ri.mu.Lock()
		ri.rec.Aborted = true
		rec := cloneRenameIntentRecord(ri.rec)
		ri.mu.Unlock()
		c.mu.Lock()
		delete(c.activeIntents, rec.ID)
		c.mu.Unlock()
		if err := os.Remove(ri.filePath); err == nil || errors.Is(err, os.ErrNotExist) {
			return
		}
		if raw, merr := json.Marshal(rec); merr == nil {
			_ = persistRawInPlace(ri.filePath, raw)
		}
		c.mu.Lock()
		c.pendingIntentRemovals[ri.filePath] = rec
		c.mu.Unlock()
	})
}

// Complete retires the rename intent once every cached descendant under
// SrcPrefix has migrated and no unpersisted terminal fence remains; otherwise
// the marker stays on disk until FlushUnsyncedFences or restart recovery
// durably fences the affected entries.
func (ri *RenameIntent) Complete() {
	if ri == nil || ri.cache == nil {
		return
	}
	ri.done.Do(func() {
		c := ri.cache
		ri.mu.Lock()
		c.mu.Lock()
		delete(c.activeIntents, ri.rec.ID)
		ri.rec.CompletedGen = c.nextGen.Add(1)
		rec := cloneRenameIntentRecord(ri.rec)
		incomplete := c.hasIncompleteIntentLocked(rec)
		c.mu.Unlock()
		ri.mu.Unlock()
		if !incomplete {
			if err := os.Remove(ri.filePath); err == nil || errors.Is(err, os.ErrNotExist) {
				return
			}
		}
		if raw, merr := json.Marshal(rec); merr == nil {
			_ = persistRawInPlace(ri.filePath, raw)
		}
		c.mu.Lock()
		stillIncomplete := c.hasIncompleteIntentLocked(rec)
		c.mu.Unlock()
		if !stillIncomplete {
			if err := os.Remove(ri.filePath); err == nil || errors.Is(err, os.ErrNotExist) {
				return
			}
		}
		c.mu.Lock()
		c.pendingIntentRemovals[ri.filePath] = rec
		stillIncomplete = c.hasIncompleteIntentLocked(rec)
		c.mu.Unlock()
		if !stillIncomplete {
			c.tryCleanupResolvedIntents()
		}
	})
}

func persistRawInPlace(path string, raw []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	n, werr := f.Write(raw)
	if werr == nil && n != len(raw) {
		werr = io.ErrShortWrite
	}
	serr := f.Sync()
	cerr := f.Close()
	return errors.Join(werr, serr, cerr)
}

func (c *WriteBackCache) buildFencedMetaLocked(
	cur *WriteBackMeta,
	uncontained bool,
	modeUnknown bool,
	minSupersedes uint64,
) WriteBackMeta {
	fenced := cloneWriteBackMeta(cur)
	fenced.PutGeneration = cur.PutGen()
	fenced.Kind = PendingConflict
	fenced.restagedOverConflict = false
	if uncontained {
		fenced.UncontainedFence = true
	}
	if modeUnknown {
		fenced.ModeOutcomeUnknown = true
	}
	if minSupersedes > fenced.SupersedesPendingGen {
		fenced.SupersedesPendingGen = minSupersedes
	}
	fenced.Generation = c.nextGen.Add(1)
	return fenced
}

func (c *WriteBackCache) fenceCachedEntryLocked(
	remotePath string,
	uncontained bool,
	modeUnknown bool,
	minSupersedes uint64,
) bool {
	cur := c.metas[remotePath]
	if cur == nil {
		return true
	}
	fenced := c.buildFencedMetaLocked(cur, uncontained, modeUnknown, minSupersedes)
	c.setMetaLocked(remotePath, &fenced)
	if perr := persistTerminalFenceMeta(c.MetaFile(remotePath), &fenced); perr != nil {
		c.unsyncedFences[remotePath] = fenced.PutGen()
		return false
	}
	return true
}

func (c *WriteBackCache) fenceCachedEntryIfPutGen(
	remotePath string,
	wantPutGen uint64,
	uncontained bool,
	modeUnknown bool,
	minSupersedes uint64,
) {
	c.mu.Lock()
	cur, ok := c.metas[remotePath]
	if !ok || cur == nil || cur.PutGen() != wantPutGen {
		c.mu.Unlock()
		return
	}
	fenced := c.buildFencedMetaLocked(cur, uncontained, modeUnknown, minSupersedes)
	c.setMetaLocked(remotePath, &fenced)
	metaPath := c.MetaFile(remotePath)
	c.mu.Unlock()

	if err := persistTerminalFenceMeta(metaPath, &fenced); err != nil {
		c.mu.Lock()
		if latest, ok := c.metas[remotePath]; ok && latest != nil && latest.PutGen() == fenced.PutGen() {
			c.unsyncedFences[remotePath] = fenced.PutGen()
		}
		c.mu.Unlock()
	}
}

// fenceFailedDescendantMove fences both endpoints in memory (and on disk when
// writable, else in unsyncedFences) when an empty-destination descendant
// cache move fails with a non-ErrNotExist I/O error. The caller holds both
// endpoints' path locks.
func (c *WriteBackCache) fenceFailedDescendantMove(oldPath, newPath string, srcPutGen uint64) {
	c.mu.Lock()
	curSrc, ok := c.metas[oldPath]
	if !ok || curSrc == nil || curSrc.PutGen() != srcPutGen {
		c.mu.Unlock()
		return
	}
	srcUnknown := curSrc.ModeOutcomeUnknown || curSrc.HasLiveMode()
	srcSup := curSrc.SupersedesPendingGen
	srcOrigin := curSrc.OriginPutGen()
	srcMtime := curSrc.Mtime
	srcCreated := curSrc.CreatedAt
	var dstPutGen uint64
	if curDst, hasDst := c.metas[newPath]; hasDst && curDst != nil {
		dstPutGen = curDst.PutGen()
		c.mu.Unlock()
		c.fenceCachedEntryIfPutGen(oldPath, srcPutGen, true, srcUnknown, 0)
		c.fenceCachedEntryIfPutGen(newPath, dstPutGen, true, srcUnknown, srcSup)
		return
	}
	wGen := c.nextGen.Add(1)
	witnessDst := WriteBackMeta{
		Path:                 newPath,
		Kind:                 PendingConflict,
		UncontainedFence:     true,
		WitnessOnly:          true,
		ModeOutcomeUnknown:   srcUnknown,
		SupersedesPendingGen: srcSup,
		Generation:           wGen,
		PutGeneration:        wGen,
		OriginPutGeneration:  srcOrigin,
		Mtime:                srcMtime,
		CreatedAt:            srcCreated,
	}
	c.setMetaLocked(newPath, &witnessDst)
	newMetaPath := c.MetaFile(newPath)
	c.mu.Unlock()

	c.fenceCachedEntryIfPutGen(oldPath, srcPutGen, true, srcUnknown, 0)
	if dstErr := persistTerminalFenceMeta(newMetaPath, &witnessDst); dstErr != nil {
		c.mu.Lock()
		if latestDst, ok := c.metas[newPath]; ok && latestDst != nil && latestDst.PutGen() == wGen {
			c.unsyncedFences[newPath] = wGen
		}
		c.mu.Unlock()
	}
}

func (c *WriteBackCache) flushSinglePendingMetaRemovalLocked(remotePath string) error {
	c.mu.Lock()
	if _, pending := c.pendingMetaRemovals[remotePath]; !pending {
		c.mu.Unlock()
		return nil
	}
	if _, hasMeta := c.metas[remotePath]; hasMeta {
		delete(c.pendingMetaRemovals, remotePath)
		c.mu.Unlock()
		return nil
	}
	metaPath := c.MetaFile(remotePath)
	datPath := c.DatFile(remotePath)
	c.mu.Unlock()

	err := os.Remove(metaPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	_ = os.Remove(datPath)
	c.mu.Lock()
	delete(c.pendingMetaRemovals, remotePath)
	c.mu.Unlock()
	return nil
}

func (c *WriteBackCache) tryFlushPendingMetaRemovals(skipPath string) {
	c.mu.Lock()
	if len(c.pendingMetaRemovals) == 0 {
		c.mu.Unlock()
		return
	}
	paths := make([]string, 0, len(c.pendingMetaRemovals))
	for p := range c.pendingMetaRemovals {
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
			_ = c.flushSinglePendingMetaRemovalLocked(p)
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

func (c *WriteBackCache) flushPendingMetaRemovals() error {
	c.mu.Lock()
	if len(c.pendingMetaRemovals) == 0 {
		c.mu.Unlock()
		return nil
	}
	paths := make([]string, 0, len(c.pendingMetaRemovals))
	for p := range c.pendingMetaRemovals {
		paths = append(paths, p)
	}
	c.mu.Unlock()
	sort.Strings(paths)
	var joined error
	for _, p := range paths {
		pl := c.AcquirePathLock(p)
		err := c.flushSinglePendingMetaRemovalLocked(p)
		c.ReleasePathLock(p, pl)
		if err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

func mapIntentSrcToDst(p string, rec renameIntentRecord) (string, bool) {
	srcExact := strings.TrimSuffix(rec.SrcPrefix, "/")
	if p == srcExact {
		if rec.ExcludeSrcExact {
			return "", false
		}
		return strings.TrimSuffix(rec.DstPrefix, "/"), true
	}
	if strings.HasPrefix(p, rec.SrcPrefix) {
		return rec.DstPrefix + strings.TrimPrefix(p, rec.SrcPrefix), true
	}
	return "", false
}

func mapIntentDstToSrc(p string, rec renameIntentRecord) (string, bool) {
	dstExact := strings.TrimSuffix(rec.DstPrefix, "/")
	if p == dstExact {
		return strings.TrimSuffix(rec.SrcPrefix, "/"), true
	}
	if strings.HasPrefix(p, rec.DstPrefix) {
		return rec.SrcPrefix + strings.TrimPrefix(p, rec.DstPrefix), true
	}
	return "", false
}

// neededAsIntentSource reports whether p, a pre-intent destination incumbent
// of a confirmed rename completed at completedGen, is still the unmigrated
// source of other. Such an entry must be fenced, not pruned, so its payload
// and other's destination witness survive recovery.
func neededAsIntentSource(p string, putGen uint64, other renameIntentRecord, completedGen uint64) bool {
	if _, ok := mapIntentSrcToDst(p, other); !ok {
		return false
	}
	if other.IntentGen > completedGen {
		return false
	}
	return other.CompletedGen == 0 || putGen <= other.CompletedGen
}

func (c *WriteBackCache) hasIncompleteIntentLocked(rec renameIntentRecord) bool {
	if rec.Aborted {
		return false
	}
	srcExact := strings.TrimSuffix(rec.SrcPrefix, "/")
	if rec.ExcludeSrcExact {
		srcExact = ""
	}
	dstExact := strings.TrimSuffix(rec.DstPrefix, "/")
	for p := range c.unsyncedFences {
		if (srcExact != "" && p == srcExact) || p == dstExact || strings.HasPrefix(p, rec.SrcPrefix) || strings.HasPrefix(p, rec.DstPrefix) {
			return true
		}
	}
	for p := range c.unsyncedLosses {
		if (srcExact != "" && p == srcExact) || p == dstExact || strings.HasPrefix(p, rec.SrcPrefix) || strings.HasPrefix(p, rec.DstPrefix) {
			return true
		}
	}
	for dstPath := range rec.DisplacedLosses {
		if _, ok := c.unsyncedLosses[dstPath]; ok {
			return true
		}
	}
	for p := range c.pendingLossRemovals {
		if (srcExact != "" && p == srcExact) || p == dstExact || strings.HasPrefix(p, rec.SrcPrefix) || strings.HasPrefix(p, rec.DstPrefix) {
			return true
		}
	}
	rawSrcExact := strings.TrimSuffix(rec.SrcPrefix, "/")
	for p := range c.lostGens {
		if _, ok := mapIntentSrcToDst(p, rec); !ok {
			continue
		}
		if p == rawSrcExact && isIntentReplacementOrigin(c.lostOrigins[p], rec, 0) {
			continue
		}
		return true
	}
	if srcExact != "" {
		if _, unk := c.lostUnknown[lostHash(srcExact)]; unk {
			return true
		}
	}
	for p := range c.pendingMetaRemovals {
		if (srcExact != "" && p == srcExact) || p == dstExact || strings.HasPrefix(p, rec.SrcPrefix) || strings.HasPrefix(p, rec.DstPrefix) {
			return true
		}
	}
	for p, dstMeta := range c.metas {
		if _, ok := mapIntentDstToSrc(p, rec); !ok || dstMeta == nil {
			continue
		}
		if rec.IntentGen == 0 || dstMeta.PutGen() > rec.IntentGen || dstMeta.IsTerminal() {
			continue
		}
		return true
	}
	for p, srcMeta := range c.metas {
		newPath, ok := mapIntentSrcToDst(p, rec)
		if !ok || srcMeta == nil {
			continue
		}
		if p == strings.TrimSuffix(rec.SrcPrefix, "/") && isIntentReplacementMeta(srcMeta, rec) {
			continue
		}
		if rec.CompletedGen != 0 && srcMeta.PutGen() > rec.CompletedGen {
			continue
		}
		dstMeta := c.metas[newPath]
		if srcMeta.IsTerminal() && dstMeta != nil && dstMeta.IsTerminal() {
			continue
		}
		return true
	}
	return false
}

func (c *WriteBackCache) tryCleanupResolvedIntents() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if len(c.pendingIntentRemovals) == 0 {
		c.mu.Unlock()
		return
	}
	var ready []string
	for path, rec := range c.pendingIntentRemovals {
		if !c.hasIncompleteIntentLocked(rec) {
			ready = append(ready, path)
		}
	}
	c.mu.Unlock()
	if len(ready) == 0 {
		return
	}
	removedAny := false
	for _, path := range ready {
		if err := os.Remove(path); err == nil || errors.Is(err, os.ErrNotExist) {
			removedAny = true
			c.mu.Lock()
			delete(c.pendingIntentRemovals, path)
			c.mu.Unlock()
		}
	}
	if removedAny {
		_ = fsyncDir(c.dir)
	}
}

func (c *WriteBackCache) fenceAllCachedEntriesUnknownLocked() {
	paths := make([]string, 0, len(c.metas))
	for p := range c.metas {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		c.fenceCachedEntryLocked(p, true, true, 0)
	}
}

func (c *WriteBackCache) recoverRenameIntents(entries []os.DirEntry, unreadableOrInvalidMeta, corruptMetaPruned bool) {
	type activeIntent struct {
		path           string
		rec            renameIntentRecord
		hasUnpersisted bool
		keepOnDisk     bool
	}
	var active []activeIntent
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".intent") {
			continue
		}
		intentPath := filepath.Join(c.dir, name)
		raw, err := os.ReadFile(intentPath)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				c.lostAllPaths = true
				c.markLostUnknownLocked(strings.TrimSuffix(name, ".intent"))
				c.fenceAllCachedEntriesUnknownLocked()
			}
			continue
		}
		var rec renameIntentRecord
		if err := json.Unmarshal(raw, &rec); err != nil ||
			(!rec.Aborted && (rec.SrcPrefix == "" || rec.DstPrefix == "" || rec.SrcPrefix == rec.DstPrefix || strings.HasPrefix(rec.DstPrefix, rec.SrcPrefix))) {
			c.lostAllPaths = true
			c.markLostUnknownLocked(strings.TrimSuffix(name, ".intent"))
			c.fenceAllCachedEntriesUnknownLocked()
			continue
		}
		if rec.Aborted {
			if rerr := os.Remove(intentPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				c.pendingIntentRemovals[intentPath] = rec
			}
			continue
		}
		if rec.IntentGen > c.nextGen.Load() {
			c.nextGen.Store(rec.IntentGen)
		}
		if rec.CompletedGen > c.nextGen.Load() {
			c.nextGen.Store(rec.CompletedGen)
		}
		intentMetaLoss := unreadableOrInvalidMeta || rec.MetaLoss
		if corruptMetaPruned && !rec.MetaLoss {
			rec.MetaLoss = true
			if updatedRaw, merr := json.Marshal(rec); merr == nil {
				if werr := atomicWrite(intentPath, updatedRaw); werr != nil {
					_ = persistRawInPlace(intentPath, updatedRaw)
				}
			}
		}
		active = append(active, activeIntent{
			path:           intentPath,
			rec:            rec,
			hasUnpersisted: intentMetaLoss,
			keepOnDisk:     intentMetaLoss,
		})
	}
	if len(active) == 0 {
		return
	}
	sort.Slice(active, func(i, j int) bool {
		if active[i].rec.IntentGen != active[j].rec.IntentGen {
			return active[i].rec.IntentGen < active[j].rec.IntentGen
		}
		if active[i].rec.ID != active[j].rec.ID {
			return active[i].rec.ID < active[j].rec.ID
		}
		return active[i].path < active[j].path
	})
	for _, ai := range active {
		if !ai.keepOnDisk {
			continue
		}
		c.recordLostPrefixLocked(ai.rec.SrcPrefix)
		c.recordLostPrefixLocked(ai.rec.DstPrefix)
		var scopedPaths []string
		for p := range c.metas {
			_, inSrc := mapIntentSrcToDst(p, ai.rec)
			_, inDst := mapIntentDstToSrc(p, ai.rec)
			if inSrc || inDst {
				scopedPaths = append(scopedPaths, p)
			}
		}
		sort.Strings(scopedPaths)
		for _, sp := range scopedPaths {
			c.fenceCachedEntryLocked(sp, true, true, 0)
		}
	}
	effGen := make(map[string]uint64, len(c.metas))
	for p, sm := range c.metas {
		if sm != nil {
			effGen[p] = sm.PutGen()
		}
	}
	for idx := range active {
		if active[idx].keepOnDisk {
			continue
		}
		rec := active[idx].rec
		if rec.IntentGen == 0 {
			continue
		}
		remoteConfirmed := rec.CompletedGen > 0 && !rec.RecoverySealed
		var preDstPaths []string
		for p, dstMeta := range c.metas {
			if _, ok := mapIntentDstToSrc(p, rec); !ok || dstMeta == nil || dstMeta.PutGen() > rec.IntentGen {
				continue
			}
			preDstPaths = append(preDstPaths, p)
		}
		sort.Strings(preDstPaths)
		for _, p := range preDstPaths {
			dstMeta := c.metas[p]
			if dstMeta == nil {
				continue
			}
			neededAsSource := false
			for otherIdx := range active {
				if otherIdx == idx {
					continue
				}
				if neededAsIntentSource(p, dstMeta.PutGen(), active[otherIdx].rec, rec.CompletedGen) {
					neededAsSource = true
					break
				}
			}
			if remoteConfirmed && !neededAsSource && !dstMeta.ModeOutcomeUnknown {
				c.pruneEntryLocked(p, true)
				delete(effGen, p)
				continue
			}
			if !c.fenceCachedEntryLocked(p, true, dstMeta.ModeOutcomeUnknown || dstMeta.HasLiveMode(), 0) {
				active[idx].hasUnpersisted = true
			}
		}
		if !c.recoverIntentViewLossesLocked(rec, remoteConfirmed) {
			active[idx].hasUnpersisted = true
		}
	}
	for pass := 0; pass <= len(active); pass++ {
		progressed := false
		for idx := range active {
			rec := active[idx].rec
			srcExact := strings.TrimSuffix(rec.SrcPrefix, "/")
			var srcPaths []string
			for p, sm := range c.metas {
				if _, ok := mapIntentSrcToDst(p, rec); !ok || sm == nil {
					continue
				}
				if p == srcExact && isIntentReplacementMeta(sm, rec) {
					continue
				}
				eg, ok := effGen[p]
				if !ok {
					eg = sm.PutGen()
				}
				if rec.CompletedGen == 0 || eg <= rec.CompletedGen {
					srcPaths = append(srcPaths, p)
				}
			}
			sort.Strings(srcPaths)
			for _, oldPath := range srcPaths {
				srcMeta := c.metas[oldPath]
				if srcMeta == nil {
					continue
				}
				srcEff, ok := effGen[oldPath]
				if !ok {
					srcEff = srcMeta.PutGen()
				}
				propEff := srcEff
				if rec.CompletedGen == 0 && rec.IntentGen != 0 && rec.IntentGen < propEff {
					propEff = rec.IntentGen
				}
				newPath, _ := mapIntentSrcToDst(oldPath, rec)
				dstMeta := c.metas[newPath]
				wantSrcUnknown := srcMeta.ModeOutcomeUnknown || srcMeta.HasLiveMode()
				srcSup := srcMeta.SupersedesPendingGen
				srcOrigin := srcMeta.OriginPutGen()
				srcMtime := srcMeta.Mtime
				srcCreated := srcMeta.CreatedAt
				srcStateChanged := !srcMeta.IsTerminal() || !srcMeta.UncontainedFence || (wantSrcUnknown && !srcMeta.ModeOutcomeUnknown)
				dstStateChanged := dstMeta == nil
				if dstMeta != nil {
					wantDstUnknown := dstMeta.ModeOutcomeUnknown || wantSrcUnknown
					dstStateChanged = !dstMeta.IsTerminal() || !dstMeta.UncontainedFence ||
						(wantDstUnknown && !dstMeta.ModeOutcomeUnknown) || dstMeta.SupersedesPendingGen < srcSup
				}
				if dstEff, hasDstEff := effGen[newPath]; !hasDstEff || propEff < dstEff {
					effGen[newPath] = propEff
					progressed = true
				}
				needSrc := pass == 0 || srcStateChanged
				needDst := pass == 0 || dstStateChanged
				if srcStateChanged || dstStateChanged {
					progressed = true
				}
				if !needSrc && !needDst {
					continue
				}
				if needSrc && !c.fenceCachedEntryLocked(oldPath, true, wantSrcUnknown, 0) {
					active[idx].hasUnpersisted = true
				}
				if needDst {
					if dstMeta != nil {
						if !c.fenceCachedEntryLocked(newPath, true, wantSrcUnknown, srcSup) {
							active[idx].hasUnpersisted = true
						}
					} else {
						wGen := c.nextGen.Add(1)
						witnessDst := WriteBackMeta{
							Path:                 newPath,
							Kind:                 PendingConflict,
							UncontainedFence:     true,
							WitnessOnly:          true,
							ModeOutcomeUnknown:   wantSrcUnknown,
							SupersedesPendingGen: srcSup,
							Generation:           wGen,
							PutGeneration:        wGen,
							OriginPutGeneration:  srcOrigin,
							Mtime:                srcMtime,
							CreatedAt:            srcCreated,
						}
						c.setMetaLocked(newPath, &witnessDst)
						if perr := persistTerminalFenceMeta(c.MetaFile(newPath), &witnessDst); perr != nil {
							c.unsyncedFences[newPath] = witnessDst.PutGen()
							active[idx].hasUnpersisted = true
						}
					}
				}
			}
		}
		if !progressed {
			break
		}
	}
	removedAny := false
	for _, ai := range active {
		if ai.keepOnDisk {
			continue
		}
		rec := ai.rec
		if !ai.hasUnpersisted && !c.hasIncompleteIntentLocked(rec) {
			if rerr := os.Remove(ai.path); rerr == nil || errors.Is(rerr, os.ErrNotExist) {
				removedAny = true
				continue
			}
		}
		if rec.CompletedGen == 0 {
			rec.CompletedGen = c.nextGen.Add(1)
			rec.RecoverySealed = true
			if raw, merr := json.Marshal(rec); merr == nil {
				_ = persistRawInPlace(ai.path, raw)
			}
		}
		c.pendingIntentRemovals[ai.path] = rec
	}
	if removedAny {
		_ = fsyncDir(c.dir)
	}
}
