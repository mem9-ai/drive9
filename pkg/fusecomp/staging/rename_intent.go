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
	ID           uint64 `json:"id"`
	SrcPrefix    string `json:"src_prefix"`
	DstPrefix    string `json:"dst_prefix"`
	IntentGen    uint64 `json:"intent_gen"`
	CompletedGen uint64 `json:"completed_gen,omitempty"`
	Aborted      bool   `json:"aborted,omitempty"`
}

// RenameIntent is a durable pre-rename journal marker written before a remote
// directory rename runs so a crash or read-only metadata failure before child
// cache migration completes is detected fail-closed by the next mount.
type RenameIntent struct {
	cache    *WriteBackCache
	filePath string
	rec      renameIntentRecord
	done     sync.Once
}

// BeginRenameIntent durably records an in-flight subtree rename from srcPath to
// dstPath before the remote rename RPC executes.
func (c *WriteBackCache) BeginRenameIntent(srcPath, dstPath string) (*RenameIntent, error) {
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
		ID:        id,
		SrcPrefix: srcPrefix,
		DstPrefix: dstPrefix,
		IntentGen: id,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	filePath := filepath.Join(c.dir, fmt.Sprintf("rename-%016x.intent", id))
	if err := atomicWrite(filePath, raw); err != nil {
		return nil, err
	}
	return &RenameIntent{
		cache:    c,
		filePath: filePath,
		rec:      rec,
	}, nil
}

// Abort retires the rename intent after the remote rename RPC failed.
func (ri *RenameIntent) Abort() {
	if ri == nil || ri.cache == nil {
		return
	}
	ri.done.Do(func() {
		ri.rec.Aborted = true
		if err := os.Remove(ri.filePath); err == nil || errors.Is(err, os.ErrNotExist) {
			return
		}
		if raw, merr := json.Marshal(ri.rec); merr == nil {
			_ = persistRawInPlace(ri.filePath, raw)
		}
		ri.cache.mu.Lock()
		ri.cache.pendingIntentRemovals[ri.filePath] = ri.rec
		ri.cache.mu.Unlock()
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
		c.mu.Lock()
		ri.rec.CompletedGen = c.nextGen.Add(1)
		incomplete := c.hasIncompleteIntentLocked(ri.rec)
		if incomplete {
			c.pendingIntentRemovals[ri.filePath] = ri.rec
			c.mu.Unlock()
			if raw, merr := json.Marshal(ri.rec); merr == nil {
				_ = persistRawInPlace(ri.filePath, raw)
			}
			return
		}
		c.mu.Unlock()
		if err := os.Remove(ri.filePath); err == nil || errors.Is(err, os.ErrNotExist) {
			return
		}
		if raw, merr := json.Marshal(ri.rec); merr == nil {
			_ = persistRawInPlace(ri.filePath, raw)
		}
		c.mu.Lock()
		c.pendingIntentRemovals[ri.filePath] = ri.rec
		c.mu.Unlock()
	})
}

func persistRawInPlace(path string, raw []byte) error {
	if err := atomicWrite(path, raw); err == nil {
		return nil
	}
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
	fencedSrc := cloneWriteBackMeta(curSrc)
	fencedSrc.PutGeneration = curSrc.PutGen()
	fencedSrc.Kind = PendingConflict
	fencedSrc.UncontainedFence = true
	fencedSrc.ModeOutcomeUnknown = curSrc.ModeOutcomeUnknown || curSrc.HasLiveMode()
	fencedSrc.Generation = c.nextGen.Add(1)
	c.setMetaLocked(oldPath, &fencedSrc)

	var diskDst WriteBackMeta
	var dstPrevPutGen uint64
	if curDst, hasDst := c.metas[newPath]; hasDst && curDst != nil {
		dstPrevPutGen = curDst.PutGen()
		diskDst = cloneWriteBackMeta(curDst)
		diskDst.PutGeneration = dstPrevPutGen
		diskDst.Kind = PendingConflict
		diskDst.UncontainedFence = true
		diskDst.ModeOutcomeUnknown = curDst.ModeOutcomeUnknown || fencedSrc.ModeOutcomeUnknown
		if fencedSrc.SupersedesPendingGen > diskDst.SupersedesPendingGen {
			diskDst.SupersedesPendingGen = fencedSrc.SupersedesPendingGen
		}
		diskDst.Generation = c.nextGen.Add(1)
		c.setMetaLocked(newPath, &diskDst)
	} else {
		wGen := c.nextGen.Add(1)
		dstPrevPutGen = wGen
		diskDst = WriteBackMeta{
			Path:                 newPath,
			Kind:                 PendingConflict,
			UncontainedFence:     true,
			WitnessOnly:          true,
			ModeOutcomeUnknown:   fencedSrc.ModeOutcomeUnknown,
			SupersedesPendingGen: fencedSrc.SupersedesPendingGen,
			Generation:           wGen,
			PutGeneration:        wGen,
			OriginPutGeneration:  fencedSrc.OriginPutGen(),
			Mtime:                fencedSrc.Mtime,
			CreatedAt:            fencedSrc.CreatedAt,
		}
		c.setMetaLocked(newPath, &diskDst)
	}
	oldMetaPath := c.MetaFile(oldPath)
	newMetaPath := c.MetaFile(newPath)
	c.mu.Unlock()

	srcErr := persistTerminalFenceMeta(oldMetaPath, &fencedSrc)
	dstErr := persistTerminalFenceMeta(newMetaPath, &diskDst)
	if srcErr != nil || dstErr != nil {
		c.mu.Lock()
		if srcErr != nil {
			if latestSrc, ok := c.metas[oldPath]; ok && latestSrc != nil && latestSrc.PutGen() == fencedSrc.PutGen() {
				c.unsyncedFences[oldPath] = fencedSrc.PutGen()
			}
		}
		if dstErr != nil {
			if latestDst, ok := c.metas[newPath]; ok && latestDst != nil && latestDst.PutGen() == dstPrevPutGen {
				c.unsyncedFences[newPath] = diskDst.PutGen()
			}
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

func (c *WriteBackCache) hasIncompleteIntentLocked(rec renameIntentRecord) bool {
	if rec.Aborted {
		return false
	}
	for p := range c.unsyncedFences {
		if strings.HasPrefix(p, rec.SrcPrefix) || strings.HasPrefix(p, rec.DstPrefix) {
			return true
		}
	}
	for p := range c.pendingMetaRemovals {
		if strings.HasPrefix(p, rec.SrcPrefix) {
			return true
		}
	}
	for p, srcMeta := range c.metas {
		if !strings.HasPrefix(p, rec.SrcPrefix) || srcMeta == nil {
			continue
		}
		if rec.CompletedGen != 0 && srcMeta.PutGen() > rec.CompletedGen {
			continue
		}
		newPath := rec.DstPrefix + strings.TrimPrefix(p, rec.SrcPrefix)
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
		cur := c.metas[p]
		if cur == nil {
			continue
		}
		fenced := cloneWriteBackMeta(cur)
		fenced.PutGeneration = cur.PutGen()
		fenced.Kind = PendingConflict
		fenced.UncontainedFence = true
		fenced.ModeOutcomeUnknown = true
		fenced.Generation = c.nextGen.Add(1)
		c.setMetaLocked(p, &fenced)
		if perr := persistTerminalFenceMeta(c.MetaFile(p), &fenced); perr != nil {
			c.unsyncedFences[p] = fenced.PutGen()
		}
	}
}

func (c *WriteBackCache) recoverRenameIntents(entries []os.DirEntry, unreadableOrInvalidMeta bool) {
	type activeIntent struct {
		path           string
		rec            renameIntentRecord
		hasUnpersisted bool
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
				c.markLostUnknownLocked(strings.TrimSuffix(name, ".intent"))
				c.fenceAllCachedEntriesUnknownLocked()
			}
			continue
		}
		var rec renameIntentRecord
		if err := json.Unmarshal(raw, &rec); err != nil ||
			(!rec.Aborted && (rec.SrcPrefix == "" || rec.DstPrefix == "" || rec.SrcPrefix == rec.DstPrefix || strings.HasPrefix(rec.DstPrefix, rec.SrcPrefix))) {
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
		active = append(active, activeIntent{path: intentPath, rec: rec, hasUnpersisted: unreadableOrInvalidMeta})
	}
	if len(active) == 0 {
		return
	}
	if unreadableOrInvalidMeta {
		for _, ai := range active {
			var dstPaths []string
			for p := range c.metas {
				if strings.HasPrefix(p, ai.rec.DstPrefix) {
					dstPaths = append(dstPaths, p)
				}
			}
			sort.Strings(dstPaths)
			for _, dstPath := range dstPaths {
				curDst := c.metas[dstPath]
				if curDst == nil {
					continue
				}
				fencedDst := cloneWriteBackMeta(curDst)
				fencedDst.PutGeneration = curDst.PutGen()
				fencedDst.Kind = PendingConflict
				fencedDst.UncontainedFence = true
				fencedDst.ModeOutcomeUnknown = true
				fencedDst.Generation = c.nextGen.Add(1)
				c.setMetaLocked(dstPath, &fencedDst)
				if perr := persistTerminalFenceMeta(c.MetaFile(dstPath), &fencedDst); perr != nil {
					c.unsyncedFences[dstPath] = fencedDst.PutGen()
				}
			}
		}
	}
	for pass := 0; pass < len(active); pass++ {
		addedWitness := false
		for idx := range active {
			rec := active[idx].rec
			var srcPaths []string
			for p, sm := range c.metas {
				if strings.HasPrefix(p, rec.SrcPrefix) && sm != nil && (rec.CompletedGen == 0 || sm.PutGen() <= rec.CompletedGen) {
					srcPaths = append(srcPaths, p)
				}
			}
			sort.Strings(srcPaths)
			for _, oldPath := range srcPaths {
				srcMeta := c.metas[oldPath]
				if srcMeta == nil {
					continue
				}
				newPath := rec.DstPrefix + strings.TrimPrefix(oldPath, rec.SrcPrefix)
				dstMeta := c.metas[newPath]
				if pass > 0 && dstMeta != nil {
					continue
				}
				fencedSrc := cloneWriteBackMeta(srcMeta)
				fencedSrc.PutGeneration = srcMeta.PutGen()
				fencedSrc.Kind = PendingConflict
				fencedSrc.UncontainedFence = true
				fencedSrc.ModeOutcomeUnknown = srcMeta.ModeOutcomeUnknown || srcMeta.HasLiveMode()
				fencedSrc.Generation = c.nextGen.Add(1)
				c.setMetaLocked(oldPath, &fencedSrc)
				if perr := persistTerminalFenceMeta(c.MetaFile(oldPath), &fencedSrc); perr != nil {
					c.unsyncedFences[oldPath] = fencedSrc.PutGen()
					active[idx].hasUnpersisted = true
				}
				if dstMeta != nil {
					fencedDst := cloneWriteBackMeta(dstMeta)
					fencedDst.PutGeneration = dstMeta.PutGen()
					fencedDst.Kind = PendingConflict
					fencedDst.UncontainedFence = true
					fencedDst.ModeOutcomeUnknown = dstMeta.ModeOutcomeUnknown || srcMeta.ModeOutcomeUnknown || srcMeta.HasLiveMode()
					if srcMeta.SupersedesPendingGen > fencedDst.SupersedesPendingGen {
						fencedDst.SupersedesPendingGen = srcMeta.SupersedesPendingGen
					}
					fencedDst.Generation = c.nextGen.Add(1)
					c.setMetaLocked(newPath, &fencedDst)
					if perr := persistTerminalFenceMeta(c.MetaFile(newPath), &fencedDst); perr != nil {
						c.unsyncedFences[newPath] = fencedDst.PutGen()
						active[idx].hasUnpersisted = true
					}
				} else {
					addedWitness = true
					wGen := c.nextGen.Add(1)
					witnessDst := WriteBackMeta{
						Path:                 newPath,
						Kind:                 PendingConflict,
						UncontainedFence:     true,
						WitnessOnly:          true,
						ModeOutcomeUnknown:   srcMeta.ModeOutcomeUnknown || srcMeta.HasLiveMode(),
						SupersedesPendingGen: srcMeta.SupersedesPendingGen,
						Generation:           wGen,
						PutGeneration:        wGen,
						OriginPutGeneration:  srcMeta.OriginPutGen(),
						Mtime:                srcMeta.Mtime,
						CreatedAt:            srcMeta.CreatedAt,
					}
					c.setMetaLocked(newPath, &witnessDst)
					if perr := persistTerminalFenceMeta(c.MetaFile(newPath), &witnessDst); perr != nil {
						c.unsyncedFences[newPath] = witnessDst.PutGen()
						active[idx].hasUnpersisted = true
					}
				}
			}
		}
		if !addedWitness {
			break
		}
	}
	if unreadableOrInvalidMeta {
		return
	}
	removedAny := false
	for _, ai := range active {
		rec := ai.rec
		if !ai.hasUnpersisted {
			if rerr := os.Remove(ai.path); rerr == nil || errors.Is(rerr, os.ErrNotExist) {
				removedAny = true
				continue
			}
		}
		if rec.CompletedGen == 0 {
			rec.CompletedGen = c.nextGen.Add(1)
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
