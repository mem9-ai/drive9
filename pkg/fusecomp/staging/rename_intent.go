package staging

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

type renameIntentRecord struct {
	ID        uint64 `json:"id"`
	SrcPrefix string `json:"src_prefix"`
	DstPrefix string `json:"dst_prefix"`
	IntentGen uint64 `json:"intent_gen"`
	Aborted   bool   `json:"aborted,omitempty"`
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
		incomplete := c.hasIncompleteIntentLocked(ri.rec)
		if incomplete {
			c.pendingIntentRemovals[ri.filePath] = ri.rec
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
		if err := os.Remove(ri.filePath); err == nil || errors.Is(err, os.ErrNotExist) {
			return
		}
		c.mu.Lock()
		c.pendingIntentRemovals[ri.filePath] = ri.rec
		c.mu.Unlock()
	})
}

func persistRawInPlace(path string, raw []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, werr := f.Write(raw)
	serr := f.Sync()
	cerr := f.Close()
	return errors.Join(werr, serr, cerr)
}

func (c *WriteBackCache) hasIncompleteIntentLocked(rec renameIntentRecord) bool {
	if rec.Aborted {
		return false
	}
	for p := range c.metas {
		if strings.HasPrefix(p, rec.SrcPrefix) {
			return true
		}
	}
	for p := range c.unsyncedFences {
		if strings.HasPrefix(p, rec.SrcPrefix) || strings.HasPrefix(p, rec.DstPrefix) {
			return true
		}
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

func (c *WriteBackCache) recoverRenameIntents(entries []os.DirEntry) {
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".intent") {
			continue
		}
		intentPath := filepath.Join(c.dir, name)
		raw, err := os.ReadFile(intentPath)
		if err != nil {
			continue
		}
		var rec renameIntentRecord
		if err := json.Unmarshal(raw, &rec); err != nil || rec.Aborted || rec.SrcPrefix == "" || rec.DstPrefix == "" {
			if rerr := os.Remove(intentPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				rec.Aborted = true
				c.pendingIntentRemovals[intentPath] = rec
			}
			continue
		}
		if rec.IntentGen > c.nextGen.Load() {
			c.nextGen.Store(rec.IntentGen)
		}
		var srcPaths []string
		for p := range c.metas {
			if strings.HasPrefix(p, rec.SrcPrefix) {
				srcPaths = append(srcPaths, p)
			}
		}
		sort.Strings(srcPaths)
		allPersisted := true
		for _, oldPath := range srcPaths {
			srcMeta := c.metas[oldPath]
			if srcMeta == nil {
				continue
			}
			newPath := rec.DstPrefix + strings.TrimPrefix(oldPath, rec.SrcPrefix)
			dstMeta := c.metas[newPath]
			cleanlySuperseded := dstMeta != nil &&
				dstMeta.PutGen() > srcMeta.PutGen() &&
				!srcMeta.IsTerminal() &&
				!dstMeta.IsTerminal() &&
				(dstMeta.HasPayload() || dstMeta.CacheLineageGen != 0 || srcMeta.Kind == PendingNew || (dstMeta.LandedRev > 0 && dstMeta.LandedRev > srcMeta.BaseRev)) &&
				(dstMeta.HasMode || !srcMeta.HasLiveMode()) &&
				dstMeta.SupersedesPendingGen >= srcMeta.SupersedesPendingGen
			if cleanlySuperseded {
				if rerr := os.Remove(c.MetaFile(oldPath)); rerr == nil || errors.Is(rerr, os.ErrNotExist) {
					_ = os.Remove(c.DatFile(oldPath))
					c.deleteMetaLocked(oldPath)
					c.deleteDataLocked(oldPath)
					continue
				}
				allPersisted = false
			}
			fencedSrc := cloneWriteBackMeta(srcMeta)
			fencedSrc.PutGeneration = srcMeta.PutGen()
			fencedSrc.Kind = PendingConflict
			fencedSrc.MarkedConflict = true
			fencedSrc.UncontainedFence = true
			fencedSrc.ModeOutcomeUnknown = srcMeta.ModeOutcomeUnknown || srcMeta.HasLiveMode()
			fencedSrc.Generation = c.nextGen.Add(1)
			c.setMetaLocked(oldPath, &fencedSrc)
			if perr := persistTerminalFenceMeta(c.MetaFile(oldPath), &fencedSrc); perr != nil {
				c.unsyncedFences[oldPath] = fencedSrc.PutGen()
				allPersisted = false
			}
			if cleanlySuperseded {
				continue
			}
			if dstMeta != nil {
				fencedDst := cloneWriteBackMeta(dstMeta)
				fencedDst.PutGeneration = dstMeta.PutGen()
				fencedDst.Kind = PendingConflict
				fencedDst.MarkedConflict = true
				fencedDst.UncontainedFence = true
				fencedDst.ModeOutcomeUnknown = dstMeta.ModeOutcomeUnknown || srcMeta.ModeOutcomeUnknown || (!dstMeta.HasMode && srcMeta.HasLiveMode())
				if srcMeta.SupersedesPendingGen > fencedDst.SupersedesPendingGen {
					fencedDst.SupersedesPendingGen = srcMeta.SupersedesPendingGen
				}
				fencedDst.Generation = c.nextGen.Add(1)
				c.setMetaLocked(newPath, &fencedDst)
				if perr := persistTerminalFenceMeta(c.MetaFile(newPath), &fencedDst); perr != nil {
					c.unsyncedFences[newPath] = fencedDst.PutGen()
					allPersisted = false
				}
			} else {
				wGen := c.nextGen.Add(1)
				witnessDst := WriteBackMeta{
					Path:                 newPath,
					Kind:                 PendingConflict,
					MarkedConflict:       true,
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
					allPersisted = false
				}
			}
		}
		if allPersisted {
			if rerr := os.Remove(intentPath); rerr == nil || errors.Is(rerr, os.ErrNotExist) {
				_ = fsyncDir(c.dir)
			} else {
				c.pendingIntentRemovals[intentPath] = rec
			}
		} else {
			c.pendingIntentRemovals[intentPath] = rec
		}
	}
}
