package writeback

import (
	"context"
	"fmt"

	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

// migrateRenamedCacheEntry moves one staged write-cache entry from entry.Path
// to target after a rename moved its handles, rebinding their cache
// generations. It reports whether target should be submitted for upload: a
// target still owned by an open staged handle uploads from that handle, and a
// conflict or unknown-mode entry never uploads.
func (w *Writeback) migrateRenamedCacheEntry(entry *staging.WriteBackMeta, target string, watchGen uint64) bool {
	unlock, _ := w.lockChmodTargetPair(context.Background(), entry.Path, target)
	if unlock == nil {
		unlock = w.lockRenamePaths(entry.Path, target)
	}
	defer unlock()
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

// liveHandlesAt snapshots the handles currently registered at path. The
// result is never nil.
func (w *Writeback) liveHandlesAt(path string) map[*bufferingHandle]struct{} {
	w.regMu.Lock()
	defer w.regMu.Unlock()
	out := make(map[*bufferingHandle]struct{}, len(w.liveByPath[path]))
	for h := range w.liveByPath[path] {
		out[h] = struct{}{}
	}
	return out
}

// movedHandleOwnsCacheGen reports whether a live handle now at newPath staged
// the write-cache generation putGen, i.e. the image left at the old name is
// that moved handle's own write.
func (w *Writeback) movedHandleOwnsCacheGen(newPath string, putGen uint64) bool {
	if putGen == 0 {
		return false
	}
	w.regMu.Lock()
	handles := make([]*bufferingHandle, 0, len(w.liveByPath[newPath]))
	for h := range w.liveByPath[newPath] {
		handles = append(handles, h)
	}
	w.regMu.Unlock()
	for _, h := range handles {
		h.mu.Lock()
		owns := h.path == newPath && !h.unlinked && h.stagedCacheGen == putGen
		h.mu.Unlock()
		if owns {
			return true
		}
	}
	return false
}
