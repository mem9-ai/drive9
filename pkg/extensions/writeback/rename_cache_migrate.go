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

// seedOpenResourceIDs stamps srcResourceID on the handles open at path before
// a rename whose opened identity is unknown, so images they stage while the
// rename is in flight are attributed to the moved object.
func (w *Writeback) seedOpenResourceIDs(handles map[*bufferingHandle]struct{}, path, srcResourceID string) {
	if srcResourceID == "" {
		return
	}
	for h := range handles {
		h.mu.Lock()
		if h.path == path && h.openResourceID == "" {
			h.openResourceID = srcResourceID
		}
		h.mu.Unlock()
	}
}

// replacementCacheEntry reports whether an image left at a renamed file's
// exact old name provably belongs to a replacement rather than the moved
// object: its staging writer opened a different object, or, with either
// identity unknown, it is a fresh create although the source existed.
func replacementCacheEntry(m *staging.WriteBackMeta, srcResourceID string) bool {
	if m.OriginResourceID != "" && srcResourceID != "" {
		return m.OriginResourceID != srcResourceID
	}
	return m.Kind == staging.PendingNew
}
