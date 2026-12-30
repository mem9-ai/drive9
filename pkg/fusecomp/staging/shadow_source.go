package staging

// SetShadowStore attaches the shadow store used for payload recovery;
// exported bridge for the writeback extension's commit queue.
func (idx *PendingIndex) SetShadowStore(shadows *ShadowStore) {
	idx.setShadowStore(shadows)
}

// RecoverShadowSource selects the recovery payload for a pending Put.
func (idx *PendingIndex) RecoverShadowSource(path string, putGen uint64, shadows *ShadowStore) ContentGen {
	return idx.recoverShadowSource(path, putGen, shadows)
}

// setShadowStore wires publication before the mount starts serving requests.
func (idx *PendingIndex) setShadowStore(shadows *ShadowStore) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	idx.shadows = shadows
	idx.mu.Unlock()
}

// recoverShadowSource selects a payload for startup recovery or the final
// unmount drain. Ordinary reads never bind arbitrary disk bytes to previously
// published metadata. The metadata CAS prevents binding a successor.
func (idx *PendingIndex) recoverShadowSource(path string, putGen uint64, shadows *ShadowStore) ContentGen {
	if idx == nil || shadows == nil {
		return 0
	}
	meta, ok := idx.GetMeta(path)
	if !ok || meta.PutGen() != putGen || meta.Kind == PendingChmod {
		return 0
	}
	// Both journal replay and .meta-only recovery must reject a short payload.
	// The store checks size and captures the token together; a concurrent
	// mutation invalidates that token for both readers and uploaders.
	generation := shadows.ensureActiveGeneration(path, meta.Size)
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if current := idx.items[path]; current != nil && current.PutGen() == putGen {
		return generation
	}
	return 0
}
