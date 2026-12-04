package staging

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPendingModeConditionalPayloadAndFailure(t *testing.T) {
	idx, err := NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(idx.Close)
	gen, err := idx.PutWithBaseRevAndMode("/mode", 1, PendingNew, 0, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := idx.UpdateModeIfPutGeneration("/mode", gen, 0o755)
	if err != nil || !applied {
		t.Fatalf("update=%v,%v", applied, err)
	}
	meta, _ := idx.GetMeta("/mode")
	if meta.PutGen() != gen || meta.Mode != 0o755 {
		t.Fatal(meta)
	}
	if _, err := idx.PutWithBaseRevAndMode("/mode", 1, PendingNew, 0, 0o600, true); err != nil {
		t.Fatal(err)
	}
	if applied, err := idx.UpdateModeIfPutGeneration("/mode", gen, 0o777); err != nil || applied {
		t.Fatalf("stale update=%v,%v", applied, err)
	}
	current, _ := idx.GetMeta("/mode")
	if err := idx.MarkConflict("/mode"); err != nil {
		t.Fatal(err)
	}
	if applied, err := idx.UpdateModeIfPutGeneration("/mode", current.PutGen(), 0o777); err != nil || applied {
		t.Fatalf("conflict update=%v,%v", applied, err)
	}
	if applied, err := idx.UpdateModeIfPutGeneration("/missing", gen, 0o777); err != nil || applied {
		t.Fatalf("missing update=%v,%v", applied, err)
	}
}

func TestWriteCacheModeConditionalPayload(t *testing.T) {
	cache, err := NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, PendingNew, 0, 0o644, true); err != nil {
		t.Fatal(err)
	}
	original, _ := cache.GetMeta("/mode")
	applied, err := cache.UpdateModeIfPutGeneration("/mode", original.PutGen(), 0o755)
	if err != nil || !applied {
		t.Fatalf("update=%v,%v", applied, err)
	}
	meta, _ := cache.GetMeta("/mode")
	if meta.PutGen() != original.PutGen() || meta.Mode != 0o755 {
		t.Fatal(meta)
	}
	if err := cache.PutWithBaseRevAndMode("/mode", []byte("y"), 1, PendingNew, 0, 0o600, true); err != nil {
		t.Fatal(err)
	}
	if applied, err := cache.UpdateModeIfPutGeneration("/mode", original.PutGen(), 0o777); err != nil || applied {
		t.Fatalf("stale update=%v,%v", applied, err)
	}
	if applied, err := cache.UpdateModeIfPutGeneration("/missing", original.PutGen(), 0o777); err != nil || applied {
		t.Fatalf("missing update=%v,%v", applied, err)
	}
}

func TestPendingPayloadIdentityAfterModeAndRename(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		t.Run(map[bool]string{false: "rename", true: "prepare"}[prepared], func(t *testing.T) {
			idx, err := NewPendingIndex(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(idx.Close)
			if _, err := idx.PutWithBaseRevAndMode("/a", 1, PendingNew, 0, 0o640, true); err != nil {
				t.Fatal(err)
			}
			if err := idx.UpdateMode("/a", 0o755); err != nil {
				t.Fatal(err)
			}
			if prepared {
				m, err := idx.PrepareRename("/a", "/b")
				if err != nil {
					t.Fatal(err)
				}
				idx.CommitRename("/a", m)
			} else if !idx.RenamePending("/a", "/b") {
				t.Fatal("rename failed")
			}
			m, _ := idx.GetMeta("/b")
			if m.PutGen() != m.Generation {
				t.Fatalf("renamed payload identity=%d, metadata=%d", m.PutGen(), m.Generation)
			}
		})
	}
}

func TestReparentPendingSnapshotAfterModeUpdate(t *testing.T) {
	idx, err := NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(idx.Close)
	gen, err := idx.PutWithBaseRevAndModeAndLineage("/a", 1, PendingNew, 0, 0o640, true, "child", "parent", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.UpdateMode("/a", 0o755); err != nil {
		t.Fatal(err)
	}
	ok, err := idx.ReparentSnapshotIfPutGeneration("/a", gen, "child", "parent", "grandparent")
	if err != nil || !ok {
		t.Fatalf("mode metadata blocked payload reparent: %v/%v", ok, err)
	}
}

func TestRenameIntentRecoveryPreservesSourceAndDestinationPayloads(t *testing.T) {
	dir := t.TempDir()
	cache, err := NewWriteBackCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"/src/f", "SRC"}, {"/dst/f", "DST"}} {
		if err := cache.Put(pair[0], []byte(pair[1]), 3, PendingNew); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cache.BeginRenameIntent("/src", "/dst"); err != nil {
		t.Fatal(err)
	}
	recovered, err := NewWriteBackCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"/src/f", "SRC"}, {"/dst/f", "DST"}} {
		data, err := os.ReadFile(recovered.DatFile(pair[0]))
		meta, ok := recovered.GetMeta(pair[0])
		if err != nil || string(data) != pair[1] || !ok || meta == nil || !meta.IsTerminal() {
			t.Fatalf("recovered %s = %q (err=%v, meta=%+v, ok=%v)", pair[0], data, err, meta, ok)
		}
	}

	if os.Geteuid() != 0 {
		dir2 := t.TempDir()
		c2, err := NewWriteBackCache(dir2)
		if err != nil {
			t.Fatal(err)
		}
		_ = c2.PutWithBaseRevAndMode("/a/f", []byte("OLD"), 3, PendingOverwrite, 1, 0o750, true)
		_, _ = c2.BeginRenameIntent("/a", "/b")
		_ = c2.Put("/b/f", []byte("NEW"), 3, PendingNew)
		intents, err := filepath.Glob(filepath.Join(dir2, "*.intent"))
		if err != nil || len(intents) != 1 {
			t.Fatalf("intents = %v (%v)", intents, err)
		}
		_ = os.Chmod(intents[0], 0o000)
		defer func() { _ = os.Chmod(intents[0], 0o600) }()
		rec2, err := NewWriteBackCache(dir2)
		if err != nil {
			t.Fatal(err)
		}
		mDst, ok := rec2.GetMeta("/b/f")
		if !ok || mDst == nil || !mDst.IsTerminal() || !mDst.ModeOutcomeUnknown || rec2.ViewLossCount() == 0 {
			t.Fatalf("unreadable .intent did not fence /b/f or record view loss: meta=%+v ok=%v losses=%d", mDst, ok, rec2.ViewLossCount())
		}
	}

	// Post-intent SrcPrefix entries (PutGen > IntentGen) are not swept on recovery, and settled terminal pairs retire .intent.
	dir3 := t.TempDir()
	c3, err := NewWriteBackCache(dir3)
	if err != nil {
		t.Fatal(err)
	}
	_ = c3.Put("/s/old", []byte("O"), 1, PendingNew)
	if m, ok := c3.GetMeta("/s/old"); ok && m != nil {
		m.Kind = PendingConflict
		c3.PublishMeta(*m)
	}
	ri3, err := c3.BeginRenameIntent("/s", "/d")
	if err != nil {
		t.Fatal(err)
	}
	_ = c3.Put("/d/old", []byte("N"), 1, PendingNew)
	_ = c3.RenamePendingDescendant("/s/old", "/d/old", 0)
	ri3.Complete()
	_ = c3.Put("/s/later", []byte("LATER"), 5, PendingNew)
	if intents3, _ := filepath.Glob(filepath.Join(dir3, "*.intent")); len(intents3) != 0 {
		t.Fatalf("expected settled terminal conflict pair to clean up .intent, left %v", intents3)
	}
	rec3, err := NewWriteBackCache(dir3)
	if err != nil {
		t.Fatal(err)
	}
	if laterMeta, ok := rec3.GetMeta("/s/later"); !ok || laterMeta == nil || laterMeta.IsTerminal() {
		t.Fatalf("post-intent /s/later falsely fenced on remount: %+v (ok=%v)", laterMeta, ok)
	}

	// RestagedOverConflict distinguishes live restage over conflict from genuine conflict markers.
	idxDir := t.TempDir()
	idx, err := NewPendingIndex(idxDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(idx.Close)
	_, _ = idx.Put("/rc", 1, PendingNew)
	_ = idx.MarkConflict("/rc")
	if m, _ := idx.GetMeta("/rc"); m == nil || m.RestagedOverConflict() {
		t.Fatalf("genuine MarkConflict had RestagedOverConflict=true: %+v", m)
	}
	_, _ = idx.Put("/rc", 2, PendingNew)
	if m, _ := idx.GetMeta("/rc"); m == nil || m.Kind != PendingConflict || !m.RestagedOverConflict() {
		t.Fatalf("replacement Put over PendingConflict missing RestagedOverConflict: %+v", m)
	}

	if os.Geteuid() != 0 {
		dir4 := t.TempDir()
		c4, err := NewWriteBackCache(dir4)
		if err != nil {
			t.Fatal(err)
		}
		_ = c4.Put("/m1/f", []byte("OLD"), 3, PendingNew)
		ri4, err := c4.BeginRenameIntent("/m1", "/m2")
		if err != nil {
			t.Fatal(err)
		}
		_ = c4.Put("/m2/f", []byte("NEW"), 3, PendingNew)
		_ = os.Chmod(dir4, 0o555)
		_ = c4.RenamePendingDescendant("/m1/f", "/m2/f", 0)
		ri4.Complete()
		_ = os.Chmod(dir4, 0o755)
		for _, pm := range c4.ListPendingMetas() {
			if pm.Path == "/m1/f" {
				t.Fatalf("ListPendingMetas resurrected unlinked source /m1/f: %+v", pm)
			}
		}
		if err := c4.FlushUnsyncedFences(); err != nil {
			t.Fatalf("FlushUnsyncedFences: %v", err)
		}
		if intents4, _ := filepath.Glob(filepath.Join(dir4, "*.intent")); len(intents4) != 0 {
			t.Fatalf("expected .intent cleaned up after pendingMetaRemovals flushed, left %v", intents4)
		}

		// In-flight source restage after BeginRenameIntent (PutGen > IntentGen, CompletedGen == 0) AND unreadable source .meta across FlushUnsyncedFences + second remount.
		dir5 := t.TempDir()
		c5, err := NewWriteBackCache(dir5)
		if err != nil {
			t.Fatal(err)
		}
		_ = c5.PutWithBaseRevAndMode("/u1/f", []byte("OLD"), 3, PendingOverwrite, 1, 0o750, true)
		_, _ = c5.BeginRenameIntent("/u1", "/u2")
		_ = c5.PutWithBaseRevAndMode("/u1/f", []byte("RESTAGED"), 8, PendingOverwrite, 1, 0o750, true)
		_ = c5.Put("/u2/f", []byte("NEW"), 3, PendingNew)
		_ = os.Chmod(c5.MetaFile("/u1/f"), 0o000)
		rec5a, err := NewWriteBackCache(dir5)
		if err != nil {
			_ = os.Chmod(c5.MetaFile("/u1/f"), 0o600)
			t.Fatal(err)
		}
		_ = rec5a.FlushUnsyncedFences()
		_ = os.Chmod(c5.MetaFile("/u1/f"), 0o600)
		rec5b, err := NewWriteBackCache(dir5)
		if err != nil {
			t.Fatal(err)
		}
		src5, okSrc := rec5b.GetMeta("/u1/f")
		dst5, okDst := rec5b.GetMeta("/u2/f")
		srcBytes, sErr := os.ReadFile(rec5b.DatFile("/u1/f"))
		dstBytes, dErr := os.ReadFile(rec5b.DatFile("/u2/f"))
		if !okSrc || src5 == nil || !src5.IsTerminal() || !okDst || dst5 == nil || !dst5.IsTerminal() || !dst5.ModeOutcomeUnknown ||
			sErr != nil || string(srcBytes) != "RESTAGED" || dErr != nil || string(dstBytes) != "NEW" {
			t.Fatalf("in-flight restage + unreadable source meta recovery failed: src=%+v (%q,%v) dst=%+v (%q,%v)", src5, srcBytes, sErr, dst5, dstBytes, dErr)
		}
	}
}
