package staging

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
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

func TestRenameIntentChainedAndConcurrentCleanup(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		for _, completedBC := range []bool{false, true} {
			dir := t.TempDir()
			c, err := NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.PutWithBaseRevAndMode("/a/f", []byte("OLD"), 3, PendingOverwrite, 1, 0o750, true); err != nil {
				t.Fatal(err)
			}
			var riBC *RenameIntent
			if reverse {
				riBC, err = c.BeginRenameIntent("/b", "/c")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.BeginRenameIntent("/a", "/b"); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := c.BeginRenameIntent("/a", "/b"); err != nil {
					t.Fatal(err)
				}
				riBC, err = c.BeginRenameIntent("/b", "/c")
				if err != nil {
					t.Fatal(err)
				}
			}
			var savedBC []byte
			if completedBC && os.Geteuid() != 0 {
				if err := os.Chmod(dir, 0o555); err != nil {
					t.Fatal(err)
				}
				riBC.Complete()
				var rerr error
				savedBC, rerr = os.ReadFile(riBC.filePath)
				if rerr != nil {
					_ = os.Chmod(dir, 0o755)
					t.Fatal(rerr)
				}
				if err := os.Chmod(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := c.Put("/b/later", []byte("LATER"), 5, PendingNew); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Put("/c/f", []byte("NEW"), 3, PendingNew); err != nil {
				t.Fatal(err)
			}
			if len(savedBC) > 0 {
				if err := os.WriteFile(riBC.filePath, savedBC, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if intentsBefore, _ := filepath.Glob(filepath.Join(dir, "*.intent")); len(intentsBefore) != 2 {
				t.Fatalf("expected 2 active .intent files before recovery, got %v", intentsBefore)
			}
			rec, err := NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range []string{"/a/f", "/b/f", "/c/f"} {
				m, ok := rec.GetMeta(p)
				if !ok || m == nil || !m.IsTerminal() || !m.UncontainedFence || !m.ModeOutcomeUnknown {
					t.Fatalf("reverse=%v completedBC=%v left %s unprotected: %+v", reverse, completedBC, p, m)
				}
			}
			aBytes, aErr := os.ReadFile(rec.DatFile("/a/f"))
			cBytes, cErr := os.ReadFile(rec.DatFile("/c/f"))
			if aErr != nil || string(aBytes) != "OLD" || cErr != nil || string(cBytes) != "NEW" {
				t.Fatalf("payloads lost: a=(%q,%v) c=(%q,%v)", aBytes, aErr, cBytes, cErr)
			}
			if completedBC && os.Geteuid() != 0 {
				if later, ok := rec.GetMeta("/b/later"); !ok || later == nil || later.IsTerminal() {
					t.Fatalf("post-Complete /b/later falsely fenced: %+v", later)
				}
			}
			if intents, _ := filepath.Glob(filepath.Join(dir, "*.intent")); len(intents) != 0 {
				t.Fatalf("expected chained .intent files cleaned up, left %v", intents)
			}
		}
	}

	if err := persistRawInPlace(filepath.Join(t.TempDir(), "missing.intent"), []byte("{}")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("persistRawInPlace on missing file = %v, want os.ErrNotExist", err)
	}
	if os.Geteuid() != 0 {
		for i := 0; i < 32; i++ {
			dir := t.TempDir()
			c, err := NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.PutWithBaseRevAndMode("/r1/f", []byte("V"), 1, PendingOverwrite, 1, 0o755, true); err != nil {
				t.Fatal(err)
			}
			ri, err := c.BeginRenameIntent("/r1", "/r2")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(dir, 0o555); err != nil {
				t.Fatal(err)
			}
			_ = c.RenamePendingDescendant("/r1/f", "/r2/f", 0)
			if err := os.Chmod(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				ri.Complete()
			}()
			go func() {
				defer wg.Done()
				_ = c.FlushUnsyncedFences()
			}()
			wg.Wait()
			if err := c.FlushUnsyncedFences(); err != nil {
				t.Fatal(err)
			}
			if intents, _ := filepath.Glob(filepath.Join(dir, "*.intent")); len(intents) != 0 {
				t.Fatalf("iter %d: resurrected or leaked .intent: %v", i, intents)
			}
		}

		// Corrupt .meta + empty-destination .intent fails ViewLoss/HasUnattributableLoss/ViewLossCount across remounts,
		// including when .intent is temporarily unreadable (0000) or unwritable (0400 under 0555 dir) on the first mount.
		for _, modeCase := range []string{"readable", "unreadable-intent", "readonly-dir-and-intent"} {
			dirCorrupt := t.TempDir()
			cCorrupt, err := NewWriteBackCache(dirCorrupt)
			if err != nil {
				t.Fatal(err)
			}
			if err := cCorrupt.PutWithBaseRevAndMode("/cs/f", []byte("OLD"), 3, PendingOverwrite, 1, 0o750, true); err != nil {
				t.Fatal(err)
			}
			riC, err := cCorrupt.BeginRenameIntent("/cs", "/cd")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cCorrupt.MetaFile("/cs/f"), []byte("{corrupt"), 0o600); err != nil {
				t.Fatal(err)
			}
			switch modeCase {
			case "unreadable-intent":
				_ = os.Chmod(riC.filePath, 0o000)
			case "readonly-dir-and-intent":
				_ = os.Chmod(riC.filePath, 0o400)
				_ = os.Chmod(dirCorrupt, 0o555)
			}
			t.Cleanup(func() {
				_ = os.Chmod(dirCorrupt, 0o755)
				_ = os.Chmod(riC.filePath, 0o600)
			})
			recC1, err := NewWriteBackCache(dirCorrupt)
			if err != nil {
				t.Fatal(err)
			}
			if recC1.ViewLoss("/cd/f") == nil || !recC1.HasUnattributableLoss("/cd/f") || recC1.ViewLossCount() == 0 {
				t.Fatalf("%s round 1: corrupt .meta empty-dst barriers failed open: loss=%v unattr=%v count=%d",
					modeCase, recC1.ViewLoss("/cd/f"), recC1.HasUnattributableLoss("/cd/f"), recC1.ViewLossCount())
			}
			_ = recC1.ListPendingMetas()
			_ = recC1.ListPending()
			_ = os.Chmod(dirCorrupt, 0o755)
			_ = os.Chmod(riC.filePath, 0o600)
			recC2, err := NewWriteBackCache(dirCorrupt)
			if err != nil {
				t.Fatal(err)
			}
			if recC2.ViewLoss("/cd/f") == nil || !recC2.HasUnattributableLoss("/cd/f") || recC2.ViewLossCount() == 0 {
				t.Fatalf("%s round 2: corrupt .meta empty-dst barriers forgot loss: loss=%v unattr=%v count=%d",
					modeCase, recC2.ViewLoss("/cd/f"), recC2.HasUnattributableLoss("/cd/f"), recC2.ViewLossCount())
			}
			if intents, _ := filepath.Glob(filepath.Join(dirCorrupt, "*.intent")); len(intents) != 1 {
				t.Fatalf("%s round 2: expected .intent retained after corrupt .meta, got %v", modeCase, intents)
			}
		}

		// Unreadable .intent fails ViewLoss/HasUnattributableLoss on arbitrary empty destination paths.
		dirUnreadableIntent := t.TempDir()
		cUI, err := NewWriteBackCache(dirUnreadableIntent)
		if err != nil {
			t.Fatal(err)
		}
		riUI, err := cUI.BeginRenameIntent("/uis", "/uid")
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Chmod(riUI.filePath, 0o000)
		t.Cleanup(func() { _ = os.Chmod(riUI.filePath, 0o600) })
		recUI, err := NewWriteBackCache(dirUnreadableIntent)
		if err != nil {
			t.Fatal(err)
		}
		if recUI.ViewLoss("/uid/empty") == nil || !recUI.HasUnattributableLoss("/uid/empty") || recUI.ViewLossCount() == 0 {
			t.Fatalf("unreadable .intent empty-dst barrier failed open: loss=%v unattr=%v count=%d",
				recUI.ViewLoss("/uid/empty"), recUI.HasUnattributableLoss("/uid/empty"), recUI.ViewLossCount())
		}

		// pendingMetaRemovals under 0555 RemoveIfPutGeneration (DstPrefix) + concurrent Put vs ListPendingMetas after 0755 recovery.
		dirRm := t.TempDir()
		cRm, err := NewWriteBackCache(dirRm)
		if err != nil {
			t.Fatal(err)
		}
		if err := cRm.Put("/rmd/inc", []byte("INC"), 3, PendingNew); err != nil {
			t.Fatal(err)
		}
		incMeta, _ := cRm.GetMeta("/rmd/inc")
		riRm, err := cRm.BeginRenameIntent("/rms", "/rmd")
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Chmod(dirRm, 0o555)
		if !cRm.RemoveIfPutGeneration("/rmd/inc", incMeta.PutGen()) {
			_ = os.Chmod(dirRm, 0o755)
			t.Fatal("RemoveIfPutGeneration returned false")
		}
		riRm.Complete()
		if intents, _ := filepath.Glob(filepath.Join(dirRm, "*.intent")); len(intents) != 1 {
			_ = os.Chmod(dirRm, 0o755)
			t.Fatalf("expected DstPrefix pendingMetaRemovals to retain .intent, got %v", intents)
		}
		_ = os.Chmod(dirRm, 0o755)
		var wgRm sync.WaitGroup
		wgRm.Add(2)
		go func() {
			defer wgRm.Done()
			for i := 0; i < 16; i++ {
				_ = cRm.Put("/rmd/inc", []byte("FRESH"), 5, PendingNew)
			}
		}()
		go func() {
			defer wgRm.Done()
			for i := 0; i < 16; i++ {
				_ = cRm.ListPendingMetas()
				_ = cRm.ListPending()
			}
		}()
		wgRm.Wait()
		if data, rerr := os.ReadFile(cRm.DatFile("/rmd/inc")); rerr != nil || string(data) != "FRESH" {
			t.Fatalf("concurrent ListPendingMetas/ListPending deleted live Put payload: (%q,%v)", data, rerr)
		}
		if err := cRm.FlushUnsyncedFences(); err != nil {
			t.Fatal(err)
		}
		if intents, _ := filepath.Glob(filepath.Join(dirRm, "*.intent")); len(intents) != 0 {
			t.Fatalf("expected .intent cleaned up after DstPrefix replacement, got %v", intents)
		}
	}

	// PendingIndex PublishDestination clears restagedOverConflict and persists PendingConflict.
	pidx, err := NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pidx.Close)
	_, _ = pidx.Put("/pc-src", 1, PendingConflict)
	restagedGen, _ := pidx.Put("/pc-src", 2, PendingOverwrite)
	if m, ok := pidx.GetMeta("/pc-src"); !ok || !m.RestagedOverConflict() {
		t.Fatalf("expected RestagedOverConflict on restaged source, got %+v", m)
	}
	tr, _, err := pidx.BeginConflictTransfer("/pc-src", "/pc-dst", restagedGen, 0, nil)
	if err != nil || tr == nil {
		t.Fatalf("BeginConflictTransfer: %v, %v", tr, err)
	}
	if err := tr.PublishDestination(); err != nil {
		t.Fatalf("PublishDestination: %v", err)
	}
	if dstM, ok := pidx.GetMeta("/pc-dst"); !ok || dstM.Kind != PendingConflict || dstM.RestagedOverConflict() {
		t.Fatalf("PublishDestination left unexpected meta: %+v (ok=%v)", dstM, ok)
	}
}

func TestPreIntentDstIncumbentRecoveryAndKeepNewerDstRace(t *testing.T) {
	t.Run("permission-faults", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permission faults")
		}
		// 1. Uncompleted intent (CompletedGen == 0) fences pre-intent destination
		// incumbent without a matching source .meta and preserves its .dat across
		// RecoverySealed remounts.
		dir1 := t.TempDir()
		c1, err := NewWriteBackCache(dir1)
		if err != nil {
			t.Fatal(err)
		}
		if err := c1.PutWithBaseRevAndMode("/dst-only/inc", []byte("OLD_DST"), 7, PendingOverwrite, 1, 0o750, true); err != nil {
			t.Fatal(err)
		}
		if _, err := c1.BeginRenameIntent("/empty-src", "/dst-only"); err != nil {
			t.Fatal(err)
		}
		metaFile1 := c1.MetaFile("/dst-only/inc")
		_ = os.Chmod(metaFile1, 0o400)
		_ = os.Chmod(dir1, 0o555)
		r1a, err := NewWriteBackCache(dir1)
		if err != nil {
			_ = os.Chmod(dir1, 0o755)
			_ = os.Chmod(metaFile1, 0o600)
			t.Fatal(err)
		}
		m1a, ok := r1a.GetMeta("/dst-only/inc")
		if !ok || m1a.Kind != PendingConflict || !m1a.ModeOutcomeUnknown || !m1a.UncontainedFence {
			_ = os.Chmod(dir1, 0o755)
			_ = os.Chmod(metaFile1, 0o600)
			t.Fatalf("expected uncompleted pre-intent destination fenced on remount 1, got %+v (ok=%v)", m1a, ok)
		}
		_ = os.Chmod(dir1, 0o755)
		_ = os.Chmod(metaFile1, 0o600)
		r1b, err := NewWriteBackCache(dir1)
		if err != nil {
			t.Fatal(err)
		}
		m1b, ok := r1b.GetMeta("/dst-only/inc")
		if !ok || m1b.Kind != PendingConflict || !m1b.ModeOutcomeUnknown || m1b.WitnessOnly {
			t.Fatalf("expected RecoverySealed remount 2 to keep destination fenced with payload, got %+v (ok=%v)", m1b, ok)
		}
		if gotDat, rerr := os.ReadFile(r1b.DatFile("/dst-only/inc")); rerr != nil || string(gotDat) != "OLD_DST" {
			t.Fatalf("expected destination .dat preserved across RecoverySealed remount, got (%q,%v)", gotDat, rerr)
		}
		if intents, _ := filepath.Glob(filepath.Join(dir1, "*.intent")); len(intents) != 0 {
			t.Fatalf("expected .intent cleaned up after fence persisted on remount 2, got %v", intents)
		}

		// 2. Completed intent (CompletedGen > 0) prunes dead non-unknown pre-intent
		// destination incumbent without poisoning clean destination, retaining .intent
		// while cache dir stays 0555.
		dir2 := t.TempDir()
		c2, err := NewWriteBackCache(dir2)
		if err != nil {
			t.Fatal(err)
		}
		if err := c2.Put("/dst-done/inc", []byte("DEAD_INC"), 8, PendingNew); err != nil {
			t.Fatal(err)
		}
		incM2, _ := c2.GetMeta("/dst-done/inc")
		ri2, err := c2.BeginRenameIntent("/clean-src", "/dst-done")
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Chmod(dir2, 0o555)
		if !c2.RemoveIfPutGeneration("/dst-done/inc", incM2.PutGen()) {
			_ = os.Chmod(dir2, 0o755)
			t.Fatal("RemoveIfPutGeneration returned false")
		}
		ri2.Complete()
		r2a, err := NewWriteBackCache(dir2)
		if err != nil {
			_ = os.Chmod(dir2, 0o755)
			t.Fatal(err)
		}
		if m2a, still := r2a.GetMeta("/dst-done/inc"); still {
			_ = os.Chmod(dir2, 0o755)
			t.Fatalf("dead pre-intent incumbent resurrected in memory on 0555 remount: %+v", m2a)
		}
		if intents, _ := filepath.Glob(filepath.Join(dir2, "*.intent")); len(intents) != 1 {
			_ = os.Chmod(dir2, 0o755)
			t.Fatalf("expected .intent retained while 0555 blocks dead incumbent unlink, got %v", intents)
		}
		_ = os.Chmod(dir2, 0o755)
		r2b, err := NewWriteBackCache(dir2)
		if err != nil {
			t.Fatal(err)
		}
		if m2b, still := r2b.GetMeta("/dst-done/inc"); still {
			t.Fatalf("clean destination poisoned or dead incumbent left on writable remount: %+v", m2b)
		}
		if intents, _ := filepath.Glob(filepath.Join(dir2, "*.intent")); len(intents) != 0 {
			t.Fatalf("expected .intent unlinked after writable remount pruned dead incumbent, got %v", intents)
		}
	})

	// 3. keepNewerDst pre-arms pendingMetaRemovals before dropping c.mu so
	// concurrent ListPendingMetas / ListPending never resurrects oldPath.
	dir3 := t.TempDir()
	c3, err := NewWriteBackCache(dir3)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12; i++ {
		if err := c3.Put("/keep-old", []byte("OLD"), 3, PendingNew); err != nil {
			t.Fatal(err)
		}
		wGen, endW := c3.BeginRenameWatch()
		if err := c3.Put("/keep-new", []byte("NEW"), 3, PendingNew); err != nil {
			endW()
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = c3.RenamePendingDescendant("/keep-old", "/keep-new", wGen)
		}()
		go func() {
			defer wg.Done()
			_ = c3.ListPendingMetas()
			_ = c3.ListPending()
		}()
		wg.Wait()
		endW()
		if oldM, resurrected := c3.GetMeta("/keep-old"); resurrected {
			t.Fatalf("iter %d: keepNewerDst resurrected /keep-old: %+v", i, oldM)
		}
	}
}
