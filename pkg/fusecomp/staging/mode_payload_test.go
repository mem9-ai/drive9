package staging

import "testing"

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
