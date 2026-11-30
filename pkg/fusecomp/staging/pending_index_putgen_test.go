package staging

import "testing"

func TestPendingIndexUpdateModePreservesPutGeneration(t *testing.T) {
	dir := t.TempDir()
	idx, err := NewPendingIndex(dir)
	if err != nil {
		t.Fatalf("NewPendingIndex: %v", err)
	}

	putGen1, err := idx.Put("/f7", 32, PendingOverwrite)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if putGen1 == 0 {
		t.Fatal("expected non-zero putGen1")
	}

	m1, ok := idx.GetMeta("/f7")
	if !ok {
		t.Fatal("expected /f7 meta after Put")
	}
	if m1.Generation != putGen1 || m1.PutGen() != putGen1 {
		t.Fatalf("after Put: Generation=%d PutGen=%d, want %d", m1.Generation, m1.PutGen(), putGen1)
	}

	// In-place UpdateMode bumps Generation while preserving PutGeneration.
	if err := idx.UpdateMode("/f7", 0o755); err != nil {
		t.Fatalf("UpdateMode: %v", err)
	}
	m2, ok := idx.GetMeta("/f7")
	if !ok {
		t.Fatal("expected /f7 meta after UpdateMode")
	}
	if m2.Generation <= putGen1 {
		t.Fatalf("expected Generation > %d after UpdateMode, got %d", putGen1, m2.Generation)
	}
	if m2.PutGen() != putGen1 {
		t.Fatalf("PutGen changed across UpdateMode: got %d, want %d", m2.PutGen(), putGen1)
	}
	if m2.Mode != 0o755 || !m2.HasMode {
		t.Fatalf("unexpected mode after UpdateMode: mode=%o hasMode=%v", m2.Mode, m2.HasMode)
	}

	// RemoveIfPutGeneration retires the payload incarnation despite UpdateMode.
	if !idx.RemoveIfPutGeneration("/f7", putGen1) {
		t.Fatal("RemoveIfPutGeneration failed to retire payload after UpdateMode")
	}
	if idx.HasPending("/f7") {
		t.Fatal("expected /f7 to be removed after RemoveIfPutGeneration")
	}

	// A newer Put allocates a new PutGeneration and is NOT retired by old putGen1.
	putGen2, err := idx.Put("/f7", 64, PendingOverwrite)
	if err != nil {
		t.Fatalf("second Put: %v", err)
	}
	if putGen2 <= m2.Generation {
		t.Fatalf("expected putGen2 > %d, got %d", m2.Generation, putGen2)
	}
	if idx.RemoveIfPutGeneration("/f7", putGen1) {
		t.Fatal("stale putGen1 must not remove newer Put")
	}
	if !idx.HasPending("/f7") {
		t.Fatal("expected /f7 to remain pending after stale RemoveIfPutGeneration")
	}
	if !idx.RemoveIfPutGeneration("/f7", putGen2) {
		t.Fatal("current putGen2 must remove newer Put")
	}
	if idx.HasPending("/f7") {
		t.Fatal("expected /f7 to be removed after current RemoveIfPutGeneration")
	}
}

func TestPendingIndexMarkConflictAndCommittedIfPutGenerationAfterUpdateMode(t *testing.T) {
	// 1. MarkConflictIfPutGeneration succeeds after UpdateMode, ignores stale PutGen.
	idx, err := NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatalf("NewPendingIndex: %v", err)
	}

	g1, err := idx.Put("/c", 16, PendingOverwrite)
	if err != nil {
		t.Fatalf("Put /c: %v", err)
	}
	if err := idx.UpdateMode("/c", 0o600); err != nil {
		t.Fatalf("UpdateMode /c: %v", err)
	}

	marked, err := idx.MarkConflictIfPutGeneration("/c", g1)
	if err != nil || !marked {
		t.Fatalf("MarkConflictIfPutGeneration(/c, %d) = (%v, %v), want (true, nil)", g1, marked, err)
	}
	m, ok := idx.GetMeta("/c")
	if !ok || m.Kind != PendingConflict {
		t.Fatalf("expected /c to be PendingConflict, got ok=%v meta=%+v", ok, m)
	}

	g2, err := idx.Put("/c2", 16, PendingOverwrite)
	if err != nil {
		t.Fatalf("Put /c2 #1: %v", err)
	}
	g3, err := idx.Put("/c2", 32, PendingOverwrite)
	if err != nil {
		t.Fatalf("Put /c2 #2: %v", err)
	}
	if g3 <= g2 {
		t.Fatalf("expected g3 (%d) > g2 (%d)", g3, g2)
	}
	marked, err = idx.MarkConflictIfPutGeneration("/c2", g2)
	if err != nil || marked {
		t.Fatalf("stale MarkConflictIfPutGeneration(/c2, %d) = (%v, %v), want (false, nil)", g2, marked, err)
	}
	m2, ok := idx.GetMeta("/c2")
	if !ok || m2.Kind != PendingOverwrite {
		t.Fatalf("expected /c2 to stay PendingOverwrite, got ok=%v meta=%+v", ok, m2)
	}

	// 2. MarkCommittedIfPutGeneration fences the bumped Generation so recovery
	//    eclipses the UpdateMode WAL/disk metadata instead of resurrecting it.
	dir := t.TempDir()
	idxFence, err := NewPendingIndex(dir)
	if err != nil {
		t.Fatalf("NewPendingIndex(fence): %v", err)
	}
	gp, err := idxFence.Put("/fenced", 24, PendingOverwrite)
	if err != nil {
		t.Fatalf("Put /fenced: %v", err)
	}
	if err := idxFence.UpdateMode("/fenced", 0o700); err != nil {
		t.Fatalf("UpdateMode /fenced: %v", err)
	}
	bumped, ok := idxFence.GetMeta("/fenced")
	if !ok || bumped.Generation <= gp {
		t.Fatalf("expected bumped Generation > %d, got ok=%v meta=%+v", gp, ok, bumped)
	}

	fenced, err := idxFence.MarkCommittedIfPutGeneration("/fenced", gp, 0)
	if err != nil || !fenced {
		t.Fatalf("MarkCommittedIfPutGeneration(/fenced, %d) = (%v, %v), want (true, nil)", gp, fenced, err)
	}
	if idxFence.HasPending("/fenced") {
		t.Fatal("expected /fenced removed after MarkCommittedIfPutGeneration")
	}

	// Recover in a fresh index: fence must eclipse bumped.Generation.
	idxRec, err := NewPendingIndex(dir)
	if err != nil {
		t.Fatalf("NewPendingIndex(rec): %v", err)
	}
	if err := idxRec.RecoverFromDisk(); err != nil {
		t.Fatalf("RecoverFromDisk: %v", err)
	}
	if idxRec.HasPending("/fenced") {
		t.Fatal("fenced entry must not resurrect on recovery")
	}
	idxRec.mu.RLock()
	f, hasFence := idxRec.fences["/fenced"]
	idxRec.mu.RUnlock()
	if !hasFence {
		t.Fatal("expected committed fence for /fenced after recovery")
	}
	if f.Generation != bumped.Generation {
		t.Fatalf("fence Generation = %d, want %d", f.Generation, bumped.Generation)
	}
}
