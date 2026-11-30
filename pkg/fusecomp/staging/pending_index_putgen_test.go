package staging

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPendingIndexUpdateModePreservesPutGeneration(t *testing.T) {
	dir := t.TempDir()
	idx, err := NewPendingIndex(dir)
	require.NoError(t, err)

	putGen1, err := idx.Put("/f7", 32, PendingOverwrite)
	require.NoError(t, err)
	require.NotZero(t, putGen1)

	m1, ok := idx.GetMeta("/f7")
	require.True(t, ok)
	require.Equal(t, putGen1, m1.Generation)
	require.Equal(t, putGen1, m1.PutGen())

	// In-place UpdateMode bumps Generation while preserving PutGeneration.
	require.NoError(t, idx.UpdateMode("/f7", 0o755))
	m2, ok := idx.GetMeta("/f7")
	require.True(t, ok)
	require.Greater(t, m2.Generation, putGen1)
	require.Equal(t, putGen1, m2.PutGen())
	require.Equal(t, uint32(0o755), m2.Mode)
	require.True(t, m2.HasMode)

	// RemoveIfPutGeneration retires the payload incarnation despite UpdateMode.
	require.True(t, idx.RemoveIfPutGeneration("/f7", putGen1))
	require.False(t, idx.HasPending("/f7"))

	// A newer Put allocates a new PutGeneration and is NOT retired by old putGen1.
	putGen2, err := idx.Put("/f7", 64, PendingOverwrite)
	require.NoError(t, err)
	require.Greater(t, putGen2, m2.Generation)
	require.False(t, idx.RemoveIfPutGeneration("/f7", putGen1))
	require.True(t, idx.HasPending("/f7"))
	require.True(t, idx.RemoveIfPutGeneration("/f7", putGen2))
	require.False(t, idx.HasPending("/f7"))
}

func TestPendingIndexMarkConflictAndCommittedIfPutGenerationAfterUpdateMode(t *testing.T) {
	// 1. MarkConflictIfPutGeneration succeeds after UpdateMode, ignores stale PutGen.
	idx, err := NewPendingIndex(t.TempDir())
	require.NoError(t, err)

	g1, err := idx.Put("/c", 16, PendingOverwrite)
	require.NoError(t, err)
	require.NoError(t, idx.UpdateMode("/c", 0o600))

	marked, err := idx.MarkConflictIfPutGeneration("/c", g1)
	require.NoError(t, err)
	require.True(t, marked)
	m, ok := idx.GetMeta("/c")
	require.True(t, ok)
	require.Equal(t, PendingConflict, m.Kind)

	g2, err := idx.Put("/c2", 16, PendingOverwrite)
	require.NoError(t, err)
	g3, err := idx.Put("/c2", 32, PendingOverwrite)
	require.NoError(t, err)
	require.Greater(t, g3, g2)
	marked, err = idx.MarkConflictIfPutGeneration("/c2", g2)
	require.NoError(t, err)
	require.False(t, marked)
	m2, ok := idx.GetMeta("/c2")
	require.True(t, ok)
	require.Equal(t, PendingOverwrite, m2.Kind)

	// 2. MarkCommittedIfPutGeneration fences the bumped Generation so recovery
	//    eclipses the UpdateMode WAL/disk metadata instead of resurrecting it.
	dir := t.TempDir()
	idxFence, err := NewPendingIndex(dir)
	require.NoError(t, err)
	gp, err := idxFence.Put("/fenced", 24, PendingOverwrite)
	require.NoError(t, err)
	require.NoError(t, idxFence.UpdateMode("/fenced", 0o700))
	bumped, ok := idxFence.GetMeta("/fenced")
	require.True(t, ok)
	require.Greater(t, bumped.Generation, gp)

	fenced, err := idxFence.MarkCommittedIfPutGeneration("/fenced", gp, 0)
	require.NoError(t, err)
	require.True(t, fenced)
	require.False(t, idxFence.HasPending("/fenced"))

	// Recover in a fresh index: fence must eclipse bumped.Generation.
	idxRec, err := NewPendingIndex(dir)
	require.NoError(t, err)
	require.NoError(t, idxRec.RecoverFromDisk())
	require.False(t, idxRec.HasPending("/fenced"))
	idxRec.mu.RLock()
	f, hasFence := idxRec.fences["/fenced"]
	idxRec.mu.RUnlock()
	require.True(t, hasFence)
	require.Equal(t, bumped.Generation, f.Generation)
}
