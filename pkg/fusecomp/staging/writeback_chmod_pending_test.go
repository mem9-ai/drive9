package staging

import (
	"errors"
	"os"
	"testing"
)

func TestWriteBackCacheGetViewNeverServesInMemoryDataForPendingChmodOrTerminal(t *testing.T) {
	t.Run("mark-and-install-pending-chmod-drop-in-memory-data-and-preserve-putgen", func(t *testing.T) {
		c, err := NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := c.PutWithBaseRevAndMode("/f", []byte("stale-v1"), 8, PendingOverwrite, 1, 0o640, true); err != nil {
			t.Fatal(err)
		}
		m0, ok := c.GetMeta("/f")
		if !ok {
			t.Fatal("missing initial meta")
		}
		origPutGen := m0.PutGen()
		if _, ok := c.Get("/f"); !ok {
			t.Fatal("expected initial payload in cache")
		}

		updated, err := c.MarkChmodPending("/f", m0.Generation)
		if err != nil || !updated {
			t.Fatalf("MarkChmodPending = %v, %v", updated, err)
		}
		m1, ok := c.GetMeta("/f")
		if !ok || m1.Kind != PendingChmod || m1.PutGen() != origPutGen || m1.DataBound || m1.DataCRC != 0 {
			t.Fatalf("after MarkChmodPending meta = %+v (ok=%v), want PendingChmod unbound PutGen=%d", m1, ok, origPutGen)
		}
		if _, serr := os.Stat(c.DatFile("/f")); !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("MarkChmodPending left .dat file on disk: err=%v", serr)
		}
		if data, gotOK := c.Get("/f"); gotOK || data != nil {
			t.Fatalf("Get(/f) after MarkChmodPending served %q (ok=%v), want nil/false", string(data), gotOK)
		}

		// MarkChmodPendingIfPutGeneration drops superseded .dat + in-memory data and
		// clears DataBound so stale in-memory bytes can never be served.
		if err := c.PutWithBaseRevAndMode("/sup", []byte("stale-v1"), 8, PendingOverwrite, 1, 0o640, true); err != nil {
			t.Fatal(err)
		}
		msup, _ := c.GetMeta("/sup")
		if ok, _, _, _, merr := c.MarkChmodPendingIfPutGeneration("/sup", msup.PutGen(), msup.Generation, 20, 0o700, true, msup.ModeGeneration); merr != nil || !ok {
			t.Fatalf("MarkChmodPendingIfPutGeneration = %v, %v", ok, merr)
		}
		c.mu.Lock()
		c.data["/sup"] = []byte("poison")
		c.mu.Unlock()

		if data, gotOK := c.Get("/sup"); gotOK || data != nil {
			t.Fatalf("Get(/sup) on unbound PendingChmod served %q (ok=%v), want nil/false", string(data), gotOK)
		}
		if _, data, state, verr := c.GetMetaAndViewStateWithCallback("/sup", nil); state != StagedViewPendingChmod || verr != nil || data != nil {
			t.Fatalf("GetMetaAndViewState(/sup) = state=%v err=%v data=%q, want StagedViewPendingChmod", state, verr, string(data))
		}

		putGen2, installed, err := c.InstallPendingChmod("/fresh", 42, 0o755, 9)
		if err != nil || !installed || putGen2 == 0 {
			t.Fatalf("InstallPendingChmod = (%d, %v, %v), want installed", putGen2, installed, err)
		}
		m2, ok := c.GetMeta("/fresh")
		if !ok || m2.Kind != PendingChmod || m2.Size != 42 || m2.Mode != 0o755 || m2.SupersedesPendingGen != 9 {
			t.Fatalf("installed PendingChmod meta = %+v (ok=%v)", m2, ok)
		}
		if putGen3, installedAgain, err := c.InstallPendingChmod("/fresh", 1, 0o600, 0); err != nil || installedAgain || putGen3 != 0 {
			t.Fatalf("InstallPendingChmod over existing PendingChmod = (%d, %v, %v), want insert-only rejection", putGen3, installedAgain, err)
		}
		if m3, ok := c.GetMeta("/fresh"); !ok || m3.PutGen() != putGen2 || m3.Mode != 0o755 || m3.Size != 42 {
			t.Fatalf("existing PendingChmod clobbered = %+v (ok=%v)", m3, ok)
		}
	})

	t.Run("terminal-conflict-and-mode-outcome-unknown-never-serve-in-memory-data", func(t *testing.T) {
		for _, modeUnknown := range []bool{false, true} {
			c, err := NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			kind := PendingConflict
			if modeUnknown {
				kind = PendingOverwrite
			}
			if err := c.PutWithBaseRevAndMode("/term", []byte("cached-bytes"), 12, kind, 1, 0o600, true); err != nil {
				t.Fatal(err)
			}
			if modeUnknown {
				c.mu.Lock()
				c.metas["/term"].ModeOutcomeUnknown = true
				c.mu.Unlock()
			}
			_, data, state, verr := c.GetMetaAndViewStateWithCallback("/term", nil)
			if state != StagedViewTerminal || data != nil || !errors.Is(verr, ErrPendingConflict) {
				t.Fatalf("modeUnknown=%v: state=%v data=%q err=%v, want StagedViewTerminal", modeUnknown, state, string(data), verr)
			}
			if modeUnknown && !errors.Is(verr, ErrModeUpdateOutcomeUnknown) {
				t.Fatalf("expected ErrModeUpdateOutcomeUnknown, got %v", verr)
			}
		}
	})
}
