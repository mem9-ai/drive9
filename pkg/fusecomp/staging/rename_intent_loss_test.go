package staging

import (
	"os"
	"testing"
)

func TestDeferredLossRemovalDoesNotEraseReusedSource(t *testing.T) {
	c, err := NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	c.writeViewLoss("/a", 10, os.ErrNotExist)
	c.writeViewLoss("/c", 20, os.ErrNotExist)

	// Simulate a failed os.Remove("/a.lost") during RekeyViewLoss("/a", "/b"):
	// /b.lost is written and /a is queued in pendingLossRemovals at gen 10.
	c.RekeyViewLoss("/a", "/b")
	if c.ViewLoss("/b") == nil {
		t.Fatal("expected /b ViewLoss after /a -> /b")
	}
	// Restore /a.lost (gen 10) on disk and queue deferred removal for gen 10,
	// matching the state left behind when os.Remove(lostFile("/a")) fails.
	c.writeViewLoss("/a", 10, os.ErrNotExist)
	c.mu.Lock()
	c.recordPendingLossRemovalLocked("/a", 10)
	c.mu.Unlock()

	// Rekey /c (gen 20) onto /a before deferred removal runs.
	c.RekeyViewLoss("/c", "/a")
	if c.ViewLoss("/a") == nil || c.LossGenerationBound("/a", 0) != 20 {
		t.Fatalf("expected /a ViewLoss gen=20 before FlushUnsyncedFences, got err=%v gen=%d", c.ViewLoss("/a"), c.LossGenerationBound("/a", 0))
	}
	if err := c.FlushUnsyncedFences(); err != nil {
		t.Fatalf("FlushUnsyncedFences failed: %v", err)
	}
	if c.ViewLoss("/a") == nil || c.LossGenerationBound("/a", 0) != 20 {
		t.Fatalf("deferred gen=10 removal erased newer /c -> /a loss: err=%v gen=%d", c.ViewLoss("/a"), c.LossGenerationBound("/a", 0))
	}
	fresh, err := NewWriteBackCache(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.ViewLoss("/a") == nil || fresh.LossGenerationBound("/a", 0) != 20 {
		t.Fatalf("cold recovery forgot newer /a loss: err=%v gen=%d", fresh.ViewLoss("/a"), fresh.LossGenerationBound("/a", 0))
	}
}
