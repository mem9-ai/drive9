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

func TestDeferredLossRemovalDoesNotEraseLowerGenPropagatedOrRecoveredLoss(t *testing.T) {
	for _, mode := range []string{"propagated-displaced", "recovered-intent"} {
		t.Run(mode, func(t *testing.T) {
			c, err := NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			c.writeViewLoss("/a", 10, os.ErrNotExist)
			c.mu.Lock()
			c.recordPendingLossRemovalLocked("/a", 10)
			c.mu.Unlock()

			// Another rename C -> A propagates an earlier-pruned gen=8 (<= 10) onto /a.
			if mode == "propagated-displaced" {
				pl := c.AcquirePathLock("/a")
				ok := c.installPropagatedViewLossPathLocked("/a", 8)
				c.ReleasePathLock("/a", pl)
				if !ok {
					t.Fatal("installPropagatedViewLossPathLocked failed")
				}
			} else {
				c.mu.Lock()
				ok := c.persistRecoveredViewLossLocked("/a", 8)
				c.mu.Unlock()
				if !ok {
					t.Fatal("persistRecoveredViewLossLocked failed")
				}
			}

			if err := c.FlushUnsyncedFences(); err != nil {
				t.Fatalf("FlushUnsyncedFences failed: %v", err)
			}
			if c.ViewLoss("/a") == nil {
				t.Fatalf("deferred gen=10 removal erased lower-gen %s loss at /a", mode)
			}
			fresh, err := NewWriteBackCache(c.dir)
			if err != nil {
				t.Fatal(err)
			}
			if fresh.ViewLoss("/a") == nil {
				t.Fatalf("cold recovery forgot %s loss at /a", mode)
			}
		})
	}
}
