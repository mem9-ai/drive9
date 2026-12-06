package staging

import (
	"encoding/json"
	"os"
	"path/filepath"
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

func TestUnconfirmedRenameIntentDoesNotResurrectClearedDstViewLoss(t *testing.T) {
	for _, faultRecovery := range []bool{false, true} {
		name := "writable-recovery"
		if faultRecovery {
			name = "readonly-recovery-then-flush"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			c1, err := NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			c1.writeViewLoss("/a", 10, os.ErrNotExist)
			ri, err := c1.BeginRenameIntent("/a", "/b")
			if err != nil || ri == nil {
				t.Fatalf("BeginRenameIntent failed: ri=%v err=%v", ri, err)
			}

			if faultRecovery {
				if err := os.Chmod(dir, 0o555); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = os.Chmod(dir, 0o755) }()
			}

			c2, err := NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			if c2.ViewLoss("/a") == nil || c2.ViewLoss("/b") == nil {
				t.Fatalf("expected both /a and /b ViewLoss after unconfirmed recovery: /a=%v /b=%v", c2.ViewLoss("/a"), c2.ViewLoss("/b"))
			}
			if faultRecovery {
				if err := os.Chmod(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}

			// Recover /b while /a.lost intentionally remains on disk.
			c2.ClearViewLoss("/b")
			if err := c2.FlushUnsyncedFences(); err != nil {
				t.Fatalf("FlushUnsyncedFences: %v", err)
			}
			if _, serr := os.Stat(ri.filePath); !os.IsNotExist(serr) {
				t.Fatalf("expected unconfirmed intent %s removed once /b settled, stat err=%v", ri.filePath, serr)
			}

			c3, err := NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			if c3.ViewLoss("/b") != nil {
				t.Fatalf("cleared destination /b ViewLoss resurrected on restart: %v", c3.ViewLoss("/b"))
			}
			if c3.ViewLoss("/a") == nil {
				t.Fatal("expected /a ViewLoss to remain")
			}
		})
	}
}

func TestFailedDstLossWriteCleansSourceAfterFlushAndConfirmedUnknownLoss(t *testing.T) {
	t.Run("rekey-write-fault", func(t *testing.T) {
		dir := t.TempDir()
		c, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		c.writeViewLoss("/a", 10, os.ErrNotExist)
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(dir, 0o755) }()

		c.RekeyViewLoss("/a", "/b")
		if c.ViewLoss("/b") == nil {
			t.Fatal("expected /b ViewLoss in memory after failed destination write")
		}
		if err := c.FlushUnsyncedFences(); err == nil {
			t.Fatal("expected FlushUnsyncedFences to fail while cache dir is 0555")
		}
		if _, serr := os.Stat(c.lostFile("/a")); serr != nil {
			t.Fatalf("source /a.lost must survive while /b.lost is unsynced: %v", serr)
		}

		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := c.FlushUnsyncedFences(); err != nil {
			t.Fatalf("FlushUnsyncedFences after restoring permissions: %v", err)
		}
		if c.ViewLoss("/a") != nil {
			t.Fatalf("expected /a ViewLoss cleared once /b.lost synced, got %v", c.ViewLoss("/a"))
		}
		if _, serr := os.Stat(c.lostFile("/a")); !os.IsNotExist(serr) {
			t.Fatalf("expected /a.lost removed from disk, stat err=%v", serr)
		}
		fresh, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if fresh.ViewLoss("/a") != nil || fresh.ViewLoss("/b") == nil {
			t.Fatalf("cold restart mismatch: /a=%v /b=%v", fresh.ViewLoss("/a"), fresh.ViewLoss("/b"))
		}
	})

	t.Run("confirmed-intent-write-fault-and-unknown-loss", func(t *testing.T) {
		dir := t.TempDir()
		c1, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		c1.writeViewLoss("/a", 10, os.ErrNotExist)
		if err := os.WriteFile(c1.lostFile("/u"), []byte("{corrupt"), 0o600); err != nil {
			t.Fatal(err)
		}
		for i, pair := range [][2]string{{"/a", "/b"}, {"/u", "/v"}} {
			rec := renameIntentRecord{
				ID:           uint64(100 + i),
				SrcPrefix:    pair[0] + "/",
				DstPrefix:    pair[1] + "/",
				IntentGen:    uint64(100 + i),
				CompletedGen: uint64(200 + i),
			}
			raw, merr := json.Marshal(rec)
			if merr != nil {
				t.Fatal(merr)
			}
			if werr := os.WriteFile(filepath.Join(dir, "rename-confirmed-"+string(rune('a'+i))+".intent"), raw, 0o600); werr != nil {
				t.Fatal(werr)
			}
		}

		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(dir, 0o755) }()

		c2, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := c2.FlushUnsyncedFences(); err != nil {
			t.Fatalf("FlushUnsyncedFences: %v", err)
		}
		if c2.ViewLoss("/a") != nil || c2.ViewLoss("/u") != nil {
			t.Fatalf("expected source losses /a and /u removed after confirmed recovery flush: /a=%v /u=%v", c2.ViewLoss("/a"), c2.ViewLoss("/u"))
		}
		if c2.ViewLoss("/b") == nil || c2.ViewLoss("/v") == nil {
			t.Fatalf("expected destination losses /b and /v present: /b=%v /v=%v", c2.ViewLoss("/b"), c2.ViewLoss("/v"))
		}
		fresh, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if fresh.ViewLoss("/a") != nil || fresh.ViewLoss("/u") != nil || fresh.ViewLoss("/b") == nil || fresh.ViewLoss("/v") == nil {
			t.Fatalf("cold restart mismatch: /a=%v /u=%v /b=%v /v=%v", fresh.ViewLoss("/a"), fresh.ViewLoss("/u"), fresh.ViewLoss("/b"), fresh.ViewLoss("/v"))
		}
	})
}

func TestPendingLossRemovalAfterDstSurvivesClearAndChainedRekey(t *testing.T) {
	t.Run("clear-source-keeps-witness-until-dst-syncs", func(t *testing.T) {
		dir := t.TempDir()
		c, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		c.writeViewLoss("/a", 10, os.ErrNotExist)
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(dir, 0o755) }()

		c.RekeyViewLoss("/a", "/b")
		// Clearing /a while /b is still unsynced must NOT unlink /a.lost.
		c.ClearViewLoss("/a")
		if _, serr := os.Stat(c.lostFile("/a")); serr != nil {
			t.Fatalf("ClearViewLoss(/a) unlinked /a.lost while /b.lost was still unsynced: %v", serr)
		}

		// Once writable, Put(/a) opportunistically flushes /b.lost first, then unlinks /a.lost.
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := c.Put("/a", []byte("REPL"), 4, PendingNew); err != nil {
			t.Fatalf("Put(/a): %v", err)
		}
		if c.ViewLoss("/a") != nil || c.ViewLoss("/b") == nil {
			t.Fatalf("after Put(/a): /a=%v /b=%v", c.ViewLoss("/a"), c.ViewLoss("/b"))
		}
		if _, serr := os.Stat(c.lostFile("/a")); !os.IsNotExist(serr) {
			t.Fatalf("expected /a.lost unlinked after /b.lost synced, stat err=%v", serr)
		}
		fresh, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if fresh.ViewLoss("/a") != nil || fresh.ViewLoss("/b") == nil {
			t.Fatalf("cold restart mismatch: /a=%v /b=%v", fresh.ViewLoss("/a"), fresh.ViewLoss("/b"))
		}
	})

	t.Run("replacement-rekey-and-chained-rekey-preserve-afterDst", func(t *testing.T) {
		dir := t.TempDir()
		c, err := NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		c.writeViewLoss("/a", 10, os.ErrNotExist)
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(dir, 0o755) }()

		c.RekeyViewLoss("/a", "/b")
		// Renaming an unbuffered replacement /a -> /d must NOT copy /b's loss to /d.
		c.RekeyViewLoss("/a", "/d")
		if c.ViewLoss("/d") != nil {
			t.Fatalf("replacement rekey /a -> /d copied moved loss onto /d: %v", c.ViewLoss("/d"))
		}
		// Chained rekey /b -> /c followed by ClearViewLoss(/b) must retarget /a's afterDst to /c.
		c.RekeyViewLoss("/b", "/c")
		c.ClearViewLoss("/b")
		if _, serr := os.Stat(c.lostFile("/a")); serr != nil {
			t.Fatalf("/a.lost unlinked while chained destination /c remained unsynced: %v", serr)
		}

		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, ok := c.GetMeta("/nonexistent"); ok {
			t.Fatal("unexpected metadata for /nonexistent")
		}
		if c.ViewLoss("/a") != nil || c.ViewLoss("/b") != nil || c.ViewLoss("/d") != nil || c.ViewLoss("/c") == nil {
			t.Fatalf("after opportunistic GetMeta flush: /a=%v /b=%v /d=%v /c=%v", c.ViewLoss("/a"), c.ViewLoss("/b"), c.ViewLoss("/d"), c.ViewLoss("/c"))
		}

		// Also verify RebasePendingNewWithOrigin rejects mismatched non-empty OriginResourceID.
		c.PublishMeta(WriteBackMeta{
			Path:             "/rn",
			Kind:             PendingNew,
			Generation:       50,
			PutGeneration:    50,
			OriginResourceID: "res-new",
		})
		if err := c.RebasePendingNewWithOrigin("/rn", 7, OriginProvenance{ResourceID: "res-old"}, 0); err != nil {
			t.Fatal(err)
		}
		if m, ok := c.GetMeta("/rn"); !ok || m.Kind != PendingNew || m.BaseRev != 0 {
			t.Fatalf("mismatched OriginResourceID rebased /rn: ok=%v meta=%+v", ok, m)
		}
	})
}
