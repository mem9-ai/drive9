package staging

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

func modeSyncFixture(t *testing.T) (*Staging, string, uint64) {
	t.Helper()
	dir := t.TempDir()
	s, err := NewStaging(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Shadow.WriteFull("/mode", []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	gen, err := s.Pending.PutWithBaseRevAndMode("/mode", 1, PendingNew, 0, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir, gen
}

func reopenModeFixture(t *testing.T, s *Staging, dir string) *Staging {
	t.Helper()
	s.Close()
	recovered, err := NewStaging(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(recovered.Close)
	if err := recovered.Recover(); err != nil {
		t.Fatal(err)
	}
	return recovered
}

func TestModeSyncFailureCompensationRecovery(t *testing.T) {
	for _, scenario := range []string{"success", "compensated", "then-mode", "then-payload", "then-commit"} {
		t.Run(scenario, func(t *testing.T) {
			s, dir, gen := modeSyncFixture(t)
			calls := 0
			s.Journal.syncFn = func() error {
				calls++
				if scenario != "success" && calls == 1 {
					return syscall.EIO
				}
				return s.Journal.fd.Sync()
			}
			err := s.Pending.UpdateMode("/mode", 0o755)
			want := uint32(0o755)
			if scenario == "success" {
				if err != nil || calls != 1 {
					t.Fatalf("normal publication: err=%v syncs=%d", err, calls)
				}
			} else {
				want = 0o640
				if !errors.Is(err, syscall.EIO) || errors.Is(err, ErrModeUpdateOutcomeUnknown) || calls != 2 {
					t.Fatalf("compensation: err=%v syncs=%d", err, calls)
				}
				live, _ := s.Pending.GetMeta("/mode")
				if live.Mode != want || live.PutGen() != gen || live.Generation <= gen+1 {
					t.Fatalf("rollback metadata: %+v", live)
				}
			}
			switch scenario {
			case "then-mode":
				if err := s.Pending.UpdateMode("/mode", 0o700); err != nil {
					t.Fatal(err)
				}
				want = 0o700
			case "then-payload":
				if _, err := s.Pending.PutWithBaseRevAndMode("/mode", 1, PendingNew, 0, 0o700, true); err != nil {
					t.Fatal(err)
				}
				want = 0o700
			case "then-commit":
				if ok, err := s.Pending.MarkCommittedIfPutGeneration("/mode", gen, 0); err != nil || !ok {
					t.Fatalf("fence=%v/%v", ok, err)
				}
			}
			recovered := reopenModeFixture(t, s, dir)
			meta, ok := recovered.Pending.GetMeta("/mode")
			if scenario == "then-commit" {
				if ok {
					t.Fatalf("landed payload resurrected: %+v", meta)
				}
				return
			}
			if !ok || meta.Mode != want || meta.Kind == PendingConflict {
				t.Fatalf("recovered=%+v want mode %04o", meta, want)
			}
		})
	}
}

func TestModeSyncCompensationFailureIsUnknown(t *testing.T) {
	for _, scenario := range []string{"append", "sync", "conflict-persist"} {
		t.Run(scenario, func(t *testing.T) {
			s, dir, gen := modeSyncFixture(t)
			calls := 0
			s.Journal.syncFn = func() error {
				calls++
				if scenario == "append" && calls == 1 {
					if err := s.Journal.fd.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if scenario == "conflict-persist" && calls == 1 {
					s.Pending.Close()
				}
				return syscall.EIO
			}
			err := s.Pending.UpdateMode("/mode", 0o755)
			if !errors.Is(err, ErrModeUpdateOutcomeUnknown) || !errors.Is(err, syscall.EIO) {
				t.Fatalf("uncertain I/O returned definite outcome: %v", err)
			}
			live, ok := s.Pending.GetMeta("/mode")
			if !ok || live.Kind != PendingConflict || !live.ModeOutcomeUnknown || live.Mode != 0o640 {
				t.Fatalf("live publication not fenced: %+v", live)
			}
			if applied, err := s.Pending.UpdateModeIfPutGeneration("/mode", gen, 0o777); err != nil || applied {
				t.Fatalf("conflicted payload advanced: %v/%v", applied, err)
			}
			recovered := reopenModeFixture(t, s, dir)
			replay, ok := recovered.Pending.GetMeta("/mode")
			if scenario == "conflict-persist" {
				// With both fsync and conflict persistence unavailable, no recovery
				// outcome is promised. The explicit unknown error is the contract.
				if !ok {
					t.Fatal("missing uncommitted payload")
				}
			} else if !ok || replay.Kind != PendingConflict || !replay.ModeOutcomeUnknown {
				t.Fatalf("persisted conflict fence not honored: %+v", replay)
			}
		})
	}
}

func TestModeSyncFailureBeforeCompensationHasNoDefiniteOutcome(t *testing.T) {
	s, _, _ := modeSyncFixture(t)
	prefix := t.TempDir() + "/prefix.wal"
	s.Journal.syncFn = func() error {
		raw, err := os.ReadFile(s.Journal.path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(prefix, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return syscall.EIO
	}
	// Capture the surviving full-frame prefix at the first failure, before
	// compensation. It can replay the requested mode if the process dies here.
	// No UpdateMode result has been returned at this boundary.
	calls := 0
	capture := s.Journal.syncFn
	s.Journal.syncFn = func() error {
		calls++
		if calls == 1 {
			return capture()
		}
		return s.Journal.fd.Sync()
	}
	if err := s.Pending.UpdateMode("/mode", 0o755); !errors.Is(err, syscall.EIO) {
		t.Fatal(err)
	}
	j, err := NewJournal(prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	idx, err := NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(idx.Close)
	if err := ReplayJournalIntoPending(j, idx, s.Shadow); err != nil {
		t.Fatal(err)
	}
	meta, ok := idx.GetMeta("/mode")
	if !ok || meta.Mode != 0o755 {
		t.Fatalf("captured failure prefix=%+v", meta)
	}
}
