package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestCommitModeDoesNotBorrowAnotherPendingPayload(t *testing.T) {
	for _, kind := range []string{"newer", "conflict"} {
		t.Run(kind, func(t *testing.T) {
			pending, err := staging.NewPendingIndex(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pending.Close)
			gen, err := pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o644, true)
			if err != nil {
				t.Fatal(err)
			}
			if kind == "newer" {
				if _, err := pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o755, true); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := pending.UpdateMode("/mode", 0o755); err != nil {
					t.Fatal(err)
				}
				if err := pending.MarkConflict("/mode"); err != nil {
					t.Fatal(err)
				}
			}
			var got atomic.Uint32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Mode uint32 `json:"mode"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
				}
				got.Store(req.Mode)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			cq := NewCommitQueue(newTestClient(server.URL), nil, pending, nil, 1, 8)
			t.Cleanup(cq.DrainAll)
			entry := &CommitEntry{Path: "/mode", Kind: staging.PendingOverwrite, BaseRev: 1, PendingIndexGen: gen, Mode: 0o644, HasMode: true, Size: 1}
			if err := cq.onCommitSuccess(entry, 1, 2); err != nil {
				t.Fatal(err)
			}
			if got.Load() != 0o644 {
				t.Fatalf("remote chmod=%04o, want own payload mode 0644", got.Load())
			}
		})
	}
}

func TestConflictResolutionUsesPayloadGenerationAfterModeChange(t *testing.T) {
	pending, err := staging.NewPendingIndex(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pending.Close)
	gen, err := pending.Put("/mode", 1, staging.PendingOverwrite)
	if err != nil {
		t.Fatal(err)
	}
	if err := pending.UpdateMode("/mode", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := pending.MarkConflict("/mode"); err != nil {
		t.Fatal(err)
	}
	cq := NewCommitQueue(nil, nil, pending, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	cq.ResolveSupersededConflict("/mode", gen)
	if pending.HasPending("/mode") {
		t.Fatal("superseded payload conflict survived a mode-only generation bump")
	}
}

func TestConflictModeAndChainedTransferKeepOriginalPayload(t *testing.T) {
	s, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Shadow.WriteFull("/a", []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	gen, err := s.Pending.PutWithBaseRevAndMode("/a", 1, staging.PendingNew, 0, 0o640, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Pending.UpdateMode("/a", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pending.MarkConflictIfPutGeneration("/a", gen); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"/a", "/b"}, {"/b", "/c"}} {
		meta, _ := s.Pending.GetMeta(pair[0])
		tx, ok, err := s.Pending.BeginConflictTransfer(pair[0], pair[1], meta.Generation, 0, s.Shadow)
		if err != nil || !ok {
			t.Fatalf("begin %v/%v", ok, err)
		}
		if !tx.MovePayload() {
			t.Fatal("move payload failed")
		}
		if ok, err := tx.Commit(); err != nil || !ok {
			t.Fatalf("commit %v/%v", ok, err)
		}
		if err := s.Pending.UpdateMode(pair[1], 0o700); !errors.Is(err, staging.ErrPendingConflict) {
			t.Fatalf("terminal conflict accepted a later mode: %v", err)
		}
	}
	cq := NewCommitQueue(nil, nil, s.Pending, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	cq.ResolveSupersededConflict("/c", gen)
	if s.Pending.HasPending("/c") {
		t.Fatal("mode bumps and transfers stranded superseded conflict")
	}
}

func TestModeUnknownUploadFenceIsPayloadSpecific(t *testing.T) {
	for _, scenario := range []string{"matching-unknown", "ordinary-conflict", "unbound-recovery", "different-payload", "new-put"} {
		t.Run(scenario, func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			if err := ledger.Shadow.WriteFull("/mode", []byte("x"), 0); err != nil {
				t.Fatal(err)
			}
			gen, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o640, true)
			if err != nil {
				t.Fatal(err)
			}
			meta, _ := ledger.Pending.GetMeta("/mode")
			meta.Kind = staging.PendingConflict
			meta.ModeOutcomeUnknown = scenario != "ordinary-conflict"
			raw, err := json.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath("/mode")+".meta"), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ledger.Pending.RecoverFromDisk(); err != nil {
				t.Fatal(err)
			}
			if scenario == "new-put" {
				gen, err = ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingOverwrite, 1, 0o600, true)
				if err != nil {
					t.Fatal(err)
				}
				newMeta, _ := ledger.Pending.GetMeta("/mode")
				if newMeta.ModeOutcomeUnknown {
					t.Fatal("new payload inherited old unknown outcome")
				}
			}
			if scenario == "unbound-recovery" {
				gen = 0
			}
			if scenario == "different-payload" {
				gen++
			}
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				rw.Header().Set("X-Dat9-Revision", "2")
				rw.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			cq := NewCommitQueue(newTestClient(server.URL), ledger.Shadow, ledger.Pending, nil, 1, 8)
			t.Cleanup(cq.DrainAll)
			entry := &CommitEntry{Path: "/mode", Kind: staging.PendingOverwrite, Size: 1, BaseRev: 1, PendingIndexGen: gen, Mode: 0o640, HasMode: true}
			err = cq.CommitNow(context.Background(), entry)
			if scenario == "matching-unknown" {
				if !errors.Is(err, errCommitTerminalRecovered) || requests.Load() != 0 {
					t.Fatalf("unknown payload progressed: err=%v requests=%d", err, requests.Load())
				}
				meta, _ = ledger.Pending.GetMeta("/mode")
				if !meta.ModeOutcomeUnknown || meta.Kind != staging.PendingConflict {
					t.Fatal("failed commit cleared the unknown fence")
				}
			} else if err != nil || requests.Load() == 0 {
				t.Fatalf("recovery or independent payload blocked: err=%v requests=%d", err, requests.Load())
			}
		})
	}
}

func TestModeUnknownWorkerDoesNotRetry(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "batch"}[batch], func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			var entries []*CommitEntry
			for _, path := range []string{"/one", "/two"} {
				gen, err := ledger.Pending.PutWithBaseRevAndMode(path, 1, staging.PendingOverwrite, 1, 0o640, true)
				if err != nil {
					t.Fatal(err)
				}
				meta, _ := ledger.Pending.GetMeta(path)
				meta.Kind, meta.ModeOutcomeUnknown = staging.PendingConflict, true
				raw, err := json.Marshal(meta)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(ledger.Pending.Dir(), staging.HashPath(path)+".meta"), raw, 0o600); err != nil {
					t.Fatal(err)
				}
				entries = append(entries, &CommitEntry{Path: path, Kind: staging.PendingOverwrite, Size: 1, BaseRev: 1, PendingIndexGen: gen})
			}
			if err := ledger.Pending.RecoverFromDisk(); err != nil {
				t.Fatal(err)
			}
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				rw.WriteHeader(http.StatusInternalServerError)
			}))
			t.Cleanup(server.Close)
			cq := NewCommitQueue(newTestClient(server.URL), ledger.Shadow, ledger.Pending, nil, 1, 8)
			t.Cleanup(cq.DrainAll)
			perf := newEnabledPerfForTests()
			cq.SetPerfCounters(perf)
			if batch {
				cq.commitBatch(entries)
			} else {
				cq.commitOne(entries[0])
			}
			if perf.commitRetry.load() != 0 || requests.Load() != 0 {
				t.Fatalf("terminal mode uncertainty retried or uploaded: retries=%d requests=%d", perf.commitRetry.load(), requests.Load())
			}
			for _, entry := range entries {
				meta, ok := ledger.Pending.GetMeta(entry.Path)
				if !ok || !meta.ModeOutcomeUnknown || meta.Kind != staging.PendingConflict {
					t.Fatalf("lost unknown payload fence: %+v", meta)
				}
			}
		})
	}
}
