package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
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
	if err := pending.MarkConflict("/mode"); err != nil {
		t.Fatal(err)
	}
	if err := pending.UpdateMode("/mode", 0o755); err != nil {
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
		if err := s.Pending.UpdateMode(pair[1], 0o700); err != nil {
			t.Fatal(err)
		}
	}
	cq := NewCommitQueue(nil, nil, s.Pending, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	cq.ResolveSupersededConflict("/c", gen)
	if s.Pending.HasPending("/c") {
		t.Fatal("mode bumps and transfers stranded superseded conflict")
	}
}

func TestConflictedModePayloadDoesNotResumeQueuedUpload(t *testing.T) {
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
	if err := ledger.Pending.MarkConflict("/mode"); err != nil {
		t.Fatal(err)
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
	if err := cq.CommitNow(context.Background(), entry); !errors.Is(err, errCommitTerminalRecovered) {
		t.Fatalf("queued conflicted image passed upload validation: %v", err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("conflicted payload made %d remote requests", got)
	}
	meta, _ := ledger.Pending.GetMeta("/mode")
	if meta.Kind != staging.PendingConflict {
		t.Fatal("failed commit cleared the conflict fence")
	}
}
