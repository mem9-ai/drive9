package writeback

import (
	"encoding/json"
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
