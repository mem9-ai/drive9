package writeback

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestCommitQueuePostUploadReadOnlyRefusalIsTerminal(t *testing.T) {
	for _, tc := range []struct {
		name          string
		chmodCode     string
		wantSuccess   int32
		wantRefused   int32
		wantPending   bool
		wantWaitError bool
	}{
		{"read_only", "FS_READ_ONLY", 0, 1, true, true},
		{"scoped_forbidden", "FORBIDDEN", 1, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var puts, modes, statusGets, uploaded, success, refused atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					statusGets.Add(1)
					http.Error(w, "status probe must not run", http.StatusInternalServerError)
				case r.Method == http.MethodPut:
					puts.Add(1)
					_, _ = fmt.Fprint(w, `{"revision":1,"resource_id":"original"}`)
				case r.URL.Query().Has("chmod"):
					modes.Add(1)
					w.WriteHeader(http.StatusForbidden)
					_, _ = fmt.Fprintf(w, `{"code":%q,"error":"denied"}`, tc.chmodCode)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer srv.Close()

			shadow, err := staging.NewShadowStoreWithQuota(t.TempDir(), 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer shadow.Close()
			idx, err := staging.NewPendingIndex(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer idx.Close()
			const path = "/script"
			if err := shadow.WriteFull(path, []byte("data"), 0); err != nil {
				t.Fatal(err)
			}
			gen, err := idx.PutWithBaseRevAndMode(path, 4, staging.PendingNew, 0, 0o600, true)
			if err != nil {
				t.Fatal(err)
			}
			q := NewCommitQueue(newTestClient(srv.URL), shadow, idx, nil, 2, 8)
			defer q.DrainAll()
			q.OnUploaded = func(*CommitEntry, int64) { uploaded.Add(1) }
			q.OnSuccess = func(*CommitEntry, int64) { success.Add(1) }
			q.OnReadOnly = func(error) { refused.Add(1) }
			if err := q.Enqueue(&CommitEntry{Path: path, Size: 4, Kind: staging.PendingNew, Mode: 0o600, HasMode: true,
				ShadowGen: shadow.ActiveGeneration(path), PendingIndexGen: gen}); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			idleErr := q.WaitIdle(ctx)
			outcomeErr := q.WaitPathOutcome(path, time.Second)
			if tc.wantWaitError != isFSReadOnlyError(idleErr) || tc.wantWaitError != isFSReadOnlyError(outcomeErr) {
				t.Fatalf("idle=%v outcome=%v, want read-only error=%v", idleErr, outcomeErr, tc.wantWaitError)
			}
			if puts.Load() != 1 || modes.Load() != 1 || statusGets.Load() != 0 {
				t.Fatalf("PUT=%d chmod=%d status=%d", puts.Load(), modes.Load(), statusGets.Load())
			}
			if uploaded.Load() != 1 || success.Load() != tc.wantSuccess || refused.Load() != tc.wantRefused {
				t.Fatalf("uploaded=%d success=%d refused=%d", uploaded.Load(), success.Load(), refused.Load())
			}
			if idx.HasPending(path) != tc.wantPending || shadow.Has(path) != tc.wantPending {
				t.Fatalf("pending=%v shadow=%v, want %v", idx.HasPending(path), shadow.Has(path), tc.wantPending)
			}
		})
	}
}
