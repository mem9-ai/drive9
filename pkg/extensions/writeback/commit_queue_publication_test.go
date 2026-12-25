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
			if tc.wantPending {
				meta, ok := idx.GetMeta(path)
				if !ok || meta == nil || meta.Kind != staging.PendingConflict {
					t.Fatalf("pending meta = %+v ok=%v, want PendingConflict", meta, ok)
				}
			}
		})
	}
}

func TestCommitQueuePostUploadReadOnlyRefusalSurvivesFreshRecoveryAsConflict(t *testing.T) {
	const path = "/post-upload-readonly"
	const mode = 0o600
	const data = "data"
	dir := t.TempDir()

	var firstPuts, firstModes, firstRefused atomic.Int32
	firstSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/fs"+path && r.Method == http.MethodPut:
			firstPuts.Add(1)
			_, _ = fmt.Fprint(w, `{"revision":1,"resource_id":"original"}`)
		case r.URL.Path == "/v1/fs"+path && r.URL.Query().Has("chmod"):
			firstModes.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"code":"FS_READ_ONLY","error":"frozen"}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer firstSrv.Close()

	func() {
		st, err := staging.NewStagingWithQuota(dir, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		if err := st.Recover(); err != nil {
			t.Fatal(err)
		}
		if err := st.Shadow.WriteFull(path, []byte(data), 0); err != nil {
			t.Fatal(err)
		}
		gen, err := st.Pending.PutWithBaseRevAndMode(path, int64(len(data)), staging.PendingNew, 0, mode, true)
		if err != nil {
			t.Fatal(err)
		}
		q := NewCommitQueue(newTestClient(firstSrv.URL), st.Shadow, st.Pending, st.Journal, 1, 8)
		defer q.DrainAll()
		q.OnReadOnly = func(error) { firstRefused.Add(1) }
		if err := q.Enqueue(&CommitEntry{
			Path: path, Size: int64(len(data)), Kind: staging.PendingNew,
			Mode: mode, HasMode: true,
			ShadowGen: st.Shadow.ActiveGeneration(path), PendingIndexGen: gen,
		}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := q.WaitIdle(ctx); !isFSReadOnlyError(err) {
			t.Fatalf("WaitIdle = %v, want FS_READ_ONLY", err)
		}
		if err := q.WaitPathOutcome(path, time.Second); !isFSReadOnlyError(err) {
			t.Fatalf("WaitPathOutcome = %v, want FS_READ_ONLY", err)
		}
		if firstPuts.Load() != 1 || firstModes.Load() != 1 || firstRefused.Load() != 1 {
			t.Fatalf("first PUT=%d chmod=%d refused=%d", firstPuts.Load(), firstModes.Load(), firstRefused.Load())
		}
		meta, ok := st.Pending.GetMeta(path)
		if !ok || meta == nil || meta.Kind != staging.PendingConflict || !st.Shadow.Has(path) {
			t.Errorf("pending meta = %+v ok=%v shadow=%v, want PendingConflict with shadow preserved", meta, ok, st.Shadow.Has(path))
		}
	}()

	reopened, err := staging.NewStagingWithQuota(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Recover(); err != nil {
		t.Fatal(err)
	}
	meta, ok := reopened.Pending.GetMeta(path)
	if !ok || meta == nil || meta.Kind != staging.PendingConflict || !reopened.Shadow.Has(path) {
		t.Errorf("recovered meta = %+v ok=%v shadow=%v, want durable PendingConflict", meta, ok, reopened.Shadow.Has(path))
	}

	var replayRequests, replayPuts, replayModes atomic.Int32
	activeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		replayRequests.Add(1)
		switch {
		case r.Method == http.MethodPut:
			replayPuts.Add(1)
			_, _ = fmt.Fprint(w, `{"revision":2,"resource_id":"peer"}`)
		case r.URL.Query().Has("chmod"):
			replayModes.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected recovery request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer activeSrv.Close()
	// Fresh active admission must be a no-op for completed content: it must
	// neither recreate a deleted path nor chmod an identical-content replacement.
	fresh := NewCommitQueue(newTestClient(activeSrv.URL), reopened.Shadow, reopened.Pending, reopened.Journal, 1, 8)
	defer fresh.DrainAll()
	fresh.RecoverPending()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := fresh.WaitIdle(ctx); err != nil {
		t.Fatalf("fresh WaitIdle = %v, want nil", err)
	}
	if replayRequests.Load() != 0 || replayPuts.Load() != 0 || replayModes.Load() != 0 {
		t.Fatalf("fresh recovery requests=%d PUT=%d chmod=%d, want zero", replayRequests.Load(), replayPuts.Load(), replayModes.Load())
	}
	if snap := fresh.Snapshot(); snap.Conflicts != 1 {
		t.Fatalf("fresh conflicts = %d, want 1", snap.Conflicts)
	}
	if reason, n := (&Writeback{queue: fresh}).DrainPending(); reason != "commit_queue_conflicts" || n != 1 {
		t.Fatalf("DrainPending = (%q, %d), want (commit_queue_conflicts, 1)", reason, n)
	}
}
