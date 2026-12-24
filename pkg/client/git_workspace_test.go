package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestListGitOverlayEntriesMultiPage(t *testing.T) {
	const total = 201
	const pageSize = 100

	all := make([]GitOverlayEntry, total)
	for i := range all {
		all[i] = GitOverlayEntry{
			WorkspaceID: "ws-pages",
			Path:        fmt.Sprintf("dir/entry-%03d.txt", i),
			Op:          "upsert",
			Kind:        "file",
			Mode:        "100644",
			Content:     []byte(fmt.Sprintf("payload-%03d", i)),
		}
	}

	var (
		mu         sync.Mutex
		rawQueries []string
		afters     []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/git-workspaces/ws-pages/overlay" {
			http.NotFound(w, r)
			return
		}
		after := r.URL.Query().Get("after")
		mu.Lock()
		rawQueries = append(rawQueries, r.URL.RawQuery)
		afters = append(afters, after)
		mu.Unlock()

		start := 0
		if after != "" {
			start = len(all)
			for i := range all {
				if all[i].Path > after {
					start = i
					break
				}
			}
		}
		end := min(start+pageSize, len(all))
		page := all[start:end]
		body := map[string]any{"entries": page}
		if end < len(all) {
			body["next_after"] = page[len(page)-1].Path
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)

	c := New(srv.URL, "test-key")
	got, err := c.ListGitOverlayEntries(context.Background(), "ws-pages")
	if err != nil {
		t.Fatalf("ListGitOverlayEntries: %v", err)
	}
	if len(got) != total {
		t.Fatalf("len(entries) = %d, want %d", len(got), total)
	}
	for i := range all {
		if got[i].Path != all[i].Path || string(got[i].Content) != string(all[i].Content) {
			t.Fatalf("entry[%d] = (%q, %q), want (%q, %q)", i, got[i].Path, got[i].Content, all[i].Path, all[i].Content)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	wantRawQueries := []string{
		"",
		"after=dir%2Fentry-099.txt",
		"after=dir%2Fentry-199.txt",
	}
	wantAfters := []string{
		"",
		"dir/entry-099.txt",
		"dir/entry-199.txt",
	}
	if len(rawQueries) != len(wantRawQueries) {
		t.Fatalf("requests = %d (%v), want %d (%v)", len(rawQueries), rawQueries, len(wantRawQueries), wantRawQueries)
	}
	for i := range wantRawQueries {
		if rawQueries[i] != wantRawQueries[i] {
			t.Errorf("request[%d] rawQuery = %q, want %q", i, rawQueries[i], wantRawQueries[i])
		}
		if afters[i] != wantAfters[i] {
			t.Errorf("request[%d] after = %q, want %q", i, afters[i], wantAfters[i])
		}
	}
}

func TestListGitOverlayEntriesPreservesWhitespaceCursor(t *testing.T) {
	all := []GitOverlayEntry{
		{WorkspaceID: "ws-ws", Path: " a", Op: "upsert", Kind: "file"},
		{WorkspaceID: "ws-ws", Path: "a", Op: "upsert", Kind: "file"},
		{WorkspaceID: "ws-ws", Path: "foo ", Op: "upsert", Kind: "file"},
	}

	var (
		mu     sync.Mutex
		afters []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		after := r.URL.Query().Get("after")
		mu.Lock()
		afters = append(afters, after)
		mu.Unlock()

		idx := 0
		if after != "" {
			idx = len(all)
			for i := range all {
				if all[i].Path > after {
					idx = i
					break
				}
			}
		}
		body := map[string]any{"entries": all[idx : idx+1]}
		if idx+1 < len(all) {
			body["next_after"] = all[idx].Path
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)

	c := New(srv.URL, "test-key")
	got, err := c.ListGitOverlayEntries(context.Background(), "ws-ws")
	if err != nil {
		t.Fatalf("ListGitOverlayEntries: %v", err)
	}
	if len(got) != len(all) {
		t.Fatalf("len(entries) = %d, want %d", len(got), len(all))
	}
	for i := range all {
		if got[i].Path != all[i].Path {
			t.Errorf("entry[%d].Path = %q, want %q", i, got[i].Path, all[i].Path)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	wantAfters := []string{"", " a", "a"}
	if len(afters) != len(wantAfters) {
		t.Fatalf("afters = %q, want %q", afters, wantAfters)
	}
	for i := range wantAfters {
		if afters[i] != wantAfters[i] {
			t.Errorf("afters[%d] = %q, want %q", i, afters[i], wantAfters[i])
		}
	}
}

func TestListGitOverlayEntriesSinglePage(t *testing.T) {
	t.Run("entries without next_after", func(t *testing.T) {
		var calls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			if r.URL.RawQuery != "" {
				t.Errorf("unexpected query %q", r.URL.RawQuery)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []GitOverlayEntry{
					{WorkspaceID: "ws-1", Path: "a.txt", Op: "upsert", Kind: "file"},
					{WorkspaceID: "ws-1", Path: "b.txt", Op: "delete", Kind: "file"},
				},
			})
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		got, err := c.ListGitOverlayEntries(context.Background(), "ws-1")
		if err != nil {
			t.Fatalf("ListGitOverlayEntries: %v", err)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1", calls)
		}
		if len(got) != 2 || got[0].Path != "a.txt" || got[1].Path != "b.txt" {
			t.Fatalf("entries = %+v", got)
		}
	})

	t.Run("empty list without next_after", func(t *testing.T) {
		var calls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"entries":[]}`))
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		got, err := c.ListGitOverlayEntries(context.Background(), "ws-empty")
		if err != nil {
			t.Fatalf("ListGitOverlayEntries: %v", err)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1", calls)
		}
		if len(got) != 0 {
			t.Fatalf("len(entries) = %d, want 0", len(got))
		}
	})
}

func TestListGitOverlayEntriesMidPaginationError(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []GitOverlayEntry{
					{WorkspaceID: "ws-err", Path: "a.txt", Op: "upsert", Kind: "file"},
					{WorkspaceID: "ws-err", Path: "b.txt", Op: "upsert", Kind: "file"},
				},
				"next_after": "b.txt",
			})
			return
		}
		http.Error(w, `{"error":"boom"}`, http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	c := New(srv.URL, "test-key")
	got, err := c.ListGitOverlayEntries(context.Background(), "ws-err")
	if err == nil {
		t.Fatal("ListGitOverlayEntries succeeded, want error on page 2")
	}
	if got != nil {
		t.Fatalf("ListGitOverlayEntries returned partial entries %+v on error, want nil", got)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
}

func TestListGitOverlayEntriesStalledCursor(t *testing.T) {
	t.Run("non-advancing next_after equals after", func(t *testing.T) {
		var calls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			if calls > 5 {
				http.Error(w, "too many calls", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []GitOverlayEntry{
					{WorkspaceID: "ws-stall", Path: "a.txt", Op: "upsert", Kind: "file"},
				},
				"next_after": "a.txt",
			})
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		got, err := c.ListGitOverlayEntries(context.Background(), "ws-stall")
		if err == nil {
			t.Fatal("ListGitOverlayEntries succeeded, want stalled cursor error")
		}
		if got != nil {
			t.Fatalf("entries = %+v, want nil", got)
		}
		if calls != 2 {
			t.Fatalf("calls = %d, want 2", calls)
		}
		if !strings.Contains(err.Error(), "non-advancing cursor") {
			t.Fatalf("err = %v, want non-advancing cursor", err)
		}
	})

	t.Run("empty page with next_after", func(t *testing.T) {
		var calls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries":    []GitOverlayEntry{},
				"next_after": "a.txt",
			})
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		got, err := c.ListGitOverlayEntries(context.Background(), "ws-empty-next")
		if err == nil {
			t.Fatal("ListGitOverlayEntries succeeded, want empty-page error")
		}
		if got != nil {
			t.Fatalf("entries = %+v, want nil", got)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1", calls)
		}
	})

	t.Run("cyclic cursor", func(t *testing.T) {
		var calls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			if calls > 5 {
				http.Error(w, "too many calls", http.StatusInternalServerError)
				return
			}
			next := "a.txt"
			if r.URL.Query().Get("after") == "a.txt" {
				next = "b.txt"
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []GitOverlayEntry{
					{WorkspaceID: "ws-cycle", Path: next, Op: "upsert", Kind: "file"},
				},
				"next_after": next,
			})
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		got, err := c.ListGitOverlayEntries(context.Background(), "ws-cycle")
		if err == nil {
			t.Fatal("ListGitOverlayEntries succeeded, want repeated cursor error")
		}
		if got != nil {
			t.Fatalf("entries = %+v, want nil", got)
		}
		if calls != 3 {
			t.Fatalf("calls = %d, want 3", calls)
		}
		if !strings.Contains(err.Error(), "repeated cursor") {
			t.Fatalf("err = %v, want repeated cursor", err)
		}
	})
}

func TestRenameGitOverlayEntryAndStatus(t *testing.T) {
	t.Run("atomic_rename_and_preconditions", func(t *testing.T) {
		var gotReq GitOverlayRenameRequest
		now := time.Date(2026, 12, 24, 15, 30, 0, 123000000, time.UTC)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1/git-workspaces/ws-rn/overlay/rename" {
				http.NotFound(w, r)
				return
			}
			if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(GitOverlayRenameResponse{
				SrcEntry: GitOverlayEntry{
					WorkspaceID: "ws-rn",
					Path:        gotReq.SrcPath,
					Op:          "whiteout",
					Kind:        "file",
					UpdatedAt:   now,
				},
				DstEntry: GitOverlayEntry{
					WorkspaceID:    "ws-rn",
					Path:           gotReq.DstPath,
					Op:             "upsert",
					Kind:           "file",
					Mode:           gotReq.DstEntry.Mode,
					SizeBytes:      int64(len(gotReq.DstEntry.Content)),
					ChecksumSHA256: "deadbeef",
					Content:        gotReq.DstEntry.Content,
					UpdatedAt:      now,
				},
				Replayed: false,
			})
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		srcSize := int64(3)
		resp, err := c.RenameGitOverlayEntry(context.Background(), "ws-rn", GitOverlayRenameRequest{
			OpID:    "rn-op-1",
			SrcPath: "dir/src.txt",
			DstPath: "dir/dst.txt",
			DstEntry: GitOverlayEntryRequest{
				Path:    "dir/dst.txt",
				Op:      "upsert",
				Kind:    "file",
				Mode:    "100644",
				Content: []byte("abc"),
			},
			SrcWhiteout: &GitOverlayEntryRequest{
				Path: "dir/src.txt",
				Op:   "whiteout",
				Kind: "file",
			},
			ExpectedSrc: &GitOverlayPrecondition{
				Exists:    true,
				Op:        "upsert",
				Mode:      "100644",
				SizeBytes: &srcSize,
				UpdatedAt: now.Format(time.RFC3339Nano),
			},
			ExpectedDst: &GitOverlayPrecondition{
				Exists: false,
			},
		})
		if err != nil {
			t.Fatalf("RenameGitOverlayEntry: %v", err)
		}
		if gotReq.OpID != "rn-op-1" || gotReq.SrcPath != "dir/src.txt" || gotReq.DstPath != "dir/dst.txt" {
			t.Fatalf("server got req = %+v", gotReq)
		}
		if gotReq.ExpectedSrc == nil || !gotReq.ExpectedSrc.Exists || gotReq.ExpectedSrc.SizeBytes == nil || *gotReq.ExpectedSrc.SizeBytes != 3 {
			t.Fatalf("server got ExpectedSrc = %+v", gotReq.ExpectedSrc)
		}
		if gotReq.ExpectedDst == nil || gotReq.ExpectedDst.Exists {
			t.Fatalf("server got ExpectedDst = %+v", gotReq.ExpectedDst)
		}
		if resp.SrcEntry.Op != "whiteout" || resp.DstEntry.Path != "dir/dst.txt" || string(resp.DstEntry.Content) != "abc" {
			t.Fatalf("resp = %+v", resp)
		}
		if resp.Replayed {
			t.Fatalf("resp.Replayed = true, want false")
		}
	})

	t.Run("conflict_and_quota_status_errors", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			status int
			msg    string
		}{
			{name: "dst_conflict", status: http.StatusConflict, msg: "git overlay conflict: destination precondition failed"},
			{name: "src_conflict", status: http.StatusConflict, msg: "git overlay conflict: source precondition failed"},
			{name: "quota_413", status: http.StatusRequestEntityTooLarge, msg: "git overlay quota exceeded"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.status)
					_ = json.NewEncoder(w).Encode(map[string]string{"error": tc.msg})
				}))
				t.Cleanup(srv.Close)

				c := New(srv.URL, "test-key")
				_, err := c.RenameGitOverlayEntry(context.Background(), "ws-err", GitOverlayRenameRequest{
					OpID:    "op-1",
					SrcPath: "a",
					DstPath: "b",
					DstEntry: GitOverlayEntryRequest{
						Path: "b",
						Op:   "upsert",
						Kind: "file",
					},
				})
				var se *StatusError
				if !errors.As(err, &se) {
					t.Fatalf("err = %T (%v), want *StatusError", err, err)
				}
				if se.StatusCode != tc.status || se.Message != tc.msg {
					t.Fatalf("StatusError = {Code:%d Msg:%q}, want {%d %q}", se.StatusCode, se.Message, tc.status, tc.msg)
				}
				if tc.status == http.StatusConflict && !errors.Is(err, ErrConflict) {
					t.Fatalf("expected errors.Is(err, ErrConflict) for 409")
				}
			})
		}
	})

	t.Run("get_rename_status_committed_and_uncommitted", func(t *testing.T) {
		var gotQueries []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/v1/git-workspaces/ws-st/overlay/rename" {
				http.NotFound(w, r)
				return
			}
			gotQueries = append(gotQueries, r.URL.RawQuery)
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Query().Get("op_id") == "op-committed" {
				_ = json.NewEncoder(w).Encode(GitOverlayRenameStatusResponse{
					Committed: true,
					SrcEntry: &GitOverlayEntry{
						WorkspaceID: "ws-st",
						Path:        r.URL.Query().Get("src_path"),
						Op:          "whiteout",
						Kind:        "file",
					},
					DstEntry: &GitOverlayEntry{
						WorkspaceID: "ws-st",
						Path:        r.URL.Query().Get("dst_path"),
						Op:          "upsert",
						Kind:        "file",
						Content:     []byte("moved"),
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(GitOverlayRenameStatusResponse{Committed: false})
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		st, err := c.GetGitOverlayRenameStatus(context.Background(), "ws-st", "op-committed", "dir/a.txt", "dir/b.txt")
		if err != nil {
			t.Fatalf("GetGitOverlayRenameStatus(committed): %v", err)
		}
		if !st.Committed || st.SrcEntry == nil || st.SrcEntry.Op != "whiteout" || st.DstEntry == nil || string(st.DstEntry.Content) != "moved" {
			t.Fatalf("status = %+v", st)
		}

		st2, err := c.GetGitOverlayRenameStatus(context.Background(), "ws-st", "op-missing", "dir/a.txt", "")
		if err != nil {
			t.Fatalf("GetGitOverlayRenameStatus(uncommitted): %v", err)
		}
		if st2.Committed || st2.SrcEntry != nil || st2.DstEntry != nil {
			t.Fatalf("status2 = %+v, want uncommitted with nil entries", st2)
		}
		if len(gotQueries) != 2 || strings.Contains(gotQueries[1], "dst_path=") {
			t.Fatalf("gotQueries = %v", gotQueries)
		}
	})

	t.Run("abort_rename_committed_and_aborted", func(t *testing.T) {
		var gotReqs []GitOverlayRenameAbortRequest
		now := time.Date(2026, 12, 24, 15, 30, 0, 123000000, time.UTC)
		bumped := now.Add(time.Millisecond)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1/git-workspaces/ws-ab/overlay/rename/abort" {
				http.NotFound(w, r)
				return
			}
			var req GitOverlayRenameAbortRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			gotReqs = append(gotReqs, req)
			w.Header().Set("Content-Type", "application/json")
			if req.OpID == "op-committed" {
				_ = json.NewEncoder(w).Encode(GitOverlayRenameAbortResponse{
					Outcome: "committed",
					SrcEntry: &GitOverlayEntry{
						WorkspaceID: "ws-ab",
						Path:        req.SrcPath,
						Op:          "whiteout",
						Kind:        "file",
						UpdatedAt:   now,
					},
					DstEntry: &GitOverlayEntry{
						WorkspaceID: "ws-ab",
						Path:        req.DstPath,
						Op:          "upsert",
						Kind:        "file",
						Content:     []byte("moved"),
						UpdatedAt:   now,
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(GitOverlayRenameAbortResponse{
				Outcome: "aborted",
				SrcEntry: &GitOverlayEntry{
					WorkspaceID: "ws-ab",
					Path:        req.SrcPath,
					Op:          "upsert",
					Kind:        "file",
					Content:     []byte("orig"),
					UpdatedAt:   bumped,
				},
			})
		}))
		t.Cleanup(srv.Close)

		c := New(srv.URL, "test-key")
		respCommitted, err := c.AbortGitOverlayRename(context.Background(), "ws-ab", GitOverlayRenameAbortRequest{
			OpID:    "op-committed",
			SrcPath: "dir/a.txt",
			DstPath: "dir/b.txt",
			ExpectedSrc: &GitOverlayPrecondition{
				Exists:    true,
				Op:        "upsert",
				UpdatedAt: now.Format(time.RFC3339Nano),
			},
		})
		if err != nil {
			t.Fatalf("AbortGitOverlayRename(committed): %v", err)
		}
		if respCommitted.Outcome != "committed" || respCommitted.SrcEntry == nil || respCommitted.SrcEntry.Op != "whiteout" || respCommitted.DstEntry == nil || string(respCommitted.DstEntry.Content) != "moved" {
			t.Fatalf("respCommitted = %+v", respCommitted)
		}

		respAborted, err := c.AbortGitOverlayRename(context.Background(), "ws-ab", GitOverlayRenameAbortRequest{
			OpID:        "op-aborted",
			SrcPath:     "dir/clean.txt",
			DstPath:     "dir/dst.txt",
			ExpectedSrc: &GitOverlayPrecondition{Exists: false},
			ExpectedDst: &GitOverlayPrecondition{
				Exists:    true,
				Op:        "upsert",
				UpdatedAt: now.Format(time.RFC3339Nano),
			},
			SrcFenceEntry: &GitOverlayEntryRequest{
				Path:    "dir/clean.txt",
				Op:      "upsert",
				Kind:    "file",
				Mode:    "100644",
				Content: []byte("orig"),
			},
		})
		if err != nil {
			t.Fatalf("AbortGitOverlayRename(aborted): %v", err)
		}
		if respAborted.Outcome != "aborted" || respAborted.SrcEntry == nil || !respAborted.SrcEntry.UpdatedAt.Equal(bumped) {
			t.Fatalf("respAborted = %+v", respAborted)
		}
		if len(gotReqs) != 2 || gotReqs[1].SrcFenceEntry == nil || string(gotReqs[1].SrcFenceEntry.Content) != "orig" {
			t.Fatalf("gotReqs = %+v", gotReqs)
		}
		if gotReqs[0].ExpectedDst != nil {
			t.Fatalf("gotReqs[0].ExpectedDst = %+v, want nil when omitted", gotReqs[0].ExpectedDst)
		}
		if gotReqs[1].ExpectedDst == nil || !gotReqs[1].ExpectedDst.Exists || gotReqs[1].ExpectedDst.UpdatedAt != now.Format(time.RFC3339Nano) {
			t.Fatalf("gotReqs[1].ExpectedDst = %+v, want Exists=true UpdatedAt=%s", gotReqs[1].ExpectedDst, now.Format(time.RFC3339Nano))
		}

		// Client-side validation checks.
		if _, err := c.AbortGitOverlayRename(context.Background(), "", GitOverlayRenameAbortRequest{
			OpID: "op-1", SrcPath: "a", ExpectedSrc: &GitOverlayPrecondition{Exists: false},
		}); err == nil {
			t.Fatal("expected error for empty workspaceID")
		}
		if _, err := c.AbortGitOverlayRename(context.Background(), "ws-ab", GitOverlayRenameAbortRequest{
			OpID: "", SrcPath: "a", ExpectedSrc: &GitOverlayPrecondition{Exists: false},
		}); err == nil {
			t.Fatal("expected error for empty opID")
		}
		if _, err := c.AbortGitOverlayRename(context.Background(), "ws-ab", GitOverlayRenameAbortRequest{
			OpID: "op-1", SrcPath: "", ExpectedSrc: &GitOverlayPrecondition{Exists: false},
		}); err == nil {
			t.Fatal("expected error for empty srcPath")
		}
		if _, err := c.AbortGitOverlayRename(context.Background(), "ws-ab", GitOverlayRenameAbortRequest{
			OpID: "op-1", SrcPath: "a", ExpectedSrc: nil,
		}); err == nil {
			t.Fatal("expected error for nil expectedSrc")
		}
	})
}
