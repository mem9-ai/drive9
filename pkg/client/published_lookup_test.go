package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
)

func TestPublishedOrdinaryListAfterLookup(t *testing.T) {
	const dir = "/src/runtime"
	var requests atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
		q := r.URL.Query()
		switch requests.Add(1) {
		case 1:
			if r.URL.Path != testPublishedPrefix+dir || q.Get("lookup") != "1" {
				t.Errorf("lookup: %s", r.URL)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entry":   FileInfo{Name: "runtime", HasMode: true, IsDir: true, ResourceID: "d"},
				"entries": []FileInfo{smallDirFile("0", 1)}, "next": "lookup-only",
			})
			return
		case 2:
			if r.URL.RawQuery != "list=1" {
				t.Errorf("fallback carried cursor: %s", r.URL)
			}
			rows := make([]FileInfo, 1024)
			for i := range rows {
				rows[i] = smallDirFile(strconv.Itoa(i), 1)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"entries": rows, "next": "list-only"})
		case 3:
			if q.Get("after") != "list-only" {
				t.Errorf("continuation: %s", r.URL)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"entries": []FileInfo{smallDirFile("last", 1)}})
		default:
			t.Errorf("unexpected request: %s", r.URL)
		}
		if r.URL.Path != testPublishedPrefix+dir+"/" || q.Has("lookup") {
			t.Errorf("ordinary LIST: %s", r.URL)
		}
	}))
	defer s.Close()
	c := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID)
	if _, err := c.LookupPublished(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	rows, err := c.ListCtx(t.Context(), dir)
	if err != nil || len(rows) != 1025 || rows[1024].Name != "last" || requests.Load() != 3 {
		t.Fatalf("LIST: rows=%d requests=%d err=%v", len(rows), requests.Load(), err)
	}
}

func TestPublishedBatchOrderAndCodes(t *testing.T) {
	const result = `{"results":[{"path":"/x","status":404,"code":"PUBLISHED_PATH_NOT_FOUND","error":"missing"},{"path":"/x","status":503,"code":"PUBLISHED_FS_UNAVAILABLE","error":"unavailable"}]}`
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Drive9-Published-FS-ID", testSmallDirFSID)
		_, _ = w.Write([]byte(result))
	}))
	defer s.Close()
	c := publishedClientForTest(t, s.URL, "consumer", testSmallDirFSID)
	paths := []string{"/x", "/x"}
	stats, err := c.BatchStatCtx(t.Context(), paths)
	if err != nil {
		t.Fatal(err)
	}
	small, err := c.BatchReadSmallCtx(t.Context(), paths, 4)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"PUBLISHED_PATH_NOT_FOUND", "PUBLISHED_FS_UNAVAILABLE"} {
		if stats[i].Code != want || small[i].Code != want || stats[i].OK() || small[i].OK() {
			t.Errorf("item %d: stat=%+v small=%+v", i, stats[i], small[i])
		}
	}
	paths[1] = "/other"
	if _, err := c.BatchStatCtx(t.Context(), paths); err == nil {
		t.Error("accepted a stat for another path")
	}
	if _, err := c.BatchReadSmallCtx(t.Context(), paths, 4); err == nil {
		t.Error("accepted bytes for another path")
	}
}

func TestPublishedLookupContinuesVerifiedPrefix(t *testing.T) {
	const root = "/tools"
	const fsID = "tnt_01arz3ndektsv4rrffq69g5fav"
	for _, tc := range []struct {
		name                                   string
		changeEntry, changeBinding, pageBudget bool
	}{
		{name: "interrupted"},
		{name: "page budget", pageBudget: true},
		{name: "changed identity", changeEntry: true},
		{name: "changed binding", changeBinding: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var firstRequests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				query := req.URL.Query()
				if req.URL.Path != testPublishedPrefix+root || query.Get("list") != "1" ||
					query.Get("lookup") != "1" || query.Get("limit") != "128" {
					t.Errorf("unexpected request %s", req.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				page := 0
				if raw := query.Get("after"); raw == "" {
					firstRequests.Add(1)
				} else {
					n, err := strconv.Atoi(raw)
					if err != nil {
						t.Errorf("bad cursor %q", raw)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					page = n
				}
				entry := FileInfo{Name: "tools", IsDir: true, HasMode: true, ResourceID: "published_dir"}
				selected := fsID
				if page == 4 {
					switch {
					case tc.changeEntry:
						entry.ResourceID = "published_replaced_dir"
					case tc.changeBinding:
						selected = "tnt_01arz3ndektsv4rrffq69g5faw"
					case !tc.pageBudget:
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}

				w.Header().Set("X-Drive9-Published-FS-ID", selected)

				_ = json.NewEncoder(w).Encode(map[string]any{
					"entry": entry, "next": strconv.Itoa(page + 1),
					"entries": []FileInfo{{Name: "file" + strconv.Itoa(page), HasMode: true, ResourceID: "published_file"}},
				})
			}))
			defer srv.Close()
			c := publishedClientForTest(t, srv.URL, "test-key", fsID)
			first, err := c.LookupPublished(t.Context(), root)
			if err != nil {
				t.Fatal(err)
			}
			var checkpoints int
			result, err := c.CompletePublishedLookup(t.Context(), root, first, func(prefix PublishedSmallDir) {
				checkpoints++
				if prefix.FSID != first.FSID || prefix.Complete || len(prefix.Entries) != 4 {
					t.Errorf("invalid four-page checkpoint: %+v", prefix)
				}
			})
			if tc.changeEntry || tc.changeBinding {
				if (!errors.Is(err, ErrPublishedViewChanged) && !errors.Is(err, ErrInvalidViewRequest)) || len(result.Entries) != 0 {
					t.Fatalf("changed directory snapshot returned %+v, %v", result, err)
				}
			} else {
				want := 4
				if tc.pageBudget {
					want = publishedSmallDirMaxPages
				}
				if err != nil || result.Complete || result.FSID != first.FSID || len(result.Entries) != want {
					t.Fatalf("validated prefix = %+v, %v, want %d entries", result, err, want)
				}
			}
			if checkpoints != 1 || firstRequests.Load() != 1 {
				t.Fatalf("checkpoint %d first requests %d", checkpoints, firstRequests.Load())
			}
		})
	}
}
