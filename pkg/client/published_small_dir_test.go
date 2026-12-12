package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
)

const (
	testPublishedPrefix = "/v1/published-layers/" + testSmallDirLayer + "/v1/fs"
	testSmallDir        = "/fmt"
	testSmallDirLayer   = "layer_01arz3ndektsv4rrffq69g5fav"
)

type smallDirBatchRequest struct {
	Paths    []string `json:"paths"`
	MaxBytes int64    `json:"max_bytes"`
}

func smallDirClient(t *testing.T, pages map[string]map[string]any, batch func(smallDirBatchRequest) []BatchReadSmallResult) (*Client, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer consumer-C" {
			t.Errorf("wrong consumer credential on %s", r.URL.Path)
		}
		w.Header().Set("X-Drive9-Published-Layer-ID", testSmallDirLayer)
		switch {
		case r.Method == http.MethodGet && r.URL.Path == testPublishedPrefix+testSmallDir:
			calls = append(calls, "list")
			query := r.URL.Query()
			page, ok := pages[query.Get("after")]
			if !ok || query.Get("list") != "1" || query.Get("limit") != "128" || r.Header.Get("Cache-Control") != "no-cache" {
				t.Errorf("unexpected LIST query or cache policy %s", r.URL.RawQuery)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if page == nil {
				http.Error(w, "list unavailable", http.StatusServiceUnavailable)
				return
			}
			page["entry"] = FileInfo{Name: "fmt", IsDir: true, HasMode: true, ResourceID: "published_fmt"}
			_ = json.NewEncoder(w).Encode(page)
		case r.Method == http.MethodPost && r.URL.Path == testPublishedPrefix+":batch-read-small":
			calls = append(calls, "batch")
			var req smallDirBatchRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || batch == nil {
				t.Errorf("unexpected batch request: %+v, %v", req, err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"results": batch(req)})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return publishedClientForTest(t, srv.URL, "consumer-C", testSmallDirLayer), func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(calls)
	}
}

func smallDirFile(name string, size int64) FileInfo {
	return FileInfo{Name: name, Size: size, Mode: 0o444, HasMode: true, ResourceID: "published_" + name, Revision: 17}
}

func publishedClientForTest(t *testing.T, server, consumer, id string) *Client {
	t.Helper()
	c, err := New(server, consumer).WithPublishedLayer(id)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestListPublishedSmallDirPages(t *testing.T) {
	rows := make([]FileInfo, 257)
	for i := range rows {
		rows[i] = smallDirFile(fmt.Sprintf("entry-%03d", i), int64(i))
	}
	const firstCursor = "a/opaque+x?y=z%"
	const secondCursor = "second"
	pages := map[string]map[string]any{
		"":           {"entries": rows[:128], "next": firstCursor},
		firstCursor:  {"entries": rows[128:256], "next": secondCursor},
		secondCursor: {"entries": rows[256:]},
	}
	cl, calls := smallDirClient(t, pages, nil)
	got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDir)
	if err != nil || !got.Complete || got.LayerID != testSmallDirLayer || !slices.Equal(got.Entries, rows) {
		t.Fatalf("list: %v, binding %+v, rows %d", err, got.LayerID, len(got.Entries))
	}
	if want := []string{"list", "list", "list"}; !slices.Equal(calls(), want) {
		t.Fatalf("requests = %v, want %v", calls(), want)
	}
}

func TestListPublishedSmallDirConfirmedCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		count                    int
		lastFailure              string
		wantRows                 int
		wantComplete, wantPrefix bool
	}{
		{"terminal fourth page", 417, "", 417, true, false},
		{"fifth page", 513, "", 513, true, true},
		{"interrupted", 513, "HTTP", 512, false, true},
		{"malformed", 513, "malformed", 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([]FileInfo, tc.count)
			for i := range rows {
				rows[i] = smallDirFile(fmt.Sprintf("entry-%03d", i), 1)
			}
			pages := make(map[string]map[string]any)
			after := ""
			for start := 0; start < len(rows); start += 128 {
				end := min(len(rows), start+128)
				page := map[string]any{"entries": rows[start:end]}
				pages[after] = page
				if end < len(rows) {
					after = fmt.Sprintf("d9pub/after-%d", end)
					page["next"] = after
				}
			}
			switch tc.lastFailure {
			case "HTTP":
				pages[after] = nil
			case "malformed":
				pages[after] = map[string]any{"entries": "not a list"}
			}
			cl, calls := smallDirClient(t, pages, nil)
			var notified bool
			got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDir, func(prefix PublishedSmallDir) {
				if !tc.wantPrefix || notified || prefix.Complete || prefix.LayerID != testSmallDirLayer || !slices.Equal(prefix.Entries, rows[:512]) {
					t.Fatalf("invalid checkpoint: binding %+v, rows %d, complete %v", prefix.LayerID, len(prefix.Entries), prefix.Complete)
				}
				if want := []string{"list", "list", "list", "list"}; !slices.Equal(calls(), want) {
					t.Fatalf("checkpoint requests = %v, want %v", calls(), want)
				}
				notified = true
				prefix.Entries[0].Name = "mutation must not affect the walk"
			})
			if notified != tc.wantPrefix || len(calls()) != (tc.count+127)/128 {
				t.Fatalf("checkpoint = %v, requests = %v, want %v and %v", notified, calls(), tc.wantPrefix, (tc.count+127)/128)
			}
			if tc.wantRows == 0 {
				if err == nil || got.Entries != nil {
					t.Fatalf("list = %+v, %v, want no result and error", got, err)
				}
				return
			}
			if err != nil || got.Complete != tc.wantComplete || got.LayerID != testSmallDirLayer || !slices.Equal(got.Entries, rows[:tc.wantRows]) {
				t.Fatalf("list: %v, binding %+v, rows %d, complete %v", err, got.LayerID, len(got.Entries), got.Complete)
			}
		})
	}
}

func TestListPublishedSmallDirRejectsInconsistentPages(t *testing.T) {
	file := smallDirFile("a", 1)
	for _, last := range []map[string]any{
		{"entries": []FileInfo{file}},
		{"entries": []FileInfo{smallDirFile("b", 1)}, "next": "same"},
		{"entries": []FileInfo{}, "next": "more"},
	} {
		cl, _ := smallDirClient(t, map[string]map[string]any{"": {"entries": []FileInfo{file}, "next": "same"}, "same": last}, nil)
		if rows, err := cl.ListPublishedSmallDir(t.Context(), testSmallDir); err == nil || len(rows.Entries) > 0 {
			t.Errorf("accepted %+v: %v", last, err)
		}
	}
}

func TestListPublishedSmallDirBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		pads []int
		rows int
	}{
		{"page count", make([]int, 8), 8},
		{"total bytes", []int{750_000, 750_000, 750_000}, 2},
		{"later page byte limit", []int{0, 1_050_000}, 1},
		{"first page byte limit", []int{1_050_000}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pages := make(map[string]map[string]any)
			cursor := ""
			var rows []FileInfo
			for i, pad := range tc.pads {
				next := fmt.Sprintf("cursor-%d", i)
				row := smallDirFile(next, 1)
				rows = append(rows, row)
				pages[cursor] = map[string]any{"entries": []FileInfo{row}, "next": next, "padding": strings.Repeat("x", pad)}
				cursor = next
			}
			cl, calls := smallDirClient(t, pages, nil)
			got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDir)
			if tc.rows == 0 {
				if !errors.Is(err, ErrListResponseTooLarge) || got.Entries != nil || len(calls()) != len(tc.pads) {
					t.Fatalf("list = %+v, %v, requests = %v, want page limit rejection", got, err, calls())
				}
				return
			}
			if err != nil || got.Complete || got.LayerID != testSmallDirLayer || !slices.Equal(got.Entries, rows[:tc.rows]) || len(calls()) != len(tc.pads) {
				t.Fatalf("list = %+v, %v, requests = %v", got, err, calls())
			}
		})
	}
}

func TestListPublishedSmallDirInterruptedHTTP(t *testing.T) {
	rows := []FileInfo{smallDirFile("one", 1)}
	cl, calls := smallDirClient(t, map[string]map[string]any{"": {"entries": rows, "next": "later"}, "later": nil}, nil)
	got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDir)
	if err != nil || got.Complete || !slices.Equal(got.Entries, rows) || len(calls()) != 2 {
		t.Fatalf("prefix: %v %v %v", got, err, calls())
	}
}

func TestReadPublishedSmallBatchPreservesPerFileFallback(t *testing.T) {
	rows := []FileInfo{smallDirFile("small", 3), smallDirFile("empty", 0), smallDirFile("unsupported", 1),
		smallDirFile("wrong-revision", 1), smallDirFile("short-data", 2)}
	cl, calls := smallDirClient(t, nil, func(req smallDirBatchRequest) []BatchReadSmallResult {
		want := make([]string, len(rows))
		for i, row := range rows {
			want[i] = testSmallDir + "/" + row.Name
		}
		if !slices.Equal(req.Paths, want) || req.MaxBytes != 3 {
			t.Errorf("batch = %+v, want %v with max_bytes 3", req, want)
			return nil
		}
		return []BatchReadSmallResult{
			{Path: req.Paths[0], Status: 200, Size: 3, Revision: 17, Data: []byte("one")},
			{Path: req.Paths[1], Status: 200, Revision: 17},
			{Path: req.Paths[2], Status: 413, Error: "not inline"},
			{Path: req.Paths[3], Status: 200, Size: 1, Revision: 18, Data: []byte("v")},
			{Path: req.Paths[4], Status: 200, Size: 2, Revision: 17, Data: []byte("v")},
		}
	})
	got, err := cl.ReadPublishedSmallBatch(t.Context(), testSmallDirLayer, testSmallDir, rows, 5, 15)
	if err != nil || len(got) != len(rows) || !slices.Equal(calls(), []string{"batch"}) {
		t.Fatalf("read: %v, rows %d, requests %v", err, len(got), calls())
	}
	complete := map[string]string{"small": "one", "empty": ""}
	for i, result := range got {
		data, present := complete[rows[i].Name]
		if result.FileInfo != rows[i] || result.Complete != present || string(result.Data) != data {
			t.Errorf("row %d = %+v, want metadata %+v, complete %v and %q", i, result, rows[i], present, data)
		}
	}
}

func TestReadPublishedSmallBatchRejectsWrongLayer(t *testing.T) {
	cl, calls := smallDirClient(t, nil, nil)
	_, err := cl.ReadPublishedSmallBatch(t.Context(), "layer_01arz3ndektsv4rrffq69g5faw", testSmallDir, []FileInfo{smallDirFile("x", 1)}, 100, 100)
	if !errors.Is(err, ErrPublishedViewChanged) || len(calls()) != 0 {
		t.Fatalf("wrong selection: %v, calls %v", err, calls())
	}
}

func TestReadPublishedSmallBatchBoundsAndEmptyFile(t *testing.T) {
	cl, calls := smallDirClient(t, nil, func(req smallDirBatchRequest) []BatchReadSmallResult {
		if req.MaxBytes != 1 || !slices.Equal(req.Paths, []string{testSmallDir + "/empty"}) {
			t.Errorf("batch = %+v, want one empty file with max_bytes 1", req)
		}
		return []BatchReadSmallResult{{Path: testSmallDir + "/empty", Status: 200, Revision: 17}}
	})
	link := smallDirFile("link", 1)
	link.Mode = syscall.S_IFLNK | 0o777
	for _, tc := range []struct {
		name string
		rows []FileInfo
		max  int64
	}{
		{"count", make([]FileInfo, MaxBatchReadSmallPaths+1), 1 << 20},
		{"per-file bytes", []FileInfo{smallDirFile("large", 50_001)}, 1 << 20},
		{"total wire bytes", []FileInfo{smallDirFile("one", 3), smallDirFile("two", 1)}, 5},
		{"typed symlink", []FileInfo{link}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := cl.ReadPublishedSmallBatch(t.Context(), testSmallDirLayer, testSmallDir, tc.rows, 100_000, tc.max)
			if err == nil || got != nil || len(calls()) != 0 {
				t.Fatalf("read = %+v, %v, requests = %v, want rejected local input", got, err, calls())
			}
		})
	}
	got, err := cl.ReadPublishedSmallBatch(t.Context(), testSmallDirLayer, testSmallDir, []FileInfo{smallDirFile("empty", 0)}, 1, 1)
	if err != nil || len(got) != 1 || !got[0].Complete || len(got[0].Data) != 0 || !slices.Equal(calls(), []string{"batch"}) {
		t.Fatalf("empty read = %+v, %v, requests = %v", got, err, calls())
	}
}
