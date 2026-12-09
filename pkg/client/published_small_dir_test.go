package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

const (
	testSmallDirBinding = "/deps/go"
	testSmallDir        = testSmallDirBinding + "/fmt"
	testSmallDirLayer   = "layer_01arz3ndektsv4rrffq69g5fav"
	testSmallDirETag    = `"binding_1"`
)

type smallDirBatchRequest struct {
	Paths    []string `json:"paths"`
	MaxBytes int64    `json:"max_bytes"`
}

func smallDirClient(t *testing.T, pages map[string]map[string]any, tags [][]string, batch func(smallDirBatchRequest) []BatchReadSmallResult) (*Client, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var calls []string
	bindingReads := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer consumer-C" {
			t.Errorf("wrong consumer credential on %s", r.URL.Path)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/layer-bindings"+testSmallDirBinding:
			calls = append(calls, "binding")
			if bindingReads >= len(tags) || r.URL.RawQuery != "" || r.Header.Get("Cache-Control") != "no-cache" {
				t.Errorf("unexpected binding GET %s", r.URL)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			etags := tags[bindingReads]
			bindingReads++
			if etags == nil {
				http.NotFound(w, r)
				return
			}
			for _, tag := range etags {
				w.Header().Add("ETag", tag)
			}
			_ = json.NewEncoder(w).Encode(LayerBinding{Path: testSmallDirBinding, LayerID: testSmallDirLayer})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/fs"+testSmallDir:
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
			_ = json.NewEncoder(w).Encode(page)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/fs:batch-read-small":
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
	return New(srv.URL, "consumer-C"), func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(calls)
	}
}

func smallDirFile(name string, size int64) FileInfo {
	return FileInfo{Name: name, Size: size, Mode: 0o444, HasMode: true, ResourceID: "bound_" + name, Revision: 17}
}

func smallDirBinding() LayerBinding {
	return LayerBinding{Path: testSmallDirBinding, LayerID: testSmallDirLayer, ETag: testSmallDirETag}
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
	cl, calls := smallDirClient(t, pages, [][]string{{testSmallDirETag}, {testSmallDirETag}}, nil)
	got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDirBinding, testSmallDir)
	if err != nil || !got.Complete || got.Binding != smallDirBinding() || !slices.Equal(got.Entries, rows) {
		t.Fatalf("list: %v, binding %+v, rows %d", err, got.Binding, len(got.Entries))
	}
	if want := []string{"binding", "list", "list", "list", "binding"}; !slices.Equal(calls(), want) {
		t.Fatalf("requests = %v, want %v", calls(), want)
	}
}

func TestListPublishedSmallDirConfirmedCheckpoint(t *testing.T) {
	const changedETag = `"binding_3"`
	for _, tc := range []struct {
		name         string
		count        int
		lastFailure  string
		tags         [][]string
		wantRows     int
		wantComplete bool
		wantPrefix   bool
		wantChanged  bool
		wantCalls    []string
	}{
		{"fourth page is terminal", 417, "", [][]string{{testSmallDirETag}, {testSmallDirETag}}, 417, true, false, false,
			[]string{"binding", "list", "list", "list", "list", "binding"}},
		{"checked prefix before fifth page", 513, "", [][]string{{testSmallDirETag}, {testSmallDirETag}, {testSmallDirETag}}, 513, true, true, false,
			[]string{"binding", "list", "list", "list", "list", "binding", "list", "binding"}},
		{"interrupted fifth page confirms again", 513, "HTTP", [][]string{{testSmallDirETag}, {testSmallDirETag}, {testSmallDirETag}}, 512, false, true, false,
			[]string{"binding", "list", "list", "list", "list", "binding", "list", "binding"}},
		{"malformed fifth page", 513, "malformed", [][]string{{testSmallDirETag}, {testSmallDirETag}}, 0, false, true, false,
			[]string{"binding", "list", "list", "list", "list", "binding", "list"}},
		{"binding changed at checkpoint", 513, "", [][]string{{testSmallDirETag}, {changedETag}}, 0, false, false, true,
			[]string{"binding", "list", "list", "list", "list", "binding"}},
		{"binding changed after checkpoint", 513, "", [][]string{{testSmallDirETag}, {testSmallDirETag}, {changedETag}}, 0, false, true, true,
			[]string{"binding", "list", "list", "list", "list", "binding", "list", "binding"}},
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
			cl, calls := smallDirClient(t, pages, tc.tags, nil)
			var notified bool
			got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDirBinding, testSmallDir, func(prefix PublishedSmallDir) {
				if !tc.wantPrefix || notified || prefix.Complete || prefix.Binding != smallDirBinding() || !slices.Equal(prefix.Entries, rows[:512]) {
					t.Fatalf("invalid checkpoint: binding %+v, rows %d, complete %v", prefix.Binding, len(prefix.Entries), prefix.Complete)
				}
				if want := []string{"binding", "list", "list", "list", "list", "binding"}; !slices.Equal(calls(), want) {
					t.Fatalf("checkpoint requests = %v, want %v", calls(), want)
				}
				notified = true
				prefix.Entries[0].Name = "mutation must not affect the walk"
			})
			if notified != tc.wantPrefix || !slices.Equal(calls(), tc.wantCalls) {
				t.Fatalf("checkpoint = %v, requests = %v, want %v and %v", notified, calls(), tc.wantPrefix, tc.wantCalls)
			}
			if tc.wantRows == 0 {
				if err == nil || got.Entries != nil || errors.Is(err, ErrPublishedBindingChanged) != tc.wantChanged {
					t.Fatalf("list = %+v, %v, want no result and error", got, err)
				}
				return
			}
			if err != nil || got.Complete != tc.wantComplete || got.Binding != smallDirBinding() || !slices.Equal(got.Entries, rows[:tc.wantRows]) {
				t.Fatalf("list: %v, binding %+v, rows %d, complete %v", err, got.Binding, len(got.Entries), got.Complete)
			}
		})
	}
}

func TestListPublishedSmallDirRejectsUnconfirmedSnapshot(t *testing.T) {
	rows := []FileInfo{smallDirFile("one", 1)}
	single := map[string]map[string]any{"": {"entries": rows}}
	first := map[string]any{"entries": rows, "next": "opaque"}
	for _, tc := range []struct {
		name    string
		pages   map[string]map[string]any
		tags    [][]string
		want    []string
		changed bool
	}{
		{"binding ABA", single, [][]string{{testSmallDirETag}, {`"binding_3"`}}, []string{"binding", "list", "binding"}, true},
		{"unbind", single, [][]string{{testSmallDirETag}, nil}, []string{"binding", "list", "binding"}, true},
		{"weak ETag", single, [][]string{{`W/"binding_1"`}}, []string{"binding"}, false},
		{"duplicate ETag", single, [][]string{{testSmallDirETag, testSmallDirETag}}, []string{"binding"}, false},
		{"missing final ETag", single, [][]string{{testSmallDirETag}, {}}, []string{"binding", "list", "binding"}, false},
		{"missing entries", map[string]map[string]any{"": {}}, [][]string{{testSmallDirETag}}, []string{"binding", "list"}, false},
		{"malformed later entries", map[string]map[string]any{"": first, "opaque": {"entries": "not a list"}}, [][]string{{testSmallDirETag}}, []string{"binding", "list", "list"}, false},
		{"duplicate across pages", map[string]map[string]any{"": first, "opaque": {"entries": rows}}, [][]string{{testSmallDirETag}}, []string{"binding", "list", "list"}, false},
		{"repeated cursor", map[string]map[string]any{"": first, "opaque": {"entries": []FileInfo{smallDirFile("two", 1)}, "next": "opaque"}}, [][]string{{testSmallDirETag}}, []string{"binding", "list", "list"}, false},
		{"escaping name", map[string]map[string]any{"": {"entries": []FileInfo{smallDirFile("../evil", 1)}}}, [][]string{{testSmallDirETag}}, []string{"binding", "list"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, calls := smallDirClient(t, tc.pages, tc.tags, nil)
			got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDirBinding, testSmallDir)
			if err == nil || got.Entries != nil || errors.Is(err, ErrPublishedBindingChanged) != tc.changed || !slices.Equal(calls(), tc.want) {
				t.Fatalf("list = %+v, %v, requests = %v, want rejection after %v", got, err, calls(), tc.want)
			}
		})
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
			tags := [][]string{{testSmallDirETag}}
			if tc.rows != 0 {
				tags = append(tags, []string{testSmallDirETag})
			}
			cl, calls := smallDirClient(t, pages, tags, nil)
			got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDirBinding, testSmallDir)
			if tc.rows == 0 {
				if !errors.Is(err, ErrListResponseTooLarge) || got.Entries != nil || len(calls()) != len(tc.pads)+1 {
					t.Fatalf("list = %+v, %v, requests = %v, want page limit rejection", got, err, calls())
				}
				return
			}
			if err != nil || got.Complete || got.Binding != smallDirBinding() || !slices.Equal(got.Entries, rows[:tc.rows]) || len(calls()) != len(tc.pads)+2 {
				t.Fatalf("list = %+v, %v, requests = %v", got, err, calls())
			}
		})
	}
}

func TestListPublishedSmallDirInterruptedHTTP(t *testing.T) {
	rows := []FileInfo{smallDirFile("one", 1)}
	for _, tc := range []struct {
		name    string
		after   string
		changed bool
	}{
		{"confirmed prefix", testSmallDirETag, false},
		{"changed binding", `"binding_3"`, true},
		{"first page failure", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pages := map[string]map[string]any{"": {"entries": rows, "next": "later"}, "later": nil}
			tags := [][]string{{testSmallDirETag}, {tc.after}}
			want := []string{"binding", "list", "list", "binding"}
			if tc.after == "" {
				pages[""] = nil
				tags = tags[:1]
				want = want[:2]
			}
			cl, calls := smallDirClient(t, pages, tags, nil)
			got, err := cl.ListPublishedSmallDir(t.Context(), testSmallDirBinding, testSmallDir)
			if got.Complete || !slices.Equal(calls(), want) {
				t.Fatalf("list = %+v, %v, requests = %v, want %v", got, err, calls(), want)
			}
			if tc.changed || tc.after == "" {
				if err == nil || got.Entries != nil || errors.Is(err, ErrPublishedBindingChanged) != tc.changed {
					t.Fatalf("list = %+v, %v, want no data and error", got, err)
				}
			} else if err != nil || got.Binding != smallDirBinding() || !slices.Equal(got.Entries, rows) {
				t.Fatalf("list = %+v, %v, want confirmed prefix", got, err)
			}
		})
	}
}

func TestListPublishedSmallDirReservesFinalBindingDeadline(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		initial, reserve, confirm time.Duration
		wantPrefix                bool
	}{
		{"single page stops at 4s", 0, 500 * time.Millisecond, 750 * time.Millisecond, true},
		{"500ms reserve", time.Second, 500 * time.Millisecond, 250 * time.Millisecond, true},
		{"proportional reserve after setup", 4 * time.Second, 250 * time.Millisecond, 125 * time.Millisecond, true},
		{"confirmation deadline exhausted", 4 * time.Second, 250 * time.Millisecond, 500 * time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				deadline := time.Now().Add(5 * time.Second)
				ctx, cancel := context.WithDeadline(t.Context(), deadline)
				defer cancel()
				rows := []FileInfo{smallDirFile("prefix", 1)}
				cl := New("http://published.test", "consumer-C")
				var requests int
				cl.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
					requests++
					got, has := req.Context().Deadline()
					wantPath, wantDeadline := "/v1/layer-bindings"+testSmallDirBinding, deadline
					if requests == 2 || requests == 3 {
						wantPath, wantDeadline = "/v1/fs"+testSmallDir, deadline.Add(-tc.reserve)
						if pageDeadline := time.Now().Add(4 * time.Second); pageDeadline.Before(wantDeadline) {
							wantDeadline = pageDeadline
						}
					}
					if !has || !got.Equal(wantDeadline) || req.URL.Path != wantPath {
						t.Fatalf("request %d = %s with deadline %v, want %s with %v", requests, req.URL, got, wantPath, wantDeadline)
					}
					body, header := any(smallDirBinding()), http.Header{"Etag": {testSmallDirETag}}
					switch requests {
					case 1:
						time.Sleep(tc.initial)
					case 2:
						body = map[string]any{"entries": rows, "next": "continue"}
					case 3:
						<-req.Context().Done()
						return nil, req.Context().Err()
					case 4:
						select {
						case <-req.Context().Done():
							return nil, req.Context().Err()
						case <-time.After(tc.confirm):
						}
					default:
						t.Fatalf("unexpected request %d: %s", requests, req.URL)
					}
					raw, err := json.Marshal(body)
					if err != nil {
						t.Fatal(err)
					}
					return &http.Response{StatusCode: 200, Header: header, Body: io.NopCloser(strings.NewReader(string(raw)))}, nil
				})
				got, err := cl.ListPublishedSmallDir(ctx, testSmallDirBinding, testSmallDir)
				if requests != 4 || got.Complete {
					t.Fatalf("list = %+v, %v, requests = %d", got, err, requests)
				}
				if tc.wantPrefix {
					if err != nil || got.Binding != smallDirBinding() || !slices.Equal(got.Entries, rows) || time.Now().After(deadline) {
						t.Fatalf("list = %+v, %v, want confirmed prefix within caller deadline", got, err)
					}
				} else if got.Entries != nil || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("list = %+v, %v, want no data on confirmation deadline", got, err)
				}
			})
		})
	}
}

func TestReadPublishedSmallBatchPreservesPerFileFallback(t *testing.T) {
	rows := []FileInfo{smallDirFile("small", 3), smallDirFile("empty", 0), smallDirFile("unsupported", 1),
		smallDirFile("wrong-revision", 1), smallDirFile("short-data", 2)}
	cl, calls := smallDirClient(t, nil, [][]string{{testSmallDirETag}}, func(req smallDirBatchRequest) []BatchReadSmallResult {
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
	got, err := cl.ReadPublishedSmallBatch(t.Context(), smallDirBinding(), testSmallDir, rows, 5, 15)
	if err != nil || len(got) != len(rows) || !slices.Equal(calls(), []string{"batch", "binding"}) {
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

func TestReadPublishedSmallBatchRejectsUnconfirmedContents(t *testing.T) {
	row := smallDirFile("same-revision", 1)
	for _, tc := range []struct {
		name   string
		size   int
		tags   [][]string
		change bool
		want   []string
	}{
		{"binding ABA", 1, [][]string{{`"binding_3"`}}, true, []string{"batch", "binding"}},
		{"unbind", 1, [][]string{nil}, true, []string{"batch", "binding"}},
		{"oversized JSON", publishedSmallDirMaxBatchResponse, nil, false, []string{"batch"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, calls := smallDirClient(t, nil, tc.tags, func(req smallDirBatchRequest) []BatchReadSmallResult {
				return []BatchReadSmallResult{{Path: req.Paths[0], Status: 200, Size: 1, Revision: row.Revision, Data: make([]byte, tc.size)}}
			})
			got, err := cl.ReadPublishedSmallBatch(t.Context(), smallDirBinding(), testSmallDir, []FileInfo{row}, 1, 1)
			if err == nil || got != nil || errors.Is(err, ErrPublishedBindingChanged) != tc.change || !slices.Equal(calls(), tc.want) {
				t.Fatalf("read = %+v, %v, requests = %v, want reject after %v", got, err, calls(), tc.want)
			}
		})
	}
}

func TestReadPublishedSmallBatchBoundsAndEmptyFile(t *testing.T) {
	cl, calls := smallDirClient(t, nil, [][]string{{testSmallDirETag}}, func(req smallDirBatchRequest) []BatchReadSmallResult {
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
			got, err := cl.ReadPublishedSmallBatch(t.Context(), smallDirBinding(), testSmallDir, tc.rows, 100_000, tc.max)
			if err == nil || got != nil || len(calls()) != 0 {
				t.Fatalf("read = %+v, %v, requests = %v, want rejected local input", got, err, calls())
			}
		})
	}
	got, err := cl.ReadPublishedSmallBatch(t.Context(), smallDirBinding(), testSmallDir, []FileInfo{smallDirFile("empty", 0)}, 1, 1)
	if err != nil || len(got) != 1 || !got[0].Complete || len(got[0].Data) != 0 || !slices.Equal(calls(), []string{"batch", "binding"}) {
		t.Fatalf("empty read = %+v, %v, requests = %v", got, err, calls())
	}
}
