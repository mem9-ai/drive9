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

func TestPublishedLookupContinuesVerifiedPrefix(t *testing.T) {
	const root = "/tools"
	const layer = "layer_01arz3ndektsv4rrffq69g5fav"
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
				selected := layer
				if page == 4 {
					switch {
					case tc.changeEntry:
						entry.ResourceID = "published_replaced_dir"
					case tc.changeBinding:
						selected = "layer_01arz3ndektsv4rrffq69g5faw"
					case !tc.pageBudget:
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}

				w.Header().Set("X-Drive9-Published-Layer-ID", selected)

				_ = json.NewEncoder(w).Encode(map[string]any{
					"entry": entry, "next": strconv.Itoa(page + 1),
					"entries": []FileInfo{{Name: "file" + strconv.Itoa(page), HasMode: true, ResourceID: "published_file"}},
				})
			}))
			defer srv.Close()
			c := publishedClientForTest(t, srv.URL, "test-key", layer)
			first, err := c.LookupPublished(t.Context(), root)
			if err != nil {
				t.Fatal(err)
			}
			var checkpoints int
			result, err := c.CompletePublishedLookup(t.Context(), root, first, func(prefix PublishedSmallDir) {
				checkpoints++
				if prefix.LayerID != first.LayerID || prefix.Complete || len(prefix.Entries) != 4 {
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
				if err != nil || result.Complete || result.LayerID != first.LayerID || len(result.Entries) != want {
					t.Fatalf("validated prefix = %+v, %v, want %d entries", result, err, want)
				}
			}
			if checkpoints != 1 || firstRequests.Load() != 1 {
				t.Fatalf("checkpoint %d first requests %d", checkpoints, firstRequests.Load())
			}
		})
	}
}
