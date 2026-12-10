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
	const tag = `"revision"`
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
			var firstRequests, bindingRequests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/v1/layer-bindings"+root {
					bindingRequests.Add(1)
					w.Header().Set("ETag", tag)
					_ = json.NewEncoder(w).Encode(LayerBinding{Path: root, LayerID: layer})
					return
				}
				query := req.URL.Query()
				if req.URL.Path != "/v1/fs"+root || query.Get("list") != "1" ||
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
				entry := FileInfo{Name: "tools", IsDir: true, HasMode: true, ResourceID: "bound_dir"}
				etag := tag
				if page == 4 {
					switch {
					case tc.changeEntry:
						entry.ResourceID = "bound_replaced_dir"
					case tc.changeBinding:
						etag = `"other-revision"`
					case !tc.pageBudget:
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}
				w.Header().Set("X-Drive9-Binding-Path", root)
				w.Header().Set("X-Drive9-Published-Layer-ID", layer)
				w.Header().Set("X-Drive9-Binding-ETag", etag)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entry": entry, "next": strconv.Itoa(page + 1),
					"entries": []FileInfo{{Name: "file" + strconv.Itoa(page), HasMode: true, ResourceID: "bound_file"}},
				})
			}))
			defer srv.Close()
			c := New(srv.URL, "test-key")
			first, err := c.LookupPublished(t.Context(), root, root)
			if err != nil {
				t.Fatal(err)
			}
			var checkpoints int
			result, err := c.CompletePublishedLookup(t.Context(), root, first, func(prefix PublishedSmallDir) {
				checkpoints++
				if prefix.Binding != first.Binding || prefix.Complete || len(prefix.Entries) != 4 {
					t.Errorf("invalid four-page checkpoint: %+v", prefix)
				}
			})
			if tc.changeEntry || tc.changeBinding {
				if !errors.Is(err, ErrPublishedBindingChanged) || len(result.Entries) != 0 {
					t.Fatalf("changed directory snapshot returned %+v, %v", result, err)
				}
			} else {
				want := 4
				if tc.pageBudget {
					want = publishedSmallDirMaxPages
				}
				if err != nil || result.Complete || result.Binding != first.Binding || len(result.Entries) != want {
					t.Fatalf("validated prefix = %+v, %v, want %d entries", result, err, want)
				}
			}
			wantChecks := int32(2)
			if tc.changeEntry || tc.changeBinding {
				wantChecks = 1
			}
			if checkpoints != 1 || firstRequests.Load() != 1 || bindingRequests.Load() != wantChecks {
				t.Fatalf("checkpoints=%d first-page requests=%d binding GETs=%d", checkpoints, firstRequests.Load(), bindingRequests.Load())
			}
		})
	}
}
