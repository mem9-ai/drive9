package core

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
)

func TestStatPublishedPathMissBypassesShortCacheAndListing(t *testing.T) {
	const (
		id         = "layer_01arz3ndektsv4rrffq69g5fav"
		etag       = `"binding-1"`
		path       = "/tools/missing"
		remotePath = "/workspace" + path
	)
	for _, tc := range []struct {
		name                   string
		kind                   fs.OpKind
		wantProof, valid, pass bool
	}{
		{name: "lookup with proof", kind: fs.OpLookup, wantProof: true, valid: true, pass: true},
		{name: "getattr with proof", kind: fs.OpGetAttr, wantProof: true, valid: true, pass: true},
		{name: "ordinary lookup", kind: fs.OpLookup, wantProof: false, valid: true},
		{name: "invalid proof", kind: fs.OpLookup, wantProof: true, valid: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var heads, lists atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("{}"))
				case r.Method == http.MethodGet && r.URL.Query().Get("list") != "":
					lists.Add(1)
					w.WriteHeader(http.StatusNotFound)
				case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+remotePath:
					heads.Add(1)
					w.Header().Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
					w.Header().Set("X-Drive9-Published-Layer-ID", id)
					if tc.valid {
						w.Header().Set("X-Drive9-Binding-ETag", etag)
					}
					w.WriteHeader(http.StatusNotFound)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			t.Cleanup(srv.Close)
			c, err := New(client.New(srv.URL, "owner"), Options{RemoteRoot: "/workspace", LegacyDirStatFallback: true})
			if err != nil {
				t.Fatal(err)
			}
			dc := dircache.NewNamespaceCache(time.Minute, time.Minute, 100)
			c.Attach(dc)
			for range 3 {
				res, err := c.Do(t.Context(), &fs.Op{Kind: tc.kind, Path: path, WantPublishedPathMiss: tc.wantProof}, nil)
				if !errors.Is(err, fs.ErrNotFound) {
					t.Fatalf("stat error = %v, want ENOENT", err)
				}
				if proof := res.PublishedPathMiss; tc.pass {
					if proof == nil || *proof != (fs.PublishedPathMiss{Path: remotePath, LayerID: id, BindingETag: etag}) {
						t.Fatalf("proof = %+v, want complete proof for %s", proof, remotePath)
					}
				} else if proof != nil {
					t.Fatalf("unexpected proof %+v", proof)
				}
			}
			_, kind := dc.LookupNamespace("/tools", "missing")
			if tc.pass {
				if heads.Load() != 3 || lists.Load() != 0 || kind == fs.LookupNegative {
					t.Fatalf("proof HEAD/LIST/cache = %d/%d/%v, want 3/0 and no negative row", heads.Load(), lists.Load(), kind)
				}
			} else if heads.Load() != 1 || kind != fs.LookupNegative {
				t.Fatalf("ordinary HEAD/cache = %d/%v, want one HEAD and a negative row", heads.Load(), kind)
			}
		})
	}
}
