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

func TestStatOrdinaryPathIgnoresPublishedHeaders(t *testing.T) {
	const (
		id         = "layer_01arz3ndektsv4rrffq69g5fav"
		path       = "/tools/missing"
		remotePath = "/workspace" + path
	)
	for _, tc := range []struct {
		name string
		kind fs.OpKind
	}{
		{name: "lookup", kind: fs.OpLookup},
		{name: "getattr", kind: fs.OpGetAttr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var heads atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("{}"))
				case r.Method == http.MethodGet && r.URL.Query().Get("list") != "":
					w.WriteHeader(http.StatusNotFound)
				case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+remotePath:
					heads.Add(1)
					w.Header().Set("X-Drive9-Error-Code", "PUBLISHED_PATH_NOT_FOUND")
					w.Header().Set("X-Drive9-Published-Layer-ID", id)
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
				res, err := c.Do(t.Context(), &fs.Op{Kind: tc.kind, Path: path}, nil)
				if !errors.Is(err, fs.ErrNotFound) {
					t.Fatalf("stat error = %v, want ENOENT", err)
				}
				if res.PublishedPathMiss != nil {
					t.Errorf("ordinary stat accepted published proof")
				}
			}
			_, kind := dc.LookupNamespace("/tools", "missing")
			if tc.kind == fs.OpLookup && (heads.Load() != 1 || kind != fs.LookupNegative) {
				t.Fatalf("ordinary HEAD/cache = %d/%v, want one HEAD and a negative row", heads.Load(), kind)
			}
		})
	}
}
