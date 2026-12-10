package core

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestExclusiveRootChmodInvalidatesRootAttrCache(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/sub", 0o500)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") && strings.HasSuffix(r.URL.Path, "/") && r.URL.Path != "/v1/fs/" {
			r2 := r.Clone(r.Context())
			r2.URL.Path = strings.TrimSuffix(r.URL.Path, "/")
			b.ServeHTTP(w, r2)
			return
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	c, err := New(cl, Options{RemoteRoot: "/sub", Exclusive: true})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	ch, err := fs.NewChain(c)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	// First stat populates exclusive rootAttr cache with 0500.
	res1, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/"})
	if err != nil {
		t.Fatalf("initial OpGetAttr(/): %v", err)
	}
	if res1.Attr == nil || res1.Attr.Mode&0o777 != 0o500 {
		t.Fatalf("initial root mode = %+v, want 0500", res1.Attr)
	}

	// Relax root mode to 0700 via SetAttr.
	if _, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/",
		HasMode: true,
		Mode:    0o700,
	}); err != nil {
		t.Fatalf("OpSetAttr(/, 0700): %v", err)
	}

	// Follow-up exclusive root stat must observe 0700 rather than cached 0500.
	res2, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/"})
	if err != nil {
		t.Fatalf("post-chmod OpGetAttr(/): %v", err)
	}
	if res2.Attr == nil || res2.Attr.Mode&0o777 != 0o700 {
		t.Fatalf("post-chmod root mode = %o, want 0700", res2.Attr.Mode&0o777)
	}
}
