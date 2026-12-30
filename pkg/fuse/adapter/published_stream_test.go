package adapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/published"
)

func TestPublishedDirectoryHandlesRejectCursorCycle(t *testing.T) {
	for _, fault := range []string{"cycle", "missing-cursor", "wrong-proof", "duplicate"} {
		t.Run(fault, func(t *testing.T) { testPublishedDirectoryHandles(t, fault) })
	}
}

func testPublishedDirectoryHandles(t *testing.T, fault string) {
	t.Helper()
	var calls, lookups atomic.Int32
	view := client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: "drive_a"}
	file := func(id string) client.V2MetaAttr {
		return client.V2MetaAttr{NodeID: id, Kind: client.V2MetaKindFile, Mode: 0644, Nlink: 1, Size: 1, Revision: 2, StorageType: "db9", ContentLayout: "single"}
	}
	// Two open handles traverse the same directory. The invalid B -> A page
	// belongs only to the first. The second has not yet seen A.
	pages := []struct{ cursor, next, name string }{
		{"", "A", "one"}, {"", "B", "two"},
		{"A", "B", "three"}, {"B", "A", "x"},
		{"B", "A", "four"}, {"A", "", "five"},
		{"", "A", "six"}, {"A", "B", "seven"}, {"B", "", "eight"},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(client.V2MetaPublishedFSIDHeader, view.DriveID)
		w.Header().Set("Content-Type", "application/json")
		var body any
		switch r.URL.Path {
		case "/v2/meta/capabilities":
			body = client.V2MetaCapabilitiesResponse{DriveID: view.DriveID, View: view, BaseRootPath: "/", RootID: "root", ReadOnly: true, SupportedViews: []string{"published"}, PseudoRoots: []string{}}
		case "/v2/meta/getattr":
			body = client.V2MetaGetAttrResponse{Attr: client.V2MetaAttr{NodeID: "root", Kind: client.V2MetaKindDir, Revision: 1, Mode: 0755, Nlink: 2}}
		case "/v2/meta/readdir":
			var req client.V2MetaReadDirRequest
			i := int(calls.Add(1)) - 1
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || i >= len(pages) || req.Cursor != pages[i].cursor || req.Limit != 128 || req.View != view {
				t.Errorf("page %d cursor=%q limit=%d err=%v", i, req.Cursor, req.Limit, err)
				w.WriteHeader(400)
				return
			}
			a := file(pages[i].name)
			if i == 3 {
				switch fault {
				case "missing-cursor":
					_, _ = w.Write([]byte(`{"entries":[]}`))
					return
				case "wrong-proof":
					w.Header().Set(client.V2MetaPublishedFSIDHeader, "wrong")
				case "duplicate":
					a = file("one")
					pages[i].next = "next"
				}
			}
			body = client.V2MetaReadDirResponse{NextCursor: pages[i].next, Entries: []client.V2MetaDirEntry{{Name: a.NodeID, NodeID: a.NodeID, Attr: &a, Kind: a.Kind}}}
		case "/v2/meta/lookup":
			lookups.Add(1)
			body = client.V2MetaLookupResponse{Attr: file("x")}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	defer srv.Close()
	off := false
	router, err := published.New(published.Config{Main: inofs.NewMemFS(), Client: client.New(srv.URL, "test"), Cache: cache.Config{PrefetchOnReadDir: &off}})
	if err != nil {
		t.Fatal(err)
	}
	a := New(router, Config{DirPageSize: 128, DefaultPermissions: true})
	ctx := t.Context()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	target, err := router.NewTarget(published.TargetSpec{FSID: view.DriveID})
	if err != nil {
		t.Fatal(err)
	}
	if err := router.ActivateBinding(target, "/deps"); err != nil {
		t.Fatal(err)
	}
	root, err := router.Lookup(ctx, 1, "deps")
	if err != nil {
		t.Fatal(err)
	}
	h := gofuse.InHeader{NodeId: root.Ino}
	open := func() uint64 {
		var out gofuse.OpenOut
		if st := a.OpenDir(nil, &gofuse.OpenIn{InHeader: h}, &out); st != gofuse.OK {
			t.Fatalf("OpenDir: %v", st)
		}
		return out.Fh
	}
	first, second := open(), open()
	read := func(fh, offset uint64, plus bool, want gofuse.Status, end uint64) {
		t.Helper()
		op := a.ReadDir
		if plus {
			op = a.ReadDirPlus
		}
		list := gofuse.NewDirEntryList(make([]byte, 4096), offset)
		if st := op(nil, &gofuse.ReadIn{InHeader: h, Fh: fh, Offset: offset}, list); st != want || list.Offset != end {
			t.Fatalf("fh=%d offset=%d plus=%v status=%v end=%d want %v/%d", fh, offset, plus, st, list.Offset, want, end)
		}
	}
	read(first, 0, false, gofuse.OK, 4)
	x, err := router.Lookup(ctx, root.Ino, "x")
	if err != nil || lookups.Load() != 1 {
		t.Fatal("bad page satisfied lookup", err)
	}
	f, err := router.Open(ctx, x.Ino, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx); err != nil {
		t.Fatal(err)
	}
	read(second, 0, true, gofuse.OK, 5)
	read(first, 4, true, gofuse.EIO, 4)
	read(first, 4, false, gofuse.EIO, 4)
	read(first, 0, true, gofuse.OK, 5)
	if calls.Load() != int32(len(pages)) {
		t.Fatalf("page calls %d", calls.Load())
	}
	a.ReleaseDir(&gofuse.ReleaseIn{InHeader: h, Fh: first})
	if _, ok := a.lookupDirStream(first); ok {
		t.Fatal("released stream retained")
	}
	if err := a.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.lookupDirStream(second); ok {
		t.Fatal("stopped stream retained")
	}
}
