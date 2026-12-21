//go:build linux || darwin

package fuse

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/localize"
	"github.com/mem9-ai/drive9/pkg/fs"
)

func TestUnrelatedChmodSurvivesPublishedBindingRefresh(t *testing.T) {
	const (
		src     = "/src/main.c"
		binding = "/deps/go"
		tenant  = "consumer"
		fsID1   = "tnt_01j00000000000000000000001"
		fsID2   = "tnt_01j00000000000000000000002"
	)
	entered, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Kind == fs.OpSetAttr && op.Path == src {
			close(entered)
			select {
			case <-released:
			case <-ctx.Done():
				return fs.Result{}, ctx.Err()
			}
		}
		return next(ctx, op)
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/v1/published-fs/"+fsID2+"/v1/fs/":
			w.Header().Set("X-Drive9-Published-FS-ID", fsID2)
			w.Header().Set("X-Dat9-Resource-ID", "published_root")
			w.Header().Set("X-Dat9-IsDir", "true")
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			_ = json.NewEncoder(w).Encode(map[string]string{"tenant_id": tenant})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tokens":
			_, _ = w.Write([]byte(`{"tokens":[]}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	const apiKey = "consumer-test"
	cl := client.New(srv.URL, apiKey)
	terminal := newMemCore()
	terminal.paths["/src"] = &memEntry{isDir: true, mode: 0o755}
	terminal.paths[src] = &memEntry{mode: 0o644}
	f := newTestFS(t, terminal, gate)
	f.rootTag = "/"
	f.publishedOpens = &publishedOpenCache{now: time.Now}
	f.bindings = testBindingMap(t, cl, binding, fsID1)
	f.publishedBatch = &publishedSmallBatch{overlay: true}
	cb := &viewRequestFS{inner: f}
	sw, _, _, _ := viewSwitchFixture(t)
	sw.current.fs, sw.adapter, sw.baseClient = f, cb, cl
	sw.cfg.Server, sw.cfg.APIKey = srv.URL, apiKey
	control := startViewControlFixture(t, sw)
	entry := lookupForTest(t, f, src)
	f.inodes.Lookup("/deps", true, 0, time.Time{})
	f.inodes.Lookup(binding, true, 0, time.Time{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		attr   gofuse.AttrOut
		status gofuse.Status
	}
	reply := make(chan result, 1)
	go func() {
		var out gofuse.AttrOut
		in := gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: gofuse.InHeader{NodeId: entry.NodeId},
			Valid:    gofuse.FATTR_MODE, Mode: 0o600,
		}}
		st := cb.SetAttr(ctx.Done(), &in, &out)
		reply <- result{out, st}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("normal chmod did not reach dispatch")
	}
	if err := requestReplaceFSBindingForTest(ctx, control.SocketPath(), control.mountPoint(), binding, fsID1, fsID2); err != nil {
		t.Fatal(err)
	}
	release()
	select {
	case got := <-reply:
		if got.status != gofuse.OK || got.attr.Mode&0o777 != 0o600 {
			t.Fatalf("normal chmod across binding refresh = %v, mode %#o, want OK/0600", got.status, got.attr.Mode&0o777)
		}
	case <-ctx.Done():
		t.Fatal("normal chmod did not finish")
	}
	info, err := terminal.stat(src)
	live, ok := f.inodes.GetEntry(entry.NodeId)
	if err != nil || info.Mode&0o777 != 0o600 || !ok || live.Mode&0o777 != 0o600 || live.PermissionSeq != 0 {
		t.Fatalf("normal chmod did not settle normally: backend=%+v (%v), inode=%+v", info, err, live)
	}
	if _, found := f.inodes.GetInode(binding); found {
		t.Fatal("control refresh did not retire the old binding")
	}
}

func TestPublishedPermissionScopeUsesLiveAlias(t *testing.T) {
	const preferred = "/src/main.c"
	entered, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	terminal := newMemCore()
	terminal.paths["/src"] = &memEntry{isDir: true, mode: 0o755}
	terminal.paths[preferred] = &memEntry{mode: 0o644}
	gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Kind == fs.OpSetAttr {
			close(entered)
			select {
			case <-released:
			case <-ctx.Done():
				return fs.Result{}, ctx.Err()
			}
		}
		return next(ctx, op)
	})
	f := newTestFS(t, terminal, gate)
	f.rootTag = "/"
	f.publishedOpens = &publishedOpenCache{now: time.Now}
	f.bindings = testBindingMap(t, nil, permissionTestRoot, fixtureFSID)
	f.publishedBatch = &publishedSmallBatch{overlay: true}
	ino := f.inodes.Lookup(permissionTestPath, false, 0, time.Time{})
	if !f.inodes.AddAlias(ino, preferred, "", 2, false, 0, time.Time{}) {
		t.Fatal("could not install the common inode's outside alias")
	}
	if got, _ := f.inodes.GetPath(ino); got != preferred {
		t.Fatalf("preferred path = %q, want %q", got, preferred)
	}
	f.inodes.UpdateMode(ino, 0o644)
	header := gofuse.InHeader{NodeId: ino}
	cancel := make(chan struct{})
	defer close(cancel)
	reply := make(chan gofuse.Status, 1)
	go func() {
		in := gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{
			InHeader: header, Valid: gofuse.FATTR_MODE, Mode: 0o600,
		}}
		reply <- f.SetAttr(cancel, &in, &gofuse.AttrOut{})
	}()
	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		t.Fatal("chmod on the shared inode did not reach dispatch")
	}
	if st := f.Access(nil, &gofuse.AccessIn{InHeader: header, Mask: 4}); st != gofuse.EAGAIN {
		t.Fatalf("ACCESS while alias SETATTR is pending = %v, want EAGAIN", st)
	}
	release()
	select {
	case st := <-reply:
		if st != gofuse.OK {
			t.Fatalf("SETATTR on the shared inode = %v, want OK", st)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("chmod on the shared inode did not settle")
	}
}

func TestPublishedPermissionScopeEnteredByLinkDuringChmod(t *testing.T) {
	const (
		binding   = "/deps/go"
		srcDir    = "/src/node_modules"
		targetDir = binding + "/node_modules"
		src       = srcDir + "/tool"
		target    = targetDir + "/alias"
	)
	localRoot := t.TempDir()
	local, err := localize.New(localize.Options{
		LocalRoot: localRoot, Profile: "coding-agent", ApplyBuiltinDefaults: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	backing := localize.NewOverlay(localRoot)
	file, err := backing.OpenFile(src, syscall.O_CREAT|syscall.O_WRONLY, 0o400)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := backing.Mkdir(targetDir, 0o755); err != nil {
		t.Fatal(err)
	}

	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
		if op.Kind == fs.OpSetAttr && op.Path == src && op.HasMode && op.Mode == 0 {
			close(entered)
			select {
			case <-resume:
			case <-ctx.Done():
				return fs.Result{}, ctx.Err()
			}
		}
		return next(ctx, op)
	})
	terminal := newMemCore()
	for _, dir := range []string{"/src", srcDir, "/deps", binding, targetDir} {
		terminal.paths[dir] = &memEntry{isDir: true, mode: 0o755}
	}
	f := newTestFS(t, terminal, gate, local)
	f.rootTag = "/"
	f.publishedOpens = &publishedOpenCache{now: time.Now}
	f.bindings = testBindingMap(t, nil, binding, fixtureFSID)
	f.publishedBatch = &publishedSmallBatch{overlay: true}
	cb := &viewRequestFS{inner: f}
	source := lookupForTest(t, f, src)
	parent := lookupForTest(t, f, targetDir)
	if entry, ok := f.inodes.GetEntry(source.NodeId); !ok || len(entry.Paths) != 1 {
		t.Fatal("source should begin with a single alias outside the binding")
	}
	old := permissionOwner{permissionMountUID, permissionMountGID, true, true}
	f.inodes.UpdateOwner(source.NodeId, old.uid, old.gid, old.hasUID, old.hasGID)
	fresh := permissionOwner{permissionNewUID, permissionNewGID, true, true}
	set := gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{
		InHeader: gofuse.InHeader{NodeId: source.NodeId},
		Valid:    gofuse.FATTR_UID | gofuse.FATTR_GID | gofuse.FATTR_MODE,
	}}
	set.Uid, set.Gid = fresh.uid, fresh.gid
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		attr   gofuse.AttrOut
		status gofuse.Status
	}
	reply := make(chan result, 1)
	go func() {
		var out gofuse.AttrOut
		status := cb.SetAttr(ctx.Done(), &set, &out)
		reply <- result{out, status}
	}()
	select {
	case <-entered:
	case got := <-reply:
		t.Fatalf("SETATTR returned %v before reaching chmod", got.status)
	case <-ctx.Done():
		t.Fatal("SETATTR did not reach the chmod gate")
	}

	pending, ok := f.inodes.GetEntry(source.NodeId)
	before, err := backing.Lstat(src)
	if !ok || ownerOfPermissionEntry(pending) != fresh || err != nil || before.Mode().Perm() != 0o400 {
		t.Fatalf("before LINK: inode=%+v, backing=%v (%v), want new owner and old mode 0400", pending, before, err)
	}
	if _, mapped := f.inodes.GetInode(target); mapped {
		t.Fatal("in-flight writer already has a live alias in the binding")
	}
	var linked gofuse.EntryOut
	in := gofuse.LinkIn{InHeader: gofuse.InHeader{NodeId: parent.NodeId}, Oldnodeid: source.NodeId}
	if status := cb.Link(ctx.Done(), &in, "alias", &linked); status != gofuse.OK || linked.NodeId != source.NodeId {
		t.Fatalf("LINK returned %v, node %d, want OK and source node %d", status, linked.NodeId, source.NodeId)
	}
	alias, err := backing.Lstat(target)
	aliasNode, mapped := f.inodes.GetInode(target)
	if err != nil || !os.SameFile(before, alias) || !mapped || aliasNode != source.NodeId {
		t.Fatalf("LINK did not install a shared local hard link: backing=%v (%v), node=%d", alias, err, aliasNode)
	}

	access := gofuse.AccessIn{
		InHeader: gofuse.InHeader{NodeId: linked.NodeId, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: fresh.uid, Gid: fresh.gid}}},
		Mask:     4,
	}
	if status := cb.Access(ctx.Done(), &access); status != gofuse.EAGAIN {
		t.Errorf("ACCESS during the outside SETATTR = %v, want EAGAIN", status)
	}
	release()
	select {
	case got := <-reply:
		if got.status != gofuse.OK || got.attr.Mode&0o777 != 0 || got.attr.Uid != fresh.uid || got.attr.Gid != fresh.gid {
			t.Fatalf("SETATTR after release = %v, attrs=%+v, want OK and 000/new owner", got.status, got.attr)
		}
	case <-ctx.Done():
		t.Fatal("SETATTR did not finish after LINK")
	}
	settled, err := backing.Lstat(target)
	live, ok := f.inodes.GetEntry(linked.NodeId)
	if err != nil || settled.Mode().Perm() != 0 || !ok || ownerOfPermissionEntry(live) != fresh {
		t.Fatalf("linked file did not settle to mode 000 and owner %+v: backing=%v (%v), inode=%+v", fresh, settled, err, live)
	}
	var found gofuse.EntryOut
	if status := cb.Lookup(ctx.Done(), &in.InHeader, "alias", &found); status != gofuse.OK ||
		found.NodeId != source.NodeId || found.Mode&0o777 != 0 || found.Uid != fresh.uid || found.Gid != fresh.gid {
		t.Fatalf("LOOKUP through alias = %v, entry=%+v, want source node and 000/new owner", status, found)
	}
	var attr gofuse.AttrOut
	if status := cb.GetAttr(ctx.Done(), &gofuse.GetAttrIn{InHeader: access.InHeader}, &attr); status != gofuse.OK ||
		attr.Mode&0o777 != 0 || attr.Uid != fresh.uid || attr.Gid != fresh.gid {
		t.Fatalf("GETATTR through alias = %v, attrs=%+v, want 000/new owner", status, attr)
	}
	if status := cb.Access(ctx.Done(), &access); status != gofuse.EACCES {
		t.Fatalf("ACCESS after SETATTR = %v, want EACCES", status)
	}
}
