//go:build linux || darwin

package fuse

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedHotOpenAcrossBindingRefresh(t *testing.T) {
	const (
		remoteRoot = "/deps"
		apiKey     = "consumer-key"
		contextKey = "X-Drive9-Read-Context"
		attrTTL    = 3 * time.Second
		entryTTL   = 5 * time.Second
	)
	versions := [...]string{"", "old-1234", "new-5678", "new-abcd"}
	var requests, probes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path == "/v1/status" {
			_, _ = w.Write([]byte("{}"))
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+apiKey {
			t.Errorf("%s %s used the wrong consumer credential", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.RequestURI() == "/v1/tokens?limit=1" {
			_, _ = w.Write([]byte(`{"tokens":[]}`))
			return
		}
		if r.Header.Get(contextKey) != "" {
			t.Error("unexpected binding token")
		}
		fsID, rel, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/v1/published-fs/"), "/v1/fs")
		if !ok {
			t.Errorf("unexpected workspace lookup %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		v := 1
		if fsID == secondFSID {
			v = 2
		} else if fsID != fixtureFSID {
			t.Errorf("wrong FS ID %s", fsID)
		}
		w.Header().Set("X-Drive9-Published-FS-ID", fsID)
		switch {
		case r.Method == http.MethodHead && rel == "/":
			if v == 0 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365") // 0555
			w.Header().Set("X-Dat9-Resource-ID", "published_dir_"+strconv.Itoa(int(v)))
		case r.Method == http.MethodHead && rel == "/tool":
			w.Header().Set("X-Dat9-Mode", "292") // 0444
			w.Header().Set("X-Dat9-Resource-ID", "published_file_"+strconv.Itoa(int(v)))
			w.Header().Set("X-Dat9-Revision", "5")
			w.Header().Set("Content-Length", strconv.Itoa(len(versions[v])))
		case r.Method == http.MethodHead && rel == "/unreadable":
			w.Header().Set("X-Dat9-Mode", "0")
			w.Header().Set("X-Dat9-Resource-ID", "published_unreadable")
		case r.Method == http.MethodHead && rel == "/unsearchable":
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "292") // 0444
			w.Header().Set("X-Dat9-Resource-ID", "published_unsearchable")
		case r.Method == http.MethodHead && rel == "/unsearchable/tool":
			w.Header().Set("X-Dat9-Mode", "292") // 0444
			w.Header().Set("X-Dat9-Resource-ID", "published_in_unsearchable")
		case r.Method == http.MethodGet && rel == "/tool":
			id := strconv.Itoa(v)
			tag := strconv.Quote("published_file_" + id)
			w.Header().Set("ETag", tag)
			if got := r.Header.Get("If-Match"); got == "" {
				probes.Add(1)
				if r.Header.Get("Range") != "bytes=0-0" {
					t.Error("expected initial range")
				}
			} else if got != tag {
				t.Errorf("unexpected If-Match %q", got)
			}
			w.Header().Set("X-Dat9-Resource-ID", "published_file_"+id)
			w.Header().Set("X-Dat9-Revision", "5")
			http.ServeContent(w, r, "tool", time.Time{}, strings.NewReader(versions[v]))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	cl := client.New(server.URL, apiKey)
	base, err := core.New(cl, core.Options{RemoteRoot: remoteRoot})
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Options{Extensions: []fs.Handler{base}, AttrTTL: attrTTL, EntryTTL: entryTTL})
	if err != nil {
		t.Fatal(err)
	}
	installPublishedTestRoute(t, f, cl, "/go", false)
	f.publishedOverlayRoutes = false
	f.rootTag = remoteRoot
	base.AttachEvents(f.events)
	now := time.Now()
	f.publishedOpens = &publishedOpenCache{now: func() time.Time { return now }}
	callbacks := &viewRequestFS{inner: f}
	notifier := &viewCacheProbe{}
	switcher, _, _, _ := viewSwitchFixture(t)
	switcher.cfg.Server, switcher.cfg.APIKey = server.URL, apiKey
	switcher.current.fs, switcher.adapter, switcher.baseClient, switcher.notifier = f, callbacks, cl, notifier

	lookup := func(parent uint64, name string) gofuse.EntryOut {
		t.Helper()
		var out gofuse.EntryOut
		if st := callbacks.Lookup(nil, &gofuse.InHeader{NodeId: parent}, name, &out); st != gofuse.OK {
			t.Fatalf("LOOKUP %q: %v", name, st)
		}
		return out
	}
	lookupFile := func(parent uint64) uint64 {
		t.Helper()
		entry := lookup(parent, "tool")
		var out gofuse.AttrOut
		if st := callbacks.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: entry.NodeId}}, &out); st != gofuse.OK {
			t.Fatalf("GETATTR: %v", st)
		}
		if entry.Size != uint64(len(versions[1])) || out.Size != entry.Size {
			t.Fatalf("size from LOOKUP = %d, GETATTR = %d, want %d", entry.Size, out.Size, len(versions[1]))
		}
		if entry.EntryTimeout() != min(entryTTL, attrTTL) || entry.AttrTimeout() != attrTTL || out.Timeout() != attrTTL {
			t.Fatalf("kernel TTLs from LOOKUP = (%v, %v), GETATTR = %v", entry.EntryTimeout(), entry.AttrTimeout(), out.Timeout())
		}
		return entry.NodeId
	}
	open := func(ino uint64) uint64 {
		t.Helper()
		var out gofuse.OpenOut
		h := gofuse.InHeader{NodeId: ino}
		if st := callbacks.Open(nil, &gofuse.OpenIn{InHeader: h}, &out); st != gofuse.OK || out.Fh == 0 {
			t.Fatalf("OPEN: handle %d, status %v", out.Fh, st)
		}
		t.Cleanup(func() { callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: out.Fh}) })
		return out.Fh
	}
	read := func(ino, fd uint64, want string) {
		t.Helper()
		buf := make([]byte, len(want))
		result, st := callbacks.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fd, Size: uint32(len(buf))}, buf)
		if st != gofuse.OK {
			t.Fatalf("READ: %v", st)
		}
		defer result.Done()
		data, st := result.Bytes(buf)
		if st != gofuse.OK || string(data) != want {
			t.Fatalf("READ = %q, %v, want %q", data, st, want)
		}
	}

	oldParent := lookup(gofuse.FUSE_ROOT_ID, "go").NodeId
	oldIno := lookupFile(oldParent)
	readOnlyCaller := gofuse.Caller{Owner: gofuse.Owner{Uid: 65534, Gid: 65534}}
	unreadable := lookup(oldParent, "unreadable")
	unsearchable := lookup(oldParent, "unsearchable")
	behindParent := lookup(unsearchable.NodeId, "tool")
	beforePermissions := requests.Load()
	for _, node := range []gofuse.EntryOut{lookup(oldParent, "unreadable"), lookup(unsearchable.NodeId, "tool")} {
		var out gofuse.OpenOut
		input := &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: node.NodeId, Caller: readOnlyCaller}}
		if st := callbacks.Open(nil, input, &out); st != gofuse.EACCES || out.Fh != 0 {
			t.Fatalf("OPEN without file or ancestor permission: inode = %d, handle = %d, status = %v", node.NodeId, out.Fh, st)
		}
	}
	if unreadable.Mode&0o777 != 0 || unsearchable.Mode&0o111 != 0 || behindParent.Mode&0o444 == 0 || requests.Load() != beforePermissions {
		t.Fatal("cached mode or permission denial changed")
	}
	open(oldIno)
	if probes.Load() != 1 {
		t.Fatalf("first OPEN made %d version probes, want 1", probes.Load())
	}
	initialRequests := requests.Load()
	for _, kind := range []fs.EventKind{fs.EventCheckout, fs.EventUnverified, fs.EventUnverified} {
		f.events.Emit(fs.Event{Kind: kind, Path: "/", WorkspaceOnly: true})
		open(lookupFile(oldParent))
	}
	open(oldIno)
	if got := requests.Load() - initialRequests; got != 0 {
		t.Fatalf("warm OPEN made %d HTTP requests, want zero", got)
	}

	// Drive the callbacks the kernel may send after its metadata TTLs expire.
	firstProbe := now
	now = firstProbe.Add(entryTTL + time.Second)
	open(lookupFile(lookup(gofuse.FUSE_ROOT_ID, "go").NodeId))
	now = firstProbe.Add(48 * time.Hour)
	open(lookupFile(oldParent))
	if got := requests.Load() - initialRequests; got != 0 {
		t.Fatalf("warm daemon LOOKUP, GETATTR and OPEN made %d HTTP requests, want zero", got)
	}
	oldFD := open(oldIno)
	if _, err := replaceFSBindingForTest(switcher, t.Context(), "/go", fixtureFSID, secondFSID); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(notifier.calls, viewCacheEntry{parent: oldIno}) || !slices.Contains(notifier.calls, viewCacheEntry{parent: oldParent, name: "tool"}) {
		t.Fatalf("refresh missed the old inode or dentry: %+v", notifier.calls)
	}
	newIno := lookupFile(lookup(gofuse.FUSE_ROOT_ID, "go").NodeId)
	newFD := open(newIno)
	if newIno == oldIno || probes.Load() != 2 {
		t.Fatalf("new OPEN = inode %d, probes %d, want a new inode and one probe", newIno, probes.Load())
	}
	read(newIno, newFD, versions[2])
	read(oldIno, oldFD, versions[1])

}

func TestPublishedCredentialScope(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		reply  string
		scope  publishedCredentialScope
	}{
		{"verified owner", http.StatusOK, `{"tokens":[]}`, publishedScopeOwner},
		{"FS-scoped API key", http.StatusForbidden, `{"error":"scoped token cannot manage tokens"}`, publishedScopeRestricted},
		{"unverified forbidden", http.StatusForbidden, `{"error":"unknown authorization failure"}`, publishedScopeUnknown},
		{"unverified success", http.StatusOK, `{"status":"ok"}`, publishedScopeUnknown},
		{"malformed token list", http.StatusOK, `{"tokens":"invalid"}`, publishedScopeUnknown},
		{"unavailable", http.StatusServiceUnavailable, `{"error":"unavailable"}`, publishedScopeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const key = "mount-key-placeholder"
			var checks atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/tokens" {
					http.NotFound(w, r)
					return
				}
				checks.Add(1)
				if r.Method != http.MethodGet || r.URL.Query().Get("limit") != "1" ||
					r.Header.Get("Authorization") != "Bearer "+key {
					t.Errorf("credential check did not use the selected key and bounded token query")
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.reply)
			}))
			t.Cleanup(srv.Close)
			cfg := MountConfig{
				Server: srv.URL, APIKey: key, MountPoint: t.TempDir(), CacheDir: t.TempDir(), RemoteRoot: "/",
				Extensions: []string{"core", "cache"}, CacheSize: 1 << 20,
				OmitProcessStateCredentials: true,
			}
			scope := verifyPublishedCredential(t.Context(), cfg)
			if scope != tc.scope || checks.Load() != 1 {
				t.Fatalf("verified scope = %v in %d requests, want %v in one request", scope, checks.Load(), tc.scope)
			}
			rt, err := buildViewRuntime(cfg, client.New(srv.URL, key), "/", "scope-test", mountstate.SwitchBinding{}, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.stop(context.Background()) })
			if rt.fs.bindings != nil || rt.fs.publishedBatch != nil {
				t.Error("ordinary mount enabled published routing")
			}
			// A delegated capability is known restricted without consulting the
			// owner endpoint, regardless of a server's hypothetical response.
			cfg.APIKey, cfg.Token = "", "delegated-placeholder"
			if got := verifyPublishedCredential(t.Context(), cfg); got != publishedScopeRestricted || checks.Load() != 1 {
				t.Errorf("delegated verification = %v, total queries %d", got, checks.Load())
			}
		})
	}
}
