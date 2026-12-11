//go:build linux || darwin

package fuse

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedHotOpenAcrossBindingRefresh(t *testing.T) {
	const (
		remoteRoot = "/deps"
		binding    = remoteRoot + "/go"
		file       = binding + "/tool"
		apiKey     = "consumer-key"
		tenant     = "consumer-C"
		contextKey = "X-Drive9-Read-Context"
		attrTTL    = 3 * time.Second
		entryTTL   = 5 * time.Second
	)
	versions := [...]string{"", "old-1234", "new-5678", "new-abcd"}
	var version, requests, probes atomic.Int32
	var delayNextProbe, expireL1 atomic.Bool
	probeStarted, releaseProbe := make(chan struct{}), make(chan struct{})
	unblockProbe := sync.OnceFunc(func() { close(releaseProbe) })
	defer unblockProbe()
	version.Store(1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if got := r.Header.Get("Authorization"); got != "Bearer "+apiKey {
			t.Errorf("%s %s used the wrong consumer credential", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		v := version.Load()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			_, _ = io.WriteString(w, `{"tenant_id":"`+tenant+`"}`)
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+binding:
			if v == 0 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365") // 0555
			w.Header().Set("X-Dat9-Resource-ID", "bound_dir_"+strconv.Itoa(int(v)))
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+file:
			w.Header().Set("X-Dat9-Mode", "292") // 0444
			w.Header().Set("X-Dat9-Resource-ID", "bound_file_"+strconv.Itoa(int(v)))
			w.Header().Set("X-Dat9-Revision", "5")
			w.Header().Set("Content-Length", strconv.Itoa(len(versions[v])))
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+binding+"/unreadable":
			w.Header().Set("X-Dat9-Mode", "0")
			w.Header().Set("X-Dat9-Resource-ID", "bound_unreadable")
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+binding+"/unsearchable":
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "292") // 0444
			w.Header().Set("X-Dat9-Resource-ID", "bound_unsearchable")
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+binding+"/unsearchable/tool":
			w.Header().Set("X-Dat9-Mode", "292") // 0444
			w.Header().Set("X-Dat9-Resource-ID", "bound_in_unsearchable")
		case r.Method == http.MethodGet && r.URL.Path == "/v1/fs"+file:
			switch token := r.Header.Get(contextKey); token {
			case "new":
				probes.Add(1)
				if got := r.Header.Get("Range"); got != "bytes=0-0" {
					t.Errorf("version probe range = %q, want bytes=0-0", got)
				}
				if delayNextProbe.Swap(false) {
					close(probeStarted)
					select {
					case <-releaseProbe:
					case <-r.Context().Done():
						return
					}
				}
			case "original-1":
				if expireL1.Load() {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				v = 1
			case "original-2":
				v = 2
			case "original-3":
				v = 3
			default:
				t.Errorf("unexpected read context %q", token)
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			id := strconv.Itoa(int(v))
			w.Header().Set(contextKey, "original-"+id)
			w.Header().Set("X-Dat9-Resource-ID", "bound_file_"+id)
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
	f.rootTag, f.publishedReadClient = remoteRoot, cl
	base.AttachEvents(f.events)
	now := time.Now()
	f.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: func() time.Time { return now }}
	callbacks := &viewRequestFS{inner: f}
	notifier := &viewCacheProbe{}
	switcher := &mountViewSwitch{baseClient: cl, remoteRoot: remoteRoot, adapter: callbacks, current: &mountRuntime{fs: f}, notifier: notifier}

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
	open(oldIno)
	if got := requests.Load() - initialRequests; got != 0 {
		t.Fatalf("warm OPEN made %d HTTP requests, want zero", got)
	}

	// Drive the callbacks the kernel may send after its metadata TTLs expire.
	firstProbe := now
	now = firstProbe.Add(entryTTL + time.Second)
	open(lookupFile(lookup(gofuse.FUSE_ROOT_ID, "go").NodeId))
	now = firstProbe.Add(stagingPublishedReadWindow - minPublishedOpenRemaining)
	open(lookupFile(oldParent))
	if got := requests.Load() - initialRequests; got != 0 {
		t.Fatalf("warm daemon LOOKUP, GETATTR and OPEN made %d HTTP requests, want zero", got)
	}
	now = now.Add(time.Nanosecond)
	open(lookupFile(oldParent))
	if got := requests.Load() - initialRequests; got != 1 || probes.Load() != 2 {
		t.Fatalf("after reuse cutoff, made %d requests and %d probes, want one version probe only", got, probes.Load()-1)
	}
	oldIno = lookupFile(oldParent)
	oldFD := open(oldIno)
	if got := requests.Load() - initialRequests; got != 1 {
		t.Fatalf("freshly renewed context made %d extra requests", got-1)
	}

	version.Store(2)
	refresh := mountcontrol.BindingRefreshRequest{
		BindingRefreshScope: mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(server.URL), Path: binding},
		TenantID:            tenant,
	}
	if err := switcher.refreshLayerBinding(t.Context(), refresh); err != nil {
		t.Fatalf("refresh binding: %v", err)
	}
	if !slices.Contains(notifier.calls, viewCacheEntry{parent: oldIno}) || !slices.Contains(notifier.calls, viewCacheEntry{parent: oldParent, name: "tool"}) {
		t.Fatalf("refresh missed the old inode or dentry: %+v", notifier.calls)
	}
	newIno := lookupFile(lookup(gofuse.FUSE_ROOT_ID, "go").NodeId)
	newFD := open(newIno)
	if newIno == oldIno || probes.Load() != 3 {
		t.Fatalf("new OPEN = inode %d, probes %d, want a new inode and one probe", newIno, probes.Load())
	}
	read(newIno, newFD, versions[2])
	read(oldIno, oldFD, versions[1])

	// Hold the next cold probe on L2 while a committed L3 refresh pauses admission.
	now = now.Add(24 * time.Minute)
	delayNextProbe.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type openResult struct {
		handle uint64
		status gofuse.Status
	}
	opened := make(chan openResult, 1)
	go func() {
		var out gofuse.OpenOut
		status := callbacks.Open(ctx.Done(), &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: newIno}}, &out)
		opened <- openResult{out.Fh, status}
	}()
	select {
	case <-probeStarted:
	case result := <-opened:
		t.Fatalf("OPEN returned before the delayed probe: %+v", result)
	case <-ctx.Done():
		t.Fatal("OPEN did not reach the delayed probe")
	}
	notifier.inode = func(uint64) gofuse.Status { return gofuse.EIO }
	version.Store(3)
	refreshed := make(chan error, 1)
	go func() { refreshed <- switcher.refreshLayerBinding(ctx, refresh) }()
	waitFor(t, 3*time.Second, func() bool {
		callbacks.admission.mu.Lock()
		defer callbacks.admission.mu.Unlock()
		return callbacks.admission.paused != nil
	})
	unblockProbe()
	select {
	case result := <-opened:
		if result.handle != 0 || result.status != gofuse.Status(syscall.ESTALE) {
			t.Fatalf("delayed OPEN = %+v, want ESTALE without a handle", result)
		}
	case <-ctx.Done():
		t.Fatal("delayed OPEN did not return")
	}
	select {
	case err := <-refreshed:
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("refresh = %v, want kernel notification EIO", err)
		}
	case <-ctx.Done():
		t.Fatal("failed refresh did not return")
	}

	before := probes.Load()
	currentIno := lookupFile(lookup(gofuse.FUSE_ROOT_ID, "go").NodeId)
	currentFD := open(currentIno)
	open(currentIno)
	if currentIno == newIno || probes.Load()-before != 2 {
		t.Fatalf("after failed refresh, inode = %d and %d probes, want the current inode and a probe per OPEN", currentIno, probes.Load()-before)
	}
	read(currentIno, currentFD, versions[3])
	read(newIno, newFD, versions[2])

	notifier.inode = nil
	version.Store(0)
	if err := switcher.refreshLayerBinding(t.Context(), refresh); err != nil {
		t.Fatalf("refresh after unbind: %v", err)
	}
	var missing gofuse.EntryOut
	if st := callbacks.Lookup(nil, &gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID}, "go", &missing); st != gofuse.ENOENT {
		t.Fatalf("LOOKUP after unbind = %v, want ENOENT", st)
	}
	read(currentIno, currentFD, versions[3])

	expireL1.Store(true)
	beforeExpiry := probes.Load()
	buf := make([]byte, 1)
	_, st := callbacks.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: oldIno}, Fh: oldFD, Offset: 2, Size: 1}, buf)
	if st != gofuse.Status(syscall.ESTALE) || probes.Load() != beforeExpiry {
		t.Fatalf("READ with expired context = %v at %d probes, want ESTALE and %d probes", st, probes.Load(), beforeExpiry)
	}
}

func TestPublishedCredentialScopeControlsDirectoryProbesAndStaging(t *testing.T) {
	t.Setenv(stagingPublishedSmallBindingEnv, "/deps/go")
	t.Setenv(mountstate.StagingPublishedOpenEnv, "1")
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
			cfg.credentialScope = verifyPublishedCredential(t.Context(), cfg)
			if cfg.credentialScope != tc.scope || checks.Load() != 1 {
				t.Fatalf("verified scope = %v in %d requests, want %v in one request", cfg.credentialScope, checks.Load(), tc.scope)
			}
			rt, err := buildViewRuntime(cfg, client.New(srv.URL, key), "/", "scope-test", mountstate.SwitchBinding{}, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.stop(context.Background()) })
			entry := &InodeEntry{ProjectedDir: true}
			if got := rt.fs.publishedDirectoryCandidate("/deps/go", entry); got != (tc.scope != publishedScopeRestricted) {
				t.Errorf("projected-directory binding probe eligibility = %t with scope %v", got, tc.scope)
			}
			if got := rt.fs.publishedBatch != nil; got != (tc.scope == publishedScopeOwner) {
				t.Errorf("published batch enabled = %t with scope %v", got, tc.scope)
			}
			record, err := registerBindingWorker(cfg, srv.URL)
			if record != "" {
				t.Cleanup(func() { _ = os.Remove(record) })
			}
			if err != nil || (record != "") != (tc.scope == publishedScopeOwner) {
				t.Errorf("worker registration = %q, %v with scope %v", record, err, tc.scope)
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

func TestPublishedWorkerRegistrationRequiresStagingOptIn(t *testing.T) {
	cfg := MountConfig{
		MountPoint:                  t.TempDir(),
		RemoteRoot:                  "/",
		OmitProcessStateCredentials: true,
		credentialScope:             publishedScopeOwner,
	}
	const server = "https://staging-registration-test.invalid"

	t.Setenv(mountstate.StagingPublishedOpenEnv, "")
	record, err := registerBindingWorker(cfg, server)
	if record != "" {
		t.Cleanup(func() { _ = os.Remove(record) })
	}
	if err != nil || record != "" {
		t.Fatalf("default registration = %q, %v, want no registration", record, err)
	}

	t.Setenv(mountstate.StagingPublishedOpenEnv, "1")
	stagingRecord, err := registerBindingWorker(cfg, server)
	if err != nil || stagingRecord == "" {
		t.Fatalf("opted-in registration = %q, %v", stagingRecord, err)
	}
	t.Cleanup(func() { _ = os.Remove(stagingRecord) })
}
