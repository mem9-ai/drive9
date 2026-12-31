//go:build !windows

package fuse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

type publishedControlMock struct {
	base          *v2MockMetaServer
	srv           *httptest.Server
	publishedCaps atomic.Int32
	mainCapsCode  atomic.Int32
	mainCapsErr   atomic.Value
	tokensCode    atomic.Int32
	tokensBody    atomic.Value
	gateOn        atomic.Bool
	gateOnce      sync.Once
	gateEntered   chan struct{}
	gateRelease   chan struct{}
}

func newPublishedControlMock(t *testing.T) *publishedControlMock {
	t.Helper()
	m := &publishedControlMock{
		base:        newV2MockMetaServer(t),
		gateEntered: make(chan struct{}),
		gateRelease: make(chan struct{}),
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *publishedControlMock) setTokenProof(code int, body string) {
	m.tokensCode.Store(int32(code))
	if body != "" {
		m.tokensBody.Store(body)
	}
}

func (m *publishedControlMock) setMainCapsError(status int, code string) {
	m.mainCapsCode.Store(int32(status))
	m.mainCapsErr.Store(code)
}

func (m *publishedControlMock) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/v1/tokens" && r.Method == http.MethodGet:
		code := int(m.tokensCode.Load())
		if code == 0 {
			code = http.StatusOK
		}
		if code != http.StatusOK {
			http.Error(w, "token proof unavailable", code)
			return
		}
		if raw, _ := m.tokensBody.Load().(string); raw != "" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, raw)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"tokens":[]}`)
		return
	case (r.URL.Path == "/v1/fs" || r.URL.Path == "/v1/fs/") && r.Method == http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"entries":[]}`)
		return
	case r.URL.Path == "/v2/meta/capabilities" && m.mainCapsCode.Load() != 0:
		code, _ := m.mainCapsErr.Load().(string)
		if code == "" {
			code = client.V2MetaErrCodeInternal
		}
		writeV2TestErr(w, int(m.mainCapsCode.Load()), code, 11, "main capabilities unavailable")
		return
	case r.URL.Path == "/v2/meta/capabilities" && r.URL.Query().Get("view") == string(client.V2MetaViewPublished):
		m.publishedCaps.Add(1)
		if m.gateOn.Load() {
			m.gateOnce.Do(func() { close(m.gateEntered) })
			select {
			case <-m.gateRelease:
			case <-r.Context().Done():
				return
			}
		}
		driveID := r.URL.Query().Get("drive_id")
		if driveID == "" {
			writeV2TestErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "missing drive_id")
			return
		}
		w.Header().Set(client.V2MetaPublishedFSIDHeader, driveID)
		writeV2TestJSON(w, http.StatusOK, client.V2MetaCapabilitiesResponse{
			DriveID:        driveID,
			View:           client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: driveID},
			BaseRootPath:   "/",
			SupportedViews: []string{string(client.V2MetaViewPublished)},
			RootID:         "root",
			ReadOnly:       true,
			EventSeq:       1,
		})
		return
	case r.URL.Path == "/v2/meta/getattr" && r.Method == http.MethodPost:
		raw, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var req client.V2MetaGetAttrRequest
		if json.Unmarshal(raw, &req) == nil && req.View.Kind == client.V2MetaViewPublished {
			if req.View.DriveID == "" {
				writeV2TestErr(w, http.StatusBadRequest, client.V2MetaErrCodeInvalidArgument, 22, "missing drive_id")
				return
			}
			w.Header().Set(client.V2MetaPublishedFSIDHeader, req.View.DriveID)
			if req.NodeID == "root" {
				writeV2TestJSON(w, http.StatusOK, client.V2MetaGetAttrResponse{Attr: client.V2MetaAttr{
					NodeID: "root", Kind: client.V2MetaKindDir, Mode: 0o755, Nlink: 2, Revision: 1,
				}})
				return
			}
		}
	}
	m.base.serveHTTP(w, r)
}

type bindingRecordingNotifier struct {
	mu      sync.Mutex
	inodes  []uint64
	entries []viewCacheEntry
}

func (n *bindingRecordingNotifier) InodeNotify(node uint64, _, _ int64) gofuse.Status {
	n.mu.Lock()
	n.inodes = append(n.inodes, node)
	n.mu.Unlock()
	return gofuse.OK
}

func (n *bindingRecordingNotifier) EntryNotify(parent uint64, name string) gofuse.Status {
	n.mu.Lock()
	n.entries = append(n.entries, viewCacheEntry{parent: parent, name: name})
	n.mu.Unlock()
	return gofuse.OK
}

func (n *bindingRecordingNotifier) reset() {
	n.mu.Lock()
	n.inodes = nil
	n.entries = nil
	n.mu.Unlock()
}

func (n *bindingRecordingNotifier) snapshot() ([]uint64, []viewCacheEntry) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]uint64(nil), n.inodes...), append([]viewCacheEntry(nil), n.entries...)
}

func newShortFuseTestEnv(t *testing.T) (string, string) {
	t.Helper()
	shortDir, err := os.MkdirTemp("/tmp", "d9fb")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	if err := os.Chmod(shortDir, 0o700); err != nil {
		t.Fatalf("chmod temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
	t.Setenv("XDG_RUNTIME_DIR", shortDir)
	t.Setenv("HOME", shortDir)
	mp := filepath.Join(shortDir, "mnt")
	if err := os.MkdirAll(mp, 0o755); err != nil {
		t.Fatalf("mkdir mountpoint: %v", err)
	}
	return shortDir, mp
}

type v2FSBindingFixture struct {
	t        *testing.T
	mock     *publishedControlMock
	cfg      MountConfig
	scope    string
	mountPt  string
	runtime  *mountRuntime
	v2       *v2RuntimeFS
	adapter  *viewRequestFS
	journal  *mountstate.SwitchJournal
	switcher *mountViewSwitch
	ctrl     *mountControlServer
	notifier *bindingRecordingNotifier
}

func newV2FSBindingFixture(t *testing.T, mutate func(*MountConfig)) *v2FSBindingFixture {
	t.Helper()
	shortDir, mp := newShortFuseTestEnv(t)
	mock := newPublishedControlMock(t)
	cfg := MountConfig{
		Server:                 mock.srv.URL,
		APIKey:                 "owner-key",
		MountPoint:             mp,
		RemoteRoot:             "/",
		CacheDir:               filepath.Join(shortDir, "cache"),
		Exclusive:              true,
		SyncMode:               "strict",
		WritePolicy:            "write-sync",
		WriteCacheFreeRatio:    -1,
		DiskReadCacheFreeRatio: -1,
		DefaultOwner:           &Owner{UID: 1000, GID: 1000},
		startup:                newMountStartupState(false),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	scope, err := mountstate.SwitchScope(
		cfg.Server,
		mountCredentialKind(&cfg)+":"+sha256HexString(mountCredentialSecret(&cfg)),
		"/",
		resolveCanonicalStateMountPoint(mp),
	)
	if err != nil {
		t.Fatalf("SwitchScope: %v", err)
	}
	cl := client.New(mock.srv.URL, cfg.APIKey)
	cl.SetActor("binding-actor")
	rt, err := buildViewRuntime(cfg, cl, "/", "binding-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		_ = rt.stop(context.Background())
		t.Fatalf("runtime = %T, want *v2RuntimeFS", rt.runtimeFS())
	}
	v2.Init2(context.Background())
	if err := v2.StartErr(); err != nil {
		_ = rt.stop(context.Background())
		t.Fatalf("Init2: %v", err)
	}
	journal, err := mountstate.OpenSwitchJournal(filepath.Join(shortDir, "switch.journal"), "mount-1", scope, mountstate.SwitchBinding{})
	if err != nil {
		_ = rt.stop(context.Background())
		t.Fatalf("OpenSwitchJournal: %v", err)
	}
	adapter := &viewRequestFS{inner: v2}
	adapter.selected.Store(&viewRequestTarget{fs: v2, generation: 1})
	notifier := &bindingRecordingNotifier{}
	sw := &mountViewSwitch{
		goos:         "linux",
		cfg:          cfg,
		startup:      cfg.startup,
		baseClient:   cl,
		remoteRoot:   "/",
		actorID:      "binding-actor",
		toolScopeKey: scope,
		journal:      journal,
		adapter:      adapter,
		current:      rt,
		notifier:     notifier,
		fence:        func(context.Context) error { return nil },
		timing:       layerLeaseTiming{renewInterval: 5 * time.Second, callTimeout: 500 * time.Millisecond},
	}
	ctrl, err := startMountViewControlServer(mp, sw)
	if err != nil {
		_ = journal.Close()
		_ = rt.stop(context.Background())
		t.Fatalf("startMountViewControlServer: %v", err)
	}
	t.Cleanup(func() {
		ctrl.Close()
		_ = journal.Close()
		_ = rt.stop(context.Background())
	})
	return &v2FSBindingFixture{
		t: t, mock: mock, cfg: cfg, scope: scope, mountPt: mp,
		runtime: rt, v2: v2, adapter: adapter, journal: journal, switcher: sw, ctrl: ctrl, notifier: notifier,
	}
}

func (f *v2FSBindingFixture) requestBind(path, fsid string) (*mountcontrol.FSBinding, error) {
	resp, err := mountcontrol.RequestFSBindings(context.Background(), f.ctrl.SocketPath(), f.mountPt, &mountcontrol.FSBindingUpdate{Path: path, FSID: fsid})
	if resp == nil {
		return nil, err
	}
	return resp.FSBinding, err
}

func (f *v2FSBindingFixture) requestUnbind(path, expected string) error {
	_, err := mountcontrol.RequestFSBindings(context.Background(), f.ctrl.SocketPath(), f.mountPt, &mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: expected})
	return err
}

func TestInodePublishedFSControlQueryBindUnbind(t *testing.T) {
	ctx := context.Background()
	f := newV2FSBindingFixture(t, nil)

	resp, err := mountcontrol.RequestFSBindings(ctx, f.ctrl.SocketPath(), f.mountPt, nil)
	if err != nil || resp == nil || resp.FSBinding != nil {
		t.Fatalf("query unbound = (%+v, %v)", resp, err)
	}
	bound, err := f.requestBind("/deps/go", "A")
	if err != nil || bound == nil || *bound != (mountcontrol.FSBinding{Path: "/deps/go", FSID: "A"}) {
		t.Fatalf("bind = (%+v, %v)", bound, err)
	}
	if path, fsid, ok := f.v2.publishedFS.ActiveBinding(); !ok || path != "/deps/go" || fsid != "A" {
		t.Fatalf("live binding = (%q, %q, %v)", path, fsid, ok)
	}
	state, err := mountstate.ReadFSBinding(f.scope)
	if err != nil || state == nil || state.Path != "/deps/go" || state.FSID != "A" {
		t.Fatalf("persisted binding = (%+v, %v)", state, err)
	}
	inodes, entries := f.notifier.snapshot()
	if !slicesContainsUint64(inodes, gofuse.FUSE_ROOT_ID) {
		t.Fatalf("bind did not invalidate root: inodes=%v entries=%v", inodes, entries)
	}
	if !slicesContainsEntry(entries, viewCacheEntry{parent: gofuse.FUSE_ROOT_ID, name: "deps"}) {
		t.Fatalf("bind did not invalidate root/deps entry: entries=%v", entries)
	}

	target := f.v2.publishedFS.ActiveTarget()
	if target == nil {
		t.Fatal("bind did not install a target")
	}
	gen := target.Generation()
	capCount := f.mock.publishedCaps.Load()
	f.notifier.reset()
	bound, err = f.requestBind("/deps/go", "A")
	if err != nil || bound == nil || *bound != (mountcontrol.FSBinding{Path: "/deps/go", FSID: "A"}) {
		t.Fatalf("D7 rebind = (%+v, %v)", bound, err)
	}
	if f.v2.publishedFS.ActiveTarget() != target || target.Generation() != gen {
		t.Fatal("D7 replaced the live target")
	}
	if f.mock.publishedCaps.Load() != capCount+1 {
		t.Fatalf("D7 fresh probe count = %d, want %d", f.mock.publishedCaps.Load(), capCount+1)
	}
	if inodes, entries := f.notifier.snapshot(); len(inodes) != 0 || len(entries) != 0 {
		t.Fatalf("D7 invalidated caches: inodes=%v entries=%v", inodes, entries)
	}
	pause, err := f.adapter.admission.pause()
	if err != nil {
		t.Fatalf("pause admission: %v", err)
	}
	d7Done := make(chan error, 1)
	go func() {
		_, err := f.requestBind("/deps/go", "A")
		d7Done <- err
	}()
	select {
	case err := <-d7Done:
		if err != nil {
			_ = pause.resume()
			t.Fatalf("D7 bind while admission paused: %v", err)
		}
	case <-time.After(2 * time.Second):
		_ = pause.resume()
		t.Fatal("D7 bind waited for admission pause")
	}
	if err := pause.resume(); err != nil {
		t.Fatalf("resume admission after D7: %v", err)
	}

	if _, err := f.requestBind("/other", "B"); err == nil {
		t.Fatal("conflicting bind succeeded")
	} else {
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "conflict" {
			t.Fatalf("conflicting bind err = %v (%T), want conflict", err, err)
		}
	}
	if err := f.requestUnbind("/deps/go", "B"); err == nil {
		t.Fatal("unbind with wrong expected fs_id succeeded")
	} else {
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "conflict" {
			t.Fatalf("wrong expected unbind err = %v (%T), want conflict", err, err)
		}
	}

	f.notifier.reset()
	if err := f.requestUnbind("/deps/go", "A"); err != nil {
		t.Fatalf("unbind: %v", err)
	}
	if _, _, ok := f.v2.publishedFS.ActiveBinding(); ok {
		t.Fatal("binding remained live after unbind")
	}
	if state, err := mountstate.ReadFSBinding(f.scope); err != nil || state != nil {
		t.Fatalf("state after unbind = (%+v, %v), want removed", state, err)
	}
	inodes, entries = f.notifier.snapshot()
	if !slicesContainsUint64(inodes, gofuse.FUSE_ROOT_ID) || !slicesContainsEntry(entries, viewCacheEntry{parent: gofuse.FUSE_ROOT_ID, name: "deps"}) {
		t.Fatalf("unbind did not invalidate root/deps: inodes=%v entries=%v", inodes, entries)
	}

	resp, err = mountcontrol.RequestFSBindings(ctx, f.ctrl.SocketPath(), f.mountPt, nil)
	if err != nil || resp == nil || resp.FSBinding != nil {
		t.Fatalf("query after unbind = (%+v, %v)", resp, err)
	}
}

func slicesContainsUint64(values []uint64, want uint64) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func slicesContainsEntry(values []viewCacheEntry, want viewCacheEntry) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func TestInodePublishedFSControlD8AndShadowedOldDir(t *testing.T) {
	ctx := context.Background()
	f := newV2FSBindingFixture(t, nil)
	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 1}
	var depsOut, goOut gofuse.EntryOut
	if st := f.v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: gofuse.FUSE_ROOT_ID, Caller: caller}, Mode: 0o755}, "deps", &depsOut); st != gofuse.OK {
		t.Fatalf("Mkdir deps = %v", st)
	}
	if st := f.v2.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: depsOut.NodeId, Caller: caller}, Mode: 0o755}, "go", &goOut); st != gofuse.OK {
		t.Fatalf("Mkdir go = %v", st)
	}
	var fileOut gofuse.CreateOut
	if st := f.v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: goOut.NodeId, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
	}, "in.txt", &fileOut); st != gofuse.OK {
		t.Fatalf("Create in.txt = %v", st)
	}
	if _, err := f.requestBind("/deps/go", "A"); err == nil {
		t.Fatal("bind with writable handle under P succeeded")
	} else {
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "busy" {
			t.Fatalf("D8 busy err = %v (%T), want busy", err, err)
		}
	}
	if _, _, ok := f.v2.publishedFS.ActiveBinding(); ok {
		t.Fatal("D8-busy bind installed a route")
	}
	f.v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fileOut.NodeId, Caller: caller}, Fh: fileOut.Fh})

	var roOut gofuse.OpenOut
	if st := f.v2.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: fileOut.NodeId, Caller: caller}, Flags: uint32(syscall.O_RDONLY)}, &roOut); st != gofuse.OK {
		t.Fatalf("Open read-only Main file = %v", st)
	}
	var dirOut gofuse.OpenOut
	if st := f.v2.OpenDir(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: goOut.NodeId, Caller: caller}}, &dirOut); st != gofuse.OK {
		t.Fatalf("OpenDir old Main P = %v", st)
	}
	if _, err := f.requestBind("/deps/go", "A"); err != nil {
		t.Fatalf("bind with read-only handles = %v", err)
	}

	var blocked gofuse.CreateOut
	if st := f.v2.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: goOut.NodeId, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
	}, "late.txt", &blocked); st != gofuse.EROFS {
		t.Fatalf("Create through shadowed old Main dir = %v, want EROFS", st)
	}
	f.v2.ReleaseDir(&gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: goOut.NodeId, Caller: caller}, Fh: dirOut.Fh})
	f.v2.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fileOut.NodeId, Caller: caller}, Fh: roOut.Fh})
	if err := f.requestUnbind("/deps/go", "A"); err != nil {
		t.Fatalf("unbind: %v", err)
	}
	_ = ctx
}

func TestInodePublishedFSControlStateWriteFailureAndAdmissionWait(t *testing.T) {
	f := newV2FSBindingFixture(t, nil)
	statePath := filepath.Join(os.Getenv("XDG_RUNTIME_DIR"), "drive9-fs-bindings-"+f.scope+".json")
	if err := os.MkdirAll(statePath, 0o700); err != nil {
		t.Fatalf("create blocking state directory: %v", err)
	}
	if _, err := f.requestBind("/deps/go", "A"); err == nil {
		t.Fatal("bind succeeded despite unwritable state path")
	} else {
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "conflict" {
			t.Fatalf("state write failure err = %v (%T), want conflict", err, err)
		}
	}
	if _, _, ok := f.v2.publishedFS.ActiveBinding(); ok {
		t.Fatal("state write failure installed a live binding")
	}
	if err := os.RemoveAll(statePath); err != nil {
		t.Fatalf("remove blocking state directory: %v", err)
	}

	leave, err := f.adapter.admission.enter()
	if err != nil {
		t.Fatalf("enter admission: %v", err)
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(leave) }
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := f.requestBind("/deps/go", "A")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("bind completed while admission callback was active: %v", err)
	case <-time.After(40 * time.Millisecond):
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bind after admission release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("bind did not resume after admission released")
	}
	if path, fsid, ok := f.v2.publishedFS.ActiveBinding(); !ok || path != "/deps/go" || fsid != "A" {
		t.Fatalf("binding after admission release = (%q, %q, %v)", path, fsid, ok)
	}
	if err := os.Remove(statePath); err != nil {
		t.Fatalf("remove state file before unbind failure: %v", err)
	}
	if err := os.Mkdir(statePath, 0o700); err != nil {
		t.Fatalf("create blocking state directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(statePath, "keep"), []byte("x"), 0o600); err != nil {
		t.Fatalf("populate blocking state directory: %v", err)
	}
	if err := f.requestUnbind("/deps/go", "A"); err == nil {
		t.Fatal("unbind succeeded despite state removal failure")
	} else {
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "conflict" {
			t.Fatalf("state removal failure err = %v (%T), want conflict", err, err)
		}
	}
	if path, fsid, ok := f.v2.publishedFS.ActiveBinding(); !ok || path != "/deps/go" || fsid != "A" {
		t.Fatalf("state removal failure dropped live binding: (%q, %q, %v)", path, fsid, ok)
	}
	if err := os.RemoveAll(statePath); err != nil {
		t.Fatalf("remove blocking state directory: %v", err)
	}
	if err := f.requestUnbind("/deps/go", "A"); err != nil {
		t.Fatalf("unbind after state cleanup: %v", err)
	}
}

func TestInodePublishedFSControlD7ProbeConcurrentUnbind(t *testing.T) {
	f := newV2FSBindingFixture(t, nil)
	if _, err := f.requestBind("/deps/go", "A"); err != nil {
		t.Fatalf("initial bind: %v", err)
	}
	f.mock.gateOn.Store(true)
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(f.mock.gateRelease) }) }
	defer releaseGate()

	done := make(chan error, 1)
	go func() {
		_, err := f.requestBind("/deps/go", "A")
		done <- err
	}()
	select {
	case <-f.mock.gateEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("D7 probe did not reach published capabilities")
	}
	if err := f.requestUnbind("/deps/go", "A"); err != nil {
		t.Fatalf("concurrent unbind: %v", err)
	}
	releaseGate()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("D7 probe succeeded after concurrent unbind")
		}
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "conflict" {
			t.Fatalf("D7 concurrent change err = %v (%T), want conflict", err, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("D7 probe did not finish after gate release")
	}
	if _, _, ok := f.v2.publishedFS.ActiveBinding(); ok {
		t.Fatal("concurrent D7 probe resurrected the binding")
	}
	if state, err := mountstate.ReadFSBinding(f.scope); err != nil || state != nil {
		t.Fatalf("state after concurrent D7/unbind = (%+v, %v), want removed", state, err)
	}
}

func TestInodePublishedFSBindingCachePlan(t *testing.T) {
	v2 := &v2RuntimeFS{kernelEntries: make(map[uint64]map[viewCacheEntry]struct{})}
	add := func(child, parent uint64, name string) {
		if v2.kernelEntries[child] == nil {
			v2.kernelEntries[child] = make(map[viewCacheEntry]struct{})
		}
		v2.kernelEntries[child][viewCacheEntry{parent: parent, name: name}] = struct{}{}
	}
	add(10, gofuse.FUSE_ROOT_ID, "deps")
	add(20, 10, "go")
	add(30, 20, "child")

	plan, stale := v2.bindingCachePlan("/deps/go", []uint64{10, 40}, []uint64{50})
	for _, want := range []uint64{gofuse.FUSE_ROOT_ID, 10, 20, 40, 50} {
		if !slicesContainsUint64(plan.inodes, want) {
			t.Fatalf("cache plan inodes = %v, want %d", plan.inodes, want)
		}
	}
	if slicesContainsUint64(plan.inodes, 30) {
		t.Fatalf("cache plan descended into P subtree: %v", plan.inodes)
	}
	for _, want := range []viewCacheEntry{{parent: gofuse.FUSE_ROOT_ID, name: "deps"}, {parent: 10, name: "go"}} {
		if !slicesContainsEntry(plan.entries, want) {
			t.Fatalf("cache plan entries = %v, want %+v", plan.entries, want)
		}
	}
	for _, want := range []uint64{gofuse.FUSE_ROOT_ID, 10, 40} {
		if !slicesContainsUint64(stale, want) {
			t.Fatalf("stale dirs = %v, want %d", stale, want)
		}
	}
	for _, notWant := range []uint64{20, 30, 50} {
		if slicesContainsUint64(stale, notWant) {
			t.Fatalf("stale dirs = %v, must not contain P or descendants (%d)", stale, notWant)
		}
	}
}

func TestInodePublishedFSControlNonFuseAndLayerRejected(t *testing.T) {
	t.Run("non-fuse control server", func(t *testing.T) {
		_, mp := newShortFuseTestEnv(t)
		ctrl, err := startMountControlServer(mp, "", nil)
		if err != nil {
			t.Fatalf("startMountControlServer: %v", err)
		}
		t.Cleanup(ctrl.Close)
		_, err = mountcontrol.RequestFSBindings(context.Background(), ctrl.SocketPath(), mp, nil)
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "unsupported" {
			t.Fatalf("non-FUSE fs binding err = %v (%T), want unsupported", err, err)
		}
	})

	t.Run("layer view", func(t *testing.T) {
		f := newV2FSBindingFixture(t, nil)
		f.runtime.binding.LayerID = "layer_01j00000000000000000000001"
		_, err := mountcontrol.RequestFSBindings(context.Background(), f.ctrl.SocketPath(), f.mountPt, nil)
		var bindingErr *mountcontrol.FSBindingError
		if !errors.As(err, &bindingErr) || bindingErr.Kind != "unsupported" {
			t.Fatalf("layer fs binding err = %v (%T), want unsupported", err, err)
		}
	})

	t.Run("live binding rejects layer switch", func(t *testing.T) {
		f := newV2FSBindingFixture(t, nil)
		if _, err := f.requestBind("/deps/go", "A"); err != nil {
			t.Fatalf("bind: %v", err)
		}
		status, err := mountcontrol.RequestStatus(context.Background(), f.ctrl.SocketPath(), 5*time.Second)
		if err != nil {
			t.Fatalf("RequestStatus: %v", err)
		}
		_, err = mountcontrol.RequestSwitch(context.Background(), f.ctrl.SocketPath(), mountcontrol.SwitchRequest{
			MountID:            status.MountID,
			OperationID:        "live-binding-reject-layer",
			ExpectedGeneration: status.Generation,
			Layer:              "layer_01j00000000000000000000001",
		})
		var switchErr *mountcontrol.SwitchError
		if !errors.As(err, &switchErr) || switchErr.Code != mountcontrol.CodeSwitchUnsupported {
			t.Fatalf("layer switch while bound = %v, want %s", err, mountcontrol.CodeSwitchUnsupported)
		}
	})
}

func TestPublishedCompletedLayerReplay(t *testing.T) {
	f := newV2FSBindingFixture(t, nil)
	snap := f.journal.Snapshot()
	layer := "layer_01j00000000000000000000001"
	for _, op := range []struct {
		id     string
		target mountstate.SwitchBinding
	}{
		{"to-layer", mountstate.SwitchBinding{LayerID: layer, ReadOnly: true}},
		{"back-main", mountstate.SwitchBinding{}},
	} {
		if _, _, err := f.journal.Decide(op.id, f.journal.Snapshot().Generation, op.target); err != nil {
			t.Fatal(err)
		}
		if _, err := f.journal.Complete(op.id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.requestBind("/deps/go", "A"); err != nil {
		t.Fatal(err)
	}
	resp := f.switcher.apply(t.Context(), mountcontrol.SwitchRequest{MountID: snap.MountID, OperationID: "to-layer", ExpectedGeneration: snap.Generation, Layer: layer})
	if resp.Receipt == nil || resp.Receipt.State != mountstate.SwitchDone || resp.Receipt.Target.LayerID != layer {
		t.Fatalf("replay: %+v", resp)
	}
}

func TestInodePublishedFSControlPaths(t *testing.T) {
	for _, mode := range []string{"plain", "overlay", "readonly"} {
		t.Run(mode, func(t *testing.T) {
			f := newV2FSBindingFixture(t, func(cfg *MountConfig) {
				if mode != "plain" {
					cfg.Profile = "coding-agent"
					cfg.LocalRoot = t.TempDir()
				}
				if mode == "readonly" {
					cfg.ReadOnly = true
					cfg.startup = newMountStartupState(true)
				}
			})
			query := func(paths ...string) (*mountcontrol.StatusResponse, error) {
				return mountcontrol.RequestFSBindings(t.Context(), f.ctrl.SocketPath(), f.mountPt, nil, paths...)
			}
			want := "local-only"
			if mode == "plain" {
				want = "remote-persistent"
			}
			resp, err := query("/node_modules")
			if err != nil || resp.FSBinding != nil || resp.Paths[0].Storage != want {
				t.Fatalf("unbound %v %v", resp, err)
			}
			if mode == "readonly" {
				if _, err = f.v2.publishedFS.Symlink(t.Context(), inofs.RootIno, "node_modules", "/target"); !errors.Is(err, inofs.ErrReadOnly) {
					t.Fatalf("readonly link: %v", err)
				}
			}
			if _, err = f.requestBind("/.deps", "A"); err != nil {
				t.Fatal(err)
			}
			target := f.v2.publishedFS.ActiveTarget()
			resp, err = query("/node_modules", "/.deps", "/.deps/node_modules", "/.deps2", "/node_modules")
			if err != nil || resp.FSBinding == nil || resp.FSBinding.FSID != "A" {
				t.Fatalf("bound %v %v", resp, err)
			}
			for i, storage := range []string{want, "published", "published", "remote-persistent", want} {
				if resp.Paths[i].Storage != storage {
					t.Errorf("row %d: %+v", i, resp.Paths[i])
				}
			}
			if resp, err = query("/node_modules", "/missing/node_modules", "/src"); err == nil || resp != nil && len(resp.Paths) > 0 {
				t.Fatalf("partial %v %v", resp, err)
			}
			if f.v2.publishedFS.ActiveTarget() != target || f.mock.base.remoteMutations.Load() != 0 {
				t.Fatal("status changed mount")
			}
		})
	}
}
