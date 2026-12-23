package fuse

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestMountWriteStateTemporaryBlockReopensAndPublishIsPermanent(t *testing.T) {
	s := newMountWriteState(false)
	if s.writesBlocked() {
		t.Fatal("active mount started blocked")
	}
	s.observe("publishing")
	if !s.writesBlocked() {
		t.Fatal("publishing mount admitted writes")
	}
	s.observe("active")
	if s.writesBlocked() {
		t.Fatal("failed publication did not reopen the originally writable mount")
	}
	s.observe("published")
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.observe("active")
		}()
	}
	wg.Wait()
	if !s.writesBlocked() {
		t.Fatal("published state regressed to active")
	}
}

func TestMountWriteStatePreservesOriginalReadOnly(t *testing.T) {
	s := newMountWriteState(true)
	s.observe("active")
	if !s.writesBlocked() {
		t.Fatal("originally read-only mount admitted writes")
	}
	s.observe("published")
	s.observe("active")
	if !s.writesBlocked() {
		t.Fatal("published read-only state regressed")
	}
}

func TestMountWriteStateRefreshAndReadOnlyError(t *testing.T) {
	var status atomic.Value
	status.Store("active")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/status" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"status":"` + status.Load().(string) + `","tenant_id":"A"}`))
	}))
	defer srv.Close()
	s := newMountWriteState(false)
	cl := client.New(srv.URL, "")
	s.refresh(context.Background(), cl)
	if s.writesBlocked() {
		t.Fatal("active refresh left mount blocked")
	}
	status.Store("published")
	s.refresh(context.Background(), cl)
	if !s.writesBlocked() {
		t.Fatal("published refresh did not block")
	}
	status.Store("active")
	s.refresh(context.Background(), cl)
	if !s.writesBlocked() {
		t.Fatal("published refresh reopened on a stale active response")
	}
	if !isFSReadOnlyError(&client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY"}) {
		t.Fatal("FS_READ_ONLY was not recognized")
	}
	if isFSReadOnlyError(errors.New("FS_READ_ONLY")) {
		t.Fatal("plain text was treated as a typed read-only refusal")
	}
}

func TestPublishedWritesBlockedAtFacade(t *testing.T) {
	f := &FS{writeState: newMountWriteState(false)}
	f.writeState.observe("publishing")
	for _, op := range []*fs.Op{
		{Kind: fs.OpWrite, Path: "/f"},
		{Kind: fs.OpUnlink, Path: "/f"},
		{Kind: fs.OpMkdir, Path: "/d"},
		{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY)},
	} {
		_, err := f.dispatchErr(context.Background(), op)
		if got := fs.StatusOf(err); got != gofuse.Status(syscall.EROFS) {
			t.Errorf("%s errno=%v want EROFS", op.Kind, got)
		}
	}
}

type publishedUnlinkGuardSpy struct {
	fs.HandlerFunc
	prepared atomic.Int32
}

func (s *publishedUnlinkGuardSpy) PrepareOpenUnlink(string, string) (func(func() bool) error, func(func() bool, func() bool) error, func(), func(), func() bool) {
	s.prepared.Add(1)
	return nil, nil, nil, nil, nil
}

func TestPublishedReadOnlyUnlinkRefusesOpenHandleBeforeWAL(t *testing.T) {
	for _, stateName := range []string{"publishing", "published"} {
		t.Run(stateName, func(t *testing.T) {
			core := newMemCore()
			core.paths["/held"] = &memEntry{data: []byte("accepted locally"), mode: 0o644}
			spy := &publishedUnlinkGuardSpy{HandlerFunc: func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				return next(ctx, op)
			}}
			f := newTestFS(t, core, spy)
			f.defaultPermissions = true
			f.writeState = newMountWriteState(false)

			var entry gofuse.EntryOut
			if st := f.Lookup(nil, rootHeader(), "held", &entry); st != gofuse.OK {
				t.Fatalf("lookup = %v", st)
			}
			var opened gofuse.OpenOut
			if st := f.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: entry.NodeId}, Flags: syscall.O_RDWR}, &opened); st != gofuse.OK {
				t.Fatalf("open = %v", st)
			}
			f.writeState.observe(stateName)

			if st := f.Unlink(nil, rootHeader(), "held"); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("open-FD unlink = %v, want EROFS", st)
			}
			if got := spy.prepared.Load(); got != 0 {
				t.Fatalf("writeback PrepareOpenUnlink called %d times after EROFS", got)
			}
			if f.isDeferredUnlink("/held") {
				t.Fatal("EROFS left a deferred unlink behind")
			}
			if _, ok := f.inodes.GetInode("/held"); !ok {
				t.Fatal("EROFS removed the live inode")
			}
			if !f.openIdx.HasOpenPath("/held") {
				t.Fatal("EROFS removed the open descriptor")
			}
			if stateName == "publishing" {
				// The publication may still roll back; the already-refused
				// unlink must not come back to life on close.
				f.writeState.observe("active")
				if f.publishedWritesBlocked() {
					t.Fatal("publishing rollback did not reopen the originally writable mount")
				}
			}
			f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: entry.NodeId}, Fh: opened.Fh})
			if f.isDeferredUnlink("/held") {
				t.Fatal("release executed an unlink that was refused with EROFS")
			}
			if _, ok := core.get("/held"); !ok {
				t.Fatal("close after an EROFS unlink removed the remote file")
			}
			if got := spy.prepared.Load(); got != 0 {
				t.Fatalf("close after EROFS called PrepareOpenUnlink %d times", got)
			}
			if _, ok := f.inodes.GetInode("/held"); !ok {
				t.Fatal("close removed the inode after an EROFS unlink")
			}
		})
	}
}

func newWriteStateStatusServer(t *testing.T, status *atomic.Value) *client.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/status" {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"status":"` + status.Load().(string) + `","max_upload_bytes":1024,"inline_threshold":16}`))
	}))
	t.Cleanup(srv.Close)
	return client.New(srv.URL, "key")
}

func TestPublishedDeferredUnlinkRollbackRetriesCleanup(t *testing.T) {
	backend := newMemCore()
	f := newTestFS(t, backend)
	f.defaultPermissions = true
	f.attachWriteState(newMountWriteState(false))
	var status atomic.Value
	status.Store("active")
	cl := newWriteStateStatusServer(t, &status)

	original := createUnlinkFixture(t, f, "same")
	if !f.isDeferredUnlink("/same") {
		t.Fatal("open-FD unlink was not deferred")
	}
	if _, ok := backend.get("/same"); !ok {
		t.Fatal("an open-FD unlink reached the remote before its last close")
	}
	status.Store("publishing")
	f.writeState.refresh(t.Context(), cl)
	if !f.publishedWritesBlocked() {
		t.Fatal("publishing did not close the write gate")
	}
	releaseUnlinkFixture(f, original)
	if !f.isDeferredUnlink("/same") {
		t.Fatal("blocked last close dropped the deferred unlink")
	}
	if _, ok := backend.get("/same"); !ok {
		t.Fatal("blocked last close accidentally deleted the remote file")
	}

	status.Store("active")
	f.writeState.refresh(t.Context(), cl)
	waitFor(t, 3*time.Second, func() bool { return !f.isDeferredUnlink("/same") })
	if _, ok := backend.get("/same"); ok {
		t.Fatal("rollback to active did not eventually clean up the deferred unlink")
	}
	var out gofuse.EntryOut
	if st := f.Lookup(nil, rootHeader(), "same", &out); st != gofuse.ENOENT {
		t.Fatalf("lookup after cleanup = %v, want ENOENT", st)
	}

	// Recreate the same name after the deferred cleanup completed. A late
	// retry must not delete this replacement.
	var replacement gofuse.CreateOut
	if st := f.Create(nil, exclusiveCreateInput(), "same", &replacement); st != gofuse.OK {
		t.Fatalf("same-name recreation after cleanup = %v", st)
	}
	status.Store("active")
	f.writeState.refresh(t.Context(), cl)
	if st := f.Lookup(nil, rootHeader(), "same", &out); st != gofuse.OK || out.NodeId != replacement.NodeId {
		t.Fatalf("replacement lookup = %v inode=%d, want %d", st, out.NodeId, replacement.NodeId)
	}
	if _, ok := backend.get("/same"); !ok {
		t.Fatal("late rollback retry deleted the recreated file")
	}
	status.Store("published")
	f.writeState.refresh(t.Context(), cl)
	if !f.publishedWritesBlocked() {
		t.Fatal("publication after recreation did not close the write gate")
	}
	if st := f.Lookup(nil, rootHeader(), "same", &out); st != gofuse.OK || out.NodeId != replacement.NodeId {
		t.Fatalf("recreated file visibility after publication = %v inode=%d, want %d", st, out.NodeId, replacement.NodeId)
	}
	releaseUnlinkFixture(f, replacement)
}

func TestPublishedDeferredUnlinkPublishedRestoresAuthoritativeName(t *testing.T) {
	for _, missState := range []string{"complete-miss", "session-miss"} {
		t.Run(missState, func(t *testing.T) {
			backend := testbackend.NewBackend()
			var status atomic.Value
			status.Store("active")
			f, cl := newExclusiveStatusFS(t, backend, &status)
			f.defaultPermissions = true
			f.attachWriteState(newMountWriteState(false))

			var original gofuse.CreateOut
			if st := f.Create(nil, exclusiveCreateInput(), "same", &original); st != gofuse.OK {
				t.Fatalf("create = %v", st)
			}
			dc := f.Ctx.DirCache.(*dircache.DirCache)
			switch missState {
			case "complete-miss":
				dc.Put("/", []fs.DirEntryInfo{{Name: "same"}})
			case "session-miss":
				dc.MarkSessionCreatedDir("/")
				dc.Upsert("/", fs.DirEntryInfo{Name: "same"})
			}
			if _, kind := dc.LookupNamespace("/", "same"); kind != fs.LookupPositive {
				t.Fatalf("fixture cache kind = %v, want positive", kind)
			}
			if st := f.Unlink(nil, rootHeader(), "same"); st != gofuse.OK {
				t.Fatalf("unlink = %v", st)
			}
			status.Store("publishing")
			f.writeState.refresh(t.Context(), cl)
			releaseUnlinkFixture(f, original)
			if !f.isDeferredUnlink("/same") {
				t.Fatal("blocked last close dropped the deferred unlink")
			}
			if _, ok := backend.Node("/same"); !ok {
				t.Fatal("blocked last close deleted the published snapshot object")
			}

			status.Store("published")
			f.writeState.refresh(t.Context(), cl)
			if f.isDeferredUnlink("/same") {
				t.Fatal("published state left a stuck deferred unlink tombstone")
			}
			if _, ok := backend.Node("/same"); !ok {
				t.Fatal("published reconciliation deleted the authoritative server object")
			}
			var out gofuse.EntryOut
			if st := f.Lookup(nil, rootHeader(), "same", &out); st != gofuse.OK {
				t.Fatalf("lookup of authoritative file after publication = %v (stale %s marker)", st, missState)
			}
			if _, ok := f.inodes.GetInode("/same"); !ok {
				t.Fatal("published reconciliation did not restore the visible inode")
			}
			if st := f.Create(nil, exclusiveCreateInput(), "same", &gofuse.CreateOut{}); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("same-name recreation on published mount = %v, want EROFS", st)
			}
			if _, ok := backend.Node("/same"); !ok {
				t.Fatal("rejected recreation deleted the authoritative server object")
			}
			// A stale active observation must not make the published state writable
			// or rerun the refused deletion.
			status.Store("active")
			f.writeState.refresh(t.Context(), cl)
			if st := f.Lookup(nil, rootHeader(), "same", &out); st != gofuse.OK {
				t.Fatalf("lookup after stale active response = %v, want OK", st)
			}
		})
	}
}

func newExclusiveStatusFS(t *testing.T, backend *testbackend.Backend, status *atomic.Value) (*FS, *client.Client) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			_, _ = w.Write([]byte(`{"status":"` + status.Load().(string) + `","max_upload_bytes":1024,"inline_threshold":16}`))
			return
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	cl := client.New(srv.URL, "key")
	terminal, err := core.New(cl, core.Options{Exclusive: true})
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Options{Extensions: []fs.Handler{terminal}, Uid: 1000, Gid: 1000, Exclusive: true})
	if err != nil {
		t.Fatal(err)
	}
	nc, ok := f.Ctx.DirCache.(core.NamespaceCache)
	if !ok {
		t.Fatal("FUSE DirCache does not implement core.NamespaceCache")
	}
	terminal.Attach(nc)
	return f, cl
}

func TestPublishedFreshMountStatusBuildsEffectiveReadOnlyConfig(t *testing.T) {
	for _, tc := range []struct {
		status        string
		wantReadOnly  bool
		wantBlocked   bool
		wantPermanent bool
	}{
		{"active", false, false, false},
		{"read_only", false, true, false},
		{"published", true, true, true},
	} {
		t.Run(tc.status, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/status" {
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				_, _ = w.Write([]byte(`{"status":"` + tc.status + `","max_upload_bytes":1024,"inline_threshold":16}`))
			}))
			defer srv.Close()
			cl := client.New(srv.URL, "key")
			cfg := MountConfig{}
			state, err := publishedMountWriteState(&cfg, cl)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ReadOnly != tc.wantReadOnly {
				t.Fatalf("ReadOnly=%v, want %v after cached %s", cfg.ReadOnly, tc.wantReadOnly, tc.status)
			}
			if state.writesBlocked() != tc.wantBlocked || state.permanentlyBlocked() != tc.wantPermanent {
				t.Fatalf("state blocked=%v permanent=%v, want %v/%v",
					state.writesBlocked(), state.permanentlyBlocked(), tc.wantBlocked, tc.wantPermanent)
			}
			if got := mountRuntimeReadOnly(&MountConfig{writeState: state}); got != tc.wantPermanent {
				t.Fatalf("runtime read-only=%v, want %v", got, tc.wantPermanent)
			}
			if tc.status == "read_only" {
				state.observe("active")
				if state.writesBlocked() {
					t.Fatal("migration read fence became permanent")
				}
			}
		})
	}
	if !mountRuntimeReadOnly(&MountConfig{ReadOnly: true}) {
		t.Fatal("explicit read-only mount was not effective read-only")
	}
}

func TestPublishedWriteStateNotifiedByPreservedReadOnlyCause(t *testing.T) {
	statusRead := make(chan struct{})
	releaseStatus := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/status" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		close(statusRead)
		<-releaseStatus
		_, _ = w.Write([]byte(`{"status":"active","max_upload_bytes":1024,"inline_threshold":16}`))
	}))
	defer srv.Close()
	state := newMountWriteState(false)
	f := &FS{writeState: state, statusClient: client.New(srv.URL, "key")}
	wrapped := &fs.StatusError{
		Status: gofuse.Status(syscall.EROFS),
		Err:    &client.StatusError{StatusCode: http.StatusForbidden, Code: "FS_READ_ONLY", Message: "tenant frozen"},
	}
	f.noteWriteError(wrapped)
	if !state.writesBlocked() {
		t.Fatal("FS_READ_ONLY cause did not block new writes immediately")
	}
	<-statusRead
	close(releaseStatus)
	waitFor(t, 2*time.Second, func() bool { return !state.writesBlocked() })
	if state.writesBlocked() || state.permanentlyBlocked() {
		t.Fatal("temporary read-only refresh unexpectedly became permanent")
	}

	ordinaryState := newMountWriteState(false)
	ordinary := &FS{writeState: ordinaryState, statusClient: client.New("http://127.0.0.1:1", "key")}
	ordinary.noteWriteError(&fs.StatusError{
		Status: gofuse.Status(syscall.EACCES),
		Err:    &client.StatusError{StatusCode: http.StatusForbidden, Code: "FORBIDDEN", Message: "permission denied"},
	})
	if ordinaryState.writesBlocked() {
		t.Fatal("an ordinary 403 blocked writes as if it were FS_READ_ONLY")
	}
}

func TestPublishedFreshMountRuntimeSkipsWritebackAndKeepsOldStaging(t *testing.T) {
	state := newMountWriteState(false)
	state.observe("published")
	cacheDir := t.TempDir()
	cfg := MountConfig{
		MountPoint:          t.TempDir(),
		CacheDir:            cacheDir,
		Server:              "http://127.0.0.1:1",
		SyncMode:            "interactive",
		WritePolicy:         "writeback",
		WriteCacheFreeRatio: -1,
		Extensions:          []string{"core", "writeback"},
		writeState:          state,
	}
	hash, _, err := mountRuntimeCacheHashes(cfg, "/", mountstate.SwitchBinding{})
	if err != nil {
		t.Fatal(err)
	}
	oldStagingDir := filepath.Join(cacheDir, hash, "writecache")
	if err := os.MkdirAll(oldStagingDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(oldStagingDir, "pending-from-before-publication")
	if err := os.WriteFile(sentinel, []byte("uncommitted-local-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}

	rt, err := buildViewRuntime(cfg, client.New(cfg.Server, "key"), "/", "published-readonly", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	if rt.writeback != nil || rt.staging != nil {
		t.Fatalf("fresh published runtime built writeback/staging: wb=%v staging=%v", rt.writeback != nil, rt.staging != nil)
	}
	if !rt.fs.writeState.writesBlocked() || !rt.fs.writeState.permanentlyBlocked() {
		t.Fatal("fresh published runtime did not retain the read-only state")
	}
	if got, err := os.ReadFile(sentinel); err != nil || string(got) != "uncommitted-local-bytes" {
		t.Fatalf("old staging was not preserved separately: %q err=%v", got, err)
	}
}

func TestPublishedFreshMountAfterTransientStatusDoesNotServePendingBytes(t *testing.T) {
	backend := testbackend.NewBackend()
	backend.Seed("/dirty.txt", []byte("remote-version"))
	var statusCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			if statusCalls.Add(1) == 1 {
				http.Error(w, "status unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"status":"published","max_upload_bytes":1024,"inline_threshold":16}`))
			return
		}
		backend.ServeHTTP(w, r)
	}))
	defer srv.Close()
	cacheDir := t.TempDir()
	cfg := MountConfig{
		Server:              srv.URL,
		MountPoint:          t.TempDir(),
		CacheDir:            cacheDir,
		SyncMode:            "interactive",
		WritePolicy:         "writeback",
		WriteCacheFreeRatio: -1,
		Extensions:          []string{"core", "writeback"},
	}
	mountHash, _, err := mountRuntimeCacheHashes(cfg, "/", mountstate.SwitchBinding{})
	if err != nil {
		t.Fatal(err)
	}
	stagingDir := filepath.Join(cacheDir, mountHash)
	ledger, err := staging.NewStagingWithQuota(stagingDir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("local-uncommitted-bytes")
	if err := ledger.Shadow.WriteFull("/dirty.txt", payload, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Pending.PutWithBaseRev("/dirty.txt", int64(len(payload)), staging.PendingNew, 1); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Journal.AppendSync(staging.JournalEntry{
		Op: staging.JournalFsync, Path: "/dirty.txt", Length: int64(len(payload)), BaseRev: 1,
	}); err != nil {
		t.Fatal(err)
	}
	ledger.Close()

	cl := client.New(srv.URL, "key")
	var exit *MountExitError
	if _, err := publishedMountWriteState(&cfg, cl); !errors.As(err, &exit) || exit.Code != ExitStartupTransient || statusCalls.Load() != 1 {
		t.Fatalf("503 startup: calls=%d err=%v", statusCalls.Load(), err)
	}
	cl = client.New(srv.URL, "key")
	state, err := publishedMountWriteState(&cfg, cl)
	if err != nil || statusCalls.Load() != 2 {
		t.Fatalf("restart: calls=%d err=%v", statusCalls.Load(), err)
	}
	if !cfg.ReadOnly || !state.writesBlocked() || !state.permanentlyBlocked() {
		t.Fatal("published status fetched after the 503 did not build an effective read-only mount")
	}
	cfg.writeState = state
	rt, err := buildViewRuntime(cfg, cl, "/", "published-status-503", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	if rt.writeback != nil || rt.staging != nil {
		t.Fatalf("fresh published mount built the unresolved local write plane: wb=%v staging=%v", rt.writeback != nil, rt.staging != nil)
	}
	f := rt.fs
	f.defaultPermissions = true
	f.Init2(t.Context())
	if err := f.StartErr(); err != nil {
		t.Fatal(err)
	}
	var entry gofuse.EntryOut
	if st := f.Lookup(nil, rootHeader(), "dirty.txt", &entry); st != gofuse.OK {
		t.Fatalf("lookup of server file = %v", st)
	}
	var opened gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: entry.NodeId}, Flags: syscall.O_RDONLY}, &opened); st != gofuse.OK {
		t.Fatalf("open of server file = %v", st)
	}
	buf := make([]byte, 64)
	result, st := f.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: entry.NodeId}, Fh: opened.Fh, Size: uint32(len(buf))}, buf)
	if st != gofuse.OK {
		t.Fatalf("read of server file = %v", st)
	}
	data, st := result.Bytes(buf)
	result.Done()
	f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: entry.NodeId}, Fh: opened.Fh})
	if st != gofuse.OK || string(data) != "remote-version" {
		t.Fatalf("read after 503 then published = %q (%v), want the authoritative server bytes", data, st)
	}

	if err := rt.stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	reopened, err := staging.NewStagingWithQuota(stagingDir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.Recover(); err != nil {
		t.Fatal(err)
	}
	if !reopened.Pending.HasPending("/dirty.txt") {
		t.Fatal("the old uncommitted pending bytes were not preserved recoverably")
	}
	if got, err := reopened.Shadow.ReadAll("/dirty.txt"); err != nil || string(got) != string(payload) {
		t.Fatalf("preserved pending bytes = %q err=%v", got, err)
	}
}

func TestPublishedStartupAdmissionBeforeLedger(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		code   int
	}{
		{"publishing", 200, `{"status":"publishing"}`, 6},
		{"missing", 200, `{}`, 6},
		{"malformed", 200, `{"status":"active"} {}`, 6},
		{"unknown", 200, `{"status":"other"}`, 6},
		{"pending", 200, `{"status":"pending"}`, 6},
		{"provisioning", 200, `{"status":"provisioning"}`, 6},
		{"restoring", 200, `{"status":"restoring"}`, 6},
		{"unavailable", 503, "", 6},
		{"missing route", 404, "", 6},
		{"rate limited", 429, "", 6},
		{"unauthorized", 401, "", 5},
		{"forbidden", 403, "", 5},
		{"suspended", 200, `{"status":"suspended"}`, 5},
		{"failed", 200, `{"status":"failed"}`, 5},
		{"deleting", 200, `{"status":"deleting"}`, 5},
		{"deleted", 200, `{"status":"deleted"}`, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/v1/status" || r.Method != http.MethodGet {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			cfg := MountConfig{Server: s.URL, APIKey: "key", MountPoint: t.TempDir(), CacheDir: t.TempDir()}
			sentinel := filepath.Join(cfg.CacheDir, "prior")
			if err := os.WriteFile(sentinel, []byte("dirty"), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, ro := range []bool{false, true} {
				cfg.ReadOnly = ro
				var exit *MountExitError
				if err := mountWithConfig(cfg); !errors.As(err, &exit) || exit.Code != tc.code {
					t.Fatalf("read-only=%v: want exit %d, got %v", cfg.ReadOnly, tc.code, err)
				}
			}
			entries, err := os.ReadDir(cfg.CacheDir)
			if err != nil || len(entries) != 1 || calls.Load() != 2 {
				t.Fatalf("entries=%v calls=%d error=%v", entries, calls.Load(), err)
			}
			if data, err := os.ReadFile(sentinel); err != nil || string(data) != "dirty" {
				t.Fatalf("prior data=%q error=%v", data, err)
			}
		})
	}
}

func TestDeferredUnlinkResourceFence(t *testing.T) {
	for _, mode := range []string{"rollback", "ordinary EIO", "same object", "before close", "missing"} {
		t.Run(mode, func(t *testing.T) {
			const path = "/same"
			b := testbackend.NewBackend()
			var attempts atomic.Int32
			gate := fs.HandlerFunc(func(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
				if op.Kind == fs.OpUnlink && attempts.Add(1) == 1 && mode == "ordinary EIO" {
					return fs.Result{}, syscall.EIO
				}
				return next(ctx, op)
			})
			srv := httptest.NewServer(b)
			defer srv.Close()
			terminal, err := core.New(client.New(srv.URL, ""), core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			f, err := New(Options{Extensions: []fs.Handler{gate, terminal}, Uid: 1000, Gid: 1000})
			if err != nil {
				t.Fatal(err)
			}
			terminal.Attach(f.Ctx.DirCache.(core.NamespaceCache))
			f.attachWriteState(newMountWriteState(false))
			var status atomic.Value
			status.Store("active")
			cl := newWriteStateStatusServer(t, &status)
			f.writeState.refresh(t.Context(), cl)
			fd := createUnlinkFixture(t, f, "same")
			original := b.ObjectID(path)
			f.mu.Lock()
			pending := f.deferredUnlinks[path]
			f.mu.Unlock()
			if original == "" || !f.isDeferredUnlink(path) {
				t.Fatal("no deferred remote file")
			}
			if mode != "before close" {
				if mode != "ordinary EIO" {
					status.Store("publishing")
					f.writeState.refresh(t.Context(), cl)
				}
				releaseUnlinkFixture(f, fd)
				if !f.isDeferredUnlink(path) || b.ObjectID(path) != original {
					t.Fatal("lost pending delete")
				}
			}
			status.Store("active")
			peer := client.New(srv.URL, "")
			if mode != "same object" {
				if err := peer.Delete(path); err != nil {
					t.Fatal(err)
				}
				if mode != "missing" {
					if err := peer.Write(path, []byte("peer")); err != nil {
						t.Fatal(err)
					}
					if b.ObjectID(path) == original {
						t.Fatal("expected replacement")
					}
				}
			}
			if mode == "before close" {
				releaseUnlinkFixture(f, fd)
			} else {
				f.writeState.refresh(t.Context(), cl)
			}
			if mode == "ordinary EIO" {
				f.retryDeferredUnlinksAfterReadOnly()
				if attempts.Load() != 1 || !f.isDeferredUnlink(path) {
					t.Error("active refresh retried ordinary EIO")
				}
				if err := f.drainDeferredUnlinks(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			waitFor(t, 3*time.Second, func() bool { return !f.isDeferredUnlink(path) })
			// Join any callback that just removed the tombstone, including cache invalidation.
			if err := f.runDeferredUnlink(pending, true); err != nil {
				t.Fatal(err)
			}
			n, ok := b.Node(path)
			if mode == "same object" || mode == "missing" {
				if ok {
					t.Fatal("old file remains")
				}
				return
			}
			if !ok || string(n.Data) != "peer" {
				t.Fatal("deleted the replacement")
			}
			var out gofuse.EntryOut
			if st := f.Lookup(nil, rootHeader(), "same", &out); st != gofuse.OK || out.NodeId == fd.NodeId {
				t.Fatalf("stale replacement lookup %v inode=%d", st, out.NodeId)
			}
		})
	}
}

func TestDeferredUnlinkUncertainNeverFallsBack(t *testing.T) {
	for _, status := range []int{400, 404, 409, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			b := testbackend.NewBackend()
			var deletes atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					deletes.Add(1)
					if r.URL.RawQuery != "kind=file-if-match" || r.Header.Get("X-Dat9-Expected-Resource") != b.ObjectID("/same") {
						t.Error("unfenced delete")
					}
					http.Error(w, "unknown", status)
					return
				}
				b.ServeHTTP(w, r)
			}))
			defer s.Close()
			terminal, err := core.New(client.New(s.URL, ""), core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			f, err := New(Options{Extensions: []fs.Handler{terminal}, DefaultPermissions: true})
			if err != nil {
				t.Fatal(err)
			}
			f.attachWriteState(newMountWriteState(false))
			fd := createUnlinkFixture(t, f, "same")
			releaseUnlinkFixture(f, fd)
			f.retryDeferredUnlinksAfterReadOnly()
			if deletes.Load() != 1 || !f.isDeferredUnlink("/same") {
				t.Fatalf("unsettled status %d: deletes=%d pending=%v", status, deletes.Load(), f.isDeferredUnlink("/same"))
			}
			if err := f.flushDeferredUnlink("/same"); err == nil || deletes.Load() != 2 || !f.isDeferredUnlink("/same") {
				t.Fatalf("unsafe flush err=%v deletes=%d", err, deletes.Load())
			}
		})
	}
}

func TestDeferredUnlinkCannotAdoptLegacyCreateReplacement(t *testing.T) {
	b := testbackend.NewBackend()
	var deletes atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("create") {
			// Old server omits revision and identity. A peer wins before the fallback stat.
			b.Seed("/same", []byte("peer"))
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		if r.Method == http.MethodDelete {
			deletes.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer s.Close()
	terminal, err := core.New(client.New(s.URL, ""), core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	f, err := New(Options{Extensions: []fs.Handler{terminal}, DefaultPermissions: true})
	if err != nil {
		t.Fatal(err)
	}
	fd := createUnlinkFixture(t, f, "same")
	releaseUnlinkFixture(f, fd)
	if err := f.drainDeferredUnlinks(t.Context()); err == nil || !f.isDeferredUnlink("/same") || deletes.Load() != 0 {
		t.Fatalf("legacy drain err=%v pending=%v deletes=%d", err, f.isDeferredUnlink("/same"), deletes.Load())
	}
}

func TestDeferredMainUnlinkClearsChmodFailureOnSettlement(t *testing.T) {
	const path = "/file"
	for _, tc := range []struct {
		name        string
		replace     bool
		deleteError bool
	}{
		{name: "original_deleted"},
		{name: "replacement_preserved", replace: true},
		{name: "unconfirmed_conflict", replace: true, deleteError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			b.Seed(path, []byte("original"))
			original := b.ObjectID(path)
			var deletes atomic.Int32
			rt, _ := newDefaultWritebackChmodRuntime(t, b, func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/v1/fs"+path {
					return false
				}
				if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
					http.Error(w, "test chmod conflict", http.StatusConflict)
					return true
				}
				if r.Method == http.MethodDelete {
					deletes.Add(1)
					if r.URL.Query().Get("kind") != "file-if-match" || r.Header.Get("X-Dat9-Expected-Resource") != original {
						t.Error("deferred DELETE must name the original resource")
					}
					if tc.deleteError {
						http.Error(w, "unconfirmed delete conflict", http.StatusConflict)
						return true
					}
				}
				return false
			})
			f := rt.fs
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			var fd gofuse.CreateOut
			fd.NodeId = lookupFacade(t, f, "file")
			hdr := gofuse.InHeader{NodeId: fd.NodeId}
			if st := f.Open(nil, &gofuse.OpenIn{InHeader: hdr}, &fd.OpenOut); st != gofuse.OK {
				t.Fatalf("Open = %v", st)
			}
			var attr gofuse.AttrOut
			if st := f.SetAttr(nil, &gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{
				InHeader: hdr, Valid: gofuse.FATTR_MODE, Mode: 0o755,
			}}, &attr); st != gofuse.OK {
				t.Fatalf("SetAttr = %v", st)
			}
			if err := rt.writeback.Drain(ctx); err == nil || !strings.Contains(err.Error(), "test chmod conflict") {
				t.Fatalf("missing original chmod failure: %v", err)
			}
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK || !f.isDeferredUnlink(path) {
				t.Fatalf("Unlink = %v, deferred = %t", st, f.isDeferredUnlink(path))
			}
			if tc.replace {
				b.Remove(path)
				b.Seed(path, []byte("replacement"))
			}
			releaseUnlinkFixture(f, fd)
			if got := deletes.Load(); got != 1 {
				t.Fatalf("conditional DELETE count = %d, want 1", got)
			}
			if got := f.isDeferredUnlink(path); got != tc.deleteError {
				t.Fatalf("deferred = %t, want %t", got, tc.deleteError)
			}
			for range 2 {
				resp := f.Drain(ctx)
				if resp.OK == tc.deleteError {
					t.Fatalf("Drain OK = %t, want %t, error = %q", resp.OK, !tc.deleteError, resp.Error)
				}
				if tc.deleteError && !strings.Contains(resp.Error, "test chmod conflict") {
					t.Fatalf("unconfirmed DELETE cleared the original chmod error: %q", resp.Error)
				}
			}
			if tc.replace {
				if node, ok := b.Node(path); !ok || string(node.Data) != "replacement" || node.Mode != 0o644 {
					t.Fatalf("replacement changed: %+v", node)
				}
				if !tc.deleteError && lookupFacade(t, f, "file") == fd.NodeId {
					t.Fatal("lookup reused detached inode")
				}
			} else if _, ok := b.Node(path); ok {
				t.Fatal("original file still exists")
			}
		})
	}
}
