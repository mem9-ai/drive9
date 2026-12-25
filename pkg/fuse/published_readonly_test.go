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

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/extensions/writeback"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestMountWriteStateReadOnlyRefusalIsTerminal(t *testing.T) {
	s := newMountWriteState(false)
	if s.writesBlocked() {
		t.Fatal("active mount started blocked")
	}
	s.noteReadOnlyResponse()
	if !s.writesBlocked() || !s.permanentlyBlocked() {
		t.Fatal("FS_READ_ONLY refusal did not latch the mount read-only")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.noteReadOnlyResponse()
		}()
	}
	wg.Wait()
	if !s.writesBlocked() || !s.permanentlyBlocked() {
		t.Fatal("read-only refusal was not terminal")
	}
}

func TestMountWriteStatePreservesOriginalReadOnly(t *testing.T) {
	s := newMountWriteState(true)
	if !s.writesBlocked() || s.permanentlyBlocked() {
		t.Fatal("originally read-only mount admitted writes")
	}
	s.noteReadOnlyResponse()
	if !s.writesBlocked() || !s.permanentlyBlocked() {
		t.Fatal("published read-only state did not become terminal")
	}
}

func TestMountWriteStateReadOnlyErrorValidation(t *testing.T) {
	if !isFSReadOnlyError(&client.StatusError{StatusCode: 403, Code: "FS_READ_ONLY"}) {
		t.Fatal("FS_READ_ONLY was not recognized")
	}
	if isFSReadOnlyError(errors.New("FS_READ_ONLY")) {
		t.Fatal("plain text was treated as a typed read-only refusal")
	}
}

func TestPublishedWritesBlockedAtFacade(t *testing.T) {
	f := &FS{writeState: newMountWriteState(false)}
	f.writeState.noteReadOnlyResponse()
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

func (s *publishedUnlinkGuardSpy) PrepareOpenUnlink(string, string) (func(func() bool) error, func(func() bool, func() bool) error, func(), func()) {
	s.prepared.Add(1)
	return nil, nil, nil, nil
}

func TestPublishedReadOnlyUnlinkRefusesOpenHandleBeforeWAL(t *testing.T) {
	for _, stateName := range []string{"fs_read_only", "published"} {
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
			f.writeState.noteReadOnlyResponse()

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
			if !f.publishedWritesBlocked() {
				t.Fatal("read-only refusal did not keep the write gate closed")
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

func TestDeferredUnlinkRefusedOnReadOnlyRequiresRemount(t *testing.T) {
	backend := newMemCore()
	f := newTestFS(t, backend)
	f.defaultPermissions = true
	f.attachWriteState(newMountWriteState(false))

	original := createUnlinkFixture(t, f, "same")
	if !f.isDeferredUnlink("/same") {
		t.Fatal("open-FD unlink was not deferred")
	}
	if _, ok := backend.get("/same"); !ok {
		t.Fatal("an open-FD unlink reached the remote before its last close")
	}
	f.writeState.noteReadOnlyResponse()
	releaseUnlinkFixture(f, original)
	if !f.isDeferredUnlink("/same") {
		t.Fatal("read-only refusal dropped the deferred unlink")
	}
	if _, ok := backend.get("/same"); !ok {
		t.Fatal("read-only refusal deleted the remote file")
	}

	if !f.publishedWritesBlocked() || !f.isDeferredUnlink("/same") {
		t.Fatal("refused deferred unlink was not preserved")
	}
	if resp := f.Drain(t.Context()); resp.OK {
		t.Fatal("drain reported success with a refused deferred unlink")
	}

	remounted := newTestFS(t, backend)
	remounted.defaultPermissions = true
	var out gofuse.EntryOut
	if st := remounted.Lookup(nil, rootHeader(), "same", &out); st != gofuse.OK {
		t.Fatalf("remounted lookup = %v, want authoritative remote file", st)
	}
}

func TestDeferredUnlinkRefusedOnPublishedDoesNotDeleteRemote(t *testing.T) {
	backend := testbackend.NewBackend()
	f, _ := newExclusiveFS(t, backend)
	f.defaultPermissions = true
	f.attachWriteState(newMountWriteState(false))

	var original gofuse.CreateOut
	if st := f.Create(nil, exclusiveCreateInput(), "same", &original); st != gofuse.OK {
		t.Fatalf("create = %v", st)
	}
	if st := f.Unlink(nil, rootHeader(), "same"); st != gofuse.OK {
		t.Fatalf("unlink = %v", st)
	}
	f.writeState.noteReadOnlyResponse()
	releaseUnlinkFixture(f, original)
	if !f.isDeferredUnlink("/same") {
		t.Fatal("read-only refusal dropped the deferred unlink")
	}
	if _, ok := backend.Node("/same"); !ok {
		t.Fatal("read-only refusal deleted the authoritative server object")
	}
	if !f.publishedWritesBlocked() || !f.isDeferredUnlink("/same") {
		t.Fatal("refused deferred unlink was not preserved")
	}
	if st := f.Create(nil, exclusiveCreateInput(), "same", &gofuse.CreateOut{}); st != gofuse.Status(syscall.EROFS) {
		t.Fatalf("same-name recreation on read-only mount = %v, want EROFS", st)
	}
	if _, ok := backend.Node("/same"); !ok {
		t.Fatal("rejected recreation deleted the authoritative server object")
	}

	remounted, _ := newExclusiveFS(t, backend)
	remounted.defaultPermissions = true
	var out gofuse.EntryOut
	if st := remounted.Lookup(nil, rootHeader(), "same", &out); st != gofuse.OK {
		t.Fatalf("remounted lookup = %v, want authoritative server file", st)
	}
}

func newExclusiveFS(t *testing.T, backend *testbackend.Backend) (*FS, *client.Client) {
	t.Helper()
	srv := httptest.NewServer(backend)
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
		{"read_only", false, false, false},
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
		})
	}
	if !mountRuntimeReadOnly(&MountConfig{ReadOnly: true}) {
		t.Fatal("explicit read-only mount was not effective read-only")
	}
}

func TestPublishedWriteStateLatchesPreservedReadOnlyCause(t *testing.T) {
	state := newMountWriteState(false)
	f := &FS{writeState: state}
	wrapped := &fs.StatusError{
		Status: gofuse.Status(syscall.EROFS),
		Err:    &client.StatusError{StatusCode: http.StatusForbidden, Code: "FS_READ_ONLY", Message: "tenant frozen"},
	}
	f.noteWriteError(wrapped)
	if !state.writesBlocked() || !state.permanentlyBlocked() {
		t.Fatal("FS_READ_ONLY cause did not latch the mount permanently read-only")
	}

	ordinaryState := newMountWriteState(false)
	ordinary := &FS{writeState: ordinaryState}
	ordinary.noteWriteError(&fs.StatusError{
		Status: gofuse.Status(syscall.EACCES),
		Err:    &client.StatusError{StatusCode: http.StatusForbidden, Code: "FORBIDDEN", Message: "permission denied"},
	})
	if ordinaryState.writesBlocked() {
		t.Fatal("an ordinary 403 blocked writes as if it were FS_READ_ONLY")
	}
}

type publishedReadOnlySink struct {
	fs.HandlerFunc
	calls atomic.Int32
	mu    sync.Mutex
	err   error
}

func (s *publishedReadOnlySink) NotePublishedReadOnly(err error) {
	s.calls.Add(1)
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
}

func TestPublishedWriteStateForwardsToWritebackGate(t *testing.T) {
	sink := &publishedReadOnlySink{HandlerFunc: func(context.Context, *fs.Op, fs.Next) (fs.Result, error) {
		return fs.Result{}, nil
	}}
	f, err := New(Options{Extensions: []fs.Handler{sink}})
	if err != nil {
		t.Fatal(err)
	}
	f.attachWriteState(newMountWriteState(false))
	refusal := &client.StatusError{StatusCode: http.StatusForbidden, Code: "FS_READ_ONLY", Message: "frozen"}
	f.noteWriteError(&fs.StatusError{Status: gofuse.Status(syscall.EROFS), Err: refusal})
	if sink.calls.Load() != 1 {
		t.Fatalf("writeback gate calls = %d, want 1", sink.calls.Load())
	}
	sink.mu.Lock()
	got := sink.err
	sink.mu.Unlock()
	if !errors.Is(got, refusal) {
		t.Fatalf("writeback gate err = %v, want original refusal", got)
	}
	f.noteWriteError(&fs.StatusError{Status: gofuse.EACCES, Err: &client.StatusError{StatusCode: http.StatusForbidden, Code: "FORBIDDEN"}})
	if sink.calls.Load() != 1 {
		t.Fatalf("ordinary 403 called writeback gate %d times, want 1", sink.calls.Load())
	}
}

func TestPublishedFreshMountRuntimeSkipsWritebackAndKeepsOldStaging(t *testing.T) {
	state := newMountWriteState(true)
	state.noteReadOnlyResponse()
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

func newPublishedWritebackFacade(t *testing.T, policy string, handler http.Handler) (*FS, *writeback.Writeback) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	cl := client.New(srv.URL, "")
	cfg := MountConfig{
		MountPoint:          t.TempDir(),
		CacheDir:            t.TempDir(),
		Server:              srv.URL,
		WritePolicy:         policy,
		SyncMode:            "strict",
		WriteCacheFreeRatio: -1,
		Extensions:          []string{"core", "writeback"},
		writeState:          newMountWriteState(false),
	}
	rt, err := buildViewRuntime(cfg, cl, "/", "published-readonly-writeback", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })
	rt.fs.Init2(t.Context())
	if err := rt.fs.StartErr(); err != nil {
		t.Fatal(err)
	}
	if rt.writeback == nil {
		t.Fatal("writeback runtime missing")
	}
	return rt.fs, rt.writeback
}

func openPublishedWritebackFile(t *testing.T, f *FS, name string, data []byte) (uint64, uint64) {
	t.Helper()
	var entry gofuse.EntryOut
	if st := f.Lookup(nil, rootHeader(), name, &entry); st != gofuse.OK {
		t.Fatalf("lookup %s = %v", name, st)
	}
	var opened gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{
		InHeader: gofuse.InHeader{NodeId: entry.NodeId},
		Flags:    uint32(syscall.O_WRONLY),
	}, &opened); st != gofuse.OK {
		t.Fatalf("open %s = %v", name, st)
	}
	if n, st := f.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: entry.NodeId},
		Fh:       opened.Fh,
		Offset:   0,
	}, data); st != gofuse.OK || n != uint32(len(data)) {
		t.Fatalf("write %s = (%d, %v)", name, n, st)
	}
	return entry.NodeId, opened.Fh
}

func TestPublishedForegroundReadOnlyBlocksWritebackSync(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy string
	}{
		{"writeback", "writeback"},
		{"close-sync", "close-sync"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed("/other", []byte("other"))
			backend.Seed("/accepted", []byte("before"))
			var acceptedPuts, otherDeletes atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := strings.TrimSuffix(r.URL.Path, "/")
				switch {
				case r.Method == http.MethodPut && path == "/v1/fs/accepted":
					acceptedPuts.Add(1)
					backend.ServeHTTP(w, r)
				case r.Method == http.MethodDelete && path == "/v1/fs/other":
					otherDeletes.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte(`{"code":"FS_READ_ONLY","error":"frozen"}`))
				default:
					backend.ServeHTTP(w, r)
				}
			})
			f, _ := newPublishedWritebackFacade(t, tc.policy, handler)
			ino, fh := openPublishedWritebackFile(t, f, "accepted", []byte("after!"))

			if st := f.Unlink(nil, rootHeader(), "other"); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("unlink /other = %v, want EROFS", st)
			}
			if otherDeletes.Load() != 1 {
				t.Fatalf("DELETE /other calls = %d, want 1", otherDeletes.Load())
			}
			if !f.publishedWritesBlocked() {
				t.Fatal("FS_READ_ONLY did not latch the mount")
			}

			if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh}); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("fsync = %v, want EROFS", st)
			}
			if st := f.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh}); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("flush = %v, want EROFS", st)
			}
			if acceptedPuts.Load() != 0 {
				t.Fatalf("PUT /accepted after foreground refusal = %d, want 0", acceptedPuts.Load())
			}
			if resp := f.Drain(t.Context()); resp.OK {
				t.Fatal("Drain reported success after refused synchronous write")
			}
			f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh})
			if acceptedPuts.Load() != 0 {
				t.Fatalf("PUT /accepted after Release = %d, want 0", acceptedPuts.Load())
			}
		})
	}
}

func TestPublishedFirstFsyncRefusalBlocksReplay(t *testing.T) {
	for _, policy := range []string{"close-sync", "writeback"} {
		t.Run(policy, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed("/accepted", []byte("before"))
			var acceptedPuts atomic.Int32
			var denyPuts atomic.Bool
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := strings.TrimSuffix(r.URL.Path, "/")
				if r.Method == http.MethodPut && path == "/v1/fs/accepted" {
					acceptedPuts.Add(1)
					if denyPuts.Load() {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusForbidden)
						_, _ = w.Write([]byte(`{"code":"FS_READ_ONLY","error":"frozen"}`))
						return
					}
				}
				backend.ServeHTTP(w, r)
			})
			f, _ := newPublishedWritebackFacade(t, policy, handler)
			ino, fh := openPublishedWritebackFile(t, f, "accepted", []byte("after!"))

			denyPuts.Store(true)
			if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh}); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("first fsync = %v, want EROFS", st)
			}
			if acceptedPuts.Load() != 1 {
				t.Fatalf("first fsync PUTs = %d, want 1", acceptedPuts.Load())
			}

			denyPuts.Store(false)
			if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh}); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("second fsync = %v, want EROFS", st)
			}
			if st := f.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh}); st != gofuse.Status(syscall.EROFS) {
				t.Fatalf("flush = %v, want EROFS", st)
			}
			if acceptedPuts.Load() != 1 {
				t.Fatalf("PUTs after blocked replay = %d, want 1", acceptedPuts.Load())
			}
			if resp := f.Drain(t.Context()); resp.OK {
				t.Fatal("Drain reported success after refused synchronous write")
			}
			f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: fh})
			if acceptedPuts.Load() != 1 {
				t.Fatalf("PUTs after Release = %d, want 1", acceptedPuts.Load())
			}
		})
	}
}
