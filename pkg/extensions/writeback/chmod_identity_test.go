package writeback

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func chmodTestHandle(t *testing.T, ledger *staging.Staging) (*Writeback, *bufferingHandle) {
	t.Helper()
	w := &Writeback{opts: Options{Staging: ledger}, liveByPath: make(map[string]map[*bufferingHandle]struct{})}
	h := &bufferingHandle{w: w, path: "/mode", isNew: true, flags: uint32(syscall.O_RDWR)}
	w.track(h)
	return w, h
}

func TestChmodRejectsUnwritablePendingMetadata(t *testing.T) {
	for _, kind := range []string{"conflict", "journal-error", "cache-error", "cache-error-no-handle"} {
		t.Run(kind, func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			h.pendingMode, h.hasPendingMode = 0o640, true
			if kind == "cache-error-no-handle" {
				w.untrack(h)
			}
			if kind == "cache-error" || kind == "cache-error-no-handle" {
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, staging.PendingNew, 0, 0o644, true); err != nil {
					t.Fatal(err)
				}
				metaPath := cache.MetaFile("/mode")
				if err := os.Remove(metaPath); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(metaPath, 0o700); err != nil {
					t.Fatal(err)
				}
				w.opts.Staging = nil
				w.wbCache = cache
			} else {
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o644, true); err != nil {
					t.Fatal(err)
				}
				if kind == "conflict" {
					if err := ledger.Pending.MarkConflict("/mode"); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := ledger.Journal.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("metadata failure fell through to remote")
				return fs.Result{}, nil
			})
			if err == nil {
				t.Fatal("chmod silently accepted unpersisted or terminal metadata")
			}
			h.mu.Lock()
			mode, hasMode := h.pendingMode, h.hasPendingMode
			h.mu.Unlock()
			if !hasMode || mode != 0o640 {
				t.Fatalf("failed chmod replaced the prior accepted mode: mode=%04o has=%v", mode, hasMode)
			}
			if kind == "conflict" {
				meta, _ := ledger.Pending.GetMeta("/mode")
				if meta.Mode != 0o644 {
					t.Fatal("chmod modified preserved conflict marker")
				}
			}
		})
	}
}

func TestChmodWaitingForPathLockResolvesPathAndPreservesDescriptor(t *testing.T) {
	for _, change := range []string{"unlink", "rename", "close"} {
		for _, byFD := range []bool{false, true} {
			t.Run(change+"/fd="+map[bool]string{false: "false", true: "true"}[byFD], func(t *testing.T) {
				ledger, err := staging.NewStaging(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(ledger.Close)
				w, h := chmodTestHandle(t, ledger)
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o644, true); err != nil {
					t.Fatal(err)
				}
				entered, proceed := make(chan struct{}), make(chan struct{})
				releaseProceed := cleanupChmodSignal(t, proceed)
				w.testBeforeSetAttrPendingLock = func(string) { close(entered); <-proceed }
				op := &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}
				if byFD {
					op.Handle = h
				}
				done := make(chan error, 1)
				go func() {
					_, err := w.Do(context.Background(), op, func(_ context.Context, actual *fs.Op) (fs.Result, error) {
						if byFD {
							t.Error("fd chmod followed recycled pathname")
						}
						if actual.Size != -1 {
							t.Error("path chmod also requested truncation")
						}
						return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.ENOENT))
					})
					done <- err
				}()
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("chmod did not reach path lock")
				}
				switch change {
				case "unlink":
					w.markUnlinked("/mode", false)
				case "close":
					h.mu.Lock()
					h.closed = true
					h.mu.Unlock()
				default:
					w.retarget("/mode", "/moved")
				}
				ledger.Pending.Remove("/mode")
				if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o600, true); err != nil {
					t.Fatal(err)
				}
				releaseProceed()
				select {
				case err := <-done:
					if byFD && change == "close" {
						if err == nil {
							t.Fatal("closed fd chmod silently succeeded")
						}
					} else if byFD && err != nil {
						t.Fatal(err)
					}
					if !byFD && err != nil {
						t.Fatalf("path resolution rejected current metadata: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("chmod remained blocked")
				}
				if !byFD {
					h.mu.Lock()
					mode, hasMode := h.pendingMode, h.hasPendingMode
					h.mu.Unlock()
					if hasMode || mode != 0 {
						t.Fatalf("abandoned path chmod leaked to old handle: mode=%04o has=%v", mode, hasMode)
					}
					// A later commit of the renamed/anonymous old handle must
					// have no rejected chmod to publish.
					if err := h.applyPendingMode(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				meta, _ := ledger.Pending.GetMeta("/mode")
				want := uint32(0o600)
				if !byFD {
					want = 0o755
				}
				if meta.Mode != want {
					t.Fatalf("replacement mode=%04o want %04o", meta.Mode, want)
				}
			})
		}
	}
}

func TestDeferredChmodLeavesAnonymousModeLocal(t *testing.T) {
	h := &bufferingHandle{unlinked: true, pendingMode: 0o755, hasPendingMode: true}
	if _, err := h.applyPendingModeGuarded(context.Background(), true, "", nil); err != nil {
		t.Fatal(err)
	}
	if !h.hasPendingMode || h.pendingMode != 0o755 {
		t.Fatal("anonymous descriptor lost its local chmod")
	}
}

func TestPathChmodGuardReturnsObsoleteHandleToPathResolution(t *testing.T) {
	for _, change := range []string{"closed", "unlinked", "renamed"} {
		t.Run(change, func(t *testing.T) {
			h := &bufferingHandle{path: "/mode", pendingMode: 0o755, hasPendingMode: true}
			switch change {
			case "closed":
				h.closed = true
			case "unlinked":
				h.unlinked = true
			case "renamed":
				h.path = "/moved"
			}
			handled, err := h.applyPendingModeGuarded(context.Background(), true, "/mode", nil)
			if err != nil || handled {
				t.Fatalf("obsolete handle handled pathname chmod: handled=%v err=%v", handled, err)
			}
		})
	}
}

func TestRejectedPathChmodDoesNotUndoNewerDescriptorMode(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o644, true); err != nil {
		t.Fatal(err)
	}
	entered, proceed := make(chan struct{}), make(chan struct{})
	releaseProceed := cleanupChmodSignal(t, proceed)
	var calls atomic.Int32
	w.testBeforeSetAttrPendingLock = func(string) {
		if calls.Add(1) == 1 {
			close(entered)
			<-proceed
		}
	}
	done := make(chan error, 1)
	next := func(context.Context, *fs.Op) (fs.Result, error) {
		return fs.Result{}, fs.StatusErrorOf(gofuse.Status(syscall.ENOENT))
	}
	go func() {
		_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, next)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("chmod did not reach path gate")
	}
	if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o700}, next); err != nil {
		t.Fatal(err)
	}
	w.retarget("/mode", "/moved")
	// The pathname no longer has a staged image after the rename.
	ledger.Pending.Remove("/mode")
	releaseProceed()
	select {
	case err := <-done:
		if !fs.IsNotFound(err) {
			t.Fatalf("path chmod=%v, want not found", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("chmod remained blocked")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.hasPendingMode || h.pendingMode != 0o700 {
		t.Fatalf("older rollback erased newer accepted mode: %04o has=%v", h.pendingMode, h.hasPendingMode)
	}
}

func TestPathChmodAfterRenameChangesOnlyReplacement(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o644, true); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	modes := map[string]uint32{"/v1/fs/mode": 0o600, "/v1/fs/moved": 0o644}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost || req.URL.RawQuery != "chmod" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL)
			rw.WriteHeader(http.StatusBadRequest)
			return
		}
		var body struct {
			Mode uint32 `json:"mode"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
			rw.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		modes[req.URL.Path] = body.Mode
		mu.Unlock()
		rw.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	w.opts.Client = newTestClient(server.URL)
	entered, proceed := make(chan struct{}), make(chan struct{})
	releaseProceed := cleanupChmodSignal(t, proceed)
	w.testBeforeSetAttrPendingLock = func(string) { close(entered); <-proceed }
	done := make(chan error, 1)
	go func() {
		_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			return fs.Result{}, w.opts.Client.ChmodCtx(ctx, op.Path, op.Mode)
		})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("chmod did not reach path gate")
	}
	w.retarget("/mode", "/moved")
	releaseProceed()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("chmod remained blocked")
	}
	meta, ok := ledger.Pending.GetMeta("/mode")
	if !ok || !meta.HasMode || meta.Mode != 0o755 {
		t.Fatalf("replacement did not retain deferred chmod: %+v", meta)
	}
	mu.Lock()
	before := modes["/v1/fs/mode"]
	mu.Unlock()
	if before != 0o600 {
		t.Fatalf("staged chmod escaped to remote before upload: %04o", before)
	}
	cq := NewCommitQueue(w.opts.Client, nil, ledger.Pending, nil, 1, 8)
	t.Cleanup(cq.DrainAll)
	if err := cq.onCommitSuccess(&CommitEntry{Path: "/mode", Kind: staging.PendingNew, PendingIndexGen: meta.PutGen(), Mode: 0o644, HasMode: true, Size: 1}, 0, 1); err != nil {
		t.Fatal(err)
	}
	if err := h.applyPendingMode(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if modes["/v1/fs/mode"] != 0o755 || modes["/v1/fs/moved"] != 0o644 {
		t.Fatalf("chmod affected wrong files: %v", modes)
	}
}

func TestFailedOverlappingChmodsKeepPreviouslyAcceptedMode(t *testing.T) {
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	w, h := chmodTestHandle(t, ledger)
	var remoteMode atomic.Uint32
	remoteMode.Store(0o600)
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		var body struct {
			Mode uint32 `json:"mode"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		remoteMode.Store(body.Mode)
		rw.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	w.opts.Client = newTestClient(server.URL)
	h.pendingMode, h.hasPendingMode = 0o640, true
	if _, err := ledger.Pending.PutWithBaseRevAndMode("/mode", 1, staging.PendingNew, 0, 0o640, true); err != nil {
		t.Fatal(err)
	}
	entered, proceed := make(chan struct{}), make(chan struct{})
	releaseProceed := cleanupChmodSignal(t, proceed)
	var calls atomic.Int32
	w.testBeforeSetAttrPendingLock = func(string) {
		if calls.Add(1) == 1 {
			close(entered)
			<-proceed
		}
	}
	done := make(chan error, 1)
	next := func(context.Context, *fs.Op) (fs.Result, error) {
		t.Error("failed journal reached remote")
		return fs.Result{}, nil
	}
	go func() {
		_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: 0o755}, next)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("chmod did not reach gate")
	}
	if err := ledger.Journal.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", Handle: h, HasMode: true, Mode: 0o700}, next); err == nil {
		t.Fatal("newer chmod accepted a failed journal")
	}
	releaseProceed()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("older chmod accepted a failed journal")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("chmod remained blocked")
	}
	h.mu.Lock()
	mode, hasMode := h.pendingMode, h.hasPendingMode
	h.mu.Unlock()
	if !hasMode || mode != 0o640 {
		t.Fatalf("failed overlapping chmods leaked mode: %04o has=%v", mode, hasMode)
	}
	if err := h.applyPendingMode(context.Background()); err != nil {
		t.Fatal(err)
	}
	if remoteMode.Load() != 0o640 {
		t.Fatalf("failed chmod reached remote: %04o", remoteMode.Load())
	}
}

func TestChmodNotFoundRequiresConfirmedRemoteMode(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      uint32
		hasMode   bool
		requested uint32
		wantError bool
	}{
		{"confirmed", 0o600, true, 0o600, false},
		{"different", 0o644, true, 0o600, true},
		{"omitted", 0, false, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ledger.Close)
			w, h := chmodTestHandle(t, ledger)
			h.isNew = false
			h.pendingMode, h.hasPendingMode = 0o640, true
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					http.Error(rw, "not found", http.StatusNotFound)
					return
				}
				if r.Method != http.MethodHead {
					t.Errorf("unexpected %s", r.Method)
					rw.WriteHeader(http.StatusBadRequest)
					return
				}
				if tc.hasMode {
					rw.Header().Set("X-Dat9-Mode", strconv.FormatUint(uint64(tc.mode), 10))
				}
				rw.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			w.opts.Client = newTestClient(server.URL)
			_, err = w.Do(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/mode", HasMode: true, Mode: tc.requested}, func(context.Context, *fs.Op) (fs.Result, error) {
				t.Error("unexpected fallback")
				return fs.Result{}, nil
			})
			if tc.wantError && (err == nil || !client.IsNotFound(err)) {
				t.Fatalf("unconfirmed chmod returned %v, want not found", err)
			}
			if !tc.wantError && err != nil {
				t.Fatal(err)
			}
			if tc.wantError && (!h.hasPendingMode || h.pendingMode != 0o640) {
				t.Fatalf("failed request lost prior accepted mode: %04o has=%v", h.pendingMode, h.hasPendingMode)
			}
		})
	}
}

func cleanupChmodSignal(t *testing.T, ch chan struct{}) func() {
	t.Helper()
	var once sync.Once
	release := func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	return release
}
