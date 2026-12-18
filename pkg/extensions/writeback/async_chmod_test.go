package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/dircache"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func waitSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func warmDirCache(t *testing.T, ctx context.Context, ch *fs.Chain, dc *dircache.DirCache, dir string) {
	t.Helper()
	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpList, Path: dir})
	if err != nil {
		t.Fatalf("OpList(%s): %v", dir, err)
	}
	items := make([]fs.DirEntryInfo, 0, len(res.Entries))
	for _, e := range res.Entries {
		items = append(items, fs.DirEntryInfo{
			Name:       e.Name,
			IsDir:      e.Attr.IsDir(),
			Size:       e.Attr.Size,
			Mtime:      e.Attr.Mtime,
			Rev:        e.Attr.Rev,
			Mode:       e.Attr.Mode,
			HasMode:    true,
			Nlink:      e.Attr.Nlink,
			ResourceID: e.Attr.ResourceID,
		})
	}
	dc.Put(dir, items)
}

func TestAsyncChmodQueueParallelParentChildAndCoalescing(t *testing.T) {
	var (
		mu             sync.Mutex
		chmodTargets   []string
		chmodModes     = map[string]uint32{}
		mkdirModes     = map[string]uint32{}
		inFlightChmod  atomic.Int32
		maxChmodConc   atomic.Int32
		twoConcurrent  = make(chan struct{})
		twoOnce        sync.Once
		holdMkdirHit   = make(chan struct{})
		holdMkdirGate  = make(chan struct{})
		holdMkdirOnce  sync.Once
		holdChmodHit   = make(chan struct{})
		holdChmodGate  = make(chan struct{})
		holdChmodOnce  sync.Once
		coalescedCalls atomic.Int32
	)
	unlockMkdir := func() { holdMkdirOnce.Do(func() { close(holdMkdirGate) }) }
	unlockChmod := func() { holdChmodOnce.Do(func() { close(holdChmodGate) }) }
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("mkdir"):
			mode := uint32(0o755)
			if m := r.URL.Query().Get("mode"); m != "" {
				if v, perr := strconv.ParseUint(m, 10, 32); perr == nil {
					mode = uint32(v)
				}
			}
			if p == "/hold" {
				close(holdMkdirHit)
				<-holdMkdirGate
			}
			mu.Lock()
			mkdirModes[p] = mode
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Query().Has("chmod"):
			var body struct {
				Mode uint32 `json:"mode"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if p == "/coal" {
				if coalescedCalls.Add(1) == 1 {
					close(holdChmodHit)
					<-holdChmodGate
				}
			}
			if strings.HasPrefix(p, "/tree") {
				cur := inFlightChmod.Add(1)
				for {
					prev := maxChmodConc.Load()
					if cur <= prev || maxChmodConc.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur >= 2 {
					twoOnce.Do(func() { close(twoConcurrent) })
				}
				select {
				case <-twoConcurrent:
				case <-time.After(300 * time.Millisecond):
				}
				inFlightChmod.Add(-1)
			}
			mu.Lock()
			chmodTargets = append(chmodTargets, p)
			chmodModes[p] = body.Mode
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 4, nil)
	t.Cleanup(q.Stop)
	// Release gates before stopping queue/server (LIFO cleanup order).
	t.Cleanup(unlockMkdir)
	t.Cleanup(unlockChmod)

	// 1. Bottom-up parent/child directory chmods run concurrently and use trailing slashes.
	for _, tc := range []struct {
		path string
		mode uint32
	}{
		{"/tree/a/b", 0o2750},
		{"/tree/a", 0o750},
		{"/tree", 0o700},
	} {
		if err := q.EnqueueChmod(tc.path, true, tc.mode); err != nil {
			t.Fatalf("EnqueueChmod(%s): %v", tc.path, err)
		}
	}
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle(tree): %v", err)
	}
	if maxChmodConc.Load() < 2 {
		t.Errorf("maxChmodConc = %d, want >= 2 for distinct parent/child dir chmods", maxChmodConc.Load())
	}
	mu.Lock()
	if got := chmodModes["/tree/a/b/"]; got != 0o750 {
		t.Errorf("wire chmod mode for /tree/a/b/ = %o, want 0750 (permission bits masked, trailing slash)", got)
	}
	if got := chmodModes["/tree/a/"]; got != 0o750 {
		t.Errorf("wire chmod mode for /tree/a/ = %o, want 0750", got)
	}
	if got := chmodModes["/tree/"]; got != 0o700 {
		t.Errorf("wire chmod mode for /tree/ = %o, want 0700", got)
	}
	mu.Unlock()

	// 2. Same-path queued chmods coalesce in place while first chmod is in flight.
	if err := q.EnqueueChmod("/coal", false, 0o600); err != nil {
		t.Fatalf("EnqueueChmod(/coal 0600): %v", err)
	}
	waitSignal(t, holdChmodHit, "/coal chmod hit")
	if err := q.EnqueueChmod("/coal", false, 0o700); err != nil {
		t.Fatalf("EnqueueChmod(/coal 0700): %v", err)
	}
	if err := q.EnqueueChmod("/coal", false, 0o4755); err != nil {
		t.Fatalf("EnqueueChmod(/coal 4755): %v", err)
	}
	if got, ok := q.PendingChmod("/coal"); !ok || got != 0o4755 {
		t.Errorf("PendingChmod(/coal) = (%o, %v), want (4755, true)", got, ok)
	}
	unlockChmod()
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle(/coal): %v", err)
	}
	if got := coalescedCalls.Load(); got != 2 {
		t.Errorf("coalesced /coal chmod HTTP calls = %d, want 2 (1 in-flight + 1 coalesced)", got)
	}
	mu.Lock()
	if got := chmodModes["/coal"]; got != 0o755 {
		t.Errorf("final wire chmod mode for /coal = %o, want 0755", got)
	}
	mu.Unlock()

	// 3. Chmod on a still-queued Mkdir folds into Mkdir with 0 extra chmod calls.
	if err := q.EnqueueMkdir("/hold", 0o755); err != nil {
		t.Fatalf("EnqueueMkdir(/hold): %v", err)
	}
	waitSignal(t, holdMkdirHit, "/hold mkdir hit")
	if err := q.EnqueueMkdir("/hold/sub", 0o755); err != nil {
		t.Fatalf("EnqueueMkdir(/hold/sub): %v", err)
	}
	if err := q.EnqueueChmod("/hold/sub", true, 0o700); err != nil {
		t.Fatalf("EnqueueChmod(/hold/sub): %v", err)
	}
	if mode, ok := q.IsPendingDir("/hold/sub"); !ok || mode != 0o700 {
		t.Errorf("IsPendingDir(/hold/sub) = (%o, %v), want (0700, true)", mode, ok)
	}
	unlockMkdir()
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle(/hold): %v", err)
	}
	mu.Lock()
	if got := mkdirModes["/hold/sub"]; got != 0o700 {
		t.Errorf("mkdir /hold/sub mode = %o, want 0700", got)
	}
	if _, hadChmod := chmodModes["/hold/sub/"]; hadChmod {
		t.Errorf("expected /hold/sub chmod to fold into queued mkdir, but got POST ?chmod")
	}
	_ = chmodTargets
	mu.Unlock()
}

func TestAsyncChmodDefaultWritebackImmediateVisibilityAndZeroHeads(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/pkg", 0o755)
	b.Seed("/pkg/tool.sh", []byte("#!/bin/sh\necho hi\n"))
	b.SetNodeMode("/pkg/tool.sh", 0o644)

	var (
		heads        atomic.Int32
		chmods       atomic.Int32
		mu           sync.Mutex
		chmodPaths   []string
		chmodGate    = make(chan struct{})
		closeGate    sync.Once
		chmodReached = make(chan struct{}, 4)
	)
	unlockGate := func() { closeGate.Do(func() { close(chmodGate) }) }
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead:
			heads.Add(1)
		case r.Method == http.MethodPost && r.URL.Query().Has("chmod"):
			chmods.Add(1)
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			mu.Lock()
			chmodPaths = append(chmodPaths, p)
			mu.Unlock()
			chmodReached <- struct{}{}
			<-chmodGate
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
		Exclusive:           false,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	// Register gate release after queue/server cleanup so LIFO releases it first.
	t.Cleanup(unlockGate)
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	// Warm DirCache with OpList on "/" and "/pkg" (standard tree walk).
	warmDirCache(t, ctx, ch, dc, "/")
	warmDirCache(t, ctx, ch, dc, "/pkg")
	heads.Store(0)

	// Chmod file and directory while remote POST ?chmod is blocked.
	fileRes, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/pkg/tool.sh", HasMode: true, Mode: 0o755, Size: -1})
	if err != nil {
		t.Fatalf("OpSetAttr file chmod: %v", err)
	}
	if fileRes.Attr == nil || fileRes.Attr.Kind != fs.KindFile || fileRes.Attr.Mode != 0o755 || fileRes.Attr.Size != 18 {
		t.Fatalf("file chmod Attr = %+v, want file mode=0755 size=18", fileRes.Attr)
	}
	dirRes, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/pkg", HasMode: true, Mode: 0o700, Size: -1})
	if err != nil {
		t.Fatalf("OpSetAttr dir chmod: %v", err)
	}
	if dirRes.Attr == nil || dirRes.Attr.Kind != fs.KindDir || dirRes.Attr.Mode != 0o700 {
		t.Fatalf("dir chmod Attr = %+v, want dir mode=0700", dirRes.Attr)
	}

	// Both chmods must have started asynchronously without blocking callers and with 0 HEADs.
	for range 2 {
		select {
		case <-chmodReached:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for async chmod requests to reach server")
		}
	}
	if got := heads.Load(); got != 0 {
		t.Errorf("HEAD count during async chmods = %d, want 0", got)
	}
	// Listing-derived entries must NOT be promoted to LocalMutation=true by chmod.
	if item, kind := dc.LookupNamespace("/pkg", "tool.sh"); kind != fs.LookupPositive || item.Mode != 0o755 || item.LocalMutation {
		t.Errorf("DirCache(/pkg/tool.sh) after async chmod = (%+v, %v), want mode=0755 LocalMutation=false", item, kind)
	}
	if !wb.KeepForgotten("/pkg/tool.sh") || !wb.KeepForgotten("/pkg") {
		t.Errorf("KeepForgotten should hold paths while async chmod is pending")
	}
	if reason, n := wb.DrainPending(); reason != "async_namespace_pending" || n < 2 {
		t.Errorf("DrainPending() = (%q, %d), want (async_namespace_pending, >=2)", reason, n)
	}

	// Immediate visibility via OpGetAttr, OpList, and read-only OpCreate while remote still has old mode.
	// Note: because /pkg and /pkg/tool.sh came from a remote listing (LocalMutation=false)
	// on a default multi-mount, OpGetAttr/OpCreate still revalidate remotely while
	// Writeback overlays the pending chmod mode.
	gaFile, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/pkg/tool.sh"})
	if err != nil || gaFile.Attr == nil || gaFile.Attr.Mode&0o777 != 0o755 {
		t.Errorf("OpGetAttr(/pkg/tool.sh) = (%+v, %v), want mode 0755", gaFile.Attr, err)
	}
	gaDir, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/pkg"})
	if err != nil || gaDir.Attr == nil || gaDir.Attr.Mode&0o777 != 0o700 {
		t.Errorf("OpGetAttr(/pkg) = (%+v, %v), want mode 0700", gaDir.Attr, err)
	}
	listRes, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpList, Path: "/pkg"})
	if err != nil || len(listRes.Entries) != 1 || listRes.Entries[0].Attr.Mode&0o777 != 0o755 {
		t.Errorf("OpList(/pkg) = (%+v, %v), want tool.sh mode 0755", listRes.Entries, err)
	}
	openRO, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/pkg/tool.sh", Flags: uint32(syscall.O_RDONLY)})
	if err != nil {
		t.Fatalf("read-only open while chmod in flight: %v", err)
	}
	if openRO.Attr == nil || openRO.Attr.Mode&0o777 != 0o755 {
		t.Errorf("read-only open Attr = %+v, want overlaid mode 0755", openRO.Attr)
	}
	_ = openRO.Handle.Release(ctx)

	// Unblock server and drain (0 HEADs during drain).
	heads.Store(0)
	unlockGate()
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("wb.Drain: %v", err)
	}
	if got := heads.Load(); got != 0 {
		t.Errorf("HEAD count during drain = %d, want 0", got)
	}
	if got := chmods.Load(); got != 2 {
		t.Errorf("total POST ?chmod calls = %d, want 2", got)
	}
	if n, ok := b.Node("/pkg/tool.sh"); !ok || n.Mode&0o777 != 0o755 {
		t.Errorf("remote /pkg/tool.sh mode = %o (ok=%v), want 0755", n.Mode, ok)
	}
	if n, ok := b.Node("/pkg"); !ok || n.Mode&0o777 != 0o700 {
		t.Errorf("remote /pkg mode = %o (ok=%v), want 0700", n.Mode, ok)
	}
	mu.Lock()
	sawDirSlash := false
	for _, p := range chmodPaths {
		if p == "/pkg/" {
			sawDirSlash = true
		}
	}
	mu.Unlock()
	if !sawDirSlash {
		t.Errorf("expected directory chmod to use trailing slash '/pkg/', got %v", chmodPaths)
	}
}

func TestAsyncChmodModeZero(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/secret.txt", []byte("topsecret"))
	b.SetNodeMode("/secret.txt", 0o644)

	var (
		mu      sync.Mutex
		sawMode *uint32
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			var body struct {
				Mode uint32 `json:"mode"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			m := body.Mode
			mu.Lock()
			sawMode = &m
			mu.Unlock()
			b.SetNodeMode(strings.TrimPrefix(r.URL.Path, "/v1/fs"), body.Mode)
			w.WriteHeader(http.StatusOK)
			return
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	defer func() { _ = wb.Stop(context.Background()) }()
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()

	warmDirCache(t, ctx, ch, dc, "/")
	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/secret.txt", HasMode: true, Mode: 0, Size: -1})
	if err != nil {
		t.Fatalf("chmod 000: %v", err)
	}
	if res.Attr == nil || res.Attr.Mode != 0 {
		t.Fatalf("chmod 000 Attr = %+v, want Mode 0", res.Attr)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	mu.Lock()
	got := sawMode
	mu.Unlock()
	if got == nil || *got != 0 {
		t.Fatalf("remote chmod mode = %v, want 0", got)
	}
}

func TestAsyncChmodOrderingWithMutationsAndFsync(t *testing.T) {
	newOrderedHarness := func(t *testing.T) (*testbackend.Backend, *fs.Chain, *Writeback, *[]string, *sync.Mutex, chan struct{}, func()) {
		t.Helper()
		b := testbackend.NewBackend()
		b.SeedDir("/dir", 0o755)
		b.Seed("/dir/a.txt", []byte("hello"))
		b.Seed("/dir/other.txt", []byte("world"))
		b.SetNodeMode("/dir/a.txt", 0o644)
		b.SetNodeMode("/dir/other.txt", 0o644)

		var (
			mu    sync.Mutex
			trace []string
		)
		gate := make(chan struct{})
		var gateOnce sync.Once
		unlock := func() { gateOnce.Do(func() { close(gate) }) }
		hit := make(chan struct{}, 8)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("chmod"):
				hit <- struct{}{}
				<-gate
				mu.Lock()
				trace = append(trace, "CHMOD:"+p)
				mu.Unlock()
			case r.Method == http.MethodPost && r.URL.Query().Has("rename"):
				mu.Lock()
				trace = append(trace, "RENAME:"+p)
				mu.Unlock()
			case r.Method == http.MethodPost && r.URL.Query().Has("hardlink"):
				mu.Lock()
				trace = append(trace, "LINK:"+p)
				mu.Unlock()
			case r.Method == http.MethodDelete:
				mu.Lock()
				trace = append(trace, "DEL:"+p)
				mu.Unlock()
			case r.Method == http.MethodPut:
				mu.Lock()
				trace = append(trace, "PUT:"+p)
				mu.Unlock()
			}
			b.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)

		cl := client.New(ts.URL, "")
		dc := dircache.New(30 * time.Second)
		coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
		if err != nil {
			t.Fatalf("core.New: %v", err)
		}
		coreExt.Attach(dc)
		wb, err := New(Options{
			Policy:              PolicyWriteBack,
			Client:              cl,
			RemoteRoot:          "/",
			WriteCacheDir:       t.TempDir(),
			WriteCacheFreeRatio: -1,
			UploadConcurrency:   2,
		})
		if err != nil {
			t.Fatalf("writeback.New: %v", err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		t.Cleanup(unlock)
		wb.SetNamespaceCache(dc)

		ch, err := fs.NewChain(wb, coreExt)
		if err != nil {
			t.Fatalf("fs.NewChain: %v", err)
		}
		ctx := context.Background()
		warmDirCache(t, ctx, ch, dc, "/")
		warmDirCache(t, ctx, ch, dc, "/dir")
		return b, ch, wb, &trace, &mu, hit, unlock
	}

	t.Run("RenameSamePathWaitsForChmod", func(t *testing.T) {
		_, ch, _, trace, mu, hit, unlock := newOrderedHarness(t)
		ctx := context.Background()
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/dir/a.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		waitSignal(t, hit, "chmod /dir/a.txt hit")
		done := make(chan error, 1)
		go func() {
			_, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dir/a.txt", Path2: "/dir/b.txt"})
			done <- err
		}()
		select {
		case err := <-done:
			t.Fatalf("rename finished before in-flight chmod completed (err=%v)", err)
		case <-time.After(60 * time.Millisecond):
		}
		unlock()
		if err := <-done; err != nil {
			t.Fatalf("rename: %v", err)
		}
		mu.Lock()
		got := append([]string(nil), (*trace)...)
		mu.Unlock()
		if len(got) < 2 || got[0] != "CHMOD:/dir/a.txt" || !strings.HasPrefix(got[1], "RENAME:") {
			t.Fatalf("trace = %v, want CHMOD:/dir/a.txt strictly before RENAME", got)
		}
	})

	t.Run("RenameParentDirWaitsForChildChmod", func(t *testing.T) {
		_, ch, _, trace, mu, hit, unlock := newOrderedHarness(t)
		ctx := context.Background()
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/dir/a.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
			t.Fatalf("chmod child: %v", err)
		}
		waitSignal(t, hit, "chmod child hit")
		done := make(chan error, 1)
		go func() {
			_, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dir", Path2: "/dir2"})
			done <- err
		}()
		select {
		case err := <-done:
			t.Fatalf("dir rename finished before child chmod completed (err=%v)", err)
		case <-time.After(60 * time.Millisecond):
		}
		unlock()
		if err := <-done; err != nil {
			t.Fatalf("dir rename: %v", err)
		}
		mu.Lock()
		got := append([]string(nil), (*trace)...)
		mu.Unlock()
		if len(got) < 2 || got[0] != "CHMOD:/dir/a.txt" || !strings.HasPrefix(got[1], "RENAME:") {
			t.Fatalf("trace = %v, want CHMOD:/dir/a.txt strictly before RENAME", got)
		}
	})

	t.Run("AncestorDirChmodDoesNotBlockChildRenameOrUpload", func(t *testing.T) {
		_, ch, wb, _, _, hit, unlock := newOrderedHarness(t)
		defer unlock()
		ctx := context.Background()
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/dir", HasMode: true, Mode: 0o700, Size: -1}); err != nil {
			t.Fatalf("chmod /dir: %v", err)
		}
		waitSignal(t, hit, "chmod /dir hit")
		// Child rename and WaitBeforeUpload must NOT wait on ancestor dir chmod.
		renameDone := make(chan error, 1)
		go func() {
			_, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dir/other.txt", Path2: "/dir/moved.txt"})
			renameDone <- err
		}()
		select {
		case err := <-renameDone:
			if err != nil {
				t.Fatalf("child rename failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("child rename blocked on unrelated ancestor dir chmod")
		}
		upCtx, upCancel := context.WithTimeout(ctx, 2*time.Second)
		defer upCancel()
		if err := wb.beforeAsyncUpload(upCtx, "/dir/new.txt"); err != nil {
			t.Fatalf("beforeAsyncUpload on child blocked/errored: %v", err)
		}
	})

	t.Run("LinkUnlinkTruncateOpenFsyncWaitForExactChmod", func(t *testing.T) {
		for _, opName := range []string{"link", "unlink", "truncate", "open_wronly", "open_creat_wronly", "fsync"} {
			t.Run(opName, func(t *testing.T) {
				_, ch, _, trace, mu, hit, unlock := newOrderedHarness(t)
				ctx := context.Background()
				if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/dir/a.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
					t.Fatalf("chmod: %v", err)
				}
				waitSignal(t, hit, opName+" chmod hit")
				done := make(chan error, 1)
				go func() {
					var err error
					switch opName {
					case "link":
						_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpLink, Path: "/dir/a.txt", Path2: "/dir/link.txt"})
					case "unlink":
						_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/dir/a.txt"})
					case "truncate":
						_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/dir/a.txt", HasSize: true, Size: 2})
					case "open_wronly":
						res, oerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/dir/a.txt", Flags: uint32(syscall.O_WRONLY)})
						if oerr == nil && res.Handle != nil {
							_ = res.Handle.Release(ctx)
						}
						err = oerr
					case "open_creat_wronly":
						res, oerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/dir/a.txt", Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY)})
						if oerr == nil && res.Handle != nil {
							_ = res.Handle.Release(ctx)
						}
						err = oerr
					case "fsync":
						_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpFsync, Path: "/dir/a.txt"})
					}
					done <- err
				}()
				select {
				case err := <-done:
					t.Fatalf("%s completed before in-flight chmod finished (err=%v)", opName, err)
				case <-time.After(60 * time.Millisecond):
				}
				unlock()
				if err := <-done; err != nil {
					t.Fatalf("%s failed: %v", opName, err)
				}
				mu.Lock()
				got := append([]string(nil), (*trace)...)
				mu.Unlock()
				if len(got) == 0 || got[0] != "CHMOD:/dir/a.txt" {
					t.Fatalf("%s trace = %v, want CHMOD:/dir/a.txt first", opName, got)
				}
			})
		}
	})
}

func TestAsyncChmodErrorHandlingAndDeleteRecovery(t *testing.T) {
	t.Run("ForbiddenFlipsSyncFallbackWithoutPoisoningDrain", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/a.txt", []byte("a"))
		b.Seed("/b.txt", []byte("b"))

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
				http.Error(w, `{"error":"chmod is owner-only"}`, http.StatusForbidden)
				return
			}
			b.ServeHTTP(w, r)
		}))
		defer ts.Close()

		cl := client.New(ts.URL, "")
		dc := dircache.New(30 * time.Second)
		coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
		if err != nil {
			t.Fatalf("core.New: %v", err)
		}
		coreExt.Attach(dc)
		wb, err := New(Options{
			Policy:              PolicyWriteBack,
			Client:              cl,
			RemoteRoot:          "/",
			WriteCacheDir:       t.TempDir(),
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("writeback.New: %v", err)
		}
		defer func() { _ = wb.Stop(context.Background()) }()
		wb.SetNamespaceCache(dc)

		ch, err := fs.NewChain(wb, coreExt)
		if err != nil {
			t.Fatalf("fs.NewChain: %v", err)
		}
		ctx := context.Background()
		warmDirCache(t, ctx, ch, dc, "/")

		// First chmod executes async, gets 403, records chmodForbidden, does NOT poison Drain.
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/a.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
			t.Fatalf("first chmod: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain after 403 chmod should succeed without poisoning, got: %v", err)
		}
		if !wb.chmodForbidden.Load() {
			t.Fatalf("expected chmodForbidden flag to be set after 403")
		}
		// Second chmod falls back synchronously and surfaces the 403 error directly.
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/b.txt", HasMode: true, Mode: 0o755, Size: -1}); err == nil {
			t.Fatalf("expected second chmod after chmodForbidden to fail synchronously")
		}
	})

	t.Run("Transient503And404ReplicaLagRetryAndSucceed", func(t *testing.T) {
		var attempts404, attempts503 atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
				switch p {
				case "/lag404":
					if attempts404.Add(1) <= 2 {
						http.Error(w, "not found", http.StatusNotFound)
						return
					}
					w.WriteHeader(http.StatusOK)
					return
				case "/vanished404":
					http.Error(w, "not found", http.StatusNotFound)
					return
				case "/flaky503":
					if attempts503.Add(1) == 1 {
						http.Error(w, "unavailable", http.StatusServiceUnavailable)
						return
					}
					w.WriteHeader(http.StatusOK)
					return
				}
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer ts.Close()

		cl := client.New(ts.URL, "")
		q := newAsyncNamespaceQueue(cl, "/", 3, nil)
		defer q.Stop()

		for _, p := range []string{"/lag404", "/vanished404", "/flaky503"} {
			if err := q.EnqueueChmod(p, false, 0o755); err != nil {
				t.Fatalf("EnqueueChmod(%s): %v", p, err)
			}
		}
		if err := q.WaitIdle(context.Background()); err != nil {
			t.Fatalf("WaitIdle should succeed after bounded retries / dropped 404, got: %v", err)
		}
		if got := attempts404.Load(); got != 3 {
			t.Errorf("lag404 attempts = %d, want 3", got)
		}
		if got := attempts503.Load(); got != 2 {
			t.Errorf("flaky503 attempts = %d, want 2", got)
		}
	})

	t.Run("Persistent500SurfacesOnDrainButUnlinkAndRmdirCanRecover", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.SeedDir("/d", 0o755)
		b.Seed("/d/bad.txt", []byte("x"))

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
				http.Error(w, "server error", http.StatusInternalServerError)
				return
			}
			if r.Method == http.MethodDelete && strings.TrimPrefix(r.URL.Path, "/v1/fs") == "/d" {
				if _, exists := b.Node("/d/bad.txt"); exists {
					http.Error(w, "directory not empty", http.StatusConflict)
					return
				}
			}
			b.ServeHTTP(w, r)
		}))
		defer ts.Close()

		cl := client.New(ts.URL, "")
		dc := dircache.New(30 * time.Second)
		coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
		if err != nil {
			t.Fatalf("core.New: %v", err)
		}
		coreExt.Attach(dc)
		wb, err := New(Options{
			Policy:              PolicyWriteBack,
			Client:              cl,
			RemoteRoot:          "/",
			WriteCacheDir:       t.TempDir(),
			WriteCacheFreeRatio: -1,
		})
		if err != nil {
			t.Fatalf("writeback.New: %v", err)
		}
		defer func() { _ = wb.Stop(context.Background()) }()
		wb.SetNamespaceCache(dc)

		ch, err := fs.NewChain(wb, coreExt)
		if err != nil {
			t.Fatalf("fs.NewChain: %v", err)
		}
		ctx := context.Background()
		warmDirCache(t, ctx, ch, dc, "/")
		warmDirCache(t, ctx, ch, dc, "/d")

		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/d/bad.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
			t.Fatalf("async chmod: %v", err)
		}
		if err := wb.Drain(ctx); err == nil {
			t.Fatalf("expected Drain to report persistent 500 chmod error")
		}

		// Failed rmdir (ENOTEMPTY) must NOT clear /d/bad.txt's failure.
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRmdir, Path: "/d"}); err == nil {
			t.Fatalf("expected rmdir on non-empty /d to fail")
		}
		if err := wb.Drain(ctx); err == nil {
			t.Fatalf("failed rmdir must preserve child chmod failure")
		}

		// Unlink /d/bad.txt succeeds despite the earlier failed chmod and clears its failure.
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/d/bad.txt"}); err != nil {
			t.Fatalf("unlink /d/bad.txt after failed chmod: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain after unlinking failed-chmod path should succeed, got: %v", err)
		}
	})
}

func TestAsyncChmodSyncFallbacks(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/dir", 0o755)
	b.Seed("/dir/file.txt", []byte("hello"))
	b.Seed("/dir/link.txt", []byte("hello"))
	b.Seed("/dir/sym", []byte("target"))
	b.SetNodeMode("/dir/sym", uint32(syscall.S_IFLNK)|0o777)

	var chmodCount atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			chmodCount.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	ctx := context.Background()

	// 1. PolicyCloseSync and PolicyWriteSync stay synchronous (asyncNS == nil).
	for _, pol := range []Policy{PolicyWriteSync, PolicyCloseSync} {
		wb, err := New(Options{Policy: pol, Client: cl, RemoteRoot: "/"})
		if err != nil {
			t.Fatalf("New(%v): %v", pol, err)
		}
		if wb.asyncNS != nil {
			t.Errorf("policy %v must not enable asyncNS", pol)
		}
		_ = wb.Stop(ctx)
	}

	// 2. PolicyWriteBack sync fallbacks: root "/", symlink, hardlink (Nlink>1 or survivor), cold missing path, guarded LocalSetAttr.
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	defer func() { _ = wb.Stop(ctx) }()
	wb.SetNamespaceCache(dc)
	wb.SetSurvivorLookup(func(path string) (string, bool) {
		if path == "/dir/link.txt" {
			return "/dir/file.txt", true
		}
		return "", false
	})

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	warmDirCache(t, ctx, ch, dc, "/dir")

	// Cold missing path -> sync ENOENT.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/dir/does-not-exist", HasMode: true, Mode: 0o600, Size: -1}); !errors.Is(err, fs.ErrNotFound) {
		t.Errorf("cold missing chmod err = %v, want ErrNotFound", err)
	}

	// Root "/" -> sync (must not enqueue async).
	before := chmodCount.Load()
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
		t.Fatalf("root chmod: %v", err)
	}
	if chmodCount.Load() == before {
		t.Errorf("root chmod should execute synchronously before returning")
	}

	// Symlink -> sync (must not enqueue async).
	if _, _, handled := wb.tryAsyncChmod(&fs.Op{Kind: fs.OpSetAttr, Path: "/dir/sym", HasMode: true, Mode: 0o755, Size: -1}); handled {
		t.Errorf("symlink chmod must not be handled asynchronously")
	}

	// Hardlink via survivorOf -> sync.
	if _, _, handled := wb.tryAsyncChmod(&fs.Op{Kind: fs.OpSetAttr, Path: "/dir/link.txt", HasMode: true, Mode: 0o600, Size: -1}); handled {
		t.Errorf("hardlink chmod (survivorOf) must not be handled asynchronously")
	}

	// Hardlink via KnownAttr.Nlink > 1 -> sync.
	if _, _, handled := wb.tryAsyncChmod(&fs.Op{
		Kind: fs.OpSetAttr, Path: "/dir/file.txt", HasMode: true, Mode: 0o600, Size: -1,
		KnownAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 5, Rev: 1, Nlink: 2},
	}); handled {
		t.Errorf("hardlink chmod (Nlink > 1) must not be handled asynchronously")
	}

	// Directory with production KnownAttr.Nlink == 2 MUST still take async fast path.
	if res, err, handled := wb.tryAsyncChmod(&fs.Op{
		Kind: fs.OpSetAttr, Path: "/dir", HasMode: true, Mode: 0o700, Size: -1,
		KnownAttr: &fs.Attr{Kind: fs.KindDir, Mode: 0o755, Nlink: 2},
	}); !handled || err != nil || res.Attr == nil || res.Attr.Mode != 0o700 {
		t.Errorf("directory chmod with Nlink=2 = (handled=%v err=%v attr=%+v), want async handled/nil/0700", handled, err, res.Attr)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain after dir Nlink=2 chmod: %v", err)
	}

	// Published-layer guarded op (LocalSetAttr != nil) -> sync.
	var outcome fs.LocalSetAttrOutcome
	if _, _, handled := wb.tryAsyncChmod(&fs.Op{
		Kind: fs.OpSetAttr, Path: "/dir/file.txt", HasMode: true, Mode: 0o600, Size: -1,
		LocalSetAttr: &outcome,
	}); handled {
		t.Errorf("guarded LocalSetAttr chmod must not be handled asynchronously")
	}
}

func TestAsyncChmodPreservesStructuralFailure(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("mkdir"):
			http.Error(w, "forbidden", http.StatusForbidden)
		case r.Method == http.MethodPost && r.URL.Query().Has("chmod"):
			http.Error(w, "not found", http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 2, nil)
	t.Cleanup(q.Stop)

	ctx := context.Background()
	if err := q.EnqueueMkdir("/bad-dir", 0o755); err != nil {
		t.Fatalf("EnqueueMkdir: %v", err)
	}
	if err := q.WaitIdle(ctx); err == nil {
		t.Fatal("expected Mkdir failure to be recorded")
	}

	// Subsequent chmod on the failed directory gets 404 (dropped cleanly), but
	// must NEVER erase the recorded Mkdir structural failure.
	if err := q.EnqueueChmod("/bad-dir", true, 0o700); err != nil {
		t.Fatalf("EnqueueChmod: %v", err)
	}
	if err := q.WaitIdle(ctx); err == nil {
		t.Fatal("EnqueueChmod + 404 drop erased earlier Mkdir failure; Drain would falsely succeed")
	} else if !strings.Contains(err.Error(), "async mkdir") {
		t.Fatalf("preserved error = %v, want original async mkdir failure", err)
	}
}

func TestAsyncChmodSyncRecoveryClearsPriorChmodFailure(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/recover.txt", []byte("data"))
	b.SetNodeMode("/recover.txt", 0o644)

	var failChmod atomic.Bool
	failChmod.Store(true)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") && failChmod.Load() {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	// Trigger a permanent async chmod failure.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/recover.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
		t.Fatalf("initial async chmod: %v", err)
	}
	if err := wb.Drain(ctx); err == nil {
		t.Fatal("expected Drain to report persistent 500 chmod error")
	}

	// Recover server and issue a synchronous fallback chmod (forced by clearing DirCache).
	failChmod.Store(false)
	dc.InvalidateAll()
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/recover.txt", HasMode: true, Mode: 0o750, Size: -1}); err != nil {
		t.Fatalf("synchronous recovery chmod blocked by stale async error: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain after successful sync chmod recovery should clear stale chmod error, got: %v", err)
	}
	if n, ok := b.Node("/recover.txt"); !ok || n.Mode&0o777 != 0o750 {
		t.Fatalf("remote mode = %o (ok=%v), want 0750", n.Mode, ok)
	}
}

func TestAsyncChmodAbandonCancelsInFlightRequestPromptly(t *testing.T) {
	started := make(chan struct{}, 1)
	handlerGate := make(chan struct{})
	var gateOnce sync.Once
	unlockHandler := func() { gateOnce.Do(func() { close(handlerGate) }) }
	var reqCount atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			reqCount.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-handlerGate:
			}
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 2, nil)
	t.Cleanup(q.Stop)
	// Release the stalled server handler before ts.Close runs (LIFO cleanup).
	t.Cleanup(unlockHandler)

	if err := q.EnqueueChmod("/stuck", false, 0o755); err != nil {
		t.Fatalf("EnqueueChmod: %v", err)
	}
	waitSignal(t, started, "in-flight chmod start")

	// Abandon must cancel the client request and return immediately even while
	// the server handler is still stalled (before unlockHandler runs).
	start := time.Now()
	q.Abandon()
	if dur := time.Since(start); dur > 2*time.Second {
		t.Fatalf("Abandon blocked %v waiting on canceled HTTP chmod, want prompt return", dur)
	}
	if got := reqCount.Load(); got != 1 {
		t.Errorf("chmod HTTP attempts across Abandon = %d, want 1 (no post-abandon retry)", got)
	}
}

func TestAsyncChmodInteractiveFsyncWaitsForQueuedChmod(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/int.txt", []byte("hello"))
	b.SetNodeMode("/int.txt", 0o644)

	gate := make(chan struct{})
	var gateOnce sync.Once
	unlock := func() { gateOnce.Do(func() { close(gate) }) }
	hit := make(chan struct{}, 2)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			hit <- struct{}{}
			<-gate
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	st, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatalf("NewStaging: %v", err)
	}
	t.Cleanup(st.Close)

	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		SyncMode:            "interactive",
		Client:              cl,
		RemoteRoot:          "/",
		Staging:             st,
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(unlock)
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	openRes, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/int.txt", Flags: uint32(syscall.O_RDONLY)})
	if err != nil {
		t.Fatalf("open O_RDONLY: %v", err)
	}
	t.Cleanup(func() { _ = openRes.Handle.Release(context.Background()) })

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/int.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	waitSignal(t, hit, "interactive chmod hit")

	syncDone := make(chan error, 1)
	go func() {
		syncDone <- openRes.Handle.Sync(ctx)
	}()
	select {
	case err := <-syncDone:
		t.Fatalf("interactive fsync returned before queued chmod finished (err=%v)", err)
	case <-time.After(60 * time.Millisecond):
	}
	unlock()
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatalf("interactive fsync: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("interactive fsync did not return after chmod completed")
	}
	if n, ok := b.Node("/int.txt"); !ok || n.Mode&0o777 != 0o755 {
		t.Fatalf("remote mode after interactive fsync = %o (ok=%v), want 0755", n.Mode, ok)
	}
}

func TestAsyncChmodUnlinkSecondWaitErrorRollsBackWriter(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/rdir", 0o755)
	b.Seed("/rdir/keep.txt", []byte("base"))

	gate := make(chan struct{})
	var gateOnce sync.Once
	unlock := func() { gateOnce.Do(func() { close(gate) }) }
	chmodHit := make(chan struct{}, 2)

	var (
		snapOnce                  sync.Once
		sawUnlinkedDuringSnapshot atomic.Bool
		snapshotServed            = make(chan struct{})
		writerHandle              atomic.Pointer[bufferingHandle]
		wbRef                     atomic.Pointer[Writeback]
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		isSnapGet := r.Method == http.MethodGet && p == "/rdir/keep.txt" && !r.URL.Query().Has("list")
		if isSnapGet {
			// This GET runs inside markUnlinkedSnapshotCtx AFTER the first
			// WaitPathIgnoringChmodFailures has passed and AFTER writer.txt
			// has been marked unlinked=true. Enqueue a blocked chmod now so
			// the SECOND WaitPathIgnoringChmodFailures blocks and then fails
			// on cancellation, exercising rollback().
			snapOnce.Do(func() {
				if bh := writerHandle.Load(); bh != nil {
					bh.mu.Lock()
					u := bh.unlinked
					bh.mu.Unlock()
					sawUnlinkedDuringSnapshot.Store(u)
				}
				if wb := wbRef.Load(); wb != nil && wb.asyncNS != nil {
					_ = wb.asyncNS.EnqueueChmod("/rdir/keep.txt", false, 0o700)
					select {
					case <-chmodHit:
					case <-time.After(3 * time.Second):
					}
				}
			})
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			chmodHit <- struct{}{}
			<-gate
		}
		b.ServeHTTP(w, r)
		if isSnapGet {
			select {
			case <-snapshotServed:
			default:
				close(snapshotServed)
			}
		}
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(unlock)
	wb.SetNamespaceCache(dc)
	wbRef.Store(wb)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")
	warmDirCache(t, ctx, ch, dc, "/rdir")

	// Open a clean reader on /rdir/keep.txt so markUnlinkedSnapshotCtx issues
	// GET /rdir/keep.txt after marking all handles under /rdir as unlinked=true.
	rRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/rdir/keep.txt",
		Flags: uint32(syscall.O_RDONLY),
	})
	if err != nil {
		t.Fatalf("open clean reader: %v", err)
	}
	t.Cleanup(func() { _ = rRes.Handle.Release(context.Background()) })

	// Open a dirty writer under /rdir.
	wRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/rdir/writer.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatalf("create writer: %v", err)
	}
	if err := wRes.Handle.Write(ctx, 0, []byte("precious-data")); err != nil {
		t.Fatalf("write: %v", err)
	}
	bh := writebackHandleOf(wRes.Handle)
	writerHandle.Store(bh)

	// Issue rmdir /rdir: the first wait passes (nothing queued yet),
	// markUnlinkedSnapshotCtx marks writer.txt unlinked=true and triggers our
	// blocked chmod on /rdir/keep.txt, and we cancel rmCtx ONLY AFTER the
	// snapshot GET has returned 200 and rmdir is parked inside the SECOND wait.
	rmCtx, rmCancel := context.WithCancel(ctx)
	defer rmCancel()
	rmDone := make(chan error, 1)
	go func() {
		_, rerr := ch.Dispatch(rmCtx, &fs.Op{Kind: fs.OpRmdir, Path: "/rdir"})
		rmDone <- rerr
	}()

	select {
	case <-snapshotServed:
	case <-time.After(5 * time.Second):
		rmCancel()
		t.Fatal("timed out waiting for markUnlinkedSnapshotCtx GET to finish")
	}
	waitDeadline := time.Now().Add(5 * time.Second)
	for wb.asyncNS.WaiterCount() == 0 {
		if time.Now().After(waitDeadline) {
			rmCancel()
			t.Fatal("timed out waiting for rmdir to enter second asyncNS wait")
		}
		time.Sleep(2 * time.Millisecond)
	}
	rmCancel()

	select {
	case rerr := <-rmDone:
		if rerr == nil {
			t.Fatal("expected rmdir with canceled context to fail on second wait")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for canceled rmdir to return")
	}

	if !sawUnlinkedDuringSnapshot.Load() {
		t.Fatal("test did not reach markUnlinkedSnapshotCtx (writer was never marked unlinked)")
	}
	bh.mu.Lock()
	stillUnlinked := bh.unlinked
	bh.mu.Unlock()
	if stillUnlinked {
		t.Fatal("writer remained marked unlinked=true after second rmdir wait failed")
	}
	unlock()
	if err := wRes.Handle.Flush(ctx); err != nil {
		t.Fatalf("writer Flush after failed rmdir: %v", err)
	}
	if err := wRes.Handle.Release(ctx); err != nil {
		t.Fatalf("writer Release: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if n, ok := b.Node("/rdir/writer.txt"); !ok || string(n.Data) != "precious-data" {
		t.Fatalf("writer data lost after failed rmdir: ok=%v data=%q", ok, string(n.Data))
	}
}

func TestAsyncChmodCombinedModeAndSizeStaysSyncOnForbidden(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/combo.txt", []byte("hello-world"))
	b.SetNodeMode("/combo.txt", 0o644)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, `{"error":"chmod denied"}`, http.StatusForbidden)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	// Combined HasMode + HasSize on a clean landed file must keep the chmod
	// half synchronous so HTTP 403 aborts BEFORE the truncate runs.
	_, err = ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/combo.txt",
		HasMode: true,
		Mode:    0o755,
		HasSize: true,
		Size:    0,
	})
	if err == nil {
		t.Fatal("combined mode+size SetAttr with 403 chmod succeeded, want synchronous denial")
	}
	if n, ok := b.Node("/combo.txt"); !ok || string(n.Data) != "hello-world" {
		t.Fatalf("file was truncated despite denied chmod: ok=%v data=%q", ok, string(n.Data))
	}
}

func TestAsyncChmodListingRowDoesNotHideRemoteContentChange(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/dir", 0o755)
	b.Seed("/dir/f.txt", []byte("old"))
	b.SetNodeMode("/dir/f.txt", 0o644)

	ts := httptest.NewServer(b)
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/dir")

	// Another client updates /dir/f.txt remotely after this mount listed /dir.
	b.Seed("/dir/f.txt", []byte("updated-remote-bytes"))
	b.SetNodeMode("/dir/f.txt", 0o644)

	if _, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/dir/f.txt",
		HasMode: true,
		Mode:    0o755,
		Size:    -1,
	}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	if item, kind := dc.LookupNamespace("/dir", "f.txt"); kind != fs.LookupPositive || item.LocalMutation || item.Mode != 0o755 {
		t.Fatalf("DirCache row after async chmod = (%+v, %v), want LocalMutation=false mode=0755", item, kind)
	}
	ga, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/dir/f.txt"})
	if err != nil || ga.Attr == nil {
		t.Fatalf("OpGetAttr(/dir/f.txt) = (%+v, %v)", ga.Attr, err)
	}
	if ga.Attr.Size != 20 || ga.Attr.Mode&0o777 != 0o755 {
		t.Fatalf("OpGetAttr(/dir/f.txt) = size=%d mode=%o, want size=20 mode=0755 (remote content change must not be hidden)", ga.Attr.Size, ga.Attr.Mode&0o777)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
}

func TestAsyncChmodReadOnlyHandleDoesNotSuppressRollback(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/ro.txt", []byte("readonly-content"))
	b.SetNodeMode("/ro.txt", 0o644)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	bus := fs.NewEventBus()
	var (
		evMu   sync.Mutex
		events []fs.Event
	)
	bus.On(fs.EventInvalidated, func(e fs.Event) {
		evMu.Lock()
		events = append(events, e)
		evMu.Unlock()
	})

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
		Events:              bus,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	// Open a clean O_RDONLY handle on /ro.txt.
	rRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/ro.txt",
		Flags: uint32(syscall.O_RDONLY),
	})
	if err != nil {
		t.Fatalf("open O_RDONLY: %v", err)
	}
	t.Cleanup(func() { _ = rRes.Handle.Release(context.Background()) })

	if _, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/ro.txt",
		HasMode: true,
		Mode:    0o755,
		Size:    -1,
	}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain after 403 chmod: %v", err)
	}

	evMu.Lock()
	gotEvents := append([]fs.Event(nil), events...)
	evMu.Unlock()
	found := false
	for _, ev := range gotEvents {
		if ev.Path == "/ro.txt" && ev.ClearMode && ev.HasRestoreMode && ev.RestoreMode == 0o644 {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected rollback EventInvalidated(ClearMode=true, RestoreMode=0644) despite open O_RDONLY handle; got events=%+v", gotEvents)
	}
	if _, kind := dc.LookupNamespace("/", "ro.txt"); kind == fs.LookupPositive {
		t.Fatal("DirCache row for /ro.txt was not invalidated on 403 rollback with open O_RDONLY handle")
	}
}

func TestAsyncChmodInFlightSuccessAdvancesQueuedChmodBaseline(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/base", 0o770)

	gateA := make(chan struct{})
	var gateAOnce sync.Once
	unlockA := func() { gateAOnce.Do(func() { close(gateA) }) }
	hitA := make(chan struct{}, 1)
	var chmodCalls atomic.Int32

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			n := chmodCalls.Add(1)
			if n == 1 {
				hitA <- struct{}{}
				<-gateA
				b.ServeHTTP(w, r)
				return
			}
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	bus := fs.NewEventBus()
	var (
		evMu   sync.Mutex
		events []fs.Event
	)
	bus.On(fs.EventInvalidated, func(e fs.Event) {
		evMu.Lock()
		events = append(events, e)
		evMu.Unlock()
	})

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
		Events:              bus,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	t.Cleanup(unlockA)
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	// Chmod A: 0770 -> 0700 (blocked in flight on the server).
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/base", HasMode: true, Mode: 0o700, Size: -1}); err != nil {
		t.Fatalf("chmod A: %v", err)
	}
	select {
	case <-hitA:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for chmod A to reach server")
	}

	// Chmod B: 0700 -> 0750 queued while A is still in flight.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/base", HasMode: true, Mode: 0o750, Size: -1}); err != nil {
		t.Fatalf("chmod B: %v", err)
	}

	// Let A succeed (server now has 0700), then B hits 403 and must restore 0700 (NOT 0770).
	unlockA()
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if n, ok := b.Node("/base"); !ok || n.Mode&0o777 != 0o700 {
		t.Fatalf("remote /base mode = %o (ok=%v), want 0700", n.Mode, ok)
	}

	evMu.Lock()
	gotEvents := append([]fs.Event(nil), events...)
	evMu.Unlock()
	found := false
	for _, ev := range gotEvents {
		if ev.Path == "/base" && ev.ClearMode {
			if !ev.HasRestoreMode || ev.RestoreMode != 0o700 {
				t.Fatalf("rollback event for B restored mode=%o (has=%v), want 0700 (last applied mode)", ev.RestoreMode, ev.HasRestoreMode)
			}
			found = true
		}
	}
	if !found {
		t.Fatalf("expected rollback EventInvalidated for /base; got %+v", gotEvents)
	}
}

func TestAsyncChmodDropped404InvalidatesCachedEntry(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/gone.txt", []byte("bye"))
	b.SetNodeMode("/gone.txt", 0o644)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			p := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/fs"), "/")
			if _, ok := b.Node(p); !ok {
				http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
				return
			}
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")
	// Also seed as LocalMutation to verify even a local row is removed on 404 drop.
	dc.Upsert("/", fs.DirEntryInfo{Name: "gone.txt", Size: 3, Rev: 1, Mode: 0o644, HasMode: true, LocalMutation: true})

	// Another client deletes /gone.txt on the server.
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, ts.URL+"/v1/fs/gone.txt", nil)
	if err != nil {
		t.Fatalf("new delete req: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("remote delete: %v", err)
	}
	_ = resp.Body.Close()

	// Async chmod hits 404 retries, drops the stale chmod, succeeds on Drain,
	// and invalidates the vanished cache entry so stat reports ENOENT.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/gone.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain after 404-dropped chmod should succeed, got: %v", err)
	}
	if _, kind := dc.LookupNamespace("/", "gone.txt"); kind == fs.LookupPositive {
		t.Fatal("vanished /gone.txt remained LookupPositive in DirCache after 404-dropped chmod")
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/gone.txt"}); !fs.IsNotFound(err) {
		t.Fatalf("OpGetAttr(/gone.txt) after 404-dropped chmod = %v, want ENOENT", err)
	}
}

func TestAsyncChmodTerminal500RevertsLocalModeAndFailsDrain(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/errdir", 0o770)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	bus := fs.NewEventBus()
	var (
		evMu   sync.Mutex
		events []fs.Event
	)
	bus.On(fs.EventInvalidated, func(e fs.Event) {
		evMu.Lock()
		events = append(events, e)
		evMu.Unlock()
	})

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
		Events:              bus,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/errdir", HasMode: true, Mode: 0o700, Size: -1}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	if err := wb.Drain(ctx); err == nil {
		t.Fatal("Drain succeeded after terminal 500 chmod, want error")
	}
	if wb.chmodForbidden.Load() {
		t.Fatal("terminal 500 chmod should not flip chmodForbidden")
	}

	evMu.Lock()
	gotEvents := append([]fs.Event(nil), events...)
	evMu.Unlock()
	found := false
	for _, ev := range gotEvents {
		if ev.Path == "/errdir" && ev.ClearMode && ev.HasRestoreMode && ev.RestoreMode == 0o770 {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected rollback EventInvalidated(ClearMode=true, RestoreMode=0770) on terminal 500; got %+v", gotEvents)
	}
	if _, kind := dc.LookupNamespace("/", "errdir"); kind == fs.LookupPositive {
		t.Fatal("DirCache row for /errdir was not invalidated on terminal 500 chmod")
	}
}

func TestAsyncChmod401EmitsKernelInvalidateCheckoutReset(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/auth.txt", []byte("data"))
	b.SetNodeMode("/auth.txt", 0o644)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && (r.URL.Query().Has("chmod") || r.URL.Query().Has("mkdir")) {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	bus := fs.NewEventBus()
	resetCh := make(chan fs.Event, 4)
	bus.On(fs.EventCheckout, func(e fs.Event) {
		resetCh <- e
	})

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
		Events:              bus,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/auth.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	if err := wb.Drain(ctx); err == nil {
		t.Fatal("Drain succeeded after 401 async chmod, want error")
	}
	select {
	case ev := <-resetCh:
		if !ev.KernelInvalidate || ev.Path != "/" {
			t.Fatalf("401 EventCheckout = %+v, want KernelInvalidate=true Path=/", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for EventCheckout(KernelInvalidate=true) on 401 async chmod")
	}
}

func TestAsyncChmodTruncateAndWritableOpenProceedAfterSettledChmodFailure(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/trunc.txt", []byte("hello-world"))
	b.SetNodeMode("/trunc.txt", 0o644)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, "chmod unavailable", http.StatusInternalServerError)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/trunc.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	if err := wb.Drain(ctx); err == nil {
		t.Fatal("expected Drain to report settled 500 chmod error")
	}

	// Path-based truncate and writable open must NOT be wedged by the settled
	// chmod-only failure.
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/trunc.txt", HasSize: true, Size: 5}); err != nil {
		t.Fatalf("path truncate after settled chmod failure = %v, want nil", err)
	}
	if n, ok := b.Node("/trunc.txt"); !ok || string(n.Data) != "hello" {
		t.Fatalf("remote /trunc.txt after truncate = (%v, %q), want \"hello\"", ok, string(n.Data))
	}
	oRes, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/trunc.txt", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatalf("writable open after settled chmod failure = %v, want nil", err)
	}
	if err := oRes.Handle.Release(ctx); err != nil {
		t.Fatalf("release writable handle: %v", err)
	}
}

func TestAsyncChmodStaleBaselineAfterRevertDeclinesAsyncEnqueue(t *testing.T) {
	gate := make(chan struct{})
	var gateOnce sync.Once
	unlock := func() { gateOnce.Do(func() { close(gate) }) }
	hit := make(chan struct{}, 2)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			hit <- struct{}{}
			<-gate
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 2, nil)
	t.Cleanup(q.Stop)
	t.Cleanup(unlock)

	// When no predecessor is in flight and isBaselineStale returns true,
	// EnqueueChmodChecked must decline to enqueue instead of recording a stale baseline.
	seq, enqueued, err := q.EnqueueChmodChecked("/d", true, 0o750, 0o700, true, func() bool { return true })
	if err != nil || enqueued || seq != 0 {
		t.Fatalf("EnqueueChmodChecked with stale baseline and no in-flight op = (%d, %v, %v), want (0, false, nil)", seq, enqueued, err)
	}
	if q.PendingCount() != 0 {
		t.Fatalf("PendingCount = %d, want 0 after declined enqueue", q.PendingCount())
	}

	// When a predecessor IS still in flight, EnqueueChmodChecked inherits its
	// true prevMode (0770) even if isBaselineStale would return true.
	if err := q.EnqueueChmodWithPrev("/d", true, 0o700, 0o770, true); err != nil {
		t.Fatalf("EnqueueChmodWithPrev A: %v", err)
	}
	select {
	case <-hit:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for chmod A")
	}
	seq, enqueued, err = q.EnqueueChmodChecked("/d", true, 0o750, 0o700, true, func() bool { return true })
	if err != nil || !enqueued || seq == 0 {
		t.Fatalf("EnqueueChmodChecked with in-flight predecessor = (%d, %v, %v), want (>0, true, nil)", seq, enqueued, err)
	}
	q.mu.Lock()
	var gotPrev uint32
	var gotHasPrev bool
	if last := q.lastQueuedByPath["/d"]; last != nil {
		gotPrev, gotHasPrev = last.prevMode, last.hasPrevMode
	}
	q.mu.Unlock()
	if !gotHasPrev || gotPrev != 0o770 {
		t.Fatalf("queued B baseline = (%o, %v), want (0770, true)", gotPrev, gotHasPrev)
	}
	unlock()
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
}

func TestAsyncChmodActiveRollbackBlocksSuccessorAdmissionAndKeepsHasActiveChmod(t *testing.T) {
	revertEntered := make(chan struct{})
	revertGate := make(chan struct{})
	var revertOnce sync.Once
	unlockRevert := func() { revertOnce.Do(func() { close(revertGate) }) }

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	q := newAsyncNamespaceQueue(cl, "/", 2, nil)
	q.onChmodRevert = func(path string, seq uint64, outcome asyncChmodOutcome, stillCurrent bool, prevMode uint32, hasPrevMode bool) {
		close(revertEntered)
		<-revertGate
	}
	t.Cleanup(q.Stop)
	t.Cleanup(unlockRevert)

	if err := q.EnqueueChmodWithPrev("/d", true, 0o700, 0o770, true); err != nil {
		t.Fatalf("EnqueueChmodWithPrev: %v", err)
	}
	select {
	case <-revertEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for rollback callback to start")
	}

	// While rollback callback is running:
	// 1. PendingChmod overlay is already retired (EndChmodStat won't republish 0700).
	if q.HasPendingChmod("/d") {
		t.Fatal("HasPendingChmod(/d) = true during rollback callback, want false")
	}
	// 2. HasActiveChmod is still true so writable opens still wait for rollback.
	if !q.HasActiveChmod("/d") {
		t.Fatal("HasActiveChmod(/d) = false during rollback callback, want true")
	}
	// 3. EnqueueChmodChecked declines successor admission while predecessor is reverting.
	seq, enqueued, err := q.EnqueueChmodChecked("/d", true, 0o750, 0o770, true, nil)
	if err != nil || enqueued || seq != 0 {
		t.Fatalf("EnqueueChmodChecked during active rollback = (%d, %v, %v), want (0, false, nil)", seq, enqueued, err)
	}

	unlockRevert()
	if err := q.WaitIdle(context.Background()); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	if q.HasActiveChmod("/d") {
		t.Fatal("HasActiveChmod(/d) = true after WaitIdle, want false")
	}
}

func TestAsyncChmodWritableOpenDuringActiveRollbackWaitsAndDoesNotSuppressRevert(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f.txt", []byte("data"))
	b.SetNodeMode("/f.txt", 0o644)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("chmod") {
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	bus := fs.NewEventBus()
	var reverted atomic.Bool
	bus.On(fs.EventInvalidated, func(e fs.Event) {
		if e.Path == "/f.txt" && e.ClearMode && e.HasRestoreMode && e.RestoreMode == 0o644 {
			reverted.Store(true)
		}
	})

	cl := client.New(ts.URL, "")
	dc := dircache.New(30 * time.Second)
	coreExt, err := core.New(cl, core.Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	coreExt.Attach(dc)
	wb, err := New(Options{
		Policy:              PolicyWriteBack,
		Client:              cl,
		RemoteRoot:          "/",
		WriteCacheDir:       t.TempDir(),
		WriteCacheFreeRatio: -1,
		UploadConcurrency:   2,
		Events:              bus,
	})
	if err != nil {
		t.Fatalf("writeback.New: %v", err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	wb.SetNamespaceCache(dc)

	// Wrap onChmodRevert to pause BEFORE wb.onAsyncChmodRevert checks w.handleFor(path),
	// creating the exact rollback window after pendingChmods has been retired.
	revertEntered := make(chan struct{})
	revertGate := make(chan struct{})
	var revertOnce sync.Once
	unlockRevert := func() { revertOnce.Do(func() { close(revertGate) }) }
	t.Cleanup(unlockRevert)
	origRevert := wb.asyncNS.onChmodRevert
	wb.asyncNS.onChmodRevert = func(path string, seq uint64, outcome asyncChmodOutcome, stillCurrent bool, prevMode uint32, hasPrevMode bool) {
		close(revertEntered)
		<-revertGate
		origRevert(path, seq, outcome, stillCurrent, prevMode, hasPrevMode)
	}

	ch, err := fs.NewChain(wb, coreExt)
	if err != nil {
		t.Fatalf("fs.NewChain: %v", err)
	}
	ctx := context.Background()
	warmDirCache(t, ctx, ch, dc, "/")

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f.txt", HasMode: true, Mode: 0o755, Size: -1}); err != nil {
		t.Fatalf("async chmod: %v", err)
	}
	select {
	case <-revertEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for rollback window")
	}

	// Launch a writable open during the active rollback window: HasActiveChmod
	// must hold it until rollback finishes so it neither registers a live writer
	// that suppresses revert nor observes the rejected 0755 mode.
	openDone := make(chan fs.Result, 1)
	openErr := make(chan error, 1)
	go func() {
		res, oerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f.txt", Flags: uint32(syscall.O_RDWR)})
		if oerr != nil {
			openErr <- oerr
			return
		}
		openDone <- res
	}()

	// Wait until the open goroutine is blocked in asyncNS waiting for rollback.
	deadline := time.Now().Add(3 * time.Second)
	for wb.asyncNS.WaiterCount() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("writable open did not block on active chmod rollback")
		}
		time.Sleep(2 * time.Millisecond)
	}
	select {
	case <-openDone:
		t.Fatal("writable open completed before chmod rollback finished")
	case oerr := <-openErr:
		t.Fatalf("writable open failed early: %v", oerr)
	default:
	}

	unlockRevert()
	select {
	case oerr := <-openErr:
		t.Fatalf("writable open failed: %v", oerr)
	case res := <-openDone:
		t.Cleanup(func() { _ = res.Handle.Release(context.Background()) })
		if res.Attr == nil || res.Attr.Mode&0o777 != 0o644 {
			t.Fatalf("writable open Attr after rollback = %+v, want restored mode 0644", res.Attr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for writable open after rollback")
	}
	if !reverted.Load() {
		t.Fatal("rollback EventInvalidated was suppressed by concurrent writable open")
	}
}
