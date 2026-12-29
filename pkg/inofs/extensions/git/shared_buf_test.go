package git

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/gitcache"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

func readHandleAll(t *testing.T, f inofs.File) string {
	t.Helper()
	var out []byte
	buf := make([]byte, 256)
	var off int64
	for {
		n, err := f.ReadAt(context.Background(), off, buf)
		if err != nil {
			t.Fatalf("handle.ReadAt(off=%d): %v", off, err)
		}
		if n == 0 {
			break
		}
		out = append(out, buf[:n]...)
		off += int64(n)
	}
	return string(out)
}

func assertNoSharedBufs(t *testing.T, g *FS, budget *membudget.Budget) {
	t.Helper()
	g.bufMu.Lock()
	n := len(g.inodeBufs)
	nu := len(g.unlinkedBufs)
	nm := len(g.mutatingPaths)
	g.bufMu.Unlock()
	if n != 0 || nu != 0 || nm != 0 {
		t.Fatalf("expected 0 live/unlinked shared buffers and mutating gates after close, got inodeBufs=%d unlinkedBufs=%d mutatingPaths=%d", n, nu, nm)
	}
	if budget != nil && budget.Used() != 0 {
		t.Fatalf("expected memory budget used == 0 after close, got %d", budget.Used())
	}
}

func TestSharedInodeBufferCoherentHandles(t *testing.T) {
	type sourceKind string
	const (
		srcOverlay  sourceKind = "overlay"
		srcHeadTree sourceKind = "head_tree"
		srcInner    sourceKind = "inner_base"
	)

	cases := []struct {
		name       string
		source     sourceKind
		syncPolicy string
		h2First    bool
	}{
		{name: "overlay_h1_then_h2", source: srcOverlay, syncPolicy: "close-sync", h2First: false},
		{name: "overlay_h2_then_h1", source: srcOverlay, syncPolicy: "close-sync", h2First: true},
		{name: "head_tree_h1_then_h2", source: srcHeadTree, syncPolicy: "close-sync", h2First: false},
		{name: "head_tree_h2_then_h1", source: srcHeadTree, syncPolicy: "close-sync", h2First: true},
		{name: "inner_base_h1_then_h2", source: srcInner, syncPolicy: "close-sync", h2First: false},
		{name: "inner_base_h2_then_h1", source: srcInner, syncPolicy: "close-sync", h2First: true},
		{name: "writeback_h1_then_h2", source: srcOverlay, syncPolicy: "writeback", h2First: false},
		{name: "writeback_h2_then_h1", source: srcOverlay, syncPolicy: "writeback", h2First: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mock, srv := newMockGitServer(t)
			mem := inofs.NewMemFS()
			localRoot := t.TempDir()
			const wsID = "ws-shared"
			const headSHA = "1111111111111111111111111111111111111111"
			const blobSHA = "2222222222222222222222222222222222222222"

			mock.addWorkspace(client.GitWorkspace{
				WorkspaceID: wsID,
				RootPath:    "/repo",
				HeadCommit:  headSHA,
			})

			switch tc.source {
			case srcOverlay:
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path:    "f.txt",
					Op:      "upsert",
					Kind:    "file",
					Mode:    "100644",
					Content: []byte("abcd"),
				})
			case srcHeadTree:
				mock.setTree(wsID, headSHA, []client.GitTreeNode{
					{Path: "f.txt", Kind: "file", Mode: "100644", ObjectSHA: blobSHA, SizeBytes: 4},
				})
				if err := gitcache.WriteBlob(ctx, localRoot, wsID, headSHA, blobSHA, []byte("abcd")); err != nil {
					t.Fatalf("WriteBlob: %v", err)
				}
			case srcInner:
				repoMem, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
				if err != nil {
					t.Fatalf("mem.Mkdir: %v", err)
				}
				_, mf, err := mem.Create(ctx, repoMem.Ino, "f.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
				if err != nil {
					t.Fatalf("mem.Create: %v", err)
				}
				if _, err := mf.WriteAt(ctx, 0, []byte("abcd")); err != nil {
					t.Fatalf("mem.WriteAt: %v", err)
				}
				if err := mf.Release(ctx); err != nil {
					t.Fatalf("mem.Release: %v", err)
				}
			}

			budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
			g, err := New(mem, Config{
				Client:     client.New(srv.URL, ""),
				LocalRoot:  localRoot,
				SyncPolicy: tc.syncPolicy,
				Budget:     budget,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := g.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = g.Stop(ctx) }()

			repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
			if err != nil {
				t.Fatalf("Lookup(repo): %v", err)
			}
			fileAttr, err := g.Lookup(ctx, repoAttr.Ino, "f.txt")
			if err != nil {
				t.Fatalf("Lookup(f.txt): %v", err)
			}

			h1, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
			if err != nil {
				t.Fatalf("Open h1: %v", err)
			}
			h2, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
			if err != nil {
				t.Fatalf("Open h2: %v", err)
			}

			if _, err := h1.WriteAt(ctx, 0, []byte("X")); err != nil {
				t.Fatalf("h1.WriteAt: %v", err)
			}
			if got := readHandleAll(t, h2); got != "Xbcd" {
				t.Fatalf("h2.ReadAt after h1 write = %q, want %q", got, "Xbcd")
			}
			if got := string(readAllAt(t, g, fileAttr.Ino)); got != "Xbcd" {
				t.Fatalf("g.ReadAt after h1 write = %q, want %q", got, "Xbcd")
			}

			if _, err := h2.WriteAt(ctx, 1, []byte("Y")); err != nil {
				t.Fatalf("h2.WriteAt: %v", err)
			}
			if got := readHandleAll(t, h1); got != "XYcd" {
				t.Fatalf("h1.ReadAt after h2 write = %q, want %q", got, "XYcd")
			}
			if got := string(readAllAt(t, g, fileAttr.Ino)); got != "XYcd" {
				t.Fatalf("g.ReadAt after h2 write = %q, want %q", got, "XYcd")
			}

			first, second := h1, h2
			if tc.h2First {
				first, second = h2, h1
			}
			if err := first.Flush(ctx); err != nil {
				t.Fatalf("first.Flush: %v", err)
			}
			if err := first.Release(ctx); err != nil {
				t.Fatalf("first.Release: %v", err)
			}
			if err := second.Flush(ctx); err != nil {
				t.Fatalf("second.Flush: %v", err)
			}
			if err := second.Release(ctx); err != nil {
				t.Fatalf("second.Release: %v", err)
			}
			if tc.syncPolicy == "writeback" {
				if err := g.Drain(ctx); err != nil {
					t.Fatalf("Drain: %v", err)
				}
			}

			ov := mock.overlaySnapshot(wsID)
			entry, ok := ov["f.txt"]
			if !ok || string(entry.Content) != "XYcd" {
				t.Fatalf("final remote overlay = %+v, want content %q", entry, "XYcd")
			}
			if got := string(readAllAt(t, g, fileAttr.Ino)); got != "XYcd" {
				t.Fatalf("post-close g.ReadAt = %q, want %q", got, "XYcd")
			}
			assertNoSharedBufs(t, g, budget)
		})
	}
}

func TestSharedInodeBufferWriteDuringInFlightUploadNotLost(t *testing.T) {
	ctx := context.Background()
	mock := &mockGitServer{
		trees:    make(map[string]map[string][]client.GitTreeNode),
		overlays: make(map[string]map[string]client.GitOverlayEntry),
		states:   make(map[string]client.GitState),
		packs:    make(map[string][]client.GitObjectPack),
	}
	const wsID = "ws-inflight"
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
	mock.setOverlay(wsID, client.GitOverlayEntry{
		Path:    "f.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("abcd"),
	})

	var putSeq atomic.Int32
	upload1Started := make(chan struct{})
	releaseUpload1 := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
			if putSeq.Add(1) == 1 {
				close(upload1Started)
				<-releaseUpload1
			}
		}
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(inofs.NewMemFS(), Config{
		Client:     client.New(srv.URL, ""),
		SyncPolicy: "close-sync",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	fileAttr, err := g.Lookup(ctx, repoAttr.Ino, "f.txt")
	if err != nil {
		t.Fatalf("Lookup(f.txt): %v", err)
	}

	h1, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open h1: %v", err)
	}
	h2, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open h2: %v", err)
	}

	if _, err := h1.WriteAt(ctx, 0, []byte("X")); err != nil {
		t.Fatalf("h1.WriteAt: %v", err)
	}

	flushErrCh := make(chan error, 1)
	go func() {
		flushErrCh <- h1.Flush(ctx)
	}()

	// Wait until PUT #1 ("Xbcd") is actively in flight on the mock server.
	<-upload1Started

	// Write on h2 MUST succeed without blocking on PUT #1 and bump dirtyGen.
	if _, err := h2.WriteAt(ctx, 1, []byte("Y")); err != nil {
		t.Fatalf("h2.WriteAt during in-flight upload: %v", err)
	}
	if got := readHandleAll(t, h1); got != "XYcd" {
		t.Fatalf("h1.ReadAt during in-flight upload = %q, want %q", got, "XYcd")
	}

	// Let PUT #1 complete.
	close(releaseUpload1)
	if err := <-flushErrCh; err != nil {
		t.Fatalf("h1.Flush: %v", err)
	}

	// Shared buffer must still be dirty because h2 wrote during PUT #1.
	sb := g.sharedBufForIno(fileAttr.Ino)
	if sb == nil {
		t.Fatal("expected live shared buffer")
	}
	sb.mu.Lock()
	stillDirty := sb.dirty
	sb.mu.Unlock()
	if !stillDirty {
		t.Fatal("shared buffer cleared dirty flag despite concurrent write arriving during upload")
	}

	if err := h1.Release(ctx); err != nil {
		t.Fatalf("h1.Release: %v", err)
	}
	if err := h2.Release(ctx); err != nil {
		t.Fatalf("h2.Release: %v", err)
	}

	ov := mock.overlaySnapshot(wsID)
	if got := string(ov["f.txt"].Content); got != "XYcd" {
		t.Fatalf("final remote overlay = %q, want %q", got, "XYcd")
	}
	if putSeq.Load() < 2 {
		t.Fatalf("expected >= 2 overlay PUTs, got %d", putSeq.Load())
	}
	assertNoSharedBufs(t, g, budget)
}

func TestSharedInodeBufferConcurrentDisjointWritesRace(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	const wsID = "ws-race"
	const numWriters = 4
	const sliceLen = 64
	const totalLen = numWriters * sliceLen

	mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
	mock.setOverlay(wsID, client.GitOverlayEntry{
		Path:    "shared.bin",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: bytes.Repeat([]byte{'.'}, totalLen),
	})

	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(inofs.NewMemFS(), Config{
		Client:     client.New(srv.URL, ""),
		SyncPolicy: "close-sync",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	fileAttr, err := g.Lookup(ctx, repoAttr.Ino, "shared.bin")
	if err != nil {
		t.Fatalf("Lookup(shared.bin): %v", err)
	}

	handles := make([]inofs.File, numWriters)
	for i := range handles {
		h, oerr := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
		if oerr != nil {
			t.Fatalf("Open writer %d: %v", i, oerr)
		}
		handles[i] = h
	}
	readerHandle, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("Open reader: %v", err)
	}

	want := make([]byte, totalLen)
	for w := 0; w < numWriters; w++ {
		for j := 0; j < sliceLen; j++ {
			want[w*sliceLen+j] = byte('A' + (w*13+j)%26)
		}
	}

	stopReader := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		buf := make([]byte, totalLen)
		for {
			select {
			case <-stopReader:
				return
			default:
				if _, rerr := readerHandle.ReadAt(ctx, 0, buf); rerr != nil {
					t.Errorf("readerHandle.ReadAt: %v", rerr)
					return
				}
				if _, gerr := g.GetAttr(ctx, fileAttr.Ino); gerr != nil {
					t.Errorf("g.GetAttr: %v", gerr)
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < numWriters; w++ {
		wg.Add(1)
		go func(id int, h inofs.File) {
			defer wg.Done()
			base := id * sliceLen
			for round := 0; round < 3; round++ {
				for j := 0; j < sliceLen; j += 4 {
					chunk := want[base+j : base+j+4]
					if _, werr := h.WriteAt(ctx, int64(base+j), chunk); werr != nil {
						t.Errorf("writer %d WriteAt: %v", id, werr)
						return
					}
					if (j/4)%4 == 0 {
						if ferr := h.Flush(ctx); ferr != nil {
							t.Errorf("writer %d Flush: %v", id, ferr)
							return
						}
					}
				}
				if serr := h.Fsync(ctx, false); serr != nil {
					t.Errorf("writer %d Fsync: %v", id, serr)
					return
				}
			}
			if rerr := h.Release(ctx); rerr != nil {
				t.Errorf("writer %d Release: %v", id, rerr)
			}
		}(w, handles[w])
	}
	wg.Wait()
	close(stopReader)
	readerWG.Wait()
	if err := readerHandle.Release(ctx); err != nil {
		t.Fatalf("readerHandle.Release: %v", err)
	}

	ov := mock.overlaySnapshot(wsID)
	got := ov["shared.bin"].Content
	if !bytes.Equal(got, want) {
		t.Fatalf("final remote overlay mismatch: len=%d want=%d\ngot:  %q\nwant: %q", len(got), len(want), got, want)
	}
	assertNoSharedBufs(t, g, budget)
}

func TestSharedInodeBufferSetAttrGetAttrAndTruncateCoherence(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	const wsID = "ws-attr"
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
	mock.setOverlay(wsID, client.GitOverlayEntry{
		Path:    "doc.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("abcd"),
	})

	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(inofs.NewMemFS(), Config{
		Client:     client.New(srv.URL, ""),
		SyncPolicy: "close-sync",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	fileAttr, err := g.Lookup(ctx, repoAttr.Ino, "doc.txt")
	if err != nil {
		t.Fatalf("Lookup(doc.txt): %v", err)
	}

	h1, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open h1: %v", err)
	}
	h2, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open h2: %v", err)
	}
	hRO, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("Open hRO: %v", err)
	}

	// Dirty growth on h1 immediately reflected in GetAttr, h2, and hRO.
	if _, err := h1.WriteAt(ctx, 0, []byte("XYZ123")); err != nil {
		t.Fatalf("h1.WriteAt: %v", err)
	}
	if attr, err := g.GetAttr(ctx, fileAttr.Ino); err != nil || attr.Size != 6 {
		t.Fatalf("GetAttr after dirty write = (%+v, %v), want size=6", attr, err)
	}
	if got := readHandleAll(t, h2); got != "XYZ123" {
		t.Fatalf("h2.ReadAt = %q, want XYZ123", got)
	}
	if got := readHandleAll(t, hRO); got != "XYZ123" {
		t.Fatalf("hRO.ReadAt = %q, want XYZ123", got)
	}

	// SetAttr shrink immediately visible across all handles and GetAttr.
	sz3 := int64(3)
	if attr, err := g.SetAttr(ctx, fileAttr.Ino, inofs.SetAttrRequest{Size: &sz3}); err != nil || attr.Size != 3 {
		t.Fatalf("SetAttr(size=3) = (%+v, %v)", attr, err)
	}
	if got := readHandleAll(t, h1); got != "XYZ" {
		t.Fatalf("h1.ReadAt after shrink = %q, want XYZ", got)
	}
	if got := readHandleAll(t, h2); got != "XYZ" {
		t.Fatalf("h2.ReadAt after shrink = %q, want XYZ", got)
	}
	if got := readHandleAll(t, hRO); got != "XYZ" {
		t.Fatalf("hRO.ReadAt after shrink = %q, want XYZ", got)
	}

	// SetAttr grow zero-fills and is immediately visible across all handles.
	sz5 := int64(5)
	if attr, err := g.SetAttr(ctx, fileAttr.Ino, inofs.SetAttrRequest{Size: &sz5}); err != nil || attr.Size != 5 {
		t.Fatalf("SetAttr(size=5) = (%+v, %v)", attr, err)
	}
	if got := readHandleAll(t, h1); got != "XYZ\x00\x00" {
		t.Fatalf("h1.ReadAt after grow = %q, want XYZ\\x00\\x00", got)
	}

	if _, err := h2.WriteAt(ctx, 3, []byte("!!")); err != nil {
		t.Fatalf("h2.WriteAt: %v", err)
	}
	newMode := uint32(0o755)
	if attr, err := g.SetAttr(ctx, fileAttr.Ino, inofs.SetAttrRequest{Mode: &newMode}); err != nil || attr.Mode != 0o755 || attr.Size != 5 {
		t.Fatalf("SetAttr(mode=0755) = (%+v, %v)", attr, err)
	}

	// Closing hRO must NOT disturb h1/h2 or inode-level GetAttr/ReadAt.
	if err := hRO.Release(ctx); err != nil {
		t.Fatalf("hRO.Release: %v", err)
	}
	if attr, err := g.GetAttr(ctx, fileAttr.Ino); err != nil || attr.Size != 5 || attr.Mode != 0o755 {
		t.Fatalf("GetAttr after hRO release = (%+v, %v)", attr, err)
	}
	if got := string(readAllAt(t, g, fileAttr.Ino)); got != "XYZ!!" {
		t.Fatalf("g.ReadAt after hRO release = %q, want XYZ!!", got)
	}

	// Opening another handle with O_TRUNC immediately truncates the shared buffer.
	h3, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Open h3 O_TRUNC: %v", err)
	}
	if attr, err := g.GetAttr(ctx, fileAttr.Ino); err != nil || attr.Size != 0 {
		t.Fatalf("GetAttr after O_TRUNC = (%+v, %v), want size=0", attr, err)
	}
	if got := readHandleAll(t, h1); got != "" {
		t.Fatalf("h1.ReadAt after h3 O_TRUNC = %q, want empty", got)
	}
	if _, err := h3.WriteAt(ctx, 0, []byte("final")); err != nil {
		t.Fatalf("h3.WriteAt: %v", err)
	}
	if got := readHandleAll(t, h2); got != "final" {
		t.Fatalf("h2.ReadAt after h3 write = %q, want final", got)
	}

	for _, h := range []inofs.File{h1, h2, h3} {
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
	}

	ov := mock.overlaySnapshot(wsID)
	entry := ov["doc.txt"]
	if string(entry.Content) != "final" || entry.Mode != "100755" {
		t.Fatalf("final overlay entry = %+v, want content=final mode=100755", entry)
	}
	assertNoSharedBufs(t, g, budget)
}

func TestSharedInodeBufferCommitFailureRetainsUntilDrainRetry(t *testing.T) {
	ctx := context.Background()
	mock := &mockGitServer{
		trees:    make(map[string]map[string][]client.GitTreeNode),
		overlays: make(map[string]map[string]client.GitOverlayEntry),
		states:   make(map[string]client.GitState),
		packs:    make(map[string][]client.GitObjectPack),
	}
	const wsID = "ws-retry-buf"
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
	mock.setOverlay(wsID, client.GitOverlayEntry{
		Path:    "f.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("abcd"),
	})

	var failOverlay atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failOverlay.Load() {
			http.Error(w, "overlay unavailable", http.StatusServiceUnavailable)
			return
		}
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(inofs.NewMemFS(), Config{
		Client:     client.New(srv.URL, ""),
		SyncPolicy: "close-sync",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	fileAttr, err := g.Lookup(ctx, repoAttr.Ino, "f.txt")
	if err != nil {
		t.Fatalf("Lookup(f.txt): %v", err)
	}

	h, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := h.WriteAt(ctx, 0, []byte("X")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	// Release fails to commit; dirty shared buffer must stay retained (no silent loss).
	failOverlay.Store(true)
	if err := h.Release(ctx); err == nil {
		t.Fatal("expected Release to return overlay commit error")
	}
	if got := string(readAllAt(t, g, fileAttr.Ino)); got != "Xbcd" {
		t.Fatalf("ReadAt after failed Release = %q, want %q", got, "Xbcd")
	}

	// Once server recovers, Drain commits the retained dirty buffer and evicts it.
	failOverlay.Store(false)
	if err := g.Drain(ctx); err != nil {
		t.Fatalf("Drain retry: %v", err)
	}
	ov := mock.overlaySnapshot(wsID)
	if got := string(ov["f.txt"].Content); got != "Xbcd" {
		t.Fatalf("overlay after Drain retry = %q, want %q", got, "Xbcd")
	}
	assertNoSharedBufs(t, g, budget)
}

func TestSharedInodeBufferInodeWriteAtAndReadOnlyHandleCoherence(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockGitServer(t)
	const wsID = "ws-ro-write"
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
	mock.setOverlay(wsID, client.GitOverlayEntry{
		Path:    "ro.txt",
		Op:      "upsert",
		Kind:    "file",
		Mode:    "100644",
		Content: []byte("abcd"),
	})

	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(inofs.NewMemFS(), Config{
		Client:     client.New(srv.URL, ""),
		SyncPolicy: "close-sync",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	fileAttr, err := g.Lookup(ctx, repoAttr.Ino, "ro.txt")
	if err != nil {
		t.Fatalf("Lookup(ro.txt): %v", err)
	}

	hRO, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDONLY))
	if err != nil {
		t.Fatalf("Open O_RDONLY: %v", err)
	}

	if _, err := g.WriteAt(ctx, fileAttr.Ino, 0, []byte("Q")); err != nil {
		t.Fatalf("g.WriteAt: %v", err)
	}
	if got := readHandleAll(t, hRO); got != "Qbcd" {
		t.Fatalf("hRO.ReadAt after g.WriteAt = %q, want Qbcd", got)
	}
	if got := string(mock.overlaySnapshot(wsID)["ro.txt"].Content); got != "Qbcd" {
		t.Fatalf("server overlay after inode WriteAt with no writable handle = %q, want Qbcd", got)
	}

	sz2 := int64(2)
	if attr, err := g.SetAttr(ctx, fileAttr.Ino, inofs.SetAttrRequest{Size: &sz2}); err != nil || attr.Size != 2 {
		t.Fatalf("g.SetAttr(size=2) = (%+v, %v)", attr, err)
	}
	if got := readHandleAll(t, hRO); got != "Qb" {
		t.Fatalf("hRO.ReadAt after SetAttr(size=2) = %q, want Qb", got)
	}
	if got := string(mock.overlaySnapshot(wsID)["ro.txt"].Content); got != "Qb" {
		t.Fatalf("server overlay after SetAttr with no writable handle = %q, want Qb", got)
	}

	if err := hRO.Release(ctx); err != nil {
		t.Fatalf("hRO.Release: %v", err)
	}
	assertNoSharedBufs(t, g, budget)

	// Without KernelWritebackCache, direct FUSE O_APPEND writes with stale
	// kernel i_size==0 deliver off==0; sharedGitBuf must redirect off==0 to EOF
	// so two O_APPEND handles (or a stale-size mount after a peer append) never
	// overwrite existing bytes.
	hA, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR|os.O_APPEND))
	if err != nil {
		t.Fatalf("Open hA O_APPEND: %v", err)
	}
	hB, err := g.Open(ctx, fileAttr.Ino, uint32(os.O_RDWR|os.O_APPEND))
	if err != nil {
		t.Fatalf("Open hB O_APPEND: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := hA.WriteAt(ctx, 0, []byte(fmt.Sprintf("A%d", i))); err != nil {
			t.Fatalf("hA write: %v", err)
		}
		if _, err := hB.WriteAt(ctx, 0, []byte(fmt.Sprintf("B%d", i))); err != nil {
			t.Fatalf("hB write: %v", err)
		}
	}
	if err := hA.Release(ctx); err != nil {
		t.Fatalf("hA.Release: %v", err)
	}
	if err := hB.Release(ctx); err != nil {
		t.Fatalf("hB.Release: %v", err)
	}
	wantAppend := "QbA0B0A1B1A2B2"
	if got := string(mock.overlaySnapshot(wsID)["ro.txt"].Content); got != wantAppend {
		t.Fatalf("overlay after dual O_APPEND off=0 writes (non-KWB) = %q, want %q", got, wantAppend)
	}
	assertNoSharedBufs(t, g, budget)

	// Regression for Linux FUSE_CAP_WRITEBACK_CACHE page-0 writeback on a < 4 KiB
	// file opened with O_WRONLY|O_APPEND: kernel sends FUSE_WRITE(off=0, fullPage0).
	// When KernelWritebackCache is enabled, off==0 must stay positional so the
	// entire file is not duplicated.
	gKWB, err := New(inofs.NewMemFS(), Config{
		Client:               client.New(srv.URL, ""),
		SyncPolicy:           "close-sync",
		KernelWritebackCache: true,
		Budget:               budget,
	})
	if err != nil {
		t.Fatalf("New KWB: %v", err)
	}
	if err := gKWB.Start(ctx); err != nil {
		t.Fatalf("Start KWB: %v", err)
	}
	defer func() { _ = gKWB.Stop(ctx) }()

	repoKWB, err := gKWB.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("KWB Lookup(repo): %v", err)
	}
	fileKWB, err := gKWB.Lookup(ctx, repoKWB.Ino, "ro.txt")
	if err != nil {
		t.Fatalf("KWB Lookup(ro.txt): %v", err)
	}
	hKWB, err := gKWB.Open(ctx, fileKWB.Ino, uint32(os.O_WRONLY|os.O_APPEND))
	if err != nil {
		t.Fatalf("Open hKWB O_WRONLY|O_APPEND: %v", err)
	}
	fullPage0 := append([]byte(wantAppend), []byte("\n# appended-line\n")...)
	if _, err := hKWB.WriteAt(ctx, 0, fullPage0); err != nil {
		t.Fatalf("hKWB page-0 writeback: %v", err)
	}
	if err := hKWB.Release(ctx); err != nil {
		t.Fatalf("hKWB.Release: %v", err)
	}
	if got := string(mock.overlaySnapshot(wsID)["ro.txt"].Content); got != string(fullPage0) {
		t.Fatalf("overlay after KWB page-0 O_APPEND writeback = %q, want %q (no duplication)", got, string(fullPage0))
	}
	assertNoSharedBufs(t, gKWB, budget)
}

func TestColdHandlePreservedAcrossRenameAndUnlink(t *testing.T) {
	t.Run("overlay_rename_overwrite", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-cold-rename"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "dst.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("old"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100755",
			Content: []byte("new-longer-content"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Cold O_RDONLY open: do NOT call ReadAt/WriteAt before Rename.
		hOld, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
			t.Fatalf("Rename(src.txt -> dst.txt): %v", err)
		}

		// Cold handle must read original "old" and expose original attr (size 3, nlink 0).
		if got := readHandleAll(t, hOld); got != "old" {
			t.Fatalf("hOld.ReadAt after Rename = %q, want %q", got, "old")
		}
		oldStat, err := g.GetAttr(ctx, dstAttr.Ino)
		if err != nil {
			t.Fatalf("GetAttr(oldIno) while open: %v", err)
		}
		if oldStat.Size != 3 || oldStat.Nlink != 0 || oldStat.Mode != 0o644 {
			t.Fatalf("GetAttr(oldIno) = %+v, want Size=3 Nlink=0 Mode=0644", oldStat)
		}
		if hAttr := hOld.(*gitFile).attr(ctx); hAttr.Size != 3 || hAttr.Nlink != 0 || hAttr.Mode != 0o644 {
			t.Fatalf("hOld.attr = %+v, want Size=3 Nlink=0 Mode=0644", hAttr)
		}

		// Lookup("dst.txt") + Open must see the replacement "new-longer-content".
		newDstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt) after Rename: %v", err)
		}
		if newDstAttr.Ino == dstAttr.Ino {
			t.Fatalf("replacement dst.txt reused old inode %d", dstAttr.Ino)
		}
		hNew, err := g.Open(ctx, newDstAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(new dst.txt): %v", err)
		}
		if got := readHandleAll(t, hNew); got != "new-longer-content" {
			t.Fatalf("hNew.ReadAt = %q, want %q", got, "new-longer-content")
		}
		if err := hNew.Release(ctx); err != nil {
			t.Fatalf("hNew.Release: %v", err)
		}

		// Releasing hOld frees the snapshot and drops memory budget back to 0.
		if err := hOld.Release(ctx); err != nil {
			t.Fatalf("hOld.Release: %v", err)
		}
		if _, err := g.GetAttr(ctx, dstAttr.Ino); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("GetAttr(oldIno) after Release = %v, want ErrNotFound", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("overlay_unlink", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-cold-unlink"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "dst.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100640",
			Content: []byte("old"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Cold O_RDONLY open: no prior ReadAt/WriteAt before Unlink.
		hOld, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}

		if err := g.Unlink(ctx, repoAttr.Ino, "dst.txt"); err != nil {
			t.Fatalf("Unlink(dst.txt): %v", err)
		}

		if _, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(dst.txt) after Unlink = %v, want ErrNotFound", err)
		}
		if got := readHandleAll(t, hOld); got != "old" {
			t.Fatalf("hOld.ReadAt after Unlink = %q, want %q", got, "old")
		}
		oldStat, err := g.GetAttr(ctx, dstAttr.Ino)
		if err != nil {
			t.Fatalf("GetAttr(oldIno) while open after Unlink: %v", err)
		}
		if oldStat.Size != 3 || oldStat.Nlink != 0 || oldStat.Mode != 0o640 {
			t.Fatalf("GetAttr(oldIno) = %+v, want Size=3 Nlink=0 Mode=0640", oldStat)
		}

		// Creating a new file at the same path while hOld is still open must
		// not interfere with hOld or vice versa.
		newAttr, hNew, err := g.Create(ctx, repoAttr.Ino, "dst.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("Create(dst.txt): %v", err)
		}
		if _, err := hNew.WriteAt(ctx, 0, []byte("recreated")); err != nil {
			t.Fatalf("hNew.WriteAt: %v", err)
		}
		if err := hNew.Release(ctx); err != nil {
			t.Fatalf("hNew.Release: %v", err)
		}
		if got := readHandleAll(t, hOld); got != "old" {
			t.Fatalf("hOld.ReadAt after recreate = %q, want %q", got, "old")
		}
		if got := string(readAllAt(t, g, newAttr.Ino)); got != "recreated" {
			t.Fatalf("recreated dst.txt = %q, want %q", got, "recreated")
		}

		if err := hOld.Release(ctx); err != nil {
			t.Fatalf("hOld.Release: %v", err)
		}
		if _, err := g.GetAttr(ctx, dstAttr.Ino); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("GetAttr(oldIno) after Release = %v, want ErrNotFound", err)
		}
		if got := string(readAllAt(t, g, newAttr.Ino)); got != "recreated" {
			t.Fatalf("recreated dst.txt after hOld.Release = %q, want %q", got, "recreated")
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("head_tree_unlink_and_rename_overwrite", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		localRoot := t.TempDir()
		const wsID = "ws-cold-head"
		const headSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		const blob1SHA = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		const blob2SHA = "cccccccccccccccccccccccccccccccccccccccc"

		mock.addWorkspace(client.GitWorkspace{
			WorkspaceID: wsID,
			RootPath:    "/repo",
			HeadCommit:  headSHA,
		})
		mock.setTree(wsID, headSHA, []client.GitTreeNode{
			{Path: "head_unlink.txt", Kind: "file", Mode: "100644", ObjectSHA: blob1SHA, SizeBytes: 7},
			{Path: "head_rename.txt", Kind: "file", Mode: "100644", ObjectSHA: blob2SHA, SizeBytes: 7},
		})
		if err := gitcache.WriteBlob(ctx, localRoot, wsID, headSHA, blob1SHA, []byte("head-v1")); err != nil {
			t.Fatalf("WriteBlob 1: %v", err)
		}
		if err := gitcache.WriteBlob(ctx, localRoot, wsID, headSHA, blob2SHA, []byte("head-v2")); err != nil {
			t.Fatalf("WriteBlob 2: %v", err)
		}
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("overlay-replacement"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			LocalRoot:  localRoot,
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		h1Attr, err := g.Lookup(ctx, repoAttr.Ino, "head_unlink.txt")
		if err != nil {
			t.Fatalf("Lookup(head_unlink.txt): %v", err)
		}
		h2Attr, err := g.Lookup(ctx, repoAttr.Ino, "head_rename.txt")
		if err != nil {
			t.Fatalf("Lookup(head_rename.txt): %v", err)
		}

		// Cold O_RDONLY handles on HEAD-tree files (never in overlay).
		hUnlink, err := g.Open(ctx, h1Attr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(head_unlink.txt): %v", err)
		}
		hRename, err := g.Open(ctx, h2Attr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(head_rename.txt): %v", err)
		}

		if err := g.Unlink(ctx, repoAttr.Ino, "head_unlink.txt"); err != nil {
			t.Fatalf("Unlink(head_unlink.txt): %v", err)
		}
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "head_rename.txt", 0); err != nil {
			t.Fatalf("Rename(src.txt -> head_rename.txt): %v", err)
		}

		if got := readHandleAll(t, hUnlink); got != "head-v1" {
			t.Fatalf("hUnlink.ReadAt = %q, want %q", got, "head-v1")
		}
		if st, err := g.GetAttr(ctx, h1Attr.Ino); err != nil || st.Size != 7 || st.Nlink != 0 {
			t.Fatalf("GetAttr(head_unlink oldIno) = (%+v, %v), want Size=7 Nlink=0", st, err)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "head_unlink.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(head_unlink.txt) after Unlink = %v, want ErrNotFound", err)
		}

		if got := readHandleAll(t, hRename); got != "head-v2" {
			t.Fatalf("hRename.ReadAt = %q, want %q", got, "head-v2")
		}
		if st, err := g.GetAttr(ctx, h2Attr.Ino); err != nil || st.Size != 7 || st.Nlink != 0 {
			t.Fatalf("GetAttr(head_rename oldIno) = (%+v, %v), want Size=7 Nlink=0", st, err)
		}
		replacedAttr, err := g.Lookup(ctx, repoAttr.Ino, "head_rename.txt")
		if err != nil {
			t.Fatalf("Lookup(head_rename.txt) after Rename: %v", err)
		}
		if got := string(readAllAt(t, g, replacedAttr.Ino)); got != "overlay-replacement" {
			t.Fatalf("new head_rename.txt = %q, want %q", got, "overlay-replacement")
		}

		if err := hUnlink.Release(ctx); err != nil {
			t.Fatalf("hUnlink.Release: %v", err)
		}
		if err := hRename.Release(ctx); err != nil {
			t.Fatalf("hRename.Release: %v", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("empty_file_rename_overwrite", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-cold-empty"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "empty.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: nil,
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "nonempty.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("non-empty-payload"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		emptyAttr, err := g.Lookup(ctx, repoAttr.Ino, "empty.txt")
		if err != nil {
			t.Fatalf("Lookup(empty.txt): %v", err)
		}

		hEmpty, err := g.Open(ctx, emptyAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(empty.txt): %v", err)
		}

		if err := g.Rename(ctx, repoAttr.Ino, "nonempty.txt", repoAttr.Ino, "empty.txt", 0); err != nil {
			t.Fatalf("Rename(nonempty.txt -> empty.txt): %v", err)
		}

		// Cold handle on 0-byte empty file must still read 0 bytes, never the replacement.
		buf := make([]byte, 64)
		n, err := hEmpty.ReadAt(ctx, 0, buf)
		if err != nil || n != 0 {
			t.Fatalf("hEmpty.ReadAt after Rename = (%d, %q, %v), want (0, \"\", nil)", n, string(buf[:n]), err)
		}
		if st, err := g.GetAttr(ctx, emptyAttr.Ino); err != nil || st.Size != 0 || st.Nlink != 0 {
			t.Fatalf("GetAttr(empty oldIno) = (%+v, %v), want Size=0 Nlink=0", st, err)
		}
		newAttr, err := g.Lookup(ctx, repoAttr.Ino, "empty.txt")
		if err != nil {
			t.Fatalf("Lookup(empty.txt) after Rename: %v", err)
		}
		if got := string(readAllAt(t, g, newAttr.Ino)); got != "non-empty-payload" {
			t.Fatalf("replaced empty.txt = %q, want %q", got, "non-empty-payload")
		}

		if err := hEmpty.Release(ctx); err != nil {
			t.Fatalf("hEmpty.Release: %v", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("cold_rdwr_handle_write_after_rename_overwrite", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-cold-rdwr"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "dst.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("old"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("new"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Cold O_RDWR handle: no prior read/write before Rename overwrite.
		hOld, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("Open(dst.txt O_RDWR): %v", err)
		}
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
			t.Fatalf("Rename: %v", err)
		}

		if _, err := hOld.WriteAt(ctx, 3, []byte("!")); err != nil {
			t.Fatalf("hOld.WriteAt after Rename: %v", err)
		}
		if got := readHandleAll(t, hOld); got != "old!" {
			t.Fatalf("hOld.ReadAt = %q, want %q", got, "old!")
		}
		if st, err := g.GetAttr(ctx, dstAttr.Ino); err != nil || st.Size != 4 || st.Nlink != 0 {
			t.Fatalf("GetAttr(oldIno) = (%+v, %v), want Size=4 Nlink=0", st, err)
		}

		if err := hOld.Flush(ctx); err != nil {
			t.Fatalf("hOld.Flush: %v", err)
		}
		if err := hOld.Fsync(ctx, false); err != nil {
			t.Fatalf("hOld.Fsync: %v", err)
		}
		if err := hOld.Release(ctx); err != nil {
			t.Fatalf("hOld.Release: %v", err)
		}

		// Unlinked O_RDWR handle must NEVER clobber the replacement "new".
		ov := mock.overlaySnapshot(wsID)
		if got := string(ov["dst.txt"].Content); got != "new" {
			t.Fatalf("remote overlay dst.txt = %q, want %q", got, "new")
		}
		curDst, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || string(readAllAt(t, g, curDst.Ino)) != "new" {
			t.Fatalf("local dst.txt after hOld.Release = (%+v, %v)", curDst, err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("inner_base_cold_handle_rename_overwrite", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		mem := inofs.NewMemFS()
		const wsID = "ws-cold-inner"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

		repoMem, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
		if err != nil {
			t.Fatalf("mem.Mkdir: %v", err)
		}
		_, mf, err := mem.Create(ctx, repoMem.Ino, "inner.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("mem.Create: %v", err)
		}
		if _, err := mf.WriteAt(ctx, 0, []byte("from-inner")); err != nil {
			t.Fatalf("mem.WriteAt: %v", err)
		}
		if err := mf.Release(ctx); err != nil {
			t.Fatalf("mem.Release: %v", err)
		}
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("overlay-new"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(mem, Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		innerAttr, err := g.Lookup(ctx, repoAttr.Ino, "inner.txt")
		if err != nil {
			t.Fatalf("Lookup(inner.txt): %v", err)
		}

		hOld, err := g.Open(ctx, innerAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(inner.txt): %v", err)
		}
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "inner.txt", 0); err != nil {
			t.Fatalf("Rename: %v", err)
		}

		if got := readHandleAll(t, hOld); got != "from-inner" {
			t.Fatalf("hOld.ReadAt = %q, want %q", got, "from-inner")
		}
		if st, err := g.GetAttr(ctx, innerAttr.Ino); err != nil || st.Size != 10 || st.Nlink != 0 {
			t.Fatalf("GetAttr(oldIno) = (%+v, %v), want Size=10 Nlink=0", st, err)
		}
		newAttr, err := g.Lookup(ctx, repoAttr.Ino, "inner.txt")
		if err != nil || string(readAllAt(t, g, newAttr.Ino)) != "overlay-new" {
			t.Fatalf("replacement inner.txt = (%+v, %v)", newAttr, err)
		}

		if err := hOld.Release(ctx); err != nil {
			t.Fatalf("hOld.Release: %v", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("concurrent_open_read_rename_unlink_race", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-cold-race"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}

		for iter := 0; iter < 16; iter++ {
			oldContent := fmt.Sprintf("old-content-%02d", iter)
			newContent := fmt.Sprintf("new-replacement-payload-%02d", iter)

			dstAttr, fDst, err := g.Create(ctx, repoAttr.Ino, "target.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR|os.O_TRUNC))
			if err != nil {
				t.Fatalf("iter %d Create target: %v", iter, err)
			}
			if _, err := fDst.WriteAt(ctx, 0, []byte(oldContent)); err != nil {
				t.Fatalf("iter %d Write target: %v", iter, err)
			}
			if err := fDst.Release(ctx); err != nil {
				t.Fatalf("iter %d Release target: %v", iter, err)
			}

			_, fSrc, err := g.Create(ctx, repoAttr.Ino, "source.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR|os.O_TRUNC))
			if err != nil {
				t.Fatalf("iter %d Create source: %v", iter, err)
			}
			if _, err := fSrc.WriteAt(ctx, 0, []byte(newContent)); err != nil {
				t.Fatalf("iter %d Write source: %v", iter, err)
			}
			if err := fSrc.Release(ctx); err != nil {
				t.Fatalf("iter %d Release source: %v", iter, err)
			}

			// One guaranteed cold handle opened before mutation.
			hCold, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDONLY))
			if err != nil {
				t.Fatalf("iter %d Open cold: %v", iter, err)
			}

			startCh := make(chan struct{})
			var wg sync.WaitGroup
			for r := 0; r < 3; r++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startCh
					h, oerr := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDONLY))
					if oerr != nil {
						if !errors.Is(oerr, inofs.ErrNotFound) {
							t.Errorf("iter %d concurrent Open err = %v", iter, oerr)
						}
						return
					}
					got := readHandleAll(t, h)
					if got != oldContent {
						t.Errorf("iter %d racing handle read %q, want %q", iter, got, oldContent)
					}
					_, _ = g.GetAttr(ctx, dstAttr.Ino)
					if rerr := h.Release(ctx); rerr != nil {
						t.Errorf("iter %d racing Release: %v", iter, rerr)
					}
				}()
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startCh
				if iter%2 == 0 {
					if err := g.Rename(ctx, repoAttr.Ino, "source.txt", repoAttr.Ino, "target.txt", 0); err != nil {
						t.Errorf("iter %d Rename: %v", iter, err)
					}
				} else {
					if err := g.Unlink(ctx, repoAttr.Ino, "target.txt"); err != nil {
						t.Errorf("iter %d Unlink: %v", iter, err)
					}
				}
			}()

			close(startCh)
			wg.Wait()

			if got := readHandleAll(t, hCold); got != oldContent {
				t.Fatalf("iter %d hCold.ReadAt = %q, want %q", iter, got, oldContent)
			}
			if st, err := g.GetAttr(ctx, dstAttr.Ino); err != nil || st.Size != int64(len(oldContent)) || st.Nlink != 0 {
				t.Fatalf("iter %d GetAttr(oldIno) = (%+v, %v), want Size=%d Nlink=0", iter, st, err, len(oldContent))
			}
			if err := hCold.Release(ctx); err != nil {
				t.Fatalf("iter %d hCold.Release: %v", iter, err)
			}

			// Clean up remaining file(s) before next iteration.
			_ = g.Unlink(ctx, repoAttr.Ino, "target.txt")
			_ = g.Unlink(ctx, repoAttr.Ino, "source.txt")
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("failed_unlink_preserves_linked_state_and_frees_budget_on_release", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-cold-fail-unlink"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "keep.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("still-here"),
		})

		var failOverlay atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failOverlay.Load() {
				http.Error(w, "overlay unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		keepAttr, err := g.Lookup(ctx, repoAttr.Ino, "keep.txt")
		if err != nil {
			t.Fatalf("Lookup(keep.txt): %v", err)
		}

		hCold, err := g.Open(ctx, keepAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(keep.txt): %v", err)
		}

		failOverlay.Store(true)
		if err := g.Unlink(ctx, repoAttr.Ino, "keep.txt"); err == nil {
			t.Fatal("expected Unlink to fail while overlay endpoint returns 503")
		}
		failOverlay.Store(false)

		if st, err := g.Lookup(ctx, repoAttr.Ino, "keep.txt"); err != nil || st.Ino != keepAttr.Ino || st.Nlink != 1 || st.Size != 10 {
			t.Fatalf("Lookup after failed Unlink = (%+v, %v), want Ino=%d Nlink=1 Size=10", st, err, keepAttr.Ino)
		}
		if got := readHandleAll(t, hCold); got != "still-here" {
			t.Fatalf("hCold.ReadAt after failed Unlink = %q, want %q", got, "still-here")
		}
		if err := hCold.Release(ctx); err != nil {
			t.Fatalf("hCold.Release: %v", err)
		}
		assertNoSharedBufs(t, g, budget)
	})
}

func TestWritebackStaleFlushDoesNotClobberNewerWrite(t *testing.T) {
	ctx := context.Background()
	mock := &mockGitServer{
		trees:    make(map[string]map[string][]client.GitTreeNode),
		overlays: make(map[string]map[string]client.GitOverlayEntry),
		states:   make(map[string]client.GitState),
		packs:    make(map[string][]client.GitObjectPack),
	}
	const wsID = "ws-writeback-stale"
	mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

	var putSeq atomic.Int32
	upload1Started := make(chan struct{})
	releaseUpload1 := make(chan struct{})
	upload2Started := make(chan struct{})
	releaseUpload2 := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
			switch putSeq.Add(1) {
			case 1:
				close(upload1Started)
				<-releaseUpload1
			case 2:
				close(upload2Started)
				<-releaseUpload2
			}
		}
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
	g, err := New(inofs.NewMemFS(), Config{
		Client:     client.New(srv.URL, ""),
		SyncPolicy: "writeback",
		Budget:     budget,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = g.Stop(ctx) }()

	repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
	if err != nil {
		t.Fatalf("Lookup(repo): %v", err)
	}
	fileAttr, h, err := g.Create(ctx, repoAttr.Ino, "staged.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR|os.O_TRUNC))
	if err != nil {
		t.Fatalf("Create(staged.txt): %v", err)
	}

	// Simulate sh dup2/close flushing the empty newly-created file before printf writes.
	if err := h.Flush(ctx); err != nil {
		t.Fatalf("first Flush (empty): %v", err)
	}
	<-upload1Started

	// While the empty overlay POST is mid-flight, write "staged-fast\n", flush, and release.
	const want = "staged-fast\n"
	if _, err := h.WriteAt(ctx, 0, []byte(want)); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatalf("second Flush: %v", err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Unblock upload #1 ("") and wait until upload #2 starts (proving goroutine #1
	// finished its HTTP call, overlay completion check, and uploadMu.Unlock(), while
	// upload #2 is still blocked in flight).
	close(releaseUpload1)
	<-upload2Started

	// GetAttr and ReadAt MUST immediately return "staged-fast\n" (12 bytes), NEVER "" (0 bytes).
	attr, err := g.GetAttr(ctx, fileAttr.Ino)
	if err != nil {
		t.Fatalf("GetAttr after stale upload #1 completed: %v", err)
	}
	if attr.Size != int64(len(want)) {
		t.Fatalf("GetAttr size after stale upload #1 = %d, want %d", attr.Size, len(want))
	}
	if got := string(readAllAt(t, g, fileAttr.Ino)); got != want {
		t.Fatalf("ReadAt after stale upload #1 = %q (len=%d), want %q (len=%d)", got, len(got), want, len(want))
	}

	// Unblock upload #2 and drain; the server overlay must hold "staged-fast\n" (12 bytes).
	close(releaseUpload2)
	if err := g.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}

	ov := mock.overlaySnapshot(wsID)
	entry, ok := ov["staged.txt"]
	if !ok {
		t.Fatal("missing staged.txt in server overlay after Drain")
	}
	if string(entry.Content) != want || entry.SizeBytes != int64(len(want)) {
		t.Fatalf("server overlay = {content:%q size_bytes:%d}, want {%q %d}", string(entry.Content), entry.SizeBytes, want, len(want))
	}
	assertNoSharedBufs(t, g, budget)
}

func TestWritebackStaleFlushDoesNotResurrectUnlinkedFile(t *testing.T) {
	t.Run("concurrent_unlink_while_flush_inflight", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-wb-unlink-inflight"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

		var putSeq atomic.Int32
		upload1Started := make(chan struct{})
		releaseUpload1 := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
				if putSeq.Add(1) == 1 {
					close(upload1Started)
					<-releaseUpload1
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		_, h, err := g.Create(ctx, repoAttr.Ino, "staged.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Create(staged.txt): %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		<-upload1Started

		unlinkErrCh := make(chan error, 1)
		go func() {
			unlinkErrCh <- g.Unlink(ctx, repoAttr.Ino, "staged.txt")
		}()

		close(releaseUpload1)
		if err := <-unlinkErrCh; err != nil {
			t.Fatalf("Unlink(staged.txt): %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "staged.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(staged.txt) after Unlink = %v, want ErrNotFound", err)
		}
		if ov := mock.overlaySnapshot(wsID)["staged.txt"]; ov.Op != "whiteout" {
			t.Fatalf("server overlay Op = %q, want whiteout", ov.Op)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("late_flush_during_inflight_unlink_whiteout", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-wb-unlink-late-flush"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

		var putSeq atomic.Int32
		whiteoutStarted := make(chan struct{})
		releaseWhiteout := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
				if putSeq.Add(1) == 1 {
					close(whiteoutStarted)
					<-releaseWhiteout
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		_, h, err := g.Create(ctx, repoAttr.Ino, "staged.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Create(staged.txt): %v", err)
		}

		// Start Unlink and block its whiteout POST mid-flight while h is still open.
		unlinkErrCh := make(chan error, 1)
		go func() {
			unlinkErrCh <- g.Unlink(ctx, repoAttr.Ino, "staged.txt")
		}()
		<-whiteoutStarted

		// A writeback Flush racing in while Unlink's whiteout is mid-flight MUST be
		// superseded when commitUnlinkOrReplaceLocalState finishes and MUST NOT
		// upload or resurrect staged.txt.
		if _, err := h.WriteAt(ctx, 0, []byte("late-write")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}

		close(releaseWhiteout)
		if err := <-unlinkErrCh; err != nil {
			t.Fatalf("Unlink(staged.txt): %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "staged.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(staged.txt) after Unlink+Drain = %v, want ErrNotFound", err)
		}
		if ov := mock.overlaySnapshot(wsID)["staged.txt"]; ov.Op != "whiteout" {
			t.Fatalf("server overlay Op = %q, want whiteout", ov.Op)
		}
		if got := putSeq.Load(); got != 1 {
			t.Fatalf("expected only 1 overlay POST (whiteout), got %d", got)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("failed_flush_superseded_by_unlink_not_retried_on_drain", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-wb-unlink-retry"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

		var putSeq atomic.Int32
		upload1Started := make(chan struct{})
		releaseUpload1 := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
				if putSeq.Add(1) == 1 {
					close(upload1Started)
					<-releaseUpload1
					http.Error(w, "transient error", http.StatusServiceUnavailable)
					return
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		_, h, err := g.Create(ctx, repoAttr.Ino, "staged.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Create(staged.txt): %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		<-upload1Started
		close(releaseUpload1)

		// Wait for the failed pending commit goroutine to finish before unlinking.
		g.pendingWG.Wait()

		if err := g.Unlink(ctx, repoAttr.Ino, "staged.txt"); err != nil {
			t.Fatalf("Unlink(staged.txt): %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "staged.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(staged.txt) after Unlink+Drain = %v, want ErrNotFound", err)
		}
		if ov := mock.overlaySnapshot(wsID)["staged.txt"]; ov.Op != "whiteout" {
			t.Fatalf("server overlay Op = %q, want whiteout", ov.Op)
		}
		if got := putSeq.Load(); got != 2 {
			t.Fatalf("expected exactly 2 overlay POSTs (failed flush + whiteout), got %d", got)
		}
		assertNoSharedBufs(t, g, budget)
	})
}

type failingReadFS struct {
	inofs.BaseFS
	failRead atomic.Bool
	err      error
}

func (f *failingReadFS) ReadAt(ctx context.Context, ino uint64, off int64, dst []byte) (int, error) {
	if f.failRead.Load() {
		return 0, f.err
	}
	return f.BaseFS.ReadAt(ctx, ino, off, dst)
}

func TestLateOpenDuringRemoteUnlinkAndRenameWithSnapshotFailure(t *testing.T) {
	type openResult struct {
		h   inofs.File
		err error
	}

	t.Run("late_open_blocks_during_unlink_success", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-late-unlink-ok"
		const origContent = "important-original-payload"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "target.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte(origContent),
		})

		var putSeq atomic.Int32
		putStarted := make(chan struct{})
		releasePut := make(chan struct{})
		var releaseOnce sync.Once
		unlockPut := func() { releaseOnce.Do(func() { close(releasePut) }) }

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
				if putSeq.Add(1) == 1 {
					close(putStarted)
					<-releasePut
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(unlockPut)

		// Enforced 64-byte budget would reject any writebuffer allocation with ENOMEM
		// if a late Open slipped in while the remote whiteout PUT was in flight.
		budget := membudget.New(64, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		targetAttr, err := g.Lookup(ctx, repoAttr.Ino, "target.txt")
		if err != nil {
			t.Fatalf("Lookup(target.txt): %v", err)
		}

		// Confirm NO pre-existing open buffer before Unlink starts.
		g.bufMu.Lock()
		preBufs := len(g.inodeBufs)
		g.bufMu.Unlock()
		if preBufs != 0 {
			t.Fatalf("expected 0 pre-existing open buffers, got %d", preBufs)
		}

		unlinkErrCh := make(chan error, 1)
		go func() {
			unlinkErrCh <- g.Unlink(ctx, repoAttr.Ino, "target.txt")
		}()
		<-putStarted

		g.bufMu.Lock()
		_, hasGate := g.mutatingPaths[pendingKey(wsID, "target.txt")]
		g.bufMu.Unlock()
		if !hasGate {
			t.Fatal("expected mutatingPaths gate to be armed while remote Unlink PUT is in flight")
		}

		openResCh := make(chan openResult, 1)
		go func() {
			h, oerr := g.Open(ctx, targetAttr.Ino, uint32(os.O_RDONLY))
			openResCh <- openResult{h: h, err: oerr}
		}()

		// Verify Open remains gated while remote PUT is in flight and creates no buffer.
		select {
		case res := <-openResCh:
			if res.h != nil {
				_ = res.h.Release(ctx)
			}
			t.Fatalf("late Open returned while remote whiteout PUT was still in flight: %+v", res)
		case <-time.After(30 * time.Millisecond):
		}
		g.bufMu.Lock()
		midBufs := len(g.inodeBufs)
		g.bufMu.Unlock()
		if midBufs != 0 {
			t.Fatalf("expected 0 buffers created while Unlink gate is held, got %d", midBufs)
		}

		// A gated Open whose context is canceled must wake up immediately with context.Canceled.
		cancelCtx, cancelOpen := context.WithCancel(ctx)
		cancelResCh := make(chan openResult, 1)
		go func() {
			h, oerr := g.Open(cancelCtx, targetAttr.Ino, uint32(os.O_RDONLY))
			cancelResCh <- openResult{h: h, err: oerr}
		}()
		time.Sleep(10 * time.Millisecond)
		cancelOpen()
		cancelRes := <-cancelResCh
		if !errors.Is(cancelRes.err, context.Canceled) || cancelRes.h != nil {
			t.Fatalf("canceled gated Open = (%v, %v), want (nil, context.Canceled)", cancelRes.h, cancelRes.err)
		}

		// Release remote whiteout PUT (succeeds).
		unlockPut()
		if err := <-unlinkErrCh; err != nil {
			t.Fatalf("Unlink: %v", err)
		}

		res := <-openResCh
		if !errors.Is(res.err, inofs.ErrNotFound) || res.h != nil {
			if res.h != nil {
				_ = res.h.Release(ctx)
			}
			t.Fatalf("late Open after Unlink succeeded = (%v, %v), want (nil, ErrNotFound)", res.h, res.err)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "target.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(target.txt) after Unlink = %v, want ErrNotFound", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("late_open_succeeds_intact_when_unlink_put_fails", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-late-unlink-fail"
		const origContent = "important-original-payload"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "target.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte(origContent),
		})

		var putSeq atomic.Int32
		putStarted := make(chan struct{})
		releasePut := make(chan struct{})
		var releaseOnce sync.Once
		unlockPut := func() { releaseOnce.Do(func() { close(releasePut) }) }

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
				if putSeq.Add(1) == 1 {
					close(putStarted)
					<-releasePut
					http.Error(w, "overlay unavailable", http.StatusServiceUnavailable)
					return
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(unlockPut)

		budget := membudget.New(64, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		targetAttr, err := g.Lookup(ctx, repoAttr.Ino, "target.txt")
		if err != nil {
			t.Fatalf("Lookup(target.txt): %v", err)
		}

		unlinkErrCh := make(chan error, 1)
		go func() {
			unlinkErrCh <- g.Unlink(ctx, repoAttr.Ino, "target.txt")
		}()
		<-putStarted

		openResCh := make(chan openResult, 1)
		go func() {
			h, oerr := g.Open(ctx, targetAttr.Ino, uint32(os.O_RDONLY))
			openResCh <- openResult{h: h, err: oerr}
		}()

		select {
		case res := <-openResCh:
			if res.h != nil {
				_ = res.h.Release(ctx)
			}
			t.Fatalf("late Open returned while remote whiteout PUT was still in flight: %+v", res)
		case <-time.After(30 * time.Millisecond):
		}

		// Fail the remote whiteout PUT.
		unlockPut()
		if err := <-unlinkErrCh; err == nil {
			t.Fatal("expected Unlink to fail when remote PUT returns 503")
		}

		res := <-openResCh
		if res.err != nil || res.h == nil {
			t.Fatalf("late Open after failed Unlink = (%v, %v), want valid handle", res.h, res.err)
		}
		if got := readHandleAll(t, res.h); got != origContent {
			_ = res.h.Release(ctx)
			t.Fatalf("late handle ReadAt after failed Unlink = %q, want %q", got, origContent)
		}
		if st, err := g.GetAttr(ctx, targetAttr.Ino); err != nil || st.Size != int64(len(origContent)) || st.Nlink != 1 {
			_ = res.h.Release(ctx)
			t.Fatalf("GetAttr after failed Unlink = (%+v, %v), want Size=%d Nlink=1", st, err, len(origContent))
		}
		if err := res.h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("late_open_blocks_during_rename_overwrite", func(t *testing.T) {
		for _, failPut := range []bool{false, true} {
			name := "put_succeeds"
			if failPut {
				name = "put_fails"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				mock := &mockGitServer{
					trees:    make(map[string]map[string][]client.GitTreeNode),
					overlays: make(map[string]map[string]client.GitOverlayEntry),
					states:   make(map[string]client.GitState),
					packs:    make(map[string][]client.GitObjectPack),
				}
				const wsID = "ws-late-rename"
				const origDst = "original-dst-payload"
				const newSrc = "replacement-src-payload"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path:    "dst.txt",
					Op:      "upsert",
					Kind:    "file",
					Mode:    "100644",
					Content: []byte(origDst),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path:    "src.txt",
					Op:      "upsert",
					Kind:    "file",
					Mode:    "100644",
					Content: []byte(newSrc),
				})

				var putSeq atomic.Int32
				putStarted := make(chan struct{})
				releasePut := make(chan struct{})
				var releaseOnce sync.Once
				unlockPut := func() { releaseOnce.Do(func() { close(releasePut) }) }

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						if putSeq.Add(1) == 1 {
							close(putStarted)
							<-releasePut
							if failPut {
								http.Error(w, "overlay unavailable", http.StatusServiceUnavailable)
								return
							}
						}
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)
				t.Cleanup(unlockPut)

				budget := membudget.New(64, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{
					Client:     client.New(srv.URL, ""),
					SyncPolicy: "close-sync",
					Budget:     budget,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}

				renameErrCh := make(chan error, 1)
				go func() {
					renameErrCh <- g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
				}()
				<-putStarted

				g.bufMu.Lock()
				_, hasGate := g.mutatingPaths[pendingKey(wsID, "dst.txt")]
				midBufs := len(g.inodeBufs)
				g.bufMu.Unlock()
				if !hasGate || midBufs != 0 {
					t.Fatalf("expected gate armed with 0 buffers during Rename PUT, hasGate=%v bufs=%d", hasGate, midBufs)
				}

				openResCh := make(chan openResult, 1)
				go func() {
					h, oerr := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDONLY))
					openResCh <- openResult{h: h, err: oerr}
				}()

				select {
				case res := <-openResCh:
					if res.h != nil {
						_ = res.h.Release(ctx)
					}
					t.Fatalf("late Open returned while Rename replacement PUT was still in flight: %+v", res)
				case <-time.After(30 * time.Millisecond):
				}

				unlockPut()
				renameErr := <-renameErrCh
				res := <-openResCh

				if failPut {
					if renameErr == nil {
						t.Fatal("expected Rename to fail when replacement PUT returns 503")
					}
					if res.err != nil || res.h == nil {
						t.Fatalf("late Open after failed Rename = (%v, %v), want valid handle", res.h, res.err)
					}
					if got := readHandleAll(t, res.h); got != origDst {
						_ = res.h.Release(ctx)
						t.Fatalf("late handle ReadAt after failed Rename = %q, want %q", got, origDst)
					}
					if st, err := g.GetAttr(ctx, dstAttr.Ino); err != nil || st.Size != int64(len(origDst)) || st.Nlink != 1 {
						_ = res.h.Release(ctx)
						t.Fatalf("GetAttr after failed Rename = (%+v, %v), want Size=%d Nlink=1", st, err, len(origDst))
					}
					if err := res.h.Release(ctx); err != nil {
						t.Fatalf("Release: %v", err)
					}
				} else {
					if renameErr != nil {
						t.Fatalf("Rename: %v", renameErr)
					}
					if !errors.Is(res.err, inofs.ErrNotFound) || res.h != nil {
						if res.h != nil {
							_ = res.h.Release(ctx)
						}
						t.Fatalf("late Open on replaced dst inode after Rename = (%v, %v), want (nil, ErrNotFound)", res.h, res.err)
					}
					curDst, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
					if err != nil {
						t.Fatalf("Lookup(dst.txt) after Rename: %v", err)
					}
					if got := string(readAllAt(t, g, curDst.Ino)); got != newSrc {
						t.Fatalf("replacement dst.txt = %q, want %q", got, newSrc)
					}
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})

	t.Run("existing_cold_handle_snapshot_enomem_aborts_unlink_and_keeps_data", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-snapshot-enomem"
		const origDst = "important-original-payload"
		const newSrc = "replacement-src-payload"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "dst.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte(origDst),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte(newSrc),
		})

		var overlayPuts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && (strings.HasSuffix(r.URL.Path, "/overlay") || strings.HasSuffix(r.URL.Path, "/overlay/rename")) {
				overlayPuts.Add(1)
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		tinyBudget := membudget.New(64, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     tinyBudget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Cold O_RDONLY open (no writebuffer allocated yet).
		hCold, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}

		// Unlink must abort with ENOMEM BEFORE issuing any remote PUT.
		if err := g.Unlink(ctx, repoAttr.Ino, "dst.txt"); !errors.Is(err, syscall.ENOMEM) {
			t.Fatalf("Unlink under tiny budget = %v, want ENOMEM", err)
		}
		if got := overlayPuts.Load(); got != 0 {
			t.Fatalf("expected 0 remote PUTs after Unlink snapshot ENOMEM, got %d", got)
		}
		if ov := mock.overlaySnapshot(wsID)["dst.txt"]; ov.Op != "upsert" || string(ov.Content) != origDst {
			t.Fatalf("server overlay after failed Unlink = %+v, want intact %q", ov, origDst)
		}
		if got := readHandleAll(t, hCold); got != origDst {
			t.Fatalf("hCold.ReadAt after failed Unlink = %q, want %q", got, origDst)
		}

		// Overwriting Rename must ALSO abort with ENOMEM BEFORE issuing any remote PUT.
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); !errors.Is(err, syscall.ENOMEM) {
			t.Fatalf("Rename overwrite under tiny budget = %v, want ENOMEM", err)
		}
		if got := overlayPuts.Load(); got != 0 {
			t.Fatalf("expected 0 remote PUTs after Rename snapshot ENOMEM, got %d", got)
		}
		if ov := mock.overlaySnapshot(wsID)["dst.txt"]; ov.Op != "upsert" || string(ov.Content) != origDst {
			t.Fatalf("server overlay after failed Rename = %+v, want intact %q", ov, origDst)
		}
		if st, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt"); err != nil || st.Ino != dstAttr.Ino || st.Size != int64(len(origDst)) {
			t.Fatalf("Lookup(dst.txt) after failed Rename = (%+v, %v), want intact Ino=%d Size=%d", st, err, dstAttr.Ino, len(origDst))
		}
		if got := readHandleAll(t, hCold); got != origDst {
			t.Fatalf("hCold.ReadAt after failed Rename = %q, want %q", got, origDst)
		}

		// Relaxing the budget allows Rename to succeed while preserving hCold's original data.
		largeBudget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g.SetMemoryBudget(largeBudget)
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
			t.Fatalf("Rename after relaxing budget: %v", err)
		}
		if got := readHandleAll(t, hCold); got != origDst {
			t.Fatalf("hCold.ReadAt after Rename = %q, want %q", got, origDst)
		}
		if st, err := g.GetAttr(ctx, dstAttr.Ino); err != nil || st.Size != int64(len(origDst)) || st.Nlink != 0 {
			t.Fatalf("GetAttr(old dst) after Rename = (%+v, %v), want Size=%d Nlink=0", st, err, len(origDst))
		}
		if err := hCold.Release(ctx); err != nil {
			t.Fatalf("hCold.Release: %v", err)
		}

		// Verify Unlink recovery path as well on the replacement file.
		newDstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(new dst.txt): %v", err)
		}
		hCold2, err := g.Open(ctx, newDstAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(new dst.txt): %v", err)
		}
		putsBefore := overlayPuts.Load()
		g.SetMemoryBudget(tinyBudget)
		if err := g.Unlink(ctx, repoAttr.Ino, "dst.txt"); !errors.Is(err, syscall.ENOMEM) {
			t.Fatalf("Unlink(new dst.txt) under tiny budget = %v, want ENOMEM", err)
		}
		if overlayPuts.Load() != putsBefore {
			t.Fatalf("expected no remote PUT on second Unlink ENOMEM")
		}
		g.SetMemoryBudget(largeBudget)
		if err := g.Unlink(ctx, repoAttr.Ino, "dst.txt"); err != nil {
			t.Fatalf("Unlink(new dst.txt) after relaxing budget: %v", err)
		}
		if got := readHandleAll(t, hCold2); got != newSrc {
			t.Fatalf("hCold2.ReadAt after Unlink = %q, want %q", got, newSrc)
		}
		if err := hCold2.Release(ctx); err != nil {
			t.Fatalf("hCold2.Release: %v", err)
		}
		assertNoSharedBufs(t, g, largeBudget)
		if tinyBudget.Used() != 0 {
			t.Fatalf("expected tinyBudget.Used() == 0, got %d", tinyBudget.Used())
		}
	})

	t.Run("existing_cold_handle_partial_hydration_failure_aborts_unlink_and_keeps_data", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-hydration-fail"
		const origContent = "lazy-inner-backing-data"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

		mem := inofs.NewMemFS()
		repoMem, err := mem.Mkdir(ctx, inofs.RootIno, "repo", 0o755)
		if err != nil {
			t.Fatalf("mem.Mkdir: %v", err)
		}
		_, mf, err := mem.Create(ctx, repoMem.Ino, "inner.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("mem.Create: %v", err)
		}
		if _, err := mf.WriteAt(ctx, 0, []byte(origContent)); err != nil {
			t.Fatalf("mem.WriteAt: %v", err)
		}
		if err := mf.Release(ctx); err != nil {
			t.Fatalf("mem.Release: %v", err)
		}

		readInjectErr := errors.New("injected inner read failure")
		inner := &failingReadFS{BaseFS: inofs.BaseFS{Inner: mem}, err: readInjectErr}

		var overlayPuts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && (strings.HasSuffix(r.URL.Path, "/overlay") || strings.HasSuffix(r.URL.Path, "/overlay/rename")) {
				overlayPuts.Add(1)
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inner, Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		innerAttr, err := g.Lookup(ctx, repoAttr.Ino, "inner.txt")
		if err != nil {
			t.Fatalf("Lookup(inner.txt): %v", err)
		}

		hCold, err := g.Open(ctx, innerAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(inner.txt): %v", err)
		}

		inner.failRead.Store(true)
		if err := g.Unlink(ctx, repoAttr.Ino, "inner.txt"); !errors.Is(err, readInjectErr) {
			t.Fatalf("Unlink with hydration ReadAt failure = %v, want %v", err, readInjectErr)
		}
		if overlayPuts.Load() != 0 {
			t.Fatalf("expected 0 remote PUTs after hydration failure, got %d", overlayPuts.Load())
		}

		// Once transient inner read failure clears, backing data and Unlink succeed intact.
		inner.failRead.Store(false)
		if got := readHandleAll(t, hCold); got != origContent {
			t.Fatalf("hCold.ReadAt after failed hydration = %q, want %q", got, origContent)
		}
		if err := g.Unlink(ctx, repoAttr.Ino, "inner.txt"); err != nil {
			t.Fatalf("Unlink after hydration recovery: %v", err)
		}
		if got := readHandleAll(t, hCold); got != origContent {
			t.Fatalf("hCold.ReadAt after recovered Unlink = %q, want %q", got, origContent)
		}
		if st, err := g.GetAttr(ctx, innerAttr.Ino); err != nil || st.Size != int64(len(origContent)) || st.Nlink != 0 {
			t.Fatalf("GetAttr after recovered Unlink = (%+v, %v), want Size=%d Nlink=0", st, err, len(origContent))
		}
		if err := hCold.Release(ctx); err != nil {
			t.Fatalf("hCold.Release: %v", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("defensive_commit_records_snapshot_error_instead_of_eof", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-defensive-err"
		const origContent = "defensive-payload"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "def.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte(origContent),
		})

		tinyBudget := membudget.New(64, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     tinyBudget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		defAttr, err := g.Lookup(ctx, repoAttr.Ino, "def.txt")
		if err != nil {
			t.Fatalf("Lookup(def.txt): %v", err)
		}

		hCold, err := g.Open(ctx, defAttr.Ino, uint32(os.O_RDONLY))
		if err != nil {
			t.Fatalf("Open(def.txt): %v", err)
		}

		w := g.workspaceByID(wsID)
		if w == nil {
			t.Fatal("missing workspace")
		}
		w.uploadMu.Lock()
		g.commitUnlinkOrReplaceLocalState(ctx, w, "def.txt", "/repo/def.txt", overlayEntry{Op: "whiteout", Kind: "file"})
		w.uploadMu.Unlock()

		// Must report the snapshot error rather than silent 0-byte EOF, and must
		// retain the original non-zero size in Attr.
		buf := make([]byte, 32)
		if n, rerr := hCold.ReadAt(ctx, 0, buf); !errors.Is(rerr, syscall.ENOMEM) || n != 0 {
			t.Fatalf("hCold.ReadAt after defensive snapshot failure = (%d, %v), want (0, ENOMEM)", n, rerr)
		}
		if st, err := g.GetAttr(ctx, defAttr.Ino); err != nil || st.Size != int64(len(origContent)) || st.Nlink != 0 {
			t.Fatalf("GetAttr after defensive snapshot failure = (%+v, %v), want Size=%d Nlink=0", st, err, len(origContent))
		}
		if err := hCold.Release(ctx); err != nil {
			t.Fatalf("hCold.Release: %v", err)
		}
		assertNoSharedBufs(t, g, tinyBudget)
	})

	t.Run("concurrent_create_recreates_fresh_inode_after_gated_unlink", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-late-create-unlink"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "target.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("original-before-unlink"),
		})

		var putSeq atomic.Int32
		putStarted := make(chan struct{})
		releasePut := make(chan struct{})
		var releaseOnce sync.Once
		unlockPut := func() { releaseOnce.Do(func() { close(releasePut) }) }

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") {
				if putSeq.Add(1) == 1 {
					close(putStarted)
					<-releasePut
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(unlockPut)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		oldAttr, err := g.Lookup(ctx, repoAttr.Ino, "target.txt")
		if err != nil {
			t.Fatalf("Lookup(target.txt): %v", err)
		}

		unlinkErrCh := make(chan error, 1)
		go func() {
			unlinkErrCh <- g.Unlink(ctx, repoAttr.Ino, "target.txt")
		}()
		<-putStarted

		type createResult struct {
			attr inofs.Attr
			h    inofs.File
			err  error
		}
		createResCh := make(chan createResult, 1)
		go func() {
			attr, h, cerr := g.Create(ctx, repoAttr.Ino, "target.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
			createResCh <- createResult{attr: attr, h: h, err: cerr}
		}()

		select {
		case res := <-createResCh:
			if res.h != nil {
				_ = res.h.Release(ctx)
			}
			t.Fatalf("concurrent Create returned while Unlink PUT was still in flight: %+v", res)
		case <-time.After(30 * time.Millisecond):
		}

		unlockPut()
		if err := <-unlinkErrCh; err != nil {
			t.Fatalf("Unlink: %v", err)
		}

		res := <-createResCh
		if res.err != nil || res.h == nil {
			t.Fatalf("concurrent Create after Unlink = (%+v, %v, %v), want fresh handle", res.attr, res.h, res.err)
		}
		if res.attr.Ino == oldAttr.Ino {
			_ = res.h.Release(ctx)
			t.Fatalf("recreated file reused unlinked inode %d", oldAttr.Ino)
		}
		if _, err := res.h.WriteAt(ctx, 0, []byte("recreated")); err != nil {
			_ = res.h.Release(ctx)
			t.Fatalf("WriteAt: %v", err)
		}
		if err := res.h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		if got := string(readAllAt(t, g, res.attr.Ino)); got != "recreated" {
			t.Fatalf("recreated target.txt = %q, want %q", got, "recreated")
		}
		assertNoSharedBufs(t, g, budget)
	})
}

func TestRenameConcurrentSourceOpenAndWritePreserved(t *testing.T) {
	t.Run("open_during_inflight_rename", func(t *testing.T) {
		for _, policy := range []string{"writeback", "close-sync"} {
			t.Run(policy, func(t *testing.T) {
				ctx := context.Background()
				mock := &mockGitServer{
					trees:    make(map[string]map[string][]client.GitTreeNode),
					overlays: make(map[string]map[string]client.GitOverlayEntry),
					states:   make(map[string]client.GitState),
					packs:    make(map[string][]client.GitObjectPack),
				}
				const wsID = "ws-rename-src-open"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path:    "src.txt",
					Op:      "upsert",
					Kind:    "file",
					Mode:    "100644",
					Content: []byte("OLD"),
				})

				var putSeq atomic.Int32
				firstPutStarted := make(chan struct{})
				releaseFirstPut := make(chan struct{})
				var releaseOnce sync.Once
				unlockFirstPut := func() { releaseOnce.Do(func() { close(releaseFirstPut) }) }

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						if putSeq.Add(1) == 1 {
							close(firstPutStarted)
							<-releaseFirstPut
						}
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)
				t.Cleanup(unlockFirstPut)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{
					Client:     client.New(srv.URL, ""),
					SyncPolicy: policy,
					Budget:     budget,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
				if err != nil {
					t.Fatalf("Lookup(src.txt): %v", err)
				}

				renameErrCh := make(chan error, 1)
				go func() {
					renameErrCh <- g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
				}()
				<-firstPutStarted

				g.bufMu.Lock()
				_, srcGated := g.mutatingPaths[pendingKey(wsID, "src.txt")]
				_, dstGated := g.mutatingPaths[pendingKey(wsID, "dst.txt")]
				g.bufMu.Unlock()
				if !srcGated || !dstGated {
					t.Fatalf("expected both src and dst gates armed during Rename, srcGated=%v dstGated=%v", srcGated, dstGated)
				}

				openedCh := make(chan struct{})
				writerErrCh := make(chan error, 1)
				go func() {
					h, oerr := g.Open(ctx, srcAttr.Ino, uint32(os.O_RDWR))
					if oerr != nil {
						writerErrCh <- fmt.Errorf("Open: %w", oerr)
						return
					}
					close(openedCh)
					if _, werr := h.WriteAt(ctx, 0, []byte("NEW")); werr != nil {
						_ = h.Release(ctx)
						writerErrCh <- fmt.Errorf("WriteAt: %w", werr)
						return
					}
					if ferr := h.Flush(ctx); ferr != nil {
						_ = h.Release(ctx)
						writerErrCh <- fmt.Errorf("Flush: %w", ferr)
						return
					}
					if serr := h.Fsync(ctx, false); serr != nil {
						_ = h.Release(ctx)
						writerErrCh <- fmt.Errorf("Fsync: %w", serr)
						return
					}
					if rerr := h.Release(ctx); rerr != nil {
						writerErrCh <- fmt.Errorf("Release: %w", rerr)
						return
					}
					writerErrCh <- nil
				}()

				select {
				case <-openedCh:
					t.Fatal("Open(src.Ino) returned while Rename was still in flight")
				case <-time.After(30 * time.Millisecond):
				}

				unlockFirstPut()
				if err := <-renameErrCh; err != nil {
					t.Fatalf("Rename: %v", err)
				}
				if err := <-writerErrCh; err != nil {
					t.Fatalf("concurrent source writer: %v", err)
				}
				if err := g.Drain(ctx); err != nil {
					t.Fatalf("Drain: %v", err)
				}

				moved, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}
				if moved.Ino != srcAttr.Ino {
					t.Fatalf("moved.Ino = %d, want %d", moved.Ino, srcAttr.Ino)
				}
				if got := string(readAllAt(t, g, moved.Ino)); got != "NEW" {
					t.Fatalf("local dst.txt = %q, want %q", got, "NEW")
				}
				if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
					t.Fatalf("Lookup(src.txt) after Rename = %v, want ErrNotFound", err)
				}
				ov := mock.overlaySnapshot(wsID)
				if got := ov["dst.txt"]; got.Op != "upsert" || string(got.Content) != "NEW" {
					t.Fatalf("remote dst.txt = %+v, want upsert %q", got, "NEW")
				}
				if got := ov["src.txt"]; got.Op != "whiteout" {
					t.Fatalf("remote src.txt = %+v, want whiteout", got)
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})

	t.Run("already_open_write_and_flush_during_inflight_rename", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-rename-src-already-open"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("OLD"),
		})

		var putSeq atomic.Int32
		firstPutStarted := make(chan struct{})
		releaseFirstPut := make(chan struct{})
		var releaseOnce sync.Once
		unlockFirstPut := func() { releaseOnce.Do(func() { close(releaseFirstPut) }) }

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				if putSeq.Add(1) == 1 {
					close(firstPutStarted)
					<-releaseFirstPut
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(unlockFirstPut)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt): %v", err)
		}
		h, err := g.Open(ctx, srcAttr.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("Open(src.txt): %v", err)
		}

		renameErrCh := make(chan error, 1)
		go func() {
			renameErrCh <- g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
		}()
		<-firstPutStarted

		if _, err := h.WriteAt(ctx, 0, []byte("NEW")); err != nil {
			t.Fatalf("WriteAt during Rename: %v", err)
		}
		flushErrCh := make(chan error, 1)
		go func() {
			if err := h.Flush(ctx); err != nil {
				flushErrCh <- fmt.Errorf("Flush: %w", err)
				return
			}
			if err := h.Fsync(ctx, false); err != nil {
				flushErrCh <- fmt.Errorf("Fsync: %w", err)
				return
			}
			if err := h.Release(ctx); err != nil {
				flushErrCh <- fmt.Errorf("Release: %w", err)
				return
			}
			flushErrCh <- nil
		}()

		select {
		case err := <-flushErrCh:
			t.Fatalf("Flush on already-open source handle returned before Rename finished: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		unlockFirstPut()
		if err := <-renameErrCh; err != nil {
			t.Fatalf("Rename: %v", err)
		}
		if err := <-flushErrCh; err != nil {
			t.Fatalf("concurrent Flush/Fsync/Release: %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}

		moved, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}
		if moved.Ino != srcAttr.Ino {
			t.Fatalf("moved.Ino = %d, want %d", moved.Ino, srcAttr.Ino)
		}
		ov := mock.overlaySnapshot(wsID)
		if got := ov["dst.txt"]; got.Op != "upsert" || string(got.Content) != "NEW" {
			t.Fatalf("remote dst.txt = %+v, want upsert %q", got, "NEW")
		}
		if got := ov["src.txt"]; got.Op != "whiteout" {
			t.Fatalf("remote src.txt = %+v, want whiteout", got)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("handleless_write_and_setattr_during_inflight_rename", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-rename-src-handleless"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("OLD"),
		})

		var putSeq atomic.Int32
		firstPutStarted := make(chan struct{})
		releaseFirstPut := make(chan struct{})
		var releaseOnce sync.Once
		unlockFirstPut := func() { releaseOnce.Do(func() { close(releaseFirstPut) }) }

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				if putSeq.Add(1) == 1 {
					close(firstPutStarted)
					<-releaseFirstPut
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(unlockFirstPut)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt): %v", err)
		}

		renameErrCh := make(chan error, 1)
		go func() {
			renameErrCh <- g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
		}()
		<-firstPutStarted

		writeDoneCh := make(chan error, 1)
		go func() {
			if _, werr := g.WriteAt(ctx, srcAttr.Ino, 0, []byte("NEW")); werr != nil {
				writeDoneCh <- fmt.Errorf("WriteAt: %w", werr)
				return
			}
			execMode := uint32(0o755)
			if _, serr := g.SetAttr(ctx, srcAttr.Ino, inofs.SetAttrRequest{Mode: &execMode}); serr != nil {
				writeDoneCh <- fmt.Errorf("SetAttr: %w", serr)
				return
			}
			writeDoneCh <- nil
		}()

		select {
		case err := <-writeDoneCh:
			t.Fatalf("handleless WriteAt/SetAttr returned before Rename finished: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		unlockFirstPut()
		if err := <-renameErrCh; err != nil {
			t.Fatalf("Rename: %v", err)
		}
		if err := <-writeDoneCh; err != nil {
			t.Fatalf("handleless WriteAt/SetAttr: %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}

		moved, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}
		if moved.Ino != srcAttr.Ino {
			t.Fatalf("moved.Ino = %d, want %d", moved.Ino, srcAttr.Ino)
		}
		ov := mock.overlaySnapshot(wsID)
		if got := ov["dst.txt"]; got.Op != "upsert" || string(got.Content) != "NEW" || got.Mode != "100755" {
			t.Fatalf("remote dst.txt = %+v, want upsert %q mode 100755", got, "NEW")
		}
		if got := ov["src.txt"]; got.Op != "whiteout" {
			t.Fatalf("remote src.txt = %+v, want whiteout", got)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("concurrent_opposite_renames_and_unlink_no_deadlock", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		mock, srv := newMockGitServer(t)
		const wsID = "ws-rename-deadlock-free"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "a.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("A"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "b.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("B"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}

		for iter := 0; iter < 12; iter++ {
			for _, name := range []string{"a.txt", "b.txt"} {
				_, f, cerr := g.Create(ctx, repoAttr.Ino, name, 0o644, uint32(os.O_CREATE|os.O_RDWR|os.O_TRUNC))
				if cerr != nil {
					t.Fatalf("Create(%s): %v", name, cerr)
				}
				if _, werr := f.WriteAt(ctx, 0, []byte(name)); werr != nil {
					_ = f.Release(ctx)
					t.Fatalf("WriteAt(%s): %v", name, werr)
				}
				if rerr := f.Release(ctx); rerr != nil {
					t.Fatalf("Release(%s): %v", name, rerr)
				}
			}

			var wg sync.WaitGroup
			wg.Add(3)
			go func() {
				defer wg.Done()
				_ = g.Rename(ctx, repoAttr.Ino, "a.txt", repoAttr.Ino, "b.txt", 0)
			}()
			go func() {
				defer wg.Done()
				_ = g.Rename(ctx, repoAttr.Ino, "b.txt", repoAttr.Ino, "a.txt", 0)
			}()
			go func() {
				defer wg.Done()
				_ = g.Unlink(ctx, repoAttr.Ino, "a.txt")
			}()
			wg.Wait()
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		assertNoSharedBufs(t, g, budget)
	})
}

func TestFailedUnlinkAndRenamePreservePendingWriteback(t *testing.T) {
	t.Run("unlink", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-failed-unlink-wb"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "dst.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("old"),
		})

		var failPuts atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPuts.Load() {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		failPuts.Store(true)
		h, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}
		if _, err := h.WriteAt(ctx, 0, []byte("new")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		g.pendingWG.Wait()

		// Server still down: remote must still have "old", and Unlink must fail 503
		// without killing the pending writeback commit for "new".
		if got := mock.overlaySnapshot(wsID)["dst.txt"]; string(got.Content) != "old" {
			t.Fatalf("remote dst.txt before recovery = %+v, want %q", got, "old")
		}
		if err := g.Unlink(ctx, repoAttr.Ino, "dst.txt"); err == nil {
			t.Fatal("expected Unlink to fail while overlay server returns 503")
		}
		if got := string(readAllAt(t, g, dstAttr.Ino)); got != "new" {
			t.Fatalf("local dst.txt after failed Unlink = %q, want %q", got, "new")
		}

		// Recover server and force Fsync + Drain; pending writeback MUST flush "new".
		failPuts.Store(false)
		if err := g.Fsync(ctx, dstAttr.Ino, false); err != nil {
			t.Fatalf("Fsync(dst.txt) after recovery: %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		if got := mock.overlaySnapshot(wsID)["dst.txt"]; got.Op != "upsert" || string(got.Content) != "new" {
			t.Fatalf("remote dst.txt after recovery = %+v, want upsert %q", got, "new")
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("replace", func(t *testing.T) {
		ctx := context.Background()
		mock := &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
		const wsID = "ws-failed-rename-wb"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "src.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("src"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path:    "dst.txt",
			Op:      "upsert",
			Kind:    "file",
			Mode:    "100644",
			Content: []byte("old"),
		})

		var failPuts atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && failPuts.Load() {
				if strings.HasSuffix(r.URL.Path, "/overlay/rename") {
					writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "overlay quota exceeded"})
					return
				}
				if strings.HasSuffix(r.URL.Path, "/overlay") {
					http.Error(w, "service unavailable", http.StatusServiceUnavailable)
					return
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			SyncPolicy: "writeback",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		failPuts.Store(true)
		h, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}
		if _, err := h.WriteAt(ctx, 0, []byte("new")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		g.pendingWG.Wait()

		// Definite 413 rejection on overwriting Rename must NOT supersede pending writeback on dst.txt.
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); !errors.Is(err, inofs.ErrTooBig) {
			t.Fatalf("overwriting Rename err = %v, want ErrTooBig", err)
		}
		// Failed SetAttr (503) must also NOT supersede pending writeback on dst.txt.
		execMode := uint32(0o755)
		if _, err := g.SetAttr(ctx, dstAttr.Ino, inofs.SetAttrRequest{Mode: &execMode}); err == nil {
			t.Fatal("expected SetAttr to fail while overlay server returns 503")
		}
		if got := string(readAllAt(t, g, dstAttr.Ino)); got != "new" {
			t.Fatalf("local dst.txt after failed Rename/SetAttr = %q, want %q", got, "new")
		}

		failPuts.Store(false)
		if err := g.Fsync(ctx, dstAttr.Ino, false); err != nil {
			t.Fatalf("Fsync(dst.txt) after recovery: %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if got := ov["dst.txt"]; got.Op != "upsert" || string(got.Content) != "new" {
			t.Fatalf("remote dst.txt after recovery = %+v, want upsert %q", got, "new")
		}
		if got := ov["src.txt"]; got.Op != "upsert" || string(got.Content) != "src" {
			t.Fatalf("remote src.txt after recovery = %+v, want upsert %q", got, "src")
		}
		assertNoSharedBufs(t, g, budget)
	})
}

func TestAtomicOverlayRenameFailureModesAndPreconditions(t *testing.T) {
	newMock := func() *mockGitServer {
		return &mockGitServer{
			trees:    make(map[string]map[string][]client.GitTreeNode),
			overlays: make(map[string]map[string]client.GitOverlayEntry),
			states:   make(map[string]client.GitState),
			packs:    make(map[string][]client.GitObjectPack),
		}
	}

	t.Run("normal_atomic_rename_single_http_call", func(t *testing.T) {
		t.Run("overlay_to_overlay", func(t *testing.T) {
			ctx := context.Background()
			mock, srv := newMockGitServer(t)
			const wsID = "ws-rn-ov-ov"
			mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
			mock.setOverlay(wsID, client.GitOverlayEntry{
				Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
			})
			mock.setOverlay(wsID, client.GitOverlayEntry{
				Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
			})

			budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
			g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := g.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = g.Stop(ctx) }()

			repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
			if err != nil {
				t.Fatalf("Lookup(repo): %v", err)
			}
			srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
			if err != nil {
				t.Fatalf("Lookup(src.txt): %v", err)
			}

			if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
				t.Fatalf("Rename: %v", err)
			}
			if got := mock.renameCalls.Load(); got != 1 {
				t.Fatalf("renameCalls = %d, want 1", got)
			}
			if got := mock.putCalls.Load(); got != 0 {
				t.Fatalf("putCalls = %d, want 0", got)
			}
			ov := mock.overlaySnapshot(wsID)
			if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "SRC" {
				t.Fatalf("remote overlay = %+v, want src=whiteout dst=SRC", ov)
			}
			if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
				t.Fatalf("Lookup(src.txt) = %v, want ErrNotFound", err)
			}
			dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
			if err != nil || dstAfter.Ino != srcAttr.Ino {
				t.Fatalf("Lookup(dst.txt) = (%+v, %v), want Ino=%d", dstAfter, err, srcAttr.Ino)
			}
			if got := string(readAllAt(t, g, dstAfter.Ino)); got != "SRC" {
				t.Fatalf("dst.txt = %q, want SRC", got)
			}
			assertNoSharedBufs(t, g, budget)
		})

		for _, seedDst := range []bool{false, true} {
			name := "clean_tree_to_absent"
			if seedDst {
				name = "clean_tree_to_overlay"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				localRoot := t.TempDir()
				const wsID = "ws-rn-tree"
				const head = "1111111111111111111111111111111111111111"
				const blobSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
				if err := gitcache.WriteBlob(ctx, localRoot, wsID, head, blobSHA, []byte("TREE-SRC")); err != nil {
					t.Fatalf("WriteBlob: %v", err)
				}

				mock, srv := newMockGitServer(t)
				mock.addWorkspace(client.GitWorkspace{
					WorkspaceID: wsID, RootPath: "/repo", HeadCommit: head, Mode: "fast-blobless",
				})
				mock.setTree(wsID, head, []client.GitTreeNode{
					{Path: "src.txt", Name: "src.txt", Kind: "file", Mode: "100644", ObjectSHA: blobSHA, SizeBytes: int64(len("TREE-SRC"))},
				})
				if seedDst {
					mock.setOverlay(wsID, client.GitOverlayEntry{
						Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD-DST"),
					})
				}

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{
					Client: client.New(srv.URL, ""), LocalRoot: localRoot, SyncPolicy: "close-sync", Budget: budget,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
					t.Fatalf("Rename: %v", err)
				}
				if got := mock.renameCalls.Load(); got != 1 || mock.putCalls.Load() != 0 {
					t.Fatalf("calls: rename=%d put=%d, want 1/0", got, mock.putCalls.Load())
				}
				ov := mock.overlaySnapshot(wsID)
				if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "TREE-SRC" {
					t.Fatalf("remote overlay = %+v", ov)
				}
				if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
					t.Fatalf("Lookup(src.txt) = %v, want ErrNotFound", err)
				}
				dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}
				if got := string(readAllAt(t, g, dstAfter.Ino)); got != "TREE-SRC" {
					t.Fatalf("dst.txt = %q, want TREE-SRC", got)
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})

	t.Run("response_lost_immediate_probe_confirms_committed", func(t *testing.T) {
		for _, mode := range []string{"truncate", "hijack_drop"} {
			t.Run(mode, func(t *testing.T) {
				ctx := context.Background()
				mock := newMock()
				const wsID = "ws-rn-resp-lost"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
				})

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						rec := httptest.NewRecorder()
						mock.ServeHTTP(rec, r)
						if mode == "hijack_drop" {
							if hj, ok := w.(http.Hijacker); ok {
								if conn, _, err := hj.Hijack(); err == nil {
									_ = conn.Close()
									return
								}
							}
						}
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte(`{"src_entry":{"op":`))
						return
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
				if err != nil {
					t.Fatalf("Lookup(src.txt): %v", err)
				}

				if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
					t.Fatalf("Rename after lost response + live abort probe = %v, want nil", err)
				}
				if mock.renameCalls.Load() != 1 || mock.renameAbortCalls.Load() != 1 {
					t.Fatalf("calls: rename=%d abort=%d, want 1/1", mock.renameCalls.Load(), mock.renameAbortCalls.Load())
				}
				ov := mock.overlaySnapshot(wsID)
				if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "SRC" {
					t.Fatalf("remote overlay = %+v, want -/SRC", ov)
				}
				if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
					t.Fatalf("Lookup(src.txt) = %v, want ErrNotFound", err)
				}
				dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil || dstAfter.Ino != srcAttr.Ino || string(readAllAt(t, g, dstAfter.Ino)) != "SRC" {
					t.Fatalf("local dst.txt = (%+v, %v), want Ino=%d SRC", dstAfter, err, srcAttr.Ino)
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})

	t.Run("response_lost_probe_down_recovers_on_drain", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-probe-down"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		var probeDown atomic.Bool
		probeDown.Store(true)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				rec := httptest.NewRecorder()
				mock.ServeHTTP(rec, r)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"src_entry":`))
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && probeDown.Load() {
				http.Error(w, "abort down", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt): %v", err)
		}

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
			t.Fatal("expected Rename to return error when response lost and probe 503")
		}

		// Network recovers -> Drain reconciles pending rename and converges local state.
		probeDown.Store(false)
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote overlay = %+v, want -/SRC", ov)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(src.txt) after Drain = %v, want ErrNotFound", err)
		}
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || dstAfter.Ino != srcAttr.Ino || string(readAllAt(t, g, dstAfter.Ino)) != "SRC" {
			t.Fatalf("local dst.txt after Drain = (%+v, %v), want Ino=%d SRC", dstAfter, err, srcAttr.Ino)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("pending_writeback_dir_superseded_on_ambiguous_rename_and_drain_while_down", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-pending-dir"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		var failPut atomic.Bool
		var probeDown atomic.Bool
		failPut.Store(true)
		probeDown.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
				http.Error(w, "put unavailable", http.StatusServiceUnavailable)
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				rec := httptest.NewRecorder()
				mock.ServeHTTP(rec, r)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"src_entry":`))
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && probeDown.Load() {
				http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Create pending failed writeback DIR on dst.txt.
		h, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}
		if _, err := h.WriteAt(ctx, 0, []byte("DIR")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		g.pendingWG.Wait()

		// Ambiguous rename (truncated 200 + abort 503) must retain pc_dst(DIR)
		// fenced behind pendingRename until terminal resolution.
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
			t.Fatal("expected Rename to fail when response truncated and abort 503")
		}

		// Network STILL down during Drain: Drain must return error, keep pendingRename
		// AND pc_dst fenced, and NEVER replay DIR.
		failPut.Store(false) // even if PUT is open, fenced pc_dst(DIR) must never be uploaded!
		if err := g.Drain(ctx); err == nil {
			t.Fatal("expected Drain to fail while rename abort endpoint is still 503")
		}
		g.pendingMu.Lock()
		pendingRenameCount := len(g.pendingRenames)
		pendingCommitCount := len(g.pendingCommits)
		g.pendingMu.Unlock()
		if pendingRenameCount != 1 {
			t.Fatalf("pendingRenames while abort down = %d, want 1", pendingRenameCount)
		}
		if pendingCommitCount != 1 {
			t.Fatalf("pendingCommits fenced behind unresolved rename = %d, want 1", pendingCommitCount)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls while rename unresolved = %d, want 0 (DIR must stay fenced)", mock.putCalls.Load())
		}
		if ov := mock.overlaySnapshot(wsID); string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote dst.txt while abort down = %q, want SRC", string(ov["dst.txt"].Content))
		}

		// Network recovers -> abort returns "committed", superseding pc_dst(DIR),
		// Drain returns nil, and remote stays -/SRC (NEVER DIR!).
		probeDown.Store(false)
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		g.pendingMu.Lock()
		pendingRenameCount = len(g.pendingRenames)
		pendingCommitCount = len(g.pendingCommits)
		g.pendingMu.Unlock()
		if pendingRenameCount != 0 || pendingCommitCount != 0 {
			t.Fatalf("pending counts after committed recovery = (renames:%d commits:%d), want (0, 0)", pendingRenameCount, pendingCommitCount)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls after committed recovery = %d, want 0 (DIR must never overwrite SRC)", mock.putCalls.Load())
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote overlay after recovery = %+v, want -/SRC", ov)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(src.txt) after Drain = %v, want ErrNotFound", err)
		}
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "SRC" {
			t.Fatalf("local dst.txt after Drain = (%+v, %v), want SRC", dstAfter, err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("late_rename_after_caller_cancel_converges_on_drain", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-late"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		renameInFlight := make(chan struct{})
		releaseDelayed := make(chan struct{})
		delayedDone := make(chan int, 1)
		var capturedBody []byte
		var abortDown atomic.Bool
		abortDown.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				capturedBody, _ = io.ReadAll(r.Body)
				close(renameInFlight)
				// Wait for caller ctx to cancel before committing the delayed POST.
				<-r.Context().Done()
				go func(reqURL string, body []byte) {
					<-releaseDelayed
					rec := httptest.NewRecorder()
					delayedReq := httptest.NewRequest(http.MethodPost, reqURL, bytes.NewReader(body))
					delayedReq.Header.Set("Content-Type", "application/json")
					mock.ServeHTTP(rec, delayedReq)
					delayedDone <- rec.Code
				}(r.URL.String(), append([]byte(nil), capturedBody...))
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && abortDown.Load() {
				http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt): %v", err)
		}

		callCtx, cancelCall := context.WithCancel(ctx)
		renameErrCh := make(chan error, 1)
		go func() {
			renameErrCh <- g.Rename(callCtx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
		}()
		<-renameInFlight
		cancelCall()

		if err := <-renameErrCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Rename after cancel = %v, want context.Canceled", err)
		}
		// Abort was 503 during Rename -> pendingRename recorded, no rollback PUTs!
		if mock.putCalls.Load() != 0 {
			t.Fatalf("expected 0 rollback PUTs, got %d", mock.putCalls.Load())
		}

		// Delayed POST now arrives at the server and commits -/SRC.
		close(releaseDelayed)
		if code := <-delayedDone; code != http.StatusOK {
			t.Fatalf("delayed rename HTTP status = %d, want 200", code)
		}

		// Abort recovers -> Drain reconciles pendingRename, sees outcome="committed", and converges local state.
		abortDown.Store(false)
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote overlay = %+v, want -/SRC", ov)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(src.txt) = %v, want ErrNotFound", err)
		}
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || dstAfter.Ino != srcAttr.Ino || string(readAllAt(t, g, dstAfter.Ino)) != "SRC" {
			t.Fatalf("local dst.txt = (%+v, %v), want Ino=%d SRC", dstAfter, err, srcAttr.Ino)
		}
		assertNoSharedBufs(t, g, budget)
	})

	for _, target := range []string{"dst", "src"} {
		t.Run("late_rename_after_other_writer_"+target, func(t *testing.T) {
			ctx := context.Background()
			mock := newMock()
			const wsID = "ws-rn-late-writer"
			mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
			mock.setOverlay(wsID, client.GitOverlayEntry{
				Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
			})
			mock.setOverlay(wsID, client.GitOverlayEntry{
				Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
			})

			renameInFlight := make(chan struct{})
			releaseDelayed := make(chan struct{})
			delayedDone := make(chan int, 1)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
					body, _ := io.ReadAll(r.Body)
					close(renameInFlight)
					<-r.Context().Done()
					go func(reqURL string, raw []byte) {
						<-releaseDelayed
						rec := httptest.NewRecorder()
						delayedReq := httptest.NewRequest(http.MethodPost, reqURL, bytes.NewReader(raw))
						delayedReq.Header.Set("Content-Type", "application/json")
						mock.ServeHTTP(rec, delayedReq)
						delayedDone <- rec.Code
					}(r.URL.String(), body)
					return
				}
				mock.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)

			budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
			g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := g.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = g.Stop(ctx) }()

			repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
			if err != nil {
				t.Fatalf("Lookup(repo): %v", err)
			}

			callCtx, cancelCall := context.WithCancel(ctx)
			renameErrCh := make(chan error, 1)
			go func() {
				renameErrCh <- g.Rename(callCtx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
			}()
			<-renameInFlight
			cancelCall()
			if err := <-renameErrCh; !errors.Is(err, context.Canceled) {
				t.Fatalf("Rename after cancel = %v, want context.Canceled", err)
			}

			// Independent writer mutates dst or src BEFORE delayed POST arrives.
			if target == "dst" {
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEW"),
				})
			} else {
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
				})
			}

			// Delayed POST must be rejected with 409 Conflict by preconditions!
			close(releaseDelayed)
			if code := <-delayedDone; code != http.StatusConflict {
				t.Fatalf("delayed rename HTTP status = %d, want 409 Conflict", code)
			}

			if err := g.Drain(ctx); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			ov := mock.overlaySnapshot(wsID)
			if target == "dst" {
				if string(ov["src.txt"].Content) != "SRC" || string(ov["dst.txt"].Content) != "NEW" {
					t.Fatalf("remote overlay = %+v, want SRC/NEW preserved", ov)
				}
			} else {
				if string(ov["src.txt"].Content) != "NEWSRC" || string(ov["dst.txt"].Content) != "OLD" {
					t.Fatalf("remote overlay = %+v, want NEWSRC/OLD preserved", ov)
				}
			}
			assertNoSharedBufs(t, g, budget)
		})
	}

	t.Run("response_lost_then_other_writer_preserves_new_dst", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-lost-other"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				rec := httptest.NewRecorder()
				mock.ServeHTTP(rec, r)
				// Another independent writer updates dst=NEW before client's GET /overlay/rename runs.
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEW"),
				})
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"src_entry":`))
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
			t.Fatalf("Rename: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "NEW" {
			t.Fatalf("remote overlay = %+v, want -/NEW", ov)
		}
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "NEW" {
			t.Fatalf("local dst.txt = (%+v, %v), want NEW", dstAfter, err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("rejected_503_before_commit_preserves_src_and_old", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-503"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
			t.Fatal("expected Rename to fail on 503")
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if string(ov["src.txt"].Content) != "SRC" || string(ov["dst.txt"].Content) != "OLD" {
			t.Fatalf("remote overlay = %+v, want SRC/OLD", ov)
		}
		srcAfter, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil || string(readAllAt(t, g, srcAfter.Ino)) != "SRC" {
			t.Fatalf("local src.txt = (%+v, %v), want SRC", srcAfter, err)
		}
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "OLD" {
			t.Fatalf("local dst.txt = (%+v, %v), want OLD", dstAfter, err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("overwriting_rename_dst_409_refreshes_and_retries_once", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-409-retry"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		var (
			mu    sync.Mutex
			opIDs []string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				raw, _ := io.ReadAll(r.Body)
				var req client.GitOverlayRenameRequest
				_ = json.Unmarshal(raw, &req)
				mu.Lock()
				opIDs = append(opIDs, req.OpID)
				mu.Unlock()
				r.Body = io.NopCloser(bytes.NewReader(raw))
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}

		// Another client updates dst.txt remotely behind our cache's back.
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OTHER-CLIENT"),
		})

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err != nil {
			t.Fatalf("overwriting Rename after concurrent dst update: %v", err)
		}
		mu.Lock()
		gotOpIDs := append([]string(nil), opIDs...)
		mu.Unlock()
		if len(gotOpIDs) != 2 {
			t.Fatalf("rename attempts = %d (%v), want 2", len(gotOpIDs), gotOpIDs)
		}
		if gotOpIDs[0] == "" || gotOpIDs[1] == "" || gotOpIDs[0] == gotOpIDs[1] {
			t.Fatalf("expected fresh op_id on retry, got %v", gotOpIDs)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote overlay = %+v, want -/SRC", ov)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("noreplace_returns_exist_when_other_client_created_dst", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-rn-noreplace"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}

		// Another client creates dst.txt remotely while our local view still thinks dst is absent.
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("CONCURRENT"),
		})

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", inofs.RenameNoReplace); !errors.Is(err, inofs.ErrExist) {
			t.Fatalf("RenameNoReplace err = %v, want ErrExist", err)
		}
		if got := mock.renameCalls.Load(); got != 1 {
			t.Fatalf("renameCalls = %d, want 1 (no retry on RenameNoReplace)", got)
		}
		ov := mock.overlaySnapshot(wsID)
		if string(ov["src.txt"].Content) != "SRC" || string(ov["dst.txt"].Content) != "CONCURRENT" {
			t.Fatalf("remote overlay = %+v, want SRC/CONCURRENT intact", ov)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("noreplace_onto_previously_unlinked_whiteout", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-rn-noreplace-wo"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("GONE"),
		})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		// Unlink dst.txt so remote overlay holds a whiteout row for dst.txt.
		if err := g.Unlink(ctx, repoAttr.Ino, "dst.txt"); err != nil {
			t.Fatalf("Unlink(dst.txt): %v", err)
		}
		// RenameNoReplace onto a previously unlinked path must succeed.
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", inofs.RenameNoReplace); err != nil {
			t.Fatalf("RenameNoReplace onto whiteout: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote overlay = %+v, want -/SRC", ov)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("rename_empty_dir_and_empty_file_atomic", func(t *testing.T) {
		ctx := context.Background()
		mock, srv := newMockGitServer(t)
		const wsID = "ws-rn-empty"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		if _, err := g.Mkdir(ctx, repoAttr.Ino, "empty-dir", 0o755); err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		if err := g.Rename(ctx, repoAttr.Ino, "empty-dir", repoAttr.Ino, "moved-dir", 0); err != nil {
			t.Fatalf("Rename empty dir: %v", err)
		}
		_, f, err := g.Create(ctx, repoAttr.Ino, "empty.txt", 0o644, uint32(os.O_CREATE|os.O_RDWR))
		if err != nil {
			t.Fatalf("Create empty.txt: %v", err)
		}
		if err := f.Release(ctx); err != nil {
			t.Fatalf("Release empty.txt: %v", err)
		}
		if err := g.Rename(ctx, repoAttr.Ino, "empty.txt", repoAttr.Ino, "moved-empty.txt", 0); err != nil {
			t.Fatalf("Rename empty file: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["empty-dir"].Op != "whiteout" || ov["moved-dir"].Kind != "dir" {
			t.Fatalf("dir rename overlay = %+v", ov)
		}
		if ov["empty.txt"].Op != "whiteout" || ov["moved-empty.txt"].Op != "upsert" || ov["moved-empty.txt"].SizeBytes != 0 {
			t.Fatalf("empty file rename overlay = %+v", ov)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("quota_413_definite_non_commit_preserves_local_and_pc_dst", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-413"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		var failPut atomic.Bool
		failPut.Store(true)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
				http.Error(w, "put unavailable", http.StatusServiceUnavailable)
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "workspace overlay quota exceeded"})
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}
		h, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}
		if _, err := h.WriteAt(ctx, 0, []byte("DIR")); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		g.pendingWG.Wait()

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); !errors.Is(err, inofs.ErrTooBig) {
			t.Fatalf("Rename 413 err = %v, want ErrTooBig", err)
		}
		// Must not record pendingRename or call abort/status on definite 413.
		if mock.renameAbortCalls.Load() != 0 || mock.renameStatusCalls.Load() != 0 {
			t.Fatalf("renameAbortCalls=%d renameStatusCalls=%d, want 0/0 on definite 413", mock.renameAbortCalls.Load(), mock.renameStatusCalls.Load())
		}
		g.pendingMu.Lock()
		prCount := len(g.pendingRenames)
		pcCount := len(g.pendingCommits)
		g.pendingMu.Unlock()
		if prCount != 0 || pcCount != 1 {
			t.Fatalf("pending counts after 413 = (renames:%d commits:%d), want (0, 1)", prCount, pcCount)
		}

		// Recover PUT and Drain -> pc_dst(DIR) flushes cleanly, src stays SRC.
		failPut.Store(false)
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if string(ov["src.txt"].Content) != "SRC" || string(ov["dst.txt"].Content) != "DIR" {
			t.Fatalf("remote overlay after 413 + Drain = %+v, want SRC/DIR", ov)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("subsequent_unlink_reconciles_pending_rename_before_mutating", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-reconcile-unlink"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})

		var probeDown atomic.Bool
		probeDown.Store(true)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				rec := httptest.NewRecorder()
				mock.ServeHTTP(rec, r)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"src_entry":`))
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && probeDown.Load() {
				http.Error(w, "abort down", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
			t.Fatal("expected Rename to fail when probe is down")
		}

		// Recover probe; calling Unlink("dst.txt") must reconcile pending rename first and delete dst.txt!
		probeDown.Store(false)
		if err := g.Unlink(ctx, repoAttr.Ino, "dst.txt"); err != nil {
			t.Fatalf("Unlink(dst.txt) after pending rename recovery: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "whiteout" {
			t.Fatalf("remote overlay = %+v, want both whiteouts", ov)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(src.txt) = %v, want ErrNotFound", err)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(dst.txt) = %v, want ErrNotFound", err)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("delayed_post_aborted_and_fenced_old_dst_handle_writes_safely", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-abort-fence-a"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		renameInFlight := make(chan struct{})
		releaseDelayed := make(chan struct{})
		delayedDone := make(chan int, 1)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				body, _ := io.ReadAll(r.Body)
				close(renameInFlight)
				<-r.Context().Done()
				go func(reqURL string, raw []byte) {
					<-releaseDelayed
					rec := httptest.NewRecorder()
					delayedReq := httptest.NewRequest(http.MethodPost, reqURL, bytes.NewReader(raw))
					delayedReq.Header.Set("Content-Type", "application/json")
					mock.ServeHTTP(rec, delayedReq)
					delayedDone <- rec.Code
				}(r.URL.String(), body)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}
		hDst, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}

		callCtx, cancelCall := context.WithCancel(ctx)
		renameErrCh := make(chan error, 1)
		go func() {
			renameErrCh <- g.Rename(callCtx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
		}()
		<-renameInFlight
		cancelCall()
		if err := <-renameErrCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Rename after cancel = %v, want context.Canceled", err)
		}
		if mock.renameAbortCalls.Load() != 1 {
			t.Fatalf("renameAbortCalls = %d, want 1", mock.renameAbortCalls.Load())
		}

		// Drain succeeds immediately because abort already established terminal "aborted" + server fence.
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after terminal abort: %v", err)
		}

		// Release delayed POST -> server MUST reject it with 409 Conflict!
		close(releaseDelayed)
		if code := <-delayedDone; code != http.StatusConflict {
			t.Fatalf("delayed POST after abort fence HTTP status = %d, want 409 Conflict", code)
		}

		// Writing and Fsyncing the already-open old dst handle writes DST_NEW while src stays SRC!
		if _, err := hDst.WriteAt(ctx, 0, []byte("DST_NEW")); err != nil {
			t.Fatalf("hDst.WriteAt: %v", err)
		}
		if err := hDst.Fsync(ctx, false); err != nil {
			t.Fatalf("hDst.Fsync: %v", err)
		}
		if err := hDst.Release(ctx); err != nil {
			t.Fatalf("hDst.Release: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "SRC" {
			t.Fatalf("remote src.txt = %+v, want intact SRC", ov["src.txt"])
		}
		if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "DST_NEW" {
			t.Fatalf("remote dst.txt = %+v, want DST_NEW", ov["dst.txt"])
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("delayed_post_abort_503_keeps_pending_rename_and_blocks_old_dst_until_committed", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-abort-fence-b"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		renameInFlight := make(chan struct{})
		releaseDelayed := make(chan struct{})
		delayedDone := make(chan int, 1)
		var abortDown atomic.Bool
		abortDown.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				body, _ := io.ReadAll(r.Body)
				close(renameInFlight)
				<-r.Context().Done()
				go func(reqURL string, raw []byte) {
					<-releaseDelayed
					rec := httptest.NewRecorder()
					delayedReq := httptest.NewRequest(http.MethodPost, reqURL, bytes.NewReader(raw))
					delayedReq.Header.Set("Content-Type", "application/json")
					mock.ServeHTTP(rec, delayedReq)
					delayedDone <- rec.Code
				}(r.URL.String(), body)
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && abortDown.Load() {
				http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}
		hDst, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}

		callCtx, cancelCall := context.WithCancel(ctx)
		renameErrCh := make(chan error, 1)
		go func() {
			renameErrCh <- g.Rename(callCtx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
		}()
		<-renameInFlight
		cancelCall()
		if err := <-renameErrCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Rename after cancel = %v, want context.Canceled", err)
		}

		// While abort is 503 and delayed POST has NOT landed yet:
		// 1) Drain MUST fail closed keeping pendingRename!
		if err := g.Drain(ctx); err == nil {
			t.Fatal("expected Drain to fail closed while abort is 503")
		}
		// 2) Writing + Fsyncing old dst handle MUST fail closed without uploading DST_NEW!
		if _, err := hDst.WriteAt(ctx, 0, []byte("DST_NEW")); err != nil {
			t.Fatalf("hDst.WriteAt: %v", err)
		}
		if err := hDst.Fsync(ctx, false); err == nil {
			t.Fatal("expected hDst.Fsync to fail closed while abort is 503")
		}
		g.pendingMu.Lock()
		prCount := len(g.pendingRenames)
		g.pendingMu.Unlock()
		if prCount != 1 {
			t.Fatalf("pendingRenames while abort 503 = %d, want 1", prCount)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls while abort 503 = %d, want 0", mock.putCalls.Load())
		}

		// Now release delayed POST -> commits -/SRC at the server!
		close(releaseDelayed)
		if code := <-delayedDone; code != http.StatusOK {
			t.Fatalf("delayed POST HTTP status = %d, want 200", code)
		}

		// Abort recovers -> hDst.Fsync reconciles, sees outcome="committed",
		// marks hDst unlinked, and MUST NOT overwrite moved SRC bytes!
		abortDown.Store(false)
		if err := hDst.Fsync(ctx, false); err != nil {
			t.Fatalf("hDst.Fsync after abort recovery: %v", err)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after abort recovery: %v", err)
		}
		if err := hDst.Release(ctx); err != nil {
			t.Fatalf("hDst.Release: %v", err)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls = %d, want 0 (unlinked old dst handle must never upload)", mock.putCalls.Load())
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "whiteout" || ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote overlay = %+v, want -/SRC", ov)
		}
		if _, err := g.Lookup(ctx, repoAttr.Ino, "src.txt"); !errors.Is(err, inofs.ErrNotFound) {
			t.Fatalf("Lookup(src.txt) = %v, want ErrNotFound", err)
		}
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || dstAfter.Ino != srcAttr.Ino || string(readAllAt(t, g, dstAfter.Ino)) != "SRC" {
			t.Fatalf("local dst.txt = (%+v, %v), want Ino=%d SRC", dstAfter, err, srcAttr.Ino)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("clean_tree_source_delayed_post_aborted_inserts_fence_and_rejects_with_409", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		localRoot := t.TempDir()
		const wsID = "ws-rn-clean-tree-fence"
		const headSHA = "1111111111111111111111111111111111111111"
		const blobSHA = "2222222222222222222222222222222222222222"
		mock.addWorkspace(client.GitWorkspace{
			WorkspaceID: wsID,
			RootPath:    "/repo",
			HeadCommit:  headSHA,
		})
		mock.setTree(wsID, headSHA, []client.GitTreeNode{
			{Path: "clean.txt", Kind: "file", Mode: "100644", ObjectSHA: blobSHA, SizeBytes: 9},
		})
		if err := gitcache.WriteBlob(ctx, localRoot, wsID, headSHA, blobSHA, []byte("CLEAN-SRC")); err != nil {
			t.Fatalf("WriteBlob: %v", err)
		}
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		renameInFlight := make(chan struct{})
		releaseDelayed := make(chan struct{})
		delayedDone := make(chan int, 1)
		var capturedRenameReq client.GitOverlayRenameRequest
		var capturedAbortReq client.GitOverlayRenameAbortRequest

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				body, _ := io.ReadAll(r.Body)
				_ = json.Unmarshal(body, &capturedRenameReq)
				close(renameInFlight)
				<-r.Context().Done()
				go func(reqURL string, raw []byte) {
					<-releaseDelayed
					rec := httptest.NewRecorder()
					delayedReq := httptest.NewRequest(http.MethodPost, reqURL, bytes.NewReader(raw))
					delayedReq.Header.Set("Content-Type", "application/json")
					mock.ServeHTTP(rec, delayedReq)
					delayedDone <- rec.Code
				}(r.URL.String(), body)
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") {
				body, _ := io.ReadAll(r.Body)
				_ = json.Unmarshal(body, &capturedAbortReq)
				r.Body = io.NopCloser(bytes.NewReader(body))
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{
			Client:     client.New(srv.URL, ""),
			LocalRoot:  localRoot,
			SyncPolicy: "close-sync",
			Budget:     budget,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		callCtx, cancelCall := context.WithCancel(ctx)
		renameErrCh := make(chan error, 1)
		go func() {
			renameErrCh <- g.Rename(callCtx, repoAttr.Ino, "clean.txt", repoAttr.Ino, "dst.txt", 0)
		}()
		<-renameInFlight
		cancelCall()
		if err := <-renameErrCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("Rename after cancel = %v, want context.Canceled", err)
		}

		if capturedRenameReq.ExpectedSrc == nil || capturedRenameReq.ExpectedSrc.Exists {
			t.Fatalf("ExpectedSrc = %+v, want Exists=false for clean-tree source", capturedRenameReq.ExpectedSrc)
		}
		if capturedAbortReq.SrcFenceEntry == nil || string(capturedAbortReq.SrcFenceEntry.Content) != "CLEAN-SRC" {
			t.Fatalf("SrcFenceEntry = %+v, want CLEAN-SRC", capturedAbortReq.SrcFenceEntry)
		}

		// Delayed POST carrying expected_src.exists=false MUST be rejected with 409!
		close(releaseDelayed)
		if code := <-delayedDone; code != http.StatusConflict {
			t.Fatalf("delayed clean-tree POST HTTP status = %d, want 409 Conflict", code)
		}
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["clean.txt"].Op != "upsert" || string(ov["clean.txt"].Content) != "CLEAN-SRC" {
			t.Fatalf("remote clean.txt fence entry = %+v, want CLEAN-SRC", ov["clean.txt"])
		}
		if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "OLD" {
			t.Fatalf("remote dst.txt = %+v, want OLD", ov["dst.txt"])
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("retained_destination_writeback_on_non_committing_503", func(t *testing.T) {
		for _, abortDownDuringRename := range []bool{false, true} {
			name := "abort_ok_during_rename"
			if abortDownDuringRename {
				name = "abort_503_during_rename_recovers_at_drain"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				mock := newMock()
				const wsID = "ws-rn-retain-pc-dst"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
				})

				var failPut atomic.Bool
				var abortDown atomic.Bool
				failPut.Store(true)
				abortDown.Store(abortDownDuringRename)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
						http.Error(w, "put unavailable", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						http.Error(w, "rename non-committing 503", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && abortDown.Load() {
						http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
						return
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}

				// Write DIR to dst, Flush + Release -> initial async PUT fails with 503,
				// leaving pc_dst as the only retry record for DIR.
				h, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				if err != nil {
					t.Fatalf("Open(dst.txt): %v", err)
				}
				if _, err := h.WriteAt(ctx, 0, []byte("DIR")); err != nil {
					t.Fatalf("WriteAt: %v", err)
				}
				if err := h.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				if err := h.Release(ctx); err != nil {
					t.Fatalf("Release: %v", err)
				}
				g.pendingWG.Wait()

				// Rename(src, dst) hits non-committing 503.
				if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
					t.Fatal("expected Rename to fail on 503")
				}

				failPut.Store(false)
				if abortDownDuringRename {
					// While abort is still 503, Drain MUST fail closed and keep pc_dst fenced (not uploaded yet).
					if err := g.Drain(ctx); err == nil {
						t.Fatal("expected Drain to fail while abort is still 503")
					}
					if mock.putCalls.Load() != 0 {
						t.Fatalf("putCalls while abort 503 = %d, want 0 (pc_dst must stay fenced)", mock.putCalls.Load())
					}
					// Recover abort -> Drain resolves rename as "aborted" and uploads retained pc_dst(DIR)!
					abortDown.Store(false)
				}

				if err := g.Drain(ctx); err != nil {
					t.Fatalf("Drain after recovery: %v", err)
				}
				ov := mock.overlaySnapshot(wsID)
				if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "SRC" {
					t.Fatalf("remote src.txt = %+v, want SRC", ov["src.txt"])
				}
				if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "DIR" {
					t.Fatalf("remote dst.txt = %+v, want DIR (retained writeback must not be discarded)", ov["dst.txt"])
				}
				srcAfter, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
				if err != nil || string(readAllAt(t, g, srcAfter.Ino)) != "SRC" {
					t.Fatalf("local src.txt = (%+v, %v), want SRC", srcAfter, err)
				}
				dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "DIR" {
					t.Fatalf("local dst.txt = (%+v, %v), want DIR", dstAfter, err)
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})

	t.Run("src_recreated_after_committed_rename_still_proves_committed_via_dst_marker", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-dst-marker-committed"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		var failPut atomic.Bool
		var abortDown atomic.Bool
		failPut.Store(true)
		abortDown.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
				http.Error(w, "put unavailable", http.StatusServiceUnavailable)
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				rec := httptest.NewRecorder()
				mock.ServeHTTP(rec, r)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"src_entry":`))
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && abortDown.Load() {
				http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = g.Stop(ctx) }()

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Keep hDst open while creating retained failed pc_dst(DIR).
		hDst, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}
		if _, err := hDst.WriteAt(ctx, 0, []byte("DIR")); err != nil {
			t.Fatalf("hDst.WriteAt(DIR): %v", err)
		}
		if err := hDst.Flush(ctx); err != nil {
			t.Fatalf("hDst.Flush: %v", err)
		}
		g.pendingWG.Wait()

		// Rename commits src(SRC)->dst on server, response lost, abort down.
		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
			t.Fatal("expected Rename to return error when response lost and abort 503")
		}

		// Another client recreates src=NEWSRC, erasing src's whiteout rename-op: marker!
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
		})

		// Network recovers -> Drain calls Abort, server proves "committed" via
		// dst's rename-dst-op: marker, supersedes pc_dst(DIR), and unlinks hDst.
		failPut.Store(false)
		abortDown.Store(false)
		if err := g.Drain(ctx); err != nil {
			t.Fatalf("Drain after recovery: %v", err)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls after committed Drain = %d, want 0 (pc_dst(DIR) must be superseded)", mock.putCalls.Load())
		}

		// Stale open handle hDst MUST be unlinked and never overwrite remote dst!
		if _, err := hDst.WriteAt(ctx, 0, []byte("STALE_HDST")); err != nil {
			t.Fatalf("hDst.WriteAt(STALE_HDST): %v", err)
		}
		if err := hDst.Fsync(ctx, false); err != nil {
			t.Fatalf("hDst.Fsync: %v", err)
		}
		if err := hDst.Release(ctx); err != nil {
			t.Fatalf("hDst.Release: %v", err)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls after hDst write/fsync/release = %d, want 0", mock.putCalls.Load())
		}

		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "NEWSRC" {
			t.Fatalf("remote src.txt = %+v, want NEWSRC", ov["src.txt"])
		}
		if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "SRC" {
			t.Fatalf("remote dst.txt = %+v, want SRC", ov["dst.txt"])
		}

		// Local POSIX view: src is brand-new inode with NEWSRC; dst is moved srcAttr.Ino with SRC.
		srcAfter, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt) after Drain: %v", err)
		}
		if srcAfter.Ino == srcAttr.Ino {
			t.Fatalf("Lookup(src.txt) reused old moved inode %d; want fresh inode for NEWSRC", srcAfter.Ino)
		}
		if got := string(readAllAt(t, g, srcAfter.Ino)); got != "NEWSRC" {
			t.Fatalf("local src.txt = %q, want NEWSRC", got)
		}
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt) after Drain: %v", err)
		}
		if dstAfter.Ino != srcAttr.Ino {
			t.Fatalf("Lookup(dst.txt) Ino = %d, want moved srcAttr.Ino %d", dstAfter.Ino, srcAttr.Ino)
		}
		if got := string(readAllAt(t, g, dstAfter.Ino)); got != "SRC" {
			t.Fatalf("local dst.txt = %q, want SRC", got)
		}
		assertNoSharedBufs(t, g, budget)
	})

	t.Run("double_overwritten_indeterminate_preserves_pc_dst_and_fails_closed", func(t *testing.T) {
		for _, immediate := range []bool{false, true} {
			name := "deferred_drain"
			if immediate {
				name = "immediate_during_rename"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				mock := newMock()
				const wsID = "ws-rn-indeterminate"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
				})

				var failPut atomic.Bool
				var abortDown atomic.Bool
				failPut.Store(true)
				abortDown.Store(!immediate)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
						http.Error(w, "put unavailable", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						rec := httptest.NewRecorder()
						mock.ServeHTTP(rec, r)
						if immediate {
							// Overwrite BOTH src and dst before immediate Abort runs.
							mock.setOverlay(wsID, client.GitOverlayEntry{
								Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
							})
							mock.setOverlay(wsID, client.GitOverlayEntry{
								Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWDST"),
							})
						}
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte(`{"src_entry":`))
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && abortDown.Load() {
						http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
						return
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}

				// Keep hDst open while creating retained failed pc_dst(DIR).
				hDst, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				if err != nil {
					t.Fatalf("Open(dst.txt): %v", err)
				}
				if _, err := hDst.WriteAt(ctx, 0, []byte("DIR")); err != nil {
					t.Fatalf("hDst.WriteAt(DIR): %v", err)
				}
				if err := hDst.Flush(ctx); err != nil {
					t.Fatalf("hDst.Flush: %v", err)
				}
				g.pendingWG.Wait()

				renameErr := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
				if renameErr == nil {
					t.Fatal("expected Rename to fail on truncated response + indeterminate/503 abort")
				}
				if immediate && !errors.Is(renameErr, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("immediate Rename err = %v, want ErrRenameOutcomeIndeterminate", renameErr)
				}

				if !immediate {
					// Overwrite BOTH src and dst on server, erasing both markers!
					mock.setOverlay(wsID, client.GitOverlayEntry{
						Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
					})
					mock.setOverlay(wsID, client.GitOverlayEntry{
						Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWDST"),
					})
				}

				failPut.Store(false)
				abortDown.Store(false)
				if err := g.Drain(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("Drain after indeterminate = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				abortCallsAfterFirstDrain := mock.renameAbortCalls.Load()
				if err := g.Drain(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("second Drain after indeterminate = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if mock.renameAbortCalls.Load() != abortCallsAfterFirstDrain {
					t.Fatalf("second Drain issued extra abort RPC: got %d, want %d", mock.renameAbortCalls.Load(), abortCallsAfterFirstDrain)
				}
				if mock.putCalls.Load() != 0 {
					t.Fatalf("putCalls after indeterminate Drain = %d, want 0", mock.putCalls.Load())
				}
				if !g.hasPendingCommit(wsID, "dst.txt") {
					t.Fatal("expected pc_dst(DIR) to remain retained after indeterminate outcome")
				}

				// Local dst bytes MUST remain intact and recoverable via ReadAt, O_RDONLY Open, and hDst.
				dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "DIR" {
					t.Fatalf("local dst.txt = (%+v, %v), want DIR preserved locally", dstAfter, err)
				}
				hRO, err := g.Open(ctx, dstAfter.Ino, uint32(os.O_RDONLY))
				if err != nil {
					t.Fatalf("Open(dst.txt, O_RDONLY) for recovery: %v", err)
				}
				if got := readHandleAll(t, hRO); got != "DIR" {
					t.Fatalf("hRO.ReadAt = %q, want DIR", got)
				}
				if err := hRO.Release(ctx); err != nil {
					t.Fatalf("hRO.Release: %v", err)
				}
				if got := readHandleAll(t, hDst); got != "DIR" {
					t.Fatalf("hDst.ReadAt = %q, want DIR", got)
				}

				// Fsync, Flush, Release on hDst and Stop MUST all fail closed without overwriting remote dst!
				if err := hDst.Fsync(ctx, false); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("hDst.Fsync = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if _, err := hDst.WriteAt(ctx, 0, []byte("DIR2")); err != nil {
					t.Fatalf("hDst.WriteAt(DIR2): %v", err)
				}
				if err := hDst.Flush(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("hDst.Flush = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if err := hDst.Fsync(ctx, false); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("hDst.Fsync(dirty) = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if err := hDst.Release(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("hDst.Release = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if got := string(readAllAt(t, g, dstAfter.Ino)); got != "DIR2" {
					t.Fatalf("local ReadAt(dst) after failed Release = %q, want DIR2 preserved locally", got)
				}
				if err := g.Stop(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("Stop = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if mock.putCalls.Load() != 0 {
					t.Fatalf("putCalls after Fsync/Flush/Release/Stop = %d, want 0", mock.putCalls.Load())
				}

				ov := mock.overlaySnapshot(wsID)
				if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "NEWSRC" {
					t.Fatalf("remote src.txt = %+v, want NEWSRC", ov["src.txt"])
				}
				if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "NEWDST" {
					t.Fatalf("remote dst.txt = %+v, want NEWDST untouched", ov["dst.txt"])
				}
			})
		}
	})

	t.Run("noncommitting_503_source_only_changed_preserves_and_uploads_pc_dst_via_expected_dst", func(t *testing.T) {
		for _, immediate := range []bool{false, true} {
			name := "deferred_drain"
			if immediate {
				name = "immediate_during_rename"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				mock := newMock()
				const wsID = "ws-rn-src-only-exp-dst"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
				})

				var (
					failPut          atomic.Bool
					abortDown        atomic.Bool
					abortMu          sync.Mutex
					capturedAbortReq client.GitOverlayRenameAbortRequest
				)
				failPut.Store(true)
				abortDown.Store(!immediate)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
						http.Error(w, "put unavailable", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						if immediate {
							// Non-committing 503 while another client modifies ONLY src=NEWSRC (dst stays OLD@T0).
							mock.setOverlay(wsID, client.GitOverlayEntry{
								Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
							})
						}
						http.Error(w, "rename non-committing 503", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") {
						if abortDown.Load() {
							http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
							return
						}
						body, _ := io.ReadAll(r.Body)
						abortMu.Lock()
						_ = json.Unmarshal(body, &capturedAbortReq)
						abortMu.Unlock()
						r.Body = io.NopCloser(bytes.NewReader(body))
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}

				// Create retained failed pc_dst(DIR); remote dst remains OLD@T0 while remoteUncertain[dst]=true.
				h, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				if err != nil {
					t.Fatalf("Open(dst.txt): %v", err)
				}
				if _, err := h.WriteAt(ctx, 0, []byte("DIR")); err != nil {
					t.Fatalf("WriteAt: %v", err)
				}
				if err := h.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				if err := h.Release(ctx); err != nil {
					t.Fatalf("Release: %v", err)
				}
				g.pendingWG.Wait()

				if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
					t.Fatal("expected Rename to fail on non-committing 503")
				}

				if !immediate {
					// Another client updates ONLY src=NEWSRC; remote dst stays OLD@T0.
					mock.setOverlay(wsID, client.GitOverlayEntry{
						Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
					})
				}

				// Recover PUT + Abort -> expected_dst=OLD@T0 proves "aborted" -> Drain uploads DIR!
				failPut.Store(false)
				abortDown.Store(false)
				if err := g.Drain(ctx); err != nil {
					t.Fatalf("Drain after source-only change recovery: %v", err)
				}

				abortMu.Lock()
				gotExpDst := capturedAbortReq.ExpectedDst
				abortMu.Unlock()
				if gotExpDst == nil || !gotExpDst.Exists || gotExpDst.UpdatedAt == "" {
					t.Fatalf("Abort ExpectedDst = %+v, want Exists=true with non-empty UpdatedAt", gotExpDst)
				}

				ov := mock.overlaySnapshot(wsID)
				if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "NEWSRC" {
					t.Fatalf("remote src.txt = %+v, want NEWSRC", ov["src.txt"])
				}
				if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "DIR" {
					t.Fatalf("remote dst.txt = %+v, want DIR", ov["dst.txt"])
				}
				dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "DIR" {
					t.Fatalf("local dst.txt = (%+v, %v), want DIR", dstAfter, err)
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})

	t.Run("noncommitting_503_source_only_changed_without_expected_dst_preserves_pc_dst_and_fails_closed_on_indeterminate", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-src-only-indet"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		var failPut atomic.Bool
		var abortDown atomic.Bool
		failPut.Store(true)
		abortDown.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
				http.Error(w, "put unavailable", http.StatusServiceUnavailable)
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				http.Error(w, "rename non-committing 503", http.StatusServiceUnavailable)
				return
			}
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") {
				if abortDown.Load() {
					http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
					return
				}
				// Strip expected_dst to exercise a server/scenario returning "indeterminate"
				// even though only src changed on a non-committing rename.
				var raw map[string]any
				if err := json.NewDecoder(r.Body).Decode(&raw); err == nil {
					delete(raw, "expected_dst")
					stripped, _ := json.Marshal(raw)
					r.Body = io.NopCloser(bytes.NewReader(stripped))
				}
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Keep hDst open while creating retained failed pc_dst(DIR).
		hDst, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}
		if _, err := hDst.WriteAt(ctx, 0, []byte("DIR")); err != nil {
			t.Fatalf("hDst.WriteAt(DIR): %v", err)
		}
		if err := hDst.Flush(ctx); err != nil {
			t.Fatalf("hDst.Flush: %v", err)
		}
		g.pendingWG.Wait()

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
			t.Fatal("expected Rename to fail on non-committing 503")
		}

		// Another client updates src=NEWSRC; remote dst stays OLD.
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
		})

		failPut.Store(false)
		abortDown.Store(false)
		if err := g.Drain(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("Drain on indeterminate = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if !g.hasPendingCommit(wsID, "dst.txt") {
			t.Fatal("expected pc_dst(DIR) to remain retained")
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls after indeterminate Drain = %d, want 0", mock.putCalls.Load())
		}

		// Unsynced "DIR" bytes remain locally readable and recoverable!
		dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "DIR" {
			t.Fatalf("local ReadAt(dst) = (%+v, %v), want DIR", dstAfter, err)
		}
		if got := readHandleAll(t, hDst); got != "DIR" {
			t.Fatalf("hDst.ReadAt = %q, want DIR", got)
		}

		// hDst.Fsync and Stop MUST fail closed with ErrRenameOutcomeIndeterminate and never overwrite remote dst!
		if err := hDst.Fsync(ctx, false); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("hDst.Fsync = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if err := hDst.Release(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("hDst.Release = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if err := g.Stop(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("Stop = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls after Fsync/Release/Stop = %d, want 0", mock.putCalls.Load())
		}
		if !g.hasPendingCommit(wsID, "dst.txt") {
			t.Fatal("expected pc_dst(DIR) to remain retained after Stop")
		}
		if got := string(readAllAt(t, g, dstAfter.Ino)); got != "DIR" {
			t.Fatalf("local ReadAt(dst) after Stop = %q, want DIR", got)
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "NEWSRC" {
			t.Fatalf("remote src.txt = %+v, want NEWSRC", ov["src.txt"])
		}
		if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "OLD" {
			t.Fatalf("remote dst.txt = %+v, want OLD untouched", ov["dst.txt"])
		}
	})

	t.Run("indeterminate_without_unsynced_dest_data_cleans_up_and_refreshes", func(t *testing.T) {
		for _, immediate := range []bool{false, true} {
			name := "deferred_drain"
			if immediate {
				name = "immediate_during_rename"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				mock := newMock()
				const wsID = "ws-rn-indet-clean"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
				})

				var abortDown atomic.Bool
				abortDown.Store(!immediate)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						rec := httptest.NewRecorder()
						mock.ServeHTTP(rec, r)
						if immediate {
							mock.setOverlay(wsID, client.GitOverlayEntry{
								Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
							})
							mock.setOverlay(wsID, client.GitOverlayEntry{
								Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWDST"),
							})
						}
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte(`{"src_entry":`))
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && abortDown.Load() {
						http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
						return
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "writeback", Budget: budget})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}

				// Open clean hDst (no writes, no pc_dst).
				hDst, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR))
				if err != nil {
					t.Fatalf("Open(dst.txt): %v", err)
				}

				if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
					t.Fatal("expected Rename to fail on truncated response")
				}

				if !immediate {
					mock.setOverlay(wsID, client.GitOverlayEntry{
						Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
					})
					mock.setOverlay(wsID, client.GitOverlayEntry{
						Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWDST"),
					})
				}

				abortDown.Store(false)
				if err := g.Drain(ctx); err != nil {
					t.Fatalf("Drain without unsynced dest data: %v", err)
				}
				g.pendingMu.Lock()
				prCount := len(g.pendingRenames)
				g.pendingMu.Unlock()
				if prCount != 0 {
					t.Fatalf("pendingRenames = %d, want 0", prCount)
				}

				// Clean hDst was unlinked: reads its pre-indeterminate snapshot "OLD" and never uploads!
				if got := readHandleAll(t, hDst); got != "OLD" {
					t.Fatalf("unlinked hDst.ReadAt = %q, want OLD", got)
				}
				if _, err := hDst.WriteAt(ctx, 0, []byte("STALE_HDST")); err != nil {
					t.Fatalf("hDst.WriteAt(STALE_HDST): %v", err)
				}
				if err := hDst.Fsync(ctx, false); err != nil {
					t.Fatalf("hDst.Fsync: %v", err)
				}
				if err := hDst.Release(ctx); err != nil {
					t.Fatalf("hDst.Release: %v", err)
				}
				if mock.putCalls.Load() != 0 {
					t.Fatalf("putCalls = %d, want 0", mock.putCalls.Load())
				}

				srcAfter, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
				if err != nil || string(readAllAt(t, g, srcAfter.Ino)) != "NEWSRC" {
					t.Fatalf("local src.txt = (%+v, %v), want NEWSRC", srcAfter, err)
				}
				dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "NEWDST" {
					t.Fatalf("local dst.txt = (%+v, %v), want NEWDST", dstAfter, err)
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})

	t.Run("indeterminate_with_dirty_handle_only_preserves_local_data_and_fails_closed", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-indet-dirty-only"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				rec := httptest.NewRecorder()
				mock.ServeHTTP(rec, r)
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWDST"),
				})
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"src_entry":`))
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
		if err != nil {
			t.Fatalf("Lookup(dst.txt): %v", err)
		}

		// Dirty open hDst with NO pendingCommit (close-sync, not flushed yet).
		hDst, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
		if err != nil {
			t.Fatalf("Open(dst.txt): %v", err)
		}
		if _, err := hDst.WriteAt(ctx, 0, []byte("DIRTY_ONLY")); err != nil {
			t.Fatalf("hDst.WriteAt: %v", err)
		}

		if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("Rename = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if err := g.Drain(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("Drain = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if err := hDst.Fsync(ctx, false); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("hDst.Fsync = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if got := readHandleAll(t, hDst); got != "DIRTY_ONLY" {
			t.Fatalf("hDst.ReadAt = %q, want DIRTY_ONLY", got)
		}
		if got := string(readAllAt(t, g, dstAttr.Ino)); got != "DIRTY_ONLY" {
			t.Fatalf("ReadAt(dst) = %q, want DIRTY_ONLY", got)
		}
		if err := hDst.Release(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("hDst.Release = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if err := g.Stop(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("Stop = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls = %d, want 0", mock.putCalls.Load())
		}
		ov := mock.overlaySnapshot(wsID)
		if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "NEWDST" {
			t.Fatalf("remote dst.txt = %+v, want NEWDST untouched", ov["dst.txt"])
		}
	})

	t.Run("indeterminate_with_dirty_source_handle_preserves_local_data_and_fails_closed", func(t *testing.T) {
		for _, syncPolicy := range []string{"close-sync", "writeback"} {
			t.Run(syncPolicy, func(t *testing.T) {
				ctx := context.Background()
				mock := newMock()
				const wsID = "ws-rn-indet-dirty-src"
				mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
				})

				var abortDown atomic.Bool
				abortDown.Store(true)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						http.Error(w, "rename unavailable", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") && abortDown.Load() {
						http.Error(w, "abort unavailable", http.StatusServiceUnavailable)
						return
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: syncPolicy, Budget: budget})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
				if err != nil {
					t.Fatalf("Lookup(src.txt): %v", err)
				}

				// Open src O_RDWR before Rename.
				hSrc, err := g.Open(ctx, srcAttr.Ino, uint32(os.O_RDWR))
				if err != nil {
					t.Fatalf("Open(src.txt): %v", err)
				}

				// Non-committing 503 on Rename while abort is down leaves pending rename.
				if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
					t.Fatal("expected Rename to fail on 503")
				}

				// Another client updates BOTH src and dst so neither expected precondition matches.
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWDST"),
				})

				// Write LOCAL through already-open hSrc while rename is pending (dst has NO dirty data).
				if _, err := hSrc.WriteAt(ctx, 0, []byte("LOCAL")); err != nil {
					t.Fatalf("hSrc.WriteAt(LOCAL): %v", err)
				}

				// Restore abort: Abort returns indeterminate; MUST preserve dirty src buffer and fail closed!
				abortDown.Store(false)
				if err := hSrc.Fsync(ctx, false); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("hSrc.Fsync = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if err := hSrc.Flush(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("hSrc.Flush = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if err := g.Drain(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("Drain = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if err := g.Fsync(ctx, srcAttr.Ino, false); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("g.Fsync(src) = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if _, err := g.Open(ctx, srcAttr.Ino, uint32(os.O_RDWR)); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("Open(src, O_RDWR) = %v, want ErrRenameOutcomeIndeterminate", err)
				}

				// LOCAL bytes remain readable via hSrc, inode ReadAt, and read-only Open!
				if got := readHandleAll(t, hSrc); got != "LOCAL" {
					t.Fatalf("hSrc.ReadAt = %q, want LOCAL", got)
				}
				if got := string(readAllAt(t, g, srcAttr.Ino)); got != "LOCAL" {
					t.Fatalf("ReadAt(src) = %q, want LOCAL", got)
				}
				hRO, err := g.Open(ctx, srcAttr.Ino, uint32(os.O_RDONLY))
				if err != nil {
					t.Fatalf("Open(src, O_RDONLY): %v", err)
				}
				if got := readHandleAll(t, hRO); got != "LOCAL" {
					t.Fatalf("hRO.ReadAt = %q, want LOCAL", got)
				}
				if err := hRO.Release(ctx); err != nil {
					t.Fatalf("hRO.Release: %v", err)
				}

				// hSrc.Release and Stop MUST fail closed and retain LOCAL in g.inodeBufs.
				if err := hSrc.Release(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("hSrc.Release = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				srcAfterRelease, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
				if err != nil || string(readAllAt(t, g, srcAfterRelease.Ino)) != "LOCAL" {
					t.Fatalf("after Release local src = (%+v, %v), want LOCAL", srcAfterRelease, err)
				}
				hRO2, err := g.Open(ctx, srcAfterRelease.Ino, uint32(os.O_RDONLY))
				if err != nil {
					t.Fatalf("Open(src, O_RDONLY) after Release: %v", err)
				}
				if got := readHandleAll(t, hRO2); got != "LOCAL" {
					t.Fatalf("hRO2.ReadAt after Release = %q, want LOCAL", got)
				}
				if err := hRO2.Release(ctx); err != nil {
					t.Fatalf("hRO2.Release: %v", err)
				}
				if err := g.Stop(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
					t.Fatalf("Stop = %v, want ErrRenameOutcomeIndeterminate", err)
				}
				if mock.putCalls.Load() != 0 {
					t.Fatalf("putCalls = %d, want 0", mock.putCalls.Load())
				}
				ov := mock.overlaySnapshot(wsID)
				if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "NEWSRC" {
					t.Fatalf("remote src.txt = %+v, want NEWSRC untouched", ov["src.txt"])
				}
				if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "NEWDST" {
					t.Fatalf("remote dst.txt = %+v, want NEWDST untouched", ov["dst.txt"])
				}
			})
		}
	})

	t.Run("indeterminate_with_concurrent_source_write_during_rename_preserves_local_data", func(t *testing.T) {
		ctx := context.Background()
		mock := newMock()
		const wsID = "ws-rn-indet-concurrent-src"
		mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
		})
		mock.setOverlay(wsID, client.GitOverlayEntry{
			Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
		})

		renameEntered := make(chan struct{})
		releaseRename := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
				close(renameEntered)
				<-releaseRename
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWSRC"),
				})
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("NEWDST"),
				})
				http.Error(w, "rename unavailable", http.StatusServiceUnavailable)
				return
			}
			mock.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)

		budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
		g, err := New(inofs.NewMemFS(), Config{Client: client.New(srv.URL, ""), SyncPolicy: "close-sync", Budget: budget})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := g.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
		if err != nil {
			t.Fatalf("Lookup(repo): %v", err)
		}
		srcAttr, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
		if err != nil {
			t.Fatalf("Lookup(src.txt): %v", err)
		}
		hSrc, err := g.Open(ctx, srcAttr.Ino, uint32(os.O_RDWR))
		if err != nil {
			t.Fatalf("Open(src.txt): %v", err)
		}

		renameDone := make(chan error, 1)
		go func() {
			renameDone <- g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0)
		}()

		<-renameEntered
		// Concurrent write to already-open hSrc lands while Rename HTTP is in flight.
		if _, err := hSrc.WriteAt(ctx, 0, []byte("LOCAL_INFLIGHT")); err != nil {
			t.Fatalf("hSrc.WriteAt(LOCAL_INFLIGHT): %v", err)
		}
		close(releaseRename)

		if err := <-renameDone; !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("Rename = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if err := hSrc.Fsync(ctx, false); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("hSrc.Fsync = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if got := readHandleAll(t, hSrc); got != "LOCAL_INFLIGHT" {
			t.Fatalf("hSrc.ReadAt = %q, want LOCAL_INFLIGHT", got)
		}
		if err := hSrc.Release(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("hSrc.Release = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if err := g.Stop(ctx); !errors.Is(err, ErrRenameOutcomeIndeterminate) {
			t.Fatalf("Stop = %v, want ErrRenameOutcomeIndeterminate", err)
		}
		if got := string(readAllAt(t, g, srcAttr.Ino)); got != "LOCAL_INFLIGHT" {
			t.Fatalf("ReadAt(src) after Stop = %q, want LOCAL_INFLIGHT", got)
		}
		if mock.putCalls.Load() != 0 {
			t.Fatalf("putCalls = %d, want 0", mock.putCalls.Load())
		}
	})

	t.Run("abort_lost_response_retry_preserves_pc_dst_dir", func(t *testing.T) {
		for _, cleanTreeSrc := range []bool{false, true} {
			name := "overlay_src"
			if cleanTreeSrc {
				name = "clean_tree_src"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				mock := newMock()
				const wsID = "ws-rn-abort-retry-dir"
				localRoot := ""
				if cleanTreeSrc {
					localRoot = t.TempDir()
					const headSHA = "1111111111111111111111111111111111111111"
					const blobSHA = "2222222222222222222222222222222222222222"
					mock.addWorkspace(client.GitWorkspace{
						WorkspaceID: wsID, RootPath: "/repo", HeadCommit: headSHA, Mode: "fast-blobless",
					})
					mock.setTree(wsID, headSHA, []client.GitTreeNode{
						{Path: "src.txt", Name: "src.txt", Kind: "file", Mode: "100644", ObjectSHA: blobSHA, SizeBytes: 3},
					})
					if err := gitcache.WriteBlob(ctx, localRoot, wsID, headSHA, blobSHA, []byte("SRC")); err != nil {
						t.Fatalf("WriteBlob: %v", err)
					}
				} else {
					mock.addWorkspace(client.GitWorkspace{WorkspaceID: wsID, RootPath: "/repo"})
					mock.setOverlay(wsID, client.GitOverlayEntry{
						Path: "src.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("SRC"),
					})
				}
				mock.setOverlay(wsID, client.GitOverlayEntry{
					Path: "dst.txt", Op: "upsert", Kind: "file", Mode: "100644", Content: []byte("OLD"),
				})

				var failPut atomic.Bool
				var abortAttempts atomic.Int64
				failPut.Store(true)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay") && failPut.Load() {
						http.Error(w, "put unavailable", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename") {
						http.Error(w, "rename non-committing 503", http.StatusServiceUnavailable)
						return
					}
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/overlay/rename/abort") {
						if abortAttempts.Add(1) == 1 {
							// Abort #1 commits fence + rename-abort-op: on server,
							// but truncates HTTP 200 response!
							rec := httptest.NewRecorder()
							mock.ServeHTTP(rec, r)
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(http.StatusOK)
							_, _ = w.Write([]byte(`{"outcome":"abor`))
							return
						}
					}
					mock.ServeHTTP(w, r)
				}))
				t.Cleanup(srv.Close)

				budget := membudget.New(16<<20, membudget.ModeEnforce, nil)
				g, err := New(inofs.NewMemFS(), Config{
					Client:     client.New(srv.URL, ""),
					LocalRoot:  localRoot,
					SyncPolicy: "writeback",
					Budget:     budget,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := g.Start(ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = g.Stop(ctx) }()

				repoAttr, err := g.Lookup(ctx, inofs.RootIno, "repo")
				if err != nil {
					t.Fatalf("Lookup(repo): %v", err)
				}
				dstAttr, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil {
					t.Fatalf("Lookup(dst.txt): %v", err)
				}

				// Create retained failed pc_dst(DIR).
				h, err := g.Open(ctx, dstAttr.Ino, uint32(os.O_RDWR|os.O_TRUNC))
				if err != nil {
					t.Fatalf("Open(dst.txt): %v", err)
				}
				if _, err := h.WriteAt(ctx, 0, []byte("DIR")); err != nil {
					t.Fatalf("WriteAt: %v", err)
				}
				if err := h.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				if err := h.Release(ctx); err != nil {
					t.Fatalf("Release: %v", err)
				}
				g.pendingWG.Wait()

				// Rename hits non-committing 503; Abort #1 succeeds on server
				// (stamping rename-abort-op:) but its response is truncated!
				if err := g.Rename(ctx, repoAttr.Ino, "src.txt", repoAttr.Ino, "dst.txt", 0); err == nil {
					t.Fatal("expected Rename to fail on 503")
				}

				// Drain retries Abort #2 -> server recognizes rename-abort-op:<opID>
				// -> returns "aborted" -> Drain uploads retained pc_dst(DIR)!
				failPut.Store(false)
				if err := g.Drain(ctx); err != nil {
					t.Fatalf("Drain after abort retry: %v", err)
				}
				if mock.renameAbortCalls.Load() != 2 {
					t.Fatalf("renameAbortCalls = %d, want 2", mock.renameAbortCalls.Load())
				}
				ov := mock.overlaySnapshot(wsID)
				if ov["src.txt"].Op != "upsert" || string(ov["src.txt"].Content) != "SRC" {
					t.Fatalf("remote src.txt = %+v, want SRC", ov["src.txt"])
				}
				if ov["dst.txt"].Op != "upsert" || string(ov["dst.txt"].Content) != "DIR" {
					t.Fatalf("remote dst.txt = %+v, want DIR", ov["dst.txt"])
				}
				srcAfter, err := g.Lookup(ctx, repoAttr.Ino, "src.txt")
				if err != nil || string(readAllAt(t, g, srcAfter.Ino)) != "SRC" {
					t.Fatalf("local src.txt = (%+v, %v), want SRC", srcAfter, err)
				}
				dstAfter, err := g.Lookup(ctx, repoAttr.Ino, "dst.txt")
				if err != nil || string(readAllAt(t, g, dstAfter.Ino)) != "DIR" {
					t.Fatalf("local dst.txt = (%+v, %v), want DIR", dstAfter, err)
				}
				assertNoSharedBufs(t, g, budget)
			})
		}
	})
}
