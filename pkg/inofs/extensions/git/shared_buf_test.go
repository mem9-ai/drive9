package git

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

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

func assertNoSharedBufs(t *testing.T, g *GitFS, budget *membudget.Budget) {
	t.Helper()
	g.bufMu.Lock()
	n := len(g.inodeBufs)
	g.bufMu.Unlock()
	if n != 0 {
		t.Fatalf("expected 0 live shared buffers after close, got %d", n)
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

	// Verify O_APPEND across two handles appends atomically to the shared buffer.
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
			t.Fatalf("hA append: %v", err)
		}
		if _, err := hB.WriteAt(ctx, 0, []byte(fmt.Sprintf("B%d", i))); err != nil {
			t.Fatalf("hB append: %v", err)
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
		t.Fatalf("overlay after dual O_APPEND = %q, want %q", got, wantAppend)
	}
	assertNoSharedBufs(t, g, budget)
}
