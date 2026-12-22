package writeback

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/cache"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func newStack(t *testing.T, policy Policy, b *testbackend.Backend) (*fs.Chain, *Writeback) {
	t.Helper()
	ts := httptest.NewServer(b)
	t.Cleanup(ts.Close)
	cl := client.New(ts.URL, "")
	wb, err := New(Options{Policy: policy, Client: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}
	return ch, wb
}

func open(t *testing.T, s *fs.Chain, path string) fs.Handle {
	t.Helper()
	res, err := s.Dispatch(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: path, Flags: uint32(syscall.O_CREAT | syscall.O_RDWR), Mode: 0o644})
	if err != nil {
		t.Fatal(err)
	}
	if res.Handle == nil {
		t.Fatal("no handle")
	}
	return res.Handle
}

func TestWriteSyncCommitsPerWrite(t *testing.T) {
	b := testbackend.NewBackend()
	s, _ := newStack(t, PolicyWriteSync, b)
	h := open(t, s, "/f")
	ctx := context.Background()

	if err := h.Write(ctx, 0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	// write-sync: durable the moment Write returns, no flush needed
	if n, ok := b.Node("/f"); !ok || string(n.Data) != "hello" {
		t.Fatalf("backend after write = %+v", n)
	}
	if err := h.Write(ctx, 5, []byte(" world")); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/f"); string(n.Data) != "hello world" {
		t.Fatalf("backend after second write = %q", n.Data)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/f"); string(n.Data) != "hello world" {
		t.Fatalf("backend after release = %q", n.Data)
	}
}

func TestCloseSyncBuffersUntilClose(t *testing.T) {
	b := testbackend.NewBackend()
	s, _ := newStack(t, PolicyCloseSync, b)
	h := open(t, s, "/f")
	ctx := context.Background()

	if err := h.Write(ctx, 0, []byte("buffered")); err != nil {
		t.Fatal(err)
	}
	if _, ok := b.Node("/f"); ok {
		t.Fatal("close-sync must not commit before close")
	}
	// read-your-writes through the buffer
	buf := make([]byte, 8)
	if n, err := h.Read(ctx, 0, buf); err != nil || string(buf[:n]) != "buffered" {
		t.Fatalf("read-your-writes = %d %q %v", n, buf[:n], err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, ok := b.Node("/f"); !ok || string(n.Data) != "buffered" {
		t.Fatalf("backend after release = %+v", n)
	}
}

func TestWriteBackPolicyCommitsByClose(t *testing.T) {
	// writeback degrades to close-sync until the async queue ports; the
	// durability boundary (visible after Release) must hold either way.
	b := testbackend.NewBackend()
	s, _ := newStack(t, PolicyWriteBack, b)
	h := open(t, s, "/f")
	ctx := context.Background()

	if err := h.Write(ctx, 0, []byte("wb")); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if n, ok := b.Node("/f"); !ok || string(n.Data) != "wb" {
		t.Fatalf("backend after flush = %+v", n)
	}
}

func TestCommitRetriesOnConflict(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("base"))
	b.ForceConflict("/f", 2) // two forced 409s, then success
	s, _ := newStack(t, PolicyWriteSync, b)
	h := open(t, s, "/f")

	if err := h.Write(context.Background(), 0, []byte("rewritten")); err != nil {
		t.Fatalf("conflict retry failed: %v", err)
	}
	if n, _ := b.Node("/f"); string(n.Data) != "rewritten" {
		t.Fatalf("backend = %q", n.Data)
	}
}

func TestReadCacheInvalidatedByCommit(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("old"))
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")

	bus := fs.NewEventBus()
	cacheExt, err := cache.New(cache.Options{Events: bus})
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteSync, Client: cl, Events: bus})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(cacheExt, wb, terminal)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// warm the read cache
	if res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRead, Path: "/f"}); err != nil || string(res.Data) != "old" {
		t.Fatalf("warm read = %q %v", res.Data, err)
	}
	gets := b.Requests()["GET /v1/fs/f"]

	// a write through writeback must invalidate the cached copy
	h := open(t, ch, "/f")
	if err := h.Write(ctx, 0, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRead, Path: "/f"}); err != nil || string(res.Data) != "new" {
		t.Fatalf("post-write read = %q %v", res.Data, err)
	}
	if got := b.Requests()["GET /v1/fs/f"]; got <= gets {
		t.Fatalf("stale cache served: GETs %d -> %d", gets, got)
	}
}

func TestUnlinkKeepsAnonymousHandleDiscardsAtRelease(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	h := open(t, ch, "/f")
	if err := h.Write(ctx, 0, []byte("anon")); err != nil {
		t.Fatal(err)
	}
	// unlink while open: the entry goes, the fd keeps serving
	if res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/f"}); err != nil {
		t.Fatalf("unlink: %v %v", res, err)
	}
	buf := make([]byte, 4)
	if n, err := h.Read(ctx, 0, buf); err != nil || string(buf[:n]) != "anon" {
		t.Fatalf("anonymous read = %d %q %v", n, buf[:n], err)
	}
	if err := h.Write(ctx, 4, []byte("!")); err != nil {
		t.Fatal(err)
	}
	// Release must NOT recreate the deleted remote pathname
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, ok := b.Node("/f"); ok && n.Data != nil {
		t.Fatalf("release resurrected unlinked path: %q", n.Data)
	}
}

// TestUnlinkThenRecreateStaysCommittable locks the per-handle unlink flag
// (v1 fh.Unlinked): unlinking a path must not doom a fresh writer on a
// re-created path, and the stale handle's Release must not clobber it.
func TestUnlinkThenRecreateStaysCommittable(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	stale := open(t, ch, "/re")
	if err := stale.Write(ctx, 0, []byte("stale")); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/re"}); err != nil {
		t.Fatal(err)
	}
	fresh := open(t, ch, "/re")
	if err := fresh.Write(ctx, 0, []byte("fresh")); err != nil {
		t.Fatal(err)
	}
	if err := fresh.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/re"); string(n.Data) != "fresh" {
		t.Fatalf("fresh writer discarded: %q", n.Data)
	}
	_ = stale.Release(ctx)
	if n, _ := b.Node("/re"); string(n.Data) != "fresh" {
		t.Fatalf("stale handle clobbered re-created path: %q", n.Data)
	}
}

// TestRenameRetargetsOpenWriter pins v1 rename-of-open-writer: buffered
// bytes commit at the new path and the old path stays gone.
func TestRenameRetargetsOpenWriter(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	h := open(t, ch, "/src")
	if err := h.Write(ctx, 0, []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/src", Path2: "/dst"}); err != nil {
		t.Fatal(err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, ok := b.Node("/src"); ok && n.Data != nil {
		t.Fatalf("old path resurrected: %q", n.Data)
	}
	if n, _ := b.Node("/dst"); string(n.Data) != "payload" {
		t.Fatalf("new path = %q", n.Data)
	}
}

func TestAppendOnExistingKeepsBase(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	seed := open(t, ch, "/log2")
	if err := seed.Write(ctx, 0, []byte("head")); err != nil {
		t.Fatal(err)
	}
	if err := seed.Release(ctx); err != nil {
		t.Fatal(err)
	}
	// bash `>>` passes O_CREAT|O_APPEND: the existing base must be
	// preserved and the append land at its tail (v1 IsNew is existence).
	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/log2", Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_APPEND), Mode: 0o644})
	if err != nil {
		t.Fatal(err)
	}
	h := res.Handle
	if err := h.Write(ctx, 0, []byte("-tail")); err != nil {
		t.Fatal(err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/log2"); string(n.Data) != "head-tail" {
		t.Fatalf("appended = %q", n.Data)
	}
}

// TestLazyCreateVisibleToLookupBeforeCommit pins the v1 pendingIndex
// overlay: a lazily created file must resolve (git chmods .git/config.lock
// by path after creating it) before its commit boundary.
func TestLazyCreateVisibleToLookupBeforeCommit(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	h := open(t, ch, "/lazy.lock")
	if err := h.Write(ctx, 0, []byte("config")); err != nil {
		t.Fatal(err)
	}
	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpLookup, Path: "/lazy.lock"})
	if err != nil {
		t.Fatalf("lookup before commit: %v", err)
	}
	if res.Attr == nil || res.Attr.Size != 6 {
		t.Fatalf("overlay attr = %+v", res.Attr)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/lazy.lock"); string(n.Data) != "config" {
		t.Fatalf("backend = %q", n.Data)
	}
}

// TestCreateNoWriteMaterializesEmptyFile pins git's filesystem probe
// (create `.git/ä`, never write, close, unlink): an O_CREAT claim with no
// writes must still land as an empty remote file at Release.
func TestCreateNoWriteMaterializesEmptyFile(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	h := open(t, ch, "/probe")
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	n, ok := b.Node("/probe")
	if !ok || len(n.Data) != 0 {
		t.Fatalf("empty create vanished: ok=%v data=%q", ok, n.Data)
	}
	// and the follow-up unlink must succeed against the materialized file
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/probe"}); err != nil {
		t.Fatalf("unlink after empty create: %v", err)
	}
	if _, ok := b.Node("/probe"); ok {
		t.Fatal("probe resurrected after unlink")
	}
}

// TestWriteSyncReleaseKeepsCommittedContent locks the landed-guard: under
// write-sync every Write commits and clears dirty, so Release must NOT
// re-materialize an empty image over the committed file (the fuse-smoke
// regression where `printf > f` left an empty remote file).
func TestWriteSyncReleaseKeepsCommittedContent(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyWriteSync, b)
	ctx := context.Background()

	h := open(t, ch, "/sync.txt")
	if err := h.Write(ctx, 0, []byte("committed")); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/sync.txt"); string(n.Data) != "committed" {
		t.Fatalf("per-write commit = %q", n.Data)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/sync.txt"); string(n.Data) != "committed" {
		t.Fatalf("release clobbered: %q", n.Data)
	}
}

// TestTruncateAtOpenRebasesBuffer pins the tier-transition regression: the
// kernel delivers open(O_TRUNC) on an existing file as OPEN (flags without
// O_CREAT/O_TRUNC) + SETATTR(size=0). The live handle must rebase locally —
// a remote truncate leaves the buffer preloading the old base and the close
// republishes the stale size (8MiB instead of 10KiB in the smoke).
func TestTruncateAtOpenRebasesBuffer(t *testing.T) {
	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	seed := open(t, ch, "/tier.bin")
	big := make([]byte, 256*1024)
	if err := seed.Write(ctx, 0, big); err != nil {
		t.Fatal(err)
	}
	if err := seed.Release(ctx); err != nil {
		t.Fatal(err)
	}

	// kernel open(O_TRUNC) on existing: OpCreate flags carry neither
	// O_CREAT nor O_TRUNC, followed by SETATTR(size=0) on the live handle.
	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/tier.bin", Flags: uint32(syscall.O_WRONLY)})
	if err != nil {
		t.Fatal(err)
	}
	h := res.Handle
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/tier.bin", Size: 0}); err != nil {
		t.Fatal(err)
	}
	if err := h.Write(ctx, 0, []byte("small")); err != nil {
		t.Fatal(err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	n, _ := b.Node("/tier.bin")
	if len(n.Data) != 5 || string(n.Data) != "small" {
		t.Fatalf("tier rewrite = %d bytes %q", len(n.Data), n.Data)
	}
}

func TestAppendWritesTrackBufferTail(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wb, err := New(Options{Policy: PolicyCloseSync, Client: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, _ := core.New(cl, core.Options{})
	ch, _ := fs.NewChain(wb, terminal)
	ctx := context.Background()

	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/log", Flags: uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_APPEND), Mode: 0o644})
	if err != nil {
		t.Fatal(err)
	}
	h := res.Handle
	for _, chunk := range []string{"one", "two", "three"} {
		if err := h.Write(ctx, 0, []byte(chunk)); err != nil { // kernel may pass off=0
			t.Fatal(err)
		}
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/log"); string(n.Data) != "onetwothree" {
		t.Fatalf("appended = %q", n.Data)
	}
}

func TestPendingModeAppliesAtCommitBoundary(t *testing.T) {
	b := testbackend.NewBackend()
	ch, wb := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	h := open(t, ch, "/f")
	if err := h.Write(ctx, 0, []byte("data")); err != nil {
		t.Fatal(err)
	}
	// chmod while dirty: deferred, not applied remotely yet
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Mode: 0o600}); err != nil {
		t.Fatal(err)
	}
	// close-sync: nothing is remote yet, so there is no mode to leak
	if n, ok := b.Node("/f"); ok && n.Data != nil {
		t.Fatalf("dirty image leaked before close: %q", n.Data)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.Node("/f"); n.Mode != 0o600 {
		t.Fatalf("pending mode not applied at commit: %o", n.Mode)
	}
	_ = wb
}

// The streaming clean-path truncate: a size change beyond the in-memory
// threshold commits through a lazily-read multipart upload — the kept
// prefix is fetched in ranges, never the whole image, and the content
// lands as prefix + zero tail.
func TestCleanPathTruncateStreamsLargeSize(t *testing.T) {
	old := maxPathTruncateInMemoryBytes
	maxPathTruncateInMemoryBytes = 4096
	t.Cleanup(func() { maxPathTruncateInMemoryBytes = old })

	b := testbackend.NewBackend()
	seed := bytes.Repeat([]byte("x"), 64*1024)
	b.Seed("/big", seed)
	ch, _ := newStack(t, PolicyCloseSync, b)
	ctx := context.Background()

	res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/big", Size: 16 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	if res.Attr == nil || res.Attr.Size != 16*1024 {
		t.Fatalf("reply attr = %+v", res.Attr)
	}
	n, ok := b.Node("/big")
	if !ok || int64(len(n.Data)) != 16*1024 {
		t.Fatalf("node = %d bytes", len(n.Data))
	}
	// The kept prefix is min(old, new) = 16KB, all sourced remotely.
	if !bytes.Equal(n.Data, seed[:16*1024]) {
		t.Fatal("truncated image is not the kept prefix")
	}
	// The prefix streamed in ranged GETs (multipart parts), not one
	// whole-file download.
	if gets := b.Requests()["GET /v1/fs/big"]; gets < 1 {
		t.Fatal("prefix was never fetched (streamed upload read nothing)")
	}
}

// A large grow zero-extends without reading beyond the old size.
func TestCleanPathTruncateGrowZeroExtends(t *testing.T) {
	old := maxPathTruncateInMemoryBytes
	maxPathTruncateInMemoryBytes = 4096
	t.Cleanup(func() { maxPathTruncateInMemoryBytes = old })

	b := testbackend.NewBackend()
	b.Seed("/g", bytes.Repeat([]byte("y"), 8*1024))
	ch, _ := newStack(t, PolicyCloseSync, b)

	if _, err := ch.Dispatch(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/g", Size: 32 * 1024}); err != nil {
		t.Fatal(err)
	}
	n, _ := b.Node("/g")
	if int64(len(n.Data)) != 32*1024 || !bytes.Equal(n.Data[:8*1024], bytes.Repeat([]byte("y"), 8*1024)) {
		t.Fatalf("grown node = %d bytes", len(n.Data))
	}
	if !bytes.Equal(n.Data[8*1024:], make([]byte, 24*1024)) {
		t.Fatal("tail not zero-filled")
	}
}

// A size change on a path with no remote entry falls through to the
// terminal (ENOENT), not a streaming upload of nothing.
func TestCleanPathTruncateMissingPathFallsThrough(t *testing.T) {
	old := maxPathTruncateInMemoryBytes
	maxPathTruncateInMemoryBytes = 4096
	t.Cleanup(func() { maxPathTruncateInMemoryBytes = old })

	b := testbackend.NewBackend()
	ch, _ := newStack(t, PolicyCloseSync, b)

	_, err := ch.Dispatch(context.Background(), &fs.Op{Kind: fs.OpSetAttr, Path: "/none", Size: 64 * 1024})
	if !errors.Is(err, fs.ErrNotFound) {
		t.Fatalf("missing-path truncate = %v, want ErrNotFound", err)
	}
}

func TestFenceRejectsBufferedMutationsAndPreservesReads(t *testing.T) {
	for _, policy := range []Policy{PolicyCloseSync, PolicyWriteBack} {
		t.Run(policy.String(), func(t *testing.T) {
			chain, wb := newStack(t, policy, testbackend.NewBackend())
			h := open(t, chain, "/kept")
			ctx := context.Background()
			if err := h.Write(ctx, 0, []byte("before")); err != nil {
				t.Fatal(err)
			}
			wb.AbandonLayerForRollback()
			if err := h.Write(ctx, 0, []byte("after")); !errors.Is(err, errLayerRolledBack) {
				t.Fatalf("write after lease loss: %v", err)
			}
			for _, op := range []*fs.Op{
				{Kind: fs.OpSetAttr, Path: "/kept", Handle: h, HasSize: true, Size: 0},
				{Kind: fs.OpCreate, Path: "/kept", Flags: syscall.O_TRUNC | syscall.O_RDWR},
				{Kind: fs.OpCreate, Path: "/new", Flags: syscall.O_CREAT | syscall.O_RDWR},
			} {
				if _, err := chain.Dispatch(ctx, op); !errors.Is(err, errLayerRolledBack) {
					t.Fatalf("op %v after lease loss: %v", op.Kind, err)
				}
			}
			buf := make([]byte, 8)
			n, err := h.Read(ctx, 0, buf)
			if err != nil || string(buf[:n]) != "before" {
				t.Fatalf("buffer after fence: %q, %v", buf[:n], err)
			}
		})
	}
}

func TestFenceWhileAppendRefreshIsWaiting(t *testing.T) {
	chain, wb := newStack(t, PolicyCloseSync, testbackend.NewBackend())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	opened, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/log", Flags: syscall.O_CREAT | syscall.O_RDWR | syscall.O_APPEND, Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	h := opened.Handle
	if err = h.Write(ctx, 0, []byte("prior")); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	resume := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-resume:
		case <-r.Context().Done():
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	wb.opts.Client = client.New(srv.URL, "")
	wb.landedAt("/log", 2, 5, 0, nil)
	done := make(chan error, 1)
	go func() { done <- h.Write(ctx, 0, []byte("late")) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("append did not reach the refresh request")
	}
	wb.AbandonLayerForRollback()
	close(resume)
	if err := <-done; !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("append crossing fence: %v", err)
	}
	buf := make([]byte, 12)
	n, err := h.Read(ctx, 0, buf)
	if err != nil || string(buf[:n]) != "prior" {
		t.Fatalf("retained image: %q, %v", buf[:n], err)
	}
}

func TestFenceDuringMutationDispatch(t *testing.T) {
	w := &Writeback{}
	_, err := w.Do(context.Background(), &fs.Op{Kind: fs.OpMkdir, Path: "/dir"}, func(context.Context, *fs.Op) (fs.Result, error) {
		w.AbandonLayerForRollback()
		return fs.Result{}, nil
	})
	if !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("mkdir crossing fence: %v", err)
	}
}

func TestFencedWritebackCloseRetainsRecoveryImage(t *testing.T) {
	backend := testbackend.NewBackend()
	chain, wb, cache := newWriteCacheStack(t, PolicyWriteBack, backend)
	h := open(t, chain, "/recover")
	ctx := context.Background()
	if err := h.Write(ctx, 0, []byte("accepted")); err != nil {
		t.Fatal(err)
	}
	wb.AbandonLayerForRollback()
	if err := h.Flush(ctx); !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("flush: %v", err)
	}
	if err := h.Release(ctx); !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("release: %v", err)
	}
	data, ok := cache.Get("/recover")
	if !ok || string(data) != "accepted" {
		t.Fatalf("recovery cache: %q, %v", data, ok)
	}
	if _, ok := backend.Node("/recover"); ok {
		t.Fatal("fenced image was uploaded")
	}
}

func TestFencedInteractiveSyncReturnsError(t *testing.T) {
	backend := testbackend.NewBackend()
	chain, wb := newStagedStack(t, PolicyWriteBack, backend)
	wb.interactive = true
	h := open(t, chain, "/pending")
	ctx := context.Background()
	if err := h.Write(ctx, 0, []byte("accepted")); err != nil {
		t.Fatal(err)
	}
	wb.AbandonLayerForRollback()
	if err := h.Sync(ctx); err == nil {
		t.Fatal("fenced fsync returned success")
	}
	if _, ok := backend.Node("/pending"); ok {
		t.Fatal("fenced image was uploaded")
	}
}

type rejectedOpenHandle struct {
	fs.Handle
	discarded bool
}

func (h *rejectedOpenHandle) Release(ctx context.Context) error {
	h.discarded = fs.IsRejectedOpen(ctx)
	return nil
}

func TestRejectedTruncateKeepsPreviousRecovery(t *testing.T) {
	_, wb, cache := newWriteCacheStack(t, PolicyWriteBack, testbackend.NewBackend())
	inner := &rejectedOpenHandle{}
	const path = "/held"
	_, err := wb.Do(context.Background(), &fs.Op{Kind: fs.OpCreate, Path: path, Flags: syscall.O_TRUNC | syscall.O_RDWR},
		func(context.Context, *fs.Op) (fs.Result, error) {
			if err := cache.Put(path, []byte("prior"), 5, staging.PendingOverwrite); err != nil {
				t.Fatal(err)
			}
			wb.AbandonLayerForRollback()
			return fs.Result{Attr: &fs.Attr{Size: 5, Rev: 1}, Handle: inner}, nil
		})
	if !errors.Is(err, errLayerRolledBack) || !inner.discarded || wb.handleFor(path) != nil {
		t.Fatalf("rejected truncate: err %v, discarded %v, tracked %v", err, inner.discarded, wb.handleFor(path) != nil)
	}
	if data, ok := cache.Get(path); !ok || string(data) != "prior" {
		t.Fatalf("rejected truncate replaced recovery: %q, present %v", data, ok)
	}
}

func TestDeferredUnlinkLosingLeasePreservesStagedImage(t *testing.T) {
	ctx := context.Background()
	chain, wb, cache := newWriteCacheStack(t, PolicyWriteBack, testbackend.NewBackend())
	h := open(t, chain, "/held").(*bufferingHandle)
	if err := h.Write(ctx, 0, []byte("prior")); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	h.mu.Lock()
	h.submitDone = release
	h.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		finish := wb.PreparePathUnlink("/held", false)
		done <- finish(false)
	}()
	close(release)
	if err := <-done; !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("unlink: %v", err)
	}
	h.mu.Lock()
	unlinked := h.unlinked
	h.submitDone = nil
	h.mu.Unlock()
	if data, ok := cache.Get("/held"); !ok || string(data) != "prior" || unlinked {
		t.Fatalf("after rejected unlink: %q present %v anonymous %v", data, ok, unlinked)
	}
}

func TestReadOnlyReopenAfterLeaseLoss(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/held", []byte("prior"))
	chain, wb := newStack(t, PolicyCloseSync, b)
	opened, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/held", Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatal(err)
	}
	wb.AbandonLayerForRollback()
	res, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/held", Flags: syscall.O_RDONLY})
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	n, err := res.Handle.Read(ctx, 0, buf)
	if err != nil || string(buf[:n]) != "prior" {
		t.Fatalf("held read %q, %v", buf[:n], err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := opened.Handle.Flush(ctx); !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("writer flush: %v", err)
	}
}

func TestFencedReopenRetainsAcceptedNewFileAfterWriterRelease(t *testing.T) {
	for _, policy := range []Policy{PolicyCloseSync, PolicyWriteBack} {
		t.Run(policy.String(), func(t *testing.T) {
			ctx := context.Background()
			b := testbackend.NewBackend()
			chain, wb := newStack(t, policy, b)
			writer := open(t, chain, "/fresh")
			if err := writer.Write(ctx, 0, []byte("first")); err != nil {
				t.Fatal(err)
			}
			wb.AbandonLayerForRollback()
			reader, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/fresh", Flags: syscall.O_RDONLY})
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.Release(ctx); !errors.Is(err, errLayerRolledBack) {
				t.Fatalf("writer close: %v", err)
			}
			buf := make([]byte, 5)
			n, err := reader.Handle.Read(ctx, 0, buf)
			if err != nil || string(buf[:n]) != "first" {
				t.Fatalf("reader retained %q, %v", buf[:n], err)
			}
			if _, ok := b.Node("/fresh"); ok {
				t.Fatal("read-only reopen published a file")
			}
			if err := reader.Handle.Release(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFencedReaderOfReopenedPendingCreate(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	chain, wb, cached := newWriteCacheStack(t, PolicyWriteBack, b)
	const path = "/pending"
	// The prior close staged a create. The terminal can resolve the name
	// for the writable open, then loses remote visibility before the read.
	if err := cached.Put(path, []byte("first"), 5, staging.PendingNew); err != nil {
		t.Fatal(err)
	}
	b.Seed(path, []byte("other"))
	writer, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: path, Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Handle.Write(ctx, 0, []byte("saved")); err != nil {
		t.Fatal(err)
	}
	b.Remove(path)
	wb.AbandonLayerForRollback()
	heads := b.Requests()["HEAD /v1/fs/pending"]
	reader, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: path, Flags: syscall.O_RDONLY})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reader.Handle.Release(ctx); err != nil {
			t.Errorf("reader close: %v", err)
		}
	})
	if err := writer.Handle.Release(ctx); !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("writer close: %v", err)
	}
	buf := make([]byte, 5)
	n, err := reader.Handle.Read(ctx, 0, buf)
	if err != nil || string(buf[:n]) != "saved" || reader.Attr.Size != 5 {
		t.Fatalf("reader returned %q, size %d, error %v", buf[:n], reader.Attr.Size, err)
	}
	if b.Requests()["HEAD /v1/fs/pending"] != heads {
		t.Fatal("read-only reopen probed the remote for a locally staged create")
	}
	if _, ok := b.Node(path); ok {
		t.Fatal("fenced reopen published the staged create")
	}
}

func TestRejectedLazyCreateDoesNotPublish(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	chain, wb, cache := newWriteCacheStack(t, PolicyWriteBack, b)
	res, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/new", Flags: syscall.O_CREAT | syscall.O_RDWR})
	if err != nil {
		t.Fatal(err)
	}
	// The facade rejects before the writeback abandonment callback has run.
	fs.ReleaseRejectedOpen(ctx, res.Handle)
	if _, ok := b.Node("/new"); ok {
		t.Fatal("rejected create published a remote file")
	}
	if _, ok := cache.GetMeta("/new"); ok || wb.handleFor("/new") != nil {
		t.Fatal("rejected create retained staged or live ownership")
	}
}

// #1205: capacity crosses the spill threshold before logical size does.
func TestWritebackLiveSpillBelowInlineThreshold(t *testing.T) {
	b := testbackend.NewBackend()
	ch, w := newStagedStack(t, PolicyWriteBack, b)
	ctx := t.Context()
	h := open(t, ch, "/spill")
	src := bytes.Repeat([]byte{0xab}, 10203136)
	for off := 0; off < len(src); off += 16384 {
		if err := h.Write(ctx, int64(off), src[off:min(off+16384, len(src))]); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if n, ok := b.Node("/spill"); !ok || !bytes.Equal(n.Data, src) {
		t.Fatalf("remote mismatch: present=%v size=%d leading zeros=%d", ok, len(n.Data), len(n.Data)-len(bytes.TrimLeft(n.Data, "\x00")))
	}
}
