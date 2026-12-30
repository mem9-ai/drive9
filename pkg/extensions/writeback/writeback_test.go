package writeback

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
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

func TestWritebackRetryDelay(t *testing.T) {
	for _, err := range []error{
		syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.EPIPE, syscall.EHOSTUNREACH,
		syscall.ENETUNREACH, syscall.ETIMEDOUT, io.EOF, io.ErrUnexpectedEOF,
		context.DeadlineExceeded, &net.DNSError{Err: "lookup failed"},
		&url.Error{Op: "PUT", Err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}},
	} {
		if got := writebackRetryDelay(fmt.Errorf("upload: %w", err), 0); got != 200*time.Millisecond {
			t.Errorf("initial delay for %v = %s", err, got)
		}
	}
	for _, code := range []int{408, 429, 500, 502, 503, 504} {
		err := fmt.Errorf("upload: %w", &client.StatusError{StatusCode: code})
		if writebackRetryDelay(err, 200*time.Millisecond) != 400*time.Millisecond || writebackRetryDelay(err, 20*time.Second) != 30*time.Second {
			t.Errorf("wrong exponential backoff for HTTP %d", code)
		}
	}
	for _, code := range []int{400, 401, 403, 404, 405, 409, 413, 422, 507} {
		if writebackRetryDelay(&client.StatusError{StatusCode: code}, 0) != 0 {
			t.Errorf("unexpected retry for HTTP %d", code)
		}
	}
	for _, err := range []error{nil, client.ErrConflict, errCommitPayloadStale, errLayerRolledBack,
		client.ErrResourceMismatch, syscall.EOPNOTSUPP,
		errors.New("boom"), syscall.EIO, syscall.ENOSPC, shadowReadError("/truncated", io.ErrUnexpectedEOF),
		shadowReadError("/GOAWAY", io.ErrUnexpectedEOF),
		shadowReadError("/INTERNAL_ERROR.log", io.EOF),
		&url.Error{Err: context.Canceled},
		&url.Error{Op: "Put", Err: errors.New("unsupported protocol scheme")},
		&url.Error{Op: "Put", Err: &os.PathError{Op: "read", Path: "/tmp/spill", Err: syscall.EIO}}} {
		if writebackRetryDelay(err, 0) != 0 {
			t.Errorf("unexpected retry for %v", err)
		}
	}
}

func TestCommitQueueRefusedConnectionKeepsReplayableWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger, err := staging.NewStaging(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer ledger.Close()
		q := NewCommitQueue(nil, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
		defer q.DrainAll()
		var gate sync.Mutex
		q.PathLock = func(string) func() { gate.Lock(); return gate.Unlock }
		var attempts atomic.Int32
		q.BeforeUpload = func(_ context.Context, path string) error {
			if path == "/other" {
				return errors.New("permanent")
			}
			attempts.Add(1)
			return &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
		}
		enqueue := func(path string) {
			t.Helper()
			if err := ledger.Shadow.WriteFull(path, []byte("save"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.Pending.Put(path, 4, staging.PendingNew); err != nil {
				t.Fatal(err)
			}
			entry := &CommitEntry{Path: path, Size: 4, Kind: staging.PendingNew}
			if err := q.Enqueue(attachTestStagingGens(ledger.Shadow, ledger.Pending, entry)); err != nil {
				t.Fatal(err)
			}
		}
		enqueue("/retry")
		// Fake time takes us past the old five-attempt limit into capped backoff.
		<-time.After(60 * time.Second)
		synctest.Wait()
		if attempts.Load() != 9 || q.Pending() != 1 || !q.HasPath("/retry") || q.InFlight("/retry") || q.Snapshot().Delayed != 1 {
			t.Fatalf("after %d attempts: %+v", attempts.Load(), q.Snapshot())
		}
		if !gate.TryLock() {
			t.Fatal("path lock held across backoff")
		}
		gate.Unlock()
		if err := ledger.Journal.Replay(func(frame staging.JournalEntry) {
			if frame.Op == staging.JournalCommit {
				t.Errorf("transient failure wrote a commit marker for %s", frame.Path)
			}
		}); err != nil {
			t.Fatal(err)
		}
		if q.PathTerminalFailure("/retry") != nil || !ledger.Shadow.Has("/retry") {
			t.Fatal("transient error settled the pending image")
		}
		if m, ok := ledger.Pending.GetMeta("/retry"); !ok || m.Kind != staging.PendingNew {
			t.Fatalf("pending image = %+v", m)
		}
		enqueue("/other")
		synctest.Wait()
		if q.HasPath("/other") || q.PathTerminalFailure("/other") == nil {
			t.Fatal("unrelated permanent error did not settle immediately on the only worker")
		}
		// PendingIndex.UpdateMode bumps PendingIndex.Generation without replacing
		// the shadow; the parked retry must stay live for the same payload.
		if err := ledger.Pending.UpdateMode("/retry", 0o755); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		if err := q.WaitIdle(ctx); !errors.Is(err, context.DeadlineExceeded) || attempts.Load() != 10 {
			t.Fatalf("drain = %v, attempts = %d, want timeout after one immediate retry", err, attempts.Load())
		}
		if q.WaitPathDeadline("/retry", time.Millisecond) {
			t.Fatal("reported a parked path as idle")
		}
		synctest.Wait()
		// Disabling the metadata timeout must not disable request cancellation.
		wb := &Writeback{queue: q, opts: Options{RemoteCommitWaitTimeout: -1}}
		waitCtx, stop := context.WithCancel(t.Context())
		done := make(chan bool, 2)
		go func() { done <- wb.waitPathCommitCtx(waitCtx, "/retry") }()
		go func() { done <- q.WaitPrefixContext(waitCtx, "/", time.Minute) }()
		synctest.Wait()
		stop()
		synctest.Wait()
		if len(done) != 2 || <-done || <-done || q.Snapshot().Delayed != 1 || attempts.Load() != 10 {
			t.Fatal("canceled path/prefix wait stalled or disturbed the parked commit")
		}
		before := attempts.Load()
		enqueue("/retry")
		synctest.Wait()
		if q.Pending() != 1 || attempts.Load() != before+1 || q.PathTerminalFailure("/retry") != nil {
			t.Fatalf("replacement did not supersede the delayed generation: %+v, attempts=%d", q.Snapshot(), attempts.Load())
		}
		if err := q.CancelPath("/retry"); err != nil {
			t.Fatal(err)
		}
		before = attempts.Load()
		<-time.After(time.Minute)
		if q.Pending() != 0 || q.HasPath("/retry") || attempts.Load() != before {
			t.Fatal("canceled retry fired again")
		}
		enqueue("/stop")
		synctest.Wait()
		start := time.Now()
		q.DrainAll()
		if time.Since(start) != 0 || q.Pending() != 0 || !ledger.Shadow.Has("/stop") {
			t.Fatal("shutdown waited for a retry or lost the staged image")
		}
	})
}

func TestCommitQueueUpdateModeDuringBackoff(t *testing.T) {
	const path = "/script"
	for _, status := range []int{http.StatusOK, http.StatusBadRequest} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			backend := testbackend.NewBackend()
			var puts atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					if puts.Add(1) == 1 {
						http.Error(w, "outage", http.StatusServiceUnavailable)
						return
					}
					if status != http.StatusOK {
						http.Error(w, "permanent", status)
						return
					}
				}
				backend.ServeHTTP(w, r)
			}))
			defer ts.Close()
			ledger, err := staging.NewStaging(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer ledger.Close()
			q := NewCommitQueue(newTestClient(ts.URL), ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
			defer q.DrainAll()
			if err := ledger.Shadow.WriteFull(path, []byte("data"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.Pending.Put(path, 4, staging.PendingNew); err != nil {
				t.Fatal(err)
			}
			// The first attempt releases its path lock after scheduling the retry.
			parked := make(chan struct{})
			firstUnlock := sync.OnceFunc(func() { close(parked) })
			q.PathLock = func(string) func() { return firstUnlock }
			if err := q.Enqueue(q.recoveredEntry(path)); err != nil {
				t.Fatal(err)
			}
			waitSignal(t, parked, "first PUT")
			if q.Snapshot().Delayed != 1 {
				t.Fatal("503 did not park the upload")
			}
			if err := ledger.Pending.UpdateMode(path, 0o755); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := q.WaitIdle(ctx); err != nil {
				t.Fatal(err)
			}
			if puts.Load() != 2 || q.Pending() != 0 {
				t.Fatalf("PUTs = %d, queue = %+v", puts.Load(), q.Snapshot())
			}
			if status == http.StatusBadRequest {
				meta, ok := ledger.Pending.GetMeta(path)
				if !ok || meta.Kind != staging.PendingConflict || q.PathTerminalFailure(path) == nil || q.PathTerminalFailureSeq(path) == 0 || !ledger.Shadow.Has(path) {
					t.Fatalf("pending = %+v, terminal failure = %v, shadow = %v", meta, q.PathTerminalFailure(path), ledger.Shadow.Has(path))
				}
				return
			}
			if n, ok := backend.Node(path); !ok || n.Mode&0o777 != 0o755 || string(n.Data) != "data" {
				t.Fatalf("remote after retry = %+v", n)
			}
			if ledger.Pending.HasPending(path) || ledger.Shadow.Has(path) || q.PathTerminalFailure(path) != nil {
				t.Fatal("successful retry left pending state or a terminal failure")
			}
		})
	}
}

func TestCommitQueueIdempotentChmod(t *testing.T) {
	const path = "/script"
	data := []byte("data")
	for _, tc := range []struct {
		name    string
		spill   bool
		stale   bool
		replace bool
	}{
		{name: "inline-409"},
		{name: "shadow-spill-409", spill: true},
		{name: "stale-update-mode", stale: true},
		{name: "inline-409-replaced", replace: true},
		{name: "shadow-spill-409-replaced", spill: true, replace: true},
		{name: "stale-replaced", stale: true, replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := testbackend.NewBackend()
			backend.Seed(path, data)
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.replace && r.Method == http.MethodGet && r.URL.Path == "/v1/fs"+path {
					// Same revision, size and bytes, but a different inode.
					backend.Seed(path, data)
				}
				backend.ServeHTTP(w, r)
			}))
			defer ts.Close()

			ledger := mustStaging(t)
			if err := ledger.Shadow.WriteFull(path, data, 0); err != nil {
				t.Fatal(err)
			}
			put := ledger.Pending.PutWithBaseRevAndMode
			if tc.spill {
				put = ledger.Pending.PutShadowSpillWithMode
			}
			mode := uint32(0o755)
			if tc.stale {
				mode = 0o644
			}
			if _, err := put(path, int64(len(data)), staging.PendingNew, 0, mode, true); err != nil {
				t.Fatal(err)
			}
			cq := NewCommitQueue(newTestClient(ts.URL), ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
			entry := cq.recoveredEntry(path)
			wantPuts := 1
			if tc.stale {
				// Reject the upload in preflight, then change the mode between
				// the duplicate's commit marker and generation retirement.
				entry.DurableWatermarkRev = 1
				wantPuts = 0
				cq.OnSuccess = func(*CommitEntry, int64) {
					if err := ledger.Pending.UpdateMode(path, 0o755); err != nil {
						t.Error(err)
					}
				}
			}
			if err := cq.Enqueue(entry); err != nil {
				t.Fatal(err)
			}
			cq.DrainAll()

			reqs := backend.Requests()
			if reqs["PUT /v1/fs"+path] != wantPuts || reqs["HEAD /v1/fs"+path] != 2 || reqs["POST /v1/fs"+path] != 0 {
				t.Fatalf("unexpected requests during idempotent recovery: %v", reqs)
			}
			n, ok := backend.Node(path)
			if tc.replace {
				if !ok || n.Mode != 0o644 || reqs["POST /v2/meta/setattr"] != 0 || entry.LandedResourceID != "" {
					t.Fatalf("adopted replacement: node=%+v landed=%q requests=%v", n, entry.LandedResourceID, reqs)
				}
				meta, ok := ledger.Pending.GetMeta(path)
				if !ok || meta.Kind != staging.PendingConflict || !ledger.Shadow.Has(path) || cq.PathTerminalFailure(path) == nil {
					t.Fatalf("replacement did not preserve a conflict: %+v", meta)
				}
				return
			}
			if !ok || n.Mode != 0o755 || reqs["POST /v2/meta/setattr"] != 1 ||
				entry.LandedResourceID == "" || entry.LandedResourceID != n.ResourceID {
				t.Fatalf("idempotent chmod: node=%+v landed=%q requests=%v", n, entry.LandedResourceID, reqs)
			}
			if ledger.Pending.HasPending(path) || ledger.Shadow.Has(path) || cq.PathTerminalFailure(path) != nil {
				t.Fatalf("idempotent chmod left staging or a terminal failure: %v", cq.PathTerminalFailure(path))
			}
		})
	}
}

func TestCommitQueueUpdateModeDuringUploadFencesLatestMetadata(t *testing.T) {
	const path = "/script"
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	if err := ledger.Shadow.WriteFull(path, []byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	gen, err := ledger.Pending.Put(path, 4, staging.PendingNew)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Pending.UpdateMode(path, 0o700); err != nil {
		t.Fatal(err)
	}
	backend := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			if err := ledger.Pending.UpdateMode(path, 0o755); err != nil {
				t.Error(err)
			}
			// Force the landed-image fence instead of a journal commit marker.
			if err := ledger.Journal.Close(); err != nil {
				t.Error(err)
			}
		}
		backend.ServeHTTP(w, r)
	}))
	defer ts.Close()
	q := NewCommitQueue(newTestClient(ts.URL), ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
	defer q.DrainAll()
	entry := q.recoveredEntry(path)
	if entry == nil || entry.PendingIndexGen != gen {
		t.Fatalf("recovered entry = %+v, want put generation %d", entry, gen)
	}
	if err := q.CommitNow(t.Context(), entry); err != nil {
		t.Fatal(err)
	}
	if n, ok := backend.Node(path); !ok || n.Mode&0o777 != 0o755 {
		t.Fatalf("remote after in-flight chmod = %+v", n)
	}
	if fence, ok := ledger.Pending.CommittedFence(path); !ok || fence.Generation != ledger.Pending.MaxGeneration() || ledger.Pending.HasPending(path) {
		t.Fatalf("fence = %+v, want latest metadata generation %d retired", fence, ledger.Pending.MaxGeneration())
	}
}

func TestCommitQueueUpdateModeDuringChmod(t *testing.T) {
	const path = "/script"
	for _, completion := range []string{"journal", "fence", "after-marker"} {
		t.Run(completion, func(t *testing.T) {
			ledger := mustStaging(t)
			if err := ledger.Shadow.WriteFull(path, []byte("data"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.Pending.PutWithBaseRevAndMode(path, 4, staging.PendingNew, 0, 0o700, true); err != nil {
				t.Fatal(err)
			}
			updateMode := func() {
				if err := ledger.Pending.UpdateMode(path, 0o755); err != nil {
					t.Error(err)
				}
				if completion == "fence" {
					if err := ledger.Journal.Close(); err != nil {
						t.Error(err)
					}
				}
			}
			backend := testbackend.NewBackend()
			var chmods atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v2/meta/setattr" {
					if !ledger.Pending.HasPending(path) || !ledger.Shadow.Has(path) {
						t.Error("staging retired before chmod completed")
					}
					switch chmods.Add(1) {
					case 1:
						if completion != "after-marker" {
							updateMode()
						}
					case 2:
						if n, ok := backend.Node(path); !ok || n.Mode&0o777 != 0o700 {
							t.Errorf("remote after first chmod = %+v, want 0700", n)
						}
					}
				}
				backend.ServeHTTP(w, r)
			}))
			defer ts.Close()
			q := NewCommitQueue(newTestClient(ts.URL), ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
			defer q.DrainAll()
			successes := 0
			q.OnSuccess = func(*CommitEntry, int64) {
				successes++
				// The marker is durable, but RemoveIfGeneration hasn't run yet.
				if completion == "after-marker" && successes == 1 {
					updateMode()
				}
			}
			if err := q.CommitNow(t.Context(), q.recoveredEntry(path)); err != nil {
				t.Fatal(err)
			}
			if puts := backend.Requests()["PUT /v1/fs"+path]; puts != 1 || successes != 1 {
				t.Fatalf("PUTs = %d, success callbacks = %d, want one of each", puts, successes)
			}
			if n, ok := backend.Node(path); !ok || n.Mode&0o777 != 0o755 || chmods.Load() != 2 {
				t.Fatalf("remote = %+v after %d chmods, want 0755 after two", n, chmods.Load())
			}
			if ledger.Pending.HasPending(path) || ledger.Shadow.Has(path) {
				t.Fatal("successful chmod left staging behind")
			}
			if completion == "fence" {
				if fence, ok := ledger.Pending.CommittedFence(path); !ok || fence.Generation != ledger.Pending.MaxGeneration() {
					t.Fatalf("fence = %+v, want generation %d", fence, ledger.Pending.MaxGeneration())
				}
			}
		})
	}
}

func TestCommitQueueRestartAfterModeUpdate(t *testing.T) {
	const path = "/script"
	for _, tc := range []struct {
		name        string
		duringChmod bool
		deleted     bool
	}{
		{name: "after-marker/deleted", deleted: true},
		{name: "after-marker/restore-0644"},
		{name: "during-chmod/deleted", duringChmod: true, deleted: true},
		{name: "during-chmod/restore-0644", duringChmod: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, restartDir := t.TempDir(), t.TempDir()
			ledger, err := staging.NewStaging(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer ledger.Close()
			if err := ledger.Shadow.WriteFull(path, []byte("data"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ledger.Pending.PutWithBaseRevAndMode(path, 4, staging.PendingNew, 0, 0o700, true); err != nil {
				t.Fatal(err)
			}

			backend := testbackend.NewBackend()
			// Freeze the WAL and surviving shadow before finishCommit can
			// apply the new mode or retire the pending generation.
			snapshot := sync.OnceFunc(func() {
				if n, ok := backend.Node(path); !ok || n.Mode&0o777 != 0o700 {
					t.Errorf("remote at crash = %+v, want 0700", n)
				}
				if err := ledger.Pending.UpdateMode(path, 0o644); err != nil {
					t.Error(err)
				}
				if err := os.CopyFS(restartDir, os.DirFS(dir)); err != nil {
					t.Error(err)
				}
			})
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				backend.ServeHTTP(w, r)
				if tc.duringChmod && r.URL.Path == "/v2/meta/setattr" {
					snapshot()
				}
			}))
			defer ts.Close()
			cl := newTestClient(ts.URL)
			q := NewCommitQueue(cl, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
			defer q.DrainAll()
			if !tc.duringChmod {
				q.OnSuccess = func(*CommitEntry, int64) { snapshot() }
			}
			if err := q.CommitNow(t.Context(), q.recoveredEntry(path)); err != nil {
				t.Fatal(err)
			}

			// Restore the remote state at the crash, before the second chmod.
			if tc.deleted {
				backend.Remove(path)
			} else {
				backend.SetNodeMode(path, 0o700)
			}
			restart, err := staging.NewStaging(restartDir)
			if err != nil {
				t.Fatal(err)
			}
			defer restart.Close()
			if !restart.Shadow.Has(path) {
				t.Fatal("missing shadow at crash")
			}
			if err := restart.Recover(); err != nil {
				t.Fatal(err)
			}
			if meta, ok := restart.Pending.GetMeta(path); !ok || meta.Kind != staging.PendingChmod || meta.ResourceID == "" || !meta.HasMode || meta.Mode != 0o644 {
				t.Fatalf("replayed pending chmod = %+v", meta)
			}
			recovered := NewCommitQueue(cl, restart.Shadow, restart.Pending, restart.Journal, 1, 8)
			if tc.duringChmod {
				recovered.DrainAll()
				if n := recovered.RecoverPendingSync(t.Context()); n != 1 {
					t.Fatalf("recovered %d entries, want 1", n)
				}
			} else {
				recovered.RecoverPending()
				recovered.DrainAll()
			}
			if puts := backend.Requests()["PUT /v1/fs"+path]; puts != 1 {
				t.Errorf("PUTs = %d, want only the original upload", puts)
			}
			n, exists := backend.Node(path)
			if exists == tc.deleted || (exists && n.Mode&0o777 != 0o644) {
				t.Errorf("remote after recovery = %+v, exists=%v, deleted=%v", n, exists, tc.deleted)
			}
			if restart.Pending.HasPending(path) || restart.Shadow.Has(path) {
				t.Error("recovered chmod left staging behind")
			}
		})
	}
}

func TestUploaderRetryLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		u := NewWriteBackUploader(nil, cache, 1)
		defer u.DrainAll()
		var attempts atomic.Int32
		u.BeforeUpload = func(_ context.Context, path string) error {
			if path == "/other" {
				return &client.StatusError{StatusCode: 403}
			}
			attempts.Add(1)
			return syscall.ECONNREFUSED
		}
		put := func(path string) {
			t.Helper()
			if err := cache.Put(path, []byte("save"), 4, staging.PendingNew); err != nil {
				t.Fatal(err)
			}
		}
		put("/retry")
		u.Submit("/retry")
		<-time.After(60 * time.Second)
		synctest.Wait()
		if attempts.Load() != 9 || !u.QueuedOrActive("/retry") || u.IsActiveOrInFlight("/retry") {
			t.Fatalf("after %d attempts: %+v", attempts.Load(), u.Snapshot())
		}
		put("/other")
		u.Submit("/other")
		synctest.Wait()
		if u.QueuedOrActive("/other") {
			t.Fatal("permanent rejection did not settle")
		}
		// UpdateMode bumps Generation while preserving PutGen; the parked retry
		// must keep retrying this payload with the updated mode.
		if err := cache.UpdateMode("/retry", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := u.UploadSync(context.Background(), "/retry"); !errors.Is(err, syscall.ECONNREFUSED) || attempts.Load() != 10 {
			t.Fatalf("synchronous retry = %v, attempts = %d", err, attempts.Load())
		}
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		if err := u.WaitIdle(ctx); !errors.Is(err, context.DeadlineExceeded) || attempts.Load() != 11 {
			t.Fatalf("drain = %v, attempts = %d", err, attempts.Load())
		}
		put("/retry") // a new, unsubmitted generation
		<-time.After(31 * time.Second)
		synctest.Wait()
		if u.QueuedOrActive("/retry") || attempts.Load() != 11 || !cache.HasMeta("/retry") {
			t.Fatal("old timer adopted the replacement image")
		}
		u.Submit("/retry")
		synctest.Wait()
		if !u.CancelQueued("/retry") || u.QueuedOrActive("/retry") {
			t.Fatal("could not cancel delayed retry")
		}
		u.Submit("/retry")
		synctest.Wait()
		before := time.Now()
		u.DrainAll()
		if time.Since(before) != 0 || !cache.HasMeta("/retry") || u.QueuedOrActive("/retry") {
			t.Fatal("stop waited for backoff or lost staging")
		}
	})
}

func TestRenameWaitCancellationPreservesUploaderRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.Put("/src", []byte("save"), 4, staging.PendingNew); err != nil {
			t.Fatal(err)
		}
		u := NewWriteBackUploader(nil, cache, 1)
		defer u.DrainAll()
		wb := &Writeback{wbCache: cache, uploader: u, opts: Options{RemoteCommitWaitTimeout: 50 * time.Millisecond}}
		var attempts atomic.Int32
		u.BeforeUpload = func(context.Context, string) error {
			attempts.Add(1)
			return syscall.ECONNREFUSED
		}
		u.Submit("/src")
		synctest.Wait()
		rename := func(ctx context.Context) error {
			_, err := wb.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/src", Path2: "/dst"}, nil)
			return err
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- rename(ctx) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("rename = %v, want cancellation", err)
			}
		default:
			t.Fatal("rename still waiting after cancellation")
		}
		if err := rename(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("rename = %v, want foreground timeout", err)
		}
		if attempts.Load() != 1 || !cache.HasMeta("/src") || !u.QueuedOrActive("/src") {
			t.Fatal("foreground wait disturbed the pending retry")
		}
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		if attempts.Load() != 2 {
			t.Fatal("background retry did not run")
		}

		// Unlike rename, unlink can retire the staged image immediately.
		start := time.Now()
		if err := wb.PreparePathUnlink("/src", false)(true); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) != 0 || cache.HasMeta("/src") || u.QueuedOrActive("/src") {
			t.Fatal("unlink waited for backoff or left the upload queued")
		}
		time.Sleep(time.Second)
		if attempts.Load() != 2 {
			t.Fatal("unlinked upload retried")
		}
	})
}

func TestFailedUnlinkPreservesUploaderBackoff(t *testing.T) {
	const path = "/retry"
	for _, failure := range []string{"stat", "delete", "inline"} {
		t.Run(failure, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodHead {
					t.Errorf("unexpected %s %s", r.Method, r.URL)
				}
				if failure == "stat" {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			}))
			defer ts.Close()
			cache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.Put(path, []byte("save"), 4, staging.PendingNew); err != nil {
				t.Fatal(err)
			}
			u := NewWriteBackUploader(nil, cache, 1)
			defer u.DrainAll()
			wb := &Writeback{wbCache: cache, uploader: u, opts: Options{Client: newTestClient(ts.URL)}}
			var attempts atomic.Int32
			u.BeforeUpload = func(context.Context, string) error {
				attempts.Add(1)
				return syscall.ECONNREFUSED
			}
			var parked *uploadRetry
			if failure == "inline" {
				// Submit runs synchronously after shutdown. An orphan needs a
				// fresh submission, which must be able to acquire the path gate.
				u.DrainAll()
			} else {
				meta, _ := cache.GetMeta(path)
				u.uploadAttempt(path, &uploadRetry{putGen: meta.PutGen(), delay: 15 * time.Second})
				u.queueMu.Lock()
				parked = u.queuedSet[path]
				u.queueMu.Unlock()
				if parked == nil || parked.delay != 30*time.Second {
					t.Fatal("outage did not park a retry")
				}
			}
			var deleted bool
			done := make(chan error, 1)
			go func() {
				_, err := wb.Do(t.Context(), &fs.Op{Kind: fs.OpUnlink, Path: path}, func(context.Context, *fs.Op) (fs.Result, error) {
					deleted = true
					return fs.Result{}, &client.StatusError{StatusCode: http.StatusServiceUnavailable}
				})
				done <- err
			}()
			select {
			case err := <-done:
				if err == nil || deleted != (failure != "stat") {
					t.Fatalf("unlink = %v, DELETE called = %v", err, deleted)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("unlink rollback blocked on its own upload gate")
			}
			u.queueMu.Lock()
			current := u.queuedSet[path]
			u.queueMu.Unlock()
			if current != parked || attempts.Load() != 1 || u.InFlight(path) || !cache.HasMeta(path) {
				t.Fatalf("rollback replaced retry or lost staged data: attempts = %d, uploader = %+v", attempts.Load(), u.Snapshot())
			}
		})
	}
}

func TestPrepareOpenUnlinkAbortedSurvivorReleasesUploadGate(t *testing.T) {
	const path = "/src"
	u := NewWriteBackUploader(nil, nil, 1)
	defer u.DrainAll()
	wb := &Writeback{uploader: u}
	acquire, _, _, _ := wb.PrepareOpenUnlink(t.Context(), path, "/survivor")
	if err := acquire(func() bool { return u.InFlight(path) }); !errors.Is(err, errLayerRolledBack) {
		t.Fatalf("acquire = %v, want layer rollback after taking the gate", err)
	}
	if u.InFlight(path) {
		t.Fatal("aborted acquire left the upload gate locked")
	}
}

func TestUnlinkWaitCancellationLeavesActiveUploadAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := NewWriteBackUploader(nil, nil, 1)
		defer u.DrainAll()
		wb := &Writeback{uploader: u}
		release := u.acquirePath("/busy")
		defer release()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := wb.Do(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/busy"}, nil)
			done <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if len(done) == 0 || !errors.Is(<-done, context.Canceled) || !u.InFlight("/busy") {
			t.Fatal("unlink did not leave the active upload alone on cancellation")
		}
	})
}

func TestInteractiveClosedFileRetriesWithoutDrain(t *testing.T) {
	for _, track := range []string{"ledger", "cache"} {
		t.Run(track, func(t *testing.T) {
			backend := testbackend.NewBackend()
			var puts atomic.Int32
			landed := make(chan struct{})
			opts := Options{Policy: PolicyWriteBack, SyncMode: "interactive"}
			if track == "cache" {
				c, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				opts.WriteCache = c
			}
			ch, wb := newUploadStack(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					attempt := puts.Add(1)
					if attempt == 1 {
						http.Error(w, "outage", http.StatusInternalServerError)
						return
					}
					backend.ServeHTTP(w, r)
					if attempt == 2 {
						close(landed)
					}
					return
				}
				backend.ServeHTTP(w, r)
			}), opts)
			defer func() { _ = wb.Stop(context.Background()) }()
			wb.opts.Client.SetSmallFileThresholdForTests(1 << 20)
			h := open(t, ch, "/closed")
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := h.Write(ctx, 0, []byte("saved")); err != nil {
				t.Fatal(err)
			}
			if err := h.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := h.Release(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case <-landed:
			case <-ctx.Done():
				t.Fatalf("no background recovery after %d PUTs", puts.Load())
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if n, ok := backend.Node("/closed"); !ok || string(n.Data) != "saved" || puts.Load() != 2 {
				t.Fatalf("remote = %q, PUT count = %d", n.Data, puts.Load())
			}
			if wb.opts.Staging.Pending.HasPending("/closed") || wb.opts.Staging.Shadow.Has("/closed") ||
				wb.pathTerminalFailure("/closed") != nil || (wb.wbCache != nil && wb.wbCache.HasMeta("/closed")) {
				t.Fatal("landing did not clean up staging")
			}
		})
	}
}

func TestBackgroundChmodRetryPreservesDataLanding(t *testing.T) {
	const path = "/script"
	for _, tc := range []struct {
		track   string
		replace bool
	}{
		{"ledger", false}, {"cache", false},
		{"ledger", true}, {"cache", true},
	} {
		t.Run(fmt.Sprintf("%s/replace=%t", tc.track, tc.replace), func(t *testing.T) {
			backend := testbackend.NewBackend()
			var puts, chmods atomic.Int32
			done := make(chan struct{})
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPut:
					puts.Add(1)
					// Both the uploaded file and its replacement start at rev 1.
					data, _ := io.ReadAll(r.Body)
					backend.Seed(path, data)
					_, _ = fmt.Fprintf(w, `{"revision":1,"resource_id":%q}`, backend.ObjectID(path))
				case r.Method == http.MethodPost && r.URL.Path == "/v2/meta/setattr":
					if chmods.Add(1) == 1 {
						http.Error(w, "unavailable", http.StatusServiceUnavailable)
						if tc.replace {
							backend.Seed(path, []byte("replacement"))
						}
						return
					}
					backend.ServeHTTP(w, r)
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer ts.Close()
			cl := newTestClient(ts.URL)
			if tc.track == "ledger" {
				ledger, err := staging.NewStaging(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer ledger.Close()
				q := NewCommitQueue(cl, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
				defer q.DrainAll()
				q.OnSuccess = func(*CommitEntry, int64) { close(done) }
				if err := ledger.Shadow.WriteFull(path, []byte("data"), 0); err != nil {
					t.Fatal(err)
				}
				if _, err := ledger.Pending.PutWithBaseRevAndMode(path, 4, staging.PendingNew, 0, 0o755, true); err != nil {
					t.Fatal(err)
				}
				entry := &CommitEntry{Path: path, Size: 4, Kind: staging.PendingNew, Mode: 0o755, HasMode: true}
				if err := q.Enqueue(attachTestStagingGens(ledger.Shadow, ledger.Pending, entry)); err != nil {
					t.Fatal(err)
				}
				waitSignal(t, done, "commit after chmod retry")
				q.DrainAll()
				if q.CommitClock() != 1 || ledger.Pending.HasPending(path) || ledger.Shadow.Has(path) || q.PathTerminalFailure(path) != nil {
					t.Fatal("chmod repeated data publication or left pending state")
				}
			} else {
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				u := NewWriteBackUploader(cl, cache, 1)
				defer u.DrainAll()
				u.OnSuccess = func(meta staging.WriteBackMeta, _ int64, _ StagingGens) {
					if meta.Kind == staging.PendingChmod {
						close(done)
					}
				}
				if err := cache.PutWithBaseRevAndMode(path, []byte("data"), 4, staging.PendingNew, 0, 0o755, true); err != nil {
					t.Fatal(err)
				}
				u.Submit(path)
				waitSignal(t, done, "cache chmod retry")
				if cache.HasMeta(path) {
					t.Fatal("chmod marker survived a successful retry")
				}
			}
			if puts.Load() != 1 || chmods.Load() != 2 {
				t.Fatalf("PUTs=%d chmods=%d, want 1 and 2", puts.Load(), chmods.Load())
			}
			wantData, wantMode := "data", uint32(0o755)
			if tc.replace {
				wantData, wantMode = "replacement", 0o644
			}
			if n, ok := backend.Node(path); !ok || n.Rev != 1 || string(n.Data) != wantData || n.Mode != wantMode {
				t.Fatalf("remote after retry = %+v, want %q mode %o at rev 1", n, wantData, wantMode)
			}
		})
	}
}

func TestPendingChmodTargetsUploadedInode(t *testing.T) {
	for _, track := range []string{"ledger", "cache"} {
		for _, scenario := range []string{"replaced", "surviving-link", "missing-id", "no-setattr", "layer"} {
			for _, remount := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/remount=%t", track, scenario, remount), func(t *testing.T) {
					testPendingChmodRetry(t, track, scenario, remount)
				})
			}
		}
	}
}

func testPendingChmodRetry(t *testing.T, track, scenario string, remount bool) {
	t.Helper()
	const path = "/script"
	b := testbackend.NewBackend()
	legacy := scenario == "missing-id" || scenario == "layer"
	var puts, byID, byPath atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut:
			puts.Add(1)
			data, _ := io.ReadAll(r.Body)
			b.Seed(path, data)
			if scenario == "missing-id" {
				_, _ = w.Write([]byte(`{"revision":1}`))
			} else {
				_, _ = fmt.Fprintf(w, `{"revision":1,"resource_id":%q}`, b.ObjectID(path))
			}
			return
		case r.URL.Path == "/v2/meta/setattr":
			if byID.Add(1) == 1 {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if scenario == "no-setattr" {
				http.NotFound(w, r)
				return
			}
		case r.URL.Query().Has("chmod"):
			if byPath.Add(1) == 1 && legacy {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			t.Error("unexpected pathname chmod")
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cl := newTestClient(ts.URL)
	if scenario == "layer" {
		var err error
		cl, err = cl.WithView(client.ViewBinding{LayerID: "layer_01arz3ndektsv4rrffq69g5fav"})
		if err != nil {
			t.Fatal(err)
		}
	}
	var getMeta func(string) (*staging.WriteBackMeta, bool)
	var retry func() error
	if track == "ledger" {
		ledger := mustStaging(t)
		if err := ledger.Shadow.WriteFull(path, []byte("data"), 0); err != nil {
			t.Fatal(err)
		}
		if _, err := ledger.Pending.PutWithBaseRevAndMode(path, 4, staging.PendingNew, 0, 0o700, true); err != nil {
			t.Fatal(err)
		}
		q := NewCommitQueue(cl, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
		defer q.DrainAll()
		entry := q.recoveredEntry(path)
		if err := q.CommitNow(t.Context(), entry); !client.IsTransientWriteError(err) {
			t.Fatalf("first commit = %v, want transient chmod failure", err)
		}
		if err := ledger.Pending.UpdateMode(path, 0o755); err != nil {
			t.Fatal(err)
		}
		if remount {
			q.DrainAll()
			restart := mustStaging(t)
			if err := staging.ReplayJournalIntoPending(ledger.Journal, restart.Pending, restart.Shadow); err != nil {
				t.Fatal(err)
			}
			ledger = restart
			q = NewCommitQueue(cl, ledger.Shadow, ledger.Pending, ledger.Journal, 1, 8)
			defer q.DrainAll()
			entry = q.recoveredEntry(path)
		}
		getMeta = ledger.Pending.GetMeta
		retry = func() error { return q.CommitNow(t.Context(), entry) }
	} else {
		dir := t.TempDir()
		cache, err := staging.NewWriteBackCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := cache.PutWithBaseRevAndMode(path, []byte("data"), 4, staging.PendingNew, 0, 0o700, true); err != nil {
			t.Fatal(err)
		}
		u := NewWriteBackUploader(cl, cache, 1)
		defer u.DrainAll()
		if err := u.UploadSync(t.Context(), path); !client.IsTransientWriteError(err) {
			t.Fatalf("first upload = %v, want transient chmod failure", err)
		}
		if err := cache.UpdateMode(path, 0o755); err != nil {
			t.Fatal(err)
		}
		if remount {
			u.DrainAll()
			cache, err = staging.NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			u = NewWriteBackUploader(cl, cache, 1)
			defer u.DrainAll()
		}
		getMeta = cache.GetMeta
		retry = func() error { return u.UploadSync(t.Context(), path) }
	}

	uploaded, ok := b.Node(path)
	if !ok || string(uploaded.Data) != "data" || (uploaded.ResourceID == "") != (scenario == "missing-id") {
		t.Fatalf("original upload = %+v", uploaded)
	}
	if meta, ok := getMeta(path); !ok || meta.Kind != staging.PendingChmod || meta.ResourceID != uploaded.ResourceID || meta.Mode != 0o755 {
		t.Fatalf("recovered chmod = %+v, uploaded object = %+v", meta, uploaded)
	}
	if scenario == "surviving-link" {
		b.SeedHardlink(path, "/original")
	}
	b.Seed(path, []byte("replacement"))
	err := retry()
	meta, pending := getMeta(path)
	if scenario == "replaced" || scenario == "surviving-link" {
		if err != nil || pending {
			t.Fatalf("retry left pending metadata %+v, error %v", meta, err)
		}
		if scenario == "surviving-link" {
			if n, ok := b.Node("/original"); !ok || n.ResourceID != uploaded.ResourceID || n.Mode != 0o755 {
				t.Errorf("original inode after retry = %+v, want updated mode 0755", n)
			}
		}
	} else if !errors.Is(err, errPendingChmodUnavailable) || writebackRetryDelay(err, 0) != 0 ||
		!pending || meta.Kind != staging.PendingChmod || meta.ResourceID != uploaded.ResourceID {
		t.Fatalf("expected terminal error and preserved chmod, got %v, %+v", err, meta)
	}
	wantID, wantPath := int32(2), int32(0)
	if legacy {
		wantID, wantPath = 0, 1
	}
	if puts.Load() != 1 || byID.Load() != wantID || byPath.Load() != wantPath {
		t.Errorf("PUTs=%d setattr=%d pathname chmod=%d", puts.Load(), byID.Load(), byPath.Load())
	}
	if n, ok := b.Node(path); !ok || n.Rev != 1 || string(n.Data) != "replacement" || n.Mode != 0o644 {
		t.Fatalf("replacement changed after recovery: %+v", n)
	}
}
