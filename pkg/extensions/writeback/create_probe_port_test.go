package writeback

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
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
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

// A kernel CREATE already resolved the name missing; the writeback tier's
// own existence probe added one HEAD per new file before the lazy create.
func TestPortKernelCreateSkipsExistenceProbe(t *testing.T) {
	b := testbackend.NewBackend()
	var heads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl})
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
	ctx := context.Background()
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode: 0o644, HasMode: true, Kernel: &gofuse.CreateIn{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Handle == nil {
		t.Fatal("kernel create returned no handle")
	}
	if got := heads.Load(); got != 0 {
		t.Fatalf("kernel create HEADs = %d, want 0", got)
	}
	if err := res.Handle.Write(ctx, 0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if n, ok := b.Node("/f"); ok && string(n.Data) == "hello" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("created file never landed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A writable re-open of a path whose newest image is still staged locally
// must serve that image instead of probing the remote and waiting for the
// previous upload.
func TestPortWritableReopenServesPendingImage(t *testing.T) {
	b := testbackend.NewBackend()
	var heads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := wbcache.PutWithBaseRevAndMode("/f", []byte("abc"), 3, staging.PendingNew, 0, 0o644, true); err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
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
	ctx := context.Background()
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/f",
		Flags:  uint32(syscall.O_WRONLY | syscall.O_APPEND),
		Kernel: &gofuse.OpenIn{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Handle == nil {
		t.Fatal("re-open returned no handle")
	}
	if got := heads.Load(); got != 0 {
		t.Fatalf("pending re-open HEADs = %d, want 0", got)
	}
	if err := res.Handle.Write(ctx, 3, []byte("d")); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if n, ok := b.Node("/f"); ok && string(n.Data) == "abcd" {
			return
		}
		if time.Now().After(deadline) {
			n, ok := b.Node("/f")
			t.Fatalf("pending re-open did not land: ok=%v data=%q", ok, n.Data)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A zero-byte pending create is a complete append base; capturePendingImage
// rejects size<=0, but the fast path must still serve it (touch; echo x >>
// file before the empty create lands).
func TestPortZeroBytePendingAppend(t *testing.T) {
	b := testbackend.NewBackend()
	var heads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := wbcache.PutWithBaseRevAndMode("/f", nil, 0, staging.PendingNew, 0, 0o644, true); err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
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
	ctx := context.Background()
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/f",
		Flags:  uint32(syscall.O_WRONLY | syscall.O_APPEND),
		Kernel: &gofuse.OpenIn{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Handle == nil {
		t.Fatal("zero-byte pending append returned no handle")
	}
	if got := heads.Load(); got != 0 {
		t.Fatalf("zero-byte pending append HEADs = %d, want 0", got)
	}
	if err := res.Handle.Write(ctx, 0, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if n, ok := b.Node("/f"); ok && string(n.Data) == "x" {
			return
		}
		if time.Now().After(deadline) {
			n, ok := b.Node("/f")
			t.Fatalf("zero-byte append did not land: ok=%v data=%q", ok, n.Data)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A pending-overwrite append opener must adopt the revision the in-flight
// upload publishes. Otherwise its CAS base stays at the pre-upload R and the
// append conflicts with this mount's own R+1.
func TestPortPendingOverwriteAppendAdoptsUploadRevision(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gen, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base"), 4, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	op := &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND)}
	res, ok := wb.openPendingWritable(op)
	if !ok || res.Handle == nil {
		t.Fatal("pending overwrite append did not take the fast path")
	}
	h, ok := res.Handle.(*bufferingHandle)
	if !ok {
		t.Fatalf("handle type = %T", res.Handle)
	}
	if h.baseRev != 1 || h.supersededPendingGen != gen {
		t.Fatalf("before ack: baseRev=%d gen=%d, want 1/%d", h.baseRev, h.supersededPendingGen, gen)
	}
	wb.acknowledgeUploadedCreate("/f", 2, gen, pendingGenCache, gen)
	h.mu.Lock()
	baseRev, supersedes := h.baseRev, h.supersededPendingGen
	h.mu.Unlock()
	if baseRev != 2 {
		t.Fatalf("after ack baseRev = %d, want 2", baseRev)
	}
	if supersedes != gen {
		t.Fatalf("after ack supersedes = %d, want %d", supersedes, gen)
	}
	if meta, ok := wbcache.GetMeta("/f"); !ok || meta.BaseRev != 2 {
		t.Fatalf("pending meta after ack = %+v ok=%v, want base 2", meta, ok)
	}
	// A handle opened AFTER the acknowledgement (the deferred-mode window)
	// must already start from the published revision.
	res, ok = wb.openPendingWritable(op)
	if !ok || res.Handle == nil {
		t.Fatal("post-ack pending overwrite append did not take the fast path")
	}
	h2 := res.Handle.(*bufferingHandle)
	if h2.baseRev != 2 {
		t.Fatalf("post-ack baseRev = %d, want 2", h2.baseRev)
	}
}

// If the append staged a newer pending image before the older upload
// acknowledged, that newer entry is the one that needs rebasing.
func TestPortPendingOverwriteAppendRebasesNewerStage(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gen1, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base"), 4, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	gen2, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base+append"), 11, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	if !wbcache.MarkCacheLineage("/f", gen1, gen2) {
		t.Fatal("mark cache lineage failed")
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	wb.acknowledgeUploadedCreate("/f", 2, gen1, pendingGenCache, gen1)
	if meta, ok := wbcache.GetMeta("/f"); !ok || meta.BaseRev != 2 {
		t.Fatalf("newer staged meta after ack = %+v ok=%v, want base 2", meta, ok)
	}
}

// Cache and pending-index generation counters are independent; a queue
// acknowledgement with a coincidentally equal number must not advance a
// cache-backed handle's base.
func TestPortAckIgnoresMatchingNumberFromOtherTrack(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gen, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base"), 4, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	res, ok := wb.openPendingWritable(&fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND)})
	if !ok {
		t.Fatal("pending overwrite append did not take the fast path")
	}
	h := res.Handle.(*bufferingHandle)
	wb.acknowledgeUploadedCreate("/f", 2, gen, pendingGenQueue, 0)
	h.mu.Lock()
	baseRev := h.baseRev
	h.mu.Unlock()
	if baseRev != 1 {
		t.Fatalf("queue ack changed cache handle baseRev to %d, want 1", baseRev)
	}
}

// A nonexclusive kernel CREATE can lose the negative-lookup race to another
// client, while a truncating kernel CREATE inside a session-created directory
// (unzip, tar, cp) still answers locally from dircache with zero remote HEADs.
func TestPortKernelCreateReconcilesExistingNonexclusive(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("old"))
	b.Seed("/ftrunc", []byte("old-trunc"))
	var heads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	dc := dircache.NewNamespaceCache(10*time.Second, time.Second, 1000)
	terminal.Attach(dc)
	dc.MarkSessionCreatedDir("/uz")
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}
	// Truncating kernel CREATE inside a session-created directory claims
	// asynchronously with 0 HEADs.
	res, err := ch.Dispatch(context.Background(), &fs.Op{
		Kind: fs.OpCreate, Path: "/uz/fresh", Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_RDWR),
		Mode: 0o644, HasMode: true, Kernel: &gofuse.CreateIn{},
	})
	if err != nil {
		t.Fatal(err)
	}
	h, ok := res.Handle.(*bufferingHandle)
	if !ok {
		t.Fatalf("handle type = %T", res.Handle)
	}
	if !h.isNew || h.baseRev != 0 {
		t.Fatalf("async truncating create isNew=%v baseRev=%d, want true/0", h.isNew, h.baseRev)
	}
	if got := heads.Load(); got != 0 {
		t.Fatalf("truncating create probe HEADs = %d, want 0", got)
	}
	_ = h.Release(context.Background())

	// Non-truncating kernel CREATE (O_CREAT|O_RDWR without O_TRUNC) reconciles
	// an existing remote file so its contents and attributes are preserved.
	res2, err := ch.Dispatch(context.Background(), &fs.Op{
		Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_CREAT | syscall.O_RDWR),
		Mode: 0o644, HasMode: true, Kernel: &gofuse.CreateIn{},
	})
	if err != nil {
		t.Fatal(err)
	}
	h2, ok := res2.Handle.(*bufferingHandle)
	if !ok {
		t.Fatalf("handle type = %T", res2.Handle)
	}
	if h2.isNew || h2.baseRev != 1 {
		t.Fatalf("non-truncating create isNew=%v baseRev=%d, want false/1", h2.isNew, h2.baseRev)
	}
	buf := make([]byte, 8)
	n, rerr := h2.Read(context.Background(), 0, buf)
	if rerr != nil || string(buf[:n]) != "old" {
		t.Fatalf("Read existing after non-truncating create = %q, %v; want %q", string(buf[:n]), rerr, "old")
	}
	_ = h2.Release(context.Background())

	// Truncating kernel CREATE against an uncached existing file reconciles
	// onto the existing revision and truncates/replaces it cleanly at fsync.
	res3, err := ch.Dispatch(context.Background(), &fs.Op{
		Kind: fs.OpCreate, Path: "/ftrunc", Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_RDWR),
		Mode: 0o644, HasMode: true, Kernel: &gofuse.CreateIn{},
	})
	if err != nil {
		t.Fatal(err)
	}
	h3, ok := res3.Handle.(*bufferingHandle)
	if !ok {
		t.Fatalf("handle type = %T", res3.Handle)
	}
	if h3.isNew || h3.baseRev != 1 || !h3.trunc {
		t.Fatalf("truncating existing create isNew=%v baseRev=%d trunc=%v, want false/1/true", h3.isNew, h3.baseRev, h3.trunc)
	}
	if err := h3.Sync(context.Background()); err != nil {
		t.Fatalf("truncate-only Sync: %v", err)
	}
	_ = h3.Release(context.Background())
	if node, ok := b.Node("/ftrunc"); !ok || len(node.Data) != 0 {
		t.Fatalf("remote /ftrunc after truncate-only Sync = %q ok=%v, want empty", node.Data, ok)
	}
}

// A second append opener can materialize an intermediate generation G2
// before the G1 upload acknowledges. The acknowledgement must reach that
// descendant handle too, not just the direct G1 opener.
func TestPortPendingAppendAckReachesDescendantHandle(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gen1, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base"), 4, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	a, ok := wb.openPendingWritable(&fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND)})
	if !ok {
		t.Fatal("first opener did not take the fast path")
	}
	// A flush of the first opener would stage G2; model the same metadata
	// directly so the second opener captures G2 while G1 is still in flight.
	gen2, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base+one"), 8, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	if !wbcache.MarkCacheLineage("/f", gen1, gen2) {
		t.Fatal("mark descendant lineage")
	}
	bb, ok := wb.openPendingWritable(&fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND)})
	if !ok {
		t.Fatal("descendant opener did not take the fast path")
	}
	wb.acknowledgeUploadedCreate("/f", 2, gen1, pendingGenCache, gen1)
	for name, res := range map[string]fs.Result{"ancestor": a, "descendant": bb} {
		h := res.Handle.(*bufferingHandle)
		h.mu.Lock()
		baseRev := h.baseRev
		h.mu.Unlock()
		if baseRev != 2 {
			t.Fatalf("%s baseRev after G1 = %d, want 2", name, baseRev)
		}
	}
	// The descendant's own staged generation is the newer parent for its
	// next append; the ancestor handle did not contain G2 and must not move.
	wb.acknowledgeUploadedCreate("/f", 3, gen2, pendingGenCache, gen2)
	bh := bb.Handle.(*bufferingHandle)
	bh.mu.Lock()
	baseRev := bh.baseRev
	bh.mu.Unlock()
	if baseRev != 3 {
		t.Fatalf("descendant baseRev after G2 = %d, want 3", baseRev)
	}
	ah := a.Handle.(*bufferingHandle)
	ah.mu.Lock()
	baseRev = ah.baseRev
	ah.mu.Unlock()
	if baseRev != 2 {
		t.Fatalf("ancestor baseRev after G2 = %d, want 2", baseRev)
	}
}

// O_EXCL must get the server's create arbitration before open(2) returns,
// not a lazy PendingNew that only discovers the conflict at upload time.
func TestPortKernelCreateExclusiveChecksServer(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("old"))
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl})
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
	_, err = ch.Dispatch(context.Background(), &fs.Op{
		Kind: fs.OpCreate, Path: "/f",
		Flags: uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:  0o644, HasMode: true, Kernel: &gofuse.CreateIn{},
	})
	if !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("O_EXCL existing create err = %v, want EEXIST", err)
	}
}

// A cache-derived stage must persist its lineage in the cache field, not
// stamp a cache generation into SupersedesPendingGen where the uploader
// would treat it as a pending-index marker.
func TestPortCacheStageKeepsGenerationSpacesSeparate(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("base"))
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gen1, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base"), 4, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	res, ok := wb.openPendingWritable(&fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND)})
	if !ok {
		t.Fatal("pending overwrite append did not take the fast path")
	}
	h := res.Handle.(*bufferingHandle)
	if err := h.Write(context.Background(), 4, []byte("+x")); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	meta, ok := wbcache.GetMeta("/f")
	if !ok || meta == nil {
		t.Fatal("no staged meta")
	}
	if meta.SupersedesPendingGen != 0 {
		t.Fatalf("cache stage stamped SupersedesPendingGen=%d, want 0", meta.SupersedesPendingGen)
	}
	if meta.CacheLineageGen != gen1 {
		t.Fatalf("cache lineage = %d, want %d", meta.CacheLineageGen, gen1)
	}
	h.mu.Lock()
	ancestors := append([]uint64(nil), h.cacheAncestorGens...)
	h.mu.Unlock()
	if !cacheGenInList(ancestors, meta.Generation) {
		t.Fatalf("handle ancestors = %v, want staged generation %d", ancestors, meta.Generation)
	}
}

// A queue-sourced handle must not accept a cache acknowledgement that only
// shares the number; source is part of the CAS lineage identity.
func TestPortQueueHandleIgnoresCacheGenerationCollision(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	wb, err := New(Options{Policy: PolicyWriteBack, Client: client.New(ts.URL, "")})
	if err != nil {
		t.Fatal(err)
	}
	h := &bufferingHandle{w: wb, path: "/f", baseRev: 1,
		supersededPendingGen: 5, supersededPendingSource: pendingGenQueue}
	wb.track(h)
	wb.acknowledgeUploadedCreate("/f", 2, 5, pendingGenCache, 5)
	h.mu.Lock()
	baseRev := h.baseRev
	h.mu.Unlock()
	if baseRev != 1 {
		t.Fatalf("cache ack advanced queue handle to %d, want 1", baseRev)
	}
}

// A PendingOverwrite fast path must stand down while its upload is in flight:
// the PUT may already be published but not acknowledged.
func TestPortPendingOverwriteOpenWaitsForInflightUpload(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base"), 4, staging.PendingOverwrite, 1, 0o644, true); err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: cl, WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	release := wb.uploader.acquirePath("/f")
	defer release()
	if _, ok := wb.openPendingWritable(&fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND)}); ok {
		t.Fatal("pending overwrite opened while its upload was in flight")
	}
}

// A queue-derived handle that later stages its buffer into the cache must
// still acknowledge that cache image; the queue marker and cache lineage are
// different spaces.
func TestPortQueueHandleAcksItsOwnLaterCacheStage(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	wb, err := New(Options{Policy: PolicyWriteBack, Client: client.New(ts.URL, "")})
	if err != nil {
		t.Fatal(err)
	}
	h := &bufferingHandle{w: wb, path: "/f", baseRev: 1,
		supersededPendingGen: 5, supersededPendingSource: pendingGenQueue,
		cacheLineageGen: 9} // cache image staged by this handle
	wb.track(h)
	wb.acknowledgeUploadedCreate("/f", 2, 9, pendingGenCache, 9)
	h.mu.Lock()
	baseRev := h.baseRev
	h.mu.Unlock()
	if baseRev != 2 {
		t.Fatalf("queue handle did not adopt its own cache stage: baseRev=%d, want 2", baseRev)
	}
}

// Production staging (not a hand-built handle) must install the cache
// generation on a queue-derived handle while keeping the queue marker.
func TestPortQueueStageInstallsCacheLineage(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	defer ts.Close()
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: client.New(ts.URL, ""), WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	buf := writebuffer.NewWriteBuffer("/f", 1<<20, 0)
	if _, err := buf.Write(0, []byte("base")); err != nil {
		t.Fatal(err)
	}
	h := &bufferingHandle{w: wb, path: "/f", baseRev: 1, buf: buf,
		supersededPendingGen: 5, supersededPendingSource: pendingGenQueue}
	wb.track(h)
	if _, err := h.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
		t.Fatal(err)
	}
	meta, ok := wbcache.GetMeta("/f")
	if !ok || meta == nil {
		t.Fatal("no staged metadata")
	}
	h.mu.Lock()
	lineage := h.cacheLineageGen
	h.mu.Unlock()
	if lineage != meta.Generation {
		t.Fatalf("handle cache lineage = %d, meta gen = %d", lineage, meta.Generation)
	}
	if meta.CacheLineageGen != meta.Generation {
		t.Fatalf("meta cache lineage = %d, gen = %d", meta.CacheLineageGen, meta.Generation)
	}
	if meta.SupersedesPendingGen != 5 {
		t.Fatalf("queue supersession marker = %d, want 5", meta.SupersedesPendingGen)
	}
}

// Even after the predecessor's cache entry is removed (uploadOne removes it
// before OnSuccess), the successor's persisted ancestor list must let that
// delayed acknowledgement rebase both the meta and the live handle.
func TestPortAncestorAckSurvivesCacheRemoval(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("base"))
	ts := httptest.NewServer(b)
	defer ts.Close()
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gen1, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base"), 4, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	gen2, _, err := wbcache.PutWithBaseRevAndModeTimings("/f", []byte("base+2"), 6, staging.PendingOverwrite, 1, 0o644, true)
	if err != nil {
		t.Fatal(err)
	}
	if !wbcache.MarkCacheLineage("/f", gen1, gen2) {
		t.Fatal("mark lineage")
	}
	wb, err := New(Options{Policy: PolicyWriteBack, Client: client.New(ts.URL, ""), WriteCache: wbcache})
	if err != nil {
		t.Fatal(err)
	}
	res, ok := wb.openPendingWritable(&fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_WRONLY | syscall.O_APPEND)})
	if !ok {
		t.Fatal("fast path")
	}
	h := res.Handle.(*bufferingHandle)
	if err := h.Write(context.Background(), 6, []byte("+3")); err != nil {
		t.Fatal(err)
	}
	// Simulate uploadOne removing G2's cache entry just before OnSuccess.
	wbcache.Remove("/f")
	if _, err := h.stageToWriteCache(context.Background(), stageFullDurable); err != nil {
		t.Fatal(err)
	}
	wb.acknowledgeUploadedCreate("/f", 2, gen2, pendingGenCache, gen2)
	h.mu.Lock()
	baseRev := h.baseRev
	h.mu.Unlock()
	if baseRev != 2 {
		t.Fatalf("handle base after delayed G2 ack = %d, want 2", baseRev)
	}
	meta, ok := wbcache.GetMeta("/f")
	if !ok || meta.BaseRev != 2 || !cacheGenInList(meta.CacheAncestorGens, gen2) {
		t.Fatalf("successor meta after ack = %+v ok=%v", meta, ok)
	}
}

// Existing-file Write→Flush→Write→Release must not reacquire the upload gate
// that Release already owns.
func TestPortExistingFileReleaseAfterFlushDoesNotDeadlock(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("old"))
	chain, _, _ := newWriteCacheClientStack(t, PolicyWriteBack, b, Options{})
	h := dispatchOpen(t, chain, "/f", uint32(syscall.O_RDWR))
	if err := h.Write(context.Background(), 0, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := h.Write(context.Background(), 0, []byte("newer")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- h.Release(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Release deadlocked after Flush")
	}
}

// An outstanding predecessor must survive more than 64 later stages; the
// ancestor list is bounded by upload completion, not by a fixed count.
func TestPortAncestorListRetainsOutstandingGeneration(t *testing.T) {
	gens := make([]uint64, 0, 100)
	for i := uint64(1); i <= 100; i++ {
		gens = append(gens, i)
	}
	list := mergeCacheAncestorGens(nil, gens...)
	if !cacheGenInList(list, 1) || !cacheGenInList(list, 100) {
		t.Fatalf("ancestor list dropped an outstanding generation: %v", list)
	}
}

// Regression for drive9/fuse/smoke: when a closed overwrite is still in flight
// in WriteBackUploader and a subsequent non-append truncate (`: > file`, sent
// either as OPEN(O_WRONLY)+SETATTR(size=0, fh) or OPEN(O_WRONLY|O_TRUNC))
// stages its 0-byte replacement before the first PUT finishes, the replacement
// must inherit cache lineage so OnSuccess rebases its BaseRev instead of
// leaving a 0-byte conflicted entry stuck in uploader_cached on Drain.
func TestNonAppendTruncateRacesInFlightOverwriteRebasesCleanly(t *testing.T) {
	for _, tc := range []struct {
		name   string
		oTrunc bool
	}{
		{name: "open-then-setattr-zero", oTrunc: false},
		{name: "open-o-trunc", oTrunc: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			b := testbackend.NewBackend()
			b.Seed("/alpha/hard.txt", []byte("initial-seed"))
			entered, allow := make(chan struct{}), make(chan struct{})
			var enteredOnce, allowOnce sync.Once
			unblock := func() { allowOnce.Do(func() { close(allow) }) }
			defer unblock()

			var putCount atomic.Int32
			srv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/alpha/hard.txt") {
					if putCount.Add(1) == 1 {
						enteredOnce.Do(func() { close(entered) })
						select {
						case <-allow:
						case <-ctx.Done():
							return
						}
					}
				}
				b.ServeHTTP(w, r)
			})
			chain, wb := newReviewDrainStack(t, srv, nil)

			// First write ("hardlink-payload") closes and enters its async PUT.
			h1 := dispatchOpen(t, chain, "/alpha/hard.txt", uint32(syscall.O_WRONLY))
			if err := h1.Write(ctx, 0, []byte("hardlink-payload")); err != nil {
				t.Fatal(err)
			}
			if err := h1.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := h1.Release(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("first overwrite PUT did not start")
			}

			// Second open truncates to 0 bytes and closes while PUT #1 is still in flight.
			openFlags := uint32(syscall.O_WRONLY)
			if tc.oTrunc {
				openFlags |= uint32(syscall.O_TRUNC)
			}
			h2 := dispatchOpen(t, chain, "/alpha/hard.txt", openFlags)
			if !tc.oTrunc {
				if _, err := chain.Dispatch(ctx, &fs.Op{
					Kind: fs.OpSetAttr, Path: "/alpha/hard.txt", Size: 0, HasSize: true, Handle: h2,
				}); err != nil {
					t.Fatalf("ftruncate to 0: %v", err)
				}
			}
			if err := h2.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := h2.Release(ctx); err != nil {
				t.Fatal(err)
			}

			unblock()
			if err := wb.Drain(ctx); err != nil {
				t.Fatalf("Drain failed (conflicted entry stranded): %v", err)
			}
			if pending := wb.wbCache.ListPendingMetas(); len(pending) != 0 {
				t.Fatalf("uploader_cached entries stranded after Drain: %+v", pending)
			}
			node, ok := b.Node("/alpha/hard.txt")
			if !ok || len(node.Data) != 0 {
				t.Fatalf("remote /alpha/hard.txt = %q (ok=%v), want 0-byte truncated file", node.Data, ok)
			}
		})
	}
}

// Regression for drive9/fuse/nodefs: when close(2) on replace-old.txt has run
// FUSE_FLUSH (staging PendingNew into wbCache) while asynchronous FUSE_RELEASE
// is still pending in the kernel, a rename(replace-new.txt, replace-old.txt)
// marks the old handle unlinked and must retire its pre-rename wbCache entry
// rather than leaving an unsubmitted snapshot stranded in uploader_cached.
func TestRenameOverFlushedTargetBeforeReleaseRetiresWriteBackCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	chain, wb := newReviewDrainStack(t, b, nil)

	resOld, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/nodefs/replace-old.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	hOld := resOld.Handle
	if err := hOld.Write(ctx, 0, []byte("old\n")); err != nil {
		t.Fatal(err)
	}
	if err := hOld.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	resNew, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/nodefs/replace-new.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	hNew := resNew.Handle
	if err := hNew.Write(ctx, 0, []byte("new\n")); err != nil {
		t.Fatal(err)
	}
	if err := hNew.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := hNew.Release(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpRename, Path: "/nodefs/replace-new.txt", Path2: "/nodefs/replace-old.txt",
	}); err != nil {
		t.Fatalf("rename replace-new -> replace-old: %v", err)
	}

	// Asynchronous kernel FUSE_RELEASE arrives after rename completed.
	if err := hOld.Release(ctx); err != nil {
		t.Fatal(err)
	}

	rres, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/nodefs/replace-old.txt", Flags: uint32(syscall.O_RDONLY),
	})
	if err != nil {
		t.Fatalf("reopen replace-old: %v", err)
	}
	buf := make([]byte, 16)
	n, _ := rres.Handle.Read(ctx, 0, buf)
	_ = rres.Handle.Release(ctx)
	if string(buf[:n]) != "new\n" {
		t.Fatalf("read after rename = %q, want %q", string(buf[:n]), "new\n")
	}

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
	}
	node, ok := b.Node("/nodefs/replace-old.txt")
	if !ok || string(node.Data) != "new\n" {
		t.Fatalf("remote replace-old.txt = %q (ok=%v), want %q", node.Data, ok, "new\n")
	}
}

func TestRenameTargetChmodDuringInFlightRenameRetiresWriteBackCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	enteredRename, allowRename := make(chan struct{}), make(chan struct{})
	var enteredOnce, allowOnce sync.Once
	unblock := func() { allowOnce.Do(func() { close(allowRename) }) }
	defer unblock()

	srv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "rename") {
			enteredOnce.Do(func() { close(enteredRename) })
			select {
			case <-allowRename:
			case <-ctx.Done():
				return
			}
		}
		b.ServeHTTP(w, r)
	})
	chain, wb := newReviewDrainStack(t, srv, nil)

	resOld, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/dst",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resOld.Handle.Write(ctx, 0, []byte("old\n")); err != nil {
		t.Fatal(err)
	}
	if err := resOld.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	resNew, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/src",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resNew.Handle.Write(ctx, 0, []byte("new\n")); err != nil {
		t.Fatal(err)
	}
	if err := resNew.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := resNew.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}

	renameDone := make(chan error, 1)
	go func() {
		_, rerr := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/src", Path2: "/dst"})
		renameDone <- rerr
	}()

	select {
	case <-enteredRename:
	case <-ctx.Done():
		t.Fatal("rename RPC did not enter server")
	}

	// While remote rename is in flight, async FUSE_RELEASE untracks hOld and a
	// concurrent chmod bumps WriteBackMeta.Generation via UpdateMode.
	if err := resOld.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpSetAttr, Path: "/dst", Mode: 0o600, HasMode: true,
	}); err != nil {
		t.Fatalf("chmod during in-flight rename: %v", err)
	}

	unblock()
	if err := <-renameDone; err != nil {
		t.Fatalf("rename failed: %v", err)
	}

	rres, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/dst", Flags: uint32(syscall.O_RDONLY),
	})
	if err != nil {
		t.Fatalf("reopen /dst: %v", err)
	}
	buf := make([]byte, 16)
	n, _ := rres.Handle.Read(ctx, 0, buf)
	_ = rres.Handle.Release(ctx)
	if string(buf[:n]) != "new\n" {
		t.Fatalf("read /dst after rename = %q, want %q", string(buf[:n]), "new\n")
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
	}

	// Verify RemoveIfPutGeneration preserves a brand-new Put installed after the
	// pre-rename snapshot while retiring a descendant whose Generation was bumped
	// by UpdateMode.
	if err := wb.wbCache.PutWithBaseRevAndMode("/fresh", []byte("v1"), 2, staging.PendingNew, 0, 0o644, false); err != nil {
		t.Fatal(err)
	}
	m1, ok := wb.wbCache.GetMeta("/fresh")
	if !ok {
		t.Fatal("missing /fresh meta")
	}
	oldPutGen := m1.PutGen()
	if err := wb.wbCache.PutWithBaseRevAndMode("/fresh", []byte("v2"), 2, staging.PendingNew, 0, 0o644, false); err != nil {
		t.Fatal(err)
	}
	if wb.wbCache.RemoveIfPutGeneration("/fresh", oldPutGen) {
		t.Fatal("RemoveIfPutGeneration removed a newer Put incarnation")
	}
	if data, ok := wb.wbCache.Get("/fresh"); !ok || string(data) != "v2" {
		t.Fatalf("/fresh after stale RemoveIfPutGeneration = %q (ok=%v), want v2", data, ok)
	}
	if err := wb.wbCache.UpdateMode("/fresh", 0o600); err != nil {
		t.Fatal(err)
	}
	m2, ok := wb.wbCache.GetMeta("/fresh")
	if !ok || m2.Generation <= m1.Generation {
		t.Fatalf("expected UpdateMode to advance Generation, got %+v", m2)
	}
	if !wb.wbCache.RemoveIfPutGeneration("/fresh", m2.PutGen()) {
		t.Fatal("RemoveIfPutGeneration failed to retire current PutGen after UpdateMode")
	}
}

func TestFailedRenameAndDirRenameSubmitWithOpenReader(t *testing.T) {
	t.Run("failed-rename-rollback-with-open-reader", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		enteredRename, allowRename := make(chan struct{}), make(chan struct{})
		var enteredOnce, allowOnce sync.Once
		unblock := func() { allowOnce.Do(func() { close(allowRename) }) }
		defer unblock()

		srv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "rename") {
				enteredOnce.Do(func() { close(enteredRename) })
				select {
				case <-allowRename:
				case <-ctx.Done():
					return
				}
				http.Error(w, "rename unavailable", http.StatusServiceUnavailable)
				return
			}
			b.ServeHTTP(w, r)
		})
		chain, wb := newReviewDrainStack(t, srv, nil)

		resOld, err := chain.Dispatch(ctx, &fs.Op{
			Kind: fs.OpCreate, Path: "/dst",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resOld.Handle.Write(ctx, 0, []byte("old\n")); err != nil {
			t.Fatal(err)
		}
		if err := resOld.Handle.Flush(ctx); err != nil {
			t.Fatal(err)
		}

		// Open an O_RDONLY handle over /dst's pending overlay so w.live tracks a
		// non-staging reader on /dst across the failed rename rollback.
		resRead, err := chain.Dispatch(ctx, &fs.Op{
			Kind: fs.OpCreate, Path: "/dst", Flags: uint32(syscall.O_RDONLY),
		})
		if err != nil {
			t.Fatal(err)
		}

		resSrc, err := chain.Dispatch(ctx, &fs.Op{
			Kind: fs.OpCreate, Path: "/src",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resSrc.Handle.Write(ctx, 0, []byte("new\n")); err != nil {
			t.Fatal(err)
		}
		if err := resSrc.Handle.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := resSrc.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}

		renameDone := make(chan error, 1)
		go func() {
			_, rerr := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/src", Path2: "/dst"})
			renameDone <- rerr
		}()

		select {
		case <-enteredRename:
		case <-ctx.Done():
			t.Fatal("rename RPC did not enter server")
		}

		// Writer closes while marked unlinked during the in-flight rename.
		if err := resOld.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}

		unblock()
		if err := <-renameDone; err == nil {
			t.Fatal("expected rename failure")
		}
		if err := resRead.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		node, ok := b.Node("/dst")
		if !ok || string(node.Data) != "old\n" {
			t.Fatalf("remote /dst after failed rename = %q (ok=%v), want %q", node.Data, ok, "old\n")
		}
	})

	t.Run("failed-rename-rollback-during-inner-release", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		b.Seed("/dst", []byte("seed"))
		enteredRename, allowRename := make(chan struct{}), make(chan struct{})
		var enteredOnce, allowOnce sync.Once
		unblockRename := func() { allowOnce.Do(func() { close(allowRename) }) }
		defer unblockRename()

		srv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "rename") {
				enteredOnce.Do(func() { close(enteredRename) })
				select {
				case <-allowRename:
				case <-ctx.Done():
					return
				}
				http.Error(w, "rename unavailable", http.StatusServiceUnavailable)
				return
			}
			b.ServeHTTP(w, r)
		})
		chain, wb := newReviewDrainStack(t, srv, nil)

		resOld := dispatchOpen(t, chain, "/dst", uint32(syscall.O_WRONLY|syscall.O_TRUNC))
		bhOld := writebackHandleOf(resOld)
		inner := bhOld.inner
		enteredInnerRelease, allowInnerRelease := make(chan struct{}), make(chan struct{})
		var innerOnce, allowInnerOnce sync.Once
		unblockInner := func() { allowInnerOnce.Do(func() { close(allowInnerRelease) }) }
		defer unblockInner()
		bhOld.inner = releaseBlockingHandle{
			Handle: inner,
			onRelease: func() {
				innerOnce.Do(func() { close(enteredInnerRelease) })
				<-allowInnerRelease
			},
		}

		if err := resOld.Write(ctx, 0, []byte("old-updated\n")); err != nil {
			t.Fatal(err)
		}
		if err := resOld.Flush(ctx); err != nil {
			t.Fatal(err)
		}

		resSrc, err := chain.Dispatch(ctx, &fs.Op{
			Kind: fs.OpCreate, Path: "/src",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := resSrc.Handle.Write(ctx, 0, []byte("new\n")); err != nil {
			t.Fatal(err)
		}
		if err := resSrc.Handle.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := resSrc.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}

		renameDone := make(chan error, 1)
		go func() {
			_, rerr := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/src", Path2: "/dst"})
			renameDone <- rerr
		}()
		<-enteredRename

		// Pause hOld inside hOld.inner.Release(ctx), after skipping Submit (because
		// unlinked==true) and before defer untrackAndLast removes hOld from w.live.
		releaseDone := make(chan error, 1)
		go func() {
			releaseDone <- resOld.Release(ctx)
		}()
		<-enteredInnerRelease

		// Let the rename fail and roll back while hOld is still tracked in w.live.
		unblockRename()
		if err := <-renameDone; err == nil {
			t.Fatal("expected rename failure")
		}
		unblockInner()
		if err := <-releaseDone; err != nil {
			t.Fatal(err)
		}

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		node, ok := b.Node("/dst")
		if !ok || string(node.Data) != "old-updated\n" {
			t.Fatalf("remote /dst = %q (ok=%v), want %q", node.Data, ok, "old-updated\n")
		}
	})

	t.Run("dir-rename-pending-with-open-reader", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		chain, wb := newReviewDrainStack(t, b, nil)
		if wb.queue != nil {
			wb.queue.DrainAll()
			wb.queue = nil
		}

		if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/d1", Mode: 0o755}); err != nil {
			t.Fatal(err)
		}
		if err := wb.wbCache.PutWithBaseRevAndMode("/d1/child.txt", []byte("child-v2\n"), 9, staging.PendingNew, 0, 0o644, false); err != nil {
			t.Fatal(err)
		}
		resRead, err := chain.Dispatch(ctx, &fs.Op{
			Kind: fs.OpCreate, Path: "/d1/child.txt", Flags: uint32(syscall.O_RDONLY),
		})
		if err != nil {
			t.Fatal(err)
		}

		if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/d1", Path2: "/d2"}); err != nil {
			t.Fatalf("dir rename /d1 -> /d2: %v", err)
		}
		if err := resRead.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}

		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		node, ok := b.Node("/d2/child.txt")
		if !ok || string(node.Data) != "child-v2\n" {
			t.Fatalf("remote /d2/child.txt = %q (ok=%v), want %q", node.Data, ok, "child-v2\n")
		}
	})
}

func TestOverlappingMarkUnlinkedSnapshotWaitsOnInFlightReleaseSubmit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	chain, wb := newReviewDrainStack(t, b, nil)

	res, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/overlap.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	bh := writebackHandleOf(res.Handle)
	if bh == nil {
		t.Fatal("expected bufferingHandle")
	}

	submitGate := make(chan struct{})
	bh.mu.Lock()
	bh.submitDone = submitGate
	bh.mu.Unlock()

	firstEntered := make(chan struct{})
	firstDone := make(chan struct{})
	go func() {
		close(firstEntered)
		_, _ = wb.markUnlinkedSnapshot("/overlap.txt", false)
		close(firstDone)
	}()
	<-firstEntered

	// Wait until the first caller has flipped bh.unlinked = true and is blocked
	// waiting on submitGate.
	deadline := time.Now().Add(2 * time.Second)
	for {
		bh.mu.Lock()
		unlinked := bh.unlinked
		bh.mu.Unlock()
		if unlinked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first markUnlinkedSnapshot did not flip unlinked")
		}
		time.Sleep(time.Millisecond)
	}

	secondDone := make(chan struct{})
	go func() {
		_, _ = wb.markUnlinkedSnapshot("/overlap.txt", false)
		close(secondDone)
	}()

	select {
	case <-secondDone:
		t.Fatal("second overlapping markUnlinkedSnapshot returned before submitDone closed")
	case <-time.After(30 * time.Millisecond):
	}

	bh.mu.Lock()
	bh.submitDone = nil
	bh.mu.Unlock()
	close(submitGate)

	select {
	case <-firstDone:
	case <-ctx.Done():
		t.Fatal("first markUnlinkedSnapshot did not complete")
	}
	select {
	case <-secondDone:
	case <-ctx.Done():
		t.Fatal("second markUnlinkedSnapshot did not complete")
	}
	_ = res.Handle.Release(ctx)
}

func TestWaitQueuedOrActiveDoesNotReturnEarlyDuringDrainAll(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	enteredFirst, allowFirst := make(chan struct{}), make(chan struct{})
	var enteredOnce, allowOnce sync.Once
	unblock := func() { allowOnce.Do(func() { close(allowFirst) }) }
	defer unblock()

	var writeReqs atomic.Int32
	srv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodPut || r.Method == http.MethodPost) && writeReqs.Add(1) == 1 {
			enteredOnce.Do(func() { close(enteredFirst) })
			select {
			case <-allowFirst:
			case <-ctx.Done():
				return
			}
		}
		b.ServeHTTP(w, r)
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	cli := client.New(ts.URL, "test-key")
	cacheDir := t.TempDir()
	cache, err := staging.NewWriteBackCache(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	up := NewWriteBackUploader(cli, cache, 1)
	defer up.DrainAll()

	if err := cache.PutWithBaseRev("/first.txt", []byte("one"), 3, staging.PendingNew, 0); err != nil {
		t.Fatal(err)
	}
	if err := cache.PutWithBaseRev("/second.txt", []byte("two"), 3, staging.PendingNew, 0); err != nil {
		t.Fatal(err)
	}
	up.Submit("/first.txt")
	select {
	case <-enteredFirst:
	case <-ctx.Done():
		t.Fatal("first upload did not enter PUT")
	}
	up.Submit("/second.txt")

	drainStarted := make(chan struct{})
	drainDone := make(chan struct{})
	go func() {
		close(drainStarted)
		up.DrainAll()
		close(drainDone)
	}()
	<-drainStarted
	for !up.stopped.Load() {
		if time.Now().After(time.Now().Add(time.Second)) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	waitDone := make(chan struct{})
	go func() {
		up.WaitQueuedOrActive("/second.txt")
		close(waitDone)
	}()

	select {
	case <-waitDone:
		t.Fatal("WaitQueuedOrActive(/second.txt) returned early while /second.txt was still queued during DrainAll")
	case <-time.After(30 * time.Millisecond):
	}

	unblock()
	select {
	case <-waitDone:
	case <-ctx.Done():
		t.Fatal("WaitQueuedOrActive(/second.txt) did not finish after unblock")
	}
	select {
	case <-drainDone:
	case <-ctx.Done():
		t.Fatal("DrainAll did not finish")
	}
	if node, ok := b.Node("/second.txt"); !ok || string(node.Data) != "two" {
		t.Fatalf("remote /second.txt = %q (ok=%v), want %q", node.Data, ok, "two")
	}
}

func TestRenameOverBatchQueuedTargetWaitsBeforeRemoteRename(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	chain, wb := newReviewDrainStack(t, b, nil)
	wb.uploader.ConfigureBatchWrite(80*time.Millisecond, 8, 1<<20)

	resOld, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/nodefs/replace-old.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resOld.Handle.Write(ctx, 0, []byte("old\n")); err != nil {
		t.Fatal(err)
	}
	if err := resOld.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := resOld.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}

	resNew, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpCreate, Path: "/nodefs/replace-new.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY), Mode: 0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := resNew.Handle.Write(ctx, 0, []byte("new\n")); err != nil {
		t.Fatal(err)
	}
	if err := resNew.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := chain.Dispatch(ctx, &fs.Op{
		Kind: fs.OpRename, Path: "/nodefs/replace-new.txt", Path2: "/nodefs/replace-old.txt",
	}); err != nil {
		t.Fatalf("rename replace-new -> replace-old: %v", err)
	}
	if err := resNew.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
	}
	node, ok := b.Node("/nodefs/replace-old.txt")
	if !ok || string(node.Data) != "new\n" {
		t.Fatalf("remote replace-old.txt = %q (ok=%v), want %q", node.Data, ok, "new\n")
	}
}

type releaseBlockingHandle struct {
	fs.Handle
	onRelease func()
}

func (r releaseBlockingHandle) Release(ctx context.Context) error {
	if r.onRelease != nil {
		r.onRelease()
	}
	if r.Handle != nil {
		return r.Handle.Release(ctx)
	}
	return nil
}

func TestReadOpenFlushRacesWriterCloseDoesNotStrandZeroByteCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	t.Cleanup(ts.Close)
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{
		Policy:      PolicyWriteBack,
		Client:      cl,
		Staging:     mustStaging(t),
		WriteCache:  wbcache,
		LazyStaging: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	wb.wbCacheMaxBytes = 32 * 1024
	if err := wb.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chain, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte("s"), 64*1024)

	// 1. Deterministic reproduction of a late internal Flush/stageToWriteCache
	// arriving on a writer handle after Flush bypassed wbCache to the commit
	// queue, Release discarded h.buf, and the queue finished landing.
	resW, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/nodefs/small-stream.bin",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
		Mode:  0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	writer := writebackHandleOf(resW.Handle)
	if err := resW.Handle.Write(ctx, 0, payload); err != nil {
		t.Fatal(err)
	}
	if err := resW.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := resW.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("initial Drain: %v", err)
	}
	if err := writer.Flush(ctx); err != nil {
		t.Fatalf("late internal Flush on closed writer: %v", err)
	}
	if err := writer.DrainFlush(ctx); err != nil {
		t.Fatalf("late DrainFlush on closed writer: %v", err)
	}
	if snap, err := writer.stageToWriteCache(ctx, stageV1Ladder); err != nil || snap != nil {
		t.Fatalf("late stageToWriteCache on closed writer = (%v, %v), want (nil, nil)", snap, err)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("DrainPending after late Flush = (%q, %d), want empty", reason, count)
	}

	// 2. Deterministic barrier-forced mid-Flush / mid-Release overlap: hold
	// pathLocks("/nodefs/barrier-stream.bin") while the writer enters Flush,
	// queue an O_RDONLY open (which calls writer.Flush) and writer.Release
	// concurrently behind the active Flush, then release the barrier so all
	// three overlap directly across the staging/close handoff.
	{
		const barrierPath = "/nodefs/barrier-stream.bin"
		openRes, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  barrierPath,
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		bh := writebackHandleOf(openRes.Handle)
		if err := openRes.Handle.Write(ctx, 0, payload); err != nil {
			t.Fatal(err)
		}
		rawUnlock := wb.pathLocks.lock(barrierPath)
		var unlockOnce sync.Once
		releaseBarrier := func() { unlockOnce.Do(rawUnlock) }
		defer releaseBarrier()
		flushDone := make(chan error, 1)
		go func() {
			flushDone <- openRes.Handle.Flush(ctx)
		}()
		waitFlushMuHeld(t, bh)
		releaseAtGate := make(chan struct{})
		readFlushAtGate := make(chan struct{})
		var releaseGateOnce, readGateOnce sync.Once
		installTestGateHook(t, wb, func(gate string) {
			switch gate {
			case "release:flushMu":
				releaseGateOnce.Do(func() { close(releaseAtGate) })
			case "flush:flushMu":
				readGateOnce.Do(func() { close(readFlushAtGate) })
			}
		})
		releaseDone := make(chan error, 1)
		go func() {
			releaseDone <- openRes.Handle.Release(ctx)
		}()
		readDone := make(chan error, 1)
		go func() {
			rdRes, rerr := chain.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  barrierPath,
				Flags: uint32(syscall.O_RDONLY),
			})
			if rerr != nil {
				readDone <- rerr
				return
			}
			if rdRes.Handle != nil {
				if ferr := rdRes.Handle.Flush(ctx); ferr != nil {
					_ = rdRes.Handle.Release(ctx)
					readDone <- ferr
					return
				}
				if cerr := rdRes.Handle.Release(ctx); cerr != nil {
					readDone <- cerr
					return
				}
			}
			readDone <- nil
		}()
		select {
		case <-releaseAtGate:
		case <-ctx.Done():
			t.Fatal("Release contender did not reach flushMu gate")
		}
		select {
		case <-readFlushAtGate:
		case <-ctx.Done():
			t.Fatal("reader contender did not reach flushMu gate")
		}
		wb.testGateHook.Store(nil)
		releaseBarrier()
		if err := <-flushDone; err != nil {
			t.Fatalf("barrier writer Flush: %v", err)
		}
		if err := <-releaseDone; err != nil {
			t.Fatalf("barrier writer Release: %v", err)
		}
		if err := <-readDone; err != nil {
			t.Fatalf("barrier reader workflow: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("barrier Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("barrier DrainPending = (%q, %d), want empty", reason, count)
		}
	}

	// 3. Concurrent race loop: Node.js WriteStream emits 'finish' before
	// closing its fd while ReadStream opens O_RDONLY (calling h.Flush on
	// w.handleFor(path)) concurrently with FUSE_FLUSH + FUSE_RELEASE.
	for i := 0; i < 25; i++ {
		p := fmt.Sprintf("/nodefs/stream-%d.bin", i)
		openRes, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  p,
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := openRes.Handle.Write(ctx, 0, payload); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if ferr := openRes.Handle.Flush(ctx); ferr != nil {
				t.Errorf("Flush(%s): %v", p, ferr)
			}
			if rerr := openRes.Handle.Release(ctx); rerr != nil {
				t.Errorf("Release(%s): %v", p, rerr)
			}
		}()
		go func() {
			defer wg.Done()
			rdRes, rerr := chain.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  p,
				Flags: uint32(syscall.O_RDONLY),
			})
			if rerr != nil {
				t.Errorf("read Open(%s): %v", p, rerr)
				return
			}
			if rdRes.Handle != nil {
				if ferr := rdRes.Handle.Flush(ctx); ferr != nil {
					t.Errorf("read Flush(%s): %v", p, ferr)
				}
				if cerr := rdRes.Handle.Release(ctx); cerr != nil {
					t.Errorf("read Release(%s): %v", p, cerr)
				}
			}
		}()
		wg.Wait()
	}

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("final Drain: %v", err)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("final DrainPending = (%q, %d), want empty", reason, count)
	}
	_, _, _, _, _, _, _, _, uCached, uCachedBytes := wb.DrainSnapshot()
	if uCached != 0 || uCachedBytes != 0 {
		t.Fatalf("DrainSnapshot uploaderCached=%d bytes=%d, want 0/0", uCached, uCachedBytes)
	}
}

func TestReadOnlyOpenDoesNotShadowWriterOrSwallowChmod(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	chain, wb := newReviewDrainStack(t, b, nil)

	resW, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/nodefs/mode.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
		Mode:  0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	writer := writebackHandleOf(resW.Handle)
	if err := resW.Handle.Write(ctx, 0, []byte("mode\n")); err != nil {
		t.Fatal(err)
	}

	resR, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/nodefs/mode.txt",
		Flags: uint32(syscall.O_RDONLY),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := wb.handleFor("/nodefs/mode.txt"); got != writer {
		t.Fatalf("handleFor(/nodefs/mode.txt) after O_RDONLY open = %p, want writer %p", got, writer)
	}

	if err := resW.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := resW.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatal(err)
	}

	// While resR (O_RDONLY) is still open, a path chmod must queue/apply via
	// the remote writeback track rather than deferring onto the clean reader
	// handle (so Drain lands it even before the reader closes).
	if _, err := chain.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/nodefs/mode.txt",
		Mode:    0o600,
		HasMode: true,
		Size:    -1,
	}); err != nil {
		t.Fatalf("chmod with open reader: %v", err)
	}
	reader := writebackHandleOf(resR.Handle)
	reader.mu.Lock()
	readerHasPendingMode := reader.hasPendingMode
	reader.mu.Unlock()
	if readerHasPendingMode {
		t.Fatal("O_RDONLY handle unexpectedly absorbed path chmod into pendingMode")
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain while reader still open: %v", err)
	}
	if err := resR.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	node, ok := b.Node("/nodefs/mode.txt")
	if !ok || node.Mode&0o777 != 0o600 {
		t.Fatalf("remote mode = %o (ok=%v), want 0600", node.Mode, ok)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
	}
}

func TestStageAndEnqueueRetiresCacheSnapshotAfterChmodGenBump(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	t.Cleanup(ts.Close)
	cl := client.New(ts.URL, "")
	wbcache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wb, err := New(Options{
		Policy:     PolicyWriteBack,
		Client:     cl,
		Staging:    mustStaging(t),
		WriteCache: wbcache,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wb.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chain, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	res, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/nodefs/large-copy.bin",
		Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY),
		Mode:  0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Stage a 0-byte snapshot into wbCache (e.g. ftruncate(0) + internal Flush),
	// bump Generation via chmod (preserving PutGeneration), then grow and Sync
	// so commitLocked -> stageAndEnqueueOpt retires the superseded cache entry.
	if _, err := chain.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/nodefs/large-copy.bin",
		Handle:  res.Handle,
		Size:    0,
		HasSize: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := chain.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/nodefs/large-copy.bin",
		Handle:  res.Handle,
		Mode:    0o600,
		HasMode: true,
		Size:    -1,
	}); err != nil {
		t.Fatal(err)
	}
	large := bytes.Repeat([]byte("x"), 64*1024)
	if err := res.Handle.Write(ctx, 0, large); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
	}
	node, ok := b.Node("/nodefs/large-copy.bin")
	if !ok || len(node.Data) != len(large) {
		t.Fatalf("remote /nodefs/large-copy.bin len=%d (ok=%v), want %d", len(node.Data), ok, len(large))
	}
}

func TestReleaseCommitLockedBlocksConcurrentFlushAndDrainFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	enteredPut := make(chan struct{})
	allowPut := make(chan struct{})
	var closeAllow sync.Once
	unblockPut := func() { closeAllow.Do(func() { close(allowPut) }) }
	defer unblockPut()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/release-barrier.txt" {
			select {
			case <-enteredPut:
			default:
				close(enteredPut)
			}
			select {
			case <-allowPut:
			case <-ctx.Done():
				http.Error(w, "canceled", http.StatusRequestTimeout)
				return
			}
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	cl := client.New(ts.URL, "")
	wb, err := New(Options{Policy: PolicyCloseSync, Client: cl})
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chain, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	res, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/release-barrier.txt",
		Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
		Mode:  0o644, HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := writebackHandleOf(res.Handle)
	if err := h.Write(ctx, 0, []byte("must-land-before-barriers")); err != nil {
		t.Fatal(err)
	}

	releaseDone := make(chan error, 1)
	go func() {
		releaseDone <- h.Release(ctx)
	}()
	select {
	case <-enteredPut:
	case <-ctx.Done():
		t.Fatal("Release did not enter inline PUT")
	}

	flushAtGate := make(chan struct{})
	drainAtGate := make(chan struct{})
	var flushGateOnce, drainGateOnce sync.Once
	installTestGateHook(t, wb, func(gate string) {
		switch gate {
		case "flush:flushMu":
			flushGateOnce.Do(func() { close(flushAtGate) })
		case "drain:flushMu":
			drainGateOnce.Do(func() { close(drainAtGate) })
		}
	})
	flushDone := make(chan error, 1)
	go func() {
		flushDone <- h.Flush(ctx)
	}()
	drainDone := make(chan error, 1)
	go func() {
		drainDone <- h.DrainFlush(ctx)
	}()
	select {
	case <-flushAtGate:
	case <-ctx.Done():
		t.Fatal("Flush contender did not reach flushMu gate")
	}
	select {
	case <-drainAtGate:
	case <-ctx.Done():
		t.Fatal("DrainFlush contender did not reach flushMu gate")
	}
	waitFlushMuHeld(t, h)

	select {
	case err := <-flushDone:
		_, exists := b.Node("/release-barrier.txt")
		t.Fatalf("concurrent Flush returned (%v) before Release commitLocked finished (remoteExists=%v)", err, exists)
	case err := <-drainDone:
		_, exists := b.Node("/release-barrier.txt")
		t.Fatalf("concurrent DrainFlush returned (%v) before Release commitLocked finished (remoteExists=%v)", err, exists)
	default:
	}

	unblockPut()
	if err := <-releaseDone; err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := <-flushDone; err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := <-drainDone; err != nil {
		t.Fatalf("DrainFlush: %v", err)
	}
	node, ok := b.Node("/release-barrier.txt")
	if !ok || string(node.Data) != "must-land-before-barriers" {
		t.Fatalf("remote /release-barrier.txt = %q (ok=%v), want %q", node.Data, ok, "must-land-before-barriers")
	}
}

func TestDrainFlushSynchronizesWithConcurrentWritebackFlushAndDebounce(t *testing.T) {
	t.Run("drainflush-vs-writecache-flush", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		chain, wb := newReviewDrainStack(t, b, nil)

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/drain-race.txt",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("drain-flush-race")); err != nil {
			t.Fatal(err)
		}

		// Hold wbCache's per-path lock so h.Flush blocks mid-stageToWriteCache
		// while DrainFlush contends on flushMu right behind it.
		pl := wb.wbCache.AcquirePathLock("/drain-race.txt")
		var unlockOnce sync.Once
		releaseCacheLock := func() { unlockOnce.Do(func() { wb.wbCache.ReleasePathLock("/drain-race.txt", pl) }) }
		defer releaseCacheLock()
		flushDone := make(chan error, 1)
		go func() {
			flushDone <- h.Flush(ctx)
		}()
		waitFlushMuHeld(t, h)
		drainAtGate := make(chan struct{})
		var drainGateOnce sync.Once
		installTestGateHook(t, wb, func(gate string) {
			if gate == "drain:flushMu" {
				drainGateOnce.Do(func() { close(drainAtGate) })
			}
		})
		drainDone := make(chan error, 1)
		go func() {
			drainDone <- wb.Drain(ctx)
		}()
		select {
		case <-drainAtGate:
		case <-ctx.Done():
			t.Fatal("Drain contender did not reach flushMu gate")
		}
		releaseCacheLock()

		if err := <-flushDone; err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := <-drainDone; err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		node, ok := b.Node("/drain-race.txt")
		if !ok || string(node.Data) != "drain-flush-race" {
			t.Fatalf("remote /drain-race.txt = %q (ok=%v), want %q", node.Data, ok, "drain-flush-race")
		}
		if err := h.Release(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("drainflush-vs-release-writecache-refresh", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		chain, wb := newReviewDrainStack(t, b, nil)

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/drain-release-race.txt",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("v1")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := h.Write(ctx, 0, []byte("v2-final")); err != nil {
			t.Fatal(err)
		}

		// Hold wbCache's path lock while Release enters stageToWriteCache
		// (h.releasing == true, h.stagedToCache == false, h.closed == false),
		// then invoke DrainFlush concurrently so it must wait on flushMu rather
		// than racing commitLocked against Release's cache refresh + Submit.
		pl := wb.wbCache.AcquirePathLock("/drain-release-race.txt")
		var unlockOnce sync.Once
		releaseCacheLock := func() { unlockOnce.Do(func() { wb.wbCache.ReleasePathLock("/drain-release-race.txt", pl) }) }
		defer releaseCacheLock()
		releaseDone := make(chan error, 1)
		go func() {
			releaseDone <- h.Release(ctx)
		}()
		waitFlushMuHeld(t, h)
		drainAtGate := make(chan struct{})
		var drainGateOnce sync.Once
		installTestGateHook(t, wb, func(gate string) {
			if gate == "drain:flushMu" {
				drainGateOnce.Do(func() { close(drainAtGate) })
			}
		})
		drainFlushDone := make(chan error, 1)
		go func() {
			drainFlushDone <- h.DrainFlush(ctx)
		}()
		select {
		case <-drainAtGate:
		case <-ctx.Done():
			t.Fatal("DrainFlush contender did not reach flushMu gate")
		}
		select {
		case err := <-drainFlushDone:
			t.Fatalf("DrainFlush returned (%v) while Release held flushMu", err)
		default:
		}
		releaseCacheLock()

		if err := <-releaseDone; err != nil {
			t.Fatalf("Release: %v", err)
		}
		if err := <-drainFlushDone; err != nil {
			t.Fatalf("DrainFlush: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		node, ok := b.Node("/drain-release-race.txt")
		if !ok || string(node.Data) != "v2-final" {
			t.Fatalf("remote /drain-release-race.txt = %q (ok=%v), want %q", node.Data, ok, "v2-final")
		}
	})

	t.Run("debounced-flush-after-release-does-not-reschedule", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		wb, err := New(Options{
			Policy:        PolicyWriteBack,
			Client:        cl,
			Staging:       mustStaging(t),
			FlushDebounce: 80 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		terminal, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		chain, err := fs.NewChain(wb, terminal)
		if err != nil {
			t.Fatal(err)
		}

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/debounced.txt",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("debounced-payload")); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if rerr := h.Release(ctx); rerr != nil {
				t.Errorf("Release: %v", rerr)
			}
		}()
		go func() {
			defer wg.Done()
			if ferr := h.Flush(ctx); ferr != nil {
				t.Errorf("Flush: %v", ferr)
			}
		}()
		wg.Wait()
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
	})
}

type recordingMigratedHandle struct {
	mu                sync.Mutex
	flushCalls        int
	releaseCalls      int
	flushAfterRelease int
	lastFlushCtxErr   error
	onFlush           func()
}

func (m *recordingMigratedHandle) Read(context.Context, int64, []byte) (int, error) { return 0, nil }
func (m *recordingMigratedHandle) Write(context.Context, int64, []byte) error       { return nil }
func (m *recordingMigratedHandle) Sync(context.Context) error                       { return nil }
func (m *recordingMigratedHandle) Flush(ctx context.Context) error {
	if m.onFlush != nil {
		m.onFlush()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.flushCalls++
	m.lastFlushCtxErr = ctx.Err()
	if m.releaseCalls > 0 {
		m.flushAfterRelease++
	}
	return ctx.Err()
}
func (m *recordingMigratedHandle) Release(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.releaseCalls++
	return nil
}

func TestMigratedHandleNeverFlushesAfterReleaseAndPreservesCallerContext(t *testing.T) {
	t.Run("no-post-release-flush-and-active-flush-gates-release", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		chain, wb := newReviewDrainStack(t, b, nil)
		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/migrated.bin",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)

		enteredFlush := make(chan struct{})
		allowFlush := make(chan struct{})
		var once sync.Once
		var releaseOnce sync.Once
		releaseGate := func() { releaseOnce.Do(func() { close(allowFlush) }) }
		defer releaseGate()
		rec := &recordingMigratedHandle{
			onFlush: func() {
				once.Do(func() {
					close(enteredFlush)
					<-allowFlush
				})
			},
		}
		h.mu.Lock()
		h.landed = true
		h.isNew = false
		h.extent = rec
		h.mu.Unlock()

		flushDone := make(chan error, 1)
		go func() {
			flushDone <- h.Flush(ctx)
		}()
		select {
		case <-enteredFlush:
		case <-ctx.Done():
			t.Fatal("migrated Flush did not reach the extent handle")
		}

		releaseAtIdleGate := make(chan struct{})
		var idleGateOnce sync.Once
		installTestGateHook(t, wb, func(gate string) {
			if gate == "migrated:flushIdle" {
				idleGateOnce.Do(func() { close(releaseAtIdleGate) })
			}
		})
		releaseDone := make(chan error, 1)
		go func() {
			releaseDone <- h.Release(ctx)
		}()
		select {
		case <-releaseAtIdleGate:
		case <-ctx.Done():
			t.Fatal("migrated Release did not reach migratedFlushIdle gate")
		}
		select {
		case err := <-releaseDone:
			t.Fatalf("Release completed (%v) while migrated Flush was still active", err)
		default:
		}

		releaseGate()
		if err := <-flushDone; err != nil {
			t.Fatalf("active migrated Flush: %v", err)
		}
		if err := <-releaseDone; err != nil {
			t.Fatalf("migrated Release: %v", err)
		}

		// Late Flush and DrainFlush after Release must never invoke rec.Flush.
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("late Flush after migrated Release: %v", err)
		}
		if err := h.DrainFlush(ctx); err != nil {
			t.Fatalf("late DrainFlush after migrated Release: %v", err)
		}
		rec.mu.Lock()
		flushes, releases, after := rec.flushCalls, rec.releaseCalls, rec.flushAfterRelease
		rec.mu.Unlock()
		if releases != 1 || flushes != 1 || after != 0 {
			t.Fatalf("migrated calls: flush=%d release=%d flushAfterRelease=%d, want 1/1/0", flushes, releases, after)
		}
	})

	t.Run("mid-closesync-flush-adoption-uses-live-caller-ctx", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		wbcache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		rec := &recordingMigratedHandle{}
		bus := fs.NewEventBus()
		var h *bufferingHandle
		var adopted atomic.Bool
		off := bus.On(fs.EventLanded, func(ev fs.Event) {
			if ev.Path == "/closesync-adopt.bin" && h != nil && adopted.CompareAndSwap(false, true) {
				// EventLanded fires synchronously inside uploadSyncWithMetadata's
				// OnSuccess callback during PolicyCloseSync Flush — before
				// detachCancel() runs in LIFO defer order — so adoptExtentHandle
				// deterministically installs rec before Flush's deferred recheck.
				if !h.w.adoptExtentHandle(h, rec, "") {
					t.Errorf("adoptExtentHandle failed inside EventLanded")
				}
			}
		})
		defer off()
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		wb, err := New(Options{
			Policy:               PolicyCloseSync,
			Client:               cl,
			Events:               bus,
			WriteCache:           wbcache,
			InterruptibleCommits: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		terminal, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		chain, err := fs.NewChain(wb, terminal)
		if err != nil {
			t.Fatal(err)
		}
		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/closesync-adopt.bin",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		h = writebackHandleOf(res.Handle)
		// Keep an empty O_CREAT (ContentVersion == stagedContentVersion == 0) so
		// adoptExtentHandle succeeds deterministically inside EventLanded during
		// PolicyCloseSync Flush before detachCancel() runs in LIFO defer order.
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("PolicyCloseSync Flush: %v", err)
		}
		if !adopted.Load() {
			t.Fatal("EventLanded did not adopt extent handle during PolicyCloseSync Flush")
		}
		rec.mu.Lock()
		flushes, ctxErr := rec.flushCalls, rec.lastFlushCtxErr
		rec.mu.Unlock()
		if flushes != 1 {
			t.Fatalf("deferred migrated Flush calls = %d, want 1", flushes)
		}
		if ctxErr != nil {
			t.Fatalf("migrated Flush observed cancelled context: %v", ctxErr)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		rec.mu.Lock()
		after := rec.flushAfterRelease
		rec.mu.Unlock()
		if after != 0 {
			t.Fatalf("flushAfterRelease = %d, want 0", after)
		}
	})
}

func TestHardlinkUnlinkSurvivorPropagatesUploadSyncFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b := testbackend.NewBackend()
	b.Seed("/link1", []byte("orig"))

	var failPut atomic.Bool
	var deleteCalls atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/link1" && failPut.Load() {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		if r.Method == http.MethodDelete && r.URL.Path == "/v1/fs/link1" {
			deleteCalls.Add(1)
		}
		b.ServeHTTP(w, r)
	})
	chain, wb := newReviewDrainStack(t, handler, nil)
	if _, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpLink,
		Path:  "/link1",
		Path2: "/link2",
	}); err != nil {
		t.Fatalf("OpLink(/link1 -> /link2): %v", err)
	}
	wb.SetSurvivorLookup(func(path string) (string, bool) {
		if path == "/link1" {
			return "/link2", true
		}
		return "", false
	})

	res, err := chain.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/link1",
		Flags: uint32(syscall.O_WRONLY),
	})
	if err != nil {
		t.Fatal(err)
	}
	h := writebackHandleOf(res.Handle)
	if err := h.Write(ctx, 0, []byte("updated-bytes")); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	failPut.Store(true)

	// First unlink hits 503 during UploadSync: must fail without deleting
	// /link1 remotely or stranding wbCache["/link1"] under a deleted alias.
	if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/link1"}); err == nil {
		t.Fatal("expected OpUnlink(/link1) to fail when UploadSync returns 503")
	}
	if got := deleteCalls.Load(); got != 0 {
		t.Fatalf("DELETE /link1 calls on failed UploadSync = %d, want 0", got)
	}
	if !wb.wbCache.HasMeta("/link1") {
		t.Fatal("wbCache[/link1] should remain staged for retry after failed unlink")
	}

	// Clear the 503 fault and retry: UploadSync lands updated-bytes, /link1 is
	// deleted remotely, h retargets onto /link2, and /link2 serves updated-bytes.
	failPut.Store(false)
	if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/link1"}); err != nil {
		t.Fatalf("retry OpUnlink(/link1): %v", err)
	}
	if got := deleteCalls.Load(); got != 1 {
		t.Fatalf("DELETE /link1 calls after retry = %d, want 1", got)
	}
	if _, exists := b.Node("/link1"); exists {
		t.Fatal("/link1 still exists remotely after retry OpUnlink")
	}
	node2, ok := b.Node("/link2")
	if !ok || string(node2.Data) != "updated-bytes" {
		t.Fatalf("remote /link2 = %q (ok=%v), want %q", node2.Data, ok, "updated-bytes")
	}
	h.mu.Lock()
	retargetedPath := h.path
	h.mu.Unlock()
	if retargetedPath != "/link2" {
		t.Fatalf("writer path after survivor unlink = %q, want /link2", retargetedPath)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if reason, count := wb.DrainPending(); count != 0 {
		t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
	}
}

func installTestGateHook(t *testing.T, wb *Writeback, fn func(string)) {
	t.Helper()
	wb.testGateHook.Store(&fn)
	t.Cleanup(func() { wb.testGateHook.Store(nil) })
}

func waitFlushMuHeld(t *testing.T, h *bufferingHandle) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !h.flushMu.TryLock() {
			return
		}
		h.flushMu.Unlock()
		runtime.Gosched()
	}
	t.Fatal("timed out waiting for contender to acquire flushMu")
}

func TestConcurrentDrainFlushWaitsForInFlightCacheUploadOutcome(t *testing.T) {
	for _, failFirstPut := range []bool{false, true} {
		name := "shared-success"
		if failFirstPut {
			name = "shared-failure"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			b := testbackend.NewBackend()
			enteredPut := make(chan struct{})
			allowPut := make(chan struct{})
			var enterOnce, allowOnce sync.Once
			releaseGate := func() { allowOnce.Do(func() { close(allowPut) }) }
			defer releaseGate()

			var failPut atomic.Bool
			failPut.Store(failFirstPut)

			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/two-drains.txt" {
					enterOnce.Do(func() { close(enteredPut) })
					select {
					case <-allowPut:
					case <-r.Context().Done():
						return
					}
					if failPut.Load() {
						http.Error(w, "service unavailable", http.StatusServiceUnavailable)
						return
					}
				}
				b.ServeHTTP(w, r)
			})

			ts := httptest.NewServer(handler)
			t.Cleanup(ts.Close)
			cl := client.New(ts.URL, "")
			wbcache, err := staging.NewWriteBackCache(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			// Pure write-cache stack (no commit queue) plus clean staged handle:
			// a second DrainFlush must still block on the first DrainFlush's
			// synchronous wbCache upload and share its success/error outcome.
			wb, err := New(Options{
				Policy:     PolicyWriteBack,
				Client:     cl,
				WriteCache: wbcache,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			terminal, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			chain, err := fs.NewChain(wb, terminal)
			if err != nil {
				t.Fatal(err)
			}

			res, err := chain.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/two-drains.txt",
				Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
				Mode:  0o644, HasMode: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			h := writebackHandleOf(res.Handle)
			if err := h.Write(ctx, 0, []byte("two-drains-payload")); err != nil {
				t.Fatal(err)
			}
			if err := h.Flush(ctx); err != nil {
				t.Fatal(err)
			}

			drainADone := make(chan error, 1)
			go func() {
				drainADone <- h.DrainFlush(ctx)
			}()
			select {
			case <-enteredPut:
			case <-ctx.Done():
				t.Fatal("DrainFlush A did not enter synchronous PUT")
			}

			drainBAtFlight := make(chan struct{})
			var flightGateOnce sync.Once
			installTestGateHook(t, wb, func(gate string) {
				if gate == "drain:flight" {
					flightGateOnce.Do(func() { close(drainBAtFlight) })
				}
			})
			drainBDone := make(chan error, 1)
			go func() {
				drainBDone <- h.DrainFlush(ctx)
			}()
			select {
			case <-drainBAtFlight:
			case <-ctx.Done():
				t.Fatal("DrainFlush B did not reach drainFlight gate")
			}

			select {
			case berr := <-drainBDone:
				t.Fatalf("concurrent DrainFlush B returned (%v) while DrainFlush A was still blocked in PUT", berr)
			default:
			}

			releaseGate()
			errA := <-drainADone
			errB := <-drainBDone

			if !failFirstPut {
				if errA != nil || errB != nil {
					t.Fatalf("DrainFlush A/B = (%v, %v), want (nil, nil)", errA, errB)
				}
				node, ok := b.Node("/two-drains.txt")
				if !ok || string(node.Data) != "two-drains-payload" {
					t.Fatalf("remote /two-drains.txt = %q (ok=%v), want %q", node.Data, ok, "two-drains-payload")
				}
			} else {
				if errA == nil || errB == nil {
					t.Fatalf("DrainFlush A/B on 503 = (%v, %v), want both non-nil", errA, errB)
				}
				h.mu.Lock()
				restored := h.stagedToCache
				h.mu.Unlock()
				if !restored {
					t.Fatal("failed DrainFlush did not restore stagedToCache for retry")
				}
				failPut.Store(false)
				if err := h.DrainFlush(ctx); err != nil {
					t.Fatalf("retry DrainFlush after clearing 503: %v", err)
				}
				node, ok := b.Node("/two-drains.txt")
				if !ok || string(node.Data) != "two-drains-payload" {
					t.Fatalf("remote /two-drains.txt after retry = %q (ok=%v), want %q", node.Data, ok, "two-drains-payload")
				}
			}

			if err := h.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if err := wb.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if reason, count := wb.DrainPending(); count != 0 {
				t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
			}
		})
	}
}

func TestHardlinkUnlinkSurvivorPreservesNewerFlushDuringUpload(t *testing.T) {
	t.Run("newer-write-flush-during-survivor-upload", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		b.Seed("/link1", []byte("orig"))

		enteredPut := make(chan struct{})
		allowPut := make(chan struct{})
		var enterOnce, allowOnce sync.Once
		releaseGate := func() { allowOnce.Do(func() { close(allowPut) }) }
		defer releaseGate()

		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/link1" {
				enterOnce.Do(func() {
					close(enteredPut)
					<-allowPut
				})
			}
			b.ServeHTTP(w, r)
		})
		chain, wb := newReviewDrainStack(t, handler, nil)
		if _, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpLink,
			Path:  "/link1",
			Path2: "/link2",
		}); err != nil {
			t.Fatalf("OpLink(/link1 -> /link2): %v", err)
		}
		wb.SetSurvivorLookup(func(path string) (string, bool) {
			if path == "/link1" {
				return "/link2", true
			}
			return "", false
		})

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/link1",
			Flags: uint32(syscall.O_WRONLY),
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("v1-older")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}

		unlinkDone := make(chan error, 1)
		go func() {
			_, uerr := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/link1"})
			unlinkDone <- uerr
		}()
		select {
		case <-enteredPut:
		case <-ctx.Done():
			t.Fatal("survivor OpUnlink did not enter PUT /link1")
		}

		// While the older generation is paused in PUT /link1, the open writer
		// writes and flushes a newer generation on the same handle.
		if err := h.Write(ctx, 0, []byte("v2-newer-after-flush")); err != nil {
			t.Fatalf("Write during survivor PUT: %v", err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush during survivor PUT: %v", err)
		}

		releaseGate()
		if err := <-unlinkDone; err != nil {
			t.Fatalf("OpUnlink(/link1): %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release retargeted writer: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		if _, exists := b.Node("/link1"); exists {
			t.Fatal("/link1 still exists remotely after OpUnlink + Release + Drain")
		}
		node2, ok := b.Node("/link2")
		if !ok || string(node2.Data) != "v2-newer-after-flush" {
			t.Fatalf("remote /link2 = %q (ok=%v), want %q", node2.Data, ok, "v2-newer-after-flush")
		}
	})

	t.Run("newer-write-flush-at-final-retarget-boundary", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		b.Seed("/link1", []byte("orig"))

		chain, wb := newReviewDrainStack(t, b, nil)
		if _, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpLink,
			Path:  "/link1",
			Path2: "/link2",
		}); err != nil {
			t.Fatalf("OpLink(/link1 -> /link2): %v", err)
		}
		wb.SetSurvivorLookup(func(path string) (string, bool) {
			if path == "/link1" {
				return "/link2", true
			}
			return "", false
		})

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/link1",
			Flags: uint32(syscall.O_WRONLY),
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("v1-initial")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}

		// Pause survivor OpUnlink right after the old image uploaded AND after
		// the final wbCache lookup/RenamePending, immediately before w.retarget.
		atBeforeRetarget := make(chan struct{})
		allowRetarget := make(chan struct{})
		stageAtPathLock := make(chan struct{})
		var beforeOnce, allowOnce, stageOnce sync.Once
		releaseRetarget := func() { allowOnce.Do(func() { close(allowRetarget) }) }
		defer releaseRetarget()

		var armStageGate atomic.Bool
		installTestGateHook(t, wb, func(gate string) {
			switch gate {
			case "survivor:beforeRetarget":
				beforeOnce.Do(func() {
					armStageGate.Store(true)
					close(atBeforeRetarget)
					<-allowRetarget
				})
			case "stage:pathLock":
				if armStageGate.Load() {
					stageOnce.Do(func() { close(stageAtPathLock) })
				}
			}
		})

		unlinkDone := make(chan error, 1)
		go func() {
			_, uerr := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/link1"})
			unlinkDone <- uerr
		}()
		select {
		case <-atBeforeRetarget:
		case <-ctx.Done():
			t.Fatal("survivor OpUnlink did not reach beforeRetarget boundary")
		}

		// While OpUnlink is paused between the final cache check and w.retarget,
		// the live writer writes newer bytes and calls Flush. Flush must block
		// on lockRenamePaths via lockStagePath, then re-bind onto /link2 rather
		// than stranding or uploading a cache entry under /link1.
		if err := h.Write(ctx, 0, []byte("v3-at-retarget-boundary")); err != nil {
			t.Fatalf("Write at retarget boundary: %v", err)
		}
		flushDone := make(chan error, 1)
		go func() {
			flushDone <- h.Flush(ctx)
		}()
		select {
		case <-stageAtPathLock:
		case <-ctx.Done():
			t.Fatal("concurrent Flush did not reach lockStagePath gate")
		}
		select {
		case ferr := <-flushDone:
			t.Fatalf("Flush completed (%v) before survivor handoff released lockRenamePaths", ferr)
		default:
		}

		releaseRetarget()
		if err := <-flushDone; err != nil {
			t.Fatalf("Flush after survivor handoff: %v", err)
		}
		if err := <-unlinkDone; err != nil {
			t.Fatalf("OpUnlink(/link1): %v", err)
		}
		if wb.wbCache.HasMeta("/link1") {
			t.Fatal("wbCache[/link1] must not hold a stranded entry after survivor handoff")
		}
		if !wb.wbCache.HasMeta("/link2") {
			t.Fatal("expected newer Flush to stage directly under /link2")
		}
		if err := h.Release(ctx); err != nil {
			t.Fatalf("Release: %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		if _, exists := b.Node("/link1"); exists {
			t.Fatal("/link1 resurrected remotely after survivor handoff")
		}
		node2, ok := b.Node("/link2")
		if !ok || string(node2.Data) != "v3-at-retarget-boundary" {
			t.Fatalf("remote /link2 = %q (ok=%v), want %q", node2.Data, ok, "v3-at-retarget-boundary")
		}
	})

	t.Run("release-at-final-retarget-boundary", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		b.Seed("/link1", []byte("orig"))

		putEntered := make(chan struct{})
		allowPut := make(chan struct{})
		var putOnce, allowPutOnce sync.Once
		releasePut := func() { allowPutOnce.Do(func() { close(allowPut) }) }
		defer releasePut()
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/link1" {
				putOnce.Do(func() {
					close(putEntered)
					<-allowPut
				})
			}
			b.ServeHTTP(w, r)
		})

		chain, wb := newReviewDrainStack(t, handler, nil)
		if _, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpLink,
			Path:  "/link1",
			Path2: "/link2",
		}); err != nil {
			t.Fatalf("OpLink(/link1 -> /link2): %v", err)
		}
		wb.SetSurvivorLookup(func(path string) (string, bool) {
			if path == "/link1" {
				return "/link2", true
			}
			return "", false
		})

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/link1",
			Flags: uint32(syscall.O_WRONLY),
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("v1-initial")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}

		// Pause the initial survivor upload so the writer can stage v2 into
		// wbCache[/link1] before OpUnlink reaches the final handoff, then pause
		// OpUnlink at survivor:beforeRetarget while Release runs with dirty v3.
		atBeforeRetarget := make(chan struct{})
		allowRetarget := make(chan struct{})
		stageAtPathLock := make(chan struct{})
		var beforeOnce, allowRetargetOnce, stageOnce sync.Once
		releaseRetarget := func() { allowRetargetOnce.Do(func() { close(allowRetarget) }) }
		defer releaseRetarget()
		var armStageGate atomic.Bool
		installTestGateHook(t, wb, func(gate string) {
			switch gate {
			case "survivor:beforeRetarget":
				beforeOnce.Do(func() {
					armStageGate.Store(true)
					close(atBeforeRetarget)
					<-allowRetarget
				})
			case "stage:pathLock":
				if armStageGate.Load() {
					stageOnce.Do(func() { close(stageAtPathLock) })
				}
			}
		})

		unlinkDone := make(chan error, 1)
		go func() {
			_, uerr := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/link1"})
			unlinkDone <- uerr
		}()
		select {
		case <-putEntered:
		case <-ctx.Done():
			t.Fatal("initial survivor PUT did not start")
		}
		if err := h.Write(ctx, 0, []byte("v2-during-upload")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		releasePut()

		select {
		case <-atBeforeRetarget:
		case <-ctx.Done():
			t.Fatal("survivor OpUnlink did not reach beforeRetarget boundary")
		}
		if err := h.Write(ctx, 0, []byte("v3-release-at-boundary")); err != nil {
			t.Fatal(err)
		}
		releaseDone := make(chan error, 1)
		go func() {
			releaseDone <- h.Release(ctx)
		}()
		select {
		case <-stageAtPathLock:
		case <-ctx.Done():
			t.Fatal("Release did not reach lockStagePath gate")
		}
		select {
		case rerr := <-releaseDone:
			t.Fatalf("Release completed (%v) before survivor handoff released lockRenamePaths", rerr)
		default:
		}

		releaseRetarget()
		if err := <-releaseDone; err != nil {
			t.Fatalf("Release after survivor handoff: %v", err)
		}
		if err := <-unlinkDone; err != nil {
			t.Fatalf("OpUnlink(/link1): %v", err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if reason, count := wb.DrainPending(); count != 0 {
			t.Fatalf("DrainPending = (%q, %d), want empty", reason, count)
		}
		if wb.wbCache.HasMeta("/link1") || wb.wbCache.HasMeta("/link2") {
			t.Fatalf("wbCache stranded entries: /link1=%v /link2=%v", wb.wbCache.HasMeta("/link1"), wb.wbCache.HasMeta("/link2"))
		}
		if _, exists := b.Node("/link1"); exists {
			t.Fatal("/link1 resurrected remotely after Release at survivor boundary")
		}
		node2, ok := b.Node("/link2")
		if !ok || string(node2.Data) != "v3-release-at-boundary" {
			t.Fatalf("remote /link2 = %q (ok=%v), want %q", node2.Data, ok, "v3-release-at-boundary")
		}
	})

	t.Run("staged-replacement-retires-terminal-failure", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		b.Seed("/link1", []byte("orig"))
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		wbcache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		wb, err := New(Options{
			Policy:     PolicyWriteBack,
			Client:     cl,
			Staging:    mustStaging(t),
			WriteCache: wbcache,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		terminal, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		chain, err := fs.NewChain(wb, terminal)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpLink,
			Path:  "/link1",
			Path2: "/link2",
		}); err != nil {
			t.Fatal(err)
		}
		wb.SetSurvivorLookup(func(path string) (string, bool) {
			if path == "/link1" {
				return "/link2", true
			}
			return "", false
		})

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/link1",
			Flags: uint32(syscall.O_WRONLY),
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		wb.queue.RecordTerminalFailureForPath("/link1", errors.New("prior failure"))
		if err := h.Write(ctx, 0, []byte("replacement-bytes")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := chain.Dispatch(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/link1"}); err != nil {
			t.Fatalf("OpUnlink(/link1) with staged replacement: %v", err)
		}
		if err := h.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if err := wb.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		node2, ok := b.Node("/link2")
		if !ok || string(node2.Data) != "replacement-bytes" {
			t.Fatalf("remote /link2 = %q (ok=%v), want %q", node2.Data, ok, "replacement-bytes")
		}
	})
}

func TestDrainFlushRetargetDuringPausedCacheUploadSettlesUploadedPath(t *testing.T) {
	t.Run("success-retarget-settles-uploaded-path-only", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		enteredPut := make(chan struct{})
		allowPut := make(chan struct{})
		var enterOnce, allowOnce sync.Once
		releaseGate := func() { allowOnce.Do(func() { close(allowPut) }) }
		defer releaseGate()

		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/old-drain.txt" {
				enterOnce.Do(func() { close(enteredPut) })
				select {
				case <-allowPut:
				case <-r.Context().Done():
					return
				}
			}
			b.ServeHTTP(w, r)
		})
		ts := httptest.NewServer(handler)
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		wbcache, err := staging.NewWriteBackCache(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		wb, err := New(Options{
			Policy:     PolicyWriteBack,
			Client:     cl,
			Staging:    mustStaging(t),
			WriteCache: wbcache,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := wb.Start(ctx); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		terminal, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		chain, err := fs.NewChain(wb, terminal)
		if err != nil {
			t.Fatal(err)
		}

		wb.queue.RecordTerminalFailureForPath("/old-drain.txt", errors.New("old failure"))
		wb.queue.RecordTerminalFailureForPath("/new-drain.txt", errors.New("new failure must stay"))

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/old-drain.txt",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("old-drain-bytes")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}

		drainDone := make(chan error, 1)
		go func() {
			drainDone <- h.DrainFlush(ctx)
		}()
		select {
		case <-enteredPut:
		case <-ctx.Done():
			t.Fatal("DrainFlush did not enter PUT /old-drain.txt")
		}

		// Retarget h to /new-drain.txt while /old-drain.txt's PUT is paused.
		wb.retarget("/old-drain.txt", "/new-drain.txt")
		releaseGate()
		if err := <-drainDone; err != nil {
			t.Fatalf("DrainFlush: %v", err)
		}

		if ferr := wb.queue.PathTerminalFailure("/old-drain.txt"); ferr != nil {
			t.Fatalf("expected /old-drain.txt terminal failure retired, got %v", ferr)
		}
		if ferr := wb.queue.PathTerminalFailure("/new-drain.txt"); ferr == nil {
			t.Fatal("expected /new-drain.txt terminal failure preserved across /old-drain.txt settlement")
		}
		h.mu.Lock()
		landedOnNew := h.landed
		h.mu.Unlock()
		if landedOnNew {
			t.Fatal("old-path upload settlement must not mark retargeted handle landed on /new-drain.txt")
		}
		wb.markUnlinked("/new-drain.txt", false)
		if err := h.Release(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failure-retarget-does-not-corrupt-new-path-staging", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		b := testbackend.NewBackend()
		enteredPut := make(chan struct{})
		allowPut := make(chan struct{})
		var enterOnce, allowOnce sync.Once
		releaseGate := func() { allowOnce.Do(func() { close(allowPut) }) }
		defer releaseGate()

		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == "/v1/fs/old-fail.txt" {
				enterOnce.Do(func() { close(enteredPut) })
				select {
				case <-allowPut:
				case <-r.Context().Done():
					return
				}
				http.Error(w, "service unavailable", http.StatusServiceUnavailable)
				return
			}
			b.ServeHTTP(w, r)
		})
		chain, wb := newReviewDrainStack(t, handler, nil)

		res, err := chain.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/old-fail.txt",
			Flags: uint32(syscall.O_CREAT | syscall.O_TRUNC | syscall.O_WRONLY),
			Mode:  0o644, HasMode: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		h := writebackHandleOf(res.Handle)
		if err := h.Write(ctx, 0, []byte("old-fail-bytes")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}

		drainDone := make(chan error, 1)
		go func() {
			drainDone <- h.DrainFlush(ctx)
		}()
		select {
		case <-enteredPut:
		case <-ctx.Done():
			t.Fatal("DrainFlush did not enter PUT /old-fail.txt")
		}

		wb.retarget("/old-fail.txt", "/new-fail.txt")
		releaseGate()
		if err := <-drainDone; err == nil {
			t.Fatal("expected DrainFlush on 503 to return error")
		}

		h.mu.Lock()
		stagedOnNew := h.stagedToCache
		h.mu.Unlock()
		if stagedOnNew {
			t.Fatal("failed /old-fail.txt upload must not set stagedToCache on retargeted /new-fail.txt handle")
		}
		wb.wbCache.Remove("/old-fail.txt")
		wb.markUnlinked("/new-fail.txt", false)
		if err := h.Release(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestWriteAndFchmodWithoutV2SetAttr(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		t.Run(fmt.Sprintf("exclusive=%t", exclusive), func(t *testing.T) {
			ctx := t.Context()
			b := testbackend.NewBackend()
			rec := &methodRecorder{}
			var setattr atomic.Int32
			handler := rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v2/meta/setattr":
					setattr.Add(1)
					http.NotFound(w, r)
					return
				case r.Method == http.MethodPut:
					n, _ := b.Node("/file")
					if n.Mode != 0o600 || r.Header.Get("X-Dat9-Expected-Revision") != "1" || r.Header.Get("X-Dat9-Expected-Resource") != n.ResourceID {
						t.Errorf("PUT without private reservation: file=%+v headers=%v", n, r.Header)
					}
				}
				b.ServeHTTP(w, r)
			}))
			ch, wb := newUploadStack(t, handler, Options{Policy: PolicyCloseSync, Exclusive: exclusive})
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			h := createModeFile(t, ch, "/file", 0o600)
			if err := h.Write(ctx, 0, []byte("data")); err != nil {
				t.Fatal(err)
			}
			if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: h, HasMode: true, Mode: 0o640, Size: -1}); err != nil {
				t.Fatal(err)
			}
			var wantErr error = syscall.EOPNOTSUPP
			wantMode, wantSetattr, wantChmod := uint32(0o600), int32(2), 0
			if exclusive {
				// Exclusive mounts can still apply the explicit chmod by path.
				wantErr, wantMode, wantSetattr, wantChmod = nil, 0o640, 0, 1
			}
			if err := h.Flush(ctx); !errors.Is(err, wantErr) {
				t.Fatalf("flush = %v, want %v", err, wantErr)
			}
			if err := h.Release(ctx); !errors.Is(err, wantErr) {
				t.Fatalf("release = %v, want %v", err, wantErr)
			}
			if n, _ := b.Node("/file"); n.Mode != wantMode || string(n.Data) != "data" || setattr.Load() != wantSetattr || rec.count("CHMOD") != wantChmod || rec.count("PUT") != 1 {
				t.Fatalf("file = %+v, setattr attempts = %d, requests = %v", n, setattr.Load(), rec.snapshot())
			}
		})
	}
}

func TestCleanFchmodAfterRemoteReplacement(t *testing.T) {
	t.Run("without-v2-setattr", func(t *testing.T) {
		ctx := t.Context()
		b := testbackend.NewBackend()
		b.Seed("/file", []byte("old"))
		rec := &methodRecorder{}
		handler := rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v2/meta/setattr" {
				http.NotFound(w, r)
				return
			}
			b.ServeHTTP(w, r)
		}))
		ch, wb := newUploadStack(t, handler, Options{Policy: PolicyWriteBack})
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/file", Flags: syscall.O_RDWR, Kernel: &gofuse.OpenIn{}})
		if err != nil {
			t.Fatal(err)
		}
		b.Remove("/file")
		b.Seed("/file", []byte("new"))
		_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: res.Handle, HasMode: true, Mode: 0o600, Size: -1})
		if !errors.Is(err, syscall.EOPNOTSUPP) {
			t.Errorf("fchmod = %v, want EOPNOTSUPP", err)
		}
		if err := res.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if n, ok := b.Node("/file"); !ok || n.Mode != 0o644 || string(n.Data) != "new" || rec.count("CHMOD") != 0 {
			t.Errorf("replacement = %+v, requests = %v", n, rec.snapshot())
		}
	})

	for _, tc := range []struct{ migrated, keepLink bool }{
		{false, false}, {false, true}, {true, false}, {true, true},
	} {
		t.Run(fmt.Sprintf("migrated=%t/surviving-link=%t", tc.migrated, tc.keepLink), func(t *testing.T) {
			ctx := t.Context()
			b := testbackend.NewBackend()
			b.Seed("/file", []byte("old"))
			if tc.keepLink {
				b.SeedHardlink("/file", "/alias")
			}
			ch, wb := newStack(t, PolicyWriteBack, b)
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/file", Flags: syscall.O_RDWR, Kernel: &gofuse.OpenIn{}})
			if err != nil {
				t.Fatal(err)
			}
			if tc.migrated {
				h := writebackHandleOf(res.Handle)
				// A lazy creation can first learn its inode from the landing.
				h.mu.Lock()
				h.landed, h.resourceID = true, ""
				h.mu.Unlock()
				if !wb.adoptExtentHandle(h, &noopExtentHandle{}, b.ObjectID("/file")) {
					t.Fatal("extent adoption failed")
				}
			}
			// Simulate a different mount replacing the name at the same revision.
			b.Remove("/file")
			b.Seed("/file", []byte("new"))
			_, err = ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: res.Handle, HasMode: true, Mode: 0o600, Size: -1})
			if tc.keepLink {
				if n, ok := b.Node("/alias"); err != nil || !ok || n.Mode != 0o600 {
					t.Errorf("fchmod on original inode = %+v, err = %v", n, err)
				}
			} else if !errors.Is(err, syscall.ESTALE) {
				t.Errorf("fchmod on removed inode = %v, want ESTALE", err)
			}
			if err := res.Handle.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if n, ok := b.Node("/file"); !ok || n.Mode != 0o644 || string(n.Data) != "new" {
				t.Errorf("replacement changed: %+v", n)
			}
		})
	}
	t.Run("lazy-create-sync-then-fchmod", func(t *testing.T) {
		ctx := t.Context()
		b := testbackend.NewBackend()
		ch, wb := newStack(t, PolicyCloseSync, b)
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/lazy", Flags: syscall.O_CREAT | syscall.O_RDWR, Kernel: &gofuse.CreateIn{}, Mode: 0o644, HasMode: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := res.Handle.Write(ctx, 0, []byte("old")); err != nil {
			t.Fatal(err)
		}
		reader, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/lazy", Flags: syscall.O_RDONLY, Kernel: &gofuse.OpenIn{}})
		if err != nil {
			t.Fatal(err)
		}
		writerGen := writebackHandleOf(res.Handle).objGen
		if writerGen == 0 || writerGen != writebackHandleOf(reader.Handle).objGen {
			t.Fatal("reader did not co-open the unlanded file")
		}
		if err := res.Handle.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/lazy", Handle: reader.Handle, HasMode: true, Mode: 0o640, Size: -1}); err != nil {
			t.Fatalf("reader fchmod after writer sync: %v", err)
		}
		if n, ok := b.Node("/lazy"); !ok || n.Mode != 0o640 {
			t.Fatalf("original after reader fchmod = %+v", n)
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/lazy", Handle: res.Handle, HasMode: true, Mode: 0o600, Size: -1}); err != nil {
			t.Fatalf("fchmod after lazy create sync: %v", err)
		}
		if n, ok := b.Node("/lazy"); !ok || n.Mode != 0o600 {
			t.Fatalf("original after fchmod = %+v", n)
		}
		b.Remove("/lazy")
		b.Seed("/lazy", []byte("new"))
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/lazy", Handle: reader.Handle, HasMode: true, Mode: 0o700, Size: -1}); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("reader fchmod after replacement = %v, want ESTALE", err)
		}
		if err := reader.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/lazy", Handle: res.Handle, HasMode: true, Mode: 0o700, Size: -1}); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("fchmod after replacement = %v, want ESTALE", err)
		}
		if err := res.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if n, ok := b.Node("/lazy"); !ok || n.Mode != 0o644 || string(n.Data) != "new" {
			t.Errorf("replacement changed: %+v", n)
		}
	})
	t.Run("lazy-create-queued-co-open", func(t *testing.T) {
		ctx := t.Context()
		b := testbackend.NewBackend()
		ts := httptest.NewServer(b)
		t.Cleanup(ts.Close)
		cl := client.New(ts.URL, "")
		wb, err := New(Options{Policy: PolicyCloseSync, Client: cl, WriteCacheDir: t.TempDir(), Staging: mustStaging(t)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		wb.wbCacheMaxBytes = 1
		terminal, err := core.New(cl, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		ch, err := fs.NewChain(wb, terminal)
		if err != nil {
			t.Fatal(err)
		}
		res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/lazy", Flags: syscall.O_CREAT | syscall.O_RDWR, Kernel: &gofuse.CreateIn{}, Mode: 0o644, HasMode: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := res.Handle.Write(ctx, 0, []byte("old")); err != nil {
			t.Fatal(err)
		}
		reader, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/lazy", Flags: syscall.O_RDONLY, Kernel: &gofuse.OpenIn{}})
		if err != nil {
			t.Fatal(err)
		}
		writerGen := writebackHandleOf(res.Handle).objGen
		if writerGen == 0 || writerGen != writebackHandleOf(reader.Handle).objGen {
			t.Fatal("reader did not co-open the unlanded file")
		}
		if err := res.Handle.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/lazy", Handle: reader.Handle, HasMode: true, Mode: 0o640, Size: -1}); err != nil {
			t.Fatalf("reader fchmod after queued flush: %v", err)
		}
		if n, ok := b.Node("/lazy"); !ok || n.Mode != 0o640 {
			t.Fatalf("original after reader fchmod = %+v", n)
		}
		b.Remove("/lazy")
		b.Seed("/lazy", []byte("new"))
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/lazy", Handle: reader.Handle, HasMode: true, Mode: 0o700, Size: -1}); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("reader fchmod after replacement = %v, want ESTALE", err)
		}
		if err := reader.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if err := res.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if n, ok := b.Node("/lazy"); !ok || n.Mode != 0o644 || string(n.Data) != "new" {
			t.Errorf("replacement changed: %+v", n)
		}
	})
	t.Run("bound-view-clean-fchmod", func(t *testing.T) {
		ctx := t.Context()
		const layerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
		b := testbackend.NewBackend()
		b.Seed("/file", []byte("old"))
		viewPrefix := "/v1/views/" + layerID
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rest, ok := strings.CutPrefix(r.URL.Path, viewPrefix); ok {
				r2 := r.Clone(r.Context())
				r2.URL.Path = rest
				b.ServeHTTP(w, r2)
				return
			}
			b.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)
		vc, err := client.New(ts.URL, "").WithView(client.ViewBinding{LayerID: layerID, Fence: 1})
		if err != nil {
			t.Fatal(err)
		}
		wb, err := New(Options{Policy: PolicyWriteBack, Client: vc})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = wb.Stop(context.Background()) })
		terminal, err := core.New(vc, core.Options{})
		if err != nil {
			t.Fatal(err)
		}
		ch, err := fs.NewChain(wb, terminal)
		if err != nil {
			t.Fatal(err)
		}
		res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/file", Flags: syscall.O_RDWR, Kernel: &gofuse.OpenIn{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: res.Handle, HasMode: true, Mode: 0o600, Size: -1}); err != nil {
			t.Fatalf("bound view clean fchmod: %v", err)
		}
		if err := res.Handle.Release(ctx); err != nil {
			t.Fatal(err)
		}
		if n, ok := b.Node("/file"); !ok || n.Mode != 0o600 {
			t.Errorf("bound view mode = %+v, want 0600", n)
		}
	})
}

// Inspect the request while preserving its body for testbackend.
func readCreateSetAttr(t *testing.T, r *http.Request) client.V2MetaSetAttrRequest {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Errorf("read setattr: %v", err)
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	var req client.V2MetaSetAttrRequest
	if err := json.Unmarshal(body, &req); err != nil {
		t.Errorf("decode setattr: %v", err)
	}
	return req
}

// Reserve /file at revision 1, so a replacement can have the same revision.
// Fail the first content PUT and, for an unconfirmed mode, the first chmod too.
func newCreateRetryClient(t *testing.T, b *testbackend.Backend, fallback bool, firstPutStatus int) *client.Client {
	t.Helper()
	var created, chmodFailed, putFailed atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"inline_threshold": 50000,
				"storage_capabilities": client.StorageCapabilities{
					BatchWriteModeV1: true, CompletionIdentityV1: true, CreateModeV1: true,
				},
			})
			return
		case r.Method == http.MethodHead:
			if !created.Load() {
				w.WriteHeader(http.StatusNotFound)
				return
			}
		case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
			if created.Swap(true) {
				t.Error("repeated create against an existing reservation")
				w.WriteHeader(http.StatusConflict)
				return
			}
			b.Seed("/file", nil)
			reply := map[string]any{"revision": 1, "resource_id": b.ObjectID("/file"), "content_layout": client.ContentLayoutSingle}
			if !fallback {
				b.SetNodeMode("/file", 0o600)
				reply["mode"] = 0o600
			}
			_ = json.NewEncoder(w).Encode(reply)
			return
		case r.URL.Path == "/v2/meta/setattr":
			req := readCreateSetAttr(t, r)
			if req.NodeID == "" && req.ExpectedRevision < 0 {
				b.ServeHTTP(w, r)
				return
			}
			if fallback && !chmodFailed.Swap(true) {
				if req.NodeID != b.ObjectID("/file") || req.ExpectedRevision != 1 || req.Mode == nil || *req.Mode != 0o600 {
					t.Errorf("fallback chmod = %+v", req)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		case r.Method == http.MethodPut:
			id := r.Header.Get("X-Dat9-Expected-Resource")
			if rev := r.Header.Get("X-Dat9-Expected-Revision"); rev != "1" || id == "" {
				t.Errorf("PUT preconditions = revision %q, resource %q", rev, id)
			}
			if id != b.ObjectID("/file") {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			if n, _ := b.Node("/file"); fallback && n.Mode != 0o600 {
				t.Errorf("PUT before successful chmod, mode = %o", n.Mode)
			}
			if !putFailed.Swap(true) {
				w.WriteHeader(firstPutStatus)
				return
			}
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	c := client.New(ts.URL, "")
	c.Warm(t.Context())
	return c
}

func stageQueuedCreate(t *testing.T, q *CommitQueue, data []byte, spill bool) *CommitEntry {
	t.Helper()
	if err := q.shadows.WriteFull("/file", data, 0); err != nil {
		t.Fatal(err)
	}
	put := q.index.PutWithBaseRevAndMode
	if spill {
		put = q.index.PutShadowSpillWithMode
	}
	size := int64(len(data))
	gen, err := put("/file", size, staging.PendingNew, 0, 0o600, true)
	if err != nil {
		t.Fatal(err)
	}
	return &CommitEntry{
		Path: "/file", Size: size, Kind: staging.PendingNew, Mode: 0o600, HasMode: true,
		PendingIndexGen: gen, ShadowGen: q.shadows.ActiveGeneration("/file"), ShadowSpill: spill,
	}
}

func TestCommitQueueResumeEmptyReservation(t *testing.T) {
	mismatch := func(err error) bool { return errors.Is(err, client.ErrResourceMismatch) }
	for _, tc := range []struct {
		name      string
		wantHeads int
		check     func(error) bool
	}{
		{"intact", 1, func(err error) bool { return err == nil }},
		{"write-only", 1, client.IsForbidden},
		{"deleted", 1, mismatch},
		{"replaced", 1, mismatch},
		{"no-id-replaced", 0, mismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			rec := &methodRecorder{}
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead && tc.name == "write-only" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				if (r.URL.Query().Has("create") || r.URL.Query().Has("create_mode")) && tc.name == "no-id-replaced" {
					b.Seed("/file", nil)
					b.SetNodeMode("/file", 0o600)
					_ = json.NewEncoder(w).Encode(map[string]any{"revision": 1, "mode": 0o600})
					return
				}
				b.ServeHTTP(w, r)
			})))
			t.Cleanup(ts.Close)
			q := newLineageQueue(t, ts.URL)
			q.closeSync = true
			entry := stageQueuedCreate(t, q, nil, false)
			// Recover after checkpointing the create but before local cleanup.
			if _, err := q.uploadEntry(t.Context(), entry); err != nil || rec.count("HEAD") != 0 {
				t.Fatalf("fresh create = %v, requests = %v", err, rec.snapshot())
			}
			switch tc.name {
			case "deleted":
				b.Remove("/file")
			case "replaced", "no-id-replaced":
				b.Seed("/file", nil)
			}
			entry = q.recoveredEntry("/file")
			if entry == nil {
				t.Fatal("missing checkpointed reservation")
			}
			err := q.CommitNow(t.Context(), entry)
			if !tc.check(err) || rec.count("HEAD") != tc.wantHeads || rec.count("CREATE") != 1 || rec.count("PUT") != 0 {
				t.Fatalf("resume = %v, requests = %v", err, rec.snapshot())
			}
			if pending := tc.name != "intact"; q.index.HasPending("/file") != pending || q.shadows.Has("/file") != pending {
				t.Errorf("after resume, want pending metadata and shadow present=%t", pending)
			}
		})
	}
}

// Keep the same pending image across synchronous attempts, even when a
// successful legacy status response requires a fresh client after upgrade.
func stagePreflightCreate(t *testing.T, track string, c *client.Client, data []byte) (commit func() error, useClient func(*client.Client)) {
	t.Helper()
	ctx := t.Context()
	checkPending := func(m *staging.WriteBackMeta, ok bool) {
		t.Helper()
		if !ok || m.Kind != staging.PendingNew || m.CreateID != "" || m.CreatedRev != 0 ||
			m.CreatedResourceID != "" || m.CreatedMode != nil || m.CreatedLayout != "" {
			t.Fatalf("expected pending data without a reservation, got %+v", m)
		}
	}
	switch track {
	case "queue":
		_, q := openCreateQueue(t, t.TempDir(), c)
		q.closeSync = true
		entry := stageQueuedCreate(t, q, data, false)
		commit = func() error {
			err := q.CommitNow(ctx, entry)
			if err != nil {
				checkPending(q.index.GetMeta("/file"))
				if entry.createID != "" || entry.created != (client.CreateFileResult{}) {
					t.Fatalf("queue reserved create %q: %+v", entry.createID, entry.created)
				}
			}
			return err
		}
		useClient = func(next *client.Client) { q.client = next }
	case "cache":
		u := openCreateUploader(t, t.TempDir(), c)
		u.closeSync = true
		if err := u.cache.PutWithBaseRevAndMode("/file", data, int64(len(data)), staging.PendingNew, 0, 0o600, true); err != nil {
			t.Fatal(err)
		}
		commit = func() error {
			err := u.UploadSync(ctx, "/file")
			if err != nil {
				checkPending(u.cache.GetMeta("/file"))
			}
			return err
		}
		useClient = func(next *client.Client) { u.client = next }
	case "inline":
		h := openCloseSyncCreate(t, c, 0o600, Options{})
		t.Cleanup(func() { _ = h.Release(context.Background()) })
		if err := h.Write(ctx, 0, data); err != nil {
			t.Fatal(err)
		}
		bh := writebackHandleOf(h)
		commit = func() error {
			err := h.Flush(ctx)
			if err != nil {
				bh.mu.Lock()
				defer bh.mu.Unlock()
				if !bh.dirty || bh.create != nil {
					t.Fatalf("inline dirty=%t create=%+v", bh.dirty, bh.create)
				}
			}
			return err
		}
		useClient = func(next *client.Client) { bh.w.opts.Client = next }
	}
	return commit, useClient
}

func TestCreateModePreflightRefusesLegacyServerBeforePost(t *testing.T) {
	const layerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	const data = "private"
	for _, track := range []string{"queue", "cache", "inline"} {
		for _, scenario := range []string{
			"legacy-owner", "legacy-scoped", "layer-without-create-mode",
			"identity-only-main", "status-503", "unconfirmed-setattr-denied",
			"rollback-write-only-400", "rollback-write-only-403", "rollback-write-only-405",
		} {
			t.Run(track+"/"+scenario, func(t *testing.T) {
				b := testbackend.NewBackend()
				rec := &methodRecorder{}
				var upgraded atomic.Bool
				unconfirmedDenied := scenario == "unconfirmed-setattr-denied"
				rollbackWriteOnly := strings.HasPrefix(scenario, "rollback-write-only-")
				var matchRevDeletes atomic.Int32
				ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1/views/"+layerID)
					ready := upgraded.Load()
					switch {
					case r.URL.Path == "/v1/status" && !ready && !unconfirmedDenied && !rollbackWriteOnly:
						switch scenario {
						case "legacy-owner":
							_, _ = io.WriteString(w, `{"status":"ok"}`)
						case "legacy-scoped":
							http.Error(w, "status is owner-only", http.StatusForbidden)
						case "status-503":
							w.WriteHeader(http.StatusServiceUnavailable)
						default:
							_, _ = io.WriteString(w, `{"storage_capabilities":{"completion_identity_v1":true}}`)
						}
						return
					case r.Method == http.MethodDelete && !ready:
						if rollbackWriteOnly {
							http.Error(w, `{"error":"delete denied"}`, http.StatusForbidden)
							return
						}
						if r.URL.Query().Get("kind") != "file-if-match-revision" {
							t.Errorf("rollback used unsafe delete selector: %s", r.URL)
							w.WriteHeader(http.StatusInternalServerError)
							return
						}
						matchRevDeletes.Add(1)
					case r.URL.Path == "/v2/meta/setattr" && (unconfirmedDenied || rollbackWriteOnly) && !ready:
						if rollbackWriteOnly {
							t.Error("rolled-back write-only mount reached setattr")
						} else {
							req := readCreateSetAttr(t, r)
							if req.NodeID == "" || req.NodeID != b.ObjectID("/file") || req.ExpectedRevision != 1 ||
								req.Mode == nil || *req.Mode != 0o600 {
								t.Errorf("fallback chmod = %+v", req)
							}
						}
						http.Error(w, `{"code":"ACCESS_DENIED"}`, http.StatusForbidden)
						return
					case r.URL.Query().Has("create_mode") && rollbackWriteOnly && !ready:
						// Rolled-back older handler does not recognize ?create_mode=1.
						switch scenario {
						case "rollback-write-only-400":
							http.Error(w, `{"error":"unknown POST action"}`, http.StatusBadRequest)
						case "rollback-write-only-403":
							http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
						case "rollback-write-only-405":
							http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
						}
						return
					case (r.URL.Query().Has("create") || r.URL.Query().Has("create_mode")) && !ready:
						if _, exists := b.Node("/file"); exists {
							w.WriteHeader(http.StatusConflict)
							return
						}
						b.Seed("/file", nil)
						if unconfirmedDenied {
							_ = json.NewEncoder(w).Encode(client.CreateFileResult{Revision: 1, ResourceID: b.ObjectID("/file")})
						} else {
							_, _ = io.WriteString(w, `{"status":"ok","revision":1}`)
						}
						return
					case r.Method == http.MethodPut:
						n, ok := b.Node("/file")
						if !ok || n.Mode != 0o600 || n.ResourceID == "" || r.Header.Get("X-Dat9-Expected-Resource") != n.ResourceID {
							t.Errorf("PUT before private reservation: %+v", n)
						}
					}
					b.ServeHTTP(w, r)
				})))
				t.Cleanup(ts.Close)
				newClient := func() *client.Client {
					t.Helper()
					c := newTestClient(ts.URL)
					if scenario == "layer-without-create-mode" {
						var err error
						c, err = c.WithView(client.ViewBinding{LayerID: layerID, Fence: 1})
						if err != nil {
							t.Fatal(err)
						}
					}
					return c
				}
				commit, useClient := stagePreflightCreate(t, track, newClient(), []byte(data))
				for attempt := 1; attempt <= 2; attempt++ {
					err := commit()
					switch scenario {
					case "status-503":
						var se *client.StatusError
						if !errors.As(err, &se) || se.StatusCode != http.StatusServiceUnavailable || errors.Is(err, syscall.EOPNOTSUPP) {
							t.Fatalf("attempt %d = %v, want status 503", attempt, err)
						}
					case "unconfirmed-setattr-denied":
						if !client.IsV2MetaAccessDenied(err) {
							t.Fatalf("attempt %d = %v, want ACCESS_DENIED", attempt, err)
						}
					case "rollback-write-only-403":
						if !client.IsForbidden(err) && !errors.Is(err, syscall.EACCES) {
							t.Fatalf("attempt %d = %v, want 403/EACCES", attempt, err)
						}
					default:
						if !errors.Is(err, syscall.EOPNOTSUPP) {
							t.Fatalf("attempt %d = %v, want EOPNOTSUPP", attempt, err)
						}
					}
					wantCreates, wantSetattrs := 0, 0
					if unconfirmedDenied {
						wantCreates, wantSetattrs = attempt, attempt
					} else if rollbackWriteOnly {
						wantCreates = attempt
					}
					if files := b.Snapshot(); len(files) != 1 || !files["/"].IsDir || rec.count("CREATE") != wantCreates ||
						rec.count("PUT") != 0 || rec.count("CHMOD") != 0 || rec.count("SETATTR") != wantSetattrs {
						t.Fatalf("attempt %d: files=%v requests=%v", attempt, files, rec.snapshot())
					}
					if unconfirmedDenied && int(matchRevDeletes.Load()) != attempt {
						t.Fatalf("attempt %d: matchRevDeletes=%d, want %d", attempt, matchRevDeletes.Load(), attempt)
					}
				}
				upgraded.Store(true)
				if scenario == "legacy-owner" || scenario == "layer-without-create-mode" || scenario == "identity-only-main" {
					useClient(newClient()) // The legacy 200 status is cached.
				}
				if err := commit(); err != nil {
					t.Fatalf("retry after upgrade: %v, requests=%v", err, rec.snapshot())
				}
				wantCreates, wantSetattrs := 1, 0
				if unconfirmedDenied {
					wantCreates, wantSetattrs = 3, 2
				} else if rollbackWriteOnly {
					wantCreates = 3
				}
				if n, ok := b.Node("/file"); !ok || n.Mode != 0o600 || string(n.Data) != data ||
					rec.count("CREATE") != wantCreates || rec.count("PUT") != 1 || rec.count("CHMOD") != 0 || rec.count("SETATTR") != wantSetattrs {
					t.Fatalf("after upgrade: file=%+v requests=%v", n, rec.snapshot())
				}
			})
		}
	}
}

func TestWritebackRollbackPreservesReplacedAndModifiedInode(t *testing.T) {
	for _, mutation := range []string{"replaced", "modified"} {
		t.Run(mutation, func(t *testing.T) {
			b := testbackend.NewBackend()
			var createdID string
			var matchRevDeletes atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodDelete:
					if r.URL.Query().Get("kind") != "file-if-match-revision" {
						t.Errorf("rollback used unsafe delete selector: %s", r.URL)
						b.Remove("/file")
						w.WriteHeader(http.StatusOK)
						return
					}
					matchRevDeletes.Add(1)
				case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
					b.Seed("/file", nil)
					createdID = b.ObjectID("/file")
					_ = json.NewEncoder(w).Encode(client.CreateFileResult{Revision: 1, ResourceID: createdID})
					if mutation == "replaced" {
						b.Remove("/file")
						b.Seed("/file", []byte("foreign"))
						b.SetNodeMode("/file", 0o644)
					} else {
						putReq, _ := http.NewRequest(http.MethodPut, "/v1/fs/file", strings.NewReader("modified"))
						b.ServeHTTP(httptest.NewRecorder(), putReq)
					}
					return
				case r.URL.Path == "/v2/meta/setattr":
					http.Error(w, `{"code":"ACCESS_DENIED"}`, http.StatusForbidden)
					return
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(ts.Close)
			_, q := openCreateQueue(t, t.TempDir(), newTestClient(ts.URL))
			q.closeSync = true
			entry := stageQueuedCreate(t, q, []byte("private"), false)
			err := q.CommitNow(t.Context(), entry)
			if !client.IsV2MetaAccessDenied(err) || matchRevDeletes.Load() != 1 {
				t.Fatalf("err=%v matchRevDeletes=%d", err, matchRevDeletes.Load())
			}
			n, exists := b.Node("/file")
			if mutation == "replaced" {
				if !exists || n.ResourceID == createdID || string(n.Data) != "foreign" {
					t.Fatalf("replacement lost: exists=%t node=%+v createdID=%q", exists, n, createdID)
				}
			} else if !exists || n.ResourceID != createdID || n.Rev <= 1 || string(n.Data) != "modified" {
				t.Fatalf("modified original lost: exists=%t node=%+v createdID=%q", exists, n, createdID)
			}
		})
	}
}

func TestLostCreateReplySurvivesRollbackRejectionAndReplays(t *testing.T) {
	const data = "private-payload"
	for _, track := range []string{"queue", "cache", "inline"} {
		for _, rejectStatus := range []int{http.StatusBadRequest, http.StatusForbidden} {
			t.Run(fmt.Sprintf("%s/%d", track, rejectStatus), func(t *testing.T) {
				b := testbackend.NewBackend()
				rec := &methodRecorder{}
				var phase atomic.Int32 // 0: commit+lose reply, 1: rolled back, 2: recovered
				var seenKeys []string
				var mu sync.Mutex
				ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && r.URL.Query().Has("create_mode") {
						mu.Lock()
						seenKeys = append(seenKeys, r.Header.Get("X-Dat9-Create-Id"))
						mu.Unlock()
						switch phase.Load() {
						case 0:
							// Capable server commits the keyed 0600 create, then loses the reply.
							b.ServeHTTP(httptest.NewRecorder(), r)
							w.WriteHeader(http.StatusBadGateway)
							return
						case 1:
							// Rolled-back older handler rejects ?create_mode=1 before mutation.
							http.Error(w, `{"error":"rejected during rollback"}`, rejectStatus)
							return
						}
					}
					b.ServeHTTP(w, r)
				})))
				t.Cleanup(ts.Close)
				c := newTestClient(ts.URL)
				ctx := t.Context()

				var commit func() error
				var checkKeyPreserved func(wantKey string)
				switch track {
				case "queue":
					_, q := openCreateQueue(t, t.TempDir(), c)
					q.closeSync = true
					entry := stageQueuedCreate(t, q, []byte(data), false)
					commit = func() error { return q.CommitNow(ctx, entry) }
					checkKeyPreserved = func(wantKey string) {
						t.Helper()
						m, ok := q.index.GetMeta("/file")
						if !ok || m.CreateID != wantKey || entry.createID != wantKey {
							t.Fatalf("queue lost createID: meta=%+v entry=%q want=%q", m, entry.createID, wantKey)
						}
					}
				case "cache":
					u := openCreateUploader(t, t.TempDir(), c)
					u.closeSync = true
					if err := u.cache.PutWithBaseRevAndMode("/file", []byte(data), int64(len(data)), staging.PendingNew, 0, 0o600, true); err != nil {
						t.Fatal(err)
					}
					commit = func() error { return u.UploadSync(ctx, "/file") }
					checkKeyPreserved = func(wantKey string) {
						t.Helper()
						m, ok := u.cache.GetMeta("/file")
						if !ok || m.CreateID != wantKey {
							t.Fatalf("cache lost createID: meta=%+v want=%q", m, wantKey)
						}
					}
				case "inline":
					h := openCloseSyncCreate(t, c, 0o600, Options{})
					t.Cleanup(func() { _ = h.Release(context.Background()) })
					if err := h.Write(ctx, 0, []byte(data)); err != nil {
						t.Fatal(err)
					}
					bh := writebackHandleOf(h)
					commit = func() error { return h.Flush(ctx) }
					checkKeyPreserved = func(wantKey string) {
						t.Helper()
						bh.mu.Lock()
						defer bh.mu.Unlock()
						if bh.create == nil || bh.create.createID != wantKey {
							t.Fatalf("inline lost createID: create=%+v want=%q", bh.create, wantKey)
						}
					}
				}

				// 1. Committed create with lost 502 reply keeps the key.
				if err := commit(); err == nil {
					t.Fatal("lost reply unexpectedly succeeded")
				}
				mu.Lock()
				firstKey := seenKeys[0]
				mu.Unlock()
				if firstKey == "" {
					t.Fatal("missing X-Dat9-Create-Id on first attempt")
				}
				createdID := b.ObjectID("/file")
				if createdID == "" {
					t.Fatal("expected committed reservation on server")
				}
				checkKeyPreserved(firstKey)

				// 2. Retry hits rolled-back server (400 or 403): must NOT clear the key.
				phase.Store(1)
				err := commit()
				if rejectStatus == http.StatusBadRequest {
					if !errors.Is(err, syscall.EOPNOTSUPP) {
						t.Fatalf("rollback 400 = %v, want EOPNOTSUPP", err)
					}
				} else if !client.IsForbidden(err) {
					t.Fatalf("rollback 403 = %v, want 403", err)
				}
				checkKeyPreserved(firstKey)

				// 3. Capable server returns: replay succeeds with the same key and publishes payload.
				phase.Store(2)
				if err := commit(); err != nil {
					t.Fatalf("recovery replay failed: %v, requests=%v", err, rec.snapshot())
				}
				mu.Lock()
				keys := append([]string(nil), seenKeys...)
				mu.Unlock()
				if len(keys) != 3 || keys[1] != firstKey || keys[2] != firstKey {
					t.Fatalf("create keys changed across retries: %v", keys)
				}
				n, ok := b.Node("/file")
				if !ok || n.ResourceID != createdID || n.Mode != 0o600 || string(n.Data) != data || rec.count("PUT") != 1 {
					t.Fatalf("recovered file = %+v (want id=%q mode=0600 data=%q), requests=%v", n, createdID, data, rec.snapshot())
				}
			})
		}
	}
}

func TestReservedUploadRejectsReplacementBeforePathRetry(t *testing.T) {
	const layerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	for _, tc := range []struct {
		name         string
		noID         bool
		wantSetattrs int32
		wantErr      error
	}{
		{"layer", false, 0, client.ErrConflict},
		{"legacy", true, 0, client.ErrConflict},
		{"unsupported", false, 1, client.ErrConflict},
		{"server-upgrade", false, 1, nil},
		{"setattr-retry", false, 2, client.ErrResourceMismatch},
		{"legacy-after-chmod", true, 0, client.ErrResourceMismatch},
		{"legacy-empty-0644-replacement", true, 0, client.ErrResourceMismatch},
		{"legacy-empty-0600-replacement", true, 0, client.ErrResourceMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			rec := &methodRecorder{}
			var setattrs atomic.Int32
			legacyResumedPut := tc.name == "legacy-after-chmod" || tc.name == "legacy-empty-0644-replacement" || tc.name == "legacy-empty-0600-replacement"
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.URL.Path = strings.TrimPrefix(r.URL.Path, "/v1/views/"+layerID)
				switch {
				case (r.URL.Query().Has("create") || r.URL.Query().Has("create_mode")) && rec.count("CREATE") == 1:
					// Despite advertising create_mode_v1, omit the mode or ID
					// on the first reply. Keep enforcing the key on replay.
					reply := httptest.NewRecorder()
					b.ServeHTTP(reply, r)
					if reply.Code != http.StatusOK {
						t.Errorf("initial create failed: %d", reply.Code)
					}
					result := map[string]any{"revision": 1}
					if !tc.noID {
						result["resource_id"] = b.ObjectID("/file")
					}
					if legacyResumedPut {
						result["mode"] = 0o600
					}
					_ = json.NewEncoder(w).Encode(result)
					return
				case r.URL.Path == "/v2/meta/setattr":
					attempt := setattrs.Add(1)
					if tc.name == "unsupported" || tc.name == "server-upgrade" {
						http.NotFound(w, r)
						return
					}
					if attempt == 1 {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				case r.Method == http.MethodPut && legacyResumedPut && rec.count("PUT") == 1:
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				b.ServeHTTP(w, r)
			})))
			t.Cleanup(ts.Close)
			q := newLineageQueue(t, ts.URL)
			q.closeSync = true
			if tc.name == "layer" {
				view, err := q.client.WithView(client.ViewBinding{LayerID: layerID, Fence: 1})
				if err != nil {
					t.Fatal(err)
				}
				q.client = view
			}
			entry := stageQueuedCreate(t, q, []byte("private"), false)
			err := q.CommitNow(t.Context(), entry)
			foreign := "" // Same revision and size, only the ID differs.
			wantMode := uint32(0o644)
			wantCreates, wantPuts, wantHeads := 1, 0, 0
			switch {
			case tc.name == "setattr-retry":
				var me *client.V2MetaError
				if !errors.As(err, &me) || me.StatusCode != http.StatusServiceUnavailable {
					t.Fatalf("first commit = %v, want transient setattr failure", err)
				}
			case legacyResumedPut:
				var se *client.StatusError
				if !errors.As(err, &se) || se.StatusCode != http.StatusServiceUnavailable {
					t.Fatalf("first commit = %v, want transient PUT failure", err)
				}
				if tc.name == "legacy-after-chmod" {
					foreign = "foreign"
				}
				if tc.name == "legacy-empty-0600-replacement" {
					wantMode = 0o600
				}
				wantPuts, wantHeads = 1, 0
			default:
				if !errors.Is(err, syscall.EOPNOTSUPP) {
					t.Fatalf("first commit = %v, want EOPNOTSUPP", err)
				}
				if m, ok := q.index.GetMeta("/file"); !ok || m.CreatedRev != 0 || m.CreateID == "" || m.CreateID != entry.createID {
					t.Fatalf("expected only the create key after EOPNOTSUPP, got %+v", m)
				}
				wantCreates = 2
			}
			if tc.name == "server-upgrade" {
				id := b.ObjectID("/file")
				err = q.CommitNow(t.Context(), entry)
				n, _ := b.Node("/file")
				if err != nil || q.index.HasPending("/file") || q.shadows.Has("/file") ||
					n.ResourceID != id || n.Mode != 0o600 || string(n.Data) != "private" || setattrs.Load() != tc.wantSetattrs ||
					rec.count("CREATE") != wantCreates || rec.count("CHMOD") != 0 || rec.count("PUT") != 1 {
					t.Fatalf("upgraded retry = %v, file = %+v, setattrs = %d, requests = %v", err, n, setattrs.Load(), rec.snapshot())
				}
				return
			}
			b.Seed("/file", []byte(foreign))
			if wantMode != 0o644 {
				b.SetNodeMode("/file", wantMode)
			}
			id := b.ObjectID("/file")
			err = q.CommitNow(t.Context(), entry)
			n, _ := b.Node("/file")
			if !errors.Is(err, tc.wantErr) || !q.index.HasPending("/file") || !q.shadows.Has("/file") ||
				n.ResourceID != id || n.Mode != wantMode || string(n.Data) != foreign || setattrs.Load() != tc.wantSetattrs ||
				rec.count("CREATE") != wantCreates || rec.count("CHMOD") != 0 || rec.count("PUT") != wantPuts || rec.count("HEAD") != wantHeads {
				t.Fatalf("retry = %v, replacement = %+v, setattrs = %d, requests = %v", err, n, setattrs.Load(), rec.snapshot())
			}
		})
	}
}

func TestCommitQueueCreateAfterModeUpdate(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(b)
	t.Cleanup(ts.Close)
	q := newLineageQueue(t, ts.URL)
	q.closeSync = true
	entry := stageQueuedCreate(t, q, []byte("data"), false)
	q.BeforeUpload = func(_ context.Context, path string) error {
		return q.index.UpdateMode(path, 0o640)
	}
	q.OnUploaded = func(e *CommitEntry, _ int64) {
		m, ok := q.index.GetMeta(e.Path)
		if !ok || m.PutGen() != e.PendingIndexGen || m.Generation == e.PendingIndexGen ||
			m.Kind != staging.PendingChmod || m.Mode != 0o640 || !e.created.ModeApplied(0o600) ||
			m.ResourceID != b.ObjectID(e.Path) || m.ResourceID != e.created.ResourceID ||
			m.CreateID != "" || m.CreatedRev != 0 || m.CreatedResourceID != "" || m.CreatedMode != nil || m.CreatedLayout != "" {
			t.Errorf("pending chmod after reserved upload = %+v, create = %+v", m, e.created)
		}
	}
	if err := q.Enqueue(entry); err != nil {
		t.Fatal(err)
	}
	q.DrainAll()
	if n, _ := b.Node("/file"); !entry.settled || n.Mode != 0o640 || string(n.Data) != "data" {
		t.Fatalf("queued create after chmod = %+v, settled=%t", n, entry.settled)
	}
	if _, err := q.index.Put("/file", 4, staging.PendingNew); err != nil {
		t.Fatal(err)
	}
	if err := q.index.RecordCreateIfGeneration("/file", entry.PendingIndexGen, entry.createID, entry.created); err == nil {
		t.Error("accepted the old reservation for a replacement payload")
	}
}

// A lost create reply must reuse the key. Once the reserved PUT lands,
// even a chmod back to the default mode must retry against that inode alone.
func TestReservedUploadBackgroundModeRetry(t *testing.T) {
	for _, worker := range []string{"queue", "uploader"} {
		t.Run(worker, func(t *testing.T) {
			const path = "/file"
			data := []byte("private")
			b := testbackend.NewBackend()
			rec := &methodRecorder{}
			var getMeta func(string) (*staging.WriteBackMeta, bool)
			var updateMode func(string, uint32) error
			ready := make(chan struct{})
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch rec.tag(r) {
				case "CREATE":
					if r.Header.Get("X-Dat9-Create-Id") == "" || r.URL.Query().Get("mode") != "384" {
						t.Errorf("missing keyed 0600 create: %v %v", r.URL, r.Header)
					}
					if rec.count("CREATE") == 1 {
						b.ServeHTTP(httptest.NewRecorder(), r)
						w.WriteHeader(http.StatusBadGateway)
						return
					}
				case "PUT":
					<-ready
					if r.Header.Get("X-Dat9-Expected-Resource") != b.ObjectID(path) || r.Header.Get("X-Dat9-Expected-Revision") != "1" {
						t.Errorf("unfenced reserved PUT: %v", r.Header)
					}
					if err := updateMode(path, 0o644); err != nil {
						t.Errorf("update mode: %v", err)
					}
					// A legacy completion omits the ID. The reservation is
					// still sufficient to target the original inode.
					put := httptest.NewRecorder()
					b.ServeHTTP(put, r)
					if put.Code != http.StatusOK {
						t.Errorf("PUT failed: %d", put.Code)
					}
					n, _ := b.Node(path)
					_ = json.NewEncoder(w).Encode(map[string]int64{"revision": n.Rev})
					return
				case "SETATTR":
					<-ready
					m, ok := getMeta(path)
					if !ok || m.Kind != staging.PendingChmod || m.ResourceID != b.ObjectID(path) ||
						m.Mode != 0o644 || m.CreatedRev != 0 || m.CreateID != "" {
						t.Errorf("chmod checkpoint = %+v", m)
					}
					switch rec.count("SETATTR") {
					case 1:
						http.Error(w, `{"code":"NOT_FOUND"}`, http.StatusNotFound)
						return
					case 2:
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}
				b.ServeHTTP(w, r)
			})))
			t.Cleanup(ts.Close)

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if worker == "queue" {
				q := newLineageQueue(t, ts.URL)
				q.closeSync = true
				getMeta, updateMode = q.index.GetMeta, q.index.UpdateMode
				close(ready)
				if err := q.Enqueue(stageQueuedCreate(t, q, data, false)); err != nil {
					t.Fatal(err)
				}
				if err := q.WaitIdle(ctx); err != nil {
					t.Fatal(err)
				}
				if err := q.PathTerminalFailure(path); err != nil {
					t.Fatal(err)
				}
			} else {
				u := openCreateUploader(t, t.TempDir(), newTestClient(ts.URL))
				u.closeSync = true
				u.client.SetSmallFileThresholdForTests(1 << 20)
				getMeta, updateMode = u.cache.GetMeta, u.cache.UpdateMode
				close(ready)
				if err := u.cache.PutWithBaseRevAndMode(path, data, int64(len(data)), staging.PendingNew, 0, 0o600, true); err != nil {
					t.Fatal(err)
				}
				u.Submit(path)
				if err := u.WaitQueuedOrActiveCtx(ctx, path); err != nil {
					t.Fatal(err)
				}
			}
			if m, ok := getMeta(path); ok {
				t.Errorf("pending metadata after retry = %+v", m)
			}
			if n, ok := b.Node(path); !ok || n.Mode != 0o644 || !bytes.Equal(n.Data, data) {
				t.Errorf("remote file after retry = %+v", n)
			}
			if rec.count("CREATE") != 2 || rec.count("PUT") != 1 || rec.count("SETATTR") != 3 || rec.count("CHMOD") != 0 {
				t.Errorf("requests = %v", rec.snapshot())
			}
		})
	}
}

func TestCommitQueueReservedUploadLostAck(t *testing.T) {
	for _, path := range []string{"worker", "CommitNow"} {
		t.Run(path, func(t *testing.T) { testReservedUploadLostAck(t, path) })
	}
}

func TestWriteBackUploaderReservedUploadLostAck(t *testing.T) {
	for _, path := range []string{"UploadSync", "uploadOne"} {
		t.Run(path, func(t *testing.T) { testReservedUploadLostAck(t, path) })
	}
}

func testReservedUploadLostAck(t *testing.T, path string) {
	t.Helper()
	for _, tc := range []struct {
		name      string
		spill     bool
		wantPuts  int
		wantHeads int
		wantErr   error
	}{
		{"landed", false, 2, 2, nil},
		{"legacy-no-id", false, 1, 0, client.ErrResourceMismatch},
		{"landed-spill", true, 2, 2, nil},
		{"same-size-edit", true, 2, 1, client.ErrConflict},
		{"replacement", false, 2, 1, client.ErrConflict},
		{"resource-mismatch", false, 2, 0, client.ErrResourceMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte("private")
			if tc.spill {
				data = bytes.Repeat([]byte("x"), selfLandVerifyWindow+1)
			}
			wantData := data
			if tc.name == "same-size-edit" {
				wantData = bytes.Clone(data)
				wantData[len(wantData)-1]++
			}
			b := testbackend.NewBackend()
			b.Seed("/file", nil)
			b.SetNodeMode("/file", 0o600)
			id := b.ObjectID("/file")
			reservedID := id
			if strings.HasPrefix(tc.name, "legacy") {
				reservedID = ""
			}
			rec := &methodRecorder{}
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
					_ = json.NewEncoder(w).Encode(client.CreateFileResult{Revision: 1, ResourceID: reservedID, Mode: new(uint32(0o600))})
					return
				case r.Method == http.MethodGet && r.URL.Path == "/v1/fs/file" && tc.name == "legacy-mode-changed-during-read":
					b.SetNodeMode("/file", 0o644)
				case r.Method == http.MethodPut:
					if r.Header.Get("X-Dat9-Expected-Revision") != "1" || r.Header.Get("X-Dat9-Expected-Resource") != reservedID {
						t.Errorf("lost reservation on PUT: %v", r.Header)
					}
					if rec.count("PUT") == 1 {
						// Commit the body, then lose the response at the gateway.
						put := httptest.NewRecorder()
						b.ServeHTTP(put, r)
						if put.Code != http.StatusOK {
							t.Errorf("initial PUT failed: %d", put.Code)
						}
						if tc.name == "replacement" {
							b.Remove("/file")
						}
						if tc.name == "replacement" || tc.name == "same-size-edit" {
							b.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPut, r.URL.Path, bytes.NewReader(wantData)))
						}
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					if tc.name == "resource-mismatch" {
						w.WriteHeader(http.StatusPreconditionFailed)
						return
					}
				}
				b.ServeHTTP(w, r)
			})))
			t.Cleanup(ts.Close)
			var landed int64
			var err error
			// DrainAll stops parked retries. Wait for the background attempt
			// to settle before reading the callback or shutting down.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			wantPending := tc.wantErr != nil
			switch path {
			case "worker", "CommitNow":
				q := newLineageQueue(t, ts.URL)
				q.closeSync = true
				q.client.SetSmallFileThresholdForTests(int64(len(data)) + 1)
				entry := stageQueuedCreate(t, q, data, tc.spill)
				q.OnSuccess = func(_ *CommitEntry, rev int64) { landed = rev }
				if path == "CommitNow" {
					if err := q.CommitNow(t.Context(), entry); err == nil {
						t.Fatal("lost reply returned success")
					}
					err = q.CommitNow(t.Context(), entry)
				} else {
					if err := q.Enqueue(entry); err != nil {
						t.Fatal(err)
					}
					if err := q.WaitIdle(ctx); err != nil {
						t.Fatal(err)
					}
					q.DrainAll()
					err = q.PathTerminalFailure("/file")
				}
				m, pending := q.index.GetMeta("/file")
				if pending != wantPending || q.shadows.Has("/file") != wantPending || pending && path == "worker" && m.Kind != staging.PendingConflict {
					t.Fatalf("pending = %+v, shadow = %t, want pending=%t", m, q.shadows.Has("/file"), wantPending)
				}
			case "UploadSync", "uploadOne":
				cache, cacheErr := staging.NewWriteBackCache(t.TempDir())
				if cacheErr != nil {
					t.Fatal(cacheErr)
				}
				c := newTestClient(ts.URL)
				c.SetSmallFileThresholdForTests(int64(len(data)) + 1)
				u := NewWriteBackUploader(c, cache, 1)
				t.Cleanup(u.DrainAll)
				u.closeSync = true
				u.OnSuccess = func(_ staging.WriteBackMeta, rev int64, gens StagingGens) {
					if gens.ResourceID != reservedID || landed != 0 {
						t.Errorf("unexpected success: resource=%q previous revision=%d", gens.ResourceID, landed)
					}
					landed = rev
				}
				if err := cache.PutWithBaseRevAndMode("/file", data, int64(len(data)), staging.PendingNew, 0, 0o600, true); err != nil {
					t.Fatal(err)
				}
				if path == "UploadSync" {
					if err := u.UploadSync(t.Context(), "/file"); err == nil {
						t.Fatal("lost reply returned success")
					}
					err = u.UploadSync(t.Context(), "/file")
				} else {
					u.uploadOne("/file")
					if err := u.WaitQueuedOrActiveCtx(ctx, "/file"); err != nil {
						t.Fatal(err)
					}
				}
				if cache.HasMeta("/file") != wantPending {
					t.Fatalf("want cache pending=%t, requests=%v", wantPending, rec.snapshot())
				}
			}
			n, _ := b.Node("/file")
			if path != "uploadOne" && !errors.Is(err, tc.wantErr) {
				t.Fatalf("outcome = %v, want %v", err, tc.wantErr)
			}
			if rec.count("CREATE") != 1 || rec.count("PUT") != tc.wantPuts || rec.count("HEAD") != tc.wantHeads {
				t.Fatalf("want one create, %d PUTs and %d HEADs, requests = %v", tc.wantPuts, tc.wantHeads, rec.snapshot())
			}
			if n.Rev <= 1 || !bytes.Equal(n.Data, wantData) || (n.ResourceID != id) != (tc.name == "replacement") {
				t.Fatalf("unexpected remote file after retry: revision=%d id=%q size=%d", n.Rev, n.ResourceID, len(n.Data))
			}
			wantRev := n.Rev
			if wantPending {
				wantRev = 0
			}
			if landed != wantRev {
				t.Fatalf("landed=%d, want %d, requests=%v", landed, wantRev, rec.snapshot())
			}
		})
	}
}

func openCreateQueue(t *testing.T, dir string, c *client.Client) (*staging.Staging, *CommitQueue) {
	t.Helper()
	st, err := staging.NewStaging(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.Recover(); err != nil {
		t.Fatal(err)
	}
	q := NewCommitQueue(c, st.Shadow, st.Pending, st.Journal, 1, 8)
	t.Cleanup(q.DrainAll)
	return st, q
}

func TestCommitQueueResumeCreate(t *testing.T) {
	for _, tc := range []struct {
		name              string
		fallback, replace bool
	}{
		{"restart", false, false},
		{"retry-chmod", true, false},
		{"replacement", false, true},
		{"replacement-before-chmod", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			b := testbackend.NewBackend()
			c := newCreateRetryClient(t, b, tc.fallback, http.StatusServiceUnavailable)
			dir := t.TempDir()
			st, q := openCreateQueue(t, dir, c)
			entry := stageQueuedCreate(t, q, []byte("data"), false)
			if tc.fallback {
				if err := q.CommitNow(ctx, entry); err == nil {
					t.Fatal("expected transient chmod failure")
				}
				m, ok := st.Pending.GetMeta("/file")
				if !ok || m.CreatedRev != 1 || m.CreatedResourceID != b.ObjectID("/file") || m.CreatedMode != nil || entry.created.Revision != 1 {
					t.Fatalf("lost unconfirmed reservation: meta=%+v created=%+v", m, entry.created)
				}
				if tc.replace {
					b.Seed("/file", []byte("foreign"))
					err := q.CommitNow(ctx, entry)
					got, _ := b.Node("/file")
					if !errors.Is(err, client.ErrResourceMismatch) || got.Mode != 0o644 || string(got.Data) != "foreign" || !st.Pending.HasPending("/file") {
						t.Fatalf("chmod retry changed replacement or lost reservation: file=%+v err=%v", got, err)
					}
					return
				}
			}
			if err := q.CommitNow(ctx, entry); err == nil {
				t.Fatal("expected transient PUT failure")
			}
			n, ok := b.Node("/file")
			if !ok || n.Mode != 0o600 || len(n.Data) != 0 {
				t.Fatalf("reserved inode = %+v", n)
			}
			wantMode := uint32(0o600)
			if tc.name == "restart" {
				wantMode = 0o640
				if err := st.Pending.UpdateMode("/file", wantMode); err != nil {
					t.Fatal(err)
				}
			}
			gen := st.Pending.Generation("/file")
			q.DrainAll()
			st.Close()

			st, q = openCreateQueue(t, dir, c)
			entry = q.recoveredEntry("/file")
			if entry == nil || entry.BaseRev != 0 || entry.PendingIndexGen != gen || entry.created.Revision != n.Rev ||
				entry.created.ResourceID != n.ResourceID || entry.created.ContentLayout != client.ContentLayoutSingle ||
				!entry.created.ModeApplied(0o600) || entry.LandedResourceID != n.ResourceID || !entry.DisableAutoResolveLWW || q.batchWriteEligible(entry) {
				t.Fatalf("recovered entry = %+v", entry)
			}
			if tc.replace {
				b.Seed("/file", []byte("foreign"))
			}
			err := q.CommitNow(ctx, entry)
			got, _ := b.Node("/file")
			if tc.replace {
				if !errors.Is(err, client.ErrResourceMismatch) || string(got.Data) != "foreign" || got.Mode != 0o644 || !st.Pending.HasPending("/file") {
					t.Errorf("replacement = %+v, err = %v, want unchanged file and resource mismatch", got, err)
				}
			} else if err != nil || string(got.Data) != "data" || got.Mode != wantMode || got.ResourceID != n.ResourceID || st.Pending.HasPending("/file") {
				t.Errorf("resumed file = %+v, err = %v", got, err)
			}
		})
	}
}

func openCreateUploader(t *testing.T, dir string, c *client.Client) *WriteBackUploader {
	t.Helper()
	cache, err := staging.NewWriteBackCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	u := NewWriteBackUploader(c, cache, 1)
	t.Cleanup(u.DrainAll)
	return u
}

func TestWriteBackUploaderResumeCreate(t *testing.T) {
	for _, backgroundFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("background-first=%t", backgroundFirst), func(t *testing.T) {
			b := testbackend.NewBackend()
			// A conflict must leave the reservation for explicit recovery.
			c := newCreateRetryClient(t, b, false, http.StatusConflict)
			dir := t.TempDir()
			u := openCreateUploader(t, dir, c)
			if err := u.cache.PutWithBaseRevAndMode("/file", []byte("data"), 4, staging.PendingNew, 0, 0o600, true); err != nil {
				t.Fatal(err)
			}
			if backgroundFirst {
				u.uploadOne("/file")
			} else if _, _, err := u.uploadSyncWithMetadata(t.Context(), "/file"); !errors.Is(err, client.ErrConflict) {
				t.Fatalf("first PUT = %v, want conflict", err)
			}
			u.DrainAll()
			u = openCreateUploader(t, dir, c)
			m, ok := u.cache.GetMeta("/file")
			if !ok || m.CreatedRev != 1 || m.CreatedResourceID != b.ObjectID("/file") || !m.CreatedFile().ModeApplied(0o600) {
				t.Fatalf("recovered cache reservation = %+v", m)
			}
			wantMode := uint32(0o600)
			if backgroundFirst {
				wantMode = 0o644
				if err := u.cache.UpdateMode("/file", wantMode); err != nil {
					t.Fatal(err)
				}
				if _, _, err := u.uploadSyncWithMetadata(t.Context(), "/file"); err != nil {
					t.Fatal(err)
				}
			} else {
				u.uploadOne("/file")
			}
			if n, ok := b.Node("/file"); !ok || string(n.Data) != "data" || n.Mode != wantMode || u.cache.HasMeta("/file") {
				t.Errorf("resumed file = %+v, want data and mode %o with cache cleared", n, wantMode)
			}
		})
	}
}

func openCloseSyncCreate(t *testing.T, cl *client.Client, mode uint32, opts Options) fs.Handle {
	t.Helper()
	opts.Client, opts.Policy = cl, PolicyCloseSync
	wb, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}
	res, err := ch.Dispatch(t.Context(), &fs.Op{Kind: fs.OpCreate, Path: "/file",
		Flags: syscall.O_CREAT | syscall.O_RDWR, Kernel: &gofuse.CreateIn{}, Mode: mode, HasMode: true})
	if err != nil {
		t.Fatal(err)
	}
	return res.Handle
}

func TestScopedCloseSyncCreateMode(t *testing.T) {
	for _, mode := range []uint32{0o600, 0} {
		for _, tc := range []struct {
			boundary string
			data     string
			wantPuts int
		}{
			{"flush", "", 0}, {"flush", "private", 1},
			{"sync", "", 0}, {"sync", "private", 1},
			{"cache", "", 0}, {"cache", "private", 1},
			{"queue", "private", 1},
		} {
			t.Run(fmt.Sprintf("%04o/%s/size=%d", mode, tc.boundary, len(tc.data)), func(t *testing.T) {
				ctx := t.Context()
				b := testbackend.NewBackend()
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.URL.Query().Has("chmod") || r.URL.Path == "/v2/meta/setattr":
						t.Error("ordinary create attempted chmod")
						w.WriteHeader(http.StatusForbidden)
						return
					case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
						if r.URL.Query().Get("mode") != fmt.Sprint(mode) {
							t.Errorf("create query = %s, want mode %04o", r.URL.RawQuery, mode)
						}
					case r.Method == http.MethodPut:
						n, ok := b.Node("/file")
						if !ok || n.Mode != mode || n.ResourceID == "" ||
							r.Header.Get("X-Dat9-Expected-Resource") != n.ResourceID ||
							r.Header.Get("X-Dat9-Expected-Revision") != fmt.Sprint(n.Rev) {
							t.Errorf("PUT without a matching private reservation: %+v", n)
						}
					}
					b.ServeHTTP(w, r)
				}))
				t.Cleanup(ts.Close)
				var opts Options
				if tc.boundary == "cache" || tc.boundary == "queue" {
					opts.WriteCacheDir = t.TempDir()
				}
				if tc.boundary == "queue" {
					opts.Staging = mustStaging(t)
				}
				h := openCloseSyncCreate(t, client.NewWithToken(ts.URL, "scoped-read-write"), mode, opts)
				if tc.boundary == "queue" {
					// Exercise the queue fallback without a large test payload.
					writebackHandleOf(h).w.wbCacheMaxBytes = 1
				}
				if tc.data != "" {
					if err := h.Write(ctx, 0, []byte(tc.data)); err != nil {
						t.Fatal(err)
					}
				}
				commit := h.Flush
				if tc.boundary == "sync" {
					commit = h.Sync
				}
				if err := commit(ctx); err != nil {
					t.Fatal(err)
				}
				n, ok := b.Node("/file")
				if !ok || n.Mode != mode || string(n.Data) != tc.data {
					t.Fatalf("remote file = %+v, want %04o and %q", n, mode, tc.data)
				}
				bh := writebackHandleOf(h)
				bh.mu.Lock()
				pending := bh.hasPendingMode
				bh.mu.Unlock()
				if pending {
					t.Error("confirmed creation mode still pending")
				}
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if req := b.Requests(); req["POST /v1/fs/file"] != 1 || req["PUT /v1/fs/file"] != tc.wantPuts {
					t.Fatalf("unexpected publications: %v", req)
				}
			})
		}
	}
}

// Lose only the initial POST reply, before any reservation can be observed.
func newLostCreateReplyClient(t *testing.T, b *testbackend.Backend, mode uint32) (*client.Client, *methodRecorder) {
	t.Helper()
	rec := &methodRecorder{}
	var firstID atomic.Value
	ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch rec.tag(r) {
		case "CREATE":
			id := r.Header.Get("X-Dat9-Create-Id")
			if raw, err := hex.DecodeString(id); err != nil || len(raw) != 16 || r.URL.Query().Get("mode") != fmt.Sprint(mode) {
				t.Errorf("create ID = %q, query = %s", id, r.URL.RawQuery)
			}
			if rec.count("CREATE") == 1 {
				firstID.Store(id)
				reply := httptest.NewRecorder()
				b.ServeHTTP(reply, r)
				if reply.Code != http.StatusOK {
					t.Errorf("initial create failed: %d", reply.Code)
				}
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			if id != firstID.Load() {
				t.Errorf("create ID changed from %q to %q", firstID.Load(), id)
			}
		case "PUT":
			n, ok := b.Node("/file")
			if !ok || n.Mode != mode || n.ResourceID == "" || r.Header.Get("X-Dat9-Expected-Resource") != n.ResourceID ||
				r.Header.Get("X-Dat9-Expected-Revision") != fmt.Sprint(n.Rev) {
				t.Errorf("PUT lost reservation: file=%+v headers=%v", n, r.Header)
			}
		}
		b.ServeHTTP(w, r)
	})))
	t.Cleanup(ts.Close)
	return newTestClient(ts.URL), rec
}

func TestCloseSyncLostCreateReply(t *testing.T) {
	for _, mode := range []uint32{0o600, 0} {
		for _, path := range []string{"inline", "cache-restage", "replacement"} {
			t.Run(fmt.Sprintf("%04o/%s", mode, path), func(t *testing.T) {
				ctx := t.Context()
				b := testbackend.NewBackend()
				c, rec := newLostCreateReplyClient(t, b, mode)
				var opts Options
				if path == "cache-restage" {
					opts.WriteCacheDir = t.TempDir()
				}
				h := openCloseSyncCreate(t, c, mode, opts)
				data := "private"
				if err := h.Write(ctx, 0, []byte(data)); err != nil {
					t.Fatal(err)
				}
				if err := h.Flush(ctx); fs.StatusOf(err) != gofuse.Status(syscall.EAGAIN) {
					t.Fatalf("first flush = %v, want EAGAIN", err)
				}
				first, ok := b.Node("/file")
				if !ok || first.Mode != mode || len(first.Data) != 0 || rec.count("CREATE") != 1 || rec.count("PUT") != 0 {
					t.Fatalf("after lost reply: file=%+v requests=%v", first, rec.snapshot())
				}
				if path == "replacement" {
					// Even identical mode, revision and size do not prove ownership.
					b.Seed("/file", nil)
					b.SetNodeMode("/file", mode)
					id := b.ObjectID("/file")
					if err := h.Flush(ctx); fs.StatusOf(err) != gofuse.Status(syscall.EEXIST) {
						t.Errorf("retry = %v, want EEXIST", err)
					}
					if err := h.Release(ctx); fs.StatusOf(err) != gofuse.Status(syscall.EEXIST) {
						t.Errorf("release = %v, want EEXIST", err)
					}
					if n, _ := b.Node("/file"); n.ResourceID != id || len(n.Data) != 0 || rec.count("PUT") != 0 {
						t.Fatalf("replacement changed: %+v, requests=%v", n, rec.snapshot())
					}
					return
				}
				if path == "cache-restage" {
					if err := h.Write(ctx, int64(len(data)), []byte("-edited")); err != nil {
						t.Fatal(err)
					}
					data += "-edited"
				}
				if err := h.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if n, _ := b.Node("/file"); n.ResourceID != first.ResourceID || n.Mode != mode || string(n.Data) != data ||
					rec.count("CREATE") != 2 || rec.count("PUT") != 1 || rec.count("CHMOD") != 0 {
					t.Fatalf("retry: file=%+v requests=%v", n, rec.snapshot())
				}
			})
		}
	}
}

func TestLostCreateReplyWithInterveningEdit(t *testing.T) {
	for _, path := range []string{"inline", "queue", "cache", "empty"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			var mu sync.Mutex
			var id string
			var n testbackend.Node
			rec := &methodRecorder{}
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch rec.tag(r) {
				case "CREATE":
					key := r.Header.Get("X-Dat9-Create-Id")
					if n.Rev == 0 {
						id = key
						n = testbackend.Node{Rev: 1, ResourceID: "original", Mode: 0o600}
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					if key == "" || key != id {
						t.Errorf("replayed create ID %q, want %q", key, id)
					}
					_ = json.NewEncoder(w).Encode(client.CreateFileResult{Revision: n.Rev, ResourceID: n.ResourceID, Mode: &n.Mode})
				case "PUT":
					n.Data, _ = io.ReadAll(r.Body)
					n.Rev++
				case "HEAD":
					if n.Rev == 0 {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.Header().Set("X-Dat9-Resource-ID", n.ResourceID)
					w.Header().Set("X-Dat9-Revision", fmt.Sprint(n.Rev))
					w.Header().Set("Content-Length", fmt.Sprint(len(n.Data)))
				case "GET":
					_, _ = w.Write([]byte(`{"inline_threshold":50000,"storage_capabilities":{"create_mode_v1":true,"completion_identity_v1":true}}`))
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusForbidden)
				}
			})))
			t.Cleanup(ts.Close)
			c := newTestClient(ts.URL)
			data := []byte("private")
			edit := func(err error) {
				t.Helper()
				if err == nil || rec.count("CREATE") != 1 {
					t.Fatalf("lost reply = %v, requests = %v", err, rec.snapshot())
				}
				mu.Lock()
				n.Rev, n.Data = 2, []byte("foreign")
				mu.Unlock()
			}
			var err error
			switch path {
			case "inline":
				h := openCloseSyncCreate(t, c, 0o600, Options{})
				defer func() { _ = h.Release(ctx) }()
				if err := h.Write(ctx, 0, data); err != nil {
					t.Fatal(err)
				}
				edit(h.Flush(ctx))
				err = h.Flush(ctx)
				bh := writebackHandleOf(h)
				bh.mu.Lock()
				if !bh.dirty || bh.create == nil || bh.create.created.Revision != 0 {
					t.Errorf("dirty=%t create=%+v", bh.dirty, bh.create)
				}
				bh.mu.Unlock()
			case "queue", "empty":
				_, q := openCreateQueue(t, t.TempDir(), c)
				q.closeSync = true
				if path == "empty" {
					data = nil
				}
				entry := stageQueuedCreate(t, q, data, false)
				edit(q.CommitNow(ctx, entry))
				if path == "queue" {
					if err := q.Enqueue(entry); err != nil {
						t.Fatal(err)
					}
					q.DrainAll()
					err = q.PathTerminalFailure("/file")
				} else {
					err = q.CommitNow(ctx, entry)
				}
				if m, ok := q.index.GetMeta("/file"); !ok || m.CreatedRev != 0 || !q.shadows.Has("/file") {
					t.Errorf("pending reservation = %+v", m)
				}
			case "cache":
				u := openCreateUploader(t, t.TempDir(), c)
				u.closeSync = true
				if err := u.cache.PutWithBaseRevAndMode("/file", data, int64(len(data)), staging.PendingNew, 0, 0o600, true); err != nil {
					t.Fatal(err)
				}
				edit(u.UploadSync(ctx, "/file"))
				err = u.UploadSync(ctx, "/file")
				if m, ok := u.cache.GetMeta("/file"); !ok || m.CreatedRev != 0 {
					t.Errorf("pending reservation = %+v", m)
				}
			}
			if !errors.Is(err, client.ErrConflict) {
				t.Errorf("retry = %v, want conflict", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if n.Rev != 2 || string(n.Data) != "foreign" || n.ResourceID != "original" ||
				rec.count("CREATE") != 2 || rec.count("PUT") != 0 || rec.count("CHMOD") != 0 {
				t.Fatalf("file = %+v, requests = %v", n, rec.snapshot())
			}
		})
	}
}

func TestLostCreateReplyAfterRestart(t *testing.T) {
	for _, path := range []string{"queue", "cache"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			b := testbackend.NewBackend()
			c, rec := newLostCreateReplyClient(t, b, 0o600)
			dir := t.TempDir()
			data := []byte("private")
			if path == "queue" {
				st, q := openCreateQueue(t, dir, c)
				q.closeSync = true
				if err := q.CommitNow(ctx, stageQueuedCreate(t, q, data, false)); err == nil {
					t.Fatal("lost create reply returned success")
				}
				if err := q.index.UpdateMode("/file", 0o640); err != nil {
					t.Fatal(err)
				}
				q.DrainAll()
				st.Close()
				_, q = openCreateQueue(t, dir, c)
				entry := q.recoveredEntry("/file")
				if entry == nil || entry.createID == "" || entry.created.Revision != 0 || q.batchWriteEligible(entry) {
					t.Fatalf("recovered create = %+v", entry)
				}
				if err := q.CommitNow(ctx, entry); err != nil || q.index.HasPending("/file") {
					t.Fatalf("resumed commit = %v, pending=%t", err, q.index.HasPending("/file"))
				}
			} else {
				u := openCreateUploader(t, dir, c)
				u.closeSync = true
				if err := u.cache.PutWithBaseRevAndMode("/file", data, int64(len(data)), staging.PendingNew, 0, 0o600, true); err != nil {
					t.Fatal(err)
				}
				if err := u.UploadSync(ctx, "/file"); err == nil {
					t.Fatal("lost create reply returned success")
				}
				if err := u.cache.UpdateMode("/file", 0o640); err != nil {
					t.Fatal(err)
				}
				u.DrainAll()
				u = openCreateUploader(t, dir, c)
				if m, ok := u.cache.GetMeta("/file"); !ok || m.CreateID == "" || m.CreatedRev != 0 {
					t.Fatalf("recovered create = %+v", m)
				}
				if err := u.UploadSync(ctx, "/file"); err != nil || u.cache.HasMeta("/file") {
					t.Fatalf("resumed upload = %v, pending=%t", err, u.cache.HasMeta("/file"))
				}
			}
			if n, _ := b.Node("/file"); n.Mode != 0o640 || !bytes.Equal(n.Data, data) || rec.count("CREATE") != 2 || rec.count("PUT") != 1 {
				t.Fatalf("retry: file=%+v requests=%v", n, rec.snapshot())
			}
		})
	}
}

func TestCloseSyncResumeCreate(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		legacy, replace, cache, restage bool
	}{
		{name: "native"},
		{name: "legacy-chmod", legacy: true},
		{name: "replacement", replace: true},
		{name: "cache", cache: true},
		{name: "cache-restage", cache: true, restage: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			b := testbackend.NewBackend()
			cl := newCreateRetryClient(t, b, tc.legacy, http.StatusServiceUnavailable)
			var opts Options
			if tc.cache {
				opts.WriteCacheDir = t.TempDir()
			}
			h := openCloseSyncCreate(t, cl, 0o600, opts)
			if err := h.Write(ctx, 0, []byte("private")); err != nil {
				t.Fatal(err)
			}
			if tc.legacy && h.Flush(ctx) == nil {
				t.Fatal("expected fallback chmod failure")
			}
			first := h.Sync
			if tc.cache {
				first = h.Flush
			}
			if err := first(ctx); err == nil {
				t.Fatal("expected PUT failure")
			}
			if tc.replace {
				b.Seed("/file", []byte("replacement"))
				if err := h.Flush(ctx); !errors.Is(err, client.ErrResourceMismatch) {
					t.Fatalf("retry after replacement: %v", err)
				}
				_ = h.Release(ctx)
				if n, _ := b.Node("/file"); n.Mode != 0o644 || string(n.Data) != "replacement" {
					t.Fatalf("replacement changed: %+v", n)
				}
				return
			}
			wantData := "private"
			if tc.restage {
				if err := h.Write(ctx, int64(len(wantData)), []byte("-edited")); err != nil {
					t.Fatal(err)
				}
				wantData += "-edited"
			}
			if err := h.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := h.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if n, _ := b.Node("/file"); n.Mode != 0o600 || string(n.Data) != wantData {
				t.Fatalf("retried file = %+v, want mode 0600 and %q", n, wantData)
			}
			if wb := writebackHandleOf(h).w; wb.wbCache != nil && wb.wbCache.HasMeta("/file") {
				t.Fatalf("cache entry remained after retried flush")
			}
		})
	}
}

func checkSettledCreate(t *testing.T, h fs.Handle, rev int64, resourceID string) {
	t.Helper()
	bh := writebackHandleOf(h)
	bh.mu.Lock()
	defer bh.mu.Unlock()
	if bh.dirty || bh.isNew || bh.create != nil || bh.hasPendingMode || bh.baseRev != rev || bh.resourceID != resourceID {
		t.Errorf("after flush: dirty=%t new=%t create=%+v mode pending=%t rev=%d id=%q, want clean at %d/%q",
			bh.dirty, bh.isNew, bh.create, bh.hasPendingMode, bh.baseRev, bh.resourceID, rev, resourceID)
	}
}

func TestCloseSyncLegacyCreateWithoutResourceID(t *testing.T) {
	for _, tc := range []struct {
		name, data  string
		failFirst   bool
		omitMode    bool
		replacement []byte
		replaceMode uint32
		wantErr     error
	}{
		{"size=0", "", false, false, nil, 0, nil},
		{"size=7", "private", false, false, nil, 0, nil},
		{"missing-mode-empty-replacement", "private", true, true, nil, 0o644, client.ErrResourceMismatch},
		{"missing-mode-nonempty", "private", true, true, []byte("foreign"), 0o644, client.ErrResourceMismatch},
		{"same-mode-empty-replacement", "private", true, false, nil, 0o600, client.ErrResourceMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			rec := &methodRecorder{}
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
					b.Seed("/file", nil)
					b.SetNodeMode("/file", 0o600)
					_ = json.NewEncoder(w).Encode(map[string]any{"revision": 1, "mode": 0o600})
					return
				case tc.omitMode && r.Method == http.MethodHead:
					if n, ok := b.Node("/file"); ok {
						w.Header().Set("X-Dat9-Revision", fmt.Sprint(n.Rev))
						w.Header().Set("Content-Length", fmt.Sprint(len(n.Data)))
						return
					}
				case r.Method == http.MethodPut:
					n, _ := b.Node("/file")
					if n.Mode != 0o600 || r.Header.Get("X-Dat9-Expected-Revision") != "1" || len(r.Header.Values("X-Dat9-Expected-Resource")) != 0 {
						t.Errorf("legacy PUT without private reservation or with wrong preconditions: mode=%o headers=%v", n.Mode, r.Header)
					}
					if tc.failFirst && rec.count("PUT") == 1 {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}
				b.ServeHTTP(w, r)
			})))
			t.Cleanup(ts.Close)
			ctx := t.Context()
			h := openCloseSyncCreate(t, newTestClient(ts.URL), 0o600, Options{})
			wantPuts := 0
			if tc.data != "" {
				wantPuts = 1
				if err := h.Write(ctx, 0, []byte(tc.data)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.failFirst {
				if err := h.Flush(ctx); err == nil || rec.count("PUT") != 1 {
					t.Fatalf("first PUT = %v, requests = %v", err, rec.snapshot())
				}
				b.Seed("/file", tc.replacement)
				if tc.replaceMode != 0o644 {
					b.SetNodeMode("/file", tc.replaceMode)
				}
				err := h.Flush(ctx)
				_ = h.Release(ctx)
				if n, _ := b.Node("/file"); !errors.Is(err, tc.wantErr) || n.Mode != tc.replaceMode || !bytes.Equal(n.Data, tc.replacement) || rec.count("PUT") != 1 || rec.count("CHMOD") != 0 {
					t.Fatalf("retry = %v, want %v, file = %+v, requests = %v", err, tc.wantErr, n, rec.snapshot())
				}
				return
			}
			if err := h.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			n, _ := b.Node("/file")
			wantID := ""
			if tc.data != "" {
				wantID = n.ResourceID
			}
			checkSettledCreate(t, h, n.Rev, wantID)
			if err := h.Release(ctx); err != nil {
				t.Fatal(err)
			}
			if n.Mode != 0o600 || string(n.Data) != tc.data || rec.count("CREATE") != 1 || rec.count("CHMOD") != 0 || rec.count("PUT") != wantPuts {
				t.Fatalf("legacy create = %+v, requests = %v", n, rec.snapshot())
			}
		})
	}
}

func TestCloseSyncModeCreateLostAck(t *testing.T) {
	const data = "private"
	for _, tc := range []struct {
		name     string
		wantErr  error
		wantPuts int
	}{
		{"landed", nil, 1},
		{"stale-head", nil, 2},
		{"append-after-lost-put", nil, 2},
		{"append-after-lost-put-foreign-edit", client.ErrConflict, 1},
		{"truncate-zero-after-lost-put", nil, 2},
		{"truncate-zero-after-lost-put-foreign-edit", client.ErrConflict, 1},
		{"second-lost-put-after-rebase", nil, 3},
		{"second-lost-zero-truncate-after-rebase", nil, 3},
		{"second-lost-put-same-payload-retry", nil, 2},
		{"replacement", client.ErrResourceMismatch, 1},
		{"missing-id", client.ErrResourceMismatch, 1},
		{"replacement-during-read", client.ErrResourceMismatch, 1},
		{"legacy-same-bytes-replacement", client.ErrResourceMismatch, 1},
		{"legacy-same-mode-same-bytes-replacement", client.ErrResourceMismatch, 1},
		{"same-size-edit", client.ErrConflict, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var n testbackend.Node
			reservedID := "original"
			if strings.HasPrefix(tc.name, "legacy-") {
				reservedID = ""
			}
			rec := &methodRecorder{}
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"inline_threshold":50000,"storage_capabilities":{"create_mode_v1":true,"completion_identity_v1":true}}`))
				case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
					n = testbackend.Node{Rev: 1, ResourceID: reservedID, Mode: 0o600}
					_ = json.NewEncoder(w).Encode(client.CreateFileResult{Revision: n.Rev, ResourceID: n.ResourceID, Mode: &n.Mode})
				case r.Method == http.MethodPut:
					expected := int64(1)
					secondLost := strings.HasPrefix(tc.name, "second-lost-")
					if (tc.name == "append-after-lost-put" || tc.name == "truncate-zero-after-lost-put" || secondLost) && rec.count("PUT") == 2 {
						expected = 2
					} else if secondLost && rec.count("PUT") >= 3 {
						expected = 3
					}
					if r.Header.Get("X-Dat9-Expected-Revision") != fmt.Sprint(expected) || r.Header.Get("X-Dat9-Expected-Resource") != reservedID {
						t.Errorf("lost reservation on PUT: %v", r.Header)
					}
					if n.Rev != expected {
						w.WriteHeader(http.StatusConflict)
						return
					}
					n.Data, _ = io.ReadAll(r.Body)
					n.Rev++
					if n.Rev == 2 || (secondLost && n.Rev == 3) {
						// The upload committed, but the gateway lost its reply.
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"revision": n.Rev})
				case r.Method == http.MethodHead:
					if n.Rev == 0 {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.Header().Set("X-Dat9-Resource-ID", n.ResourceID)
					w.Header().Set("X-Dat9-Mode", fmt.Sprint(n.Mode))
					if tc.name == "stale-head" && rec.count("PUT") == 1 {
						w.Header().Set("X-Dat9-Revision", "1")
						return
					}
					w.Header().Set("X-Dat9-Revision", fmt.Sprint(n.Rev))
					w.Header().Set("Content-Length", fmt.Sprint(len(n.Data)))
				case r.Method == http.MethodGet:
					if tc.name == "replacement-during-read" {
						n.ResourceID = "replacement"
					}
					_, _ = w.Write(n.Data)
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			})))
			t.Cleanup(ts.Close)
			ctx := t.Context()
			h := openCloseSyncCreate(t, newTestClient(ts.URL), 0o600, Options{})
			if err := h.Write(ctx, 0, []byte(data)); err != nil {
				t.Fatal(err)
			}
			if err := h.Flush(ctx); err == nil {
				t.Fatal("lost reply returned success")
			}
			mu.Lock()
			if n.Rev != 2 || string(n.Data) != data || n.Mode != 0o600 {
				t.Errorf("unacknowledged file = %+v", n)
			}
			switch tc.name {
			case "replacement":
				n.ResourceID = "replacement"
			case "missing-id":
				n.ResourceID = ""
			case "same-size-edit", "append-after-lost-put-foreign-edit", "truncate-zero-after-lost-put-foreign-edit":
				n.Data = []byte("foreign")
			case "legacy-same-bytes-replacement":
				n = testbackend.Node{Rev: 2, Mode: 0o644, Data: []byte(data)}
			case "legacy-same-mode-same-bytes-replacement":
				n = testbackend.Node{Rev: 2, ResourceID: "replacement", Mode: 0o600, Data: []byte(data)}
			}
			mu.Unlock()

			wantRev := int64(2)
			switch {
			case strings.HasPrefix(tc.name, "append-after-lost-put"):
				if err := h.Write(ctx, int64(len(data)), []byte("-more!")); err != nil {
					t.Fatal(err)
				}
				wantRev = 3
			case strings.HasPrefix(tc.name, "truncate-zero-after-lost-put"):
				if err := writebackHandleOf(h).truncateLocal(ctx, 0); err != nil {
					t.Fatal(err)
				}
				wantRev = 3
			case tc.name == "second-lost-put-after-rebase":
				if err := h.Write(ctx, int64(len(data)), []byte("-more!")); err != nil {
					t.Fatal(err)
				}
				if err := h.Flush(ctx); err == nil {
					t.Fatal("second lost reply returned success")
				}
				if err := h.Write(ctx, int64(len("private-more!")), []byte("-v3")); err != nil {
					t.Fatal(err)
				}
				wantRev = 4
			case tc.name == "second-lost-zero-truncate-after-rebase":
				if err := writebackHandleOf(h).truncateLocal(ctx, 0); err != nil {
					t.Fatal(err)
				}
				if err := h.Flush(ctx); err == nil {
					t.Fatal("second lost zero-truncate reply returned success")
				}
				if err := h.Write(ctx, 0, []byte("v3-after-empty")); err != nil {
					t.Fatal(err)
				}
				wantRev = 4
			case tc.name == "second-lost-put-same-payload-retry":
				if err := h.Write(ctx, int64(len(data)), []byte("-more!")); err != nil {
					t.Fatal(err)
				}
				if err := h.Flush(ctx); err == nil {
					t.Fatal("second lost reply returned success")
				}
				wantRev = 3
			}
			if err := h.Flush(ctx); !errors.Is(err, tc.wantErr) {
				t.Fatalf("retry = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr == nil {
				checkSettledCreate(t, h, wantRev, "original")
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				bh := writebackHandleOf(h)
				bh.mu.Lock()
				if !bh.dirty || bh.create == nil || bh.create.created.ResourceID != reservedID {
					t.Errorf("rejected retry lost dirty reservation: dirty=%t create=%+v", bh.dirty, bh.create)
				}
				bh.mu.Unlock()
				_ = h.Release(ctx)
			}
			if rec.count("CREATE") != 1 || rec.count("PUT") != tc.wantPuts {
				t.Fatalf("unexpected publications: %v", rec.snapshot())
			}
			mu.Lock()
			defer mu.Unlock()
			if tc.name == "append-after-lost-put" && (n.Rev != 3 || string(n.Data) != "private-more!") {
				t.Errorf("appended file = %+v", n)
			}
			if tc.name == "truncate-zero-after-lost-put" && (n.Rev != 3 || len(n.Data) != 0) {
				t.Errorf("truncated file = %+v", n)
			}
			if tc.name == "second-lost-put-after-rebase" && (n.Rev != 4 || string(n.Data) != "private-more!-v3") {
				t.Errorf("chained rebased file = %+v", n)
			}
			if tc.name == "second-lost-zero-truncate-after-rebase" && (n.Rev != 4 || string(n.Data) != "v3-after-empty") {
				t.Errorf("chained zero-truncate file = %+v", n)
			}
			if tc.name == "second-lost-put-same-payload-retry" && (n.Rev != 3 || string(n.Data) != "private-more!") {
				t.Errorf("same-payload rebased retry file = %+v", n)
			}
			if (tc.name == "append-after-lost-put-foreign-edit" || tc.name == "truncate-zero-after-lost-put-foreign-edit") && (n.Rev != 2 || string(n.Data) != "foreign") {
				t.Errorf("foreign edit overwritten: %+v", n)
			}
		})
	}
}

func TestCloseSyncModeCreateConflict(t *testing.T) {
	b := testbackend.NewBackend()
	ch, wb := newStack(t, PolicyCloseSync, b)
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	h := createModeFile(t, ch, "/file", 0o600)
	if err := h.Write(t.Context(), 0, []byte("private")); err != nil {
		t.Fatal(err)
	}
	b.Seed("/file", []byte("other"))
	if err := h.Flush(t.Context()); err == nil {
		t.Fatal("expected a conflicting create")
	}
	_ = h.Release(t.Context())
	if n, _ := b.Node("/file"); n.Mode != 0o644 || string(n.Data) != "other" {
		t.Fatalf("raced occupant changed: %+v", n)
	}
}

func TestScopedExclusiveCreateAndChmod(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		policy                  Policy
		exclusive, queue, cache bool
	}{
		{"shared", PolicyWriteBack, false, false, false},
		{"exclusive", PolicyWriteBack, true, false, false},
		{"exclusive-queue", PolicyWriteBack, true, true, false},
		{"exclusive-cache", PolicyWriteBack, true, true, true},
		{"close-sync", PolicyCloseSync, false, false, false},
		{"write-sync", PolicyWriteSync, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			b := testbackend.NewBackend()
			var denied atomic.Int32
			var retried atomic.Bool
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"inline_threshold":50000,"storage_capabilities":{"batch_write_mode_v1":true,"create_mode_v1":true,"completion_identity_v1":true}}`))
					return
				case r.URL.Path == "/v1/fs:batch-write":
					var req struct {
						Items []client.BatchWriteItem `json:"items"`
					}
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					results := make([]client.BatchWriteResult, len(req.Items))
					for i, item := range req.Items {
						if !strings.HasPrefix(item.Path, "/private") || !item.HasMode || item.ExpectedRevision != 0 {
							t.Errorf("unexpected batch item %+v", item)
						}
						// A scoped token with only write cannot set hasMode, even
						// for 0000. Reject before writing any bytes.
						denied.Add(1)
						results[i] = client.BatchWriteResult{Path: item.Path, Status: http.StatusForbidden, Revision: 0}
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
					return
				case r.Method == http.MethodHead && (r.URL.Path == "/v1/fs/config.lock" || strings.HasPrefix(r.URL.Path, "/v1/fs/private")):
					http.Error(w, "no read grant", http.StatusForbidden)
					return
				case strings.HasPrefix(r.URL.Path, "/v1/fs/private"):
					if r.URL.Query().Has("chmod") {
						t.Errorf("mktemp issued chmod for %s", r.URL.Path)
						http.Error(w, "chmod denied", http.StatusForbidden)
						return
					}
					if r.Method == http.MethodPut {
						n, exists := b.Node(strings.TrimPrefix(r.URL.Path, "/v1/fs"))
						if !exists || n.Mode == 0o644 || r.Header.Get("X-Dat9-Expected-Revision") != fmt.Sprint(n.Rev) {
							t.Errorf("PUT without a conditional private create for %s: %+v", r.URL.Path, n)
						}
						if tc.queue && r.URL.Path == "/v1/fs/private-written" {
							if id := r.Header.Get("X-Dat9-Expected-Resource"); id == "" || id != n.ResourceID {
								t.Errorf("PUT resource = %q, want %q", id, n.ResourceID)
							}
							if !retried.Swap(true) {
								http.Error(w, "retry content upload", http.StatusServiceUnavailable)
								return
							}
						}
					}
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(ts.Close)
			cl := client.New(ts.URL, "")
			cl.Warm(ctx)
			if !cl.CachedBatchWriteModeSupported() {
				t.Fatal("batch mode was not negotiated")
			}
			opts := Options{Client: cl, Policy: tc.policy, Exclusive: tc.exclusive, UploadConcurrency: 1}
			if tc.queue {
				opts.Staging = mustStaging(t)
				opts.BatchWindow = 500 * time.Millisecond
				opts.BatchMaxFiles = 2
			}
			if tc.cache {
				cache, err := staging.NewWriteBackCache(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				opts.WriteCache = cache
			}
			wb, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			terminal, err := core.New(cl, core.Options{Exclusive: opts.Exclusive})
			if err != nil {
				t.Fatal(err)
			}
			dc := dircache.New(time.Minute)
			terminal.Attach(dc)
			ch, err := fs.NewChain(wb, terminal)
			if err != nil {
				t.Fatal(err)
			}
			type file struct {
				path, data     string
				initial, final uint32
			}
			openAndFlush := func(f file) fs.Handle {
				t.Helper()
				// A local negative lets an exclusive mount defer without
				// read access. Also exercise an uncached, denied probe.
				if strings.HasPrefix(f.path, "/private") && f.path != "/private-no-read" {
					dc.MarkNegative("/", strings.TrimPrefix(f.path, "/"))
				}
				res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: f.path,
					Flags: syscall.O_CREAT | syscall.O_EXCL | syscall.O_RDWR, Kernel: &gofuse.CreateIn{}, Mode: f.initial, HasMode: true})
				if err != nil {
					t.Fatalf("create %s: %v", f.path, err)
				}
				if n, ok := b.Node(f.path); (!tc.queue && !ok) || (ok && n.Mode != f.initial) {
					t.Fatalf("initial %s = %+v, want %o", f.path, n, f.initial)
				}
				if f.data != "" {
					if err := res.Handle.Write(ctx, 0, []byte(f.data)); err != nil {
						t.Fatal(err)
					}
				}
				if f.final != f.initial {
					if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: f.path, Handle: res.Handle, HasMode: true, Mode: f.final, Size: -1}); err != nil {
						t.Fatalf("fchmod %s: %v", f.path, err)
					}
				}
				if err := res.Handle.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				return res.Handle
			}
			create := func(f file) {
				t.Helper()
				if err := openAndFlush(f).Release(ctx); err != nil {
					t.Fatal(err)
				}
			}
			check := func(f file) {
				t.Helper()
				if n, ok := b.Node(f.path); !ok || n.Mode != f.final || string(n.Data) != f.data {
					t.Fatalf("final %s = %+v, want mode %o and data %q", f.path, n, f.final, f.data)
				}
			}
			for _, f := range []file{
				{"/private", "", 0o600, 0o600},
				{"/private-written", "private", 0o600, 0o600},
				{"/private-zero", "", 0, 0},
				{"/private-zero-written", "private", 0, 0},
				{"/private-no-read", "secret", 0o600, 0o600},
				{"/temp", "edited", 0o600, 0o644},
				{"/config.lock", "", 0o600, 0o755},
			} {
				create(f)
				if err := wb.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				if f.path == "/temp" {
					b.Seed("/document", []byte("old"))
					if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: f.path, Path2: "/document"}); err != nil {
						t.Fatal(err)
					}
					f.path = "/document"
				}
				check(f)
			}
			if tc.queue {
				// Stage both before releasing so cache submits land inside the
				// same batch window without disk fsyncs racing the timer.
				private := file{"/private-a", "a", 0o600, 0o600}
				zero := file{"/private-b", "b", 0, 0}
				h1 := openAndFlush(private)
				h2 := openAndFlush(zero)
				if err := h1.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if err := h2.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if err := wb.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				if got := denied.Load(); got != 2 {
					t.Fatalf("denied batch items = %d, want 2", got)
				}
				check(private)
				check(zero)
			}
		})
	}
}

func TestQueuedCreateSuccessorInheritsCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name               string
		reopen             bool
		restart            bool
		lostReply          bool
		truncate           bool
		foreignEdit        bool
		replaceAfterRebase bool
		restageAfterRebase bool
		secondLostReply    bool
		chmodAfterRebase   bool
	}{
		{name: "transient-put-same-handle"},
		{name: "transient-put-reopened-handle", reopen: true},
		{name: "recovered-append-restage", reopen: true, restart: true},
		{name: "recovered-lost-reply-append-restage", reopen: true, restart: true, lostReply: true},
		{name: "lost-put-reply-append", lostReply: true},
		{name: "lost-put-reply-truncate-zero", lostReply: true, truncate: true},
		{name: "lost-put-reply-foreign-edit", lostReply: true, foreignEdit: true},
		{name: "rebased-retry-replacement", lostReply: true, replaceAfterRebase: true},
		{name: "rebased-transient-then-restage", lostReply: true, restageAfterRebase: true},
		{name: "second-lost-put-after-rebase", lostReply: true, restageAfterRebase: true, secondLostReply: true},
		{name: "rebased-transient-then-explicit-chmod-0644", lostReply: true, restageAfterRebase: true, chmodAfterRebase: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			b := testbackend.NewBackend()
			rec := &methodRecorder{}
			firstPutDone := make(chan struct{})
			secondPutDone := make(chan struct{})
			var firstPutOnce, secondPutOnce sync.Once
			var putV2Count atomic.Int32
			var reservedID atomic.Value
			var expectedSuccessorRev atomic.Int64
			var replacedRev atomic.Int64
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"inline_threshold": 50000,
						"storage_capabilities": client.StorageCapabilities{
							BatchWriteModeV1:     true,
							CompletionIdentityV1: true,
							CreateModeV1:         true,
						},
					})
					return
				case r.URL.Query().Has("chmod") || (r.URL.Path == "/v2/meta/setattr" && !tc.chmodAfterRebase):
					t.Errorf("unexpected mode mutation %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusForbidden)
					return
				case r.Method == http.MethodPut && r.URL.Path == "/v1/fs/file":
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read PUT body: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					if string(body) == "v1" {
						// Fail every attempt of the first image so S1 stays in
						// retry backoff until the successor snapshot replaces it.
						first := false
						firstPutOnce.Do(func() { first = true })
						if first {
							if n, ok := b.Node("/file"); ok {
								reservedID.Store(n.ResourceID)
								expectedSuccessorRev.Store(n.Rev)
							}
						}
						if first && tc.lostReply {
							req := r.Clone(r.Context())
							req.Body = io.NopCloser(bytes.NewReader(body))
							req.ContentLength = int64(len(body))
							reply := httptest.NewRecorder()
							b.ServeHTTP(reply, req)
							if reply.Code != http.StatusOK {
								t.Errorf("initial PUT failed: %d", reply.Code)
							}
							if n, ok := b.Node("/file"); ok {
								expectedSuccessorRev.Store(n.Rev)
							}
							if tc.foreignEdit {
								fReq := httptest.NewRequest(http.MethodPut, "/v1/fs/file", strings.NewReader("foreign"))
								b.ServeHTTP(httptest.NewRecorder(), fReq)
							}
							w.WriteHeader(http.StatusBadGateway)
						} else {
							w.WriteHeader(http.StatusServiceUnavailable)
						}
						if first {
							close(firstPutDone)
						}
						return
					}
					wantRev := fmt.Sprint(expectedSuccessorRev.Load())
					wantRes, _ := reservedID.Load().(string)
					if wantRes == "" ||
						r.Header.Get("X-Dat9-Expected-Revision") != wantRev ||
						r.Header.Get("X-Dat9-Expected-Resource") != wantRes {
						t.Errorf("successor PUT preconditions = (rev=%q res=%q), want (rev=%q res=%q)",
							r.Header.Get("X-Dat9-Expected-Revision"), r.Header.Get("X-Dat9-Expected-Resource"), wantRev, wantRes)
					}
					if tc.restageAfterRebase && string(body) == "v1-more" {
						// Fail every attempt of S2 after it rebases so S3 restages
						// over the rebased PendingOverwrite (either pre-commit 503
						// or post-commit 502 with a second lost reply).
						firstSecond := false
						secondPutOnce.Do(func() { firstSecond = true })
						if firstSecond && tc.secondLostReply {
							req := r.Clone(r.Context())
							req.Body = io.NopCloser(bytes.NewReader(body))
							req.ContentLength = int64(len(body))
							reply := httptest.NewRecorder()
							b.ServeHTTP(reply, req)
							if reply.Code != http.StatusOK {
								t.Errorf("second PUT failed: %d", reply.Code)
							}
							if n, ok := b.Node("/file"); ok {
								expectedSuccessorRev.Store(n.Rev)
							}
							w.WriteHeader(http.StatusBadGateway)
						} else {
							w.WriteHeader(http.StatusServiceUnavailable)
						}
						if firstSecond {
							close(secondPutDone)
						}
						return
					}
					attempt := putV2Count.Add(1)
					if tc.replaceAfterRebase {
						if attempt == 1 {
							// Transient failure after S2 rebased, followed by replacing
							// the pathname with a new inode at the same revision.
							b.Remove("/file")
							b.Seed("/file", []byte("r1"))
							fReq := httptest.NewRequest(http.MethodPut, "/v1/fs/file", strings.NewReader("foreign"))
							b.ServeHTTP(httptest.NewRecorder(), fReq)
							if n, ok := b.Node("/file"); ok {
								replacedRev.Store(n.Rev)
							}
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						if n, ok := b.Node("/file"); !ok || r.Header.Get("X-Dat9-Expected-Resource") != n.ResourceID {
							w.WriteHeader(http.StatusPreconditionFailed)
							return
						}
					}
					r.Body = io.NopCloser(bytes.NewReader(body))
					r.ContentLength = int64(len(body))
				}
				b.ServeHTTP(w, r)
			})))
			t.Cleanup(ts.Close)

			openStack := func(stagingDir string, recoverOnStart bool) (*staging.Staging, *Writeback, *fs.Chain) {
				t.Helper()
				cl := client.New(ts.URL, "")
				cl.Warm(ctx)
				st, err := staging.NewStaging(stagingDir)
				if err != nil {
					t.Fatal(err)
				}
				if recoverOnStart {
					if err := st.Recover(); err != nil {
						t.Fatal(err)
					}
				}
				wb, err := New(Options{
					Client:            cl,
					Policy:            PolicyWriteBack,
					Staging:           st,
					UploadConcurrency: 1,
				})
				if err != nil {
					t.Fatal(err)
				}
				if recoverOnStart {
					if err := wb.Start(ctx); err != nil {
						t.Fatal(err)
					}
				}
				terminal, err := core.New(cl, core.Options{})
				if err != nil {
					t.Fatal(err)
				}
				ch, err := fs.NewChain(wb, terminal)
				if err != nil {
					t.Fatal(err)
				}
				return st, wb, ch
			}

			stagingDir := t.TempDir()
			st, wb, ch := openStack(stagingDir, false)
			if !tc.restart {
				t.Cleanup(st.Close)
				t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			}

			res, err := ch.Dispatch(ctx, &fs.Op{
				Kind:    fs.OpCreate,
				Path:    "/file",
				Flags:   syscall.O_CREAT | syscall.O_RDWR,
				Kernel:  &gofuse.CreateIn{},
				Mode:    0o600,
				HasMode: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			h := res.Handle
			if err := h.Write(ctx, 0, []byte("v1")); err != nil {
				t.Fatal(err)
			}
			if err := h.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if tc.reopen {
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
				h = nil
			}

			select {
			case <-firstPutDone:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for first queued PUT attempt")
			}
			reserved, ok := b.Node("/file")
			if !ok || reserved.ResourceID == "" || reserved.Mode != 0o600 {
				t.Fatalf("reserved inode = %+v, want mode 0600 with resource ID", reserved)
			}

			if tc.restart {
				wb.queue.DrainAll()
				st.Close()
				st, wb, ch = openStack(stagingDir, true)
				t.Cleanup(st.Close)
				t.Cleanup(func() { _ = wb.Stop(context.Background()) })
				if m, ok := st.Pending.GetMeta("/file"); !ok || !m.Recovered() || !m.HasCreate() {
					t.Fatalf("recovered pending meta = %+v (ok=%t), want recovered create checkpoint", m, ok)
				}
			}

			wantData := "v2-edited"
			wantMode := uint32(0o600)
			wantSetAttrs := 0
			if tc.reopen {
				openRes, err := ch.Dispatch(ctx, &fs.Op{
					Kind:   fs.OpCreate,
					Path:   "/file",
					Flags:  syscall.O_WRONLY | syscall.O_APPEND,
					Kernel: &gofuse.OpenIn{},
				})
				if err != nil {
					t.Fatal(err)
				}
				h = openRes.Handle
				wantData = "v1-reopen"
				if err := h.Write(ctx, 2, []byte("-reopen")); err != nil {
					t.Fatal(err)
				}
			} else if tc.truncate {
				wantData = ""
				if err := writebackHandleOf(h).truncateLocal(ctx, 0); err != nil {
					t.Fatal(err)
				}
			} else if tc.restageAfterRebase {
				if err := h.Write(ctx, 2, []byte("-more")); err != nil {
					t.Fatal(err)
				}
				if err := h.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				select {
				case <-secondPutDone:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for rebased S2 PUT attempt")
				}
				if tc.chmodAfterRebase {
					wantMode = 0o644
					wantSetAttrs = 1
					if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: h, HasMode: true, Mode: 0o644, Size: -1}); err != nil {
						t.Fatal(err)
					}
				}
				wantData = "v1-more-v3"
				if err := h.Write(ctx, int64(len("v1-more")), []byte("-v3")); err != nil {
					t.Fatal(err)
				}
			} else if tc.lostReply {
				wantData = "v1-more"
				if err := h.Write(ctx, 2, []byte("-more")); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := h.Write(ctx, 0, []byte(wantData)); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := h.Release(ctx); err != nil {
				t.Fatal(err)
			}

			drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := wb.Drain(drainCtx); err != nil {
				t.Fatal(err)
			}

			got, ok := b.Node("/file")
			if !ok {
				t.Fatal("remote file missing after drain")
			}
			if rec.count("CREATE") != 1 || rec.count("CHMOD") != 0 || rec.count("SETATTR") != wantSetAttrs {
				t.Fatalf("unexpected requests: %v (want CREATE=1 CHMOD=0 SETATTR=%d)", rec.snapshot(), wantSetAttrs)
			}
			if tc.foreignEdit {
				if err := wb.queue.PathTerminalFailure("/file"); !errors.Is(err, client.ErrConflict) {
					t.Fatalf("terminal failure = %v, want conflict", err)
				}
				if string(got.Data) != "foreign" || putV2Count.Load() != 0 {
					t.Fatalf("foreign edit overwritten: node=%+v putV2=%d", got, putV2Count.Load())
				}
				return
			}
			if tc.replaceAfterRebase {
				if err := wb.queue.PathTerminalFailure("/file"); !errors.Is(err, client.ErrResourceMismatch) {
					t.Fatalf("terminal failure = %v, want resource mismatch", err)
				}
				if got.ResourceID == reserved.ResourceID || got.Rev != replacedRev.Load() || got.Mode != 0o644 || string(got.Data) != "foreign" || putV2Count.Load() != 2 {
					t.Fatalf("replacement overwritten: node=%+v wantRev=%d putV2=%d", got, replacedRev.Load(), putV2Count.Load())
				}
				return
			}
			if err := wb.queue.PathTerminalFailure("/file"); err != nil {
				t.Fatalf("unexpected terminal failure: %v", err)
			}
			if got.ResourceID != reserved.ResourceID || got.Mode != wantMode || got.Rev <= expectedSuccessorRev.Load() ||
				string(got.Data) != wantData || putV2Count.Load() != 1 || st.Pending.HasPending("/file") {
				t.Fatalf("final file = %+v, putV2=%d, pending=%t, want rev>%d data=%q mode=%o id=%q",
					got, putV2Count.Load(), st.Pending.HasPending("/file"), expectedSuccessorRev.Load(), wantData, wantMode, reserved.ResourceID)
			}
		})
	}
}

func TestCloseSyncCacheModeCreateLostAck(t *testing.T) {
	const initial = "private"
	for _, tc := range []struct {
		name               string
		truncate           bool
		chmodAfter         bool
		transientRetry     bool
		secondLostReply    bool
		chmodAfterRetry    bool
		replaceAfterRebase bool
		restageAfterRebase bool
		foreignEdit        bool
		spillToQueue       bool
		wantErr            error
		wantData           string
		wantMode           uint32
		wantRev            int64
		wantResourceID     string
		wantPuts           int
		wantSetAttrs       int
	}{
		{name: "append-after-lost-put", wantData: "private-more!", wantMode: 0o600, wantRev: 3, wantResourceID: "original", wantPuts: 2},
		{name: "truncate-zero-after-lost-put", truncate: true, wantData: "", wantMode: 0o600, wantRev: 3, wantResourceID: "original", wantPuts: 2},
		{name: "append-after-lost-put-with-chmod", chmodAfter: true, wantData: "private-more!", wantMode: 0o640, wantRev: 3, wantResourceID: "original", wantPuts: 2, wantSetAttrs: 1},
		{name: "append-after-lost-put-then-transient-retry", transientRetry: true, restageAfterRebase: true, wantData: "private-more!-v3", wantMode: 0o600, wantRev: 3, wantResourceID: "original", wantPuts: 3},
		{name: "second-lost-put-after-rebase", secondLostReply: true, restageAfterRebase: true, wantData: "private-more!-v3", wantMode: 0o600, wantRev: 4, wantResourceID: "original", wantPuts: 3},
		{name: "second-lost-zero-truncate-after-rebase", truncate: true, secondLostReply: true, restageAfterRebase: true, wantData: "v3-after-empty", wantMode: 0o600, wantRev: 4, wantResourceID: "original", wantPuts: 3},
		{name: "append-after-lost-put-transient-then-chmod", transientRetry: true, restageAfterRebase: true, chmodAfterRetry: true, wantData: "private-more!-v3", wantMode: 0o640, wantRev: 3, wantResourceID: "original", wantPuts: 3, wantSetAttrs: 1},
		{name: "rebased-retry-replacement", transientRetry: true, replaceAfterRebase: true, wantErr: client.ErrResourceMismatch, wantData: "foreign", wantMode: 0o644, wantRev: 2, wantResourceID: "replacement", wantPuts: 3},
		{name: "rebased-successor-replacement", transientRetry: true, replaceAfterRebase: true, restageAfterRebase: true, wantErr: client.ErrResourceMismatch, wantData: "foreign", wantMode: 0o644, wantRev: 2, wantResourceID: "replacement", wantPuts: 2},
		{name: "append-after-lost-put-foreign-edit", foreignEdit: true, wantErr: client.ErrConflict, wantData: "foreign", wantMode: 0o600, wantRev: 2, wantResourceID: "original", wantPuts: 1},
		{name: "truncate-zero-after-lost-put-foreign-edit", truncate: true, foreignEdit: true, wantErr: client.ErrConflict, wantData: "foreign", wantMode: 0o600, wantRev: 2, wantResourceID: "original", wantPuts: 1},
		{name: "cache-to-queue-handoff", spillToQueue: true, wantData: "private-spilled", wantMode: 0o600, wantRev: 3, wantResourceID: "original", wantPuts: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var mu sync.Mutex
			var n testbackend.Node
			rec := &methodRecorder{}
			ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch {
				case r.URL.Path == "/v1/status":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"inline_threshold": 50000,
						"storage_capabilities": client.StorageCapabilities{
							BatchWriteModeV1:     true,
							CompletionIdentityV1: true,
							CreateModeV1:         true,
						},
					})
				case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
					n = testbackend.Node{Rev: 1, ResourceID: "original", Mode: 0o600}
					_ = json.NewEncoder(w).Encode(client.CreateFileResult{Revision: n.Rev, ResourceID: n.ResourceID, ContentLayout: client.ContentLayoutSingle, Mode: &n.Mode})
				case r.Method == http.MethodPut:
					expected := int64(1)
					if rec.count("PUT") == 2 {
						expected = 2
					} else if rec.count("PUT") >= 3 {
						if tc.secondLostReply {
							expected = 3
						} else {
							expected = 2
						}
					}
					if r.Header.Get("X-Dat9-Expected-Revision") != fmt.Sprint(expected) || r.Header.Get("X-Dat9-Expected-Resource") != "original" {
						t.Errorf("PUT #%d preconditions = %v, want rev=%d res=original", rec.count("PUT"), r.Header, expected)
					}
					if tc.transientRetry && rec.count("PUT") == 2 {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if r.Header.Get("X-Dat9-Expected-Resource") != n.ResourceID {
						w.WriteHeader(http.StatusPreconditionFailed)
						return
					}
					if n.Rev != expected {
						w.WriteHeader(http.StatusConflict)
						return
					}
					n.Data, _ = io.ReadAll(r.Body)
					n.Rev++
					if n.Rev == 2 || (tc.secondLostReply && n.Rev == 3) {
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					w.Header().Set("X-Dat9-Resource-ID", n.ResourceID)
					_ = json.NewEncoder(w).Encode(map[string]any{"revision": n.Rev})
				case r.Method == http.MethodHead:
					if n.Rev == 0 {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.Header().Set("X-Dat9-Resource-ID", n.ResourceID)
					w.Header().Set("X-Dat9-Mode", fmt.Sprint(n.Mode))
					w.Header().Set("X-Dat9-Revision", fmt.Sprint(n.Rev))
					w.Header().Set("Content-Length", fmt.Sprint(len(n.Data)))
				case r.Method == http.MethodGet:
					_, _ = w.Write(n.Data)
				case r.URL.Path == "/v2/meta/setattr":
					if !tc.chmodAfter && !tc.chmodAfterRetry {
						t.Errorf("unsolicited mode mutation: %s %s", r.Method, r.URL)
						w.WriteHeader(http.StatusForbidden)
						return
					}
					req := readCreateSetAttr(t, r)
					if req.NodeID != "original" || req.Mode == nil {
						t.Errorf("unexpected setattr: %+v", req)
					} else {
						n.Mode = *req.Mode
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"node_id": n.ResourceID, "mode": n.Mode, "revision": n.Rev})
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			})))
			t.Cleanup(ts.Close)

			cl := newTestClient(ts.URL)
			opts := Options{Client: cl, Policy: PolicyCloseSync, WriteCacheDir: t.TempDir()}
			if tc.spillToQueue {
				opts.Staging = mustStaging(t)
				opts.ExtentTakeover = true
				opts.ExtentThreshold = 12
				opts.ExtentMinSize = 12
			}
			wb, err := New(opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = wb.Stop(context.Background()) })
			terminal, err := core.New(cl, core.Options{})
			if err != nil {
				t.Fatal(err)
			}
			ch, err := fs.NewChain(wb, terminal)
			if err != nil {
				t.Fatal(err)
			}
			res, err := ch.Dispatch(ctx, &fs.Op{
				Kind:    fs.OpCreate,
				Path:    "/file",
				Flags:   syscall.O_CREAT | syscall.O_RDWR,
				Kernel:  &gofuse.CreateIn{},
				Mode:    0o600,
				HasMode: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			h := res.Handle

			if err := h.Write(ctx, 0, []byte(initial)); err != nil {
				t.Fatal(err)
			}
			if err := h.Flush(ctx); err == nil {
				t.Fatal("first Flush with lost PUT reply returned success")
			}
			if tc.foreignEdit {
				mu.Lock()
				n.Data = []byte("foreign")
				mu.Unlock()
			}
			switch {
			case tc.truncate:
				if err := writebackHandleOf(h).truncateLocal(ctx, 0); err != nil {
					t.Fatal(err)
				}
			case tc.spillToQueue:
				if err := h.Write(ctx, int64(len(initial)), []byte("-spilled")); err != nil {
					t.Fatal(err)
				}
			default:
				if err := h.Write(ctx, int64(len(initial)), []byte("-more!")); err != nil {
					t.Fatal(err)
				}
			}
			if tc.chmodAfter {
				if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: h, HasMode: true, Mode: 0o640, Size: -1}); err != nil {
					t.Fatal(err)
				}
			}

			if tc.transientRetry || tc.secondLostReply {
				if err := h.Flush(ctx); err == nil {
					t.Fatal("expected failure on second Flush")
				}
				if tc.replaceAfterRebase {
					mu.Lock()
					n = testbackend.Node{Rev: 2, ResourceID: "replacement", Mode: 0o644, Data: []byte("foreign")}
					mu.Unlock()
				}
				if tc.chmodAfterRetry {
					if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/file", Handle: h, HasMode: true, Mode: 0o640, Size: -1}); err != nil {
						t.Fatal(err)
					}
				}
				if tc.restageAfterRebase {
					if tc.truncate {
						if err := h.Write(ctx, 0, []byte("v3-after-empty")); err != nil {
							t.Fatal(err)
						}
					} else if err := h.Write(ctx, int64(len("private-more!")), []byte("-v3")); err != nil {
						t.Fatal(err)
					}
				}
			}

			if tc.replaceAfterRebase && !tc.restageAfterRebase {
				// Retry the rebased staged entry directly without restaging.
				err = wb.uploader.UploadSync(ctx, "/file")
			} else {
				err = h.Flush(ctx)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Flush = %v, want %v (requests=%v)", err, tc.wantErr, rec.snapshot())
			}
			if tc.wantErr != nil {
				if rec.count("CREATE") != 1 || rec.count("PUT") != tc.wantPuts || rec.count("CHMOD") != 0 || rec.count("SETATTR") != tc.wantSetAttrs {
					t.Fatalf("unexpected requests: %v (want CREATE=1 PUT=%d CHMOD=0 SETATTR=%d)", rec.snapshot(), tc.wantPuts, tc.wantSetAttrs)
				}
				_ = h.Release(ctx)
				if tc.replaceAfterRebase {
					waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					if err := wb.uploader.WaitIdle(waitCtx); err != nil {
						t.Fatal(err)
					}
					if !wb.wbCache.HasMeta("/file") {
						t.Fatal("cache entry dropped after resource mismatch on replacement")
					}
				}
			} else {
				if !tc.chmodAfter && !tc.chmodAfterRetry {
					checkSettledCreate(t, h, tc.wantRev, "original")
				}
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if wb.wbCache.HasMeta("/file") {
					t.Fatal("cache entry remained after settled Flush")
				}
				if tc.spillToQueue && wb.opts.Staging.Pending.HasPending("/file") {
					t.Fatal("pending index entry remained after settled queue handoff")
				}
				if rec.count("CREATE") != 1 || rec.count("PUT") != tc.wantPuts || rec.count("CHMOD") != 0 || rec.count("SETATTR") != tc.wantSetAttrs {
					t.Fatalf("unexpected requests: %v (want CREATE=1 PUT=%d CHMOD=0 SETATTR=%d)", rec.snapshot(), tc.wantPuts, tc.wantSetAttrs)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if n.Rev != tc.wantRev || string(n.Data) != tc.wantData || n.Mode != tc.wantMode || n.ResourceID != tc.wantResourceID {
				t.Fatalf("remote node = %+v, want rev=%d data=%q mode=%o id=%q", n, tc.wantRev, tc.wantData, tc.wantMode, tc.wantResourceID)
			}
		})
	}
}

func TestWriteOnlyReservedCreateTransientThenEditedPayload(t *testing.T) {
	for _, lostReply := range []bool{false, true} {
		modeName := "pre-commit-503"
		if lostReply {
			modeName = "lost-put-reply-409"
		}
		for _, track := range []string{"inline", "cache", "queue"} {
			t.Run(modeName+"/"+track, func(t *testing.T) {
				ctx := t.Context()
				b := testbackend.NewBackend()
				rec := &methodRecorder{}
				firstPutDone := make(chan struct{})
				var firstPutOnce sync.Once
				var allowRead atomic.Bool
				var reservedID atomic.Value
				var putV2Count atomic.Int32
				ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.URL.Path == "/v1/status":
						_ = json.NewEncoder(w).Encode(map[string]any{
							"inline_threshold": 50000,
							"storage_capabilities": client.StorageCapabilities{
								BatchWriteModeV1:     true,
								CompletionIdentityV1: true,
								CreateModeV1:         true,
							},
						})
						return
					case (r.Method == http.MethodHead || r.Method == http.MethodGet) && r.URL.Path == "/v1/fs/file" && !allowRead.Load():
						// Write-only grant: every read/stat on the file is forbidden.
						http.Error(w, "no read grant", http.StatusForbidden)
						return
					case r.URL.Query().Has("chmod") || r.URL.Path == "/v2/meta/setattr":
						t.Errorf("unexpected mode mutation %s %s", r.Method, r.URL)
						http.Error(w, "chmod denied", http.StatusForbidden)
						return
					case r.Method == http.MethodPut && r.URL.Path == "/v1/fs/file":
						body, err := io.ReadAll(r.Body)
						if err != nil {
							t.Errorf("read PUT body: %v", err)
							w.WriteHeader(http.StatusInternalServerError)
							return
						}
						if string(body) == "v1" {
							first := false
							firstPutOnce.Do(func() { first = true })
							if first {
								if n, ok := b.Node("/file"); ok {
									reservedID.Store(n.ResourceID)
								}
							}
							if first && lostReply {
								req := r.Clone(r.Context())
								req.Body = io.NopCloser(bytes.NewReader(body))
								req.ContentLength = int64(len(body))
								reply := httptest.NewRecorder()
								b.ServeHTTP(reply, req)
								if reply.Code != http.StatusOK {
									t.Errorf("initial PUT failed: %d", reply.Code)
								}
								w.WriteHeader(http.StatusBadGateway)
							} else {
								w.WriteHeader(http.StatusServiceUnavailable)
							}
							if first {
								close(firstPutDone)
							}
							return
						}
						attempt := putV2Count.Add(1)
						wantRes, _ := reservedID.Load().(string)
						wantRev := "1"
						if allowRead.Load() {
							if n, ok := b.Node("/file"); ok {
								wantRev = fmt.Sprint(n.Rev)
							}
						}
						if wantRes == "" ||
							r.Header.Get("X-Dat9-Expected-Revision") != wantRev ||
							r.Header.Get("X-Dat9-Expected-Resource") != wantRes {
							t.Errorf("edited PUT #%d preconditions = (rev=%q res=%q), want (rev=%q res=%q)",
								attempt, r.Header.Get("X-Dat9-Expected-Revision"), r.Header.Get("X-Dat9-Expected-Resource"), wantRev, wantRes)
						}
						r.Body = io.NopCloser(bytes.NewReader(body))
						r.ContentLength = int64(len(body))
					}
					b.ServeHTTP(w, r)
				})))
				t.Cleanup(ts.Close)

				cl := client.New(ts.URL, "")
				cl.Warm(ctx)
				opts := Options{Client: cl, Policy: PolicyCloseSync, Exclusive: true, UploadConcurrency: 1}
				var st *staging.Staging
				switch track {
				case "cache":
					opts.WriteCacheDir = t.TempDir()
				case "queue":
					opts.Policy = PolicyWriteBack
					st = mustStaging(t)
					opts.Staging = st
				}
				wb, err := New(opts)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = wb.Stop(context.Background()) })
				terminal, err := core.New(cl, core.Options{Exclusive: true})
				if err != nil {
					t.Fatal(err)
				}
				dc := dircache.New(time.Minute)
				dc.MarkNegative("/", "file")
				terminal.Attach(dc)
				ch, err := fs.NewChain(wb, terminal)
				if err != nil {
					t.Fatal(err)
				}

				res, err := ch.Dispatch(ctx, &fs.Op{
					Kind:    fs.OpCreate,
					Path:    "/file",
					Flags:   syscall.O_CREAT | syscall.O_RDWR,
					Kernel:  &gofuse.CreateIn{},
					Mode:    0o600,
					HasMode: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				h := res.Handle
				if err := h.Write(ctx, 0, []byte("v1")); err != nil {
					t.Fatal(err)
				}
				if track == "queue" {
					if err := h.Flush(ctx); err != nil {
						t.Fatal(err)
					}
					select {
					case <-firstPutDone:
					case <-time.After(5 * time.Second):
						t.Fatal("timed out waiting for first queued PUT attempt")
					}
				} else if err := h.Flush(ctx); err == nil {
					t.Fatal("first Flush with failed PUT returned success")
				}

				if err := h.Write(ctx, 0, []byte("v2-edited")); err != nil {
					t.Fatal(err)
				}
				v1Sum := sha256.Sum256([]byte("v1"))
				v1Hex := hex.EncodeToString(v1Sum[:])

				if lostReply {
					err := h.Flush(ctx)
					if track != "queue" {
						if !client.IsForbidden(err) || errors.Is(err, client.ErrConflict) {
							t.Fatalf("Flush after unresolved write-only lost reply = %v, want 403 (not ErrConflict)", err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					wantRes, _ := reservedID.Load().(string)
					switch track {
					case "inline":
						bh := writebackHandleOf(h)
						bh.mu.Lock()
						if !bh.dirty || bh.create == nil || !bh.create.sentValid || bh.create.sentSize != 2 || bh.create.sentSum != v1Sum {
							t.Fatalf("inline lost prior attempt or dirty state: dirty=%t create=%+v", bh.dirty, bh.create)
						}
						bh.mu.Unlock()
						if got, ok := b.Node("/file"); !ok || got.ResourceID != wantRes || string(got.Data) != "v1" {
							t.Fatalf("remote v1 modified on 409: %+v", got)
						}
						// Once read access is granted, the preserved v1 digest lets
						// Flush verify rev 10, rebase, and publish v2-edited.
						allowRead.Store(true)
						if err := h.Flush(ctx); err != nil {
							t.Fatalf("inline recovery Flush failed: %v", err)
						}
						if err := h.Release(ctx); err != nil {
							t.Fatal(err)
						}
					case "cache":
						meta, data, ok := wb.wbCache.GetMetaAndView("/file")
						if !ok || string(data) != "v2-edited" || meta.CreatedSentSize != 2 || meta.CreatedSentSHA256 != v1Hex {
							t.Fatalf("cache lost staged edit or prior attempt: ok=%t data=%q meta=%+v", ok, string(data), meta)
						}
						if got, ok := b.Node("/file"); !ok || got.ResourceID != wantRes || string(got.Data) != "v1" {
							t.Fatalf("remote v1 modified on 409: %+v", got)
						}
						// Once read access is granted, the preserved cache copy + v1
						// digest verify the prior landing and publish v2-edited.
						allowRead.Store(true)
						if err := wb.uploader.UploadSync(ctx, "/file"); err != nil {
							t.Fatalf("cache recovery UploadSync failed: %v", err)
						}
						if err := h.Release(ctx); err != nil {
							t.Fatal(err)
						}
						if wb.wbCache.HasMeta("/file") {
							t.Fatal("cache entry remained after recovery")
						}
					case "queue":
						if err := h.Release(ctx); err != nil {
							t.Fatal(err)
						}
						drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
						defer cancel()
						if err := wb.Drain(drainCtx); err != nil {
							t.Fatal(err)
						}
						if ferr := wb.queue.PathTerminalFailure("/file"); !client.IsForbidden(ferr) || errors.Is(ferr, client.ErrConflict) {
							t.Fatalf("queue terminal failure = %v, want 403 (not ErrConflict)", ferr)
						}
						meta, ok := st.Pending.GetMeta("/file")
						shadowData, serr := st.Shadow.ReadAll("/file")
						if !ok || serr != nil || string(shadowData) != "v2-edited" || meta.CreatedSentSize != 2 || meta.CreatedSentSHA256 != v1Hex {
							t.Fatalf("queue lost staged shadow or prior attempt: ok=%t shadow=%q err=%v meta=%+v", ok, string(shadowData), serr, meta)
						}
						if got, ok := b.Node("/file"); !ok || got.ResourceID != wantRes || got.Mode != 0o600 || string(got.Data) != "v1" {
							t.Fatalf("remote v1 modified on 409: %+v", got)
						}
						return
					}
					got, ok := b.Node("/file")
					if !ok || got.ResourceID != wantRes || got.Mode != 0o600 || string(got.Data) != "v2-edited" {
						t.Fatalf("recovered file = %+v, want id=%q mode=0600 data=v2-edited", got, wantRes)
					}
					if rec.count("CREATE") != 1 || rec.count("CHMOD") != 0 || rec.count("SETATTR") != 0 || putV2Count.Load() != 2 {
						t.Fatalf("unexpected requests: %v (putV2=%d)", rec.snapshot(), putV2Count.Load())
					}
					return
				}

				if err := h.Flush(ctx); err != nil {
					t.Fatalf("second Flush failed under write-only grant: %v (requests=%v)", err, rec.snapshot())
				}
				if err := h.Release(ctx); err != nil {
					t.Fatal(err)
				}
				if track == "queue" {
					drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					if err := wb.Drain(drainCtx); err != nil {
						t.Fatal(err)
					}
					if err := wb.queue.PathTerminalFailure("/file"); err != nil {
						t.Fatalf("unexpected terminal failure: %v", err)
					}
					if st.Pending.HasPending("/file") {
						t.Fatal("pending entry remained after write-only recovery")
					}
				} else if wb.wbCache != nil && wb.wbCache.HasMeta("/file") {
					t.Fatal("cache entry remained after write-only recovery")
				}

				wantRes, _ := reservedID.Load().(string)
				got, ok := b.Node("/file")
				if !ok || got.ResourceID != wantRes || got.Mode != 0o600 || string(got.Data) != "v2-edited" {
					t.Fatalf("final file = %+v, want id=%q mode=0600 data=v2-edited", got, wantRes)
				}
				if rec.count("CREATE") != 1 || rec.count("CHMOD") != 0 || rec.count("SETATTR") != 0 || putV2Count.Load() != 1 {
					t.Fatalf("unexpected requests: %v (putV2=%d)", rec.snapshot(), putV2Count.Load())
				}
			})
		}
	}
}

func TestQueuedExtentCreateLostReplyShrinkBelowCutoff(t *testing.T) {
	ctx := t.Context()
	const cutoff = int64(64 << 10)
	large := bytes.Repeat([]byte("E"), int(cutoff))
	small := []byte("small-extent-ok!")

	b := testbackend.NewBackend()
	rec := &methodRecorder{}
	firstCompleteDone := make(chan struct{})
	var firstCompleteOnce sync.Once
	var reservedID atomic.Value
	var landedRev atomic.Int64
	var smallInitiates, smallCompletes, classicPuts atomic.Int32
	var mu sync.Mutex
	uploadSizes := make(map[string]int64)

	ts := httptest.NewServer(rec.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"inline_threshold": 50000,
				"storage_capabilities": client.StorageCapabilities{
					BatchWriteModeV1:     true,
					CompletionIdentityV1: true,
					CreateModeV1:         true,
				},
			})
			return
		case r.URL.Query().Has("chmod") || r.URL.Path == "/v2/meta/setattr":
			t.Errorf("unexpected mode mutation %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusForbidden)
			return
		case r.URL.Query().Has("create_mode") && r.URL.Path == "/v1/fs/file":
			if r.URL.Query().Get("layout") != string(client.ContentLayoutExtent) {
				t.Errorf("create query = %s, want layout=extent", r.URL.RawQuery)
			}
			reply := httptest.NewRecorder()
			b.ServeHTTP(reply, r)
			if n, ok := b.Node("/file"); ok {
				reservedID.Store(n.ResourceID)
			}
			for k, vals := range reply.Header() {
				for _, v := range vals {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(reply.Code)
			_, _ = w.Write(reply.Body.Bytes())
			return
		case r.Method == http.MethodPut && r.URL.Path == "/v1/fs/file":
			classicPuts.Add(1)
			t.Errorf("classic PUT sent against sticky extent inode: headers=%v", r.Header)
			w.WriteHeader(http.StatusConflict)
			return
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/initiate":
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read initiate body: %v", err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			var initReq struct {
				Path             string `json:"path"`
				TotalSize        int64  `json:"total_size"`
				ExpectedRevision *int64 `json:"expected_revision"`
				Layout           string `json:"layout"`
			}
			if err := json.Unmarshal(raw, &initReq); err != nil {
				t.Errorf("unmarshal initiate: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			wantRes, _ := reservedID.Load().(string)
			if initReq.Layout != string(client.ContentLayoutExtent) ||
				r.Header.Get("X-Dat9-Expected-Resource") != wantRes {
				t.Errorf("initiate = (layout=%q res=%q), want (layout=extent res=%q)",
					initReq.Layout, r.Header.Get("X-Dat9-Expected-Resource"), wantRes)
			}
			if initReq.TotalSize == int64(len(small)) {
				smallInitiates.Add(1)
				if initReq.ExpectedRevision == nil || *initReq.ExpectedRevision != landedRev.Load() {
					t.Errorf("shrunk initiate expected_revision = %v, want %d", initReq.ExpectedRevision, landedRev.Load())
				}
			}
			req := r.Clone(r.Context())
			req.Body = io.NopCloser(bytes.NewReader(raw))
			req.ContentLength = int64(len(raw))
			reply := httptest.NewRecorder()
			b.ServeHTTP(reply, req)
			var resp map[string]any
			if err := json.Unmarshal(reply.Body.Bytes(), &resp); err != nil {
				t.Errorf("decode initiate response: %v", err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if id, _ := resp["upload_id"].(string); id != "" {
				mu.Lock()
				uploadSizes[id] = initReq.TotalSize
				mu.Unlock()
			}
			// Extent sequential sessions require empty key + SHA-256 contract.
			resp["key"] = ""
			resp["checksum_contract"] = map[string]any{"supported": []string{"SHA-256"}, "required": true}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(reply.Code)
			_ = json.NewEncoder(w).Encode(resp)
			return
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/uploads/") && strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v2/uploads/"), "/complete")
			mu.Lock()
			sz := uploadSizes[id]
			mu.Unlock()
			if sz == int64(len(large)) {
				first := false
				firstCompleteOnce.Do(func() { first = true })
				if first {
					reply := httptest.NewRecorder()
					b.ServeHTTP(reply, r)
					if reply.Code != http.StatusOK {
						t.Errorf("first extent complete failed: %d", reply.Code)
					}
					if n, ok := b.Node("/file"); ok {
						landedRev.Store(n.Rev)
					}
					w.WriteHeader(http.StatusBadGateway)
					close(firstCompleteDone)
				} else {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return
			}
			if sz == int64(len(small)) {
				smallCompletes.Add(1)
			}
		}
		b.ServeHTTP(w, r)
	})))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	cl.Warm(ctx)
	st := mustStaging(t)
	wb, err := New(Options{
		Client:            cl,
		Policy:            PolicyWriteBack,
		Staging:           st,
		UploadConcurrency: 1,
		ExtentTakeover:    true,
		ExtentThreshold:   cutoff,
		ExtentMinSize:     cutoff,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wb.Stop(context.Background()) })
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}

	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/file",
		Flags:   syscall.O_CREAT | syscall.O_RDWR,
		Kernel:  &gofuse.CreateIn{},
		Mode:    0o600,
		HasMode: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := res.Handle
	if err := h.Write(ctx, 0, large); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	select {
	case <-firstCompleteDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first extent complete attempt")
	}

	// Shrink the descriptor below the extent cutoff and publish the small image.
	if err := writebackHandleOf(h).truncateLocal(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err := h.Write(ctx, 0, small); err != nil {
		t.Fatal(err)
	}
	if err := h.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.Release(ctx); err != nil {
		t.Fatal(err)
	}

	drainCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := wb.Drain(drainCtx); err != nil {
		t.Fatal(err)
	}
	if err := wb.queue.PathTerminalFailure("/file"); err != nil {
		t.Fatalf("unexpected terminal failure: %v", err)
	}

	wantRes, _ := reservedID.Load().(string)
	got, ok := b.Node("/file")
	if !ok || got.ResourceID != wantRes || got.ContentLayout != string(client.ContentLayoutExtent) ||
		got.Mode != 0o600 || !bytes.Equal(got.Data, small) || got.Rev <= landedRev.Load() || st.Pending.HasPending("/file") {
		t.Fatalf("final extent file = %+v, pending=%t, want id=%q layout=extent mode=0600 data=%q rev>%d",
			got, st.Pending.HasPending("/file"), wantRes, small, landedRev.Load())
	}
	if rec.count("CREATE") != 1 || classicPuts.Load() != 0 || rec.count("CHMOD") != 0 || rec.count("SETATTR") != 0 ||
		smallInitiates.Load() != 1 || smallCompletes.Load() != 1 {
		t.Fatalf("unexpected requests: %v (classicPuts=%d smallInitiates=%d smallCompletes=%d)", rec.snapshot(), classicPuts.Load(), smallInitiates.Load(), smallCompletes.Load())
	}
}
