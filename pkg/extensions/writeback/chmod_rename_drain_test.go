package writeback

import (
	"bytes"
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

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestDrainFlushRetargetedUploadPathAndPreIntentDstOnly(t *testing.T) {
	ctx := context.Background()

	// 1. DrainFlush settles the retargeted destination path when stageToWriteCache
	// retargets across StatCtx during a concurrent parent-directory rename.
	backend := testbackend.NewBackend()
	var pauseStat atomic.Bool
	statEntered := make(chan struct{})
	statRelease := make(chan struct{})
	var releaseOnce sync.Once
	unblockStat := func() { releaseOnce.Do(func() { close(statRelease) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/df-src/f") && pauseStat.CompareAndSwap(true, false) {
			close(statEntered)
			<-statRelease
		}
		backend.ServeHTTP(rw, req)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(unblockStat)

	cacheDir := t.TempDir()
	cache, err := staging.NewWriteBackCache(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	w, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyWriteBack, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Stop(ctx) })
	term, err := core.New(w.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := fs.NewChain(w, term)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/df-src", Mode: 0o755}); err != nil {
		t.Fatal(err)
	}
	backend.Seed("/df-src/f", []byte("BASE"))

	resKeep, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/df-src/f", Flags: uint32(syscall.O_WRONLY)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resKeep.Handle.Release(ctx) })
	resWriter, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/df-src/f", Flags: uint32(syscall.O_WRONLY)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resWriter.Handle.Release(ctx) })

	if err := resWriter.Handle.Write(ctx, 0, []byte("V1")); err != nil {
		t.Fatal(err)
	}
	if err := resWriter.Handle.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := resWriter.Handle.Write(ctx, 0, []byte("V2_RETARGETED")); err != nil {
		t.Fatal(err)
	}
	bh := writebackHandleOf(resWriter.Handle)
	bh.mu.Lock()
	bh.baseRev = 0
	if bh.stageNameChanged == nil {
		bh.stageNameChanged = make(chan struct{})
	}
	retargetedSig := bh.stageNameChanged
	bh.mu.Unlock()

	pauseStat.Store(true)
	drainDone := make(chan error, 1)
	go func() {
		drainDone <- bh.DrainFlush(ctx)
	}()
	<-statEntered
	renameDone := make(chan error, 1)
	go func() {
		_, rerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/df-src", Path2: "/df-dst"})
		renameDone <- rerr
	}()
	<-retargetedSig
	unblockStat()
	if rerr := <-renameDone; rerr != nil {
		t.Fatalf("OpRename /df-src -> /df-dst failed: %v", rerr)
	}
	if derr := <-drainDone; derr != nil {
		t.Fatalf("DrainFlush failed: %v", derr)
	}
	if node, ok := backend.Node("/df-dst/f"); !ok || string(node.Data) != "V2_RETARGETED" {
		t.Fatalf("DrainFlush did not settle retargeted uploadPath /df-dst/f: node=%+v ok=%v", node, ok)
	}

	if os.Geteuid() == 0 {
		// Root bypasses the 0555 cache-directory fault below.
		return
	}

	// 2. File rename over a destination with a pre-intent wbCache entry records
	// a RenameIntent even when the source has no cached descendants.
	backend.Seed("/fsrc", []byte("SRC_CLEAN"))
	backend.Seed("/fdst", []byte("DST_OLD"))
	if err := cache.Put("/fdst", []byte("DST_CACHED"), 10, staging.PendingOverwrite); err != nil {
		t.Fatal(err)
	}
	var chmodOnRename atomic.Bool
	srv2 := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && strings.Contains(req.URL.RawQuery, "rename") && chmodOnRename.CompareAndSwap(true, false) {
			_ = os.Chmod(cacheDir, 0o555)
		}
		backend.ServeHTTP(rw, req)
	}))
	t.Cleanup(srv2.Close)
	t.Cleanup(func() { _ = os.Chmod(cacheDir, 0o755) })
	w2, err := New(Options{Client: newTestClient(srv2.URL), Policy: PolicyWriteBack, WriteCache: cache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w2.Stop(ctx) })
	term2, err := core.New(w2.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ch2, err := fs.NewChain(w2, term2)
	if err != nil {
		t.Fatal(err)
	}
	chmodOnRename.Store(true)
	if _, err := ch2.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/fsrc", Path2: "/fdst"}); err != nil {
		_ = os.Chmod(cacheDir, 0o755)
		t.Fatalf("OpRename /fsrc -> /fdst failed: %v", err)
	}
	if intents, _ := filepath.Glob(filepath.Join(cacheDir, "*.intent")); len(intents) != 1 {
		_ = os.Chmod(cacheDir, 0o755)
		t.Fatalf("expected RenameIntent retained while 0555 blocked /fdst removal, got %v", intents)
	}
	_ = os.Chmod(cacheDir, 0o755)
	recovered2, err := staging.NewWriteBackCache(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	if m, still := recovered2.GetMeta("/fdst"); still {
		t.Fatalf("expected dead pre-intent /fdst incumbent pruned on writable remount, got %+v", m)
	}
}

func TestQueueAndPatchUnknownLossFenceAndBypassMaterialization(t *testing.T) {
	ctx := context.Background()

	// 1. stageAndEnqueueOpt and commitPatched honor HasUnattributableLoss on
	// empty-cache paths after corrupt .intent recovery.
	lossDir := t.TempDir()
	seedCache, err := staging.NewWriteBackCache(lossDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seedCache.BeginRenameIntent("/a", "/b"); err != nil {
		t.Fatal(err)
	}
	intents, err := filepath.Glob(filepath.Join(lossDir, "*.intent"))
	if err != nil || len(intents) != 1 {
		t.Fatalf("intent fixture: %v %v", intents, err)
	}
	if err := os.WriteFile(intents[0], []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	lossCache, err := staging.NewWriteBackCache(lossDir)
	if err != nil {
		t.Fatal(err)
	}

	backend := testbackend.NewBackend()
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)
	cl := newTestClient(srv.URL)
	const threshold = 64 << 10
	cl.SetSmallFileThresholdForTests(threshold)
	ledger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ledger.Close)
	wLoss, err := New(Options{Client: cl, Policy: PolicyCloseSync, Staging: ledger, WriteCache: lossCache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wLoss.Stop(ctx) })

	hq := &bufferingHandle{w: wLoss, path: "/empty-q", flags: uint32(syscall.O_RDWR), isNew: true}
	if err := hq.Write(ctx, 0, []byte("BLOCKED")); err != nil {
		t.Fatal(err)
	}
	if err := hq.stageAndEnqueueOpt(ctx, true, false, false); !errors.Is(err, staging.ErrModeUpdateOutcomeUnknown) {
		t.Fatalf("expected stageAndEnqueueOpt to fail with ErrModeUpdateOutcomeUnknown, got %v", err)
	}

	const largeSize = 2 * threshold
	backend.Seed("/empty-patch", bytes.Repeat([]byte("P"), largeSize))
	hp := &bufferingHandle{
		w:            wLoss,
		path:         "/empty-patch",
		flags:        uint32(syscall.O_RDWR),
		isNew:        false,
		landed:       true,
		baseRev:      1,
		baseSize:     largeSize,
		storageClass: client.StorageTypeS3,
	}
	if err := hp.Write(ctx, 0, []byte("EDIT")); err != nil {
		t.Fatal(err)
	}
	if _, attempted, perr := hp.commitPatched(ctx); !attempted || !errors.Is(perr, staging.ErrModeUpdateOutcomeUnknown) {
		t.Fatalf("expected commitPatched attempted=true ErrModeUpdateOutcomeUnknown, got attempted=%v err=%v", attempted, perr)
	}

	// 2. PolicyCloseSync errWriteCacheBypass materializes O_TRUNC + fchmod and
	// emptyCreate before delegating to stageAndEnqueueOpt.
	cleanCache, err := staging.NewWriteBackCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cleanLedger, err := staging.NewStaging(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanLedger.Close)
	wBypass, err := New(Options{Client: newTestClient(srv.URL), Policy: PolicyCloseSync, Staging: cleanLedger, WriteCache: cleanCache})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wBypass.Stop(ctx) })
	termBypass, err := core.New(wBypass.opts.Client, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	chBypass, err := fs.NewChain(wBypass, termBypass)
	if err != nil {
		t.Fatal(err)
	}

	backend.Seed("/bypass-trunc", []byte("NONEMPTY"))
	if _, err := cleanLedger.Pending.Put("/bypass-trunc", 8, staging.PendingOverwrite); err != nil {
		t.Fatal(err)
	}
	rTrunc, err := chBypass.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/bypass-trunc", Flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rTrunc.Handle.Release(ctx) })
	if _, err := chBypass.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/bypass-trunc", Handle: rTrunc.Handle, HasMode: true, Mode: 0o750}); err != nil {
		t.Fatal(err)
	}
	if err := rTrunc.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush on errWriteCacheBypass O_TRUNC+fchmod failed: %v", err)
	}
	if n, ok := backend.Node("/bypass-trunc"); !ok || len(n.Data) != 0 || n.Mode&0o777 != 0o750 {
		t.Fatalf("expected truncated 0750 /bypass-trunc after bypass Flush, got %+v (ok=%v)", n, ok)
	}
}
