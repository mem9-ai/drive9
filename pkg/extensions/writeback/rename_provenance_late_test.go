package writeback

import (
	"context"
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
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

// TestRenameCreateResponseAfterRenameReturns verifies that when a remote create
// or existing-file open commits on the server before OpRename moves the object
// (including chained A -> B -> C renames and directory renames), yet its HTTP
// response arrives AFTER OpRename has already completed on the client, the
// newly registered handle rebinds onto the moved destination path instead of
// writing to the stale source path, while a post-rename create whose response
// arrives late stays at the source path.
func TestRenameCreateResponseAfterRenameReturns(t *testing.T) {
	t.Run("create-before-chained-renames-delayed-response", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		createCommitted := make(chan struct{})
		releaseCreateResp := make(chan struct{})
		var createOnce sync.Once

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.Query().Has("create") && strings.HasSuffix(req.URL.Path, "/a") {
				rec := httptest.NewRecorder()
				b.ServeHTTP(rec, req)
				createOnce.Do(func() { close(createCommitted) })
				<-releaseCreateResp
				for k, vals := range rec.Header() {
					for _, v := range vals {
						rw.Header().Add(k, v)
					}
				}
				rw.WriteHeader(rec.Code)
				_, _ = rw.Write(rec.Body.Bytes())
				return
			}
			b.ServeHTTP(rw, req)
		}))

		type openRes struct {
			h   fs.Handle
			err error
		}
		openCh := make(chan openRes, 1)
		go func() {
			res, err := st.ch.Dispatch(ctx, &fs.Op{
				Kind:   fs.OpCreate,
				Path:   "/a",
				Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
				Mode:   0o644,
				Kernel: &gofuse.CreateIn{},
			})
			openCh <- openRes{h: res.Handle, err: err}
		}()

		<-createCommitted
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}); err != nil {
			t.Fatalf("rename /a -> /b failed: %v", err)
		}
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/b", Path2: "/c"}); err != nil {
			t.Fatalf("rename /b -> /c failed: %v", err)
		}

		close(releaseCreateResp)
		or := <-openCh
		if or.err != nil {
			t.Fatalf("exclusive create failed: %v", or.err)
		}
		defer func() { _ = or.h.Release(ctx) }()
		if err := or.h.Write(ctx, 0, []byte("MOVED_CREATE")); err != nil {
			t.Fatal(err)
		}
		if err := or.h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		bh := writebackHandleOf(or.h)
		bh.mu.Lock()
		gotPath := bh.path
		bh.mu.Unlock()
		drainErr := bh.DrainFlush(ctx)
		_, hasA := b.Node("/a")
		_, hasB := b.Node("/b")
		nc, hasC := b.Node("/c")
		if gotPath != "/c" || drainErr != nil || hasA || hasB || !hasC || string(nc.Data) != "MOVED_CREATE" {
			t.Fatalf("path=%q drain=%v hasA=%v hasB=%v /c=%+v", gotPath, drainErr, hasA, hasB, nc)
		}
	})

	t.Run("create-after-server-rename-delayed-response-stays", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("OLD_A"))
		renameCommitted := make(chan struct{})
		createCommitted := make(chan struct{})
		releaseCreateResp := make(chan struct{})
		var renameOnce, createOnce sync.Once

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.Query().Has("rename") && strings.HasSuffix(req.URL.Path, "/b") {
				b.ServeHTTP(rw, req)
				renameOnce.Do(func() { close(renameCommitted) })
				return
			}
			if req.Method == http.MethodPost && req.URL.Query().Has("create") && strings.HasSuffix(req.URL.Path, "/a") {
				rec := httptest.NewRecorder()
				b.ServeHTTP(rec, req)
				createOnce.Do(func() { close(createCommitted) })
				<-releaseCreateResp
				for k, vals := range rec.Header() {
					for _, v := range vals {
						rw.Header().Add(k, v)
					}
				}
				rw.WriteHeader(rec.Code)
				_, _ = rw.Write(rec.Body.Bytes())
				return
			}
			b.ServeHTTP(rw, req)
		}))

		renameDone := make(chan error, 1)
		go func() {
			_, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"})
			renameDone <- err
		}()
		<-renameCommitted

		type openRes struct {
			h   fs.Handle
			err error
		}
		openCh := make(chan openRes, 1)
		go func() {
			res, err := st.ch.Dispatch(ctx, &fs.Op{
				Kind:   fs.OpCreate,
				Path:   "/a",
				Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
				Mode:   0o644,
				Kernel: &gofuse.CreateIn{},
			})
			openCh <- openRes{h: res.Handle, err: err}
		}()
		<-createCommitted
		if rerr := <-renameDone; rerr != nil {
			t.Fatalf("rename failed: %v", rerr)
		}
		close(releaseCreateResp)
		or := <-openCh
		if or.err != nil {
			t.Fatalf("replacement create failed: %v", or.err)
		}
		defer func() { _ = or.h.Release(ctx) }()
		if err := or.h.Write(ctx, 0, []byte("NEW_A")); err != nil {
			t.Fatal(err)
		}
		if err := or.h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := writebackHandleOf(or.h).DrainFlush(ctx); err != nil {
			t.Fatalf("DrainFlush replacement failed: %v", err)
		}
		na, hasA := b.Node("/a")
		nb, hasB := b.Node("/b")
		if !hasA || !hasB || string(na.Data) != "NEW_A" || string(nb.Data) != "OLD_A" {
			t.Fatalf("/a=%+v /b=%+v", na, nb)
		}
	})

	t.Run("existing-open-under-dir-rename-delayed-response", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		statServed := make(chan struct{})
		releaseStatResp := make(chan struct{})
		var holdNextStat atomic.Bool
		var statOnce, releaseOnce sync.Once
		releaseStat := func() { releaseOnce.Do(func() { close(releaseStatResp) }) }
		defer releaseStat()

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if holdNextStat.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/d1/f") {
				holdNextStat.Store(false)
				rec := httptest.NewRecorder()
				b.ServeHTTP(rec, req)
				statOnce.Do(func() { close(statServed) })
				<-releaseStatResp
				for k, vals := range rec.Header() {
					for _, v := range vals {
						rw.Header().Add(k, v)
					}
				}
				rw.WriteHeader(rec.Code)
				return
			}
			b.ServeHTTP(rw, req)
		}))
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/d1", Mode: 0o755}); err != nil {
			t.Fatal(err)
		}
		b.Seed("/d1/f", []byte("BASE_CONTENT"))

		holdNextStat.Store(true)
		type openRes struct {
			h   fs.Handle
			err error
		}
		openCh := make(chan openRes, 1)
		go func() {
			res, err := st.ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/d1/f",
				Flags: uint32(syscall.O_RDWR),
			})
			openCh <- openRes{h: res.Handle, err: err}
		}()
		<-statServed
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/d1", Path2: "/d2"}); err != nil {
			t.Fatalf("dir rename failed: %v", err)
		}
		releaseStat()
		or := <-openCh
		if or.err != nil {
			t.Fatalf("existing open failed: %v", or.err)
		}
		defer func() { _ = or.h.Release(ctx) }()
		buf := make([]byte, 12)
		n, rerr := or.h.Read(ctx, 0, buf)
		if rerr != nil || string(buf[:n]) != "BASE_CONTENT" {
			t.Fatalf("Read after dir rename retarget = %q, err=%v", buf[:n], rerr)
		}
		if err := or.h.Write(ctx, 0, []byte("UPDATED_DIR_FILE")); err != nil {
			t.Fatal(err)
		}
		if err := or.h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := writebackHandleOf(or.h).DrainFlush(ctx); err != nil {
			t.Fatalf("DrainFlush after dir rename failed: %v", err)
		}
		_, hasOld := b.Node("/d1/f")
		nd, hasNew := b.Node("/d2/f")
		if hasOld || !hasNew || string(nd.Data) != "UPDATED_DIR_FILE" {
			t.Fatalf("hasOld=%v /d2/f=%+v", hasOld, nd)
		}
	})
}

// TestRenameAmbiguousUnflushedHandleFencesWriteCacheStack verifies that on a
// queue-less WriteCache stack, an in-window writable handle with unknown
// provenance that has NOT yet flushed to wbCache installs durable conflict
// witnesses at both endpoints, retains the RenameIntent until persisted, blocks
// subsequent Flush/Sync/Drain from uploading to oldPath, and fails Drain closed.
func TestRenameAmbiguousUnflushedHandleFencesWriteCacheStack(t *testing.T) {
	for _, tc := range []string{"probe-error", "missing-create-resource-id"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			b := testbackend.NewBackend()
			b.Seed("/a", []byte("OLD_A"))
			b.Seed("/other", []byte("REPL_A"))

			var failProbes atomic.Bool
			st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				if failProbes.Load() && req.Method == http.MethodHead &&
					(strings.HasSuffix(req.URL.Path, "/a") || strings.HasSuffix(req.URL.Path, "/b")) {
					http.Error(rw, "probe error", http.StatusInternalServerError)
					return
				}
				if tc == "missing-create-resource-id" && req.Method == http.MethodPost && req.URL.Query().Has("create") {
					rec := httptest.NewRecorder()
					b.ServeHTTP(rec, req)
					rw.Header().Set("Content-Type", "application/json")
					rw.WriteHeader(rec.Code)
					_, _ = rw.Write([]byte(`{"revision":1}`))
					return
				}
				b.ServeHTTP(rw, req)
			}))

			var ambig fs.Handle
			_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
				res, err := st.term.Do(ctx, op, nil)
				if err != nil {
					return res, err
				}
				if tc == "probe-error" {
					if _, err = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); err != nil {
						return res, err
					}
					opened, err := st.ch.Dispatch(ctx, &fs.Op{
						Kind:  fs.OpCreate,
						Path:  "/a",
						Flags: uint32(syscall.O_RDWR),
					})
					if err != nil {
						return res, err
					}
					ambig = opened.Handle
					failProbes.Store(true)
				} else {
					// External replacement at /b makes dstID != srcID, so a legacy
					// ?create=1 without resource_id cannot be proven via dstID == srcID.
					if _, err = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/b"}, nil); err != nil {
						return res, err
					}
					opened, err := st.ch.Dispatch(ctx, &fs.Op{
						Kind:   fs.OpCreate,
						Path:   "/a",
						Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
						Mode:   0o644,
						Kernel: &gofuse.CreateIn{},
					})
					if err != nil {
						return res, err
					}
					ambig = opened.Handle
				}
				// Write locally in memory ONLY — do NOT Flush before OpRename settles, so
				// wbCache.GetMeta("/a") is empty when settleExactRenamedCachePath runs.
				if err = ambig.Write(ctx, 0, []byte("AMBIGUOUS_PAYLOAD")); err != nil {
					return res, err
				}
				return res, nil
			})
			failProbes.Store(false)
			if err != nil {
				t.Fatalf("OpRename failed: %v", err)
			}
			defer func() { _ = ambig.Release(ctx) }()

			metaA, okA := st.cache.GetMeta("/a")
			metaB, okB := st.cache.GetMeta("/b")
			if !okA || metaA == nil || metaA.Kind != staging.PendingConflict || !metaA.UncontainedFence {
				t.Fatalf("expected /a fenced as PendingConflict, got ok=%v meta=%+v", okA, metaA)
			}
			if !okB || metaB == nil || metaB.Kind != staging.PendingConflict || !metaB.UncontainedFence {
				t.Fatalf("expected /b fenced as PendingConflict, got ok=%v meta=%+v", okB, metaB)
			}
			if ferr := ambig.Flush(ctx); ferr == nil {
				t.Fatal("expected Flush on ambiguous handle to fail closed with EIO")
			}
			if serr := ambig.Sync(ctx); serr == nil {
				t.Fatal("expected Sync on ambiguous handle to fail closed with EIO")
			}
			if derr := st.w.Drain(ctx); derr == nil {
				t.Fatal("expected Drain on WriteCache stack to fail closed on ambiguous handle fence")
			}
			na, hasA := b.Node("/a")
			nb, hasB := b.Node("/b")
			wantA := "REPL_A"
			wantB := "OLD_A"
			if tc == "missing-create-resource-id" {
				wantA = ""
				wantB = "REPL_A"
			}
			if !hasA || string(na.Data) != wantA || !hasB || string(nb.Data) != wantB {
				t.Fatalf("ambiguous handle leaked to remote: /a=%+v /b=%+v", na, nb)
			}
			cold, cerr := staging.NewWriteBackCache(st.cacheDir)
			if cerr != nil {
				t.Fatal(cerr)
			}
			cmA, cokA := cold.GetMeta("/a")
			cmB, cokB := cold.GetMeta("/b")
			if !cokA || cmA.Kind != staging.PendingConflict || !cokB || cmB.Kind != staging.PendingConflict {
				t.Fatalf("cold recovery lost dual conflict fences: /a=%+v /b=%+v", cmA, cmB)
			}
		})
	}
}

// TestRenameProbeDstReplacedExternallyClassifiesSourceAndReplacement verifies
// that when another client replaces /b with a third object ("res-3") before
// probeDst runs, pre-rename handles and in-window handles/cache opened on the
// moved source ("res-1") still follow to /b (never staying at /a to overwrite a
// replacement), while a genuine replacement at /a ("res-2") stays at /a with
// its inner SyncHandle reading from /a.
func TestRenameProbeDstReplacedExternallyClassifiesSourceAndReplacement(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/a", []byte("SRC_V1"))
	b.Seed("/repl_a", []byte("REPL_A_BASE"))
	b.Seed("/repl_b", []byte("REPL_B_EXT"))
	st := newRenameTestStack(t, b)

	preH, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = preH.Handle.Release(ctx) }()

	var inWinSrc, inWinReplRead, inWinReplWrite fs.Handle
	_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		// In-window open of /a BEFORE server rename: captures "res-1" ("SRC_V1").
		wSrc, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			return fs.Result{}, err
		}
		inWinSrc = wSrc.Handle

		// Server executes /a -> /b ("res-1" moves to /b).
		res, err := st.term.Do(ctx, op, nil)
		if err != nil {
			return res, err
		}
		// Another client replaces /b with /repl_b ("res-3") AND installs /repl_a ("res-2") at /a.
		if _, err = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/repl_b", Path2: "/b"}, nil); err != nil {
			return res, err
		}
		if _, err = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/repl_a", Path2: "/a"}, nil); err != nil {
			return res, err
		}
		rRepl, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDONLY)})
		if err != nil {
			return res, err
		}
		inWinReplRead = rRepl.Handle
		wRepl, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			return res, err
		}
		inWinReplWrite = wRepl.Handle

		// Now the moved-source handle flushes its in-window write to wbCache["/a"]
		// before OpRename runs retargetExactFollowers / settleExactRenamedCachePath.
		if err = inWinSrc.Write(ctx, 0, []byte("SRC_IN_WIN")); err != nil {
			return res, err
		}
		if err = inWinSrc.Flush(ctx); err != nil {
			return res, err
		}
		return res, nil
	})
	if inWinSrc != nil {
		defer func() { _ = inWinSrc.Release(ctx) }()
	}
	if inWinReplRead != nil {
		defer func() { _ = inWinReplRead.Release(ctx) }()
	}
	if inWinReplWrite != nil {
		defer func() { _ = inWinReplWrite.Release(ctx) }()
	}
	if err != nil {
		t.Fatalf("OpRename failed: %v", err)
	}

	preBH := writebackHandleOf(preH.Handle)
	srcBH := writebackHandleOf(inWinSrc)
	replReadBH := writebackHandleOf(inWinReplRead)
	replWriteBH := writebackHandleOf(inWinReplWrite)
	preBH.mu.Lock()
	prePath := preBH.path
	preBH.mu.Unlock()
	srcBH.mu.Lock()
	srcPath := srcBH.path
	srcBH.mu.Unlock()
	replReadBH.mu.Lock()
	replReadPath := replReadBH.path
	replReadBH.mu.Unlock()
	replWriteBH.mu.Lock()
	replWritePath := replWriteBH.path
	replWriteBH.mu.Unlock()

	if prePath != "/b" || srcPath != "/b" {
		t.Fatalf("moved source handles stayed at /a: pre=%q inWinSrc=%q", prePath, srcPath)
	}
	if replReadPath != "/a" || replWritePath != "/a" {
		t.Fatalf("replacement handles moved to /b: replRead=%q replWrite=%q", replReadPath, replWritePath)
	}
	if _, hasSrcMeta := st.cache.GetMeta("/a"); hasSrcMeta {
		t.Fatal("moved source cache entry remained at /a instead of migrating to /b")
	}
	if gotB, okB := st.cache.Get("/b"); !okB || string(gotB) != "SRC_IN_WIN" {
		t.Fatalf("expected moved source cache at /b, got ok=%v data=%q", okB, gotB)
	}

	// Verify the read-only replacement handle's inner SyncHandle reads /a ("REPL_A_BASE"), not /b.
	rbuf := make([]byte, 16)
	rn, rerr := inWinReplRead.Read(ctx, 0, rbuf)
	if rerr != nil || string(rbuf[:rn]) != "REPL_A_BASE" {
		t.Fatalf("staying reader read wrong object: %q err=%v", rbuf[:rn], rerr)
	}

	// Writing through the replacement handle updates /a cleanly, while /b's
	// stale CAS revision conflicts on /b without ever touching /a.
	if err := inWinReplWrite.Write(ctx, 0, []byte("REPL_A_UPDATED")); err != nil {
		t.Fatal(err)
	}
	if err := inWinReplWrite.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := replWriteBH.DrainFlush(ctx); err != nil {
		t.Fatalf("replacement DrainFlush at /a failed: %v", err)
	}
	na, hasA := b.Node("/a")
	nb, hasB := b.Node("/b")
	if !hasA || string(na.Data) != "REPL_A_UPDATED" || !hasB || string(nb.Data) != "REPL_B_EXT" {
		t.Fatalf("/a=%+v /b=%+v", na, nb)
	}
}

// TestRenameDisplacedLossPersistsBeforeIntentCleanup verifies that if writing
// the propagated destination .lost marker fails (e.g. read-only cache directory
// during ApplyDisplacedLosses), Complete() retains the .intent file as durable
// witness and FlushUnsyncedFences() persists destination .lost before retiring
// the intent, so cold recovery never forgets the moved object's data loss.
func TestRenameDisplacedLossPersistsBeforeIntentCleanup(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires non-root permissions for 0555 directory fault")
	}
	for _, tc := range []string{"writable", "readonly-then-flush", "readonly-crash-before-flush", "readonly-cold-recovery-then-flush"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			b := testbackend.NewBackend()
			st := newRenameTestStack(t, b)
			b.Seed("/a", []byte("ORIGINAL"))
			b.Seed("/other", []byte("SEPARATE"))

			h, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = h.Handle.Release(ctx) }()

			var rep fs.Handle
			defer func() {
				_ = os.Chmod(st.cacheDir, 0o755)
				if rep != nil {
					_ = rep.Release(ctx)
				}
			}()

			_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
				res, err := st.term.Do(ctx, op, nil)
				if err != nil {
					return res, err
				}
				if err = h.Handle.Write(ctx, 0, []byte("LOST_NEW")); err != nil {
					return res, err
				}
				if err = h.Handle.Flush(ctx); err != nil {
					return res, err
				}
				st.cache.DropInMemoryPayload("/a")
				if err = os.Remove(st.cache.DatFile("/a")); err != nil {
					return res, err
				}
				_, _ = st.cache.GetView("/a")
				if st.cache.ViewLoss("/a") == nil {
					t.Fatal("fixture missing source loss")
				}
				if _, err = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); err != nil {
					return res, err
				}
				r, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
				if err != nil {
					return res, err
				}
				rep = r.Handle
				if err = rep.Write(ctx, 0, []byte("NEW_A_DATA")); err != nil {
					return res, err
				}
				if err = rep.Flush(ctx); err != nil {
					return res, err
				}
				if tc != "writable" {
					err = os.Chmod(st.cacheDir, 0o555)
				}
				return res, err
			})
			if err != nil {
				t.Fatalf("rename: %v", err)
			}
			if st.cache.ViewLoss("/b") == nil {
				t.Fatal("missing in-process destination loss")
			}
			if tc == "readonly-cold-recovery-then-flush" {
				first, ferr := staging.NewWriteBackCache(st.cacheDir)
				if ferr != nil {
					t.Fatal(ferr)
				}
				if first.ViewLoss("/b") == nil {
					t.Fatal("first cold recovery while readonly forgot /b")
				}
				if cerr := os.Chmod(st.cacheDir, 0o755); cerr != nil {
					t.Fatal(cerr)
				}
				if ferr := first.FlushUnsyncedFences(); ferr != nil {
					t.Fatalf("first.FlushUnsyncedFences: %v", ferr)
				}
				second, serr := staging.NewWriteBackCache(st.cacheDir)
				if serr != nil {
					t.Fatal(serr)
				}
				if second.ViewLoss("/b") == nil {
					t.Fatal("readonly cold recovery + FlushUnsyncedFences retired intent without persisting /b.lost")
				}
				data, ok := second.Get("/a")
				if !ok || string(data) != "NEW_A_DATA" {
					t.Fatalf("replacement lost after second cold recovery: %q %v", data, ok)
				}
				return
			}
			if tc == "readonly-crash-before-flush" {
				crashDir := t.TempDir()
				_ = os.Chmod(st.cacheDir, 0o755)
				entries, derr := os.ReadDir(st.cacheDir)
				if derr != nil {
					t.Fatal(derr)
				}
				for _, e := range entries {
					raw, rerr := os.ReadFile(filepath.Join(st.cacheDir, e.Name()))
					if rerr != nil {
						t.Fatal(rerr)
					}
					if werr := os.WriteFile(filepath.Join(crashDir, e.Name()), raw, 0o600); werr != nil {
						t.Fatal(werr)
					}
				}
				fresh, ferr := staging.NewWriteBackCache(crashDir)
				if ferr != nil {
					t.Fatal(ferr)
				}
				if fresh.ViewLoss("/b") == nil {
					t.Fatal("crash before FlushUnsyncedFences forgot /b displaced loss")
				}
				data, ok := fresh.Get("/a")
				if !ok || string(data) != "NEW_A_DATA" {
					t.Fatalf("replacement lost on crash recovery: %q %v", data, ok)
				}
				return
			}
			if err := os.Chmod(st.cacheDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := st.cache.FlushUnsyncedFences(); err != nil {
				t.Fatalf("FlushUnsyncedFences: %v", err)
			}
			fresh, err := staging.NewWriteBackCache(st.cacheDir)
			if err != nil {
				t.Fatal(err)
			}
			if fresh.ViewLoss("/b") == nil {
				t.Fatal("intent cleanup retired durable displaced-loss evidence; cold recovery forgot /b loss")
			}
			data, ok := fresh.Get("/a")
			if !ok || string(data) != "NEW_A_DATA" {
				t.Fatalf("replacement lost: %q %v", data, ok)
			}
		})
	}
}
