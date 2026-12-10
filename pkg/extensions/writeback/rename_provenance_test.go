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

// All three creation shapes at the old pathname after the server moved the
// source — lazy unlanded O_CREAT, lazy O_CREAT whose initial write already
// landed in-window, and kernel O_CREAT|O_EXCL — keep their handle and staged
// writes at the old name without overwriting the rename target.
func TestRenameReplacementCreatedModes(t *testing.T) {
	for _, tc := range []string{"lazy-staged", "lazy-landed", "exclusive"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			b := testbackend.NewBackend()
			b.Seed("/a", []byte("ORIGINAL"))
			st := newRenameTestStack(t, b)
			var h fs.Handle
			_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, rename *fs.Op) (fs.Result, error) {
				res, err := st.term.Do(ctx, rename, nil)
				if err != nil {
					return res, err
				}
				op := &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR | syscall.O_CREAT), Mode: 0o644}
				if tc == "exclusive" {
					op.Flags |= uint32(syscall.O_EXCL)
					op.Kernel = &gofuse.CreateIn{}
				}
				opened, err := st.ch.Dispatch(ctx, op)
				if err != nil {
					return res, err
				}
				h = opened.Handle
				if tc == "lazy-landed" {
					if err = h.Write(ctx, 0, []byte("FIRST")); err != nil {
						return res, err
					}
					if err = h.Flush(ctx); err != nil {
						return res, err
					}
					if err = writebackHandleOf(h).DrainFlush(ctx); err != nil {
						return res, err
					}
					if n, ok := b.Node("/a"); !ok || string(n.Data) != "FIRST" {
						t.Fatal("first write did not land at /a")
					}
				}
				if err = h.Write(ctx, 0, []byte("REPLACED")); err != nil {
					return res, err
				}
				return res, h.Flush(ctx)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = h.Release(ctx) }()
			drain := writebackHandleOf(h).DrainFlush(ctx)
			a, oka := b.Node("/a")
			bb, okb := b.Node("/b")
			bh := writebackHandleOf(h)
			bh.mu.Lock()
			p := bh.path
			bh.mu.Unlock()
			if p != "/a" || drain != nil || !oka || !okb || string(a.Data) != "REPLACED" || string(bb.Data) != "ORIGINAL" {
				t.Fatalf("handle=%q drain=%v /a=%q /b=%q", p, drain, a.Data, bb.Data)
			}
		})
	}
}

// Two opposite server orderings for concurrent exclusive create vs rename:
//  1. Server creates /a first (create response delayed), then rename moves that
//     file to /b -> the delayed create handle follows its resource_id to /b.
//  2. Server moves old /a to /b first, then create makes a new /a -> the create
//     handle stays at /a.
func TestRenameExclusiveCreateOppositeServerOrderings(t *testing.T) {
	t.Run("create-before-rename-delayed-response", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		createCommitted := make(chan struct{})
		releaseCreateResp := make(chan struct{})
		renameMoved := make(chan struct{})
		releaseRenameResp := make(chan struct{})
		var createOnce, renameOnce sync.Once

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
			if req.Method == http.MethodPost && req.URL.Query().Has("rename") && strings.HasSuffix(req.URL.Path, "/b") {
				rec := httptest.NewRecorder()
				b.ServeHTTP(rec, req)
				renameOnce.Do(func() { close(renameMoved) })
				<-releaseRenameResp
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
		renameErrCh := make(chan error, 1)
		go func() {
			_, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"})
			renameErrCh <- err
		}()

		<-renameMoved
		close(releaseCreateResp)
		or := <-openCh
		if or.err != nil {
			close(releaseRenameResp)
			t.Fatalf("exclusive create failed: %v", or.err)
		}
		defer func() { _ = or.h.Release(ctx) }()
		if err := or.h.Write(ctx, 0, []byte("MOVED_CREATE")); err != nil {
			close(releaseRenameResp)
			t.Fatal(err)
		}
		if err := or.h.Flush(ctx); err != nil {
			close(releaseRenameResp)
			t.Fatal(err)
		}
		close(releaseRenameResp)
		if rerr := <-renameErrCh; rerr != nil {
			t.Fatalf("rename failed: %v", rerr)
		}
		bh := writebackHandleOf(or.h)
		bh.mu.Lock()
		gotPath := bh.path
		bh.mu.Unlock()
		if gotPath != "/b" {
			t.Fatalf("created-before-rename handle stayed at %q, want /b", gotPath)
		}
		if err := bh.DrainFlush(ctx); err != nil {
			t.Fatalf("DrainFlush: %v", err)
		}
		if nb, ok := b.Node("/b"); !ok || string(nb.Data) != "MOVED_CREATE" {
			t.Fatalf("expected /b=MOVED_CREATE, got %+v (ok=%v)", nb, ok)
		}
		if na, ok := b.Node("/a"); ok {
			t.Fatalf("unexpected /a resurrected: %+v", na)
		}
	})

	t.Run("rename-before-create", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIGINAL"))
		renameMoved := make(chan struct{})
		releaseRenameResp := make(chan struct{})
		var renameOnce sync.Once

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.Query().Has("rename") && strings.HasSuffix(req.URL.Path, "/b") {
				rec := httptest.NewRecorder()
				b.ServeHTTP(rec, req)
				renameOnce.Do(func() { close(renameMoved) })
				<-releaseRenameResp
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

		renameErrCh := make(chan error, 1)
		go func() {
			_, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"})
			renameErrCh <- err
		}()
		<-renameMoved

		opened, err := st.ch.Dispatch(ctx, &fs.Op{
			Kind:   fs.OpCreate,
			Path:   "/a",
			Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
			Mode:   0o644,
			Kernel: &gofuse.CreateIn{},
		})
		if err != nil {
			close(releaseRenameResp)
			t.Fatalf("post-rename exclusive create failed: %v", err)
		}
		defer func() { _ = opened.Handle.Release(ctx) }()
		if err := opened.Handle.Write(ctx, 0, []byte("STAYED_CREATE")); err != nil {
			close(releaseRenameResp)
			t.Fatal(err)
		}
		if err := opened.Handle.Flush(ctx); err != nil {
			close(releaseRenameResp)
			t.Fatal(err)
		}
		close(releaseRenameResp)
		if rerr := <-renameErrCh; rerr != nil {
			t.Fatalf("rename failed: %v", rerr)
		}
		bh := writebackHandleOf(opened.Handle)
		bh.mu.Lock()
		gotPath := bh.path
		bh.mu.Unlock()
		if gotPath != "/a" {
			t.Fatalf("post-rename create moved to %q, want /a", gotPath)
		}
		if err := bh.DrainFlush(ctx); err != nil {
			t.Fatalf("DrainFlush: %v", err)
		}
		na, oka := b.Node("/a")
		nb, okb := b.Node("/b")
		if !oka || !okb || string(na.Data) != "STAYED_CREATE" || string(nb.Data) != "ORIGINAL" {
			t.Fatalf("got /a=%q /b=%q", na.Data, nb.Data)
		}
	})
}

// Replacement provenance survives pending writable/read-only reopens, live
// unlanded reopens, concurrent .meta chmod updates, and post-commit PendingChmod
// fallback installation.
func TestRenameReplacementProvenanceAcrossReopensAndPostCommitChmod(t *testing.T) {
	t.Run("pending-writable-and-readonly-reopen-plus-chmod", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIGINAL"))
		st := newRenameTestStack(t, b)
		var reopenedW, reopenedR fs.Handle
		_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, err := st.term.Do(ctx, op, nil)
			if err != nil {
				return res, err
			}
			first, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR | syscall.O_CREAT), Mode: 0o644})
			if err != nil {
				return res, err
			}
			if err := first.Handle.Write(ctx, 0, []byte("SEED")); err != nil {
				return res, err
			}
			if err := first.Handle.Flush(ctx); err != nil {
				return res, err
			}
			if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/a", HasMode: true, Mode: 0o750}); err != nil {
				return res, err
			}
			rw, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			if err != nil {
				return res, err
			}
			reopenedW = rw.Handle
			if err := reopenedW.Write(ctx, 0, []byte("REOPEN_W")); err != nil {
				return res, err
			}
			if err := reopenedW.Flush(ctx); err != nil {
				return res, err
			}
			ro, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDONLY)})
			if err != nil {
				return res, err
			}
			reopenedR = ro.Handle
			_ = first.Handle.Release(ctx)
			return res, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if reopenedR != nil {
				_ = reopenedR.Release(ctx)
			}
			if reopenedW != nil {
				_ = reopenedW.Release(ctx)
			}
		}()
		for name, h := range map[string]fs.Handle{"writable": reopenedW, "readonly": reopenedR} {
			bh := writebackHandleOf(h)
			bh.mu.Lock()
			gotPath := bh.path
			bh.mu.Unlock()
			if gotPath != "/a" {
				t.Fatalf("%s reopen moved to %q, want /a", name, gotPath)
			}
		}
		if err := writebackHandleOf(reopenedW).DrainFlush(ctx); err != nil {
			t.Fatalf("DrainFlush: %v", err)
		}
		na, oka := b.Node("/a")
		nb, okb := b.Node("/b")
		if !oka || !okb || string(na.Data) != "REOPEN_W" || na.Mode&0o777 != 0o750 || string(nb.Data) != "ORIGINAL" {
			t.Fatalf("got /a=(%q,%#o) /b=(%q,%#o)", na.Data, na.Mode&0o777, nb.Data, nb.Mode&0o777)
		}
	})

	t.Run("live-unlanded-reopen", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIGINAL"))
		st := newRenameTestStack(t, b)
		var creator, liveRO, liveRW fs.Handle
		_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, err := st.term.Do(ctx, op, nil)
			if err != nil {
				return res, err
			}
			cRes, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR | syscall.O_CREAT), Mode: 0o644})
			if err != nil {
				return res, err
			}
			creator = cRes.Handle
			if err := creator.Write(ctx, 0, []byte("LIVE_UNLANDED")); err != nil {
				return res, err
			}
			roRes, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDONLY)})
			if err != nil {
				return res, err
			}
			liveRO = roRes.Handle
			rwRes, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			if err != nil {
				return res, err
			}
			liveRW = rwRes.Handle
			if err := liveRW.Write(ctx, 0, []byte("LIVE_EDITED!!")); err != nil {
				return res, err
			}
			return res, liveRW.Flush(ctx)
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			for _, h := range []fs.Handle{liveRO, liveRW, creator} {
				if h != nil {
					_ = h.Release(ctx)
				}
			}
		}()
		for name, h := range map[string]fs.Handle{"creator": creator, "ro": liveRO, "rw": liveRW} {
			bh := writebackHandleOf(h)
			bh.mu.Lock()
			gotPath := bh.path
			bh.mu.Unlock()
			if gotPath != "/a" {
				t.Fatalf("live-unlanded %s moved to %q, want /a", name, gotPath)
			}
		}
		if err := writebackHandleOf(liveRW).DrainFlush(ctx); err != nil {
			t.Fatalf("DrainFlush: %v", err)
		}
		na, _ := b.Node("/a")
		nb, _ := b.Node("/b")
		if string(na.Data) != "LIVE_EDITED!!" || string(nb.Data) != "ORIGINAL" {
			t.Fatalf("got /a=%q /b=%q", na.Data, nb.Data)
		}
	})

	t.Run("post-commit-chmod-fallback", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIGINAL"))
		var failChmod atomic.Bool
		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.Query().Has("chmod") && strings.HasSuffix(req.URL.Path, "/a") && failChmod.Load() {
				http.Error(rw, "transient chmod outage", http.StatusInternalServerError)
				return
			}
			b.ServeHTTP(rw, req)
		}))
		_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, err := st.term.Do(ctx, op, nil)
			if err != nil {
				return res, err
			}
			cRes, err := st.ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/a",
				Flags: uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_SYNC),
				Mode:  0o751,
			})
			if err != nil {
				return res, err
			}
			failChmod.Store(true)
			_ = cRes.Handle.Write(ctx, 0, []byte("SYNC_A"))
			_ = cRes.Handle.Release(ctx)
			m, ok := st.cache.GetMeta("/a")
			if !ok || m == nil || m.Kind != staging.PendingChmod || m.Origin().LazyBirthGen == 0 {
				t.Fatalf("expected PendingChmod with lazy origin at /a, got %+v (ok=%v)", m, ok)
			}
			return res, nil
		})
		failChmod.Store(false)
		if err != nil {
			t.Fatal(err)
		}
		if m, ok := st.cache.GetMeta("/b"); ok {
			t.Fatalf("replacement PendingChmod migrated onto /b: %+v", m)
		}
		if err := st.w.uploader.UploadSync(ctx, "/a"); err != nil {
			t.Fatalf("UploadSync retry chmod: %v", err)
		}
		na, _ := b.Node("/a")
		nb, _ := b.Node("/b")
		if string(na.Data) != "SYNC_A" || na.Mode&0o777 != 0o751 || string(nb.Data) != "ORIGINAL" || nb.Mode&0o777 == 0o751 {
			t.Fatalf("got /a=(%q,%#o) /b=(%q,%#o)", na.Data, na.Mode&0o777, nb.Data, nb.Mode&0o777)
		}
	})
}

// Moved-object ViewLoss follows the moved object to /b even when /a is opened
// read-only by a replacement, overwritten in wbCache by a writable replacement,
// or recovered from disk on a crash right after the replacement's Put cleared
// /a.lost before OpRename completed.
func TestRenameMovedViewLossPreservedAcrossReplacementsAndCrash(t *testing.T) {
	for _, mode := range []string{"no-stayer", "staying-reader", "writable-replacement-and-crash"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			b := testbackend.NewBackend()
			st := newRenameTestStack(t, b)
			b.Seed("/a", []byte("ORIGINAL"))
			b.Seed("/other", []byte("SEPARATE"))

			opened, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = opened.Handle.Release(ctx) }()

			var repHandle fs.Handle
			_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
				res, err := st.term.Do(ctx, op, nil)
				if err != nil {
					return res, err
				}
				if err = opened.Handle.Write(ctx, 0, []byte("LOST_NEW")); err != nil {
					return res, err
				}
				if err = opened.Handle.Flush(ctx); err != nil {
					return res, err
				}
				st.cache.DropInMemoryPayload("/a")
				if err = os.Remove(st.cache.DatFile("/a")); err != nil {
					return res, err
				}
				if _, ok := st.cache.GetView("/a"); ok {
					t.Fatal("fixture payload not pruned")
				}
				if st.cache.ViewLoss("/a") == nil {
					t.Fatal("fixture missing loss")
				}
				switch mode {
				case "staying-reader":
					if _, err = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); err != nil {
						return res, err
					}
					r, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDONLY)})
					if err != nil {
						return res, err
					}
					repHandle = r.Handle
				case "writable-replacement-and-crash":
					if _, err = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); err != nil {
						return res, err
					}
					wRes, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
					if err != nil {
						return res, err
					}
					repHandle = wRes.Handle
					if err = repHandle.Write(ctx, 0, []byte("NEW_A_DATA")); err != nil {
						return res, err
					}
					if err = repHandle.Flush(ctx); err != nil {
						return res, err
					}
					// Crash recovery breakpoint right after replacement Put cleared /a.lost
					// and before OpRename runs its post-RPC local tail:
					crashCopyDir := t.TempDir()
					entries, derr := os.ReadDir(st.cacheDir)
					if derr != nil {
						t.Fatal(derr)
					}
					for _, e := range entries {
						raw, rerr := os.ReadFile(filepath.Join(st.cacheDir, e.Name()))
						if rerr != nil {
							t.Fatal(rerr)
						}
						if werr := os.WriteFile(filepath.Join(crashCopyDir, e.Name()), raw, 0o600); werr != nil {
							t.Fatal(werr)
						}
					}
					recovered, rerr := staging.NewWriteBackCache(crashCopyDir)
					if rerr != nil {
						t.Fatal(rerr)
					}
					if recovered.ViewLoss("/b") == nil {
						t.Fatal("crash recovery lost moved object's ViewLoss at /b after replacement Put(/a)")
					}
					if lossA := recovered.ViewLoss("/a"); lossA != nil {
						t.Fatalf("crash recovery left moved ViewLoss poisoning /a: %v", lossA)
					}
					gotA, okA := recovered.Get("/a")
					metaA, okMetaA := recovered.GetMeta("/a")
					if !okA || !okMetaA || string(gotA) != "NEW_A_DATA" || metaA.Kind == staging.PendingConflict || metaA.UncontainedFence {
						t.Fatalf("crash recovery corrupted replacement at /a: ok=%v data=%q meta=%+v", okA, gotA, metaA)
					}
				}
				return res, nil
			})
			if repHandle != nil {
				defer func() { _ = repHandle.Release(ctx) }()
			}
			if err != nil {
				t.Fatalf("rename: %v", err)
			}
			srcLoss, dstLoss := st.cache.ViewLoss("/a"), st.cache.ViewLoss("/b")
			if srcLoss != nil || dstLoss == nil {
				t.Fatalf("moved loss at wrong name: a=%v b=%v", srcLoss, dstLoss)
			}
			if mode == "writable-replacement-and-crash" {
				if err := writebackHandleOf(repHandle).DrainFlush(ctx); err != nil {
					t.Fatalf("replacement DrainFlush failed: %v", err)
				}
				if na, ok := b.Node("/a"); !ok || string(na.Data) != "NEW_A_DATA" {
					t.Fatalf("expected /a=NEW_A_DATA, got %+v (ok=%v)", na, ok)
				}
				if derr := writebackHandleOf(opened.Handle).DrainFlush(ctx); derr == nil {
					t.Fatal("moved handle DrainFlush unexpectedly succeeded after ViewLoss")
				}
			}
		})
	}
}

// When an in-window non-pre writer against a legacy server without ResourceID
// stages at /a across OpRename(/a -> /b), writeback never guesses by moving
// potential replacement bytes onto /b: it preserves /a's staged bytes and
// conflict-fences both endpoints.
func TestRenameUnknownWindowProvenanceFailsClosedPreservingPayload(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/a", []byte("ORIGINAL"))
	st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		rec := httptest.NewRecorder()
		b.ServeHTTP(rec, req)
		for k, vals := range rec.Header() {
			if strings.EqualFold(k, "X-Dat9-Resource-ID") {
				continue
			}
			for _, v := range vals {
				rw.Header().Add(k, v)
			}
		}
		rw.WriteHeader(rec.Code)
		_, _ = rw.Write(rec.Body.Bytes())
	}))

	var winWriter fs.Handle
	_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		opened, oerr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if oerr != nil {
			return fs.Result{}, oerr
		}
		winWriter = opened.Handle
		if werr := winWriter.Write(ctx, 0, []byte("AMBIGUOUS_BYTES")); werr != nil {
			return fs.Result{}, werr
		}
		if ferr := winWriter.Flush(ctx); ferr != nil {
			return fs.Result{}, ferr
		}
		return st.term.Do(ctx, op, nil)
	})
	if err != nil {
		t.Fatalf("rename RPC itself failed: %v", err)
	}
	defer func() { _ = winWriter.Release(ctx) }()

	if derr := writebackHandleOf(winWriter).DrainFlush(ctx); derr == nil {
		t.Fatal("expected DrainFlush on ambiguous-provenance writer to fail closed")
	}
	if nb, ok := b.Node("/b"); !ok || string(nb.Data) != "ORIGINAL" {
		t.Fatalf("/b overwritten by unattributed bytes: %+v (ok=%v)", nb, ok)
	}
	ma, oka := st.cache.GetMeta("/a")
	mb, okb := st.cache.GetMeta("/b")
	if !oka || ma.Kind != staging.PendingConflict || !okb || mb.Kind != staging.PendingConflict {
		t.Fatalf("expected conflict fence on /a and /b; /a=%+v (ok=%v) /b=%+v (ok=%v)", ma, oka, mb, okb)
	}
	preserved, rerr := os.ReadFile(st.cache.DatFile("/a"))
	if rerr != nil || string(preserved) != "AMBIGUOUS_BYTES" {
		t.Fatalf("expected staged bytes preserved at /a.dat, got %q err=%v", preserved, rerr)
	}
}

// Once settleExactRenamedCachePath confirms no moved-object entry or fence
// remains at /a, ExcludeSourceExact decouples /a before Complete() runs — so a
// replacement created and flushed at /a right before Complete() (even if 0555
// retains rename-*.intent on disk) is never conflict-fenced on remount.
func TestRenamePostCheckReplacementBeforeIntentCompleteNotFencedOnRemount(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/a", []byte("ORIGINAL"))
	st := newRenameTestStack(t, b)

	pre, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pre.Handle.Release(ctx) }()

	var lateWriter fs.Handle
	var fired atomic.Bool
	gateErr := make(chan error, 1)
	gateFn := func(gate string) {
		if gate != "rename:beforeIntentComplete" || !fired.CompareAndSwap(false, true) {
			return
		}
		opened, oerr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR | syscall.O_CREAT), Mode: 0o644})
		if oerr != nil {
			gateErr <- oerr
			return
		}
		lateWriter = opened.Handle
		if werr := lateWriter.Write(ctx, 0, []byte("LATE_A")); werr != nil {
			gateErr <- werr
			return
		}
		if ferr := lateWriter.Flush(ctx); ferr != nil {
			gateErr <- ferr
			return
		}
		if os.Geteuid() != 0 {
			_ = os.Chmod(st.cacheDir, 0o555)
		}
		gateErr <- nil
	}
	st.w.testGateHook.Store(&gateFn)
	defer st.w.testGateHook.Store(nil)
	t.Cleanup(func() { _ = os.Chmod(st.cacheDir, 0o755) })

	if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}); err != nil {
		_ = os.Chmod(st.cacheDir, 0o755)
		t.Fatalf("rename failed: %v", err)
	}
	_ = os.Chmod(st.cacheDir, 0o755)
	if gerr := <-gateErr; gerr != nil {
		t.Fatalf("gate replacement failed: %v", gerr)
	}
	if lateWriter != nil {
		defer func() { _ = lateWriter.Release(ctx) }()
	}
	remounted, err := staging.NewWriteBackCache(st.cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	ma, oka := remounted.GetMeta("/a")
	if !oka || ma.Kind == staging.PendingConflict || ma.UncontainedFence {
		t.Fatalf("remount fenced post-check replacement at /a: %+v (ok=%v)", ma, oka)
	}
	if mb, okb := remounted.GetMeta("/b"); okb {
		t.Fatalf("remount installed witness at /b: %+v", mb)
	}
}
