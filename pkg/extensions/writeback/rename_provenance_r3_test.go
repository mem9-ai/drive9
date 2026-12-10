package writeback

import (
	"context"
	"encoding/json"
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
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

// TestRenameLegacyCreateWithoutResourceIDReplacementCommitsCleanly verifies
// that when a legacy server omits resource_id on POST ?create=1, a post-rename
// O_CREAT|O_EXCL replacement (born after preRenameObjGen while /b holds srcID)
// is still proven originReplacement via LazyBirthGen and commits cleanly at /a.
func TestRenameLegacyCreateWithoutResourceIDReplacementCommitsCleanly(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/a", []byte("ORIG_A"))
	st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && req.URL.Query().Has("create") {
			rec := httptest.NewRecorder()
			b.ServeHTTP(rec, req)
			var body map[string]any
			_ = json.Unmarshal(rec.Body.Bytes(), &body)
			delete(body, "resource_id")
			raw, _ := json.Marshal(body)
			rw.Header().Set("Content-Type", "application/json")
			rw.WriteHeader(rec.Code)
			_, _ = rw.Write(raw)
			return
		}
		b.ServeHTTP(rw, req)
	}))

	var repl fs.Handle
	_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
		res, rerr := st.term.Do(ctx, op, nil)
		if rerr != nil {
			return res, rerr
		}
		opened, oerr := st.ch.Dispatch(ctx, &fs.Op{
			Kind:   fs.OpCreate,
			Path:   "/a",
			Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
			Mode:   0o644,
			Kernel: &gofuse.CreateIn{},
		})
		if oerr != nil {
			return res, oerr
		}
		repl = opened.Handle
		if werr := repl.Write(ctx, 0, []byte("LEGACY_REPL")); werr != nil {
			return res, werr
		}
		return res, repl.Flush(ctx)
	})
	if err != nil {
		t.Fatalf("rename failed: %v", err)
	}
	defer func() { _ = repl.Release(ctx) }()
	if derr := writebackHandleOf(repl).DrainFlush(ctx); derr != nil {
		t.Fatalf("DrainFlush on legacy O_EXCL replacement failed: %v", derr)
	}
	na, hasA := b.Node("/a")
	nb, hasB := b.Node("/b")
	if !hasA || string(na.Data) != "LEGACY_REPL" || !hasB || string(nb.Data) != "ORIG_A" {
		t.Fatalf("/a=%+v /b=%+v", na, nb)
	}
}

// TestRenameCrossIncarnationCachePreloadAndOriginIsolation verifies that:
//  1. A lazy O_CREAT replacement at /a never preloads a pre-rename follower's
//     moved PendingOverwrite from wbCache["/a"] or adopts its OriginResourceID.
//  2. An existing-open replacement ("res-2", Rev <= curMeta.BaseRev) never
//     preloads "res-1"'s cached bytes or inherits OriginHandleBirthSeq.
//  3. A moved handle's failed post-commit chmod never journals onto an
//     incompatible replacement's PendingOverwrite at the old pathname.
func TestRenameCrossIncarnationCachePreloadAndOriginIsolation(t *testing.T) {
	t.Run("lazy-create-and-existing-open-do-not-adopt-moved-cache", func(t *testing.T) {
		for _, mode := range []string{"lazy-create", "existing-open"} {
			t.Run(mode, func(t *testing.T) {
				ctx := context.Background()
				b := testbackend.NewBackend()
				b.Seed("/a", []byte("V1"))
				// Advance /a to Rev=3 while /repl has Rev=2 (<= curMeta.BaseRev).
				b.Seed("/a", []byte("V2"))
				b.Seed("/a", []byte("V3"))
				b.Seed("/repl", []byte("REPL_BASE"))
				st := newRenameTestStack(t, b)

				preH, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = preH.Handle.Release(ctx) }()

				var replH fs.Handle
				_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
					res, rerr := st.term.Do(ctx, op, nil)
					if rerr != nil {
						return res, rerr
					}
					if mode == "lazy-create" {
						// Open lazy replacement BEFORE preH stages to wbCache["/a"].
						opened, oerr := st.ch.Dispatch(ctx, &fs.Op{
							Kind:  fs.OpCreate,
							Path:  "/a",
							Flags: uint32(syscall.O_RDWR | syscall.O_CREAT),
							Mode:  0o644,
						})
						if oerr != nil {
							return res, oerr
						}
						replH = opened.Handle
						if werr := preH.Handle.Write(ctx, 0, []byte("MOVED_PRE_BYTES")); werr != nil {
							return res, werr
						}
						if ferr := preH.Handle.Flush(ctx); ferr != nil {
							return res, ferr
						}
						// First write on replH triggers ensureBufferLocked while wbCache["/a"]
						// holds preH's PendingOverwrite: must NOT splice MOVED_PRE_BYTES!
						if werr := replH.Write(ctx, 0, []byte("NEW")); werr != nil {
							return res, werr
						}
						return res, replH.Flush(ctx)
					}
					// existing-open: preH stages PendingOverwrite (BaseRev >= 3) at /a,
					// then /repl ("REPL_BASE", lower Rev) is placed at /a and opened!
					if werr := preH.Handle.Write(ctx, 0, []byte("MOVED_PRE_BYTES")); werr != nil {
						return res, werr
					}
					if ferr := preH.Handle.Flush(ctx); ferr != nil {
						return res, ferr
					}
					if _, rerr = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/repl", Path2: "/a"}, nil); rerr != nil {
						return res, rerr
					}
					opened, oerr := st.ch.Dispatch(ctx, &fs.Op{
						Kind:  fs.OpCreate,
						Path:  "/a",
						Flags: uint32(syscall.O_RDWR),
					})
					if oerr != nil {
						return res, oerr
					}
					replH = opened.Handle
					if werr := replH.Write(ctx, 0, []byte("NEW")); werr != nil {
						return res, werr
					}
					if ferr := replH.Flush(ctx); ferr != nil {
						return res, ferr
					}
					_ = replH.Release(ctx)
					replH = nil
					return res, nil
				})
				if replH != nil {
					defer func() { _ = replH.Release(ctx) }()
				}
				if err != nil {
					t.Fatalf("rename failed: %v", err)
				}
				if derr := st.w.Drain(ctx); derr != nil {
					t.Fatalf("Drain failed: %v", derr)
				}
				na, hasA := b.Node("/a")
				nb, hasB := b.Node("/b")
				wantA := "NEW"
				if mode == "existing-open" {
					wantA = "NEWL_BASE"
				}
				if !hasA || string(na.Data) != wantA || !hasB || string(nb.Data) != "MOVED_PRE_BYTES" {
					t.Fatalf("mode=%s /a=%q (want %q) /b=%q (want MOVED_PRE_BYTES)", mode, na.Data, wantA, nb.Data)
				}
			})
		}
	})

	t.Run("post-commit-chmod-does-not-journal-onto-incompatible-cache", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIG_A"))
		b.Seed("/repl", []byte("REPL_BASE"))
		var failChmod atomic.Bool
		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if failChmod.Load() && req.Method == http.MethodPost && req.URL.Query().Has("chmod") {
				http.Error(rw, "chmod fault", http.StatusInternalServerError)
				return
			}
			b.ServeHTTP(rw, req)
		}))

		preH, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = preH.Handle.Release(ctx) }()

		var replH fs.Handle
		_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, rerr := st.term.Do(ctx, op, nil)
			if rerr != nil {
				return res, rerr
			}
			if werr := preH.Handle.Write(ctx, 0, []byte("MOVED_BYTES")); werr != nil {
				return res, werr
			}
			if ferr := preH.Handle.Flush(ctx); ferr != nil {
				return res, ferr
			}
			if _, rerr = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/repl", Path2: "/a"}, nil); rerr != nil {
				return res, rerr
			}
			opened, oerr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			if oerr != nil {
				return res, oerr
			}
			replH = opened.Handle
			if werr := replH.Write(ctx, 0, []byte("REPL_INLINE")); werr != nil {
				return res, werr
			}
			// Fchmod on replH must NOT stamp preH's incompatible wbCache["/a"] entry.
			if _, cerr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/a", Handle: replH, HasMode: true, Mode: 0o751}); cerr != nil {
				return res, cerr
			}
			// Fail remote post-commit chmod during replH's inline bypass commit;
			// tryJournalPostCommitModeToDst must NOT journal 0751 onto preH's cache entry.
			failChmod.Store(true)
			_ = replH.Flush(ctx)
			failChmod.Store(false)
			return res, nil
		})
		if replH != nil {
			defer func() { _ = replH.Release(ctx) }()
		}
		if err != nil {
			t.Fatalf("rename failed: %v", err)
		}
		if serr := replH.Sync(ctx); serr != nil {
			t.Fatalf("replH Sync failed: %v", serr)
		}
		if derr := st.w.Drain(ctx); derr != nil {
			t.Fatalf("Drain failed: %v", derr)
		}
		na, hasA := b.Node("/a")
		nb, hasB := b.Node("/b")
		if !hasA || string(na.Data) != "REPL_INLINE" || na.Mode&0o777 != 0o751 {
			t.Fatalf("/a=%+v (want REPL_INLINE mode 0751)", na)
		}
		if !hasB || string(nb.Data) != "MOVED_BYTES" || nb.Mode&0o777 != 0o644 {
			t.Fatalf("/b=%+v (want MOVED_BYTES mode 0644, untainted by replH chmod)", nb)
		}
	})
}

// TestRenameUnlandedReaderAndQueueAmbiguousFence verifies:
//  1. An O_RDONLY handle opened over an unlanded lazy replacement at /a is
//     classified originReplacement (never triggering false ambiguous fencing).
//  2. On a Staging + CommitQueue stack (w.queue != nil), an unflushed
//     originUnknown handle fails Flush/Sync/Drain closed without uploading to
//     oldPath via stageAndEnqueue.
func TestRenameUnlandedReaderAndQueueAmbiguousFence(t *testing.T) {
	t.Run("unlanded-lazy-create-readonly-reopen-is-replacement", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIG"))
		st := newRenameTestStack(t, b)

		var lazyW, lazyR fs.Handle
		_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, rerr := st.term.Do(ctx, op, nil)
			if rerr != nil {
				return res, rerr
			}
			wRes, werr := st.ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/a",
				Flags: uint32(syscall.O_RDWR | syscall.O_CREAT),
				Mode:  0o644,
			})
			if werr != nil {
				return res, werr
			}
			lazyW = wRes.Handle
			if err := lazyW.Write(ctx, 0, []byte("LAZY_BYTES")); err != nil {
				return res, err
			}
			rRes, oerr := st.ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/a",
				Flags: uint32(syscall.O_RDONLY),
			})
			if oerr != nil {
				return res, oerr
			}
			lazyR = rRes.Handle
			return res, nil
		})
		if lazyW != nil {
			defer func() { _ = lazyW.Release(ctx) }()
		}
		if lazyR != nil {
			defer func() { _ = lazyR.Release(ctx) }()
		}
		if err != nil {
			t.Fatalf("rename failed: %v", err)
		}
		if err := lazyW.Flush(ctx); err != nil {
			t.Fatalf("lazyW Flush failed: %v", err)
		}
		if derr := st.w.Drain(ctx); derr != nil {
			t.Fatalf("Drain failed (false ambiguous fence from O_RDONLY unlanded reopen): %v", derr)
		}
		na, hasA := b.Node("/a")
		nb, hasB := b.Node("/b")
		if !hasA || string(na.Data) != "LAZY_BYTES" || !hasB || string(nb.Data) != "ORIG" {
			t.Fatalf("/a=%+v /b=%+v", na, nb)
		}
	})

	t.Run("queue-stack-ambiguous-handle-fails-closed", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("OLD_A"))
		b.Seed("/other", []byte("REPL_A"))

		var failProbes atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if failProbes.Load() && req.Method == http.MethodHead &&
				(strings.HasSuffix(req.URL.Path, "/a") || strings.HasSuffix(req.URL.Path, "/b")) {
				http.Error(rw, "probe error", http.StatusInternalServerError)
				return
			}
			b.ServeHTTP(rw, req)
		}))
		t.Cleanup(srv.Close)

		cl := newTestClient(srv.URL)
		stg, serr := staging.NewStaging(t.TempDir())
		if serr != nil {
			t.Fatal(serr)
		}
		t.Cleanup(stg.Close)
		wbCache, cerr := staging.NewWriteBackCache(t.TempDir())
		if cerr != nil {
			t.Fatal(cerr)
		}
		term, terr := core.New(cl, core.Options{})
		if terr != nil {
			t.Fatal(terr)
		}
		w, werr := New(Options{Policy: PolicyWriteBack, Client: cl, Staging: stg, WriteCache: wbCache})
		if werr != nil {
			t.Fatal(werr)
		}
		t.Cleanup(func() { _ = w.Stop(ctx) })
		ch, chErr := fs.NewChain(w, term)
		if chErr != nil {
			t.Fatal(chErr)
		}

		var ambig fs.Handle
		_, err := w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, rerr := term.Do(ctx, op, nil)
			if rerr != nil {
				return res, rerr
			}
			if _, rerr = term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); rerr != nil {
				return res, rerr
			}
			opened, oerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			if oerr != nil {
				return res, oerr
			}
			ambig = opened.Handle
			if werr := ambig.Write(ctx, 0, []byte("AMBIGUOUS_QUEUE")); werr != nil {
				return res, werr
			}
			failProbes.Store(true)
			return res, nil
		})
		failProbes.Store(false)
		if err != nil {
			t.Fatalf("rename failed: %v", err)
		}
		defer func() { _ = ambig.Release(ctx) }()
		if ferr := ambig.Flush(ctx); ferr == nil {
			t.Fatal("expected Flush on queue-stack ambiguous handle to fail closed")
		}
		na, hasA := b.Node("/a")
		if !hasA || string(na.Data) != "REPL_A" {
			t.Fatalf("queue-stack ambiguous handle overwrote /a: %+v", na)
		}
	})

	t.Run("fenced-handle-blocks-write-truncate-visibility-and-otrunc-release", func(t *testing.T) {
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
			b.ServeHTTP(rw, req)
		}))

		var ambig fs.Handle
		_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, rerr := st.term.Do(ctx, op, nil)
			if rerr != nil {
				return res, rerr
			}
			if _, rerr = st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/other", Path2: "/a"}, nil); rerr != nil {
				return res, rerr
			}
			opened, oerr := st.ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/a",
				Flags: uint32(syscall.O_RDWR | syscall.O_TRUNC),
			})
			if oerr != nil {
				return res, oerr
			}
			ambig = opened.Handle
			failProbes.Store(true)
			return res, nil
		})
		failProbes.Store(false)
		if err != nil {
			t.Fatalf("rename failed: %v", err)
		}
		if werr := ambig.Write(ctx, 0, []byte("FENCED_WRITE")); werr == nil {
			t.Fatal("expected Write on fenced handle to fail closed")
		}
		// Path-based truncate on /a must NOT be swallowed as nil by fenced ambig in w.live["/a"].
		if _, terr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/a", Size: 2}); terr == nil {
			t.Fatal("expected path truncate on fenced /a not to succeed silently on ambig's local buffer")
		}
		// Lookup on /a must NOT expose ambig's truncated size 0.
		if lres, lerr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpLookup, Path: "/a"}); lerr == nil && lres.Attr != nil && lres.Attr.Size == 0 {
			t.Fatalf("expected Lookup on /a not to expose fenced O_TRUNC size 0, got %+v", lres.Attr)
		}
		// Unwritten O_TRUNC on fenced handle must report EIO at Release.
		if rerr := ambig.Release(ctx); rerr == nil {
			t.Fatal("expected Release on unwritten fenced O_TRUNC handle to return error")
		}
	})
}

// TestRenameMovedSelfRecoveryAndCrashLandedOverwriteFence verifies:
//  1. When a pre-rename follower recovers its own earlier ViewLoss at /a before
//     the rename moves /a -> /b, ClearViewLossIfGenerationWithOrigin prevents a
//     false DisplacedLosses["/b"] from poisoning subsequent Sync/Drain on /b.
//  2. When /a is unlinked externally before POST ?rename and an in-window lazy
//     create lands its first write and stages a PendingOverwrite without
//     OriginResourceID before crashing mid-rename, crash recovery fences /b
//     instead of sparing /a via OriginBornAfterCacheGen.
func TestRenameMovedSelfRecoveryAndCrashLandedOverwriteFence(t *testing.T) {
	t.Run("self-recovery-does-not-poison-destination", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIG"))
		st := newRenameTestStack(t, b)

		preH, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = preH.Handle.Release(ctx) }()

		_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			if err := preH.Handle.Write(ctx, 0, []byte("LOST_FIRST")); err != nil {
				return fs.Result{}, err
			}
			if err := preH.Handle.Flush(ctx); err != nil {
				return fs.Result{}, err
			}
			st.cache.DropInMemoryPayload("/a")
			if err := os.Remove(st.cache.DatFile("/a")); err != nil {
				return fs.Result{}, err
			}
			_, _ = st.cache.GetView("/a")
			if st.cache.ViewLoss("/a") == nil {
				t.Fatal("expected initial ViewLoss at /a")
			}
			// Same moved handle self-recovers /a by restaging and landing BEFORE server rename!
			if err := preH.Handle.Write(ctx, 0, []byte("RECOVERED_V2")); err != nil {
				return fs.Result{}, err
			}
			if err := preH.Handle.Flush(ctx); err != nil {
				return fs.Result{}, err
			}
			if err := writebackHandleOf(preH.Handle).DrainFlush(ctx); err != nil {
				return fs.Result{}, err
			}
			return st.term.Do(ctx, op, nil)
		})
		if err != nil {
			t.Fatalf("rename failed: %v", err)
		}
		if serr := preH.Handle.Sync(ctx); serr != nil {
			t.Fatalf("Sync on /b failed after self-recovery: %v", serr)
		}
		if derr := st.w.Drain(ctx); derr != nil {
			t.Fatalf("Drain failed after self-recovery: %v", derr)
		}
		nb, hasB := b.Node("/b")
		if !hasB || string(nb.Data) != "RECOVERED_V2" {
			t.Fatalf("/b=%+v", nb)
		}
	})

	t.Run("dir-rename-child-self-recovery-does-not-poison-destination", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		st := newRenameTestStack(t, b)
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/d1", Mode: 0o755}); err != nil {
			t.Fatal(err)
		}
		b.Seed("/d1/f", []byte("ORIG_CHILD"))

		childH, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/d1/f", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = childH.Handle.Release(ctx) }()

		_, err = st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/d1", Path2: "/d2"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			if err := childH.Handle.Write(ctx, 0, []byte("LOST_CHILD_V1")); err != nil {
				return fs.Result{}, err
			}
			if err := childH.Handle.Flush(ctx); err != nil {
				return fs.Result{}, err
			}
			st.cache.DropInMemoryPayload("/d1/f")
			if err := os.Remove(st.cache.DatFile("/d1/f")); err != nil {
				return fs.Result{}, err
			}
			_, _ = st.cache.GetView("/d1/f")
			if st.cache.ViewLoss("/d1/f") == nil {
				t.Fatal("expected initial ViewLoss at /d1/f")
			}
			// Child handle self-recovers via Flush before server dir rename completes.
			if err := childH.Handle.Write(ctx, 0, []byte("RECOVERED_CHILD_V2")); err != nil {
				return fs.Result{}, err
			}
			if err := childH.Handle.Flush(ctx); err != nil {
				return fs.Result{}, err
			}
			return st.term.Do(ctx, op, nil)
		})
		if err != nil {
			t.Fatalf("dir rename failed: %v", err)
		}
		if serr := childH.Handle.Sync(ctx); serr != nil {
			t.Fatalf("Sync on /d2/f failed after child self-recovery: %v", serr)
		}
		if derr := st.w.Drain(ctx); derr != nil {
			t.Fatalf("Drain failed after child self-recovery: %v", derr)
		}
		nd2, hasD2 := b.Node("/d2/f")
		if !hasD2 || string(nd2.Data) != "RECOVERED_CHILD_V2" {
			t.Fatalf("/d2/f=%+v", nd2)
		}
	})

	t.Run("mid-rename-crash-fences-landed-overwrite-without-resource-id", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIG"))
		st := newRenameTestStack(t, b)

		var inWin fs.Handle
		_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			// External unlink of /a BEFORE server rename; lazy create lands V1
			// (OriginResourceID == "") and stages PendingOverwrite V2, then server
			// rename moves that new /a -> /b and client crashes before settlement!
			if _, uerr := st.term.Do(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/a"}, nil); uerr != nil {
				return fs.Result{}, uerr
			}
			opened, oerr := st.ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpCreate,
				Path:  "/a",
				Flags: uint32(syscall.O_RDWR | syscall.O_CREAT),
				Mode:  0o644,
			})
			if oerr != nil {
				return fs.Result{}, oerr
			}
			inWin = opened.Handle
			if err := inWin.Write(ctx, 0, []byte("LANDED_V1")); err != nil {
				return fs.Result{}, err
			}
			if err := inWin.Flush(ctx); err != nil {
				return fs.Result{}, err
			}
			if err := writebackHandleOf(inWin).DrainFlush(ctx); err != nil {
				return fs.Result{}, err
			}
			if err := inWin.Write(ctx, 0, []byte("STAGED_V2")); err != nil {
				return fs.Result{}, err
			}
			if err := inWin.Flush(ctx); err != nil {
				return fs.Result{}, err
			}
			res, rerr := st.term.Do(ctx, op, nil)
			if rerr != nil {
				return res, rerr
			}
			crashDir := t.TempDir()
			entries, derr := os.ReadDir(st.cacheDir)
			if derr != nil {
				t.Fatal(derr)
			}
			for _, e := range entries {
				raw, _ := os.ReadFile(filepath.Join(st.cacheDir, e.Name()))
				_ = os.WriteFile(filepath.Join(crashDir, e.Name()), raw, 0o600)
			}
			recovered, cerr := staging.NewWriteBackCache(crashDir)
			if cerr != nil {
				t.Fatal(cerr)
			}
			mb, okB := recovered.GetMeta("/b")
			if !okB || mb == nil || mb.Kind != staging.PendingConflict {
				t.Fatalf("expected /b conflict-fenced on mid-rename crash over landed PendingOverwrite without ResourceID, got ok=%v meta=%+v", okB, mb)
			}
			return res, nil
		})
		if inWin != nil {
			defer func() { _ = inWin.Release(ctx) }()
		}
		if err != nil {
			t.Fatalf("rename failed: %v", err)
		}
	})
}

// TestRenameTargetOpenResponseAfterOverwriteAndOpenWindowEdges verifies:
//  1. Overwritten target B (both O_CREAT|O_EXCL with matching Rev == 1 and
//     non-empty existing file B with matching Rev == 1) detaches as anonymous
//     when its delayed open response arrives after A -> B completes, never
//     overwriting /b ("SOURCE") and serving old B's bytes on the detached fd.
//  2. Dual-404 on delayed directory rename open fails closed (originUnknown)
//     instead of rebinding onto /d2/f.
//  3. Chained rename hop 2 (A -> B then B -> C with B externally replaced by
//     another object) probes dst on hop 2 and classifies A's moved handle onto /c.
func TestRenameTargetOpenResponseAfterOverwriteAndOpenWindowEdges(t *testing.T) {
	t.Run("target-exclusive-create-and-existing-open-overwritten-same-rev", func(t *testing.T) {
		for _, tc := range []string{"exclusive-create-target", "existing-nonempty-target"} {
			t.Run(tc, func(t *testing.T) {
				ctx := context.Background()
				b := testbackend.NewBackend()
				b.Seed("/a", []byte("SOURCE"))
				if tc == "existing-nonempty-target" {
					b.Seed("/b", []byte("OLD_TARGET_DATA"))
				}
				targetCommitted := make(chan struct{})
				releaseTargetResp := make(chan struct{})
				var targetOnce, releaseOnce sync.Once
				unblockTarget := func() { releaseOnce.Do(func() { close(releaseTargetResp) }) }
				defer unblockTarget()

				var holdHead atomic.Bool
				st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
					if tc == "exclusive-create-target" && req.Method == http.MethodPost && req.URL.Query().Has("create") && strings.HasSuffix(req.URL.Path, "/b") {
						rec := httptest.NewRecorder()
						b.ServeHTTP(rec, req)
						targetOnce.Do(func() { close(targetCommitted) })
						<-releaseTargetResp
						for k, vals := range rec.Header() {
							for _, v := range vals {
								rw.Header().Add(k, v)
							}
						}
						rw.WriteHeader(rec.Code)
						_, _ = rw.Write(rec.Body.Bytes())
						return
					}
					if tc == "existing-nonempty-target" && holdHead.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/b") {
						holdHead.Store(false)
						rec := httptest.NewRecorder()
						b.ServeHTTP(rec, req)
						targetOnce.Do(func() { close(targetCommitted) })
						<-releaseTargetResp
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

				type openRes struct {
					h   fs.Handle
					err error
				}
				openCh := make(chan openRes, 1)
				holdHead.Store(true)
				go func() {
					op := &fs.Op{Kind: fs.OpCreate, Path: "/b", Flags: uint32(syscall.O_RDWR)}
					if tc == "exclusive-create-target" {
						op.Flags |= uint32(syscall.O_CREAT | syscall.O_EXCL)
						op.Mode = 0o644
						op.Kernel = &gofuse.CreateIn{}
					}
					res, oerr := st.ch.Dispatch(ctx, op)
					openCh <- openRes{h: res.Handle, err: oerr}
				}()

				<-targetCommitted
				if _, rerr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}); rerr != nil {
					t.Fatalf("rename /a -> /b failed: %v", rerr)
				}
				unblockTarget()
				or := <-openCh
				if or.err != nil {
					t.Fatalf("target open failed: %v", or.err)
				}
				defer func() { _ = or.h.Release(ctx) }()

				if tc == "existing-nonempty-target" {
					rbuf := make([]byte, 32)
					rn, rerr := or.h.Read(ctx, 0, rbuf)
					if rerr != nil || string(rbuf[:rn]) != "OLD_TARGET_DATA" {
						t.Fatalf("detached target handle Read = %q err=%v, want OLD_TARGET_DATA", rbuf[:rn], rerr)
					}
				}
				if err := or.h.Write(ctx, 0, []byte("STALE_TARGET_WRITE")); err != nil {
					t.Fatal(err)
				}
				if err := or.h.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				drainErr := writebackHandleOf(or.h).DrainFlush(ctx)
				_, hasA := b.Node("/a")
				nb, hasB := b.Node("/b")
				if drainErr != nil || hasA || !hasB || string(nb.Data) != "SOURCE" {
					t.Fatalf("drain=%v hasA=%v /b=%+v (want SOURCE)", drainErr, hasA, nb)
				}
			})
		}
	})

	t.Run("dir-rename-dual-404-fails-closed", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		statServed := make(chan struct{})
		releaseStatResp := make(chan struct{})
		var holdHead atomic.Bool
		var statOnce, releaseOnce sync.Once
		unblockStat := func() { releaseOnce.Do(func() { close(releaseStatResp) }) }
		defer unblockStat()

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if holdHead.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/d1/f") {
				holdHead.Store(false)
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
		b.Seed("/d1/f", []byte("BASE"))
		holdHead.Store(true)

		openCh := make(chan fs.Handle, 1)
		go func() {
			res, _ := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/d1/f", Flags: uint32(syscall.O_RDWR)})
			openCh <- res.Handle
		}()
		<-statServed
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/d1", Path2: "/d2"}); err != nil {
			t.Fatal(err)
		}
		// Delete /d2/f externally so BOTH /d1/f and /d2/f are 404 when open returns!
		if _, err := st.term.Do(ctx, &fs.Op{Kind: fs.OpUnlink, Path: "/d2/f"}, nil); err != nil {
			t.Fatal(err)
		}
		unblockStat()
		h := <-openCh
		if h == nil {
			t.Fatal("open failed")
		}
		defer func() { _ = h.Release(ctx) }()
		_ = h.Write(ctx, 0, []byte("WRONG_DIR_WRITE"))
		if ferr := h.Flush(ctx); ferr == nil {
			t.Fatal("expected dual-404 delayed dir open Flush to fail closed")
		}
		if _, hasD2 := b.Node("/d2/f"); hasD2 {
			t.Fatal("dual-404 delayed dir open resurrected /d2/f")
		}
	})

	t.Run("chained-hop2-probes-dst-when-source-open-still-in-flight", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIG_A"))
		b.Seed("/ext", []byte("EXT_OBJ"))

		statServed := make(chan struct{})
		releaseStatResp := make(chan struct{})
		var holdHead atomic.Bool
		var statOnce, releaseOnce sync.Once
		unblockStat := func() { releaseOnce.Do(func() { close(releaseStatResp) }) }
		defer unblockStat()

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if holdHead.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/a") {
				holdHead.Store(false)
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
		holdHead.Store(true)

		openCh := make(chan fs.Handle, 1)
		go func() {
			res, _ := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
			openCh <- res.Handle
		}()
		<-statServed

		// Hop 1: client renames /a ("res-1") -> /b while open on /a is still in flight.
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}); err != nil {
			t.Fatal(err)
		}
		// External writer parks /b ("res-1") at /park and places /ext ("res-2") at /b;
		// Hop 2 starts with srcStat="res-2", moves "res-2" -> /c, and external writer
		// restores "res-1" at /b before probeDst runs!
		if _, err := st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/b", Path2: "/park"}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/ext", Path2: "/b"}, nil); err != nil {
			t.Fatal(err)
		}
		_, err := st.w.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/b", Path2: "/c"}, func(ctx context.Context, op *fs.Op) (fs.Result, error) {
			res, rerr := st.term.Do(ctx, op, nil)
			if rerr != nil {
				return res, rerr
			}
			_, perr := st.term.Do(ctx, &fs.Op{Kind: fs.OpRename, Path: "/park", Path2: "/b"}, nil)
			return res, perr
		})
		if err != nil {
			t.Fatal(err)
		}

		unblockStat()
		h := <-openCh
		if h == nil {
			t.Fatal("delayed open failed")
		}
		defer func() { _ = h.Release(ctx) }()
		if err := h.Write(ctx, 0, []byte("FOLLOWED_TO_B")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush failed (hop 2 missed probeDst for hop 1 openWindow): %v", err)
		}
		if derr := st.w.Drain(ctx); derr != nil {
			t.Fatalf("Drain failed: %v", derr)
		}
		nb, hasB := b.Node("/b")
		nc, hasC := b.Node("/c")
		if !hasB || string(nb.Data) != "FOLLOWED_TO_B" || !hasC || string(nc.Data) != "EXT_OBJ" {
			t.Fatalf("/b=%+v /c=%+v", nb, nc)
		}
	})

	t.Run("chained-dir-rename-with-intermediate-recreate-follows-to-final-dir", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		statServed := make(chan struct{})
		releaseStatResp := make(chan struct{})
		var holdHead atomic.Bool
		var statOnce, releaseOnce sync.Once
		unblockStat := func() { releaseOnce.Do(func() { close(releaseStatResp) }) }
		defer unblockStat()

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if holdHead.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/d1/f") {
				holdHead.Store(false)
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
		b.Seed("/d1/f", []byte("ORIG_D1_F"))
		holdHead.Store(true)

		openCh := make(chan fs.Handle, 1)
		go func() {
			res, _ := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/d1/f", Flags: uint32(syscall.O_RDWR)})
			openCh <- res.Handle
		}()
		<-statServed

		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/d1", Path2: "/d2"}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/d2", Path2: "/d3"}); err != nil {
			t.Fatal(err)
		}
		// Recreate /d2/f with a DIFFERENT inode so intermediate /d2/f has mismatched ResourceID.
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/d2", Mode: 0o755}); err != nil {
			t.Fatal(err)
		}
		b.Seed("/d2/f", []byte("INTERMEDIATE_REPL"))

		unblockStat()
		h := <-openCh
		if h == nil {
			t.Fatal("delayed dir open failed")
		}
		defer func() { _ = h.Release(ctx) }()
		if err := h.Write(ctx, 0, []byte("FINAL_D3_F")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatalf("Flush failed on chained /d1 -> /d2 -> /d3 open: %v", err)
		}
		if derr := st.w.Drain(ctx); derr != nil {
			t.Fatalf("Drain failed: %v", derr)
		}
		nd2, hasD2 := b.Node("/d2/f")
		nd3, hasD3 := b.Node("/d3/f")
		if !hasD2 || string(nd2.Data) != "INTERMEDIATE_REPL" || !hasD3 || string(nd3.Data) != "FINAL_D3_F" {
			t.Fatalf("/d2/f=%+v /d3/f=%+v", nd2, nd3)
		}
	})
}
