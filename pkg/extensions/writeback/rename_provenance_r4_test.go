package writeback

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
)

// TestRenameTargetWindowChainedMoveNotMistakenForOverwrite verifies that when
// an in-flight create/open starts on a path touched as a rename destination in
// an earlier epoch, is then created on the server, and is subsequently moved to
// another path in a later epoch, probeLateTargetOverwrite inspects downstream
// candidates so the handle follows to its final path instead of detaching as
// targetOverwritten.
func TestRenameTargetWindowChainedMoveNotMistakenForOverwrite(t *testing.T) {
	t.Run("dir-chain-dirA-to-dirB-create-then-dirB-to-dirC", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()

		enterCreate := make(chan struct{})
		allowServerCreate := make(chan struct{})
		createdOnServer := make(chan struct{})
		releaseCreateResp := make(chan struct{})
		var enterOnce, createdOnce, allowOnce, releaseOnce sync.Once
		defer allowOnce.Do(func() { close(allowServerCreate) })
		defer releaseOnce.Do(func() { close(releaseCreateResp) })

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.Query().Has("create") && strings.HasSuffix(req.URL.Path, "/dirB/f") {
				enterOnce.Do(func() { close(enterCreate) })
				<-allowServerCreate
				rec := httptest.NewRecorder()
				b.ServeHTTP(rec, req)
				createdOnce.Do(func() { close(createdOnServer) })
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
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/dirA", Mode: 0o755}); err != nil {
			t.Fatal(err)
		}

		openCh := make(chan fs.Handle, 1)
		go func() {
			res, err := st.ch.Dispatch(ctx, &fs.Op{
				Kind:   fs.OpCreate,
				Path:   "/dirB/f",
				Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
				Mode:   0o644,
				Kernel: &gofuse.CreateIn{},
			})
			if err != nil {
				t.Errorf("OpCreate /dirB/f failed: %v", err)
			}
			openCh <- res.Handle
		}()

		<-enterCreate
		// Epoch 1: /dirA -> /dirB while openWin on /dirB/f is active.
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dirA", Path2: "/dirB"}); err != nil {
			t.Fatal(err)
		}
		// Let server create /dirB/f ("res-F"), then Epoch 2: /dirB -> /dirC before response returns.
		allowOnce.Do(func() { close(allowServerCreate) })
		<-createdOnServer
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dirB", Path2: "/dirC"}); err != nil {
			t.Fatal(err)
		}
		releaseOnce.Do(func() { close(releaseCreateResp) })

		h := <-openCh
		if h == nil {
			t.Fatal("nil handle")
		}
		defer func() { _ = h.Release(ctx) }()
		if err := h.Write(ctx, 0, []byte("DIR_CHAIN_PAYLOAD")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := st.w.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		nc, hasC := b.Node("/dirC/f")
		if !hasC || string(nc.Data) != "DIR_CHAIN_PAYLOAD" {
			t.Fatalf("expected /dirC/f=DIR_CHAIN_PAYLOAD, got has=%v node=%+v", hasC, nc)
		}
	})

	t.Run("exact-chain-A-to-B-to-C-create-B-then-B-to-D", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/a", []byte("ORIG_A"))

		enterCreate := make(chan struct{})
		allowServerCreate := make(chan struct{})
		createdOnServer := make(chan struct{})
		releaseCreateResp := make(chan struct{})
		var enterOnce, createdOnce, allowOnce, releaseOnce sync.Once
		defer allowOnce.Do(func() { close(allowServerCreate) })
		defer releaseOnce.Do(func() { close(releaseCreateResp) })

		st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodPost && req.URL.Query().Has("create") && strings.HasSuffix(req.URL.Path, "/b") {
				enterOnce.Do(func() { close(enterCreate) })
				<-allowServerCreate
				rec := httptest.NewRecorder()
				b.ServeHTTP(rec, req)
				createdOnce.Do(func() { close(createdOnServer) })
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

		openCh := make(chan fs.Handle, 1)
		go func() {
			res, err := st.ch.Dispatch(ctx, &fs.Op{
				Kind:   fs.OpCreate,
				Path:   "/b",
				Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
				Mode:   0o644,
				Kernel: &gofuse.CreateIn{},
			})
			if err != nil {
				t.Errorf("OpCreate /b failed: %v", err)
			}
			openCh <- res.Handle
		}()

		<-enterCreate
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/b", Path2: "/c"}); err != nil {
			t.Fatal(err)
		}
		allowOnce.Do(func() { close(allowServerCreate) })
		<-createdOnServer
		if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/b", Path2: "/d"}); err != nil {
			t.Fatal(err)
		}
		releaseOnce.Do(func() { close(releaseCreateResp) })

		h := <-openCh
		if h == nil {
			t.Fatal("nil handle")
		}
		defer func() { _ = h.Release(ctx) }()
		if err := h.Write(ctx, 0, []byte("EXACT_D_PAYLOAD")); err != nil {
			t.Fatal(err)
		}
		if err := h.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if err := st.w.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		nc, hasC := b.Node("/c")
		nd, hasD := b.Node("/d")
		if !hasC || string(nc.Data) != "ORIG_A" || !hasD || string(nd.Data) != "EXACT_D_PAYLOAD" {
			t.Fatalf("/c=%+v /d=%+v", nc, nd)
		}
	})
}

// TestRenameLandedLazyCreateCoexistsWithRemoteOpen verifies that once a lazy
// O_CREAT handle lands its initial upload (retaining lazyBirthGen > 0 and
// openResourceID == ""), a subsequent normal remote open on the same file
// (openResourceID != "", lazyBirthGen == 0) remains provenance-compatible for
// wbCache preload, staging, objGen sibling write propagation, and chmod.
func TestRenameLandedLazyCreateCoexistsWithRemoteOpen(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	st := newRenameTestStack(t, b)

	h1Res, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/same",
		Flags: uint32(syscall.O_RDWR | syscall.O_CREAT),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatal(err)
	}
	h1 := h1Res.Handle
	defer func() { _ = h1.Release(ctx) }()

	if err := h1.Write(ctx, 0, []byte("V1")); err != nil {
		t.Fatal(err)
	}
	if err := h1.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.w.Drain(ctx); err != nil {
		t.Fatal(err)
	}

	// Stage V2 into wbCache from landed lazy-create h1.
	if err := h1.Write(ctx, 0, []byte("V2_STAGED")); err != nil {
		t.Fatal(err)
	}
	if err := h1.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	// Open same file via remote existing open (gets openResourceID != "", lazyBirthGen == 0).
	h2Res, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/same",
		Flags: uint32(syscall.O_RDWR),
	})
	if err != nil {
		t.Fatal(err)
	}
	h2 := h2Res.Handle
	defer func() { _ = h2.Release(ctx) }()

	// Write at offset 9 on h2 must preload "V2_STAGED" from wbCache, not stale "V1".
	if err := h2.Write(ctx, 9, []byte("_OK")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/same", Handle: h2, HasMode: true, Mode: 0o750}); err != nil {
		t.Fatal(err)
	}
	if err := h2.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	n, ok := b.Node("/same")
	if !ok || string(n.Data) != "V2_STAGED_OK" || n.Mode&0o777 != 0o750 {
		t.Fatalf("/same=%+v (want V2_STAGED_OK mode 0750)", n)
	}
}

// TestRenameTargetSnapshotMissingResourceIDHeaderFailsClosed verifies that if
// GET omits X-Dat9-Resource-ID (or target is replaced by another object before
// GET), capturePreRenameTargetSnap never serves unverified bytes to a delayed
// handle on the overwritten target.
func TestRenameTargetSnapshotMissingResourceIDHeaderFailsClosed(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/a", []byte("SOURCE"))
	b.Seed("/b", []byte("OLD_B"))

	headServed := make(chan struct{})
	releaseHead := make(chan struct{})
	var holdHead atomic.Bool
	var headOnce, relOnce sync.Once
	defer relOnce.Do(func() { close(releaseHead) })

	st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if holdHead.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/b") {
			holdHead.Store(false)
			rec := httptest.NewRecorder()
			b.ServeHTTP(rec, req)
			headOnce.Do(func() { close(headServed) })
			<-releaseHead
			for k, vals := range rec.Header() {
				for _, v := range vals {
					rw.Header().Add(k, v)
				}
			}
			rw.WriteHeader(rec.Code)
			return
		}
		if req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/b") {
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
			return
		}
		b.ServeHTTP(rw, req)
	}))
	holdHead.Store(true)

	openCh := make(chan fs.Handle, 1)
	go func() {
		res, _ := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/b", Flags: uint32(syscall.O_RDWR)})
		openCh <- res.Handle
	}()
	<-headServed
	if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/a", Path2: "/b"}); err != nil {
		t.Fatal(err)
	}
	relOnce.Do(func() { close(releaseHead) })
	h := <-openCh
	if h == nil {
		t.Fatal("nil handle")
	}
	defer func() { _ = h.Release(ctx) }()

	buf := make([]byte, 16)
	if _, rerr := h.Read(ctx, 0, buf); rerr == nil {
		t.Fatal("expected Read on overwritten target without GET X-Dat9-Resource-ID proof to fail closed")
	}
}

func TestRenameTargetWindowDownstreamErrorAndHardlinkFailClosed(t *testing.T) {
	for _, tc := range []string{"downstream-5xx", "downstream-hardlink"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			b := testbackend.NewBackend()

			enterCreate := make(chan struct{})
			allowServerCreate := make(chan struct{})
			createdOnServer := make(chan struct{})
			releaseCreateResp := make(chan struct{})
			var enterOnce, createdOnce, allowOnce, releaseOnce sync.Once
			defer allowOnce.Do(func() { close(allowServerCreate) })
			defer releaseOnce.Do(func() { close(releaseCreateResp) })

			var faultDownstream atomic.Bool
			st := newRenameTestStack(t, http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				if req.Method == http.MethodPost && req.URL.Query().Has("create") && strings.HasSuffix(req.URL.Path, "/dirB/f") {
					enterOnce.Do(func() { close(enterCreate) })
					<-allowServerCreate
					rec := httptest.NewRecorder()
					b.ServeHTTP(rec, req)
					createdOnce.Do(func() { close(createdOnServer) })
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
				if faultDownstream.Load() && req.Method == http.MethodHead && strings.HasSuffix(req.URL.Path, "/dirC/f") {
					http.Error(rw, "downstream stat fault", http.StatusInternalServerError)
					return
				}
				b.ServeHTTP(rw, req)
			}))
			if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpMkdir, Path: "/dirA", Mode: 0o755}); err != nil {
				t.Fatal(err)
			}

			openCh := make(chan fs.Handle, 1)
			go func() {
				res, err := st.ch.Dispatch(ctx, &fs.Op{
					Kind:   fs.OpCreate,
					Path:   "/dirB/f",
					Flags:  uint32(syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL),
					Mode:   0o644,
					Kernel: &gofuse.CreateIn{},
				})
				if err != nil {
					t.Errorf("OpCreate /dirB/f failed: %v", err)
				}
				openCh <- res.Handle
			}()

			<-enterCreate
			if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dirA", Path2: "/dirB"}); err != nil {
				t.Fatal(err)
			}
			allowOnce.Do(func() { close(allowServerCreate) })
			<-createdOnServer
			if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dirB", Path2: "/dirC"}); err != nil {
				t.Fatal(err)
			}
			if tc == "downstream-5xx" {
				faultDownstream.Store(true)
			} else {
				if err := st.w.opts.Client.HardlinkCtx(ctx, "/dirC/f", "/dirC/f_link"); err != nil {
					t.Fatal(err)
				}
			}
			releaseOnce.Do(func() { close(releaseCreateResp) })

			h := <-openCh
			faultDownstream.Store(false)
			if h == nil {
				t.Fatal("nil handle")
			}
			defer func() { _ = h.Release(ctx) }()

			// Must fail closed (EIO), NOT succeed silently as a detached anonymous handle!
			werr := h.Write(ctx, 0, []byte("MUST_NOT_DROP_SILENTLY"))
			ferr := h.Flush(ctx)
			if werr == nil && ferr == nil {
				t.Fatalf("mode=%s silently accepted Write+Flush as targetOverwritten instead of failing closed", tc)
			}
		})
	}
}

func TestReadIdentifiedBoundedExtentContinuationResourceID(t *testing.T) {
	ctx := context.Background()
	var page2ResID atomic.Value
	page2ResID.Store("res-same")

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/blk1":
			_, _ = rw.Write([]byte("AAAA"))
			return
		case "/blk2":
			_, _ = rw.Write([]byte("BBBB"))
			return
		}
		rw.Header().Set("X-Dat9-Content-Layout", "extent")
		rw.Header().Set("X-Dat9-Revision", "1")
		if strings.HasPrefix(req.Header.Get("Range"), "bytes=4-") {
			rw.Header().Set("X-Dat9-Resource-ID", page2ResID.Load().(string))
			_ = json.NewEncoder(rw).Encode(client.ExtentReadPlan{
				Size:     8,
				Revision: 1,
				Blocks: []client.ExtentReadPlanBlock{
					{FileOffset: 4, Length: 4, URL: srv.URL + "/blk2"},
				},
			})
			return
		}
		rw.Header().Set("X-Dat9-Resource-ID", "res-same")
		_ = json.NewEncoder(rw).Encode(client.ExtentReadPlan{
			Size:       8,
			Revision:   1,
			NextOffset: 4,
			Blocks: []client.ExtentReadPlanBlock{
				{FileOffset: 0, Length: 4, URL: srv.URL + "/blk1"},
			},
		})
	}))
	defer srv.Close()

	cl := newTestClient(srv.URL)
	data, resID, tooLarge, err := cl.ReadIdentifiedBoundedCtx(ctx, "/ext", 1024)
	if err != nil || tooLarge || resID != "res-same" || string(data) != "AAAABBBB" {
		t.Fatalf("matching continuation failed: data=%q resID=%q tooLarge=%v err=%v", data, resID, tooLarge, err)
	}

	page2ResID.Store("res-replaced-same-rev")
	if _, _, _, err := cl.ReadIdentifiedBoundedCtx(ctx, "/ext", 1024); err == nil {
		t.Fatal("expected extent continuation with mismatched X-Dat9-Resource-ID (same revision) to fail closed")
	}
}
