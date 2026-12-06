package writeback

import (
	"context"
	"encoding/json"
	"errors"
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
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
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

func TestCrossIncarnationLiveByPathChmodAndUploadAckIsolation(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	st := newRenameTestStack(t, b)

	preH := &bufferingHandle{
		w:              st.w,
		path:           "/a",
		flags:          uint32(syscall.O_RDWR),
		openResourceID: "res-1",
		dirty:          true,
		pendingMode:    0o600,
		hasPendingMode: true,
	}
	replExisting := &bufferingHandle{
		w:              st.w,
		path:           "/a",
		flags:          uint32(syscall.O_RDWR),
		openResourceID: "res-2",
	}
	replUnlanded := &bufferingHandle{
		w:                 st.w,
		path:              "/a",
		flags:             uint32(syscall.O_RDWR),
		isNew:             true,
		lazyBirthGen:      42,
		bornAfterCacheGen: 1,
		objGen:            42,
		pendingMode:       0o640,
		hasPendingMode:    true,
	}
	replReopen := &bufferingHandle{
		w:                 st.w,
		path:              "/a",
		flags:             uint32(syscall.O_RDWR),
		isNew:             true,
		reopenedNoCreat:   true,
		lazyBirthGen:      42,
		bornAfterCacheGen: 1,
		objGen:            42,
	}
	for _, h := range []*bufferingHandle{preH, replExisting, replUnlanded, replReopen} {
		st.w.track(h)
	}
	defer func() {
		for _, h := range []*bufferingHandle{preH, replExisting, replUnlanded, replReopen} {
			st.w.untrack(h)
		}
	}()

	if replReopen.compatibleOriginLocked(staging.OriginProvenance{ResourceID: "res-1"}, 0) {
		t.Fatal("reopenedNoCreat unlanded handle must reject foreign ResourceID")
	}
	st.w.snapshotPreRenameFollowers("/a", &client.StatResult{ResourceID: "res-1"})
	if replUnlanded.openResourceID != "" || replReopen.openResourceID != "" {
		t.Fatalf("snapshotPreRenameFollowers stamped unlanded handles: unlanded=%q reopen=%q", replUnlanded.openResourceID, replReopen.openResourceID)
	}

	st.w.propagateSiblingDeferredMode(0, "/a", replExisting, 0o755, false)
	if preH.pendingMode != 0o600 || !preH.hasPendingMode {
		t.Fatalf("cross-incarnation sibling chmod overwrote preH mode: has=%v mode=%04o", preH.hasPendingMode, preH.pendingMode)
	}
	preH.dirty = false
	st.w.clearCleanSiblingPendingMode(0, "/a", replExisting)
	if !preH.hasPendingMode || preH.pendingMode != 0o600 {
		t.Fatalf("cross-incarnation clearCleanSiblingPendingMode wiped preH mode: has=%v mode=%04o", preH.hasPendingMode, preH.pendingMode)
	}

	putGen, err := st.w.wbCache.PutCacheLineageWithOrigin("/a", []byte("NEW"), 3, staging.PendingNew, 0, 0o640, true, 0, nil, false, false, replUnlanded.originProvenance())
	if err != nil || putGen == 0 {
		t.Fatalf("PutWithOrigin failed: gen=%d err=%v", putGen, err)
	}
	st.w.acknowledgeUploadedCreateWithProvenance("/a", 9, 1, 1, pendingGenCache, 1, true, 1, staging.OriginProvenance{ResourceID: "res-1"})
	if replUnlanded.landed || !replUnlanded.isNew || !replUnlanded.hasPendingMode {
		t.Fatalf("moved object's upload ack mutated unlanded replacement: landed=%v isNew=%v hasMode=%v", replUnlanded.landed, replUnlanded.isNew, replUnlanded.hasPendingMode)
	}
	meta, ok := st.w.wbCache.GetMeta("/a")
	if !ok || meta == nil || meta.Kind != staging.PendingNew || meta.BaseRev != 0 {
		t.Fatalf("moved object's upload ack rebased replacement PendingNew: ok=%v meta=%+v", ok, meta)
	}
	_ = ctx
}

func TestInFlightSecondMove404FailsClosedInsteadOfSilentDetach(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()

	enterCreate := make(chan struct{})
	allowServerCreate := make(chan struct{})
	createdOnServer := make(chan struct{})
	releaseCreateResp := make(chan struct{})
	secondMovedOnServer := make(chan struct{})
	releaseSecondRename := make(chan struct{})
	var enterOnce, createdOnce, allowOnce, releaseCreateOnce, secondMovedOnce, releaseSecondOnce sync.Once
	defer allowOnce.Do(func() { close(allowServerCreate) })
	defer releaseCreateOnce.Do(func() { close(releaseCreateResp) })
	defer releaseSecondOnce.Do(func() { close(releaseSecondRename) })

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
		if req.Method == http.MethodPost && req.URL.Query().Has("rename") && strings.HasSuffix(req.URL.Path, "/dirC") {
			rec := httptest.NewRecorder()
			b.ServeHTTP(rec, req)
			secondMovedOnce.Do(func() { close(secondMovedOnServer) })
			<-releaseSecondRename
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
	if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dirA", Path2: "/dirB"}); err != nil {
		t.Fatal(err)
	}
	allowOnce.Do(func() { close(allowServerCreate) })
	<-createdOnServer

	rename2Done := make(chan error, 1)
	go func() {
		_, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/dirB", Path2: "/dirC"})
		rename2Done <- err
	}()
	<-secondMovedOnServer

	// Release OpCreate while /dirB/f is already 404 on the server and renameEpoch
	// has not yet recorded /dirB -> /dirC.
	releaseCreateOnce.Do(func() { close(releaseCreateResp) })
	h := <-openCh
	releaseSecondOnce.Do(func() { close(releaseSecondRename) })
	if rerr := <-rename2Done; rerr != nil {
		t.Fatalf("second rename failed: %v", rerr)
	}
	if h == nil {
		t.Fatal("nil handle")
	}
	defer func() { _ = h.Release(ctx) }()

	werr := h.Write(ctx, 0, []byte("MUST_NOT_DROP"))
	ferr := h.Flush(ctx)
	if werr == nil && ferr == nil {
		t.Fatal("in-flight second move 404 silently detached 0-byte create as unlinked instead of failing closed")
	}
}

func TestAmbiguousRenameFenceGuardsChmodLivePromotionAndFtruncate(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("HELLO_WORLD"))
	st := newRenameTestStack(t, b)

	res, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/f",
		Flags: uint32(syscall.O_RDWR),
		Ino:   101,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := res.Handle
	bh := writebackHandleOf(h)

	// Fence bh during lock acquisition for both fchmod and pathname chmod.
	st.w.testAfterChmodPathLock = func(string) {
		bh.mu.Lock()
		bh.ambiguousRenameFence = true
		bh.mu.Unlock()
	}
	if _, cerr := st.ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/f",
		Handle:  h,
		HasMode: true,
		Mode:    0o600,
	}); cerr == nil {
		t.Fatal("expected in-flight fchmod on fenced handle to fail with EIO")
	}
	st.w.testAfterChmodPathLock = nil

	// Reset fence once, make dirty, then fence during pathname chmod lock wait:
	// pathname chmod must re-resolve /f remotely instead of absorbing onto dead bh.
	bh.mu.Lock()
	bh.ambiguousRenameFence = false
	bh.buf = writebuffer.NewWriteBuffer("/f", 0, 0)
	_, _ = bh.buf.Write(0, []byte("DIRTY"))
	bh.dirty = true
	bh.mu.Unlock()

	fencedOnce := false
	st.w.testAfterChmodPathLock = func(string) {
		if !fencedOnce {
			fencedOnce = true
			bh.mu.Lock()
			bh.ambiguousRenameFence = true
			bh.mu.Unlock()
			st.w.live.CompareAndDelete("/f", bh)
		}
	}
	if _, cerr := st.ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/f",
		HasMode: true,
		Mode:    0o751,
	}); cerr != nil {
		t.Fatalf("pathname chmod over fenced handle failed to fall through to remote /f: %v", cerr)
	}
	st.w.testAfterChmodPathLock = nil
	if node, ok := b.Node("/f"); !ok || node.Mode&0o777 != 0o751 {
		t.Fatalf("expected remote /f mode 0751, got ok=%v node=%+v", ok, node)
	}

	// Open a healthy sibling h2 on /f: dirty fenced bh must NOT block ftruncate on h2,
	// and closing h2 must NOT promote fenced bh back into w.live["/f"].
	res2, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/f",
		Flags: uint32(syscall.O_RDWR),
		Ino:   101,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, terr := st.ch.Dispatch(ctx, &fs.Op{
		Kind:   fs.OpSetAttr,
		Path:   "/f",
		Handle: res2.Handle,
		Ino:    101,
		Size:   5,
	}); terr != nil {
		t.Fatalf("ftruncate on healthy handle blocked by dirty fenced handle: %v", terr)
	}
	_ = res2.Handle.Release(ctx)
	if got := st.w.handleFor("/f"); got == bh {
		t.Fatal("closing healthy handle promoted fenced handle back into w.live")
	}
	_ = h.Release(ctx)
}

func TestReadIdentifiedBoundedMissingResourceIDConsistentAndNo302Download(t *testing.T) {
	ctx := context.Background()
	var objectHits atomic.Int32
	var mode atomic.Value
	mode.Store("classic-200")

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/obj" {
			objectHits.Add(1)
			_, _ = rw.Write([]byte("SECRET_S3_BYTES"))
			return
		}
		switch mode.Load().(string) {
		case "classic-200":
			_, _ = rw.Write([]byte("INLINE"))
		case "redirect-302":
			rw.Header().Set("Location", srv.URL+"/obj")
			rw.WriteHeader(http.StatusFound)
		case "extent":
			rw.Header().Set("X-Dat9-Content-Layout", "extent")
			_ = json.NewEncoder(rw).Encode(client.ExtentReadPlan{Size: 0, Revision: 1})
		}
	}))
	defer srv.Close()

	cl := newTestClient(srv.URL)
	for _, tc := range []string{"classic-200", "redirect-302", "extent"} {
		mode.Store(tc)
		data, resID, tooLarge, err := cl.ReadIdentifiedBoundedCtx(ctx, "/unidentified", 1024)
		if !errors.Is(err, client.ErrMissingResourceID) || data != nil || resID != "" || tooLarge {
			t.Fatalf("mode=%s: got data=%q resID=%q tooLarge=%v err=%v, want ErrMissingResourceID", tc, data, resID, tooLarge, err)
		}
	}
	if got := objectHits.Load(); got != 0 {
		t.Fatalf("expected 0 object-storage downloads when X-Dat9-Resource-ID is missing, got %d", got)
	}
}

func TestBindOpenObjGenRegistersLiveByObjAndRetiresCleanly(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	st := newRenameTestStack(t, b)

	h1 := &bufferingHandle{
		w:              st.w,
		path:           "/co",
		flags:          uint32(syscall.O_RDWR),
		openResourceID: "res-co",
		landed:         true,
		objGen:         st.w.nextObjGen.Add(1),
		buf:            writebuffer.NewWriteBuffer("/co", 0, 0),
	}
	h2 := &bufferingHandle{
		w:              st.w,
		path:           "/co",
		flags:          uint32(syscall.O_RDWR),
		openResourceID: "res-co",
		landed:         true,
		buf:            writebuffer.NewWriteBuffer("/co", 0, 0),
	}
	st.w.track(h1)
	st.w.track(h2)
	st.w.bindOpenObjGen("/co", h2)

	if got := h2.currentObjGen(); got != h1.currentObjGen() || got == 0 {
		t.Fatalf("bindOpenObjGen got objGen=%d, want %d", got, h1.currentObjGen())
	}
	objGen := h1.currentObjGen()
	st.w.regMu.Lock()
	_, inLiveByObj := st.w.liveByObj[objGen][h2]
	st.w.regMu.Unlock()
	if !inLiveByObj {
		t.Fatal("bindOpenObjGen did not register h2 in w.liveByObj")
	}

	_, _ = h1.buf.Write(0, []byte("COOPEN"))
	st.w.propagateSiblingWriteByObj(objGen, h1, 0, []byte("COOPEN"), 1)
	if string(h2.buf.Bytes()) != "COOPEN" {
		t.Fatalf("propagateSiblingWriteByObj missed h2: got %q", h2.buf.Bytes())
	}

	st.w.propagateSiblingDeferredMode(objGen, "/co", h1, 0o640, false)
	if !h2.hasPendingMode {
		t.Fatal("expected h2 pendingMode armed")
	}
	st.w.acknowledgeObjGenStageWithMode(objGen, 11, pendingGenCache, true, 0o640, 12, false, true, h1)
	if h2.adoptedModePutGen != 11 {
		t.Fatalf("acknowledgeObjGenStageWithMode missed h2: adoptedModePutGen=%d", h2.adoptedModePutGen)
	}

	st.w.recordObjLandedSeq(objGen, 77)
	st.w.untrack(h1)
	st.w.objLandedMu.Lock()
	landedSeq := st.w.objLandedSeq[objGen]
	st.w.objLandedMu.Unlock()
	if landedSeq != 77 {
		t.Fatalf("retiring h1 deleted objLandedSeq while h2 still held objGen: got %d", landedSeq)
	}
	st.w.untrack(h2)
	_ = ctx
}

func TestAppendRefreshAndLivePendingModeIgnoreFencedAndForeignIncarnations(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/ap", []byte("NEW_REMOTE"))
	st := newRenameTestStack(t, b)

	oldFenced := &bufferingHandle{
		w:                    st.w,
		path:                 "/ap",
		flags:                uint32(syscall.O_RDWR | syscall.O_APPEND),
		openResourceID:       "res-old-fenced",
		dirty:                true,
		visTrunc:             true,
		mutSeq:               99,
		ambiguousRenameFence: true,
		pendingMode:          0o600,
		hasPendingMode:       true,
		buf:                  writebuffer.NewWriteBuffer("/ap", 0, 0),
	}
	_, _ = oldFenced.buf.Write(0, []byte("FENCED_PREFIX_"))

	oldForeign := &bufferingHandle{
		w:              st.w,
		path:           "/ap",
		flags:          uint32(syscall.O_RDWR | syscall.O_APPEND),
		openResourceID: "res-foreign",
		dirty:          true,
		visTrunc:       true,
		mutSeq:         100,
		pendingMode:    0o611,
		hasPendingMode: true,
		buf:            writebuffer.NewWriteBuffer("/ap", 0, 0),
	}
	_, _ = oldForeign.buf.Write(0, []byte("FOREIGN_PREFIX_"))

	appH := &bufferingHandle{
		w:              st.w,
		path:           "/ap",
		flags:          uint32(syscall.O_WRONLY | syscall.O_APPEND),
		openResourceID: "res-current",
		landed:         true,
		buf:            writebuffer.NewWriteBuffer("/ap", 0, 0),
	}
	for _, h := range []*bufferingHandle{oldFenced, oldForeign, appH} {
		st.w.track(h)
	}
	defer func() {
		for _, h := range []*bufferingHandle{oldFenced, oldForeign, appH} {
			st.w.untrack(h)
		}
	}()

	if got := st.w.newestLiveAppendImage(appH, nil); got != nil {
		t.Fatalf("newestLiveAppendImage adopted fenced/foreign bytes: %q", got)
	}
	if img, ok := st.w.newerVisibleTruncateImage(appH, 1); ok || img != nil {
		t.Fatalf("newerVisibleTruncateImage adopted fenced/foreign truncate: ok=%v img=%q", ok, img)
	}
	if _, _, err := st.w.fenceCheckUnmaterializableAppend(ctx, appH, 999, false, 1); err != nil {
		t.Fatalf("fenceCheckUnmaterializableAppend blocked on fenced/foreign sibling: %v", err)
	}
	if gotMode := st.w.currentModeOfForHandle(ctx, "/ap", appH); gotMode&0o777 == 0o600 || gotMode&0o777 == 0o611 {
		t.Fatalf("currentModeOfForHandle leaked fenced/foreign pendingMode: %04o", gotMode)
	}
	if oldFenced.IsRemoteNamespaceReadable() {
		t.Fatal("fenced handle must not report IsRemoteNamespaceReadable")
	}
}
