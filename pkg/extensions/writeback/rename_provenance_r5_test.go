package writeback

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

func TestSamePathReadIsolationAcrossVisibleOwnerCacheAndLiveWriter(t *testing.T) {
	t.Run("visible-owner-replacement-vs-same-object", func(t *testing.T) {
		for _, same := range []bool{true, false} {
			name := "replacement"
			if same {
				name = "same-object"
			}
			t.Run(name, func(t *testing.T) {
				st := newRenameTestStack(t, testbackend.NewBackend())
				reader := &bufferingHandle{
					w:              st.w,
					path:           "/f",
					ino:            12,
					openResourceID: "current",
					landed:         true,
					buf:            writebuffer.NewWriteBuffer("/f", 0, 0),
				}
				writer := &bufferingHandle{
					w:              st.w,
					path:           "/f",
					ino:            0,
					openResourceID: "previous",
					landed:         true,
					dirty:          true,
					flags:          uint32(syscall.O_RDWR),
					buf:            writebuffer.NewWriteBuffer("/f", 0, 0),
				}
				want := "current"
				if same {
					writer.ino = reader.ino
					writer.openResourceID = reader.openResourceID
					want = "writer"
				}
				_, _ = reader.buf.Write(0, []byte("current"))
				reader.buf.ClearDirty()
				_, _ = writer.buf.Write(0, []byte("writer"))
				st.w.track(reader)
				st.w.track(writer)
				defer st.w.untrack(reader)
				defer st.w.untrack(writer)

				buf := make([]byte, 32)
				n, err := reader.Read(context.Background(), 0, buf)
				if err != nil || string(buf[:n]) != want {
					t.Fatalf("Read=%q err=%v want=%q", buf[:n], err, want)
				}
			})
		}
	})

	t.Run("wbcache-fallback-and-live-writer-mutseq-shadowing", func(t *testing.T) {
		ctx := context.Background()
		b := testbackend.NewBackend()
		b.Seed("/f", []byte("REMOTE_CURRENT"))
		st := newRenameTestStack(t, b)

		res, err := st.ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/f",
			Flags: uint32(syscall.O_RDONLY),
			Ino:   30,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res.Handle.Release(ctx) }()
		rbh := writebackHandleOf(res.Handle)

		// Stage a foreign object's cached payload at /f: bufferless O_RDONLY reader
		// must NOT serve OLD_CACHED via wbCache.Get("/f").
		if _, perr := st.w.wbCache.PutCacheLineageWithOrigin(
			"/f", []byte("OLD_CACHED"), 10, staging.PendingOverwrite, 1, 0o644, false, 0, nil, false, false,
			staging.OriginProvenance{ResourceID: "res-foreign-cache"},
		); perr != nil {
			t.Fatal(perr)
		}
		got := make([]byte, 32)
		n, rerr := res.Handle.Read(ctx, 0, got)
		if rerr != nil || string(got[:n]) != "REMOTE_CURRENT" {
			t.Fatalf("bufferless Read served foreign wbCache: got=%q err=%v", got[:n], rerr)
		}
		st.w.wbCache.Remove("/f")

		// Co-register a lower-mutSeq same-object writer and a higher-mutSeq foreign writer:
		// dirtyLiveWriterAtPath must NOT let the higher-mutSeq foreign writer shadow sameWriter.
		sameWriter := &bufferingHandle{
			w:              st.w,
			path:           "/f",
			ino:            30,
			openResourceID: rbh.openResourceID,
			landed:         true,
			dirty:          true,
			mutSeq:         10,
			flags:          uint32(syscall.O_RDWR),
			buf:            writebuffer.NewWriteBuffer("/f", 0, 0),
		}
		_, _ = sameWriter.buf.Write(0, []byte("SAME_WRITER"))
		foreignWriter := &bufferingHandle{
			w:              st.w,
			path:           "/f",
			ino:            0,
			openResourceID: "res-foreign-writer",
			landed:         true,
			dirty:          true,
			mutSeq:         999,
			flags:          uint32(syscall.O_RDWR),
			buf:            writebuffer.NewWriteBuffer("/f", 0, 0),
		}
		_, _ = foreignWriter.buf.Write(0, []byte("FOREIGN_WRITER"))
		st.w.track(sameWriter)
		st.w.track(foreignWriter)
		defer st.w.untrack(sameWriter)
		defer st.w.untrack(foreignWriter)

		n, rerr = res.Handle.Read(ctx, 0, got)
		if rerr != nil || string(got[:n]) != "SAME_WRITER" {
			t.Fatalf("foreign high-mutSeq writer shadowed same-object writer: got=%q err=%v", got[:n], rerr)
		}
	})
}

func TestAdmitFtruncateSamePathForeignHandleIsolation(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("CURRENT_DATA"))
	st := newRenameTestStack(t, b)

	resOwner, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/f",
		Flags: uint32(syscall.O_RDWR),
		Ino:   55,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resOwner.Handle.Release(ctx) }()
	owner := writebackHandleOf(resOwner.Handle)

	foreignDirty := &bufferingHandle{
		w:              st.w,
		path:           "/f",
		openResourceID: "res-foreign-dirty",
		landed:         true,
		dirty:          true,
		flags:          uint32(syscall.O_RDWR),
		buf:            writebuffer.NewWriteBuffer("/f", 0, 0),
	}
	_, _ = foreignDirty.buf.Write(0, []byte("FOREIGN_DIRTY"))

	foreignClean := &bufferingHandle{
		w:              st.w,
		path:           "/f",
		openResourceID: "res-foreign-clean",
		landed:         true,
		flags:          uint32(syscall.O_RDWR),
		buf:            writebuffer.NewWriteBuffer("/f", 0, 0),
	}
	_, _ = foreignClean.buf.Write(0, []byte("FOREIGN_CLEAN"))
	foreignClean.buf.ClearDirty()

	st.w.track(foreignDirty)
	st.w.track(foreignClean)
	defer st.w.untrack(foreignDirty)
	defer st.w.untrack(foreignClean)

	if err := st.w.admitFtruncate(ctx, owner, 55, "/f", 4); err != nil {
		t.Fatalf("admitFtruncate blocked by foreign dirty sibling: %v", err)
	}
	if foreignClean.buf == nil || string(foreignClean.buf.Bytes()) != "FOREIGN_CLEAN" {
		t.Fatalf("admitFtruncate wiped foreign clean sibling buffer: buf=%v", foreignClean.buf)
	}
}

func TestInodeHandlesLockFreeOnStalledSamePathPrimaryAndMismatchedInode(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/a", []byte("hello world"))
	ch, wb := newWritebackStack(t, b)
	wb.SetInodeTable(&fakeInodeTable{
		byPath:  map[string]uint64{"/a": 7},
		aliases: map[uint64][]string{7: {"/a"}},
	})

	res1, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res1.Handle.Release(ctx) }()
	res2, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res2.Handle.Release(ctx) }()
	resRO, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDONLY)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resRO.Handle.Release(ctx) }()

	h1 := writebackHandleOf(res1.Handle)
	h2 := writebackHandleOf(res2.Handle)
	hRO := writebackHandleOf(resRO.Handle)
	if wb.handleFor("/a") != h2 {
		t.Fatalf("expected newest writable handle h2 to lead w.live[/a]")
	}

	// Hold the primary live handle's mutex (stalled hydration on same path).
	h2.mu.Lock()
	enumDone := make(chan []*bufferingHandle, 1)
	go func() {
		enumDone <- wb.inodeHandles(7, "/a")
	}()
	select {
	case list := <-enumDone:
		if len(list) < 2 {
			h2.mu.Unlock()
			t.Fatalf("inodeHandles count = %d, want >= 2", len(list))
		}
	case <-time.After(2 * time.Second):
		h2.mu.Unlock()
		t.Fatal("inodeHandles blocked on stalled primary same-path handle mutex")
	}

	if h1.IsRemoteNamespaceReadable() {
		h2.mu.Unlock()
		t.Fatal("expected IsRemoteNamespaceReadable=false while sibling mutex is held")
	}

	truncDone := make(chan error, 1)
	go func() {
		_, terr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/a", Size: 5, Handle: res1.Handle, Ino: 7})
		truncDone <- terr
	}()
	select {
	case terr := <-truncDone:
		if !errors.Is(terr, syscall.EAGAIN) {
			h2.mu.Unlock()
			t.Fatalf("OpSetAttr under stalled same-path primary = %v, want EAGAIN", terr)
		}
	case <-time.After(5 * time.Second):
		h2.mu.Unlock()
		t.Fatal("OpSetAttr hung on stalled same-path primary handle")
	}

	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 8)
		_, _, rerr := wb.readVisibleSiblingImage(ctx, hRO, 0, buf)
		readDone <- rerr
	}()
	select {
	case rerr := <-readDone:
		if !errors.Is(rerr, syscall.EAGAIN) {
			h2.mu.Unlock()
			t.Fatalf("readVisibleSiblingImage under stalled same-path primary = %v, want EAGAIN", rerr)
		}
	case <-time.After(5 * time.Second):
		h2.mu.Unlock()
		t.Fatal("readVisibleSiblingImage hung on stalled same-path primary handle")
	}
	h2.mu.Unlock()

	// A busy handle with a mismatched non-zero inode at the same path must be
	// filtered out by inodeHandles rather than falling through paths[hpath].
	foreignInoBusy := &bufferingHandle{
		w:              wb,
		path:           "/a",
		ino:            99,
		openResourceID: "foreign-ino-99",
		landed:         true,
		flags:          uint32(syscall.O_RDWR),
	}
	wb.track(foreignInoBusy)
	defer wb.untrack(foreignInoBusy)
	foreignInoBusy.mu.Lock()
	defer foreignInoBusy.mu.Unlock()

	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/a", Size: 5, Handle: res1.Handle, Ino: 7}); err != nil {
		t.Fatalf("ftruncate tripped on busy mismatched-inode handle: %v", err)
	}
}

func TestRenamedDescriptorFtruncateAndNonAliasSiblingIsolation(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("hello world"))
	st := newRenameTestStack(t, b)

	resMoved, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resMoved.Handle.Release(ctx) }()
	if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", HasMode: true, Mode: 0o600}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpRename, Path: "/f", Path2: "/moved"}); err != nil {
		t.Fatal(err)
	}

	// Open dirty and clean replacement handles at "/f" (ino == 0 on create).
	resReplDirty, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/f",
		Flags: uint32(syscall.O_CREAT | syscall.O_RDWR),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resReplDirty.Handle.Release(ctx) }()
	if err := resReplDirty.Handle.Write(ctx, 0, []byte("REPL_DIRTY")); err != nil {
		t.Fatal(err)
	}

	replClean := &bufferingHandle{
		w:      st.w,
		path:   "/f",
		isNew:  true,
		objGen: writebackHandleOf(resReplDirty.Handle).objGen,
		flags:  uint32(syscall.O_RDWR),
		buf:    writebuffer.NewWriteBuffer("/f", 0, 0),
	}
	_, _ = replClean.buf.Write(0, []byte("REPL_CLEAN"))
	replClean.buf.ClearDirty()
	st.w.track(replClean)
	defer st.w.untrack(replClean)

	// Descriptor ftruncate arriving with stale op.Path="/f" after move to "/moved"
	// must target "/moved" and leave "/f" replacement handles untouched.
	sres, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:   fs.OpSetAttr,
		Path:   "/f",
		Handle: resMoved.Handle,
		Size:   5,
		Ino:    41,
	})
	if err != nil {
		t.Fatalf("descriptor ftruncate after rename failed: %v", err)
	}
	if sres.Attr == nil || sres.Attr.Size != 5 || sres.Attr.Mode&0o777 != 0o600 {
		t.Fatalf("descriptor ftruncate attr = %+v, want size=5 mode=0600", sres.Attr)
	}
	if replClean.buf == nil || string(replClean.buf.Bytes()) != "REPL_CLEAN" {
		t.Fatalf("renamed descriptor ftruncate wiped replacement clean buffer: %v", replClean.buf)
	}
	gotMoved := make([]byte, 16)
	n, err := resMoved.Handle.Read(ctx, 0, gotMoved)
	if err != nil || string(gotMoved[:n]) != "hello" {
		t.Fatalf("moved handle read = %q err=%v, want %q", gotMoved[:n], err, "hello")
	}

	// An O_APPEND handle at "/other" must not adopt dirty bytes from "/moved" or "/f".
	resAppend, err := st.ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpCreate,
		Path:  "/other",
		Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_APPEND),
		Mode:  0o644,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resAppend.Handle.Release(ctx) }()
	if err := resAppend.Handle.Write(ctx, 0, []byte("OWN")); err != nil {
		t.Fatal(err)
	}
	abh := writebackHandleOf(resAppend.Handle)
	if got := string(abh.buf.Bytes()); got != "OWN" {
		t.Fatalf("O_APPEND adopted unrelated cross-path buffer: got=%q want=%q", got, "OWN")
	}
}

func TestBindExistingOpenPostWindowDirtySizeOnWritableHardlinkAndOCreat(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/f", []byte("hello world"))
	b.Seed("/alias", []byte("hello world"))
	ch, wb := newWritebackStack(t, b)
	wb.SetInodeTable(&fakeInodeTable{
		byPath:  map[string]uint64{"/f": 7, "/alias": 7},
		aliases: map[uint64][]string{7: {"/f", "/alias"}},
	})

	resW, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resW.Handle.Release(ctx) }()
	if _, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Size: 5, Handle: resW.Handle, Ino: 7}); err != nil {
		t.Fatal(err)
	}

	openSpecs := []struct {
		name  string
		path  string
		flags uint32
	}{
		{"same-path-writable", "/f", uint32(syscall.O_RDWR)},
		{"same-path-ocreat-existing", "/f", uint32(syscall.O_CREAT | syscall.O_RDWR)},
		{"hardlink-rdonly", "/alias", uint32(syscall.O_RDONLY)},
		{"hardlink-writable", "/alias", uint32(syscall.O_RDWR)},
	}
	for _, tc := range openSpecs {
		res, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: tc.path, Flags: tc.flags, Mode: 0o644})
		if err != nil {
			t.Fatalf("%s open: %v", tc.name, err)
		}
		if res.Attr == nil || res.Attr.Size != 5 || res.Attr.Rev != 0 {
			_ = res.Handle.Release(ctx)
			t.Fatalf("%s open attr = %+v, want Size=5 Rev=0", tc.name, res.Attr)
		}
		_ = res.Handle.Release(ctx)
	}
}

func TestForeignPendingChmodAndFencedHandlePostCommitIsolation(t *testing.T) {
	ctx := context.Background()
	b := testbackend.NewBackend()
	b.Seed("/a", []byte("NEW_A"))
	st := newRenameTestStack(t, b)

	// Prior incarnation ("res-old") left a PendingChmod(0700) in wbCache["/a"].
	putGen, ok, err := st.w.wbCache.InstallPendingChmodWithRevAndOrigin(
		"/a", 1, 5, 0o700, 0, staging.OriginProvenance{ResourceID: "res-old"},
	)
	if err != nil || !ok {
		t.Fatalf("InstallPendingChmodWithRevAndOrigin: gen=%d ok=%v err=%v", putGen, ok, err)
	}

	// Clean replacement handle on "/a" (current remote ResourceID != "res-old")
	// must NOT adopt, apply, or delete "res-old"'s PendingChmod on Flush/Sync/Release.
	resRepl, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/a", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	replBH := writebackHandleOf(resRepl.Handle)
	if replBH.needsSyncCacheSettlement("/a") {
		t.Fatal("replacement handle unexpectedly claimed foreign PendingChmod for sync settlement")
	}
	if err := resRepl.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush on clean replacement handle: %v", err)
	}
	if err := resRepl.Handle.Sync(ctx); err != nil {
		t.Fatalf("Sync on clean replacement handle: %v", err)
	}
	if err := resRepl.Handle.Release(ctx); err != nil {
		t.Fatalf("Release on clean replacement handle: %v", err)
	}
	meta, stillThere := st.w.wbCache.GetMeta("/a")
	if !stillThere || meta == nil || meta.Kind != staging.PendingChmod || meta.PutGen() != putGen {
		t.Fatalf("foreign PendingChmod was consumed by replacement handle: ok=%v meta=%+v", stillThere, meta)
	}
	if node, ok := b.Node("/a"); !ok || node.Mode&0o777 != 0o644 {
		t.Fatalf("remote /a mode mutated by foreign PendingChmod: node=%+v", node)
	}

	// Unlanded O_CREAT handle at "/b" must also ignore a prior PendingChmod at "/b".
	genB, ok, err := st.w.wbCache.InstallPendingChmodWithRevAndOrigin(
		"/b", 1, 3, 0o750, 0, staging.OriginProvenance{ResourceID: "res-old-b"},
	)
	if err != nil || !ok {
		t.Fatalf("InstallPendingChmodWithRevAndOrigin /b: %v", err)
	}
	unlanded := &bufferingHandle{
		w:            st.w,
		path:         "/b",
		isNew:        true,
		objGen:       st.w.nextObjGen.Add(1),
		lazyBirthGen: 777,
		flags:        uint32(syscall.O_CREAT | syscall.O_RDWR),
	}
	if unlanded.needsSyncCacheSettlement("/b") {
		t.Fatal("unlanded isNew handle claimed foreign PendingChmod")
	}
	if err := unlanded.retryPostCommitMode(ctx, true, false); err != nil {
		t.Fatalf("unlanded retryPostCommitMode: %v", err)
	}
	if metaB, ok := st.w.wbCache.GetMeta("/b"); !ok || metaB == nil || metaB.PutGen() != genB {
		t.Fatalf("unlanded handle consumed foreign PendingChmod at /b: ok=%v meta=%+v", ok, metaB)
	}

	// Fenced handle on "/a" with matching ResourceID must fail closed with EIO on
	// sync retry and never apply or remove the PendingChmod.
	fenced := &bufferingHandle{
		w:                    st.w,
		path:                 "/a",
		openResourceID:       "res-old",
		landed:               true,
		ambiguousRenameFence: true,
		flags:                uint32(syscall.O_RDWR),
	}
	if fenced.needsSyncCacheSettlement("/a") || fenced.matchesCacheObligation(meta) {
		t.Fatal("fenced handle matched cache obligation or sync settlement")
	}
	var se *fs.StatusError
	if err := fenced.retryPostCommitMode(ctx, true, false); !errors.As(err, &se) || syscall.Errno(se.Status) != syscall.EIO {
		t.Fatalf("fenced retryPostCommitMode(sync=true) = %v, want StatusError(EIO)", err)
	}
	if metaAfter, ok := st.w.wbCache.GetMeta("/a"); !ok || metaAfter == nil || metaAfter.PutGen() != putGen {
		t.Fatalf("fenced handle removed PendingChmod: ok=%v meta=%+v", ok, metaAfter)
	}

	// If ambiguousRenameFence trips mid-reconcilePostCommitMode / applyPostCommitMode
	// on a handle carrying unsettled mode obligations, reconcilePostCommitMode must
	// fail closed with StatusError(EIO) rather than returning nil.
	midFenced := &bufferingHandle{
		w:                    st.w,
		path:                 "/a",
		openResourceID:       "res-old",
		landed:               true,
		hasPendingMode:       true,
		pendingMode:          0o700,
		ambiguousRenameFence: true,
		flags:                uint32(syscall.O_RDWR),
	}
	snap := postCommitModeSnap{
		commitPath:    "/a",
		commitMode:    0o700,
		hasCommitMode: true,
	}
	se = nil
	if rerr := midFenced.reconcilePostCommitMode(ctx, 5, snap, false); !errors.As(rerr, &se) || syscall.Errno(se.Status) != syscall.EIO {
		t.Fatalf("fenced reconcilePostCommitMode = %v, want StatusError(EIO)", rerr)
	}
	se = nil
	if _, _, _, aerr := midFenced.applyPostCommitMode(ctx, snap, false, 0, 0); !errors.As(aerr, &se) || syscall.Errno(se.Status) != syscall.EIO {
		t.Fatalf("fenced applyPostCommitMode = %v, want StatusError(EIO)", aerr)
	}
	if node, ok := b.Node("/a"); !ok || node.Mode&0o777 != 0o644 {
		t.Fatalf("fenced reconcilePostCommitMode mutated remote /a mode: %+v", node)
	}
}

func TestGetAttrReplacementDirtyIsolationAppendStalledUnrelatedAndBusyOpenRev(t *testing.T) {
	ctx := context.Background()

	t.Run("getattr-replacement-ignores-old-dirty-handle", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/f", []byte("new"))
		st := newRenameTestStack(t, b)
		oldDirty := &bufferingHandle{
			w:              st.w,
			path:           "/f",
			openResourceID: "old-file",
			dirty:          true,
			landed:         true,
			flags:          uint32(syscall.O_RDWR),
			buf:            writebuffer.NewWriteBuffer("/f", 0, 0),
		}
		_, _ = oldDirty.buf.Write(0, []byte("old payload"))
		st.w.track(oldDirty)
		defer st.w.untrack(oldDirty)

		// Even before opening the replacement, GetAttr matches remote ResourceID.
		preStat, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/f"})
		if err != nil || preStat.Attr == nil || preStat.Attr.Size != 3 {
			t.Fatalf("pre-open GetAttr = %+v err=%v, want Size=3", preStat.Attr, err)
		}

		opened, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = opened.Handle.Release(ctx) }()
		if opened.Attr == nil || opened.Attr.Size != 3 {
			t.Fatalf("open attr = %+v, want Size=3", opened.Attr)
		}
		res, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: "/f"})
		if err != nil || res.Attr == nil || res.Attr.Size != 3 {
			t.Fatalf("post-open GetAttr = %+v err=%v, want Size=3", res.Attr, err)
		}
	})

	t.Run("ocreat-append-does-not-lock-stalled-unrelated-path", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/unrelated", []byte("seed"))
		st := newRenameTestStack(t, b)

		resUnrel, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/unrelated", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resUnrel.Handle.Release(ctx) }()
		unrelBH := writebackHandleOf(resUnrel.Handle)
		unrelBH.mu.Lock()
		defer unrelBH.mu.Unlock()

		resLog, err := st.ch.Dispatch(ctx, &fs.Op{
			Kind:  fs.OpCreate,
			Path:  "/log",
			Flags: uint32(syscall.O_CREAT | syscall.O_WRONLY | syscall.O_APPEND),
			Mode:  0o644,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resLog.Handle.Release(ctx) }()
		if logBH := writebackHandleOf(resLog.Handle); logBH.objGen == 0 {
			t.Fatal("expected non-zero objGen on O_CREAT|O_APPEND handle")
		}

		done := make(chan error, 1)
		go func() {
			done <- resLog.Handle.Write(ctx, 0, []byte("entry\n"))
		}()
		select {
		case werr := <-done:
			if werr != nil {
				t.Fatalf("O_CREAT|O_APPEND write failed: %v", werr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("O_CREAT|O_APPEND hung on stalled unrelated path handle mutex")
		}
	})

	t.Run("busy-sibling-open-timeout-zeroes-rev", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/busy", []byte("hello world"))
		b.Seed("/busy-alias", []byte("hello world"))
		ch, wb := newWritebackStack(t, b)
		wb.SetInodeTable(&fakeInodeTable{
			byPath:  map[string]uint64{"/busy": 19, "/busy-alias": 19},
			aliases: map[uint64][]string{19: {"/busy", "/busy-alias"}},
		})

		res1, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/busy", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res1.Handle.Release(ctx) }()
		resMid, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/busy", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resMid.Handle.Release(ctx) }()
		bh1 := writebackHandleOf(res1.Handle)
		bh1.mu.Lock()

		for _, tc := range []struct {
			name  string
			path  string
			flags uint32
		}{
			{"same-path-coopen-writable", "/busy", uint32(syscall.O_RDWR)},
			{"hardlink-rdonly", "/busy-alias", uint32(syscall.O_RDONLY)},
			{"hardlink-writable", "/busy-alias", uint32(syscall.O_RDWR)},
		} {
			openResCh := make(chan fs.Result, 1)
			openErrCh := make(chan error, 1)
			go func() {
				r, oerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: tc.path, Flags: tc.flags})
				openResCh <- r
				openErrCh <- oerr
			}()
			var r2 fs.Result
			select {
			case r2 = <-openResCh:
				if oerr := <-openErrCh; oerr != nil {
					bh1.mu.Unlock()
					t.Fatalf("%s open under busy sibling: %v", tc.name, oerr)
				}
			case <-time.After(5 * time.Second):
				bh1.mu.Unlock()
				t.Fatalf("%s open hung on busy sibling", tc.name)
			}
			if r2.Attr == nil || r2.Attr.Rev != 0 {
				bh1.mu.Unlock()
				_ = r2.Handle.Release(ctx)
				t.Fatalf("%s open attr under busy sibling = %+v, want Rev=0", tc.name, r2.Attr)
			}
			defer func(h fs.Handle) { _ = h.Release(ctx) }(r2.Handle)
		}
		bh1.mu.Unlock()
	})

	t.Run("busy-registered-objgen-owner-still-binds-reopen-and-shares-writes", func(t *testing.T) {
		b := testbackend.NewBackend()
		b.Seed("/f", []byte("base"))
		st := newRenameTestStack(t, b)

		first, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDWR)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = first.Handle.Release(ctx) }()
		h1 := writebackHandleOf(first.Handle)
		// Model a landed creator handle retaining its assigned objGen in w.liveByObj.
		st.w.untrack(h1)
		gen := st.w.nextObjGen.Add(1)
		h1.objGen = gen
		st.w.track(h1)

		// Hold h1.mu past samePathDirtyWaitTimeout while a second O_RDWR open runs:
		// bindOpenObjGen must wait out the busy candidate rather than folding busy
		// into "no match" and permanently dropping objGen binding.
		h1.mu.Lock()
		unlocked := make(chan struct{})
		go func() {
			time.Sleep(350 * time.Millisecond)
			h1.mu.Unlock()
			close(unlocked)
		}()
		second, err := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDWR)})
		<-unlocked
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = second.Handle.Release(ctx) }()

		h2 := writebackHandleOf(second.Handle)
		if got := h2.currentObjGen(); got != gen {
			t.Fatalf("reopened handle objGen = %d, want %d", got, gen)
		}
		if err := second.Handle.Write(ctx, 0, []byte("base")); err != nil {
			t.Fatal(err)
		}
		st.w.propagateSiblingWriteByObj(gen, h1, 0, []byte("next"), 1)
		buf := make([]byte, 4)
		n, err := second.Handle.Read(ctx, 0, buf)
		if err != nil || string(buf[:n]) != "next" {
			t.Fatalf("after propagateSiblingWriteByObj read = (%q, %v), want next", string(buf[:n]), err)
		}

		// When an unlocked sibling in w.liveByObj[gen] is already available at /f
		// (h2), a subsequent writable reopen binds gen immediately via the
		// non-blocking TryLock pass without blocking indefinitely on stalled h1.
		h1.mu.Lock()
		thirdCh := make(chan fs.Result, 1)
		thirdErrCh := make(chan error, 1)
		go func() {
			r, oerr := st.ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/f", Flags: uint32(syscall.O_RDWR)})
			thirdCh <- r
			thirdErrCh <- oerr
		}()
		var third fs.Result
		select {
		case third = <-thirdCh:
			if oerr := <-thirdErrCh; oerr != nil {
				h1.mu.Unlock()
				t.Fatalf("third open failed: %v", oerr)
			}
		case <-time.After(2 * time.Second):
			h1.mu.Unlock()
			t.Fatal("third open hung despite unlocked w.liveByObj sibling")
		}
		h1.mu.Unlock()
		defer func() { _ = third.Handle.Release(ctx) }()
		if third.Attr == nil || third.Attr.Rev != 0 {
			t.Fatalf("third open attr under busy sibling = %+v, want Rev=0", third.Attr)
		}
		if got := writebackHandleOf(third.Handle).currentObjGen(); got != gen {
			t.Fatalf("third handle objGen = %d, want %d", got, gen)
		}
	})
}
