package writeback

import (
	"context"
	"syscall"
	"testing"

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
