package writeback

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/writebuffer"
)

func TestClosedHandleSkippedBySetAttrGetAttrAndPendingListAttr(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	payload := make([]byte, 88)
	for i := range payload {
		payload[i] = byte('a' + (i % 26))
	}

	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/obj.bin",
		Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:    0o664,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("OpCreate: %v", err)
	}
	if err := res.Handle.Write(ctx, 0, payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := res.Handle.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Simulate the Release race window where h is still reachable via
	// w.handleFor(path), its buffer was discarded during close, and its
	// 88-byte image is already staged in wbCache / Staging.Pending.
	bh := writebackHandleOf(res.Handle)
	if bh == nil {
		t.Fatal("expected *bufferingHandle")
	}
	bh.mu.Lock()
	bh.closed = true
	bh.baseSize = 0
	writebuffer.Discard(&bh.buf)
	bh.mu.Unlock()
	t.Cleanup(func() {
		wb.untrackAndLast(bh)
	})

	// 1. Pure-timestamp OpSetAttr (utimensat) must skip the closed handle and
	// return the staged 88-byte size, never 0.
	setRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:  fs.OpSetAttr,
		Path:  "/obj.bin",
		Size:  -1,
		Mtime: time.Unix(1700000000, 0),
	})
	if err != nil {
		t.Fatalf("OpSetAttr(mtime): %v", err)
	}
	if setRes.Attr == nil || setRes.Attr.Size != int64(len(payload)) {
		t.Errorf("OpSetAttr(mtime) attr = %+v, want Size=%d", setRes.Attr, len(payload))
	}

	// 2. OpGetAttr and OpLookup must skip the closed handle and report 88 bytes.
	for _, kind := range []fs.OpKind{fs.OpGetAttr, fs.OpLookup} {
		getRes, gerr := ch.Dispatch(ctx, &fs.Op{Kind: kind, Path: "/obj.bin"})
		if gerr != nil {
			t.Fatalf("%v: %v", kind, gerr)
		}
		if getRes.Attr == nil || getRes.Attr.Size != int64(len(payload)) {
			t.Errorf("%v attr = %+v, want Size=%d", kind, getRes.Attr, len(payload))
		}
	}

	// 3. pendingListAttr must also read staged size (88) safely without touching
	// the closed handle.
	if sz, _, _, ok := wb.pendingListAttr("/obj.bin"); !ok || sz != int64(len(payload)) {
		t.Errorf("pendingListAttr = (size=%d, ok=%v), want (%d, true)", sz, ok, len(payload))
	}

	// 4. Pathname chmod must skip the closed handle, journal 0444 onto staged
	// metadata, and report the true 88-byte size.
	chmodRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/obj.bin",
		Size:    -1,
		Mode:    0o444,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("OpSetAttr(chmod): %v", err)
	}
	if chmodRes.Attr == nil || chmodRes.Attr.Size != int64(len(payload)) || chmodRes.Attr.Mode&0o777 != 0o444 {
		t.Errorf("OpSetAttr(chmod) attr = %+v, want Size=%d Mode=0444", chmodRes.Attr, len(payload))
	}
}

func TestConcurrentReleaseAndUtimensatNeverReturnsZeroSize(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	payload := make([]byte, 88)
	for i := range payload {
		payload[i] = byte('0' + (i % 10))
	}

	for i := range 100 {
		p := fmt.Sprintf("/git-obj-%03d", i)
		res, err := ch.Dispatch(ctx, &fs.Op{
			Kind:    fs.OpCreate,
			Path:    p,
			Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:    0o664,
			HasMode: true,
		})
		if err != nil {
			t.Fatalf("iter %d OpCreate: %v", i, err)
		}
		if err := res.Handle.Write(ctx, 0, payload); err != nil {
			t.Fatalf("iter %d Write: %v", i, err)
		}
		if err := res.Handle.Flush(ctx); err != nil {
			t.Fatalf("iter %d Flush: %v", i, err)
		}

		// Mirror Linux FUSE: async Release races userspace utimensat + stat.
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(3)
		var setSize, getSize int64
		var setErr, getErr error
		go func() {
			defer wg.Done()
			<-start
			_ = res.Handle.Release(ctx)
		}()
		go func() {
			defer wg.Done()
			<-start
			sres, serr := ch.Dispatch(ctx, &fs.Op{
				Kind:  fs.OpSetAttr,
				Path:  p,
				Size:  -1,
				Mtime: time.Unix(1700000000, 0),
			})
			setErr = serr
			if sres.Attr != nil {
				setSize = sres.Attr.Size
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			gres, gerr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpGetAttr, Path: p})
			getErr = gerr
			if gres.Attr != nil {
				getSize = gres.Attr.Size
			}
		}()
		close(start)
		wg.Wait()

		if setErr != nil {
			t.Errorf("iter %d OpSetAttr(mtime): %v", i, setErr)
		} else if setSize != int64(len(payload)) {
			t.Errorf("iter %d OpSetAttr(mtime) returned Size=%d, want %d", i, setSize, len(payload))
		}
		if getErr != nil {
			t.Errorf("iter %d OpGetAttr: %v", i, getErr)
		} else if getSize != int64(len(payload)) {
			t.Errorf("iter %d OpGetAttr returned Size=%d, want %d", i, getSize, len(payload))
		}
	}

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
}

func TestConcurrentReleaseAndPathnameChmodPreservesModeAndSize(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	payload := []byte("loose-object-payload-for-chmod-release-race")

	for i := range 50 {
		p := fmt.Sprintf("/chmod-race-%03d", i)
		res, err := ch.Dispatch(ctx, &fs.Op{
			Kind:    fs.OpCreate,
			Path:    p,
			Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
			Mode:    0o664,
			HasMode: true,
		})
		if err != nil {
			t.Fatalf("iter %d OpCreate: %v", i, err)
		}
		if err := res.Handle.Write(ctx, 0, payload); err != nil {
			t.Fatalf("iter %d Write: %v", i, err)
		}
		if err := res.Handle.Flush(ctx); err != nil {
			t.Fatalf("iter %d Flush: %v", i, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		var chmodSize int64
		var chmodMode uint32
		var chmodErr error
		go func() {
			defer wg.Done()
			<-start
			_ = res.Handle.Release(ctx)
		}()
		go func() {
			defer wg.Done()
			<-start
			sres, serr := ch.Dispatch(ctx, &fs.Op{
				Kind:    fs.OpSetAttr,
				Path:    p,
				Size:    -1,
				Mode:    0o444,
				HasMode: true,
			})
			chmodErr = serr
			if sres.Attr != nil {
				chmodSize = sres.Attr.Size
				chmodMode = sres.Attr.Mode & 0o777
			}
		}()
		close(start)
		wg.Wait()

		if chmodErr != nil {
			t.Errorf("iter %d OpSetAttr(chmod): %v", i, chmodErr)
		} else if chmodSize != int64(len(payload)) || chmodMode != 0o444 {
			t.Errorf("iter %d OpSetAttr(chmod) = (size=%d, mode=%o), want (%d, 0444)", i, chmodSize, chmodMode, len(payload))
		}
	}

	if err := wb.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	for i := range 50 {
		p := fmt.Sprintf("/chmod-race-%03d", i)
		node, ok := b.Node(p)
		if !ok {
			t.Errorf("%s missing on remote after Drain", p)
			continue
		}
		if len(node.Data) != len(payload) {
			t.Errorf("%s remote len = %d, want %d", p, len(node.Data), len(payload))
		}
		if node.Mode&0o777 != 0o444 {
			t.Errorf("%s remote mode = %o, want 0444", p, node.Mode&0o777)
		}
	}
}

func TestPathnameTruncateRechecksLiveDirtySiblingAfterReleaseWait(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/sib.txt", []byte("seed"))
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	_, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	// Handle A opens and writes 6 unflushed bytes.
	resA, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/sib.txt", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatalf("open A: %v", err)
	}
	if err := resA.Handle.Write(ctx, 0, []byte("abcdef")); err != nil {
		t.Fatalf("write A: %v", err)
	}
	// Handle B opens cleanly afterward and now owns w.live["/sib.txt"].
	resB, err := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpCreate, Path: "/sib.txt", Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatalf("open B: %v", err)
	}

	// Simulate B mid-Release while pathname truncate(2) runs: waitReleaseDone
	// must wait for B's untrackAndLast to promote A and then run admitFtruncate
	// against A rather than falling through to a remote truncate.
	bhB := writebackHandleOf(resB.Handle)
	if bhB == nil {
		t.Fatal("expected *bufferingHandle for B")
	}
	bhB.mu.Lock()
	bhB.releasing = true
	bhB.releaseDone = make(chan struct{})
	bhB.mu.Unlock()

	truncDone := make(chan error, 1)
	go func() {
		_, terr := ch.Dispatch(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/sib.txt", Size: 2})
		truncDone <- terr
	}()

	// Release B asynchronously: once untrackAndLast promotes A and closes
	// releaseDone, truncate must complete against A.
	time.Sleep(20 * time.Millisecond)
	if err := resB.Handle.Release(ctx); err != nil {
		t.Fatalf("release B: %v", err)
	}
	if err := <-truncDone; err != nil {
		t.Fatalf("pathname truncate(2): %v", err)
	}

	buf := make([]byte, 8)
	n, err := resA.Handle.Read(ctx, 0, buf)
	if err != nil {
		t.Fatalf("read A after truncate: %v", err)
	}
	if got := string(buf[:n]); got != "ab" {
		t.Errorf("live sibling A read = %q, want %q", got, "ab")
	}
	if err := resA.Handle.Release(ctx); err != nil {
		t.Fatalf("release A: %v", err)
	}
}

func TestPathnameChmodWaitReleaseRespectsContextCancel(t *testing.T) {
	b := testbackend.NewBackend()
	ts := httptest.NewServer(http.HandlerFunc(b.ServeHTTP))
	t.Cleanup(ts.Close)

	cl := client.New(ts.URL, "")
	wb, ch := newExclusiveAppendTestChain(t, cl, PolicyWriteBack)
	ctx := context.Background()

	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/cancel.txt",
		Flags:   uint32(syscall.O_CREAT | syscall.O_EXCL | syscall.O_WRONLY),
		Mode:    0o644,
		HasMode: true,
	})
	if err != nil {
		t.Fatalf("OpCreate: %v", err)
	}
	bh := writebackHandleOf(res.Handle)
	if bh == nil {
		t.Fatal("expected *bufferingHandle")
	}
	done := make(chan struct{})
	bh.mu.Lock()
	bh.releasing = true
	bh.releaseDone = done
	bh.mu.Unlock()
	t.Cleanup(func() {
		close(done)
		wb.untrackAndLast(bh)
	})

	cctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	_, err = ch.Dispatch(cctx, &fs.Op{
		Kind:    fs.OpSetAttr,
		Path:    "/cancel.txt",
		Size:    -1,
		Mode:    0o444,
		HasMode: true,
	})
	if err == nil {
		t.Fatal("expected cancellation error while release is blocked, got nil")
	}
}
