package writeback

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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
)

type countingExtentOpener struct {
	tryClaimCalls atomic.Int32
}

func (c *countingExtentOpener) OpenExisting(context.Context, string, uint32, string, int64, fs.Caller) (fs.Handle, bool, error) {
	return nil, false, nil
}

func (c *countingExtentOpener) TryClaimExistingOpen(context.Context, *fs.Op) (fs.Result, bool, error) {
	c.tryClaimCalls.Add(1)
	return fs.Result{}, false, nil
}

// TestCleanOpenSkipsRedundantExtentReprobe verifies that writeback does not
// call ExtentOpener.TryClaimExistingOpen on an ordinary open when writeback
// did not wait on an in-flight commit or observe a recent promotion.
func TestCleanOpenSkipsRedundantExtentReprobe(t *testing.T) {
	b := testbackend.NewBackend()
	b.Seed("/f.txt", []byte("hello"))
	ts := httptest.NewServer(b)
	defer ts.Close()

	cl := client.New(ts.URL, "")
	opener := &countingExtentOpener{}
	wb, err := New(Options{
		Policy:         PolicyWriteBack,
		Client:         cl,
		ExtentTakeover: true,
		ExtentOpener:   opener,
	})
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
		Kind:     fs.OpCreate,
		Path:     "/f.txt",
		Flags:    uint32(syscall.O_RDONLY),
		Kernel:   &gofuse.OpenIn{},
		OpenAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 5, Rev: 1},
	})
	if err != nil || res.Handle == nil {
		t.Fatalf("open: res=%+v err=%v", res, err)
	}
	_ = res.Handle.Release(ctx)

	if got := opener.tryClaimCalls.Load(); got != 0 {
		t.Fatalf("TryClaimExistingOpen calls on clean open = %d, want 0", got)
	}

	// After a recorded promotion, the open must re-check extent layout.
	wb.notePromoted("/f.txt")
	res2, err := ch.Dispatch(ctx, &fs.Op{
		Kind:     fs.OpCreate,
		Path:     "/f.txt",
		Flags:    uint32(syscall.O_RDONLY),
		Kernel:   &gofuse.OpenIn{},
		OpenAttr: &fs.Attr{Kind: fs.KindFile, Mode: 0o644, Size: 5, Rev: 1},
	})
	if err != nil || res2.Handle == nil {
		t.Fatalf("post-promotion open: res=%+v err=%v", res2, err)
	}
	_ = res2.Handle.Release(ctx)

	if got := opener.tryClaimCalls.Load(); got != 1 {
		t.Fatalf("TryClaimExistingOpen calls after promotion = %d, want 1", got)
	}
}

// TestExclusiveCreatePlanB1SessionDirRules verifies Plan B1:
//   - non-.lock O_CREAT|O_EXCL inside a session-created dir uses PendingNew
//     with zero synchronous POST ?create or HEAD;
//   - duplicate local O_CREAT|O_EXCL still returns EEXIST;
//   - *.lock files, O_SYNC opens, and pre-existing directories always keep
//     synchronous server arbitration.
func TestExclusiveCreatePlanB1SessionDirRules(t *testing.T) {
	b := testbackend.NewBackend()
	b.SeedDir("/sess", 0o755)
	b.SeedDir("/existing", 0o755)
	b.Seed("/existing/taken.txt", []byte("remote"))
	b.Seed("/sess/foreign.lock", []byte("locked"))

	var heads, creates atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			heads.Add(1)
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("create") {
			creates.Add(1)
		}
		b.ServeHTTP(w, r)
	}))
	defer ts.Close()

	cl := client.New(ts.URL, "")
	dc := dircache.NewNamespaceCache(10*time.Second, time.Second, 1000)
	dc.MarkSessionCreatedDir("/sess")

	wb, err := New(Options{
		Policy: PolicyWriteBack,
		Client: cl,
	})
	if err != nil {
		t.Fatal(err)
	}
	wb.SetNamespaceCache(dc)
	terminal, err := core.New(cl, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	terminal.Attach(dc)
	ch, err := fs.NewChain(wb, terminal)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. Ordinary file in a session-created dir: zero HEADs, zero POST ?create.
	res, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/sess/a.txt",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
	})
	if err != nil || res.Handle == nil {
		t.Fatalf("create /sess/a.txt: res=%+v err=%v", res, err)
	}
	if heads.Load() != 0 || creates.Load() != 0 {
		t.Fatalf("session-dir O_EXCL remote calls: HEAD=%d POST?create=%d, want 0/0", heads.Load(), creates.Load())
	}

	// 2. Duplicate O_EXCL against the live unlanded create returns EEXIST locally.
	if _, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/sess/a.txt",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
	}); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("duplicate O_EXCL = %v, want EEXIST", err)
	}
	if err := res.Handle.Write(ctx, 0, []byte("hello")); err != nil {
		t.Fatalf("write /sess/a.txt: %v", err)
	}
	if err := res.Handle.Release(ctx); err != nil {
		t.Fatalf("release /sess/a.txt: %v", err)
	}
	if node, ok := b.Node("/sess/a.txt"); !ok || string(node.Data) != "hello" {
		t.Fatalf("remote /sess/a.txt = (%q, %v), want (hello, true)", node.Data, ok)
	}

	// 3. *.lock inside session-created dir MUST still arbitrate on the server.
	createsBefore := creates.Load()
	if _, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/sess/foreign.lock",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
	}); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("O_EXCL on /sess/foreign.lock = %v, want EEXIST", err)
	}
	if creates.Load() <= createsBefore {
		t.Fatalf("lockfile O_EXCL did not send POST ?create (%d -> %d)", createsBefore, creates.Load())
	}

	// 4. O_SYNC inside session-created dir MUST still arbitrate on the server.
	createsBefore = creates.Load()
	syncRes, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/sess/sync.txt",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL | syscall.O_SYNC),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
	})
	if err != nil {
		t.Fatalf("O_SYNC O_EXCL /sess/sync.txt: %v", err)
	}
	_ = syncRes.Handle.Release(ctx)
	if creates.Load() <= createsBefore {
		t.Fatalf("O_SYNC O_EXCL did not send POST ?create (%d -> %d)", createsBefore, creates.Load())
	}

	// 5. Pre-existing directory MUST still arbitrate on the server.
	if _, err := ch.Dispatch(ctx, &fs.Op{
		Kind:    fs.OpCreate,
		Path:    "/existing/taken.txt",
		Flags:   uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL),
		Mode:    0o644,
		HasMode: true,
		Kernel:  &gofuse.CreateIn{},
	}); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("O_EXCL in pre-existing dir = %v, want EEXIST", err)
	}
}
