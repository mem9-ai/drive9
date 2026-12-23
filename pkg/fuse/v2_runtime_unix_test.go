//go:build !windows

package fuse

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestV2RuntimeControlServerAndViewSwitchPrepare(t *testing.T) {
	ctx := context.Background()
	runtimeDir, err := os.MkdirTemp("/tmp", "d9v2rt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(runtimeDir) })
	t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
	t.Setenv("TMPDIR", runtimeDir)

	srv := newV2MockMetaServer(t)
	cl := client.New(srv.srv.URL, "test-key")
	mp := t.TempDir()
	cfg := MountConfig{
		Server:       srv.srv.URL,
		APIKey:       "test-key",
		MountPoint:   mp,
		CacheDir:     t.TempDir(),
		WritePolicy:  "writeback",
		SyncMode:     "strict",
		Exclusive:    true,
		DefaultOwner: &Owner{UID: 1000, GID: 1000},
	}

	rt, err := buildViewRuntime(cfg, cl, "/", "v2-ctrl-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("buildViewRuntime: %v", err)
	}
	v2, ok := rt.runtimeFS().(*v2RuntimeFS)
	if !ok {
		t.Fatalf("expected *v2RuntimeFS, got %T", rt.runtimeFS())
	}
	v2.Init2(ctx)
	if err := v2.StartErr(); err != nil {
		t.Fatalf("Init2: %v", err)
	}
	t.Cleanup(func() { _ = rt.stop(context.Background()) })

	// Verify control server status + drain against v2RuntimeFS.
	ctrl, err := startMountControlServer(mp, "", v2)
	if err != nil {
		t.Fatalf("startMountControlServer: %v", err)
	}
	t.Cleanup(ctrl.Close)

	status, err := mountcontrol.RequestStatus(ctx, ctrl.SocketPath(), 2*time.Second)
	if err != nil {
		t.Fatalf("RequestStatus: %v", err)
	}
	if !status.OK || status.RemoteRoot != "/" || status.Layer == nil || *status.Layer != "" {
		t.Fatalf("unexpected status: %+v", status)
	}

	drainResp, err := mountcontrol.RequestDrain(ctx, ctrl.SocketPath(), 2*time.Second)
	if err != nil {
		t.Fatalf("RequestDrain: %v", err)
	}
	if !drainResp.OK {
		t.Fatalf("expected OK drain over control socket, got %+v", drainResp)
	}

	// Verify viewRequestFS.prepareViewSwitch gates open handles (EBUSY) and
	// succeeds cleanly once handles are released and kernel lookup refs forgotten.
	adapter := &viewRequestFS{inner: v2}
	adapter.selected.Store(&viewRequestTarget{fs: v2, generation: 1})

	caller := gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}, Pid: 7}
	var cout gofuse.CreateOut
	if st := adapter.Create(nil, &gofuse.CreateIn{
		InHeader: gofuse.InHeader{NodeId: 1, Caller: caller},
		Mode:     0o644,
		Flags:    uint32(syscall.O_RDWR | syscall.O_CREAT),
	}, "switch-check.txt", &cout); st != gofuse.OK {
		t.Fatalf("Create: %v", st)
	}
	if _, st := adapter.Write(nil, &gofuse.WriteIn{
		InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: caller},
		Fh:       cout.Fh,
		Offset:   0,
	}, []byte("pending-bytes")); st != gofuse.OK {
		t.Fatalf("Write: %v", st)
	}

	// Open handle must block switch with EBUSY.
	if _, _, err := adapter.prepareViewSwitch(ctx, v2, noopViewNotifier{}, func(context.Context) error { return nil }); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("expected EBUSY while file handle open, got %v", err)
	}

	// Release handle, and trigger Forget asynchronously when EntryNotify runs
	// (mimicking the Linux kernel dropping cached dentries during view switch).
	adapter.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: cout.NodeId, Caller: caller}, Fh: cout.Fh})
	forgettingNotifier := &v2ForgettingNotifier{onEntry: func(parent uint64, name string) {
		if parent == 1 && name == "switch-check.txt" {
			go adapter.Forget(cout.NodeId, 1)
		}
	}}

	pause, plan, err := adapter.prepareViewSwitch(ctx, v2, forgettingNotifier, func(context.Context) error { return nil })
	if err != nil {
		t.Fatalf("prepareViewSwitch after handle release: %v", err)
	}
	if len(plan.inodes) < 2 {
		t.Fatalf("expected root + child in ViewCachePlan, got %+v", plan)
	}
	if err := pause.resume(); err != nil {
		t.Fatalf("pause.resume: %v", err)
	}
}

type v2ForgettingNotifier struct {
	onEntry func(parent uint64, name string)
}

func (n *v2ForgettingNotifier) InodeNotify(uint64, int64, int64) gofuse.Status { return gofuse.OK }

func (n *v2ForgettingNotifier) EntryNotify(parent uint64, name string) gofuse.Status {
	if n.onEntry != nil {
		n.onEntry(parent, name)
	}
	return gofuse.OK
}
