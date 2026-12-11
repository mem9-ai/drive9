//go:build !windows

package fuse

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

func TestBindingRefreshControlRefreshesEquivalentHTTPSEndpoint(t *testing.T) {
	sw, _, _, _ := viewSwitchFixture(t)
	status := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/deploy/v1/status" {
			t.Errorf("unexpected path %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, "{\"tenant_id\":\"consumer-C\"}")
	}))
	t.Cleanup(status.Close)

	// Keep the configured authority distinct from the fixture's loopback address.
	transport := status.Client().Transport.(*http.Transport).Clone()
	transport.Proxy = nil
	dialer := tls.Dialer{Config: transport.TLSClientConfig}
	transport.DialTLSContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, network, status.Listener.Addr().String())
	}
	previous := http.DefaultTransport
	http.DefaultTransport = transport
	sw.baseClient = client.New("https://DRIVE9.Example:443/deploy", "test-key-placeholder")
	http.DefaultTransport = previous

	ctrl := startViewControlFixture(t, sw)
	const path = "/deps"
	inodes := sw.current.fs.inodes
	inodes.Lookup(path, true, 0, time.Now())
	scope := mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint("https://drive9.example/deploy/"), Path: path}
	result, err := mountcontrol.RequestBindingRefresh(context.Background(), ctrl.SocketPath(), scope, func() (string, error) {
		return "consumer-C", nil
	})
	require.NoError(t, err)
	require.True(t, result.Matched)
	_, exists := inodes.GetInode(path)
	require.False(t, exists)
}

func TestBindingRefreshControlScopesToTenant(t *testing.T) {
	sw, _, _, _ := viewSwitchFixture(t)
	sw.remoteRoot = "/deps"
	ctrl := startViewControlFixture(t, sw)
	inodes := sw.current.fs.inodes
	bindingIno := inodes.Lookup("/go", true, 0, time.Now())
	siblingIno := inodes.Lookup("/go2", true, 0, time.Now())
	scope := mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(sw.baseClient.BaseURL()), Path: "/deps/go"}
	call := func(scope mountcontrol.BindingRefreshScope, tenant string) bool {
		t.Helper()
		result, err := mountcontrol.RequestBindingRefresh(context.Background(), ctrl.SocketPath(), scope, func() (string, error) {
			return tenant, nil
		})
		require.NoError(t, err)
		return result.Matched
	}
	otherEndpoint := scope
	otherEndpoint.Endpoint = mountcontrol.BindingRefreshEndpoint("https://other.drive9.invalid")
	outsideRoot := scope
	outsideRoot.Path = "/dependencies/go"
	for _, tc := range []struct {
		scope  mountcontrol.BindingRefreshScope
		tenant string
	}{{scope, "consumer-B"}, {otherEndpoint, "consumer-C"}, {outsideRoot, "consumer-C"}} {
		require.False(t, call(tc.scope, tc.tenant))
		got, ok := inodes.GetInode("/go")
		require.True(t, ok)
		require.Equal(t, bindingIno, got)
	}

	require.True(t, call(scope, "consumer-C"))
	_, ok := inodes.GetInode("/go")
	require.False(t, ok)
	got, ok := inodes.GetInode("/go2")
	require.True(t, ok)
	require.Equal(t, siblingIno, got)
}

func TestMountViewSwitchEndToEndAndIdempotentReplay(t *testing.T) {
	sw, fb, _, mb := viewSwitchFixture(t)
	ctrl := startViewControlFixture(t, sw)
	ctx := context.Background()

	st, err := mountcontrol.RequestStatus(ctx, ctrl.SocketPath(), 2*time.Second)
	require.NoError(t, err)
	require.True(t, st.ViewSwitch)
	require.Equal(t, "mount-1", st.MountID)
	require.Equal(t, uint64(1), st.Generation)
	require.Empty(t, st.Binding.LayerID)

	req1 := mountcontrol.SwitchRequest{MountID: "mount-1", OperationID: "op_to_l1", ExpectedGeneration: 1, Layer: "L1"}
	resp1, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), req1)
	require.NoError(t, err)
	require.NotNil(t, resp1.Receipt)
	require.Equal(t, mountstate.SwitchDone, resp1.Receipt.State)
	require.Equal(t, uint64(2), resp1.Receipt.Generation)
	require.Equal(t, "layer_01j00000000000000000000001", resp1.Receipt.Target.LayerID)
	require.Equal(t, int64(1), resp1.Receipt.Target.Fence)

	fb.mu.Lock()
	bindsBeforeReplay := fb.bindCalls
	fb.mu.Unlock()

	replay, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), req1)
	require.NoError(t, err)
	require.Equal(t, resp1.Receipt, replay.Receipt)
	queried, err := mountcontrol.QuerySwitch(ctx, ctrl.SocketPath(), req1)
	require.NoError(t, err)
	require.Equal(t, resp1.Receipt, queried.Receipt)

	fb.mu.Lock()
	require.Equal(t, bindsBeforeReplay, fb.bindCalls)
	fb.mu.Unlock()

	_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_to_l1", ExpectedGeneration: 1, Layer: "L2",
	})
	var swErr *mountcontrol.SwitchError
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, viewprotocol.CodeConflict, swErr.Code)

	resp2, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_to_l2", ExpectedGeneration: 2, Layer: "L2",
	})
	require.NoError(t, err)
	require.Equal(t, uint64(3), resp2.Receipt.Generation)
	require.Equal(t, "layer_01j00000000000000000000002", resp2.Receipt.Target.LayerID)

	require.Eventually(t, func() bool {
		fb.mu.Lock()
		defer fb.mu.Unlock()
		return fb.layers["layer_01j00000000000000000000001"].Info.Fence == 2 && fb.layers["layer_01j00000000000000000000001"].OwnerMountID == ""
	}, 2*time.Second, 20*time.Millisecond)

	resp3, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_to_main", ExpectedGeneration: 3, Layer: "main",
	})
	require.NoError(t, err)
	require.Equal(t, uint64(4), resp3.Receipt.Generation)
	require.Empty(t, resp3.Receipt.Target.LayerID)

	require.Eventually(t, func() bool {
		fb.mu.Lock()
		defer fb.mu.Unlock()
		return fb.layers["layer_01j00000000000000000000002"].Info.Fence == 2 && fb.layers["layer_01j00000000000000000000002"].OwnerMountID == ""
	}, 2*time.Second, 20*time.Millisecond)

	snap := mb.Snapshot()
	require.Zero(t, snap.Classes[membudget.ClassReadCache])
	require.LessOrEqual(t, snap.Classes[membudget.ClassInodeTable], int64(4096))
}

func TestMountViewSwitchPrePauseGatesAndExpiredLeaseRecovery(t *testing.T) {
	sw, fb, _, _ := viewSwitchFixture(t)
	ctrl := startViewControlFixture(t, sw)
	ctx := context.Background()

	sw.mu.Lock()
	sw.goos = "darwin"
	sw.mu.Unlock()
	_, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_mac", ExpectedGeneration: 1, Layer: "L1",
	})
	var swErr *mountcontrol.SwitchError
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, mountcontrol.CodeSwitchUnsupported, swErr.Code)

	sw.mu.Lock()
	sw.goos = "linux"
	sw.mu.Unlock()

	_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_outside_root", ExpectedGeneration: 1, Layer: "sub",
	})
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, "FORBIDDEN_OUTSIDE_BASE_ROOT", swErr.Code)
	require.Empty(t, sw.journal.Snapshot().PendingUnbinds)

	fb.mu.Lock()
	fb.layers["layer_01j00000000000000000000001"].Info.Fence = 3
	fb.layers["layer_01j00000000000000000000001"].Info.MountExpired = false
	fb.layers["layer_01j00000000000000000000001"].OwnerMountID = "other-mount"
	fb.mu.Unlock()

	_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_active_conflict", ExpectedGeneration: 1, Layer: "L1",
	})
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, viewprotocol.CodeLayerMountConflict, swErr.Code)
	require.Empty(t, sw.journal.Snapshot().PendingUnbinds)
	var attrOut gofuse.AttrOut
	require.Equal(t, gofuse.OK, sw.adapter.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 1}}, &attrOut))

	fb.mu.Lock()
	fb.layers["layer_01j00000000000000000000001"].Info.MountExpired = true
	fb.mu.Unlock()

	resp, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_expire_takeover", ExpectedGeneration: 1, Layer: "L1",
	})
	require.NoError(t, err)
	require.Equal(t, int64(5), resp.Receipt.Target.Fence)
}

type retryBindingNotifier struct{ fail bool }

func (n *retryBindingNotifier) InodeNotify(uint64, int64, int64) gofuse.Status {
	if n.fail {
		return gofuse.EIO
	}
	return gofuse.OK
}

func (*retryBindingNotifier) EntryNotify(uint64, string) gofuse.Status { return gofuse.OK }

func TestSuccessfulBindingRefreshRetryResumesPublishedCache(t *testing.T) {
	sw, _, _, _ := viewSwitchFixture(t)
	f := sw.current.fs
	f.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: time.Now}
	f.inodes.Lookup("/deps", true, 0, time.Now())
	notifier := &retryBindingNotifier{fail: true}
	sw.notifier = notifier
	request := mountcontrol.BindingRefreshRequest{
		BindingRefreshScope: mountcontrol.BindingRefreshScope{
			Endpoint: mountcontrol.BindingRefreshEndpoint(sw.baseClient.BaseURL()), Path: "/deps",
		},
		TenantID: "consumer-C",
	}
	if err := sw.refreshLayerBinding(t.Context(), request); err == nil || f.publishedOpens.available() {
		t.Fatalf("failed notification = %v, cache available=%t", err, f.publishedOpens.available())
	}
	notifier.fail = false
	if err := sw.refreshLayerBinding(t.Context(), request); err != nil || !f.publishedOpens.available() {
		t.Fatalf("successful retry = %v, cache available=%t", err, f.publishedOpens.available())
	}
}
