//go:build !windows

package fuse

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestMountViewSwitchUsesTerminalReadOnlyState(t *testing.T) {
	sw, fb, _, _ := viewSwitchFixture(t)
	sw.cfg.writeState.noteReadOnlyResponse()
	ctrl := startViewControlFixture(t, sw)
	ctx := context.Background()

	resp, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_readonly_l1", ExpectedGeneration: 1, Layer: "L1",
	})
	require.NoError(t, err)
	require.NotNil(t, resp.Receipt)
	require.Equal(t, mountstate.SwitchDone, resp.Receipt.State)
	require.True(t, resp.Receipt.Target.ReadOnly)
	require.Zero(t, resp.Receipt.Target.Fence)

	fb.mu.Lock()
	require.Zero(t, fb.bindCalls)
	require.Zero(t, fb.renewCnt)
	require.Zero(t, fb.layers["layer_01j00000000000000000000001"].Info.Fence)
	fb.mu.Unlock()

	sw.mu.Lock()
	rt := sw.current
	sw.mu.Unlock()
	require.NotNil(t, rt)
	require.Nil(t, rt.writeback)
	require.Nil(t, rt.staging)
	require.True(t, rt.fs.publishedWritesBlocked())
}

func TestMountViewSwitchRebuildsPendingWritableRuntimeAfterRefusal(t *testing.T) {
	sw, _, _, _ := viewSwitchFixture(t)
	ctrl := startViewControlFixture(t, sw)
	ctx := context.Background()

	var fenceCalls atomic.Int32
	origFence := sw.fence
	sw.mu.Lock()
	sw.fence = func(fctx context.Context) error {
		if fenceCalls.Add(1) == 2 {
			return errors.New("injected post-build fence interruption")
		}
		return origFence(fctx)
	}
	sw.mu.Unlock()

	req := mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_readonly_replay", ExpectedGeneration: 1, Layer: "L1",
	}
	_, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), req)
	var swErr *mountcontrol.SwitchError
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, mountcontrol.CodeSwitchRecovering, swErr.Code)

	sw.mu.Lock()
	writable := sw.pendingTarget
	require.NotNil(t, writable)
	require.NotNil(t, writable.writeback)
	require.NotNil(t, writable.staging)
	require.False(t, sw.pendingInstalled)
	sw.cfg.writeState.noteReadOnlyResponse()
	sw.mu.Unlock()

	resp, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), req)
	require.NoError(t, err)
	require.NotNil(t, resp.Receipt)
	require.Equal(t, mountstate.SwitchDone, resp.Receipt.State)

	sw.mu.Lock()
	installed := sw.current
	writableStopped := writable.stopped
	sw.mu.Unlock()
	require.NotSame(t, writable, installed)
	require.True(t, writableStopped)
	require.Nil(t, installed.writeback)
	require.Nil(t, installed.staging)
	require.True(t, installed.fs.publishedWritesBlocked())
}
