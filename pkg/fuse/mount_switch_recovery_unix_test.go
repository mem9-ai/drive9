//go:build !windows

package fuse

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

func TestMountViewSwitchPublicationAdmission(t *testing.T) {
	for _, phase := range []string{"preflight", "before decision", "before stop", "after build"} {
		t.Run(phase, func(t *testing.T) {
			sw, fb, _, _ := viewSwitchFixture(t)
			old := sw.current
			req := mountcontrol.SwitchRequest{MountID: "mount-1", OperationID: "op_status", ExpectedGeneration: 1, Layer: "L1"}
			fb.mu.Lock()
			switch phase {
			case "preflight":
				fb.status = "publishing"
			case "before decision":
				fb.onBind = func(string) { fb.status = "publishing" }
			case "before stop":
				fb.onRenew = func(string) { fb.status = "publishing" }
			case "after build":
				build := sw.buildRuntime
				sw.buildRuntime = func(ctx context.Context, b mountstate.SwitchBinding, lease *layerMountBinding) (*mountRuntime, error) {
					rt, err := build(ctx, b, lease)
					sw.cfg.writeState.noteReadOnlyResponse()
					return rt, err
				}
			}
			fb.mu.Unlock()
			resp := sw.apply(t.Context(), req)
			require.Same(t, old, sw.current)
			if phase == "preflight" || phase == "before decision" {
				require.Equal(t, mountcontrol.CodeSwitchBusy, resp.Code)
				require.Nil(t, sw.journal.Snapshot().Pending)
				require.Empty(t, sw.journal.Snapshot().PendingUnbinds)
				require.False(t, sw.outgoingStopped)
				return
			}
			require.Equal(t, mountcontrol.CodeSwitchRecovering, resp.Code)
			require.Equal(t, mountstate.SwitchRecovering, sw.journal.Snapshot().Pending.State)
			require.Equal(t, phase == "after build", sw.outgoingStopped)
			require.NotNil(t, sw.pendingPause)
			fb.mu.Lock()
			fb.status, fb.onRenew = "active", nil
			fb.mu.Unlock()
			replay := sw.apply(t.Context(), req)
			require.Empty(t, replay.Error)
			require.Nil(t, sw.journal.Snapshot().Pending)
			require.Equal(t, uint64(2), sw.journal.Snapshot().Generation)
		})
	}
}

func TestMountViewSwitchPermanentPublicationRecovery(t *testing.T) {
	for _, phase := range []string{"after build", "after install"} {
		t.Run(phase, func(t *testing.T) {
			sw, fb, _, _ := viewSwitchFixture(t)
			ctx := t.Context()

			resp := sw.apply(ctx, mountcontrol.SwitchRequest{
				MountID: "mount-1", OperationID: "op_to_l1", ExpectedGeneration: 1, Layer: "L1",
			})
			require.Empty(t, resp.Error)
			require.Equal(t, uint64(2), sw.journal.Snapshot().Generation)
			require.Equal(t, "layer_01j00000000000000000000001", sw.current.binding.LayerID)

			publish := func(callCtx context.Context) {
				fb.mu.Lock()
				fb.status = "published"
				fb.mu.Unlock()
				sw.cfg.writeState.refresh(callCtx, sw.baseClient)
			}
			switch phase {
			case "after build":
				build := sw.buildRuntime
				var once sync.Once
				sw.buildRuntime = func(bctx context.Context, b mountstate.SwitchBinding, lease *layerMountBinding) (*mountRuntime, error) {
					rt, err := build(bctx, b, lease)
					if err == nil && b.LayerID == "" {
						once.Do(func() { publish(bctx) })
					}
					return rt, err
				}
			case "after install":
				base := sw.notifier
				var once sync.Once
				sw.notifier = &notifyingViewCache{notify: func() {
					if sw.journal.Snapshot().Pending == nil {
						return
					}
					once.Do(func() { publish(ctx) })
				}, next: base}
			}

			req := mountcontrol.SwitchRequest{
				MountID: "mount-1", OperationID: "op_back_main", ExpectedGeneration: 2, Layer: "main",
			}
			resp = sw.apply(ctx, req)
			if phase == "after install" {
				require.Equal(t, mountcontrol.CodeSwitchRecovering, resp.Code)
				require.NotNil(t, sw.journal.Snapshot().Pending)
				require.True(t, sw.pendingInstalled)
				resp = sw.apply(ctx, req)
			}
			require.Empty(t, resp.Error)
			require.NotNil(t, resp.Receipt)
			require.Equal(t, uint64(3), resp.Receipt.Generation)
			require.Empty(t, resp.Receipt.Target.LayerID)
			require.False(t, resp.Receipt.Target.ReadOnly)
			require.Nil(t, sw.journal.Snapshot().Pending)
			require.NotNil(t, sw.current)
			require.True(t, sw.current.readOnly)
			require.Nil(t, sw.current.writeback)
			require.Nil(t, sw.current.staging)
			require.True(t, sw.cfg.writeState.permanentlyBlocked())

			var attrOut gofuse.AttrOut
			require.Equal(t, gofuse.OK, sw.adapter.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 1}}, &attrOut))
			var entryOut gofuse.EntryOut
			require.Equal(t, gofuse.Status(syscall.EROFS), sw.adapter.Mkdir(nil, &gofuse.MkdirIn{InHeader: gofuse.InHeader{NodeId: 1}}, "new-dir", &entryOut))

			replay := sw.apply(ctx, req)
			require.Empty(t, replay.Error)
			require.NotNil(t, replay.Receipt)
			require.Equal(t, resp.Receipt.Generation, replay.Receipt.Generation)
			require.Equal(t, resp.Receipt.Target, replay.Receipt.Target)
		})
	}
}

type notifyingViewCache struct {
	notify func()
	next   viewCacheNotifier
}

func (n *notifyingViewCache) InodeNotify(node uint64, off, length int64) gofuse.Status {
	n.notify()
	return n.next.InodeNotify(node, off, length)
}

func (n *notifyingViewCache) EntryNotify(parent uint64, name string) gofuse.Status {
	n.notify()
	return n.next.EntryNotify(parent, name)
}

func TestMountViewSwitchPreflightBusyAndPendingUnbindGate(t *testing.T) {
	sw, fb, _, _ := viewSwitchFixture(t)
	ctrl := startViewControlFixture(t, sw)
	ctx := context.Background()

	// 1. Pre-bind EBUSY: non-root nlookup > 0 blocks switch before acquiring any target lease.
	childIno := sw.current.fs.inodes.Lookup("/seed.txt", false, 7, time.Time{})

	_, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_busy_lookup", ExpectedGeneration: 1, Layer: "L1",
	})
	var swErr *mountcontrol.SwitchError
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, mountcontrol.CodeSwitchBusy, swErr.Code)
	require.Empty(t, sw.journal.Snapshot().PendingUnbinds)
	fb.mu.Lock()
	require.Equal(t, int64(0), fb.layers["layer_01j00000000000000000000001"].Info.Fence)
	fb.mu.Unlock()
	sw.current.fs.inodes.Forget(childIno, 1)

	// 2. Post-bind rollback when checkViewSwitch detects busy state before Decide:
	// first with clean unbind (Fence 1 -> 2), then with transient unbind failure -> BIND_CLEANUP_PENDING.
	var hookedChild uint64
	fb.mu.Lock()
	fb.onBind = func(string) {
		hookedChild = sw.current.fs.inodes.Lookup("/seed.txt", false, 7, time.Time{})
	}
	fb.mu.Unlock()

	_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_postbind_busy", ExpectedGeneration: 1, Layer: "L1",
	})
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, mountcontrol.CodeSwitchBusy, swErr.Code)
	require.Empty(t, sw.journal.Snapshot().PendingUnbinds)
	fb.mu.Lock()
	require.Equal(t, int64(2), fb.layers["layer_01j00000000000000000000001"].Info.Fence)
	fb.layers["layer_01j00000000000000000000001"].UnbindFailCnt = 5
	fb.mu.Unlock()
	sw.current.fs.inodes.Forget(hookedChild, 1)

	_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_cleanup_pend", ExpectedGeneration: 1, Layer: "L1",
	})
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, mountcontrol.CodeSwitchBindCleanupPending, swErr.Code)
	require.Len(t, sw.journal.Snapshot().PendingUnbinds, 1)

	_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_blocked_by_unbind", ExpectedGeneration: 1, Layer: "L2",
	})
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, mountcontrol.CodeSwitchUnbindCleanupPending, swErr.Code)

	// Clear injected busy state (root ino 1 lookup is allowed!) and let unbind succeed.
	fb.mu.Lock()
	fb.onBind = nil
	fb.layers["layer_01j00000000000000000000001"].UnbindFailCnt = 0
	fb.mu.Unlock()
	sw.current.fs.inodes.Forget(hookedChild, 1)
	sw.current.fs.inodes.IncrementLookup(1)

	resp, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_after_drain", ExpectedGeneration: 1, Layer: "L2",
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), resp.Receipt.Generation)
	require.Equal(t, "layer_01j00000000000000000000002", resp.Receipt.Target.LayerID)
}

func TestMountViewSwitchTargetRevokedDeterministicExits(t *testing.T) {
	t.Run("recover_to_main", func(t *testing.T) {
		sw, fb, _, _ := viewSwitchFixture(t)
		ctrl := startViewControlFixture(t, sw)
		ctx := context.Background()

		_, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
			MountID: "mount-1", OperationID: "op_l1", ExpectedGeneration: 1, Layer: "L1",
		})
		require.NoError(t, err)

		fb.mu.Lock()
		fb.onBind = func(layerID string) {
			if layerID == "layer_01j00000000000000000000002" {
				// Simulate external fence revocation right after bind-mount before finishPending renew!
				fb.layers["layer_01j00000000000000000000002"].Info.Fence += 2
				fb.layers["layer_01j00000000000000000000002"].OwnerMountID = ""
			}
		}
		fb.mu.Unlock()

		_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
			MountID: "mount-1", OperationID: "op_revoked", ExpectedGeneration: 2, Layer: "L2",
		})
		var swErr *mountcontrol.SwitchError
		require.ErrorAs(t, err, &swErr)
		require.Equal(t, mountcontrol.CodeSwitchTargetRevoked, swErr.Code)
		require.NotNil(t, sw.journal.Snapshot().Pending)
		require.Equal(t, mountstate.SwitchTargetRevoked, sw.journal.Snapshot().Pending.State)

		// Ordinary FUSE admission MUST remain paused (EAGAIN) while TARGET_REVOKED!
		var attrOut gofuse.AttrOut
		require.Equal(t, gofuse.EAGAIN, sw.adapter.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 1}}, &attrOut))

		// Ordinary switch without --recover is rejected with TARGET_REVOKED.
		_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
			MountID: "mount-1", OperationID: "op_no_recover", ExpectedGeneration: 3, Layer: "main",
		})
		require.ErrorAs(t, err, &swErr)
		require.Equal(t, mountcontrol.CodeSwitchTargetRevoked, swErr.Code)

		// Deterministic Exit #2: mount switch --recover --layer main
		recResp, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
			MountID: "mount-1", OperationID: "op_recover_main", ExpectedGeneration: 3, Layer: "main", Recover: true,
		})
		require.NoError(t, err)
		require.Equal(t, uint64(4), recResp.Receipt.Generation)
		require.Empty(t, recResp.Receipt.Target.LayerID)
		require.Equal(t, gofuse.OK, sw.adapter.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: 1}}, &attrOut))

		require.Eventually(t, func() bool {
			fb.mu.Lock()
			defer fb.mu.Unlock()
			return fb.layers["layer_01j00000000000000000000001"].Info.Fence == 2 && len(sw.journal.Snapshot().PendingUnbinds) == 0
		}, 2*time.Second, 20*time.Millisecond)
	})

	t.Run("unmount_exit", func(t *testing.T) {
		sw, fb, _, _ := viewSwitchFixture(t)
		ctrl := startViewControlFixture(t, sw)
		ctx := context.Background()
		mv := &mountView{switcher: sw}
		mv.ready.Store(true)

		fb.mu.Lock()
		fb.onViewList = func(layerID string) {
			if layerID == "layer_01j00000000000000000000001" {
				delete(fb.layers, "layer_01j00000000000000000000001")
			}
		}
		fb.mu.Unlock()

		_, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
			MountID: "mount-1", OperationID: "op_deleted", ExpectedGeneration: 1, Layer: "L1",
		})
		var swErr *mountcontrol.SwitchError
		require.ErrorAs(t, err, &swErr)
		require.Equal(t, mountcontrol.CodeSwitchTargetRevoked, swErr.Code)

		drainResp := mv.drainShutdownResponse(ctx)
		require.True(t, drainResp.OK)
		require.Nil(t, sw.journal.Snapshot().Pending)
	})
}

func TestPrepareMountViewDrainsCrashedPriorIncarnationJournalAndPreservesOtherScopes(t *testing.T) {
	shortDir, err := os.MkdirTemp("/tmp", "d9pmv")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
	t.Setenv("XDG_RUNTIME_DIR", shortDir)
	t.Setenv("HOME", shortDir)
	require.NoError(t, mountstate.EnsureStateDir())

	fb, srv := newFakeSwitchBackend(t)
	mp := filepath.Join(shortDir, "mnt")
	otherMP := filepath.Join(shortDir, "mnt-other")
	require.NoError(t, os.MkdirAll(mp, 0o755))
	require.NoError(t, os.MkdirAll(otherMP, 0o755))

	cfg := MountConfig{
		Server:           srv.URL,
		APIKey:           "test-key-placeholder",
		MountPoint:       mp,
		LayerRef:         "L1",
		CacheDir:         filepath.Join(shortDir, "cache"),
		WritePolicy:      "writeback",
		SyncMode:         "strict",
		MemoryBudget:     64 << 20,
		MemoryBudgetMode: "enforce",
		Extensions:       []string{"core", "writeback", "cache"},
	}
	baseClient := client.New(srv.URL, cfg.APIKey)

	// 1. Seed unrelated journals in stateDir():
	//    (a) valid other-scope journal with corrupt trailing bytes (must NOT block startup!)
	//    (b) unscoped corrupt init-frame journal (must NOT block startup!)
	//    (c) concurrent 0-byte journal file (must NOT be unlinked!)
	otherScope, err := mountstate.SwitchScope(cfg.Server, mountCredentialKind(&cfg)+":"+sha256HexString(mountCredentialSecret(&cfg)), "/", resolveCanonicalStateMountPoint(otherMP))
	require.NoError(t, err)
	otherJPath, err := mountstate.SwitchJournalPath("mount-other")
	require.NoError(t, err)
	otherJ, err := mountstate.OpenSwitchJournal(otherJPath, "mount-other", otherScope, mountstate.SwitchBinding{})
	require.NoError(t, err)
	require.NoError(t, otherJ.Close())
	fCorruptOther, err := os.OpenFile(otherJPath, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = fCorruptOther.Write([]byte("corrupt-trailing-frame"))
	require.NoError(t, err)
	require.NoError(t, fCorruptOther.Close())

	corruptHeaderJPath, err := mountstate.SwitchJournalPath("mount-foreign-corrupt0")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(corruptHeaderJPath, []byte("bad0"), 0o600))

	zeroByteRacerPath, err := mountstate.SwitchJournalPath("mount-racer-zero")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(zeroByteRacerPath, nil, 0o600))

	// 2. Simulate crashed prior incarnation ("mount-crashed") on the SAME mountpoint/scope:
	// persisted bind_intent + server BindLayerMount (active odd Fence=1 under "mount-crashed"), then process died.
	sameScope, err := mountstate.SwitchScope(cfg.Server, mountCredentialKind(&cfg)+":"+sha256HexString(mountCredentialSecret(&cfg)), "/", resolveCanonicalStateMountPoint(mp))
	require.NoError(t, err)
	crashedJPath, err := mountstate.SwitchScopedJournalPath(sameScope, "mount-crashed")
	require.NoError(t, err)
	crashedJ, err := mountstate.OpenSwitchJournal(crashedJPath, "mount-crashed", sameScope, mountstate.SwitchBinding{})
	require.NoError(t, err)
	const l1 = "layer_01j00000000000000000000001"
	require.NoError(t, crashedJ.AppendBindIntent(mountstate.PendingUnbind{
		LayerID: l1, MountID: "mount-crashed", Kind: mountstate.UnbindKindOp, OperationID: "bind_crashed", Fence: 0,
	}))
	_, err = baseClient.BindLayerMount(context.Background(), l1, client.LayerMountBindRequest{
		MountID: "mount-crashed", OperationID: "bind_crashed", ExpectedFence: 0,
	})
	require.NoError(t, err)
	require.NoError(t, crashedJ.Close()) // simulate OS releasing flock on process death

	// 3. Restart on the SAME mountpoint with a fresh actorID ("mount-restarted"):
	// prepareMountView must drain "mount-crashed" (Fence 1 -> 2), unlink its stale journal,
	// ignore foreign corrupt/zero-byte files, refresh L1, and bind Fence=3 under "mount-restarted"!
	mv, err := prepareMountView(context.Background(), cfg, baseClient, "mount-restarted")
	require.NoError(t, err)

	restartedJPath, err := mountstate.SwitchScopedJournalPath(sameScope, "mount-restarted")
	require.NoError(t, err)
	_, statLiveErr := os.Stat(restartedJPath)
	require.NoError(t, statLiveErr, "active mount journal must exist while mounted")

	_, statCrashedErr := os.Stat(crashedJPath)
	require.True(t, os.IsNotExist(statCrashedErr), "drained prior scope journal must be unlinked")
	_, statOtherErr := os.Stat(otherJPath)
	require.NoError(t, statOtherErr, "corrupt journal for unrelated mount scope must be preserved and ignored")
	_, statRacerErr := os.Stat(zeroByteRacerPath)
	require.NoError(t, statRacerErr, "concurrent zero-byte journal file must never be unlinked")

	fb.mu.Lock()
	require.Equal(t, int64(3), fb.layers[l1].Info.Fence)
	require.Equal(t, "mount-restarted", fb.layers[l1].OwnerMountID)
	require.NotEmpty(t, fb.unbindOps)
	require.Equal(t, "mount-crashed", fb.unbindOps[0].MountID)
	require.Equal(t, mountstate.UnbindKindOp, fb.unbindOps[0].Kind)
	fb.mu.Unlock()

	// 4. Normal unmount (mv.close) drains current lease and unlinks its own journal file!
	require.NoError(t, mv.close(context.Background()))
	_, statClosedErr := os.Stat(restartedJPath)
	require.True(t, os.IsNotExist(statClosedErr), "normal mountView.close must unlink drained journal file")
}

func TestMountViewSwitchRecoverStopsOutgoingLeaseQueryAbortedAndReplaysIdempotently(t *testing.T) {
	sw, fb, _, _ := viewSwitchFixture(t)
	sw.mu.Lock()
	sw.timing = layerLeaseTiming{renewInterval: 15 * time.Millisecond, callTimeout: 500 * time.Millisecond}
	sw.mu.Unlock()
	ctrl := startViewControlFixture(t, sw)
	ctx := context.Background()

	const l1 = "layer_01j00000000000000000000001"
	const l2 = "layer_01j00000000000000000000002"

	// 1. Switch to L1 so outgoing runtime has a live, fast-renewing layerLease.
	var l1Renews atomic.Int32
	fb.mu.Lock()
	fb.onRenew = func(layerID string) {
		if layerID == l1 {
			l1Renews.Add(1)
		}
	}
	fb.mu.Unlock()

	_, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_fast_l1", ExpectedGeneration: 1, Layer: "L1",
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return l1Renews.Load() >= 2 }, 2*time.Second, 10*time.Millisecond)

	// 2. Switch to L2 and force TARGET_REVOKED after Decide.
	fb.mu.Lock()
	fb.onBind = func(layerID string) {
		if layerID == l2 {
			fb.layers[l2].Info.Fence += 2
			fb.layers[l2].OwnerMountID = ""
		}
	}
	fb.mu.Unlock()

	_, err = mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_rev_l2", ExpectedGeneration: 2, Layer: "L2",
	})
	var swErr *mountcontrol.SwitchError
	require.ErrorAs(t, err, &swErr)
	require.Equal(t, mountcontrol.CodeSwitchTargetRevoked, swErr.Code)

	// 3. Verify no L1 renew races with L1 unbind DURING drainPendingUnbindsLocked (before finishPendingLocked),
	// QuerySwitch sees ABORTED on op_rev_l2, and retrying --recover replays SwitchDone idempotently!
	var unbindSawActiveRenew atomic.Bool
	var l1UnbindStarted atomic.Bool
	fb.mu.Lock()
	fb.onBind = nil
	fb.onUnbind = func(layerID string, _ client.LayerMountUnbindRequest) {
		if layerID == l1 {
			l1UnbindStarted.Store(true)
			// Hold unbind open across 4x renewInterval (60ms vs 15ms) BEFORE finishPendingLocked runs;
			// if StopRenew() was not called prior to unbind, background renews will fire inside this window!
			time.Sleep(60 * time.Millisecond)
		}
	}
	fb.onRenew = func(layerID string) {
		if layerID == l1 && l1UnbindStarted.Load() {
			unbindSawActiveRenew.Store(true)
		}
	}
	fb.mu.Unlock()

	recReq := mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_rec_main", ExpectedGeneration: 3, Layer: "main", Recover: true,
	}
	recResp, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), recReq)
	require.NoError(t, err)
	require.True(t, l1UnbindStarted.Load(), "server must have processed L1 unbind during --recover")
	require.Equal(t, uint64(4), recResp.Receipt.Generation)
	require.Equal(t, mountstate.SwitchDone, recResp.Receipt.State)

	time.Sleep(35 * time.Millisecond)
	require.False(t, unbindSawActiveRenew.Load(), "outgoing layerLease renew must be stopped before AbortPendingForRecover + unbind")

	// QuerySwitch on the aborted operation returns SwitchAborted cleanly!
	abortedQuery, err := mountcontrol.QuerySwitch(ctx, ctrl.SocketPath(), mountcontrol.SwitchRequest{
		MountID: "mount-1", OperationID: "op_rev_l2", ExpectedGeneration: 2, Layer: "L2",
	})
	require.NoError(t, err)
	require.NotNil(t, abortedQuery.Receipt)
	require.Equal(t, mountstate.SwitchAborted, abortedQuery.Receipt.State)

	// Idempotent retry of the --recover request replays SwitchDone!
	recReplay, err := mountcontrol.RequestSwitch(ctx, ctrl.SocketPath(), recReq)
	require.NoError(t, err)
	require.Equal(t, recResp.Receipt, recReplay.Receipt)

	// Idempotent mountRuntime.stop can be called repeatedly without error or panic.
	cur := sw.currentRuntime()
	require.NoError(t, cur.stop(ctx))
	require.NoError(t, cur.stop(ctx))
}

func TestPrepareMountViewReportsBusyLeaseToSupervisor(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", dir)
	t.Setenv("HOME", dir)
	require.NoError(t, mountstate.EnsureStateDir())
	_, srv := newFakeSwitchBackend(t)
	base := client.New(srv.URL, "test-key-placeholder")
	ctx := context.Background()
	const layerID = "layer_01j00000000000000000000001"
	_, err := base.BindLayerMount(ctx, layerID, client.LayerMountBindRequest{MountID: "existing", OperationID: "bind_existing", ExpectedFence: 0})
	require.NoError(t, err)
	cfg := MountConfig{Server: srv.URL, APIKey: "test-key-placeholder", MountPoint: dir, LayerRef: layerID}
	_, err = prepareMountView(ctx, cfg, base, "new-worker")
	assertMountExit(t, err, ExitLayerLeaseBusy, ExitReasonLayerLeaseBusy)
	require.ErrorIs(t, err, client.ErrConflict)
}

func TestMountViewSwitchReplaysRevokedRecoveryAfterJournalReopen(t *testing.T) {
	sw, fb, mp, _ := viewSwitchFixture(t)
	fb.mu.Lock()
	fb.onBind = func(id string) {
		fb.layers[id].Info.Fence += 2
		fb.layers[id].OwnerMountID = ""
	}
	fb.mu.Unlock()
	ctx := t.Context()
	req := mountcontrol.SwitchRequest{MountID: "mount-1", OperationID: "initial", ExpectedGeneration: 1, Layer: "L1"}
	require.Equal(t, mountcontrol.CodeSwitchTargetRevoked, sw.apply(ctx, req).Code)
	req = mountcontrol.SwitchRequest{MountID: "mount-1", OperationID: "recovery", ExpectedGeneration: 2, Layer: "L2", Recover: true}
	revoked := sw.apply(ctx, req)
	require.Equal(t, mountcontrol.CodeSwitchTargetRevoked, revoked.Code)
	require.NotNil(t, revoked.Receipt)
	require.NoError(t, sw.journal.Close())
	journal, err := mountstate.OpenExistingSwitchJournal(filepath.Join(filepath.Dir(mp), "switch.journal"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	sw.journal = journal
	replay := sw.apply(ctx, req)
	require.Equal(t, revoked.Code, replay.Code)
	require.Equal(t, revoked.Receipt, replay.Receipt)
	req.Recover = false
	require.Equal(t, viewprotocol.CodeConflict, sw.apply(ctx, req).Code)
}
