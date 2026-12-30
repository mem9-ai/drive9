package fuse

import (
	"context"
	"reflect"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

/* Internal Runtime Filesystem Abstraction */

// runtimeFS captures the mount lifecycle, observability, drain, and view-switch
// surface shared by the legacy path-based *FS runtime (LayerFS, published
// tools, localize/git/appendlog overlays, legacy servers) and the inode-based
// *v2RuntimeFS runtime (/v2/meta/* Main view).
type runtimeFS interface {
	gofuse.RawFileSystem

	Init2(ctx context.Context)
	StartErr() error
	Drain(ctx context.Context) mountcontrol.DrainResponse
	Stop(ctx context.Context) error
	SetServer(srv *gofuse.Server)
	HandleCount() int
	DirCount() int
	HeldLockCount() int
	NonRootKernelLookupCount() int
	PerfCounters() *perf.Counters
	MountPoint() string
	RemoteRootTag() string
	ServerTag() string
	MarkShutdownRequested()
	ShutdownRequested() bool
	Unmounted() bool
	SnapshotDrainPending(resp *mountcontrol.DrainResponse)
	QueueStats() *perf.QueueStats
	ViewSwitchPreflight() ReexecPreflightResult
	ViewCachePlan() (viewCacheInvalidation, error)
}

var _ runtimeFS = (*FS)(nil)

func isNilRuntimeFS(rfs runtimeFS) bool {
	if rfs == nil {
		return true
	}
	v := reflect.ValueOf(rfs)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return v.IsNil()
	default:
		return false
	}
}

/* Legacy *FS Adapter Methods for runtimeFS */

func (f *FS) Stop(ctx context.Context) error {
	if err := f.chain.Stop(ctx); err != nil {
		return err
	}
	if err := f.notifications.wait(ctx); err != nil {
		return err
	}
	f.inodes.ReleaseMemoryBudget()
	return nil
}

func (f *FS) SetServer(srv *gofuse.Server) {
	f.mu.Lock()
	f.server = srv
	f.mu.Unlock()
}

func (f *FS) HeldLockCount() int            { return f.heldLockCount() }
func (f *FS) NonRootKernelLookupCount() int { return f.nonRootKernelLookupCount() }
func (f *FS) PerfCounters() *perf.Counters  { return f.perf }
func (f *FS) MountPoint() string            { return f.mountPoint() }
func (f *FS) RemoteRootTag() string         { return f.remoteRootTag() }
func (f *FS) ServerTag() string             { return f.serverTag() }
func (f *FS) MarkShutdownRequested()        { f.shutdownRequested.Store(true) }
func (f *FS) ShutdownRequested() bool       { return f.shutdownRequested.Load() }
func (f *FS) Unmounted() bool               { return f.unmounted.Load() }

func (f *FS) SnapshotDrainPending(resp *mountcontrol.DrainResponse) {
	f.snapshotDrainPending(resp)
}

func (f *FS) QueueStats() *perf.QueueStats {
	return &perf.QueueStats{
		OpenFileHandles:      f.HandleCount(),
		OpenDirectoryHandles: f.DirCount(),
	}
}

func (f *FS) ViewSwitchPreflight() ReexecPreflightResult {
	return f.viewSwitchPreflight()
}

func (f *FS) ViewCachePlan() (viewCacheInvalidation, error) {
	return prepareViewCacheInvalidation(f.inodes.Snapshot())
}
