package fuse

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

const (
	mountWritable uint32 = iota
	mountReadOnly
	mountPermanentReadOnly
)

// mountWriteState gates mutations on an existing mount after publication or a
// read-only refusal. A publication refusal is terminal for this mount and
// requires a remount to recover. Migration read_only remains enforced by the
// server's A_READ_ONLY fence so its rollback semantics stay unchanged.
type mountWriteState struct {
	state atomic.Uint32
}

func newMountWriteState(originalReadOnly bool) *mountWriteState {
	s := &mountWriteState{}
	if originalReadOnly {
		s.state.Store(mountReadOnly)
	}
	return s
}

func (s *mountWriteState) writesBlocked() bool {
	return s != nil && s.state.Load() != mountWritable
}

func (s *mountWriteState) permanentlyBlocked() bool {
	return s != nil && s.state.Load() == mountPermanentReadOnly
}

func (s *mountWriteState) noteReadOnlyResponse() {
	if s != nil {
		s.state.Store(mountPermanentReadOnly)
	}
}

// Check the live state once before opening the switch journal or any prior ledger.
func publishedMountWriteState(cfg *MountConfig, baseClient *client.Client) (*mountWriteState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	status, err := baseClient.GetTenantStatus(ctx)
	if err != nil {
		if client.IsUnauthorized(err) || client.IsForbidden(err) {
			return nil, ExitStartupPermanentErr("tenant access denied", err)
		}
		return nil, ExitStartupTransientErr("cannot verify tenant status", err)
	}
	switch status {
	case "active", "read_only": // migration read_only stays server-fenced
	case "published":
		cfg.ReadOnly = true
	case "failed", "suspended", "deleting", "deleted":
		return nil, ExitStartupPermanentErr("tenant is "+status, nil)
	default:
		return nil, ExitStartupTransientErr("tenant is not ready for mounting", nil)
	}
	state := newMountWriteState(cfg.ReadOnly)
	if status == "published" {
		state.noteReadOnlyResponse()
	}
	return state, nil
}

func isFSReadOnlyError(err error) bool {
	var statusErr *client.StatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusForbidden && statusErr.Code == "FS_READ_ONLY"
}

func (f *FS) attachWriteState(state *mountWriteState) {
	f.writeState = state
}

func (f *FS) publishedWritesBlocked() bool {
	return f != nil && f.writeState != nil && f.writeState.writesBlocked()
}

func (f *FS) writableHandleForReadOnly(fh uint64) bool {
	if f == nil || fh == 0 {
		return false
	}
	h, ok := f.handles.get(fh)
	if !ok {
		return false
	}
	return h.flags&uint32(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_CREAT|syscall.O_TRUNC) != 0
}

// noteWriteError reacts to the server's explicit read-only refusal without
// querying status. The refusal is terminal for this mount until remount.
func (f *FS) noteWriteError(err error) {
	if !isFSReadOnlyError(err) {
		return
	}
	if f.writeState != nil {
		f.writeState.noteReadOnlyResponse()
	}
	if f.writebackReadOnly != nil {
		f.writebackReadOnly(err)
	}
}
