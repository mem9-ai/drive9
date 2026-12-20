package fuse

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

// mountWriteState gates new mutations on an existing mount after its tenant
// becomes read-only. A temporary publishing state may reopen on active; a
// published observation is permanent and never regresses.
type mountWriteState struct {
	originalReadOnly bool
	blocked          atomic.Bool

	mu             sync.Mutex
	permanent      bool
	statusObserver func(string)
	refusalEpoch   atomic.Uint64
	refreshMu      sync.Mutex
}

func newMountWriteState(originalReadOnly bool) *mountWriteState {
	s := &mountWriteState{originalReadOnly: originalReadOnly}
	s.blocked.Store(originalReadOnly)
	return s
}

func (s *mountWriteState) observe(status string) {
	if s == nil {
		return
	}
	status = strings.TrimSpace(status)
	s.mu.Lock()
	s.observeLocked(status)
	observer := s.statusObserver
	s.mu.Unlock()
	if observer != nil && status != "" {
		observer(status)
	}
}

func (s *mountWriteState) setStatusObserver(observer func(string)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.statusObserver = observer
	s.mu.Unlock()
}

func (s *mountWriteState) observeLocked(status string) {
	status = strings.TrimSpace(status)
	switch status {
	case "":
		return
	case "active":
		if s.permanent {
			s.blocked.Store(true)
			return
		}
		s.blocked.Store(s.originalReadOnly)
	case "published":
		s.permanent = true
		s.blocked.Store(true)
	default:
		// publishing and every other non-active lifecycle state cannot admit
		// new writes. Only an authoritative active response may reopen.
		s.blocked.Store(true)
	}
}

func (s *mountWriteState) writesBlocked() bool {
	return s != nil && s.blocked.Load()
}

func (s *mountWriteState) permanentlyBlocked() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.permanent
}

func (s *mountWriteState) noteReadOnlyResponse() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.blocked.Store(true)
	s.refusalEpoch.Add(1)
	s.mu.Unlock()
}

// Check the live state before opening the switch journal or any prior ledger.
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
	case "active", "read_only": // Preserve the existing migration fence.
	case "published":
		cfg.ReadOnly = true
	case "failed", "suspended", "deleting", "deleted":
		return nil, ExitStartupPermanentErr("tenant is "+status, nil)
	default:
		return nil, ExitStartupTransientErr("tenant is not ready for mounting", nil)
	}
	state := newMountWriteState(cfg.ReadOnly)
	state.observe(status)
	return state, nil
}

// refresh loads one authoritative status. Requests serialize: a refusal that
// arrives while an earlier status GET is in flight must not be dropped, and
// the stale answer must not reopen a mount that has since been refused.
func (s *mountWriteState) refresh(ctx context.Context, cl *client.Client) bool {
	if s == nil || cl == nil {
		return false
	}
	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()
	epoch := s.refusalEpoch.Load()
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	status, err := cl.GetTenantStatus(callCtx)
	if err != nil {
		return false
	}
	status = strings.TrimSpace(status)
	s.mu.Lock()
	var observer func(string)
	if s.refusalEpoch.Load() == epoch {
		s.observeLocked(status)
		observer = s.statusObserver
	}
	s.mu.Unlock()
	if observer != nil {
		observer(strings.TrimSpace(status))
	}
	return s.refusalEpoch.Load() == epoch && !s.writesBlocked()
}

func isFSReadOnlyError(err error) bool {
	var statusErr *client.StatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusForbidden && statusErr.Code == "FS_READ_ONLY"
}

func (f *FS) attachWriteState(state *mountWriteState) {
	f.writeState = state
	state.setStatusObserver(f.writeStateStatusChanged)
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
// trusting either a stale initial status or a local cache. The authoritative
// refresh is asynchronous so the failed operation still reports immediately.
func (f *FS) noteWriteError(err error) {
	if !isFSReadOnlyError(err) || f.writeState == nil || f.statusClient == nil {
		return
	}
	f.writeState.noteReadOnlyResponse()
	go f.writeState.refresh(context.Background(), f.statusClient)
}
