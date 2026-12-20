// Package mountcontrol defines the JSON protocol used by drive9 mount
// control sockets.
package mountcontrol

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"time"

	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/publishedfs"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

const DefaultDrainTimeout = 30 * time.Second

// FSBindingUpdate selects a Published FS relative to the visible mount root.
type FSBindingUpdate struct {
	Path         string `json:"path"`
	FSID         string `json:"fs_id"`
	ExpectedFSID string `json:"expected_fs_id"`
}

type DrainRequest struct {
	// Op selects drain (default), status, ping, a switch operation, or the
	// Published FS binding operation.
	Op        string           `json:"op,omitempty"`
	TimeoutMS int64            `json:"timeout_ms,omitempty"`
	FSBinding *FSBindingUpdate `json:"fs_binding,omitempty"`
}

type StatusResponse struct {
	OK         bool                      `json:"ok"`
	MountPoint string                    `json:"mount_point,omitempty"`
	RemoteRoot string                    `json:"remote_root,omitempty"`
	Op         string                    `json:"op,omitempty"`
	PID        int                       `json:"pid,omitempty"`
	StartedAt  time.Time                 `json:"started_at,omitempty"`
	Layer      *string                   `json:"layer,omitempty"`
	Error      string                    `json:"error,omitempty"`
	ViewSwitch bool                      `json:"view_switch,omitempty"`
	Recovering bool                      `json:"recovering,omitempty"`
	MountID    string                    `json:"mount_id,omitempty"`
	Generation uint64                    `json:"generation,omitempty"`
	Binding    *mountstate.SwitchBinding `json:"binding,omitempty"`
	Pending    *mountstate.SwitchReceipt `json:"pending,omitempty"`
	FSBindings map[string]string         `json:"fs_bindings,omitzero"`
}

func (r DrainRequest) Timeout() time.Duration {
	if r.TimeoutMS <= 0 {
		return DefaultDrainTimeout
	}
	return time.Duration(r.TimeoutMS) * time.Millisecond
}

type DrainResponse struct {
	OK                    bool         `json:"ok"`
	MountPoint            string       `json:"mount_point,omitempty"`
	StartedAt             time.Time    `json:"started_at"`
	CompletedAt           time.Time    `json:"completed_at"`
	DurationMS            int64        `json:"duration_ms"`
	Error                 string       `json:"error,omitempty"`
	ErrorKind             string       `json:"error_kind,omitempty"`
	FailedPath            string       `json:"failed_path,omitempty"`
	FUSEProtocolMajor     uint32       `json:"fuse_protocol_major,omitempty"`
	FUSEProtocolMinor     uint32       `json:"fuse_protocol_minor,omitempty"`
	NativeSyncFSSupported bool         `json:"native_syncfs_supported"`
	Pending               DrainPending `json:"pending"`
	Phases                []DrainPhase `json:"phases,omitempty"`
}

type DrainPending struct {
	OpenHandles          int   `json:"open_handles"`
	DirtyHandles         int   `json:"dirty_handles"`
	CommitQueuePending   int   `json:"commit_queue_pending"`
	CommitQueueBytes     int64 `json:"commit_queue_bytes"`
	CommitQueueInFlight  int   `json:"commit_queue_in_flight"`
	CommitQueueDelayed   int   `json:"commit_queue_delayed"`
	CommitQueueConflicts int   `json:"commit_queue_conflicts"`
	UploaderQueued       int   `json:"uploader_queued"`
	UploaderInFlight     int   `json:"uploader_in_flight"`
	UploaderCached       int   `json:"uploader_cached"`
	UploaderCachedBytes  int64 `json:"uploader_cached_bytes"`
}

type DrainPhase struct {
	Name       string `json:"name"`
	DurationMS int64  `json:"duration_ms"`
	Error      string `json:"error,omitempty"`
}

func NewDrainResponse(mountPoint string, startedAt time.Time) DrainResponse {
	return DrainResponse{
		OK:         true,
		MountPoint: mountPoint,
		StartedAt:  startedAt,
	}
}

func (r *DrainResponse) Finish(now time.Time) {
	r.CompletedAt = now
	r.DurationMS = now.Sub(r.StartedAt).Milliseconds()
}

func (r *DrainResponse) Fail(kind, path string, err error) {
	r.OK = false
	r.ErrorKind = kind
	r.FailedPath = path
	if err != nil {
		r.Error = err.Error()
	}
}

func RequestDrain(ctx context.Context, socketPath string, timeout time.Duration) (*DrainResponse, error) {
	if socketPath == "" {
		return nil, fmt.Errorf("missing mount control socket")
	}
	if timeout <= 0 {
		timeout = DefaultDrainTimeout
	}
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("dial mount control socket %s: %w", socketPath, err)
	}
	defer func() { _ = conn.Close() }()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	req := DrainRequest{TimeoutMS: timeout.Milliseconds()}
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return nil, fmt.Errorf("write drain request: %w", err)
	}
	var resp DrainResponse
	if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&resp); err != nil {
		return nil, fmt.Errorf("read drain response: %w", err)
	}
	return &resp, nil
}

// RequestStatus pings the mount control socket with Op=status/ping.
// This does not touch FUSE readdir and never reaches the remote backend.
func RequestStatus(ctx context.Context, socketPath string, timeout time.Duration) (*StatusResponse, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return exchangeStatus(ctx, socketPath, timeout, "", DrainRequest{Op: "ping", TimeoutMS: timeout.Milliseconds()})
}

func exchangeStatus(ctx context.Context, socketPath string, timeout time.Duration, point string, req DrainRequest) (*StatusResponse, error) {
	if socketPath == "" {
		return nil, fmt.Errorf("missing mount control socket")
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("dial mount control socket %s: %w", socketPath, err)
	}
	defer func() { _ = conn.Close() }()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	enc, dec := json.NewEncoder(conn), json.NewDecoder(conn)
	if point != "" {
		// Verify the endpoint on this connection before sending any update.
		if err := enc.Encode(DrainRequest{Op: "ping"}); err != nil {
			return nil, err
		}
		var st StatusResponse
		if err := dec.Decode(&st); err != nil {
			return nil, fmt.Errorf("identify mount: %w", err)
		}
		if !st.OK || st.Op != "ping" || st.Recovering || st.MountID == "" || st.MountPoint != point {
			return nil, fmt.Errorf("cannot confirm mount %q on the control socket", point)
		}
	}
	if err := enc.Encode(req); err != nil {
		return nil, fmt.Errorf("write status request: %w", err)
	}
	var resp StatusResponse
	if err := dec.Decode(&resp); err != nil {
		return nil, fmt.Errorf("read status response: %w", err)
	}
	if !resp.OK {
		if resp.Error != "" {
			return &resp, fmt.Errorf("mount control status: %s", resp.Error)
		}
		return &resp, fmt.Errorf("mount control status: not ok")
	}
	return &resp, nil
}

// RequestFSBindings queries the local Published FS map, or conditionally
// applies one bind/unbind update.
func RequestFSBindings(ctx context.Context, socketPath, mountPoint string, update *FSBindingUpdate) (*StatusResponse, error) {
	if !filepath.IsAbs(mountPoint) {
		return nil, fmt.Errorf("absolute mountpoint required")
	}
	if update != nil {
		if err := validateFSBindingUpdate(update); err != nil {
			return nil, err
		}
	}
	req := DrainRequest{Op: "fs-bindings", TimeoutMS: DefaultDrainTimeout.Milliseconds(), FSBinding: update}
	resp, err := exchangeStatus(ctx, socketPath, DefaultDrainTimeout, mountPoint, req)
	if err != nil {
		return nil, err
	}
	if resp.Op != req.Op || resp.MountPoint != mountPoint || resp.FSBindings == nil {
		return nil, fmt.Errorf("unconfirmed Published FS binding response for %q", mountPoint)
	}
	for path, id := range resp.FSBindings {
		if canonical, err := viewprotocol.CanonicalizeViewPath(path); err != nil || canonical != path || path == "/" ||
			publishedfs.ValidateID(id) != nil {
			return nil, fmt.Errorf("invalid Published FS binding from %q", mountPoint)
		}
	}
	if update != nil {
		got, bound := resp.FSBindings[update.Path]
		if update.FSID != "" {
			if got != update.FSID {
				return nil, fmt.Errorf("mount did not confirm the requested Published FS binding")
			}
		} else if bound {
			return nil, fmt.Errorf("mount did not confirm the requested Published FS unbind")
		}
	}
	return resp, nil
}

func validateFSBindingUpdate(update *FSBindingUpdate) error {
	if canonical, err := viewprotocol.CanonicalizeViewPath(update.Path); err != nil || canonical != update.Path || update.Path == "/" {
		return fmt.Errorf("invalid Published FS binding path %q", update.Path)
	}
	if update.FSID != "" {
		if err := publishedfs.ValidateID(update.FSID); err != nil {
			return err
		}
		if update.ExpectedFSID != "" {
			return fmt.Errorf("bind must not carry expected_fs_id")
		}
		return nil
	}
	if update.ExpectedFSID == "" {
		return fmt.Errorf("unbind requires expected_fs_id")
	}
	return publishedfs.ValidateID(update.ExpectedFSID)
}
