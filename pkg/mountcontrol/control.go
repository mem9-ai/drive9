// Package mountcontrol defines the JSON protocol used by drive9 mount
// control sockets.
package mountcontrol

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

const DefaultDrainTimeout = 30 * time.Second

// ToolMountUpdate selects a published tool relative to the visible mount root.
type ToolMountUpdate struct {
	Path            string `json:"path"`
	LayerID         string `json:"layer_id"`
	ExpectedLayerID string `json:"expected_layer_id"`
}

// FSBindingUpdate selects one Published FS binding operation: omitted -> query,
// path+fs_id -> bind, path+expected_fs_id -> unbind.
type FSBindingUpdate struct {
	Path         string `json:"path,omitempty"`
	FSID         string `json:"fs_id,omitempty"`
	ExpectedFSID string `json:"expected_fs_id,omitempty"`
}

// FSBinding is one live Published FS binding.
type FSBinding struct {
	Path string `json:"path"`
	FSID string `json:"fs_id"`
}

// FSBindingError preserves the mount control error kind and message so the CLI
// can map permanent/unsupported to exit 5 and transient to exit 6.
type FSBindingError struct {
	Kind    string
	Message string
}

func (e *FSBindingError) Error() string {
	if e == nil {
		return "fs binding control error"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Kind != "" {
		return "fs binding control error: " + e.Kind
	}
	return "fs binding control error"
}

// ErrorKind returns the stable mountcontrol error kind.
func (e *FSBindingError) ErrorKind() string {
	if e == nil {
		return ""
	}
	return e.Kind
}

const MaxRequestFrame = 64 << 10

type PathStatus struct {
	Path    string `json:"path"`
	Storage string `json:"storage"`
}

type DrainRequest struct {
	Paths []string `json:"paths,omitempty"`
	// Op selects drain (default), status, ping, a switch operation, or a tool mapping operation.
	Op        string           `json:"op,omitempty"`
	TimeoutMS int64            `json:"timeout_ms,omitempty"`
	ToolMount *ToolMountUpdate `json:"tool_mount,omitempty"`
	FSBinding *FSBindingUpdate `json:"fs_binding,omitempty"`
}

type StatusResponse struct {
	Paths      []PathStatus              `json:"paths,omitempty"`
	OK         bool                      `json:"ok"`
	MountPoint string                    `json:"mount_point,omitempty"`
	RemoteRoot string                    `json:"remote_root,omitempty"`
	Op         string                    `json:"op,omitempty"`
	PID        int                       `json:"pid,omitempty"`
	StartedAt  time.Time                 `json:"started_at,omitempty"`
	Layer      *string                   `json:"layer,omitempty"`
	Error      string                    `json:"error,omitempty"`
	ErrorKind  string                    `json:"error_kind,omitempty"`
	ViewSwitch bool                      `json:"view_switch,omitempty"`
	Recovering bool                      `json:"recovering,omitempty"`
	MountID    string                    `json:"mount_id,omitempty"`
	Generation uint64                    `json:"generation,omitempty"`
	Binding    *mountstate.SwitchBinding `json:"binding,omitempty"`
	Pending    *mountstate.SwitchReceipt `json:"pending,omitempty"`
	ToolMounts map[string]string         `json:"tool_mounts,omitzero"`
	FSBinding  *FSBinding                `json:"fs_binding,omitempty"`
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
	return exchangeStatusWithFraming(ctx, socketPath, timeout, point, req, false, true)
}

func exchangeStatusWithFraming(ctx context.Context, socketPath string, timeout time.Duration, point string, req DrainRequest, framed, requireMountID bool) (*StatusResponse, error) {
	var frame []byte
	var err error
	if len(req.Paths) > 0 {
		frame, err = json.Marshal(req)
		if err != nil {
			return nil, err
		}
		if len(frame)+1 > MaxRequestFrame {
			return nil, fmt.Errorf("mount status request exceeds 64 KiB")
		}
	}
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
	enc := json.NewEncoder(conn)
	var dec *json.Decoder
	var reader *bufio.Reader
	if len(req.Paths) > 0 {
		// At most 65536/5 "/x" items, each adding <48 bytes, plus binding and mount metadata.
		reader = bufio.NewReader(io.LimitReader(conn, 1<<20))
	} else if framed {
		reader = bufio.NewReader(conn)
	} else {
		dec = json.NewDecoder(conn)
	}
	readStatus := func(dst *StatusResponse) error {
		if !framed {
			return dec.Decode(dst)
		}
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if len(req.Paths) > 0 || !errors.Is(err, io.EOF) || len(line) == 0 {
				return err
			}
		}
		return json.Unmarshal(line, dst)
	}
	if point != "" {
		// Verify the endpoint on this connection before sending any update.
		if err := enc.Encode(DrainRequest{Op: "ping"}); err != nil {
			return nil, err
		}
		var st StatusResponse
		if err := readStatus(&st); err != nil {
			return nil, fmt.Errorf("identify mount: %w", err)
		}
		if !st.OK || st.Op != "ping" || st.Recovering || (requireMountID && st.MountID == "") || st.MountPoint != point {
			return nil, fmt.Errorf("cannot confirm mount %q on the control socket", point)
		}
	}
	if len(frame) > 0 {
		if _, err = conn.Write(append(frame, '\n')); err != nil {
			return nil, fmt.Errorf("write status request: %w", err)
		}
	} else if err := enc.Encode(req); err != nil {
		return nil, fmt.Errorf("write status request: %w", err)
	}
	var resp StatusResponse
	if err := readStatus(&resp); err != nil {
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

// ValidatePaths applies the same canonical view path rules on both ends.
func (r DrainRequest) ValidatePaths() error {
	if r.FSBinding != nil && len(r.Paths) > 0 {
		return fmt.Errorf("cannot combine path queries and binding changes")
	}
	for _, p := range r.Paths {
		if _, err := mountstate.ValidateFSBindingPath(p); err != nil || p == "/.drive9" || strings.HasPrefix(p, "/.drive9/") {
			return fmt.Errorf("invalid mount status path %q", p)
		}
	}
	return nil
}

// RequestFSBindings queries or updates the single Published FS binding on a
// live Main v2 FUSE mount.
func RequestFSBindings(ctx context.Context, socketPath, mountPoint string, update *FSBindingUpdate, paths ...string) (*StatusResponse, error) {
	if !filepath.IsAbs(mountPoint) {
		return nil, fmt.Errorf("absolute mountpoint required")
	}
	if err := update.Validate(); err != nil {
		return nil, err
	}
	req := DrainRequest{
		Op:        "fs-bindings",
		TimeoutMS: DefaultDrainTimeout.Milliseconds(),
		FSBinding: update,
		Paths:     paths,
	}
	if err := req.ValidatePaths(); err != nil {
		return nil, err
	}
	resp, err := exchangeStatusWithFraming(ctx, socketPath, DefaultDrainTimeout, mountPoint, req, true, false)
	if err != nil {
		if resp == nil {
			return nil, err
		}
		if resp.MountPoint != mountPoint {
			return resp, fmt.Errorf("unconfirmed fs binding error response for %q", mountPoint)
		}
		kind := strings.TrimSpace(resp.ErrorKind)
		legacyUnsupported := kind == "unsupported_operation" ||
			(resp.Op == "" && (kind == "unsupported" || strings.Contains(resp.Error, "unsupported_operation")))
		if kind == "unsupported_operation" {
			kind = "unsupported"
		}
		if resp.Op != req.Op && !legacyUnsupported {
			return resp, fmt.Errorf("invalid fs-binding control error response: %w", err)
		}
		if kind == "" && strings.Contains(resp.Error, "unsupported_operation") {
			kind = "unsupported"
		}
		if kind != "" {
			msg := resp.Error
			if msg == "" {
				msg = err.Error()
			}
			return resp, &FSBindingError{Kind: kind, Message: msg}
		}
		if resp.Op == req.Op {
			return resp, err
		}
		return resp, fmt.Errorf("invalid fs-binding control response: %w", err)
	}
	if resp == nil || !resp.OK || resp.Op != req.Op || resp.MountPoint != mountPoint || resp.ErrorKind != "" {
		return resp, fmt.Errorf("unconfirmed fs-binding control response for %q", mountPoint)
	}
	if resp.FSBinding != nil {
		canon, verr := validateFSBindingResponse(resp.FSBinding)
		if verr != nil {
			return resp, fmt.Errorf("invalid fs_binding in control response: %w", verr)
		}
		resp.FSBinding.Path = canon
	}
	if len(paths) > 0 {
		if resp.Error != "" || resp.Recovering || len(resp.Paths) != len(paths) {
			return nil, fmt.Errorf("mount did not confirm all requested paths")
		}
		for i, item := range resp.Paths {
			if item.Path != paths[i] {
				return nil, fmt.Errorf("unexpected mount status path at index %d", i)
			}
			switch item.Storage {
			case "local-only", "local-conditional", "remote-persistent", "published":
			default:
				return nil, fmt.Errorf("unknown storage for path %q", item.Path)
			}
		}
	}
	if update == nil {
		return resp, nil
	}
	if update.FSID != "" {
		if resp.FSBinding == nil || resp.FSBinding.Path != update.Path || resp.FSBinding.FSID != update.FSID {
			return resp, fmt.Errorf("mount did not confirm the requested fs binding")
		}
		return resp, nil
	}
	if resp.FSBinding != nil {
		return resp, fmt.Errorf("mount did not confirm fs unbind")
	}
	return resp, nil
}

// Validate checks an update on both sides of the control socket. Nil queries the binding.
func (update *FSBindingUpdate) Validate() error {
	if update == nil {
		return nil
	}
	if _, err := mountstate.ValidateFSBindingPath(update.Path); err != nil {
		return err
	}
	if update.FSID != "" && update.ExpectedFSID != "" {
		return errors.New("fs_id and expected_fs_id are mutually exclusive")
	}
	if update.FSID == "" && update.ExpectedFSID == "" {
		return errors.New("fs binding update requires fs_id or expected_fs_id")
	}
	if update.FSID != "" {
		return mountstate.ValidatePublishedFSID(update.FSID)
	}
	return mountstate.ValidatePublishedFSID(update.ExpectedFSID)
}

func validateFSBindingResponse(binding *FSBinding) (string, error) {
	if binding == nil {
		return "", errors.New("nil binding")
	}
	canon, err := mountstate.ValidateFSBindingPath(binding.Path)
	if err != nil || canon != binding.Path {
		if err != nil {
			return "", err
		}
		return "", fmt.Errorf("non-canonical binding path %q", binding.Path)
	}
	if err := mountstate.ValidatePublishedFSID(binding.FSID); err != nil {
		return "", err
	}
	return canon, nil
}

// RequestToolMounts queries the local tool map, or conditionally applies one update.
func RequestToolMounts(ctx context.Context, socketPath, mountPoint string, update *ToolMountUpdate) (*StatusResponse, error) {
	if !filepath.IsAbs(mountPoint) {
		return nil, fmt.Errorf("absolute mountpoint required")
	}
	req := DrainRequest{Op: "tool-mounts", TimeoutMS: DefaultDrainTimeout.Milliseconds(), ToolMount: update}
	resp, err := exchangeStatus(ctx, socketPath, DefaultDrainTimeout, mountPoint, req)
	if err != nil {
		return nil, err
	}
	if resp.Op != req.Op || resp.MountPoint != mountPoint || resp.ToolMounts == nil {
		return nil, fmt.Errorf("unconfirmed tool mapping response for %q", mountPoint)
	}
	for path, id := range resp.ToolMounts {
		if canonical, err := viewprotocol.CanonicalizeViewPath(path); err != nil || canonical != path || path == "/" || !viewprotocol.IsCanonicalLayerID(id) {
			return nil, fmt.Errorf("invalid tool mapping from %q", mountPoint)
		}
	}
	if update != nil && resp.ToolMounts[update.Path] != update.LayerID {
		return nil, fmt.Errorf("mount did not confirm the requested tool mapping")
	}
	return resp, nil
}
