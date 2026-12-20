package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

// requestFSBindings resolves the selected local FUSE mount and sends one
// fs-bindings operation over its existing local control socket.
func requestFSBindings(point string, update *mountcontrol.FSBindingUpdate) (map[string]string, error) {
	if strings.TrimSpace(point) == "" {
		return nil, fmt.Errorf("a local FUSE mountpoint is required")
	}
	point, err := filepath.Abs(backgroundMountStatePoint(point))
	if err != nil {
		return nil, err
	}
	candidates := mountstate.ControlSocketPathCandidates(point)
	state, _, err := mountstate.ReadProcessState(point)
	if err == nil && state.ControlSocket != "" {
		if state.MountKind != "" && state.MountKind != mountstate.MountKindFUSE {
			return nil, fmt.Errorf("%q is not a FUSE mount", point)
		}
		candidates = append(candidates, state.ControlSocket)
	} else if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("mount %q: %w", point, err)
	}
	var socket string
	var found os.FileInfo
	for _, path := range candidates {
		if path == socket {
			continue
		}
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := mountstate.CheckRegisteredControlSocket(path); err != nil {
			return nil, err
		}
		if found != nil && !os.SameFile(found, info) {
			return nil, fmt.Errorf("ambiguous control sockets for mount %q", point)
		}
		socket, found = path, info
	}
	if socket == "" {
		return nil, fmt.Errorf("no control socket for mount %q", point)
	}
	resp, err := mountcontrol.RequestFSBindings(context.Background(), socket, point, update)
	if err != nil {
		return nil, fmt.Errorf("mount %q: %w", point, err)
	}
	return resp.FSBindings, nil
}
