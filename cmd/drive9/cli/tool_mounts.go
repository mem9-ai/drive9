package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func runToolMounts(args []string) error {
	var update *mountcontrol.ToolMountUpdate
	switch len(args) {
	case 1:
	case 4:
		if args[2] == "" || args[3] == "" {
			return errors.New("use - for an absent layer ID")
		}
		update = &mountcontrol.ToolMountUpdate{Path: args[1], LayerID: args[2], ExpectedLayerID: args[3]}
		if update.LayerID == "-" {
			update.LayerID = ""
		}
		if update.ExpectedLayerID == "-" {
			update.ExpectedLayerID = ""
		}
	default:
		return fmt.Errorf("usage: drive9 mount tool-mounts <mountpoint> [<path> <layer-id|-> <expected-layer-id|->]")
	}
	tools, err := requestToolMounts(args[0], update)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(tools)
}

// A supervisor may have recorded a socket in another runtime directory.
// Resolve the named mount before any write. Never try a second writer.
func requestToolMounts(point string, update *mountcontrol.ToolMountUpdate) (map[string]string, error) {
	point, socket, err := resolveMountControlSocket(point)
	if err != nil {
		return nil, err
	}
	resp, err := mountcontrol.RequestToolMounts(context.Background(), socket, point, update)
	if err != nil {
		return nil, fmt.Errorf("mount %q: %w", point, err)
	}
	return resp.ToolMounts, nil
}

func resolveMountControlSocket(point string) (string, string, error) {
	if strings.TrimSpace(point) == "" {
		return "", "", errors.New("a local FUSE mountpoint is required")
	}
	point, err := filepath.Abs(backgroundMountStatePoint(point))
	if err != nil {
		return "", "", err
	}
	candidates := mountstate.ControlSocketPathCandidates(point)
	state, _, err := mountstate.ReadProcessState(point)
	if err == nil && state.ControlSocket != "" {
		if state.MountKind != "" && state.MountKind != mountstate.MountKindFUSE {
			return "", "", fmt.Errorf("%q is not a FUSE mount", point)
		}
		candidates = append(candidates, state.ControlSocket)
	} else if err != nil && !os.IsNotExist(err) {
		return "", "", fmt.Errorf("mount %q: %w", point, err)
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
			return "", "", err
		}
		if err := mountstate.CheckRegisteredControlSocket(path); err != nil {
			return "", "", err
		}
		if found != nil && !os.SameFile(found, info) {
			return "", "", fmt.Errorf("ambiguous control sockets for mount %q", point)
		}
		socket, found = path, info
	}
	if socket == "" {
		return "", "", fmt.Errorf("no control socket for mount %q", point)
	}
	return point, socket, nil
}
