package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/pathutil"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

func layerPublish(c *client.Client, args []string) error {
	const usage = "usage: drive9 fs layer publish [--json] <layer-id>"
	fs := flag.NewFlagSet("fs layer publish", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(normalizeHelpFlags(args, fs)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return printLayerHelp(fs, usage)
		}
		return err
	}
	if fs.NArg() != 1 {
		return errors.New(usage)
	}
	out, err := c.PublishLayer(context.Background(), fs.Arg(0))
	if err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	_, err = fmt.Fprintln(os.Stdout, out.LayerID)
	return err
}

func layerBinding(c *client.Client, op string, args []string) error {
	fs := flag.NewFlagSet("fs layer "+op, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "print JSON")
	usage := "usage: drive9 fs layer " + op + " [--json] <path>"
	nargs := 1
	var expected, ifMatch string
	switch op {
	case "bind":
		fs.StringVar(&expected, "expected-layer-id", "", "current layer ID when switching versions")
		usage = "usage: drive9 fs layer bind [--expected-layer-id ID] [--json] <layer-id> <path>"
		nargs = 2
	case "unbind":
		fs.StringVar(&ifMatch, "if-match", "", "binding ETag returned by layer binding")
		usage = "usage: drive9 fs layer unbind [--if-match ETAG] [--json] <path>"
	}
	if err := fs.Parse(normalizeHelpFlags(args, fs)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return printLayerHelp(fs, usage)
		}
		return err
	}
	if fs.NArg() != nargs {
		return errors.New(usage)
	}

	rawPath := fs.Arg(nargs - 1)
	c, path, _, remote, err := fsClientForRemoteArg(c, rawPath)
	if err != nil {
		return err
	}
	if !remote {
		return fmt.Errorf("expected a Drive9 binding path, got %q", rawPath)
	}
	path, err = pathutil.Canonicalize(path)
	if err != nil {
		return err
	}
	ctx := context.Background()
	var out *client.LayerBinding
	switch op {
	case "bind":
		req := client.LayerBindingRequest{LayerID: fs.Arg(0)}
		if flagProvided(fs, "expected-layer-id") {
			req.ExpectedLayerID = &expected
		}
		out, err = c.PutLayerBinding(ctx, path, req)
	case "binding":
		out, err = c.GetLayerBinding(ctx, path)
	case "unbind":
		if flagProvided(fs, "if-match") && strings.TrimSpace(ifMatch) == "" {
			return errors.New("--if-match requires a binding ETag")
		}
		err = c.DeleteLayerBinding(ctx, path, ifMatch)
	}
	if err != nil {
		return err
	}
	if op != "binding" {
		if err := refreshLocalLayerBinding(ctx, c, path); err != nil {
			return fmt.Errorf("layer %s committed on server at %q, local mount refresh unconfirmed: %w", op, path, err)
		}
	}
	if op == "unbind" {
		if *asJSON {
			return json.NewEncoder(os.Stdout).Encode(map[string]string{"path": path, "status": "unbound"})
		}
		_, err := fmt.Fprintf(os.Stdout, "unbound path=%s\n", path)
		return err
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	if op == "binding" {
		_, err := fmt.Fprintf(os.Stdout, "%s\t%s\tetag=%s\n", out.Path, out.LayerID, out.ETag)
		return err
	}
	_, err = fmt.Fprintf(os.Stdout, "%s\t%s\n", out.Path, out.LayerID)
	return err
}

func refreshLocalLayerBinding(ctx context.Context, c *client.Client, path string) error {
	tenantID := sync.OnceValues(func() (string, error) {
		identityCtx, cancel := context.WithTimeout(ctx, fsClientWarmTimeout)
		defer cancel()
		return c.GetMigrationTenantID(identityCtx)
	})
	scope := mountcontrol.BindingRefreshScope{Endpoint: mountcontrol.BindingRefreshEndpoint(c.BaseURL()), Path: path}
	if os.Getenv(mountstate.StagingPublishedOpenEnv) == "1" {
		return refreshStagingLayerBinding(ctx, c, scope, tenantID)
	}
	return refreshStandardLayerBinding(ctx, c, scope, tenantID)
}

func refreshStandardLayerBinding(ctx context.Context, c *client.Client, scope mountcontrol.BindingRefreshScope, tenantID func() (string, error)) error {
	sockets, socketsErr := mountstate.ListControlSockets()
	states, statesErr := mountstate.ListLiveMountProcessStates()
	registered := make(map[string]mountstate.LiveMountProcess)
	for _, state := range states {
		socket := state.ControlSocket
		if socket == "" {
			socket = mountstate.ControlSocketPath(state.MountPoint)
		}
		registered[socket] = state
	}
	refreshErr := errors.Join(socketsErr, statesErr)
	refresh := func(socket string, mount mountstate.LiveMountProcess) {
		result, err := mountcontrol.RequestBindingRefresh(ctx, socket, scope, tenantID)
		if err == nil {
			return
		}
		// A replaced socket may lead to a different worker before the probe
		// returns. Its error does not belong to the registered mount.
		registeredPeer := !result.Connected || result.PeerPID == mount.WorkerProcessID
		if result.Matched || result.TenantUnconfirmed || (registeredPeer && mount.WorkerStillLive() &&
			registeredBindingMountMatches(ctx, c, scope, mount.ProcessState, tenantID)) {
			refreshErr = errors.Join(refreshErr, err)
		}
	}
	for _, socket := range sockets {
		refresh(socket, registered[socket])
		delete(registered, socket)
	}
	for socket, mount := range registered {
		if mount.MountKind != mountstate.MountKindFUSE || !mount.WorkerStillLive() {
			continue
		}
		if err := mountstate.CheckRegisteredControlSocket(socket); err != nil {
			if registeredBindingMountMatches(ctx, c, scope, mount.ProcessState, tenantID) {
				refreshErr = errors.Join(refreshErr, fmt.Errorf("mount %q control socket unavailable: %w", mount.MountPoint, err))
			}
			continue
		}
		// The worker can prove its scope even when credentials were omitted
		// from the registration. Use persisted scope only to attribute failures.
		refresh(socket, mount)
	}
	return refreshErr
}

var listStagingBindingWorkers = mountstate.ListBindingWorkers

func refreshStagingLayerBinding(ctx context.Context, c *client.Client, scope mountcontrol.BindingRefreshScope, tenantID func() (string, error)) error {
	sockets, socketErr := mountstate.ListControlSockets()
	states, stateErr := mountstate.ListLiveMountProcessStates()
	workers, workerErr := listStagingBindingWorkers()
	var refreshErr error
	for _, scan := range []struct {
		name string
		err  error
	}{
		{"control sockets", socketErr},
		{"mount process states", stateErr},
		{"binding workers", workerErr},
	} {
		if scan.err != nil {
			refreshErr = errors.Join(refreshErr, fmt.Errorf("discover local %s: %w", scan.name, scan.err))
		}
	}

	registered := make(map[string][]mountstate.LiveMountProcess)
	for _, socket := range sockets {
		registered[socket] = nil
	}
	for _, state := range states {
		socket := state.ControlSocket
		if socket == "" {
			socket = mountstate.ControlSocketPath(state.MountPoint)
		}
		registered[socket] = append(registered[socket], state)
	}
	for _, worker := range workers {
		socket := worker.ControlSocket
		peers := slices.DeleteFunc(registered[socket], func(state mountstate.LiveMountProcess) bool {
			return state.WorkerProcessID == worker.WorkerProcessID && state.WorkerStarted == worker.WorkerStarted
		})
		registered[socket] = append(peers, worker)
	}

	for socket, mounts := range registered {
		var candidates []mountstate.LiveMountProcess
		var registeredPIDs []int
		for _, mount := range mounts {
			if bindingMountOutsideScope(scope, mount) {
				continue
			}
			live, err := mount.WorkerLiveness()
			if err != nil && (mount.BindingEndpoint != "" || mount.LayerID == "") {
				refreshErr = errors.Join(refreshErr, fmt.Errorf("inspect mount %q worker: %w", mount.MountPoint, err))
			}
			if live {
				candidates = append(candidates, mount)
				if mount.BindingEndpoint != "" {
					registeredPIDs = append(registeredPIDs, mount.WorkerProcessID)
				}
			}
		}
		if len(mounts) != 0 && len(candidates) == 0 {
			continue
		}
		var result mountcontrol.BindingRefreshResult
		err := mountstate.CheckRegisteredControlSocket(socket)
		if err != nil {
			err = fmt.Errorf("control socket unavailable: %w", err)
		} else {
			result, err = mountcontrol.RequestBindingRefresh(ctx, socket, scope, tenantID, registeredPIDs...)
		}
		if result.Matched || result.TenantUnconfirmed {
			refreshErr = errors.Join(refreshErr, err)
		}
		for _, mount := range candidates {
			if result.Connected && result.PeerPID != mount.WorkerProcessID {
				if mount.BindingEndpoint != "" {
					refreshErr = errors.Join(refreshErr, fmt.Errorf("mount %q control socket reached a different worker", mount.MountPoint))
				}
				continue
			}
			if err == nil || result.Matched || result.TenantUnconfirmed {
				continue
			}
			live, livenessErr := mount.WorkerLiveness()
			if livenessErr != nil && (mount.BindingEndpoint != "" || mount.LayerID == "") {
				refreshErr = errors.Join(refreshErr, fmt.Errorf("inspect mount %q worker: %w", mount.MountPoint, livenessErr))
			}
			if !live {
				continue
			}
			cause := err
			if mount.BindingEndpoint == "" {
				// A legacy record for an explicit --layer mount doesn't establish
				// consumer-disk scope. A live handshake may have matched a newer view.
				if mount.LayerID != "" || (result.Legacy && (mount.APIKey == "" || mount.Server == "")) {
					continue
				}
				different, identityErr := registeredBindingMountDifferentTenant(ctx, c, mount.ProcessState, tenantID)
				if different {
					continue
				}
				cause = errors.Join(cause, identityErr)
			}
			refreshErr = errors.Join(refreshErr, fmt.Errorf("mount %q: %w", mount.MountPoint, cause))
		}
	}
	return refreshErr
}

func bindingMountOutsideScope(scope mountcontrol.BindingRefreshScope, mount mountstate.LiveMountProcess) bool {
	if mount.MountKind != mountstate.MountKindFUSE ||
		mount.CredentialKind == mountstate.CredentialKindToken || mount.Token != "" {
		return true
	}
	endpoint := mount.BindingEndpoint
	if endpoint == "" && mount.Server != "" {
		endpoint = mountcontrol.BindingRefreshEndpoint(mount.Server)
	}
	if endpoint != "" && endpoint != scope.Endpoint {
		return true
	}
	root, err := mountpath.NormalizeRoot(mount.RemoteRoot)
	return err == nil && !viewprotocol.PathWithinBaseRoot(root, scope.Path) && !viewprotocol.PathWithinBaseRoot(scope.Path, root)
}

func registeredBindingMountDifferentTenant(ctx context.Context, c *client.Client, state mountstate.ProcessState, tenantID func() (string, error)) (bool, error) {
	if state.APIKey == "" || state.Server == "" || state.APIKey == c.APIKey() {
		return false, nil
	}
	target, err := tenantID()
	if err != nil {
		return false, err
	}
	// Resolve an alternate mount credential only against its recorded, matching server.
	ctx, cancel := context.WithTimeout(ctx, fsClientWarmTimeout)
	defer cancel()
	mountTenant, err := client.New(c.BaseURL(), state.APIKey).GetMigrationTenantID(ctx)
	return err == nil && mountTenant != target, err
}

// A failed legacy probe belongs to a mount only if its saved filesystem
// identity independently matches. Unscoped workers still negotiate live.
func registeredBindingMountMatches(ctx context.Context, c *client.Client, scope mountcontrol.BindingRefreshScope, state mountstate.ProcessState, tenantID func() (string, error)) bool {
	if state.MountKind != mountstate.MountKindFUSE || state.LayerID != "" ||
		state.CredentialKind == mountstate.CredentialKindToken || state.Token != "" || state.APIKey == "" ||
		state.Server == "" || mountcontrol.BindingRefreshEndpoint(state.Server) != scope.Endpoint {
		return false
	}
	root, err := mountpath.NormalizeRoot(state.RemoteRoot)
	if err != nil || (!viewprotocol.PathWithinBaseRoot(root, scope.Path) && !viewprotocol.PathWithinBaseRoot(scope.Path, root)) {
		return false
	}
	different, err := registeredBindingMountDifferentTenant(ctx, c, state, tenantID)
	return err == nil && !different
}
