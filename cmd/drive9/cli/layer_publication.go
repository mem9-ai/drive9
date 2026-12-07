package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/pathutil"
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
			return fmt.Errorf("layer %s committed on server at %q, local mount refresh failed: %w", op, path, err)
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
	sockets, err := mountstate.ListControlSockets()
	if err != nil || len(sockets) == 0 {
		return err
	}

	identityCtx, cancel := context.WithTimeout(ctx, fsClientWarmTimeout)
	defer cancel()
	tenantID, err := c.GetMigrationTenantID(identityCtx)
	if err != nil {
		return err
	}

	req := mountcontrol.BindingRefreshRequest{TenantID: tenantID, Path: path}
	var refreshErr error
	for _, socket := range sockets {
		if err := mountcontrol.RequestBindingRefresh(ctx, socket, req); err != nil &&
			!errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ECONNREFUSED) {
			refreshErr = errors.Join(refreshErr, err)
		}
	}
	return refreshErr
}
