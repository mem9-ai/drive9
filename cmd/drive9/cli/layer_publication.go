package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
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

func layerBinding(op string, args []string) error {
	flags := flag.NewFlagSet("fs layer "+op, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var points repeatStrings
	flags.Var(&points, "mount", "one local FUSE mountpoint (required)")
	asJSON := flags.Bool("json", false, "print JSON")
	usage := "usage: drive9 fs layer " + op + " --mount <mountpoint> [--json] "
	var expected string
	nargs := 1
	switch op {
	case "bind":
		flags.StringVar(&expected, "expected-layer-id", "", "current layer ID when switching versions")
		usage += "[--expected-layer-id ID] <layer-id> "
		nargs++
	case "unbind":
		flags.StringVar(&expected, "expected-layer-id", "", "current layer ID (required)")
		usage += "--expected-layer-id ID "
	}
	usage += "<mount-relative-path>"
	if err := flags.Parse(normalizeHelpFlags(args, flags)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return printLayerHelp(flags, usage)
		}
		return err
	}
	if flags.NArg() != nargs || len(points) != 1 || points[0] == "" || op == "unbind" && expected == "" {
		return errors.New(usage)
	}
	path, err := viewprotocol.CanonicalizeViewPath(flags.Arg(nargs - 1))
	if err != nil || path == "/" {
		return fmt.Errorf("invalid tool path %q: use an absolute path below the mount root", flags.Arg(nargs-1))
	}
	var update *mountcontrol.ToolMountUpdate
	if op != "binding" {
		if flagProvided(flags, "expected-layer-id") {
			if err := viewprotocol.ValidateLayerID(expected); err != nil {
				return fmt.Errorf("--expected-layer-id: %w", err)
			}
		}
		update = &mountcontrol.ToolMountUpdate{Path: path, ExpectedLayerID: expected}
		if op == "bind" {
			update.LayerID = flags.Arg(0)
			if err := viewprotocol.ValidateLayerID(update.LayerID); err != nil {
				return err
			}
		}
	}
	tools, err := requestToolMounts(points[0], update)
	if err != nil {
		return err
	}
	id := tools[path]
	if op == "unbind" {
		if *asJSON {
			return json.NewEncoder(os.Stdout).Encode(map[string]string{"path": path, "status": "unbound"})
		}
		_, err = fmt.Fprintf(os.Stdout, "unbound path=%s\n", path)
		return err
	}
	if id == "" {
		return fmt.Errorf("no published layer mounted at %q on %q", path, points[0])
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(map[string]string{"path": path, "layer_id": id})
	}
	_, err = fmt.Fprintf(os.Stdout, "%s\t%s\n", path, id)
	return err
}
