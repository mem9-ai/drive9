package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

const (
	fsBindingExitPermanent = 5
	fsBindingExitTransient = 6
)

type fsBindingExitError struct {
	code    int
	message string
}

func (e *fsBindingExitError) Error() string { return e.message }
func (e *fsBindingExitError) ExitCode() int { return e.code }

// FSBinding implements `drive9 mount bind|binding|unbind` against a live Main
// v2 FUSE mount's local control socket.
func FSBinding(op string, args []string) error {
	if op != "bind" && op != "binding" && op != "unbind" {
		return fmt.Errorf("unknown mount binding command %q", op)
	}
	flags := flag.NewFlagSet("mount "+op, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var points repeatStrings
	flags.Var(&points, "mount", "one local FUSE mountpoint (required)")
	asJSON := flags.Bool("json", false, "print JSON")
	var path, fsID, expectedFSID string
	switch op {
	case "bind":
		flags.StringVar(&path, "path", "", "mount-internal canonical binding path")
		flags.StringVar(&fsID, "fs-id", "", "Published FS drive ID")
	case "unbind":
		flags.StringVar(&path, "path", "", "mount-internal canonical binding path")
		flags.StringVar(&expectedFSID, "expected-fs-id", "", "expected Published FS drive ID")
	}
	usage := fsBindingUsage(op)
	if err := flags.Parse(normalizeHelpFlags(args, flags)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return printLayerHelp(flags, usage)
		}
		return err
	}
	if flags.NArg() != 0 || len(points) != 1 || points[0] == "" {
		return errors.New(usage)
	}

	canonicalPath := ""
	if op != "binding" {
		var err error
		canonicalPath, err = mountstate.ValidateFSBindingPath(path)
		if err != nil || canonicalPath != path {
			if err != nil {
				return fmt.Errorf("--path: %w", err)
			}
			return fmt.Errorf("--path: invalid non-canonical path %q", path)
		}
	}

	switch op {
	case "binding":
		resp, err := requestFSBindings(points[0], nil)
		if err != nil {
			return err
		}
		if resp.FSBinding == nil {
			if *asJSON {
				return json.NewEncoder(os.Stdout).Encode(fsBindingOutput{Bound: false})
			}
			_, err = fmt.Fprintln(os.Stdout, "not bound")
			return err
		}
		return printFSBinding(*asJSON, fsBindingOutput{
			Bound: true, Path: resp.FSBinding.Path, FSID: resp.FSBinding.FSID, ReadOnly: true,
		})

	case "bind":
		if fsID == "" {
			return errors.New("--fs-id is required")
		}
		if err := mountstate.ValidatePublishedFSID(fsID); err != nil {
			return fmt.Errorf("--fs-id: %w", err)
		}
		resp, err := requestFSBindings(points[0], &mountcontrol.FSBindingUpdate{Path: canonicalPath, FSID: fsID})
		if err != nil {
			return err
		}
		return printFSBinding(*asJSON, fsBindingOutput{
			Bound: true, Path: resp.FSBinding.Path, FSID: resp.FSBinding.FSID, ReadOnly: true,
		})

	case "unbind":
		if !flagProvided(flags, "expected-fs-id") {
			resp, err := requestFSBindings(points[0], nil)
			if err != nil {
				return err
			}
			if resp.FSBinding == nil || resp.FSBinding.Path != canonicalPath {
				return fmt.Errorf("no published fs binding at %q on %q", canonicalPath, points[0])
			}
			expectedFSID = resp.FSBinding.FSID
		}
		if expectedFSID == "" {
			return errors.New("--expected-fs-id must be non-empty")
		}
		if err := mountstate.ValidatePublishedFSID(expectedFSID); err != nil {
			return fmt.Errorf("--expected-fs-id: %w", err)
		}
		if _, err := requestFSBindings(points[0], &mountcontrol.FSBindingUpdate{Path: canonicalPath, ExpectedFSID: expectedFSID}); err != nil {
			return err
		}
		if *asJSON {
			return json.NewEncoder(os.Stdout).Encode(fsBindingOutput{Bound: false, Path: canonicalPath})
		}
		_, err := fmt.Fprintf(os.Stdout, "unbound\t%s\n", canonicalPath)
		return err
	}
	return nil
}

type fsBindingOutput struct {
	Bound    bool   `json:"bound"`
	Path     string `json:"path,omitempty"`
	FSID     string `json:"fs_id,omitempty"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

func printFSBinding(asJSON bool, out fsBindingOutput) error {
	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	_, err := fmt.Fprintf(os.Stdout, "bound\t%s\t%s\tread-only\n", out.Path, out.FSID)
	return err
}

func fsBindingUsage(op string) string {
	switch op {
	case "bind":
		return "usage: drive9 mount bind --mount <mountpoint> --fs-id ID --path <path> [--json]"
	case "binding":
		return "usage: drive9 mount binding --mount <mountpoint> [--json]"
	case "unbind":
		return "usage: drive9 mount unbind --mount <mountpoint> --path <path> [--expected-fs-id ID] [--json]"
	default:
		return "usage: drive9 mount <bind|binding|unbind>"
	}
}

func requestFSBindings(point string, update *mountcontrol.FSBindingUpdate) (*mountcontrol.StatusResponse, error) {
	point, socket, err := resolveMountControlSocket(point)
	if err != nil {
		return nil, err
	}
	resp, err := mountcontrol.RequestFSBindings(context.Background(), socket, point, update)
	if err != nil {
		var bindingErr *mountcontrol.FSBindingError
		if errors.As(err, &bindingErr) {
			switch bindingErr.Kind {
			case "permanent", "unsupported":
				return resp, &fsBindingExitError{code: fsBindingExitPermanent, message: fmt.Sprintf("mount %q: %v", point, err)}
			case "transient":
				return resp, &fsBindingExitError{code: fsBindingExitTransient, message: fmt.Sprintf("mount %q: %v", point, err)}
			}
		}
		return resp, fmt.Errorf("mount %q: %w", point, err)
	}
	return resp, nil
}
