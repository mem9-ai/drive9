package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/publishedfs"
	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

type fsBindingReceipt struct {
	Path     string `json:"path"`
	FSID     string `json:"fs_id"`
	ReadOnly bool   `json:"read_only"`
}

type fsUnbindReceipt struct {
	Path   string `json:"path"`
	Status string `json:"status"`
}

func FSBinding(op string, args []string) error {
	if op != "bind" && op != "binding" && op != "unbind" {
		return fmt.Errorf("unknown Published FS binding command %q", op)
	}
	flags := flag.NewFlagSet("fs "+op, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var point, expected string
	var asJSON bool
	pointGiven := false
	flags.Func("mount", "", func(value string) error {
		if pointGiven {
			return errors.New("--mount specified multiple times")
		}
		pointGiven = true
		point = value
		return nil
	})
	if op == "unbind" {
		expectedGiven := false
		flags.Func("expected-fs-id", "", func(value string) error {
			if expectedGiven {
				return errors.New("--expected-fs-id specified multiple times")
			}
			expectedGiven = true
			expected = value
			return nil
		})
	}
	flags.BoolVar(&asJSON, "json", false, "print JSON")
	nargs := 1
	usage := "usage: drive9 fs " + op + " --mount <mountpoint> [--json] "
	switch op {
	case "bind":
		nargs = 2
		usage += "<fs-id> "
	case "unbind":
		usage += "[--expected-fs-id ID] "
	}
	usage += "<mount-relative-path>"
	if err := flags.Parse(normalizeHelpFlags(args, flags)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return printFSCommandHelp(flags, usage)
		}
		return err
	}
	if flags.NArg() != nargs {
		return errors.New(usage)
	}
	if err := rejectEmptyFlag("mount", point, pointGiven); err != nil {
		return err
	}
	if point == "" {
		return errors.New("a local FUSE mountpoint is required (--mount)")
	}
	pathArg := flags.Arg(nargs - 1)
	path, err := viewprotocol.CanonicalizeViewPath(pathArg)
	if err != nil || path != pathArg || path == "/" {
		return fmt.Errorf("invalid Published FS binding path %q: use an absolute path below the mount root", pathArg)
	}
	if op == "unbind" {
		expectedGiven := flags.Lookup("expected-fs-id") != nil && flagProvided(flags, "expected-fs-id")
		if expectedGiven {
			if err := publishedfs.ValidateID(expected); err != nil {
				return fmt.Errorf("--expected-fs-id: %w", err)
			}
		}
		if !expectedGiven || expected == "" {
			bindings, err := requestFSBindings(point, nil)
			if err != nil {
				return err
			}
			expected = bindings[path]
			if expected == "" {
				return fmt.Errorf("no Published FS is bound at %q on %q", path, point)
			}
		}
		_, err := requestFSBindings(point, &mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: expected})
		if err != nil {
			return err
		}
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(fsUnbindReceipt{Path: path, Status: "unbound"})
		}
		_, err = fmt.Fprintf(os.Stdout, "unbound path=%s\n", path)
		return err
	}
	var update *mountcontrol.FSBindingUpdate
	if op == "bind" {
		fsID := flags.Arg(0)
		if err := publishedfs.ValidateID(fsID); err != nil {
			return fmt.Errorf("invalid Published FS id %q: %w", fsID, err)
		}
		update = &mountcontrol.FSBindingUpdate{Path: path, FSID: fsID}
	}
	bindings, err := requestFSBindings(point, update)
	if err != nil {
		return err
	}
	id := bindings[path]
	if id == "" {
		return fmt.Errorf("no Published FS is bound at %q on %q", path, point)
	}
	if op == "bind" && id != update.FSID {
		return fmt.Errorf("mount did not confirm the requested Published FS binding at %q", path)
	}
	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(fsBindingReceipt{Path: path, FSID: id, ReadOnly: true})
	}
	_, err = fmt.Fprintf(os.Stdout, "%s\t%s\tread-only\n", path, id)
	return err
}
