package cli

import (
	"fmt"
	"os"
	"strings"
)

// confirmDestructiveAction is the shared interactive gate for commands that
// irreversibly delete server state (for example `drive9 delete` and backup
// delete). In non-interactive shells the caller must pass -y/--yes explicitly.
func confirmDestructiveAction(skip bool, warning ...string) error {
	if skip {
		return nil
	}
	if !isTerminal(os.Stdin) {
		return fmt.Errorf("refusing to delete without confirmation in non-interactive mode; pass -y to confirm")
	}
	for _, line := range warning {
		fmt.Fprintln(os.Stderr, line)
	}
	fmt.Fprint(os.Stderr, "Continue? [y/N]: ")
	var answer string
	if _, err := fmt.Fscanln(os.Stdin, &answer); err != nil {
		return fmt.Errorf("delete cancelled")
	}
	switch strings.ToLower(strings.TrimSpace(answer)) {
	case "y", "yes":
		return nil
	default:
		return fmt.Errorf("delete cancelled")
	}
}
