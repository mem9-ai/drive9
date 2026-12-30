//go:build !windows

package mountstate

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestReadyPipe(t *testing.T) {
	if mode := os.Getenv("DRIVE9_TEST_READY_CHILD"); mode != "" {
		w := TakeReadyPipe()
		if w == nil || os.Getenv(readyParent) != "" {
			t.Fatal("missing or leaked pipe")
		}
		if mode == "success" {
			NotifyReady(w, os.Getpid())
		}
		return
	}
	for _, mode := range []string{"success", "early-exit"} {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReadyPipe$")
		cmd.Env = append(os.Environ(), "DRIVE9_TEST_READY_CHILD="+mode)
		ready, err := StartWithReady(cmd, true)
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Fatal(err)
		}
		select {
		case pid, ok := <-ready:
			if ok != (mode == "success") || ok && pid != cmd.Process.Pid {
				t.Errorf("%s got pid=%d ok=%v", mode, pid, ok)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("writer leaked")
		}
	}
}
