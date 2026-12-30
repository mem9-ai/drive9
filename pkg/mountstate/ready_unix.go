//go:build !windows

package mountstate

import (
	"encoding/binary"
	"io"
	"os"
	"os/exec"
	"strconv"
	"syscall"
)

// Only direct drive9 children participate. A new pipe belongs to exactly one
// spawn, including restarts. No descriptor number is persisted for replay.
const readyParent = "DRIVE9_INTERNAL_READY_PARENT"

// StartWithReady starts cmd and returns a single worker PID after readiness.
// A closed channel without a PID means the child exited without announcing
// readiness. The caller still owns Wait and the authoritative exit status.
func StartWithReady(cmd *exec.Cmd, enabled bool) (<-chan int, error) {
	if !enabled {
		return nil, cmd.Start()
	}
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer func() { _ = w.Close() }()
	if len(cmd.ExtraFiles) != 0 {
		_ = r.Close()
		return nil, os.ErrInvalid
	}
	cmd.ExtraFiles = []*os.File{w}
	cmd.Env = append(cmd.Environ(), readyParent+"="+strconv.Itoa(os.Getpid()))
	if err := cmd.Start(); err != nil {
		_ = r.Close()
		return nil, err
	}
	ready := make(chan int, 1)
	go func() {
		defer close(ready)
		defer func() { _ = r.Close() }()
		var data [4]byte
		if _, err := io.ReadFull(r, data[:]); err == nil {
			if pid := int(binary.BigEndian.Uint32(data[:])); pid > 0 {
				ready <- pid
			}
		}
	}()
	return ready, nil
}

// TakeReadyPipe claims the inherited descriptor before running any helpers.
// It is taken out of the environment and never inherited by a grandchild.
func TakeReadyPipe() *os.File {
	parent := os.Getenv(readyParent)
	if parent == "" {
		return nil
	}
	_ = os.Unsetenv(readyParent)
	if parent != strconv.Itoa(os.Getppid()) {
		return nil
	}
	const fd = 3 // exec.Cmd.ExtraFiles[0]
	var st syscall.Stat_t
	if syscall.Fstat(fd, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		return nil
	}
	syscall.CloseOnExec(fd)
	return os.NewFile(fd, "mount-ready")
}
