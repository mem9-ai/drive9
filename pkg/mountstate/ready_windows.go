package mountstate

import (
	"os"
	"os/exec"
)

func StartWithReady(cmd *exec.Cmd, enabled bool) (<-chan int, error) { return nil, cmd.Start() }
func TakeReadyPipe() *os.File                                        { return nil }
