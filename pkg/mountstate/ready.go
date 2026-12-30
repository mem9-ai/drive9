package mountstate

import (
	"encoding/binary"
	"os"
)

// NotifyReady is best effort. A launcher exiting must not take down a mount.
func NotifyReady(pipe *os.File, workerPID int) {
	if pipe == nil {
		return
	}
	var data [4]byte
	binary.BigEndian.PutUint32(data[:], uint32(workerPID))
	_, _ = pipe.Write(data[:])
	_ = pipe.Close()
}
