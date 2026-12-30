//go:build linux

package posix

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

var readProcStatus = os.ReadFile

func processSupplementaryGroups(pid uint32) []uint32 {
	if pid == 0 {
		return nil
	}
	data, err := readProcStatus(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return nil
	}
	return parseProcStatusGroups(data)
}

func parseProcStatusGroups(status []byte) []uint32 {
	for _, line := range strings.Split(string(status), "\n") {
		if !strings.HasPrefix(line, "Groups:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "Groups:"))
		out := make([]uint32, 0, len(fields))
		for _, f := range fields {
			v, err := strconv.ParseUint(f, 10, 32)
			if err != nil {
				continue
			}
			out = append(out, uint32(v))
		}
		return out
	}
	return nil
}
