package fuse

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

func setReadAheadKB(mountPoint, source string, kb uint32) error {
	return setReadAheadKBAt(mountPoint, source, kb, procMountInfoPath, "/sys/class/bdi")
}

// Keep the mount pinned while updating the BDI. If the mount disappeared
// before open, st_dev could belong to the parent filesystem instead.
func setReadAheadKBAt(mountPoint, source string, kb uint32, mountInfoPath, bdiDir string) error {
	pageKB := uint32(os.Getpagesize() / 1024)
	if kb%pageKB != 0 {
		return fmt.Errorf("expected a multiple of the kernel page size (%d KiB)", pageKB)
	}
	fd, err := unix.Open(mountPoint, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	dev := readAheadDevice(st.Dev)
	paths, _ := mountTableCandidates(mountPoint)
	table, err := os.ReadFile(mountInfoPath)
	if err != nil {
		return err
	}
	if !matchesDrive9Mount(table, paths, dev, source) {
		return fmt.Errorf("could not verify Drive9 mount on device %s", dev)
	}
	return writeReadAheadKB(filepath.Join(bdiDir, dev, "read_ahead_kb"), kb)
}

func readAheadDevice(dev uint64) string {
	return fmt.Sprintf("%d:%d", unix.Major(dev), unix.Minor(dev))
}

func matchesDrive9Mount(table []byte, paths map[string]bool, dev, source string) bool {
	if !strings.HasPrefix(source, "drive9-") || source == "drive9-" {
		return false
	}
	for line := range strings.SplitSeq(string(table), "\n") {
		left, right, ok := strings.Cut(line, " - ")
		if !ok || !strings.HasPrefix(right, "fuse.drive9 "+source+" ") {
			continue
		}
		fields := strings.Fields(left)
		if len(fields) >= 6 && fields[2] == dev && fields[3] == "/" && paths[decodeMountInfoField(fields[4])] {
			return true
		}
	}
	return false
}

func writeReadAheadKB(path string, kb uint32) error {
	// Open only an existing sysfs attribute. Read-only containers and
	// unprivileged mounts may lack access even when FUSE works normally.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	want := fmt.Sprint(kb)
	_, err = f.WriteString(want + "\n")
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if got := strings.TrimSpace(string(data)); got != want {
		return fmt.Errorf("%s reports %q, expected %s", path, got, want)
	}
	return nil
}
