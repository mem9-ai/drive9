package fuse

import (
	"context"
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
	fd, device, err := pinReadAheadDevice(func() (int, error) {
		return unix.Open(mountPoint, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	}, unix.Fstat)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	dev := readAheadDevice(device)
	paths, conclusive := mountTableCandidates(mountPoint)
	if !conclusive {
		return fmt.Errorf("could not resolve Drive9 mount path %q", mountPoint)
	}
	table, err := os.ReadFile(mountInfoPath)
	if err != nil {
		return err
	}
	if !matchesDrive9Mount(table, paths, dev, source) {
		return fmt.Errorf("could not verify Drive9 mount on device %s", dev)
	}
	return writeReadAheadKB(filepath.Join(bdiDir, dev, "read_ahead_kb"), kb)
}

// A replacement FUSE mount can stall either open or fstat. The unbuffered
// handoff transfers ownership only while the caller is waiting. A late
// probe closes its own descriptor and can never reach the sysfs write.
func pinReadAheadDevice(open func() (int, error), stat func(int, *unix.Stat_t) error) (int, uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), candidateResolveTimeout)
	defer cancel()
	type result struct {
		fd  int
		dev uint64
		err error
	}
	ready := make(chan result)
	go func() {
		fd, err := open()
		opened := err == nil
		var st unix.Stat_t
		if opened && ctx.Err() == nil {
			err = stat(fd, &st)
		}
		select {
		case ready <- result{fd, st.Dev, err}:
			if err == nil {
				return // caller owns the pin
			}
		case <-ctx.Done():
		}
		if opened {
			_ = unix.Close(fd)
		}
	}()
	select {
	case r := <-ready:
		if r.err != nil {
			return -1, 0, r.err
		}
		if err := ctx.Err(); err != nil {
			_ = unix.Close(r.fd)
			return -1, 0, err
		}
		return r.fd, r.dev, nil
	case <-ctx.Done():
		return -1, 0, fmt.Errorf("probe read-ahead device: %w", ctx.Err())
	}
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
		fields := strings.SplitN(left, " ", 6)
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
