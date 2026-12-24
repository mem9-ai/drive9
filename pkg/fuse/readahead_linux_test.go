package fuse

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"golang.org/x/sys/unix"
)

func TestReadAheadMountIdentity(t *testing.T) {
	table := []byte("11 9 8:1 / /data rw - ext4 /dev/sda rw\n" +
		"12 9 0:42 / /data/other rw - fuse.drive9 drive9-a rw\n" +
		"13 9 0:43 / /data/my\\040drive rw shared:12 - fuse.drive9 drive9-a rw\n" +
		"14 9 0:44 / /data/my\\040drive rw - fuse.other drive9-a rw\n" +
		"15 9 0:45 /sub /data/my\\040drive rw - fuse.drive9 drive9-a rw\n" +
		"16 9 0:46 / /data/my\\040drive rw - fuse.drive9 drive9-ab rw\n")
	paths := map[string]bool{"/data/my drive": true}
	for _, dev := range []string{"8:1", "0:42", "0:43", "0:44", "0:45", "0:46", "0:4"} {
		if matchesDrive9Mount(table, paths, dev, "drive9-a") != (dev == "0:43") {
			t.Fatalf("unexpected match for %s", dev)
		}
	}
}

func TestReadAheadUnicodeMountPath(t *testing.T) {
	const path = "/data/my\u00a0drive\u3000dir"
	table := []byte("13 9 0:43 / " + path + " rw - fuse.drive9 drive9-a rw\n")
	if !matchesDrive9Mount(table, map[string]bool{path: true}, "0:43", "drive9-a") {
		t.Fatal("Unicode whitespace split the mount path")
	}
	if matchesDrive9Mount(table, map[string]bool{"/data/my": true}, "0:43", "drive9-a") {
		t.Fatal("matched a truncated path")
	}
}

func TestReadAheadRejectsEmptyMountpoint(t *testing.T) {
	zero := uint32(0)
	for _, kb := range []*uint32{nil, &zero} {
		// An empty target must fail even before credential checks or client setup.
		err := MountWithConfig(MountConfig{ReadAheadKB: kb})
		if err == nil || !strings.Contains(err.Error(), "empty mountpoint") {
			t.Fatalf("read-ahead supplied=%t: got %v", kb != nil, err)
		}
	}
}

func TestReadAheadDevice(t *testing.T) {
	st := unix.Stat_t{Dev: unix.Mkdev(259, 1025)}
	if got := readAheadDevice(st.Dev); got != "259:1025" {
		t.Fatalf("unexpected major:minor %q", got)
	}
}

func TestReadAheadMountTarget(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	kb := uint32(0)
	for _, target := range []string{".", dir} {
		cfg := MountConfig{MountPoint: target, ReadAheadKB: &kb}
		if got, err := cfg.serverMountPoint(); err != nil || got != dir {
			t.Fatalf("target %q resolved to %q, %v", target, got, err)
		}
	}
	if got := newGoFuseMountOptions(MountConfig{}).FsName; got != "drive9" {
		t.Fatalf("omitting read-ahead changed the mount source to %q", got)
	}
}

func TestReadAheadRejectsReplacementBeforeWrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "my drive")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Stat(dir, &st); err != nil {
		t.Fatal(err)
	}
	dev := readAheadDevice(st.Dev)
	if err := os.Mkdir(filepath.Join(dir, dev), 0700); err != nil {
		t.Fatal(err)
	}
	attr := filepath.Join(dir, dev, "read_ahead_kb")
	if err := os.WriteFile(attr, []byte("128\n"), 0600); err != nil {
		t.Fatal(err)
	}
	kb := uint32(16384)
	cfg := MountConfig{MountPoint: dir, ReadAheadKB: &kb}
	a, b := newGoFuseMountOptions(cfg), newGoFuseMountOptions(cfg)
	info := filepath.Join(dir, "mountinfo")
	// The worker that created A now sees B at the very same path. Even
	// though the device from the pinned descriptor matches B, A must skip it.
	escaped := strings.NewReplacer("\\", `\134`, " ", `\040`, "\t", `\011`, "\n", `\012`).Replace(dir)
	entry := fmt.Sprintf("12 9 %s / %s rw - fuse.%s %s rw\n", dev, escaped, b.Name, b.FsName)
	if err := os.WriteFile(info, []byte(entry), 0600); err != nil {
		t.Fatal(err)
	}
	if err := setReadAheadKBAt(dir, a.FsName, kb, info, dir); err == nil {
		t.Fatal("accepted a different Drive9 instance")
	}
	if got, err := os.ReadFile(attr); err != nil || string(got) != "128\n" {
		t.Fatalf("replacement's BDI was changed: %q, %v", got, err)
	}
	if err := setReadAheadKBAt(dir, b.FsName, kb, info, dir); err != nil {
		t.Fatalf("matching instance: %v", err)
	}
	if got, err := os.ReadFile(attr); err != nil || string(got) != "16384\n" {
		t.Fatalf("matching BDI read back %q, %v", got, err)
	}
}

func TestReadAheadProbeTimeout(t *testing.T) {
	for _, stall := range []string{"open", "fstat"} {
		t.Run(stall, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fd, err := unix.Open(".", unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
				if err != nil {
					t.Fatal(err)
				}
				resume := make(chan struct{})
				open := func() (int, error) {
					if stall == "open" {
						<-resume
					}
					return fd, nil
				}
				stat := func(fd int, st *unix.Stat_t) error {
					if stall == "open" {
						t.Error("started fstat after open timed out")
					}
					<-resume
					return unix.Fstat(fd, st)
				}
				got, _, err := pinReadAheadDevice(open, stat)
				close(resume)
				synctest.Wait()
				if got != -1 || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected timeout without a pin, got fd=%d, err=%v", got, err)
				}
				if err := unix.Fstat(fd, &unix.Stat_t{}); !errors.Is(err, unix.EBADF) {
					t.Fatalf("late descriptor still open: %v", err)
				}
			})
		})
	}
}

func TestReadAheadWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "read_ahead_kb")
	if err := writeReadAheadKB(path, 4096); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing attribute: %v", err)
	}
	if err := os.WriteFile(path, []byte("128\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, kb := range []uint32{16384, 0} {
		cfg := mountConfigFromOptions(&MountOptions{ReadAheadKB: &kb})
		if cfg.ReadAheadKB == nil || *cfg.ReadAheadKB != kb {
			t.Fatalf("lost explicit value %d", kb)
		}
		if err := writeReadAheadKB(path, kb); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "0\n" {
		t.Fatalf("explicit zero read back %q, %v", got, err)
	}
}

func TestReadAheadRejectsNonMount(t *testing.T) {
	if err := setReadAheadKB(t.TempDir(), "drive9-a", 4096); err == nil {
		t.Fatal("accepted ordinary directory")
	}
}
