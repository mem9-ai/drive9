package fuse

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReadAheadMountIdentity(t *testing.T) {
	table := []byte("11 9 8:1 / /data rw - ext4 /dev/sda rw\n" +
		"12 9 0:42 / /data/other rw - fuse.drive9 drive9 rw\n" +
		"13 9 0:43 / /data/my\\040drive rw shared:12 - fuse.drive9 drive9 rw\n" +
		"14 9 0:44 / /data/my\\040drive rw - fuse.other drive9 rw\n")
	paths := map[string]bool{"/data/my drive": true}
	for _, dev := range []string{"8:1", "0:42", "0:43", "0:44", "0:4"} {
		if matchesDrive9Mount(table, paths, dev) != (dev == "0:43") {
			t.Fatalf("unexpected match for %s", dev)
		}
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
	if err := setReadAheadKB(t.TempDir(), 4096); err == nil {
		t.Fatal("accepted ordinary directory")
	}
}
