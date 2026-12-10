package cli

import (
	"strings"
	"testing"
)

func TestMountCmdExclusiveDefaultsAndOverrides(t *testing.T) {
	stubMountProfileAppendLogProbe(t)
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	// Default: Exclusive disabled, readdir-prefetch disabled.
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("default MountCmd: %v", err)
	}
	if got == nil || got.Exclusive || got.ReadDirPrefetch {
		t.Fatalf("default opts = %+v, want Exclusive=false ReadDirPrefetch=false", got)
	}

	// --exclusive defaults readdir-prefetch on with higher bounds.
	got = nil
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--exclusive",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("--exclusive MountCmd: %v", err)
	}
	if got == nil || !got.Exclusive || !got.ReadDirPrefetch || got.PrefetchMaxFiles != 128 || got.PrefetchMaxBytes != 4<<20 {
		t.Fatalf("--exclusive opts: Exclusive=%v ReadDirPrefetch=%v MaxFiles=%d MaxBytes=%d",
			got.Exclusive, got.ReadDirPrefetch, got.PrefetchMaxFiles, got.PrefetchMaxBytes)
	}

	// Explicit user overrides must win over --exclusive defaults.
	got = nil
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--exclusive",
		"--readdir-prefetch=false",
		"--readdir-prefetch-max-files", "16",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("--exclusive override MountCmd: %v", err)
	}
	if got == nil || !got.Exclusive || got.ReadDirPrefetch || got.PrefetchMaxFiles != 16 {
		t.Fatalf("--exclusive override opts: Exclusive=%v ReadDirPrefetch=%v MaxFiles=%d",
			got.Exclusive, got.ReadDirPrefetch, got.PrefetchMaxFiles)
	}

	// Explicit --read-cache-ttl=0 with --exclusive preserves negative no-expiry sentinel.
	got = nil
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--exclusive",
		"--read-cache-ttl", "0",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("--exclusive --read-cache-ttl=0 MountCmd: %v", err)
	}
	if got == nil || !got.Exclusive || got.ReadCacheTTL >= 0 {
		t.Fatalf("--exclusive --read-cache-ttl=0 opts: Exclusive=%v ReadCacheTTL=%v, want negative no-expiry sentinel",
			got.Exclusive, got.ReadCacheTTL)
	}
}

func TestMountCmdRejectsExclusiveWithWebDAV(t *testing.T) {
	err := MountCmd([]string{
		"--mode", "webdav",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--exclusive",
		t.TempDir(),
	})
	if err == nil || !strings.Contains(err.Error(), "--exclusive") {
		t.Fatalf("MountCmd error = %v, want --exclusive validation error", err)
	}
}
