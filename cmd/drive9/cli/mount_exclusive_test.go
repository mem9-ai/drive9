package cli

import (
	"strings"
	"testing"
	"time"
)

func TestMountCmdExclusiveDefaultsAndOverrides(t *testing.T) {
	oldMountFuse := mountFuse
	t.Cleanup(func() { mountFuse = oldMountFuse })

	var got *mountFuseOptions
	mountFuse = func(opts *mountFuseOptions) error {
		copied := *opts
		got = &copied
		return nil
	}

	// Default: Exclusive enabled, readdir-prefetch enabled with higher bounds, and a 50ms writeback batch window.
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("default MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("default opts = nil")
	}
	if !got.Exclusive || !got.ReadDirPrefetch || got.PrefetchMaxFiles != 128 || got.PrefetchMaxBytes != 4<<20 || got.WriteBackBatchWindow != 50*time.Millisecond {
		t.Errorf("default opts: Exclusive=%v ReadDirPrefetch=%v MaxFiles=%d MaxBytes=%d BatchWindow=%v",
			got.Exclusive, got.ReadDirPrefetch, got.PrefetchMaxFiles, got.PrefetchMaxBytes, got.WriteBackBatchWindow)
	}

	if got.PrefetchMaxFileBytes != 50_000 {
		t.Errorf("default prefetch file bytes = %d, want 50000", got.PrefetchMaxFileBytes)
	}

	// --exclusive=false opts into multi-mount shared mode (prefetch & batch window disabled).
	got = nil
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--exclusive=false",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("--exclusive=false MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("--exclusive=false opts = nil")
	}
	if got.Exclusive || got.ReadDirPrefetch || got.WriteBackBatchWindow != 0 {
		t.Errorf("--exclusive=false opts = %+v, want Exclusive=false ReadDirPrefetch=false WriteBackBatchWindow=0", got)
	}

	if got.PrefetchMaxFiles != 32 || got.PrefetchMaxFileBytes != 50_000 || got.PrefetchMaxBytes != 1<<20 {
		t.Errorf("shared prefetch bounds: files=%d file bytes=%d total=%d", got.PrefetchMaxFiles, got.PrefetchMaxFileBytes, got.PrefetchMaxBytes)
	}

	// Explicit --exclusive behaves identically to the default.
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
	if got == nil {
		t.Fatal("--exclusive opts = nil")
	}
	if !got.Exclusive || !got.ReadDirPrefetch || got.PrefetchMaxFiles != 128 || got.PrefetchMaxBytes != 4<<20 || got.WriteBackBatchWindow != 50*time.Millisecond {
		t.Errorf("--exclusive opts: Exclusive=%v ReadDirPrefetch=%v MaxFiles=%d MaxBytes=%d BatchWindow=%v",
			got.Exclusive, got.ReadDirPrefetch, got.PrefetchMaxFiles, got.PrefetchMaxBytes, got.WriteBackBatchWindow)
	}

	if got.PrefetchMaxFileBytes != 50_000 {
		t.Errorf("exclusive prefetch file bytes = %d, want 50000", got.PrefetchMaxFileBytes)
	}

	// Explicit user overrides must win over --exclusive defaults (including batch window 0).
	got = nil
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--exclusive",
		"--readdir-prefetch=false",
		"--readdir-prefetch-max-files", "16",
		"--writeback-batch-window", "0",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("--exclusive override MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("--exclusive override opts = nil")
	}
	if !got.Exclusive || got.ReadDirPrefetch || got.PrefetchMaxFiles != 16 || got.WriteBackBatchWindow != 0 {
		t.Errorf("--exclusive override opts: Exclusive=%v ReadDirPrefetch=%v MaxFiles=%d BatchWindow=%v",
			got.Exclusive, got.ReadDirPrefetch, got.PrefetchMaxFiles, got.WriteBackBatchWindow)
	}

	// --exclusive with --durability write-sync must not default a writeback-only batch window.
	got = nil
	if err := MountCmd([]string{
		"--foreground",
		"--mode", "fuse",
		"--server", "https://drive9.example",
		"--api-key", "sk-test",
		"--exclusive",
		"--durability", "write-sync",
		t.TempDir(),
	}); err != nil {
		t.Fatalf("--exclusive --durability write-sync MountCmd: %v", err)
	}
	if got == nil {
		t.Fatal("--exclusive write-sync opts = nil")
	}
	if !got.Exclusive || got.WriteBackBatchWindow != 0 {
		t.Errorf("--exclusive write-sync opts: Exclusive=%v BatchWindow=%v, want 0", got.Exclusive, got.WriteBackBatchWindow)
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
	if got == nil {
		t.Fatal("--exclusive --read-cache-ttl=0 opts = nil")
	}
	if !got.Exclusive || got.ReadCacheTTL >= 0 {
		t.Errorf("--exclusive --read-cache-ttl=0 opts: Exclusive=%v ReadCacheTTL=%v, want negative no-expiry sentinel",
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
