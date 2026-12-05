package staging

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestModeMetadataPostRenameFailure(t *testing.T) {
	for _, scenario := range []string{"success", "before-rename", "compensated", "compensation-fails", "fence-fails"} {
		t.Run(scenario, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mode.meta")
			previous := &WriteBackMeta{Path: "/mode", Kind: PendingOverwrite, Mode: 0o640, HasMode: true, Generation: 1, PutGeneration: 1}
			updated := cloneWriteBackMeta(previous)
			updated.Mode, updated.Generation = 0o755, 2
			raw, err := json.Marshal(previous)
			if err != nil {
				t.Fatal(err)
			}
			if err := atomicWrite(path, raw); err != nil {
				t.Fatal(err)
			}
			calls := 0
			write := func(name string, raw []byte) error {
				calls++
				if scenario == "before-rename" || (scenario == "fence-fails" && calls > 1) {
					return syscall.EIO
				}
				if err := atomicWrite(name, raw); err != nil {
					return err
				}
				if scenario != "success" && (calls == 1 || (calls == 2 && scenario == "compensation-fails")) {
					return errors.Join(errMetaRenameUncertain, syscall.EIO)
				}
				return nil
			}
			installed, err := persistModeMeta(path, previous, &updated, write)
			unknown := scenario == "compensation-fails" || scenario == "fence-fails"
			if errors.Is(err, ErrModeUpdateOutcomeUnknown) != unknown {
				t.Fatalf("unknown=%v: %v", unknown, err)
			}
			if (err == nil) != (scenario == "success") {
				t.Fatalf("unexpected outcome: %v", err)
			}
			if unknown && (installed == nil || !installed.ModeOutcomeUnknown || installed.Kind != PendingConflict) {
				t.Fatal("failed compensation did not fence runtime payload")
			}
			raw, err = os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var disk WriteBackMeta
			if err := json.Unmarshal(raw, &disk); err != nil {
				t.Fatal(err)
			}
			if scenario == "compensated" || scenario == "before-rename" {
				if disk.Mode != previous.Mode {
					t.Fatalf("rejected mode survived: %04o", disk.Mode)
				}
			}
			if scenario == "compensation-fails" && !disk.ModeOutcomeUnknown {
				t.Fatal("durable fence missing")
			}
		})
	}
}

func TestPendingModeSyncDoesNotBlockOtherPathReads(t *testing.T) {
	s, _, _ := modeSyncFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	s.Journal.syncFn = func() error { close(entered); <-release; return s.Journal.fd.Sync() }
	done := make(chan error, 1)
	go func() { done <- s.Pending.UpdateMode("/mode", 0o755) }()
	<-entered
	read := make(chan struct{})
	go func() { s.Pending.GetMeta("/other"); close(read) }()
	select {
	case <-read:
	case <-time.After(2 * time.Second):
		once.Do(func() { close(release) })
		<-done
		t.Fatal("one path's journal sync blocked unrelated metadata reads")
	}
	once.Do(func() { close(release) })
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
