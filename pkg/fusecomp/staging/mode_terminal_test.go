package staging

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func TestModeUpdatePreservesTerminalMetadata(t *testing.T) {
	for _, store := range []string{"index", "cache"} {
		for _, unknown := range []bool{false, true} {
			name := store + "/conflict"
			if unknown {
				name = store + "/unknown"
			}
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				var meta *WriteBackMeta
				var file string
				var update func(string, uint32) error
				var conditional func(string, uint64, uint32) (bool, error)
				var get func(string) (*WriteBackMeta, bool)
				if store == "index" {
					idx, err := NewPendingIndex(dir)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(idx.Close)
					if _, err := idx.PutWithBaseRevAndMode("/mode", 1, PendingOverwrite, 1, 0o640, true); err != nil {
						t.Fatal(err)
					}
					meta, _ = idx.GetMeta("/mode")
					file = dir + "/" + HashPath("/mode") + ".meta"
					meta.Kind, meta.ModeOutcomeUnknown = PendingConflict, unknown
					raw, err := json.Marshal(meta)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(file, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					if err := idx.RecoverFromDisk(); err != nil {
						t.Fatal(err)
					}
					update, conditional, get = idx.UpdateMode, idx.UpdateModeIfPutGeneration, idx.GetMeta
				} else {
					cache, err := NewWriteBackCache(dir)
					if err != nil {
						t.Fatal(err)
					}
					if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, PendingOverwrite, 1, 0o640, true); err != nil {
						t.Fatal(err)
					}
					meta, _ = cache.GetMeta("/mode")
					file = cache.MetaFile("/mode")
					meta.Kind, meta.ModeOutcomeUnknown = PendingConflict, unknown
					raw, err := json.Marshal(meta)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(file, raw, 0o600); err != nil {
						t.Fatal(err)
					}
					cache, err = NewWriteBackCache(dir)
					if err != nil {
						t.Fatal(err)
					}
					update, conditional, get = cache.UpdateMode, cache.UpdateModeIfPutGeneration, cache.GetMeta
				}
				before, err := os.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				if err := update("/mode", 0o755); err == nil {
					t.Error("unconditional mode update accepted terminal state")
				}
				if changed, err := conditional("/mode", meta.PutGen(), 0o700); err != nil || changed {
					t.Errorf("conditional terminal update=%v,%v", changed, err)
				}
				current, ok := get("/mode")
				if !ok || current.Mode != meta.Mode || current.Generation != meta.Generation || current.Kind != PendingConflict || current.ModeOutcomeUnknown != unknown {
					t.Errorf("terminal metadata mutated: %+v", current)
				}
				after, err := os.ReadFile(file)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(before, after) {
					t.Error("terminal metadata changed on disk")
				}
			})
		}
	}
}
