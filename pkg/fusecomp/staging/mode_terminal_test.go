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

func TestWriteBackCacheGetAndRecoverPreserveTerminalMetaWithoutDat(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		name := "conflict"
		if unknown {
			name = "unknown"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			cache, err := NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := cache.PutWithBaseRevAndMode("/mode", []byte("x"), 1, PendingOverwrite, 1, 0o640, true); err != nil {
				t.Fatal(err)
			}
			meta, ok := cache.GetMeta("/mode")
			if !ok {
				t.Fatal("missing initial meta")
			}
			if unknown {
				meta.Kind = PendingOverwrite
				meta.ModeOutcomeUnknown = true
			} else {
				meta.Kind = PendingConflict
				meta.ModeOutcomeUnknown = false
			}
			raw, err := json.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cache.MetaFile("/mode"), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(cache.DatFile("/mode")); err != nil {
				t.Fatal(err)
			}
			cache, err = NewWriteBackCache(dir)
			if err != nil {
				t.Fatal(err)
			}
			if data, ok := cache.Get("/mode"); ok || data != nil {
				t.Fatalf("Get returned data for missing-dat terminal fence: ok=%v len=%d", ok, len(data))
			}
			if data, ok := cache.GetView("/mode"); ok || data != nil {
				t.Fatalf("GetView returned data for missing-dat terminal fence: ok=%v len=%d", ok, len(data))
			}
			if recovered := cache.ListPending(); len(recovered) != 0 {
				t.Fatalf("ListPending returned terminal entry as uploadable work: %+v", recovered)
			}
			after, ok := cache.GetMeta("/mode")
			if !ok || after.Kind != meta.Kind || after.ModeOutcomeUnknown != unknown {
				t.Fatalf("terminal metadata pruned or mutated: ok=%v meta=%+v", ok, after)
			}
			if loss := cache.ViewLoss("/mode"); loss != nil {
				t.Fatalf("unexpected view loss recorded for terminal metadata: %v", loss)
			}
			diskBytes, err := os.ReadFile(cache.MetaFile("/mode"))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(raw, diskBytes) {
				t.Fatal("terminal metadata file changed on disk")
			}
		})
	}
}
