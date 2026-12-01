package writeback

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
)

func TestUploaderPreservesTerminalModeFence(t *testing.T) {
	for _, entryKind := range []string{"new", "overwrite"} {
		for _, unknown := range []bool{false, true} {
			for _, missing := range []bool{false, true} {
				for _, route := range []string{"sync", "worker", "batch"} {
					t.Run(fmt.Sprintf("%s/unknown=%v/missing=%v/%s", entryKind, unknown, missing, route), func(t *testing.T) {
						dir := t.TempDir()
						cache, err := staging.NewWriteBackCache(dir)
						if err != nil {
							t.Fatal(err)
						}
						kind, base := staging.PendingNew, int64(0)
						if entryKind == "overwrite" {
							kind, base = staging.PendingOverwrite, 1
						}
						for _, path := range []string{"/one", "/two"} {
							if err := cache.PutWithBaseRevAndMode(path, []byte("x"), 1, kind, base, 0o640, true); err != nil {
								t.Fatal(err)
							}
							meta, _ := cache.GetMeta(path)
							meta.Kind, meta.ModeOutcomeUnknown = staging.PendingConflict, unknown
							raw, err := json.Marshal(meta)
							if err != nil {
								t.Fatal(err)
							}
							if err := os.WriteFile(cache.MetaFile(path), raw, 0o600); err != nil {
								t.Fatal(err)
							}
							if missing {
								if err := os.Remove(cache.DatFile(path)); err != nil {
									t.Fatal(err)
								}
							}
						}
						cache, err = staging.NewWriteBackCache(dir)
						if err != nil {
							t.Fatal(err)
						}
						var requests atomic.Int32
						server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
							requests.Add(1)
							rw.Header().Set("X-Dat9-Revision", "2")
							rw.WriteHeader(http.StatusOK)
						}))
						t.Cleanup(server.Close)
						cl := newTestClient(server.URL)
						u := &WriteBackUploader{client: cl, cache: cache, selfFenced: make(chan struct{}), inflight: make(map[string]*pathState), queuedSet: make(map[string]struct{}), activePaths: make(map[string]int), batchWindow: time.Nanosecond, batchMaxItems: 2, batchMaxBytes: 1 << 20}
						u.queueCond = sync.NewCond(&u.queueMu)
						u.stateCond = sync.NewCond(&u.queueMu)
						switch route {
						case "sync":
							if err := u.UploadSync(context.Background(), "/one"); !errors.Is(err, errCommitTerminalRecovered) {
								t.Errorf("sync terminal error=%v", err)
							}
						case "worker":
							u.uploadOne("/one")
						case "batch":
							u.queue = []string{"/two"}
							u.queuedSet["/two"] = struct{}{}
							if !u.tryUploadBatch("/one") {
								t.Fatal("batch route was not exercised")
							}
						}
						if requests.Load() != 0 {
							t.Errorf("terminal cache payload escaped: %d HTTP requests", requests.Load())
						}
						for _, path := range []string{"/one", "/two"} {
							meta, ok := cache.GetMeta(path)
							if !ok || meta.Kind != staging.PendingConflict || meta.ModeOutcomeUnknown != unknown || meta.Mode != 0o640 {
								t.Errorf("terminal fence changed or removed at %s: %+v", path, meta)
							}
							if _, err := os.Stat(cache.MetaFile(path)); err != nil {
								t.Errorf("terminal metadata pruned: %v", err)
							}
						}
					})
				}
			}
		}
	}
}
