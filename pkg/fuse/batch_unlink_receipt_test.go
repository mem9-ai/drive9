package fuse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestBatchCreatedMainDeferredUnlinkUsesCommitIdentity(t *testing.T) {
	for _, quotaFailed := range []bool{false, true} {
		t.Run(fmt.Sprintf("quota_failed=%t", quotaFailed), func(t *testing.T) {
			const path = "/file"
			b := testbackend.NewBackend()
			var batchCalls, items, singles, deletes atomic.Int32
			var expectedID atomic.Value
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true}}`))
					return
				case r.URL.Path == "/v1/fs:batch-write":
					batchCalls.Add(1)
					var req struct{ Items []client.BatchWriteItem }
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					items.Add(int32(len(req.Items)))
					out := make([]client.BatchWriteResult, 0, len(req.Items))
					for _, item := range req.Items {
						if item.ExpectedRevision != 0 {
							t.Errorf("expected create-only batch item, got %+v", item)
						}
						b.Seed(item.Path, item.Data)
						res := client.BatchWriteResult{Path: item.Path, Status: 200, Revision: 1, ResourceID: b.ObjectID(item.Path)}
						if quotaFailed && item.Path == path {
							res.Status, res.Error = 500, "post-commit quota failure"
						}
						out = append(out, res)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"results": out})
					return
				case r.Method == http.MethodPut:
					singles.Add(1)
				case r.Method == http.MethodDelete && r.URL.Path == "/v1/fs"+path:
					deletes.Add(1)
					if r.URL.Query().Get("kind") != "file-if-match" || r.Header.Get("X-Dat9-Expected-Resource") != expectedID.Load() {
						t.Error("DELETE did not use the original batch receipt")
					}
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			cfg := MountConfig{
				Server: server.URL, MountPoint: t.TempDir(), CacheDir: t.TempDir(),
				Extensions:  []string{"core", "writeback", "specials", "cache"},
				WritePolicy: "writeback", SyncMode: "strict", WritebackLazyStaging: true,
				WriteBackBatchWindow: 120 * time.Millisecond, WriteBackBatchMaxFiles: 32,
				WriteBackBatchMaxBytes: 1 << 20, UploadConcurrency: 1, WriteCacheFreeRatio: -1,
			}
			rt, err := buildViewRuntime(cfg, client.New(server.URL, ""), "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.stop(context.Background()) })
			f := rt.fs
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var ino uint64
			for _, name := range []string{"file", "sibling"} {
				var out gofuse.CreateOut
				in := exclusiveCreateInput()
				in.Flags = uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_TRUNC)
				if st := f.Create(nil, in, name, &out); st != gofuse.OK {
					t.Fatalf("Create %s: %v", name, st)
				}
				hdr := gofuse.InHeader{NodeId: out.NodeId}
				if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: hdr, Fh: out.Fh}, []byte("original")); st != gofuse.OK {
					t.Fatalf("Write %s: %v", name, st)
				}
				if st := f.Flush(nil, &gofuse.FlushIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.OK {
					t.Fatalf("Flush %s: %v", name, st)
				}
				if name == "file" {
					ino = out.NodeId
				}
				releaseUnlinkFixture(f, out)
			}
			drain := f.Drain(ctx)
			if quotaFailed {
				if drain.OK || !strings.Contains(drain.Error, "post-commit quota failure") {
					t.Fatalf("Drain did not report quota failure: %+v", drain)
				}
			} else if !drain.OK {
				t.Fatalf("Drain: %+v", drain)
			}
			if batchCalls.Load() != 1 || items.Load() != 2 || singles.Load() != 0 {
				t.Fatalf("traffic batch=%d items=%d singles=%d", batchCalls.Load(), items.Load(), singles.Load())
			}
			entry, ok := f.inodes.GetEntry(ino)
			id := b.ObjectID(path)
			if !ok || id == "" || entry.ResourceID != id {
				t.Fatalf("inode %d does not own batch receipt %q: %+v", ino, id, entry)
			}
			expectedID.Store(id)
			var out gofuse.CreateOut
			out.NodeId = ino
			if st := f.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}}, &out.OpenOut); st != gofuse.OK {
				t.Fatalf("reopen: %v", st)
			}
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
				t.Fatalf("unlink: %v", st)
			}
			b.Remove(path)
			b.Seed(path, []byte("replacement"))
			b.ObjectID(path)
			releaseUnlinkFixture(f, out)
			if f.isDeferredUnlink(path) || deletes.Load() != 1 {
				t.Fatalf("deferred=%v deletes=%d", f.isDeferredUnlink(path), deletes.Load())
			}
			if node, ok := b.Node(path); !ok || string(node.Data) != "replacement" {
				t.Fatalf("replacement changed: %+v", node)
			}
		})
	}
}

func TestBatchReceiptCannotBindReplacementInode(t *testing.T) {
	table := NewInodeToPath()
	const path = "/same"
	original := table.Lookup(path, false, 1, time.Time{})
	table.RemoveLinkPreserve(path)
	replacement := table.Lookup(path, false, 1, time.Time{})
	if replacement == original {
		t.Fatal("fixture did not allocate a replacement inode")
	}
	if table.adoptCreatedResource(path, original, "old-receipt") {
		t.Fatal("late receipt was adopted by a replaced inode")
	}
	table.SetIdentity(replacement, "peer", 1)
	if table.adoptCreatedResource(path, replacement, "old-receipt") {
		t.Fatal("late receipt overwrote a known different identity")
	}
	entry, _ := table.GetEntry(replacement)
	if entry.ResourceID != "peer" || entry.createdResourceID != "" {
		t.Fatalf("replacement identity changed: %+v", entry)
	}
}
