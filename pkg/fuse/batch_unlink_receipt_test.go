package fuse

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestCreatedMainDeferredUnlinkUsesCommitIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, policy                                       string
		batch, quotaFailed, syncOpen, replace, omitReceipt bool
		head404                                            bool
	}{
		{name: "single", policy: "writeback"},
		{name: "single_replaced", policy: "writeback", replace: true},
		{name: "single_missing_receipt", policy: "writeback", replace: true, omitReceipt: true},
		{name: "single_missing_receipt_head_404", policy: "writeback", omitReceipt: true, head404: true},
		{name: "writeback_fsync_open", policy: "writeback", syncOpen: true},
		{name: "close_sync_fsync_open", policy: "close-sync", syncOpen: true},
		{name: "batch", policy: "writeback", batch: true, replace: true},
		{name: "batch_quota_failed", policy: "writeback", batch: true, quotaFailed: true, replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const path = "/file"
			b := testbackend.NewBackend()
			var batchCalls, items, singles, deletes atomic.Int32
			var expectedID atomic.Value
			var armHead404 atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true}}`))
					return
				case r.Method == http.MethodHead && tc.head404 && r.URL.Path == "/v1/fs"+path && armHead404.CompareAndSwap(true, false):
					w.WriteHeader(http.StatusNotFound)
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
						if tc.quotaFailed && item.Path == path {
							res.Status, res.Error = 500, "post-commit quota failure"
						}
						out = append(out, res)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"results": out})
					return
				case r.Method == http.MethodPut:
					singles.Add(1)
					if r.Header.Get("X-Dat9-Expected-Revision") != "0" {
						t.Errorf("PUT is missing its create-only precondition: %q", r.Header.Get("X-Dat9-Expected-Revision"))
					}
					rec := httptest.NewRecorder()
					b.ServeHTTP(rec, r)
					if rec.Code != http.StatusOK {
						w.WriteHeader(rec.Code)
						_, _ = w.Write(rec.Body.Bytes())
						return
					}
					var res struct {
						Revision   int64  `json:"revision"`
						ResourceID string `json:"resource_id"`
					}
					if err := json.NewDecoder(rec.Body).Decode(&res); err != nil {
						t.Errorf("single PUT reply: %v", err)
					}
					if !tc.omitReceipt {
						res.ResourceID = b.ObjectID(path)
					}
					_ = json.NewEncoder(w).Encode(res)
					return
				case r.Method == http.MethodDelete && r.URL.Path == "/v1/fs"+path:
					deletes.Add(1)
					if r.URL.Query().Get("kind") != "file-if-match" || r.Header.Get("X-Dat9-Expected-Resource") != expectedID.Load() {
						t.Error("DELETE did not use the original create receipt")
					}
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			cfg := MountConfig{
				Server: server.URL, MountPoint: t.TempDir(), CacheDir: t.TempDir(),
				Extensions:  []string{"core", "writeback", "specials", "cache"},
				WritePolicy: tc.policy, SyncMode: "strict", WritebackLazyStaging: true,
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
			var originalFD gofuse.CreateOut
			names := []string{"file"}
			if tc.batch {
				names = append(names, "sibling")
			}
			for _, name := range names {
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
				if name == "file" {
					originalFD = out
				}
				if tc.syncOpen {
					if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.OK {
						t.Fatalf("Fsync %s: %v", name, st)
					}
					continue
				}
				if st := f.Flush(nil, &gofuse.FlushIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.OK {
					t.Fatalf("Flush %s: %v", name, st)
				}
				releaseUnlinkFixture(f, out)
			}
			drain := f.Drain(ctx)
			if tc.quotaFailed {
				if drain.OK || !strings.Contains(drain.Error, "post-commit quota failure") {
					t.Fatalf("Drain did not report quota failure: %+v", drain)
				}
			} else if !drain.OK {
				t.Fatalf("Drain: %+v", drain)
			}
			wantBatch, wantItems, wantSingles := int32(0), int32(0), int32(1)
			if tc.batch {
				wantBatch, wantItems, wantSingles = 1, 2, 0
			}
			if batchCalls.Load() != wantBatch || items.Load() != wantItems || singles.Load() != wantSingles {
				t.Fatalf("traffic batch=%d items=%d singles=%d, want %d/%d/%d", batchCalls.Load(), items.Load(), singles.Load(), wantBatch, wantItems, wantSingles)
			}
			ino := originalFD.NodeId
			entry, ok := f.inodes.GetEntry(ino)
			id := b.ObjectID(path)
			wantID := id
			if tc.omitReceipt {
				wantID = ""
			}
			if !ok || id == "" || entry.ResourceID != wantID {
				t.Errorf("inode %d receipt, want %q: %+v", ino, wantID, entry)
			}
			expectedID.Store(id)
			out := originalFD
			if !tc.syncOpen {
				if st := f.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}}, &out.OpenOut); st != gofuse.OK {
					t.Fatalf("reopen: %v", st)
				}
			}
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
				t.Fatalf("unlink: %v", st)
			}
			if tc.replace {
				b.Remove(path)
				b.Seed(path, []byte("replacement"))
				b.ObjectID(path)
			}
			if tc.head404 {
				armHead404.Store(true)
			}
			releaseUnlinkFixture(f, out)
			drain = f.Drain(ctx)
			if tc.omitReceipt {
				for i := 0; i < 2; i++ {
					if i > 0 {
						drain = f.Drain(ctx)
					}
					if !f.isDeferredUnlink(path) || deletes.Load() != 0 || drain.OK {
						t.Fatalf("missing receipt Drain %d: deferred=%v deletes=%d Drain=%t (%s)", i+1, f.isDeferredUnlink(path), deletes.Load(), drain.OK, drain.Error)
					}
				}
				if tc.replace {
					if node, ok := b.Node(path); !ok || string(node.Data) != "replacement" {
						t.Fatalf("replacement changed without a receipt: %+v", node)
					}
				} else if node, ok := b.Node(path); !ok || string(node.Data) != "original" || b.ObjectID(path) != id {
					t.Fatalf("original changed without a receipt: %+v id=%q want=%q", node, b.ObjectID(path), id)
				}
				return
			}
			if f.isDeferredUnlink(path) || deletes.Load() != 1 || !drain.OK {
				t.Fatalf("deferred=%v deletes=%d Drain=%t (%s)", f.isDeferredUnlink(path), deletes.Load(), drain.OK, drain.Error)
			}
			if tc.replace {
				if node, ok := b.Node(path); !ok || string(node.Data) != "replacement" {
					t.Fatalf("replacement changed: %+v", node)
				}
				_ = lookupFacade(t, f, "file")
			} else {
				if _, ok := b.Node(path); ok {
					t.Fatal("original file still exists")
				}
				var recreated gofuse.CreateOut
				if st := f.Create(nil, exclusiveCreateInput(), "file", &recreated); st != gofuse.OK {
					t.Fatalf("recreate: %v", st)
				}
				releaseUnlinkFixture(f, recreated)
			}
		})
	}
}

func TestDeferredUnlinkUnpublishedLocalCreateSettles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write bool
		peer  bool
	}{
		{name: "empty"},
		{name: "unflushed_write", write: true},
		{name: "empty_with_peer", peer: true},
		{name: "unflushed_write_with_peer", write: true, peer: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			var puts, deletes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true}}`))
					return
				case r.Method == http.MethodPut:
					puts.Add(1)
				case r.Method == http.MethodDelete:
					deletes.Add(1)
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

			in := exclusiveCreateInput()
			in.Flags = uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_TRUNC)
			var out gofuse.CreateOut
			if st := f.Create(nil, in, "file", &out); st != gofuse.OK {
				t.Fatalf("Create: %v", st)
			}
			if tc.write {
				if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh}, []byte("local-only")); st != gofuse.OK {
					t.Fatalf("Write: %v", st)
				}
			}
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
				t.Fatalf("Unlink: %v", st)
			}
			var peerID string
			if tc.peer {
				b.Seed("/file", []byte("peer"))
				peerID = b.ObjectID("/file")
			}
			releaseUnlinkFixture(f, out)
			if drain := f.Drain(ctx); !drain.OK {
				t.Fatalf("Drain: %+v", drain)
			}
			if f.isDeferredUnlink("/file") {
				t.Fatal("deferred unlink remained")
			}
			if puts.Load() != 0 || deletes.Load() != 0 {
				t.Fatalf("remote traffic puts=%d deletes=%d, want none", puts.Load(), deletes.Load())
			}
			if tc.peer {
				if node, ok := b.Node("/file"); !ok || string(node.Data) != "peer" || b.ObjectID("/file") != peerID {
					t.Fatalf("peer changed: ok=%v data=%q id=%q want=%q", ok, node.Data, b.ObjectID("/file"), peerID)
				}
				ino := lookupFacade(t, f, "file")
				var opened gofuse.OpenOut
				if st := f.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: ino}}, &opened); st != gofuse.OK {
					t.Fatalf("Open peer: %v", st)
				}
				buf := make([]byte, 4)
				rr, st := f.Read(nil, &gofuse.ReadIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: opened.Fh, Size: 4}, buf)
				if st != gofuse.OK {
					t.Fatalf("Read peer: %v", st)
				}
				got, rst := rr.Bytes(buf)
				if rst != gofuse.OK || string(got) != "peer" {
					t.Fatalf("Read peer = (%q, %v), want (%q, OK)", got, rst, "peer")
				}
				f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: ino}, Fh: opened.Fh})
			} else if _, ok := b.Node("/file"); ok {
				t.Fatal("unpublished local file appeared remotely")
			}
		})
	}
}

func TestDeferredUnlinkLocallyStagedCreateSettles(t *testing.T) {
	for _, tc := range []struct {
		name      string
		flush     bool
		open      bool
		openFlags uint32
	}{
		{name: "flush_while_open", flush: true},
		{name: "second_open_rdonly", open: true, openFlags: syscall.O_RDONLY},
		{name: "second_open_rdwr", open: true, openFlags: syscall.O_RDWR},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			var puts, batches, deletes atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true}}`))
					return
				case r.Method == http.MethodPut:
					puts.Add(1)
				case r.URL.Path == "/v1/fs:batch-write":
					batches.Add(1)
				case r.Method == http.MethodDelete:
					deletes.Add(1)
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

			in := exclusiveCreateInput()
			in.Flags = uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_TRUNC)
			var out gofuse.CreateOut
			if st := f.Create(nil, in, "file", &out); st != gofuse.OK {
				t.Fatalf("Create: %v", st)
			}
			hdr := gofuse.InHeader{NodeId: out.NodeId}
			if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: hdr, Fh: out.Fh}, []byte("local-only")); st != gofuse.OK {
				t.Fatalf("Write: %v", st)
			}
			var second gofuse.OpenOut
			if tc.open {
				if st := f.Open(nil, &gofuse.OpenIn{InHeader: hdr, Flags: tc.openFlags}, &second); st != gofuse.OK {
					t.Fatalf("second Open: %v", st)
				}
			}
			if tc.flush {
				if st := f.Flush(nil, &gofuse.FlushIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.OK {
					t.Fatalf("Flush: %v", st)
				}
			}
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
				t.Fatalf("Unlink: %v", st)
			}
			if tc.open {
				f.Release(nil, &gofuse.ReleaseIn{InHeader: hdr, Fh: second.Fh})
			}
			releaseUnlinkFixture(f, out)
			if drain := f.Drain(ctx); !drain.OK || f.isDeferredUnlink("/file") {
				t.Fatalf("Drain: %+v; deferred=%v", drain, f.isDeferredUnlink("/file"))
			}
			var recreated gofuse.CreateOut
			if st := f.Create(nil, exclusiveCreateInput(), "file", &recreated); st != gofuse.OK {
				t.Fatalf("recreate: %v", st)
			}
			releaseUnlinkFixture(f, recreated)
			if puts.Load() != 0 || batches.Load() != 0 || deletes.Load() != 0 {
				t.Fatalf("unexpected remote traffic: puts=%d batches=%d deletes=%d", puts.Load(), batches.Load(), deletes.Load())
			}
		})
	}
}

func TestDeferredUnlinkNeverPublishedDoesNotOverrideKnownResourceID(t *testing.T) {
	b := testbackend.NewBackend()
	var batchCalls, items, deletes atomic.Int32
	batchDone := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/status":
			_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true}}`))
			return
		case r.URL.Path == "/v1/fs:batch-write":
			batchCalls.Add(1)
			var req struct{ Items []client.BatchWriteItem }
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode batch: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			items.Add(int32(len(req.Items)))
			out := make([]client.BatchWriteResult, 0, len(req.Items))
			for _, item := range req.Items {
				b.Seed(item.Path, item.Data)
				res := client.BatchWriteResult{Path: item.Path, Status: 200, Revision: 1, ResourceID: b.ObjectID(item.Path)}
				if item.Path == "/file" {
					res.Status, res.Error = 500, "post-commit quota failure"
				}
				out = append(out, res)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"results": out})
			select {
			case batchDone <- struct{}{}:
			default:
			}
			return
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/fs/file":
			deletes.Add(1)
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
	create := func(name string) gofuse.CreateOut {
		in := exclusiveCreateInput()
		in.Flags = uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_TRUNC)
		var out gofuse.CreateOut
		if st := f.Create(nil, in, name, &out); st != gofuse.OK {
			t.Fatalf("Create %s: %v", name, st)
		}
		if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh}, []byte("original")); st != gofuse.OK {
			t.Fatalf("Write %s: %v", name, st)
		}
		return out
	}
	fileFD := create("file")
	siblingFD := create("sibling")
	var coOpen gofuse.OpenOut
	if st := f.Open(nil, &gofuse.OpenIn{InHeader: gofuse.InHeader{NodeId: fileFD.NodeId}, Flags: syscall.O_RDWR}, &coOpen); st != gofuse.OK {
		t.Fatalf("co-open /file: %v", st)
	}
	if st := f.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: siblingFD.NodeId}, Fh: siblingFD.Fh}); st != gofuse.OK {
		t.Fatalf("Flush sibling: %v", st)
	}
	releaseUnlinkFixture(f, siblingFD)
	if st := f.Flush(nil, &gofuse.FlushIn{InHeader: gofuse.InHeader{NodeId: fileFD.NodeId}, Fh: fileFD.Fh}); st != gofuse.OK {
		t.Fatalf("Flush file: %v", st)
	}
	releaseUnlinkFixture(f, fileFD)
	select {
	case <-batchDone:
	case <-time.After(5 * time.Second):
		t.Fatal("batch-write was not called")
	}
	rt.writeback.WaitPathUnlinkUploads("/file")
	if batchCalls.Load() != 1 || items.Load() != 2 {
		t.Fatalf("batch traffic = %d calls / %d items, want 1 / 2", batchCalls.Load(), items.Load())
	}
	entry, ok := f.inodes.GetEntry(fileFD.NodeId)
	remoteID := b.ObjectID("/file")
	if !ok || entry.ResourceID == "" || entry.ResourceID != remoteID {
		t.Fatalf("receipt not bound to inode: ok=%v entry=%+v remoteID=%q", ok, entry, remoteID)
	}
	if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
		t.Fatalf("Unlink /file: %v", st)
	}
	f.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: fileFD.NodeId}, Fh: coOpen.Fh})
	drain := f.Drain(ctx)
	if node, ok := b.Node("/file"); ok {
		t.Fatalf("committed Main file survived deferred unlink: data=%q backendID=%q receipt=%q deletes=%d batch=%d items=%d drain=%+v deferred=%v", node.Data, b.ObjectID("/file"), remoteID, deletes.Load(), batchCalls.Load(), items.Load(), drain, f.isDeferredUnlink("/file"))
	}
	if deletes.Load() != 1 || !drain.OK || f.isDeferredUnlink("/file") {
		t.Fatalf("deletes=%d drain=%+v deferred=%v", deletes.Load(), drain, f.isDeferredUnlink("/file"))
	}
}

func TestSyncCreateLostPutResponseStaysPending(t *testing.T) {
	for _, policy := range []string{"write-sync", "close-sync"} {
		t.Run(policy, func(t *testing.T) {
			const path = "/file"
			b := testbackend.NewBackend()
			var puts, deletes atomic.Int32
			var armCommit502, armHead404 atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true}}`))
					return
				case r.Method == http.MethodPut && r.URL.Path == "/v1/fs"+path:
					puts.Add(1)
					if r.Header.Get("X-Dat9-Expected-Revision") != "0" {
						t.Errorf("PUT is missing its create-only precondition: %q", r.Header.Get("X-Dat9-Expected-Revision"))
					}
					if armCommit502.CompareAndSwap(true, false) {
						rec := httptest.NewRecorder()
						b.ServeHTTP(rec, r)
						if rec.Code != http.StatusOK {
							t.Errorf("backend create failed: %d %s", rec.Code, rec.Body.String())
						}
						w.WriteHeader(http.StatusBadGateway)
						return
					}
				case r.Method == http.MethodHead && r.URL.Path == "/v1/fs"+path && armHead404.CompareAndSwap(true, false):
					w.WriteHeader(http.StatusNotFound)
					return
				case r.Method == http.MethodDelete:
					deletes.Add(1)
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			cfg := MountConfig{
				Server: server.URL, MountPoint: t.TempDir(), CacheDir: t.TempDir(),
				Extensions:  []string{"core", "writeback", "specials", "cache"},
				WritePolicy: policy, SyncMode: "strict", WritebackLazyStaging: true,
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

			in := exclusiveCreateInput()
			in.Flags = uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_TRUNC)
			var out gofuse.CreateOut
			if st := f.Create(nil, in, "file", &out); st != gofuse.OK {
				t.Fatalf("Create: %v", st)
			}
			armCommit502.Store(true)
			hdr := gofuse.InHeader{NodeId: out.NodeId}
			if policy == "write-sync" {
				if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: hdr, Fh: out.Fh}, []byte("original")); st != gofuse.EAGAIN {
					t.Fatalf("write-sync Write = %v, want EAGAIN", st)
				}
			} else {
				if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: hdr, Fh: out.Fh}, []byte("original")); st != gofuse.OK {
					t.Fatalf("close-sync Write = %v", st)
				}
				if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.EAGAIN {
					t.Fatalf("close-sync Fsync = %v, want EAGAIN", st)
				}
			}
			if puts.Load() != 1 {
				t.Fatalf("create-only PUT count = %d, want 1", puts.Load())
			}
			remote, ok := b.Node(path)
			if !ok || string(remote.Data) != "original" {
				t.Fatalf("remote create did not commit: ok=%v data=%q", ok, remote.Data)
			}
			remoteID := b.ObjectID(path)
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
				t.Fatalf("Unlink: %v", st)
			}
			armHead404.Store(true)
			releaseUnlinkFixture(f, out)
			for i := 0; i < 2; i++ {
				if drain := f.Drain(ctx); drain.OK {
					t.Fatalf("Drain %d succeeded after committed 502: %+v", i+1, drain)
				}
			}
			if !f.isDeferredUnlink(path) {
				t.Fatal("pending deferred unlink disappeared")
			}
			if deletes.Load() != 0 {
				t.Fatalf("DELETE count = %d, want 0", deletes.Load())
			}
			if node, ok := b.Node(path); !ok || string(node.Data) != "original" || b.ObjectID(path) != remoteID {
				t.Fatalf("remote original changed: node=%+v id=%q want=%q", node, b.ObjectID(path), remoteID)
			}
		})
	}
}

func TestLostCreateDefaultChainPreservesPeer(t *testing.T) {
	for _, policy := range []string{"write-sync", "close-sync"} {
		t.Run(policy, func(t *testing.T) {
			const path = "/file"
			b := testbackend.NewBackend()
			var puts, deletes atomic.Int32
			var armCommit502 atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true,"extent_content_layout_v2":true,"completion_identity_v1":true}}`))
					return
				case r.Method == http.MethodPut && r.URL.Path == "/v1/fs"+path:
					puts.Add(1)
					if r.Header.Get("X-Dat9-Expected-Revision") != "0" {
						t.Errorf("PUT is missing its create-only precondition: %q", r.Header.Get("X-Dat9-Expected-Revision"))
					}
					if armCommit502.CompareAndSwap(true, false) {
						rec := httptest.NewRecorder()
						b.ServeHTTP(rec, r)
						if rec.Code != http.StatusOK {
							t.Errorf("backend create failed: %d %s", rec.Code, rec.Body.String())
						}
						w.WriteHeader(http.StatusBadGateway)
						return
					}
				case r.Method == http.MethodDelete && r.URL.Path == "/v1/fs"+path:
					deletes.Add(1)
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			cfg := MountConfig{
				Server: server.URL, MountPoint: t.TempDir(), CacheDir: t.TempDir(),
				Extensions:  defaultExtensionOrder,
				WritePolicy: policy, SyncMode: "strict", WritebackLazyStaging: true,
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

			in := exclusiveCreateInput()
			in.Flags = uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_TRUNC)
			var out gofuse.CreateOut
			if st := f.Create(nil, in, "file", &out); st != gofuse.OK {
				t.Fatalf("Create: %v", st)
			}
			armCommit502.Store(true)
			hdr := gofuse.InHeader{NodeId: out.NodeId}
			if policy == "write-sync" {
				if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: hdr, Fh: out.Fh}, []byte("original")); st != gofuse.EAGAIN {
					t.Fatalf("write-sync Write = %v, want EAGAIN", st)
				}
			} else {
				if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: hdr, Fh: out.Fh}, []byte("original")); st != gofuse.OK {
					t.Fatalf("close-sync Write = %v", st)
				}
				if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.EAGAIN {
					t.Fatalf("close-sync Fsync = %v, want EAGAIN", st)
				}
			}
			if puts.Load() != 1 {
				t.Fatalf("create-only PUT count = %d, want 1", puts.Load())
			}
			remote, ok := b.Node(path)
			if !ok || string(remote.Data) != "original" {
				t.Fatalf("remote create did not commit: ok=%v data=%q", ok, remote.Data)
			}
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
				t.Fatalf("Unlink: %v", st)
			}
			b.Remove(path)
			b.Seed(path, []byte("replacement"))
			peerID := b.ObjectID(path)
			releaseUnlinkFixture(f, out)

			drain := f.Drain(ctx)
			node, peerExists := b.Node(path)
			if drain.OK || deletes.Load() != 0 || !f.isDeferredUnlink(path) ||
				!peerExists || string(node.Data) != "replacement" || b.ObjectID(path) != peerID {
				t.Fatalf("unknown receipt lost guard: Drain=%+v deletes=%d pending=%v peer=(ok=%v data=%q id=%q) want peer %q",
					drain, deletes.Load(), f.isDeferredUnlink(path), peerExists, node.Data, b.ObjectID(path), peerID)
			}
		})
	}
}

func TestOpenUnlinkWaitsForInFlightCreateReceipt(t *testing.T) {
	for _, tc := range []struct {
		name        string
		wait        time.Duration
		expectRetry bool
	}{
		{name: "delayed_response", wait: 2 * time.Second},
		{name: "retry_after_timeout", wait: 150 * time.Millisecond, expectRetry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const path = "/doomed.txt"
			b := testbackend.NewBackend()
			var puts, deletes atomic.Int32
			var remoteID, deleteID atomic.Value
			putCommitted := make(chan struct{})
			putCanceled := make(chan struct{}, 1)
			releaseResponse := make(chan struct{})
			var putOnce sync.Once
			var releaseOnce sync.Once
			releaseUpload := func() { releaseOnce.Do(func() { close(releaseResponse) }) }

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = w.Write([]byte(`{"status":"active","inline_threshold":51200,"storage_capabilities":{"batch_write_mode_v1":true,"extent_content_layout_v2":true,"completion_identity_v1":true}}`))
					return
				case r.Method == http.MethodPut && r.URL.Path == "/v1/fs"+path:
					puts.Add(1)
					if r.Header.Get("X-Dat9-Expected-Revision") != "0" {
						t.Errorf("PUT is missing create-only precondition: %q", r.Header.Get("X-Dat9-Expected-Revision"))
					}
					rec := httptest.NewRecorder()
					b.ServeHTTP(rec, r)
					if rec.Code != http.StatusOK {
						w.WriteHeader(rec.Code)
						_, _ = w.Write(rec.Body.Bytes())
						return
					}
					id := b.ObjectID(path)
					var created struct {
						Revision int64 `json:"revision"`
					}
					if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
						t.Errorf("decode committed create: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					responseBody, err := json.Marshal(map[string]any{
						"status":      "ok",
						"revision":    created.Revision,
						"resource_id": id,
					})
					if err != nil {
						t.Errorf("encode create response: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					remoteID.Store(id)
					putOnce.Do(func() { close(putCommitted) })
					select {
					case <-r.Context().Done():
						select {
						case putCanceled <- struct{}{}:
						default:
						}
						return
					case <-releaseResponse:
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(rec.Code)
					_, _ = w.Write(responseBody)
					return
				case r.Method == http.MethodDelete && r.URL.Path == "/v1/fs"+path:
					deletes.Add(1)
					if r.URL.Query().Get("kind") != "file-if-match" {
						t.Errorf("DELETE kind = %q, want file-if-match", r.URL.Query().Get("kind"))
					}
					deleteID.Store(r.Header.Get("X-Dat9-Expected-Resource"))
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)

			cfg := MountConfig{
				Server: server.URL, MountPoint: t.TempDir(), CacheDir: t.TempDir(),
				Extensions:  defaultExtensionOrder,
				WritePolicy: "writeback", SyncMode: "interactive", WritebackLazyStaging: true,
				RemoteCommitWaitTimeout: tc.wait, UploadConcurrency: 1, WriteCacheFreeRatio: -1,
			}
			rt, err := buildViewRuntime(cfg, client.New(server.URL, ""), "/", "test-actor", mountstate.SwitchBinding{}, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.stop(context.Background()) })
			t.Cleanup(releaseUpload)
			f := rt.fs
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			in := exclusiveCreateInput()
			in.Flags = uint32(syscall.O_CREAT | syscall.O_RDWR | syscall.O_TRUNC)
			var out gofuse.CreateOut
			if st := f.Create(nil, in, "doomed.txt", &out); st != gofuse.OK {
				t.Fatalf("Create: %v", st)
			}
			hdr := gofuse.InHeader{NodeId: out.NodeId}
			if _, st := f.Write(nil, &gofuse.WriteIn{InHeader: hdr, Fh: out.Fh}, []byte("doomed")); st != gofuse.OK {
				t.Fatalf("Write: %v", st)
			}
			if st := f.Fsync(nil, &gofuse.FsyncIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.OK {
				t.Fatalf("Fsync: %v", st)
			}
			if st := f.Flush(nil, &gofuse.FlushIn{InHeader: hdr, Fh: out.Fh}); st != gofuse.OK {
				t.Fatalf("Flush: %v", st)
			}
			awaitUnlinkTest(t, putCommitted)
			wantID, _ := remoteID.Load().(string)
			if wantID == "" {
				t.Fatal("backend committed create without a resource ID")
			}

			unlinkDone := make(chan gofuse.Status, 1)
			go func() { unlinkDone <- f.Unlink(nil, rootHeader(), "doomed.txt") }()

			if tc.expectRetry {
				if st := awaitUnlinkTest(t, unlinkDone); st != gofuse.EAGAIN {
					t.Fatalf("Unlink before create response = %v, want EAGAIN", st)
				}
				select {
				case <-putCanceled:
					t.Fatal("timed-out Unlink canceled the in-flight create")
				case <-time.After(100 * time.Millisecond):
				}
				if _, ok := f.inodes.GetEntry(out.NodeId); !ok {
					t.Fatal("timed-out Unlink detached the inode")
				}
				if f.isDeferredUnlink(path) {
					t.Fatal("timed-out Unlink registered a deferred delete")
				}
				releaseUpload()
				deadline := time.Now().Add(5 * time.Second)
				for {
					entry, ok := f.inodes.GetEntry(out.NodeId)
					if ok && entry.ResourceID == wantID {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("create receipt did not bind after response: ok=%v entry=%+v", ok, entry)
					}
					time.Sleep(10 * time.Millisecond)
				}
				if st := f.Unlink(nil, rootHeader(), "doomed.txt"); st != gofuse.OK {
					t.Fatalf("retry Unlink: %v", st)
				}
			} else {
				select {
				case st := <-unlinkDone:
					t.Fatalf("Unlink returned before create response: %v", st)
				case <-time.After(100 * time.Millisecond):
				}
				select {
				case <-putCanceled:
					t.Fatal("Unlink canceled the in-flight create")
				default:
				}
				releaseUpload()
				if st := awaitUnlinkTest(t, unlinkDone); st != gofuse.OK {
					t.Fatalf("Unlink after create response: %v", st)
				}
			}

			releaseUnlinkFixture(f, out)
			drain := f.Drain(ctx)
			if !drain.OK || f.isDeferredUnlink(path) {
				t.Fatalf("Drain: %+v; deferred=%v", drain, f.isDeferredUnlink(path))
			}
			if puts.Load() != 1 || deletes.Load() != 1 {
				t.Fatalf("traffic puts=%d deletes=%d, want 1/1", puts.Load(), deletes.Load())
			}
			if got, _ := deleteID.Load().(string); got != wantID {
				t.Fatalf("DELETE resource ID = %q, want %q", got, wantID)
			}
			if _, ok := b.Node(path); ok {
				t.Fatalf("backend %s survived deferred unlink", path)
			}
		})
	}
}

type receiptFixtureHandle struct {
	id        string
	onRelease func(*receiptFixtureHandle)
}

func (h *receiptFixtureHandle) Read(context.Context, int64, []byte) (int, error) { return 0, nil }
func (h *receiptFixtureHandle) Write(context.Context, int64, []byte) error       { return nil }
func (h *receiptFixtureHandle) Sync(context.Context) error                       { return nil }
func (h *receiptFixtureHandle) Flush(context.Context) error                      { return nil }
func (h *receiptFixtureHandle) Release(context.Context) error {
	if h.onRelease != nil {
		h.onRelease(h)
	}
	return nil
}
func (h *receiptFixtureHandle) CreatedResourceID() string { return h.id }

type receiptFixtureWrapper struct{ fs.Handle }

func (h *receiptFixtureWrapper) UnwrapHandle() fs.Handle { return h.Handle }

type receiptFixtureHandler struct {
	handle   *receiptFixtureHandle
	gotID    string
	gotKind  bool
	onRename func()
}

func (h *receiptFixtureHandler) Do(ctx context.Context, op *fs.Op, next fs.Next) (fs.Result, error) {
	switch op.Kind {
	case fs.OpCreate:
		return fs.Result{
			Attr:   &fs.Attr{Kind: fs.KindFile, Mode: 0o644, HasMode: true},
			Handle: &receiptFixtureWrapper{Handle: h.handle},
		}, nil
	case fs.OpUnlink:
		h.gotKind = op.DeferredUnlinkID != nil
		if op.DeferredUnlinkID != nil {
			h.gotID = *op.DeferredUnlinkID
		}
		return fs.Result{}, nil
	case fs.OpRename:
		if h.onRename != nil {
			h.onRename()
		}
		return fs.Result{}, nil
	default:
		return next(ctx, op)
	}
}

func TestDeferredUnlinkBindsHandleCreationReceipt(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		before, atRelease, want string
	}{
		{name: "known_before_unlink", before: "res-known", want: "res-known"},
		{name: "late_on_release", atRelease: "res-late", want: "res-late"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &receiptFixtureHandle{id: tc.before}
			h.onRelease = func(h *receiptFixtureHandle) { h.id = tc.atRelease }
			handler := &receiptFixtureHandler{handle: h}
			f := newTestFS(t, newMemCore(), handler)
			var out gofuse.CreateOut
			if st := f.Create(nil, exclusiveCreateInput(), "file", &out); st != gofuse.OK {
				t.Fatalf("Create: %v", st)
			}
			if st := f.Unlink(nil, rootHeader(), "file"); st != gofuse.OK {
				t.Fatalf("Unlink: %v", st)
			}
			releaseUnlinkFixture(f, out)
			if !handler.gotKind || handler.gotID != tc.want {
				t.Fatalf("deferred unlink receipt = (%v, %q), want (true, %q)", handler.gotKind, handler.gotID, tc.want)
			}
			if f.isDeferredUnlink("/file") {
				t.Fatal("deferred unlink remained pending after successful conditional dispatch")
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
	if table.adoptCreatedResource(original, "old-receipt") {
		t.Fatal("late receipt was adopted by a replaced inode")
	}
	table.SetIdentity(replacement, "peer", 1)
	if table.adoptCreatedResource(replacement, "old-receipt") {
		t.Fatal("late receipt overwrote a known different identity")
	}
	entry, _ := table.GetEntry(replacement)
	if entry.ResourceID != "peer" || entry.createdResourceID != "" {
		t.Fatalf("replacement identity changed: %+v", entry)
	}
}

func TestCreatedReceiptSurvivesConcurrentRename(t *testing.T) {
	for i := 0; i < 100; i++ {
		renameEntered := make(chan struct{})
		releaseEntered := make(chan struct{})
		proceed := make(chan struct{})
		h := &receiptFixtureHandle{id: "res-rename"}
		h.onRelease = func(*receiptFixtureHandle) {
			close(releaseEntered)
			<-proceed
		}
		handler := &receiptFixtureHandler{
			handle: h,
			onRename: func() {
				close(renameEntered)
				<-proceed
			},
		}
		f := newTestFS(t, newMemCore(), handler)
		var out gofuse.CreateOut
		if st := f.Create(nil, exclusiveCreateInput(), "file", &out); st != gofuse.OK {
			t.Fatalf("iteration %d Create: %v", i, st)
		}

		renameDone := make(chan gofuse.Status, 1)
		go func() {
			renameDone <- f.Rename(nil, &gofuse.RenameIn{
				InHeader: gofuse.InHeader{NodeId: 1},
				Newdir:   1,
			}, "file", "moved")
		}()
		awaitUnlinkTest(t, renameEntered)
		releaseDone := make(chan struct{})
		go func() {
			releaseUnlinkFixture(f, out)
			close(releaseDone)
		}()
		awaitUnlinkTest(t, releaseEntered)
		close(proceed)

		if st := awaitUnlinkTest(t, renameDone); st != gofuse.OK {
			t.Fatalf("iteration %d Rename: %v", i, st)
		}
		awaitUnlinkTest(t, releaseDone)
		entry, ok := f.inodes.GetEntry(out.NodeId)
		if !ok || entry.ResourceID != "res-rename" || entry.createdResourceID != "res-rename" {
			t.Fatalf("iteration %d receipt lost after rename: ok=%v entry=%+v", i, ok, entry)
		}
		if path, ok := f.inodes.GetPath(out.NodeId); !ok || path != "/moved" {
			t.Fatalf("iteration %d path=%q ok=%v, want /moved", i, path, ok)
		}
	}
}
