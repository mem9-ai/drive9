package remote

import (
	"bytes"
	"container/list"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

func TestPublishedReadPlanAfterRefresh(t *testing.T) {
	for _, scenario := range []string{"stale", "no-plan-cache", "cached", "cached-node", "size", "unknown", "suffix", "evicted", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, 4)
			file := files[0]
			old := publishedTestAttr(file.NodeID, client.V2MetaKindFile, 2, 4, 0644)
			next := old
			next.Revision = 7
			plan := func(a client.V2MetaAttr, v string) client.V2MetaReadPlanResponse {
				return client.V2MetaReadPlanResponse{Attr: a, InlineDataBase64: base64.StdEncoding.EncodeToString([]byte(v))}
			}
			if scenario == "no-plan-cache" {
				fs.readPlans = nil
			}
			var attempts atomic.Int32
			var healthy atomic.Bool
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				switch r.URL.Path {
				case "/v2/meta/batch-read":
					item := strictBatchOK(file.NodeID, "next")
					item.Attr = &next
					item.Revision = 7
					s.writeReply(w, okPublishedReply(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{item}}))
				case "/v2/meta/read-plan":
					var req client.V2MetaReadPlanRequest
					if json.NewDecoder(r.Body).Decode(&req) != nil || req.NodeID != file.NodeID {
						return false
					}
					attempts.Add(1)
					bad := plan(old, "old!")
					if healthy.Load() {
						bad = plan(next, "next"[req.Offset:])
					} else {
						switch scenario {
						case "size":
							bad.Attr = next
							bad.Attr.Size = 3
						case "unknown":
							bad.Attr.Revision = 0
						case "suffix":
							if req.Offset == 0 {
								bad = plan(next, "ne")
								bad.NextOffset = 2
							} else {
								bad = plan(old, "d!")
							}
						case "evicted":
							fs.ForgetIno(file.Ino)
						case "cancel":
							s.writeReply(w, errPublishedReply(499, client.V2MetaErrCodeCanceled, 125))
							return true
						}
					}
					s.writeReply(w, okPublishedReply(bad))
				default:
					return false
				}
				return true
			})
			ctx := t.Context()
			got, err := fs.BatchRead(ctx, []uint64{file.Ino})
			if err != nil || string(got[file.Ino]) != "next" {
				t.Fatal("refresh", err)
			}
			if scenario == "cached" || scenario == "cached-node" {
				a := old
				if scenario == "cached-node" {
					a = next
					a.NodeID = "another"
				}
				cached := plan(a, "old!")
				key := readPlanKey{ino: file.Ino}
				entry, err := buildCachedReadPlan(key, 0, 64, &cached, fs.readPlans.now())
				if err != nil {
					t.Fatal(err)
				}
				fs.readPlans.mu.Lock()
				entry.elem = fs.readPlans.lru.PushFront(entry)
				fs.readPlans.entries[key] = entry.elem
				fs.readPlans.byIno[file.Ino] = map[int64]*list.Element{0: entry.elem}
				fs.readPlans.mu.Unlock()
			}
			buf := bytes.Repeat([]byte{'?'}, 4)
			n, err := fs.ReadAt(ctx, file.Ino, 0, buf)
			want := inofs.ErrConflictRevision
			count := int32(1)
			switch scenario {
			case "cached", "cached-node":
				count = 0
			case "suffix":
				count = 2
			case "evicted":
				want = inofs.ErrStale
			case "cancel":
				want = syscall.ECANCELED
			}
			if !errors.Is(err, want) || n != 0 || attempts.Load() != count {
				t.Errorf("n=%d err=%v attempts=%d want %v/%d", n, err, attempts.Load(), want, count)
			}
			if scenario == "evicted" {
				if _, ok := fs.nodes.inoOf(file.NodeID); ok {
					t.Error("recreated missing identity")
				}
				return
			}
			if _, a, ok := fs.PublishedSnapshot(file.Ino); !ok || a.Revision != 7 || a.Size != 4 {
				t.Error("plan changed live identity", a)
			}
			if entry, ok := fs.readPlans.get(file.Ino, 0); ok && (entry.revision != 7 || !bytes.Equal(entry.inlineData, []byte("ne"))) {
				t.Error("bad cached plan")
			}
			healthy.Store(true)
			if n, err := fs.ReadAt(ctx, file.Ino, 0, buf); err != nil || n != 4 || string(buf) != "next" {
				t.Errorf("current n=%d err=%v", n, err)
			}
		})
	}
}

func TestPublishedExplicitDuplicate(t *testing.T) {
	for _, scenario := range []string{"two-ok", "mixed"} {
		t.Run(scenario, func(t *testing.T) {
			s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, 4, 4)
			items := []client.V2MetaBatchItem{strictBatchOK("n0", "good"), strictBatchOK("n1", "first"), strictBatchOK("n1", "second")}
			for i := range items {
				items[i].Revision, items[i].Attr.Revision = 7, 7
			}
			if scenario == "mixed" {
				items[2] = client.V2MetaBatchItem{NodeID: "n1", Status: client.V2MetaBatchStatusNotInline}
			}
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/v2/meta/batch-read" {
					return false
				}
				s.writeReply(w, okPublishedReply(client.V2MetaBatchReadResponse{Items: items}))
				return true
			})
			got, err := fs.BatchRead(t.Context(), []uint64{files[0].Ino, files[1].Ino})
			if !errors.Is(err, syscall.EIO) || len(got) != 0 {
				t.Errorf("duplicate accepted: %v err=%v", got, err)
			}
			for _, file := range files {
				if _, a, ok := fs.PublishedSnapshot(file.Ino); !ok || a.Revision != 2 || a.Size != 4 {
					t.Errorf("changed metadata %+v", a)
				}
			}
		})
	}
}

func TestPublishedFirstPlan(t *testing.T) {
	for _, mode := range []string{"cached", "direct"} {
		t.Run(mode, func(t *testing.T) {
			s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, 4)
			if mode == "direct" {
				fs.readPlans = nil
			}
			file := files[0]
			var calls atomic.Int32
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/v2/meta/read-plan" {
					return false
				}
				body := "longer"
				switch calls.Add(1) {
				case 1:
					body = "short"
				case 2:
					body = "too long"
				}
				a := publishedTestAttr(file.NodeID, client.V2MetaKindFile, 7, 6, 0644)
				s.writeReply(w, okPublishedReply(client.V2MetaReadPlanResponse{Attr: a, InlineDataBase64: base64.StdEncoding.EncodeToString([]byte(body))}))
				return true
			})
			buf := make([]byte, 6)
			for _, bad := range []string{"short", "oversized"} {
				if n, err := fs.ReadAt(t.Context(), file.Ino, 0, buf); n != 0 || !errors.Is(err, inofs.ErrConflictRevision) {
					t.Fatalf("%s plan: %d %v", bad, n, err)
				}
				if _, a, ok := fs.PublishedSnapshot(file.Ino); !ok || a.Revision != 2 || a.Size != 4 {
					t.Fatalf("%s plan advanced metadata: %+v", bad, a)
				}
			}
			if n, err := fs.ReadAt(t.Context(), file.Ino, 0, buf); n != 6 || err != nil || string(buf) != "longer" {
				t.Fatalf("valid newer plan: %d %v %q", n, err, buf)
			}
		})
	}
}
