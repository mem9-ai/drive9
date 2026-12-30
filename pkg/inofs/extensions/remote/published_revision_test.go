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
	"time"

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

func TestPublishedExplicitLiveRevision(t *testing.T) {
	for _, mode := range []string{"attr", "no-attr", "outer-id"} {
		for _, body := range []string{"live", "wrong-size", "late"} {
			t.Run(mode+"/"+body, func(t *testing.T) {
				s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, 4, 4)
				first, second := files[0], files[1]
				items := []client.V2MetaBatchItem{strictBatchOK(first.NodeID, "good"), strictBatchOK(second.NodeID, body)}
				for i := range items {
					items[i].Revision, items[i].Attr.Revision = 7, 7
				}
				if body == "late" {
					items[1].Revision, items[1].Attr.Revision = 6, 6
				}
				switch mode {
				case "no-attr":
					items[1].Attr = nil
				case "outer-id":
					items[1].Attr.NodeID = ""
				}
				s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
					switch r.URL.Path {
					case "/v2/meta/batch-read":
						s.writeReply(w, okPublishedReply(client.V2MetaBatchReadResponse{Items: items}))
					case "/v2/meta/read-plan":
						a := publishedTestAttr(second.NodeID, client.V2MetaKindFile, 7, 4, 0644)
						s.writeReply(w, okPublishedReply(client.V2MetaReadPlanResponse{Attr: a, InlineDataBase64: base64.StdEncoding.EncodeToString([]byte("live"))}))
					default:
						return false
					}
					return true
				})
				// The first notification lands after preflight but before the second item is applied.
				fs.cfg.OnPublishedRevision = func(a inofs.Attr) {
					if a.Ino == first.Ino {
						buf := make([]byte, 4)
						if n, err := fs.ReadAt(t.Context(), second.Ino, 0, buf); err != nil || n != 4 || string(buf) != "live" {
							t.Fatalf("refresh n=%d err=%v data=%q", n, err, buf)
						}
					}
				}
				var reported uint64
				fs.cfg.OnRemoteOp = func(_ string, _ error, _ time.Duration, n uint64) { reported = n }
				got, err := fs.BatchRead(t.Context(), []uint64{first.Ino, second.Ino})
				if err != nil || string(got[first.Ino]) != "good" {
					t.Fatal("lost valid first item", err)
				}
				if _, a, ok := fs.PublishedSnapshot(second.Ino); !ok || a.Revision != 7 || a.Size != 4 {
					t.Fatalf("wrong live snapshot %+v", a)
				}
				data, delivered := got[second.Ino]
				if body == "live" {
					if string(data) != body || reported != 8 {
						t.Fatalf("same revision data=%q bytes=%d", data, reported)
					}
				} else if delivered || reported != 4 {
					t.Fatalf("rejected item delivered=%v data=%q bytes=%d", delivered, data, reported)
				}
			})
		}
	}
}

func TestPublishedClassicPlanCoverage(t *testing.T) {
	for _, mode := range []string{"cached", "direct"} {
		for _, scenario := range []string{"truncated", "gap", "complete", "continued", "inline-prefix", "hole", "sparse"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) {
				s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, 4)
				if mode == "direct" {
					fs.readPlans = nil
				}
				f := files[0]
				const content = "abcdefgh"
				var downloads atomic.Int32
				s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
					if r.URL.Path == "/object" {
						downloads.Add(1)
						_, _ = w.Write([]byte(content))
						return true
					}
					if r.URL.Path != "/v2/meta/read-plan" {
						return false
					}
					var req client.V2MetaReadPlanRequest
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						return false
					}
					a := publishedTestAttr(f.NodeID, client.V2MetaKindFile, 7, 8, 0644)
					a.StorageType = "s3"
					left := client.V2MetaReadExtent{URL: s.srv.URL + "/object", Length: 4}
					right := client.V2MetaReadExtent{URL: left.URL, FileOffset: 4, ObjectOffset: 4, Length: 4}
					plan := client.V2MetaReadPlanResponse{Attr: a, Extents: []client.V2MetaReadExtent{left}}
					switch scenario {
					case "complete":
						plan.Extents = []client.V2MetaReadExtent{right, left}
					case "gap":
						plan.Extents[0].Length = 3
						plan.Extents = append(plan.Extents, right)
					case "inline-prefix":
						plan.InlineDataBase64 = base64.StdEncoding.EncodeToString([]byte(content[:4]))
						plan.Extents[0] = right
					case "continued":
						if req.Offset == 0 {
							plan.NextOffset = 4
						} else {
							plan.Extents[0] = right
						}
					case "hole":
						plan.Extents = append(plan.Extents, client.V2MetaReadExtent{FileOffset: 4, Length: 4, IsHole: true})
					case "sparse":
						plan.Attr.StorageType, plan.Attr.ContentLayout = "extent", "extent"
					}
					s.writeReply(w, okPublishedReply(plan))
					return true
				})
				buf := bytes.Repeat([]byte{'?'}, 8)
				n, err := fs.ReadAt(t.Context(), f.Ino, 0, buf)
				_, live, ok := fs.PublishedSnapshot(f.Ino)
				if scenario == "truncated" || scenario == "gap" {
					if _, cached := fs.readPlans.get(f.Ino, 0); cached {
						t.Error("incomplete plan was cached")
					}
					if n != 0 || !errors.Is(err, inofs.ErrConflictRevision) || !ok || live.Revision != 2 || live.Size != 4 || downloads.Load() != 0 {
						t.Fatalf("n=%d err=%v data=%q rev=%d size=%d downloads=%d", n, err, buf, live.Revision, live.Size, downloads.Load())
					}
					return
				}
				want := content
				if scenario == "hole" || scenario == "sparse" {
					want = "abcd\x00\x00\x00\x00"
				}
				if err != nil || n != len(want) || string(buf) != want || !ok || live.Revision != 7 {
					t.Fatalf("n=%d err=%v data=%q rev=%d", n, err, buf, live.Revision)
				}
			})
		}
	}
}

func TestPublishedCurrentClassicCoverage(t *testing.T) {
	for _, mode := range []string{"cached", "direct"} {
		for _, stage := range []string{"first", "continuation"} {
			t.Run(mode+"/"+stage, func(t *testing.T) {
				const content = "abcdefghijkl"
				s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, int64(len(content)))
				if mode == "direct" {
					fs.readPlans = nil
				}
				file := files[0]
				var repaired atomic.Bool
				s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
					if r.URL.Path == "/object" {
						_, _ = w.Write([]byte(content))
						return true
					}
					if r.URL.Path != "/v2/meta/read-plan" {
						return false
					}
					var req client.V2MetaReadPlanRequest
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						return false
					}
					attr := publishedTestAttr(file.NodeID, client.V2MetaKindFile, file.Revision, file.Size, 0644)
					attr.StorageType = "s3"
					plan := client.V2MetaReadPlanResponse{Attr: attr}
					start, end := req.Offset, file.Size
					if stage == "continuation" && start == 0 {
						end, plan.NextOffset = 4, 4
					} else if !repaired.Load() {
						start = 8
					}
					plan.Extents = []client.V2MetaReadExtent{{URL: s.srv.URL + "/object", FileOffset: start, ObjectOffset: start, Length: end - start}}
					s.writeReply(w, okPublishedReply(plan))
					return true
				})
				buf := bytes.Repeat([]byte{'?'}, len(content))
				if n, err := fs.ReadAt(t.Context(), file.Ino, 0, buf); n != 0 || !errors.Is(err, inofs.ErrConflictRevision) {
					t.Errorf("incomplete segment n=%d err=%v data=%q", n, err, buf)
				}
				repaired.Store(true)
				if n, err := fs.ReadAt(t.Context(), file.Ino, 0, buf); err != nil || n != len(content) || string(buf) != content {
					t.Fatalf("repaired read n=%d err=%v data=%q", n, err, buf)
				}
			})
		}
	}
}

func TestPublishedBatchOuterNodeID(t *testing.T) {
	s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, 4)
	file := files[0]
	item := strictBatchOK(file.NodeID, "fresh")
	item.Revision, item.Attr.Revision = 7, 7
	setReply := func(item client.V2MetaBatchItem) {
		raw, err := json.Marshal(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{item}})
		if err != nil {
			t.Fatal(err)
		}
		raw = bytes.Replace(raw, []byte(`"node_id":"",`), nil, 1)
		s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
			s.writeReply(w, okPublishedReply(json.RawMessage(raw)))
			return true
		})
	}
	item.Attr.NodeID = "different"
	setReply(item)
	if got, err := fs.BatchRead(t.Context(), []uint64{file.Ino}); !errors.Is(err, syscall.EIO) || len(got) != 0 {
		t.Fatalf("mismatched ID accepted: %v %v", got, err)
	}
	item.Attr.NodeID = ""
	setReply(item)
	for _, demand := range []bool{false, true} {
		err := fs.PublishedBatchRead(t.Context(), files, demand, func([]inofs.PublishedResult) {
			t.Error("strict batch delivered incomplete attributes")
		})
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("strict demand=%t err=%v", demand, err)
		}
	}
	got, err := fs.BatchRead(t.Context(), []uint64{file.Ino})
	if err != nil || string(got[file.Ino]) != "fresh" {
		t.Fatalf("explicit result=%q err=%v", got[file.Ino], err)
	}
	if id, a, ok := fs.PublishedSnapshot(file.Ino); !ok || id != file.NodeID || a.Revision != 7 || a.Size != 5 {
		t.Fatalf("explicit refresh id=%s attr=%+v", id, a)
	}
}
