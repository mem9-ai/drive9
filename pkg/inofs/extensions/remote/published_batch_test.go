package remote

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

func strictBatchFixture(t *testing.T, caps client.V2MetaCapabilities, sizes ...int64) (*publishedProbeServer, *FS, []inofs.PublishedRead) {
	t.Helper()
	s := newPublishedProbeServer(t)
	s.setCapsReply(func() publishedReply {
		r := validPublishedCapabilities()
		r.Capabilities.MaxBatchReadItems = caps.MaxBatchReadItems
		r.Capabilities.MaxBatchReadBytes = caps.MaxBatchReadBytes
		return okPublishedReply(r)
	})
	fs := s.startVerified(t, nil)
	var files []inofs.PublishedRead
	for i, size := range sizes {
		id := fmt.Sprintf("n%d", i)
		a := fs.nodes.intern(publishedTestAttr(id, client.V2MetaKindFile, 2, size, 0644), 1)
		files = append(files, inofs.PublishedRead{Ino: a.Ino, NodeID: id, Size: size, Revision: 2})
	}
	return s, fs, files
}

func strictBatchOK(id, data string) client.V2MetaBatchItem {
	a := publishedTestAttr(id, client.V2MetaKindFile, 2, int64(len(data)), 0644)
	return client.V2MetaBatchItem{NodeID: id, Status: client.V2MetaBatchStatusOK, Revision: 2, Attr: &a, InlineDataBase64: base64.StdEncoding.EncodeToString([]byte(data))}
}

func TestPublishedStrictBatchProof(t *testing.T) {
	for _, name := range []string{"missing-proof", "duplicate-proof", "wrong-proof", "non-200", "missing", "duplicate", "extra", "unrequested", "invalid-status", "bad-data", "data-on-failure", "wrong-kind", "wrong-id", "virtual", "negative-revision", "trailing"} {
		t.Run(name, func(t *testing.T) {
			s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{}, 1, 1)
			items := []client.V2MetaBatchItem{strictBatchOK("n0", "a"), strictBatchOK("n1", "b")}
			bad := &items[1]
			p := okPublishedReply(nil)
			switch name {
			case "missing-proof":
				p.headers = nil
			case "duplicate-proof":
				p.headers = append(p.headers, p.headers[0])
			case "wrong-proof":
				p.headers = []string{"drive_b"}
			case "non-200":
				p.status = 206
			case "missing":
				items = items[:1]
			case "duplicate":
				items[1] = items[0]
			case "extra":
				items = append(items, strictBatchOK("n2", "c"))
			case "unrequested":
				items[1] = strictBatchOK("n2", "c")
			case "invalid-status":
				bad.Status = "UNKNOWN"
			case "bad-data":
				bad.InlineDataBase64 = "!"
			case "data-on-failure":
				bad.Status = client.V2MetaBatchStatusAccessDenied
			case "wrong-kind":
				bad.Attr.Kind = client.V2MetaKindDir
			case "wrong-id":
				bad.Attr.NodeID = "n0"
			case "virtual":
				bad.Attr.Virtual = true
			case "negative-revision":
				bad.Revision = -1
			}
			p.body = client.V2MetaBatchReadResponse{Items: items}
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				s.writeReply(w, p)
				if name == "trailing" {
					_, _ = w.Write([]byte("{}"))
				}
				return true
			})
			before := fs.nodes.count()
			for _, demand := range []bool{true, false} {
				var seen int
				err := fs.PublishedBatchRead(t.Context(), files, demand, func(results []inofs.PublishedResult) { seen += len(results) })
				var pe *client.PublishedError
				if !errors.As(err, &pe) || pe.Kind != client.PublishedErrorProtocol || !errors.Is(err, syscall.EIO) || seen != 0 || fs.nodes.count() != before {
					t.Fatalf("demand=%v err=%v delivered=%d nodes=%d", demand, err, seen, fs.nodes.count())
				}
				for _, file := range files {
					m, ok := fs.nodes.metaOf(file.Ino)
					if !ok || m.revision != 2 || m.size != 1 || m.nodeID != file.NodeID {
						t.Error("updated node on rejected response")
					}
				}
			}
		})
	}
}

func TestPublishedStrictBatchItems(t *testing.T) {
	s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{MaxBatchReadItems: 16}, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1)
	items := []client.V2MetaBatchItem{
		strictBatchOK("n0", "a"), strictBatchOK("n1", ""),
		{NodeID: "n2", Status: client.V2MetaBatchStatusNotInline},
		{NodeID: "n3", Status: client.V2MetaBatchStatusTooLarge},
		{NodeID: "n4", Status: client.V2MetaBatchStatusNotFound},
		{NodeID: "n5", Status: client.V2MetaBatchStatusAccessDenied},
		strictBatchOK("n6", "z"), strictBatchOK("n7", ""), strictBatchOK("n8", "f"),
		strictBatchOK("n9", "p"), strictBatchOK("n10", "q"),
	}
	items[0].Attr = nil
	items[6].Revision, items[6].Attr.Revision = 7, 7
	items[8].Attr.Size = 5
	items[9].Attr.Revision = 3
	items[10].Revision = 0
	slices.Reverse(items)
	s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
		s.writeReply(w, okPublishedReply(client.V2MetaBatchReadResponse{Items: items}))
		return true
	})
	for _, demand := range []bool{true, false} {
		got := map[uint64]inofs.PublishedResult{}
		err := fs.PublishedBatchRead(t.Context(), files, demand, func(rs []inofs.PublishedResult) {
			for _, r := range rs {
				if _, dup := got[r.Ino]; dup {
					t.Fatal("duplicate result")
				}
				got[r.Ino] = r
			}
		})
		if err != nil || len(got) != len(files) {
			t.Fatalf("items %d %v", len(got), err)
		}
		for i, file := range files {
			r := got[file.Ino]
			var wantErr error
			want := ""
			switch i {
			case 0:
				want = "a"
			case 1:
			case 4:
				wantErr = inofs.ErrNotFound
			case 5:
				wantErr = inofs.ErrAccess
			default:
				wantErr = inofs.ErrAgain
			}
			if r.PublishedRead != file || !errors.Is(r.Err, wantErr) || string(r.Data) != want || (wantErr != nil && r.Data != nil) {
				t.Errorf("item %d %+v", i, r)
			}
			if m, ok := fs.nodes.metaOf(file.Ino); !ok || m.revision != 2 || m.size != file.Size {
				t.Errorf("strict mutated inode %d", i)
			}
		}
	}
}

func TestPublishedStrictBatchShards(t *testing.T) {
	for _, scenario := range []string{"success", "bad-proof", "denied", "unavailable", "evicted", "advanced", "canceled", "timeout", "deleted", "local"} {
		t.Run(scenario, func(t *testing.T) {
			s, fs, files := strictBatchFixture(t, client.V2MetaCapabilities{MaxBatchReadItems: 2, MaxBatchReadBytes: 5}, 6, 2, 2, 1, 5, 1)
			var mu sync.Mutex
			var calls [][]string
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				var req client.V2MetaBatchReadRequest
				if r.URL.Path != "/v2/meta/batch-read" || r.Method != "POST" || json.NewDecoder(r.Body).Decode(&req) != nil {
					return false
				}
				s.assertView(req.View)
				mu.Lock()
				calls = append(calls, slices.Clone(req.NodeIDs))
				mu.Unlock()
				var items []client.V2MetaBatchItem
				for _, id := range req.NodeIDs {
					for _, f := range files {
						if f.NodeID == id {
							items = append(items, strictBatchOK(id, strings.Repeat(id[1:], int(f.Size))))
						}
					}
				}
				p := okPublishedReply(client.V2MetaBatchReadResponse{Items: items})
				if slices.Contains(req.NodeIDs, "n3") {
					switch scenario {
					case "canceled":
						p = errPublishedReply(499, client.V2MetaErrCodeCanceled, 125)
					case "timeout":
						p = errPublishedReply(504, client.V2MetaErrCodeTimeout, 110)
					case "deleted":
						p = errPublishedReply(404, client.V2MetaErrCodePublishedFSNotFound, 2)
					case "bad-proof":
						p.headers = []string{"drive_b"}
					case "denied":
						p = errPublishedReply(403, client.V2MetaErrCodeAccessDenied, 13)
					case "unavailable":
						p = errPublishedReply(503, client.V2MetaErrCodePublishedFSUnavailable, 11)
					}
				}
				s.writeReply(w, p)
				return true
			})
			var accepted []string
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := fs.PublishedBatchRead(ctx, files, true, func(rs []inofs.PublishedResult) {
				for _, r := range rs {
					if r.Err != nil || string(r.Data) != strings.Repeat(r.NodeID[1:], int(r.Size)) {
						t.Error("wrong verified result", r.NodeID, r.Err)
					}
					accepted = append(accepted, r.NodeID)
				}
				if len(accepted) == 2 {
					if scenario == "local" {
						cancel()
					}
					if scenario == "evicted" {
						fs.ForgetIno(files[3].Ino)
					}
					if scenario == "advanced" {
						fs.nodes.updateRevision(files[3].Ino, 7, 1)
					}
				}
			})
			cancel()
			mu.Lock()
			defer mu.Unlock()
			want := [][]string{{"n1", "n2"}, {"n3"}, {"n4"}, {"n5"}}
			delivered := []string{"n1", "n2", "n3", "n4", "n5"}
			var failure error
			switch scenario {
			case "canceled":
				failure = syscall.ECANCELED
			case "timeout":
				failure = syscall.ETIMEDOUT
			case "local":
				failure = inofs.ErrLocalCanceled
			case "bad-proof", "deleted":
				failure = syscall.EIO
			case "denied":
				failure = inofs.ErrAccess
			case "unavailable":
				failure = inofs.ErrAgain
			case "evicted", "advanced":
				want = slices.Delete(want, 1, 2)
				delivered = slices.Delete(delivered, 2, 3)
			}
			if failure != nil {
				want = want[:2]
				delivered = delivered[:2]
			}
			if scenario == "local" {
				want = want[:1]
			}
			if scenario == "unavailable" {
				want = append(want, []string{"n3"}, []string{"n3"}, []string{"n4"}, []string{"n5"})
				delivered = append(delivered, "n4", "n5")
			}
			if errors.Is(err, inofs.ErrNotFound) || errors.Is(err, inofs.ErrLocalCanceled) != (scenario == "local") {
				t.Fatal("incorrect error classification", err)
			}
			if !errors.Is(err, failure) || !reflect.DeepEqual(calls, want) || !slices.Equal(accepted, delivered) {
				t.Fatalf("POSTs %v delivered %v err %v", calls, accepted, err)
			}
		})
	}
}

func TestPublishedStrictBatchRequiresVerifiedTarget(t *testing.T) {
	s := newPublishedProbeServer(t)
	f := s.newRemote(t, nil)
	var called bool
	err := f.PublishedBatchRead(t.Context(), []inofs.PublishedRead{{Ino: 2, NodeID: "a", Revision: 2, Size: 1}}, true, func([]inofs.PublishedResult) { called = true })
	if !errors.Is(err, syscall.EIO) || called || s.capsHits.Load() != 0 || s.rootHits.Load() != 0 {
		t.Fatal("unverified request", err)
	}
}

func TestPublishedStrictBatchNoEmptyRPC(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sizes []int64
		want  [][]string
	}{
		{"only", []int64{0}, nil}, {"all", []int64{0, 0}, nil},
		{"last", []int64{1, 0}, [][]string{{"n0"}}},
		{"middle", []int64{1, 0, 1}, [][]string{{"n0"}, {"n2"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, f, files := strictBatchFixture(t, client.V2MetaCapabilities{MaxBatchReadItems: 1}, tc.sizes...)
			var mu sync.Mutex
			var calls [][]string
			s.setReadHandler(func(w http.ResponseWriter, r *http.Request) bool {
				var req client.V2MetaBatchReadRequest
				if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.NodeIDs) != 1 {
					return false
				}
				mu.Lock()
				calls = append(calls, req.NodeIDs)
				mu.Unlock()
				s.writeReply(w, okPublishedReply(client.V2MetaBatchReadResponse{Items: []client.V2MetaBatchItem{strictBatchOK(req.NodeIDs[0], "X")}}))
				return true
			})
			var accepted int
			err := f.PublishedBatchRead(t.Context(), files, true, func(rs []inofs.PublishedResult) {
				for _, r := range rs {
					if r.Err != nil || string(r.Data) != "X" || r.Size != 1 {
						t.Errorf("bad result %+v", r)
					}
					accepted++
				}
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil || accepted != len(tc.want) || !reflect.DeepEqual(calls, tc.want) {
				t.Fatalf("err=%v calls=%v accepted=%d", err, calls, accepted)
			}
		})
	}
}
