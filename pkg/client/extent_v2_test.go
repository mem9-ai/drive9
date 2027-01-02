package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// extentV2TestServer fakes the extent content-layout v2 surface: ranged GET
// answers a block read plan over a fixed three-segment file (data, hole,
// data), PATCH/presign-batch/complete drive the write flows, and /obj hosts
// the block objects.
type extentV2TestServer struct {
	*httptest.Server
	mu sync.Mutex

	patchBodies   []map[string]any
	completes     []map[string]any
	initiates     []map[string]any
	presignBodies []map[string]any
	putBlocks     map[string][]byte
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// extentTestFile is AAAA(4) + hole(8) + BBBB(4): 16 bytes total.
var extentTestFile = func() []byte {
	b := make([]byte, 16)
	copy(b, "AAAA")
	copy(b[12:], "BBBB")
	return b
}()

func newExtentV2TestServer(t *testing.T) *extentV2TestServer {
	t.Helper()
	ts := &extentV2TestServer{putBlocks: map[string][]byte{}}
	mux := http.NewServeMux()

	// Block objects: GET honors Range (sub-block reads), PUT stores bytes.
	mux.HandleFunc("/obj/", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Path[len("/obj/"):]
		switch r.Method {
		case http.MethodGet:
			ts.mu.Lock()
			data, ok := ts.putBlocks[key]
			ts.mu.Unlock()
			if !ok {
				http.Error(w, "no such block", http.StatusNotFound)
				return
			}
			// Whole-object presign: honor a client-narrowed Range.
			if rng := r.Header.Get("Range"); rng != "" {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil {
					if end >= int64(len(data)) {
						end = int64(len(data)) - 1
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(data[start : end+1])
					return
				}
			}
			_, _ = w.Write(data)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			ts.mu.Lock()
			ts.putBlocks[key] = body
			ts.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/v1/fs/", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			// Stat: the fixed file reports extent layout.
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.Header().Set("X-Dat9-Revision", "7")
			w.Header().Set("Content-Length", fmt.Sprint(len(extentTestFile)))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.Header().Set("X-Dat9-Storage-Type", "extent")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusPartialContent)
			_ = json.NewEncoder(w).Encode(ExtentReadPlan{
				Size:     int64(len(extentTestFile)),
				Revision: 7,
				Blocks: []ExtentReadPlanBlock{
					{FileOffset: 0, Length: 4, BlockKey: "a", BlockOffset: 0, URL: ts.URL + "/obj/a"},
					{FileOffset: 4, Length: 8, Zero: true},
					{FileOffset: 12, Length: 4, BlockKey: "b", BlockOffset: 0, URL: ts.URL + "/obj/b"},
				},
			})
		case http.MethodPatch:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			ts.mu.Lock()
			ts.patchBodies = append(ts.patchBodies, body)
			ts.mu.Unlock()
			dirty, _ := body["dirty_blocks"].([]any)
			blocks := make([]ExtentWritePlanBlock, 0, len(dirty))
			for i := range dirty {
				d := dirty[i].(map[string]any)
				blocks = append(blocks, ExtentWritePlanBlock{
					Chunk: uint32(d["chunk"].(float64)), Off: uint32(d["off"].(float64)),
					Size: int64(d["size"].(float64)), Checksum: d["checksum"].(string),
					URL: fmt.Sprintf("%s/obj/patch-%d", ts.URL, i),
				})
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(ExtentWritePlan{UploadID: "patch-1", NewSize: int64(body["new_size"].(float64)), Blocks: blocks})
		default:
			http.Error(w, "bad method", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/v2/uploads/initiate", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		ts.mu.Lock()
		ts.initiates = append(ts.initiates, body)
		ts.mu.Unlock()
		// Extent sessions answer an empty Key; legacy servers ignore the
		// layout field and answer a classic plan (Key != "").
		if body["layout"] != "extent" {
			http.Error(w, "expected layout=extent", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(uploadPlanV2{
			UploadID: "seq-1", PartSize: 4 << 20,
			TotalParts:       int(body["total_size"].(float64)/(4<<20)) + 1,
			ChecksumContract: checksumContract{Supported: []string{"SHA-256"}, Required: true},
		})
	})

	mux.HandleFunc("/v2/uploads/", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		ts.mu.Lock()
		defer ts.mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "/presign-batch"):
			ts.presignBodies = append(ts.presignBodies, body)
			parts, _ := body["parts"].([]any)
			out := make([]presignedPart, 0, len(parts))
			for i := range parts {
				m := parts[i].(map[string]any)
				n := int(m["part_number"].(float64))
				// The server decodes checksum as an {algorithm,value} object.
				cs := m["checksum"].(map[string]any)
				if cs["algorithm"] != "sha256" {
					http.Error(w, "bad algorithm", http.StatusBadRequest)
					return
				}
				sum := cs["value"].(string)
				out = append(out, presignedPart{Number: n, URL: fmt.Sprintf("%s/obj/seq-%d", ts.URL, n), ChecksumSHA256: sum})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"parts": out})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			ts.completes = append(ts.completes, body)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "completed"})
		default:
			http.Error(w, "bad upload route", http.StatusNotFound)
		}
	})

	ts.Server = httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	ts.mu.Lock()
	ts.putBlocks["a"] = extentTestFile[:4]
	ts.putBlocks["b"] = extentTestFile[12:]
	ts.mu.Unlock()
	return ts
}

func TestExtentV2ReadStreamServesPlan(t *testing.T) {
	ts := newExtentV2TestServer(t)
	cl := New(ts.URL, "")
	rc, err := cl.ReadStream(context.Background(), "/big.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(extentTestFile) {
		t.Fatalf("ReadStream bytes = %q, want %q", got, extentTestFile)
	}
}

func TestReadExtentPinned(t *testing.T) {
	for _, page := range []string{"initial", "continuation", "refresh"} {
		for _, tc := range []struct {
			name, id, rev string
			size          int64
			want          error
		}{
			{"intact", "res", "4", 2, nil},
			{"lagging", "res", "3", 2, ErrConflict},
			{"newer", "res", "5", 2, ErrConflict},
			{"missing-revision", "res", "", 2, ErrConflict},
			{"wrong-size", "res", "4", 3, ErrConflict},
			{"wrong-resource", "other", "4", 2, ErrResourceMismatch},
			{"missing-resource", "", "4", 2, ErrResourceMismatch},
			{"classic", "", "", 0, ErrExtentNotServed},
			{"not-found", "", "", 0, ErrResourceMismatch},
		} {
			t.Run(page+"/"+tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/expired":
						w.WriteHeader(http.StatusForbidden)
						return
					case "/data":
						_, _ = io.WriteString(w, "ab")
						return
					}
					id, rev := tc.id, tc.rev
					plan := ExtentReadPlan{Size: tc.size}
					block := ExtentReadPlanBlock{Length: 2, URL: "http://" + r.Host + "/data"}
					if page != "initial" && r.Header.Get("Range") == "" {
						// Start with a valid plan that forces a second GET.
						id, rev, plan.Size = "res", "4", 2
						if page == "continuation" {
							block.Length, plan.NextOffset = 1, 1
						} else {
							block.URL = "http://" + r.Host + "/expired"
						}
					} else if tc.name == "not-found" {
						http.NotFound(w, r)
						return
					} else if tc.name == "classic" {
						_, _ = io.WriteString(w, "ab")
						return
					} else if page == "continuation" {
						block.FileOffset, block.BlockOffset, block.Length = 1, 1, 1
					}
					w.Header().Set("X-Dat9-Content-Layout", "extent")
					if id != "" {
						w.Header().Set("X-Dat9-Resource-ID", id)
					}
					if rev != "" {
						w.Header().Set("X-Dat9-Revision", rev)
					}
					plan.Blocks = []ExtentReadPlanBlock{block}
					_ = json.NewEncoder(w).Encode(plan)
				}))
				t.Cleanup(srv.Close)

				rc, err := New(srv.URL, "").ReadExtentPinned(t.Context(), "/file", "res", 4, 2)
				if page == "initial" && tc.name == "not-found" {
					if !IsNotFound(err) {
						t.Errorf("open = %v, want HTTP 404", err)
					}
					return
				}
				if page == "initial" && tc.want != nil {
					if !errors.Is(err, tc.want) {
						t.Errorf("open = %v, want %v", err, tc.want)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(rc)
				_ = rc.Close()
				var want string
				if tc.want == nil {
					want = "ab"
				} else if page == "continuation" {
					want = "a" // Only the verified first page may be returned.
				}
				if !errors.Is(err, tc.want) || string(got) != want {
					t.Errorf("read = %q, %v, want %q, %v", got, err, want, tc.want)
				}
			})
		}
	}
}

func TestReadExtentPinnedEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("X-Dat9-Content-Layout", "extent")
		w.Header().Set("X-Dat9-Resource-ID", "res")
		w.Header().Set("X-Dat9-Revision", "4")
		_ = json.NewEncoder(w).Encode(ExtentReadPlan{Size: 0})
	}))
	t.Cleanup(srv.Close)

	rc, err := New(srv.URL, "").ReadExtentPinned(t.Context(), "/empty", "res", 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || len(got) != 0 {
		t.Errorf("empty read = %q, %v", got, err)
	}
}

func TestExtentV2GetExtentReadPlan(t *testing.T) {
	ts := newExtentV2TestServer(t)
	cl := New(ts.URL, "")
	plan, err := cl.GetExtentReadPlan(context.Background(), "/big.bin", 0, 15)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Size != 16 || plan.Revision != 7 {
		t.Fatalf("plan size/rev = %d/%d", plan.Size, plan.Revision)
	}
	if len(plan.Blocks) != 3 || !plan.Blocks[1].Zero || plan.Blocks[0].BlockKey != "a" {
		t.Fatalf("unexpected blocks: %+v", plan.Blocks)
	}
}

func TestExtentV2GetExtentReadPlanNotFoundAndNonExtent(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/fs/missing", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"not found","code":"not_found"}`))
	})
	mux.HandleFunc("/v1/fs/unsatisfiable", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		_, _ = w.Write([]byte(`{"error":"invalid range"}`))
	})
	mux.HandleFunc("/v1/fs/classic", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Dat9-Content-Layout", "single")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("classic"))
	})
	mux.HandleFunc("/v1/fs/redirect", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://example.invalid/obj")
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cl := New(srv.URL, "")
	if _, err := cl.GetExtentReadPlan(context.Background(), "/missing", 0, 1023); !IsNotFound(err) {
		t.Fatalf("404 GetExtentReadPlan err = %v, want IsNotFound", err)
	}
	var se *StatusError
	if _, err := cl.GetExtentReadPlan(context.Background(), "/unsatisfiable", 0, 1023); !errors.As(err, &se) || se.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("416 GetExtentReadPlan err = %v, want 416 StatusError", err)
	}
	if _, err := cl.GetExtentReadPlan(context.Background(), "/classic", 0, 1023); !errors.Is(err, ErrExtentNotServed) {
		t.Fatalf("200 classic GetExtentReadPlan err = %v, want ErrExtentNotServed", err)
	}
	if _, err := cl.GetExtentReadPlan(context.Background(), "/redirect", 0, 1023); !errors.Is(err, ErrExtentNotServed) {
		t.Fatalf("307 redirect GetExtentReadPlan err = %v, want ErrExtentNotServed", err)
	}
}

func TestExtentV2CommitExtentPatchFlow(t *testing.T) {
	ts := newExtentV2TestServer(t)
	cl := New(ts.URL, "")
	// Dirty bytes at file offset 12..16 (chunk 0, off 12).
	dirty := []byte("CCCC")
	err := cl.CommitExtentPatch(context.Background(), "/big.bin", 16, []ExtentBlockWrite{{Chunk: 0, Off: 12, Data: dirty}}, 7)
	if err != nil {
		t.Fatal(err)
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.patchBodies) != 1 {
		t.Fatalf("PATCH calls = %d", len(ts.patchBodies))
	}
	pb := ts.patchBodies[0]
	if pb["new_size"].(float64) != 16 || pb["expected_revision"].(float64) != 7 {
		t.Fatalf("PATCH body = %+v", pb)
	}
	blocks := pb["dirty_blocks"].([]any)
	if len(blocks) != 1 {
		t.Fatalf("dirty_blocks = %+v", blocks)
	}
	b0 := blocks[0].(map[string]any)
	if b0["checksum"].(string) != sha256Hex(dirty) {
		t.Fatalf("checksum = %v", b0["checksum"])
	}
	if string(ts.putBlocks["patch-0"]) != "CCCC" {
		t.Fatalf("uploaded block = %q", ts.putBlocks["patch-0"])
	}
	if len(ts.completes) != 1 {
		t.Fatalf("complete calls = %d", len(ts.completes))
	}
	cp := ts.completes[0]["parts"].([]any)
	p0 := cp[0].(map[string]any)
	// chunk=0 is omitted by omitempty; zero decodes back to chunk 0.
	getF := func(m map[string]any, k string) float64 {
		if v, ok := m[k].(float64); ok {
			return v
		}
		return 0
	}
	if getF(p0, "number") != 1 || p0["etag"].(string) != sha256Hex(dirty) ||
		getF(p0, "chunk") != 0 || getF(p0, "off") != 12 || getF(p0, "size") != 4 {
		t.Fatalf("complete part = %+v", p0)
	}
}

func TestExtentV2WriteExtentStreamSequential(t *testing.T) {
	ts := newExtentV2TestServer(t)
	cl := New(ts.URL, "")
	// 8 MiB + 4 KiB: three 4 MiB parts, the last one short.
	data := make([]byte, 8<<20|4096)
	for i := range data {
		data[i] = byte(i)
	}
	if err := cl.WriteExtentStreamConditional(context.Background(), "/new.bin", bytesReaderAt(data), int64(len(data)), nil, -1); err != nil {
		t.Fatal(err)
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.initiates) != 1 || ts.initiates[0]["layout"] != "extent" {
		t.Fatalf("initiate = %+v", ts.initiates)
	}
	if ts.initiates[0]["total_size"].(float64) != float64(len(data)) {
		t.Fatalf("initiate total_size = %v", ts.initiates[0]["total_size"])
	}
	if len(ts.completes) != 1 {
		t.Fatalf("complete calls = %d", len(ts.completes))
	}
	parts := ts.completes[0]["parts"].([]any)
	if len(parts) != 3 {
		t.Fatalf("parts = %d, want 3", len(parts))
	}
	for i, p := range parts {
		m := p.(map[string]any)
		if _, hasChunk := m["chunk"]; hasChunk {
			t.Fatalf("sequential part %d carries explicit chunk", i)
		}
		start := int64(i) * (4 << 20)
		end := start + (4 << 20)
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		if m["etag"].(string) != sha256Hex(data[start:end]) {
			t.Fatalf("part %d etag mismatch", i)
		}
	}
	for n := 1; n <= 3; n++ {
		key := fmt.Sprintf("seq-%d", n)
		start := int64(n-1) * (4 << 20)
		end := start + (4 << 20)
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		if string(ts.putBlocks[key]) != string(data[start:end]) {
			t.Fatalf("part %d bytes mismatch", n)
		}
	}
}

type bytesReaderAt []byte

func (b bytesReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(b)) {
		return 0, io.EOF
	}
	n := copy(p, b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func TestExtentV2ZeroRunServesFullHole(t *testing.T) {
	// A 4 MiB hole read through small buffers must emit every zero byte
	// and keep the trailing data aligned.
	ts := newExtentV2TestServer(t)
	ts.mu.Lock()
	ts.putBlocks["a"] = []byte("HEAD")
	ts.putBlocks["b"] = []byte("TAIL")
	ts.mu.Unlock()
	srv := ts.Server
	ts.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/obj/a":
			_, _ = w.Write([]byte("HEAD"))
		case r.URL.Path == "/obj/b":
			_, _ = w.Write([]byte("TAIL"))
		case r.Method == http.MethodHead:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.Header().Set("Content-Length", fmt.Sprint(4+4<<20+4))
			w.WriteHeader(200)
		default:
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusPartialContent)
			_ = json.NewEncoder(w).Encode(ExtentReadPlan{
				Size: 4 + 4<<20 + 4, Revision: 1,
				Blocks: []ExtentReadPlanBlock{
					{FileOffset: 0, Length: 4, BlockKey: "a", URL: srv.URL + "/obj/a"},
					{FileOffset: 4, Length: 4 << 20, Zero: true},
					{FileOffset: 4 + 4<<20, Length: 4, BlockKey: "b", URL: srv.URL + "/obj/b"},
				},
			})
		}
	}))
	t.Cleanup(ts.Close)
	cl := New(ts.URL, "")
	rc, err := cl.ReadStream(context.Background(), "/hole.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4+4<<20+4 {
		t.Fatalf("len = %d", len(got))
	}
	if string(got[:4]) != "HEAD" || string(got[len(got)-4:]) != "TAIL" {
		t.Fatal("data blocks misplaced")
	}
	for i := 4; i < 4+4<<20; i++ {
		if got[i] != 0 {
			t.Fatalf("hole byte %d = %d", i, got[i])
		}
	}
}

func TestExtentV2RangedReadBoundsLength(t *testing.T) {
	ts := newExtentV2TestServer(t)
	cl := New(ts.URL, "")
	rc, err := cl.ReadStreamRange(context.Background(), "/big.bin", 0, 4)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || string(got) != "AAAA" {
		t.Fatalf("ranged read = %q (%d bytes), want exactly 4", got, len(got))
	}
}

func TestExtentV2BlockRangeGETWithPlain200(t *testing.T) {
	// Object server ignoring Range must not misalign the slice.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("0123456789abcdef"))
	}))
	t.Cleanup(ts.Close)
	cl := New(ts.URL, "")
	rc, err := cl.FetchExtentBlockRange(context.Background(), ts.URL+"/obj/x", 4, 3)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "456" {
		t.Fatalf("plain-200 slice = %q, want 456", got)
	}
}

func TestTruncateExtentConditional(t *testing.T) {
	var mu sync.Mutex
	rev := int64(3)
	size := int64(8 << 20)
	resID := "res-extent-1"
	conflictsRemaining := 1
	patchRevs := []int64{}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/fs/ext.bin", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("X-Dat9-Content-Layout", string(ContentLayoutExtent))
			w.Header().Set("X-Dat9-Revision", fmt.Sprint(rev))
			w.Header().Set("X-Dat9-Resource-ID", resID)
			w.Header().Set("Content-Length", fmt.Sprint(size))
			w.WriteHeader(http.StatusOK)
		case http.MethodPatch:
			var body struct {
				NewSize          int64 `json:"new_size"`
				ExpectedRevision int64 `json:"expected_revision"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			patchRevs = append(patchRevs, body.ExpectedRevision)
			if conflictsRemaining > 0 {
				conflictsRemaining--
				rev++
				http.Error(w, `{"error":"revision conflict"}`, http.StatusConflict)
				return
			}
			rev++
			size = body.NewSize
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(ExtentWritePlan{UploadID: "p-trunc", NewSize: body.NewSize})
		default:
			http.Error(w, "unexpected", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/v2/uploads/p-trunc/complete", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		curRev := rev
		curRes := resID
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "completed", "revision": curRev, "resource_id": curRes})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cl := New(srv.URL, "")
	st := &StatResult{Size: 8 << 20, Revision: 3, ResourceID: resID, ContentLayout: ContentLayoutExtent}
	updated, err := cl.TruncateExtentConditional(context.Background(), "/ext.bin", st, 0)
	if err != nil {
		t.Fatalf("TruncateExtentConditional(0): %v", err)
	}
	if updated.Size != 0 || updated.Revision != 5 || len(patchRevs) != 2 {
		t.Fatalf("updated=%+v patchRevs=%v, want size=0 rev=5 attempts=2", updated, patchRevs)
	}

	// Changing ResourceID across a conflict aborts instead of truncating a replacement.
	mu.Lock()
	conflictsRemaining = 1
	rev = 5
	size = 4096
	mu.Unlock()
	mux2 := http.NewServeMux()
	mux2.HandleFunc("/v1/fs/rep.bin", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodHead {
			w.Header().Set("X-Dat9-Content-Layout", string(ContentLayoutExtent))
			w.Header().Set("X-Dat9-Revision", fmt.Sprint(rev))
			w.Header().Set("X-Dat9-Resource-ID", resID)
			w.Header().Set("Content-Length", fmt.Sprint(size))
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodPatch {
			resID = "res-extent-2"
			http.Error(w, `{"error":"revision conflict"}`, http.StatusConflict)
			return
		}
		http.Error(w, "unexpected", http.StatusMethodNotAllowed)
	})
	srv2 := httptest.NewServer(mux2)
	defer srv2.Close()
	cl2 := New(srv2.URL, "")
	_, err = cl2.TruncateExtentConditional(context.Background(), "/rep.bin", &StatResult{
		Size: 4096, Revision: 5, ResourceID: "res-extent-1", ContentLayout: ContentLayoutExtent,
	}, 0)
	if !errors.Is(err, ErrResourceMismatch) {
		t.Fatalf("resource change err = %v, want ErrResourceMismatch", err)
	}
}
