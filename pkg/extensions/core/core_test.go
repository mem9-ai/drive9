package core

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/internal/testbackend"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fs"
)

type fakeNode struct {
	data  []byte
	isDir bool
	mode  uint32 // full mode, including S_IFMT for symlinks
	rev   int64
	mtime int64
}

type fakeBackend struct {
	mu      sync.Mutex
	files   map[string]*fakeNode
	nextRev int64
	// forceConflict makes the next N conditional writes to a path answer
	// 409, simulating a concurrent revision bump.
	forceConflict map[string]int
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		files: map[string]*fakeNode{"/": {isDir: true, mode: 0o755}},
		// fixtures below assign revs 1..9; server-assigned revs start at 10
		nextRev:       10,
		forceConflict: map[string]int{},
	}
}

func (b *fakeBackend) node(p string) *fakeNode {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.files[p]
}

func (b *fakeBackend) writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func (b *fakeBackend) writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (b *fakeBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/status" && r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","max_upload_bytes":1073741824,"inline_threshold":1048576}`))
		return
	}
	p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
	if p == "" {
		p = "/"
	}
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodHead:
		b.mu.Lock()
		n := b.files[p]
		b.mu.Unlock()
		if n == nil {
			b.writeErr(w, http.StatusNotFound, "not found")
			return
		}
		w.Header().Set("X-Dat9-IsDir", strconv.FormatBool(n.isDir))
		w.Header().Set("Content-Length", strconv.Itoa(len(n.data)))
		w.Header().Set("X-Dat9-Revision", strconv.FormatInt(n.rev, 10))
		w.Header().Set("X-Dat9-Mode", strconv.FormatUint(uint64(n.mode), 10))
		w.Header().Set("X-Dat9-Mtime", strconv.FormatInt(n.mtime, 10))
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodGet && q.Has("list"):
		b.mu.Lock()
		n := b.files[p]
		prefix := "/"
		if p != "/" {
			prefix = p + "/"
		}
		var out []fakeEntry
		if n != nil && n.isDir {
			for cp, child := range b.files {
				if cp == p || !strings.HasPrefix(cp, prefix) {
					continue
				}
				rest := cp[len(prefix):]
				name := rest
				isDir := child.isDir
				if i := strings.IndexByte(rest, '/'); i >= 0 {
					name, isDir = rest[:i], true
				}
				if name == "" || hasName(out, name) {
					continue
				}
				mode := child.mode
				if mode == 0 {
					mode = 0o644
				}
				out = append(out, fakeEntry{Name: name, Size: int64(len(child.data)), IsDir: isDir, Revision: child.rev, Mtime: child.mtime, Mode: mode, HasMode: true})
			}
		}
		b.mu.Unlock()
		if n == nil {
			b.writeErr(w, http.StatusNotFound, "not found")
			return
		}
		b.writeJSON(w, map[string]any{"entries": out})

	case r.Method == http.MethodGet:
		b.mu.Lock()
		n := b.files[p]
		b.mu.Unlock()
		if n == nil || n.isDir {
			b.writeErr(w, http.StatusNotFound, "not found")
			return
		}
		if rng := r.Header.Get("Range"); rng != "" {
			lo, hi, ok := parseRange(rng, int64(len(n.data)))
			if !ok {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", lo, hi-1, len(n.data)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(n.data[lo:hi])
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(n.data)

	case r.Method == http.MethodPut:
		body := make([]byte, r.ContentLength)
		if r.ContentLength > 0 {
			if _, err := io.ReadFull(r.Body, body); err != nil {
				b.writeErr(w, http.StatusBadRequest, "read body")
				return
			}
		}
		expected := r.Header.Get("X-Dat9-Expected-Revision")
		b.mu.Lock()
		n := b.files[p]
		if expected == "0" && n != nil {
			b.mu.Unlock()
			b.writeErr(w, http.StatusConflict, "already exists")
			return
		}
		if expected != "" && expected != "0" {
			want, _ := strconv.ParseInt(expected, 10, 64)
			if n == nil || n.rev != want {
				b.mu.Unlock()
				b.writeErr(w, http.StatusConflict, "revision mismatch")
				return
			}
		}
		if b.forceConflict[p] > 0 {
			b.forceConflict[p]--
			b.mu.Unlock()
			b.writeErr(w, http.StatusConflict, "forced conflict")
			return
		}
		rev := b.nextRev
		b.nextRev++
		if n == nil {
			n = &fakeNode{mode: 0o644}
			b.files[p] = n
		}
		n.data = body
		n.rev = rev
		n.mtime = rev
		b.mu.Unlock()
		b.writeJSON(w, map[string]any{"revision": rev})

	case r.Method == http.MethodDelete:
		b.mu.Lock()
		n := b.files[p]
		delete(b.files, p)
		b.mu.Unlock()
		if n == nil {
			b.writeErr(w, http.StatusNotFound, "not found")
			return
		}
		w.WriteHeader(http.StatusOK)

	case q.Has("create") || q.Has("create_mode"):
		b.mu.Lock()
		if b.files[p] != nil {
			b.mu.Unlock()
			b.writeErr(w, http.StatusConflict, "already exists")
			return
		}
		rev := b.nextRev
		b.nextRev++
		b.files[p] = &fakeNode{mode: 0o644, rev: rev, mtime: rev}
		b.mu.Unlock()
		b.writeJSON(w, map[string]any{"revision": rev})

	case q.Has("mkdir"):
		mode := uint32(0o755)
		if m := q.Get("mode"); m != "" {
			if v, err := strconv.ParseUint(m, 10, 32); err == nil {
				mode = uint32(v)
			}
		}
		b.mu.Lock()
		rev := b.nextRev
		b.nextRev++
		b.files[p] = &fakeNode{isDir: true, mode: mode, rev: rev, mtime: rev}
		b.mu.Unlock()
		w.WriteHeader(http.StatusOK)

	case q.Has("rename"):
		src := r.Header.Get("X-Dat9-Rename-Source")
		b.mu.Lock()
		n := b.files[src]
		if n != nil {
			delete(b.files, src)
			b.files[p] = n
		}
		b.mu.Unlock()
		if n == nil {
			b.writeErr(w, http.StatusNotFound, "source not found")
			return
		}
		w.WriteHeader(http.StatusOK)

	case q.Has("symlink"):
		var body struct {
			Target string `json:"target"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		b.mu.Lock()
		rev := b.nextRev
		b.nextRev++
		b.files[p] = &fakeNode{data: []byte(body.Target), mode: uint32(syscall.S_IFLNK) | 0o777, rev: rev, mtime: rev}
		b.mu.Unlock()
		w.WriteHeader(http.StatusOK)

	case q.Has("hardlink"):
		src := r.Header.Get("X-Dat9-Hardlink-Source")
		b.mu.Lock()
		n := b.files[src]
		if n != nil {
			rev := b.nextRev
			b.nextRev++
			b.files[p] = &fakeNode{data: append([]byte(nil), n.data...), mode: n.mode, rev: rev, mtime: rev}
		}
		b.mu.Unlock()
		if n == nil {
			b.writeErr(w, http.StatusNotFound, "source not found")
			return
		}
		w.WriteHeader(http.StatusOK)

	case q.Has("chmod"):
		var body struct {
			Mode uint32 `json:"mode"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		b.mu.Lock()
		if n := b.files[p]; n != nil {
			n.mode = n.mode&uint32(syscall.S_IFMT) | (body.Mode & 0o777)
		}
		b.mu.Unlock()
		w.WriteHeader(http.StatusOK)

	default:
		b.writeErr(w, http.StatusBadRequest, "unhandled")
	}
}

type fakeEntry struct {
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	IsDir    bool   `json:"isDir"`
	Revision int64  `json:"revision"`
	Mtime    int64  `json:"mtime"`
	Mode     uint32 `json:"mode"`
	HasMode  bool   `json:"hasMode"`
}

func hasName(entries []fakeEntry, name string) bool {
	for i := range entries {
		if entries[i].Name == name {
			return true
		}
	}
	return false
}

func parseRange(rng string, size int64) (int64, int64, bool) {
	if !strings.HasPrefix(rng, "bytes=") {
		return 0, 0, false
	}
	parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
	if len(parts) != 2 {
		return 0, 0, false
	}
	lo, err1 := strconv.ParseInt(parts[0], 10, 64)
	hi, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil || lo < 0 || hi < lo {
		return 0, 0, false
	}
	if lo >= size {
		return 0, 0, false
	}
	if hi >= size {
		hi = size - 1
	}
	return lo, hi + 1, true
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

func newTestCore(t *testing.T, root string) (*Core, *fakeBackend) {
	t.Helper()
	b := newFakeBackend()
	ts := httptest.NewServer(b)
	t.Cleanup(ts.Close)
	c, err := New(client.New(ts.URL, ""), Options{RemoteRoot: root})
	if err != nil {
		t.Fatal(err)
	}
	return c, b
}

func dispatch(t *testing.T, c *Core, op *fs.Op) (fs.Result, error) {
	t.Helper()
	ch, err := fs.NewChain(c)
	if err != nil {
		t.Fatal(err)
	}
	return ch.Dispatch(context.Background(), op)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestStatListRead(t *testing.T) {
	c, b := newTestCore(t, "/")
	b.mu.Lock()
	b.files["/f"] = &fakeNode{data: []byte("hello"), mode: 0o644, rev: 4, mtime: 42}
	b.files["/d"] = &fakeNode{isDir: true, mode: 0o755, rev: 5, mtime: 42}
	b.mu.Unlock()

	res, err := dispatch(t, c, &fs.Op{Kind: fs.OpGetAttr, Path: "/f"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Attr == nil || res.Attr.Size != 5 || res.Attr.Rev != 4 || res.Attr.Mode != 0o644 {
		t.Fatalf("attr = %+v", res.Attr)
	}

	res, err = dispatch(t, c, &fs.Op{Kind: fs.OpGetAttr, Path: "/d"})
	if err != nil || res.Attr == nil || !res.Attr.IsDir() {
		t.Fatalf("dir stat = %+v %v", res.Attr, err)
	}

	if _, err := dispatch(t, c, &fs.Op{Kind: fs.OpGetAttr, Path: "/none"}); !fs.IsNotFound(err) {
		t.Fatalf("missing stat = %v, want not-found", err)
	}

	res, err = dispatch(t, c, &fs.Op{Kind: fs.OpList, Path: "/"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Entries) != 2 {
		t.Fatalf("entries = %+v", res.Entries)
	}

	res, err = dispatch(t, c, &fs.Op{Kind: fs.OpRead, Path: "/f", Offset: 1, Limit: 3})
	if err != nil || string(res.Data) != "ell" {
		t.Fatalf("range read = %q %v", res.Data, err)
	}
	res, err = dispatch(t, c, &fs.Op{Kind: fs.OpRead, Path: "/f"})
	if err != nil || string(res.Data) != "hello" {
		t.Fatalf("whole read = %q %v", res.Data, err)
	}
}

func TestWriteSyncIsDurable(t *testing.T) {
	c, b := newTestCore(t, "/")
	b.mu.Lock()
	b.files["/f"] = &fakeNode{data: []byte("hello"), mode: 0o644, rev: 1}
	b.mu.Unlock()

	// patch in the middle: read-modify-write
	if _, err := dispatch(t, c, &fs.Op{Kind: fs.OpWrite, Path: "/f", Offset: 5, Data: []byte(" world")}); err != nil {
		t.Fatal(err)
	}
	if n := b.node("/f"); n == nil || string(n.data) != "hello world" || n.rev <= 1 {
		t.Fatalf("backend after patch = %+v", n)
	}

	// overwrite at 0 shorter than the file: POSIX keeps the tail
	if _, err := dispatch(t, c, &fs.Op{Kind: fs.OpWrite, Path: "/f", Offset: 0, Data: []byte("new!")}); err != nil {
		t.Fatal(err)
	}
	if n := b.node("/f"); string(n.data) != "new!o world" {
		t.Fatalf("backend after partial overwrite = %q", n.data)
	}

	// overwrite covering the whole file: replaces content outright
	if _, err := dispatch(t, c, &fs.Op{Kind: fs.OpWrite, Path: "/f", Offset: 0, Data: []byte("brand new content")}); err != nil {
		t.Fatal(err)
	}
	if n := b.node("/f"); string(n.data) != "brand new content" {
		t.Fatalf("backend after full overwrite = %q", n.data)
	}

	// write onto a missing path at offset 0 creates it
	if _, err := dispatch(t, c, &fs.Op{Kind: fs.OpWrite, Path: "/made", Offset: 0, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if n := b.node("/made"); n == nil || string(n.data) != "x" {
		t.Fatalf("created path = %+v", n)
	}

	// sparse write onto a missing path: zero-fill the gap
	if _, err := dispatch(t, c, &fs.Op{Kind: fs.OpWrite, Path: "/sparse", Offset: 3, Data: []byte("z")}); err != nil {
		t.Fatal(err)
	}
	if n := b.node("/sparse"); n == nil || len(n.data) != 4 || n.data[3] != 'z' || n.data[0] != 0 {
		t.Fatalf("sparse = %+v", n)
	}
}

func TestWriteSyncConflictRetryAndExhaustion(t *testing.T) {
	c, b := newTestCore(t, "/")
	b.mu.Lock()
	b.files["/f"] = &fakeNode{data: []byte("a"), mode: 0o644, rev: 1}
	b.forceConflict["/f"] = 1 // one transient conflict, then success
	b.mu.Unlock()

	if _, err := dispatch(t, c, &fs.Op{Kind: fs.OpWrite, Path: "/f", Offset: 1, Data: []byte("b")}); err != nil {
		t.Fatalf("retryable conflict failed: %v", err)
	}
	if n := b.node("/f"); string(n.data) != "ab" {
		t.Fatalf("backend = %q", n.data)
	}

	b.mu.Lock()
	b.forceConflict["/f"] = 99 // more conflicts than the retry budget
	b.mu.Unlock()
	_, err := dispatch(t, c, &fs.Op{Kind: fs.OpWrite, Path: "/f", Offset: 0, Data: []byte("c")})
	if err == nil || fs.StatusOf(err) != gofuse.EAGAIN {
		t.Fatalf("exhausted conflicts = %v, want EAGAIN", err)
	}
}

// TestListKeepsPrivilegeBits locks the readdir attr mask: setuid/sgid/sticky
// survive the listing projection (v1 listed 0o7777; a 0o777 mask made the
// kernel cache post-chmod modes without their privilege bits).
func TestListKeepsPrivilegeBits(t *testing.T) {
	c, b := newTestCore(t, "/")
	b.mu.Lock()
	b.files["/f"] = &fakeNode{data: []byte("x"), mode: 0o4755, rev: 1, mtime: 42}
	b.mu.Unlock()

	res, err := dispatch(t, c, &fs.Op{Kind: fs.OpList, Path: "/"})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range res.Entries {
		if e.Name == "f" {
			found = true
			if e.Attr.Mode&0o7777 != 0o4755 {
				t.Fatalf("listed mode = %o, want 4755", e.Attr.Mode&0o7777)
			}
		}
	}
	if !found {
		t.Fatalf("f missing from listing: %+v", res.Entries)
	}
}

// The kept-prefix truncate: a shrink downloads only min(newSize, oldSize)
// bytes and a truncate-to-zero downloads nothing.
func TestSetAttrTruncateReadsOnlyPrefix(t *testing.T) {
	b := testbackend.NewBackend()
	big := make([]byte, 1<<20)
	for i := range big {
		big[i] = byte('a' + i%26)
	}
	b.Seed("/f", big)
	ts := httptest.NewServer(b)
	defer ts.Close()
	c, err := New(client.New(ts.URL, ""), Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Shrink to 10 bytes: exactly one ranged GET of the 10-byte prefix.
	if _, err := c.Do(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Size: 10, Mtime: time.Unix(1, 0)}, nil); err != nil {
		t.Fatal(err)
	}
	if n, ok := b.Node("/f"); !ok || int64(len(n.Data)) != 10 || string(n.Data[:10]) != string(big[:10]) {
		t.Fatalf("shrunk node = %d bytes", len(n.Data))
	}

	// Truncate to zero: no GET at all.
	before := b.Requests()["GET /v1/fs/f"]
	if _, err := c.Do(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/f", Size: 0}, nil); err != nil {
		t.Fatal(err)
	}
	if after := b.Requests()["GET /v1/fs/f"]; after != before {
		t.Fatalf("truncate-to-zero issued %d GET(s), want 0", after-before)
	}
	if n, _ := b.Node("/f"); len(n.Data) != 0 {
		t.Fatalf("size after zero = %d", len(n.Data))
	}

	// Grow zero-extends from the prefix only.
	b.Seed("/g", []byte("hello"))
	if _, err := c.Do(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/g", Size: 12}, nil); err != nil {
		t.Fatal(err)
	}
	n, _ := b.Node("/g")
	if string(n.Data[:5]) != "hello" || !allZero(n.Data[5:]) || int64(len(n.Data)) != 12 {
		t.Fatalf("grown node = %q", n.Data)
	}
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func TestSetAttrTruncateExtentFileUsesPatch(t *testing.T) {
	var mu sync.Mutex
	rev := int64(2)
	size := int64(12 << 20)
	resID := "res-ext"
	classicWriteAttempted := false
	patchSizes := []int64{}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/status", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","inline_threshold":50000,"storage_capabilities":{"completion_identity_v1":true}}`))
	})
	mux.HandleFunc("/v1/fs/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("X-Dat9-IsDir", "false")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.Header().Set("X-Dat9-Revision", fmt.Sprint(rev))
			w.Header().Set("X-Dat9-Resource-ID", resID)
			w.Header().Set("X-Dat9-Mode", "420")
			w.Header().Set("Content-Length", fmt.Sprint(size))
			w.WriteHeader(http.StatusOK)
		case http.MethodPatch:
			var body struct {
				NewSize int64 `json:"new_size"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			patchSizes = append(patchSizes, body.NewSize)
			size = body.NewSize
			rev++
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"upload_id": "up1", "new_size": body.NewSize})
		case http.MethodPut:
			classicWriteAttempted = true
			http.Error(w, `{"error":"content layout mismatch"}`, http.StatusInternalServerError)
		default:
			http.Error(w, "unexpected", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/v2/uploads/initiate", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		classicWriteAttempted = true
		mu.Unlock()
		http.Error(w, `{"error":"content layout mismatch"}`, http.StatusInternalServerError)
	})
	mux.HandleFunc("/v2/uploads/up1/complete", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		curRev := rev
		curRes := resID
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "completed", "revision": curRev, "resource_id": curRes})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	c, err := New(client.New(srv.URL, ""), Options{RemoteRoot: "/"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	for _, target := range []int64{5 << 20, 9 << 20, 4096, 0} {
		res, err := c.Do(ctx, &fs.Op{Kind: fs.OpSetAttr, Path: "/ext.bin", Size: target}, nil)
		if err != nil {
			t.Fatalf("OpSetAttr(size=%d): %v", target, err)
		}
		if res.Attr == nil || res.Attr.Size != target {
			t.Fatalf("OpSetAttr(size=%d) attr=%+v", target, res.Attr)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if classicWriteAttempted {
		t.Fatal("classic PUT or multipart initiate attempted against extent-layout file")
	}
	if len(patchSizes) != 4 || patchSizes[0] != 5<<20 || patchSizes[3] != 0 {
		t.Fatalf("patchSizes = %v, want [5MiB 9MiB 4096 0]", patchSizes)
	}
}

func TestRootGetAttrFallsBackToListWhenStatForbidden(t *testing.T) {
	const testLayerID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz"
	for _, inLayerView := range []bool{false, true} {
		for _, allowList := range []bool{true, false} {
			mux := http.NewServeMux()
			mux.HandleFunc("/v1/status", func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "active"})
			})
			var seenListLimit string
			var listCalls int
			handler := func(w http.ResponseWriter, r *http.Request) {
				isMainFS := r.URL.Path == "/v1/fs" || r.URL.Path == "/v1/fs/"
				isViewFS := r.URL.Path == "/v1/views/"+testLayerID+"/v1/fs" || r.URL.Path == "/v1/views/"+testLayerID+"/v1/fs/"
				if r.Method == http.MethodGet && (isMainFS || isViewFS) && r.URL.Query().Has("list") {
					listCalls++
					// Main /v1/fs?list=1 scoped tokens forbid extra query keys (only "list"),
					// whereas Layer view /v1/views/{id}/v1/fs?list=1&limit=1 accepts limit & cursor.
					if isMainFS && len(r.URL.Query()) != 1 {
						http.Error(w, `{"error":"unexpected query key on main list"}`, http.StatusForbidden)
						return
					}
					seenListLimit = r.URL.Query().Get("limit")
					if allowList {
						_ = json.NewEncoder(w).Encode(map[string]any{
							"entries":     []map[string]any{{"name": "child", "is_dir": true}},
							"next_cursor": "must-not-follow",
						})
						return
					}
				}
				http.Error(w, `{"error":"fs access denied"}`, http.StatusForbidden)
			}
			mux.HandleFunc("/v1/fs", handler)
			mux.HandleFunc("/v1/fs/", handler)
			mux.HandleFunc("/v1/views/", handler)
			srv := httptest.NewServer(mux)
			cl := client.New(srv.URL, "")
			if inLayerView {
				var verr error
				cl, verr = cl.WithView(client.ViewBinding{LayerID: testLayerID, Fence: 0})
				if verr != nil {
					srv.Close()
					t.Fatal(verr)
				}
			}
			c, err := New(cl, Options{RemoteRoot: "/"})
			if err != nil {
				srv.Close()
				t.Fatal(err)
			}
			res, err := c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/"}, nil)
			wantLimit := ""
			if inLayerView {
				wantLimit = "1"
			}
			if seenListLimit != wantLimit || listCalls != 1 {
				srv.Close()
				t.Fatalf("inLayerView=%v root GetAttr fallback limit=%q calls=%d, want limit=%q calls=1", inLayerView, seenListLimit, listCalls, wantLimit)
			}
			if allowList {
				if err != nil || res.Attr == nil || !res.Attr.IsDir() || res.Attr.Mode != 0o755 {
					srv.Close()
					t.Fatalf("inLayerView=%v allowList=true root GetAttr = (%+v, %v), want dir 0755", inLayerView, res.Attr, err)
				}
			} else if se, ok := err.(*fs.StatusError); !ok || se.Status != gofuse.EACCES {
				srv.Close()
				t.Fatalf("inLayerView=%v allowList=false root GetAttr err = %v, want EACCES", inLayerView, err)
			}
			if _, childErr := c.Do(context.Background(), &fs.Op{Kind: fs.OpGetAttr, Path: "/secret"}, nil); childErr == nil {
				srv.Close()
				t.Fatalf("non-root GetAttr err = nil, want EACCES")
			}
			srv.Close()
		}
	}
}

func TestCreateModeConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         uint32
		query, reply string
		wantSetattrs int
	}{
		{"native", 0o600, "create_mode=1&mode=384", `{"revision":1,"resource_id":"id-1","mode":384}`, 0},
		{"zero", 0, "create_mode=1&mode=0", `{"revision":1,"resource_id":"id-1","mode":0}`, 0},
		{"default", 0o644, "create=1", `{"revision":1,"resource_id":"id-1"}`, 0},
		{"unconfirmed-inode", 0o4755, "create_mode=1&mode=493", `{"revision":1,"resource_id":"id-1"}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var setattrs, creates int
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/status":
					_, _ = io.WriteString(w, `{"storage_capabilities":{"create_mode_v1":true,"completion_identity_v1":true}}`)
				case r.URL.RawQuery == tc.query:
					creates++
					_, _ = io.WriteString(w, tc.reply)
				case r.Method == http.MethodPost && r.URL.Path == "/v2/meta/setattr":
					setattrs++
					var req client.V2MetaSetAttrRequest
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.NodeID != "id-1" ||
						req.ExpectedRevision != 1 || req.Mode == nil || *req.Mode != tc.mode&0o777 {
						t.Errorf("setattr = %+v, err = %v", req, err)
					}
					_, _ = io.WriteString(w, `{"attr":{"node_id":"id-1","revision":1}}`)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					http.Error(w, "unexpected", 400)
				}
			}))
			t.Cleanup(ts.Close)
			c, err := New(client.New(ts.URL, ""), Options{})
			if err != nil {
				t.Fatal(err)
			}
			res, err := dispatch(t, c, &fs.Op{Kind: fs.OpCreate, Path: "/tmp", Kernel: &gofuse.CreateIn{},
				Flags: syscall.O_CREAT | syscall.O_EXCL | syscall.O_RDWR, Mode: tc.mode, HasMode: true})
			if err != nil || res.Attr == nil || res.Attr.Mode != tc.mode || creates != 1 || setattrs != tc.wantSetattrs {
				t.Fatalf("create = %+v err=%v, creates=%d setattrs=%d", res.Attr, err, creates, setattrs)
			}
		})
	}
}

func TestCreateModeFallbackPreservesInodeAndRollsBackDenied(t *testing.T) {
	for _, kind := range []fs.OpKind{fs.OpCreate, fs.OpMknod} {
		for _, tc := range []struct {
			name       string
			wantStatus gofuse.Status
		}{
			{"replaced-before-setattr", gofuse.Status(syscall.ESTALE)},
			{"modified-before-setattr", gofuse.EIO},
			{"setattr-denied-rollback", gofuse.EACCES},
		} {
			t.Run(fmt.Sprintf("%v/%s", kind, tc.name), func(t *testing.T) {
				b := testbackend.NewBackend()
				var chmodCalls, setattrs, matchRevDeletes int
				var createdID string
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.URL.Query().Has("chmod"):
						chmodCalls++
						t.Errorf("unexpected pathname chmod: %s", r.URL)
						w.WriteHeader(http.StatusInternalServerError)
						return
					case r.Method == http.MethodDelete:
						if r.URL.Query().Get("kind") != "file-if-match-revision" {
							// Match real server contract: kind=file ignores preconditions.
							t.Errorf("rollback used unsafe delete selector: %s", r.URL)
							b.Remove("/file")
							w.WriteHeader(http.StatusOK)
							return
						}
						matchRevDeletes++
					case r.URL.Query().Has("create") || r.URL.Query().Has("create_mode"):
						// Advertise create_mode_v1, yet omit mode echo to force inode fallback.
						b.Seed("/file", nil)
						createdID = b.ObjectID("/file")
						_ = json.NewEncoder(w).Encode(map[string]any{"revision": 1, "resource_id": createdID})
						switch tc.name {
						case "replaced-before-setattr":
							// Remove and replace /file with a new 0644 inode before setattr arrives.
							b.Remove("/file")
							b.Seed("/file", []byte("foreign"))
							b.SetNodeMode("/file", 0o644)
						case "modified-before-setattr":
							// Mutate the same inode in place (rev 1 -> 2) before setattr arrives.
							putReq, _ := http.NewRequest(http.MethodPut, "/v1/fs/file", strings.NewReader("modified"))
							putW := httptest.NewRecorder()
							b.ServeHTTP(putW, putReq)
						}
						return
					case r.Method == http.MethodPost && r.URL.Path == "/v2/meta/setattr":
						setattrs++
						if tc.name == "setattr-denied-rollback" {
							w.WriteHeader(http.StatusForbidden)
							_, _ = io.WriteString(w, `{"code":"ACCESS_DENIED","errno":13,"message":"denied"}`)
							return
						}
					}
					b.ServeHTTP(w, r)
				}))
				t.Cleanup(ts.Close)
				c, err := New(client.New(ts.URL, ""), Options{RemoteRoot: "/"})
				if err != nil {
					t.Fatal(err)
				}
				op := &fs.Op{Kind: kind, Path: "/file", Mode: 0o600, HasMode: true}
				if kind == fs.OpCreate {
					op.Kernel = &gofuse.CreateIn{}
					op.Flags = syscall.O_CREAT | syscall.O_EXCL | syscall.O_RDWR
				}
				_, err = dispatch(t, c, op)
				if fs.StatusOf(err) != tc.wantStatus || chmodCalls != 0 || setattrs != 1 || matchRevDeletes != 1 {
					t.Fatalf("err=%v (status=%v want %v), chmods=%d setattrs=%d matchRevDeletes=%d", err, fs.StatusOf(err), tc.wantStatus, chmodCalls, setattrs, matchRevDeletes)
				}
				n, exists := b.Node("/file")
				switch tc.name {
				case "replaced-before-setattr":
					if !exists || n.ResourceID == createdID || n.Mode != 0o644 || string(n.Data) != "foreign" {
						t.Fatalf("replacement mutated or deleted: exists=%t node=%+v createdID=%q", exists, n, createdID)
					}
				case "modified-before-setattr":
					if !exists || n.ResourceID != createdID || n.Rev <= 1 || string(n.Data) != "modified" {
						t.Fatalf("in-place modified original lost: exists=%t node=%+v createdID=%q", exists, n, createdID)
					}
				default:
					if exists {
						t.Fatalf("denied create left default-mode placeholder behind: %+v", n)
					}
				}
			})
		}
	}
}

func TestCreateModeLegacyMainRoot(t *testing.T) {
	for _, tc := range []struct {
		name           string
		mode           uint32
		hasMode, owner bool
		wantStatus     gofuse.Status
	}{
		{"scoped-default", 0o644, true, false, gofuse.OK},
		{"scoped-synthesized", 0, false, false, gofuse.OK},
		{"scoped-local-setuid", 0o4644, true, false, gofuse.OK},
		{"scoped-private", 0o600, true, false, gofuse.Status(syscall.EOPNOTSUPP)},
		{"scoped-zero", 0, true, false, gofuse.Status(syscall.EOPNOTSUPP)},
		{"owner-private", 0o600, true, true, gofuse.Status(syscall.EOPNOTSUPP)},
		{"owner-zero", 0, true, true, gofuse.Status(syscall.EOPNOTSUPP)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testbackend.NewBackend()
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/status" {
					if r.Header.Get("Authorization") == "Bearer scoped" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					_, _ = io.WriteString(w, `{"status":"ok","storage_capabilities":{"completion_identity_v1":true}}`)
					return
				}
				if r.URL.Query().Has("create") {
					// Old servers reject or ignore mode; non-default creates must not reach POST.
					if r.URL.Query().Has("mode") {
						t.Errorf("legacy create received mode: %s", r.URL.RawQuery)
					}
					r.URL.RawQuery = "create=1"
				}
				b.ServeHTTP(w, r)
			}))
			t.Cleanup(ts.Close)
			cl := client.NewWithToken(ts.URL, "scoped")
			if tc.owner {
				cl = client.New(ts.URL, "owner")
			}
			c, err := New(cl, Options{RemoteRoot: "/"})
			if err != nil {
				t.Fatal(err)
			}
			res, err := dispatch(t, c, &fs.Op{Kind: fs.OpCreate, Path: "/file", Kernel: &gofuse.CreateIn{},
				Flags: syscall.O_CREAT | syscall.O_RDWR, Mode: tc.mode, HasMode: tc.hasMode})
			if fs.StatusOf(err) != tc.wantStatus {
				t.Fatalf("create err=%v, want status %v", err, tc.wantStatus)
			}
			n, exists := b.Node("/file")
			posts := b.Requests()["POST /v1/fs/file"]
			if tc.wantStatus != gofuse.OK {
				if exists || posts != 0 {
					t.Fatalf("refused create reached legacy handler: exists=%t posts=%d", exists, posts)
				}
			} else if !exists || n.Mode != 0o644 || posts != 1 || res.Attr == nil || res.Attr.Mode&0o777 != 0o644 {
				t.Fatalf("create attr=%+v node=%+v posts=%d, want 0644 and 1 post", res.Attr, n, posts)
			}
		})
	}
}

func TestCreateModeRollbackWriteOnlyLeavesNoFile(t *testing.T) {
	for _, kind := range []fs.OpKind{fs.OpCreate, fs.OpMknod} {
		for _, tc := range []struct {
			name         string
			rejectStatus int
			wantStatus   gofuse.Status
		}{
			{"older-owner-400", http.StatusBadRequest, gofuse.Status(syscall.EOPNOTSUPP)},
			{"older-scoped-403", http.StatusForbidden, gofuse.EACCES},
		} {
			t.Run(fmt.Sprintf("%v/%s", kind, tc.name), func(t *testing.T) {
				b := testbackend.NewBackend()
				var rolledBack bool
				var setattrs, deletes int
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.URL.Path == "/v1/status":
						// Warm before rollback: caches create_mode_v1: true.
						_, _ = io.WriteString(w, `{"status":"ok","storage_capabilities":{"create_mode_v1":true,"completion_identity_v1":true}}`)
						return
					case rolledBack && r.Method == http.MethodPost && r.URL.Query().Has("create_mode"):
						http.Error(w, `{"error":"unknown POST action"}`, tc.rejectStatus)
						return
					case r.Method == http.MethodPost && r.URL.Path == "/v2/meta/setattr":
						setattrs++
						w.WriteHeader(http.StatusForbidden)
						_, _ = io.WriteString(w, `{"code":"ACCESS_DENIED","errno":13,"message":"denied"}`)
						return
					case r.Method == http.MethodDelete:
						deletes++
						http.Error(w, `{"error":"delete denied"}`, http.StatusForbidden)
						return
					}
					b.ServeHTTP(w, r)
				}))
				t.Cleanup(ts.Close)
				cl := client.NewWithToken(ts.URL, "write-only")
				if err := cl.CheckCreateModeSupport(t.Context()); err != nil {
					t.Fatalf("warm status: %v", err)
				}
				rolledBack = true
				c, err := New(cl, Options{RemoteRoot: "/"})
				if err != nil {
					t.Fatal(err)
				}
				for _, mode := range []uint32{0o600, 0} {
					op := &fs.Op{Kind: kind, Path: fmt.Sprintf("/secret-%04o", mode), Mode: mode, HasMode: true}
					if kind == fs.OpCreate {
						op.Kernel = &gofuse.CreateIn{}
						op.Flags = syscall.O_CREAT | syscall.O_EXCL | syscall.O_RDWR
					}
					_, err = dispatch(t, c, op)
					if fs.StatusOf(err) != tc.wantStatus {
						t.Fatalf("mode %04o err=%v (status=%v want %v)", mode, err, fs.StatusOf(err), tc.wantStatus)
					}
					if _, exists := b.Node(op.Path); exists {
						t.Fatalf("rolled-back write-only create left file %s", op.Path)
					}
				}
				if setattrs != 0 || deletes != 0 {
					t.Fatalf("unexpected setattrs=%d deletes=%d", setattrs, deletes)
				}
			})
		}
	}
}
