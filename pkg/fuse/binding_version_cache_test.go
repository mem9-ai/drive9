//go:build linux

package fuse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedVersionCacheLongCodingAgentWalk(t *testing.T) {
	const (
		binding       = "/deps/go"
		dir           = binding + "/src/runtime"
		bindURL       = "/v1/layer-bindings" + binding
		listURL       = "/v1/fs" + dir
		batchURL      = "/v1/fs:batch-read-small"
		credential    = "consumer-key"
		layer         = "layer_01arz3ndektsv4rrffq69g5fav"
		fileCount     = 781
		pageSize      = 128
		batchSize     = 32
		blockSize     = 256 << 10
		tailSize      = 24 << 10
		checkpoint    = 4
		large         = fileCount - 1
		missing       = "missing.go"
		revision      = 5
		contextHeader = "X-Drive9-Read-Context"
		readContext   = "selected-runtime-version"
		oldTTL        = 10 * time.Second
	)
	rows := make([]client.FileInfo, fileCount)
	paths := make([]string, fileCount)
	payloads := make([]string, fileCount)
	for i := range rows {
		name := fmt.Sprintf("runtime_%03d.go", i)
		data := fmt.Sprintf("package runtime\nconst local%03d = %d\n", i, i)
		if i == large {
			data = strings.Repeat("a", blockSize) + strings.Repeat("b", blockSize) + strings.Repeat("c", tailSize)
		}
		rows[i] = client.FileInfo{
			Name: name, Size: int64(len(data)), Mode: 0o444, HasMode: true, Mtime: 123,
			ResourceID: fmt.Sprintf("bound_%064x", i+1), Revision: revision, Nlink: 1,
		}
		paths[i], payloads[i] = dir+"/"+name, data
	}
	type wireRequest struct {
		method, path, token, byteRange string
	}
	var mu sync.Mutex
	var wire []wireRequest
	var batchPaths [][]string
	laterPage, releaseLaterPage := make(chan struct{}), make(chan struct{})
	noteLaterPage := sync.OnceFunc(func() { close(laterPage) })
	continueWalk := sync.OnceFunc(func() { close(releaseLaterPage) })
	defer continueWalk()
	ancestors := []string{"/deps", binding, binding + "/src", dir}
	largeURL := "/v1/fs" + paths[large]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		wire = append(wire, wireRequest{r.Method, r.URL.Path, r.Header.Get(contextHeader), r.Header.Get("Range")})
		mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+credential {
			t.Errorf("wrong consumer credential for %s %s", r.Method, r.URL)
			http.Error(w, "wrong credential", http.StatusUnauthorized)
			return
		}
		writeJSON := func(value any) {
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(value); err != nil && r.Context().Err() == nil {
				t.Errorf("encode %s: %v", r.URL, err)
			}
		}
		p := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			writeJSON(map[string]any{"tenant_id": "consumer-C", "inline_threshold": 50_000})
		case r.Method == http.MethodHead && slices.Contains(ancestors, p):
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365")
			if p != "/deps" {
				w.Header().Set("X-Dat9-Resource-ID", fmt.Sprintf("bound_%064x", fileCount+slices.Index(ancestors, p)))
			}
		case r.Method == http.MethodGet && r.URL.Path == bindURL:
			if r.Header.Get("Cache-Control") != "no-cache" {
				t.Error("binding confirmation did not request fresh data")
			}
			w.Header().Set("ETag", strconv.Quote("runtime-version-etag"))
			writeJSON(client.LayerBinding{Path: binding, LayerID: layer})
		case r.Method == http.MethodGet && r.URL.Path == listURL:
			query := r.URL.Query()
			page := 0
			var err error
			if after := query.Get("after"); after != "" {
				page, err = strconv.Atoi(strings.TrimPrefix(after, "opaque-runtime:"))
			}
			if err != nil || page < 0 || page*pageSize >= fileCount || query.Get("list") != "1" ||
				query.Get("limit") != "128" || r.Header.Get("Cache-Control") != "no-cache" {
				t.Errorf("unexpected directory page %s", r.URL)
				http.Error(w, "unbounded or invalid list", http.StatusBadRequest)
				return
			}
			if page < checkpoint {
				// Each page stays within its budget, but the first four exceed the old walk deadline.
				select {
				case <-time.After(1350 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
			if page == checkpoint {
				noteLaterPage()
				select {
				case <-releaseLaterPage:
				case <-r.Context().Done():
					return
				}
			}
			end := min(fileCount, (page+1)*pageSize)
			result := map[string]any{"entries": rows[page*pageSize : end]}
			if end < fileCount {
				result["next"] = fmt.Sprintf("opaque-runtime:%d", page+1)
			}
			writeJSON(result)
		case r.Method == http.MethodPost && r.URL.Path == batchURL:
			var request struct {
				Paths    []string `json:"paths"`
				MaxBytes int64    `json:"max_bytes"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode batch: %v", err)
				http.Error(w, "bad batch", http.StatusBadRequest)
				return
			}
			mu.Lock()
			batchPaths = append(batchPaths, request.Paths)
			mu.Unlock()
			var largest int64
			items := make([]client.BatchReadSmallResult, 0, len(request.Paths))
			for _, path := range request.Paths {
				i := slices.Index(paths, path)
				if i < 0 || i == large {
					t.Errorf("unexpected batch path %q", path)
					http.Error(w, "wrong batch path", http.StatusBadRequest)
					return
				}
				largest = max(largest, rows[i].Size)
				items = append(items, client.BatchReadSmallResult{Path: path, Status: http.StatusOK, Size: rows[i].Size, Revision: revision, Data: []byte(payloads[i])})
			}
			if len(items) == 0 || len(items) > batchSize || request.MaxBytes != largest {
				t.Errorf("batch has %d paths and max_bytes %d, largest file %d", len(items), request.MaxBytes, largest)
			}
			writeJSON(map[string]any{"results": items})
		case r.Method == http.MethodGet && r.URL.Path == largeURL:
			id := rows[large].ResourceID
			tag := strconv.Quote(id)
			w.Header().Set("X-Dat9-Resource-ID", id)
			w.Header().Set("X-Dat9-Revision", strconv.Itoa(revision))
			w.Header().Set("ETag", tag)
			w.Header().Set(contextHeader, readContext)
			switch token := r.Header.Get(contextHeader); token {
			case "new":
				if got := r.Header.Get("Range"); got != fmt.Sprintf("bytes=0-%d", blockSize-1) {
					t.Errorf("large file selection range = %q", got)
				}
			case readContext:
				if got := r.Header.Get("If-Match"); got != tag {
					t.Errorf("large file pinned read If-Match = %q, want %q", got, tag)
				}
			default:
				t.Errorf("unexpected large file context %q", token)
			}
			http.ServeContent(w, r, rows[large].Name, time.Time{}, strings.NewReader(payloads[large]))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv(stagingPublishedSmallBindingEnv, binding)
	localRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(localRoot, "overlay", strings.TrimPrefix(dir, "/"), ".venv"), 0o755); err != nil {
		t.Fatal(err)
	}
	rt, err := buildViewRuntime(MountConfig{
		credentialScope: publishedScopeOwner,
		MountPoint:      t.TempDir(), CacheDir: t.TempDir(), LocalRoot: localRoot, Server: server.URL,
		Profile: "coding-agent", Extensions: []string{"core", "cache", "localize"}, SyncMode: "strict",
		DirTTL: oldTTL, ReadCacheTTL: oldTTL, ReadCacheMaxFileBytes: blockSize,
		CacheSize: 1 << 20, PrefetchMaxFiles: batchSize, PrefetchMaxFileBytes: 50_000, PrefetchMaxBytes: 1 << 20,
		ReadConcurrency: 4,
	}, client.New(server.URL, credential), "/", "version-cache-runtime-test", mountstate.SwitchBinding{}, nil,
		membudget.New(32<<20, membudget.ModeEnforce, nil), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	f := rt.fs
	f.Init2(t.Context())
	if err := f.StartErr(); err != nil {
		t.Fatal(err)
	}
	if f.publishedBatch == nil || !f.publishedBatch.overlay {
		t.Fatal("coding-agent runtime has no published overlay cache")
	}
	f.publishedBatch.coldLookup = false // Exercise the legacy paginated LIST path.
	f.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: time.Now}
	callbacks := &viewRequestFS{inner: f}
	header := func(ino uint64) gofuse.InHeader {
		return gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}}
	}
	lookup := func(ino uint64, name string) (gofuse.EntryOut, gofuse.Status) {
		var out gofuse.EntryOut
		h := header(ino)
		st := callbacks.Lookup(nil, &h, name, &out)
		return out, st
	}
	ino := uint64(gofuse.FUSE_ROOT_ID)
	for _, name := range []string{"deps", "go", "src", "runtime"} {
		entry, st := lookup(ino, name)
		if st != gofuse.OK || entry.NodeId == 0 {
			t.Fatalf("lookup directory %q: %v", name, st)
		}
		ino = entry.NodeId
	}
	read := func(i int) error {
		entry, st := lookup(ino, rows[i].Name)
		if st != gofuse.OK || entry.NodeId == 0 {
			return fmt.Errorf("LOOKUP %q = %v", rows[i].Name, st)
		}
		h := header(entry.NodeId)
		var attr gofuse.AttrOut
		if st := callbacks.GetAttr(nil, &gofuse.GetAttrIn{InHeader: h}, &attr); st != gofuse.OK ||
			entry.Size != uint64(rows[i].Size) || attr.Size != entry.Size || attr.Mode&0o777 != 0o444 {
			return fmt.Errorf("GETATTR %q = %v, size %d, mode %#o", rows[i].Name, st, attr.Size, attr.Mode)
		}
		var opened gofuse.OpenOut
		if st := callbacks.Open(nil, &gofuse.OpenIn{InHeader: h, Flags: syscall.O_RDONLY}, &opened); st != gofuse.OK || opened.Fh == 0 {
			return fmt.Errorf("OPEN %q = %v, handle %d", rows[i].Name, st, opened.Fh)
		}
		defer callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: opened.Fh})
		buf := make([]byte, len(payloads[i]))
		result, st := callbacks.Read(nil, &gofuse.ReadIn{InHeader: h, Fh: opened.Fh, Size: uint32(len(buf))}, buf)
		if st != gofuse.OK {
			return fmt.Errorf("READ %q = %v", rows[i].Name, st)
		}
		defer result.Done()
		data, st := result.Bytes(buf)
		if st != gofuse.OK || string(data) != payloads[i] {
			return fmt.Errorf("READ %q returned %d bytes with %v, want complete contents", rows[i].Name, len(data), st)
		}
		return nil
	}
	readOK := func(i int) {
		t.Helper()
		if err := read(i); err != nil {
			t.Fatal(err)
		}
	}

	type dirResult struct {
		out gofuse.OpenOut
		st  gofuse.Status
	}
	dirHeader := header(ino)
	openDir := func() dirResult {
		var result dirResult
		result.st = callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: dirHeader}, &result.out)
		return result
	}
	checkDir := func(result dirResult) {
		t.Helper()
		if result.st != gofuse.OK || result.out.Fh == 0 {
			t.Fatalf("OPENDIR = %v, handle %d", result.st, result.out.Fh)
		}
		defer callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: dirHeader, Fh: result.out.Fh})
		buf := make([]byte, 128<<10)
		if st := callbacks.ReadDir(nil, &gofuse.ReadIn{InHeader: dirHeader, Fh: result.out.Fh}, gofuse.NewDirEntryList(buf, 0)); st != gofuse.OK {
			t.Fatalf("READDIR = %v", st)
		}
		want := []string{".", "..", ".venv"}
		for _, row := range rows {
			want = append(want, row.Name)
		}
		got := parseDirentNames(buf)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("READDIR returned %d names, want the entire %d-name merged directory", len(got), len(want))
		}
	}
	snapshot := func() ([]wireRequest, [][]string) {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(wire), slices.Clone(batchPaths)
	}

	started := time.Now()
	dirDone := make(chan dirResult, 1)
	go func() { dirDone <- openDir() }()
	select {
	case <-laterPage:
	case result := <-dirDone:
		t.Fatalf("OPENDIR ended before requesting page five: %v", result.st)
	case <-time.After(10 * time.Second):
		t.Fatal("published walk did not reach page five")
	}
	requests, _ := snapshot()
	bindingGets := 0
	for _, request := range requests {
		if request.method == http.MethodGet && request.path == bindURL {
			bindingGets++
		}
	}
	if bindingGets != 2 {
		t.Fatalf("binding confirmations before page five = %d, want the initial read and checkpoint", bindingGets)
	}
	frontDone := make(chan error, 1)
	go func() { frontDone <- read(0) }()
	select {
	case err := <-frontDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("confirmed prefix did not open while page five was held")
	}
	_, batches := snapshot()
	if len(batches) != 1 || !slices.Equal(batches[0], paths[:batchSize]) {
		t.Fatalf("early prefix batches = %v, want the first %d files", batches, batchSize)
	}
	continueWalk()
	select {
	case result := <-dirDone:
		checkDir(result)
	case <-time.After(8 * time.Second):
		t.Fatal("published listing did not finish after resuming page five")
	}
	if elapsed := time.Since(started); elapsed <= 5*time.Second {
		t.Fatalf("published walk finished in %v; fixture must exceed the old five-second limit", elapsed)
	}

	// An inode still held by the kernel can receive pathname GETATTR.
	missingIno := f.inodes.Lookup(dir+"/"+missing, false, 0, time.Time{})
	checkMissing := func() {
		t.Helper()
		before, _ := snapshot()
		for range 3 {
			if entry, st := lookup(ino, missing); st != gofuse.ENOENT || entry.EntryTimeout() != 0 {
				t.Fatalf("missing LOOKUP = %v (kernel TTL %v), want ENOENT without a kernel negative entry", st, entry.EntryTimeout())
			}
			in := gofuse.GetAttrIn{InHeader: header(missingIno)}
			if st := callbacks.GetAttr(nil, &in, &gofuse.AttrOut{}); st != gofuse.ENOENT {
				t.Fatalf("missing GETATTR = %v, want ENOENT", st)
			}
		}
		if after, _ := snapshot(); !slices.Equal(after, before) {
			t.Fatalf("versioned miss used HTTP: %v", after[len(before):])
		}
	}
	checkMissing()

	lastChunk := (large / batchSize) * batchSize
	readOK(lastChunk)
	readOK(large)
	requests, batches = snapshot()
	if len(batches) != 2 || !slices.Equal(batches[1], paths[lastChunk:large]) {
		t.Fatalf("back-of-directory batches = %v, want only the final small-file chunk", batches)
	}
	largeRequests := slices.DeleteFunc(slices.Clone(requests), func(request wireRequest) bool {
		return request.path != largeURL
	})
	wantLarge := []wireRequest{{http.MethodGet, largeURL, "new", fmt.Sprintf("bytes=0-%d", blockSize-1)}}
	for start := int64(blockSize); start < rows[large].Size; start += blockSize {
		end := min(start+blockSize, rows[large].Size) - 1
		wantLarge = append(wantLarge, wireRequest{
			http.MethodGet, largeURL, readContext, fmt.Sprintf("bytes=%d-%d", start, end),
		})
	}
	if !slices.Equal(largeRequests, wantLarge) {
		t.Fatalf("large file requests = %+v, want the first block at OPEN and two pinned blocks %+v", largeRequests, wantLarge)
	}

	time.Sleep(oldTTL + time.Second)
	checkMissing()
	checkDir(openDir())
	readOK(0)
	readOK(lastChunk)
	readOK(large)
	if got, _ := snapshot(); !slices.Equal(got, requests) {
		t.Fatalf("reopening cached directory and files after the old TTL used HTTP: got %d requests, want %d", len(got), len(requests))
	}

	for i := range large {
		readOK(i)
	}
	got, batches := snapshot()
	wantBatches := (large + batchSize - 1) / batchSize
	fetched := slices.Concat(batches...)
	slices.Sort(fetched)
	if len(batches) != wantBatches || !slices.Equal(fetched, paths[:large]) {
		t.Fatalf("batches = %d, paths = %d, want %d batches covering all %d small files exactly once",
			len(batches), len(fetched), wantBatches, large)
	}
	for _, request := range got {
		if request.path != largeURL && strings.HasPrefix(request.path, listURL+"/") &&
			(request.method == http.MethodHead || request.method == http.MethodGet) {
			t.Errorf("small file used individual HTTP: %+v", request)
		}
	}
	want := slices.Clone(requests)
	for i := 2; i < wantBatches; i++ {
		want = append(want, wireRequest{method: http.MethodPost, path: batchURL}, wireRequest{method: http.MethodGet, path: bindURL})
	}
	if !slices.Equal(got, want) {
		t.Fatalf("full read used %d requests, want %d with only POST and binding GET after the old TTL", len(got), len(want))
	}
	for i := range fileCount {
		readOK(i)
	}
	if again, _ := snapshot(); !slices.Equal(again, got) {
		t.Fatalf("reopening all files used HTTP: got %d requests, want %d", len(again), len(got))
	}
}
