//go:build linux

package fuse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	"github.com/mem9-ai/drive9/pkg/extensions/core"
	"github.com/mem9-ai/drive9/pkg/fs"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

func TestPublishedPagedRuntime417Files(t *testing.T) {
	t.Run("complete", func(t *testing.T) { testPublishedPagedRuntime417Files(t, false) })
	t.Run("confirmed prefix after page failure", func(t *testing.T) { testPublishedPagedRuntime417Files(t, true) })
}

func testPublishedPagedRuntime417Files(t *testing.T, partial bool) {
	t.Helper()
	const (
		binding       = "/deps/go"
		dir           = binding + "/src/runtime"
		bindURL       = "/v1/layer-bindings" + binding
		listURL       = "/v1/fs" + dir
		batchURL      = "/v1/fs:batch-read-small"
		apiKey        = "consumer-key"
		layer         = "layer_01arz3ndektsv4rrffq69g5fav"
		fileCount     = 417
		pageSize      = 128
		batchSize     = 32
		byteBudget    = 1 << 20
		revision      = 5
		contextHeader = "X-Drive9-Read-Context"
		selected      = "selected-runtime-l1"
		missing       = "not-in-confirmed-prefix.go"
	)
	cursors := []string{"", "d9pub/opaque+page=2", "d9pub/opaque?next=3", "d9pub/opaque%page/4"}
	prefixCount, requestedPages := fileCount, len(cursors)
	if partial {
		prefixCount, requestedPages = 2*pageSize, 3
	}
	fallbackStarted, fallbackReleased := make(chan struct{}), make(chan struct{})
	beginFallback := sync.OnceFunc(func() { close(fallbackStarted) })
	releaseFallback := sync.OnceFunc(func() { close(fallbackReleased) })
	defer releaseFallback()
	rows := make([]client.FileInfo, fileCount)
	paths := make([]string, fileCount)
	payloads := make([]string, fileCount)
	for i := range rows {
		name := fmt.Sprintf("runtime_%03d.go", i)
		data := fmt.Sprintf("package runtime\nconst local%03d = %d\n// %s\n", i, i, strings.Repeat("source ", i%12+1))
		rows[i] = client.FileInfo{
			Name: name, Size: int64(len(data)), Mode: 0o444, HasMode: true, Mtime: 123,
			ResourceID: fmt.Sprintf("bound_%064x", i+1), Revision: revision, Nlink: 1,
		}
		paths[i], payloads[i] = dir+"/"+name, data
	}
	ancestors := []string{"/deps", binding, binding + "/src", dir}
	var mu sync.Mutex
	var requests []string
	lists, batches := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		if r.Header.Get("Authorization") != "Bearer "+apiKey {
			t.Errorf("wrong consumer credential on %s %s", r.Method, r.URL)
			http.Error(w, "wrong consumer credential", http.StatusUnauthorized)
			return
		}
		writeJSON := func(value any) {
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(value); err != nil {
				t.Errorf("write %s: %v", r.URL, err)
			}
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/status":
			writeJSON(map[string]any{"tenant_id": "consumer-C", "inline_threshold": 50_000})
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/v1/fs") &&
			slices.Contains(ancestors, strings.TrimPrefix(r.URL.Path, "/v1/fs")):
			path := strings.TrimPrefix(r.URL.Path, "/v1/fs")
			w.Header().Set("X-Dat9-IsDir", "true")
			w.Header().Set("X-Dat9-Mode", "365") // 0555
			if path != "/deps" {
				w.Header().Set("X-Dat9-Resource-ID", fmt.Sprintf("bound_%064x", fileCount+slices.Index(ancestors, path)))
			}
		case r.Method == http.MethodGet && r.URL.Path == bindURL:
			if r.Header.Get("Cache-Control") != "no-cache" {
				t.Errorf("binding GET was not forced fresh: %s", r.URL)
			}
			w.Header().Set("ETag", `"binding_runtime_l1"`)
			writeJSON(client.LayerBinding{Path: binding, LayerID: layer})
		case partial && r.Method == http.MethodGet && r.URL.Path == listURL && r.URL.RawQuery == "list=1":
			mu.Unlock()
			beginFallback()
			select {
			case <-fallbackReleased:
			case <-r.Context().Done():
			}
			mu.Lock()
			if r.Context().Err() == nil {
				writeJSON(map[string]any{"entries": rows})
			}
		case r.Method == http.MethodGet && r.URL.Path == listURL:
			query := r.URL.Query()
			if lists >= requestedPages || query.Get("list") != "1" || query.Get("limit") != "128" ||
				query.Get("after") != cursors[lists] || r.Header.Get("Cache-Control") != "no-cache" {
				t.Errorf("unexpected runtime LIST page %d: %s", lists, r.URL.RawQuery)
				http.Error(w, "wrong page", http.StatusBadRequest)
				return
			}
			start := lists * pageSize
			lists++
			if partial && start == prefixCount {
				http.Error(w, "published pagination unavailable", http.StatusServiceUnavailable)
				return
			}
			end := min(fileCount, start+pageSize)
			page := map[string]any{"entries": rows[start:end]}
			if lists < len(cursors) {
				page["next"] = cursors[lists]
			}
			writeJSON(page)
		case r.Method == http.MethodPost && r.URL.Path == batchURL:
			var request struct {
				Paths    []string `json:"paths"`
				MaxBytes int64    `json:"max_bytes"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || batches*batchSize >= prefixCount {
				t.Errorf("unexpected batch %d: decode error %v", batches, err)
				http.Error(w, "bad batch", http.StatusBadRequest)
				return
			}
			start := batches * batchSize
			end := min(prefixCount, start+batchSize)
			batches++
			var largest int64
			items := make([]client.BatchReadSmallResult, 0, end-start)
			for i := start; i < end; i++ {
				largest = max(largest, rows[i].Size)
				items = append(items, client.BatchReadSmallResult{
					Path: paths[i], Status: http.StatusOK, Size: rows[i].Size, Revision: revision, Data: []byte(payloads[i]),
				})
			}
			if !slices.Equal(request.Paths, paths[start:end]) || request.MaxBytes != largest ||
				int64(len(request.Paths))*request.MaxBytes > byteBudget {
				t.Errorf("batch %d: got %d paths and %d max bytes, want paths [%d:%d] and %d max bytes",
					batches, len(request.Paths), request.MaxBytes, start, end, largest)
				http.Error(w, "bad batch bounds", http.StatusBadRequest)
				return
			}
			writeJSON(map[string]any{"results": items})
		case partial && r.Method == http.MethodHead && r.URL.Path == listURL+"/"+missing:
			http.NotFound(w, r)
		case partial && strings.HasPrefix(r.URL.Path, listURL+"/"):
			index := slices.Index(paths, strings.TrimPrefix(r.URL.Path, "/v1/fs"))
			if index < prefixCount || (r.Method != http.MethodHead && r.Method != http.MethodGet) {
				t.Errorf("unexpected individual prefix request %s %s", r.Method, r.URL)
				http.NotFound(w, r)
				return
			}
			row := rows[index]
			etag := strconv.Quote(row.ResourceID)
			w.Header().Set("X-Dat9-Resource-ID", row.ResourceID)
			w.Header().Set("X-Dat9-Mode", "292")
			w.Header().Set("X-Dat9-Revision", strconv.Itoa(revision))
			w.Header().Set("ETag", etag)
			if r.Method == http.MethodGet {
				switch token := r.Header.Get(contextHeader); token {
				case "new":
					if r.Header.Get("Range") != fmt.Sprintf("bytes=0-%d", len(payloads[index])-1) {
						t.Errorf("OPEN probe range = %q", r.Header.Get("Range"))
					}
				case selected:
					if r.Header.Get("If-Match") != etag {
						t.Errorf("pinned READ If-Match = %q, want %q", r.Header.Get("If-Match"), etag)
					}
				default:
					t.Errorf("unexpected suffix read context %q", token)
				}
				w.Header().Set(contextHeader, selected)
			}
			http.ServeContent(w, r, row.Name, time.Unix(row.Mtime, 0), strings.NewReader(payloads[index]))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	expectRequests := func(want []string) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(requests, want) {
			t.Fatalf("HTTP requests (%d) = %q, want (%d) %q", len(requests), requests, len(want), want)
		}
	}

	t.Setenv(stagingPublishedSmallBindingEnv, binding)
	localRoot := t.TempDir()
	// The built-in coding-agent rule routes .venv locally under a remote parent.
	if err := os.MkdirAll(filepath.Join(localRoot, "overlay", "deps", "go", "src", "runtime", ".venv"), 0o755); err != nil {
		t.Fatal(err)
	}
	rt, err := buildViewRuntime(MountConfig{
		credentialScope: publishedScopeOwner,
		MountPoint:      t.TempDir(), CacheDir: t.TempDir(), LocalRoot: localRoot, Server: server.URL,
		Profile: "coding-agent", Extensions: []string{"core", "cache", "localize"}, SyncMode: "strict",
		CacheSize: 1 << 20, ReadDirPrefetch: partial,
		PrefetchMaxFiles: batchSize, PrefetchMaxFileBytes: 50_000, PrefetchMaxBytes: byteBudget,
	}, client.New(server.URL, apiKey), "/", "large-runtime-test", mountstate.SwitchBinding{}, nil,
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
		t.Fatal("coding-agent runtime did not enable the published overlay path")
	}
	// No mount or control socket is needed for the callback test.
	f.publishedBatch.coldLookup = false // Exercise the legacy paginated LIST path.
	f.publishedOpens = &publishedOpenCache{registered: func() bool { return true }, now: time.Now}
	callbacks := &viewRequestFS{inner: f}

	header := func(ino uint64) gofuse.InHeader {
		return gofuse.InHeader{NodeId: ino, Caller: gofuse.Caller{Owner: gofuse.Owner{Uid: 1000, Gid: 1000}}}
	}
	lookup := func(parent uint64, name string) gofuse.EntryOut {
		t.Helper()
		h := header(parent)
		var entry gofuse.EntryOut
		if st := callbacks.Lookup(nil, &h, name, &entry); st != gofuse.OK || entry.NodeId == 0 {
			t.Fatalf("LOOKUP %q = %v, inode %d", name, st, entry.NodeId)
		}
		return entry
	}
	ino := uint64(gofuse.FUSE_ROOT_ID)
	for _, name := range []string{"deps", "go", "src", "runtime"} {
		ino = lookup(ino, name).NodeId
	}
	want := []string{"GET /v1/status"}
	for _, ancestor := range ancestors {
		want = append(want, "HEAD /v1/fs"+ancestor)
	}
	expectRequests(want)

	read := func(i int) error {
		parent := header(ino)
		var entry gofuse.EntryOut
		if st := callbacks.Lookup(nil, &parent, rows[i].Name, &entry); st != gofuse.OK || entry.NodeId == 0 {
			return fmt.Errorf("LOOKUP %q = %v, inode %d", rows[i].Name, st, entry.NodeId)
		}
		h := header(entry.NodeId)
		var attr gofuse.AttrOut
		if st := callbacks.GetAttr(nil, &gofuse.GetAttrIn{InHeader: h}, &attr); st != gofuse.OK ||
			entry.Size != uint64(rows[i].Size) || attr.Size != entry.Size || attr.Mode&0o777 != 0o444 {
			return fmt.Errorf("GETATTR %q = %v, size %d, mode %#o", rows[i].Name, st, attr.Size, attr.Mode)
		}
		var out gofuse.OpenOut
		if st := callbacks.Open(nil, &gofuse.OpenIn{InHeader: h, Flags: syscall.O_RDONLY}, &out); st != gofuse.OK || out.Fh == 0 {
			return fmt.Errorf("OPEN %q = %v, handle %d", rows[i].Name, st, out.Fh)
		}
		defer callbacks.Release(nil, &gofuse.ReleaseIn{InHeader: h, Fh: out.Fh})
		buf := make([]byte, len(payloads[i]))
		result, st := callbacks.Read(nil, &gofuse.ReadIn{InHeader: h, Fh: out.Fh, Size: uint32(len(buf))}, buf)
		if st != gofuse.OK {
			return fmt.Errorf("READ %q = %v", rows[i].Name, st)
		}
		defer result.Done()
		data, st := result.Bytes(buf)
		if st != gofuse.OK || string(data) != payloads[i] {
			return fmt.Errorf("READ %q = %q, %v, want %q", rows[i].Name, data, st, payloads[i])
		}
		return nil
	}
	readOK := func(i int) {
		t.Helper()
		if err := read(i); err != nil {
			t.Fatal(err)
		}
	}

	dirHeader := header(ino)
	type dirResult struct {
		out    gofuse.OpenOut
		status gofuse.Status
	}
	openDir := func() dirResult {
		var result dirResult
		result.status = callbacks.OpenDir(nil, &gofuse.OpenIn{InHeader: dirHeader}, &result.out)
		return result
	}
	want = append(want, "GET "+bindURL)
	for _, cursor := range cursors[:requestedPages] {
		query := "limit=128&list=1"
		if cursor != "" {
			query = "after=" + url.QueryEscape(cursor) + "&" + query
		}
		want = append(want, "GET "+listURL+"?"+query)
	}
	want = append(want, "GET "+bindURL)

	var opened dirResult
	if partial {
		dirOpened := make(chan dirResult, 1)
		go func() { dirOpened <- openDir() }()
		select {
		case <-fallbackStarted:
		case early := <-dirOpened:
			t.Fatalf("OPENDIR = %v, handle %d before full LIST fallback", early.status, early.out.Fh)
		case <-time.After(3 * time.Second):
			t.Fatal("ordinary fallback LIST did not start")
		}
		want = append(want, "GET "+listURL+"?list=1")
		expectRequests(want)
		_, kind := f.Ctx.DirCache.(core.NamespaceCache).LookupNamespace(dir, rows[prefixCount].Name)
		if kind == fs.LookupNegative || kind == fs.LookupCompleteMiss || kind == fs.LookupSessionMiss {
			t.Fatalf("unknown suffix became a cached miss during partial listing: %v", kind)
		}
		var absent gofuse.EntryOut
		if st := callbacks.Lookup(nil, &dirHeader, missing, &absent); st != gofuse.ENOENT {
			t.Fatalf("LOOKUP of an unknown name after a partial listing = %v, want server ENOENT", st)
		}
		want = append(want, "HEAD "+listURL+"/"+missing)
		expectRequests(want)
		prefixRead := make(chan error, 1)
		go func() { prefixRead <- read(0) }()
		select {
		case err := <-prefixRead:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("confirmed prefix read waited for the ordinary LIST")
		}
		want = append(want, "POST "+batchURL, "GET "+bindURL)
		expectRequests(want)
		releaseFallback()
		select {
		case opened = <-dirOpened:
		case <-time.After(3 * time.Second):
			t.Fatal("OPENDIR did not return after the complete LIST")
		}
	} else {
		opened = openDir()
	}
	if opened.status != gofuse.OK || opened.out.Fh == 0 {
		t.Fatalf("OPENDIR = %v, handle %d", opened.status, opened.out.Fh)
	}
	defer callbacks.ReleaseDir(&gofuse.ReleaseIn{InHeader: dirHeader, Fh: opened.out.Fh})
	expectRequests(want)

	buf := make([]byte, 64<<10)
	if st := callbacks.ReadDir(nil, &gofuse.ReadIn{InHeader: dirHeader, Fh: opened.out.Fh}, gofuse.NewDirEntryList(buf, 0)); st != gofuse.OK {
		t.Fatalf("READDIR = %v", st)
	}
	wantNames := []string{".", "..", ".venv"}
	for _, row := range rows {
		wantNames = append(wantNames, row.Name)
	}
	gotNames := parseDirentNames(buf)
	slices.Sort(wantNames)
	slices.Sort(gotNames)
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("READDIR returned %d names, want %d names including the local overlay", len(gotNames), len(wantNames))
	}
	expectRequests(want)

	if !partial {
		readOK(0)
		want = append(want, "POST "+batchURL, "GET "+bindURL)
		expectRequests(want) // The first OPEN fetches only its 32-file window.
	}
	for i := 1; i < prefixCount; i++ {
		readOK(i)
		if i%batchSize == 0 {
			want = append(want, "POST "+batchURL, "GET "+bindURL)
		}
	}
	expectRequests(want)
	if partial {
		readOK(prefixCount)
		suffix := "/v1/fs" + paths[prefixCount]
		want = append(want, "HEAD "+suffix, "GET "+suffix)
		expectRequests(want)
	}
}
