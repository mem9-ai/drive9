package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

type fakeBackend struct {
	mu      sync.Mutex
	files   map[string][]byte
	tags    map[string]map[string]string
	descs   map[string]string
	dirs    map[string]bool
	grepErr error
	lastOp  string
	lastArg string
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		files: map[string][]byte{},
		tags:  map[string]map[string]string{},
		descs: map[string]string{},
		dirs:  map[string]bool{"/": true},
	}
}

func (f *fakeBackend) List(_ context.Context, path string) ([]client.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "ls", path
	var out []client.FileInfo
	for p, data := range f.files {
		if strings.HasPrefix(p, path) {
			out = append(out, client.FileInfo{
				Name:  strings.TrimPrefix(p, path),
				Size:  int64(len(data)),
				IsDir: false,
			})
		}
	}
	return out, nil
}

func (f *fakeBackend) Stat(_ context.Context, path string) (*client.StatMetadataResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "stat", path
	if data, ok := f.files[path]; ok {
		return &client.StatMetadataResult{
			Size:        int64(len(data)),
			IsDir:       false,
			Revision:    3,
			ContentType: "text/plain",
			Tags:        f.tags[path],
		}, nil
	}
	if f.dirs[path] || f.dirs[path+"/"] {
		return &client.StatMetadataResult{IsDir: true, Tags: map[string]string{}}, nil
	}
	return nil, errors.New("not found")
}

func (f *fakeBackend) ReadStream(_ context.Context, path string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "read", path
	data, ok := f.files[path]
	if !ok {
		return nil, errors.New("not found")
	}
	cp := append([]byte(nil), data...)
	return io.NopCloser(bytes.NewReader(cp)), nil
}

func (f *fakeBackend) Write(_ context.Context, path string, data []byte, tags map[string]string, description *string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "write", path
	f.files[path] = append([]byte(nil), data...)
	if len(tags) > 0 {
		cp := make(map[string]string, len(tags))
		for k, v := range tags {
			cp[k] = v
		}
		f.tags[path] = cp
	}
	if description != nil {
		f.descs[path] = *description
	}
	return nil
}

func (f *fakeBackend) Append(_ context.Context, path string, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "append", path
	f.files[path] = append(f.files[path], data...)
	return nil
}

func (f *fakeBackend) Mkdir(_ context.Context, path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "mkdir", path
	f.dirs[path] = true
	return nil
}

func (f *fakeBackend) Rename(_ context.Context, src, dst string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "mv", src+"->"+dst
	data, ok := f.files[src]
	if !ok {
		return errors.New("source not found")
	}
	f.files[dst] = data
	delete(f.files, src)
	return nil
}

func (f *fakeBackend) Remove(_ context.Context, path string, recursive bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "rm", path
	if recursive {
		prefix := strings.TrimSuffix(path, "/") + "/"
		for p := range f.files {
			if p == path || strings.HasPrefix(p, prefix) {
				delete(f.files, p)
			}
		}
		delete(f.dirs, prefix)
		return nil
	}
	if _, ok := f.files[path]; !ok {
		return errors.New("not found")
	}
	delete(f.files, path)
	return nil
}

func (f *fakeBackend) Grep(_ context.Context, query, pathPrefix string, limit int) ([]client.SearchResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "grep", pathPrefix
	if f.grepErr != nil {
		return nil, f.grepErr
	}
	score := 0.92
	var out []client.SearchResult
	for p, data := range f.files {
		if strings.HasPrefix(p, pathPrefix) && strings.Contains(string(data), query) {
			out = append(out, client.SearchResult{
				Path:      p,
				SizeBytes: int64(len(data)),
				Score:     &score,
			})
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (f *fakeBackend) Find(_ context.Context, pathPrefix string, params url.Values) ([]client.SearchResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastOp, f.lastArg = "find", pathPrefix+"?"+params.Encode()
	var out []client.SearchResult
	for p, data := range f.files {
		if strings.HasPrefix(p, pathPrefix) {
			out = append(out, client.SearchResult{
				Path:      p,
				SizeBytes: int64(len(data)),
			})
		}
	}
	return out, nil
}

func roundTrip(t *testing.T, srv *Server, lines ...string) []Response {
	t.Helper()
	input := strings.Join(lines, "\n") + "\n"
	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("Serve() error: %v", err)
	}
	rawLines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if strings.TrimSpace(out.String()) == "" {
		return nil
	}
	resps := make([]Response, 0, len(rawLines))
	for _, line := range rawLines {
		var r Response
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("unmarshal response line %q: %v", line, err)
		}
		resps = append(resps, r)
	}
	return resps
}

func decodeToolResult(t *testing.T, resp Response) CallToolResult {
	t.Helper()
	if resp.Error != nil {
		t.Fatalf("unexpected JSON-RPC error: %+v", resp.Error)
	}
	b, err := json.Marshal(resp.Result)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	var out CallToolResult
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal CallToolResult: %v", err)
	}
	return out
}

func TestInitializePingNotificationAndToolsList(t *testing.T) {
	srv, err := NewWithConfig(Config{Backend: newFakeBackend(), ServerVersion: "0.9.0"})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":"req-2","method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
	)

	// Notification must produce no response -> 3 total responses.
	if len(resps) != 3 {
		t.Fatalf("got %d responses, want 3", len(resps))
	}

	initBytes, _ := json.Marshal(resps[0].Result)
	var initRes InitializeResult
	if err := json.Unmarshal(initBytes, &initRes); err != nil {
		t.Fatalf("unmarshal initialize result: %v", err)
	}
	if initRes.ProtocolVersion != "2024-11-05" {
		t.Errorf("protocolVersion = %q, want 2024-11-05", initRes.ProtocolVersion)
	}
	if !strings.Contains(initRes.Instructions, "TiDB Cloud Filesystem") {
		t.Errorf("missing product name in initialize instructions: %q", initRes.Instructions)
	}
	if initRes.ServerInfo.Name != "drive9" || initRes.ServerInfo.Version != "0.9.0" {
		t.Errorf("serverInfo = %+v, want drive9 0.9.0", initRes.ServerInfo)
	}

	if string(resps[1].ID) != `"req-2"` {
		t.Errorf("ping response id = %s, want \"req-2\"", string(resps[1].ID))
	}

	listBytes, _ := json.Marshal(resps[2].Result)
	var listRes ListToolsResult
	if err := json.Unmarshal(listBytes, &listRes); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(listRes.Tools) != 10 {
		t.Fatalf("got %d tools, want 10", len(listRes.Tools))
	}
}

func TestReadOnlyModeOmitsAndBlocksWriteTools(t *testing.T) {
	srv, err := NewWithConfig(Config{Backend: newFakeBackend(), ReadOnly: true})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/a.txt","content":"hi"}}}`,
	)
	if len(resps) != 2 {
		t.Fatalf("got %d responses, want 2", len(resps))
	}

	listBytes, _ := json.Marshal(resps[0].Result)
	var listRes ListToolsResult
	if err := json.Unmarshal(listBytes, &listRes); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(listRes.Tools) != 5 {
		t.Fatalf("read-only tools count = %d, want 5", len(listRes.Tools))
	}
	wantRO := []string{"drive9_ls", "drive9_stat", "drive9_read", "drive9_grep", "drive9_find"}
	for i, wantName := range wantRO {
		if listRes.Tools[i].Name != wantName {
			t.Errorf("read-only tool[%d] = %q, want %q", i, listRes.Tools[i].Name, wantName)
		}
	}

	if resps[1].Error == nil || resps[1].Error.Code != ErrCodeInvalidParams {
		t.Fatalf("write in read-only mode error = %+v, want InvalidParams", resps[1].Error)
	}
}

func TestFullFilesystemToolLifecycle(t *testing.T) {
	fb := newFakeBackend()
	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_mkdir","arguments":{"path":"/notes"}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":":/notes/plan.md","content":"hello drive9","tags":{"topic":"mcp"},"description":"initial plan"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_append","arguments":{"path":"/notes/plan.md","content":"\nline2"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/notes/plan.md"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"drive9_stat","arguments":{"path":"/notes/plan.md"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"drive9","path":"/notes"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"drive9_find","arguments":{"path":"/notes","name":"*.md","tag":"topic=mcp","min_size":1}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"drive9_mv","arguments":{"src":"/notes/plan.md","dst":"/notes/final.md"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"drive9_ls","arguments":{"path":"/notes"}}}`,
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"drive9_rm","arguments":{"path":"/notes/final.md"}}}`,
	)

	if len(resps) != 10 {
		t.Fatalf("got %d responses, want 10", len(resps))
	}
	for i, r := range resps {
		tr := decodeToolResult(t, r)
		if tr.IsError {
			t.Fatalf("step %d returned tool error: %+v", i+1, tr)
		}
	}

	readRes := decodeToolResult(t, resps[3])
	if !strings.Contains(readRes.Content[0].Text, "hello drive9\\nline2") {
		t.Errorf("read content = %q, want appended lines", readRes.Content[0].Text)
	}
	if fb.descs["/notes/plan.md"] != "initial plan" {
		t.Errorf("description = %q, want 'initial plan'", fb.descs["/notes/plan.md"])
	}
	if len(fb.files) != 0 {
		t.Errorf("expected file to be removed, remaining: %v", fb.files)
	}
}

func TestReadTruncationUTF8BoundaryAndBinaryRejection(t *testing.T) {
	fb := newFakeBackend()
	// "你好世界" = 12 UTF-8 bytes (3 bytes per rune).
	fb.files["/zh.txt"] = []byte("你好世界")
	fb.files["/bin.dat"] = []byte{0xff, 0xfe, 0x00, 0x01}

	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// Truncate mid-rune (7 bytes -> "你好" + 1 partial byte) and exact rune boundary (6 bytes -> "你好").
	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/zh.txt","max_bytes":7}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/zh.txt","max_bytes":6}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/bin.dat"}}}`,
	)

	for _, idx := range []int{0, 1} {
		tr := decodeToolResult(t, resps[idx])
		if tr.IsError {
			t.Fatalf("zh read[%d] failed: %s", idx, tr.Content[0].Text)
		}
		var payload struct {
			Content   string `json:"content"`
			Truncated bool   `json:"truncated"`
		}
		if err := json.Unmarshal([]byte(tr.Content[0].Text), &payload); err != nil {
			t.Fatalf("unmarshal payload[%d]: %v", idx, err)
		}
		if payload.Content != "你好" || !payload.Truncated {
			t.Errorf("read[%d] = %+v, want content=你好 truncated=true", idx, payload)
		}
	}

	binRes := decodeToolResult(t, resps[2])
	if !binRes.IsError || !strings.Contains(binRes.Content[0].Text, "UTF-8") {
		t.Fatalf("binary read = %+v, want UTF-8 rejection error", binRes)
	}
}

func TestRootPrefixJailAndPathSafety(t *testing.T) {
	fb := newFakeBackend()
	srv, err := NewWithConfig(Config{Backend: fb, RootPrefix: "/workspace"})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/report.md","content":"scoped"}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"scoped"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/../etc/passwd"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drive9_rm","arguments":{"path":"/","recursive":true}}}`,
	)

	if string(fb.files["/workspace/report.md"]) != "scoped" {
		t.Fatalf("expected file jailed at /workspace/report.md, got keys: %v", fb.files)
	}

	grepRes := decodeToolResult(t, resps[1])
	if !strings.Contains(grepRes.Content[0].Text, `"/report.md"`) || strings.Contains(grepRes.Content[0].Text, `"/workspace/report.md"`) {
		t.Errorf("grep result did not strip root prefix: %s", grepRes.Content[0].Text)
	}

	travRes := decodeToolResult(t, resps[2])
	if !travRes.IsError {
		t.Fatalf("expected traversal path error, got %+v", travRes)
	}

	rmRootRes := decodeToolResult(t, resps[3])
	if !rmRootRes.IsError || !strings.Contains(rmRootRes.Content[0].Text, "root directory") {
		t.Fatalf("expected root deletion rejection, got %+v", rmRootRes)
	}
}

func TestProtocolErrorsAndLargePayload(t *testing.T) {
	fb := newFakeBackend()
	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// Build a >100 KiB write payload to prove framing is not capped at bufio.Scanner's 64 KiB limit.
	largeText := strings.Repeat("a", 100*1024)
	largeReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "drive9_write",
			"arguments": map[string]any{"path": "/big.txt", "content": largeText},
		},
	})

	resps := roundTrip(t, srv,
		`{not-json`,
		`{"jsonrpc":"1.0","id":1,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":2,"method":"unknown/method"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"no_such_tool","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drive9_ls","arguments":{"unexpected":true}}}`,
		string(largeReq),
	)

	wantCodes := []int{ErrCodeParse, ErrCodeInvalidRequest, ErrCodeMethodNotFound, ErrCodeInvalidParams, ErrCodeInvalidParams}
	if len(resps) != 6 {
		t.Fatalf("got %d responses, want 6", len(resps))
	}
	for i, code := range wantCodes {
		if resps[i].Error == nil || resps[i].Error.Code != code {
			t.Errorf("resp[%d].Error = %+v, want code %d", i, resps[i].Error, code)
		}
	}
	largeRes := decodeToolResult(t, resps[5])
	if largeRes.IsError {
		t.Fatalf("large write failed: %+v", largeRes)
	}
	if len(fb.files["/big.txt"]) != len(largeText) {
		t.Errorf("stored size = %d, want %d", len(fb.files["/big.txt"]), len(largeText))
	}
}

func TestClientBackendAgainstHTTPTestServer(t *testing.T) {
	var mu sync.Mutex
	store := map[string][]byte{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer drive9_test_key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if path == "" {
			path = "/"
		}
		q := r.URL.Query()
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodHead:
			if _, ok := store[path]; !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			store[path] = body
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodGet && q.Has("stat"):
			data, ok := store[path]
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"size":         len(data),
				"is_dir":       false,
				"revision":     1,
				"content_type": "text/plain",
				"tags":         map[string]string{},
			})
		case r.Method == http.MethodGet && q.Has("grep"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]client.SearchResult{{Path: "/hello.txt", Name: "hello.txt", SizeBytes: 11}})
		case r.Method == http.MethodGet:
			data, ok := store[path]
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			_, _ = w.Write(data)
		default:
			http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(ts.Close)

	cli := client.New(ts.URL, "drive9_test_key")
	cli.SetSmallFileThresholdForTests(client.DefaultSmallFileThreshold)
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	srv, err := NewWithConfig(Config{Backend: be})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/hello.txt","content":"hello world"}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/hello.txt"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_stat","arguments":{"path":"/hello.txt"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hello"}}}`,
	)
	for i, r := range resps {
		tr := decodeToolResult(t, r)
		if tr.IsError {
			t.Fatalf("http e2e step %d failed: %+v", i+1, tr)
		}
	}
	if !strings.Contains(decodeToolResult(t, resps[1]).Content[0].Text, "hello world") {
		t.Fatalf("unexpected read back: %s", decodeToolResult(t, resps[1]).Content[0].Text)
	}
}

func TestReadRejectsBinaryTailBypassAndEnforcesMaxReadBytesCeiling(t *testing.T) {
	fb := newFakeBackend()
	fb.files["/ff.bin"] = []byte("hello\xffworld")
	fb.files["/nul.bin"] = []byte("ok\xe4\x00more")
	fb.files["/zh.txt"] = []byte("你好")

	srv, err := NewWithConfig(Config{Backend: fb, MaxReadBytes: 16})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/ff.bin","max_bytes":6}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/nul.bin","max_bytes":4}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/zh.txt","max_bytes":1}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/zh.txt","max_bytes":32}}}`,
	)
	if len(resps) != 4 {
		t.Fatalf("got %d responses, want 4", len(resps))
	}

	for _, idx := range []int{0, 1} {
		tr := decodeToolResult(t, resps[idx])
		if !tr.IsError || !strings.Contains(tr.Content[0].Text, "UTF-8") {
			t.Fatalf("binary bypass test[%d] = %+v, want UTF-8 rejection", idx, tr)
		}
	}

	smallRes := decodeToolResult(t, resps[2])
	if !smallRes.IsError || !strings.Contains(smallRes.Content[0].Text, "smaller than the first UTF-8 character") {
		t.Fatalf("small max_bytes res = %+v, want explicit character-size error", smallRes)
	}

	if resps[3].Error == nil || resps[3].Error.Code != ErrCodeInvalidParams {
		t.Fatalf("max_bytes > operator ceiling error = %+v, want InvalidParams", resps[3].Error)
	}
}

func TestRootPrefixFiltersOutOfScopeSearchAndRedactsErrors(t *testing.T) {
	fb := newFakeBackend()
	fb.files["/workspace/in.md"] = []byte("secret-needle")
	fb.files["/workspace2/outside.md"] = []byte("secret-needle")
	// FakeBackend checks HasPrefix(p, pathPrefix) which matches /workspace/ only;
	// verify rewriteSearchResults directly against a misbehaving backend returning /workspace2/.
	srv, err := NewWithConfig(Config{Backend: fb, RootPrefix: "/workspace"})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	filtered := srv.rewriteSearchResults([]client.SearchResult{
		{Path: "/workspace/in.md"},
		{Path: "/workspace2/outside.md"},
		{Path: "/etc/passwd"},
	})
	if len(filtered) != 1 || filtered[0].Path != "/in.md" {
		t.Fatalf("filtered search results = %+v, want only [/in.md]", filtered)
	}

	// Backend error must not leak the real /workspace root prefix.
	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_stat","arguments":{"path":"/missing.md"}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_rm","arguments":{"path":"/missing.md"}}}`,
	)
	for i, r := range resps {
		tr := decodeToolResult(t, r)
		if !tr.IsError {
			t.Fatalf("step %d expected error", i)
		}
		if strings.Contains(tr.Content[0].Text, "/workspace") {
			t.Errorf("step %d leaked root prefix in error: %s", i, tr.Content[0].Text)
		}
	}

	// Real ClientBackend HTTP transport errors (*url.Error / *net.OpError) across all
	// 10 tools must strip origin URL, host, IP, port, and scoped /v1/fs/workspace/...
	// path while preserving the underlying failure category.
	closedTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedTS.URL
	parsedClosed, err := url.Parse(closedURL)
	if err != nil {
		t.Fatalf("parse closedURL: %v", err)
	}
	closedHostPort := parsedClosed.Host
	closedHostname := parsedClosed.Hostname()
	closedPort := parsedClosed.Port()
	closedTS.Close()

	closedCli := client.New(closedURL, "drive9_test_key")
	closedCli.SetSmallFileThresholdForTests(client.DefaultSmallFileThreshold)
	closedBE, err := NewClientBackend(closedCli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	transportSrv, err := NewWithConfig(Config{Backend: closedBE, RootPrefix: "/workspace"})
	if err != nil {
		t.Fatalf("NewWithConfig transportSrv: %v", err)
	}
	transportResps := roundTrip(t, transportSrv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_ls","arguments":{"path":"/sub"}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_stat","arguments":{"path":"/secret.md"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/secret.md"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"needle","path":"/sub"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"drive9_find","arguments":{"path":"/sub","name":"*.md"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/secret.md","content":"hi"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"drive9_append","arguments":{"path":"/secret.md","content":"hi"}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"drive9_mkdir","arguments":{"path":"/sub"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"drive9_mv","arguments":{"src":"/a.md","dst":"/b.md"}}}`,
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"drive9_rm","arguments":{"path":"/secret.md"}}}`,
	)
	if len(transportResps) != 10 {
		t.Fatalf("got %d transport responses, want 10", len(transportResps))
	}
	for i, r := range transportResps {
		tr := decodeToolResult(t, r)
		if !tr.IsError {
			t.Fatalf("transport step %d expected tool error", i+1)
		}
		txt := tr.Content[0].Text
		for _, forbidden := range []string{closedURL, closedHostPort, closedHostname, closedPort, "/workspace", "/v1/fs"} {
			if forbidden != "" && strings.Contains(txt, forbidden) {
				t.Errorf("transport step %d leaked %q in %q", i+1, forbidden, txt)
			}
		}
		if !strings.Contains(txt, "connect") && !strings.Contains(txt, "refused") {
			t.Errorf("transport step %d lost underlying transport cause in %q", i+1, txt)
		}
	}

	// Path-bearing client errors and short-prefix boundary safety (--root /err).
	shortRootSrv, err := NewWithConfig(Config{Backend: fb, RootPrefix: "/err"})
	if err != nil {
		t.Fatalf("NewWithConfig shortRootSrv: %v", err)
	}
	fb.grepErr = errors.New("internal /err_handler failure on /err/secret.txt and /err")
	grepResp := roundTrip(t, shortRootSrv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"x"}}}`,
	)
	grepErrText := decodeToolResult(t, grepResp[0]).Content[0].Text
	if !strings.Contains(grepErrText, "/err_handler") {
		t.Errorf("short root redaction corrupted unrelated token /err_handler: %q", grepErrText)
	}
	if strings.Contains(grepErrText, "/err/secret.txt") || !strings.Contains(grepErrText, "/secret.txt") {
		t.Errorf("short root redaction failed to strip /err/secret.txt: %q", grepErrText)
	}
}

func TestSignificantWhitespacePathsPreserved(t *testing.T) {
	fb := newFakeBackend()
	fb.files["/notes/report.md"] = []byte("keep-me")
	fb.files["/notes/report.md "] = []byte("delete-me")

	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_rm","arguments":{"path":"/notes/report.md "}}}`,
	)
	tr := decodeToolResult(t, resps[0])
	if tr.IsError {
		t.Fatalf("rm trailing-space file failed: %+v", tr)
	}
	if _, ok := fb.files["/notes/report.md "]; ok {
		t.Errorf("expected '/notes/report.md ' to be removed")
	}
	if string(fb.files["/notes/report.md"]) != "keep-me" {
		t.Errorf("trimmed path '/notes/report.md' was unexpectedly modified/deleted")
	}
}

type notifyFirstRead struct {
	r     io.Reader
	once  sync.Once
	ready chan struct{}
}

func (n *notifyFirstRead) Read(p []byte) (int, error) {
	n.once.Do(func() { close(n.ready) })
	return n.r.Read(p)
}

func TestServeUnblocksPromptlyOnContextCancel(t *testing.T) {
	srv, err := NewWithConfig(Config{Backend: newFakeBackend()})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	pr, pw := io.Pipe()
	t.Cleanup(func() {
		_ = pw.Close()
		_ = pr.Close()
	})

	nr := &notifyFirstRead{r: pr, ready: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		var out bytes.Buffer
		done <- srv.Serve(ctx, nr, &out)
	}()

	select {
	case <-nr.ready:
	case <-time.After(time.Second):
		t.Fatal("Serve did not enter initial Read")
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve error = %v, want context.Canceled", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Serve did not unblock promptly after context cancellation on idle stdio")
	}
}

func TestJSONRPCBatchInvalidObjectsIDValidationAndAnnotations(t *testing.T) {
	srv, err := NewWithConfig(Config{Backend: newFakeBackend()})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// Single-line checks: invalid object without id, invalid id types, non-object
	// scalars, type-mismatched fields preserving valid id, and tools/list annotations.
	resps := roundTrip(t, srv,
		`{"foo":"bar"}`,
		`{"jsonrpc":"2.0","id":null,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":true,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":{},"method":"ping"}`,
		`{"jsonrpc":"2.0","id":10,"method":"tools/list"}`,
		`123`,
		`"ping"`,
		`{"jsonrpc":"2.0","id":7,"method":123}`,
		`{"jsonrpc":2,"id":"bad-ver","method":"ping"}`,
		`{"jsonrpc":"2.0","method":123}`,
		`{"jsonrpc":"2.0","id":1.5,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":1e2,"method":"ping"}`,
	)
	if len(resps) != 12 {
		t.Fatalf("got %d responses, want 12", len(resps))
	}
	for _, idx := range []int{0, 1, 2, 3, 5, 6, 7, 8, 9, 10, 11} {
		if resps[idx].Error == nil || resps[idx].Error.Code != ErrCodeInvalidRequest {
			t.Errorf("resp[%d].Error = %+v, want InvalidRequest (-32600)", idx, resps[idx].Error)
		}
	}
	if string(resps[10].ID) != "null" || string(resps[11].ID) != "null" {
		t.Errorf("fractional/exponent ids must report id=null, got %s and %s", resps[10].ID, resps[11].ID)
	}
	if string(resps[5].ID) != "null" || string(resps[6].ID) != "null" || string(resps[9].ID) != "null" {
		t.Errorf("scalar/missing-id invalid requests must report id=null: %s, %s, %s", resps[5].ID, resps[6].ID, resps[9].ID)
	}
	if string(resps[7].ID) != "7" || string(resps[8].ID) != `"bad-ver"` {
		t.Errorf("type-mismatched requests must preserve valid id: got %s and %s", resps[7].ID, resps[8].ID)
	}

	listBytes, _ := json.Marshal(resps[4].Result)
	var listRes ListToolsResult
	if err := json.Unmarshal(listBytes, &listRes); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	foundWrite := false
	for _, tool := range listRes.Tools {
		if tool.Name == "drive9_write" {
			foundWrite = true
			if tool.Annotations == nil || !tool.Annotations.DestructiveHint {
				t.Errorf("drive9_write annotations = %+v, want DestructiveHint=true", tool.Annotations)
			}
		}
	}
	if !foundWrite {
		t.Fatal("drive9_write missing from tools/list")
	}

	// Batch request check: empty batch, [1] non-object item -> -32600, mixed valid+invalid batch, malformed batch -> -32700.
	var batchOut bytes.Buffer
	batchInput := strings.Join([]string{
		`[]`,
		`[{"jsonrpc":"2.0","id":1,"method":"ping"},{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","id":"two","method":"ping"}]`,
		`[1,{"jsonrpc":"2.0","id":9,"method":123}]`,
		`[1,`,
	}, "\n") + "\n"
	if err := srv.Serve(context.Background(), strings.NewReader(batchInput), &batchOut); err != nil {
		t.Fatalf("Serve batch: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(batchOut.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("batch output lines = %d, want 4: %q", len(lines), batchOut.String())
	}
	var emptyBatchResp Response
	if err := json.Unmarshal([]byte(lines[0]), &emptyBatchResp); err != nil || emptyBatchResp.Error == nil || emptyBatchResp.Error.Code != ErrCodeInvalidRequest {
		t.Fatalf("empty batch resp = %q, want InvalidRequest", lines[0])
	}
	var batchResps []Response
	if err := json.Unmarshal([]byte(lines[1]), &batchResps); err != nil {
		t.Fatalf("unmarshal batch response array: %v", err)
	}
	if len(batchResps) != 2 || string(batchResps[0].ID) != "1" || string(batchResps[1].ID) != `"two"` {
		t.Fatalf("unexpected batch responses: %+v", batchResps)
	}
	var invalidBatchItems []Response
	if err := json.Unmarshal([]byte(lines[2]), &invalidBatchItems); err != nil || len(invalidBatchItems) != 2 {
		t.Fatalf("unmarshal invalidBatchItems %q: %v", lines[2], err)
	}
	if invalidBatchItems[0].Error == nil || invalidBatchItems[0].Error.Code != ErrCodeInvalidRequest || string(invalidBatchItems[0].ID) != "null" {
		t.Errorf("batch [1] item[0] = %+v, want -32600 with id=null", invalidBatchItems[0])
	}
	if invalidBatchItems[1].Error == nil || invalidBatchItems[1].Error.Code != ErrCodeInvalidRequest || string(invalidBatchItems[1].ID) != "9" {
		t.Errorf("batch invalid-method item[1] = %+v, want -32600 with id=9", invalidBatchItems[1])
	}
	var malformedBatchResp Response
	if err := json.Unmarshal([]byte(lines[3]), &malformedBatchResp); err != nil || malformedBatchResp.Error == nil || malformedBatchResp.Error.Code != ErrCodeParse {
		t.Fatalf("malformed batch resp = %q, want ParseError (-32700)", lines[3])
	}
}

func TestClientBackendMkdirDefaultModeAndClearDescriptionPartialError(t *testing.T) {
	var (
		obsMu         sync.Mutex
		mkdirRawQuery string
		gotDescHeader string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodHead:
			http.Error(w, "not found", http.StatusNotFound)
		case r.Method == http.MethodPost && q.Has("mkdir"):
			obsMu.Lock()
			mkdirRawQuery = r.URL.RawQuery
			obsMu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPost && q.Has("setmeta"):
			if r.Header.Get("X-Dat9-Expected-Revision") == "0" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid X-Dat9-Expected-Revision header"})
				return
			}
			obsMu.Lock()
			mkdirRawQuery = "setmeta-called"
			obsMu.Unlock()
			http.Error(w, "setmeta unavailable", http.StatusInternalServerError)
		case r.Method == http.MethodPut:
			obsMu.Lock()
			gotDescHeader = r.Header.Get("X-Dat9-Description")
			obsMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 1, "resource_id": "res-1"})
		default:
			http.Error(w, "unexpected", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(ts.Close)

	cli := client.New(ts.URL, "placeholder-key")
	cli.SetSmallFileThresholdForTests(client.DefaultSmallFileThreshold)
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	if err := be.Mkdir(context.Background(), "/newdir/"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	obsMu.Lock()
	gotMkdirQuery := mkdirRawQuery
	obsMu.Unlock()
	if strings.Contains(gotMkdirQuery, "mode=0") {
		t.Fatalf("Mkdir sent rawQuery %q with mode=0; expected default 0755", gotMkdirQuery)
	}

	desc := "atomic desc"
	if err := be.Write(context.Background(), "/a.txt", []byte("hi"), map[string]string{"k": "v"}, &desc); err != nil {
		t.Fatalf("Write with description: %v", err)
	}
	obsMu.Lock()
	observedDesc := gotDescHeader
	obsMu.Unlock()
	if observedDesc != "atomic desc" {
		t.Errorf("X-Dat9-Description = %q, want 'atomic desc'", observedDesc)
	}

	emptyDesc := ""
	err = be.Write(context.Background(), "/a.txt", []byte("hi"), nil, &emptyDesc)
	if err == nil || !strings.Contains(err.Error(), "clearing description failed") {
		t.Fatalf("clearing description error = %v, want explicit clearing description failed message", err)
	}
	obsMu.Lock()
	setmetaMarker := mkdirRawQuery
	obsMu.Unlock()
	if setmetaMarker != "setmeta-called" {
		t.Fatalf("setmeta handler was not invoked; marker = %q", setmetaMarker)
	}
}
