package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestClientBackendWriteDescriptionAcrossThresholdsAndControlChars(t *testing.T) {
	const inlineThreshold = 64

	var (
		mu              sync.Mutex
		files           = map[string][]byte{}
		descs           = map[string]string{}
		pendingPath     = map[string]string{}
		pendingDesc     = map[string]string{}
		pendingSize     = map[string]int64{}
		pendingParts    = map[string][]byte{}
		mutationCount   atomic.Int64
		directPutCount  atomic.Int64
		v2InitiateCount atomic.Int64
		failSetMetaNet  atomic.Bool
	)

	var tsURL string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": inlineThreshold})
			return
		}
		if r.URL.Path == "/part-upload" && r.Method == http.MethodPut {
			body, _ := io.ReadAll(r.Body)
			id := r.URL.Query().Get("upload_id")
			mu.Lock()
			pendingParts[id] = body
			mu.Unlock()
			w.Header().Set("ETag", `"part-etag-1"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/v2/uploads/initiate" && r.Method == http.MethodPost {
			mutationCount.Add(1)
			v2InitiateCount.Add(1)
			var req struct {
				Path        string `json:"path"`
				TotalSize   int64  `json:"total_size"`
				Description string `json:"description"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			uploadID := fmt.Sprintf("up-%d", v2InitiateCount.Load())
			mu.Lock()
			pendingPath[uploadID] = req.Path
			pendingDesc[uploadID] = req.Description
			pendingSize[uploadID] = req.TotalSize
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"upload_id":   uploadID,
				"key":         "obj-key",
				"part_size":   req.TotalSize,
				"total_parts": 1,
			})
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v2/uploads/") && strings.HasSuffix(r.URL.Path, "/presign-batch") && r.Method == http.MethodPost {
			uploadID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v2/uploads/"), "/presign-batch")
			mu.Lock()
			sz := pendingSize[uploadID]
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"parts": []map[string]any{
					{"number": 1, "url": tsURL + "/part-upload?upload_id=" + uploadID, "size": sz},
				},
			})
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v2/uploads/") && strings.HasSuffix(r.URL.Path, "/complete") && r.Method == http.MethodPost {
			mutationCount.Add(1)
			uploadID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v2/uploads/"), "/complete")
			mu.Lock()
			p := pendingPath[uploadID]
			files[p] = pendingParts[uploadID]
			if d := pendingDesc[uploadID]; d != "" {
				descs[p] = d
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"revision": 2})
			return
		}

		path := strings.TrimPrefix(r.URL.Path, "/v1/fs")
		if path == "" {
			path = "/"
		}
		q := r.URL.Query()

		switch {
		case r.Method == http.MethodPut:
			mutationCount.Add(1)
			directPutCount.Add(1)
			body, _ := io.ReadAll(r.Body)
			desc := r.Header.Get("X-Dat9-Description")
			mu.Lock()
			files[path] = body
			if desc != "" {
				descs[path] = desc
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"revision": 1})

		case r.Method == http.MethodPost && q.Has("setmeta"):
			mutationCount.Add(1)
			if failSetMetaNet.Load() {
				hj, ok := w.(http.Hijacker)
				if ok {
					conn, _, err := hj.Hijack()
					if err == nil {
						_ = conn.Close()
						return
					}
				}
				http.Error(w, "setmeta down", http.StatusBadGateway)
				return
			}
			var req struct {
				Description *string `json:"description"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			if req.Description != nil {
				descs[path] = *req.Description
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 2})

		default:
			http.Error(w, "unexpected route", http.StatusMethodNotAllowed)
		}
	}))
	tsURL = ts.URL
	t.Cleanup(ts.Close)

	cli := client.New(ts.URL, "placeholder-key")
	// Negotiate inline_threshold=64 via Warm just like CLI startup (`cmd/drive9/cli/mcp.go`).
	cli.Warm(context.Background())

	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	srv, err := NewWithConfig(Config{Backend: be, RootPrefix: "/workspace"})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	callWrite := func(path, content string, desc *string) Response {
		t.Helper()
		args := map[string]any{"path": path, "content": content}
		if desc != nil {
			args["description"] = *desc
		}
		reqBytes, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "drive9_write",
				"arguments": args,
			},
		})
		if err != nil {
			t.Fatalf("marshal write call: %v", err)
		}
		resps := roundTrip(t, srv, string(reqBytes))
		if len(resps) != 1 {
			t.Fatalf("got %d responses, want 1", len(resps))
		}
		return resps[0]
	}

	// Seed an initial file so we can verify rejected descriptions leave content & metadata untouched.
	seedDesc := "initial description"
	seedResp := callWrite("/doc.md", "original", &seedDesc)
	if tr := decodeToolResult(t, seedResp); tr.IsError {
		t.Fatalf("seed write failed: %+v", tr)
	}

	beforeMutations := mutationCount.Load()
	badDescs := []string{
		"line1\nline2",
		"line1\rline2",
		"has\x00nul",
		"has\x7fdel",
		"has\ttab",
	}
	sizePayloads := []string{
		"",                                      // 0 bytes (direct PUT)
		"small-inline",                          // < inlineThreshold (direct PUT)
		strings.Repeat("x", inlineThreshold-1),  // threshold - 1 (direct PUT upper bound)
		strings.Repeat("y", inlineThreshold),    // == inlineThreshold (multipart V2 lower bound)
		strings.Repeat("z", inlineThreshold*2),  // > inlineThreshold (multipart V2)
	}
	for _, bad := range badDescs {
		for _, payload := range sizePayloads {
			bCopy := bad
			resp := callWrite("/doc.md", payload, &bCopy)
			if resp.Error == nil || resp.Error.Code != ErrCodeInvalidParams {
				t.Fatalf("bad desc %q (len=%d) resp = %+v, want ErrCodeInvalidParams", bad, len(payload), resp)
			}
		}
		// Direct ClientBackend.Write callers must also fail closed before network I/O.
		bCopy := bad
		if err := be.Write(context.Background(), "/workspace/doc.md", []byte("x"), nil, &bCopy); err == nil {
			t.Fatalf("ClientBackend.Write accepted control-char description %q", bad)
		}
	}
	if got := mutationCount.Load(); got != beforeMutations {
		t.Fatalf("rejected descriptions issued %d server mutations, want 0", got-beforeMutations)
	}
	mu.Lock()
	if string(files["/workspace/doc.md"]) != "original" || descs["/workspace/doc.md"] != "initial description" {
		t.Fatalf("existing file mutated after rejected write: content=%q desc=%q", files["/workspace/doc.md"], descs["/workspace/doc.md"])
	}
	mu.Unlock()

	// Valid Unicode description must succeed consistently across 0B, <threshold (direct PUT),
	// and >=threshold (multipart V2).
	directPutBefore := directPutCount.Load()
	v2Before := v2InitiateCount.Load()
	for i, payload := range sizePayloads {
		unicodeDesc := fmt.Sprintf("架构说明 — bucket %d 🚀", i)
		resp := callWrite("/doc.md", payload, &unicodeDesc)
		if tr := decodeToolResult(t, resp); tr.IsError {
			t.Fatalf("valid write bucket %d (size=%d) failed: %+v", i, len(payload), tr)
		}
		mu.Lock()
		gotBody := string(files["/workspace/doc.md"])
		gotDesc := descs["/workspace/doc.md"]
		mu.Unlock()
		if gotBody != payload || gotDesc != unicodeDesc {
			t.Fatalf("bucket %d stored body len=%d desc=%q, want len=%d desc=%q", i, len(gotBody), gotDesc, len(payload), unicodeDesc)
		}
	}
	if gotDirect := directPutCount.Load() - directPutBefore; gotDirect != 3 {
		t.Fatalf("direct PUT count = %d, want 3 (0B, small, threshold-1)", gotDirect)
	}
	if gotV2 := v2InitiateCount.Load() - v2Before; gotV2 != 2 {
		t.Fatalf("multipart V2 initiate count = %d, want 2 (threshold, 2*threshold)", gotV2)
	}

	// Explicit empty string clears description via SetMetadataCtx.
	empty := ""
	clearResp := callWrite("/doc.md", "cleared-body", &empty)
	if tr := decodeToolResult(t, clearResp); tr.IsError {
		t.Fatalf("clear description write failed: %+v", tr)
	}
	mu.Lock()
	if descs["/workspace/doc.md"] != "" {
		t.Fatalf("description after clear = %q, want empty", descs["/workspace/doc.md"])
	}
	mu.Unlock()

	// Partial failure in SetMetadataCtx under --root must preserve partial-write context
	// while redacting both ts.URL and /workspace.
	failSetMetaNet.Store(true)
	partialResp := callWrite("/doc.md", "updated-body", &empty)
	partialTR := decodeToolResult(t, partialResp)
	if !partialTR.IsError {
		t.Fatalf("expected partial error when setmeta connection drops")
	}
	errTxt := partialTR.Content[0].Text
	if !strings.Contains(errTxt, "content written, but clearing description failed") {
		t.Errorf("missing partial-write context in %q", errTxt)
	}
	if strings.Contains(errTxt, ts.URL) || strings.Contains(errTxt, "/workspace") || strings.Contains(errTxt, "/v1/fs") {
		t.Errorf("partial-write error leaked server URL or scoped root: %q", errTxt)
	}
}

func TestReadStreamMidBodyErrorRedactsRootAndURL(t *testing.T) {
	srv := newReadBodyFailServer(t)
	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/broken.txt"}}}`,
	)
	tr := decodeToolResult(t, resps[0])
	if !tr.IsError {
		t.Fatal("expected mid-stream read error")
	}
	if strings.Contains(tr.Content[0].Text, "/workspace") || strings.Contains(tr.Content[0].Text, "http://") {
		t.Fatalf("mid-stream read error leaked root or URL: %q", tr.Content[0].Text)
	}
}

type failingReadBackend struct {
	fakeBackend
}

func (b *failingReadBackend) ReadStream(_ context.Context, path string) (io.ReadCloser, error) {
	return io.NopCloser(&errReader{err: fmt.Errorf("stream interrupted on %s", path)}), nil
}

type errReader struct {
	err error
}

func (e *errReader) Read(_ []byte) (int, error) {
	return 0, e.err
}

func newReadBodyFailServer(t *testing.T) *Server {
	t.Helper()
	fb := &failingReadBackend{fakeBackend: *newFakeBackend()}
	srv, err := NewWithConfig(Config{Backend: fb, RootPrefix: "/workspace"})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	return srv
}

func TestToolRegistryReadOnlyParityAndSchemaInvariants(t *testing.T) {
	rwSrv, err := NewWithConfig(Config{Backend: newFakeBackend()})
	if err != nil {
		t.Fatalf("NewWithConfig rw: %v", err)
	}
	roSrv, err := NewWithConfig(Config{Backend: newFakeBackend(), ReadOnly: true})
	if err != nil {
		t.Fatalf("NewWithConfig ro: %v", err)
	}

	rwTools := rwSrv.listTools()
	roTools := roSrv.listTools()
	if len(rwTools) != 10 || len(roTools) != 5 {
		t.Fatalf("tool counts rw=%d ro=%d, want 10 and 5", len(rwTools), len(roTools))
	}

	roSet := map[string]bool{}
	for _, tool := range roTools {
		roSet[tool.Name] = true
	}

	for _, tool := range rwTools {
		if tool.Annotations == nil {
			t.Fatalf("tool %s missing annotations", tool.Name)
		}
		if tool.InputSchema["type"] != "object" || tool.InputSchema["additionalProperties"] != false {
			t.Errorf("tool %s has unexpected schema envelope: %+v", tool.Name, tool.InputSchema)
		}
		if tool.Annotations.ReadOnlyHint != roSet[tool.Name] {
			t.Errorf("tool %s ReadOnlyHint=%v, present in roTools=%v", tool.Name, tool.Annotations.ReadOnlyHint, roSet[tool.Name])
		}
		if !tool.Annotations.ReadOnlyHint {
			reqBytes, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "tools/call",
				"params":  map[string]any{"name": tool.Name, "arguments": map[string]any{}},
			})
			resps := roundTrip(t, roSrv, string(reqBytes))
			if resps[0].Error == nil || resps[0].Error.Code != ErrCodeInvalidParams || !strings.Contains(resps[0].Error.Message, "read-only mode") {
				t.Errorf("write tool %s in read-only mode returned %+v, want read-only InvalidParams", tool.Name, resps[0].Error)
			}
		}
	}
}

func TestTrimIncompleteUTF8TailCases(t *testing.T) {
	// Valid split runes across 2, 3, and 4 byte UTF-8 characters.
	for _, full := range []string{"é", "你", "🚀"} {
		raw := []byte(full)
		prefix := []byte("ok:")
		for cut := 1; cut < len(raw); cut++ {
			buf := append(append([]byte(nil), prefix...), raw[:cut]...)
			trimmed, ok := trimIncompleteUTF8Tail(buf)
			if !ok || !bytes.Equal(trimmed, prefix) || !utf8.Valid(trimmed) {
				t.Fatalf("split %q[:%d] -> ok=%v trimmed=%q, want %q", full, cut, ok, trimmed, prefix)
			}
		}
	}

	// Invalid lead/continuation tails must NOT be stripped.
	badTails := [][]byte{
		{0x80},
		{0xc0},
		{0xc1},
		{0xf5},
		{0xff},
		{0xe0, 0x80}, // overlong 3-byte
		{0xed, 0xa0}, // UTF-16 surrogate
		{0xf0, 0x80}, // overlong 4-byte
		{0xf4, 0x90}, // > U+10FFFF
		{0xe4, 0x00}, // NUL continuation
	}
	for _, tail := range badTails {
		buf := append([]byte("abc"), tail...)
		if _, ok := trimIncompleteUTF8Tail(buf); ok {
			t.Errorf("invalid tail %x was unexpectedly stripped", tail)
		}
	}
	if _, ok := trimIncompleteUTF8Tail([]byte("complete")); ok {
		t.Error("complete ASCII buffer was unexpectedly trimmed")
	}
	if errors.Is(errFrameTooLarge, io.EOF) {
		t.Error("sentinel sanity check failed")
	}
}
