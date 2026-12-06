package mcp

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
			_ = json.NewEncoder(w).Encode(map[string]any{"revision": 2, "resource_id": "inode-v2"})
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
			_ = json.NewEncoder(w).Encode(map[string]any{"revision": 1, "resource_id": "inode-put"})

		case r.Method == http.MethodPost && q.Has("setmeta"):
			if r.Header.Get("X-Dat9-Expected-Revision") == "0" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid X-Dat9-Expected-Revision header"})
				return
			}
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
		"",                                     // 0 bytes (direct PUT)
		"small-inline",                         // < inlineThreshold (direct PUT)
		strings.Repeat("x", inlineThreshold-1), // threshold - 1 (direct PUT upper bound)
		strings.Repeat("y", inlineThreshold),   // == inlineThreshold (multipart V2 lower bound)
		strings.Repeat("z", inlineThreshold*2), // > inlineThreshold (multipart V2)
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
	clearedBody := string(files["/workspace/doc.md"])
	clearedDesc := descs["/workspace/doc.md"]
	mu.Unlock()
	if clearedBody != "cleared-body" || clearedDesc != "" {
		t.Fatalf("state after clear: body=%q desc=%q, want cleared-body and empty", clearedBody, clearedDesc)
	}

	// Partial failure in SetMetadataCtx under --root must preserve partial-write context
	// while redacting ts.URL, host, port, and /workspace.
	failSetMetaNet.Store(true)
	partialResp := callWrite("/doc.md", "updated-body", &empty)
	partialTR := decodeToolResult(t, partialResp)
	if !partialTR.IsError {
		t.Fatalf("expected partial error when setmeta connection drops")
	}
	mu.Lock()
	partialBody := string(files["/workspace/doc.md"])
	mu.Unlock()
	if partialBody != "updated-body" {
		t.Fatalf("content after failed setmeta = %q, want updated-body", partialBody)
	}
	errTxt := partialTR.Content[0].Text
	if !strings.Contains(errTxt, "content written, but clearing description failed") {
		t.Errorf("missing partial-write context in %q", errTxt)
	}
	parsedTS, _ := url.Parse(ts.URL)
	for _, forbidden := range []string{ts.URL, parsedTS.Host, parsedTS.Hostname(), parsedTS.Port(), "/workspace", "/v1/fs"} {
		if forbidden != "" && strings.Contains(errTxt, forbidden) {
			t.Errorf("partial-write error leaked %q in %q", forbidden, errTxt)
		}
	}
}

func TestReadStreamMidBodyErrorRedactsRootURLAndAddresses(t *testing.T) {
	srv := newReadBodyFailServer(t)
	resps := roundTrip(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/broken.txt"}}}`,
	)
	tr := decodeToolResult(t, resps[0])
	if !tr.IsError {
		t.Fatal("expected mid-stream read error")
	}
	txt := tr.Content[0].Text
	for _, forbidden := range []string{"/workspace", "http://", "10.0.4.12", "8080", "54321"} {
		if strings.Contains(txt, forbidden) {
			t.Fatalf("mid-stream read error leaked %q in %q", forbidden, txt)
		}
	}
	if !strings.Contains(txt, "connection reset") {
		t.Fatalf("mid-stream read error lost cause: %q", txt)
	}

	// Verify DNS and TLS hostname error sanitization as well.
	dnsErr := &url.Error{
		Op:  "Get",
		URL: "https://internal-drive9.corp.local:8443/v1/fs/workspace/a.txt",
		Err: &net.OpError{
			Op:  "dial",
			Net: "tcp",
			Err: &net.DNSError{Err: "no such host", Name: "internal-drive9.corp.local", Server: "10.0.0.53:53"},
		},
	}
	dnsSanitized := srv.sanitizeBackendError(dnsErr)
	for _, forbidden := range []string{"internal-drive9", "8443", "10.0.0.53", "53", "/workspace"} {
		if strings.Contains(dnsSanitized, forbidden) {
			t.Errorf("DNS error leaked %q in %q", forbidden, dnsSanitized)
		}
	}
	if !strings.Contains(dnsSanitized, "dns lookup: no such host") {
		t.Errorf("DNS error lost category: %q", dnsSanitized)
	}

	tlsErr := &url.Error{
		Op:  "Get",
		URL: "https://internal-drive9.corp.local:8443/v1/fs/workspace/a.txt",
		Err: x509.HostnameError{Host: "internal-drive9.corp.local"},
	}
	tlsSanitized := srv.sanitizeBackendError(tlsErr)
	if strings.Contains(tlsSanitized, "internal-drive9") || !strings.Contains(tlsSanitized, "tls certificate hostname mismatch") {
		t.Errorf("TLS hostname error unexpected output: %q", tlsSanitized)
	}
}

type failingReadBackend struct {
	fakeBackend
}

func (b *failingReadBackend) ReadStream(_ context.Context, path string) (io.ReadCloser, error) {
	srcAddr := &net.TCPAddr{IP: net.ParseIP("10.0.4.99"), Port: 54321}
	dstAddr := &net.TCPAddr{IP: net.ParseIP("10.0.4.12"), Port: 8080}
	opErr := &net.OpError{
		Op:     "read",
		Net:    "tcp",
		Source: srcAddr,
		Addr:   dstAddr,
		Err:    fmt.Errorf("connection reset on http://10.0.4.12:8080/v1/fs%s", path),
	}
	return io.NopCloser(&partialErrReader{prefix: []byte("abc"), err: opErr}), nil
}

type partialErrReader struct {
	prefix []byte
	sent   bool
	err    error
}

func (e *partialErrReader) Read(p []byte) (int, error) {
	if !e.sent {
		e.sent = true
		n := copy(p, e.prefix)
		return n, nil
	}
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

	wantRO := map[string]bool{
		"drive9_ls":   true,
		"drive9_stat": true,
		"drive9_read": true,
		"drive9_grep": true,
		"drive9_find": true,
	}
	wantWrite := map[string]bool{
		"drive9_write":  true,
		"drive9_append": true,
		"drive9_mkdir":  true,
		"drive9_mv":     true,
		"drive9_rm":     true,
	}

	roSet := map[string]bool{}
	for _, tool := range roTools {
		roSet[tool.Name] = true
		if !wantRO[tool.Name] || wantWrite[tool.Name] {
			t.Errorf("unexpected tool %q in read-only tools/list", tool.Name)
		}
	}
	for name := range wantRO {
		if !roSet[name] {
			t.Errorf("expected read-only tool %q missing from read-only tools/list", name)
		}
	}

	for _, tool := range rwTools {
		if tool.Annotations == nil {
			t.Fatalf("tool %s missing annotations", tool.Name)
		}
		if tool.InputSchema["type"] != "object" || tool.InputSchema["additionalProperties"] != false {
			t.Errorf("tool %s has unexpected schema envelope: %+v", tool.Name, tool.InputSchema)
		}
		if wantRO[tool.Name] != tool.Annotations.ReadOnlyHint {
			t.Errorf("tool %s ReadOnlyHint=%v, want %v", tool.Name, tool.Annotations.ReadOnlyHint, wantRO[tool.Name])
		}
		if wantWrite[tool.Name] {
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
	// Valid split runes across 2, 3, and 4 byte UTF-8 characters (with valid lookahead byte).
	for _, full := range []string{"é", "你", "🚀"} {
		raw := []byte(full)
		prefix := []byte("ok:")
		for cut := 1; cut < len(raw); cut++ {
			next := raw[cut]
			buf := append(append([]byte(nil), prefix...), raw[:cut]...)
			trimmed, ok := trimIncompleteUTF8Tail(buf, &next)
			if !ok || !bytes.Equal(trimmed, prefix) || !utf8.Valid(trimmed) {
				t.Fatalf("split %q[:%d] -> ok=%v trimmed=%q, want %q", full, cut, ok, trimmed, prefix)
			}
		}
	}

	// Corrupt lookahead continuation (0x41 'A' after 0xC2 lead) must reject rather than mask binary input.
	badCont := byte(0x41)
	if _, ok := trimIncompleteUTF8Tail([]byte{0x41, 0xc2}, &badCont); ok {
		t.Fatal("expected 0x41 0xC2 followed by 0x41 lookahead to be rejected")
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
		if _, ok := trimIncompleteUTF8Tail(buf, nil); ok {
			t.Errorf("invalid tail %x was unexpectedly stripped", tail)
		}
	}
	if _, ok := trimIncompleteUTF8Tail([]byte("complete"), nil); ok {
		t.Error("complete ASCII buffer was unexpectedly trimmed")
	}
	if errors.Is(errFrameTooLarge, io.EOF) {
		t.Error("sentinel sanity check failed")
	}
}

type blockingGrepBackend struct {
	fakeBackend
	started chan struct{}
}

func (b *blockingGrepBackend) Grep(ctx context.Context, _, _ string, _ int) ([]client.SearchResult, error) {
	close(b.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestNotificationsCancelledUnblocksBlockedWriteAndRMNullRecursive(t *testing.T) {
	// 1. notifications/cancelled cancels an in-flight request while preserving FIFO execution of subsequent requests.
	bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srv, err := NewWithConfig(Config{Backend: bg})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	inR, inW := io.Pipe()
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(context.Background(), inR, &out)
	}()

	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"slow"}}}`+"\n")
	select {
	case <-bg.started:
	case <-time.After(time.Second):
		t.Fatal("in-flight grep did not start")
	}
	_, _ = io.WriteString(inW,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":42,"reason":"user abort"}}`+"\n"+
			`{"jsonrpc":"2.0","id":43,"method":"ping"}`+"\n",
	)
	_ = inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("Serve: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d responses, want 2: %q", len(lines), out.String())
	}

	// 2. Blocked stdout write unblocks promptly when Serve ctx is canceled.
	prIn, pwIn := io.Pipe()
	bwOut := &blockingWriteSink{started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(func() {
		close(bwOut.release)
		_ = pwIn.Close()
		_ = prIn.Close()
	})
	ctx, cancel := context.WithCancel(context.Background())
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- srv.Serve(ctx, prIn, bwOut)
	}()
	_, _ = io.WriteString(pwIn, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n")
	select {
	case <-bwOut.started:
	case <-time.After(time.Second):
		t.Fatal("Serve did not enter stdout Write before timeout")
	}
	cancel()
	select {
	case err := <-writeDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked stdout Serve err = %v, want context.Canceled", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Serve did not unblock on ctx cancel while stdout write was blocked")
	}

	// 3. drive9_rm rejects explicit recursive:null; drive9_ls bounds output with limit; drive9_read checks lookahead byte.
	fb := newFakeBackend()
	fb.files["/a.txt"] = []byte("a")
	fb.files["/b.txt"] = []byte("b")
	fb.files["/c.txt"] = []byte("c")
	fb.files["/badcont.bin"] = []byte{0x41, 0xc2, 0x41}
	srv2, err := NewWithConfig(Config{Backend: fb, MaxReadBytes: HardMaxReadBytes})
	if err != nil {
		t.Fatalf("NewWithConfig srv2: %v", err)
	}
	resps := roundTrip(t, srv2,
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_rm","arguments":{"path":"/a.txt","recursive":null}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_ls","arguments":{"path":"/","limit":2}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/badcont.bin","max_bytes":2}}}`,
	)
	if resps[0].Error == nil || resps[0].Error.Code != ErrCodeInvalidParams {
		t.Fatalf("rm recursive:null = %+v, want InvalidParams", resps[0].Error)
	}
	if _, ok := fb.files["/a.txt"]; !ok {
		t.Fatal("/a.txt was deleted despite recursive:null InvalidParams")
	}
	lsTR := decodeToolResult(t, resps[1])
	if lsTR.IsError || !strings.Contains(lsTR.Content[0].Text, `"truncated": true`) {
		t.Fatalf("bounded ls result = %+v, want truncated=true", lsTR)
	}
	readBadTR := decodeToolResult(t, resps[2])
	if !readBadTR.IsError || !strings.Contains(readBadTR.Content[0].Text, "UTF-8") {
		t.Fatalf("bad lookahead read = %+v, want UTF-8 rejection", readBadTR)
	}

	// 4. Batch response budget rejects trailing items with correlated IDs without dropping executed mutations or executing rejected mutations.
	fb.files["/chunk.txt"] = bytes.Repeat([]byte("x"), 4*1024*1024)
	var batchItems []map[string]any
	for i := 1; i <= 7; i++ {
		batchItems = append(batchItems, map[string]any{
			"jsonrpc": "2.0",
			"id":      i,
			"method":  "tools/call",
			"params":  map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/chunk.txt", "max_bytes": 4 * 1024 * 1024}},
		})
	}
	batchItems = append(batchItems, map[string]any{
		"jsonrpc": "2.0",
		"id":      99,
		"method":  "tools/call",
		"params":  map[string]any{"name": "drive9_write", "arguments": map[string]any{"path": "/must-not-run.txt", "content": "nope"}},
	})
	batchRaw, _ := json.Marshal(batchItems)
	var batchBuf bytes.Buffer
	if err := srv2.Serve(context.Background(), bytes.NewReader(append(batchRaw, '\n')), &batchBuf); err != nil {
		t.Fatalf("Serve large batch: %v", err)
	}
	var batchResps []Response
	if err := json.Unmarshal(bytes.TrimSpace(batchBuf.Bytes()), &batchResps); err != nil {
		t.Fatalf("unmarshal large batch response: %v", err)
	}
	if len(batchResps) != 8 {
		t.Fatalf("got %d batch responses, want 8", len(batchResps))
	}
	lastResp := batchResps[len(batchResps)-1]
	if string(lastResp.ID) != "99" || lastResp.Error == nil || lastResp.Error.Code != ErrCodeInvalidRequest || !strings.Contains(lastResp.Error.Message, "budget") {
		t.Fatalf("trailing over-budget item = %+v, want id=99 InvalidRequest budget error", lastResp)
	}
	if _, exists := fb.files["/must-not-run.txt"]; exists {
		t.Fatal("over-budget trailing write mutation was executed")
	}
}

func TestClientBackendListBoundsPagesAndClearDescriptionPreconditions(t *testing.T) {
	var (
		mu              sync.Mutex
		page2Requested  bool
		liveRev         int64 = 3
		liveRes               = "inode-initial"
		liveDesc              = "old-desc"
		simulateReplace bool
		gotExpRev       string
		gotExpRes       string
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodGet && q.Has("list"):
			if q.Get("after") != "" {
				mu.Lock()
				page2Requested = true
				mu.Unlock()
				http.Error(w, "unexpected second page fetch", http.StatusInternalServerError)
				return
			}
			if q.Get("limit") == "" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "directory too large; paginate"})
				return
			}
			entries := make([]client.FileInfo, DefaultMaxListEntries+1)
			for i := range entries {
				entries[i] = client.FileInfo{Name: fmt.Sprintf("f-%04d.txt", i), Size: 1}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": entries,
				"next":    "cursor-page-2",
			})

		case r.Method == http.MethodPut:
			w.Header().Set("Content-Type", "application/json")
			mu.Lock()
			rev, res := liveRev, liveRes
			if simulateReplace {
				// Simulate another writer deleting and recreating the path at rev=1 with a new inode & description
				// right after our PUT committed and before our follow-up setmeta arrives.
				liveRev = 1
				liveRes = "inode-replacement"
				liveDesc = "replacement-must-survive"
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": rev, "resource_id": res})

		case r.Method == http.MethodPost && q.Has("setmeta"):
			expRev := r.Header.Get("X-Dat9-Expected-Revision")
			if expRev == "0" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid X-Dat9-Expected-Revision header"})
				return
			}
			expRes := r.Header.Get("X-Dat9-Expected-Resource")
			var req struct {
				Description *string `json:"description"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			gotExpRev = expRev
			gotExpRes = expRes
			conflict := (expRes != "" && expRes != liveRes) || (expRev != "" && expRev != fmt.Sprintf("%d", liveRev))
			if !conflict && req.Description != nil {
				liveDesc = *req.Description
			}
			mu.Unlock()
			if conflict {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "revision conflict"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": liveRev})

		default:
			http.Error(w, "unexpected", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(ts.Close)

	cli := client.New(ts.URL, "placeholder-key")
	cli.Warm(context.Background())
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	srv, err := NewWithConfig(Config{Backend: be})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// 1. Bounded directory listing stops after DefaultMaxListEntries+1 without fetching cursor-page-2.
	lsResps := roundTrip(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_ls","arguments":{"path":"/big"}}}`)
	lsTR := decodeToolResult(t, lsResps[0])
	if lsTR.IsError {
		t.Fatalf("bounded ls failed: %+v", lsTR)
	}
	var lsOut struct {
		Entries   []client.FileInfo `json:"entries"`
		Truncated bool              `json:"truncated"`
	}
	if err := json.Unmarshal([]byte(lsTR.Content[0].Text), &lsOut); err != nil {
		t.Fatalf("decode ls output: %v", err)
	}
	mu.Lock()
	askedPage2 := page2Requested
	mu.Unlock()
	if askedPage2 || !lsOut.Truncated || len(lsOut.Entries) != DefaultMaxListEntries {
		t.Fatalf("bounded ls: askedPage2=%v truncated=%v len=%d, want false/true/%d", askedPage2, lsOut.Truncated, len(lsOut.Entries), DefaultMaxListEntries)
	}

	// 2. Uncontested clear-description sends X-Dat9-Expected-Revision and X-Dat9-Expected-Resource.
	writeResps := roundTrip(t, srv, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/doc.md","content":"v1","description":""}}}`)
	if tr := decodeToolResult(t, writeResps[0]); tr.IsError {
		t.Fatalf("uncontested clear write failed: %+v", tr)
	}
	mu.Lock()
	if gotExpRev != "3" || gotExpRes != "inode-initial" || liveDesc != "" {
		t.Fatalf("uncontested setmeta headers/state: expRev=%q expRes=%q desc=%q", gotExpRev, gotExpRes, liveDesc)
	}
	simulateReplace = true
	mu.Unlock()

	// 3. Concurrent replacement between PUT and setmeta returns conflict and preserves replacement file's description.
	raceResps := roundTrip(t, srv, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/doc.md","content":"v2","description":""}}}`)
	raceTR := decodeToolResult(t, raceResps[0])
	if !raceTR.IsError || !strings.Contains(raceTR.Content[0].Text, "clearing description failed") {
		t.Fatalf("expected conflict error when replacement file occupied path, got %+v", raceTR)
	}
	mu.Lock()
	preserved := liveDesc
	mu.Unlock()
	if preserved != "replacement-must-survive" {
		t.Fatalf("replacement file description was wiped: got %q", preserved)
	}
}
