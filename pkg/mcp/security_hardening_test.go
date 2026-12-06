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
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

type blockingWriteSink struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (b *blockingWriteSink) Write(p []byte) (int, error) {
	b.once.Do(func() {
		close(b.started)
	})
	<-b.release
	return len(p), nil
}

func TestServeBoundedPendingQueueCountAndBytes(t *testing.T) {
	// 1. Frame-count bound while an active request is blocked in backend execution.
	bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srv, err := NewWithConfig(Config{Backend: bg})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	inR, inW := io.Pipe()
	var out bytes.Buffer
	serveCtx, serveCancel := context.WithCancel(context.Background())
	defer serveCancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(serveCtx, inR, &out)
	}()

	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hold"}}}`+"\n")
	select {
	case <-bg.started:
	case <-time.After(time.Second):
		t.Fatal("initial blocking grep did not start")
	}

	// Each frame is 80 KiB (> 64 KiB bufio buffer) so unbuffered io.Pipe exerts
	// deterministic backpressure once queue + lineCh capacity is full.
	pad := strings.Repeat("p", 80*1024)
	const totalPings = 28
	var writtenPings atomic.Int64
	writerDone := make(chan error, 1)
	go func() {
		for i := 1; i <= totalPings; i++ {
			line := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping","params":{"pad":%q}}`+"\n", i, pad)
			if _, werr := io.WriteString(inW, line); werr != nil {
				writerDone <- werr
				return
			}
			writtenPings.Store(int64(i))
		}
		_ = inW.Close()
		writerDone <- nil
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.queuedFrames.Load() == maxQueuedFrames {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.queuedFrames.Load(); got != maxQueuedFrames {
		t.Fatalf("queuedFrames = %d, want exact cap %d", got, maxQueuedFrames)
	}
	// Verify writer stays blocked and cannot push all 28 frames while request #0 is held.
	time.Sleep(25 * time.Millisecond)
	if got := srv.queuedFrames.Load(); got > maxQueuedFrames {
		t.Fatalf("queuedFrames exceeded cap: %d > %d", got, maxQueuedFrames)
	}
	if gotWritten := writtenPings.Load(); gotWritten >= totalPings {
		t.Fatalf("writer pushed all %d frames despite blocked request (got %d)", totalPings, gotWritten)
	}

	// Cancel only request #0? Even better: writer is mid-stream, so release request #0 via cancelInflight(0)
	// to let all 28 pipelined pings drain in exact FIFO order!
	srv.cancelInflight(json.RawMessage("0"))
	if werr := <-writerDone; werr != nil {
		t.Fatalf("pipelined writer error: %v", werr)
	}
	if serr := <-serveDone; serr != nil {
		t.Fatalf("Serve error: %v", serr)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != totalPings+1 {
		t.Fatalf("got %d responses, want %d", len(lines), totalPings+1)
	}
	for i := 0; i <= totalPings; i++ {
		var r Response
		if err := json.Unmarshal([]byte(lines[i]), &r); err != nil {
			t.Fatalf("decode response[%d]: %v", i, err)
		}
		if string(r.ID) != fmt.Sprintf("%d", i) {
			t.Fatalf("response[%d] id = %s, want %d (FIFO violated)", i, r.ID, i)
		}
	}

	// 2. Byte bound while stdout is blocked (fewer than maxQueuedFrames large frames).
	fb := newFakeBackend()
	srvBytes, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig srvBytes: %v", err)
	}
	bInR, bInW := io.Pipe()
	bOutR, bOutW := io.Pipe()
	bDone := make(chan error, 1)
	go func() {
		defer func() { _ = bOutW.Close() }()
		bDone <- srvBytes.Serve(context.Background(), bInR, bOutW)
	}()

	bigPad := strings.Repeat("b", 2500*1024) // ~2.5 MiB per frame; 2 queued frames (~5 MiB) cross maxQueuedBytes (4 MiB).
	var bigWritten atomic.Int64
	bigWriterDone := make(chan struct{})
	go func() {
		defer close(bigWriterDone)
		// Frame 1 executes and blocks writing its response to bOutW.
		_, _ = io.WriteString(bInW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n")
		for i := 2; i <= 10; i++ {
			line := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping","params":{"pad":%q}}`+"\n", i, bigPad)
			if _, werr := io.WriteString(bInW, line); werr != nil {
				return
			}
			bigWritten.Store(int64(i))
		}
		_ = bInW.Close()
	}()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srvBytes.queuedBytes.Load() >= maxQueuedBytes {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if qf := srvBytes.queuedFrames.Load(); qf >= maxQueuedFrames || qf == 0 {
		t.Fatalf("expected byte cap to trigger before frame cap: queuedFrames=%d queuedBytes=%d", qf, srvBytes.queuedBytes.Load())
	}
	time.Sleep(25 * time.Millisecond)
	if got := bigWritten.Load(); got >= 10 {
		t.Fatalf("expected byte backpressure while stdout blocked, but writer reached frame %d", got)
	}

	// Drain stdout so all 10 frames finish cleanly.
	var drained bytes.Buffer
	_, _ = io.Copy(&drained, bOutR)
	<-bigWriterDone
	if err := <-bDone; err != nil {
		t.Fatalf("Serve byte-bound: %v", err)
	}
	if gotLines := strings.Split(strings.TrimSpace(drained.String()), "\n"); len(gotLines) != 10 {
		t.Fatalf("drained %d lines, want 10", len(gotLines))
	}
}

func TestImmediateAndQueuedRequestCancellation(t *testing.T) {
	// 1. Request immediately followed by notifications/cancelled under GOMAXPROCS=1 (30 runs).
	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)

	for iter := 0; iter < 30; iter++ {
		fb := newFakeBackend()
		srv, err := NewWithConfig(Config{Backend: fb})
		if err != nil {
			t.Fatalf("NewWithConfig: %v", err)
		}
		inR, inW := io.Pipe()
		var out bytes.Buffer
		done := make(chan error, 1)
		go func() {
			done <- srv.Serve(context.Background(), inR, &out)
		}()

		burst := strings.Join([]string{
			`{"jsonrpc":"2.0","id":101,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/immediate-never.txt","content":"bad"}}}`,
			`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":101,"reason":"immediate"}}`,
			`{"jsonrpc":"2.0","id":102,"method":"ping"}`,
		}, "\n") + "\n"
		_, _ = io.WriteString(inW, burst)
		_ = inW.Close()

		if err := <-done; err != nil {
			t.Fatalf("iter %d Serve: %v", iter, err)
		}
		if _, exists := fb.files["/immediate-never.txt"]; exists {
			t.Fatalf("iter %d: immediate cancelled write still executed", iter)
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("iter %d: got %d responses, want 2: %q", iter, len(lines), out.String())
		}
		var r0, r1 Response
		_ = json.Unmarshal([]byte(lines[0]), &r0)
		_ = json.Unmarshal([]byte(lines[1]), &r1)
		if string(r0.ID) != "101" || r0.Error == nil || string(r1.ID) != "102" || r1.Error != nil {
			t.Fatalf("iter %d unexpected responses: r0=%+v r1=%+v", iter, r0, r1)
		}
	}

	// 2. Queued request cancelled while an earlier request is active; plus ID reuse after cancel.
	runtime.GOMAXPROCS(prevProcs)
	bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srvQ, err := NewWithConfig(Config{Backend: bg})
	if err != nil {
		t.Fatalf("NewWithConfig srvQ: %v", err)
	}
	inR, inW := io.Pipe()
	var outQ bytes.Buffer
	doneQ := make(chan error, 1)
	go func() {
		doneQ <- srvQ.Serve(context.Background(), inR, &outQ)
	}()

	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":201,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hold"}}}`+"\n")
	select {
	case <-bg.started:
	case <-time.After(time.Second):
		t.Fatal("active grep did not start")
	}

	// Queue write id=202, cancel id=202 while still queued, then reuse id=202 for a valid ping, then cancel active id=201.
	_, _ = io.WriteString(inW, strings.Join([]string{
		`{"jsonrpc":"2.0","id":202,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/queued-never.txt","content":"bad"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":202,"reason":"cancel queued write"}}`,
		`{"jsonrpc":"2.0","id":202,"method":"ping"}`,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":201,"reason":"unblock head"}}`,
	}, "\n")+"\n")
	_ = inW.Close()

	if err := <-doneQ; err != nil {
		t.Fatalf("Serve queued cancel: %v", err)
	}
	bg.mu.Lock()
	_, queuedWrote := bg.files["/queued-never.txt"]
	bg.mu.Unlock()
	if queuedWrote {
		t.Fatal("queued cancelled write still executed after head request finished")
	}
	qLines := strings.Split(strings.TrimSpace(outQ.String()), "\n")
	if len(qLines) != 3 {
		t.Fatalf("got %d responses, want 3: %q", len(qLines), outQ.String())
	}
	var qr1, qr2 Response
	_ = json.Unmarshal([]byte(qLines[1]), &qr1)
	_ = json.Unmarshal([]byte(qLines[2]), &qr2)
	if qr1.Error == nil || !strings.Contains(qr1.Error.Message, "canceled") {
		t.Fatalf("cancelled queued write response = %+v, want canceled error", qr1)
	}
	if qr2.Error != nil {
		t.Fatalf("subsequent request reusing id=202 was erroneously cancelled: %+v", qr2)
	}
}

func TestBatchStrict28MiBBudgetEscapingOversizedIDAndManyRejects(t *testing.T) {
	fb := newFakeBackend()
	// 4 MiB of NUL bytes expands 7x under double-JSON encoding (> 28 MiB even for 1 item).
	fb.files["/zeros.txt"] = bytes.Repeat([]byte{0x00}, 4*1024*1024)
	// 4 MiB of quotes/newlines expands to ~12 MiB under double-JSON encoding.
	fb.files["/quotes.txt"] = bytes.Repeat([]byte("\"\n"), 2*1024*1024)

	srv, err := NewWithConfig(Config{Backend: fb, MaxReadBytes: HardMaxReadBytes})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// 1. Single 4 MiB NUL read stays <= maxFrameBytes by returning a compact error response.
	var singleBuf bytes.Buffer
	singleReq := `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/zeros.txt","max_bytes":4194304}}}` + "\n"
	if err := srv.Serve(context.Background(), strings.NewReader(singleReq), &singleBuf); err != nil {
		t.Fatalf("Serve single zeros: %v", err)
	}
	if singleBuf.Len() > maxFrameBytes {
		t.Fatalf("single response bytes = %d, exceeds maxFrameBytes %d", singleBuf.Len(), maxFrameBytes)
	}
	var singleResp Response
	if err := json.Unmarshal(bytes.TrimSpace(singleBuf.Bytes()), &singleResp); err != nil || singleResp.Error == nil || string(singleResp.ID) != "7" {
		t.Fatalf("single oversized control-char response = %+v (err=%v), want id=7 error", singleResp, err)
	}

	// 2. Batch with double-escaped 4 MiB quote reads + oversized string ID + valid 3 KiB ID + trailing write.
	hugeID := strings.Repeat("x", 100*1024)
	validLongID := strings.Repeat("v", 3000)
	escapedBatch := []map[string]any{
		{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/quotes.txt", "max_bytes": 4 * 1024 * 1024}}},
		{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/quotes.txt", "max_bytes": 4 * 1024 * 1024}}},
		{"jsonrpc": "2.0", "id": validLongID, "method": "tools/call", "params": map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/quotes.txt", "max_bytes": 4 * 1024 * 1024}}},
		{"jsonrpc": "2.0", "id": hugeID, "method": "ping"},
		{"jsonrpc": "2.0", "id": 99, "method": "tools/call", "params": map[string]any{"name": "drive9_write", "arguments": map[string]any{"path": "/never-escaped.txt", "content": "nope"}}},
	}
	rawEscBatch, _ := json.Marshal(escapedBatch)
	var escBuf bytes.Buffer
	if err := srv.Serve(context.Background(), bytes.NewReader(append(rawEscBatch, '\n')), &escBuf); err != nil {
		t.Fatalf("Serve escaped batch: %v", err)
	}
	if escBuf.Len() > maxFrameBytes {
		t.Fatalf("escaped batch output = %d bytes, exceeds 28 MiB (%d)", escBuf.Len(), maxFrameBytes)
	}
	var escResps []Response
	if err := json.Unmarshal(bytes.TrimSpace(escBuf.Bytes()), &escResps); err != nil || len(escResps) != 5 {
		t.Fatalf("decode escaped batch resps (len=%d): %v", len(escResps), err)
	}
	// Each /quotes.txt read marshals to ~14.0002 MiB (8 MiB from \" -> \\\" plus 6 MiB from \n -> \\n),
	// so r0 (~14 MiB) fits while r0 + r1 + trailing rejections (~28.004 MiB) exceeds 28 MiB and must reject r1!
	if escResps[0].Error != nil {
		t.Fatalf("first 14 MiB escaped read should fit in 28 MiB: r0=%+v", escResps[0].Error)
	}
	if escResps[1].Error == nil || escResps[1].Error.Code != ErrCodeInvalidRequest {
		t.Fatalf("second 14 MiB escaped read would push batch past 28 MiB and must be rejected: r1=%+v", escResps[1])
	}
	var gotLongID string
	_ = json.Unmarshal(escResps[2].ID, &gotLongID)
	if gotLongID != validLongID || escResps[2].Error == nil || escResps[2].Error.Code != ErrCodeInvalidRequest {
		t.Fatalf("3rd 12 MiB read should be rejected over budget with preserved 3 KiB ID: idLen=%d err=%+v", len(gotLongID), escResps[2].Error)
	}
	if string(escResps[3].ID) != "null" || escResps[3].Error == nil || escResps[3].Error.Code != ErrCodeInvalidRequest {
		t.Fatalf("100 KiB request ID must be rejected with id=null: %+v", escResps[3])
	}
	if string(escResps[4].ID) != "99" || escResps[4].Error == nil || escResps[4].Error.Code != ErrCodeInvalidRequest {
		t.Fatalf("trailing write item must be rejected with id=99: %+v", escResps[4])
	}
	if _, exists := fb.files["/never-escaped.txt"]; exists {
		t.Fatal("over-budget write in escaped batch was executed")
	}

	// 3. Maximum 1024-item batch with ~1022 rejected items still stays strictly <= 28 MiB.
	manyItems := make([]map[string]any, 0, maxBatchItems)
	manyItems = append(manyItems,
		map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/quotes.txt", "max_bytes": 4 * 1024 * 1024}}},
		map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/quotes.txt", "max_bytes": 4 * 1024 * 1024}}},
	)
	for i := 3; i < maxBatchItems; i++ {
		manyItems = append(manyItems, map[string]any{"jsonrpc": "2.0", "id": i, "method": "ping"})
	}
	manyItems = append(manyItems, map[string]any{
		"jsonrpc": "2.0",
		"id":      maxBatchItems,
		"method":  "tools/call",
		"params":  map[string]any{"name": "drive9_write", "arguments": map[string]any{"path": "/never-1024.txt", "content": "nope"}},
	})
	rawMany, _ := json.Marshal(manyItems)
	var manyBuf bytes.Buffer
	if err := srv.Serve(context.Background(), bytes.NewReader(append(rawMany, '\n')), &manyBuf); err != nil {
		t.Fatalf("Serve 1024-item batch: %v", err)
	}
	if manyBuf.Len() > maxFrameBytes {
		t.Fatalf("1024-item batch output = %d bytes, exceeds 28 MiB (%d)", manyBuf.Len(), maxFrameBytes)
	}
	var manyResps []Response
	if err := json.Unmarshal(bytes.TrimSpace(manyBuf.Bytes()), &manyResps); err != nil || len(manyResps) != maxBatchItems {
		t.Fatalf("decode 1024-item batch resps (len=%d): %v", len(manyResps), err)
	}
	if _, exists := fb.files["/never-1024.txt"]; exists {
		t.Fatal("trailing write in 1024-item batch was executed")
	}

	// 4. Batch with > maxBatchItems (1025 items) is rejected up front without executing item 0.
	overItems := make([]map[string]any, maxBatchItems+1)
	overItems[0] = map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "drive9_write", "arguments": map[string]any{"path": "/never-1025.txt", "content": "nope"}},
	}
	for i := 1; i <= maxBatchItems; i++ {
		overItems[i] = map[string]any{"jsonrpc": "2.0", "id": i + 1, "method": "ping"}
	}
	rawOver, _ := json.Marshal(overItems)
	var overBuf bytes.Buffer
	if err := srv.Serve(context.Background(), bytes.NewReader(append(rawOver, '\n')), &overBuf); err != nil {
		t.Fatalf("Serve 1025-item batch: %v", err)
	}
	if overBuf.Len() > 512 {
		t.Fatalf("1025-item rejection output = %d bytes, want compact error", overBuf.Len())
	}
	var overResp Response
	if err := json.Unmarshal(bytes.TrimSpace(overBuf.Bytes()), &overResp); err != nil || overResp.Error == nil || overResp.Error.Code != ErrCodeInvalidRequest {
		t.Fatalf("1025-item batch response = %+v (err=%v), want InvalidRequest", overResp, err)
	}
	if _, exists := fb.files["/never-1025.txt"]; exists {
		t.Fatal("item 0 write executed in >maxBatchItems batch")
	}
}

func TestClearDescriptionAbortsWithoutSetMetaWhenPreconditionsMissing(t *testing.T) {
	var (
		putCount     atomic.Int64
		setmetaCalls atomic.Int64
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPut:
			n := putCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				// Missing resource_id.
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 7})
				return
			}
			// Missing revision.
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "resource_id": "inode-8"})
		case r.Method == http.MethodPost && q.Has("setmeta"):
			setmetaCalls.Add(1)
			w.WriteHeader(http.StatusOK)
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

	empty := ""
	for i := 1; i <= 2; i++ {
		err := be.Write(context.Background(), "/legacy.md", []byte("payload"), nil, &empty)
		if err == nil || !strings.Contains(err.Error(), "content written") || !strings.Contains(err.Error(), "missing revision or resource_id") {
			t.Fatalf("attempt %d err = %v, want explicit content-written precondition abort", i, err)
		}
	}
	if got := putCount.Load(); got != 2 {
		t.Fatalf("putCount = %d, want 2", got)
	}
	if got := setmetaCalls.Load(); got != 0 {
		t.Fatalf("unconditional setmeta was sent %d times despite missing write preconditions", got)
	}
}

func TestSanitizeBackendErrorDNSSocketFlattenAndShortHostBoundary(t *testing.T) {
	cli := client.New("http://fs:8080", "placeholder-key")
	be, err := NewClientBackend(cli)
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	srv, err := NewWithConfig(Config{Backend: be, RootPrefix: "/tenant-a"})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	// 1. Go's net.newDNSError flattens UDP socket local->resolver IP:port into DNSError.Err.
	dnsTimeout := &url.Error{
		Op:  "Get",
		URL: "http://fs:8080/v1/fs/tenant-a/secret.txt",
		Err: &net.OpError{
			Op:  "dial",
			Net: "tcp",
			Err: &net.DNSError{
				Err:       "read udp 10.0.1.25:53214->10.96.0.10:53: i/o timeout",
				Name:      "db9.corp.internal",
				Server:    "10.96.0.10:53",
				IsTimeout: true,
			},
		},
	}
	gotTimeout := srv.formatBackendError("read /secret.txt", dnsTimeout).Content[0].Text
	for _, secret := range []string{"10.0.1.25", "53214", "10.96.0.10", ":53", "db9.corp.internal", "fs:8080", "tenant-a"} {
		if strings.Contains(gotTimeout, secret) {
			t.Fatalf("DNS timeout leaked %q in %q", secret, gotTimeout)
		}
	}
	if !strings.Contains(gotTimeout, "dns lookup: i/o timeout") {
		t.Fatalf("gotTimeout = %q, want safe 'dns lookup: i/o timeout'", gotTimeout)
	}

	dnsSocketFail := &net.DNSError{
		Err:    "read udp 10.0.1.25:53214->10.96.0.10:53: connection refused",
		Name:   "db9.corp.internal",
		Server: "10.96.0.10:53",
	}
	gotFail := srv.formatBackendError("stat /secret.txt", dnsSocketFail).Content[0].Text
	for _, secret := range []string{"10.0.1.25", "53214", "10.96.0.10", "db9.corp.internal"} {
		if strings.Contains(gotFail, secret) {
			t.Fatalf("DNS socket error leaked %q in %q", secret, gotFail)
		}
	}
	if !strings.Contains(gotFail, "dns lookup: lookup failed") {
		t.Fatalf("gotFail = %q, want safe 'dns lookup: lookup failed'", gotFail)
	}

	// 2. Short hostname "fs" in http://fs:8080 must redact standalone "fs"/"fs:8080" without corrupting "offset" or "filesystem".
	wordErr := errors.New("dial fs:8080 (host fs): invalid offset in filesystem")
	gotWord := srv.formatBackendError("read /doc.txt", wordErr).Content[0].Text
	if strings.Contains(gotWord, "fs:8080") || strings.Contains(gotWord, "host fs") {
		t.Fatalf("short host was not redacted: %q", gotWord)
	}
	if !strings.Contains(gotWord, "invalid offset in filesystem") {
		t.Fatalf("short host redaction mangled English words: %q", gotWord)
	}

	// 3. --root containing backend hostname strips full root first; OpError wrapping TLS HostnameError strips peer IP;
	// uppercase HTTPS:// and IPv6 literal URLs are redacted cleanly.
	cliHostRoot := client.New("https://files.example.test", "placeholder-key")
	beHostRoot, _ := NewClientBackend(cliHostRoot)
	srvHostRoot, _ := NewWithConfig(Config{Backend: beHostRoot, RootPrefix: "/files.example.test/private"})
	rootMsg := srvHostRoot.formatBackendError("read /report.txt", errors.New("not found: /files.example.test/private/report.txt")).Content[0].Text
	if strings.Contains(rootMsg, "private") || !strings.Contains(rootMsg, "/report.txt") {
		t.Fatalf("root containing backend hostname was not stripped cleanly: %q", rootMsg)
	}

	tlsPeerErr := &url.Error{
		Op:  "Get",
		URL: "https://files.example.test/v1/fs/report.txt",
		Err: &net.OpError{
			Op:   "remote error",
			Net:  "tcp",
			Addr: &net.TCPAddr{IP: net.ParseIP("10.2.3.4"), Port: 443},
			Err:  x509.HostnameError{Host: "files.example.test"},
		},
	}
	gotTLS := srvHostRoot.formatBackendError("read /report.txt", tlsPeerErr).Content[0].Text
	if strings.Contains(gotTLS, "10.2.3.4") || !strings.Contains(gotTLS, "tls certificate hostname mismatch") {
		t.Fatalf("TLS peer OpError leaked peer address or lost category: %q", gotTLS)
	}

	ipv6AndCase := errors.New("upstream [HTTPS://Other.Internal/secret?k=1] via https://[fd00::2]:9443/private/object failed")
	gotURL := srvHostRoot.formatBackendError("read /report.txt", ipv6AndCase).Content[0].Text
	for _, secret := range []string{"Other.Internal", "secret", "fd00::2", "9443", "/private/object"} {
		if strings.Contains(gotURL, secret) {
			t.Fatalf("case-insensitive / IPv6 URL leaked %q in %q", secret, gotURL)
		}
	}
	if !strings.Contains(gotURL, "[[redacted-url]]") {
		t.Fatalf("outer bracket punctuation was not preserved: %q", gotURL)
	}
}

func TestProtocolEdgeCasesEOFCancelIDBearingCancelUint64IDAndOversizedBareLS(t *testing.T) {
	// 1. notifications/cancelled on final EOF line without trailing '\n' still cancels active request.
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
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":9223372036854775808,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"eof"}}}`+"\n")
	<-bg.started
	// No trailing newline before EOF, and requestId > math.MaxInt64!
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9223372036854775808}}`)
	_ = inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("Serve EOF cancel: %v", err)
	}
	var eofResp Response
	if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &eofResp); err != nil || string(eofResp.ID) != "9223372036854775808" {
		t.Fatalf("uint64 ID / EOF cancel response = %q (err=%v)", out.String(), err)
	}

	// 2. notifications/cancelled with an id must return InvalidRequest (-32600).
	idCancelResps := roundTrip(t, srv, `{"jsonrpc":"2.0","id":55,"method":"notifications/cancelled","params":{"requestId":1}}`)
	if idCancelResps[0].Error == nil || idCancelResps[0].Error.Code != ErrCodeInvalidRequest || string(idCancelResps[0].ID) != "55" {
		t.Fatalf("ID-bearing notifications/cancelled = %+v, want id=55 InvalidRequest", idCancelResps[0])
	}

	// 3. drive9_ls with small limit succeeds via paged fallback when bare ?list=1 HTTP 200 exceeds 8 MiB.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		if q.Get("limit") == "" {
			// Stream > 8 MiB HTTP 200 JSON body on bare ?list=1.
			_, _ = io.WriteString(w, `{"entries":[{"name":"`)
			chunk := strings.Repeat("a", 64*1024)
			for written := 0; written <= maxListResponseBytes; written += len(chunk) {
				if _, werr := io.WriteString(w, chunk); werr != nil {
					return
				}
			}
			_, _ = io.WriteString(w, `"}]}`)
			return
		}
		if q.Get("limit") != "3" {
			http.Error(w, "unexpected limit="+q.Get("limit"), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"entries": []client.FileInfo{{Name: "1.txt"}, {Name: "2.txt"}, {Name: "3.txt"}},
			"next":    "3.txt",
		})
	}))
	t.Cleanup(ts.Close)

	beLS, err := NewClientBackend(client.New(ts.URL, "placeholder-key"))
	if err != nil {
		t.Fatalf("NewClientBackend: %v", err)
	}
	srvLS, err := NewWithConfig(Config{Backend: beLS})
	if err != nil {
		t.Fatalf("NewWithConfig srvLS: %v", err)
	}
	lsResps := roundTrip(t, srvLS, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_ls","arguments":{"path":"/","limit":2}}}`)
	lsTR := decodeToolResult(t, lsResps[0])
	if lsTR.IsError || !strings.Contains(lsTR.Content[0].Text, `"truncated": true`) || strings.Contains(lsTR.Content[0].Text, "3.txt") {
		t.Fatalf("oversized bare 200 ls fallback failed: %+v", lsTR)
	}
}
