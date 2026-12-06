package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestMutationBudgetDerivedFromToolRegistry(t *testing.T) {
	for i := range toolRegistry {
		spec := &toolRegistry[i]
		if !spec.readOnly && spec.receiptBound == nil {
			t.Fatalf("mutating tool %q in toolRegistry is missing receiptBound; batch budget protection would silently treat it as read-only", spec.name)
		}
		if spec.readOnly && spec.receiptBound != nil {
			t.Fatalf("read-only tool %q unexpectedly defines receiptBound", spec.name)
		}
	}
}

func TestClearDescriptionRejectedBeforeWriteAgainstLegacyServer(t *testing.T) {
	var (
		putCount         atomic.Int64
		setmetaMutations atomic.Int64
		probeCalls       atomic.Int64
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("setmeta"):
			// Exact pre-PR origin/main handleSetMeta order: checks empty body BEFORE
			// reading X-Dat9-Expected-Revision, returning "nothing to update...".
			var body struct {
				Tags        map[string]string `json:"tags"`
				Description *string           `json:"description"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Tags == nil && body.Description == nil {
				probeCalls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"error": "nothing to update: provide tags and/or description",
				})
				return
			}
			setmetaMutations.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPut:
			putCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 1})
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
	err = be.Write(context.Background(), "/legacy-clear.md", []byte("must-not-land"), nil, &empty)
	if !errors.Is(err, client.ErrConditionalSetMetaUnsupported) {
		t.Fatalf("Write(description=\"\") err = %v, want ErrConditionalSetMetaUnsupported", err)
	}
	if putCount.Load() != 0 || setmetaMutations.Load() != 0 || probeCalls.Load() != 1 {
		t.Fatalf("legacy preflight leaked mutation: putCount=%d setmetaMutations=%d probeCalls=%d", putCount.Load(), setmetaMutations.Load(), probeCalls.Load())
	}

	// Ordinary writes (omitted description or non-empty description) remain unaffected.
	nonEmpty := "kept note"
	if err := be.Write(context.Background(), "/ok1.md", []byte("a"), nil, nil); err != nil {
		t.Fatalf("Write(nil description): %v", err)
	}
	if err := be.Write(context.Background(), "/ok2.md", []byte("b"), nil, &nonEmpty); err != nil {
		t.Fatalf("Write(non-empty description): %v", err)
	}
	if putCount.Load() != 2 {
		t.Fatalf("putCount = %d, want 2", putCount.Load())
	}
}

func TestExtentLayoutWriteClearDescriptionAllBranchesAndMissingReceipts(t *testing.T) {
	var (
		mu             sync.Mutex
		gotRevByPath   = map[string]string{}
		gotResByPath   = map[string]string{}
		setmetaByPath  = map[string]int{}
		truncHeadCount atomic.Int64
		missHeadCount  atomic.Int64
		goneHeadCount  atomic.Int64
	)

	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path == "/v1/status" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"inline_threshold": 65536})
			return
		}
		if r.Method == http.MethodPost && q.Has("setmeta") {
			if r.Header.Get("X-Dat9-Expected-Revision") == "0" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid X-Dat9-Expected-Revision header"})
				return
			}
			mu.Lock()
			setmetaByPath[r.URL.Path]++
			gotRevByPath[r.URL.Path] = r.Header.Get("X-Dat9-Expected-Revision")
			gotResByPath[r.URL.Path] = r.Header.Get("X-Dat9-Expected-Resource")
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "revision": 99})
			return
		}

		switch {
		// All existing extent targets reject classic direct PUT with sticky layout mismatch.
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/fs/ext-"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"code":  "extent_layout_mismatch",
				"error": "content layout mismatch: the file's layout is sticky for the life of the inode",
			})

		// 1. Small non-zero extent overwrite (/ext-small.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-small.bin":
			w.Header().Set("Content-Length", "16")
			w.Header().Set("X-Dat9-Revision", "4")
			w.Header().Set("X-Dat9-Resource-Id", "ext-small-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/initiate":
			var body struct {
				Path      string `json:"path"`
				TotalSize int64  `json:"total_size"`
				Layout    string `json:"layout"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.TotalSize <= 0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"code":  "zero_size_upload_unsupported",
					"error": "total_size must be positive",
				})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"upload_id": "up-ext-small",
				"part_size": 4194304,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-ext-small/presign-batch":
			var req struct {
				Blocks []client.ExtentDirtyBlock `json:"blocks"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			out := make([]client.ExtentWritePlanBlock, len(req.Blocks))
			for i, b := range req.Blocks {
				out[i] = client.ExtentWritePlanBlock{
					Chunk: b.Chunk, Off: b.Off, Size: b.Size, Checksum: b.Checksum,
					URL: ts.URL + "/s3/ext-block-1",
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"blocks": out})
		case r.Method == http.MethodPut && r.URL.Path == "/s3/ext-block-1":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-ext-small/complete":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":      "completed",
				"revision":    5,
				"resource_id": "ext-small-res",
			})

		// 2. Non-empty -> 0-byte extent truncate (/ext-trunc.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-trunc.bin":
			truncHeadCount.Add(1)
			w.Header().Set("Content-Length", "32")
			w.Header().Set("X-Dat9-Revision", "5")
			w.Header().Set("X-Dat9-Resource-Id", "ext-trunc-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/fs/ext-trunc.bin":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(client.ExtentWritePlan{UploadID: "up-ext-trunc", NewSize: 0})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-ext-trunc/complete":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":      "completed",
				"revision":    6,
				"resource_id": "ext-trunc-res",
			})

		// 3. Already-0-byte extent file overwritten with 0 bytes (/ext-zero-noop.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-zero-noop.bin":
			w.Header().Set("Content-Length", "0")
			w.Header().Set("X-Dat9-Revision", "7")
			w.Header().Set("X-Dat9-Resource-Id", "ext-zero-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)

		// 4. 0-byte extent create receipt carries identity (/ext-create-zero.bin).
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-create-zero.bin":
			// First HEAD in WriteStreamWithSummary sees sticky extent; second HEAD inside
			// fallbackZeroSizeExtentWrite sees 404 (concurrently removed) -> triggers ?create=1&layout=extent.
			if goneHeadCount.Add(1) == 1 {
				w.Header().Set("Content-Length", "0")
				w.Header().Set("X-Dat9-Revision", "1")
				w.Header().Set("X-Dat9-Resource-Id", "old-res")
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				w.WriteHeader(http.StatusOK)
				return
			}
			http.NotFound(w, r)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/fs/ext-create-zero.bin" && q.Get("create") == "1" && q.Get("layout") == "extent":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"revision":       1,
				"resource_id":    "ext-created-res-1",
				"content_layout": "extent",
			})

		// 5. Non-empty -> 0-byte PATCH where /complete omits revision/resource_id while follow-up
		// StatCtx returns a foreign writer's (Revision: 88, ResourceID: "foreign-writer-res").
		// Must FAIL CLOSED and NEVER impersonate the missing commit receipt with follow-up StatCtx!
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-missing-receipt.bin":
			n := missHeadCount.Add(1)
			if n <= 2 {
				w.Header().Set("Content-Length", "16")
				w.Header().Set("X-Dat9-Revision", "3")
				w.Header().Set("X-Dat9-Resource-Id", "orig-res")
				w.Header().Set("X-Dat9-Content-Layout", "extent")
				w.WriteHeader(http.StatusOK)
				return
			}
			// Post-commit follow-up StatCtx in TruncateExtentConditional observes a foreign writer!
			w.Header().Set("Content-Length", "0")
			w.Header().Set("X-Dat9-Revision", "88")
			w.Header().Set("X-Dat9-Resource-Id", "foreign-writer-res")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/fs/ext-missing-receipt.bin":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(client.ExtentWritePlan{UploadID: "up-miss", NewSize: 0})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/uploads/up-miss/complete":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "completed"})

		// 6. Already-0-byte extent file whose HEAD omits X-Dat9-Resource-Id: must fail closed.
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/ext-zero-nores.bin":
			w.Header().Set("Content-Length", "0")
			w.Header().Set("X-Dat9-Revision", "9")
			w.Header().Set("X-Dat9-Content-Layout", "extent")
			w.WriteHeader(http.StatusOK)

		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery, http.StatusNotFound)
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
	if err := be.Write(context.Background(), "/ext-small.bin", []byte("small-extent"), nil, &empty); err != nil {
		t.Fatalf("small extent Write(description=\"\"): %v", err)
	}
	if err := be.Write(context.Background(), "/ext-trunc.bin", nil, nil, &empty); err != nil {
		t.Fatalf("non-empty->0B extent Write(description=\"\"): %v", err)
	}
	if err := be.Write(context.Background(), "/ext-zero-noop.bin", nil, nil, &empty); err != nil {
		t.Fatalf("already-0B extent Write(description=\"\"): %v", err)
	}
	if err := be.Write(context.Background(), "/ext-create-zero.bin", nil, nil, &empty); err != nil {
		t.Fatalf("0B extent create Write(description=\"\"): %v", err)
	}

	// Verify exact CAS precondition headers on all 4 valid extent branches.
	wantPreconds := map[string][2]string{
		"/v1/fs/ext-small.bin":       {"5", "ext-small-res"},
		"/v1/fs/ext-trunc.bin":       {"6", "ext-trunc-res"},
		"/v1/fs/ext-zero-noop.bin":   {"7", "ext-zero-res"},
		"/v1/fs/ext-create-zero.bin": {"1", "ext-created-res-1"},
	}
	mu.Lock()
	for p, want := range wantPreconds {
		if setmetaByPath[p] != 1 || gotRevByPath[p] != want[0] || gotResByPath[p] != want[1] {
			mu.Unlock()
			t.Fatalf("%s: calls=%d rev=%q res=%q, want calls=1 rev=%q res=%q",
				p, setmetaByPath[p], gotRevByPath[p], gotResByPath[p], want[0], want[1])
		}
	}
	mu.Unlock()

	// Verify missing commit receipt NEVER impersonates via follow-up StatCtx.
	if err := be.Write(context.Background(), "/ext-missing-receipt.bin", nil, nil, &empty); err == nil || !strings.Contains(err.Error(), "missing revision or resource_id") {
		t.Fatalf("missing commit receipt err = %v, want explicit precondition abort", err)
	}
	if err := be.Write(context.Background(), "/ext-zero-nores.bin", nil, nil, &empty); err == nil || !strings.Contains(err.Error(), "missing revision or resource_id") {
		t.Fatalf("missing HEAD resource_id err = %v, want explicit precondition abort", err)
	}
	mu.Lock()
	badCalls := setmetaByPath["/v1/fs/ext-missing-receipt.bin"] + setmetaByPath["/v1/fs/ext-zero-nores.bin"]
	mu.Unlock()
	if badCalls != 0 {
		t.Fatalf("missing-receipt branches sent %d setmeta mutations, want 0", badCalls)
	}
}

func TestReaderPrefetchBoundedAndPreEncodedHeadDoesNotUndercount(t *testing.T) {
	// 1. Reader prefetch stays bounded while main loop is blocked in a slow tool handler
	// or blocked on stdout, instead of buffering 16 multi-MiB frames in lineCh.
	bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srv, err := NewWithConfig(Config{Backend: bg})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	t.Cleanup(func() {
		cancel()
		_ = inW.Close()
		_ = inR.Close()
		_ = outW.Close()
		_ = outR.Close()
	})
	done := make(chan error, 1)
	go func() {
		defer func() { _ = outW.Close() }()
		done <- srv.Serve(ctx, inR, outW)
	}()

	// Pre-encoded head (errFrameTooLarge > 28 MiB) blocks on outW while activeDone != nil;
	// verify queue accounting and reader prefetch stay strictly bounded.
	chunk1M := bytes.Repeat([]byte("x"), 1024*1024)
	writerDone := make(chan struct{})
	var framesWritten atomic.Int64
	go func() {
		defer close(writerDone)
		for m := 0; m < 28; m++ {
			if _, err := inW.Write(chunk1M); err != nil {
				return
			}
		}
		if _, err := inW.Write([]byte("over-limit\n")); err != nil {
			return
		}
		framesWritten.Add(1)

		// Now stream 2.2 MiB frames; once exec queue holds 2 frames (~4.4 MiB >= 4 MiB) and
		// subsequent frames are shed, prefetchedBytes must never grow across 16 slots.
		pad := strings.Repeat("p", 2200*1024)
		for i := 1; i <= 8; i++ {
			frame := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping","params":{"pad":%q}}`+"\n", i, pad)
			if _, err := io.WriteString(inW, frame); err != nil {
				return
			}
			framesWritten.Add(1)
		}
		_ = inW.Close()
	}()

	select {
	case <-writerDone:
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out writing frames (wrote %d)", framesWritten.Load())
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if srv.overflowBytes.Load() >= 400 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if pb := srv.prefetchedBytes.Load(); pb > 5*1024*1024 {
		t.Fatalf("prefetchedBytes = %d, reader buffered unbounded multi-MiB frames", pb)
	}
	if qf := srv.queuedFrames.Load(); qf > 2 {
		t.Fatalf("queuedFrames = %d, want <= 2 when 3 MiB frames exceed maxQueuedBytes", qf)
	}

	var drained bytes.Buffer
	_, _ = io.Copy(&drained, outR)
	select {
	case serr := <-done:
		if serr != nil {
			t.Fatalf("Serve: %v", serr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Serve")
	}

	// 2. Specifically test queue[0].preEncoded != nil with activeDone == nil:
	// Hold head grep #0 active while queuing [preEncoded (>28 MiB), exec 4.6 MiB (/ok.txt)],
	// then under GOMAXPROCS=1 send cancel(#0) + write(/must-shed.txt) together so #0 finishes
	// (activeDone = nil) and drainReady() evaluates canQueueExec() before startNext() pops queue[0].
	bgHead := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srvHead, err := NewWithConfig(Config{Backend: bgHead})
	if err != nil {
		t.Fatalf("NewWithConfig srvHead: %v", err)
	}
	hCtx, hCancel := context.WithCancel(context.Background())
	hInR, hInW := io.Pipe()
	t.Cleanup(func() {
		hCancel()
		_ = hInW.Close()
		_ = hInR.Close()
	})
	var headOut bytes.Buffer
	hDone := make(chan error, 1)
	go func() {
		hDone <- srvHead.Serve(hCtx, hInR, &headOut)
	}()

	_, _ = io.WriteString(hInW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hold"}}}`+"\n")
	awaitStarted(t, bgHead.started, "bgHead grep")

	// Queue[0] = preEncoded (>28 MiB), Queue[1] = 4.6 MiB write (/ok.txt).
	for m := 0; m < 28; m++ {
		_, _ = hInW.Write(chunk1M)
	}
	_, _ = hInW.Write([]byte("over-28mib\n"))
	ws := strings.Repeat(" ", 1600*1024)
	content := strings.Repeat("a", 3000*1024) // ~4.6 MiB >= maxQueuedBytes (4 MiB)
	_, _ = fmt.Fprintf(hInW, `{"jsonrpc":"2.0","id":10,"method":"tools/call",%s"params":{"name":"drive9_write","arguments":{"path":"/ok.txt","content":%q}}}`+"\n", ws, content)

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if srvHead.queuedFrames.Load() == 1 && srvHead.overflowBytes.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if srvHead.queuedFrames.Load() != 1 || srvHead.overflowBytes.Load() == 0 {
		t.Fatalf("expected [preEncoded, exec] in queue: queuedFrames=%d overflowBytes=%d", srvHead.queuedFrames.Load(), srvHead.overflowBytes.Load())
	}

	prevProcs := runtime.GOMAXPROCS(1)
	_, _ = io.WriteString(hInW, strings.Join([]string{
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0,"reason":"release head"}}`,
		`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/must-shed.txt","content":"bad"}}}`,
	}, "\n")+"\n")
	_ = hInW.Close()
	awaitServeDone(t, hDone, "srvHead Serve")
	runtime.GOMAXPROCS(prevProcs)

	bgHead.mu.Lock()
	_, okExec := bgHead.files["/ok.txt"]
	_, leaked := bgHead.files["/must-shed.txt"]
	bgHead.mu.Unlock()
	if !okExec {
		t.Fatal("expected /ok.txt (first exec frame behind preEncoded head) to execute")
	}
	if leaked {
		t.Fatal("canQueueExec discounted exec frame behind preEncoded queue[0] and executed /must-shed.txt")
	}
	respLines := strings.Split(strings.TrimSpace(headOut.String()), "\n")
	if len(respLines) != 4 {
		t.Fatalf("got %d responses, want 4: %q", len(respLines), headOut.String())
	}
	var r3 Response
	_ = json.Unmarshal([]byte(respLines[3]), &r3)
	if r3.Error == nil || r3.Error.Code != ErrCodeServerBusy {
		t.Fatalf("4th frame response = %+v, want ErrCodeServerBusy", r3)
	}
}

func TestDrainReadyBoundedUnderContinuousNotificationFloodAndContextCancel(t *testing.T) {
	fb := newFakeBackend()
	srv, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	stopFlood := make(chan struct{})
	var stopOnce sync.Once
	closeFlood := func() { stopOnce.Do(func() { close(stopFlood) }) }
	t.Cleanup(func() {
		closeFlood()
		cancel()
		_ = inW.Close()
		_ = inR.Close()
		_ = outW.Close()
		_ = outR.Close()
	})

	done := make(chan error, 1)
	go func() {
		defer func() { _ = outW.Close() }()
		done <- srv.Serve(ctx, inR, outW)
	}()

	// Write request id=1 followed immediately by a continuous non-EOF flood of valid notifications.
	go func() {
		if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n"); err != nil {
			return
		}
		notif := `{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n"
		for {
			select {
			case <-stopFlood:
				return
			default:
			}
			if _, err := io.WriteString(inW, notif); err != nil {
				return
			}
		}
	}()

	firstRespCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(outR)
		if sc.Scan() {
			firstRespCh <- sc.Text()
		}
		_, _ = io.Copy(io.Discard, outR)
	}()

	// 1. Response for id=1 must arrive promptly WITHOUT waiting for the notification stream to go idle or EOF.
	select {
	case line := <-firstRespCh:
		var r Response
		if err := json.Unmarshal([]byte(line), &r); err != nil || string(r.ID) != "1" || r.Error != nil {
			t.Fatalf("unexpected response under notification flood: %q (err=%v)", line, err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("request id=1 was starved by continuous notification flood in drainReady")
	}

	// 2. Context cancellation must terminate Serve promptly even while notifications continue arriving.
	cancel()
	select {
	case serr := <-done:
		if !errors.Is(serr, context.Canceled) {
			t.Fatalf("Serve err = %v, want context.Canceled", serr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not honor context cancellation promptly under notification flood")
	}
	closeFlood()
}
