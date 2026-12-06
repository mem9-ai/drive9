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

func awaitServeDone(t *testing.T, done <-chan error, label string) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: timed out after 5s", label)
	}
}

func awaitStarted(t *testing.T, started <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: timed out after 5s", label)
	}
}

func TestServeBoundedPendingQueueCountAndBytes(t *testing.T) {
	// 1. Frame-count cap (maxQueuedFrames=12): fill all 12 queue slots + 8 overflow frames
	// (including a write), then unblock Request #0 strictly via a REAL stdin
	// notifications/cancelled frame (no internal cancelInflight call).
	bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srv, err := NewWithConfig(Config{Backend: bg})
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}

	inR, inW := io.Pipe()
	var out bytes.Buffer
	serveCtx, serveCancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		serveCancel()
		_ = inW.Close()
		_ = inR.Close()
	})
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

	pad := strings.Repeat("p", 80*1024)
	for i := 1; i <= 19; i++ {
		line := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping","params":{"pad":%q}}`+"\n", i, pad)
		if _, werr := io.WriteString(inW, line); werr != nil {
			t.Fatalf("write ping %d: %v", i, werr)
		}
	}
	// Frame 20 is an overflowed write while the 12-slot pending queue is already full.
	if _, werr := io.WriteString(inW, `{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/overflow-count-never.txt","content":"bad"}}}`+"\n"); werr != nil {
		t.Fatalf("write overflow mutation: %v", werr)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.queuedFrames.Load() == maxQueuedFrames && srv.overflowBytes.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := srv.queuedFrames.Load(); got != maxQueuedFrames || srv.overflowBytes.Load() <= 0 {
		t.Fatalf("queuedFrames=%d overflowBytes=%d, want exact cap %d and positive overflowBytes", got, srv.overflowBytes.Load(), maxQueuedFrames)
	}
	if gotQB := srv.queuedBytes.Load(); gotQB > int64(maxQueuedFrames*(len(pad)+128)) {
		t.Fatalf("queuedBytes = %d, overflow request bodies were not discarded", gotQB)
	}

	// Send REAL stdin notifications/cancelled for id=0 AFTER the queue overflowed;
	// wait for at least one slot to drain, then verify post-recovery ping id=21 succeeds.
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0,"reason":"stdin cancel on full queue"}}`+"\n")
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.queuedFrames.Load() < maxQueuedFrames {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if got := srv.queuedFrames.Load(); got >= maxQueuedFrames {
		t.Fatalf("queuedFrames remained %d after stdin cancellation of active request", got)
	}
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":21,"method":"ping"}`+"\n")
	_ = inW.Close()
	awaitServeDone(t, serveDone, "Serve error")
	bg.mu.Lock()
	_, overflowCountWrote := bg.files["/overflow-count-never.txt"]
	bg.mu.Unlock()
	if overflowCountWrote {
		t.Fatal("overflowed write executed despite full pending queue")
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 22 {
		t.Fatalf("got %d responses, want 22: %q", len(lines), out.String())
	}
	for i := 0; i <= 21; i++ {
		var r Response
		if err := json.Unmarshal([]byte(lines[i]), &r); err != nil {
			t.Fatalf("decode response[%d]: %v", i, err)
		}
		if string(r.ID) != fmt.Sprintf("%d", i) {
			t.Fatalf("response[%d] id = %s, want %d (FIFO violated)", i, r.ID, i)
		}
		switch {
		case i >= 1 && i <= maxQueuedFrames:
			if r.Error != nil {
				t.Fatalf("admitted queued request %d failed unexpectedly: %+v", i, r.Error)
			}
		case i > maxQueuedFrames && i <= 20:
			if r.Error == nil || r.Error.Code != ErrCodeServerBusy {
				t.Fatalf("overflowed request %d = %+v, want ErrCodeServerBusy", i, r.Error)
			}
		case i == 21:
			if r.Error != nil {
				t.Fatalf("post-recovery ping 21 failed: %+v", r.Error)
			}
		}
	}

	// 2. Single >4 MiB queued write (triggering maxQueuedBytes at depth=1) + overflowed write,
	// recovered strictly via REAL stdin notifications/cancelled.
	bgSingle := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srvSingle, err := NewWithConfig(Config{Backend: bgSingle})
	if err != nil {
		t.Fatalf("NewWithConfig srvSingle: %v", err)
	}
	sCtx, sCancel := context.WithCancel(context.Background())
	sInR, sInW := io.Pipe()
	t.Cleanup(func() {
		sCancel()
		_ = sInW.Close()
		_ = sInR.Close()
	})
	var sOut bytes.Buffer
	sDone := make(chan error, 1)
	go func() {
		sDone <- srvSingle.Serve(sCtx, sInR, &sOut)
	}()
	_, _ = io.WriteString(sInW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hold"}}}`+"\n")
	awaitStarted(t, bgSingle.started, "srvSingle head grep")

	// 3.5 MiB content + ~1.6 MiB whitespace = ~5.1 MiB single frame (> maxQueuedBytes=4 MiB, < HardMaxWriteBytes=4 MiB).
	threeHalfMiB := strings.Repeat("w", 3584*1024)
	wsPad := strings.Repeat(" ", 1600*1024)
	fiveMiBWrite := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call",%s"params":{"name":"drive9_write","arguments":{"path":"/five-mib.txt","content":%q}}}`+"\n", wsPad, threeHalfMiB)
	_, _ = io.WriteString(sInW, fiveMiBWrite)
	_, _ = io.WriteString(sInW, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/after-5m-never.txt","content":"bad"}}}`+"\n")

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srvSingle.queuedBytes.Load() >= maxQueuedBytes && srvSingle.overflowBytes.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if srvSingle.queuedFrames.Load() != 1 || srvSingle.queuedBytes.Load() < maxQueuedBytes {
		t.Fatalf("expected 1 >4MiB frame to trip byte cap: frames=%d bytes=%d", srvSingle.queuedFrames.Load(), srvSingle.queuedBytes.Load())
	}

	// Unblock active Request #0 via REAL stdin notifications/cancelled despite queuedBytes >= maxQueuedBytes!
	_, _ = io.WriteString(sInW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0,"reason":"unblock after >4MiB queued frame"}}`+"\n")
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srvSingle.queuedBytes.Load() == 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	_, _ = io.WriteString(sInW, `{"jsonrpc":"2.0","id":3,"method":"ping"}`+"\n")
	_ = sInW.Close()
	awaitServeDone(t, sDone, "Serve single >4MiB")
	bgSingle.mu.Lock()
	_, okFive := bgSingle.files["/five-mib.txt"]
	_, okAfter := bgSingle.files["/after-5m-never.txt"]
	bgSingle.mu.Unlock()
	if !okFive || okAfter {
		t.Fatalf("expected /five-mib.txt written=true (%v) and /after-5m-never.txt written=false (%v)", okFive, okAfter)
	}

	// 3. Blocked stdout pipe still caps queuedBytes without buffering excess 2.5 MiB request bodies.
	fb := newFakeBackend()
	srvBytes, err := NewWithConfig(Config{Backend: fb})
	if err != nil {
		t.Fatalf("NewWithConfig srvBytes: %v", err)
	}
	bCtx, bCancel := context.WithCancel(context.Background())
	bInR, bInW := io.Pipe()
	bOutR, bOutW := io.Pipe()
	t.Cleanup(func() {
		bCancel()
		_ = bInW.Close()
		_ = bInR.Close()
		_ = bOutW.Close()
		_ = bOutR.Close()
	})
	bDone := make(chan error, 1)
	go func() {
		defer func() { _ = bOutW.Close() }()
		bDone <- srvBytes.Serve(bCtx, bInR, bOutW)
	}()

	bigPad := strings.Repeat("b", 2500*1024) // ~2.5 MiB per frame; 2 queued frames (~5 MiB) cross maxQueuedBytes (4 MiB).
	bigWriterDone := make(chan struct{})
	go func() {
		defer close(bigWriterDone)
		_, _ = io.WriteString(bInW, `{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n")
		for i := 2; i <= 10; i++ {
			line := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping","params":{"pad":%q}}`+"\n", i, bigPad)
			if _, werr := io.WriteString(bInW, line); werr != nil {
				return
			}
		}
		_ = bInW.Close()
	}()

	select {
	case <-bigWriterDone:
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for bigWriterDone")
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srvBytes.queuedFrames.Load() == 2 && srvBytes.overflowBytes.Load() > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if qf := srvBytes.queuedFrames.Load(); qf != 2 {
		t.Fatalf("expected exactly 2 frames retained before byte shedding: queuedFrames=%d queuedBytes=%d", qf, srvBytes.queuedBytes.Load())
	}
	if qb := srvBytes.queuedBytes.Load(); qb > 6*1024*1024 {
		t.Fatalf("queuedBytes = %d (> 6 MiB), excess 2.5 MiB bodies were not discarded", qb)
	}

	var drained bytes.Buffer
	_, _ = io.Copy(&drained, bOutR)
	awaitServeDone(t, bDone, "Serve byte-bound")
	if gotLines := strings.Split(strings.TrimSpace(drained.String()), "\n"); len(gotLines) != 10 {
		t.Fatalf("drained %d lines, want 10", len(gotLines))
	}

	// 4. Continuous oversized (>28 MiB, errFrameTooLarge) frames while Request #0 is blocked
	// must be accounted under overflowBytes (never growing execFrames) and keep stdin cancel live.
	bgOver := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srvOver, err := NewWithConfig(Config{Backend: bgOver})
	if err != nil {
		t.Fatalf("NewWithConfig srvOver: %v", err)
	}
	oCtx, oCancel := context.WithCancel(context.Background())
	oInR, oInW := io.Pipe()
	t.Cleanup(func() {
		oCancel()
		_ = oInW.Close()
		_ = oInR.Close()
	})
	var oOut bytes.Buffer
	oDone := make(chan error, 1)
	go func() {
		oDone <- srvOver.Serve(oCtx, oInR, &oOut)
	}()
	_, _ = io.WriteString(oInW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"hold"}}}`+"\n")
	awaitStarted(t, bgOver.started, "srvOver head grep")

	const oversizedCount = maxQueuedFrames + 3 // 15 > maxQueuedFrames (12)
	chunk1M := bytes.Repeat([]byte("z"), 1024*1024)
	for i := 0; i < oversizedCount; i++ {
		for m := 0; m < 28; m++ {
			_, _ = oInW.Write(chunk1M)
		}
		_, _ = oInW.Write([]byte("extra-over-28mib\n"))
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srvOver.overflowBytes.Load() >= int64(oversizedCount*60) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if qf := srvOver.queuedFrames.Load(); qf != 0 {
		t.Fatalf("oversized frames incremented exec queuedFrames = %d, want 0", qf)
	}
	if ob := srvOver.overflowBytes.Load(); ob <= 0 || ob > 4096 {
		t.Fatalf("unexpected overflowBytes for %d oversized frames: %d", oversizedCount, ob)
	}
	_, _ = io.WriteString(oInW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0}}`+"\n")
	_, _ = io.WriteString(oInW, `{"jsonrpc":"2.0","id":99,"method":"ping"}`+"\n")
	_ = oInW.Close()
	awaitServeDone(t, oDone, "Serve continuous oversized frames")
	oLines := strings.Split(strings.TrimSpace(oOut.String()), "\n")
	if len(oLines) != oversizedCount+2 {
		t.Fatalf("got %d lines after oversized burst, want %d", len(oLines), oversizedCount+2)
	}
}

func TestImmediateAndQueuedRequestCancellation(t *testing.T) {
	// Deterministic head-gated helper: holds head grep #0 inside backend until all
	// target frames + notifications/cancelled are ingested into Serve's queue, then
	// cancels #0 and verifies the target write never executed.
	runGatedCancelCase := func(name string, middleLines []string, neverPath string, wantCanceledIdx int) {
		t.Helper()
		bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
		srv, err := NewWithConfig(Config{Backend: bg})
		if err != nil {
			t.Fatalf("%s NewWithConfig: %v", name, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		inR, inW := io.Pipe()
		t.Cleanup(func() {
			cancel()
			_ = inW.Close()
			_ = inR.Close()
		})
		var out bytes.Buffer
		done := make(chan error, 1)
		go func() {
			done <- srv.Serve(ctx, inR, &out)
		}()

		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"gate"}}}`+"\n")
		awaitStarted(t, bg.started, name+" head grep")

		for _, ln := range middleLines {
			if _, werr := io.WriteString(inW, ln+"\n"); werr != nil {
				t.Fatalf("%s write line: %v", name, werr)
			}
		}
		// Sentinel ping ensures all prior lines (including notifications/cancelled) have been
		// ingested by Serve before we release head #0!
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":999,"method":"ping"}`+"\n")
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if srv.queuedFrames.Load() >= 2 {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0,"reason":"release head"}}`+"\n")
		_ = inW.Close()
		awaitServeDone(t, done, name+" Serve")

		bg.mu.Lock()
		_, exists := bg.files[neverPath]
		bg.mu.Unlock()
		if exists {
			t.Fatalf("%s: cancelled write %s still executed", name, neverPath)
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if wantCanceledIdx >= len(lines) {
			t.Fatalf("%s: got %d responses, want > %d", name, len(lines), wantCanceledIdx)
		}
		var rc Response
		_ = json.Unmarshal([]byte(lines[wantCanceledIdx]), &rc)
		if rc.Error == nil || rc.Error.Code != ErrCodeRequestCancelled {
			t.Fatalf("%s: cancelled response[%d] = %+v, want ErrCodeRequestCancelled (-32800)", name, wantCanceledIdx, rc)
		}
	}

	// 1. Standard write immediately followed by notifications/cancelled.
	runGatedCancelCase("standard_write_cancel", []string{
		`{"jsonrpc":"2.0","id":101,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/immediate-never.txt","content":"bad"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":101,"reason":"immediate"}}`,
	}, "/immediate-never.txt", 1)

	// 1b. Single >= 5 MiB write request (> maxQueuedBytes=4 MiB) followed by notifications/cancelled
	//     (sentinel ping overflows, so wait on overflowBytes > 0 via direct gated pipe).
	{
		largeContent := strings.Repeat("m", 3584*1024)
		largeWS := strings.Repeat(" ", 1600*1024)
		bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
		srv, err := NewWithConfig(Config{Backend: bg})
		if err != nil {
			t.Fatalf("NewWithConfig: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		inR, inW := io.Pipe()
		t.Cleanup(func() {
			cancel()
			_ = inW.Close()
			_ = inR.Close()
		})
		var out bytes.Buffer
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ctx, inR, &out) }()

		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"gate"}}}`+"\n")
		awaitStarted(t, bg.started, "large >4MiB head grep")
		_, _ = fmt.Fprintf(inW, `{"jsonrpc":"2.0","id":101,"method":"tools/call",%s"params":{"name":"drive9_write","arguments":{"path":"/immediate-5m-never.txt","content":%q}}}`+"\n", largeWS, largeContent)
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":101,"reason":"immediate >4MiB"}}`+"\n")
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":102,"method":"ping"}`+"\n")
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if srv.overflowBytes.Load() > 0 {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0,"reason":"release"}}`+"\n")
		_ = inW.Close()
		awaitServeDone(t, done, "large >4MiB Serve")
		bg.mu.Lock()
		_, wrote := bg.files["/immediate-5m-never.txt"]
		bg.mu.Unlock()
		if wrote {
			t.Fatal(">=5 MiB write executed despite cancellation before dispatch")
		}
	}

	// 1c. Full 12-frame queue (write + 11 pings) followed by notifications/cancelled for the queued write.
	{
		var fullLines []string
		fullLines = append(fullLines, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/burst12-never.txt","content":"bad"}}}`)
		for id := 2; id <= maxQueuedFrames; id++ {
			fullLines = append(fullLines, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"ping"}`, id))
		}
		fullLines = append(fullLines, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1,"reason":"full12"}}`)
		bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
		srv, err := NewWithConfig(Config{Backend: bg})
		if err != nil {
			t.Fatalf("NewWithConfig: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		inR, inW := io.Pipe()
		t.Cleanup(func() {
			cancel()
			_ = inW.Close()
			_ = inR.Close()
		})
		var out bytes.Buffer
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ctx, inR, &out) }()
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":0,"method":"tools/call","params":{"name":"drive9_grep","arguments":{"query":"gate"}}}`+"\n")
		awaitStarted(t, bg.started, "full12 head grep")
		_, _ = io.WriteString(inW, strings.Join(fullLines, "\n")+"\n")
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":999,"method":"ping"}`+"\n")
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if srv.overflowBytes.Load() > 0 {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":0,"reason":"release"}}`+"\n")
		_ = inW.Close()
		awaitServeDone(t, done, "full12 Serve")
		bg.mu.Lock()
		_, wrote := bg.files["/burst12-never.txt"]
		bg.mu.Unlock()
		if wrote {
			t.Fatal("queued write in full 12-slot queue executed despite cancellation")
		}
	}

	// 2. Queued request cancelled while an earlier request is active; plus ID reuse after cancel.
	bg := &blockingGrepBackend{fakeBackend: *newFakeBackend(), started: make(chan struct{})}
	srvQ, err := NewWithConfig(Config{Backend: bg})
	if err != nil {
		t.Fatalf("NewWithConfig srvQ: %v", err)
	}
	qCtx, qCancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	t.Cleanup(func() {
		qCancel()
		_ = inW.Close()
		_ = inR.Close()
	})
	var outQ bytes.Buffer
	doneQ := make(chan error, 1)
	go func() {
		doneQ <- srvQ.Serve(qCtx, inR, &outQ)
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
	awaitServeDone(t, doneQ, "Serve queued cancel")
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
	var qr0, qr1, qr2 Response
	if err := json.Unmarshal([]byte(qLines[0]), &qr0); err != nil {
		t.Fatalf("unmarshal qr0: %v", err)
	}
	if err := json.Unmarshal([]byte(qLines[1]), &qr1); err != nil {
		t.Fatalf("unmarshal qr1: %v", err)
	}
	if err := json.Unmarshal([]byte(qLines[2]), &qr2); err != nil {
		t.Fatalf("unmarshal qr2: %v", err)
	}
	if string(qr0.ID) != "201" || qr0.Error == nil || qr0.Error.Code != ErrCodeRequestCancelled {
		t.Fatalf("cancelled active grep response = %+v, want id=201 ErrCodeRequestCancelled (-32800)", qr0)
	}
	if string(qr1.ID) != "202" || qr1.Error == nil || qr1.Error.Code != ErrCodeRequestCancelled || !strings.Contains(qr1.Error.Message, "canceled") {
		t.Fatalf("cancelled queued write response = %+v, want id=202 ErrCodeRequestCancelled (-32800)", qr1)
	}
	if string(qr2.ID) != "202" || qr2.Error != nil {
		t.Fatalf("subsequent request reusing id=202 unexpected response: %+v", qr2)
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

	// 5. Near-budget preceding reads + long-path drive9_write on fakeBackend:
	//    (a) 120 KiB path (> 64 KiB) that fits remaining ~250 KiB budget executes and keeps its intact success receipt;
	//    (b) 100 KiB path with '"' and '\n' (~350 KiB double-escaped > ~250 KiB remaining) is rejected BEFORE execution without writing.
	fb.files["/fill-4m.txt"] = bytes.Repeat([]byte("x"), 4*1024*1024)
	fb.files["/fill-3750k.txt"] = bytes.Repeat([]byte("x"), 3840*1024) // 6*4MiB + 3.75MiB = 27.75 MiB (~256 KiB left under 28 MiB).
	makeNearFullReads := func() []map[string]any {
		var out []map[string]any
		for i := 1; i <= 6; i++ {
			out = append(out, map[string]any{
				"jsonrpc": "2.0", "id": i, "method": "tools/call",
				"params": map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/fill-4m.txt", "max_bytes": 4 * 1024 * 1024}},
			})
		}
		out = append(out, map[string]any{
			"jsonrpc": "2.0", "id": 7, "method": "tools/call",
			"params": map[string]any{"name": "drive9_read", "arguments": map[string]any{"path": "/fill-3750k.txt", "max_bytes": 4 * 1024 * 1024}},
		})
		return out
	}

	longFitPath := "/" + strings.Repeat("p", 120*1024)
	fitBatch := append(makeNearFullReads(), map[string]any{
		"jsonrpc": "2.0", "id": 88, "method": "tools/call",
		"params": map[string]any{"name": "drive9_write", "arguments": map[string]any{"path": longFitPath, "content": "ok"}},
	})
	rawFit, _ := json.Marshal(fitBatch)
	var fitBuf bytes.Buffer
	if err := srv.Serve(context.Background(), bytes.NewReader(append(rawFit, '\n')), &fitBuf); err != nil {
		t.Fatalf("Serve near-budget fitting long-path write: %v", err)
	}
	if fitBuf.Len() > maxFrameBytes {
		t.Fatalf("fitting long-path batch output = %d > %d", fitBuf.Len(), maxFrameBytes)
	}
	var fitResps []Response
	if err := json.Unmarshal(bytes.TrimSpace(fitBuf.Bytes()), &fitResps); err != nil || len(fitResps) != 8 {
		t.Fatalf("decode fitResps (len=%d): %v", len(fitResps), err)
	}
	fitWriteTR := decodeToolResult(t, fitResps[7])
	if fitResps[7].Error != nil || fitWriteTR.IsError {
		t.Fatalf("committed 120 KiB path write lost its success receipt: resp=%+v tr=%+v", fitResps[7], fitWriteTR)
	}
	if _, exists := fb.files[longFitPath]; !exists {
		t.Fatal("expected 120 KiB path write to commit in fakeBackend")
	}

	longEscOverPath := "/" + strings.Repeat("\"\n", 50*1024) // 100 KiB raw -> ~350 KiB double-JSON escaped > ~256 KiB remaining.
	overPathBatch := append(makeNearFullReads(), map[string]any{
		"jsonrpc": "2.0", "id": 89, "method": "tools/call",
		"params": map[string]any{"name": "drive9_write", "arguments": map[string]any{"path": longEscOverPath, "content": "must-not-commit"}},
	})
	rawOverPath, _ := json.Marshal(overPathBatch)
	var overPathBuf bytes.Buffer
	if err := srv.Serve(context.Background(), bytes.NewReader(append(rawOverPath, '\n')), &overPathBuf); err != nil {
		t.Fatalf("Serve near-budget over-budget escaped long-path write: %v", err)
	}
	if overPathBuf.Len() > maxFrameBytes {
		t.Fatalf("over-budget long-path batch output = %d > %d", overPathBuf.Len(), maxFrameBytes)
	}
	var overPathResps []Response
	if err := json.Unmarshal(bytes.TrimSpace(overPathBuf.Bytes()), &overPathResps); err != nil || len(overPathResps) != 8 {
		t.Fatalf("decode overPathResps (len=%d): %v", len(overPathResps), err)
	}
	if overPathResps[7].Error == nil || overPathResps[7].Error.Code != ErrCodeInvalidRequest {
		t.Fatalf("expected pre-execution budget rejection for 350 KiB escaped write receipt, got %+v", overPathResps[7])
	}
	if _, exists := fb.files[longEscOverPath]; exists {
		t.Fatal("escaped long-path write executed despite insufficient batch response budget")
	}

	// 6. Near-budget (~44 KiB remaining, inside [36912, 49003]) + literal '<' 4096-byte string ID
	// (6x HTML-escaped by Go json.Marshal to 24,566 bytes) + write InvalidParams with '<' unknown field (~24.4 KiB):
	// must NOT breach 28 MiB!
	var sixBuf bytes.Buffer
	sixOnly, _ := json.Marshal(makeNearFullReads()[:6])
	if err := srv.Serve(context.Background(), bytes.NewReader(append(sixOnly, '\n')), &sixBuf); err != nil {
		t.Fatalf("measure 6 reads: %v", err)
	}
	// Choose 7th file size so 7 reads leave ~44,000 bytes (< 49,003 actual error size, > 36,912 old underestimate).
	sevenTargetRemaining := 44000
	seventhContentLen := (maxBatchResponseBytes - sevenTargetRemaining) - (sixBuf.Len() - 1) - 160
	fb.files["/fill-44k-gap.txt"] = bytes.Repeat([]byte("x"), seventhContentLen)

	var rawItems []string
	for i := 1; i <= 6; i++ {
		rawItems = append(rawItems, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/fill-4m.txt","max_bytes":4194304}}}`, i))
	}
	rawItems = append(rawItems, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/fill-44k-gap.txt","max_bytes":4194304}}}`)
	// Raw JSON wire ID is 4096 bytes ("<" * 4094 inside quotes), valid per maxRequestIDBytes, expanding 6x on output.
	angleID := strings.Repeat("<", 4094)
	angleUnknownField := strings.Repeat("<", 4500)
	rawItems = append(rawItems, fmt.Sprintf(
		`{"jsonrpc":"2.0","id":"%s","method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/angle-never.txt","content":"x","%s":1}}}`,
		angleID, angleUnknownField,
	))
	rawAngleBatch := "[" + strings.Join(rawItems, ",") + "]\n"
	var angleBuf bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(rawAngleBatch), &angleBuf); err != nil {
		t.Fatalf("Serve angle-ID batch: %v", err)
	}
	if angleBuf.Len() > maxFrameBytes {
		t.Fatalf("angle-ID batch output = %d bytes, breached 28 MiB (%d)", angleBuf.Len(), maxFrameBytes)
	}
	var angleResps []Response
	if err := json.Unmarshal(bytes.TrimSpace(angleBuf.Bytes()), &angleResps); err != nil || len(angleResps) != 8 {
		t.Fatalf("decode angleResps (len=%d): %v", len(angleResps), err)
	}
	var echoedAngleID string
	_ = json.Unmarshal(angleResps[7].ID, &echoedAngleID)
	if echoedAngleID != angleID || angleResps[7].Error == nil {
		t.Fatalf("angle-ID trailing item unexpected response: idMatch=%v err=%+v", echoedAngleID == angleID, angleResps[7].Error)
	}
	if _, exists := fb.files["/angle-never.txt"]; exists {
		t.Fatal("/angle-never.txt should not be written")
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
	awaitStarted(t, bg.started, "EOF cancel head grep")
	// No trailing newline before EOF, and requestId > math.MaxInt64!
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9223372036854775808}}`)
	_ = inW.Close()
	awaitServeDone(t, done, "Serve EOF cancel")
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
