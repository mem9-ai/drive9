package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
)

const (
	// maxBatchResponseBytes reserves 1 byte for the trailing newline so a
	// serialized batch response line never exceeds maxFrameBytes (28 MiB).
	maxBatchResponseBytes = maxFrameBytes - 1
	maxBatchItems         = 1024
	maxRequestIDBytes     = 4096
	minReadItemBudget     = maxRequestIDBytes + 1024

	// maxQueuedFrames and maxQueuedBytes bound pending executable requests (and
	// reader-side prefetched frames) while an active request runs or stdout is
	// blocked. One legal frame up to maxFrameBytes is always admitted when
	// pendingFrames == 0; subsequent queued frames are capped once queued bytes
	// reach 4 MiB. When the executable queue is full, Serve continues reading
	// stdin (gating reader prefetch at >=2 frames once queued+prefetched bytes
	// reach maxQueuedBytes) so notifications/cancelled still reaches active and
	// queued requests while shedding excess ordinary or oversized-frame errors
	// into unescaped pre-encoded JSON-RPC responses (preserving every valid
	// request ID and batch array shape without 6x HTML-escaping blowup), pausing
	// stdin reading completely (zero new reads) once overflowBytes >= maxOverflowBytes.
	maxQueuedFrames  = 12
	lineChanBuffer   = maxQueuedFrames + 4
	maxDrainPerCycle = maxQueuedFrames + 4
	maxQueuedBytes   = 4 * 1024 * 1024
	maxOverflowBytes = 4 * 1024 * 1024
)

type readLineResult struct {
	line []byte
	err  error
	cost int
}

type inflightEntry struct {
	key    string
	ctx    context.Context
	cancel context.CancelFunc
	once   sync.Once
}

type queuedFrame struct {
	line       []byte
	err        error
	entries    []*inflightEntry
	preEncoded []byte
}

type prefetchGate struct {
	srv              *Server
	mu               sync.Mutex
	cond             *sync.Cond
	prefetchedFrames int
	prefetchedBytes  int
	execBytes        int
	overflowBytes    int
	closed           bool
}

func newPrefetchGate(srv *Server) *prefetchGate {
	g := &prefetchGate{srv: srv}
	g.cond = sync.NewCond(&g.mu)
	return g
}

func (g *prefetchGate) waitBeforeRead() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for !g.closed && (g.overflowBytes >= maxOverflowBytes ||
		g.prefetchedFrames >= lineChanBuffer ||
		(g.prefetchedFrames >= 2 && g.prefetchedBytes+g.execBytes >= maxQueuedBytes)) {
		g.srv.readerGated.Store(true)
		g.cond.Wait()
	}
	g.srv.readerGated.Store(false)
	return !g.closed
}

func (g *prefetchGate) recordPrefetch(cost int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.prefetchedFrames++
	g.prefetchedBytes += cost
	cur := int64(g.prefetchedBytes)
	g.srv.prefetchedBytes.Store(cur)
	for {
		prev := g.srv.peakPrefetchedBytes.Load()
		if cur <= prev || g.srv.peakPrefetchedBytes.CompareAndSwap(prev, cur) {
			break
		}
	}
	return true
}

func (g *prefetchGate) releasePrefetch(cost int) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.prefetchedFrames--
	g.prefetchedBytes -= cost
	g.srv.prefetchedBytes.Store(int64(g.prefetchedBytes))
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *prefetchGate) updateQueue(execBytes, overflowBytes int) {
	g.mu.Lock()
	g.execBytes = execBytes
	g.overflowBytes = overflowBytes
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *prefetchGate) close() {
	g.mu.Lock()
	if !g.closed {
		g.closed = true
		g.prefetchedFrames = 0
		g.prefetchedBytes = 0
		g.srv.prefetchedBytes.Store(0)
		g.srv.readerGated.Store(false)
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

// Serve reads newline-delimited JSON-RPC 2.0 messages from r and writes
// responses to w until EOF or ctx cancellation. Requests execute in strict FIFO
// order while the control loop remains responsive to ctx cancellation (even
// during a blocked stdout write) and notifications/cancelled frames (including
// immediate post-request, queued-request, and full-exec-queue cancellations up
// to the maxOverflowBytes backpressure ceiling).
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	readerCtx, stopReader := context.WithCancel(ctx)
	defer stopReader()

	s.peakPrefetchedBytes.Store(0)
	gate := newPrefetchGate(s)
	stopWake := context.AfterFunc(readerCtx, gate.close)
	defer func() {
		stopWake()
		gate.close()
	}()

	br := bufio.NewReaderSize(r, 64*1024)
	lineCh := make(chan readLineResult, lineChanBuffer)
	go func() {
		defer close(lineCh)
		for {
			if !gate.waitBeforeRead() {
				return
			}
			line, err := readBoundedLine(br, maxFrameBytes)
			cost := len(line)
			if !gate.recordPrefetch(cost) {
				return
			}
			select {
			case lineCh <- readLineResult{line: line, err: err, cost: cost}:
			case <-readerCtx.Done():
				gate.releasePrefetch(cost)
				return
			}
			if err != nil && !errors.Is(err, errFrameTooLarge) {
				return
			}
		}
	}()

	var (
		queue         []queuedFrame
		execFrames    int
		execBytes     int
		overflowBytes int
		inputEOF      bool
		activeDone    chan error
	)

	updateStats := func() {
		s.queuedFrames.Store(int64(execFrames))
		s.queuedBytes.Store(int64(execBytes))
		s.overflowBytes.Store(int64(overflowBytes))
		gate.updateQueue(execBytes, overflowBytes)
	}
	defer func() {
		for _, qf := range queue {
			s.releaseFrameEntries(qf.entries)
		}
		queue = nil
		execFrames = 0
		execBytes = 0
		overflowBytes = 0
		updateStats()
	}()

	popQueue := func() queuedFrame {
		item := queue[0]
		queue[0] = queuedFrame{}
		queue = queue[1:]
		if len(queue) == 0 {
			queue = nil
		}
		if item.preEncoded != nil {
			overflowBytes -= len(item.preEncoded)
		} else {
			execFrames--
			execBytes -= len(item.line)
		}
		updateStats()
		return item
	}

	startNext := func() {
		for activeDone == nil && len(queue) > 0 {
			item := popQueue()

			if item.preEncoded != nil {
				ch := make(chan error, 1)
				activeDone = ch
				go func(payload []byte) {
					ch <- s.writeRawFrame(w, payload)
				}(item.preEncoded)
				return
			}

			if item.err != nil {
				if errors.Is(item.err, io.EOF) {
					inputEOF = true
					if len(bytes.TrimSpace(item.line)) == 0 {
						s.releaseFrameEntries(item.entries)
						continue
					}
					ch := make(chan error, 1)
					activeDone = ch
					go func(qf queuedFrame) {
						ch <- s.handleLineWithEntries(ctx, qf.line, qf.entries, w)
					}(item)
					return
				}
				s.releaseFrameEntries(item.entries)
				ch := make(chan error, 1)
				ch <- item.err
				activeDone = ch
				return
			}

			if len(bytes.TrimSpace(item.line)) == 0 {
				s.releaseFrameEntries(item.entries)
				continue
			}
			ch := make(chan error, 1)
			activeDone = ch
			go func(qf queuedFrame) {
				ch <- s.handleLineWithEntries(ctx, qf.line, qf.entries, w)
			}(item)
			return
		}
	}

	canQueueExec := func() bool {
		pendingFrames := execFrames
		pendingBytes := execBytes
		if activeDone == nil && execFrames > 0 && len(queue) > 0 && queue[0].preEncoded == nil {
			// When idle and an executable frame is at the queue head, startNext()
			// is about to pop and dispatch queue[0]; count only frames queued
			// behind it against the pending queue cap.
			pendingFrames--
			pendingBytes -= len(queue[0].line)
		}
		return pendingFrames < maxQueuedFrames && (pendingFrames == 0 || pendingBytes < maxQueuedBytes)
	}
	canReadLine := func() bool {
		return lineCh != nil && overflowBytes < maxOverflowBytes
	}

	ingestItem := func(item readLineResult, ok bool) {
		if !ok {
			lineCh = nil
			inputEOF = true
			return
		}
		if item.err != nil && !errors.Is(item.err, io.EOF) {
			if errors.Is(item.err, errFrameTooLarge) {
				preEncoded, _ := json.Marshal(errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, item.err.Error()))
				queue = append(queue, queuedFrame{preEncoded: preEncoded})
				overflowBytes += len(preEncoded)
				updateStats()
				return
			}
			// Terminal reader error: reader goroutine exits after sending this once.
			lineCh = nil
			inputEOF = true
			queue = append(queue, queuedFrame{err: item.err})
			execFrames++
			updateStats()
			return
		}
		if targetID, isCancel := parseCancelNotificationLine(item.line); isCancel {
			s.cancelInflight(targetID)
			if errors.Is(item.err, io.EOF) {
				inputEOF = true
			}
			return
		}
		// When the pending execution queue is full (by frame count or byte cap),
		// shed incoming ordinary requests immediately into compact busy responses
		// without retaining their raw request bodies or executing mutations, so
		// Serve continues reading stdin up to maxOverflowBytes.
		if !canQueueExec() {
			if errors.Is(item.err, io.EOF) {
				inputEOF = true
			}
			if len(bytes.TrimSpace(item.line)) == 0 {
				return
			}
			preEncoded := buildQueueOverflowPayload(item.line, maxOverflowBytes-overflowBytes)
			if preEncoded == nil {
				return
			}
			queue = append(queue, queuedFrame{preEncoded: preEncoded})
			overflowBytes += len(preEncoded)
			updateStats()
			return
		}
		entries := s.preRegisterFrame(ctx, item.line)
		queue = append(queue, queuedFrame{
			line:    item.line,
			err:     item.err,
			entries: entries,
		})
		execFrames++
		execBytes += len(item.line)
		updateStats()
	}

	drainReady := func() {
		for drained := 0; drained < maxDrainPerCycle && ctx.Err() == nil && canReadLine(); drained++ {
			select {
			case item, ok := <-lineCh:
				if ok {
					gate.releasePrefetch(item.cost)
				}
				ingestItem(item, ok)
			default:
				return
			}
		}
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		drainReady()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		startNext()
		if activeDone == nil && inputEOF && len(queue) == 0 {
			return nil
		}

		var recvCh <-chan readLineResult
		if canReadLine() {
			recvCh = lineCh
		}

		select {
		case <-ctx.Done():
			return ctx.Err()

		case err := <-activeDone:
			activeDone = nil
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}

		case item, ok := <-recvCh:
			if ok {
				gate.releasePrefetch(item.cost)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			ingestItem(item, ok)
		}
	}
}

type envelopeStatus uint8

const (
	envInvalidJSON envelopeStatus = iota
	envNotObject
	envInvalidEnvelope
	envInvalidID
	envInvalidVersionOrMethod
	envNotification
	envRequest
)

type parsedEnvelope struct {
	status envelopeStatus
	errMsg string
	rawID  json.RawMessage
	ver    string
	method string
	params json.RawMessage
}

// parseEnvelope validates and decodes a single JSON-RPC 2.0 object envelope in
// one pass so ingestion, cancellation pre-registration, overflow shedding,
// batch budgeting, and request dispatch share one parser without re-scanning.
func parseEnvelope(raw []byte) parsedEnvelope {
	trimmed := bytes.TrimSpace(raw)
	if !json.Valid(trimmed) {
		return parsedEnvelope{status: envInvalidJSON}
	}
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return parsedEnvelope{status: envNotObject}
	}
	var env rawRequestEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return parsedEnvelope{status: envInvalidEnvelope, errMsg: err.Error()}
	}
	rawID := bytes.TrimSpace(env.ID)
	hasID := len(rawID) > 0
	if hasID && !isValidRequestID(rawID) {
		return parsedEnvelope{status: envInvalidID}
	}
	var ver string
	if len(env.JSONRPC) == 0 || json.Unmarshal(env.JSONRPC, &ver) != nil || ver != JSONRPCVersion {
		return parsedEnvelope{status: envInvalidVersionOrMethod, rawID: rawID}
	}
	var method string
	if len(env.Method) == 0 || json.Unmarshal(env.Method, &method) != nil || strings.TrimSpace(method) == "" {
		return parsedEnvelope{status: envInvalidVersionOrMethod, rawID: rawID}
	}
	if !hasID {
		return parsedEnvelope{status: envNotification, ver: ver, method: method, params: env.Params}
	}
	return parsedEnvelope{status: envRequest, rawID: rawID, ver: ver, method: method, params: env.Params}
}

func parseCancelNotificationLine(line []byte) (json.RawMessage, bool) {
	pe := parseEnvelope(line)
	if pe.status != envNotification || pe.method != "notifications/cancelled" {
		return nil, false
	}
	var params CancelledParams
	if len(pe.params) == 0 || json.Unmarshal(pe.params, &params) != nil {
		return nil, true
	}
	return params.RequestID, true
}

func (s *Server) preRegisterFrame(ctx context.Context, line []byte) []*inflightEntry {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return nil
	}
	if trimmed[0] == '{' {
		if entry := s.preRegisterSingleEnvelope(ctx, trimmed); entry != nil {
			return []*inflightEntry{entry}
		}
		return nil
	}
	if trimmed[0] == '[' {
		var items []json.RawMessage
		if json.Unmarshal(trimmed, &items) != nil || len(items) == 0 || len(items) > maxBatchItems {
			return nil
		}
		entries := make([]*inflightEntry, len(items))
		for i, item := range items {
			entries[i] = s.preRegisterSingleEnvelope(ctx, item)
		}
		return entries
	}
	return nil
}

func (s *Server) preRegisterSingleEnvelope(ctx context.Context, raw []byte) *inflightEntry {
	pe := parseEnvelope(raw)
	if pe.status != envRequest {
		return nil
	}
	reqCtx, reqCancel := context.WithCancel(ctx)
	return s.registerInflightEntry(pe.rawID, reqCtx, reqCancel)
}

func canonicalIDKey(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if !isValidRequestID(trimmed) {
		return "", false
	}
	var str string
	if json.Unmarshal(trimmed, &str) == nil {
		return "s:" + str, true
	}
	n, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		return "n:" + string(trimmed), true
	}
	return "n:" + strconv.FormatInt(n, 10), true
}

func (s *Server) registerInflightEntry(rawID json.RawMessage, reqCtx context.Context, cancel context.CancelFunc) *inflightEntry {
	key, ok := canonicalIDKey(rawID)
	if !ok {
		cancel()
		return nil
	}
	entry := &inflightEntry{
		key:    key,
		ctx:    reqCtx,
		cancel: cancel,
	}
	s.inflightMu.Lock()
	s.inflight[key] = append(s.inflight[key], entry)
	s.inflightMu.Unlock()
	return entry
}

func (s *Server) releaseInflightEntry(entry *inflightEntry) {
	if entry == nil {
		return
	}
	entry.once.Do(func() {
		s.inflightMu.Lock()
		list := s.inflight[entry.key]
		for i, cur := range list {
			if cur == entry {
				list[i] = nil
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(s.inflight, entry.key)
		} else {
			s.inflight[entry.key] = list
		}
		s.inflightMu.Unlock()
		entry.cancel()
	})
}

func (s *Server) releaseFrameEntries(entries []*inflightEntry) {
	for _, e := range entries {
		s.releaseInflightEntry(e)
	}
}

func (s *Server) cancelInflight(rawID json.RawMessage) {
	key, ok := canonicalIDKey(rawID)
	if !ok {
		return
	}
	s.inflightMu.Lock()
	snapshot := append([]*inflightEntry(nil), s.inflight[key]...)
	s.inflightMu.Unlock()
	for _, entry := range snapshot {
		if entry != nil {
			entry.cancel()
		}
	}
}

func entryAt(entries []*inflightEntry, i int) *inflightEntry {
	if i < 0 || i >= len(entries) {
		return nil
	}
	return entries[i]
}

var errFrameTooLarge = errors.New("json-rpc frame exceeds maximum size")

func readBoundedLine(r *bufio.Reader, limit int) ([]byte, error) {
	var buf []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(buf)+len(chunk) > limit {
			// Drain remainder of oversized line so the next frame stays aligned.
			for errors.Is(err, bufio.ErrBufferFull) {
				_, err = r.ReadSlice('\n')
			}
			return nil, errFrameTooLarge
		}
		buf = append(buf, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return buf, err
	}
}

func (s *Server) handleLineWithEntries(ctx context.Context, line []byte, entries []*inflightEntry, w io.Writer) error {
	defer s.releaseFrameEntries(entries)

	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '[' {
		return s.handleBatchWithEntries(ctx, trimmed, entries, w)
	}
	resp := s.handleSingleRawWithEntry(ctx, trimmed, entryAt(entries, 0))
	if resp == nil {
		return nil
	}
	return s.writeBoundedResponse(w, resp)
}

type rawRequestEnvelope struct {
	JSONRPC json.RawMessage `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  json.RawMessage `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func (s *Server) handleSingleRawWithEntry(ctx context.Context, raw []byte, preEntry *inflightEntry) *Response {
	defer s.releaseInflightEntry(preEntry)

	pe := parseEnvelope(raw)
	switch pe.status {
	case envInvalidJSON:
		return errorResponse(json.RawMessage("null"), ErrCodeParse, "invalid JSON")
	case envNotObject:
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "JSON-RPC request must be an object")
	case envInvalidEnvelope:
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, fmt.Sprintf("invalid JSON-RPC request: %s", pe.errMsg))
	case envInvalidID:
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request id must be a string or integer")
	case envInvalidVersionOrMethod:
		respID := json.RawMessage("null")
		if len(pe.rawID) > 0 {
			respID = pe.rawID
		}
		return errorResponse(respID, ErrCodeInvalidRequest, "request must set jsonrpc \"2.0\" and a non-empty method")
	case envNotification:
		req := Request{
			JSONRPC: pe.ver,
			Method:  pe.method,
			Params:  pe.params,
		}
		return s.dispatch(ctx, &req, true)
	}

	rawID := pe.rawID
	req := Request{
		JSONRPC: pe.ver,
		ID:      rawID,
		Method:  pe.method,
		Params:  pe.params,
	}

	entry := preEntry
	if entry == nil {
		reqCtx, reqCancel := context.WithCancel(ctx)
		entry = s.registerInflightEntry(rawID, reqCtx, reqCancel)
		defer s.releaseInflightEntry(entry)
	}
	if entry != nil && entry.ctx.Err() != nil {
		// Request was canceled before execution started (e.g. immediate
		// notifications/cancelled or canceled while waiting in the FIFO queue).
		return errorResponse(rawID, ErrCodeRequestCancelled, "request canceled")
	}
	if cost, isMutation := mutationResponseBoundsFromParsed(pe, 0); isMutation && cost > maxFrameBytes {
		// Reject oversized-response mutations before dispatching so a committed
		// write never has its success receipt replaced in writeBoundedResponse.
		return errorResponse(rawID, ErrCodeInvalidParams, "mutation response exceeds maximum frame size")
	}
	execCtx := ctx
	if entry != nil {
		execCtx = entry.ctx
	}
	resp := s.dispatch(execCtx, &req, false)
	if entry != nil && errors.Is(entry.ctx.Err(), context.Canceled) && resp != nil && resp.Error == nil {
		if tr, ok := resp.Result.(CallToolResult); ok && tr.canceled {
			return errorResponse(rawID, ErrCodeRequestCancelled, "request canceled")
		}
	}
	return resp
}

// isValidRequestID enforces MCP request ID rules: string or integer syntax
// (<= 4 KiB raw JSON; rejecting null, booleans, fractional/exponent floats,
// oversized IDs, arrays, and objects).
func isValidRequestID(raw []byte) bool {
	if len(raw) == 0 || len(raw) > maxRequestIDBytes || bytes.Equal(raw, []byte("null")) {
		return false
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return true
	}
	var n json.Number
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&n); err == nil {
		var extra any
		if dec.Decode(&extra) == io.EOF {
			ns := string(n)
			if (raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9')) && !strings.ContainsAny(ns, ".eE") {
				return true
			}
		}
	}
	return false
}

func (s *Server) writeBoundedResponse(w io.Writer, resp *Response) error {
	data, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("marshal json-rpc response: %w", err)
	}
	if len(data)+1 > maxFrameBytes {
		fallback := errorResponse(resp.ID, ErrCodeInvalidRequest, "response exceeds maximum frame size")
		data, err = json.Marshal(fallback)
		if err != nil {
			return fmt.Errorf("marshal json-rpc fallback response: %w", err)
		}
	}
	return s.writeRawFrame(w, data)
}

func (s *Server) writePayload(w io.Writer, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal json-rpc payload: %w", err)
	}
	return s.writeRawFrame(w, data)
}

func (s *Server) writeRawFrame(w io.Writer, data []byte) error {
	frame := append(data, '\n')
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := w.Write(frame)
	return err
}

func okResponse(id json.RawMessage, result any) *Response {
	return &Response{
		JSONRPC: JSONRPCVersion,
		ID:      id,
		Result:  result,
	}
}

func errorResponse(id json.RawMessage, code int, msg string) *Response {
	if len(bytes.TrimSpace(id)) == 0 {
		id = json.RawMessage("null")
	}
	return &Response{
		JSONRPC: JSONRPCVersion,
		ID:      id,
		Error: &RPCError{
			Code:    code,
			Message: msg,
		},
	}
}

func invalidParamsError(msg string) *RPCError {
	return &RPCError{
		Code:    ErrCodeInvalidParams,
		Message: truncateUTF8Bytes(msg, maxSanitizedErrorBytes),
	}
}
