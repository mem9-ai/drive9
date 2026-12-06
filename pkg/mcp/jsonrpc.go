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

	// maxQueuedFrames and maxQueuedBytes bound pending executable requests while
	// an active request runs or stdout is blocked. When the executable queue is
	// full, Serve continues reading stdin so notifications/cancelled still reaches
	// active/queued requests while shedding excess ordinary or oversized-frame
	// errors into compact pre-encoded responses up to maxOverflowBytes (4 MiB).
	// Once overflowBytes >= maxOverflowBytes, stdin reading pauses (recvCh = nil)
	// as the terminal backpressure bound until responses drain or ctx cancels.
	maxQueuedFrames  = 12
	lineChanBuffer   = maxQueuedFrames + 4
	maxQueuedBytes   = 4 * 1024 * 1024
	maxOverflowBytes = 4 * 1024 * 1024
)

type readLineResult struct {
	line []byte
	err  error
}

type inflightEntry struct {
	key      string
	ctx      context.Context
	cancel   context.CancelFunc
	once     sync.Once
	released bool
}

type queuedFrame struct {
	line       []byte
	err        error
	entries    []*inflightEntry
	preEncoded []byte
}

// Serve reads newline-delimited JSON-RPC 2.0 messages from r and writes
// responses to w until EOF or ctx cancellation. Requests execute in strict FIFO
// order while the control loop remains responsive to ctx cancellation (even
// during a blocked stdout write) and notifications/cancelled frames (including
// immediate post-request, queued-request, and full-exec-queue cancellations up
// to the maxOverflowBytes backpressure ceiling).
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	br := bufio.NewReaderSize(r, 64*1024)
	lineCh := make(chan readLineResult, lineChanBuffer)
	go func() {
		defer close(lineCh)
		for {
			line, err := readBoundedLine(br, maxFrameBytes)
			select {
			case lineCh <- readLineResult{line: line, err: err}:
			case <-ctx.Done():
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
				if errors.Is(item.err, errFrameTooLarge) {
					ch := make(chan error, 1)
					activeDone = ch
					go func(msg string) {
						ch <- s.writePayload(w, errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, msg))
					}(item.err.Error())
					return
				}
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
		if activeDone == nil && execFrames > 0 {
			// When idle, the head executable frame is about to be dispatched by
			// startNext(); count only frames queued behind that head against the
			// pending queue cap.
			pendingFrames--
			for i := range queue {
				if queue[i].preEncoded == nil {
					pendingBytes -= len(queue[i].line)
					break
				}
			}
		}
		return pendingFrames < maxQueuedFrames && pendingBytes < maxQueuedBytes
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
			preEncoded := buildQueueOverflowPayload(item.line)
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
		for canReadLine() {
			select {
			case item, ok := <-lineCh:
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
			if ctx.Err() != nil {
				return ctx.Err()
			}
			ingestItem(item, ok)
		}
	}
}

func parseCancelNotificationLine(line []byte) (json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return nil, false
	}
	var env rawRequestEnvelope
	if json.Unmarshal(trimmed, &env) != nil || len(bytes.TrimSpace(env.ID)) != 0 {
		return nil, false
	}
	var ver, method string
	if json.Unmarshal(env.JSONRPC, &ver) != nil || ver != JSONRPCVersion {
		return nil, false
	}
	if json.Unmarshal(env.Method, &method) != nil || method != "notifications/cancelled" {
		return nil, false
	}
	var params CancelledParams
	if len(env.Params) == 0 || json.Unmarshal(env.Params, &params) != nil {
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
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return nil
	}
	var env rawRequestEnvelope
	if json.Unmarshal(trimmed, &env) != nil {
		return nil
	}
	rawID := bytes.TrimSpace(env.ID)
	if len(rawID) == 0 || !isValidRequestID(rawID) {
		return nil
	}
	var ver, method string
	if len(env.JSONRPC) == 0 || json.Unmarshal(env.JSONRPC, &ver) != nil || ver != JSONRPCVersion {
		return nil
	}
	if len(env.Method) == 0 || json.Unmarshal(env.Method, &method) != nil || strings.TrimSpace(method) == "" {
		return nil
	}
	reqCtx, reqCancel := context.WithCancel(ctx)
	return s.registerInflightEntry(rawID, reqCtx, reqCancel)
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
		entry.released = true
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

func (s *Server) handleBatchWithEntries(ctx context.Context, raw []byte, entries []*inflightEntry, w io.Writer) error {
	if !json.Valid(raw) {
		return s.writePayload(w, errorResponse(json.RawMessage("null"), ErrCodeParse, "invalid JSON batch"))
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return s.writePayload(w, errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, fmt.Sprintf("invalid JSON-RPC batch: %v", err)))
	}
	if len(items) == 0 {
		return s.writePayload(w, errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "empty JSON-RPC batch"))
	}
	if len(items) > maxBatchItems {
		return s.writePayload(w, errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, fmt.Sprintf("JSON-RPC batch exceeds maximum %d items", maxBatchItems)))
	}

	// Precompute exact rejection payloads and suffix byte budgets so the
	// serialized batch array is mathematically guaranteed <= maxBatchResponseBytes
	// regardless of double-JSON control-char escaping, oversized IDs, or
	// trailing rejected items, while never dropping an executed mutation's reply.
	rejectResps := make([][]byte, len(items))
	suffixCost := make([]int, len(items)+1)
	for i := len(items) - 1; i >= 0; i-- {
		rej := rejectBatchItemOverBudget(items[i])
		if rej == nil {
			suffixCost[i] = suffixCost[i+1]
			continue
		}
		rb, err := json.Marshal(rej)
		if err != nil {
			return fmt.Errorf("marshal batch rejection item: %w", err)
		}
		rejectResps[i] = rb
		suffixCost[i] = suffixCost[i+1] + len(rb) + 1
	}

	encodedResps := make([]json.RawMessage, 0, len(items))
	// For m >= 1 elements, len(json.Marshal(encodedResps)) == 1 + sum(len(r_k)+1).
	usedPlusOne := 1
	budgetExceeded := false

	for i, item := range items {
		minExecCost, isMutation := mutationResponseUpperBound(item, len(rejectResps[i]))
		if budgetExceeded || usedPlusOne+minExecCost+suffixCost[i+1] > maxBatchResponseBytes {
			budgetExceeded = true
			s.releaseInflightEntry(entryAt(entries, i))
			if rb := rejectResps[i]; rb != nil {
				usedPlusOne += len(rb) + 1
				encodedResps = append(encodedResps, json.RawMessage(rb))
			}
			continue
		}

		resp := s.handleSingleRawWithEntry(ctx, item, entryAt(entries, i))
		if resp == nil {
			continue
		}
		b, err := json.Marshal(resp)
		if err != nil {
			return fmt.Errorf("marshal batch response item: %w", err)
		}
		if !isMutation && usedPlusOne+len(b)+1+suffixCost[i+1] > maxBatchResponseBytes {
			// Read-only responses exceeding remaining budget fall back to the
			// pre-sized rejection; mutating requests already reserved their exact
			// worst-case response bound above so their receipts are never replaced.
			budgetExceeded = true
			rb := rejectResps[i]
			if rb == nil {
				rb, err = json.Marshal(errorResponse(resp.ID, ErrCodeInvalidRequest, "batch response size budget exceeded"))
				if err != nil {
					return fmt.Errorf("marshal batch fallback item: %w", err)
				}
			}
			usedPlusOne += len(rb) + 1
			encodedResps = append(encodedResps, json.RawMessage(rb))
			continue
		}
		usedPlusOne += len(b) + 1
		encodedResps = append(encodedResps, json.RawMessage(b))
	}

	if len(encodedResps) == 0 {
		return nil
	}
	return s.writePayload(w, encodedResps)
}

func rejectBatchItemOverBudget(raw []byte) *Response {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "batch response size budget exceeded")
	}
	var env rawRequestEnvelope
	if json.Unmarshal(trimmed, &env) != nil {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "batch response size budget exceeded")
	}
	rawID := bytes.TrimSpace(env.ID)
	if len(rawID) == 0 {
		// Notification: produce no response and execute no side effects.
		var ver, method string
		if json.Unmarshal(env.JSONRPC, &ver) == nil && ver == JSONRPCVersion &&
			json.Unmarshal(env.Method, &method) == nil && strings.TrimSpace(method) != "" {
			return nil
		}
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "batch response size budget exceeded")
	}
	if !isValidRequestID(rawID) {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request id must be a string or integer")
	}
	return errorResponse(rawID, ErrCodeInvalidRequest, "batch response size budget exceeded")
}

type rawRequestEnvelope struct {
	JSONRPC json.RawMessage `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  json.RawMessage `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func (s *Server) handleSingleRawWithEntry(ctx context.Context, raw []byte, preEntry *inflightEntry) *Response {
	defer s.releaseInflightEntry(preEntry)

	trimmed := bytes.TrimSpace(raw)
	if !json.Valid(trimmed) {
		return errorResponse(json.RawMessage("null"), ErrCodeParse, "invalid JSON")
	}
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "JSON-RPC request must be an object")
	}

	var env rawRequestEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, fmt.Sprintf("invalid JSON-RPC request: %v", err))
	}

	rawID := bytes.TrimSpace(env.ID)
	hasID := len(rawID) > 0
	if hasID && !isValidRequestID(rawID) {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request id must be a string or integer")
	}
	respID := json.RawMessage("null")
	if hasID {
		respID = rawID
	}

	var ver string
	if len(env.JSONRPC) == 0 || json.Unmarshal(env.JSONRPC, &ver) != nil || ver != JSONRPCVersion {
		return errorResponse(respID, ErrCodeInvalidRequest, "request must set jsonrpc \"2.0\" and a non-empty method")
	}
	var method string
	if len(env.Method) == 0 || json.Unmarshal(env.Method, &method) != nil || strings.TrimSpace(method) == "" {
		return errorResponse(respID, ErrCodeInvalidRequest, "request must set jsonrpc \"2.0\" and a non-empty method")
	}

	req := Request{
		JSONRPC: ver,
		ID:      rawID,
		Method:  method,
		Params:  env.Params,
	}
	if !hasID {
		return s.dispatch(ctx, &req, true)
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
		return errorResponse(rawID, ErrCodeInternal, "request canceled")
	}
	if cost, isMutation := mutationResponseUpperBound(trimmed, 0); isMutation && cost > maxFrameBytes {
		// Reject oversized-response mutations before dispatching so a committed
		// write never has its success receipt replaced in writeBoundedResponse.
		return errorResponse(rawID, ErrCodeInvalidParams, "mutation response exceeds maximum frame size")
	}
	execCtx := ctx
	if entry != nil {
		execCtx = entry.ctx
	}
	return s.dispatch(execCtx, &req, false)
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

func buildQueueOverflowPayload(line []byte) []byte {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	if !json.Valid(trimmed) {
		b, _ := json.Marshal(errorResponse(json.RawMessage("null"), ErrCodeParse, "invalid JSON"))
		return b
	}
	if trimmed[0] == '[' {
		var items []json.RawMessage
		if json.Unmarshal(trimmed, &items) != nil || len(items) == 0 || len(items) > maxBatchItems {
			b, _ := json.Marshal(errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "invalid or oversized JSON-RPC batch"))
			return b
		}
		resps := make([]*Response, 0, len(items))
		for _, item := range items {
			if r := rejectItemQueueFull(item); r != nil {
				resps = append(resps, r)
			}
		}
		if len(resps) == 0 {
			return nil
		}
		b, _ := json.Marshal(resps)
		return b
	}
	r := rejectItemQueueFull(trimmed)
	if r == nil {
		return nil
	}
	b, _ := json.Marshal(r)
	return b
}

func rejectItemQueueFull(raw []byte) *Response {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "JSON-RPC request must be an object")
	}
	var env rawRequestEnvelope
	if json.Unmarshal(trimmed, &env) != nil {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "invalid JSON-RPC request")
	}
	rawID := bytes.TrimSpace(env.ID)
	if len(rawID) == 0 {
		var ver, method string
		if json.Unmarshal(env.JSONRPC, &ver) == nil && ver == JSONRPCVersion &&
			json.Unmarshal(env.Method, &method) == nil && strings.TrimSpace(method) != "" {
			return nil
		}
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request must set jsonrpc \"2.0\" and a non-empty method")
	}
	if !isValidRequestID(rawID) {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request id must be a string or integer")
	}
	return errorResponse(rawID, ErrCodeServerBusy, "pending request queue full")
}

// mutationResponseUpperBound computes a strict pre-execution byte upper bound on
// len(json.Marshal(resp))+1 for any mutating tools/call item, accounting for
// double-JSON escaping of echoed path / src+dst strings regardless of path length.
func mutationResponseUpperBound(raw []byte, rejLen int) (int, bool) {
	minBound := minReadItemBudget
	if rejLen+1 > minBound {
		minBound = rejLen + 1
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return minBound, false
	}
	var env rawRequestEnvelope
	if json.Unmarshal(trimmed, &env) != nil {
		return minBound, false
	}
	rawID := bytes.TrimSpace(env.ID)
	if len(rawID) == 0 || !isValidRequestID(rawID) {
		return minBound, false
	}
	var ver, method string
	if json.Unmarshal(env.JSONRPC, &ver) != nil || ver != JSONRPCVersion {
		return minBound, false
	}
	if json.Unmarshal(env.Method, &method) != nil || method != "tools/call" {
		return minBound, false
	}
	var params CallToolParams
	if json.Unmarshal(env.Params, &params) != nil {
		return minBound, false
	}
	switch params.Name {
	case "drive9_write", "drive9_append", "drive9_mkdir", "drive9_mv", "drive9_rm":
	default:
		return minBound, false
	}
	idBytes := marshaledRawIDBytes(rawID)
	var pathArgs struct {
		Path string `json:"path"`
		Src  string `json:"src"`
		Dst  string `json:"dst"`
	}
	argTrim := bytes.TrimSpace(params.Arguments)
	if len(argTrim) == 0 || argTrim[0] != '{' || json.Unmarshal(argTrim, &pathArgs) != nil {
		total := idBytes + 7*maxSanitizedErrorBytes + 4096
		if rejLen+1 > total {
			total = rejLen + 1
		}
		return total, true
	}
	pathCost := escapedDisplayPathBound(pathArgs.Path) +
		escapedDisplayPathBound(pathArgs.Src) +
		escapedDisplayPathBound(pathArgs.Dst)
	total := idBytes + pathCost + 7*maxSanitizedErrorBytes + 4096
	if rejLen+1 > total {
		total = rejLen + 1
	}
	return total, true
}

func marshaledRawIDBytes(rawID []byte) int {
	if encoded, err := json.Marshal(json.RawMessage(rawID)); err == nil {
		return len(encoded)
	}
	return 6 * len(rawID)
}

func escapedDisplayPathBound(raw string) int {
	if raw == "" {
		return 16
	}
	cleaned, err := normalizePath(raw, true)
	if err != nil {
		// Invalid paths fail before any Backend mutation and are truncated to maxSanitizedErrorBytes.
		return 16
	}
	n := 16
	for i := 0; i < len(cleaned); i++ {
		b := cleaned[i]
		switch {
		case b == '"' || b == '\\':
			n += 4
		case b == '\n' || b == '\r' || b == '\t':
			n += 3
		case b < 0x20 || b == '<' || b == '>' || b == '&' || b >= 0x80:
			n += 7
		default:
			n++
		}
	}
	return n
}
