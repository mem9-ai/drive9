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
)

const (
	maxBatchResponseBytes  = maxFrameBytes
	batchItemHeadroomBytes = 6 * 1024 * 1024
)

type readLineResult struct {
	line []byte
	err  error
}

// Serve reads newline-delimited JSON-RPC 2.0 messages from r and writes
// responses to w until EOF or ctx cancellation. Requests execute in strict FIFO
// order while the control loop remains responsive to ctx cancellation (even
// during a blocked stdout write) and notifications/cancelled frames.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	br := bufio.NewReaderSize(r, 64*1024)
	lineCh := make(chan readLineResult, 4)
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
		queue      []readLineResult
		inputEOF   bool
		activeDone chan error
	)

	startNext := func() {
		for activeDone == nil && len(queue) > 0 {
			item := queue[0]
			queue = queue[1:]

			if item.err != nil {
				if errors.Is(item.err, io.EOF) {
					inputEOF = true
					if len(bytes.TrimSpace(item.line)) == 0 {
						continue
					}
					ch := make(chan error, 1)
					activeDone = ch
					go func(ln []byte) {
						ch <- s.handleLine(ctx, ln, w)
					}(item.line)
					return
				}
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
				continue
			}
			ch := make(chan error, 1)
			activeDone = ch
			go func(ln []byte) {
				ch <- s.handleLine(ctx, ln, w)
			}(item.line)
			return
		}
	}

	for {
		startNext()
		if activeDone == nil && inputEOF && len(queue) == 0 {
			return nil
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

		case item, ok := <-lineCh:
			if !ok {
				lineCh = nil
				inputEOF = true
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if item.err == nil {
				if targetID, isCancel := parseCancelNotificationLine(item.line); isCancel {
					s.cancelInflight(targetID)
					continue
				}
			}
			queue = append(queue, item)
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

func (s *Server) registerInflight(rawID json.RawMessage, cancel context.CancelFunc) string {
	key, ok := canonicalIDKey(rawID)
	if !ok {
		return ""
	}
	s.inflightMu.Lock()
	s.inflight[key] = cancel
	s.inflightMu.Unlock()
	return key
}

func (s *Server) unregisterInflight(key string) {
	if key == "" {
		return
	}
	s.inflightMu.Lock()
	delete(s.inflight, key)
	s.inflightMu.Unlock()
}

func (s *Server) cancelInflight(rawID json.RawMessage) {
	key, ok := canonicalIDKey(rawID)
	if !ok {
		return
	}
	s.inflightMu.Lock()
	cancel := s.inflight[key]
	s.inflightMu.Unlock()
	if cancel != nil {
		cancel()
	}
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

func (s *Server) handleLine(ctx context.Context, line []byte, w io.Writer) error {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '[' {
		return s.handleBatch(ctx, trimmed, w)
	}
	resp := s.handleSingleRaw(ctx, trimmed)
	if resp == nil {
		return nil
	}
	return s.writePayload(w, resp)
}

func (s *Server) handleBatch(ctx context.Context, raw []byte, w io.Writer) error {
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

	encodedResps := make([]json.RawMessage, 0, len(items))
	usedBytes := 2 // '[' and ']'
	for i, item := range items {
		var resp *Response
		if i > 0 && usedBytes > maxBatchResponseBytes-batchItemHeadroomBytes {
			resp = rejectBatchItemOverBudget(item)
		} else {
			resp = s.handleSingleRaw(ctx, item)
		}
		if resp == nil {
			continue
		}
		b, err := json.Marshal(resp)
		if err != nil {
			return fmt.Errorf("marshal batch response item: %w", err)
		}
		usedBytes += len(b) + 1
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
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request id must be a string or number")
	}
	return errorResponse(rawID, ErrCodeInvalidRequest, "batch response size budget exceeded")
}

type rawRequestEnvelope struct {
	JSONRPC json.RawMessage `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  json.RawMessage `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func (s *Server) handleSingleRaw(ctx context.Context, raw []byte) *Response {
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

	reqCtx, reqCancel := context.WithCancel(ctx)
	key := s.registerInflight(rawID, reqCancel)
	defer func() {
		s.unregisterInflight(key)
		reqCancel()
	}()
	return s.dispatch(reqCtx, &req, false)
}

// isValidRequestID enforces MCP request ID rules: string or integer only
// (rejecting null, booleans, fractional/exponent floats, arrays, and objects).
func isValidRequestID(raw []byte) bool {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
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
		ns := string(n)
		if (raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9')) && !strings.ContainsAny(ns, ".eE") {
			if _, parseErr := strconv.ParseInt(ns, 10, 64); parseErr == nil {
				return true
			}
		}
	}
	return false
}

func (s *Server) writePayload(w io.Writer, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal json-rpc payload: %w", err)
	}
	data = append(data, '\n')
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = w.Write(data)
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
		Message: msg,
	}
}
