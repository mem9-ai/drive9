package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

type readLineResult struct {
	line []byte
	err  error
}

// Serve reads newline-delimited JSON-RPC 2.0 messages from r and writes
// responses to w until EOF or ctx cancellation. Blocking reads are performed
// in a helper goroutine so ctx cancellation interrupts an idle stdio loop.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	br := bufio.NewReaderSize(r, 64*1024)
	lineCh := make(chan readLineResult, 1)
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

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case item, ok := <-lineCh:
			if !ok {
				return nil
			}
			if item.err != nil {
				if errors.Is(item.err, io.EOF) {
					if len(bytes.TrimSpace(item.line)) == 0 {
						return nil
					}
					if writeErr := s.handleLine(ctx, item.line, w); writeErr != nil {
						return writeErr
					}
					return nil
				}
				if errors.Is(item.err, errFrameTooLarge) {
					resp := errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, item.err.Error())
					if writeErr := s.writePayload(w, resp); writeErr != nil {
						return writeErr
					}
					continue
				}
				return item.err
			}
			if len(bytes.TrimSpace(item.line)) == 0 {
				continue
			}
			if err := s.handleLine(ctx, item.line, w); err != nil {
				return err
			}
		}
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
	resps := make([]*Response, 0, len(items))
	for _, item := range items {
		if resp := s.handleSingleRaw(ctx, item); resp != nil {
			resps = append(resps, resp)
		}
	}
	if len(resps) == 0 {
		return nil
	}
	return s.writePayload(w, resps)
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
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request id must be a string or number")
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
	return s.dispatch(ctx, &req, !hasID)
}

// isValidRequestID enforces MCP / JSON-RPC 2.0 request ID rules: string or
// number only (rejecting null, booleans, arrays, and objects).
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
		// Ensure the entire raw value is a valid JSON number, not a bool/object.
		if raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9') {
			return true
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
