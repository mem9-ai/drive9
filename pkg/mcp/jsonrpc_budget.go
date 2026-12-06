package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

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

func buildQueueOverflowPayload(line []byte, maxBytes int) []byte {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	if !json.Valid(trimmed) {
		b, _ := json.Marshal(errorResponse(json.RawMessage("null"), ErrCodeParse, "invalid JSON"))
		return b
	}
	compactBusy := func() []byte {
		b, _ := json.Marshal(errorResponse(json.RawMessage("null"), ErrCodeServerBusy, "pending request queue full"))
		return b
	}
	if trimmed[0] == '[' {
		var items []json.RawMessage
		if json.Unmarshal(trimmed, &items) != nil || len(items) == 0 || len(items) > maxBatchItems {
			b, _ := json.Marshal(errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "invalid or oversized JSON-RPC batch"))
			return b
		}
		encoded := make([]json.RawMessage, 0, len(items))
		usedPlusOne := 1 // len(json.Marshal(encoded)) == 1 + sum(len(item_k)+1)
		anyReply := false
		for _, item := range items {
			r := rejectItemQueueFull(item)
			if r == nil {
				continue
			}
			anyReply = true
			rb, err := json.Marshal(r)
			if err != nil || maxBytes <= 0 || usedPlusOne+len(rb)+1 > maxBytes {
				// Collapse to a single compact busy envelope when per-item replies
				// (e.g. 1,024 HTML-escaped 4 KiB IDs -> ~25.2 MiB) would exceed the
				// remaining maxOverflowBytes budget.
				return compactBusy()
			}
			usedPlusOne += len(rb) + 1
			encoded = append(encoded, json.RawMessage(rb))
		}
		if !anyReply {
			return nil
		}
		b, _ := json.Marshal(encoded)
		return b
	}
	r := rejectItemQueueFull(trimmed)
	if r == nil {
		return nil
	}
	b, _ := json.Marshal(r)
	if maxBytes <= 0 || len(b) > maxBytes {
		return compactBusy()
	}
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
// len(json.Marshal(resp))+1 for any mutating tools/call item (derived directly
// from toolRegistry's !spec.readOnly metadata), accounting for double-JSON
// escaping of echoed path / src+dst strings regardless of path length.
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
	spec, ok := lookupToolSpec(params.Name)
	if !ok || spec.readOnly {
		return minBound, false
	}
	if spec.receiptBound == nil {
		// Fail closed if a future mutating tool is added without a receipt bound.
		return maxFrameBytes + 1, true
	}
	idBytes := marshaledRawIDBytes(rawID)
	pathCost := spec.receiptBound(params.Arguments)
	total := idBytes + pathCost + 7*maxSanitizedErrorBytes + 4096
	if rejLen+1 > total {
		total = rejLen + 1
	}
	return total, true
}

func singlePathReceiptBound(rawArgs json.RawMessage) int {
	argTrim := bytes.TrimSpace(rawArgs)
	var a struct {
		Path string `json:"path"`
	}
	if len(argTrim) == 0 || argTrim[0] != '{' || json.Unmarshal(argTrim, &a) != nil {
		return 0
	}
	return escapedDisplayPathBound(a.Path)
}

func pairPathReceiptBound(rawArgs json.RawMessage) int {
	argTrim := bytes.TrimSpace(rawArgs)
	var a struct {
		Src string `json:"src"`
		Dst string `json:"dst"`
	}
	if len(argTrim) == 0 || argTrim[0] != '{' || json.Unmarshal(argTrim, &a) != nil {
		return 0
	}
	return escapedDisplayPathBound(a.Src) + escapedDisplayPathBound(a.Dst)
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
