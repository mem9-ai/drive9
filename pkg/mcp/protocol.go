// Package mcp provides a zero-dependency stdio Model Context Protocol (MCP)
// server exposing drive9 filesystem and semantic search tools to AI agents.
package mcp

import "encoding/json"

const (
	// JSONRPCVersion is the required JSON-RPC version string.
	JSONRPCVersion = "2.0"

	// DefaultProtocolVersion is returned when the client requests an
	// unsupported or empty MCP protocol version.
	DefaultProtocolVersion = "2025-03-26"

	// Standard JSON-RPC 2.0 error codes.
	ErrCodeParse          = -32700
	ErrCodeInvalidRequest = -32600
	ErrCodeMethodNotFound = -32601
	ErrCodeInvalidParams  = -32602
	ErrCodeInternal       = -32603
	ErrCodeServerBusy     = -32000

	// ErrCodeRequestCancelled (-32800, outside JSON-RPC 2.0's reserved
	// -32768..-32000 range) is drive9's explicit convention for cancelled
	// requests so hosts never mistake cancellation for -32603 InternalError
	// (MCP itself specifies that senders ignore late responses for cancelled IDs).
	ErrCodeRequestCancelled = -32800
)

var supportedProtocolVersions = map[string]bool{
	"2024-11-05": true,
	"2025-03-26": true,
	"2025-06-18": true,
}

// Request is an inbound JSON-RPC 2.0 message. Notifications have a nil/empty ID.
// Per MCP request-ID rules, ID must be a string or integer syntax (null, booleans,
// fractional/exponent numbers, arrays, and objects are intentionally rejected as InvalidRequest).
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// Response is an outbound JSON-RPC 2.0 message.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// RPCError carries a JSON-RPC 2.0 error payload.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// InitializeParams matches MCP initialize request params.
type InitializeParams struct {
	ProtocolVersion string `json:"protocolVersion"`
}

// CancelledParams matches MCP notifications/cancelled params.
type CancelledParams struct {
	RequestID json.RawMessage `json:"requestId"`
	Reason    string          `json:"reason,omitempty"`
}

// InitializeResult matches MCP initialize response result.
type InitializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    ServerCapabilities `json:"capabilities"`
	ServerInfo      ServerInfo         `json:"serverInfo"`
	Instructions    string             `json:"instructions,omitempty"`
}

// ServerCapabilities declares supported MCP server features.
type ServerCapabilities struct {
	Tools *ToolsCapability `json:"tools,omitempty"`
}

// ToolsCapability indicates the server serves tools.
type ToolsCapability struct {
	ListChanged bool `json:"listChanged"`
}

// ServerInfo identifies this MCP server.
type ServerInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// ToolAnnotations communicates safety hints to MCP hosts.
type ToolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

// Tool describes one callable MCP tool and its JSON Schema input contract.
type Tool struct {
	Name        string           `json:"name"`
	Description string           `json:"description"`
	InputSchema map[string]any   `json:"inputSchema"`
	Annotations *ToolAnnotations `json:"annotations,omitempty"`
}

// ListToolsResult is the response for tools/list.
type ListToolsResult struct {
	Tools []Tool `json:"tools"`
}

// CallToolParams is the request payload for tools/call.
type CallToolParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

// TextContent is an MCP text content block.
type TextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// CallToolResult is the response payload for tools/call.
type CallToolResult struct {
	Content  []TextContent `json:"content"`
	IsError  bool          `json:"isError,omitempty"`
	canceled bool          `json:"-"`
}
