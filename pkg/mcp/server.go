package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/mem9-ai/drive9/pkg/buildinfo"
)

const (
	// DefaultMaxReadBytes caps drive9_read output so agents do not exhaust
	// their context window on large files.
	DefaultMaxReadBytes = 256 * 1024

	// HardMaxReadBytes is the upper limit accepted for drive9_read max_bytes.
	HardMaxReadBytes = 4 * 1024 * 1024

	// HardMaxWriteBytes bounds single-call UTF-8 write/append payloads.
	HardMaxWriteBytes = 4 * 1024 * 1024

	// maxFrameBytes caps one inbound JSON-RPC stdio line. 28 MiB accommodates
	// worst-case 6x \u00xx JSON escaping of a 4 MiB string plus envelope overhead.
	maxFrameBytes = 28 * 1024 * 1024

	defaultGrepLimit = 20
	maxGrepLimit     = 100

	// DefaultMaxListEntries bounds a single drive9_ls response so large
	// directories cannot exhaust host or server memory.
	DefaultMaxListEntries = 1000
	maxListResponseBytes  = 8 * 1024 * 1024
)

// Config configures a drive9 MCP server instance.
type Config struct {
	Backend       Backend
	RootPrefix    string
	ReadOnly      bool
	MaxReadBytes  int64
	ServerVersion string
}

// Server implements a line-delimited JSON-RPC 2.0 MCP server over stdio.
type Server struct {
	backend       Backend
	rootPrefix    string
	readOnly      bool
	maxReadBytes  int64
	serverVersion string

	mu                  sync.Mutex
	inflightMu          sync.Mutex
	inflight            map[string][]*inflightEntry
	queuedFrames        atomic.Int64
	queuedBytes         atomic.Int64
	overflowBytes       atomic.Int64
	prefetchedBytes     atomic.Int64 // live reader-buffered bytes in lineCh (gated at >=2 frames once >=maxQueuedBytes, and 0 new reads once overflowBytes>=maxOverflowBytes)
	peakPrefetchedBytes atomic.Int64 // high-water mark of prefetchedBytes observed during Serve
	readerGated         atomic.Bool  // true while the reader goroutine is parked inside prefetchGate.waitBeforeRead
}

// NewWithConfig validates cfg and returns an initialized MCP Server.
func NewWithConfig(cfg Config) (*Server, error) {
	if cfg.Backend == nil {
		return nil, fmt.Errorf("mcp backend is required")
	}

	root := "/"
	if cfg.RootPrefix != "" {
		var err error
		root, err = normalizePath(cfg.RootPrefix, true)
		if err != nil {
			return nil, fmt.Errorf("invalid root prefix %q: %w", cfg.RootPrefix, err)
		}
	}

	maxRead := cfg.MaxReadBytes
	if maxRead == 0 {
		maxRead = DefaultMaxReadBytes
	}
	if maxRead < 1 || maxRead > HardMaxReadBytes {
		return nil, fmt.Errorf("max_read_bytes must be between 1 and %d, got %d", HardMaxReadBytes, maxRead)
	}

	ver := strings.TrimSpace(cfg.ServerVersion)
	if ver == "" {
		ver = buildinfo.Version
	}

	return &Server{
		backend:       cfg.Backend,
		rootPrefix:    root,
		readOnly:      cfg.ReadOnly,
		maxReadBytes:  maxRead,
		serverVersion: ver,
		inflight:      make(map[string][]*inflightEntry),
	}, nil
}

func (s *Server) dispatch(ctx context.Context, req *Request, isNotification bool) *Response {
	switch req.Method {
	case "initialize":
		if isNotification {
			return nil
		}
		var params InitializeParams
		if len(req.Params) > 0 && string(bytes.TrimSpace(req.Params)) != "null" {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return errorResponse(req.ID, ErrCodeInvalidParams, fmt.Sprintf("invalid initialize params: %v", err))
			}
		}
		proto := DefaultProtocolVersion
		if supportedProtocolVersions[params.ProtocolVersion] {
			proto = params.ProtocolVersion
		}
		instructions := "TiDB Cloud Filesystem provides persistent network storage for AI agents. Files persist across sessions and support hybrid semantic/BM25 search via drive9_grep. Paths use leading '/' (for example '/notes/plan.md')."
		if s.rootPrefix != "/" {
			instructions += " Operations are client-scoped under a configured root prefix; server-side symlinks are resolved by the server (use an fs_scoped token for server-enforced isolation)."
		}
		if s.readOnly {
			instructions += " Server is running in read-only mode."
		}
		return okResponse(req.ID, InitializeResult{
			ProtocolVersion: proto,
			Capabilities: ServerCapabilities{
				Tools: &ToolsCapability{ListChanged: false},
			},
			ServerInfo: ServerInfo{
				Name:    "drive9",
				Version: s.serverVersion,
			},
			Instructions: instructions,
		})

	case "notifications/initialized":
		return nil

	case "notifications/cancelled":
		if !isNotification {
			return errorResponse(req.ID, ErrCodeInvalidRequest, "notifications/cancelled must not include an id")
		}
		var params CancelledParams
		if len(req.Params) > 0 && json.Unmarshal(req.Params, &params) == nil {
			s.cancelInflight(params.RequestID)
		}
		return nil

	case "ping":
		if isNotification {
			return nil
		}
		return okResponse(req.ID, map[string]any{})

	case "tools/list":
		if isNotification {
			return nil
		}
		return okResponse(req.ID, ListToolsResult{Tools: s.listTools()})

	case "tools/call":
		if isNotification {
			return nil
		}
		var params CallToolParams
		if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
			return errorResponse(req.ID, ErrCodeInvalidParams, "tools/call requires a non-empty tool name")
		}
		return s.handleToolCall(ctx, req.ID, params)

	default:
		if isNotification {
			return nil
		}
		return errorResponse(req.ID, ErrCodeMethodNotFound, fmt.Sprintf("method not found: %s", req.Method))
	}
}
