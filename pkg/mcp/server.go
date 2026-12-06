package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/backend"
	"github.com/mem9-ai/drive9/pkg/buildinfo"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/pathutil"
	"github.com/mem9-ai/drive9/pkg/tagutil"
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

	mu sync.Mutex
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
	}, nil
}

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
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return s.writePayload(w, errorResponse(json.RawMessage("null"), ErrCodeParse, fmt.Sprintf("invalid JSON batch: %v", err)))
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

func (s *Server) handleSingleRaw(ctx context.Context, raw []byte) *Response {
	var req Request
	if err := json.Unmarshal(raw, &req); err != nil {
		return errorResponse(json.RawMessage("null"), ErrCodeParse, fmt.Sprintf("invalid JSON: %v", err))
	}

	rawID := bytes.TrimSpace(req.ID)
	hasID := len(rawID) > 0
	if hasID && !isValidRequestID(rawID) {
		return errorResponse(json.RawMessage("null"), ErrCodeInvalidRequest, "request id must be a string or number")
	}
	if req.JSONRPC != JSONRPCVersion || strings.TrimSpace(req.Method) == "" {
		respID := json.RawMessage("null")
		if hasID {
			respID = rawID
		}
		return errorResponse(respID, ErrCodeInvalidRequest, "request must set jsonrpc \"2.0\" and a non-empty method")
	}

	isNotification := !hasID
	req.ID = rawID
	return s.dispatch(ctx, &req, isNotification)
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
		instructions := "TiDB Cloud FileSystem provides persistent network storage for AI agents. Files persist across sessions and support hybrid semantic/BM25 search via drive9_grep. Paths use leading '/' (for example '/notes/plan.md')."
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

	case "notifications/initialized", "notifications/cancelled":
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

func (s *Server) listTools() []Tool {
	tools := []Tool{
		{
			Name:        "drive9_ls",
			Description: "List files and subdirectories in a TiDB Cloud FileSystem directory.",
			InputSchema: objectSchema(map[string]any{
				"path": stringProp("Directory path to list (default '/')."),
			}, nil),
			Annotations: &ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		},
		{
			Name:        "drive9_stat",
			Description: "Inspect metadata for a file or directory (size, revision, mtime, tags, storage layout).",
			InputSchema: objectSchema(map[string]any{
				"path": stringProp("Remote file or directory path."),
			}, []string{"path"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		},
		{
			Name:        "drive9_read",
			Description: "Read a UTF-8 text file from TiDB Cloud FileSystem with a bounded byte limit.",
			InputSchema: objectSchema(map[string]any{
				"path":      stringProp("Remote file path to read."),
				"max_bytes": integerProp(fmt.Sprintf("Optional byte cap (default and maximum %d).", s.maxReadBytes)),
			}, []string{"path"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		},
		{
			Name:        "drive9_grep",
			Description: "Search file contents in TiDB Cloud FileSystem using hybrid semantic, BM25, and keyword matching.",
			InputSchema: objectSchema(map[string]any{
				"query": stringProp("Natural-language or keyword search query."),
				"path":  stringProp("Optional directory prefix to scope search (default '/')."),
				"limit": integerProp(fmt.Sprintf("Maximum number of matches (default %d, max %d).", defaultGrepLimit, maxGrepLimit)),
			}, []string{"query"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		},
		{
			Name:        "drive9_find",
			Description: "Find files in TiDB Cloud FileSystem by filename glob, tag, modification date, or byte size.",
			InputSchema: objectSchema(map[string]any{
				"path":     stringProp("Optional directory prefix (default '/')."),
				"name":     stringProp("Optional filename glob pattern (for example '*.md')."),
				"tag":      stringProp("Optional tag filter ('key=value' for exact match or 'key' for key existence)."),
				"newer":    stringProp("Optional lower bound date (YYYY-MM-DD)."),
				"older":    stringProp("Optional upper bound date (YYYY-MM-DD)."),
				"min_size": integerProp("Optional minimum file size in bytes."),
				"max_size": integerProp("Optional maximum file size in bytes."),
			}, nil),
			Annotations: &ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		},
	}

	if s.readOnly {
		return tools
	}

	return append(tools,
		Tool{
			Name:        "drive9_write",
			Description: "Create or overwrite a UTF-8 text file in TiDB Cloud FileSystem (parent directories are created automatically).",
			InputSchema: objectSchema(map[string]any{
				"path":        stringProp("Remote file path (must not be '/')."),
				"content":     stringProp("UTF-8 text content to write."),
				"tags":        map[string]any{"type": "object", "description": "Optional key/value string tags.", "additionalProperties": map[string]any{"type": "string"}},
				"description": stringProp("Optional short file description."),
			}, []string{"path", "content"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: false, DestructiveHint: true, IdempotentHint: true},
		},
		Tool{
			Name:        "drive9_append",
			Description: "Append UTF-8 text to an existing TiDB Cloud FileSystem file (creates the file if missing).",
			InputSchema: objectSchema(map[string]any{
				"path":    stringProp("Remote file path to append to."),
				"content": stringProp("UTF-8 text content to append."),
			}, []string{"path", "content"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: false, DestructiveHint: false, IdempotentHint: false},
		},
		Tool{
			Name:        "drive9_mkdir",
			Description: "Create a directory in TiDB Cloud FileSystem (parent directories are created automatically).",
			InputSchema: objectSchema(map[string]any{
				"path": stringProp("Directory path to create."),
			}, []string{"path"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: false, DestructiveHint: false, IdempotentHint: true},
		},
		Tool{
			Name:        "drive9_mv",
			Description: "Move or rename a file or directory within TiDB Cloud FileSystem.",
			InputSchema: objectSchema(map[string]any{
				"src": stringProp("Existing source path."),
				"dst": stringProp("Destination path."),
			}, []string{"src", "dst"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: false, DestructiveHint: true, IdempotentHint: false},
		},
		Tool{
			Name:        "drive9_rm",
			Description: "Remove a file (or a directory tree when recursive is true) in TiDB Cloud FileSystem.",
			InputSchema: objectSchema(map[string]any{
				"path":      stringProp("Remote file or directory path to delete (root cannot be deleted)."),
				"recursive": map[string]any{"type": "boolean", "description": "Set true to recursively remove a directory tree (default false)."},
			}, []string{"path"}),
			Annotations: &ToolAnnotations{ReadOnlyHint: false, DestructiveHint: true, IdempotentHint: false},
		},
	)
}

func (s *Server) handleToolCall(ctx context.Context, id json.RawMessage, params CallToolParams) *Response {
	if s.readOnly && isWriteTool(params.Name) {
		return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("tool %q is disabled in read-only mode", params.Name))
	}

	rawArgs := params.Arguments
	if len(bytes.TrimSpace(rawArgs)) == 0 || string(bytes.TrimSpace(rawArgs)) == "null" {
		rawArgs = json.RawMessage("{}")
	}

	switch params.Name {
	case "drive9_ls":
		var args struct {
			Path string `json:"path"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		target, err := s.resolveScopedPath(args.Path, true, true)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPath := s.stripRootPrefix(target)
		entries, err := s.backend.List(ctx, target)
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("ls %s: %v", displayPath, err)))
		}
		if entries == nil {
			entries = []client.FileInfo{}
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path":    displayPath,
			"entries": entries,
		}))

	case "drive9_stat":
		var args struct {
			Path string `json:"path"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if args.Path == "" {
			return errorResponse(id, ErrCodeInvalidParams, "path is required")
		}
		target, err := s.resolveScopedPath(args.Path, false, false)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPath := s.stripRootPrefix(target)
		st, err := s.backend.Stat(ctx, target)
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("stat %s: %v", displayPath, err)))
		}
		tags := st.Tags
		if tags == nil {
			tags = map[string]string{}
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path":           displayPath,
			"is_dir":         st.IsDir,
			"size":           st.Size,
			"revision":       st.Revision,
			"mtime":          st.Mtime,
			"content_type":   st.ContentType,
			"storage_type":   st.StorageType,
			"content_layout": st.ContentLayout,
			"tags":           tags,
		}))

	case "drive9_read":
		var args struct {
			Path     string `json:"path"`
			MaxBytes *int64 `json:"max_bytes"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if args.Path == "" {
			return errorResponse(id, ErrCodeInvalidParams, "path is required")
		}
		maxBytes := s.maxReadBytes
		if args.MaxBytes != nil {
			if *args.MaxBytes < 1 || *args.MaxBytes > s.maxReadBytes {
				return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("max_bytes must be between 1 and %d", s.maxReadBytes))
			}
			maxBytes = *args.MaxBytes
		}
		target, err := s.resolveScopedFilePath(args.Path)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPath := s.stripRootPrefix(target)
		rc, err := s.backend.ReadStream(ctx, target)
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("read %s: %v", displayPath, err)))
		}
		defer func() { _ = rc.Close() }()
		data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("read %s: %v", displayPath, err)))
		}
		truncated := int64(len(data)) > maxBytes
		if truncated {
			data = data[:maxBytes]
			if !utf8.Valid(data) {
				trimmed, ok := trimIncompleteUTF8Tail(data)
				if ok {
					data = trimmed
				}
			}
			if len(data) == 0 {
				return okResponse(id, toolErrorResult(fmt.Sprintf("read %s: max_bytes (%d) is smaller than the first UTF-8 character", displayPath, maxBytes)))
			}
		}
		if !utf8.Valid(data) {
			return okResponse(id, toolErrorResult(fmt.Sprintf("read %s: file is not valid UTF-8 text; use drive9_stat or the drive9 CLI for binary files", displayPath)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path":       displayPath,
			"content":    string(data),
			"bytes_read": len(data),
			"truncated":  truncated,
		}))

	case "drive9_grep":
		var args struct {
			Query string `json:"query"`
			Path  string `json:"path"`
			Limit *int   `json:"limit"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if strings.TrimSpace(args.Query) == "" {
			return errorResponse(id, ErrCodeInvalidParams, "query is required")
		}
		limit := defaultGrepLimit
		if args.Limit != nil {
			if *args.Limit < 1 || *args.Limit > maxGrepLimit {
				return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("limit must be between 1 and %d", maxGrepLimit))
			}
			limit = *args.Limit
		}
		prefix, err := s.resolveScopedPath(args.Path, true, true)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPrefix := s.stripRootPrefix(prefix)
		results, err := s.backend.Grep(ctx, args.Query, prefix, limit)
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("grep %s: %v", displayPrefix, err)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"query":   args.Query,
			"path":    displayPrefix,
			"results": s.rewriteSearchResults(results),
		}))

	case "drive9_find":
		var args struct {
			Path    string `json:"path"`
			Name    string `json:"name"`
			Tag     string `json:"tag"`
			Newer   string `json:"newer"`
			Older   string `json:"older"`
			MinSize *int64 `json:"min_size"`
			MaxSize *int64 `json:"max_size"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		prefix, err := s.resolveScopedPath(args.Path, true, true)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPrefix := s.stripRootPrefix(prefix)
		q := url.Values{}
		if args.Name != "" {
			q.Set("name", args.Name)
		}
		if args.Tag != "" {
			q.Set("tag", args.Tag)
		}
		if args.Newer != "" {
			q.Set("newer", args.Newer)
		}
		if args.Older != "" {
			q.Set("older", args.Older)
		}
		if args.MinSize != nil {
			if *args.MinSize < 0 {
				return errorResponse(id, ErrCodeInvalidParams, "min_size must be non-negative")
			}
			q.Set("minsize", strconv.FormatInt(*args.MinSize, 10))
		}
		if args.MaxSize != nil {
			if *args.MaxSize < 0 {
				return errorResponse(id, ErrCodeInvalidParams, "max_size must be non-negative")
			}
			q.Set("maxsize", strconv.FormatInt(*args.MaxSize, 10))
		}
		results, err := s.backend.Find(ctx, prefix, q)
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("find %s: %v", displayPrefix, err)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path":    displayPrefix,
			"results": s.rewriteSearchResults(results),
		}))

	case "drive9_write":
		var args struct {
			Path        string            `json:"path"`
			Content     *string           `json:"content"`
			Tags        map[string]string `json:"tags"`
			Description *string           `json:"description"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if args.Path == "" {
			return errorResponse(id, ErrCodeInvalidParams, "path is required")
		}
		if args.Content == nil {
			return errorResponse(id, ErrCodeInvalidParams, "content is required")
		}
		if int64(len(*args.Content)) > HardMaxWriteBytes {
			return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("content exceeds maximum size of %d bytes", HardMaxWriteBytes))
		}
		if args.Description != nil && utf8.RuneCountInString(*args.Description) > backend.MaxDescriptionLen {
			return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("description exceeds %d characters", backend.MaxDescriptionLen))
		}
		for k, v := range args.Tags {
			if err := tagutil.ValidateEntry(k, v); err != nil {
				return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("invalid tag %q: %v", k, err))
			}
		}
		target, err := s.resolveScopedFilePath(args.Path)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPath := s.stripRootPrefix(target)
		data := []byte(*args.Content)
		if err := s.backend.Write(ctx, target, data, args.Tags, args.Description); err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("write %s: %v", displayPath, err)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path":          displayPath,
			"bytes_written": len(data),
		}))

	case "drive9_append":
		var args struct {
			Path    string  `json:"path"`
			Content *string `json:"content"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if args.Path == "" {
			return errorResponse(id, ErrCodeInvalidParams, "path is required")
		}
		if args.Content == nil {
			return errorResponse(id, ErrCodeInvalidParams, "content is required")
		}
		if int64(len(*args.Content)) > HardMaxWriteBytes {
			return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("content exceeds maximum size of %d bytes", HardMaxWriteBytes))
		}
		target, err := s.resolveScopedFilePath(args.Path)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPath := s.stripRootPrefix(target)
		data := []byte(*args.Content)
		if err := s.backend.Append(ctx, target, data); err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("append %s: %v", displayPath, err)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path":           displayPath,
			"bytes_appended": len(data),
		}))

	case "drive9_mkdir":
		var args struct {
			Path string `json:"path"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if args.Path == "" {
			return errorResponse(id, ErrCodeInvalidParams, "path is required")
		}
		target, err := s.resolveScopedPath(args.Path, true, false)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPath := s.stripRootPrefix(target)
		if err := s.backend.Mkdir(ctx, target); err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("mkdir %s: %v", displayPath, err)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path": displayPath,
		}))

	case "drive9_mv":
		var args struct {
			Src string `json:"src"`
			Dst string `json:"dst"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if args.Src == "" || args.Dst == "" {
			return errorResponse(id, ErrCodeInvalidParams, "src and dst are required")
		}
		src, err := s.resolveScopedFilePath(args.Src)
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("invalid src: %v", err)))
		}
		dst, err := s.resolveScopedFilePath(args.Dst)
		if err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("invalid dst: %v", err)))
		}
		displaySrc := s.stripRootPrefix(src)
		displayDst := s.stripRootPrefix(dst)
		if err := s.backend.Rename(ctx, src, dst); err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("mv %s -> %s: %v", displaySrc, displayDst, err)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"src": displaySrc,
			"dst": displayDst,
		}))

	case "drive9_rm":
		var args struct {
			Path      string `json:"path"`
			Recursive bool   `json:"recursive"`
		}
		if err := decodeStrictArgs(rawArgs, &args); err != nil {
			return errorResponse(id, ErrCodeInvalidParams, err.Error())
		}
		if args.Path == "" {
			return errorResponse(id, ErrCodeInvalidParams, "path is required")
		}
		target, err := s.resolveScopedFilePath(args.Path)
		if err != nil {
			return okResponse(id, toolErrorResult(err.Error()))
		}
		displayPath := s.stripRootPrefix(target)
		if err := s.backend.Remove(ctx, target, args.Recursive); err != nil {
			return okResponse(id, toolErrorResult(fmt.Sprintf("rm %s: %v", displayPath, err)))
		}
		return okResponse(id, toolJSONResult(map[string]any{
			"path":      displayPath,
			"recursive": args.Recursive,
		}))

	default:
		return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("unknown tool: %s", params.Name))
	}
}

func isWriteTool(name string) bool {
	switch name {
	case "drive9_write", "drive9_append", "drive9_mkdir", "drive9_mv", "drive9_rm":
		return true
	default:
		return false
	}
}

func (s *Server) resolveScopedFilePath(raw string) (string, error) {
	resolved, err := s.resolveScopedPath(raw, false, false)
	if err != nil {
		return "", err
	}
	if resolved == "/" || resolved == strings.TrimSuffix(s.rootPrefix, "/") {
		return "", fmt.Errorf("path cannot target the root directory")
	}
	return resolved, nil
}

func (s *Server) resolveScopedPath(raw string, isDir bool, allowEmpty bool) (string, error) {
	if raw == "" {
		if !allowEmpty {
			return "", fmt.Errorf("path is required")
		}
		raw = "/"
	}
	cleaned, err := normalizePath(raw, isDir)
	if err != nil {
		return "", fmt.Errorf("invalid path %q: %w", raw, err)
	}
	if s.rootPrefix == "/" {
		return cleaned, nil
	}
	if cleaned == "/" {
		if isDir {
			return s.rootPrefix, nil
		}
		return strings.TrimSuffix(s.rootPrefix, "/"), nil
	}
	combined := strings.TrimSuffix(s.rootPrefix, "/") + cleaned
	if isDir {
		return pathutil.CanonicalizeDir(combined)
	}
	return pathutil.Canonicalize(combined)
}

func (s *Server) isWithinRoot(fullPath string) bool {
	if s.rootPrefix == "/" {
		return true
	}
	prefixNoSlash := strings.TrimSuffix(s.rootPrefix, "/")
	return fullPath == prefixNoSlash || fullPath == s.rootPrefix || strings.HasPrefix(fullPath, s.rootPrefix)
}

func (s *Server) stripRootPrefix(fullPath string) string {
	if s.rootPrefix == "/" {
		return fullPath
	}
	prefix := strings.TrimSuffix(s.rootPrefix, "/")
	if fullPath == prefix || fullPath == s.rootPrefix {
		return "/"
	}
	if strings.HasPrefix(fullPath, s.rootPrefix) {
		return strings.TrimPrefix(fullPath, prefix)
	}
	return fullPath
}

func (s *Server) rewriteSearchResults(results []client.SearchResult) []client.SearchResult {
	if len(results) == 0 {
		return []client.SearchResult{}
	}
	if s.rootPrefix == "/" {
		return results
	}
	out := make([]client.SearchResult, 0, len(results))
	for _, r := range results {
		if !s.isWithinRoot(r.Path) {
			continue
		}
		r.Path = s.stripRootPrefix(r.Path)
		out = append(out, r)
	}
	return out
}

func normalizePath(raw string, isDir bool) (string, error) {
	// Accept familiar CLI remote shorthand `:/foo/bar` cleanly without trimming
	// significant leading or trailing spaces in filenames.
	if strings.HasPrefix(raw, ":") {
		raw = strings.TrimPrefix(raw, ":")
		if raw == "" {
			raw = "/"
		}
	}
	if isDir {
		return pathutil.CanonicalizeDir(raw)
	}
	return pathutil.Canonicalize(raw)
}

// trimIncompleteUTF8Tail removes ONLY a genuinely valid partial UTF-8 rune
// sequence at the tail of a byte-truncated buffer. Invalid lead bytes
// (0xC0, 0xC1, 0xF5..0xFF) or invalid continuation bytes (such as NUL) are
// never stripped so binary files remain rejected by utf8.Valid.
func trimIncompleteUTF8Tail(b []byte) ([]byte, bool) {
	n := len(b)
	for cut := 1; cut <= 3 && cut <= n; cut++ {
		tail := b[n-cut:]
		if !isValidIncompleteUTF8Prefix(tail) {
			continue
		}
		if utf8.Valid(b[:n-cut]) {
			return b[:n-cut], true
		}
	}
	return b, false
}

func isValidIncompleteUTF8Prefix(tail []byte) bool {
	if len(tail) == 0 || len(tail) > 3 {
		return false
	}
	lead := tail[0]
	var wantLen int
	switch {
	case lead >= 0xC2 && lead <= 0xDF:
		wantLen = 2
	case lead >= 0xE0 && lead <= 0xEF:
		wantLen = 3
	case lead >= 0xF0 && lead <= 0xF4:
		wantLen = 4
	default:
		return false
	}
	if len(tail) >= wantLen {
		return false
	}
	// Validate continuation byte ranges per RFC 3629 (reject overlong/surrogate/out-of-range).
	if len(tail) >= 2 {
		b1 := tail[1]
		switch lead {
		case 0xE0:
			if b1 < 0xA0 || b1 > 0xBF {
				return false
			}
		case 0xED:
			if b1 < 0x80 || b1 > 0x9F {
				return false
			}
		case 0xF0:
			if b1 < 0x90 || b1 > 0xBF {
				return false
			}
		case 0xF4:
			if b1 < 0x80 || b1 > 0x8F {
				return false
			}
		default:
			if b1 < 0x80 || b1 > 0xBF {
				return false
			}
		}
	}
	for i := 2; i < len(tail); i++ {
		if tail[i] < 0x80 || tail[i] > 0xBF {
			return false
		}
	}
	return true
}

func decodeStrictArgs(raw json.RawMessage, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid arguments: %v", err)
	}
	return nil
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

func toolJSONResult(v any) CallToolResult {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return toolErrorResult(fmt.Sprintf("marshal tool result: %v", err))
	}
	return CallToolResult{
		Content: []TextContent{{Type: "text", Text: string(b)}},
	}
}

func toolErrorResult(msg string) CallToolResult {
	return CallToolResult{
		Content: []TextContent{{Type: "text", Text: msg}},
		IsError: true,
	}
}

func objectSchema(props map[string]any, required []string) map[string]any {
	schema := map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}

func stringProp(desc string) map[string]any {
	return map[string]any{
		"type":        "string",
		"description": desc,
	}
}

func integerProp(desc string) map[string]any {
	return map[string]any{
		"type":        "integer",
		"description": desc,
	}
}
