package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/tagutil"
)

type toolSpec struct {
	name         string
	description  string
	readOnly     bool
	destructive  bool
	idempotent   bool
	receiptBound func(rawArgs json.RawMessage) int
	schema       func(s *Server) map[string]any
	handler      func(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError)
}

var toolRegistry = []toolSpec{
	{
		name:        "drive9_ls",
		description: "List files and subdirectories in a TiDB Cloud Filesystem directory. When truncated is true, narrow path to a subdirectory or raise limit (up to 1000).",
		readOnly:    true,
		idempotent:  true,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"path":  stringProp("Directory path to list (default '/')."),
				"limit": integerProp(fmt.Sprintf("Optional maximum entries to return (1..%d, default %d).", DefaultMaxListEntries, DefaultMaxListEntries)),
			}, nil)
		},
		handler: handleToolLS,
	},
	{
		name:        "drive9_stat",
		description: "Inspect metadata for a file or directory (size, revision, mtime, tags, storage layout).",
		readOnly:    true,
		idempotent:  true,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"path": stringProp("Remote file or directory path."),
			}, []string{"path"})
		},
		handler: handleToolStat,
	},
	{
		name:        "drive9_read",
		description: "Read a UTF-8 text file from TiDB Cloud Filesystem with a bounded byte limit.",
		readOnly:    true,
		idempotent:  true,
		schema: func(s *Server) map[string]any {
			return objectSchema(map[string]any{
				"path":      stringProp("Remote file path to read."),
				"max_bytes": integerProp(fmt.Sprintf("Optional byte cap (default and maximum %d).", s.maxReadBytes)),
			}, []string{"path"})
		},
		handler: handleToolRead,
	},
	{
		name:        "drive9_grep",
		description: "Search file contents in TiDB Cloud Filesystem using hybrid semantic, BM25, and keyword matching.",
		readOnly:    true,
		idempotent:  true,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"query": stringProp("Natural-language or keyword search query."),
				"path":  stringProp("Optional directory prefix to scope search (default '/')."),
				"limit": integerProp(fmt.Sprintf("Maximum number of matches (default %d, max %d).", defaultGrepLimit, maxGrepLimit)),
			}, []string{"query"})
		},
		handler: handleToolGrep,
	},
	{
		name:        "drive9_find",
		description: "Find files in TiDB Cloud Filesystem by filename glob, tag, modification date, or byte size.",
		readOnly:    true,
		idempotent:  true,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"path":     stringProp("Optional directory prefix (default '/')."),
				"name":     stringProp("Optional filename glob pattern (for example '*.md')."),
				"tag":      stringProp("Optional tag filter ('key=value' for exact match or 'key' for key existence)."),
				"newer":    stringProp("Optional lower bound date (YYYY-MM-DD)."),
				"older":    stringProp("Optional upper bound date (YYYY-MM-DD)."),
				"min_size": integerProp("Optional minimum file size in bytes."),
				"max_size": integerProp("Optional maximum file size in bytes."),
			}, nil)
		},
		handler: handleToolFind,
	},
	{
		name:         "drive9_write",
		description:  "Create or overwrite a UTF-8 text file in TiDB Cloud Filesystem (parent directories are created automatically).",
		readOnly:     false,
		destructive:  true,
		idempotent:   true,
		receiptBound: singlePathReceiptBound,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"path":        stringProp("Remote file path (must not be '/')."),
				"content":     stringProp("UTF-8 text content to write."),
				"tags":        map[string]any{"type": "object", "description": "Optional key/value string tags.", "additionalProperties": map[string]any{"type": "string"}},
				"description": stringProp("Optional short single-line file description (no control characters)."),
			}, []string{"path", "content"})
		},
		handler: handleToolWrite,
	},
	{
		name:         "drive9_append",
		description:  "Append UTF-8 text to an existing TiDB Cloud Filesystem file (creates the file if missing).",
		readOnly:     false,
		destructive:  false,
		idempotent:   false,
		receiptBound: singlePathReceiptBound,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"path":    stringProp("Remote file path to append to."),
				"content": stringProp("UTF-8 text content to append."),
			}, []string{"path", "content"})
		},
		handler: handleToolAppend,
	},
	{
		name:         "drive9_mkdir",
		description:  "Create a directory in TiDB Cloud Filesystem (parent directories are created automatically).",
		readOnly:     false,
		destructive:  false,
		idempotent:   true,
		receiptBound: singlePathReceiptBound,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"path": stringProp("Directory path to create."),
			}, []string{"path"})
		},
		handler: handleToolMkdir,
	},
	{
		name:         "drive9_mv",
		description:  "Move or rename a file or directory within TiDB Cloud Filesystem.",
		readOnly:     false,
		destructive:  true,
		idempotent:   false,
		receiptBound: pairPathReceiptBound,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"src": stringProp("Existing source path."),
				"dst": stringProp("Destination path."),
			}, []string{"src", "dst"})
		},
		handler: handleToolMV,
	},
	{
		name:         "drive9_rm",
		description:  "Remove a file (or a directory tree when recursive is true) in TiDB Cloud Filesystem.",
		readOnly:     false,
		destructive:  true,
		idempotent:   false,
		receiptBound: singlePathReceiptBound,
		schema: func(_ *Server) map[string]any {
			return objectSchema(map[string]any{
				"path":      stringProp("Remote file or directory path to delete (root cannot be deleted)."),
				"recursive": map[string]any{"type": "boolean", "description": "Set true to recursively remove a directory tree (default false)."},
			}, []string{"path"})
		},
		handler: handleToolRM,
	},
}

func lookupToolSpec(name string) (toolSpec, bool) {
	for _, spec := range toolRegistry {
		if spec.name == name {
			return spec, true
		}
	}
	return toolSpec{}, false
}

func (s *Server) listTools() []Tool {
	tools := make([]Tool, 0, len(toolRegistry))
	for _, spec := range toolRegistry {
		if s.readOnly && !spec.readOnly {
			continue
		}
		tools = append(tools, Tool{
			Name:        spec.name,
			Description: spec.description,
			InputSchema: spec.schema(s),
			Annotations: &ToolAnnotations{
				ReadOnlyHint:    spec.readOnly,
				DestructiveHint: spec.destructive,
				IdempotentHint:  spec.idempotent,
			},
		})
	}
	return tools
}

func (s *Server) handleToolCall(ctx context.Context, id json.RawMessage, params CallToolParams) *Response {
	spec, ok := lookupToolSpec(params.Name)
	if !ok {
		return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("unknown tool: %s", params.Name))
	}
	if s.readOnly && !spec.readOnly {
		return errorResponse(id, ErrCodeInvalidParams, fmt.Sprintf("tool %q is disabled in read-only mode", params.Name))
	}

	rawArgs := bytes.TrimSpace(params.Arguments)
	if len(rawArgs) == 0 || bytes.Equal(rawArgs, []byte("null")) {
		rawArgs = json.RawMessage("{}")
	}

	res, rpcErr := spec.handler(ctx, s, rawArgs)
	if rpcErr != nil {
		return errorResponse(id, rpcErr.Code, rpcErr.Message)
	}
	return okResponse(id, res)
}

func decodeToolArgs[T any](raw json.RawMessage) (T, *RPCError) {
	var args T
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return args, invalidParamsError("invalid arguments: expected JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&args); err != nil {
		return args, invalidParamsError(fmt.Sprintf("invalid arguments: %v", err))
	}
	return args, nil
}

func handleToolLS(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path  string `json:"path"`
		Limit *int   `json:"limit"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	limit := DefaultMaxListEntries
	if args.Limit != nil {
		if *args.Limit < 1 || *args.Limit > DefaultMaxListEntries {
			return CallToolResult{}, invalidParamsError(fmt.Sprintf("limit must be between 1 and %d", DefaultMaxListEntries))
		}
		limit = *args.Limit
	}
	target, err := s.resolveScopedPath(args.Path, true, true)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPath := s.stripRootPrefix(target)
	var entries []client.FileInfo
	if lb, ok := s.backend.(boundedListBackend); ok {
		entries, err = lb.ListBounded(ctx, target, limit+1)
	} else {
		entries, err = s.backend.List(ctx, target)
	}
	if err != nil {
		return s.formatBackendError("ls "+displayPath, err), nil
	}
	if entries == nil {
		entries = []client.FileInfo{}
	}
	out := map[string]any{
		"path": displayPath,
	}
	if len(entries) > limit {
		entries = entries[:limit]
		out["truncated"] = true
	}
	out["entries"] = entries
	return toolJSONResult(out), nil
}

func handleToolStat(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path string `json:"path"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if args.Path == "" {
		return CallToolResult{}, invalidParamsError("path is required")
	}
	target, err := s.resolveScopedPath(args.Path, false, false)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPath := s.stripRootPrefix(target)
	st, err := s.backend.Stat(ctx, target)
	if err != nil {
		return s.formatBackendError("stat "+displayPath, err), nil
	}
	tags := st.Tags
	if tags == nil {
		tags = map[string]string{}
	}
	return toolJSONResult(map[string]any{
		"path":           displayPath,
		"is_dir":         st.IsDir,
		"size":           st.Size,
		"revision":       st.Revision,
		"mtime":          st.Mtime,
		"content_type":   st.ContentType,
		"storage_type":   st.StorageType,
		"content_layout": st.ContentLayout,
		"tags":           tags,
	}), nil
}

func handleToolRead(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path     string `json:"path"`
		MaxBytes *int64 `json:"max_bytes"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if args.Path == "" {
		return CallToolResult{}, invalidParamsError("path is required")
	}
	maxBytes := s.maxReadBytes
	if args.MaxBytes != nil {
		if *args.MaxBytes < 1 || *args.MaxBytes > s.maxReadBytes {
			return CallToolResult{}, invalidParamsError(fmt.Sprintf("max_bytes must be between 1 and %d", s.maxReadBytes))
		}
		maxBytes = *args.MaxBytes
	}
	target, err := s.resolveScopedFilePath(args.Path)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPath := s.stripRootPrefix(target)
	rc, err := s.backend.ReadStream(ctx, target)
	if err != nil {
		return s.formatBackendError("read "+displayPath, err), nil
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return s.formatBackendError("read "+displayPath, err), nil
	}
	truncated := int64(len(data)) > maxBytes
	if truncated {
		lookahead := data[maxBytes]
		data = data[:maxBytes]
		if !utf8.Valid(data) {
			if trimmed, ok := trimIncompleteUTF8Tail(data, &lookahead); ok {
				data = trimmed
			}
		}
		if len(data) == 0 {
			return toolErrorResult(fmt.Sprintf("read %s: max_bytes (%d) is smaller than the first UTF-8 character", displayPath, maxBytes)), nil
		}
	}
	if !utf8.Valid(data) {
		return toolErrorResult(fmt.Sprintf("read %s: file is not valid UTF-8 text; use drive9_stat or the drive9 CLI for binary files", displayPath)), nil
	}
	return toolJSONResult(map[string]any{
		"path":       displayPath,
		"content":    string(data),
		"bytes_read": len(data),
		"truncated":  truncated,
	}), nil
}

func handleToolGrep(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Query string `json:"query"`
		Path  string `json:"path"`
		Limit *int   `json:"limit"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if strings.TrimSpace(args.Query) == "" {
		return CallToolResult{}, invalidParamsError("query is required")
	}
	limit := defaultGrepLimit
	if args.Limit != nil {
		if *args.Limit < 1 || *args.Limit > maxGrepLimit {
			return CallToolResult{}, invalidParamsError(fmt.Sprintf("limit must be between 1 and %d", maxGrepLimit))
		}
		limit = *args.Limit
	}
	prefix, err := s.resolveScopedPath(args.Path, true, true)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPrefix := s.stripRootPrefix(prefix)
	results, err := s.backend.Grep(ctx, args.Query, prefix, limit)
	if err != nil {
		return s.formatBackendError("grep "+displayPrefix, err), nil
	}
	return toolJSONResult(map[string]any{
		"query":   args.Query,
		"path":    displayPrefix,
		"results": s.rewriteSearchResults(results),
	}), nil
}

func handleToolFind(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path    string `json:"path"`
		Name    string `json:"name"`
		Tag     string `json:"tag"`
		Newer   string `json:"newer"`
		Older   string `json:"older"`
		MinSize *int64 `json:"min_size"`
		MaxSize *int64 `json:"max_size"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	prefix, err := s.resolveScopedPath(args.Path, true, true)
	if err != nil {
		return toolErrorResult(err.Error()), nil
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
			return CallToolResult{}, invalidParamsError("min_size must be non-negative")
		}
		q.Set("minsize", strconv.FormatInt(*args.MinSize, 10))
	}
	if args.MaxSize != nil {
		if *args.MaxSize < 0 {
			return CallToolResult{}, invalidParamsError("max_size must be non-negative")
		}
		q.Set("maxsize", strconv.FormatInt(*args.MaxSize, 10))
	}
	results, err := s.backend.Find(ctx, prefix, q)
	if err != nil {
		return s.formatBackendError("find "+displayPrefix, err), nil
	}
	return toolJSONResult(map[string]any{
		"path":    displayPrefix,
		"results": s.rewriteSearchResults(results),
	}), nil
}

func handleToolWrite(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path        string            `json:"path"`
		Content     *string           `json:"content"`
		Tags        map[string]string `json:"tags"`
		Description *string           `json:"description"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if args.Path == "" {
		return CallToolResult{}, invalidParamsError("path is required")
	}
	if args.Content == nil {
		return CallToolResult{}, invalidParamsError("content is required")
	}
	if int64(len(*args.Content)) > HardMaxWriteBytes {
		return CallToolResult{}, invalidParamsError(fmt.Sprintf("content exceeds maximum size of %d bytes", HardMaxWriteBytes))
	}
	if args.Description != nil {
		if err := validateDescription(*args.Description); err != nil {
			return CallToolResult{}, invalidParamsError(err.Error())
		}
	}
	for k, v := range args.Tags {
		if err := tagutil.ValidateEntry(k, v); err != nil {
			return CallToolResult{}, invalidParamsError(fmt.Sprintf("invalid tag %q: %v", k, err))
		}
	}
	target, err := s.resolveScopedFilePath(args.Path)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPath := s.stripRootPrefix(target)
	data := []byte(*args.Content)
	if err := s.backend.Write(ctx, target, data, args.Tags, args.Description); err != nil {
		return s.formatBackendError("write "+displayPath, err), nil
	}
	return toolJSONResult(map[string]any{
		"path":          displayPath,
		"bytes_written": len(data),
	}), nil
}

func handleToolAppend(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path    string  `json:"path"`
		Content *string `json:"content"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if args.Path == "" {
		return CallToolResult{}, invalidParamsError("path is required")
	}
	if args.Content == nil {
		return CallToolResult{}, invalidParamsError("content is required")
	}
	if int64(len(*args.Content)) > HardMaxWriteBytes {
		return CallToolResult{}, invalidParamsError(fmt.Sprintf("content exceeds maximum size of %d bytes", HardMaxWriteBytes))
	}
	target, err := s.resolveScopedFilePath(args.Path)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPath := s.stripRootPrefix(target)
	data := []byte(*args.Content)
	if err := s.backend.Append(ctx, target, data); err != nil {
		return s.formatBackendError("append "+displayPath, err), nil
	}
	return toolJSONResult(map[string]any{
		"path":           displayPath,
		"bytes_appended": len(data),
	}), nil
}

func handleToolMkdir(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path string `json:"path"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if args.Path == "" {
		return CallToolResult{}, invalidParamsError("path is required")
	}
	target, err := s.resolveScopedPath(args.Path, true, false)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPath := s.stripRootPrefix(target)
	if err := s.backend.Mkdir(ctx, target); err != nil {
		return s.formatBackendError("mkdir "+displayPath, err), nil
	}
	return toolJSONResult(map[string]any{
		"path": displayPath,
	}), nil
}

func handleToolMV(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Src string `json:"src"`
		Dst string `json:"dst"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if args.Src == "" || args.Dst == "" {
		return CallToolResult{}, invalidParamsError("src and dst are required")
	}
	src, err := s.resolveScopedFilePath(args.Src)
	if err != nil {
		return toolErrorResult(fmt.Sprintf("invalid src: %v", err)), nil
	}
	dst, err := s.resolveScopedFilePath(args.Dst)
	if err != nil {
		return toolErrorResult(fmt.Sprintf("invalid dst: %v", err)), nil
	}
	displaySrc := s.stripRootPrefix(src)
	displayDst := s.stripRootPrefix(dst)
	if err := s.backend.Rename(ctx, src, dst); err != nil {
		return s.formatBackendError(fmt.Sprintf("mv %s -> %s", displaySrc, displayDst), err), nil
	}
	return toolJSONResult(map[string]any{
		"src": displaySrc,
		"dst": displayDst,
	}), nil
}

func handleToolRM(ctx context.Context, s *Server, rawArgs json.RawMessage) (CallToolResult, *RPCError) {
	args, rpcErr := decodeToolArgs[struct {
		Path      string          `json:"path"`
		Recursive json.RawMessage `json:"recursive"`
	}](rawArgs)
	if rpcErr != nil {
		return CallToolResult{}, rpcErr
	}
	if args.Path == "" {
		return CallToolResult{}, invalidParamsError("path is required")
	}
	recursive := false
	if rawRec := bytes.TrimSpace(args.Recursive); len(rawRec) > 0 {
		if bytes.Equal(rawRec, []byte("null")) || json.Unmarshal(rawRec, &recursive) != nil {
			return CallToolResult{}, invalidParamsError("recursive must be a boolean")
		}
	}
	target, err := s.resolveScopedFilePath(args.Path)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	displayPath := s.stripRootPrefix(target)
	if err := s.backend.Remove(ctx, target, recursive); err != nil {
		return s.formatBackendError("rm "+displayPath, err), nil
	}
	return toolJSONResult(map[string]any{
		"path":      displayPath,
		"recursive": recursive,
	}), nil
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
