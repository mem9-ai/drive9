package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"syscall"
	"time"
)

/* View and Inode Kind Types */

// V2MetaViewKind selects the filesystem view addressed by /v2/meta/* requests.
type V2MetaViewKind string

const (
	V2MetaViewMain      V2MetaViewKind = "main"
	V2MetaViewWorking   V2MetaViewKind = "working"
	V2MetaViewPublished V2MetaViewKind = "published"
)

// V2MetaView is the on-wire view envelope carried by /v2/meta/* requests and
// returned by GET /v2/meta/capabilities.
type V2MetaView struct {
	Kind    V2MetaViewKind `json:"kind"`
	LayerID string         `json:"layer_id,omitempty"`
	DriveID string         `json:"drive_id,omitempty"` // published 必填
}

// V2MetaKind identifies the POSIX entry type of a /v2/meta/* node.
type V2MetaKind string

const (
	V2MetaKindFile    V2MetaKind = "file"
	V2MetaKindDir     V2MetaKind = "dir"
	V2MetaKindSymlink V2MetaKind = "symlink"
)

// Commit-write mode constants for POST /v2/meta/commit-write.
const (
	V2MetaCommitReplaceInline = "replace_inline"
	V2MetaCommitPatchInline   = "patch_inline"
	V2MetaCommitPatchExtent   = "patch_extent"
)

// Per-item status values returned by POST /v2/meta/batch-read.
const (
	V2MetaBatchStatusOK           = "OK"
	V2MetaBatchStatusNotInline    = "NOT_INLINE"
	V2MetaBatchStatusTooLarge     = "TOO_LARGE"
	V2MetaBatchStatusNotFound     = "NOT_FOUND"
	V2MetaBatchStatusAccessDenied = "ACCESS_DENIED"
)

// Machine-readable error codes returned by /v2/meta/* endpoints.
const (
	V2MetaErrCodeUnauthorized        = "UNAUTHORIZED"
	V2MetaErrCodeReadOnly            = "READ_ONLY"
	V2MetaErrCodeAccessDenied        = "ACCESS_DENIED"
	V2MetaErrCodeNotFound            = "NOT_FOUND"
	V2MetaErrCodeNameTooLong         = "NAME_TOO_LONG"
	V2MetaErrCodeAlreadyExists       = "ALREADY_EXISTS"
	V2MetaErrCodeNotEmpty            = "NOT_EMPTY"
	V2MetaErrCodeNotADirectory       = "NOT_A_DIRECTORY"
	V2MetaErrCodeIsADirectory        = "IS_A_DIRECTORY"
	V2MetaErrCodeRevisionConflict    = "REVISION_CONFLICT"
	V2MetaErrCodePreconditionFailed  = "PRECONDITION_FAILED"
	V2MetaErrCodeAuthzFanoutExceeded = "AUTHZ_FANOUT_EXCEEDED"
	V2MetaErrCodeLayoutConflict      = "LAYOUT_CONFLICT"
	V2MetaErrCodeIdempotencyConflict = "IDEMPOTENCY_CONFLICT"
	V2MetaErrCodeCompactRequired     = "EXTENT_COMPACT_REQUIRED"
	V2MetaErrCodeLayerFenceMismatch  = "LAYER_FENCE_MISMATCH"
	V2MetaErrCodeUploadExpired       = "UPLOAD_EXPIRED"
	V2MetaErrCodePayloadTooLarge     = "PAYLOAD_TOO_LARGE"
	V2MetaErrCodeRangeNotSatisfiable = "RANGE_NOT_SATISFIABLE"
	V2MetaErrCodeBudgetExceeded      = "BUDGET_EXCEEDED"
	V2MetaErrCodeQuotaExceeded       = "QUOTA_EXCEEDED"
	V2MetaErrCodeInvalidArgument     = "INVALID_ARGUMENT"
	V2MetaErrCodeViewNotImplemented  = "VIEW_NOT_IMPLEMENTED"
	V2MetaErrCodeExtentBlockDeleting = "extent_block_deleting"
	V2MetaErrCodeSchemaConverging    = "schema_converging"
	V2MetaErrCodeTimeout             = "TIMEOUT"
	V2MetaErrCodeCanceled            = "CANCELED"
	V2MetaErrCodeInternal            = "INTERNAL"

	V2MetaErrCodePublishedFSNotFound    = "PUBLISHED_FS_NOT_FOUND"
	V2MetaErrCodePublishedPathNotFound  = "PUBLISHED_PATH_NOT_FOUND"
	V2MetaErrCodePublishedFSUnavailable = "PUBLISHED_FS_UNAVAILABLE"
	V2MetaPublishedFSIDHeader           = "X-Drive9-Published-FS-ID"
)

// V2MetaResponseMeta carries non-JSON response proof metadata. It is embedded
// in the seven published-capable read responses and never changes their JSON body.
type V2MetaResponseMeta struct {
	PublishedFSID []string `json:"-"`
}

func (m *V2MetaResponseMeta) setPublishedFSID(values []string) {
	if m == nil {
		return
	}
	m.PublishedFSID = append([]string(nil), values...)
}

/* Wire Request and Response Types */

// V2MetaAttr is the canonical inode attribute object returned by /v2/meta/*.
type V2MetaAttr struct {
	NodeID        string            `json:"node_id"`
	Kind          V2MetaKind        `json:"kind"`
	Size          int64             `json:"size"`
	Revision      int64             `json:"revision"`
	Mode          uint32            `json:"mode"`
	HasMode       bool              `json:"-"`
	Nlink         uint32            `json:"nlink"`
	StorageType   string            `json:"storage_type,omitempty"`
	ContentLayout string            `json:"content_layout,omitempty"`
	ResourceID    string            `json:"resource_id,omitempty"`
	ContentType   string            `json:"content_type,omitempty"`
	Checksum      string            `json:"checksum_sha256,omitempty"`
	MtimeMs       int64             `json:"mtime_ms"`
	HasMtimeMs    bool              `json:"-"`
	CtimeMs       int64             `json:"ctime_ms"`
	Tags          map[string]string `json:"tags,omitempty"`
	Virtual       bool              `json:"virtual,omitempty"`
}

// UnmarshalJSON tracks explicit JSON presence of mode and mtime_ms so
// explicit zero values (mode 0000 or epoch-zero mtime_ms=0) are distinguished
// from omitted fields.
func (a *V2MetaAttr) UnmarshalJSON(data []byte) error {
	type wireAlias V2MetaAttr
	var raw struct {
		wireAlias
		RawMode    *uint32 `json:"mode"`
		RawMtimeMs *int64  `json:"mtime_ms"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*a = V2MetaAttr(raw.wireAlias)
	if raw.RawMode != nil {
		a.Mode = *raw.RawMode
		a.HasMode = true
	}
	if raw.RawMtimeMs != nil {
		a.MtimeMs = *raw.RawMtimeMs
		a.HasMtimeMs = true
	}
	return nil
}

// V2MetaErrorResponse is the JSON error envelope returned by /v2/meta/*
// endpoints and embedded per item in V2MetaBatchCreateResult.
type V2MetaErrorResponse struct {
	Code    string `json:"code"`
	Errno   int    `json:"errno"`
	Message string `json:"message"`
	Remedy  string `json:"remedy,omitempty"`
}

// ToError converts a per-item error payload into a structured *V2MetaError.
func (r *V2MetaErrorResponse) ToError(statusCode int) *V2MetaError {
	if r == nil {
		return nil
	}
	return &V2MetaError{
		StatusCode: statusCode,
		Code:       r.Code,
		Errno:      r.Errno,
		Message:    r.Message,
		Remedy:     r.Remedy,
	}
}

// V2MetaCapabilitiesResponse is returned by GET /v2/meta/capabilities.
type V2MetaCapabilitiesResponse struct {
	V2MetaResponseMeta
	DriveID        string             `json:"drive_id"`
	View           V2MetaView         `json:"view"`
	BaseRootPath   string             `json:"base_root_path"`
	SupportedViews []string           `json:"supported_views"`
	RootID         string             `json:"root_id"`
	ReadOnly       bool               `json:"read_only"`
	PseudoRoots    []string           `json:"pseudo_roots"`
	EventSeq       int64              `json:"event_seq"`
	Capabilities   V2MetaCapabilities `json:"capabilities"`
}

// V2MetaCapabilities advertises limits and supported features for /v2/meta/*.
type V2MetaCapabilities struct {
	InlineThreshold      int64 `json:"inline_threshold"`
	MaxInlineBytes       int64 `json:"max_inline_bytes"`
	MaxBlockSize         int64 `json:"max_block_size"`
	ChunkWindowSize      int64 `json:"chunk_window_size"`
	MaxPresignTTLSeconds int   `json:"max_presign_ttl_seconds"`
	MaxReadPlanBlocks    int   `json:"max_read_plan_blocks"`
	MaxCommitWrites      int   `json:"max_commit_writes"`
	MaxBatchReadItems    int   `json:"max_batch_read_items"`
	MaxBatchReadBytes    int   `json:"max_batch_read_bytes"`
	MaxBatchCreateItems  int   `json:"max_batch_create_items"`
	MaxBatchCreateBytes  int64 `json:"max_batch_create_bytes"`
	LookupRelPath        bool  `json:"lookup_rel_path"`
	Symlink              bool  `json:"symlink"`
	AppendLog            bool  `json:"append_log"`
	Xattr                bool  `json:"xattr"`
	Flock                bool  `json:"flock"`
	CopyRange            bool  `json:"copy_range"`
	CommitWriteMtime     bool  `json:"commit_write_mtime"`
}

// V2MetaLookupRequest resolves a single child name or relative path from ParentID.
type V2MetaLookupRequest struct {
	View     V2MetaView `json:"view,omitzero"`
	ParentID string     `json:"parent_id"`
	Name     string     `json:"name,omitempty"`
	RelPath  string     `json:"rel_path,omitempty"`
}

// V2MetaLookupResponse is returned by POST /v2/meta/lookup.
type V2MetaLookupResponse struct {
	V2MetaResponseMeta
	Attr  V2MetaAttr         `json:"attr"`
	Chain []V2MetaLookupStep `json:"chain,omitempty"`
}

// V2MetaLookupStep describes one resolved segment in a rel_path lookup chain.
type V2MetaLookupStep struct {
	ParentID string     `json:"parent_id"`
	Name     string     `json:"name"`
	Attr     V2MetaAttr `json:"attr"`
}

// V2MetaGetAttrRequest fetches attributes for a node ID.
type V2MetaGetAttrRequest struct {
	View        V2MetaView `json:"view,omitzero"`
	NodeID      string     `json:"node_id"`
	IncludeTags bool       `json:"include_tags,omitempty"`
}

// V2MetaAttrResponse wraps a single V2MetaAttr response payload.
type V2MetaAttrResponse struct {
	Attr V2MetaAttr `json:"attr"`
}

// V2MetaGetAttrResponse is the response type for POST /v2/meta/getattr.
type V2MetaGetAttrResponse struct {
	V2MetaResponseMeta
	Attr V2MetaAttr `json:"attr"`
}

// V2MetaCreateResponse is the response type for POST /v2/meta/create.
type V2MetaCreateResponse = V2MetaAttrResponse

// V2MetaReadDirRequest lists entries of DirID with cursor pagination.
type V2MetaReadDirRequest struct {
	View         V2MetaView `json:"view,omitzero"`
	DirID        string     `json:"dir_id"`
	Cursor       string     `json:"cursor,omitempty"`
	Limit        int        `json:"limit,omitempty"`
	IncludeAttrs bool       `json:"include_attrs,omitempty"`
}

// V2MetaReadDirResponse is returned by POST /v2/meta/readdir.
type V2MetaReadDirResponse struct {
	V2MetaResponseMeta
	Entries    []V2MetaDirEntry `json:"entries"`
	NextCursor string           `json:"next_cursor"`
}

// V2MetaDirEntry is a single directory entry returned by POST /v2/meta/readdir.
type V2MetaDirEntry struct {
	Name    string      `json:"name"`
	NodeID  string      `json:"node_id"`
	Kind    V2MetaKind  `json:"kind"`
	Attr    *V2MetaAttr `json:"attr,omitempty"`
	Virtual bool        `json:"virtual,omitempty"`
}

// V2MetaReadLinkRequest reads the target of a symlink node.
type V2MetaReadLinkRequest struct {
	View   V2MetaView `json:"view,omitzero"`
	NodeID string     `json:"node_id"`
}

// V2MetaReadLinkResponse is returned by POST /v2/meta/readlink.
type V2MetaReadLinkResponse struct {
	V2MetaResponseMeta
	Target string `json:"target"`
}

// V2MetaReadPlanRequest requests inline bytes or presigned extent descriptors.
type V2MetaReadPlanRequest struct {
	View             V2MetaView `json:"view,omitzero"`
	NodeID           string     `json:"node_id"`
	Offset           int64      `json:"offset,omitempty"`
	Length           int64      `json:"length,omitempty"`
	ExpectedRevision int64      `json:"expected_revision,omitempty"`
}

// V2MetaReadPlanResponse is returned by POST /v2/meta/read-plan.
type V2MetaReadPlanResponse struct {
	V2MetaResponseMeta
	Attr             V2MetaAttr         `json:"attr"`
	InlineDataBase64 string             `json:"inline_data_base64"`
	Extents          []V2MetaReadExtent `json:"extents"`
	ExpiresAtMs      int64              `json:"expires_at_ms"`
	NextOffset       int64              `json:"next_offset"`
}

// V2MetaReadExtent describes one byte span in a V2MetaReadPlanResponse.
type V2MetaReadExtent struct {
	FileOffset   int64             `json:"file_offset"`
	Length       int64             `json:"length"`
	IsHole       bool              `json:"is_hole"`
	URL          string            `json:"url"`
	Headers      map[string]string `json:"headers"`
	ObjectOffset int64             `json:"object_offset"`
	BlockKey     string            `json:"block_key"`
}

// V2MetaBatchReadRequest fetches inline content for multiple node IDs.
type V2MetaBatchReadRequest struct {
	View    V2MetaView `json:"view,omitzero"`
	NodeIDs []string   `json:"node_ids"`
}

// V2MetaBatchReadResponse is returned by POST /v2/meta/batch-read.
type V2MetaBatchReadResponse struct {
	V2MetaResponseMeta
	Items []V2MetaBatchItem `json:"items"`
}

// V2MetaBatchItem is one per-node result from POST /v2/meta/batch-read.
type V2MetaBatchItem struct {
	NodeID           string      `json:"node_id"`
	Status           string      `json:"status"`
	InlineDataBase64 string      `json:"inline_data_base64"`
	Revision         int64       `json:"revision"`
	Attr             *V2MetaAttr `json:"attr,omitempty"`
}

// V2MetaCreateRequest creates (or opens when Exclusive is false) a file under ParentID.
type V2MetaCreateRequest struct {
	View                    V2MetaView `json:"view,omitzero"`
	ParentID                string     `json:"parent_id"`
	Name                    string     `json:"name"`
	Mode                    *uint32    `json:"mode,omitempty"`
	Layout                  string     `json:"layout,omitempty"`
	Exclusive               bool       `json:"exclusive,omitempty"`
	InitialInlineDataBase64 string     `json:"initial_inline_data_base64,omitempty"`
	ContentType             string     `json:"content_type,omitempty"`
}

// V2MetaBatchCreateRequest creates multiple entries in a single batch call.
type V2MetaBatchCreateRequest struct {
	View  V2MetaView              `json:"view,omitzero"`
	Items []V2MetaBatchCreateItem `json:"items"`
}

// V2MetaBatchCreateItem describes one entry to create inside V2MetaBatchCreateRequest.
type V2MetaBatchCreateItem struct {
	ParentID                string     `json:"parent_id"`
	Name                    string     `json:"name"`
	Kind                    V2MetaKind `json:"kind,omitempty"`
	Mode                    *uint32    `json:"mode,omitempty"`
	Layout                  string     `json:"layout,omitempty"`
	Exclusive               bool       `json:"exclusive,omitempty"`
	InitialInlineDataBase64 string     `json:"initial_inline_data_base64,omitempty"`
	ContentType             string     `json:"content_type,omitempty"`
	Target                  string     `json:"target,omitempty"`
	MtimeMs                 *int64     `json:"mtime_ms,omitempty"`
}

// V2MetaBatchCreateResponse is returned by POST /v2/meta/batch-create.
type V2MetaBatchCreateResponse struct {
	Items []V2MetaBatchCreateResult `json:"items"`
}

// V2MetaBatchCreateResult holds the per-item outcome of POST /v2/meta/batch-create.
type V2MetaBatchCreateResult struct {
	Attr  *V2MetaAttr          `json:"attr,omitempty"`
	Error *V2MetaErrorResponse `json:"error,omitempty"`
}

// V2MetaMkdirRequest creates a directory under ParentID.
type V2MetaMkdirRequest struct {
	View     V2MetaView `json:"view,omitzero"`
	ParentID string     `json:"parent_id"`
	Name     string     `json:"name"`
	Mode     *uint32    `json:"mode,omitempty"`
}

// V2MetaSymlinkRequest creates a symlink under ParentID pointing to Target.
type V2MetaSymlinkRequest struct {
	View     V2MetaView `json:"view,omitzero"`
	ParentID string     `json:"parent_id"`
	Name     string     `json:"name"`
	Target   string     `json:"target"`
}

// V2MetaLinkRequest creates a hardlink to SrcNodeID under DstParentID.
type V2MetaLinkRequest struct {
	View        V2MetaView `json:"view,omitzero"`
	SrcNodeID   string     `json:"src_node_id"`
	DstParentID string     `json:"dst_parent_id"`
	DstName     string     `json:"dst_name"`
}

// V2MetaSetAttrRequest updates mode, size, mtime, and/or tags on NodeID.
// A nil Tags map preserves existing tags; a non-nil empty map clears user tags.
type V2MetaSetAttrRequest struct {
	View             V2MetaView        `json:"view,omitzero"`
	NodeID           string            `json:"node_id"`
	ExpectedRevision int64             `json:"expected_revision,omitempty"`
	Mode             *uint32           `json:"mode,omitempty"`
	Size             *int64            `json:"size,omitempty"`
	MtimeMs          *int64            `json:"mtime_ms,omitempty"`
	Tags             map[string]string `json:"tags,omitzero"`
}

// V2MetaAllocWriteRequest allocates an extent upload session and presigned PUT URLs.
type V2MetaAllocWriteRequest struct {
	View             V2MetaView         `json:"view,omitzero"`
	NodeID           string             `json:"node_id"`
	ExpectedRevision int64              `json:"expected_revision"`
	NewSize          int64              `json:"new_size"`
	IdempotencyKey   string             `json:"idempotency_key,omitempty"`
	Blocks           []V2MetaDirtyBlock `json:"blocks"`
}

// V2MetaDirtyBlock declares one content-addressed dirty block for alloc-write.
type V2MetaDirtyBlock struct {
	Chunk  uint32 `json:"chunk"`
	Off    uint32 `json:"off"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// V2MetaAllocWriteResponse is returned by POST /v2/meta/alloc-write and
// POST /v2/meta/alloc-write/refresh.
type V2MetaAllocWriteResponse struct {
	UploadID          string             `json:"upload_id"`
	ExpiresAtMs       int64              `json:"expires_at_ms"`
	URLExpiresAtMs    int64              `json:"url_expires_at_ms"`
	Blocks            []V2MetaWriteBlock `json:"blocks"`
	CommittedRevision int64              `json:"committed_revision,omitempty"`
}

// V2MetaAllocWriteRefreshResponse is the response type for POST /v2/meta/alloc-write/refresh.
type V2MetaAllocWriteRefreshResponse = V2MetaAllocWriteResponse

// V2MetaWriteBlock describes one presigned upload target in V2MetaAllocWriteResponse.
type V2MetaWriteBlock struct {
	Chunk      uint32            `json:"chunk"`
	Off        uint32            `json:"off"`
	Size       int64             `json:"size"`
	SHA256     string            `json:"sha256"`
	BlockKey   string            `json:"block_key"`
	SkipUpload bool              `json:"skip_upload"`
	URL        string            `json:"url"`
	Headers    map[string]string `json:"headers"`
}

// V2MetaAllocWriteRefreshRequest refreshes presigned PUT URLs for an existing upload.
type V2MetaAllocWriteRefreshRequest struct {
	View     V2MetaView           `json:"view,omitzero"`
	NodeID   string               `json:"node_id"`
	UploadID string               `json:"upload_id"`
	Blocks   []V2MetaRefreshBlock `json:"blocks"`
}

// V2MetaRefreshBlock identifies one previously authorized block digest to re-sign.
type V2MetaRefreshBlock struct {
	SHA256 string `json:"sha256"`
}

// V2MetaCommitWriteRequest commits an inline or extent write to NodeID.
type V2MetaCommitWriteRequest struct {
	View             V2MetaView    `json:"view,omitzero"`
	NodeID           string        `json:"node_id"`
	Mode             string        `json:"mode"`
	ExpectedRevision int64         `json:"expected_revision"`
	InlineOffset     int64         `json:"inline_offset,omitempty"`
	InlineDataBase64 string        `json:"inline_data_base64,omitempty"`
	UploadID         string        `json:"upload_id,omitempty"`
	NewSize          int64         `json:"new_size,omitempty"`
	Slices           []V2MetaSlice `json:"slices,omitempty"`
	MtimeMs          *int64        `json:"mtime_ms,omitempty"`
}

// V2MetaSlice maps one uploaded content-addressed block into an extent chunk.
type V2MetaSlice struct {
	Chunk     uint32 `json:"chunk"`
	Off       uint32 `json:"off"`
	Len       uint32 `json:"len"`
	BOff      uint32 `json:"boff"`
	BlockKey  string `json:"block_key"`
	BlockSize int64  `json:"block_size"`
}

// V2MetaCommitWriteResponse is returned by POST /v2/meta/commit-write.
type V2MetaCommitWriteResponse struct {
	Attr              *V2MetaAttr `json:"attr,omitempty"`
	CommittedRevision int64       `json:"committed_revision"`
	FileID            string      `json:"file_id"`
}

// V2MetaAppendRequest appends bytes to an append_log file with triple CAS.
type V2MetaAppendRequest struct {
	View             V2MetaView `json:"view,omitzero"`
	NodeID           string     `json:"node_id"`
	ExpectedRevision int64      `json:"expected_revision"`
	ExpectedSize     int64      `json:"expected_size"`
	ExpectedResource string     `json:"expected_resource"`
	DataBase64       string     `json:"data_base64"`
}

// V2MetaAppendResponse is returned by POST /v2/meta/append.
type V2MetaAppendResponse struct {
	Attr              *V2MetaAttr `json:"attr,omitempty"`
	CommittedRevision int64       `json:"committed_revision"`
	Size              int64       `json:"size"`
	ResourceID        string      `json:"resource_id"`
}

// V2MetaUnlinkRequest unlinks a file or symlink dentry from ParentID.
type V2MetaUnlinkRequest struct {
	View           V2MetaView `json:"view,omitzero"`
	ParentID       string     `json:"parent_id"`
	Name           string     `json:"name"`
	ExpectedNodeID string     `json:"expected_node_id,omitempty"`
}

// V2MetaRmdirRequest removes an empty directory dentry from ParentID.
type V2MetaRmdirRequest struct {
	View           V2MetaView `json:"view,omitzero"`
	ParentID       string     `json:"parent_id"`
	Name           string     `json:"name"`
	ExpectedNodeID string     `json:"expected_node_id,omitempty"`
}

// V2MetaRenameFileRequest atomically renames a file or symlink dentry.
type V2MetaRenameFileRequest struct {
	View                V2MetaView `json:"view,omitzero"`
	SrcParentID         string     `json:"src_parent_id"`
	SrcName             string     `json:"src_name"`
	DstParentID         string     `json:"dst_parent_id"`
	DstName             string     `json:"dst_name"`
	ExpectedSrcNodeID   string     `json:"expected_src_node_id,omitempty"`
	NoReplace           bool       `json:"noreplace,omitempty"`
	ExpectedDstNodeID   string     `json:"expected_dst_node_id,omitempty"`
	ExpectedDstRevision int64      `json:"expected_dst_revision,omitempty"`
}

// V2MetaRenameDirRequest atomically renames a directory dentry.
type V2MetaRenameDirRequest struct {
	View              V2MetaView `json:"view,omitzero"`
	SrcParentID       string     `json:"src_parent_id"`
	SrcName           string     `json:"src_name"`
	DstParentID       string     `json:"dst_parent_id"`
	DstName           string     `json:"dst_name"`
	ExpectedSrcNodeID string     `json:"expected_src_node_id,omitempty"`
	ReplaceEmptyDest  bool       `json:"replace_empty_dest,omitempty"`
}

// V2MetaOKResponse is returned by unlink, rmdir, rename-file, and rename-dir.
type V2MetaOKResponse struct {
	OK bool `json:"ok"`
}

// V2MetaCopyRangeRequest requests a server-side zero-copy byte-range clone
// between two files without transferring block payloads through the client.
type V2MetaCopyRangeRequest struct {
	View                V2MetaView `json:"view,omitzero"`
	SrcNodeID           string     `json:"src_node_id"`
	DstNodeID           string     `json:"dst_node_id"`
	SrcOffset           int64      `json:"src_offset"`
	DstOffset           int64      `json:"dst_offset"`
	Length              int64      `json:"length"`
	ExpectedDstRevision int64      `json:"expected_dst_revision,omitempty"`
}

// V2MetaCopyRangeResponse is returned by POST /v2/meta/copy-range.
type V2MetaCopyRangeResponse struct {
	CopiedBytes int64      `json:"copied_bytes"`
	DstAttr     V2MetaAttr `json:"dst_attr"`
	EventSeq    int64      `json:"event_seq"`
}

/* Structured Error Type and Classifiers */

// V2MetaError represents a non-2xx HTTP response from a /v2/meta/* endpoint.
type V2MetaError struct {
	StatusCode    int
	Code          string
	Errno         int
	Message       string
	Remedy        string
	RetryAfter    time.Duration
	RateLimit     *RateLimitInfo
	PublishedFSID []string
}

// V2MetaProtocolError marks malformed successful /v2/meta/* responses (for
// example invalid JSON) separately from transport failures.
type V2MetaProtocolError struct {
	Endpoint string
	Err      error
}

func (e *V2MetaProtocolError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("decode %s response: %v", e.Endpoint, e.Err)
}

func (e *V2MetaProtocolError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// PublishedErrorKind classifies a Published FS view failure for bind
// preflight exit-code mapping and runtime error translation.
type PublishedErrorKind string

const (
	PublishedErrorUnsupported PublishedErrorKind = "unsupported"
	PublishedErrorPermanent   PublishedErrorKind = "permanent"
	PublishedErrorTransient   PublishedErrorKind = "transient"
	PublishedErrorProtocol    PublishedErrorKind = "protocol"
)

// PublishedError carries the classified result for a Published FS request.
// Unwrap exposes only the already-classified errno, never the raw V2MetaError,
// so generic 404/errno-2 handling cannot bypass Published proof checks.
type PublishedError struct {
	Kind       PublishedErrorKind
	StatusCode int
	Code       string
	Errno      syscall.Errno
	Message    string
}

func (e *PublishedError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Code != "" && e.StatusCode != 0 {
		if e.Message != "" {
			return fmt.Sprintf("published HTTP %d %s: %s", e.StatusCode, e.Code, e.Message)
		}
		return fmt.Sprintf("published HTTP %d %s", e.StatusCode, e.Code)
	}
	if e.Message != "" {
		return "published: " + e.Message
	}
	return "published: " + string(e.Kind)
}

func (e *PublishedError) Unwrap() error {
	if e == nil || e.Errno == 0 {
		return nil
	}
	return e.Errno
}

func (e *V2MetaError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Code != "" && e.Message != "" {
		if e.Errno != 0 {
			return fmt.Sprintf("v2/meta HTTP %d %s (errno %d): %s", e.StatusCode, e.Code, e.Errno, e.Message)
		}
		return fmt.Sprintf("v2/meta HTTP %d %s: %s", e.StatusCode, e.Code, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("v2/meta HTTP %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("v2/meta HTTP %d", e.StatusCode)
}

// Unwrap maps /v2/meta/* wire codes and Linux-ABI errno numbers to portable
// syscall.Errno values so errors.Is works across Linux and macOS.
func (e *V2MetaError) Unwrap() error {
	if e == nil {
		return nil
	}
	if strings.HasPrefix(e.Code, "PUBLISHED_") || len(e.PublishedFSID) > 0 {
		return nil
	}
	if mapped := v2MetaCodeToSyscall(e.Code); mapped != 0 {
		return mapped
	}
	if mapped := v2MetaLinuxErrnoToSyscall(e.Errno); mapped != 0 {
		return mapped
	}
	switch e.StatusCode {
	case http.StatusNotFound:
		return syscall.ENOENT
	case http.StatusUnauthorized, http.StatusForbidden:
		return syscall.EACCES
	case http.StatusNotImplemented:
		return syscall.ENOSYS
	case http.StatusGone:
		return syscall.ESTALE
	case http.StatusGatewayTimeout:
		return syscall.ETIMEDOUT
	case http.StatusInsufficientStorage:
		return syscall.EDQUOT
	case http.StatusBadRequest:
		return syscall.EINVAL
	case http.StatusInternalServerError:
		return syscall.EIO
	}
	return nil
}

// Is supports errors.Is(err, ErrConflict) for HTTP 409 responses.
func (e *V2MetaError) Is(target error) bool {
	if e == nil {
		return false
	}
	if strings.HasPrefix(e.Code, "PUBLISHED_") || len(e.PublishedFSID) > 0 {
		return false
	}
	return target == ErrConflict && e.StatusCode == http.StatusConflict
}

func v2MetaCodeToSyscall(code string) syscall.Errno {
	switch code {
	case V2MetaErrCodeNotFound:
		return syscall.ENOENT
	case V2MetaErrCodeAlreadyExists:
		return syscall.EEXIST
	case V2MetaErrCodeAccessDenied, V2MetaErrCodeUnauthorized:
		return syscall.EACCES
	case V2MetaErrCodeReadOnly:
		return syscall.EROFS
	case V2MetaErrCodeNotEmpty:
		return syscall.ENOTEMPTY
	case V2MetaErrCodeNotADirectory:
		return syscall.ENOTDIR
	case V2MetaErrCodeIsADirectory:
		return syscall.EISDIR
	case V2MetaErrCodeNameTooLong:
		return syscall.ENAMETOOLONG
	case V2MetaErrCodeViewNotImplemented:
		return syscall.ENOSYS
	case V2MetaErrCodeInvalidArgument, V2MetaErrCodeLayoutConflict,
		V2MetaErrCodeIdempotencyConflict, V2MetaErrCodeRangeNotSatisfiable:
		return syscall.EINVAL
	case V2MetaErrCodePayloadTooLarge:
		return syscall.EFBIG
	case V2MetaErrCodeBudgetExceeded:
		return syscall.ENOSPC
	case V2MetaErrCodeQuotaExceeded:
		return syscall.EDQUOT
	case V2MetaErrCodeUploadExpired:
		return syscall.ESTALE
	case V2MetaErrCodeTimeout:
		return syscall.ETIMEDOUT
	case V2MetaErrCodeCanceled:
		return syscall.ECANCELED
	case V2MetaErrCodeRevisionConflict, V2MetaErrCodePreconditionFailed,
		V2MetaErrCodeAuthzFanoutExceeded, V2MetaErrCodeCompactRequired,
		V2MetaErrCodeLayerFenceMismatch, V2MetaErrCodeExtentBlockDeleting,
		V2MetaErrCodeSchemaConverging:
		return syscall.EAGAIN
	case V2MetaErrCodeInternal:
		return syscall.EIO
	default:
		return 0
	}
}

func v2MetaLinuxErrnoToSyscall(errno int) syscall.Errno {
	switch errno {
	case 2:
		return syscall.ENOENT
	case 5:
		return syscall.EIO
	case 11:
		return syscall.EAGAIN
	case 13:
		return syscall.EACCES
	case 17:
		return syscall.EEXIST
	case 20:
		return syscall.ENOTDIR
	case 21:
		return syscall.EISDIR
	case 22:
		return syscall.EINVAL
	case 27:
		return syscall.EFBIG
	case 28:
		return syscall.ENOSPC
	case 30:
		return syscall.EROFS
	case 36:
		return syscall.ENAMETOOLONG
	case 38:
		return syscall.ENOSYS
	case 39:
		return syscall.ENOTEMPTY
	case 110:
		return syscall.ETIMEDOUT
	case 116:
		return syscall.ESTALE
	case 122:
		return syscall.EDQUOT
	case 125:
		return syscall.ECANCELED
	default:
		return 0
	}
}

// IsV2MetaNotFound reports whether err is a /v2/meta/* NOT_FOUND / 404 error.
func IsV2MetaNotFound(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && !strings.HasPrefix(me.Code, "PUBLISHED_") && len(me.PublishedFSID) == 0 &&
		(me.StatusCode == http.StatusNotFound || me.Code == V2MetaErrCodeNotFound)
}

// IsV2MetaConflict reports whether err is an HTTP 409 /v2/meta/* conflict error.
func IsV2MetaConflict(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.StatusCode == http.StatusConflict
}

// IsV2MetaLayoutConflict reports whether err is a LAYOUT_CONFLICT error.
func IsV2MetaLayoutConflict(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.Code == V2MetaErrCodeLayoutConflict
}

// IsV2MetaRevisionConflict reports whether err is a REVISION_CONFLICT error.
func IsV2MetaRevisionConflict(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.Code == V2MetaErrCodeRevisionConflict
}

// IsV2MetaCompactRequired reports whether err is an EXTENT_COMPACT_REQUIRED error.
func IsV2MetaCompactRequired(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.Code == V2MetaErrCodeCompactRequired
}

// IsV2MetaUnsupported reports whether err indicates /v2/meta/* or the requested
// view is not implemented on the server (HTTP 404 or 501).
func IsV2MetaUnsupported(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && !strings.HasPrefix(me.Code, "PUBLISHED_") && len(me.PublishedFSID) == 0 &&
		(me.StatusCode == http.StatusNotFound || me.StatusCode == http.StatusNotImplemented)
}

// IsV2MetaCopyRangeFallback reports whether a /v2/meta/copy-range error should
// fall back to client-side chunked copy: HTTP 404/501 (endpoint unsupported) or
// HTTP 409 LAYOUT_CONFLICT with remedy "use_client_copy" or empty.
func IsV2MetaCopyRangeFallback(err error) bool {
	if IsV2MetaUnsupported(err) {
		return true
	}
	var me *V2MetaError
	if !errors.As(err, &me) {
		return false
	}
	return me.Code == V2MetaErrCodeLayoutConflict &&
		(me.Remedy == "" || me.Remedy == "use_client_copy")
}

// IsV2MetaPreconditionFailed reports whether err is a PRECONDITION_FAILED error.
func IsV2MetaPreconditionFailed(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.Code == V2MetaErrCodePreconditionFailed
}

// IsV2MetaAlreadyExists reports whether err is an ALREADY_EXISTS error.
func IsV2MetaAlreadyExists(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.Code == V2MetaErrCodeAlreadyExists
}

// IsV2MetaUploadExpired reports whether err is an UPLOAD_EXPIRED / 410 error.
func IsV2MetaUploadExpired(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && (me.StatusCode == http.StatusGone || me.Code == V2MetaErrCodeUploadExpired)
}

// IsV2MetaReadOnly reports whether err is a READ_ONLY error.
func IsV2MetaReadOnly(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.Code == V2MetaErrCodeReadOnly
}

// IsV2MetaUnauthorized reports whether err is an HTTP 401 UNAUTHORIZED error.
func IsV2MetaUnauthorized(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && (me.StatusCode == http.StatusUnauthorized || me.Code == V2MetaErrCodeUnauthorized)
}

// IsV2MetaAccessDenied reports whether err is an ACCESS_DENIED error.
func IsV2MetaAccessDenied(err error) bool {
	var me *V2MetaError
	return errors.As(err, &me) && me.Code == V2MetaErrCodeAccessDenied
}

const (
	statusClientClosedRequest      = 499
	publishedErrnoInvalidArgument  = 22
	publishedErrnoNameTooLong      = 36
	publishedErrnoNotDirectory     = 20
	publishedErrnoIsDirectory      = 21
	publishedErrnoRevisionConflict = 11
)

func v2MetaContainsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func v2MetaHasUniquePublishedFSID(values []string, driveID string) bool {
	return driveID != "" && len(values) == 1 && values[0] == driveID
}

func newPublishedError(kind PublishedErrorKind, statusCode int, code string, errno syscall.Errno, message string) *PublishedError {
	return &PublishedError{Kind: kind, StatusCode: statusCode, Code: code, Errno: errno, Message: message}
}

func publishedProtocolError(message string) *PublishedError {
	return newPublishedError(PublishedErrorProtocol, 0, "", syscall.EIO, message)
}

// ValidateV2MetaPublishedHeader verifies the raw X-Drive9-Published-FS-ID
// header values captured from a Published FS response.
func ValidateV2MetaPublishedHeader(values []string, driveID string) error {
	if !v2MetaHasUniquePublishedFSID(values, driveID) {
		return publishedProtocolError("response is missing a unique matching " + V2MetaPublishedFSIDHeader)
	}
	return nil
}

// ValidateV2MetaPublishedCapabilities verifies the Published FS #650
// capabilities response before it is used for a target.
func ValidateV2MetaPublishedCapabilities(resp *V2MetaCapabilitiesResponse, driveID string) error {
	if resp == nil {
		return publishedProtocolError("nil published capabilities response")
	}
	if driveID == "" || resp.DriveID != driveID {
		return publishedProtocolError("published capabilities drive_id mismatch")
	}
	if resp.View.Kind != V2MetaViewPublished || resp.View.DriveID != driveID {
		return publishedProtocolError("published capabilities view mismatch")
	}
	if resp.BaseRootPath != "/" {
		return publishedProtocolError("published capabilities base_root_path must be /")
	}
	if resp.RootID != "root" {
		return publishedProtocolError("published capabilities root_id must be root")
	}
	if !resp.ReadOnly {
		return publishedProtocolError("published capabilities read_only must be true")
	}
	if !v2MetaContainsString(resp.SupportedViews, string(V2MetaViewPublished)) {
		return publishedProtocolError("published capabilities do not advertise published view")
	}
	if len(resp.PseudoRoots) != 0 {
		return publishedProtocolError("published capabilities pseudo_roots must be empty")
	}
	return ValidateV2MetaPublishedHeader(resp.PublishedFSID, driveID)
}

// ValidateV2MetaPublishedRoot verifies the root probe used to complete
// publishedVerified on a target.
func ValidateV2MetaPublishedRoot(resp *V2MetaGetAttrResponse, driveID string) error {
	if resp == nil {
		return publishedProtocolError("nil published root response")
	}
	if err := ValidateV2MetaPublishedHeader(resp.PublishedFSID, driveID); err != nil {
		return err
	}
	if resp.Attr.Kind != V2MetaKindDir || resp.Attr.NodeID != "root" {
		return publishedProtocolError("published root probe did not return the root directory")
	}
	return nil
}

// CanFallbackPublishedBatch excludes explicit server cancellations and timeouts.
func CanFallbackPublishedBatch(err error) bool {
	var pe *PublishedError
	return errors.As(err, &pe) && pe.Kind == PublishedErrorTransient &&
		(pe.Errno == syscall.EAGAIN || pe.StatusCode == 0 && pe.Errno == syscall.ETIMEDOUT)
}

// ClassifyV2MetaPublishedError is the single Published FS error classifier.
// verified is false while a new target is still probing capabilities/root and
// true after both probes succeed.
func ClassifyV2MetaPublishedError(err error, driveID string, verified bool) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return newPublishedError(PublishedErrorTransient, 0, V2MetaErrCodeCanceled, syscall.ECANCELED, "request canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return newPublishedError(PublishedErrorTransient, 0, V2MetaErrCodeTimeout, syscall.ETIMEDOUT, "request timed out")
	}
	var protocolErr *V2MetaProtocolError
	if errors.As(err, &protocolErr) {
		return publishedProtocolError(protocolErr.Error())
	}
	var me *V2MetaError
	if errors.As(err, &me) {
		return classifyPublishedV2MetaError(me, driveID, verified)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return newPublishedError(PublishedErrorTransient, 0, V2MetaErrCodeTimeout, syscall.ETIMEDOUT, err.Error())
		}
		return newPublishedError(PublishedErrorTransient, 0, "", syscall.EAGAIN, err.Error())
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return newPublishedError(PublishedErrorTransient, 0, "", syscall.EAGAIN, err.Error())
	}
	return publishedProtocolError("unrecognized published response error: " + err.Error())
}

func classifyPublishedV2MetaError(me *V2MetaError, driveID string, verified bool) error {
	if me == nil {
		return nil
	}
	if me.Code == V2MetaErrCodeCanceled || me.StatusCode == statusClientClosedRequest {
		return newPublishedError(PublishedErrorTransient, me.StatusCode, me.Code, syscall.ECANCELED, me.Message)
	}
	if me.Code == V2MetaErrCodeTimeout || me.StatusCode == http.StatusGatewayTimeout {
		return newPublishedError(PublishedErrorTransient, me.StatusCode, me.Code, syscall.ETIMEDOUT, me.Message)
	}
	if !verified {
		switch {
		case me.Code == V2MetaErrCodePublishedFSNotFound:
			if me.StatusCode == http.StatusNotFound {
				return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EIO, "published filesystem not found")
			}
			return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "invalid published filesystem error")
		case me.Code == V2MetaErrCodePublishedPathNotFound:
			if me.StatusCode == http.StatusNotFound {
				return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "published path is unavailable before verification")
			}
			return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "invalid published path error")
		case me.Code == V2MetaErrCodePublishedFSUnavailable:
			if me.StatusCode == http.StatusServiceUnavailable {
				return newPublishedError(PublishedErrorTransient, me.StatusCode, me.Code, syscall.EAGAIN, "published filesystem unavailable")
			}
			return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "invalid published unavailable error")
		case strings.HasPrefix(me.Code, "PUBLISHED_"):
			return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "unexpected published response")
		case me.StatusCode == http.StatusBadRequest || me.StatusCode == http.StatusNotFound || me.StatusCode == http.StatusNotImplemented:
			return newPublishedError(PublishedErrorUnsupported, me.StatusCode, me.Code, syscall.EIO, "published view is not supported")
		case me.StatusCode == http.StatusUnauthorized:
			return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EACCES, "unauthorized")
		case me.StatusCode == http.StatusForbidden:
			if me.Code == V2MetaErrCodeReadOnly {
				return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EROFS, "published view is read-only")
			}
			return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EACCES, "access denied")
		case me.StatusCode == http.StatusTooManyRequests || me.StatusCode >= 500:
			return newPublishedError(PublishedErrorTransient, me.StatusCode, me.Code, syscall.EAGAIN, "transient published failure")
		default:
			return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "invalid pre-verification published response")
		}
	}

	switch me.Code {
	case V2MetaErrCodePublishedPathNotFound:
		if me.StatusCode == http.StatusNotFound && v2MetaHasUniquePublishedFSID(me.PublishedFSID, driveID) {
			return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.ENOENT, "published path not found")
		}
		return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "published path miss without a unique matching proof")
	case V2MetaErrCodePublishedFSNotFound:
		if me.StatusCode == http.StatusNotFound {
			return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EIO, "published filesystem not found")
		}
		return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "invalid published filesystem error")
	case V2MetaErrCodePublishedFSUnavailable:
		if me.StatusCode == http.StatusServiceUnavailable {
			return newPublishedError(PublishedErrorTransient, me.StatusCode, me.Code, syscall.EAGAIN, "published filesystem unavailable")
		}
		return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "invalid published unavailable error")
	}

	switch me.StatusCode {
	case http.StatusUnauthorized:
		return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EACCES, "unauthorized")
	case http.StatusForbidden:
		if me.Code == V2MetaErrCodeReadOnly {
			return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EROFS, "published view is read-only")
		}
		if me.Code == V2MetaErrCodeAccessDenied {
			return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, syscall.EACCES, "access denied")
		}
		return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "unexpected forbidden published response")
	case http.StatusTooManyRequests:
		return newPublishedError(PublishedErrorTransient, me.StatusCode, me.Code, syscall.EAGAIN, "rate limited")
	}
	if errno, ok := publishedAllowlistErrno(me, driveID); ok {
		return newPublishedError(PublishedErrorPermanent, me.StatusCode, me.Code, errno, me.Message)
	}
	if me.StatusCode == http.StatusNotImplemented || me.StatusCode == http.StatusBadRequest || me.StatusCode == http.StatusNotFound || me.StatusCode == http.StatusConflict {
		return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "unexpected published response")
	}
	if me.StatusCode >= 500 {
		return newPublishedError(PublishedErrorTransient, me.StatusCode, me.Code, syscall.EAGAIN, "transient published failure")
	}
	return newPublishedError(PublishedErrorProtocol, me.StatusCode, me.Code, syscall.EIO, "unexpected published response")
}

func publishedAllowlistErrno(me *V2MetaError, driveID string) (syscall.Errno, bool) {
	switch {
	case me.StatusCode == http.StatusBadRequest && me.Code == V2MetaErrCodeInvalidArgument && me.Errno == publishedErrnoInvalidArgument:
		return syscall.EINVAL, true
	case me.StatusCode == http.StatusBadRequest && me.Code == V2MetaErrCodeNameTooLong && me.Errno == publishedErrnoNameTooLong:
		return syscall.ENAMETOOLONG, true
	case me.StatusCode == http.StatusConflict && me.Code == V2MetaErrCodeNotADirectory && me.Errno == publishedErrnoNotDirectory:
		return syscall.ENOTDIR, true
	case me.StatusCode == http.StatusConflict && me.Code == V2MetaErrCodeIsADirectory && me.Errno == publishedErrnoIsDirectory:
		return syscall.EISDIR, true
	case me.StatusCode == http.StatusConflict && me.Code == V2MetaErrCodeRevisionConflict && me.Errno == publishedErrnoRevisionConflict:
		return syscall.EAGAIN, true
	case me.StatusCode == http.StatusRequestedRangeNotSatisfiable && me.Code == V2MetaErrCodeRangeNotSatisfiable && me.Errno == publishedErrnoInvalidArgument:
		if v2MetaHasUniquePublishedFSID(me.PublishedFSID, driveID) {
			return syscall.ERANGE, true
		}
	}
	return 0, false
}

/* Client RPC Methods (All 22 /v2/meta/* Endpoints) */

// V2MetaCapabilities calls GET /v2/meta/capabilities for view.
func (c *Client) V2MetaCapabilities(ctx context.Context, view V2MetaView) (*V2MetaCapabilitiesResponse, error) {
	endpoint := "/v2/meta/capabilities"
	q := url.Values{}
	if view.Kind != "" {
		q.Set("view", string(view.Kind))
	}
	if view.LayerID != "" {
		q.Set("layer_id", view.LayerID)
	}
	if view.DriveID != "" {
		q.Set("drive_id", view.DriveID)
	}
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	var resp V2MetaCapabilitiesResponse
	if err := c.doV2Meta(ctx, http.MethodGet, endpoint, nil, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaLookup calls POST /v2/meta/lookup.
func (c *Client) V2MetaLookup(ctx context.Context, req V2MetaLookupRequest) (*V2MetaLookupResponse, error) {
	var resp V2MetaLookupResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/lookup", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaGetAttr calls POST /v2/meta/getattr.
func (c *Client) V2MetaGetAttr(ctx context.Context, req V2MetaGetAttrRequest) (*V2MetaGetAttrResponse, error) {
	var resp V2MetaGetAttrResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/getattr", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

type plainAttr V2MetaAttr
type publishedWireAttr struct {
	plainAttr
	Size     *int64  `json:"size"`
	Revision *int64  `json:"revision"`
	Mode     *uint32 `json:"mode"`
	Nlink    *uint32 `json:"nlink"`
	Mtime    *int64  `json:"mtime_ms"`
	Ctime    *int64  `json:"ctime_ms"`
}

func (a *publishedWireAttr) checked() (*V2MetaAttr, error) {
	if a == nil {
		return nil, nil
	}
	if a.NodeID == "" || a.Kind == "" || a.Size == nil || a.Revision == nil || a.Mode == nil || a.Nlink == nil || a.Mtime == nil || a.Ctime == nil {
		return nil, publishedProtocolError("incomplete published attributes")
	}
	attr := V2MetaAttr(a.plainAttr)
	attr.Size, attr.Revision, attr.Mode, attr.Nlink = *a.Size, *a.Revision, *a.Mode, *a.Nlink
	attr.MtimeMs, attr.CtimeMs, attr.HasMode, attr.HasMtimeMs = *a.Mtime, *a.Ctime, true, true
	return &attr, nil
}

// V2MetaReadDir calls POST /v2/meta/readdir.
func (c *Client) V2MetaReadDir(ctx context.Context, req V2MetaReadDirRequest) (*V2MetaReadDirResponse, error) {
	if req.View.Kind == V2MetaViewPublished {
		// A missing cursor must never turn a prefix into proof of absence.
		var page struct {
			V2MetaResponseMeta
			Entries []struct {
				V2MetaDirEntry
				Attr *publishedWireAttr `json:"attr"`
			} `json:"entries"`
			Next *string `json:"next_cursor"`
		}
		if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/readdir", req, &page, true); err != nil {
			return nil, err
		}
		if page.Entries == nil || page.Next == nil {
			return nil, publishedProtocolError("incomplete published readdir response")
		}
		entries := make([]V2MetaDirEntry, len(page.Entries))
		for i, row := range page.Entries {
			entries[i] = row.V2MetaDirEntry
			if row.Name == "" || row.NodeID == "" || row.Kind == "" {
				return nil, publishedProtocolError("incomplete published directory entry")
			}
			attr, err := row.Attr.checked()
			if err != nil {
				return nil, err
			}
			entries[i].Attr = attr
		}
		return &V2MetaReadDirResponse{V2MetaResponseMeta: page.V2MetaResponseMeta, Entries: entries, NextCursor: *page.Next}, nil
	}
	var resp V2MetaReadDirResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/readdir", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaReadLink calls POST /v2/meta/readlink.
func (c *Client) V2MetaReadLink(ctx context.Context, req V2MetaReadLinkRequest) (*V2MetaReadLinkResponse, error) {
	var resp V2MetaReadLinkResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/readlink", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaReadPlan calls POST /v2/meta/read-plan.
func (c *Client) V2MetaReadPlan(ctx context.Context, req V2MetaReadPlanRequest) (*V2MetaReadPlanResponse, error) {
	var resp V2MetaReadPlanResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/read-plan", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

type publishedBatchWire struct {
	V2MetaResponseMeta
	demand   bool
	explicit bool
	driveID  string
	Items    []struct {
		V2MetaBatchItem
		Revision *int64             `json:"revision"`
		Data     *string            `json:"inline_data_base64"`
		Attr     *publishedWireAttr `json:"attr"`
	} `json:"items"`
}

// A partial success cannot prove a complete directory or a complete batch.
func decodePublishedReply(resp *http.Response, dst any, driveID string, demand bool) error {
	if resp.StatusCode != http.StatusOK {
		return errors.New("unexpected published response status")
	}
	if err := ValidateV2MetaPublishedHeader(resp.Header.Values(V2MetaPublishedFSIDHeader), driveID); err != nil {
		return err
	}
	if demand {
		data, err := io.ReadAll(io.LimitReader(resp.Body, publishedSmallDirMaxBatchResponse+1))
		if err != nil {
			return err
		}
		if len(data) > publishedSmallDirMaxBatchResponse {
			return errors.New("oversized published batch response")
		}
		return json.Unmarshal(data, dst)
	}
	dec := json.NewDecoder(resp.Body)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	_, err := dec.Token()
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("trailing published response data")
}

// V2MetaPublishedBatchRead uses the same endpoint and retry budget for
// proactive and on-demand reads. Only demand limits the encoded body.
func (c *Client) V2MetaPublishedBatchRead(ctx context.Context, req V2MetaBatchReadRequest, demand bool) (*V2MetaBatchReadResponse, error) {
	return c.publishedBatchRead(ctx, req, publishedBatchWire{demand: demand})
}

func (c *Client) publishedBatchRead(ctx context.Context, req V2MetaBatchReadRequest, wire publishedBatchWire) (*V2MetaBatchReadResponse, error) {
	if req.View.Kind != V2MetaViewPublished || req.View.DriveID == "" {
		return nil, publishedProtocolError("expected published batch view")
	}
	wire.driveID = req.View.DriveID
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/batch-read", req, &wire, true); err != nil {
		return nil, err
	}
	if wire.Items == nil {
		return nil, publishedProtocolError("missing published batch items")
	}
	items := make([]V2MetaBatchItem, len(wire.Items))
	for i, w := range wire.Items {
		if w.Revision == nil || *w.Revision < 0 || w.Data == nil || w.NodeID == "" || w.Status == "" {
			return nil, publishedProtocolError("incomplete published batch item")
		}
		// Only the explicit API historically accepted the ID on the item alone.
		if wire.explicit && w.Attr != nil && w.Attr.NodeID == "" && slices.Contains(req.NodeIDs, w.NodeID) {
			w.Attr.NodeID = w.NodeID
		}
		a, err := w.Attr.checked()
		if err != nil {
			return nil, err
		}
		items[i] = w.V2MetaBatchItem
		items[i].Revision, items[i].InlineDataBase64, items[i].Attr = *w.Revision, *w.Data, a
	}
	return &V2MetaBatchReadResponse{V2MetaResponseMeta: wire.V2MetaResponseMeta, Items: items}, nil
}

// V2MetaBatchRead calls POST /v2/meta/batch-read.
func (c *Client) V2MetaBatchRead(ctx context.Context, req V2MetaBatchReadRequest) (*V2MetaBatchReadResponse, error) {
	if req.NodeIDs == nil {
		req.NodeIDs = []string{}
	}
	if req.View.Kind == V2MetaViewPublished {
		return c.publishedBatchRead(ctx, req, publishedBatchWire{explicit: true})
	}
	var resp V2MetaBatchReadResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/batch-read", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaCreate calls POST /v2/meta/create.
func (c *Client) V2MetaCreate(ctx context.Context, req V2MetaCreateRequest) (*V2MetaCreateResponse, error) {
	var resp V2MetaCreateResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/create", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaBatchCreate calls POST /v2/meta/batch-create.
func (c *Client) V2MetaBatchCreate(ctx context.Context, req V2MetaBatchCreateRequest) (*V2MetaBatchCreateResponse, error) {
	if req.Items == nil {
		req.Items = []V2MetaBatchCreateItem{}
	}
	var resp V2MetaBatchCreateResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/batch-create", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaMkdir calls POST /v2/meta/mkdir.
func (c *Client) V2MetaMkdir(ctx context.Context, req V2MetaMkdirRequest) (*V2MetaAttrResponse, error) {
	var resp V2MetaAttrResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/mkdir", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaSymlink calls POST /v2/meta/symlink.
func (c *Client) V2MetaSymlink(ctx context.Context, req V2MetaSymlinkRequest) (*V2MetaAttrResponse, error) {
	var resp V2MetaAttrResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/symlink", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaLink calls POST /v2/meta/link.
func (c *Client) V2MetaLink(ctx context.Context, req V2MetaLinkRequest) (*V2MetaAttrResponse, error) {
	var resp V2MetaAttrResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/link", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaSetAttr calls POST /v2/meta/setattr.
func (c *Client) V2MetaSetAttr(ctx context.Context, req V2MetaSetAttrRequest) (*V2MetaAttrResponse, error) {
	var resp V2MetaAttrResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/setattr", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaAllocWrite calls POST /v2/meta/alloc-write.
// Requests carrying a non-empty IdempotencyKey are safely retried on transient
// transport or 503 failures.
func (c *Client) V2MetaAllocWrite(ctx context.Context, req V2MetaAllocWriteRequest) (*V2MetaAllocWriteResponse, error) {
	if req.Blocks == nil {
		req.Blocks = []V2MetaDirtyBlock{}
	}
	idempotent := req.IdempotencyKey != ""
	var resp V2MetaAllocWriteResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/alloc-write", req, &resp, idempotent); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaAllocWriteRefresh calls POST /v2/meta/alloc-write/refresh.
func (c *Client) V2MetaAllocWriteRefresh(ctx context.Context, req V2MetaAllocWriteRefreshRequest) (*V2MetaAllocWriteRefreshResponse, error) {
	if req.Blocks == nil {
		req.Blocks = []V2MetaRefreshBlock{}
	}
	var resp V2MetaAllocWriteRefreshResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/alloc-write/refresh", req, &resp, true); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaCommitWrite calls POST /v2/meta/commit-write.
// patch_extent commits with an UploadID recover idempotently on the server and
// are safely retried on transient transport or 503 failures.
func (c *Client) V2MetaCommitWrite(ctx context.Context, req V2MetaCommitWriteRequest) (*V2MetaCommitWriteResponse, error) {
	idempotent := req.Mode == V2MetaCommitPatchExtent && req.UploadID != ""
	var resp V2MetaCommitWriteResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/commit-write", req, &resp, idempotent); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaAppend calls POST /v2/meta/append.
func (c *Client) V2MetaAppend(ctx context.Context, req V2MetaAppendRequest) (*V2MetaAppendResponse, error) {
	var resp V2MetaAppendResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/append", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaUnlink calls POST /v2/meta/unlink.
func (c *Client) V2MetaUnlink(ctx context.Context, req V2MetaUnlinkRequest) (*V2MetaOKResponse, error) {
	var resp V2MetaOKResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/unlink", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaRmdir calls POST /v2/meta/rmdir.
func (c *Client) V2MetaRmdir(ctx context.Context, req V2MetaRmdirRequest) (*V2MetaOKResponse, error) {
	var resp V2MetaOKResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/rmdir", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaRenameFile calls POST /v2/meta/rename-file.
func (c *Client) V2MetaRenameFile(ctx context.Context, req V2MetaRenameFileRequest) (*V2MetaOKResponse, error) {
	var resp V2MetaOKResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/rename-file", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaRenameDir calls POST /v2/meta/rename-dir.
func (c *Client) V2MetaRenameDir(ctx context.Context, req V2MetaRenameDirRequest) (*V2MetaOKResponse, error) {
	var resp V2MetaOKResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/rename-dir", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

// V2MetaCopyRange calls POST /v2/meta/copy-range.
func (c *Client) V2MetaCopyRange(ctx context.Context, req V2MetaCopyRangeRequest) (*V2MetaCopyRangeResponse, error) {
	var resp V2MetaCopyRangeResponse
	if err := c.doV2Meta(ctx, http.MethodPost, "/v2/meta/copy-range", req, &resp, false); err != nil {
		return nil, err
	}
	return &resp, nil
}

/* Presigned Object Helpers */

// V2MetaFetchPresignedRange fetches [off, off+length) directly from a presigned
// object URL returned by V2MetaReadPlan. It applies only the server-returned
// headers plus Range, never forwards drive9 Bearer credentials or X-Dat9-Actor,
// and reuses the client's pooled HTTP transport.
func (c *Client) V2MetaFetchPresignedRange(ctx context.Context, presignedURL string, headers map[string]string, off, length int64) ([]byte, error) {
	if err := c.checkV2MetaView(http.MethodGet, "/v2/meta/presigned-get"); err != nil {
		return nil, err
	}
	if presignedURL == "" {
		return nil, fmt.Errorf("v2/meta presigned GET: URL is required")
	}
	if off < 0 || length < 0 {
		return nil, fmt.Errorf("v2/meta presigned GET: invalid range %d+%d", off, length)
	}
	if length == 0 {
		return []byte{}, nil
	}
	if off > math.MaxInt64-(length-1) {
		return nil, fmt.Errorf("v2/meta presigned GET: range overflow %d+%d", off, length)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, presignedURL, nil)
	if err != nil {
		return nil, fmt.Errorf("v2/meta presigned GET: create request: %w", redactPresignedTransportError(err))
	}
	for k, v := range headers {
		if isForbiddenPresignedHeader(k) || strings.EqualFold(k, "range") {
			continue
		}
		req.Header.Set(k, v)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))

	resp, err := c.doPresigned(req)
	if err != nil {
		return nil, fmt.Errorf("v2/meta presigned GET: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusPartialContent:
		buf := make([]byte, length)
		if _, err := io.ReadFull(resp.Body, buf); err != nil {
			return nil, fmt.Errorf("v2/meta presigned GET range %d+%d: %w", off, length, err)
		}
		// Drain trailing EOF so the transport can return the connection to the idle pool.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1))
		return buf, nil
	case http.StatusOK:
		if off > 0 {
			if _, err := io.CopyN(io.Discard, resp.Body, off); err != nil {
				return nil, fmt.Errorf("v2/meta presigned GET skip %d: %w", off, err)
			}
		}
		buf := make([]byte, length)
		if _, err := io.ReadFull(resp.Body, buf); err != nil {
			return nil, fmt.Errorf("v2/meta presigned GET read %d+%d: %w", off, length, err)
		}
		return buf, nil
	case http.StatusForbidden:
		body := readPresignedErrorBody(resp)
		return nil, fmt.Errorf("v2/meta presigned GET: HTTP %d: %s (%w)", resp.StatusCode, string(body), errPresignExpired)
	default:
		body := readPresignedErrorBody(resp)
		return nil, fmt.Errorf("v2/meta presigned GET: HTTP %d: %s", resp.StatusCode, string(body))
	}
}

// V2MetaPutPresignedBlock uploads a block payload directly to a presigned PUT
// URL returned by V2MetaAllocWrite or V2MetaAllocWriteRefresh. It applies only
// the server-returned headers, never sends drive9 Bearer auth or X-Dat9-Actor,
// and reuses the client's pooled HTTP transport.
func (c *Client) V2MetaPutPresignedBlock(ctx context.Context, presignedURL string, headers map[string]string, data []byte) error {
	if err := c.checkV2MetaView(http.MethodPut, "/v2/meta/presigned-put"); err != nil {
		return err
	}
	if presignedURL == "" {
		return fmt.Errorf("v2/meta presigned PUT: URL is required")
	}
	putCtx, cancel := context.WithTimeout(ctx, extentBlockPutTimeout)
	defer cancel()

	var bodyReader io.Reader = http.NoBody
	if len(data) > 0 {
		bodyReader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(putCtx, http.MethodPut, presignedURL, bodyReader)
	if err != nil {
		return fmt.Errorf("v2/meta presigned PUT: create request: %w", redactPresignedTransportError(err))
	}
	for k, v := range headers {
		if isForbiddenPresignedHeader(k) || strings.EqualFold(k, "content-length") {
			continue
		}
		req.Header.Set(k, v)
	}
	req.ContentLength = int64(len(data))

	resp, err := c.doPresigned(req)
	if err != nil {
		return fmt.Errorf("v2/meta presigned PUT: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil
	}
	body := readPresignedErrorBody(resp)
	putErr := &presignedPutStatusError{Status: resp.StatusCode, Body: string(body)}
	var resErr error
	if resp.StatusCode == http.StatusForbidden {
		resErr = fmt.Errorf("v2/meta presigned PUT: %w (%w)", putErr, errPresignExpired)
	} else {
		resErr = fmt.Errorf("v2/meta presigned PUT: %w", putErr)
	}
	if retryAfter := retryAfterFromHeaders(resp.Header); retryAfter > 0 {
		return &v2MetaPresignedRetryAfterError{err: resErr, retryAfter: retryAfter}
	}
	return resErr
}

type v2MetaPresignedRetryAfterError struct {
	err        error
	retryAfter time.Duration
}

func (e *v2MetaPresignedRetryAfterError) Error() string {
	return e.err.Error()
}

func (e *v2MetaPresignedRetryAfterError) Unwrap() error {
	return e.err
}

func (e *v2MetaPresignedRetryAfterError) RetryAfter() time.Duration {
	return e.retryAfter
}

/* Transport and Error Decoding Helpers */

const (
	v2MetaMaxTransientRetries = 2
	v2MetaBaseRetryBackoff    = 50 * time.Millisecond
)

func isV2MetaReadEndpoint(method, endpoint string) bool {
	pathOnly, _, _ := strings.Cut(endpoint, "?")
	if method == http.MethodGet {
		return pathOnly == "/v2/meta/capabilities" || pathOnly == "/v2/meta/presigned-get"
	}
	if method != http.MethodPost {
		return false
	}
	switch pathOnly {
	case "/v2/meta/lookup",
		"/v2/meta/getattr",
		"/v2/meta/readdir",
		"/v2/meta/readlink",
		"/v2/meta/read-plan",
		"/v2/meta/batch-read":
		return true
	default:
		return false
	}
}

func (c *Client) checkV2MetaView(method, endpoint string) error {
	if c == nil {
		return nil
	}
	if c.publishedLayer != "" || c.view.LayerID != "" {
		return &V2MetaError{
			StatusCode: http.StatusNotImplemented,
			Code:       V2MetaErrCodeViewNotImplemented,
			Errno:      38,
			Message:    "v2/meta API is not supported on layer-bound client",
		}
	}
	if !isV2MetaReadEndpoint(method, endpoint) && c.view.WriteGuard != nil {
		if err := c.view.WriteGuard(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) doV2Meta(ctx context.Context, method, endpoint string, reqBody, dst any, idempotent bool) error {
	if err := c.checkV2MetaView(method, endpoint); err != nil {
		return err
	}
	var payload []byte
	if reqBody != nil {
		var err error
		payload, err = json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal %s request: %w", endpoint, err)
		}
	}

	maxAttempts := 1
	if idempotent {
		maxAttempts += v2MetaMaxTransientRetries
	}

	targetURL := c.baseURL + endpoint
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var body io.Reader
		if payload != nil {
			body = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
		if err != nil {
			return fmt.Errorf("create %s request: %w", endpoint, err)
		}
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("Accept", "application/json")
		if c.apiKey != "" {
			req.Header.Set("Authorization", "Bearer "+c.apiKey)
		}
		if c.actor != "" {
			req.Header.Set("X-Dat9-Actor", c.actor)
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if attempt+1 < maxAttempts && isV2MetaRetryableTransportError(ctx, err) {
				if sleepErr := sleepWithContext(ctx, v2MetaRetryBackoff(attempt, 0)); sleepErr != nil {
					return fmt.Errorf("%s %s: %w", method, endpoint, sleepErr)
				}
				continue
			}
			return fmt.Errorf("%s %s: %w", method, endpoint, err)
		}

		if resp.StatusCode == http.StatusServiceUnavailable && attempt+1 < maxAttempts {
			delay := v2MetaRetryBackoff(attempt, retryAfterFromHeaders(resp.Header))
			if delay <= admissionRetryMaxDelay && !retryWouldOutlastDeadline(ctx, delay) {
				_ = resp.Body.Close()
				if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
					return fmt.Errorf("%s %s: %w", method, endpoint, sleepErr)
				}
				continue
			}
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			metaErr := readV2MetaError(resp)
			_ = resp.Body.Close()
			return metaErr
		}

		if dst == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			return nil
		}

		publishedFSID := append([]string(nil), resp.Header.Values(V2MetaPublishedFSIDHeader)...)
		var decErr error
		if batch, ok := dst.(*publishedBatchWire); ok {
			decErr = decodePublishedReply(resp, batch, batch.driveID, batch.demand)
		} else if page, ok := reqBody.(V2MetaReadDirRequest); ok && page.View.Kind == V2MetaViewPublished {
			decErr = decodePublishedReply(resp, dst, page.View.DriveID, false)
		} else {
			decErr = json.NewDecoder(resp.Body).Decode(dst)
		}
		_ = resp.Body.Close()
		if decErr != nil {
			return &V2MetaProtocolError{Endpoint: endpoint, Err: decErr}
		}
		if setter, ok := dst.(interface{ setPublishedFSID([]string) }); ok {
			setter.setPublishedFSID(publishedFSID)
		}
		return nil
	}
	return fmt.Errorf("%s %s: retry budget exhausted", method, endpoint)
}

func readV2MetaError(resp *http.Response) *V2MetaError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	metaErr := &V2MetaError{
		StatusCode:    resp.StatusCode,
		RetryAfter:    retryAfterFromHeaders(resp.Header),
		RateLimit:     rateLimitInfoFromHeaders(resp.Header),
		PublishedFSID: append([]string(nil), resp.Header.Values(V2MetaPublishedFSIDHeader)...),
	}
	var env V2MetaErrorResponse
	if json.Unmarshal(body, &env) == nil && (env.Code != "" || env.Message != "" || env.Errno != 0) {
		metaErr.Code = env.Code
		metaErr.Errno = env.Errno
		metaErr.Message = env.Message
		metaErr.Remedy = env.Remedy
		return metaErr
	}
	var legacy struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	if json.Unmarshal(body, &legacy) == nil && (legacy.Error != "" || legacy.Code != "") {
		metaErr.Code = legacy.Code
		metaErr.Message = legacy.Error
		return metaErr
	}
	trimmed := strings.TrimSpace(string(body))
	if trimmed != "" {
		metaErr.Message = trimmed
	} else {
		metaErr.Message = http.StatusText(resp.StatusCode)
	}
	return metaErr
}

func isV2MetaRetryableTransportError(ctx context.Context, err error) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "stream error:") ||
		strings.Contains(msg, "GOAWAY") ||
		strings.Contains(msg, "ENHANCE_YOUR_CALM") ||
		strings.Contains(msg, "INTERNAL_ERROR")
}

func v2MetaRetryBackoff(attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		return retryAfter
	}
	return v2MetaBaseRetryBackoff << attempt
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
