// Package remote implements an inode-addressed inofs.Filesystem backed purely
// by the drive9 /v2/meta/* HTTP API, presigned object I/O, and inode-enriched
// SSE cache invalidation without any client-side path reconstruction.
package remote

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

const (
	defaultInlineThreshold      int64 = 64 << 10
	defaultMaxInlineBytes       int64 = 4 << 20
	defaultMaxBlockSize         int64 = 4 << 20
	defaultChunkWindowSize      int64 = 64 << 20
	defaultMaxReadPlanBlocks          = 512
	defaultMaxBatchReadItems          = 128
	defaultMaxBatchReadBytes          = 4 << 20
	defaultMaxBatchCreateItems        = 64
	defaultMaxBatchCreateBytes  int64 = 4 << 20
	defaultReadDirPageLimit           = 500
	defaultReadConcurrency            = 16
	defaultUploadConcurrency          = 8
	defaultMaxNodes                   = 262_144
	defaultReadPlanCacheEntries       = 4096
	defaultBlockCacheMaxBytes   int64 = 512 << 20
	defaultBlockCacheFreeRatio        = 0.10
	defaultBlockCacheMaxOpenFDs       = 128
)

// Config configures the /v2/meta/* remote filesystem backend.
type Config struct {
	Client               *client.Client
	RemoteRoot           string
	View                 client.V2MetaView
	Capabilities         *client.V2MetaCapabilitiesResponse
	Exclusive            bool
	ReadOnly             bool
	Actor                string
	DefaultUID           *uint32
	DefaultGID           *uint32
	DefaultLayout        string
	ReadConcurrency      int
	UploadConcurrency    int
	MaxNodes             int
	ReadPlanCacheEntries int
	BlockCacheDir        string
	BlockCacheDirs       []string
	BlockCacheMaxBytes   int64
	BlockCacheFreeRatio  float64
	BlockCacheMaxOpenFDs int
	BlockCacheVerifyCRC  bool
	OnRemoteOp           func(name string, err error, dur time.Duration, bytes uint64)
	// OnReadOnly is called synchronously when a Main mutation receives a server
	// READ_ONLY error (including from a background writeback flush).
	OnReadOnly func()
	// OnPublishedRoot receives the verified root and start time of its getattr probe.
	OnPublishedRoot func(inofs.Attr, time.Time)
	// OnPublishedRevision propagates batch and read-plan refreshes before returning.
	OnPublishedRevision func(inofs.Attr)
	// WithPublishedPage holds the existing metadata lock across local admission.
	WithPublishedPage func(parent uint64, apply func(inofs.PublishedNameCheck) error) error
	Logger            *zap.Logger
}

func (c Config) withDefaults() Config {
	out := c
	out.RemoteRoot = normalizeRemoteRoot(out.RemoteRoot)
	if out.View.Kind == "" {
		out.View = client.V2MetaView{Kind: client.V2MetaViewMain}
	}
	if out.DefaultUID == nil {
		uid := uint32(os.Geteuid())
		out.DefaultUID = &uid
	}
	if out.DefaultGID == nil {
		gid := uint32(os.Getegid())
		out.DefaultGID = &gid
	}
	if out.DefaultLayout == "" {
		out.DefaultLayout = "single"
	}
	if out.ReadConcurrency <= 0 {
		out.ReadConcurrency = defaultReadConcurrency
	}
	if out.UploadConcurrency <= 0 {
		out.UploadConcurrency = defaultUploadConcurrency
	}
	if out.MaxNodes <= 0 {
		out.MaxNodes = defaultMaxNodes
	}
	if out.ReadPlanCacheEntries == 0 {
		out.ReadPlanCacheEntries = defaultReadPlanCacheEntries
	}
	out.BlockCacheDir = strings.TrimSpace(out.BlockCacheDir)
	out.BlockCacheDirs = normalizeBlockCacheDirs(out.BlockCacheDir, out.BlockCacheDirs)
	if len(out.BlockCacheDirs) > 0 && out.BlockCacheMaxBytes == 0 {
		out.BlockCacheMaxBytes = defaultBlockCacheMaxBytes
	}
	if out.BlockCacheFreeRatio == 0 {
		out.BlockCacheFreeRatio = defaultBlockCacheFreeRatio
	}
	if out.BlockCacheMaxOpenFDs == 0 {
		out.BlockCacheMaxOpenFDs = defaultBlockCacheMaxOpenFDs
	}
	if out.Logger == nil {
		out.Logger = zap.NewNop()
	}
	return out
}

func normalizeBlockCacheDirs(single string, multi []string) []string {
	raw := multi
	if len(raw) == 0 && strings.TrimSpace(single) != "" {
		raw = filepath.SplitList(single)
	}
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		cleaned := filepath.Clean(trimmed)
		if _, dup := seen[cleaned]; dup {
			continue
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeRemoteRoot(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "/" {
		return "/"
	}
	trimmed = "/" + strings.Trim(trimmed, "/")
	if trimmed == "/" {
		return "/"
	}
	return trimmed
}

func defaultCapabilities() client.V2MetaCapabilities {
	return client.V2MetaCapabilities{
		InlineThreshold:     defaultInlineThreshold,
		MaxInlineBytes:      defaultMaxInlineBytes,
		MaxBlockSize:        defaultMaxBlockSize,
		ChunkWindowSize:     defaultChunkWindowSize,
		MaxReadPlanBlocks:   defaultMaxReadPlanBlocks,
		MaxBatchReadItems:   defaultMaxBatchReadItems,
		MaxBatchReadBytes:   defaultMaxBatchReadBytes,
		MaxBatchCreateItems: defaultMaxBatchCreateItems,
		MaxBatchCreateBytes: defaultMaxBatchCreateBytes,
		LookupRelPath:       true,
		Symlink:             true,
	}
}

func mergeCapabilities(raw client.V2MetaCapabilities) client.V2MetaCapabilities {
	caps := defaultCapabilities()
	if raw.InlineThreshold > 0 {
		caps.InlineThreshold = raw.InlineThreshold
	}
	if raw.MaxInlineBytes > 0 {
		caps.MaxInlineBytes = raw.MaxInlineBytes
	}
	if raw.MaxBlockSize > 0 {
		caps.MaxBlockSize = raw.MaxBlockSize
	}
	if raw.ChunkWindowSize > 0 {
		caps.ChunkWindowSize = raw.ChunkWindowSize
	}
	if raw.MaxPresignTTLSeconds > 0 {
		caps.MaxPresignTTLSeconds = raw.MaxPresignTTLSeconds
	}
	if raw.MaxReadPlanBlocks > 0 {
		caps.MaxReadPlanBlocks = raw.MaxReadPlanBlocks
	}
	if raw.MaxCommitWrites > 0 {
		caps.MaxCommitWrites = raw.MaxCommitWrites
	}
	if raw.MaxBatchReadItems > 0 {
		caps.MaxBatchReadItems = raw.MaxBatchReadItems
	}
	if raw.MaxBatchReadBytes > 0 {
		caps.MaxBatchReadBytes = raw.MaxBatchReadBytes
	}
	if raw.MaxBatchCreateItems > 0 {
		caps.MaxBatchCreateItems = raw.MaxBatchCreateItems
	}
	if raw.MaxBatchCreateBytes > 0 {
		caps.MaxBatchCreateBytes = raw.MaxBatchCreateBytes
	}
	caps.LookupRelPath = raw.LookupRelPath
	caps.Symlink = raw.Symlink
	caps.AppendLog = raw.AppendLog
	caps.Xattr = raw.Xattr
	caps.Flock = raw.Flock
	caps.CopyRange = raw.CopyRange
	caps.CommitWriteMtime = raw.CommitWriteMtime
	return caps
}
