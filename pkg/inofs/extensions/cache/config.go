// Package cache provides an inode-keyed metadata, directory, and block data
// cache with generation fencing, memory-budget integration, optional L2 disk
// caching, sequential read-ahead, and ReadDir small-file prefetching.
package cache

import (
	"context"
	"math"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

// PerfRecorder observes cache hit/miss events (satisfied by *perf.Counters).
type PerfRecorder interface {
	RecordCacheHit(kind string, hit bool)
}

const (
	defaultSharedAttrTTL           = 5 * time.Second
	defaultSharedEntryTTL          = 5 * time.Second
	defaultSharedNegTTL            = 2 * time.Second
	defaultSharedDirTTL            = 10 * time.Second
	defaultSharedDataTTL           = 30 * time.Second
	defaultExclusiveTTL            = 60 * time.Second
	defaultMaxAttrEntries          = 65_536
	defaultMaxEntryEntries         = 65_536
	defaultMaxDirEntries           = 4_096
	defaultMaxDirChildren          = 16_384
	defaultMaxDataBytes            = 64 * 1024 * 1024
	defaultBlockSize               = 256 * 1024
	minBlockSize                   = 4 * 1024
	defaultDiskCacheMax            = 512 * 1024 * 1024
	defaultDiskCacheFreeRatio      = 0.10
	defaultParallelReadConcurrency = 4
	defaultPrefetchMaxFiles        = 64
	defaultPrefetchFileMax         = 64 * 1024
	defaultPrefetchTotalMax        = 1024 * 1024
	defaultReadaheadMaxBytes       = 16 * 1024 * 1024
)

// Config tunes metadata TTLs, data block sizing, prefetching, and integration
// hooks for FS. Zero values select sensible defaults. Negative metadata
// TTLs or sizes disable the corresponding tier; a negative DataTTL disables
// time-based expiry for cached data blocks (leaving revision, event, local
// mutation, and LRU/budget invalidation active).
//
// DirTTL controls how long complete directory snapshots stay valid (independent
// of NegativeTTL): 0 defaults to 60s in exclusive mode or 10s in shared mode
// (inheriting an explicitly short EntryTTL below that default); < 0 disables
// directory listing caching.
//
// DiskCacheFreeRatio sets the minimum host filesystem free-space ratio
// required before writing new L2 disk cache blocks (0 -> default 0.10;
// < 0 -> disabled).
//
// ParallelReadConcurrency bounds concurrent backend fetches for multi-block
// ReadAt calls and background sequential readahead (0 -> default 4; < 0 -> 1
// sequential).
//
// ReadaheadBlocks and ReadaheadMaxBytes control adaptive sequential readahead:
// when both are 0, ReadaheadMaxBytes defaults to 16 MiB (capped to half of
// MaxDataBytes for small caches); setting ReadaheadBlocks > 0 caps the window
// in blocks; setting either < 0 disables readahead.
//
// MaxFileSize limits L1 admission by file size: 0 (default) block-caches all
// file sizes with scan-resistant per-inode L1 self-eviction; > 0 skips L1
// admission and ReadDir prefetch for files larger than MaxFileSize while still
// serving them via parallel block fetch and optional L2 disk cache.
type Config struct {
	AttrTTL                  time.Duration
	EntryTTL                 time.Duration
	NegativeTTL              time.Duration
	DirTTL                   time.Duration
	DataTTL                  time.Duration
	MaxAttrEntries           int
	MaxEntryEntries          int
	MaxDirEntries            int
	MaxDataBytes             int64
	MaxFileSize              int64
	BlockSize                int
	ParallelReadConcurrency  int
	DiskCacheDir             string
	DiskCacheMaxBytes        int64
	DiskCacheFreeRatio       float64
	PrefetchOnReadDir        *bool
	PrefetchMaxFiles         int
	PrefetchMaxFileBytes     int64
	PrefetchMaxBytes         int64
	DisableLookupDirPrefetch bool
	ReadaheadBlocks          int
	ReadaheadMaxBytes        int64
	Exclusive                bool
	Events                   inofs.EventSource
	PublishedSnapshot        func(uint64) (string, inofs.Attr, bool)
	PublishedBatchRead       func(context.Context, []inofs.PublishedRead, bool, func([]inofs.PublishedResult)) error
	DemandSlots              chan struct{}
	PreparePublishedPage     func(context.Context, uint64, string, int) (inofs.DirPage, inofs.PublishedPageAction, error)
	Budget                   *membudget.Budget
	Perf                     PerfRecorder
	Logger                   *zap.Logger
}

func (c Config) withDefaults() Config {
	out := c
	if out.Exclusive {
		if out.AttrTTL == 0 {
			out.AttrTTL = defaultExclusiveTTL
		}
		if out.EntryTTL == 0 {
			out.EntryTTL = defaultExclusiveTTL
		}
		if out.NegativeTTL == 0 {
			out.NegativeTTL = defaultExclusiveTTL
		}
		if out.DirTTL == 0 {
			if c.EntryTTL > 0 && c.EntryTTL < defaultExclusiveTTL {
				out.DirTTL = c.EntryTTL
			} else {
				out.DirTTL = defaultExclusiveTTL
			}
		}
		if out.DataTTL == 0 {
			out.DataTTL = defaultExclusiveTTL
		}
	} else {
		if out.AttrTTL == 0 {
			out.AttrTTL = defaultSharedAttrTTL
		}
		if out.EntryTTL == 0 {
			out.EntryTTL = defaultSharedEntryTTL
		}
		if out.NegativeTTL == 0 {
			out.NegativeTTL = defaultSharedNegTTL
		}
		if out.DirTTL == 0 {
			if c.EntryTTL > 0 && c.EntryTTL < defaultSharedDirTTL {
				out.DirTTL = c.EntryTTL
			} else {
				out.DirTTL = defaultSharedDirTTL
			}
		}
		if out.DataTTL == 0 {
			out.DataTTL = defaultSharedDataTTL
		}
	}
	if out.MaxAttrEntries == 0 {
		out.MaxAttrEntries = defaultMaxAttrEntries
	}
	if out.MaxEntryEntries == 0 {
		out.MaxEntryEntries = defaultMaxEntryEntries
	}
	if out.MaxDirEntries == 0 {
		out.MaxDirEntries = defaultMaxDirEntries
	}
	if out.MaxDataBytes == 0 {
		out.MaxDataBytes = defaultMaxDataBytes
	}
	if out.BlockSize <= 0 {
		out.BlockSize = defaultBlockSize
	} else if out.BlockSize < minBlockSize {
		out.BlockSize = minBlockSize
	}
	if out.ParallelReadConcurrency == 0 {
		out.ParallelReadConcurrency = defaultParallelReadConcurrency
	} else if out.ParallelReadConcurrency < 0 {
		out.ParallelReadConcurrency = 1
	}
	if out.DiskCacheMaxBytes == 0 {
		out.DiskCacheMaxBytes = defaultDiskCacheMax
	}
	if out.DiskCacheFreeRatio == 0 || math.IsNaN(out.DiskCacheFreeRatio) {
		out.DiskCacheFreeRatio = defaultDiskCacheFreeRatio
	}
	if out.PrefetchOnReadDir == nil {
		enabled := true
		out.PrefetchOnReadDir = &enabled
	}
	if out.PrefetchMaxFiles == 0 {
		out.PrefetchMaxFiles = defaultPrefetchMaxFiles
	}
	if out.PrefetchMaxFileBytes == 0 {
		out.PrefetchMaxFileBytes = defaultPrefetchFileMax
	}
	if out.PrefetchMaxBytes == 0 {
		out.PrefetchMaxBytes = defaultPrefetchTotalMax
	}
	if out.ReadaheadBlocks == 0 && out.ReadaheadMaxBytes == 0 {
		out.ReadaheadMaxBytes = defaultReadaheadMaxBytes
		if out.MaxDataBytes > 0 && out.MaxDataBytes/2 < out.ReadaheadMaxBytes {
			out.ReadaheadMaxBytes = max(int64(out.BlockSize), out.MaxDataBytes/2)
		}
	}
	if out.Logger == nil {
		out.Logger = zap.NewNop()
	}
	return out
}

// isLockFileName identifies lock/pid sentinel names that shared mounts should
// not negative-cache across concurrent writers.
func isLockFileName(name string) bool {
	lower := strings.ToLower(name)
	return strings.HasSuffix(lower, ".lock") ||
		strings.HasSuffix(lower, ".lck") ||
		strings.HasSuffix(lower, ".pid") ||
		strings.HasPrefix(lower, ".#") ||
		lower == "lock"
}
