// Package cache provides an inode-keyed metadata, directory, and block data
// cache with generation fencing, memory-budget integration, optional L2 disk
// caching, sequential read-ahead, and ReadDir small-file prefetching.
package cache

import (
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

const (
	defaultSharedAttrTTL    = 5 * time.Second
	defaultSharedEntryTTL   = 5 * time.Second
	defaultSharedNegTTL     = 2 * time.Second
	defaultExclusiveTTL     = 60 * time.Second
	defaultMaxAttrEntries   = 65_536
	defaultMaxEntryEntries  = 65_536
	defaultMaxDirEntries    = 4_096
	defaultMaxDirChildren   = 16_384
	defaultMaxDataBytes     = 64 * 1024 * 1024
	defaultBlockSize        = 256 * 1024
	minBlockSize            = 4 * 1024
	defaultDiskCacheMax     = 512 * 1024 * 1024
	defaultPrefetchMaxFiles = 64
	defaultPrefetchFileMax  = 64 * 1024
	defaultPrefetchTotalMax = 1024 * 1024
	defaultReadaheadBlocks  = 4
)

// Config tunes metadata TTLs, data block sizing, prefetching, and integration
// hooks for CacheFS. Zero values select sensible defaults; negative TTLs or
// sizes disable the corresponding tier.
type Config struct {
	AttrTTL              time.Duration
	EntryTTL             time.Duration
	NegativeTTL          time.Duration
	DataTTL              time.Duration
	MaxAttrEntries       int
	MaxEntryEntries      int
	MaxDirEntries        int
	MaxDataBytes         int64
	BlockSize            int
	DiskCacheDir         string
	DiskCacheMaxBytes    int64
	PrefetchOnReadDir    *bool
	PrefetchMaxFiles     int
	PrefetchMaxFileBytes int64
	PrefetchMaxBytes     int64
	ReadaheadBlocks      int
	Exclusive            bool
	Events               inofs.EventSource
	Budget               *membudget.Budget
	Perf                 *perf.Counters
	Logger               *zap.Logger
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
	if out.DiskCacheMaxBytes == 0 {
		out.DiskCacheMaxBytes = defaultDiskCacheMax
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
	if out.ReadaheadBlocks == 0 {
		out.ReadaheadBlocks = defaultReadaheadBlocks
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
