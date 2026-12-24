// Package writeback provides an inode-keyed writeback buffer, configurable
// durability policies (write-sync, close-sync, writeback strict/interactive),
// spill-to-disk buffering, crash-recovery WAL staging, and exclusive-mode
// async metadata batching.
package writeback

import (
	"os"
	"path/filepath"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
)

/* Durability Policies and Configuration */

// Policy selects when dirty file writes are flushed to the inner filesystem.
type Policy string

const (
	// PolicyWriteSync flushes every WriteAt synchronously to the inner filesystem.
	PolicyWriteSync Policy = "write-sync"
	// PolicyCloseSync buffers writes per inode and flushes synchronously on Flush/Fsync.
	PolicyCloseSync Policy = "close-sync"
	// PolicyWriteBack buffers writes and flushes asynchronously via a bounded worker pool.
	PolicyWriteBack Policy = "writeback"
)

// SyncMode selects Fsync durability behavior when PolicyWriteBack is active.
type SyncMode string

const (
	// SyncStrict blocks Fsync until dirty data and metadata are flushed to Inner.
	SyncStrict SyncMode = "strict"
	// SyncInteractive persists dirty data to local staging (CacheDir) on Fsync and
	// flushes to Inner asynchronously.
	SyncInteractive SyncMode = "interactive"
)

const (
	defaultUploadConcurrency      = 16
	defaultMaxBatchCreates        = 64
	defaultMaxSegmentBytes        = 64 * 1024 * 1024
	minBudgetFlushBatchBytes      = 4 * 1024 * 1024
	defaultFlushInterval          = 100 * time.Millisecond
	defaultCommitQueueMaxPending  = 4096
	defaultMaxDirtyBytes          = 64 * 1024 * 1024
	defaultWriteCacheSizeMB       = 1024
	defaultWriteCacheFreeRatio    = 0.10
	defaultSpillThresholdBytes    = 4 * 1024 * 1024
	defaultStreamingChunkBytes    = 4 * 1024 * 1024
	defaultStreamingMinBatchBytes = 16 * 1024 * 1024
	defaultStreamingMaxBatchCap   = 64 * 1024 * 1024
)

// Config configures FS durability, concurrency, batching, spill-to-disk,
// debounce, and memory bounds.
type Config struct {
	Policy                Policy
	SyncMode              SyncMode
	Exclusive             bool
	UploadConcurrency     int
	MaxBatchCreates       int
	MaxSegmentBytes       int
	FlushInterval         time.Duration
	FlushDebounce         time.Duration
	// LazyStaging defers per-file WAL fsync and directory fsync on foreground
	// Flush (close) in PolicyWriteBack: the complete CRC32-framed WAL is still
	// written and atomically renamed into staging so it survives process crashes
	// (kill -9), while SyncWindow bounds power-loss durability in the background.
	// Explicit Fsync(SyncInteractive) still fsyncs synchronously.
	LazyStaging bool
	// SyncWindow sets the periodic interval for background WAL fsyncing when
	// LazyStaging is enabled. Zero or negative disables the periodic syncer.
	SyncWindow time.Duration
	// RemoteCommitWaitTimeout bounds how long foreground operations wait for an
	// in-flight remote flush or materialization before returning inofs.ErrAgain.
	// Zero (default) or negative waits until completion or ctx cancellation.
	RemoteCommitWaitTimeout time.Duration
	CommitQueueMaxPending   int
	MaxDirtyBytes           int64
	CacheDir                string
	WriteCacheDir           string
	WriteCacheSizeMB        int64
	WriteCacheFreeRatio     float64
	SpillThresholdBytes     int64
	StreamingChunkBytes     int64
	StreamingMaxBatchBytes  int64
	Budget                  *membudget.Budget
	Perf                    *perf.Counters
	Logger                  *zap.Logger
}

func (c Config) withDefaults() Config {
	out := c
	if out.Policy == "" {
		out.Policy = PolicyCloseSync
	}
	if out.SyncMode == "" {
		out.SyncMode = SyncStrict
	}
	if out.UploadConcurrency <= 0 {
		out.UploadConcurrency = defaultUploadConcurrency
	}
	if out.MaxBatchCreates <= 0 {
		out.MaxBatchCreates = defaultMaxBatchCreates
	}
	if out.MaxSegmentBytes <= 0 {
		limit := defaultMaxSegmentBytes
		if out.Budget != nil {
			if budgetLim := out.Budget.Limit(); budgetLim > 0 {
				half := (budgetLim / 2 / minBudgetFlushBatchBytes) * minBudgetFlushBatchBytes
				if half < minBudgetFlushBatchBytes {
					half = minBudgetFlushBatchBytes
				}
				if half < int64(limit) {
					limit = int(half)
				}
			}
		}
		out.MaxSegmentBytes = limit
	}
	if out.FlushInterval <= 0 {
		out.FlushInterval = defaultFlushInterval
	}
	if out.FlushDebounce < 0 {
		out.FlushDebounce = 0
	}
	if out.SyncWindow < 0 {
		out.SyncWindow = 0
	}
	if out.CommitQueueMaxPending <= 0 {
		out.CommitQueueMaxPending = defaultCommitQueueMaxPending
	}
	if out.MaxDirtyBytes <= 0 {
		out.MaxDirtyBytes = defaultMaxDirtyBytes
	}
	if out.WriteCacheDir == "" && out.CacheDir != "" {
		out.WriteCacheDir = filepath.Join(out.CacheDir, "writecache")
	}
	if out.WriteCacheSizeMB == 0 {
		out.WriteCacheSizeMB = defaultWriteCacheSizeMB
	}
	if out.WriteCacheFreeRatio == 0 {
		out.WriteCacheFreeRatio = defaultWriteCacheFreeRatio
	}
	if out.SpillThresholdBytes == 0 {
		out.SpillThresholdBytes = defaultSpillThresholdBytes
		if maxBytes := out.writeCacheMaxBytes(); maxBytes > 0 && maxBytes/4 < out.SpillThresholdBytes {
			out.SpillThresholdBytes = max(int64(4096), maxBytes/4)
		}
	}
	if out.StreamingChunkBytes == 0 {
		out.StreamingChunkBytes = defaultStreamingChunkBytes
	}
	if out.StreamingMaxBatchBytes <= 0 {
		if out.StreamingChunkBytes > 0 {
			target := int64(defaultStreamingMaxBatchCap)
			if out.StreamingChunkBytes < defaultStreamingMaxBatchCap &&
				int64(out.UploadConcurrency) <= defaultStreamingMaxBatchCap/out.StreamingChunkBytes {
				target = int64(out.UploadConcurrency) * out.StreamingChunkBytes
			}
			if target < defaultStreamingMinBatchBytes {
				target = defaultStreamingMinBatchBytes
			}
			if target > defaultStreamingMaxBatchCap {
				target = defaultStreamingMaxBatchCap
			}
			out.StreamingMaxBatchBytes = target
		} else {
			out.StreamingMaxBatchBytes = defaultStreamingMinBatchBytes
		}
	}
	if out.StreamingChunkBytes > 0 && out.StreamingMaxBatchBytes < out.StreamingChunkBytes {
		out.StreamingMaxBatchBytes = out.StreamingChunkBytes
	}
	if out.Logger == nil {
		out.Logger = zap.NewNop()
	}
	return out
}

func (c Config) canDeferCreate(flags uint32) bool {
	if c.Policy == PolicyWriteSync {
		return false
	}
	if hasSyncOpenFlag(flags) {
		return false
	}
	if c.Exclusive {
		return true
	}
	if c.Policy == PolicyWriteBack {
		return flags&uint32(os.O_EXCL) == 0
	}
	return false
}

func (c Config) asyncWorkers() bool {
	return c.Policy == PolicyWriteBack || (c.Exclusive && c.Policy != PolicyWriteSync)
}

func (c Config) streamingEnabled() bool {
	return c.StreamingChunkBytes > 0 && (c.Policy == PolicyWriteBack || c.Policy == PolicyCloseSync)
}

func (c Config) streamConcurrency() int {
	return max(1, c.UploadConcurrency)
}

func (c Config) stageDir() string {
	if c.CacheDir == "" {
		return ""
	}
	return filepath.Join(c.CacheDir, "staging")
}

func (c Config) writeCacheMaxBytes() int64 {
	if c.WriteCacheSizeMB < 0 {
		return 0
	}
	return c.WriteCacheSizeMB * 1024 * 1024
}

func (c Config) effectiveFreeRatio() float64 {
	if c.WriteCacheFreeRatio < 0 {
		return 0
	}
	return c.WriteCacheFreeRatio
}

func (c Config) commitWaitTimeout() time.Duration {
	if c.RemoteCommitWaitTimeout <= 0 {
		return 0
	}
	return c.RemoteCommitWaitTimeout
}
