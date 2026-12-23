// Package writeback provides an inode-keyed writeback buffer, configurable
// durability policies (write-sync, close-sync, writeback strict/interactive),
// local staging durability, and exclusive-mode async metadata batching.
package writeback

import (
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
	defaultUploadConcurrency     = 8
	defaultMaxBatchCreates       = 64
	defaultMaxSegmentBytes       = 4 * 1024 * 1024
	defaultFlushInterval         = 100 * time.Millisecond
	defaultCommitQueueMaxPending = 1024
	defaultMaxDirtyBytes         = 64 * 1024 * 1024
)

// Config configures WritebackFS durability, concurrency, batching, and memory bounds.
type Config struct {
	Policy                Policy
	SyncMode              SyncMode
	Exclusive             bool
	UploadConcurrency     int
	MaxBatchCreates       int
	MaxSegmentBytes       int
	FlushInterval         time.Duration
	CommitQueueMaxPending int
	MaxDirtyBytes         int64
	CacheDir              string
	Budget                *membudget.Budget
	Perf                  *perf.Counters
	Logger                *zap.Logger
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
		out.MaxSegmentBytes = defaultMaxSegmentBytes
	}
	if out.FlushInterval <= 0 {
		out.FlushInterval = defaultFlushInterval
	}
	if out.CommitQueueMaxPending <= 0 {
		out.CommitQueueMaxPending = defaultCommitQueueMaxPending
	}
	if out.MaxDirtyBytes <= 0 {
		out.MaxDirtyBytes = defaultMaxDirtyBytes
	}
	if out.Logger == nil {
		out.Logger = zap.NewNop()
	}
	return out
}

func (c Config) deferCreates() bool {
	return c.Exclusive && c.Policy != PolicyWriteSync
}

func (c Config) asyncWorkers() bool {
	return c.Policy == PolicyWriteBack || c.deferCreates()
}
