// Package adapter provides an ultra-thin go-fuse RawFileSystem facade over
// an inofs.Filesystem with asynchronous kernel cache invalidation, perf
// counter hooks, and clean lifecycle management.
package adapter

import (
	"os"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

const (
	defaultFSName       = "drive9"
	defaultSharedTTL    = time.Second
	defaultExclusiveTTL = 60 * time.Second
	defaultDirPageSize  = 1024
)

// Config configures the FUSE protocol adapter TTLs, ownership defaults,
// read-only mode, permission enforcement, event subscription, and observability hooks.
type Config struct {
	FSName             string
	ReadOnly           bool
	Exclusive          bool
	DefaultPermissions bool
	EnableDirectIOMmap bool
	AttrTTL            time.Duration
	EntryTTL           time.Duration
	NegEntryTTL        time.Duration
	DirPageSize        int
	KeepCache          *bool
	DefaultUID         *uint32
	DefaultGID         *uint32
	Events             inofs.EventSource
	Perf               *perf.Counters
	Logger             *zap.Logger
	OnEntryLookup      func(parent, child uint64, name string)
	OnForget           func(ino, nlookup uint64)
}

func (c Config) withDefaults() Config {
	out := c
	if out.FSName == "" {
		out.FSName = defaultFSName
	}
	baseTTL := defaultSharedTTL
	if out.Exclusive {
		baseTTL = defaultExclusiveTTL
	}
	if out.AttrTTL == 0 {
		out.AttrTTL = baseTTL
	}
	if out.EntryTTL == 0 {
		out.EntryTTL = baseTTL
	}
	if out.NegEntryTTL == 0 {
		out.NegEntryTTL = baseTTL
	}
	if out.DirPageSize <= 0 {
		out.DirPageSize = defaultDirPageSize
	}
	if out.KeepCache == nil {
		keep := true
		out.KeepCache = &keep
	}
	if out.DefaultUID == nil {
		uid := uint32(os.Geteuid())
		out.DefaultUID = &uid
	}
	if out.DefaultGID == nil {
		gid := uint32(os.Getegid())
		out.DefaultGID = &gid
	}
	if out.Logger == nil {
		out.Logger = zap.NewNop()
	}
	return out
}
