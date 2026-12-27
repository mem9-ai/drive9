// Package published implements the inode-protocol composite router that maps
// one Published FS branch beneath a Main filesystem namespace.
package published

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
	inofscache "github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	inofsremote "github.com/mem9-ai/drive9/pkg/inofs/extensions/remote"
	"github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
)

const defaultMaxTrackedInodes = 262_144

// Config configures the composite Published router.
type Config struct {
	Main               inofs.Filesystem
	Client             *client.Client
	Scope              string
	RemoteRoot         string
	CacheBase          string
	Cache              inofscache.Config
	Budget             *membudget.Budget
	MainEvents         inofs.EventSource
	DefaultPermissions bool
	DefaultUID         *uint32
	DefaultGID         *uint32
	ReadOnly           *ReadOnlyState
	MaxTrackedInodes   int
	MaxDentryNodes     int
	MaxDentryEdges     int
	WritebackSnapshot  func() writeback.PendingSnapshot
	HasPendingWrite    func(uint64) bool
	Logger             *zap.Logger

	// newBranch is a test seam for injecting a fake Published branch.
	newBranch func(TargetSpec) (inofs.Filesystem, error)
}

// TargetSpec describes one immutable Published target generation.
type TargetSpec struct {
	FSID       string
	Generation uint64
	Scope      string
	CacheBase  string
	CacheDir   string
	Budget     *membudget.Budget
	DefaultUID *uint32
	DefaultGID *uint32
	Client     *client.Client
	Cache      inofscache.Config
	Logger     *zap.Logger
}

func (c Config) withDefaults() Config {
	out := c
	if out.ReadOnly == nil {
		out.ReadOnly = NewReadOnlyState(false)
	}
	if out.MaxTrackedInodes <= 0 {
		out.MaxTrackedInodes = defaultMaxTrackedInodes
	}
	if out.MaxDentryNodes <= 0 {
		out.MaxDentryNodes = 65_536
	}
	if out.MaxDentryEdges <= 0 {
		out.MaxDentryEdges = 131_072
	}
	out.RemoteRoot = normalizePublishedRemoteRoot(out.RemoteRoot)
	if out.MainEvents == nil && out.Main != nil {
		out.MainEvents, _ = inofs.As[inofs.EventSource](out.Main)
	}
	if out.Logger == nil {
		out.Logger = zap.NewNop()
	}
	return out
}

func normalizePublishedRemoteRoot(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "/" {
		return "/"
	}
	raw = "/" + strings.Trim(raw, "/")
	if raw == "/" {
		return "/"
	}
	return raw
}

func (c Config) buildBranch(spec TargetSpec) (inofs.Filesystem, error) {
	if c.newBranch != nil {
		return c.newBranch(spec)
	}
	if spec.Client == nil {
		return nil, errors.New("published: target requires a client")
	}
	// Start runs only after this target's cache has been constructed.
	var branch *inofscache.FS
	remoteFS, err := inofsremote.New(inofsremote.Config{
		Client:     spec.Client,
		RemoteRoot: "/",
		View:       client.V2MetaView{Kind: client.V2MetaViewPublished, DriveID: spec.FSID},
		Exclusive:  true,
		ReadOnly:   true,
		DefaultUID: spec.DefaultUID,
		DefaultGID: spec.DefaultGID,
		Logger:     spec.Logger,
		OnPublishedRoot: func(root inofs.Attr, start time.Time) {
			branch.SeedPublishedRoot(root, start)
		},
	})
	if err != nil {
		return nil, err
	}
	cacheCfg := spec.Cache
	cacheCfg.Exclusive = true
	cacheCfg.Events = nil
	cacheCfg.Budget = spec.Budget
	cacheCfg.Logger = spec.Logger
	cacheCfg.DiskCacheDir = spec.CacheDir
	branch = inofscache.New(remoteFS, cacheCfg)
	return branch, nil
}

func newTargetCacheDir(base, scope, fsid string, generation uint64) (string, error) {
	parent := filepath.Join(base, "published")
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return "", err
	}
	// Generations restart at remount. Only remove directories created by this target.
	sum := sha256.Sum256([]byte(scope + "\x00" + fsid + "\x00" + strconv.FormatUint(generation, 10)))
	return os.MkdirTemp(parent, hex.EncodeToString(sum[:16])+"-")
}
