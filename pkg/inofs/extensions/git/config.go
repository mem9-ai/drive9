// Package git provides an inode-native inofs.Filesystem extension for
// git-workspace fast-clone support with a zero-overhead passthrough fast path
// when no git workspaces exist.
package git

import (
	"os"
	"path"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/inofs"
)

/* Inode Bit Partition */

// GitInoBit marks virtual inode numbers assigned to git-workspace HEAD tree
// and overlay entries, matching inofs.GitInoBase ([inofs.GitInoBase, inofs.GitInoEnd)).
const GitInoBit uint64 = inofs.GitInoBase

// IsGitIno reports whether ino belongs to the git workspace virtual inode space.
func IsGitIno(ino uint64) bool {
	return inofs.IsGitIno(ino)
}

/* Timing and Buffer Constants */

const (
	defaultCheckpointTimeout   = 2 * time.Minute
	defaultCheckpointDebounce  = 2 * time.Second
	defaultHydrateTimeout      = 30 * time.Minute
	defaultDiscoveryWindow     = 2 * time.Second
	defaultRescanInterval      = 60 * time.Second
	defaultStartProbeTimeout   = 15 * time.Second
	defaultBlobCacheSize       = 64
	bufferedMaxTotal           = 10 << 30
	gitLocalObjectMaxPackByte  = 256 << 20
	gitSubprocessWaitDelay     = 500 * time.Millisecond
	gitStateStorageTarGzNoObjs = "tar.gz-no-objects"
)

/* Configuration */

// Config configures the inode-native git workspace extension.
type Config struct {
	// IndexAbsentAtMount defers the synchronous startup probe until the
	// first namespace operation or rescan. Only a fresh read can confirm dormancy.
	IndexAbsentAtMount bool
	Client             *client.Client

	// LocalRoot is the mount's local overlay root. When non-empty, workspace
	// .git directories live under <LocalRoot>/overlay and are checkpointed to
	// and restored from the server.
	LocalRoot string

	// RemoteRoot is the mount's remote subtree root (e.g. "/" or "/sub").
	// Server workspace paths under RemoteRoot are re-rooted onto mount-local
	// paths; workspaces outside RemoteRoot are ignored.
	RemoteRoot string

	// SyncPolicy controls when buffered workspace writes are persisted to the
	// server overlay log: "write-sync" / "strict" commit on every WriteAt,
	// "close-sync" (default) commits on Flush/Fsync/Release/Drain, and
	// "writeback" commits asynchronously on Flush/Release and synchronously on
	// Fsync/Drain.
	SyncPolicy string

	// KernelWritebackCache indicates that Linux FUSE_CAP_WRITEBACK_CACHE is
	// enabled on the mount. When true, the kernel resolves O_APPEND offsets
	// in-kernel and flushes dirty page 0 of < 4 KiB files at off == 0, so
	// sharedGitBuf.writeAt must treat off == 0 strictly positionally. When
	// false, direct FUSE O_APPEND writes from a stale cached i_size == 0
	// redirect off == 0 to EOF so peer-appended bytes are not overwritten.
	KernelWritebackCache bool

	// OnWorkspaceRefresh is called after each workspace list attempt. forced is
	// true when triggered by an explicit invalidation, SSE reset, or local arm
	// signal rather than a routine periodic or startup refresh.
	OnWorkspaceRefresh func(forced bool)

	// Budget is an optional process-wide memory budget charged by workspace
	// handle write buffers.
	Budget *membudget.Budget

	// Events overrides the EventSource used to subscribe to remote invalidation
	// events. When nil, New discovers an EventSource from Inner via inofs.As.
	Events inofs.EventSource

	DefaultUID *uint32
	DefaultGID *uint32
	Logger     *zap.Logger

	// Optional tuning overrides (mainly for tests).
	RescanInterval     time.Duration
	DiscoveryWindow    time.Duration
	CheckpointDebounce time.Duration
}

func (c Config) withDefaults() Config {
	out := c
	out.RemoteRoot = normalizeRemoteRoot(out.RemoteRoot)
	out.LocalRoot = strings.TrimSpace(out.LocalRoot)
	out.SyncPolicy = strings.ToLower(strings.TrimSpace(out.SyncPolicy))
	if out.SyncPolicy == "" {
		out.SyncPolicy = "close-sync"
	}
	if out.DefaultUID == nil {
		uid := defaultUID()
		out.DefaultUID = &uid
	}
	if out.DefaultGID == nil {
		gid := defaultGID()
		out.DefaultGID = &gid
	}
	if out.Logger == nil {
		out.Logger = zap.NewNop()
	}
	if out.RescanInterval <= 0 {
		out.RescanInterval = defaultRescanInterval
	}
	if out.DiscoveryWindow <= 0 {
		out.DiscoveryWindow = defaultDiscoveryWindow
	}
	if out.CheckpointDebounce <= 0 {
		out.CheckpointDebounce = defaultCheckpointDebounce
	}
	return out
}

func defaultUID() uint32 {
	if u := os.Geteuid(); u >= 0 {
		return uint32(u)
	}
	return 0
}

func defaultGID() uint32 {
	if g := os.Getegid(); g >= 0 {
		return uint32(g)
	}
	return 0
}

func normalizeRemoteRoot(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "/" {
		return ""
	}
	trimmed = "/" + strings.Trim(trimmed, "/")
	if trimmed == "/" {
		return ""
	}
	return trimmed
}

/* Path and Mode Helpers */

// pathHasGitDirSegment reports whether viewPath contains a segment equal to
// ".git" without allocating.
func pathHasGitDirSegment(viewPath string) bool {
	for i := 0; i < len(viewPath); {
		for i < len(viewPath) && viewPath[i] == '/' {
			i++
		}
		start := i
		for i < len(viewPath) && viewPath[i] != '/' {
			i++
		}
		if i-start == 4 && viewPath[start:i] == ".git" {
			return true
		}
	}
	return false
}

// mountRootForGitDirPath returns the mount-local workspace root that owns the
// first ".git" segment of viewPath (e.g. "/repo" for "/repo/.git/HEAD").
func mountRootForGitDirPath(viewPath string) (string, bool) {
	cleaned := canonicalViewPath(viewPath)
	parts := strings.Split(cleaned, "/")
	for i, part := range parts {
		if part != ".git" {
			continue
		}
		root := strings.Join(parts[:i], "/")
		if root == "" {
			return "/", true
		}
		return root, true
	}
	return "", false
}

func canonicalViewPath(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" || trimmed == "/" {
		return "/"
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == "" {
		return "/"
	}
	return cleaned
}

func joinViewPath(parentPath, name string) string {
	if parentPath == "" || parentPath == "/" {
		return "/" + name
	}
	return strings.TrimSuffix(parentPath, "/") + "/" + name
}

func parentViewPath(viewPath string) string {
	cleaned := canonicalViewPath(viewPath)
	if cleaned == "/" {
		return "/"
	}
	dir := path.Dir(cleaned)
	if dir == "." || dir == "" {
		return "/"
	}
	return dir
}

// parseMode decodes an octal mode string (such as "100644" or "040000") into
// its POSIX permission bits (0o777).
func parseMode(m string) uint32 {
	m = strings.TrimSpace(m)
	if m == "" {
		return 0
	}
	var mode uint32
	for _, c := range m {
		if c < '0' || c > '7' {
			return 0
		}
		mode = mode<<3 | uint32(c-'0')
	}
	return mode & 0o777
}

func defaultPermForKind(kind inofs.NodeKind) uint32 {
	switch kind {
	case inofs.KindDir:
		return 0o755
	case inofs.KindSymlink:
		return 0o777
	default:
		return 0o644
	}
}

func formatFileMode(perm uint32) string {
	p := perm & 0o777
	if p == 0 {
		p = 0o644
	}
	return formatOctal(0o100000 | p)
}

func formatDirMode(perm uint32) string {
	p := perm & 0o777
	if p == 0 {
		p = 0o755
	}
	return formatOctal(0o40000 | p)
}

func formatOctal(v uint32) string {
	var buf [12]byte
	i := len(buf)
	if v == 0 {
		return "0"
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + (v & 7))
		v >>= 3
	}
	return string(buf[i:])
}

func kindFromOverlay(kind string) inofs.NodeKind {
	switch kind {
	case "dir":
		return inofs.KindDir
	case "symlink":
		return inofs.KindSymlink
	default:
		return inofs.KindRegular
	}
}
