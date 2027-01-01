package fuse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	legacywb "github.com/mem9-ai/drive9/pkg/extensions/writeback"
	"github.com/mem9-ai/drive9/pkg/fuse/adapter"
	"github.com/mem9-ai/drive9/pkg/fusecomp/debounce"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/fusecomp/perf"
	"github.com/mem9-ai/drive9/pkg/fusecomp/staging"
	"github.com/mem9-ai/drive9/pkg/inofs"
	inofscache "github.com/mem9-ai/drive9/pkg/inofs/extensions/cache"
	inofsgit "github.com/mem9-ai/drive9/pkg/inofs/extensions/git"
	inofsloc "github.com/mem9-ai/drive9/pkg/inofs/extensions/localize"
	inofsposix "github.com/mem9-ai/drive9/pkg/inofs/extensions/posix"
	inofspublished "github.com/mem9-ai/drive9/pkg/inofs/extensions/published"
	inofsremote "github.com/mem9-ai/drive9/pkg/inofs/extensions/remote"
	inofswb "github.com/mem9-ai/drive9/pkg/inofs/extensions/writeback"
	"github.com/mem9-ai/drive9/pkg/logger"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

/* Session-Level V2 Main Runtime Selection */

const v2CapabilitiesProbeTimeout = 5 * time.Second

// shouldUseV2MainRuntime is the direct-startup form of the selection helper. It
// performs main v2 eligibility/capabilities, the one fresh startup status gate,
// and the pending staging/WAL decision. Mount lifecycles reuse a shared
// mountStartupState through resolveV2Startup so rebuilds never re-fetch status.
func shouldUseV2MainRuntime(
	ctx context.Context,
	cfg MountConfig,
	cl *client.Client,
	remoteRoot string,
	cacheBase string,
	mountHash string,
	binding mountstate.SwitchBinding,
) (*client.V2MetaCapabilitiesResponse, bool, error) {
	localCfg := cfg
	localCfg.startup = cfg.startupState()
	return resolveV2Startup(ctx, localCfg, cl, remoteRoot, cacheBase, mountHash, binding)
}

func v2StagingDir(cacheBase, mountHash string) string {
	base := cacheScopedDir(cacheBase, mountHash, "v2-stage")
	if base == "" {
		return ""
	}
	return filepath.Join(base, "staging")
}

// hasV2PendingStaging inspects the V2 writeback WAL staging directory for
// uncommitted crash-recovery .wal files without creating directories when
// absent. It fails closed on non-ErrNotExist read errors so startup cannot
// silently fall back to LegacyRuntime and skip V2 crash recovery.
func hasV2PendingStaging(cacheBase, mountHash string) (bool, string) {
	if cacheBase == "" || mountHash == "" {
		return false, ""
	}
	stageDir := v2StagingDir(cacheBase, mountHash)
	entries, err := os.ReadDir(stageDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, ""
		}
		return true, fmt.Sprintf("read v2 staging dir %s: %v", stageDir, err)
	}
	walCount := 0
	for _, ent := range entries {
		if !ent.IsDir() && strings.HasSuffix(ent.Name(), ".wal") {
			walCount++
		}
	}
	if walCount > 0 {
		return true, fmt.Sprintf("%d uncommitted v2 WAL file(s) in %s", walCount, stageDir)
	}
	return false, ""
}

// hasLegacyPendingStaging inspects the legacy staging directory and writecache
// for uncommitted crash-recovery state. It returns (false, "") without creating
// directories when no legacy artifacts exist on disk, and fails closed if
// existing legacy state cannot be verified clean so LegacyRuntime can recover
// and drain every pending byte.
func hasLegacyPendingStaging(cacheBase, mountHash string) (bool, string) {
	if cacheBase == "" || mountHash == "" {
		return false, ""
	}
	legacyDir := filepath.Join(cacheBase, mountHash)
	legacyWriteCache := cacheScopedDir(cacheBase, mountHash, "writecache")

	if entries, err := os.ReadDir(legacyWriteCache); err == nil {
		for _, ent := range entries {
			if ent.IsDir() {
				continue
			}
			name := ent.Name()
			if strings.HasSuffix(name, ".meta") || strings.HasSuffix(name, ".dat") {
				return true, "legacy writecache files present"
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return true, fmt.Sprintf("read legacy writecache: %v", err)
	}

	pendingPresent, pendingErr := dirHasEntries(filepath.Join(legacyDir, "pending"))
	if pendingErr != nil {
		return true, fmt.Sprintf("read legacy pending dir: %v", pendingErr)
	}
	shadowPresent, shadowErr := dirHasEntries(filepath.Join(legacyDir, "shadow"))
	if shadowErr != nil {
		return true, fmt.Sprintf("read legacy shadow dir: %v", shadowErr)
	}
	journalPresent, journalErr := fileNonEmpty(filepath.Join(legacyDir, "journal.wal"))
	if journalErr != nil {
		return true, fmt.Sprintf("stat legacy journal: %v", journalErr)
	}
	if !pendingPresent && !shadowPresent && !journalPresent {
		return false, ""
	}

	st, err := staging.NewStagingWithQuota(legacyDir, 0, 0)
	if err != nil {
		return true, fmt.Sprintf("open legacy staging: %v", err)
	}
	defer st.Close()

	if err := st.Recover(); err != nil {
		return true, fmt.Sprintf("recover legacy staging: %v", err)
	}
	if st.Pending != nil && st.Pending.Count() > 0 {
		return true, fmt.Sprintf("pending_entries=%d", st.Pending.Count())
	}
	return false, ""
}

func dirHasEntries(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return len(entries) > 0, nil
}

func fileNonEmpty(path string) (bool, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return !info.IsDir() && info.Size() > 0, nil
}

/* V2 Main Runtime Builder */

// Main retains the full disk budget, regardless of Published bindings.
func splitV2DiskBudget(total int64) (blocks, inline int64) {
	blocks = total * 3 / 4
	if blocks < 4<<20 && total >= 4<<20 {
		blocks = 4 << 20
	}
	if blocks <= 0 {
		blocks = total
	}
	return blocks, total - blocks
}

func buildV2MainRuntime(
	cfg MountConfig,
	cl *client.Client,
	remoteRoot, actorID string,
	viewLocalRoot, cacheBase, mountHash, readCacheHash string,
	binding mountstate.SwitchBinding,
	caps *client.V2MetaCapabilitiesResponse,
	memoryBudget *membudget.Budget,
	sharedCounters *perf.Counters,
	readOnlyState *mountReadOnlyState,
) (*mountRuntime, error) {
	if readOnlyState == nil {
		readOnlyState = inofspublished.NewReadOnlyState(cfg.ReadOnly)
	}
	cfg.ReadOnly = readOnlyState.Active()
	if sharedCounters == nil {
		sharedCounters = perf.NewCounters(cfg.PerfCounters || cfg.PerfSamplesPath != "")
	}

	var (
		wbPolicy     inofswb.Policy
		legacyPolicy legacywb.Policy
	)
	switch cfg.WritePolicy {
	case "write-sync":
		wbPolicy = inofswb.PolicyWriteSync
		legacyPolicy = legacywb.PolicyWriteSync
	case "close-sync":
		wbPolicy = inofswb.PolicyCloseSync
		legacyPolicy = legacywb.PolicyCloseSync
	case "writeback", "":
		wbPolicy = inofswb.PolicyWriteBack
		legacyPolicy = legacywb.PolicyWriteBack
	default:
		return nil, fmt.Errorf("fuse: unknown write policy %q", cfg.WritePolicy)
	}

	syncMode := strings.TrimSpace(cfg.SyncMode)
	switch syncMode {
	case "", "auto":
		syncMode = resolveSyncModeByRTT(cfg.Server)
	case "strict", "interactive":
	default:
		return nil, fmt.Errorf("fuse: unknown sync mode %q", cfg.SyncMode)
	}
	wbSyncMode := inofswb.SyncStrict
	if syncMode == "interactive" {
		wbSyncMode = inofswb.SyncInteractive
	}

	uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
	if cfg.DefaultOwner != nil {
		uid, gid = cfg.DefaultOwner.UID, cfg.DefaultOwner.GID
	}

	attrTTL, entryTTL, dirTTL := resolveKernelTTLDefaultsFor(cfg.Profile, cfg.Exclusive, cfg.AttrTTL, cfg.EntryTTL, cfg.DirTTL)
	negEntryTTL := cfg.NegativeEntryTTL
	if cfg.Exclusive && negEntryTTL <= 0 {
		negEntryTTL = exclusiveCacheTTL
	}
	readCacheTTL := cfg.ReadCacheTTL
	if cfg.Exclusive && readCacheTTL == 0 {
		readCacheTTL = exclusiveCacheTTL
	}
	if dirTTL > 0 && entryTTL == 0 {
		entryTTL = dirTTL
	}

	// Layer 1: Pure /v2/meta/* inode-addressed remote backend + SSE EventHub +
	// immutable 4 MiB BlockKey L2 disk cache. Split DiskReadCacheSize 3:1
	// between content-addressed extent blocks (v2-blocks) and sub-block/inline
	// L2 cache (v2-read) so total disk usage stays strictly within budget.
	var (
		blockCacheDir      string
		blockCacheDirs     []string
		blockCacheMaxBytes int64
		cacheDiskDir       string
		cacheDiskMaxBytes  int64
	)
	if cfg.DiskReadCacheSize > 0 && (cacheBase != "" || len(cfg.BlockCacheDirs) > 0) {
		if len(cfg.BlockCacheDirs) > 0 {
			blockCacheDirs = make([]string, 0, len(cfg.BlockCacheDirs))
			for _, dir := range cfg.BlockCacheDirs {
				if trimmed := strings.TrimSpace(dir); trimmed != "" {
					blockCacheDirs = append(blockCacheDirs, cacheScopedDir(trimmed, readCacheHash, "v2-blocks"))
				}
			}
		} else if cacheBase != "" {
			blockCacheDir = cacheScopedDir(cacheBase, readCacheHash, "v2-blocks")
		}
		if cacheBase != "" {
			cacheDiskDir = cacheScopedDir(cacheBase, readCacheHash, "v2-read")
		}
		blockCacheMaxBytes, cacheDiskMaxBytes = splitV2DiskBudget(cfg.DiskReadCacheSize)
		if cacheDiskMaxBytes <= 0 {
			cacheDiskDir = ""
		}
	}

	var onRemoteOp func(name string, err error, dur time.Duration, bytes uint64)
	if sharedCounters != nil {
		onRemoteOp = sharedCounters.RecordRemoteOpByName
	}
	remoteFS, err := inofsremote.New(inofsremote.Config{
		Client:              cl,
		RemoteRoot:          remoteRoot,
		View:                client.V2MetaView{Kind: client.V2MetaViewMain},
		Capabilities:        caps,
		Exclusive:           cfg.Exclusive,
		ReadOnly:            cfg.ReadOnly,
		Actor:               actorID,
		DefaultUID:          &uid,
		DefaultGID:          &gid,
		ReadConcurrency:     cfg.ReadConcurrency,
		UploadConcurrency:   cfg.UploadConcurrency,
		BlockCacheDir:       blockCacheDir,
		BlockCacheDirs:      blockCacheDirs,
		BlockCacheMaxBytes:  blockCacheMaxBytes,
		BlockCacheFreeRatio: cfg.DiskReadCacheFreeRatio,
		BlockCacheVerifyCRC: cfg.BlockCacheVerifyCRC,
		OnRemoteOp:          onRemoteOp,
		OnReadOnly:          readOnlyState.Latch,
		Logger:              logger.L(),
	})
	if err != nil {
		return nil, fmt.Errorf("fuse: v2 remote backend: %w", err)
	}
	var builtTop inofs.Filesystem = remoteFS
	succeeded := false
	defer func() {
		if !succeeded && builtTop != nil {
			_ = builtTop.Stop(context.Background())
		}
	}()

	// Layer 2: Inode-keyed metadata, directory, and block read cache.
	prefetchEnabled := cfg.ReadDirPrefetch
	cacheBlockSize := 0
	if cfg.ParallelReadBlockSize > 0 {
		bs := min(cfg.ParallelReadBlockSize, int64(4<<20))
		cacheBlockSize = int(bs)
	}
	cacheFS := inofscache.New(remoteFS, inofscache.Config{
		AttrTTL:       attrTTL,
		EntryTTL:      entryTTL,
		DirTTL:        dirTTL,
		NegativeTTL:   negEntryTTL,
		DataTTL:       readCacheTTL,
		MaxDirEntries: cfg.DirCacheMaxEntries,
		MaxDataBytes:  cfg.CacheSize,
		// Block-granular L1 cache uses scan-resistant per-inode self-eviction,
		// so keep MaxFileSize=0 rather than applying legacy whole-file cutoff
		// (ReadCacheMaxFileBytes=4 MiB), which would disable L1 & readahead for
		// large files.
		MaxFileSize:             0,
		BlockSize:               cacheBlockSize,
		ParallelReadConcurrency: cfg.ParallelReadConcurrency,
		DiskCacheDir:            cacheDiskDir,
		DiskCacheMaxBytes:       cacheDiskMaxBytes,
		DiskCacheFreeRatio:      cfg.DiskReadCacheFreeRatio,
		PrefetchOnReadDir:       &prefetchEnabled,
		PrefetchMaxFiles:        cfg.PrefetchMaxFiles,
		PrefetchMaxFileBytes:    cfg.PrefetchMaxFileBytes,
		PrefetchMaxBytes:        cfg.PrefetchMaxBytes,
		Exclusive:               cfg.Exclusive,
		Events:                  remoteFS,
		Budget:                  memoryBudget,
		Perf:                    sharedCounters,
		Logger:                  logger.L(),
	})
	boot := cfg.initialBootstrap
	if boot != nil {
		// Replay can change both the directory and workspace index. Let the
		// normal Start probes run when recovery may be needed.
		if pending, _ := hasV2PendingStaging(cacheBase, mountHash); pending {
			boot = nil
		} else {
			root, page := remoteFS.SeedMountRoot(boot.Root, boot.Page)
			cacheFS.SeedMountRoot(root, page, cfg.bootstrapStart)
		}
	}
	builtTop = cacheFS

	// Layer 3: Writeback buffer with spill-to-disk and crash-recovery WAL (omitted when ReadOnly).
	var (
		dataLayer inofs.Filesystem = cacheFS
		wbFS      *inofswb.FS
	)
	if !cfg.ReadOnly {
		maxBatchCreates := cfg.WriteBackBatchMaxFiles
		if caps != nil && caps.Capabilities.MaxBatchCreateItems > 0 {
			if maxBatchCreates <= 0 || maxBatchCreates > caps.Capabilities.MaxBatchCreateItems {
				maxBatchCreates = caps.Capabilities.MaxBatchCreateItems
			}
		}
		v2StageDir := ""
		v2WriteCacheDir := ""
		if cacheBase != "" {
			v2StageDir = cacheScopedDir(cacheBase, mountHash, "v2-stage")
			v2WriteCacheDir = cacheScopedDir(cacheBase, mountHash, "v2-writecache")
		}
		flushDebounce := cfg.FlushDebounce
		if cfg.Profile == "interactive" || wbPolicy != inofswb.PolicyWriteBack {
			flushDebounce = 0
		} else if flushDebounce < 0 {
			flushDebounce = debounce.DefaultFlushDebounce
		}
		wbCacheSizeMB := resolveWriteCacheSizeMB(cfg.WriteCacheSizeMB)
		if cfg.WriteCacheSizeMB < 0 {
			wbCacheSizeMB = -1
		}
		// Legacy CLI defaults --commit-queue-max-pending=500 for the large-file
		// CommitQueue while small-file bursts rode WriteBackCache (bounded only
		// by WriteCacheSizeMB). V2 writeback.FS unifies both tracks under one
		// queue already bounded by MaxDirtyBytes/WriteCacheSizeMB/Budget, so
		// map the untouched legacy default to 0 (writeback.FS default 4096) while
		// honoring any other explicit cap.
		commitQueueMaxPending := cfg.CommitQueueMaxPending
		if commitQueueMaxPending == 500 {
			commitQueueMaxPending = 0
		}
		wbFS, err = inofswb.New(cacheFS, inofswb.Config{
			Policy:                  wbPolicy,
			SyncMode:                wbSyncMode,
			Exclusive:               cfg.Exclusive,
			LazyStaging:             cfg.WritebackLazyStaging,
			SyncWindow:              cfg.WritebackSyncWindow,
			UploadConcurrency:       cfg.UploadConcurrency,
			MaxBatchCreates:         maxBatchCreates,
			FlushDebounce:           flushDebounce,
			RemoteCommitWaitTimeout: cfg.RemoteCommitWaitTimeout,
			CommitQueueMaxPending:   commitQueueMaxPending,
			CacheDir:                v2StageDir,
			WriteCacheDir:           v2WriteCacheDir,
			WriteCacheSizeMB:        wbCacheSizeMB,
			WriteCacheFreeRatio:     cfg.WriteCacheFreeRatio,
			Budget:                  memoryBudget,
			Perf:                    sharedCounters,
			Logger:                  logger.L(),
		})
		if err != nil {
			return nil, fmt.Errorf("fuse: v2 writeback layer: %w", err)
		}
		dataLayer = wbFS
		builtTop = dataLayer
	}

	// Layer 4: Single-mount POSIX semantics (deleted-open orphans, locks, xattrs, specials).
	defaultPermissions := cfg.AllowOther && runtime.GOOS == "linux"
	spillDir := ""
	if cacheBase != "" {
		spillDir = cacheScopedDir(cacheBase, mountHash, "v2-orphans")
	}
	posixFS := inofsposix.New(dataLayer, inofsposix.Config{
		SpillDir:           spillDir,
		DefaultUID:         &uid,
		DefaultGID:         &gid,
		DefaultPermissions: defaultPermissions,
	})
	builtTop = posixFS

	// Layer 5: Inode-native git workspaces (omitted when disabled or on LayerFS).
	var (
		topFS inofs.Filesystem = posixFS
		gitFS *inofsgit.FS
	)
	if cfg.EnableGitWorkspaces && binding.LayerID == "" {
		gitFS, err = inofsgit.New(topFS, inofsgit.Config{
			IndexAbsentAtMount:   boot != nil && boot.GitIndexAbsent,
			Client:               cl,
			LocalRoot:            viewLocalRoot,
			RemoteRoot:           remoteRoot,
			SyncPolicy:           cfg.WritePolicy,
			KernelWritebackCache: kernelWritebackCacheEnabledFor(runtime.GOOS, cfg),
			OnWorkspaceRefresh:   sharedCounters.RecordGitWorkspaceRefresh,
			Budget:               memoryBudget,
			Events:               remoteFS,
			DefaultUID:           &uid,
			DefaultGID:           &gid,
			Logger:               logger.L(),
		})
		if err != nil {
			return nil, fmt.Errorf("fuse: v2 git layer: %w", err)
		}
		topFS = gitFS
		builtTop = topFS
	}

	// Layer 6: Host-disk local overlay and transient SQLite -shm sidecar plane.
	var localizeFS *inofsloc.FS
	if viewLocalRoot != "" {
		locCfg := inofsloc.Config{
			LocalRoot:                   viewLocalRoot,
			LocalOnlyPatterns:           cfg.LocalOnlyPatterns,
			LocalGitignoreAwarePatterns: cfg.LocalGitignoreAwarePatterns,
			RemoteOnlyPatterns:          cfg.RemoteOnlyPatterns,
			Profile:                     cfg.Profile,
			ApplyBuiltinDefaults:        !cfg.DisableBuiltinOverlayDefaults,
			QuotaBytes:                  cfg.LocalizeQuotaBytes,
			FreeRatio:                   cfg.LocalizeFreeRatio,
			DefaultUID:                  &uid,
			DefaultGID:                  &gid,
			Logger:                      logger.L(),
		}
		if gitFS != nil {
			locCfg.DeclarativeLocal = gitFS.RoutesLocalCtx
		}
		if cacheBase != "" && !cfg.ReadOnly {
			transientRoot := transientOverlayRoot(cacheBase, readCacheHash)
			if mkErr := os.MkdirAll(transientRoot, 0o700); mkErr != nil {
				logger.L().Warn("transient local overlay init failed; continuing without", zap.Error(mkErr))
			} else {
				locCfg.TransientRoot = transientRoot
			}
		}
		localizeFS, err = inofsloc.New(topFS, locCfg)
		if err != nil {
			return nil, fmt.Errorf("fuse: v2 localize layer: %w", err)
		}
		topFS = localizeFS
		builtTop = topFS
	}

	var eventSource inofs.EventSource = remoteFS
	if gitFS != nil {
		eventSource = gitFS
	}

	// Layer 7: Published FS composite router above the whole Main stack.
	publishedCacheCfg := inofscache.Config{
		DemandSlots:             make(chan struct{}, max(1, min(cfg.ReadConcurrency, 4))),
		AttrTTL:                 attrTTL,
		EntryTTL:                entryTTL,
		DirTTL:                  dirTTL,
		NegativeTTL:             negEntryTTL,
		DataTTL:                 readCacheTTL,
		MaxDirEntries:           cfg.DirCacheMaxEntries,
		MaxDataBytes:            cfg.CacheSize,
		BlockSize:               cacheBlockSize,
		ParallelReadConcurrency: cfg.ParallelReadConcurrency,
		PrefetchOnReadDir:       &prefetchEnabled,
		PrefetchMaxFiles:        cfg.PrefetchMaxFiles,
		PrefetchMaxFileBytes:    cfg.PrefetchMaxFileBytes,
		PrefetchMaxBytes:        cfg.PrefetchMaxBytes,
		Exclusive:               true,
		Budget:                  memoryBudget,
		Perf:                    sharedCounters,
		Logger:                  logger.L(),
	}
	pubFS, err := inofspublished.New(inofspublished.Config{
		Main:               topFS,
		Client:             cl,
		RemoteRoot:         remoteRoot,
		Cache:              publishedCacheCfg,
		DefaultPermissions: defaultPermissions,
		Budget:             memoryBudget,
		MainEvents:         eventSource,
		DefaultUID:         &uid,
		DefaultGID:         &gid,
		ReadOnly:           readOnlyState,
		WritebackSnapshot:  wbFS.PendingSnapshot,
		HasPendingWrite:    wbFS.HasPendingWrite,
		Logger:             logger.L(),
	})
	if err != nil {
		return nil, fmt.Errorf("fuse: v2 published router: %w", err)
	}
	topFS = pubFS
	builtTop = pubFS
	if cfg.publishedBinding != nil {
		target, terr := pubFS.NewTarget(inofspublished.TargetSpec{FSID: cfg.publishedBinding.FSID})
		if terr != nil {
			return nil, fmt.Errorf("fuse: restore published binding target: %w", terr)
		}
		if aerr := pubFS.ActivateBinding(target, cfg.publishedBinding.Path); aerr != nil {
			return nil, fmt.Errorf("fuse: restore published binding %q: %w", cfg.publishedBinding.Path, aerr)
		}
	}

	// Layer 8: Ultra-thin go-fuse RawFileSystem adapter wrapped by v2RuntimeFS.
	v2 := &v2RuntimeFS{
		remote:        remoteFS,
		wb:            wbFS,
		posix:         posixFS,
		git:           gitFS,
		localize:      localizeFS,
		publishedFS:   pubFS,
		readOnly:      readOnlyState,
		perf:          sharedCounters,
		mountPt:       cfg.MountPoint,
		rootTag:       remoteRoot,
		srvTag:        cfg.Server,
		kernelLookups: make(map[uint64]int64),
		kernelEntries: make(map[uint64]map[viewCacheEntry]struct{}),
	}
	v2.Adapter = adapter.New(topFS, adapter.Config{
		FSName:             "drive9",
		ReadOnly:           cfg.ReadOnly,
		Exclusive:          cfg.Exclusive,
		DefaultPermissions: defaultPermissions,
		EnableDirectIOMmap: true,
		AttrTTL:            attrTTL,
		EntryTTL:           entryTTL,
		NegEntryTTL:        negEntryTTL,
		DefaultUID:         &uid,
		DefaultGID:         &gid,
		Events:             eventSource,
		Perf:               sharedCounters,
		Logger:             logger.L(),
		OnEntryLookup:      v2.onEntryLookup,
		OnForget:           v2.onForget,
	})

	succeeded = true
	return &mountRuntime{
		binding:  binding,
		rfs:      v2,
		syncMode: syncMode,
		policy:   legacyPolicy,
	}, nil
}

/* v2RuntimeFS Lifecycle, Drain, and View-Switch Bridge */

// v2RuntimeFS wraps *adapter.Adapter to satisfy runtimeFS for mount
// lifecycle, control-socket drain, perf telemetry, and live view switching.
type v2RuntimeFS struct {
	*adapter.Adapter

	remote      *inofsremote.FS
	wb          *inofswb.FS
	posix       *inofsposix.FS
	git         *inofsgit.FS
	localize    *inofsloc.FS
	publishedFS *inofspublished.Router
	readOnly    *mountReadOnlyState
	perf        *perf.Counters
	stderr      io.Writer // defaults to os.Stderr when nil; overridable in tests
	mountPt     string
	rootTag     string
	srvTag      string

	drainMu           sync.Mutex
	unmounted         atomic.Bool
	shutdownRequested atomic.Bool
	nativeSyncFSSeen  atomic.Bool

	// Lightweight kernel-held reference counter and dentry set solely for
	// live view-switch invalidation and preflight checks; never used for I/O.
	refMu         sync.Mutex
	kernelLookups map[uint64]int64
	kernelEntries map[uint64]map[viewCacheEntry]struct{}
}

var _ runtimeFS = (*v2RuntimeFS)(nil)

func (v *v2RuntimeFS) onEntryLookup(parent, child uint64, name string) {
	if child <= inofs.RootIno {
		return
	}
	if v.publishedFS != nil {
		v.publishedFS.RecordKernelEntry(parent, child, name)
	}
	v.refMu.Lock()
	v.kernelLookups[child]++
	if parent != 0 && name != "" && name != "." && name != ".." {
		set := v.kernelEntries[child]
		if set == nil {
			set = make(map[viewCacheEntry]struct{}, 1)
			v.kernelEntries[child] = set
		}
		set[viewCacheEntry{parent: parent, name: name}] = struct{}{}
	}
	v.refMu.Unlock()
}

func (v *v2RuntimeFS) onForget(ino, nlookup uint64) {
	if ino <= inofs.RootIno || nlookup == 0 {
		return
	}
	v.refMu.Lock()
	cur := v.kernelLookups[ino]
	if int64(nlookup) >= cur {
		delete(v.kernelLookups, ino)
		delete(v.kernelEntries, ino)
	} else {
		v.kernelLookups[ino] = cur - int64(nlookup)
	}
	v.refMu.Unlock()
}

func (v *v2RuntimeFS) Init2(ctx context.Context) {
	_ = v.Start(ctx)
}

func (v *v2RuntimeFS) StartErr() error {
	return v.Adapter.StartErr()
}

func (v *v2RuntimeFS) Stop(ctx context.Context) error {
	return v.Adapter.Stop(ctx)
}

func (v *v2RuntimeFS) OnUnmount() {
	v.unmounted.Store(true)
	w := v.stderr
	if w == nil {
		w = os.Stderr
	}
	v.writePerfSummary(w)
	v.Adapter.OnUnmount()
}

func (v *v2RuntimeFS) writePerfSummary(w io.Writer) {
	if v.perf == nil {
		return
	}
	if summary := v.perf.SummaryString(); summary != "" {
		_, _ = fmt.Fprintf(w, "drive9: FUSE perf summary uptime=%s\n%s",
			v.perf.UptimeString(), summary)
	}
	if line := v.perf.GitWorkspaceLine(); line != "" {
		_, _ = fmt.Fprintln(w, line)
	}
	for _, line := range v.perf.PerfLines() {
		_, _ = fmt.Fprintln(w, line)
	}
	if line := v.perf.CommitLine(); line != "" {
		_, _ = fmt.Fprintln(w, line)
	}
}

func (v *v2RuntimeFS) SyncFs(cancel <-chan struct{}, _ *gofuse.InHeader) gofuse.Status {
	start := time.Now()
	v.nativeSyncFSSeen.Store(true)
	ctx, cf := fuseCtx(cancel)
	defer cf()
	resp := v.Drain(ctx)
	st := gofuse.OK
	if !resp.OK {
		st = drainResponseStatus(resp)
	}
	if v.perf != nil {
		v.perf.RecordFuseOpByName("syncfs", st, time.Since(start), 0)
	}
	return st
}

func (v *v2RuntimeFS) Drain(ctx context.Context) mountcontrol.DrainResponse {
	v.drainMu.Lock()
	defer v.drainMu.Unlock()

	startedAt := time.Now().UTC()
	resp := mountcontrol.NewDrainResponse(v.mountPt, startedAt)
	if srv := v.Server(); srv != nil {
		if settings := srv.KernelSettings(); settings != nil {
			resp.FUSEProtocolMajor = settings.Major
			resp.FUSEProtocolMinor = settings.Minor
		}
	}
	resp.NativeSyncFSSupported = v.nativeSyncFSSeen.Load()

	phaseStart := time.Now()
	err := v.Adapter.Drain(ctx)
	phase := mountcontrol.DrainPhase{
		Name:       "v2_inofs_drain",
		DurationMS: time.Since(phaseStart).Milliseconds(),
	}
	if err != nil {
		phase.Error = err.Error()
		resp.Fail(classifyDrainErr(err), v.mountPt, err)
	}
	resp.Phases = append(resp.Phases, phase)

	v.SnapshotDrainPending(&resp)
	if resp.OK && (resp.Pending.CommitQueuePending > 0 || resp.Pending.CommitQueueBytes > 0) {
		resp.Fail("pending_work_remaining", v.mountPt,
			fmt.Errorf("v2 writeback: %d pending ops (%d bytes) remain",
				resp.Pending.CommitQueuePending, resp.Pending.CommitQueueBytes))
	}
	resp.Finish(time.Now().UTC())
	return resp
}

func (v *v2RuntimeFS) SnapshotDrainPending(resp *mountcontrol.DrainResponse) {
	if resp == nil {
		return
	}
	resp.Pending.OpenHandles = v.HandleCount()
	if v.wb != nil {
		qs := v.wb.QueueStats()
		resp.Pending.CommitQueuePending = int(qs.PendingOps)
		resp.Pending.CommitQueueBytes = qs.PendingBytes
		resp.Pending.CommitQueueInFlight = int(qs.InFlightOps)
		resp.Pending.UploaderInFlight = int(qs.InFlightOps)
		resp.Pending.UploaderCached = v.wb.StagedCount()
		resp.Pending.UploaderCachedBytes = v.wb.SpilledBytes()
	}
}

func (v *v2RuntimeFS) QueueStats() *perf.QueueStats {
	stats := &perf.QueueStats{
		OpenFileHandles:      v.HandleCount(),
		OpenDirectoryHandles: v.DirCount(),
	}
	if v.wb != nil {
		qs := v.wb.QueueStats()
		stats.CommitPending = int(qs.PendingOps)
		stats.CommitPendingBytes = max(qs.PendingBytes, v.wb.SpilledBytes())
		stats.UploaderQueued = v.wb.StagedCount()
		stats.UploaderInFlight = int(qs.InFlightOps)
		stats.DirtyInodes = int(qs.PendingOps)
	}
	return stats
}

func (v *v2RuntimeFS) HeldLockCount() int {
	total := 0
	if v.posix != nil {
		total += v.posix.HeldLockCount()
	}
	if v.publishedFS != nil {
		total += v.publishedFS.LocalHeldLockCount()
	}
	return total
}

func (v *v2RuntimeFS) NonRootKernelLookupCount() int {
	v.refMu.Lock()
	defer v.refMu.Unlock()
	total := 0
	for _, n := range v.kernelLookups {
		if n > 0 {
			total += int(n)
		}
	}
	return total
}

func (v *v2RuntimeFS) MountPoint() string     { return v.mountPt }
func (v *v2RuntimeFS) RemoteRootTag() string  { return v.rootTag }
func (v *v2RuntimeFS) ServerTag() string      { return v.srvTag }
func (v *v2RuntimeFS) MarkShutdownRequested() { v.shutdownRequested.Store(true) }
func (v *v2RuntimeFS) ShutdownRequested() bool {
	return v.shutdownRequested.Load()
}
func (v *v2RuntimeFS) Unmounted() bool { return v.unmounted.Load() }

func (v *v2RuntimeFS) ViewSwitchPreflight() ReexecPreflightResult {
	var refusals []ReexecRefusal
	refuse := func(gate, reason string, count int) {
		refusals = append(refusals, ReexecRefusal{Gate: gate, Reason: reason, Count: count})
	}
	if n := v.HandleCount(); n > 0 {
		refuse("file_handles", "open file handles exist", n)
	}
	if n := v.DirCount(); n > 0 {
		refuse("dir_handles", "open directory handles exist", n)
	}
	if n := v.NonRootKernelLookupCount(); n > 0 {
		refuse("inode_nlookup", "non-root inodes have positive kernel lookup refs", n)
	}
	if n := v.HeldLockCount(); n > 0 {
		refuse("fuse_locks", "FUSE locks are held", n)
	}
	if v.posix != nil {
		if n := v.posix.OrphanCount(); n > 0 {
			refuse("orphans", "deleted-open orphan files exist", n)
		}
		if n := v.posix.SpecialCount(); n > 0 {
			refuse("specials", "mount-local special files exist", n)
		}
		if n := v.posix.XattrCount(); n > 0 {
			refuse("xattrs", "session-local extended attributes exist", n)
		}
	}
	if v.localize != nil {
		if reason, n := v.localize.ViewSwitchRefusal(); reason != "" || n > 0 {
			if n <= 0 {
				n = 1
			}
			refuse("extension_state", reason, n)
		}
	}
	if v.git != nil {
		if reason, n := v.git.ViewSwitchRefusal(); reason != "" || n > 0 {
			if n <= 0 {
				n = 1
			}
			refuse("extension_state", reason, n)
		}
	}
	return ReexecPreflightResult{OK: len(refusals) == 0, Refusals: refusals}
}

func (v *v2RuntimeFS) ViewCachePlan() (viewCacheInvalidation, error) {
	inoSet := map[uint64]struct{}{gofuse.FUSE_ROOT_ID: {}}
	entrySet := make(map[viewCacheEntry]struct{})

	v.refMu.Lock()
	for ino, cnt := range v.kernelLookups {
		if cnt > 0 {
			inoSet[ino] = struct{}{}
		}
	}
	for _, entries := range v.kernelEntries {
		for e := range entries {
			entrySet[e] = struct{}{}
		}
	}
	v.refMu.Unlock()

	if v.remote != nil {
		for _, ino := range v.remote.SnapshotInos() {
			inoSet[ino] = struct{}{}
		}
	}

	plan := viewCacheInvalidation{
		inodes:  make([]uint64, 0, len(inoSet)),
		entries: make([]viewCacheEntry, 0, len(entrySet)),
	}
	for ino := range inoSet {
		plan.inodes = append(plan.inodes, ino)
	}
	for entry := range entrySet {
		plan.entries = append(plan.entries, entry)
	}
	sort.Slice(plan.inodes, func(i, j int) bool { return plan.inodes[i] < plan.inodes[j] })
	sort.Slice(plan.entries, func(i, j int) bool {
		a, b := plan.entries[i], plan.entries[j]
		return a.parent < b.parent || a.parent == b.parent && a.name < b.name
	})
	return plan, nil
}
