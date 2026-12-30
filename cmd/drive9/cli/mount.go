package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/buildinfo"
	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/fusecomp/membudget"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/mountsupervisor"
	"github.com/mem9-ai/drive9/pkg/pathutil"
	drive9webdav "github.com/mem9-ai/drive9/pkg/webdav"
)

const (
	defaultFuseLookupRetryCount          = 3
	defaultFuseLookupRetryTimeout        = 2 * time.Second
	defaultFuseReadConcurrency           = 24
	defaultFuseParallelReadConcurrency   = 4
	defaultFuseParallelReadBlockSizeMB   = 1
	defaultMountBackgroundReadyTimeout   = 30 * time.Second
	defaultMountPerfPprofAddr            = "127.0.0.1:0"
	defaultMountPerfCPUDuration          = 30 * time.Second
	defaultMountPerfCPUInterval          = 10 * time.Minute
	defaultMountPerfHeapInterval         = 10 * time.Minute
	envMountGVisorCompat                 = "DRIVE9_MOUNT_GVISOR_COMPAT"
	envMountLegacyInterruptibleMutations = "DRIVE9_MOUNT_LEGACY_INTERRUPTIBLE_MUTATIONS"
	// legacyInterruptibleMutationsFlagHelp is the user-facing contract for
	// --legacy-interruptible-mutations. Keep it in sync with
	// MountOptions.LegacyInterruptibleMutations and
	// Dat9FS.syncDataCommitContext: the interrupt-safe policy covers both
	// idempotent namespace mutations and synchronous data commits, so legacy
	// mode re-enables interrupt cancellation for all of them, and the
	// default's unmount wait extends to data-commit deadlines (up to the
	// 15min releaseTimeout).
	legacyInterruptibleMutationsFlagHelp = "restore legacy behavior where a FUSE interrupt cancels in-flight remote commits: both idempotent namespace mutations and synchronous data commits (write-sync writes; close-sync/fsync/release flushes, releases, and git checkpoint flushes), which can surface EAGAIN for an already-committed change or drop a pending-chmod completion; no effect with --gvisor-compat; note: with interrupt-safe commits (default), unmount waits for in-flight detached commits up to their request deadlines instead of aborting them — data-commit deadlines follow the file size and can reach the 15min releaseTimeout cap (default from $DRIVE9_MOUNT_LEGACY_INTERRUPTIBLE_MUTATIONS)"
	// EnvMountLocalOnlyPatterns adds newline-delimited local-only mount rules.
	EnvMountLocalOnlyPatterns = "DRIVE9_MOUNT_LOCAL_ONLY_PATTERNS"
	// EnvMountLocalGitignoreAwarePatterns adds newline-delimited
	// local-only-gitignore-aware mount rules.
	EnvMountLocalGitignoreAwarePatterns = "DRIVE9_MOUNT_LOCAL_GITIGNORE_AWARE_PATTERNS"
	// EnvMountRemoteOnlyPatterns adds newline-delimited remote-only mount rules.
	EnvMountRemoteOnlyPatterns = "DRIVE9_MOUNT_REMOTE_ONLY_PATTERNS"
	// EnvMountExtentPatterns adds newline-delimited extent mount rules.
	EnvMountExtentPatterns = "DRIVE9_MOUNT_EXTENT_PATTERNS"
)

var (
	errMountProcessStateStale  = errors.New("drive9 umount: stale mount process state")
	errMountProcessStateUnsafe = errors.New("drive9 umount: unsafe mount process state")
)

type mountBackgroundRequest struct {
	ReadyPipe  bool
	Args       []string
	MountPoint string
	Server     string
	APIKey     string
	Token      string
}

var startMountBackground = startMountBackgroundImpl
var startMountSupervisedBackground = startMountSupervisedBackgroundImpl
var runSuperviseForeground = runSuperviseForegroundImpl

// MountCmd handles the "drive9 mount" command.
//
// Dispatch fork (Row A, V2e): the first positional argument selects the
// mount flavour.
//
//   - `drive9 mount vault <path>`       -> read-only vault FUSE filesystem
//   - `drive9 mount drain <mountpoint>` -> drain pending writes for a live FUSE mount
//   - `drive9 mount [flags] <path>`     -> legacy writable fs mount (no
//     subcommand keyword; first positional is the mount point)
//
// We MUST peek at the first arg before flag.Parse because the vault flag
// set is smaller (no cache-size / write-path knobs), and a single flag
// set would quietly accept write-path flags for a vault mount - that
// would violate Row C (read-only) in a subtle, mount-time-visible way.
//
// Only the CURRENT supported subcommand/backend keywords ("vault", "drain") are
// reserved here. Every other first positional falls through to the legacy parser,
// which enforces "exactly one mountpoint" so `drive9 mount kv /mnt/x` fails as a
// positional-arity error rather than by pre-reserving backend-shaped words that do
// not exist yet.
func MountCmd(args []string) error {
	fmt.Fprint(os.Stderr, buildinfo.String("drive9 mount"))
	if len(args) > 0 {
		switch args[0] {
		case "vault":
			return vaultMountCmd(args[1:], true)
		case "drain":
			return MountDrainCmd(args[1:])
		case "switch":
			return mountSwitchCmd(args[1:], false)
		case "switch-operation":
			return mountSwitchCmd(args[1:], true)
		case "tool-mounts":
			return runToolMounts(args[1:])
		case "status":
			return runMountStatus(args[1:])
		case "health":
			return runMountHealth(args[1:])
		case "ensure":
			return runMountEnsure(args[1:])
		case "supervise":
			// Hidden supervisor entrypoint — do not print build banner twice.
			return runMountSupervise(args[1:])
		case "systemd-unit":
			return runMountSystemdUnit(args[1:])
		}
	}
	return fsMountCmdWithBackground(args, true)
}

// fsMountCmd is the pre-V2e writable fs mount entry point.
//
// Credential precedence matches the unified resolver: explicit --server /
// --api-key flag overrides all resolver sources; env credentials still beat
// config credentials, but the active context's server beats DRIVE9_SERVER.
// The flag defaults are empty strings so we can distinguish "unset" from
// "explicit empty"; the latter is rejected (see rejectEmptyFlag).
//
// A mount is bound to exactly one principal at mount time (Invariant #3).
// If the resolver returns a delegated credential (owner JWT / `ctx use <alice>`),
// Mount is created via client.NewWithToken and bound to that capability for
// the mount's lifetime. If the active principal changes later (`ctx use` to
// another context), the running mount keeps its original binding - changing
// a running mount's credential requires umount + remount (Invariant #6).
// `vault reauth` is not part of M1; see docs/specs/vault-interaction-end-state.md
// section 17.
//
// In foreground mode, drive9fuse.Mount runs in-process and credentials flow
// through MountOptions{Server, APIKey, Token}. In default background mode,
// this command starts a fresh `drive9 mount --foreground` child and passes the
// resolved credential snapshot through that child's environment; the child
// consumes and unsets those env vars through the normal resolver path.
func fsMountCmd(args []string) error {
	return fsMountCmdWithBackground(args, false)
}

func fsMountCmdWithBackground(args []string, background bool) error {
	return fsMountWithLeaseRecovery(args, background, false)
}

func fsMountWithLeaseRecovery(args []string, background, recovering bool) (resultErr error) {
	authLocal, args, err := peelObjectAuth(args)
	if err != nil {
		return err
	}
	defer withObjectAuthLocal(authLocal)()
	// Re-exec the supervised worker with the same --auth flag. peelObjectAuth
	// strips it before flag.Parse, so restore it on OriginalArgs.
	originalArgs := append([]string(nil), args...)
	if authLocal {
		originalArgs = append([]string{"--auth=local"}, args...)
	}
	fs := flag.NewFlagSet("mount", flag.ExitOnError)
	server := fs.String("server", "", "drive9 server URL (overrides $DRIVE9_SERVER and config)")
	apiKey := fs.String("api-key", "", "owner API key (overrides $DRIVE9_API_KEY and config)")
	mode := fs.String("mode", "auto", "mount mode: auto, fuse, or webdav")
	foreground := fs.Bool("foreground", false, "run in the foreground and block until unmounted")
	recoverLease := fs.Bool("recover-layer-lease", recovering, "wait for an earlier worker's Layer lease during recovery")
	superviseForeground := fs.Bool("supervise-foreground", false, "run as in-process supervisor and block until stop (sandbox/systemd friendly)")
	noSupervise := fs.Bool("no-supervise", false, "legacy fire-and-forget background mount without supervisor")
	defaultOwner := fs.String("owner", "", "UID:GID to report for files without a stored owner (FUSE; default: the mounting user)")
	noPersistCredentials := fs.Bool("no-persist-credentials", false, "do not store mount credentials in process state (FUSE only; requires --foreground or --no-supervise; disables credential-backed unmount helpers)")
	supervised := fs.Bool("supervised", false, "internal: worker managed by supervisor")
	maxRestarts := fs.Int("max-restarts", 5, "supervisor max restarts within restart window")
	restartWindow := fs.Duration("restart-window", 10*time.Minute, "supervisor restart budget window")
	healthInterval := fs.Duration("health-interval", 10*time.Second, "supervisor health probe interval")
	healthTimeout := fs.Duration("health-timeout", 5*time.Second, "supervisor health probe timeout")
	healthFailures := fs.Int("health-failures", 3, "consecutive health failures before worker restart")
	stopTimeout := fs.Duration("stop-timeout", 60*time.Second, "supervisor SIGTERM to SIGKILL grace")
	restartBackoffMax := fs.Duration("restart-backoff-max", 30*time.Second, "supervisor max restart backoff")
	alertWebhook := fs.String("alert-webhook", "", "optional webhook for mount restart/give-up alerts")
	alertFile := fs.String("alert-file", "", "optional file for mount alert events")
	cacheDir := fs.String("cache-dir", "", "write-back cache directory for drive9 and object mounts (default ~/.cache/drive9)")
	cacheSize := fs.Int("cache-size", 128, "read cache size in MB")
	readCacheMaxFile := fs.Int64("read-cache-max-file-mb", 4, "maximum single file size admitted to read cache in MB; files at or below this size are fetched with a single whole-file request")
	readCacheTTL := fs.Duration("read-cache-ttl", 30*time.Second, "read cache TTL; 0 disables time-based expiry")
	diskReadCacheSize := fs.Int64("disk-read-cache-size-mb", 1024, "disk-backed read cache size in MB")
	extentCacheSizeMB := fs.Int64("extent-cache-size-mb", 1024, "extent plane disk cache size in MB (read cache and writeback staging share this budget)")
	diskReadCacheFreeRatio := fs.Float64("disk-read-cache-free-ratio", 0.10, "minimum filesystem free-space ratio before disk read cache evicts")
	dirTTL := fs.Duration("dir-ttl", 10*time.Second, "directory cache TTL")
	attrTTL := fs.Duration("attr-ttl", 10*time.Second, "kernel attr cache TTL (default 60s; coding-agent 30s; interactive 1s)")
	entryTTL := fs.Duration("entry-ttl", 10*time.Second, "kernel entry cache TTL")
	flushDebounce := fs.Duration("flush-debounce", -1, "debounce window for small-file flush coalescing (default 2s, 0 disables)")
	lookupRetryCount := fs.Int("lookup-retry-count", defaultFuseLookupRetryCount, "detached retries after transient Lookup/GetAttr stat failures (set 0 to disable)")
	lookupRetryTimeout := fs.Duration("lookup-retry-timeout", defaultFuseLookupRetryTimeout, "timeout per detached Lookup/GetAttr stat retry (must be > 0 when set)")
	readAhead := fs.String("read-ahead-kb", "", "Linux FUSE read-ahead in KiB for files opened after tuning (page-size multiple, 0 disables, omit to inherit, requires writable sysfs)")
	readConcurrency := fs.Int("read-concurrency", defaultFuseReadConcurrency, "maximum concurrent backend reads issued by FUSE")
	parallelReadConcurrency := fs.Int("parallel-read-concurrency", defaultFuseParallelReadConcurrency, "maximum concurrent block reads for one large FUSE read")
	parallelReadBlockSize := fs.Int64("parallel-read-block-size-mb", defaultFuseParallelReadBlockSizeMB, "block size in MB for parallel large-file reads")
	syncRead := fs.Bool("fuse-sync-read", false, "disable kernel async read dispatch; at most one read in flight per file handle")
	directMountStrict := fs.Bool("direct-mount-strict", false, "Linux only: mount directly with mount(2) and do not fall back to fusermount")
	gvisorCompat := fs.Bool("gvisor-compat", false, "enable gVisor-specific FUSE compatibility behavior (default from $DRIVE9_MOUNT_GVISOR_COMPAT)")
	legacyInterruptibleMutations := fs.Bool("legacy-interruptible-mutations", false, legacyInterruptibleMutationsFlagHelp)
	legacyDirStatFallback := fs.Bool("legacy-dir-stat-fallback", false, "on Lookup stat 404, list parent to support legacy servers without directory stat")
	readDirPrefetch := fs.Bool("readdir-prefetch", false, "prefetch small files after directory reads into the read cache")
	prefetchMaxFiles := fs.Int("readdir-prefetch-max-files", 32, "maximum small files prefetched per directory read")
	prefetchMaxFileBytes := fs.Int64("readdir-prefetch-max-file-bytes", 50_000, "maximum individual file size prefetched by readdir prefetch")
	prefetchMaxBytes := fs.Int64("readdir-prefetch-max-bytes", 1<<20, "maximum aggregate bytes prefetched per directory read")
	prefetchTimeout := fs.Duration("readdir-prefetch-timeout", time.Second, "timeout for one readdir prefetch batch")
	trustProcessLocalEvents := fs.Bool("trust-process-local-events", false, "allow revision-bound GetAttr dir-cache hits using process-local SSE freshness; only safe for single-server/sticky routing or cluster-wide event streams")
	exclusive := fs.Bool("exclusive", true, "single-mount sole-writer mode (default true; pass --exclusive=false for multi-mount shared mode): extends cache TTLs, disables remote SSE, enables readdir prefetch, and skips multi-mount open/create probes (unsafe with concurrent external writers)")
	kernelWritebackCache := fs.Bool("kernel-writeback-cache", false, "opt-in Linux FUSE kernel writeback cache (FUSE_CAP_WRITEBACK_CACHE); requires --exclusive and writeback policy")
	blockCacheDirs := fs.String("block-cache-dirs", "", "optional OS path-list-separated directories (e.g. /nvme0:/nvme1) for striped immutable 4 MiB BlockKey L2 read cache")
	blockCacheVerifyCRC := fs.Bool("block-cache-verify-crc", false, "verify Castagnoli CRC32C checksums on immutable 4 MiB BlockKey L2 read cache files (auto-heals corrupt blocks from object storage)")
	durability := fs.String("durability", string(fuseDurabilityAuto), "write durability: auto, interactive, fsync, close-sync, or write-sync")
	extensions := fs.String("extensions", "", "comma-separated fs extensions in build-up order (core first, each entry wrapping the previous ones; chain assembly is the reverse, core the terminal; default: the full set). e.g. --extensions core for a minimal write-sync fs, or --extensions core,sse,cache,writeback for the durability stack")
	wbSyncWindow := fs.String("writeback-sync-window", "1s", "write-back close staging durability: a duration bounds the power-loss window via a background WAL syncer (default 1s); \"0\"/\"off\" defers all fsyncs to fsync(2)/umount; \"close\" restores fsync-at-close staging (legacy power-loss-safe behavior; see issue #964)")
	var layerRef string
	layerArgIndex := -1
	duplicateLayer := false
	fs.Func("layer", "mount through fs layer view (layer id, name, or tag ref)", func(value string) error {
		if layerArgIndex >= 0 {
			duplicateLayer = true
		}
		layerRef = strings.TrimSpace(value)
		layerArgIndex = len(originalArgs) - len(fs.Args()) - 1
		return nil
	})
	var publishedTools map[string]string
	enableTools := fs.Bool("published-tools", false, "enable local published tool mounts")
	fs.Func("published-tool", "seed an initial tool mount as /path=layer_id (repeatable)", func(value string) error {
		path, layer, ok := strings.Cut(value, "=")
		if !ok || path == "" || layer == "" {
			return fmt.Errorf("expected /path=layer_id")
		}
		if publishedTools == nil {
			publishedTools = make(map[string]string)
		}
		if _, exists := publishedTools[path]; exists {
			return fmt.Errorf("duplicate published tool path %q", path)
		}
		publishedTools[path] = layer
		return nil
	})
	profile := fs.String("profile", "", "mount profile: coding-agent (default), portable, none, extent, interactive, or a ~/.drive9/profiles/<name> file")
	localRoot := fs.String("local-root", "", "local-only overlay storage root (auto-generated for overlay profiles)")
	localizeQuotaMB := fs.Int64("localize-quota-mb", 0, "byte quota in MiB for the local-only overlay on the host disk; local writes past it fail with ENOSPC (0 disables)")
	localizeFreeRatio := fs.Float64("localize-free-ratio", 0.10, "minimum host free-space ratio for the local-only overlay before local writes fail with ENOSPC (0 disables)")
	var localOnlyPatterns stringListFlag
	var localGitignoreAwarePatterns stringListFlag
	var remoteOnlyPatterns stringListFlag
	var extentPatterns stringListFlag
	var unpackArchives stringListFlag
	noAutoUnpack := fs.Bool("no-auto-unpack", false, "disable automatic profile pack restore before mounting")
	fs.Var(&localOnlyPatterns, "local-only", "route matching paths to the local-only overlay unconditionally; adds to profile rules; repeatable; env $DRIVE9_MOUNT_LOCAL_ONLY_PATTERNS uses one pattern per line")
	fs.Var(&localGitignoreAwarePatterns, "local-only-gitignore-aware", "route matching paths to the local-only overlay only when the repository's Git ignore rules also ignore them; adds to profile rules; repeatable; env $DRIVE9_MOUNT_LOCAL_GITIGNORE_AWARE_PATTERNS uses one pattern per line")
	fs.Var(&remoteOnlyPatterns, "remote-only", "force matching paths to remote-persistent storage; overrides local-only routing; repeatable; env $DRIVE9_MOUNT_REMOTE_ONLY_PATTERNS uses one pattern per line")
	fs.Var(&extentPatterns, "extent", "create matching files with content_layout=extent (JuiceFS data plane); repeatable; env $DRIVE9_MOUNT_EXTENT_PATTERNS uses one pattern per line")
	fs.Var(&unpackArchives, "unpack", "restore a drive9 pack archive into --local-root before mounting (repeatable)")
	uploadConcurrency := fs.Int("upload-concurrency", 16, "maximum concurrent background uploads issued by FUSE")
	dirCacheMaxEntries := fs.Int("dir-cache-max-entries", 200000, "maximum entries per directory in namespace cache before complete marking is disabled")
	writeCacheFreeRatio := fs.Float64("write-cache-free-ratio", 0.10, "minimum filesystem free-space ratio before write-back refuses writes with ENOSPC (0 disables)")
	writeCacheSizeMB := fs.Int64("write-cache-size-mb", 1024, "current-process shadow data quota in MiB (default 1024; 0 disables); writes exceeding this return ENOSPC")
	memoryBudgetMB := fs.Int64("memory-budget-mb", 0, "process-wide in-memory budget in MiB covering the read cache, the write-back data cache, per-handle write buffers and the inode table; 0 derives 60% of the cgroup memory limit (disabled when the host has none), -1 disables")
	memoryBudgetMode := fs.String("memory-budget-mode", "enforce", "over-budget behavior: enforce refuses the allocation (caches degrade, writes fail with ENOMEM) or warn admits it and logs")
	commitQueueMaxPending := fs.Int("commit-queue-max-pending", 500, "maximum pending entries in CommitQueue before backpressure")
	writeBackBatchWindow := fs.Duration("writeback-batch-window", 0, "writeback-only small-file batch window (defaults to 50ms under --exclusive with writeback durability, otherwise 0; explicit 0 disables batching)")
	writeBackBatchMaxFiles := fs.Int("writeback-batch-max-files", 64, "maximum files in one writeback batch when enabled")
	writeBackBatchMaxBytes := fs.Int64("writeback-batch-max-bytes", client.MaxBatchWriteBytes, "maximum bytes in one writeback batch when enabled")
	allowOther := fs.Bool("allow-other", false, "allow other users to access mount")
	readOnly := fs.Bool("read-only", false, "mount as read-only")
	debug := fs.Bool("debug", false, "enable FUSE debug logging")
	perfDir := fs.String("perf-dir", "", "enable standard FUSE profiling outputs in this directory")
	perfInterval := fs.Duration("perf-interval", 0, "continuous performance sample interval (default 10s when --perf-dir is set)")
	perfMaxSamples := fs.Int("perf-max-samples", 0, "maximum samples per continuous perf JSONL segment (default 7200 when --perf-dir is set)")
	perfMaxSampleFiles := fs.Int("perf-max-sample-files", 0, "maximum retained continuous perf sample files (default 2 when --perf-dir is set)")
	perfMaxProfileFiles := fs.Int("perf-max-profile-files", 0, "maximum retained CPU and heap profile files per type (default 48 when --perf-dir is set)")
	perfCPUDuration := fs.Duration("perf-cpu-duration", 0, "CPU profile capture window duration (default 30s when --perf-dir is set)")
	perfCPUInterval := fs.Duration("perf-cpu-interval", 0, "periodically capture CPU profiles at this interval; one capture starts immediately when profiling begins (default 10m when --perf-dir is set)")
	perfHeapInterval := fs.Duration("perf-heap-interval", 0, "periodically write heap profiles at this interval (default 10m when --perf-dir is set)")
	perfAddr := fs.String("perf-addr", "", "serve live pprof on this address, e.g. 127.0.0.1:6060")

	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: drive9 mount [flags] [--auth=local|server] [:/remote|s3://bucket/prefix/|gs://bucket/prefix/|az://container/prefix/] <mountpoint>\n\nflags:\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return err
	}
	if duplicateLayer {
		return fmt.Errorf("--layer specified multiple times")
	}
	if flagProvided(fs, "layer") && layerRef == "" {
		return fmt.Errorf("--layer requires a non-empty argument")
	}
	credentialSecrets := []string{*server, *apiKey}
	defer func() {
		if *noPersistCredentials {
			resultErr = redactMountCommandCredentials(resultErr, credentialSecrets...)
		}
	}()
	gvisorCompatGiven := flagProvided(fs, "gvisor-compat")
	if !gvisorCompatGiven {
		*gvisorCompat, err = mountGVisorCompatFromEnv()
		if err != nil {
			return err
		}
	}
	legacyInterruptibleMutationsGiven := flagProvided(fs, "legacy-interruptible-mutations")
	if !legacyInterruptibleMutationsGiven {
		*legacyInterruptibleMutations, err = mountLegacyInterruptibleMutationsFromEnv()
		if err != nil {
			return err
		}
	}

	// Parse positional args: 1-arg = mountpoint; 2-arg = remote mountpoint.
	var remoteRoot, mountPoint string
	var remoteRootDefaulted bool
	var objectLoc *Location
	switch fs.NArg() {
	case 1:
		remoteRoot = "/"
		remoteRootDefaulted = true
		mountPoint = fs.Arg(0)
	case 2:
		src := fs.Arg(0)
		loc, err := Parse(src)
		if err != nil {
			return fmt.Errorf("drive9 mount: %w", err)
		}
		switch loc.Kind {
		case KindObject:
			objectLoc = &loc
			mountPoint = fs.Arg(1)
		case KindDrive9:
			if loc.Context != "" {
				return fmt.Errorf("drive9 mount: context-scoped remote sources (e.g. %s:/path) are not yet supported", loc.Context)
			}
			remoteRoot = loc.Path
			mountPoint = fs.Arg(1)
		default:
			return fmt.Errorf("drive9 mount: first positional argument must be a remote source (e.g. :/path, s3://bucket/prefix/, gs://bucket/prefix/, or az://container/prefix/), got %q", src)
		}
	default:
		fs.Usage()
		os.Exit(2)
	}

	if mountPoint == "" {
		return fmt.Errorf("drive9 mount: empty mountpoint")
	}

	envExtentPatterns, err := consumeMountPolicyPatternsEnv(EnvMountExtentPatterns)
	if err != nil {
		return err
	}
	explicitExtentPatterns := mergeProfileValues(envExtentPatterns, extentPatterns)
	effectiveExtentPatterns := explicitExtentPatterns

	if objectLoc != nil {
		if flagProvided(fs, "read-ahead-kb") {
			return fmt.Errorf("drive9 mount: --read-ahead-kb is only supported with Drive9 FUSE mounts")
		}
		if *enableTools || publishedTools != nil {
			return fmt.Errorf("published tools require a main-view FUSE mount")
		}
		if *noPersistCredentials {
			return fmt.Errorf("drive9 mount: --no-persist-credentials is only supported with Drive9 FUSE mounts")
		}
		if len(effectiveExtentPatterns) > 0 {
			return fmt.Errorf("drive9 mount: --extent is only supported with Drive9 FUSE mounts")
		}
		if gvisorCompatGiven && *gvisorCompat {
			return fmt.Errorf("drive9 mount: --gvisor-compat is only supported with Drive9 FUSE mounts")
		}
		if legacyInterruptibleMutationsGiven && *legacyInterruptibleMutations {
			return fmt.Errorf("drive9 mount: --legacy-interruptible-mutations is only supported with Drive9 FUSE mounts")
		}
		if err := validateObjectMount(runtime.GOOS, *mode, layerRef, *profile); err != nil {
			return err
		}
		var serverVal, apiKeyVal, tokenVal string
		if !authLocal {
			var credErr error
			serverVal, apiKeyVal, tokenVal, credErr = resolveMountCredentials(ResolveCredentials(), *server, *apiKey)
			if credErr != nil {
				return credErr
			}
		}
		envSuperviseOff := strings.EqualFold(strings.TrimSpace(os.Getenv("DRIVE9_MOUNT_SUPERVISE")), "off")
		wantSupervise := !*noSupervise && !envSuperviseOff
		supReq := mountSuperviseStartRequest{
			OriginalArgs:      append([]string(nil), originalArgs...),
			MountPoint:        mountPoint,
			Server:            serverVal,
			APIKey:            apiKeyVal,
			Token:             tokenVal,
			RemoteRoot:        objectLoc.Raw,
			Profile:           "none",
			MountKind:         mountstate.MountKindObject,
			MaxRestarts:       *maxRestarts,
			RestartWindow:     *restartWindow,
			HealthInterval:    *healthInterval,
			HealthTimeout:     *healthTimeout,
			HealthFailures:    *healthFailures,
			StopTimeout:       *stopTimeout,
			RestartBackoffMax: *restartBackoffMax,
			AlertWebhook:      firstNonEmpty(*alertWebhook, os.Getenv("DRIVE9_MOUNT_ALERT_WEBHOOK")),
			AlertFile:         *alertFile,
		}
		if *superviseForeground {
			return runSuperviseForeground(supReq)
		}
		if background && !*foreground {
			if wantSupervise && runtime.GOOS != "windows" {
				return startMountSupervisedBackground(supReq)
			}
			return startMountBackground(mountBackgroundRequest{
				Args:       append([]string(nil), originalArgs...),
				MountPoint: mountPoint,
				Server:     serverVal,
				APIKey:     apiKeyVal,
				Token:      tokenVal,
			})
		}
		return withEnsureCredentialEnv(serverVal, apiKeyVal, tokenVal, func() error {
			return mountObjectStore(objectLoc, mountPoint, *cacheDir, *readOnly, *debug, *supervised, *allowOther)
		})
	}

	envLocalOnlyPatterns, err := consumeMountPolicyPatternsEnv(EnvMountLocalOnlyPatterns)
	if err != nil {
		return err
	}
	envLocalGitignoreAwarePatterns, err := consumeMountPolicyPatternsEnv(EnvMountLocalGitignoreAwarePatterns)
	if err != nil {
		return err
	}
	envRemoteOnlyPatterns, err := consumeMountPolicyPatternsEnv(EnvMountRemoteOnlyPatterns)
	if err != nil {
		return err
	}
	policyEnvArgs := make([]string, 0, len(envExtentPatterns)+len(envLocalOnlyPatterns)+len(envLocalGitignoreAwarePatterns)+len(envRemoteOnlyPatterns))
	for _, pattern := range envExtentPatterns {
		policyEnvArgs = append(policyEnvArgs, "--extent="+pattern)
	}
	for _, pattern := range envLocalOnlyPatterns {
		policyEnvArgs = append(policyEnvArgs, "--local-only="+pattern)
	}
	for _, pattern := range envLocalGitignoreAwarePatterns {
		policyEnvArgs = append(policyEnvArgs, "--local-only-gitignore-aware="+pattern)
	}
	for _, pattern := range envRemoteOnlyPatterns {
		policyEnvArgs = append(policyEnvArgs, "--remote-only="+pattern)
	}
	remoteRoot, err = mountpath.NormalizeRoot(remoteRoot)
	if err != nil {
		return fmt.Errorf("drive9 mount: %w", err)
	}

	mountMode, err := ParseMountMode(*mode)
	if err != nil {
		return err
	}
	lookupRetryCountGiven := flagProvided(fs, "lookup-retry-count")
	lookupRetryTimeoutGiven := flagProvided(fs, "lookup-retry-timeout")
	readCacheTTLGiven := flagProvided(fs, "read-cache-ttl")
	trustProcessLocalEventsGiven := flagProvided(fs, "trust-process-local-events")
	exclusiveGiven := flagProvided(fs, "exclusive")
	readDirPrefetchGiven := flagProvided(fs, "readdir-prefetch")
	prefetchMaxFilesGiven := flagProvided(fs, "readdir-prefetch-max-files")
	prefetchMaxBytesGiven := flagProvided(fs, "readdir-prefetch-max-bytes")
	writeBackBatchWindowGiven := flagProvided(fs, "writeback-batch-window")
	perfDirGiven := flagProvided(fs, "perf-dir")
	perfIntervalGiven := flagProvided(fs, "perf-interval")
	perfMaxSamplesGiven := flagProvided(fs, "perf-max-samples")
	perfMaxSampleFilesGiven := flagProvided(fs, "perf-max-sample-files")
	perfMaxProfileFilesGiven := flagProvided(fs, "perf-max-profile-files")
	perfCPUDurationGiven := flagProvided(fs, "perf-cpu-duration")
	perfCPUIntervalGiven := flagProvided(fs, "perf-cpu-interval")
	perfHeapIntervalGiven := flagProvided(fs, "perf-heap-interval")
	perfAddrGiven := flagProvided(fs, "perf-addr")
	if err := validateLookupRetryFlags(*lookupRetryCount, *lookupRetryTimeout, lookupRetryCountGiven, lookupRetryTimeoutGiven); err != nil {
		return err
	}
	var readAheadKB *uint32
	if flagProvided(fs, "read-ahead-kb") {
		n, err := strconv.ParseUint(*readAhead, 10, 32)
		if err != nil {
			return fmt.Errorf("drive9 mount: --read-ahead-kb must be a non-negative 32-bit integer")
		}
		if runtime.GOOS == "linux" {
			pageKB := uint64(os.Getpagesize() / 1024)
			if n%pageKB != 0 {
				return fmt.Errorf("drive9 mount: --read-ahead-kb must be a multiple of the kernel page size (%d KiB)", pageKB)
			}
		}
		kb := uint32(n)
		readAheadKB = &kb
	}
	if *readConcurrency <= 0 {
		return fmt.Errorf("drive9 mount: --read-concurrency must be > 0")
	}
	if *parallelReadConcurrency <= 0 {
		return fmt.Errorf("drive9 mount: --parallel-read-concurrency must be > 0")
	}
	if *parallelReadBlockSize <= 0 {
		return fmt.Errorf("drive9 mount: --parallel-read-block-size-mb must be > 0")
	}
	if *uploadConcurrency <= 0 {
		return fmt.Errorf("drive9 mount: --upload-concurrency must be > 0")
	}
	if *dirCacheMaxEntries <= 0 {
		return fmt.Errorf("drive9 mount: --dir-cache-max-entries must be > 0")
	}
	if *commitQueueMaxPending <= 0 {
		return fmt.Errorf("drive9 mount: --commit-queue-max-pending must be > 0")
	}
	if *writeBackBatchWindow < 0 {
		return fmt.Errorf("drive9 mount: --writeback-batch-window must be >= 0")
	}
	if *writeBackBatchMaxFiles < 0 {
		return fmt.Errorf("drive9 mount: --writeback-batch-max-files must be >= 0")
	}
	if *writeBackBatchMaxBytes < 0 {
		return fmt.Errorf("drive9 mount: --writeback-batch-max-bytes must be >= 0")
	}
	if err := validateReadDirPrefetchFlags(*prefetchMaxFiles, *prefetchMaxFileBytes, *prefetchMaxBytes, *prefetchTimeout); err != nil {
		return err
	}
	if perfDirGiven && strings.TrimSpace(*perfDir) == "" {
		return fmt.Errorf("drive9 mount: --perf-dir must not be empty")
	}
	if perfAddrGiven && strings.TrimSpace(*perfAddr) == "" {
		return fmt.Errorf("drive9 mount: --perf-addr must not be empty")
	}
	effectivePerfCPUDuration := *perfCPUDuration
	effectivePerfCPUInterval := *perfCPUInterval
	effectivePerfHeapInterval := *perfHeapInterval
	if perfDirGiven {
		if !perfCPUDurationGiven {
			effectivePerfCPUDuration = defaultMountPerfCPUDuration
		}
		if !perfCPUIntervalGiven {
			effectivePerfCPUInterval = defaultMountPerfCPUInterval
		}
		if !perfHeapIntervalGiven {
			effectivePerfHeapInterval = defaultMountPerfHeapInterval
		}
	}
	if err := validateMountPerfFlags(mountPerfFlagValidation{
		perfDirGiven:             perfDirGiven,
		perfInterval:             *perfInterval,
		perfMaxSamples:           *perfMaxSamples,
		perfMaxSampleFiles:       *perfMaxSampleFiles,
		perfMaxProfileFiles:      *perfMaxProfileFiles,
		perfCPUDuration:          effectivePerfCPUDuration,
		perfCPUInterval:          effectivePerfCPUInterval,
		perfHeapInterval:         effectivePerfHeapInterval,
		perfIntervalGiven:        perfIntervalGiven,
		perfMaxSamplesGiven:      perfMaxSamplesGiven,
		perfMaxSampleFilesGiven:  perfMaxSampleFilesGiven,
		perfMaxProfileFilesGiven: perfMaxProfileFilesGiven,
		perfCPUDurationGiven:     perfCPUDurationGiven,
		perfCPUIntervalGiven:     perfCPUIntervalGiven,
		perfHeapIntervalGiven:    perfHeapIntervalGiven,
		perfAddrGiven:            perfAddrGiven,
	}); err != nil {
		return err
	}
	var profileHeap, profileDir, perfJSONL, pprofAddr string
	applyMountPerfDirDefaults(*perfDir, *perfAddr, &profileHeap, &profileDir, &perfJSONL, &pprofAddr)
	profileGiven := flagProvided(fs, "profile")
	resolved := ResolveMountMode(mountMode, runtime.GOOS, exec.LookPath)
	if *enableTools && publishedTools == nil {
		publishedTools = make(map[string]string)
	}
	if publishedTools != nil && (resolved != MountModeFUSE || runtime.GOOS == "windows" || layerRef != "") {
		return fmt.Errorf("published tools require a main-view FUSE mount on Unix")
	}
	fmt.Fprintf(os.Stderr, "drive9: mount mode: %s\n", resolved)
	if *noPersistCredentials && resolved != MountModeFUSE {
		return fmt.Errorf("drive9 mount: --no-persist-credentials is only supported with Drive9 FUSE mounts")
	}
	if len(effectiveExtentPatterns) > 0 && resolved != MountModeFUSE {
		return fmt.Errorf("drive9 mount: --extent is only supported with Drive9 FUSE mounts")
	}
	if err := validateMountPolicyPatterns(effectiveExtentPatterns); err != nil {
		return err
	}
	if *directMountStrict && resolved == MountModeWebDAV {
		return fmt.Errorf("drive9 mount: --direct-mount-strict is not supported with WebDAV mode")
	}
	if *directMountStrict && runtime.GOOS != "linux" {
		return fmt.Errorf("drive9 mount: --direct-mount-strict is only supported on Linux")
	}
	var profileCfg profileConfig
	if !profileGiven && resolved == MountModeWebDAV {
		profileCfg = builtinNoneProfile()
	} else {
		var err error
		profileCfg, err = loadProfileConfig(*profile)
		if err != nil {
			return err
		}
	}
	*profile = profileCfg.Name
	if err := validateMountPolicyPatterns(profileCfg.ExtentPatterns); err != nil {
		return err
	}
	effectiveExtentPatterns = mergeProfileValues(profileCfg.ExtentPatterns, effectiveExtentPatterns)
	effectiveLocalOnlyPatterns := mergeProfileValues(profileCfg.LocalOnlyPatterns, envLocalOnlyPatterns, localOnlyPatterns)
	effectiveLocalGitignoreAwarePatterns := mergeProfileValues(profileCfg.LocalGitignoreAwarePatterns, envLocalGitignoreAwarePatterns, localGitignoreAwarePatterns)
	effectiveRemoteOnlyPatterns := mergeProfileValues(profileCfg.RemoteOnlyPatterns, envRemoteOnlyPatterns, remoteOnlyPatterns)
	effectivePackPaths := mergeProfileValues(profileCfg.PackPaths)
	normalizedLocalRoot := strings.TrimSpace(*localRoot)
	syncModeVal, writePolicyVal, err := parseFuseDurability(*durability)
	if err != nil {
		return err
	}
	wbLazyStaging, wbSyncWindowDur, err := parseWritebackSyncWindow(*wbSyncWindow)
	if err != nil {
		return err
	}
	if wbLazyStaging && writePolicyVal != fuseWritePolicyWriteBack {
		// close-sync/write-sync pay synchronous durability at every
		// write/close; lazy staging is meaningless there. Downgrade to the
		// legacy flag value instead of erroring, so default-argument mounts
		// of the strict tiers keep working (issue #964).
		wbLazyStaging, wbSyncWindowDur = false, 0
	}
	if *writeBackBatchWindow > 0 && writePolicyVal != fuseWritePolicyWriteBack {
		return fmt.Errorf("drive9 mount: --writeback-batch-window requires --durability auto, interactive, or fsync")
	}
	if *readCacheMaxFile <= 0 {
		return fmt.Errorf("drive9 mount: --read-cache-max-file-mb must be > 0")
	}
	normalizedReadCacheTTL, err := readCacheTTLFlagValue(readCacheTTLGiven, *readCacheTTL)
	if err != nil {
		return err
	}
	if *diskReadCacheSize <= 0 {
		return fmt.Errorf("drive9 mount: --disk-read-cache-size-mb must be > 0")
	}
	if *diskReadCacheFreeRatio <= 0 || *diskReadCacheFreeRatio >= 1 {
		return fmt.Errorf("drive9 mount: --disk-read-cache-free-ratio must be > 0 and < 1")
	}
	if *writeCacheFreeRatio < 0 || *writeCacheFreeRatio >= 1 {
		return fmt.Errorf("drive9 mount: --write-cache-free-ratio must be >= 0 and < 1")
	}
	if *writeCacheSizeMB < 0 {
		return fmt.Errorf("drive9 mount: --write-cache-size-mb must be >= 0")
	}
	if *memoryBudgetMB < -1 {
		return fmt.Errorf("drive9 mount: --memory-budget-mb must be -1 (disabled), 0 (derive from the cgroup limit), or a positive MiB value")
	}
	memoryBudgetModeVal, err := membudget.ParseMode(strings.TrimSpace(*memoryBudgetMode))
	if err != nil {
		return fmt.Errorf("drive9 mount: --memory-budget-mode: %w", err)
	}
	if *memoryBudgetMB > 0 && *memoryBudgetMB<<20 < 16<<20 {
		return fmt.Errorf("drive9 mount: --memory-budget-mb must be at least 16 MiB when set")
	}
	if *localizeQuotaMB < 0 {
		return fmt.Errorf("drive9 mount: --localize-quota-mb must be >= 0")
	}
	if math.IsNaN(*localizeFreeRatio) || *localizeFreeRatio < 0 || *localizeFreeRatio >= 1 {
		return fmt.Errorf("drive9 mount: --localize-free-ratio must be >= 0 and < 1")
	}
	// Map CLI 0 → -1 sentinel so MountOptions.setDefaults() knows the user
	// explicitly disabled the guard rather than left it unset.
	normalizedWriteCacheSizeMB := *writeCacheSizeMB
	if normalizedWriteCacheSizeMB == 0 {
		normalizedWriteCacheSizeMB = -1
	}
	normalizedWriteCacheFreeRatio := *writeCacheFreeRatio
	if normalizedWriteCacheFreeRatio == 0 {
		normalizedWriteCacheFreeRatio = -1
	}
	normalizedLookupRetryCount := lookupRetryCountFlagValue(lookupRetryCountGiven, *lookupRetryCount)
	normalizedLookupRetryTimeout := durationFlagValue(fs, "lookup-retry-timeout", *lookupRetryTimeout)
	normalizedDirTTL := durationFlagValue(fs, "dir-ttl", *dirTTL)
	normalizedAttrTTL := durationFlagValue(fs, "attr-ttl", *attrTTL)
	normalizedEntryTTL := durationFlagValue(fs, "entry-ttl", *entryTTL)

	serverGiven, apiKeyGiven := flagProvided(fs, "server"), flagProvided(fs, "api-key")
	if err := rejectEmptyFlag("server", *server, serverGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("api-key", *apiKey, apiKeyGiven); err != nil {
		return err
	}

	overlayProfile := profileAllowsOverlay(profileCfg.Name)
	if overlayProfile && resolved != MountModeFUSE {
		return fmt.Errorf("drive9 mount: --profile=%s requires --mode=fuse", profileCfg.Name)
	}
	if resolved == MountModeWebDAV && *readOnly {
		return fmt.Errorf("drive9 mount: --read-only is not supported with WebDAV mode")
	}
	if resolved == MountModeWebDAV && gvisorCompatGiven && *gvisorCompat {
		return fmt.Errorf("drive9 mount: --gvisor-compat is only supported with --mode=fuse")
	}
	if resolved == MountModeWebDAV && legacyInterruptibleMutationsGiven && *legacyInterruptibleMutations {
		return fmt.Errorf("drive9 mount: --legacy-interruptible-mutations is only supported with --mode=fuse")
	}
	if resolved == MountModeWebDAV && trustProcessLocalEventsGiven {
		return fmt.Errorf("drive9 mount: --trust-process-local-events is only supported with --mode=fuse")
	}
	if resolved == MountModeWebDAV && exclusiveGiven {
		return fmt.Errorf("drive9 mount: --exclusive is only supported with --mode=fuse")
	}
	if *kernelWritebackCache {
		if resolved == MountModeWebDAV {
			return fmt.Errorf("drive9 mount: --kernel-writeback-cache is only supported with --mode=fuse")
		}
		if !*exclusive {
			return fmt.Errorf("drive9 mount: --kernel-writeback-cache requires --exclusive")
		}
	}
	if resolved == MountModeWebDAV && readAheadKB != nil {
		return fmt.Errorf("drive9 mount: --read-ahead-kb is only supported with --mode=fuse")
	}
	if resolved == MountModeWebDAV && readCacheTTLGiven {
		return fmt.Errorf("drive9 mount: --read-cache-ttl is only supported with --mode=fuse")
	}
	if resolved == MountModeWebDAV && *durability != string(fuseDurabilityAuto) {
		return fmt.Errorf("--durability is only supported with --mode=fuse; WebDAV mounts always use their native write behavior")
	}
	if resolved == MountModeWebDAV && perfDirGiven {
		return fmt.Errorf("--perf-dir is only supported with --mode=fuse")
	}
	if resolved == MountModeWebDAV && layerRef != "" {
		return fmt.Errorf("drive9 mount: --layer is only supported with --mode=fuse")
	}

	resolvedCredentials := ResolveCredentials()
	credentialSecrets = append(credentialSecrets,
		resolvedCredentials.Server, resolvedCredentials.APIKey, resolvedCredentials.Token)
	serverVal, apiKeyVal, tokenVal, err := resolveMountCredentials(resolvedCredentials, *server, *apiKey)
	if err != nil {
		return err
	}
	credentialSecrets = append(credentialSecrets, serverVal, apiKeyVal, tokenVal)
	*server, *apiKey = serverVal, apiKeyVal
	token := tokenVal

	if len(unpackArchives) > 0 {
		if resolved != MountModeFUSE {
			return fmt.Errorf("drive9 mount: --unpack is only supported with --mode=fuse")
		}
		if !overlayProfile {
			return fmt.Errorf("drive9 mount: --unpack requires an overlay profile")
		}
	}

	autoUnpack := overlayProfile && len(effectivePackPaths) > 0 && !*noAutoUnpack
	// The root FUSE worker checks migration as part of bootstrap (or its
	// legacy status warm-up) before opening the switch journal. Launchers
	// never need a connection for this path.
	bootstrapMain := resolved == MountModeFUSE && runtime.GOOS != "windows" && *exclusive &&
		tokenVal == "" && layerRef == "" && remoteRoot == "/" && !autoUnpack &&
		len(unpackArchives) == 0 && publishedTools == nil && len(parseExtensionsFlag(*extensions)) == 0
	if !bootstrapMain && (resolved == MountModeFUSE || resolved == MountModeWebDAV) {
		if err := refuseMigratedSourceMount(context.Background(), serverVal, apiKeyVal, tokenVal); err != nil {
			return err
		}
	}

	envSuperviseOff := strings.EqualFold(strings.TrimSpace(os.Getenv("DRIVE9_MOUNT_SUPERVISE")), "off")
	wantSupervise := !*noSupervise && !envSuperviseOff
	supervising := *superviseForeground || (background && !*foreground && wantSupervise && runtime.GOOS != "windows")
	needDefaultRoot := normalizedLocalRoot == "" && overlayProfile && resolved == MountModeFUSE
	var archiveClient *client.Client
	if autoUnpack || len(unpackArchives) > 0 || ((supervising || needDefaultRoot) && layerRef != "") {
		if token != "" {
			archiveClient = client.NewWithToken(serverVal, token)
		} else {
			archiveClient = client.New(serverVal, apiKeyVal)
		}
		if layerRef != "" {
			lookupCtx, cancelLookup := context.WithTimeout(context.Background(), defaultMountBackgroundReadyTimeout)
			info, err := archiveClient.GetLayer(lookupCtx, layerRef)
			cancelLookup()
			if err != nil {
				return classifyMountLayerLookupError(layerRef, err)
			}
			archiveClient, err = archiveClient.WithView(client.ViewBinding{LayerID: info.LayerID})
			if err != nil {
				return mountLayerConfigError("invalid layer view", err)
			}
			_, remoteRoot, err = mountpath.LayerRoots(info.BaseRootPath, remoteRoot, remoteRootDefaulted)
			if err != nil {
				return mountLayerConfigError("invalid layer mount root", err)
			}
			// Pin child processes to the same layer as the supervisor and archive.
			if strings.HasPrefix(originalArgs[layerArgIndex], "-layer=") || strings.HasPrefix(originalArgs[layerArgIndex], "--layer=") {
				originalArgs[layerArgIndex] = "--layer=" + info.LayerID
			} else {
				originalArgs[layerArgIndex] = info.LayerID
			}
			layerRef = info.LayerID
			remoteRootDefaulted = false
		}
	}
	if needDefaultRoot {
		normalizedLocalRoot, err = defaultMountLocalRoot(*server, remoteRoot, mountCredentialCacheKey(apiKeyVal, tokenVal))
		if err != nil {
			return err
		}
	}
	if err := validateMountProfileFlags(profileCfg.Name, normalizedLocalRoot, effectiveLocalOnlyPatterns, effectiveLocalGitignoreAwarePatterns, effectiveRemoteOnlyPatterns, effectivePackPaths); err != nil {
		return err
	}
	packLocalRoot := normalizedLocalRoot
	if layerRef != "" && archiveClient != nil {
		packLocalRoot, err = mountstate.LayerLocalRoot(normalizedLocalRoot, layerRef)
		if err != nil {
			return err
		}
	}
	if runtime.GOOS == "windows" && resolved == MountModeFUSE && len(unpackArchives) == 0 && !autoUnpack {
		return mountFuse(&mountFuseOptions{
			MountPoint:                   mountPoint,
			RemoteRoot:                   remoteRoot,
			RemoteRootDefaulted:          remoteRootDefaulted,
			Profile:                      profileCfg.Name,
			LayerRef:                     layerRef,
			LocalRoot:                    normalizedLocalRoot,
			LocalOnlyPatterns:            append([]string(nil), effectiveLocalOnlyPatterns...),
			LocalGitignoreAwarePatterns:  append([]string(nil), effectiveLocalGitignoreAwarePatterns...),
			RemoteOnlyPatterns:           append([]string(nil), effectiveRemoteOnlyPatterns...),
			PackPaths:                    append([]string(nil), effectivePackPaths...),
			ExtentPaths:                  append([]string(nil), effectiveExtentPatterns...),
			ReadOnly:                     *readOnly,
			Debug:                        *debug,
			GVisorCompat:                 *gvisorCompat,
			LegacyInterruptibleMutations: *legacyInterruptibleMutations,
			OmitProcessStateCredentials:  *noPersistCredentials,
		})
	}

	if *noPersistCredentials && (*superviseForeground || background && !*foreground && wantSupervise) {
		return fmt.Errorf("drive9 mount: --no-persist-credentials requires --foreground or --no-supervise")
	}
	// Add the environment snapshot only after pinning the layer in the parsed arguments.
	replayArgs := append(policyEnvArgs, originalArgs...)
	if *superviseForeground {
		// This process becomes the supervisor (blocks).
		return runSuperviseForeground(mountSuperviseStartRequest{
			OriginalArgs:      append([]string(nil), replayArgs...),
			MountPoint:        mountPoint,
			Server:            serverVal,
			APIKey:            apiKeyVal,
			Token:             tokenVal,
			RemoteRoot:        remoteRoot,
			Profile:           profileCfg.Name,
			LocalRoot:         normalizedLocalRoot,
			LayerID:           layerRef,
			LayerReadOnly:     layerRef != "" && *readOnly,
			RecoverLayerLease: *recoverLease,
			PackPaths:         append([]string(nil), effectivePackPaths...),
			MaxRestarts:       *maxRestarts,
			RestartWindow:     *restartWindow,
			HealthInterval:    *healthInterval,
			HealthTimeout:     *healthTimeout,
			HealthFailures:    *healthFailures,
			StopTimeout:       *stopTimeout,
			RestartBackoffMax: *restartBackoffMax,
			AlertWebhook:      firstNonEmpty(*alertWebhook, os.Getenv("DRIVE9_MOUNT_ALERT_WEBHOOK")),
			AlertFile:         *alertFile,
		})
	}
	if background && !*foreground {
		if wantSupervise && resolved == MountModeFUSE && runtime.GOOS != "windows" {
			return startMountSupervisedBackground(mountSuperviseStartRequest{
				OriginalArgs:      append([]string(nil), replayArgs...),
				MountPoint:        mountPoint,
				Server:            serverVal,
				APIKey:            apiKeyVal,
				Token:             tokenVal,
				RemoteRoot:        remoteRoot,
				Profile:           profileCfg.Name,
				LocalRoot:         normalizedLocalRoot,
				LayerID:           layerRef,
				LayerReadOnly:     layerRef != "" && *readOnly,
				RecoverLayerLease: *recoverLease,
				PackPaths:         append([]string(nil), effectivePackPaths...),
				MaxRestarts:       *maxRestarts,
				RestartWindow:     *restartWindow,
				HealthInterval:    *healthInterval,
				HealthTimeout:     *healthTimeout,
				HealthFailures:    *healthFailures,
				StopTimeout:       *stopTimeout,
				RestartBackoffMax: *restartBackoffMax,
				AlertWebhook:      firstNonEmpty(*alertWebhook, os.Getenv("DRIVE9_MOUNT_ALERT_WEBHOOK")),
				AlertFile:         *alertFile,
			})
		}
		return startMountBackground(mountBackgroundRequest{
			ReadyPipe:  resolved == MountModeFUSE,
			Args:       append([]string(nil), replayArgs...),
			MountPoint: mountPoint,
			Server:     serverVal,
			APIKey:     apiKeyVal,
			Token:      tokenVal,
		})
	}
	_ = supervised // used via flag for worker process; passed through argv by supervisor

	// WebDAV path: create client, start local WebDAV server, invoke mount_webdav.
	if resolved == MountModeWebDAV {
		var c *client.Client
		if token != "" {
			c = client.NewWithToken(*server, token)
		} else {
			c = client.New(*server, *apiKey)
		}
		warmCtx, warmCancel := context.WithTimeout(context.Background(), fsClientWarmTimeout)
		c.Warm(warmCtx)
		warmCancel()

		// Validate remote root exists and is a directory.
		if err := validateRemoteRoot(c, remoteRoot); err != nil {
			return err
		}

		return webdavMount(c, mountPoint, remoteRoot)
	}

	if autoUnpack || len(unpackArchives) > 0 {
		if autoUnpack {
			archivePath, err := mountPackArchivePath(remoteRoot, profileCfg.Name, layerRef)
			if err != nil {
				return err
			}
			if _, err := unpackRemoteArchiveIfExists(context.Background(), archiveClient, archivePath, unpackOptions{
				LocalRoot: packLocalRoot,
				Replace:   true,
			}); err != nil {
				return fmt.Errorf("drive9 mount: auto-unpack :%s: %w", archivePath, err)
			}
		}
		for _, archiveArg := range unpackArchives {
			archiveClient, archivePath, err := clientForRemoteArchiveArg(archiveClient, archiveArg)
			if err != nil {
				return err
			}
			if err := unpackRemoteArchive(context.Background(), archiveClient, archivePath, unpackOptions{
				LocalRoot: packLocalRoot,
				Replace:   true,
			}); err != nil {
				return fmt.Errorf("drive9 mount: unpack %s: %w", archiveArg, err)
			}
		}
	}

	if runtime.GOOS == "windows" && resolved == MountModeFUSE {
		return mountFuse(&mountFuseOptions{
			MountPoint:                   mountPoint,
			RemoteRoot:                   remoteRoot,
			RemoteRootDefaulted:          remoteRootDefaulted,
			Profile:                      profileCfg.Name,
			LayerRef:                     layerRef,
			LocalRoot:                    normalizedLocalRoot,
			LocalOnlyPatterns:            append([]string(nil), effectiveLocalOnlyPatterns...),
			LocalGitignoreAwarePatterns:  append([]string(nil), effectiveLocalGitignoreAwarePatterns...),
			RemoteOnlyPatterns:           append([]string(nil), effectiveRemoteOnlyPatterns...),
			PackPaths:                    append([]string(nil), effectivePackPaths...),
			ExtentPaths:                  append([]string(nil), effectiveExtentPatterns...),
			ReadOnly:                     *readOnly,
			Debug:                        *debug,
			GVisorCompat:                 *gvisorCompat,
			LegacyInterruptibleMutations: *legacyInterruptibleMutations,
		})
	}

	effectiveReadDirPrefetch := *readDirPrefetch
	effectivePrefetchMaxFiles := *prefetchMaxFiles
	effectivePrefetchMaxBytes := *prefetchMaxBytes
	effectiveWriteBackBatchWindow := *writeBackBatchWindow
	if *exclusive {
		if !*supervised {
			fmt.Fprintf(os.Stderr, "drive9: exclusive single-mount mode enabled (assumes no concurrent external writers)\n")
		}
		if !readDirPrefetchGiven {
			effectiveReadDirPrefetch = true
		}
		if !prefetchMaxFilesGiven {
			effectivePrefetchMaxFiles = 128
		}
		if !prefetchMaxBytesGiven {
			effectivePrefetchMaxBytes = 4 << 20
		}
		if !writeBackBatchWindowGiven && writePolicyVal == fuseWritePolicyWriteBack {
			effectiveWriteBackBatchWindow = 50 * time.Millisecond
		}
	}

	// FUSE path (existing behavior).
	opts := &mountFuseOptions{
		BootstrapMain:                bootstrapMain,
		PublishedTools:               publishedTools,
		Server:                       *server,
		APIKey:                       *apiKey,
		Token:                        token,
		MountPoint:                   mountPoint,
		RemoteRoot:                   remoteRoot,
		RemoteRootDefaulted:          remoteRootDefaulted,
		CacheDir:                     *cacheDir,
		CacheSize:                    int64(*cacheSize) << 20,
		ReadCacheMaxFileBytes:        *readCacheMaxFile << 20,
		ReadCacheTTL:                 normalizedReadCacheTTL,
		DiskReadCacheSize:            *diskReadCacheSize << 20,
		ExtentCacheSize:              *extentCacheSizeMB << 20,
		DiskReadCacheFreeRatio:       *diskReadCacheFreeRatio,
		DirTTL:                       normalizedDirTTL,
		AttrTTL:                      normalizedAttrTTL,
		EntryTTL:                     normalizedEntryTTL,
		FlushDebounce:                *flushDebounce,
		LookupRetryCount:             normalizedLookupRetryCount,
		LookupRetryTimeout:           normalizedLookupRetryTimeout,
		LegacyDirStatFallback:        *legacyDirStatFallback,
		ReadDirPrefetch:              effectiveReadDirPrefetch,
		PrefetchMaxFiles:             effectivePrefetchMaxFiles,
		PrefetchMaxFileBytes:         *prefetchMaxFileBytes,
		PrefetchMaxBytes:             effectivePrefetchMaxBytes,
		PrefetchTimeout:              *prefetchTimeout,
		TrustLocalEvents:             *trustProcessLocalEvents,
		Exclusive:                    *exclusive,
		KernelWritebackCache:         *kernelWritebackCache,
		BlockCacheDirs:               filepath.SplitList(*blockCacheDirs),
		BlockCacheVerifyCRC:          *blockCacheVerifyCRC,
		SyncMode:                     syncModeVal,
		WritePolicy:                  writePolicyVal,
		Extensions:                   parseExtensionsFlag(*extensions),
		WritebackLazyStaging:         wbLazyStaging,
		WritebackSyncWindow:          wbSyncWindowDur,
		Profile:                      profileCfg.Name,
		LayerRef:                     layerRef,
		LocalRoot:                    normalizedLocalRoot,
		LocalOnlyPatterns:            append([]string(nil), effectiveLocalOnlyPatterns...),
		LocalGitignoreAwarePatterns:  append([]string(nil), effectiveLocalGitignoreAwarePatterns...),
		RemoteOnlyPatterns:           append([]string(nil), effectiveRemoteOnlyPatterns...),
		PackPaths:                    append([]string(nil), effectivePackPaths...),
		ExtentPaths:                  append([]string(nil), effectiveExtentPatterns...),
		UploadConcurrency:            *uploadConcurrency,
		DirCacheMaxEntries:           *dirCacheMaxEntries,
		CommitQueueMaxPending:        *commitQueueMaxPending,
		WriteBackBatchWindow:         effectiveWriteBackBatchWindow,
		WriteBackBatchMaxFiles:       *writeBackBatchMaxFiles,
		WriteBackBatchMaxBytes:       *writeBackBatchMaxBytes,
		WriteCacheFreeRatio:          normalizedWriteCacheFreeRatio,
		WriteCacheSizeMB:             normalizedWriteCacheSizeMB,
		MemoryBudget:                 *memoryBudgetMB << 20,
		MemoryBudgetMode:             string(memoryBudgetModeVal),
		LocalizeQuotaBytes:           *localizeQuotaMB << 20,
		LocalizeFreeRatio:            *localizeFreeRatio,
		ReadAheadKB:                  readAheadKB,
		ReadConcurrency:              *readConcurrency,
		ParallelReadConcurrency:      *parallelReadConcurrency,
		ParallelReadBlockSize:        *parallelReadBlockSize << 20,
		SyncRead:                     *syncRead,
		DirectMountStrict:            *directMountStrict,
		GVisorCompat:                 *gvisorCompat,
		LegacyInterruptibleMutations: *legacyInterruptibleMutations,
		AllowOther:                   *allowOther,
		ReadOnly:                     *readOnly,
		Debug:                        *debug,
		ProfileCPUDuration:           effectivePerfCPUDuration,
		ProfileCPUInterval:           effectivePerfCPUInterval,
		ProfileHeap:                  profileHeap,
		ProfileDir:                   profileDir,
		ProfileHeapInterval:          effectivePerfHeapInterval,
		PprofAddr:                    pprofAddr,
		PerfSamplesPath:              perfJSONL,
		PerfSampleInterval:           *perfInterval,
		PerfMaxSamples:               *perfMaxSamples,
		PerfMaxSampleFiles:           *perfMaxSampleFiles,
		PerfMaxProfileFiles:          *perfMaxProfileFiles,
		Supervised:                   *supervised,
		OmitProcessStateCredentials:  *noPersistCredentials,
		DefaultOwner:                 strings.TrimSpace(*defaultOwner),
	}

	return mountFuse(opts)
}

func redactMountCommandCredentials(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	message := err.Error()
	for _, secret := range secrets {
		if secret != "" {
			message = strings.ReplaceAll(message, secret, "<redacted>")
		}
	}
	if message == err.Error() {
		return err
	}
	return mountCommandRedactedError{message: message, cause: err}
}

type mountCommandRedactedError struct {
	message string
	cause   error
}

func (e mountCommandRedactedError) Error() string { return e.message }
func (e mountCommandRedactedError) Unwrap() error { return e.cause }

func (e mountCommandRedactedError) ExitCode() int {
	type exitCoder interface{ ExitCode() int }
	var code exitCoder
	if errors.As(e.cause, &code) {
		return code.ExitCode()
	}
	return 1
}

type mountSuperviseStartRequest struct {
	LayerID           string
	LayerReadOnly     bool
	RecoverLayerLease bool
	OriginalArgs      []string
	MountPoint        string
	Server            string
	APIKey            string
	Token             string
	RemoteRoot        string
	Profile           string
	MountKind         string
	LocalRoot         string
	PackPaths         []string
	MaxRestarts       int
	RestartWindow     time.Duration
	HealthInterval    time.Duration
	HealthTimeout     time.Duration
	HealthFailures    int
	StopTimeout       time.Duration
	RestartBackoffMax time.Duration
	AlertWebhook      string
	AlertFile         string
}

func sanitizedMountArgs(args []string) []string {
	return stripBackgroundOnlyCredentialArgs(args)
}

func workerArgsForSupervise(args []string) []string {
	// Build: mount --foreground --supervised <sanitized original args without duplicate flags>
	out := []string{"mount", "--foreground", "--supervised"}
	cleaned := stripBackgroundOnlyCredentialArgs(args)
	// Drop --foreground / --supervise-foreground / --no-supervise if present in cleaned.
	for i := 0; i < len(cleaned); i++ {
		a := cleaned[i]
		switch {
		case a == "--foreground" || a == "--supervise-foreground" || a == "--recover-layer-lease" || a == "--no-supervise" || a == "--supervised":
			continue
		case strings.HasPrefix(a, "--foreground=") || strings.HasPrefix(a, "--supervise-foreground=") ||
			strings.HasPrefix(a, "--recover-layer-lease=") || strings.HasPrefix(a, "--no-supervise=") || strings.HasPrefix(a, "--supervised="):
			continue
		default:
			out = append(out, a)
		}
	}
	return out
}

func superviseCommandArgs(req mountSuperviseStartRequest, logPath string) ([]string, error) {
	sanitized, err := json.Marshal(sanitizedMountArgs(req.OriginalArgs))
	if err != nil {
		return nil, err
	}
	out := []string{
		"mount", "supervise",
		"--mountpoint", req.MountPoint,
		"--log", logPath,
		"--max-restarts", fmt.Sprintf("%d", req.MaxRestarts),
		"--restart-window", req.RestartWindow.String(),
		"--health-interval", req.HealthInterval.String(),
		"--health-timeout", req.HealthTimeout.String(),
		"--health-failures", fmt.Sprintf("%d", req.HealthFailures),
		"--stop-timeout", req.StopTimeout.String(),
		"--restart-backoff-max", req.RestartBackoffMax.String(),
		"--server", req.Server,
		"--remote-root", req.RemoteRoot,
		"--profile", req.Profile,
		"--local-root-meta", req.LocalRoot,
		"--sanitized-args-json", string(sanitized),
	}
	if req.LayerID != "" {
		out = append(out, "--layer-id-meta", req.LayerID)
		if req.RecoverLayerLease && !req.LayerReadOnly {
			out = append(out, "--recover-layer-lease")
		}
		if req.LayerReadOnly {
			out = append(out, "--layer-read-only-meta")
		}
	}
	if req.MountKind != "" {
		out = append(out, "--mount-kind", req.MountKind)
	}
	if len(req.PackPaths) > 0 {
		packJSON, err := json.Marshal(req.PackPaths)
		if err != nil {
			return nil, err
		}
		out = append(out, "--pack-paths-json", string(packJSON))
	}
	if req.AlertWebhook != "" {
		out = append(out, "--alert-webhook", req.AlertWebhook)
	}
	if req.AlertFile != "" {
		out = append(out, "--alert-file", req.AlertFile)
	}
	out = append(out, workerArgsForSupervise(req.OriginalArgs)...)
	return out, nil
}

func startMountSupervisedBackgroundImpl(req mountSuperviseStartRequest) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("drive9 mount: locate executable: %w", err)
	}
	logPath, logFile, err := openMountBackgroundLog(req.MountPoint)
	if err != nil {
		return err
	}
	defer func() { _ = logFile.Close() }()

	supArgs, err := superviseCommandArgs(req, logPath)
	if err != nil {
		return err
	}
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return fmt.Errorf("drive9 mount: open %s: %w", os.DevNull, err)
	}
	defer func() { _ = devNull.Close() }()

	cmd := exec.Command(exe, supArgs...)
	cmd.Env = mountBackgroundEnv(os.Environ(), mountBackgroundRequest{
		Server: req.Server,
		APIKey: req.APIKey,
		Token:  req.Token,
	})
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	// Detach supervisor session for background mode only.
	configureMountBackgroundCommand(cmd)
	ready, err := mountstate.StartWithReady(cmd, req.MountKind == "" || req.MountKind == mountstate.MountKindFUSE)
	if err != nil {
		return fmt.Errorf("drive9 mount: start supervised mount: %w", err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	if err := waitForSupervisedMountReady(req.MountPoint, cmd.Process, waitCh, logPath, defaultMountBackgroundReadyTimeout, ready); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "drive9: mount supervised in background (supervisor pid: %d, log: %s)\n", cmd.Process.Pid, logPath)
	fmt.Fprintf(os.Stderr, "drive9: unmount with `drive9 umount %s`\n", req.MountPoint)
	return nil
}

func runSuperviseForegroundImpl(req mountSuperviseStartRequest) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	logPath, err := mountBackgroundLogPath(req.MountPoint)
	if err != nil {
		// Non-fatal: supervise without dedicated log file.
		logPath = ""
	}
	supArgs, err := superviseCommandArgs(req, logPath)
	if err != nil {
		return err
	}
	// Run supervise in-process by re-entering the same binary path would
	// double-fork; call the supervise runner directly instead.
	// Rebuild argv for runMountSupervise: drop leading "mount" "supervise".
	if len(supArgs) < 2 || supArgs[0] != "mount" || supArgs[1] != "supervise" {
		return fmt.Errorf("drive9 mount: internal supervise args invalid")
	}
	// Match background path: scrub credential envs that were intentionally
	// omitted (e.g. DRIVE9_PUBLIC_KEY), then apply the resolved snapshot.
	// Setenv alone leaves stripped vars inherited by the in-process supervisor.
	scrubbed := mountBackgroundEnv(os.Environ(), mountBackgroundRequest{
		Server: req.Server,
		APIKey: req.APIKey,
		Token:  req.Token,
	})
	applyScrubbedMountEnv(scrubbed)
	_ = exe
	return runMountSupervise(supArgs[2:])
}

// applyScrubbedMountEnv unsets mount credential env vars then applies scrubbed.
// Needed for in-process --supervise-foreground (unlike cmd.Env on a child).
func applyScrubbedMountEnv(scrubbed []string) {
	for _, key := range []string{
		EnvServer,
		EnvAPIKey,
		EnvVaultToken,
		EnvTiDBCloudPublicKey,
		EnvTiDBCloudPrivateKey,
		EnvMountLocalOnlyPatterns,
		EnvMountRemoteOnlyPatterns,
		EnvMountExtentPatterns,
	} {
		_ = os.Unsetenv(key)
	}
	for _, kv := range scrubbed {
		if i := strings.IndexByte(kv, '='); i > 0 {
			_ = os.Setenv(kv[:i], kv[i+1:])
		}
	}
}

func waitForSupervisedMountReady(mountPoint string, child *os.Process, waitCh <-chan error, logPath string, timeout time.Duration, ready <-chan int) error {
	pipeEnabled := ready != nil
	var announced int
	start := time.Now()
	deadline := start.Add(timeout)
	// Capture child identity once (Darwin ProcessCreationTime shells out to ps).
	supervisorPID := child.Pid
	supCreation, _ := mountstate.ProcessCreationTime(supervisorPID)
	for {
		select {
		case err := <-waitCh:
			if err != nil {
				return fmt.Errorf("drive9 mount: supervised mount exited before becoming ready: %w (log: %s)", err, logPath)
			}
			return fmt.Errorf("drive9 mount: supervised mount exited before becoming ready (log: %s)", logPath)
		default:
		}
		// Ready only when SupervisorState matches the child we just spawned
		// (PID+creation) and its worker is identity-alive — never accept a
		// stale pidfile from a previous generation.
		if st, _, err := mountstate.ReadSupervisorState(mountPoint); err == nil {
			if supervisorStateMatchesGeneration(st, supervisorPID, supCreation) {
				if st.State == mountstate.SupervisorStateFailed || st.State == mountstate.SupervisorStateCircuitOpen {
					failure := fmt.Errorf("drive9 mount: supervisor %s before becoming ready after %s (%s; log: %s)", st.State, time.Since(start).Round(time.Millisecond), st.LastExitReason, logPath)
					return errors.Join(failure, waitForTerminalSupervisor(child, waitCh, st.State))
				}
				for _, until := range []time.Time{st.LayerWorkerStartupUntil, st.LayerLeaseRecoveryUntil} {
					if !until.IsZero() && until.Add(timeout).After(deadline) {
						deadline = until.Add(timeout)
					}
				}
			}
			if (!pipeEnabled || announced > 0) && supervisedReadyStateMatches(st, supervisorPID, supCreation) {
				// New supervisors notify after the worker probe and state transition.
				// Re-probe only legacy mounts or a replacement generation.
				if !pipeEnabled || st.WorkerPID != announced {
					if probeMountReadyForCLI(mountPoint) {
						return nil
					}
				} else if st.State == mountstate.SupervisorStateRunning {
					return nil
				}
			}
		}
		if time.Now().After(deadline) {
			// Stop only the supervisor we just spawned. Worker kill is gated on
			// SupervisorState matching this generation (PID+creation); never
			// act on stale state or PID-only liveness (fail closed).
			cleanupSupervisedReadyTimeout(mountPoint, supervisorPID, supCreation)
			return fmt.Errorf("drive9 mount: timed out waiting for supervised mount to become ready after %s (log: %s)", time.Since(start).Round(time.Millisecond), logPath)
		}
		select {
		case announced = <-ready:
			ready = nil
		case <-time.After(200 * time.Millisecond):
			// Still inspect terminal states, stop tokens and lease extensions.
		}
	}
}

// Both terminal states follow worker exit. A failed supervisor is finishing
// its own cleanup. A circuit-open supervisor stays idle until told to stop.
func waitForTerminalSupervisor(child *os.Process, waitCh <-chan error, state string) error {
	if state == mountstate.SupervisorStateCircuitOpen {
		_ = child.Signal(syscall.SIGTERM)
	}
	select {
	case <-waitCh:
		return nil
	case <-time.After(10 * time.Second):
	}

	// Only act on the spawned process handle; a simultaneous retry can own
	// the mountpoint as soon as this child exits.
	if err := child.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("stop supervisor pid %d: %w", child.Pid, err)
	}
	select {
	case <-waitCh:
		return nil
	case <-time.After(3 * time.Second):
		return fmt.Errorf("supervisor pid %d did not exit after kill", child.Pid)
	}
}

// supervisedReadyStateMatches reports whether recorded supervisor state belongs
// to the supervisor child this parent just spawned (wrong-generation guard) and
// whether its worker is identity-alive. Creation mismatches are fail-closed when
// the platform supplies creation metadata (supCreation != 0).
func supervisedReadyStateMatches(st mountstate.SupervisorState, supervisorPID int, supCreation uint64) bool {
	if !supervisorStateMatchesGeneration(st, supervisorPID, supCreation) {
		return false
	}
	if st.WorkerPID <= 0 {
		return false
	}
	if st.WorkerCreation > 0 {
		return processMatchesIdentity(st.WorkerPID, st.WorkerCreation)
	}
	// No recorded worker creation: only acceptable where the platform cannot
	// supply creation metadata at all; otherwise fail closed.
	return supCreation == 0 && processAliveImpl(st.WorkerPID)
}

// supervisorStateMatchesGeneration reports whether st is the supervisor this
// parent just spawned (PID + creation when the platform supplies metadata).
func supervisorStateMatchesGeneration(st mountstate.SupervisorState, supervisorPID int, supCreation uint64) bool {
	if supervisorPID <= 0 || st.PID != supervisorPID {
		return false
	}
	if supCreation != 0 && st.CreationTime != supCreation {
		return false
	}
	return true
}

// Injected for tests: successor-lock / detach hooks.
var (
	tryExclusiveReadyTimeout     = mountsupervisor.TryExclusive
	ensureCleanAfterReadyTimeout = ensureCleanMountPointCLI
	forceUnmountAfterUmount      = forceUnmountMountPointCLI
	mountStillActiveAfterUmount  = mountPointStillActive
)

// cleanupSupervisedReadyTimeout stops the spawned supervisor and only signals a
// worker when SupervisorState matches this generation with full creation identity.
// Mount detach and stop-token clear are generation+lock gated so a successor
// supervisor that started after we timed out cannot be torn down or have its
// token erased.
func cleanupSupervisedReadyTimeout(mountPoint string, supervisorPID int, supCreation uint64) {
	receipt, tokErr := mountstate.WriteStopTokenReceipt(mountPoint, "ready-timeout")
	if tokErr != nil {
		// Still stop the child we spawned; skip mountpoint-global detach
		// without a receipt (would be an unconditional token clear).
		if isOurSupervisorProcess(supervisorPID, supCreation) {
			_ = terminateProcessGraceful(supervisorPID, 10*time.Second)
			_ = terminateProcess(supervisorPID, 3*time.Second)
		}
		return
	}
	// Stop only our child supervisor (PID we spawned + creation when available).
	if isOurSupervisorProcess(supervisorPID, supCreation) {
		_ = terminateProcessGraceful(supervisorPID, 10*time.Second)
	}
	// Worker kill only from matching-generation SupervisorState with creation
	// (fail closed: missing WorkerCreation → do not signal).
	if sst, _, err := mountstate.ReadSupervisorState(mountPoint); err == nil {
		if supervisorStateMatchesGeneration(sst, supervisorPID, supCreation) &&
			sst.WorkerPID > 0 && sst.WorkerCreation > 0 &&
			processMatchesIdentity(sst.WorkerPID, sst.WorkerCreation) {
			_ = terminateProcess(sst.WorkerPID, 5*time.Second)
		}
	}
	// Final hard-kill of our child if it ignored SIGTERM.
	if isOurSupervisorProcess(supervisorPID, supCreation) {
		_ = terminateProcess(supervisorPID, 3*time.Second)
	}
	finishReadyTimeoutCleanup(mountPoint, supervisorPID, supCreation, receipt)
}

// finishReadyTimeoutCleanup is the mountpoint-global tail: detach and token
// clear happen only while holding the supervisor lock and only if recorded
// state still belongs to this generation. Token clear is receipt-CAS.
func finishReadyTimeoutCleanup(mountPoint string, supervisorPID int, supCreation uint64, receipt time.Time) {
	_ = finishOwnedGenerationCleanup(mountPoint, supervisorPID, supCreation, receipt, func() {
		_, _ = ensureCleanAfterReadyTimeout(mountPoint)
	})
}

// finishOwnedGenerationCleanup runs fn (detach / fusermount) and then clears
// this generation's token/state only while holding the supervisor flock and
// only if recorded state still belongs to gen. Returns true iff this
// generation still owns the mountpoint (safe to remount).
func finishOwnedGenerationCleanup(mountPoint string, genPID int, genCreation uint64, receipt time.Time, underLock func()) bool {
	owned := false
	_, _ = tryExclusiveReadyTimeout(mountPoint, func() error {
		if sst, _, err := mountstate.ReadSupervisorState(mountPoint); err == nil {
			if !supervisorStateMatchesGeneration(sst, genPID, genCreation) {
				// Successor (or other generation) owns this mountpoint.
				return nil
			}
		}
		if underLock != nil {
			underLock()
		}
		_ = mountstate.ClearStopTokenIf(mountPoint, receipt)
		if sst, _, err := mountstate.ReadSupervisorState(mountPoint); err == nil {
			if supervisorStateMatchesGeneration(sst, genPID, genCreation) {
				_ = mountstate.ClearSupervisorState(mountPoint)
				_ = os.Remove(mountstate.PIDFilePath(mountPoint))
			}
		} else {
			_ = mountstate.ClearSupervisorState(mountPoint)
			if genPID <= 0 || isOurSupervisorProcess(genPID, genCreation) || !processAliveImpl(genPID) {
				_ = os.Remove(mountstate.PIDFilePath(mountPoint))
			}
		}
		owned = true
		return nil
	})
	return owned
}

// isOurSupervisorProcess is true when pid is still the process we spawned.
// When creation metadata is available it is fail-closed on mismatch; when the
// platform cannot supply creation, PID liveness of our spawn is accepted.
func isOurSupervisorProcess(supervisorPID int, supCreation uint64) bool {
	if supervisorPID <= 0 {
		return false
	}
	if supCreation > 0 {
		return processMatchesIdentity(supervisorPID, supCreation)
	}
	return processAliveImpl(supervisorPID)
}

func probeMountReadyForCLI(mountPoint string) bool {
	// Avoid importing fuse on windows build of this file path — use build-tagged helper.
	return probeMountPointReadyCLI(mountPoint)
}

func startMountBackgroundImpl(req mountBackgroundRequest) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("drive9 mount: locate executable: %w", err)
	}
	logPath, logFile, err := openMountBackgroundLog(req.MountPoint)
	if err != nil {
		return err
	}
	defer func() { _ = logFile.Close() }()

	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return fmt.Errorf("drive9 mount: open %s: %w", os.DevNull, err)
	}
	defer func() { _ = devNull.Close() }()

	cmd := exec.Command(exe, foregroundMountCommandArgs(req.Args)...)
	cmd.Env = mountBackgroundEnv(os.Environ(), req)
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	configureMountBackgroundCommand(cmd)
	ready, err := mountstate.StartWithReady(cmd, req.ReadyPipe)
	if err != nil {
		return fmt.Errorf("drive9 mount: start background mount: %w", err)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	if err := waitForBackgroundMountReadyWithDeps(req.MountPoint, cmd.Process.Pid, waitCh, logPath, defaultMountBackgroundReadyTimeout, backgroundMountReadyDeps{ready: ready}); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "drive9: mount running in background (pid: %d, log: %s)\n", cmd.Process.Pid, logPath)
	fmt.Fprintf(os.Stderr, "drive9: unmount with `drive9 umount %s`\n", req.MountPoint)
	return nil
}

func foregroundMountCommandArgs(args []string) []string {
	out := []string{"mount"}
	if len(args) > 0 && args[0] == "vault" {
		out = append(out, "vault", "--foreground")
		out = append(out, stripBackgroundOnlyCredentialArgs(args[1:])...)
		return out
	}
	out = append(out, "--foreground")
	cleaned := stripBackgroundOnlyCredentialArgs(args)
	if argsEnableNoPersistCredentials(cleaned) {
		// The child gets the resolved server through its environment. Keep a
		// possibly credential-bearing --server URL out of its argv, which
		// stays readable through /proc/<pid>/cmdline.
		cleaned = stripServerArgs(cleaned)
	}
	out = append(out, cleaned...)
	return out
}

func argsEnableNoPersistCredentials(args []string) bool {
	enabled := false
	for _, arg := range args {
		if arg == "--" {
			break
		}
		name, value, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name != "no-persist-credentials" || !strings.HasPrefix(arg, "-") {
			continue
		}
		enabled = true
		if hasValue {
			parsed, err := strconv.ParseBool(value)
			enabled = err == nil && parsed
		}
	}
	return enabled
}

func stripServerArgs(args []string) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--server" || arg == "-server" {
			if i+1 < len(args) {
				i++
			}
			continue
		}
		if strings.HasPrefix(arg, "--server=") || strings.HasPrefix(arg, "-server=") {
			continue
		}
		out = append(out, arg)
	}
	return out
}

func stripBackgroundOnlyCredentialArgs(args []string) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		// Go's flag package accepts both -api-key and --api-key forms.
		if arg == "--api-key" || arg == "-api-key" {
			if i+1 < len(args) {
				i++
			}
			continue
		}
		if strings.HasPrefix(arg, "--api-key=") || strings.HasPrefix(arg, "-api-key=") {
			continue
		}
		out = append(out, arg)
	}
	return out
}

func mountBackgroundEnv(environ []string, req mountBackgroundRequest) []string {
	out := make([]string, 0, len(environ)+2)
	for _, kv := range environ {
		if strings.HasPrefix(kv, EnvServer+"=") ||
			strings.HasPrefix(kv, EnvAPIKey+"=") ||
			strings.HasPrefix(kv, EnvVaultToken+"=") ||
			strings.HasPrefix(kv, EnvTiDBCloudPublicKey+"=") ||
			strings.HasPrefix(kv, EnvTiDBCloudPrivateKey+"=") ||
			strings.HasPrefix(kv, EnvMountLocalOnlyPatterns+"=") ||
			strings.HasPrefix(kv, EnvMountRemoteOnlyPatterns+"=") ||
			strings.HasPrefix(kv, EnvMountExtentPatterns+"=") {
			continue
		}
		out = append(out, kv)
	}
	if req.Server != "" {
		out = append(out, EnvServer+"="+req.Server)
	}
	if req.Token != "" {
		out = append(out, EnvVaultToken+"="+req.Token)
	} else if req.APIKey != "" {
		out = append(out, EnvAPIKey+"="+req.APIKey)
	}
	return out
}

func openMountBackgroundLog(mountPoint string) (string, *os.File, error) {
	path, err := mountBackgroundLogPath(mountPoint)
	if err != nil {
		return "", nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return "", nil, fmt.Errorf("drive9 mount: open background log %s: %w", path, err)
	}
	_, _ = fmt.Fprintf(f, "\n--- drive9 mount background start %s ---\n", time.Now().Format(time.RFC3339))
	return path, f, nil
}

func mountBackgroundLogPath(mountPoint string) (string, error) {
	cacheRoot, err := os.UserCacheDir()
	if err != nil || strings.TrimSpace(cacheRoot) == "" {
		cacheRoot = os.TempDir()
	}
	dir := filepath.Join(cacheRoot, "drive9", "mount-logs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("drive9 mount: create background log directory: %w", err)
	}
	canonical := filepath.Clean(mountPoint)
	if abs, err := filepath.Abs(canonical); err == nil {
		canonical = abs
	}
	// Do not EvalSymlinks: that can hang on a wedged FUSE mountpoint.
	sum := sha256.Sum256([]byte(canonical))
	return filepath.Join(dir, "mount-"+hex.EncodeToString(sum[:8])+".log"), nil
}

type backgroundMountReadyDeps struct {
	ready            <-chan int
	readProcessState func(string) (mountstate.ProcessState, string, error)
	terminate        func(int, time.Duration) error
	now              func() time.Time
	sleep            func(time.Duration)
}

func waitForBackgroundMountReadyWithDeps(mountPoint string, pid int, waitCh <-chan error, logPath string, timeout time.Duration, deps backgroundMountReadyDeps) error {
	if deps.readProcessState == nil {
		deps.readProcessState = mountstate.ReadProcessState
	}
	if deps.terminate == nil {
		deps.terminate = terminateProcess
	}
	if deps.now == nil {
		deps.now = time.Now
	}
	if deps.sleep == nil {
		deps.sleep = time.Sleep
	}
	stateMountPoint := backgroundMountStatePoint(mountPoint)
	deadline := deps.now().Add(timeout)
	announced := deps.ready == nil
	for {
		select {
		case err := <-waitCh:
			if err != nil {
				return fmt.Errorf("drive9 mount: background mount exited before becoming ready: %w (log: %s)", err, logPath)
			}
			return fmt.Errorf("drive9 mount: background mount exited before becoming ready (log: %s)", logPath)
		default:
		}

		state, _, err := deps.readProcessState(stateMountPoint)
		if err == nil {
			if state.PID == pid && announced {
				return nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			if stopErr := stopBackgroundMountProcess(pid, waitCh, deps, 5*time.Second); stopErr != nil {
				return fmt.Errorf("drive9 mount: read mount process state: %w; failed to stop background mount pid %d: %v", err, pid, stopErr)
			}
			return fmt.Errorf("drive9 mount: read mount process state: %w", err)
		}

		if !deps.now().Before(deadline) {
			_ = stopBackgroundMountProcess(pid, waitCh, deps, 5*time.Second)
			return fmt.Errorf("drive9 mount: timed out waiting for background mount to become ready after %s (log: %s)", timeout, logPath)
		}
		if deps.ready != nil {
			select {
			case announcedPID := <-deps.ready:
				announced = announcedPID == pid
				deps.ready = nil
			case <-time.After(50 * time.Millisecond):
			}
		} else {
			deps.sleep(50 * time.Millisecond)
		}
	}
}

func stopBackgroundMountProcess(pid int, waitCh <-chan error, deps backgroundMountReadyDeps, timeout time.Duration) error {
	var stopErr error
	if deps.terminate != nil {
		stopErr = deps.terminate(pid, timeout)
	}
	if waitCh == nil {
		return stopErr
	}
	deadline := deps.now().Add(timeout)
	for {
		select {
		case <-waitCh:
			return stopErr
		default:
		}
		if timeout <= 0 || !deps.now().Before(deadline) {
			if stopErr != nil {
				return stopErr
			}
			return fmt.Errorf("background mount pid %d did not exit after stop request", pid)
		}
		deps.sleep(10 * time.Millisecond)
	}
}

func backgroundMountStatePoint(mountPoint string) string {
	if runtime.GOOS == "windows" {
		if stateMountPoint, err := webdavMountStatePoint(runtime.GOOS, mountPoint); err == nil {
			return stateMountPoint
		}
	}
	return mountPoint
}

// newWebDAVHandler creates an http.Handler that serves drive9 content over WebDAV.
func newWebDAVHandler(c *client.Client, prefix string, remoteRoot string) (http.Handler, error) {
	return drive9webdav.NewHandler(c, drive9webdav.Options{Prefix: prefix, RemoteRoot: remoteRoot}), nil
}

// validateRemoteRoot checks that the remote root path exists and is a directory.
// Mirrors the FUSE path's Stat->List fallback so both mount modes behave
// identically on backends where directory stat is unsupported.
func validateRemoteRoot(c *client.Client, remoteRoot string) error {
	if remoteRoot == "/" {
		// Root always exists; verify server connectivity via List.
		if _, err := c.List("/"); err != nil {
			return fmt.Errorf("cannot reach drive9 server: %w", err)
		}
		return nil
	}
	stat, err := c.Stat(remoteRoot)
	if err != nil {
		// If Stat explicitly says "not found", trust it - don't fall back
		// to List which may return empty success for non-existent paths.
		if client.IsNotFound(err) {
			return remoteRootError(remoteRoot, err)
		}
		// Stat may fail on backends where directory stat is unsupported
		// (non-404 error). Fall back to List to verify the remote root
		// exists and is listable.
		if _, listErr := c.List(remoteRoot); listErr != nil {
			return remoteRootError(remoteRoot, listErr)
		}
		return nil
	}
	if !stat.IsDir {
		return fmt.Errorf("remote root %q is not a directory", remoteRoot)
	}
	return nil
}

// remoteRootError wraps a remote-root stat/list error with actionable guidance
// when the path does not exist (HTTP 404).
func remoteRootError(remoteRoot string, err error) error {
	if client.IsNotFound(err) {
		return fmt.Errorf("drive9 mount: remote source %q does not exist\n\n  To create it first:\n    drive9 fs mkdir :%s\n  Then retry:\n    drive9 mount :%s <mountpoint>", remoteRoot, remoteRoot, remoteRoot)
	}
	return fmt.Errorf("remote root %q: %w", remoteRoot, err)
}

func validateLookupRetryFlags(count int, timeout time.Duration, countGiven bool, timeoutGiven bool) error {
	if countGiven && count < 0 {
		return fmt.Errorf("drive9 mount: --lookup-retry-count must be >= 0")
	}
	if timeoutGiven && timeout <= 0 {
		return fmt.Errorf("drive9 mount: --lookup-retry-timeout must be > 0")
	}
	return nil
}

func validateReadDirPrefetchFlags(maxFiles int, maxFileBytes int64, maxBytes int64, timeout time.Duration) error {
	if maxFiles <= 0 {
		return fmt.Errorf("drive9 mount: --readdir-prefetch-max-files must be > 0")
	}
	if maxFileBytes <= 0 {
		return fmt.Errorf("drive9 mount: --readdir-prefetch-max-file-bytes must be > 0")
	}
	if maxBytes <= 0 {
		return fmt.Errorf("drive9 mount: --readdir-prefetch-max-bytes must be > 0")
	}
	if timeout <= 0 {
		return fmt.Errorf("drive9 mount: --readdir-prefetch-timeout must be > 0")
	}
	return nil
}

type mountPerfFlagValidation struct {
	perfDirGiven             bool
	perfInterval             time.Duration
	perfMaxSamples           int
	perfMaxSampleFiles       int
	perfMaxProfileFiles      int
	perfCPUDuration          time.Duration
	perfCPUInterval          time.Duration
	perfHeapInterval         time.Duration
	perfIntervalGiven        bool
	perfMaxSamplesGiven      bool
	perfMaxSampleFilesGiven  bool
	perfMaxProfileFilesGiven bool
	perfCPUDurationGiven     bool
	perfCPUIntervalGiven     bool
	perfHeapIntervalGiven    bool
	perfAddrGiven            bool
}

func validateMountPerfFlags(v mountPerfFlagValidation) error {
	if v.perfIntervalGiven && v.perfInterval <= 0 {
		return fmt.Errorf("drive9 mount: --perf-interval must be > 0")
	}
	if v.perfMaxSamplesGiven && v.perfMaxSamples <= 0 {
		return fmt.Errorf("drive9 mount: --perf-max-samples must be > 0")
	}
	if v.perfMaxSampleFilesGiven && v.perfMaxSampleFiles <= 0 {
		return fmt.Errorf("drive9 mount: --perf-max-sample-files must be > 0")
	}
	if v.perfMaxProfileFilesGiven && v.perfMaxProfileFiles <= 0 {
		return fmt.Errorf("drive9 mount: --perf-max-profile-files must be > 0")
	}
	if v.perfCPUDurationGiven && v.perfCPUDuration <= 0 {
		return fmt.Errorf("drive9 mount: --perf-cpu-duration must be > 0")
	}
	if v.perfCPUIntervalGiven && v.perfCPUInterval <= 0 {
		return fmt.Errorf("drive9 mount: --perf-cpu-interval must be > 0")
	}
	if v.perfHeapIntervalGiven && v.perfHeapInterval <= 0 {
		return fmt.Errorf("drive9 mount: --perf-heap-interval must be > 0")
	}
	if v.perfDirGiven && v.perfCPUDuration >= v.perfCPUInterval {
		return fmt.Errorf("drive9 mount: --perf-cpu-duration must be less than --perf-cpu-interval")
	}
	for _, name := range []struct {
		flag  string
		given bool
	}{
		{"--perf-interval", v.perfIntervalGiven},
		{"--perf-max-samples", v.perfMaxSamplesGiven},
		{"--perf-max-sample-files", v.perfMaxSampleFilesGiven},
		{"--perf-max-profile-files", v.perfMaxProfileFilesGiven},
		{"--perf-cpu-duration", v.perfCPUDurationGiven},
		{"--perf-cpu-interval", v.perfCPUIntervalGiven},
		{"--perf-heap-interval", v.perfHeapIntervalGiven},
		{"--perf-addr", v.perfAddrGiven},
	} {
		if name.given && !v.perfDirGiven {
			return fmt.Errorf("drive9 mount: %s requires --perf-dir", name.flag)
		}
	}
	return nil
}

func applyMountPerfDirDefaults(perfDir string, perfAddr string, profileHeap, profileDir, perfJSONL, pprofAddr *string) {
	perfDir = strings.TrimSpace(perfDir)
	if perfDir == "" {
		return
	}
	*profileHeap = filepath.Join(perfDir, "heap-final.pprof")
	*profileDir = perfDir
	*perfJSONL = filepath.Join(perfDir, "perf.jsonl")
	*pprofAddr = defaultMountPerfPprofAddr
	if addr := strings.TrimSpace(perfAddr); addr != "" {
		*pprofAddr = addr
	}
}

func validateMountProfileFlags(profile string, localRoot string, localOnlyPatterns, localGitignoreAwarePatterns, remoteOnlyPatterns []string, packPaths []string) error {
	if err := validateProfileName(profile); err != nil {
		return err
	}
	hasPolicyFlags := localRoot != "" || len(localOnlyPatterns) > 0 ||
		len(localGitignoreAwarePatterns) > 0 || len(remoteOnlyPatterns) > 0 || len(packPaths) > 0
	if !profileAllowsOverlay(profile) {
		if hasPolicyFlags {
			return fmt.Errorf("drive9 mount: --local-root, --local-only, --local-only-gitignore-aware, --remote-only, and pack paths require an overlay profile")
		}
		return nil
	}
	if strings.TrimSpace(localRoot) == "" {
		return fmt.Errorf("drive9 mount: --profile=%s requires --local-root", profile)
	}
	if !filepath.IsAbs(localRoot) {
		return fmt.Errorf("drive9 mount: --local-root must be an absolute path")
	}
	if err := validateMountPolicyPatterns(localOnlyPatterns, localGitignoreAwarePatterns, remoteOnlyPatterns); err != nil {
		return err
	}
	return nil
}

func profileAllowsOverlay(profile string) bool {
	profile = strings.TrimSpace(profile)
	return profile != "" && profile != "interactive" && profile != noneMountProfile && profile != extentMountProfile
}

func defaultMountLocalRoot(server string, remoteRoot string, credentialKey string) (string, error) {
	cacheRoot, err := os.UserCacheDir()
	if err != nil || strings.TrimSpace(cacheRoot) == "" {
		home, homeErr := os.UserHomeDir()
		if homeErr != nil {
			if err != nil {
				return "", fmt.Errorf("drive9 mount: cannot determine cache directory: %w", err)
			}
			return "", fmt.Errorf("drive9 mount: cannot determine cache directory: %w", homeErr)
		}
		cacheRoot = filepath.Join(home, ".cache")
	}
	remoteRoot, err = mountpath.NormalizeRoot(remoteRoot)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(strings.TrimSpace(server) + "\n" + remoteRoot + "\n" + credentialKey))
	hash := hex.EncodeToString(sum[:8])
	label := safePackArchiveLabel(pathBase(remoteRoot))
	if label == "" {
		label = "root"
	}
	return filepath.Join(cacheRoot, "drive9", "mounts", label+"-"+hash), nil
}

func mountCredentialCacheKey(apiKey, token string) string {
	credential := strings.TrimSpace(apiKey)
	if credential == "" {
		credential = strings.TrimSpace(token)
	}
	if credential == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(credential))
	return hex.EncodeToString(sum[:8])
}

func pathBase(value string) string {
	value = strings.TrimSuffix(value, "/")
	if value == "" {
		return "root"
	}
	idx := strings.LastIndex(value, "/")
	if idx >= 0 {
		value = value[idx+1:]
	}
	return value
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// mountPointStillActive is a best-effort check used after supervised stop.
// Prefer fuse.ActiveMountPoint when available (non-windows).
func mountPointStillActive(mountPoint string) bool {
	return mountPointStillActiveImpl(mountPoint)
}

func validateMountPolicyPatterns(patternGroups ...[]string) error {
	for _, patterns := range patternGroups {
		for _, pattern := range patterns {
			pattern = strings.TrimSpace(pattern)
			if pattern == "" {
				continue
			}
			if _, err := pathutil.Canonicalize(pattern); err != nil {
				return fmt.Errorf("drive9 mount: invalid local policy pattern %q: %w", pattern, err)
			}
		}
	}
	return nil
}

func consumeMountPolicyPatternsEnv(name string) ([]string, error) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return nil, nil
	}
	_ = os.Unsetenv(name)

	patterns := make([]string, 0)
	seen := make(map[string]struct{})
	for lineNo, line := range strings.Split(raw, "\n") {
		pattern := strings.TrimSpace(line)
		if pattern == "" {
			continue
		}
		if err := validateMountPolicyPatterns([]string{pattern}); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", name, lineNo+1, err)
		}
		if _, ok := seen[pattern]; ok {
			continue
		}
		seen[pattern] = struct{}{}
		patterns = append(patterns, pattern)
	}
	return patterns, nil
}

type stringListFlag []string

func (values *stringListFlag) String() string {
	if values == nil {
		return ""
	}
	return strings.Join(*values, ",")
}

func (values *stringListFlag) Set(value string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return fmt.Errorf("empty path pattern")
	}
	*values = append(*values, value)
	return nil
}

func durationFlagValue(fs *flag.FlagSet, name string, value time.Duration) time.Duration {
	if flagProvided(fs, name) {
		return value
	}
	return 0
}

func mountBoolFromEnv(name string) (bool, error) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return false, nil
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("drive9 mount: %s must be true or false, got %q", name, raw)
	}
}

func mountGVisorCompatFromEnv() (bool, error) {
	return mountBoolFromEnv(envMountGVisorCompat)
}

func mountLegacyInterruptibleMutationsFromEnv() (bool, error) {
	return mountBoolFromEnv(envMountLegacyInterruptibleMutations)
}

func readCacheTTLFlagValue(given bool, value time.Duration) (time.Duration, error) {
	if !given {
		return 0, nil
	}
	if value < 0 {
		return 0, fmt.Errorf("drive9 mount: --read-cache-ttl must be >= 0")
	}
	if value == 0 {
		return -time.Nanosecond, nil
	}
	return value, nil
}

func lookupRetryCountFlagValue(given bool, count int) int {
	if !given {
		return 0
	}
	return normalizeLookupRetryCount(count)
}

func normalizeLookupRetryCount(count int) int {
	if count == 0 {
		// Use negative sentinel so MountOptions.setDefaults can distinguish
		// explicit CLI disable from plain zero-value "unset" options.
		return -1
	}
	return count
}

// UmountCmd handles the "drive9 umount" command.
func UmountCmd(args []string) error {
	return runUmount(args, defaultUmountDeps())
}

type umountDeps struct {
	goos     string
	lookPath func(string) (string, error)
	run      func([]string) error
	// unmountSyscall is the direct umount2 escalation rung for the kernel
	// mount-table gate; nil where the platform has no supported syscall
	// unmount (the binary helper ladder keeps applying there).
	unmountSyscall   func(string) error
	readPID          func(string) (int, string, error)
	readProcessState func(string) (mountstate.ProcessState, string, error)
	terminate        func(int, time.Duration) error
	terminateState   func(mountstate.ProcessState, time.Duration) error
	// requestDrain asks a live mount to quiesce its write plane before the
	// unmount detaches it (nil skips the pre-unmount drain).
	requestDrain     func(context.Context, string, time.Duration) (*mountcontrol.DrainResponse, error)
	requestStatus    func(context.Context, string, time.Duration) (*mountcontrol.StatusResponse, error)
	remove           func(string) error
	pidAlive         func(int) bool
	packAfterUnmount func(context.Context, mountstate.ProcessState, []string, []string) error
	readExitReason   func(string) (mountstate.ExitReason, string, error)
	now              func() time.Time
	sleep            func(time.Duration)
	printErrf        func(string, ...any)
}

// umountCommandTimeout bounds each external unmount helper invocation. A
// stuck helper must not hold the kernel-table gate — and the supervisor
// flock around it — past --timeout (same bound pkg/fuse uses for its
// unmount commands).
const umountCommandTimeout = 5 * time.Second

func defaultUmountDeps() umountDeps {
	deps := umountDeps{
		goos:     runtime.GOOS,
		lookPath: exec.LookPath,
		run: func(argv []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), umountCommandTimeout)
			defer cancel()
			cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			return cmd.Run()
		},
		readPID:          mountstate.ReadPID,
		readProcessState: mountstate.ReadProcessState,
		terminate:        terminateProcess,
		terminateState:   terminateMountProcess,
		requestDrain:     mountcontrol.RequestDrain,
		requestStatus:    mountcontrol.RequestStatus,
		remove:           os.Remove,
		pidAlive:         processAlive,
		packAfterUnmount: defaultPackAfterUnmount,
		readExitReason:   mountstate.ReadExitReason,
		now:              time.Now,
		sleep:            time.Sleep,
		printErrf:        func(format string, args ...any) { fmt.Fprintf(os.Stderr, format, args...) },
	}
	if runtime.GOOS == "linux" {
		deps.unmountSyscall = unmountSyscallCLI
	}
	return deps
}

func runUmount(args []string, deps umountDeps) error {
	fs := flag.NewFlagSet("umount", flag.ContinueOnError)
	waitTimeout := fs.Duration("timeout", 60*time.Second, "time budget per wait phase (mount process stop, exit wait, kernel mount-table entry clear); 0 disables waiting")
	noAutoPack := fs.Bool("no-auto-pack", false, "disable automatic profile pack upload after unmount")
	drainBeforeStop := fs.Bool("drain", true, "ask the mount to drain pending writes before stopping it")
	requireDrain := fs.Bool("require-drain", false, "abort the unmount when the pre-unmount drain cannot finish, instead of unmounting with writes uncommitted")
	drainTimeout := fs.Duration("drain-timeout", mountcontrol.DefaultDrainTimeout, "maximum time to wait for the pre-unmount drain (independent of --timeout)")
	var packArchives stringListFlag
	var packPaths stringListFlag
	fs.Var(&packArchives, "pack", "also pack profile local overlay paths to this remote archive after unmount (repeatable)")
	fs.Var(&packPaths, "pack-path", "local overlay path to include in the automatic/default pack (repeatable; relative paths resolve under the mount remote root)")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: drive9 umount [--timeout duration] [--drain=false] [--require-drain] [--drain-timeout duration] [--pack :/archive.tar.gz] [--pack-path path]... [--no-auto-pack] <mountpoint>\n\nflags:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *drainTimeout <= 0 {
		return fmt.Errorf("drive9 umount: --drain-timeout must be > 0")
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return fmt.Errorf("usage: drive9 umount [--timeout duration] [--drain=false] [--require-drain] [--drain-timeout duration] [--pack :/archive.tar.gz] [--pack-path path]... [--no-auto-pack] <mountpoint>")
	}
	mountPoint := fs.Arg(0)
	stateMountPoint := mountPoint
	var err error
	if deps.goos == "windows" {
		stateMountPoint, err = webdavMountStatePoint(deps.goos, mountPoint)
		if err != nil {
			return err
		}
	}

	// Read pack metadata BEFORE stopping the supervisor — shutdownClean removes
	// the pidfile, so a post-stop read would fail for supervised mounts.
	//
	// The record is read ONCE for every consumer below (pack metadata, the
	// pre-unmount drain and the stop targets): a second read after the stop
	// token lands can observe a successor generation, and the drain needs the
	// control socket from the same record the stop decision uses.
	var preStopState mountstate.ProcessState
	var preStopErr error
	if deps.readProcessState != nil && deps.goos != "windows" {
		preStopState, _, preStopErr = deps.readProcessState(stateMountPoint)
	}

	var packState mountstate.ProcessState
	packStateOK := false
	explicitPack := len(packArchives) > 0 || len(packPaths) > 0
	needPackState := explicitPack || !*noAutoPack
	if needPackState {
		if deps.readProcessState == nil {
			if explicitPack {
				return fmt.Errorf("drive9 umount: pack requires mount process metadata")
			}
		} else if deps.goos == "windows" {
			var st mountstate.ProcessState
			var err error
			st, _, err = deps.readProcessState(stateMountPoint)
			if err != nil {
				if explicitPack {
					return fmt.Errorf("drive9 umount: read mount state for pack: %w", err)
				}
			} else {
				packState, packStateOK = st, true
			}
		} else if preStopErr != nil {
			if explicitPack {
				return fmt.Errorf("drive9 umount: read mount state for pack: %w", preStopErr)
			}
		} else {
			packState, packStateOK = preStopState, true
		}
	}

	archiveRequested := explicitPack || (!*noAutoPack && len(packState.PackPaths) > 0)
	if archiveRequested && packStateOK && deps.goos != "windows" {
		if err := refreshMountedView(&packState, deps.requestStatus, 5*time.Second); err != nil {
			if explicitPack {
				return fmt.Errorf("drive9 umount: %w", err)
			}
			packStateOK = false
			if deps.printErrf != nil {
				deps.printErrf("drive9 umount: warning: skipping automatic pack: %v\n", err)
			}
		}
	}

	if packState.LayerReadOnly && explicitPack {
		return fmt.Errorf("drive9 umount: cannot pack into a read-only layer")
	}

	// Drain BEFORE stopping the writer. A mount that is detached with pending
	// writes loses them silently: the unmount itself succeeds, and the only
	// later evidence is a recovery directory nobody looks at. Ask the live
	// mount to quiesce first (same contract as `drive9 mount drain`), then
	// stop it. --require-drain turns "could not drain" into "did not unmount".
	if *drainBeforeStop && deps.goos != "windows" {
		if derr := drainMountBeforeUnmount(deps, mountPoint, preStopState, preStopErr, *drainTimeout); derr != nil {
			if *requireDrain {
				return fmt.Errorf("drive9 umount: %w; refusing to unmount (--require-drain)", derr)
			}
			if deps.printErrf != nil {
				deps.printErrf("drive9 umount: warning: %v; continuing (pass --require-drain to abort instead)\n", derr)
			}
		}
	}

	// Intentional stop for supervised mounts: write stop token, SIGTERM supervisor
	// (graceful), then fusermount only while we still own this generation.
	// Verify process identity (PID + creation time) before signaling so a reused
	// PID from stale state cannot kill an unrelated process.
	stoppedSupervisor := false
	var stopErr error
	workerPID := 0
	var workerCreation uint64
	var umountReceipt time.Time
	umountGenPID := 0
	var umountGenCreation uint64
	if deps.goos != "windows" {
		var tokErr error
		umountReceipt, tokErr = mountstate.WriteStopTokenReceipt(stateMountPoint, "umount")
		if tokErr != nil {
			return fmt.Errorf("drive9 umount: write stop token for %s: %w", stateMountPoint, tokErr)
		}
		stopPID := 0
		var stopCreation uint64
		if preStopErr == nil {
			// Same record the drain used: a second read here could observe a
			// successor generation that the stop decision must not touch.
			st := preStopState
			if st.SupervisorPID > 0 {
				stopPID = st.SupervisorPID
				stopCreation = st.SupervisorCreationTime
				if stopCreation == 0 {
					stopCreation = st.CreationTime
				}
			} else if st.Role == mountstate.RoleSupervisor {
				stopPID = st.PID
				stopCreation = st.CreationTime
			}
			if st.WorkerPID > 0 {
				// The worker's creation time comes from the supervisor record
				// below; ProcessState carries only the pid.
				workerPID = st.WorkerPID
			} else if st.Role != mountstate.RoleSupervisor && st.PID > 0 {
				// Unsupervised / orphan worker recorded as main PID.
				workerPID = st.PID
				workerCreation = st.CreationTime
			}
		}
		if sst, _, rerr := mountstate.ReadSupervisorState(stateMountPoint); rerr == nil {
			if sst.PID > 0 {
				stopPID = sst.PID
				stopCreation = sst.CreationTime
			}
			if sst.WorkerPID > 0 {
				workerPID = sst.WorkerPID
				workerCreation = sst.WorkerCreation
			}
		}
		umountGenPID, umountGenCreation = stopPID, stopCreation
		if stopPID > 0 {
			if processMatchesIdentity(stopPID, stopCreation) {
				stoppedSupervisor = true
				if terr := terminateProcessGraceful(stopPID, *waitTimeout); terr != nil {
					stopErr = errors.Join(stopErr, fmt.Errorf("stop supervisor pid %d: %w", stopPID, terr))
				}
			} else if deps.printErrf != nil {
				deps.printErrf("drive9 umount: skip stop for stale supervisor pid %d (identity mismatch)\n", stopPID)
			}
		}
		// Dead supervisor + live orphan worker: stop worker by identity so a
		// stuck FUSE endpoint can be force-unmounted below.
		if workerPID > 0 && processMatchesIdentity(workerPID, workerCreation) {
			stoppedSupervisor = true // enable force-clean forgiveness path
			if terr := terminateProcessGraceful(workerPID, *waitTimeout); terr != nil {
				stopErr = errors.Join(stopErr, fmt.Errorf("stop worker pid %d: %w", workerPID, terr))
			}
		}
	}

	packArchiveArgs := append([]string(nil), packArchives...)
	if packStateOK {
		if explicitPack {
			if err := validateUmountPackState(packState); err != nil {
				return err
			}
		}
		if !packState.LayerReadOnly && !*noAutoPack && (len(packState.PackPaths) > 0 || len(packPaths) > 0) {
			if err := validateUmountPackState(packState); err != nil {
				return err
			}
			defaultArchive, err := mountPackArchivePath(packState.RemoteRoot, packState.Profile, packState.LayerID)
			if err != nil {
				return err
			}
			packArchiveArgs = prependPackArchiveArg(packArchiveArgs, ":"+defaultArchive)
		}
	}
	if len(packPaths) > 0 && len(packArchiveArgs) == 0 {
		return fmt.Errorf("drive9 umount: --pack-path requires an auto-pack mount or --pack")
	}

	readWorkerExitError := func() error {
		if *waitTimeout <= 0 || workerPID <= 0 || deps.readExitReason == nil {
			return nil
		}
		rec, _, err := deps.readExitReason(stateMountPoint)
		if err == nil {
			return unmountWorkerExitError(rec, workerPID, workerCreation, umountReceipt)
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read mount exit status: %w", err)
	}
	var runErr error
	// Supervised stop already asked the supervisor to unmount. Fusermount /
	// force-unmount and token/state clear are generation+lock gated so a
	// successor that started after we stopped generation A is not torn down.
	if deps.goos != "windows" {
		owned := finishOwnedGenerationCleanup(stateMountPoint, umountGenPID, umountGenCreation, umountReceipt, func() {
			if stoppedSupervisor && !mountStillActiveAfterUmount(mountPoint) {
				return
			}
			argv, err := umountArgv(deps.goos, deps.lookPath, mountPoint)
			if err != nil {
				runErr = err
				return
			}
			runErr = deps.run(argv)
			// Gate success on the authoritative kernel mount table: a lazy
			// (MNT_DETACH) detach clears /etc/mtab immediately while the
			// kernel entry lingers until the last reference (draining mount
			// daemon, open files) is reaped, and the stat probe cannot tell
			// the difference. waitForKernelMountEntryClear owns the whole
			// escalation ladder (helper retries, umount2, one lazy detach)
			// so it runs in one place under one budget (#928).
			//
			// The gate can poll for the whole --timeout while holding the
			// supervisor flock: deliberate, so a successor cannot mount over
			// a lingering entry mid-cleanup. A concurrent `drive9 mount` on
			// this mountpoint fails fast with lock contention instead of
			// waiting out the budget.
			if runErr == nil || stoppedSupervisor {
				runErr = waitForKernelMountEntryClear(mountPoint, *waitTimeout, deps)
			}
		})
		if !owned {
			// Successor already owns the mountpoint. Do not re-read pidfile,
			// wait on B, pack B's overlay, or fusermount B. Preserve A's errors.
			return errors.Join(stopErr, readWorkerExitError())
		}
	} else if stoppedSupervisor && !mountPointStillActive(mountPoint) {
		runErr = nil
	} else {
		argv, err := umountArgv(deps.goos, deps.lookPath, mountPoint)
		if err != nil {
			return err
		}
		runErr = deps.run(argv)
		if runErr != nil && stoppedSupervisor {
			if mountPointStillActive(mountPoint) {
				forceUnmountMountPointCLI(mountPoint)
			}
			if !mountPointStillActive(mountPoint) {
				runErr = nil
			}
		}
	}
	if deps.goos == "windows" {
		var (
			state mountstate.ProcessState
			path  string
		)
		if deps.readProcessState != nil {
			state, path, err = deps.readProcessState(stateMountPoint)
		} else {
			var pid int
			pid, path, err = deps.readPID(stateMountPoint)
			state = mountstate.ProcessState{PID: pid}
		}
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return runErr
			}
			if runErr != nil {
				return runErr
			}
			return err
		}

		if deps.terminateState == nil && deps.terminate == nil {
			if runErr != nil {
				return runErr
			}
			return fmt.Errorf("drive9 umount: no process terminator configured for Windows WebDAV mount")
		}

		if deps.terminateState != nil {
			err = deps.terminateState(state, *waitTimeout)
		} else {
			err = deps.terminate(state.PID, *waitTimeout)
		}
		if err != nil {
			if errors.Is(err, errMountProcessStateStale) || errors.Is(err, errMountProcessStateUnsafe) {
				if path != "" && deps.remove != nil {
					if removeErr := deps.remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) && runErr == nil {
						return fmt.Errorf("drive9 umount: remove mount pid file %s: %w", path, removeErr)
					}
				}
				if errors.Is(err, errMountProcessStateStale) {
					if deps.printErrf != nil {
						deps.printErrf("drive9 umount: removed stale mount pid file %s without terminating any process\n", path)
					}
					return runErr
				}
			}
			if runErr != nil {
				return runErr
			}
			return fmt.Errorf("%w (pid file: %s)", err, path)
		}
		if path != "" && deps.remove != nil {
			if err := deps.remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				if runErr != nil {
					return runErr
				}
				return fmt.Errorf("drive9 umount: remove mount pid file %s: %w", path, err)
			}
		}
		if runErr == nil {
			if err := runPackAfterUnmountIfRequested(deps, packState, packArchiveArgs, packPaths); err != nil {
				return err
			}
		}
		return runErr
	}

	runErr = errors.Join(runErr, stopErr)
	runErr = errors.Join(runErr, readWorkerExitError())
	state, path, stateOK, err := readUnmountProcessState(deps, stateMountPoint)
	if err != nil {
		if runErr != nil {
			return runErr
		}
		return err
	}
	if stateOK && state.MountKind == mountstate.MountKindWebDAV {
		if deps.terminateState != nil {
			err = deps.terminateState(state, *waitTimeout)
		} else if deps.terminate != nil {
			err = deps.terminate(state.PID, *waitTimeout)
		} else {
			err = fmt.Errorf("drive9 umount: no process terminator configured for WebDAV mount")
		}
		if err != nil {
			if errors.Is(err, errMountProcessStateStale) || errors.Is(err, errMountProcessStateUnsafe) {
				if path != "" && deps.remove != nil {
					if removeErr := deps.remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) && runErr == nil {
						return fmt.Errorf("drive9 umount: remove mount pid file %s: %w", path, removeErr)
					}
				}
				if errors.Is(err, errMountProcessStateStale) {
					if deps.printErrf != nil {
						deps.printErrf("drive9 umount: removed stale mount pid file %s without terminating any process\n", path)
					}
					return runErr
				}
			}
			if runErr != nil {
				return runErr
			}
			return fmt.Errorf("%w (pid file: %s)", err, path)
		}
		if path != "" && deps.remove != nil {
			if err := deps.remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				if runErr != nil {
					return runErr
				}
				return fmt.Errorf("drive9 umount: remove mount pid file %s: %w", path, err)
			}
		}
		if runErr != nil {
			return runErr
		}
		return runPackAfterUnmountIfRequested(deps, packState, packArchiveArgs, packPaths)
	}
	if runErr != nil {
		return runErr
	}
	if *waitTimeout == 0 {
		return runPackAfterUnmountIfRequested(deps, packState, packArchiveArgs, packPaths)
	}
	if !stateOK {
		return runPackAfterUnmountIfRequested(deps, packState, packArchiveArgs, packPaths)
	}
	if err := waitForPIDExit(state.PID, *waitTimeout, deps); err != nil {
		return fmt.Errorf("%w (pid file: %s)", err, path)
	}
	return runPackAfterUnmountIfRequested(deps, packState, packArchiveArgs, packPaths)
}

// Ignore stale records and records belonging to a successor at this path.
func unmountWorkerExitError(rec mountstate.ExitReason, pid int, creation uint64, requestedAt time.Time) error {
	if rec.PID != pid || pid <= 0 || requestedAt.IsZero() || rec.At.Before(requestedAt) {
		return nil
	}
	if rec.CreationTime != 0 && creation != 0 && rec.CreationTime != creation {
		return nil
	}
	if rec.Code == 0 {
		return nil
	}
	return fmt.Errorf("drive9 umount: worker pid %d exited with code %d (%s): %s; check mount logs and preserved recovery state", pid, rec.Code, rec.Reason, rec.Detail)
}

// drainMountBeforeUnmount quiesces a live fuse mount over its control socket.
// It returns an error when the mount cannot be reached or the drain reports
// pending work left behind; a mountpoint with no process state (already gone)
// and a Windows/WebDAV mount are not errors.
func drainMountBeforeUnmount(deps umountDeps, mountPoint string, state mountstate.ProcessState, readErr error, timeout time.Duration) error {
	if deps.requestDrain == nil {
		return nil
	}
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			// No mount process: nothing holds writes.
			return nil
		}
		return fmt.Errorf("read mount state to drain %s: %w", mountPoint, readErr)
	}
	if kind := strings.TrimSpace(string(state.MountKind)); kind != "" && kind != mountstate.MountKindFUSE {
		// Only the FUSE worker exposes the drain contract.
		return nil
	}
	socket := strings.TrimSpace(state.ControlSocket)
	if socket == "" {
		return fmt.Errorf("mount %s exposes no control socket, so pending writes cannot be verified", mountPoint)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout+5*time.Second)
	defer cancel()
	resp, derr := deps.requestDrain(ctx, socket, timeout)
	if derr != nil {
		return fmt.Errorf("drain %s: %w", mountPoint, derr)
	}
	if resp == nil {
		return nil
	}
	if !resp.OK {
		p := resp.Pending
		detail := resp.ErrorKind
		switch {
		case detail != "" && resp.Error != "":
			detail += ": " + resp.Error
		case detail == "":
			detail = resp.Error
		}
		if detail == "" {
			detail = "drain did not complete"
		}
		return fmt.Errorf("drain %s failed: %s (open_handles=%d dirty_handles=%d commit_queue=%d commit_bytes=%d uploader_queued=%d uploader_in_flight=%d)",
			mountPoint, detail, p.OpenHandles, p.DirtyHandles, p.CommitQueuePending, p.CommitQueueBytes, p.UploaderQueued, p.UploaderInFlight)
	}
	// A slow drain means the unmount waited for real work: say so, with the
	// phases that earned the time. A fast drain stays quiet.
	if deps.printErrf != nil && resp.DurationMS >= 1000 {
		deps.printErrf("drive9 umount: drained %s in %dms\n", mountPoint, resp.DurationMS)
	}
	return nil
}

func readUnmountProcessState(deps umountDeps, mountPoint string) (mountstate.ProcessState, string, bool, error) {
	if deps.readProcessState != nil {
		state, path, err := deps.readProcessState(mountPoint)
		if err == nil {
			return state, path, true, nil
		}
		if errors.Is(err, os.ErrNotExist) {
			return mountstate.ProcessState{}, path, false, nil
		}
		return mountstate.ProcessState{}, path, false, err
	}
	pid, path, err := deps.readPID(mountPoint)
	if err == nil {
		return mountstate.ProcessState{PID: pid}, path, true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return mountstate.ProcessState{}, path, false, nil
	}
	return mountstate.ProcessState{}, path, false, err
}

func validateUmountPackState(state mountstate.ProcessState) error {
	if strings.TrimSpace(state.LocalRoot) == "" {
		return fmt.Errorf("drive9 umount: --pack requires mount metadata with local_root")
	}
	if !filepath.IsAbs(state.LocalRoot) {
		return fmt.Errorf("drive9 umount: mount metadata local_root must be absolute, got %q", state.LocalRoot)
	}
	if strings.TrimSpace(state.RemoteRoot) == "" {
		return fmt.Errorf("drive9 umount: --pack requires mount metadata with remote_root")
	}
	return nil
}

func runPackAfterUnmountIfRequested(deps umountDeps, state mountstate.ProcessState, archives []string, paths []string) error {
	if len(archives) == 0 {
		return nil
	}
	if deps.packAfterUnmount == nil {
		return fmt.Errorf("drive9 umount: --pack is not available")
	}
	return deps.packAfterUnmount(context.Background(), state, append([]string(nil), archives...), append([]string(nil), paths...))
}

func prependPackArchiveArg(existing []string, archive string) []string {
	out := []string{archive}
	for _, value := range existing {
		if value == archive {
			continue
		}
		out = append(out, value)
	}
	return out
}

func defaultPackAfterUnmount(ctx context.Context, state mountstate.ProcessState, archives []string, paths []string) error {
	c, err := packClientFromMountState(state)
	if err != nil {
		return err
	}
	warmCtx, cancel := context.WithTimeout(ctx, fsClientWarmTimeout)
	c.Warm(warmCtx)
	cancel()
	localRoot, err := mountstate.LayerLocalRoot(state.LocalRoot, state.LayerID)
	if err != nil {
		return err
	}
	opts := packOptions{
		LocalRoot:        localRoot,
		RemoteRoot:       state.RemoteRoot,
		Profile:          state.Profile,
		Paths:            append([]string(nil), paths...),
		ProfilePackPaths: append([]string(nil), state.PackPaths...),
	}
	for _, archiveArg := range archives {
		archiveClient, archivePath, err := clientForRemoteArchiveArg(c, archiveArg)
		if err != nil {
			return err
		}
		if err := packRemoteArchive(ctx, archiveClient, archivePath, opts); err != nil {
			return fmt.Errorf("drive9 umount: pack %s: %w", archiveArg, err)
		}
	}
	return nil
}

type mountPackAuth struct {
	Server string
	APIKey string
	Token  string
}

func packClientFromMountState(state mountstate.ProcessState) (*client.Client, error) {
	auth, err := packAuthFromMountState(state)
	if err != nil {
		return nil, err
	}
	var c *client.Client
	if auth.Token != "" {
		c = client.NewWithToken(auth.Server, auth.Token)
	} else {
		c = client.New(auth.Server, auth.APIKey)
	}
	if state.LayerID != "" {
		return c.WithView(client.ViewBinding{LayerID: state.LayerID})
	}
	return c, nil
}

func packAuthFromMountState(state mountstate.ProcessState) (mountPackAuth, error) {
	server := strings.TrimSpace(state.Server)
	kind := strings.TrimSpace(state.CredentialKind)
	apiKey := strings.TrimSpace(state.APIKey)
	token := strings.TrimSpace(state.Token)
	switch kind {
	case mountstate.CredentialKindAPIKey:
		if apiKey == "" {
			return mountPackAuth{}, fmt.Errorf("drive9 umount: mount metadata is missing API key")
		}
		if server == "" {
			return mountPackAuth{}, fmt.Errorf("drive9 umount: mount metadata is missing server")
		}
		return mountPackAuth{Server: server, APIKey: apiKey}, nil
	case mountstate.CredentialKindToken:
		if token == "" {
			return mountPackAuth{}, fmt.Errorf("drive9 umount: mount metadata is missing delegated token")
		}
		if server == "" {
			return mountPackAuth{}, fmt.Errorf("drive9 umount: mount metadata is missing server")
		}
		return mountPackAuth{Server: server, Token: token}, nil
	case "":
		if apiKey != "" || token != "" {
			if server == "" {
				return mountPackAuth{}, fmt.Errorf("drive9 umount: mount metadata is missing server")
			}
			return mountPackAuth{Server: server, APIKey: apiKey, Token: token}, nil
		}
	default:
		return mountPackAuth{}, fmt.Errorf("drive9 umount: unsupported mount credential kind %q", kind)
	}

	// Compatibility for pid files written before mount credential snapshots.
	r := ResolveCredentials()
	if server == "" {
		server = r.Server
	}
	switch r.Kind {
	case CredentialOwner, CredentialFSScoped:
		apiKey = r.APIKey
	case CredentialDelegated:
		token = r.Token
	}
	if server == "" {
		return mountPackAuth{}, fmt.Errorf("drive9 umount: mount metadata is missing server")
	}
	if apiKey == "" && token == "" {
		return mountPackAuth{}, fmt.Errorf("drive9 umount: mount metadata is missing credentials")
	}
	return mountPackAuth{Server: server, APIKey: apiKey, Token: token}, nil
}

// fusermountClearRetries is how many times waitForKernelMountEntryClear
// re-issues the binary unmount helper before escalating — enough to ride out
// transient EBUSY without spamming helper stderr.
const fusermountClearRetries = 3

// kernelEntryClearPollInterval is how often waitForKernelMountEntryClear
// re-checks the kernel mount table while a lingering entry is reaped.
const kernelEntryClearPollInterval = 500 * time.Millisecond

// waitForKernelMountEntryClear blocks until the kernel mount-table entry for
// mountPoint is gone, bounded by timeout. The check is authoritative
// (/proc/self/mountinfo on Linux): a lazy (MNT_DETACH) detach removes the
// /etc/mtab entry immediately while the kernel entry lingers until the
// mount's last reference is reaped, and stat-based probes cannot see the
// difference (#928).
//
// Escalation ladder, in order: non-lazy helper retries (EBUSY is
// transient), one direct umount2 (fusermount refuses leftovers whose mtab
// entry is gone; where unsupported, one final helper attempt instead so the
// real helper error stays the reported one), then a single lazy detach —
// after which path-based unmounts can no longer target the detached
// superblock and the loop only polls until the kernel reaps the entry.
// timeout <= 0 verifies once without attempting any unmount. The only
// outcomes are a cleared table or a bounded, reported failure; the budget
// is enforced by deadline checks before each attempt, capped sleeps, and a
// command timeout on every helper run. Overshoot past the deadline is
// bounded by the in-flight costs of the last iteration started before it:
// each helper command up to umountCommandTimeout (5s), and each
// mountStillActiveAfterUmount probe up to one bounded symlink resolution
// (2s on a wedged endpoint) — an iteration can run a helper plus two
// probes, and the post-loop verification adds one more probe.
func waitForKernelMountEntryClear(mountPoint string, timeout time.Duration, deps umountDeps) error {
	if !mountStillActiveAfterUmount(mountPoint) {
		return nil
	}
	if timeout <= 0 {
		return fmt.Errorf("drive9 umount: kernel mount-table entry for %s still present after unmount (--timeout 0 verifies once without waiting)", mountPoint)
	}
	if deps.printErrf != nil {
		deps.printErrf("drive9 umount: waiting for kernel mount-table entry for %s to clear\n", mountPoint)
	}
	deadline := deps.now().Add(timeout)
	attempt := 0
	lazyDone := false
	var lastErr error
	runHelper := func() error {
		argv, err := umountArgv(deps.goos, deps.lookPath, mountPoint)
		if err != nil {
			return err
		}
		return deps.run(argv)
	}
	for deps.now().Before(deadline) {
		if lazyDone {
			// After the lazy detach, path-based unmounts cannot target the
			// detached superblock; poll until the kernel reaps the entry.
			if !mountStillActiveAfterUmount(mountPoint) {
				return nil
			}
		} else {
			attempt++
			var err error
			switch {
			case attempt <= fusermountClearRetries:
				err = runHelper()
			case deps.unmountSyscall != nil:
				err = deps.unmountSyscall(mountPoint)
			default:
				// No umount2 rung on this platform: one final helper attempt
				// before the lazy detach; its real error stays the reported
				// one instead of an "unsupported" placeholder.
				err = runHelper()
			}
			if err != nil {
				lastErr = err
			}
			if !mountStillActiveAfterUmount(mountPoint) {
				return nil
			}
			if attempt > fusermountClearRetries {
				// Helper retries and (where present) the direct umount2 both
				// failed to clear the entry: the last rung is a single lazy
				// detach, then poll-only.
				lazyDone = true
				forceUnmountAfterUmount(mountPoint)
				if !mountStillActiveAfterUmount(mountPoint) {
					return nil
				}
			}
		}
		sleepFor := deadline.Sub(deps.now())
		if sleepFor > kernelEntryClearPollInterval {
			sleepFor = kernelEntryClearPollInterval
		}
		if sleepFor > 0 {
			deps.sleep(sleepFor)
		}
	}
	if !mountStillActiveAfterUmount(mountPoint) {
		return nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("entry still listed")
	}
	return fmt.Errorf("drive9 umount: kernel mount-table entry for %s still present after unmount (waited %s): %w", mountPoint, timeout, lastErr)
}

func waitForPIDExit(pid int, timeout time.Duration, deps umountDeps) error {
	if pid <= 0 {
		return fmt.Errorf("invalid mount process pid %d", pid)
	}
	deadline := deps.now().Add(timeout)
	for {
		if !deps.pidAlive(pid) {
			return nil
		}
		if !deps.now().Before(deadline) {
			if deps.printErrf != nil {
				deps.printErrf("drive9 umount: mount process pid %d still running after %s\n", pid, timeout)
			}
			return fmt.Errorf("drive9 umount: mount process pid %d still running after %s", pid, timeout)
		}
		deps.sleep(100 * time.Millisecond)
	}
}

func processAlive(pid int) bool {
	return processAliveImpl(pid)
}

var waitForProcessExit = waitForProcessExitByPID

func terminateProcess(pid int, waitTimeout time.Duration) error {
	// Legacy hard kill used by paths that must not wait on graceful drain.
	return terminateProcessWithSignal(pid, waitTimeout, true)
}

var errMountForcedStop = errors.New("graceful mount shutdown failed; forced termination")

// terminateProcessGraceful sends SIGTERM first, then SIGKILL after waitTimeout.
// A successful kill is cleanup, not a successful graceful shutdown.
func terminateProcessGraceful(pid int, waitTimeout time.Duration) error {
	return terminateProcessWithSignal(pid, waitTimeout, false)
}

func terminateProcessWithSignal(pid int, waitTimeout time.Duration, killOnly bool) error {
	if pid <= 0 {
		return fmt.Errorf("invalid mount process pid %d", pid)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	forced := false
	if killOnly {
		err = process.Kill()
	} else {
		err = process.Signal(syscall.SIGTERM)
		if err != nil {
			if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
				return nil
			}
			// Fall back to kill if SIGTERM fails, retaining the failure.
			forced = true
			err = process.Kill()
		}
	}
	if err != nil {
		if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
			err = nil
		} else {
			return err
		}
	}
	if waitTimeout > 0 {
		if waitErr := waitForProcessExit(pid, waitTimeout); waitErr != nil {
			// Escalate to SIGKILL after grace.
			_ = process.Kill()
			killErr := waitForProcessExit(pid, 5*time.Second)
			if !killOnly {
				return errors.Join(fmt.Errorf("%w: pid %d did not exit within %s: %v", errMountForcedStop, pid, waitTimeout, waitErr), killErr)
			}
			return killErr
		}
		if forced {
			return errMountForcedStop
		}
		return nil
	}
	if forced {
		return errMountForcedStop
	}
	return err
}

// resolveMountCredentials selects the (server, apiKey, token) triple that a
// fresh mount will be bound to. It locks the principal kind at mount time
// per Invariant #3 - once this function returns, the chosen credential is
// fixed for the mount's lifetime. An explicit --api-key flag always means
// owner; delegated JWTs only reach this layer through the active context
// or DRIVE9_VAULT_TOKEN (resolver output).
//
// Returned token is non-empty iff the resolver produced a delegated
// credential and no --api-key flag was passed. apiKey and token are
// mutually exclusive; exactly one is non-empty on success.
func resolveMountCredentials(r ResolvedCredentials, flagServer, flagAPIKey string) (server, apiKey, token string, err error) {
	server = flagServer
	if server == "" {
		server = r.Server
	}

	apiKey = flagAPIKey
	if apiKey == "" {
		switch r.Kind {
		case CredentialOwner, CredentialFSScoped:
			apiKey = r.APIKey
		case CredentialDelegated:
			token = r.Token
		}
	}

	if server == "" {
		return "", "", "", fmt.Errorf("drive9 server URL required (--server, $%s, or `drive9 ctx`)", EnvServer)
	}
	if apiKey == "" && token == "" {
		return "", "", "", fmt.Errorf("owner API key or delegated token required (--api-key, $%s, $%s, or `drive9 ctx`)", EnvAPIKey, EnvVaultToken)
	}
	return server, apiKey, token, nil
}

func umountArgv(goos string, lookPath func(string) (string, error), mountPoint string) ([]string, error) {
	if goos == "windows" {
		normalizedMountPoint, err := normalizeWebDAVMountPoint(goos, mountPoint)
		if err != nil {
			return nil, err
		}
		return []string{"net", "use", normalizedMountPoint, "/delete", "/y"}, nil
	}
	if goos == "darwin" {
		return []string{"umount", mountPoint}, nil
	}
	if _, err := lookPath("fusermount3"); err == nil {
		return []string{"fusermount3", "-u", mountPoint}, nil
	}
	if _, err := lookPath("fusermount"); err == nil {
		return []string{"fusermount", "-u", mountPoint}, nil
	}
	if _, err := lookPath("umount"); err == nil {
		return []string{"umount", mountPoint}, nil
	}
	return nil, fmt.Errorf("umount: no supported unmount binary found (tried fusermount3, fusermount, umount)")
}

// parseExtensionsFlag splits the --extensions value; empty entries and
// surrounding spaces are dropped. An empty value means "wire the default
// full set" (handled inside fuse.Mount).
func parseExtensionsFlag(v string) []string {
	var out []string
	for _, part := range strings.Split(v, ",") {
		if name := strings.TrimSpace(part); name != "" {
			out = append(out, name)
		}
	}
	return out
}

// refuseMigratedSourceMount closes the source-region mount path once the
// controller has recorded the first target write. The check is best-effort for
// old servers or transient status failures: the mount itself still enforces
// auth and the read-only fence. A confirmed migrated state is terminal.
func refuseMigratedSourceMount(ctx context.Context, server, apiKey, token string) error {
	if strings.TrimSpace(server) == "" {
		return nil
	}
	var c *client.Client
	if strings.TrimSpace(token) != "" {
		c = client.NewWithToken(server, token)
	} else {
		c = client.New(server, apiKey)
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	state, err := c.GetMigrationState(callCtx)
	if err != nil {
		return nil
	}
	if state == "migrated" {
		return fmt.Errorf("drive9 mount: tenant migration is complete (migrated); the source region is no longer mountable, mount the target region instead")
	}
	return nil
}
