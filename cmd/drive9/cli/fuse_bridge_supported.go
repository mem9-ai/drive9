//go:build !windows

package cli

import (
	"fmt"

	drive9fuse "github.com/mem9-ai/drive9/pkg/fuse"
	"github.com/mem9-ai/drive9/pkg/vaultfs"
)

func mountLayerConfigError(action string, err error) error {
	return drive9fuse.ExitStartupPermanentErr(action, err)
}

func classifyMountLayerLookupError(ref string, err error) error {
	return drive9fuse.ClassifyLayerStartupError(fmt.Sprintf("resolve layer %q", ref), err)
}

func mountFuseImpl(opts *mountFuseOptions) error {
	if opts.OmitProcessStateCredentials {
		if err := hardenMountCredentialProcess(); err != nil {
			return fmt.Errorf("protect non-persistent mount credential: %w", err)
		}
	}
	var defaultOwner *drive9fuse.Owner
	if opts.DefaultOwner != "" {
		owner, err := drive9fuse.ParseOwner(opts.DefaultOwner)
		if err != nil {
			return err
		}
		defaultOwner = owner
	}
	mode, err := toDrive9FuseSyncMode(opts.SyncMode)
	if err != nil {
		return err
	}
	writePolicy, err := toDrive9FuseWritePolicy(opts.WritePolicy)
	if err != nil {
		return err
	}
	return drive9fuse.Mount(&drive9fuse.MountOptions{
		Server:                      opts.Server,
		PublishedTools:              opts.PublishedTools,
		APIKey:                      opts.APIKey,
		Token:                       opts.Token,
		MountPoint:                  opts.MountPoint,
		RemoteRoot:                  opts.RemoteRoot,
		RemoteRootDefaulted:         opts.RemoteRootDefaulted,
		CacheDir:                    opts.CacheDir,
		CacheSize:                   opts.CacheSize,
		ReadCacheMaxFileBytes:       opts.ReadCacheMaxFileBytes,
		ReadCacheTTL:                opts.ReadCacheTTL,
		DiskReadCacheSize:           opts.DiskReadCacheSize,
		ExtentCacheSize:             opts.ExtentCacheSize,
		DiskReadCacheFreeRatio:      opts.DiskReadCacheFreeRatio,
		DirTTL:                      opts.DirTTL,
		AttrTTL:                     opts.AttrTTL,
		EntryTTL:                    opts.EntryTTL,
		FlushDebounce:               opts.FlushDebounce,
		LookupRetryCount:            opts.LookupRetryCount,
		LookupRetryTimeout:          opts.LookupRetryTimeout,
		LegacyDirStatFallback:       opts.LegacyDirStatFallback,
		ReadDirPrefetch:             opts.ReadDirPrefetch,
		PrefetchMaxFiles:            opts.PrefetchMaxFiles,
		PrefetchMaxFileBytes:        opts.PrefetchMaxFileBytes,
		PrefetchMaxBytes:            opts.PrefetchMaxBytes,
		PrefetchTimeout:             opts.PrefetchTimeout,
		TrustLocalEvents:            opts.TrustLocalEvents,
		Exclusive:                   opts.Exclusive,
		KernelWritebackCache:        opts.KernelWritebackCache,
		BlockCacheDirs:              opts.BlockCacheDirs,
		BlockCacheVerifyCRC:         opts.BlockCacheVerifyCRC,
		SyncMode:                    mode,
		WritePolicy:                 writePolicy,
		WritebackLazyStaging:        opts.WritebackLazyStaging,
		WritebackSyncWindow:         opts.WritebackSyncWindow,
		Profile:                     opts.Profile,
		LayerRef:                    opts.LayerRef,
		LocalRoot:                   opts.LocalRoot,
		LocalizeQuotaBytes:          opts.LocalizeQuotaBytes,
		LocalizeFreeRatio:           opts.LocalizeFreeRatio,
		LocalOnlyPatterns:           opts.LocalOnlyPatterns,
		LocalGitignoreAwarePatterns: opts.LocalGitignoreAwarePatterns,
		RemoteOnlyPatterns:          opts.RemoteOnlyPatterns,
		// The CLI resolves the effective profile (builtin or custom) into the
		// pattern lists above, so FUSE must not add builtin defaults again by
		// profile name.
		DisableBuiltinOverlayDefaults: true,
		PackPaths:                     opts.PackPaths,
		ExtentPaths:                   opts.ExtentPaths,
		UploadConcurrency:             opts.UploadConcurrency,
		DirCacheMaxEntries:            opts.DirCacheMaxEntries,
		CommitQueueMaxPending:         opts.CommitQueueMaxPending,
		WriteBackBatchWindow:          opts.WriteBackBatchWindow,
		WriteBackBatchMaxFiles:        opts.WriteBackBatchMaxFiles,
		WriteBackBatchMaxBytes:        opts.WriteBackBatchMaxBytes,
		WriteCacheFreeRatio:           opts.WriteCacheFreeRatio,
		WriteCacheSizeMB:              opts.WriteCacheSizeMB,
		MemoryBudget:                  opts.MemoryBudget,
		MemoryBudgetMode:              opts.MemoryBudgetMode,
		ReadAheadKB:                   opts.ReadAheadKB,
		ReadConcurrency:               opts.ReadConcurrency,
		ParallelReadConcurrency:       opts.ParallelReadConcurrency,
		ParallelReadBlockSize:         opts.ParallelReadBlockSize,
		SyncRead:                      opts.SyncRead,
		DirectMountStrict:             opts.DirectMountStrict,
		BootstrapMain:                 opts.BootstrapMain,
		GVisorCompat:                  opts.GVisorCompat,
		LegacyInterruptibleMutations:  opts.LegacyInterruptibleMutations,
		AllowOther:                    opts.AllowOther,
		ReadOnly:                      opts.ReadOnly,
		Debug:                         opts.Debug,
		PerfCounters:                  opts.PerfCounters,
		EnableGitWorkspaces:           opts.LocalRoot != "",
		Extensions:                    opts.Extensions,
		Profiling: drive9fuse.ProfilingOptions{
			CPUProfileDuration:  opts.ProfileCPUDuration,
			CPUProfileInterval:  opts.ProfileCPUInterval,
			HeapProfilePath:     opts.ProfileHeap,
			ProfileDir:          opts.ProfileDir,
			HeapProfileInterval: opts.ProfileHeapInterval,
			PprofAddr:           opts.PprofAddr,
			PerfSamplesPath:     opts.PerfSamplesPath,
			PerfSampleInterval:  opts.PerfSampleInterval,
			PerfMaxSamples:      opts.PerfMaxSamples,
			PerfMaxSampleFiles:  opts.PerfMaxSampleFiles,
			PerfMaxProfileFiles: opts.PerfMaxProfileFiles,
		},
		Supervised: opts.Supervised,
		// Supervised workers do not own the global pidfile; the supervisor does.
		SkipProcessState:            opts.Supervised,
		OmitProcessStateCredentials: opts.OmitProcessStateCredentials,
		DefaultOwner:                defaultOwner,
	})
}

func mountVaultImpl(opts *vaultMountOptions) error {
	return vaultfs.MountVault(&vaultfs.VaultMountOptions{
		Server:     opts.Server,
		APIKey:     opts.APIKey,
		Token:      opts.Token,
		MountPoint: opts.MountPoint,
		DirTTL:     opts.DirTTL,
		AllowOther: opts.AllowOther,
		Debug:      opts.Debug,
	})
}

func toDrive9FuseSyncMode(mode fuseSyncMode) (drive9fuse.SyncMode, error) {
	switch mode {
	case fuseSyncModeAuto:
		return drive9fuse.SyncAuto, nil
	case fuseSyncModeInteractive:
		return drive9fuse.SyncInteractive, nil
	case fuseSyncModeStrict:
		return drive9fuse.SyncStrict, nil
	default:
		return drive9fuse.SyncAuto, fmt.Errorf("unknown sync mode %q", mode)
	}
}

func toDrive9FuseWritePolicy(policy fuseWritePolicy) (drive9fuse.WritePolicy, error) {
	switch policy {
	case fuseWritePolicyWriteBack:
		return drive9fuse.WritePolicyWriteBack, nil
	case fuseWritePolicyCloseSync:
		return drive9fuse.WritePolicyCloseSync, nil
	case fuseWritePolicyWriteSync:
		return drive9fuse.WritePolicyWriteSync, nil
	default:
		return drive9fuse.WritePolicyWriteBack, fmt.Errorf("unknown write policy %q", policy)
	}
}
