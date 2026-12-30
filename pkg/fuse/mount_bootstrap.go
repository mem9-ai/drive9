package fuse

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

// prepareMainBootstrap runs once in the worker before the switch journal
// opens. Layer selection, binding restoration and WAL checks remain local.
func prepareMainBootstrap(ctx context.Context, cfg *MountConfig, cl *client.Client, root string) error {
	if !cfg.Exclusive || root != "/" || cfg.LayerRef != "" || cfg.Token != "" || len(cfg.Extensions) > 0 ||
		cfg.publishedBinding != nil || cfg.publishedTools != nil || cfg.PublishedTools != nil {
		return warmLegacyMount(ctx, cl)
	}
	probeCtx, cancel := context.WithTimeout(ctx, v2StartupStatusProbeTimeout)
	defer cancel()
	start := time.Now()
	var setup atomic.Int64
	if cfg.SyncMode == "" || cfg.SyncMode == "auto" {
		// Observe connection setup instead of charging tenant SQL time to
		// network latency. Reused connections retain the legacy HEAD probe.
		probeCtx = httptrace.WithClientTrace(probeCtx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
			if !info.Reused {
				setup.Store(int64(time.Since(start)))
			}
		}})
	}
	boot, err := cl.MountBootstrap(probeCtx, cfg.EnableGitWorkspaces)
	if errors.Is(err, client.ErrMountBootstrapUnsupported) {
		return warmLegacyMount(ctx, cl)
	}
	if err != nil {
		var status *client.StatusError
		if errors.As(err, &status) {
			if status.Code == "TENANT_MIGRATED" {
				return migratedMountError()
			}
			switch status.StatusCode {
			case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusConflict, http.StatusNotImplemented:
				return ExitStartupPermanentErr("mount bootstrap", err)
			}
		}
		return ExitStartupTransientErr("mount bootstrap", err)
	}
	if strings.TrimSpace(boot.Tenant.MigrationState) == "migrated" {
		return migratedMountError()
	}
	if duration := time.Duration(setup.Load()); duration > 0 {
		cfg.SyncMode = syncModeForRTT(duration)
	}
	s := cfg.startup
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := applyStartupStatus(boot.Tenant.Status, s.readOnly); err != nil {
		return err
	}
	s.probe = v2MainProbe{supported: true, caps: boot.Capabilities, permanent: true}
	s.probed, s.statusChecked = true, true
	cfg.initialBootstrap = boot
	cfg.bootstrapStart = start
	return nil
}

func warmLegacyMount(ctx context.Context, cl *client.Client) error {
	callCtx, cancel := context.WithTimeout(ctx, v2StartupStatusProbeTimeout)
	defer cancel()
	// Match the best-effort migration gate on pre-bootstrap servers. The
	// normal capabilities and fresh lifecycle checks still run afterwards.
	state, _ := cl.WarmMountStatus(callCtx)
	if state == "migrated" {
		return migratedMountError()
	}
	return nil
}

func migratedMountError() error {
	return ExitStartupPermanentErr("tenant migration is complete (migrated), mount the target region instead", nil)
}
