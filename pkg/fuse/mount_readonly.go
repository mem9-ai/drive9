package fuse

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/mem9-ai/drive9/pkg/client"
	inofspublished "github.com/mem9-ai/drive9/pkg/inofs/extensions/published"
	"github.com/mem9-ai/drive9/pkg/logger"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

const v2StartupStatusProbeTimeout = 5 * time.Second

type mountReadOnlyState = inofspublished.ReadOnlyState

// publishedBindingInput is the optional persisted Main binding seed supplied
// by mount restore. buildV2MainRuntime installs it as an unprobed target.
type publishedBindingInput struct {
	Path string
	FSID string
}

type v2MainProbe struct {
	supported bool
	caps      *client.V2MetaCapabilitiesResponse
	reason    string
	cause     error
	permanent bool
	logKind   string
}

// mountStartupState is shared by prepareMountView, runtime rebuilds, and the
// view switch so startup status is fetched at most once and the read-only state
// has a single mount-lifetime owner.
type mountStartupState struct {
	mu            sync.Mutex
	readOnly      *mountReadOnlyState
	probed        bool
	probe         v2MainProbe
	statusChecked bool
}

func newMountStartupState(initialReadOnly bool) *mountStartupState {
	return &mountStartupState{readOnly: inofspublished.NewReadOnlyState(initialReadOnly)}
}

func (cfg MountConfig) startupState() *mountStartupState {
	if cfg.startup != nil {
		return cfg.startup
	}
	return newMountStartupState(cfg.ReadOnly)
}

func (s *mountStartupState) probeMain(ctx context.Context, cfg MountConfig, cl *client.Client, binding mountstate.SwitchBinding) v2MainProbe {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.probed {
		s.probe = probeV2MainEligibility(ctx, cfg, cl, binding)
		s.probed = true
	}
	return s.probe
}

func (s *mountStartupState) ensureStatus(ctx context.Context, cl *client.Client) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.statusChecked || !s.probe.supported {
		return nil
	}
	if err := checkFreshStartupStatus(ctx, cl, s.readOnly); err != nil {
		return err
	}
	s.statusChecked = true
	return nil
}

func probeV2MainEligibility(ctx context.Context, cfg MountConfig, cl *client.Client, binding mountstate.SwitchBinding) v2MainProbe {
	if cl == nil {
		return v2MainProbe{reason: "missing API client", permanent: true}
	}
	if binding.LayerID != "" {
		return v2MainProbe{reason: fmt.Sprintf("mount targets layer %q", binding.LayerID), permanent: true}
	}
	if cfg.publishedTools != nil {
		return v2MainProbe{reason: "published tools overlay requires legacy runtime", permanent: true}
	}
	if len(cfg.Extensions) > 0 {
		return v2MainProbe{reason: "explicit --extensions requires legacy runtime", permanent: true}
	}

	probeCtx, cancel := context.WithTimeout(ctx, v2CapabilitiesProbeTimeout)
	defer cancel()
	caps, err := cl.V2MetaCapabilities(probeCtx, client.V2MetaView{Kind: client.V2MetaViewMain})
	if err != nil {
		if client.IsV2MetaUnsupported(err) {
			return v2MainProbe{
				reason:    "server does not support /v2/meta/*",
				cause:     err,
				permanent: true,
				logKind:   "unsupported",
			}
		}
		permanent := client.IsV2MetaUnauthorized(err) || client.IsV2MetaAccessDenied(err)
		var protocolErr *client.V2MetaProtocolError
		var metaErr *client.V2MetaError
		if errors.As(err, &protocolErr) {
			permanent = true
		} else if errors.As(err, &metaErr) {
			switch metaErr.StatusCode {
			case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden,
				http.StatusNotFound, http.StatusConflict, http.StatusNotImplemented:
				permanent = true
			}
		}
		return v2MainProbe{
			reason:    "v2 capabilities probe failed",
			cause:     err,
			permanent: permanent,
			logKind:   "probe_failed",
		}
	}
	if caps == nil || !slices.Contains(caps.SupportedViews, string(client.V2MetaViewMain)) {
		return v2MainProbe{
			reason:    "server did not advertise v2 main view",
			permanent: true,
			logKind:   "no_main",
		}
	}
	return v2MainProbe{supported: true, caps: caps, permanent: true}
}

func checkFreshStartupStatus(ctx context.Context, cl *client.Client, state *mountReadOnlyState) error {
	if cl == nil {
		return ExitStartupPermanentErr("fetch tenant status", errors.New("missing API client"))
	}
	probeCtx, cancel := context.WithTimeout(ctx, v2StartupStatusProbeTimeout)
	defer cancel()
	status, err := cl.GetTenantStatus(probeCtx)
	if err != nil {
		var statusErr *client.StatusError
		if errors.As(err, &statusErr) &&
			(statusErr.StatusCode == http.StatusUnauthorized || statusErr.StatusCode == http.StatusForbidden) {
			return ExitStartupPermanentErr("tenant status authorization denied", err)
		}
		return ExitStartupTransientErr("fetch tenant status", err)
	}
	return applyStartupStatus(status, state)
}

func applyStartupStatus(status string, state *mountReadOnlyState) error {
	switch status {
	case "active", "read_only":
		return nil
	case "published":
		state.SetInitial(true)
		state.Latch()
		return nil
	case "failed", "suspended", "deleting", "deleted":
		return ExitStartupPermanentErr(fmt.Sprintf("tenant status %q", status), nil)
	case "publishing", "pending", "provisioning", "restoring":
		return ExitStartupTransientErr(fmt.Sprintf("tenant status %q", status), nil)
	default:
		return ExitStartupTransientErr(fmt.Sprintf("tenant status %q is not ready", status), nil)
	}
}

func requiredV2StartupError(probe v2MainProbe) error {
	detail := "published binding requires v2 main runtime"
	if probe.reason != "" {
		detail += ": " + probe.reason
	}
	if probe.permanent {
		return ExitStartupPermanentErr(detail, probe.cause)
	}
	return ExitStartupTransientErr(detail, probe.cause)
}

// prepareV2MainStartup runs before the switch journal is opened. It performs
// only eligibility/capability probing and the one fresh status gate; pending
// staging/WAL checks stay in resolveV2Startup after the journal is available.
func prepareV2MainStartup(ctx context.Context, cfg MountConfig, cl *client.Client, binding mountstate.SwitchBinding) error {
	if binding.LayerID != "" {
		return nil
	}
	startup := cfg.startupState()
	probe := startup.probeMain(ctx, cfg, cl, binding)
	if !probe.supported {
		if cfg.publishedBinding != nil {
			return requiredV2StartupError(probe)
		}
		return nil
	}
	return startup.ensureStatus(ctx, cl)
}

func logV2Fallback(ctx context.Context, cfg MountConfig, remoteRoot string, probe v2MainProbe) {
	switch probe.logKind {
	case "unsupported":
		logger.Info(ctx, "v2_meta_unsupported_using_legacy_runtime",
			zap.String("server", cfg.Server),
			zap.String("remote_root", remoteRoot),
			zap.Error(probe.cause))
	case "probe_failed":
		logger.Warn(ctx, "v2_meta_capabilities_probe_failed_using_legacy_runtime",
			zap.String("server", cfg.Server),
			zap.String("remote_root", remoteRoot),
			zap.Error(probe.cause))
	case "no_main":
		logger.Info(ctx, "v2_meta_main_view_not_advertised_using_legacy_runtime",
			zap.String("server", cfg.Server),
			zap.String("remote_root", remoteRoot))
	}
}

func refuseV2LegacyFallback(reason string, cause error, v2Pending bool, v2Detail string) (*client.V2MetaCapabilitiesResponse, bool, error) {
	if !v2Pending {
		return nil, false, nil
	}
	if cause != nil {
		return nil, false, fmt.Errorf(
			"fuse: refusing fallback to legacy runtime while uncommitted v2 writeback staging exists (%s); restore v2 connectivity or recover pending WAL before remounting (%s: %w)",
			v2Detail, reason, cause,
		)
	}
	return nil, false, fmt.Errorf(
		"fuse: refusing fallback to legacy runtime while uncommitted v2 writeback staging exists (%s); recover pending WAL on v2 main runtime before switching (%s)",
		v2Detail, reason,
	)
}

// resolveV2Startup combines cached eligibility/status with the pending
// staging/WAL decision. Direct buildViewRuntime callers get a fresh startup
// state; prepareMountView and runtime rebuilds reuse the shared one.
func resolveV2Startup(
	ctx context.Context,
	cfg MountConfig,
	cl *client.Client,
	remoteRoot, cacheBase, mountHash string,
	binding mountstate.SwitchBinding,
) (*client.V2MetaCapabilitiesResponse, bool, error) {
	startup := cfg.startupState()
	if cfg.publishedBinding != nil && binding.LayerID != "" {
		return nil, false, ExitStartupPermanentErr(
			"published binding requires v2 main runtime",
			errors.New("mount targets a layer view"),
		)
	}

	if binding.LayerID != "" {
		if startup.readOnly.Active() {
			return nil, false, nil
		}
		var v2Pending bool
		var v2Detail string
		if cacheBase != "" && mountHash != "" {
			v2Pending, v2Detail = hasV2PendingStaging(cacheBase, mountHash)
		}
		return refuseV2LegacyFallback(fmt.Sprintf("mount targets layer %q", binding.LayerID), nil, v2Pending, v2Detail)
	}

	probe := startup.probeMain(ctx, cfg, cl, binding)
	if !probe.supported && cfg.publishedBinding != nil {
		return nil, false, requiredV2StartupError(probe)
	}
	if probe.supported {
		if err := startup.ensureStatus(ctx, cl); err != nil {
			return nil, false, err
		}
	} else {
		logV2Fallback(ctx, cfg, remoteRoot, probe)
	}
	if startup.readOnly.Active() {
		if probe.supported {
			return probe.caps, true, nil
		}
		return nil, false, nil
	}

	var v2Pending bool
	var v2Detail string
	if cacheBase != "" && mountHash != "" {
		v2Pending, v2Detail = hasV2PendingStaging(cacheBase, mountHash)
	}
	if !probe.supported {
		return refuseV2LegacyFallback(probe.reason, probe.cause, v2Pending, v2Detail)
	}
	if cacheBase != "" && mountHash != "" {
		if pending, detail := hasLegacyPendingStaging(cacheBase, mountHash); pending {
			if cfg.publishedBinding != nil {
				return nil, false, ExitStartupTransientErr(
					"recover pending legacy writeback before mounting with a published fs binding: "+detail, nil,
				)
			}
			logger.Warn(ctx, "legacy_pending_staging_detected_using_legacy_runtime",
				zap.String("server", cfg.Server),
				zap.String("remote_root", remoteRoot),
				zap.String("mount_hash", mountHash),
				zap.String("detail", detail))
			if v2Pending {
				return refuseV2LegacyFallback("legacy staging also pending: "+detail, nil, v2Pending, v2Detail)
			}
			return nil, false, nil
		}
	}
	return probe.caps, true, nil
}
