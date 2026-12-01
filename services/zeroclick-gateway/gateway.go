package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	sellers "cdn.zeroclick.io/sdks/sellers-go"
	"cdn.zeroclick.io/sdks/sellers-go/stateful"
)

const (
	defaultListenAddr        = ":8090"
	defaultRegionCode        = "aws-us-east-1"
	defaultDrive9Server      = "https://aws-us-east-1.drive9.ai"
	defaultStateFile         = "./state.json"
	defaultEnvFile           = "./.zeroclick.env"
	defaultReconcileInterval = 3 * time.Second
	maxRequestBodyBytes      = 1 << 20 // 1 MiB
)

type GatewayConfig struct {
	ListenAddr        string
	RegionCode        string
	Drive9Server      string
	SigningSecrets    map[string]string
	Plans             PlanCatalog
	AdminToken        string
	ReconcileInterval time.Duration
	Now               func() time.Time
	Logger            *log.Logger
}

type Gateway struct {
	cfg    GatewayConfig
	store  AccountStore
	cipher *KeyCipher
	drive9 Drive9Client
	now    func() time.Time
	logger *log.Logger

	wakeCh chan struct{}
}

func NewGateway(cfg GatewayConfig, store AccountStore, cipher *KeyCipher, drive9 Drive9Client) (*Gateway, error) {
	if len(cfg.SigningSecrets) == 0 {
		return nil, errors.New("at least one ZeroClick signing secret is required")
	}
	if store == nil {
		return nil, errors.New("account store is required")
	}
	if cipher == nil {
		return nil, errors.New("key cipher is required")
	}
	if drive9 == nil {
		return nil, errors.New("drive9 client is required")
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = defaultListenAddr
	}
	if cfg.RegionCode == "" {
		cfg.RegionCode = defaultRegionCode
	}
	if cfg.Drive9Server == "" {
		cfg.Drive9Server = defaultDrive9Server
	}
	cfg.Drive9Server = strings.TrimRight(cfg.Drive9Server, "/")
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = defaultReconcileInterval
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	return &Gateway{
		cfg:    cfg,
		store:  store,
		cipher: cipher,
		drive9: drive9,
		now:    cfg.Now,
		logger: cfg.Logger,
		wakeCh: make(chan struct{}, 1),
	}, nil
}

func (g *Gateway) wakeWorker() {
	select {
	case g.wakeCh <- struct{}{}:
	default:
	}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":        "ok",
			"region_code":   g.cfg.RegionCode,
			"drive9_server": g.cfg.Drive9Server,
		})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
	})
	mux.HandleFunc("/zeroclick/access", g.handleStateful)
	mux.HandleFunc("/zeroclick/access/", g.handleStateful)

	if strings.TrimSpace(g.cfg.AdminToken) != "" {
		mux.HandleFunc("/admin/accounts", g.requireAdmin(g.handleAdminAccountsList))
		mux.HandleFunc("/admin/accounts/", g.requireAdmin(g.handleAdminAccountAction))
	}
	return mux
}

// Run executes the background provisioning, status polling, quota sync, and token
// revocation reconciler until ctx is canceled.
func (g *Gateway) Run(ctx context.Context) {
	ticker := time.NewTicker(g.cfg.ReconcileInterval)
	defer ticker.Stop()

	g.ReconcileOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-g.wakeCh:
			g.ReconcileOnce(ctx)
		case <-ticker.C:
			g.ReconcileOnce(ctx)
		}
	}
}

// ReconcileOnce runs a single pass of background provisioning, activation polling,
// quota sync, and token revocation. Exported for deterministic testing.
func (g *Gateway) ReconcileOnce(ctx context.Context) {
	accounts := g.store.List()
	for _, rec := range accounts {
		if ctx.Err() != nil {
			return
		}
		if rec.VerifyOnly {
			continue
		}
		switch rec.ProvisionState {
		case ProvisionPending:
			if rec.Status == "active" {
				g.reconcileProvision(ctx, rec.AccessID)
			}
		case ProvisionWaitingActive:
			g.reconcileWaitingActive(ctx, rec.AccessID)
		}

		// Reload latest record for post-provision work (revocations & quota sync).
		latest, ok := g.store.Get(rec.AccessID)
		if !ok || latest.EncryptedOwnerKey == "" {
			continue
		}
		if len(latest.PendingRevokeTokenIDs) > 0 {
			g.reconcilePendingRevocations(ctx, latest.AccessID)
		}
		if latest.ProvisionState == ProvisionReady && latest.QuotaSyncPending && latest.TenantID != "" {
			g.reconcileQuotaSync(ctx, latest.AccessID)
		}
	}
}

func (g *Gateway) handleStateful(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	if int64(len(body)) > maxRequestBodyBytes {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return
	}

	resp, err := stateful.HandleRequest(
		sellers.FromHTTP(r, body),
		stateful.Handlers{
			OnWrite: g.onWrite,
			OnMint:  g.onMint,
		},
		stateful.Options{
			BasePath:     "/zeroclick/access",
			RemintPolicy: stateful.RemintRotating,
			Resolve:      sellers.SigningSecrets(g.cfg.SigningSecrets),
			Now:          g.now,
			OnHandlerError: func(err error, op stateful.Operation) {
				g.logger.Printf("zeroclick stateful %s error: %v", op, err)
			},
		},
	)
	if err != nil {
		g.logger.Printf("zeroclick stateful config error: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if resp == nil {
		http.NotFound(w, r)
		return
	}
	_ = resp.WriteTo(w)
}

func isVerificationAccount(accessID, planSlug string) bool {
	return strings.HasPrefix(accessID, "zacc_verify_") || planSlug == "zeroclick-verification"
}

func (g *Gateway) onWrite(in stateful.WriteInput) (stateful.WriteResult, error) {
	ent := in.Entitlement
	verifyOnly := isVerificationAccount(in.AccessID, ent.Plan.Slug)
	now := g.now().UTC()

	var result stateful.WriteResult
	shouldWake := false

	_, err := g.store.Update(in.AccessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
		var lastApplied *int64
		if cur != nil {
			v := cur.StateVersion
			lastApplied = &v
		}
		if !stateful.ShouldApply(lastApplied, ent.StateVersion) {
			result = writeResultForRecord(cur)
			return cur, false, nil
		}

		rec := cur
		if rec == nil {
			rec = &AccountRecord{
				AccessID:     in.AccessID,
				RegionCode:   g.cfg.RegionCode,
				Drive9Server: g.cfg.Drive9Server,
				CreatedAt:    now,
			}
		}

		delta, err := stateful.DeriveCreditDelta(rec.CreditGrant, ent)
		if err != nil {
			return nil, false, fmt.Errorf("derive credit delta: %w", err)
		}
		switch delta.Outcome {
		case stateful.OutcomeCredit:
			rec.BalanceMicro += delta.DeltaUSDMicros
			rec.CreditGrant = delta.Next
		case stateful.OutcomeDebit:
			rec.BalanceMicro -= delta.DeltaUSDMicros
			if rec.BalanceMicro < 0 {
				rec.BalanceMicro = 0
			}
			rec.CreditGrant = delta.Next
		case stateful.OutcomeNoCreditDimension:
			rec.CreditGrant = delta.Next
		}

		rec.AgentID = in.AgentID
		if in.BuyerID != "" {
			rec.BuyerID = in.BuyerID
		}
		if in.BuyerEmail != "" {
			rec.BuyerEmail = in.BuyerEmail
		}
		rec.PlanSlug = ent.Plan.Slug
		rec.BillingMode = ent.Plan.BillingMode
		rec.Status = ent.Status
		rec.Period = ent.Period
		rec.StateVersion = ent.StateVersion
		rec.VerifyOnly = verifyOnly
		rec.UpdatedAt = now

		if verifyOnly {
			rec.ProvisionState = ProvisionReady
			result = stateful.WriteResult{Lifecycle: "active"}
			return rec, true, nil
		}

		switch ent.Status {
		case "active":
			switch rec.ProvisionState {
			case ProvisionNone:
				// Immediately persist pending and return provisioning (<50ms) so
				// ZeroClick's 7s write timeout is never breached by Drive9 cluster creation.
				rec.ProvisionState = ProvisionPending
				shouldWake = true
			case ProvisionReady:
				if rec.AppliedQuotaPlan != "" && rec.AppliedQuotaPlan != ent.Plan.Slug {
					rec.QuotaSyncPending = true
					shouldWake = true
				}
			}
		case "suspended", "closed":
			if rec.ActiveTokenID != "" {
				rec.PendingRevokeTokenIDs = appendUniqueString(rec.PendingRevokeTokenIDs, rec.ActiveTokenID)
				rec.ActiveTokenID = ""
				rec.ActiveTokenExpiresAt = nil
				shouldWake = true
			}
		}

		result = writeResultForRecord(rec)
		return rec, true, nil
	})
	if err != nil {
		return stateful.WriteResult{}, err
	}
	if shouldWake {
		g.wakeWorker()
	}
	return result, nil
}

func writeResultForRecord(rec *AccountRecord) stateful.WriteResult {
	if rec == nil || rec.VerifyOnly {
		return stateful.WriteResult{Lifecycle: "active"}
	}
	if rec.Status == "active" && rec.ProvisionState != ProvisionReady {
		return stateful.WriteResult{Lifecycle: "provisioning", RetryAfterSeconds: 5}
	}
	return stateful.WriteResult{Lifecycle: "active"}
}

func (g *Gateway) onMint(in stateful.MintInput) (stateful.MintResult, error) {
	rec, ok := g.store.Get(in.AccessID)
	if !ok {
		return stateful.MintResult{Unknown: true}, nil
	}
	now := g.now().UTC()
	if !stateful.IsServiceable(rec.Status, rec.Period, now) {
		return stateful.MintResult{ConflictCode: "account_not_serviceable"}, nil
	}
	if rec.VerifyOnly {
		verifyKey, err := mintVerifyKey()
		if err != nil {
			return stateful.MintResult{}, err
		}
		return stateful.MintResult{
			APIKey:       verifyKey,
			KeyExpiresAt: rec.Period.End,
		}, nil
	}
	if rec.ProvisionState != ProvisionReady || rec.EncryptedOwnerKey == "" {
		return stateful.MintResult{NotProvisioned: true, RetryAfterSeconds: 5}, nil
	}

	policy := g.cfg.Plans.PolicyFor(rec.PlanSlug)
	ttlSeconds, err := ComputeTokenTTL(policy, rec.Period.End, now)
	if err != nil {
		return stateful.MintResult{ConflictCode: "account_not_serviceable"}, nil
	}
	ownerKey, err := g.cipher.Decrypt(rec.EncryptedOwnerKey)
	if err != nil {
		return stateful.MintResult{}, fmt.Errorf("decrypt owner key for %s: %w", rec.AccessID, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	issued, err := g.drive9.IssueScopedToken(ctx, ownerKey, "zc:"+rec.AccessID, ttlSeconds, policy.ScopeOps)
	if err != nil {
		return stateful.MintResult{}, fmt.Errorf("issue drive9 scoped token: %w", err)
	}

	var prevTokenID string
	var becameUnserviceable bool
	_, err = g.store.Update(rec.AccessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
		if cur == nil {
			return nil, false, errors.New("account disappeared during mint")
		}
		// Re-check entitlement state under the store lock: if a suspend/close
		// write arrived while IssueScopedToken was in flight, do NOT publish the
		// newly minted token; queue it for immediate revocation instead.
		if !stateful.IsServiceable(cur.Status, cur.Period, g.now().UTC()) {
			becameUnserviceable = true
			cur.PendingRevokeTokenIDs = appendUniqueString(cur.PendingRevokeTokenIDs, issued.TokenID)
			cur.UpdatedAt = g.now().UTC()
			return cur, true, nil
		}
		if cur.ActiveTokenID != "" && cur.ActiveTokenID != issued.TokenID {
			prevTokenID = cur.ActiveTokenID
			cur.PendingRevokeTokenIDs = appendUniqueString(cur.PendingRevokeTokenIDs, prevTokenID)
		}
		cur.ActiveTokenID = issued.TokenID
		cur.ActiveTokenExpiresAt = issued.ExpiresAt
		cur.UpdatedAt = g.now().UTC()
		return cur, true, nil
	})
	if err != nil {
		return stateful.MintResult{}, err
	}

	if becameUnserviceable {
		if revokeErr := g.drive9.RevokeScopedToken(ctx, ownerKey, issued.TokenID); revokeErr == nil {
			_, _ = g.store.Update(rec.AccessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
				if cur == nil {
					return nil, false, nil
				}
				cur.PendingRevokeTokenIDs = removeString(cur.PendingRevokeTokenIDs, issued.TokenID)
				cur.UpdatedAt = g.now().UTC()
				return cur, true, nil
			})
		} else {
			g.logger.Printf("defer revoke of unserviceable minted token %s for %s: %v", issued.TokenID, rec.AccessID, revokeErr)
			g.wakeWorker()
		}
		return stateful.MintResult{ConflictCode: "account_not_serviceable"}, nil
	}

	// Best-effort immediate revocation of the previous key (RemintRotating);
	// if this fails transiently, the background reconciler retries until confirmed.
	if prevTokenID != "" {
		if revokeErr := g.drive9.RevokeScopedToken(ctx, ownerKey, prevTokenID); revokeErr == nil {
			_, _ = g.store.Update(rec.AccessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
				if cur == nil {
					return nil, false, nil
				}
				cur.PendingRevokeTokenIDs = removeString(cur.PendingRevokeTokenIDs, prevTokenID)
				cur.UpdatedAt = g.now().UTC()
				return cur, true, nil
			})
		} else {
			g.logger.Printf("defer revoke of rotated token %s for %s: %v", prevTokenID, rec.AccessID, revokeErr)
			g.wakeWorker()
		}
	}

	expiresAt := ""
	if issued.ExpiresAt != nil {
		expiresAt = issued.ExpiresAt.UTC().Format(time.RFC3339)
	} else if rec.Period.End != "" {
		expiresAt = rec.Period.End
	}
	return stateful.MintResult{
		APIKey:       issued.Token,
		KeyExpiresAt: expiresAt,
	}, nil
}

func (g *Gateway) reconcileProvision(ctx context.Context, accessID string) {
	now := g.now().UTC()
	var planSlug string

	// Durable state transition pending -> in_flight BEFORE calling Drive9.
	claimed := false
	_, err := g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
		if cur == nil || cur.ProvisionState != ProvisionPending || cur.Status != "active" {
			return cur, false, nil
		}
		cur.ProvisionState = ProvisionInFlight
		cur.ProvisionAttempts++
		cur.ProvisionStartedAt = &now
		cur.ProvisionError = ""
		cur.UpdatedAt = now
		planSlug = cur.PlanSlug
		claimed = true
		return cur, true, nil
	})
	if err != nil || !claimed {
		if err != nil {
			g.logger.Printf("claim provision %s failed: %v", accessID, err)
		}
		return
	}

	policy := g.cfg.Plans.PolicyFor(planSlug)
	createCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	res, createErr := g.drive9.CreateTenant(createCtx, policy.Quota)
	if createErr != nil {
		var cte *CreateTenantError
		ambiguous := true
		if errors.As(createErr, &cte) {
			ambiguous = cte.Ambiguous
		}
		nextState := ProvisionUnknown
		if !ambiguous {
			nextState = ProvisionFailed
		}
		sanitizedErr := truncateText(createErr.Error(), 240)
		g.logger.Printf("provision %s ended in %s: %s", accessID, nextState, sanitizedErr)
		_, _ = g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
			if cur == nil || cur.ProvisionState != ProvisionInFlight {
				return cur, false, nil
			}
			cur.ProvisionState = nextState
			cur.ProvisionError = sanitizedErr
			cur.UpdatedAt = g.now().UTC()
			return cur, true, nil
		})
		return
	}

	encOwnerKey, encErr := g.cipher.Encrypt(res.APIKey)
	if encErr != nil {
		g.logger.Printf("encrypt owner key for %s (tenant=%s) failed: %v", accessID, res.TenantID, encErr)
		_, _ = g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
			if cur == nil {
				return cur, false, nil
			}
			cur.TenantID = res.TenantID
			cur.ProvisionState = ProvisionUnknown
			cur.ProvisionError = "tenant created but owner key encryption failed; manual attach required"
			cur.UpdatedAt = g.now().UTC()
			return cur, true, nil
		})
		return
	}

	nextState := ProvisionWaitingActive
	if strings.EqualFold(res.Status, "active") {
		nextState = ProvisionReady
	}
	_, err = g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
		if cur == nil {
			return cur, false, nil
		}
		cur.TenantID = res.TenantID
		cur.EncryptedOwnerKey = encOwnerKey
		cur.AppliedQuotaPlan = planSlug
		cur.ProvisionState = nextState
		cur.ProvisionError = ""
		cur.UpdatedAt = g.now().UTC()
		if cur.PlanSlug != planSlug {
			cur.QuotaSyncPending = true
		}
		return cur, true, nil
	})
	if err != nil {
		g.logger.Printf("persist provisioned tenant %s for %s failed: %v", res.TenantID, accessID, err)
		return
	}
	g.logger.Printf("provisioned drive9 tenant=%s for access=%s state=%s", res.TenantID, accessID, nextState)
}

func (g *Gateway) reconcileWaitingActive(ctx context.Context, accessID string) {
	rec, ok := g.store.Get(accessID)
	if !ok || rec.ProvisionState != ProvisionWaitingActive || rec.EncryptedOwnerKey == "" {
		return
	}
	ownerKey, err := g.cipher.Decrypt(rec.EncryptedOwnerKey)
	if err != nil {
		g.logger.Printf("decrypt owner key for status poll %s failed: %v", accessID, err)
		return
	}
	pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	status, err := g.drive9.GetTenantStatus(pollCtx, ownerKey)
	if err != nil {
		g.logger.Printf("poll drive9 status for %s (tenant=%s): %v", accessID, rec.TenantID, err)
		return
	}
	switch strings.ToLower(status) {
	case "active":
		_, _ = g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
			if cur == nil || cur.ProvisionState != ProvisionWaitingActive {
				return cur, false, nil
			}
			cur.ProvisionState = ProvisionReady
			cur.ProvisionError = ""
			cur.UpdatedAt = g.now().UTC()
			return cur, true, nil
		})
		g.logger.Printf("drive9 tenant=%s for access=%s is now active", rec.TenantID, accessID)
	case "failed", "deleted":
		_, _ = g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
			if cur == nil || cur.ProvisionState != ProvisionWaitingActive {
				return cur, false, nil
			}
			cur.ProvisionState = ProvisionFailed
			cur.ProvisionError = fmt.Sprintf("drive9 tenant entered terminal status %q", status)
			cur.UpdatedAt = g.now().UTC()
			return cur, true, nil
		})
	}
}

func (g *Gateway) reconcilePendingRevocations(ctx context.Context, accessID string) {
	rec, ok := g.store.Get(accessID)
	if !ok || len(rec.PendingRevokeTokenIDs) == 0 || rec.EncryptedOwnerKey == "" {
		return
	}
	ownerKey, err := g.cipher.Decrypt(rec.EncryptedOwnerKey)
	if err != nil {
		g.logger.Printf("decrypt owner key for revoke %s failed: %v", accessID, err)
		return
	}
	var revoked []string
	for _, tokID := range rec.PendingRevokeTokenIDs {
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := g.drive9.RevokeScopedToken(rctx, ownerKey, tokID)
		cancel()
		if err != nil {
			g.logger.Printf("revoke token %s for %s failed (will retry): %v", tokID, accessID, err)
			continue
		}
		revoked = append(revoked, tokID)
	}
	if len(revoked) == 0 {
		return
	}
	_, _ = g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
		if cur == nil {
			return cur, false, nil
		}
		for _, tokID := range revoked {
			cur.PendingRevokeTokenIDs = removeString(cur.PendingRevokeTokenIDs, tokID)
		}
		cur.UpdatedAt = g.now().UTC()
		return cur, true, nil
	})
}

func (g *Gateway) reconcileQuotaSync(ctx context.Context, accessID string) {
	rec, ok := g.store.Get(accessID)
	if !ok || !rec.QuotaSyncPending || rec.TenantID == "" {
		return
	}
	policy := g.cfg.Plans.PolicyFor(rec.PlanSlug)
	qctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := g.drive9.UpdateQuota(qctx, rec.TenantID, policy.Quota); err != nil {
		g.logger.Printf("quota sync for %s (tenant=%s plan=%s) failed: %v", accessID, rec.TenantID, rec.PlanSlug, err)
		return
	}
	_, _ = g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
		if cur == nil {
			return cur, false, nil
		}
		cur.AppliedQuotaPlan = rec.PlanSlug
		if cur.PlanSlug == rec.PlanSlug {
			cur.QuotaSyncPending = false
		}
		cur.UpdatedAt = g.now().UTC()
		return cur, true, nil
	})
}

// SanitizedAccountSummary intentionally excludes EncryptedOwnerKey and secrets.
type SanitizedAccountSummary struct {
	AccessID             string         `json:"access_id"`
	PlanSlug             string         `json:"plan_slug"`
	Status               string         `json:"status"`
	StateVersion         int64          `json:"state_version"`
	ProvisionState       ProvisionState `json:"provision_state"`
	ProvisionError       string         `json:"provision_error,omitempty"`
	ProvisionAttempts    int            `json:"provision_attempts,omitempty"`
	RegionCode           string         `json:"region_code,omitempty"`
	Drive9Server         string         `json:"drive9_server,omitempty"`
	TenantID             string         `json:"tenant_id,omitempty"`
	ActiveTokenID        string         `json:"active_token_id,omitempty"`
	ActiveTokenExpiresAt *time.Time     `json:"active_token_expires_at,omitempty"`
	PendingRevokeCount   int            `json:"pending_revoke_count"`
	QuotaSyncPending     bool           `json:"quota_sync_pending,omitempty"`
	VerifyOnly           bool           `json:"verify_only,omitempty"`
	UpdatedAt            time.Time      `json:"updated_at"`
}

func toSummary(r *AccountRecord) SanitizedAccountSummary {
	return SanitizedAccountSummary{
		AccessID:             r.AccessID,
		PlanSlug:             r.PlanSlug,
		Status:               r.Status,
		StateVersion:         r.StateVersion,
		ProvisionState:       r.ProvisionState,
		ProvisionError:       r.ProvisionError,
		ProvisionAttempts:    r.ProvisionAttempts,
		RegionCode:           r.RegionCode,
		Drive9Server:         r.Drive9Server,
		TenantID:             r.TenantID,
		ActiveTokenID:        r.ActiveTokenID,
		ActiveTokenExpiresAt: r.ActiveTokenExpiresAt,
		PendingRevokeCount:   len(r.PendingRevokeTokenIDs),
		QuotaSyncPending:     r.QuotaSyncPending,
		VerifyOnly:           r.VerifyOnly,
		UpdatedAt:            r.UpdatedAt,
	}
}

func (g *Gateway) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := extractBearer(r.Header.Get("Authorization"))
		want := g.cfg.AdminToken
		if got == "" || len(got) != len(want) || subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func (g *Gateway) handleAdminAccountsList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	filterState := strings.TrimSpace(r.URL.Query().Get("provision_state"))
	all := g.store.List()
	out := make([]SanitizedAccountSummary, 0, len(all))
	for _, rec := range all {
		if filterState != "" && string(rec.ProvisionState) != filterState {
			continue
		}
		out = append(out, toSummary(rec))
	}
	writeJSON(w, http.StatusOK, map[string]any{"accounts": out})
}

func (g *Gateway) handleAdminAccountAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/admin/accounts/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] != "reconcile" {
		http.NotFound(w, r)
		return
	}
	accessID := parts[0]

	var req struct {
		Action      string `json:"action"` // "retry" or "attach"
		TenantID    string `json:"tenant_id,omitempty"`
		OwnerAPIKey string `json:"owner_api_key,omitempty"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxRequestBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}

	var encKey string
	if req.Action == "attach" {
		if strings.TrimSpace(req.TenantID) == "" || strings.TrimSpace(req.OwnerAPIKey) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tenant_id and owner_api_key are required for attach"})
			return
		}
		var err error
		encKey, err = g.cipher.Encrypt(strings.TrimSpace(req.OwnerAPIKey))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "encrypt owner key failed"})
			return
		}
	}

	updated, err := g.store.Update(accessID, func(cur *AccountRecord) (*AccountRecord, bool, error) {
		if cur == nil {
			return nil, false, errors.New("not_found")
		}
		switch req.Action {
		case "retry":
			if cur.ProvisionState != ProvisionUnknown && cur.ProvisionState != ProvisionFailed {
				return nil, false, fmt.Errorf("cannot retry from state %q", cur.ProvisionState)
			}
			cur.ProvisionState = ProvisionPending
			cur.ProvisionError = ""
			cur.UpdatedAt = g.now().UTC()
			return cur, true, nil
		case "attach":
			if cur.ProvisionState != ProvisionUnknown && cur.ProvisionState != ProvisionFailed {
				return nil, false, fmt.Errorf("cannot attach from state %q", cur.ProvisionState)
			}
			cur.TenantID = strings.TrimSpace(req.TenantID)
			cur.EncryptedOwnerKey = encKey
			cur.AppliedQuotaPlan = cur.PlanSlug
			cur.ProvisionState = ProvisionWaitingActive
			cur.ProvisionError = ""
			cur.UpdatedAt = g.now().UTC()
			return cur, true, nil
		default:
			return nil, false, errors.New("invalid action: must be retry or attach")
		}
	})
	if err != nil {
		if err.Error() == "not_found" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "account not found"})
			return
		}
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	g.wakeWorker()
	writeJSON(w, http.StatusOK, map[string]any{"account": toSummary(updated)})
}

func mintVerifyKey() (string, error) {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return "d9zc_verify_" + hex.EncodeToString(buf), nil
}

func extractBearer(header string) string {
	const prefix = "Bearer "
	if len(header) > len(prefix) && strings.EqualFold(header[:len(prefix)], prefix) {
		return strings.TrimSpace(header[len(prefix):])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func appendUniqueString(list []string, item string) []string {
	for _, s := range list {
		if s == item {
			return list
		}
	}
	return append(list, item)
}

func removeString(list []string, item string) []string {
	out := list[:0]
	for _, s := range list {
		if s != item {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
