package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

const (
	mcpDrive9TenantIDLabel      = "drive9.ai/tenant_id"
	mcpZeroUnknownOutcomeWindow = 24 * time.Hour
)

func (s *Server) provisionOrReuseMCPOIDCTenant(ctx context.Context, sess mcpOIDCSessionState) (tenantID, subjectKey string, err error) {
	if err := s.ensureSlockProvisioningEnabled(); err != nil {
		return "", "", newProvisionTenantError(http.StatusServiceUnavailable, "managed provisioning is not enabled", err)
	}
	subjectKey = base64.RawURLEncoding.EncodeToString([]byte(sess.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(sess.Subject))
	metadata, err := json.Marshal(map[string]string{
		"issuer":  sess.Issuer,
		"sub":     sess.Subject,
		"display": sess.Display,
	})
	if err != nil {
		return "", "", err
	}
	if vErr := validateExternalIdentityPayload(subjectKey, metadata); vErr != nil {
		return "", "", vErr
	}
	source := apiKeyIssueSource{Provider: mcpOIDCExternalProvider, SubjectKey: subjectKey, MetadataJSON: metadata}

	err = s.meta.WithExternalBindingLock(ctx, mcpOIDCExternalProvider, subjectKey, func(lockCtx context.Context) error {
		binding, getErr := s.meta.GetExternalBinding(lockCtx, mcpOIDCExternalProvider, subjectKey)
		if errors.Is(getErr, meta.ErrNotFound) {
			// Crash-recovery path: if a prior run provisioned the tenant and owner
			// API key (tagged with APIKeySource) before external_bindings was
			// persisted, repair the binding and reuse that tenant instead of
			// provisioning a duplicate workspace.
			orphanTenantID, findErr := s.meta.FindTenantByIssuedKeySource(lockCtx, mcpOIDCExternalProvider, subjectKey)
			if findErr != nil && !errors.Is(findErr, meta.ErrNotFound) {
				return findErr
			}
			if findErr == nil && orphanTenantID != "" {
				now := time.Now().UTC()
				repaired := &meta.ExternalBinding{
					Provider:     mcpOIDCExternalProvider,
					SubjectKey:   subjectKey,
					TenantID:     orphanTenantID,
					MetadataJSON: metadata,
					CreatedAt:    now,
					UpdatedAt:    now,
				}
				if insErr := s.meta.InsertExternalBinding(lockCtx, repaired); insErr != nil {
					return insErr
				}
				binding = repaired
				getErr = nil
			}
		}

		reservedTenantID := ""
		alreadyBound := false
		if getErr == nil {
			t, tErr := s.meta.GetTenant(lockCtx, binding.TenantID)
			if tErr == nil {
				switch t.Status {
				case meta.TenantActive:
					tenantID = t.ID
					return nil
				case meta.TenantProvisioning:
					if err := s.ensureMCPOIDCRecoveredTenantMetadata(lockCtx, t.ID, source); err != nil {
						return err
					}
					if t.DBHost != "" && len(t.DBPasswordCipher) > 0 {
						s.startTenantSchemaInitResume(lockCtx, *t)
					}
					if waitedID, ready := s.waitTenantReady(lockCtx, t.ID, 8*time.Second); ready {
						tenantID = waitedID
						return nil
					}
					return fmt.Errorf("tenant %s still provisioning", t.ID)
				case meta.TenantPending:
					// If cluster connection metadata was already persisted before a
					// crash (between UpdateTenantConnection and UpdateTenantStatus),
					// ensure quota/owner-key metadata is present, promote to
					// provisioning, and resume schema initialization.
					if pendingTenantConnectionReady(*t) {
						if err := s.ensureMCPOIDCRecoveredTenantMetadata(lockCtx, t.ID, source); err != nil {
							return err
						}
						promoted, pErr := s.meta.UpdateTenantStatusIf(lockCtx, t.ID, meta.TenantPending, meta.TenantProvisioning)
						if pErr != nil {
							return pErr
						}
						if promoted {
							t.Status = meta.TenantProvisioning
							s.startTenantSchemaInitResume(lockCtx, *t)
						} else {
							reloaded, rErr := s.meta.GetTenant(lockCtx, t.ID)
							if rErr != nil {
								return rErr
							}
							if reloaded.Status == meta.TenantActive {
								tenantID = reloaded.ID
								return nil
							}
							if reloaded.Status != meta.TenantProvisioning {
								return fmt.Errorf("tenant %s transitioned to %s during promotion", t.ID, reloaded.Status)
							}
							s.startTenantSchemaInitResume(lockCtx, *reloaded)
						}
						if waitedID, ready := s.waitTenantReady(lockCtx, t.ID, 8*time.Second); ready {
							tenantID = waitedID
							return nil
						}
						return fmt.Errorf("tenant %s still provisioning", t.ID)
					}
					if !isStalePendingTenant(time.Now().UTC(), *t) {
						if waitedID, ready := s.waitTenantReady(lockCtx, t.ID, 2*time.Second); ready {
							tenantID = waitedID
							return nil
						}
						return fmt.Errorf("tenant %s still pending", t.ID)
					}
					if cleanErr := s.cleanupBoundStaleMCPOIDCTenant(lockCtx, t); cleanErr != nil {
						return cleanErr
					}
					if delErr := s.meta.DeleteExternalBinding(lockCtx, mcpOIDCExternalProvider, subjectKey); delErr != nil && !errors.Is(delErr, meta.ErrNotFound) {
						return delErr
					}
				case meta.TenantFailed:
					if cleanErr := s.cleanupBoundStaleMCPOIDCTenant(lockCtx, t); cleanErr != nil {
						return cleanErr
					}
					if delErr := s.meta.DeleteExternalBinding(lockCtx, mcpOIDCExternalProvider, subjectKey); delErr != nil && !errors.Is(delErr, meta.ErrNotFound) {
						return delErr
					}
				case meta.TenantDeleted:
					if tenant.UsesTiDBCloudNativeCredentials(t.Provider) && !mcpTenantHasClusterReference(t) {
						if rErr := s.reconcileUnknownMCPOIDCClusterOutcome(lockCtx, t); rErr != nil {
							return rErr
						}
					}
					if delErr := s.meta.DeleteExternalBinding(lockCtx, mcpOIDCExternalProvider, subjectKey); delErr != nil && !errors.Is(delErr, meta.ErrNotFound) {
						return delErr
					}
				default:
					return newProvisionTenantError(http.StatusForbidden, "bound workspace is unavailable", nil)
				}
			} else if errors.Is(tErr, meta.ErrNotFound) {
				// Write-ahead reservation exists and InsertTenant never ran before
				// the prior process exited; reuse the reserved tenant_id directly.
				reservedTenantID = binding.TenantID
				alreadyBound = true
			} else {
				return tErr
			}
		} else if !errors.Is(getErr, meta.ErrNotFound) {
			return getErr
		}

		// Write-ahead external_binding reservation BEFORE provisionTenant so a
		// process exit or lost upstream response at any point after InsertTenant
		// remains durably bound to this exact tenant_id until upstream outcome
		// is verified.
		if !alreadyBound {
			reservedTenantID = token.NewID()
			now := time.Now().UTC()
			if insErr := s.meta.InsertExternalBinding(lockCtx, &meta.ExternalBinding{
				Provider:     mcpOIDCExternalProvider,
				SubjectKey:   subjectKey,
				TenantID:     reservedTenantID,
				MetadataJSON: metadata,
				CreatedAt:    now,
				UpdatedAt:    now,
			}); insErr != nil {
				return insErr
			}
		}

		res, provErr := s.provisionTenant(lockCtx, provisionTenantOptions{
			TenantID:     reservedTenantID,
			KeyName:      "mcp-oidc",
			TokenVersion: 1,
			APIKeySource: source,
		})
		if provErr != nil {
			// Delete the write-ahead binding ONLY if InsertTenant never committed
			// (which proves no upstream CreateCluster/Provision call was issued).
			// Whenever a tenant row exists, retain the binding so retries must
			// reconcile upstream state before allocating another tenant_id.
			if _, gErr := s.meta.GetTenant(context.Background(), reservedTenantID); errors.Is(gErr, meta.ErrNotFound) {
				_ = s.meta.DeleteExternalBinding(context.Background(), mcpOIDCExternalProvider, subjectKey)
			}
			return provErr
		}
		s.startProvisionedTenantSchemaInit(lockCtx, res)
		if res.Status == meta.TenantActive {
			tenantID = res.TenantID
			return nil
		}
		if waitedID, ready := s.waitTenantReady(lockCtx, res.TenantID, 8*time.Second); ready {
			tenantID = waitedID
			return nil
		}
		return fmt.Errorf("tenant %s still provisioning", res.TenantID)
	})
	if err != nil {
		return "", "", err
	}
	return tenantID, subjectKey, nil
}

func mcpTenantHasClusterReference(t *meta.Tenant) bool {
	if t == nil {
		return false
	}
	return strings.TrimSpace(t.ClusterID) != "" ||
		strings.TrimSpace(t.DBHost) != "" ||
		strings.TrimSpace(t.DBName) != ""
}

func (s *Server) ensureMCPOIDCRecoveredTenantMetadata(ctx context.Context, tenantID string, source apiKeyIssueSource) error {
	if qCfg, qErr := s.meta.GetQuotaConfig(ctx, tenantID); qErr != nil {
		return qErr
	} else if qCfg.CreatedAt.IsZero() {
		if sErr := s.meta.SetQuotaConfigPatch(ctx, tenantID, meta.QuotaConfigPatch{}); sErr != nil {
			return sErr
		}
	}
	if _, kErr := s.meta.GetActiveAPIKeyByIssuer(ctx, tenantID, source.Provider, source.SubjectKey); errors.Is(kErr, meta.ErrNotFound) {
		if _, _, iErr := s.issueOwnerAPIKey(ctx, tenantID, "mcp-oidc", 1, source); iErr != nil {
			return iErr
		}
	} else if kErr != nil {
		return kErr
	}
	return nil
}

// cleanupBoundStaleMCPOIDCTenant verifies upstream cluster state and
// synchronously deprovisions any persisted or orphaned cluster for t BEFORE
// allowing the caller to delete external_bindings or issue a second create.
func (s *Server) cleanupBoundStaleMCPOIDCTenant(ctx context.Context, t *meta.Tenant) error {
	if t == nil {
		return nil
	}
	if mcpTenantHasClusterReference(t) {
		if err := s.deprovisionRecordedMCPOIDCTenant(ctx, t); err != nil {
			return err
		}
		if _, hasLister := s.provisioner.(tenant.ManagedClusterLister); hasLister {
			if err := s.reconcileUnknownMCPOIDCClusterOutcome(ctx, t); err != nil {
				return err
			}
		}
	} else {
		if err := s.reconcileUnknownMCPOIDCClusterOutcome(ctx, t); err != nil {
			return err
		}
	}
	s.releaseFreeTenantReservation(ctx, t.ID, t.Provider)
	if t.Status == meta.TenantPending {
		if _, err := s.meta.UpdateTenantStatusIf(ctx, t.ID, meta.TenantPending, meta.TenantFailed); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) deprovisionRecordedMCPOIDCTenant(ctx context.Context, t *meta.Tenant) error {
	if t.Provider == tenant.ProviderTiDBZero {
		if t.ClaimExpiresAt != nil {
			if t.ClaimExpiresAt.After(time.Now().UTC()) {
				return newProvisionTenantError(
					http.StatusServiceUnavailable,
					"previous ephemeral workspace is still active; retry after expiration",
					fmt.Errorf("tidb_zero claim for tenant %s has not expired", t.ID),
				)
			}
			return s.meta.ClearTenantProvisionMetadata(ctx, t.ID)
		}
		if err := verifyZeroUnknownOutcomeWindowElapsed(t); err != nil {
			return err
		}
		return s.meta.ClearTenantProvisionMetadata(ctx, t.ID)
	}
	var credReq tenant.CredentialProvisionRequest
	if tenant.UsesTiDBCloudNativeCredentials(t.Provider) {
		defaultCred := resolveDefaultCredentials(s.provisioner, t.Provider)
		if defaultCred == nil {
			return newProvisionTenantError(
				http.StatusServiceUnavailable,
				"interrupted workspace cleanup requires provider credentials before retry",
				fmt.Errorf("missing credentials to deprovision cluster %s for tenant %s", t.ClusterID, t.ID),
			)
		}
		credReq = *defaultCred
	}
	if err := s.deprovisionTenantCluster(ctx, t, credReq); err != nil && !errors.Is(err, meta.ErrNotFound) {
		return newProvisionTenantError(
			http.StatusServiceUnavailable,
			"interrupted workspace cleanup is incomplete; please retry later",
			err,
		)
	}
	return s.meta.ClearTenantProvisionMetadata(ctx, t.ID)
}

// reconcileUnknownMCPOIDCClusterOutcome handles the case where InsertTenant
// committed for t.ID, yet no ClusterID was saved locally (e.g., CreateCluster
// timed out after cloud creation or the process crashed before saving the ID).
// It refuses to release the binding until upstream absence or cleanup is proven.
func (s *Server) reconcileUnknownMCPOIDCClusterOutcome(ctx context.Context, t *meta.Tenant) error {
	var credReq tenant.CredentialProvisionRequest
	if tenant.UsesTiDBCloudNativeCredentials(t.Provider) {
		defaultCred := resolveDefaultCredentials(s.provisioner, t.Provider)
		if defaultCred == nil {
			return newProvisionTenantError(
				http.StatusServiceUnavailable,
				"cannot verify upstream workspace state without provider credentials",
				fmt.Errorf("missing credentials to verify upstream outcome for tenant %s", t.ID),
			)
		}
		credReq = *defaultCred
	}

	if lister, ok := s.provisioner.(tenant.ManagedClusterLister); ok {
		matched, err := listManagedClusterIDsForTenant(ctx, lister, credReq, t.ID)
		if err != nil {
			return newProvisionTenantError(
				http.StatusServiceUnavailable,
				"cannot verify upstream workspace creation outcome; please retry later",
				err,
			)
		}
		for _, cid := range matched {
			ref := &meta.Tenant{
				ID:        t.ID,
				Kind:      t.Kind,
				Provider:  t.Provider,
				ClusterID: cid,
				DBTLS:     dbTLSForProvisionedTenant(t.Provider),
			}
			if uErr := s.meta.UpdateTenantClusterReference(ctx, t.ID, ref); uErr != nil {
				return uErr
			}
			if dErr := s.deprovisionTenantCluster(ctx, ref, credReq); dErr != nil && !errors.Is(dErr, meta.ErrNotFound) {
				return newProvisionTenantError(
					http.StatusServiceUnavailable,
					"interrupted workspace cleanup is incomplete; please retry later",
					dErr,
				)
			}
		}
		if len(matched) > 0 {
			if cErr := s.meta.ClearTenantProvisionMetadata(ctx, t.ID); cErr != nil {
				return cErr
			}
		}
		return nil
	}

	switch t.Provider {
	case tenant.ProviderLocal:
		localDB := mcpLocalTenantDBName(t.ID)
		if localDB == "" {
			return nil
		}
		synthetic := &meta.Tenant{
			ID:        t.ID,
			Kind:      t.Kind,
			Provider:  t.Provider,
			ClusterID: localDB,
			DBName:    localDB,
		}
		if err := s.deprovisionTenantCluster(ctx, synthetic, credReq); err != nil && !errors.Is(err, meta.ErrNotFound) {
			return newProvisionTenantError(
				http.StatusServiceUnavailable,
				"interrupted local workspace cleanup is incomplete; please retry later",
				err,
			)
		}
		return nil
	case tenant.ProviderTiDBZero:
		return verifyZeroUnknownOutcomeWindowElapsed(t)
	default:
		return newProvisionTenantError(
			http.StatusServiceUnavailable,
			"cannot verify upstream workspace creation outcome for provider",
			fmt.Errorf("provider %s does not support upstream tenant_id reconciliation", t.Provider),
		)
	}
}

func verifyZeroUnknownOutcomeWindowElapsed(t *meta.Tenant) error {
	last := t.UpdatedAt
	if last.IsZero() {
		last = t.CreatedAt
	}
	if last.IsZero() || time.Since(last) < mcpZeroUnknownOutcomeWindow {
		return newProvisionTenantError(
			http.StatusServiceUnavailable,
			"previous ephemeral workspace creation outcome is unverified; retry after expiration",
			fmt.Errorf("unverified tidb_zero create outcome for tenant %s", t.ID),
		)
	}
	return nil
}

func listManagedClusterIDsForTenant(
	ctx context.Context,
	lister tenant.ManagedClusterLister,
	cred tenant.CredentialProvisionRequest,
	tenantID string,
) ([]string, error) {
	var matched []string
	seenTokens := make(map[string]bool)
	pageToken := ""
	for {
		res, err := lister.ListManagedClusters(ctx, cred, tenant.ManagedClusterListOptions{
			PageSize:  100,
			PageToken: pageToken,
		})
		if err != nil {
			return nil, err
		}
		if res == nil {
			break
		}
		for _, c := range res.Clusters {
			if strings.TrimSpace(c.Labels[mcpDrive9TenantIDLabel]) == tenantID && strings.TrimSpace(c.ClusterID) != "" {
				matched = append(matched, strings.TrimSpace(c.ClusterID))
			}
		}
		next := strings.TrimSpace(res.NextPageToken)
		if next == "" {
			break
		}
		if seenTokens[next] {
			return nil, fmt.Errorf("managed cluster list pagination loop on token %q", next)
		}
		seenTokens[next] = true
		pageToken = next
	}
	return matched, nil
}

func mcpLocalTenantDBName(tenantID string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(tenantID)) {
		if r == '-' {
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return ""
	}
	name := "drive9_" + b.String()
	if len(name) > 64 {
		name = name[:64]
	}
	return name
}

func (s *Server) waitTenantReady(ctx context.Context, tenantID string, maxWait time.Duration) (string, bool) {
	deadline := time.Now().Add(maxWait)
	for {
		t, err := s.meta.GetTenant(ctx, tenantID)
		if err == nil && t.Status == meta.TenantActive {
			return tenantID, true
		}
		if time.Now().After(deadline) {
			return "", false
		}
		select {
		case <-ctx.Done():
			return "", false
		case <-time.After(150 * time.Millisecond):
		}
	}
}
