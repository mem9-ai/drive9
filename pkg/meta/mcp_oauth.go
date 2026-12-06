package meta

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// MCPOAuthIssuerProvider marks tenant_api_keys rows minted as OAuth 2.1
	// access tokens for hosted Streamable HTTP MCP grants.
	MCPOAuthIssuerProvider = "mcp_oauth"

	// MCPOAuthAPIKeySubjectPrefix tags OAuth grants authorized from an existing
	// user API key so refresh/exchange verifies the parent API key stays active.
	MCPOAuthAPIKeySubjectPrefix = "apikey:"
)

var (
	// ErrMCPOAuthInvalidGrant indicates an unknown, expired, mismatched, or
	// revoked authorization code or refresh token.
	ErrMCPOAuthInvalidGrant = errors.New("invalid_grant")

	// ErrMCPOAuthCodeReplayed indicates a previously consumed authorization
	// code was presented again by its owning client; the associated grant family
	// has been revoked.
	ErrMCPOAuthCodeReplayed = errors.New("authorization_code_replayed")

	// ErrMCPOAuthRefreshReused indicates a previously rotated refresh token was
	// presented again by its owning client; the entire grant family has been revoked.
	ErrMCPOAuthRefreshReused = errors.New("refresh_token_reused")

	// ErrMCPOAuthClientLimitReached indicates the dynamic client registration
	// table has reached its configured maximum capacity.
	ErrMCPOAuthClientLimitReached = errors.New("mcp_oauth_client_limit_reached")
)

// MCPOAuthClient represents a registered OAuth 2.1 client for hosted MCP.
type MCPOAuthClient struct {
	ClientID                string
	ClientName              string
	ClientSecretHash        string
	TokenEndpointAuthMethod string
	RedirectURIs            []string
	CreatedAt               time.Time
	UpdatedAt               time.Time
}

// MCPOAuthCode represents a single-use OAuth 2.1 authorization code bound to PKCE.
type MCPOAuthCode struct {
	CodeHash      string
	ClientID      string
	RedirectURI   string
	TenantID      string
	SubjectKey    string
	Scope         string
	FSPrefix      string
	FSOps         string
	RootPrefix    string
	CodeChallenge string
	Resource      string
	FamilyID      string
	MaxExpiresAt  *time.Time
	RevokedAt     *time.Time
	ConsumedAt    *time.Time
	ExpiresAt     time.Time
	CreatedAt     time.Time
}

// MCPOAuthGrant represents an active or revoked refresh-token grant family.
type MCPOAuthGrant struct {
	FamilyID           string
	ClientID           string
	TenantID           string
	SubjectKey         string
	Scope              string
	FSPrefix           string
	FSOps              string
	RootPrefix         string
	Resource           string
	MaxExpiresAt       *time.Time
	ActiveAPIKeyID     string
	CurrentRefreshHash string
	RefreshExpiresAt   time.Time
	RevokedAt          *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// HashMCPOAuthValue returns the lowercase hex SHA-256 digest of a raw OAuth
// identifier or secret (client_id, authorization code, refresh token).
func HashMCPOAuthValue(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func constantTimeEqualString(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// InsertMCPOAuthClient persists a newly registered OAuth 2.1 client, enforcing
// maxClients > 0 atomically across concurrent connections via a pessimistic row
// lock on mcp_oauth_client_quota.
func (s *Store) InsertMCPOAuthClient(ctx context.Context, c *MCPOAuthClient, maxClients int) (err error) {
	start := time.Now()
	defer observeMeta(ctx, "insert_mcp_oauth_client", start, &err)
	if c == nil || strings.TrimSpace(c.ClientID) == "" || len(c.ClientID) > 128 {
		return fmt.Errorf("valid client_id is required")
	}
	if len(c.RedirectURIs) == 0 {
		return fmt.Errorf("at least one redirect_uri is required")
	}
	urisJSON, err := json.Marshal(c.RedirectURIs)
	if err != nil {
		return fmt.Errorf("marshal redirect_uris: %w", err)
	}
	authMethod := strings.TrimSpace(c.TokenEndpointAuthMethod)
	if authMethod == "" {
		authMethod = "none"
	}
	now := c.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}

	// Ensure the committed singleton quota gate row exists before acquiring
	// FOR UPDATE so concurrent transactions serialize on an existing PK row
	// rather than reading non-locking MVCC snapshots.
	if _, err := s.db.ExecContext(ctx, `INSERT IGNORE INTO mcp_oauth_client_quota (scope_id, client_count, updated_at)
		SELECT 'global', COUNT(*), ? FROM mcp_oauth_clients`, now.UTC()); err != nil {
		return err
	}

	err = s.inRetryableMCPOAuthTx(ctx, func(tx *sql.Tx) error {
		var currentCount int64
		if err := tx.QueryRowContext(ctx, `SELECT client_count
			FROM mcp_oauth_client_quota
			WHERE scope_id = 'global'
			FOR UPDATE`).Scan(&currentCount); err != nil {
			return err
		}
		if maxClients > 0 && currentCount >= int64(maxClients) {
			return ErrMCPOAuthClientLimitReached
		}
		_, execErr := tx.ExecContext(ctx, `INSERT INTO mcp_oauth_clients
			(client_id_hash, client_id, client_name, client_secret_hash, token_endpoint_auth_method, redirect_uris_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			HashMCPOAuthValue(c.ClientID), c.ClientID, c.ClientName, c.ClientSecretHash, authMethod, urisJSON, now.UTC(), now.UTC())
		if isDuplicateEntry(execErr) {
			return ErrDuplicate
		}
		if execErr != nil {
			return execErr
		}
		_, err := tx.ExecContext(ctx, `UPDATE mcp_oauth_client_quota
			SET client_count = client_count + 1, updated_at = ?
			WHERE scope_id = 'global'`, now.UTC())
		return err
	})
	return err
}

func isRetryableMCPOAuthTxError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "deadlock") ||
		strings.Contains(msg, "write conflict") ||
		strings.Contains(msg, "try again later")
}

func (s *Store) inRetryableMCPOAuthTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		lastErr = s.InTx(ctx, fn)
		if !isRetryableMCPOAuthTxError(lastErr) {
			return lastErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 5 * time.Millisecond):
		}
	}
	return lastErr
}

// GetMCPOAuthClient loads a registered OAuth 2.1 client by exact case-sensitive client_id.
func (s *Store) GetMCPOAuthClient(ctx context.Context, clientID string) (out *MCPOAuthClient, err error) {
	start := time.Now()
	defer observeMeta(ctx, "get_mcp_oauth_client", start, &err)
	if strings.TrimSpace(clientID) == "" {
		return nil, ErrNotFound
	}
	row := s.db.QueryRowContext(ctx, `SELECT client_id, client_name, client_secret_hash, token_endpoint_auth_method, redirect_uris_json, created_at, updated_at
		FROM mcp_oauth_clients
		WHERE client_id_hash = ?`, HashMCPOAuthValue(clientID))
	var rec MCPOAuthClient
	var urisJSON []byte
	if err = row.Scan(&rec.ClientID, &rec.ClientName, &rec.ClientSecretHash, &rec.TokenEndpointAuthMethod, &urisJSON, &rec.CreatedAt, &rec.UpdatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if !constantTimeEqualString(rec.ClientID, clientID) {
		return nil, ErrNotFound
	}
	if err = json.Unmarshal(urisJSON, &rec.RedirectURIs); err != nil {
		return nil, fmt.Errorf("unmarshal redirect_uris: %w", err)
	}
	return &rec, nil
}

// InsertMCPOAuthCode stores a single-use PKCE-bound authorization code.
func (s *Store) InsertMCPOAuthCode(ctx context.Context, code *MCPOAuthCode) (err error) {
	start := time.Now()
	defer observeMeta(ctx, "insert_mcp_oauth_code", start, &err)
	if code == nil || len(code.CodeHash) != 64 || code.TenantID == "" || code.FamilyID == "" {
		return fmt.Errorf("valid authorization code record is required")
	}
	fsPrefix, err := canonicalFSScopePrefix(code.FSPrefix)
	if err != nil {
		return err
	}
	if err := validateFSScopeOps(code.FSOps); err != nil {
		return err
	}
	rootPrefix, err := canonicalFSScopePrefix(code.RootPrefix)
	if err != nil {
		return err
	}
	now := code.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var maxExp any
	if code.MaxExpiresAt != nil {
		t := code.MaxExpiresAt.UTC()
		maxExp = t
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO mcp_oauth_codes
		(code_hash, client_id, redirect_uri, tenant_id, subject_key, scope, fs_prefix, fs_ops, root_prefix,
		 code_challenge, resource, family_id, max_expires_at, revoked_at, consumed_at, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?)`,
		code.CodeHash, code.ClientID, code.RedirectURI, code.TenantID, code.SubjectKey, code.Scope,
		fsPrefix, code.FSOps, rootPrefix, code.CodeChallenge, code.Resource, code.FamilyID,
		maxExp, code.ExpiresAt.UTC(), now.UTC())
	if isDuplicateEntry(err) {
		return ErrDuplicate
	}
	return err
}

// ExchangeMCPOAuthCodeInput supplies verification and token-minting callbacks
// for an atomic authorization_code -> (access_token, refresh_token) exchange.
// Production calls always evaluate expiration against time.Now().UTC() AFTER
// acquiring the FOR UPDATE row lock on mcp_oauth_codes.
type ExchangeMCPOAuthCodeInput struct {
	CodeHash              string
	ClientID              string
	RedirectURI           string
	ExpectedS256          string
	Resource              string
	RefreshHash           string
	RefreshTTL            time.Duration
	MintAccessToken       func(code MCPOAuthCode, now time.Time) (*APIKey, error)
	testNow               time.Time
	beforeCodeLock        func(tx *sql.Tx)
	beforeEligibilityLock func()
}

func mcpOAuthCurrentTime(testNow time.Time) time.Time {
	if !testNow.IsZero() {
		return testNow.UTC()
	}
	return time.Now().UTC()
}

// ExchangeMCPOAuthCode atomically consumes a single-use authorization code,
// verifies client_id, redirect_uri, PKCE S256 challenge, resource indicator,
// and parent API key status, and persists both the fs_scoped API key and the
// refresh-token grant family.
func (s *Store) ExchangeMCPOAuthCode(ctx context.Context, in ExchangeMCPOAuthCodeInput) (out *MCPOAuthGrant, apiKey *APIKey, err error) {
	start := time.Now()
	defer observeMeta(ctx, "exchange_mcp_oauth_code", start, &err)

	var (
		replayed         bool
		evictTenantID    string
		mintedKey        *APIKey
		persistedGrant   *MCPOAuthGrant
		validationFailed bool
	)

	txErr := s.inRetryableMCPOAuthTx(ctx, func(tx *sql.Tx) error {
		replayed = false
		evictTenantID = ""
		mintedKey = nil
		persistedGrant = nil
		validationFailed = false

		if in.beforeCodeLock != nil {
			in.beforeCodeLock(tx)
		}

		var rec MCPOAuthCode
		var maxExp, revoked, consumed sql.NullTime
		err := tx.QueryRowContext(ctx, `SELECT
				code_hash, client_id, redirect_uri, tenant_id, subject_key, scope,
				fs_prefix, fs_ops, root_prefix, code_challenge, resource, family_id,
				max_expires_at, revoked_at, consumed_at, expires_at, created_at
			FROM mcp_oauth_codes
			WHERE code_hash = ?
			FOR UPDATE`, in.CodeHash).Scan(
			&rec.CodeHash, &rec.ClientID, &rec.RedirectURI, &rec.TenantID, &rec.SubjectKey, &rec.Scope,
			&rec.FSPrefix, &rec.FSOps, &rec.RootPrefix, &rec.CodeChallenge, &rec.Resource, &rec.FamilyID,
			&maxExp, &revoked, &consumed, &rec.ExpiresAt, &rec.CreatedAt,
		)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				validationFailed = true
				return nil
			}
			return err
		}
		now := mcpOAuthCurrentTime(in.testNow)
		if maxExp.Valid {
			t := maxExp.Time.UTC()
			rec.MaxExpiresAt = &t
		}

		// Verify client_id, redirect_uri, and PKCE S256 proof BEFORE replay
		// revocation so neither a different registered client nor an
		// unauthenticated party spoofing a public client_id without the PKCE
		// verifier can DoS-revoke an active grant family using a leaked code.
		if !constantTimeEqualString(rec.ClientID, in.ClientID) ||
			!constantTimeEqualString(rec.RedirectURI, in.RedirectURI) ||
			!constantTimeEqualString(rec.CodeChallenge, in.ExpectedS256) {
			validationFailed = true
			return nil
		}

		if consumed.Valid {
			replayed = true
			evictTenantID = rec.TenantID
			return revokeGrantFamilyTx(ctx, tx, rec.TenantID, rec.FamilyID, now)
		}

		if revoked.Valid ||
			!rec.ExpiresAt.After(now) ||
			(rec.MaxExpiresAt != nil && !rec.MaxExpiresAt.After(now)) ||
			(in.Resource != "" && !constantTimeEqualString(rec.Resource, in.Resource)) {
			validationFailed = true
			return nil
		}

		if in.beforeEligibilityLock != nil {
			in.beforeEligibilityLock()
		}

		ok, err := verifyTenantAndParentKeyActiveTx(ctx, tx, rec.TenantID, rec.SubjectKey)
		if err != nil {
			return err
		}
		if !ok {
			validationFailed = true
			return nil
		}

		// Re-read the production clock after locking tenant and parent-key rows
		// so lock contention inside verifyTenantAndParentKeyActiveTx cannot allow
		// an authorization code that expired during that wait to be consumed.
		now = mcpOAuthCurrentTime(in.testNow)
		if !rec.ExpiresAt.After(now) || (rec.MaxExpiresAt != nil && !rec.MaxExpiresAt.After(now)) {
			validationFailed = true
			return nil
		}

		res, err := tx.ExecContext(ctx, `UPDATE mcp_oauth_codes
			SET consumed_at = ?
			WHERE code_hash = ? AND consumed_at IS NULL AND revoked_at IS NULL`, now, in.CodeHash)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n != 1 {
			validationFailed = true
			return nil
		}

		refreshTTL := in.RefreshTTL
		if refreshTTL <= 0 {
			refreshTTL = 24 * time.Hour
		}
		refreshExp := now.Add(refreshTTL)
		if rec.MaxExpiresAt != nil && refreshExp.After(*rec.MaxExpiresAt) {
			refreshExp = *rec.MaxExpiresAt
		}

		key, err := in.MintAccessToken(rec, now)
		if err != nil {
			return err
		}
		if err := insertMCPOAuthAPIKeyTx(ctx, tx, key, rec.FSPrefix, rec.FSOps, now); err != nil {
			return err
		}

		var maxExpArg any
		if rec.MaxExpiresAt != nil {
			maxExpArg = *rec.MaxExpiresAt
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO mcp_oauth_grants
			(family_id, client_id, tenant_id, subject_key, scope, fs_prefix, fs_ops, root_prefix,
			 resource, max_expires_at, active_api_key_id, current_refresh_hash, refresh_expires_at, revoked_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)`,
			rec.FamilyID, rec.ClientID, rec.TenantID, rec.SubjectKey, rec.Scope, rec.FSPrefix, rec.FSOps, rec.RootPrefix,
			rec.Resource, maxExpArg, key.ID, in.RefreshHash, refreshExp, now, now)
		if err != nil {
			return err
		}

		mintedKey = key
		evictTenantID = rec.TenantID
		persistedGrant = &MCPOAuthGrant{
			FamilyID:           rec.FamilyID,
			ClientID:           rec.ClientID,
			TenantID:           rec.TenantID,
			SubjectKey:         rec.SubjectKey,
			Scope:              rec.Scope,
			FSPrefix:           rec.FSPrefix,
			FSOps:              rec.FSOps,
			RootPrefix:         rec.RootPrefix,
			Resource:           rec.Resource,
			MaxExpiresAt:       rec.MaxExpiresAt,
			ActiveAPIKeyID:     key.ID,
			CurrentRefreshHash: in.RefreshHash,
			RefreshExpiresAt:   refreshExp,
			CreatedAt:          now,
			UpdatedAt:          now,
		}
		return nil
	})
	if txErr != nil {
		return nil, nil, txErr
	}
	if evictTenantID != "" {
		s.apiKeys.evictTenant(evictTenantID)
	}
	if replayed {
		return nil, nil, ErrMCPOAuthCodeReplayed
	}
	if validationFailed || persistedGrant == nil {
		return nil, nil, ErrMCPOAuthInvalidGrant
	}
	return persistedGrant, mintedKey, nil
}

// RotateMCPOAuthRefreshInput configures an atomic refresh_token rotation.
// Production calls always evaluate expiration against time.Now().UTC() AFTER
// acquiring the FOR UPDATE row lock on mcp_oauth_grants.
type RotateMCPOAuthRefreshInput struct {
	OldRefreshHash        string
	NewRefreshHash        string
	RefreshTTL            time.Duration
	ClientID              string
	RequestedScope        string
	RequestedResource     string
	MintAccessToken       func(grant MCPOAuthGrant, now time.Time) (*APIKey, error)
	testNow               time.Time
	beforeGrantLock       func(tx *sql.Tx)
	beforeEligibilityLock func()
}

// RotateMCPOAuthRefresh atomically rotates a refresh token, revoking the prior
// access token and recording the spent refresh hash. If a spent refresh token
// belonging to the authenticated client is replayed, the entire grant family
// and all associated access tokens are durably revoked.
func (s *Store) RotateMCPOAuthRefresh(ctx context.Context, in RotateMCPOAuthRefreshInput) (out *MCPOAuthGrant, apiKey *APIKey, err error) {
	start := time.Now()
	defer observeMeta(ctx, "rotate_mcp_oauth_refresh", start, &err)

	var (
		reused           bool
		validationFailed bool
		evictTenantID    string
		mintedKey        *APIKey
		updatedGrant     *MCPOAuthGrant
	)

	txErr := s.inRetryableMCPOAuthTx(ctx, func(tx *sql.Tx) error {
		reused = false
		validationFailed = false
		evictTenantID = ""
		mintedKey = nil
		updatedGrant = nil

		if in.beforeGrantLock != nil {
			in.beforeGrantLock(tx)
		}

		var rec MCPOAuthGrant
		var maxExp, revoked sql.NullTime
		err := tx.QueryRowContext(ctx, `SELECT
				family_id, client_id, tenant_id, subject_key, scope, fs_prefix, fs_ops, root_prefix,
				resource, max_expires_at, active_api_key_id, current_refresh_hash, refresh_expires_at, revoked_at, created_at, updated_at
			FROM mcp_oauth_grants
			WHERE current_refresh_hash = ?
			FOR UPDATE`, in.OldRefreshHash).Scan(
			&rec.FamilyID, &rec.ClientID, &rec.TenantID, &rec.SubjectKey, &rec.Scope, &rec.FSPrefix, &rec.FSOps, &rec.RootPrefix,
			&rec.Resource, &maxExp, &rec.ActiveAPIKeyID, &rec.CurrentRefreshHash, &rec.RefreshExpiresAt, &revoked, &rec.CreatedAt, &rec.UpdatedAt,
		)
		now := mcpOAuthCurrentTime(in.testNow)
		if errors.Is(err, sql.ErrNoRows) {
			var spentFamily, spentClient, spentTenant string
			spentErr := tx.QueryRowContext(ctx, `SELECT family_id, client_id, tenant_id
				FROM mcp_oauth_spent_refresh
				WHERE refresh_hash = ?
				FOR UPDATE`, in.OldRefreshHash).Scan(&spentFamily, &spentClient, &spentTenant)
			if spentErr == nil {
				if !constantTimeEqualString(spentClient, in.ClientID) {
					validationFailed = true
					return nil
				}
				reused = true
				evictTenantID = spentTenant
				return revokeGrantFamilyTx(ctx, tx, spentTenant, spentFamily, now)
			}
			if !errors.Is(spentErr, sql.ErrNoRows) {
				return spentErr
			}
			validationFailed = true
			return nil
		}
		if err != nil {
			return err
		}
		if maxExp.Valid {
			t := maxExp.Time.UTC()
			rec.MaxExpiresAt = &t
		}

		if revoked.Valid ||
			!rec.RefreshExpiresAt.After(now) ||
			(rec.MaxExpiresAt != nil && !rec.MaxExpiresAt.After(now)) ||
			!constantTimeEqualString(rec.ClientID, in.ClientID) {
			validationFailed = true
			return nil
		}
		if in.RequestedScope != "" && in.RequestedScope != rec.Scope {
			validationFailed = true
			return nil
		}
		if in.RequestedResource != "" && !constantTimeEqualString(rec.Resource, in.RequestedResource) {
			validationFailed = true
			return nil
		}

		if in.beforeEligibilityLock != nil {
			in.beforeEligibilityLock()
		}

		ok, err := verifyTenantAndParentKeyActiveTx(ctx, tx, rec.TenantID, rec.SubjectKey)
		if err != nil {
			return err
		}
		if !ok {
			validationFailed = true
			return nil
		}

		// Re-read the production clock after locking tenant and parent-key rows
		// so lock contention inside verifyTenantAndParentKeyActiveTx cannot allow
		// a refresh token that expired during that wait to rotate.
		now = mcpOAuthCurrentTime(in.testNow)
		if !rec.RefreshExpiresAt.After(now) || (rec.MaxExpiresAt != nil && !rec.MaxExpiresAt.After(now)) {
			validationFailed = true
			return nil
		}

		if _, err := tx.ExecContext(ctx, `INSERT INTO mcp_oauth_spent_refresh
			(refresh_hash, family_id, client_id, tenant_id, created_at)
			VALUES (?, ?, ?, ?, ?)`,
			in.OldRefreshHash, rec.FamilyID, rec.ClientID, rec.TenantID, now); err != nil {
			return err
		}

		refreshTTL := in.RefreshTTL
		if refreshTTL <= 0 {
			refreshTTL = 24 * time.Hour
		}
		refreshExp := now.Add(refreshTTL)
		if rec.MaxExpiresAt != nil && refreshExp.After(*rec.MaxExpiresAt) {
			refreshExp = *rec.MaxExpiresAt
		}

		key, err := in.MintAccessToken(rec, now)
		if err != nil {
			return err
		}
		if err := insertMCPOAuthAPIKeyTx(ctx, tx, key, rec.FSPrefix, rec.FSOps, now); err != nil {
			return err
		}

		if _, err := tx.ExecContext(ctx, `UPDATE tenant_api_keys
			SET status = ?, revoked_at = COALESCE(revoked_at, ?), updated_at = ?
			WHERE tenant_id = ? AND issued_by_provider = ? AND issued_by_subject_key = ? AND status = ? AND id <> ?`,
			APIKeyRevoked, now, now, rec.TenantID, MCPOAuthIssuerProvider, rec.FamilyID, APIKeyActive, key.ID); err != nil {
			return err
		}
		if err := insertTenantNotifyTx(ctx, tx, rec.TenantID, TenantNotifyWorkAPIKeyCacheCleanup); err != nil {
			return err
		}

		if _, err := tx.ExecContext(ctx, `UPDATE mcp_oauth_grants
			SET active_api_key_id = ?, current_refresh_hash = ?, refresh_expires_at = ?, updated_at = ?
			WHERE family_id = ?`,
			key.ID, in.NewRefreshHash, refreshExp, now, rec.FamilyID); err != nil {
			return err
		}

		rec.ActiveAPIKeyID = key.ID
		rec.CurrentRefreshHash = in.NewRefreshHash
		rec.RefreshExpiresAt = refreshExp
		rec.UpdatedAt = now
		mintedKey = key
		updatedGrant = &rec
		evictTenantID = rec.TenantID
		return nil
	})
	if txErr != nil {
		return nil, nil, txErr
	}
	if evictTenantID != "" {
		s.apiKeys.evictTenant(evictTenantID)
	}
	if reused {
		return nil, nil, ErrMCPOAuthRefreshReused
	}
	if validationFailed || updatedGrant == nil {
		return nil, nil, ErrMCPOAuthInvalidGrant
	}
	return updatedGrant, mintedKey, nil
}

func verifyTenantAndParentKeyActiveTx(ctx context.Context, tx *sql.Tx, tenantID, subjectKey string) (bool, error) {
	// Use FOR UPDATE so TiDB pessimistic transactions read the latest committed
	// tenant and parent-key status (for_update_ts) and serialize cleanly with
	// concurrent RevokeAPIKey / RevokeTenantAPIKeys transactions.
	var tenantStatus string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM tenants WHERE id = ? FOR UPDATE`, tenantID).Scan(&tenantStatus); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	if TenantStatus(tenantStatus) != TenantActive {
		return false, nil
	}
	if strings.HasPrefix(subjectKey, MCPOAuthAPIKeySubjectPrefix) {
		parentKeyID := strings.TrimPrefix(subjectKey, MCPOAuthAPIKeySubjectPrefix)
		var parentStatus, parentProvider string
		if err := tx.QueryRowContext(ctx, `SELECT status, issued_by_provider
			FROM tenant_api_keys
			WHERE tenant_id = ? AND id = ?
			FOR UPDATE`, tenantID, parentKeyID).Scan(&parentStatus, &parentProvider); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		if APIKeyStatus(parentStatus) != APIKeyActive || parentProvider == MCPOAuthIssuerProvider {
			return false, nil
		}
	}
	return true, nil
}

// RevokeMCPOAuthToken revokes the grant family matching either a current
// refresh token, a previously rotated refresh token, or an active/inactive
// OAuth access token, provided the grant belongs to clientID.
func (s *Store) RevokeMCPOAuthToken(ctx context.Context, clientID, refreshHash, accessJWTHash string) (err error) {
	start := time.Now()
	defer observeMeta(ctx, "revoke_mcp_oauth_token", start, &err)
	now := time.Now().UTC()
	var evictTenantID string

	err = s.InTx(ctx, func(tx *sql.Tx) error {
		familyID, tenantID, grantClientID, found, err := resolveMCPOAuthFamilyTx(ctx, tx, refreshHash, accessJWTHash)
		if err != nil || !found {
			return err
		}
		if !constantTimeEqualString(grantClientID, clientID) {
			return nil
		}
		evictTenantID = tenantID
		return revokeGrantFamilyTx(ctx, tx, tenantID, familyID, now)
	})
	if err != nil {
		return err
	}
	if evictTenantID != "" {
		s.apiKeys.evictTenant(evictTenantID)
	}
	return nil
}

func resolveMCPOAuthFamilyTx(ctx context.Context, tx *sql.Tx, refreshHash, accessJWTHash string) (familyID, tenantID, clientID string, found bool, err error) {
	if len(refreshHash) == 64 {
		err = tx.QueryRowContext(ctx, `SELECT family_id, tenant_id, client_id
			FROM mcp_oauth_grants
			WHERE current_refresh_hash = ?
			FOR UPDATE`, refreshHash).Scan(&familyID, &tenantID, &clientID)
		if err == nil {
			return familyID, tenantID, clientID, true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", "", "", false, err
		}

		err = tx.QueryRowContext(ctx, `SELECT family_id, tenant_id, client_id
			FROM mcp_oauth_spent_refresh
			WHERE refresh_hash = ?
			FOR UPDATE`, refreshHash).Scan(&familyID, &tenantID, &clientID)
		if err == nil {
			return familyID, tenantID, clientID, true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", "", "", false, err
		}
	}

	if accessJWTHash != "" {
		var keyFamily, keyTenant string
		err = tx.QueryRowContext(ctx, `SELECT issued_by_subject_key, tenant_id
			FROM tenant_api_keys
			WHERE jwt_hash = ? AND issued_by_provider = ?`,
			accessJWTHash, MCPOAuthIssuerProvider).Scan(&keyFamily, &keyTenant)
		if err == nil && keyFamily != "" {
			err = tx.QueryRowContext(ctx, `SELECT client_id
				FROM mcp_oauth_grants
				WHERE family_id = ?
				FOR UPDATE`, keyFamily).Scan(&clientID)
			if err == nil {
				return keyFamily, keyTenant, clientID, true, nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return "", "", "", false, err
			}
		} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", "", "", false, err
		}
	}
	return "", "", "", false, nil
}

func revokeGrantFamilyTx(ctx context.Context, tx *sql.Tx, tenantID, familyID string, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE mcp_oauth_grants
		SET revoked_at = COALESCE(revoked_at, ?), updated_at = ?
		WHERE family_id = ?`, now, now, familyID); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE tenant_api_keys
		SET status = ?, revoked_at = COALESCE(revoked_at, ?), updated_at = ?
		WHERE tenant_id = ? AND issued_by_provider = ? AND issued_by_subject_key = ? AND status = ?`,
		APIKeyRevoked, now, now, tenantID, MCPOAuthIssuerProvider, familyID, APIKeyActive)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n > 0 {
		if err := insertTenantNotifyTx(ctx, tx, tenantID, TenantNotifyWorkAPIKeyCacheCleanup); err != nil {
			return err
		}
	}
	return nil
}

// revokeDerivedMCPOAuthByParentKeysTx cascades parent API key revocation to all
// OAuth 2.1 authorization codes, refresh-token grant families, and active OAuth
// access tokens authorized via subject_key = "apikey:<parentKeyID>".
func revokeDerivedMCPOAuthByParentKeysTx(ctx context.Context, tx *sql.Tx, tenantID string, parentKeyIDs []string, now time.Time) (int64, error) {
	var totalRevoked int64
	for _, parentID := range parentKeyIDs {
		if parentID == "" {
			continue
		}
		subjectKey := MCPOAuthAPIKeySubjectPrefix + parentID
		if _, err := tx.ExecContext(ctx, `UPDATE mcp_oauth_codes
			SET revoked_at = COALESCE(revoked_at, ?)
			WHERE tenant_id = ? AND subject_key = ? AND consumed_at IS NULL AND revoked_at IS NULL`,
			now, tenantID, subjectKey); err != nil {
			return totalRevoked, err
		}
		rows, err := tx.QueryContext(ctx, `SELECT family_id
			FROM mcp_oauth_grants
			WHERE tenant_id = ? AND subject_key = ?
			FOR UPDATE`, tenantID, subjectKey)
		if err != nil {
			return totalRevoked, err
		}
		var families []string
		for rows.Next() {
			var fam string
			if err := rows.Scan(&fam); err != nil {
				_ = rows.Close()
				return totalRevoked, err
			}
			families = append(families, fam)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return totalRevoked, err
		}
		_ = rows.Close()
		if len(families) == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `UPDATE mcp_oauth_grants
			SET revoked_at = COALESCE(revoked_at, ?), updated_at = ?
			WHERE tenant_id = ? AND subject_key = ?`,
			now, now, tenantID, subjectKey); err != nil {
			return totalRevoked, err
		}
		for _, fam := range families {
			res, err := tx.ExecContext(ctx, `UPDATE tenant_api_keys
				SET status = ?, revoked_at = COALESCE(revoked_at, ?), updated_at = ?
				WHERE tenant_id = ? AND issued_by_provider = ? AND issued_by_subject_key = ? AND status = ?`,
				APIKeyRevoked, now, now, tenantID, MCPOAuthIssuerProvider, fam, APIKeyActive)
			if err != nil {
				return totalRevoked, err
			}
			if n, err := res.RowsAffected(); err != nil {
				return totalRevoked, err
			} else {
				totalRevoked += n
			}
		}
	}
	return totalRevoked, nil
}

// FindTenantByIssuedKeySource finds the most recent non-failed/non-deleted
// tenant whose active owner API key was issued for (provider, subjectKey),
// enabling idempotent recovery if a process exited before external_bindings
// was persisted.
func (s *Store) FindTenantByIssuedKeySource(ctx context.Context, provider, subjectKey string) (tenantID string, err error) {
	start := time.Now()
	defer observeMeta(ctx, "find_tenant_by_issued_key_source", start, &err)
	if strings.TrimSpace(provider) == "" || subjectKey == "" {
		return "", ErrNotFound
	}
	var scannedSub string
	err = s.db.QueryRowContext(ctx, `SELECT k.tenant_id, k.issued_by_subject_key
		FROM tenant_api_keys k
		JOIN tenants t ON t.id = k.tenant_id
		WHERE k.issued_by_provider = ? AND k.issued_by_subject_key = ? AND k.status = ?
			AND t.status IN (?, ?, ?)
		ORDER BY k.created_at DESC
		LIMIT 1`,
		provider, subjectKey, APIKeyActive, TenantActive, TenantProvisioning, TenantPending).Scan(&tenantID, &scannedSub)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrNotFound
		}
		return "", err
	}
	if !constantTimeEqualString(scannedSub, subjectKey) {
		return "", ErrNotFound
	}
	return tenantID, nil
}

func insertMCPOAuthAPIKeyTx(ctx context.Context, tx *sql.Tx, k *APIKey, fsPrefix, fsOps string, now time.Time) error {
	if k == nil {
		return fmt.Errorf("api key is required")
	}
	prefix, err := canonicalFSScopePrefix(fsPrefix)
	if err != nil {
		return err
	}
	if err := validateFSScopeOps(fsOps); err != nil {
		return err
	}
	scopeKind, err := apiKeyScopeKindForInsert(k)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tenant_api_keys
		(id, tenant_id, key_name, jwt_ciphertext, jwt_hash, token_version, status, scope_kind,
		 issued_by_provider, issued_by_subject_key, issued_by_metadata_json,
		 issued_at, revoked_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		k.ID, k.TenantID, k.KeyName, k.JWTCiphertext, k.JWTHash, k.TokenVersion, k.Status, scopeKind,
		MCPOAuthIssuerProvider, k.IssuedBySubjectKey, nullableBytes(k.IssuedByMetadataJSON),
		now, nil, now, now); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO tenant_api_key_fs_scopes
		(tenant_id, api_key_id, prefix, prefix_hash, ops, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		k.TenantID, k.ID, prefix, fsScopePrefixHash(prefix), fsOps, now, now)
	return err
}
