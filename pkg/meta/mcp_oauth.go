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
)

var (
	// ErrMCPOAuthInvalidGrant indicates an unknown, expired, mismatched, or
	// revoked authorization code or refresh token.
	ErrMCPOAuthInvalidGrant = errors.New("invalid_grant")

	// ErrMCPOAuthCodeReplayed indicates a previously consumed authorization
	// code was presented again; the associated grant family has been revoked.
	ErrMCPOAuthCodeReplayed = errors.New("authorization_code_replayed")

	// ErrMCPOAuthRefreshReused indicates a previously rotated refresh token was
	// presented again; the entire grant family has been revoked.
	ErrMCPOAuthRefreshReused = errors.New("refresh_token_reused")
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

// InsertMCPOAuthClient persists a newly registered OAuth 2.1 client.
func (s *Store) InsertMCPOAuthClient(ctx context.Context, c *MCPOAuthClient) (err error) {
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
	_, err = s.db.ExecContext(ctx, `INSERT INTO mcp_oauth_clients
		(client_id_hash, client_id, client_name, client_secret_hash, token_endpoint_auth_method, redirect_uris_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		HashMCPOAuthValue(c.ClientID), c.ClientID, c.ClientName, c.ClientSecretHash, authMethod, urisJSON, now.UTC(), now.UTC())
	if isDuplicateEntry(err) {
		return ErrDuplicate
	}
	return err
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
	_, err = s.db.ExecContext(ctx, `INSERT INTO mcp_oauth_codes
		(code_hash, client_id, redirect_uri, tenant_id, subject_key, scope, fs_prefix, fs_ops, root_prefix,
		 code_challenge, resource, family_id, consumed_at, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)`,
		code.CodeHash, code.ClientID, code.RedirectURI, code.TenantID, code.SubjectKey, code.Scope,
		fsPrefix, code.FSOps, rootPrefix, code.CodeChallenge, code.Resource, code.FamilyID,
		code.ExpiresAt.UTC(), now.UTC())
	if isDuplicateEntry(err) {
		return ErrDuplicate
	}
	return err
}

// ExchangeMCPOAuthCodeInput supplies verification and token-minting callbacks
// for an atomic authorization_code -> (access_token, refresh_token) exchange.
type ExchangeMCPOAuthCodeInput struct {
	CodeHash        string
	ClientID        string
	RedirectURI     string
	ExpectedS256    string
	Resource        string
	RefreshHash     string
	RefreshExpires  time.Time
	Now             time.Time
	MintAccessToken func(code MCPOAuthCode) (*APIKey, error)
}

// ExchangeMCPOAuthCode atomically consumes a single-use authorization code,
// verifies client_id, redirect_uri, PKCE S256 challenge, and resource indicator,
// and persists both the fs_scoped API key and the refresh-token grant family.
//
// If a previously consumed authorization code is replayed, ExchangeMCPOAuthCode
// durably revokes the grant family minted from that code before returning
// ErrMCPOAuthCodeReplayed (RFC 6749 §4.1.2 / OAuth 2.1).
func (s *Store) ExchangeMCPOAuthCode(ctx context.Context, in ExchangeMCPOAuthCodeInput) (out *MCPOAuthGrant, apiKey *APIKey, err error) {
	start := time.Now()
	defer observeMeta(ctx, "exchange_mcp_oauth_code", start, &err)
	now := in.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}

	var (
		replayed         bool
		evictTenantID    string
		mintedKey        *APIKey
		persistedGrant   *MCPOAuthGrant
		validationFailed bool
	)

	txErr := s.InTx(ctx, func(tx *sql.Tx) error {
		var rec MCPOAuthCode
		var consumed sql.NullTime
		err := tx.QueryRowContext(ctx, `SELECT
				code_hash, client_id, redirect_uri, tenant_id, subject_key, scope,
				fs_prefix, fs_ops, root_prefix, code_challenge, resource, family_id,
				consumed_at, expires_at, created_at
			FROM mcp_oauth_codes
			WHERE code_hash = ?
			FOR UPDATE`, in.CodeHash).Scan(
			&rec.CodeHash, &rec.ClientID, &rec.RedirectURI, &rec.TenantID, &rec.SubjectKey, &rec.Scope,
			&rec.FSPrefix, &rec.FSOps, &rec.RootPrefix, &rec.CodeChallenge, &rec.Resource, &rec.FamilyID,
			&consumed, &rec.ExpiresAt, &rec.CreatedAt,
		)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				validationFailed = true
				return nil
			}
			return err
		}

		if consumed.Valid {
			replayed = true
			evictTenantID = rec.TenantID
			return revokeGrantFamilyTx(ctx, tx, rec.TenantID, rec.FamilyID, now)
		}

		if !rec.ExpiresAt.After(now) ||
			!constantTimeEqualString(rec.ClientID, in.ClientID) ||
			!constantTimeEqualString(rec.RedirectURI, in.RedirectURI) ||
			!constantTimeEqualString(rec.CodeChallenge, in.ExpectedS256) ||
			(in.Resource != "" && !constantTimeEqualString(rec.Resource, in.Resource)) {
			validationFailed = true
			return nil
		}

		var tenantStatus string
		if err := tx.QueryRowContext(ctx, `SELECT status FROM tenants WHERE id = ?`, rec.TenantID).Scan(&tenantStatus); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				validationFailed = true
				return nil
			}
			return err
		}
		if TenantStatus(tenantStatus) != TenantActive {
			validationFailed = true
			return nil
		}

		res, err := tx.ExecContext(ctx, `UPDATE mcp_oauth_codes
			SET consumed_at = ?
			WHERE code_hash = ? AND consumed_at IS NULL`, now, in.CodeHash)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n != 1 {
			validationFailed = true
			return nil
		}

		key, err := in.MintAccessToken(rec)
		if err != nil {
			return err
		}
		if err := insertMCPOAuthAPIKeyTx(ctx, tx, key, rec.FSPrefix, rec.FSOps, now); err != nil {
			return err
		}

		_, err = tx.ExecContext(ctx, `INSERT INTO mcp_oauth_grants
			(family_id, client_id, tenant_id, subject_key, scope, fs_prefix, fs_ops, root_prefix,
			 active_api_key_id, current_refresh_hash, refresh_expires_at, revoked_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)`,
			rec.FamilyID, rec.ClientID, rec.TenantID, rec.SubjectKey, rec.Scope, rec.FSPrefix, rec.FSOps, rec.RootPrefix,
			key.ID, in.RefreshHash, in.RefreshExpires.UTC(), now, now)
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
			ActiveAPIKeyID:     key.ID,
			CurrentRefreshHash: in.RefreshHash,
			RefreshExpiresAt:   in.RefreshExpires.UTC(),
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
type RotateMCPOAuthRefreshInput struct {
	OldRefreshHash    string
	NewRefreshHash    string
	NewRefreshExpires time.Time
	ClientID          string
	RequestedScope    string
	Now               time.Time
	MintAccessToken   func(grant MCPOAuthGrant) (*APIKey, error)
}

// RotateMCPOAuthRefresh atomically rotates a refresh token, revoking the prior
// access token and recording the spent refresh hash. If a spent refresh token
// is replayed, the entire grant family and all associated access tokens are
// durably revoked before returning ErrMCPOAuthRefreshReused.
func (s *Store) RotateMCPOAuthRefresh(ctx context.Context, in RotateMCPOAuthRefreshInput) (out *MCPOAuthGrant, apiKey *APIKey, err error) {
	start := time.Now()
	defer observeMeta(ctx, "rotate_mcp_oauth_refresh", start, &err)
	now := in.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}

	var (
		reused           bool
		validationFailed bool
		evictTenantID    string
		mintedKey        *APIKey
		updatedGrant     *MCPOAuthGrant
	)

	txErr := s.InTx(ctx, func(tx *sql.Tx) error {
		var rec MCPOAuthGrant
		var revoked sql.NullTime
		err := tx.QueryRowContext(ctx, `SELECT
				family_id, client_id, tenant_id, subject_key, scope, fs_prefix, fs_ops, root_prefix,
				active_api_key_id, current_refresh_hash, refresh_expires_at, revoked_at, created_at, updated_at
			FROM mcp_oauth_grants
			WHERE current_refresh_hash = ?
			FOR UPDATE`, in.OldRefreshHash).Scan(
			&rec.FamilyID, &rec.ClientID, &rec.TenantID, &rec.SubjectKey, &rec.Scope, &rec.FSPrefix, &rec.FSOps, &rec.RootPrefix,
			&rec.ActiveAPIKeyID, &rec.CurrentRefreshHash, &rec.RefreshExpiresAt, &revoked, &rec.CreatedAt, &rec.UpdatedAt,
		)
		if errors.Is(err, sql.ErrNoRows) {
			var spentFamily, spentTenant string
			spentErr := tx.QueryRowContext(ctx, `SELECT family_id, tenant_id
				FROM mcp_oauth_spent_refresh
				WHERE refresh_hash = ?
				FOR UPDATE`, in.OldRefreshHash).Scan(&spentFamily, &spentTenant)
			if spentErr == nil {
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

		if revoked.Valid || !rec.RefreshExpiresAt.After(now) || !constantTimeEqualString(rec.ClientID, in.ClientID) {
			validationFailed = true
			return nil
		}
		if in.RequestedScope != "" && in.RequestedScope != rec.Scope {
			validationFailed = true
			return nil
		}

		var tenantStatus string
		if err := tx.QueryRowContext(ctx, `SELECT status FROM tenants WHERE id = ?`, rec.TenantID).Scan(&tenantStatus); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				validationFailed = true
				return nil
			}
			return err
		}
		if TenantStatus(tenantStatus) != TenantActive {
			validationFailed = true
			return nil
		}

		if _, err := tx.ExecContext(ctx, `INSERT INTO mcp_oauth_spent_refresh
			(refresh_hash, family_id, client_id, tenant_id, created_at)
			VALUES (?, ?, ?, ?, ?)`,
			in.OldRefreshHash, rec.FamilyID, rec.ClientID, rec.TenantID, now); err != nil {
			return err
		}

		key, err := in.MintAccessToken(rec)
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
			key.ID, in.NewRefreshHash, in.NewRefreshExpires.UTC(), now, rec.FamilyID); err != nil {
			return err
		}

		rec.ActiveAPIKeyID = key.ID
		rec.CurrentRefreshHash = in.NewRefreshHash
		rec.RefreshExpiresAt = in.NewRefreshExpires.UTC()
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
			// RFC 7009 §2.1: a client must not be able to revoke tokens issued to a different client.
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
