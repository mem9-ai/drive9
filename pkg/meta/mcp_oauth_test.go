package meta

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestInsertMCPOAuthClientConcurrentMaxCap(t *testing.T) {
	s := newControlStore(t)
	ctx := context.Background()

	const (
		maxClients = 4
		workers    = 20
	)
	var (
		wg        sync.WaitGroup
		startGate = make(chan struct{})
		inserted  atomic.Int32
		capped    atomic.Int32
	)
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			err := s.InsertMCPOAuthClient(ctx, &MCPOAuthClient{
				ClientID:                fmt.Sprintf("concurrent-client-%02d", i),
				ClientName:              fmt.Sprintf("Client %d", i),
				TokenEndpointAuthMethod: "none",
				RedirectURIs:            []string{"https://claude.ai/api/mcp/auth_callback"},
			}, maxClients)
			if err == nil {
				inserted.Add(1)
				return
			}
			if errors.Is(err, ErrMCPOAuthClientLimitReached) {
				capped.Add(1)
				return
			}
			errCh <- err
		}()
	}
	close(startGate)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("unexpected InsertMCPOAuthClient error: %v", err)
	}
	if got := inserted.Load(); got != maxClients {
		t.Fatalf("inserted = %d, want exact %d", got, maxClients)
	}
	if got := capped.Load(); got != workers-maxClients {
		t.Fatalf("capped = %d, want %d", got, workers-maxClients)
	}
	var dbCount int
	if err := s.DB().QueryRow(`SELECT COUNT(*) FROM mcp_oauth_clients`).Scan(&dbCount); err != nil {
		t.Fatal(err)
	}
	if dbCount != maxClients {
		t.Fatalf("DB mcp_oauth_clients count = %d, want %d", dbCount, maxClients)
	}
}

func TestExchangeMCPOAuthCodeDeterministicRevokeInterleavingAndCollation(t *testing.T) {
	s := newControlStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	// 1. Verify subject_key columns on both mcp_oauth_codes and mcp_oauth_grants pin utf8mb4_bin.
	for _, tbl := range []string{"mcp_oauth_codes", "mcp_oauth_grants"} {
		var field, colType string
		var collation sql.NullString
		var nullFlag, key string
		var defVal sql.NullString
		var extra, privs, comment string
		if err := s.DB().QueryRow(fmt.Sprintf("SHOW FULL COLUMNS FROM %s LIKE 'subject_key'", tbl)).Scan(
			&field, &colType, &collation, &nullFlag, &key, &defVal, &extra, &privs, &comment,
		); err != nil {
			t.Fatalf("SHOW FULL COLUMNS on %s.subject_key: %v", tbl, err)
		}
		if collation.String != "utf8mb4_bin" {
			t.Fatalf("%s.subject_key collation = %q, want utf8mb4_bin", tbl, collation.String)
		}
	}

	// Seed active tenant + parent fs_scoped API key.
	const (
		tenantID    = "mcp-race-tenant"
		parentKeyID = "ParentKeyAbCd"
		caseTwinID  = "parentkeyabcd"
	)
	if err := s.InsertTenant(ctx, &Tenant{
		ID:               tenantID,
		Status:           TenantActive,
		DBHost:           "127.0.0.1",
		DBPort:           4000,
		DBUser:           "root",
		DBPasswordCipher: []byte("cipher"),
		DBName:           "mcp_race_db",
		Provider:         "local",
		SchemaVersion:    1,
		CreatedAt:        now,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}
	for _, kid := range []string{parentKeyID, caseTwinID} {
		if err := s.InsertAPIKey(ctx, &APIKey{
			ID:            kid,
			TenantID:      tenantID,
			KeyName:       kid,
			JWTCiphertext: []byte("enc-" + kid),
			JWTHash:       HashMCPOAuthValue("jwt-" + kid),
			TokenVersion:  1,
			Status:        APIKeyActive,
			ScopeKind:     APIKeyScopeKindFS,
			IssuedAt:      now,
			CreatedAt:     now,
			UpdatedAt:     now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Seed two unconsumed codes: one bound to "apikey:ParentKeyAbCd" and one to lowercase twin "apikey:parentkeyabcd".
	const challenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
	insertCode := func(rawCode, famID, parentID string) {
		t.Helper()
		if err := s.InsertMCPOAuthCode(ctx, &MCPOAuthCode{
			CodeHash:      HashMCPOAuthValue(rawCode),
			ClientID:      "client-1",
			RedirectURI:   "https://claude.ai/cb",
			TenantID:      tenantID,
			SubjectKey:    MCPOAuthAPIKeySubjectPrefix + parentID,
			Scope:         "files:read",
			FSPrefix:      "/docs",
			FSOps:         "read,list,search",
			RootPrefix:    "/docs",
			CodeChallenge: challenge,
			Resource:      "https://mcp.example/mcp",
			FamilyID:      famID,
			ExpiresAt:     now.Add(5 * time.Minute),
			CreatedAt:     now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	insertCode("raw-code-race-1", "fam-race-1", parentKeyID)
	insertCode("raw-code-case-twin", "fam-case-twin", caseTwinID)

	// 2. Deterministic interleaving #1:
	// T1 fixes `Now` BEFORE T2 and pins its MVCC `start_ts` inside `tx`;
	// T2 (`RevokeAPIKey` on `ParentKeyAbCd`) runs and COMMITS before T1 acquires `FOR UPDATE` on `mcp_oauth_codes`.
	// T1 MUST reject the exchange (`ErrMCPOAuthInvalidGrant`), while lowercase `caseTwinID` stays untouched!
	var hookRan atomic.Bool
	_, _, exErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:       HashMCPOAuthValue("raw-code-race-1"),
		ClientID:       "client-1",
		RedirectURI:    "https://claude.ai/cb",
		ExpectedS256:   challenge,
		Resource:       "https://mcp.example/mcp",
		RefreshHash:    HashMCPOAuthValue("refresh-1"),
		RefreshExpires: now.Add(24 * time.Hour),
		Now:            now.Add(-2 * time.Second), // strictly earlier than RevokeAPIKey's clock
		MintAccessToken: func(code MCPOAuthCode) (*APIKey, error) {
			return &APIKey{
				ID:                 "minted-should-not-persist",
				TenantID:           code.TenantID,
				KeyName:            "mcp-oauth",
				JWTCiphertext:      []byte("cipher"),
				JWTHash:            HashMCPOAuthValue("minted-jwt-1"),
				TokenVersion:       1,
				Status:             APIKeyActive,
				ScopeKind:          APIKeyScopeKindFS,
				IssuedByProvider:   MCPOAuthIssuerProvider,
				IssuedBySubjectKey: code.FamilyID,
			}, nil
		},
		beforeCodeLock: func(tx *sql.Tx) {
			if hookRan.Swap(true) {
				return
			}
			// Pin tx's MVCC snapshot start_ts while parentKeyID is still active.
			var snapStatus string
			if err := tx.QueryRowContext(ctx, `SELECT status FROM tenant_api_keys WHERE tenant_id = ? AND id = ?`, tenantID, parentKeyID).Scan(&snapStatus); err != nil || snapStatus != string(APIKeyActive) {
				t.Errorf("unexpected pre-revoke snapshot status=%q err=%v", snapStatus, err)
			}
			// Commit RevokeAPIKey on a separate connection before T1 locks mcp_oauth_codes.
			if err := s.RevokeAPIKey(ctx, tenantID, parentKeyID); err != nil {
				t.Errorf("concurrent RevokeAPIKey failed: %v", err)
			}
		},
	})
	if !errors.Is(exErr, ErrMCPOAuthInvalidGrant) {
		t.Fatalf("ExchangeMCPOAuthCode after concurrent RevokeAPIKey = %v, want ErrMCPOAuthInvalidGrant", exErr)
	}
	var leakedGrants int
	_ = s.DB().QueryRow(`SELECT COUNT(*) FROM mcp_oauth_grants WHERE family_id = 'fam-race-1'`).Scan(&leakedGrants)
	if leakedGrants != 0 {
		t.Fatalf("expected 0 grants persisted for revoked parent key, got %d", leakedGrants)
	}

	// Lowercase twin code ("parentkeyabcd" != "ParentKeyAbCd" under utf8mb4_bin) MUST still exchange cleanly!
	grantTwin, _, twinErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:       HashMCPOAuthValue("raw-code-case-twin"),
		ClientID:       "client-1",
		RedirectURI:    "https://claude.ai/cb",
		ExpectedS256:   challenge,
		Resource:       "https://mcp.example/mcp",
		RefreshHash:    HashMCPOAuthValue("refresh-twin"),
		RefreshExpires: now.Add(24 * time.Hour),
		Now:            now,
		MintAccessToken: func(code MCPOAuthCode) (*APIKey, error) {
			return &APIKey{
				ID:                 "minted-twin",
				TenantID:           code.TenantID,
				KeyName:            "mcp-oauth",
				JWTCiphertext:      []byte("cipher-twin"),
				JWTHash:            HashMCPOAuthValue("minted-jwt-twin"),
				TokenVersion:       1,
				Status:             APIKeyActive,
				ScopeKind:          APIKeyScopeKindFS,
				IssuedByProvider:   MCPOAuthIssuerProvider,
				IssuedBySubjectKey: code.FamilyID,
			}, nil
		},
	})
	if twinErr != nil || grantTwin == nil {
		t.Fatalf("utf8mb4_bin case-twin code should not have been revoked by ParentKeyAbCd: err=%v", twinErr)
	}

	// 3. Deterministic interleaving #2:
	// Verify verifyTenantAndParentKeyActiveTx's FOR UPDATE catches a concurrent UpdateTenantStatus(TenantDeleted)
	// committed after T1's MVCC snapshot start_ts (without touching mcp_oauth_codes.revoked_at).
	insertCode("raw-code-tenant-del", "fam-tenant-del", caseTwinID)
	var tenantHookRan atomic.Bool
	_, _, delErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:       HashMCPOAuthValue("raw-code-tenant-del"),
		ClientID:       "client-1",
		RedirectURI:    "https://claude.ai/cb",
		ExpectedS256:   challenge,
		Resource:       "https://mcp.example/mcp",
		RefreshHash:    HashMCPOAuthValue("refresh-del"),
		RefreshExpires: now.Add(24 * time.Hour),
		Now:            now,
		MintAccessToken: func(code MCPOAuthCode) (*APIKey, error) {
			return &APIKey{
				ID:                 "minted-del",
				TenantID:           code.TenantID,
				KeyName:            "mcp-oauth",
				JWTCiphertext:      []byte("cipher-del"),
				JWTHash:            HashMCPOAuthValue("minted-jwt-del"),
				TokenVersion:       1,
				Status:             APIKeyActive,
				ScopeKind:          APIKeyScopeKindFS,
				IssuedByProvider:   MCPOAuthIssuerProvider,
				IssuedBySubjectKey: code.FamilyID,
			}, nil
		},
		beforeCodeLock: func(tx *sql.Tx) {
			if tenantHookRan.Swap(true) {
				return
			}
			var snapTenantStatus string
			_ = tx.QueryRowContext(ctx, `SELECT status FROM tenants WHERE id = ?`, tenantID).Scan(&snapTenantStatus)
			if err := s.UpdateTenantStatus(ctx, tenantID, TenantDeleted); err != nil {
				t.Errorf("UpdateTenantStatus: %v", err)
			}
		},
	})
	if !errors.Is(delErr, ErrMCPOAuthInvalidGrant) {
		t.Fatalf("ExchangeMCPOAuthCode after concurrent UpdateTenantStatus(deleted) = %v, want ErrMCPOAuthInvalidGrant", delErr)
	}
}
