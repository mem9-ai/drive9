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

	// Seed active tenant on a utf8mb4_general_ci database too? Even on case-insensitive
	// default collations, use primary key IDs that are unique regardless of collation
	// for the parent API key rows, AND test case-only subject_key differences directly!
	const (
		tenantID    = "mcp-race-tenant"
		parentKeyID = "pk-target-1"
		otherKeyID  = "pk-other-2"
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
	for _, kid := range []string{parentKeyID, otherKeyID} {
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

	// Seed two unconsumed codes: one bound to "apikey:pk-target-1", and one whose
	// subject_key differs ONLY in ASCII case ("apikey:PK-TARGET-1") to verify
	// utf8mb4_bin prevents case-insensitive revocation bleed even on utf8mb4_general_ci!
	const challenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
	insertCode := func(rawCode, famID, subjectKey string) {
		t.Helper()
		if err := s.InsertMCPOAuthCode(ctx, &MCPOAuthCode{
			CodeHash:      HashMCPOAuthValue(rawCode),
			ClientID:      "client-1",
			RedirectURI:   "https://claude.ai/cb",
			TenantID:      tenantID,
			SubjectKey:    subjectKey,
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
	insertCode("raw-code-race-1", "fam-race-1", MCPOAuthAPIKeySubjectPrefix+parentKeyID)
	insertCode("raw-code-case-oidc", "fam-case-oidc", "oidc:SubJectOne")
	insertCode("raw-code-case-oidc-lower", "fam-case-oidc-lower", "oidc:subjectone")
	insertCode("raw-code-case-api-upper", "fam-case-api-upper", MCPOAuthAPIKeySubjectPrefix+"PK-TARGET-1")

	// 2. Deterministic interleaving #1:
	// T1 fixes `Now` BEFORE T2 and pins its MVCC `start_ts` inside `tx`;
	// T2 (`RevokeAPIKey` on `pk-target-1`) runs and COMMITS before T1 acquires `FOR UPDATE` on `mcp_oauth_codes`.
	// Verify immediately inside the hook that `raw-code-race-1` has `revoked_at IS NOT NULL` while
	// case-variant `apikey:PK-TARGET-1` still has `revoked_at IS NULL`!
	var hookAttempts atomic.Int32
	_, _, exErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:     HashMCPOAuthValue("raw-code-race-1"),
		ClientID:     "client-1",
		RedirectURI:  "https://claude.ai/cb",
		ExpectedS256: challenge,
		Resource:     "https://mcp.example/mcp",
		RefreshHash:  HashMCPOAuthValue("refresh-1"),
		RefreshTTL:   24 * time.Hour,
		testNow:      now.Add(-2 * time.Second), // strictly earlier than RevokeAPIKey's clock
		MintAccessToken: func(code MCPOAuthCode, _ time.Time) (*APIKey, error) {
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
			if hookAttempts.Add(1) > 1 {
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
			var targetRevoked, upperTwinRevoked sql.NullTime
			if err := s.DB().QueryRow(`SELECT revoked_at FROM mcp_oauth_codes WHERE code_hash = ?`, HashMCPOAuthValue("raw-code-race-1")).Scan(&targetRevoked); err != nil || !targetRevoked.Valid {
				t.Errorf("expected target code revoked_at to be non-NULL after RevokeAPIKey, got valid=%v err=%v", targetRevoked.Valid, err)
			}
			if err := s.DB().QueryRow(`SELECT revoked_at FROM mcp_oauth_codes WHERE code_hash = ?`, HashMCPOAuthValue("raw-code-case-api-upper")).Scan(&upperTwinRevoked); err != nil || upperTwinRevoked.Valid {
				t.Errorf("expected uppercase subject_key twin revoked_at to remain NULL under utf8mb4_bin, got valid=%v err=%v", upperTwinRevoked.Valid, err)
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

	// Both case-distinct OIDC codes ("oidc:SubJectOne" and "oidc:subjectone") exchange cleanly without colliding.
	for i, rawCode := range []string{"raw-code-case-oidc", "raw-code-case-oidc-lower"} {
		grantOut, _, gErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
			CodeHash:     HashMCPOAuthValue(rawCode),
			ClientID:     "client-1",
			RedirectURI:  "https://claude.ai/cb",
			ExpectedS256: challenge,
			Resource:     "https://mcp.example/mcp",
			RefreshHash:  HashMCPOAuthValue(fmt.Sprintf("refresh-oidc-%d", i)),
			RefreshTTL:   24 * time.Hour,
			testNow:      now,
			MintAccessToken: func(code MCPOAuthCode, _ time.Time) (*APIKey, error) {
				return &APIKey{
					ID:                 fmt.Sprintf("minted-oidc-%d", i),
					TenantID:           code.TenantID,
					KeyName:            "mcp-oauth",
					JWTCiphertext:      []byte("cipher"),
					JWTHash:            HashMCPOAuthValue(fmt.Sprintf("minted-oidc-jwt-%d", i)),
					TokenVersion:       1,
					Status:             APIKeyActive,
					ScopeKind:          APIKeyScopeKindFS,
					IssuedByProvider:   MCPOAuthIssuerProvider,
					IssuedBySubjectKey: code.FamilyID,
				}, nil
			},
		})
		if gErr != nil || grantOut == nil {
			t.Fatalf("exchange %s failed: %v", rawCode, gErr)
		}
	}

	// 3. Deterministic interleaving #2:
	// Verify verifyTenantAndParentKeyActiveTx's FOR UPDATE catches a concurrent UpdateTenantStatus(TenantDeleted)
	// committed after T1's MVCC snapshot start_ts (while plain SELECT in T1 still sees "active").
	insertCode("raw-code-tenant-del", "fam-tenant-del", MCPOAuthAPIKeySubjectPrefix+otherKeyID)
	var tenantHookAttempts atomic.Int32
	_, _, delErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:     HashMCPOAuthValue("raw-code-tenant-del"),
		ClientID:     "client-1",
		RedirectURI:  "https://claude.ai/cb",
		ExpectedS256: challenge,
		Resource:     "https://mcp.example/mcp",
		RefreshHash:  HashMCPOAuthValue("refresh-del"),
		RefreshTTL:   24 * time.Hour,
		testNow:      now,
		MintAccessToken: func(code MCPOAuthCode, _ time.Time) (*APIKey, error) {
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
			attempt := tenantHookAttempts.Add(1)
			if attempt > 1 {
				t.Errorf("unexpected retry attempt %d in deterministic tenant deletion test", attempt)
				return
			}
			var beforeStatus string
			if err := tx.QueryRowContext(ctx, `SELECT status FROM tenants WHERE id = ?`, tenantID).Scan(&beforeStatus); err != nil || beforeStatus != string(TenantActive) {
				t.Errorf("initial snapshot status = %q (err=%v), want active", beforeStatus, err)
			}
			if err := s.UpdateTenantStatus(ctx, tenantID, TenantDeleted); err != nil {
				t.Errorf("UpdateTenantStatus: %v", err)
			}
			var retainedSnap string
			if err := tx.QueryRowContext(ctx, `SELECT status FROM tenants WHERE id = ?`, tenantID).Scan(&retainedSnap); err != nil || retainedSnap != string(TenantActive) {
				t.Errorf("expected MVCC plain SELECT inside tx to still see active, got %q (err=%v)", retainedSnap, err)
			}
		},
	})
	if tenantHookAttempts.Load() != 1 {
		t.Fatalf("tenantHookAttempts = %d, want 1", tenantHookAttempts.Load())
	}
	if !errors.Is(delErr, ErrMCPOAuthInvalidGrant) {
		t.Fatalf("ExchangeMCPOAuthCode after concurrent UpdateTenantStatus(deleted) = %v, want ErrMCPOAuthInvalidGrant", delErr)
	}
}

func TestMCPOAuthProductionClockRechecksExpiryAfterLockWait(t *testing.T) {
	s := newControlStore(t)
	ctx := context.Background()
	startNow := time.Now().UTC()

	const (
		tenantID  = "mcp-prod-clock-tenant"
		challenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
	)
	if err := s.InsertTenant(ctx, &Tenant{
		ID:               tenantID,
		Status:           TenantActive,
		DBHost:           "127.0.0.1",
		DBPort:           4000,
		DBUser:           "root",
		DBPasswordCipher: []byte("cipher"),
		DBName:           "mcp_clock_db",
		Provider:         "local",
		SchemaVersion:    1,
		CreatedAt:        startNow,
		UpdatedAt:        startNow,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Authorization code NOT expired when ExchangeMCPOAuthCode starts, yet crosses
	// ExpiresAt while waiting before acquiring FOR UPDATE (production clock: testNow zero!).
	codeExpAt := time.Now().UTC().Add(800 * time.Millisecond)
	if err := s.InsertMCPOAuthCode(ctx, &MCPOAuthCode{
		CodeHash:      HashMCPOAuthValue("code-expiring-during-wait"),
		ClientID:      "client-clock",
		RedirectURI:   "https://claude.ai/cb",
		TenantID:      tenantID,
		SubjectKey:    "oidc:clock-user",
		Scope:         "files",
		FSPrefix:      "/",
		FSOps:         "read,list,search,write,delete",
		RootPrefix:    "/",
		CodeChallenge: challenge,
		Resource:      "https://mcp.example/mcp",
		FamilyID:      "fam-expiring-code",
		ExpiresAt:     codeExpAt,
		CreatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if !time.Now().UTC().Before(codeExpAt) {
		t.Fatalf("setup raced past code ExpiresAt (%s) before ExchangeMCPOAuthCode started", codeExpAt)
	}
	_, _, codeExpErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:     HashMCPOAuthValue("code-expiring-during-wait"),
		ClientID:     "client-clock",
		RedirectURI:  "https://claude.ai/cb",
		ExpectedS256: challenge,
		Resource:     "https://mcp.example/mcp",
		RefreshHash:  HashMCPOAuthValue("ref-should-not-persist"),
		RefreshTTL:   time.Hour,
		MintAccessToken: func(code MCPOAuthCode, _ time.Time) (*APIKey, error) {
			return &APIKey{
				ID:                 "key-should-not-persist",
				TenantID:           code.TenantID,
				KeyName:            "mcp-oauth",
				JWTCiphertext:      []byte("c"),
				JWTHash:            HashMCPOAuthValue("jwt-should-not-persist"),
				TokenVersion:       1,
				Status:             APIKeyActive,
				ScopeKind:          APIKeyScopeKindFS,
				IssuedByProvider:   MCPOAuthIssuerProvider,
				IssuedBySubjectKey: code.FamilyID,
			}, nil
		},
		beforeCodeLock: func(*sql.Tx) {
			waitUntilAfter(codeExpAt)
		},
	})
	if !errors.Is(codeExpErr, ErrMCPOAuthInvalidGrant) {
		t.Fatalf("production clock code exchange crossing ExpiresAt during lock wait = %v, want ErrMCPOAuthInvalidGrant", codeExpErr)
	}

	// 2. Code exchange whose lock wait completes BEFORE ExpiresAt succeeds, then
	// RotateMCPOAuthRefresh with short RefreshTTL crossing RefreshExpiresAt during lock wait fails!
	if err := s.InsertMCPOAuthCode(ctx, &MCPOAuthCode{
		CodeHash:      HashMCPOAuthValue("code-valid-before-exp"),
		ClientID:      "client-clock",
		RedirectURI:   "https://claude.ai/cb",
		TenantID:      tenantID,
		SubjectKey:    "oidc:clock-user",
		Scope:         "files",
		FSPrefix:      "/",
		FSOps:         "read,list,search,write,delete",
		RootPrefix:    "/",
		CodeChallenge: challenge,
		Resource:      "https://mcp.example/mcp",
		FamilyID:      "fam-short-refresh",
		ExpiresAt:     time.Now().UTC().Add(5 * time.Second),
		CreatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	grant, _, okErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:     HashMCPOAuthValue("code-valid-before-exp"),
		ClientID:     "client-clock",
		RedirectURI:  "https://claude.ai/cb",
		ExpectedS256: challenge,
		Resource:     "https://mcp.example/mcp",
		RefreshHash:  HashMCPOAuthValue("short-refresh-tok"),
		RefreshTTL:   800 * time.Millisecond,
		MintAccessToken: func(code MCPOAuthCode, _ time.Time) (*APIKey, error) {
			return &APIKey{
				ID:                 "key-ok-1",
				TenantID:           code.TenantID,
				KeyName:            "mcp-oauth",
				JWTCiphertext:      []byte("c1"),
				JWTHash:            HashMCPOAuthValue("jwt-ok-1"),
				TokenVersion:       1,
				Status:             APIKeyActive,
				ScopeKind:          APIKeyScopeKindFS,
				IssuedByProvider:   MCPOAuthIssuerProvider,
				IssuedBySubjectKey: code.FamilyID,
			}, nil
		},
	})
	if okErr != nil || grant == nil {
		t.Fatalf("expected exchange before expiry to succeed, got err=%v", okErr)
	}
	if !time.Now().UTC().Before(grant.RefreshExpiresAt) {
		t.Fatalf("setup raced past RefreshExpiresAt (%s) before RotateMCPOAuthRefresh started", grant.RefreshExpiresAt)
	}

	_, _, refExpErr := s.RotateMCPOAuthRefresh(ctx, RotateMCPOAuthRefreshInput{
		OldRefreshHash: HashMCPOAuthValue("short-refresh-tok"),
		NewRefreshHash: HashMCPOAuthValue("short-refresh-tok-2"),
		RefreshTTL:     time.Hour,
		ClientID:       "client-clock",
		MintAccessToken: func(g MCPOAuthGrant, _ time.Time) (*APIKey, error) {
			return &APIKey{
				ID:                 "key-should-not-mint-2",
				TenantID:           g.TenantID,
				KeyName:            "mcp-oauth",
				JWTCiphertext:      []byte("c2"),
				JWTHash:            HashMCPOAuthValue("jwt-should-not-mint-2"),
				TokenVersion:       1,
				Status:             APIKeyActive,
				ScopeKind:          APIKeyScopeKindFS,
				IssuedByProvider:   MCPOAuthIssuerProvider,
				IssuedBySubjectKey: g.FamilyID,
			}, nil
		},
		beforeGrantLock: func(*sql.Tx) {
			waitUntilAfter(grant.RefreshExpiresAt)
		},
	})
	if !errors.Is(refExpErr, ErrMCPOAuthInvalidGrant) {
		t.Fatalf("production clock refresh rotation crossing RefreshExpiresAt during lock wait = %v, want ErrMCPOAuthInvalidGrant", refExpErr)
	}

	// 3. Code live when mcp_oauth_codes row is locked AND initial validation passes,
	// then crosses ExpiresAt while verifyTenantAndParentKeyActiveTx waits on tenants FOR UPDATE!
	codeTenantWaitExp := time.Now().UTC().Add(800 * time.Millisecond)
	if err := s.InsertMCPOAuthCode(ctx, &MCPOAuthCode{
		CodeHash:      HashMCPOAuthValue("code-expiring-on-tenant-lock"),
		ClientID:      "client-clock",
		RedirectURI:   "https://claude.ai/cb",
		TenantID:      tenantID,
		SubjectKey:    "oidc:clock-user",
		Scope:         "files",
		FSPrefix:      "/",
		FSOps:         "read,list,search,write,delete",
		RootPrefix:    "/",
		CodeChallenge: challenge,
		Resource:      "https://mcp.example/mcp",
		FamilyID:      "fam-tenant-lock-exp",
		ExpiresAt:     codeTenantWaitExp,
		CreatedAt:     time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	holdTx, err := s.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holdTx.Rollback() }()
	var heldStatus string
	if err := holdTx.QueryRowContext(ctx, `SELECT status FROM tenants WHERE id = ? FOR UPDATE`, tenantID).Scan(&heldStatus); err != nil {
		t.Fatal(err)
	}
	enteredEligibilityLock := make(chan struct{})
	go func() {
		<-enteredEligibilityLock
		waitUntilAfter(codeTenantWaitExp)
		_ = holdTx.Rollback()
	}()
	var eligibilityAttempts atomic.Int32
	_, _, tenantLockExpErr := s.ExchangeMCPOAuthCode(ctx, ExchangeMCPOAuthCodeInput{
		CodeHash:     HashMCPOAuthValue("code-expiring-on-tenant-lock"),
		ClientID:     "client-clock",
		RedirectURI:  "https://claude.ai/cb",
		ExpectedS256: challenge,
		Resource:     "https://mcp.example/mcp",
		RefreshHash:  HashMCPOAuthValue("ref-tenant-lock-exp"),
		RefreshTTL:   time.Hour,
		MintAccessToken: func(code MCPOAuthCode, _ time.Time) (*APIKey, error) {
			return &APIKey{
				ID:                 "key-should-not-mint-3",
				TenantID:           code.TenantID,
				KeyName:            "mcp-oauth",
				JWTCiphertext:      []byte("c3"),
				JWTHash:            HashMCPOAuthValue("jwt-should-not-mint-3"),
				TokenVersion:       1,
				Status:             APIKeyActive,
				ScopeKind:          APIKeyScopeKindFS,
				IssuedByProvider:   MCPOAuthIssuerProvider,
				IssuedBySubjectKey: code.FamilyID,
			}, nil
		},
		beforeEligibilityLock: func() {
			n := eligibilityAttempts.Add(1)
			if n > 1 {
				t.Errorf("unexpected retry attempt %d; expected single post-eligibility-lock check", n)
				return
			}
			if !time.Now().UTC().Before(codeTenantWaitExp) {
				t.Errorf("code already expired (%s) before verifyTenantAndParentKeyActiveTx started", codeTenantWaitExp)
			}
			close(enteredEligibilityLock)
		},
	})
	if eligibilityAttempts.Load() != 1 {
		t.Fatalf("eligibilityAttempts = %d, want 1", eligibilityAttempts.Load())
	}
	if !errors.Is(tenantLockExpErr, ErrMCPOAuthInvalidGrant) {
		t.Fatalf("code expiring during tenant FOR UPDATE lock wait = %v, want ErrMCPOAuthInvalidGrant", tenantLockExpErr)
	}
}

func waitUntilAfter(deadline time.Time) {
	for {
		rem := time.Until(deadline)
		if rem <= 0 {
			return
		}
		timer := time.NewTimer(rem + 10*time.Millisecond)
		<-timer.C
	}
}
