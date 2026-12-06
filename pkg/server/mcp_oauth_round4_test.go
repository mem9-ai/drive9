package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/mem9-ai/drive9/internal/testtidb"
	"github.com/mem9-ai/drive9/pkg/encrypt"
	"github.com/mem9-ai/drive9/pkg/mcp"
	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
)

// nativeUnknownOutcomeProvisioner simulates TiDB Cloud Native early-binding
// cluster creation where CreateCluster may succeed in the cloud and then lose
// its HTTP response before the server receives ClusterID.
type nativeUnknownOutcomeProvisioner struct {
	t                 *testing.T
	baseDSN           string
	host              string
	port              int
	user              string
	pass              string
	runID             string
	seq               atomic.Int32
	createCalls       atomic.Int32
	deprovisionCalls  atomic.Int32
	listCalls         atomic.Int32
	dropCreateResp    atomic.Bool
	failList          atomic.Bool
	failDeprovision   atomic.Bool
	sysUserCleanup    sync.Once
	sysAuth           string
	mu                sync.Mutex
	cloudClustersByID map[string]tenant.CloudClusterInfo
	dbNameByClusterID map[string]string
}

func (p *nativeUnknownOutcomeProvisioner) ProviderType() string {
	return tenant.ProviderTiDBCloudNative
}

func (p *nativeUnknownOutcomeProvisioner) ProvisioningCloudProvider() string { return "aws" }
func (p *nativeUnknownOutcomeProvisioner) ProvisioningRegion() string        { return "us-east-1" }

func (p *nativeUnknownOutcomeProvisioner) DefaultCredentials() (tenant.CredentialProvisionRequest, bool) {
	return tenant.CredentialProvisionRequest{PublicKey: "pub-default", PrivateKey: "priv-default"}, true
}

func (p *nativeUnknownOutcomeProvisioner) ResolveAPIKeyIdentity(_ context.Context, req tenant.CredentialProvisionRequest) (*tenant.TiDBCloudAPIKeyIdentity, error) {
	if strings.TrimSpace(req.PublicKey) == "" || strings.TrimSpace(req.PrivateKey) == "" {
		return nil, tenant.ErrCredentialsRequired
	}
	return &tenant.TiDBCloudAPIKeyIdentity{
		OrganizationID: "org-mcp-test",
		Role:           tenant.TiDBCloudRoleOrgOwner,
	}, nil
}

func (p *nativeUnknownOutcomeProvisioner) ResolveOrganizationPlan(_ context.Context, organizationID string, _ tenant.CredentialProvisionRequest) (*tenant.TiDBCloudOrganizationPlan, error) {
	return &tenant.TiDBCloudOrganizationPlan{
		OrganizationID: organizationID,
		IsFree:         false,
	}, nil
}

func (p *nativeUnknownOutcomeProvisioner) Provision(context.Context, string) (*tenant.ClusterInfo, error) {
	return nil, fmt.Errorf("unexpected non-early-bound Provision call")
}

func (p *nativeUnknownOutcomeProvisioner) InitSchema(context.Context, string) error {
	return nil
}

func (p *nativeUnknownOutcomeProvisioner) EnsureSystemUser(ctx context.Context, _ string, _ string) (string, string, bool, error) {
	if p.user != "" && p.pass != "" {
		return p.user, p.pass, true, nil
	}
	cfg, err := mysql.ParseDSN(p.baseDSN)
	if err != nil {
		return "", "", false, err
	}
	adminCfg := *cfg
	adminCfg.DBName = ""
	adminDSN := adminCfg.FormatDSN()
	adminDB, err := sql.Open("mysql", adminDSN)
	if err != nil {
		return "", "", false, err
	}
	defer func() { _ = adminDB.Close() }()
	sysUser := "mcp_sys_" + p.runID
	p.mu.Lock()
	if p.sysAuth == "" {
		buf := make([]byte, 16)
		_, _ = rand.Read(buf)
		p.sysAuth = hex.EncodeToString(buf)
	}
	sysAuth := p.sysAuth
	p.mu.Unlock()

	p.sysUserCleanup.Do(func() {
		p.t.Cleanup(func() {
			cdb, oerr := sql.Open("mysql", adminDSN)
			if oerr == nil {
				_, _ = cdb.Exec(fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", sysUser))
				_, _ = cdb.Exec("FLUSH PRIVILEGES")
				_ = cdb.Close()
			}
		})
	})

	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf("CREATE USER IF NOT EXISTS '%s'@'%%' IDENTIFIED BY '%s'", sysUser, sysAuth)); err != nil {
		return "", "", false, err
	}
	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf("GRANT ALL PRIVILEGES ON `mcp_nat_%s_%%`.* TO '%s'@'%%'", p.runID, sysUser)); err != nil {
		_, _ = adminDB.ExecContext(ctx, fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", sysUser))
		return "", "", false, err
	}
	_, _ = adminDB.ExecContext(ctx, "FLUSH PRIVILEGES")
	return sysUser, sysAuth, true, nil
}

func (p *nativeUnknownOutcomeProvisioner) CreateClusterWithCredentialsAndQuota(
	ctx context.Context,
	tenantID string,
	_ tenant.CredentialProvisionRequest,
	_ tenant.QuotaUpdateOptions,
) (*tenant.ClusterInfo, *tenant.QuotaCloudConfig, error) {
	p.createCalls.Add(1)
	n := p.seq.Add(1)
	clusterID := fmt.Sprintf("cloud-cluster-%s-%d", p.runID, n)
	dbName := fmt.Sprintf("mcp_nat_%s_%d", p.runID, n)

	cfg, err := mysql.ParseDSN(p.baseDSN)
	if err != nil {
		return nil, nil, err
	}
	adminCfg := *cfg
	adminCfg.DBName = ""
	adminDB, err := sql.Open("mysql", adminCfg.FormatDSN())
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = adminDB.Close() }()
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE "+dbName); err != nil {
		return nil, nil, err
	}
	p.t.Cleanup(func() {
		adb, oerr := sql.Open("mysql", adminCfg.FormatDSN())
		if oerr == nil {
			_, _ = adb.Exec("DROP DATABASE IF EXISTS " + dbName)
			_ = adb.Close()
		}
	})
	tenantCfg := *cfg
	tenantCfg.DBName = dbName
	initServerTenantSchema(p.t, tenantCfg.FormatDSN())

	p.mu.Lock()
	p.cloudClustersByID[clusterID] = tenant.CloudClusterInfo{
		ClusterID:      clusterID,
		OrganizationID: "org-mcp-test",
		Labels: map[string]string{
			"drive9.ai/managed":    "true",
			mcpDrive9TenantIDLabel: tenantID,
		},
	}
	p.dbNameByClusterID[clusterID] = dbName
	p.mu.Unlock()

	// Simulate response lost/timed out AFTER upstream created the cluster!
	if p.dropCreateResp.Load() {
		return nil, nil, fmt.Errorf("upstream CreateCluster response timed out after cloud creation")
	}

	return &tenant.ClusterInfo{
			TenantID:       tenantID,
			ClusterID:      clusterID,
			OrganizationID: "org-mcp-test",
			Host:           p.host,
			Port:           p.port,
			Username:       p.user,
			Password:       p.pass,
			DBName:         dbName,
			Provider:       tenant.ProviderTiDBCloudNative,
		}, &tenant.QuotaCloudConfig{
			Labels: map[string]string{
				"drive9.ai/managed":    "true",
				mcpDrive9TenantIDLabel: tenantID,
			},
		}, nil
}

func (p *nativeUnknownOutcomeProvisioner) WaitForClusterMetadataWithCredentials(
	_ context.Context,
	cluster *tenant.ClusterInfo,
	_ tenant.CredentialProvisionRequest,
) (*tenant.ClusterInfo, error) {
	cp := *cluster
	return &cp, nil
}

func (p *nativeUnknownOutcomeProvisioner) ListManagedClusters(
	_ context.Context,
	_ tenant.CredentialProvisionRequest,
	_ tenant.ManagedClusterListOptions,
) (*tenant.ManagedClusterListResult, error) {
	p.listCalls.Add(1)
	if p.failList.Load() {
		return nil, fmt.Errorf("simulated upstream ListManagedClusters outage")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]tenant.CloudClusterInfo, 0, len(p.cloudClustersByID))
	for _, c := range p.cloudClustersByID {
		out = append(out, c)
	}
	return &tenant.ManagedClusterListResult{Clusters: out}, nil
}

func (p *nativeUnknownOutcomeProvisioner) DeprovisionWithCredentials(
	_ context.Context,
	cluster *tenant.ClusterInfo,
	_ tenant.CredentialProvisionRequest,
) error {
	p.deprovisionCalls.Add(1)
	if p.failDeprovision.Load() {
		return fmt.Errorf("simulated upstream DeprovisionWithCredentials failure")
	}
	p.mu.Lock()
	delete(p.cloudClustersByID, strings.TrimSpace(cluster.ClusterID))
	p.mu.Unlock()
	return nil
}

func TestMCPOIDCUnknownCreateOutcomeRetainsBindingUntilUpstreamReconciled(t *testing.T) {
	if testDSN == "" {
		t.Skip("no test database available")
	}
	// TiDB Cloud Native requires non-TLS skip-verify on loopback test TiDB.
	t.Setenv("DRIVE9_DB_TLS_SKIP_VERIFY", "true")

	initServerTenantSchema(t, testDSN)
	metaStore, err := meta.Open(testDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = metaStore.Close() })
	testtidb.ResetMetaDB(t, metaStore.DB())

	parsed, err := mysql.ParseDSN(testDSN)
	if err != nil {
		t.Fatal(err)
	}
	host, port := "127.0.0.1", 4000
	if h, pStr, splitErr := net.SplitHostPort(parsed.Addr); splitErr == nil {
		if h != "" {
			host = h
		}
		if pStr != "" {
			_, _ = fmt.Sscanf(pStr, "%d", &port)
		}
	}

	master := make([]byte, 32)
	_, _ = rand.Read(master)
	enc, err := encrypt.NewLocalAESEncryptor(master)
	if err != nil {
		t.Fatal(err)
	}
	s3Dir := mustTempDir(t)
	var handlerHolder atomic.Value
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h, _ := handlerHolder.Load().(http.Handler); h != nil {
			h.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(ts.Close)

	pool := tenant.NewPool(tenant.PoolConfig{
		S3Dir:               s3Dir,
		PublicURL:           ts.URL,
		SkipTiDBSchemaCheck: true,
	}, enc)
	pool.SetMetaStore(metaStore)
	t.Cleanup(pool.Close)

	tokenSecret := make([]byte, 32)
	_, _ = rand.Read(tokenSecret)
	runBytes := make([]byte, 6)
	_, _ = rand.Read(runBytes)

	oidcFake := &fakeMCPOIDC{}
	prov := &nativeUnknownOutcomeProvisioner{
		t:                 t,
		baseDSN:           testDSN,
		host:              host,
		port:              port,
		user:              parsed.User,
		pass:              parsed.Passwd,
		runID:             hex.EncodeToString(runBytes),
		cloudClustersByID: make(map[string]tenant.CloudClusterInfo),
		dbNameByClusterID: make(map[string]string),
	}
	srv := NewWithConfig(Config{
		Meta:                  metaStore,
		Pool:                  pool,
		Provisioner:           prov,
		DefaultTenantProvider: tenant.ProviderTiDBCloudNative,
		TokenSecret:           tokenSecret,
		PublicURL:             ts.URL,
		S3Dir:                 s3Dir,
		InlineThreshold:       4096,
		MCPOAuth: MCPOAuthConfig{
			Enabled:                        true,
			Issuer:                         ts.URL,
			AllowInsecureHTTP:              true,
			TenantMode:                     MCPOAuthTenantModeManagedPool,
			LoginMode:                      MCPOAuthLoginModeTIDBOIDC,
			AllowDynamicClientRegistration: true,
			OIDC:                           oidcFake,
		},
		MCPExecutor: func(w http.ResponseWriter, r *http.Request, req MCPInprocRequest) {
			mcp.ServeRoundTripperHTTP(w, r, mcp.RoundTripperHTTPConfig{
				BaseURL:      req.BaseURL,
				RoundTripper: req.RoundTripper,
				RootPrefix:   req.RootPrefix,
				ReadOnly:     req.ReadOnly,
			})
		},
	})
	t.Cleanup(srv.Close)
	handlerHolder.Store(http.Handler(srv))

	env := &mcpOAuthTestEnv{
		ts:          ts,
		srv:         srv,
		meta:        metaStore,
		oidc:        oidcFake,
		tokenSecret: tokenSecret,
	}

	cb := "https://chatgpt.com/connector_platform_oauth_redirect"
	clientID, _ := registerTestOAuthClient(t, ts.URL, "Native-Reconcile", cb, "none")
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)
	ctx := context.Background()

	// === Scenario 1: CreateCluster creates upstream cluster, then drops HTTP response (ClusterID=="" locally) ===
	user1 := MCPOIDCPrincipal{Issuer: "https://idp.example.test", Subject: "lost-create-response-user"}
	subKey1 := base64.RawURLEncoding.EncodeToString([]byte(user1.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(user1.Subject))

	prov.dropCreateResp.Store(true)
	st1, _, body1 := attemptOIDCManagedAuthorizePostForTest(t, env, clientID, cb, challenge, user1)
	if st1 != http.StatusBadGateway {
		t.Fatalf("attempt 1 lost-response status = %d, want 502 (%s)", st1, body1)
	}
	if prov.createCalls.Load() != 1 {
		t.Fatalf("createCalls = %d, want 1", prov.createCalls.Load())
	}
	// Binding MUST remain intact even though local ClusterID is empty!
	b1, err := metaStore.GetExternalBinding(ctx, mcpOIDCExternalProvider, subKey1)
	if err != nil {
		t.Fatalf("external_binding must be retained on unknown create outcome: %v", err)
	}
	t1, err := metaStore.GetTenant(ctx, b1.TenantID)
	if err != nil || t1.Status != meta.TenantFailed || strings.TrimSpace(t1.ClusterID) != "" {
		t.Fatalf("tenant after lost response = %+v (err=%v), want status=failed with empty ClusterID", t1, err)
	}

	// Attempt 2: Upstream ListManagedClusters also fails -> MUST return 503, keep binding, and NOT issue a 2nd create!
	prov.dropCreateResp.Store(false)
	prov.failList.Store(true)
	st2, _, body2 := attemptOIDCManagedAuthorizePostForTest(t, env, clientID, cb, challenge, user1)
	if st2 != http.StatusServiceUnavailable {
		t.Fatalf("attempt 2 list-outage status = %d, want 503 (%s)", st2, body2)
	}
	if prov.createCalls.Load() != 1 {
		t.Fatalf("must NOT issue second CreateCluster while upstream outcome is unknown: createCalls=%d", prov.createCalls.Load())
	}
	if bCheck, gErr := metaStore.GetExternalBinding(ctx, mcpOIDCExternalProvider, subKey1); gErr != nil || bCheck.TenantID != b1.TenantID {
		t.Fatalf("binding must remain pinned to %s: got %+v err=%v", b1.TenantID, bCheck, gErr)
	}

	// Attempt 3: ListManagedClusters succeeds (discovers orphaned cloud cluster), Deprovision fails ->
	// ClusterID is recorded onto t1, returns 503, createCalls STILL == 1, binding STILL pinned!
	prov.failList.Store(false)
	prov.failDeprovision.Store(true)
	st3, _, body3 := attemptOIDCManagedAuthorizePostForTest(t, env, clientID, cb, challenge, user1)
	if st3 != http.StatusServiceUnavailable {
		t.Fatalf("attempt 3 deprovision-failure status = %d, want 503 (%s)", st3, body3)
	}
	if prov.createCalls.Load() != 1 {
		t.Fatalf("must NOT issue second CreateCluster before orphan is deleted: createCalls=%d", prov.createCalls.Load())
	}
	t1Recorded, err := metaStore.GetTenant(ctx, b1.TenantID)
	if err != nil || strings.TrimSpace(t1Recorded.ClusterID) == "" {
		t.Fatalf("expected discovered ClusterID to be persisted on %s, got %+v err=%v", b1.TenantID, t1Recorded, err)
	}

	// Attempt 4: Deprovision succeeds -> orphan deleted, single clean replacement cluster created!
	prov.failDeprovision.Store(false)
	tokRecovered := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, user1)
	if prov.createCalls.Load() != 2 {
		t.Fatalf("createCalls after verified cleanup = %d, want 2", prov.createCalls.Load())
	}
	prov.mu.Lock()
	liveCloudCount := len(prov.cloudClustersByID)
	prov.mu.Unlock()
	if liveCloudCount != 1 {
		t.Fatalf("live cloud clusters = %d, want exact 1 (no orphan leaked)", liveCloudCount)
	}
	claims1, err := token.ParseAndVerifyToken(tokenSecret, tokRecovered)
	if err != nil || claims1.TenantID == "" || claims1.TenantID == b1.TenantID {
		t.Fatalf("expected replacement active tenant, got %+v err=%v", claims1, err)
	}

	// === Scenario 2: Crash after cloud creation BEFORE PersistTiDBCloudTenantClusterReference (stale pending, ClusterID=="") ===
	user2 := MCPOIDCPrincipal{Issuer: "https://idp.example.test", Subject: "crash-before-persist-ref-user"}
	subKey2 := base64.RawURLEncoding.EncodeToString([]byte(user2.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(user2.Subject))
	stalePendingID := token.NewID()
	staleAt := time.Now().UTC().Add(-2 * time.Hour)
	if err := metaStore.InsertTenant(ctx, &meta.Tenant{
		ID:               stalePendingID,
		Status:           meta.TenantPending,
		DBPasswordCipher: []byte{},
		Provider:         tenant.ProviderTiDBCloudNative,
		SchemaVersion:    1,
		CreatedAt:        staleAt,
		UpdatedAt:        staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	_, _ = metaStore.DB().Exec(`UPDATE tenants SET created_at = ?, updated_at = ? WHERE id = ?`, staleAt, staleAt, stalePendingID)
	if err := metaStore.InsertExternalBinding(ctx, &meta.ExternalBinding{
		Provider:   mcpOIDCExternalProvider,
		SubjectKey: subKey2,
		TenantID:   stalePendingID,
		CreatedAt:  staleAt,
		UpdatedAt:  staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	// Seed an unrecorded cloud cluster carrying label drive9.ai/tenant_id = stalePendingID.
	prov.mu.Lock()
	prov.cloudClustersByID["unrecorded-pending-cluster"] = tenant.CloudClusterInfo{
		ClusterID:      "unrecorded-pending-cluster",
		OrganizationID: "org-mcp-test",
		Labels: map[string]string{
			"drive9.ai/managed":    "true",
			mcpDrive9TenantIDLabel: stalePendingID,
		},
	}
	prov.mu.Unlock()

	deprovBefore2 := prov.deprovisionCalls.Load()
	tokUser2 := completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, user2)
	if prov.deprovisionCalls.Load() != deprovBefore2+1 {
		t.Fatalf("expected unrecorded stale-pending cloud cluster to be discovered and deprovisioned: %d -> %d",
			deprovBefore2, prov.deprovisionCalls.Load())
	}
	prov.mu.Lock()
	_, stillExists := prov.cloudClustersByID["unrecorded-pending-cluster"]
	prov.mu.Unlock()
	if stillExists {
		t.Fatal("unrecorded stale-pending cloud cluster was not deleted")
	}
	if stMCP, _, _ := callHostedMCP(t, ts.URL+"/mcp", tokUser2, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil); stMCP != http.StatusOK {
		t.Fatalf("recovered user2 POST /mcp status = %d, want 200", stMCP)
	}

	// === Scenario 3: TenantDeleted free-plan reservation with empty ClusterID still reconciles upstream ===
	user3 := MCPOIDCPrincipal{Issuer: "https://idp.example.test", Subject: "deleted-free-reservation-user"}
	subKey3 := base64.RawURLEncoding.EncodeToString([]byte(user3.Issuer)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(user3.Subject))
	deletedFreeID := token.NewID()
	if err := metaStore.InsertTenant(ctx, &meta.Tenant{
		ID:               deletedFreeID,
		Status:           meta.TenantDeleted,
		DBPasswordCipher: []byte{},
		Provider:         tenant.ProviderTiDBCloudNative,
		SchemaVersion:    1,
		CreatedAt:        staleAt,
		UpdatedAt:        staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	if err := metaStore.InsertExternalBinding(ctx, &meta.ExternalBinding{
		Provider:   mcpOIDCExternalProvider,
		SubjectKey: subKey3,
		TenantID:   deletedFreeID,
		CreatedAt:  staleAt,
		UpdatedAt:  staleAt,
	}); err != nil {
		t.Fatal(err)
	}
	prov.mu.Lock()
	prov.cloudClustersByID["unrecorded-deleted-free-cluster"] = tenant.CloudClusterInfo{
		ClusterID:      "unrecorded-deleted-free-cluster",
		OrganizationID: "org-mcp-test",
		Labels: map[string]string{
			"drive9.ai/managed":    "true",
			mcpDrive9TenantIDLabel: deletedFreeID,
		},
	}
	prov.mu.Unlock()
	// First retry fails deprovision after recording ClusterID -> binding MUST remain retained!
	prov.failDeprovision.Store(true)
	stFreeFail, _, bodyFreeFail := attemptOIDCManagedAuthorizePostForTest(t, env, clientID, cb, challenge, user3)
	if stFreeFail != http.StatusServiceUnavailable {
		t.Fatalf("TenantDeleted failed-deprovision status = %d, want 503 (%s)", stFreeFail, bodyFreeFail)
	}
	if b3, gErr := metaStore.GetExternalBinding(ctx, mcpOIDCExternalProvider, subKey3); gErr != nil || b3.TenantID != deletedFreeID {
		t.Fatalf("TenantDeleted binding must remain retained after failed deprovision: %+v err=%v", b3, gErr)
	}
	// Second retry (now with recorded ClusterID on TenantDeleted) still deprovisions before releasing binding!
	prov.failDeprovision.Store(false)
	_ = completeOIDCManagedAuthorizeForTest(t, env, clientID, cb, challenge, user3)
	prov.mu.Lock()
	_, freeLeak := prov.cloudClustersByID["unrecorded-deleted-free-cluster"]
	prov.mu.Unlock()
	if freeLeak {
		t.Fatal("expected unrecorded cluster on TenantDeleted native reservation to be deprovisioned")
	}

	// Verify mcpLocalTenantDBName matches local.Provisioner's drive9_ prefix.
	if got := mcpLocalTenantDBName("1234-abcd"); got != "drive9_1234abcd" {
		t.Fatalf("mcpLocalTenantDBName = %q, want drive9_1234abcd", got)
	}
}

func TestMCPOAuthNonMCPRESTRoutesRejectedAndTokenRevokeCascadesGrantFamily(t *testing.T) {
	env := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.AuthCodeTTL = 1 * time.Second
	})
	tenantID, ownerKey := provisionOwnerTenantForMCPTest(t, env)

	cb := "https://claude.ai/api/mcp/auth_callback"
	clientID, _ := registerTestOAuthClient(t, env.ts.URL, "Boundary-Check", cb, "none")
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)

	// 1. Production HTTP path rejects expired code after AuthCodeTTL=1s elapses.
	stExpAuth, expCode := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, ownerKey, "/", "rw")
	if stExpAuth != http.StatusSeeOther {
		t.Fatalf("authorize status = %d", stExpAuth)
	}
	time.Sleep(1150 * time.Millisecond)
	expResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {expCode},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = expResp.Body.Close()
	if expResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expired code HTTP status = %d, want 400", expResp.StatusCode)
	}

	// 2. Mint valid OAuth token and verify MCP works while all external non-MCP REST routes reject it with 401!
	st, code1 := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, ownerKey, "/", "rw")
	if st != http.StatusSeeOther {
		t.Fatalf("authorize code1 status = %d", st)
	}
	ex1, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code1},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ex1.StatusCode != http.StatusOK {
		t.Fatalf("exchange code1 status = %d, want 200", ex1.StatusCode)
	}
	var oauth1 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(ex1.Body).Decode(&oauth1); err != nil {
		_ = ex1.Body.Close()
		t.Fatalf("decode oauth1: %v", err)
	}
	_ = ex1.Body.Close()
	if oauth1.AccessToken == "" || oauth1.RefreshToken == "" {
		t.Fatalf("expected non-empty access and refresh tokens, got %+v", oauth1)
	}

	writeMCP := `{"jsonrpc":"2.0","id":"w1","method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/mcp-only.txt","content":"via-mcp"}}}`
	if stMCP, _, raw := callHostedMCP(t, env.ts.URL+"/mcp", oauth1.AccessToken, writeMCP, nil); stMCP != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("POST /mcp write failed (%d): %s", stMCP, raw)
	}

	// External REST routes MUST reject OAuth MCP access_token with 401!
	for _, rc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/v1/fs/mcp-only.txt", ""},
		{http.MethodPut, "/v1/fs/rest-bypass.txt", "nope"},
		{http.MethodGet, "/v1/status", ""},
		{http.MethodGet, "/v1/quota?tenant_id=" + tenantID, ""},
		{http.MethodGet, "/v1/tokens", ""},
		{http.MethodDelete, "/v1/tenant", ""},
	} {
		req, _ := http.NewRequest(rc.method, env.ts.URL+rc.path, strings.NewReader(rc.body))
		req.Header.Set("Authorization", "Bearer "+oauth1.AccessToken)
		resp, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			t.Fatal(doErr)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s %s with mcp_oauth token status = %d, want 401", rc.method, rc.path, resp.StatusCode)
		}
	}

	// Ordinary fs_scoped API key continues to work on /v1/fs/mcp-only.txt!
	scReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/tokens", bytes.NewReader([]byte(`{"subject":"rest-reader","ttl_seconds":600,"scopes":[{"prefix":"/","ops":["read","list"]}]}`)))
	scReq.Header.Set("Authorization", "Bearer "+ownerKey)
	scReq.Header.Set("Content-Type", "application/json")
	scResp, _ := http.DefaultClient.Do(scReq)
	var scOut scopedTokenResponse
	_ = json.NewDecoder(scResp.Body).Decode(&scOut)
	_ = scResp.Body.Close()

	restGetReq, _ := http.NewRequest(http.MethodGet, env.ts.URL+"/v1/fs/mcp-only.txt", nil)
	restGetReq.Header.Set("Authorization", "Bearer "+scOut.Token)
	restGetResp, err := http.DefaultClient.Do(restGetReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = restGetResp.Body.Close()
	if restGetResp.StatusCode != http.StatusOK {
		t.Fatalf("ordinary fs_scoped key GET /v1/fs/mcp-only.txt status = %d, want 200", restGetResp.StatusCode)
	}

	// 3. Owner revoking OAuth access_token via POST /v1/tokens/revoke ALSO revokes its grant family & refresh_token!
	revBody, _ := json.Marshal(map[string]string{"api_key": oauth1.AccessToken})
	revReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/tokens/revoke", bytes.NewReader(revBody))
	revReq.Header.Set("Authorization", "Bearer "+ownerKey)
	revReq.Header.Set("Content-Type", "application/json")
	revResp, err := http.DefaultClient.Do(revReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = revResp.Body.Close()
	if revResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/tokens/revoke on OAuth access_token status = %d, want 200", revResp.StatusCode)
	}
	refAfterByKey, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientID},
		"refresh_token": {oauth1.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	refAfterByKeyBody, _ := io.ReadAll(refAfterByKey.Body)
	_ = refAfterByKey.Body.Close()
	if refAfterByKey.StatusCode != http.StatusBadRequest || !strings.Contains(string(refAfterByKeyBody), "invalid_grant") {
		t.Fatalf("refresh_token after POST /v1/tokens/revoke on access_token = %d (%s), want 400 invalid_grant", refAfterByKey.StatusCode, refAfterByKeyBody)
	}

	// 4. Owner revoking OAuth access_token via DELETE /v1/tokens/{id} ALSO revokes its grant family & refresh_token!
	_, code2 := authorizeTestOAuthWithAPIKey(t, env.ts.URL, clientID, cb, "files", env.ts.URL+"/mcp", challenge, ownerKey, "/", "rw")
	ex2, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code2},
		"redirect_uri":  {cb},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ex2.StatusCode != http.StatusOK {
		t.Fatalf("exchange code2 status = %d, want 200", ex2.StatusCode)
	}
	var oauth2 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(ex2.Body).Decode(&oauth2); err != nil {
		_ = ex2.Body.Close()
		t.Fatalf("decode oauth2: %v", err)
	}
	_ = ex2.Body.Close()
	if oauth2.AccessToken == "" || oauth2.RefreshToken == "" {
		t.Fatalf("expected non-empty access and refresh tokens for oauth2, got %+v", oauth2)
	}

	resolved2, err := env.meta.ResolveByAPIKeyHash(context.Background(), token.HashToken(oauth2.AccessToken))
	if err != nil {
		t.Fatal(err)
	}
	delReq, _ := http.NewRequest(http.MethodDelete, env.ts.URL+"/v1/tokens/"+resolved2.APIKey.ID, nil)
	delReq.Header.Set("Authorization", "Bearer "+ownerKey)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /v1/tokens/%s status = %d, want 200", resolved2.APIKey.ID, delResp.StatusCode)
	}
	refAfterDelID, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientID},
		"refresh_token": {oauth2.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	refAfterDelIDBody, _ := io.ReadAll(refAfterDelID.Body)
	_ = refAfterDelID.Body.Close()
	if refAfterDelID.StatusCode != http.StatusBadRequest || !strings.Contains(string(refAfterDelIDBody), "invalid_grant") {
		t.Fatalf("refresh_token after DELETE /v1/tokens/{id} on access_token = %d (%s), want 400 invalid_grant", refAfterDelID.StatusCode, refAfterDelIDBody)
	}

	// 5. Server with Meta and Pool ready, missing ONLY TokenSecret, returns 401 and does NOT advertise a broken 404 resource_metadata URL on /mcp!
	noSecretSrv := NewWithConfig(Config{
		Meta:      env.meta,
		Pool:      env.srv.pool,
		PublicURL: "https://mcp.drive9.example",
		MCPOAuth: MCPOAuthConfig{
			Enabled: true,
			Issuer:  "https://mcp.drive9.example",
		},
	})
	defer noSecretSrv.Close()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "https://mcp.drive9.example/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	noSecretSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /mcp without TokenSecret status = %d, want 401", rec.Code)
	}
	if strings.Contains(rec.Header().Get("WWW-Authenticate"), "resource_metadata") {
		t.Fatalf("WWW-Authenticate must not advertise 404 resource_metadata without TokenSecret: %q", rec.Header().Get("WWW-Authenticate"))
	}
}
