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
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/mem9-ai/drive9/internal/testtidb"
	"github.com/mem9-ai/drive9/pkg/encrypt"
	"github.com/mem9-ai/drive9/pkg/mcp"
	"github.com/mem9-ai/drive9/pkg/meta"
	"github.com/mem9-ai/drive9/pkg/tenant"
)

type fakeMCPOIDC struct {
	mu      sync.Mutex
	current MCPOIDCPrincipal
}

func (f *fakeMCPOIDC) setPrincipal(p MCPOIDCPrincipal) {
	f.mu.Lock()
	f.current = p
	f.mu.Unlock()
}

func (f *fakeMCPOIDC) AuthorizationURL(state, nonce string) string {
	return "https://idp.example.test/authorize?state=" + url.QueryEscape(state) + "&nonce=" + url.QueryEscape(nonce)
}

func (f *fakeMCPOIDC) ExchangeAndVerify(_ context.Context, code, expectedNonce string) (*MCPOIDCPrincipal, error) {
	if code == "" || expectedNonce == "" {
		return nil, fmt.Errorf("missing code or nonce")
	}
	f.mu.Lock()
	p := f.current
	f.mu.Unlock()
	return &p, nil
}

// isolatedTenantProvisioner creates a separate SQL database per provisioned
// tenant on testDSN so multi-user isolation tests exercise true DB + S3 separation.
type isolatedTenantProvisioner struct {
	t                *testing.T
	baseDSN          string
	host             string
	port             int
	user             string
	pass             string
	runID            string
	seq              atomic.Int32
	failDeprovision  atomic.Bool
	deprovisionCalls atomic.Int32
}

func (p *isolatedTenantProvisioner) ProviderType() string { return tenant.ProviderLocal }

func (p *isolatedTenantProvisioner) Provision(ctx context.Context, _ string) (*tenant.ClusterInfo, error) {
	n := p.seq.Add(1)
	dbName := fmt.Sprintf("mcp_iso_%s_%d", p.runID, n)

	cfg, err := mysql.ParseDSN(p.baseDSN)
	if err != nil {
		return nil, err
	}
	adminCfg := *cfg
	adminCfg.DBName = ""
	adminDB, err := sql.Open("mysql", adminCfg.FormatDSN())
	if err != nil {
		return nil, err
	}
	defer func() { _ = adminDB.Close() }()
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE "+dbName); err != nil {
		return nil, err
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

	return &tenant.ClusterInfo{
		ClusterID: fmt.Sprintf("cluster-%d", n),
		Host:      p.host,
		Port:      p.port,
		Username:  p.user,
		Password:  p.pass,
		DBName:    dbName,
	}, nil
}

func (p *isolatedTenantProvisioner) Deprovision(context.Context, *tenant.ClusterInfo) error {
	p.deprovisionCalls.Add(1)
	if p.failDeprovision.Load() {
		return fmt.Errorf("simulated cloud cluster deprovision failure")
	}
	return nil
}

func (p *isolatedTenantProvisioner) InitSchema(context.Context, string) error {
	return nil
}

type mcpOAuthTestEnv struct {
	ts          *httptest.Server
	srv         *Server
	meta        *meta.Store
	prov        *isolatedTenantProvisioner
	oidc        *fakeMCPOIDC
	tokenSecret []byte
}

func newMCPOAuthTestEnv(t *testing.T, modifyCfg func(*MCPOAuthConfig)) *mcpOAuthTestEnv {
	t.Helper()
	if testDSN == "" {
		t.Skip("no test database available")
	}
	initServerTenantSchema(t, testDSN)
	metaStore, err := meta.Open(testDSN)
	if err != nil {
		t.Fatalf("meta.Open: %v", err)
	}
	t.Cleanup(func() { _ = metaStore.Close() })
	testtidb.ResetMetaDB(t, metaStore.DB())

	parsed, err := mysql.ParseDSN(testDSN)
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	host, port := "127.0.0.1", 4000
	if parsed.Addr != "" {
		if h, pStr, splitErr := net.SplitHostPort(parsed.Addr); splitErr == nil {
			if h != "" {
				host = h
			}
			if pStr != "" {
				_, _ = fmt.Sscanf(pStr, "%d", &port)
			}
		} else {
			host = parsed.Addr
		}
	}

	master := make([]byte, 32)
	if _, err := rand.Read(master); err != nil {
		t.Fatal(err)
	}
	enc, err := encrypt.NewLocalAESEncryptor(master)
	if err != nil {
		t.Fatal(err)
	}
	s3Dir := mustTempDir(t)

	// Start listener first so we know exact loopback URL for PublicURL & OAuth Issuer.
	var handlerHolder atomic.Value
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, _ := handlerHolder.Load().(http.Handler)
		if h == nil {
			http.Error(w, "initializing", http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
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
	if _, err := rand.Read(tokenSecret); err != nil {
		t.Fatal(err)
	}
	runBytes := make([]byte, 6)
	if _, err := rand.Read(runBytes); err != nil {
		t.Fatal(err)
	}
	oidcFake := &fakeMCPOIDC{}
	prov := &isolatedTenantProvisioner{
		t:       t,
		baseDSN: testDSN,
		host:    host,
		port:    port,
		user:    parsed.User,
		pass:    parsed.Passwd,
		runID:   hex.EncodeToString(runBytes),
	}

	oauthCfg := MCPOAuthConfig{
		Enabled:                        true,
		Issuer:                         ts.URL,
		AllowInsecureHTTP:              true,
		TenantMode:                     MCPOAuthTenantModeHybrid,
		LoginMode:                      MCPOAuthLoginModeOIDCAndKey,
		AllowDynamicClientRegistration: true,
		AllowedOrigins:                 []string{"https://chatgpt.com", "https://claude.ai"},
		OIDC:                           oidcFake,
	}
	if modifyCfg != nil {
		modifyCfg(&oauthCfg)
	}

	srv := NewWithConfig(Config{
		Meta:                  metaStore,
		Pool:                  pool,
		Provisioner:           prov,
		DefaultTenantProvider: tenant.ProviderLocal,
		TokenSecret:           tokenSecret,
		PublicURL:             ts.URL,
		S3Dir:                 s3Dir,
		InlineThreshold:       4096,
		MCPOAuth:              oauthCfg,
		MCPExecutor: func(w http.ResponseWriter, r *http.Request, req MCPInprocRequest) {
			mcp.ServeRoundTripperHTTP(w, r, mcp.RoundTripperHTTPConfig{
				BaseURL:        req.BaseURL,
				RoundTripper:   req.RoundTripper,
				RootPrefix:     req.RootPrefix,
				ReadOnly:       req.ReadOnly,
				ServerVersion:  req.ServerVersion,
				AllowedOrigins: req.AllowedOrigins,
			})
		},
	})
	t.Cleanup(srv.Close)
	handlerHolder.Store(http.Handler(srv))

	return &mcpOAuthTestEnv{
		ts:          ts,
		srv:         srv,
		meta:        metaStore,
		prov:        prov,
		oidc:        oidcFake,
		tokenSecret: tokenSecret,
	}
}

func provisionOwnerTenantForMCPTest(t *testing.T, env *mcpOAuthTestEnv) (tenantID, ownerKey string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/provision", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/provision: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		t.Fatalf("provision status = %d: %s", resp.StatusCode, raw)
	}
	var out struct {
		TenantID string `json:"tenant_id"`
		APIKey   string `json:"api_key"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode provision: %v (%s)", err, raw)
	}
	if _, ok := env.srv.waitTenantReady(context.Background(), out.TenantID, 8e9); !ok {
		t.Fatalf("tenant %s did not reach active status", out.TenantID)
	}
	return out.TenantID, out.APIKey
}

func callHostedMCP(t *testing.T, endpoint, bearerToken, body string, extraHeaders map[string]string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcp.MCPProtocolVersionHeader, "2025-06-18")
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, raw
}

func TestInProcessHostedMCPDataPlaneScopesLargeFilesAndQuotas(t *testing.T) {
	env := newMCPOAuthTestEnv(t, nil)
	tenantID, ownerKey := provisionOwnerTenantForMCPTest(t, env)

	// 1. Unauthenticated /mcp returns 401 + RFC 9728 WWW-Authenticate resource_metadata.
	code, hdr, _ := callHostedMCP(t, env.ts.URL+"/mcp", "", `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("unauthed status = %d, want 401", code)
	}
	wantWWW := fmt.Sprintf(`Bearer resource_metadata=%q`, env.ts.URL+"/.well-known/oauth-protected-resource/mcp")
	if got := hdr.Get("WWW-Authenticate"); got != wantWWW {
		t.Fatalf("WWW-Authenticate = %q, want %q", got, wantWWW)
	}

	// 2. Delegated vault token syntax (vt_...) is rejected with 401 on /mcp.
	code, _, _ = callHostedMCP(t, env.ts.URL+"/mcp", "vt_forged_capability_token", `{"jsonrpc":"2.0","id":1,"method":"ping"}`, nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("vault token status = %d, want 401", code)
	}

	// 3. Disallowed browser Origin is rejected with 403 before auth.
	code, _, _ = callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":1,"method":"ping"}`, map[string]string{
		"Origin": "https://evil.attacker.example",
	})
	if code != http.StatusForbidden {
		t.Fatalf("evil origin status = %d, want 403", code)
	}

	// 4. In-process large S3-backed file (> 4096 InlineThreshold) write, description clear, append, and readback.
	largeContent := strings.Repeat("S3-inproc-line-0123456789abcdef\n", 1024) // 32 KiB > 4 KiB inline threshold
	writePayload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "w-large",
		"method":  "tools/call",
		"params": map[string]any{
			"name": "drive9_write",
			"arguments": map[string]any{
				"path":        "/workspace/large.txt",
				"content":     largeContent,
				"description": "initial large file desc",
				"tags":        map[string]string{"env": "prod"},
			},
		},
	})
	code, _, raw := callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, string(writePayload), map[string]string{
		"Origin": "https://chatgpt.com",
	})
	if code != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("large write failed (%d): %s", code, raw)
	}

	// Overwrite with empty description ("") to verify conditional SetMetadata clear works in-process.
	clearPayload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "w-clear",
		"method":  "tools/call",
		"params": map[string]any{
			"name": "drive9_write",
			"arguments": map[string]any{
				"path":        "/workspace/large.txt",
				"content":     largeContent,
				"description": "",
			},
		},
	})
	code, _, raw = callHostedMCP(t, env.ts.URL+"/v1/mcp", ownerKey, string(clearPayload), nil)
	if code != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("clear description write failed (%d): %s", code, raw)
	}

	// Append + Readback + Stat check.
	code, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":"app-1","method":"tools/call","params":{"name":"drive9_append","arguments":{"path":"/workspace/large.txt","content":"TAIL-MARKER"}}}`, nil)
	if code != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("append failed (%d): %s", code, raw)
	}

	code, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":"rd-1","method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/workspace/large.txt","max_bytes":65536}}}`, nil)
	if code != http.StatusOK || !strings.Contains(string(raw), "TAIL-MARKER") {
		t.Fatalf("readback missing TAIL-MARKER (%d): %s", code, raw)
	}

	code, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":"st-1","method":"tools/call","params":{"name":"drive9_stat","arguments":{"path":"/workspace/large.txt"}}}`, nil)
	if code != http.StatusOK || strings.Contains(string(raw), "initial large file desc") {
		t.Fatalf("stat still contains cleared description (%d): %s", code, raw)
	}

	// 5. Issue a read-only fs_scoped token for /workspace and verify tools/list hides mutations and enforces /workspace boundary.
	tokBody := `{"subject":"ro-mcp","ttl_seconds":3600,"scopes":[{"prefix":"/workspace","ops":["read","list","search"]}]}`
	tReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/tokens", strings.NewReader(tokBody))
	tReq.Header.Set("Authorization", "Bearer "+ownerKey)
	tReq.Header.Set("Content-Type", "application/json")
	tResp, err := http.DefaultClient.Do(tReq)
	if err != nil {
		t.Fatal(err)
	}
	tRaw, _ := io.ReadAll(tResp.Body)
	_ = tResp.Body.Close()
	if tResp.StatusCode != http.StatusCreated {
		t.Fatalf("issue scoped token status = %d: %s", tResp.StatusCode, tRaw)
	}
	var issued scopedTokenResponse
	_ = json.Unmarshal(tRaw, &issued)

	code, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", issued.Token, `{"jsonrpc":"2.0","id":"tl","method":"tools/list"}`, nil)
	if code != http.StatusOK {
		t.Fatalf("tools/list status = %d: %s", code, raw)
	}
	if strings.Contains(string(raw), "drive9_write") || strings.Contains(string(raw), "drive9_rm") {
		t.Fatalf("read-only scoped token exposed write/rm tools: %s", raw)
	}

	// Reading outside /workspace fails closed.
	code, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":"sec","method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/secret/top.txt","content":"secret-body"}}}`, nil)
	if code != http.StatusOK {
		t.Fatalf("owner write /secret/top.txt failed: %s", raw)
	}
	code, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", issued.Token, `{"jsonrpc":"2.0","id":"deny","method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/secret/top.txt"}}}`, nil)
	if code != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) || strings.Contains(string(raw), "secret-body") {
		t.Fatalf("scoped token leaked /secret/top.txt: %s", raw)
	}

	// 6. Quota enforcement via meta quota config: tighten max_storage_bytes to 1024 bytes and verify write is rejected cleanly.
	if _, err := env.meta.DB().Exec(`INSERT INTO tenant_quota_config (tenant_id, max_storage_bytes, max_file_size_bytes, max_file_count, quota_limits_overridden)
		VALUES (?, 1024, 512, 100, 1)
		ON DUPLICATE KEY UPDATE max_storage_bytes = 1024, max_file_size_bytes = 512`, tenantID); err != nil {
		t.Fatalf("set quota config: %v", err)
	}
	env.srv.pool.Invalidate(tenantID)
	bigPayload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "q1",
		"method":  "tools/call",
		"params": map[string]any{
			"name": "drive9_write",
			"arguments": map[string]any{
				"path":    "/workspace/too-big.txt",
				"content": strings.Repeat("Q", 2048),
			},
		},
	})
	code, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, string(bigPayload), nil)
	if code != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("expected quota rejection on 2 KiB file under 512 B file-size cap: %s", raw)
	}
}

var csrfInputRe = regexp.MustCompile(`name="csrf"\s+value="([^"]+)"`)

func TestMCPOAuth21LifecycleCodeReplayRefreshReuseAndRevoke(t *testing.T) {
	env := newMCPOAuthTestEnv(t, nil)
	_, ownerKey := provisionOwnerTenantForMCPTest(t, env)

	// 1. Verify RFC 9728 Protected Resource Metadata & RFC 8414 Authorization Server Metadata.
	prResp, err := http.Get(env.ts.URL + "/.well-known/oauth-protected-resource/mcp")
	if err != nil {
		t.Fatal(err)
	}
	prRaw, _ := io.ReadAll(prResp.Body)
	_ = prResp.Body.Close()
	if prResp.StatusCode != http.StatusOK || !strings.Contains(string(prRaw), env.ts.URL+"/mcp") {
		t.Fatalf("protected resource metadata (%d): %s", prResp.StatusCode, prRaw)
	}

	asResp, err := http.Get(env.ts.URL + "/.well-known/oauth-authorization-server")
	if err != nil {
		t.Fatal(err)
	}
	asRaw, _ := io.ReadAll(asResp.Body)
	_ = asResp.Body.Close()
	if asResp.StatusCode != http.StatusOK || !strings.Contains(string(asRaw), env.ts.URL+"/oauth/register") {
		t.Fatalf("auth server metadata (%d): %s", asResp.StatusCode, asRaw)
	}

	// 2. Dynamic Client Registration: reject non-HTTPS non-loopback redirect_uri & unsupported implicit grant; accept valid HTTPS redirect_uri.
	badReg, err := http.Post(env.ts.URL+"/oauth/register", "application/json", strings.NewReader(`{"client_name":"Bad","redirect_uris":["http://evil.example/cb"]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = badReg.Body.Close()
	if badReg.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad redirect_uri status = %d, want 400", badReg.StatusCode)
	}
	badGrantReg, err := http.Post(env.ts.URL+"/oauth/register", "application/json", strings.NewReader(`{"client_name":"Implicit","redirect_uris":["https://claude.ai/cb"],"grant_types":["implicit"]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = badGrantReg.Body.Close()
	if badGrantReg.StatusCode != http.StatusBadRequest {
		t.Fatalf("implicit grant_types status = %d, want 400", badGrantReg.StatusCode)
	}

	regClient := func(name, redirectURI, authMethod string) (string, string) {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{
			"client_name":                name,
			"redirect_uris":              []string{redirectURI},
			"token_endpoint_auth_method": authMethod,
		})
		r, err := http.Post(env.ts.URL+"/oauth/register", "application/json", bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if r.StatusCode != http.StatusCreated {
			t.Fatalf("register %s status = %d: %s", name, r.StatusCode, raw)
		}
		var out struct {
			ClientID     string `json:"client_id"`
			ClientSecret string `json:"client_secret"`
		}
		_ = json.Unmarshal(raw, &out)
		return out.ClientID, out.ClientSecret
	}

	cbA := "https://claude.ai/api/mcp/auth_callback"
	clientA, _ := regClient("Claude Connector", cbA, "none")
	cbB := "https://chatgpt.com/connector_platform_oauth_redirect"
	clientB, secretB := regClient("ChatGPT Confidential", cbB, "client_secret_basic")

	// 3. Open-redirect defense: unregistered redirect_uri on /oauth/authorize returns 400 directly, never 302.
	noRedirHTTP := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)

	openRedirResp, err := noRedirHTTP.Get(env.ts.URL + "/oauth/authorize?client_id=" + url.QueryEscape(clientA) +
		"&redirect_uri=" + url.QueryEscape("https://attacker.example/steal") +
		"&response_type=code&code_challenge_method=S256&code_challenge=" + challenge)
	if err != nil {
		t.Fatal(err)
	}
	_ = openRedirResp.Body.Close()
	if openRedirResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unregistered redirect_uri status = %d, want 400", openRedirResp.StatusCode)
	}

	authorizeWithAPIKey := func(clientID, redirectURI, apiKey, fsPrefix, accessMode string) (int, string) {
		t.Helper()
		authURL := env.ts.URL + "/oauth/authorize?client_id=" + url.QueryEscape(clientID) +
			"&redirect_uri=" + url.QueryEscape(redirectURI) +
			"&response_type=code&scope=files&state=xyz123&code_challenge_method=S256&code_challenge=" + challenge +
			"&resource=" + url.QueryEscape(env.ts.URL+"/mcp")
		getResp, err := noRedirHTTP.Get(authURL)
		if err != nil {
			t.Fatal(err)
		}
		htmlBytes, _ := io.ReadAll(getResp.Body)
		_ = getResp.Body.Close()
		if getResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /oauth/authorize status = %d: %s", getResp.StatusCode, htmlBytes)
		}
		m := csrfInputRe.FindSubmatch(htmlBytes)
		if len(m) != 2 {
			t.Fatalf("missing csrf input in consent HTML: %s", htmlBytes)
		}
		var consentCookie *http.Cookie
		for _, c := range getResp.Cookies() {
			if c.Name == mcpOAuthConsentCookie {
				consentCookie = c
			}
		}
		if consentCookie == nil {
			t.Fatal("missing consent cookie")
		}

		form := url.Values{
			"csrf":        {string(m[1])},
			"auth_source": {"api_key"},
			"api_key":     {apiKey},
			"fs_prefix":   {fsPrefix},
			"access_mode": {accessMode},
		}
		postReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/oauth/authorize", strings.NewReader(form.Encode()))
		postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		postReq.AddCookie(consentCookie)
		postResp, err := noRedirHTTP.Do(postReq)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(postResp.Body)
		_ = postResp.Body.Close()
		if postResp.StatusCode != http.StatusSeeOther {
			return postResp.StatusCode, ""
		}
		loc, err := postResp.Location()
		if err != nil {
			t.Fatal(err)
		}
		if gotState := loc.Query().Get("state"); gotState != "xyz123" {
			t.Fatalf("callback state = %q, want xyz123", gotState)
		}
		return postResp.StatusCode, loc.Query().Get("code")
	}

	// 4. Privilege-escalation check: a read-only /docs scoped API key cannot authorize read-write /chat.
	roReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/v1/tokens", strings.NewReader(`{"subject":"docs-ro","ttl_seconds":3600,"scopes":[{"prefix":"/docs","ops":["read","list"]}]}`))
	roReq.Header.Set("Authorization", "Bearer "+ownerKey)
	roReq.Header.Set("Content-Type", "application/json")
	roResp, err := http.DefaultClient.Do(roReq)
	if err != nil {
		t.Fatal(err)
	}
	var roIssued scopedTokenResponse
	_ = json.NewDecoder(roResp.Body).Decode(&roIssued)
	_ = roResp.Body.Close()

	if st, _ := authorizeWithAPIKey(clientA, cbA, roIssued.Token, "/chat", "rw"); st != http.StatusForbidden {
		t.Fatalf("privilege escalation attempt status = %d, want 403", st)
	}

	// 5. Authorize Client A on /chat (rw) with ownerKey -> exchange code -> test chrooted /chat MCP write -> test code replay revoking family!
	st, code1 := authorizeWithAPIKey(clientA, cbA, ownerKey, "/chat", "rw")
	if st != http.StatusSeeOther || code1 == "" {
		t.Fatalf("authorize code1 status = %d", st)
	}

	// Wrong PKCE verifier fails without burning the code? Wait: ExchangeMCPOAuthCode rejects wrong verifier without setting consumed_at; test wrong verifier first!
	badTokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {code1},
		"redirect_uri":  {cbA},
		"code_verifier": {"wrong_verifier_value_01234567890123456789012345"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = badTokResp.Body.Close()
	if badTokResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("wrong PKCE verifier status = %d, want 400", badTokResp.StatusCode)
	}

	// Valid exchange of code1.
	tokResp1, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {code1},
		"redirect_uri":  {cbA},
		"code_verifier": {verifier},
		"resource":      {env.ts.URL + "/mcp"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var tok1 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(tokResp1.Body).Decode(&tok1)
	_ = tokResp1.Body.Close()
	if tokResp1.StatusCode != http.StatusOK || tok1.AccessToken == "" || tok1.RefreshToken == "" {
		t.Fatalf("token exchange 1 failed: status=%d", tokResp1.StatusCode)
	}

	// Write /note.txt via OAuth access_token (chrooted to /chat -> lands at /chat/note.txt on owner).
	mcpCode, _, mcpRaw := callHostedMCP(t, env.ts.URL+"/mcp", tok1.AccessToken, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/note.txt","content":"hello-oauth"}}}`, nil)
	if mcpCode != http.StatusOK || strings.Contains(string(mcpRaw), `"isError":true`) {
		t.Fatalf("oauth write failed (%d): %s", mcpCode, mcpRaw)
	}
	mcpCode, _, mcpRaw = callHostedMCP(t, env.ts.URL+"/mcp", ownerKey, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/chat/note.txt"}}}`, nil)
	if mcpCode != http.StatusOK || !strings.Contains(string(mcpRaw), "hello-oauth") {
		t.Fatalf("owner did not find /chat/note.txt (%d): %s", mcpCode, mcpRaw)
	}

	// Replaying code1 a second time must return 400 invalid_grant AND revoke tok1.AccessToken!
	replayResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {code1},
		"redirect_uri":  {cbA},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = replayResp.Body.Close()
	if replayResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("code replay status = %d, want 400", replayResp.StatusCode)
	}
	mcpCode, _, _ = callHostedMCP(t, env.ts.URL+"/mcp", tok1.AccessToken, `{"jsonrpc":"2.0","id":3,"method":"ping"}`, nil)
	if mcpCode != http.StatusUnauthorized {
		t.Fatalf("expected replayed code to revoke tok1.AccessToken, got status %d", mcpCode)
	}

	// 6. Fresh grant on Client A: test refresh rotation, spent-refresh reuse family revocation, and confidential Client B cross-client revoke isolation.
	_, code2 := authorizeWithAPIKey(clientA, cbA, ownerKey, "/chat", "rw")
	tokResp2, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {code2},
		"redirect_uri":  {cbA},
		"code_verifier": {verifier},
	})
	if err != nil {
		t.Fatal(err)
	}
	var grantA1 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(tokResp2.Body).Decode(&grantA1)
	_ = tokResp2.Body.Close()

	// Rotate refresh token: grantA1.AccessToken must become 401; grantA2.AccessToken must work.
	rotResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientA},
		"refresh_token": {grantA1.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	var grantA2 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(rotResp.Body).Decode(&grantA2)
	_ = rotResp.Body.Close()
	if rotResp.StatusCode != http.StatusOK || grantA2.AccessToken == "" {
		t.Fatalf("refresh rotation failed (%d)", rotResp.StatusCode)
	}

	if cOld, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", grantA1.AccessToken, `{"jsonrpc":"2.0","id":4,"method":"ping"}`, nil); cOld != http.StatusUnauthorized {
		t.Fatalf("old access token still active after rotation: %d", cOld)
	}
	if cNew, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", grantA2.AccessToken, `{"jsonrpc":"2.0","id":5,"method":"ping"}`, nil); cNew != http.StatusOK {
		t.Fatalf("rotated access token failed: %d", cNew)
	}

	// Client B (confidential) attempting to revoke Client A's token must NOT revoke Client A's grant!
	crossRevReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/oauth/revoke", strings.NewReader(url.Values{"token": {grantA2.RefreshToken}}.Encode()))
	crossRevReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	crossRevReq.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(url.QueryEscape(clientB)+":"+url.QueryEscape(secretB))))
	crossRevResp, err := http.DefaultClient.Do(crossRevReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = crossRevResp.Body.Close()
	if crossRevResp.StatusCode != http.StatusOK {
		t.Fatalf("cross-client revoke status = %d, want 200 no-op", crossRevResp.StatusCode)
	}
	if cStillOK, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", grantA2.AccessToken, `{"jsonrpc":"2.0","id":6,"method":"ping"}`, nil); cStillOK != http.StatusOK {
		t.Fatalf("Client B revoked Client A's token! status=%d", cStillOK)
	}

	// Replaying spent grantA1.RefreshToken revokes the entire family (grantA2.AccessToken becomes 401!).
	reuseResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientA},
		"refresh_token": {grantA1.RefreshToken},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = reuseResp.Body.Close()
	if reuseResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("spent refresh reuse status = %d, want 400", reuseResp.StatusCode)
	}
	if cRev, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", grantA2.AccessToken, `{"jsonrpc":"2.0","id":7,"method":"ping"}`, nil); cRev != http.StatusUnauthorized {
		t.Fatalf("spent refresh reuse did not revoke grantA2.AccessToken: %d", cRev)
	}

	// 7. Explicit POST /oauth/revoke using a previously rotated refresh token revokes active access token.
	_, code3 := authorizeWithAPIKey(clientA, cbA, ownerKey, "/chat", "rw")
	tokResp3, _ := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientA},
		"code":          {code3},
		"redirect_uri":  {cbA},
		"code_verifier": {verifier},
	})
	var grantB1 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(tokResp3.Body).Decode(&grantB1)
	_ = tokResp3.Body.Close()

	rotResp3, _ := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {clientA},
		"refresh_token": {grantB1.RefreshToken},
	})
	var grantB2 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(rotResp3.Body).Decode(&grantB2)
	_ = rotResp3.Body.Close()

	revResp, err := http.PostForm(env.ts.URL+"/oauth/revoke", url.Values{
		"client_id": {clientA},
		"token":     {grantB1.RefreshToken}, // old rotated refresh token!
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = revResp.Body.Close()
	if revResp.StatusCode != http.StatusOK {
		t.Fatalf("revoke status = %d, want 200", revResp.StatusCode)
	}
	if cAfterRev, _, _ := callHostedMCP(t, env.ts.URL+"/mcp", grantB2.AccessToken, `{"jsonrpc":"2.0","id":8,"method":"ping"}`, nil); cAfterRev != http.StatusUnauthorized {
		t.Fatalf("POST /oauth/revoke with prior rotated refresh token did not revoke active access token: %d", cAfterRev)
	}
}

func TestMCPOAuthManagedOIDCMultiUserIsolationAndTenantReuse(t *testing.T) {
	cb := "https://genspark.ai/oauth/callback"
	env := newMCPOAuthTestEnv(t, func(cfg *MCPOAuthConfig) {
		cfg.TenantMode = MCPOAuthTenantModeManagedPool
		cfg.LoginMode = MCPOAuthLoginModeTIDBOIDC
		cfg.AllowDynamicClientRegistration = false
		cfg.StaticClients = []MCPOAuthStaticClient{
			{
				ClientID:     "genspark-prod",
				ClientName:   "Genspark",
				RedirectURIs: []string{cb},
			},
		}
	})

	noRedir := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	challenge := pkceS256Challenge(verifier)

	connectOIDCUser := func(sub, email string) string {
		t.Helper()
		env.oidc.setPrincipal(MCPOIDCPrincipal{
			Issuer:  "https://idp.example.test",
			Subject: sub,
			Email:   email,
		})

		authPath := "/oauth/authorize?client_id=genspark-prod&redirect_uri=" + url.QueryEscape(cb) +
			"&response_type=code&scope=files&code_challenge_method=S256&code_challenge=" + challenge
		loginResp, err := noRedir.Get(env.ts.URL + "/oauth/oidc/login?return_to=" + url.QueryEscape(authPath))
		if err != nil {
			t.Fatal(err)
		}
		_ = loginResp.Body.Close()
		if loginResp.StatusCode != http.StatusFound {
			t.Fatalf("oidc login status = %d", loginResp.StatusCode)
		}
		var stateCookie *http.Cookie
		for _, c := range loginResp.Cookies() {
			if c.Name == mcpOIDCStateCookie {
				stateCookie = c
			}
		}
		loc, _ := loginResp.Location()
		stateVal := loc.Query().Get("state")

		cbReq, _ := http.NewRequest(http.MethodGet, env.ts.URL+"/oauth/oidc/callback?code=oidc-code-1&state="+url.QueryEscape(stateVal), nil)
		cbReq.AddCookie(stateCookie)
		cbResp, err := noRedir.Do(cbReq)
		if err != nil {
			t.Fatal(err)
		}
		_ = cbResp.Body.Close()
		if cbResp.StatusCode != http.StatusFound {
			t.Fatalf("oidc callback status = %d", cbResp.StatusCode)
		}
		var sessCookie *http.Cookie
		for _, c := range cbResp.Cookies() {
			if c.Name == mcpOIDCSessionCookie {
				sessCookie = c
			}
		}

		getAuthReq, _ := http.NewRequest(http.MethodGet, env.ts.URL+authPath, nil)
		getAuthReq.AddCookie(sessCookie)
		getAuthResp, err := noRedir.Do(getAuthReq)
		if err != nil {
			t.Fatal(err)
		}
		htmlRaw, _ := io.ReadAll(getAuthResp.Body)
		_ = getAuthResp.Body.Close()
		m := csrfInputRe.FindSubmatch(htmlRaw)
		if len(m) != 2 {
			t.Fatalf("missing csrf in OIDC consent page: %s", htmlRaw)
		}
		var consentCookie *http.Cookie
		for _, c := range getAuthResp.Cookies() {
			if c.Name == mcpOAuthConsentCookie {
				consentCookie = c
			}
		}

		form := url.Values{
			"csrf":        {string(m[1])},
			"auth_source": {"oidc_managed"},
			"fs_prefix":   {"/genspark"},
			"access_mode": {"rw"},
		}
		postReq, _ := http.NewRequest(http.MethodPost, env.ts.URL+"/oauth/authorize", strings.NewReader(form.Encode()))
		postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		postReq.AddCookie(sessCookie)
		postReq.AddCookie(consentCookie)
		postResp, err := noRedir.Do(postReq)
		if err != nil {
			t.Fatal(err)
		}
		rawPost, _ := io.ReadAll(postResp.Body)
		_ = postResp.Body.Close()
		if postResp.StatusCode != http.StatusSeeOther {
			t.Fatalf("OIDC consent POST status = %d: %s", postResp.StatusCode, rawPost)
		}
		codeLoc, _ := postResp.Location()
		code := codeLoc.Query().Get("code")

		tokResp, err := http.PostForm(env.ts.URL+"/oauth/token", url.Values{
			"grant_type":    {"authorization_code"},
			"client_id":     {"genspark-prod"},
			"code":          {code},
			"redirect_uri":  {cb},
			"code_verifier": {verifier},
		})
		if err != nil {
			t.Fatal(err)
		}
		var out struct {
			AccessToken string `json:"access_token"`
		}
		_ = json.NewDecoder(tokResp.Body).Decode(&out)
		_ = tokResp.Body.Close()
		if tokResp.StatusCode != http.StatusOK || out.AccessToken == "" {
			t.Fatalf("OIDC token exchange status = %d", tokResp.StatusCode)
		}
		return out.AccessToken
	}

	aliceTok1 := connectOIDCUser("alice-sub-001", "alice@example.com")
	bobTok := connectOIDCUser("bob-sub-002", "bob@example.com")

	// Alice writes /diary.txt -> Bob cannot see or read it -> Alice re-consents and reads /diary.txt back!
	c, _, raw := callHostedMCP(t, env.ts.URL+"/mcp", aliceTok1, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"drive9_write","arguments":{"path":"/diary.txt","content":"alice-private-data"}}}`, nil)
	if c != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("alice write failed (%d): %s", c, raw)
	}

	c, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", bobTok, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/diary.txt"}}}`, nil)
	if c != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) || strings.Contains(string(raw), "alice-private-data") {
		t.Fatalf("bob read alice's file! (%d): %s", c, raw)
	}

	aliceTok2 := connectOIDCUser("alice-sub-001", "alice@example.com")
	c, _, raw = callHostedMCP(t, env.ts.URL+"/mcp", aliceTok2, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drive9_read","arguments":{"path":"/diary.txt"}}}`, nil)
	if c != http.StatusOK || !strings.Contains(string(raw), "alice-private-data") {
		t.Fatalf("alice re-consent did not reuse tenant (%d): %s", c, raw)
	}
}
