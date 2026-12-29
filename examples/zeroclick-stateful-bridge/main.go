// Command drive9-zeroclick-stateful is a minimal, zero-payment-ready Go bridge
// connecting Drive9 workspaces to ZeroClick's agent storefront.
//
// It demonstrates two official ZeroClick integration lanes without modifying
// Drive9's core server:
//
//  1. Stateful Seller (`POST /zeroclick/access` + `POST /zeroclick/access/{accessId}/keys`):
//     Supports ZeroClick `free_trial` ($0) and paid plans via
//     `cdn.zeroclick.io/sdks/sellers-go/stateful`, enforcing `ShouldApply`,
//     `DeriveCreditDelta`, `RemintRotating`, `zacc_verify_` probes, and
//     request-time `IsServiceable` checks on `/drive9/*`.
//
//  2. Free Identity lane (`POST /v1/zeroclick/provision` via `seller.Identify()`):
//     Requires no payment and no manual Stateful Seller email enablement — any
//     ZeroClick-identified agent (`zc-agent-id`) can provision/reuse one free
//     Drive9 workspace immediately once a storefront is created.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	sellers "cdn.zeroclick.io/sdks/sellers-go"
	"cdn.zeroclick.io/sdks/sellers-go/stateful"
)

const (
	defaultDrive9Server = "https://api.drive9.ai"
	defaultServiceSlug  = "drive9-workspace"
	defaultListenAddr   = ":8090"
	defaultStateFile    = "./state.json"
	defaultEnvFile      = "./.zeroclick.env"
	maxBodyBytes        = 1 << 20 // 1 MiB
)

type Config struct {
	ListenAddr     string
	Drive9Server   string
	ServiceSlug    string
	StateFile      string
	SigningSecrets map[string]string
	ZeroClickKey   string // optional unless Identify/Meter API calls are needed
	HTTPClient     *http.Client
	Now            func() time.Time
}

type ProvisionedWorkspace struct {
	TenantID string `json:"tenant_id"`
	APIKey   string `json:"api_key"`
	Status   string `json:"status"`
}

type AccountRecord struct {
	AccessID     string                      `json:"access_id"`
	AgentID      string                      `json:"agent_id,omitempty"`
	BuyerID      string                      `json:"buyer_id,omitempty"`
	BuyerEmail   string                      `json:"buyer_email,omitempty"`
	PlanSlug     string                      `json:"plan_slug"`
	BillingMode  string                      `json:"billing_mode"`
	Status       string                      `json:"status"`
	Period       stateful.Period             `json:"period"`
	StateVersion int64                       `json:"state_version"`
	CreditGrant  *stateful.StoredCreditGrant `json:"credit_grant,omitempty"`
	BalanceMicro int64                       `json:"balance_micros"`
	VerifyOnly   bool                        `json:"verify_only,omitempty"`
	Workspace    *ProvisionedWorkspace       `json:"workspace,omitempty"`
	KeyHash      string                      `json:"key_hash,omitempty"`
	UpdatedAt    time.Time                   `json:"updated_at"`
}

type StoreData struct {
	Accounts      map[string]*AccountRecord        `json:"accounts"`
	AgentAccounts map[string]*ProvisionedWorkspace `json:"agent_accounts"`
}

type Bridge struct {
	cfg        Config
	drive9URL  *url.URL
	httpClient *http.Client
	now        func() time.Time
	seller     *sellers.Client
	proxy      *httputil.ReverseProxy

	mu   sync.Mutex
	data StoreData
}

func NewBridge(cfg Config) (*Bridge, error) {
	if cfg.Drive9Server == "" {
		cfg.Drive9Server = defaultDrive9Server
	}
	if cfg.ServiceSlug == "" {
		cfg.ServiceSlug = defaultServiceSlug
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = defaultListenAddr
	}
	if len(cfg.SigningSecrets) == 0 {
		return nil, errors.New("at least one ZeroClick signing secret is required")
	}
	u, err := url.Parse(strings.TrimRight(cfg.Drive9Server, "/"))
	if err != nil {
		return nil, fmt.Errorf("invalid DRIVE9_SERVER: %w", err)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Second}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	// sellers.New requires an APIKey even for Identify() (which makes no network call).
	apiKey := cfg.ZeroClickKey
	if apiKey == "" {
		apiKey = "unused-for-identify-only"
	}
	sellerClient, err := sellers.New(sellers.Config{
		APIKey:         apiKey,
		ServiceSlug:    cfg.ServiceSlug,
		SigningSecrets: cfg.SigningSecrets,
		Logger:         log.Default(),
		Now:            nowFn,
	})
	if err != nil {
		return nil, fmt.Errorf("init ZeroClick seller client: %w", err)
	}

	b := &Bridge{
		cfg:        cfg,
		drive9URL:  u,
		httpClient: hc,
		now:        nowFn,
		seller:     sellerClient,
		data: StoreData{
			Accounts:      make(map[string]*AccountRecord),
			AgentAccounts: make(map[string]*ProvisionedWorkspace),
		},
	}
	if cfg.StateFile != "" {
		if err := b.loadStateLocked(); err != nil {
			return nil, fmt.Errorf("load state file: %w", err)
		}
	}

	b.proxy = &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = u.Scheme
			req.URL.Host = u.Host
			req.Host = u.Host
			req.URL.Path = strings.TrimPrefix(req.URL.Path, "/drive9")
			if req.URL.Path == "" {
				req.URL.Path = "/"
			}
		},
	}
	return b, nil
}

func (b *Bridge) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	// Lane 1: Official ZeroClick Stateful Seller routes (free_trial / paid).
	mux.HandleFunc("/zeroclick/access", b.handleStateful)
	mux.HandleFunc("/zeroclick/access/", b.handleStateful)
	// Lane 2: Free Identify route (no payment, no manual stateful email approval).
	mux.Handle("/v1/zeroclick/provision", b.seller.Identify()(http.HandlerFunc(b.handleIdentifyProvision)))
	// Data-plane proxy enforcing stateful.IsServiceable + SHA-256 key lookup.
	mux.HandleFunc("/drive9/", b.handleDrive9Proxy)
	return mux
}

func (b *Bridge) handleStateful(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	if int64(len(body)) > maxBodyBytes {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return
	}

	resp, err := stateful.HandleRequest(
		sellers.FromHTTP(r, body),
		stateful.Handlers{
			OnWrite: b.onWrite,
			OnMint:  b.onMint,
		},
		stateful.Options{
			BasePath:     "/zeroclick/access",
			RemintPolicy: stateful.RemintRotating,
			Resolve:      sellers.SigningSecrets(b.cfg.SigningSecrets),
			Now:          b.now,
			OnHandlerError: func(err error, op stateful.Operation) {
				log.Printf("zeroclick stateful %s failed: %v", op, err)
			},
		},
	)
	if err != nil {
		log.Printf("zeroclick stateful config error: %v", err)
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

func (b *Bridge) onWrite(in stateful.WriteInput) (stateful.WriteResult, error) {
	ent := in.Entitlement
	verifyOnly := isVerificationAccount(in.AccessID, ent.Plan.Slug)

	b.mu.Lock()
	existing := b.data.Accounts[in.AccessID]
	var lastApplied *int64
	if existing != nil {
		v := existing.StateVersion
		lastApplied = &v
	}
	if !stateful.ShouldApply(lastApplied, ent.StateVersion) {
		b.mu.Unlock()
		return stateful.WriteResult{Lifecycle: "active"}, nil
	}
	needProvision := !verifyOnly && (existing == nil || existing.Workspace == nil) && ent.Status == "active"
	b.mu.Unlock()

	var provisioned *ProvisionedWorkspace
	if needProvision {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ws, err := b.provisionDrive9Workspace(ctx)
		if err != nil {
			// Returning an error yields HTTP 503 so ZeroClick retries safely.
			return stateful.WriteResult{}, fmt.Errorf("provision drive9 workspace: %w", err)
		}
		provisioned = ws
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	rec := b.data.Accounts[in.AccessID]
	if rec == nil {
		rec = &AccountRecord{AccessID: in.AccessID}
		b.data.Accounts[in.AccessID] = rec
	} else {
		v := rec.StateVersion
		if !stateful.ShouldApply(&v, ent.StateVersion) {
			return stateful.WriteResult{Lifecycle: "active"}, nil
		}
	}

	delta, err := stateful.DeriveCreditDelta(rec.CreditGrant, ent)
	if err != nil {
		return stateful.WriteResult{}, fmt.Errorf("derive credit delta: %w", err)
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
	if provisioned != nil && rec.Workspace == nil {
		rec.Workspace = provisioned
	}
	if rec.Status == "closed" {
		rec.KeyHash = ""
	}
	rec.UpdatedAt = b.now().UTC()

	if err := b.saveStateLocked(); err != nil {
		return stateful.WriteResult{}, fmt.Errorf("persist state: %w", err)
	}
	return stateful.WriteResult{Lifecycle: "active"}, nil
}

func (b *Bridge) onMint(in stateful.MintInput) (stateful.MintResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	rec := b.data.Accounts[in.AccessID]
	if rec == nil {
		return stateful.MintResult{Unknown: true}, nil
	}
	if !stateful.IsServiceable(rec.Status, rec.Period, b.now()) {
		return stateful.MintResult{ConflictCode: "account_not_serviceable"}, nil
	}
	if !rec.VerifyOnly && rec.Workspace == nil {
		return stateful.MintResult{NotProvisioned: true, RetryAfterSeconds: 5}, nil
	}

	plaintext, hash, err := mintOpaqueKey()
	if err != nil {
		return stateful.MintResult{}, err
	}
	// RemintRotating: replacing KeyHash atomically revokes the previous key.
	rec.KeyHash = hash
	rec.UpdatedAt = b.now().UTC()
	if err := b.saveStateLocked(); err != nil {
		return stateful.MintResult{}, err
	}
	return stateful.MintResult{
		APIKey:       plaintext,
		KeyExpiresAt: rec.Period.End,
	}, nil
}

func (b *Bridge) handleIdentifyProvision(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	zc, ok := sellers.FromContext(r.Context())
	if !ok || zc.AgentID == "" {
		http.Error(w, "missing zeroclick agent identity", http.StatusUnauthorized)
		return
	}

	b.mu.Lock()
	existing := b.data.AgentAccounts[zc.AgentID]
	b.mu.Unlock()

	ws := existing
	created := false
	if ws == nil {
		var err error
		ws, err = b.provisionDrive9Workspace(r.Context())
		if err != nil {
			http.Error(w, "failed to provision drive9 workspace", http.StatusBadGateway)
			return
		}
		b.mu.Lock()
		if prev := b.data.AgentAccounts[zc.AgentID]; prev != nil {
			ws = prev
		} else {
			b.data.AgentAccounts[zc.AgentID] = ws
			created = true
			if err := b.saveStateLocked(); err != nil {
				b.mu.Unlock()
				http.Error(w, "failed to save state", http.StatusInternalServerError)
				return
			}
		}
		b.mu.Unlock()
	}

	w.Header().Set("content-type", "application/json")
	w.Header().Set("cache-control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"agent_id":      zc.AgentID,
		"drive9_server": b.drive9URL.String(),
		"tenant_id":     ws.TenantID,
		"api_key":       ws.APIKey,
		"status":        ws.Status,
		"created":       created,
	})
}

func (b *Bridge) handleDrive9Proxy(w http.ResponseWriter, r *http.Request) {
	rawKey := extractBearer(r.Header.Get("Authorization"))
	if rawKey == "" {
		rawKey = strings.TrimSpace(r.Header.Get("X-API-Key"))
	}
	if rawKey == "" {
		http.Error(w, `{"error":"missing_api_key"}`, http.StatusUnauthorized)
		return
	}
	wantHash := sha256Hex(rawKey)

	b.mu.Lock()
	var matched *AccountRecord
	for _, rec := range b.data.Accounts {
		if rec.KeyHash != "" && rec.KeyHash == wantHash {
			matched = rec
			break
		}
	}
	if matched == nil {
		b.mu.Unlock()
		http.Error(w, `{"error":"invalid_api_key"}`, http.StatusUnauthorized)
		return
	}
	serviceable := stateful.IsServiceable(matched.Status, matched.Period, b.now())
	ws := matched.Workspace
	b.mu.Unlock()

	if !serviceable {
		w.Header().Set("content-type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"account_not_serviceable"}`))
		return
	}
	if ws == nil || ws.APIKey == "" {
		w.Header().Set("content-type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"workspace_not_provisioned"}`))
		return
	}

	outReq := r.Clone(r.Context())
	outReq.Header = r.Header.Clone()
	outReq.Header.Set("Authorization", "Bearer "+ws.APIKey)
	outReq.Header.Del("X-API-Key")
	b.proxy.ServeHTTP(w, outReq)
}

func (b *Bridge) provisionDrive9Workspace(ctx context.Context) (*ProvisionedWorkspace, error) {
	endpoint := b.drive9URL.String() + "/v1/provision"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader([]byte(`{}`)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("content-type", "application/json")
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("drive9 /v1/provision returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out ProvisionedWorkspace
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("decode drive9 /v1/provision: %w", err)
	}
	if out.TenantID == "" || out.APIKey == "" {
		return nil, errors.New("drive9 /v1/provision returned empty tenant_id or api_key")
	}
	return &out, nil
}

func (b *Bridge) loadStateLocked() error {
	raw, err := os.ReadFile(b.cfg.StateFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var d StoreData
	if err := json.Unmarshal(raw, &d); err != nil {
		return err
	}
	if d.Accounts == nil {
		d.Accounts = make(map[string]*AccountRecord)
	}
	if d.AgentAccounts == nil {
		d.AgentAccounts = make(map[string]*ProvisionedWorkspace)
	}
	b.data = d
	return nil
}

func (b *Bridge) saveStateLocked() error {
	if b.cfg.StateFile == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(b.cfg.StateFile), 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(b.data, "", "  ")
	if err != nil {
		return err
	}
	tmp := b.cfg.StateFile + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, b.cfg.StateFile)
}

func mintOpaqueKey() (plaintext string, hash string, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", "", err
	}
	plaintext = "d9zc_" + hex.EncodeToString(buf)
	return plaintext, sha256Hex(plaintext), nil
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func extractBearer(header string) string {
	const prefix = "Bearer "
	if len(header) > len(prefix) && strings.EqualFold(header[:len(prefix)], prefix) {
		return strings.TrimSpace(header[len(prefix):])
	}
	return ""
}

// loadEnvFileIfPresent loads KEY=VALUE entries from a local 0600 env file
// without overriding variables already present in the process environment.
func loadEnvFileIfPresent(path string) error {
	if path == "" {
		return nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("refusing to read %s with permissions %#o: run chmod 600 %s", path, info.Mode().Perm(), path)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if len(v) >= 2 && ((v[0] == '\'' && v[len(v)-1] == '\'') || (v[0] == '"' && v[len(v)-1] == '"')) {
			v = v[1 : len(v)-1]
		}
		if k == "" {
			continue
		}
		if _, exists := os.LookupEnv(k); !exists {
			_ = os.Setenv(k, v)
		}
	}
	return sc.Err()
}

func main() {
	envFile := os.Getenv("ENV_FILE")
	if envFile == "" {
		envFile = defaultEnvFile
	}
	if err := loadEnvFileIfPresent(envFile); err != nil {
		log.Fatalf("load env file: %v", err)
	}
	secrets, err := sellers.SecretsFromEnv()
	if err != nil {
		log.Fatalf("load ZEROCLICK_SIGNING_SECRETS: %v", err)
	}
	listen := os.Getenv("LISTEN_ADDR")
	if listen == "" {
		listen = defaultListenAddr
	}
	stateFile := os.Getenv("STATE_FILE")
	if stateFile == "" {
		stateFile = defaultStateFile
	}
	bridge, err := NewBridge(Config{
		ListenAddr:     listen,
		Drive9Server:   os.Getenv("DRIVE9_SERVER"),
		ServiceSlug:    os.Getenv("ZEROCLICK_SERVICE_SLUG"),
		StateFile:      stateFile,
		SigningSecrets: secrets,
		ZeroClickKey:   os.Getenv("ZEROCLICK_API_KEY"),
	})
	if err != nil {
		log.Fatalf("init bridge: %v", err)
	}

	log.Printf("drive9-zeroclick-stateful listening on %s (drive9=%s)", listen, bridge.drive9URL)
	log.Fatal(http.ListenAndServe(listen, bridge.Handler()))
}
