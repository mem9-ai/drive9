package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"cdn.zeroclick.io/sdks/sellers-go/stateful"
)

type ProvisionState string

const (
	ProvisionNone          ProvisionState = ""
	ProvisionPending       ProvisionState = "pending"
	ProvisionInFlight      ProvisionState = "in_flight"
	ProvisionWaitingActive ProvisionState = "waiting_active"
	ProvisionReady         ProvisionState = "ready"
	ProvisionUnknown       ProvisionState = "unknown"
	ProvisionFailed        ProvisionState = "failed"
)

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

	ProvisionState     ProvisionState `json:"provision_state"`
	ProvisionError     string         `json:"provision_error,omitempty"`
	ProvisionAttempts  int            `json:"provision_attempts,omitempty"`
	ProvisionStartedAt *time.Time     `json:"provision_started_at,omitempty"`

	RegionCode        string `json:"region_code,omitempty"`
	Drive9Server      string `json:"drive9_server,omitempty"`
	TenantID          string `json:"tenant_id,omitempty"`
	EncryptedOwnerKey string `json:"encrypted_owner_key,omitempty"`
	AppliedQuotaPlan  string `json:"applied_quota_plan,omitempty"`
	QuotaSyncPending  bool   `json:"quota_sync_pending,omitempty"`

	ActiveTokenID         string     `json:"active_token_id,omitempty"`
	ActiveTokenExpiresAt  *time.Time `json:"active_token_expires_at,omitempty"`
	PendingRevokeTokenIDs []string   `json:"pending_revoke_token_ids,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (r *AccountRecord) Clone() *AccountRecord {
	if r == nil {
		return nil
	}
	cp := *r
	if r.CreditGrant != nil {
		cg := *r.CreditGrant
		cp.CreditGrant = &cg
	}
	if r.ProvisionStartedAt != nil {
		t := *r.ProvisionStartedAt
		cp.ProvisionStartedAt = &t
	}
	if r.ActiveTokenExpiresAt != nil {
		t := *r.ActiveTokenExpiresAt
		cp.ActiveTokenExpiresAt = &t
	}
	if len(r.PendingRevokeTokenIDs) > 0 {
		cp.PendingRevokeTokenIDs = append([]string(nil), r.PendingRevokeTokenIDs...)
	}
	return &cp
}

// AccountStore abstracts durable state persistence so Phase 0-Lite can run on a
// 0600 local volume file today and swap to SQL later without changing gateway logic.
type AccountStore interface {
	Get(accessID string) (*AccountRecord, bool)
	List() []*AccountRecord
	Update(accessID string, fn func(cur *AccountRecord) (next *AccountRecord, changed bool, err error)) (*AccountRecord, error)
}

type fileStorePayload struct {
	Accounts map[string]*AccountRecord `json:"accounts"`
}

// FileStore persists accounts to a 0600 JSON file using fsync + atomic rename.
// On startup, any stranded ProvisionInFlight record is promoted to ProvisionUnknown
// so a mid-request process crash never re-triggers non-idempotent tenant creation.
type FileStore struct {
	path string

	mu       sync.Mutex
	accounts map[string]*AccountRecord
}

func NewFileStore(path string) (*FileStore, error) {
	fs := &FileStore{
		path:     path,
		accounts: make(map[string]*AccountRecord),
	}
	if path != "" {
		if err := fs.loadLocked(); err != nil {
			return nil, err
		}
	}
	return fs, nil
}

func (s *FileStore) loadLocked() error {
	raw, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read state file %s: %w", s.path, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var payload fileStorePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return fmt.Errorf("decode state file %s: %w", s.path, err)
	}
	if payload.Accounts != nil {
		s.accounts = payload.Accounts
	}

	recovered := false
	now := time.Now().UTC()
	for _, rec := range s.accounts {
		if rec != nil && rec.ProvisionState == ProvisionInFlight {
			rec.ProvisionState = ProvisionUnknown
			rec.ProvisionError = "gateway restarted while admin/tenants request was in flight; manual reconcile required"
			rec.UpdatedAt = now
			recovered = true
		}
	}
	if recovered {
		if err := s.saveLocked(); err != nil {
			return fmt.Errorf("persist crash-recovered unknown state: %w", err)
		}
	}
	return nil
}

func (s *FileStore) saveLocked() error {
	if s.path == "" {
		return nil
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create state dir: %w", err)
	}
	raw, err := json.MarshalIndent(fileStorePayload{Accounts: s.accounts}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".state.*.tmp")
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp state file: %w", err)
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp state file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp state file: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("rename state file: %w", err)
	}
	cleanup = false
	if dirFile, err := os.Open(dir); err == nil {
		_ = dirFile.Sync()
		_ = dirFile.Close()
	}
	return nil
}

func (s *FileStore) Get(accessID string) (*AccountRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.accounts[accessID]
	if !ok || rec == nil {
		return nil, false
	}
	return rec.Clone(), true
}

func (s *FileStore) List() []*AccountRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*AccountRecord, 0, len(s.accounts))
	for _, rec := range s.accounts {
		if rec != nil {
			out = append(out, rec.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].AccessID < out[j].AccessID
	})
	return out
}

func (s *FileStore) Update(accessID string, fn func(cur *AccountRecord) (*AccountRecord, bool, error)) (*AccountRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var cur *AccountRecord
	if existing, ok := s.accounts[accessID]; ok && existing != nil {
		cur = existing.Clone()
	}
	next, changed, err := fn(cur)
	if err != nil {
		return nil, err
	}
	if !changed {
		if cur == nil {
			return nil, nil
		}
		return cur.Clone(), nil
	}
	prev, hadPrev := s.accounts[accessID]
	if next == nil {
		delete(s.accounts, accessID)
	} else {
		s.accounts[accessID] = next.Clone()
	}
	if err := s.saveLocked(); err != nil {
		if hadPrev {
			s.accounts[accessID] = prev
		} else {
			delete(s.accounts, accessID)
		}
		return nil, err
	}
	if next == nil {
		return nil, nil
	}
	return next.Clone(), nil
}
