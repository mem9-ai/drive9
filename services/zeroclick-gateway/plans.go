package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// QuotaConfig mirrors Drive9's pkg/server quotaFields JSON contract.
// IMPORTANT: Drive9 expects MaxStorageSize and MaxFileSize in MiB (not bytes),
// and forwards TiDBCloudSpendingLimit directly to TiDB Cloud spendingLimit.monthly
// (0 for free-tier cap; on AWS TiDB Cloud Serverless, units are USD cents so 1000 = $10/mo).
type QuotaConfig struct {
	MaxStorageSize         *int64 `json:"max_storage_size,omitempty"`
	MaxFileSize            *int64 `json:"max_file_size,omitempty"`
	MaxFileCount           *int64 `json:"max_file_count,omitempty"`
	TiDBCloudSpendingLimit *int64 `json:"tidbcloud_spending_limit,omitempty"`
}

func (q QuotaConfig) AnySet() bool {
	return q.MaxStorageSize != nil ||
		q.MaxFileSize != nil ||
		q.MaxFileCount != nil ||
		q.TiDBCloudSpendingLimit != nil
}

// PlanPolicy maps a ZeroClick plan slug to Drive9 tenant quotas and scoped-token TTLs.
type PlanPolicy struct {
	Quota             QuotaConfig `json:"quota"`
	DefaultTTLSeconds int64       `json:"default_ttl_seconds"`
	MaxTTLSeconds     int64       `json:"max_ttl_seconds,omitempty"`
	ScopeOps          []string    `json:"scope_ops,omitempty"`
}

type PlanCatalog struct {
	Default PlanPolicy            `json:"default"`
	Plans   map[string]PlanPolicy `json:"plans"`
}

var defaultScopeOps = []string{"read", "list", "search", "write", "delete"}

func int64Ptr(v int64) *int64 { return &v }

// DefaultPlanCatalog provides conservative quota caps so an unknown ZeroClick
// plan slug can never provision an uncapped tenant on the House Org.
func DefaultPlanCatalog() PlanCatalog {
	freePolicy := PlanPolicy{
		Quota: QuotaConfig{
			MaxStorageSize:         int64Ptr(100), // 100 MiB (Drive9 unit: MiB)
			MaxFileSize:            int64Ptr(10),  // 10 MiB (Drive9 unit: MiB)
			MaxFileCount:           int64Ptr(1000),
			TiDBCloudSpendingLimit: int64Ptr(0),
		},
		DefaultTTLSeconds: 7 * 24 * 3600,  // 7 days when period.end is absent
		MaxTTLSeconds:     31 * 24 * 3600, // cap per minted token
		ScopeOps:          append([]string(nil), defaultScopeOps...),
	}
	proPolicy := PlanPolicy{
		Quota: QuotaConfig{
			MaxStorageSize:         int64Ptr(10240), // 10 GiB = 10240 MiB (Drive9 unit: MiB)
			MaxFileSize:            int64Ptr(100),   // 100 MiB (Drive9 unit: MiB)
			MaxFileCount:           int64Ptr(100000),
			TiDBCloudSpendingLimit: int64Ptr(1000), // TiDB Cloud spendingLimit.monthly (USD cents on AWS = $10/mo)
		},
		DefaultTTLSeconds: 30 * 24 * 3600,
		MaxTTLSeconds:     35 * 24 * 3600,
		ScopeOps:          append([]string(nil), defaultScopeOps...),
	}
	return PlanCatalog{
		Default: freePolicy,
		Plans: map[string]PlanPolicy{
			"drive9-free-trial": freePolicy,
			"drive9-pro":        proPolicy,
		},
	}
}

func LoadPlanCatalog(path string) (PlanCatalog, error) {
	if path == "" {
		return DefaultPlanCatalog(), nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return PlanCatalog{}, fmt.Errorf("read plans config %s: %w", path, err)
	}
	var cat PlanCatalog
	if err := json.Unmarshal(raw, &cat); err != nil {
		return PlanCatalog{}, fmt.Errorf("parse plans config %s: %w", path, err)
	}
	if cat.Default.DefaultTTLSeconds <= 0 {
		cat.Default = DefaultPlanCatalog().Default
	}
	if cat.Plans == nil {
		cat.Plans = map[string]PlanPolicy{}
	}
	return cat, nil
}

func (c PlanCatalog) PolicyFor(planSlug string) PlanPolicy {
	p, ok := c.Plans[planSlug]
	if !ok {
		p = c.Default
	}
	if p.DefaultTTLSeconds <= 0 {
		p.DefaultTTLSeconds = 7 * 24 * 3600
	}
	if len(p.ScopeOps) == 0 {
		p.ScopeOps = append([]string(nil), defaultScopeOps...)
	}
	return p
}

const minTokenTTLSeconds int64 = 60

// ComputeTokenTTL aligns the Drive9 scoped-token TTL with ZeroClick's period.end
// so expired subscriptions fail closed locally in Drive9 even without a webhook.
func ComputeTokenTTL(policy PlanPolicy, periodEnd string, now time.Time) (int64, error) {
	ttl := policy.DefaultTTLSeconds
	if periodEnd != "" {
		endTime, err := time.Parse(time.RFC3339, periodEnd)
		if err != nil {
			return 0, fmt.Errorf("parse period end %q: %w", periodEnd, err)
		}
		remaining := int64(endTime.Sub(now).Seconds())
		if remaining <= 0 {
			return 0, fmt.Errorf("entitlement period already expired")
		}
		ttl = remaining
		if ttl < minTokenTTLSeconds {
			ttl = minTokenTTLSeconds
		}
	}
	if policy.MaxTTLSeconds > 0 && ttl > policy.MaxTTLSeconds {
		ttl = policy.MaxTTLSeconds
	}
	if ttl <= 0 {
		ttl = minTokenTTLSeconds
	}
	return ttl, nil
}
