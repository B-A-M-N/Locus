package concurrency

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"time"
)

// Scope keys are composite structs, never concatenated strings, so IDs that
// contain delimiter bytes cannot collide.
// PolicySnapshot is the full replaceable capacity-policy image for the
// atomic policy transaction. It carries every admission limit the engine
// enforces: global gateway capacity, the background foreground-reserve,
// per-scope ceilings (provider / account / model / credential / client /
// target), retry budgets, and queue bounds. It carries no authority
// identity: installing a snapshot never touches the authority epoch or
// instance, and authority recovery never touches installed limits.
type PolicySnapshot struct {
	GatewayCapacity         int                     `json:"gateway_capacity"`
	ForegroundReserve       int                     `json:"foreground_reserve"`
	MaxConcurrentBackground int                     `json:"max_concurrent_background"`
	ProviderCaps            map[string]int          `json:"provider_caps"`
	AccountCaps             map[AccountScope]int    `json:"account_caps"`
	ModelCaps               map[ModelScope]int      `json:"model_caps"`
	CredentialCaps          map[CredentialScope]int `json:"credential_caps"`
	TargetCaps              map[string]int          `json:"target_caps"`
	ClientCaps              map[string]int          `json:"client_caps"`
	DefaultProviderCap      int                     `json:"default_provider_cap"`
	DefaultModelCap         int                     `json:"default_model_cap"`
	DefaultCredentialCap    int                     `json:"default_credential_cap"`
	DefaultClientCap        int                     `json:"default_client_cap"`
	MaxQueueDepth           int                     `json:"max_queue_depth"`
	PerClientQueueLimit     int                     `json:"per_client_queue_limit"`
	MaxQueuedTotal          int                     `json:"max_queued_total"`
	MaxPartitions           int                     `json:"max_partitions"`
	AgingStep               time.Duration           `json:"aging_step"`
	TombstoneTTL            time.Duration           `json:"tombstone_ttl"`
	RetryPercent            float64                 `json:"retry_percent"`
	RetryMinFloor           int                     `json:"retry_min_floor"`
	MaxDeadlineAhead        time.Duration           `json:"max_deadline_ahead"`
}

// snapshotFromConfig renders the installed limits as a PolicySnapshot.
func snapshotFromConfig(c Config) PolicySnapshot {
	return PolicySnapshot{
		GatewayCapacity: c.GatewayCapacity, ForegroundReserve: c.ForegroundReserve,
		MaxConcurrentBackground: c.MaxConcurrentBackground,
		ProviderCaps:            c.ProviderCaps, AccountCaps: c.AccountCaps,
		ModelCaps: c.ModelCaps, CredentialCaps: c.CredentialCaps,
		TargetCaps: c.TargetCaps, ClientCaps: c.ClientCaps,
		DefaultProviderCap:   c.DefaultProviderCap,
		DefaultModelCap:      c.DefaultModelCap,
		DefaultCredentialCap: c.DefaultCredentialCap,
		DefaultClientCap:     c.DefaultClientCap,
		MaxQueueDepth:        c.MaxQueueDepth, PerClientQueueLimit: c.PerClientQueueLimit,
		MaxQueuedTotal: c.MaxQueuedTotal, MaxPartitions: c.MaxPartitions,
		AgingStep: c.AgingStep, TombstoneTTL: c.TombstoneTTL,
		RetryPercent: c.RetryPercent, RetryMinFloor: c.RetryMinFloor,
		MaxDeadlineAhead: c.MaxDeadlineAhead,
	}
}

// canonical normalizes nil maps to empty maps so equivalent limit sets have
// identical serialized fingerprints.
func (p PolicySnapshot) canonical() PolicySnapshot {
	out := p
	if out.ProviderCaps == nil {
		out.ProviderCaps = map[string]int{}
	}
	if out.AccountCaps == nil {
		out.AccountCaps = map[AccountScope]int{}
	}
	if out.ModelCaps == nil {
		out.ModelCaps = map[ModelScope]int{}
	}
	if out.CredentialCaps == nil {
		out.CredentialCaps = map[CredentialScope]int{}
	}
	if out.TargetCaps == nil {
		out.TargetCaps = map[string]int{}
	}
	if out.ClientCaps == nil {
		out.ClientCaps = map[string]int{}
	}
	return out
}

// PolicyFingerprint hashes the canonical snapshot image (SHA-256 hex of
// the deterministically-marshaled limits: Go sorts map keys, scope keys
// render through their unambiguous MarshalText, durations are integer
// nanoseconds). It names the limit set, never the revision or epoch.
func PolicyFingerprint(p PolicySnapshot) string {
	raw, err := json.Marshal(p.canonical())
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ValidatePolicy checks the whole image fail-closed and returns a stable,
// sorted list of violations. It does not mutate the snapshot or engine.
func ValidatePolicy(p PolicySnapshot) []string {
	var bad []string
	if p.GatewayCapacity <= 0 {
		bad = append(bad, "gateway_capacity: must be positive")
	}
	if p.ForegroundReserve < 0 {
		bad = append(bad, "foreground_reserve: must be non-negative")
	} else if p.GatewayCapacity > 0 && p.ForegroundReserve > p.GatewayCapacity {
		bad = append(bad, "foreground_reserve: exceeds gateway_capacity")
	}
	if p.MaxConcurrentBackground < 0 {
		bad = append(bad, "max_concurrent_background: must be non-negative")
	}
	if p.DefaultProviderCap < 0 {
		bad = append(bad, "default_provider_cap: must be non-negative")
	}
	if p.DefaultModelCap < 0 {
		bad = append(bad, "default_model_cap: must be non-negative")
	}
	if p.DefaultCredentialCap < 0 {
		bad = append(bad, "default_credential_cap: must be non-negative")
	}
	if p.DefaultClientCap < 0 {
		bad = append(bad, "default_client_cap: must be non-negative")
	}
	for k, v := range p.ProviderCaps {
		if k == "" {
			bad = append(bad, "provider_caps: empty provider id")
		}
		if v < 0 {
			bad = append(bad, "provider_caps["+sanitizeReason(k)+"]: must be non-negative")
		}
	}
	for k, v := range p.AccountCaps {
		if k.Provider == "" || k.Account == "" {
			bad = append(bad, "account_caps: scope needs provider and account")
		}
		if v < 0 {
			bad = append(bad, "account_caps: must be non-negative")
		}
	}
	for k, v := range p.ModelCaps {
		if k.Provider == "" || k.Account == "" || k.Model == "" {
			bad = append(bad, "model_caps: scope needs provider, account, and model")
		}
		if v < 0 {
			bad = append(bad, "model_caps: must be non-negative")
		}
	}
	for k, v := range p.CredentialCaps {
		if k.Provider == "" || k.Account == "" || k.CredentialID == "" {
			bad = append(bad, "credential_caps: scope needs provider, account, and credential_id")
		}
		if v < 0 {
			bad = append(bad, "credential_caps: must be non-negative")
		}
	}
	for k, v := range p.TargetCaps {
		if k == "" {
			bad = append(bad, "target_caps: empty target id")
		}
		if v < 0 {
			bad = append(bad, "target_caps["+sanitizeReason(k)+"]: must be non-negative")
		}
	}
	for k, v := range p.ClientCaps {
		if k == "" {
			bad = append(bad, "client_caps: empty client id")
		}
		if v < 0 {
			bad = append(bad, "client_caps["+sanitizeReason(k)+"]: must be non-negative")
		}
	}
	if p.RetryPercent <= 0 || p.RetryPercent > 100 {
		bad = append(bad, "retry_percent: must be in (0,100]")
	}
	if p.RetryMinFloor < 0 {
		bad = append(bad, "retry_min_floor: must be non-negative")
	}
	if p.MaxQueueDepth <= 0 {
		bad = append(bad, "max_queue_depth: must be positive")
	}
	if p.PerClientQueueLimit <= 0 {
		bad = append(bad, "per_client_queue_limit: must be positive")
	}
	if p.MaxQueuedTotal <= 0 {
		bad = append(bad, "max_queued_total: must be positive")
	}
	if p.MaxPartitions <= 0 {
		bad = append(bad, "max_partitions: must be positive")
	}
	if p.AgingStep <= 0 {
		bad = append(bad, "aging_step: must be positive")
	}
	if p.TombstoneTTL <= 0 {
		bad = append(bad, "tombstone_ttl: must be positive")
	}
	if p.MaxDeadlineAhead <= 0 {
		bad = append(bad, "max_deadline_ahead: must be positive")
	}
	sort.Strings(bad)
	return bad
}
