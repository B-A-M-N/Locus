package concurrency

// Slice: scope-default ceilings (C-1).
//
// Client, credential, and model scopes enforce the gateway's configured
// defaults where no explicit scoped entry exists; an explicit entry
// always wins. Zero disables the default (untracked scope, pre-slice
// behavior). The acceptance shape: one client, multiple credentials,
// multiple models — physical limits must agree with the gateway config.

import (
	"strconv"
	"testing"
	"time"
)

// defaultIdentity builds a foreground identity with explicit client,
// model, and credential. Logical IDs stay unique so idempotency replay
// never masks a second admission.
func defaultIdentity(client, model, cred string) RequestIdentity {
	scopeTestSeq++
	return RequestIdentity{
		LogicalRequestID: "def-lr-" + strconv.Itoa(scopeTestSeq),
		AttemptID:        "def-a-" + strconv.Itoa(scopeTestSeq),
		AttemptKind:      AttemptInitial,
		ClientID:         client,
		ProviderID:       "p1",
		AccountID:        "acct",
		Environment:      "prod",
		ModelID:          model,
		CredentialID:     cred,
		TargetID:         "scope-target",
		WorkloadClass:    WorkloadForeground,
		PolicyGeneration: 1,
	}
}

// defaultIdentityN is defaultIdentity with a unique logical pair.
func defaultIdentityN(client, model, cred string) RequestIdentity {
	return defaultIdentity(client, model, cred)
}

// TestScopeDefaultCapsEnforced: defaults bind scopes with no explicit
// entry, while unrelated scopes keep serving.
func TestScopeDefaultCapsEnforced(t *testing.T) {
	eng := NewEngine(Config{
		GatewayCapacity: 64, DefaultProviderCap: 64,
		DefaultClientCap: 2, DefaultModelCap: 1, DefaultCredentialCap: 1,
	}, nil)

	mustAdmit(t, eng, defaultIdentityN("c1", "m1", "k1"))
	mustAdmit(t, eng, defaultIdentityN("c1", "m2", "k2"))
	// Client default (2) exhausted: a third model for c1 is not
	// admitted (queued while room exists, rejected when full).
	if r := eng.Acquire(defaultIdentityN("c1", "m3", "k3"), time.Minute); r.Decision == "admitted" {
		t.Fatalf("third c1 acquire admitted, want bounded (client default 2): %+v", r)
	}
	// Model default (1) binds m1 even for a fresh client/credential.
	if r := eng.Acquire(defaultIdentityN("c2", "m1", "k9"), time.Minute); r.Decision == "admitted" {
		t.Fatalf("second m1 acquire admitted, want bounded (model default 1): %+v", r)
	}
	// Credential default (1) binds k1 for a fresh client/model.
	if r := eng.Acquire(defaultIdentityN("c2", "m9", "k1"), time.Minute); r.Decision == "admitted" {
		t.Fatalf("second k1 acquire admitted, want bounded (credential default 1): %+v", r)
	}
	// A healthy unrelated combination still admits.
	mustAdmit(t, eng, defaultIdentityN("c2", "m9", "k9"))
}

// TestScopeExplicitOverridesDefault: an explicit scoped entry wins over
// the default; the default still binds everyone else.
func TestScopeExplicitOverridesDefault(t *testing.T) {
	eng := NewEngine(Config{
		GatewayCapacity: 64, DefaultProviderCap: 64, DefaultClientCap: 2,
		ClientCaps: map[string]int{"vip": 5},
	}, nil)

	for i := 0; i < 5; i++ {
		mustAdmit(t, eng, defaultIdentityN("vip", "m", "k"))
	}
	// Explicit 5 binds vip (default 2 did not): the sixth is not
	// admitted — it backpressures to the queue while room exists.
	if r := eng.Acquire(defaultIdentityN("vip", "m", "k"), time.Minute); r.Decision == "admitted" {
		t.Fatalf("sixth vip acquire admitted, want bounded by explicit 5: %+v", r)
	}
	mustAdmit(t, eng, defaultIdentityN("plain", "m", "k"))
	mustAdmit(t, eng, defaultIdentityN("plain", "m", "k"))
	if r := eng.Acquire(defaultIdentityN("plain", "m", "k"), time.Minute); r.Decision == "admitted" {
		t.Fatalf("third plain acquire admitted, want bounded by default 2: %+v", r)
	}
}

// TestScopeDefaultsValidationAndReporting: negative defaults are
// invalid, the fingerprint names the defaults, and GetCapacity reports
// them for operator readback.
func TestScopeDefaultsValidationAndReporting(t *testing.T) {
	bad := snapshotFromConfig(Config{GatewayCapacity: 8, DefaultModelCap: -1})
	if v := ValidatePolicy(bad); len(v) == 0 {
		t.Fatal("negative default_model_cap validated clean")
	}
	bad = snapshotFromConfig(Config{GatewayCapacity: 8, DefaultCredentialCap: -1})
	if v := ValidatePolicy(bad); len(v) == 0 {
		t.Fatal("negative default_credential_cap validated clean")
	}
	bad = snapshotFromConfig(Config{GatewayCapacity: 8, DefaultClientCap: -1})
	if v := ValidatePolicy(bad); len(v) == 0 {
		t.Fatal("negative default_client_cap validated clean")
	}
	base := snapshotFromConfig(Config{GatewayCapacity: 8, DefaultProviderCap: 8})
	changed := base
	changed.DefaultModelCap = 1
	changed.DefaultCredentialCap = 1
	changed.DefaultClientCap = 1
	if PolicyFingerprint(base) == PolicyFingerprint(changed) {
		t.Fatal("fingerprint ignores scope defaults")
	}

	eng := NewEngine(Config{
		GatewayCapacity: 8, DefaultProviderCap: 8,
		DefaultModelCap: 1, DefaultCredentialCap: 1, DefaultClientCap: 1,
	}, nil)
	cap := eng.GetCapacity()
	if cap.DefaultModelCap != 1 || cap.DefaultCredentialCap != 1 || cap.DefaultClientCap != 1 {
		t.Fatalf("GetCapacity defaults = %d/%d/%d, want 1/1/1",
			cap.DefaultModelCap, cap.DefaultCredentialCap, cap.DefaultClientCap)
	}
}

// TestScopeDefaultsActivateAndReplay: an activated policy carrying
// defaults enforces them, and WAL replay preserves them across restart.
func TestScopeDefaultsActivateAndReplay(t *testing.T) {
	clk := &manualClock{}
	cfg := Config{GatewayCapacity: 8, ForegroundReserve: 0,
		DefaultProviderCap: 8, MaxQueueDepth: 8, PerClientQueueLimit: 8}
	eng, path := attachTempLedger(t, cfg, clk.now)

	pol := fullTestPolicy()
	pol.DefaultModelCap = 1
	pol.DefaultCredentialCap = 1
	pol.DefaultClientCap = 1
	if _, _, werr, _ := eng.PreparePolicyWithOp("op-def-prep", pol); werr != nil {
		t.Fatalf("prepare = %v", werr)
	}
	if _, werr, _ := eng.ActivatePolicyWithOp("op-def-act", 1, pol); werr != nil {
		t.Fatalf("activate = %v", werr)
	}
	gen2 := func(client, model, cred string) RequestIdentity {
		id := defaultIdentityN(client, model, cred)
		id.PolicyGeneration = 2
		return id
	}
	mustAdmit(t, eng, gen2("c1", "m1", "k1"))
	// Model default 1 binds m1: the second concurrent holder is not
	// admitted (queued while room exists, rejected when full).
	if r := eng.Acquire(gen2("c2", "m1", "k2"), time.Minute); r.Decision == "admitted" {
		t.Fatalf("second m1 acquire post-activation admitted, want bounded: %+v", r)
	}

	eng2, _, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	cap := eng2.GetCapacity()
	if cap.DefaultModelCap != 1 || cap.DefaultCredentialCap != 1 || cap.DefaultClientCap != 1 {
		t.Fatalf("replayed defaults = %d/%d/%d, want 1/1/1",
			cap.DefaultModelCap, cap.DefaultCredentialCap, cap.DefaultClientCap)
	}
	restarted := defaultIdentityN("c3", "m1", "k3")
	restarted.PolicyGeneration = eng2.GetCapacity().PolicyRevision
	if r := eng2.Acquire(restarted, time.Minute); r.Decision == "admitted" {
		t.Fatalf("second m1 acquire post-restart admitted, want bounded: %+v", r)
	}
}
