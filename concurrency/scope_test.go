package concurrency

// Slice: scope-keys — composite scope identities, credential limits, and
// provider-scoped retry (GO-DISC-02, rereview 3.2).
//
// Account, model, and credential counters are keyed by composite structs
// (AccountScope, ModelScope, CredentialScope), never by flat strings, so
// identical names under different providers cannot collide. CredentialID
// is an opaque capacity-bucket name carrying no secret material: key
// rotation keeps the CredentialID fixed, so the bucket and its limit
// survive rotation. Retry budgets are enforced provider-scoped only;
// the gateway-wide retry count remains as observability.

import (
	"fmt"
	"testing"
	"time"
)

var scopeTestSeq int

// scopeIdentity builds a unique foreground identity for one acquire.
// Logical IDs are unique per call so idempotency replay never masks a
// second admission; PolicyGeneration 1 matches a fresh engine.
func scopeIdentity(provider, account, model, cred, kind string) RequestIdentity {
	scopeTestSeq++
	n := scopeTestSeq
	return RequestIdentity{
		LogicalRequestID: fmt.Sprintf("scope-lr-%d", n),
		AttemptID:        fmt.Sprintf("scope-a-%d", n),
		AttemptKind:      kind,
		ClientID:         "scope-client",
		ProviderID:       provider,
		AccountID:        account,
		Environment:      "prod",
		ModelID:          model,
		CredentialID:     cred,
		TargetID:         "scope-target",
		WorkloadClass:    WorkloadForeground,
		PolicyGeneration: 1,
	}
}

func mustAdmit(t *testing.T, eng *Engine, id RequestIdentity) AcquireResult {
	t.Helper()
	r := eng.Acquire(id, time.Minute)
	if r.Decision != "admitted" {
		t.Fatalf("acquire %+v = %+v, want admitted", id, r)
	}
	return r
}

// TestScopeCollisionMatrix: two providers with identical account and model
// names occupy independent buckets; delimiter-hostile names do not merge.
func TestScopeCollisionMatrix(t *testing.T) {
	eng := NewEngine(Config{
		GatewayCapacity: 64, DefaultProviderCap: 64,
		AccountCaps: map[AccountScope]int{
			{Provider: "p1", Account: "acct"}:  1,
			{Provider: "p2", Account: "acct"}:  1,
			{Provider: "p1", Account: "x|y:z"}: 1,
		},
		ModelCaps: map[ModelScope]int{
			{Provider: "p1", Account: "acct", Model: "m"}: 1,
			{Provider: "p2", Account: "acct", Model: "m"}: 1,
		},
	}, nil)

	a1 := mustAdmit(t, eng, scopeIdentity("p1", "acct", "m", "", AttemptInitial))
	// Identical account/model names on another provider: no collision.
	b1 := mustAdmit(t, eng, scopeIdentity("p2", "acct", "m", "", AttemptInitial))
	// Delimiter-hostile account name: independent bucket, enforced locally.
	d1 := mustAdmit(t, eng, scopeIdentity("p1", "x|y:z", "m", "", AttemptInitial))

	cap := eng.GetCapacity()
	if got := cap.ByAccount[AccountScope{Provider: "p1", Account: "acct"}]; got != 1 {
		t.Fatalf("ByAccount[p1/acct] = %d, want 1 (%+v)", got, cap.ByAccount)
	}
	if got := cap.ByAccount[AccountScope{Provider: "p2", Account: "acct"}]; got != 1 {
		t.Fatalf("ByAccount[p2/acct] = %d, want 1 (%+v)", got, cap.ByAccount)
	}
	if got := cap.ByAccount[AccountScope{Provider: "p1", Account: "x|y:z"}]; got != 1 {
		t.Fatalf("ByAccount[p1/x|y:z] = %d, want 1 (%+v)", got, cap.ByAccount)
	}
	if got := cap.ByModel[ModelScope{Provider: "p1", Account: "acct", Model: "m"}]; got != 1 {
		t.Fatalf("ByModel[p1/acct/m] = %d, want 1", got)
	}
	if got := cap.ByModel[ModelScope{Provider: "p2", Account: "acct", Model: "m"}]; got != 1 {
		t.Fatalf("ByModel[p2/acct/m] = %d, want 1", got)
	}

	// Same provider+account exhausted: shaped as queue pressure, not admission.
	dup := eng.Acquire(scopeIdentity("p1", "acct", "other-model", "", AttemptInitial), time.Minute)
	if dup.Decision != "queued" || dup.Reason != ErrCapacity {
		t.Fatalf("over-cap same-scope acquire = %+v, want queued/CAPACITY_EXHAUSTED", dup)
	}

	for _, r := range []AcquireResult{a1, b1, d1} {
		if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
}

// TestSharedUpstreamAccountCommonLimit: routes with different models and
// clients but one upstream (provider, account) share the account limit.
func TestSharedUpstreamAccountCommonLimit(t *testing.T) {
	eng := NewEngine(Config{
		GatewayCapacity: 64, DefaultProviderCap: 64,
		AccountCaps: map[AccountScope]int{
			{Provider: "p", Account: "shared-acct"}: 2,
		},
	}, nil)

	mk := func(model, client string) RequestIdentity {
		id := scopeIdentity("p", "shared-acct", model, "", AttemptInitial)
		id.ClientID = client
		return id
	}
	r1 := mustAdmit(t, eng, mk("m-1", "c-1"))
	r2 := mustAdmit(t, eng, mk("m-2", "c-2"))
	// Third route on the same upstream account: not admitted.
	r3 := eng.Acquire(mk("m-3", "c-3"), time.Minute)
	if r3.Decision != "queued" || r3.Reason != ErrCapacity {
		t.Fatalf("third route on shared account = %+v, want queued/CAPACITY_EXHAUSTED", r3)
	}
	if got := eng.GetCapacity().ByAccount[AccountScope{Provider: "p", Account: "shared-acct"}]; got != 2 {
		t.Fatalf("ByAccount[p/shared-acct] = %d, want 2", got)
	}

	// Releasing one route frees the shared slot and promotes the waiter.
	if err := eng.Release(r1.ReservationID, r1.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("release: %v", err)
	}
	_ = r2
	if q := eng.GetQueueState(); len(q.Providers["p"]) != 0 {
		t.Fatalf("waiter not promoted after release: %+v", q)
	}
	if got := eng.GetCapacity().ByAccount[AccountScope{Provider: "p", Account: "shared-acct"}]; got != 2 {
		t.Fatalf("ByAccount after promote = %d, want 2", got)
	}
	if err := eng.Release(r2.ReservationID, r2.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("release r2: %v", err)
	}
}

// TestCredentialRotationPreservesScope: the credential bucket is keyed by
// the opaque CredentialID, not by secret material (which never enters the
// authority). Rotation — same CredentialID, new secrets — shares the
// bucket; a different CredentialID is a separate bucket.
func TestCredentialRotationPreservesScope(t *testing.T) {
	credA := CredentialScope{Provider: "p", Account: "acct", CredentialID: "cred-a"}
	eng := NewEngine(Config{
		GatewayCapacity: 64, DefaultProviderCap: 64,
		CredentialCaps: map[CredentialScope]int{credA: 1},
	}, nil)

	r1 := mustAdmit(t, eng, scopeIdentity("p", "acct", "m", "cred-a", AttemptInitial))
	// Post-rotation acquire (new secrets outside the authority, same opaque
	// bucket): shares the limit, so it is not admitted while held.
	rotated := eng.Acquire(scopeIdentity("p", "acct", "m", "cred-a", AttemptInitial), time.Minute)
	if rotated.Decision != "queued" || rotated.Reason != ErrCapacity {
		t.Fatalf("rotated same-bucket acquire = %+v, want queued/CAPACITY_EXHAUSTED", rotated)
	}
	if got := eng.GetCapacity().ByCredential[credA]; got != 1 {
		t.Fatalf("ByCredential[cred-a] = %d, want 1", got)
	}
	obs, werr := eng.Observe(r1.ReservationID)
	if werr != nil || obs.ScopeActive["credential"] != 1 {
		t.Fatalf("observe credential scope = %+v %v, want 1", obs, werr)
	}

	// A different credential slot under the same account is independent.
	rB := mustAdmit(t, eng, scopeIdentity("p", "acct", "m", "cred-b", AttemptInitial))
	// Untracked (empty CredentialID) requests bypass the credential scope.
	rFree := mustAdmit(t, eng, scopeIdentity("p", "acct", "m", "", AttemptInitial))

	if err := eng.Release(r1.ReservationID, r1.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("release: %v", err)
	}
	// The rotated waiter promotes into the freed bucket; the bucket still
	// reports exactly one holder.
	if q := eng.GetQueueState(); len(q.Providers["p"]) != 0 {
		t.Fatalf("rotated waiter not promoted: %+v", q)
	}
	if got := eng.GetCapacity().ByCredential[credA]; got != 1 {
		t.Fatalf("ByCredential[cred-a] after promote = %d, want 1", got)
	}
	for _, r := range []AcquireResult{rB, rFree} {
		if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
}

// TestCredentialRotationCannotResetSharedAccountCapacity combines account
// and credential scopes: the per-credential ceiling has spare room, but an
// in-flight old-version request still occupies the shared provider account's
// only slot after credential rotation.
func TestCredentialRotationCannotResetSharedAccountCapacity(t *testing.T) {
	cred := CredentialScope{Provider: "p", Account: "acct", CredentialID: "cred-a"}
	account := AccountScope{Provider: "p", Account: "acct"}
	eng := NewEngine(Config{
		GatewayCapacity: 64, DefaultProviderCap: 64,
		AccountCaps:    map[AccountScope]int{account: 1},
		CredentialCaps: map[CredentialScope]int{cred: 2},
	}, nil)

	oldVersion := mustAdmit(t, eng,
		scopeIdentity("p", "acct", "m", "cred-a", AttemptInitial))
	newVersion := eng.Acquire(
		scopeIdentity("p", "acct", "m", "cred-a", AttemptInitial), time.Minute)
	if newVersion.Decision != "queued" || newVersion.Reason != ErrCapacity {
		t.Fatalf("post-rotation acquire = %+v, want queued by account cap", newVersion)
	}
	if got := eng.GetCapacity().ByAccount[account]; got != 1 {
		t.Fatalf("ByAccount[p/acct] = %d while old version is active, want 1", got)
	}
	if got := eng.GetCapacity().ByCredential[cred]; got != 1 {
		t.Fatalf("ByCredential[p/acct/cred-a] = %d, want only old version", got)
	}

	if err := eng.Release(oldVersion.ReservationID, oldVersion.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("release old-version request: %v", err)
	}
	if q := eng.GetQueueState(); len(q.Providers["p"]) != 0 {
		t.Fatalf("post-rotation request was not promoted after account slot freed: %+v", q)
	}
	if got := eng.GetCapacity().ByAccount[account]; got != 1 {
		t.Fatalf("ByAccount[p/acct] after promotion = %d, want 1", got)
	}
	if got := eng.GetCapacity().ByCredential[cred]; got != 1 {
		t.Fatalf("ByCredential[p/acct/cred-a] after promotion = %d, want 1", got)
	}
}

// TestProviderScopedRetryIndependence: retry budgets bind one provider.
// Exhausting provider A's budget rejects further A retries with
// RETRY_BUDGET_EXHAUSTED while provider B retries still admit — even when
// gateway-wide retry pressure exceeds the old gateway-wide gate — and the
// gateway retry count remains visible in GetCapacity.
func TestProviderScopedRetryIndependence(t *testing.T) {
	eng := NewEngine(Config{
		GatewayCapacity: 64, DefaultProviderCap: 64,
		RetryPercent: 20, RetryMinFloor: 1,
	}, nil)

	mustAdmit(t, eng, scopeIdentity("prov-a", "acct", "m", "", AttemptInitial))
	ra1 := mustAdmit(t, eng, scopeIdentity("prov-a", "acct", "m", "", AttemptRetry))
	// Provider A budget: cap(actives=2) = max(20%*2, 1) = 1, one held.
	ra2 := eng.Acquire(scopeIdentity("prov-a", "acct", "m", "", AttemptRetry), time.Minute)
	if ra2.Decision != "rejected" || ra2.Reason != ErrRetryBudget {
		t.Fatalf("over-budget provider-A retry = %+v, want rejected/RETRY_BUDGET_EXHAUSTED", ra2)
	}

	mustAdmit(t, eng, scopeIdentity("prov-b", "acct", "m", "", AttemptInitial))
	// Gateway holds 1 retry with gateway actives at 3; the old gateway-wide
	// gate (cap = max(20%*3, 1) = 1) would reject this. Provider B has its
	// own budget, so it admits.
	rb1 := eng.Acquire(scopeIdentity("prov-b", "acct", "m", "", AttemptRetry), time.Minute)
	if rb1.Decision != "admitted" {
		t.Fatalf("provider-B retry under gateway pressure = %+v, want admitted", rb1)
	}

	cap := eng.GetCapacity()
	if cap.RetryHeldGateway != 2 {
		t.Fatalf("RetryHeldGateway = %d, want 2 (observability kept)", cap.RetryHeldGateway)
	}
	if cap.RetryHeldProvider["prov-a"] != 1 || cap.RetryHeldProvider["prov-b"] != 1 {
		t.Fatalf("RetryHeldProvider = %+v, want 1 each", cap.RetryHeldProvider)
	}

	for _, r := range []AcquireResult{ra1, rb1} {
		if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
	if got := eng.GetCapacity().RetryHeldGateway; got != 0 {
		t.Fatalf("RetryHeldGateway after release = %d, want 0", got)
	}
}
