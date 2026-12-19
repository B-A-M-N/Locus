package concurrency

// Slice: atomic policy transaction (PreparePolicy / ActivatePolicy).
// Prepare validates a full limits snapshot with the active policy
// untouched; Activate installs only on an expected-revision match
// (otherwise STALE_GENERATION, consuming nothing); the installed
// revision and canonical fingerprint are exposed and stable.

import (
	"encoding/json"
	"testing"
	"time"
)

// fullTestPolicy mirrors the installed effective config of testEngine:
// GatewayCapacity 4, ForegroundReserve 1, DefaultProviderCap 4,
// MaxQueueDepth 8, PerClientQueueLimit 2, and the withDefaults fill-ins.
func fullTestPolicy() PolicySnapshot {
	return PolicySnapshot{
		GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap:  4,
		MaxQueueDepth:       8,
		PerClientQueueLimit: 2,
		MaxQueuedTotal:      1024,
		MaxPartitions:       64,
		AgingStep:           30 * time.Second,
		TombstoneTTL:        5 * time.Minute,
		RetryPercent:        20,
		RetryMinFloor:       3,
		MaxDeadlineAhead:    10 * time.Minute,
	}
}

func acquireWithGen(t *testing.T, eng *Engine, provider, lr, attempt, idem string, policyGen ...uint64) AcquireResult {
	t.Helper()
	id := baseID(provider)
	id.LogicalRequestID = lr
	id.AttemptID = attempt
	id.IdempotencyKey = idem
	id.PolicyGeneration = 1
	if len(policyGen) > 0 {
		id.PolicyGeneration = policyGen[0]
	}
	return eng.Acquire(id, time.Minute)
}

func TestPrepareInvalidLeavesOldLimitsEnforced(t *testing.T) {
	eng, _ := testEngine()
	rev0, fp0 := eng.PolicyInfo()
	if rev0 != 1 || fp0 == "" {
		t.Fatalf("initial policy = (%d, %q)", rev0, fp0)
	}

	bad := fullTestPolicy()
	bad.GatewayCapacity = 0
	fp, violations, werr := eng.PreparePolicy(bad)
	if werr == nil || werr.Code != ErrInvalidRequest {
		t.Fatalf("prepare invalid = %v, want INVALID_REQUEST", werr)
	}
	if len(violations) == 0 {
		t.Fatal("prepare invalid returned no violations")
	}
	if fp == "" {
		t.Fatal("prepare invalid returned no fingerprint")
	}

	// Active policy untouched: revision, fingerprint, and limits.
	if rev, fpNow := eng.PolicyInfo(); rev != rev0 || fpNow != fp0 {
		t.Fatalf("prepare moved installed policy: (%d,%q) want (%d,%q)", rev, fpNow, rev0, fp0)
	}
	if got := eng.GetCapacity().GatewayCapacity; got != 4 {
		t.Fatalf("installed gateway capacity = %d, want 4", got)
	}

	// Old limits still gate: 4 concurrent admit, the 5th queues.
	var held []AcquireResult
	for i := 0; i < 4; i++ {
		r := acquireWithGen(t, eng, "p1", "lr-old-"+string(rune('a'+i)), "a-old", "k-old")
		if r.Decision != "admitted" {
			t.Fatalf("old-limit acquire %d = %+v", i, r)
		}
		held = append(held, r)
	}
	over := acquireWithGen(t, eng, "p1", "lr-old-over", "a-over", "k-over")
	if over.Decision != "queued" {
		t.Fatalf("over old limit = %+v, want queued", over)
	}
	for _, r := range held {
		if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
			t.Fatal(err)
		}
	}
}

func TestActivateStaleFailsOldLimitsEnforced(t *testing.T) {
	eng, _ := testEngine()
	rev0, fp0 := eng.PolicyInfo()

	tight := fullTestPolicy()
	tight.GatewayCapacity = 1
	if _, werr := eng.ActivatePolicy(rev0+999, tight); werr == nil || werr.Code != ErrStaleGeneration {
		t.Fatalf("stale activate = %v, want STALE_GENERATION", werr)
	}

	// Nothing moved and nothing consumed: the new limit is not enforced.
	if rev, fpNow := eng.PolicyInfo(); rev != rev0 || fpNow != fp0 {
		t.Fatalf("stale activate moved policy: (%d,%q) want (%d,%q)", rev, fpNow, rev0, fp0)
	}
	a := acquireWithGen(t, eng, "p1", "lr-s1", "a-s1", "k-s1")
	b := acquireWithGen(t, eng, "p1", "lr-s2", "a-s2", "k-s2")
	if a.Decision != "admitted" || b.Decision != "admitted" {
		t.Fatalf("old limits not enforced after stale: %+v %+v", a, b)
	}
	for _, r := range []AcquireResult{a, b} {
		if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
			t.Fatal(err)
		}
	}
}

func TestActivateCorrectEnforcesNewLimits(t *testing.T) {
	eng, _ := testEngine()

	tight := fullTestPolicy()
	tight.GatewayCapacity = 1
	tight.AccountCaps = map[AccountScope]int{{Provider: "p1", Account: "acct-1"}: 1}
	prepFP, violations, werr := eng.PreparePolicy(tight)
	if werr != nil || len(violations) != 0 {
		t.Fatalf("prepare tight = %v %v", violations, werr)
	}

	res, werr := eng.ActivatePolicy(1, tight)
	if werr != nil {
		t.Fatalf("activate = %v", werr)
	}
	if res.Revision != 2 {
		t.Fatalf("new revision = %d, want 2", res.Revision)
	}
	if res.Fingerprint != prepFP {
		t.Fatalf("installed fingerprint %q != prepared %q", res.Fingerprint, prepFP)
	}
	if eng.Epoch() != 1 {
		t.Fatalf("policy activation moved epoch to %d", eng.Epoch())
	}
	if rev, fpNow := eng.PolicyInfo(); rev != 2 || fpNow != prepFP {
		t.Fatalf("policy info = (%d,%q), want (2,%q)", rev, fpNow, prepFP)
	}
	if got := eng.GetCapacity().PolicyFingerprint; got != prepFP {
		t.Fatalf("capacity fingerprint = %q, want %q", got, prepFP)
	}
	if got := eng.GetHealth().PolicyFingerprint; got != prepFP {
		t.Fatalf("health fingerprint = %q, want %q", got, prepFP)
	}

	// Old-policy callers are stale, never queued.
	stale := acquireWithGen(t, eng, "p1", "lr-stale", "a-stale", "k-stale", 1)
	if stale.Decision != "rejected" || stale.Reason != ErrStaleGeneration {
		t.Fatalf("stale policy acquire = %+v", stale)
	}

	// New limits gate: one admits, the second queues on gateway cap.
	first := acquireWithGen(t, eng, "p1", "lr-n1", "a-n1", "k-n1", 2)
	if first.Decision != "admitted" || first.PolicyRevision != 2 {
		t.Fatalf("new-limit first = %+v", first)
	}
	second := acquireWithGen(t, eng, "p1", "lr-n2", "a-n2", "k-n2", 2)
	if second.Decision != "queued" {
		t.Fatalf("new-limit second = %+v, want queued", second)
	}
	if err := eng.Release(first.ReservationID, first.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}

	// The consumed revision is now stale for CAS.
	if _, werr := eng.ActivatePolicy(1, tight); werr == nil || werr.Code != ErrStaleGeneration {
		t.Fatalf("replayed activate = %v, want STALE_GENERATION", werr)
	}

	// Invalid snapshots never install, even against the right revision.
	bad := fullTestPolicy()
	bad.RetryPercent = 0
	if res, werr := eng.ActivatePolicy(2, bad); werr == nil || werr.Code != ErrInvalidRequest || len(res.Violations) == 0 {
		t.Fatalf("invalid activate = %+v %v, want INVALID_REQUEST with violations", res, werr)
	}
	if rev, _ := eng.PolicyInfo(); rev != 2 {
		t.Fatalf("invalid activate moved revision to %d", rev)
	}
}

func TestAccountLimitContractionPreservesActiveReservations(t *testing.T) {
	eng, _ := testEngine()
	account := AccountScope{Provider: "p1", Account: "acct-1"}
	initial := fullTestPolicy()
	initial.AccountCaps = map[AccountScope]int{account: 2}
	if _, violations, werr := eng.PreparePolicy(initial); werr != nil || len(violations) != 0 {
		t.Fatalf("prepare initial account cap = %v %v", violations, werr)
	}
	if _, werr := eng.ActivatePolicy(1, initial); werr != nil {
		t.Fatalf("activate initial account cap = %v", werr)
	}

	firstID := scopeIdentity("p1", "acct-1", "model-a", "", AttemptInitial)
	firstID.PolicyGeneration = 2
	first := eng.Acquire(firstID, time.Minute)
	secondID := scopeIdentity("p1", "acct-1", "model-b", "", AttemptInitial)
	secondID.PolicyGeneration = 2
	second := eng.Acquire(secondID, time.Minute)
	if first.Decision != "admitted" || second.Decision != "admitted" {
		t.Fatalf("initial account reservations = %+v %+v", first, second)
	}

	contracted := fullTestPolicy()
	contracted.AccountCaps = map[AccountScope]int{account: 1}
	if _, violations, werr := eng.PreparePolicy(contracted); werr != nil || len(violations) != 0 {
		t.Fatalf("prepare contracted account cap = %v %v", violations, werr)
	}
	if _, werr := eng.ActivatePolicy(2, contracted); werr != nil {
		t.Fatalf("activate contracted account cap = %v", werr)
	}
	if got := eng.GetCapacity().ByAccount[account]; got != 2 {
		t.Fatalf("live account count after contraction = %d, want 2", got)
	}

	probeID := scopeIdentity("p1", "acct-1", "model-c", "", AttemptInitial)
	probeID.PolicyGeneration = 3
	if vote := eng.PreviewAcquire(probeID); vote.Decision != "queued" || vote.Reason != ErrCapacity {
		t.Fatalf("preview after contraction = %+v, want queued by account cap", vote)
	}
	if got := eng.GetCapacity().ByAccount[account]; got != 2 {
		t.Fatalf("preview changed live account count = %d, want 2", got)
	}

	for _, reservation := range []AcquireResult{first, second} {
		if err := eng.Release(reservation.ReservationID, reservation.Epoch, OutcomeSucceeded); err != nil {
			t.Fatalf("release after contraction: %v", err)
		}
	}
	if got := eng.GetCapacity().ByAccount[account]; got != 0 {
		t.Fatalf("account count after releases = %d, want 0", got)
	}
	if vote := eng.PreviewAcquire(probeID); vote.Decision != "admitted" {
		t.Fatalf("preview with contracted headroom = %+v, want admitted", vote)
	}
}

func TestPolicyFingerprintStable(t *testing.T) {
	a := fullTestPolicy()
	b := fullTestPolicy()
	// Nil-vs-empty construction must not perturb the hash.
	b.ProviderCaps = map[string]int{}
	b.AccountCaps = map[AccountScope]int{}
	b.ModelCaps = map[ModelScope]int{}
	b.CredentialCaps = map[CredentialScope]int{}
	b.TargetCaps = map[string]int{}
	b.ClientCaps = map[string]int{}
	if fa, fb := PolicyFingerprint(a), PolicyFingerprint(b); fa == "" || fa != fb {
		t.Fatalf("identical snapshots hash differently: %q vs %q", fa, fb)
	}
	// Scope content participates: same entries, distinct map values.
	c := fullTestPolicy()
	c.ProviderCaps = map[string]int{"p1": 2, "p2": 3}
	d := fullTestPolicy()
	d.ProviderCaps = map[string]int{"p2": 3, "p1": 2}
	if fc, fd := PolicyFingerprint(c), PolicyFingerprint(d); fc != fd {
		t.Fatalf("scope order perturbed hash: %q vs %q", fc, fd)
	}
	// Any limit change changes the hash.
	e := fullTestPolicy()
	e.GatewayCapacity = 5
	if fa, fe := PolicyFingerprint(a), PolicyFingerprint(e); fa == fe {
		t.Fatal("different snapshots share a fingerprint")
	}
	if len(PolicyFingerprint(a)) != 64 {
		t.Fatalf("fingerprint = %q, want 64 hex chars", PolicyFingerprint(a))
	}
}

func snapWireMap(t *testing.T, p PolicySnapshot) map[string]any {
	t.Helper()
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestServerDispatchPolicyTransaction(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)

	// Worker peer: both ops fail closed with PEER_DENIED.
	_, wsock := startDispatchServer(t, eng, ServerConfig{OperatorUIDs: []uint32{dispatchNonOperator()}})
	tight := fullTestPolicy()
	tight.GatewayCapacity = 1
	if r := roundTrip(t, wsock, &Envelope{V: 1, Op: OpPreparePolicy, ID: "pp-w",
		Body: map[string]any{"policy": snapWireMap(t, tight)}}); mustCode(t, r) != ErrPeerDenied {
		t.Fatalf("worker PreparePolicy = %s, want %s", r.Error.Code, ErrPeerDenied)
	}
	if r := roundTrip(t, wsock, &Envelope{V: 1, Op: OpActivatePolicy, ID: "pa-w",
		Body: map[string]any{"expected_revision": 1, "policy": snapWireMap(t, tight)}}); mustCode(t, r) != ErrPeerDenied {
		t.Fatalf("worker ActivatePolicy = %s, want %s", r.Error.Code, ErrPeerDenied)
	}

	// Operator peer.
	_, osock := startDispatchServer(t, eng, ServerConfig{AllowInferredOperators: true})

	// Prepare of a valid snapshot: ok, current revision, stable fingerprint.
	prep := roundTrip(t, osock, &Envelope{V: 1, Op: OpPreparePolicy, ID: "pp-1",
		Body: map[string]any{"policy": snapWireMap(t, tight)}})
	if !prep.Ok || prep.Body["valid"] != true {
		t.Fatalf("prepare valid = %+v", prep)
	}
	prepFP, _ := prep.Body["fingerprint"].(string)
	if prepFP == "" {
		t.Fatalf("prepare fingerprint missing: %+v", prep.Body)
	}
	if prep.Body["policy_revision"] != float64(1) {
		t.Fatalf("prepare revision = %v, want 1", prep.Body["policy_revision"])
	}

	// Prepare of an invalid snapshot: INVALID_REQUEST with violations,
	// and the installed policy is untouched.
	bad := fullTestPolicy()
	bad.GatewayCapacity = 0
	badPrep := roundTrip(t, osock, &Envelope{V: 1, Op: OpPreparePolicy, ID: "pp-2",
		Body: map[string]any{"policy": snapWireMap(t, bad)}})
	if mustCode(t, badPrep) != ErrInvalidRequest {
		t.Fatalf("prepare invalid code = %s", badPrep.Error.Code)
	}
	if _, ok := badPrep.Body["violations"]; !ok {
		t.Fatalf("prepare invalid carries no violations: %+v", badPrep.Body)
	}
	if rev, _ := eng.PolicyInfo(); rev != 1 {
		t.Fatalf("invalid prepare moved revision to %d", rev)
	}

	// Stale activate: STALE_GENERATION, old limits still enforced.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpActivatePolicy, ID: "pa-1",
		Body: map[string]any{"expected_revision": 999, "policy": snapWireMap(t, tight)}}); mustCode(t, r) != ErrStaleGeneration {
		t.Fatalf("stale activate = %s, want %s", r.Error.Code, ErrStaleGeneration)
	}
	if rev, _ := eng.PolicyInfo(); rev != 1 {
		t.Fatalf("stale activate moved revision to %d", rev)
	}

	// Correct activate: installs revision 2 with the prepared fingerprint.
	act := roundTrip(t, osock, &Envelope{V: 1, Op: OpActivatePolicy, ID: "pa-2",
		Body: map[string]any{"expected_revision": 1, "policy": snapWireMap(t, tight)}})
	if !act.Ok {
		t.Fatalf("activate = %+v", act)
	}
	if act.Body["policy_revision"] != float64(2) {
		t.Fatalf("installed revision = %v, want 2", act.Body["policy_revision"])
	}
	if act.Body["fingerprint"] != prepFP {
		t.Fatalf("installed fingerprint = %v, want %v", act.Body["fingerprint"], prepFP)
	}

	// The new limit gates over the socket: stale-generation callers are
	// rejected, current-generation callers admit up to the new cap.
	staleAcq := roundTrip(t, osock, &Envelope{V: 1, Op: OpAcquire, ID: "pa-3",
		Body: body(t, acquireID("p1", "lr-sock-stale", "a-stale", "idem-stale"), map[string]any{"lease_ttl_ms": 60000})})
	if !staleAcq.Ok || staleAcq.Body["decision"] != "rejected" || staleAcq.Body["reason"] != ErrStaleGeneration {
		t.Fatalf("stale-gen acquire = %+v", staleAcq)
	}
	cur := acquireID("p1", "lr-sock-cur", "a-cur", "idem-cur")
	cur.PolicyGeneration = 2
	first := roundTrip(t, osock, &Envelope{V: 1, Op: OpAcquire, ID: "pa-4",
		Body: body(t, cur, map[string]any{"lease_ttl_ms": 60000})})
	if !first.Ok || first.Body["decision"] != "admitted" {
		t.Fatalf("new-limit first acquire = %+v", first)
	}

	// Malformed bodies are INVALID_REQUEST, never a policy verdict.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpPreparePolicy, ID: "pp-3"}); mustCode(t, r) != ErrInvalidRequest {
		t.Fatalf("missing snapshot code = %s, want %s", r.Error.Code, ErrInvalidRequest)
	}
}
