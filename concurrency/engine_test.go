package concurrency

import (
	"encoding/json"
	"testing"
	"time"
)

type manualClock struct{ t time.Time }

func (c *manualClock) now() time.Time { return c.t }
func (c *manualClock) advance(d time.Duration) {
	c.t = c.t.Add(d)
}

func testEngine() (*Engine, *manualClock) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4, MaxQueueDepth: 8, PerClientQueueLimit: 2,
	}, clk.now)
	return eng, clk
}

func baseID(provider string) RequestIdentity {
	return RequestIdentity{
		LogicalRequestID: "lr-1", AttemptID: "a-1", AttemptKind: AttemptInitial,
		ClientID: "client-1", ProviderID: provider, AccountID: "acct-1",
		Environment: "prod", ModelID: "m-1", TargetID: "t-1",
		WorkloadClass: WorkloadForeground, Priority: 0,
		RuntimeGeneration: 1, PolicyGeneration: 1, IdempotencyKey: "idem-1",
	}
}

func TestAcquireReleaseHappyPath(t *testing.T) {
	eng, _ := testEngine()
	id := baseID("p1")
	r := eng.Acquire(id, time.Minute)
	if r.Decision != "admitted" || r.ReservationID == "" {
		t.Fatalf("acquire = %+v", r)
	}
	if r.Epoch != 1 {
		t.Fatalf("epoch = %d", r.Epoch)
	}
	if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("release: %v", err)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("gateway active after release = %d", got)
	}
}

func TestForegroundReserveIsGlobalWhenProviderCapIsSmaller(t *testing.T) {
	eng := NewEngine(Config{
		GatewayCapacity: 8, ForegroundReserve: 4,
		ProviderCaps:  map[string]int{"small": 2, "large": 6},
		MaxQueueDepth: 8, PerClientQueueLimit: 4,
	}, nil)
	background := baseID("small")
	background.WorkloadClass = WorkloadBackground
	background.IdempotencyKey = "small-background"
	got := eng.Acquire(background, time.Minute)
	if got.Decision != "admitted" {
		t.Fatalf("background request under provider cap smaller than global reserve = %+v, want admitted", got)
	}
	// Provider-local capacity is still enforced independently.
	second := background
	second.LogicalRequestID = "lr-small-2"
	second.AttemptID = "a-small-2"
	second.IdempotencyKey = "small-background-2"
	got = eng.Acquire(second, time.Minute)
	if got.Decision != "admitted" {
		t.Fatalf("second request within small provider cap = %+v, want admitted", got)
	}
	third := second
	third.LogicalRequestID = "lr-small-3"
	third.AttemptID = "a-small-3"
	third.IdempotencyKey = "small-background-3"
	got = eng.Acquire(third, time.Minute)
	if got.Decision != "queued" {
		t.Fatalf("request beyond small provider cap = %+v, want queued", got)
	}
	other := baseID("large")
	other.WorkloadClass = WorkloadBackground
	other.LogicalRequestID = "lr-large"
	other.AttemptID = "a-large"
	other.IdempotencyKey = "large-background"
	got = eng.Acquire(other, time.Minute)
	if got.Decision != "admitted" {
		t.Fatalf("another provider should use its own cap while global capacity remains = %+v", got)
	}
}

func TestBackgroundConcurrencyCapCountsRestoredAndLiveReservations(t *testing.T) {
	eng := NewEngine(Config{
		GatewayCapacity: 8, ForegroundReserve: 1,
		MaxConcurrentBackground: 1, DefaultProviderCap: 8,
		MaxQueueDepth: 8, PerClientQueueLimit: 4,
	}, nil)
	first := baseID("p1")
	first.WorkloadClass = WorkloadBackground
	first.IdempotencyKey = "background-cap-1"
	grant := eng.Acquire(first, time.Minute)
	if grant.Decision != "admitted" {
		t.Fatalf("first background acquire = %+v", grant)
	}
	second := first
	second.LogicalRequestID = "lr-bg-2"
	second.AttemptID = "a-bg-2"
	second.IdempotencyKey = "background-cap-2"
	queued := eng.Acquire(second, time.Minute)
	if queued.Decision != "queued" {
		t.Fatalf("background cap must queue excess work: %+v", queued)
	}
	if got := eng.GetCapacity(); got.BackgroundActive != 1 || got.MaxConcurrentBackground != 1 {
		t.Fatalf("background capacity view = %+v", got)
	}
	if err := eng.Release(grant.ReservationID, grant.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	if got := eng.GetCapacity(); got.BackgroundActive != 1 || got.QueuedTotal != 0 {
		t.Fatalf("queued background was not promoted atomically: %+v", got)
	}
}

func TestEveryOpSmoke(t *testing.T) {
	eng, clk := testEngine()
	id := baseID("p1")

	// Acquire + Observe
	r := eng.Acquire(id, time.Minute)
	obs, werr := eng.Observe(r.ReservationID)
	if werr != nil || !obs.Found || obs.Released {
		t.Fatalf("observe = %+v %v", obs, werr)
	}
	// RenewLease
	dl, werr := eng.RenewLease(r.ReservationID, r.Epoch, 2*time.Minute)
	if werr != nil || dl.IsZero() {
		t.Fatalf("renew = %v %v", dl, werr)
	}
	// GetCapacity / GetQueueState / GetHealth
	if c := eng.GetCapacity(); c.GatewayActive != 1 || c.Epoch != 1 {
		t.Fatalf("capacity = %+v", c)
	}
	if q := eng.GetQueueState(); len(q.Providers) != 0 {
		t.Fatalf("queue = %+v", q)
	}
	if h := eng.GetHealth(); !h.Ok || h.Active != 1 {
		t.Fatalf("health = %+v", h)
	}
	// CancelPending with no match
	if _, werr := eng.CancelPending("q-nope", ""); werr == nil || werr.Code != ErrNotFound {
		t.Fatalf("cancel missing = %v", werr)
	}
	// Release + double release is exactly-once (no capacity change)
	if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err == nil || err.Code != ErrAlreadyReleased {
		t.Fatalf("double release = %v", err)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("double release touched capacity: %d", got)
	}
	_ = clk
}

func TestInvalidIdentityRejected(t *testing.T) {
	eng, _ := testEngine()
	bad := baseID("p1")
	bad.WorkloadClass = "ultra"
	if r := eng.Acquire(bad, time.Minute); r.Decision != "rejected" {
		t.Fatalf("bad workload = %+v", r)
	}
	bad = baseID("p1")
	bad.Priority = 99
	if r := eng.Acquire(bad, time.Minute); r.Decision != "rejected" {
		t.Fatalf("bad priority = %+v", r)
	}
	bad = baseID("p1")
	bad.LogicalRequestID = ""
	if r := eng.Acquire(bad, time.Minute); r.Decision != "rejected" {
		t.Fatalf("empty id = %+v", r)
	}
}

func TestIdempotentReplay(t *testing.T) {
	eng, _ := testEngine()
	id := baseID("p1")
	r1 := eng.Acquire(id, time.Minute)
	r2 := eng.Acquire(id, time.Minute) // same logical+key+attempt
	if r2.Decision != "admitted" || r2.ReservationID != r1.ReservationID {
		t.Fatalf("replay = %+v vs %+v", r2, r1)
	}
	if r2.Reason != "idempotent-replay" {
		t.Fatalf("reason = %q", r2.Reason)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("replay double-admitted: active=%d", got)
	}
}

func TestRetryBudgetPerScope(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 4096, ForegroundReserve: 0,
		DefaultProviderCap: 4096, RetryPercent: 20, RetryMinFloor: 16,
	}, clk.now)
	// Fill retry slots to the floor: 16 retries admitted, next refused.
	var held []string
	mkRetry := func(i string) RequestIdentity {
		id := baseID("p1")
		id.AttemptKind = AttemptRetry
		id.LogicalRequestID = "lr-" + i
		id.AttemptID = "a-" + i
		id.IdempotencyKey = "k-" + i
		return id
	}
	for i := 0; i < 16; i++ {
		r := eng.Acquire(mkRetry(string(rune('a'+i%26))+string(rune('0'+i%10))+itoa(i)), time.Minute)
		if r.Decision != "admitted" {
			t.Fatalf("retry %d: %+v", i, r)
		}
		held = append(held, r.ReservationID)
	}
	r := eng.Acquire(mkRetry("over"), time.Minute)
	if r.Decision != "rejected" || r.Reason != ErrRetryBudget {
		t.Fatalf("over budget = %+v", r)
	}
	// Initial attempts are never gated by the retry budget.
	init := baseID("p1")
	init.LogicalRequestID = "lr-init"
	init.AttemptID = "a-init"
	init.IdempotencyKey = "k-init"
	if r := eng.Acquire(init, time.Minute); r.Decision != "admitted" {
		t.Fatalf("initial gated by retry budget: %+v", r)
	}
	_ = held
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	return string(b[p:])
}

func TestBoundedQueuePerClientAndCancel(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 2,
	}, clk.now)
	holder := baseID("p1")
	h := eng.Acquire(holder, time.Minute)
	if h.Decision != "admitted" {
		t.Fatalf("holder: %+v", h)
	}
	mk := func(lr, client string) RequestIdentity {
		id := baseID("p1")
		id.LogicalRequestID = lr
		id.AttemptID = "a-" + lr
		id.IdempotencyKey = "k-" + lr
		id.ClientID = client
		return id
	}
	q1 := eng.Acquire(mk("lr-q1", "cA"), time.Minute)
	q2 := eng.Acquire(mk("lr-q2", "cA"), time.Minute)
	if q1.Decision != "queued" || q2.Decision != "queued" {
		t.Fatalf("queue: %+v %+v", q1, q2)
	}
	q3 := eng.Acquire(mk("lr-q3", "cA"), time.Minute)
	if q3.Decision != "rejected" || q3.Reason != ErrQueueFull {
		t.Fatalf("per-client limit: %+v", q3)
	}
	// Other client can still queue.
	q4 := eng.Acquire(mk("lr-q4", "cB"), time.Minute)
	if q4.Decision != "queued" {
		t.Fatalf("other client: %+v", q4)
	}
	// Cancel by token removes exactly one.
	n, werr := eng.CancelPending(q1.QueueToken, "")
	if werr != nil || n != 1 {
		t.Fatalf("cancel = %d %v", n, werr)
	}
	// Cancel by logical id.
	n, werr = eng.CancelPending("", "lr-q2")
	if werr != nil || n != 1 {
		t.Fatalf("cancel by logical = %d %v", n, werr)
	}
	// Deadline-aware: entry with past deadline is purged, never promoted.
	past := mk("lr-past", "cC")
	past.DeadlineUnixNano = clk.t.Add(-time.Second).UnixNano()
	if r := eng.Acquire(past, time.Minute); r.Decision != "rejected" || r.Reason != ErrDeadlineExceeded {
		t.Fatalf("past deadline: %+v", r)
	}
}

func TestNoCrossProviderHeadOfLineBlocking(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 8, ForegroundReserve: 0,
		ProviderCaps:       map[string]int{"full": 1},
		DefaultProviderCap: 8, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}, clk.now)
	// Saturate provider "full".
	h := baseID("full")
	if r := eng.Acquire(h, time.Minute); r.Decision != "admitted" {
		t.Fatalf("holder: %+v", r)
	}
	q := baseID("full")
	q.LogicalRequestID = "lr-q"
	q.AttemptID = "a-q"
	q.IdempotencyKey = "k-q"
	if r := eng.Acquire(q, time.Minute); r.Decision != "queued" {
		t.Fatalf("queued: %+v", r)
	}
	// A request for a different provider must not block behind it.
	other := baseID("free")
	other.LogicalRequestID = "lr-o"
	other.AttemptID = "a-o"
	other.IdempotencyKey = "k-o"
	if r := eng.Acquire(other, time.Minute); r.Decision != "admitted" {
		t.Fatalf("cross-provider blocked: %+v", r)
	}
	qs := eng.GetQueueState()
	if len(qs.Providers) != 1 || len(qs.Providers["full"]) != 1 {
		t.Fatalf("queue state = %+v", qs)
	}
}

func TestDelimiterAmbiguousIDsDoNotCollide(t *testing.T) {
	eng, _ := testEngine()
	a := baseID("a|b:c")
	a.LogicalRequestID = "x|y"
	a.AttemptID = "a1"
	a.IdempotencyKey = "k1"
	b := baseID("a")
	b.LogicalRequestID = "x"
	b.AttemptID = "a1"
	b.IdempotencyKey = "k1"
	// Distinct providers; both must admit independently (struct keys, no
	// concatenation).
	ra := eng.Acquire(a, time.Minute)
	rb := eng.Acquire(b, time.Minute)
	if ra.Decision != "admitted" || rb.Decision != "admitted" {
		t.Fatalf("delimiter ids: %+v %+v", ra, rb)
	}
	c := eng.GetCapacity()
	if c.ByProvider["a|b:c"] != 1 || c.ByProvider["a"] != 1 {
		t.Fatalf("scope keys collided: %+v", c.ByProvider)
	}
}

func TestDrainSemantics(t *testing.T) {
	eng, _ := testEngine()
	eng.SetDrain(true, "test drain")
	id := baseID("p1")
	if r := eng.Acquire(id, time.Minute); r.Decision != "rejected" || r.Reason != ErrDraining {
		t.Fatalf("drain acquire = %+v", r)
	}
	eng.SetDrain(false, "")
	r := eng.Acquire(id, time.Minute)
	if r.Decision != "admitted" {
		t.Fatalf("undrain acquire = %+v", r)
	}
	if err := eng.Release(r.ReservationID, r.Epoch, OutcomeCancelled); err != nil {
		t.Fatal(err)
	}
}

func TestGenerationFencing(t *testing.T) {
	eng, _ := testEngine()
	r := eng.Acquire(baseID("p1"), time.Minute)
	n, werr := eng.UpdateGeneration(2)
	if werr != nil || n < 1 {
		t.Fatalf("update gen = %d %v", n, werr)
	}
	// Old reservation mutations rejected.
	if err := eng.Release(r.ReservationID, 1, OutcomeSucceeded); err == nil || err.Code != ErrStaleEpoch {
		t.Fatalf("stale release = %v", err)
	}
	if _, err := eng.RenewLease(r.ReservationID, 1, time.Minute); err == nil || err.Code != ErrStaleEpoch {
		t.Fatalf("stale renew = %v", err)
	}
	// Old-generation acquires rejected.
	old := baseID("p1")
	old.LogicalRequestID = "lr-old"
	old.AttemptID = "a-old"
	old.IdempotencyKey = "k-old"
	if res := eng.Acquire(old, time.Minute); res.Decision != "rejected" || res.Reason != ErrStaleGeneration {
		t.Fatalf("old gen acquire = %+v", res)
	}
	// Non-monotonic update rejected.
	if _, err := eng.UpdateGeneration(2); err == nil {
		t.Fatal("non-monotonic generation accepted")
	}
	if _, err := eng.UpdateGeneration(1); err == nil {
		t.Fatal("generation rollback accepted")
	}
}

func TestLeaseExpiryPreservesUncertainty(t *testing.T) {
	eng, clk := testEngine()
	r := eng.Acquire(baseID("p1"), time.Minute)
	clk.advance(2 * time.Minute) // lease lapses; slot must still be held
	obs, werr := eng.Observe(r.ReservationID)
	if werr != nil {
		t.Fatal(werr)
	}
	if !obs.LeaseExpired || !obs.Uncertain {
		t.Fatalf("expired lease not uncertain: %+v", obs)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("expired lease freed capacity: %d", got)
	}
	// Renewal after expiry is allowed (still uncertain history, live slot).
	if _, err := eng.RenewLease(r.ReservationID, r.Epoch, time.Minute); err != nil {
		t.Fatalf("renew after expiry: %v", err)
	}
	// Explicit settle with uncertain outcome — never auto-NOT_SENT.
	if err := eng.Release(r.ReservationID, r.Epoch, OutcomeUncertain); err != nil {
		t.Fatalf("release uncertain: %v", err)
	}
}

func TestCapacityViewReportsTheInstalledCaps(t *testing.T) {
	eng, _ := testEngine()
	// The scope caps a published policy installs are the caps the
	// authority ENFORCES. The capacity view must carry them: a reader
	// that only sees the defaults would name the default as the limit
	// that binds, and that OVERSTATES the capacity this authority
	// grants.
	eng.cfg.ProviderCaps = map[string]int{"p1": 3}
	eng.cfg.AccountCaps = map[AccountScope]int{{Provider: "p1", Account: "acct-1"}: 4}
	eng.cfg.ModelCaps = map[ModelScope]int{{Provider: "p1", Account: "acct-1", Model: "m-1"}: 2}
	eng.cfg.CredentialCaps = map[CredentialScope]int{{Provider: "p1", Account: "acct-1", CredentialID: "cred-1"}: 6}
	eng.cfg.TargetCaps = map[string]int{"t-1": 1}
	eng.cfg.ClientCaps = map[string]int{"client-1": 5}
	c := eng.GetCapacity()
	if c.InstalledProviderCaps["p1"] != 3 {
		t.Fatalf("installed provider caps = %+v", c.InstalledProviderCaps)
	}
	if c.InstalledAccountCaps[AccountScope{Provider: "p1", Account: "acct-1"}] != 4 {
		t.Fatalf("installed account caps = %+v", c.InstalledAccountCaps)
	}
	if c.InstalledModelCaps[ModelScope{Provider: "p1", Account: "acct-1", Model: "m-1"}] != 2 {
		t.Fatalf("installed model caps = %+v", c.InstalledModelCaps)
	}
	if c.InstalledCredentialCaps[CredentialScope{Provider: "p1", Account: "acct-1", CredentialID: "cred-1"}] != 6 {
		t.Fatalf("installed credential caps = %+v", c.InstalledCredentialCaps)
	}
	if c.InstalledTargetCaps["t-1"] != 1 {
		t.Fatalf("installed target caps = %+v", c.InstalledTargetCaps)
	}
	if c.InstalledClientCaps["client-1"] != 5 {
		t.Fatalf("installed client caps = %+v", c.InstalledClientCaps)
	}
	// The view is a SNAPSHOT: a reader cannot change what the authority
	// enforces by writing into the map it was handed.
	c.InstalledProviderCaps["p1"] = 99
	if eng.GetCapacity().InstalledProviderCaps["p1"] != 3 {
		t.Fatal("the capacity view aliased the engine's installed caps")
	}
	// The view must marshal: the composite scopes travel as their
	// unambiguous text keys, and a reader on the other side of the
	// wire looks the cap up under exactly that rendering. The wire
	// shape is read from a FRESH view: the snapshot check above
	// deliberately scribbled on the first one.
	blob, err := json.Marshal(eng.GetCapacity())
	if err != nil {
		t.Fatalf("capacity view marshal: %v", err)
	}
	var decoded struct {
		InstalledModelCaps      map[string]int `json:"installed_model_caps"`
		InstalledAccountCaps    map[string]int `json:"installed_account_caps"`
		InstalledProviderCaps   map[string]int `json:"installed_provider_caps"`
		InstalledCredentialCaps map[string]int `json:"installed_credential_caps"`
	}
	if err := json.Unmarshal(blob, &decoded); err != nil {
		t.Fatalf("capacity view unmarshal: %v", err)
	}
	if decoded.InstalledModelCaps[`["p1","acct-1","m-1"]`] != 2 {
		t.Fatalf("model scope cap key = %+v", decoded.InstalledModelCaps)
	}
	if decoded.InstalledAccountCaps[`["p1","acct-1"]`] != 4 {
		t.Fatalf("account scope cap key = %+v", decoded.InstalledAccountCaps)
	}
	if decoded.InstalledCredentialCaps[`["p1","acct-1","cred-1"]`] != 6 {
		t.Fatalf("credential scope cap key = %+v", decoded.InstalledCredentialCaps)
	}
	if decoded.InstalledProviderCaps["p1"] != 3 {
		t.Fatalf("provider cap key = %+v", decoded.InstalledProviderCaps)
	}
}
