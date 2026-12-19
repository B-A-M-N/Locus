package concurrency

import (
	"testing"
	"time"
)

// A killed engine (no snapshot, no graceful close — only the fsync'd
// ledger survives) restarts without ever over-admitting: the replayed
// liability still occupies capacity, idempotent retries replay instead of
// double-granting, and the queued entry promotes exactly once.
func TestLedgerKillRestartNeverOverAdmits(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 2, ForegroundReserve: 0,
		DefaultProviderCap: 2, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)

	a := eng.Acquire(ledgerTestID("p1", "a"), time.Minute)
	b := eng.Acquire(ledgerTestID("p1", "b"), time.Minute)
	if a.Decision != "admitted" || b.Decision != "admitted" {
		t.Fatalf("admits = %+v %+v", a, b)
	}
	c := eng.Acquire(ledgerTestID("p1", "c"), time.Minute)
	if c.Decision != "queued" {
		t.Fatalf("overflow = %+v, want queued", c)
	}
	// SIGKILL: abandon the engine without Export or Close. Every commit
	// above was already fsync'd, so the ledger alone is the truth.
	// (The fd stays open; per-record fsync makes that irrelevant.)

	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if rep.Records != 4 { // genesis + 2 admits + 1 enqueue
		t.Fatalf("replay = %+v, want 4 records", rep)
	}
	if rep.Discarded != 0 || rep.Active != 2 || rep.Requeued != 1 {
		t.Fatalf("replay = %+v, want 2 active + 1 requeued, none discarded", rep)
	}
	if !rep.RecoveryPending {
		t.Fatal("recovery gate not raised with outstanding liability")
	}
	if got := eng2.GetCapacity().GatewayActive; got != 2 {
		t.Fatalf("recovered active = %d, want 2", got)
	}

	// A fresh request is refused, never admitted past the replayed cap.
	if r := eng2.Acquire(ledgerTestID("p1", "fresh"), time.Minute); r.Decision != "rejected" || r.Reason != ErrRecoveryPending {
		t.Fatalf("grant during recovery = %+v, want rejected/RECOVERY_PENDING", r)
	}
	// The valid owner's retry replays idempotently instead of double-granting.
	if r := eng2.Acquire(ledgerTestID("p1", "a"), time.Minute); r.Decision != "admitted" || r.ReservationID != a.ReservationID {
		t.Fatalf("owner replay = %+v, want idempotent admit of %s", r, a.ReservationID)
	}
	// The queued attempt's retry replays its ticket instead of queueing twice.
	if r := eng2.Acquire(ledgerTestID("p1", "c"), time.Minute); r.Decision != "queued" || r.QueueToken != c.QueueToken {
		t.Fatalf("queued replay = %+v, want duplicate-ticket %s", r, c.QueueToken)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 2 {
		t.Fatalf("active after replays = %d, want 2 (no double grant)", got)
	}

	// Reconcile the authoritative live set: the gate lowers, the held
	// permits stay held, and the queued entry still promotes exactly once.
	rrep, werr := eng2.Reconcile([]string{a.ReservationID, b.ReservationID})
	if werr != nil {
		t.Fatal(werr)
	}
	if rrep.Confirmed != 2 || rrep.Retained != 0 {
		t.Fatalf("reconcile = %+v, want 2 confirmed", rrep)
	}
	if eng2.IsRecoveryPending() {
		t.Fatal("gate still raised after reconcile")
	}
	// Capacity is still fully held: a newcomer queues, never admits.
	late := eng2.Acquire(ledgerTestID("p1", "late"), time.Minute)
	if late.Decision != "queued" {
		t.Fatalf("late acquire = %+v, want queued behind held cap", late)
	}
	// Releasing one permit promotes the queued entry exactly once.
	if werr := eng2.Release(a.ReservationID, a.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	st := eng2.TicketStatus(c.QueueToken, "lr-c")
	if st.Status != GrantGranted || st.ReservationID == "" {
		t.Fatalf("promoted ticket = %+v, want granted", st)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 2 {
		t.Fatalf("active after promote = %d, want 2 (b + promoted c)", got)
	}
	if werr := eng2.Release(b.ReservationID, b.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	// That release promoted the late ticket; settle both to close out.
	stLate := eng2.TicketStatus(late.QueueToken, "lr-late")
	if stLate.Status != GrantGranted || stLate.ReservationID == "" {
		t.Fatalf("late ticket = %+v, want granted", stLate)
	}
	if werr := eng2.Release(st.ReservationID, st.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	if werr := eng2.Release(stLate.ReservationID, stLate.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active at closeout = %d, want 0", got)
	}
	// The whole kill/restart cycle is itself durable and replays cleanly.
	if _, rep2, rerr := RecoverFromLedger(path, cfg, clk.now); rerr != nil {
		t.Fatal(rerr)
	} else if rep2.Discarded != 0 {
		t.Fatalf("second replay = %+v, want no discards", rep2)
	}
}

// While the recovery gate is raised, new grants are refused on every grant
// path; the engine goes ready only after Reconcile represents the
// outstanding liability. An empty history starts ready immediately.
func TestLedgerRecoveryGateRefusesGrantsUntilReady(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 4, ForegroundReserve: 0,
		DefaultProviderCap: 4, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)
	var held []AcquireResult
	for _, s := range []string{"a", "b", "c", "d"} {
		r := eng.Acquire(ledgerTestID("p1", s), time.Minute)
		if r.Decision != "admitted" {
			t.Fatalf("fill %s = %+v", s, r)
		}
		held = append(held, r)
	}
	q := eng.Acquire(ledgerTestID("p1", "q"), time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if !rep.RecoveryPending || rep.Active != 4 || rep.Requeued != 1 {
		t.Fatalf("replay = %+v, want gate + 4 active + 1 requeued", rep)
	}

	if r := eng2.Acquire(ledgerTestID("p1", "new"), time.Minute); r.Decision != "rejected" || r.Reason != ErrRecoveryPending {
		t.Fatalf("acquire during recovery = %+v", r)
	}
	if r := eng2.PreviewAcquire(ledgerTestID("p1", "new")); r.Decision != "rejected" || r.Reason != ErrRecoveryPending {
		t.Fatalf("preview during recovery = %+v", r)
	}
	if g, werr := eng2.ClaimGrant(q.QueueToken, "client-1"); werr != nil || g.Decision != GrantUnavailable {
		t.Fatalf("claim during recovery = %+v %v, want authority_unavailable", g, werr)
	}
	if g := eng2.WaitGrant(q.QueueToken, time.Time{}); g.Decision != GrantUnavailable {
		t.Fatalf("wait poll during recovery = %+v, want authority_unavailable", g)
	}

	// Reconcile with an empty worker set: nothing is auto-released and
	// the permits stay held. The admission gate STAYS RAISED while any
	// reservation is retained: a retained reservation is an unresolved
	// liability whose completion is unknown, so the authority must not
	// admit new work while it may still hold a physical permit. This
	// matches the gateway readiness view, which reports retained or
	// uncertain reservations as blocking.
	rrep, werr := eng2.Reconcile(nil)
	if werr != nil {
		t.Fatal(werr)
	}
	if rrep.Retained != 4 || rrep.Confirmed != 0 {
		t.Fatalf("reconcile = %+v, want 4 retained", rrep)
	}
	if !eng2.IsRecoveryPending() {
		t.Fatal("gate must stay raised while reservations are retained")
	}
	if r := eng2.Acquire(ledgerTestID("p1", "new2"), time.Minute); r.Decision != "rejected" || r.Reason != ErrRecoveryPending {
		t.Fatalf("acquire with retained liability = %+v, want refused", r)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 4 {
		t.Fatalf("retained active = %d, want 4", got)
	}
	for _, h := range held {
		if werr := eng2.Release(h.ReservationID, h.Epoch, OutcomeSucceeded); werr != nil {
			t.Fatalf("retained release: %v", werr)
		}
	}
	// The queued ticket is STILL queued: the recovery gate blocks
	// promotion too, so a queued entry cannot be promoted into a
	// reservation while the liability state is unresolved. This is the
	// same fail-closed policy the admission gate applies.
	stQ := eng2.TicketStatus(q.QueueToken, "lr-q")
	if stQ.Status != "queued" || stQ.ReservationID != "" {
		t.Fatalf("queued ticket = %+v, want still queued while the gate is raised", stQ)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active at closeout = %d, want 0", got)
	}
	// Every reservation liability is settled and the queued entry is
	// cancelled (it is not a reservation, so it does not hold the
	// recovery gate): the reconcile now lowers the gate and grants flow
	// again.
	if _, werr := eng2.CancelPending(q.QueueToken, "lr-q"); werr != nil {
		t.Fatalf("queued cancel: %v", werr)
	}
	if _, werr := eng2.Reconcile(nil); werr != nil {
		t.Fatalf("closeout reconcile: %v", werr)
	}
	if eng2.IsRecoveryPending() {
		t.Fatal("gate must lower once every liability is settled")
	}
	if r := eng2.Acquire(ledgerTestID("p1", "after"), time.Minute); r.Decision != "admitted" {
		t.Fatalf("acquire after full settlement = %+v, want admitted", r)
	}
}

// A ledger with no liability replays ready: the first grant admits at once.
func TestLedgerEmptyHistoryStartsReady(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := ledgerTestConfig()
	_, path := attachTempLedger(t, cfg, clk.now)
	// Genesis only; close keeps just the birth record.
	// (attachTempLedger's engine is abandoned; nothing else committed.)

	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if rep.Records != 1 || rep.RecoveryPending {
		t.Fatalf("replay = %+v, want 1 record and no gate", rep)
	}
	if r := eng2.Acquire(ledgerTestID("p1", "first"), time.Minute); r.Decision != "admitted" {
		t.Fatalf("first grant = %+v, want admitted", r)
	} else if werr := eng2.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
}

// Policy activation and authority fencing are durable transitions: after a
// kill the new limits, revision, fingerprint, renewed deadline, and fenced
// state replay verbatim.
func TestLedgerPolicyAndAuthoritySurviveRestart(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := ledgerTestConfig()
	eng, path := attachTempLedger(t, cfg, clk.now)

	p := snapshotFromConfig(cfg.withDefaults())
	p.GatewayCapacity = 6
	pres, werr := eng.ActivatePolicy(1, p)
	if werr != nil {
		t.Fatal(werr)
	}
	if pres.Revision != 2 {
		t.Fatalf("activate = %+v", pres)
	}
	id := ledgerTestID("p1", "a")
	id.PolicyGeneration = 2
	a := eng.Acquire(id, time.Minute)
	if a.Decision != "admitted" {
		t.Fatalf("admit = %+v", a)
	}
	dl, werr := eng.RenewLease(a.ReservationID, a.Epoch, 2*time.Minute)
	if werr != nil {
		t.Fatal(werr)
	}
	if _, werr := eng.RecoverAuthority(2); werr != nil {
		t.Fatal(werr)
	}

	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if rep.Discarded != 0 {
		t.Fatalf("replay = %+v", rep)
	}
	if rev, fp := eng2.PolicyInfo(); rev != 2 || fp != pres.Fingerprint {
		t.Fatalf("policy = rev %d fp %s, want rev 2 fp %s", rev, fp, pres.Fingerprint)
	}
	if got := eng2.GetCapacity().GatewayCapacity; got != 6 {
		t.Fatalf("gateway cap = %d, want replayed 6", got)
	}
	if got := eng2.Epoch(); got != 3 {
		t.Fatalf("epoch = %d, want fenced 3", got)
	}
	// Fencing replays: the old owner gets STALE_EPOCH, capacity untouched.
	if werr := eng2.Release(a.ReservationID, a.Epoch, OutcomeSucceeded); werr == nil || werr.Code != ErrStaleEpoch {
		t.Fatalf("fenced release = %v, want STALE_EPOCH", werr)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active = %d, want fenced permit still held", got)
	}
	obs, oerr := eng2.Observe(a.ReservationID)
	if oerr != nil || !obs.LeaseDeadline.Equal(dl) {
		t.Fatalf("renewed deadline = %+v %v, want %v", obs, oerr, dl)
	}
	// Stale-policy callers are still rejected; current-policy callers fit
	// around the fenced (still-held) slot.
	stale := ledgerTestID("p1", "stale")
	stale.PolicyGeneration = 1
	if r := eng2.Acquire(stale, time.Minute); r.Decision != "rejected" || r.Reason != ErrStaleGeneration {
		t.Fatalf("stale policy = %+v", r)
	}
	cur := ledgerTestID("p1", "cur")
	cur.PolicyGeneration = 2
	if r := eng2.Acquire(cur, time.Minute); r.Decision != "admitted" {
		t.Fatalf("current policy = %+v, want admitted", r)
	} else if werr := eng2.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
}

// Cancelled tickets stay cancelled across the restart: the tombstone
// replays instead of the ticket silently resurrecting as queued.
func TestLedgerCancelSurvivesRestart(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)
	h := eng.Acquire(ledgerTestID("p1", "holder"), time.Minute)
	q := eng.Acquire(ledgerTestID("p1", "q"), time.Minute)
	if h.Decision != "admitted" || q.Decision != "queued" {
		t.Fatalf("setup = %+v %+v", h, q)
	}
	if n, werr := eng.CancelPending(q.QueueToken, ""); werr != nil || n != 1 {
		t.Fatalf("cancel = %d %v", n, werr)
	}

	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if rep.Requeued != 0 {
		t.Fatalf("replay = %+v, want cancelled ticket gone", rep)
	}
	st := eng2.TicketStatus(q.QueueToken, "lr-q")
	if st.Status != GrantCancelled {
		t.Fatalf("ticket status = %+v, want cancelled", st)
	}
	// The holder is untouched and the cap still accounts for it.
	if got := eng2.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active = %d, want 1", got)
	}
	if werr := eng2.Release(h.ReservationID, h.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
}
