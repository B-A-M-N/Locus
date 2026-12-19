package concurrency

// Slice: operation-ID durability across SIGKILL and restart.
//
// Every state-changing RPC executes under a stable client op ID. The op
// identity and its recoverable result ride on the physical transition's
// own WAL frame (same fsync), so a crash can never separate a committed
// transition from the evidence required to answer its retry. Restart
// rebuilds the op journal from the WAL; lifecycle-aware retention
// evicts only old terminal records whose capacity is provably
// released; a saturated journal refuses new mutations before changing
// capacity.

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// opDurabilityFill saturates one engine to exactly two live permits so
// the third acquire queues.
func opDurabilityFill(t *testing.T, eng *Engine, tag string) (AcquireResult, AcquireResult) {
	t.Helper()
	a, replayed := eng.AcquireWithOp("op-"+tag+"-a", ledgerTestID("p1", tag+"-a"), time.Minute)
	if replayed || a.Decision != DecisionAdmitted {
		t.Fatalf("admit a = %+v replayed=%v", a, replayed)
	}
	b, replayed := eng.AcquireWithOp("op-"+tag+"-b", ledgerTestID("p1", tag+"-b"), time.Minute)
	if replayed || b.Decision != DecisionAdmitted {
		t.Fatalf("admit b = %+v replayed=%v", b, replayed)
	}
	return a, b
}

// TestOpWALSurvivesKillRestart is the required SIGKILL acceptance: commit
// an Acquire, drop its response, kill the process (abandon the engine
// without Export or Close), restart from the WAL, and reconcile the
// original op ID. Exactly one physical reservation exists.
func TestOpWALSurvivesKillRestart(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 2, ForegroundReserve: 0,
		DefaultProviderCap: 2, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)

	id := ledgerTestID("p1", "sigkill")
	first, replayed := eng.AcquireWithOp("op-sigkill-1", id, time.Minute)
	if replayed || first.Decision != DecisionAdmitted || first.ReservationID == "" {
		t.Fatalf("acquire = %+v replayed=%v", first, replayed)
	}
	rsv := first.ReservationID
	epoch := first.Epoch
	// The response is dropped here: the caller never saw it. Only the
	// fsync'd WAL knows.

	// SIGKILL: abandon the engine. The fd stays open; per-record fsync
	// makes that irrelevant.
	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if rep.OpRecords < 1 {
		t.Fatalf("replay rebuilt %d op records, want >= 1", rep.OpRecords)
	}

	// The original op ID reconciles to the exact granted reservation.
	obs := eng2.ObserveOp("op-sigkill-1")
	if obs.Status != OpStatusGranted || obs.ReservationID != rsv {
		t.Fatalf("observe = %+v, want granted %q", obs, rsv)
	}
	// Replaying the acquire converges: no second reservation.
	again, replayed := eng2.AcquireWithOp("op-sigkill-1", id, time.Minute)
	if !replayed || again.ReservationID != rsv {
		t.Fatalf("replay = %+v replayed=%v, want recorded %q", again, replayed, rsv)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active = %d, want exactly 1 physical reservation", got)
	}
	// The restored grant settles normally under its original epoch.
	if werr, _ := eng2.ReleaseWithOp("op-rel-1", rsv, epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release after restart = %v", werr)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active after release = %d, want 0", got)
	}
}

// TestOpIndexSaturationRefusesBeforeCapacity fills the op journal with
// young terminal records (nothing safely evictable: all inside the
// replay window) and proves the next mutating op is refused BEFORE any
// capacity changes — no grant is minted just because the journal is
// full.
func TestOpIndexSaturationRefusesBeforeCapacity(t *testing.T) {
	eng, clk := testEngine()
	now := clk.now().UnixNano()
	eng.mu.Lock()
	for i := 0; i < maxOpRecords; i++ {
		eng.opLog[fmt.Sprintf("op-young-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled,
			StoredAtUnixNano: now,
		}
	}
	eng.mu.Unlock()

	id := opTestID("p1", "lr-sat", "a-1", "idem-sat", "cli-sat")
	r, replayed := eng.AcquireWithOp("op-sat-new", id, time.Minute)
	if replayed || r.Decision != DecisionRejected {
		t.Fatalf("saturated acquire = %+v replayed=%v, want rejected", r, replayed)
	}
	if !strings.Contains(r.Reason, ErrOpIndexFull) {
		t.Fatalf("reason = %q, want %q", r.Reason, ErrOpIndexFull)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active = %d, want 0 (no capacity changed)", got)
	}
}

// TestOpLifecycleRetainsLiveEvictsOldTerminal proves lifecycle-aware
// retention: a live-referenced grant survives saturation pressure while
// an old terminal record compacts, and the triggering op still lands.
func TestOpLifecycleRetainsLiveEvictsOldTerminal(t *testing.T) {
	eng, clk := testEngine()
	id := opTestID("p1", "lr-live", "a-1", "idem-live", "cli-live")
	live, replayed := eng.AcquireWithOp("op-live-1", id, time.Minute)
	if replayed || live.Decision != DecisionAdmitted {
		t.Fatalf("live acquire = %+v replayed=%v", live, replayed)
	}
	old := clk.now().UnixNano() - int64(opReplayWindow) - int64(time.Minute)
	eng.mu.Lock()
	for i := 0; i < maxOpRecords-1; i++ {
		eng.opLog[fmt.Sprintf("op-oldterm-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled,
			StoredAtUnixNano: old,
		}
	}
	// Age the live grant's journal entry too: retention must be by
	// liveness, never by age alone.
	if rec, ok := eng.opLog["op-live-1"]; ok {
		rec.StoredAtUnixNano = old
	}
	eng.mu.Unlock()

	// Saturating insert compacts exactly one old terminal.
	next, replayed := eng.AcquireWithOp("op-live-2",
		opTestID("p1", "lr-live2", "a-1", "idem-live2", "cli-live"), time.Minute)
	if replayed || next.Decision != DecisionAdmitted {
		t.Fatalf("trigger acquire = %+v replayed=%v", next, replayed)
	}
	if got := len(eng.opLog); got != maxOpRecords {
		t.Fatalf("opLog size = %d, want bounded %d", got, maxOpRecords)
	}
	if rep := eng.ObserveOp("op-live-1"); rep.Status != OpStatusGranted ||
		rep.ReservationID != live.ReservationID {
		t.Fatalf("live op after compaction = %+v, want granted %q", rep, live.ReservationID)
	}
	if rep := eng.ObserveOp("op-live-2"); rep.Status != OpStatusGranted {
		t.Fatalf("trigger op = %+v, want granted", rep)
	}
}

// TestOpCompactDropsOnlyDeadEvidence unit-proves the eviction rule:
// young terminal records and live-referenced grants never compact;
// old unreferenced terminal records do — and ObserveOp then honestly
// reports unknown (evidence unavailable), never a fabricated verdict.
func TestOpCompactDropsOnlyDeadEvidence(t *testing.T) {
	eng, clk := testEngine()
	now := clk.now().UnixNano()
	old := now - int64(opReplayWindow) - int64(time.Minute)

	id := opTestID("p1", "lr-keep", "a-1", "idem-keep", "cli-keep")
	live, _ := eng.AcquireWithOp("op-keep", id, time.Minute)
	if live.Decision != DecisionAdmitted {
		t.Fatalf("live acquire = %+v", live)
	}
	eng.mu.Lock()
	eng.opLog["op-old-term"] = &opRecord{
		Op: OpRelease, Status: OpStatusSettled, StoredAtUnixNano: old,
	}
	eng.opLog["op-young-term"] = &opRecord{
		Op: OpRelease, Status: OpStatusNotCommitted, StoredAtUnixNano: now,
		Code: ErrNotFound, Reason: "no matching queued entry",
	}
	if rec, ok := eng.opLog["op-keep"]; ok {
		rec.StoredAtUnixNano = old
	}
	// Fill the rest of the index with old terminals: compaction only
	// fires when full, and must choose the dead evidence.
	for i := 0; len(eng.opLog) < maxOpRecords; i++ {
		eng.opLog[fmt.Sprintf("op-oldfill-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled, StoredAtUnixNano: old,
		}
	}
	before := map[string]bool{}
	for id := range eng.opLog {
		before[id] = true
	}
	dropped := eng.compactOpLocked()
	after := map[string]bool{}
	for id := range eng.opLog {
		after[id] = true
	}
	eng.mu.Unlock()
	if dropped < 1 {
		t.Fatalf("compacted %d, want >= 1 old terminal", dropped)
	}
	// Whatever was evicted was old and unreferenced; the survivors
	// must include the live grant and the young terminal record.
	for _, keep := range []string{"op-keep", "op-young-term"} {
		if !after[keep] {
			t.Fatalf("%s was evicted but must be retained", keep)
		}
	}
	for id := range before {
		if !after[id] {
			if rep := eng.ObserveOp(id); rep.Status != OpStatusUnknown {
				t.Fatalf("evicted op %q observes as %q, want unknown (evidence unavailable, never fabricated)", id, rep.Status)
			}
		}
	}
	if rep := eng.ObserveOp("op-old-term"); rep.Status != OpStatusSettled && rep.Status != OpStatusUnknown {
		t.Fatalf("old terminal observes as %q, want settled (retained) or unknown (compacted)", rep.Status)
	}
	if rep := eng.ObserveOp("op-young-term"); rep.Status != OpStatusNotCommitted {
		t.Fatalf("recorded rejection observes as %q, want not_committed", rep.Status)
	}
}

// TestOpWaitPrepareStandaloneReplayAcrossRestart proves ops with no
// physical transition of their own (a pending WaitGrant poll and a pure
// Prepare validation) still reconcile after SIGKILL.
func TestOpWaitPrepareStandaloneReplayAcrossRestart(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 2, ForegroundReserve: 0,
		DefaultProviderCap: 2, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)
	a, b := opDurabilityFill(t, eng, "w")
	_ = a
	_ = b

	q, replayed := eng.AcquireWithOp("op-w-q", ledgerTestID("p1", "w-q"), time.Minute)
	if replayed || q.Decision != DecisionQueued || q.QueueToken == "" {
		t.Fatalf("queue = %+v replayed=%v", q, replayed)
	}
	// Zero deadline: non-blocking poll, no waiting.
	g, werr, replayed := eng.WaitGrantWithOp("op-w-hold", q.QueueToken, time.Time{})
	if werr != nil || replayed || g.Decision != GrantPending {
		t.Fatalf("wait poll = %+v %v replayed=%v", g, werr, replayed)
	}
	pol := fullTestPolicy()
	fp, _, werr, replayed := eng.PreparePolicyWithOp("op-w-prep", pol)
	if werr != nil || replayed || fp == "" {
		t.Fatalf("prepare = %q %v replayed=%v", fp, werr, replayed)
	}

	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if rep.OpRecords < 5 {
		t.Fatalf("rebuilt %d op records, want >= 5 (2 admits + queue + wait + prepare)", rep.OpRecords)
	}
	// The pending poll is safe to repeat under a fresh op ID (not a
	// terminal duplicate), and the recorded one reports not_committed.
	if obs := eng2.ObserveOp("op-w-hold"); obs.Status != OpStatusNotCommitted {
		t.Fatalf("wait op after restart = %+v, want not_committed", obs)
	}
	if obs := eng2.ObserveOp("op-w-prep"); obs.Status != OpStatusSettled ||
		obs.Fingerprint != fp {
		t.Fatalf("prepare op after restart = %+v, want settled %q", obs, fp)
	}
	// The queued ticket itself survived and still polls queued.
	if st := eng2.TicketStatus(q.QueueToken, "lr-w-q"); st.Status != GrantPending {
		t.Fatalf("ticket after restart = %+v, want queued", st)
	}
}

// TestOpGrantedWaitReplayAcrossRestart proves a granted WaitGrant (whose
// promotion belongs to the ticket lifecycle) reconciles after SIGKILL
// without minting new capacity.
func TestOpGrantedWaitReplayAcrossRestart(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)
	holder, replayed := eng.AcquireWithOp("op-g-a", ledgerTestID("p1", "g-a"), time.Minute)
	if replayed || holder.Decision != DecisionAdmitted {
		t.Fatalf("holder = %+v replayed=%v", holder, replayed)
	}
	q, replayed := eng.AcquireWithOp("op-g-q", ledgerTestID("p1", "g-q"), time.Minute)
	if replayed || q.Decision != DecisionQueued {
		t.Fatalf("queue = %+v replayed=%v, want queued", q, replayed)
	}
	// Free one unit: the queued ticket promotes synchronously.
	if werr := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release = %v", werr)
	}
	g, werr, replayed := eng.WaitGrantWithOp("op-g-hold", q.QueueToken, time.Time{})
	if werr != nil || replayed || g.Decision != GrantGranted || g.ReservationID == "" {
		t.Fatalf("wait = %+v %v replayed=%v", g, werr, replayed)
	}
	granted := g.ReservationID

	eng2, _, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	if obs := eng2.ObserveOp("op-g-hold"); obs.Status != OpStatusGranted ||
		obs.ReservationID != granted {
		t.Fatalf("wait op after restart = %+v, want granted %q", obs, granted)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active = %d, want exactly 1 (no duplicate grant)", got)
	}
}

// TestReconcileReportsRetainedAndUncertain proves A-4: Reconcile
// distinguishes confirmed, retained, and lease-expired uncertain
// reservations instead of collapsing them into one boolean.
func TestReconcileReportsRetainedAndUncertain(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 4, ForegroundReserve: 0,
		DefaultProviderCap: 4, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)
	a, _ := opDurabilityFill(t, eng, "u")
	_ = a

	eng2, _, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()
	// Let one lease expire without settling: outcome unknown, slot held.
	clk.t = clk.t.Add(DefaultLeaseTTL + time.Minute)
	rep, werr := eng2.Reconcile([]string{a.ReservationID})
	if werr != nil {
		t.Fatal(werr)
	}
	if rep.Confirmed != 1 || rep.Retained != 1 || rep.Uncertain != 1 {
		t.Fatalf("reconcile = %+v, want 1 confirmed + 1 retained/uncertain", rep)
	}
	h := eng2.GetHealth()
	if h.Retained != 2 || h.Uncertain != 2 {
		t.Fatalf("health = %+v, want retained=2 uncertain=2 (both slots held, both expired)", h)
	}
}
