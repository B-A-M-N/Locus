package concurrency

import (
	"testing"
	"time"
)

// Reserve-boundary test: cap 2, reserve 1, one active slot held.
// Background queues (active_after=2 > 2-1); foreground is admitted.
func TestReserveBoundary(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 2, ForegroundReserve: 1,
		DefaultProviderCap: 2, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}, clk.now)

	holder := baseID("p1")
	h := eng.Acquire(holder, time.Minute)
	if h.Decision != "admitted" {
		t.Fatalf("holder: %+v", h)
	}

	bg := baseID("p1")
	bg.WorkloadClass = WorkloadBackground
	bg.LogicalRequestID = "lr-bg"
	bg.AttemptID = "a-bg"
	bg.IdempotencyKey = "k-bg"
	rbg := eng.Acquire(bg, time.Minute)
	if rbg.Decision != "queued" || rbg.QueueToken == "" {
		t.Fatalf("background at reserve boundary: %+v, want queued", rbg)
	}

	fg := baseID("p1")
	fg.LogicalRequestID = "lr-fg"
	fg.AttemptID = "a-fg"
	fg.IdempotencyKey = "k-fg"
	// Foreground is not subject to the reserve: admitted (cap 2, active 1).
	rfg := eng.Acquire(fg, time.Minute)
	if rfg.Decision != "admitted" {
		t.Fatalf("foreground refused: %+v", rfg)
	}

	// Now at cap: another background is also queued.
	bg2 := bg
	bg2.LogicalRequestID = "lr-bg2"
	bg2.AttemptID = "a-bg2"
	bg2.IdempotencyKey = "k-bg2"
	rbg2 := eng.Acquire(bg2, time.Minute)
	if rbg2.Decision == "admitted" {
		t.Fatalf("background admitted at cap: %v", rbg2)
	}

	// Releasing the holder leaves the foreground request occupying the
	// reserved slot, so neither queued background request can promote.
	if err := eng.Release(h.ReservationID, h.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	c := eng.GetCapacity()
	if c.GatewayActive != 1 {
		t.Fatalf("active after release = %d, want 1 (fg only)", c.GatewayActive)
	}
	if c.QueuedTotal != 2 {
		t.Fatalf("queued after release = %d, want 2 (both held by reserve)", c.QueuedTotal)
	}
}

// Restart classification: not-dispatched (queued) vs active vs uncertain.
func TestRestartRecoveryClassification(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 2, ForegroundReserve: 0, DefaultProviderCap: 2,
	}, clk.now)

	active := baseID("p1")
	ra := eng.Acquire(active, 30*time.Second) // will expire
	qid := baseID("p1")
	qid.LogicalRequestID = "lr-q"
	qid.AttemptID = "a-q"
	qid.IdempotencyKey = "k-q"
	hold2 := baseID("p1") // fill second slot so qid queues
	hold2.LogicalRequestID = "lr-h2"
	hold2.AttemptID = "a-h2"
	hold2.IdempotencyKey = "k-h2"
	eng.Acquire(hold2, time.Minute)
	rq := eng.Acquire(qid, time.Minute)
	if rq.Decision != "queued" {
		t.Fatalf("qid: %+v", rq)
	}
	clk.advance(time.Minute) // ra's lease lapses -> uncertain

	snap := eng.Export()
	if len(snap.Reservations) != 2 || len(snap.Queued) != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}

	eng2, rep, werr := Restore(Config{
		GatewayCapacity: 2, ForegroundReserve: 0, DefaultProviderCap: 2,
	}, clk.now, snap, 7)
	if werr != nil {
		t.Fatal(werr)
	}
	if rep.Active != 1 || rep.Uncertain != 1 || rep.Requeued != 1 || rep.Dropped != 0 {
		t.Fatalf("report = %+v", rep)
	}
	if eng2.Epoch() != 7 {
		t.Fatalf("epoch = %d", eng2.Epoch())
	}
	// Uncertain reservation still holds its slot.
	if got := eng2.GetCapacity().GatewayActive; got != 2 {
		t.Fatalf("recovered active = %d", got)
	}
	obs, err := eng2.Observe(ra.ReservationID)
	if err != nil || !obs.Uncertain {
		t.Fatalf("recovered uncertain = %+v %v", obs, err)
	}
	// Recovery at a non-advancing epoch is rejected (fencing).
	if _, _, err := Restore(Config{}, clk.now, snap, 1); err == nil {
		t.Fatal("non-advancing recovery epoch accepted")
	}
}

func TestRestoreIndexesQueuedSnapshotBeforePreviewOrSweep(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	clk := &manualClock{t: start}
	source := NewEngine(Config{GatewayCapacity: 1}, clk.now)
	holder := baseID("p1")
	holder.LogicalRequestID = "lr-holder"
	holder.AttemptID = "a-holder"
	if got := source.Acquire(holder, time.Minute); got.Decision != "admitted" {
		t.Fatalf("holder = %+v", got)
	}
	queued := baseID("p1")
	queued.LogicalRequestID = "lr-restored-queue"
	queued.AttemptID = "a-restored-queue"
	queued.IdempotencyKey = "restore-queue-key"
	if got := source.Acquire(queued, time.Minute); got.Decision != "queued" {
		t.Fatalf("queued = %+v", got)
	}

	// Use a nontrivial historical enqueue time and retain only the queued
	// entry in the snapshot so admission capacity is available at restore.
	originalEnqueuedAt := start.Add(-4 * time.Minute)
	source.mu.Lock()
	source.queues["p1"][0].EnqueuedAt = originalEnqueuedAt
	source.mu.Unlock()
	snap := source.Export()
	snap.Reservations = nil
	if len(snap.Queued) != 1 {
		t.Fatalf("snapshot queue = %d, want 1", len(snap.Queued))
	}

	clk.advance(time.Second)
	restored, report, werr := Restore(
		Config{GatewayCapacity: 1}, clk.now, snap, snap.Epoch+1)
	if werr != nil || report.Requeued != 1 {
		t.Fatalf("restore report=%+v error=%v", report, werr)
	}

	entry := restored.tickets[snap.Queued[0].Token]
	if entry == nil {
		t.Fatal("restored ticket index is missing before any sweep")
	}
	if got, ok := restored.attemptTickets.lookup(&queued); !ok || got != snap.Queued[0].Token {
		t.Fatalf("restored attempt index = %q, want %q", got, snap.Queued[0].Token)
	}
	if entry.Worker != queued.effectiveWorker() || entry.EnqueueSeq == 0 || entry.notify == nil {
		t.Fatalf("restored ticket metadata = %+v", entry)
	}
	if !entry.EnqueuedAt.Equal(originalEnqueuedAt) {
		t.Fatalf("enqueue time = %v, want preserved %v", entry.EnqueuedAt, originalEnqueuedAt)
	}

	preview := restored.PreviewAcquire(queued)
	if preview.Decision != "queued" || preview.QueuePosition != 0 ||
		preview.Reason != "duplicate-ticket" || preview.QueueToken != "" {
		t.Fatalf("pre-sweep duplicate preview = %+v", preview)
	}
	if len(restored.queues["p1"]) != 1 || len(restored.tickets) != 1 ||
		len(restored.reservations) != 0 || restored.metrics.totalQueued != 0 {
		t.Fatal("preview mutated restored queue or admission state")
	}

	if cancelled, err := restored.CancelPending(
		snap.Queued[0].Token, queued.LogicalRequestID); err != nil || cancelled != 1 {
		t.Fatalf("restored ticket cancellation = %d, %v", cancelled, err)
	}
	grant := restored.WaitGrant(snap.Queued[0].Token, clk.now())
	if grant.Decision != GrantCancelled {
		t.Fatalf("late restored ticket result = %+v, want cancelled tombstone", grant)
	}
}

func TestRestoreRejectsAmbiguousQueuedSnapshotIndexes(t *testing.T) {
	base := baseID("p1")
	base.LogicalRequestID = "lr-duplicate"
	base.AttemptID = "a-duplicate"
	base.IdempotencyKey = "k-duplicate"

	for _, tc := range []struct {
		name   string
		queued []SnapshotQueueEntry
	}{
		{
			name: "duplicate token",
			queued: []SnapshotQueueEntry{
				{Token: "ticket-1", Identity: base},
				{Token: "ticket-1", Identity: func() RequestIdentity {
					id := base
					id.LogicalRequestID = "lr-other"
					id.AttemptID = "a-other"
					id.IdempotencyKey = "k-other"
					return id
				}()},
			},
		},
		{
			name: "duplicate attempt",
			queued: []SnapshotQueueEntry{
				{Token: "ticket-1", Identity: base},
				{Token: "ticket-2", Identity: base},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, werr := Restore(
				Config{GatewayCapacity: 1}, nil,
				Snapshot{Epoch: 1, Queued: tc.queued}, 2)
			if werr == nil || werr.Code != ErrInvalidRequest {
				t.Fatalf("ambiguous snapshot restore error = %v, want INVALID_REQUEST", werr)
			}
		})
	}
}

func TestRestorePreservesLiveReservationIdempotencyBinding(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	engine := NewEngine(Config{GatewayCapacity: 2}, clk.now)
	id := baseID("p1")
	id.LogicalRequestID = "lr-snapshot-idem"
	id.AttemptID = "a-snapshot-idem"
	id.IdempotencyKey = "k-snapshot-idem"
	first := engine.Acquire(id, time.Minute)
	if first.Decision != "admitted" {
		t.Fatalf("initial acquire = %+v", first)
	}
	snapshot := engine.Export()

	restored, _, werr := Restore(
		Config{GatewayCapacity: 2}, clk.now, snapshot, snapshot.Epoch+1)
	if werr != nil {
		t.Fatal(werr)
	}
	replay := restored.Acquire(id, time.Minute)
	if replay.Decision != "admitted" || replay.Reason != "idempotent-replay" ||
		replay.ReservationID != first.ReservationID {
		t.Fatalf("restored idempotent acquire = %+v, want original reservation %q",
			replay, first.ReservationID)
	}
	if len(restored.reservations) != 1 {
		t.Fatalf("restored live reservations = %d, want 1", len(restored.reservations))
	}

	conflicting := snapshot
	conflicting.Queued = []SnapshotQueueEntry{{
		Token: "conflicting-ticket", Identity: id,
	}}
	if _, _, werr := Restore(
		Config{GatewayCapacity: 2}, clk.now, conflicting, snapshot.Epoch+1); werr == nil ||
		werr.Code != ErrInvalidRequest {
		t.Fatalf("reservation/queue duplicate tuple restore error = %v, want INVALID_REQUEST", werr)
	}
}

// Restart recovery never blocks the valid owner: a restored reservation
// keeps its granting epoch and settles with it. Only an explicit
// RecoverAuthority fences it afterwards.
func TestStaleEpochFencingAfterRecovery(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{GatewayCapacity: 4}, clk.now)
	r := eng.Acquire(baseID("p1"), time.Minute)
	snap := eng.Export()
	eng2, _, werr := Restore(Config{GatewayCapacity: 4}, clk.now, snap, 3)
	if werr != nil {
		t.Fatal(werr)
	}
	// Valid owner is NOT blocked: the original granting epoch still settles.
	if err := eng2.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("restored owner blocked: %v", err)
	}
	// The restore raised the fail-closed gate (one live reservation was
	// reconstructed); reconcile the now-empty worker set to lower it.
	if _, werr := eng2.Reconcile(nil); werr != nil {
		t.Fatal(werr)
	}

	// A second reservation proves explicit fencing after recovery.
	r2id := baseID("p1")
	r2id.LogicalRequestID = "lr-fence"
	r2id.AttemptID = "a-fence"
	r2id.IdempotencyKey = "k-fence"
	r2id.PolicyGeneration = eng2.PolicyRevision()
	r2 := eng2.Acquire(r2id, time.Minute)
	if r2.Decision != "admitted" {
		t.Fatalf("post-restore acquire = %+v", r2)
	}
	if _, werr := eng2.RecoverAuthority(5); werr != nil {
		t.Fatal(werr)
	}
	if err := eng2.Release(r2.ReservationID, r2.Epoch, OutcomeSucceeded); err == nil || err.Code != ErrStaleEpoch {
		t.Fatalf("fenced release = %v, want STALE_EPOCH", err)
	}
}

// Policy publication installs a new policy revision without fencing: the
// authority epoch is untouched, the pre-install reservation keeps its
// release rights, and counters reconcile to zero. The runtime generation
// is opaque and never gates admission.
func TestPolicyPublicationPreservesReleaseRights(t *testing.T) {
	eng, _ := testEngine() // epoch 1, policy revision 1

	id := baseID("p1")
	id.RuntimeGeneration = 42 // opaque tag, unrelated to epoch/policy
	orig := eng.Acquire(id, time.Minute)
	if orig.Decision != "admitted" {
		t.Fatalf("acquire = %+v", orig)
	}
	if orig.Epoch != 1 || orig.PolicyRevision != 1 {
		t.Fatalf("grant stamps = %+v", orig)
	}

	// Runtime generations never gate: a far-future tag still admits.
	probe := baseID("p1")
	probe.LogicalRequestID = "lr-opaque"
	probe.AttemptID = "a-opaque"
	probe.IdempotencyKey = "k-opaque"
	probe.RuntimeGeneration = 999
	if r := eng.Acquire(probe, time.Minute); r.Decision != "admitted" {
		t.Fatalf("opaque runtime gated: %+v", r)
	} else if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("probe release: %v", err)
	}

	// Install policy revision 2: epoch untouched, nothing fenced.
	if dropped, werr := eng.PublishPolicy(2); werr != nil || dropped != 0 {
		t.Fatalf("publish = %d %v", dropped, werr)
	}
	if eng.Epoch() != 1 {
		t.Fatalf("policy publication moved epoch to %d", eng.Epoch())
	}
	if eng.PolicyRevision() != 2 {
		t.Fatalf("policy revision = %d", eng.PolicyRevision())
	}

	// The original reservation releases with its original epoch; the
	// opener's counters return to zero.
	if err := eng.Release(orig.ReservationID, orig.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("original release after policy install: %v", err)
	}

	// Stale-policy callers are rejected, never queued.
	stale := baseID("p1")
	stale.LogicalRequestID = "lr-stale-pol"
	stale.AttemptID = "a-stale-pol"
	stale.IdempotencyKey = "k-stale-pol"
	stale.PolicyGeneration = 1
	if r := eng.Acquire(stale, time.Minute); r.Decision != "rejected" || r.Reason != ErrStaleGeneration {
		t.Fatalf("stale policy = %+v, want rejected/STALE_GENERATION", r)
	}

	// Current-policy callers admit (runtime tag still opaque).
	cur := baseID("p1")
	cur.LogicalRequestID = "lr-cur"
	cur.AttemptID = "a-cur"
	cur.IdempotencyKey = "k-cur"
	cur.PolicyGeneration = 2
	cur.RuntimeGeneration = 7
	curR := eng.Acquire(cur, time.Minute)
	if curR.Decision != "admitted" || curR.PolicyRevision != 2 {
		t.Fatalf("current policy = %+v", curR)
	}
	if err := eng.Release(curR.ReservationID, curR.Epoch, OutcomeCancelled); err != nil {
		t.Fatalf("current release: %v", err)
	}

	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("gateway active after releases = %d, want 0", got)
	}

	// Non-monotonic policy installs are rejected.
	if _, werr := eng.PublishPolicy(2); werr == nil {
		t.Fatal("non-advancing policy revision accepted")
	}
	if _, werr := eng.PublishPolicy(1); werr == nil {
		t.Fatal("policy rollback accepted")
	}
}

// Uncertain restart is fail-closed: new grants are refused until the
// authoritative worker reconciles. Nothing is auto-released; unconfirmed
// permits stay held under conservative accounting.
func TestRestartRefusesGrantsUntilReconciled(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{GatewayCapacity: 4, ForegroundReserve: 0, DefaultProviderCap: 4}
	eng := NewEngine(cfg, clk.now)

	keep := baseID("p1")
	keep.LogicalRequestID = "lr-keep"
	keep.AttemptID = "a-keep"
	keep.IdempotencyKey = "k-keep"
	rKeep := eng.Acquire(keep, 30*time.Second) // will lapse -> uncertain
	if rKeep.Decision != "admitted" {
		t.Fatalf("keep = %+v", rKeep)
	}
	live := baseID("p1")
	live.LogicalRequestID = "lr-live"
	live.AttemptID = "a-live"
	live.IdempotencyKey = "k-live"
	rLive := eng.Acquire(live, time.Minute)
	if rLive.Decision != "admitted" {
		t.Fatalf("live = %+v", rLive)
	}
	clk.advance(time.Minute) // keep lapses -> uncertain

	snap := eng.Export()
	eng2, rep, werr := Restore(cfg, clk.now, snap, 4)
	if werr != nil {
		t.Fatal(werr)
	}
	if rep.Active != 1 || rep.Uncertain != 1 {
		t.Fatalf("report = %+v", rep)
	}
	if !eng2.IsRecoveryPending() {
		t.Fatal("recovery gate not raised with live reservations")
	}
	if got := eng2.GetCapacity().GatewayActive; got != 2 {
		t.Fatalf("restored active = %d, want 2 (uncertain still holds)", got)
	}

	// New grants are refused while the gate is raised — even with the
	// current policy and an arbitrary runtime tag.
	nid := baseID("p1")
	nid.LogicalRequestID = "lr-new"
	nid.AttemptID = "a-new"
	nid.IdempotencyKey = "k-new"
	nid.PolicyGeneration = eng2.PolicyRevision()
	nid.RuntimeGeneration = 99
	if r := eng2.Acquire(nid, time.Minute); r.Decision != "rejected" || r.Reason != ErrRecoveryPending {
		t.Fatalf("grant during recovery = %+v, want rejected/RECOVERY_PENDING", r)
	}
	if pv := eng2.PreviewAcquire(nid); pv.Decision != "rejected" || pv.Reason != ErrRecoveryPending {
		t.Fatalf("preview during recovery = %+v, want rejected/RECOVERY_PENDING", pv)
	}

	// The valid owner of the uncertain permit still settles with its
	// original epoch; the permit was never auto-released.
	if err := eng2.Release(rKeep.ReservationID, rKeep.Epoch, OutcomeUncertain); err != nil {
		t.Fatalf("uncertain owner release: %v", err)
	}

	// Reconcile with only the live permit confirmed: the gate lowers, the
	// unconfirmed (now released) permit needs no retention, and new grants
	// flow again.
	rrep, werr := eng2.Reconcile([]string{rLive.ReservationID})
	if werr != nil {
		t.Fatal(werr)
	}
	if rrep.Confirmed != 1 {
		t.Fatalf("reconcile = %+v, want 1 confirmed", rrep)
	}
	if eng2.IsRecoveryPending() {
		t.Fatal("recovery gate still raised after reconcile")
	}
	nid2 := baseID("p1")
	nid2.LogicalRequestID = "lr-new2"
	nid2.AttemptID = "a-new2"
	nid2.IdempotencyKey = "k-new2"
	nid2.PolicyGeneration = eng2.PolicyRevision()
	if r := eng2.Acquire(nid2, time.Minute); r.Decision != "admitted" {
		t.Fatalf("grant after reconcile = %+v, want admitted", r)
	} else if err := eng2.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("post-reconcile release: %v", err)
	}

	// Unconfirmed live permits are retained, never auto-released: restore
	// again, reconcile with an empty worker set, and prove the permit is
	// still held and still releasable by its owner.
	eng4, rep4, werr := Restore(cfg, clk.now, snap, snap.Epoch+10)
	if werr != nil {
		t.Fatal(werr)
	}
	_ = rep4
	rrep4, werr := eng4.Reconcile(nil) // worker confirms nothing
	if werr != nil {
		t.Fatal(werr)
	}
	if rrep4.Retained != 2 {
		t.Fatalf("reconcile empty = %+v, want 2 retained", rrep4)
	}
	if got := eng4.GetCapacity().GatewayActive; got != 2 {
		t.Fatalf("retained active = %d, want 2 (conservative accounting)", got)
	}
	// Both owners still settle with their original epochs.
	if err := eng4.Release(rKeep.ReservationID, rKeep.Epoch, OutcomeUncertain); err != nil {
		t.Fatalf("retained uncertain release: %v", err)
	}
	if err := eng4.Release(rLive.ReservationID, rLive.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("retained live release: %v", err)
	}
	if got := eng4.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active after retained releases = %d, want 0", got)
	}
}

// Fenced stale-epoch releases are a typed conflict: capacity is untouched
// and the reservation stays recorded (never silently dropped).
func TestStaleEpochReleaseIsTypedConflict(t *testing.T) {
	eng, _ := testEngine()
	r := eng.Acquire(baseID("p1"), time.Minute)
	if r.Decision != "admitted" {
		t.Fatalf("acquire = %+v", r)
	}

	n, werr := eng.RecoverAuthority(2)
	if werr != nil || n != 1 {
		t.Fatalf("recover = %d %v", n, werr)
	}

	// Stale-epoch release: typed conflict, capacity untouched.
	if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err == nil || err.Code != ErrStaleEpoch {
		t.Fatalf("fenced release = %v, want STALE_EPOCH", err)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("fenced release moved capacity: active = %d", got)
	}
	// Never silently dropped: still recorded, unreleased.
	obs, oerr := eng.Observe(r.ReservationID)
	if oerr != nil || !obs.Found || obs.Released {
		t.Fatalf("fenced reservation lost: %+v %v", obs, oerr)
	}
	if _, err := eng.RenewLease(r.ReservationID, r.Epoch, time.Minute); err == nil || err.Code != ErrStaleEpoch {
		t.Fatalf("fenced renew = %v, want STALE_EPOCH", err)
	}

	// Wrong-epoch release on a live reservation is the same typed
	// conflict without a capacity move; the correct epoch still settles.
	eng2, _ := testEngine()
	r2 := eng2.Acquire(baseID("p1"), time.Minute)
	if err := eng2.Release(r2.ReservationID, r2.Epoch+99, OutcomeSucceeded); err == nil || err.Code != ErrStaleEpoch {
		t.Fatalf("wrong-epoch release = %v, want STALE_EPOCH", err)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("wrong-epoch release moved capacity: active = %d", got)
	}
	if err := eng2.Release(r2.ReservationID, r2.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("correct-epoch release: %v", err)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active = %d, want 0", got)
	}

	// Authority recovery is monotonic.
	if _, err := eng.RecoverAuthority(2); err == nil {
		t.Fatal("non-advancing authority recovery accepted")
	}
	if _, err := eng.RecoverAuthority(1); err == nil {
		t.Fatal("authority epoch rollback accepted")
	}
}
