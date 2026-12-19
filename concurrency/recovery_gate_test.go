package concurrency

import (
	"testing"
	"time"
)

// C-3: partial recovery readiness and admission semantics must agree.
//
// Reconcile() lowered the engine's recoveryPending flag even when it
// reported RETAINED, unconfirmed reservations. The gateway's readiness
// checker correctly treats retained or uncertain reservations as
// blocking — but the engine's own fitsLocked() consulted
// recoveryPending, not the gateway readiness result. That permitted a
// discrepancy: readiness could say 503 while the sidecar admitted more
// work into unused physical capacity.
//
// Decided contract (fail-closed): the admission recovery gate stays
// raised until the outstanding-liability state meets the policy for
// resuming service. Partial-recovery admission is NOT supported.
//
// Required behaviour:
//   - After a restart with one confirmed and one retained reservation,
//     a fresh acquire is refused BEFORE reconciliation.
//   - After reconciling with a reservation still outstanding, the
//     acquire is STILL refused.
//   - Once the outstanding liability is resolved (settled or fenced),
//     the acquire is admitted.

func TestRecoveryGateStaysRaisedWhileReservationsRetained(t *testing.T) {
	eng, _ := testEngine()

	// Simulate the post-restart state: two outstanding reservations,
	// one confirmed live by the worker and one not.
	eng.mu.Lock()
	for i := 0; i < 2; i++ {
		id := opTestID("p1", "recov-"+string(rune('a'+i)), "a-1",
			"idem-recov-"+string(rune('a'+i)), "cli-recov")
		rsv := &reservation{
			ID: "rsv-recov-" + string(rune('a'+i)), Epoch: eng.epoch,
			PolicyRevision: eng.policyRevision, Identity: id,
			AcquiredAt: eng.now(), LeaseDeadline: eng.now().Add(time.Minute),
		}
		eng.reservations[rsv.ID] = rsv
	}
	eng.recoveryPending = true
	eng.mu.Unlock()

	// Before reconciliation: a fresh acquire is refused.
	fresh, replayed := eng.AcquireWithOp("op-recov-1",
		opTestID("p1", "lr-recov-fresh", "a-1", "idem-fresh", "cli-fresh"),
		time.Minute)
	if replayed || fresh.Decision != DecisionRejected {
		t.Fatalf("acquire before reconcile = %+v replayed=%v, want rejected", fresh, replayed)
	}

	// Reconcile with ONE confirmed and ONE outstanding.
	rep, werr := eng.Reconcile([]string{"rsv-recov-a"})
	if werr != nil {
		t.Fatalf("reconcile = %v", werr)
	}
	if rep.Confirmed != 1 {
		t.Fatalf("confirmed = %d, want 1", rep.Confirmed)
	}
	if rep.Retained != 1 {
		t.Fatalf("retained = %d, want 1", rep.Retained)
	}

	// The gate must STILL be raised: one reservation remains
	// outstanding, so admitting new work would contradict the
	// fail-closed recovery policy the gateway readiness reports.
	if !eng.IsRecoveryPending() {
		t.Fatal("the recovery gate must stay raised while a reservation is retained")
	}
	after, replayed := eng.AcquireWithOp("op-recov-2",
		opTestID("p1", "lr-recov-after", "a-1", "idem-after", "cli-after"),
		time.Minute)
	if replayed || after.Decision != DecisionRejected {
		t.Fatalf("acquire after partial reconcile = %+v replayed=%v, want rejected", after, replayed)
	}
	// The retained reservation keeps holding its capacity: the gate
	// refuses NEW work, it never releases the outstanding liability.
	if got := len(eng.reservations); got != 2 {
		t.Fatalf("reservations = %d, want 2 (nothing is auto-released)", got)
	}

	// Resolve EVERY outstanding liability: the retained one AND the
	// confirmed-live one. A confirmed-live reservation is still held
	// capacity — it is only settled when its owner releases it.
	for _, rsvID := range []string{"rsv-recov-a", "rsv-recov-b"} {
		eng.mu.Lock()
		rsv := eng.reservations[rsvID]
		epoch := uint64(0)
		if rsv != nil {
			epoch = rsv.Epoch
		}
		eng.mu.Unlock()
		if werr := eng.Release(rsvID, epoch, OutcomeSucceeded); werr != nil {
			t.Fatalf("release %s = %v", rsvID, werr)
		}
	}

	// The liabilities are resolved: the gate may lower and the fresh
	// acquire is admitted.
	if _, werr := eng.Reconcile(nil); werr != nil {
		t.Fatalf("second reconcile = %v", werr)
	}
	if eng.IsRecoveryPending() {
		t.Fatal("the recovery gate must lower once every liability is resolved")
	}
	admitted, replayed := eng.AcquireWithOp("op-recov-3",
		opTestID("p1", "lr-recov-admitted", "a-1", "idem-admitted", "cli-admitted"),
		time.Minute)
	if replayed || admitted.Decision != DecisionAdmitted {
		t.Fatalf("acquire after full reconcile = %+v replayed=%v, want admitted", admitted, replayed)
	}
}

func TestRecoveryGateLowersWhenEverythingConfirmed(t *testing.T) {
	eng, _ := testEngine()
	eng.mu.Lock()
	for i := 0; i < 2; i++ {
		id := opTestID("p1", "conf-"+string(rune('a'+i)), "a-1",
			"idem-conf-"+string(rune('a'+i)), "cli-conf")
		eng.reservations["rsv-conf-"+string(rune('a'+i))] = &reservation{
			ID: "rsv-conf-" + string(rune('a'+i)), Epoch: eng.epoch,
			PolicyRevision: eng.policyRevision, Identity: id,
			AcquiredAt: eng.now(), LeaseDeadline: eng.now().Add(time.Minute),
		}
	}
	eng.recoveryPending = true
	eng.mu.Unlock()

	rep, werr := eng.Reconcile([]string{"rsv-conf-a", "rsv-conf-b"})
	if werr != nil {
		t.Fatalf("reconcile = %v", werr)
	}
	if rep.Confirmed != 2 || rep.Retained != 0 {
		t.Fatalf("report = %+v, want 2 confirmed, 0 retained", rep)
	}
	if eng.IsRecoveryPending() {
		t.Fatal("the recovery gate must lower when every reservation is confirmed")
	}
}
