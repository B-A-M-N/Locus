package concurrency

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// The recovery ownership transfer must be ATOMIC and HONEST.
//
// The previous implementation called ownRecord() for each reservation
// and ignored the verdict, then reported
//
//	body["transferred"] = len(transferSet)
//
// so the API could claim a successful transfer when ownRecord() had
// returned ownConflict (another worker owns the identity) or ownFull
// (the ownership index is saturated). The recovering worker then never
// received the ownership it was told it had, and the reservation was
// stuck.
//
// These tests pin the corrected contract:
//
//   - a transfer whose binding FAILS is refused, never reported as
//     transferred;
//   - the reported count is the number of identities ACTUALLY rebound;
//   - a surviving old-worker binding is a conflict;
//   - an ownership index at capacity refuses the transfer;
//   - a failed transfer does not lower the recovery gate.

// distinctPeerID returns a peer key that differs from the current
// process's, so a test can simulate "another worker".
func distinctPeerID() peerKey {
	return peerKey{uid: uint32(os.Geteuid()), pid: uint32(os.Getpid()) + 100000}
}

func TestReconcileReportsOnlyIdentitiesActuallyRebound(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	// A SURVIVING OLD-WORKER binding owns the reservation. The
	// recovering worker is a DIFFERENT peer, so the transfer must be
	// refused rather than silently overwriting the old owner.
	old := distinctPeerID()
	srv.ownRecord(old, ownRes, rsv.ReservationID)
	if lid, ok := eng.ReservationLogicalRequest(rsv.ReservationID); ok {
		srv.ownRecord(old, ownLid, lid)
	}

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids": []any{rsv.ReservationID}}})
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want refusal: the reservation is "+
			"owned by another worker", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrPeerDenied {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error, ErrPeerDenied)
	}
	// The old owner's binding was NOT overwritten.
	if !srv.ownCheck(old, ownRes, rsv.ReservationID) {
		t.Fatal("the old worker's binding must survive a refused transfer")
	}
}

func TestReconcileRefusesWhenTheOwnershipIndexIsFull(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	// Saturate the ownership index with an unrelated key, so the
	// transfer's NEW binding cannot be recorded.
	srv.ownCap = 1
	srv.ownRecord(distinctPeerID(), ownRes, "some-other-reservation")

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids": []any{rsv.ReservationID}}})
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want refusal: the ownership index is "+
			"full, so the transfer cannot be completed", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrOwnershipUnavailable {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error,
			ErrOwnershipUnavailable)
	}
}

func TestReconcileRefusesAReservationThatIsNotLive(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	// Release it: the reservation is terminal, so there is nothing to
	// transfer. A transfer must not report a rebinding of a selector
	// that holds nothing.
	if werr := eng.Release(rsv.ReservationID, rsv.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release = %+v", werr)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids": []any{rsv.ReservationID}}})
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want refusal: the reservation is not "+
			"live", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrNotFound {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error, ErrNotFound)
	}
}

func TestReconcileReportsTheNumberActuallyRebound(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids": []any{rsv.ReservationID}}})
	if !rec.Ok {
		t.Fatalf("reconcile = %+v, want ok", rec)
	}
	transferred, _ := rec.Body["transferred"].(float64)
	if int(transferred) != 1 {
		t.Fatalf("transferred = %v, want 1", transferred)
	}
	requested, _ := rec.Body["requested"].(float64)
	if int(requested) != 1 {
		t.Fatalf("requested = %v, want 1", requested)
	}
}

// A recovery claim must be BOUNDED and LIFECYCLE-FENCED: an
// authorized worker must not be able to retain claims until the daemon
// restarts, and a stale claim must not transfer ownership.
func TestRecoveryClaimsAreBoundedPerWorker(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	for i := 0; i < maxRecoveryClaimsPerWorker+3; i++ {
		rsvID := fmt.Sprintf("rsv-%d-%d", i, os.Getpid())
		r := roundTrip(t, sock, &Envelope{V: 1, Op: OpClaimRecovery,
			ID: "c", Body: map[string]any{
				"reservation_ids": []any{rsvID}}})
		if i < maxRecoveryClaimsPerWorker {
			if !r.Ok {
				t.Fatalf("claim %d = %+v, want ok", i, r)
			}
			continue
		}
		if r.Ok {
			t.Fatalf("claim %d = %+v, want refusal: the per-worker claim "+
				"budget is exhausted", i, r)
		}
		if r.Error == nil || r.Error.Code != ErrOwnershipUnavailable {
			t.Fatalf("claim %d error = %+v, want %s", i, r.Error,
				ErrOwnershipUnavailable)
		}
	}
}

func TestRecoveryClaimTotalBudgetIsBounded(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	// Fill the total budget directly (distinct peers so the
	// per-worker budget is not the binding constraint).
	for i := 0; i < maxRecoveryClaims; i++ {
		srv.ownMu.Lock()
		srv.recordRecoveryClaimLocked(peerKey{uid: operatorUID,
			pid: uint32(i + 1)}, []string{"rsv"}, "claim-"+string(rune(i)))
		srv.ownMu.Unlock()
	}
	srv.ownMu.Lock()
	n := len(srv.recoveryClaims)
	srv.ownMu.Unlock()
	if n != maxRecoveryClaims {
		t.Fatalf("claims = %d, want %d", n, maxRecoveryClaims)
	}
	// One more claim from a fresh peer must be refused.
	r := roundTrip(t, sock, &Envelope{V: 1, Op: OpClaimRecovery,
		ID: "c", Body: map[string]any{"reservation_ids": []any{"rsv-x"}}})
	if r.Ok {
		t.Fatalf("claim = %+v, want refusal: the total claim budget is "+
			"exhausted", r)
	}
	if r.Error == nil || r.Error.Code != ErrOwnershipUnavailable {
		t.Fatalf("claim error = %+v, want %s", r.Error,
			ErrOwnershipUnavailable)
	}
}

func TestExpiredRecoveryClaimCannotTransferOwnership(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	// A claim made long ago is STALE: the operator must not be able
	// to act on it.
	stale := &recoveryClaim{worker: peerKey{uid: operatorUID, pid: 4242},
		ids: []string{rsv.ReservationID},
		at:  time.Now().Add(-2 * recoveryClaimTTL).UnixNano()}
	srv.ownMu.Lock()
	srv.recoveryClaims["stale-claim"] = stale
	srv.ownMu.Unlock()

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": "stale-claim"}})
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want refusal: the claim is expired", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrInvalidRequest {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error, ErrInvalidRequest)
	}
}

// A FAILED recovery transaction must not leave the claim retained:
// the worker must re-claim, not reuse a stale intent.
func TestFailedReconcileConsumesTheClaim(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	claimID, _, _ := claimFromChild(t, sock, rsv.ReservationID)

	// A reconcile naming a reservation OUTSIDE the claim is refused.
	otherID := baseID("p1")
	otherID.LogicalRequestID = "lr-2"
	otherID.AttemptID = "a-2"
	otherID.IdempotencyKey = "idem-2"
	other := eng.Acquire(otherID, time.Minute)
	if other.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", other)
	}
	first := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids":   []any{other.ReservationID},
			"recovery_claim_id": claimID}})
	if first.Ok {
		t.Fatalf("reconcile = %+v, want refusal", first)
	}
	// The claim was CONSUMED by the failed attempt, so replaying it
	// is refused: a captured claim id cannot be reused.
	second := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-2", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": claimID}})
	if second.Ok {
		t.Fatal("a consumed recovery claim must be refused")
	}
	if second.Error == nil || second.Error.Code != ErrInvalidRequest {
		t.Fatalf("second reconcile error = %+v, want %s", second.Error,
			ErrInvalidRequest)
	}
}

// The recovering worker's claim is CONTROL traffic: it must be able to
// reach the server even when every ordinary connection slot is held
// by a long wait. Without that, a recovering worker could receive
// SERVER_BUSY and the operator's Reconcile would have no claim to
// transfer.
func TestClaimRecoveryIsControlTraffic(t *testing.T) {
	if !isControlOp(OpClaimRecovery) {
		t.Fatal("ClaimRecovery must be classified as control traffic: " +
			"a recovering worker must be able to reach the server " +
			"under ordinary-traffic saturation")
	}
}

// The audit requires a negative test for a PARTIALLY VALID reservation
// set: some ids are live and rebindable, others are not.
//
// The transfer must be ALL OR NOTHING. A set where one reservation is
// already terminal and another is live must not transfer the live one
// and report a partial success: the reported count must match what
// was actually rebound, and the un-rebound reservation must remain
// unaccounted for.
func TestAPartiallyValidReservationSetIsRefused(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	// Two reservations: one live, one already settled.
	live := eng.Acquire(baseID("p1"), time.Minute)
	if live.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", live)
	}
	otherID := baseID("p1")
	otherID.LogicalRequestID = "lr-2"
	otherID.AttemptID = "a-2"
	otherID.IdempotencyKey = "idem-2"
	dead := eng.Acquire(otherID, time.Minute)
	if dead.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", dead)
	}
	if werr := eng.Release(dead.ReservationID, dead.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release = %+v", werr)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids": []any{live.ReservationID, dead.ReservationID}}})
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want refusal: the set is only "+
			"partially valid", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrNotFound {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error, ErrNotFound)
	}
	// The LIVE reservation was NOT rebound: the transfer is all or
	// nothing.
	if srv.ownCheck(peerKey{uid: operatorUID, pid: uint32(os.Getpid())},
		ownRes, live.ReservationID) {
		t.Fatal("a partially valid set must not transfer the valid part")
	}
	// The recovery gate was NOT lowered by the refused transfer.
	if !eng.IsRecoveryPending() {
		t.Fatal("a refused transfer must leave the recovery gate raised")
	}
}

// The audit requires a negative test for a RECONCILIATION FAILURE:
// the ENGINE rejects the reconcile, and the server must report the
// failure without transferring ownership.
func TestAReconciliationFailureDoesNotTransferOwnership(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	// A MALFORMED reservation id is rejected by the engine, which is
	// the reconciliation-failure path: the engine refuses the set
	// before it changes anything.
	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids": []any{""}}})
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want a refusal for a malformed id", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrInvalidRequest {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error,
			ErrInvalidRequest)
	}
	// No ownership was transferred by the failed reconciliation.
	if srv.ownCheck(peerKey{uid: operatorUID, pid: uint32(os.Getpid())},
		ownRes, rsv.ReservationID) {
		t.Fatal("a failed reconciliation must transfer no ownership")
	}
	// And the gate is still raised: a failed reconciliation must not
	// lower it.
	if !eng.IsRecoveryPending() {
		t.Fatal("a failed reconciliation must leave the recovery gate " +
			"raised")
	}
}

// A worker may claim a reservation it does not yet own (a WAL-restored
// one), but it may NOT claim a reservation OWNED BY ANOTHER WORKER:
// that permit is already accounted for, and moving it would take it
// away from its owner.
func TestAClaimOutsideTheWorkersRecoveryScopeIsRefused(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	// Another worker owns the reservation.
	other := distinctPeerID()
	srv.ownRecord(other, ownRes, rsv.ReservationID)

	// A claim naming it is refused.
	claim := roundTrip(t, sock, &Envelope{V: 1, Op: OpClaimRecovery,
		ID: "c-1", Body: map[string]any{
			"reservation_ids": []any{rsv.ReservationID}}})
	if claim.Ok {
		t.Fatalf("claim = %+v, want refusal: the reservation is owned by "+
			"another worker", claim)
	}
	if claim.Error == nil || claim.Error.Code != ErrPeerDenied {
		t.Fatalf("claim error = %+v, want %s", claim.Error, ErrPeerDenied)
	}

	// A claim naming an UNOWNED reservation is allowed: that is the
	// WAL-restored case the claim exists for.
	otherID := baseID("p1")
	otherID.LogicalRequestID = "lr-2"
	otherID.AttemptID = "a-2"
	otherID.IdempotencyKey = "idem-2"
	unowned := eng.Acquire(otherID, time.Minute)
	if unowned.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", unowned)
	}
	claim2 := roundTrip(t, sock, &Envelope{V: 1, Op: OpClaimRecovery,
		ID: "c-2", Body: map[string]any{
			"reservation_ids": []any{unowned.ReservationID}}})
	if !claim2.Ok {
		t.Fatalf("claim = %+v, want ok: an unowned reservation is in "+
			"scope (it may be WAL-restored)", claim2)
	}
}
