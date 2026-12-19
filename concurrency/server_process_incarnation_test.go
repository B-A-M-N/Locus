package concurrency

import (
	"os"
	"testing"
	"time"
)

// A PID is not a process identity.
//
// The kernel reuses PIDs, so a long-lived authority could see a
// DIFFERENT process present the same (uid, pid) as the worker that
// owns a reservation. That later process would then inherit the
// earlier one's ownership -- it could release or renew a reservation
// it never held.
//
// Ownership is therefore bound to a PROCESS INCARNATION: the kernel's
// own record of when the PID started. The token is stable across a
// process's reconnects (so the worker keeps its rights) and differs
// for a later process that reuses the PID (so the later process is
// denied).

func TestTheProcessIncarnationTokenIsStableForALiveProcess(t *testing.T) {
	pid := uint32(os.Getpid())
	first := processStartToken(pid)
	if first == 0 {
		t.Skip("the platform does not expose a process start token")
	}
	second := processStartToken(pid)
	if first != second {
		t.Fatalf("the incarnation token changed for a live process: %d "+
			"then %d", first, second)
	}
}

func TestTheProcessIncarnationTokenIsZeroForAnUnknownProcess(t *testing.T) {
	// A PID that cannot exist: the token cannot be established, so the
	// peer is treated as UNVERIFIED.
	if got := processStartToken(0); got != 0 {
		t.Fatalf("token for pid 0 = %d, want 0", got)
	}
}

func TestTwoPeerKeysWithDifferentIncarnationsAreNotEqual(t *testing.T) {
	base := peerKey{uid: 1000, pid: 4242, start: 111}
	same := peerKey{uid: 1000, pid: 4242, start: 111}
	later := peerKey{uid: 1000, pid: 4242, start: 222}
	if !peerKeyEqual(base, same) {
		t.Fatal("the same incarnation must compare equal")
	}
	if peerKeyEqual(base, later) {
		t.Fatal("a DIFFERENT incarnation of the same PID must not " +
			"compare equal: that is exactly the PID-reuse case")
	}
}

func TestAReusedPIDCannotActAsTheOriginalOwner(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	srv, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{uid},
		AllowedUIDs:  []uint32{uid},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}

	// The ORIGINAL owner: this test process, with its real token.
	original := peerKey{uid: uid, pid: uint32(os.Getpid()),
		start: processStartToken(uint32(os.Getpid()))}
	if v := srv.ownRecord(original, ownRes, rsv.ReservationID); v != ownOK {
		t.Fatalf("ownRecord = %v, want ownOK", v)
	}
	if !srv.ownCheck(original, ownRes, rsv.ReservationID) {
		t.Fatal("the original owner must be recognised")
	}

	// A LATER process that reuses the same PID: the same uid and pid,
	// but a DIFFERENT incarnation token.
	reused := peerKey{uid: uid, pid: uint32(os.Getpid()),
		start: original.start + 1}
	if srv.ownCheck(reused, ownRes, rsv.ReservationID) {
		t.Fatal("a process that reused the PID must NOT be recognised " +
			"as the original owner")
	}
	if v := srv.ownRecord(reused, ownRes, rsv.ReservationID); v != ownConflict {
		t.Fatalf("ownRecord for a reused PID = %v, want ownConflict", v)
	}
	// The original binding survived the attempt.
	if !srv.ownCheck(original, ownRes, rsv.ReservationID) {
		t.Fatal("the original owner's binding must survive")
	}

	// The REAL connection (this test process, with its true token) is
	// still the owner, so its release succeeds: the incarnation
	// fencing must not break a legitimate owner's own settlement.
	rel := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "rel-1",
		Body: map[string]any{"reservation_id": rsv.ReservationID,
			"epoch": rsv.Epoch, "outcome": OutcomeSucceeded}})
	if !rel.Ok {
		t.Fatalf("the original owner's release = %+v, want ok", rel)
	}
}

func TestRecoveryClaimsAreBoundToTheProcessIncarnation(t *testing.T) {
	// The claim identity folds in the incarnation token, so a claim
	// made by one incarnation cannot be replayed by another that
	// reuses the PID.
	first := peerKey{uid: 1000, pid: 4242, start: 111}
	later := peerKey{uid: 1000, pid: 4242, start: 222}
	ids := []string{"rsv-1"}
	if recoveryClaimID(first, ids) == recoveryClaimID(later, ids) {
		t.Fatal("a recovery claim must be bound to the process " +
			"incarnation, not just to the PID")
	}
}
