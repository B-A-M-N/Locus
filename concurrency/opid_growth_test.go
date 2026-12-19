package concurrency

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// The settlement reserve must not become an unlimited journal-
// allocation path.
//
// A caller can submit repeated unique operation IDs for a reservation
// that is ALREADY settled. Each request creates a new operation record
// without any new physical admission. The documented ceiling of
// maxOpRecords + maxOpSettlementReserve must actually hold.
//
// Required behaviour:
//   - Repeated ReleaseWithOp() against an already-settled reservation
//     with DIFFERENT operation IDs keeps memory bounded.
//   - A genuinely LIVE reservation can still be settled under the same
//     saturation, and the settlement survives a restart.
//   - Idempotent replay for an EXISTING operation ID still works.
//
// The distinction: the FIRST required terminal settlement of a live
// reservation is a real liability that must be journalable. A redundant
// operation against already-terminal state is not: the authoritative
// answer comes from the reservation/tombstone record.

func TestRedundantSettlementOpsDoNotGrowTheJournal(t *testing.T) {
	eng, _ := testEngine()
	r, replayed := eng.AcquireWithOp("op-grow-1",
		opTestID("p1", "lr-grow", "a-1", "idem-grow", "cli-grow"), time.Minute)
	if replayed || r.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v replayed=%v", r, replayed)
	}
	if werr, _ := eng.ReleaseWithOp("op-grow-rel-1", r.ReservationID,
		r.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("first release = %v", werr)
	}

	// Saturate the ordinary journal region with non-evictable evidence.
	eng.mu.Lock()
	for i := 0; len(eng.opLog) < maxOpRecords; i++ {
		eng.opLog[fmt.Sprintf("op-fill-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled,
			StoredAtUnixNano: eng.now().UnixNano(),
		}
	}
	eng.mu.Unlock()

	// Now issue many redundant settlements of the SAME already-settled
	// reservation, each with a fresh operation ID.
	const redundant = 4000
	for i := 0; i < redundant; i++ {
		werr, _ := eng.ReleaseWithOp(fmt.Sprintf("op-redundant-%d", i),
			r.ReservationID, r.Epoch, OutcomeSucceeded)
		// The verdict may be the idempotent already-settled signal or
		// a refusal; what must NOT happen is unbounded journal growth.
		if werr != nil && werr.Code != ErrAlreadyReleased {
			t.Fatalf("redundant release %d = %v, want already-released or a refusal", i, werr)
		}
	}

	eng.mu.Lock()
	size := len(eng.opLog)
	eng.mu.Unlock()
	ceiling := maxOpRecords + maxOpSettlementReserve
	if size > ceiling {
		t.Fatalf("op journal size = %d after %d redundant settlements, want <= %d",
			size, redundant, ceiling)
	}
}

func TestRedundantSettlementOpsKeepMemoryBoundedUnderFullSaturation(t *testing.T) {
	eng, clk := testEngine()
	r, _ := eng.AcquireWithOp("op-bnd-1",
		opTestID("p1", "lr-bnd", "a-1", "idem-bnd", "cli-bnd"), time.Minute)
	if r.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", r)
	}
	if werr, _ := eng.ReleaseWithOp("op-bnd-rel-1", r.ReservationID,
		r.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release = %v", werr)
	}

	// Fill with young, non-evictable terminal records: compaction can
	// free NOTHING, so only the reserve can absorb new records.
	eng.mu.Lock()
	for i := 0; len(eng.opLog) < maxOpRecords; i++ {
		eng.opLog[fmt.Sprintf("op-young-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled,
			StoredAtUnixNano: clk.now().UnixNano(),
		}
	}
	eng.mu.Unlock()

	for i := 0; i < 5000; i++ {
		eng.ReleaseWithOp(fmt.Sprintf("op-redund2-%d", i),
			r.ReservationID, r.Epoch, OutcomeSucceeded)
	}
	eng.mu.Lock()
	size := len(eng.opLog)
	eng.mu.Unlock()
	ceiling := maxOpRecords + maxOpSettlementReserve
	if size > ceiling {
		t.Fatalf("op journal size = %d, want <= %d", size, ceiling)
	}
}

func TestLiveReservationStillSettlesUnderSaturation(t *testing.T) {
	eng, clk := testEngine()
	// A live reservation whose settlement is REQUIRED.
	live, _ := eng.AcquireWithOp("op-live-settle",
		opTestID("p1", "lr-live-settle", "a-1", "idem-ls", "cli-ls"), time.Minute)
	if live.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", live)
	}

	// Saturate with young non-evictable records.
	eng.mu.Lock()
	for i := 0; len(eng.opLog) < maxOpRecords; i++ {
		eng.opLog[fmt.Sprintf("op-y2-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled,
			StoredAtUnixNano: clk.now().UnixNano(),
		}
	}
	eng.mu.Unlock()

	// The required settlement must succeed.
	werr, _ := eng.ReleaseWithOp("op-live-settle-rel", live.ReservationID,
		live.Epoch, OutcomeSucceeded)
	if werr != nil {
		t.Fatalf("required settlement under saturation = %v, want success", werr)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active after settlement = %d, want 0", got)
	}
	// Its op record is journaled so the replay is cheap.
	rep := eng.ObserveOp("op-live-settle-rel")
	if rep.Status != OpStatusSettled {
		t.Fatalf("settlement op = %+v, want settled", rep)
	}
}

func TestRedundantSettlementStillReportsTerminalState(t *testing.T) {
	// A redundant settlement against an already-terminal reservation
	// must still report the terminal truth (idempotent already-settled
	// signal), even when its own op record could not be journaled.
	eng, _ := testEngine()
	r, _ := eng.AcquireWithOp("op-term-1",
		opTestID("p1", "lr-term", "a-1", "idem-term", "cli-term"), time.Minute)
	if r.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", r)
	}
	if werr, _ := eng.ReleaseWithOp("op-term-rel", r.ReservationID,
		r.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release = %v", werr)
	}
	werr, _ := eng.ReleaseWithOp("op-term-rel-2", r.ReservationID,
		r.Epoch, OutcomeSucceeded)
	if werr == nil {
		t.Fatal("a second settlement of a settled reservation must report the terminal state")
	}
	if werr.Code != ErrAlreadyReleased && !strings.Contains(werr.Reason, "already") {
		t.Fatalf("second settlement = %v, want the already-released signal", werr)
	}
}
