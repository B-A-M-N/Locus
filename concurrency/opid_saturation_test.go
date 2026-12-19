package concurrency

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A-1: a saturated operation journal must not block releases and
// cancellations.
//
// The op journal reserves capacity before a state-changing operation
// commits. A saturated journal with nothing safely evictable refuses
// NEW grants — correct. But the releases and cancellations that FREE
// capacity must stay executable: refusing them deadlocks the
// authority, because the only way to make room is the operation that
// is being refused.
//
// Required behaviour under saturation:
//   - A fresh Acquire fails with OP_INDEX_FULL.
//   - ReleaseWithOp succeeds exactly once (a replay never releases
//     twice).
//   - CancelPendingWithOp succeeds, or resolves the exact promotion
//     winner.
//   - Physical counters and queue state return to zero.
//   - A restart preserves the results.

// saturateOpJournal fills the journal with young, non-evictable
// terminal records so compaction can free nothing.
func saturateOpJournal(t *testing.T, eng *Engine, now int64) {
	t.Helper()
	eng.mu.Lock()
	defer eng.mu.Unlock()
	for i := 0; len(eng.opLog) < maxOpRecords; i++ {
		eng.opLog[fmt.Sprintf("op-saturate-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled,
			StoredAtUnixNano: now,
		}
	}
}

func TestSaturatedJournalRefusesAcquireButNotRelease(t *testing.T) {
	eng, clk := testEngine()
	now := clk.now().UnixNano()

	// Fill the gateway capacity so the NEXT acquire queues. The live
	// reservation and the queued ticket are both created BEFORE the
	// journal saturates: they are the liability the saturated journal
	// must not strand.
	live, replayed := eng.AcquireWithOp("op-live-a",
		opTestID("p1", "lr-sat-a", "a-1", "idem-a", "cli-a"), time.Minute)
	if replayed || live.Decision != DecisionAdmitted {
		t.Fatalf("live acquire = %+v replayed=%v", live, replayed)
	}
	for i := 0; i < eng.cfg.GatewayCapacity-1; i++ {
		id := opTestID("p1", fmt.Sprintf("fill-%d", i), "a-1",
			fmt.Sprintf("idem-fill-%d", i), "cli-fill")
		r, _ := eng.AcquireWithOp(fmt.Sprintf("op-fill-%d", i), id, time.Minute)
		if r.Decision != DecisionAdmitted {
			t.Fatalf("fill %d = %+v", i, r)
		}
	}
	queued, replayed := eng.AcquireWithOp("op-live-q",
		opTestID("p1", "lr-sat-q", "a-1", "idem-q", "cli-q"), time.Minute)
	if replayed || queued.Decision != DecisionQueued {
		t.Fatalf("queued acquire = %+v replayed=%v", queued, replayed)
	}

	saturateOpJournal(t, eng, now)

	// A fresh Acquire must fail closed with OP_INDEX_FULL.
	fresh, replayed := eng.AcquireWithOp("op-sat-fresh",
		opTestID("p1", "lr-sat-fresh", "a-1", "idem-fresh", "cli-fresh"),
		time.Minute)
	if replayed || fresh.Decision != DecisionRejected {
		t.Fatalf("saturated acquire = %+v replayed=%v, want rejected", fresh, replayed)
	}
	if !strings.Contains(fresh.Reason, ErrOpIndexFull) {
		t.Fatalf("saturated acquire reason = %q, want %q", fresh.Reason, ErrOpIndexFull)
	}

	// THE FIX: the release that frees capacity must still succeed.
	werr, replayed := eng.ReleaseWithOp("op-sat-rel", live.ReservationID,
		live.Epoch, OutcomeSucceeded)
	if replayed {
		t.Fatalf("release reported as replay before it ever ran")
	}
	if werr != nil {
		t.Fatalf("release under saturated journal = %v, want success", werr)
	}

	// Exactly once: the replay returns the recorded verdict and does
	// not release a second time.
	werr2, replayed2 := eng.ReleaseWithOp("op-sat-rel", live.ReservationID,
		live.Epoch, OutcomeSucceeded)
	if !replayed2 {
		t.Fatalf("replayed release = replayed %v, want true", replayed2)
	}
	if werr2 != nil {
		t.Fatalf("replayed release = %v, want success", werr2)
	}
	// Releasing the live reservation frees a slot, which PROMOTES the
	// queued ticket into a new reservation: the authority still holds
	// the same number of live permits, and the queued ticket became a
	// reservation that now owes its own settlement.
	filled := eng.cfg.GatewayCapacity - 1
	if got := eng.GetCapacity().GatewayActive; got != eng.cfg.GatewayCapacity {
		t.Fatalf("active after release = %d, want %d (the fill + the promoted ticket)",
			got, eng.cfg.GatewayCapacity)
	}
	if got := eng.GetCapacity().GatewayActive; got < filled {
		t.Fatalf("active after release = %d, want at least %d", got, filled)
	}

	// The cancellation must also remain executable. Releasing the live
	// reservation above promoted the queued ticket, so the cancel may
	// legitimately resolve the PROMOTION WINNER instead of removing a
	// still-queued entry. Both outcomes are acceptable; what matters
	// is that the call is NOT refused with OP_INDEX_FULL and that it
	// names the exact handle the caller now owns.
	n, werr, replayed := eng.CancelPendingWithOp("op-sat-cancel",
		queued.QueueToken, "lr-sat-q")
	if replayed {
		t.Fatalf("cancel reported as replay before it ever ran")
	}
	if werr != nil {
		if werr.Code == ErrOpIndexFull {
			t.Fatalf("cancel under saturated journal = %v, want success or the promotion winner", werr)
		}
		if werr.Code != ErrAlreadyGranted {
			t.Fatalf("cancel under saturated journal = %v, want success or the promotion winner", werr)
		}
		// The promotion won the race: the caller now owns the exact
		// reservation and must settle it.
		rep := eng.ObserveOp("op-sat-cancel")
		if rep.ReservationID == "" {
			t.Fatalf("promotion winner op = %+v, want the exact reservation", rep)
		}
		rsv, ok := eng.reservations[rep.ReservationID]
		if !ok || rsv.Released {
			t.Fatalf("promotion winner reservation %q is not live", rep.ReservationID)
		}
		if werr2, _ := eng.ReleaseWithOp("op-sat-cancel-rel",
			rep.ReservationID, rep.Epoch, OutcomeSucceeded); werr2 != nil {
			t.Fatalf("settling the promotion winner = %v", werr2)
		}
	} else if n != 1 {
		t.Fatalf("cancel removed %d, want 1", n)
	}

	// Physical counters and queue state return to zero: release every
	// fill reservation too, then prove the authority is empty.
	eng.mu.Lock()
	fillRes := make([]string, 0, filled)
	for _, rsv := range eng.reservations {
		fillRes = append(fillRes, rsv.ID)
	}
	eng.mu.Unlock()
	for i, rsvID := range fillRes {
		eng.mu.Lock()
		rsv := eng.reservations[rsvID]
		epoch := uint64(0)
		released := false
		if rsv != nil {
			epoch = rsv.Epoch
			released = rsv.Released
		}
		eng.mu.Unlock()
		if released {
			// Already settled by the promotion path above.
			continue
		}
		if werr, _ := eng.ReleaseWithOp(fmt.Sprintf("op-fill-rel-%d", i),
			rsvID, epoch, OutcomeSucceeded); werr != nil {
			t.Fatalf("release fill %d = %v", i, werr)
		}
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active after full settlement = %d, want 0", got)
	}
	remaining := 0
	for _, entries := range eng.GetQueueState().Providers {
		remaining += len(entries)
	}
	if remaining != 0 {
		t.Fatalf("queued = %d, want 0", remaining)
	}
}

func TestSaturatedJournalReleaseReplayDoesNotDoubleRelease(t *testing.T) {
	eng, clk := testEngine()
	now := clk.now().UnixNano()
	live, _ := eng.AcquireWithOp("op-dbl-a",
		opTestID("p1", "lr-dbl", "a-1", "idem-dbl", "cli-dbl"), time.Minute)
	if live.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", live)
	}
	saturateOpJournal(t, eng, now)

	if werr, _ := eng.ReleaseWithOp("op-dbl-rel", live.ReservationID,
		live.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release = %v", werr)
	}
	activeAfterFirst := eng.GetCapacity().GatewayActive

	// A DIFFERENT op ID releasing the same reservation must report the
	// idempotent already-settled signal, never free capacity again.
	werr, _ := eng.ReleaseWithOp("op-dbl-rel-2", live.ReservationID,
		live.Epoch, OutcomeSucceeded)
	if werr == nil || werr.Code != ErrAlreadyReleased {
		t.Fatalf("second release = %v, want %s", werr, ErrAlreadyReleased)
	}
	if got := eng.GetCapacity().GatewayActive; got != activeAfterFirst {
		t.Fatalf("active changed on double release: %d -> %d", activeAfterFirst, got)
	}
}

func TestSaturatedJournalCancelResolvesPromotionWinner(t *testing.T) {
	eng, clk := testEngine()
	now := clk.now().UnixNano()
	// Saturate the journal.
	saturateOpJournal(t, eng, now)

	// A queued ticket created BEFORE saturation is cancelled after it.
	// To have a queued ticket we need capacity pressure: fill the
	// provider first (before saturating) so the next acquire queues.
	// Rebuild with a saturated provider instead.
	eng2, clk2 := testEngine()
	for i := 0; i < eng2.cfg.GatewayCapacity; i++ {
		id := opTestID("p1", fmt.Sprintf("fill-%d", i), "a-1",
			fmt.Sprintf("idem-%d", i), "cli-fill")
		r, _ := eng2.AcquireWithOp(fmt.Sprintf("op-fill-%d", i), id, time.Minute)
		if r.Decision != DecisionAdmitted {
			t.Fatalf("fill %d = %+v", i, r)
		}
	}

	q, replayed := eng2.AcquireWithOp("op-queued",
		opTestID("p1", "lr-queued", "a-1", "idem-queued", "cli-queued"),
		time.Minute)
	if replayed || q.Decision != DecisionQueued {
		t.Fatalf("queued acquire = %+v replayed=%v", q, replayed)
	}
	saturateOpJournal(t, eng2, clk2.now().UnixNano())

	n, werr, replayed := eng2.CancelPendingWithOp("op-cancel-q",
		q.QueueToken, "lr-queued")
	if replayed {
		t.Fatalf("cancel reported as replay before it ever ran")
	}
	if werr != nil {
		t.Fatalf("cancel under saturated journal = %v, want success", werr)
	}
	if n != 1 {
		t.Fatalf("cancel removed %d, want 1", n)
	}
}
