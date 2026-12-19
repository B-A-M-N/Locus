package concurrency

import (
	"fmt"
	"testing"
	"time"
)

// A-2: WAL replay must respect the same retention rules as live
// execution.
//
// The live op journal is bounded (maxOpRecords) and lifecycle-aware:
// only terminal records older than the replay window whose capacity is
// provably released may compact. But RecoverFromLedger() replays EVERY
// WAL record and rebuildOpLocked() inserts each distinct operation
// directly into e.opLog, with no replay-time bound and no compaction
// pass. Historical operations compacted from memory reappear after a
// restart, so the in-memory index is unbounded after replay.
//
// Required behaviour:
//   - The replayed index is bounded.
//   - Every operation backed by live or uncertain capacity stays
//     resolvable.
//   - No reservation is duplicated.
//   - If the retained LIVE evidence alone exceeds the memory bound,
//     startup fails explicitly rather than silently discarding it.

// TestReplayBoundsOpIndexAndKeepsLiveEvidence generates more than
// twice the live journal bound of durable operation records — live and
// old terminal records mixed — then restarts and proves the in-memory
// index is bounded while live operations remain resolvable.
func TestReplayBoundsOpIndexAndKeepsLiveEvidence(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 64, ForegroundReserve: 0,
		DefaultProviderCap: 64, MaxQueueDepth: 64, PerClientQueueLimit: 64,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)

	// One LIVE reservation whose op record must survive replay.
	liveID := ledgerTestID("p1", "live")
	live, replayed := eng.AcquireWithOp("op-replay-live", liveID, time.Minute)
	if replayed || live.Decision != DecisionAdmitted {
		t.Fatalf("live acquire = %+v replayed=%v", live, replayed)
	}

	// Many OLD TERMINAL records: settled long ago, far outside the
	// replay window. Live execution would have compacted them.
	old := clk.now().UnixNano() - int64(opReplayWindow) - int64(time.Hour)
	eng.mu.Lock()
	for i := 0; i < maxOpRecords*2; i++ {
		eng.opLog[fmt.Sprintf("op-old-%d", i)] = &opRecord{
			Op: OpRelease, Status: OpStatusSettled, StoredAtUnixNano: old,
		}
	}
	eng.mu.Unlock()

	// Durably record the old terminal records in the WAL so the
	// replay really sees them. Each is a standalone op outcome with no
	// physical transition of its own.
	for i := 0; i < maxOpRecords*2; i++ {
		rec := LedgerRecord{Kind: LedgerKindOp, OpID: fmt.Sprintf("op-old-%d", i),
			OpType: OpRelease, OpFingerprint: "fp-old", OpStatus: OpStatusSettled,
			OpStoredAtUnixNano: old}
		if werr := eng.walLocked(rec); werr != nil {
			t.Fatalf("wal append %d = %v", i, werr)
		}
	}

	eng2, rep, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatalf("replay = %v", rerr)
	}
	defer eng2.Ledger().Close()

	eng2.mu.Lock()
	size := len(eng2.opLog)
	hasLive := false
	for id, r := range eng2.opLog {
		if id == "op-replay-live" {
			hasLive = true
			_ = r
		}
	}
	eng2.mu.Unlock()

	if size > maxOpRecords+maxOpSettlementReserve {
		t.Fatalf("replayed op index size = %d, want bounded by %d",
			size, maxOpRecords+maxOpSettlementReserve)
	}
	if !hasLive {
		t.Fatal("the live operation must remain resolvable after replay")
	}
	// The live reservation is still resolvable through its op record.
	liveRep := eng2.ObserveOp("op-replay-live")
	if liveRep.Status != OpStatusGranted || liveRep.ReservationID != live.ReservationID {
		t.Fatalf("live op after replay = %+v, want granted %q", liveRep, live.ReservationID)
	}
	// No reservation is duplicated: exactly the one live reservation.
	if got := eng2.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active after replay = %d, want 1 (no duplication)", got)
	}
	if rep.Active != 1 {
		t.Fatalf("replay report active = %d, want 1", rep.Active)
	}
}

// TestReplayFailsClosedWhenLiveEvidenceExceedsBound proves the
// explicit-failure requirement: when the RETAINED LIVE evidence alone
// exceeds the memory bound, startup must fail explicitly rather than
// silently discarding it.
func TestReplayFailsClosedWhenLiveEvidenceExceedsBound(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 8, ForegroundReserve: 0,
		DefaultProviderCap: 8, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)

	// The retained LIVE evidence is deliberately larger than the
	// journal bound. Live admission cannot create this state (the
	// settlement reserve refuses it — see the A-1 budget), so the
	// ledger is written directly: this models a ledger produced by an
	// older or differently-bounded authority.
	bulk := maxOpRecords + maxOpSettlementReserve + 16
	for i := 0; i < bulk; i++ {
		id := ledgerTestID("p1", fmt.Sprintf("bulk-%d", i))
		rec := admitLedgerRecord(&reservation{
			ID: fmt.Sprintf("rsv-bulk-%d", i), Epoch: 1, PolicyRevision: 1,
			Identity: id, AcquiredAt: clk.now(),
			LeaseDeadline: clk.now().Add(time.Minute),
		})
		rec.OpID = fmt.Sprintf("op-bulk-%d", i)
		rec.OpType = OpAcquire
		rec.OpFingerprint = "fp-bulk"
		rec.OpStatus = OpStatusGranted
		rec.OpStoredAtUnixNano = clk.now().UnixNano()
		if werr := eng.walLocked(rec); werr != nil {
			t.Fatalf("wal append %d = %v", i, werr)
		}
	}

	_, _, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr == nil {
		t.Fatal("replay must fail explicitly when live evidence exceeds the bound")
	}
	// The failure must name the reason, not be a silent truncation.
	if got := rerr.Error(); got == "" {
		t.Fatal("replay failure must carry a reason")
	}
}
