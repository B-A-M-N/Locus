package concurrency

import (
	"fmt"
	"testing"
	"time"
)

// A-2: WAL replay must bound the TOTAL reconstructed operation index,
// not only the retained LIVE evidence.
//
// The live op journal is bounded by maxOpRecords+maxOpSettlementReserve.
// RecoverFromLedger() compacts OLD terminal records (outside the replay
// window) and rejects excessive LIVE evidence, but a ledger holding more
// than the ceiling of RECENT terminal operation records -- and no live
// reservations at all -- would rebuild a larger-than-intended journal,
// because recent terminal records are exactly the ones compaction
// refuses to drop.
//
// Required behaviour: startup either reconstructs a bounded index under a
// documented retention policy, or refuses with an explicit recovery
// error. It must never silently exceed its documented memory limit.

// TestReplayRefusesOversizedRecentTerminalIndex writes more than the
// hard ceiling of RECENT terminal operation records with no live
// reservations and proves startup refuses explicitly rather than
// silently rebuilding an oversized index.
func TestReplayRefusesOversizedRecentTerminalIndex(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 8, ForegroundReserve: 0,
		DefaultProviderCap: 8, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)

	// RECENT terminal records: inside the replay window, so compaction
	// can never drop them. No live reservations anywhere.
	bulk := maxOpRecords + maxOpSettlementReserve + 32
	recent := clk.now().UnixNano()
	for i := 0; i < bulk; i++ {
		rec := LedgerRecord{Kind: LedgerKindOp, OpID: fmt.Sprintf("op-recent-%d", i),
			OpType: OpRelease, OpFingerprint: "fp-recent", OpStatus: OpStatusSettled,
			OpStoredAtUnixNano: recent}
		if werr := eng.walLocked(rec); werr != nil {
			t.Fatalf("wal append %d = %v", i, werr)
		}
	}

	eng2, _, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr == nil {
		if eng2 != nil {
			eng2.Ledger().Close()
		}
		t.Fatal("replay must refuse explicitly when the reconstructed index exceeds the bound")
	}
	// The failure must name the reason, not be a silent truncation.
	if got := rerr.Error(); got == "" {
		t.Fatal("replay failure must carry a reason")
	}
}

// TestReplayKeepsRecentTerminalIndexWithinBound proves the ordinary
// case still works: a ledger whose reconstructed index is WITHIN the
// hard ceiling starts normally, and the recent terminal records stay
// resolvable (so a client can still learn whether its operation
// committed).
func TestReplayKeepsRecentTerminalIndexWithinBound(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 8, ForegroundReserve: 0,
		DefaultProviderCap: 8, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)

	// A recent terminal record that a client may still be reconciling.
	recent := clk.now().UnixNano()
	rec := LedgerRecord{Kind: LedgerKindOp, OpID: "op-recent-keep",
		OpType: OpRelease, OpFingerprint: "fp-keep", OpStatus: OpStatusSettled,
		OpStoredAtUnixNano: recent}
	if werr := eng.walLocked(rec); werr != nil {
		t.Fatalf("wal append = %v", werr)
	}

	eng2, _, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatalf("replay = %v", rerr)
	}
	defer eng2.Ledger().Close()

	eng2.mu.Lock()
	size := len(eng2.opLog)
	eng2.mu.Unlock()
	if size > maxOpRecords+maxOpSettlementReserve {
		t.Fatalf("replayed op index size = %d, want <= %d",
			size, maxOpRecords+maxOpSettlementReserve)
	}
	// The recent terminal record stays resolvable.
	if rep := eng2.ObserveOp("op-recent-keep"); rep.Status != OpStatusSettled {
		t.Fatalf("recent terminal op after replay = %+v, want settled", rep)
	}
}
