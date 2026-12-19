package concurrency

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A durable ledger must have MEASURED limits.
//
// The reconstructed INDEX is already bounded (the op-journal bound).
// The two dimensions it does not cover are the BYTES on disk and the
// TIME the replay takes. A ledger that grows without bound makes every
// restart slower and eventually exhausts the disk the durable state
// directory lives on -- and this host already reports its filesystem
// at 100% usage.
//
// Both limits refuse EXPLICITLY: the daemon says why it will not
// start rather than silently truncating acknowledged liability
// history.

func TestTheLedgerSizeBoundIsEnforced(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal")
	// A file above the bound: the replay must refuse, not truncate.
	big := make([]byte, 0)
	_ = big
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	// Sparse-write past the bound so the test stays cheap on disk.
	if err := f.Truncate(int64(maxLedgerBytes) + 1); err != nil {
		t.Fatal(err)
	}
	f.Close()
	cfg := Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}
	_, _, rerr := RecoverFromLedger(path, cfg, time.Now)
	if rerr == nil {
		t.Fatal("an oversized ledger must be refused explicitly")
	}
	if !strings.Contains(rerr.Error(), "byte bound") {
		t.Fatalf("the refusal = %v, want the measured size bound", rerr)
	}
}

func TestTheLedgerSizeBoundIsNotTrippedByANormalLedger(t *testing.T) {
	cfg := Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4, MaxQueueDepth: 8, PerClientQueueLimit: 8}
	eng, ledgerPath := attachTempLedger(t, cfg, time.Now)
	a := eng.Acquire(ledgerTestID("p1", "a"), time.Minute)
	if a.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", a)
	}
	eng2, _, rerr := RecoverFromLedger(ledgerPath, cfg, time.Now)
	if rerr != nil {
		t.Fatalf("a normal ledger must replay: %v", rerr)
	}
	eng2.Ledger().Close()
}

func TestTheLedgerReplayTimeBoundIsDeclared(t *testing.T) {
	// The bound is a MEASURED limit, not an unbounded replay.
	if maxLedgerReplayDuration <= 0 {
		t.Fatal("the replay duration bound must be positive")
	}
	if maxLedgerBytes <= 0 {
		t.Fatal("the ledger size bound must be positive")
	}
	// The size bound must be large enough for a real deployment but
	// bounded.
	if maxLedgerBytes > 4<<30 {
		t.Fatalf("the ledger size bound = %d, want a bounded value", maxLedgerBytes)
	}
}
