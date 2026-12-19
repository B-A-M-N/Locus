package concurrency

import (
	"path/filepath"
	"testing"
	"time"
)

func attachTestLedger(t *testing.T, engine *Engine) *Ledger {
	t.Helper()
	ledger, err := OpenLedger(filepath.Join(t.TempDir(), "authority.wal"))
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	if err := engine.AttachLedger(ledger); err != nil {
		_ = ledger.Close()
		t.Fatalf("attach ledger: %v", err)
	}
	return ledger
}

func TestAcquireGrantAppendFailureCreatesNoLiability(t *testing.T) {
	engine, _ := testEngine()
	ledger := attachTestLedger(t, engine)
	if err := ledger.Close(); err != nil {
		t.Fatalf("close ledger: %v", err)
	}

	id := baseID("p1")
	got := engine.Acquire(id, time.Minute)
	if got.Decision != "rejected" || got.Reason != ErrRecoveryPending {
		t.Fatalf("Acquire after WAL failure = %+v", got)
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.reservations) != 0 || engine.gatewayActive != 0 ||
		engine.metrics.totalAcquired != 0 || engine.opSettlementOutstanding != 0 {
		t.Fatalf("failed grant created liability: reservations=%d active=%d acquired=%d settlements=%d",
			len(engine.reservations), engine.gatewayActive,
			engine.metrics.totalAcquired, engine.opSettlementOutstanding)
	}
	if _, found, _ := engine.idempotency.lookup(&id); found {
		t.Fatal("failed grant left an idempotency binding")
	}
	if engine.metrics.totalRejected != 1 || !engine.recoveryPending {
		t.Fatalf("rejection/gate after WAL failure = %d/%v",
			engine.metrics.totalRejected, engine.recoveryPending)
	}
}

func TestAcquireQueueAppendFailureCreatesNoTicket(t *testing.T) {
	engine := NewEngine(Config{
		GatewayCapacity: 1, DefaultProviderCap: 1,
		MaxQueueDepth: 4, PerClientQueueLimit: 4,
	}, nil)
	ledger := attachTestLedger(t, engine)
	first := baseID("p1")
	if got := engine.Acquire(first, time.Minute); got.Decision != "admitted" {
		t.Fatalf("first Acquire = %+v", got)
	}
	if err := ledger.Close(); err != nil {
		t.Fatalf("close ledger: %v", err)
	}
	second := first
	second.LogicalRequestID = "lr-2"
	second.AttemptID = "a-2"
	second.IdempotencyKey = "idem-2"
	got := engine.Acquire(second, time.Minute)
	if got.Decision != "rejected" || got.Reason != ErrRecoveryPending {
		t.Fatalf("queued Acquire after WAL failure = %+v", got)
	}

	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.queues) != 0 || len(engine.tickets) != 0 ||
		engine.metrics.totalQueued != 0 || engine.metrics.totalAcquired != 1 ||
		engine.opSettlementOutstanding != 1 || engine.gatewayActive != 1 {
		t.Fatalf("failed enqueue changed state: queues=%d tickets=%d queued=%d acquired=%d settlements=%d active=%d",
			len(engine.queues), len(engine.tickets), engine.metrics.totalQueued,
			engine.metrics.totalAcquired, engine.opSettlementOutstanding,
			engine.gatewayActive)
	}
	if _, found, _ := engine.idempotency.lookup(&second); found {
		t.Fatal("failed enqueue left an idempotency binding")
	}
	if engine.metrics.totalRejected != 1 || !engine.recoveryPending {
		t.Fatalf("rejection/gate after WAL failure = %d/%v",
			engine.metrics.totalRejected, engine.recoveryPending)
	}
}
