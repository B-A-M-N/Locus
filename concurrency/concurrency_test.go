package concurrency

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// Barrier-gated hammer: N goroutines acquire at once against a small cap.
// Exactly cap must be admitted, the rest queued or rejected, the slot
// accounting must reconcile to zero, and -race must be clean.
func TestConcurrentAcquireBarrier(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 8, ForegroundReserve: 0,
		DefaultProviderCap: 8, MaxQueueDepth: 1024, PerClientQueueLimit: 1024,
	}, clk.now)

	const N = 64
	var start sync.WaitGroup
	start.Add(1)
	var wg sync.WaitGroup
	results := make([]AcquireResult, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start.Wait()
			id := baseID("p1")
			id.LogicalRequestID = fmt.Sprintf("lr-%d", i)
			id.AttemptID = fmt.Sprintf("a-%d", i)
			id.IdempotencyKey = fmt.Sprintf("k-%d", i)
			id.ClientID = fmt.Sprintf("c-%d", i%4)
			results[i] = eng.Acquire(id, time.Minute)
		}(i)
	}
	start.Done() // release the barrier
	wg.Wait()

	admitted, queued, rejected := 0, 0, 0
	for _, r := range results {
		switch r.Decision {
		case "admitted":
			admitted++
		case "queued":
			queued++
		case "rejected":
			rejected++
		}
		if r.Decision == "rejected" {
			t.Fatalf("unexpected hard rejection: %+v", r)
		}
	}
	if admitted != 8 {
		t.Fatalf("admitted=%d want 8 (queued=%d rejected=%d)", admitted, queued, rejected)
	}
	if admitted+queued != N {
		t.Fatalf("lost requests: admitted=%d queued=%d N=%d", admitted, queued, N)
	}

	// Release everything admitted; queued entries promote; drain fully.
	for {
		cap := eng.GetCapacity()
		if cap.GatewayActive == 0 && cap.QueuedTotal == 0 {
			break
		}
		// Release admitted reservations by scanning queue state + capacity:
		// simplest deterministic closeout is to release via promotion —
		// collect one pass over live reservations through Observe-free
		// path: re-derive by draining queues then releasing.
		// (Test-only: reach into engine under its lock via public ops.)
		q := eng.GetQueueState()
		_ = q
		// Release all currently-held: iterate is internal, so instead
		// cancel nothing and release by re-acquiring ids? Use Export.
		snap := eng.Export()
		if len(snap.Reservations) == 0 {
			// Only queued remain but nothing to promote them (cap full
			// with... active must be >0 then). Guard against spin.
			t.Fatalf("stalled: active=%d queued=%d", cap.GatewayActive, cap.QueuedTotal)
		}
		for _, se := range snap.Reservations {
			_ = eng.Release(se.ID, se.Epoch, OutcomeSucceeded)
		}
	}
	final := eng.GetCapacity()
	if final.GatewayActive != 0 || final.QueuedTotal != 0 {
		t.Fatalf("unreconciled: %+v", final)
	}
	if final.Counters["acquired"] != N {
		t.Fatalf("acquired counter = %d want %d", final.Counters["acquired"], N)
	}
}

// Concurrent idempotent replay: K goroutines send the same Acquire frame;
// exactly one slot must be consumed.
func TestConcurrentIdempotentReplay(t *testing.T) {
	eng, _ := testEngine()
	const K = 32
	var start, wg sync.WaitGroup
	start.Add(1)
	results := make([]AcquireResult, K)
	for i := 0; i < K; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start.Wait()
			results[i] = eng.Acquire(baseID("p1"), time.Minute)
		}(i)
	}
	start.Done()
	wg.Wait()
	for _, r := range results {
		if r.Decision != "admitted" {
			t.Fatalf("replay: %+v", r)
		}
	}
	first := results[0].ReservationID
	for _, r := range results {
		if r.ReservationID != first {
			t.Fatal("replay diverged into two reservations")
		}
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("replay consumed %d slots", got)
	}
}

// Concurrent release: double-release from many goroutines touches capacity once.
func TestConcurrentDoubleRelease(t *testing.T) {
	eng, _ := testEngine()
	r := eng.Acquire(baseID("p1"), time.Minute)
	const K = 16
	var wg sync.WaitGroup
	errs := make([]*WireError, K)
	for i := 0; i < K; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded)
		}(i)
	}
	wg.Wait()
	ok, dup := 0, 0
	for _, e := range errs {
		if e == nil {
			ok++
		} else if e.Code == ErrAlreadyReleased {
			dup++
		} else {
			t.Fatalf("unexpected release error %v", e)
		}
	}
	if ok != 1 || dup != K-1 {
		t.Fatalf("release once=%d dup=%d", ok, dup)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("capacity = %d", got)
	}
}
