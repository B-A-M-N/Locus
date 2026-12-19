package concurrency

import (
	"sync"
	"testing"
	"time"
)

// Slice idempotency-1: duplicate concurrent Acquire frames carrying the
// same (logical_request_id, idempotency_key, attempt_id) tuple must yield
// exactly one reservation — the live handle is replayed, never double-
// admitted — and the stored idempotency record carries the immutable
// normalized request fingerprint.
func TestIdemDuplicateConcurrentAcquiresSingleReservation(t *testing.T) {
	eng, _ := testEngine()
	id := baseID("p1")

	const K = 32
	var start, wg sync.WaitGroup
	start.Add(1)
	results := make([]AcquireResult, K)
	for i := 0; i < K; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start.Wait()
			results[i] = eng.Acquire(id, time.Minute)
		}(i)
	}
	start.Done()
	wg.Wait()

	for i, r := range results {
		if r.Decision != "admitted" {
			t.Fatalf("result %d: decision=%q reason=%q", i, r.Decision, r.Reason)
		}
		if r.ReservationID == "" {
			t.Fatalf("result %d: empty reservation id", i)
		}
		if r.ReservationID != results[0].ReservationID {
			t.Fatalf("result %d diverged: %q vs %q", i, r.ReservationID, results[0].ReservationID)
		}
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("duplicate acquires consumed %d slots, want 1", got)
	}

	eng.mu.Lock()
	rec, ok, matches := eng.idempotency.lookup(&id)
	eng.mu.Unlock()
	if !ok {
		t.Fatal("no idempotency record stored")
	}
	if !matches {
		t.Fatal("stored idempotency record fingerprint does not match")
	}
	if rec.ReservationID != results[0].ReservationID {
		t.Fatalf("record reservation = %q, want %q", rec.ReservationID, results[0].ReservationID)
	}
	if want := fingerprintOf(&id); rec.Fingerprint == "" || rec.Fingerprint != want {
		t.Fatalf("record fingerprint = %q, want %q", rec.Fingerprint, want)
	}
}

func TestIdempotencyFingerprintBindsAdmissionIdentityOnly(t *testing.T) {
	base := baseID("p1")
	base.RuntimeGeneration = 1
	base.DeadlineUnixNano = time.Now().Add(time.Minute).UnixNano()
	initial := fingerprintOf(&base)

	updatedRuntimeTags := base
	updatedRuntimeTags.RuntimeGeneration = 99
	updatedRuntimeTags.DeadlineUnixNano += int64(time.Second)
	if got := fingerprintOf(&updatedRuntimeTags); got != initial {
		t.Fatalf("runtime tag/deadline changed identity fingerprint: %q != %q", got, initial)
	}

	changedTarget := base
	changedTarget.ModelID = "different-model"
	if got := fingerprintOf(&changedTarget); got == initial {
		t.Fatal("changed admission target retained the same identity fingerprint")
	}
}
