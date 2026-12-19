package concurrency

// Slice: queue-grants — explicit queue-grant protocol (rereview 2C + 2E).
//
// Acquire returns ADMITTED / QUEUED (queue_ticket bound to the physical
// attempt: logical_request_id + attempt_id + worker) / REJECTED.
// WaitGrant(queue_ticket, deadline) returns GRANTED / CANCELLED / EXPIRED /
// AUTHORITY_UNAVAILABLE keyed by exact ticket. ClaimGrant is the
// synchronous single-ticket claim binding the grant to ticket+worker.

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

var queueTestSeq int

// qid builds a unique foreground identity for queue-grant tests. Policy 1
// matches a fresh engine; worker "" means "client is the worker".
func qid(provider, client, worker string, prio int, wl string) RequestIdentity {
	queueTestSeq++
	n := queueTestSeq
	return RequestIdentity{
		LogicalRequestID: fmt.Sprintf("q-lr-%d", n),
		AttemptID:        fmt.Sprintf("q-a-%d", n),
		AttemptKind:      AttemptInitial,
		ClientID:         client, ProviderID: provider, AccountID: "q-acct",
		Environment: "test", ModelID: "q-m",
		WorkloadClass: wl, Priority: prio,
		RuntimeGeneration: 1, PolicyGeneration: 1,
		IdempotencyKey: fmt.Sprintf("q-k-%d", n),
		WorkerID:       worker,
	}
}

func queueCap1() Config {
	return Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
}

// TestQueueGrantHappyPath: queued ticket binds the physical attempt; a
// Release promotes it; WaitGrant reports GRANTED with the reservation and
// attempt; the grant settles only via explicit Release (no orphan, no
// auto-settle).
func TestQueueGrantHappyPath(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(queueCap1(), clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	if holder.Decision != "admitted" {
		t.Fatalf("holder = %+v", holder)
	}
	w := qid("p1", "c1", "worker-1", 0, WorkloadForeground)
	q := eng.Acquire(w, time.Minute)
	if q.Decision != "queued" || q.QueueToken == "" {
		t.Fatalf("queue = %+v", q)
	}
	// Ticket binds logical + attempt + worker (+ provider).
	if q.Ticket.Token != q.QueueToken ||
		q.Ticket.LogicalRequestID != w.LogicalRequestID ||
		q.Ticket.AttemptID != w.AttemptID ||
		q.Ticket.Worker != "worker-1" ||
		q.Ticket.ProviderID != "p1" {
		t.Fatalf("ticket binding = %+v, want logical/attempt/worker/provider of %+v", q.Ticket, w)
	}

	// Promotion is asynchronous to the waiter: release from a goroutine,
	// WaitGrant blocks until the grant lands.
	released := make(chan struct{})
	go func() {
		time.Sleep(50 * time.Millisecond)
		if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
			t.Errorf("release holder: %v", err)
		}
		close(released)
	}()
	g := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour))
	<-released
	if g.Decision != GrantGranted {
		t.Fatalf("wait = %+v, want granted", g)
	}
	if g.ReservationID == "" || g.AttemptID != w.AttemptID {
		t.Fatalf("grant handle = %+v, want reservation for attempt %q", g, w.AttemptID)
	}
	if g.Ticket.Token != q.QueueToken {
		t.Fatalf("grant ticket = %+v, want %q", g.Ticket, q.QueueToken)
	}
	// The diagnostics-only lookup agrees a live reservation exists.
	if rsvID, _, werr := eng.ResolveReservation(w.LogicalRequestID); werr != nil || rsvID != g.ReservationID {
		t.Fatalf("resolve = %q %v, want %q", rsvID, werr, g.ReservationID)
	}
	// The grant holds capacity until explicitly released.
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active while granted = %d, want 1", got)
	}
	if err := eng.Release(g.ReservationID, g.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("release grant: %v", err)
	}
	// Late waiter replays deterministically (settled grant retained).
	if g2 := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour)); g2.Decision != GrantGranted || g2.ReservationID != g.ReservationID {
		t.Fatalf("late wait = %+v, want granted %q", g2, g.ReservationID)
	}
	if c := eng.GetCapacity(); c.GatewayActive != 0 || c.QueuedTotal != 0 {
		t.Fatalf("unreconciled: %+v", c)
	}
}

// TestCancelWinsRace: cancellation before promotion is a confirmed
// CANCELLED — nothing held, no orphan, waiter wakes cancelled.
func TestCancelWinsRace(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(queueCap1(), clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := qid("p1", "c1", "", 0, WorkloadForeground)
	q := eng.Acquire(w, time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	if n, werr := eng.CancelPending(q.QueueToken, ""); werr != nil || n != 1 {
		t.Fatalf("cancel = %d %v", n, werr)
	}
	// Promotion finds nothing; the waiter observes CANCELLED.
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	if g := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour)); g.Decision != GrantCancelled {
		t.Fatalf("wait after cancel = %+v, want cancelled", g)
	}
	if _, _, werr := eng.ResolveReservation(w.LogicalRequestID); werr == nil || werr.Code != ErrNotFound {
		t.Fatalf("resolve after cancel = %v, want NOT_FOUND", werr)
	}
	if c := eng.GetCapacity(); c.GatewayActive != 0 || c.QueuedTotal != 0 {
		t.Fatalf("unreconciled: %+v", c)
	}
}

// TestPromotionWinsRace: cancellation after promotion observes
// ALREADY_GRANTED — nothing is dropped; the waiter sees GRANTED and the
// reservation must be released explicitly.
func TestPromotionWinsRace(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(queueCap1(), clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := qid("p1", "c1", "", 0, WorkloadForeground)
	q := eng.Acquire(w, time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	if n, werr := eng.CancelPending(q.QueueToken, ""); werr == nil || werr.Code != ErrAlreadyGranted || n != 0 {
		t.Fatalf("late cancel = %d %v, want ALREADY_GRANTED", n, werr)
	}
	g := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour))
	if g.Decision != GrantGranted || g.ReservationID == "" {
		t.Fatalf("wait after promotion = %+v, want granted", g)
	}
	// Capacity is still held: only an explicit Release settles it.
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active after race = %d, want 1 (grant must be released)", got)
	}
	if err := eng.Release(g.ReservationID, g.Epoch, OutcomeUncertain); err != nil {
		t.Fatalf("release grant: %v", err)
	}
	if c := eng.GetCapacity(); c.GatewayActive != 0 || c.QueuedTotal != 0 {
		t.Fatalf("unreconciled: %+v", c)
	}
}

// TestConcurrentCancelPromoteRace hammers the true race: one goroutine
// releases (promotes), another cancels the same ticket. Every iteration
// must land in exactly one terminal state with reconciled accounting —
// never a lost invisible reservation.
func TestConcurrentCancelPromoteRace(t *testing.T) {
	for i := 0; i < 50; i++ {
		eng := NewEngine(queueCap1(), nil)
		h := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
		w := qid("p1", "c1", "", 0, WorkloadForeground)
		q := eng.Acquire(w, time.Minute)
		if q.Decision != "queued" {
			t.Fatalf("iter %d: queue = %+v", i, q)
		}
		var start, wg sync.WaitGroup
		start.Add(1)
		wg.Add(2)
		go func() {
			defer wg.Done()
			start.Wait()
			_ = eng.Release(h.ReservationID, h.Epoch, OutcomeSucceeded)
		}()
		go func() {
			defer wg.Done()
			start.Wait()
			_, _ = eng.CancelPending(q.QueueToken, "")
		}()
		start.Done()
		wg.Wait()

		g := eng.WaitGrant(q.QueueToken, time.Now().Add(2*time.Second))
		switch g.Decision {
		case GrantGranted:
			// Promotion won: exactly one live reservation, held until
			// explicitly released.
			if got := eng.GetCapacity().GatewayActive; got != 1 {
				t.Fatalf("iter %d: granted but active=%d", i, got)
			}
			if g.ReservationID == "" {
				t.Fatalf("iter %d: granted without reservation", i)
			}
			if err := eng.Release(g.ReservationID, g.Epoch, OutcomeSucceeded); err != nil {
				t.Fatalf("iter %d: release grant: %v", i, err)
			}
		case GrantCancelled, GrantExpired:
			// Cancellation won (or a sweep reaped an already-deadline-
			// passed entry): nothing held. A live ticket whose wait
			// deadline merely fired reports pending, never expired —
			// these racers always terminate the entry first.
			if got := eng.GetCapacity().GatewayActive; got != 0 {
				t.Fatalf("iter %d: %s but active=%d", i, g.Decision, got)
			}
		default:
			t.Fatalf("iter %d: wait = %+v", i, g)
		}
		if c := eng.GetCapacity(); c.GatewayActive != 0 || c.QueuedTotal != 0 {
			t.Fatalf("iter %d unreconciled: %+v", i, c)
		}
		if n := len(eng.Export().Reservations); n != 0 {
			// All reservations settled: export carries nothing live.
			t.Fatalf("iter %d: export still holds %d reservations", i, n)
		}
	}
}

// TestWaitGrantTimeoutLeavesTicketLive: a timed-out wait is a poll
// budget, not a termination authority — the ticket stays queued (no
// orphan reservation either way) until its own deadline, an explicit
// cancel, or revocation ends it.
func TestWaitGrantTimeoutLeavesTicketLive(t *testing.T) {
	eng := NewEngine(queueCap1(), nil)
	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := qid("p1", "c1", "", 0, WorkloadForeground)
	w.DeadlineUnixNano = time.Now().Add(5 * time.Minute).UnixNano()
	q := eng.Acquire(w, time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	g := eng.WaitGrant(q.QueueToken, time.Now().Add(60*time.Millisecond))
	if g.Decision != GrantPending {
		t.Fatalf("wait = %+v, want queued (poll budget, ticket live)", g)
	}
	if c := eng.GetCapacity(); c.QueuedTotal != 1 {
		t.Fatalf("queued after timeout = %d, want 1 (ticket live)", c.QueuedTotal)
	}
	if n := len(eng.Export().Reservations); n != 1 {
		t.Fatalf("export reservations = %d, want 1 (holder only)", n)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active = %d, want 1 (holder only)", got)
	}
	// The ticket's own deadline still terminates it.
	w2 := qid("p1", "c9", "", 0, WorkloadForeground)
	w2.DeadlineUnixNano = time.Now().Add(60 * time.Millisecond).UnixNano()
	q9 := eng.Acquire(w2, time.Minute)
	if q9.Decision != "queued" {
		t.Fatalf("queue9 = %+v", q9)
	}
	time.Sleep(100 * time.Millisecond)
	if g := eng.WaitGrant(q9.QueueToken, time.Now().Add(time.Second)); g.Decision != GrantExpired {
		t.Fatalf("own-deadline wait = %+v, want expired", g)
	}
	// Explicit cancel ends the surviving entry: no lingering slot.
	if _, err := eng.CancelPending(q.QueueToken, ""); err != nil {
		t.Fatalf("cancel queued = %v", err)
	}
	if c := eng.GetCapacity(); c.QueuedTotal != 0 {
		t.Fatalf("queued after cancel = %d, want 0", c.QueuedTotal)
	}
	// Unknown tickets fail closed as CANCELLED, never hang.
	if g := eng.WaitGrant("q-9-9999", time.Now().Add(time.Second)); g.Decision != GrantCancelled {
		t.Fatalf("unknown ticket wait = %+v, want cancelled", g)
	}
	// Zero deadline is a non-blocking poll.
	q2 := eng.Acquire(qid("p1", "c2", "", 0, WorkloadForeground), time.Minute)
	if q2.Decision != "queued" {
		t.Fatalf("queue2 = %+v", q2)
	}
	if g := eng.WaitGrant(q2.QueueToken, time.Time{}); g.Decision != GrantPending {
		t.Fatalf("poll = %+v, want queued", g)
	}
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
}

// TestAgingPreventsBackgroundStarvation: a long-waiting background entry
// outranks a fresh higher-priority foreground entry once aging erases the
// priority gap (no strict-foreground-forever), and each Release promotes
// exactly one waiter (bounded promotion cost).
func TestAgingPreventsBackgroundStarvation(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
		AgingStep: 10 * time.Second,
	}, clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	bg := qid("p1", "c-bg", "", 5, WorkloadBackground) // low priority, enqueued first
	if r := eng.Acquire(bg, time.Minute); r.Decision != "queued" {
		t.Fatalf("bg queue = %+v", r)
	}
	fg := qid("p1", "c-fg", "", 0, WorkloadForeground) // top priority, enqueued later
	fgQ := eng.Acquire(fg, time.Minute)
	if fgQ.Decision != "queued" {
		t.Fatalf("fg queue = %+v", fgQ)
	}
	// Age past the priority gap: bg eff 5-6 -> 0 ties fg eff 0, and
	// seniority breaks the tie toward bg.
	clk.advance(60 * time.Second)
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	// Exactly one promotion (bounded cost): bg granted, fg still queued.
	if _, _, werr := eng.ResolveReservation(fg.LogicalRequestID); werr == nil {
		t.Fatalf("foreground promoted ahead of aged background (strict-foreground)")
	}
	bgRsvID, _, werr := eng.ResolveReservation(bg.LogicalRequestID)
	if werr != nil || bgRsvID == "" {
		t.Fatalf("background not promoted after aging: %v; queue=%+v", werr, eng.GetQueueState())
	}
	// The foreground waiter is untouched and still pending.
	g := eng.WaitGrant(fgQ.QueueToken, time.Time{})
	if g.Decision != GrantPending {
		t.Fatalf("fg poll = %+v, want queued", g)
	}
	// Releasing the background grant promotes the foreground waiter.
	for _, se := range eng.Export().Reservations {
		if se.Identity.LogicalRequestID == bg.LogicalRequestID {
			if err := eng.Release(se.ID, se.Epoch, OutcomeSucceeded); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, _, werr := eng.ResolveReservation(fg.LogicalRequestID); werr != nil {
		t.Fatalf("fg not promoted after bg release: %v", werr)
	}
}

// TestGlobalCeilingAndPartitionBound: the global queued-request ceiling
// and the bounded partition count both refuse with QUEUE_FULL.
func TestGlobalCeilingAndPartitionBound(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 8, MaxQueueDepth: 8, PerClientQueueLimit: 8,
		MaxQueuedTotal: 2, MaxPartitions: 64,
	}, clk.now)
	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	if holder.Decision != "admitted" {
		t.Fatalf("holder = %+v", holder)
	}
	for i := 0; i < 2; i++ {
		if r := eng.Acquire(qid("p1", "c1", "", 0, WorkloadForeground), time.Minute); r.Decision != "queued" {
			t.Fatalf("queue %d = %+v", i, r)
		}
	}
	// Third waiter exceeds the global ceiling even though its own
	// partition has room.
	r := eng.Acquire(qid("p1", "c1", "", 0, WorkloadForeground), time.Minute)
	if r.Decision != "rejected" || r.Reason != ErrQueueFull {
		t.Fatalf("over-ceiling = %+v, want rejected/QUEUE_FULL", r)
	}
	if got := eng.GetCapacity().QueuedTotal; got != 2 {
		t.Fatalf("queued = %d, want 2", got)
	}

	// Partition bound: a fresh provider beyond MaxPartitions is refused.
	eng2 := NewEngine(Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 8, MaxQueueDepth: 8, PerClientQueueLimit: 8,
		MaxQueuedTotal: 64, MaxPartitions: 1,
	}, clk.now)
	h2 := eng2.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	if h2.Decision != "admitted" {
		t.Fatalf("holder2 = %+v", h2)
	}
	if r := eng2.Acquire(qid("p1", "c1", "", 0, WorkloadForeground), time.Minute); r.Decision != "queued" {
		t.Fatalf("p1 queue = %+v", r)
	}
	r2 := eng2.Acquire(qid("p2", "c1", "", 0, WorkloadForeground), time.Minute)
	if r2.Decision != "rejected" || r2.Reason != ErrQueueFull {
		t.Fatalf("second partition = %+v, want rejected/QUEUE_FULL", r2)
	}
}

// TestPerProviderIndependence: one provider's full queue never blocks
// another provider's grant — releases promote only their own partition.
func TestPerProviderIndependence(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 4, ForegroundReserve: 0,
		ProviderCaps:       map[string]int{"full": 1, "free": 1},
		DefaultProviderCap: 4, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}, clk.now)

	fullHolder := qid("full", "c0", "", 0, WorkloadForeground)
	if r := eng.Acquire(fullHolder, time.Minute); r.Decision != "admitted" {
		t.Fatalf("full holder = %+v", r)
	}
	fullWaiter := qid("full", "c1", "", 0, WorkloadForeground)
	fullQ := eng.Acquire(fullWaiter, time.Minute)
	if fullQ.Decision != "queued" {
		t.Fatalf("full queue = %+v", fullQ)
	}
	// The other provider is unaffected: admits and queues independently.
	freeHolder := qid("free", "c0", "", 0, WorkloadForeground)
	freeR := eng.Acquire(freeHolder, time.Minute)
	if freeR.Decision != "admitted" {
		t.Fatalf("free holder blocked by full provider: %+v", freeR)
	}
	freeWaiter := qid("free", "c1", "", 0, WorkloadForeground)
	freeQ := eng.Acquire(freeWaiter, time.Minute)
	if freeQ.Decision != "queued" {
		t.Fatalf("free queue = %+v", freeQ)
	}
	// Releasing on "full" grants only the "full" waiter.
	if err := eng.Release(freeR.ReservationID, freeR.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	// NOTE: freed slot is on "free", so the free waiter promotes; the
	// full waiter must stay queued.
	freeG := eng.WaitGrant(freeQ.QueueToken, clk.t.Add(time.Hour))
	if freeG.Decision != GrantGranted {
		t.Fatalf("free wait = %+v, want granted", freeG)
	}
	if g := eng.WaitGrant(fullQ.QueueToken, time.Time{}); g.Decision != GrantPending {
		t.Fatalf("full poll after free release = %+v, want still queued (no cross-provider promotion)", g)
	}
	// Releasing on "free" again is impossible (already settled); release
	// the granted free waiter with its granting epoch, then drive the
	// full partition.
	if g := eng.WaitGrant(fullQ.QueueToken, time.Time{}); g.Decision != GrantPending {
		t.Fatalf("full poll = %+v, want queued", g)
	}
	// Cleanup: settle everything through explicit releases.
	if err := eng.Release(freeG.ReservationID, freeG.Epoch, OutcomeSucceeded); err != nil {
		t.Fatalf("cleanup free grant: %v", err)
	}
	_ = fullHolder
}

// freeQGrant resolves the live reservation for a granted ticket (test helper).
func freeQGrant(eng *Engine, t *testing.T, token string) string {
	t.Helper()
	g := eng.WaitGrant(token, time.Now().Add(2*time.Second))
	if g.Decision != GrantGranted || g.ReservationID == "" {
		t.Fatalf("grant for %q = %+v", token, g)
	}
	return g.ReservationID
}

// TestExactTicketNeverLogicalPolling: tickets are per-attempt — cancelling
// one attempt never disturbs a sibling attempt under the same logical ID,
// and queued attempts never resolve via ResolveReservation.
func TestExactTicketNeverLogicalPolling(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(queueCap1(), clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	mkAttempt := func(attempt, worker string) RequestIdentity {
		id := qid("p1", "c1", worker, 0, WorkloadForeground)
		id.LogicalRequestID = "q-lr-shared"
		id.AttemptID = attempt
		id.IdempotencyKey = "q-k-" + attempt
		return id
	}
	q1 := eng.Acquire(mkAttempt("a-1", "w-1"), time.Minute)
	q2 := eng.Acquire(mkAttempt("a-2", "w-1"), time.Minute)
	if q1.Decision != "queued" || q2.Decision != "queued" {
		t.Fatalf("queues = %+v %+v", q1, q2)
	}
	if q1.QueueToken == q2.QueueToken {
		t.Fatalf("sibling attempts share a ticket: %q", q1.QueueToken)
	}
	// Queued attempts never resolve by logical ID (diagnostics-only).
	if _, _, werr := eng.ResolveReservation("q-lr-shared"); werr == nil || werr.Code != ErrNotFound {
		t.Fatalf("queued logical resolves: %v", werr)
	}
	// Cancelling attempt 2 leaves attempt 1 untouched.
	if n, werr := eng.CancelPending(q2.QueueToken, ""); werr != nil || n != 1 {
		t.Fatalf("cancel a-2 = %d %v", n, werr)
	}
	if g := eng.WaitGrant(q1.QueueToken, time.Time{}); g.Decision != GrantPending {
		t.Fatalf("a-1 poll after sibling cancel = %+v, want queued", g)
	}
	if g := eng.WaitGrant(q2.QueueToken, clk.t.Add(time.Hour)); g.Decision != GrantCancelled {
		t.Fatalf("a-2 wait = %+v, want cancelled", g)
	}
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	g1 := eng.WaitGrant(q1.QueueToken, clk.t.Add(time.Hour))
	if g1.Decision != GrantGranted || g1.AttemptID != "a-1" {
		t.Fatalf("a-1 wait = %+v, want granted for a-1", g1)
	}
	if err := eng.Release(g1.ReservationID, g1.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
}

// Reserve-bound background work waits in the bounded queue and promotes once
// foreground work drains enough to restore the global reserve.
func TestReserveBoundBackgroundQueuesUntilHeadroomAvailable(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 2, ForegroundReserve: 1,
		DefaultProviderCap: 2, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}, clk.now)

	holder := qid("p1", "c0", "", 0, WorkloadForeground)
	rholder := eng.Acquire(holder, time.Minute)
	if rholder.Decision != "admitted" {
		t.Fatalf("holder = %+v", rholder)
	}
	bg := qid("p1", "c-bg", "", 0, WorkloadBackground)
	bg.LogicalRequestID = "q-lr-bg"
	bg.AttemptID = "q-a-bg"
	bg.IdempotencyKey = "q-k-bg"
	rbg := eng.Acquire(bg, time.Minute)
	if rbg.Decision != "queued" || rbg.QueueToken == "" {
		t.Fatalf("reserve-bound background = %+v, want bounded queue ticket", rbg)
	}
	if got := eng.GetCapacity().QueuedTotal; got != 1 {
		t.Fatalf("queued = %d, want 1", got)
	}
	// Foreground still admits against the reserve (cap 2, active 1).
	fg := qid("p1", "c-fg", "", 0, WorkloadForeground)
	rfg := eng.Acquire(fg, time.Minute)
	if rfg.Decision != "admitted" {
		t.Fatalf("foreground at reserve = %+v, want admitted", rfg)
	}
	if err := eng.Release(rholder.ReservationID, rholder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	if got := eng.GetCapacity().QueuedTotal; got != 1 {
		t.Fatalf("background promoted while foreground still used reserve: queued=%d", got)
	}
	if err := eng.Release(rfg.ReservationID, rfg.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	grant := eng.WaitGrant(rbg.QueueToken, clk.t.Add(time.Hour))
	if grant.Decision != GrantGranted {
		t.Fatalf("background did not promote after foreground drained: %+v", grant)
	}
}

// TestDuplicateAcquireReacquiresTicket: a retried Acquire frame for an
// already-queued physical attempt re-acquires its ticket instead of
// consuming a second queue slot.
func TestDuplicateAcquireReacquiresTicket(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(queueCap1(), clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := qid("p1", "c1", "worker-9", 0, WorkloadForeground)
	q1 := eng.Acquire(w, time.Minute)
	q2 := eng.Acquire(w, time.Minute) // same logical+attempt+worker
	if q1.Decision != "queued" || q2.Decision != "queued" {
		t.Fatalf("queues = %+v %+v", q1, q2)
	}
	if q2.QueueToken != q1.QueueToken {
		t.Fatalf("duplicate attempt minted a second ticket: %q vs %q", q1.QueueToken, q2.QueueToken)
	}
	if q2.Reason != "duplicate-ticket" {
		t.Fatalf("duplicate reason = %q", q2.Reason)
	}
	if got := eng.GetCapacity().QueuedTotal; got != 1 {
		t.Fatalf("queued = %d, want 1", got)
	}
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	g := eng.WaitGrant(q1.QueueToken, clk.t.Add(time.Hour))
	if g.Decision != GrantGranted {
		t.Fatalf("wait = %+v", g)
	}
	if err := eng.Release(g.ReservationID, g.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
}

// TestClaimGrantWorkerBinding: the grant binds ticket+worker; ClaimGrant
// verifies the presenter, promotes the ticket when capacity fits, and
// reports pending/expiry/authority states synchronously.
func TestClaimGrantWorkerBinding(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(queueCap1(), clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := qid("p1", "c1", "w-1", 0, WorkloadForeground)
	q := eng.Acquire(w, time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	// Wrong worker is denied (binding holds while queued).
	if _, werr := eng.ClaimGrant(q.QueueToken, "w-2"); werr == nil || werr.Code != ErrPeerDenied {
		t.Fatalf("wrong-worker claim = %v, want PEER_DENIED", werr)
	}
	// Capacity still full: right worker sees pending, nothing created.
	g, werr := eng.ClaimGrant(q.QueueToken, "w-1")
	if werr != nil || g.Decision != GrantPending {
		t.Fatalf("claim while full = %+v %v, want queued", g, werr)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("claim consumed capacity: active=%d", got)
	}
	// Unknown tickets are NOT_FOUND, never a grant.
	if _, werr := eng.ClaimGrant("q-9-9999", "w-1"); werr == nil || werr.Code != ErrNotFound {
		t.Fatalf("unknown claim = %v, want NOT_FOUND", werr)
	}
	// Freeing capacity lets the bound worker claim the grant.
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	// Auto-promotion already granted it on Release; the claim replays the
	// grant and still enforces the worker binding.
	if _, werr := eng.ClaimGrant(q.QueueToken, "w-2"); werr == nil || werr.Code != ErrPeerDenied {
		t.Fatalf("wrong-worker claim on grant = %v, want PEER_DENIED", werr)
	}
	g, werr = eng.ClaimGrant(q.QueueToken, "w-1")
	if werr != nil || g.Decision != GrantGranted || g.ReservationID == "" {
		t.Fatalf("claim after release = %+v %v, want granted", g, werr)
	}
	if err := eng.Release(g.ReservationID, g.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
}

// TestClaimGrantAuthorityUnavailable: drain (and the recovery gate) fail
// the synchronous claim fast with AUTHORITY_UNAVAILABLE; the ticket stays
// queued and grants flow again after undrain.
func TestClaimGrantAuthorityUnavailable(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(queueCap1(), clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := qid("p1", "c1", "", 0, WorkloadForeground)
	q := eng.Acquire(w, time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	eng.SetDrain(true, "test drain")
	g, werr := eng.ClaimGrant(q.QueueToken, "")
	if werr != nil || g.Decision != GrantUnavailable {
		t.Fatalf("claim under drain = %+v %v, want authority_unavailable", g, werr)
	}
	if gw := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour)); gw.Decision != GrantUnavailable {
		t.Fatalf("wait under drain = %+v, want authority_unavailable", gw)
	}
	if got := eng.GetCapacity().QueuedTotal; got != 1 {
		t.Fatalf("queued under drain = %d, want 1 (ticket stays)", got)
	}
	eng.SetDrain(false, "")
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	g = eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour))
	if g.Decision != GrantGranted {
		t.Fatalf("wait after undrain = %+v, want granted", g)
	}
	if err := eng.Release(g.ReservationID, g.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
}

// TestSweepExpiredByTimer: client-deadline expiry is swept by the explicit
// timer hook — no traffic on any path is needed — and terminal tombstones
// are evicted after TombstoneTTL (bounded grant memory).
func TestSweepExpiredByTimer(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
		TombstoneTTL: time.Minute,
	}, clk.now)

	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := qid("p1", "c1", "", 0, WorkloadForeground)
	w.DeadlineUnixNano = clk.t.Add(30 * time.Second).UnixNano()
	q := eng.Acquire(w, time.Minute)
	if q.Decision != "queued" {
		t.Fatalf("queue = %+v", q)
	}
	clk.advance(time.Minute) // client deadline passes with zero traffic
	if n := eng.SweepExpired(); n != 1 {
		t.Fatalf("sweep = %d, want 1", n)
	}
	if g := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour)); g.Decision != GrantExpired {
		t.Fatalf("wait after sweep = %+v, want expired", g)
	}
	if got := eng.GetCapacity().QueuedTotal; got != 0 {
		t.Fatalf("queued = %d, want 0", got)
	}
	// Tombstone retained for replay until TTL, then evicted (bounded).
	clk.advance(30 * time.Second)
	eng.SweepExpired()
	if g := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour)); g.Decision != GrantExpired {
		t.Fatalf("wait before TTL = %+v, want expired (replay)", g)
	}
	clk.advance(time.Minute)
	eng.SweepExpired()
	if g := eng.WaitGrant(q.QueueToken, clk.t.Add(time.Hour)); g.Decision != GrantCancelled {
		t.Fatalf("wait after TTL = %+v, want cancelled (evicted, unknown)", g)
	}
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
}
