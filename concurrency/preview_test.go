package concurrency

import (
	"path/filepath"
	"testing"
	"time"
)

// PreviewAcquire votes without executing: no reservation, no capacity
// consumed, no queue entry. These tests pin that contract and prove the
// vote matches what Acquire would decide on identical state.

// TestPreviewConsumesNothing proves repeated previews leave the engine
// untouched: capacity, queues, reservations, and admission counters.
func TestPreviewConsumesNothing(t *testing.T) {
	eng, _ := testEngine()
	id := baseID("p1")
	id.IdempotencyKey = "preview-noop-1"

	for i := 0; i < 5; i++ {
		r := eng.PreviewAcquire(id)
		if r.Decision != "admitted" {
			t.Fatalf("preview %d = %+v, want admitted", i, r)
		}
		if r.ReservationID != "" || r.QueueToken != "" {
			t.Fatalf("preview %d issued state: %+v", i, r)
		}
	}
	cap := eng.GetCapacity()
	if cap.GatewayActive != 0 {
		t.Fatalf("gateway active after previews = %d, want 0", cap.GatewayActive)
	}
	if cap.Counters["acquired"] != 0 || cap.Counters["rejected"] != 0 || cap.Counters["queued"] != 0 {
		t.Fatalf("admission counters moved by previews: %+v", cap.Counters)
	}
	if cap.Counters["previews"] != 5 {
		t.Fatalf("previews counter = %d, want 5", cap.Counters["previews"])
	}
	if len(eng.reservations) != 0 || eng.idempotency.len() != 0 {
		t.Fatalf("preview created reservations: %d rsv %d idem",
			len(eng.reservations), eng.idempotency.len())
	}

	// Capacity is provably untouched: a full complement still fits.
	for i := 0; i < 4; i++ {
		nid := baseID("p1")
		nid.LogicalRequestID = "lr-fill"
		nid.AttemptID = "a-fill"
		nid.IdempotencyKey = ""
		r := eng.Acquire(nid, time.Minute)
		if r.Decision != "admitted" {
			t.Fatalf("acquire %d after previews = %+v, want admitted", i, r)
		}
	}
}

// TestPreviewQueuedVotesWithoutQueueing proves a queued preview neither
// enqueues nor disturbs positions.
func TestPreviewQueuedVotesWithoutQueueing(t *testing.T) {
	eng, _ := testEngine()
	// Fill gateway cap 4 with foreground.
	held := []AcquireResult{}
	for i := 0; i < 4; i++ {
		nid := baseID("p1")
		nid.LogicalRequestID = "lr-full"
		nid.AttemptID = "a-full"
		nid.IdempotencyKey = ""
		r := eng.Acquire(nid, time.Minute)
		if r.Decision != "admitted" {
			t.Fatalf("setup acquire %d = %+v", i, r)
		}
		held = append(held, r)
	}
	before := len(eng.queues["p1"])

	bg := baseID("p1")
	bg.LogicalRequestID = "lr-bg"
	bg.AttemptID = "a-bg"
	bg.IdempotencyKey = ""
	bg.WorkloadClass = WorkloadBackground
	r := eng.PreviewAcquire(bg)
	// Gateway full: background misses on reserve/capacity and would queue.
	if r.Decision != "queued" {
		t.Fatalf("bg preview at cap = %+v, want queued", r)
	}
	if r.QueueToken != "" {
		t.Fatalf("queued preview issued token: %+v", r)
	}
	if len(eng.queues["p1"]) != before {
		t.Fatalf("preview enqueued: queue %d -> %d", before, len(eng.queues["p1"]))
	}
	if got := eng.GetCapacity().Counters["queued"]; got != 0 {
		t.Fatalf("queued counter moved by preview: %d", got)
	}
}

// previewVsAcquire runs PreviewAcquire on engA and Acquire on engB (both
// pre-loaded with identical state) and requires identical verdicts.
func previewVsAcquire(t *testing.T, setup func(e *Engine), probe RequestIdentity) (AcquireResult, AcquireResult) {
	t.Helper()
	a, _ := testEngine()
	b, _ := testEngine()
	setup(a)
	setup(b)
	pv := a.PreviewAcquire(probe)
	probe.IdempotencyKey = "" // avoid cross-engine idem coupling; replay covered separately
	av := b.Acquire(probe, time.Minute)
	if pv.Decision != av.Decision {
		t.Fatalf("preview=%s (%s) vs acquire=%s (%s)",
			pv.Decision, pv.Reason, av.Decision, av.Reason)
	}
	return pv, av
}

// TestPreviewMatchesAcquireAcrossMatrix proves the vote equals the
// execution decision for every verdict class on identical state.
func TestPreviewMatchesAcquireAcrossMatrix(t *testing.T) {
	mkID := func(lr, att, kind, wl string) RequestIdentity {
		id := baseID("p1")
		id.LogicalRequestID = lr
		id.AttemptID = att
		id.AttemptKind = kind
		id.WorkloadClass = wl
		id.IdempotencyKey = ""
		return id
	}
	empty := func(e *Engine) {}

	t.Run("admitted", func(t *testing.T) {
		pv, av := previewVsAcquire(t, empty, mkID("m1", "a1", AttemptInitial, WorkloadForeground))
		if pv.Reason != av.Reason {
			t.Fatalf("reason preview=%q acquire=%q", pv.Reason, av.Reason)
		}
	})

	t.Run("capacity-queued", func(t *testing.T) {
		fill := func(e *Engine) {
			for i := 0; i < 4; i++ {
				e.Acquire(mkID("fill", "f", AttemptInitial, WorkloadForeground), time.Minute)
			}
		}
		pv, _ := previewVsAcquire(t, fill, mkID("m2", "a2", AttemptInitial, WorkloadForeground))
		if pv.Decision != "queued" {
			t.Fatalf("want queued, got %+v", pv)
		}
	})

	t.Run("reserve-queued", func(t *testing.T) {
		// Cap 4 / reserve 1 / active 3: background misses the reserve and
		// receives a bounded queue position, matching Python admission.
		fill3 := func(e *Engine) {
			for i := 0; i < 3; i++ {
				e.Acquire(mkID("fill", "f", AttemptInitial, WorkloadForeground), time.Minute)
			}
		}
		pv, _ := previewVsAcquire(t, fill3, mkID("m3", "a3", AttemptInitial, WorkloadBackground))
		if pv.Decision != "queued" {
			t.Fatalf("want queued, got %+v", pv)
		}
	})

	t.Run("drain-rejected", func(t *testing.T) {
		d := func(e *Engine) { e.SetDrain(true, "test") }
		pv, _ := previewVsAcquire(t, d, mkID("m4", "a4", AttemptInitial, WorkloadForeground))
		if pv.Decision != "rejected" || pv.Reason != ErrDraining {
			t.Fatalf("want rejected/DRAINING, got %+v", pv)
		}
	})

	t.Run("stale-generation-rejected", func(t *testing.T) {
		bump := func(e *Engine) {
			if _, werr := e.UpdateGeneration(2); werr != nil {
				t.Fatal(werr)
			}
		}
		pv, _ := previewVsAcquire(t, bump, mkID("m5", "a5", AttemptInitial, WorkloadForeground))
		if pv.Decision != "rejected" || pv.Reason != ErrStaleGeneration {
			t.Fatalf("want rejected/STALE_GENERATION, got %+v", pv)
		}
		if pv.PolicyRevision != 2 {
			t.Fatalf("preview policy revision = %d, want installed revision 2", pv.PolicyRevision)
		}
	})

	t.Run("retry-budget-rejected", func(t *testing.T) {
		// 10 actives => retry cap 3; hold 3 retry slots; 4th retry refused.
		setup := func(e *Engine) {
			for i := 0; i < 10; i++ {
				e.Acquire(mkID("rbase", "rb", AttemptInitial, WorkloadForeground), time.Minute)
			}
			for i := 0; i < 3; i++ {
				e.Acquire(mkID("rhold", "rh", AttemptRetry, WorkloadForeground), time.Minute)
			}
		}
		// Need headroom above 13 actives for this setup: use a bigger engine.
		big := func() (*Engine, *Engine) {
			a := NewEngine(Config{GatewayCapacity: 64, DefaultProviderCap: 64}, nil)
			b := NewEngine(Config{GatewayCapacity: 64, DefaultProviderCap: 64}, nil)
			return a, b
		}
		a, b := big()
		setup(a)
		setup(b)
		probe := mkID("m6", "a6", AttemptRetry, WorkloadForeground)
		pv := a.PreviewAcquire(probe)
		av := b.Acquire(probe, time.Minute)
		if pv.Decision != "rejected" || av.Decision != "rejected" {
			t.Fatalf("preview=%+v acquire=%+v, want both rejected", pv, av)
		}
		if pv.Reason != ErrRetryBudget || av.Reason != ErrRetryBudget {
			t.Fatalf("reasons preview=%q acquire=%q", pv.Reason, av.Reason)
		}
	})
}

func TestPreviewIgnoresExpiredOnlyQueuePartitionAtPartitionLimit(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	eng := NewEngine(Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
		MaxQueuedTotal: 8, MaxPartitions: 1,
	}, clk.now)
	if got := eng.Acquire(qid("p1", "holder", "", 0, WorkloadForeground), time.Minute); got.Decision != "admitted" {
		t.Fatalf("holder = %+v, want admitted", got)
	}
	expiring := qid("p1", "waiter", "", 0, WorkloadForeground)
	expiring.DeadlineUnixNano = clk.now().Add(time.Second).UnixNano()
	if got := eng.Acquire(expiring, time.Minute); got.Decision != "queued" {
		t.Fatalf("expiring entry = %+v, want queued", got)
	}
	clk.advance(2 * time.Second)

	candidate := qid("p2", "new-provider", "", 0, WorkloadForeground)
	preview := eng.PreviewAcquire(candidate)
	acquire := eng.Acquire(candidate, time.Minute)
	if preview.Decision != "queued" || acquire.Decision != "queued" {
		t.Fatalf("preview=%+v acquire=%+v; expired partition must not consume the only partition slot", preview, acquire)
	}
	if preview.Reason != acquire.Reason || preview.QueuePosition != acquire.QueuePosition {
		t.Fatalf("preview=%+v acquire=%+v; queue vote differs", preview, acquire)
	}
	if preview.QueuePosition != 0 {
		t.Fatalf("preview position=%d, want 0 after expired waiter is ignored", preview.QueuePosition)
	}
}

// TestPreviewIdempotentReplayReadOnly proves preview recognizes a live
// idempotent reservation without creating a second one.
func TestPreviewIdempotentReplayReadOnly(t *testing.T) {
	eng, _ := testEngine()
	id := baseID("p1")
	first := eng.Acquire(id, time.Minute)
	if first.Decision != "admitted" {
		t.Fatalf("setup = %+v", first)
	}
	pv := eng.PreviewAcquire(id)
	if pv.Decision != "admitted" || pv.Reason != "idempotent-replay" {
		t.Fatalf("replay preview = %+v", pv)
	}
	if len(eng.reservations) != 1 {
		t.Fatalf("preview duplicated reservation: %d", len(eng.reservations))
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("active = %d, want 1", got)
	}
}

// TestResolveReservation proves the read-only lookup finds live
// reservations (including promoted ones), and NOT_FOUNDs the rest.
func TestResolveReservation(t *testing.T) {
	eng, _ := testEngine()
	id := baseID("p1")
	id.LogicalRequestID = "lr-resolve"
	r := eng.Acquire(id, time.Minute)
	if r.Decision != "admitted" {
		t.Fatalf("setup = %+v", r)
	}
	got, epoch, werr := eng.ResolveReservation("lr-resolve")
	if werr != nil {
		t.Fatalf("resolve: %v", werr)
	}
	if got != r.ReservationID || epoch != r.Epoch {
		t.Fatalf("resolve = %s/%d, want %s/%d", got, epoch, r.ReservationID, r.Epoch)
	}
	if _, _, werr := eng.ResolveReservation("lr-missing"); werr == nil || werr.Code != ErrNotFound {
		t.Fatalf("missing resolve = %v, want NOT_FOUND", werr)
	}
	if err := eng.Release(r.ReservationID, r.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	if _, _, werr := eng.ResolveReservation("lr-resolve"); werr == nil || werr.Code != ErrNotFound {
		t.Fatalf("released resolve = %v, want NOT_FOUND", werr)
	}

	// Promoted queue entries resolve to their new reservation.
	eng2, _ := testEngine()
	for i := 0; i < 4; i++ {
		nid := baseID("p1")
		nid.LogicalRequestID = "lr-fill"
		nid.AttemptID = "a-fill"
		nid.IdempotencyKey = ""
		if ar := eng2.Acquire(nid, time.Minute); ar.Decision != "admitted" {
			t.Fatalf("fill = %+v", ar)
		}
	}
	qid := baseID("p1")
	qid.LogicalRequestID = "lr-queued"
	qid.AttemptID = "a-q"
	qid.IdempotencyKey = ""
	if ar := eng2.Acquire(qid, time.Minute); ar.Decision != "queued" {
		t.Fatalf("queue setup = %+v", ar)
	}
	if _, _, werr := eng2.ResolveReservation("lr-queued"); werr == nil {
		t.Fatal("queued entry should not resolve to a reservation")
	}
	// Release one active reservation by scanning for any live one.
	for _, rsv := range eng2.reservations {
		if !rsv.Released {
			if err := eng2.Release(rsv.ID, rsv.Epoch, OutcomeSucceeded); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	got, _, werr = eng2.ResolveReservation("lr-queued")
	if werr != nil || got == "" {
		t.Fatalf("promoted resolve = %q, %v", got, werr)
	}
}

// TestPreviewOverSocket proves the PreviewAcquire op works end-to-end
// over IPC and creates no server-side state.
func TestPreviewOverSocket(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "preview.sock")
	eng := NewEngine(Config{GatewayCapacity: 2, ForegroundReserve: 1, DefaultProviderCap: 2}, nil)
	srv := NewServer(ServerConfig{SocketPath: sock, AllowInferredOperators: true}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	id := baseID("p1")
	id.IdempotencyKey = "sock-pv-1"
	env := &Envelope{V: 1, Op: OpPreviewAcquire, ID: "pv-1",
		Body: body(t, id, map[string]any{"lease_ttl_ms": 60000})}
	resp := roundTrip(t, sock, env)
	if !resp.Ok {
		t.Fatalf("preview resp not ok: %+v", resp.Error)
	}
	if resp.Body["decision"] != "admitted" {
		t.Fatalf("decision = %v", resp.Body["decision"])
	}
	if resp.Body["policy_revision"] != float64(1) {
		t.Fatalf("policy_revision = %v, want 1", resp.Body["policy_revision"])
	}
	if _, ok := resp.Body["reservation_id"]; ok {
		t.Fatalf("preview issued reservation_id: %v", resp.Body)
	}
	if _, ok := resp.Body["queue_token"]; ok {
		t.Fatalf("preview issued queue_token: %v", resp.Body)
	}
	cap := eng.GetCapacity()
	if cap.GatewayActive != 0 || cap.Counters["acquired"] != 0 {
		t.Fatalf("socket preview mutated state: %+v", cap)
	}
}
