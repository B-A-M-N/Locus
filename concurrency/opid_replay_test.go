package concurrency

// Slice: stable operation IDs for every state-changing sidecar RPC.
// A lost response is recoverable by replaying the identical op ID —
// never by minting fresh server-side state. A replayed Acquire returns
// the recorded grant without a second reservation; replayed Release or
// Cancel return the recorded settlement; reused op IDs with a different
// operation or request fail closed; unknown op IDs observe as unknown.

import (
	"fmt"
	"testing"
	"time"
)

// opTestID builds a distinct admission identity per logical request so
// fills do not collide on the attempt-triple or idempotency bindings.
func opTestID(provider, lr, attempt, idem, client string) RequestIdentity {
	id := baseID(provider)
	id.LogicalRequestID = lr
	id.AttemptID = attempt
	id.IdempotencyKey = idem
	id.ClientID = client
	return id
}

// fillToCapacity admits n foreground reservations with distinct
// identities, returning them in admission order.
func fillToCapacity(t *testing.T, eng *Engine, provider string, n int) []AcquireResult {
	t.Helper()
	out := make([]AcquireResult, 0, n)
	for i := 0; i < n; i++ {
		id := opTestID(provider, fmt.Sprintf("fill-lr-%d", i), "a-1",
			"fill-idem", "fill-cli")
		r, replayed := eng.AcquireWithOp(fmt.Sprintf("op-fill-%d", i), id, time.Minute)
		if replayed || r.Decision != DecisionAdmitted {
			t.Fatalf("fill %d = %+v replayed=%v", i, r, replayed)
		}
		out = append(out, r)
	}
	return out
}

func TestOpAcquireReplayReturnsRecordedGrant(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-op-1", "a-1", "idem-op-1", "cli-op-1")

	first, replayed := eng.AcquireWithOp("op-acq-1", id, time.Minute)
	if replayed || first.Decision != DecisionAdmitted || first.ReservationID == "" {
		t.Fatalf("first = %+v replayed=%v", first, replayed)
	}
	second, replayed := eng.AcquireWithOp("op-acq-1", id, time.Minute)
	if !replayed {
		t.Fatal("replay did not report replayed=true")
	}
	if second.ReservationID != first.ReservationID {
		t.Fatalf("replay minted %q, want recorded %q", second.ReservationID, first.ReservationID)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("replay consumed %d slots, want 1", got)
	}

	// A fresh op ID for the same logical attempt still converges on the
	// live handle via the attempt-triple binding — never a second slot —
	// and records under its own op ID.
	third, replayed := eng.AcquireWithOp("op-acq-2", id, time.Minute)
	if replayed {
		t.Fatal("fresh op must not report replayed=true")
	}
	if third.ReservationID != first.ReservationID {
		t.Fatalf("fresh op minted %q, want live %q", third.ReservationID, first.ReservationID)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("fresh op consumed %d slots, want 1", got)
	}

	rep := eng.ObserveOp("op-acq-1")
	if rep.Status != OpStatusGranted || rep.ReservationID != first.ReservationID {
		t.Fatalf("observe = %+v, want granted %q", rep, first.ReservationID)
	}
}

func TestOpAcquireMismatchFailClosed(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-op-2", "a-1", "idem-op-2", "cli-op-2")
	first, _ := eng.AcquireWithOp("op-acq-m", id, time.Minute)
	if first.Decision != DecisionAdmitted {
		t.Fatalf("first = %+v", first)
	}

	// Same op ID, different request identity: rejected, never executed.
	other := id
	other.ClientID = "cli-impostor"
	bad, replayed := eng.AcquireWithOp("op-acq-m", other, time.Minute)
	if replayed || bad.Decision != DecisionRejected {
		t.Fatalf("mismatch = %+v replayed=%v, want rejected", bad, replayed)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("mismatch consumed %d slots, want 1", got)
	}

	// Malformed op IDs never execute.
	if r, _ := eng.AcquireWithOp("", id, time.Minute); r.Decision != DecisionRejected {
		t.Fatalf("empty op id = %+v, want rejected", r)
	}
}

func TestOpReleaseReplayReturnsRecordedSettlement(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-op-3", "a-1", "idem-op-3", "cli-op-3")
	ar, _ := eng.AcquireWithOp("op-acq-3", id, time.Minute)

	if werr, replayed := eng.ReleaseWithOp("op-rel-1", ar.ReservationID, ar.Epoch, OutcomeSucceeded); werr != nil || replayed {
		t.Fatalf("release = %v replayed=%v", werr, replayed)
	}
	if werr, replayed := eng.ReleaseWithOp("op-rel-1", ar.ReservationID, ar.Epoch, OutcomeSucceeded); werr != nil || !replayed {
		t.Fatalf("replayed release = %v replayed=%v, want nil,true", werr, replayed)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("active after replayed release = %d, want 0", got)
	}
	if rep := eng.ObserveOp("op-rel-1"); rep.Status != OpStatusSettled {
		t.Fatalf("observe release = %+v, want settled", rep)
	}
}

func TestOpReleaseUnknownFailClosed(t *testing.T) {
	eng, _ := testEngine()
	werr, replayed := eng.ReleaseWithOp("op-rel-unknown", "rsv-9-404", 9, OutcomeSucceeded)
	if replayed || werr == nil || werr.Code != ErrNotFound {
		t.Fatalf("unknown release = %v replayed=%v, want NOT_FOUND", werr, replayed)
	}
	// A typo'd ID must never read as proof the real grant settled.
	if rep := eng.ObserveOp("op-rel-unknown"); rep.Status != OpStatusNotCommitted {
		t.Fatalf("observe unknown release = %+v, want not_committed", rep)
	}
}

func TestOpCancelReplayReturnsRecordedRemoval(t *testing.T) {
	eng, _ := testEngine()
	fillToCapacity(t, eng, "p1", 4)
	qid := opTestID("p1", "lr-queued-1", "a-9", "idem-q-1", "cli-q-1")
	q, _ := eng.AcquireWithOp("op-acq-q", qid, time.Minute)
	if q.Decision != DecisionQueued || q.QueueToken == "" {
		t.Fatalf("queued acquire = %+v", q)
	}

	n, werr, replayed := eng.CancelPendingWithOp("op-cancel-1", q.QueueToken, qid.LogicalRequestID)
	if werr != nil || replayed || n != 1 {
		t.Fatalf("cancel = %d %v replayed=%v", n, werr, replayed)
	}
	n, werr, replayed = eng.CancelPendingWithOp("op-cancel-1", q.QueueToken, qid.LogicalRequestID)
	if werr != nil || !replayed || n != 1 {
		t.Fatalf("replayed cancel = %d %v replayed=%v, want 1 nil true", n, werr, replayed)
	}
	rep := eng.ObserveOp("op-cancel-1")
	if rep.Status != OpStatusSettled || rep.Removed != 1 {
		t.Fatalf("observe cancel = %+v, want settled removed=1", rep)
	}
}

func TestOpCancelGrantedRaceRecordsGrant(t *testing.T) {
	eng, _ := testEngine()
	admitted := fillToCapacity(t, eng, "p1", 4)
	qid := opTestID("p1", "lr-queued-2", "a-9", "idem-q-2", "cli-q-2")
	q, _ := eng.AcquireWithOp("op-acq-q2", qid, time.Minute)
	if q.Decision != DecisionQueued {
		t.Fatalf("queued acquire = %+v", q)
	}
	// Free one slot: the queued ticket promotes to a live grant.
	if werr := eng.Release(admitted[0].ReservationID, admitted[0].Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	if st := eng.TicketStatus(q.QueueToken, qid.LogicalRequestID); st.Status != GrantGranted {
		t.Fatalf("ticket after promotion = %+v, want granted", st)
	}

	_, werr, _ := eng.CancelPendingWithOp("op-cancel-g", q.QueueToken, qid.LogicalRequestID)
	if werr == nil || werr.Code != ErrAlreadyGranted {
		t.Fatalf("cancel of granted ticket = %v, want ALREADY_GRANTED", werr)
	}
	rep := eng.ObserveOp("op-cancel-g")
	if rep.Status != OpStatusGranted || rep.ReservationID == "" {
		t.Fatalf("observe cancel = %+v, want granted with reservation", rep)
	}
}

func TestOpWaitGrantReplay(t *testing.T) {
	eng, _ := testEngine()
	fillToCapacity(t, eng, "p1", 4)
	qid := opTestID("p1", "lr-queued-3", "a-9", "idem-q-3", "cli-q-3")
	q, _ := eng.AcquireWithOp("op-acq-q3", qid, time.Minute)
	if q.Decision != DecisionQueued {
		t.Fatalf("queued acquire = %+v", q)
	}

	first, werr, replayed := eng.WaitGrantWithOp("op-wait-1", q.QueueToken, time.Time{})
	if werr != nil || replayed || first.Decision != GrantPending {
		t.Fatalf("first poll = %+v %v replayed=%v", first, werr, replayed)
	}
	second, werr, replayed := eng.WaitGrantWithOp("op-wait-1", q.QueueToken, time.Time{})
	if werr != nil || !replayed || second.Decision != GrantPending {
		t.Fatalf("replayed poll = %+v %v replayed=%v", second, werr, replayed)
	}
	if second.Ticket.Token != q.QueueToken {
		t.Fatalf("replayed poll token = %q, want %q", second.Ticket.Token, q.QueueToken)
	}
}

func TestOpPrepareActivateReplay(t *testing.T) {
	eng, _ := testEngine()
	pol := fullTestPolicy()

	fp, _, werr, replayed := eng.PreparePolicyWithOp("op-prep-1", pol)
	if werr != nil || replayed || fp == "" {
		t.Fatalf("prepare = %q %v replayed=%v", fp, werr, replayed)
	}
	fp2, _, werr, replayed := eng.PreparePolicyWithOp("op-prep-1", pol)
	if werr != nil || !replayed || fp2 != fp {
		t.Fatalf("replayed prepare = %q %v replayed=%v", fp2, werr, replayed)
	}

	res, werr, replayed := eng.ActivatePolicyWithOp("op-act-1", 1, pol)
	if werr != nil || replayed || res.Revision != 2 {
		t.Fatalf("activate = %+v %v replayed=%v", res, werr, replayed)
	}
	res2, werr, replayed := eng.ActivatePolicyWithOp("op-act-1", 1, pol)
	if werr != nil || !replayed || res2.Revision != 2 || res2.Fingerprint != res.Fingerprint {
		t.Fatalf("replayed activate = %+v %v replayed=%v", res2, werr, replayed)
	}
	if rev, _ := eng.PolicyInfo(); rev != 2 {
		t.Fatalf("revision after replayed activate = %d, want 2", rev)
	}
	// A fresh op ID for the same stale activation still conflicts — the
	// journal only replays the exact recorded operation.
	if _, werr, _ := eng.ActivatePolicyWithOp("op-act-2", 1, pol); werr == nil || werr.Code != ErrStaleGeneration {
		t.Fatalf("stale fresh-op activate = %v, want STALE_GENERATION", werr)
	}
	// A reused op ID for a different snapshot fails closed.
	other := pol
	other.GatewayCapacity++
	if _, _, werr, _ := eng.PreparePolicyWithOp("op-prep-1", other); werr == nil || werr.Code != ErrInvalidRequest {
		t.Fatalf("prepare mismatch = %v, want INVALID_REQUEST", werr)
	}
}

func TestOpObserveUnknownStaysUnknown(t *testing.T) {
	eng, _ := testEngine()
	if rep := eng.ObserveOp("op-never-seen"); rep.Status != OpStatusUnknown {
		t.Fatalf("observe unknown = %+v, want unknown", rep)
	}
}

// TestDispatchOpDedupeOverSocket proves the envelope correlation ID is
// the stable op ID end to end: replaying an Acquire with the identical
// envelope ID over the socket returns the recorded grant (marked
// replayed) without a second reservation, and ObserveOp reconciles it.
func TestDispatchOpDedupeOverSocket(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	_, sock := startDispatchServer(t, eng, ServerConfig{AllowInferredOperators: true})
	payload := body(t, baseID("p1"), map[string]any{"lease_ttl_ms": 60000})

	first := roundTrip(t, sock, &Envelope{V: 1, Op: OpAcquire, ID: "op-dispatch-1", Body: payload})
	if !first.Ok {
		t.Fatalf("first acquire = %+v", first)
	}
	rsv, _ := first.Body["reservation_id"].(string)
	if rsv == "" {
		t.Fatalf("first acquire body = %v, want reservation_id", first.Body)
	}
	if _, marked := first.Body["replayed"]; marked {
		t.Fatalf("fresh acquire body = %v, must not be marked replayed", first.Body)
	}

	second := roundTrip(t, sock, &Envelope{V: 1, Op: OpAcquire, ID: "op-dispatch-1", Body: payload})
	if !second.Ok {
		t.Fatalf("replayed acquire = %+v", second)
	}
	if got, _ := second.Body["reservation_id"].(string); got != rsv {
		t.Fatalf("replayed reservation = %q, want recorded %q", got, rsv)
	}
	if second.Body["replayed"] != true {
		t.Fatalf("replayed body = %v, want replayed=true", second.Body)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("socket replay consumed %d slots, want 1", got)
	}

	obs := roundTrip(t, sock, &Envelope{V: 1, Op: OpObserveOp, ID: "op-obs-1",
		Body: map[string]any{"op_id": "op-dispatch-1"}})
	if !obs.Ok || obs.Body["status"] != OpStatusGranted || obs.Body["reservation_id"] != rsv {
		t.Fatalf("observe granted = %+v", obs)
	}
	unknown := roundTrip(t, sock, &Envelope{V: 1, Op: OpObserveOp, ID: "op-obs-2",
		Body: map[string]any{"op_id": "op-never-seen-sock"}})
	if !unknown.Ok || unknown.Body["status"] != OpStatusUnknown {
		t.Fatalf("observe unknown = %+v", unknown)
	}
}

func TestOpObserveGrantedBecomesSettled(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-op-4", "a-1", "idem-op-4", "cli-op-4")
	ar, _ := eng.AcquireWithOp("op-acq-4", id, time.Minute)
	if rep := eng.ObserveOp("op-acq-4"); rep.Status != OpStatusGranted {
		t.Fatalf("observe before release = %+v, want granted", rep)
	}
	if werr, _ := eng.ReleaseWithOp("op-rel-4", ar.ReservationID, ar.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	if rep := eng.ObserveOp("op-acq-4"); rep.Status != OpStatusSettled {
		t.Fatalf("observe after release = %+v, want settled", rep)
	}
}

// A replay of a settled attempt returns a non-executable terminal
// duplicate verdict instead of minting a fresh admission.
func TestOpIdemTerminalSettledRejectsFreshAdmission(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-term-1", "a-1", "idem-term-1", "cli-term-1")
	ar, _ := eng.AcquireWithOp("op-term-acq", id, time.Minute)
	if ar.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", ar)
	}
	if werr, _ := eng.ReleaseWithOp("op-term-rel", ar.ReservationID, ar.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	replay, replayed := eng.AcquireWithOp("op-term-retry", id, time.Minute)
	if replayed || replay.Decision != DecisionRejected || replay.ReservationID != "" {
		t.Fatalf("settled replay = %+v replayed=%v, want non-executable rejection", replay, replayed)
	}
	if want := "duplicate: attempt already settled"; replay.Reason != want {
		t.Fatalf("settled replay reason = %q, want %q", replay.Reason, want)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("settled replay holds %d slots, want 0", got)
	}
}

// A replay of a cancelled queued attempt is terminal too.
func TestOpIdemTerminalCancelledRejectsFreshAdmission(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 1, ForegroundReserve: 0, DefaultProviderCap: 1,
		MaxQueueDepth: 8, PerClientQueueLimit: 8}, nil)
	blocker := opTestID("p1", "lr-term-b", "a-1", "idem-term-b", "cli-term-b")
	if r := eng.Acquire(blocker, time.Minute); r.Decision != DecisionAdmitted {
		t.Fatalf("blocker = %+v", r)
	}
	qid := opTestID("p1", "lr-term-q", "a-9", "idem-term-q", "cli-term-q")
	q := eng.Acquire(qid, time.Minute)
	if q.Decision != DecisionQueued {
		t.Fatalf("queued acquire = %+v", q)
	}
	if _, werr := eng.CancelPending(q.QueueToken, qid.LogicalRequestID); werr != nil {
		t.Fatal(werr)
	}
	replay := eng.Acquire(qid, time.Minute)
	if replay.Decision != DecisionRejected || replay.ReservationID != "" || replay.QueueToken != "" {
		t.Fatalf("cancelled replay = %+v, want non-executable rejection", replay)
	}
	if want := "duplicate: attempt already cancelled"; replay.Reason != want {
		t.Fatalf("cancelled replay reason = %q, want %q", replay.Reason, want)
	}
}

// A changed fingerprint still rejects as a reuse even when the recorded
// attempt is terminal — terminality never masks a different request.
func TestOpIdemTerminalFingerprintStillRejects(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-term-2", "a-1", "idem-term-2", "cli-term-2")
	ar, _ := eng.AcquireWithOp("op-term-acq2", id, time.Minute)
	if werr, _ := eng.ReleaseWithOp("op-term-rel2", ar.ReservationID, ar.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	other := id
	other.ClientID = "cli-changed"
	replay := eng.Acquire(other, time.Minute)
	if replay.Decision != DecisionRejected {
		t.Fatalf("changed replay = %+v, want rejected", replay)
	}
	if replay.Reason != ErrInvalidRequest+": idempotency key reuse with different request" {
		t.Fatalf("changed replay reason = %q, want reuse rejection", replay.Reason)
	}
}

// PreviewAcquire votes rejected for terminal attempts without executing.
func TestOpIdemTerminalPreviewVotesRejected(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-term-3", "a-1", "idem-term-3", "cli-term-3")
	ar := eng.Acquire(id, time.Minute)
	if werr := eng.Release(ar.ReservationID, ar.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}
	if p := eng.PreviewAcquire(id); p.Decision != DecisionRejected {
		t.Fatalf("terminal preview = %+v, want rejected", p)
	}
}

// The terminal mark survives a kill-restart through the WAL: the replayed
// release re-marks the attempt, so a post-restart replay of the settled
// attempt observes the terminal duplicate instead of a fresh admission.
func TestOpIdemTerminalSurvivesWALReplay(t *testing.T) {
	clk := &manualClock{t: time.Unix(1_700_000_000, 0)}
	cfg := Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}
	eng, path := attachTempLedger(t, cfg, clk.now)
	id := ledgerTestID("p1", "term")
	a := eng.Acquire(id, time.Minute)
	if a.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", a)
	}
	if werr := eng.Release(a.ReservationID, a.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatal(werr)
	}

	eng2, _, rerr := RecoverFromLedger(path, cfg, clk.now)
	if rerr != nil {
		t.Fatal(rerr)
	}
	defer eng2.Ledger().Close()

	replay := eng2.Acquire(id, time.Minute)
	if replay.Decision != DecisionRejected || replay.ReservationID != "" {
		t.Fatalf("post-restart settled replay = %+v, want terminal rejection", replay)
	}
	if want := "duplicate: attempt already settled"; replay.Reason != want {
		t.Fatalf("post-restart reason = %q, want %q", replay.Reason, want)
	}
	if got := eng2.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("post-restart active = %d, want 0", got)
	}
	// Terminality is per-attempt: unrelated work still admits.
	if fresh := eng2.Acquire(ledgerTestID("p1", "term-fresh"), time.Minute); fresh.Decision != DecisionAdmitted {
		t.Fatalf("fresh acquire after restart = %+v, want admitted", fresh)
	}
}

// P0-01: a stale operation-ID replay must never return an executable
// permit. Releasing (or cancelling, fencing, expiring) the recorded
// capacity first turns the replay into a terminal duplicate verdict.

func TestOpAcquireReplayAfterReleaseIsTerminal(t *testing.T) {
	eng, _ := testEngine()
	id := opTestID("p1", "lr-stale-1", "a-1", "idem-stale-1", "cli-stale-1")
	first, replayed := eng.AcquireWithOp("op-stale-1", id, time.Minute)
	if replayed || first.Decision != DecisionAdmitted || first.ReservationID == "" {
		t.Fatalf("first = %+v replayed=%v", first, replayed)
	}
	if werr := eng.Release(first.ReservationID, first.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release: %v", werr)
	}
	second, replayed := eng.AcquireWithOp("op-stale-1", id, time.Minute)
	if !replayed {
		t.Fatal("replay did not report replayed=true")
	}
	if second.Decision == DecisionAdmitted {
		t.Fatalf("stale replay returned executable grant %+v", second)
	}
	if got := eng.GetCapacity().GatewayActive; got != 0 {
		t.Fatalf("stale replay holds %d slots, want 0", got)
	}
}

func TestOpAcquireReplayAfterQueueCancelIsTerminal(t *testing.T) {
	eng := NewEngine(queueCap1(), nil)
	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := opTestID("p1", "lr-stale-q", "a-1", "idem-stale-q", "cli-stale-q")
	queued, replayed := eng.AcquireWithOp("op-stale-q", w, time.Minute)
	if replayed || queued.Decision != "queued" {
		t.Fatalf("queue = %+v replayed=%v", queued, replayed)
	}
	if _, err := eng.CancelPending(queued.QueueToken, ""); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	again, replayed := eng.AcquireWithOp("op-stale-q", w, time.Minute)
	if !replayed {
		t.Fatal("replay did not report replayed=true")
	}
	if again.Decision == DecisionAdmitted {
		t.Fatalf("cancelled-queue replay returned executable grant %+v", again)
	}
	if got := eng.GetCapacity().GatewayActive; got != 1 {
		t.Fatalf("stale replay holds %d slots, want 1 (holder only)", got)
	}
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
}

func TestOpAcquireReplayAfterPromoteVerifiesGrant(t *testing.T) {
	eng := NewEngine(queueCap1(), nil)
	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := opTestID("p1", "lr-stale-p", "a-1", "idem-stale-p", "cli-stale-p")
	queued, replayed := eng.AcquireWithOp("op-stale-p", w, time.Minute)
	if replayed || queued.Decision != "queued" {
		t.Fatalf("queue = %+v replayed=%v", queued, replayed)
	}
	// Promote through the normal wait path, then replay the ORIGINAL
	// acquire op: the recorded queue token is gone but the live
	// promoted grant must verify.
	done := make(chan GrantResult, 1)
	go func() { done <- eng.WaitGrant(queued.QueueToken, time.Now().Add(5*time.Second)) }()
	time.Sleep(50 * time.Millisecond)
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	g := <-done
	if g.Decision != GrantGranted || g.ReservationID == "" {
		t.Fatalf("wait = %+v", g)
	}
	again, replayed := eng.AcquireWithOp("op-stale-p", w, time.Minute)
	if !replayed {
		t.Fatal("replay did not report replayed=true")
	}
	if again.Decision != DecisionAdmitted || again.ReservationID != g.ReservationID {
		t.Fatalf("promoted replay = %+v, want admitted %q", again, g.ReservationID)
	}
	if err := eng.Release(g.ReservationID, g.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	// And once that promoted grant settles, the same replay is terminal.
	third, replayed := eng.AcquireWithOp("op-stale-p", w, time.Minute)
	if !replayed {
		t.Fatal("replay did not report replayed=true")
	}
	if third.Decision == DecisionAdmitted {
		t.Fatalf("settled-promotion replay returned executable grant %+v", third)
	}
}

func TestOpWaitReplayAfterReleaseIsTerminal(t *testing.T) {
	eng := NewEngine(queueCap1(), nil)
	holder := eng.Acquire(qid("p1", "c0", "", 0, WorkloadForeground), time.Minute)
	w := opTestID("p1", "lr-stale-w", "a-1", "idem-stale-w", "cli-stale-w")
	queued, _ := eng.AcquireWithOp("op-stale-w-acq", w, time.Minute)
	if queued.Decision != "queued" {
		t.Fatalf("queue = %+v", queued)
	}
	done := make(chan GrantResult, 1)
	go func() {
		g, _, _ := eng.WaitGrantWithOp("op-stale-w", queued.QueueToken, time.Now().Add(5*time.Second))
		done <- g
	}()
	time.Sleep(50 * time.Millisecond)
	if err := eng.Release(holder.ReservationID, holder.Epoch, OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	g := <-done
	if g.Decision != GrantGranted || g.ReservationID == "" {
		t.Fatalf("wait = %+v", g)
	}
	if werr := eng.Release(g.ReservationID, g.Epoch, OutcomeSucceeded); werr != nil {
		t.Fatalf("release: %v", werr)
	}
	// The recorded wait grant settled with the reservation: replaying
	// the same wait op must not hand back the dead permit.
	again, _, replayed := eng.WaitGrantWithOp("op-stale-w", queued.QueueToken, time.Now().Add(time.Second))
	if !replayed {
		t.Fatal("replay did not report replayed=true")
	}
	if again.Decision == GrantGranted {
		t.Fatalf("stale wait replay returned live grant %+v", again)
	}
}
