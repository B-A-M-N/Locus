package concurrency

// Slice: server dispatch — socket routing for the engine-split control
// ops (PublishPolicy, RecoverAuthority, Reconcile): operator-role gating,
// envelope/version/validation conventions, unknown-op rejection, and
// SERVER_BUSY decoding as retryable via IsRetryableWireCode.

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// dispatchNonOperator returns a uid guaranteed to differ from the test
// process euid, so a server built with OperatorUIDs: [dispatchNonOperator]
// treats the test peer as a worker (allowed, but not operator).
func dispatchNonOperator() uint32 { return uint32(os.Geteuid()) ^ 1 }

func startDispatchServer(t *testing.T, eng *Engine, cfg ServerConfig) (*Server, string) {
	t.Helper()
	cfg.SocketPath = filepath.Join(t.TempDir(), "dispatch.sock")
	srv := NewServer(cfg, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv, cfg.SocketPath
}

func mustCode(t *testing.T, r *Response) string {
	t.Helper()
	if r.Ok || r.Error == nil {
		t.Fatalf("want typed refusal, got %+v", r)
	}
	return r.Error.Code
}

func TestServerDispatchPublishPolicy(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)

	// Worker peer: control op fails closed with PEER_DENIED.
	_, wsock := startDispatchServer(t, eng, ServerConfig{OperatorUIDs: []uint32{dispatchNonOperator()}})
	if r := roundTrip(t, wsock, &Envelope{V: 1, Op: OpPublishPolicy, ID: "pp-w",
		Body: map[string]any{"revision": 2}}); mustCode(t, r) != ErrPeerDenied {
		t.Fatalf("worker PublishPolicy code = %s, want %s", r.Error.Code, ErrPeerDenied)
	}

	// Operator peer (default config: same-uid peer is operator).
	_, osock := startDispatchServer(t, eng, ServerConfig{AllowInferredOperators: true})
	pub := roundTrip(t, osock, &Envelope{V: 1, Op: OpPublishPolicy, ID: "pp-1",
		Body: map[string]any{"revision": 2}})
	if !pub.Ok {
		t.Fatalf("operator PublishPolicy = %+v", pub)
	}
	if got := pub.Body["policy_revision"]; got != float64(2) {
		t.Fatalf("policy_revision = %v, want 2", got)
	}
	if got := pub.Body["dropped"]; got != float64(0) {
		t.Fatalf("dropped = %v, want 0", got)
	}
	if id := pub.ID; id != "pp-1" {
		t.Fatalf("correlation id = %q, want pp-1", id)
	}
	// Capacity projection carries the new policy revision.
	if c := roundTrip(t, osock, &Envelope{V: 1, Op: OpGetCapacity, ID: "pp-2"}); !c.Ok ||
		c.Body["policy_revision"] != float64(2) {
		t.Fatalf("capacity after publish = %+v", c)
	}
	// Non-advancing revision is a typed STALE_GENERATION conflict.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpPublishPolicy, ID: "pp-3",
		Body: map[string]any{"revision": 2}}); mustCode(t, r) != ErrStaleGeneration {
		t.Fatalf("republish code = %s, want %s", r.Error.Code, ErrStaleGeneration)
	}
	// Missing revision is malformed, not a policy verdict.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpPublishPolicy, ID: "pp-4"}); mustCode(t, r) != ErrInvalidRequest {
		t.Fatalf("missing revision code = %s, want %s", r.Error.Code, ErrInvalidRequest)
	}
}

func TestServerDispatchRecoverAuthority(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)

	_, wsock := startDispatchServer(t, eng, ServerConfig{OperatorUIDs: []uint32{dispatchNonOperator()}})
	if r := roundTrip(t, wsock, &Envelope{V: 1, Op: OpRecoverAuthority, ID: "ra-w",
		Body: map[string]any{"epoch": 2}}); mustCode(t, r) != ErrPeerDenied {
		t.Fatalf("worker RecoverAuthority code = %s, want %s", r.Error.Code, ErrPeerDenied)
	}

	_, osock := startDispatchServer(t, eng, ServerConfig{AllowInferredOperators: true})
	acq := roundTrip(t, osock, &Envelope{V: 1, Op: OpAcquire, ID: "ra-0",
		Body: body(t, acquireID("p1", "lr-ra", "a-ra", "idem-ra"), map[string]any{"lease_ttl_ms": 60000})})
	if !acq.Ok {
		t.Fatalf("acquire = %+v", acq)
	}
	rsv, _ := acq.Body["reservation_id"].(string)

	rec := roundTrip(t, osock, &Envelope{V: 1, Op: OpRecoverAuthority, ID: "ra-1",
		Body: map[string]any{"epoch": 2}})
	if !rec.Ok {
		t.Fatalf("operator RecoverAuthority = %+v", rec)
	}
	if got := rec.Body["epoch"]; got != float64(2) {
		t.Fatalf("epoch = %v, want 2", got)
	}
	if got := rec.Body["invalidated"]; got != float64(1) {
		t.Fatalf("invalidated = %v, want 1", got)
	}
	// The pre-recovery reservation is fenced: release with its granting
	// epoch now reports STALE_EPOCH instead of settling.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpRelease, ID: "ra-2",
		Body: map[string]any{"reservation_id": rsv, "epoch": 1, "outcome": OutcomeSucceeded}}); mustCode(t, r) != ErrStaleEpoch {
		t.Fatalf("fenced release code = %s, want %s", r.Error.Code, ErrStaleEpoch)
	}
	// Non-advancing epoch is a typed STALE_EPOCH conflict.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpRecoverAuthority, ID: "ra-3",
		Body: map[string]any{"epoch": 2}}); mustCode(t, r) != ErrStaleEpoch {
		t.Fatalf("re-recover code = %s, want %s", r.Error.Code, ErrStaleEpoch)
	}
	// Missing epoch is malformed.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpRecoverAuthority, ID: "ra-4"}); mustCode(t, r) != ErrInvalidRequest {
		t.Fatalf("missing epoch code = %s, want %s", r.Error.Code, ErrInvalidRequest)
	}
}

func TestServerDispatchReconcile(t *testing.T) {
	// Worker peer: control op fails closed with PEER_DENIED.
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	_, wsock := startDispatchServer(t, eng, ServerConfig{OperatorUIDs: []uint32{dispatchNonOperator()}})
	if r := roundTrip(t, wsock, &Envelope{V: 1, Op: OpReconcile, ID: "rc-w",
		Body: map[string]any{"reservation_ids": []any{}}}); mustCode(t, r) != ErrPeerDenied {
		t.Fatalf("worker Reconcile code = %s, want %s", r.Error.Code, ErrPeerDenied)
	}

	// Build a gated engine: live reservation restored at a new epoch
	// raises RECOVERY_PENDING until an authoritative worker reconciles.
	src := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	live := src.Acquire(acquireID("p1", "lr-rc", "a-rc", "idem-rc"), time.Hour)
	if live.Decision != "admitted" {
		t.Fatalf("setup acquire = %+v", live)
	}
	snap := src.Export()
	gated, _, werr := Restore(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil, snap, snap.AuthorityEpoch+1)
	if werr != nil {
		t.Fatalf("restore: %v", werr)
	}
	if !gated.IsRecoveryPending() {
		t.Fatal("setup: recovery gate not raised")
	}
	_, osock := startDispatchServer(t, gated, ServerConfig{AllowInferredOperators: true})

	// New grants refuse with RECOVERY_PENDING while the gate is raised.
	// Acquire rejections are data (decision: rejected in an ok envelope),
	// not transport errors — same convention as capacity-shaped refusals.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpAcquire, ID: "rc-0",
		Body: body(t, acquireID("p1", "lr-rc2", "a-rc2", "idem-rc2"), map[string]any{"lease_ttl_ms": 60000})}); !r.Ok ||
		r.Body["decision"] != "rejected" || r.Body["reason"] != ErrRecoveryPending {
		t.Fatalf("gated acquire = %+v, want decision=rejected reason=%s", r, ErrRecoveryPending)
	}
	// Malformed live sets are INVALID_REQUEST, never reconciliations.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpReconcile, ID: "rc-1",
		Body: map[string]any{"reservation_ids": "nope"}}); mustCode(t, r) != ErrInvalidRequest {
		t.Fatalf("string live set code = %s, want %s", r.Error.Code, ErrInvalidRequest)
	}
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpReconcile, ID: "rc-2",
		Body: map[string]any{"reservation_ids": []any{float64(7)}}}); mustCode(t, r) != ErrInvalidRequest {
		t.Fatalf("non-string live set code = %s, want %s", r.Error.Code, ErrInvalidRequest)
	}
	// Authoritative reconcile lowers the gate and confirms the live set.
	rc := roundTrip(t, osock, &Envelope{V: 1, Op: OpReconcile, ID: "rc-3",
		Body: map[string]any{"reservation_ids": []any{live.ReservationID}}})
	if !rc.Ok {
		t.Fatalf("operator Reconcile = %+v", rc)
	}
	if got := rc.Body["confirmed"]; got != float64(1) {
		t.Fatalf("confirmed = %v, want 1", got)
	}
	// Grants flow again after reconciliation.
	if r := roundTrip(t, osock, &Envelope{V: 1, Op: OpAcquire, ID: "rc-4",
		Body: body(t, acquireID("p1", "lr-rc2", "a-rc2", "idem-rc2"), map[string]any{"lease_ttl_ms": 60000})}); !r.Ok {
		t.Fatalf("post-reconcile acquire = %+v", r)
	}
}

func TestServerDispatchUnknownOpRejected(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 1}, nil)
	_, sock := startDispatchServer(t, eng, ServerConfig{AllowInferredOperators: true})
	if r := roundTrip(t, sock, &Envelope{V: 1, Op: "NoSuchOp", ID: "u1"}); mustCode(t, r) != ErrInvalidRequest {
		t.Fatalf("unknown op code = %s, want %s", r.Error.Code, ErrInvalidRequest)
	}
}

func TestServerDispatchBusyDecodesRetryable(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 1}, nil)
	srv, sock := startDispatchServer(t, eng, ServerConfig{MaxConns: 1, AllowInferredOperators: true})

	holder := holdDial(t, sock)
	defer holder.close()
	waitFor(t, "slot saturation", func() bool { return srv.ActiveConns() == 1 })

	// Read the prompt typed refusal delivered to an excess connection.
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	var hdr [4]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		t.Fatalf("excess conn got no prompt reply: %v", err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(c, payload); err != nil {
		t.Fatalf("excess conn truncated reply: %v", err)
	}
	var busy Response
	if err := json.Unmarshal(payload, &busy); err != nil {
		t.Fatal(err)
	}
	if busy.Ok || busy.Error == nil || busy.Error.Code != ErrServerBusy {
		t.Fatalf("excess conn = %+v, want code=%s", &busy, ErrServerBusy)
	}
	// The typed refusal decodes as retryable through the documented path.
	if !IsRetryableWireCode(busy.Error.Code) {
		t.Fatalf("IsRetryableWireCode(%q) = false, want true", busy.Error.Code)
	}
	// Transient capacity signals are retryable; hard verdicts are not.
	for _, code := range []string{ErrCapacity, ErrReserve, ErrQueueFull, ErrRetryBudget} {
		if !IsRetryableWireCode(code) {
			t.Fatalf("IsRetryableWireCode(%q) = false, want true", code)
		}
	}
	for _, code := range []string{ErrInvalidRequest, ErrPeerDenied, ErrStaleEpoch, ErrStaleGeneration, ErrNotFound, ErrAlreadyReleased, ErrDraining, ErrRecoveryPending, "BOGUS"} {
		if IsRetryableWireCode(code) {
			t.Fatalf("IsRetryableWireCode(%q) = true, want false", code)
		}
	}
}

func TestServerDispatchWaitGrant(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 1, ForegroundReserve: 0, DefaultProviderCap: 1}, nil)
	_, sock := startDispatchServer(t, eng, ServerConfig{AllowInferredOperators: true})

	// Fill the single slot, then queue behind it (background-shaped
	// foreground fill: plain capacity queue, no reserve involved).
	fill := roundTrip(t, sock, &Envelope{V: 1, Op: OpAcquire, ID: "w-fill",
		Body: body(t, acquireID("p1", "lr-wf", "a-wf", "idem-wf"), map[string]any{"lease_ttl_ms": 60000})})
	if !fill.Ok {
		t.Fatalf("fill acquire = %+v", fill)
	}
	q := roundTrip(t, sock, &Envelope{V: 1, Op: OpAcquire, ID: "w-q",
		Body: body(t, acquireID("p1", "lr-wq", "a-wq", "idem-wq"), map[string]any{"lease_ttl_ms": 60000})})
	if !q.Ok || q.Body["decision"] != "queued" {
		t.Fatalf("queue acquire = %+v", q)
	}
	tok, _ := q.Body["queue_token"].(string)
	if tok == "" {
		t.Fatalf("no queue token: %+v", q.Body)
	}

	// Zero-deadline poll reports still-queued, no state change.
	poll := roundTrip(t, sock, &Envelope{V: 1, Op: OpWaitGrant, ID: "w-poll",
		Body: map[string]any{"queue_token": tok}})
	if !poll.Ok || poll.Body["decision"] != "queued" {
		t.Fatalf("poll = %+v, want queued", poll)
	}

	// Unknown ticket is denied at the ownership gate (fail-closed):
	// mutation rights never come from a missing record. The engine
	// contract for unknown tickets still applies once ownership
	// passes (owned-but-evicted entries report CANCELLED).
	bogus := roundTrip(t, sock, &Envelope{V: 1, Op: OpWaitGrant, ID: "w-bogus",
		Body: map[string]any{"queue_token": "no-such-ticket"}})
	if bogus.Ok || bogus.Error == nil || bogus.Error.Code != ErrPeerDenied {
		t.Fatalf("bogus wait = %+v, want %s", bogus, ErrPeerDenied)
	}

	// Absurd single-hold wait is refused so the client polls.
	far := roundTrip(t, sock, &Envelope{V: 1, Op: OpWaitGrant, ID: "w-far",
		Body: map[string]any{"queue_token": tok, "deadline_unix_nano": time.Now().Add(time.Hour).UnixNano()}})
	if far.Ok || far.Error == nil || far.Error.Code != ErrInvalidRequest {
		t.Fatalf("far wait = %+v, want %s", far, ErrInvalidRequest)
	}

	// Release the holder: bounded wait observes the promotion.
	rsv, _ := fill.Body["reservation_id"].(string)
	epoch := int64(fill.Body["epoch"].(float64))
	if r := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "w-rel",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}}); !r.Ok {
		t.Fatalf("release = %+v", r)
	}
	got := roundTrip(t, sock, &Envelope{V: 1, Op: OpWaitGrant, ID: "w-got",
		Body: map[string]any{"queue_token": tok, "deadline_unix_nano": time.Now().Add(5 * time.Second).UnixNano()}})
	if !got.Ok || got.Body["decision"] != "granted" {
		t.Fatalf("wait = %+v, want granted", got)
	}
	if got.Body["reservation_id"] == "" || got.Body["epoch"] == nil {
		t.Fatalf("grant missing reservation/epoch: %+v", got.Body)
	}
}

func TestServerOwnershipFailClosed(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 1, ForegroundReserve: 0, DefaultProviderCap: 1}, nil)
	_, sock := startDispatchServer(t, eng, ServerConfig{AllowInferredOperators: true})

	// Fill the slot, queue behind it, release the holder: the engine
	// auto-promotes the waiter WITHOUT any WaitGrant RPC, so the new
	// reservation id has no per-RPC ownership record.
	fill := roundTrip(t, sock, &Envelope{V: 1, Op: OpAcquire, ID: "o-fill",
		Body: body(t, acquireID("p1", "lr-of", "a-of", "idem-of"), map[string]any{"lease_ttl_ms": 60000})})
	if !fill.Ok {
		t.Fatalf("fill acquire = %+v", fill)
	}
	q := roundTrip(t, sock, &Envelope{V: 1, Op: OpAcquire, ID: "o-q",
		Body: body(t, acquireID("p1", "lr-oq", "a-oq", "idem-oq"), map[string]any{"lease_ttl_ms": 60000})})
	if !q.Ok || q.Body["decision"] != "queued" {
		t.Fatalf("queue acquire = %+v", q)
	}
	rsv, _ := fill.Body["reservation_id"].(string)
	epoch := int64(fill.Body["epoch"].(float64))
	rel := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "o-rel",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}})
	if !rel.Ok {
		t.Fatalf("holder release = %+v", rel)
	}

	// Resolve the promoted reservation by logical id (owner read path)
	// and release it by its NEW id: ownership extends from the
	// recorded logical-request ownership, no WaitGrant involved.
	res := roundTrip(t, sock, &Envelope{V: 1, Op: OpResolve, ID: "o-res",
		Body: map[string]any{"logical_request_id": "lr-oq"}})
	if !res.Ok {
		t.Fatalf("resolve promoted = %+v", res)
	}
	prsv, _ := res.Body["reservation_id"].(string)
	if prsv == "" || prsv == rsv {
		t.Fatalf("promoted id = %q, want a fresh id", prsv)
	}
	pepoch := int64(res.Body["epoch"].(float64))
	rel2 := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "o-rel2",
		Body: map[string]any{"reservation_id": prsv, "epoch": pepoch, "outcome": OutcomeSucceeded}})
	if !rel2.Ok {
		t.Fatalf("promoted release = %+v, want owner-extended grant", rel2)
	}

	// A forged reservation id is denied, never resolved or released.
	frel := roundTrip(t, sock, &Envelope{V: 1, Op: OpRelease, ID: "o-forge",
		Body: map[string]any{"reservation_id": "rsv-forged-1", "epoch": 1, "outcome": OutcomeSucceeded}})
	if frel.Ok || frel.Error == nil || frel.Error.Code != ErrPeerDenied {
		t.Fatalf("forged release = %+v, want %s", frel, ErrPeerDenied)
	}
}

func TestServerOwnershipExhaustionUnwinds(t *testing.T) {
	// Drive the cap directly: with room for exactly one grant's
	// records, the next grant cannot be protected, so the server
	// must unwind it and report OWNERSHIP_UNAVAILABLE — never an
	// executable grant without an owner.
	eng2 := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 0, DefaultProviderCap: 4}, nil)
	srv, sock2 := startDispatchServer(t, eng2, ServerConfig{AllowInferredOperators: true})
	srv.ownCap = 2
	first := roundTrip(t, sock2, &Envelope{V: 1, Op: OpAcquire, ID: "x-first",
		Body: body(t, acquireID("p1", "lr-xf", "a-xf", "idem-xf"), map[string]any{"lease_ttl_ms": 60000})})
	if !first.Ok || first.Body["decision"] != "admitted" {
		t.Fatalf("first acquire = %+v", first)
	}
	second := roundTrip(t, sock2, &Envelope{V: 1, Op: OpAcquire, ID: "x-second",
		Body: body(t, acquireID("p1", "lr-xs", "a-xs", "idem-xs"), map[string]any{"lease_ttl_ms": 60000})})
	if second.Ok || second.Error == nil || second.Error.Code != ErrOwnershipUnavailable {
		t.Fatalf("second acquire = %+v, want %s", second, ErrOwnershipUnavailable)
	}
	// The unwound grant holds no capacity: a fresh acquire after
	// freeing the index succeeds.
	srv.ownCap = 0
	third := roundTrip(t, sock2, &Envelope{V: 1, Op: OpAcquire, ID: "x-third",
		Body: body(t, acquireID("p1", "lr-xt", "a-xt", "idem-xt"), map[string]any{"lease_ttl_ms": 60000})})
	if !third.Ok || third.Body["decision"] != "admitted" {
		t.Fatalf("third acquire = %+v", third)
	}
}
