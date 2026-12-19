package concurrency

// Slice: ownership duplicate registration — same-owner re-register is
// idempotent success, cross-owner duplicate is denied (never success),
// for both reservation keys and queue ticket keys.

import (
	"testing"
	"time"
)

// dupWorker returns two distinct authenticated workers: same uid, different
// pids — the cross-process shape the (uid, pid) peerKey distinguishes.
func dupWorkers() (peerKey, peerKey) {
	return peerKey{uid: 1001, pid: 5001}, peerKey{uid: 1001, pid: 5002}
}

func dupPeer(w peerKey) peerCred { return peerCred{uid: w.uid, pid: w.pid} }

func dupCS(w peerKey) *connState { return &connState{peer: w} }

// dupEpoch reads a numeric body field regardless of whether it crossed a
// JSON round-trip (float64) or came straight from dispatch (uint64).
func dupEpoch(t *testing.T, m map[string]any, key string) int64 {
	t.Helper()
	switch v := m[key].(type) {
	case uint64:
		return int64(v)
	case int64:
		return v
	case float64:
		return int64(v)
	}
	t.Fatalf("epoch field %q has type %T, want numeric", key, m[key])
	return 0
}

func dupAcquire(t *testing.T, srv *Server, w peerKey, id, lr, attempt, idem string) *Response {
	t.Helper()
	return srv.dispatch(&Envelope{V: 1, Op: OpAcquire, ID: id,
		Body: body(t, acquireID("p1", lr, attempt, idem), map[string]any{"lease_ttl_ms": 60000})},
		dupPeer(w), dupCS(w))
}

func TestOwnRecordSameOwnerDuplicateSucceeds(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: "/tmp/dup-own.sock", AllowInferredOperators: true}, eng)
	wA, _ := dupWorkers()

	// Reservation key: first record and same-owner re-register both succeed.
	if v := srv.ownRecord(wA, ownRes, "rsv-dup-1"); v != ownOK {
		t.Fatalf("first res record = %v, want ownOK", v)
	}
	if v := srv.ownRecord(wA, ownRes, "rsv-dup-1"); v != ownOK {
		t.Fatalf("same-owner res re-register = %v, want ownOK", v)
	}
	// Queue ticket key: same discipline.
	if v := srv.ownRecord(wA, ownTok, "q-dup-1"); v != ownOK {
		t.Fatalf("first tok record = %v, want ownOK", v)
	}
	if v := srv.ownRecord(wA, ownTok, "q-dup-1"); v != ownOK {
		t.Fatalf("same-owner tok re-register = %v, want ownOK", v)
	}
	if !srv.ownCheck(wA, ownRes, "rsv-dup-1") || !srv.ownCheck(wA, ownTok, "q-dup-1") {
		t.Fatalf("owner lost its own keys after re-register")
	}

	// Same-owner re-register consumes no new entry: it succeeds even when
	// the index is full for new keys.
	srv.ownCap = 2 // res + tok entries above fill it
	if v := srv.ownRecord(wA, ownRes, "rsv-dup-1"); v != ownOK {
		t.Fatalf("same-owner re-register when full = %v, want ownOK", v)
	}
	if v := srv.ownRecord(wA, ownRes, "rsv-new-when-full"); v != ownFull {
		t.Fatalf("new key when full = %v, want ownFull", v)
	}
}

func TestOwnRecordCrossOwnerDuplicateDenied(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: "/tmp/dup-cross.sock", AllowInferredOperators: true}, eng)
	wA, wB := dupWorkers()

	for _, tc := range []struct{ kind, id string }{
		{ownRes, "rsv-x-1"},
		{ownTok, "q-x-1"},
		{ownLid, "lr-x-1"},
	} {
		if v := srv.ownRecord(wA, tc.kind, tc.id); v != ownOK {
			t.Fatalf("first record %s/%s = %v, want ownOK", tc.kind, tc.id, v)
		}
		// Different owner: denied, never success.
		if v := srv.ownRecord(wB, tc.kind, tc.id); v != ownConflict {
			t.Fatalf("cross-owner record %s/%s = %v, want ownConflict", tc.kind, tc.id, v)
		}
		// The recorded owner is untouched: no overwrite, no takeover.
		if !srv.ownCheck(wA, tc.kind, tc.id) {
			t.Fatalf("original owner lost %s/%s after conflict", tc.kind, tc.id)
		}
		if srv.ownCheck(wB, tc.kind, tc.id) {
			t.Fatalf("conflicting worker passes ownCheck for %s/%s", tc.kind, tc.id)
		}
		// Repeated attempts stay denied.
		if v := srv.ownRecord(wB, tc.kind, tc.id); v != ownConflict {
			t.Fatalf("repeat cross-owner record %s/%s = %v, want ownConflict", tc.kind, tc.id, v)
		}
	}
}

func TestServerCrossOwnerIdempotentAcquireDenied(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 1, ForegroundReserve: 0, DefaultProviderCap: 1}, nil)
	srv := NewServer(ServerConfig{SocketPath: "/tmp/dup-acq.sock", AllowInferredOperators: true}, eng)
	wA, wB := dupWorkers()

	// Owner acquires: admitted.
	acq := dupAcquire(t, srv, wA, "d-fill", "lr-df", "a-df", "idem-df")
	if !acq.Ok || acq.Body["decision"] != "admitted" {
		t.Fatalf("owner acquire = %+v", acq)
	}
	rsv, _ := acq.Body["reservation_id"].(string)
	epoch := dupEpoch(t, acq.Body, "epoch")

	// Same worker replaying the identical frame is idempotent success on
	// the same handle.
	replay := dupAcquire(t, srv, wA, "d-replay", "lr-df", "a-df", "idem-df")
	if !replay.Ok || replay.Body["reservation_id"] != rsv {
		t.Fatalf("same-owner replay = %+v, want Ok on %s", replay, rsv)
	}

	// Different worker replaying the identical frame: denied, never
	// success — and the owner's live grant is left alone (no unwind).
	xreplay := dupAcquire(t, srv, wB, "d-xreplay", "lr-df", "a-df", "idem-df")
	if xreplay.Ok || xreplay.Error == nil || xreplay.Error.Code != ErrPeerDenied {
		t.Fatalf("cross-owner replay = %+v, want %s", xreplay, ErrPeerDenied)
	}
	obs := srv.dispatch(&Envelope{V: 1, Op: OpObserve, ID: "d-obs",
		Body: map[string]any{"reservation_id": rsv}}, dupPeer(wA), dupCS(wA))
	if !obs.Ok {
		t.Fatalf("owner observe after cross-owner replay = %+v, want Ok (grant live)", obs)
	}

	// Queue a ticket as the owner behind the filled slot.
	q := dupAcquire(t, srv, wA, "d-q", "lr-dq", "a-dq", "idem-dq")
	if !q.Ok || q.Body["decision"] != "queued" {
		t.Fatalf("owner queue = %+v", q)
	}
	tok, _ := q.Body["queue_token"].(string)

	// Different worker replaying the queued frame: denied, and the owner's
	// ticket stays queued (no withdraw).
	xq := dupAcquire(t, srv, wB, "d-xq", "lr-dq", "a-dq", "idem-dq")
	if xq.Ok || xq.Error == nil || xq.Error.Code != ErrPeerDenied {
		t.Fatalf("cross-owner queue replay = %+v, want %s", xq, ErrPeerDenied)
	}
	st := srv.dispatch(&Envelope{V: 1, Op: OpObserveTicket, ID: "d-st",
		Body: map[string]any{"queue_token": tok, "logical_request_id": "lr-dq"}},
		dupPeer(wA), dupCS(wA))
	if !st.Ok || st.Body["status"] != GrantPending {
		t.Fatalf("owner ticket after cross-owner replay = %+v, want queued", st)
	}

	// Owner still settles both handles normally: release the holder (which
	// auto-promotes the queued ticket), then resolve and release the
	// promoted grant.
	if r := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "d-rel",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}},
		dupPeer(wA), dupCS(wA)); !r.Ok {
		t.Fatalf("owner release = %+v", r)
	}
	res := srv.dispatch(&Envelope{V: 1, Op: OpResolve, ID: "d-res",
		Body: map[string]any{"logical_request_id": "lr-dq"}}, dupPeer(wA), dupCS(wA))
	if !res.Ok {
		t.Fatalf("owner resolve promoted = %+v", res)
	}
	prsv, _ := res.Body["reservation_id"].(string)
	pepoch := dupEpoch(t, res.Body, "epoch")
	if r := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "d-rel2",
		Body: map[string]any{"reservation_id": prsv, "epoch": pepoch, "outcome": OutcomeSucceeded}},
		dupPeer(wA), dupCS(wA)); !r.Ok {
		t.Fatalf("owner promoted release = %+v", r)
	}
}

func TestServerForgedSelectorsDenied(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 0, DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: "/tmp/dup-forge.sock", AllowInferredOperators: true}, eng)
	wA, wB := dupWorkers()

	acq := dupAcquire(t, srv, wA, "f-acq", "lr-fa", "a-fa", "idem-fa")
	if !acq.Ok {
		t.Fatalf("owner acquire = %+v", acq)
	}
	rsv, _ := acq.Body["reservation_id"].(string)
	epoch := dupEpoch(t, acq.Body, "epoch")

	// Never-issued selectors are denied before reaching the engine.
	forged := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "f-forge",
		Body: map[string]any{"reservation_id": "rsv-forged-1", "epoch": 1, "outcome": OutcomeSucceeded}},
		dupPeer(wB), dupCS(wB))
	if forged.Ok || forged.Error == nil || forged.Error.Code != ErrPeerDenied {
		t.Fatalf("forged release = %+v, want %s", forged, ErrPeerDenied)
	}
	for _, op := range []string{OpWaitGrant, OpObserveTicket} {
		r := srv.dispatch(&Envelope{V: 1, Op: op, ID: "f-forge-" + op,
			Body: map[string]any{"queue_token": "q-forged-1"}}, dupPeer(wB), dupCS(wB))
		if r.Ok || r.Error == nil || r.Error.Code != ErrPeerDenied {
			t.Fatalf("forged %s = %+v, want %s", op, r, ErrPeerDenied)
		}
	}

	// A live handle owned by another worker is equally denied.
	rel := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "f-xrel",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}},
		dupPeer(wB), dupCS(wB))
	if rel.Ok || rel.Error == nil || rel.Error.Code != ErrPeerDenied {
		t.Fatalf("cross-owner release = %+v, want %s", rel, ErrPeerDenied)
	}
	obs := srv.dispatch(&Envelope{V: 1, Op: OpObserve, ID: "f-xobs",
		Body: map[string]any{"reservation_id": rsv}}, dupPeer(wB), dupCS(wB))
	if obs.Ok || obs.Error == nil || obs.Error.Code != ErrPeerDenied {
		t.Fatalf("cross-owner observe = %+v, want %s", obs, ErrPeerDenied)
	}

	// The owner is unaffected: observe, renew, release all succeed.
	if r := srv.dispatch(&Envelope{V: 1, Op: OpObserve, ID: "f-obs",
		Body: map[string]any{"reservation_id": rsv}}, dupPeer(wA), dupCS(wA)); !r.Ok {
		t.Fatalf("owner observe = %+v", r)
	}
	if r := srv.dispatch(&Envelope{V: 1, Op: OpRenewLease, ID: "f-renew",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "additional_ttl_ms": 60000}},
		dupPeer(wA), dupCS(wA)); !r.Ok {
		t.Fatalf("owner renew = %+v", r)
	}
	if r := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "f-rel",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}},
		dupPeer(wA), dupCS(wA)); !r.Ok {
		t.Fatalf("owner release = %+v", r)
	}
}

func TestServerOwnershipNormalFlowsUnaffected(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 1, ForegroundReserve: 0, DefaultProviderCap: 1}, nil)
	srv := NewServer(ServerConfig{SocketPath: "/tmp/dup-flows.sock", AllowInferredOperators: true}, eng)
	wA, _ := dupWorkers()

	// Fill the single slot, queue behind it.
	fill := dupAcquire(t, srv, wA, "n-fill", "lr-nf", "a-nf", "idem-nf")
	if !fill.Ok || fill.Body["decision"] != "admitted" {
		t.Fatalf("fill acquire = %+v", fill)
	}
	q := dupAcquire(t, srv, wA, "n-q", "lr-nq", "a-nq", "idem-nq")
	if !q.Ok || q.Body["decision"] != "queued" {
		t.Fatalf("queue acquire = %+v", q)
	}
	tok, _ := q.Body["queue_token"].(string)

	// Zero-deadline poll: still queued, no state change.
	poll := srv.dispatch(&Envelope{V: 1, Op: OpWaitGrant, ID: "n-poll",
		Body: map[string]any{"queue_token": tok}}, dupPeer(wA), dupCS(wA))
	if !poll.Ok || poll.Body["decision"] != "queued" {
		t.Fatalf("poll = %+v, want queued", poll)
	}

	// Release the holder: bounded wait observes the promotion, and a
	// repeat wait re-registers the same owner idempotently.
	rsv, _ := fill.Body["reservation_id"].(string)
	epoch := dupEpoch(t, fill.Body, "epoch")
	if r := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "n-rel",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}},
		dupPeer(wA), dupCS(wA)); !r.Ok {
		t.Fatalf("holder release = %+v", r)
	}
	waitBody := map[string]any{"queue_token": tok,
		"deadline_unix_nano": time.Now().Add(5 * time.Second).UnixNano()}
	got := srv.dispatch(&Envelope{V: 1, Op: OpWaitGrant, ID: "n-got", Body: waitBody},
		dupPeer(wA), dupCS(wA))
	if !got.Ok || got.Body["decision"] != "granted" {
		t.Fatalf("wait = %+v, want granted", got)
	}
	grsv, _ := got.Body["reservation_id"].(string)
	gepoch := dupEpoch(t, got.Body, "epoch")
	again := srv.dispatch(&Envelope{V: 1, Op: OpWaitGrant, ID: "n-again",
		Body: map[string]any{"queue_token": tok}}, dupPeer(wA), dupCS(wA))
	if !again.Ok || again.Body["decision"] != "granted" || again.Body["reservation_id"] != grsv {
		t.Fatalf("repeat wait = %+v, want granted on %s", again, grsv)
	}

	// Resolve by logical id and release the promoted grant; duplicate
	// release stays idempotent success.
	res := srv.dispatch(&Envelope{V: 1, Op: OpResolve, ID: "n-res",
		Body: map[string]any{"logical_request_id": "lr-nq"}}, dupPeer(wA), dupCS(wA))
	if !res.Ok || res.Body["reservation_id"] != grsv {
		t.Fatalf("resolve = %+v, want %s", res, grsv)
	}
	if r := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "n-rel2",
		Body: map[string]any{"reservation_id": grsv, "epoch": gepoch, "outcome": OutcomeSucceeded}},
		dupPeer(wA), dupCS(wA)); !r.Ok {
		t.Fatalf("promoted release = %+v", r)
	}
	dup := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "n-dup",
		Body: map[string]any{"reservation_id": grsv, "epoch": gepoch, "outcome": OutcomeSucceeded}},
		dupPeer(wA), dupCS(wA))
	if !dup.Ok || dup.Body["duplicate"] != true {
		t.Fatalf("duplicate release = %+v, want idempotent success", dup)
	}
}
