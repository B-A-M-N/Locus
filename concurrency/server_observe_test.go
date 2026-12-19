package concurrency

// Slice: ObserveTicket — read-only queued-ticket reconcile.
//
// OpObserve only reads reservation_id, so a Python client holding a queue
// ticket cannot reconcile it after a promotion race. OpObserveTicket
// closes that gap: it reports one ticket as queued / granted (with the
// new reservation id + epoch) / cancelled / expired / unknown as a pure
// engine lookup, gated by the same queue-token ownership as WaitGrant
// (unknown/forged tokens deny with PEER_DENIED).
//
// These tests drive Server.dispatch directly with synthetic peer
// identities (worker_test.go pattern): real loopback connections from one
// test process share one pid, so cross-worker denial is only expressible
// at the dispatch seam.

import (
	"testing"
	"time"
)

// observeSetup fronts a capacity-1 authority with a Server, holds the
// single slot as one worker, and queues a second attempt as the same
// worker. It returns the server, the worker peer/conn, the holder's
// reservation id + epoch, and the waiter's queue token.
func observeSetup(t *testing.T, lr, attempt, idem string) (*Server, peerCred, *connState, string, int64, string) {
	t.Helper()
	eng := NewEngine(Config{
		GatewayCapacity: 1, ForegroundReserve: 0,
		DefaultProviderCap: 1, MaxQueueDepth: 8, PerClientQueueLimit: 8,
	}, nil)
	srv := NewServer(ServerConfig{SocketPath: t.TempDir() + "/unused.sock", AllowInferredOperators: true}, eng)
	peer, cs := workerPeer(1000, 100)
	holderRsv, holderEpoch := acquireAs(t, srv, peer, cs, "lr-observe-holder")
	w := srv.dispatch(&Envelope{V: 1, Op: OpAcquire, ID: "ob-q",
		Body: body(t, acquireID("p1", lr, attempt, idem), map[string]any{"lease_ttl_ms": 60000})}, peer, cs)
	if !w.Ok {
		t.Fatalf("queue waiter = %+v, want ok", w)
	}
	if w.Body["decision"] != "queued" {
		t.Fatalf("waiter decision = %v, want queued", w.Body["decision"])
	}
	tok, _ := w.Body["queue_token"].(string)
	if tok == "" {
		t.Fatalf("no queue token: %+v", w.Body)
	}
	return srv, peer, cs, holderRsv, holderEpoch, tok
}

func observeAs(t *testing.T, srv *Server, peer peerCred, cs *connState, id, tok, lr string) *Response {
	t.Helper()
	return srv.dispatch(&Envelope{V: 1, Op: OpObserveTicket, ID: id,
		Body: map[string]any{"queue_token": tok, "logical_request_id": lr}}, peer, cs)
}

func TestServerObserveTicketQueued(t *testing.T) {
	srv, peer, cs, _, _, tok := observeSetup(t, "lr-ob-q", "a-ob-q", "idem-ob-q")
	r := observeAs(t, srv, peer, cs, "ob-1", tok, "lr-ob-q")
	if !r.Ok {
		t.Fatalf("observe queued = %+v, want ok", r)
	}
	if r.Body["status"] != GrantPending {
		t.Fatalf("status = %v, want %q", r.Body["status"], GrantPending)
	}
	if r.Body["queue_token"] != tok {
		t.Fatalf("queue_token = %v, want %q", r.Body["queue_token"], tok)
	}
}

func TestServerObserveTicketGrantedAfterPromotion(t *testing.T) {
	srv, peer, cs, holderRsv, holderEpoch, tok := observeSetup(t, "lr-ob-g", "a-ob-g", "idem-ob-g")

	// Free the single slot: the queued ticket promotes synchronously.
	rel := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "ob-rel",
		Body: map[string]any{"reservation_id": holderRsv, "epoch": holderEpoch, "outcome": OutcomeSucceeded}}, peer, cs)
	if !rel.Ok {
		t.Fatalf("release holder = %+v, want ok", rel)
	}

	r := observeAs(t, srv, peer, cs, "ob-2", tok, "lr-ob-g")
	if !r.Ok {
		t.Fatalf("observe granted = %+v, want ok", r)
	}
	if r.Body["status"] != GrantGranted {
		t.Fatalf("status = %v, want %q", r.Body["status"], GrantGranted)
	}
	rsv, _ := r.Body["reservation_id"].(string)
	if rsv == "" || rsv == holderRsv {
		t.Fatalf("reservation_id = %q, want the new promoted grant (holder was %q)", rsv, holderRsv)
	}
	// The exact-ticket wait agrees: same reservation, no orphan, no loss.
	if g := srv.eng.WaitGrant(tok, time.Time{}); g.Decision != GrantGranted || g.ReservationID != rsv {
		t.Fatalf("waitgate = %+v, want granted %q", g, rsv)
	}
}

func TestServerObserveTicketCancelledAfterCancel(t *testing.T) {
	srv, peer, cs, _, _, tok := observeSetup(t, "lr-ob-c", "a-ob-c", "idem-ob-c")
	c := srv.dispatch(&Envelope{V: 1, Op: OpCancelPending, ID: "ob-cancel",
		Body: map[string]any{"queue_token": tok, "logical_request_id": "lr-ob-c"}}, peer, cs)
	if !c.Ok {
		t.Fatalf("cancel = %+v, want ok", c)
	}
	r := observeAs(t, srv, peer, cs, "ob-3", tok, "lr-ob-c")
	if !r.Ok {
		t.Fatalf("observe cancelled = %+v, want ok", r)
	}
	if r.Body["status"] != GrantCancelled {
		t.Fatalf("status = %v, want %q", r.Body["status"], GrantCancelled)
	}
}

func TestServerObserveTicketForgedTokenDenied(t *testing.T) {
	srv, peer, cs, _, _, tok := observeSetup(t, "lr-ob-f", "a-ob-f", "idem-ob-f")

	// A forged (never-issued) token denies even for the owning worker:
	// unknown tokens have no ownership record, and the gate is
	// fail-closed.
	if denied := observeAs(t, srv, peer, cs, "ob-f1", "tok-forged-never-issued", "lr-nope"); mustCode(t, denied) != ErrPeerDenied {
		t.Fatalf("forged token code = %v, want %s", denied.Error, ErrPeerDenied)
	}

	// A different worker presenting only the ticket token also denies.
	peerB, connB := workerPeer(1000, 101)
	if denied := observeAs(t, srv, peerB, connB, "ob-f2", tok, "lr-ob-f"); mustCode(t, denied) != ErrPeerDenied {
		t.Fatalf("cross-worker code = %v, want %s", denied.Error, ErrPeerDenied)
	}

	// The ticket itself is untouched: the owner still observes queued.
	r := observeAs(t, srv, peer, cs, "ob-f3", tok, "lr-ob-f")
	if !r.Ok || r.Body["status"] != GrantPending {
		t.Fatalf("owner observe after denied attempts = %+v, want queued", r)
	}

	// Engine-level unknown: a token the authority never issued reports
	// unknown as a pure lookup (no state created, no error).
	if st := srv.eng.TicketStatus("tok-forged-never-issued", ""); st.Status != TicketUnknown {
		t.Fatalf("engine unknown = %+v, want %q", st, TicketUnknown)
	}
}
