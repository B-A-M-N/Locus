package concurrency

// Slice: worker ownership — grants bind to the stable authenticated
// worker identity (SO_PEERCRED uid+pid at Acquire, scoped to this
// authority instance), not to the connection that carried the Acquire.
// Release requires the owning worker; cross-worker access by ID alone
// fails closed with PEER_DENIED.
//
// These tests drive Server.dispatch directly with synthetic peer
// identities: real socket connections from one test process all share
// one pid, so distinct workers cannot be distinguished over loopback.
// dispatch is the seam where SO_PEERCRED identity enters the ownership
// decision, and serveConn builds connState from exactly that identity.

import (
	"testing"
)

// workerPeer builds the credential and connection state one worker
// connection would present: same (uid, pid) across reconnects of the
// same worker, a different pid for a different worker process.
func workerPeer(uid, pid uint32) (peerCred, *connState) {
	peer := peerCred{uid: uid, pid: pid}
	return peer, &connState{peer: peerKey{uid: uid, pid: pid}}
}

func acquireAs(t *testing.T, srv *Server, peer peerCred, cs *connState, lr string) (rsv string, epoch int64) {
	t.Helper()
	acq := srv.dispatch(&Envelope{V: 1, Op: OpAcquire, ID: "w-" + lr,
		Body: body(t, acquireID("p1", lr, "a-"+lr, "idem-"+lr), map[string]any{"lease_ttl_ms": 60000})}, peer, cs)
	if !acq.Ok {
		t.Fatalf("acquire as worker %+v = %+v", peer, acq)
	}
	rsv, _ = acq.Body["reservation_id"].(string)
	switch ep := acq.Body["epoch"].(type) {
	case float64:
		epoch = int64(ep)
	case uint64:
		epoch = int64(ep)
	case int64:
		epoch = ep
	case int:
		epoch = int64(ep)
	}
	if rsv == "" {
		t.Fatalf("no reservation id: %+v", acq.Body)
	}
	return rsv, epoch
}

func TestWorkerOwnershipReconnectReleaseSucceeds(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: t.TempDir() + "/unused.sock", AllowInferredOperators: true}, eng)

	// Acquire on one connection as worker (uid 1000, pid 100).
	peer, first := workerPeer(1000, 100)
	rsv, epoch := acquireAs(t, srv, peer, first, "lr-reconnect")

	// Reconnect: a NEW connection presenting the SAME worker identity
	// releases successfully — ownership survived the (per-RPC) close.
	_, second := workerPeer(1000, 100)
	rel := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "w-rel",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}}, peer, second)
	if !rel.Ok {
		t.Fatalf("reconnect release as same worker = %+v, want ok", rel)
	}
	if rel.Body["settled"] != true {
		t.Fatalf("reconnect release body = %+v, want settled:true", rel.Body)
	}
}

func TestWorkerOwnershipCrossWorkerReleaseDenied(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: t.TempDir() + "/unused.sock", AllowInferredOperators: true}, eng)

	peerA, connA := workerPeer(1000, 100)
	rsv, epoch := acquireAs(t, srv, peerA, connA, "lr-cross")

	// A different worker (same uid, different pid — a second gateway
	// worker process) presenting only the reservation ID fails closed.
	peerB, connB := workerPeer(1000, 101)
	if denied := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "w-xeno",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}}, peerB, connB); mustCode(t, denied) != ErrPeerDenied {
		t.Fatalf("cross-worker release code = %v, want %s", denied.Error, ErrPeerDenied)
	}

	// The grant is intact: the owning worker still releases cleanly.
	if rel := srv.dispatch(&Envelope{V: 1, Op: OpRelease, ID: "w-owner",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}}, peerA, connA); !rel.Ok {
		t.Fatalf("owner release after denied attempt = %+v, want ok", rel)
	}
}
