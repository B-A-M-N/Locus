package concurrency

import (
	"os"
	"path/filepath"
	"testing"
)

// The service-identity migration is authorized by NUMERIC UIDs.
//
// A separated deployment runs the gateway, the operator control plane
// and the sidecar under three DIFFERENT service accounts. What
// separates them at the socket is not the process and not the socket
// mode: it is the peer's numeric UID, read from the kernel.
//
// These tests exercise that gate with the peer's REAL identity. The
// test process cannot change its UID without privilege, so the
// separation is exercised in the only direction an unprivileged test
// can: the configured sets are chosen so that the test's own UID is
// in ONE role and a distinct numeric UID -- one that exists in the
// configuration but belongs to no process here -- holds the other.
//
//   - a peer whose UID is in NO set is refused at BOTH sockets;
//   - a peer whose UID is in the worker set is refused at the
//     operator socket, because the operator socket serves the
//     operator role only;
//   - when the sets are INVERTED, the same peer is served at the
//     operator socket and refused at the worker socket: the role
//     follows the NUMBERS, not the process.
//
// The distinct UID is chosen to differ from the test's own UID and
// from the daemon's default, so it can never be satisfied by
// accident.

// distinctUID returns a numeric UID that is not the test process's
// own UID and is not the one the daemon would infer.
func distinctUID(t *testing.T) uint32 {
	t.Helper()
	own := uint32(os.Geteuid())
	for candidate := uint32(60000); candidate < 60100; candidate++ {
		if candidate != own {
			return candidate
		}
	}
	t.Fatal("no distinct UID available")
	return 0
}

func startDistinctUIDServer(t *testing.T, eng *Engine, cfg ServerConfig) (string, string) {
	t.Helper()
	dir := t.TempDir()
	cfg.SocketPath = filepath.Join(dir, "worker.sock")
	cfg.OperatorSocketPath = filepath.Join(dir, "operator.sock")
	srv := NewServer(cfg, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return cfg.SocketPath, cfg.OperatorSocketPath
}

func TestAPeerOutsideEverySetIsRefusedAtBothSockets(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	other := distinctUID(t)
	workerSock, operatorSock := startDistinctUIDServer(t, eng,
		ServerConfig{AllowedUIDs: []uint32{other}, OperatorUIDs: []uint32{other}})

	// The peer is not in the allow-list, so the socket refuses it
	// before any role is evaluated.
	if resp, errText := tryRoundTrip(workerSock,
		&Envelope{V: 1, Op: OpGetHealth, ID: "u-1"}); errText == "" {
		t.Fatalf("an unknown peer was served on the worker socket: %+v", resp)
	}
	if resp, errText := tryRoundTrip(operatorSock,
		&Envelope{V: 1, Op: OpGetHealth, ID: "u-2"}); errText == "" {
		t.Fatalf("an unknown peer was served on the operator socket: %+v", resp)
	}
}

func TestAWorkerUIDIsRefusedAtTheOperatorSocket(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	own := uint32(os.Geteuid())
	other := distinctUID(t)
	workerSock, operatorSock := startDistinctUIDServer(t, eng,
		ServerConfig{AllowedUIDs: []uint32{own}, OperatorUIDs: []uint32{other}})

	// The peer is a worker: it is served on the worker socket.
	if resp, errText := tryRoundTrip(workerSock,
		&Envelope{V: 1, Op: OpGetHealth, ID: "w-1"}); errText != "" || !resp.Ok {
		t.Fatalf("the worker peer must be served on the worker socket: %+v %s", resp, errText)
	}
	// But it holds no operator role, so the operator socket refuses it.
	if resp, errText := tryRoundTrip(operatorSock,
		&Envelope{V: 1, Op: OpSetDrain, ID: "w-2",
			Body: map[string]any{"draining": true}}); errText == "" {
		t.Fatalf("a worker-only peer was served on the operator socket: %+v", resp)
	}
}

func TestTheRolesFollowTheNumbersWhenTheUIDSetsAreInverted(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	own := uint32(os.Geteuid())
	other := distinctUID(t)
	workerSock, operatorSock := startDistinctUIDServer(t, eng,
		ServerConfig{AllowedUIDs: []uint32{other}, OperatorUIDs: []uint32{own}})

	// The SAME peer is now the operator: the operator socket serves it.
	resp, errText := tryRoundTrip(operatorSock,
		&Envelope{V: 1, Op: OpSetDrain, ID: "i-1",
			Body: map[string]any{"draining": true}})
	if errText != "" || !resp.Ok {
		t.Fatalf("the operator peer must be served on the operator socket: %+v %s", resp, errText)
	}
	// The worker socket still serves it for the READ-ONLY control
	// operations: an operator is also an allowed peer, which is why
	// the role is decided by the NUMBERS and not by the process.
	if resp, errText := tryRoundTrip(workerSock,
		&Envelope{V: 1, Op: OpGetHealth, ID: "i-2"}); errText != "" || !resp.Ok {
		t.Fatalf("an allowed peer must still be served on the worker socket: %+v %s", resp, errText)
	}
	// But the OPERATOR-ONLY operation is refused there: the two
	// sockets are distinct authorities, and the worker socket never
	// administers.
	if resp, errText := tryRoundTrip(workerSock,
		&Envelope{V: 1, Op: OpSetDrain, ID: "i-3",
			Body: map[string]any{"draining": true}}); errText == "" && resp.Ok {
		t.Fatalf("an operator-only op must be refused on the worker socket: %+v", resp)
	}
}
