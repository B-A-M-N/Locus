package concurrency

import (
	"os"
	"testing"
)

// C-1: explicit worker/operator UID configuration for separate service
// identities.
//
// When AllowedUIDs is empty, NewServer() permits only the daemon's own
// effective UID, and peerInfo() checks that allow-list BEFORE checking
// whether the peer has operator privileges. An operator running under a
// distinct configured UID is therefore rejected before its operator role
// is ever evaluated.
//
// Required behaviour:
//   - Worker UIDs may acquire/release but cannot change policy or
//     reconcile recovery.
//   - Operator UIDs may perform authorized administration.
//   - Unknown identities are denied.
//   - Every operator UID must be an allowed peer.
//   - Worker UIDs must NOT gain operator privileges.
//   - The explicit --allow-inferred-operators opt-in stays for
//     same-UID development.

func TestNewServerBuildsAllowedSetFromWorkersAndOperators(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	// 1000 = worker, 1001 = operator. They are DIFFERENT service
	// identities: the operator must be reachable even though it is
	// not the worker UID.
	srv := NewServer(ServerConfig{
		SocketPath:   "/tmp/never-bound.sock",
		AllowedUIDs:  []uint32{1000},
		OperatorUIDs: []uint32{1001},
	}, eng)

	if !srv.allow[1000] {
		t.Fatal("worker UID 1000 must be an allowed peer")
	}
	if !srv.allow[1001] {
		t.Fatal("operator UID 1001 must be an allowed peer even when it is not in AllowedUIDs")
	}
	if srv.allow[1002] {
		t.Fatal("unknown UID 1002 must not be an allowed peer")
	}
	// Worker UIDs must NOT gain operator privileges.
	if srv.oper[1000] {
		t.Fatal("worker UID 1000 must not have the operator role")
	}
	if !srv.oper[1001] {
		t.Fatal("operator UID 1001 must have the operator role")
	}
}

func TestNewServerKeepsOperatorSetSeparateFromWorkerSet(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{
		SocketPath:   "/tmp/never-bound.sock",
		AllowedUIDs:  []uint32{1000, 1001},
		OperatorUIDs: []uint32{1001},
	}, eng)
	if !srv.allow[1000] || !srv.allow[1001] {
		t.Fatal("both configured workers must be allowed peers")
	}
	if srv.oper[1000] {
		t.Fatal("a worker UID must not become an operator")
	}
	if !srv.oper[1001] {
		t.Fatal("the configured operator must have the operator role")
	}
}

func TestNewServerValidatesEveryOperatorUIDIsAnAllowedPeer(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	// Every configured operator UID must end up an allowed peer: an
	// operator that is not reachable would be rejected at the
	// allow-list check before its operator role could be evaluated.
	srv := NewServer(ServerConfig{
		SocketPath:   "/tmp/never-bound.sock",
		AllowedUIDs:  []uint32{1000},
		OperatorUIDs: []uint32{1001},
	}, eng)
	if !srv.allow[1001] {
		t.Fatal("every operator UID must be validated into the allowed peer set")
	}
	if srv.allow[1002] {
		t.Fatal("an unrelated UID must not become an allowed peer")
	}
	// The operator set is exactly the configured operators: no worker
	// UID is silently promoted to operator.
	if len(srv.oper) != 1 || !srv.oper[1001] {
		t.Fatalf("operator set must be exactly the configured operators, got %v", srv.oper)
	}
}

func TestDefaultAllowedSetIsOwnEUIDOnly(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: "/tmp/never-bound.sock"}, eng)
	own := uint32(os.Geteuid())
	if !srv.allow[own] {
		t.Fatal("the daemon's own effective UID must be an allowed peer by default")
	}
	if len(srv.allow) != 1 {
		t.Fatalf("default allowed set must contain exactly one UID, got %d", len(srv.allow))
	}
}
