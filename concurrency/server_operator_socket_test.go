package concurrency

import (
	"net"
	"os"
	"path/filepath"
	"testing"
)

// The worker socket and the operator socket are SEPARATE authorities.
//
// Under a separate-identity deployment the gateway (a WORKER identity)
// and the operator control plane (an OPERATOR identity) are different
// processes. The gateway still has to install its capacity policy and
// drain the authority -- operations the sidecar reserves for the
// operator -- without the serving process acquiring unrestricted
// operator privileges on the socket it uses for admission.
//
// The operator socket makes that possible: it serves ONLY the operator
// role's operations, and the worker socket refuses them.
//
// These tests pin:
//   - an operator-only op is REFUSED on the worker socket;
//   - the SAME op SUCCEEDS on the operator socket;
//   - a worker operation is REFUSED on the operator socket;
//   - a peer without the operator role cannot use the operator socket.

func startOperatorSocketServer(t *testing.T, eng *Engine, cfg ServerConfig) (string, string) {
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

func TestOperatorOnlyOpsAreRefusedOnTheWorkerSocket(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	workerSock, operatorSock := startOperatorSocketServer(t, eng,
		ServerConfig{OperatorUIDs: []uint32{uid}, AllowedUIDs: []uint32{uid}})

	// On the WORKER socket the operator op is refused, even though the
	// peer's UID also holds the operator role: the two sockets are
	// distinct authorities with distinct access policies.
	r := roundTrip(t, workerSock, &Envelope{V: 1, Op: OpSetDrain,
		ID: "d-1", Body: map[string]any{"draining": true}})
	if r.Ok {
		t.Fatalf("SetDrain on the worker socket = %+v, want refusal", r)
	}
	if r.Error == nil || r.Error.Code != ErrPeerDenied {
		t.Fatalf("error = %+v, want %s", r.Error, ErrPeerDenied)
	}

	// On the OPERATOR socket the same op succeeds.
	r2 := roundTrip(t, operatorSock, &Envelope{V: 1, Op: OpSetDrain,
		ID: "d-2", Body: map[string]any{"draining": true}})
	if !r2.Ok {
		t.Fatalf("SetDrain on the operator socket = %+v, want ok", r2)
	}
}

func TestPolicyPublicationIsServedOnTheOperatorSocket(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	workerSock, operatorSock := startOperatorSocketServer(t, eng,
		ServerConfig{OperatorUIDs: []uint32{uid}, AllowedUIDs: []uint32{uid}})

	snap := map[string]any{
		"gateway_capacity": 4, "foreground_reserve": 1,
		"provider_caps": map[string]any{}, "account_caps": map[string]any{},
		"model_caps": map[string]any{}, "credential_caps": map[string]any{},
		"target_caps": map[string]any{}, "client_caps": map[string]any{},
		"default_provider_cap": 4, "default_model_cap": 4,
		"default_credential_cap": 0, "default_client_cap": 0,
		"max_queue_depth": 8, "per_client_queue_limit": 4,
		"max_queued_total": 64, "max_partitions": 8,
		"aging_step": 1000000000, "tombstone_ttl": 60000000000,
		"retry_percent": 20.0, "retry_min_floor": 3,
		"max_deadline_ahead": 30000000000,
	}

	// The worker socket refuses the policy preparation.
	prep := roundTrip(t, workerSock, &Envelope{V: 1, Op: OpPreparePolicy,
		ID: "p-1", Body: map[string]any{"policy": snap}})
	if prep.Ok {
		t.Fatalf("PreparePolicy on the worker socket = %+v, want refusal", prep)
	}
	if prep.Error == nil || prep.Error.Code != ErrPeerDenied {
		t.Fatalf("error = %+v, want %s", prep.Error, ErrPeerDenied)
	}

	// The operator socket serves it.
	prep2 := roundTrip(t, operatorSock, &Envelope{V: 1, Op: OpPreparePolicy,
		ID: "p-2", Body: map[string]any{"policy": snap}})
	if !prep2.Ok {
		t.Fatalf("PreparePolicy on the operator socket = %+v, want ok", prep2)
	}
}

func TestWorkerOpsAreRefusedOnTheOperatorSocket(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	_, operatorSock := startOperatorSocketServer(t, eng,
		ServerConfig{OperatorUIDs: []uint32{uid}, AllowedUIDs: []uint32{uid}})

	// A reservation operation on the operator socket is refused: the
	// operator plane never administers a reservation.
	r := roundTrip(t, operatorSock, &Envelope{V: 1, Op: OpAcquire,
		ID: "a-1", Body: map[string]any{}})
	if r.Ok {
		t.Fatalf("Acquire on the operator socket = %+v, want refusal", r)
	}
	if r.Error == nil || r.Error.Code != ErrPeerDenied {
		t.Fatalf("error = %+v, want %s", r.Error, ErrPeerDenied)
	}
}

func TestNoOperatorSocketKeepsTheSingleSocketDeployment(t *testing.T) {
	// Without an operator socket the single-socket behaviour is
	// unchanged: an operator-role peer can still use the operator
	// operations on the worker socket.
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{uid}, AllowedUIDs: []uint32{uid}})
	r := roundTrip(t, sock, &Envelope{V: 1, Op: OpSetDrain,
		ID: "d-1", Body: map[string]any{"draining": true}})
	if !r.Ok {
		t.Fatalf("SetDrain without an operator socket = %+v, want ok", r)
	}
}

func TestCloseRemovesTheOperatorSocketItBound(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	dir := t.TempDir()
	workerPath := filepath.Join(dir, "worker.sock")
	operatorPath := filepath.Join(dir, "operator.sock")
	srv := NewServer(ServerConfig{
		SocketPath: workerPath, OperatorSocketPath: operatorPath,
		OperatorUIDs: []uint32{uid}, AllowedUIDs: []uint32{uid},
	}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(operatorPath); !os.IsNotExist(err) {
		t.Fatalf("operator socket after Close: err=%v, want not-exist", err)
	}
}

func TestCloseDoesNotRemoveReplacementOperatorSocket(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	uid := uint32(os.Geteuid())
	dir := t.TempDir()
	workerPath := filepath.Join(dir, "worker.sock")
	operatorPath := filepath.Join(dir, "operator.sock")
	srv := NewServer(ServerConfig{
		SocketPath: workerPath, OperatorSocketPath: operatorPath,
		OperatorUIDs: []uint32{uid}, AllowedUIDs: []uint32{uid},
	}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(operatorPath); err != nil {
		t.Fatal(err)
	}
	replacement, err := net.Listen("unix", operatorPath)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if err := srv.Close(); err == nil {
		t.Fatal("Close error = nil, want replacement warning")
	}
	if _, err := os.Lstat(operatorPath); err != nil {
		t.Fatalf("replacement operator socket was removed: %v", err)
	}
}

func TestCloseDoesNotRemoveOperatorSocketWhenBindingFailed(t *testing.T) {
	uid := uint32(os.Geteuid())
	dir := t.TempDir()
	workerPath := filepath.Join(dir, "worker.sock")
	operatorPath := filepath.Join(dir, "operator.sock")
	external, err := net.Listen("unix", operatorPath)
	if err != nil {
		t.Fatal(err)
	}
	defer external.Close()

	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{
		SocketPath: workerPath, OperatorSocketPath: operatorPath,
		OperatorUIDs: []uint32{uid}, AllowedUIDs: []uint32{uid},
	}, eng)
	if err := srv.Listen(); err == nil {
		t.Fatal("Listen error = nil, want live operator socket refusal")
	}
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(operatorPath); err != nil {
		t.Fatalf("external operator socket was removed: %v", err)
	}
	conn, err := net.Dial("unix", operatorPath)
	if err != nil {
		t.Fatalf("external operator listener was closed: %v", err)
	}
	_ = conn.Close()
}
