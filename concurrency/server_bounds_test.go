package concurrency

// Slice: server bounds — connection cap, worker/operator roles via
// SO_PEERCRED, per-connection reservation ownership, and socket-file
// lifecycle. This file is the only test file owned by this slice.

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// heldConn is a persistent client connection for multi-request scenarios
// (roundTrip dials a fresh connection per call and cannot express
// cross-connection ownership).
type heldConn struct {
	t *testing.T
	c net.Conn
}

func holdDial(t *testing.T, sock string) *heldConn {
	t.Helper()
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	return &heldConn{t: t, c: c}
}

func (h *heldConn) req(env *Envelope) *Response {
	h.t.Helper()
	fr, err := EncodeFrame(env)
	if err != nil {
		h.t.Fatal(err)
	}
	_ = h.c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := h.c.Write(fr); err != nil {
		h.t.Fatal(err)
	}
	var hdr [4]byte
	if _, err := io.ReadFull(h.c, hdr[:]); err != nil {
		h.t.Fatal(err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(h.c, payload); err != nil {
		h.t.Fatal(err)
	}
	var resp Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		h.t.Fatal(err)
	}
	return &resp
}

func (h *heldConn) close() { _ = h.c.Close() }

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func acquireID(provider, lr, attempt, idem string) RequestIdentity {
	id := baseID(provider)
	id.LogicalRequestID = lr
	id.AttemptID = attempt
	id.IdempotencyKey = idem
	return id
}

func TestServerBoundsBusyFailsPromptTyped(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "bounds.sock")
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	srv := NewServer(ServerConfig{SocketPath: sock, MaxConns: 4, AllowInferredOperators: true}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	before := runtime.NumGoroutine()

	// Hold the full bound with idle connections (no bytes sent).
	var idle []*heldConn
	for i := 0; i < 4; i++ {
		idle = append(idle, holdDial(t, sock))
	}
	waitFor(t, "bound saturation", func() bool { return srv.ActiveConns() == 4 })
	defer func() {
		for _, h := range idle {
			h.close()
		}
	}()

	// Excess must fail promptly with a typed code — no hang, no handler.
	start := time.Now()
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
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
	_ = c.Close()
	if elapsed := time.Since(start); elapsed > 9*time.Second {
		t.Fatalf("excess conn not prompt: %v", elapsed)
	}
	var busy Response
	if err := json.Unmarshal(payload, &busy); err != nil {
		t.Fatal(err)
	}
	if busy.Ok || busy.Error == nil || busy.Error.Code != ErrServerBusy {
		t.Fatalf("excess conn = %+v, want Ok=false code=%s", &busy, ErrServerBusy)
	}

	// Hammer with excess connections: counts and goroutines stay stable.
	for i := 0; i < 200; i++ {
		cc, err := net.Dial("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		_ = cc.SetDeadline(time.Now().Add(10 * time.Second))
		var hh [4]byte
		if _, err := io.ReadFull(cc, hh[:]); err != nil {
			_ = cc.Close()
			t.Fatalf("iter %d: %v", i, err)
		}
		nn := binary.BigEndian.Uint32(hh[:])
		if _, err := io.ReadFull(cc, make([]byte, nn)); err != nil {
			_ = cc.Close()
			t.Fatalf("iter %d: %v", i, err)
		}
		_ = cc.Close()
	}
	if got := srv.ActiveConns(); got != 4 {
		t.Fatalf("ActiveConns = %d, want 4", got)
	}
	// Give transient reject-path work a beat, then require no growth.
	time.Sleep(200 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+8 {
		t.Fatalf("goroutines grew %d -> %d under %d excess conns", before, after, 200)
	}
}

func TestServerListenRequiresExplicitOperatorPolicy(t *testing.T) {
	// No silent operator grant: a bare config must refuse to bind.
	bare := NewServer(ServerConfig{
		SocketPath: filepath.Join(t.TempDir(), "bare.sock"),
	}, NewEngine(Config{GatewayCapacity: 1}, nil))
	if err := bare.Listen(); err == nil {
		_ = bare.Close()
		t.Fatal("Listen with no operator policy succeeded")
	} else if !strings.Contains(err.Error(), "operator authorization policy") {
		t.Fatalf("bare Listen error = %v, want explicit-policy refusal", err)
	}

	// Explicit acknowledgment binds (single-identity layout).
	ack := NewServer(ServerConfig{
		SocketPath:             filepath.Join(t.TempDir(), "ack.sock"),
		AllowInferredOperators: true,
	}, NewEngine(Config{GatewayCapacity: 1}, nil))
	if err := ack.Listen(); err != nil {
		t.Fatal(err)
	}
	_ = ack.Close()

	// Explicit operator identities bind.
	exp := NewServer(ServerConfig{
		SocketPath:   filepath.Join(t.TempDir(), "exp.sock"),
		OperatorUIDs: []uint32{uint32(os.Geteuid())},
	}, NewEngine(Config{GatewayCapacity: 1}, nil))
	if err := exp.Listen(); err != nil {
		t.Fatal(err)
	}
	_ = exp.Close()
}

func TestServerBoundsOperatorRole(t *testing.T) {
	// Explicit non-operator peer: control ops fail closed typed, worker
	// and read-only ops still work.
	sock := filepath.Join(t.TempDir(), "roles.sock")
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1, DefaultProviderCap: 4}, nil)
	nonOp := uint32(os.Geteuid()) ^ 1 // guaranteed != euid
	srv := NewServer(ServerConfig{SocketPath: sock, OperatorUIDs: []uint32{nonOp}}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	w := holdDial(t, sock)
	defer w.close()
	if r := w.req(&Envelope{V: 1, Op: OpAcquire, ID: "w1",
		Body: body(t, acquireID("p1", "lr-w", "a-w", "idem-w"), map[string]any{"lease_ttl_ms": 60000})}); !r.Ok {
		t.Fatalf("worker acquire = %+v", r)
	}
	if r := w.req(&Envelope{V: 1, Op: OpGetHealth, ID: "w2"}); !r.Ok {
		t.Fatalf("worker health = %+v", r)
	}
	if r := w.req(&Envelope{V: 1, Op: OpSetDrain, ID: "w3",
		Body: map[string]any{"draining": true}}); r.Ok || r.Error == nil || r.Error.Code != ErrPeerDenied {
		t.Fatalf("worker SetDrain = %+v, want code=%s", r, ErrPeerDenied)
	}
	if r := w.req(&Envelope{V: 1, Op: OpUpdateGen, ID: "w4",
		Body: map[string]any{"generation": 9}}); r.Ok || r.Error == nil || r.Error.Code != ErrPeerDenied {
		t.Fatalf("worker UpdateGen = %+v, want code=%s", r, ErrPeerDenied)
	}

	// Explicit single-identity acknowledgment: same-uid peer keeps
	// control access. Without AllowInferredOperators this bind would
	// refuse; the policy must be stated, never inferred.
	sock2 := filepath.Join(t.TempDir(), "roles2.sock")
	srv2 := NewServer(ServerConfig{SocketPath: sock2, AllowInferredOperators: true}, NewEngine(Config{GatewayCapacity: 1}, nil))
	if err := srv2.Listen(); err != nil {
		t.Fatal(err)
	}
	defer srv2.Close()
	if r := roundTrip(t, sock2, &Envelope{V: 1, Op: OpSetDrain, ID: "d1",
		Body: map[string]any{"draining": true, "message": "compat"}}); !r.Ok {
		t.Fatalf("default-config SetDrain = %+v", r)
	}
	if r := roundTrip(t, sock2, &Envelope{V: 1, Op: OpUpdateGen, ID: "g1",
		Body: map[string]any{"generation": 3}}); !r.Ok {
		t.Fatalf("default-config UpdateGen = %+v", r)
	}
}

func TestServerBoundsConnOwnership(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "own.sock")
	eng := NewEngine(Config{GatewayCapacity: 1, ForegroundReserve: 0, DefaultProviderCap: 1}, nil)
	srv := NewServer(ServerConfig{SocketPath: sock, AllowInferredOperators: true}, eng)
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	owner := holdDial(t, sock)
	defer owner.close()
	other := holdDial(t, sock)
	defer other.close()

	acq := owner.req(&Envelope{V: 1, Op: OpAcquire, ID: "a1",
		Body: body(t, acquireID("p1", "lr-own", "a-own", "idem-own"), map[string]any{"lease_ttl_ms": 60000})})
	if !acq.Ok {
		t.Fatalf("acquire = %+v", acq)
	}
	rsv, _ := acq.Body["reservation_id"].(string)
	epoch := int64(acq.Body["epoch"].(float64))
	if rsv == "" {
		t.Fatalf("no reservation: %+v", acq.Body)
	}

	// Worker semantics: both connections share one (uid,pid), i.e. one
	// worker — a second connection may act on the worker's grant
	// (reconnect case). Cross-*worker* denial is covered at dispatch
	// level in worker_test.go, where peers are synthetic.
	if r := other.req(&Envelope{V: 1, Op: OpRenewLease, ID: "x2",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "additional_ttl_ms": 60000}}); !r.Ok {
		t.Fatalf("same-worker renew over second conn = %+v, want ok", r)
	}
	if r := other.req(&Envelope{V: 1, Op: OpObserve, ID: "x3",
		Body: map[string]any{"reservation_id": rsv}}); !r.Ok {
		t.Fatalf("same-worker observe over second conn = %+v, want ok", r)
	}
	if r := other.req(&Envelope{V: 1, Op: OpResolve, ID: "x4",
		Body: map[string]any{"logical_request_id": "lr-own"}}); !r.Ok {
		t.Fatalf("same-worker resolve over second conn = %+v, want ok", r)
	}

	// Owner acts normally, including resolve of its own logical ID.
	if r := owner.req(&Envelope{V: 1, Op: OpResolve, ID: "o0",
		Body: map[string]any{"logical_request_id": "lr-own"}}); !r.Ok {
		t.Fatalf("owner resolve = %+v", r)
	}
	if r := owner.req(&Envelope{V: 1, Op: OpRenewLease, ID: "o1",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "additional_ttl_ms": 60000}}); !r.Ok {
		t.Fatalf("owner renew = %+v", r)
	}
	if r := owner.req(&Envelope{V: 1, Op: OpRelease, ID: "o2",
		Body: map[string]any{"reservation_id": rsv, "epoch": epoch, "outcome": OutcomeSucceeded}}); !r.Ok {
		t.Fatalf("owner release = %+v", r)
	}

	// Queued entry: cancel is bound to the owning worker. Both conns
	// share one worker here, so the second conn may cancel (reconnect
	// case); cross-*worker* cancel denial is covered in worker_test.go.
	qOwner := holdDial(t, sock)
	defer qOwner.close()
	qOther := holdDial(t, sock)
	defer qOther.close()
	// Fill the single gateway slot so the next acquire queues.
	fill := holdDial(t, sock)
	defer fill.close()
	fa := fill.req(&Envelope{V: 1, Op: OpAcquire, ID: "f1",
		Body: body(t, acquireID("p1", "lr-fill", "a-fill", "idem-fill"), map[string]any{"lease_ttl_ms": 60000})})
	if !fa.Ok || fa.Body["reservation_id"] == nil {
		t.Fatalf("fill acquire = %+v", fa)
	}
	qa := qOwner.req(&Envelope{V: 1, Op: OpAcquire, ID: "q1",
		Body: body(t, acquireID("p1", "lr-q", "a-q", "idem-q"), map[string]any{"lease_ttl_ms": 60000})})
	if !qa.Ok {
		t.Fatalf("queue acquire = %+v", qa)
	}
	tok, _ := qa.Body["queue_token"].(string)
	if tok == "" {
		t.Fatalf("no queue token (decision=%v): %+v", qa.Body["decision"], qa.Body)
	}
	if r := qOther.req(&Envelope{V: 1, Op: OpCancelPending, ID: "qx",
		Body: map[string]any{"queue_token": tok}}); !r.Ok {
		t.Fatalf("same-worker cancel over second conn = %+v, want ok", r)
	}
	if r := qOwner.req(&Envelope{V: 1, Op: OpCancelPending, ID: "qz",
		Body: map[string]any{"queue_token": tok}}); r.Ok {
		t.Fatalf("double cancel = %+v, want already-settled failure", r)
	}
}

func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "sb")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestServerBoundsSocketLifecycle(t *testing.T) {
	newEng := func() *Engine { return NewEngine(Config{GatewayCapacity: 1}, nil) }

	t.Run("symlink path refused", func(t *testing.T) {
		dir := shortDir(t)
		target := filepath.Join(dir, "real.sock")
		link := filepath.Join(dir, "link.sock")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(ServerConfig{SocketPath: link, AllowInferredOperators: true}, newEng())
		if err := srv.Listen(); err == nil {
			_ = srv.Close()
			t.Fatal("Listen on symlink path succeeded")
		}
		if _, err := os.Lstat(link); err != nil {
			t.Fatalf("symlink itself must be left alone: %v", err)
		}
	})

	t.Run("non-socket file never unlinked", func(t *testing.T) {
		dir := shortDir(t)
		path := filepath.Join(dir, "plain.sock")
		sentinel := []byte("do-not-delete")
		if err := os.WriteFile(path, sentinel, 0o600); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(ServerConfig{SocketPath: path, AllowInferredOperators: true}, newEng())
		if err := srv.Listen(); err == nil {
			_ = srv.Close()
			t.Fatal("Listen over regular file succeeded")
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != string(sentinel) {
			t.Fatalf("regular file altered: %q %v", got, err)
		}
	})

	t.Run("symlink parent refused", func(t *testing.T) {
		dir := shortDir(t)
		real := filepath.Join(dir, "realdir")
		if err := os.Mkdir(real, 0o700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, "linkdir")
		if err := os.Symlink(real, link); err != nil {
			t.Fatal(err)
		}
		srv := NewServer(ServerConfig{SocketPath: filepath.Join(link, "x.sock"), AllowInferredOperators: true}, newEng())
		if err := srv.Listen(); err == nil {
			_ = srv.Close()
			t.Fatal("Listen under symlinked parent succeeded")
		}
	})

	t.Run("stale socket reclaimed", func(t *testing.T) {
		dir := shortDir(t)
		path := filepath.Join(dir, "stale.sock")
		ln, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		_ = ln.Close() // unclean stop: file remains, nobody answers
		srv := NewServer(ServerConfig{SocketPath: path, AllowInferredOperators: true}, newEng())
		if err := srv.Listen(); err != nil {
			t.Fatalf("Listen on stale socket: %v", err)
		}
		defer srv.Close()
		if r := roundTrip(t, path, &Envelope{V: 1, Op: OpGetHealth, ID: "h"}); !r.Ok {
			t.Fatalf("health on reclaimed socket = %+v", r)
		}
	})

	t.Run("close never unlinks replacement", func(t *testing.T) {
		dir := shortDir(t)
		path := filepath.Join(dir, "swap.sock")
		srv := NewServer(ServerConfig{SocketPath: path, AllowInferredOperators: true}, newEng())
		if err := srv.Listen(); err != nil {
			t.Fatal(err)
		}
		// Swap in another process's socket behind the server's back.
		backup := filepath.Join(dir, "orig.sock")
		if err := os.Rename(path, backup); err != nil {
			t.Fatal(err)
		}
		repl, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		defer repl.Close()
		defer os.Remove(backup)
		if err := srv.Close(); err == nil {
			t.Fatal("Close over replaced socket returned nil, want refusal")
		}
		if _, err := os.Lstat(path); err != nil {
			t.Fatalf("replacement socket was unlinked: %v", err)
		}
	})

	t.Run("close on missing path is success", func(t *testing.T) {
		srv := NewServer(ServerConfig{SocketPath: filepath.Join(shortDir(t), "never.sock"), AllowInferredOperators: true}, newEng())
		if err := srv.Close(); err != nil {
			t.Fatalf("Close without Listen: %v", err)
		}
	})
}
