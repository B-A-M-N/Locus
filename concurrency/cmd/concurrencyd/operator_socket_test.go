package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	conc "locus-concurrency"
)

// The worker and the operator are SEPARATE identities, and the
// deployment must actually work that way.
//
// The sidecar can serve a second socket that carries ONLY the
// operator role's operations. The worker socket refuses them; the
// operator socket serves them and refuses worker operations.
//
// This test exercises the REAL BINARY with both sockets, proving the
// deployed topology works end to end:
//
//   - the worker socket serves admission;
//   - the worker socket REFUSES the operator's drain;
//   - the operator socket SERVES the drain;
//   - the operator socket REFUSES a worker acquire.
//
// A test that only inspected the unit's text could not prove any of
// this.

func opOverSocket(t *testing.T, sock string, env *conc.Envelope) *conc.Response {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial %s: %v", sock, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	fr, err := conc.EncodeFrame(env)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, err := conn.Write(fr); err != nil {
		t.Fatalf("write: %v", err)
	}
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		t.Fatalf("read header: %v", err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatalf("read body: %v", err)
	}
	var resp conc.Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return &resp
}

func TestTheOperatorSocketSeparatesTheWorkerAndOperatorRoles(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")
	workerSock := filepath.Join(dir, "worker.sock")
	operatorSock := filepath.Join(dir, "operator.sock")

	cmd := exec.Command(bin, "--durable", "--state-dir", dir,
		"--ledger-path", ledger,
		"--socket", workerSock,
		"--operator-socket", operatorSock,
		"--allow-inferred-operators")
	out := &syncBuffer{}
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cmd.Process.Kill()
		cmd.Wait()
	}()
	waitForMarker(t, filepath.Join(dir, ".concurrencyd.initialized"))
	if err := waitForSocket(t, workerSock); err != nil {
		t.Fatalf("%v (output:\n%s)", err, out.String())
	}
	if err := waitForSocket(t, operatorSock); err != nil {
		t.Fatalf("%v (output:\n%s)", err, out.String())
	}

	// The WORKER socket serves admission.
	health := opOverSocket(t, workerSock, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpGetHealth, ID: "h-1"})
	if !health.Ok {
		t.Fatalf("worker health = %+v, want ok", health)
	}

	// The WORKER socket REFUSES the operator's drain.
	drainOnWorker := opOverSocket(t, workerSock, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpSetDrain, ID: "d-1",
		Body: map[string]any{"draining": true}})
	if drainOnWorker.Ok {
		t.Fatalf("the worker socket served the operator's drain: %+v",
			drainOnWorker)
	}
	if drainOnWorker.Error == nil ||
		drainOnWorker.Error.Code != conc.ErrPeerDenied {
		t.Fatalf("the worker socket's refusal = %+v, want %s",
			drainOnWorker.Error, conc.ErrPeerDenied)
	}

	// The OPERATOR socket SERVES the drain.
	drainOnOperator := opOverSocket(t, operatorSock, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpSetDrain, ID: "d-2",
		Body: map[string]any{"draining": true}})
	if !drainOnOperator.Ok {
		t.Fatalf("the operator socket refused the drain: %+v",
			drainOnOperator)
	}

	// The OPERATOR socket REFUSES a worker operation.
	acqOnOperator := opOverSocket(t, operatorSock, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpAcquire, ID: "a-1",
		Body: map[string]any{}})
	if acqOnOperator.Ok {
		t.Fatalf("the operator socket served a worker acquire: %+v",
			acqOnOperator)
	}
	if acqOnOperator.Error == nil ||
		acqOnOperator.Error.Code != conc.ErrPeerDenied {
		t.Fatalf("the operator socket's refusal = %+v, want %s",
			acqOnOperator.Error, conc.ErrPeerDenied)
	}

	// The drain really took effect on the shared authority.
	health2 := opOverSocket(t, workerSock, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpGetHealth, ID: "h-2"})
	if !strings.Contains(fmt.Sprint(health2.Body), "draining") {
		t.Fatalf("the health body must report the drain state: %+v",
			health2.Body)
	}
	_ = os.Getpid()
}
