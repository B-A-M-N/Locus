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
	"sync"
	"testing"
	"time"

	conc "locus-concurrency"
)

// syncBuffer is a concurrency-safe output buffer: the daemon writes to
// it from the exec goroutine while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// waitForSocket waits until the daemon's control socket accepts a
// connection.
func waitForSocket(t *testing.T, sock string) error {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.Dial("unix", sock)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("the daemon never listened on %s", sock)
}

// acquireOverSocket performs one Acquire over the control socket and
// returns the granted reservation id (empty when the acquire was not
// granted).
func acquireOverSocket(t *testing.T, sock, logical, diag string) string {
	rsv, _ := acquireOverSocketCode(t, sock, logical, diag)
	return rsv
}

// acquireOverSocketCode performs one Acquire and returns the granted
// reservation id (empty when refused) plus the typed refusal code.
//
// The refusal CODE matters: a test that accepts "any refusal" cannot
// distinguish the recovery gate from a transport fault or a policy
// rejection. The recovery gate must refuse with the exact
// RECOVERY_PENDING reason.
func acquireOverSocketCode(t *testing.T, sock, logical, diag string) (string, string) {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial: %v %s", err, diag)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	env := &conc.Envelope{
		V:  conc.ProtocolVersion,
		Op: conc.OpAcquire,
		ID: "acq-" + logical,
		Body: map[string]any{
			"logical_request_id": logical,
			"attempt_id":         "a-1",
			"attempt_kind":       "initial",
			"client_id":          "cli-1",
			"provider_id":        "p1",
			"account_id":         "acct-1",
			"environment":        "prod",
			"model_id":           "m-1",
			"target_id":          "t-1",
			"workload_class":     "foreground",
			"priority":           1,
			"idempotency_key":    "idem-" + logical,
			"worker_id":          "w-1",
			// The policy generation the client believes is installed:
			// the daemon publishes revision 1 at startup.
			"policy_generation": 1,
		},
	}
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
	if !resp.Ok {
		// A refusal is a legitimate outcome (the recovery gate
		// blocks new admissions while a liability is outstanding).
		code := ""
		if resp.Error != nil {
			code = resp.Error.Code
		}
		if diag != "" {
			return "", code
		}
		t.Fatalf("acquire refused: %+v", resp)
	}
	// The recovery gate answers with an OK response carrying
	// decision="rejected" and the typed reason. The reason is the
	// evidence: it distinguishes the recovery gate from a policy
	// rejection or a capacity refusal.
	decision, _ := resp.Body["decision"].(string)
	if decision == "rejected" {
		reason, _ := resp.Body["reason"].(string)
		if diag != "" {
			return "", reason
		}
		t.Fatalf("acquire rejected: %+v", resp)
	}
	rsv, _ := resp.Body["reservation_id"].(string)
	if rsv == "" {
		if diag != "" {
			return "", ""
		}
		t.Fatalf("the acquire must grant a reservation; body=%v",
			resp.Body)
	}
	return rsv, ""
}

// An ISOLATED production-mode restart test: the daemon runs with the
// durable startup mode, a live reservation is outstanding, the daemon
// is SIGKILLed, and the restart must REPLAY the outstanding
// reservation rather than losing it.
//
// This is the end-to-end proof of the SIGKILL-during-active-work row
// in the acceptance matrix, exercised through the real binary.
func TestProductionModeSIGKILLRestartRetainsOutstandingReservation(t *testing.T) {
	bin := buildDaemon(t)
	dir := durableDir(t)
	ledger := filepath.Join(dir, "wal")
	sock := filepath.Join(dir, "concurrency.sock")

	// First start: durable mode.
	first := exec.Command(bin, "--durable", "--state-dir", dir,
		"--ledger-path", ledger, "--socket", sock,
		"--allow-inferred-operators")
	firstOut := &syncBuffer{}
	first.Stdout = firstOut
	first.Stderr = firstOut
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	waitForMarker(t, filepath.Join(dir, ".concurrencyd.initialized"))
	if err := waitForSocket(t, sock); err != nil {
		entries, _ := os.ReadDir(dir)
		names := []string{}
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("%v (daemon output:\n%s) (dir: %v)",
			err, firstOut.String(), names)
	}

	// ACQUIRE A REAL RESERVATION through the socket, so the ledger
	// holds an OUTSTANDING permit rather than merely a genesis
	// record. Without a live reservation the restart proves only that
	// the daemon starts, not that a permit survives.
	rsv := acquireOverSocket(t, sock, "lr-prod-1",
		fmt.Sprintf("(daemon output:\n%s)", firstOut.String()))
	if rsv == "" {
		t.Fatal("the daemon must grant a reservation over the socket")
	}

	// The ledger holds the grant: it was fsync'd before the response.
	stAfterAcquire, err := os.Stat(ledger)
	if err != nil || stAfterAcquire.Size() == 0 {
		t.Fatalf("the ledger must record the grant: %v", err)
	}

	// Now SIGKILL it: no clean shutdown, no snapshot, no ledger close.
	// The outstanding reservation is left behind in the WAL.
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	first.Wait()

	// The ledger survived the SIGKILL (it is fsync'd per commit).
	st, err := os.Stat(ledger)
	if err != nil {
		t.Fatalf("the ledger must survive a SIGKILL: %v", err)
	}
	if st.Size() == 0 {
		t.Fatal("the ledger must not be empty after serving")
	}
	_ = rsv

	// The restart must succeed and REPLAY, not re-initialize. The
	// restarted daemon serves until it is signalled, so it is started
	// in the background and its startup output is read.
	second := exec.Command(bin, "--durable", "--state-dir", dir,
		"--ledger-path", ledger, "--socket", sock,
		"--allow-inferred-operators")
	outBuf := &syncBuffer{}
	second.Stdout = outBuf
	second.Stderr = outBuf
	if err := second.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		second.Process.Kill()
		second.Wait()
	}()

	// Wait for the startup line that proves the ledger was replayed.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(outBuf.String(), "ledger replay") {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	out := outBuf.String()
	if !strings.Contains(out, "ledger replay") {
		t.Fatalf("the restart must replay the existing ledger; output:\n%s", out)
	}
	if strings.Contains(out, "refusing to start") {
		t.Fatalf("the restart must not treat the surviving ledger as "+
			"lost history; output:\n%s", out)
	}

	// The OUTSTANDING RESERVATION survived the restart. The restarted
	// authority reports it as ACTIVE (retained, because the worker did
	// not confirm it), and its recovery gate blocks new admissions
	// until an authorized reconcile settles it.
	waitForSocket(t, sock)
	health := observeHealth(t, sock)
	if !strings.Contains(health, "recovery_pending") {
		t.Fatalf("the restarted authority must report its recovery "+
			"state; health=%q", health)
	}
	if !strings.Contains(health, "\"retained\":1") &&
		!strings.Contains(health, "\"retained\": 1") {
		t.Fatalf("the outstanding reservation must be RETAINED after "+
			"the restart; health=%q", health)
	}
	// The recovery gate blocks a NEW admission while the liability is
	// outstanding: the restart must not admit over the retained
	// permit.
	//
	// The refusal must carry the EXACT RECOVERY_PENDING reason. A
	// test that accepts "any refusal" cannot distinguish the recovery
	// gate from a transport fault, a policy rejection, or a
	// misconfigured request -- and would pass even if the restart had
	// lost the reservation and simply stopped admitting for another
	// reason.
	acq, reason := acquireOverSocketCode(t, sock, "lr-prod-2",
		"refusal expected")
	if acq != "" {
		t.Fatal("the restarted authority must refuse a new admission " +
			"while the outstanding reservation is unresolved")
	}
	if reason != conc.ErrRecoveryPending {
		t.Fatalf("the refusal reason = %q, want %q: the recovery gate must "+
			"refuse with the exact typed reason", reason,
			conc.ErrRecoveryPending)
	}

	// ---- RECOVERY COMPLETION ----
	//
	// The retained liability must be recoverable end to end: a
	// PERSISTENT WORKER PROCESS claims it, the OPERATOR authorizes the
	// transfer, the SAME worker process settles it, and only then does
	// the authority resume admitting within its capacity limits.
	//
	// The worker is a SEPARATE, LONG-LIVED process, not this test:
	// under separate service identities the worker and the operator
	// are different processes, and a recovery transfer that binds the
	// reservation to the operator leaves the worker unable to settle
	// it. A single-process test cannot see that difference at all.
	worker := startPersistentWorker(t, sock)
	defer worker.stop()

	// The WORKER claims the retained reservation.
	claim := worker.request(t, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpClaimRecovery, ID: "claim-1",
		Body: map[string]any{"reservation_ids": []any{rsv}},
	})
	if !claim.Ok {
		t.Fatalf("the worker's recovery claim = %+v, want ok", claim)
	}
	claimID, _ := claim.Body["claim_id"].(string)
	if claimID == "" {
		t.Fatalf("the claim must name a claim id: %+v", claim.Body)
	}

	// The OPERATOR (this test process, a distinct peer) authorizes
	// the transfer.
	rec := requestOverSocket(t, sock, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpReconcile, ID: "rec-1",
		Body: map[string]any{
			"reservation_ids":   []any{rsv},
			"recovery_claim_id": claimID,
		},
	})
	if !rec.Ok {
		t.Fatalf("the reconcile = %+v, want ok", rec)
	}
	transferred, _ := rec.Body["transferred"].(float64)
	if int(transferred) != 1 {
		t.Fatalf("transferred = %v, want 1: the recovering worker must "+
			"receive the ownership", transferred)
	}
	// The ownership went to the WORKER, not to the operator.
	opPID := uint32(os.Getpid())
	workerPID, _ := rec.Body["recovered_worker_pid"].(float64)
	if uint32(workerPID) == opPID {
		t.Fatalf("the ownership went to the operator's process (%d), not "+
			"to the recovering worker", opPID)
	}

	// The WORKER settles the restored reservation. The operator could
	// not: it does not own it.
	rel := worker.request(t, &conc.Envelope{
		V: conc.ProtocolVersion, Op: conc.OpRelease, ID: "rel-2",
		Body: map[string]any{"reservation_id": rsv,
			"epoch": 1, "outcome": conc.OutcomeSucceeded},
	})
	if !rel.Ok {
		t.Fatalf("the worker's release of the restored reservation = "+
			"%+v, want ok: the recovering worker must be able to settle "+
			"the reservation it was given", rel)
	}
	// The capacity is really free again: a NEW admission succeeds.
	third, _ := acquireOverSocketCode(t, sock, "lr-prod-3", "")
	if third == "" {
		t.Fatalf("the authority must resume admitting after the "+
			"outstanding liability is settled; refusal reason=%q",
			third)
	}
}

// persistentWorker is a LONG-LIVED child process that holds a
// connection to the authority's socket.
//
// The recovery transfer binds the reservation to the WORKER's process
// identity. A worker that exits before the operator approves the
// transfer would make the transfer meaningless (the server refuses to
// hand ownership to a dead process), and a worker that is the same
// process as the operator cannot show the two identities at all.
//
// So the worker is a real, separate, persistent process.
type persistentWorker struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
}

func (w *persistentWorker) stop() {
	if w == nil {
		return
	}
	_ = w.stdin.Close()
	_ = w.cmd.Wait()
}

// request performs one operation over the worker's own connection and
// returns the decoded response.
func (w *persistentWorker) request(t *testing.T, env *conc.Envelope) *conc.Response {
	t.Helper()
	fr, err := conc.EncodeFrame(env)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, err := w.stdin.Write(fr); err != nil {
		t.Fatalf("worker write: %v", err)
	}
	var hdr [4]byte
	if _, err := io.ReadFull(w.stdout, hdr[:]); err != nil {
		t.Fatalf("worker read header: %v", err)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(w.stdout, payload); err != nil {
		t.Fatalf("worker read body: %v", err)
	}
	var resp conc.Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		t.Fatalf("worker decode: %v", err)
	}
	return &resp
}

// startPersistentWorker starts the worker child.
//
// In child mode it connects to the socket, prints a ready marker, and
// then serves framed requests from stdin, writing each reply to
// stdout. It stays alive until stdin closes.
func startPersistentWorker(t *testing.T, sock string) *persistentWorker {
	t.Helper()
	if os.Getenv("LOCUS_PERSISTENT_WORKER") == "1" {
		runPersistentWorker(os.Getenv("LOCUS_PERSISTENT_WORKER_SOCK"))
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestPersistentWorkerHelperProcess")
	cmd.Env = append(os.Environ(),
		"LOCUS_PERSISTENT_WORKER=1",
		"LOCUS_PERSISTENT_WORKER_SOCK="+sock)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w := &persistentWorker{cmd: cmd, stdin: stdin, stdout: stdout}
	t.Cleanup(w.stop)
	// Wait for the ready marker so the worker is connected before the
	// test uses it.
	ready := make([]byte, len("WORKER-READY\n"))
	if _, err := io.ReadFull(stdout, ready); err != nil {
		t.Fatalf("the worker never became ready: %v", err)
	}
	return w
}

// TestPersistentWorkerHelperProcess is the worker child's entry point.
func TestPersistentWorkerHelperProcess(t *testing.T) {
	if os.Getenv("LOCUS_PERSISTENT_WORKER") != "1" {
		return
	}
	runPersistentWorker(os.Getenv("LOCUS_PERSISTENT_WORKER_SOCK"))
	os.Exit(0)
}

// runPersistentWorker is the worker's request loop.
//
// It holds ONE connection to the authority for its whole life: that is
// what makes its peer identity the WORKER's, distinct from the
// operator's. Each framed request on stdin is forwarded to the socket
// and the server's reply is written back to stdout.
func runPersistentWorker(sock string) {
	conn, err := net.Dial("unix", sock)
	if err != nil {
		os.Exit(1)
	}
	defer conn.Close()
	os.Stdout.WriteString("WORKER-READY\n")
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, rerr := os.Stdin.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			for len(buf) >= 4 {
				length := binary.BigEndian.Uint32(buf[:4])
				if len(buf) < 4+int(length) {
					break
				}
				frame := buf[:4+int(length)]
				buf = buf[4+int(length):]
				// Forward the frame to the authority and read the
				// reply back.
				if _, werr := conn.Write(frame); werr != nil {
					os.Exit(1)
				}
				var hdr [4]byte
				if _, rerr2 := io.ReadFull(conn, hdr[:]); rerr2 != nil {
					os.Exit(1)
				}
				replyLen := binary.BigEndian.Uint32(hdr[:])
				reply := make([]byte, 4+int(replyLen))
				copy(reply[:4], hdr[:])
				if _, rerr2 := io.ReadFull(conn, reply[4:]); rerr2 != nil {
					os.Exit(1)
				}
				if _, werr := os.Stdout.Write(reply); werr != nil {
					os.Exit(1)
				}
			}
		}
		if rerr != nil {
			return
		}
	}
}

// requestOverSocket performs one operation over the control socket and
// returns the decoded response.
func requestOverSocket(t *testing.T, sock string, env *conc.Envelope) *conc.Response {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial: %v", err)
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

// observeHealth reads the authority's health body over the socket.
func observeHealth(t *testing.T, sock string) string {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	env := &conc.Envelope{V: conc.ProtocolVersion, Op: conc.OpGetHealth,
		ID: "health-1"}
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
	return string(payload)
}
