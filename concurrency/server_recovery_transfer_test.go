package concurrency

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"
)

// The recovery ownership transfer must reach the RECOVERING WORKER,
// not the operator.
//
// Under separate service identities the operator and the gateway worker
// are DIFFERENT processes. A single Reconcile call binds the
// reservation to the connection that made it -- the operator's -- so
// the gateway worker can never perform its owner-checked Release or
// RenewLease, and the reservation is stuck.
//
// The transfer is therefore TWO PHASE:
//
//  1. The WORKER calls ClaimRecovery, proving its identity by its own
//     connection.
//  2. The OPERATOR calls Reconcile naming the worker's claim; the
//     server binds the reservation to the CLAIMED worker.
//
// The peer identity is (uid, pid). These tests use a FORKED CHILD
// process for the worker, so the worker really is a distinct peer --
// not the same process wearing a different label.

// claimFromChild performs the worker half of the transfer from a
// CHILD PROCESS, so the claim is made by a genuinely distinct peer.
//
// The child is this same test binary re-executed with
// LOCUS_RECOVERY_CLAIM_CHILD set: it connects, sends the claim, and
// prints the reply. Using the test binary avoids depending on an
// external interpreter.
//
// The child STAYS ALIVE until the test releases it. A claim names a
// live worker: the server refuses to transfer ownership to a claim
// whose process has exited, because that would hand the reservation
// to a dead process. An exiting child could only ever prove the
// receipt's fields, never that the recovering worker can actually
// settle the reservation it was given.
//
// The returned release function stops the child.
func claimFromChild(t *testing.T, sock, rsvID string) (claimID string, uid uint32, pid uint32) {
	claimID, uid, pid, _ = claimFromChildAlive(t, sock, rsvID)
	return claimID, uid, pid
}

// claimFromChildAlive is claimFromChild with the child kept alive; it
// returns the release function.
func claimFromChildAlive(t *testing.T, sock, rsvID string) (claimID string, uid uint32, pid uint32, release func()) {
	t.Helper()
	if os.Getenv("LOCUS_RECOVERY_CLAIM_CHILD") == "1" {
		// Child mode: perform the claim and print the reply, then
		// stay alive until the parent closes stdin.
		resp := childClaim(sock, rsvID)
		os.Stdout.Write(resp)
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestRecoveryTransferHelperProcess")
	cmd.Env = append(os.Environ(),
		"LOCUS_RECOVERY_CLAIM_CHILD=1",
		"LOCUS_RECOVERY_CLAIM_SOCK="+sock,
		"LOCUS_RECOVERY_CLAIM_RSV="+rsvID)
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
	release = func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}
	t.Cleanup(release)
	out := make([]byte, 0, 4096)
	buf := make([]byte, 1)
	for {
		n, rerr := stdout.Read(buf)
		if n > 0 {
			out = append(out, buf[:n]...)
			var probe struct {
				Ok   bool `json:"ok"`
				Body struct {
					ClaimID string `json:"claim_id"`
				} `json:"body"`
			}
			if json.Unmarshal(out, &probe) == nil && probe.Ok &&
				probe.Body.ClaimID != "" {
				break
			}
		}
		if rerr != nil {
			t.Fatalf("child claim helper failed: %v (%s)", rerr, out)
		}
	}
	var resp struct {
		Ok   bool `json:"ok"`
		Body struct {
			ClaimID   string `json:"claim_id"`
			WorkerUID uint32 `json:"worker_uid"`
			WorkerPID uint32 `json:"worker_pid"`
		} `json:"body"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("child reply %q: %v", out, err)
	}
	if !resp.Ok || resp.Body.ClaimID == "" {
		t.Fatalf("child claim failed: %s", out)
	}
	return resp.Body.ClaimID, resp.Body.WorkerUID, resp.Body.WorkerPID, release
}

// childClaim speaks the wire protocol once and returns the raw reply.
func childClaim(sock, rsvID string) []byte {
	conn, err := net.Dial("unix", sock)
	if err != nil {
		return []byte(`{"ok":false}`)
	}
	defer conn.Close()
	env := &Envelope{V: ProtocolVersion, Op: OpClaimRecovery,
		ID:   "claim-child",
		Body: map[string]any{"reservation_ids": []any{rsvID}}}
	fr, err := EncodeFrame(env)
	if err != nil {
		return []byte(`{"ok":false}`)
	}
	if _, err := conn.Write(fr); err != nil {
		return []byte(`{"ok":false}`)
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return []byte(`{"ok":false}`)
	}
	n := binary.BigEndian.Uint32(hdr[:])
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return []byte(`{"ok":false}`)
	}
	return payload
}

// TestRecoveryTransferHelperProcess is the child-process entry point:
// it performs one recovery claim when LOCUS_RECOVERY_CLAIM_CHILD is
// set, and otherwise does nothing.
func TestRecoveryTransferHelperProcess(t *testing.T) {
	if os.Getenv("LOCUS_RECOVERY_CLAIM_CHILD") != "1" {
		return
	}
	sock := os.Getenv("LOCUS_RECOVERY_CLAIM_SOCK")
	rsv := os.Getenv("LOCUS_RECOVERY_CLAIM_RSV")
	os.Stdout.Write(childClaim(sock, rsv))
	// Stay alive: the claim names a live worker.
	io.Copy(io.Discard, os.Stdin)
	os.Exit(0)
}

func TestRecoveryTransferBindsTheClaimingWorkerNotTheOperator(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})

	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()

	// The WORKER (a distinct process) claims the reservation.
	claimID, workerUID, workerPID := claimFromChild(t, sock, rsv.ReservationID)
	if workerUID != operatorUID {
		t.Fatalf("the worker uid = %d, want the same account as the "+
			"operator in this test (%d)", workerUID, operatorUID)
	}
	if workerPID == uint32(os.Getpid()) {
		t.Fatal("the claiming worker must be a DISTINCT peer from the " +
			"operator")
	}

	// The OPERATOR authorizes the transfer.
	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": claimID}})
	if !rec.Ok {
		t.Fatalf("reconcile = %+v, want ok", rec)
	}

	// The reservation is bound to the CLAIMED worker, not to the
	// operator's connection.
	uid, _ := rec.Body["recovered_worker_uid"].(float64)
	if uint32(uid) != workerUID {
		t.Fatalf("recovered worker uid = %v, want %d", uid, workerUID)
	}
	pid, _ := rec.Body["recovered_worker_pid"].(float64)
	if uint32(pid) != workerPID {
		t.Fatalf("recovered worker pid = %v, want %d (the claiming worker)",
			pid, workerPID)
	}
	transferred, _ := rec.Body["transferred"].(float64)
	if int(transferred) != 1 {
		t.Fatalf("transferred = %v, want 1", transferred)
	}
}

func TestRecoveryTransferRefusesAnUnrelatedReservation(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	// A DIFFERENT reservation: the second acquire must name another
	// attempt, or the engine returns the SAME reservation.
	otherID := baseID("p1")
	otherID.LogicalRequestID = "lr-2"
	otherID.AttemptID = "a-2"
	otherID.IdempotencyKey = "idem-2"
	other := eng.Acquire(otherID, time.Minute)
	if other.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", other)
	}
	if other.ReservationID == rsv.ReservationID {
		t.Fatal("the two reservations must be distinct")
	}
	// Raise the recovery gate so the refusal can be shown NOT to
	// lower it.
	eng.mu.Lock()
	eng.recoveryPending = true
	eng.mu.Unlock()
	claimID, _, _ := claimFromChild(t, sock, rsv.ReservationID)

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids":   []any{other.ReservationID},
			"recovery_claim_id": claimID}})
	// The transaction is REFUSED outright: an operator must not be
	// able to name a reservation the worker never claimed. The
	// refusal happens BEFORE the engine reconciles, so the
	// unclaimed reservation is never even part of the engine-level
	// reconciliation -- it cannot be confirmed (and so cannot lower
	// the recovery gate) on the strength of another worker's claim.
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want refusal: an operator must not "+
			"be able to hand an arbitrary reservation to a worker", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrInvalidRequest {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error,
			ErrInvalidRequest)
	}
	// The engine's recovery gate is untouched: the unclaimed
	// reservation is still an outstanding liability.
	if !eng.recoveryPending {
		t.Fatal("the recovery gate must stay raised: a refused " +
			"reconcile must not lower it")
	}
}

func TestRecoveryClaimIsConsumedExactlyOnce(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	claimID, _, _ := claimFromChild(t, sock, rsv.ReservationID)

	first := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": claimID}})
	if !first.Ok {
		t.Fatalf("first reconcile = %+v, want ok", first)
	}
	// The claim is CONSUMED: replaying it is refused, so a captured
	// claim id cannot be reused to transfer ownership twice.
	second := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-2", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": claimID}})
	if second.Ok {
		t.Fatal("a consumed recovery claim must be refused")
	}
	if second.Error == nil || second.Error.Code != ErrInvalidRequest {
		t.Fatalf("consumed claim = %+v, want %s", second.Error,
			ErrInvalidRequest)
	}
}

func TestClaimRecoveryRequiresAWorkerIdentity(t *testing.T) {
	eng := NewEngine(Config{GatewayCapacity: 4, ForegroundReserve: 1,
		DefaultProviderCap: 4}, nil)
	operatorUID := uint32(os.Geteuid())
	_, sock := startDispatchServer(t, eng, ServerConfig{
		OperatorUIDs: []uint32{operatorUID},
		AllowedUIDs:  []uint32{operatorUID},
	})
	rsv := eng.Acquire(baseID("p1"), time.Minute)
	if rsv.Decision != DecisionAdmitted {
		t.Fatalf("acquire = %+v", rsv)
	}
	// A claim naming no reservation is refused.
	empty := roundTrip(t, sock, &Envelope{V: 1, Op: OpClaimRecovery,
		ID: "claim-empty", Body: map[string]any{
			"reservation_ids": []any{}}})
	if empty.Ok {
		t.Fatal("a claim naming no reservation must be refused")
	}
	// A reconcile naming an UNKNOWN claim is refused.
	unknown := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-unknown", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": "not-a-claim"}})
	if unknown.Ok {
		t.Fatal("an unknown recovery claim must be refused")
	}
}
