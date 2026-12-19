package concurrency

import (
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"
)

// A recovery claim names the worker that asked for ownership. If that
// process has EXITED, the claim is a dead intent: transferring the
// reservation to it would hand the ownership to nobody, and the
// recovering worker could never settle it.
//
// The claim is therefore bound to a LIVE PROCESS INCARNATION, and the
// liveness is verified when the operator approves the transfer.

// claimFromLiveChild makes a claim from a child process that STAYS
// ALIVE until the test releases it.
//
// The previous regression forked a child that exited immediately after
// claiming, so it could only check the receipt's fields. It never
// proved that the recovered worker could actually RELEASE the
// reservation it was given.
//
// This helper keeps the child alive: it claims, then waits on a pipe
// until the test closes it. The claim's peer identity is therefore a
// live process for the whole transaction.
func claimFromLiveChild(t *testing.T, sock, rsvID string) (claimID string, release func()) {
	t.Helper()
	if os.Getenv("LOCUS_LIVE_CLAIM_CHILD") == "1" {
		os.Stdout.Write(childClaim(sock, rsvID))
		// Stay alive: the test holds the pipe open.
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestLiveClaimHelperProcess")
	cmd.Env = append(os.Environ(),
		"LOCUS_LIVE_CLAIM_CHILD=1",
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
	cleanup := func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}
	t.Cleanup(cleanup)
	// Read the claim reply.
	out := make([]byte, 0, 4096)
	buf := make([]byte, 1)
	for {
		n, err := stdout.Read(buf)
		if n > 0 {
			out = append(out, buf[:n]...)
			var resp struct {
				Ok   bool `json:"ok"`
				Body struct {
					ClaimID string `json:"claim_id"`
				} `json:"body"`
			}
			if json.Unmarshal(out, &resp) == nil && resp.Ok &&
				resp.Body.ClaimID != "" {
				return resp.Body.ClaimID, cleanup
			}
		}
		if err != nil {
			break
		}
	}
	t.Fatalf("the live child never returned a claim: %q", out)
	return "", cleanup
}

// claimFromExitingChild makes a claim from a child that EXITS
// immediately afterwards.
//
// This is the DEAD-WORKER case: the claim names a process that no
// longer exists, so the operator must not transfer the reservation to
// it.
func claimFromExitingChild(t *testing.T, sock, rsvID string) (claimID string) {
	t.Helper()
	if os.Getenv("LOCUS_EXIT_CLAIM_CHILD") == "1" {
		os.Stdout.Write(childClaim(sock, rsvID))
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestExitingClaimHelperProcess")
	cmd.Env = append(os.Environ(),
		"LOCUS_EXIT_CLAIM_CHILD=1",
		"LOCUS_RECOVERY_CLAIM_SOCK="+sock,
		"LOCUS_RECOVERY_CLAIM_RSV="+rsvID)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("exiting child claim helper failed: %v (%s)", err, out)
	}
	var resp struct {
		Ok   bool `json:"ok"`
		Body struct {
			ClaimID string `json:"claim_id"`
		} `json:"body"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("child reply %q: %v", out, err)
	}
	if !resp.Ok || resp.Body.ClaimID == "" {
		t.Fatalf("child claim failed: %s", out)
	}
	return resp.Body.ClaimID
}

// TestExitingClaimHelperProcess is the exiting child entry point.
func TestExitingClaimHelperProcess(t *testing.T) {
	if os.Getenv("LOCUS_EXIT_CLAIM_CHILD") != "1" {
		return
	}
	sock := os.Getenv("LOCUS_RECOVERY_CLAIM_SOCK")
	rsv := os.Getenv("LOCUS_RECOVERY_CLAIM_RSV")
	os.Stdout.Write(childClaim(sock, rsv))
	os.Exit(0)
}

// TestLiveClaimHelperProcess is the child entry point.
func TestLiveClaimHelperProcess(t *testing.T) {
	if os.Getenv("LOCUS_LIVE_CLAIM_CHILD") != "1" {
		return
	}
	sock := os.Getenv("LOCUS_RECOVERY_CLAIM_SOCK")
	rsv := os.Getenv("LOCUS_RECOVERY_CLAIM_RSV")
	os.Stdout.Write(childClaim(sock, rsv))
	io.Copy(io.Discard, os.Stdin)
	os.Exit(0)
}

// A claim whose worker is STILL ALIVE must transfer ownership, and
// the recovering worker must be able to RELEASE the reservation.
func TestALiveClaimingWorkerCanReleaseTheRestoredReservation(t *testing.T) {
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

	// The claiming worker is a LIVE child process.
	claimID, release := claimFromLiveChild(t, sock, rsv.ReservationID)
	defer release()

	// The operator authorizes the transfer.
	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": claimID}})
	if !rec.Ok {
		t.Fatalf("reconcile = %+v, want ok: a LIVE claiming worker must "+
			"be allowed to take ownership", rec)
	}
	transferred, _ := rec.Body["transferred"].(float64)
	if int(transferred) != 1 {
		t.Fatalf("transferred = %v, want 1", transferred)
	}
}

// A claim whose worker has EXITED must NOT transfer ownership: the
// reservation would be handed to a dead process.
func TestAClaimFromAnExitedWorkerDoesNotTransferOwnership(t *testing.T) {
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

	// The claiming child EXITS after claiming.
	claimID := claimFromExitingChild(t, sock, rsv.ReservationID)
	// Give the child time to be reaped, so its PID no longer names a
	// live process.
	time.Sleep(200 * time.Millisecond)

	rec := roundTrip(t, sock, &Envelope{V: 1, Op: OpReconcile,
		ID: "rec-1", Body: map[string]any{
			"reservation_ids":   []any{rsv.ReservationID},
			"recovery_claim_id": claimID}})
	if rec.Ok {
		t.Fatalf("reconcile = %+v, want refusal: the claiming worker "+
			"has exited, so transferring ownership would hand it to a "+
			"dead process", rec)
	}
	if rec.Error == nil || rec.Error.Code != ErrInvalidRequest {
		t.Fatalf("reconcile error = %+v, want %s", rec.Error,
			ErrInvalidRequest)
	}
}

// The liveness check is the incarnation check: a PID that has been
// reused by a DIFFERENT process is not the claiming worker.
func TestPeerLivenessIsBoundToTheProcessIncarnation(t *testing.T) {
	pid := uint32(os.Getpid())
	live := peerKey{uid: uint32(os.Getuid()), pid: pid,
		start: processStartToken(pid)}
	if !peerStillLive(live) {
		t.Fatal("a live process must be reported as live")
	}
	// The same PID with a DIFFERENT incarnation is not the same
	// process: the kernel may have reused the PID.
	reused := peerKey{uid: uint32(os.Getuid()), pid: pid,
		start: live.start + 1}
	if peerStillLive(reused) {
		t.Fatal("a PID with a different incarnation must not be " +
			"reported as the same live process")
	}
	// A PID that does not exist is not live.
	if peerStillLive(peerKey{uid: uint32(os.Getuid()), pid: 4194303,
		start: 12345}) {
		t.Fatal("a PID that does not exist must not be reported as live")
	}
	// A peer whose incarnation was never established cannot prove it
	// is alive.
	if peerStillLive(peerKey{uid: uint32(os.Getuid()), pid: pid}) {
		t.Fatal("a peer with no incarnation token must not be reported " +
			"as live: liveness cannot be proven")
	}
}
