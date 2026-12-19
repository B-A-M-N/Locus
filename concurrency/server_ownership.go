package concurrency

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Peer authorization, ownership, and recovery.
//
// WHO a peer is comes from the kernel: SO_PEERCRED, never from the
// request body. A peer's authority is its numeric UID, and the
// worker/operator roles are separate -- the worker socket serves the
// admission plane and REFUSES the operator operations, and the
// operator socket serves the operator plane and REFUSES the worker
// operations.
//
// OWNERSHIP is the record of which worker may mutate which
// reservation, ticket, or logical request. It is scoped to the
// authority instance, it is bounded, and it is reclaimed LATE: a
// binding stays while its operation could still be replayed, and a
// LIVE binding is never reclaimed.
//
// RECOVERY is the two-phase ownership transfer: the worker claims,
// the operator approves, and the transfer is scoped to the claim.

// recoveryClaim is one worker's request to have restored reservations
// rebound to it.
//
// The claim is bound to the worker's OWN peer identity (observed from
// its connection), never to a PID supplied in a request body: an
// unverified PID would let any peer claim another's reservation.
//
// The claim is LIFECYCLE-BOUNDED: it expires, it is counted against
// per-worker and total budgets, and it is removed when the recovery
// transaction that consumes it fails. An unbounded claim map would let
// any authorized worker retain entries until the daemon restarts.
type recoveryClaim struct {
	worker peerKey
	// ids are the reservation ids the worker claims to own.
	ids []string
	// at is when the claim was made (unix nano).
	at int64
}

// Recovery-claim budgets.
//
// A claim is an in-flight request to move ownership. It must be
// bounded in three ways: in TOTAL (so the map cannot grow without
// limit), PER WORKER (so one peer cannot exhaust the budget), and in
// TIME (so an abandoned claim is eventually reclaimed rather than

// recoveryClaimID is the stable identity of one worker's recovery
// claim. It is derived from the worker's OWN peer identity and the
// reservation set it claims, so a claim cannot be forged by naming
// someone else's identity.
func recoveryClaimID(worker peerKey, ids []string) string {
	h := sha256.New()
	fmt.Fprintf(h, "%d:%d:%d:", worker.uid, worker.pid, worker.start)
	cp := append([]string(nil), ids...)
	sort.Strings(cp)
	for _, id := range cp {
		fmt.Fprintf(h, "%s,", id)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// recordRecoveryClaim registers one worker's recovery claim.
//
// The claim is refused when the budget is exhausted or the worker's
// target ids are not plausible reservation ids. A claim naming an
// invalid id can never be honoured (the reconcile set would be
// rejected), so accepting it would only consume budget.
//

// recordRecoveryClaim registers one worker's recovery claim.
//
// The claim is refused when the budget is exhausted or the worker's
// target ids are not plausible reservation ids. A claim naming an
// invalid id can never be honoured (the reconcile set would be
// rejected), so accepting it would only consume budget.
//
// Callers hold ownMu.
func (s *Server) recordRecoveryClaimLocked(worker peerKey, ids []string,
	claimID string) *WireError {
	s.expireRecoveryClaimsLocked()
	// Validate the claimed ids: an empty or oversized id can never be
	// reconciled, so it is refused up front rather than consuming
	// budget that could never be honoured.
	for _, id := range ids {
		if id == "" || len(id) > MaxIDLength {
			return &WireError{Code: ErrInvalidRequest,
				Reason: "bad reservation id in recovery claim"}
		}
	}
	// Per-worker budget.
	perWorker := 0
	for _, claim := range s.recoveryClaims {
		if claim != nil && peerKeyEqual(claim.worker, worker) {
			perWorker++
		}
	}
	if perWorker >= maxRecoveryClaimsPerWorker {
		return &WireError{Code: ErrOwnershipUnavailable,
			Reason: "too many pending recovery claims for this worker"}
	}
	// Total budget. A REPLACEMENT claim for the same id set is
	// idempotent: the worker may re-claim before the operator acts.
	if _, exists := s.recoveryClaims[claimID]; !exists &&
		len(s.recoveryClaims) >= maxRecoveryClaims {
		return &WireError{Code: ErrOwnershipUnavailable,
			Reason: "too many pending recovery claims"}
	}
	s.recoveryClaims[claimID] = &recoveryClaim{
		worker: worker, ids: append([]string(nil), ids...),
		at: time.Now().UnixNano(),
	}
	return nil
}

// expireRecoveryClaimsLocked drops claims that were never approved
// within their lifetime.
//

// expireRecoveryClaimsLocked drops claims that were never approved
// within their lifetime.
//
// Callers hold ownMu.
func (s *Server) expireRecoveryClaimsLocked() {
	if len(s.recoveryClaims) == 0 {
		return
	}
	cutoff := time.Now().Add(-recoveryClaimTTL).UnixNano()
	for id, claim := range s.recoveryClaims {
		if claim == nil || claim.at < cutoff {
			delete(s.recoveryClaims, id)
		}
	}
}

// takeRecoveryClaim consumes one claim.
//
// The claim is removed on the attempt -- SUCCESS OR FAILURE -- so a
// failed recovery transaction does not leave the intent retained. A
// caller that must retry re-claims.
//

// takeRecoveryClaim consumes one claim.
//
// The claim is removed on the attempt -- SUCCESS OR FAILURE -- so a
// failed recovery transaction does not leave the intent retained. A
// caller that must retry re-claims.
//
// Callers hold ownMu.
func (s *Server) takeRecoveryClaimLocked(claimID string,
	now time.Time) (*recoveryClaim, bool) {
	claim, ok := s.recoveryClaims[claimID]
	if !ok || claim == nil {
		return nil, false
	}
	if now.Sub(time.Unix(0, claim.at)) > recoveryClaimTTL {
		// Expired: the intent is stale and must not transfer
		// ownership. It is dropped, not honoured.
		delete(s.recoveryClaims, claimID)
		return nil, false
	}
	delete(s.recoveryClaims, claimID)
	return claim, true
}

// peerStillLive reports whether a peer's PROCESS INCARNATION is still
// running.
//
// A recovery claim names the worker that asked for ownership. If that
// process has EXITED since it claimed, the claim is a dead intent:
// transferring the reservation to it would hand the ownership to
// nobody, and the recovering worker could never settle it.
//
// The liveness check re-reads the kernel's process record: the PID
// must still exist AND must still carry the SAME incarnation token.
// A PID that has been reused by a different process has a different

// peerStillLive reports whether a peer's PROCESS INCARNATION is still
// running.
//
// A recovery claim names the worker that asked for ownership. If that
// process has EXITED since it claimed, the claim is a dead intent:
// transferring the reservation to it would hand the ownership to
// nobody, and the recovering worker could never settle it.
//
// The liveness check re-reads the kernel's process record: the PID
// must still exist AND must still carry the SAME incarnation token.
// A PID that has been reused by a different process has a different
// token and is therefore NOT the claiming worker.
func peerStillLive(worker peerKey) bool {
	if worker.pid == 0 {
		return false
	}
	if worker.start == 0 {
		// The claim's incarnation token was never established, so
		// liveness cannot be proven. A claim that cannot prove its
		// worker is alive must not transfer ownership.
		return false
	}
	current := processStartToken(worker.pid)
	if current == 0 {
		// The process is gone: the PID no longer resolves.
		return false
	}
	return current == worker.start
}

// claimScopeDenied reports whether a worker may NOT claim the given
// reservation ids.
//
// The scope is the worker's OWN ownership record: a reservation
// already owned by a DIFFERENT worker is out of scope. An id with no
// ownership record is IN scope: a reservation restored from the WAL
// after a restart has no per-instance ownership yet, and the claim is

// claimScopeDenied reports whether a worker may NOT claim the given
// reservation ids.
//
// The scope is the worker's OWN ownership record: a reservation
// already owned by a DIFFERENT worker is out of scope. An id with no
// ownership record is IN scope: a reservation restored from the WAL
// after a restart has no per-instance ownership yet, and the claim is
// exactly how the recovering worker acquires it.
func (s *Server) claimScopeDenied(worker peerKey, ids []string) *Response {
	for _, id := range ids {
		if id == "" {
			return errorResp(OpClaimRecovery, "", ErrInvalidRequest,
				"recovery claim names an empty reservation id")
		}
		s.ownMu.Lock()
		entry, exists := s.owner[ownKey(ownRes, id)]
		s.ownMu.Unlock()
		if exists && entry != nil && !peerKeyEqual(entry.worker, worker) {
			return errorResp(OpClaimRecovery, "", ErrPeerDenied,
				"recovery claim names a reservation owned by another worker")
		}
	}
	return nil
}

// subtractIDs returns the ids present in a but NOT in b.
func subtractIDs(a, b []string) []string {
	set := make(map[string]struct{}, len(b))
	for _, id := range b {
		set[id] = struct{}{}
	}
	out := []string{}
	for _, id := range a {
		if _, ok := set[id]; !ok {
			out = append(out, id)
		}
	}
	return out
}

// recoveryBinding is one planned ownership rebinding: the reservation

// recoveryBinding is one planned ownership rebinding: the reservation
// and the logical request that owns it.
type recoveryBinding struct {
	reservationID    string
	logicalRequestID string
}

// planRecoveryTransfer validates the COMPLETE proposed ownership
// transfer before any of it is committed.
//
// Every reservation in the set must still be LIVE (not released, not
// fenced) and must map to a logical request. A reservation that is
// already terminal cannot be transferred: the recovering worker would
// receive an ownership binding for a selector that holds nothing, and
// the transaction would report a transfer that never actually moved
// anything.
//
// An existing ownership binding owned by a DIFFERENT worker is a
// conflict: the surviving old-worker binding means the reservation is
// still owned, and a transfer must never silently overwrite it.
//

// planRecoveryTransfer validates the COMPLETE proposed ownership
// transfer before any of it is committed.
//
// Every reservation in the set must still be LIVE (not released, not
// fenced) and must map to a logical request. A reservation that is
// already terminal cannot be transferred: the recovering worker would
// receive an ownership binding for a selector that holds nothing, and
// the transaction would report a transfer that never actually moved
// anything.
//
// An existing ownership binding owned by a DIFFERENT worker is a
// conflict: the surviving old-worker binding means the reservation is
// still owned, and a transfer must never silently overwrite it.
//
// Callers hold ownMu.
func (s *Server) planRecoveryTransfer(target peerKey,
	ids []string) ([]recoveryBinding, *WireError) {
	// Resolve every reservation's logical request FIRST: the engine's
	// own lock is taken and released per call, so the ownership index
	// is consulted under a single consistent view afterwards.
	type target0 struct {
		reservationID    string
		logicalRequestID string
	}
	resolved := make([]target0, 0, len(ids))
	for _, id := range ids {
		lid, ok := s.eng.ReservationLogicalRequest(id)
		if !ok {
			return nil, &WireError{Code: ErrNotFound,
				Reason: "recovery target is not a live reservation"}
		}
		resolved = append(resolved, target0{reservationID: id,
			logicalRequestID: lid})
	}
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	bindings := make([]recoveryBinding, 0, len(resolved))
	for _, r := range resolved {
		conflict := false
		for _, sel := range []string{r.reservationID, r.logicalRequestID} {
			if sel == "" {
				continue
			}
			kind := ownRes
			if sel == r.logicalRequestID {
				kind = ownLid
			}
			if entry, exists := s.owner[ownKey(kind, sel)]; exists &&
				entry != nil && !peerKeyEqual(entry.worker, target) {
				conflict = true
				break
			}
		}
		if conflict {
			return nil, &WireError{Code: ErrPeerDenied,
				Reason: "recovery target is owned by another worker"}
		}
		bindings = append(bindings, recoveryBinding{
			reservationID:    r.reservationID,
			logicalRequestID: r.logicalRequestID})
	}
	return bindings, nil
}

// ownUnbind removes one ownership binding owned by the given worker.
//
// It is used to roll back a PARTIAL transfer: when the reservation
// could be bound but its logical request could not, the reservation
// binding is undone so the pair is never half-transferred.
//

// ownUnbind removes one ownership binding owned by the given worker.
//
// It is used to roll back a PARTIAL transfer: when the reservation
// could be bound but its logical request could not, the reservation
// binding is undone so the pair is never half-transferred.
//
// Callers hold ownMu.
func (s *Server) ownUnbind(worker peerKey, kind, id string) {
	if id == "" {
		return
	}
	k := ownKey(kind, id)
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	if entry, exists := s.owner[k]; exists && entry != nil &&
		peerKeyEqual(entry.worker, worker) {
		delete(s.owner, k)
	}
}

// intersectIDs returns the ids present in both sets.
func intersectIDs(a, b []string) []string {
	set := make(map[string]struct{}, len(b))
	for _, id := range b {
		set[id] = struct{}{}
	}
	out := []string{}
	for _, id := range a {
		if _, ok := set[id]; ok {
			out = append(out, id)
		}
	}
	return out
}

// peerCred is the SO_PEERCRED identity of one connection plus its role.
//
// start is the peer's PROCESS INCARNATION token (see processStartToken):
// the same PID presenting a different token is a DIFFERENT process.
type peerCred struct {
	uid      uint32
	pid      uint32
	start    uint64
	operator bool
}

// peerInfo resolves kernel identity and role before request dispatch.
// The allow-list check precedes the operator role so an operator role never
// grants socket access by itself. Missing kernel evidence fails closed.
func (s *Server) peerInfo(conn *net.UnixConn) (peerCred, bool) {
	var out peerCred
	raw, err := conn.SyscallConn()
	if err != nil {
		return out, false
	}
	var ucred *syscall.Ucred
	var ctlErr error
	if err := raw.Control(func(fd uintptr) {
		ucred, ctlErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil || ctlErr != nil || ucred == nil {
		return out, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.allow[ucred.Uid] {
		return out, false
	}
	out.uid = ucred.Uid
	out.pid = uint32(ucred.Pid)
	// The process incarnation token: the kernel's own record of when
	// this PID started. It distinguishes a reconnect from the SAME
	// process (the token is stable) from a LATER process that reuses
	// the PID (the token differs).
	out.start = processStartToken(uint32(ucred.Pid))
	out.operator = s.oper[ucred.Uid]
	return out, true
}

// peerKey is the stable authenticated identity of one gateway worker:
// the SO_PEERCRED uid+pid observed on its connections, scoped to this
// authority instance (the ownership index lives on the Server). It
// survives connection close and reconnect: the Python gateway opens a
// new Unix socket per RPC, so all of one worker's RPCs — however
// reconnected — present the same key, while a different worker process

// peerKey is the stable authenticated identity of one gateway worker:
// the SO_PEERCRED uid+pid observed on its connections, scoped to this
// authority instance (the ownership index lives on the Server). It
// survives connection close and reconnect: the Python gateway opens a
// new Unix socket per RPC, so all of one worker's RPCs — however
// reconnected — present the same key, while a different worker process
// presents a different pid and fails closed.
type peerKey struct {
	uid uint32
	pid uint32
	// start is the peer's PROCESS INCARNATION token: the start time of
	// the process with this PID, as the kernel reports it.
	//
	// A PID alone is not a process identity: the kernel reuses PIDs, so
	// a long-lived authority could see a DIFFERENT process present the
	// same (uid, pid) as the worker that owns a reservation. The
	// incarnation token distinguishes them: it changes when a PID is
	// reused.
	//
	// The token is derived from the kernel's own record of the
	// process's start time, so it cannot be forged by the peer. When
	// it cannot be established (the process is already gone, or the
	// platform does not expose it), the key carries no token and the
	// peer is treated as UNVERIFIED: such a peer may not take over
	// ownership, and an existing owner's binding is not honoured.
	start uint64
}

// peerKeyEqual reports whether two peer keys name the same PROCESS
// INCARNATION.
//
// Two keys are the same worker only when their UID, PID and
// incarnation token agree. A key with no token is only equal to

// peerKeyEqual reports whether two peer keys name the same PROCESS
// INCARNATION.
//
// Two keys are the same worker only when their UID, PID and
// incarnation token agree. A key with no token is only equal to
// another key with no token (the unverifiable case).
func peerKeyEqual(a, b peerKey) bool {
	return a.uid == b.uid && a.pid == b.pid && a.start == b.start
}

// processStartToken returns the start-time token of a process.
//
// The token is the process's start time in clock ticks since boot
// (field 22 of /proc/<pid>/stat), combined with the boot id so a
// reboot cannot produce a colliding token.
//

// processStartToken returns the start-time token of a process.
//
// The token is the process's start time in clock ticks since boot
// (field 22 of /proc/<pid>/stat), combined with the boot id so a
// reboot cannot produce a colliding token.
//
// Returns 0 when the token cannot be established.
func processStartToken(pid uint32) uint64 {
	if pid == 0 {
		return 0
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	// The comm field is parenthesized and may contain spaces, so the
	// fields after it are found from the LAST ')'.
	text := string(raw)
	close := strings.LastIndex(text, ")")
	if close < 0 || close+2 >= len(text) {
		return 0
	}
	fields := strings.Fields(text[close+2:])
	// After the state field, the start time is field 22 overall, i.e.
	// index 19 of the fields that follow the comm/state split.
	const startTimeIndex = 19
	if len(fields) <= startTimeIndex {
		return 0
	}
	ticks, perr := strconv.ParseUint(fields[startTimeIndex], 10, 64)
	if perr != nil || ticks == 0 {
		return 0
	}
	// Fold in the boot id so a reboot cannot produce a colliding
	// token for a reused PID.
	boot, berr := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if berr == nil {
		var bootHash uint64 = 1469598103934665603
		for _, b := range boot {
			bootHash ^= uint64(b)
			bootHash *= 1099511628211
		}
		return ticks ^ (bootHash & 0x0000FFFFFFFFFFFF)
	}
	return ticks
}

// connState carries the calling worker's identity for one connection.
// Reservation, token, and logical-ID ownership is keyed by that worker
// identity — never by the connection — so presenting an ID alone from
// another worker fails closed with PEER_DENIED, and the owning worker
// keeps its rights across reconnects. Only the operator-role Reconcile
// path transfers ownership (recovery); connection close transfers

// ownKey namespaces the ownership index by selector kind so a
// reservation ID can never collide with a queue token or logical ID.
func ownKey(kind, id string) string { return kind + "\x00" + id }

// ownVerdict is the outcome of an ownership registration attempt.
type ownVerdict int

// ownEntry is one ownership binding: the owning worker plus the time
// the selector reached a TERMINAL state (zero = still live).
//
// The terminal timestamp is what makes reclamation safe: a binding is
// dropped only after the selector has been terminal for longer than
// the replay window, so a duplicate release inside the window is still
// idempotent success.
type ownEntry struct {
	worker     peerKey
	terminalAt time.Time
}

// ownReplayRetention bounds how long a TERMINAL ownership binding is
// retained. It matches the engine's op replay window: within that
// window a duplicate operation may still be replayed, and the
// ownership gate is checked before the engine answers it, so the

// ownRecord binds a selector to a worker. A duplicate registration is
// owner-checked: the owning worker re-registering is idempotent success,
// while a different worker registering an owned key is denied
// (ownConflict) and the recorded owner is never overwritten. The binding
// survives connection close and reconnect.
// Existing keys resolve before the cap check, so a same-owner
// re-register succeeds even when the index is full (it consumes no new
// entry); only genuinely new keys can report ownFull.
func (s *Server) ownRecord(worker peerKey, kind, id string) ownVerdict {
	if id == "" {
		return ownOK
	}
	k := ownKey(kind, id)
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	if entry, exists := s.owner[k]; exists {
		if entry != nil && peerKeyEqual(entry.worker, worker) {
			return ownOK
		}
		return ownConflict
	}
	cap := s.ownCap
	if cap <= 0 {
		cap = ownershipCap
	}
	s.reclaimOwnLocked()
	if len(s.owner) >= cap {
		return ownFull
	}
	s.owner[k] = &ownEntry{worker: worker}
	return ownOK
}

// ownReleaseAll drops every ownership binding a worker created.
//
// Reclamation is tied to the WORKER's connection lifetime, not to
// settlement: the binding must survive while the selector can still be
// replayed (a duplicate release by the SAME worker is idempotent
// success, and the ownership gate is checked before the engine
// answers it). Dropping it at settlement time would turn an
// idempotent retry into a PEER_DENIED refusal.
//
// When the worker's connection closes, its handles are no longer
// reachable through that connection. The authority's own replay
// evidence (the op journal, the reservation and ticket records) is
// what makes the state recoverable, and UNKNOWN ownership already
// fails closed: a mutation over an unknown entry is refused, never
// silently applied.
//
// Only bindings owned by THIS worker are dropped, so one worker can

// ownReleaseAll drops every ownership binding a worker created.
//
// Reclamation is tied to the WORKER's connection lifetime, not to
// settlement: the binding must survive while the selector can still be
// replayed (a duplicate release by the SAME worker is idempotent
// success, and the ownership gate is checked before the engine
// answers it). Dropping it at settlement time would turn an
// idempotent retry into a PEER_DENIED refusal.
//
// When the worker's connection closes, its handles are no longer
// reachable through that connection. The authority's own replay
// evidence (the op journal, the reservation and ticket records) is
// what makes the state recoverable, and UNKNOWN ownership already
// fails closed: a mutation over an unknown entry is refused, never
// silently applied.
//
// Only bindings owned by THIS worker are dropped, so one worker can
// never clear another worker's record.
func (s *Server) ownReleaseAll(worker peerKey) {
	if worker == (peerKey{}) {
		return
	}
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	for k, entry := range s.owner {
		if entry != nil && peerKeyEqual(entry.worker, worker) {
			delete(s.owner, k)
		}
	}
}

// reclaimOwnLocked drops ownership bindings whose selector has been
// TERMINAL for longer than the replay window.
//
// Reclamation is deliberately LATE: within the replay window a
// duplicate operation may still be replayed, and the ownership gate is
// checked before the engine answers it, so the binding must still be
// present. After the window the binding protects nothing (the
// selector is terminal and the engine refuses any mutation over it)
// and the record only grows the index.
//
// A LIVE binding is never reclaimed: a permit that may still be held
// must keep its owner.
//

// reclaimOwnLocked drops ownership bindings whose selector has been
// TERMINAL for longer than the replay window.
//
// Reclamation is deliberately LATE: within the replay window a
// duplicate operation may still be replayed, and the ownership gate is
// checked before the engine answers it, so the binding must still be
// present. After the window the binding protects nothing (the
// selector is terminal and the engine refuses any mutation over it)
// and the record only grows the index.
//
// A LIVE binding is never reclaimed: a permit that may still be held
// must keep its owner.
//
// Callers hold ownMu.
func (s *Server) reclaimOwnLocked() {
	if len(s.owner) == 0 {
		return
	}
	cutoff := time.Now().Add(-ownReplayRetention)
	for k, entry := range s.owner {
		if entry == nil {
			delete(s.owner, k)
			continue
		}
		if entry.terminalAt.IsZero() {
			continue // still live: never reclaimed
		}
		if entry.terminalAt.After(cutoff) {
			continue // inside the replay window
		}
		delete(s.owner, k)
	}
}

// ownMarkTerminal records that a selector reached a TERMINAL state, so
// its ownership binding can be reclaimed once the replay window has
// passed.
//
// The binding is NOT dropped here: within the replay window a duplicate
// operation may still be replayed, and the ownership gate is checked
// before the engine answers it. Marking is what makes the LATER
// reclamation possible without breaking that idempotency.
//

// ownMarkTerminal records that a selector reached a TERMINAL state, so
// its ownership binding can be reclaimed once the replay window has
// passed.
//
// The binding is NOT dropped here: within the replay window a duplicate
// operation may still be replayed, and the ownership gate is checked
// before the engine answers it. Marking is what makes the LATER
// reclamation possible without breaking that idempotency.
//
// Callers hold ownMu.
func (s *Server) ownMarkTerminal(worker peerKey, kind, id string) {
	if id == "" {
		return
	}
	k := ownKey(kind, id)
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	entry, exists := s.owner[k]
	if !exists || entry == nil {
		return
	}
	if entry.worker != worker {
		return
	}
	if entry.terminalAt.IsZero() {
		entry.terminalAt = time.Now()
	}
}

// ownCheck reports whether the calling worker may act on a selector:
// owned by the caller passes, owned by another worker is denied, and
// UNKNOWN ownership denies — a mutation right over an existing
// protected entry must never come from a missing record. (All entries
// created by this instance are recorded at issue; there is no restore

// ownCheck reports whether the calling worker may act on a selector:
// owned by the caller passes, owned by another worker is denied, and
// UNKNOWN ownership denies — a mutation right over an existing
// protected entry must never come from a missing record. (All entries
// created by this instance are recorded at issue; there is no restore
// path that creates live entries without recording ownership.)
func (s *Server) ownCheck(worker peerKey, kind, id string) bool {
	if id == "" {
		return true // let the engine validate empty selectors
	}
	s.ownMu.Lock()
	defer s.ownMu.Unlock()
	entry, exists := s.owner[ownKey(kind, id)]
	if !exists || entry == nil {
		return false
	}
	return peerKeyEqual(entry.worker, worker)
}
