package concurrency

import (
	"fmt"
	"sort"
	"time"
)

// The queue: admission into the queue, promotion out of it, fairness
// between partitions, and the exact-ticket observation a waiter uses.
//
// Queued entries are PROVISIONAL: they hold no capacity and are
// promoted only when the live caps allow it. Promotion is per
// provider partition, so a saturated provider never blocks another,
// and aging keeps a waiting request from starving. A queued entry
// that cannot be promoted is dropped loudly rather than stranded.
//
// The queue shares the Engine's single lock and the Engine's counters;
// it owns no capacity of its own.

type queuedEntry struct {
	Token      string
	Identity   RequestIdentity
	Worker     string // effective worker binding (WorkerID or ClientID at enqueue)
	EnqueuedAt time.Time
	EnqueueSeq uint64 // FIFO/determinism tiebreak; unique per entry
	LeaseTTL   time.Duration
	// notify is closed exactly once when the entry leaves the queued set
	// (granted, cancelled, or expired), waking every WaitGrant waiter on
	// the ticket. Waiters then re-read authoritative state under mu, so
	// wakeups are never lost and never deliver stale verdicts.
	notify chan struct{}
	done   bool // notify already closed (terminal)
}

func ticketOf(ent *queuedEntry) QueueTicket {
	return QueueTicket{
		Token: ent.Token, LogicalRequestID: ent.Identity.LogicalRequestID,
		AttemptID: ent.Identity.AttemptID, Worker: ent.Worker,
		ProviderID: ent.Identity.ProviderID,
	}
}

// grantRecord is the authoritative per-ticket grant state. Promotion
// creates a granted record alongside the live reservation atomically under
// mu; cancellation racing promotion therefore observes either the queued
// entry (confirmed CANCELLED, nothing held) or the grant (GRANTED,
// releasable) — never a lost invisible reservation. Terminal records
// (cancelled/expired/settled) are retained until TombstoneTTL so late

// grantRecord is the authoritative per-ticket grant state. Promotion
// creates a granted record alongside the live reservation atomically under
// mu; cancellation racing promotion therefore observes either the queued
// entry (confirmed CANCELLED, nothing held) or the grant (GRANTED,
// releasable) — never a lost invisible reservation. Terminal records
// (cancelled/expired/settled) are retained until TombstoneTTL so late
// WaitGrant calls replay deterministically, then evicted by the sweep.
type grantRecord struct {
	Ticket         QueueTicket
	ReservationID  string
	Worker         string
	Epoch          uint64
	PolicyRevision uint64
	GrantedAt      time.Time
	Status         string // granted | cancelled | expired
	Reason         string
	Settled        bool // granted reservation explicitly released
	TerminalAt     time.Time
}

// grantWaitPoll caps one WaitGrant sleep quantum. Waiters sleep in short
// quanta and re-evaluate authoritative state (engine clock, gates,
// tickets, grants) on every wake, so manual-clock tests advance
// deterministically via SweepExpired/Release while real-clock waits stay
// prompt.
const grantWaitPoll = 10 * time.Millisecond

// sweepLocked expires deadline-passed queued entries and evicts stale
// terminal grant records. It is the single expiry path: every mutating op
// (Acquire, Release, CancelPending, WaitGrant, ClaimGrant), every
// observability read (GetQueueState, GetCapacity), and the public
// SweepExpired timer hook run it, so deadline expiry never depends on
// later traffic hitting the same path. Returns expired entry count.
// Callers hold Engine.mu.
func (e *Engine) sweepLocked(now time.Time) (expired int) {
	for prov, q := range e.queues {
		var expiredEnts []*queuedEntry
		kept := q[:0]
		for _, ent := range q {
			if ent.Identity.DeadlineUnixNano > 0 && now.UnixNano() >= ent.Identity.DeadlineUnixNano {
				expiredEnts = append(expiredEnts, ent)
				expired++
				continue
			}
			kept = append(kept, ent)
		}
		if len(kept) == 0 {
			delete(e.queues, prov)
		} else {
			e.queues[prov] = kept
		}
		// Tombstone after the partition filter: tombstoneTicketLocked
		// touches only the ticket indexes, never the partition slice,
		// so the kept-filter above sees a stable backing array.
		for _, ent := range expiredEnts {
			e.tombstoneTicketLocked(ent, GrantExpired, ErrDeadlineExceeded)
		}
	}
	// Bounded terminal memory: evict tombstones older than TombstoneTTL.
	for tok, g := range e.grants {
		if g.terminal() && now.Sub(g.TerminalAt) >= e.cfg.TombstoneTTL {
			delete(e.grants, tok)
		}
	}
	return expired
}

// SweepExpired expires deadline-passed queued entries and evicts stale
// terminal grant records. Hosts should call it on a timer in addition to
// the per-op sweeps so expiry never waits for traffic. It wakes expired
// tickets' WaitGrant waiters with EXPIRED and reports the expired count.
func (e *Engine) SweepExpired() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sweepLocked(e.now())
}

// tombstoneTicketLocked removes one live entry from the ticket indexes,
// records the terminal tombstone for deterministic late WaitGrant replay,
// and wakes waiters. It never touches the partition slice: callers that
// filter partitions pair it with their own removal; terminateTicketLocked
// pairs it with single-entry removal. Callers hold mu.
func (e *Engine) tombstoneTicketLocked(ent *queuedEntry, status, reason string) {
	if _, ok := e.tickets[ent.Token]; !ok {
		return
	}
	delete(e.tickets, ent.Token)
	e.attemptTickets.remove(&ent.Identity, ent.Token)
	// The attempt stops being executable: replays must observe the
	// terminal outcome, never a fresh admission.
	cause := "cancelled"
	if status == GrantExpired {
		cause = "expired"
	}
	e.idempotency.markTerminal(&ent.Identity, cause)
	e.grants[ent.Token] = &grantRecord{
		Ticket: ticketOf(ent), Worker: ent.Worker,
		Status: status, Reason: reason, TerminalAt: e.now(),
	}
	if !ent.done && ent.notify != nil {
		ent.done = true
		close(ent.notify)
	}
}

// terminateTicketLocked removes one live queued entry from its partition
// and the ticket indexes, records the terminal tombstone, and wakes

// terminateTicketLocked removes one live queued entry from its partition
// and the ticket indexes, records the terminal tombstone, and wakes
// waiters. Callers hold mu.
func (e *Engine) terminateTicketLocked(prov string, ent *queuedEntry, status, reason string) {
	if _, ok := e.tickets[ent.Token]; !ok {
		return
	}
	// The queued ticket's terminal settlement is committed: release its
	// slot in the settlement reserve.
	if e.opSettlementOutstanding > 0 {
		e.opSettlementOutstanding--
	}
	q := e.queues[prov]
	for i, cur := range q {
		if cur == ent {
			e.queues[prov] = append(q[:i], q[i+1:]...)
			break
		}
	}
	if len(e.queues[prov]) == 0 {
		delete(e.queues, prov)
	}
	e.tombstoneTicketLocked(ent, status, reason)
}

// dropPolicyLocked removes one live queued entry for a policy/generation
// drop (it could never promote under the new policy). Unlike expiry this
// is loud: the tombstone carries STALE_GENERATION so woken waiters can

// dropPolicyLocked removes one live queued entry for a policy/generation
// drop (it could never promote under the new policy). Unlike expiry this
// is loud: the tombstone carries STALE_GENERATION so woken waiters can
// distinguish a policy fence from a deadline. Callers hold mu.
func (e *Engine) dropPolicyLocked(prov string, ent *queuedEntry) {
	e.terminateTicketLocked(prov, ent, GrantExpired, ErrStaleGeneration)
}

// agedPriority applies queue-time aging to one entry's base priority:
// every full AgingStep of waiting lowers the effective priority by one

// agedPriority applies queue-time aging to one entry's base priority:
// every full AgingStep of waiting lowers the effective priority by one
// (floor 0), so long-waiting entries eventually outrank fresh ones.
func (e *Engine) agedPriority(base int, waited time.Duration) int {
	if waited <= 0 || e.cfg.AgingStep <= 0 {
		return base
	}
	eff := base - int(waited/e.cfg.AgingStep)
	if eff < 0 {
		eff = 0
	}
	return eff
}

// queuePositionLocked reports one live entry's index in its partition.
func (e *Engine) queuePositionLocked(prov string, ent *queuedEntry) int {
	for i, cur := range e.queues[prov] {
		if cur == ent {
			return i
		}
	}
	return -1
}

type grantCandidate struct {
	prov string
	ent  *queuedEntry
	eff  int
}

// sortedCandidatesLocked gathers every live queued entry and orders the
// wake/grant sequence deterministically: aged effective priority, then
// enqueue seniority, then enqueue sequence, then token (unique). The
// slice order is computed but partitions are NOT reordered: rank is
// evaluated at promotion time, so equal-priority entries keep FIFO order

// sortedCandidatesLocked gathers every live queued entry and orders the
// wake/grant sequence deterministically: aged effective priority, then
// enqueue seniority, then enqueue sequence, then token (unique). The
// slice order is computed but partitions are NOT reordered: rank is
// evaluated at promotion time, so equal-priority entries keep FIFO order
// and aging never silently reorders a partition.
func (e *Engine) sortedCandidatesLocked(now time.Time) []grantCandidate {
	var cands []grantCandidate
	for prov, q := range e.queues {
		for _, ent := range q {
			cands = append(cands, grantCandidate{
				prov: prov, ent: ent,
				eff: e.agedPriority(ent.Identity.Priority, now.Sub(ent.EnqueuedAt)),
			})
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		if a.eff != b.eff {
			return a.eff < b.eff
		}
		if !a.ent.EnqueuedAt.Equal(b.ent.EnqueuedAt) {
			return a.ent.EnqueuedAt.Before(b.ent.EnqueuedAt)
		}
		if a.ent.EnqueueSeq != b.ent.EnqueueSeq {
			return a.ent.EnqueueSeq < b.ent.EnqueueSeq
		}
		return a.ent.Token < b.ent.Token
	})
	return cands
}

// admitTicketLocked promotes one live queued entry to a live reservation.
// Capacity was verified by the caller. Durability comes first: the
// promotion is fsync'd to the ledger before the in-memory grant, and a
// failed append leaves the entry queued (second return value false) so no
// unlogged grant is ever reported. The reservation, the grant record, the
// queue removal, and the waiter wake happen atomically under mu, so a
// racing CancelPending observes either the queued entry or the grant —

// admitTicketLocked promotes one live queued entry to a live reservation.
// Capacity was verified by the caller. Durability comes first: the
// promotion is fsync'd to the ledger before the in-memory grant, and a
// failed append leaves the entry queued (second return value false) so no
// unlogged grant is ever reported. The reservation, the grant record, the
// queue removal, and the waiter wake happen atomically under mu, so a
// racing CancelPending observes either the queued entry or the grant —
// never a half-created reservation. Callers hold mu.
func (e *Engine) admitTicketLocked(now time.Time, prov string, ent *queuedEntry, why string) (AcquireResult, bool) {
	queued := func() AcquireResult {
		return AcquireResult{
			Decision: "queued", QueueToken: ent.Token, Ticket: ticketOf(ent),
			QueuePosition: e.queuePositionLocked(prov, ent),
			Epoch:         e.epoch, Reason: ErrRecoveryPending,
		}
	}
	e.seq++
	rsv := &reservation{
		ID:             fmt.Sprintf("rsv-%d-%d", e.epoch, e.seq),
		Epoch:          e.epoch,
		PolicyRevision: e.policyRevision,
		Identity:       ent.Identity,
		AcquiredAt:     now,
		LeaseDeadline:  now.Add(ent.LeaseTTL),
		Ticket:         ent.Token,
	}
	if err := e.walLocked(promoteLedgerRecord(rsv)); err != nil {
		return queued(), false
	}
	q := e.queues[prov]
	for i, cur := range q {
		if cur == ent {
			e.queues[prov] = append(q[:i], q[i+1:]...)
			break
		}
	}
	if len(e.queues[prov]) == 0 {
		delete(e.queues, prov)
	}
	delete(e.tickets, ent.Token)
	e.attemptTickets.remove(&ent.Identity, ent.Token)
	e.takeLocked(&ent.Identity)
	e.reservations[rsv.ID] = rsv
	// The promoted reservation REPLACES the queued ticket's settlement
	// obligation (one liability in, one liability out): the count is
	// unchanged, so a promotion never consumes a second slot.
	e.grants[ent.Token] = &grantRecord{
		Ticket: ticketOf(ent), ReservationID: rsv.ID, Worker: ent.Worker,
		Epoch: e.epoch, PolicyRevision: e.policyRevision,
		GrantedAt: now, Status: GrantGranted,
	}
	// Promoted a queued idem-bound attempt: the same tuple now resolves
	// to the live reservation. Fingerprint stays immutable.
	e.idempotency.promoteQueue(&ent.Identity, ent.Token, rsv.ID)
	if !ent.done && ent.notify != nil {
		ent.done = true
		close(ent.notify)
	}
	e.metrics.totalAcquired++
	return AcquireResult{
		Decision: "admitted", ReservationID: rsv.ID, Ticket: ticketOf(ent),
		Epoch: e.epoch, PolicyRevision: e.policyRevision, AuthorityInstanceID: e.instanceID,
		AcquiredAt: now, LeaseDeadline: rsv.LeaseDeadline,
		Reason: why, RetrySlot: ent.Identity.AttemptKind == AttemptRetry,
	}, true
}

// promoteLocked tries to admit queued entries after capacity freed. At
// most limit admissions happen per call: one Release frees one unit of
// capacity per scope, so one promotion consumes it — promotion cost is
// bounded by the live queued set (itself capped by MaxQueuedTotal) for
// the scan plus O(1) admissions. Order is the deterministic aged-priority
// sequence; a candidate that still cannot fit is skipped in place (it
// stays queued for a future release), which preserves per-provider
// independence: one provider's capped backlog never blocks another

// promoteLocked tries to admit queued entries after capacity freed. At
// most limit admissions happen per call: one Release frees one unit of
// capacity per scope, so one promotion consumes it — promotion cost is
// bounded by the live queued set (itself capped by MaxQueuedTotal) for
// the scan plus O(1) admissions. Order is the deterministic aged-priority
// sequence; a candidate that still cannot fit is skipped in place (it
// stays queued for a future release), which preserves per-provider
// independence: one provider's capped backlog never blocks another
// provider's fitting waiter.
func (e *Engine) promoteLocked(now time.Time, limit int) []AcquireResult {
	var admitted []AcquireResult
	if limit <= 0 {
		return admitted
	}
	e.sweepLocked(now)
	for _, c := range e.sortedCandidatesLocked(now) {
		if len(admitted) >= limit {
			break
		}
		// The candidate may have been admitted by an earlier iteration
		// only when limit > 1; re-verify liveness cheaply.
		if _, ok := e.tickets[c.ent.Token]; !ok {
			continue
		}
		if ok, _ := e.fitsLocked(&c.ent.Identity); !ok {
			continue
		}
		if res, promoted := e.admitTicketLocked(now, c.prov, c.ent, "promoted"); promoted {
			admitted = append(admitted, res)
		}
	}
	return admitted
}

// ResolveReservation finds the live reservation for a logical request ID.
// It is diagnostics-only in the queue-grant protocol: grant waits resolve
// by exact ticket (WaitGrant/ClaimGrant), never by logical-ID polling.
// After the authority promotes a queued entry, the mirror can use this to
// find the resulting reservation handle to mirror the later release.
// Returns the unreleased, unfenced reservation ID, or NOT_FOUND when none
// exists (never released, fenced, or already settled).
// The returned epoch is the reservation's own granting epoch, which a
// restored reservation keeps verbatim.
func (e *Engine) ResolveReservation(logicalRequestID string) (string, uint64, *WireError) {
	if logicalRequestID == "" || len(logicalRequestID) > MaxIDLength {
		return "", 0, &WireError{Code: ErrInvalidRequest, Reason: "bad logical request id"}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for id, rsv := range e.reservations {
		if rsv.Released || rsv.Fenced {
			continue
		}
		if rsv.Identity.LogicalRequestID == logicalRequestID {
			return id, rsv.Epoch, nil
		}
	}
	return "", 0, &WireError{Code: ErrNotFound, Reason: "no live reservation for logical request"}
}

// ReservationLogicalRequest maps a live reservation back to the
// logical request that owns it. The IPC ownership layer uses this to
// extend the acquiring worker's logical-request ownership to
// reservations the engine created by promotion (which no single RPC

// ReservationLogicalRequest maps a live reservation back to the
// logical request that owns it. The IPC ownership layer uses this to
// extend the acquiring worker's logical-request ownership to
// reservations the engine created by promotion (which no single RPC
// recorded). Released, fenced, or unknown ids report false.
func (e *Engine) ReservationLogicalRequest(reservationID string) (string, bool) {
	if reservationID == "" || len(reservationID) > MaxIDLength {
		return "", false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rsv, ok := e.reservations[reservationID]
	if !ok || rsv.Released || rsv.Fenced {
		return "", false
	}
	if rsv.Identity.LogicalRequestID == "" {
		return "", false
	}
	return rsv.Identity.LogicalRequestID, true
}

// CancelPending removes a queued entry by exact token, or every queued
// entry for a logical request ID (bulk/diagnostics path). Returns entries
// removed.
//
// Cancel races promotion atomically under mu, with exactly two outcomes:
//   - the ticket is still queued: it is removed and confirmed CANCELLED
//     (nothing held, no orphan). A racing WaitGrant wakes with CANCELLED.
//   - the ticket already promoted: nothing is dropped — CancelPending
//     returns ALREADY_GRANTED and the caller must Release the live
//     reservation explicitly. The WaitGrant mirror of this outcome is a
//     GRANTED verdict.
//
// Tombstoned (already cancelled/expired) and unknown tokens report

// CancelPending removes a queued entry by exact token, or every queued
// entry for a logical request ID (bulk/diagnostics path). Returns entries
// removed.
//
// Cancel races promotion atomically under mu, with exactly two outcomes:
//   - the ticket is still queued: it is removed and confirmed CANCELLED
//     (nothing held, no orphan). A racing WaitGrant wakes with CANCELLED.
//   - the ticket already promoted: nothing is dropped — CancelPending
//     returns ALREADY_GRANTED and the caller must Release the live
//     reservation explicitly. The WaitGrant mirror of this outcome is a
//     GRANTED verdict.
//
// Tombstoned (already cancelled/expired) and unknown tokens report
// NOT_FOUND. Granted reservations are never silently dropped.
func (e *Engine) CancelPending(queueToken, logicalRequestID string) (int, *WireError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cancelPendingLocked(queueToken, logicalRequestID, nil)
}

// cancelPendingLocked is the CancelPending transition. Callers hold mu.
// A non-nil op attaches the stable client operation to the tombstone

// cancelPendingLocked is the CancelPending transition. Callers hold mu.
// A non-nil op attaches the stable client operation to the tombstone
// record (OpRemoved names the withdrawn count).
func (e *Engine) cancelPendingLocked(queueToken, logicalRequestID string, op *opCommit) (int, *WireError) {
	if queueToken == "" && logicalRequestID == "" {
		return 0, &WireError{Code: ErrInvalidRequest, Reason: "queue token or logical request id required"}
	}
	if len(queueToken) > MaxIDLength || len(logicalRequestID) > MaxIDLength {
		return 0, &WireError{Code: ErrInvalidRequest, Reason: "bad cancel selector"}
	}
	e.sweepLocked(e.now())
	if queueToken != "" {
		if g, ok := e.grants[queueToken]; ok && g.Status == GrantGranted && !g.Settled {
			if rsv, ok2 := e.reservations[g.ReservationID]; ok2 && !rsv.Released {
				return 0, &WireError{Code: ErrAlreadyGranted, Reason: "ticket already granted; release the reservation"}
			}
		}
		if ent, ok := e.tickets[queueToken]; ok {
			// Durability first: the cancellation is reported only after
			// it is fsync'd, so replay tombstones the same ticket.
			cancelRec := cancelLedgerRecord([]string{queueToken}, ent.Identity.LogicalRequestID, GrantCancelled, "cancelled")
			e.stampOpLocked(&cancelRec, op, OpStatusSettled)
			cancelRec.OpRemoved = 1
			if err := e.walLocked(cancelRec); err != nil {
				return 0, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
			}
			e.terminateTicketLocked(ent.Identity.ProviderID, ent, GrantCancelled, "cancelled")
			return 1, nil
		}
		return 0, &WireError{Code: ErrNotFound, Reason: "no matching queued entry"}
	}
	removed := 0
	granted := 0
	var victims []*queuedEntry
	for _, ent := range e.tickets {
		if ent.Identity.LogicalRequestID == logicalRequestID {
			if g, ok := e.grants[ent.Token]; ok && g.Status == GrantGranted && !g.Settled {
				if rsv, ok2 := e.reservations[g.ReservationID]; ok2 && !rsv.Released {
					granted++
					continue
				}
			}
			victims = append(victims, ent)
		}
	}
	if len(victims) > 0 {
		// Durability first: one record names every removed ticket so
		// replay tombstones the same set.
		toks := make([]string, 0, len(victims))
		for _, ent := range victims {
			toks = append(toks, ent.Token)
		}
		cancelRec := cancelLedgerRecord(toks, logicalRequestID, GrantCancelled, "cancelled")
		e.stampOpLocked(&cancelRec, op, OpStatusSettled)
		cancelRec.OpRemoved = len(victims)
		if err := e.walLocked(cancelRec); err != nil {
			return 0, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
		}
		for _, ent := range victims {
			e.terminateTicketLocked(ent.Identity.ProviderID, ent, GrantCancelled, "cancelled")
			removed++
		}
	}
	if removed == 0 {
		if granted > 0 {
			return 0, &WireError{Code: ErrAlreadyGranted, Reason: "ticket already granted; release the reservation"}
		}
		return 0, &WireError{Code: ErrNotFound, Reason: "no matching queued entry"}
	}
	return removed, nil
}

// grantFromRecordLocked renders the authoritative verdict for one grant

// grantFromRecordLocked renders the authoritative verdict for one grant
// record. Callers hold mu.
func (e *Engine) grantFromRecordLocked(g *grantRecord) GrantResult {
	switch g.Status {
	case GrantGranted:
		reason := "granted"
		if g.Settled {
			reason = "settled"
		}
		var rsv *reservation
		if id, ok := e.reservations[g.ReservationID]; ok {
			rsv = id
		}
		out := GrantResult{
			Decision: GrantGranted, Ticket: g.Ticket,
			ReservationID: g.ReservationID, AttemptID: g.Ticket.AttemptID,
			Epoch: g.Epoch, PolicyRevision: g.PolicyRevision, Reason: reason,
		}
		if rsv != nil {
			out.AcquiredAt = rsv.AcquiredAt
			out.LeaseDeadline = rsv.LeaseDeadline
		}
		return out
	case GrantExpired:
		return GrantResult{Decision: GrantExpired, Ticket: g.Ticket, Reason: g.Reason}
	default:
		return GrantResult{Decision: GrantCancelled, Ticket: g.Ticket, Reason: g.Reason}
	}
}

// checkWorkerBinding verifies a presenter against the ticket's bound
// worker. An empty presenter skips the check (the ticket token itself is
// the capability); a non-empty presenter that differs from the bound

// checkWorkerBinding verifies a presenter against the ticket's bound
// worker. An empty presenter skips the check (the ticket token itself is
// the capability); a non-empty presenter that differs from the bound
// worker is denied.
func checkWorkerBinding(bound, presenter string) *WireError {
	if presenter == "" || bound == "" {
		return nil
	}
	if presenter != bound {
		return &WireError{Code: ErrPeerDenied, Reason: "ticket bound to a different worker"}
	}
	return nil
}

// WaitGrant blocks until one queue ticket resolves: GRANTED (the physical
// attempt now holds a live reservation that must be Released), CANCELLED,
// EXPIRED, or AUTHORITY_UNAVAILABLE. Resolution is by exact ticket only —
// never by logical-ID polling (ResolveReservation stays diagnostics-only).
//
//   - A zero deadline is a non-blocking poll: a still-queued ticket
//     reports GrantPending ("queued") instead of waiting.
//   - A timed-out wait leaves the ticket live: when the per-call wait
//     deadline passes but the ticket's own admission deadline has not,
//     the wait reports GrantPending ("queued", with position) and the
//     ticket stays queued for a later wait — the caller re-issues or
//     cancels explicitly. Only the ticket's own deadline expiry,
//     explicit cancellation, or authoritative revocation terminates
//     the queue entry. (A wait deadline is a poll budget, never an
//     authority to terminate someone else's queue entry.)
//   - While draining or recovery-gated the wait fails fast with
//     AUTHORITY_UNAVAILABLE; the ticket stays queued for a later wait.
//   - Unknown (or long-evicted) tickets report CANCELLED.
//
// All state transitions happen atomically under mu; waiters sleep in
// short quanta and re-read authoritative state on every wake, so verdicts

// WaitGrant blocks until one queue ticket resolves: GRANTED (the physical
// attempt now holds a live reservation that must be Released), CANCELLED,
// EXPIRED, or AUTHORITY_UNAVAILABLE. Resolution is by exact ticket only —
// never by logical-ID polling (ResolveReservation stays diagnostics-only).
//
//   - A zero deadline is a non-blocking poll: a still-queued ticket
//     reports GrantPending ("queued") instead of waiting.
//   - A timed-out wait leaves the ticket live: when the per-call wait
//     deadline passes but the ticket's own admission deadline has not,
//     the wait reports GrantPending ("queued", with position) and the
//     ticket stays queued for a later wait — the caller re-issues or
//     cancels explicitly. Only the ticket's own deadline expiry,
//     explicit cancellation, or authoritative revocation terminates
//     the queue entry. (A wait deadline is a poll budget, never an
//     authority to terminate someone else's queue entry.)
//   - While draining or recovery-gated the wait fails fast with
//     AUTHORITY_UNAVAILABLE; the ticket stays queued for a later wait.
//   - Unknown (or long-evicted) tickets report CANCELLED.
//
// All state transitions happen atomically under mu; waiters sleep in
// short quanta and re-read authoritative state on every wake, so verdicts
// are never lost and never stale.
func (e *Engine) WaitGrant(ticket string, deadline time.Time) GrantResult {
	if ticket == "" || len(ticket) > MaxIDLength {
		return GrantResult{Decision: GrantCancelled, Reason: "bad ticket"}
	}
	for {
		e.mu.Lock()
		now := e.now()
		e.sweepLocked(now)
		if g, ok := e.grants[ticket]; ok {
			out := e.grantFromRecordLocked(g)
			e.mu.Unlock()
			return out
		}
		ent, ok := e.tickets[ticket]
		if !ok {
			e.mu.Unlock()
			return GrantResult{Decision: GrantCancelled, Reason: "unknown ticket"}
		}
		if ent.Identity.DeadlineUnixNano > 0 && now.UnixNano() >= ent.Identity.DeadlineUnixNano {
			// Durability first: replay re-tombstones the same ticket.
			// A failed append leaves the ticket queued and fails the
			// wait fast instead of reporting an unlogged expiry.
			if err := e.walLocked(cancelLedgerRecord([]string{ticket}, ent.Identity.LogicalRequestID, GrantExpired, ErrDeadlineExceeded)); err != nil {
				t := ticketOf(ent)
				pos := e.queuePositionLocked(ent.Identity.ProviderID, ent)
				e.mu.Unlock()
				return GrantResult{Decision: GrantUnavailable, Ticket: t, QueuePosition: pos, Reason: ErrAuthorityUnavailable}
			}
			e.terminateTicketLocked(ent.Identity.ProviderID, ent, GrantExpired, ErrDeadlineExceeded)
			out := e.grantFromRecordLocked(e.grants[ticket])
			e.mu.Unlock()
			return out
		}
		if !deadline.IsZero() && !now.Before(deadline) {
			// Poll budget exhausted, ticket still live: report queued
			// with position and leave the entry for a later wait or an
			// explicit cancel. Never terminate here — only the
			// ticket's own admission deadline (checked above),
			// explicit cancellation, or authoritative revocation ends
			// a queue entry.
			pos := e.queuePositionLocked(ent.Identity.ProviderID, ent)
			t := ticketOf(ent)
			e.mu.Unlock()
			return GrantResult{Decision: GrantPending, Ticket: t, QueuePosition: pos, Reason: "queued"}
		}
		if e.drain || e.recoveryPending {
			pos := e.queuePositionLocked(ent.Identity.ProviderID, ent)
			t := ticketOf(ent)
			e.mu.Unlock()
			return GrantResult{Decision: GrantUnavailable, Ticket: t, QueuePosition: pos, Reason: ErrAuthorityUnavailable}
		}
		if deadline.IsZero() {
			pos := e.queuePositionLocked(ent.Identity.ProviderID, ent)
			t := ticketOf(ent)
			e.mu.Unlock()
			return GrantResult{Decision: GrantPending, Ticket: t, QueuePosition: pos, Reason: "queued"}
		}
		ch := ent.notify
		wait := grantWaitPoll
		if rem := deadline.Sub(now); rem < wait {
			wait = rem
			if wait <= 0 {
				wait = time.Millisecond
			}
		}
		e.mu.Unlock()
		select {
		case <-ch:
		case <-time.After(wait):
		}
	}
}

// TicketReport is the read-only reconcile snapshot for one queue ticket:
// queued (still waiting), granted (promoted: ReservationID + Epoch name
// the live reservation, which the caller must Release), cancelled,
// expired, or unknown (no record: never issued or tombstone evicted).
// QueuePosition is the live partition index for queued tickets, -1

// TicketReport is the read-only reconcile snapshot for one queue ticket:
// queued (still waiting), granted (promoted: ReservationID + Epoch name
// the live reservation, which the caller must Release), cancelled,
// expired, or unknown (no record: never issued or tombstone evicted).
// QueuePosition is the live partition index for queued tickets, -1
// otherwise.
type TicketReport struct {
	Status        string
	ReservationID string
	Epoch         uint64
	QueuePosition int
}

// TicketStatus reports one queue ticket's state as a pure lookup under
// mu: no sweep, no promotion, no wake, no mutation. A non-empty logicalID
// that does not match the ticket's bound logical request reports unknown,
// so a stale or mismatched reconcile selector can never resolve to

// TicketStatus reports one queue ticket's state as a pure lookup under
// mu: no sweep, no promotion, no wake, no mutation. A non-empty logicalID
// that does not match the ticket's bound logical request reports unknown,
// so a stale or mismatched reconcile selector can never resolve to
// another attempt's grant.
func (e *Engine) TicketStatus(queueToken, logicalID string) TicketReport {
	if queueToken == "" || len(queueToken) > MaxIDLength {
		return TicketReport{Status: TicketUnknown, QueuePosition: -1}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if ent, ok := e.tickets[queueToken]; ok {
		if logicalID != "" && ent.Identity.LogicalRequestID != logicalID {
			return TicketReport{Status: TicketUnknown, QueuePosition: -1}
		}
		return TicketReport{
			Status:        GrantPending,
			QueuePosition: e.queuePositionLocked(ent.Identity.ProviderID, ent),
		}
	}
	if g, ok := e.grants[queueToken]; ok {
		if logicalID != "" && g.Ticket.LogicalRequestID != logicalID {
			return TicketReport{Status: TicketUnknown, QueuePosition: -1}
		}
		switch g.Status {
		case GrantGranted:
			return TicketReport{
				Status: GrantGranted, ReservationID: g.ReservationID,
				Epoch: g.Epoch, QueuePosition: -1,
			}
		case GrantExpired:
			return TicketReport{Status: GrantExpired, QueuePosition: -1}
		default:
			return TicketReport{Status: GrantCancelled, QueuePosition: -1}
		}
	}
	return TicketReport{Status: TicketUnknown, QueuePosition: -1}
}

// ClaimGrant is the synchronous single-ticket grant path: it verifies the
// presenter's worker binding, then tries to promote exactly this ticket
// right now. Promotion binds the grant to ticket+worker — a racing
// CancelPending then observes ALREADY_GRANTED instead of dropping the
// reservation, and WaitGrant on the ticket reports GRANTED.
//
// Outcomes: GRANTED (reservation live, must be Released), queued
// (still pending — capacity does not fit right now), EXPIRED (client
// deadline passed; ticket removed), AUTHORITY_UNAVAILABLE (draining or
// recovery-gated; ticket stays queued), or a *WireError for binding and
// selector faults (NOT_FOUND unknown ticket, PEER_DENIED worker mismatch,

// ClaimGrant is the synchronous single-ticket grant path: it verifies the
// presenter's worker binding, then tries to promote exactly this ticket
// right now. Promotion binds the grant to ticket+worker — a racing
// CancelPending then observes ALREADY_GRANTED instead of dropping the
// reservation, and WaitGrant on the ticket reports GRANTED.
//
// Outcomes: GRANTED (reservation live, must be Released), queued
// (still pending — capacity does not fit right now), EXPIRED (client
// deadline passed; ticket removed), AUTHORITY_UNAVAILABLE (draining or
// recovery-gated; ticket stays queued), or a *WireError for binding and
// selector faults (NOT_FOUND unknown ticket, PEER_DENIED worker mismatch,
// INVALID_REQUEST bad selector).
func (e *Engine) ClaimGrant(ticket, worker string) (GrantResult, *WireError) {
	if ticket == "" || len(ticket) > MaxIDLength {
		return GrantResult{}, &WireError{Code: ErrInvalidRequest, Reason: "bad ticket"}
	}
	if len(worker) > MaxIDLength {
		return GrantResult{}, &WireError{Code: ErrInvalidRequest, Reason: "bad worker id"}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	e.sweepLocked(now)
	if g, ok := e.grants[ticket]; ok {
		if werr := checkWorkerBinding(g.Worker, worker); werr != nil {
			return GrantResult{}, werr
		}
		return e.grantFromRecordLocked(g), nil
	}
	ent, ok := e.tickets[ticket]
	if !ok {
		return GrantResult{}, &WireError{Code: ErrNotFound, Reason: "unknown ticket"}
	}
	if werr := checkWorkerBinding(ent.Worker, worker); werr != nil {
		return GrantResult{}, werr
	}
	if ent.Identity.DeadlineUnixNano > 0 && now.UnixNano() >= ent.Identity.DeadlineUnixNano {
		e.terminateTicketLocked(ent.Identity.ProviderID, ent, GrantExpired, ErrDeadlineExceeded)
		return e.grantFromRecordLocked(e.grants[ticket]), nil
	}
	if e.drain || e.recoveryPending {
		return GrantResult{
			Decision: GrantUnavailable, Ticket: ticketOf(ent),
			QueuePosition: e.queuePositionLocked(ent.Identity.ProviderID, ent),
			Reason:        ErrAuthorityUnavailable,
		}, nil
	}
	if ok, _ := e.fitsLocked(&ent.Identity); !ok {
		return GrantResult{
			Decision: GrantPending, Ticket: ticketOf(ent),
			QueuePosition: e.queuePositionLocked(ent.Identity.ProviderID, ent),
			Reason:        "queued",
		}, nil
	}
	res, promoted := e.admitTicketLocked(now, ent.Identity.ProviderID, ent, "claimed")
	if !promoted {
		return GrantResult{
			Decision: GrantUnavailable, Ticket: ticketOf(ent),
			QueuePosition: e.queuePositionLocked(ent.Identity.ProviderID, ent),
			Reason:        ErrAuthorityUnavailable,
		}, nil
	}
	_ = res
	return e.grantFromRecordLocked(e.grants[ticket]), nil
}

// Release settles a reservation exactly once. The outcome is caller
// reported; lease expiry never synthesizes an outcome.
//
// Fencing (GO-DISC-04) is reservation-scoped and returns a typed
// conflict, never a silent drop:
//   - unknown reservation_id -> NOT_FOUND (nothing held, nothing moved)
//   - fenced reservation (authority recovery fenced its epoch) ->
//     STALE_EPOCH; capacity is untouched and the reservation stays
//     recorded as fenced-and-unreleased
//   - epoch != reservation's own granting epoch -> STALE_EPOCH; capacity
//     untouched. The owner must present the epoch it was granted (which a
//     restored reservation keeps verbatim).

// QueueView is the GetQueueState payload: per-provider depths (partitioned
// queues => no cross-provider head-of-line blocking) with positions.
type QueueView struct {
	Epoch     uint64                      `json:"epoch"`
	Providers map[string][]QueueEntryView `json:"providers"`
}

type QueueEntryView struct {
	Token         string `json:"token"`
	LogicalID     string `json:"logical_request_id"`
	AttemptID     string `json:"attempt_id"`
	ClientID      string `json:"client_id"`
	Worker        string `json:"worker"`
	WorkloadClass string `json:"workload_class"`
	Priority      int    `json:"priority"`
	Position      int    `json:"position"`
}

// GetQueueState reports partitioned queue contents (identities only —
// no prompt/response content exists in this authority). Deadline-passed

// GetQueueState reports partitioned queue contents (identities only —
// no prompt/response content exists in this authority). Deadline-passed
// entries are swept first; the sweep also wakes their WaitGrant waiters.
func (e *Engine) GetQueueState() QueueView {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.now()
	e.sweepLocked(now)
	view := QueueView{Epoch: e.epoch, Providers: map[string][]QueueEntryView{}}
	provs := make([]string, 0, len(e.queues))
	for p := range e.queues {
		provs = append(provs, p)
	}
	sort.Strings(provs)
	for _, p := range provs {
		for i, ent := range e.queues[p] {
			view.Providers[p] = append(view.Providers[p], QueueEntryView{
				Token: ent.Token, LogicalID: ent.Identity.LogicalRequestID,
				AttemptID: ent.Identity.AttemptID,
				ClientID:  ent.Identity.ClientID, Worker: ent.Worker,
				WorkloadClass: ent.Identity.WorkloadClass,
				Priority:      ent.Identity.Priority,
				Position:      i,
			})
		}
	}
	return view
}

// SetDrain enables/disables drain. Enabling rejects all new acquisitions
// fail-closed; queued entries are left for CancelPending or expiry (never
// silently promoted while draining — promotion checks fitsLocked, which
