package concurrency

// Snapshot and reconciliation operations for engine restart recovery.
// Engine.mu remains the single state boundary; ledger replay calls
// adoptSnapshotLocked while already holding that lock.

import (
	"fmt"
	"sync/atomic"
	"time"
)

// Snapshot exports durable state for restart recovery classification.
// The JSON field names are part of the persisted snapshot compatibility
// contract; keep them stable as recovery evolves.
type Snapshot struct {
	Epoch uint64 `json:"epoch"` // authority epoch at export (compat alias)
	// Durable authority identity (GO-DISC-04).
	AuthorityInstanceID string               `json:"authority_instance_id"`
	AuthorityEpoch      uint64               `json:"authority_epoch"`
	PolicyRevision      uint64               `json:"policy_revision"`
	Reservations        []SnapshotEntry      `json:"reservations"`
	Queued              []SnapshotQueueEntry `json:"queued"`
}

type SnapshotEntry struct {
	ID             string          `json:"id"`
	Epoch          uint64          `json:"epoch"` // authority epoch at grant; restored verbatim
	PolicyRevision uint64          `json:"policy_revision"`
	Identity       RequestIdentity `json:"identity"`
	AcquiredAt     time.Time       `json:"acquired_at"`
	LeaseDeadline  time.Time       `json:"lease_deadline"`
	Dispatched     bool            `json:"dispatched"`
	Outcome        string          `json:"outcome"`
}

type SnapshotQueueEntry struct {
	Token    string          `json:"token"`
	Identity RequestIdentity `json:"identity"`
	// EnqueuedAt preserves the entry's queue seniority across restart so
	// priority aging stays fair; zero means "restore time".
	EnqueuedAt time.Time `json:"enqueued_at"`
}

// RestoreReport classifies recovered state.
type RestoreReport struct {
	Active    int    `json:"active"`
	Uncertain int    `json:"uncertain"`
	Requeued  int    `json:"requeued"`
	Dropped   int    `json:"dropped"`
	Epoch     uint64 `json:"epoch"`
}

// Export snapshots durable recovery state under the engine's single state
// lock. It omits settled/fenced reservations and preserves granting epochs,
// policy revisions, request identities, and queue seniority for their owners.
func (e *Engine) Export() Snapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	snap := Snapshot{Epoch: e.epoch,
		AuthorityInstanceID: e.instanceID, AuthorityEpoch: e.epoch,
		PolicyRevision: e.policyRevision}
	for _, rsv := range e.reservations {
		if rsv.Released || rsv.Fenced {
			continue
		}
		snap.Reservations = append(snap.Reservations, SnapshotEntry{
			ID: rsv.ID, Epoch: rsv.Epoch, PolicyRevision: rsv.PolicyRevision,
			Identity:   rsv.Identity,
			AcquiredAt: rsv.AcquiredAt, LeaseDeadline: rsv.LeaseDeadline,
			Dispatched: true, Outcome: rsv.Outcome,
		})
	}
	for _, q := range e.queues {
		for _, ent := range q {
			snap.Queued = append(snap.Queued, SnapshotQueueEntry{
				Token: ent.Token, Identity: ent.Identity,
				EnqueuedAt: ent.EnqueuedAt,
			})
		}
	}
	return snap
}

// ReconcileReport describes what one Reconcile call recorded. Nothing is
// released: Confirmed permits stay live, Retained permits stay held under
// conservative accounting until their owners settle them.
type ReconcileReport struct {
	// Confirmed counts restored reservations the worker still holds.
	Confirmed int `json:"confirmed"`
	// Retained counts restored reservations the worker did not confirm
	// that the authority keeps holding (conservative accounting).
	Retained int `json:"retained"`
	// Uncertain counts retained reservations whose lease already
	// expired: the outcome is unknown (the worker may have finished
	// without settling) and the slot is still held. Partial recovery
	// is distinguished from full recovery by Retained+Uncertain > 0.
	Uncertain int `json:"uncertain"`
	// Epoch is the authority epoch at reconcile time.
	Epoch uint64 `json:"epoch"`
	// ReconciledAt is the wall time the gate was lowered.
	ReconciledAt time.Time `json:"reconciled_at"`
}

// freshInstanceID mints a unique authority instance identity for this
// process lifetime. Stdlib-only; no wall-clock dependence beyond the clock.
func freshInstanceID(now func() time.Time) string {
	n := atomic.AddUint64(&instanceSeq, 1)
	return fmt.Sprintf("auth-%d-%d", now().UnixNano(), n)
}

// adoptSnapshotLocked reconstructs live state from a snapshot under the
// single engine state boundary: the caller holds mu (ledger replay) or has
// exclusive access (construction in Restore). Reservations keep their
// granting epochs and policy revisions verbatim; expired leases hold their
// slot as uncertain; the fail-closed gate rises when live state exists.
// It installs the snapshot's policy revision but never touches the
// authority epoch or instance: the caller fences those before calling.
func (e *Engine) adoptSnapshotLocked(snap Snapshot, t time.Time) (RestoreReport, error) {
	var rep RestoreReport
	snapEpoch := snap.Epoch
	if snap.AuthorityEpoch > snapEpoch {
		snapEpoch = snap.AuthorityEpoch
	}
	snapPolicy := snap.PolicyRevision
	if snapPolicy == 0 {
		// Pre-slice snapshots carry only the epoch: the single legacy
		// generation played both roles, so adopt it as the policy.
		snapPolicy = snapEpoch
		if snapPolicy == 0 {
			snapPolicy = 1
		}
	}
	e.policyRevision = snapPolicy
	for _, se := range snap.Reservations {
		if se.Outcome != "" {
			rep.Dropped++
			continue
		}
		if err := se.Identity.Validate(); err != nil {
			return RestoreReport{}, fmt.Errorf("snapshot contains invalid live reservation identity: %w", err)
		}
		if se.Identity.IdempotencyKey != "" {
			if previous, found, matches := e.idempotency.lookup(&se.Identity); found {
				if !matches {
					return RestoreReport{}, fmt.Errorf("snapshot contains conflicting idempotency identity")
				}
				if previous.ReservationID != "" || previous.QueueToken != "" {
					return RestoreReport{}, fmt.Errorf("snapshot contains duplicate live idempotency tuple")
				}
			}
			if !e.idempotency.restoreReservation(&se.Identity, se.ID) {
				return RestoreReport{}, fmt.Errorf("snapshot contains conflicting idempotency identity")
			}
		}
		epoch := se.Epoch
		if epoch == 0 {
			epoch = snapEpoch
		}
		policy := se.PolicyRevision
		if policy == 0 {
			policy = se.Identity.PolicyGeneration
			if policy == 0 {
				policy = snapPolicy
			}
		}
		// Identity tags (including the opaque RuntimeGeneration) are
		// preserved verbatim: never rewritten, never compared.
		id := se.Identity
		rsv := &reservation{
			ID: se.ID, Epoch: epoch, PolicyRevision: policy,
			Identity: id, AcquiredAt: se.AcquiredAt, LeaseDeadline: se.LeaseDeadline,
		}
		if t.After(se.LeaseDeadline) {
			// Uncertain: may have been sent. Holds capacity until the
			// caller settles it explicitly; never auto-released.
			rsv.LeaseExpiredAt = t
			rep.Uncertain++
		} else {
			rep.Active++
		}
		e.takeLocked(&id)
		e.seq++
		e.reservations[se.ID] = rsv
	}
	for _, qe := range snap.Queued {
		// Preserve the queued identity verbatim (opaque runtime tag
		// included). Deadline-passed entries are dropped loudly.
		if qe.Identity.DeadlineUnixNano > 0 && t.UnixNano() >= qe.Identity.DeadlineUnixNano {
			rep.Dropped++
			continue
		}
		if err := qe.Identity.Validate(); err != nil {
			return RestoreReport{}, fmt.Errorf("snapshot contains invalid queued identity: %w", err)
		}
		tok := qe.Token
		if tok == "" {
			e.seq++
			tok = fmt.Sprintf("q-%d-%d", e.epoch, e.seq)
		}
		if _, duplicate := e.tickets[tok]; duplicate {
			return RestoreReport{}, fmt.Errorf("snapshot contains duplicate queue token")
		}
		if _, duplicate := e.attemptTickets.lookup(&qe.Identity); duplicate {
			return RestoreReport{}, fmt.Errorf("snapshot contains duplicate queued attempt")
		}
		if qe.Identity.IdempotencyKey != "" {
			if previous, found, matches := e.idempotency.lookup(&qe.Identity); found {
				if !matches {
					return RestoreReport{}, fmt.Errorf("snapshot contains conflicting idempotency identity")
				}
				if previous.ReservationID != "" || previous.QueueToken != "" {
					return RestoreReport{}, fmt.Errorf("snapshot contains duplicate live idempotency tuple")
				}
			}
			if !e.idempotency.restoreQueue(&qe.Identity, tok) {
				return RestoreReport{}, fmt.Errorf("snapshot contains conflicting idempotency identity")
			}
		}
		enqueuedAt := qe.EnqueuedAt
		if enqueuedAt.IsZero() {
			enqueuedAt = t
		}
		e.seq++
		ent := &queuedEntry{
			Token: tok, Identity: qe.Identity,
			Worker:     qe.Identity.effectiveWorker(),
			EnqueuedAt: enqueuedAt, EnqueueSeq: e.seq,
			LeaseTTL: DefaultLeaseTTL, notify: make(chan struct{}),
		}
		e.queues[qe.Identity.ProviderID] = append(
			e.queues[qe.Identity.ProviderID], ent)
		e.tickets[tok] = ent
		if !e.attemptTickets.restore(&ent.Identity, tok) {
			return RestoreReport{}, fmt.Errorf("snapshot contains duplicate queued attempt")
		}
		rep.Requeued++
	}
	if rep.Active+rep.Uncertain > 0 {
		e.recoveryPending = true
	}
	return rep, nil
}

// Restore adopts a snapshot after restart at a NEW authority epoch (which
// must exceed the snapshot's authority epoch, fencing the replaced
// authority instance). Classification:
//
//   - queued entries with live deadlines  -> requeued (not-dispatched)
//   - admitted with live lease            -> active
//   - admitted with expired lease         -> uncertain (still holds a slot;
//     expiry never implies NOT_SENT)
//   - settled (outcome present)           -> dropped
//   - queued with passed client deadline  -> dropped
//
// Invariants (GO-DISC-04):
//   - Per-reservation granting epochs, policy revisions, and identity tags
//     are restored VERBATIM — never rewritten to the new epoch. The valid
//     owner releases/renews with the epoch it was granted.
//   - Uncertain permits are never auto-released; they hold capacity until
//     explicitly settled.
//   - If any live reservation is restored, the fail-closed recovery gate
//     is raised: new grants fail with RECOVERY_PENDING until Reconcile.
//     A snapshot with no live state restores without the gate.
func Restore(cfg Config, now func() time.Time, snap Snapshot, newEpoch uint64) (*Engine, RestoreReport, *WireError) {
	if now == nil {
		now = time.Now
	}
	snapEpoch := snap.Epoch
	if snap.AuthorityEpoch > snapEpoch {
		snapEpoch = snap.AuthorityEpoch
	}
	if newEpoch <= snapEpoch {
		return nil, RestoreReport{}, &WireError{Code: ErrStaleEpoch, Reason: "recovery epoch must exceed snapshot epoch"}
	}
	e := NewEngine(cfg, now)
	// Fence the replaced instance: fresh identity, new epoch, snapshot policy.
	if cfg.AuthorityInstanceID == "" {
		e.instanceID = freshInstanceID(now)
	}
	e.epoch = newEpoch
	rep, err := e.adoptSnapshotLocked(snap, now())
	if err != nil {
		return nil, RestoreReport{}, &WireError{
			Code: ErrInvalidRequest, Reason: "snapshot contains invalid queued state",
		}
	}
	rep.Epoch = newEpoch
	return e, rep, nil
}

// Reconcile records the authoritative worker's live set and lowers the
// fail-closed recovery gate. workerLiveIDs are the reservation_ids the
// worker confirms as still live (dispatched and unsettled).
//
//   - Every restored, unreleased, unfenced reservation confirmed by the
//     worker is counted as Confirmed.
//   - Every other such reservation is counted as Retained: it keeps
//     holding capacity under conservative accounting until its owner
//     settles it. Nothing is auto-released, ever.
//   - The admission recovery gate lowers only when NO reservation
//     remains retained. A retained (unconfirmed) reservation is an
//     unresolved liability whose completion is unknown, so the
//     authority keeps refusing new grants until it is settled or
//     fenced. This matches the gateway readiness view, which treats
//     retained or uncertain reservations as blocking.
//
// Reconciling an engine with no raised gate is a no-op success.
func (e *Engine) Reconcile(workerLiveIDs []string) (ReconcileReport, *WireError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	live := make(map[string]struct{}, len(workerLiveIDs))
	for _, id := range workerLiveIDs {
		if id == "" || len(id) > MaxIDLength {
			return ReconcileReport{}, &WireError{Code: ErrInvalidRequest, Reason: "bad reservation id in reconcile set"}
		}
		live[id] = struct{}{}
	}
	var rep ReconcileReport
	rep.Epoch = e.epoch
	now := e.now()
	for id, rsv := range e.reservations {
		if rsv.Released || rsv.Fenced {
			continue
		}
		if _, ok := live[id]; ok {
			rep.Confirmed++
			continue
		}
		if !rsv.LeaseExpiredAt.IsZero() || now.After(rsv.LeaseDeadline) {
			rep.Uncertain++
		}
		rep.Retained++
	}
	// C-3: the admission recovery gate lowers ONLY when the
	// outstanding-liability state meets the policy for resuming
	// service. A retained reservation is an unresolved liability: the
	// worker did not confirm it, so its completion is UNKNOWN and it
	// may still hold a physical permit.
	//
	// The gateway's readiness checker already treats retained or
	// uncertain reservations as blocking. Lowering the engine's gate
	// here would let the sidecar admit new work into unused capacity
	// while readiness reports 503 — a contradiction between the two
	// views of the same authority. Fail closed instead: the gate stays
	// raised until every retained liability is settled or fenced.
	//
	// Nothing is auto-released, ever: the retained reservations keep
	// holding their capacity until their owner settles them.
	e.recoveryPending = rep.Retained > 0
	rep.ReconciledAt = e.now()
	return rep, nil
}
