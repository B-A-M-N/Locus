package concurrency

// Ledger record application and operation-journal reconstruction during
// startup replay. Callers hold Engine.mu; the replay owner does not add a
// second state boundary or write to the ledger.

import (
	"fmt"
	"time"
)

// applyRecordLocked re-applies one replayed record under the engine lock.
// Unknown kinds and history violations are hard errors (fail-closed);
// benign no-ops (a release for an already-settled reservation) skip.
func (e *Engine) applyRecordLocked(rec *LedgerRecord, t time.Time) error {
	switch rec.Kind {
	case LedgerKindGenesis:
		if rec.InstanceID != "" {
			e.instanceID = rec.InstanceID
		}
		if rec.Epoch != 0 {
			e.epoch = rec.Epoch
		}
		if rec.Policy != nil {
			e.installPolicyImageLocked(*rec.Policy, rec.Revision)
		} else if rec.Revision != 0 {
			e.policyRevision = rec.Revision
		}
		return nil
	case LedgerKindBaseline:
		if rec.Snapshot == nil {
			return fmt.Errorf("ledger: baseline without snapshot")
		}
		snap := *rec.Snapshot
		snapEpoch := snap.Epoch
		if snap.AuthorityEpoch > snapEpoch {
			snapEpoch = snap.AuthorityEpoch
		}
		if rec.NewEpoch <= snapEpoch {
			return fmt.Errorf("ledger: baseline epoch %d does not exceed snapshot epoch %d", rec.NewEpoch, snapEpoch)
		}
		e.instanceID = freshInstanceID(e.now)
		e.epoch = rec.NewEpoch
		if _, err := e.adoptSnapshotLocked(snap, t); err != nil {
			return fmt.Errorf("ledger: invalid baseline snapshot: %w", err)
		}
		return nil
	case LedgerKindAdmit, LedgerKindPromote:
		if rec.ReservationID == "" || rec.Identity == nil {
			return fmt.Errorf("ledger: %s without reservation", rec.Kind)
		}
		if _, dup := e.reservations[rec.ReservationID]; dup {
			return fmt.Errorf("ledger: duplicate reservation %q", rec.ReservationID)
		}
		ident := *rec.Identity
		if verr := ident.Validate(); verr != nil {
			return fmt.Errorf("ledger: bad %s identity: %v", rec.Kind, verr)
		}
		acq := t
		if rec.AcquiredAtUnixNano != 0 {
			acq = time.Unix(0, rec.AcquiredAtUnixNano)
		}
		dl := acq.Add(DefaultLeaseTTL)
		if rec.LeaseDeadlineUnixNano != 0 {
			dl = time.Unix(0, rec.LeaseDeadlineUnixNano)
		}
		if rec.Kind == LedgerKindPromote && rec.QueueToken != "" {
			if ent, present := e.tickets[rec.QueueToken]; present {
				q := e.queues[ent.Identity.ProviderID]
				for i, cur := range q {
					if cur == ent {
						e.queues[ent.Identity.ProviderID] = append(q[:i], q[i+1:]...)
						break
					}
				}
				if len(e.queues[ent.Identity.ProviderID]) == 0 {
					delete(e.queues, ent.Identity.ProviderID)
				}
				delete(e.tickets, ent.Token)
				e.attemptTickets.remove(&ent.Identity, ent.Token)
				if !ent.done {
					ent.done = true
					if ent.notify != nil {
						close(ent.notify)
					}
				}
			}
		}
		e.takeLocked(&ident)
		rsv := &reservation{
			ID: rec.ReservationID, Epoch: rec.Epoch, PolicyRevision: rec.Revision,
			Identity: ident, AcquiredAt: acq, LeaseDeadline: dl, Ticket: rec.QueueToken,
		}
		e.reservations[rec.ReservationID] = rsv
		if rec.Kind == LedgerKindPromote && rec.QueueToken != "" {
			e.grants[rec.QueueToken] = &grantRecord{
				Ticket: QueueTicket{
					Token: rec.QueueToken, LogicalRequestID: ident.LogicalRequestID,
					AttemptID: ident.AttemptID, Worker: ident.effectiveWorker(),
					ProviderID: ident.ProviderID,
				},
				ReservationID: rec.ReservationID, Worker: ident.effectiveWorker(),
				Epoch: rec.Epoch, PolicyRevision: rec.Revision,
				GrantedAt: acq, Status: GrantGranted,
			}
		}
		if ident.IdempotencyKey != "" {
			if !e.idempotency.restoreReservation(&ident, rec.ReservationID) {
				return fmt.Errorf("ledger: idempotency fingerprint change for %q", rec.ReservationID)
			}
		}
		e.metrics.totalAcquired++
		return nil
	case LedgerKindEnqueue:
		if rec.QueueToken == "" || rec.Identity == nil {
			return fmt.Errorf("ledger: enqueue without token")
		}
		if _, dup := e.tickets[rec.QueueToken]; dup {
			return fmt.Errorf("ledger: duplicate queue token %q", rec.QueueToken)
		}
		ident := *rec.Identity
		if verr := ident.Validate(); verr != nil {
			return fmt.Errorf("ledger: bad enqueue identity: %v", verr)
		}
		enq := t
		if rec.EnqueuedAtUnixNano != 0 {
			enq = time.Unix(0, rec.EnqueuedAtUnixNano)
		}
		ttl := DefaultLeaseTTL
		if rec.LeaseTTLNs > 0 {
			ttl = time.Duration(rec.LeaseTTLNs)
		}
		e.seq++
		ent := &queuedEntry{
			Token: rec.QueueToken, Identity: ident, Worker: ident.effectiveWorker(),
			EnqueuedAt: enq, EnqueueSeq: e.seq, LeaseTTL: ttl,
			notify: make(chan struct{}),
		}
		e.queues[ident.ProviderID] = append(e.queues[ident.ProviderID], ent)
		e.tickets[rec.QueueToken] = ent
		if !e.attemptTickets.restore(&ident, rec.QueueToken) {
			return fmt.Errorf("ledger: duplicate queued attempt for queue %q", rec.QueueToken)
		}
		if ident.IdempotencyKey != "" {
			if !e.idempotency.restoreQueue(&ident, rec.QueueToken) {
				return fmt.Errorf("ledger: idempotency fingerprint change for queue %q", rec.QueueToken)
			}
		}
		e.metrics.totalQueued++
		return nil
	case LedgerKindRelease:
		rsv, found := e.reservations[rec.ReservationID]
		if !found || rsv.Released || rsv.Fenced {
			return nil
		}
		if rec.Epoch != rsv.Epoch {
			return fmt.Errorf("ledger: release epoch mismatch for %q", rec.ReservationID)
		}
		if !validOutcome(rec.Outcome) {
			return fmt.Errorf("ledger: bad release outcome for %q", rec.ReservationID)
		}
		rsv.Released = true
		rsv.Outcome = rec.Outcome
		// Replay marks the attempt terminal exactly like the live path,
		// so a post-restart replay of the settled attempt observes the
		// terminal duplicate instead of a fresh admission.
		e.idempotency.markTerminal(&rsv.Identity, "settled")
		e.giveBackLocked(rsv)
		if rsv.Ticket != "" {
			if g, found := e.grants[rsv.Ticket]; found && g.Status == GrantGranted {
				g.Settled = true
				g.TerminalAt = t
			}
		}
		// No promotion on replay: the promotion (if any) has its own
		// record later in the file; absence means it never committed.
		return nil
	case LedgerKindCancel:
		toks := rec.QueueTokens
		if len(toks) == 0 && rec.QueueToken != "" {
			toks = []string{rec.QueueToken}
		}
		status := rec.CancelStatus
		if status == "" {
			status = GrantCancelled
		}
		reason := rec.CancelReason
		if reason == "" {
			reason = "cancelled"
		}
		for _, tok := range toks {
			if ent, present := e.tickets[tok]; present {
				e.terminateTicketLocked(ent.Identity.ProviderID, ent, status, reason)
			}
		}
		return nil
	case LedgerKindPolicy:
		if rec.Policy == nil {
			return fmt.Errorf("ledger: policy without snapshot")
		}
		if rec.Revision <= e.policyRevision {
			return fmt.Errorf("ledger: policy revision %d does not advance %d", rec.Revision, e.policyRevision)
		}
		e.installPolicyImageLocked(*rec.Policy, rec.Revision)
		e.sweepLocked(t)
		for prov, q := range e.queues {
			for _, ent := range append([]*queuedEntry(nil), q...) {
				if ent.Identity.PolicyGeneration != rec.Revision {
					e.dropPolicyLocked(prov, ent)
				}
			}
		}
		return nil
	case LedgerKindAuthority:
		if rec.Epoch <= e.epoch {
			return fmt.Errorf("ledger: authority epoch %d does not advance %d", rec.Epoch, e.epoch)
		}
		e.epoch = rec.Epoch
		for _, rsv := range e.reservations {
			if !rsv.Released && !rsv.Fenced {
				rsv.Fenced = true
				rsv.FencedBy = rec.Epoch
			}
		}
		return nil
	case LedgerKindGen:
		if rec.Epoch <= e.epoch {
			return fmt.Errorf("ledger: generation epoch %d does not advance %d", rec.Epoch, e.epoch)
		}
		if rec.Revision <= e.policyRevision {
			return fmt.Errorf("ledger: generation revision %d does not advance %d", rec.Revision, e.policyRevision)
		}
		e.epoch = rec.Epoch
		e.policyRevision = rec.Revision
		for _, rsv := range e.reservations {
			if !rsv.Released && !rsv.Fenced {
				rsv.Fenced = true
				rsv.FencedBy = rec.Epoch
			}
		}
		e.sweepLocked(t)
		for prov, q := range e.queues {
			for _, ent := range append([]*queuedEntry(nil), q...) {
				if ent.Identity.PolicyGeneration != rec.Revision {
					e.dropPolicyLocked(prov, ent)
				}
			}
		}
		return nil
	case LedgerKindOp:
		// Standalone op outcome (rejection, pure validation, or a
		// WaitGrant verdict whose promotion belongs to the ticket
		// lifecycle): no physical transition to re-apply. The wrapper
		// rebuilds the journal entry from the op fields.
		return nil
	case LedgerKindRenew:
		rsv, found := e.reservations[rec.ReservationID]
		if !found || rsv.Released || rsv.Fenced {
			return nil
		}
		if rec.Epoch != rsv.Epoch {
			return fmt.Errorf("ledger: renew epoch mismatch for %q", rec.ReservationID)
		}
		if rec.NewDeadlineUnixNano == 0 {
			return fmt.Errorf("ledger: renew without deadline for %q", rec.ReservationID)
		}
		rsv.LeaseDeadline = time.Unix(0, rec.NewDeadlineUnixNano)
		return nil
	default:
		return fmt.Errorf("ledger: unknown record kind %q", rec.Kind)
	}
}

// installPolicyImageLocked installs a full limits snapshot wholesale: every
// enforced limit moves, the revision advances, and the fingerprint is
// recomputed from the image. Queued/policy drops are the caller's job
// (ActivatePolicy tail, or replay's drop loop above).
func (e *Engine) installPolicyImageLocked(p PolicySnapshot, revision uint64) {
	e.cfg.GatewayCapacity = p.GatewayCapacity
	e.cfg.ForegroundReserve = p.ForegroundReserve
	e.cfg.ProviderCaps = p.ProviderCaps
	e.cfg.AccountCaps = p.AccountCaps
	e.cfg.ModelCaps = p.ModelCaps
	e.cfg.CredentialCaps = p.CredentialCaps
	e.cfg.TargetCaps = p.TargetCaps
	e.cfg.ClientCaps = p.ClientCaps
	e.cfg.DefaultProviderCap = p.DefaultProviderCap
	e.cfg.DefaultModelCap = p.DefaultModelCap
	e.cfg.DefaultCredentialCap = p.DefaultCredentialCap
	e.cfg.DefaultClientCap = p.DefaultClientCap
	e.cfg.MaxQueueDepth = p.MaxQueueDepth
	e.cfg.PerClientQueueLimit = p.PerClientQueueLimit
	e.cfg.MaxQueuedTotal = p.MaxQueuedTotal
	e.cfg.MaxPartitions = p.MaxPartitions
	e.cfg.AgingStep = p.AgingStep
	e.cfg.TombstoneTTL = p.TombstoneTTL
	e.cfg.RetryPercent = p.RetryPercent
	e.cfg.RetryMinFloor = p.RetryMinFloor
	e.cfg.MaxDeadlineAhead = p.MaxDeadlineAhead
	e.policyRevision = revision
	e.policyFingerprint = PolicyFingerprint(p)
}

// applyLedgerLocked re-applies one replayed record under the engine lock
// and rebuilds the op journal entry it carries (if any). Physical state
// is rebuilt first so resolve paths recheck live backing exactly as
// they do for in-memory journals.
func (e *Engine) applyLedgerLocked(rec *LedgerRecord, t time.Time) error {
	if err := e.applyRecordLocked(rec, t); err != nil {
		return err
	}
	e.rebuildOpLocked(rec, t)
	return nil
}

// rebuildOpLocked reconstructs one op journal entry from a replayed WAL
// record carrying op identity. First-wins: a duplicate op frame keeps
// the earliest rebuild. Unknown op types are dropped (never crash
// replay on evidence the engine cannot interpret — the retry then
// re-derives safely via attempt identity, exactly as if the entry had
// compacted).
func (e *Engine) rebuildOpLocked(rec *LedgerRecord, t time.Time) {
	if rec.OpID == "" || rec.OpType == "" {
		return
	}
	if _, ok := e.opLog[rec.OpID]; ok {
		return
	}
	// Replay respects the SAME retention rules as live execution.
	// A terminal record older than the replay window whose capacity is
	// provably released is dead evidence: live execution would have
	// compacted it, so replay must not resurrect it. Live and
	// uncertain evidence is always retained.
	if e.opRecordIsDeadLocked(rec, t) {
		return
	}
	stored := rec.OpStoredAtUnixNano
	if stored == 0 {
		stored = t.UnixNano()
	}
	out := &opRecord{
		Op: rec.OpType, Fingerprint: rec.OpFingerprint,
		Status: rec.OpStatus, Code: rec.OpCode, Reason: rec.OpReason,
		Removed: rec.OpRemoved, Dropped: rec.OpDropped,
		StoredAtUnixNano: stored,
		ReservationID:    rec.ReservationID, Epoch: rec.Epoch,
		QueueToken: rec.QueueToken, QueuePosition: rec.OpQueuePosition,
		PolicyRevision: rec.OpPolicyRevision, PolicyFP: rec.OpPolicyFP,
		Violations: rec.OpViolations,
	}
	if rec.OpLeaseDeadlineUnixNano != 0 {
		out.LeaseDeadlineUnixNano = rec.OpLeaseDeadlineUnixNano
	} else if rec.LeaseDeadlineUnixNano != 0 {
		out.LeaseDeadlineUnixNano = rec.LeaseDeadlineUnixNano
	}
	switch rec.OpType {
	case OpAcquire:
		out.Acquire = rebuildAcquireResult(rec, e.instanceID)
	case OpWaitGrant:
		out.Grant = rebuildGrantResult(rec)
	case OpPreparePolicy:
		out.PrepareFP = rec.OpPolicyFP
	case OpActivatePolicy:
		out.Activate = PolicyResult{
			Revision: rec.OpPolicyRevision, Fingerprint: rec.OpPolicyFP,
			Dropped: rec.OpDropped, Violations: rec.OpViolations,
		}
	case OpRelease, OpCancelPending:
		// Handle + status fields above are the whole record.
	default:
		return
	}
	e.opLog[rec.OpID] = out
}

// opRecordIsDeadLocked reports whether a replayed op record is dead
// evidence that live execution would have compacted: a terminal
// outcome older than the replay window whose capacity is provably
// released.
//
// Live and uncertain capacity is NEVER dead: an operation backed by a
// live reservation, a live queue ticket, or an unsettled grant must
// stay resolvable, or a replayed op ID could not be answered.
func (e *Engine) opRecordIsDeadLocked(rec *LedgerRecord, t time.Time) bool {
	if rec.OpStatus == OpStatusGranted {
		// Holds live capacity (or may): never dead.
		return false
	}
	stored := rec.OpStoredAtUnixNano
	if stored == 0 {
		stored = t.UnixNano()
	}
	if stored > t.UnixNano()-int64(opReplayWindow) {
		// Inside the replay window: retained.
		return false
	}
	// Terminal and old. It is dead only when it backs no live
	// capacity. A settlement op naming a live reservation is live
	// evidence (the reservation may still be held).
	if rec.ReservationID != "" {
		if rsv, ok := e.reservations[rec.ReservationID]; ok && !rsv.Released && !rsv.Fenced {
			return false
		}
	}
	if rec.QueueToken != "" {
		if _, ok := e.tickets[rec.QueueToken]; ok {
			return false
		}
		if g, ok := e.grants[rec.QueueToken]; ok && !g.Settled {
			return false
		}
	}
	return true
}

// liveOpEvidenceLocked counts the op journal entries that back live or
// uncertain capacity: a live reservation, a live queue ticket, or an
// unsettled grant. These entries are NEVER compacted, so their count
// is the hard floor on the journal size.
func (e *Engine) liveOpEvidenceLocked() int {
	n := 0
	for _, rec := range e.opLog {
		if rec == nil {
			continue
		}
		if rec.Status == OpStatusGranted {
			n++
			continue
		}
		live := false
		if rec.ReservationID != "" {
			if rsv, ok := e.reservations[rec.ReservationID]; ok && !rsv.Released && !rsv.Fenced {
				live = true
			}
		}
		if !live && rec.QueueToken != "" {
			if _, ok := e.tickets[rec.QueueToken]; ok {
				live = true
			} else if g, ok := e.grants[rec.QueueToken]; ok && !g.Settled {
				live = true
			}
		}
		if live {
			n++
		}
	}
	return n
}

// rebuildAcquireResult renders the canonical verdict for a replayed
// Acquire op. Verbatim fidelity is deliberately not preserved: resolve
// paths recheck live backing, and a post-restart grant is reported
// under the current authority identity (rotation is an expected,
// explicitly handled condition downstream).
func rebuildAcquireResult(rec *LedgerRecord, instanceID string) AcquireResult {
	switch rec.Kind {
	case LedgerKindAdmit:
		var acquired, deadline time.Time
		if rec.AcquiredAtUnixNano != 0 {
			acquired = time.Unix(0, rec.AcquiredAtUnixNano)
		}
		if rec.LeaseDeadlineUnixNano != 0 {
			deadline = time.Unix(0, rec.LeaseDeadlineUnixNano)
		}
		return AcquireResult{
			Decision: DecisionAdmitted, ReservationID: rec.ReservationID,
			Epoch: rec.Epoch, AcquiredAt: acquired, LeaseDeadline: deadline,
			PolicyRevision: rec.Revision, AuthorityInstanceID: instanceID,
			Reason: "admitted",
		}
	case LedgerKindEnqueue:
		return AcquireResult{
			Decision: DecisionQueued, QueueToken: rec.QueueToken,
			QueuePosition: rec.OpQueuePosition, Epoch: rec.Epoch,
			Reason: "queued",
		}
	default:
		return AcquireResult{Decision: "rejected", Reason: rec.OpReason}
	}
}

// rebuildGrantResult renders the canonical verdict for a replayed
// WaitGrant op. Terminal verdicts keep their exact decision
// (cancelled vs expired); live backing is always rechecked.
func rebuildGrantResult(rec *LedgerRecord) GrantResult {
	decision := rec.OpGrantDecision
	if decision == "" {
		if rec.OpStatus == OpStatusGranted {
			decision = GrantGranted
		} else if rec.OpStatus == OpStatusSettled {
			decision = GrantCancelled
		} else {
			decision = GrantPending
		}
	}
	var deadline time.Time
	if rec.OpLeaseDeadlineUnixNano != 0 {
		deadline = time.Unix(0, rec.OpLeaseDeadlineUnixNano)
	}
	return GrantResult{
		Decision: decision,
		Ticket: QueueTicket{
			Token: rec.QueueToken, LogicalRequestID: rec.LogicalRequestID,
		},
		ReservationID: rec.ReservationID, Epoch: rec.Epoch,
		LeaseDeadline: deadline, Reason: rec.OpReason,
		QueuePosition: rec.OpQueuePosition,
	}
}
