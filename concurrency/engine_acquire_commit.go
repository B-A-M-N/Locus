package concurrency

import (
	"fmt"
	"time"
)

// Acquire commit helpers. The caller holds Engine.mu and has already made the
// admission or queue vote; these methods persist the chosen transition before
// applying its in-memory liability.

func (e *Engine) commitReservationLocked(id RequestIdentity, now time.Time,
	leaseTTL time.Duration, op *opCommit) AcquireResult {
	e.seq++
	reservationID := fmt.Sprintf("rsv-%d-%d", e.epoch, e.seq)
	rsv := &reservation{
		ID: reservationID, Epoch: e.epoch, PolicyRevision: e.policyRevision,
		Identity: id, AcquiredAt: now, LeaseDeadline: now.Add(leaseTTL),
	}
	// Durability first: the grant is reported only after it is fsync'd.
	record := admitLedgerRecord(rsv)
	e.stampOpLocked(&record, op, OpStatusGranted)
	record.OpLeaseDeadlineUnixNano = rsv.LeaseDeadline.UnixNano()
	record.OpPolicyRevision = rsv.PolicyRevision
	if err := e.walLocked(record); err != nil {
		e.metrics.totalRejected++
		return AcquireResult{Decision: "rejected", Reason: ErrRecoveryPending}
	}
	e.takeLocked(&id)
	e.reservations[reservationID] = rsv
	// Every admitted reservation owes a terminal settlement and its journal
	// reserve slot is held before the admission is acknowledged.
	e.opSettlementOutstanding++
	e.idempotency.bindReservation(&id, reservationID)
	e.metrics.totalAcquired++
	return AcquireResult{
		Decision: "admitted", ReservationID: reservationID,
		Epoch: e.epoch, AcquiredAt: now, LeaseDeadline: rsv.LeaseDeadline,
		PolicyRevision: e.policyRevision, AuthorityInstanceID: e.instanceID,
		Reason: "admitted", RetrySlot: id.AttemptKind == AttemptRetry,
	}
}

func (e *Engine) commitQueueLocked(id RequestIdentity, now time.Time,
	leaseTTL time.Duration, reason string, op *opCommit) AcquireResult {
	queue := e.queues[id.ProviderID]
	e.seq++
	token := fmt.Sprintf("q-%d-%d", e.epoch, e.seq)
	entry := &queuedEntry{
		Token: token, Identity: id, Worker: id.effectiveWorker(),
		EnqueuedAt: now, EnqueueSeq: e.seq, LeaseTTL: leaseTTL,
		notify: make(chan struct{}),
	}
	// Durability first: the ticket is reported only after it is fsync'd.
	record := enqueueLedgerRecord(entry)
	e.stampOpLocked(&record, op, OpStatusGranted)
	record.OpQueuePosition = len(queue)
	record.OpPolicyRevision = e.policyRevision
	if err := e.walLocked(record); err != nil {
		e.metrics.totalRejected++
		return AcquireResult{Decision: "rejected", Reason: ErrRecoveryPending}
	}
	e.queues[id.ProviderID] = append(queue, entry)
	e.tickets[token] = entry
	e.attemptTickets.bind(&id, token)
	// A queued ticket owes a terminal settlement (promotion, cancel, or
	// expiry), so reserve its settlement slot before acknowledging it.
	e.opSettlementOutstanding++
	e.idempotency.bindQueue(&id, token)
	e.metrics.totalQueued++
	return AcquireResult{
		Decision: "queued", QueueToken: token, Ticket: ticketOf(entry),
		QueuePosition: len(e.queues[id.ProviderID]) - 1,
		Epoch:         e.epoch, Reason: reason,
	}
}
