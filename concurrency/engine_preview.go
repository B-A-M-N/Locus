package concurrency

import "time"

// previewAcquireLocked computes the read-only admission vote. The caller holds
// Engine.mu and has validated id. It never sweeps expiry or mutates admission,
// queue, idempotency, reservation, or ticket state.
func (e *Engine) previewAcquireLocked(id *RequestIdentity, now time.Time) (result AcquireResult) {
	// Bind every advisory result to the policy revision that was installed
	// while Engine.mu was held. Preview responses need this evidence so a
	// caller can distinguish a valid vote from a stale or malformed reply.
	defer func() {
		if result.Epoch == 0 {
			result.Epoch = e.epoch
		}
		result.PolicyRevision = e.policyRevision
	}()
	if id.DeadlineUnixNano > 0 {
		if now.UnixNano() >= id.DeadlineUnixNano {
			return AcquireResult{Decision: "rejected", Reason: ErrDeadlineExceeded}
		}
		if time.Unix(0, id.DeadlineUnixNano).Sub(now) > e.cfg.MaxDeadlineAhead {
			return AcquireResult{Decision: "rejected", Reason: ErrInvalidRequest + ": deadline too far ahead"}
		}
	}

	// Read-only idempotency replay mirrors Acquire: terminal attempts reject,
	// live reservations admit, and live tickets remain queued.
	if id.IdempotencyKey != "" {
		if rec, found, matches := e.idempotency.lookup(id); found {
			if !matches {
				return AcquireResult{Decision: "rejected", Reason: ErrInvalidRequest + ": idempotency key reuse with different request"}
			}
			if rec.Terminal != "" {
				return AcquireResult{Decision: "rejected", Reason: "duplicate: attempt already " + rec.Terminal}
			}
			if rec.ReservationID != "" {
				if rsv, ok := e.reservations[rec.ReservationID]; ok && !rsv.Released && !rsv.Fenced {
					return AcquireResult{Decision: "admitted", Epoch: rsv.Epoch,
						PolicyRevision: rsv.PolicyRevision,
						Reason:         "idempotent-replay", RetrySlot: rsv.Identity.AttemptKind == AttemptRetry}
				}
			}
			if rec.QueueToken != "" {
				if _, ok := e.tickets[rec.QueueToken]; ok {
					return AcquireResult{Decision: "queued",
						Epoch: e.epoch, Reason: "duplicate-ticket"}
				}
			}
		}
	}

	// A live ticket for this bound attempt votes queued with its logical
	// position, skipping expired entries without sweeping them.
	if token, ok := e.attemptTickets.lookup(id); ok {
		if ent, ok := e.tickets[token]; ok {
			live := 0
			for _, cur := range e.queues[ent.Identity.ProviderID] {
				if cur.Identity.DeadlineUnixNano > 0 && now.UnixNano() >= cur.Identity.DeadlineUnixNano {
					continue
				}
				if cur == ent {
					break
				}
				live++
			}
			return AcquireResult{Decision: "queued", QueuePosition: live,
				Epoch: e.epoch, Reason: "duplicate-ticket"}
		}
	}

	ok, reason := e.fitsLocked(id)
	if ok {
		return AcquireResult{Decision: "admitted", Epoch: e.epoch,
			Reason: "admitted", RetrySlot: id.AttemptKind == AttemptRetry}
	}
	// Queue only when capacity or reserve—not another policy—blocks dispatch.
	if reason != ErrCapacity && reason != ErrReserve {
		return AcquireResult{Decision: "rejected", Reason: reason}
	}
	availability := e.queueAdmissionLocked(id, now)
	if !availability.allowed {
		return AcquireResult{Decision: "rejected", Reason: availability.reason}
	}
	return AcquireResult{Decision: "queued", QueuePosition: availability.position,
		Epoch: e.epoch, Reason: reason}
}
