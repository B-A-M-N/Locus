package concurrency

// Authority-control and drain lifecycle operations.
// Engine.mu remains the single state lock and WAL owner for these methods.

// SetDrain enables/disables drain. Enabling rejects all new acquisitions
// fail-closed; queued entries are left for CancelPending or expiry (never
// silently promoted while draining — promotion checks fitsLocked, which
// rejects under drain).
func (e *Engine) SetDrain(draining bool, message string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.drain = draining
	e.drainMsg = sanitizeReason(message)
	if len(message) > MaxDrainMessageLength {
		e.drainMsg = sanitizeReason(message[:MaxDrainMessageLength])
	}
}

// IsDraining reports drain state.
func (e *Engine) IsDraining() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.drain
}

// UpdateGeneration is the legacy combined fence: it advances BOTH the
// authority epoch (fencing old reservations) and the policy revision.
// It is preserved for wire compatibility (OpUpdateGen). New code should use
// PublishPolicy for policy-only changes and RecoverAuthority for epoch-only
// authority recovery.
func (e *Engine) UpdateGeneration(gen uint64) (invalidated int, werr *WireError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if gen <= e.epoch || gen <= e.policyRevision {
		return 0, &WireError{Code: ErrStaleEpoch, Reason: "generation must increase"}
	}
	// Durability first: replay fences and drops identically.
	if err := e.walLocked(generationLedgerRecord(gen, gen)); err != nil {
		return 0, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
	}
	e.epoch = gen
	e.policyRevision = gen
	for _, rsv := range e.reservations {
		if !rsv.Released && !rsv.Fenced {
			rsv.Fenced = true
			rsv.FencedBy = gen
			invalidated++
		}
	}
	// Expire due tickets before dropping those invalidated by the new policy.
	e.sweepLocked(e.now())
	// Queued entries from the old policy can never be promoted
	// (fitsLocked rejects stale policy generations), so drop them loudly
	// rather than stranding callers. Drops are tombstoned (STALE_GENERATION)
	// and wake any WaitGrant waiters with EXPIRED. RuntimeGeneration is
	// opaque and plays no part in this decision.
	for prov, q := range e.queues {
		// Snapshot: dropPolicyLocked mutates the partition.
		for _, ent := range append([]*queuedEntry(nil), q...) {
			if ent.Identity.PolicyGeneration != gen {
				e.dropPolicyLocked(prov, ent)
				invalidated++
			}
		}
	}
	return invalidated, nil
}

// RecoverAuthority fences the old authority epoch: the epoch jumps to
// newEpoch and every unreleased, unfenced reservation from an older epoch
// rejects further mutation with STALE_EPOCH (typed conflict; capacity is
// untouched, never silently dropped). The policy revision is unchanged,
// so policy-stamped callers are unaffected. Epochs must increase
// monotonically.
func (e *Engine) RecoverAuthority(newEpoch uint64) (invalidated int, werr *WireError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if newEpoch <= e.epoch {
		return 0, &WireError{Code: ErrStaleEpoch, Reason: "authority epoch must increase"}
	}
	// Durability first: replay fences the same reservations.
	if err := e.walLocked(authorityLedgerRecord(e.instanceID, newEpoch)); err != nil {
		return 0, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
	}
	e.epoch = newEpoch
	for _, rsv := range e.reservations {
		if !rsv.Released && !rsv.Fenced {
			rsv.Fenced = true
			rsv.FencedBy = newEpoch
			invalidated++
		}
	}
	// Queued entries carry no authority epoch (only policy stamps), and
	// the policy is unchanged, so they stay queued and promotable.
	return invalidated, nil
}
