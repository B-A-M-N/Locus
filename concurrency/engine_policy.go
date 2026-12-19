package concurrency

// Policy installation transactions. The immutable image contract lives in
// engine_policy_image.go; Engine remains the sole installed-policy authority.

// PolicyResult is the outcome of an ActivatePolicy install.
type PolicyResult struct {
	// Revision is the new installed policy revision (expected+1).
	Revision uint64 `json:"revision"`
	// Fingerprint is the canonical hash of the installed snapshot.
	Fingerprint string `json:"fingerprint"`
	// Dropped counts queued entries stamped with an older policy that
	// could never promote under the new one (tombstoned loudly).
	Dropped int `json:"dropped"`
	// Violations is the fail-closed list for rejected snapshots.
	Violations []string `json:"violations,omitempty"`
}

// PreparePolicy validates a full limits snapshot without touching the
// installed policy: no limit moves, no revision advances, no queue entry
// drops, no capacity is consumed. It returns the snapshot's canonical
// fingerprint and the violation list; a non-empty violation list comes

// PreparePolicy validates a full limits snapshot without touching the
// installed policy: no limit moves, no revision advances, no queue entry
// drops, no capacity is consumed. It returns the snapshot's canonical
// fingerprint and the violation list; a non-empty violation list comes
// with an INVALID_REQUEST conflict and the active policy is untouched.
func (e *Engine) PreparePolicy(p PolicySnapshot) (fingerprint string, violations []string, werr *WireError) {
	fingerprint = PolicyFingerprint(p)
	if bad := ValidatePolicy(p); len(bad) > 0 {
		return fingerprint, bad, &WireError{Code: ErrInvalidRequest, Reason: "policy snapshot invalid: " + sanitizeReason(joinViolations(bad))}
	}
	return fingerprint, nil, nil
}

func joinViolations(bad []string) string {
	out := ""
	for i, v := range bad {
		if i > 0 {
			out += "; "
		}
		out += v
		if len(out) > MaxReasonLength-24 {
			out += "; ..."
			break
		}
	}
	return out
}

// ActivatePolicy atomically installs a validated limits snapshot with a
// compare-and-swap on the expected current policy revision:
//
//   - expectedRevision != installed revision: STALE_GENERATION conflict.
//     Nothing is validated, installed, dropped, or consumed.
//   - snapshot invalid: INVALID_REQUEST with the violation list. Nothing
//     is installed, dropped, or consumed; the revision is unchanged.
//   - match and valid: the limits install, the revision advances to
//     expected+1, and queued entries stamped with an older policy drop
//     loudly (they could never promote under the new policy).
//
// Existing reservations keep their epoch and release rights; the

// ActivatePolicy atomically installs a validated limits snapshot with a
// compare-and-swap on the expected current policy revision:
//
//   - expectedRevision != installed revision: STALE_GENERATION conflict.
//     Nothing is validated, installed, dropped, or consumed.
//   - snapshot invalid: INVALID_REQUEST with the violation list. Nothing
//     is installed, dropped, or consumed; the revision is unchanged.
//   - match and valid: the limits install, the revision advances to
//     expected+1, and queued entries stamped with an older policy drop
//     loudly (they could never promote under the new policy).
//
// Existing reservations keep their epoch and release rights; the
// authority epoch is untouched, so policy activation never fences.
func (e *Engine) ActivatePolicy(expectedRevision uint64, p PolicySnapshot) (PolicyResult, *WireError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.activatePolicyLocked(expectedRevision, p, nil)
}

// activatePolicyLocked is the ActivatePolicy transition. Callers hold mu.
// A non-nil op attaches the stable client operation to the install
// record (OpDropped names the tombstoned count, fixed before the

// activatePolicyLocked is the ActivatePolicy transition. Callers hold mu.
// A non-nil op attaches the stable client operation to the install
// record (OpDropped names the tombstoned count, fixed before the
// commit so replay drops exactly the same set).
func (e *Engine) activatePolicyLocked(expectedRevision uint64, p PolicySnapshot, op *opCommit) (PolicyResult, *WireError) {
	if expectedRevision != e.policyRevision {
		return PolicyResult{}, &WireError{Code: ErrStaleGeneration, Reason: "stale policy revision: present the installed revision"}
	}
	if bad := ValidatePolicy(p); len(bad) > 0 {
		return PolicyResult{Violations: bad}, &WireError{Code: ErrInvalidRequest, Reason: "policy snapshot invalid: " + sanitizeReason(joinViolations(bad))}
	}
	// Durability first: the install is reported only after the full image
	// is fsync'd, so a restart replays the same limits and revision.
	fp := PolicyFingerprint(p)
	e.sweepLocked(e.now())
	type policyVictim struct {
		prov string
		ent  *queuedEntry
	}
	victims := make([]policyVictim, 0)
	for prov, q := range e.queues {
		for _, ent := range q {
			if ent.Identity.PolicyGeneration != expectedRevision+1 {
				victims = append(victims, policyVictim{prov: prov, ent: ent})
			}
		}
	}
	policyRec := policyLedgerRecord(expectedRevision+1, p, fp)
	e.stampOpLocked(&policyRec, op, OpStatusSettled)
	policyRec.OpDropped = len(victims)
	policyRec.OpPolicyRevision = expectedRevision + 1
	policyRec.OpPolicyFP = fp
	if err := e.walLocked(policyRec); err != nil {
		return PolicyResult{}, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
	}
	e.cfg.GatewayCapacity = p.GatewayCapacity
	e.cfg.ForegroundReserve = p.ForegroundReserve
	e.cfg.MaxConcurrentBackground = p.MaxConcurrentBackground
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
	e.policyRevision = expectedRevision + 1
	e.policyFingerprint = fp
	for _, v := range victims {
		if _, ok := e.tickets[v.ent.Token]; ok {
			e.dropPolicyLocked(v.prov, v.ent)
		}
	}
	return PolicyResult{Revision: e.policyRevision, Fingerprint: e.policyFingerprint, Dropped: len(victims)}, nil
}

// PublishPolicy installs a new capacity-policy revision without touching
// the authority epoch: every existing reservation keeps its epoch and its
// release rights, and releases by valid owners keep settling. Only queued
// entries stamped with an older policy are dropped loudly (they could
// never promote under the new policy). Revisions must increase
// monotonically; a non-advancing install is rejected.
func (e *Engine) PublishPolicy(revision uint64) (dropped int, werr *WireError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if revision <= e.policyRevision {
		return 0, &WireError{Code: ErrStaleGeneration, Reason: "policy revision must increase"}
	}
	// Durability first: replay reinstalls the same limits and revision.
	snap := snapshotFromConfig(e.cfg)
	if err := e.walLocked(policyLedgerRecord(revision, snap, PolicyFingerprint(snap))); err != nil {
		return 0, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
	}
	e.policyRevision = revision
	// Sweep first so the drop loop sees healed ticket indexes.
	e.sweepLocked(e.now())
	for prov, q := range e.queues {
		// Snapshot: dropPolicyLocked mutates the partition.
		for _, ent := range append([]*queuedEntry(nil), q...) {
			if ent.Identity.PolicyGeneration != revision {
				e.dropPolicyLocked(prov, ent)
				dropped++
			}
		}
	}
	return dropped, nil
}

// RecoverAuthority fences the old authority epoch: the epoch jumps to
// newEpoch and every unreleased, unfenced reservation from an older epoch
// rejects further mutation with STALE_EPOCH (typed conflict; capacity is
// untouched, never silently dropped). The policy revision is unchanged,
// so policy-stamped callers are unaffected. Epochs must increase
