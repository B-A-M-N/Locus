package concurrency

import "time"

// Release settles one live reservation exactly once. The settlement WAL record
// is durable before counters, idempotency state, or queue grants are changed.
// It returns STALE_EPOCH for fenced reservations and never drops their slots.
func (e *Engine) Release(reservationID string, epoch uint64, outcome string) *WireError {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.releaseLocked(reservationID, epoch, outcome, nil)
}

// releaseLocked is the Release transition. Callers hold mu. A non-nil op
// attaches the stable client operation to the settlement record.
func (e *Engine) releaseLocked(reservationID string, epoch uint64, outcome string, op *opCommit) *WireError {
	if !validOutcome(outcome) {
		return &WireError{Code: ErrInvalidRequest, Reason: "unknown outcome"}
	}
	if reservationID == "" || len(reservationID) > MaxIDLength {
		return &WireError{Code: ErrInvalidRequest, Reason: "bad reservation id"}
	}
	rsv, ok := e.reservations[reservationID]
	if !ok {
		return &WireError{Code: ErrNotFound, Reason: "unknown reservation"}
	}
	if rsv.Fenced {
		return &WireError{Code: ErrStaleEpoch, Reason: "reservation fenced by authority recovery"}
	}
	if epoch != rsv.Epoch {
		return &WireError{Code: ErrStaleEpoch, Reason: "stale epoch: present the reservation granting epoch"}
	}
	if rsv.Released {
		return &WireError{Code: ErrAlreadyReleased, Reason: "reservation already settled"}
	}
	releaseRec := releaseLedgerRecord(reservationID, epoch, outcome)
	e.stampOpLocked(&releaseRec, op, OpStatusSettled)
	if err := e.walLocked(releaseRec); err != nil {
		return &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
	}
	rsv.Released = true
	rsv.Outcome = outcome
	if e.opSettlementOutstanding > 0 {
		e.opSettlementOutstanding--
	}
	e.idempotency.markTerminal(&rsv.Identity, "settled")
	e.giveBackLocked(rsv)
	now := e.now()
	if rsv.Ticket != "" {
		if g, ok := e.grants[rsv.Ticket]; ok && g.Status == GrantGranted {
			g.Settled = true
			g.TerminalAt = now
		}
	}
	e.promoteLocked(now, 1)
	return nil
}

// RenewLease extends a live reservation. Expiry marks uncertainty but does
// not free capacity, so the valid owner may renew using its granting epoch.
func (e *Engine) RenewLease(reservationID string, epoch uint64, additionalTTL time.Duration) (time.Time, *WireError) {
	if reservationID == "" || len(reservationID) > MaxIDLength {
		return time.Time{}, &WireError{Code: ErrInvalidRequest, Reason: "bad reservation id"}
	}
	if additionalTTL <= 0 {
		additionalTTL = DefaultLeaseTTL
	}
	if additionalTTL > MaxLeaseTTL {
		additionalTTL = MaxLeaseTTL
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rsv, ok := e.reservations[reservationID]
	if !ok {
		return time.Time{}, &WireError{Code: ErrNotFound, Reason: "unknown reservation"}
	}
	if rsv.Fenced {
		return time.Time{}, &WireError{Code: ErrStaleEpoch, Reason: "reservation fenced by authority recovery"}
	}
	if epoch != rsv.Epoch {
		return time.Time{}, &WireError{Code: ErrStaleEpoch, Reason: "stale epoch: present the reservation granting epoch"}
	}
	if rsv.Released {
		return time.Time{}, &WireError{Code: ErrAlreadyReleased, Reason: "reservation already settled"}
	}
	now := e.now()
	deadline := now.Add(additionalTTL)
	if err := e.walLocked(renewLedgerRecord(reservationID, epoch, deadline)); err != nil {
		return time.Time{}, &WireError{Code: ErrAuthorityUnavailable, Reason: "durability unavailable"}
	}
	if now.After(rsv.LeaseDeadline) && rsv.LeaseExpiredAt.IsZero() {
		rsv.LeaseExpiredAt = now
	}
	rsv.LeaseDeadline = deadline
	return rsv.LeaseDeadline, nil
}

// Observation reports reservation state and current counters for its scopes.
type Observation struct {
	Found         bool
	Released      bool
	Outcome       string
	LeaseExpired  bool
	Uncertain     bool
	Epoch         uint64
	LeaseDeadline time.Time
	ScopeActive   map[string]int
	RetryHeld     map[string]int
}

// Observe returns a consistent snapshot under the engine lock. An expired,
// unreleased reservation is uncertain; expiry never implies NOT_SENT.
func (e *Engine) Observe(reservationID string) (Observation, *WireError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rsv, ok := e.reservations[reservationID]
	if !ok {
		return Observation{}, &WireError{Code: ErrNotFound, Reason: "unknown reservation"}
	}
	now := e.now()
	expired := now.After(rsv.LeaseDeadline)
	obs := Observation{
		Found: true, Released: rsv.Released, Outcome: rsv.Outcome,
		LeaseExpired: expired || !rsv.LeaseExpiredAt.IsZero(),
		Uncertain:    !rsv.Released && (expired || !rsv.LeaseExpiredAt.IsZero()),
		Epoch:        rsv.Epoch, LeaseDeadline: rsv.LeaseDeadline,
		ScopeActive: map[string]int{
			"gateway":  e.gatewayActive,
			"provider": e.provActive[rsv.Identity.ProviderID],
			"client":   e.clientActive[rsv.Identity.ClientID],
		},
		RetryHeld: map[string]int{
			"gateway":  e.gatewayRetries,
			"provider": e.provRetries[rsv.Identity.ProviderID],
		},
	}
	if rsv.Identity.ModelID != "" {
		obs.ScopeActive["model"] = e.modelActive[rsv.Identity.ModelScope()]
	}
	if rsv.Identity.AccountID != "" {
		obs.ScopeActive["account"] = e.acctActive[rsv.Identity.AccountScope()]
	}
	if rsv.Identity.CredentialID != "" {
		obs.ScopeActive["credential"] = e.credActive[rsv.Identity.CredentialScope()]
	}
	return obs, nil
}
