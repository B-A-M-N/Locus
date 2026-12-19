package concurrency

// CapacityView is the GetCapacity payload. Account, model, and credential
// actives are keyed by composite scope identities (GO-DISC-02); on the
// wire they serialize via the scopes' MarshalText as unambiguous
// observability display keys (e.g. ["provider","account"]). RetryHeldGateway
// is observability only: retry budgets are enforced provider-scoped, and no
// CapacityView is the GetCapacity payload. Account, model, and credential
// actives are keyed by composite scope identities (GO-DISC-02); on the
// wire they serialize via the scopes' MarshalText as unambiguous
// observability display keys (e.g. ["provider","account"]). RetryHeldGateway
// is observability only: retry budgets are enforced provider-scoped, and no
// gateway-wide retry gate exists.
type CapacityView struct {
	Epoch                   uint64                  `json:"epoch"` // authority epoch (compat alias)
	AuthorityInstanceID     string                  `json:"authority_instance_id"`
	AuthorityEpoch          uint64                  `json:"authority_epoch"`
	PolicyRevision          uint64                  `json:"policy_revision"`
	PolicyFingerprint       string                  `json:"policy_fingerprint"`
	RecoveryPending         bool                    `json:"recovery_pending"`
	GatewayCapacity         int                     `json:"gateway_capacity"`
	DefaultProviderCap      int                     `json:"default_provider_cap"`
	DefaultModelCap         int                     `json:"default_model_cap"`
	DefaultCredentialCap    int                     `json:"default_credential_cap"`
	DefaultClientCap        int                     `json:"default_client_cap"`
	GatewayActive           int                     `json:"gateway_active"`
	ForegroundReserve       int                     `json:"foreground_reserve"`
	MaxConcurrentBackground int                     `json:"max_concurrent_background"`
	BackgroundActive        int                     `json:"background_active"`
	Draining                bool                    `json:"draining"`
	ByProvider              map[string]int          `json:"by_provider"`
	ByAccount               map[AccountScope]int    `json:"by_account"`
	ByModel                 map[ModelScope]int      `json:"by_model"`
	ByCredential            map[CredentialScope]int `json:"by_credential"`
	ByClient                map[string]int          `json:"by_client"`
	RetryHeldGateway        int                     `json:"retry_held_gateway"`
	RetryHeldProvider       map[string]int          `json:"retry_held_provider"`
	QueuedTotal             int                     `json:"queued_total"`
	// InstalledTargetCaps are the target caps the authority actually
	// ENFORCES right now. A restart reconciles the operator's recorded
	// override intent against these: a receipt that disagrees with the
	// installed caps is not evidence that the cap is in force.
	InstalledTargetCaps map[string]int `json:"installed_target_caps"`
	// The INSTALLED scope caps, for the same reason: an inspector that
	// only sees the DEFAULTS cannot name the limit that binds. A
	// published provider cap is narrower than any default, so
	// reporting a default as the effective limit would OVERSTATE the
	// capacity this authority grants. Each map is keyed the same way
	// the engine looks the cap up: provider and client by id, the
	// composite scopes by their unambiguous text rendering.
	InstalledProviderCaps   map[string]int          `json:"installed_provider_caps"`
	InstalledAccountCaps    map[AccountScope]int    `json:"installed_account_caps"`
	InstalledModelCaps      map[ModelScope]int      `json:"installed_model_caps"`
	InstalledCredentialCaps map[CredentialScope]int `json:"installed_credential_caps"`
	InstalledClientCaps     map[string]int          `json:"installed_client_caps"`
	Counters                map[string]int64        `json:"counters"`
}

// copyScopeMap snapshots a composite-keyed counter map so callers never
// copyScopeMap snapshots a composite-keyed counter map so callers never
// observe (or mutate) live authority state.
func copyScopeMap[K comparable, V any](m map[K]V) map[K]V {
	out := make(map[K]V, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// GetCapacity snapshots configured caps and live counters.
// Deadline-passed queue entries are swept first, so QueuedTotal reflects
// GetCapacity snapshots configured caps and live counters.
// Deadline-passed queue entries are swept first, so QueuedTotal reflects
// expiry without waiting for traffic on any particular path.
func (e *Engine) GetCapacity() CapacityView {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sweepLocked(e.now())
	queued := 0
	for _, q := range e.queues {
		queued += len(q)
	}
	cp := func(m map[string]int) map[string]int {
		out := make(map[string]int, len(m))
		for k, v := range m {
			out[k] = v
		}
		return out
	}
	return CapacityView{
		Epoch: e.epoch, AuthorityInstanceID: e.instanceID, AuthorityEpoch: e.epoch,
		PolicyRevision: e.policyRevision, PolicyFingerprint: e.policyFingerprint,
		RecoveryPending:      e.recoveryPending,
		GatewayCapacity:      e.cfg.GatewayCapacity,
		DefaultProviderCap:   e.cfg.DefaultProviderCap,
		DefaultModelCap:      e.cfg.DefaultModelCap,
		DefaultCredentialCap: e.cfg.DefaultCredentialCap,
		DefaultClientCap:     e.cfg.DefaultClientCap,
		GatewayActive:        e.gatewayActive, ForegroundReserve: e.cfg.ForegroundReserve,
		MaxConcurrentBackground: e.cfg.MaxConcurrentBackground,
		BackgroundActive:        e.backgroundActive,
		Draining:                e.drain, ByProvider: cp(e.provActive), ByAccount: copyScopeMap(e.acctActive),
		ByModel: copyScopeMap(e.modelActive), ByCredential: copyScopeMap(e.credActive),
		ByClient:         cp(e.clientActive),
		RetryHeldGateway: e.gatewayRetries, RetryHeldProvider: cp(e.provRetries),
		QueuedTotal: queued,
		// The INSTALLED target caps. A restart must reconcile the
		// operator's recorded override intent against the caps the
		// authority actually enforces: a receipt that disagrees with
		// the installed caps is not evidence that the cap is in force.
		InstalledTargetCaps: cp(e.cfg.TargetCaps),
		// The INSTALLED scope caps, so a reader can name the limit
		// that binds instead of inferring it from the defaults.
		InstalledProviderCaps:   cp(e.cfg.ProviderCaps),
		InstalledAccountCaps:    copyScopeMap(e.cfg.AccountCaps),
		InstalledModelCaps:      copyScopeMap(e.cfg.ModelCaps),
		InstalledCredentialCaps: copyScopeMap(e.cfg.CredentialCaps),
		InstalledClientCaps:     cp(e.cfg.ClientCaps),
		Counters: map[string]int64{
			"acquired": e.metrics.totalAcquired, "rejected": e.metrics.totalRejected, "queued": e.metrics.totalQueued,
			"previews": e.metrics.totalPreviews,
		},
	}
}

// Health is the GetHealth payload.
type Health struct {
	Ok                  bool   `json:"ok"`
	Epoch               uint64 `json:"epoch"` // authority epoch (compat alias)
	AuthorityInstanceID string `json:"authority_instance_id"`
	AuthorityEpoch      uint64 `json:"authority_epoch"`
	PolicyRevision      uint64 `json:"policy_revision"`
	PolicyFingerprint   string `json:"policy_fingerprint"`
	RecoveryPending     bool   `json:"recovery_pending"`
	Draining            bool   `json:"draining"`
	Active              int    `json:"active"`
	Queued              int    `json:"queued"`
	// Retained counts live reservations no worker confirmed after
	// the last recovery (conservative hold); Uncertain counts the
	// retained subset whose lease already expired. Both are zero on
	// a clean engine; nonzero means partially verified recovery.
	Retained  int   `json:"retained"`
	Uncertain int   `json:"uncertain"`
	UptimeMs  int64 `json:"uptime_ms"`
}

// GetHealth reports liveness (no secrets, no content).
func (e *Engine) GetHealth() Health {
	e.mu.Lock()
	defer e.mu.Unlock()
	queued := 0
	for _, q := range e.queues {
		queued += len(q)
	}
	now := e.now()
	retained, uncertain := 0, 0
	for _, rsv := range e.reservations {
		if rsv.Released || rsv.Fenced {
			continue
		}
		retained++
		if !rsv.LeaseExpiredAt.IsZero() || now.After(rsv.LeaseDeadline) {
			uncertain++
		}
	}
	return Health{Ok: true, Epoch: e.epoch,
		AuthorityInstanceID: e.instanceID, AuthorityEpoch: e.epoch,
		PolicyRevision: e.policyRevision, PolicyFingerprint: e.policyFingerprint,
		RecoveryPending: e.recoveryPending,
		Draining:        e.drain,
		Active:          e.gatewayActive, Queued: queued,
		Retained: retained, Uncertain: uncertain,
		UptimeMs: e.now().Sub(e.startedAt).Milliseconds()}
}

// Epoch returns the current authority epoch.
func (e *Engine) Epoch() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.epoch
}

// PolicyRevision returns the installed capacity-policy revision.
func (e *Engine) PolicyRevision() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.policyRevision
}

// PolicyInfo reports the installed policy revision plus the canonical
// fingerprint of the installed limits snapshot. The fingerprint names
// the limit set; the revision names the install order.
func (e *Engine) PolicyInfo() (revision uint64, fingerprint string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.policyRevision, e.policyFingerprint
}

// Authority returns the durable authority identity snapshot.
func (e *Engine) Authority() AuthorityIdentity {
	e.mu.Lock()
	defer e.mu.Unlock()
	return AuthorityIdentity{InstanceID: e.instanceID, Epoch: e.epoch, PolicyRevision: e.policyRevision}
}

// IsRecoveryPending reports the fail-closed reconciliation gate.
func (e *Engine) IsRecoveryPending() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.recoveryPending
}

// OpReport is the read-only reconcile snapshot for one stable op ID:
// granted (retain and settle the exact handle named by ReservationID or
// QueueToken), settled (terminal — drop the handle), not_committed
// (safe to issue a fresh op ID), or unknown (reconcile nothing, claim
// nothing). Only fields relevant to the recorded operation are populated.
type OpReport struct {
	Status                string
	Op                    string
	Reason                string
	ReservationID         string
	Epoch                 uint64
	QueueToken            string
	QueuePosition         int
	LeaseDeadlineUnixNano int64
	PolicyRevision        uint64
	Fingerprint           string
	Removed               int
	Dropped               int
}

// ObserveOp projects one stable operation's outcome without executing it.
// Granted handles are rechecked under the same Engine lock as reservation,
// ticket, and grant state so the observation cannot revive a settled permit.
func (e *Engine) ObserveOp(opID string) OpReport {
	e.mu.Lock()
	defer e.mu.Unlock()
	rec, ok := e.opLog[opID]
	if !ok || rec == nil {
		return OpReport{Status: OpStatusUnknown}
	}
	out := OpReport{
		Status: rec.Status, Op: rec.Op, Reason: rec.Reason,
		ReservationID: rec.ReservationID, Epoch: rec.Epoch,
		QueueToken: rec.QueueToken, QueuePosition: rec.QueuePosition,
		LeaseDeadlineUnixNano: rec.LeaseDeadlineUnixNano,
		PolicyRevision:        rec.PolicyRevision, Fingerprint: rec.PolicyFP,
		Removed: rec.Removed, Dropped: rec.Dropped,
	}
	if out.Status == OpStatusNotCommitted || out.Status == OpStatusSettled {
		return out
	}
	if out.ReservationID != "" {
		if rsv, ok := e.reservations[out.ReservationID]; ok && !rsv.Released && !rsv.Fenced {
			return out
		}
		out.Status = OpStatusSettled
		return out
	}
	if out.QueueToken != "" {
		if ent, ok := e.tickets[out.QueueToken]; ok {
			out.Status = OpStatusGranted
			out.QueuePosition = e.queuePositionLocked(ent.Identity.ProviderID, ent)
			return out
		}
		if g, ok := e.grants[out.QueueToken]; ok {
			if g.Status == GrantGranted && !g.Settled {
				out.ReservationID, out.Epoch = g.ReservationID, g.Epoch
				if rsv, ok := e.reservations[g.ReservationID]; ok {
					out.LeaseDeadlineUnixNano = rsv.LeaseDeadline.UnixNano()
				}
				out.Status = OpStatusGranted
				return out
			}
			out.Status = OpStatusSettled
			return out
		}
		// Tombstone evicted: the entry was terminal. Settled, not unknown.
		out.Status = OpStatusSettled
		return out
	}
	return out
}
