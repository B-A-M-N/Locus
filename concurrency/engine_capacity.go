package concurrency

// Capacity policy and scoped reservation-counter transitions.
// Engine.mu must remain held while calling Engine methods in this file.

// capFor resolves the concurrency ceiling for one scope: an explicit
// configured cap wins; otherwise the default applies when positive.
// A non-positive resolved value means "untracked" for that scope.
// Callers gate on non-empty scope IDs before consulting caps, so the zero
// value of a scope key is never enforced or counted.
func capFor[K comparable](m map[K]int, key K, def int) (int, bool) {
	if v, ok := m[key]; ok {
		return v, v > 0
	}
	if def > 0 {
		return def, true
	}
	return 0, false
}
func (e *Engine) retryCap(active int) int {
	n := int(float64(active) * e.cfg.RetryPercent / 100.0)
	if n < e.cfg.RetryMinFloor {
		n = e.cfg.RetryMinFloor
	}
	return n
}

// fitsLocked reports whether id could be admitted right now, with the
// reason if not. Pure check; mutates nothing.
//
// Identity separation (GO-DISC-04):
//   - RuntimeGeneration is opaque and NEVER compared to anything here.
//   - PolicyGeneration must equal the installed policy_revision.
//   - The authority epoch is never taken from the request: new grants are
//     stamped with the current epoch; old reservations are fenced by an
//     explicit recovery step, not by request comparison.
func (e *Engine) fitsLocked(id *RequestIdentity) (ok bool, reason string) {
	if e.drain {
		return false, ErrDraining
	}
	if e.recoveryPending {
		return false, ErrRecoveryPending
	}
	if id.PolicyGeneration != e.policyRevision {
		return false, ErrStaleGeneration
	}
	gwCap := e.cfg.GatewayCapacity
	if gwCap > 0 && e.gatewayActive+1 > gwCap {
		return false, ErrCapacity
	}
	// Foreground reserve is gateway-wide. Provider caps remain independent
	// ceilings; applying this reserve again at provider scope can make a
	// small provider cap unusable for background work.
	if id.WorkloadClass == WorkloadBackground {
		if e.cfg.MaxConcurrentBackground > 0 &&
			e.backgroundActive+1 > e.cfg.MaxConcurrentBackground {
			return false, ErrCapacity
		}
		if gwCap > 0 && e.gatewayActive+1 > gwCap-e.cfg.ForegroundReserve {
			return false, ErrReserve
		}
	}
	if pcap, enforced := capFor(e.cfg.ProviderCaps, id.ProviderID, e.cfg.DefaultProviderCap); enforced {
		if e.provActive[id.ProviderID]+1 > pcap {
			return false, ErrCapacity
		}
	}
	// Account, model, and credential scopes are composite (GO-DISC-02):
	// identical names under different providers (or different upstream
	// accounts/buckets under one provider) never share a limit, while
	// routes sharing one upstream account — or one credential bucket
	// across key rotation — enforce the common limit.
	if id.AccountID != "" {
		ascope := id.AccountScope()
		if acap, enforced := capFor(e.cfg.AccountCaps, ascope, 0); enforced {
			if e.acctActive[ascope]+1 > acap {
				return false, ErrCapacity
			}
		}
	}
	if id.ModelID != "" {
		mscope := id.ModelScope()
		if mcap, enforced := capFor(e.cfg.ModelCaps, mscope, e.cfg.DefaultModelCap); enforced {
			if e.modelActive[mscope]+1 > mcap {
				return false, ErrCapacity
			}
		}
	}
	if id.CredentialID != "" {
		cscope := id.CredentialScope()
		if ccap, enforced := capFor(e.cfg.CredentialCaps, cscope, e.cfg.DefaultCredentialCap); enforced {
			if e.credActive[cscope]+1 > ccap {
				return false, ErrCapacity
			}
		}
	}
	if tcap, enforced := capFor(e.cfg.TargetCaps, id.TargetID, 0); enforced {
		if e.targetActive[id.TargetID]+1 > tcap {
			return false, ErrCapacity
		}
	}
	if ccap, enforced := capFor(e.cfg.ClientCaps, id.ClientID, e.cfg.DefaultClientCap); enforced {
		if e.clientActive[id.ClientID]+1 > ccap {
			return false, ErrCapacity
		}
	}
	// Retry-attempt concurrency caps are provider-scoped ONLY (GO-DISC-02).
	// Initial attempts never consume retry budget; a retry needs a slot
	// against its own provider's actives. There is deliberately no
	// gateway-wide retry gate: a burst of retries on one provider must
	// not starve retries on another, and gateway-wide retry pressure is
	// observability (RetryHeldGateway in GetCapacity), not admission.
	if id.AttemptKind == AttemptRetry {
		if e.provRetries[id.ProviderID]+1 > e.retryCap(e.provActive[id.ProviderID]) {
			return false, ErrRetryBudget
		}
	}
	return true, ""
}
func (e *Engine) takeLocked(id *RequestIdentity) {
	e.gatewayActive++
	if id.WorkloadClass == WorkloadBackground {
		e.backgroundActive++
	}
	e.provActive[id.ProviderID]++
	if id.AccountID != "" {
		e.acctActive[id.AccountScope()]++
	}
	if id.ModelID != "" {
		e.modelActive[id.ModelScope()]++
	}
	if id.CredentialID != "" {
		e.credActive[id.CredentialScope()]++
	}
	if id.TargetID != "" {
		e.targetActive[id.TargetID]++
	}
	e.clientActive[id.ClientID]++
	if id.AttemptKind == AttemptRetry {
		// gatewayRetries is observability only (GO-DISC-02): counted
		// here so GetCapacity reports gateway-wide retry pressure,
		// but never consulted by fitsLocked.
		e.gatewayRetries++
		e.provRetries[id.ProviderID]++
	}
}
func (e *Engine) giveBackLocked(r *reservation) {
	id := &r.Identity
	e.gatewayActive--
	if id.WorkloadClass == WorkloadBackground {
		e.backgroundActive--
		if e.backgroundActive < 0 {
			e.backgroundActive = 0
		}
	}
	e.provActive[id.ProviderID]--
	if e.provActive[id.ProviderID] <= 0 {
		delete(e.provActive, id.ProviderID)
	}
	if id.AccountID != "" {
		ascope := id.AccountScope()
		e.acctActive[ascope]--
		if e.acctActive[ascope] <= 0 {
			delete(e.acctActive, ascope)
		}
	}
	if id.ModelID != "" {
		mscope := id.ModelScope()
		e.modelActive[mscope]--
		if e.modelActive[mscope] <= 0 {
			delete(e.modelActive, mscope)
		}
	}
	if id.CredentialID != "" {
		cscope := id.CredentialScope()
		e.credActive[cscope]--
		if e.credActive[cscope] <= 0 {
			delete(e.credActive, cscope)
		}
	}
	if id.TargetID != "" {
		e.targetActive[id.TargetID]--
		if e.targetActive[id.TargetID] <= 0 {
			delete(e.targetActive, id.TargetID)
		}
	}
	e.clientActive[id.ClientID]--
	if e.clientActive[id.ClientID] <= 0 {
		delete(e.clientActive, id.ClientID)
	}
	if id.AttemptKind == AttemptRetry {
		e.gatewayRetries--
		e.provRetries[id.ProviderID]--
		if e.provRetries[id.ProviderID] <= 0 {
			delete(e.provRetries, id.ProviderID)
		}
	}
}
