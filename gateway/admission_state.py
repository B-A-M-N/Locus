"""Admission controller implementation support."""
from __future__ import annotations

import json
import math
import os
import random
import threading
import time
import weakref
from collections import OrderedDict, defaultdict, deque
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from gateway.observability.logentry import RequestLogEntry
from gateway.config import (
    GatewayConfig,
    MAX_GATEWAY_QUEUE_WAIT_SECONDS,
    RouteContext,
)
from gateway.routing import (
    build_circuit_id,
    canonical_model_id,
    classify_failure,
    retry_after_seconds,
)


#: Maximum number of distinct MODEL identities tracked per controller. Model
#: identities are client-supplied, so an unbounded map lets a caller grow the
#: gateway's memory without limit. Eviction is LRU and never removes a live
#: reservation, an active cooldown, or a circuit that is not CLOSED.
MAX_MODEL_KEY_LENGTH = 128

from gateway.admission_route_state import (
    RouteCircuit,
    CircuitProbeClaim,
    CircuitRetrySignal,
    CapacityObservation,
)

from gateway.admission_diagnostics import AdmissionDiagnosticsMixin
from gateway.admission_shared import (
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, _SharedReservationDenied,
    SharedAdmissionBudget, AdmissionDecision, SharedReservation,
    LogicalRequestTicket, is_gateway_draining,
)

class AdmissionStateMixin(AdmissionDiagnosticsMixin):
    # Per-model state evicted as one unit with the LRU key. Keep the route
    # circuit table and rate-limit map explicit below because they have
    # dedicated cleanup/order semantics.
    _MODEL_STATE_DICTS = (
        "_active_by_model",
        "_model_limits",
        "_model_paused_until",
        "_model_pause_reason",
        "_model_successes",
        "_model_ewma_latency",
        "_model_latency_baseline",
        "_model_latency_samples",
        "_latency_contractions",
        "_latency_contraction_noops",
        "_model_last_contraction",
        "_model_latency_basis",
        "_model_latency_version",
        "_model_latency_observations",
        "_model_last_contraction_detail",
        "_model_last_contraction_noop_detail",
        "_model_last_recovery",
        "_model_last_recovery_detail",
        "_model_normalized_successes",
        "_model_capacity_reduction_reason",
        "_model_limit_at_floor_since",
        "_model_success_token_observations",
        "_model_completed_success_timestamps",
        "_model_admission_outcomes",
        "_model_decode_ewma",
        "_model_decode_baseline",
        "_model_decode_samples",
        "_model_service_ewma",
        "_model_service_samples",
        "_model_generation_ewma",
        "_model_generation_samples",
        "_model_ttft_ewma",
        "_model_ttft_samples",
        "_model_observations",
        "_recent_5xx_by_model",
        "_recent_transport_error_by_model",
        "_token_calibration",
    )

    def _is_in_cooldown(self) -> bool:
        return self._clock() < self._account_rate_limit.not_before

    def _cooldown_remaining(self) -> float:
        return max(0.0, self._account_rate_limit.not_before - self._clock())

    def _prune_windows(self):
        now = self._clock()
        cutoff = now - self.config.circuit_breaker_window_seconds
        self._recent_5xx_window = [t for t in self._recent_5xx_window if t > cutoff]
        self._recent_429_window = [t for t in self._recent_429_window if t > cutoff]
        self._recent_transport_error_window = [t for t in self._recent_transport_error_window if t > cutoff]
        self._recent_request_times = [t for t in self._recent_request_times if t > now - 60.0]
        for model_key, failures in list(self._recent_5xx_by_model.items()):
            pruned = [t for t in failures if t > cutoff]
            if pruned:
                self._recent_5xx_by_model[model_key] = pruned
            else:
                del self._recent_5xx_by_model[model_key]
        for model_key, failures in list(self._recent_transport_error_by_model.items()):
            pruned = [t for t in failures if t > cutoff]
            if pruned:
                self._recent_transport_error_by_model[model_key] = pruned
            else:
                del self._recent_transport_error_by_model[model_key]
        self._recent_5xx_unattributed = [
            t for t in self._recent_5xx_unattributed if t > cutoff
        ]

    def _route(self, model: str, provider: Optional[str] = None,
               endpoint: Optional[str] = None, account: Optional[str] = None,
               target_key: Optional[str] = None) -> RouteCircuit:
        pinned = None
        if target_key:
            from gateway.router.target_identity import validate_pinned_target
            pinned = validate_pinned_target(
                target_key, provider=provider or "", account=account or "")
        canonical = canonical_model_id(model) or "__unknown__"
        canonical = _bounded_model_state_key(canonical)

        is_shared = hasattr(self, "_is_shared_capacity_scope") and self._is_shared_capacity_scope(canonical)

        if not is_shared:
            circuit_id = build_circuit_id(
                canonical, self._provider_id, self._endpoint_id,
                self._account_id,
            )
            route = self._circuits.get(circuit_id)
            if route is None:
                route = RouteCircuit(
                    self.config, circuit_id, canonical,
                    self._provider_id, self._endpoint_id,
                    account=self._account_id, clock=self._clock,
                )
                self._circuits[circuit_id] = route
                self._touch_model(canonical)
            return route

        # Scope is shared among multiple targets: isolate circuit per executable target
        prov = ""
        acc = ""
        ep = ""
        mod = ""
        if pinned is not None:
            prov, acc, mod, ep = pinned.provider, pinned.account, pinned.model, pinned.endpoint

        eff_provider = prov or provider or self._provider_id or "default"
        eff_account = acc or account or self._account_id or ""
        # When target_key contains an endpoint, that pinned executable endpoint is authoritative.
        # An explicit endpoint may be used only when no pinned endpoint is available.
        if pinned is not None:
            eff_endpoint = ep
        elif ep:
            eff_endpoint = ep
        else:
            eff_endpoint = (endpoint if (endpoint and endpoint != self._endpoint_id) else "") or endpoint or self._endpoint_id or "/v1/chat/completions"
        eff_model = canonical if canonical != "__unknown__" else (_bounded_model_state_key(canonical_model_id(mod) or "__unknown__"))

        circuit_id = build_circuit_id(
            eff_model, eff_provider, eff_endpoint,
            eff_account,
        )
        route = self._circuits.get(circuit_id)
        if route is None:
            route = RouteCircuit(
                self.config, circuit_id, eff_model,
                eff_provider, eff_endpoint,
                account=eff_account, clock=self._clock,
            )
            self._circuits[circuit_id] = route
            self._touch_model(canonical)
        return route

    def _model_key(self, model: str) -> str:
        # Consistency invariant: this key and the key used inside _route() for
        # the same model MUST be the same string, or the LRU index, per-model
        # dicts and the circuit table would disagree (and eviction would stop
        # matching circuits to models). Both go through canonical_model_id()
        # then _bounded_model_state_key().
        return _bounded_model_state_key(
            canonical_model_id(model) or "__unknown__"
        )

    def _touch_model(self, model_key: str) -> None:
        """Mark a model key recently used in the LRU index and evict if over cap.

        Called (under the condition lock) whenever a model's state is
        meaningfully created or updated. Live reservations, active cooldowns,
        active model throttles and non-CLOSED circuits are pinned: evicting
        them would drop an in-flight reservation's counter, forget a 429
        backoff, or discard recovery state mid-probe.
        """
        lru = self._model_lru
        lru.pop(model_key, None)
        lru[model_key] = None
        if len(lru) <= MAX_TRACKED_MODELS:
            return
        now = self._clock()
        for key in list(lru):
            if len(lru) <= MAX_TRACKED_MODELS:
                break
            if self._model_state_protected(key, now):
                continue
            self._evict_model_state(key)

    def _model_state_protected(self, model_key: str, now: float) -> bool:
        """Whether evicting ``model_key`` would drop live or cooldown state."""
        if self._active_by_model.get(model_key, 0) > 0:
            return True
        if self._model_paused_until.get(model_key, 0.0) > now:
            return True
        state = self._model_rate_limits.get(model_key)
        if state is not None and (
            state.not_before > now
            or (state.failure_streak > 0 and state.not_before > 0)
        ):
            return True
        is_shared = hasattr(self, "_is_shared_capacity_scope") and self._is_shared_capacity_scope(model_key)
        if is_shared:
            targets = self._registered_scope_targets(model_key)
            for t in targets:
                try:
                    from gateway.router.target_identity import parse_target_identity
                    identity = parse_target_identity(t)
                except ValueError:
                    continue
                if identity.model:
                    t_prov = identity.provider
                    t_acc = identity.account
                    t_ep = identity.endpoint
                    c_id = build_circuit_id(
                        model_key,
                        t_prov or self._provider_id or "default",
                        t_ep or self._endpoint_id or "/v1/chat/completions",
                        t_acc or self._account_id or "",
                    )
                    c = self._circuits.get(c_id)
                    if c is not None and c.state != "CLOSED":
                        return True
        circuit = self._circuits.get(
            build_circuit_id(
                model_key, self._provider_id, self._endpoint_id,
                self._account_id,
            )
        )
        if circuit is not None and circuit.state != "CLOSED":
            # An OPEN or HALF_OPEN circuit holds cooldown/recovery state that
            # must survive (test_edge_rejection / integration HALF_OPEN).
            return True
        return False

    def _evict_model_state(self, model_key: str) -> None:
        """Remove every trace of one model key. Lock must be held."""
        for attr in self._MODEL_STATE_DICTS:
            getattr(self, attr).pop(model_key, None)
        self._model_rate_limits.pop(model_key, None)
        self._model_lru.pop(model_key, None)
        # Circuits outlive model eviction only while they hold recovery
        # state; a CLOSED circuit carries nothing that a fresh one would not.
        for circuit_id in [
            cid for cid, route in self._circuits.items()
            if route.model == model_key and route.state == "CLOSED"
        ]:
            del self._circuits[circuit_id]

    def _model_limit(self, model: str, target_key: Optional[str] = None) -> int:
        key = self._model_key(model)
        limit = self._model_limits.get(key)
        if target_key:
            override = self._active_target_capacity_override(target_key, key)
            if override is not None:
                return int(override["limit"])
        if limit is not None:
            return limit
        # Side-effect free for an untracked model: the computed default is
        # deterministic, so materialising an entry here would let a plain
        # admission check grow per-model state for a model never admitted.
        configured = self.config.max_concurrent_per_model
        return max(1, configured or self.config.max_concurrent_global)

    def _capacity_audit(self, event: str, **fields) -> None:
        self._capacity_operator_audit.append({
            "event": event,
            "at_unix": round(time.time(), 3),
            **fields,
        })

    def _active_target_capacity_override(self, target_key: str, model_key: str):
        override = self._target_capacity_overrides.get(target_key)
        if override is None:
            return None
        if override["expires_at"] <= self._clock():
            self._target_capacity_overrides.pop(target_key, None)
            self._capacity_audit(
                "capacity_override_expired", target_key=target_key,
                limit=override["limit"], reason=override["reason"],
            )
            return None
        if override["model_key"] != model_key:
            return None
        return override

    def has_active_target_capacity_override(self, target_key: str) -> bool:
        override = self._target_capacity_overrides.get(target_key)
        if override is None:
            return False
        return self._active_target_capacity_override(
            target_key, override["model_key"]
        ) is not None

    def set_adaptive_frozen(self, frozen: bool, reason: str = "") -> dict[str, Any]:
        with self._condition:
            self._adaptive_frozen = bool(frozen)
            self._adaptive_freeze_reason = str(reason or "")[:256] if frozen else ""
            self._capacity_audit(
                "adaptive_freeze" if frozen else "adaptive_unfreeze",
                reason=self._adaptive_freeze_reason,
            )
            self._condition.notify_all()
            return {
                "adaptive_frozen": self._adaptive_frozen,
                "reason": self._adaptive_freeze_reason,
            }

    def inherit_capacity_operator_policy(self, previous: Any) -> None:
        """Carry live freeze/override policy into a replacement controller.

        This is called by runtime publication before the new generation becomes
        visible. The replacement controller remains the state owner; only
        still-registered, uniquely owned, unexpired target overrides transfer.
        """
        if previous is None or previous is self:
            return
        try:
            with previous._condition:
                frozen = bool(previous._adaptive_frozen)
                freeze_reason = str(previous._adaptive_freeze_reason or "")[:256]
                audit = list(previous._capacity_operator_audit)[-128:]
                overrides = [
                    (target, dict(value))
                    for target, value in previous._target_capacity_overrides.items()
                ]
        except Exception:
            return
        with self._condition:
            self._adaptive_frozen = frozen
            self._adaptive_freeze_reason = freeze_reason
            self._capacity_operator_audit.clear()
            self._capacity_operator_audit.extend(audit)
            now = self._clock()
            for target, value in overrides:
                model_key = str(value.get("model_key", ""))
                if (value.get("expires_at", 0.0) <= now
                        or target not in self._registered_scope_targets(model_key)
                        or not self._has_unique_scope_ownership(model_key, target)):
                    self._capacity_audit(
                        "capacity_override_cleared", target_key=target,
                        model_key=model_key, reason="target_removed_or_ambiguous",
                        existed=True,
                    )
                    continue
                self._target_capacity_overrides[target] = value
            while len(self._target_capacity_overrides) > 64:
                self._target_capacity_overrides.popitem(last=False)

    def target_capacity_override_snapshot(
            self, target_key: str) -> Optional[dict[str, Any]]:
        """A COPY of the override currently stored for the target.

        Read-only, under the condition. This is the snapshot the override
        transaction reinstates when a publication fails after a
        replacement. An EXPIRED entry is not returned: restoring it
        would resurrect enforcement the TTL already withdrew.
        """
        with self._condition:
            override = self._target_capacity_overrides.get(
                str(target_key or "").strip())
            if override is None or override["expires_at"] <= self._clock():
                return None
            return dict(override)

    def restore_target_capacity_override(
            self, target_key: str, entry: dict[str, Any]) -> dict[str, Any]:
        """Reinstate a previously stored override entry, verbatim.

        The rollback step of the override transaction: a set that
        REPLACED an existing override must restore the replaced value
        when the Go publication fails -- clearing the target instead
        would destroy an override the operator never asked to remove.
        The entry was validated when it was first set, so it is
        reinstated as stored, INCLUDING its original expiry.
        """
        target_key = str(target_key or "").strip()
        restored = dict(entry or {})
        with self._condition:
            try:
                expired = float(restored.get("expires_at", 0.0)) <= self._clock()
            except (TypeError, ValueError):
                expired = True
            if expired or not target_key:
                return {"restored": False, "target_key": target_key,
                        "reason": "expired" if expired else "no_target"}
            self._target_capacity_overrides[target_key] = restored
            while len(self._target_capacity_overrides) > 64:
                self._target_capacity_overrides.popitem(last=False)
            self._capacity_audit(
                "capacity_override_restored", target_key=target_key,
                limit=restored.get("limit"),
                reason=str(restored.get("reason") or "")[:256],
            )
            self._condition.notify_all()
            return {"restored": True, "target_key": target_key}

    def set_target_capacity_override(
        self, target_key: str, model: str, limit: int, ttl_seconds: float,
        reason: str = "",
    ) -> dict[str, Any]:
        from gateway.router.target_identity import parse_target_identity

        target_key = str(target_key or "").strip()
        model_key = self._model_key(model)
        try:
            identity = parse_target_identity(target_key)
        except ValueError as exc:
            raise ValueError("target_key must be a pinned provider/account/environment/model/endpoint identity") from exc
        if self._model_key(identity.model) != model_key:
            raise ValueError("target_key model does not match requested model")
        if target_key not in self._registered_scope_targets(model_key):
            raise ValueError("target_key is not registered to this admission controller")
        if not self._has_unique_scope_ownership(model_key, target_key):
            raise ValueError(
                "target capacity override requires unique ownership of the model admission scope"
            )
        try:
            duration = float(ttl_seconds)
            requested_limit = int(limit)
        except (TypeError, ValueError) as exc:
            raise ValueError("limit and ttl_seconds must be numeric") from exc
        if not math.isfinite(duration) or duration <= 0 or duration > 3600:
            raise ValueError("ttl_seconds must be greater than zero and at most 3600")
        hard_ceiling = min(
            max(1, int(self.config.max_concurrent_global)),
            max(1, int(self.config.model_max_concurrent or self.config.max_concurrent_global)),
        )
        provider_limits = getattr(self.config, "provider_limits", {}) or {}
        provider_limit = provider_limits.get(identity.provider)
        if provider_limit:
            hard_ceiling = min(hard_ceiling, int(provider_limit))
        if requested_limit < 1 or requested_limit > hard_ceiling:
            raise ValueError(f"limit must be between 1 and hard ceiling {hard_ceiling}")
        clean_reason = str(reason or "").strip()[:256]
        if not clean_reason:
            raise ValueError("reason is required for an operator capacity override")

        with self._condition:
            if (target_key not in self._registered_scope_targets(model_key)
                    or not self._has_unique_scope_ownership(model_key, target_key)):
                raise ValueError(
                    "target capacity override requires unique ownership of the model admission scope"
                )
            now = self._clock()
            expires_at = now + duration
            previous = self._target_capacity_overrides.pop(target_key, None)
            self._target_capacity_overrides[target_key] = {
                "model_key": model_key,
                "limit": requested_limit,
                "issued_at": now,
                "expires_at": expires_at,
                "reason": clean_reason,
            }
            while len(self._target_capacity_overrides) > 64:
                old_target, old = self._target_capacity_overrides.popitem(last=False)
                self._capacity_audit(
                    "capacity_override_evicted", target_key=old_target,
                    limit=old["limit"], reason="bounded override capacity",
                )
            self._capacity_audit(
                "capacity_override_set", target_key=target_key,
                model_key=model_key, limit=requested_limit,
                ttl_seconds=duration, reason=clean_reason,
                replaced=previous is not None,
            )
            self._condition.notify_all()
            return {
                "target_key": target_key,
                "model": identity.model,
                "limit": requested_limit,
                "expires_in_seconds": duration,
                "reason": clean_reason,
            }

    def clear_target_capacity_override(self, target_key: str, reason: str = "") -> dict[str, Any]:
        with self._condition:
            override = self._target_capacity_overrides.pop(str(target_key or "").strip(), None)
            self._capacity_audit(
                "capacity_override_cleared", target_key=str(target_key or "").strip(),
                reason=str(reason or "operator cleared")[:256], existed=override is not None,
            )
            self._condition.notify_all()
            return {"cleared": override is not None, "target_key": str(target_key or "").strip()}

    def _capacity_mutation_authority(self) -> str:
        mode = str(getattr(self.config, "adaptive_capacity_mode", "shadow") or "shadow").lower()
        if mode == "enforce":
            return "phase2_planner"
        if mode == "shadow":
            return "none_shadow"
        return "none_disabled"

    def _legacy_capacity_mutations_enabled(self) -> bool:
        # Kept as a compatibility predicate for legacy call sites. Safety
        # gates (circuits, 429 deadlines, route pauses, shared budgets) remain
        # active but never rewrite the learned model target.
        return False

    def _set_model_limit(self, model_key: str, limit: int) -> None:
        """Set the active limit and keep floor-duration evidence in sync."""
        self._model_limits[model_key] = max(1, int(limit))
        now = self._clock()
        if self._model_limits[model_key] <= 1:
            self._model_limit_at_floor_since.setdefault(model_key, now)
        else:
            self._model_limit_at_floor_since.pop(model_key, None)

    def _record_queue_outcome(self, model: str, outcome: str, entry=None) -> None:
        if entry is not None:
            if getattr(entry, "_queue_outcome_recorded", False):
                return
            entry._queue_outcome_recorded = True
        key = self._model_key(model)
        outcomes = self._model_admission_outcomes.setdefault(key, deque(maxlen=512))
        now = self._clock()
        outcomes.append((now, outcome))
        if outcome == "queue_timeout":
            causes = self._model_queue_timeout_causes.setdefault(
                key, deque(maxlen=512))
            causes.append((now, str(getattr(
                entry, "_queue_timeout_cause", "admission_timeout") or "admission_timeout")[:64]))
            target_key = getattr(entry, "_budget_target_key", None) if entry is not None else None
            obs = CapacityObservation(
                target_key=target_key or key,
                workload_class=str(getattr(entry, "_workload_class", "standard") or "standard"),
                outcome="queue_timeout",
                admission_concurrency=int(self._active_by_model.get(key, 0) or 0),
                queue_wait_ms=float(getattr(entry, "_admission_timeout", 0.0) or 0.0) * 1000.0,
                observed_at=now,
                provider=str(getattr(entry, "_budget_provider", None) or self._provider_id or ""),
                account=str(getattr(entry, "_budget_account", None) or self._account_id or ""),
                model=str(model or ""),
                environment=str(getattr(self.route, "environment", "") or ""),
                endpoint=str(getattr(entry, "_budget_endpoint", None) or self._endpoint_id or ""),
            )
            self._record_capacity_observation(obs)

    def _any_circuit(self, state: str) -> bool:
        return any(route.state == state for route in self._circuits.values())

    def _effective_max_concurrent(self, priority: int = 0) -> int:
        if self._is_in_cooldown():
            base = self.config.cooldown_max_concurrent
        elif self._health_state == "degraded":
            base = self.config.degraded_max_concurrent
        else:
            base = self.config.max_concurrent_global
        if priority > 0:
            reserve = 0
            if getattr(self.config, "batch_foreground_headroom_enabled", False):
                reserve = max(reserve, int(getattr(self.config, "batch_foreground_headroom_reserve", 1)))
            profiles = getattr(self.config, "batch_provider_profiles", {}) or {}
            env = getattr(self.route, "environment", "") if hasattr(self, "route") else ""
            prov = getattr(self.config, "provider_id", "")
            prof = profiles.get(env) or profiles.get(prov)
            if prof is not None and getattr(prof, "foreground_reserve", None) is not None:
                reserve = max(reserve, int(prof.foreground_reserve))
            if reserve > 0:
                return max(0, base - reserve)
        return base

    def _is_recovery_probe(self, model: str, provider: Optional[str] = None,
                           endpoint: Optional[str] = None, account: Optional[str] = None,
                           target_key: Optional[str] = None) -> bool:
        """
        Whether this request may serve as the circuit's own recovery probe.

        A HALF_OPEN circuit exists precisely to let one request through so it can
        earn a success and close. If ordinary capacity and degraded-state rules
        also reject that request, the breaker becomes unable to recover: it can
        never observe the success required to close it. That is self-defeating,
        and it is how this gateway ended up permanently degraded against a
        provider that was answering in well under a second.

        Recognizes both an already-HALF_OPEN circuit and an OPEN one whose
        recovery window has elapsed. The second case is the common one: the
        window elapsing does not by itself flip the state, so the very first
        caller after it arrives would otherwise be judged as ordinary traffic
        and rejected for capacity -- exactly when recovery is possible.
        """
        if not model:
            return False
        route = self._route(
            model, provider=provider, endpoint=endpoint,
            account=account, target_key=target_key,
        )
        if route.state == "HALF_OPEN":
            return True
        if route.state != "OPEN":
            return False
        # Probe-ready if the window has elapsed and a probe slot is free. Both
        # checks are side-effect free apart from can_attempt()'s transition,
        # which is idempotent for an already-transitioned circuit.
        now = self._clock()
        return route.next_probe_at <= now and route.half_open_probes < (
            self.config.circuit_breaker_probe_max
        )

    def provider_health_gate(
        self, client: str, priority: int, model: str = "",
        provider: Optional[str] = None, account: Optional[str] = None,
        endpoint: Optional[str] = None, target_key: Optional[str] = None,
        entry: Any = None, probe_claim: Any = None,
    ) -> str:
        """Health-only admission decision: no physical capacity accounting.

        Returns the provider-health refusal (circuit, cooldown, pause,
        rate limit, target identity) or ``""`` when the provider path is
        usable. This is the same health prefix ``_admission_failure_reason``
        evaluates first, exposed for the Go-authority path, which must
        preserve provider policy without a second Python capacity check.
        Takes the controller lock; prunes windows and refreshes health
        state first so cooldown expiry is observed. Read-only apart from
        time-based maintenance: never consumes capacity.
        """
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            reason, _ = self._provider_health_reason(
                client, priority, model, provider=provider,
                account=account, endpoint=endpoint,
                target_key=target_key, entry=entry,
                probe_claim=probe_claim)
            return reason

    def claim_circuit_probe(
        self, model: str, *, provider: Optional[str] = None,
        account: Optional[str] = None, endpoint: Optional[str] = None,
        target_key: Optional[str] = None,
    ) -> "CircuitProbeClaim":
        """Claim one half-open circuit probe slot (Go-mode admission).

        ``provider_health_gate`` is read-only: it reports whether a
        half-open probe slot is AVAILABLE but never consumes one. The
        Python physical reservation path claims the slot separately via
        ``route.begin_attempt()``; the Go-authoritative path bypasses
        that path, so without an explicit claim several Go requests can
        pass the health check before any of them owns the single
        half-open probe slot.

        This is a request-owned claim: it is independent of Python
        physical capacity, taken atomically under the controller lock,
        and the returned claim must be released or completed exactly
        once by its owner.

        Returns a claim whose ``claimed`` attribute is False (with the
        typed refusal ``reason``) when the circuit refuses an attempt.
        Never raises.
        """
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            eff_target = target_key or ""
            try:
                route = self._route(
                    model=model, provider=provider, endpoint=endpoint,
                    account=account, target_key=eff_target,
                )
            except ValueError as exc:
                if str(exc).startswith("target_identity_mismatch"):
                    return CircuitProbeClaim(
                        claimed=False, reason="target_identity_mismatch",
                        route=None)
                return CircuitProbeClaim(
                    claimed=False, reason="provider_circuit_open",
                    route=None)
            # The route owns probe availability, claim identity, and slot
            # consumption. This adapter supplies the shared controller lock.
            return route.claim_probe(now)

    def release_circuit_probe(self, claim: Any) -> None:
        """Release a claimed half-open probe slot exactly once.

        Idempotent: releasing an already-released claim is a no-op, so
        a double terminal path cannot free a probe slot this claim
        never owned. Never raises.

        The ownership check, the state transition, and the decrement
        happen in ONE critical section. Checking ``claim.released``
        outside the lock (and marking it released after the lock is
        dropped) let two simultaneous terminal callbacks both pass the
        check and both release the same slot, so a second claim could be
        admitted for a probe that was never granted.
        """
        try:
            route = getattr(claim, "route", None) if claim is not None else None
            if route is None:
                return
            with self._condition:
                # RouteCircuit owns the token transition and decrement; the
                # shared condition remains the sole synchronization boundary.
                route.release_claim(claim, self._clock())
        except Exception:
            return

    def _provider_health_reason(
        self, client: str, priority: int, model: str = "",
        provider: Optional[str] = None, account: Optional[str] = None,
        endpoint: Optional[str] = None, target_key: Optional[str] = None,
        entry: Any = None, probe_claim: Any = None,
    ) -> Tuple[str, Optional[str]]:
        """Health-only prefix of the admission decision (no capacity).

        Caller holds the condition (or calls ``provider_health_gate``).
        Returns ``(reason, eff_target)``: the health refusal (or ``""``)
        plus the resolved budget target the capacity tail needs. Covers
        target identity, circuit state, scoped cooldowns, model and
        target pauses, and recovery-probe ownership. Physical capacity
        (health-state, background, model, global, client) is
        deliberately excluded: the Go authority owns it.
        """
        now = self._clock()
        eff_target = target_key or getattr(entry, "_budget_target_key", None)
        eff_provider = provider or getattr(entry, "_budget_provider", None)
        eff_account = account or getattr(entry, "_budget_account", None)
        eff_endpoint = endpoint or getattr(entry, "_budget_endpoint", None)
        if eff_target:
            try:
                from gateway.router.target_identity import validate_pinned_target
                validate_pinned_target(
                    eff_target, provider=eff_provider or "",
                    account=eff_account or "", model=model or "",
                    endpoint=eff_endpoint or "")
            except ValueError as exc:
                if str(exc).startswith(("target_identity_mismatch", "invalid_target_identity")):
                    return "target_identity_mismatch", eff_target
                raise
        if not eff_target and eff_provider and model:
            model_key = self._model_key(model)
            targets = self._registered_scope_targets(model_key)
            for t in targets:
                try:
                    from gateway.router.target_identity import parse_target_identity
                    identity = parse_target_identity(t)
                except ValueError:
                    continue
                t_prov = identity.provider
                t_acc = identity.account
                t_ep = identity.endpoint
                if t_prov == eff_provider:
                    if eff_account and t_acc and t_acc != eff_account:
                        continue
                    if eff_endpoint and t_ep and t_ep != eff_endpoint:
                        continue
                    eff_target = t
                    break
            if not eff_target and targets and not eff_endpoint:
                for t in targets:
                    if t.startswith(f"{eff_provider}:"):
                        eff_target = t
                        break

        try:
            route = self._route(
                model=model, provider=eff_provider, endpoint=eff_endpoint,
                account=eff_account, target_key=eff_target,
            )
        except ValueError as exc:
            if str(exc).startswith("target_identity_mismatch"):
                return "target_identity_mismatch", eff_target
            raise
        # A request that owns the circuit's half-open probe slot sees
        # its OWN claim: the slot is occupied by this request, so the
        # final pre-dispatch revalidation must not read it as another
        # request holding the probe and refuse a valid pinned target.
        owns_probe = route.owns_probe(probe_claim)
        if not route.can_attempt(now) and not owns_probe:
            return "provider_circuit_open", eff_target

        model_key = self._model_key(model)
        is_shared = hasattr(self, "_is_shared_capacity_scope") and self._is_shared_capacity_scope(model_key)
        scoped_account_rate = self._active_scoped_account_rate_state(
            eff_target, provider=eff_provider or "", account=eff_account or "",
            now=now,
        )
        if scoped_account_rate is not None:
            return "rate_limit_backoff", eff_target
        model_rate = self._model_rate_limits.get(
            self._model_rate_limit_key(model, eff_target)
        )
        if model_rate is not None and model_rate.not_before > now:
            return "model_paused", eff_target

        # A probing circuit is exempt from the generic capacity and degraded
        # rejections below, but NOT from correctness limits: an explicit model
        # pause or an account-level cooldown still applies to it.
        if self._is_recovery_probe(
            model, provider=eff_provider, endpoint=eff_endpoint,
            account=eff_account, target_key=eff_target,
        ):
            if eff_target and self._target_pause_until(eff_target) > now:
                return "model_paused", eff_target
            if not is_shared and self._model_paused_until.get(model_key, 0.0) > now:
                return "model_paused", eff_target
            if self._is_in_cooldown():
                return "rate_limit_backoff", eff_target
            return "", eff_target

        if eff_target and self._target_pause_until(eff_target) > now:
            return "model_paused", eff_target

        if self._model_paused_until.get(model_key, 0.0) > now:
            if not is_shared or not eff_target:
                return "model_paused", eff_target

        if self._is_in_cooldown():
            return "rate_limit_backoff", eff_target
        return "", eff_target

    def _admission_failure_reason(
        self, client: str, priority: int, model: str = "",
        provider: Optional[str] = None, account: Optional[str] = None,
        endpoint: Optional[str] = None, target_key: Optional[str] = None,
        entry: Any = None,
    ) -> str:
        health_reason, eff_target = self._provider_health_reason(
            client, priority, model, provider=provider,
            account=account, endpoint=endpoint,
            target_key=target_key, entry=entry)
        if health_reason:
            return health_reason
        model_key = self._model_key(model)
        if self._health_state == "rate_limited":
            return "rate_limit_backoff" if priority > 0 else "admission_capacity"
        if self._health_state == "degraded" and priority >= 2:
            return "admission_capacity"
        if priority >= 2:
            max_bg = getattr(self.config, "max_concurrent_background", None)
            if max_bg is not None and max_bg > 0:
                bg_active = sum(self._active_by_priority.get(p, 0) for p in (2, 3))
                if bg_active >= max_bg:
                    return "background_capacity"
        max_conc = self._effective_max_concurrent(priority=priority)
        if model and self._active_by_model.get(model_key, 0) >= min(
            max_conc, self._model_limit(model, target_key=eff_target)
        ):
            return "model_capacity"
        if self._active_count >= max_conc or self._client_inflight.get(client, 0) >= self.config.max_concurrent_per_client:
            return "admission_capacity"
        return ""

    def _wall_time_for_deadline(self, deadline: float) -> str:
        if deadline <= 0:
            return ""
        remaining = max(0.0, deadline - self._clock())
        return datetime.fromtimestamp(time.time() + remaining).astimezone().isoformat()

    @staticmethod
    def _circuit_retry_signal(route: RouteCircuit, now: float) -> CircuitRetrySignal:
        """Return the circuit's typed retry signal.

        A scheduled OPEN-circuit recovery deadline and an occupied
        HALF_OPEN recovery probe are different facts. The first has a known
        deadline; the second has an outstanding attempt whose completion
        time is unknown. Advertising one second for the second case told
        the caller "come back in a second" for a probe that may run for
        minutes, and the caller obeyed it -- producing a retry storm against
        a route that could not admit it. The signal keeps the two apart.
        """
        return route.retry_signal(now)

    def retry_readiness(self, client: str, priority: int, model: str = "",
                        provider: Optional[str] = None,
                        account: Optional[str] = None,
                        endpoint: Optional[str] = None,
                        target_key: Optional[str] = None,
                        retry_deadline: Optional[float] = None) -> Dict[str, Any]:
        """Return the earliest known retry time and the current admission cause."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            reason = self._admission_failure_reason(
                client, priority, model,
                provider=provider, account=account,
                endpoint=endpoint, target_key=target_key,
            )
            route = self._route(
                model, provider=provider, account=account,
                endpoint=endpoint, target_key=target_key,
            )
            model_key = self._model_key(model)
            model_pause_until = self._model_paused_until.get(model_key, 0.0)
            model_pause_reason = self._model_pause_reason.get(model_key, "")
            known_cooldown = False
            not_before = now
            cooldown_not_before = now
            circuit_not_before = now
            scope = ""
            scope_source = ""
            rate_limit_reason = ""
            if target_key:
                t_pause = self._target_pause_until(target_key)
                if t_pause > now:
                    cooldown_not_before = max(cooldown_not_before, t_pause)
                    not_before = max(not_before, t_pause)
                    scope = "target"
                    scoped_rate = self._model_rate_limits.get(
                        self._model_rate_limit_key(model, target_key)
                    )
                    scope_source = (
                        scoped_rate.scope_source if scoped_rate is not None
                        else "unknown"
                    )
                    model_pause_until = max(model_pause_until, t_pause)
                    model_pause_reason = self._target_pause_reason_for(target_key, "429")
                    known_cooldown = True
            model_rate = self._model_rate_limits.get(
                self._model_rate_limit_key(model, target_key)
            )
            if model_rate is not None and model_rate.not_before > now:
                cooldown_not_before = max(cooldown_not_before, model_rate.not_before)
                not_before = max(not_before, model_rate.not_before)
                scope = "model"
                scope_source = model_rate.scope_source
                rate_limit_reason = model_rate.reason
                known_cooldown = True
            if self._account_rate_limit.not_before > now:
                cooldown_not_before = max(cooldown_not_before, self._account_rate_limit.not_before)
                not_before = max(not_before, self._account_rate_limit.not_before)
                scope = "unknown" if self._account_rate_limit.scope_source == "unknown" else "account"
                scope_source = self._account_rate_limit.scope_source
                rate_limit_reason = self._account_rate_limit.reason
                known_cooldown = True
            scoped_account = self._active_scoped_account_rate_state(
                target_key, provider=provider or "", account=account or "",
                now=now,
            )
            if scoped_account is not None:
                cooldown_not_before = max(cooldown_not_before, scoped_account.not_before)
                not_before = max(not_before, scoped_account.not_before)
                scope = (
                    "unknown" if scoped_account.scope_source == "unknown"
                    else "account"
                )
                scope_source = scoped_account.scope_source
                rate_limit_reason = scoped_account.reason
                known_cooldown = True
            if model_pause_until > now:
                if model_pause_reason == "429":
                    cooldown_not_before = max(cooldown_not_before, model_pause_until)
                not_before = max(not_before, model_pause_until)
                if model_pause_reason == "429":
                    state = self._model_rate_limits.get(
                        self._model_rate_limit_key(model, target_key)
                    )
                    scope = "model"
                    scope_source = state.scope_source if state else "header"
                    known_cooldown = True
            circuit_retry_state = ""
            circuit_retry_deadline_known = True
            if reason == "provider_circuit_open":
                signal = self._circuit_retry_signal(route, now)
                circuit_retry_state = signal.state
                circuit_retry_deadline_known = signal.deadline_known
                circuit_not_before = max(circuit_not_before, signal.not_before)
                not_before = max(not_before, signal.not_before)
            retry_after = max(0.0, not_before - now)
            return {
                "rejection_reason": reason,
                "retry_admission_reason": reason or "ready",
                "retry_after_seconds": retry_after if known_cooldown or reason == "provider_circuit_open" else 0.0,
                "retry_not_before_monotonic": not_before,
                "cooldown_not_before_monotonic": cooldown_not_before,
                "circuit_not_before_monotonic": circuit_not_before,
                # A KNOWN circuit deadline is a promise the gateway keeps: the
                # circuit will attempt a probe then. An UNKNOWN one is only a
                # bounded recheck floor, so a caller must not read it as a
                # schedule. The two are distinct facts and are reported as
                # such.
                "circuit_retry_state": circuit_retry_state,
                "circuit_retry_deadline_known": circuit_retry_deadline_known,
                "retry_not_before": self._wall_time_for_deadline(not_before) if not_before > now else "",
                "rate_limit_scope": scope,
                "rate_limit_scope_source": scope_source,
                "rate_limit_reason": rate_limit_reason or (
                    model_pause_reason if model_pause_reason == "429" else ""
                ),
                "known_cooldown": known_cooldown,
                "remaining_retry_budget_ms": (
                    max(0, int((retry_deadline - now) * 1000))
                    if retry_deadline is not None else None
                ),
                "cooldown_exceeds_retry_budget": bool(
                    retry_deadline is not None
                    and (
                        known_cooldown
                        and cooldown_not_before >= retry_deadline
                        or reason == "provider_circuit_open"
                        and circuit_retry_deadline_known
                        and circuit_not_before >= retry_deadline
                    )
                ),
                "model_pause_remaining_seconds": max(0.0, model_pause_until - now),
                "model_pause_reason": model_pause_reason,
            }
