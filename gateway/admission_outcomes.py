"""Admission controller implementation support."""
from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import random
import threading
import time
import weakref
from collections import OrderedDict, defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional

from gateway.observability.logentry import RequestLogEntry
from gateway.config import (
    GatewayConfig,
    MAX_GATEWAY_QUEUE_WAIT_SECONDS,
    RouteContext,
)
from gateway.routing import (
    _safe_provider_identifier,
    build_circuit_id,
    canonical_model_id,
    classify_failure,
    retry_after_seconds,
)
from gateway.usage import estimate_serialized_input_tokens


#: Maximum number of distinct MODEL identities tracked per controller. Model
#: identities are client-supplied, so an unbounded map lets a caller grow the
#: gateway's memory without limit. Eviction is LRU and never removes a live
#: reservation, an active cooldown, or a circuit that is not CLOSED.
MAX_MODEL_KEY_LENGTH = 128

from gateway.admission_route_state import RateLimitState, CapacityObservation
from gateway.admission_shared import (
    LATENCY_SERIES_VERSION, MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION,
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, _SharedReservationDenied,
    SharedAdmissionBudget, AdmissionDecision, SharedReservation,
    LogicalRequestTicket, is_gateway_draining,
)

class AdmissionOutcomesMixin:
    def _account_rate_limit_key(
        self, target_key: Optional[str] = None, *,
        provider: str = "", account: str = "",
    ) -> Optional[str]:
        """Key a declared account quota by the upstream provider/account pair."""
        if target_key:
            try:
                from gateway.router.target_identity import validate_pinned_target
                pinned = validate_pinned_target(
                    target_key, provider=provider, account=account,
                )
                provider = provider or pinned.provider
                account = account or pinned.account
            except (TypeError, ValueError):
                return None
        provider = str(provider or "").strip()
        account = str(account or "").strip()
        if not provider or not account:
            return None
        material = json.dumps([provider, account], separators=(",", ":"))
        return "@account:" + hashlib.sha256(material.encode("utf-8")).hexdigest()

    def _bounded_scoped_account_rate_state(self, key: str) -> Optional[RateLimitState]:
        state = self._scoped_account_rate_limits.pop(key, None)
        if state is None and len(self._scoped_account_rate_limits) >= self._max_scoped_account_rate_states:
            now = self._clock()
            for old_key, old_state in list(self._scoped_account_rate_limits.items()):
                if old_state.not_before <= now:
                    self._scoped_account_rate_limits.pop(old_key, None)
                    break
            if len(self._scoped_account_rate_limits) >= self._max_scoped_account_rate_states:
                return None
        if state is None:
            state = RateLimitState()
        self._scoped_account_rate_limits[key] = state
        return state

    def _active_scoped_account_rate_state(
        self, target_key: Optional[str] = None, *, provider: str = "",
        account: str = "", now: Optional[float] = None,
    ) -> Optional[RateLimitState]:
        """Return an active throttle for this upstream identity, if any.

        All admission decisions, queued waiters, success recovery, probes,
        and retry readback must use this lookup rather than a copied deadline.
        Unknown scope is represented by ``scope_source == "unknown"`` in the
        same scoped state; the authority remains this admission controller.
        """
        key = self._account_rate_limit_key(
            target_key, provider=provider, account=account,
        )
        if not key:
            return None
        state = self._scoped_account_rate_limits.get(key)
        if state is not None and state.not_before > (
            self._clock() if now is None else now
        ):
            return state
        return None

    def _model_rate_limit_key(self, model: str, target_key: Optional[str] = None) -> str:
        """Resolve model-scoped throttle state without crossing target owners."""
        if target_key:
            try:
                from gateway.router.target_identity import (
                    TargetIdentity, parse_target_identity,
                    serialize_target_identity,
                )
                pinned = parse_target_identity(target_key)
                # Provider-declared model limits are shared across endpoints
                # for the same provider/account/model tuple.
                scoped_target = serialize_target_identity(TargetIdentity(
                    provider=pinned.provider,
                    account=pinned.account,
                    model=pinned.model or model,
                ))
                digest = hashlib.sha256(scoped_target.encode("utf-8")).hexdigest()
                return "@target-model:" + digest
            except (TypeError, ValueError):
                pass
        return self._model_key(model)

    def _record_failure_capacity_observation(
        self, *, outcome: str, model: str, target_key: Optional[str],
        provider: str = "", account: str = "", environment: str = "",
        endpoint: str = "", workload_class: str = "default",
        admission_concurrency: Optional[int] = None,
        dispatch_concurrency: Optional[int] = None,
        dispatch_start_time: Optional[float] = None,
        dispatch_end_time: Optional[float] = None,
        queue_wait_ms: Optional[float] = None,
    ) -> None:
        """Record a physical failure only with the provenance actually known."""
        model_key = self._model_key(model)
        self._record_capacity_observation(CapacityObservation(
            target_key=str(target_key) if target_key else model_key,
            workload_class=str(workload_class or "default"),
            outcome=outcome,
            admission_concurrency=(
                int(admission_concurrency) if admission_concurrency is not None
                else int(self._active_by_model.get(model_key, 0) or 0)
            ),
            dispatch_concurrency=(
                int(dispatch_concurrency)
                if dispatch_concurrency is not None else None
            ),
            concurrency_at_dispatch=(
                int(dispatch_concurrency)
                if dispatch_concurrency is not None else None
            ),
            queue_wait_ms=(float(queue_wait_ms) if queue_wait_ms is not None else None),
            observed_at=self._clock(),
            provider=str(provider or getattr(self.config, "provider_id", "") or ""),
            account=str(account or self.account or ""),
            model=str(model or ""),
            environment=str(environment or getattr(self, "environment", "") or ""),
            endpoint=str(endpoint or ""),
            dispatch_start_time=dispatch_start_time,
            dispatch_end_time=dispatch_end_time,
        ))

    def _capacity_probe_block_reason(self, obs: CapacityObservation) -> str:
        """Keep planner exploration behind existing rate/circuit safety gates."""
        now = self._clock()
        if getattr(self, "_adaptive_frozen", False):
            return "adaptive_frozen"
        if getattr(self, "_draining", False) or getattr(self, "_shutdown", False):
            return "gateway_draining"
        if self.has_active_target_capacity_override(obs.target_key):
            return "operator_override_active"
        if self._is_in_cooldown():
            return "account_rate_limit"
        scoped_account = self._active_scoped_account_rate_state(
            obs.target_key, provider=obs.provider, account=obs.account,
            now=now,
        )
        if scoped_account is not None:
            return "account_rate_limit"
        model_key = self._model_key(obs.model)
        rate_key = self._model_rate_limit_key(obs.model, obs.target_key)
        model_rate = self._model_rate_limits.get(rate_key)
        if model_rate is not None and model_rate.not_before > now:
            return "model_rate_limit"
        if self._health_state in {"degraded", "rate_limited"}:
            return "provider_health"
        if obs.environment:
            try:
                from gateway.credentials import route_state
                disabled, _reason, _version = route_state.route_disabled(obs.environment)
                if disabled:
                    return "route_disabled"
            except Exception:
                return "route_policy_unavailable"
        if self._model_paused_until.get(model_key, 0.0) > now:
            return "model_pause"
        target_pause = self._target_pause_until(obs.target_key)
        if target_pause > now:
            return "target_pause"
        pinned_target = None
        try:
            from gateway.router.target_identity import parse_target_identity
            parse_target_identity(obs.target_key)
            pinned_target = obs.target_key
        except (TypeError, ValueError):
            pass
        try:
            route = self._route(
                obs.model, provider=obs.provider, endpoint=obs.endpoint,
                account=obs.account, target_key=pinned_target,
            )
        except (TypeError, ValueError):
            return "invalid_target_identity"
        if route.state != "CLOSED":
            return "circuit_" + route.state.lower()
        return ""

    def _bounded_model_rate_state(self, model_key: str) -> Optional[RateLimitState]:
        state = self._model_rate_limits.pop(model_key, None)
        if state is None and len(self._model_rate_limits) >= self._max_model_rate_limit_states:
            now = self._clock()
            for old_key, old_state in list(self._model_rate_limits.items()):
                if old_state.not_before <= now:
                    self._model_rate_limits.pop(old_key, None)
                    break
            if len(self._model_rate_limits) >= self._max_model_rate_limit_states:
                return None
        if state is None:
            state = RateLimitState()
        self._model_rate_limits[model_key] = state
        return state

    def _rate_limit_duration(self, state: RateLimitState, now: float,
                             retry_after: Optional[str]) -> float:
        reset_after = max(0.0, self.config.rate_limit_streak_reset_seconds)
        if state.last_failure_at and now - state.last_failure_at >= reset_after:
            state.failure_streak = 0
        state.failure_streak += 1
        state.last_failure_at = now
        parsed_retry_after = retry_after_seconds(retry_after)
        if parsed_retry_after is not None:
            # Retry-After is provider evidence. Do not apply negative jitter
            # that could send another request before the provider permits it.
            return min(self.config.cooldown_max_seconds, parsed_retry_after)
        base = self.config.cooldown_base_seconds * (
            self.config.cooldown_multiplier ** (state.failure_streak - 1)
        )
        jitter = base * self.config.cooldown_jitter * (2 * random.random() - 1)
        return min(self.config.cooldown_max_seconds, max(0.0, base + jitter))

    def report_429(self, retry_after: Optional[str] = None, model: str = "",
                   scope: str = "unknown", scope_source: str = "unknown",
                   target_key: Optional[str] = None, provider: str = "",
                   account: str = "", environment: str = "",
                   endpoint: str = "", workload_class: str = "default",
                   admission_concurrency: Optional[int] = None,
                   dispatch_concurrency: Optional[int] = None,
                   dispatch_start_time: Optional[float] = None,
                   dispatch_end_time: Optional[float] = None,
                   queue_wait_ms: Optional[float] = None):
        """Record a provider 429 in the admission controller's scoped authority.

        Declared account and model scopes use their provider-validated target
        scope. Unknown declared scope is also conservatively limited to a
        validated provider/account identity when the executable target is
        known. Missing or unvalidated identity, or bounded scoped-state
        saturation, falls back to the controller-wide record rather than
        authorizing another upstream.
        """
        with self._condition:
            now = self._clock()
            effective_scope = scope if scope in {"account", "model"} else "unknown"
            if effective_scope == "model" and not target_key:
                effective_scope = "unknown"
                scope_source = "unknown"
            if effective_scope == "model" and target_key:
                try:
                    from gateway.router.target_identity import validate_pinned_target
                    identity = validate_pinned_target(
                        target_key, provider=provider, account=account,
                        model=model,
                    )
                    if not identity.provider.strip() or not identity.account.strip():
                        raise ValueError("incomplete_target_identity")
                except (TypeError, ValueError):
                    effective_scope = "unknown"
                    scope_source = "unknown"
                    # No conflicting field may select a scoped fallback.
                    target_key = None
                    provider = account = ""
            if effective_scope == "model" and not model:
                # The provider declared model scope, but this request has no
                # model key. Enforce conservatively without claiming an
                # account-wide provider limit.
                effective_scope = "unknown"
                scope_source = "unknown"
            if effective_scope == "model" and model:
                model_key = self._model_key(model)
                rate_key = self._model_rate_limit_key(model, target_key)
                state = self._bounded_model_rate_state(rate_key)
                overflow = state is None
                if state is None:
                    # Never evict a live provider restriction to make room.
                    # Saturation falls back to the existing conservative
                    # controller-wide throttle authority.
                    state = self._account_rate_limit
                    self._health_state = "rate_limited"
                    state.scope_source = "unknown"
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = (scope_source if not overflow and scope_source in {"header", "body"} else "unknown")
                state.reason = "model_rate_limit_table_exhausted" if overflow else "upstream_429"
                try:
                    from gateway.router.target_identity import parse_target_identity
                    identity = parse_target_identity(target_key or "")
                    state.provider = identity.provider
                    state.account = identity.account
                    state.environment = identity.environment
                    state.model = identity.model or model
                except (TypeError, ValueError):
                    state.provider = str(provider or getattr(self.config, "provider_id", "") or "")
                    state.account = str(account or self.account or "")
                    state.environment = str(environment or getattr(self, "environment", "") or "")
                    state.model = str(model or "")
                if target_key and hasattr(self, "_pause_target"):
                    self._pause_target(target_key, state.not_before, "429")
                is_shared = hasattr(self, "_is_shared_capacity_scope") and self._is_shared_capacity_scope(model_key)
                if not target_key and not is_shared:
                    self._model_paused_until[model_key] = max(
                        self._model_paused_until.get(model_key, 0.0), state.not_before
                    )
                    self._model_pause_reason[model_key] = "429"
                elif hasattr(self, "_registered_scope_targets") and hasattr(self, "_all_targets_paused"):
                    targets = self._registered_scope_targets(model_key)
                    if self._all_targets_paused(targets, now):
                        self._model_paused_until[model_key] = max(
                            self._model_paused_until.get(model_key, 0.0), state.not_before
                        )
                        self._model_pause_reason[model_key] = "429"
                # A paused route returns through one controlled probe, even
                # if it had previously grown beyond one concurrent request.
                # However, on a shared scope with independently healthy targets,
                # a single target's failure must not contract the shared cap
                # unless affirmative evidence shows the shared scope itself is failing.
                can_contract = (
                    not hasattr(self, "_can_contract_shared_scope")
                    or self._can_contract_shared_scope(model_key, target_key)
                )
                if can_contract and self._legacy_capacity_mutations_enabled():
                    self._set_model_limit(model_key, 1)
                    self._model_capacity_reduction_reason[model_key] = "availability_failure"
                    self._model_normalized_successes[model_key] = 0
                    self._model_successes[model_key] = 0
                # Model-scoped throttle state was just created/updated: keep
                # it pinned in the LRU index as recently used.
                self._touch_model(model_key)
            else:
                state = self._account_rate_limit
                overflow = False
                # Unknown scope does not authorize unrelated providers. A
                # validated provider/account target is conservatively
                # throttled in the existing scoped-account authority.
                account_key = (
                    self._account_rate_limit_key(
                        target_key, provider=provider, account=account,
                    ) if target_key else None
                )
                if account_key:
                    state = self._bounded_scoped_account_rate_state(account_key)
                    if state is None:
                        overflow = True
                        # Explicit bounded overflow policy: never evict a live
                        # provider deadline. Conservatively widen this one
                        # event to the controller-wide fallback so unrelated
                        # targets still face a bounded, explicit outage.
                        account_key = None
                        state = self._account_rate_limit
                        self._health_state = "rate_limited"
                        state.scope_source = "unknown"
                prior_overflow_active = (
                    state is self._account_rate_limit and state.not_before > now
                    and state.reason in {"scoped_account_rate_limit_table_exhausted", "model_rate_limit_table_exhausted"}
                )
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = (scope_source if account_key and scope_source in {"header", "body"} else "unknown")
                if overflow:
                    state.reason = "scoped_account_rate_limit_table_exhausted"
                elif not prior_overflow_active:
                    state.reason = "upstream_429"
                if account_key:
                    try:
                        from gateway.router.target_identity import parse_target_identity
                        identity = parse_target_identity(target_key or "")
                        state.provider = identity.provider
                        state.account = identity.account
                        state.environment = identity.environment
                    except (TypeError, ValueError):
                        state.provider = str(provider or "")
                        state.account = str(account or "")
                        state.environment = str(environment or "")
                if not account_key:
                    self._health_state = "rate_limited"
            if model:
                try:
                    self._record_failure_capacity_observation(
                        outcome="429", model=model, target_key=target_key,
                        provider=provider, account=account,
                        environment=environment, endpoint=endpoint,
                        workload_class=workload_class,
                        admission_concurrency=admission_concurrency,
                        dispatch_concurrency=dispatch_concurrency,
                        dispatch_start_time=dispatch_start_time,
                        dispatch_end_time=dispatch_end_time,
                        queue_wait_ms=queue_wait_ms,
                    )
                except Exception:
                    pass
            self._last_429_time = now
            self._last_retry_after = retry_after or ""
            self._total_429s += 1
            self._recent_429_window.append(now)
            self._condition.notify_all()

    def report_5xx(self, status: int = 503, model: str = "",
                   target_key: Optional[str] = None,
                   endpoint: Optional[str] = None, provider: str = "",
                   account: str = "", environment: str = "",
                   workload_class: str = "default",
                   admission_concurrency: Optional[int] = None,
                   dispatch_concurrency: Optional[int] = None,
                   dispatch_start_time: Optional[float] = None,
                   dispatch_end_time: Optional[float] = None,
                   queue_wait_ms: Optional[float] = None):
        """Report a 5xx error. May trigger degraded state."""
        with self._condition:
            now = self._clock()
            self._5xx_timestamps.append(now)
            self._recent_5xx_window.append(now)
            self._total_5xxs += 1
            self._prune_windows()
            self._route(model, target_key=target_key, endpoint=endpoint).record_failure(
                "upstream_5xx", status, now
            )
            if model:
                model_key = self._model_key(model)
                can_contract = (
                    not hasattr(self, "_can_contract_shared_scope")
                    or self._can_contract_shared_scope(model_key, target_key)
                )
                if can_contract and self._legacy_capacity_mutations_enabled():
                    self._set_model_limit(model_key, 1)
                    self._model_successes[model_key] = 0
                    self._model_capacity_reduction_reason[model_key] = "availability_failure"
                    self._model_normalized_successes[model_key] = 0
                self._recent_5xx_by_model[model_key].append(now)
                self._touch_model(model_key)
                try:
                    self._record_failure_capacity_observation(
                        outcome="5xx", model=model, target_key=target_key,
                        provider=provider, account=account,
                        environment=environment, endpoint=endpoint or "",
                        workload_class=workload_class,
                        admission_concurrency=admission_concurrency,
                        dispatch_concurrency=dispatch_concurrency,
                        dispatch_start_time=dispatch_start_time,
                        dispatch_end_time=dispatch_end_time,
                        queue_wait_ms=queue_wait_ms,
                    )
                except Exception:
                    pass
            else:
                self._recent_5xx_unattributed.append(now)

            # Degrade the whole environment only on evidence that the failure is
            # broader than one model. A single model's streak is already
            # contained by that model's own limit and its own circuit; degrading
            # every other model to ``degraded_max_concurrent`` because one route
            # is unhealthy removes capacity that was never in question. The
            # bounded environment-wide cap still applies once breadth is
            # established, so a genuinely upstream-wide outage is still bounded.
            # ``_environment_degraded`` is the single eligibility decision shared
            # with report_transport_error and cooldown recovery.
            if (self._health_state == "healthy"
                    and self._environment_degraded()):
                self._health_state = "degraded"
                self._degraded_since = self._clock()

            self._condition.notify_all()

    def report_transport_error(self, error_type: str = "unknown", model: str = "",
                               target_key: Optional[str] = None,
                               endpoint: Optional[str] = None,
                               provider: str = "", account: str = "",
                               environment: str = "",
                               workload_class: str = "default",
                               admission_concurrency: Optional[int] = None,
                               dispatch_concurrency: Optional[int] = None,
                               dispatch_start_time: Optional[float] = None,
                               dispatch_end_time: Optional[float] = None,
                               queue_wait_ms: Optional[float] = None):
        """Report a transport/TLS error."""
        with self._condition:
            lowered = (error_type or "").lower()
            if model and (
                "keypoolexhausted" in lowered
                or "allcircuitsopen" in lowered
                or "all provider circuits" in lowered
            ):
                model_key = self._model_key(model)
                duration = self.config.circuit_breaker_recovery_seconds
                now = self._clock()
                if target_key and hasattr(self, "_pause_target"):
                    self._pause_target(
                        target_key, now + duration, "provider_route_exhausted"
                    )
                is_shared = hasattr(self, "_is_shared_capacity_scope") and self._is_shared_capacity_scope(model_key)
                if not is_shared:
                    self._model_paused_until[model_key] = max(
                        self._model_paused_until.get(model_key, 0.0),
                        now + duration,
                    )
                    self._model_pause_reason[model_key] = "provider_route_exhausted"
                elif hasattr(self, "_registered_scope_targets") and hasattr(self, "_all_targets_paused"):
                    targets = self._registered_scope_targets(model_key)
                    if self._all_targets_paused(targets, now):
                        self._model_paused_until[model_key] = max(
                            self._model_paused_until.get(model_key, 0.0),
                            now + duration,
                        )
                        self._model_pause_reason[model_key] = "provider_route_exhausted"
                can_contract = (
                    not hasattr(self, "_can_contract_shared_scope")
                    or self._can_contract_shared_scope(model_key, target_key)
                )
                if can_contract and self._legacy_capacity_mutations_enabled():
                    self._set_model_limit(model_key, 1)
                    self._model_capacity_reduction_reason[model_key] = "availability_failure"
                    self._model_normalized_successes[model_key] = 0
                    self._model_successes[model_key] = 0
                self._touch_model(model_key)
            self._total_transport_errors += 1
            self._recent_transport_error_window.append(self._clock())
            if model:
                self._recent_transport_error_by_model[self._model_key(model)].append(
                    self._clock()
                )
            self._prune_windows()
            category = classify_failure(0, error_type)
            self._route(model, target_key=target_key, endpoint=endpoint).record_failure(category, 0, self._clock())
            if model:
                model_key = self._model_key(model)
                can_contract = (
                    not hasattr(self, "_can_contract_shared_scope")
                    or self._can_contract_shared_scope(model_key, target_key)
                )
                if can_contract and self._legacy_capacity_mutations_enabled():
                    self._set_model_limit(model_key, (
                        1 if category == "provider_route_exhausted"
                        else max(1, self._model_limit(model) // 2)
                    ))
                    self._model_successes[model_key] = 0
                    self._model_capacity_reduction_reason[model_key] = "availability_failure"
                    self._model_normalized_successes[model_key] = 0
                self._touch_model(model_key)
                try:
                    self._record_failure_capacity_observation(
                        outcome="transport_error", model=model,
                        target_key=target_key, provider=provider,
                        account=account, environment=environment,
                        endpoint=endpoint or "",
                        workload_class=workload_class,
                        admission_concurrency=admission_concurrency,
                        dispatch_concurrency=dispatch_concurrency,
                        dispatch_start_time=dispatch_start_time,
                        dispatch_end_time=dispatch_end_time,
                        queue_wait_ms=queue_wait_ms,
                    )
                except Exception:
                    pass
            # A single model's transport fault opens only that model's circuit and
            # collapses its own limit; it must not degrade the whole environment.
            # Environment-wide degradation uses the same breadth decision as
            # report_5xx, so one model failing transport cannot contract healthy
            # models. Only a second distinct model (or an unattributed streak)
            # degrades.
            if self._health_state == "healthy" and self._environment_degraded():
                self._health_state = "degraded"
                self._degraded_since = self._degraded_since or self._clock()
            self._condition.notify_all()

    def _migrate_latency_series(self, model_key: str) -> None:
        """Drop v1 mixed-unit contraction state (never migrate it)."""
        if self._model_latency_version.get(model_key) == LATENCY_SERIES_VERSION:
            return
        self._model_ewma_latency.pop(model_key, None)
        self._model_latency_baseline.pop(model_key, None)
        samples = self._model_latency_samples.get(model_key)
        if samples is not None:
            try:
                samples.clear()
            except Exception:
                pass
        self._model_decode_ewma.pop(model_key, None)
        self._model_decode_baseline.pop(model_key, None)
        decode_samples = self._model_decode_samples.get(model_key)
        if decode_samples is not None:
            try:
                decode_samples.clear()
            except Exception:
                pass
        self._model_latency_basis.pop(model_key, None)
        self._model_latency_version[model_key] = LATENCY_SERIES_VERSION

    def _record_service_observation(self, model_key: str, seconds: float) -> None:
        """Record raw service seconds (observability only, never contracts)."""
        samples = self._model_service_samples.setdefault(
            model_key,
            deque(maxlen=max(1, self.config.latency_baseline_window)),
        )
        samples.append(max(0.0, seconds))
        previous = self._model_service_ewma.get(model_key)
        alpha = 0.2
        current = samples[-1]
        self._model_service_ewma[model_key] = (
            current if previous is None else alpha * current + (1 - alpha) * previous
        )
        self._bump_latency_observations(model_key, "raw")
        self._touch_model(model_key)

    def _record_ttft_observation(self, model_key: str, seconds: float) -> None:
        """Record first-semantic-event seconds (observability only)."""
        samples = self._model_ttft_samples.setdefault(
            model_key,
            deque(maxlen=max(1, self.config.latency_baseline_window)),
        )
        val = max(0.0, seconds)
        samples.append(val)
        previous = self._model_ttft_ewma.get(model_key)
        alpha = 0.2
        self._model_ttft_ewma[model_key] = (
            val if previous is None else alpha * val + (1.0 - alpha) * previous
        )

    def _record_generation_observation(self, model_key: str, seconds: float) -> None:
        """Record generation/decode seconds."""
        samples = self._model_generation_samples.setdefault(
            model_key,
            deque(maxlen=max(1, self.config.latency_baseline_window)),
        )
        val = max(0.0, seconds)
        samples.append(val)
        previous = self._model_generation_ewma.get(model_key)
        alpha = 0.2
        self._model_generation_ewma[model_key] = (
            val if previous is None else alpha * val + (1.0 - alpha) * previous
        )

    def _record_capacity_observation(self, obs: CapacityObservation) -> None:
        """Record typed attempt outcome for capacity planning."""
        # A syntactically valid but enormous client model ID may still pass
        # through to a provider. Do not retain a multi-megabyte executable
        # identity in bounded adaptive history; the configured admission
        # ceiling remains authoritative for this non-adaptable identity.
        if len(str(obs.target_key or "")) > 4096:
            return
        samples = self._model_observations.setdefault(
            obs.target_key,
            deque(maxlen=max(1, self.config.latency_baseline_window)),
        )
        samples.append(obs)
        scope = self._resolve_admission_scope(obs.target_key, getattr(obs, "model", ""))
        if scope != obs.target_key:
            self._model_observations.setdefault(
                scope,
                deque(maxlen=max(1, self.config.latency_baseline_window)),
            ).append(obs)
        # Unique ownership must be affirmatively established by the route/target registry
        has_unique_ownership = (
            hasattr(self, "_has_unique_scope_ownership")
            and self._has_unique_scope_ownership(scope, obs.target_key)
        )
        is_ambiguous = not has_unique_ownership
        planner = getattr(self, "_capacity_planner", None)
        if planner is not None:
            try:
                planner.record_observation(obs)
                limit = self._model_limit(scope)
                ceiling = self.config.model_max_concurrent or self.config.max_concurrent_global
                queue_depth = sum(
                    1 for queued in self._queue
                    if self._model_key(queued[3]) == scope
                )
                now = self._clock()
                outcome_history = self._model_admission_outcomes.get(scope, ())
                recent_outcomes = [
                    outcome for observed_at, outcome in outcome_history
                    if observed_at > now - 60.0
                ]
                recent_admissions = sum(
                    1 for outcome in recent_outcomes if outcome == "admitted"
                )
                recent_timeouts = sum(
                    1 for outcome in recent_outcomes if outcome == "queue_timeout"
                )
                completions = sum(
                    1 for completed_at in self._model_completed_success_timestamps.get(scope, ())
                    if completed_at > now - 60.0
                )
                output_tokens = sum(
                    int(tokens) for observed_at, tokens
                    in self._model_success_token_observations.get(scope, ())
                    if observed_at > now - 60.0 and tokens > 0
                )
                queue_timeout_rate = (
                    recent_timeouts / (recent_admissions + recent_timeouts)
                    if recent_admissions + recent_timeouts else 0.0
                )
                decision = planner.evaluate(
                    obs.target_key,
                    limit,
                    ceiling,
                    admission_scope=scope,
                    is_ambiguous=is_ambiguous,
                    probe_block_reason=self._capacity_probe_block_reason(obs),
                    queue_depth=queue_depth,
                    queue_timeout_rate=queue_timeout_rate,
                    queue_timeout_count=recent_timeouts,
                    accepted_demand_per_second=(recent_admissions + recent_timeouts) / 60.0,
                    completed_per_second=completions / 60.0,
                    output_tokens_per_second=output_tokens / 60.0,
                    floor_residency_seconds=max(
                        0.0, now - self._model_limit_at_floor_since.get(scope, now)
                    ) if limit <= 1 else 0.0,
                )
                planner.apply_decision(decision, self, lock_held=True)
                if scope != obs.target_key:
                    with getattr(planner, "_lock", threading.Lock()):
                        planner._last_decisions[scope] = decision
            except Exception:
                pass

    def _bump_latency_observations(self, model_key: str, kind: str) -> None:
        counts = self._model_latency_observations.setdefault(
            model_key, {"normalized": 0, "raw": 0})
        try:
            counts[kind] = int(counts.get(kind, 0) or 0) + 1
        except Exception:
            pass

    def _latency_observation_count(self, model_key: str, kind: str) -> int:
        try:
            return int(
                self._model_latency_observations.get(model_key, {}).get(kind, 0)
                or 0)
        except (TypeError, ValueError):
            return 0

    def _latency_contraction_ratio(self, model: str, model_key: str) -> float:
        """Per-model contraction threshold, falling back to the global ratio."""
        try:
            overrides = getattr(
                self.config, "latency_contraction_ratio_by_model", None) or {}
            # Canonical bounded key first (operator writes canonical ids),
            # then raw model string for robustness.
            for key in (model_key, model):
                if key in overrides:
                    return float(overrides[key])
        except (TypeError, ValueError):
            pass
        return float(self.config.latency_contraction_ratio)

    def report_success(self, model: str = "", latency_seconds: Optional[float] = None,
                       output_tokens: Optional[int] = None,
                       time_to_first_token_seconds: Optional[float] = None,
                       concurrency_at_dispatch: Optional[int] = None,
                       queue_wait_ms: Optional[float] = None,
                       workload_class: Optional[str] = None,
                       provider: str = "",
                       account: str = "",
                       environment: str = "",
                       endpoint: str = "",
                       admission_concurrency: Optional[int] = None,
                       dispatch_concurrency: Optional[int] = None,
                       dispatch_start_time: Optional[float] = None,
                       dispatch_end_time: Optional[float] = None,
                       target_key: Optional[str] = None):
        """Report a successful response.

        ``latency_seconds`` is upstream service time, with the gateway queue wait
        excluded. ``output_tokens`` must be the ACTUAL provider-reported
        count (the call site passes only reported usage; estimates never
        reach here). Two typed series are maintained per model and never
        mixed: raw service seconds (observability only, always recorded)
        and seconds per output token (the ONLY series that may contract
        the limit, and only for generations at or above
        MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION actual tokens). Missing or
        short usage records raw duration and is excluded from
        token-normalized contraction decisions.
        """
        with self._condition:
            now = self._clock()
            reset_after = max(0.0, self.config.rate_limit_streak_reset_seconds)
            account_state = self._account_rate_limit
            if account_state.last_failure_at and now >= account_state.not_before:
                if now - account_state.last_failure_at >= reset_after:
                    account_state.failure_streak = 0
                else:
                    account_state.failure_streak = max(0, account_state.failure_streak - 1)
            account_key = self._account_rate_limit_key(
                target_key, provider=provider, account=account,
            )
            scoped_account_state = (
                self._scoped_account_rate_limits.get(account_key)
                if account_key else None
            )
            if (scoped_account_state is not None
                    and scoped_account_state.last_failure_at
                    and now >= scoped_account_state.not_before):
                if now - scoped_account_state.last_failure_at >= reset_after:
                    scoped_account_state.failure_streak = 0
                else:
                    scoped_account_state.failure_streak = max(
                        0, scoped_account_state.failure_streak - 1
                    )
            model_key = self._model_key(model)
            model_state = self._model_rate_limits.get(
                self._model_rate_limit_key(model, target_key)
            )
            if model_state and model_state.last_failure_at and now >= model_state.not_before:
                if now - model_state.last_failure_at >= reset_after:
                    model_state.failure_streak = 0
                else:
                    model_state.failure_streak = max(0, model_state.failure_streak - 1)
            self._route(model, target_key=target_key, endpoint=endpoint).record_success(now)
            if hasattr(self, "_scope_failure_ledger") and target_key:
                scope = self._resolve_admission_scope(target_key, model)
                self._scope_failure_ledger.clear(scope, target_key)
            active_model_throttle = bool(
                model_state is not None and model_state.reason == "upstream_429"
                and model_state.not_before > now
            )
            if (target_key and not active_model_throttle
                    and hasattr(self, "_clear_target_pause")):
                self._clear_target_pause(target_key)
            if model:
                self._model_completed_success_timestamps.setdefault(
                    model_key, deque(maxlen=512)
                ).append(now)
                # ``contract`` records when the legacy latency signal would
                # previously have contracted. The signal remains diagnostic;
                # only planner concurrency/throughput evidence may alter the
                # cap based on latency. ``degraded`` still blocks recovery until
                # normalized service evidence improves.
                contract = False
                degraded = False
                latency = -1.0
                actual_tokens = 0
                try:
                    actual_tokens = int(output_tokens or 0)
                except (TypeError, ValueError):
                    actual_tokens = 0
                if actual_tokens > 0:
                    token_history = self._model_success_token_observations.setdefault(
                        model_key, deque(maxlen=512)
                    )
                    token_history.append((now, actual_tokens))
                if latency_seconds is not None and latency_seconds >= 0:
                    raw_latency = float(latency_seconds)
                    self._migrate_latency_series(model_key)
                    self._record_service_observation(model_key, raw_latency)

                    ttft = (
                        float(time_to_first_token_seconds)
                        if (time_to_first_token_seconds is not None
                            and time_to_first_token_seconds >= 0)
                        else None
                    )
                    if ttft is not None:
                        self._record_ttft_observation(model_key, ttft)

                    generation_seconds = None
                    if ttft is not None and 0.0 <= ttft <= raw_latency:
                        generation_seconds = max(0.0, raw_latency - ttft)
                        self._record_generation_observation(
                            model_key, generation_seconds)

                    adm_c = (
                        int(admission_concurrency)
                        if admission_concurrency is not None
                        else int(self._active_by_model.get(model_key, 0) or 0)
                    )
                    disp_c = (
                        int(dispatch_concurrency)
                        if dispatch_concurrency is not None
                        else (
                            int(concurrency_at_dispatch)
                            if concurrency_at_dispatch is not None
                            else None
                        )
                    )
                    effective_workload = str(workload_class or "default")
                    effective_queue_wait = (
                        float(queue_wait_ms)
                        if queue_wait_ms is not None
                        else None
                    )
                    eff_prov = str(provider or getattr(self.config, "provider_id", "") or "")
                    eff_acc = str(account or getattr(self, "account", "") or "")
                    eff_env = str(environment or getattr(self, "environment", "") or "")
                    eff_mod = str(model or "")
                    eff_ep = str(endpoint or "")
                    eff_target_key = str(target_key) if target_key else model_key

                    obs = CapacityObservation(
                        target_key=eff_target_key,
                        workload_class=effective_workload,
                        outcome="success",
                        admission_concurrency=adm_c,
                        dispatch_concurrency=disp_c,
                        concurrency_at_dispatch=disp_c,
                        queue_wait_ms=effective_queue_wait,
                        first_semantic_ms=(ttft * 1000.0) if ttft is not None else None,
                        generation_ms=(generation_seconds * 1000.0) if generation_seconds is not None else None,
                        upstream_service_ms=raw_latency * 1000.0,
                        output_tokens=actual_tokens if actual_tokens > 0 else None,
                        usage_provenance="reported" if actual_tokens > 0 else "none",
                        observed_at=now,
                        provider=eff_prov,
                        account=eff_acc,
                        model=eff_mod,
                        environment=eff_env,
                        endpoint=eff_ep,
                        dispatch_start_time=dispatch_start_time,
                        dispatch_end_time=dispatch_end_time,
                    )
                    self._record_capacity_observation(obs)

                    basis_name = ""
                    if (actual_tokens
                            >= MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION
                            and raw_latency > 0):
                        if generation_seconds is not None:
                            basis_name = "decode_seconds_per_output_token"
                            latency = generation_seconds / float(actual_tokens)
                        else:
                            basis_name = "seconds_per_output_token"
                            latency = raw_latency / float(actual_tokens)
                        self._model_latency_basis[model_key] = basis_name
                    else:
                        # Missing or short usage: raw duration is already
                        # recorded above for observability. It must never
                        # enter the token-normalized contraction series.
                        self._model_latency_basis.setdefault(
                            model_key, "service_seconds_observed_only")
                        latency = -1.0
                        basis_name = "service_seconds_observed_only"

                    if latency < 0:
                        # Raw-only observation (missing or short usage):
                        # observability recorded above; nothing enters
                        # the contraction series and no contraction is
                        # evaluated.
                        contract = False
                    elif basis_name == "decode_seconds_per_output_token":
                        self._model_normalized_successes[model_key] = (
                            self._model_normalized_successes.get(model_key, 0) + 1
                        )
                        previous = self._model_decode_ewma.get(model_key)
                        alpha = 0.2
                        self._model_decode_ewma[model_key] = (
                            latency if previous is None else alpha * latency + (1.0 - alpha) * previous
                        )
                        samples = self._model_decode_samples.setdefault(
                            model_key,
                            deque(maxlen=max(1, self.config.latency_baseline_window)),
                        )
                        self._bump_latency_observations(model_key, "normalized")
                        ordered = sorted(samples)
                        baseline = ordered[len(ordered) // 2] if ordered else 0.0
                        ratio = self._latency_contraction_ratio(model, model_key)
                        degraded = (
                            len(samples) >= max(1, self.config.latency_baseline_min_samples)
                            and baseline > 0
                            and self._model_decode_ewma.get(model_key, float("inf"))
                            > baseline * ratio
                        )
                        if not degraded:
                            samples.append(latency)
                            ordered = sorted(samples)
                            baseline = ordered[len(ordered) // 2]
                        self._model_decode_baseline[model_key] = baseline
                        self._touch_model(model_key)
                        contract = (
                            degraded
                            and now - self._model_last_contraction.get(
                                model_key, float("-inf")
                            )
                            >= self.config.latency_contraction_hold_seconds
                        )
                    else:
                        # basis_name == "seconds_per_output_token"
                        self._model_normalized_successes[model_key] = (
                            self._model_normalized_successes.get(model_key, 0) + 1
                        )
                        previous = self._model_ewma_latency.get(model_key)
                        alpha = 0.2
                        self._model_ewma_latency[model_key] = (
                            latency if previous is None else alpha * latency + (1.0 - alpha) * previous
                        )
                        samples = self._model_latency_samples.setdefault(
                            model_key,
                            deque(maxlen=max(1, self.config.latency_baseline_window)),
                        )
                        self._bump_latency_observations(model_key, "normalized")
                        ordered = sorted(samples)
                        baseline = ordered[len(ordered) // 2] if ordered else 0.0
                        ratio = self._latency_contraction_ratio(model, model_key)
                        degraded = (
                            len(samples) >= max(1, self.config.latency_baseline_min_samples)
                            and baseline > 0
                            and self._model_ewma_latency.get(model_key, float("inf"))
                            > baseline * ratio
                        )
                        if not degraded:
                            samples.append(latency)
                            ordered = sorted(samples)
                            baseline = ordered[len(ordered) // 2]
                        self._model_latency_baseline[model_key] = baseline
                        self._touch_model(model_key)
                        contract = (
                            degraded
                            and now - self._model_last_contraction.get(
                                model_key, float("-inf")
                            )
                            >= self.config.latency_contraction_hold_seconds
                        )
                        contract = (
                            degraded
                            and now - self._model_last_contraction.get(
                                model_key, float("-inf")
                            )
                            >= self.config.latency_contraction_hold_seconds
                        )
                    if contract:
                        # Latency alone cannot establish that lowering the cap
                        # improves completed throughput. Capacity changes based
                        # on latency must come from the planner's measured
                        # concurrency comparison (and only in enforce mode).
                        # Keep a bounded diagnostic that the legacy signal
                        # fired but did not mutate the active limit.
                        self._latency_contraction_noops[model_key] = (
                            self._latency_contraction_noops.get(model_key, 0) + 1
                        )
                        self._model_last_contraction_noop_detail[model_key] = {
                            "basis": self._model_latency_basis.get(
                                model_key, "seconds_per_output_token"),
                            "normalized_observations": self._latency_observation_count(
                                model_key, "normalized"),
                            "at": now,
                            "noop_at_limit": False,
                            "reason": "requires_measured_capacity_evidence",
                            "noop_contractions": self._latency_contraction_noops[model_key],
                        }
                self._model_successes[model_key] = (
                    self._model_successes.get(model_key, 0) + 1
                )
                self._touch_model(model_key)

                current_limit = self._model_limit(model)
                default_limit = max(1, self.config.max_concurrent_per_model or self.config.max_concurrent_global)
                ceiling = self.config.model_max_concurrent or self.config.max_concurrent_global
                reduction_reason = self._model_capacity_reduction_reason.get(model_key, "")

                eligible = False
                recovery_reason = ""
                if (
                    self._legacy_capacity_mutations_enabled()
                    and not degraded
                    and now - self._model_last_recovery.get(
                        model_key, 0.0
                    )
                    >= self.config.adaptive_recovery_interval_seconds
                ):
                    if reduction_reason == "availability_failure" and current_limit < default_limit:
                        if self._model_successes[model_key] >= 3:
                            eligible = True
                            recovery_reason = "availability_probe"
                    elif reduction_reason == "latency_contraction":
                        if latency >= 0 and self._model_normalized_successes[model_key] >= 3:
                            eligible = True
                            recovery_reason = "throughput_evidence"
                    else:
                        # Expanding beyond default limit toward ceiling, or unclassified recovery
                        if latency >= 0 and self._model_normalized_successes[model_key] >= 3:
                            eligible = True
                            recovery_reason = "throughput_evidence"

                if eligible:
                    target_cap = default_limit if recovery_reason == "availability_probe" else ceiling
                    step = max(1, self.config.adaptive_recovery_step)
                    new_limit = min(target_cap, current_limit + step)
                    self._set_model_limit(model_key, new_limit)
                    self._model_successes[model_key] = 0
                    self._model_normalized_successes[model_key] = 0
                    self._model_last_recovery[model_key] = now
                    self._model_last_recovery_detail[model_key] = {
                        "reason": recovery_reason,
                        "previous_limit": current_limit,
                        "new_limit": new_limit,
                        "at": now,
                        "basis": self._model_latency_basis.get(model_key, "none"),
                    }
                    if new_limit >= default_limit:
                        self._model_capacity_reduction_reason.pop(model_key, None)
            if not self._any_circuit("OPEN") and not self._any_circuit("HALF_OPEN") and not self._is_in_cooldown():
                self._health_state = "healthy"
                self._recent_5xx_window.clear()
            self._update_health_state()
            self._condition.notify_all()

