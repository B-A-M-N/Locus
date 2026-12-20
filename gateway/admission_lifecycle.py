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

CAPACITY_FLOOR_RESIDENCY_ALARM_SECONDS = 300.0
from gateway.usage import estimate_serialized_input_tokens


#: Maximum number of distinct MODEL identities tracked per controller. Model
#: identities are client-supplied, so an unbounded map lets a caller grow the
#: gateway's memory without limit. Eviction is LRU and never removes a live
#: reservation, an active cooldown, or a circuit that is not CLOSED.
MAX_MODEL_KEY_LENGTH = 128

from gateway.admission_shared import (
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, _SharedReservationDenied,
    SharedAdmissionBudget, AdmissionDecision, SharedReservation,
    LogicalRequestTicket, is_gateway_draining,
)

class AdmissionLifecycleMixin:
    def set_draining(self, draining: bool = True) -> bool:
        """Set the graceful-drain flag (operator control plane).

        While draining, new admissions are rejected with
        ``gateway_draining``; in-flight requests run to completion
        and the flag reverses with ``set_draining(False)``. Returns
        the previous value.
        """
        with self._condition:
            previous = self._draining
            self._draining = bool(draining)
            self._condition.notify_all()
            return previous

    def is_draining(self) -> bool:
        """Effective graceful-drain state (instance OR process-wide).
        Never raises."""
        try:
            with self._condition:
                instance = bool(self._draining)
        except Exception:
            instance = False
        return bool(instance or is_gateway_draining())

    def close(self):
        """Shut down the admission controller and release every queued ticket."""
        with self._condition:
            self._shutdown = True
            # Drain the queue so tickets with no active waiter do not keep their
            # per-client slot allocated, and so a waiter that wakes observes a
            # shutdown rejection rather than a stale admission. Entries are not
            # set(): a set event means "admitted", and a shutdown rejection must
            # never be misread as success. The waiter sees _shutdown and returns
            # False; its _dequeue() then finds _queue_entry already cleared, so
            # no slot is released twice.
            while self._queue:
                entry = self._queue[0][0]
                self._dequeue(entry)
                entry._admission_state = "controller_shutdown"
            self._condition.notify_all()

    def _recovery_block_reason(self, model: str, limit: int) -> str:
        """Why a recovery evaluation is blocked (or that it is eligible).

        ONE description of the recovery gate: the status report and the
        capacity inspector both read it, so a second copy could name a
        different gate than the one the admission path applies.
        """
        if self._adaptive_frozen:
            return "adaptive_frozen"
        if self._capacity_mutation_authority() == "phase2_planner":
            return "planner_is_mutation_authority"
        if self._capacity_mutation_authority() == "none_shadow":
            return "planner_shadow_no_mutation"
        if self._capacity_mutation_authority() == "none_disabled":
            return "adaptive_capacity_disabled"
        reduction = self._model_capacity_reduction_reason.get(model, "")
        if not reduction:
            return "no_capacity_reduction"
        ceiling = max(1, self.config.model_max_concurrent or self.config.max_concurrent_global)
        if limit >= ceiling:
            return "at_ceiling"
        basis = self._model_latency_basis.get(model, "")
        if basis in {"decode_seconds_per_output_token", "seconds_per_output_token"}:
            ewma = (
                self._model_decode_ewma.get(model)
                if basis == "decode_seconds_per_output_token"
                else self._model_ewma_latency.get(model)
            )
            baseline = (
                self._model_decode_baseline.get(model)
                if basis == "decode_seconds_per_output_token"
                else self._model_latency_baseline.get(model)
            )
            if ewma is not None and baseline is not None and baseline > 0:
                if ewma > baseline * self._latency_contraction_ratio(model, model):
                    return "latency_still_degraded"
        if reduction == "latency_contraction" and self._model_normalized_successes.get(model, 0) < 3:
            return "insufficient_normalized_successes"
        if reduction == "availability_failure" and self._model_successes.get(model, 0) < 3:
            return "insufficient_successes"
        now = self._clock()
        if now - self._model_last_recovery.get(model, 0.0) < self.config.adaptive_recovery_interval_seconds:
            return "recovery_hold_down"
        return "eligible_for_recovery_evaluation"

    def _capacity_recovery_state(self, scope: str, limit: int,
                                  learned: Optional[int],
                                  ceiling: int,
                                  experiment: Any) -> str:
        """The recovery state of one admission scope, as one typed word.

        The states are ordered by what an operator must act on first:
        a freeze stops every change, an in-flight candidate is under
        evaluation, a pending rollback must be applied, the floor means
        the scope is pinned at its minimum, a contraction is standing,
        and a recovery is either in progress or ready.
        """
        if self._adaptive_frozen:
            return "frozen"
        state = ""
        if isinstance(experiment, dict):
            state = str(experiment.get("state", "") or "")
        if state == "ROLLBACK_PENDING":
            return "rollback_pending"
        if state in {"PROBING", "EVALUATING"}:
            return "probing"
        if limit <= 1:
            return "at_floor"
        if learned is not None and learned < ceiling:
            block = self._recovery_block_reason(scope, limit)
            if block in {"recovery_hold_down", "latency_still_degraded",
                         "insufficient_normalized_successes",
                         "insufficient_successes"}:
                return "recovering"
            return "contracted"
        return "ready"

    def capacity_inspection(self) -> Dict[str, Any]:
        """Read-only per-target capacity facts for the capacity inspector.

        The controller owns its capacity state, so it publishes the facts
        about it: the CONFIGURED ceilings it was given, the LEARNED limit
        it derived, the limit in force in ITS OWN admission path, the
        operator override, the adjustment that moved the limit, and the
        recovery state.

        It publishes no opinion about the authority. Under Go-authoritative
        serving the ENFORCED limit belongs to the sidecar, so the inspector
        merges the authority's own view with these facts; a controller row
        never claims to be what the authority enforces.

        The rows are per PROVIDER TARGET: one admission scope may serve
        several targets, and each target carries its own override.
        """
        with self._condition:
            now = self._clock()
            provider_ceiling: Optional[int] = None
            try:
                declared = (getattr(self.config, "provider_limits", {}) or {}).get(
                    self._provider_id)
                provider_ceiling = int(declared) if declared else None
            except (TypeError, ValueError, AttributeError):
                provider_ceiling = None
            model_ceiling = max(1, self.config.model_max_concurrent
                                or self.config.max_concurrent_global)
            gateway_ceiling = int(self.config.max_concurrent_global or 0)
            queued_by_scope: Dict[str, int] = {}
            for queued_item in self._queue:
                key = self._model_key(queued_item[3])
                queued_by_scope[key] = queued_by_scope.get(key, 0) + 1
            planner = getattr(self, "_capacity_planner", None)
            rows: List[Dict[str, Any]] = []
            for scope, targets in sorted(self._registered_scope_snapshot().items()):
                raw_learned = self._model_limits.get(scope)
                learned = int(raw_learned) if raw_learned is not None else None
                reduction_reason = self._model_capacity_reduction_reason.get(scope, "")
                applied = dict(self._last_capacity_adjustment.get(scope) or {})
                decision = None
                experiment = None
                if planner is not None:
                    try:
                        decision = planner.get_last_decision(scope)
                    except Exception:
                        decision = None
                for target in sorted(targets):
                    if planner is not None and experiment is None:
                        try:
                            experiment = planner.get_experiment_state(target)
                        except Exception:
                            experiment = None
                    override = self._active_target_capacity_override(target, scope)
                    limit = self._model_limit(scope, target_key=target)
                    override_limit = int(override["limit"]) if override else None
                    override_reason = str(override.get("reason", "")) if override else ""
                    # The narrowest DECLARED ceiling that applies to this
                    # target. The override is declared by the operator, so
                    # it is part of what was configured -- not something
                    # the inspector invents.
                    declared = []
                    if override_limit:
                        # An active override REPLACES the scope's
                        # declared ceiling; it does not narrow it.
                        declared.append((override_limit, "operator_override"))
                    else:
                        declared.append((model_ceiling, "model_ceiling"))
                    if provider_ceiling:
                        declared.append((provider_ceiling, "provider_ceiling"))
                    if gateway_ceiling:
                        declared.append((gateway_ceiling, "gateway_ceiling"))
                    configured_limit, configured_source = min(declared)
                    if override is not None:
                        adjustment_reason = "operator_override"
                        if override_reason:
                            adjustment_reason += ": " + override_reason
                    elif learned is not None and learned != model_ceiling:
                        adjustment_reason = (
                            reduction_reason
                            or str(applied.get("reason", "") or "")
                            or "learned_limit")
                    else:
                        adjustment_reason = ""
                    recovery_state = self._capacity_recovery_state(
                        scope, limit, learned, model_ceiling, experiment)
                    rows.append({
                        "target_key": target,
                        "scope": scope,
                        "provider_id": self._provider_id,
                        "account_id": self._account_id,
                        "environment": str(getattr(self.route, "environment", "") or ""),
                        "endpoint": self._endpoint_id,
                        "configured_limit": configured_limit,
                        "configured_source": configured_source,
                        "operator_override_limit": override_limit,
                        "operator_override_reason": override_reason,
                        "model_ceiling": model_ceiling,
                        "provider_ceiling": provider_ceiling,
                        "gateway_ceiling": gateway_ceiling,
                        "learned_limit": learned,
                        "effective_limit": limit,
                        "active": int(self._active_by_model.get(scope, 0) or 0),
                        "queued": int(queued_by_scope.get(scope, 0) or 0),
                        "adjustment_reason": adjustment_reason,
                        "adjustment": applied,
                        "recovery_state": recovery_state,
                        "recovery_reason": self._recovery_block_reason(scope, limit),
                        "recovery_detail": dict(
                            self._model_last_recovery_detail.get(scope, {})),
                        "at_floor_since": (
                            self._model_limit_at_floor_since.get(scope)
                            if scope in self._model_limit_at_floor_since else None),
                        "experiment": experiment,
                        "decision": decision.as_dict() if decision else None,
                    })
            return {
                "provider_id": self._provider_id,
                "account_id": self._account_id,
                "environment": str(getattr(self.route, "environment", "") or ""),
                "endpoint": self._endpoint_id,
                "adaptive": {
                    "mode": getattr(self.config, "adaptive_capacity_mode", "shadow"),
                    "frozen": bool(self._adaptive_frozen),
                    "freeze_reason": self._adaptive_freeze_reason,
                    "mutation_authority": self._capacity_mutation_authority(),
                },
                "effective_max_concurrent": self._effective_max_concurrent(),
                "observed_at": now,
                "targets": rows,
            }

    def get_status(self) -> Dict[str, Any]:
        """Diagnostic snapshot."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            shared_capacity = (
                self.shared_budget.snapshot()
                if self.shared_budget is not None else None
            )
            provider_capacity = (
                self.shared_budget.provider_capacity(self._provider_id)
                if self.shared_budget is not None else None
            )
            provider_remaining = (
                int(provider_capacity["remaining"])
                if provider_capacity is not None else None
            )
            provider_effective_limit = (
                int(provider_capacity["effective_limit"])
                if provider_capacity is not None else None
            )
            gateway_capacity = (shared_capacity or {}).get("gateway_wide", {})
            gateway_remaining = (
                max(0, int(gateway_capacity.get("limit", 0))
                    - int(gateway_capacity.get("active", 0)))
                if gateway_capacity else None
            )
            account_state = self._account_rate_limit
            last_attempt = dict(self._last_attempt_diagnostics)
            last_large_request = dict(self._last_large_request_diagnostic)
            large_state = self._recent_large_requests.get(
                last_large_request.get("fingerprint", "")
            )
            if large_state:
                last_large_request["last_seen_age_seconds"] = max(
                    0.0, now - float(large_state["last_seen"])
                )
            account_scope = (
                "unknown" if account_state.scope_source == "unknown" else "account"
            )
            for target, override in list(self._target_capacity_overrides.items()):
                self._active_target_capacity_override(target, override["model_key"])
            capacity_overrides = [
                {
                    "target_key": target,
                    "model": override["model_key"],
                    "limit": override["limit"],
                    "remaining_seconds": round(max(0.0, override["expires_at"] - now), 3),
                    "reason": override["reason"],
                }
                for target, override in self._target_capacity_overrides.items()
            ]
            queued_by_model: Dict[str, int] = {}
            for queued_item in self._queue:
                key = self._model_key(queued_item[3])
                queued_by_model[key] = queued_by_model.get(key, 0) + 1
            model_keys = set(self._model_latency_observations) | set(self._model_limits)
            model_keys.update(self._active_by_model)
            model_keys.update(queued_by_model)
            model_keys.update(self._model_limit_at_floor_since)
            model_keys.update(self._model_success_token_observations)
            model_keys.update(self._model_completed_success_timestamps)
            model_keys.update(self._model_admission_outcomes)
            model_keys.update(self._model_queue_timeout_causes)
            model_keys.update(
                override["model_key"] for override in self._target_capacity_overrides.values()
                if isinstance(override, dict) and override.get("model_key")
            )

            def status_target(model: str) -> Optional[str]:
                targets = self._registered_scope_targets(model)
                return next(iter(targets)) if len(targets) == 1 else None

            def status_model_limit(model: str) -> int:
                return self._model_limit(model, target_key=status_target(model))

            def status_model_override(model: str):
                target = status_target(model)
                if not target:
                    return None
                return self._active_target_capacity_override(target, model)

            return {
                "health_state": self._health_state,
                "draining": bool(
                    self._draining or is_gateway_draining()
                    or self._shutdown),
                "shutting_down": bool(self._shutdown),
                "active_upstream": self._active_count,
                "max_concurrent_global": self.config.max_concurrent_global,
                # When a shared gateway-wide budget is wired in, the honest
                # gateway-wide figure is the SHARED budget's, not this
                # controller's own counter or per-environment config value.
                "shared_budget": (
                    shared_capacity
                ),
                "gateway_wide_active": (
                    self.shared_budget.gateway_active
                    if self.shared_budget is not None else self._active_count
                ),
                "max_queue_wait_seconds": self.config.max_queue_wait_seconds,
                "effective_queue_wait_seconds": min(
                    max(0.0, self.config.max_queue_wait_seconds),
                    MAX_GATEWAY_QUEUE_WAIT_SECONDS,
                ),
                "effective_max_concurrent": self._effective_max_concurrent(),
                "active_by_priority": dict(self._active_by_priority),
                "active_by_client": dict(self._client_inflight),
                "accounting_anomalies": self._accounting_anomalies,
                "wakeup_failures": self._wakeup_failures,
                "active_by_model": dict(self._active_by_model),
                "queued": len(self._queue),
                "queued_by_client": {
                    client: count for client, count in self._client_queued.items() if count
                },
                "queued_by_model": {
                    self._model_key(item[3]): sum(
                        1 for queued in self._queue
                        if self._model_key(queued[3]) == self._model_key(item[3])
                    )
                    for item in self._queue
                },
                "cooldown": "yes" if self._is_in_cooldown() else "no",
                "cooldown_remaining_seconds": round(self._cooldown_remaining(), 1),
                "consecutive_429s": account_state.failure_streak,
                "account_rate_limit": {
                    "active": account_state.not_before > now,
                    "scope": account_scope,
                    "scope_source": account_state.scope_source,
                    "failure_streak": account_state.failure_streak,
                    "last_failure_age_seconds": (
                        max(0.0, now - account_state.last_failure_at)
                        if account_state.last_failure_at else None
                    ),
                    "not_before": self._wall_time_for_deadline(account_state.not_before),
                    "remaining_seconds": max(0.0, account_state.not_before - now),
                    "reason": account_state.reason,
                },
                "scoped_account_rate_limits": {
                    key: {
                        "active": state.not_before > now,
                        "scope": "account",
                        "scope_source": state.scope_source,
                        "provider": state.provider,
                        "account": state.account,
                        "environment": state.environment,
                        "failure_streak": state.failure_streak,
                        "last_failure_age_seconds": max(0.0, now - state.last_failure_at),
                        "not_before": self._wall_time_for_deadline(state.not_before),
                        "remaining_seconds": max(0.0, state.not_before - now),
                        "reason": state.reason,
                    }
                    for key, state in self._scoped_account_rate_limits.items()
                },
                "model_rate_limits": {
                    model: {
                        "active": state.not_before > now,
                        "scope": "model",
                        "scope_source": state.scope_source,
                        "failure_streak": state.failure_streak,
                        "last_failure_age_seconds": max(0.0, now - state.last_failure_at),
                        "not_before": self._wall_time_for_deadline(state.not_before),
                        "remaining_seconds": max(0.0, state.not_before - now),
                        "reason": state.reason,
                        "provider": state.provider,
                        "account": state.account,
                        "environment": state.environment,
                        "model": state.model,
                    }
                    for model, state in self._model_rate_limits.items()
                },
                "last_upstream_status": last_attempt.get("last_upstream_status", 0),
                "upstream_failure_category": last_attempt.get("upstream_failure_category", ""),
                "upstream_request_id": last_attempt.get("upstream_request_id", ""),
                "rate_limit_scope_source": last_attempt.get("rate_limit_scope_source", ""),
                "retry_not_before": last_attempt.get("retry_not_before", ""),
                "retry_admission_reason": last_attempt.get("retry_admission_reason", ""),
                "remaining_retry_budget_ms": last_attempt.get("remaining_retry_budget_ms"),
                "physical_attempt_count": last_attempt.get("physical_attempt_count", 0),
                "estimated_tokens_basis": last_attempt.get("estimated_tokens_basis", ""),
                "actual_token_estimate_basis": last_attempt.get("actual_token_estimate_basis", ""),
                "actual_input_tokens": last_attempt.get("actual_input_tokens", -1),
                "actual_output_tokens": last_attempt.get("actual_output_tokens", -1),
                "cached_input_tokens": last_attempt.get("cached_input_tokens", -1),
                "raw_cached_input_tokens": last_attempt.get(
                    "raw_cached_input_tokens", -1
                ),
                "cache_ratio": last_attempt.get("cache_ratio", -1.0),
                "cache_usage_anomaly": last_attempt.get("cache_usage_anomaly", ""),
                "wire_payload_bytes": last_attempt.get("wire_payload_bytes", 0),
                "gateway_error_code": last_attempt.get("gateway_error_code", ""),
                "last_attempt": last_attempt,
                "last_large_request": last_large_request,
                "token_estimator_calibration": {
                    model: {
                        "ratio": round(float(state["ratio"]), 4),
                        "samples": int(state["samples"]),
                        "basis": "provider_usage",
                    }
                    for model, state in self._token_calibration.items()
                },
                "total_requests": self._total_requests,
                "total_429s": self._total_429s,
                "total_5xxs": self._total_5xxs,
                "total_transport_errors": self._total_transport_errors,
                "recent_5xx_count": len(self._recent_5xx_window),
                "recent_429_count": len(self._recent_429_window),
                "recent_transport_error_count": len(self._recent_transport_error_window),
                "recent_5xx_models": sorted(
                    model for model, failures in self._recent_5xx_by_model.items() if failures
                ),
                "recent_5xx_unattributed_count": len(self._recent_5xx_unattributed),
                "requests_last_60s": len(self._recent_request_times),
                "circuit_breaker_threshold": self.config.circuit_breaker_threshold,
                "last_429_time": self._last_429_time,
                "last_retry_after": self._last_retry_after,
                "client_totals": dict(self._client_totals.snapshot()),
                "provider_id": self._provider_id,
                "endpoint_id": self._endpoint_id,
                "environment": self.route.environment,
                # The controller's bound account identity in the top-level
                # status projection: the bounded environment view allowlists
                # "account", and a controller constructed with an account
                # must expose it (review finding: a real AdmissionController
                # constructed with an account produced no top-level account).
                # ``_account_id`` is the RESOLVED identity: the constructor
                # account, falling back to the route environment — never
                # silently empty.
                "account": self._account_id,
                "availability_state": (
                    "OPEN" if self._any_circuit("OPEN") else
                    "HALF_OPEN" if self._any_circuit("HALF_OPEN") else "CLOSED"
                ),
                "capacity_mutation_authority": self._capacity_mutation_authority(),
                "adaptive_capacity_planner_mode": getattr(self.config, "adaptive_capacity_mode", "shadow"),
                "adaptive_frozen": self._adaptive_frozen,
                "adaptive_freeze_reason": self._adaptive_freeze_reason,
                "target_capacity_overrides": capacity_overrides,
                "capacity_operator_audit": list(self._capacity_operator_audit),
                "last_rejection_reason": self._last_rejection_reason,
                "model_capacity": {
                    model: {
                        "active": self._active_by_model.get(model, 0),
                        "queue_depth": queued_by_model.get(model, 0),
                        "concurrency_limit": limit,
                        "configured_model_ceiling": max(
                            1, self.config.model_max_concurrent
                            or self.config.max_concurrent_global),
                        "learned_model_target": self._model_limits.get(
                            model, self._model_limit(model)),
                        "operator_override_limit": (
                            (status_model_override(model) or {}).get("limit")
                        ),
                        "target_key": status_target(model),
                        "environment_health_ceiling": self._effective_max_concurrent(),
                        "effective_admission_ceiling": min(
                            [limit, self._effective_max_concurrent()]
                            + ([self._active_by_model.get(model, 0) + provider_remaining]
                               if provider_remaining is not None else [])
                            + ([self._active_by_model.get(model, 0) + gateway_remaining]
                               if gateway_remaining is not None else [])
                        ),
                        "binding_constraint": (
                            "operator_override" if (
                                status_model_override(model) is not None
                                and self._active_by_model.get(model, 0) >= limit
                            ) else "model_target" if self._active_by_model.get(model, 0) >= limit
                            else "environment_health" if self._active_count >= self._effective_max_concurrent()
                            else "gateway_capacity" if gateway_remaining == 0
                            else "provider_capacity" if provider_remaining == 0
                            else "request_identity_constraints_unresolved"
                        ),
                        "provider_admission_remaining": provider_remaining,
                        "provider_configured_ceiling": (
                            (getattr(self.config, "provider_limits", {}) or {}).get(
                                self._provider_id)
                            if self._provider_id else None
                        ),
                        "provider_effective_ceiling": provider_effective_limit,
                        "gateway_admission_remaining": gateway_remaining,
                        "credential_allowance": "not_exposed_by_shared_budget",
                        "queue_pressure_ratio": round(
                            queued_by_model.get(model, 0) / max(1, limit), 3
                        ),
                        "seconds_at_minimum": (
                            max(0.0, now - self._model_limit_at_floor_since[model])
                            if limit <= 1 and model in self._model_limit_at_floor_since
                            else None
                        ),
                        "floor_residency_alarm_seconds": CAPACITY_FLOOR_RESIDENCY_ALARM_SECONDS,
                        "floor_residency_alarm": bool(
                            limit <= 1 and model in self._model_limit_at_floor_since
                            and now - self._model_limit_at_floor_since[model]
                            >= CAPACITY_FLOOR_RESIDENCY_ALARM_SECONDS
                        ),
                        "successful_output_tokens_last_60s": sum(
                            tokens for observed_at, tokens in self._model_success_token_observations.get(model, ())
                            if observed_at > now - 60.0
                        ),
                        "successful_output_tokens_per_second_last_60s": round(
                            sum(tokens for observed_at, tokens in self._model_success_token_observations.get(model, ())
                                if observed_at > now - 60.0) / 60.0, 3
                        ),
                        "successful_output_requests_last_60s": sum(
                            1 for observed_at, tokens in self._model_success_token_observations.get(model, ())
                            if observed_at > now - 60.0 and tokens > 0
                        ),
                        "completed_requests_last_60s": sum(
                            1 for completed_at in self._model_completed_success_timestamps.get(model, ())
                            if completed_at > now - 60.0
                        ),
                        "completed_requests_per_second_last_60s": round(
                            sum(1 for completed_at in self._model_completed_success_timestamps.get(model, ())
                                if completed_at > now - 60.0) / 60.0, 3
                        ),
                        "queue_timeouts_last_60s": sum(
                            1 for observed_at, outcome in self._model_admission_outcomes.get(model, ())
                            if observed_at > now - 60.0 and outcome == "queue_timeout"
                        ),
                        "queue_timeout_causes_last_60s": {
                            reason: sum(
                                1 for observed_at, cause
                                in self._model_queue_timeout_causes.get(model, ())
                                if observed_at > now - 60.0 and cause == reason
                            )
                            for reason in {
                                cause for observed_at, cause
                                in self._model_queue_timeout_causes.get(model, ())
                                if observed_at > now - 60.0
                            }
                        },
                        "queue_timeout_rate_last_60s": round(
                            sum(1 for observed_at, outcome in self._model_admission_outcomes.get(model, ())
                                if observed_at > now - 60.0 and outcome == "queue_timeout")
                            / max(1, sum(1 for observed_at, _outcome in self._model_admission_outcomes.get(model, ())
                                         if observed_at > now - 60.0)), 4
                        ),
                        "accepted_demand_last_60s": sum(
                            1 for observed_at, outcome in self._model_admission_outcomes.get(model, ())
                            if observed_at > now - 60.0 and outcome in {"admitted", "queue_timeout"}
                        ),
                        "accepted_demand_per_second_last_60s": round(
                            sum(1 for observed_at, outcome in self._model_admission_outcomes.get(model, ())
                                if observed_at > now - 60.0 and outcome in {"admitted", "queue_timeout"}) / 60.0, 3
                        ),
                        "output_token_evidence_coverage_last_60s": (
                            round(
                                sum(1 for observed_at, tokens in self._model_success_token_observations.get(model, ())
                                    if observed_at > now - 60.0 and tokens > 0)
                                / max(1, sum(1 for completed_at in self._model_completed_success_timestamps.get(model, ())
                                             if completed_at > now - 60.0)), 4
                            )
                            if any(completed_at > now - 60.0
                                   for completed_at in self._model_completed_success_timestamps.get(model, ()))
                            else None
                        ),
                        "ceiling": self.config.model_max_concurrent or self.config.max_concurrent_global,
                        "paused": self._model_paused_until.get(model, 0.0) > self._clock(),
                        "paused_remaining_seconds": max(
                            0.0, self._model_paused_until.get(model, 0.0) - self._clock()
                        ),
                        "pause_reason": self._model_pause_reason.get(model, ""),
                        # Contraction series: seconds per OUTPUT TOKEN from
                        # actual usage only (v2 typed series). Raw service
                        # seconds never enter these fields.
                        "latency_ewma_seconds": self._model_ewma_latency.get(model),
                        "latency_baseline_seconds": self._model_latency_baseline.get(model),
                        "latency_basis": self._model_latency_basis.get(
                            model, "unobserved"
                        ),
                        "latency_baseline_basis": "rolling_median",
                        # The baseline window admits only observations that
                        # were not themselves degraded, so sustained latency
                        # pressure cannot raise the reference until the
                        # degradation becomes invisible.
                        "latency_baseline_population": "non_degraded_samples",
                        "latency_samples": len(self._model_latency_samples.get(model, ())),
                        "latency_normalized_observations": self._latency_observation_count(
                            model, "normalized"),
                        "latency_raw_observations": self._latency_observation_count(
                            model, "raw"),
                        "latency_contractions": self._latency_contractions.get(model, 0),
                        "latency_contraction_noops": self._latency_contraction_noops.get(model, 0),
                        "last_contraction_detail": dict(
                            self._model_last_contraction_detail.get(model, {})),
                        # Observability-only raw service series (never a
                        # contraction input).
                        "service_ewma_seconds": self._model_service_ewma.get(model),
                        "service_samples": len(self._model_service_samples.get(model, ())),
                        "ttft_ewma_seconds": self._model_ttft_ewma.get(model),
                        "ttft_samples": len(self._model_ttft_samples.get(model, ())),
                        "generation_ewma_seconds": self._model_generation_ewma.get(model),
                        "generation_samples": len(self._model_generation_samples.get(model, ())),
                        "decode_ewma_seconds": self._model_decode_ewma.get(model),
                        "decode_baseline_seconds": self._model_decode_baseline.get(model),
                        "decode_samples": len(self._model_decode_samples.get(model, ())),
                        "last_recovery_detail": dict(
                            self._model_last_recovery_detail.get(model, {})),
                        "last_recovery_reason": (
                            self._model_last_recovery_detail.get(model, {}).get("reason", "")),
                        "capacity_reduction_reason": (
                            self._model_capacity_reduction_reason.get(model, "")),
                        "capacity_mode": getattr(self.config, "adaptive_capacity_mode", "shadow"),
                        "adaptive_frozen": self._adaptive_frozen,
                        "recovery_block_reason": self._recovery_block_reason(model, limit),
                        "recommended_limit": (
                            self._capacity_planner.get_last_decision(model).recommended_limit
                            if getattr(self, "_capacity_planner", None) and self._capacity_planner.get_last_decision(model)
                            else limit
                        ),
                        "last_capacity_decision": (
                            self._capacity_planner.get_last_decision(model).as_dict()
                            if getattr(self, "_capacity_planner", None) and self._capacity_planner.get_last_decision(model)
                            else None
                        ),
                        "capacity_experiment": (
                            self._capacity_planner.get_experiment_state(
                                next(iter(self._registered_scope_targets(model)))
                            )
                            if getattr(self, "_capacity_planner", None)
                            and len(self._registered_scope_targets(model)) == 1
                            else None
                        ),
                        "recent_observations_count": len(
                            self._model_observations.get(model, ())),
                        "decode_tokens_per_second": (
                            1.0 / self._model_decode_ewma[model]
                            if model in self._model_decode_ewma
                            and self._model_decode_ewma[model] > 0
                            else (
                                1.0 / self._model_ewma_latency[model]
                                if model in self._model_ewma_latency
                                and self._model_ewma_latency[model] > 0
                                else None
                            )
                        ),
                    }
                    for model, limit in {key: status_model_limit(key) for key in model_keys}.items()
                },
                "circuits": [route.snapshot() for route in self._circuits.values()],
            }

