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

    def get_status(self) -> Dict[str, Any]:
        """Diagnostic snapshot."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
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
                    self.shared_budget.snapshot()
                    if self.shared_budget is not None else None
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
                "client_totals": dict(self._client_total),
                "provider_id": self._provider_id,
                "endpoint_id": self._endpoint_id,
                "environment": self.route.environment,
                "availability_state": (
                    "OPEN" if self._any_circuit("OPEN") else
                    "HALF_OPEN" if self._any_circuit("HALF_OPEN") else "CLOSED"
                ),
                "last_rejection_reason": self._last_rejection_reason,
                "model_capacity": {
                    model: {
                        "active": self._active_by_model.get(model, 0),
                        "concurrency_limit": limit,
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
                        "decode_tokens_per_second": (
                            1.0 / self._model_ewma_latency[model]
                            if model in self._model_ewma_latency
                            and self._model_ewma_latency[model] > 0
                            else None
                        ),
                    }
                    for model, limit in {
                        **{key: self._model_limit(key)
                           for key in self._model_latency_observations},
                        **self._model_limits,
                    }.items()
                },
                "circuits": [route.snapshot() for route in self._circuits.values()],
            }

