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

from gateway.admission_route_state import RouteCircuit, RateLimitState
from gateway.admission_shared import (
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, _SharedReservationDenied,
    SharedAdmissionBudget, AdmissionDecision, SharedReservation,
    LogicalRequestTicket, is_gateway_draining,
)

class AdmissionStateMixin:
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
        "_model_last_contraction",
        "_model_latency_basis",
        "_model_latency_version",
        "_model_latency_observations",
        "_model_last_contraction_detail",
        "_model_last_recovery",
        "_model_service_ewma",
        "_model_service_samples",
        "_model_ttft_samples",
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

    def _route(self, model: str) -> RouteCircuit:
        canonical = canonical_model_id(model) or "__unknown__"
        # Use the BOUNDED key everywhere state is keyed by the model. The
        # circuit's .model attribute and its circuit id must hold this key too:
        # build_circuit_id embeds the model id inside the circuit id string, so
        # passing the raw canonical id there would retain the full long string
        # twice per circuit.
        canonical = _bounded_model_state_key(canonical)
        circuit_id = build_circuit_id(
            canonical, self._provider_id, self._endpoint_id
        )
        route = self._circuits.get(circuit_id)
        if route is None:
            route = RouteCircuit(
                self.config, circuit_id, canonical,
                self._provider_id, self._endpoint_id, clock=self._clock,
            )
            self._circuits[circuit_id] = route
            # A new circuit is per-model state the client chose; register it
            # in the LRU index so the same eviction pass that bounds the
            # per-model dicts also bounds the circuit table. OPEN/HALF_OPEN
            # circuits are pinned by _model_state_protected and never evicted.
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
        circuit = self._circuits.get(
            build_circuit_id(model_key, self._provider_id, self._endpoint_id)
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

    def _model_limit(self, model: str) -> int:
        key = self._model_key(model)
        limit = self._model_limits.get(key)
        if limit is not None:
            return limit
        # Side-effect free for an untracked model: the computed default is
        # deterministic, so materialising an entry here would let a plain
        # admission check grow per-model state for a model never admitted.
        configured = self.config.max_concurrent_per_model
        return max(1, configured or self.config.max_concurrent_global)

    def _any_circuit(self, state: str) -> bool:
        return any(route.state == state for route in self._circuits.values())

    def _effective_max_concurrent(self) -> int:
        if self._is_in_cooldown():
            return self.config.cooldown_max_concurrent
        elif self._health_state == "degraded":
            return self.config.degraded_max_concurrent
        return self.config.max_concurrent_global

    def _is_recovery_probe(self, model: str) -> bool:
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
        route = self._route(model)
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

    def _admission_failure_reason(self, client: str, priority: int, model: str = "") -> str:
        now = self._clock()
        route = self._route(model)
        if not route.can_attempt(now):
            return "provider_circuit_open"
        # A probing circuit is exempt from the generic capacity and degraded
        # rejections below, but NOT from correctness limits: an explicit model
        # pause or an account-level cooldown still applies to it.
        if self._is_recovery_probe(model):
            if self._model_paused_until.get(self._model_key(model), 0.0) > now:
                return "model_paused"
            if self._is_in_cooldown():
                return "rate_limit_backoff"
            return ""
        model_key = self._model_key(model)
        if self._model_paused_until.get(model_key, 0.0) > now:
            return "model_paused"
        if self._is_in_cooldown():
            return "rate_limit_backoff"
        if self._health_state == "rate_limited":
            return "rate_limit_backoff" if priority > 0 else "admission_capacity"
        if self._health_state == "degraded" and priority >= 2:
            return "admission_capacity"
        max_conc = self._effective_max_concurrent()
        if model and self._active_by_model.get(model_key, 0) >= min(
            max_conc, self._model_limit(model)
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
    def _circuit_retry_not_before(route: RouteCircuit, now: float) -> float:
        """Return the earliest useful recheck time for a blocked circuit.

        OPEN circuits have a scheduled probe time. A HALF_OPEN circuit with
        all probe slots occupied has no scheduled next-probe time because its
        existing probe is still running; advertise a one-second recheck
        interval instead of the stale, already elapsed ``next_probe_at``.
        This is a retry hint, not a claim that the current probe will finish
        within one second.
        """
        if route.state == "HALF_OPEN" and (
            route.half_open_probes >= route.config.circuit_breaker_probe_max
        ):
            return now + 1.0
        return max(now, route.next_probe_at)

    def retry_readiness(self, client: str, priority: int, model: str = "",
                        retry_deadline: Optional[float] = None) -> Dict[str, Any]:
        """Return the earliest known retry time and the current admission cause."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            reason = self._admission_failure_reason(client, priority, model)
            route = self._route(model)
            model_key = self._model_key(model)
            model_pause_until = self._model_paused_until.get(model_key, 0.0)
            model_pause_reason = self._model_pause_reason.get(model_key, "")
            known_cooldown = False
            not_before = now
            cooldown_not_before = now
            circuit_not_before = now
            scope = ""
            scope_source = ""
            if self._account_rate_limit.not_before > now:
                cooldown_not_before = max(cooldown_not_before, self._account_rate_limit.not_before)
                not_before = max(not_before, self._account_rate_limit.not_before)
                scope = "unknown" if self._account_rate_limit.scope_source == "unknown" else "account"
                scope_source = self._account_rate_limit.scope_source
                known_cooldown = True
            if model_pause_until > now:
                if model_pause_reason == "429":
                    cooldown_not_before = max(cooldown_not_before, model_pause_until)
                not_before = max(not_before, model_pause_until)
                if model_pause_reason == "429":
                    state = self._model_rate_limits.get(model_key)
                    scope = "model"
                    scope_source = state.scope_source if state else "header"
                    known_cooldown = True
            if reason == "provider_circuit_open":
                circuit_not_before = max(
                    circuit_not_before,
                    self._circuit_retry_not_before(route, now),
                )
                not_before = max(not_before, route.next_probe_at)
                not_before = max(not_before, circuit_not_before)
            retry_after = max(0.0, not_before - now)
            return {
                "rejection_reason": reason,
                "retry_admission_reason": reason or "ready",
                "retry_after_seconds": retry_after if known_cooldown or reason == "provider_circuit_open" else 0.0,
                "retry_not_before_monotonic": not_before,
                "cooldown_not_before_monotonic": cooldown_not_before,
                "circuit_not_before_monotonic": circuit_not_before,
                "retry_not_before": self._wall_time_for_deadline(not_before) if not_before > now else "",
                "rate_limit_scope": scope,
                "rate_limit_scope_source": scope_source,
                "rate_limit_reason": (
                    model_pause_reason if model_pause_reason == "429"
                    else self._account_rate_limit.reason if known_cooldown else ""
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
                        and circuit_not_before >= retry_deadline
                    )
                ),
                "model_pause_remaining_seconds": max(0.0, model_pause_until - now),
                "model_pause_reason": model_pause_reason,
            }

    def admission_diagnostic(self, client: str, priority: int, model: str = "") -> Dict[str, Any]:
        """Backward-compatible request-local admission diagnostic."""
        return self.retry_readiness(client, priority, model)

    def record_attempt_diagnostics(self, diagnostics: Dict[str, Any]):
        """Save allowlisted, payload-free last-upstream fields for /status."""
        allowed = {
            "last_upstream_status", "upstream_request_id", "rate_limit_scope",
            "rate_limit_scope_source", "retry_not_before", "retry_admission_reason",
            "physical_attempt_count", "estimated_tokens_basis", "provider_error_code",
            "provider_error_type", "retry_after_seconds", "remaining_retry_budget_ms",
            "upstream_failure_category", "gateway_error_code",
            "actual_token_estimate_basis", "actual_input_tokens", "actual_output_tokens",
            "cached_input_tokens", "raw_cached_input_tokens", "cache_ratio",
            "cache_usage_anomaly",
            "wire_payload_bytes",
        }
        with self._condition:
            self._last_attempt_diagnostics = {
                key: value for key, value in diagnostics.items() if key in allowed
            }

    def estimate_actual_tokens(self, model: str, body: bytes,
                               chars_per_token: float = 3.5) -> Dict[str, Any]:
        raw_estimate = estimate_serialized_input_tokens(body, chars_per_token)
        model_key = self._model_key(model)
        with self._condition:
            state = self._token_calibration.get(model_key, {})
            ratio = float(state.get("ratio", 1.0))
            samples = int(state.get("samples", 0))
            estimate = max(1, int(round(raw_estimate * ratio))) if raw_estimate else 0
            return {
                "raw_estimate": raw_estimate,
                "estimated_input_tokens": estimate,
                "calibration_ratio": ratio,
                "calibration_samples": samples,
                "basis": "provider_usage_calibrated" if samples else "serialized_bytes_fallback",
            }

    def record_token_usage(self, model: str, raw_estimate: int, actual_input_tokens: int):
        """Calibrate a model's byte estimate from successful provider usage."""
        if raw_estimate <= 0 or actual_input_tokens <= 0:
            return
        ratio = max(0.1, min(8.0, actual_input_tokens / raw_estimate))
        model_key = self._model_key(model)
        with self._condition:
            state = self._token_calibration.get(model_key)
            if state is None:
                state = {"ratio": ratio, "samples": 1, "last_actual_input_tokens": actual_input_tokens}
            else:
                state["ratio"] = 0.2 * ratio + 0.8 * float(state["ratio"])
                state["samples"] = int(state["samples"]) + 1
                state["last_actual_input_tokens"] = actual_input_tokens
            self._token_calibration[model_key] = state
            self._touch_model(model_key)

    def record_large_request(self, method: str, path: str, model: str, body: bytes,
                             estimated_tokens: int,
                             incoming_request_id: str = "",
                             client: str = "") -> Dict[str, Any]:
        """Correlate repeated large submissions with a process-keyed fingerprint."""
        if estimated_tokens < self.config.small_threshold:
            return {}
        material = b"\0".join((method.encode(), path.encode(), model.encode(), body))
        fingerprint = hmac.new(
            self._request_fingerprint_key, material, hashlib.sha256
        ).hexdigest()[:20]
        now = self._clock()
        state_key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            stale = [
                key for key, entry in self._recent_large_requests.items()
                if now - entry["last_seen"] > 900.0
            ]
            for key in stale:
                self._recent_large_requests.pop(key, None)
            prior = self._recent_large_requests.pop(state_key, None)
            if prior is None:
                count = 1
                previous_seconds = -1.0
                first_seen = now
            else:
                count = int(prior["count"]) + 1
                previous_seconds = max(0.0, now - float(prior["last_seen"]))
                first_seen = float(prior["first_seen"])
            state = dict(prior or {})
            state.update({
                "count": count,
                "first_seen": first_seen,
                "last_seen": now,
            })
            self._recent_large_requests[state_key] = state
            while len(self._recent_large_requests) > 512:
                self._recent_large_requests.popitem(last=False)
            self._last_large_request_diagnostic = {
                "fingerprint": fingerprint,
                "model": self._model_key(model),
                "request_path": path[:128],
                "estimated_tokens": estimated_tokens,
                "repeat_count": count,
                "repeated": count > 1,
                "previous_request_seconds_ago": previous_seconds,
                "incoming_request_id": _safe_provider_identifier(incoming_request_id, 160),
            }
            return {
                "fingerprint": fingerprint,
                "repeat_count": count,
                "repeated": count > 1,
                "previous_request_seconds_ago": previous_seconds,
            }

    @staticmethod
    def _large_request_state_key(client: str, fingerprint: str) -> str:
        """Share failed-request cooldown across clients to prevent fan-out.

        The fingerprint is an HMAC of method, route, model, and exact body,
        keyed by a random process secret. A different caller label must not
        bypass suppression for the same repeatedly failing large request.
        """
        del client  # Identity is deliberately not a bypass for duplicate work.
        return str(fingerprint)

    def large_request_retry_after(self, client: str, fingerprint: str) -> int:
        """Return remaining duplicate-failure cooldown, or zero when clear."""
        if not fingerprint:
            return 0
        now = self._clock()
        key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is None:
                return 0
            retry_at = float(state.get("retry_not_before", 0.0) or 0.0)
            return max(0, int(math.ceil(retry_at - now)))

    def record_large_request_failure(self, client: str, fingerprint: str) -> None:
        """Back off repeated large requests after an upstream 5xx/timeout.

        The cooldown is shared across clients for the process-keyed request
        fingerprint. Exponential growth is bounded at five minutes, so a
        client retry storm stops consuming upstream capacity while a later
        deliberate retry remains possible.
        """
        if not fingerprint:
            return
        key = self._large_request_state_key(client, fingerprint)
        now = self._clock()
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is None:
                return
            failures = int(state.get("consecutive_failures", 0)) + 1
            delay = min(300, 60 * (2 ** min(failures - 1, 3)))
            state["consecutive_failures"] = failures
            state["last_failure_at"] = now
            state["retry_not_before"] = now + delay

    def clear_large_request_failure(self, client: str, fingerprint: str) -> None:
        """Clear the failure backoff after a successful large request."""
        if not fingerprint:
            return
        key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is not None:
                state.pop("consecutive_failures", None)
                state.pop("last_failure_at", None)
                state.pop("retry_not_before", None)

