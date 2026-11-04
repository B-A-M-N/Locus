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

from gateway.admission_route_state import RateLimitState
from gateway.admission_shared import (
    LATENCY_SERIES_VERSION, MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION,
    MAX_MODEL_KEY_LENGTH, MAX_TRACKED_MODELS, MAX_TRACKED_CLIENTS,
    _bounded_model_state_key, _SharedReservationDenied,
    SharedAdmissionBudget, AdmissionDecision, SharedReservation,
    LogicalRequestTicket, is_gateway_draining,
)

class AdmissionOutcomesMixin:
    def _bounded_model_rate_state(self, model_key: str) -> RateLimitState:
        state = self._model_rate_limits.pop(model_key, None)
        if state is None:
            state = RateLimitState()
        self._model_rate_limits[model_key] = state
        while len(self._model_rate_limits) > self._max_model_rate_limit_states:
            self._model_rate_limits.popitem(last=False)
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
                   scope: str = "unknown", scope_source: str = "unknown"):
        """Record a scoped 429; unknown scope is conservatively account-wide."""
        with self._condition:
            now = self._clock()
            effective_scope = scope if scope in {"account", "model"} else "unknown"
            if effective_scope == "model" and not model:
                # The provider declared model scope, but this request has no
                # model key. Enforce conservatively without claiming an
                # account-wide provider limit.
                effective_scope = "unknown"
                scope_source = "unknown"
            if effective_scope == "model" and model:
                model_key = self._model_key(model)
                state = self._bounded_model_rate_state(model_key)
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = scope_source if scope_source in {"header", "body"} else "unknown"
                state.reason = "upstream_429"
                self._model_paused_until[model_key] = max(
                    self._model_paused_until.get(model_key, 0.0), state.not_before
                )
                self._model_pause_reason[model_key] = "429"
                # A paused route returns through one controlled probe, even
                # if it had previously grown beyond one concurrent request.
                self._model_limits[model_key] = 1
                # Model-scoped throttle state was just created/updated: keep
                # it pinned in the LRU index as recently used.
                self._touch_model(model_key)
            else:
                state = self._account_rate_limit
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = scope_source if scope_source in {"header", "body"} else "unknown"
                state.reason = "upstream_429"
                self._health_state = "rate_limited"
            self._last_429_time = now
            self._last_retry_after = retry_after or ""
            self._total_429s += 1
            self._recent_429_window.append(now)
            self._condition.notify_all()

    def report_5xx(self, status: int = 503, model: str = ""):
        """Report a 5xx error. May trigger degraded state."""
        with self._condition:
            now = self._clock()
            self._5xx_timestamps.append(now)
            self._recent_5xx_window.append(now)
            self._total_5xxs += 1
            self._prune_windows()
            self._route(model).record_failure(
                "upstream_5xx", status, now
            )
            if model:
                model_key = self._model_key(model)
                self._model_limits[model_key] = 1
                self._model_successes[model_key] = 0
                self._recent_5xx_by_model[model_key].append(now)
                self._touch_model(model_key)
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

    def report_transport_error(self, error_type: str = "unknown", model: str = ""):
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
                self._model_paused_until[model_key] = max(
                    self._model_paused_until.get(model_key, 0.0),
                    self._clock() + duration,
                )
                self._model_pause_reason[model_key] = "provider_route_exhausted"
                self._model_limits[model_key] = 1
                self._touch_model(model_key)
            self._total_transport_errors += 1
            self._recent_transport_error_window.append(self._clock())
            if model:
                self._recent_transport_error_by_model[self._model_key(model)].append(
                    self._clock()
                )
            self._prune_windows()
            category = classify_failure(0, error_type)
            self._route(model).record_failure(category, 0, self._clock())
            if model:
                model_key = self._model_key(model)
                self._model_limits[model_key] = (
                    1 if category == "provider_route_exhausted"
                    else max(1, self._model_limit(model) // 2)
                )
                self._model_successes[model_key] = 0
                self._touch_model(model_key)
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
        samples.append(max(0.0, seconds))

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

    def report_success(self, model: str = "", latency_seconds: Optional[float] = None,
                       output_tokens: Optional[int] = None,
                       time_to_first_token_seconds: Optional[float] = None):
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
            model_key = self._model_key(model)
            model_state = self._model_rate_limits.get(model_key)
            if model_state and model_state.last_failure_at and now >= model_state.not_before:
                if now - model_state.last_failure_at >= reset_after:
                    model_state.failure_streak = 0
                else:
                    model_state.failure_streak = max(0, model_state.failure_streak - 1)
            self._route(model).record_success(now)
            if model:
                # ``contract`` is the eligibility to execute a contraction right
                # now (signal degraded AND hold-down elapsed). ``degraded`` is the
                # independent signal that token-normalized latency is above the
                # contraction ratio. The growth gate below keys off ``degraded``,
                # NOT ``contract``: a hold-blocked contraction must not reopen the
                # growth path while the provider is still measurably degraded.
                contract = False
                degraded = False
                if latency_seconds is not None and latency_seconds >= 0:
                    raw_latency = float(latency_seconds)
                    self._migrate_latency_series(model_key)
                    self._record_service_observation(model_key, raw_latency)
                    if (time_to_first_token_seconds is not None
                            and time_to_first_token_seconds >= 0):
                        self._record_ttft_observation(
                            model_key, float(time_to_first_token_seconds))
                    actual_tokens = 0
                    try:
                        actual_tokens = int(output_tokens or 0)
                    except (TypeError, ValueError):
                        actual_tokens = 0
                    if (actual_tokens
                            >= MIN_TOKENS_FOR_THROUGHPUT_CONTRACTION
                            and raw_latency > 0):
                        latency = raw_latency / float(actual_tokens)
                        self._model_latency_basis[model_key] = (
                            "seconds_per_output_token"
                        )
                    else:
                        # Missing or short usage: raw duration is already
                        # recorded above for observability. It must never
                        # enter the token-normalized contraction series.
                        self._model_latency_basis.setdefault(
                            model_key, "service_seconds_observed_only")
                        latency = -1.0
                    if latency < 0:
                        # Raw-only observation (missing or short usage):
                        # observability recorded above; nothing enters
                        # the contraction series and no contraction is
                        # evaluated.
                        contract = False
                    else:
                        previous = self._model_ewma_latency.get(model_key)
                        alpha = 0.2
                        self._model_ewma_latency[model_key] = (
                            latency if previous is None else alpha * latency + (1 - alpha) * previous
                        )
                        # Baseline = rolling median of the samples observed
                        # while the model was NOT degraded (seconds per output
                        # token from ACTUAL usage), not the first sample ever
                        # observed and not a median over degraded samples.
                        # Raw service seconds live in the separate
                        # service series and never reach this median.
                        # (Queue wait is excluded upstream of here: if it
                        # leaked in, congestion would inflate the EWMA,
                        # contract the limit, deepen the queue, and
                        # never recover.)
                        #
                        # A degraded observation is NOT admitted to the
                        # baseline window. Admitting it lets sustained
                        # degradation ratchet the baseline up to the degraded
                        # level, which silently retires the very signal that
                        # detected it: the ratio collapses back to ~1,
                        # ``degraded`` goes False, and the growth gate reopens
                        # until the limit is at the ceiling again while the
                        # provider is still degraded. The baseline is the
                        # healthy reference; it only moves on healthy evidence.
                        samples = self._model_latency_samples.setdefault(
                            model_key,
                            deque(maxlen=max(1, self.config.latency_baseline_window)),
                        )
                        self._bump_latency_observations(model_key, "normalized")
                        ordered = sorted(samples)
                        baseline = ordered[len(ordered) // 2] if ordered else 0.0
                        degraded = (
                            len(samples) >= max(1, self.config.latency_baseline_min_samples)
                            and baseline > 0
                            and self._model_ewma_latency.get(model_key, float("inf"))
                            > baseline * self.config.latency_contraction_ratio
                        )
                        if not degraded:
                            samples.append(latency)
                            ordered = sorted(samples)
                            baseline = ordered[len(ordered) // 2]
                        self._model_latency_baseline[model_key] = baseline
                        self._touch_model(model_key)
                        # ``degraded`` is the independent signal: reliable
                        # token-normalized latency is above the contraction ratio,
                        # regardless of the hold-down. ``contract`` additionally
                        # folds in the hold so a second contraction is rate-limited
                        # by ``latency_contraction_hold_seconds``.
                        contract = (
                            degraded
                            and now - self._model_last_contraction.get(
                                model_key, float("-inf")
                            )
                            >= self.config.latency_contraction_hold_seconds
                        )
                    if contract:
                        # Halve the limit, but do NOT zero the success counter.
                        # Zeroing made the growth gate (>=3 successes)
                        # unreachable while the EWMA stayed above 2x baseline,
                        # so a heavy-tailed latency distribution pinned the
                        # limit at 1 against a ceiling of 8 and never recovered.
                        # Thresholds unchanged: only the signal was fixed
                        # (token-normalized congestion, never raw seconds).
                        # A contraction that cannot reduce the limit (already
                        # at the floor of 1) is NOT a capacity reduction:
                        # counting it would inflate _latency_contractions with
                        # no-ops and refreshing the hold-down would defer a
                        # subsequent real contraction. Record the no-op
                        # separately and leave the hold/counter untouched.
                        current = self._model_limit(model)
                        contracted = max(1, current // 2)
                        if contracted < current:
                            self._model_limits[model_key] = contracted
                            self._model_last_contraction[model_key] = now
                            self._latency_contractions[model_key] = (
                                self._latency_contractions.get(model_key, 0) + 1
                            )
                            self._model_last_contraction_detail[model_key] = {
                                "basis": "seconds_per_output_token",
                                "normalized_observations": self._latency_observation_count(
                                    model_key, "normalized"),
                                "at": now,
                            }
                        else:
                            self._latency_contraction_noops[model_key] = (
                                self._latency_contraction_noops.get(model_key, 0) + 1
                            )
                            # Separate detail map: a floor no-op must never
                            # overwrite the last real contraction's timestamp
                            # or metadata above.
                            self._model_last_contraction_noop_detail[model_key] = {
                                "basis": "seconds_per_output_token",
                                "normalized_observations": self._latency_observation_count(
                                    model_key, "normalized"),
                                "at": now,
                                "noop_at_limit": True,
                                "noop_contractions": self._latency_contraction_noops[model_key],
                            }
                self._model_successes[model_key] = (
                    self._model_successes.get(model_key, 0) + 1
                )
                self._touch_model(model_key)
                if (
                    # One capacity transition per observation and only when the
                    # token-normalized signal is genuinely healthy: a request that
                    # just contracted (``degraded`` True) must not also grow, and a
                    # hold-blocked contraction must not reopen the growth path
                    # while the provider is still degraded.
                    not degraded
                    and self._model_successes[model_key] >= 3
                    and now - self._model_last_recovery.get(
                        model_key, 0.0
                    )
                    >= self.config.adaptive_recovery_interval_seconds
                ):
                    ceiling = self.config.model_max_concurrent or self.config.max_concurrent_global
                    self._model_limits[model_key] = min(
                        ceiling,
                        self._model_limit(model) + max(1, self.config.adaptive_recovery_step),
                    )
                    self._model_successes[model_key] = 0
                    self._model_last_recovery[model_key] = now
            if not self._any_circuit("OPEN") and not self._any_circuit("HALF_OPEN") and not self._is_in_cooldown():
                self._health_state = "healthy"
                self._recent_5xx_window.clear()
            self._update_health_state()
            self._condition.notify_all()

