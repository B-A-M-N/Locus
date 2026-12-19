"""Request diagnostics, input-token calibration, and duplicate suppression."""
from __future__ import annotations

import hashlib
import hmac
import math
from typing import Any, Dict

from gateway.routing import _safe_provider_identifier
from gateway.usage import estimate_serialized_input_tokens

#: Typed bases for the large-request duplicate-failure cooldown. The basis
#: decides what a client may conclude from an active cooldown: a proven
#: upstream failure is bounded and safe to retry after the cooldown, while
#: an uncertain execution may have run metered inference upstream and
#: replaying the identical body could duplicate it.
LARGE_REQUEST_BASIS_UPSTREAM = "upstream_failure"
LARGE_REQUEST_BASIS_UNCERTAIN = "uncertain_execution"
LARGE_REQUEST_BASIS_DOWNSTREAM = "downstream_delivery"
LARGE_REQUEST_BASIS_CLIENT_DISCONNECT = "client_disconnect"

#: ``final_gateway_outcome`` / ``gateway_error_code`` values (assigned in
#: gateway/runtime/http_response.py) saying the dispatch's completion was
#: never observed: replay could duplicate upstream execution, so the
#: cooldown carries the unsafe basis.
_UNCERTAIN_EXECUTION_OUTCOMES = {"uncertain_outcome", "precommit_failed"}
_UNCERTAIN_EXECUTION_CODES = {
    "UPSTREAM_OUTCOME_UNCERTAIN", "GATEWAY_PRECOMMIT_FAILED"}

#: Terminal outcomes / gateway codes proving the failure belongs to the
#: provider execution itself (5xx, transport, incomplete, redirect, stub).
_UPSTREAM_FAILURE_OUTCOMES = {
    "upstream_error", "upstream_transport_error",
    "upstream_response_incomplete", "upstream_incomplete",
    "upstream_redirect_rejected",
}
_UPSTREAM_FAILURE_CODES = {
    "UPSTREAM_RESPONSE_INCOMPLETE", "UPSTREAM_TRANSPORT_ERROR",
    "upstream_redirect_rejected",
    "GATEWAY_PROVIDER_STUB", "GATEWAY_RUNAWAY_NO_PROGRESS",
}
#: Retry-classification categories (gateway/runtime/coordinator_support.py
#: ``_attempt_category``) attributing the failure to the provider side.
#: Deliberately excludes downstream-only categories ("delivery",
#: "client_disconnected", "gateway_capacity") and deterministic refusals
#: ("route_disabled", "credential_unavailable", "authentication", ...).
_UPSTREAM_FAILURE_CATEGORIES = {
    "upstream_5xx", "transport", "incomplete_response", "truncated",
    "edge_rejection", "upstream_redirect_rejected", "provider_stub",
}


def classify_large_request_failure_basis(
        *, final_gateway_outcome: str = "",
        downstream_outcome: str = "",
        cancellation_cause: str = "",
        upstream_failure_category: str = "",
        failure_category: str = "",
        gateway_error_code: str = "") -> str:
    """Classify terminal request evidence into a typed failure basis.

    Pure function over the log entry's terminal evidence fields; it never
    inspects a controller. Uncertain execution outranks everything: a
    dispatch whose completion was never observed stays a duplicate risk
    even when the client also disconnected. Proven upstream failures come
    next; only then do downstream-only facts classify the failure as not
    upstream-caused.

    Returns one of the ``LARGE_REQUEST_BASIS_*`` constants, or ``""`` when
    the evidence shows no failure basis at all.
    """
    outcome = str(final_gateway_outcome or "")
    code = str(gateway_error_code or "")
    category = str(upstream_failure_category or failure_category or "")
    if (outcome in _UNCERTAIN_EXECUTION_OUTCOMES
            or code in _UNCERTAIN_EXECUTION_CODES):
        return LARGE_REQUEST_BASIS_UNCERTAIN
    if (outcome in _UPSTREAM_FAILURE_OUTCOMES
            or code in _UPSTREAM_FAILURE_CODES
            or category in _UPSTREAM_FAILURE_CATEGORIES):
        return LARGE_REQUEST_BASIS_UPSTREAM
    if (outcome == "delivery_failed"
            or str(downstream_outcome or "") == "delivery_failed"):
        return LARGE_REQUEST_BASIS_DOWNSTREAM
    if (outcome == "client_disconnected"
            or str(cancellation_cause or "") == "client_disconnected"
            or str(downstream_outcome or "") == "disconnected"):
        return LARGE_REQUEST_BASIS_CLIENT_DISCONNECT
    return ""


class AdmissionDiagnosticsMixin:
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

    def record_large_request_failure(
        self, client: str, fingerprint: str,
        final_gateway_outcome: str = "",
        downstream_outcome: str = "",
        cancellation_cause: str = "",
        upstream_failure_category: str = "",
        failure_category: str = "",
        gateway_error_code: str = "",
    ) -> str:
        """Back off repeated large requests only for upstream failures.

        The cooldown is shared across clients for the process-keyed request
        fingerprint. Exponential growth is bounded at five minutes, so a
        client retry storm stops consuming upstream capacity while a later
        deliberate retry remains possible.

        The terminal evidence fields are classified into a typed failure
        basis stored on the state entry. A downstream delivery failure or
        client disconnect is not proof of an upstream problem and records
        nothing; an uncertain execution (the dispatch may have run metered
        inference) records with basis ``uncertain_execution`` so
        :meth:`large_request_retry_safety` can distinguish it from a
        bounded, proven upstream failure. A call with no evidence at all
        keeps the historical contract (the caller asserted an upstream
        5xx/timeout) for backward compatibility.

        Returns the stored basis, or ``""`` when nothing was recorded.
        """
        if not fingerprint:
            return ""
        if any((final_gateway_outcome, downstream_outcome,
                cancellation_cause, upstream_failure_category,
                failure_category, gateway_error_code)):
            basis = classify_large_request_failure_basis(
                final_gateway_outcome=final_gateway_outcome,
                downstream_outcome=downstream_outcome,
                cancellation_cause=cancellation_cause,
                upstream_failure_category=upstream_failure_category,
                failure_category=failure_category,
                gateway_error_code=gateway_error_code)
        else:
            basis = LARGE_REQUEST_BASIS_UPSTREAM
        if basis not in (LARGE_REQUEST_BASIS_UPSTREAM,
                         LARGE_REQUEST_BASIS_UNCERTAIN):
            return ""
        key = self._large_request_state_key(client, fingerprint)
        now = self._clock()
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is None:
                return ""
            failures = int(state.get("consecutive_failures", 0)) + 1
            delay = min(300, 60 * (2 ** min(failures - 1, 3)))
            state["consecutive_failures"] = failures
            state["failure_basis"] = basis
            state["last_failure_at"] = now
            state["retry_not_before"] = now + delay
            return basis

    def large_request_retry_safety(self, client: str, fingerprint: str) -> str:
        """Classify what an active duplicate-failure cooldown proves.

        Returns ``""`` when no cooldown is active. ``retry_after_cooldown``
        means the prior failure was proven upstream-caused and bounded, so
        replaying the identical body after the advertised cooldown is
        ordinary retry behavior. ``unsafe_duplicate_risk`` means the prior
        dispatch's completion was never observed: the upstream may have
        executed it, and a replay could duplicate metered inference. An
        entry recorded without a basis fails closed to the unsafe
        classification.
        """
        if not fingerprint:
            return ""
        if self.large_request_retry_after(client, fingerprint) <= 0:
            return ""
        key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            state = self._recent_large_requests.get(key)
            basis = str((state or {}).get("failure_basis", "") or "")
        if basis == LARGE_REQUEST_BASIS_UPSTREAM:
            return "retry_after_cooldown"
        return "unsafe_duplicate_risk"

    def clear_large_request_failure(self, client: str, fingerprint: str) -> None:
        """Clear the failure backoff after a proven successful request.

        Only a complete end-to-end success may call this: a 2xx whose
        delivery was cut, or any uncertain terminal, must keep the
        cooldown (including its typed basis) until it expires.
        """
        if not fingerprint:
            return
        key = self._large_request_state_key(client, fingerprint)
        with self._condition:
            state = self._recent_large_requests.get(key)
            if state is not None:
                state.pop("consecutive_failures", None)
                state.pop("failure_basis", None)
                state.pop("last_failure_at", None)
                state.pop("retry_not_before", None)

