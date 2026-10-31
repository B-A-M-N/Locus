"""Request diagnostics, input-token calibration, and duplicate suppression."""
from __future__ import annotations

import hashlib
import hmac
import math
from typing import Any, Dict

from gateway.routing import _safe_provider_identifier
from gateway.usage import estimate_serialized_input_tokens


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

