"""Client response mapping for request admission outcomes."""
from __future__ import annotations

import json
from typing import Any, Dict

from gateway.routing import _safe_provider_identifier


class ProxyAdmissionResponseMixin:
    """Serialize admission decisions and finalize their request logs."""

    def _respond_duplicate_large_request(
        self, route_model: str, log_entry: Any, retry_after: int,
        *, controller: Any = None, config: Any = None,
    ) -> None:
        # The typed safety classification says what the cooldown proves:
        # "retry_after_cooldown" (prior failure was proven upstream and
        # bounded) vs "unsafe_duplicate_risk" (the prior dispatch's
        # completion was never observed and a replay could duplicate
        # metered inference). The status stays 503 with Retry-After;
        # changing it to a non-retryable status needs a client
        # compatibility check first.
        owner = controller if controller is not None else self._ctl()
        retry_safety = owner.large_request_retry_safety(
            log_entry.client, log_entry.request_fingerprint)
        message = (
            "an identical large request recently failed upstream; "
            "retry after the advertised cooldown or revise the request"
        )
        log_entry.http_status = 503
        log_entry.downstream_status = 503
        log_entry.gateway_error_code = "GATEWAY_REPEAT_FAILURE_BACKOFF"
        log_entry.failure_category = "gateway_capacity"
        log_entry.final_gateway_outcome = "repeat_failure_backoff"
        log_entry.admission_state = "rejected"
        log_entry.downstream_outcome = "rejected"
        log_entry.error = message
        log_entry.retry_admission_reason = "repeated_large_request_failure"
        if retry_safety:
            diagnostics = dict(log_entry.stream_diagnostics or {})
            diagnostics["large_request_retry_safety"] = retry_safety
            log_entry.stream_diagnostics = diagnostics
        response_body = json.dumps({
            "error": message,
            "error_code": "GATEWAY_REPEAT_FAILURE_BACKOFF",
            "gateway_error_code": "GATEWAY_REPEAT_FAILURE_BACKOFF",
            "model": route_model,
            "request_fingerprint": log_entry.request_fingerprint,
            "retry_after_seconds": retry_after,
            "retry_safety": retry_safety,
        }).encode("utf-8")
        try:
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Retry-After", str(retry_after))
            for key, value in self._gateway_response_headers(
                route_model, 1,
                request_id=getattr(log_entry, "request_id", ""),
                controller=owner).items():
                self.send_header(key, value)
            self.send_header("Connection", "close")
            self.send_header("Content-Length", str(len(response_body)))
            self.end_headers()
            self.wfile.write(response_body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
        finally:
            self.close_connection = True
            self._complete_request_log(
                log_entry, controller=owner, config=config)

    def _respond_admission_rejection(
        self,
        rejection: Any,
        *,
        route_model: str,
        large_request_diagnostic: Dict[str, Any],
        incoming_request_id: str,
        log_entry: Any,
        controller: Any = None,
        config: Any = None,
    ) -> None:
        """Map a frozen coordinator rejection to the established HTTP response."""
        reason = rejection.reason
        status = rejection.controller_status
        diagnostic = dict(rejection.diagnostic)
        retry_after = rejection.retry_after
        upstream_rate_limited = rejection.upstream_rate_limited
        error_message = rejection.error_message
        error_code = rejection.error_code
        downstream_status = rejection.downstream_status
        retry_reason = diagnostic.get("retry_admission_reason") or reason
        owner = controller if controller is not None else self._ctl()
        # Same typed classification the duplicate-backoff rejection
        # exposes, read from the one policy owner (the controller): only
        # present when this fingerprint actually carries an active
        # large-request failure cooldown.
        fingerprint = large_request_diagnostic.get("fingerprint", "")
        large_request_retry_safety = ""
        if fingerprint:
            large_request_retry_safety = owner.large_request_retry_safety(
                log_entry.client, fingerprint)
        log_entry.http_status = downstream_status
        log_entry.downstream_status = downstream_status
        log_entry.gateway_error_code = error_code
        log_entry.retry_admission_reason = retry_reason
        log_entry.error = error_message
        log_entry.failure_category = "gateway_capacity"
        log_entry.final_gateway_outcome = error_code
        if large_request_retry_safety:
            stream_diagnostics = dict(log_entry.stream_diagnostics or {})
            stream_diagnostics["large_request_retry_safety"] = (
                large_request_retry_safety)
            log_entry.stream_diagnostics = stream_diagnostics
        response_payload = {
            "error": error_message,
            "error_code": error_code,
            "model": route_model,
            "provider": owner._provider_id,
            "endpoint_id": owner._endpoint_id,
            "retry_after_seconds": retry_after,
            "gateway_state": status["health_state"],
            "upstream_status": 429 if upstream_rate_limited else None,
            "downstream_status": downstream_status,
            "gateway_error_code": error_code,
            "rate_limit_scope": diagnostic.get("rate_limit_scope", ""),
            "rate_limit_scope_source": diagnostic.get("rate_limit_scope_source", ""),
            "retry_not_before": diagnostic.get("retry_not_before", ""),
            "retry_admission_reason": retry_reason,
            # A KNOWN circuit deadline is a schedule the gateway keeps. An
            # UNKNOWN one (an outstanding recovery probe whose completion time
            # is not knowable) is only a bounded recheck floor. A client that
            # cannot tell them apart will read the floor as a promise.
            "circuit_retry_state": diagnostic.get("circuit_retry_state", ""),
            "circuit_retry_deadline_known": bool(
                diagnostic.get("circuit_retry_deadline_known", False)
            ),
            "request_fingerprint": fingerprint,
            "repeated_submission_count": large_request_diagnostic.get("repeat_count", 0),
            "incoming_request_id": _safe_provider_identifier(incoming_request_id, 160),
        }
        if large_request_retry_safety:
            response_payload["large_request_retry_safety"] = (
                large_request_retry_safety)
        resp_body = json.dumps(response_payload).encode("utf-8")
        owner.record_attempt_diagnostics({
            "last_upstream_status": status.get("last_upstream_status", 0),
            "upstream_request_id": status.get("upstream_request_id", ""),
            "rate_limit_scope": diagnostic.get("rate_limit_scope", ""),
            "rate_limit_scope_source": diagnostic.get("rate_limit_scope_source", ""),
            "retry_not_before": diagnostic.get("retry_not_before", ""),
            "retry_admission_reason": retry_reason,
            "physical_attempt_count": status.get("physical_attempt_count", 0),
            "estimated_tokens_basis": status.get("estimated_tokens_basis", ""),
            "provider_error_code": status.get("last_attempt", {}).get(
                "provider_error_code", ""),
            "provider_error_type": status.get("last_attempt", {}).get(
                "provider_error_type", ""),
            "remaining_retry_budget_ms": None,
            "upstream_failure_category": "rate_limited" if upstream_rate_limited else "",
            "gateway_error_code": error_code,
        })
        try:
            self.send_response(downstream_status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Retry-After", str(retry_after))
            for key, value in self._gateway_response_headers(
                route_model, 1,
                request_id=getattr(log_entry, "request_id", ""),
                controller=owner).items():
                self.send_header(key, value)
            self.send_header("Connection", "close")
            self.send_header("Content-Length", str(len(resp_body)))
            self.end_headers()
            self.wfile.write(resp_body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
        finally:
            self.close_connection = True
            self._complete_request_log(
                log_entry, controller=owner, config=config)
