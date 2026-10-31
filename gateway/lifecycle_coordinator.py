"""HTTP-independent coordinator hooks for the request lifecycle mixin."""
from __future__ import annotations

import json

from gateway.lifecycle_request import LogicalRequest
from gateway.lifecycle_types import ExecutionOutcome, RequestState
from gateway.transport import _iter_bytes


class LifecycleCoordinator:
    """Drives the logical-request state machine for one request.

    Owner: ``gateway.lifecycle``. The ``LogicalRequest`` state machine
    already lives here; what was still in the HTTP layer is the part that
    binds it to a real request: opening the logical request and pinning its
    selection, recording the terminal outcome exactly once, mapping a
    transport failure to its lifecycle verdict, and finalizing the UNCERTAIN
    case with a 504.

    It is a MIXIN: the host supplies the response writer and the request
    context. Keeping the surface explicit means this module never depends
    on the HTTP handler.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _lifecycle_begin_logical(self, request_id, route, principal,
                                 credential_record):
        """Open the LogicalRequest and pin this request's route/credential.

        One LogicalRequest per logical client request; begin_attempt() runs
        per physical attempt inside the retry loop. Failures here are fatal
        configuration bugs (a pinned route always exists once _select_route
        succeeded), so they surface instead of being swallowed.
        """
        logical = LogicalRequest(request_id=request_id)
        route_context = getattr(self, "active_route", None) or route
        credential_id = getattr(credential_record, "credential_id", "") or ""
        credential_version = str(
            getattr(credential_record, "version", "") or "")
        logical.transition(RequestState.AUTHORIZED, "principal authorized")
        logical.transition(RequestState.ROUTED, route_context.environment)
        logical.pin_selection(
            route_context.environment, credential_id, credential_version
        )
        logical.transition(RequestState.QUEUED, "admitted")
        logical.transition(RequestState.ADMITTED, "admission granted")
        return logical


    def _lifecycle_record_terminal(self, logical, log_entry,
                                   client_disconnected, started):
        """Record the logical request's terminal outcome exactly once.

        Every path (success, failure, disconnect, uncertain) lands here from
        the _proxy finally block. The lifecycle refuses a second terminal
        transition, so double-recording is impossible by construction.
        """
        try:
            if client_disconnected:
                logical.cancel("client disconnected")
            elif logical.terminal_recorded:
                return  # e.g. mark_transport_unknown already finalized
            elif log_entry.final_gateway_outcome == "success":
                logical.transition(RequestState.COMPLETED, "response completed")
            else:
                logical.transition(RequestState.FAILED,
                                   log_entry.final_gateway_outcome or "failed")
        except Exception:
            # Lifecycle bookkeeping must never break the response path.
            pass


    def _lifecycle_transport_outcome(self, logical, attempt_log):
        """Map a transport failure (resp_status == 0) to its lifecycle verdict.

        Returns (execution_outcome, uncertain) for THIS attempt:
        - NOT_SENT: the request never reached the upstream (connect/DNS) —
          a retry is safe and is decided by evaluate_retry as today;
        - UNKNOWN: the request was sent but the outcome was never observed —
          the logical request terminates UNCERTAIN and is NOT replayed.
        """
        phase = getattr(self, "_forward_outcome_phase", "")
        if phase == "not_sent":
            return ExecutionOutcome.NOT_SENT, False
        return ExecutionOutcome.UNKNOWN, True


    def _lifecycle_finalize_uncertain(self, logical, attempt, attempt_log,
                                      log_entry, route_model, error_detail):
        """Record UNCERTAIN exactly once and answer the client with 504.

        mark_transport_unknown() is the single transition to the terminal
        UNCERTAIN state; a second terminal transition would raise, so the
        exactly-once guarantee is lifecycle-owned, not log-owned.
        """
        logical.mark_transport_unknown(attempt, error_detail or "transport")
        attempt_log["retry_decision"] = "uncertain_outcome"
        attempt_log["gateway_error_code"] = "UPSTREAM_OUTCOME_UNCERTAIN"
        log_entry.retry_decision = "uncertain_outcome"
        log_entry.http_status = 504
        log_entry.downstream_status = 504
        log_entry.gateway_error_code = "UPSTREAM_OUTCOME_UNCERTAIN"
        log_entry.error = error_detail or "upstream outcome uncertain"
        log_entry.failure_category = "transport"
        log_entry.upstream_outcome = "unknown"
        log_entry.final_gateway_outcome = "uncertain_outcome"
        log_entry.upstream_status = 0
        gateway_body = json.dumps({
            "error": (
                "the upstream connection failed after the request was sent; "
                "whether the provider executed it is unknown, so the gateway "
                "will not replay it automatically"
            ),
            "error_code": "UPSTREAM_OUTCOME_UNCERTAIN",
            "model": route_model,
            "upstream_status": 0,
            "downstream_status": 504,
        }).encode("utf-8")
        self._send_stream_response(
            504,
            {"Content-Type": "application/json",
             **self._gateway_response_headers(route_model, attempt.number)},
            _iter_bytes(gateway_body),
        )

