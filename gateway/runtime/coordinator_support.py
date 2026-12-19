"""Shared request-coordination values and pure protocol helpers."""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from gateway.admission_route_state import CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS
from gateway.runtime.context import AdmissionRejection

@dataclass(frozen=True)
class LogicalOutcome:
    """Normalized terminal outcome of one logical request execution.

    ``status`` is one of ``completed`` / ``failed`` / ``uncertain`` /
    ``cancelled``. ``result`` is the last :class:`AttemptResult`;
    ``attempt_ids`` are the stable ``<request>#a<n>`` identities shared
    by telemetry, accounting and the lifecycle. Immutable: the outcome
    is a value, not a handle.
    """

    status: str
    result: Any = None
    attempts: int = 0
    attempt_ids: Any = ()
    reason: str = ""


def authority_release_outcome(final_gateway_outcome: Any,
                                *, cancelled: bool = False) -> str:
    """Map the classified gateway outcome to a capacity-release verdict.

    The Go authority accepts exactly ``succeeded`` / ``failed`` /
    ``uncertain`` / ``cancelled``. A classified gateway outcome wins
    over the bare cancelled flag: a failed attempt released before a
    retry must be labelled ``failed``, never ``succeeded``; an
    uncertain execution must stay ``uncertain`` so the authority
    never treats unresolved liability as success. Unclassified
    requests keep the legacy derivation.
    """
    if final_gateway_outcome == "success":
        return "succeeded"
    if final_gateway_outcome == "client_disconnected":
        return "cancelled"
    if final_gateway_outcome == "uncertain_outcome":
        return "uncertain"
    if final_gateway_outcome:
        return "failed"
    return "cancelled" if cancelled else "succeeded"


def physical_attempt_id(logical_request_id: str, attempt_number: int) -> str:
    """One constructor for physical-attempt identity.

    The coordinator loop, the HTTP relay (headers + terminal
    telemetry), dispatch markers, spending records and retry
    diagnostics must all name the same attempt the same way, or
    headers-phase and terminal observations update two different
    records. ``attempt_number`` is 1-based (``PhysicalAttempt.number``).
    """
    return "%s#a%d" % (logical_request_id, attempt_number)


def new_downstream_commit_state() -> dict:
    """Fresh explicit downstream commit state for one response.

    Four flags, all clear: ``header_committed`` (a status line went
    out), ``bytes_committed`` (body-byte count on the wire),
    ``write_failed`` (a downstream write raised), and
    ``downstream_disconnected`` (the client is gone). The HTTP relay
    owns one of these per response; the commitment reading below is
    the only replay/commitment question the loop may ask it.
    """
    return {
        "header_committed": False,
        "bytes_committed": 0,
        "write_failed": False,
        "downstream_disconnected": False,
    }


def downstream_output_committed(state: Any) -> bool:
    """Whether any downstream header or byte is committed.

    True once a status line went out OR any body byte did. Delivery
    failure and disconnect alone never read as committed: they
    describe HOW delivery ended, not THAT bytes went out. Tolerant of
    legacy relay states that lack the explicit keys (reads clear).
    """
    try:
        if state.get("header_committed"):
            return True
        return int(state.get("bytes_committed") or 0) > 0
    except Exception:
        return False


_ERROR_CATEGORY_BY_KIND = {
    "rate_limited": "rate_limited",
    "auth_failure": "authentication",
    "quota_exhausted": "quota_exhausted",
    "invalid_request": "client_error",
    "capability_error": "capability_error",
    # Administrative refusal: deterministic for this deployment, never
    # a provider-health signal. Deliberately NOT in the transient set.
    "route_disabled": "route_disabled",
    # Known-bad credential: deterministic until requalified, never a
    # provider-health signal. Deliberately NOT in the transient set.
    "credential_unavailable": "credential_unavailable",
    "overload": "upstream_5xx",
    "upstream_outage": "transport",
    "protocol_violation": "transport",
    "incomplete_response": "incomplete_response",
    "edge_rejection": "edge_rejection",
    # Downstream delivery outcome, never a provider-health signal and
    # never a replay trigger on its own.
    "client_disconnected": "client_disconnected",
}


def _attempt_category(result: Any) -> str:
    """Map an AttemptResult to the legacy retry-classification category.

    The adapter's normalized error kind drives the mapping; without an
    error, truncation and status codes do. Non-transient by default --
    only the known-transient categories below (plus a bare 429) ever
    authorize a replay through ``evaluate_retry``.
    """
    error = getattr(result, "error", None)
    kind = getattr(getattr(error, "kind", None), "value", None) or ""
    if kind:
        return _ERROR_CATEGORY_BY_KIND.get(kind, "transport")
    if getattr(result, "terminal_incomplete", False):
        return "truncated"
    status = int(getattr(result, "status", 0) or 0)
    if status == 429:
        return "rate_limited"
    if status >= 500:
        return "upstream_5xx"
    return "transport"


def map_admission_rejection(diagnostic: Any,
                            controller_status: Any) -> Any:
    """Map a controller admission diagnostic to a typed rejection.

    Pure function of the diagnostic snapshot: replicates the legacy
    request path's exact status/code/message/retry-after mapping
    (cooldown -> 429, circuit/model-pause/timeout/capacity -> 503
    variants). Imported here so the mapping is unit-testable without
    a handler; the coordinator calls it from ``acquire_admission``.
    """
    from gateway.runtime.context import AdmissionRejection

    diagnostic = dict(diagnostic or {})
    controller_status = dict(controller_status or {})
    reason = diagnostic.get("rejection_reason", "")
    retry_reason = diagnostic.get("retry_admission_reason", "")
    # A readiness snapshot may have been taken before a request-specific
    # terminal condition was observed. The terminal rejection owns the
    # response category; never let a stale "ready" value mislabel it.
    if reason in {"gateway_draining", "controller_shutdown"}:
        retry_reason = reason
        diagnostic["retry_admission_reason"] = reason
    # ``admission_diagnostic()`` uses "ready" for a live snapshot with no
    # active blocker. A request can nevertheless be rejected after its queue
    # deadline when the shared provider/account capacity remains occupied. Do
    # not let that snapshot default escape as request outcome telemetry.
    if retry_reason in ("", "ready") and reason in {
        "admission_timeout", "admission_capacity", "provider_capacity",
        "account_capacity",
    }:
        diagnostic["retry_admission_reason"] = "admission_capacity"
        retry_reason = "admission_capacity"
    elif retry_reason in ("", "ready") and reason:
        diagnostic["retry_admission_reason"] = reason
        retry_reason = reason
    rate_limited = reason == "rate_limit_backoff"
    circuit_open = reason == "provider_circuit_open"
    model_paused = reason == "model_paused"
    raw_retry = float(diagnostic.get("retry_after_seconds", 0) or 0.0)
    retry_after = max(1, int(raw_retry + 0.999))
    # An outstanding recovery probe has no knowable completion time, so the
    # gateway cannot promise an instant. It still owes the caller a usable
    # hint, and the hint must not be the fabricated one-second value: a
    # client that obeys a one-second Retry-After against a route that cannot
    # admit it for minutes turns one blocked route into a retry storm.
    #
    # A KNOWN deadline is the one case where the advertised instant is a
    # promise the gateway keeps -- the circuit will attempt its probe then --
    # so that value is published exactly. Every other circuit rejection,
    # INCLUDING one whose diagnostic carries no typed signal at all, falls
    # back to the bounded recheck floor. Absent evidence of a keepable
    # schedule must never be read as "come back in one second".
    #
    # The admission owner owns the floor value; this mapping only refuses
    # to advertise less than that floor.
    circuit_deadline_known = bool(
        diagnostic.get("circuit_retry_deadline_known", False))
    if circuit_open and not circuit_deadline_known:
        retry_after = max(
            int(CIRCUIT_PROBE_RECHECK_FLOOR_SECONDS),
            int(raw_retry + 0.999),
        )
    model_rate_limited = (
        model_paused and diagnostic.get("model_pause_reason") == "429")
    upstream_rate_limited = rate_limited or model_rate_limited
    if circuit_open:
        error_message = (
            "the requested provider route is temporarily unavailable")
        error_code = "ALL_PROVIDER_CIRCUITS_OPEN"
    elif rate_limited:
        error_message = "upstream rate limit cooldown is active"
        error_code = "UPSTREAM_RATE_LIMITED_COOLDOWN"
    elif model_rate_limited:
        error_message = "upstream model rate limit cooldown is active"
        error_code = "UPSTREAM_MODEL_RATE_LIMITED_COOLDOWN"
    elif model_paused:
        error_message = "model capacity is paused"
        error_code = "MODEL_CAPACITY_PAUSED"
    elif reason == "admission_timeout":
        error_message = "gateway queue wait exceeded its request budget"
        error_code = "GATEWAY_QUEUE_TIMEOUT"
    elif reason == "gateway_draining":
        error_message = "gateway is draining and is not accepting new requests"
        error_code = "GATEWAY_DRAINING"
    elif reason == "controller_shutdown":
        error_message = "gateway is shutting down and is not accepting new requests"
        error_code = "GATEWAY_SHUTTING_DOWN"
    else:
        error_message = "gateway at capacity"
        error_code = "GATEWAY_AT_CAPACITY"
    return AdmissionRejection(
        reason=reason,
        downstream_status=429 if upstream_rate_limited else 503,
        error_code=error_code,
        error_message=error_message,
        retry_after=retry_after,
        upstream_rate_limited=upstream_rate_limited,
        diagnostic=diagnostic,
        controller_status=controller_status,
    )
