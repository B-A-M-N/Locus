"""HTTP response construction for an abandoned retry."""

from __future__ import annotations

import json
from typing import Any


def finalize_abandoned_response(context: Any, result: Any, status: int) -> bool:
    outcome = context.outcome
    route_model = context.route_model
    state = context.state
    log_entry = context.log_entry
    _record_request_views = context.record_request_views
    _relay_buffered = context.relay_buffered
    reason_text = outcome.reason or ""
    code = reason_text.split(":", 1)[0].strip()
    message = (
        reason_text.split(":", 1)[1].strip() if ":" in (reason_text) else reason_text
    )
    # The coordinator reason carries an internal
    # "[retry_decision=...]" marker; it is parsed below and must
    # never reach the client-facing message.
    marker = "[retry_decision="
    if marker in message:
        message = message.split(marker, 1)[0].strip()
    wire_status = (
        429
        if code
        in (
            "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
            "GATEWAY_RETRY_BUDGET_EXHAUSTED",
        )
        else 503
    )
    # Legacy parity: a synthesized 429 names the rate-limit scope
    # taxonomy ("unknown" when the upstream sent nothing usable),
    # exactly like the deleted loop's send_retry_failure payload.
    # The scope comes from the refused attempt's own response, so
    # cooldown/budget refusals stay attributable after the retry
    # state that produced them is gone.
    try:
        from gateway.routing import safe_rate_limit_metadata

        scope_metadata = safe_rate_limit_metadata(
            dict(getattr(result, "headers", None) or {}),
            bytes(getattr(result, "body", None) or b""),
        )
    except Exception:
        scope_metadata = {}
    log_entry.rate_limit_scope = str(scope_metadata.get("rate_limit_scope", "unknown"))
    log_entry.rate_limit_scope_source = str(
        scope_metadata.get("rate_limit_scope_source", "unknown")
    )
    # Legacy parity: the synthesized body carries the refused
    # attempt's own allowlisted provider error identity, exactly
    # like the deleted loop's send_retry_failure payload.
    provider_error_code = str(scope_metadata.get("provider_error_code", ""))
    provider_error_type = str(scope_metadata.get("provider_error_type", ""))
    upstream_request_id = str(scope_metadata.get("upstream_request_id", ""))
    # The coordinator reason carries "[retry_decision=...]"; the
    # per-attempt record and the logical log mirror the deleted
    # loop's own retry_decision fields.
    retry_decision = ""
    if marker in reason_text:
        retry_decision = reason_text.split(marker, 1)[1].split("]", 1)[0].strip()
    # Legacy parity: the synthesized 429 carries the upstream
    # Retry-After under its canonical name. The adapter
    # lowercases upstream header names, so re-canonicalize here
    # (and drop the lowercase alias to avoid a doubled header).
    try:
        retry_after_raw = state.get("retry_after")
        retry_after_seconds = max(1, int(float(retry_after_raw or 0) + 0.999))
    except (TypeError, ValueError):
        retry_after_seconds = 1
    state["headers"] = {
        key: value
        for key, value in dict(state.get("headers") or {}).items()
        if key.lower() != "retry-after"
    }
    state["headers"]["Retry-After"] = str(retry_after_seconds)
    error_body = json.dumps(
        {
            "error": message,
            "error_code": code,
            "gateway_error_code": code,
            "upstream_status": status,
            "downstream_status": wire_status,
            "upstream_failure_category": (
                "rate_limited" if wire_status == 429 else "gateway_capacity"
            ),
            "rate_limit_scope": log_entry.rate_limit_scope,
            "rate_limit_scope_source": (log_entry.rate_limit_scope_source),
            "provider_error_code": provider_error_code,
            "provider_error_type": provider_error_type,
            "upstream_request_id": upstream_request_id,
            "retry_after_seconds": retry_after_seconds,
            "model": route_model,
            "physical_attempt_count": (
                len(getattr(log_entry, "physical_attempts", ()) or ())
            ),
        }
    ).encode("utf-8")
    _relay_buffered(wire_status, error_body)
    try:
        attempts = getattr(log_entry, "physical_attempts", None) or []
        if attempts and retry_decision:
            last = attempts[-1]
            if not last.get("retry_decision"):
                last["retry_decision"] = retry_decision
            if not last.get("upstream_request_id"):
                last["upstream_request_id"] = upstream_request_id
    except Exception:
        pass
    log_entry.retry_decision = retry_decision
    log_entry.http_status = wire_status
    log_entry.downstream_status = wire_status
    log_entry.logical_status = wire_status
    log_entry.upstream_status = status
    log_entry.error = message
    log_entry.gateway_error_code = code
    log_entry.failure_category = (
        "rate_limited" if wire_status == 429 else "gateway_capacity"
    )
    log_entry.lifecycle_attempt_count = (
        int(getattr(outcome, "attempts", 0) or 0)
        if outcome is not None else 0
    )
    log_entry.physical_attempt_count = len(
        getattr(log_entry, "physical_attempts", ()) or ())
    log_entry.final_gateway_outcome = code.lower()
    _record_request_views()
    return True
