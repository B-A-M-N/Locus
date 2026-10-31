"""Credential health and durable lifecycle recording for physical attempts."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from gateway.runtime.coordinator_support import _attempt_category


@dataclass(frozen=True)
class AttemptRecord:
    category: str
    succeeded: bool
    may_have_executed: bool
    recorded_entry: Any = None
    error: str = ""


def record_attempt_outcome(
    *,
    logical: Any,
    physical: Any,
    plan: Any,
    result: Any,
    attempt_id: str,
    credential_id: str,
    credential_version: str,
    record_attempt_result: Any,
) -> AttemptRecord:
    """Update credential health, finalize lifecycle, and persist usage."""
    category = _attempt_category(result)
    succeeded = (
        result.error is None
        and 200 <= int(result.status or 0) < 300
        and not result.terminal_incomplete
    )
    evidence_name = getattr(
        getattr(result, "evidence", None), "name",
        getattr(result, "evidence", None))
    may_have_executed = evidence_name not in ("NOT_SENT", "NOT_EXECUTED")

    try:
        # Provider-confirmed health changes are scoped to the exact bound
        # credential. Health bookkeeping stays best effort and never alters
        # the attempt's execution outcome.
        from gateway.credentials.health import default_registry
        error_kind = getattr(
            getattr(getattr(result, "error", None), "kind", None),
            "value", "") or ""
        if (error_kind in ("quota_exhausted", "auth_failure", "rate_limited")
                or succeeded):
            identity = credential_id or ""
            if identity:
                registry = default_registry()
                version = credential_version or None
                if error_kind == "quota_exhausted":
                    registry.mark_exhausted(
                        identity, "provider reported quota exhaustion",
                        credential_version=version)
                elif error_kind == "auth_failure":
                    registry.mark_auth_failed(
                        identity, "provider rejected the credential",
                        credential_version=version)
                elif error_kind == "rate_limited":
                    try:
                        retry_after = float(
                            getattr(result.error, "retry_after", 60.0)
                            or 60.0)
                    except (TypeError, ValueError):
                        retry_after = 60.0
                    registry.mark_rate_limited(
                        identity, retry_after_s=retry_after,
                        credential_version=version)
                elif succeeded:
                    registry.note_success(
                        identity,
                        observed_at=getattr(physical, "started_at", None),
                        credential_version=version)
    except Exception:
        pass

    try:
        logical.complete_attempt(
            physical,
            status=result.status or None,
            outcome_category=category,
            execution_outcome=result.evidence,
        )
        entry = record_attempt_result(
            plan,
            result,
            attempt_id=attempt_id,
            credential_id=credential_id,
            credential_version=credential_version,
            attempt=physical.number,
            wasted=(not succeeded),
        )
        return AttemptRecord(category, succeeded, may_have_executed, entry)
    except Exception as exc:
        return AttemptRecord(
            category, succeeded, may_have_executed,
            error="attempt outcome recording failed: %s: %s"
                  % (type(exc).__name__, exc),
        )
