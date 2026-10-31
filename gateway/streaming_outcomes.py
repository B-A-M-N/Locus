"""Terminal guard outcomes and legacy completion classification."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from gateway.streaming_sse import _parse_sse_event
from gateway.streaming_semantics import (
    _extract_output_text, _sse_terminal_result,
)
from gateway.streaming_matchers import _STUB_PHRASES


class GuardOutcome(str):
    """Typed guard result: never conflate unavailable with legitimate."""

    LEGITIMATE = "legitimate"
    STUB = "stub"
    INCOMPLETE = "incomplete"
    CLASSIFICATION_ERROR = "classification_error"


@dataclass(frozen=True)
class TerminalGuardVerdict:
    """Typed terminal guard verdict for one completed upstream attempt.

    Owner: ``gateway.streaming`` (detection rules live here, next to the
    legacy classifiers). Produced by :func:`classify_terminal_guard`
    from either the shared runaway-guard bridge or the legacy inline
    fallback, and consumed by the coordinator's retry/budget/fuse
    logic via ``AttemptResult.guard_verdict``. ``stub_reason`` names
    the classified placeholder (``""`` for unclassified no-progress,
    which charges only the fuse tier); ``no_progress`` marks a
    withheld-or-failed non-progressing completion; ``tripped`` reports
    the guard's independent runaway backstop. ``classification_error``
    marks an unavailable classifier (bridge raised, fallback raised,
    or the scan itself failed): fail-closed, never ``None``. ``None``
    from :func:`classify_terminal_guard` means positively
    :data:`GuardOutcome.LEGITIMATE` genuine progress -- never
    classifier-unavailable. Use :func:`guard_outcome_of` to map.
    """

    stub_reason: str = ""
    no_progress: bool = False
    disposition: str = ""
    detector: str = ""
    fingerprint: str = ""
    guard_reason: str = ""
    tripped: bool = False
    retry: bool = False
    wasted_tokens: int = 0
    classification_error: bool = False
    classification_error_reason: str = ""
    # Explicit SUSPECTED record (P2): a warmup phrase embedded in
    # otherwise substantive content. ``no_progress`` stays False, so
    # every consumer observes a legitimate outcome; the suspicion is
    # preserved here as telemetry instead of being silently dropped
    # (returned as None) or silently upgraded to a stub (CONFIRMED).
    suspect_reason: str = ""


def is_local_precommit_failure(verdict: Any) -> bool:
    """Unclassified gate failures provide no proof of a provider outage or stub."""
    return verdict is not None and (
        bool(getattr(verdict, "classification_error", False))
        or (getattr(verdict, "detector", "") == "precommit_gate"
            and not getattr(verdict, "stub_reason", ""))
    )


def guard_outcome_of(
    verdict: Optional["TerminalGuardVerdict"],
) -> str:
    """Map a classifier result to a typed :class:`GuardOutcome`."""
    if verdict is None:
        return GuardOutcome.LEGITIMATE
    if bool(getattr(verdict, "classification_error", False)):
        return GuardOutcome.CLASSIFICATION_ERROR
    if bool(getattr(verdict, "no_progress", False)):
        reason = str(getattr(verdict, "stub_reason", "") or "")
        if reason:
            return GuardOutcome.STUB
        return GuardOutcome.INCOMPLETE
    return GuardOutcome.LEGITIMATE


def _legacy_non_progressing(event: bytes, config: "GatewayConfig") -> bool:
    """
    Fallback no-progress probe used only when the shared guard is unavailable.

    Kept minimal on purpose: the reusable package is the authority, and this
    exists so the gateway is never left unprotected if it cannot be imported.
    """
    try:
        parsed = _parse_sse_event(event)
    except Exception:
        return False
    payload = parsed["json"]
    if not isinstance(payload, dict):
        return False
    if _extract_output_text(payload).strip():
        return False
    response = payload.get("response")
    usage = payload.get("usage")
    if not isinstance(usage, dict) and isinstance(response, dict):
        usage = response.get("usage")
    if isinstance(usage, dict):
        out = usage.get("output_tokens")
        if isinstance(out, (int, float)) and out > 0:
            return False
    return True


def _legacy_classify_terminal(event: bytes, endpoint: str,
                             config: "GatewayConfig",
                             input_tokens: int) -> Optional[str]:
    """Fallback terminal classifier used only when the shared guard is absent."""
    parsed = _parse_sse_event(event)
    completed, failed = _sse_terminal_result(event, endpoint)
    if not completed or failed:
        return None
    payload = parsed["json"]
    if not isinstance(payload, dict):
        return None
    text = _extract_output_text(payload).strip()
    lowered = text.lower()
    if getattr(config, "stub_phrase_detection_enabled", True):
        for phrase in _STUB_PHRASES:
            if phrase in lowered:
                return "model_warming"
    if not getattr(config, "stub_empty_detection_enabled", True):
        return None
    if input_tokens >= getattr(config, "stub_large_prompt_tokens", 32_000) and not text:
        return "empty_completion"
    return None
