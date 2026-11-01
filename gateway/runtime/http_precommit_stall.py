"""Fail-closed normalization for precommit stall outcomes."""

from __future__ import annotations

from typing import Any


def amend_stalled_precommit_result(context: Any, result: Any) -> Any:
    H = context.wire_writer.handler
    state = context.state
    try:
        _gate_obj = state.get("precommit_gate")
        _stalled = (
            bool(
                getattr(_gate_obj, "stalled", None) is not None
                and _gate_obj.is_stalled()
            )
            if _gate_obj is not None
            else False
        )
        _gate_reason = (
            str(getattr(_gate_obj, "stall_reason", "") or "")
            if _gate_obj is not None
            else ""
        )
        _merr = str(state.get("precommit_error") or "")
        _withheld = state.get("withheld_guard_verdict")
        _uncommitted = not bool(state.get("headers_sent"))
        # Deterministic disconnect-vs-deadline ordering (P0-02.10):
        # a downstream disconnect observed live always wins over a
        # coincident stall signal. The disconnect path owns the
        # outcome (no 504 synthesis, no stub amendment of a gone
        # client); the stall signal stays as gate telemetry only.
        # The live check runs here -- not just the cached flag --
        # so a disconnect racing the deadline is still observed.
        try:
            _gone = bool(state.get("downstream_disconnected"))
            if not _gone:
                _gone = bool(H._client_is_disconnected())
        except Exception:
            _gone = True
            state["downstream_disconnected"] = True
        if _gone:
            state["downstream_disconnected"] = True
        if (
            (not _gone)
            and (
                _stalled
                or _merr
                or (
                    _withheld is not None
                    and bool(getattr(_withheld, "classification_error", False))
                )
            )
            and _uncommitted
        ):
            if _withheld is None:
                try:
                    from gateway.streaming import (
                        TerminalGuardVerdict as _TGV,
                    )

                    _reason = _merr or _gate_reason or "precommit_stall_timeout"
                    _withheld = _TGV(
                        no_progress=True,
                        classification_error=bool(_merr),
                        classification_error_reason=_reason,
                        detector="precommit_gate",
                        guard_reason=_reason,
                    )
                    state["withheld_guard_verdict"] = _withheld
                except Exception:
                    _withheld = None
            try:
                import dataclasses as _dc_stall
                from gateway.providers.base import (
                    ProviderError,
                    ProviderErrorKind,
                )
                from gateway.transport import OutcomeEvidence
                _interactive_deadline = (
                    _merr == "interactive_no_answer_deadline"
                    or _gate_reason == "interactive_no_answer_deadline")

                _msg = _merr or _gate_reason or "precommit stall: upstream incomplete"
                # Sanitized: reason token only -- no prompt text,
                # secrets, or bodies.
                _safe_reason = "".join(
                    ch for ch in str(_msg or "") if ch.isalnum() or ch in " _:.-"
                )[:160]
                result = _dc_stall.replace(
                    result,
                    guard_verdict=(
                        _withheld
                        if _withheld is not None
                        else getattr(result, "guard_verdict", None)
                    ),
                    error=ProviderError(
                        kind=(ProviderErrorKind.INCOMPLETE_RESPONSE
                              if _interactive_deadline
                              else ProviderErrorKind.UPSTREAM_OUTAGE),
                        message=(
                            "upstream incomplete before commit "
                            "(%s)" % (_safe_reason or "precommit_stall")
                        ),
                        status=int(getattr(result, "status", 0) or 0),
                    ),
                    evidence=OutcomeEvidence.EXECUTED,
                )
            except Exception:
                pass
    except Exception:
        pass
    return result
