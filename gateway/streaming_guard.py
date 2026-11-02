"""Incremental evidence and terminal policy for guarded streams."""
from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Any, List, Optional, Tuple

from gateway.guard import _RG
from gateway.streaming_quotes import QuoteParityLexer
from gateway.streaming_sse import _iter_sse_events, _parse_sse_event
from gateway.streaming_evidence import (
    GuardOutcome, IncrementalPhraseMatcher, IncrementalStreamEvidence,
    StubEvidence, TerminalGuardVerdict, accumulated_output_text,
    accumulated_stub_match, guard_outcome_of, is_local_precommit_failure,
    stub_evidence_for, _accumulated_stub_reason, _legacy_classify_terminal,
    _legacy_non_progressing, _match_is_quoted,
)
from gateway.streaming_semantics import (
    _extract_output_text, _payload_has_tool, _sse_has_assistant_output,
    _sse_is_responses_start, _sse_terminal_result,
)


def _terminal_stub_level(*, event: bytes = b"",
                         evidence: Any = None,
                         context_text: str = "",
                         tool_calls: int = 0) -> str:
    """Evidence level for a text-free terminal (shared helper).

    Prefers the incremental attempt evidence (which observed every
    frame exactly once, regardless of padding or fragmentation) and
    falls back to the pure-function judgment over caller-held context
    text for paths without an accumulator. Never raises.
    """
    try:
        if evidence is not None:
            try:
                if int(getattr(evidence, "events_seen", 0) or 0) > 0:
                    return evidence.stub_evidence()
            except Exception:
                pass
        return stub_evidence_for(context_text or "",
                                 tool_calls=int(tool_calls or 0))
    except Exception:
        return StubEvidence.CONFIRMED


def classify_terminal_guard(event: bytes, *, endpoint: str = "",
                            config: Any = None,
                            input_tokens: Optional[int] = None,
                            bridge: Any = None,
                            context_text: Optional[str] = None,
                            evidence: Any = None
                            ) -> Optional[TerminalGuardVerdict]:
    """Classify one terminal SSE event for the coordinator attempt loop.

    The shared runaway-guard bridge is authoritative when present
    (it also charges the wasted-token fuse as a side effect); the
    legacy inline classifiers above are the fallback when the guard
    package is unavailable. Returns None for genuine progress.
    Never raises: classification must not fail the request it
    observes.
    """
    try:
        if bridge is not None:
            try:
                verdict = bridge.classify(
                    event, input_tokens=input_tokens, http_status=200,
                    endpoint=endpoint or "")
            except Exception as exc:
                # Fail-closed: the bridge is unavailable for this
                # event. A local-fallback attempt below may still
                # classify; only when nothing reliable remains do we
                # report CLASSIFICATION_ERROR (never None).
                verdict = None
                bridge_error: Optional[str] = "bridge: %s: %s" % (
                    type(exc).__name__, exc)
            else:
                bridge_error = None
            if verdict is not None and bool(
                    getattr(verdict, "is_no_progress", False)):
                return TerminalGuardVerdict(
                    stub_reason=str(
                        getattr(verdict, "reason", "") or ""),
                    no_progress=True,
                    disposition=str(
                        getattr(verdict, "disposition", "") or ""),
                    detector=str(
                        getattr(verdict, "detector", "") or ""),
                    fingerprint=str(
                        getattr(verdict, "fingerprint", "") or ""),
                    guard_reason=str(
                        getattr(verdict, "reason", "") or ""),
                    tripped=bool(getattr(verdict, "tripped", False)),
                    retry=bool(getattr(verdict, "retry", False)),
                    wasted_tokens=int(
                        getattr(verdict, "wasted_tokens", 0) or 0),
                )
            if verdict is not None:
                # The bridge cleared this terminal for runaway patterns,
                # but a TEXT-FREE terminal ([DONE], empty payload) carries
                # no content for any content rule to judge -- including
                # the bridge, which only ever saw this one frame. Apply
                # the incremental evidence judgment (P1/P2) before
                # reporting legitimate: a warmup placeholder split
                # across independent SSE events is only visible in the
                # accumulation, while a quoted/code-fenced/diverse
                # accumulation is SUSPECTED (released with telemetry),
                # never CONFIRMED. Terminals WITH their own text were
                # already judged on that text.
                if (config is not None
                        and (context_text
                             or (evidence is not None and bool(
                                 getattr(evidence, "events_seen", 0))))
                        and getattr(config,
                                    "stub_phrase_detection_enabled", True)):
                    try:
                        _own = _extract_output_text(
                            _parse_sse_event(event).get("json"))
                    except Exception:
                        _own = ""
                    if (_own or "").strip() in ("", "[DONE]"):
                        try:
                            _tools = 0
                            if evidence is not None:
                                try:
                                    _tools = int(
                                        getattr(evidence, "tool_calls",
                                                0) or 0)
                                except Exception:
                                    _tools = 0
                            _level = _terminal_stub_level(
                                evidence=evidence,
                                context_text=context_text or "",
                                tool_calls=_tools)
                        except Exception:
                            _level = StubEvidence.CONFIRMED
                        if _level is StubEvidence.CONFIRMED:
                            return TerminalGuardVerdict(
                                stub_reason="model_warming",
                                no_progress=True,
                                detector="stream_evidence",
                                guard_reason=(
                                    "accumulated precommit text matches "
                                    "stub phrase"))
                        if _level is StubEvidence.SUSPECTED:
                            # The shared guard already cleared this
                            # terminal: the suspicion stands as
                            # telemetry (bridge is the policy
                            # authority), and the outcome stays
                            # legitimate -- never silently upgraded.
                            return TerminalGuardVerdict(
                                no_progress=False,
                                detector="stream_evidence",
                                guard_reason=(
                                    "suspected_stub_phrase_released"),
                                suspect_reason=(
                                    "warmup phrase in substantive "
                                    "content"))
                return None
            if bridge_error is not None:
                # Bridge unavailable and produced no verdict: fall
                # through to the validated local fallback when one is
                # configured; otherwise report the error typed.
                if config is None:
                    return TerminalGuardVerdict(
                        no_progress=True,
                        classification_error=True,
                        classification_error_reason=bridge_error,
                        detector="guard_bridge",
                        guard_reason=bridge_error)
                # Fall through with bridge_error retained: the local
                # rules below are authoritative when configured, and a
                # local failure below reports both causes.
            else:
                if config is None:
                    return None
        elif config is None:
            return None
        else:
            bridge_error = None
        tokens = int(input_tokens or 0)
        try:
            reason = _legacy_classify_terminal(
                event, endpoint or "", config, tokens)
        except Exception as exc:
            chained = ("legacy: %s: %s" % (type(exc).__name__, exc))
            if bridge_error:
                chained = bridge_error + "; " + chained
            return TerminalGuardVerdict(
                no_progress=True,
                classification_error=True,
                classification_error_reason=chained,
                detector="legacy_stub_classifier",
                guard_reason=chained)
        if reason:
            return TerminalGuardVerdict(
                stub_reason=reason, no_progress=True,
                detector="legacy_stub_classifier",
                guard_reason=reason)
        if ((context_text
             or (evidence is not None and bool(
                 getattr(evidence, "events_seen", 0))))
                and getattr(config, "stub_phrase_detection_enabled", True)):
            # A warmup placeholder split across independent SSE events
            # carries no text on its terminal frame, so the event-only
            # rule above misses it. Judge the incremental evidence
            # instead -- but only when the terminal frame itself
            # carries no output text (a terminal WITH its own genuine
            # text was already judged above). CONFIRMED withholds;
            # SUSPECTED releases with an explicit verdict (the local
            # fallback is the policy authority when no bridge
            # cleared/flagged this terminal); NONE stays legitimate.
            try:
                own_text = _extract_output_text(
                    _parse_sse_event(event).get("json"))
            except Exception:
                own_text = ""
            # A bare terminal marker ([DONE], empty payload) carries no
            # output text of its own: judge the accumulation.
            if (own_text or "").strip() in ("", "[DONE]"):
                try:
                    _tools = 0
                    if evidence is not None:
                        try:
                            _tools = int(
                                getattr(evidence, "tool_calls", 0) or 0)
                        except Exception:
                            _tools = 0
                    _level = _terminal_stub_level(
                        evidence=evidence,
                        context_text=context_text or "",
                        tool_calls=_tools)
                except Exception:
                    _level = StubEvidence.CONFIRMED
                if _level is StubEvidence.CONFIRMED:
                    return TerminalGuardVerdict(
                        stub_reason="model_warming",
                        no_progress=True,
                        detector="stream_evidence",
                        guard_reason=(
                            "accumulated precommit text matches stub "
                            "phrase"))
                if _level is StubEvidence.SUSPECTED:
                    return TerminalGuardVerdict(
                        no_progress=False,
                        detector="stream_evidence",
                        guard_reason="suspected_stub_phrase_released",
                        suspect_reason=(
                            "warmup phrase in substantive content"))
        # A text-free terminal is judged on the ACCUMULATION when the
        # attempt's incremental evidence is available, because the
        # terminal frame alone cannot show the work that preceded it.
        #
        # The legacy event-only rule below asks "does THIS frame carry
        # output text or usage?". For a Responses-style terminal
        # (``response.completed`` with an empty ``output`` array and no
        # usage block) the answer is always no -- the answer text was
        # already delivered in earlier delta frames. Applying that
        # event-only rule to such a terminal withholds a COMPLETE,
        # genuine stream and turns it into a 502, even though the
        # attempt evidence shows real output text was produced.
        #
        # So when the attempt evidence positively records genuine output
        # (answer text or tool calls), the accumulated result is
        # authoritative and the event-only fallback must not re-withhold
        # it. The stub judgment above still runs FIRST: a confirmed stub
        # phrase in the accumulation still withholds, and a suspected one
        # still releases with telemetry. This only changes the case where
        # the accumulation is neither confirmed nor suspected.
        try:
            accumulated_output = bool(
                evidence is not None
                and int(getattr(evidence, "text_chars_total", 0) or 0) > 0)
        except Exception:
            accumulated_output = False
        try:
            accumulated_tools = bool(
                evidence is not None
                and int(getattr(evidence, "tool_calls", 0) or 0) > 0)
        except Exception:
            accumulated_tools = False
        if accumulated_output or accumulated_tools:
            # The attempt evidence observed genuine output. The terminal
            # frame's own emptiness says nothing about that output, so
            # the event-only no-progress fallback must not apply.
            if bridge_error is not None:
                return TerminalGuardVerdict(
                    no_progress=False,
                    detector="stream_evidence",
                    guard_reason=(
                        "accumulated output precedes a text-free terminal"),
                    suspect_reason=bridge_error)
            return None
        try:
            non_progressing = bool(_legacy_non_progressing(event, config))
        except Exception as exc:
            chained = ("legacy_no_progress: %s: %s"
                       % (type(exc).__name__, exc))
            if bridge_error:
                chained = bridge_error + "; " + chained
            return TerminalGuardVerdict(
                no_progress=True,
                classification_error=True,
                classification_error_reason=chained,
                detector="legacy_no_progress",
                guard_reason=chained)
        if non_progressing:
            # Unclassified no-progress shape: withhold the completion
            # but leave stub_reason empty so the fuse tier, not the
            # stub tier, is what bounds it (legacy parity).
            return TerminalGuardVerdict(
                no_progress=True, detector="legacy_no_progress")
        if bridge_error is not None:
            # The bridge failed but every local rule reports genuine
            # progress for this event: the local verdict is the
            # reliable one, so report legitimate (None). The bridge
            # failure is telemetry, not a block, when the fallback
            # positively clears the event.
            return None
        return None
    except Exception as exc:
        return TerminalGuardVerdict(
            no_progress=True,
            classification_error=True,
            classification_error_reason="classifier: %s: %s" % (
                type(exc).__name__, exc),
            detector="classifier",
            guard_reason="classifier failure")


def scan_precommit_window(held: bytes, endpoint: str = "") -> Tuple[Optional[bytes], bool, int]:
    """Inspect held precommit bytes for the stream gate.

    Returns ``(terminal_event, progress_seen, frame_count)``: the
    first complete TERMINAL SSE frame if one is fully buffered (else
    None); whether any complete frame already carries assistant
    output, tool content, or a valid nonterminal Responses start event
    (safe to release the stream while terminal checks remain active); and how many
    complete frames are buffered. Incomplete tail bytes are never
    treated as terminal. Never raises.
    """
    try:
        terminal: Optional[bytes] = None
        progress = False
        frames = 0
        for frame in _iter_sse_events([bytes(held or b"")]):
            frames += 1
            try:
                if (_sse_has_assistant_output(frame)
                        or _sse_is_responses_start(frame)):
                    progress = True
            except Exception:
                pass
            try:
                completed, failed = _sse_terminal_result(
                    frame, endpoint or "")
            except Exception:
                completed, failed = None, None
            if completed and not failed and terminal is None:
                terminal = bytes(frame)
        return terminal, progress, frames
    except Exception:
        return None, False, 0
