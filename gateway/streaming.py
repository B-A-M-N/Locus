"""SSE framing, stream lifecycle, and provider-usage extraction.

Extracted byte-exact from ``fi_gateway.py``. Owns parsing upstream SSE events,
the observational stream-diagnostics collector, legacy terminal / no-progress
classification, provider-usage extraction, and ``_upstream_body`` -- the
stream-lifecycle entry point that ties the raw transport reader to SSE event
framing (and buffered/decompressed body delivery).

Depends on the already-extracted ``transport``, ``usage`` and ``guard`` leaves.
No import cycle: transport is a leaf, streaming builds on it.
"""
from __future__ import annotations

import json
import time
import zlib

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from gateway.guard import _RG
from gateway.transport import DownstreamClientDisconnected, _iter_read
from gateway.usage import _cache_evidence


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


class SSEFrameTooLarge(ValueError):
    """An upstream SSE event exceeded the configured bounded frame size."""


def _provider_usage(chunk: bytes, is_sse: bool) -> Dict[str, Any]:
    """Read only numeric usage counters from one JSON body or SSE event."""
    try:
        payload = (
            _parse_sse_event(chunk)["json"] if is_sse
            else json.loads(chunk.decode("utf-8", errors="strict"))
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        return {}
    if not isinstance(payload, dict):
        return {}
    candidates = [payload]
    for key in ("response", "data"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            candidates.append(nested)
    usage = next((node.get("usage") for node in candidates
                  if isinstance(node.get("usage"), dict)), None)
    if not isinstance(usage, dict):
        return {}
    input_tokens = usage.get("input_tokens", usage.get("prompt_tokens"))
    output_tokens = usage.get("output_tokens", usage.get("completion_tokens"))
    result = {}
    if isinstance(input_tokens, int) and not isinstance(input_tokens, bool) and input_tokens >= 0:
        result["actual_input_tokens"] = input_tokens
    if isinstance(output_tokens, int) and not isinstance(output_tokens, bool) and output_tokens >= 0:
        result["actual_output_tokens"] = output_tokens
    evidence = _cache_evidence(usage)
    if evidence.authoritative is not None:
        result["cached_input_tokens"] = evidence.authoritative
    if evidence.raw is not None and evidence.raw != evidence.authoritative:
        result["raw_cached_input_tokens"] = evidence.raw
    if evidence.anomaly:
        result["cache_usage_anomaly"] = evidence.anomaly
    return result


class JSONUsageCollector:
    """Collect usage from fragmented JSON responses within a fixed bound."""

    def __init__(self, max_bytes: int = 4 * 1024 * 1024) -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self.max_bytes = max_bytes
        self._buffer = bytearray()
        self._overflow = False

    def observe(self, chunk: bytes) -> None:
        if self._overflow or not chunk:
            return
        if len(self._buffer) + len(chunk) > self.max_bytes:
            self._buffer.clear()
            self._overflow = True
            return
        self._buffer.extend(chunk)

    @property
    def overflowed(self) -> bool:
        return self._overflow

    def finish(self) -> Tuple[Dict[str, Any], str]:
        if self._overflow:
            return {}, "unobservable_size_limit"
        try:
            payload = json.loads(self._buffer.decode("utf-8", errors="strict"))
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
            return {}, "unobservable_invalid_json"
        if not isinstance(payload, dict):
            return {}, "unobservable_invalid_json"
        has_usage = isinstance(payload.get("usage"), dict) or any(
            isinstance(payload.get(key), dict)
            and isinstance(payload[key].get("usage"), dict)
            for key in ("response", "data")
        )
        if not has_usage:
            return {}, "absent"
        return _provider_usage(bytes(self._buffer), False), "complete"


class StreamDiagnostics:
    """Purely observational stream diagnostics collector.

    Counts heartbeats, content deltas, finish reasons and terminal markers
    without ever retaining assistant output text. It holds no control
    authority: it never decides whether a request succeeds, retries, or
    fails, so it can be wired into the read loop without coupling
    measurements to scheduling decisions.

    This is the seed for ``gateway/streaming.py`` in the planned
    decomposition; it lives here only until that extraction lands.
    """

    def __init__(self, start_time: float) -> None:
        self._start_time = start_time
        self._raw_chunks = 0
        self._raw_bytes = 0
        self._heartbeat_count = 0
        self._content_delta_count = 0
        self._finish_reason = ""
        self._terminal_marker = ""
        self._termination_reason = ""

    def observe_raw_chunk(self, chunk: bytes) -> None:
        """Record a transport chunk without interpreting it."""
        self._raw_chunks += 1
        if chunk:
            self._raw_bytes += len(chunk)

    def observe_sse_frame(self, chunk: bytes, path: str = "") -> None:
        """Classify one complete SSE frame.

        Comment/heartbeat lines, the OpenAI ``[DONE]`` sentinel, content
        deltas and finish reasons are counted; the text itself is discarded.
        """
        frame = chunk.strip()
        if not frame:
            return
        # Comment / keepalive line (": keepalive", ping, etc.)
        if frame.startswith(b":"):
            self._heartbeat_count += 1
            return
        if frame == b"data: [DONE]":
            self._terminal_marker = "done"
            return
        if not frame.startswith(b"data:"):
            return
        payload = frame[5:].strip()
        try:
            data = json.loads(payload)
        except (ValueError, TypeError):
            return
        if not isinstance(data, dict):
            return
        choices = data.get("choices")
        if isinstance(choices, list):
            for choice in choices:
                if not isinstance(choice, dict):
                    continue
                delta = choice.get("delta")
                if isinstance(delta, dict) and (
                    delta.get("content") or delta.get("reasoning_content")
                ):
                    self._content_delta_count += 1
                reason = choice.get("finish_reason")
                if reason:
                    self._finish_reason = str(reason)
            return
        if data.get("type") in {
            "response.output_text.delta",
            "response.content_part.done",
            "response.completed",
            "response.incomplete",
            "response.failed",
        }:
            self._content_delta_count += 1
        reason = data.get("finish_reason") or data.get("response", {}).get(
            "finish_reason"
        ) if isinstance(data.get("response"), dict) else data.get("finish_reason")
        if reason:
            self._finish_reason = str(reason)

    def record_termination(self, terminal_event_present: bool) -> None:
        """Record how the stream ended, without retaining its content."""
        self._termination_reason = (
            "terminal_event" if terminal_event_present else "no_terminal_event"
        )

    def as_dict(self) -> Dict[str, Any]:
        """Serialize counters only; assistant output is never included."""
        return {
            "heartbeat_count": self._heartbeat_count,
            "content_delta_count": self._content_delta_count,
            "finish_reason": self._finish_reason,
            "terminal_marker": self._terminal_marker,
            "termination_reason": self._termination_reason,
            "raw_chunks": self._raw_chunks,
            "raw_bytes": self._raw_bytes,
        }


def _parse_sse_event(event: bytes) -> Dict[str, Any]:
    event_type = ""
    data_lines: List[str] = []
    for raw_line in event.replace(b"\r\n", b"\n").split(b"\n"):
        line = raw_line.decode("utf-8", errors="replace")
        if not line or line.startswith(":"):
            continue
        field, separator, value = line.partition(":")
        if not separator:
            value = ""
        elif value.startswith(" "):
            value = value[1:]
        if field == "event":
            event_type = value
        elif field == "data":
            data_lines.append(value)
    data = "\n".join(data_lines)
    parsed: Any = data
    if data and data != "[DONE]":
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError:
            pass
    return {"event": event_type, "data": data, "json": parsed}


def _sse_terminal_result(event: bytes, endpoint: str) -> Tuple[Optional[str], Optional[str]]:
    parsed = _parse_sse_event(event)
    names = {parsed["event"]} if parsed["event"] else set()
    payload = parsed["json"]
    if isinstance(payload, dict):
        kind = payload.get("type") or payload.get("event")
        if kind:
            names.add(str(kind))
        response = payload.get("response")
        if isinstance(response, dict) and (response.get("status") or response.get("type")):
            names.add(str(response.get("status") or response.get("type")))
    short = {name.split(".", 1)[-1] for name in names}
    failed = bool({"failed", "error"} & short)
    completed = bool({"completed", "complete"} & short)
    if "/v1/messages" in endpoint:
        completed = completed or "message_stop" in names
        failed = failed or "error" in names
    if "/v1/chat/completions" in endpoint:
        completed = completed or parsed["data"] == "[DONE]" or (
            isinstance(payload, dict) and payload.get("finish_reason") is not None
        )
        failed = failed or isinstance(payload, dict) and payload.get("error") is not None
    return ("completed" if completed else None, "failed" if failed else None)


def _extract_output_text(payload: Any) -> str:
    """
    Assistant-visible text for a provider payload.

    Delegates to the shared adapter so gateway and library cannot drift on how
    provider output is located.
    """
    if _RG is not None:
        from runaway_guard.adapters.sse import extract_output_text as _extract
        return _extract(payload)
    texts: List[str] = []

    def walk(node: Any, depth: int = 0) -> None:
        if depth > 8:
            return
        if isinstance(node, str):
            texts.append(node)
            return
        if isinstance(node, list):
            for item in node:
                walk(item, depth + 1)
            return
        if not isinstance(node, dict):
            return
        direct = node.get("output_text")
        if isinstance(direct, str):
            texts.append(direct)
        # Text-carrying blocks (``{"type": "text_delta", "text": ...}``,
        # FI ``{"type": "output_text", "text": ...}``). The bridge reads
        # these when present; the fallback must see the same text or a
        # bridgeless deployment silently misses nested assistant
        # output (and nested warmup placeholders).
        value = node.get("text")
        if isinstance(value, str) and value:
            texts.append(value)
        for key in ("content", "output"):
            content = node.get(key)
            if isinstance(content, str) and content:
                texts.append(content)
            if isinstance(content, list):
                for block in content:
                    # Recurse: message blocks nest their text under a
                    # further ``content`` list (FI
                    # ``output[].content[].text``); a shallow
                    # ``block["text"]`` read alone misses it.
                    walk(block, depth + 1)
        for key in ("delta", "message", "response", "choices", "items"):
            if key in node:
                walk(node[key], depth + 1)

    walk(payload)
    return "\n".join(texts)


def _sse_has_assistant_output(event: bytes) -> bool:
    """Recognize output carried across provider SSE frames.

    Anthropic streams put text/tool blocks in earlier events and finish with a
    content-free ``message_stop``. The terminal frame alone therefore cannot
    establish that a long-context response was empty.
    """
    try:
        payload = _parse_sse_event(event)["json"]
    except Exception:
        return False
    if _extract_output_text(payload).strip():
        return True

    def has_text_delta(node: Any, depth: int = 0) -> bool:
        if depth > 8:
            return False
        if isinstance(node, list):
            return any(has_text_delta(item, depth + 1) for item in node)
        if not isinstance(node, dict):
            return False
        if (node.get("type") in {"text_delta", "output_text_delta"}
                and isinstance(node.get("text"), str)
                and bool(node["text"].strip())):
            return True
        return any(has_text_delta(value, depth + 1) for key, value in node.items()
                   if key in {"content", "content_block", "delta", "message",
                              "output", "response", "choices"})

    if has_text_delta(payload):
        return True

    def has_tool(node: Any, depth: int = 0) -> bool:
        if depth > 8:
            return False
        if isinstance(node, list):
            return any(has_tool(item, depth + 1) for item in node)
        if not isinstance(node, dict):
            return False
        if node.get("type") in {"tool_use", "function_call", "tool_call", "custom_tool_call"}:
            return True
        if node.get("tool_calls"):
            return True
        return any(has_tool(value, depth + 1) for key, value in node.items()
                   if key in {"content", "content_block", "delta", "message",
                              "output", "response", "choices"})

    return has_tool(payload)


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


#: Bound for accumulated precommit semantic state (P1-01): the gate
#: never retains a whole completion, only this much recent assistant
#: text when judging a terminal that carries no text of its own.
ACCUMULATED_CONTEXT_CHARS = 1000


def accumulated_output_text(held: bytes, *, endpoint: str = "",
                            max_chars: int = ACCUMULATED_CONTEXT_CHARS
                            ) -> str:
    """Bounded assistant text across all complete held SSE frames.

    Concatenates per-frame extracted output text (in order), capped at
    ``max_chars`` characters. Incomplete tail bytes are ignored; the
    accumulator never grows with the stream. Never raises.
    """
    try:
        parts = []
        total = 0
        for frame in _iter_sse_events([bytes(held or b"")]):
            try:
                parsed = _parse_sse_event(frame)
                payload = parsed.get("json")
            except Exception:
                continue
            if not isinstance(payload, dict):
                continue
            try:
                text = _extract_output_text(payload)
            except Exception:
                continue
            if not text:
                continue
            if total >= max_chars:
                break
            piece = text[:max_chars - total]
            parts.append(piece)
            total += len(piece)
        return "".join(parts)
    except Exception:
        return ""


_STUB_PHRASES = ("the model is starting up", "model is starting up",
                 "model is warming up", "warming up the model",
                 "model is loading, please wait",
                 "loading the model, please wait")


def accumulated_stub_match(context_text: str) -> str:
    """Public wrapper for the bounded stub-phrase match (P1-01).

    Returns ``"model_warming"`` when short accumulated assistant
    text matches a registered warmup placeholder, else ``""``.
    Used by the streaming precommit gate to hold (not release) a
    stream whose early deltas already read as a warmup placeholder.
    Never raises.
    """
    try:
        return _accumulated_stub_reason(context_text)
    except Exception:
        return ""


def _accumulated_stub_reason(context_text: str) -> str:
    """Stub-phrase match over accumulated precommit text (P1-01).

    Applies only to SHORT accumulated text: a warmup placeholder is a
    one-liner, while a legitimate response that quotes a startup
    message runs longer. Returns ``"model_warming"`` or ``""``.
    """
    try:
        lowered = (context_text or "").strip().lower()
    except Exception:
        return ""
    if not lowered or len(lowered) > ACCUMULATED_CONTEXT_CHARS:
        return ""
    for phrase in _STUB_PHRASES:
        if phrase in lowered:
            return "model_warming"
    return ""


def classify_terminal_guard(event: bytes, *, endpoint: str = "",
                            config: Any = None,
                            input_tokens: Optional[int] = None,
                            bridge: Any = None,
                            context_text: Optional[str] = None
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
                # the bounded accumulated stub-phrase check (P1-01)
                # before reporting legitimate: a warmup placeholder
                # split across independent SSE events is only visible
                # in the accumulation. Terminals WITH their own text
                # were already judged on that text; long accumulations
                # merely quoting a startup message stay legitimate.
                if (config is not None and context_text
                        and getattr(config,
                                    "stub_phrase_detection_enabled", True)):
                    try:
                        _own = _extract_output_text(
                            _parse_sse_event(event).get("json"))
                    except Exception:
                        _own = ""
                    if (_own or "").strip() in ("", "[DONE]"):
                        try:
                            _acc_reason = _accumulated_stub_reason(
                                context_text)
                        except Exception:
                            _acc_reason = ""
                        if _acc_reason:
                            return TerminalGuardVerdict(
                                stub_reason=_acc_reason,
                                no_progress=True,
                                detector="legacy_stub_classifier",
                                guard_reason=(
                                    "accumulated precommit text matches "
                                    "stub phrase"))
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
        if (context_text
                and getattr(config, "stub_phrase_detection_enabled", True)):
            # P1-01: a warmup placeholder split across independent SSE
            # events carries no text on its terminal frame, so the
            # event-only rule above misses it. Judge the BOUNDED
            # accumulated text instead -- but only when the terminal
            # frame itself carries no output text (a terminal WITH its
            # own genuine text was already judged above) and only for
            # short accumulations (a long response merely quoting a
            # startup message is legitimate discussion, not a stub).
            try:
                own_text = _extract_output_text(
                    _parse_sse_event(event).get("json"))
            except Exception:
                own_text = ""
            # A bare terminal marker ([DONE], empty payload) carries no
            # output text of its own: judge the bounded accumulation.
            if (own_text or "").strip() in ("", "[DONE]"):
                try:
                    accumulated_reason = _accumulated_stub_reason(
                        context_text)
                except Exception:
                    accumulated_reason = ""
                if accumulated_reason:
                    return TerminalGuardVerdict(
                        stub_reason=accumulated_reason,
                        no_progress=True,
                        detector="legacy_stub_classifier",
                        guard_reason=(
                            "accumulated precommit text matches stub "
                            "phrase"))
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
    output or tool content (genuine progress: the stream is real
    work flowing, so the gate must release it); and how many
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
                if _sse_has_assistant_output(frame):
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


def _iter_sse_events(chunks, max_event_size: int = 1024 * 1024):
    """Yield complete events immediately; discard incomplete terminal data."""
    if max_event_size <= 0:
        raise ValueError("max_event_size must be positive")
    pending = bytearray()
    for chunk in chunks:
        pending.extend(chunk)
        while True:
            boundary = pending.find(b"\n\n")
            crlf_boundary = pending.find(b"\r\n\r\n")
            if crlf_boundary >= 0 and (boundary < 0 or crlf_boundary < boundary):
                boundary, separator_size = crlf_boundary, 4
            elif boundary >= 0:
                separator_size = 2
            else:
                if len(pending) > max_event_size:
                    raise SSEFrameTooLarge(
                        f"upstream SSE event exceeded {max_event_size} bytes"
                    )
                break
            if boundary + separator_size > max_event_size:
                raise SSEFrameTooLarge(
                    f"upstream SSE event exceeded {max_event_size} bytes"
                )
            event = bytes(pending[:boundary + separator_size])
            del pending[:boundary + separator_size]
            if event:
                yield event


def _upstream_body(resp, encoding: str, expected_length: Optional[int] = None,
                   buffer_until_complete: bool = False,
                   stream_deadline: Optional[float] = None,
                   first_byte_timeout: Optional[float] = None,
                   read_idle_timeout: Optional[float] = None,
                   sse_aware: bool = False, disconnect_check=None,
                   sse_read_size: int = 16 * 1024,
                   max_sse_event_size: int = 1024 * 1024,
                   raw_chunk_observer=None, sse_frame_observer=None,
):
    """Yield body chunks, validating completion before buffered responses."""
    bytes_read = 0
    buffered = []

    def read_chunks():
        nonlocal bytes_read
        chunks = _iter_read(
            resp, sse_read_size, stream_deadline,
            first_byte_timeout, read_idle_timeout, disconnect_check,
            raw_chunk_observer=raw_chunk_observer,
        )
        if sse_aware:
            chunks = _iter_sse_events(chunks, max_sse_event_size)
        for chunk in chunks:
            if sse_aware and sse_frame_observer is not None:
                try:
                    sse_frame_observer(chunk)
                except Exception:
                    pass
            bytes_read += len(chunk)
            yield chunk

    def validate_length():
        if expected_length is not None and bytes_read != expected_length:
            raise ValueError(
                f"response body length mismatch: expected {expected_length}, "
                f"received {bytes_read}"
            )

    try:
        if encoding in ("gzip", "x-gzip"):
            d = zlib.decompressobj(16 + zlib.MAX_WBITS)  # gzip wrapper
            for chunk in read_chunks():
                out = d.decompress(chunk)
                if out:
                    if buffer_until_complete:
                        buffered.append(out)
                    else:
                        yield out
            if not d.eof:
                raise ValueError("incomplete gzip response body")
            validate_length()
            tail = d.flush()
            if tail:
                if buffer_until_complete:
                    buffered.append(tail)
                else:
                    yield tail
        elif encoding == "deflate":
            d = zlib.decompressobj()  # zlib wrapper
            for chunk in read_chunks():
                out = d.decompress(chunk)
                if out:
                    if buffer_until_complete:
                        buffered.append(out)
                    else:
                        yield out
            if not d.eof:
                raise ValueError("incomplete deflate response body")
            validate_length()
            tail = d.flush()
            if tail:
                if buffer_until_complete:
                    buffered.append(tail)
                else:
                    yield tail
        else:
            for chunk in read_chunks():
                if buffer_until_complete:
                    buffered.append(chunk)
                else:
                    yield chunk
            validate_length()
        if buffer_until_complete:
            payload = b"".join(buffered)
            if payload:
                yield payload
    finally:
        try:
            resp.close()
        except Exception:
            pass


def normalize_upstream_open(status: int, headers: Any, raw_stream: Any = None,
                            prebuffered_body: Any = None, *,
                            max_body_size: int,
                            stream_overall_timeout: float,
                            upstream_timeout: float,
                            first_byte_timeout: Any = None,
                            read_idle_timeout: Any = None,
                            client_timeout: Any = None,
                            sse_read_size: int = 16 * 1024,
                            max_sse_event_size: int = 1024 * 1024,
                            disconnect_check: Any = None) -> Any:
    """Normalize one opened upstream exchange to the handler 4-tuple shape.

    Shared by the legacy ``_forward`` and the adapter-executed bridge so
    both paths classify, bound, and wrap the upstream response identically:
    returns ``(status, headers, body_iter, error, diagnostics)`` where
    ``error`` is ``""`` on a success-shaped exchange, the legacy
    ``upstream_redirect_rejected`` / ``unsupported_content_encoding``
    tokens, or ``classify_failure(...)`` for an error-status body.
    A redirect closes the handle and yields no body; an error status with
    a prebuffered body is returned bounded (never re-read); anything else
    is wrapped in the accounted reader + ``_upstream_body`` with the same
    buffer/timeout/SSE policy the live path has always used.
    """
    from gateway.routing import classify_failure
    from gateway.transport import (
        _install_accounted_upstream_reader,
        _iter_bytes,
    )

    if 300 <= status < 400:
        # Do not read an upstream redirect body or retain its Location.
        # Its only effect is the bounded diagnostic status; no second
        # request is made.
        if raw_stream is not None:
            try:
                raw_stream.close()
            except Exception:
                pass
        return status, {}, _iter_bytes(b""), \
            "upstream_redirect_rejected", None
    normalized = {str(k).lower(): v for k, v in dict(headers or {}).items()}
    if prebuffered_body is not None:
        # Error-status branch: the legacy path returns these headers
        # untouched (no framing-header surgery, no encoding check) with
        # a bounded body and a classified error. Preserved exactly.
        raw = bytes(prebuffered_body)
        detail = raw[:8192].decode("utf-8", errors="replace")
        return status, normalized, _iter_bytes(raw), \
            classify_failure(status, detail, normalized), None
    encoding = (normalized.get("content-encoding") or "").lower()
    content_type = (normalized.get("content-type") or "").lower()
    try:
        expected_length = int(normalized.get("content-length", ""))
    except (TypeError, ValueError):
        expected_length = None
    for key in ("content-length", "transfer-encoding", "connection"):
        normalized.pop(key, None)
    if encoding not in ("", "identity"):
        # We request identity, but never claim to decode unsupported
        # encodings.
        normalized["content-encoding"] = encoding
        return status, normalized, raw_stream, \
            "unsupported_content_encoding", None
    normalized.pop("content-encoding", None)
    is_sse = "text/event-stream" in content_type
    overall = min(stream_overall_timeout, upstream_timeout)
    diagnostics = StreamDiagnostics(time.monotonic()) if is_sse else None
    # Swap in a reader whose over-read bytes stay visible to the
    # transport readiness poll; without this the select()-gated relay
    # can sit on an empty kernel buffer while decoded body bytes are
    # already buffered, delaying the first downstream write until more
    # upstream bytes arrive (whole-body buffering of the response).
    wrapped = _install_accounted_upstream_reader(raw_stream)
    return status, normalized, _upstream_body(
        wrapped,
        encoding,
        expected_length,
        buffer_until_complete=(
            expected_length is not None
            and expected_length <= max_body_size
            and not is_sse
        ),
        stream_deadline=time.monotonic() + (
            overall if is_sse else upstream_timeout),
        first_byte_timeout=first_byte_timeout if is_sse else None,
        read_idle_timeout=(read_idle_timeout or client_timeout)
        if is_sse else None,
        sse_aware=is_sse,
        disconnect_check=disconnect_check,
        sse_read_size=sse_read_size,
        max_sse_event_size=max_sse_event_size,
        raw_chunk_observer=(
            diagnostics.observe_raw_chunk if diagnostics else None),
        sse_frame_observer=(
            diagnostics.observe_sse_frame if diagnostics else None),
    ), "", diagnostics


class StreamResponseWriter:
    """Writes one upstream response to the downstream client.

    Owner: ``gateway.streaming``. The streaming PRIMITIVES (SSE framing,
    terminal-event detection, usage collection, diagnostics) already lived
    here; this class adds the part that was still in the HTTP layer --
    actually writing the response to the client, committing headers,
    relaying the body incrementally, and reporting what happened.

    It is a MIXIN: the host object supplies the HTTP response surface
    (``send_response``, ``send_header``, ``end_headers``, ``wfile``,
    ``connection``, ``close_connection``), plus ``config`` and the optional
    ``guard_bridge``. Keeping the surface explicit means this module never
    depends on the HTTP handler, and the handler never has to own the
    streaming rules.

    Behaviour is preserved byte-for-byte from the previous in-handler
    implementation; this is a move, not a rewrite.
    """

    def _send_stream_response(self, status: int, headers: Dict[str, str], body_iter,
                              endpoint: str = "", expect_sse_terminal: bool = False,
                              estimated_input_tokens: int = 0):
        stub_input_tokens = max(0, int(estimated_input_tokens or 0))
        metrics = {
            "headers_committed": False, "body_finished": False, "bytes_sent": 0,
            "first_event_latency_ms": 0.0, "last_event_at": 0.0,
            "terminal_event_present": None, "terminal_failure": False,
            "cancellation_cause": "", "stub_reason": "", "stub_text_length": 0,
            "suppressed_terminal": False, "pre_commit_no_progress": False,
            # Shared-guard telemetry (see runaway_guard.compat).
            "guard_disposition": "", "guard_detector": "", "guard_fingerprint": "",
            "guard_tripped": False, "guard_retry": False,
            "guard_wasted_tokens": 0, "guard_reason": "",
            "actual_input_tokens": -1, "actual_output_tokens": -1,
            "cached_input_tokens": -1, "raw_cached_input_tokens": -1,
            "cache_usage_anomaly": "",
            "usage_observation": "pending",
            "stream_has_assistant_output": False,
            "protocol_error_emitted": False,
            "stream_diagnostics": {},
        }
        metrics["usage_observation"] = "sse_events" if expect_sse_terminal else "pending"
        stream_error = None
        client_disconnected = False
        terminal_seen = False
        started = time.monotonic()
        usage_collector = JSONUsageCollector(self.config.max_usage_json_bytes)

        def apply_usage(usage: Dict[str, Any]):
            for name in (
                "actual_input_tokens", "actual_output_tokens", "cached_input_tokens",
                "raw_cached_input_tokens",
            ):
                if name in usage:
                    metrics[name] = usage[name]
            if usage.get("cache_usage_anomaly"):
                metrics["cache_usage_anomaly"] = usage["cache_usage_anomaly"]

        def note_stub(chunk: bytes, reason: str):
            metrics["stub_reason"] = reason
            metrics["stub_text_length"] = len(_extract_output_text(
                _parse_sse_event(chunk)["json"]).strip())

        classification_cache: Dict[bytes, str] = {}

        def classify(chunk: bytes) -> Optional[str]:
            """
            Ask the shared guard whether this terminal event represents real
            work. Returns a no-progress reason, or None to forward it.

            When the reusable package is unavailable this falls back to the
            legacy inline behaviour so the gateway still protects itself.
            """
            if not expect_sse_terminal:
                return None
            cached = classification_cache.get(chunk)
            if cached is not None:
                return None if cached == "__valid__" else cached
            # Preserve output evidence observed in preceding content_block_delta
            # or content_block_start frames before asking the terminal-only guard:
            # a long real response ends in a content-free ``message_stop`` whose
            # terminal frame alone cannot establish emptiness, so once earlier
            # frames already carried assistant output we forward without asking.
            #
            # A terminal event that carries its OWN output is NOT exempt. A
            # provider warmup stub is delivered as a single ``response.completed``
            # that embeds boilerplate ``output_text`` ("the model is starting up");
            # forwarding it on output-presence alone leaked the stub to the client
            # as a success, so such a terminal must still be classified.
            if metrics["stream_has_assistant_output"]:
                classification_cache[chunk] = "__valid__"
                return None
            bridge = getattr(self, "guard_bridge", None)
            if bridge is not None:
                verdict = bridge.classify(
                    chunk, input_tokens=stub_input_tokens,
                    http_status=status or None, endpoint=endpoint)
                metrics["guard_disposition"] = verdict.disposition
                metrics["guard_detector"] = verdict.detector
                metrics["guard_fingerprint"] = verdict.fingerprint
                metrics["guard_tripped"] = verdict.tripped
                metrics["guard_retry"] = verdict.retry
                metrics["guard_wasted_tokens"] = verdict.wasted_tokens
                if verdict.tripped:
                    metrics["guard_reason"] = verdict.reason
                result = verdict.reason if verdict.is_no_progress else None
            else:
                result = _legacy_classify_terminal(
                    chunk, endpoint, self.config, stub_input_tokens
                )
            classification_cache[chunk] = result or "__valid__"
            return result

        def write_chunk(chunk: bytes):
            if expect_sse_terminal and _sse_has_assistant_output(chunk):
                metrics["stream_has_assistant_output"] = True
            if expect_sse_terminal:
                apply_usage(_provider_usage(chunk, True))
            else:
                usage_collector.observe(chunk)
            self.wfile.write(("%X\r\n" % len(chunk)).encode("ascii"))
            self.wfile.write(chunk)
            # Count the payload the moment its write SUCCEEDS, before the
            # trailing CRLF / flush: with an unbuffered wfile each write is a
            # separate sendall, and a client that already sent a TCP RST
            # (mid-stream disconnect) makes the trailing-CRLF write raise.
            # The payload bytes were actually committed downstream by then,
            # so the counter must already include them — counting only after
            # the CRLF lost those bytes (downstream_bytes == 0 about half the
            # time in the check_upstream_bytes disconnect scenario).
            metrics["bytes_sent"] += len(chunk)
            self.wfile.write(b"\r\n")
            self.wfile.flush()
            if metrics["first_event_latency_ms"] == 0:
                metrics["first_event_latency_ms"] = (time.monotonic() - started) * 1000
            metrics["last_event_at"] = time.time()
            if expect_sse_terminal:
                completed, failed = _classify_terminal(self, chunk, endpoint)
                if completed:
                    metrics["terminal_event_present"] = True
                if failed:
                    metrics["terminal_failure"] = True

        def write_terminal(chunk: bytes):
            """Classify a terminal event *before* forwarding it.

            A stub must never reach the client: a forwarded
            ``response.completed`` is indistinguishable from real work, and the
            Codex goal loop treats it as a successful turn and continues. When
            headers are already committed the terminal event is suppressed so
            the client observes a truncated stream (a failure) rather than a
            success it would act on.
            """
            reason = classify(chunk)
            if not reason:
                write_chunk(chunk)
                return
            note_stub(chunk, reason)
            metrics["suppressed_terminal"] = True
            metrics["pre_commit_no_progress"] = True
            raise RuntimeError(
                f"upstream returned non-progressing completion ({reason})")

        try:
            first_chunk = None
            if not expect_sse_terminal:
                try:
                    first_chunk = next(body_iter, None)
                except Exception as exc:
                    stream_error = exc
            else:
                # Pre-commit gate. Providers commonly answer a warmup stub as a
                # single terminal event, so classify the first chunk BEFORE any
                # header is sent. This keeps headers_committed False, which is
                # what makes a same-logical-turn retry possible.
                try:
                    first_chunk = next(body_iter, None)
                except Exception as exc:
                    stream_error = exc
                if stream_error is None and first_chunk is not None:
                    pre_reason = classify(first_chunk)
                    legacy_may_speak = (
                        getattr(self, "guard_bridge", None) is None
                        and _classify_terminal(self, first_chunk, endpoint)[0] is not None
                    )
                    if (not pre_reason and legacy_may_speak
                            and _legacy_non_progressing(first_chunk, self.config)):
                        # Unrecognised no-progress shape: withhold the
                        # completion (the client must not act on it) but leave
                        # stub_reason empty so the fuse tier, not the stub tier,
                        # is what bounds it.
                        metrics["pre_commit_no_progress"] = True
                        metrics["stub_text_length"] = len(_extract_output_text(
                            _parse_sse_event(first_chunk)["json"]).strip())
                        stream_error = RuntimeError(
                            "upstream returned a non-progressing completion")
                        first_chunk = None
                    elif pre_reason:
                        note_stub(first_chunk, pre_reason)
                        metrics["pre_commit_no_progress"] = True
                        stream_error = RuntimeError(
                            "upstream returned non-progressing completion "
                            f"({pre_reason})")
                        first_chunk = None
            if stream_error is None:
                try:
                    # Request parsing uses a bounded socket timeout. Restore the
                    # normal blocking mode before a potentially long response.
                    self.connection.settimeout(None)
                    self.send_response(status if status > 0 else 502)
                    for key, value in headers.items():
                        if key.lower() in (
                            "connection", "transfer-encoding", "content-length", "content-encoding"
                        ):
                            continue
                        self.send_header(key, value)
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    metrics["headers_committed"] = True
                    if first_chunk:
                        try:
                            if expect_sse_terminal and _classify_terminal(
                                    self, first_chunk, endpoint)[0]:
                                write_terminal(first_chunk)
                                terminal_seen = True
                            else:
                                write_chunk(first_chunk)
                        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                            client_disconnected = True
                            metrics["cancellation_cause"] = "client_disconnected"
                    if not client_disconnected:
                        try:
                            if not terminal_seen:
                                for chunk in body_iter:
                                    if not chunk:
                                        continue
                                    terminal = (
                                        _classify_terminal(self, chunk, endpoint)[0]
                                        if expect_sse_terminal else None
                                    )
                                    if terminal:
                                        write_terminal(chunk)
                                        terminal_seen = True
                                        break
                                    write_chunk(chunk)
                            if not expect_sse_terminal:
                                usage, observation = usage_collector.finish()
                                apply_usage(usage)
                                metrics["usage_observation"] = observation
                            # A stub detected mid-stream already raised in
                            # write_terminal; reaching here means the stream
                            # was clean.
                            if expect_sse_terminal:
                                if metrics["terminal_failure"]:
                                    raise RuntimeError("upstream SSE terminal failure event received")
                                if not metrics["terminal_event_present"]:
                                    raise RuntimeError("HTTP body ended without required SSE terminal event")
                            self.wfile.write(b"0\r\n\r\n")
                            self.wfile.flush()
                            metrics["body_finished"] = True
                        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                            client_disconnected = True
                            metrics["cancellation_cause"] = "client_disconnected"
                        except Exception as exc:
                            stream_error = exc
                            metrics["cancellation_cause"] = type(exc).__name__
                            if not expect_sse_terminal:
                                metrics["usage_observation"] = (
                                    "unobservable_size_limit" if usage_collector.overflowed
                                    else "incomplete"
                                )
                            content_type = next(
                                (value for key, value in headers.items()
                                 if key.lower() == "content-type"),
                                "",
                            )
                            if ("text/event-stream" in str(content_type).lower()
                                    and not metrics["terminal_event_present"]
                                    and not metrics["terminal_failure"]):
                                error_event = (
                                    b'event: error\ndata: '
                                    b'{"error":{"message":"upstream_stream_interrupted","type":"server_error","code":"upstream_stream_interrupted"}}\n\n'
                                )
                                try:
                                    self.wfile.write(("%X\r\n" % len(error_event)).encode("ascii"))
                                    self.wfile.write(error_event + b"\r\n0\r\n\r\n")
                                    self.wfile.flush()
                                    metrics["protocol_error_emitted"] = True
                                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                                    client_disconnected = True
                                    metrics["cancellation_cause"] = "client_disconnected"
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    client_disconnected = True
                    metrics["cancellation_cause"] = "client_disconnected"
                except Exception as exc:
                    stream_error = exc
                    metrics["cancellation_cause"] = type(exc).__name__
        finally:
            try:
                close = getattr(body_iter, "close", None)
                if close:
                    close()
            except Exception:
                pass
            self.close_connection = True
        if isinstance(stream_error, DownstreamClientDisconnected):
            client_disconnected = True
            metrics["cancellation_cause"] = "client_disconnected"
        diagnostics = getattr(self, "_current_stream_diagnostics", None)
        if diagnostics is not None:
            diagnostics.record_termination(
                terminal_event_present=bool(metrics["terminal_event_present"])
            )
            metrics["stream_diagnostics"] = diagnostics.as_dict()
        return metrics, stream_error, client_disconnected

# ---------------------------------------------------------------------------
# Terminal-event classification and route-adapter resolution
# ---------------------------------------------------------------------------
#
# The terminal DECISION for a raw SSE frame belongs to the streaming layer:
# it is the legacy FI terminal vocabulary or, when the adapter opt-in is on,
# the ROUTE's own adapter vocabulary. It lives here (not in the HTTP layer)
# so the streaming writer never has to reach back into the handler.

def _classify_terminal(handler, chunk: bytes, endpoint: str):
    """Terminal DECISION for one raw SSE frame (legacy or adapter-owned).

    Module-level with defensive getattr so test doubles (and any legacy
    consumer) that do not carry the GatewayHandler methods still resolve:
    with ``adapter_terminal_detection`` off or no adapter carrying
    ``terminal_result`` this IS the legacy ``_sse_terminal_result`` — the
    same code path, byte-for-byte. When the opt-in is on, the adapter's own
    vocabulary decides; the raw chunk stays with the caller either way, so
    write_terminal's stub-suppression keeps seeing the exact bytes.
    """
    if getattr(handler, "adapter_terminal_detection", False):
        # The ROUTE's adapter decides, not the process-wide binding: with a
        # per-environment map each environment's stream vocabulary is its own.
        adapter = _resolve_route_adapter(handler)
        method = getattr(adapter, "terminal_result", None) if adapter else None
        if method is not None:
            try:
                return method(chunk, endpoint)
            except Exception:
                pass
    return _sse_terminal_result(chunk, endpoint)


def _resolve_route_adapter(handler):
    """The provider adapter for one handler-like object's route.

    Module-level so ``_classify_terminal`` (which receives the handler as
    an argument) and ``GatewayHandler._route_adapter`` resolve the SAME
    chain: the request route's own adapter from the per-environment map
    (``GatewayHandler.environment_adapters``, built once at startup), then
    the global FI_GW_PROVIDER_ADAPTER binding, then None. Defensive
    getattr throughout (test doubles may carry none of these attributes);
    never raises.
    """
    route = getattr(handler, "route", None)
    environment = getattr(route, "environment", None)
    adapters = getattr(handler, "environment_adapters", None) or {}
    if environment:
        try:
            adapter = adapters.get(environment)
        except Exception:
            adapter = None
        if adapter is not None:
            return adapter
    return getattr(handler, "provider_adapter", None)
