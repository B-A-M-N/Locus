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
import re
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
    # Normalize all SSE line endings (CRLF, CR, LF) before splitting:
    # a standalone CR is a line break per spec, not content.
    normalized = event.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    for raw_line in normalized.split(b"\n"):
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
    if isinstance(payload, dict):
        kind = str(payload.get("type") or "")
        delta = payload.get("delta")
        delta_kind = str(delta.get("type") or "") if isinstance(delta, dict) else ""
        if (kind.startswith("response.reasoning")
                or kind in {"reasoning", "reasoning_delta", "thinking", "thinking_delta"}
                or delta_kind in {"thinking_delta", "reasoning_delta", "signature_delta"}):
            return ""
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

    return _payload_has_tool(payload)


def _sse_is_responses_start(event: bytes) -> bool:
    """Recognize a real, nonterminal OpenAI Responses start frame.

    Long-context providers can take a while before their first answer delta.
    A valid ``response.created`` event lets the client begin waiting for that
    answer without treating the start event as completed work.
    """
    try:
        payload = _parse_sse_event(event)["json"]
        response = payload.get("response")
        return (
            isinstance(payload, dict)
            and payload.get("type") == "response.created"
            and isinstance(response, dict)
            and bool(response.get("id"))
            and response.get("status") == "in_progress"
        )
    except Exception:
        return False


def _payload_has_tool(payload: Any) -> bool:
    """Whether a decoded SSE payload carries tool-call content.

    Shared by :func:`_sse_has_assistant_output` and the incremental
    stream evidence: one tool rule, not two that can drift.
    """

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

    try:
        return bool(has_tool(payload))
    except Exception:
        return False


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
    """Stub-phrase match over accumulated precommit text (P1-01/P2).

    Kept for backward compatibility: reports ``"model_warming"`` only
    for CONFIRMED evidence now (bare/short/unquoted/low-diversity
    matches). Quoted, code-fenced, tool-bearing, or substantively
    diverse matches are SUSPECTED and no longer suppress here; the
    terminal classifier records that suspicion explicitly instead.
    Never raises.
    """
    try:
        if stub_evidence_for(context_text) is StubEvidence.CONFIRMED:
            return "model_warming"
        return ""
    except Exception:
        return ""


class StubEvidence(str):
    """Evidence level for a warmup-phrase match (P2).

    A substring match is evidence of a *possible* stub, not proof the
    whole response is a placeholder:

    - ``NONE``: no registered warmup phrase observed.
    - ``SUSPECTED``: a phrase embedded in otherwise meaningful content
      (quotation, code example, diverse prose, or alongside tool
      calls). Released as legitimate; the suspicion is preserved as
      telemetry, never silently upgraded to CONFIRMED.
    - ``CONFIRMED``: an explicit provider startup signal, or a
      complete terminal response matching a recognized no-progress
      template (bare, short, unquoted, low-diversity filler). Withheld
      as a stub.
    """

    NONE = "none"
    SUSPECTED = "suspected"
    CONFIRMED = "confirmed"


#: Words making up the registered warmup phrases: excluded from the
#: substantive-diversity sketch so a repeated placeholder cannot
#: exonerate itself by its own vocabulary.
_STUB_PHRASE_WORDS = frozenset(
    word for _phrase in (
        "the model is starting up", "model is starting up",
        "model is warming up", "warming up the model",
        "model is loading, please wait",
        "loading the model, please wait")
    for word in _phrase.split())

#: A match whose surrounding text (phrase occurrences removed) fits in
#: this many characters is a no-progress template, not a discussion
#: about one: a bare placeholder with at most brief framing.
_TEMPLATE_SLACK_CHARS = 120

#: Distinct non-phrase words that mark substantive assistant content.
#: A padded placeholder repeats a handful of filler tokens; genuine
#: prose clears this quickly. Tune only with the padding-matrix tests.
_DIVERSE_WORD_COUNT = 64

#: Cap on distinct sketch words retained for the diversity check.
_DIAGNOSTIC_SKETCH_WORDS = 512

#: Characters of left context retained for quotation-occurrence
#: evaluation (diagnostic retention: bounded, and independent of
#: phrase detection itself).
_Q_TAIL_CHARS = 64

#: A quotation span open longer than this many characters is
#: force-closed (fail-closed: stale inside-state can never leak a
#: later bare stub into SUSPECTED).
_QUOTE_SPAN_CAP_CHARS = 2000

#: Characters of recent normalized text retained as a bounded
#: diagnostic sample (never used for detection state).
_DIAGNOSTIC_SAMPLE_CHARS = 2048


def _match_is_quoted(lowered: str, start: int, end: int) -> bool:
    """Whether a phrase occurrence sits inside quotes or a code fence.

    Checks fenced spans (triple backticks, multiline) and inline
    ``"..."`` / ``'...'`` / ``...`` spans on one line. Single quotes
    only open after whitespace or an opening punctuation mark, so
    contractions (``isn't``) cannot fabricate a span around a stub.
    Heuristic and documented: an adversary quoting its own filler
    evades this check, which is why padding without quotation still
    CONFIRMs via the diversity rule below.
    """
    try:
        text = lowered or ""
        if start < 0 or end > len(text) or start >= end:
            return False
        spans: List[Tuple[int, int]] = []
        # Fenced code blocks first (may span lines).
        idx = 0
        while True:
            opener = text.find("```", idx)
            if opener < 0:
                break
            closer = text.find("```", opener + 3)
            if closer < 0:
                spans.append((opener, len(text)))
                break
            spans.append((opener, closer + 3))
            idx = closer + 3
        # Inline spans: same line, bounded length.
        for quoter in ("\"", "'", "`"):
            idx = 0
            while True:
                opener = text.find(quoter, idx)
                if opener < 0:
                    break
                if quoter == "'":
                    prev = text[opener - 1] if opener > 0 else " "
                    if prev.isalnum():
                        idx = opener + 1
                        continue
                line_end = text.find("\n", opener + 1)
                if line_end < 0:
                    line_end = len(text)
                closer = text.find(quoter, opener + 1,
                                   min(line_end, opener + 2001))
                if closer < 0:
                    idx = opener + 1
                    continue
                spans.append((opener, closer + 1))
                idx = closer + 1
        for span_start, span_end in spans:
            if span_start <= start and end <= span_end:
                return True
        return False
    except Exception:
        return False


def stub_evidence_for(text: Any, *, tool_calls: int = 0,
                      provider_startup_signal: bool = False,
                      phrases: Optional[Tuple[str, ...]] = None
                      ) -> str:
    """Classify one complete text for warmup-stub evidence (P2).

    Pure function over caller-held text: used for terminal-own text,
    small accumulated windows, and tests. The streaming gate prefers
    :meth:`IncrementalStreamEvidence.stub_evidence`, which maintains
    the same judgment incrementally without retaining the body.
    Never raises.
    """
    try:
        lowered = str(text or "").lower()
    except Exception:
        return StubEvidence.NONE
    candidates = phrases or _STUB_PHRASES
    first = -1
    for phrase in candidates:
        try:
            at = lowered.find(phrase)
        except Exception:
            continue
        if at >= 0 and (first < 0 or at < first):
            first = at
    if first < 0:
        return StubEvidence.NONE
    if provider_startup_signal:
        return StubEvidence.CONFIRMED
    if int(tool_calls or 0) > 0:
        # Tool calls never appear in warmup placeholders: the attempt
        # did real work, so the phrase is incidental.
        return StubEvidence.SUSPECTED
    try:
        end = first + len(candidates[0])
        for phrase in candidates:
            at = lowered.find(phrase)
            if at == first:
                end = first + len(phrase)
                break
        if _match_is_quoted(lowered, first, end):
            return StubEvidence.SUSPECTED
    except Exception:
        pass
    try:
        remaining = lowered
        for phrase in candidates:
            remaining = remaining.replace(phrase, " ")
        if len(remaining.strip()) <= _TEMPLATE_SLACK_CHARS:
            return StubEvidence.CONFIRMED
        words = re.findall(r"[a-z0-9]+", remaining)
        distinct = {word for word in words
                    if len(word) <= 32 and word not in _STUB_PHRASE_WORDS}
        if len(distinct) >= _DIVERSE_WORD_COUNT:
            return StubEvidence.SUSPECTED
        # Low-diversity filler around a phrase is padding, not prose:
        # a one-liner placeholder and a 65 KiB repeated-filler
        # placeholder CONFIRM alike.
        return StubEvidence.CONFIRMED
    except Exception:
        return StubEvidence.CONFIRMED


class IncrementalPhraseMatcher:
    """Rolling-suffix streaming matcher over normalized stub phrases.

    Detects any registered phrase spanning event/chunk boundaries
    while retaining only a fixed-size suffix (longest phrase minus one
    character): detection state is O(longest phrase), never O(stream).
    ``feed`` returns the matched phrase (sticky: first match wins) or
    ``""``. Never raises.
    """

    def __init__(self, phrases: Optional[Tuple[str, ...]] = None) -> None:
        self._phrases = tuple(phrases or _STUB_PHRASES)
        self._keep = max((len(phrase)
                          for phrase in self._phrases), default=1) - 1
        self._tail = ""
        self._matched = ""

    def feed(self, text: Any) -> str:
        """Consume normalized text; return the matched phrase or ``""``."""
        try:
            if self._matched:
                return self._matched
            try:
                lowered = str(text or "").lower()
            except Exception:
                return ""
            if not lowered:
                return ""
            window = (self._tail + lowered)[-self._keep - len(lowered):]
            for phrase in self._phrases:
                if phrase in window:
                    self._matched = phrase
                    break
            self._tail = (self._tail + lowered)[-self._keep:] if self._keep else ""
            return self._matched
        except Exception:
            return self._matched

    @property
    def matched(self) -> str:
        """The first matched phrase, or ``""`` when nothing matched."""
        return self._matched

    @property
    def matched_any(self) -> bool:
        """Whether any registered phrase has been observed."""
        return bool(self._matched)

    #: Minimum run length for a partial-phrase hold. One-to-three
    #: character coincidences (``"hello"`` ending in ``"lo"``,
    #: ``"loading…"``'s prefix; any text ending in ``l``/``m``/``w``/``t``)
    #: are ubiquitous in ordinary prose and must never wedge the
    #: best-effort gate shut; a 4+ character phrase-prefix run aligned
    #: to a word boundary is a deliberate hold signal.
    MIN_PARTIAL_CHARS = 4

    def has_partial_suffix(self) -> bool:
        """Whether the tail ends with a proper phrase prefix.

        A partial warmup phrase in flight is not evidence of success:
        the gate holds instead of releasing. Returns False once a
        full phrase matched (the match itself governs then). Only
        runs of at least :attr:`MIN_PARTIAL_CHARS` that start at a
        word boundary (stream start or a non-alphanumeric predecessor)
        count: shorter or mid-word coincidences are ordinary prose,
        not a phrase in flight. Never raises.
        """
        try:
            if self._matched or not self._tail:
                return False
            tail = self._tail
            for phrase in self._phrases:
                limit = min(len(tail), len(phrase) - 1)
                for size in range(self.MIN_PARTIAL_CHARS,
                                  limit + 1):
                    if not phrase.startswith(tail[-size:]):
                        continue
                    start = len(tail) - size
                    if start == 0 or not tail[start - 1].isalnum():
                        return True
            return False
        except Exception:
            return False

    def reset(self) -> None:
        """Clear attempt-local detection state (new physical attempt)."""
        self._tail = ""
        self._matched = ""

    @property
    def state_bytes(self) -> int:
        """Bounded detection-state size (O(longest phrase))."""
        try:
            return len(self._tail.encode("utf-8"))
        except Exception:
            return 0


class IncrementalStreamEvidence:
    """Request-attempt-scoped incremental semantic accumulator (P1/P2).

    Consumes normalized assistant text event by event (or held precommit
    bytes incrementally) and maintains, with bounded memory:

    - phrase detection (:class:`IncrementalPhraseMatcher`: O(phrase));
    - a bounded word-diversity sketch and quote-window sample
      (diagnostic retention: bounded, independent of detection);
    - separate counters for tool calls, terminal markers, provider
      failures, heartbeats, framed events, and total text observed.

    Framed bytes are processed exactly once: ``feed_held`` tracks a
    consumed offset, so re-scanning the whole accumulated body on every
    chunk is never needed. Limits are independent:

    - maximum raw precommit bytes: the gate window (owner: http gate);
    - maximum SSE frame size: ``max_pending_bytes`` (oversize becomes
      a typed frame error, never a release);
    - maximum diagnostic text retained: sketch + quote/sample windows;
    - maximum semantic events examined: ``max_events`` (tripping holds
      the stream for the terminal verdict, never releases);
    - total text length observed: ``text_chars_total`` (counter only).
    """

    def __init__(self, phrases: Optional[Tuple[str, ...]] = None, *,
                 max_pending_bytes: int = 1024 * 1024,
                 max_events: int = 200_000) -> None:
        self._phrases = tuple(phrases or _STUB_PHRASES)
        self._matcher = IncrementalPhraseMatcher(self._phrases)
        self._max_pending = max(1, int(max_pending_bytes or 0))
        self._max_events = max(1, int(max_events or 0))
        self._framed_offset = 0
        self.events_seen = 0
        #: Framing-progress clocks (content-free): distinguish transport
        #: progress (bytes/chunks arriving) from parser progress
        #: (complete frames) and semantic progress (usable output).
        self.complete_frame_count = 0
        self.incomplete_frame_bytes = 0
        self.delimiter_observed = False
        self.last_event_type = ""
        self._last_frame_at: Optional[float] = None
        self._last_chunk_at: Optional[float] = None
        self._held_bytes_total = 0
        self._bytes_at_last_frame = 0
        self.event_type_counts: Dict[str, int] = {}
        self.text_chars_total = 0
        self.tool_calls = 0
        self.reasoning_deltas = 0
        self.terminal_seen = False
        self.terminal_kind = ""
        self.terminal_incomplete = False
        # A structurally valid Responses start is a safe point to let a
        # long-running generation begin streaming; it is not completion.
        self.responses_started = False
        self.error_seen = False
        self.error_message = ""
        self.heartbeats = 0
        self.saturated = False
        self.frame_error = False
        self.frame_error_reason = ""
        self._provider_startup_signal = False
        self._sketch: Dict[str, None] = {}
        self._sketch_capped = False
        self._recent = ""
        # Running quotation-parity lexer state (P2): per-quoter
        # inside/outside flags with a bounded open-span cap. O(1)
        # memory, exact across feed boundaries (no window-edge
        # misalignment: parity is positional state, not a re-paired
        # slice). A `'` counts only with a non-alphanumeric neighbor
        # so contractions (isn't) never toggle parity; `"` and backtick
        # toggle unconditionally. Spans open longer than the cap are
        # force-closed (fail-closed: stale inside-state can never leak
        # a later bare stub into SUSPECTED).
        self._q_inside: Dict[str, bool] = {
            '"': False, "'": False, "`": False}
        self._q_open_len: Dict[str, int] = {
            '"': 0, "'": 0, "`": 0}
        self._q_prev_char = ""
        self._q_pend = ""
        self._q_pend_prev = ""
        self._q_pend_prov = False
        # Retained left context for occurrence evaluation (bounded).
        self._q_tail = ""
        self._match_quoted = False
        self._match_unquoted = False

    # -- normalized event intake --------------------------------------

    def feed_event(self, event: Any) -> None:
        """Consume one normalized provider stream event.

        Accepts :class:`gateway.providers.base.StreamEvent` (or any
        duck-typed object with ``kind``/``text``/``tool_*``/
        ``terminal_*``/``error`` attributes): reuses the adapter's
        event interpretation instead of reparsing provider JSON here.
        UTF-8/JSON-escape reassembly already happened upstream: this
        layer only ever sees decoded text deltas, in semantic order
        across Responses deltas, Chat Completions deltas, Anthropic
        text deltas, and FI-specific events. Never raises.
        """
        try:
            if event is None:
                return
            kind = str(getattr(event, "kind", "") or "").lower()
            if kind == "text_delta":
                try:
                    text = str(getattr(event, "text", "") or "")
                except Exception:
                    text = ""
                if text:
                    self._observe_text(text)
            elif kind == "tool_call_delta":
                self.tool_calls += 1
            elif kind == "reasoning_delta":
                self.reasoning_deltas += 1
            elif kind == "terminal":
                self.terminal_seen = True
                try:
                    self.terminal_kind = str(
                        getattr(event, "terminal_kind", "") or "")
                    self.terminal_incomplete = bool(
                        getattr(event, "incomplete", False))
                except Exception:
                    pass
            elif kind == "error":
                self.error_seen = True
                try:
                    message = str(
                        getattr(getattr(event, "error", None),
                                "message", "") or "")[:200]
                except Exception:
                    message = "stream_error"
                if not self.error_message:
                    self.error_message = message or "stream_error"
            # "usage" and unknown kinds are metadata: counted nowhere,
            # retained nowhere; they never release the gate.
        except Exception:
            pass

    def mark_provider_startup(self, reason: str = "") -> None:
        """Record an explicit provider startup signal (CONFIRMs)."""
        try:
            self._provider_startup_signal = True
        except Exception:
            pass

    # -- incremental raw-byte intake -----------------------------------

    def feed_held(self, held: Any, *, endpoint: str = "",
                  adapter: Any = None) -> None:
        """Fold newly arrived held bytes into the evidence, once each.

        ``held`` is the gate's full withheld window; only bytes past
        the consumed offset are framed, so the accumulated body is
        never re-read or reclassified per chunk. Framing reuses the
        shared SSE boundary rules; terminal detection reuses the
        adapter's own ``terminal_result`` when one is supplied, else
        the shared legacy rule -- never a new parallel vocabulary.
        Never raises.
        """
        try:
            data = bytes(held or b"")
        except Exception:
            return
        try:
            if len(data) < self._framed_offset:
                # Window replaced under us (new attempt reusing a stale
                # object): restart rather than double-count.
                self.reset()
            offset = self._framed_offset
            if offset >= len(data):
                return
            pending = len(data) - offset
            if pending > self._max_pending + 2 * 1024 * 1024:
                # Defensive: the gate window bounds this in practice;
                # never retain an unbounded tail here.
                self.frame_error = True
                self.frame_error_reason = "precommit_evidence_overflow"
                self._framed_offset = len(data)
                return
            cursor = offset
            length = len(data)
            while cursor < length:
                found = _find_sse_boundary(data, cursor)
                if found is None:
                    break
                boundary, sep = found
                frame_end = boundary + sep
                if frame_end - cursor > self._max_pending:
                    self.frame_error = True
                    self.frame_error_reason = "sse_frame_too_large"
                    cursor = frame_end
                    continue
                try:
                    self._observe_frame(
                        data[cursor:frame_end],
                        endpoint=endpoint, adapter=adapter)
                except Exception:
                    pass
                cursor = frame_end
            self._framed_offset = cursor
            tail = length - cursor
            self.incomplete_frame_bytes = tail
            if cursor > offset:
                self.delimiter_observed = True
                self._bytes_at_last_frame = cursor
            if length > self._held_bytes_total:
                self._held_bytes_total = length
                try:
                    self._last_chunk_at = time.monotonic()
                except Exception:
                    pass
            if tail > self._max_pending:
                self.frame_error = True
                self.frame_error_reason = "sse_frame_too_large"
                self._framed_offset = length
        except Exception:
            pass

    def framing_snapshot(self) -> Dict[str, Any]:
        """Content-free framing/progress clocks for stall diagnosis.

        Distinguishes transport progress (bytes arriving), parser
        progress (complete frames), and semantic progress (usable
        output elsewhere in this object). Ages are milliseconds since
        the last observed event, or None when never observed. Never
        includes payload, prompt, or credential content -- only
        counts, timing, and approved event-type labels.
        """
        try:
            now = time.monotonic()
        except Exception:
            now = 0.0
        try:
            last_frame_age = (
                (now - self._last_frame_at) * 1000.0
                if self._last_frame_at is not None else None)
            last_chunk_age = (
                (now - self._last_chunk_at) * 1000.0
                if self._last_chunk_at is not None else None)
            return {
                "complete_frame_count": int(self.complete_frame_count),
                "incomplete_frame_bytes": int(self.incomplete_frame_bytes),
                "delimiter_observed": bool(self.delimiter_observed),
                "last_event_type": str(self.last_event_type or ""),
                "last_complete_frame_age_ms": last_frame_age,
                "bytes_since_last_frame": int(
                    max(0, self._held_bytes_total - self._bytes_at_last_frame)),
                "last_chunk_age_ms": last_chunk_age,
                "terminal_seen": bool(self.terminal_seen),
            }
        except Exception:
            return {}

    def _observe_frame(self, frame: bytes, *, endpoint: str = "",
                       adapter: Any = None) -> None:
        """Classify one complete SSE frame into the evidence counters."""
        self.events_seen += 1
        self.complete_frame_count += 1
        try:
            self._last_frame_at = time.monotonic()
        except Exception:
            pass
        if self.events_seen > self._max_events:
            # Event-ceiling backstop: keep draining (offset still
            # advances, memory stays bounded) but stop decoding, and
            # force hold-till-terminal below. Never a release.
            self.saturated = True
            return
        try:
            stripped = frame.strip()
        except Exception:
            return
        if not stripped or stripped.startswith(b":"):
            self.heartbeats += 1
            return
        try:
            parsed = _parse_sse_event(frame)
        except Exception:
            return
        payload = parsed.get("json")
        if _sse_is_responses_start(frame):
            self.responses_started = True
        # Protocol vocabulary only: arbitrary provider strings must never
        # become log fields, even when a malformed type contains content.
        known_types = {
            "response.created", "response.in_progress", "response.completed",
            "response.failed", "response.incomplete", "response.output_item.added",
            "response.output_item.done", "response.content_part.added",
            "response.content_part.done", "response.output_text.delta",
            "response.output_text.done", "response.function_call_arguments.delta",
            "response.function_call_arguments.done", "response.reasoning.delta",
            "response.reasoning_summary_text.delta", "message_start",
            "message_delta", "message_stop", "content_block_start",
            "content_block_delta", "content_block_stop", "ping", "error",
        }
        raw_type = (payload.get("type") if isinstance(payload, dict) else None) or parsed.get("event")
        event_type = raw_type if isinstance(raw_type, str) and raw_type in known_types else "unknown"
        if isinstance(payload, dict) and isinstance(payload.get("choices"), list):
            event_type = "chat.choices"
        elif parsed.get("data") == "[DONE]":
            event_type = "done"
        self.event_type_counts[event_type] = self.event_type_counts.get(event_type, 0) + 1
        self.last_event_type = event_type
        try:
            if adapter is not None:
                completed, failed = adapter.terminal_result(
                    bytes(frame), endpoint or "")
            else:
                completed, failed = _sse_terminal_result(
                    bytes(frame), endpoint or "")
        except Exception:
            completed, failed = None, None
        if failed:
            self.error_seen = True
            if not self.error_message:
                self.error_message = "in_stream_failure"
        if completed:
            self.terminal_seen = True
            self.terminal_kind = str(completed or "")
        text = ""
        try:
            if isinstance(payload, dict):
                text = _extract_output_text(payload) or ""
            elif isinstance(payload, str):
                text = payload if payload != "[DONE]" else ""
        except Exception:
            text = ""
        if text:
            self._observe_text(text)
        try:
            if isinstance(payload, dict) and _payload_has_tool(payload):
                self.tool_calls += 1
        except Exception:
            pass

    @staticmethod
    def _quoter_event(quoter: str, prev_ch: str, next_ch: str) -> bool:
        """Whether a quoter char toggles quotation parity.

        `"` and backtick toggle unconditionally. `'` toggles only
        with a non-alphanumeric neighbor, so contractions (isn't)
        and possessives never flip parity. Empty neighbors mean a
        text boundary, which always counts. Never raises.
        """
        try:
            if quoter != "'":
                return True
            prev_ok = (not prev_ch) or (not prev_ch.isalnum())
            next_ok = (not next_ch) or (not next_ch.isalnum())
            return bool(prev_ok or next_ok)
        except Exception:
            return False

    def _revise_quote_pending(self, next_ch: str) -> None:
        """Revise the previous feed's trailing `'` with its real next.

        The last char of each feed is counted provisionally (its next
        neighbor is unknown until the following feed arrives). Before
        judging new occurrences, reconcile that provisional bit with
        the now-known neighbor so the running parity stays exact.
        Never raises.
        """
        try:
            if not self._q_pend:
                return
            if not next_ch:
                return
            final = self._quoter_event("'", self._q_pend_prev, next_ch)
            if bool(final) != bool(self._q_pend_prov):
                self._q_inside["'"] = not self._q_inside["'"]
                self._q_open_len["'"] = 0
            self._q_pend = ""
            self._q_pend_prev = ""
            self._q_pend_prov = False
        except Exception:
            pass

    def _scan_quote_events(self, text: str, prev_char: str,
                           provisional_last: bool = False,
                           last_next: Optional[str] = None,
                           ):
        """Yield ``(pos, quoter, is_provisional)`` toggle positions.

        ``prev_char`` is the character before ``text[0]`` ("" means a
        text boundary, "x" forces the fail-closed alphanumeric
        assumption for a retention edge). The last position's next
        neighbor is ``last_next`` when given (exact), "" when unknown
        (boundary assumption); with ``provisional_last`` a trailing
        `'` with an unknown next is still yielded marked provisional,
        otherwise it is skipped for the next feed's revision.
        Never raises.
        """
        try:
            if not text:
                return
            for quoter in ("\"", "'", "`"):
                pos = text.find(quoter)
                while pos >= 0:
                    if provisional_last and quoter == "'" \
                            and pos == len(text) - 1 and last_next is None:
                        yield (pos, quoter, True)
                        pos = text.find(quoter, pos + 1)
                        continue
                    if pos == len(text) - 1 and quoter == "'" \
                            and last_next is None:
                        # Next neighbor unknown: defer to the pending
                        # revision instead of guessing.
                        pos = text.find(quoter, pos + 1)
                        continue
                    prev = text[pos - 1] if pos > 0 else (prev_char or "")
                    if pos + 1 < len(text):
                        nxt = text[pos + 1]
                    elif last_next is not None:
                        nxt = last_next
                    else:
                        nxt = ""
                    if self._quoter_event(quoter, prev, nxt):
                        yield (pos, quoter, False)
                    pos = text.find(quoter, pos + 1)
        except Exception:
            return

    def _events_of(self, segment: str, first_prev: str = "",
                   last_next: Optional[str] = None) -> Dict[str, bool]:
        """XOR parity contributed by one fully-known text segment.

        Both edge neighbors are caller-supplied, so short retained
        windows replay exactly. Never raises.
        """
        parity = {'"': False, "'": False, "`": False}
        try:
            for _pos, quoter, _prov in self._scan_quote_events(
                    segment, first_prev, provisional_last=False,
                    last_next=last_next):
                parity[quoter] = not parity[quoter]
            return parity
        except Exception:
            return parity

    @staticmethod
    def _xor_parity(left: Dict[str, bool],
                    right: Dict[str, bool]) -> Dict[str, bool]:
        try:
            return {key: bool(left.get(key, False))
                    != bool(right.get(key, False))
                    for key in ("\"", "'", "`")}
        except Exception:
            return dict(left)

    def _apply_quote_toggles(self, text: str, prev_char: str,
                             provisional_last: bool = False) -> None:
        """Fold one text span's quoter toggles into the running parity.

        State stays O(1): three flags plus bounded open-span lengths.
        A span open longer than the cap force-closes (fail-closed: a
        stale inside-state can never leak a later bare stub into
        SUSPECTED). Never raises.
        """
        try:
            for _pos, quoter, provisional in self._scan_quote_events(
                    text, prev_char,
                    provisional_last=provisional_last):
                if provisional:
                    self._q_pend = "'"
                    self._q_pend_prev = (
                        text[-2] if len(text) > 1 else (prev_char or ""))
                    self._q_pend_prov = True
                was_inside = self._q_inside[quoter]
                self._q_inside[quoter] = not was_inside
                if was_inside:
                    self._q_open_len[quoter] = 0
                else:
                    self._q_open_len[quoter] = 1
            for quoter in ("\"", "'", "`"):
                if self._q_inside[quoter]:
                    self._q_open_len[quoter] += len(text or "")
                    if self._q_open_len[quoter] > _QUOTE_SPAN_CAP_CHARS:
                        self._q_inside[quoter] = False
                        self._q_open_len[quoter] = 0
        except Exception:
            pass

    def _update_quote_lexer(self, lowered: str) -> None:
        """Advance the running quotation parity with one feed of text."""
        try:
            if not lowered:
                return
            prev = self._q_prev_char
            self._apply_quote_toggles(lowered, prev,
                                      provisional_last=True)
            self._q_prev_char = lowered[-1]
        except Exception:
            pass

    def _evaluate_quote_occurrences(self, tail_before: str, lowered: str,
                                    prev_before: str,
                                    base_inside: Dict[str, bool]) -> None:
        """Judge each newly-completed phrase occurrence for quotation.

        Only occurrences ending in the new feed are judged
        (exactly-once: earlier feeds judged their own). The parity at
        an occurrence start is the exact running parity replayed over
        only the new bytes since the base snapshot: occurrences
        starting in the new feed replay the feed prefix (all neighbors
        known); occurrences starting in the retained tail replay just
        the tail suffix, whose first char uses the fail-closed
        alphanumeric-edge assumption (a missed opener there can only
        push toward CONFIRMED, never toward a false SUSPECTED).
        Window-edge misalignment is impossible: parity is positional
        state, never a re-paired slice. Any unquoted occurrence
        defeats the quoted exoneration (a padded stub quoting itself
        once is still a stub). Never raises.
        """
        try:
            tail = tail_before or ""
            text = lowered or ""
            window = tail + text
            tlen = len(tail)
            if not window or not text:
                return
            base = {
                "\"": bool(base_inside.get("\"", False)),
                "'": bool(base_inside.get("'", False)),
                "`": bool(base_inside.get("`", False)),
            }
            for phrase in self._phrases:
                start = 0
                while True:
                    at = window.find(phrase, start)
                    if at < 0:
                        break
                    start = at + 1
                    if at + len(phrase) <= tlen:
                        continue  # fully in old text: judged before
                    if at >= tlen:
                        # Starts in the new feed: replay the feed
                        # prefix (previous feed's last char is exact
                        # left context; every next neighbor is known
                        # because the occurrence needs bytes after it).
                        j = at - tlen
                        nxt = text[j] if j < len(text) else ""
                        seg_parity = self._events_of(
                            text[:j], first_prev=(prev_before or ""),
                            last_next=nxt)
                        parity = self._xor_parity(base, seg_parity)
                    else:
                        # Starts in the retained tail: parity at the
                        # tail start is the base with the whole tail
                        # replayed out, then the tail PREFIX up to the
                        # occurrence is replayed back in. The retention
                        # edge assumption applies identically to both
                        # replays, so it cancels in XOR and the verdict
                        # stays exact.
                        prefix = tail[:at]
                        nxt = window[at] if at < len(window) else ""
                        step_parity = self._events_of(
                            prefix, first_prev="x", last_next=nxt)
                        tail_parity = self._events_of(
                            tail, first_prev="x",
                            last_next=(text[:1] if text else ""))
                        parity = self._xor_parity(
                            self._xor_parity(base, tail_parity),
                            step_parity)
                    if parity.get("\"", False) or parity.get("'", False) \
                            or parity.get("`", False):
                        self._match_quoted = True
                    else:
                        self._match_unquoted = True
        except Exception:
            pass

    def _observe_text(self, text: str) -> None:
        """Fold decoded assistant text into matcher/sketch/sample."""
        try:
            lowered = str(text or "").lower()
        except Exception:
            return
        if not lowered:
            return
        self.text_chars_total += len(lowered)
        # Bounded recent-text sample (diagnostic only).
        self._recent = (self._recent + lowered)[-_DIAGNOSTIC_SAMPLE_CHARS:]
        # Quotation accounting via the running parity lexer: the base
        # parity is exact through the previous feed (pending char
        # revised below), so every occurrence completing in this feed
        # is judged at its exact stream position -- no window-edge
        # misalignment possible.
        tail_before = self._q_tail
        prev_before = self._q_prev_char
        self._revise_quote_pending(lowered[:1])
        base_inside = dict(self._q_inside)
        self._evaluate_quote_occurrences(
            tail_before, lowered, prev_before, base_inside)
        self._matcher.feed(lowered)
        self._update_quote_lexer(lowered)
        self._q_tail = (self._q_tail + lowered)[-_Q_TAIL_CHARS:]
        # Bounded diversity sketch (phrase vocabulary excluded so a
        # repeated placeholder cannot exonerate itself).
        if not self._sketch_capped:
            try:
                for word in re.findall(r"[a-z0-9]+", lowered):
                    if len(word) > 32 or word in _STUB_PHRASE_WORDS:
                        continue
                    if word not in self._sketch:
                        self._sketch[word] = None
                        if len(self._sketch) >= _DIAGNOSTIC_SKETCH_WORDS:
                            self._sketch_capped = True
                            break
            except Exception:
                pass

    # -- verdicts --------------------------------------------------------

    def exonerated(self) -> bool:
        """Whether positive work evidence clears a phrase match.

        Tool calls, a quoted/code-fenced match, or substantively
        diverse prose exonerate; anything else (bare, short, padded
        filler) stays unexonerated. Never raises.
        """
        try:
            if self.tool_calls > 0:
                return True
            if self._match_quoted and not self._match_unquoted:
                return True
            return len(self._sketch) >= _DIVERSE_WORD_COUNT
        except Exception:
            return False

    def stub_evidence(self) -> str:
        """Current evidence level over everything observed so far."""
        try:
            if not self._matcher.matched_any:
                return StubEvidence.NONE
            if self._provider_startup_signal:
                return StubEvidence.CONFIRMED
            if self.exonerated():
                return StubEvidence.SUSPECTED
            return StubEvidence.CONFIRMED
        except Exception:
            return StubEvidence.CONFIRMED

    def classify(self) -> str:
        """Mid-stream release verdict for the precommit gate.

        LEGITIMATE only on positive exonerating evidence (tool calls,
        quoted/code matches, substantive diversity). Anything else --
        heartbeats/metadata, lone short deltas, partial phrases,
        saturation -- holds (INCOMPLETE). Frame errors and observed
        provider failures fail closed (CLASSIFICATION_ERROR), never
        release. Never raises.
        """
        try:
            if self.frame_error or self.error_seen:
                return GuardOutcome.CLASSIFICATION_ERROR
            if self.exonerated():
                return GuardOutcome.LEGITIMATE
            return GuardOutcome.INCOMPLETE
        except Exception:
            return GuardOutcome.INCOMPLETE

    def finish(self) -> str:
        """Terminal-time verdict over the complete observation."""
        try:
            if self.frame_error or self.error_seen:
                return GuardOutcome.CLASSIFICATION_ERROR
            if self.saturated and not self.exonerated():
                # Event ceiling without a safe completion verdict:
                # typed incomplete, never a fabricated success.
                return GuardOutcome.INCOMPLETE
            level = self.stub_evidence()
            if level is StubEvidence.CONFIRMED:
                return GuardOutcome.STUB
            return GuardOutcome.LEGITIMATE
        except Exception:
            return GuardOutcome.CLASSIFICATION_ERROR

    def reset(self) -> None:
        """Clear attempt-local evidence (new physical attempt).

        Only text buffers, matcher, and counters reset: logical-request
        fuse history lives in the coordinator, never here, and is
        untouched by attempt rotation.
        """
        try:
            self._matcher.reset()
            self._framed_offset = 0
            self.events_seen = 0
            self.complete_frame_count = 0
            self.incomplete_frame_bytes = 0
            self.delimiter_observed = False
            self.last_event_type = ""
            self._last_frame_at = None
            self._last_chunk_at = None
            self._held_bytes_total = 0
            self._bytes_at_last_frame = 0
            self.text_chars_total = 0
            self.tool_calls = 0
            self.reasoning_deltas = 0
            self.terminal_seen = False
            self.terminal_kind = ""
            self.terminal_incomplete = False
            self.responses_started = False
            self.error_seen = False
            self.error_message = ""
            self.heartbeats = 0
            self.saturated = False
            self.frame_error = False
            self.frame_error_reason = ""
            self._provider_startup_signal = False
            self._sketch = {}
            self._sketch_capped = False
            self._recent = ""
            self._q_inside = {'"': False, "'": False, "`": False}
            self._q_open_len = {'"': 0, "'": 0, "`": 0}
            self._q_prev_char = ""
            self._q_pend = ""
            self._q_pend_prev = ""
            self._q_pend_prov = False
            self._q_tail = ""
            self._match_quoted = False
            self._match_unquoted = False
        except Exception:
            pass

    # -- bounded-state introspection (tests/telemetry) ---------------------

    @property
    def matched(self) -> bool:
        """Whether any registered phrase has been observed."""
        try:
            return self._matcher.matched_any
        except Exception:
            return False

    @property
    def matched_phrase(self) -> str:
        """The first matched phrase, or ``""``."""
        try:
            return self._matcher.matched
        except Exception:
            return ""

    def partial_phrase_pending(self) -> bool:
        """Whether a warmup phrase may be mid-delivery (hold, not release)."""
        try:
            return self._matcher.has_partial_suffix()
        except Exception:
            return False

    def diagnostic_sample(self) -> str:
        """Bounded recent-text sample (diagnostic only, never detection)."""
        try:
            return self._recent[-1024:]
        except Exception:
            return ""

    def diagnostic_bytes(self) -> int:
        """Bounded diagnostic-retention size (sample+sketch+quote)."""
        try:
            total = len(self._recent.encode("utf-8", errors="ignore"))
            total += len(self._q_tail.encode("utf-8", errors="ignore"))
            total += len(self._q_pend.encode("utf-8", errors="ignore"))
            for word in self._sketch:
                total += len(word) + 1
            return total
        except Exception:
            return 0

    def detection_state_bytes(self) -> int:
        """Bounded detection-state size (matcher suffix only)."""
        try:
            return self._matcher.state_bytes()
        except Exception:
            return 0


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


def _find_sse_boundary(buf: bytes, start: int = 0, eof: bool = False) -> tuple[int, int] | None:
    """Locate the first blank-line SSE event boundary in ``buf``.

    Recognizes CR, LF, and CRLF line endings independently per line
    (SSE allows any of the three, mixed freely), so ``\\r\\r``,
    ``\\n\\r\\n``, and ``\\r\\n\\n`` delimit events exactly like
    ``\\n\\n`` and ``\\r\\n\\r\\n``. Returns ``(event_end, sep_len)``
    where the event is ``buf[:event_end]`` and the separator is
    ``buf[event_end:event_end + sep_len]``. A trailing lone ``\\r``
    at the buffer end is NOT a boundary (it may be half of ``\\r\\n``
    split across chunks): returns None so the caller waits for more
    data. Pass ``eof=True`` when no more data can arrive; the trailing
    ``\\r`` then completes the blank line it terminates instead of
    stranding the event before it. Never raises.
    """
    try:
        length = len(buf)
        pos = max(0, start)
        while pos < length:
            cr = buf.find(b"\r", pos)
            lf = buf.find(b"\n", pos)
            if cr < 0 and lf < 0:
                return None
            if cr >= 0 and (lf < 0 or cr < lf):
                if cr + 1 >= length:
                    if eof and cr == pos:
                        # At EOF nothing more can arrive: this lone CR
                        # completes the blank line it terminates (the
                        # line starting at pos is empty).
                        return (cr, 1)
                    return None
                if buf[cr + 1] == 10:
                    term_len = 2
                else:
                    term_len = 1
                at = cr
            else:
                term_len = 1
                at = lf
            if at == pos:
                return (pos, term_len)
            pos = at + term_len
        return None
    except Exception:
        return None


def _iter_sse_events(chunks, max_event_size: int = 1024 * 1024):
    """Yield complete events immediately; discard incomplete terminal data.

    Boundary rules are CR/LF/CRLF aware (see _find_sse_boundary);
    unterminated trailing data at EOF is incomplete, never an event.
    """
    if max_event_size <= 0:
        raise ValueError("max_event_size must be positive")
    pending = bytearray()
    for chunk in chunks:
        pending.extend(chunk)
        while True:
            found = _find_sse_boundary(bytes(pending))
            if found is None:
                if len(pending) > max_event_size:
                    raise SSEFrameTooLarge(
                        f"upstream SSE event exceeded {max_event_size} bytes"
                    )
                break
            boundary, separator_size = found
            if boundary + separator_size > max_event_size:
                raise SSEFrameTooLarge(
                    f"upstream SSE event exceeded {max_event_size} bytes"
                )
            event = bytes(pending[:boundary + separator_size])
            del pending[:boundary + separator_size]
            if event:
                yield event
    # Stream end: a trailing lone CR can no longer be half of a split
    # CRLF, so resolve it as a terminator instead of stranding the
    # complete event before it. Genuinely unterminated tail data is
    # still discarded, never yielded as an event.
    while pending:
        found = _find_sse_boundary(bytes(pending), eof=True)
        if found is None:
            break
        boundary, separator_size = found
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
