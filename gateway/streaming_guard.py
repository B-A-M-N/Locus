"""Incremental evidence and terminal policy for guarded streams."""
from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Any, List, Optional, Tuple

from gateway.guard import _RG
from gateway.streaming_quotes import QuoteParityLexer
from gateway.streaming_sse import _iter_sse_events, _parse_sse_event
from gateway.streaming_semantics import (
    _extract_output_text, _payload_has_tool, _sse_has_assistant_output,
    _sse_is_responses_start, _sse_terminal_result,
)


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
        self._quote_lexer = QuoteParityLexer(self._phrases)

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
        self._quote_lexer.observe(lowered)
        self._matcher.feed(lowered)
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
            if self._quote_lexer.quoted_only:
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
            self._quote_lexer.reset()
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
            total += self._quote_lexer.state_bytes()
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
