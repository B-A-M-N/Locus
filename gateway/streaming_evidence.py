"""Incremental evidence and provider-stub matching for guarded streams."""
from __future__ import annotations

import re
from typing import Any, List, Optional, Tuple

from gateway.streaming_quotes import QuoteParityLexer
from gateway.streaming_sse import _parse_sse_event


















from gateway.streaming_outcomes import (
    GuardOutcome, TerminalGuardVerdict, guard_outcome_of,
    is_local_precommit_failure, _legacy_classify_terminal,
    _legacy_non_progressing,
)

from gateway.streaming_framing_evidence import FramedEvidenceMixin

from gateway.streaming_matchers import (
    ACCUMULATED_CONTEXT_CHARS, StubEvidence, accumulated_output_text,
    accumulated_stub_match, stub_evidence_for, _accumulated_stub_reason,
    _match_is_quoted, _STUB_PHRASES, _STUB_PHRASE_WORDS,
    _DIVERSE_WORD_COUNT, _DIAGNOSTIC_SKETCH_WORDS,
    _DIAGNOSTIC_SAMPLE_CHARS, IncrementalPhraseMatcher,
)


class IncrementalStreamEvidence(FramedEvidenceMixin):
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
        self._legacy_held_offset = 0
        self._stream_pending = bytearray()
        self._stream_scan_from = 0
        self.first_terminal_event = None
        self.progress_seen = False
        self.events_seen = 0
        #: Framing-progress clocks (content-free): distinguish transport
        #: progress (bytes/chunks arriving) from parser progress
        #: (complete frames) and semantic progress (usable output).
        self.complete_frame_count = 0
        self.incomplete_frame_bytes = 0
        self.delimiter_observed = False
        self.last_event_type = ""
        self._last_frame_at: Optional[float] = None
        self.first_reasoning_monotonic: Optional[float] = None
        self.first_answer_or_tool_monotonic: Optional[float] = None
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
            self._legacy_held_offset = 0
            self._stream_pending = bytearray()
            self._stream_scan_from = 0
            self.first_terminal_event = None
            self.progress_seen = False
            self.events_seen = 0
            self.complete_frame_count = 0
            self.incomplete_frame_bytes = 0
            self.delimiter_observed = False
            self.last_event_type = ""
            self._last_frame_at = None
            self.first_reasoning_monotonic = None
            self.first_answer_or_tool_monotonic = None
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


