"""Accumulated and incremental provider-stub text matching."""
from __future__ import annotations

import re
from typing import Any, List, Optional, Tuple

from gateway.streaming_quotes import QuoteParityLexer
from gateway.streaming_sse import _iter_sse_events, _parse_sse_event
from gateway.streaming_semantics import (
    _extract_output_text, _payload_has_tool, _sse_has_assistant_output,
    _sse_is_responses_start, _sse_terminal_result,
)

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


