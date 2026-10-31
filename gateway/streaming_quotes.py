"""Bounded quotation-parity lexer for stream stub evidence."""
from __future__ import annotations

from typing import Dict, Optional

_QUOTE_SPAN_CAP_CHARS = 2000
_Q_TAIL_CHARS = 64


class QuoteParityLexer:
    """Track quotation context and classify phrase occurrences incrementally."""

    def __init__(self, phrases) -> None:
        self._phrases = tuple(phrases or ())
        self.reset()

    def reset(self) -> None:
        self._q_inside: Dict[str, bool] = {'"': False, "'": False, '`': False}
        self._q_open_len: Dict[str, int] = {'"': 0, "'": 0, '`': 0}
        self._q_prev_char = ""
        self._q_pend = ""
        self._q_pend_prev = ""
        self._q_pend_prov = False
        self._q_tail = ""
        self._match_quoted = False
        self._match_unquoted = False

    def observe(self, lowered: str) -> None:
        """Fold text into quote parity and judge newly completed occurrences."""
        if not lowered:
            return
        tail_before = self._q_tail
        prev_before = self._q_prev_char
        self._revise_quote_pending(lowered[:1])
        base_inside = dict(self._q_inside)
        self._evaluate_quote_occurrences(
            tail_before, lowered, prev_before, base_inside)
        self._update_quote_lexer(lowered)
        self._q_tail = (self._q_tail + lowered)[-_Q_TAIL_CHARS:]

    @property
    def quoted_only(self) -> bool:
        return self._match_quoted and not self._match_unquoted

    def state_bytes(self) -> int:
        total = len(self._q_tail.encode("utf-8", errors="ignore"))
        total += len(self._q_pend.encode("utf-8", errors="ignore"))
        return total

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

