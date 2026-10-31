"""P0 regression: Muse stream framing fixture (response.created + tail).

Distinguishes, with content-free evidence only (lengths, counts,
flags), an incomplete SSE frame hold from a clean drain without a
terminal marker. Reproduces the 230400-byte shape (1024x1 prefix +
bulk) at small scale with arbitrary chunk splits.
"""

from __future__ import annotations

import json
import unittest

from gateway.streaming import (
    IncrementalStreamEvidence,
    _find_sse_boundary,
    _iter_sse_events,
    scan_precommit_window,
)


def _created_frame() -> bytes:
    payload = {"type": "response.created",
               "response": {"id": "resp_123", "status": "in_progress"}}
    return b"data: " + json.dumps(payload).encode() + b"\n\n"


def _filler_frame(i: int) -> bytes:
    payload = {"type": "response.output_text.delta",
               "delta": {"text": "filler-%d " % i}}
    return b"data: " + json.dumps(payload).encode() + b"\n\n"


class MuseFramingFixtureTests(unittest.TestCase):
    def test_created_then_unterminated_tail_holds(self):
        held = _created_frame()
        for i in range(3):
            held += _filler_frame(i)
        tail = b"data: " + json.dumps(
            {"type": "response.output_text.delta",
             "delta": "unterminated-fragment"}).encode()
        held += tail  # no closing \n\n
        # Arbitrary chunk-boundary invariance: same bytes, any splits.
        for splits in ((1, 7, 1024), (2, 3, 5), (len(held),)):
            parts, idx = [], 0
            for size in splits:
                parts.append(held[idx:idx + size])
                idx += size
            if idx < len(held):
                parts.append(held[idx:])
            rejoined = b"".join(parts)
            terminal, _progress, frames = scan_precommit_window(rejoined)
            self.assertIsNone(terminal)
            self.assertGreaterEqual(frames, 4)
            ev = IncrementalStreamEvidence()
            ev.feed_held(rejoined)
            self.assertFalse(ev.frame_error)
            self.assertFalse(ev.terminal_seen)
            tail_len = len(rejoined) - ev._framed_offset
            self.assertEqual(tail_len, len(tail))

    def test_created_then_closed_drain_has_no_tail(self):
        held = _created_frame()
        for i in range(3):
            held += _filler_frame(i)
        held += b"data: " + json.dumps({"type": "ping"}).encode() + b"\n\n"
        terminal, _progress, frames = scan_precommit_window(held)
        self.assertIsNone(terminal)
        ev = IncrementalStreamEvidence()
        ev.feed_held(held)
        self.assertFalse(ev.frame_error)
        self.assertFalse(ev.terminal_seen)
        # Clean drain: every byte framed, nothing withheld as tail.
        self.assertEqual(len(held) - ev._framed_offset, 0)
        self.assertGreaterEqual(frames, 5)


class SSELineEndingTests(unittest.TestCase):
    def test_cr_only_delimiter_matches_lf(self):
        first = b"data: " + json.dumps({"type": "ping"}).encode()
        second = b"data: " + json.dumps({"type": "pong"}).encode()
        for sep in (b"\n\n", b"\r\r", b"\r\n\r\n", b"\n\r\n", b"\r\n\n"):
            # Trailing continuation disambiguates a final lone CR
            # (which may be half of a split CRLF).
            wire = first + sep + second + sep + b"data: z"
            events = list(_iter_sse_events([wire]))
            self.assertEqual(len(events), 2, sep)
            ev = IncrementalStreamEvidence()
            ev.feed_held(wire)
            self.assertEqual(ev.complete_frame_count, 2, sep)
            self.assertEqual(
                ev.incomplete_frame_bytes, len(b"data: z"), sep)

    def test_delimiter_split_at_every_byte(self):
        payload = _created_frame() + _filler_frame(0)
        # Every split point must yield identical interpretation.
        reference = list(_iter_sse_events([payload]))
        self.assertEqual(len(reference), 2)
        for at in range(len(payload)):
            parts = [payload[:at], payload[at:]]
            if not parts[0]:
                continue
            events = list(_iter_sse_events(iter(parts)))
            self.assertEqual(events, reference, f"split at {at}")

    def test_trailing_lone_cr_waits_for_more(self):
        # A trailing lone CR may be half of a split CRLF: hold it
        # until the next byte disambiguates.
        self.assertIsNone(_find_sse_boundary(b"data: x\r"))
        self.assertIsNone(_find_sse_boundary(b"data: x"))
        self.assertIsNone(_find_sse_boundary(b"data: x\r\r"))
        # A single complete line is not a boundary; a blank line is.
        self.assertIsNone(_find_sse_boundary(b"data: x\n"))
        self.assertIsNotNone(_find_sse_boundary(b"data: x\n\n"))
        # Once disambiguated either way the boundary resolves; one
        # bare line ending alone is a complete line, not an event.
        self.assertIsNotNone(_find_sse_boundary(b"data: x\r\rdata: y"))
        self.assertIsNone(_find_sse_boundary(b"data: x\r\n"))
        self.assertIsNotNone(_find_sse_boundary(b"data: x\r\n\r\n"))

    def test_incomplete_eof_never_terminal(self):
        ev = IncrementalStreamEvidence()
        ev.feed_held(b"data: " + json.dumps(
            {"type": "response.output_text.delta"}).encode())
        snap = ev.framing_snapshot()
        self.assertFalse(ev.terminal_seen)
        self.assertFalse(snap["terminal_seen"])
        self.assertEqual(snap["complete_frame_count"], 0)
        self.assertGreater(snap["incomplete_frame_bytes"], 0)
        self.assertFalse(snap["delimiter_observed"])

    def test_framing_snapshot_distinguishes_stall_shapes(self):
        # Shape A: transport alive, parser stuck on one huge frame.
        ev = IncrementalStreamEvidence()
        ev.feed_held(_created_frame())
        first = ev.framing_snapshot()
        self.assertEqual(first["complete_frame_count"], 1)
        self.assertEqual(first["last_event_type"], "response.created")
        self.assertTrue(first["delimiter_observed"])
        ev.feed_held(_created_frame() + b"data: " + b"z" * 5000)
        stuck = ev.framing_snapshot()
        self.assertEqual(stuck["complete_frame_count"], 1)
        self.assertEqual(stuck["incomplete_frame_bytes"], 6 + 5000)
        self.assertGreaterEqual(stuck["bytes_since_last_frame"], 6 + 5000)
        # Shape B: clean drain, no tail at all.
        ev2 = IncrementalStreamEvidence()
        ev2.feed_held(_created_frame() + _filler_frame(0))
        drained = ev2.framing_snapshot()
        self.assertEqual(drained["complete_frame_count"], 2)
        self.assertEqual(drained["incomplete_frame_bytes"], 0)
        self.assertEqual(drained["bytes_since_last_frame"], 0)
        # Snapshot carries no content, only counts/timing/labels.
        self.assertNotIn("filler", repr(drained))


if __name__ == "__main__":
    unittest.main()
