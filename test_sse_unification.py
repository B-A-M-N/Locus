"""P0 (Slice 4): SSE single-parser unification proofs.

``gateway.streaming`` is the sole SSE framing/parse authority;
``gateway.providers.base`` re-exports its helpers under legacy names.
These tests pin that contract:

- LF / CRLF / bare-CR line endings frame identically.
- Arbitrary fragmentation (including 1-byte splits and multibyte
  UTF-8 splits) yields the same events as whole delivery.
- Incomplete EOF data is incomplete, never an event.
- The oversize error is one class reachable under both names.
- ``FramedStreamAdapter`` framing/decoding agrees with streaming direct.
"""
from __future__ import annotations

import unittest
from unittest import mock

from gateway.providers import base as _base
from gateway.providers.base import FramedStreamAdapter
from gateway import streaming as _streaming
from gateway.streaming import _iter_sse_events, _parse_sse_event


def _frames(*payloads: bytes, ending: bytes = b"\n\n") -> bytes:
    out = bytearray()
    for payload in payloads:
        out += b"data: " + payload + ending
    return bytes(out)


class TestSingleAuthority(unittest.TestCase):
    def test_base_names_are_streaming_objects(self) -> None:
        self.assertIs(_base.iter_sse_events, _streaming._iter_sse_events)
        self.assertIs(_base._parse_sse_event, _streaming._parse_sse_event)
        self.assertIs(_base.StreamFrameTooLarge, _streaming.SSEFrameTooLarge)

    def test_oversize_raises_single_class(self) -> None:
        with self.assertRaises(_streaming.SSEFrameTooLarge):
            list(_iter_sse_events(iter([b"data: " + b"x" * 32]), max_event_size=16))
        with self.assertRaises(_base.StreamFrameTooLarge):
            list(_base.iter_sse_events(iter([b"data: " + b"x" * 32]), max_event_size=16))


class TestLineEndingEquivalence(unittest.TestCase):
    PAYLOADS = (b'{"a": 1}', b'{"b": "x"}')

    def _events(self, ending: bytes):
        return list(_iter_sse_events([_frames(*self.PAYLOADS, ending=ending)]))

    def test_lf_crlf_cr_frame_identically(self) -> None:
        lf = self._events(b"\n\n")
        crlf = self._events(b"\r\n\r\n")
        cr = self._events(b"\r\r")
        self.assertEqual(len(lf), 2)
        self.assertEqual(
            [_parse_sse_event(e)["json"] for e in lf],
            [_parse_sse_event(e)["json"] for e in crlf],
        )
        self.assertEqual(
            [_parse_sse_event(e)["json"] for e in lf],
            [_parse_sse_event(e)["json"] for e in cr],
        )

    def test_mixed_endings_in_one_stream(self) -> None:
        wire = (
            b"data: " + self.PAYLOADS[0] + b"\n\n"
            + b"data: " + self.PAYLOADS[1] + b"\r\n\r\n"
        )
        events = list(_iter_sse_events([wire]))
        self.assertEqual(len(events), 2)
        self.assertEqual(_parse_sse_event(events[1])["json"], {"b": "x"})


class TestFragmentation(unittest.TestCase):
    WIRE = _frames('{"t": "héllo 🌍"}'.encode(), b"[DONE]")

    def test_every_single_byte_split(self) -> None:
        reference = list(_iter_sse_events([self.WIRE]))
        self.assertEqual(len(reference), 2)
        for at in range(1, len(self.WIRE)):
            parts = [self.WIRE[:at], self.WIRE[at:]]
            self.assertEqual(
                list(_iter_sse_events(iter(parts))), reference,
                f"split at byte {at} diverged",
            )

    def test_multibyte_split_inside_data(self) -> None:
        # Split inside the 4-byte emoji encoding.
        idx = self.WIRE.index("🌍".encode())
        for at in (idx + 1, idx + 2, idx + 3):
            events = list(_iter_sse_events(iter([self.WIRE[:at], self.WIRE[at:]])))
            self.assertEqual(len(events), 2)
            self.assertEqual(_parse_sse_event(events[0])["json"], {"t": "héllo 🌍"})

    def test_incomplete_eof_yields_no_event(self) -> None:
        self.assertEqual(list(_iter_sse_events([b'data: {"half":'])) , [])
        self.assertEqual(list(_iter_sse_events([b"data: "])), [])

    def test_coalesced_frames_scan_mutable_buffer_and_bound_calls(self) -> None:
        import gateway.streaming_sse as framing

        frame = b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
        wire = frame * 2000
        real_find = framing._find_sse_boundary
        calls = 0

        def counted(buf, start=0, eof=False):
            nonlocal calls
            self.assertIsInstance(buf, bytearray)
            calls += 1
            return real_find(buf, start, eof=eof)

        with mock.patch.object(framing, "_find_sse_boundary", counted):
            events = list(framing._iter_sse_events([wire]))
        self.assertEqual(events, [frame] * 2000)
        self.assertLessEqual(calls, 2001)

    def test_valid_event_is_yielded_before_later_oversized_frame(self) -> None:
        valid = b"data: ok\n\n"
        oversized = b"data: " + b"x" * 32 + b"\n\n"
        events = iter(_iter_sse_events([valid + oversized], max_event_size=16))
        self.assertEqual(next(events), valid)
        with self.assertRaises(_streaming.SSEFrameTooLarge):
            next(events)


class TestAdapterAgreement(unittest.TestCase):
    def test_freeinference_terminal_result_accepts_bare_cr_frame(self) -> None:
        from gateway.providers.freeinference import FreeInferenceAdapter

        adapter = FreeInferenceAdapter()
        frame = (
            b"event: response.completed\r"
            b'data: {"type":"response.completed",'
            b'"response":{"id":"resp_1","status":"completed"}}\r\r'
        )
        self.assertEqual(
            adapter.terminal_result(frame), ("completed", None))

    def test_framed_adapter_matches_streaming_direct(self) -> None:
        wire = _frames(b'{"k": "v"}', b"[DONE]")
        direct = [_parse_sse_event(e) for e in _iter_sse_events([wire])]

        class _Probe(FramedStreamAdapter):
            def capabilities(self):
                raise NotImplementedError

            def build_request(self, request):
                raise NotImplementedError

            def classify_error(self, response):
                raise NotImplementedError

            def parse_usage(self, response):
                raise NotImplementedError

            def interpret_stream(self, chunks):
                yield from ()

            def transport_policy(self):
                raise NotImplementedError

            def _interpret_frame(self, decoded, state):
                yield from ()

        probe = _Probe()
        frames = list(probe._frame_chunks([wire]))
        decoded = [probe._decode_frame(f) for f in frames]
        self.assertEqual(decoded, direct)


if __name__ == "__main__":
    unittest.main()
