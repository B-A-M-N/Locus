"""pump_stream: incremental, cancelable, budgeted stream relay.

The provider-execution boundary must deliver upstream bytes
progressively (not buffer-then-interpret), close the socket on every
exit, enforce per-request and process-wide byte bounds, and stop on
cancellation -- with the terminal outcome as data, never an escape.
"""

import threading
import unittest
import socket
from types import SimpleNamespace

from types import SimpleNamespace

from gateway.providers.base import (
    CanonicalRequest,
    ProviderCredential,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    StreamEvent,
    StreamEventKind,
)
from gateway.providers.execution import (
    _IncrementalLegacyVerdict,
    _finish_stream,
    _legacy_stream_verdict,
    execute_attempt,
    pump_stream,
)
from gateway.transport import BufferedByteBudget


class ScriptRaw:
    """Programmable upstream handle: scripted chunks/failures + close log."""

    def __init__(self, script):
        self._script = list(script)
        self.reads = 0
        self.closed = False

    def read(self, n):
        self.reads += 1
        if self.closed:
            raise ValueError("read after close")
        action = self._script.pop(0) if self._script else b""
        if isinstance(action, Exception):
            raise action
        return action[:n]

    def close(self):
        self.closed = True


class PumpTests(unittest.TestCase):
    def test_wait_poll_reports_selectable_and_stops_on_wait_tick(self):
        upstream, peer = socket.socketpair()

        class SocketRaw:
            def __init__(self, sock):
                self.fp = SimpleNamespace(
                    raw=SimpleNamespace(_sock=sock))
                self.sock = sock

            def read1(self, size):
                return self.sock.recv(size)

            def close(self):
                self.sock.close()

        modes = []
        ticks = []
        raw = SocketRaw(upstream)
        try:
            result = pump_stream(
                raw, on_chunk=lambda _chunk: True, max_bytes=1024,
                on_wait_tick=lambda: ticks.append(1) or False,
                on_wait_capability=modes.append)
            self.assertEqual(result.outcome, "cancelled")
            self.assertEqual(modes, ["selectable"])
            self.assertGreaterEqual(len(ticks), 1)
            self.assertLess(upstream.fileno(), 0)
        finally:
            peer.close()
            if upstream.fileno() >= 0:
                upstream.close()

    def test_wait_poll_reports_blocking_fallback_and_callback_is_isolated(self):
        modes = []
        raw = ScriptRaw([b"payload", b""])
        result = pump_stream(
            raw, on_chunk=lambda _chunk: True, max_bytes=1024,
            on_wait_tick=lambda: True,
            on_wait_capability=modes.append)
        self.assertEqual(result.outcome, "completed")
        self.assertTrue(modes)
        self.assertTrue(all(mode == "socket_unavailable" for mode in modes))

        raw = ScriptRaw([b"payload", b""])
        result = pump_stream(
            raw, on_chunk=lambda _chunk: True, max_bytes=1024,
            on_wait_capability=lambda _mode: (_ for _ in ()).throw(
                RuntimeError("diagnostic callback failed")))
        self.assertEqual(result.outcome, "completed")

    def test_completed_delivers_in_order_and_closes(self):
        raw = ScriptRaw([b"a", b"bb", b"ccc", b""])
        seen = []
        result = pump_stream(raw, on_chunk=seen.append, max_bytes=1 << 20)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(seen, [b"a", b"bb", b"ccc"])
        self.assertEqual(result.bytes_read, 6)
        self.assertTrue(raw.closed)

    def test_does_not_predrain_upstream(self):
        # Cancel after 2 chunks: a buffering implementation would have
        # read everything; the pump stops issuing reads.
        raw = ScriptRaw([b"a", b"b", b"c", b"d", b"e", b""])
        seen = []
        result = pump_stream(
            raw, on_chunk=seen.append, max_bytes=1 << 20,
            cancel_check=lambda: len(seen) >= 2)
        self.assertEqual(result.outcome, "cancelled")
        self.assertEqual(seen, [b"a", b"b"])
        self.assertEqual(raw.reads, 2)
        self.assertTrue(raw.closed)

    def test_consumer_stop_closes_socket(self):
        raw = ScriptRaw([b"a", b"b", b"c", b""])
        seen = []

        def stop_after_one(chunk):
            seen.append(chunk)
            return False

        result = pump_stream(raw, on_chunk=stop_after_one,
                             max_bytes=1 << 20)
        self.assertEqual(result.outcome, "cancelled")
        self.assertEqual(seen, [b"a"])
        self.assertTrue(raw.closed)

    def test_over_budget_closes_and_reports(self):
        raw = ScriptRaw([b"a" * 8, b"b" * 8, b""])
        seen = []
        result = pump_stream(raw, on_chunk=seen.append, max_bytes=10)
        self.assertEqual(result.outcome, "over_budget")
        self.assertTrue(raw.closed)

    def test_read_error_closes_and_reports(self):
        raw = ScriptRaw([b"a", OSError("socket died")])
        seen = []
        result = pump_stream(raw, on_chunk=seen.append, max_bytes=1 << 20)
        self.assertEqual(result.outcome, "read_error")
        self.assertIn("socket died", result.error)
        self.assertEqual(seen, [b"a"])
        self.assertTrue(raw.closed)

    def test_byte_budget_released_on_every_exit(self):
        for outcome_kwargs in ({"max_bytes": 4},
                               {"max_bytes": 1 << 20,
                                "cancel_check": lambda: True}):
            budget = BufferedByteBudget(1 << 20)
            raw = ScriptRaw([b"a" * 8, b""])
            pump_stream(raw, on_chunk=lambda c: True, byte_budget=budget,
                        **outcome_kwargs)
            self.assertEqual(budget.used, 0)
            self.assertTrue(raw.closed)

    def test_budget_timeout_is_over_budget_not_hang(self):
        budget = BufferedByteBudget(8)
        held = budget.acquire(8)
        try:
            raw = ScriptRaw([b"a" * 8, b""])
            result = pump_stream(
                raw, on_chunk=lambda c: True, byte_budget=budget,
                max_bytes=1 << 20, budget_timeout=0.05)
            self.assertEqual(result.outcome, "over_budget")
            self.assertTrue(raw.closed)
        finally:
            held.release()
        self.assertEqual(budget.used, 0)

    def test_oversize_chunk_for_budget_is_over_budget(self):
        budget = BufferedByteBudget(4)
        raw = ScriptRaw([b"a" * 8, b""])
        result = pump_stream(raw, on_chunk=lambda c: True,
                             byte_budget=budget, max_bytes=1 << 20)
        self.assertEqual(result.outcome, "over_budget")
        self.assertTrue(raw.closed)
        self.assertEqual(budget.used, 0)

    def test_prefix_reads_small_then_large(self):
        # With a prompt-delivery prefix, early bytes arrive in
        # small-quantum reads even when the handle would return more
        # per read; after the prefix the read size returns to normal.
        raw = ScriptRaw([b"a", b"b", b"c", b"def", b"gh", b""])
        seen = []
        result = pump_stream(
            raw, on_chunk=seen.append, max_bytes=1 << 20,
            chunk_size=16384, initial_quantum=1,
            initial_quantum_bytes=3)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(b"".join(seen), b"abcdefgh")
        # First three bytes arrive one at a time; the rest pass
        # through at read granularity.
        self.assertEqual(seen[:3], [b"a", b"b", b"c"])
        self.assertTrue(raw.closed)

    def test_prefix_exempt_from_chunk_bound(self):
        # Small-quantum prefix reads must not trip max_chunks: the
        # prefix is bounded by initial_quantum_bytes instead.
        raw = ScriptRaw([b"a", b"b", b"c", b"def", b""])
        seen = []
        result = pump_stream(
            raw, on_chunk=seen.append, max_bytes=1 << 20,
            chunk_size=16384, max_chunks=4, initial_quantum=1,
            initial_quantum_bytes=3)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(b"".join(seen), b"abcdef")
        self.assertTrue(raw.closed)

    def test_prefix_default_off_preserves_boundaries(self):
        # Without the prefix, read granularity passes through
        # untouched (caller-visible chunk boundaries unchanged).
        raw = ScriptRaw([b"ab", b"cdef", b""])
        seen = []
        result = pump_stream(raw, on_chunk=seen.append,
                             max_bytes=1 << 20, chunk_size=16384)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(seen, [b"ab", b"cdef"])

    def test_finish_stream_stops_event_generator_at_cap(self):
        # A very long stream must complete with bounded memory: the
        # unbounded event generator is consumed incrementally up to
        # max_events, never list()ed wholesale before truncation.
        pulled = {"n": 0}
        total = 5000
        cap = 128

        def _many(chunks):
            for _chunk in chunks:
                pass
            for _i in range(total):
                pulled["n"] += 1
                yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text="x")
            pulled["n"] += 1
            yield StreamEvent(kind=StreamEventKind.TERMINAL, incomplete=False)

        class _ManyAdapter:
            name = "fake-many"

            def interpret_stream(self, chunks):
                return _many(chunks)

        raw = ScriptRaw([b'data: {"t":1}\n\n', b""])
        result = _finish_stream(
            _ManyAdapter(), ProviderTarget(base_url="https://u.example"),
            ProviderRequest(method="POST",
                            url="https://u.example/v1/chat/completions",
                            headers={}, body=b"{}"),
            ProviderResponse(status=200, headers={}, body=b"", stream=raw),
            None, cap, 1 << 20, expect_terminal=False)
        self.assertEqual(len(result.events), cap)
        # The cap stops the pull: at most one extra probe past it,
        # never the whole 5001-event tail.
        self.assertLessEqual(pulled["n"], cap + 1)
        self.assertTrue(raw.closed)
        # P1-01: capped interpretation of a still-longer stream is
        # unfinished with a typed error, never a clean EOF -- even
        # though this body asked for no SSE terminal marker.
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertIn("event limit exceeded", result.error.message)

    def test_exact_event_limit_then_eof_succeeds(self):
        # A TERMINAL arriving exactly at the cap -- or the event
        # source ending exactly at the cap -- is complete: the cap
        # only fails streams that could still continue.
        seen = {"n": 0}

        def _exact(chunks):
            for _chunk in chunks:
                pass
            for _i in range(8):
                seen["n"] += 1
                yield StreamEvent(kind=StreamEventKind.TEXT_DELTA,
                                  text="x")
            yield StreamEvent(kind=StreamEventKind.TERMINAL,
                              incomplete=False)

        class _ExactAdapter:
            name = "fake-exact"

            def interpret_stream(self, chunks):
                return _exact(chunks)

        raw = ScriptRaw([b'data: {"t":1}\n\n', b""])
        result = _finish_stream(
            _ExactAdapter(), ProviderTarget(base_url="https://u.example"),
            ProviderRequest(method="POST",
                            url="https://u.example/v1/chat/completions",
                            headers={}, body=b"{}"),
            ProviderResponse(status=200, headers={}, body=b"", stream=raw),
            None, 8, 1 << 20, adapter_terminal_detection=True,
            expect_terminal=False)
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        self.assertTrue(raw.closed)

    def test_byte_budget_released_as_each_chunk_is_consumed(self):
        # Leases must not accumulate to EOF: the peak held budget over
        # a long stream stays at one chunk, not the whole stream.
        budget = BufferedByteBudget(1 << 20)
        peak = {"n": 0}

        def _on_chunk(chunk):
            peak["n"] = max(peak["n"], budget.used)
            return True

        raw = ScriptRaw([b"a" * 100] * 10 + [b""])
        result = pump_stream(raw, on_chunk=_on_chunk, byte_budget=budget,
                             max_bytes=1 << 20)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(result.bytes_read, 1000)
        self.assertEqual(budget.used, 0)
        self.assertLessEqual(peak["n"], 100)
        self.assertTrue(raw.closed)

    def test_oversize_single_event_rejected_bounded(self):
        # One SSE event over the frame bound is rejected as a single
        # bounded ERROR event instead of growing memory without limit.
        from gateway.providers.openai_compatible import (
            OpenAICompatibleAdapter,
        )

        class _CursorRaw:
            """Partial-read-capable handle: read(n) consumes only n."""

            def __init__(self, data):
                self._data = data
                self._pos = 0
                self.closed = False

            def read(self, n):
                if self.closed:
                    raise ValueError("read after close")
                if self._pos >= len(self._data):
                    return b""
                out = self._data[self._pos:self._pos + n]
                self._pos += len(out)
                return out

            def close(self):
                self.closed = True

        big = b"data: " + b"x" * (2 * 1024 * 1024) + b"\n\n"
        raw = _CursorRaw(big)
        result = _finish_stream(
            OpenAICompatibleAdapter(),
            ProviderTarget(base_url="https://u.example"),
            ProviderRequest(method="POST",
                            url="https://u.example/v1/chat/completions",
                            headers={}, body=b"{}"),
            ProviderResponse(status=200,
                             headers={"content-type": "text/event-stream"},
                             body=b"", stream=raw),
            None, 65536, 8 << 20)
        self.assertTrue(raw.closed)
        self.assertEqual(len(result.events), 1)
        self.assertEqual(result.events[0].kind, StreamEventKind.ERROR)
        self.assertIsNotNone(result.error)
        assert result.error is not None
        self.assertEqual(
            result.error.kind, ProviderErrorKind.PROTOCOL_VIOLATION)


class _CursorRaw:
    """Partial-read-capable handle: read(n) consumes only n bytes."""

    def __init__(self, data):
        self._data = data
        self._pos = 0
        self.closed = False
        self.reads = 0

    def read(self, n):
        self.reads += 1
        if self.closed:
            raise ValueError("read after close")
        if self._pos >= len(self._data):
            return b""
        out = self._data[self._pos:self._pos + n]
        self._pos += len(out)
        return out

    def close(self):
        self.closed = True


def _frame_text_events(chunks):
    """Yield one TEXT_DELTA per ``\\n\\n``-delimited frame, split or
    coalesced across transport chunks.

    Test-only stand-in for real adapters, which frame on SSE
    boundaries: semantic event count never equals transport chunk
    count, so coalesced first-available-data reads must not change
    the event sequence. Bytes without boundaries yield no events.
    """
    buf = b""
    for chunk in chunks or ():
        buf += bytes(chunk or b"")
        while True:
            idx = buf.find(b"\n\n")
            if idx < 0:
                break
            buf = buf[idx + 2:]
            yield StreamEvent(kind=StreamEventKind.TEXT_DELTA, text="x")


class _InfiniteRaw:
    """Never-ending upstream: every read returns one SSE event."""

    def __init__(self, event=b'data: {"t":1}\n\n', guard=100000):
        self._event = event
        self.closed = False
        self.reads = 0
        self._guard = guard

    def read(self, n):
        self.reads += 1
        if self.closed:
            raise ValueError("read after close")
        if self.reads > self._guard:
            raise AssertionError("infinite source was not bounded")
        return self._event[:n] or self._event

    def close(self):
        self.closed = True


class _HeaderBoomAdapter:
    """Fake adapter whose send succeeds; header hook raises."""

    name = "fake-headers"

    def __init__(self, raw):
        self._raw = raw

    def capabilities(self):
        return SimpleNamespace(has_feature=lambda feature: True)

    def build_request(self, request, target, credential):
        return ProviderRequest(
            method="POST", url=target.base_url + "/v1/chat/completions",
            headers={}, body=b"{}")

    def send(self, provider_request, timeout=60.0):
        return SimpleNamespace(response=ProviderResponse(
            status=200,
            headers={"content-type": "text/event-stream"},
            body=b"", stream=self._raw))


class Read1CoalescingRaw:
    """Upstream exposing read1 with a 1-byte-granular read().

    Mirrors the production waste shape: ``read(n)`` returns a single
    byte even when more is available, while ``read1(n)`` returns up
    to ``n`` available bytes promptly.
    """

    def __init__(self, payload: bytes):
        self._buf = bytearray(payload)
        self.read_calls = 0
        self.read1_calls = 0
        self.closed = False

    def read(self, n):
        self.read_calls += 1
        if self.closed:
            raise ValueError("read after close")
        if not self._buf:
            return b""
        out = bytes(self._buf[:1])
        del self._buf[:1]
        return out

    def read1(self, n):
        self.read1_calls += 1
        if self.closed:
            raise ValueError("read after close")
        if not self._buf:
            return b""
        out = bytes(self._buf[:max(1, int(n))])
        del self._buf[:max(1, int(n))]
        return out

    def close(self):
        self.closed = True


class Read1PumpTests(unittest.TestCase):
    def test_prefix_coalesces_through_read1(self):
        # First-available-data prefix: a 3200-byte body must not
        # cost ~3200 one-byte reads/chunks. read1 coalesces to a
        # handful of reads; bytes pass through untouched.
        payload = b"abcdefgh" * 400
        raw = Read1CoalescingRaw(payload)
        seen = []
        result = pump_stream(
            raw, on_chunk=seen.append, max_bytes=1 << 20,
            chunk_size=16384, initial_quantum=1,
            initial_quantum_bytes=1024)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(b"".join(seen), payload)
        self.assertEqual(raw.read_calls, 0)
        self.assertLess(raw.read1_calls, 10)
        self.assertLess(len(seen), 10)
        self.assertTrue(raw.closed)

    def test_read1_failure_falls_back_to_read(self):
        # A raising read1 must not fail the stream: plain read()
        # semantics carry the pump.
        raw = Read1CoalescingRaw(b"abcdef")
        seen = []

        def _boom(n):
            raise OSError("no read1 here")

        raw.read1 = _boom  # noqa: attribute-defined-outside-init
        result = pump_stream(
            raw, on_chunk=seen.append, max_bytes=1 << 20,
            chunk_size=16384, initial_quantum=1,
            initial_quantum_bytes=1024)
        self.assertEqual(result.outcome, "completed")
        self.assertEqual(b"".join(seen), b"abcdef")
        self.assertGreater(raw.read_calls, 0)
        self.assertTrue(raw.closed)


class FinishStreamIncrementalTests(unittest.TestCase):
    def _target(self):
        return ProviderTarget(base_url="https://u.example")

    def _provider_request(self):
        return ProviderRequest(
            method="POST", url="https://u.example/v1/chat/completions",
            headers={}, body=b"{}")

    def test_on_headers_failure_closes_upstream_and_raises(self):
        # A raising header hook must not leak the upstream socket.
        raw = _CursorRaw(b'data: {"t":1}\n\n')
        adapter = _HeaderBoomAdapter(raw)

        def _boom(status, headers):
            raise RuntimeError("telemetry down")

        with self.assertRaises(RuntimeError):
            execute_attempt(
                adapter=adapter, target=self._target(),
                request=CanonicalRequest(
                    endpoint="chat", model="m", stream=True, payload={}),
                credential=ProviderCredential(secret="s"),
                on_headers=_boom)
        self.assertTrue(raw.closed)

    def test_finish_stream_does_not_predrain_upstream(self):
        # Capped interpretation must stop pulling: reads stay near the
        # cap instead of draining all 300 events first.
        total = 300
        cap = 10
        event = b'data: {"t":1}\n\n'
        raw = _CursorRaw(event * total)

        class _LazyAdapter:
            name = "fake-lazy"

            def interpret_stream(self, chunks):
                yield from _frame_text_events(chunks)

        result = _finish_stream(
            _LazyAdapter(), self._target(), self._provider_request(),
            ProviderResponse(status=200, headers={}, body=b"", stream=raw),
            None, cap, 1 << 20, adapter_terminal_detection=True,
            expect_terminal=False)
        self.assertEqual(len(result.events), cap)
        # ~180 prefix bytes for 10 events, never the whole 5.4 KiB body.
        self.assertLess(raw.reads, 500)
        self.assertTrue(raw.closed)
        # P1-01: the capped stream could still continue (290 events
        # unread), so the verdict is incomplete with a typed error --
        # never a clean EOF just because no SSE marker was requested.
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertIn("event limit exceeded", result.error.message)

    def test_interpretation_starts_before_drain_completes(self):
        # The interpreter must be entered while bytes are still
        # unread: a buffering implementation drains the socket first.
        total = 200
        event = b'data: {"t":1}\n\n'
        raw = _CursorRaw(event * total)
        entry_reads = {}

        class _EntryAdapter:
            name = "fake-entry"

            def interpret_stream(self, chunks):
                entry_reads["n"] = raw.reads
                yield from _frame_text_events(chunks)

        result = _finish_stream(
            _EntryAdapter(), self._target(), self._provider_request(),
            ProviderResponse(status=200, headers={}, body=b"", stream=raw),
            None, 8, 1 << 20, adapter_terminal_detection=True,
            expect_terminal=False)
        self.assertEqual(len(result.events), 8)
        # Interpreter entered after ~0 reads, not after all ~1000+.
        self.assertLess(entry_reads.get("n", 10 ** 9), 100)
        self.assertTrue(raw.closed)

    def test_infinite_chunk_source_terminates_bounded(self):
        # The event cap stops the pull while the socket still flows:
        # termination is terminal-incomplete with an error, never a
        # hang and never a false success.
        raw = _InfiniteRaw()

        class _EndlessAdapter:
            name = "fake-endless"

            def interpret_stream(self, chunks):
                for _raw_event in chunks:
                    yield StreamEvent(
                        kind=StreamEventKind.TEXT_DELTA, text="x")

        result = _finish_stream(
            _EndlessAdapter(), self._target(), self._provider_request(),
            ProviderResponse(status=200, headers={}, body=b"", stream=raw),
            None, 64, 4096, adapter_terminal_detection=True)
        self.assertTrue(raw.closed)
        self.assertLess(raw.reads, 2000)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)

    def test_consumer_stop_at_finish_level_closes(self):
        raw = _CursorRaw(b'data: {"t":1}\n\n' * 50)
        seen = []

        def _stop_after_one(chunk):
            seen.append(chunk)
            return False

        class _StopAdapter:
            name = "fake-stop"

            def interpret_stream(self, chunks):
                for _raw_event in chunks:
                    yield StreamEvent(
                        kind=StreamEventKind.TEXT_DELTA, text="x")

        result = _finish_stream(
            _StopAdapter(), self._target(), self._provider_request(),
            ProviderResponse(status=200, headers={}, body=b"", stream=raw),
            None, 64, 1 << 20, on_stream_chunk=_stop_after_one,
            adapter_terminal_detection=True, expect_terminal=False)
        self.assertTrue(raw.closed)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)

    def test_long_legacy_stream_stays_memory_bounded(self):
        # C2-02: a multi-megabyte 2xx SSE stream under the legacy
        # terminal rule must not be retained whole: peak Python
        # allocation stays near one chunk plus the bounded diagnostic
        # window, not near the stream size. The terminal verdict still
        # resolves from the incremental scan.
        import tracemalloc

        frame = b'data: {"t":1}\n\n'
        stream = frame * (4 * 1024 * 1024 // len(frame))
        stream += b'data: [DONE]\n\n'
        raw = _CursorRaw(stream)

        class _DrainAdapter:
            name = "fake-drain"

            def interpret_stream(self, chunks):
                for _ in chunks:
                    pass
                return iter(())

        tracemalloc.start()
        try:
            result = _finish_stream(
                _DrainAdapter(), self._target(),
                self._provider_request(),
                ProviderResponse(
                    status=200, headers={}, body=b"", stream=raw),
                None, 1000, 32 << 20,
                adapter_terminal_detection=False,
                legacy_endpoint="/v1/chat/completions",
                expect_terminal=True)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)
        self.assertTrue(raw.closed)
        self.assertLess(
            peak, 1 << 20,
            "peak %d bytes retained for a 4 MiB legacy stream" % peak)

    def test_incremental_legacy_verdict_matches_whole_byte(self):
        # C2-02: the incremental scan must agree with the whole-byte
        # replay on every chunking, including markers split across
        # chunk edges, CRLF framing, error frames, and oversize frames
        # (whose whole-byte fault resolves to the verdict so far).
        import random

        frames = [
            b'data: {"t":1}\n\n',
            b'data: {"finish_reason":"stop"}\n\n',
            b'data: [DONE]\n\n',
            b': heartbeat\n\n',
            b'data: {"error":{"message":"boom"}}\n\n',
            b'data: {"type":"message_stop"}\n\n',
            b'data: {"t":2}\r\n\r\n',
        ]
        rng = random.Random(20261029)
        for endpoint in ("/v1/chat/completions", "/v1/messages",
                         "/v1/other"):
            for _ in range(60):
                stream = b"".join(
                    rng.choice(frames)
                    for _ in range(rng.randint(1, 12)))
                width = rng.randint(1, 64)
                chunks = [stream[i:i + width]
                          for i in range(0, len(stream), width)]
                expected = _legacy_stream_verdict(
                    chunks, endpoint, 1 << 20)
                verdict = _IncrementalLegacyVerdict(endpoint, 1 << 20)
                for piece in chunks:
                    verdict.feed(piece)
                self.assertEqual(
                    (verdict.done, verdict.bad), expected,
                    (endpoint, width, stream[:80]))
            # Oversize frame: whole-byte raises mid-replay and keeps
            # the verdict so far; incremental must do the same.
            big = b"data: " + b"x" * 300 + b"\n\n" + b"data: [DONE]\n\n"
            expected = _legacy_stream_verdict([big], endpoint, 100)
            verdict = _IncrementalLegacyVerdict(endpoint, 100)
            for i in range(0, len(big), 7):
                verdict.feed(big[i:i + 7])
            self.assertEqual((verdict.done, verdict.bad), expected)

    def test_malformed_garbage_stream_stays_bounded(self):
        # The garbage frame source keeps yielding past the 64-event
        # cap (100 bounded frames, then the socket closes): P1-01
        # verdict is incomplete with a typed error, never a clean EOF
        # just because no SSE marker was requested.
        raw = _CursorRaw(b"\xff\xfe\x00garbage-no-boundary\n\n" * 100)

        class _GarbageAdapter:
            name = "fake-garbage"

            def interpret_stream(self, chunks):
                yield from _frame_text_events(chunks)

        result = _finish_stream(
            _GarbageAdapter(), self._target(), self._provider_request(),
            ProviderResponse(status=200, headers={}, body=b"", stream=raw),
            None, 64, 1 << 20, adapter_terminal_detection=True,
            expect_terminal=False)
        self.assertTrue(raw.closed)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertIn("event limit exceeded", result.error.message)


if __name__ == "__main__":
    unittest.main()
