"""pump_stream: incremental, cancelable, budgeted stream relay.

The provider-execution boundary must deliver upstream bytes
progressively (not buffer-then-interpret), close the socket on every
exit, enforce per-request and process-wide byte bounds, and stop on
cancellation -- with the terminal outcome as data, never an escape.
"""

import threading
import unittest

from gateway.providers.execution import pump_stream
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


if __name__ == "__main__":
    unittest.main()
