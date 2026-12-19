"""P0-02: precommit gate ownership and timer-race proof (no sockets).

Proves at unit level, with barriers and real threads:

- The request thread is the sole committer: a watchdog-timer thread
  NEVER writes the response (it only signals the gate event).
- Exactly one actor transitions into COMMITTED (hammered concurrently).
- Stale watchdog events from attempt N cannot modify attempt N+1
  (generation token).
- Buffer append / snapshot / publication are synchronized (no lost or
  duplicated bytes under hammering).
- Pending timers are cancelled and invalidated on close/retry.
- The gate lock is never held across IO (commit snapshots under the
  lock; writes happen outside -- asserted structurally by the API:
  take_held/try_commit return plain bytes/bools).
- Disconnect observed on the request thread wins over a coincident
  stall deadline (deterministic ordering is implemented in the tick;
  here we prove the gate primitive it relies on: a stall signal for a
  closed gate is a no-op).
"""

from __future__ import annotations

import threading
import time
import unittest

from gateway.runtime.http import (
    PRECOMMIT_HOLD_GRACE_S,
    PrecommitGate,
    PrecommitPolicy,
)


class GateOwnershipTests(unittest.TestCase):
    def test_interactive_deadline_is_absolute_and_distinct_from_idle_grace(self):
        gate = PrecommitGate(
            generation=10, grace_s=0.2, max_uncommitted_seconds=0.05)
        gate.append_chunk(b"reasoning-1", grace_s=0.2)
        absolute_deadline = gate.uncommitted_deadline
        time.sleep(0.03)
        gate.append_chunk(b"reasoning-2", grace_s=0.2)
        self.assertEqual(gate.deadline, absolute_deadline)
        time.sleep(0.03)
        _size, stalled, reason = gate.append_chunk(b"late-answer")
        self.assertTrue(stalled)
        self.assertEqual(reason, "interactive_no_answer_deadline")
        self.assertEqual(gate.stall_reason, "interactive_no_answer_deadline")

    def test_watchdog_signal_writes_nothing(self):
        # The signal-only contract: firing from a timer thread mutates
        # gate state (policy + event) but performs no IO. There is no
        # wfile/header/redactor handle on the gate to write through.
        gate = PrecommitGate(generation=7)
        gate.append(b"held-prefix")
        gate.arm_deadline(0.01)
        fired = []
        timer = threading.Timer(
            0.05,
            lambda: fired.append(gate.signal_stall(7)))
        timer.start()
        timer.join(timeout=5)
        self.assertEqual(fired, [True])
        self.assertTrue(gate.is_stalled())
        self.assertEqual(gate.policy, PrecommitPolicy.STALLED_UNCLASSIFIED)
        self.assertEqual(gate.snapshot(), b"held-prefix")

    def test_exactly_once_commit_under_hammering(self):
        gate = PrecommitGate(generation=3)
        gate.append(b"bytes")
        barrier = threading.Barrier(9)
        wins = []

        def committer():
            barrier.wait(timeout=5)
            if gate.try_commit(3):
                wins.append(1)

        threads = [threading.Thread(target=committer) for _ in range(8)]
        for t in threads:
            t.start()
        barrier.wait(timeout=5)
        for t in threads:
            t.join(timeout=5)
        self.assertEqual(len(wins), 1)
        self.assertTrue(gate.committed)
        self.assertEqual(gate.policy, PrecommitPolicy.COMMITTED)

    def test_stale_generation_is_noop(self):
        gate = PrecommitGate(generation=11)
        gate.append(b"attempt-11-bytes")
        # A stale watchdog event from attempt 10 changes nothing...
        self.assertFalse(gate.signal_stall(10))
        self.assertFalse(gate.is_stalled())
        self.assertEqual(gate.policy, PrecommitPolicy.HOLDING)
        # ...while the current generation still commits exactly once.
        self.assertTrue(gate.try_commit(10) is False)
        self.assertTrue(gate.try_commit(11))
        self.assertFalse(gate.try_commit(11))
        # A stale STALLED signal after commit is also a no-op.
        self.assertFalse(gate.signal_stall(10))
        self.assertEqual(gate.policy, PrecommitPolicy.COMMITTED)

    def test_close_invalidates_pending_stall(self):
        gate = PrecommitGate(generation=5)
        gate.append(b"data")
        gate.close()
        self.assertFalse(gate.signal_stall(5))
        self.assertFalse(gate.try_commit(5))
        self.assertEqual(gate.policy, PrecommitPolicy.CLOSED)

    def test_buffer_integrity_under_hammering(self):
        gate = PrecommitGate(generation=1)
        pieces = [b"chunk-%02d;" % i for i in range(32)]
        barrier = threading.Barrier(len(pieces) + 1)

        def appender(piece):
            barrier.wait(timeout=5)
            gate.append(piece)

        threads = [threading.Thread(target=appender, args=(p,))
                   for p in pieces]
        for t in threads:
            t.start()
        barrier.wait(timeout=5)
        for t in threads:
            t.join(timeout=5)
        snap = gate.snapshot()
        self.assertEqual(len(snap), sum(len(p) for p in pieces))
        for p in pieces:
            self.assertEqual(snap.count(p), 1)
        # take_held drains exactly once: no duplicated bytes.
        first = gate.take_held()
        self.assertEqual(first, snap)
        self.assertEqual(gate.take_held(), b"")

    def test_commit_after_stall_is_refused(self):
        gate = PrecommitGate(generation=2)
        gate.append(b"unclassified")
        gate.deadline = time.monotonic() - 1
        self.assertTrue(gate.signal_stall(2))
        self.assertFalse(gate.try_commit(2))
        self.assertEqual(gate.policy, PrecommitPolicy.STALLED_UNCLASSIFIED)

    def test_commit_after_stub_reject_is_refused(self):
        gate = PrecommitGate(generation=2)
        gate.append(b"stub")
        gate.mark_stub_rejected()
        self.assertEqual(gate.policy, PrecommitPolicy.STUB_REJECTED)
        self.assertFalse(gate.try_commit(2))

    def test_progress_then_commit(self):
        gate = PrecommitGate(generation=2)
        gate.mark_progress()
        self.assertEqual(gate.policy, PrecommitPolicy.PROGRESS_CONFIRMED)
        self.assertTrue(gate.try_commit(2))

    def test_empty_hold_never_stalls(self):
        # An idle upstream with zero withheld bytes is the
        # transport's first-byte-timeout domain, not the gate's: the
        # watchdog signal is a no-op so slow first tokens stay
        # patient.
        gate = PrecommitGate(generation=9)
        self.assertFalse(gate.signal_stall(9))
        self.assertFalse(gate.is_stalled())
        self.assertEqual(gate.policy, PrecommitPolicy.HOLDING)

    def test_cancelled_watchdog_cannot_stall_a_rearmed_live_prefix(self):
        gate = PrecommitGate(generation=4)
        gate.append(b"first")
        gate.deadline = time.monotonic() - 1
        # Simulate fresh bytes arriving after the old timer started running.
        gate.append(b"second", grace_s=10)
        self.assertFalse(gate.signal_stall(4))
        self.assertFalse(gate.is_stalled())
        self.assertEqual(gate.snapshot(), b"firstsecond")

    def test_grace_default_is_positive_and_bounded(self):
        self.assertGreater(PRECOMMIT_HOLD_GRACE_S, 0)
        self.assertLessEqual(PRECOMMIT_HOLD_GRACE_S, 60)
        gate = PrecommitGate(generation=1)
        self.assertGreater(gate.deadline, time.monotonic())


if __name__ == "__main__":
    unittest.main()
