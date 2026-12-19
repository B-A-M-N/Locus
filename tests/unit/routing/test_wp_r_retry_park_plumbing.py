"""Regression test for the retry-park context plumbing.

WP-R made the retry worker transition's ingress park cancellation- and
deadline-aware inside ``gateway/runtime/server.py``, but the live retry
path did not pass either bound: ``AdmissionHolder.release`` called the
server hook with no arguments, so the park fell back to the handler's
disconnect probe and had no explicit retry deadline.

This test pins the plumbing itself: the retry caller
(``coordinator_retry_admission``) must forward its own ``cancel_check`` and
``retry_deadline_s`` into ``admission.release(...)``, and
``AdmissionHolder.release`` must forward them to the server's transition
hook.  Without the plumbing the park cannot observe either bound on the
live path.

Failing-first: against the pre-plumbing code the captured hook arguments
carry neither bound.
"""
from __future__ import annotations

import os
import sys
import unittest

_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if _REPO not in sys.path:
    sys.path.insert(0, _REPO)

from gateway.runtime.coordinator_admission import AdmissionHolder


class _StubController:
    """Controller whose release() succeeds."""

    def __init__(self):
        self.released = []

    def release(self, client, priority, route_model, cancelled=False,
                ticket=None):
        self.released.append((client, priority, route_model, cancelled))
        return True


class _RecordingHandler:
    """Handler whose transition hook records the kwargs it received."""

    def __init__(self):
        self.calls = []
        self._controller = _StubController()

    def _ctl(self):
        return self._controller

    def _on_admission_released(self, **kwargs):
        self.calls.append(kwargs)


class RetryParkContextPlumbingTest(unittest.TestCase):
    """The retry park's cancellation and deadline bounds must be plumbed."""

    def _holder(self):
        handler = _RecordingHandler()
        holder = AdmissionHolder(handler, client="c1", route_model="m",
                                 priority=1)
        holder.attach(object())
        return handler, holder

    def test_release_forwards_cancel_and_deadline_to_transition_hook(self):
        """Concern B must receive the retry caller's bounds.

        Pre-plumbing, ``release_hook()`` was called with no arguments, so
        the park could observe neither the cancellation signal nor the
        retry deadline.
        """
        handler, holder = self._holder()

        def cancel():
            return False

        deadline = 1234.5

        holder.release(cancel_check=cancel, retry_deadline_s=deadline)

        self.assertEqual(len(handler.calls), 1,
                         "the retry transition hook was not invoked")
        kwargs = handler.calls[0]
        self.assertIs(kwargs.get("cancel_check"), cancel,
                      "the cancellation probe was not forwarded to the park")
        self.assertEqual(kwargs.get("retry_deadline_s"), deadline,
                         "the retry deadline was not forwarded to the park")

    def test_final_settlement_does_not_run_the_transition(self):
        """transition=False must not park, so it runs no transition."""
        handler, holder = self._holder()

        holder.release(transition=False, cancel_check=lambda: False,
                       retry_deadline_s=1.0)

        self.assertEqual(handler.calls, [],
                         "final settlement must never run the retry park")

    def test_no_argument_hook_still_works(self):
        """A handler may define a no-argument transition hook.

        The hook is duck-typed, so a no-argument hook must keep working:
        the release path must not raise a TypeError trying to pass the
        park bounds to it.
        """
        handler = _RecordingHandler()
        holder = AdmissionHolder(handler, client="c1", route_model="m",
                                 priority=1)
        holder.attach(object())

        calls = []
        handler._on_admission_released = lambda: calls.append(1)

        holder.release(cancel_check=lambda: False, retry_deadline_s=1.0)

        self.assertEqual(calls, [1],
                         "a no-argument transition hook must still run")

    def test_retry_caller_forwards_bounds_into_release(self):
        """The retry caller must pass its bounds into admission.release().

        ``coordinator_retry_admission`` owns both the cancellation signal and
        the retry deadline; if it does not pass them, the park on the
        live path is unbounded by both.
        """
        import inspect

        from gateway.runtime import coordinator_retry_admission

        source = inspect.getsource(coordinator_retry_admission.reenter_for_retry)
        self.assertIn(
            "admission.release(",
            source,
            "the retry admission owner does not release the ticket")
        self.assertIn(
            "cancel_check=cancel_check,",
            source,
            "the retry caller does not forward the cancellation probe "
            "into admission.release()")
        self.assertIn(
            "retry_deadline_s=retry_deadline_s,",
            source,
            "the retry caller does not forward the retry deadline "
            "into admission.release()")


if __name__ == "__main__":
    unittest.main()
