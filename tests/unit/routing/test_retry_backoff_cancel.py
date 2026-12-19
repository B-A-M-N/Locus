"""Track C: retry backoff cancellation + commit/replay safety at the coordinator.

Adversarial boundary tests for ``gateway/runtime/coordinator_retry.py``
and ``gateway/runtime/coordinator_attempt_execution.py``:

* disconnect-during-backoff: a client that goes away mid-backoff must abort
  the wait promptly (no full-delay worker hold) and settle ``cancelled``
  with exactly one upstream dispatch;
* pre-wait cancellation: an already-cancelled request never sleeps;
* control: an uncancelled retry still waits and proceeds;
* commit-vs-retry: a failed attempt observed after downstream output
  commitment is never replayed (exactly one dispatch, terminal ``failed``);
* no duplicated tool execution: a non-idempotent EXECUTED failure is never
  replayed even with provider retry support and remaining budget;
* uncertain outcomes are never replayed (exactly one dispatch, terminal
  ``uncertain``, every attempt accounted).
"""

from __future__ import annotations

import time
import unittest
from types import SimpleNamespace

from gateway.lifecycle import ExecutionOutcome
from gateway.providers.attempt_result import AttemptResult
from gateway.providers.base import ProviderError, ProviderErrorKind
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.runtime.coordinator_retry import RetryContext, authorize_retry
from gateway.transport import OutcomeEvidence


def _plan(request_id="lreq-track-c"):
    return RequestPlan(
        logical_request_id=request_id,
        generation=SimpleNamespace(accounting_service=None, config=None),
        route=SimpleNamespace(environment="test-env"),
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def _coord():
    return RequestCoordinator(handler=SimpleNamespace())


def _failure(status=503, evidence=OutcomeEvidence.EXECUTED,
             kind=ProviderErrorKind.UPSTREAM_OUTAGE):
    return AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="p1"),
        request=SimpleNamespace(kind="fake"),
        status=status,
        error=ProviderError(kind=kind, message="boom %d" % status,
                            status=status),
        evidence=evidence,
    )


def _success():
    return AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="p1"),
        request=SimpleNamespace(kind="fake"),
        status=200,
        body=b"{}",
        evidence=OutcomeEvidence.EXECUTED,
    )


def _run(plan, execute, **kwargs):
    kwargs.setdefault("adapter", SimpleNamespace(name="fake-adapter"))
    kwargs.setdefault("target", SimpleNamespace(provider="p1"))
    kwargs.setdefault("request", SimpleNamespace(kind="fake"))
    kwargs.setdefault("credential", SimpleNamespace(secret="s3cr3t"))
    kwargs.setdefault("max_attempts", 3)
    coord = _coord()
    resources = RequestResources()
    with resources:
        return coord.execute_logical_request(plan, resources,
                                             execute=execute, **kwargs)


def _retry_context(logical, cancel_check, retry_wait,
                   retry_deadline_s=None):
    return RetryContext(
        logical=logical,
        physical=SimpleNamespace(number=1),
        plan=SimpleNamespace(),
        current_reservation=None,
        recorded_entry=None,
        last_result=None,
        result=None,
        decision=None,
        retry_wait=retry_wait,
        cancel_check=cancel_check,
        admission=None,
        retry_deadline_s=retry_deadline_s,
        log_entry=None,
        terminal_override=None,
        authorize_retry_attempt=lambda *a: None,
        money_is_resolved=lambda *a: False,
        reenter_for_retry=lambda **k: None,
    )


def _fresh_logical():
    from gateway.lifecycle import LogicalRequest, RequestState
    logical = LogicalRequest(request_id="lreq-unit")
    logical.transition(RequestState.AUTHORIZED, "t")
    logical.transition(RequestState.ROUTED, "t")
    logical.pin_selection("r", "cred", "v1")
    logical.transition(RequestState.QUEUED, "t")
    logical.transition(RequestState.ADMITTED, "t")
    return logical


class DisconnectDuringBackoffTest(unittest.TestCase):
    def test_backoff_aborts_promptly_on_disconnect(self):
        logical = _fresh_logical()
        calls = []

        def cancel_check():
            calls.append(1)
            return len(calls) >= 3

        started = time.monotonic()
        transition = authorize_retry(_retry_context(
            logical, cancel_check, retry_wait=30.0))
        elapsed = time.monotonic() - started
        self.assertFalse(transition.continue_attempts)
        self.assertEqual(transition.outcome, "cancelled")
        self.assertIn("backoff", transition.reason)
        self.assertTrue(logical.cancellation_requested)
        # 30s of backoff must collapse to the poll slice, not the delay.
        self.assertLess(elapsed, 5.0)

    def test_already_cancelled_never_sleeps(self):
        logical = _fresh_logical()
        started = time.monotonic()
        transition = authorize_retry(_retry_context(
            logical, lambda: True, retry_wait=30.0))
        elapsed = time.monotonic() - started
        self.assertFalse(transition.continue_attempts)
        self.assertEqual(transition.outcome, "cancelled")
        self.assertLess(elapsed, 5.0)

    def test_uncancelled_retry_still_waits_and_proceeds(self):
        logical = _fresh_logical()
        observed = []
        started = time.monotonic()
        transition = authorize_retry(_retry_context(
            logical, lambda: False, retry_wait=0.15,
            retry_deadline_s=None))
        elapsed = time.monotonic() - started
        _ = observed
        self.assertTrue(transition.continue_attempts)
        self.assertGreaterEqual(elapsed, 0.14)

    def test_retry_wait_observed_fires_on_normal_wait(self):
        logical = _fresh_logical()
        seen = []
        transition = authorize_retry(RetryContext(
            logical=logical,
            physical=SimpleNamespace(number=1),
            plan=SimpleNamespace(),
            current_reservation=None,
            recorded_entry=None,
            last_result=None,
            result=None,
            decision=None,
            retry_wait=0.05,
            cancel_check=lambda: False,
            admission=None,
            retry_deadline_s=None,
            log_entry=None,
            terminal_override=None,
            authorize_retry_attempt=lambda *a: None,
            money_is_resolved=lambda *a: False,
            reenter_for_retry=lambda **k: None,
            retry_wait_observed=seen.append,
        ))
        self.assertTrue(transition.continue_attempts)
        self.assertEqual(len(seen), 1)
        self.assertGreaterEqual(seen[0], 0.0)


class CommitVsRetryTest(unittest.TestCase):
    def _flaky(self, dispatches, first):
        def execute(**kwargs):
            dispatches.append(1)
            if len(dispatches) == 1:
                return first
            return _success()
        return execute

    def test_committed_output_is_never_replayed(self):
        dispatches = []
        outcome = _run(
            _plan("lreq-committed"),
            self._flaky(dispatches, _failure()),
            idempotent=True,
            provider_supports_retry=True,
            retry_wait=0,
            output_committed=lambda: True,
        )
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "failed")
        self.assertEqual(len(outcome.attempt_ids), 1)

    def test_uncommitted_retry_still_proceeds(self):
        dispatches = []
        outcome = _run(
            _plan("lreq-retry-ok"),
            self._flaky(dispatches, _failure()),
            idempotent=True,
            provider_supports_retry=True,
            retry_wait=0,
            output_committed=lambda: False,
        )
        self.assertEqual(len(dispatches), 2)
        self.assertEqual(outcome.attempts, 2)
        self.assertEqual(outcome.status, "completed")
        self.assertEqual(len(outcome.attempt_ids), 2)

    def test_non_idempotent_executed_failure_never_replays_tool_work(self):
        # A provider execution carrying tool calls is non-idempotent:
        # an EXECUTED 500 must not dispatch a second attempt even with
        # provider retry support and remaining budget.
        dispatches = []
        outcome = _run(
            _plan("lreq-no-dup-tools"),
            self._flaky(dispatches, _failure()),
            idempotent=False,
            provider_supports_retry=True,
            retry_wait=0,
            output_committed=lambda: False,
        )
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "failed")

    def test_unknown_outcome_is_uncertain_never_replayed(self):
        dispatches = []
        outcome = _run(
            _plan("lreq-unknown"),
            self._flaky(dispatches,
                        _failure(status=0,
                                 evidence=OutcomeEvidence.UNKNOWN)),
            idempotent=True,
            provider_supports_retry=True,
            retry_wait=0,
            output_committed=lambda: False,
        )
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "uncertain")

    def test_cancel_during_backoff_settles_cancelled_with_one_hit(self):
        dispatches = []
        calls = []

        def cancel_check():
            calls.append(1)
            return len(calls) >= 2

        outcome = _run(
            _plan("lreq-cancel-backoff"),
            self._flaky(dispatches, _failure()),
            idempotent=True,
            provider_supports_retry=True,
            retry_wait=30.0,
            cancel_check=cancel_check,
            output_committed=lambda: False,
        )
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "cancelled")
        self.assertEqual(len(outcome.attempt_ids), 1)

    def test_proven_not_executed_may_retry(self):
        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            if len(dispatches) == 1:
                return _failure(status=0,
                                evidence=OutcomeEvidence.NOT_EXECUTED)
            return _success()

        outcome = _run(
            _plan("lreq-not-executed"),
            execute,
            idempotent=False,
            provider_supports_retry=False,
            retry_wait=0,
            output_committed=lambda: False,
        )
        self.assertEqual(len(dispatches), 2)
        self.assertEqual(outcome.status, "completed")


if __name__ == "__main__":
    unittest.main()
