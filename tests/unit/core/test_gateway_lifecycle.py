"""Focused unit tests for gateway.lifecycle (Phase 4a: request state machine).

Covers: RequestState membership/terminality, legal-transition enforcement,
exactly-once terminal recording, physical attempts under one logical request,
replay refusal after committed output, UNKNOWN outcome -> UNCERTAIN, pinned
route/credential selection with explicit fallback, cancellation propagation and
idempotent safety, concurrency of terminal recording, retry-safety policy, and
regression coverage for the pre-existing retryable_failure/retry_delay helpers.
"""

from __future__ import annotations

import random
import threading
import unittest
from unittest.mock import patch

from gateway.config import GatewayConfig
from gateway.lifecycle import (
    ExecutionOutcome,
    IllegalTransition,
    LifecycleError,
    LogicalRequest,
    RequestState,
    RetryDecision,
    SelectionPinned,
    TerminalAlreadyRecorded,
    retryable_failure,
    retry_delay,
)
from gateway.retries import (
    classify_request_kind,
    classify_request_size,
    kind_to_priority,
    max_retries_for_size,
)


def _config(**overrides) -> GatewayConfig:
    defaults = dict(log_enabled=False)
    defaults.update(overrides)
    return GatewayConfig(**defaults)


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


TERMINAL = {
    RequestState.COMPLETED,
    RequestState.REJECTED,
    RequestState.CANCELLED,
    RequestState.FAILED,
    RequestState.UNCERTAIN,
}
ALL_STATES = set(RequestState)


class TestRequestState(unittest.TestCase):
    def test_enum_has_exactly_required_members(self):
        self.assertEqual(
            {s.name for s in RequestState},
            {
                "RECEIVED", "AUTHORIZED", "ROUTED", "QUEUED", "ADMITTED",
                "DISPATCHED", "RESPONSE_STARTED", "COMPLETED", "REJECTED",
                "CANCELLED", "FAILED", "UNCERTAIN",
            },
        )

    def test_five_terminal_states(self):
        for state in TERMINAL:
            self.assertTrue(state.is_terminal, state.name)
        for state in ALL_STATES - TERMINAL:
            self.assertFalse(state.is_terminal, state.name)

    def test_terminal_states_have_empty_transition_sets(self):
        for state in TERMINAL:
            self.assertEqual(RequestState.legal_transitions[state], frozenset())


class TestStateMachine(unittest.TestCase):
    def test_happy_path_is_legal(self):
        req = LogicalRequest()
        path = [
            RequestState.AUTHORIZED, RequestState.ROUTED, RequestState.QUEUED,
            RequestState.ADMITTED, RequestState.DISPATCHED,
            RequestState.RESPONSE_STARTED, RequestState.COMPLETED,
        ]
        for target in path:
            req.transition(target, reason="test")
        self.assertIs(req.state, RequestState.COMPLETED)
        self.assertTrue(req.terminal_recorded)
        self.assertIs(req.terminal_state, RequestState.COMPLETED)

    def test_illegal_jump_received_to_completed(self):
        req = LogicalRequest()
        with self.assertRaises(IllegalTransition):
            req.transition(RequestState.COMPLETED, reason="shortcut")

    def test_cannot_leave_terminal_state(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="ok")
        req.transition(RequestState.REJECTED, reason="done")
        for target in RequestState:
            if target is RequestState.REJECTED:
                continue
            with self.assertRaises(IllegalTransition):
                req.transition(target, reason="leave terminal")

    def test_transitions_record_timestamp_and_reason(self):
        clock = FakeClock()
        req = LogicalRequest(clock=clock)
        req.transition(RequestState.AUTHORIZED, reason="auth ok")
        record = req.history[-1]
        self.assertEqual(record.reason, "auth ok")
        self.assertEqual(record.timestamp, 1000.0)
        self.assertIs(record.to_state, RequestState.AUTHORIZED)


class TestTerminalExactlyOnce(unittest.TestCase):
    def test_second_terminal_transition_raises_and_outcome_unchanged(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        req.transition(RequestState.DISPATCHED, reason="e")
        req.transition(RequestState.FAILED, reason="first terminal")
        self.assertIs(req.terminal_state, RequestState.FAILED)
        with self.assertRaises(TerminalAlreadyRecorded):
            req.transition(RequestState.COMPLETED, reason="second terminal")
        self.assertIs(req.terminal_state, RequestState.FAILED)
        self.assertEqual(
            len([h for h in req.history if h.to_state.is_terminal]), 1
        )


class TestPhysicalAttempts(unittest.TestCase):
    def test_retries_are_attempts_under_one_logical_request(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v7")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")

        for expected_number in (1, 2, 3):
            attempt = req.begin_attempt()
            self.assertEqual(attempt.number, expected_number)
            req.complete_attempt(attempt, status=502,
                                 outcome_category="upstream_5xx",
                                 execution_outcome=ExecutionOutcome.NOT_EXECUTED)
            if expected_number < 3:
                # stay in DISPATCHED between attempts: retry, not new lifecycle
                self.assertIs(req.state, RequestState.DISPATCHED)

        self.assertEqual(len(req.attempts), 3)
        req.transition(RequestState.RESPONSE_STARTED, reason="ok")
        req.transition(RequestState.COMPLETED, reason="done")
        # one logical id, one terminal outcome despite three physical tries
        self.assertEqual(len({a.number for a in req.attempts}), 3)
        self.assertEqual(len([h for h in req.history if h.to_state.is_terminal]), 1)

    def test_attempt_records_route_credential_and_outcome(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p2", "cred-9", "v3")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=429, outcome_category="rate_limited")
        self.assertEqual(attempt.route, "route://p2")
        self.assertEqual(attempt.credential_id, "cred-9")
        self.assertEqual(attempt.credential_version, "v3")
        self.assertEqual(attempt.status, 429)
        self.assertEqual(attempt.outcome_category, "rate_limited")
        self.assertFalse(attempt.replay)

    def test_begin_attempt_requires_admitted_or_dispatched(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v1")
        with self.assertRaises(IllegalTransition):
            req.begin_attempt()


class TestReplayRefusal(unittest.TestCase):
    def _dispatched_with_output(self) -> LogicalRequest:
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v1")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=200)
        req.transition(RequestState.RESPONSE_STARTED, reason="streaming")
        req.commit_output(reason="first byte to client")
        return req

    def test_new_attempt_refused_after_output_committed(self):
        req = self._dispatched_with_output()
        self.assertTrue(req.output_committed)
        with self.assertRaises(LifecycleError) as ctx:
            req.begin_attempt()
        self.assertIsInstance(ctx.exception, LifecycleError)
        # refusal is observable and the recorded state is unchanged
        self.assertIs(req.state, RequestState.RESPONSE_STARTED)
        self.assertEqual(len(req.attempts), 1)

    def test_authorized_replay_is_recorded_as_replay(self):
        req = self._dispatched_with_output()
        attempt = req.begin_attempt(replay_authorized=True)
        self.assertTrue(attempt.replay)
        self.assertEqual(attempt.number, 2)

    def test_unauthorized_replay_flag_is_not_enough(self):
        req = self._dispatched_with_output()
        with self.assertRaises(LifecycleError):
            req.begin_attempt(replay=False)


class TestUncertainOutcome(unittest.TestCase):
    def test_unknown_outcome_terminates_uncertain_and_not_replayed(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v1")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        attempt = req.begin_attempt()
        req.mark_transport_unknown(attempt, reason="connection reset mid-flight")
        self.assertIs(req.state, RequestState.UNCERTAIN)
        self.assertIs(req.terminal_state, RequestState.UNCERTAIN)
        self.assertIs(attempt.execution_outcome, ExecutionOutcome.UNKNOWN)
        # the request must NOT be replayed
        with self.assertRaises(TerminalAlreadyRecorded):
            req.begin_attempt()

    def test_unknown_outcome_is_not_treated_as_unexecuted(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v1")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        attempt = req.begin_attempt()
        attempt.execution_outcome = ExecutionOutcome.UNKNOWN
        decision = req.evaluate_retry(attempt, status=503, category="transport")
        self.assertEqual(decision.action, RetryDecision.UNCERTAIN_OUTCOME)


class TestPinnedSelection(unittest.TestCase):
    def _routed(self) -> LogicalRequest:
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://primary", "cred-A", "v1")
        return req

    def test_selection_stays_pinned_across_attempts(self):
        req = self._routed()
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        a1 = req.begin_attempt()
        req.complete_attempt(a1, status=500, outcome_category="upstream_5xx")
        a2 = req.begin_attempt()
        req.complete_attempt(a2, status=500, outcome_category="upstream_5xx")
        a3 = req.begin_attempt()
        self.assertEqual(
            {(a.route, a.credential_id, a.credential_version)
             for a in (a1, a2, a3)},
            {("route://primary", "cred-A", "v1")},
        )

    def test_unauthorized_change_refused(self):
        req = self._routed()
        with self.assertRaises(SelectionPinned):
            req.pin_selection("route://other", "cred-B", "v2")
        self.assertEqual(req.route, "route://primary")

    def test_authorized_fallback_allowed_and_recorded(self):
        req = self._routed()
        req.authorize_fallback(
            "route://fallback", "cred-B", "v2", reason="primary route exhausted"
        )
        self.assertEqual(req.route, "route://fallback")
        self.assertEqual(req.credential_id, "cred-B")
        self.assertEqual(req.credential_version, "v2")
        self.assertTrue(
            any("authorized-fallback" in h.reason for h in req.history)
        )

    def test_fallback_requires_reason(self):
        req = self._routed()
        with self.assertRaises(SelectionPinned):
            req.authorize_fallback("route://fallback", "cred-B", "v2", reason="")


class TestCancellation(unittest.TestCase):
    def _in_flight(self) -> tuple[LogicalRequest, object]:
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v1")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        attempt = req.begin_attempt()
        return req, attempt

    def test_cancel_marks_request_and_in_flight_attempt(self):
        req, attempt = self._in_flight()
        self.assertTrue(req.cancel(reason="client disconnected"))
        self.assertIs(req.state, RequestState.CANCELLED)
        self.assertIs(req.terminal_state, RequestState.CANCELLED)
        self.assertTrue(attempt.cancelled)
        self.assertFalse(attempt.open)

    def test_cancel_is_idempotent(self):
        req, _ = self._in_flight()
        self.assertTrue(req.cancel())
        self.assertFalse(req.cancel())
        self.assertIs(req.state, RequestState.CANCELLED)

    def test_cancel_after_terminal_does_not_corrupt_outcome(self):
        req, _ = self._in_flight()
        req.complete_attempt(req.attempts[0], status=200)
        req.transition(RequestState.RESPONSE_STARTED, reason="ok")
        req.transition(RequestState.COMPLETED, reason="done")
        self.assertIs(req.terminal_state, RequestState.COMPLETED)
        # late cancel: recorded, observable, but does not rewrite the outcome
        result = req.cancel(reason="late cancel")
        self.assertFalse(result)
        self.assertTrue(req.cancellation_requested)
        self.assertIs(req.terminal_state, RequestState.COMPLETED)
        self.assertIs(req.state, RequestState.COMPLETED)


class TestConcurrency(unittest.TestCase):
    def test_concurrent_terminal_transitions_record_exactly_one_outcome(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        req.transition(RequestState.DISPATCHED, reason="e")
        req.transition(RequestState.RESPONSE_STARTED, reason="f")

        barrier = threading.Barrier(12)
        winners: list[RequestState] = []
        losers: list[Exception] = []
        lock = threading.Lock()

        def worker(index: int) -> None:
            barrier.wait()
            try:
                state = req.transition(
                    RequestState.COMPLETED, reason=f"worker-{index}"
                )
                with lock:
                    winners.append(state)
            except LifecycleError as exc:
                with lock:
                    losers.append(exc)

        threads = [
            threading.Thread(target=worker, args=(i,)) for i in range(12)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(winners) + len(losers), 12)
        terminal_records = [
            h for h in req.history if h.to_state.is_terminal
        ]
        self.assertEqual(len(terminal_records), 1)
        self.assertIs(req.terminal_state, RequestState.COMPLETED)
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(losers), 11)

    def test_concurrent_cancel_and_terminal_are_consistent(self):
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        req.transition(RequestState.DISPATCHED, reason="e")

        barrier = threading.Barrier(10)
        outcomes: list[str] = []
        lock = threading.Lock()

        def worker(index: int) -> None:
            barrier.wait()
            if index % 2 == 0:
                try:
                    req.transition(RequestState.FAILED, reason="race")
                    with lock:
                        outcomes.append("failed")
                except LifecycleError:
                    with lock:
                        outcomes.append("failed-blocked")
            else:
                try:
                    req.cancel(reason="race-cancel")
                    with lock:
                        outcomes.append("cancelled")
                except LifecycleError:
                    with lock:
                        outcomes.append("cancel-blocked")

        threads = [
            threading.Thread(target=worker, args=(i,)) for i in range(10)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # exactly one terminal outcome survives
        terminal_records = [
            h for h in req.history if h.to_state.is_terminal
        ]
        self.assertEqual(len(terminal_records), 1)
        self.assertIn(req.terminal_state.name, {"FAILED", "CANCELLED"})
        self.assertEqual(req.state, req.terminal_state)


class TestRetrySafetyPolicy(unittest.TestCase):
    def _dispatched(self) -> LogicalRequest:
        req = LogicalRequest()
        req.transition(RequestState.AUTHORIZED, reason="a")
        req.transition(RequestState.ROUTED, reason="b")
        req.pin_selection("route://p1", "cred-1", "v1")
        req.transition(RequestState.QUEUED, reason="c")
        req.transition(RequestState.ADMITTED, reason="d")
        return req

    def test_transient_failure_allows_retry(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(
            attempt, idempotent=True, provider_supports_retry=True)
        self.assertEqual(decision.action, RetryDecision.RETRY_ALLOWED)
        self.assertTrue(decision.reason)

    def test_executed_failure_needs_explicit_request_and_provider_retry_support(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(attempt, idempotent=True)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)
        self.assertIn("does not declare retry support", decision.reason)

    def test_non_idempotent_operation_never_auto_retried(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(attempt, idempotent=False)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)
        self.assertIn("proven not to have executed", decision.reason)

    def test_non_idempotent_operation_retries_proven_not_sent(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(
            attempt, status=0, outcome_category="connection",
            execution_outcome=ExecutionOutcome.NOT_SENT)
        decision = req.evaluate_retry(attempt, idempotent=False)
        self.assertEqual(decision.action, RetryDecision.RETRY_ALLOWED)

    def test_non_idempotent_unknown_outcome_is_uncertain_even_in_legacy_mode(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(
            attempt, status=0, outcome_category="transport",
            execution_outcome=ExecutionOutcome.UNKNOWN)
        decision = req.evaluate_retry(
            attempt, idempotent=False, retry_unknown=True)
        self.assertEqual(decision.action, RetryDecision.UNCERTAIN_OUTCOME)

    def test_policy_never_refuses(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(attempt, policy="never")
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_provider_without_retry_support_refused(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(attempt, provider_supports_retry=False)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_attempt_budget_exhausted(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(attempt, max_attempts=1)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_non_transient_status_refused_via_existing_policy(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=400, outcome_category="bad_request")
        decision = req.evaluate_retry(
            attempt, idempotent=True, provider_supports_retry=True)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_edge_rejection_refused_via_existing_policy(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=403, outcome_category="edge_rejection")
        decision = req.evaluate_retry(attempt)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)

    def test_committed_output_refuses_retry(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=200)
        req.transition(RequestState.RESPONSE_STARTED, reason="ok")
        req.commit_output()
        attempt2 = req.begin_attempt(replay_authorized=True)
        req.complete_attempt(attempt2, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(attempt2)
        self.assertEqual(decision.action, RetryDecision.RETRY_REFUSED)
        self.assertIn("committed", decision.reason)

    def test_unknown_outcome_is_uncertain_not_retry(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.mark_transport_unknown(attempt)
        decision = req.evaluate_retry(attempt, status=503, category="transport")
        self.assertEqual(decision.action, RetryDecision.UNCERTAIN_OUTCOME)

    def test_retry_decision_is_not_a_bare_bool(self):
        req = self._dispatched()
        attempt = req.begin_attempt()
        req.complete_attempt(attempt, status=503, outcome_category="upstream_5xx")
        decision = req.evaluate_retry(
            attempt, idempotent=True, provider_supports_retry=True)
        with self.assertRaises(TypeError):
            bool(decision)
        self.assertTrue(decision.allowed)
        self.assertIsInstance(decision.action, str)


class TestExistingHelperRegressions(unittest.TestCase):
    """The pre-extracted helpers must keep their exact semantics."""

    def test_retryable_failure_existing_semantics(self):
        self.assertTrue(retryable_failure(429, "rate_limited"))
        self.assertTrue(retryable_failure(503, "upstream_5xx"))
        self.assertTrue(retryable_failure(0, "timeout"))
        self.assertTrue(retryable_failure(0, "tls"))
        self.assertTrue(retryable_failure(0, "connection"))
        self.assertTrue(retryable_failure(0, "transport"))
        self.assertTrue(retryable_failure(0, "provider_route_exhausted"))
        self.assertFalse(retryable_failure(403, "edge_rejection"))
        self.assertFalse(retryable_failure(302, "upstream_redirect_rejected"))
        self.assertFalse(retryable_failure(400, "bad_request"))

    def test_retry_delay_backoff_and_cap(self):
        config = _config(retry_base_seconds=1.0, retry_max_seconds=30.0,
                         retry_jitter=0.0)
        self.assertEqual(retry_delay(config, 0, None), 1.0)
        self.assertEqual(retry_delay(config, 1, None), 2.0)
        self.assertEqual(retry_delay(config, 2, None), 4.0)
        self.assertEqual(retry_delay(config, 10, None), 30.0)
        self.assertEqual(retry_delay(config, 0, "5"), 5.0)
        self.assertEqual(retry_delay(config, 0, "999"), 30.0)

    def test_retry_delay_jitter_stays_in_bounds(self):
        config = _config(retry_base_seconds=1.0, retry_max_seconds=30.0,
                         retry_jitter=0.1)
        random.seed(1234)
        for attempt in range(5):
            for _ in range(50):
                delay = retry_delay(config, attempt, None)
                base = config.retry_base_seconds * (2 ** attempt)
                self.assertGreaterEqual(delay, base * 0.9)
                self.assertLessEqual(delay, base * 1.1)

    def test_retries_helpers_unchanged(self):
        config = _config()
        self.assertEqual(classify_request_size(10, config), "small")
        self.assertEqual(classify_request_size(10 ** 9, config), "very-large")
        self.assertEqual(
            max_retries_for_size("small", config), config.max_retries_small
        )
        self.assertEqual(max_retries_for_size("large", config), 0)
        self.assertEqual(max_retries_for_size("very-large", config), 0)
        self.assertEqual(classify_request_kind(b"not json"), "unknown")
        self.assertEqual(classify_request_kind(b"{}", "p0"), "primary")
        self.assertEqual(kind_to_priority("primary"), 0)
        self.assertEqual(kind_to_priority("classifier"), 2)
        self.assertEqual(kind_to_priority("mystery"), 1)

    def test_muse_foreground_priority_uses_trusted_identity_not_model_name(self):
        import json
        from gateway.retries import classify_request_kind

        body = json.dumps({
            "model": "MiniMax-M3.1-Flash",
            "messages": [{"role": "user", "content": "inspect"}],
        }).encode()
        path = "/v1/chat/completions"

        self.assertEqual(classify_request_kind(
            body, path=path, method="POST",
            trusted_muse_foreground=True), "primary")
        self.assertEqual(classify_request_kind(
            body, path=path, method="POST",
            trusted_muse_foreground=False), "unknown")

        muse_named = json.dumps({
            "model": "muse-spark-1.3-contributor",
            "messages": [{"role": "user", "content": "inspect"}],
        }).encode()
        self.assertEqual(classify_request_kind(
            muse_named, path=path, method="POST",
            trusted_muse_foreground=False), "unknown")

    def test_allowlisted_foreground_does_not_prioritize_ancillary_routes(self):
        import json
        from gateway.retries import classify_request_kind

        body = json.dumps({"model": "MiniMax-M3.1-Flash"}).encode()
        self.assertEqual(classify_request_kind(
            body, "foreground", path="/v1/batches", method="POST",
            trusted_muse_foreground=True), "classifier")
        self.assertEqual(classify_request_kind(
            body, "foreground", path="/v1/models", method="GET",
            trusted_muse_foreground=True), "classifier")

    def test_large_retry_budgets_are_configurable_from_environment(self):
        with patch.dict("os.environ", {
            "FI_GW_MAX_RETRIES_LARGE": "1",
            "FI_GW_MAX_RETRIES_VERY_LARGE": "2",
        }, clear=True):
            config = GatewayConfig.from_env()
        self.assertEqual(config.max_retries_large, 1)
        self.assertEqual(config.max_retries_very_large, 2)


if __name__ == "__main__":
    unittest.main()
