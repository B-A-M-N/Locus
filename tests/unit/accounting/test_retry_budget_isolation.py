"""Track P1: bounded retry capacity (per-scope concurrent retry budget).

Adversarial regressions for the Envoy retry-budget pattern inside the
existing admission authority (``SharedAdmissionBudget`` +
``AdmissionHolder`` + ``coordinator_retry.authorize_retry``).

Upstream reference (studied, not vendored): Envoy
``config.cluster.v3.CircuitBreakers.Thresholds.RetryBudget``
(``budget_percent`` default 20% of active+pending requests,
``min_retry_concurrency`` default 3; Apache License 2.0,
https://github.com/envoyproxy/envoy/blob/main/LICENSE). Locus
implements the same documented contract independently: retries are
capped per scope at ``max(min_concurrency, percent of active
requests)`` for BOTH the gateway-wide and the per-provider scope, so
one target's retry storm can neither consume all execution capacity
nor starve unrelated providers.

Original (first) attempts never hold a budget slot and are never
gated by it; only retries are. Retries stay subject to physical
capacity, deadlines, cooldowns, cancellation, and the
never-retry-after-commit / never-retry-uncertain rules.
"""
from __future__ import annotations

import threading
import time
import unittest
from types import SimpleNamespace

from gateway.admission_shared import (
    RETRY_BUDGET_MIN_CONCURRENCY_DEFAULT,
    RETRY_BUDGET_PERCENT_DEFAULT,
    SharedAdmissionBudget,
)
from gateway.config import GatewayConfig
from gateway.lifecycle import ExecutionOutcome, RequestState
from gateway.providers.attempt_result import AttemptResult
from gateway.providers.base import ProviderError, ProviderErrorKind
from gateway.runtime.context import RequestPlan, RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.runtime.coordinator_admission import AdmissionHolder
from gateway.runtime.coordinator_retry import (
    RetryContext,
    authorize_retry,
)
from gateway.transport import OutcomeEvidence


# --------------------------------------------------------------------------
# doubles


def _config(**overrides) -> GatewayConfig:
    defaults = dict(
        log_enabled=False,
        max_concurrent_global=64,
        max_concurrent_per_client=64,
        max_concurrent_per_model=64,
    )
    defaults.update(overrides)
    return GatewayConfig(**defaults)


def _budget(**overrides) -> SharedAdmissionBudget:
    return SharedAdmissionBudget.from_config(_config(**overrides))


class _StubController:
    """Minimal controller double: real budget, inert ticket release."""

    def __init__(self, budget: SharedAdmissionBudget):
        self.shared_budget = budget
        self.releases = []

    def release(self, *args, **kwargs) -> None:
        self.releases.append((args, kwargs))

    def retry_readiness(self, *args, **kwargs):
        return {}


class _ExplodingBudget(SharedAdmissionBudget):
    """Budget double that fails the test if a retry slot is requested."""

    def acquire_retry_slot(self, provider: str = "") -> bool:  # noqa: D102
        raise AssertionError(
            "retry budget must not be consulted on this path")

    def release_retry_slot(self, provider: str = "") -> None:  # noqa: D102
        raise AssertionError(
            "retry budget must not be released on this path")


class _StubAdmission:
    """Admission double mirroring ``AdmissionHolder`` slot semantics."""

    def __init__(self, budget: SharedAdmissionBudget,
                 provider: str = "sick-provider"):
        self.provider = provider
        self._controller = _StubController(budget)
        # Present for the real ``_reenter_for_retry`` (it reads but
        # never otherwise uses this handle on the paths exercised).
        self._handler = SimpleNamespace()
        # Read by the real 429 pre-checks (``retry_readiness``); the
        # retry priority matches ``AdmissionHolder.RETRY_PRIORITY``.
        self.client = "storm-client"
        self.route_model = "m"
        self.RETRY_PRIORITY = 1
        self.budget = budget
        self.noted: list = []
        self.releases: list = []

    def controller(self):
        return self._controller

    def queue_wait_s(self) -> float:
        return 5.0

    def release(self, **kwargs) -> None:
        self.releases.append(kwargs)
        # Mirror the holder: the ticket release returns any held slot.
        while self.noted:
            self.budget.release_retry_slot(self.noted.pop())

    def reacquire(self, **kwargs):
        return object()

    def note_retry_slot(self, provider: str) -> None:
        self.noted.append(provider or "")


def _fresh_logical(request_id="lreq-budget"):
    from gateway.lifecycle import LogicalRequest
    logical = LogicalRequest(request_id=request_id)
    logical.transition(RequestState.AUTHORIZED, "t")
    logical.transition(RequestState.ROUTED, "t")
    logical.pin_selection("r", "cred", "v1")
    logical.transition(RequestState.QUEUED, "t")
    logical.transition(RequestState.ADMITTED, "t")
    return logical


def _retry_context(logical, admission, reenter_for_retry):
    return RetryContext(
        logical=logical,
        physical=SimpleNamespace(number=1),
        plan=SimpleNamespace(),
        current_reservation=SimpleNamespace(),
        recorded_entry=None,
        last_result=None,
        result=None,
        decision=None,
        retry_wait=0,
        cancel_check=lambda: False,
        admission=admission,
        retry_deadline_s=None,
        log_entry=None,
        terminal_override=None,
        authorize_retry_attempt=lambda *a: None,
        money_is_resolved=lambda *a: False,
        reenter_for_retry=reenter_for_retry,
    )


def _failure(status=503, evidence=OutcomeEvidence.EXECUTED,
             kind=ProviderErrorKind.UPSTREAM_OUTAGE):
    return AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="sick-provider"),
        request=SimpleNamespace(kind="fake"),
        status=status,
        error=ProviderError(kind=kind, message="boom %d" % status,
                            status=status),
        evidence=evidence,
    )


def _success():
    return AttemptResult(
        adapter_name="fake-adapter",
        target=SimpleNamespace(provider="sick-provider"),
        request=SimpleNamespace(kind="fake"),
        status=200,
        body=b"{}",
        evidence=OutcomeEvidence.EXECUTED,
    )


def _plan(request_id="lreq-budget-e2e"):
    return RequestPlan(
        logical_request_id=request_id,
        generation=SimpleNamespace(accounting_service=None, config=None),
        route=SimpleNamespace(environment="test-env"),
        principal=SimpleNamespace(name="client-a", permissions=()),
    )


def _run(plan, execute, budget, provider="sick-provider", **kwargs):
    kwargs.setdefault("adapter", SimpleNamespace(name="fake-adapter"))
    kwargs.setdefault("target", SimpleNamespace(provider=provider))
    kwargs.setdefault("request", SimpleNamespace(kind="fake"))
    kwargs.setdefault("credential", SimpleNamespace(secret="s3cr3t"))
    kwargs.setdefault("max_attempts", 5)
    kwargs.setdefault("admission", _StubAdmission(budget, provider))
    coord = RequestCoordinator(handler=SimpleNamespace())
    resources = RequestResources()
    with resources:
        return coord.execute_logical_request(plan, resources,
                                             execute=execute, **kwargs)


# --------------------------------------------------------------------------
# budget math and configuration


class RetryBudgetMathTest(unittest.TestCase):
    def test_envoy_parity_defaults(self):
        self.assertEqual(RETRY_BUDGET_PERCENT_DEFAULT, 20.0)
        self.assertEqual(RETRY_BUDGET_MIN_CONCURRENCY_DEFAULT, 3)
        self.assertEqual(_budget().retry_budget_limits(), (20.0, 3))

    def test_allowance_scales_with_active_requests(self):
        allow = SharedAdmissionBudget._retry_allowance
        self.assertEqual(allow(0, 20.0, 3), 3)
        self.assertEqual(allow(10, 20.0, 3), 3)  # trunc(2.0), floor wins
        self.assertEqual(allow(16, 20.0, 3), 3)  # trunc(3.2); GO-DISC-01
        self.assertEqual(allow(100, 20.0, 3), 20)
        self.assertEqual(allow(100, 0.0, 3), 3)  # floor always applies


# --------------------------------------------------------------------------
# concurrency bounds on the shared budget


class RetryBudgetConcurrencyTest(unittest.TestCase):
    def _hold(self, budget, provider, count):
        held = []
        for i in range(count):
            decision = budget.decide("storm-client-%d" % i,
                                     provider=provider, model="m")
            self.assertIsNotNone(decision.reservation)
            held.append(decision.reservation)
        return held

    def _release_all(self, budget, held):
        for reservation in held:
            budget.release(reservation)

    def test_minimum_floor_with_no_active_traffic(self):
        budget = _budget()
        granted = [budget.acquire_retry_slot("sick") for _ in range(5)]
        self.assertEqual(granted, [True, True, True, False, False])
        for _ in range(3):
            budget.release_retry_slot("sick")
        self.assertTrue(budget.acquire_retry_slot("sick"))
        budget.release_retry_slot("sick")
        self.assertEqual(budget.retry_budget_status("sick")["provider_retries"], 0)

    def test_concurrent_retries_capped_per_provider(self):
        budget = _budget()
        held = self._hold(budget, "sick", 10)
        try:
            # trunc(20% of 10 active) = 2 < floor 3: exactly 3 fit.
            granted = [budget.acquire_retry_slot("sick") for _ in range(6)]
            self.assertEqual(granted,
                             [True, True, True, False, False, False])
        finally:
            self._release_all(budget, held)
            for _ in range(3):
                budget.release_retry_slot("sick")

    def test_concurrent_acquire_race_never_over_admits(self):
        budget = _budget()
        held = self._hold(budget, "sick", 10)
        try:
            results = []
            barrier = threading.Barrier(9)
            lock = threading.Lock()

            def worker():
                barrier.wait()
                ok = budget.acquire_retry_slot("sick")
                with lock:
                    results.append(ok)
                barrier.wait()

            threads = [threading.Thread(target=worker) for _ in range(8)]
            for thread in threads:
                thread.start()
            barrier.wait()
            barrier.wait()
            for thread in threads:
                thread.join()
            self.assertEqual(sum(1 for ok in results if ok), 3)
            self.assertEqual(len(results), 8)
        finally:
            self._release_all(budget, held)
            for _ in range(3):
                budget.release_retry_slot("sick")
        self.assertEqual(budget.retry_budget_status("sick")["provider_retries"], 0)

    def test_multi_client_storm_shares_one_provider_cap(self):
        # Many clients hammering one target share a single per-provider
        # cap: the storm as a whole is bounded, not each client.
        budget = _budget()
        held = self._hold(budget, "sick", 10)
        try:
            granted = sum(
                1 for _ in range(20)
                if budget.acquire_retry_slot("sick"))
            self.assertEqual(granted, 3)
        finally:
            self._release_all(budget, held)
            for _ in range(3):
                budget.release_retry_slot("sick")

    def test_cross_provider_retry_independence(self):
        budget = _budget()
        held = self._hold(budget, "sick", 10)
        try:
            for _ in range(3):
                self.assertTrue(budget.acquire_retry_slot("sick"))
            self.assertFalse(budget.acquire_retry_slot("sick"))
            # The sick provider's storm never touches the healthy one.
            self.assertTrue(budget.acquire_retry_slot("healthy"))
            self.assertTrue(budget.acquire_retry_slot("healthy"))
            self.assertTrue(budget.acquire_retry_slot("healthy"))
            budget.release_retry_slot("healthy")
            budget.release_retry_slot("healthy")
            budget.release_retry_slot("healthy")
        finally:
            self._release_all(budget, held)
            for _ in range(3):
                budget.release_retry_slot("sick")
        self.assertTrue(budget.acquire_retry_slot("healthy"))
        budget.release_retry_slot("healthy")

    def test_no_gateway_aggregate_cap_across_providers(self):
        budget = _budget()
        # Retry allowances compose per provider: independent scopes do
        # not share one gateway-wide retry allowance, so a storm on
        # one provider can never consume another provider's retries.
        for provider in ("p1", "p2", "p3", "p4"):
            for _ in range(3):
                self.assertTrue(budget.acquire_retry_slot(provider))
        for provider in ("p1", "p2", "p3", "p4"):
            self.assertFalse(budget.acquire_retry_slot(provider))
            for _ in range(3):
                budget.release_retry_slot(provider)

    def test_original_attempts_are_never_gated_by_retry_budget(self):
        budget = _budget()
        held = self._hold(budget, "sick", 4)
        try:
            for _ in range(3):
                self.assertTrue(budget.acquire_retry_slot("sick"))
            self.assertFalse(budget.acquire_retry_slot("sick"))
            # Fresh traffic still admits while the retry budget is full.
            decision = budget.decide("fresh-client", provider="sick",
                                     model="m")
            self.assertIsNotNone(decision.reservation)
            budget.release(decision.reservation)
        finally:
            self._release_all(budget, held)
            for _ in range(3):
                budget.release_retry_slot("sick")

    def test_release_recovers_capacity_and_reports_anomalies(self):
        budget = _budget()
        before = budget.accounting_anomalies
        budget.release_retry_slot("ghost-provider")
        self.assertEqual(budget.accounting_anomalies, before + 1)
        self.assertTrue(budget.acquire_retry_slot("sick"))
        budget.release_retry_slot("sick")
        self.assertTrue(budget.acquire_retry_slot("sick"))
        budget.release_retry_slot("sick")
        status = budget.retry_budget_status("sick")
        self.assertEqual(status["provider_retries"], 0)
        self.assertEqual(status["gateway_retries"], 0)

    def test_with_policy_views_share_retry_state(self):
        budget = _budget()
        view = budget.with_policy(_config())
        self.assertTrue(view.acquire_retry_slot("sick"))
        self.assertEqual(
            budget.retry_budget_status("sick")["provider_retries"], 1)
        # Two more fit through the originating view (floor of 3);
        # the fourth is denied from either view.
        self.assertTrue(budget.acquire_retry_slot("sick"))
        self.assertTrue(budget.acquire_retry_slot("sick"))
        self.assertFalse(budget.acquire_retry_slot("sick"))
        self.assertFalse(view.acquire_retry_slot("sick"))
        for _ in range(3):
            budget.release_retry_slot("sick")
        self.assertEqual(
            view.retry_budget_status("sick")["provider_retries"], 0)


# --------------------------------------------------------------------------
# holder slot lifecycle


class HolderRetrySlotTest(unittest.TestCase):
    def _holder(self, budget):
        controller = _StubController(budget)
        handler = SimpleNamespace(_ctl=lambda: controller)
        holder = AdmissionHolder(handler, client="c", route_model="m",
                                 priority=0)
        holder.provider = "sick"
        holder.attach(SimpleNamespace())
        return holder

    def test_release_returns_held_slot(self):
        budget = _budget()
        holder = self._holder(budget)
        self.assertTrue(budget.acquire_retry_slot("sick"))
        holder.note_retry_slot("sick")
        holder.release()
        self.assertEqual(
            budget.retry_budget_status("sick")["provider_retries"], 0)

    def test_close_logical_returns_held_slot(self):
        budget = _budget()
        holder = self._holder(budget)
        self.assertTrue(budget.acquire_retry_slot("sick"))
        holder.note_retry_slot("sick")
        holder.close_logical()
        self.assertEqual(
            budget.retry_budget_status("sick")["provider_retries"], 0)

    def test_release_is_exactly_once_for_slots(self):
        budget = _budget()
        holder = self._holder(budget)
        anomalies = budget.accounting_anomalies
        self.assertTrue(budget.acquire_retry_slot("sick"))
        holder.note_retry_slot("sick")
        holder.release()
        holder.close_logical()
        self.assertEqual(budget.accounting_anomalies, anomalies)
        self.assertEqual(
            budget.retry_budget_status("sick")["provider_retries"], 0)

    def test_original_attempt_holds_no_slot(self):
        budget = _budget()
        holder = self._holder(budget)
        holder.release()
        self.assertEqual(budget.accounting_anomalies, 0)
        self.assertEqual(
            budget.retry_budget_status("sick")["provider_retries"], 0)


# --------------------------------------------------------------------------
# authorize_retry gate


class AuthorizeRetryBudgetGateTest(unittest.TestCase):
    def test_retry_denied_when_budget_exhausted(self):
        budget = _budget()
        for _ in range(3):
            self.assertTrue(budget.acquire_retry_slot("sick-provider"))
        logical = _fresh_logical()
        admission = _StubAdmission(budget)
        transition = authorize_retry(_retry_context(
            logical, admission, reenter_for_retry=lambda **k: None))
        self.assertFalse(transition.continue_attempts)
        self.assertEqual(transition.outcome, "abandoned")
        self.assertIn("GATEWAY_RETRY_BUDGET_EXHAUSTED", transition.reason)
        self.assertIn("retry_budget_exhausted", transition.reason)
        # The just-admitted ticket is unwound without blocking, and no
        # budget slot is held afterwards.
        self.assertEqual(len(admission.releases), 1)
        self.assertEqual(admission.releases[0].get("transition"), False)
        self.assertEqual(admission.noted, [])
        self.assertEqual(
            budget.retry_budget_status("sick-provider")["provider_retries"],
            3)
        for _ in range(3):
            budget.release_retry_slot("sick-provider")

    def test_retry_granted_when_budget_available(self):
        budget = _budget()
        logical = _fresh_logical()
        admission = _StubAdmission(budget)
        transition = authorize_retry(_retry_context(
            logical, admission, reenter_for_retry=lambda **k: None))
        self.assertTrue(transition.continue_attempts)
        self.assertEqual(admission.noted, ["sick-provider"])
        self.assertEqual(
            budget.retry_budget_status("sick-provider")["provider_retries"],
            1)

    def test_legacy_path_without_shared_budget_is_unchanged(self):
        logical = _fresh_logical()
        admission = _StubAdmission(_budget())
        admission._controller.shared_budget = None
        transition = authorize_retry(_retry_context(
            logical, admission, reenter_for_retry=lambda **k: None))
        self.assertTrue(transition.continue_attempts)

    def test_fail_closed_on_budget_error(self):
        budget = _budget()
        logical = _fresh_logical()
        admission = _StubAdmission(budget)
        broken = SimpleNamespace(
            acquire_retry_slot=lambda provider="": 1 / 0,
            release_retry_slot=lambda provider="": None)
        admission._controller.shared_budget = broken
        transition = authorize_retry(_retry_context(
            logical, admission, reenter_for_retry=lambda **k: None))
        self.assertFalse(transition.continue_attempts)
        self.assertEqual(transition.outcome, "abandoned")
        self.assertIn("GATEWAY_RETRY_BUDGET_EXHAUSTED", transition.reason)

    def test_deadline_abandon_holds_no_slot(self):
        budget = _budget()
        logical = _fresh_logical()
        admission = _StubAdmission(budget)
        transition = authorize_retry(_retry_context(
            logical, admission,
            reenter_for_retry=lambda **k: ("abandoned", "deadline gone")))
        self.assertFalse(transition.continue_attempts)
        self.assertEqual(
            budget.retry_budget_status("sick-provider")["provider_retries"],
            0)
        self.assertEqual(admission.noted, [])


# --------------------------------------------------------------------------
# coordinator behavior under storm pressure


class CoordinatorStormTest(unittest.TestCase):
    def test_sustained_503_storm_abandons_under_budget_pressure(self):
        budget = _budget()
        for _ in range(3):
            budget.acquire_retry_slot("sick-provider")
        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            return _failure(status=503)

        outcome = _run(_plan("lreq-storm-503"), execute, budget,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=0)
        self.assertEqual(len(dispatches), 1)
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "abandoned")
        self.assertIn("GATEWAY_RETRY_BUDGET_EXHAUSTED", outcome.reason)
        for _ in range(3):
            budget.release_retry_slot("sick-provider")

    def test_sustained_429_storm_abandons_under_budget_pressure(self):
        budget = _budget()
        for _ in range(3):
            budget.acquire_retry_slot("sick-provider")
        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            return _failure(status=429)

        outcome = _run(_plan("lreq-storm-429"), execute, budget,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=0)
        self.assertEqual(len(dispatches), 1)
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "abandoned")
        self.assertIn("GATEWAY_RETRY_BUDGET_EXHAUSTED", outcome.reason)
        for _ in range(3):
            budget.release_retry_slot("sick-provider")

    def test_control_retries_proceed_with_budget_available(self):
        budget = _budget()
        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            return _failure(status=503)

        outcome = _run(_plan("lreq-control"), execute, budget,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=0)
        self.assertEqual(len(dispatches), 5)
        self.assertEqual(outcome.attempts, 5)

    def test_healthy_traffic_progresses_during_sick_storm(self):
        budget = _budget()
        for _ in range(3):
            budget.acquire_retry_slot("sick-provider")
        calls = []

        def execute(**kwargs):
            calls.append(1)
            if len(calls) == 1:
                return _failure(status=503)
            return _success()

        outcome = _run(_plan("lreq-healthy"), execute, budget,
                       provider="healthy-provider",
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=0)
        self.assertEqual(outcome.status, "completed")
        self.assertEqual(outcome.attempts, 2)
        self.assertFalse(budget.acquire_retry_slot("sick-provider"))
        for _ in range(3):
            budget.release_retry_slot("sick-provider")

    def test_uncertain_dispatch_never_touches_budget(self):
        budget = _ExplodingBudget.from_config(_config())
        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            return _failure(status=0, evidence=OutcomeEvidence.UNKNOWN)

        outcome = _run(_plan("lreq-uncertain"), execute, budget,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=0)
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "uncertain")

    def test_committed_sse_then_failure_never_retries(self):
        budget = _ExplodingBudget.from_config(_config())
        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            return _failure(status=503)

        outcome = _run(_plan("lreq-committed"), execute, budget,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=0, output_committed=lambda: True)
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(outcome.status, "failed")

    def test_disconnect_during_backoff_settles_cancelled_clean(self):
        budget = _budget()
        calls = []

        def cancel_check():
            calls.append(1)
            return len(calls) >= 2

        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            return _failure(status=503)

        outcome = _run(_plan("lreq-cancel"), execute, budget,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=30.0, cancel_check=cancel_check)
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.status, "cancelled")
        status = budget.retry_budget_status("sick-provider")
        self.assertEqual(status["provider_retries"], 0)
        self.assertEqual(status["gateway_retries"], 0)

    def test_deadline_during_retry_admission_abandons_without_slot(self):
        budget = _budget()
        dispatches = []

        def execute(**kwargs):
            dispatches.append(1)
            return _failure(status=503)

        started = time.monotonic()
        outcome = _run(_plan("lreq-deadline"), execute, budget,
                       idempotent=True, provider_supports_retry=True,
                       retry_wait=30.0, retry_total_seconds=0.2)
        elapsed = time.monotonic() - started
        self.assertEqual(dispatches, [1])
        self.assertEqual(outcome.status, "abandoned")
        self.assertIn("GATEWAY_RETRY_BUDGET_EXHAUSTED", outcome.reason)
        status = budget.retry_budget_status("sick-provider")
        self.assertEqual(status["provider_retries"], 0)
        self.assertEqual(status["gateway_retries"], 0)
        self.assertLess(elapsed, 10.0)


if __name__ == "__main__":
    unittest.main()
