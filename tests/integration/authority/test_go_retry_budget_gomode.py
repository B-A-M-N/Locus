"""Go-mode retries skip the Python physical retry-budget slot.

Go owns the physical retry budget for go-authoritative attempts
(enforced at re-admission via the sidecar in
``AdmissionHolder.reacquire``); the Python gate in
``coordinator_retry.authorize_retry`` must not double-gate them.
Logical quotas, retry-safety decisions, and spending reconciliation
are unaffected and still enforced in both modes.
"""
from __future__ import annotations

import unittest
from types import SimpleNamespace

from gateway.admission_shared import SharedAdmissionBudget
from gateway.config import GatewayConfig
from gateway.lifecycle import LogicalRequest, RequestState
from gateway.runtime.coordinator_retry import (
    RetryContext,
    authorize_retry,
)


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
    def __init__(self, budget: SharedAdmissionBudget):
        self.shared_budget = budget


class _ModeAdmission:
    """Admission double with a pinned capacity mode and slot spy."""

    def __init__(self, budget: SharedAdmissionBudget,
                 provider: str = "sick-provider",
                 capacity_mode: str = "python"):
        self.provider = provider
        self.capacity_mode = capacity_mode
        self._controller = _StubController(budget)
        self.budget = budget
        self.noted: list = []
        self.releases: list = []
        self.handoff_calls: list = []
        self.acquire_calls = 0
        orig_acquire = budget.acquire_retry_slot

        def _counting_acquire(p: str = "") -> bool:
            self.acquire_calls += 1
            return orig_acquire(p)

        # Spy without disturbing budget internals.
        budget.acquire_retry_slot = _counting_acquire  # type: ignore[method-assign]

    def controller(self):
        return self._controller

    def release(self, **kwargs) -> None:
        self.releases.append(kwargs)
        while self.noted:
            self.budget.release_retry_slot(self.noted.pop())

    def acquire_execution_for_retry(self, *, cancel_check=None,
                                    deadline_s=None):
        # Holder contract double: the execution handoff succeeds.
        self.handoff_calls.append((cancel_check, deadline_s))
        return None

    def note_retry_slot(self, provider: str) -> None:
        self.noted.append(provider or "")


def _fresh_logical(request_id="lreq-gomode") -> LogicalRequest:
    logical = LogicalRequest(request_id=request_id)
    logical.transition(RequestState.AUTHORIZED, "t")
    logical.transition(RequestState.ROUTED, "t")
    logical.pin_selection("r", "cred", "v1")
    logical.transition(RequestState.QUEUED, "t")
    logical.transition(RequestState.ADMITTED, "t")
    return logical


def _ctx(logical, admission, authorize="allow") -> RetryContext:
    if authorize == "allow":
        auth_fn = lambda *a: None  # noqa: E731
    elif authorize == "denied":
        auth_fn = lambda *a: "denied"  # noqa: E731
    else:  # pragma: no cover
        raise AssertionError(authorize)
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
        authorize_retry_attempt=auth_fn,
        money_is_resolved=lambda *a: False,
        reenter_for_retry=lambda **k: None,  # success: not abandoned
    )


def _provider_retries(budget, provider="sick-provider") -> int:
    return int(budget.retry_budget_status(provider)["provider_retries"])


class GoModeSkipsPhysicalSlotTest(unittest.TestCase):
    def test_go_mode_acquires_no_python_physical_slot(self):
        budget = _budget()
        admission = _ModeAdmission(budget, capacity_mode="go")
        before = _provider_retries(budget)
        transition = authorize_retry(
            _ctx(_fresh_logical("lreq-go-skip"), admission))
        self.assertTrue(transition.continue_attempts)
        self.assertEqual(admission.acquire_calls, 0)
        self.assertEqual(_provider_retries(budget), before)
        self.assertEqual(admission.noted, [])
        # The Go retry took the local execution handoff exactly once.
        self.assertEqual(len(admission.handoff_calls), 1)

    def test_python_mode_still_acquires_physical_slot(self):
        budget = _budget()
        admission = _ModeAdmission(budget, capacity_mode="python")
        transition = authorize_retry(
            _ctx(_fresh_logical("lreq-py-slot"), admission))
        self.assertTrue(transition.continue_attempts)
        self.assertEqual(admission.acquire_calls, 1)
        self.assertEqual(_provider_retries(budget), 1)
        self.assertEqual(admission.noted, ["sick-provider"])
        admission.release(transition=False)
        self.assertEqual(_provider_retries(budget), 0)

    def test_legacy_admission_without_mode_still_acquires(self):
        # An admission holder without capacity_mode (legacy path)
        # defaults to python behavior: byte-identical gating.
        budget = _budget()
        admission = _ModeAdmission(budget, capacity_mode="python")
        del admission.capacity_mode
        transition = authorize_retry(
            _ctx(_fresh_logical("lreq-legacy"), admission))
        self.assertTrue(transition.continue_attempts)
        self.assertEqual(admission.acquire_calls, 1)


class LogicalQuotaEnforcedInBothModesTest(unittest.TestCase):
    def _denied(self, capacity_mode, request_id):
        budget = _budget()
        admission = _ModeAdmission(budget, capacity_mode=capacity_mode)
        logical = _fresh_logical(request_id)
        # By retry time the attempt has dispatched, so FAILED is legal.
        logical.transition(RequestState.DISPATCHED, "t")
        transition = authorize_retry(
            _ctx(logical, admission, authorize="denied"))
        return budget, admission, transition

    def test_logical_quota_denied_in_go_mode(self):
        budget, admission, transition = self._denied("go", "lreq-go-deny")
        self.assertFalse(transition.continue_attempts)
        self.assertEqual(transition.outcome, "abandoned")
        # Denial happens before any physical slot could be taken.
        self.assertEqual(admission.acquire_calls, 0)
        self.assertEqual(_provider_retries(budget), 0)

    def test_logical_quota_denied_in_python_mode(self):
        budget, admission, transition = self._denied(
            "python", "lreq-py-deny")
        self.assertFalse(transition.continue_attempts)
        self.assertEqual(transition.outcome, "abandoned")
        self.assertEqual(admission.acquire_calls, 0)
        self.assertEqual(_provider_retries(budget), 0)


if __name__ == "__main__":
    unittest.main()
