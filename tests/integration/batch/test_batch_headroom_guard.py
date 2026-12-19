"""Regression: ForegroundHeadroomGuard honors the shared gateway-wide budget.

The guard is wired to ONE environment controller, but the capacity it
protects is gateway-wide when controllers share a budget. A sibling
environment saturating the budget must refuse batch submission fast
(without burning the probe timeout); the wired controller's local
counter alone cannot decide that.
"""
from __future__ import annotations

import threading
import time

import pytest

from gateway.admission_controller import AdmissionController
from gateway.admission_shared import SharedAdmissionBudget
from gateway.batch.headroom import ForegroundHeadroomGuard
from gateway.batch.native_common import (
    BatchHeadroomNotConfigured,
    BatchHeadroomUnavailable,
)
from gateway.config import GatewayConfig


def _config(**overrides) -> GatewayConfig:
    defaults = dict(
        log_enabled=False,
        max_concurrent_global=2,
        max_concurrent_per_client=8,
        max_concurrent_per_model=8,
    )
    defaults.update(overrides)
    return GatewayConfig(**defaults)


def _controllers(capacity=2, **overrides):
    config = _config(max_concurrent_global=capacity, **overrides)
    budget = SharedAdmissionBudget.from_config(config)
    first = AdmissionController(config, shared_budget=budget, account="env-a")
    second = AdmissionController(config, shared_budget=budget, account="env-b")
    return config, budget, first, second


def _admit(controller, client, **kwargs):
    params = dict(priority=1, timeout=5.0, model="m")
    params.update(kwargs)
    ticket = controller.request_admission(client, **params)
    assert ticket is not None and ticket.is_set()
    return ticket


def test_shared_budget_saturation_on_sibling_refuses_fast():
    """Saturation via a sibling controller refuses without probe delay."""
    _config_obj, budget, guarded, sibling = _controllers(capacity=2)
    held = [_admit(sibling, f"sib-{i}") for i in range(2)]
    assert budget.gateway_active == 2
    # The wired controller is locally idle: a local-only check would pass.
    assert guarded._active_count == 0
    guard = ForegroundHeadroomGuard(
        guarded, reserve=1, enabled=True, probe_timeout=5.0)
    started = time.monotonic()
    try:
        with pytest.raises(BatchHeadroomUnavailable):
            guard.check()
    finally:
        elapsed = time.monotonic() - started
        for i, ticket in enumerate(held):
            sibling.release(f"sib-{i}", 1, "m", ticket=ticket)
    # Fast pre-check refusal, not a 5s probe timeout.
    assert elapsed < 2.5
    assert budget.gateway_active == 0


def test_threshold_boundary_probes_instead_of_refusing():
    """Boundary: foreground probe passes, background handoff is refused.

    active == capacity - reserve leaves exactly the reserve free: a
    priority-0 foreground probe proves the slot and releases it, while
    a background ``acquire()`` at the same instant would consume the
    reserve, so the post-acquisition gate refuses and hands the
    reservation straight back. A real foreground request still proceeds.
    """
    _config_obj, budget, guarded, _sibling = _controllers(capacity=2)
    ticket = _admit(guarded, "c1")
    try:
        guard = ForegroundHeadroomGuard(
            guarded, reserve=1, enabled=True, probe_timeout=2.0)
        guard.check()  # 1 active of 2 with reserve 1: probe passes, releases.
        assert budget.gateway_active == 1
        assert guarded._active_count == 1
        with pytest.raises(BatchHeadroomUnavailable):
            guard.acquire()  # background handoff would take the reserve
        assert budget.gateway_active == 1
        assert guarded._active_count == 1
        fg = guarded.request_admission(
            "fg-client", priority=0, timeout=2.0, model="")
        assert fg is not None
        assert guarded.wait_for_admission(fg, timeout=2.0)
        try:
            assert budget.gateway_active == 2
        finally:
            guarded.release("fg-client", 0, "", ticket=fg)
        assert budget.gateway_active == 1
        assert guarded._accounting_anomalies == 0
    finally:
        guarded.release("c1", 1, "m", ticket=ticket)


def test_guard_check_balances_counters_and_leaves_no_queue():
    """A passing probe holds nothing: no leak, no anomaly, no queue entry."""
    _config_obj, budget, guarded, _sibling = _controllers(capacity=4)
    guard = ForegroundHeadroomGuard(
        guarded, reserve=1, enabled=True, probe_timeout=2.0)
    guard.check()
    assert budget.gateway_active == 0
    assert guarded._active_count == 0
    assert len(guarded._queue) == 0
    assert guarded._client_queued.get(guard.probe_client, 0) == 0
    assert guarded._accounting_anomalies == 0
    assert budget.accounting_anomalies == 0


def test_concurrent_checks_are_serialized_and_balanced():
    """Concurrent submissions decide one at a time and leak nothing."""
    _config_obj, budget, guarded, _sibling = _controllers(capacity=8)
    guard = ForegroundHeadroomGuard(
        guarded, reserve=2, enabled=True, probe_timeout=2.0)
    errors = []

    def _worker():
        try:
            for _ in range(5):
                guard.check()
        except Exception as exc:  # pragma: no cover - must not happen
            errors.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not errors
    assert budget.gateway_active == 0
    assert guarded._active_count == 0
    assert len(guarded._queue) == 0
    assert guarded._accounting_anomalies == 0
    assert budget.accounting_anomalies == 0


class _FaultyWaitController(AdmissionController):
    """request_admission succeeds but the wait itself faults."""

    def wait_for_admission(self, entry, timeout=None, cancel_check=None,
                           result_diagnostic=None):
        raise RuntimeError("simulated wait fault")


def test_wait_fault_settles_ticket_and_fails_closed():
    """A faulted probe wait withdraws the ticket: no leak, typed refusal."""
    config = _config(max_concurrent_global=4)
    controller = _FaultyWaitController(config)
    guard = ForegroundHeadroomGuard(
        controller, reserve=1, enabled=True, probe_timeout=2.0)
    with pytest.raises(BatchHeadroomUnavailable):
        guard.check()
    assert controller._active_count == 0
    assert len(controller._queue) == 0
    assert controller._client_queued.get(guard.probe_client, 0) == 0
    assert controller._accounting_anomalies == 0
    controller.close()


def test_disabled_guard_is_noop_and_missing_controller_fails_closed():
    ForegroundHeadroomGuard(None, enabled=False).check()
    with pytest.raises(BatchHeadroomNotConfigured):
        ForegroundHeadroomGuard(None, enabled=True).check()


def test_acquire_returns_none_when_disabled():
    from gateway.batch.headroom import HeadroomPermit
    guard = ForegroundHeadroomGuard(None, enabled=False)
    assert guard.acquire() is None
    assert guard.acquire(object()) is None


def test_acquire_without_controller_fails_closed():
    guard = ForegroundHeadroomGuard(None, enabled=True)
    with pytest.raises(BatchHeadroomNotConfigured):
        guard.acquire()


def test_acquire_holds_slot_until_release():
    """The permit occupies a real admission slot across the handoff gap."""
    from gateway.batch.headroom import HeadroomPermit
    _config_obj, budget, guarded, _sibling = _controllers(capacity=4)
    guard = ForegroundHeadroomGuard(
        guarded, reserve=1, enabled=True, probe_timeout=2.0)
    permit = guard.acquire()
    assert isinstance(permit, HeadroomPermit)
    assert not permit.released
    try:
        # Held, not released: the slot is occupied for the whole handoff.
        assert budget.gateway_active == 1
        assert guarded._active_count == 1
        # The permit is the background submission's OWN reservation at
        # background priority -- never a priority-0 ticket occupying the
        # foreground slot the reserve protects.
        assert permit.ticket._priority == 2
    finally:
        permit.release()
    assert permit.released
    assert budget.gateway_active == 0
    assert guarded._active_count == 0
    assert len(guarded._queue) == 0
    assert guarded._accounting_anomalies == 0
    assert budget.accounting_anomalies == 0


def test_submit_priority_must_be_background():
    """submit_priority is validated; foreground (0) is refused."""
    _config_obj, _budget, guarded, _sibling = _controllers(capacity=4)
    with pytest.raises(ValueError):
        ForegroundHeadroomGuard(guarded, enabled=True, submit_priority=0)
    with pytest.raises(ValueError):
        ForegroundHeadroomGuard(guarded, enabled=True, submit_priority=-1)
    with pytest.raises(ValueError):
        ForegroundHeadroomGuard(guarded, enabled=True, submit_priority=True)
    guard = ForegroundHeadroomGuard(
        guarded, enabled=True, submit_priority=2, probe_timeout=2.0)
    permit = guard.acquire()
    assert permit is not None
    assert permit.ticket._priority == 2
    permit.release()
    assert guarded._accounting_anomalies == 0


def test_permit_release_is_idempotent_and_never_raises():
    """Double release touches capacity exactly once (no anomaly)."""
    _config_obj, budget, guarded, _sibling = _controllers(capacity=4)
    guard = ForegroundHeadroomGuard(
        guarded, reserve=1, enabled=True, probe_timeout=2.0)
    permit = guard.acquire()
    assert permit is not None
    permit.release()
    permit.release()  # must not double-release into the authority
    permit.close()  # alias, also safe
    assert permit.released
    assert budget.gateway_active == 0
    assert guarded._active_count == 0
    assert guarded._accounting_anomalies == 0
    assert budget.accounting_anomalies == 0
    with permit:  # context-manager exit on a released permit is safe
        pass


def test_permit_release_failure_surfaces_and_stays_unreleased():
    """A failed release raises and leaves the permit unreleased.

    The permit never reports success while capacity may still be
    occupied: ``released`` stays False so the caller can retry, and no
    second controller call is hidden.
    """
    from gateway.batch.headroom import HeadroomPermit

    class _ReleaseFaultController(AdmissionController):
        def release(self, *args, **kwargs):
            raise RuntimeError("simulated release fault")

    config = _config(max_concurrent_global=4)
    real = AdmissionController(config)
    guard = ForegroundHeadroomGuard(
        real, reserve=1, enabled=True, probe_timeout=2.0)
    permit = guard.acquire()
    assert permit is not None
    assert real._active_count == 1
    # Swap in a faulting release path underneath the held ticket.
    permit._controller = _ReleaseFaultController(config)
    with pytest.raises(RuntimeError):
        permit.release()
    assert not permit.released
    # Capacity is still occupied: the failed release changed nothing.
    assert real._active_count == 1
    # Retry against the working authority succeeds exactly once.
    permit._controller = real
    permit.release()
    assert permit.released
    assert real._active_count == 0
    assert real._accounting_anomalies == 0
    real.close()


def test_permit_handoff_spans_check_then_submit_gap():
    """While a permit is held, a second contender cannot take the reserve.

    Two SEPARATE guard instances (separate locks) share one controller
    with capacity 3 / reserve 1 and one background slot held: the first
    acquire occupies the last sub-reserve slot, so the second acquire
    is refused by the post-acquisition gate (its reservation is handed
    straight back) instead of observing a stale instant and submitting.
    """
    _config_obj, budget, guarded, _sibling = _controllers(capacity=3)
    held_bg = _admit(guarded, "bg-client")
    assert budget.gateway_active == 1
    first = ForegroundHeadroomGuard(
        guarded, reserve=1, enabled=True, probe_timeout=2.0)
    second = ForegroundHeadroomGuard(
        guarded, reserve=1, enabled=True, probe_timeout=2.0)
    permit = first.acquire()
    assert permit is not None
    try:
        assert budget.gateway_active == 2  # last sub-reserve slot held
        started = time.monotonic()
        with pytest.raises(BatchHeadroomUnavailable):
            second.acquire()
        # No probe-timeout burn: the gate refuses as soon as the
        # over-reserve admission is proven unnecessary.
        assert time.monotonic() - started < 2.5
        assert budget.gateway_active == 2  # contender handed its slot back
    finally:
        permit.release()
    # Slot handed back: a later contender can prove headroom again.
    _reacquired = second.acquire()
    assert _reacquired is not None
    assert budget.gateway_active == 2
    _reacquired.release()
    assert budget.gateway_active == 1
    guarded.release("bg-client", 1, "m", ticket=held_bg)
    assert budget.gateway_active == 0
    assert guarded._accounting_anomalies == 0
    assert budget.accounting_anomalies == 0


def test_concurrent_acquires_preserve_reserve():
    """Racing background contenders are refused; foreground still proceeds.

    Capacity 2, reserve 1, one active request: each background acquire
    would leave zero remaining capacity, so every contender is refused
    (its reservation handed straight back) -- while a real foreground
    (priority-0) request is still admitted, proving the reserve holds.
    """
    _config_obj, budget, guarded, _sibling = _controllers(capacity=2)
    held_bg = _admit(guarded, "bg-client")  # the one active request
    barrier = threading.Barrier(3)
    outcomes = []

    def _contend():
        guard = ForegroundHeadroomGuard(
            guarded, reserve=1, enabled=True, probe_timeout=2.0)
        barrier.wait(timeout=30)
        try:
            permit = guard.acquire()
        except BatchHeadroomUnavailable as exc:
            outcomes.append(("refused", str(exc)))
        else:
            outcomes.append(("held", permit))

    threads = [threading.Thread(target=_contend) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    kinds = sorted(kind for kind, _ in outcomes)
    # No background contender may hold: each would consume the reserve.
    assert kinds == ["refused", "refused", "refused"], outcomes
    for kind, value in outcomes:
        if kind == "held":  # pragma: no cover - must not happen
            assert value is not None and not isinstance(value, str)
            value.release()
    # The reserve is intact: a real foreground request still proceeds.
    fg = guarded.request_admission(
        "fg-client", priority=0, timeout=2.0, model="")
    assert fg is not None
    assert guarded.wait_for_admission(fg, timeout=2.0)
    try:
        assert budget.gateway_active == 2
    finally:
        guarded.release("fg-client", 0, "", ticket=fg)
    guarded.release("bg-client", 1, "m", ticket=held_bg)
    assert budget.gateway_active == 0
    assert guarded._active_count == 0
    assert len(guarded._queue) == 0
    assert guarded._accounting_anomalies == 0
    assert budget.accounting_anomalies == 0


def test_acquire_wait_fault_settles_ticket_and_fails_closed():
    """A faulted probe wait via acquire() withdraws the ticket typed."""
    config = _config(max_concurrent_global=4)
    controller = _FaultyWaitController(config)
    guard = ForegroundHeadroomGuard(
        controller, reserve=1, enabled=True, probe_timeout=2.0)
    with pytest.raises(BatchHeadroomUnavailable):
        guard.acquire()
    assert controller._active_count == 0
    assert len(controller._queue) == 0
    assert controller._client_queued.get(guard.probe_client, 0) == 0
    assert controller._accounting_anomalies == 0
    controller.close()


def test_acquire_saturated_sibling_refuses_fast():
    """Saturation via a sibling refuses without the probe delay."""
    _config_obj, budget, guarded, sibling = _controllers(capacity=2)
    held = [_admit(sibling, f"sib-{i}") for i in range(2)]
    guard = ForegroundHeadroomGuard(
        guarded, reserve=1, enabled=True, probe_timeout=5.0)
    try:
        started = time.monotonic()
        with pytest.raises(BatchHeadroomUnavailable):
            guard.acquire()
        assert time.monotonic() - started < 2.5
    finally:
        for i, ticket in enumerate(held):
            sibling.release(f"sib-{i}", 1, "m", ticket=ticket)
    assert budget.gateway_active == 0
