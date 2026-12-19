"""Deterministic adversarial races for admission acquire/release transitions.

Covers the Track B P0 surface that must never leak capacity or double
count: cross-provider non-blocking, grant-vs-cancellation exactly-once
release, and retry release/re-admit with single RPM accounting.
"""
from __future__ import annotations

import threading

from gateway.admission_controller import AdmissionController
from gateway.admission_shared import SharedAdmissionBudget
from gateway.config import GatewayConfig
from gateway.admission_coordinator import AdmissionCoordinator
from gateway.observability.logentry import RequestLogEntry
from gateway.runtime.coordinator_admission import AdmissionHolder


def _config(**overrides) -> GatewayConfig:
    defaults = dict(
        log_enabled=False,
        max_concurrent_global=4,
        max_concurrent_per_client=8,
        max_concurrent_per_model=8,
    )
    defaults.update(overrides)
    return GatewayConfig(**defaults)


def _shared_pair(**overrides):
    config = _config(**overrides)
    budget = SharedAdmissionBudget.from_config(config)
    first = AdmissionController(config, shared_budget=budget, account="env-a")
    second = AdmissionController(config, shared_budget=budget, account="env-b")
    return config, budget, first, second


def test_saturated_provider_does_not_block_peer_with_capacity():
    """A saturated provider must not block another provider with capacity."""
    config = _config(provider_limits={"prov-a": 1})
    budget = SharedAdmissionBudget.from_config(config)
    ctrl_a = AdmissionController(config, shared_budget=budget, account="env-a")
    ctrl_b = AdmissionController(config, shared_budget=budget, account="env-b")
    try:
        ticket_a = ctrl_a.request_admission(
            "client-a", priority=1, timeout=2.0, model="m",
            provider="prov-a", account="env-a")
        assert ticket_a is not None and ticket_a.is_set()
        # prov-a is now at its cap; prov-b still has capacity: the peer
        # request must take the immediate fast path, never the queue.
        ticket_b = ctrl_b.request_admission(
            "client-b", priority=1, timeout=2.0, model="m",
            provider="prov-b", account="env-b")
        assert ticket_b is not None
        assert ticket_b.is_set()
        assert not getattr(ticket_b, "_was_queued", False)
        assert len(ctrl_b._queue) == 0
        ctrl_b.release("client-b", 1, "m", ticket=ticket_b)
        ctrl_a.release("client-a", 1, "m", ticket=ticket_a)
        assert budget.gateway_active == 0
        assert budget.accounting_anomalies == 0
        assert ctrl_a._accounting_anomalies == 0
        assert ctrl_b._accounting_anomalies == 0
    finally:
        ctrl_a.close()
        ctrl_b.close()


def test_cancelled_queued_wait_releases_queue_slot_without_admission():
    """A disconnect while queued withdraws the ticket: no slot, no anomaly."""
    config = _config(max_concurrent_global=1)
    controller = AdmissionController(config)
    try:
        holder_ticket = controller.request_admission(
            "busy", priority=1, timeout=5.0, model="m")
        assert holder_ticket is not None and holder_ticket.is_set()
        queued = controller.request_admission(
            "waiting", priority=1, timeout=5.0, model="m")
        assert queued is not None and not queued.is_set()
        assert controller._client_queued.get("waiting", 0) == 1
        cancelled = threading.Event()
        cancelled.set()
        admitted = controller.wait_for_admission(
            queued, timeout=5.0, cancel_check=cancelled.is_set)
        assert admitted is False
        assert queued._admission_state == "client_disconnected"
        assert controller._client_queued.get("waiting", 0) == 0
        assert controller._active_count == 1
        assert controller._accounting_anomalies == 0
        controller.release("busy", 1, "m", ticket=holder_ticket)
        assert controller._active_count == 0
    finally:
        controller.close()


def test_granted_ticket_released_exactly_once_on_disconnect():
    """A grant racing a disconnect releases once; a repeat is an anomaly."""
    config = _config()
    controller = AdmissionController(config)
    try:
        ticket = controller.request_admission(
            "c", priority=1, timeout=2.0, model="m")
        assert ticket is not None and ticket.is_set()
        # Coordinator disconnect path: cancelled grant release.
        controller.release("c", 1, "m", cancelled=True, ticket=ticket)
        assert controller._active_count == 0
        assert getattr(ticket, "_released", False) is True
        # A second release of the same ticket touches no capacity.
        controller.release("c", 1, "m", cancelled=True, ticket=ticket)
        assert controller._active_count == 0
        assert controller._accounting_anomalies == 1
    finally:
        controller.close()


def test_retry_release_and_readmit_consumes_one_rpm_unit():
    """Retry re-admission with the logical ticket never amplifies RPM quota."""
    config = _config()
    budget = SharedAdmissionBudget.from_config(config)
    logical = budget.begin_logical_request("retry-client", provider="prov")
    assert logical is not None
    first = budget.decide("retry-client", "prov", "m", logical=logical)
    assert first.reservation is not None
    budget.release(first.reservation)
    second = budget.decide("retry-client", "prov", "m", logical=logical)
    assert second.reservation is not None
    budget.release(second.reservation)
    assert budget.gateway_active == 0
    assert budget.accounting_anomalies == 0
    assert budget._physical_attempts_total == 2
    assert len(budget._client_rpm.get(budget._client_key("retry-client"), ())) == 1


class _StubHandler:
    """Minimal AdmissionHolder host: real controller, scripted admission."""

    def __init__(self, controller):
        self._controller = controller
        self.admit_calls = 0

    def _ctl(self):
        return self._controller

    def _admit_request(self, entry, client, priority, model, **kwargs):
        self.admit_calls += 1
        ticket = self._controller.request_admission(
            client, priority=priority, timeout=2.0, model=model,
            logical=kwargs.get("logical"),
            provider=kwargs.get("provider"),
            account=kwargs.get("account"),
            credential=kwargs.get("credential") or "",
            target_key=kwargs.get("target_key"),
            endpoint=kwargs.get("endpoint"),
        )
        if ticket is None or not ticket.is_set():
            if ticket is not None:
                admitted = self._controller.wait_for_admission(
                    ticket, timeout=0.05)
                if not admitted:
                    return None
            else:
                return None
        ticket._logical_ticket = kwargs.get("logical")
        return ticket


def test_holder_retry_handoff_keeps_single_ownership():
    """attach -> release(transition) -> reacquire never double-owns a ticket."""
    config = _config()
    controller = AdmissionController(config)
    handler = _StubHandler(controller)
    holder = AdmissionHolder(
        handler, client="c", route_model="m", priority=1)
    try:
        first = handler._admit_request(None, "c", 1, "m", timeout=2.0,
                                       attempt=1)
        assert first is not None
        holder.attach(first)
        assert holder.held
        holder.release(transition=True)
        assert not holder.held
        # Final settlement after a failed re-admission path is a no-op.
        holder.release(transition=False)
        reacquired = holder.reacquire(timeout_s=2.0, wait_for_cooldown=False,
                                      attempt=2)
        assert reacquired is not None
        assert holder.held
        assert holder.ticket is reacquired
        assert holder.priority == AdmissionHolder.RETRY_PRIORITY
        holder.release(transition=False)
        assert not holder.held
        assert controller._active_count == 0
        assert controller._accounting_anomalies == 0
    finally:
        controller.close()


def test_worker_pool_bounds_hold_under_admission_churn():
    """Bounded queue + per-client queue caps contain a burst deterministically."""
    config = _config(max_concurrent_global=1, max_queue_size=4,
                     max_queued_per_client=2)
    controller = AdmissionController(config)
    try:
        head = controller.request_admission(
            "busy", priority=1, timeout=5.0, model="m")
        assert head is not None and head.is_set()
        queued_tickets = []
        rejections = 0
        for i in range(6):
            ticket = controller.request_admission(
                "burst", priority=1, timeout=30.0, model="m")
            if ticket is None:
                rejections += 1
            else:
                queued_tickets.append(ticket)
        # Per-client queue cap (2) binds before the global queue cap.
        assert len(queued_tickets) == 2
        assert rejections == 4
        assert len(controller._queue) == 2
        assert controller._client_queued.get("burst", 0) == 2
        for ticket in queued_tickets:
            assert controller.reject_queued(ticket, "test_teardown")
        assert controller._client_queued.get("burst", 0) == 0
        controller.release("busy", 1, "m", ticket=head)
        assert controller._active_count == 0
        assert controller._accounting_anomalies == 0
    finally:
        controller.close()


def test_shadow_decision_observer_captures_queue_before_timeout():
    """The initial queued verdict is observed before the later timeout."""
    config = _config(max_concurrent_global=1, max_queue_wait_seconds=0.03)
    controller = AdmissionController(config)
    occupied = controller.request_admission(
        "occupant", priority=1, timeout=1.0, model="m")
    assert occupied is not None and occupied.is_set()

    class CoordinatorHarness(AdmissionCoordinator):
        def __init__(self):
            self.controller = controller
            self.config = config
            self.log_file_handle = None
            self.log_lock = threading.Lock()
            self.log_degraded = False

        def _ctl(self):
            return self.controller

        def _client_is_disconnected(self):
            return False

    observations = []
    entry = RequestLogEntry(client="waiting")

    def observe(receipt):
        assert not controller._condition._is_owned()
        observations.append(receipt)

    try:
        result = CoordinatorHarness()._admit_request(
            entry, "waiting", 1, "m", timeout=0.03,
            decision_observer=observe,
        )
        assert result is None
        assert len(observations) == 1
        receipt = observations[0]
        assert receipt.verdict == "queued"
        assert receipt.queued is True
        assert receipt.queue_entered_at_monotonic is not None
        assert receipt.effective_deadline_monotonic_s > receipt.queue_entered_at_monotonic
        assert receipt.capacity_snapshot["active_upstream"] == 1
        assert receipt.capacity_snapshot["queued"] == 0
        assert entry.admission_state == "timed_out"
        controller.release("occupant", 1, "m", ticket=occupied)
    finally:
        controller.close()


def test_shadow_immediate_admission_snapshot_precedes_its_reservation():
    config = _config(max_concurrent_global=2)
    controller = AdmissionController(config)
    occupied = controller.request_admission(
        "occupant", priority=1, timeout=1.0, model="m")
    assert occupied is not None and occupied.is_set()

    class CoordinatorHarness(AdmissionCoordinator):
        def __init__(self):
            self.controller = controller
            self.config = config
            self.log_file_handle = None
            self.log_lock = threading.Lock()
            self.log_degraded = False

        def _ctl(self):
            return self.controller

        def _client_is_disconnected(self):
            return False

    observations = []
    try:
        admitted = CoordinatorHarness()._admit_request(
            RequestLogEntry(client="accepted"), "accepted", 1, "m",
            timeout=1.0, decision_observer=observations.append,
        )
        assert admitted is not None and admitted.is_set()
        assert len(observations) == 1
        receipt = observations[0]
        assert receipt.verdict == "admitted"
        assert receipt.capacity_snapshot["active_upstream"] == 1
        assert receipt.capacity_snapshot["queued"] == 0
        assert controller.get_status()["active_upstream"] == 2
        controller.release("accepted", 1, "m", ticket=admitted)
        controller.release("occupant", 1, "m", ticket=occupied)
    finally:
        controller.close()


def test_shadow_capacity_snapshot_is_pinned_before_queue_promotion():
    """A later promotion cannot rewrite the occupancy at the queued vote."""
    config = _config(max_concurrent_global=1, max_queue_wait_seconds=1.0)
    controller = AdmissionController(config)
    occupied = controller.request_admission(
        "occupant", priority=1, timeout=1.0, model="m")
    assert occupied is not None and occupied.is_set()

    class CoordinatorHarness(AdmissionCoordinator):
        def __init__(self):
            self.controller = controller
            self.config = config
            self.log_file_handle = None
            self.log_lock = threading.Lock()
            self.log_degraded = False

        def _ctl(self):
            return self.controller

        def _client_is_disconnected(self):
            return False

    observations = []

    def observe(receipt):
        assert not controller._condition._is_owned()
        observations.append(receipt)
        # Change the live state immediately after the decision snapshot. The
        # ticket is promoted, but its original verdict and occupancy remain.
        controller.release("occupant", 1, "m", ticket=occupied)

    try:
        promoted = CoordinatorHarness()._admit_request(
            RequestLogEntry(client="waiting"), "waiting", 1, "m",
            timeout=1.0, decision_observer=observe,
        )
        assert promoted is not None and promoted.is_set()
        assert len(observations) == 1
        receipt = observations[0]
        assert receipt.verdict == "queued"
        assert receipt.queued is True
        assert receipt.capacity_snapshot["active_upstream"] == 1
        assert receipt.capacity_snapshot["queued"] == 0
        live = controller.get_status()
        assert live["active_upstream"] == 1
        assert live["queued"] == 0
        controller.release("waiting", 1, "m", ticket=promoted)
    finally:
        controller.close()


def test_shadow_rejection_captures_snapshot_without_mutable_diagnostics():
    config = _config(max_concurrent_global=1)
    controller = AdmissionController(config)
    with controller._condition:
        controller._shutdown = True

    class CoordinatorHarness(AdmissionCoordinator):
        def __init__(self):
            self.controller = controller
            self.config = config
            self.log_file_handle = None
            self.log_lock = threading.Lock()
            self.log_degraded = False

        def _ctl(self):
            return self.controller

        def _client_is_disconnected(self):
            return False

    observations = []
    try:
        result = CoordinatorHarness()._admit_request(
            RequestLogEntry(client="rejected"), "rejected", 1, "m",
            timeout=0.0, decision_observer=observations.append,
        )
        assert result is None
        assert len(observations) == 1
        receipt = observations[0]
        assert receipt.verdict == "rejected"
        assert receipt.reason == "controller_shutdown"
        assert receipt.capacity_snapshot["active_upstream"] == 0
        assert receipt.capacity_snapshot["queued"] == 0
    finally:
        controller.close()
