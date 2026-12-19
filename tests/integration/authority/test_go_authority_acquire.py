"""Go-authority initial acquire: admitted verdict (synthetic, no sidecar).

Slice go-acquire-branch, minimal landing: when the pinned capacity mode
is ``go``, ``acquire_admission`` builds one CapacityRequest from the
already-resolved plan fields and admits through the pinned authority.
Fully synthetic: a stub authority stands in for the sidecar client, a
fake handler/controller double stands in for the gateway. No sockets,
no live traffic.
"""
from __future__ import annotations

import uuid
from types import SimpleNamespace

import pytest

from gateway.runtime.capacity_authority import (
    AcquireResult,
    release_pinned_mode,
    reset_pinned_modes,
)
from gateway.runtime.coordinator_credentials import (
    CoordinatorCredentialsMixin,
)
from gateway.runtime.go_capacity_authority import GoTicket
from tests.integration.authority.test_go_health_fixtures import health_controller


class _Coord(CoordinatorCredentialsMixin):
    def __init__(self, handler):
        self.handler = handler


def _plan(logical_id):
    target = SimpleNamespace(
        provider="prov", account="acct", model_id="model-m",
        environment="prod", forwarded_path="", endpoint="",
    )
    generation = SimpleNamespace(generation=7)
    return SimpleNamespace(
        logical_request_id=logical_id,
        generation=generation,
        route=SimpleNamespace(environment="prod"),
        route_provider="",
        target_provider="",
        target_model="",
        upstream_model_id="",
        route_model="model-m",
        target=target,
    )


def test_go_mode_admitted(monkeypatch):
    """Go mode + authority-admitted verdict -> ('admitted', GoTicket)."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    logical_id = "go-admit-%s" % uuid.uuid4().hex[:8]
    try:
        ticket = GoTicket(
            logical_request_id=logical_id,
            reservation_id="rsv-1",
            epoch=3,
            verdict="admitted",
            attempt_id="a1",
        )
        seen = {}

        class _StubAuthority:
            mode = "go"

            def acquire(self, request, timeout_s=0.0):
                seen["request"] = request
                seen["timeout_s"] = timeout_s
                return AcquireResult(
                    verdict="admitted", reason="admitted",
                    ticket=ticket, reservation_id=ticket.reservation_id,
                    epoch=ticket.epoch)

        fake_controller = health_controller()
        calls = {"admit": 0}

        def _forbidden_admit(*args, **kwargs):
            calls["admit"] += 1
            raise AssertionError(
                "python admission path must not run in go mode")

        handler = SimpleNamespace(
            _ctl=lambda: fake_controller,
            _admit_request=_forbidden_admit,
        )
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: _StubAuthority(),
        )
        coord = _Coord(handler)
        diagnostic = {}
        outcome = coord.acquire_admission(
            _plan(logical_id), client="client-a", priority=1,
            route_model="model-m", timeout_s=5.0, log_entry=None,
            result_diagnostic=diagnostic,
            credential_identity="cred-1",
        )
        assert outcome[0] == "admitted"
        assert outcome[1] is ticket
        # Python path untouched: legacy admit never ran.
        assert calls["admit"] == 0
        # Request built from the already-resolved plan fields.
        req = seen["request"]
        assert req.logical_request_id == logical_id
        assert req.attempt_id == "a1"
        assert req.attempt_kind == "initial"
        assert req.client_id == "client-a"
        assert req.provider_id == "prov"
        assert req.account_id == "acct"
        assert req.model_id == "model-m"
        assert req.environment == "prod"
        assert req.priority == 1
        assert req.deadline_unix_nano > 0
        assert seen["timeout_s"] == 5.0
        # Admitted ticket carries the request-owned logical ticket so
        # holder.attach() picks up the logical id via getattr fallback.
        assert getattr(ticket, "_logical_ticket", None) is None
    finally:
        release_pinned_mode(logical_id)


def test_direct_go_rejection_releases_half_open_probe_claim(monkeypatch):
    """A sidecar refusal must not strand the Python half-open probe slot."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    logical_id = "go-rejected-probe-%s" % uuid.uuid4().hex[:8]
    controller = health_controller()
    try:
        plan = _plan(logical_id)
        plan.target.forwarded_path = "/v1/chat/completions"
        plan.generation.capacity_mode = "go"
        from gateway.runtime.coordinator_attempt_execution import (
            make_target_dispatch_key,
        )
        target_key = make_target_dispatch_key(
            "prov", "acct", "prod", "model-m", "/v1/chat/completions")
        route = controller._route(
            "model-m", provider="prov", account="acct",
            endpoint="/v1/chat/completions", target_key=target_key)
        route.state = "HALF_OPEN"
        route.next_probe_at = 0.0
        route.half_open_probes = 0

        class _RejectedAuthority:
            mode = "go"

            def acquire(self, request, timeout_s=0.0):
                return AcquireResult(
                    verdict="rejected", reason="gateway_draining")

        handler = SimpleNamespace(
            _ctl=lambda: controller,
            _admit_request=lambda *a, **k: (_ for _ in ()).throw(
                AssertionError("Python admission path must not run")),
        )
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: (
                _RejectedAuthority()),
        )
        outcome = _Coord(handler).acquire_admission(
            plan, client="client-a", priority=1, route_model="model-m",
            timeout_s=1.0, result_diagnostic={},
        )

        assert outcome[0] == "rejected"
        assert route.half_open_probes == 0
        next_claim = controller.claim_circuit_probe(
            "model-m", provider="prov", account="acct",
            endpoint="/v1/chat/completions", target_key=target_key)
        assert next_claim.claimed
        controller.release_circuit_probe(next_claim)
    finally:
        controller.close()
        release_pinned_mode(logical_id)


def test_authority_factory_failure_releases_half_open_probe_claim(monkeypatch):
    """Sidecar selection failure also returns the claimed probe slot."""
    from gateway.runtime.capacity_authority import CapacityAuthorityError

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    logical_id = "go-factory-probe-%s" % uuid.uuid4().hex[:8]
    controller = health_controller()
    try:
        plan = _plan(logical_id)
        plan.target.forwarded_path = "/v1/chat/completions"
        plan.generation.capacity_mode = "go"
        from gateway.runtime.coordinator_attempt_execution import (
            make_target_dispatch_key,
        )
        target_key = make_target_dispatch_key(
            "prov", "acct", "prod", "model-m", "/v1/chat/completions")
        route = controller._route(
            "model-m", provider="prov", account="acct",
            endpoint="/v1/chat/completions", target_key=target_key)
        route.state = "HALF_OPEN"
        route.next_probe_at = 0.0
        route.half_open_probes = 0
        handler = SimpleNamespace(
            _ctl=lambda: controller,
            _admit_request=lambda *a, **k: (_ for _ in ()).throw(
                AssertionError("Python admission path must not run")),
        )

        def _factory(*args, **kwargs):
            raise CapacityAuthorityError("socket_down", "authority unavailable")

        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            _factory,
        )
        with pytest.raises(CapacityAuthorityError):
            _Coord(handler).acquire_admission(
                plan, client="client-a", priority=1, route_model="model-m",
                timeout_s=1.0, result_diagnostic={},
            )

        assert route.half_open_probes == 0
        next_claim = controller.claim_circuit_probe(
            "model-m", provider="prov", account="acct",
            endpoint="/v1/chat/completions", target_key=target_key)
        assert next_claim.claimed
        controller.release_circuit_probe(next_claim)
    finally:
        controller.close()
        release_pinned_mode(logical_id)


def test_go_mode_queued_granted(monkeypatch):
    """Go mode + queued verdict + wait_grant True -> ('admitted', ticket)."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    logical_id = "go-queue-%s" % uuid.uuid4().hex[:8]
    _ctl_holder = [health_controller()]
    try:
        ticket = GoTicket(
            logical_request_id=logical_id,
            queue_token="qt-7",
            verdict="queued",
            attempt_id="a1",
        )

        class _StubAuthority:
            mode = "go"

            def acquire(self, request, timeout_s=0.0):
                return AcquireResult(
                    verdict="queued", reason="queued",
                    ticket=ticket, queue_token="qt-7", epoch=0)

            def wait_grant(self, ticket, timeout_s=0.0,
                             cancel_check=None):
                assert ticket.queue_token == "qt-7"
                assert timeout_s == 5.0
                ticket.reservation_id = "rsv-q-1"
                ticket.epoch = 9
                ticket.verdict = "admitted"
                ticket.queue_token = ""
                return True

        handler = SimpleNamespace(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=lambda *a, **k: (_ for _ in ()).throw(
                AssertionError("python path must not run")),
        )
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: _StubAuthority(),
        )
        coord = _Coord(handler)
        outcome = coord.acquire_admission(
            _plan(logical_id), client="client-a", priority=1,
            route_model="model-m", timeout_s=5.0, log_entry=None,
            result_diagnostic={}, credential_identity="cred-1",
        )
        assert outcome[0] == "admitted"
        assert outcome[1] is ticket
        assert ticket.reservation_id == "rsv-q-1"
    finally:
        release_pinned_mode(logical_id)


def test_go_mode_queued_timeout_rejects(monkeypatch):
    """Go mode + queued verdict + wait_grant False -> typed rejection."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    logical_id = "go-qtime-%s" % uuid.uuid4().hex[:8]
    _ctl_holder = [health_controller()]
    try:
        ticket = GoTicket(
            logical_request_id=logical_id,
            queue_token="qt-8",
            verdict="queued",
            attempt_id="a1",
        )

        class _StubAuthority:
            mode = "go"

            def acquire(self, request, timeout_s=0.0):
                return AcquireResult(
                    verdict="queued", reason="queued",
                    ticket=ticket, queue_token="qt-8", epoch=0)

            def wait_grant(self, ticket, timeout_s=0.0,
                             cancel_check=None):
                return False

        handler = SimpleNamespace(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=lambda *a, **k: (_ for _ in ()).throw(
                AssertionError("python path must not run")),
        )
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: _StubAuthority(),
        )
        coord = _Coord(handler)
        diagnostic = {}
        outcome = coord.acquire_admission(
            _plan(logical_id), client="client-a", priority=1,
            route_model="model-m", timeout_s=5.0, log_entry=None,
            result_diagnostic=diagnostic, credential_identity="cred-1",
        )
        assert outcome[0] == "rejected"
        assert diagnostic["rejection_reason"] == "admission_timeout"
    finally:
        release_pinned_mode(logical_id)


def test_go_mode_reacquire_retry(monkeypatch):
    """Go mode reacquire: retry-kind acquire, holder owns the new ticket."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    logical_id = "go-retry-%s" % uuid.uuid4().hex[:8]
    _ctl_holder = [health_controller()]
    try:
        from gateway.runtime.coordinator_admission import AdmissionHolder
        ticket = GoTicket(
            logical_request_id=logical_id,
            reservation_id="rsv-r-2",
            epoch=4,
            verdict="admitted",
            attempt_id="a2",
        )
        seen = {}

        class _StubAuthority:
            mode = "go"

            def acquire(self, request, timeout_s=0.0):
                seen["request"] = request
                return AcquireResult(
                    verdict="admitted", reason="admitted",
                    ticket=ticket, reservation_id="rsv-r-2", epoch=4)

        handler = SimpleNamespace(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=lambda *a, **k: (_ for _ in ()).throw(
                AssertionError("python path must not run")),
        )
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: _StubAuthority(),
        )
        holder = AdmissionHolder(handler, client="c", route_model="m",
                                 priority=1, capacity_mode="go")
        holder.logical_request_id = logical_id
        # Pin the binding from the initial grant (new contract: the
        # retry is built from this, never re-derived from route
        # state). The inbound route model deliberately differs from
        # the authorized executable model.
        holder.route_model = "m-alias"
        from gateway.runtime.capacity_authority import CapacityBinding
        grant_request = CapacityBinding(
            provider_id="prov", account_id="acct",
            environment="env-b", model_id="exec-m",
            target_id="tgt-b", endpoint="/v1/b",
            credential_scope="scope-b", client_id="c",
            workload_class="foreground", runtime_generation=2,
        ).initial_request(
            logical_request_id=logical_id, worker_id="w1",
            priority=1, deadline_unix_nano=1,
            idempotency_key="k-%s-a1" % logical_id)
        holder.attach(SimpleNamespace(
            _grant_request=grant_request,
            _logical_ticket=SimpleNamespace(request_id=logical_id)))
        holder.provider = "prov"
        holder.account = "acct"
        out = holder.reacquire(timeout_s=5.0, wait_for_cooldown=False,
                               attempt=2)
        assert out is ticket
        assert holder.ticket is ticket
        assert holder.priority == AdmissionHolder.RETRY_PRIORITY
        assert seen["request"].attempt_kind == "retry"
        assert seen["request"].attempt_id == "a2"
        assert seen["request"].logical_request_id == logical_id
        # Retry preserves the pinned binding — never the route alias.
        assert seen["request"].model_id == "exec-m"
        assert seen["request"].environment == "env-b"
        assert seen["request"].target_id == "tgt-b"
        assert seen["request"].runtime_generation == 2
    finally:
        release_pinned_mode(logical_id)


def test_go_release_carries_explicit_outcome(monkeypatch):
    """holder.release(outcome=...) forwards the classified verdict to
    the Go authority instead of a blanket succeeded."""
    from gateway.runtime.coordinator_admission import AdmissionHolder
    seen = {}

    class _StubAuthority:
        mode = "go"

        def release(self, ticket, outcome="succeeded"):
            seen["outcome"] = outcome
            return SimpleNamespace(settled=True)

    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda h, logical_request_id="", mode=None, **kw: _StubAuthority(),
    )
    handler = SimpleNamespace()
    holder = AdmissionHolder(handler, client="c", route_model="m",
                             priority=1, capacity_mode="go")
    ticket = GoTicket(logical_request_id="lid-outcome-1",
                      reservation_id="rsv-o1", epoch=1,
                      verdict="admitted", attempt_id="a1")
    holder.ticket = ticket
    holder.released = False
    holder.logical_request_id = "lid-outcome-1"
    holder.release(outcome="failed", transition=False)
    assert seen["outcome"] == "failed"
    assert holder.released is True


def test_go_release_rejects_unknown_outcome(monkeypatch):
    """An unrecognized release outcome fails closed, never coerced."""
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    from gateway.runtime.coordinator_admission import AdmissionHolder

    class _StubAuthority:
        mode = "go"

        def release(self, ticket, outcome="succeeded"):
            raise AssertionError("must not reach the authority")

    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda h, logical_request_id="", mode=None, **kw: _StubAuthority(),
    )
    holder = AdmissionHolder(SimpleNamespace(), client="c",
                             route_model="m", priority=1,
                             capacity_mode="go")
    holder.ticket = GoTicket(logical_request_id="lid-outcome-2",
                             reservation_id="rsv-o2", epoch=1,
                             verdict="admitted", attempt_id="a1")
    holder.released = False
    holder.logical_request_id = "lid-outcome-2"
    with pytest.raises(CapacityAuthorityError):
        holder.release(outcome="bogus-verdict", transition=False)
    assert holder.released is not True


def test_settlement_maps_classified_outcome(monkeypatch):
    """settle_delegation forwards success/failed/uncertain/cancelled
    from the request's final gateway outcome."""
    from gateway.runtime.coordinator_admission import AdmissionHolder
    from gateway.runtime.coordinator_settlement import (
        CoordinatorSettlementMixin,
    )
    seen = {}

    class _StubAuthority:
        mode = "go"

        def release(self, ticket, outcome="succeeded"):
            seen.setdefault("outcomes", []).append(outcome)
            return SimpleNamespace(settled=True)

    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda h, logical_request_id="", mode=None, **kw: _StubAuthority(),
    )

    class _Coord(CoordinatorSettlementMixin):
        def __init__(self, handler):
            self.handler = handler

    for final, expected in (("success", "succeeded"),
                            ("provider_stub", "failed"),
                            ("delivery_failed", "failed"),
                            ("uncertain_outcome", "uncertain"),
                            ("client_disconnected", "cancelled")):
        seen.clear()
        coord = _Coord(SimpleNamespace())
        holder = AdmissionHolder(SimpleNamespace(), client="c",
                                 route_model="m", priority=1,
                                 capacity_mode="go")
        holder.ticket = GoTicket(
            logical_request_id="lid-settle-%s" % final,
            reservation_id="rsv-%s" % final, epoch=1,
            verdict="admitted", attempt_id="a1")
        holder.released = False
        holder.logical_request_id = holder.ticket.logical_request_id
        log_entry = SimpleNamespace(final_gateway_outcome=final,
                                    cancellation_cause="")
        resources = SimpleNamespace(close=lambda: None)
        coord.settle_delegation(holder, resources, log_entry)
        assert seen["outcomes"] == [expected], (final, seen)
