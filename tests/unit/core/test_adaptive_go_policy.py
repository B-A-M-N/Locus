"""Adaptive decisions stay in Python and publish through Go's authority."""
from __future__ import annotations

from types import SimpleNamespace

from gateway.admission_capacity_planner import CapacityDecision, CapacityPlanner


class _Config:
    def __init__(self, mode: str = "enforce") -> None:
        self.adaptive_capacity_mode = mode


class _Controller:
    """A controller that records the limits it is asked to set."""

    def __init__(self) -> None:
        self.limits = {}
        self.touched = []

    def _model_limit(self, scope):
        return self.limits.get(scope)

    def _set_model_limit(self, scope, limit):
        self.limits[scope] = limit

    def _touch_model(self, scope):
        self.touched.append(scope)

    def _has_unique_scope_ownership(self, scope, target_key):
        return True


def _decision(current=8, recommended=4, action="contract",
              now=1000.0) -> CapacityDecision:
    return CapacityDecision(
        target_key="prov:acct:model", admission_scope="scope-1",
        current_limit=current, recommended_limit=recommended,
        action=action, mode="enforce", confidence=0.9,
        expected_benefit="controlled candidate", reason="test",
        evaluated_at=now)


def test_enforce_with_go_authority_refuses_the_python_mutation(monkeypatch):
    """Go serving without the authority mutator remains fail closed."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    planner = CapacityPlanner(_Config("enforce"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 8

    applied = planner.apply_decision(_decision(), ctl)

    # The update is NOT applied: the split brain is refused.
    assert applied is False
    assert ctl.limits["scope-1"] == 8
    assert ctl.touched == []


def test_enforce_with_go_authority_publishes_before_local_mutation(monkeypatch):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    planner = CapacityPlanner(_Config("enforce"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 8
    events = []

    class Mutator:
        def apply_target_limit(self, controller, target_key, limit):
            events.append((target_key, limit, controller.limits["scope-1"]))
            return True

    ctl._capacity_policy_mutator = Mutator()
    applied = planner.apply_decision(_decision(), ctl)

    assert applied is True
    assert events == [("prov:acct:model", 4, 8)]
    assert ctl.limits["scope-1"] == 4
    assert ctl.touched == ["scope-1"]


def test_pinned_go_authority_wins_over_python_process_environment(monkeypatch):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    planner = CapacityPlanner(_Config("enforce"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 8
    events = []

    class Mutator:
        def apply_target_limit(self, controller, target_key, limit):
            events.append((target_key, limit, controller.limits["scope-1"]))
            return True

    ctl.get_capacity_authority_mode = lambda: "go"
    ctl.get_capacity_policy_mutator = lambda: Mutator()

    assert planner.apply_decision(_decision(), ctl) is True
    assert events == [("prov:acct:model", 4, 8)]
    assert ctl.limits["scope-1"] == 4
    assert ctl.touched == ["scope-1"]


def test_go_publication_failure_leaves_python_learning_unchanged(monkeypatch):
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    planner = CapacityPlanner(_Config("enforce"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 8

    class Mutator:
        def apply_target_limit(self, controller, target_key, limit):
            return False

    ctl._capacity_policy_mutator = Mutator()
    decision = _decision()
    assert planner.apply_decision(decision, ctl) is False
    assert decision.applied is False
    assert ctl.limits["scope-1"] == 8
    assert ctl.touched == []


def test_go_mutator_publishes_target_cap_with_cas_clients(monkeypatch):
    import threading
    from types import SimpleNamespace

    from gateway.runtime.adaptive_capacity_mutator import GoCapacityPolicyMutator
    import gateway.runtime.composition_go as composition_go

    controller = object()
    runtime = SimpleNamespace(
        generation=SimpleNamespace(
            generation=7, config=object(), controllers={"route": controller}),
        go_capacity_client=object(), go_operator_client=object(),
        _publication_lock=threading.RLock(), _go_target_overrides={},
        _go_adaptive_target_caps={},
    )
    calls = []

    def publish(config, generation, **kwargs):
        calls.append((config, generation, kwargs))
        return {"policy_revision": 12, "fingerprint": "verified"}

    monkeypatch.setattr(composition_go, "publish_go_policy_for_generation", publish)
    mutator = GoCapacityPolicyMutator(runtime)

    assert mutator.apply_target_limit(controller, "p:a:m", 4)
    assert runtime._go_adaptive_target_caps == {"p:a:m": 4}
    assert runtime._go_policy_receipt == {
        "policy_revision": 12, "fingerprint": "verified"}
    assert len(calls) == 1
    assert calls[0][1] == 7
    assert calls[0][2]["adaptive_target_caps"] == {"p:a:m": 4}
    assert calls[0][2]["client"] is runtime.go_capacity_client
    assert calls[0][2]["operator_client"] is runtime.go_operator_client


def test_go_mutator_rejects_stale_controller_and_keeps_projection(monkeypatch):
    import threading
    from types import SimpleNamespace

    from gateway.runtime.adaptive_capacity_mutator import GoCapacityPolicyMutator

    runtime = SimpleNamespace(
        generation=SimpleNamespace(generation=8, config=object(), controllers={}),
        go_capacity_client=object(), go_operator_client=object(),
        _publication_lock=threading.RLock(),
        _go_adaptive_target_caps={"p:a:m": 8},
    )
    assert not GoCapacityPolicyMutator(runtime).apply_target_limit(
        object(), "p:a:m", 4)
    assert runtime._go_adaptive_target_caps == {"p:a:m": 8}


def test_go_mutator_installs_and_reads_back_target_cap(tmp_path_factory, monkeypatch):
    import threading
    from types import SimpleNamespace

    from gateway.config import GatewayConfig
    from gateway.runtime.adaptive_capacity_mutator import GoCapacityPolicyMutator
    from gateway.runtime.go_capacity_authority import GoCapacityAuthority
    from gateway.runtime.go_operator_client import GoOperatorAuthority
    from tests.integration.authority.test_go_authority_live import _LiveSidecar, _binary

    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")

    sidecar = _LiveSidecar(
        _binary(tmp_path_factory),
        str(tmp_path_factory.mktemp("adaptive-go") / "capacity.sock"),
        ["--gateway-capacity", "8"],
    )
    try:
        worker = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        operator = GoOperatorAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        controller = object()
        runtime = SimpleNamespace(
            generation=SimpleNamespace(
                generation=1, config=GatewayConfig(max_concurrent_global=8),
                controllers={"route": controller}),
            go_capacity_client=worker,
            go_operator_client=operator,
            _publication_lock=threading.RLock(),
            _go_target_overrides={},
            _go_adaptive_target_caps={},
        )

        assert GoCapacityPolicyMutator(runtime).apply_target_limit(
            controller, "provider:account:prod:model", 4)
        detail = worker.capacity()
        assert detail["installed_target_caps"][
            "provider:account:prod:model"] == 4
        assert runtime._go_policy_receipt["fingerprint"]
        # LOC-R31-019: Python canonical_policy_snapshot_fingerprint MUST match
        # the real Go concurrencyd PolicyFingerprint byte-for-byte.
        from gateway.runtime.composition_go import (
            build_intended_go_policy_snapshot,
            canonical_policy_snapshot_fingerprint,
        )
        expected_fp = canonical_policy_snapshot_fingerprint(
            build_intended_go_policy_snapshot(
                runtime.generation.config,
                target_overrides=runtime._go_target_overrides,
                adaptive_target_caps=runtime._go_adaptive_target_caps,
            )
        )
        assert runtime._go_policy_receipt["fingerprint"] == expected_fp
    finally:
        sidecar.stop()


def test_enforce_with_go_authority_refuses_recovery_increase(monkeypatch):
    """Go serving: a recovery increase is refused too, not only a cut."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    planner = CapacityPlanner(_Config("enforce"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 4

    applied = planner.apply_decision(
        _decision(current=4, recommended=8, action="recover"), ctl)

    assert applied is False
    assert ctl.limits["scope-1"] == 4
    assert ctl.touched == []


def test_shadow_with_go_authority_stays_observational(monkeypatch):
    """Shadow mode never mutates, in either authority mode."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    planner = CapacityPlanner(_Config("shadow"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 8

    applied = planner.apply_decision(_decision(), ctl)

    assert applied is False
    assert ctl.limits["scope-1"] == 8
    assert ctl.touched == []


def test_enforce_with_python_authority_still_mutates(monkeypatch):
    """Python serving keeps the existing enforce behaviour."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "python")
    planner = CapacityPlanner(_Config("enforce"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 8

    applied = planner.apply_decision(_decision(), ctl)

    assert applied is True
    assert ctl.limits["scope-1"] == 4
    assert "scope-1" in ctl.touched


def test_a_rejected_update_is_not_reported_as_applied(monkeypatch):
    """The decision's ``applied`` flag never claims an applied change."""
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    planner = CapacityPlanner(_Config("enforce"), clock=lambda: 1000.0)
    ctl = _Controller()
    ctl.limits["scope-1"] = 8

    decision = _decision()
    applied = planner.apply_decision(decision, ctl)

    assert applied is False
    assert decision.applied is False
