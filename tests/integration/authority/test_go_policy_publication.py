"""Python-side policy publication: prepare/activate/verify + fail-typed stale.

Synthetic (scripted transport, no sidecar): proves PreparePolicy
rejection leaves the active policy untouched, stale activation
consumes nothing, a correct publish verifies revision + fingerprint
and records the validated revision, and a request pinned to a
validated-but-superseded policy fails typed (publication_mismatch)
instead of auto-healing onto the newer policy. Old grants stay
releasable (release path untouched by publication).
"""
from __future__ import annotations

from typing import Any, Dict, List

import pytest

from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
)
from gateway.runtime.composition import build_capacity_policy_snapshot
from gateway.runtime.go_capacity_authority import GoCapacityAuthority
from gateway.runtime.go_operator_client import GoOperatorAuthority


def make_request(logical: str = "L-pub") -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical, attempt_id="a1",
        attempt_kind="initial", client_id="cli", provider_id="prov",
        model_id="m", workload_class="foreground", priority=1,
        runtime_generation=3, policy_generation=3,
        idempotency_key="k1")


class _ScriptedRpc:
    """Scripted _rpc: op -> list of ("ok", body) / ("err", code)."""

    def __init__(self, script: Dict[str, list]) -> None:
        super().__init__(socket_path="/tmp/no-such-sidecar.sock")
        self.script = {op: list(steps)
                       for op, steps in script.items()}
        self.calls: List[tuple] = []

    def _rpc(self, op: str, body: Dict[str, Any],
             timeout_s: Any = None) -> Dict[str, Any]:
        self.calls.append((op, dict(body)))
        steps = self.script.get(op, [])
        if not steps:
            raise AssertionError(
                "unexpected RPC %r body=%r" % (op, body))
        step = steps.pop(0)
        if step[0] == "ok":
            return dict(step[1])
        raise CapacityAuthorityError(step[1],
                                     step[2] if len(step) > 2 else "")


class FakeTransport(_ScriptedRpc, GoOperatorAuthority):
    """The OPERATOR role: policy publication."""


class FakeWorkerTransport(_ScriptedRpc, GoCapacityAuthority):
    """The WORKER role: admission."""


def ops_of(go: FakeTransport, op: str) -> List[Dict[str, Any]]:
    return [body for name, body in go.calls if name == op]


def good_snapshot() -> Dict[str, Any]:
    class _Cfg:
        max_concurrent_global = 8
        foreground_reserve = 1
        max_concurrent_per_model = 4
        max_concurrent_per_credential = 5
        max_concurrent_per_client = 6
        provider_limits = {"openai": 3}
        max_queue_size = 16
        max_queued_per_client = 4
        max_queue_wait_seconds = 30.0
    return build_capacity_policy_snapshot(_Cfg())


def test_snapshot_builder_renders_exact_shape():
    snap = good_snapshot()
    assert snap["gateway_capacity"] == 8
    assert snap["foreground_reserve"] == 1
    assert snap["max_concurrent_background"] == 0
    # No per-provider default exists in gateway config: only explicit
    # provider_limits entries bind (tracked otherwise). Never the
    # per-model ceiling.
    assert snap["default_provider_cap"] == 0
    assert snap["provider_caps"] == {"openai": 3}
    assert snap["default_model_cap"] == 4
    assert snap["default_credential_cap"] == 5
    assert snap["default_client_cap"] == 6
    assert snap["max_queue_depth"] == 16
    assert snap["per_client_queue_limit"] == 4
    assert snap["max_deadline_ahead"] == 30_000_000_000
    assert snap["retry_percent"] == 20.0
    assert snap["retry_min_floor"] == 3
    # Only the exact PolicySnapshot keys (strict unknown-field
    # rejection server-side).
    assert set(snap) == {
        "gateway_capacity", "foreground_reserve", "max_concurrent_background",
        "provider_caps",
        "account_caps", "model_caps", "credential_caps", "target_caps",
        "client_caps", "default_provider_cap", "default_model_cap",
        "default_credential_cap", "default_client_cap",
        "max_queue_depth",
        "per_client_queue_limit", "max_queued_total", "max_partitions",
        "aging_step", "tombstone_ttl", "retry_percent",
        "retry_min_floor", "max_deadline_ahead"}


def test_python_and_go_share_compiled_fairness_client_account_caps(monkeypatch):
    from gateway.config import GatewayConfig
    from gateway.physical_capacity_policy import compile_physical_capacity_policy
    from gateway.runtime.composition_helpers import shared_admission_policy_config

    monkeypatch.setenv("LOCUS_STAGING_MAX_PER_CLIENT", "9")
    cfg = GatewayConfig(
        provider_id="prod", upstream="https://prod.example",
        upstreams={"staging": "https://staging.example"},
        environment_providers={"prod": "provider-a", "staging": "provider-b"},
        max_concurrent_global=8, max_concurrent_per_client=4,
        provider_limits={"provider-a": 5},
        client_quotas={
            "agent": {"max_concurrent_requests": 2},
            "prod": {"max_concurrent_requests": 3},
            "staging": {"max_concurrent_requests": 4},
        },
    )
    compiled = compile_physical_capacity_policy(cfg)
    python_config = shared_admission_policy_config(cfg)
    go_policy = build_capacity_policy_snapshot(cfg)

    assert python_config.max_concurrent_per_client == 9
    assert python_config.provider_limits == compiled.provider_caps
    assert go_policy["default_client_cap"] == python_config.max_concurrent_per_client
    assert go_policy["provider_caps"] == {"provider-a": 5, "provider-b": 7}
    assert go_policy["client_caps"] == {"agent": 2, "prod": 3, "staging": 4}
    assert go_policy["account_caps"] == {
        '["provider-a","prod"]': 3,
        '["provider-b","staging"]': 4,
    }


def test_account_caps_cover_model_accounts_independently_of_environment():
    from gateway.config import GatewayConfig
    from gateway.physical_capacity_policy import compile_physical_capacity_policy

    cfg = GatewayConfig(
        provider_id="provider-a",
        upstream="https://provider-a.invalid",
        declared_models=(
            {"id": "a-model", "provider": "provider-a",
             "account": "shared-account"},
            {"id": "b-model", "provider": "provider-b",
             "account": "shared-account"},
        ),
        account_capacity_limits=(
            {"provider": "provider-a", "account": "shared-account",
             "max_concurrent_requests": 2},
            {"provider": "provider-b", "account": "shared-account",
             "max_concurrent_requests": 3},
        ),
    )

    expected = {
        '["provider-a","shared-account"]': 2,
        '["provider-b","shared-account"]': 3,
    }
    assert compile_physical_capacity_policy(cfg).account_caps == expected
    assert build_capacity_policy_snapshot(cfg)["account_caps"] == expected


def test_prepare_rejection_installs_nothing():
    go = FakeTransport({
        "PreparePolicy": [("ok", {"policy_revision": 1,
                                  "fingerprint": "fp-old",
                                  "valid": False,
                                  "violations": ["gateway_capacity: "
                                                 "must be positive"]})],
    })
    with pytest.raises(CapacityAuthorityError) as ei:
        go.publish_snapshot_policy({"gateway_capacity": 0})
    assert ei.value.code == "policy_rejected"
    assert ops_of(go, "ActivatePolicy") == []
    assert go._validated_revision is None


def test_stale_activate_consumes_nothing():
    go = FakeTransport({
        "PreparePolicy": [("ok", {"policy_revision": 2,
                                  "fingerprint": "fp-new",
                                  "valid": True})],
        "ActivatePolicy": [("err", "STALE_GENERATION",
                            "expected 2, have 3")],
    })
    with pytest.raises(CapacityAuthorityError) as ei:
        go.publish_snapshot_policy(good_snapshot())
    assert ei.value.code == "STALE_GENERATION"
    assert go._validated_revision is None


def test_clean_publish_verifies_and_records():
    go = FakeTransport({
        "PreparePolicy": [("ok", {"policy_revision": 2,
                                  "fingerprint": "fp-new",
                                  "valid": True})],
        "ActivatePolicy": [("ok", {"policy_revision": 3,
                                   "fingerprint": "fp-new",
                                   "dropped": 1})],
    })
    out = go.publish_snapshot_policy(good_snapshot())
    assert out == {"policy_revision": 3, "fingerprint": "fp-new",
                   "dropped": 1}
    assert go._validated_revision == 3
    assert go._policy_revision == 3
    # Fingerprint mismatch between prepare and activate fails.
    go2 = FakeTransport({
        "PreparePolicy": [("ok", {"policy_revision": 2,
                                  "fingerprint": "fp-a",
                                  "valid": True})],
        "ActivatePolicy": [("ok", {"policy_revision": 3,
                                   "fingerprint": "fp-b",
                                   "dropped": 0})],
    })
    with pytest.raises(CapacityAuthorityError) as ei:
        go2.publish_snapshot_policy(good_snapshot())
    assert ei.value.code == "publication_mismatch"
    assert go2._validated_revision is None


def test_validated_stale_acquire_fails_typed_no_retry():
    go = FakeWorkerTransport({
        "Acquire": [("err", "STALE_GENERATION", "stale")],
    })
    go._policy_revision = 3
    go._validated_revision = 3
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request(), timeout_s=1.0)
    assert ei.value.code == "publication_mismatch"
    # No silent retry: exactly one Acquire RPC, no snapshot refresh.
    assert len(ops_of(go, "Acquire")) == 1


def test_bootstrap_acquire_learns_once():
    go = FakeWorkerTransport({
        "Acquire": [("err", "STALE_GENERATION", "stale"),
                    ("ok", {"decision": "admitted",
                            "reservation_id": "rsv-1", "epoch": 1,
                            "policy_revision": 1})],
        "GetHealth": [("ok", {"policy_revision": 1})],
    })
    out = go.acquire(make_request(), timeout_s=1.0)
    assert out.verdict == "admitted"
    assert go._policy_revision == 1
    # A second staleness now fails typed: the bootstrap window is
    # exactly one acquire.
    go.script["Acquire"] = [("err", "STALE_GENERATION", "moved")]
    with pytest.raises(CapacityAuthorityError) as ei:
        go.acquire(make_request("L-pub-2"), timeout_s=1.0)
    assert ei.value.code == "publication_mismatch"
