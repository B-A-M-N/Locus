"""Authenticated admission drain evidence for deployment transactions."""

import copy

import pytest

from gateway.deployment.admission_fence import GatewayAdmissionFence


PID = 101
IDENTITY = {"release_id": "active-1", "commit": "a" * 40}
RECORD = {
    "transaction_id": "transaction-1",
    "previous_active_release": {
        "release_id": "active-1", "commit": "a" * 40,
        "artifact_digest": "b" * 64, "verified": True,
    },
    "preflight_runtime_evidence": {
        "evidence_version": 1, "runtime_generation": 7,
        "serving_authority": "python", "authority_instance_id": None,
        "authority_epoch": None, "policy_revision": None,
        "policy_fingerprint": None,
    },
    "unit_identities": {"fi-gateway.service": {
        "unit": "fi-gateway.service", "scope": "user", "main_pid": PID,
    }},
}


def _status(*, draining=False, active=0, queued=0, mode="python",
            go_draining=False, go_active=0, go_queued=0, recovery=False):
    authority = {"mode": mode, "go": None}
    if mode == "go":
        authority["go"] = {"live": {
            "authority_instance_id": "authority-1", "authority_epoch": 3,
            "policy_revision": 4, "policy_fingerprint": "policy-4",
            "draining": go_draining, "active": go_active,
            "queued": go_queued, "recovery_pending": recovery,
        }}
    return {
        "ok": True, "control_peer_pid": PID,
        "deployment_identity": IDENTITY,
        "deployment_receipt": {
            "release_id": "active-1", "deployed_commit": "a" * 40,
            "artifact_identity": "b" * 64, "artifact_state": "verified",
        },
        "runtime_generation": 7,
        "global_admission_draining": draining,
        "capacity_authority": authority,
        "controllers": {"primary": {
            "draining": draining, "active_upstream": active,
            "queued": queued,
        }},
    }


def _harness(statuses):
    calls = []
    last_status = [None]

    def request(command, arguments=None, *, expected_peer_pid=None):
        calls.append((command, arguments, expected_peer_pid))
        assert expected_peer_pid == PID
        if command == "status":
            if statuses:
                last_status[0] = statuses.pop(0)
            return copy.deepcopy(last_status[0])
        assert command == "drain"
        return {"ok": True, "partial_success": False,
                "control_peer_pid": PID,
                "runtime_generation": 7,
                "deployment_identity": dict(IDENTITY),
                "go_authority": {
                    "draining": True, "authority_instance_id": "authority-1",
                    "authority_epoch": 3, "policy_revision": 4,
                    "policy_fingerprint": "policy-4",
                }}

    return request, calls


def test_drain_and_fence_waits_for_active_work_and_binds_every_readback():
    request, calls = _harness([
        _status(),
        _status(draining=True, active=1),
        _status(draining=True),
    ])
    clock = [0.0]
    fence = GatewayAdmissionFence(
        request=request, monotonic=lambda: clock[0],
        sleep=lambda delay: clock.__setitem__(0, clock[0] + delay),
        timeout_seconds=2, poll_interval_seconds=0.1)

    evidence = fence.drain_and_fence(RECORD)

    assert evidence == {
        "verified": True, "drain_state": "confirmed",
        "ingress_fence_state": "confirmed", "fence_owner": "gateway_admission",
        "control_peer_pid": PID, "runtime_generation": 7,
        "active": 0, "queued": 0, "route_count": 1,
        "serving_authority": "python", "authority_instance_id": None,
        "authority_epoch": None, "policy_revision": None,
        "policy_fingerprint": None,
    }
    assert [call[0] for call in calls] == ["status", "drain", "status", "status"]
    assert all(call[2] == PID for call in calls)


def test_go_fence_requires_sidecar_drain_and_zero_sidecar_counts():
    request, calls = _harness([
        _status(mode="go"),
        _status(mode="go", draining=True, go_draining=True,
                go_active=2, go_queued=1),
        _status(mode="go", draining=True, go_draining=True),
    ])
    clock = [0.0]
    fence = GatewayAdmissionFence(
        request=request, monotonic=lambda: clock[0],
        sleep=lambda delay: clock.__setitem__(0, clock[0] + delay),
        timeout_seconds=2, poll_interval_seconds=0.1)

    record = copy.deepcopy(RECORD)
    record["preflight_runtime_evidence"] = {
        "evidence_version": 1, "runtime_generation": 7,
        "serving_authority": "go", "authority_instance_id": "authority-1",
        "authority_epoch": 3, "policy_revision": 4,
        "policy_fingerprint": "policy-4",
    }
    evidence = fence.drain_and_fence(record)

    assert evidence["serving_authority"] == "go"
    assert evidence["active"] == evidence["queued"] == 0
    assert evidence["authority_instance_id"] == "authority-1"
    assert evidence["authority_epoch"] == 3
    assert [call[0] for call in calls].count("drain") == 1


def test_recovery_fence_is_idempotent_when_admission_is_already_closed():
    request, calls = _harness([
        _status(draining=True), _status(draining=True),
    ])
    evidence = GatewayAdmissionFence(request=request).fence_ingress(RECORD)

    assert evidence["ingress_fence_state"] == "confirmed"
    assert [call[0] for call in calls] == ["status", "status"]


def test_unverified_previous_release_is_not_drained():
    bad = _status()
    bad["deployment_receipt"]["release_id"] = "different"
    request, calls = _harness([bad])

    with pytest.raises(ValueError, match="verified active release"):
        GatewayAdmissionFence(request=request).drain_and_fence(RECORD)
    assert [call[0] for call in calls] == ["status"]


def test_wrong_gateway_pid_is_refused_before_mutation():
    calls = []

    def request(command, arguments=None, *, expected_peer_pid=None):
        calls.append(command)
        return _status()

    record = copy.deepcopy(RECORD)
    record["unit_identities"]["fi-gateway.service"]["main_pid"] = 999

    with pytest.raises(ValueError, match="journaled PID"):
        GatewayAdmissionFence(request=request).drain_and_fence(record)
    assert calls == ["status"]


def test_partial_drain_result_is_not_accepted():
    before = _status()
    calls = []

    def request(command, arguments=None, *, expected_peer_pid=None):
        calls.append(command)
        if command == "status":
            return copy.deepcopy(before)
        return {"ok": True, "partial_success": True,
                "control_peer_pid": PID, "runtime_generation": 7,
                "deployment_identity": IDENTITY}

    with pytest.raises(ValueError, match="complete admission drain"):
        GatewayAdmissionFence(request=request).drain_and_fence(RECORD)
    assert calls == ["status", "drain"]


def test_missing_counts_fail_closed_after_drain():
    before = _status()
    after = _status(draining=True)
    after["controllers"]["primary"].pop("queued")
    request, calls = _harness([before, after])

    with pytest.raises(ValueError, match="valid queued count"):
        GatewayAdmissionFence(request=request).drain_and_fence(RECORD)
    assert [call[0] for call in calls] == ["status", "drain", "status"]


def test_runtime_generation_change_during_drain_is_ambiguous():
    before = _status()
    after = _status(draining=True)
    after["runtime_generation"] = 8
    request, calls = _harness([before, after])

    with pytest.raises(ValueError, match="generation changed while draining"):
        GatewayAdmissionFence(request=request).drain_and_fence(RECORD)
    assert [call[0] for call in calls] == ["status", "drain", "status"]


def test_go_authority_identity_change_during_drain_is_ambiguous():
    before = _status(mode="go")
    after = _status(mode="go", draining=True, go_draining=True)
    after["capacity_authority"]["go"]["live"]["authority_instance_id"] = "authority-2"
    request, calls = _harness([before, after])
    record = copy.deepcopy(RECORD)
    record["preflight_runtime_evidence"] = {
        "evidence_version": 1, "runtime_generation": 7,
        "serving_authority": "go", "authority_instance_id": "authority-1",
        "authority_epoch": 3, "policy_revision": 4,
        "policy_fingerprint": "policy-4",
    }

    with pytest.raises(ValueError, match="serving authority changed"):
        GatewayAdmissionFence(request=request).drain_and_fence(record)
    assert [call[0] for call in calls] == ["status", "drain", "status"]


def test_drain_timeout_keeps_ingress_fenced_and_reports_remaining_work():
    request, calls = _harness([_status(), _status(draining=True, active=1)])
    clock = [0.0]
    fence = GatewayAdmissionFence(
        request=request, monotonic=lambda: clock[0],
        sleep=lambda delay: clock.__setitem__(0, clock[0] + delay),
        timeout_seconds=0.2, poll_interval_seconds=0.1)

    with pytest.raises(TimeoutError, match="active work remains"):
        fence.drain_and_fence(RECORD)
    assert [call[0] for call in calls] == [
        "status", "drain", "status", "status", "status",
    ]
