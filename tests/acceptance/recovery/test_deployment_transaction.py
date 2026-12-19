"""Fault-injected ordering tests for the journaled deployment controller."""

from pathlib import Path
import json
import threading

import pytest

from gateway.deployment import (
    DeploymentState,
    create_transaction,
    load_transaction,
    recover,
    rollback,
    transition_transaction,
    upgrade,
)


class Operations:
    def __init__(self, path: Path, *, fail_at="", fail_rollback=False):
        self.path = path
        self.fail_at = fail_at
        self.fail_rollback = fail_rollback
        self.calls = []

    def _call(self, name, record, result):
        observed = load_transaction(self.path)
        self.calls.append((name, observed["state"]))
        if name == self.fail_at:
            raise RuntimeError("synthetic operation failure")
        if name == "fence_ingress":
            assert observed["state"] in {
                DeploymentState.ROLLING_BACK.value,
                DeploymentState.RECOVERY_REQUIRED.value,
            }
        return result

    def preflight(self):
        return {
            "candidate_release_identity": {
                "release_id": "candidate-2", "commit": "b" * 40,
                "artifact_digest": "c" * 64, "verified": False,
                "release_root": "/releases/candidate-2",
            },
            "previous_active_release": {
                "release_id": "previous-1", "commit": "a" * 40,
                "artifact_digest": "d" * 64, "verified": True,
                "release_root": "/releases/previous-1",
            },
            "unit_identities": {"fi-gateway.service": {
                "unit": "fi-gateway.service", "user": "bamn",
                "main_pid": 123, "active_state": "active",
            }},
            "effective_commands": {"fi-gateway.service": [
                "/releases/previous-1/venv/bin/python", "ops/launch_locus.py",
            ]},
            "configuration_checks": {"unit_identity": "PASS"},
            "credential_presence_checks": {"status_secret_present": True},
            "preflight_runtime_evidence": {
                "evidence_version": 1, "runtime_generation": 7,
                "serving_authority": "python", "authority_instance_id": None,
                "authority_epoch": None, "policy_revision": None,
                "policy_fingerprint": None,
            },
        }

    @staticmethod
    def identity(release_id):
        return {
            "release_id": release_id,
            "commit": "b" * 40 if release_id == "candidate-2" else "a" * 40,
            "artifact_digest": "c" * 64 if release_id == "candidate-2" else "d" * 64,
            "verified": True,
            "release_root": f"/releases/{release_id}",
        }

    @staticmethod
    def unit_snapshot(release_id):
        return {
            "unit_identities": {"fi-gateway.service": {
                "unit": "fi-gateway.service", "user": "bamn",
                "main_pid": 222 if release_id == "candidate-2" else 123,
                "active_state": "active",
            }},
            "effective_commands": {"fi-gateway.service": [
                f"/releases/{release_id}/venv/bin/python", "ops/launch_locus.py",
            ]},
        }

    @staticmethod
    def fence_evidence(record):
        units = record.get("unit_identities", {})
        gateway = units.get("fi-gateway.service", {})
        return {
            "fence_owner": "gateway_admission",
            "control_peer_pid": gateway.get("main_pid", 123),
            "runtime_generation": 7, "serving_authority": "python",
            "active": 0, "queued": 0, "route_count": 1,
            "authority_instance_id": None, "authority_epoch": None,
            "policy_revision": None, "policy_fingerprint": None,
        }

    def stage_and_qualify(self, record):
        return self._call("stage_and_qualify", record, {
            "verified": True,
            "candidate_release_identity": self.identity("candidate-2"),
        })

    def record_rollback_checkpoint(self, record):
        return self._call("record_rollback_checkpoint", record, {
            "verified": True, "release_identity": self.identity("previous-1"),
            "evidence_id": "checkpoint-previous-1",
            "recovery_reference": "/state/locus/previous-unit.json",
        })

    def drain_and_fence(self, record):
        return self._call("drain_and_fence", record, {
            "verified": True, "drain_state": "confirmed",
            "ingress_fence_state": "confirmed",
            **self.fence_evidence(record),
        })

    def activate_paused(self, record):
        return self._call("activate_paused", record, {
            "verified": True, **self.unit_snapshot("candidate-2"),
        })

    def verify_paused_candidate(self, record):
        return self._call("verify_paused_candidate", record, {
            "verified": True, "release_identity": self.identity("candidate-2"),
        })

    def authorize_candidate(self, record):
        return self._call("authorize_candidate", record, {
            "verified": True, "evidence_id": "candidate-authorization-verified",
        })

    def resume_candidate(self, record):
        return self._call("resume_candidate", record, {"verified": True})

    def verify_serving_candidate(self, record):
        return self._call("verify_serving_candidate", record, {
            "verified": True, "release_identity": self.identity("candidate-2"),
            "evidence_id": "candidate-serving-verified",
            **self.unit_snapshot("candidate-2"),
        })

    def fence_ingress(self, record):
        return self._call("fence_ingress", record, {
            "verified": True, "drain_state": "confirmed",
            "ingress_fence_state": "confirmed",
            **self.fence_evidence(record),
        })

    def restore_previous_paused(self, record):
        if self.fail_rollback:
            return self._call("restore_previous_paused", record, {"verified": False})
        return self._call("restore_previous_paused", record, {
            "verified": True, "release_identity": self.identity("previous-1"),
            **self.unit_snapshot("previous-1"),
        })

    def verify_paused_previous(self, record):
        return self._call("verify_paused_previous", record, {
            "verified": True, "release_identity": self.identity("previous-1"),
            "evidence_id": "previous-paused-verified",
            **self.unit_snapshot("previous-1"),
        })

    def resume_previous(self, record):
        return self._call("resume_previous", record, {"verified": True})

    def verify_serving_previous(self, record):
        return self._call("verify_serving_previous", record, {
            "verified": True, "release_identity": self.identity("previous-1"),
            "evidence_id": "previous-serving-verified",
            **self.unit_snapshot("previous-1"),
        })


class RollbackOperations(Operations):
    def preflight_rollback(self, active_record):
        current = dict(active_record["candidate_release_identity"])
        target = dict(active_record["previous_active_release"])
        target["verified"] = False
        return {
            "candidate_release_identity": target,
            "previous_active_release": current,
            "unit_identities": active_record["unit_identities"],
            "effective_commands": active_record["effective_commands"],
            "configuration_checks": active_record["configuration_checks"],
            "credential_presence_checks": active_record["credential_presence_checks"],
            "preflight_runtime_evidence": active_record["preflight_runtime_evidence"],
        }

    def stage_and_qualify(self, record):
        return self._call("stage_and_qualify", record, {
            "verified": True,
            "candidate_release_identity": self.identity("previous-1"),
        })

    def record_rollback_checkpoint(self, record):
        return self._call("record_rollback_checkpoint", record, {
            "verified": True, "release_identity": self.identity("candidate-2"),
            "evidence_id": "checkpoint-candidate-2",
            "recovery_reference": "/state/locus/candidate-unit.json",
        })

    def activate_paused(self, record):
        return self._call("activate_paused", record, {
            "verified": True, **self.unit_snapshot("previous-1"),
        })

    def verify_paused_candidate(self, record):
        return self._call("verify_paused_candidate", record, {
            "verified": True, "release_identity": self.identity("previous-1"),
        })

    def verify_serving_candidate(self, record):
        return self._call("verify_serving_candidate", record, {
            "verified": True, "release_identity": self.identity("previous-1"),
            "evidence_id": "rollback-target-serving-verified",
            **self.unit_snapshot("previous-1"),
        })

    def restore_previous_paused(self, record):
        if self.fail_rollback:
            return self._call("restore_previous_paused", record, {"verified": False})
        return self._call("restore_previous_paused", record, {
            "verified": True, "release_identity": self.identity("candidate-2"),
            **self.unit_snapshot("candidate-2"),
        })

    def verify_paused_previous(self, record):
        return self._call("verify_paused_previous", record, {
            "verified": True, "release_identity": self.identity("candidate-2"),
            "evidence_id": "rollback-current-paused-verified",
            **self.unit_snapshot("candidate-2"),
        })

    def verify_serving_previous(self, record):
        return self._call("verify_serving_previous", record, {
            "verified": True, "release_identity": self.identity("candidate-2"),
            "evidence_id": "rollback-current-serving-verified",
            **self.unit_snapshot("candidate-2"),
        })


def test_upgrade_orders_durable_transitions_before_host_effects(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path)

    result = upgrade(path, operations)

    record = load_transaction(path)
    assert result["ok"] is True
    assert result["state"] == "ACTIVE"
    assert record["state"] == "ACTIVE"
    assert record["candidate_permit"] == {
        "verified": True,
        "evidence_id": "candidate-authorization-verified",
    }
    assert record["drain_fence_evidence"] == {
        "evidence_version": 1,
        **{**operations.fence_evidence(record), "control_peer_pid": 123},
    }
    assert [event["state"] for event in record["events"]] == [
        "PREFLIGHT", "STAGED", "CHECKPOINTED", "DRAINING", "DRAINED", "ACTIVATING",
        "VERIFYING", "ACTIVATION_AUTHORIZED", "ACTIVE",
    ]
    assert operations.calls == [
        ("stage_and_qualify", "PREFLIGHT"),
        ("record_rollback_checkpoint", "STAGED"),
        ("drain_and_fence", "DRAINING"),
        ("activate_paused", "ACTIVATING"),
        ("verify_paused_candidate", "VERIFYING"),
        ("authorize_candidate", "VERIFYING"),
        ("resume_candidate", "ACTIVATION_AUTHORIZED"),
        ("verify_serving_candidate", "ACTIVATION_AUTHORIZED"),
    ]
    assert record["activation_result"] == {
        "verified": True, "release_id": "candidate-2",
        "evidence_id": "candidate-serving-verified",
    }
    assert record["configuration_checks"]["rollback_checkpoint"] == "VERIFIED"
    assert record["rollback_checkpoint"]["evidence_id"] == "checkpoint-previous-1"
    assert record["rollback_checkpoint"]["recovery_reference"] == (
        "/state/locus/previous-unit.json")
    assert record["unit_identities"]["fi-gateway.service"]["main_pid"] == 222
    assert record["effective_commands"]["fi-gateway.service"][0].startswith(
        "/releases/candidate-2/")
    assert record["pre_activation_unit_identities"]["fi-gateway.service"][
        "main_pid"] == 123
    assert record["pre_activation_effective_commands"]["fi-gateway.service"][
        0].startswith("/releases/previous-1/")


def test_upgrade_journals_planned_identity_then_pins_staged_artifact(tmp_path):
    class PlannedCandidate(Operations):
        def preflight(self):
            facts = super().preflight()
            facts["candidate_release_identity"].pop("artifact_digest")
            return facts

    path = tmp_path / "deployment.json"
    operations = PlannedCandidate(path)

    result = upgrade(path, operations)

    record = load_transaction(path)
    assert result["ok"] is True
    assert record["state"] == "ACTIVE"
    assert record["events"][0]["state"] == "PREFLIGHT"
    assert record["candidate_release_identity"] == Operations.identity("candidate-2")


@pytest.mark.parametrize("mismatch_at", [
    "verify_paused_candidate", "verify_serving_candidate",
])
def test_partial_plan_cannot_hide_artifact_change_after_staging(tmp_path, mismatch_at):
    class ChangedLiveArtifact(Operations):
        def _changed_identity(self):
            changed = self.identity("candidate-2")
            changed["artifact_digest"] = "f" * 64
            return {"verified": True, "release_identity": changed}

        def preflight(self):
            facts = super().preflight()
            facts["candidate_release_identity"].pop("artifact_digest")
            return facts

        def verify_paused_candidate(self, record):
            result = (self._changed_identity() if mismatch_at == "verify_paused_candidate"
                      else {"verified": True,
                            "release_identity": self.identity("candidate-2")})
            return self._call("verify_paused_candidate", record, result)

        def verify_serving_candidate(self, record):
            result = (self._changed_identity() if mismatch_at == "verify_serving_candidate"
                      else {"verified": True,
                            "release_identity": self.identity("candidate-2"),
                            "evidence_id": "candidate-serving-verified",
                            **self.unit_snapshot("candidate-2")})
            return self._call("verify_serving_candidate", record, result)

    path = tmp_path / "deployment.json"
    operations = ChangedLiveArtifact(path)

    result = upgrade(path, operations)

    record = load_transaction(path)
    assert result["ok"] is False
    assert result["rolled_back"] is True
    assert record["state"] == "ACTIVE"
    assert record["activation_result"]["verified"] is False
    assert record["rollback_result"]["verified"] is True


def test_upgrade_failure_restores_previous_release_and_records_it(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path, fail_at="verify_serving_candidate")

    result = upgrade(path, operations)

    record = load_transaction(path)
    assert result["ok"] is False
    assert result["rolled_back"] is True
    assert record["state"] == "ACTIVE"
    assert record["rollback_result"]["verified"] is True
    assert record["rollback_result"]["release_id"] == "previous-1"
    names = [name for name, _state in operations.calls]
    assert names.index("fence_ingress") < names.index("restore_previous_paused")
    assert names.index("restore_previous_paused") < names.index("verify_paused_previous")
    assert names.index("verify_paused_previous") < names.index("resume_previous")
    assert names.index("resume_previous") < names.index("verify_serving_previous")
    assert record["rollback_paused_evidence"] == {
        "verified": True,
        "release_id": "previous-1",
        "evidence_id": "previous-paused-verified",
    }


def test_failed_paused_previous_readback_never_resumes_rollback_target(tmp_path):
    class PausedReadbackFails(Operations):
        def verify_paused_previous(self, record):
            return self._call("verify_paused_previous", record, {
                "verified": False,
            })

    path = tmp_path / "deployment.json"
    operations = PausedReadbackFails(
        path, fail_at="verify_serving_candidate")

    result = upgrade(path, operations)

    record = load_transaction(path)
    names = [name for name, _state in operations.calls]
    assert result["rolled_back"] is False
    assert record["state"] == "RECOVERY_REQUIRED"
    assert "resume_previous" not in names
    assert record["rollback_paused_evidence"] is None


def test_interrupted_after_pause_receipt_reverifies_before_resume(tmp_path):
    class InterruptOnceAfterPause(Operations):
        def __init__(self, path):
            super().__init__(path, fail_at="verify_serving_candidate")
            self.interrupt_resume = True

        def resume_previous(self, record):
            assert record["rollback_paused_evidence"]["verified"] is True
            if self.interrupt_resume:
                self.interrupt_resume = False
                return self._call("resume_previous", record, {"verified": False})
            return super().resume_previous(record)

    path = tmp_path / "deployment.json"
    operations = InterruptOnceAfterPause(path)

    first = upgrade(path, operations)
    interrupted = load_transaction(path)
    assert first["state"] == "RECOVERY_REQUIRED"
    assert interrupted["rollback_paused_evidence"]["verified"] is True

    recovered = recover(path, operations)

    journal = load_transaction(path)
    assert recovered["recovered"] is True
    assert journal["state"] == "ACTIVE"
    assert journal["rollback_result"]["release_id"] == "previous-1"


def test_new_rollback_history_rejects_removed_pause_receipt(tmp_path):
    path = tmp_path / "deployment.json"
    result = upgrade(
        path, Operations(path, fail_at="verify_serving_candidate"))
    assert result["rolled_back"] is True
    record = load_transaction(path)
    assert sum(event["state"] == "ROLLING_BACK"
               for event in record["events"]) > 1
    record.pop("rollback_paused_evidence")
    path.write_text(json.dumps(record), encoding="utf-8")

    with pytest.raises(ValueError, match="paused-release evidence"):
        load_transaction(path)


def test_explicit_rollback_creates_a_new_transaction_and_archives_active(tmp_path):
    path = tmp_path / "deployment.json"
    upgrade(path, Operations(path))
    active = load_transaction(path)
    rollback_ops = RollbackOperations(path)

    result = rollback(path, rollback_ops)

    record = load_transaction(path)
    archive = path.parent / (path.name + ".history") / (active["transaction_id"] + ".json")
    assert result["ok"] is True
    assert record["transaction_id"] != active["transaction_id"]
    assert record["operation"] == "rollback"
    assert record["state"] == "ACTIVE"
    assert record["candidate_release_identity"]["release_id"] == "previous-1"
    assert record["previous_active_release"]["release_id"] == "candidate-2"
    assert load_transaction(archive) == active
    assert [name for name, _state in rollback_ops.calls] == [
        "stage_and_qualify", "record_rollback_checkpoint", "drain_and_fence",
        "activate_paused", "verify_paused_candidate", "authorize_candidate",
        "resume_candidate", "verify_serving_candidate",
    ]


def test_explicit_rollback_refuses_when_live_identity_changed(tmp_path):
    path = tmp_path / "deployment.json"
    upgrade(path, Operations(path))
    original_id = load_transaction(path)["transaction_id"]

    class MismatchedLiveIdentity(RollbackOperations):
        def preflight_rollback(self, active_record):
            facts = super().preflight_rollback(active_record)
            facts["previous_active_release"] = dict(facts["previous_active_release"])
            facts["previous_active_release"]["artifact_digest"] = "e" * 64
            return facts

    with pytest.raises(ValueError, match="does not match"):
        rollback(path, MismatchedLiveIdentity(path))
    assert load_transaction(path)["transaction_id"] == original_id


def test_explicit_rollback_refuses_failed_candidate_after_automatic_rollback(tmp_path):
    path = tmp_path / "deployment.json"
    failed_upgrade = Operations(path, fail_at="verify_serving_candidate")
    result = upgrade(path, failed_upgrade)
    assert result["rolled_back"] is True
    active = load_transaction(path)

    with pytest.raises(ValueError, match="automatic rollback history"):
        rollback(path, RollbackOperations(path))

    assert load_transaction(path) == active


def test_explicit_rollback_failure_restores_current_release(tmp_path):
    path = tmp_path / "deployment.json"
    upgrade(path, Operations(path))
    operations = RollbackOperations(path, fail_at="verify_serving_candidate")

    result = rollback(path, operations)

    record = load_transaction(path)
    assert result["rolled_back"] is True
    assert record["state"] == "ACTIVE"
    assert record["rollback_result"]["release_id"] == "candidate-2"


def test_drain_failure_records_recovery_before_rollback(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path, fail_at="drain_and_fence")

    result = upgrade(path, operations)

    record = load_transaction(path)
    states = [event["state"] for event in record["events"]]
    assert result["rolled_back"] is True
    assert states[states.index("DRAINING") + 1:states.index("ROLLING_BACK") + 1] == [
        "RECOVERY_REQUIRED", "ROLLING_BACK",
    ]
    assert record["drain_state"] == "restored"


def test_failed_rollback_stays_recovery_required_and_does_not_resume(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path, fail_at="verify_serving_candidate", fail_rollback=True)

    result = upgrade(path, operations)

    assert result["rolled_back"] is False
    record = load_transaction(path)
    assert record["state"] == "RECOVERY_REQUIRED"
    assert not any(name == "resume_previous" for name, _state in operations.calls)


def test_rollback_requires_explicit_ingress_fence_confirmation(tmp_path):
    class UnconfirmedFence(Operations):
        def fence_ingress(self, record):
            return self._call("fence_ingress", record, {"verified": True})

    path = tmp_path / "deployment.json"
    operations = UnconfirmedFence(path, fail_at="verify_serving_candidate")
    result = upgrade(path, operations)

    record = load_transaction(path)
    assert result["state"] == "RECOVERY_REQUIRED"
    assert record["state"] == "RECOVERY_REQUIRED"
    assert not any(name in {"restore_previous_paused", "resume_previous"}
                   for name, _state in operations.calls)


def test_upgrade_requires_verified_previous_release_before_journaling(tmp_path):
    class NoPrevious(Operations):
        def preflight(self):
            facts = super().preflight()
            facts["previous_active_release"] = None
            return facts

    path = tmp_path / "deployment.json"
    with pytest.raises(ValueError, match="previously verified"):
        upgrade(path, NoPrevious(path))
    assert not path.exists()


def test_upgrade_rejects_same_release_label_with_changed_artifact(tmp_path):
    class ChangedArtifact(Operations):
        def stage_and_qualify(self, record):
            changed = self.identity("candidate-2")
            changed["artifact_digest"] = "f" * 64
            return self._call("stage_and_qualify", record, {
                "verified": True, "candidate_release_identity": changed,
            })

    path = tmp_path / "deployment.json"
    operations = ChangedArtifact(path)
    result = upgrade(path, operations)
    record = load_transaction(path)
    assert result["state"] == "RECOVERY_REQUIRED"
    assert record["state"] == "RECOVERY_REQUIRED"
    assert not any(name in {"drain_and_fence", "activate_paused"}
                   for name, _state in operations.calls)


def test_recover_interrupted_verification_restores_recorded_previous_release(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path)
    facts = operations.preflight()
    record = create_transaction(
        path,
        candidate_release_identity=facts["candidate_release_identity"],
        previous_active_release=facts["previous_active_release"],
        unit_identities=facts["unit_identities"],
        effective_commands=facts["effective_commands"],
        configuration_checks=facts["configuration_checks"],
        credential_presence_checks=facts["credential_presence_checks"],
        preflight_runtime_evidence=facts["preflight_runtime_evidence"],
    )
    record = transition_transaction(
        path, DeploymentState.STAGED,
        updates={"candidate_release_identity": Operations.identity("candidate-2")},
        expected_revision=record["revision"])
    previous_identity = record["previous_active_release"]
    checks = dict(record["configuration_checks"])
    checks["rollback_checkpoint"] = "VERIFIED"
    record = transition_transaction(
        path, DeploymentState.DRAINING,
        updates={
            "drain_state": "requested", "ingress_fence_state": "requested",
            "configuration_checks": checks,
            "rollback_checkpoint": {
                "verified": True, "release_identity": previous_identity,
                "evidence_id": "checkpoint-previous-1",
                "recovery_reference": "/state/locus/previous-unit.json",
            },
        },
        expected_revision=record["revision"])
    record = transition_transaction(
        path, DeploymentState.DRAINED,
        updates={"drain_state": "confirmed", "ingress_fence_state": "confirmed",
                 "drain_fence_evidence": {
                     "evidence_version": 1, **Operations.fence_evidence(record),
                 }},
        expected_revision=record["revision"])
    record = transition_transaction(
        path, DeploymentState.ACTIVATING, expected_revision=record["revision"])
    transition_transaction(
        path, DeploymentState.VERIFYING,
        updates={"activation_result": {"verified": False,
                                        "reason_code": "candidate_paused_pending"}},
        expected_revision=record["revision"])

    result = recover(path, operations)

    journal = load_transaction(path)
    assert result["recovered"] is True
    assert journal["state"] == "ACTIVE"
    assert journal["rollback_result"]["release_id"] == "previous-1"
    assert operations.calls[0] == ("fence_ingress", "ROLLING_BACK")


def test_recover_staged_reuses_checkpoint_before_rollback(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path)
    facts = operations.preflight()
    record = create_transaction(
        path,
        candidate_release_identity=facts["candidate_release_identity"],
        previous_active_release=facts["previous_active_release"],
        unit_identities=facts["unit_identities"],
        effective_commands=facts["effective_commands"],
        configuration_checks=facts["configuration_checks"],
        credential_presence_checks=facts["credential_presence_checks"],
        preflight_runtime_evidence=facts["preflight_runtime_evidence"],
    )
    record = transition_transaction(
        path, DeploymentState.STAGED,
        updates={"candidate_release_identity": Operations.identity("candidate-2")},
        expected_revision=record["revision"])
    # Simulate checkpoint files committed but a crash before the checkpoint
    # receipt is journaled. The adapter uses the transaction ID to reuse them.
    orphan = operations.record_rollback_checkpoint(record)
    assert orphan["verified"] is True

    result = recover(path, operations)

    journal = load_transaction(path)
    assert result["recovered"] is True
    assert journal["state"] == "ACTIVE"
    assert "CHECKPOINTED" in [event["state"] for event in journal["events"]]
    assert len([name for name, _state in operations.calls
                if name == "record_rollback_checkpoint"]) == 2


def test_recover_legacy_journal_without_unit_snapshot_stays_fenced(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path)
    facts = operations.preflight()
    record = create_transaction(
        path,
        candidate_release_identity=facts["candidate_release_identity"],
        previous_active_release=facts["previous_active_release"],
        unit_identities=facts["unit_identities"],
        effective_commands=facts["effective_commands"],
        configuration_checks=facts["configuration_checks"],
        credential_presence_checks=facts["credential_presence_checks"],
        preflight_runtime_evidence=facts["preflight_runtime_evidence"],
    )
    record = transition_transaction(
        path, DeploymentState.STAGED,
        updates={"candidate_release_identity": Operations.identity("candidate-2")},
        expected_revision=record["revision"])
    previous_identity = record["previous_active_release"]
    checks = dict(record["configuration_checks"])
    checks["rollback_checkpoint"] = "VERIFIED"
    record = transition_transaction(
        path, DeploymentState.DRAINING,
        updates={
            "drain_state": "requested", "ingress_fence_state": "requested",
            "configuration_checks": checks,
            "rollback_checkpoint": {
                "verified": True, "release_identity": previous_identity,
                "evidence_id": "checkpoint-previous-1",
                "recovery_reference": "/state/locus/previous-unit.json",
            },
        },
        expected_revision=record["revision"])
    record = transition_transaction(
        path, DeploymentState.DRAINED,
        updates={"drain_state": "confirmed", "ingress_fence_state": "confirmed",
                 "drain_fence_evidence": {
                     "evidence_version": 1, **Operations.fence_evidence(record),
                 }},
        expected_revision=record["revision"])
    record = transition_transaction(
        path, DeploymentState.ACTIVATING, expected_revision=record["revision"])
    record = transition_transaction(
        path, DeploymentState.VERIFYING,
        updates={"activation_result": {"verified": False,
                                        "reason_code": "candidate_paused_pending"}},
        expected_revision=record["revision"])
    record.pop("pre_activation_unit_identities")
    record.pop("pre_activation_effective_commands")
    path.write_text(json.dumps(record), encoding="utf-8")

    result = recover(path, operations)

    journal = load_transaction(path)
    assert result["state"] == "RECOVERY_REQUIRED"
    assert journal["ingress_fence_state"] == "confirmed"
    assert ("restore_previous_paused", "ROLLING_BACK") not in operations.calls
    assert ("resume_previous", "ROLLING_BACK") not in operations.calls
    assert journal["rollback_result"]["reason_code"] == "valueerror"


def test_recovery_without_previous_release_still_confirms_ingress_fence(tmp_path):
    path = tmp_path / "deployment.json"
    facts = Operations(path).preflight()
    create_transaction(
        path,
        candidate_release_identity=facts["candidate_release_identity"],
        previous_active_release=None,
        unit_identities=facts["unit_identities"],
        effective_commands=facts["effective_commands"],
        configuration_checks=facts["configuration_checks"],
        credential_presence_checks=facts["credential_presence_checks"],
        preflight_runtime_evidence=facts["preflight_runtime_evidence"],
    )
    operations = Operations(path)

    result = recover(path, operations)

    record = load_transaction(path)
    assert result["state"] == "RECOVERY_REQUIRED"
    assert result["ingress_fenced"] is True
    assert record["ingress_fence_state"] == "confirmed"
    assert not any(name == "resume_previous" for name, _state in operations.calls)


def test_concurrent_recovery_runs_serialize_host_effects(tmp_path):
    path = tmp_path / "deployment.json"
    operations = Operations(path)
    facts = operations.preflight()
    record = create_transaction(
        path,
        candidate_release_identity=facts["candidate_release_identity"],
        previous_active_release=facts["previous_active_release"],
        unit_identities=facts["unit_identities"],
        effective_commands=facts["effective_commands"],
        configuration_checks=facts["configuration_checks"],
        credential_presence_checks=facts["credential_presence_checks"],
        preflight_runtime_evidence=facts["preflight_runtime_evidence"],
    )
    record = transition_transaction(
        path, DeploymentState.RECOVERY_REQUIRED,
        updates={"activation_result": {"verified": False,
                                        "reason_code": "interrupted_transaction"}},
        expected_revision=record["revision"])

    entered_fence = threading.Event()
    release_fence = threading.Event()
    second_started = threading.Event()

    class BlockingOperations(Operations):
        def fence_ingress(self, current):
            result = super().fence_ingress(current)
            entered_fence.set()
            assert release_fence.wait(5)
            return result

    operations = BlockingOperations(path)
    results = []
    first = threading.Thread(target=lambda: results.append(recover(path, operations)))
    first.start()
    assert entered_fence.wait(5)

    def run_second():
        second_started.set()
        results.append(recover(path, operations))

    second = threading.Thread(target=run_second)
    second.start()
    assert second_started.wait(5)
    assert sum(name == "fence_ingress" for name, _state in operations.calls) == 1
    release_fence.set()
    first.join(5)
    second.join(5)
    assert not first.is_alive() and not second.is_alive()
    assert sum(name == "fence_ingress" for name, _state in operations.calls) == 1
    assert load_transaction(path)["state"] == "ACTIVE"


def test_recovery_serializes_against_a_new_upgrade(tmp_path):
    path = tmp_path / "deployment.json"
    seed = Operations(path)
    facts = seed.preflight()
    record = create_transaction(
        path,
        candidate_release_identity=facts["candidate_release_identity"],
        previous_active_release=facts["previous_active_release"],
        unit_identities=facts["unit_identities"],
        effective_commands=facts["effective_commands"],
        configuration_checks=facts["configuration_checks"],
        credential_presence_checks=facts["credential_presence_checks"],
        preflight_runtime_evidence=facts["preflight_runtime_evidence"],
    )
    transition_transaction(
        path, DeploymentState.RECOVERY_REQUIRED,
        updates={"activation_result": {"verified": False,
                                        "reason_code": "interrupted_transaction"}},
        expected_revision=record["revision"])

    entered_fence = threading.Event()
    release_fence = threading.Event()
    second_started = threading.Event()
    upgrade_preflight = threading.Event()

    class BlockingOperations(Operations):
        def fence_ingress(self, current):
            result = super().fence_ingress(current)
            entered_fence.set()
            assert release_fence.wait(5)
            return result

    recovery_operations = BlockingOperations(path)

    class UpgradeOperationsWithSignal(Operations):
        def preflight(self):
            upgrade_preflight.set()
            return super().preflight()

    upgrade_operations = UpgradeOperationsWithSignal(path)
    results = []
    recovery_thread = threading.Thread(
        target=lambda: results.append(recover(path, recovery_operations)))
    recovery_thread.start()
    assert entered_fence.wait(5)

    def run_upgrade():
        second_started.set()
        results.append(upgrade(path, upgrade_operations))

    upgrade_thread = threading.Thread(target=run_upgrade)
    upgrade_thread.start()
    assert second_started.wait(5)
    assert not upgrade_preflight.is_set()
    release_fence.set()
    recovery_thread.join(5)
    upgrade_thread.join(5)
    assert not recovery_thread.is_alive() and not upgrade_thread.is_alive()
    assert upgrade_preflight.is_set()
    assert results[-1]["ok"] is True
    assert load_transaction(path)["candidate_release_identity"]["release_id"] == (
        "candidate-2")
