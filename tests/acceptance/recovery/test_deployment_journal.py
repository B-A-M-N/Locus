import json
import hashlib
import os
import threading

import pytest

from gateway.deployment.journal import (
    DeploymentState,
    create_transaction,
    load_transaction,
    list_transaction_history,
    transition_transaction,
    write_transaction,
    _validate_unit_identities,
    reconcile_superseded_transaction,
    reconcile_legacy_stage_transaction,
)
from gateway.deployment.locking import deployment_execution_lock


def _create(path):
    return create_transaction(
        path,
        candidate_release_identity={"release_id": "candidate", "commit": "a" * 40},
        previous_active_release={"release_id": "previous", "commit": "b" * 40,
                                 "artifact_digest": "e" * 64, "verified": True},
        unit_identities={"fi-gateway.service": {
            "unit": "fi-gateway.service", "scope": "user",
            "user": "locus", "main_pid": 101,
        }},
        effective_commands={"fi-gateway.service": "/release/venv/bin/python -m locus_gateway"},
        configuration_checks={"valid": True},
        credential_presence_checks={"provider_key_configured": True},
        preflight_runtime_evidence={
            "evidence_version": 1, "runtime_generation": 7,
            "serving_authority": "python", "authority_instance_id": None,
            "authority_epoch": None, "policy_revision": None,
            "policy_fingerprint": None,
        },
    )


def _staged_candidate(release_id="candidate"):
    return {
        "release_id": release_id,
        "commit": "a" * 40,
        "artifact_digest": "c" * 64,
        "verified": True,
        "release_root": f"/releases/{release_id}",
    }


def _checkpoint_updates(path):
    previous = load_transaction(path)["previous_active_release"]
    checks = dict(load_transaction(path)["configuration_checks"])
    checks["rollback_checkpoint"] = "VERIFIED"
    return {
        "rollback_checkpoint": {
            "verified": True,
            "release_identity": dict(previous),
            "evidence_id": "checkpoint-previous",
            "recovery_reference": "/state/locus/previous.json",
        },
        "configuration_checks": checks,
    }


def _drain_fence_evidence():
    return {
        "evidence_version": 1, "fence_owner": "gateway_admission",
        "control_peer_pid": 101, "runtime_generation": 7,
        "serving_authority": "python", "active": 0, "queued": 0,
        "route_count": 1,
        "authority_instance_id": None, "authority_epoch": None,
        "policy_revision": None, "policy_fingerprint": None,
    }


def _recovery_required(path):
    record = _create(path)
    record = transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=record["revision"])
    record = transition_transaction(
        path, DeploymentState.DRAINING, updates=_checkpoint_updates(path),
        expected_revision=record["revision"])
    return transition_transaction(
        path, DeploymentState.RECOVERY_REQUIRED,
        expected_revision=record["revision"])


def _supersession_evidence():
    return {
        "current_unit": {
            "unit": "fi-gateway.service", "main_pid": 202,
            "executable": "/releases/current/venv/bin/python",
            "active_state": "active",
        },
        "current_release": {
            "release_id": "serving-release", "commit": "d" * 40,
            "artifact_digest": "a" * 64, "verified": True, "pid": 202,
        },
        "candidate_overrides": {
            "checked": True,
            "inspected_paths": ["/etc/systemd/system/fi-gateway.service.d"],
            "active_paths": [],
        },
        "configuration": {
            "verified": True, "digest": "c" * 64,
            "live_routes": ["one", "two", "three"],
            "configured_routes": ["one", "two", "three"],
        },
        "rollback": {
            "verified": True, "recoverable": True,
            "release_id": "previous", "commit": "b" * 40,
            "artifact_digest": "e" * 64,
            "recovery_reference": "/state/locus/previous.json",
        },
    }


def _reconcile(path, record, *, evidence=None, **overrides):
    kwargs = {
        "expected_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "expected_revision": record["revision"],
        "evidence": evidence or _supersession_evidence(),
        "reason": "Host state independently verified after abandoned deployment",
        "operator_id": "operator-1",
        "approval_ref": "approval-1",
        "authorized": True,
    }
    kwargs.update(overrides)
    return reconcile_superseded_transaction(path, **kwargs)


def test_unit_identity_scope_is_validated_when_present():
    _validate_unit_identities({"gateway": {"scope": "user"}})
    _validate_unit_identities({"worker": {"scope": "system"}})
    with pytest.raises(ValueError, match="scope must be user or system"):
        _validate_unit_identities({"gateway": {"scope": "global"}})
    with pytest.raises(ValueError, match="scope must be user or system"):
        _validate_unit_identities({"gateway": {"scope": ["user"]}})


def test_unit_daemon_reload_state_is_validated_when_present():
    _validate_unit_identities({"gateway": {"daemon_reload_required": False}})
    with pytest.raises(ValueError, match="daemon reload state must be boolean"):
        _validate_unit_identities({"gateway": {"daemon_reload_required": "no"}})


def test_new_transactions_preserve_immutable_pre_activation_unit_identity(tmp_path):
    path = tmp_path / "transaction.json"
    record = _create(path)
    assert record["pre_activation_unit_identities"] == record["unit_identities"]
    assert record["pre_activation_effective_commands"] == record["effective_commands"]

    changed = {**record["pre_activation_unit_identities"]}
    changed["fi-gateway.service"] = {
        **changed["fi-gateway.service"], "main_pid": 999,
    }
    with pytest.raises(ValueError, match="immutable after transaction creation"):
        transition_transaction(
            path, DeploymentState.RECOVERY_REQUIRED,
            updates={"pre_activation_unit_identities": changed},
            expected_revision=record["revision"],
        )
    assert load_transaction(path)["pre_activation_unit_identities"] == (
        record["unit_identities"])


def test_legacy_v1_transaction_without_pre_activation_snapshots_remains_readable(
        tmp_path):
    path = tmp_path / "transaction.json"
    record = _create(path)
    record.pop("pre_activation_unit_identities")
    record.pop("pre_activation_effective_commands")
    path.write_text(json.dumps(record), encoding="utf-8")

    loaded = load_transaction(path)

    assert "pre_activation_unit_identities" not in loaded
    assert "pre_activation_effective_commands" not in loaded


def test_drained_state_requires_persisted_fence_evidence(tmp_path):
    path = tmp_path / "transaction.json"
    record = _create(path)
    staged = transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=record["revision"])
    draining = transition_transaction(
        path, DeploymentState.DRAINING, updates=_checkpoint_updates(path),
        expected_revision=staged["revision"])

    with pytest.raises(ValueError, match="requires verified drain fence evidence"):
        transition_transaction(path, DeploymentState.DRAINED, updates={
            "drain_state": "confirmed", "ingress_fence_state": "confirmed",
        }, expected_revision=draining["revision"])


def _journal_ready_for_drain(path):
    record = _create(path)
    staged = transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=record["revision"])
    checks = dict(staged["configuration_checks"])
    checks["rollback_checkpoint"] = "VERIFIED"
    return transition_transaction(path, DeploymentState.DRAINING, updates={
        "configuration_checks": checks,
        "rollback_checkpoint": _checkpoint_updates(path)["rollback_checkpoint"],
        "drain_state": "requested", "ingress_fence_state": "requested",
    }, expected_revision=staged["revision"])


def test_drained_transition_rejects_fence_for_a_different_gateway_pid(tmp_path):
    path = tmp_path / "transaction.json"
    draining = _journal_ready_for_drain(path)
    evidence = _drain_fence_evidence()
    evidence["control_peer_pid"] = 999

    with pytest.raises(ValueError, match="PID does not match"):
        transition_transaction(path, DeploymentState.DRAINED, updates={
            "drain_state": "confirmed", "ingress_fence_state": "confirmed",
            "drain_fence_evidence": evidence,
        }, expected_revision=draining["revision"])


def test_drained_transition_rejects_runtime_identity_changed_since_preflight(tmp_path):
    path = tmp_path / "transaction.json"
    draining = _journal_ready_for_drain(path)
    evidence = _drain_fence_evidence()
    evidence["runtime_generation"] += 1

    with pytest.raises(ValueError, match="runtime identity changed since preflight"):
        transition_transaction(path, DeploymentState.DRAINED, updates={
            "drain_state": "confirmed", "ingress_fence_state": "confirmed",
            "drain_fence_evidence": evidence,
        }, expected_revision=draining["revision"])


def test_typed_transaction_records_stable_identity_and_durable_state_history(tmp_path):
    path = tmp_path / "deployment" / "transaction.json"
    created = _create(path)

    staged = transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    },
                                    expected_revision=created["revision"])
    transition_transaction(path, "DRAINING", updates={
        "drain_state": "requested", **_checkpoint_updates(path),
    }, expected_revision=staged["revision"])
    drained = transition_transaction(path, "DRAINED", updates={
        "drain_state": "confirmed",
        "ingress_fence_state": "confirmed",
        "drain_fence_evidence": _drain_fence_evidence(),
    }, expected_revision=2)

    loaded = load_transaction(path)
    assert loaded["transaction_id"] == created["transaction_id"]
    assert loaded["state"] == "DRAINED"
    assert loaded["revision"] == 3
    assert [event["state"] for event in loaded["events"]] == [
        "PREFLIGHT", "STAGED", "DRAINING", "DRAINED",
    ]
    assert loaded["events"][-1]["sequence"] == drained["revision"]
    assert os.stat(path).st_mode & 0o777 == 0o600
    json.loads(path.read_text())


def test_transition_rejects_skipped_or_reversed_state(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)

    with pytest.raises(ValueError, match="invalid deployment transition"):
        transition_transaction(path, DeploymentState.ACTIVATING, expected_revision=0)
    assert load_transaction(path)["state"] == "PREFLIGHT"


def test_staged_transition_requires_complete_verified_deployed_identity(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)

    with pytest.raises(ValueError, match="artifact_digest"):
        transition_transaction(path, DeploymentState.STAGED, updates={
            "candidate_release_identity": {
                "release_id": "candidate", "verified": True,
            },
        }, expected_revision=0)

    assert load_transaction(path)["state"] == "PREFLIGHT"


def test_drain_transition_requires_checkpoint_bound_to_previous_release(tmp_path):
    path = tmp_path / "transaction.json"
    created = _create(path)
    staged = transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=created["revision"])

    with pytest.raises(ValueError, match="verified rollback checkpoint"):
        transition_transaction(path, DeploymentState.DRAINING,
                               expected_revision=staged["revision"])
    assert load_transaction(path)["state"] == "STAGED"


def test_drain_rejects_checkpoint_for_a_different_previous_artifact(tmp_path):
    path = tmp_path / "transaction.json"
    created = _create(path)
    staged = transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=created["revision"])
    updates = _checkpoint_updates(path)
    updates["rollback_checkpoint"]["release_identity"]["artifact_digest"] = "f" * 64

    with pytest.raises(ValueError, match="verified rollback checkpoint"):
        transition_transaction(path, DeploymentState.DRAINING,
                               updates=updates, expected_revision=staged["revision"])


def test_transition_rejects_stale_revision_without_losing_state(tmp_path):
    path = tmp_path / "transaction.json"
    created = _create(path)
    transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=created["revision"])

    with pytest.raises(ValueError, match="revision changed"):
        transition_transaction(path, DeploymentState.DRAINING,
                               expected_revision=created["revision"])
    assert load_transaction(path)["state"] == "STAGED"


def test_journal_only_accepts_credential_presence_checks(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)

    with pytest.raises(ValueError, match="booleans only"):
        transition_transaction(path, DeploymentState.STAGED, updates={
            "credential_presence_checks": {"provider_key": "do-not-store-this"},
        }, expected_revision=0)
    assert load_transaction(path)["state"] == "PREFLIGHT"


def test_transition_rejects_fields_outside_the_deployment_contract(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)

    with pytest.raises(ValueError, match="unsupported deployment journal fields"):
        transition_transaction(path, DeploymentState.STAGED, updates={
            "provider_credential": "secret",
        }, expected_revision=0)
    assert load_transaction(path)["state"] == "PREFLIGHT"


def test_creation_refuses_to_replace_existing_transaction(tmp_path):
    path = tmp_path / "transaction.json"
    original = _create(path)

    with pytest.raises(FileExistsError, match="reconcile it"):
        _create(path)
    assert load_transaction(path)["transaction_id"] == original["transaction_id"]


def test_superseded_reconciliation_archives_original_and_unblocks_next_transaction(tmp_path):
    path = tmp_path / "transaction.json"
    record = _recovery_required(path)
    raw = path.read_bytes()
    original_hash = hashlib.sha256(raw).hexdigest()
    result = _reconcile(path, record)

    assert result["state"] == DeploymentState.SUPERSEDED.value
    assert result["revision"] == record["revision"] + 1
    assert result["reconciliation"]["original_sha256"] == original_hash
    assert result["reconciliation"]["original_revision"] == record["revision"]
    archived = (tmp_path / "transaction.json.history" /
                f"{record['transaction_id']}.pre-superseded.{original_hash}.json")
    assert archived.read_bytes() == raw
    assert load_transaction(path)["state"] == DeploymentState.SUPERSEDED.value

    again = reconcile_superseded_transaction(
        path,
        expected_sha256=original_hash,
        expected_revision=record["revision"],
        evidence=_supersession_evidence(),
        reason="Host state independently verified after abandoned deployment",
        operator_id="operator-1", approval_ref="approval-1", authorized=True,
    )
    assert again == result

    next_tx = create_transaction(
        path,
        candidate_release_identity={"release_id": "next-candidate"},
        previous_active_release={"release_id": "serving-release"},
        unit_identities={"fi-gateway.service": {"user": "locus"}},
        effective_commands={"fi-gateway.service": "locus start"},
        configuration_checks={"valid": True},
        credential_presence_checks={"provider_key_configured": True},
    )
    assert load_transaction(path)["transaction_id"] == next_tx["transaction_id"]
    assert any(item["state"] == DeploymentState.SUPERSEDED.value
               for item in list_transaction_history(path))


def test_legacy_superseded_checkpoint_archives_before_new_typed_transaction(tmp_path):
    path = tmp_path / "legacy-transaction.json"
    legacy = {
        "stage": "candidate_override_written",
        "candidate_override_written": True,
        "candidate_started": False,
        "activation_authorized": False,
        "previous": {"pid": 1499, "release_id": "old-release"},
        "candidate": {"release_id": "candidate-release"},
        "expected_routes": ["jev", "meta"],
    }
    write_transaction(path, legacy)
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    evidence = {
        "current_unit": {"unit": "fi-gateway.service", "main_pid": 202,
                         "executable": "/release/current/bin/python",
                         "active_state": "active"},
        "current_release": {"release_id": "serving", "commit": "d" * 40,
                            "artifact_digest": "a" * 64,
                            "verified": True, "pid": 202},
        "candidate_overrides": {"checked": True,
                                "inspected_paths": ["/etc/systemd/system"],
                                "active_paths": []},
        "configuration": {"verified": True, "digest": "c" * 64,
                           "live_routes": ["jev", "meta"],
                           "configured_routes": ["jev", "meta"]},
        "rollback": {"verified": True, "recoverable": True,
                     "release_id": "rollback", "commit": "b" * 40,
                     "artifact_digest": "e" * 64,
                     "recovery_reference": "/var/lib/locus/rollback.json"},
    }
    evidence_hash = hashlib.sha256(json.dumps(
        evidence, sort_keys=True, separators=(",", ":"),
        ensure_ascii=True).encode("ascii")).hexdigest()
    disposition = {
        "schema": 1, "disposition": "SUPERSEDED",
        "source_format": "legacy-stage-v1", "original_sha256": digest,
        "original_stage": "candidate_override_written",
        "operator_id": "operator-1", "approval_ref": "approval-1",
        "reason": "Fixture has validated compatibility evidence.",
        "evidence_sha256": evidence_hash, "evidence": evidence,
    }
    result = reconcile_legacy_stage_transaction(
        path, expected_sha256=digest,
        expected_stage="candidate_override_written", reconciliation=disposition)
    original_archive = (tmp_path / "legacy-transaction.json.history" /
                        f"legacy-original.{digest}.json")
    assert result["state"] == DeploymentState.SUPERSEDED.value
    assert original_archive.read_bytes() == raw
    with pytest.raises(ValueError, match="terminal"):
        write_transaction(path, {"stage": "candidate_override_written"})

    next_tx = _create(path)
    history_dir = tmp_path / "legacy-transaction.json.history"
    terminal_archive = history_dir / f"legacy-superseded.{digest}.json"
    assert terminal_archive.exists()
    assert json.loads(terminal_archive.read_text()) == result
    assert load_transaction(path)["transaction_id"] == next_tx["transaction_id"]
    assert original_archive.read_bytes() == raw


def test_superseded_reconciliation_uses_deployment_execution_lock(tmp_path):
    path = tmp_path / "transaction.json"
    record = _recovery_required(path)
    started = threading.Event()
    finished = threading.Event()
    errors = []

    def reconcile():
        started.set()
        try:
            _reconcile(path, record)
        except Exception as exc:  # surfaced in the test thread
            errors.append(exc)
        finally:
            finished.set()

    with deployment_execution_lock(path):
        worker = threading.Thread(target=reconcile)
        worker.start()
        assert started.wait(timeout=1.0)
        # The thread has entered reconciliation but cannot disposition the
        # journal while an upgrade/recovery operation owns the shared lock.
        assert not finished.wait(timeout=0.05)

    worker.join(timeout=2.0)
    assert not worker.is_alive()
    assert errors == []
    assert finished.is_set()
    assert load_transaction(path)["state"] == DeploymentState.SUPERSEDED.value


@pytest.mark.parametrize("change", [
    "candidate_override", "route_mismatch", "malformed_routes", "rollback",
    "unknown_release", "missing_override_inspection",
])
def test_supersession_refuses_ambiguous_host_evidence(tmp_path, change):
    path = tmp_path / "transaction.json"
    record = _recovery_required(path)
    evidence = _supersession_evidence()
    if change == "candidate_override":
        evidence["candidate_overrides"]["active_paths"] = ["candidate.conf"]
    elif change == "route_mismatch":
        evidence["configuration"]["configured_routes"] = ["different"]
    elif change == "malformed_routes":
        evidence["configuration"]["configured_routes"] = [{"route": "one"}]
    elif change == "rollback":
        evidence["rollback"]["recoverable"] = False
    elif change == "unknown_release":
        evidence["current_release"]["verified"] = False
    elif change == "missing_override_inspection":
        evidence["candidate_overrides"]["inspected_paths"] = []
    with pytest.raises(ValueError):
        _reconcile(path, record, evidence=evidence)
    assert load_transaction(path)["state"] == DeploymentState.RECOVERY_REQUIRED.value
    assert not list((tmp_path / "transaction.json.history").glob("*.pre-superseded.*.json"))


def test_supersession_refuses_stale_revision_hash_and_missing_authorization(tmp_path):
    path = tmp_path / "transaction.json"
    record = _recovery_required(path)
    with pytest.raises(ValueError, match="hash changed"):
        _reconcile(path, record, expected_sha256="0" * 64)
    with pytest.raises(ValueError, match="revision changed"):
        _reconcile(path, record, expected_revision=record["revision"] + 1)
    with pytest.raises(PermissionError, match="authorization"):
        _reconcile(path, record, authorized=False)
    assert load_transaction(path)["state"] == DeploymentState.RECOVERY_REQUIRED.value


@pytest.mark.parametrize("injected", [
    {"original_sha256": "0" * 64},
    {"original_revision": 0},
    {"reason": "forged provenance"},
    {"unverified_host_claim": True},
])
def test_supersession_evidence_cannot_override_journal_provenance(
        tmp_path, injected):
    path = tmp_path / "transaction.json"
    record = _recovery_required(path)
    original = path.read_bytes()
    evidence = _supersession_evidence()
    evidence.update(injected)

    with pytest.raises(ValueError, match="only verified host-state sections"):
        _reconcile(path, record, evidence=evidence)

    assert path.read_bytes() == original
    assert load_transaction(path)["state"] == DeploymentState.RECOVERY_REQUIRED.value
    assert not list((tmp_path / "transaction.json.history").glob(
        "*.pre-superseded.*.json"))


def test_supersession_rejects_existing_recovery_path_and_direct_transition(tmp_path):
    path = tmp_path / "transaction.json"
    record = _recovery_required(path)
    evidence = _supersession_evidence()
    evidence["current_unit"]["main_pid"] = 101
    evidence["current_release"].update(release_id="previous", pid=101)
    with pytest.raises(ValueError, match="use existing recovery"):
        _reconcile(path, record, evidence=evidence)
    with pytest.raises(ValueError, match="use reconcile_superseded_transaction"):
        transition_transaction(path, DeploymentState.SUPERSEDED,
                              expected_revision=record["revision"])


def test_supersession_preserves_original_archive_after_interrupted_transition(tmp_path):
    path = tmp_path / "transaction.json"
    record = _recovery_required(path)
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    history = tmp_path / "transaction.json.history"
    history.mkdir()
    (history / f"{record['transaction_id']}.pre-superseded.{digest}.json").write_bytes(raw)

    result = _reconcile(path, record)
    assert result["state"] == DeploymentState.SUPERSEDED.value
    assert (history / f"{record['transaction_id']}.pre-superseded.{digest}.json").read_bytes() == raw


def test_new_transaction_archives_completed_history(tmp_path):
    path = tmp_path / "transaction.json"
    created = _create(path)
    transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=0)
    transition_transaction(path, DeploymentState.DRAINING,
                           updates=_checkpoint_updates(path), expected_revision=1)
    transition_transaction(path, DeploymentState.DRAINED, updates={
        "drain_state": "confirmed", "ingress_fence_state": "confirmed",
        "drain_fence_evidence": _drain_fence_evidence(),
    }, expected_revision=2)
    transition_transaction(path, DeploymentState.ACTIVATING, expected_revision=3)
    transition_transaction(path, DeploymentState.VERIFYING, expected_revision=4)
    transition_transaction(path, DeploymentState.ACTIVATION_AUTHORIZED, updates={
        "candidate_permit": {
            "verified": True, "evidence_id": "candidate-authorization-verified",
        },
    }, expected_revision=5)
    transition_transaction(path, DeploymentState.ACTIVE, updates={
        "activation_result": {"verified": True, "release_id": "candidate"},
    }, expected_revision=6)

    next_tx = create_transaction(
        path,
        candidate_release_identity={"release_id": "next-candidate"},
        previous_active_release={"release_id": "candidate"},
        unit_identities={"gateway": {"user": "locus"}},
        effective_commands={"gateway": "locus start"},
        configuration_checks={"valid": True},
        credential_presence_checks={"provider_key_configured": True},
    )

    history = list_transaction_history(path)
    assert [item["transaction_id"] for item in history] == [
        created["transaction_id"], next_tx["transaction_id"],
    ]
    assert history[0]["outcome"] == {
        "verified": True, "release_id": "candidate",
    }


def test_compatibility_writer_cannot_bypass_typed_transitions(tmp_path):
    path = tmp_path / "transaction.json"
    original = _create(path)

    with pytest.raises(ValueError, match="validated state transition"):
        write_transaction(path, {"stage": "overwritten"})
    assert load_transaction(path)["transaction_id"] == original["transaction_id"]


def test_sensitive_command_arguments_are_redacted_before_persistence(tmp_path):
    path = tmp_path / "transaction.json"
    create_transaction(
        path,
        candidate_release_identity={"release_id": "candidate"},
        previous_active_release=None,
        unit_identities={"gateway": {"user": "locus"}},
        effective_commands={
            "gateway": "locus --api-key 'hidden value' --password=other-secret",
        },
        configuration_checks={"valid": True},
        credential_presence_checks={"provider_key_configured": True},
    )
    record = load_transaction(path)
    assert "hidden value" not in json.dumps(record)
    assert "other-secret" not in json.dumps(record)
    assert "--api-key <redacted>" in record["effective_commands"]["gateway"]


def test_split_sensitive_argv_values_are_redacted_before_persistence(tmp_path):
    path = tmp_path / "transaction.json"
    create_transaction(
        path,
        candidate_release_identity={"release_id": "candidate"},
        previous_active_release=None,
        unit_identities={"gateway": {"user": "locus"}},
        effective_commands={"gateway": [
            "locus", "--api-key", "hidden-argv-secret", "--token=another-secret",
        ]},
        configuration_checks={"valid": True},
        credential_presence_checks={"provider_key_configured": True},
    )
    record = load_transaction(path)
    rendered = json.dumps(record)
    assert "hidden-argv-secret" not in rendered
    assert "another-secret" not in rendered
    assert record["effective_commands"]["gateway"] == [
        "locus", "--api-key", "<redacted>", "--token <redacted>",
    ]


@pytest.mark.parametrize("command", [
    "locus --token --password supersecret",
    ["locus", "--token", "--password", "supersecret"],
])
def test_adjacent_sensitive_flags_do_not_consume_the_following_secret(tmp_path, command):
    path = tmp_path / "transaction.json"
    create_transaction(
        path,
        candidate_release_identity={"release_id": "candidate"},
        previous_active_release=None,
        unit_identities={"gateway": {"user": "locus"}},
        effective_commands={"gateway": command},
        configuration_checks={"valid": True},
        credential_presence_checks={"provider_key_configured": True},
    )
    assert "supersecret" not in path.read_text()


def test_active_state_requires_verified_activation_or_rollback(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)
    transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=0)
    transition_transaction(path, DeploymentState.DRAINING,
                           updates=_checkpoint_updates(path), expected_revision=1)
    transition_transaction(path, DeploymentState.DRAINED, updates={
        "drain_state": "confirmed", "ingress_fence_state": "confirmed",
        "drain_fence_evidence": _drain_fence_evidence(),
    }, expected_revision=2)
    transition_transaction(path, DeploymentState.ACTIVATING, expected_revision=3)
    transition_transaction(path, DeploymentState.VERIFYING, expected_revision=4)

    with pytest.raises(ValueError, match="candidate authorization must be journaled"):
        transition_transaction(path, DeploymentState.ACTIVE, expected_revision=5)

    with pytest.raises(ValueError, match="requires a candidate permit"):
        transition_transaction(
            path, DeploymentState.ACTIVATION_AUTHORIZED, expected_revision=5)

    with pytest.raises(ValueError, match="candidate activation permit"):
        transition_transaction(path, DeploymentState.ACTIVATION_AUTHORIZED, updates={
            "candidate_permit": {
                "verified": True,
                "evidence_id": "candidate-authorization-verified",
                "release_id": "candidate",
            },
        }, expected_revision=5)

    transition_transaction(path, DeploymentState.ACTIVATION_AUTHORIZED, updates={
        "candidate_permit": {
            "verified": True, "evidence_id": "candidate-authorization-verified",
        },
    }, expected_revision=5)

    with pytest.raises(ValueError, match="immutable after staging"):
        transition_transaction(path, DeploymentState.ACTIVE, updates={
            "candidate_release_identity": {
                "release_id": "wrong-release", "verified": True,
            },
        }, expected_revision=6)
    with pytest.raises(ValueError, match="does not match the candidate"):
        transition_transaction(path, DeploymentState.ACTIVE, updates={
            "activation_result": {"verified": True, "release_id": "wrong-release"},
        }, expected_revision=6)
    active = transition_transaction(path, DeploymentState.ACTIVE, updates={
        "activation_result": {"verified": True, "release_id": "candidate"},
    }, expected_revision=6)
    assert active["state"] == "ACTIVE"


def test_history_projection_excludes_commands_and_configuration_details(tmp_path):
    from gateway.deployment.journal import transaction_history

    record = _create(tmp_path / "transaction.json")
    view = transaction_history(record)
    assert view["candidate_release_id"] == "candidate"
    assert view["previous_release_id"] == "previous"
    assert "effective_commands" not in view
    assert "configuration_checks" not in view


def test_typed_load_fails_closed_on_corrupted_transition_history(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)
    record = json.loads(path.read_text())
    record["events"] = "PREFLIGHT"
    path.write_text(json.dumps(record))

    with pytest.raises(ValueError, match="transition history is incomplete"):
        load_transaction(path)


def test_typed_load_rejects_unknown_fields(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)
    record = json.loads(path.read_text())
    record["operator_note"] = "opaque-value"
    path.write_text(json.dumps(record))

    with pytest.raises(ValueError, match="unsupported fields"):
        load_transaction(path)


def test_typed_load_rejects_boolean_event_sequence(tmp_path):
    path = tmp_path / "transaction.json"
    _create(path)
    record = json.loads(path.read_text())
    record["events"][0]["sequence"] = False
    path.write_text(json.dumps(record))

    with pytest.raises(ValueError, match="transition event is malformed"):
        load_transaction(path)


def test_rollback_completion_requires_the_verified_previous_release(tmp_path):
    path = tmp_path / "transaction.json"
    created = _create(path)
    transition_transaction(path, DeploymentState.STAGED, updates={
        "candidate_release_identity": _staged_candidate(),
    }, expected_revision=created["revision"])
    transition_transaction(path, DeploymentState.DRAINING,
                           updates=_checkpoint_updates(path), expected_revision=1)
    transition_transaction(path, DeploymentState.DRAINED, updates={
        "drain_state": "confirmed", "ingress_fence_state": "confirmed",
        "drain_fence_evidence": _drain_fence_evidence(),
    }, expected_revision=2)
    transition_transaction(path, DeploymentState.ACTIVATING, expected_revision=3)
    transition_transaction(path, DeploymentState.VERIFYING, expected_revision=4)
    rolling = transition_transaction(path, DeploymentState.ROLLING_BACK,
                                     expected_revision=5)
    rolling = transition_transaction(
        path, DeploymentState.ROLLING_BACK,
        updates={"rollback_paused_evidence": {
            "verified": True, "release_id": "previous",
            "evidence_id": "paused-previous",
        }}, expected_revision=rolling["revision"])

    with pytest.raises(ValueError, match="verified rollback result"):
        transition_transaction(path, DeploymentState.ACTIVE, updates={
            "activation_result": {"verified": True, "release_id": "candidate"},
        }, expected_revision=rolling["revision"])
    active = transition_transaction(path, DeploymentState.ACTIVE, updates={
        "rollback_result": {"verified": True, "release_id": "previous"},
        "rollback_paused_evidence": {
            "verified": True, "release_id": "previous",
            "evidence_id": "paused-previous",
        },
        }, expected_revision=rolling["revision"])
    assert active["rollback_result"]["release_id"] == "previous"
