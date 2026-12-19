"""Focused contract tests for systemd activation composition."""

from pathlib import Path

import pytest

from gateway.deployment.activation import candidate_dropin
from gateway.deployment.systemd import (
    DaemonReloadEvidence,
    ExecStartIdentity,
    RestartEvidence,
    SystemdManagerContext,
    UnitObservation,
)
from gateway.deployment.systemd_activation import SystemdCandidateActivator


UNIT = "fi-gateway.service"
MANAGER = SystemdManagerContext("system", 0)


def _release(root: Path, name: str, *, verified=True):
    return {
        "release_id": name,
        "commit": "1" * 40 if name == "previous" else "2" * 40,
        "artifact_digest": ("a" if name == "previous" else "b") * 64,
        "release_root": str(root),
        "verified": verified,
    }


def _argv(root: Path):
    python = str(root / "venv/bin/python")
    return (python, str(root / "ops/launch_locus.py"), "--port", "18769")


class FakeController:
    def __init__(self, observation, *, reload_verified=True,
                 restart_verified=True, restart_pid=202, prior_restart_pid=303):
        self.observation = observation
        self.reload_verified = reload_verified
        self.restart_verified = restart_verified
        self.restart_pid = restart_pid
        self.prior_restart_pid = prior_restart_pid
        self.reload_calls = []
        self.restart_calls = []
        self.override_path = None
        self.file_at_restart = []
        self.file_at_reload = []

    def read_unit(self, context, unit):
        assert context == self.observation.context
        assert unit == self.observation.unit
        return self.observation

    def daemon_reload_and_verify(self, context, unit, **kwargs):
        self.reload_calls.append((context, unit, kwargs))
        if self.override_path is not None:
            self.file_at_reload.append(self.override_path.read_bytes())
        return DaemonReloadEvidence(
            verified=self.reload_verified,
            reason_code="verified" if self.reload_verified else "loaded_execstart_mismatch",
            unit=unit, scope=context.scope, manager_uid=context.uid,
            main_pid=kwargs["expected_previous_pid"])

    def restart_and_verify(self, context, unit, **kwargs):
        self.restart_calls.append((context, unit, kwargs))
        if self.override_path is not None:
            self.file_at_restart.append(self.override_path.read_bytes())
        candidate = "candidate" in kwargs["expected_argv"][0]
        pid = self.restart_pid if candidate else self.prior_restart_pid
        result = RestartEvidence(
            verified=self.restart_verified,
            reason_code="verified" if self.restart_verified else "post_restart_command_mismatch",
            unit=unit, scope=context.scope, manager_uid=context.uid,
            previous_pid=kwargs["expected_previous_pid"],
            main_pid=pid if self.restart_verified else None)
        if self.restart_verified:
            self.observation = _observation(context, pid, kwargs["expected_argv"])
        return result


def _record(tmp_path: Path):
    old_root = tmp_path / "releases/previous"
    candidate_root = tmp_path / "releases/candidate"
    old_argv = _argv(old_root)
    candidate_argv = _argv(candidate_root)
    identity = {"unit": UNIT, "scope": "system", "main_pid": 101,
                "active_state": "active", "daemon_reload_required": False}
    return {
        "transaction_id": "activation-test-1",
        "candidate_release_identity": _release(candidate_root, "candidate"),
        "previous_active_release": _release(old_root, "previous"),
        "unit_identities": {UNIT: dict(identity)},
        "effective_commands": {UNIT: list(old_argv)},
        "pre_activation_unit_identities": {UNIT: dict(identity)},
        "pre_activation_effective_commands": {UNIT: list(old_argv)},
        "rollback_checkpoint": None,
        "ingress_fence_state": "confirmed",
        "drain_state": "confirmed",
        "old_argv": old_argv,
        "candidate_argv": candidate_argv,
    }


def _activator(tmp_path, record, controller, *, manager=MANAGER,
               process_reader=None, initialize_override=True):
    override = tmp_path / "unit-overrides/fi-gateway.conf"
    if initialize_override:
        override.parent.mkdir(parents=True, exist_ok=True)
        override.write_text(
            "[Service]\nExecStart=/old/launcher\nEnvironment=KEEP=1\n",
            encoding="utf-8")
    controller.override_path = override
    checkpoint = tmp_path / "private/checkpoint.json"
    if process_reader is None:
        old_argv = tuple(record["old_argv"])
        candidate_argv = tuple(record["candidate_argv"])
        process_reader = lambda pid: {
            "pid": pid,
            "argv": old_argv if pid in {101, 303} else candidate_argv,
        }
    activator = SystemdCandidateActivator(
        manager=manager,
        unit=UNIT,
        override_path=override,
        checkpoint_manifest=checkpoint,
        controller=controller,
        process_reader=process_reader,
    )
    return activator, override, checkpoint


def _observation(context, pid, argv):
    return UnitObservation(
        unit=UNIT,
        context=context,
        active_state="active",
        main_pid=pid,
        daemon_reload_required=False,
        effective_exec_start=ExecStartIdentity(path=argv[0], argv=tuple(argv)),
    )


def _checkpoint(activator, record):
    result = activator.record_rollback_checkpoint(record)
    assert result["verified"] is True
    record["rollback_checkpoint"] = result
    return result


def test_candidate_activation_checkpoints_reloads_and_restarts_paused_release(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(tmp_path, record, controller)
    _checkpoint(activator, record)

    result = activator.activate_paused(record)

    assert result["verified"] is True
    assert result["unit_identities"][UNIT]["main_pid"] == 202
    assert result["effective_commands"][UNIT] == list(record["candidate_argv"])
    assert "Environment=LOCUS_START_PAUSED=1\n" in override.read_text()
    assert controller.reload_calls[0][2]["expected_previous_pid"] == 101
    assert controller.restart_calls[0][2]["expected_argv"] == record["candidate_argv"]
    assert b"LOCUS_START_PAUSED=1" in controller.file_at_restart[0]


def test_candidate_activation_rejects_wrong_scope_before_writing_override(tmp_path):
    record = _record(tmp_path)
    record["pre_activation_unit_identities"][UNIT]["scope"] = "user"
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(tmp_path, record, controller)
    original = override.read_bytes()

    with pytest.raises(ValueError, match="scope"):
        activator.record_rollback_checkpoint(record)

    assert override.read_bytes() == original
    assert controller.reload_calls == []
    assert controller.restart_calls == []


def test_candidate_activation_fails_closed_without_pre_activation_snapshot(tmp_path):
    record = _record(tmp_path)
    record.pop("pre_activation_unit_identities")
    record.pop("pre_activation_effective_commands")
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(tmp_path, record, controller)
    original = override.read_bytes()

    with pytest.raises(ValueError, match="pre-activation"):
        activator.record_rollback_checkpoint(record)

    assert override.read_bytes() == original
    assert controller.reload_calls == []


def test_candidate_activation_fails_closed_when_live_identity_mismatches(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(
        tmp_path, record, controller,
        process_reader=lambda pid: {"pid": pid, "argv": ("/unexpected",)} )
    _checkpoint(activator, record)
    original = override.read_bytes()

    with pytest.raises(ValueError, match="fresh process"):
        activator.activate_paused(record)

    assert override.read_bytes() == original
    assert controller.reload_calls == []


def test_unverified_reload_never_restarts_candidate(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(
        _observation(MANAGER, 101, record["old_argv"]), reload_verified=False)
    activator, _override, _checkpoint_path = _activator(tmp_path, record, controller)
    _checkpoint(activator, record)

    result = activator.activate_paused(record)

    assert result == {"verified": False, "reason_code": "loaded_execstart_mismatch"}
    assert controller.restart_calls == []


def test_unverified_restart_remains_unverified(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(
        _observation(MANAGER, 101, record["old_argv"]), restart_verified=False)
    activator, _override, _checkpoint_path = _activator(tmp_path, record, controller)
    _checkpoint(activator, record)

    result = activator.activate_paused(record)

    assert result == {"verified": False, "reason_code": "post_restart_command_mismatch"}


def test_restore_uses_immutable_prior_snapshot_after_candidate_activation(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(tmp_path, record, controller)
    checkpoint = _checkpoint(activator, record)
    activator.activate_paused(record)
    record["unit_identities"] = {UNIT: {
        "unit": UNIT, "scope": "system", "main_pid": 202,
        "active_state": "active", "daemon_reload_required": False}}
    record["effective_commands"] = {UNIT: list(record["candidate_argv"])}
    controller.observation = _observation(MANAGER, 202, record["candidate_argv"])
    original = (tmp_path / "private/checkpoint.json.content").read_bytes()

    result = activator.restore_previous_paused(record)

    assert result["verified"] is True
    assert result["release_identity"] == record["previous_active_release"]
    assert result["unit_identities"][UNIT]["main_pid"] == 303
    assert result["effective_commands"][UNIT] == list(record["old_argv"])
    assert override.read_bytes() == original
    assert controller.reload_calls[-2][2]["expected_previous_argv"] == record["candidate_argv"]
    assert controller.reload_calls[-1][2]["expected_previous_argv"] == record["old_argv"]
    assert controller.restart_calls[-1][2]["expected_argv"] == record["old_argv"]
    assert b"LOCUS_START_PAUSED=1" in controller.file_at_restart[-1]
    assert b"LOCUS_START_PAUSED=1" in controller.file_at_reload[-2]
    assert b"LOCUS_START_PAUSED=1" not in controller.file_at_reload[-1]
    assert result["evidence_id"] == checkpoint["evidence_id"]


def test_restore_reconciles_candidate_restart_not_yet_journaled(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(tmp_path, record, controller)
    _checkpoint(activator, record)
    # The journal still names PID 101, but the candidate restart completed.
    # Fresh unit and process evidence binds rollback to that exact candidate.
    write_candidate = activator.activate_paused(record)
    assert write_candidate["verified"] is True
    controller.observation = _observation(MANAGER, 202, record["candidate_argv"])
    original = (tmp_path / "private/checkpoint.json.content").read_bytes()

    result = activator.restore_previous_paused(record)

    assert result["verified"] is True
    assert controller.reload_calls[-2][2]["expected_previous_pid"] == 202
    assert override.read_bytes() == original


def test_restore_reconciles_prior_paused_restart_not_yet_journaled(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(tmp_path, record, controller)
    _checkpoint(activator, record)
    activator.activate_paused(record)
    controller.observation = _observation(MANAGER, 202, record["candidate_argv"])
    # Simulate rollback's prior-paused restart succeeding before its PID receipt
    # is persisted. The journal still has the original PID and candidate PID is
    # not in it; fresh old-release argv plus active unit identity is decisive.
    from gateway.deployment.activation import write_candidate_dropin
    write_candidate_dropin(override, record["previous_active_release"]["release_root"])
    controller.observation = _observation(MANAGER, 303, record["old_argv"])
    controller.prior_restart_pid = 404

    result = activator.restore_previous_paused(record)

    assert result["verified"] is True
    assert controller.reload_calls[-2][2]["expected_previous_pid"] == 303
    assert controller.restart_calls[-1][2]["expected_previous_pid"] == 303
    assert result["unit_identities"][UNIT]["main_pid"] == 404
    assert b"LOCUS_START_PAUSED=1" not in override.read_bytes()


def test_restore_rejects_unknown_live_process_before_restoring_override(tmp_path):
    record = _record(tmp_path)
    controller = FakeController(_observation(MANAGER, 101, record["old_argv"]))
    activator, override, _checkpoint_path = _activator(tmp_path, record, controller)
    _checkpoint(activator, record)
    activator.activate_paused(record)
    candidate_override = override.read_text()
    controller.observation = _observation(
        MANAGER, 999, ("/untrusted/program", "--port", "18769"))
    reader = lambda pid: {"pid": pid, "argv": ("/untrusted/program", "--port", "18769")}
    # Install the custom reader through construction to represent a fresh host
    # observer that disagrees with both transaction identities.
    activator, _override2, _checkpoint2 = _activator(
        tmp_path, record, controller, process_reader=reader,
        initialize_override=False)

    with pytest.raises(ValueError, match="neither journaled release"):
        activator.restore_previous_paused(record)

    assert override.read_text() == candidate_override
    assert len(controller.reload_calls) == 1  # candidate activation only
