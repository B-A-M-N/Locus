"""Compose override checkpoints with explicit-scope systemd activation."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Callable, Protocol

from gateway.deployment.activation import (
    checkpoint_override,
    restore_override,
    write_candidate_dropin,
)
from gateway.deployment.systemd import (
    DaemonReloadEvidence,
    ExecStartIdentity,
    RestartEvidence,
    SystemdManagerContext,
    UnitObservation,
)


_RELEASE_FIELDS = ("release_id", "commit", "artifact_digest", "release_root")


class _ActivationController(Protocol):
    def read_unit(self, context: SystemdManagerContext,
                  unit: str) -> UnitObservation: ...

    def daemon_reload_and_verify(self, context: SystemdManagerContext,
                                 unit: str, **kwargs) -> DaemonReloadEvidence: ...

    def restart_and_verify(self, context: SystemdManagerContext,
                           unit: str, **kwargs) -> RestartEvidence: ...


def _release(value: Any, label: str, *, verified: bool = True) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or value.get("verified") is not verified:
        raise ValueError(f"{label} release identity is not verified")
    for field in _RELEASE_FIELDS:
        if not isinstance(value.get(field), str) or not value[field]:
            raise ValueError(f"{label} release identity omitted {field}")
    return value


def _argv(value: Any, label: str) -> tuple[str, ...]:
    if (not isinstance(value, (list, tuple)) or not value
            or any(not isinstance(part, str) or not part for part in value)):
        raise ValueError(f"journal omitted the {label} process argv")
    return tuple(value)


def _pid(value: Any, label: str) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError(f"journal omitted the {label} process PID")
    return value


def _exec_start(argv: Sequence[str]) -> ExecStartIdentity:
    parts = tuple(argv)
    if not parts or not parts[0].startswith("/"):
        raise ValueError("journaled systemd command must begin with an absolute executable")
    return ExecStartIdentity(path=parts[0], argv=parts)


class SystemdCandidateActivator:
    """Activation-related ``UpgradeOperations`` over one systemd unit.

    All paths and manager scope are explicit. Before rollback, the activator
    reads fresh unit and process evidence and accepts only the journaled prior
    process or the deterministic staged candidate process. An interrupted or
    legacy transaction without immutable pre-activation snapshots is rejected.
    """

    def __init__(
        self,
        *,
        manager: SystemdManagerContext,
        unit: str,
        override_path: str | Path,
        checkpoint_manifest: str | Path,
        controller: _ActivationController,
        process_reader: Callable[[int], Mapping[str, Any]],
    ) -> None:
        if not isinstance(manager, SystemdManagerContext):
            raise TypeError("an explicit systemd manager context is required")
        if not isinstance(unit, str) or not unit.endswith(".service"):
            raise ValueError("an explicit systemd service unit is required")
        for method in ("read_unit", "daemon_reload_and_verify", "restart_and_verify"):
            if not callable(getattr(controller, method, None)):
                raise TypeError("a scope-bound systemd controller is required")
        if not callable(process_reader):
            raise TypeError("a fresh process identity reader is required")
        self._manager = manager
        self._unit = unit
        self._override = Path(override_path).expanduser().absolute()
        self._checkpoint = Path(checkpoint_manifest).expanduser().absolute()
        self._controller = controller
        self._process_reader = process_reader

    def record_rollback_checkpoint(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        """Save the original override privately and bind it to the old release."""
        transaction_id = self._transaction_id(record)
        candidate = _release(record.get("candidate_release_identity"), "candidate")
        previous = _release(record.get("previous_active_release"), "previous")
        old_pid, old_argv = self._pre_activation_process(record)
        current_pid, current_argv = self._current_process(record)
        if (old_pid, old_argv) != (current_pid, current_argv):
            raise ValueError("pre-activation and current process snapshots disagree")
        if self._checkpoint == self._override:
            raise ValueError("checkpoint and active override paths must differ")
        receipt = checkpoint_override(
            self._override, self._checkpoint,
            checkpoint_id=transaction_id,
            candidate_release_root=candidate["release_root"],
            candidate_release_roots=(previous["release_root"],),
        )
        return {
            "verified": receipt.get("verified") is True,
            "release_identity": dict(previous),
            "evidence_id": receipt.get("evidence_id"),
            "recovery_reference": receipt.get("recovery_reference"),
        }

    def activate_paused(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        """Publish the paused candidate, reload its unit, and verify its PID."""
        candidate = _release(record.get("candidate_release_identity"), "candidate")
        checkpoint = self._checkpoint_receipt(record)
        self._require_ingress_fenced(record)
        old_pid, old_argv = self._pre_activation_process(record)
        self._require_current_is_pre_activation(record)
        expected = self._candidate_exec(candidate["release_root"])

        write_candidate_dropin(self._override, candidate["release_root"])
        reload = self._controller.daemon_reload_and_verify(
            self._manager, self._unit,
            expected_exec_start=expected,
            expected_previous_pid=old_pid,
            expected_previous_argv=old_argv,
        )
        if reload.verified is not True:
            return self._failure(reload.reason_code)

        restarted = self._controller.restart_and_verify(
            self._manager, self._unit,
            expected_exec_start=expected,
            expected_previous_pid=old_pid,
            expected_previous_argv=old_argv,
            expected_argv=expected.argv,
        )
        if restarted.verified is not True or restarted.main_pid is None:
            return self._failure(restarted.reason_code)
        return {
            "verified": True,
            "reason_code": "verified",
            "unit_identities": {self._unit: {
                "unit": self._unit,
                "scope": self._manager.scope,
                "main_pid": restarted.main_pid,
                "active_state": "active",
                "daemon_reload_required": False,
            }},
            "effective_commands": {self._unit: list(expected.argv)},
            "checkpoint_evidence_id": checkpoint["evidence_id"],
        }

    def restore_previous_paused(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        """Restore prior override and release after fresh process reconciliation."""
        previous = _release(record.get("previous_active_release"), "previous")
        candidate = _release(record.get("candidate_release_identity"), "candidate")
        checkpoint = self._checkpoint_receipt(record)
        old_pid, old_argv = self._pre_activation_process(record)
        self._pre_activation_unit(record)
        self._require_ingress_fenced(record)

        # The live unit can still be the prior process, or the candidate if a
        # restart completed before its receipt was journaled. Any third identity
        # leaves the host untouched and the transaction fenced for inspection.
        observed = self._controller.read_unit(self._manager, self._unit)
        if (not isinstance(observed, UnitObservation)
                or observed.unit != self._unit or observed.context != self._manager
                or observed.active_state != "active" or observed.main_pid <= 0):
            raise ValueError("fresh systemd identity does not match the activation scope")
        live_argv = self._fresh_argv(observed.main_pid)
        candidate_exec = self._candidate_exec(candidate["release_root"])
        previous_exec = _exec_start(old_argv)
        if observed.effective_exec_start not in {previous_exec, candidate_exec}:
            raise ValueError("fresh loaded ExecStart matches neither journaled release")
        if live_argv == old_argv:
            # A rollback restart may already have replaced the original PID
            # before its receipt reached the journal. The exact prior command
            # under this unit is still a verified reconciliation target.
            current_pid, current_argv = observed.main_pid, live_argv
        elif observed.main_pid != old_pid and live_argv == candidate_exec.argv:
            current_pid, current_argv = observed.main_pid, live_argv
        else:
            raise ValueError("fresh process matches neither journaled release")

        # Validate the checkpoint's ownership before the first unit-file
        # mutation. Restoring original bytes does not change the running
        # process; ingress is already fenced and a paused override is installed
        # before systemd is asked to start anything.
        restored = restore_override(self._override, checkpoint["recovery_reference"])
        if restored.get("verified") is not True:
            return self._failure("override_restore_unverified")
        write_candidate_dropin(self._override, previous["release_root"])
        reload = self._controller.daemon_reload_and_verify(
            self._manager, self._unit,
            expected_exec_start=previous_exec,
            expected_previous_pid=current_pid,
            expected_previous_argv=current_argv,
        )
        if reload.verified is not True:
            return self._failure(reload.reason_code)
        restarted = self._controller.restart_and_verify(
            self._manager, self._unit,
            expected_exec_start=previous_exec,
            expected_previous_pid=current_pid,
            expected_previous_argv=current_argv,
            expected_argv=old_argv,
        )
        if restarted.verified is not True or restarted.main_pid is None:
            return self._failure(restarted.reason_code)

        # The prior process was started with LOCUS_START_PAUSED=1. Recreate an
        # approved checkpoint hash, restore the byte-exact original override,
        # and reload it without restarting; the process stays paused until the
        # transaction's later, explicit resume_previous operation.
        write_candidate_dropin(self._override, candidate["release_root"])
        restored = restore_override(self._override, checkpoint["recovery_reference"])
        if restored.get("verified") is not True:
            return self._failure("override_restore_unverified")
        reload_original = self._controller.daemon_reload_and_verify(
            self._manager, self._unit,
            expected_exec_start=previous_exec,
            expected_previous_pid=restarted.main_pid,
            expected_previous_argv=old_argv,
        )
        if reload_original.verified is not True:
            return self._failure(reload_original.reason_code)
        return {
            "verified": True,
            "reason_code": "verified",
            "release_identity": dict(previous),
            "unit_identities": {self._unit: {
                "unit": self._unit,
                "scope": self._manager.scope,
                "main_pid": restarted.main_pid,
                "active_state": "active",
                "daemon_reload_required": False,
            }},
            "effective_commands": {self._unit: list(old_argv)},
            "evidence_id": checkpoint["evidence_id"],
        }

    def _checkpoint_receipt(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        checkpoint = record.get("rollback_checkpoint")
        if (not isinstance(checkpoint, Mapping)
                or checkpoint.get("verified") is not True
                or checkpoint.get("evidence_id") != self._transaction_id(record)
                or checkpoint.get("recovery_reference") != str(self._checkpoint)):
            raise ValueError("journaled rollback checkpoint does not match this activation")
        identity = _release(checkpoint.get("release_identity"), "checkpoint")
        previous = _release(record.get("previous_active_release"), "previous")
        if any(identity[field] != previous[field] for field in _RELEASE_FIELDS):
            raise ValueError("journaled rollback checkpoint names a different release")
        return checkpoint

    def _pre_activation_process(self, record: Mapping[str, Any]) -> tuple[int, tuple[str, ...]]:
        identity = self._pre_activation_unit(record)
        commands = record.get("pre_activation_effective_commands")
        command = commands.get(self._unit) if isinstance(commands, Mapping) else None
        argv = _argv(command, "pre-activation")
        previous = _release(record.get("previous_active_release"), "previous")
        if not any(argument.startswith(previous["release_root"] + "/")
                   for argument in argv):
            raise ValueError("pre-activation command does not belong to the prior release")
        return _pid(identity.get("main_pid"), "pre-activation"), argv

    def _pre_activation_unit(self, record: Mapping[str, Any]) -> Mapping[str, Any]:
        identities = record.get("pre_activation_unit_identities")
        identity = identities.get(self._unit) if isinstance(identities, Mapping) else None
        commands = record.get("pre_activation_effective_commands")
        command = commands.get(self._unit) if isinstance(commands, Mapping) else None
        if not isinstance(identity, Mapping) or command is None:
            raise ValueError("pre-activation unit snapshots are unavailable")
        if identity.get("unit", self._unit) != self._unit:
            raise ValueError("pre-activation snapshot names a different unit")
        if identity.get("scope") != self._manager.scope:
            raise ValueError("pre-activation unit scope does not match the selected manager")
        if (identity.get("active_state") != "active"
                or identity.get("daemon_reload_required") is not False):
            raise ValueError("pre-activation unit was not active with a fresh loaded command")
        return identity

    def _current_process(self, record: Mapping[str, Any]) -> tuple[int, tuple[str, ...]]:
        units = record.get("unit_identities")
        commands = record.get("effective_commands")
        identity = units.get(self._unit) if isinstance(units, Mapping) else None
        command = commands.get(self._unit) if isinstance(commands, Mapping) else None
        if not isinstance(identity, Mapping):
            raise ValueError("journal omitted the current unit identity")
        if identity.get("scope") != self._manager.scope:
            raise ValueError("journaled unit scope does not match the selected manager")
        return _pid(identity.get("main_pid"), "current"), _argv(command, "current")

    def _require_current_is_pre_activation(self, record: Mapping[str, Any]) -> None:
        self._require_ingress_fenced(record)
        previous = self._pre_activation_process(record)
        current = self._current_process(record)
        if current != previous:
            raise ValueError("live unit journal changed before candidate activation")
        observed = self._controller.read_unit(self._manager, self._unit)
        if (not isinstance(observed, UnitObservation)
                or observed.unit != self._unit or observed.context != self._manager
                or observed.active_state != "active"
                or observed.main_pid != previous[0]
                or observed.daemon_reload_required
                or observed.effective_exec_start != _exec_start(previous[1])):
            raise ValueError("fresh systemd identity does not match pre-activation evidence")
        if self._fresh_argv(observed.main_pid) != previous[1]:
            raise ValueError("fresh process command does not match pre-activation evidence")

    @staticmethod
    def _require_ingress_fenced(record: Mapping[str, Any]) -> None:
        if (record.get("ingress_fence_state") != "confirmed"
                or record.get("drain_state") != "confirmed"):
            raise ValueError("deployment ingress fence is not confirmed")

    def _fresh_argv(self, pid: int) -> tuple[str, ...]:
        process = self._process_reader(pid)
        if (not isinstance(process, Mapping) or process.get("pid") != pid
                or not isinstance(process.get("argv"), (list, tuple))
                or any(not isinstance(part, str) or not part for part in process["argv"])):
            raise ValueError("fresh process identity is unavailable")
        return tuple(process["argv"])

    @staticmethod
    def _candidate_exec(root: str) -> ExecStartIdentity:
        python = f"{root}/venv/bin/python"
        return ExecStartIdentity(
            path=python,
            argv=(python, f"{root}/ops/launch_locus.py", "--port", "18769"),
        )

    @staticmethod
    def _transaction_id(record: Mapping[str, Any]) -> str:
        value = record.get("transaction_id")
        if not isinstance(value, str) or not value:
            raise ValueError("journal omitted the deployment transaction ID")
        return value

    @staticmethod
    def _failure(reason_code: Any) -> Mapping[str, Any]:
        reason = (reason_code if isinstance(reason_code, str) and reason_code
                  else "activation_unverified")
        return {"verified": False, "reason_code": reason[:64]}
