"""Scope-bound systemd unit restart observations.

This module deliberately does not select another user's manager or invoke
``sudo``. A user-manager operation is valid only when the caller already runs
as that manager's UID. A system-manager operation always targets the system
manager and relies on the caller's existing permissions.

Restart evidence is content-free. The loaded ``ExecStart`` and process argv
are compared in memory and are never copied into the returned receipt.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import os
from pathlib import Path
import re
import shlex
import subprocess
from typing import Callable, Literal, Protocol


_UNIT_NAME = re.compile(r"^[A-Za-z0-9_.:@-]{1,200}\.service$")
_UNIT_PROPERTIES = ("ActiveState", "MainPID", "NeedDaemonReload", "ExecStart")
_EXEC_RUNTIME_FIELDS = {"start_time", "stop_time", "pid", "code", "status"}


@dataclass(frozen=True)
class SystemdManagerContext:
    """Identify one system manager or one UID-owned user manager.

    ``uid`` is the manager UID: zero for the system manager and the owning
    account's numeric UID for a user manager. User-manager requests are only
    issued when the caller's effective UID equals this value.
    """

    scope: Literal["system", "user"]
    uid: int

    def __post_init__(self) -> None:
        if (not isinstance(self.scope, str)
                or self.scope not in {"system", "user"}):
            raise ValueError("systemd manager scope must be system or user")
        if type(self.uid) is not int or self.uid < 0:
            raise ValueError("systemd manager UID must be a non-negative integer")
        if self.scope == "system" and self.uid != 0:
            raise ValueError("the system manager context must use UID 0")


@dataclass(frozen=True)
class UnitObservation:
    """Fresh, bounded unit properties read from one explicit manager."""

    unit: str
    context: SystemdManagerContext
    active_state: str
    main_pid: int
    daemon_reload_required: bool
    effective_exec_start: "ExecStartIdentity"


@dataclass(frozen=True)
class ExecStartIdentity:
    """Stable loaded ExecStart fields, excluding systemd runtime status."""

    path: str
    argv: tuple[str, ...]


@dataclass(frozen=True)
class RestartEvidence:
    """Content-free result of an attempted restart and postcondition check."""

    verified: bool
    reason_code: str
    unit: str
    scope: str
    manager_uid: int
    previous_pid: int
    main_pid: int | None = None


@dataclass(frozen=True)
class DaemonReloadEvidence:
    """Content-free proof that one manager loaded the planned unit command."""

    verified: bool
    reason_code: str
    unit: str
    scope: str
    manager_uid: int
    main_pid: int | None = None


class CommandRunner(Protocol):
    def __call__(self, command: Sequence[str], **kwargs): ...


class SystemdPreconditionError(ValueError):
    """A unit cannot be restarted under the captured plan."""


class SystemdUnitController:
    """Perform one scope-bound restart and verify its process postcondition.

    ``expected_exec_start`` is the stable path/argv identity expected from the
    candidate unit after the selected manager has loaded it. Runtime fields in
    systemd's ExecStart serialization (PID, timestamps, and exit status) are
    intentionally excluded.
    ``expected_argv`` is the candidate process argv from the deployment plan.
    Both are checked, at different boundaries, to bind manager configuration
    to the process that actually starts.
    """

    def __init__(self, *, run: CommandRunner = subprocess.run,
                 process_reader: Callable[[int], Mapping] | None = None):
        self._run = run
        self._process_reader = process_reader or self._read_process

    def read_unit(self, context: SystemdManagerContext,
                  unit: str) -> UnitObservation:
        self._validate_unit(unit)
        self._validate_context(context)
        command = self._manager_command(context)
        command.extend(("show", unit, "--no-pager"))
        for property_name in _UNIT_PROPERTIES:
            command.extend(("--property", property_name))
        try:
            result = self._run(command, check=True, capture_output=True,
                               stdin=subprocess.DEVNULL, text=True, timeout=5)
        except Exception as exc:
            raise RuntimeError("systemd unit observation failed") from exc
        fields = self._parse_properties(getattr(result, "stdout", ""))
        try:
            pid = int(fields["MainPID"])
        except (TypeError, ValueError) as exc:
            raise ValueError("systemd returned an invalid MainPID") from exc
        reload_value = fields["NeedDaemonReload"]
        if reload_value not in {"yes", "no"}:
            raise ValueError("systemd returned an invalid NeedDaemonReload value")
        active_state = fields["ActiveState"]
        exec_start_value = fields["ExecStart"]
        if not active_state or not exec_start_value:
            raise ValueError("systemd omitted required unit properties")
        exec_start = self._parse_exec_start(exec_start_value)
        return UnitObservation(
            unit=unit,
            context=context,
            active_state=active_state,
            main_pid=pid,
            daemon_reload_required=(reload_value == "yes"),
            effective_exec_start=exec_start,
        )

    def validate_restart_allowed(
            self, context: SystemdManagerContext, unit: str, *,
            expected_exec_start: ExecStartIdentity,
            expected_previous_pid: int,
            expected_previous_argv: Sequence[str]) -> UnitObservation:
        """Bind the live pre-restart process to the journaled snapshot."""
        self._validate_exec_start_identity(expected_exec_start)
        previous_argv = self._validate_expected_argv(expected_previous_argv)
        if type(expected_previous_pid) is not int or expected_previous_pid <= 0:
            raise ValueError("journaled previous MainPID is invalid")
        observed = self.read_unit(context, unit)
        self._require_journaled_process(
            observed, expected_previous_pid, previous_argv)
        if observed.daemon_reload_required:
            raise SystemdPreconditionError("systemd daemon-reload is required")
        if observed.effective_exec_start != expected_exec_start:
            raise SystemdPreconditionError("loaded ExecStart does not match the candidate plan")
        return observed

    def restart_and_verify(
            self, context: SystemdManagerContext, unit: str, *,
            expected_exec_start: ExecStartIdentity,
            expected_previous_pid: int,
            expected_previous_argv: Sequence[str],
            expected_argv: Sequence[str]) -> RestartEvidence:
        """Restart only a matching loaded unit and verify fresh process evidence.

        A failed command is never treated as proof that the restart did not
        happen. This method returns unverified evidence on command failure or
        any failed postcondition; transaction recovery must inspect the host.
        """
        expected_argv = self._validate_expected_argv(expected_argv)
        before = self.validate_restart_allowed(
            context, unit, expected_exec_start=expected_exec_start,
            expected_previous_pid=expected_previous_pid,
            expected_previous_argv=expected_previous_argv)
        command = self._manager_command(context)
        command.extend(("restart", unit))
        try:
            self._run(command, check=True, capture_output=True,
                      stdin=subprocess.DEVNULL, text=True, timeout=30)
        except Exception:
            return self._evidence(before, verified=False,
                                  reason_code="restart_command_failed")

        try:
            after = self.read_unit(context, unit)
        except Exception:
            return self._evidence(before, verified=False,
                                  reason_code="post_restart_observation_failed")
        if after.active_state != "active" or after.main_pid <= 0:
            return self._evidence(before, verified=False,
                                  reason_code="post_restart_unit_inactive",
                                  main_pid=after.main_pid if after.main_pid > 0 else None)
        if after.main_pid == before.main_pid:
            return self._evidence(before, verified=False,
                                  reason_code="main_pid_not_replaced",
                                  main_pid=after.main_pid)
        if (after.daemon_reload_required
                or after.effective_exec_start != expected_exec_start):
            return self._evidence(before, verified=False,
                                  reason_code="post_restart_unit_mismatch",
                                  main_pid=after.main_pid)
        try:
            process = self._process_reader(after.main_pid)
        except Exception:
            return self._evidence(before, verified=False,
                                  reason_code="post_restart_process_unreadable",
                                  main_pid=after.main_pid)
        if not self._valid_process(process, after.main_pid):
            return self._evidence(before, verified=False,
                                  reason_code="post_restart_process_unreadable",
                                  main_pid=after.main_pid)
        if tuple(process["argv"]) != expected_argv:
            return self._evidence(before, verified=False,
                                  reason_code="post_restart_command_mismatch",
                                  main_pid=after.main_pid)
        return self._evidence(before, verified=True,
                              reason_code="verified", main_pid=after.main_pid)

    def daemon_reload_and_verify(
            self, context: SystemdManagerContext, unit: str, *,
            expected_exec_start: ExecStartIdentity,
            expected_previous_pid: int,
            expected_previous_argv: Sequence[str]) -> DaemonReloadEvidence:
        """Reload one explicit manager and prove its candidate command loaded.

        The gateway process must remain the same journaled process across the
        reload. Command failure or ambiguous postconditions return unverified
        evidence; the caller must keep ingress fenced and reconcile.
        """
        self._validate_exec_start_identity(expected_exec_start)
        previous_argv = self._validate_expected_argv(expected_previous_argv)
        if type(expected_previous_pid) is not int or expected_previous_pid <= 0:
            raise ValueError("journaled previous MainPID is invalid")
        self._validate_context(context)
        self._validate_unit(unit)

        before = self.read_unit(context, unit)
        self._require_journaled_process(
            before, expected_previous_pid, previous_argv)
        command = self._manager_command(context)
        command.append("daemon-reload")
        try:
            self._run(command, check=True, capture_output=True,
                      stdin=subprocess.DEVNULL, text=True, timeout=30)
        except Exception:
            return self._reload_evidence(
                context, unit, verified=False,
                reason_code="daemon_reload_command_failed")

        try:
            after = self.read_unit(context, unit)
            self._require_journaled_process(
                after, expected_previous_pid, previous_argv)
        except SystemdPreconditionError:
            return self._reload_evidence(
                context, unit, verified=False,
                reason_code="post_reload_process_changed")
        except Exception:
            return self._reload_evidence(
                context, unit, verified=False,
                reason_code="post_reload_observation_failed")
        if after.daemon_reload_required:
            return self._reload_evidence(
                context, unit, verified=False,
                reason_code="daemon_reload_still_required")
        if after.effective_exec_start != expected_exec_start:
            return self._reload_evidence(
                context, unit, verified=False,
                reason_code="loaded_execstart_mismatch")
        return self._reload_evidence(
            context, unit, verified=True, reason_code="verified",
            main_pid=after.main_pid)

    def _require_journaled_process(
            self, observed: UnitObservation, expected_pid: int,
            expected_argv: tuple[str, ...]) -> None:
        if observed.active_state != "active" or observed.main_pid <= 0:
            raise SystemdPreconditionError("deployment unit is not active")
        if observed.main_pid != expected_pid:
            raise SystemdPreconditionError(
                "live MainPID does not match the journaled process")
        try:
            process = self._process_reader(observed.main_pid)
        except Exception as exc:
            raise SystemdPreconditionError(
                "journaled process identity is unreadable") from exc
        if (not self._valid_process(process, observed.main_pid)
                or tuple(process["argv"]) != expected_argv):
            raise SystemdPreconditionError(
                "live process command does not match the journaled snapshot")

    @staticmethod
    def _reload_evidence(
            context: SystemdManagerContext, unit: str, *, verified: bool,
            reason_code: str, main_pid: int | None = None) -> DaemonReloadEvidence:
        return DaemonReloadEvidence(
            verified=verified, reason_code=reason_code, unit=unit,
            scope=context.scope, manager_uid=context.uid, main_pid=main_pid)

    def _manager_command(self, context: SystemdManagerContext) -> list[str]:
        command = ["systemctl", "--user" if context.scope == "user" else "--system",
                   "--no-ask-password"]
        return command

    def _validate_context(self, context: SystemdManagerContext) -> None:
        if not isinstance(context, SystemdManagerContext):
            raise TypeError("an explicit systemd manager context is required")
        if context.scope == "user" and os.geteuid() != context.uid:
            raise PermissionError(
                "caller UID does not own the requested user systemd manager")

    @staticmethod
    def _validate_unit(unit: str) -> None:
        if not isinstance(unit, str) or not _UNIT_NAME.fullmatch(unit):
            raise ValueError("a valid systemd service unit name is required")

    @staticmethod
    def _parse_properties(stdout: object) -> dict[str, str]:
        if not isinstance(stdout, str):
            raise ValueError("systemd returned unreadable unit properties")
        fields: dict[str, str] = {}
        for line in stdout.splitlines():
            name, separator, value = line.partition("=")
            if not separator or name not in _UNIT_PROPERTIES:
                continue
            if name in fields:
                raise ValueError("systemd returned duplicate unit properties")
            fields[name] = value
        if set(fields) != set(_UNIT_PROPERTIES):
            raise ValueError("systemd omitted required unit properties")
        return fields

    @staticmethod
    def _parse_exec_start(value: str) -> ExecStartIdentity:
        """Parse the stable command fields from systemd's ExecStart object.

        The remaining serialized fields describe the most recent invocation
        and naturally change after restart. Unsupported or ambiguous command
        serialization fails closed.
        """
        text = value.strip()
        if len(text) < 2 or text[0] != "{" or text[-1] != "}":
            raise ValueError("systemd returned an unreadable ExecStart value")
        fields = SystemdUnitController._split_exec_start_fields(text[1:-1])
        if len(fields) < 3:
            raise ValueError("systemd returned an unreadable ExecStart value")
        path_field = SystemdUnitController._exec_field(fields[0])
        argv_field = SystemdUnitController._exec_field(fields[1])
        ignore_field = SystemdUnitController._exec_field(fields[2])
        if (path_field[0] != "path" or argv_field[0] != "argv[]"
                or ignore_field != ("ignore_errors", "no")):
            raise ValueError("systemd returned an unreadable ExecStart value")
        seen = set()
        for field in fields[3:]:
            name, _ = SystemdUnitController._exec_field(field)
            if name not in _EXEC_RUNTIME_FIELDS or name in seen:
                raise ValueError("systemd returned ambiguous ExecStart runtime fields")
            seen.add(name)
        try:
            path_parts = shlex.split(path_field[1], posix=True)
            argv = tuple(shlex.split(argv_field[1], posix=True))
        except ValueError as exc:
            raise ValueError("systemd returned an unreadable ExecStart value") from exc
        if (len(path_parts) != 1 or not path_parts[0] or not argv
                or argv[0] != path_parts[0]):
            raise ValueError("systemd returned an inconsistent ExecStart value")
        return ExecStartIdentity(path=path_parts[0], argv=argv)

    @staticmethod
    def _split_exec_start_fields(value: str) -> list[str]:
        fields: list[str] = []
        current: list[str] = []
        quote: str | None = None
        escaped = False
        for character in value:
            current.append(character)
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif quote is not None:
                if character == quote:
                    quote = None
            elif character in {"'", '"'}:
                quote = character
            elif character == ";":
                current.pop()
                fields.append("".join(current).strip())
                current = []
        if quote is not None or escaped:
            raise ValueError("systemd returned an unreadable ExecStart value")
        fields.append("".join(current).strip())
        if any(not field for field in fields):
            raise ValueError("systemd returned an unreadable ExecStart value")
        return fields

    @staticmethod
    def _exec_field(field: str) -> tuple[str, str]:
        name, separator, value = field.partition("=")
        if not separator or not name.strip() or not value.strip():
            raise ValueError("systemd returned an unreadable ExecStart field")
        return name.strip(), value.strip()

    @staticmethod
    def _validate_exec_start_identity(value: object) -> None:
        if (not isinstance(value, ExecStartIdentity)
                or not value.path or not isinstance(value.path, str)
                or not isinstance(value.argv, tuple) or not value.argv
                or any(not isinstance(arg, str) for arg in value.argv)
                or value.argv[0] != value.path):
            raise ValueError("candidate loaded ExecStart identity is invalid")

    @staticmethod
    def _validate_expected_argv(argv: Sequence[str]) -> tuple[str, ...]:
        if (not isinstance(argv, (list, tuple)) or not argv
                or any(not isinstance(value, str) for value in argv)
                or not argv[0]):
            raise ValueError("candidate process argv must be a non-empty string list")
        return tuple(argv)

    @staticmethod
    def _valid_process(process: object, pid: int) -> bool:
        if not isinstance(process, Mapping) or process.get("pid") != pid:
            return False
        argv = process.get("argv")
        return (isinstance(argv, (list, tuple)) and bool(argv)
                and all(isinstance(value, str) for value in argv)
                and bool(argv[0]))

    @staticmethod
    def _evidence(before: UnitObservation, *, verified: bool,
                  reason_code: str, main_pid: int | None = None) -> RestartEvidence:
        return RestartEvidence(
            verified=verified,
            reason_code=reason_code,
            unit=before.unit,
            scope=before.context.scope,
            manager_uid=before.context.uid,
            previous_pid=before.main_pid,
            main_pid=main_pid,
        )

    @staticmethod
    def _read_process(pid: int) -> Mapping:
        try:
            argv = tuple(part.decode("utf-8", "replace") for part in
                         Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
                         if part)
        except OSError as exc:
            raise ValueError("cannot read the observed process command") from exc
        return {"pid": pid, "argv": argv}


__all__ = [
    "DaemonReloadEvidence",
    "ExecStartIdentity",
    "RestartEvidence",
    "SystemdManagerContext",
    "SystemdPreconditionError",
    "SystemdUnitController",
    "UnitObservation",
]
