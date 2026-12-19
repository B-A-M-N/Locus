"""Read-only host evidence collector for deployment transactions.

The collector has no host effects of its own. A platform adapter supplies
systemd, process, authenticated control, manifest, and credential-presence
observations; this module binds them into the transaction journal contract and
rejects any disagreement before staging or cutover can begin.
"""

from __future__ import annotations

import re
import subprocess
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol
import grp
import os
import pwd


USER_UNITS = ("fi-gateway.service", "locus-dashboard.service")
GO_SYSTEM_UNITS = ("locus-concurrencyd.service", "locus-operator-broker.service")
_SAFE_CHECK = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


class HostEvidenceReader(Protocol):
    """Read-only host observers consumed by :class:`HostPreflight`."""

    def read_unit(self, scope: str, unit: str) -> Mapping[str, Any]: ...
    def read_process(self, pid: int) -> Mapping[str, Any]: ...
    def read_status(self, expected_pid: int) -> Mapping[str, Any]: ...
    def verify_release(self, release_root: str) -> Mapping[str, Any]: ...
    def credential_presence(self) -> Mapping[str, bool]: ...


class SystemdHostEvidenceReader:
    """Read current systemd, ``/proc``, and authenticated gateway evidence.

    The command runner and the process/status readers are injectable for
    qualification. Production defaults are read-only; all command failures
    are reported by type and never echo unit output or environment values.
    """

    def __init__(self, *, run=subprocess.run, process_reader=None,
                 status_reader=None, release_verifier=None):
        self._run = run
        self._process_reader = process_reader or self._read_process
        self._status_reader = status_reader or self._read_status
        self._release_verifier = release_verifier
        self._last_status: Mapping[str, Any] | None = None

    def read_unit(self, scope: str, unit: str) -> Mapping[str, Any]:
        if scope not in {"user", "system"} or not isinstance(unit, str) or not unit:
            raise ValueError("invalid systemd unit observation request")
        command = ["systemctl"]
        if scope == "user":
            command.append("--user")
        command.extend(("show", unit, "--no-pager", "-p", "MainPID",
                        "-p", "ActiveState", "-p", "FragmentPath",
                        "-p", "NeedDaemonReload"))
        try:
            result = self._run(command, check=True, capture_output=True,
                               text=True, timeout=5)
        except Exception as exc:
            raise RuntimeError(
                f"systemd observation failed ({type(exc).__name__})") from exc
        fields = {}
        for line in str(getattr(result, "stdout", "")).splitlines():
            name, separator, value = line.partition("=")
            if separator and name in {"MainPID", "ActiveState", "FragmentPath",
                                      "NeedDaemonReload"}:
                fields[name] = value
        reload_required = fields.get("NeedDaemonReload")
        if reload_required not in {"yes", "no"}:
            raise ValueError("systemd returned an invalid NeedDaemonReload value")
        try:
            pid = int(fields.get("MainPID", "0"))
        except (TypeError, ValueError) as exc:
            raise ValueError("systemd returned an invalid MainPID") from exc
        if pid <= 0 or fields.get("ActiveState") != "active":
            raise ValueError(f"deployment unit {unit} is not active")
        process = self._process_reader(pid)
        if not isinstance(process, Mapping) or process.get("pid") != pid:
            raise ValueError(f"cannot identify the MainPID for {unit}")
        argv = process.get("argv")
        if not isinstance(argv, (list, tuple)) or not argv:
            raise ValueError(f"cannot read the effective command for {unit}")
        release_root = process.get("release_root") or self._find_release_root(
            [process.get("executable", ""), *argv])
        return {
            "active_state": fields["ActiveState"],
            "main_pid": pid,
            "user": process.get("user"),
            "group": process.get("group"),
            "fragment_path": fields.get("FragmentPath"),
            "daemon_reload_required": reload_required == "yes",
            "release_root": release_root,
            "effective_command": list(argv),
        }

    def read_process(self, pid: int) -> Mapping[str, Any]:
        return self._process_reader(pid)

    def read_status(self, expected_pid: int) -> Mapping[str, Any]:
        status = self._status_reader(expected_pid)
        if not isinstance(status, Mapping):
            raise ValueError("authenticated gateway status is unreadable")
        self._last_status = status
        return status

    def verify_release(self, release_root: str) -> Mapping[str, Any]:
        if self._release_verifier is not None:
            return self._release_verifier(release_root)
        from gateway.runtime.deployment_identity import verified_release_identity
        return verified_release_identity(release_root)

    def credential_presence(self) -> Mapping[str, bool]:
        """Report credential evidence proven by the authenticated status read.

        Provider credentials are route and account scoped; status does not
        expose their presence, so this observer must not infer it from caller
        authentication settings.
        """
        status = self._last_status
        if not isinstance(status, Mapping):
            raise ValueError("credentials cannot be checked before authenticated status")
        return {"gateway_status_authentication_verified": True}

    @staticmethod
    def _read_status(expected_pid: int) -> Mapping[str, Any]:
        from gateway.runtime.operator_cli import _control_request
        return _control_request("status", expected_peer_pid=expected_pid)

    @staticmethod
    def _read_process(pid: int) -> Mapping[str, Any]:
        root = Path(f"/proc/{pid}")
        try:
            raw_argv = (root / "cmdline").read_bytes()
            argv = [part.decode("utf-8", "replace")
                    for part in raw_argv.split(b"\0") if part]
            status_lines = (root / "status").read_text(encoding="ascii").splitlines()
            effective_uid = int(next(
                line.split()[2] for line in status_lines if line.startswith("Uid:")))
            effective_gid = int(next(
                line.split()[2] for line in status_lines if line.startswith("Gid:")))
            executable = os.readlink(root / "exe")
        except (OSError, StopIteration, ValueError) as exc:
            raise ValueError("cannot read the observed process identity") from exc
        try:
            user = pwd.getpwuid(effective_uid).pw_name
        except KeyError:
            user = str(effective_uid)
        try:
            group = grp.getgrgid(effective_gid).gr_name
        except KeyError:
            group = str(effective_gid)
        return {"pid": pid, "argv": argv, "user": user, "group": group,
                "executable": executable}

    @staticmethod
    def _find_release_root(arguments: list[Any]) -> str:
        for argument in arguments:
            if not isinstance(argument, str) or not argument.startswith("/"):
                continue
            try:
                path = Path(argument).resolve(strict=True)
            except OSError:
                continue
            for parent in (path, *path.parents):
                if any((parent / name).is_file() for name in
                       ("manifest.json", "release_manifest.json")):
                    return str(parent)
        raise ValueError("the running process is not rooted in a verifiable release")


def _required_text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"host preflight omitted {label}")
    return value


def _unit_evidence(reader: HostEvidenceReader, scope: str,
                   unit: str) -> tuple[dict[str, Any], list[str], Mapping[str, Any]]:
    raw = reader.read_unit(scope, unit)
    if not isinstance(raw, Mapping):
        raise ValueError(f"host preflight could not inspect {unit}")
    state = str(raw.get("active_state", "")).lower()
    pid = raw.get("main_pid")
    if state != "active" or type(pid) is not int or pid <= 0:
        raise ValueError(f"deployment unit {unit} is not active with a verified MainPID")
    reload_required = raw.get("daemon_reload_required")
    if type(reload_required) is not bool:
        raise ValueError(f"deployment unit {unit} reload state is unreadable")
    if reload_required:
        raise ValueError(f"deployment unit {unit} needs systemd daemon-reload")
    process = reader.read_process(pid)
    if (not isinstance(process, Mapping) or process.get("pid") != pid
            or not isinstance(process.get("argv"), (list, tuple))
            or not process.get("argv")
            or any(not isinstance(arg, str) for arg in process["argv"])):
        raise ValueError(f"deployment unit {unit} process identity is unreadable")
    command = raw.get("effective_command")
    if (not isinstance(command, (list, tuple)) or not command
            or any(not isinstance(arg, str) for arg in command)):
        raise ValueError(f"deployment unit {unit} effective command is unreadable")
    identity = {
        "unit": unit,
        "scope": scope,
        "user": _required_text(raw.get("user"), f"{unit} user identity"),
        "group": _required_text(raw.get("group"), f"{unit} group identity"),
        "main_pid": pid,
        "active_state": state,
        "fragment_path": _required_text(
            raw.get("fragment_path"), f"{unit} unit file identity"),
        "daemon_reload_required": reload_required,
    }
    release_root = _required_text(raw.get("release_root"), f"{unit} release root")
    return identity, list(command), {"pid": pid, "release_root": release_root}


class HostPreflight:
    """Collect and cross-check the active release before a deployment run.

    ``candidate_release_identity`` names the planned release, commit, and
    target path. Its artifact digest is optional until staging builds and
    verifies the complete deployed bundle. No live host state is changed.
    """

    def __init__(self, reader: HostEvidenceReader, *,
                 candidate_release_identity: Mapping[str, Any],
                 authority_mode: str):
        self.reader = reader
        self.candidate = dict(candidate_release_identity)
        self.authority_mode = str(authority_mode or "").lower()

    def collect(self) -> dict[str, Any]:
        required_identity = ("release_id", "commit", "release_root")
        if (self.candidate.get("verified") is not False
                or set(self.candidate) - {"release_id", "commit", "source_commit",
                                         "artifact_digest", "verified",
                                         "release_root", "manifest_path"}
                or any(not self.candidate.get(field) for field in required_identity)):
            raise ValueError("deployment candidate must have a complete unverified identity")
        if self.authority_mode not in {"python", "shadow", "go"}:
            raise ValueError("deployment serving authority is unknown")

        unit_identities: dict[str, Any] = {}
        effective_commands: dict[str, list[str]] = {}
        unit_runtime: dict[str, Mapping[str, Any]] = {}
        for unit in USER_UNITS:
            identity, command, runtime = _unit_evidence(self.reader, "user", unit)
            unit_identities[unit] = identity
            effective_commands[unit] = command
            unit_runtime[unit] = runtime

        if self.authority_mode == "go":
            for unit in GO_SYSTEM_UNITS:
                identity, command, runtime = _unit_evidence(self.reader, "system", unit)
                unit_identities[unit] = identity
                effective_commands[unit] = command
                unit_runtime[unit] = runtime

        gateway_pid = int(unit_runtime["fi-gateway.service"]["pid"])
        status = self.reader.read_status(gateway_pid)
        if (not isinstance(status, Mapping)
                or status.get("control_peer_pid") != gateway_pid):
            raise ValueError("authenticated gateway status did not match the observed MainPID")
        authority = status.get("capacity_authority")
        observed_mode = (authority.get("mode", "").lower()
                         if isinstance(authority, Mapping)
                         and isinstance(authority.get("mode"), str) else "")
        if observed_mode != self.authority_mode:
            raise ValueError("requested serving authority does not match authenticated gateway status")

        receipt = status.get("deployment_receipt")
        if not isinstance(receipt, Mapping) or receipt.get("artifact_state") != "verified":
            raise ValueError("running gateway release identity is not artifact-verified")
        gateway_root = unit_runtime["fi-gateway.service"]["release_root"]
        gateway_manifest = self.reader.verify_release(gateway_root)
        previous = self._verified_identity(gateway_manifest, gateway_root)
        advertised = {
            "release_id": receipt.get("release_id"),
            "commit": receipt.get("deployed_commit"),
            "artifact_digest": receipt.get("artifact_identity"),
        }
        if any(advertised[key] != previous[key]
               for key in ("release_id", "commit", "artifact_digest")):
            raise ValueError("running gateway receipt disagrees with its verified release manifest")

        dashboard_root = unit_runtime["locus-dashboard.service"]["release_root"]
        dashboard_manifest = self._verified_identity(
            self.reader.verify_release(dashboard_root), dashboard_root)
        if any(dashboard_manifest[key] != previous[key]
               for key in ("release_id", "commit", "artifact_digest")):
            raise ValueError("gateway and dashboard do not use the same verified release")

        checks: dict[str, Any] = {
            "gateway_status_pid_binding": "PASS",
            "gateway_artifact_identity": "PASS",
            "dashboard_artifact_alignment": "PASS",
            "admission_open": self._require_admission_open(status),
            "go_authority_units": ("PASS" if self.authority_mode == "go"
                                   else "NOT_CONFIGURED"),
        }
        if self.authority_mode == "go":
            self._require_go_authority_ready(status)
        runtime_evidence = self._runtime_evidence(status)

        credentials = self.reader.credential_presence()
        if (not isinstance(credentials, Mapping) or not credentials
                or any(not isinstance(name, str) or not _SAFE_CHECK.fullmatch(name)
                       or type(present) is not bool
                       for name, present in credentials.items())):
            raise ValueError("credential presence checks must contain safe names and booleans only")
        if credentials.get("gateway_status_authentication_verified") is not True:
            raise ValueError("gateway status credential authentication was not verified")

        return {
            "candidate_release_identity": self.candidate,
            "previous_active_release": previous,
            "unit_identities": unit_identities,
            "effective_commands": effective_commands,
            "configuration_checks": checks,
            "credential_presence_checks": dict(credentials),
            "preflight_runtime_evidence": runtime_evidence,
        }

    def _runtime_evidence(self, status: Mapping[str, Any]) -> dict[str, Any]:
        generation = status.get("runtime_generation")
        if type(generation) is not int or generation < 0:
            raise ValueError("authenticated gateway status omitted its runtime generation")
        evidence: dict[str, Any] = {
            "evidence_version": 1,
            "runtime_generation": generation,
            "serving_authority": self.authority_mode,
            "authority_instance_id": None,
            "authority_epoch": None,
            "policy_revision": None,
            "policy_fingerprint": None,
        }
        if self.authority_mode == "go":
            section = status.get("capacity_authority")
            go = section.get("go") if isinstance(section, Mapping) else None
            live = go.get("live") if isinstance(go, Mapping) else None
            if not isinstance(live, Mapping):
                raise ValueError("Go runtime identity evidence is unavailable")
            evidence.update({
                "authority_instance_id": live.get("authority_instance_id"),
                "authority_epoch": live.get("authority_epoch"),
                "policy_revision": live.get("policy_revision"),
                "policy_fingerprint": live.get("policy_fingerprint"),
            })
            from gateway.deployment.journal import _validate_preflight_runtime_evidence
            _validate_preflight_runtime_evidence(evidence)
        return evidence

    @staticmethod
    def _verified_identity(manifest: Any, release_root: str) -> dict[str, Any]:
        if not isinstance(manifest, Mapping) or manifest.get("verified") is not True:
            raise ValueError("active release manifest is not verified")
        identity = {
            "release_id": manifest.get("release_id"),
            "commit": manifest.get("source_commit", manifest.get("commit")),
            "artifact_digest": manifest.get("artifact_identity",
                                             manifest.get("artifact_digest")),
            "release_root": release_root,
            "verified": True,
        }
        if any(not isinstance(identity[key], str) or not identity[key]
               for key in ("release_id", "commit", "artifact_digest")):
            raise ValueError("verified release manifest omitted a required identity")
        return identity

    @staticmethod
    def _require_admission_open(status: Mapping[str, Any]) -> str:
        if status.get("global_admission_draining") is not False:
            raise ValueError("current gateway admission is not confirmed open")
        controllers = status.get("controllers")
        if not isinstance(controllers, Mapping) or not controllers:
            raise ValueError("current route readiness is unavailable")
        if any(not isinstance(value, Mapping) or value.get("draining") is not False
               or value.get("health_state") != "healthy"
               for value in controllers.values()):
            raise ValueError("one or more gateway routes are not healthy and confirmed open")
        return "PASS"

    @staticmethod
    def _require_go_authority_ready(status: Mapping[str, Any]) -> None:
        section = status.get("capacity_authority")
        go = section.get("go") if isinstance(section, Mapping) else None
        live = go.get("live") if isinstance(go, Mapping) else None
        if (not isinstance(live, Mapping) or live.get("unavailable")
                or live.get("draining") is not False
                or live.get("recovery_pending") is not False):
            raise ValueError("Go authority is not confirmed reachable, recovered, and open")
