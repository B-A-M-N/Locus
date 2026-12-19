"""Read-only verification that one identified release is still paused."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Callable, Protocol

from gateway.deployment.admission_fence import GatewayAdmissionFence
from gateway.deployment.journal import (
    _redact_command_text,
    _validate_commands,
    _validate_record_values,
    _validate_unit_identities,
)


_UNIT_IDENTITY_FIELDS = {
    "unit", "scope", "user", "group", "main_pid", "active_state",
    "sub_state", "fragment_path", "daemon_reload_required",
}


class ReadinessEvidenceReader(Protocol):
    """Authenticated status and release-manifest observations."""

    def read_status(self, expected_pid: int) -> Mapping[str, Any]: ...

    def verify_release(self, release_root: str) -> Mapping[str, Any]: ...


class PausedReleaseVerifier:
    """Bind authenticated paused status to one verified release identity.

    The status reader must authenticate the local control request and bind it
    to ``expected_pid``. Admission-state interpretation is delegated to the
    existing :class:`GatewayAdmissionFence` projection. Unit evidence is
    included only when an explicit reader is injected.
    """

    def __init__(self, reader: ReadinessEvidenceReader, *,
                 unit_evidence_reader: Callable[[int], Mapping[str, Any]] | None = None):
        if not callable(getattr(reader, "read_status", None)) or not callable(
                getattr(reader, "verify_release", None)):
            raise TypeError("an authenticated status and release verifier is required")
        if unit_evidence_reader is not None and not callable(unit_evidence_reader):
            raise TypeError("unit evidence reader must be callable")
        self._reader = reader
        self._unit_evidence_reader = unit_evidence_reader

    def verify_paused_release(self, expected_release: Mapping[str, Any],
                              expected_pid: int) -> dict[str, Any]:
        """Return bounded evidence only when identity and paused state agree."""
        expected = self._expected_release(expected_release)
        if type(expected_pid) is not int or expected_pid <= 0:
            raise ValueError("expected gateway PID is invalid")

        try:
            status = self._reader.read_status(expected_pid)
        except Exception as exc:
            raise ValueError("authenticated gateway status is unavailable") from exc
        if (not isinstance(status, Mapping)
                or status.get("control_peer_pid") != expected_pid):
            raise ValueError("authenticated status does not match the expected gateway PID")

        receipt = status.get("deployment_receipt")
        if (not isinstance(receipt, Mapping)
                or receipt.get("artifact_state") != "verified"
                or receipt.get("release_id") != expected["release_id"]
                or receipt.get("deployed_commit") != expected["commit"]
                or receipt.get("artifact_identity") != expected["artifact_digest"]):
            raise ValueError("authenticated gateway receipt does not match the expected release")

        try:
            manifest = self._reader.verify_release(expected["release_root"])
        except Exception as exc:
            raise ValueError("expected release manifest could not be verified") from exc
        if not isinstance(manifest, Mapping) or manifest.get("verified") is not True:
            raise ValueError("expected release manifest is not verified")
        manifest_identity = {
            "release_id": manifest.get("release_id"),
            "commit": manifest.get("source_commit", manifest.get("commit")),
            "artifact_digest": manifest.get(
                "artifact_identity", manifest.get("artifact_digest")),
            "release_root": expected["release_root"],
            "verified": True,
        }
        if any(manifest_identity[field] != expected[field] for field in (
                "release_id", "commit", "artifact_digest", "release_root")):
            raise ValueError("verified manifest does not match the expected release")

        # Require the full global, per-route, and authority fence before
        # interpreting counters. _fenced_counts also checks this, but keeping
        # the state proof explicit makes the read contract hard to weaken.
        if not GatewayAdmissionFence._is_fenced(status):
            raise ValueError("authenticated status does not prove paused admission")
        try:
            counts = GatewayAdmissionFence._fenced_counts(status)
        except (TypeError, ValueError, KeyError) as exc:
            raise ValueError("authenticated status does not prove paused admission") from exc
        if counts["active"] != 0 or counts["queued"] != 0:
            raise ValueError("paused admission still has active or queued work")

        generation = status.get("runtime_generation")
        if type(generation) is not int or generation < 0:
            raise ValueError("authenticated status omitted a valid runtime generation")
        evidence: dict[str, Any] = {
            "verified": True,
            "release_identity": manifest_identity,
            "evidence_id": f"paused_pid_{expected_pid}_gen_{generation}",
            "active": 0,
            "queued": 0,
        }
        if self._unit_evidence_reader is not None:
            evidence.update(self._unit_evidence(expected_pid))
        return evidence

    @staticmethod
    def _expected_release(value: Any) -> dict[str, str]:
        fields = ("release_id", "commit", "artifact_digest", "release_root")
        if (not isinstance(value, Mapping) or value.get("verified") is not True
                or any(not isinstance(value.get(field), str) or not value[field]
                       or len(value[field]) > 512 for field in fields)):
            raise ValueError("expected release identity is incomplete or unverified")
        return {field: value[field] for field in fields}

    def _unit_evidence(self, expected_pid: int) -> dict[str, Any]:
        try:
            raw = self._unit_evidence_reader(expected_pid)
        except Exception as exc:
            raise ValueError("fresh unit evidence is unavailable") from exc
        if not isinstance(raw, Mapping):
            raise ValueError("fresh unit evidence is malformed")
        units = raw.get("unit_identities")
        commands = raw.get("effective_commands")
        if (not isinstance(units, Mapping) or not units or len(units) > 8
                or not isinstance(commands, Mapping) or len(commands) > 8
                or set(units) != set(commands)):
            raise ValueError("fresh unit identities and commands are incomplete")
        gateway = units.get("fi-gateway.service")
        if (not isinstance(gateway, Mapping)
                or gateway.get("main_pid") != expected_pid
                or gateway.get("active_state") != "active"
                or gateway.get("daemon_reload_required") is not False):
            raise ValueError("fresh gateway unit evidence does not match the expected PID")
        for unit_name, command in commands.items():
            if (not isinstance(unit_name, str) or not unit_name
                    or not isinstance(command, (list, tuple)) or not command
                    or len(command) > 128
                    or any(not isinstance(part, str) or not part for part in command)):
                raise ValueError("fresh effective command evidence is malformed")
            if any(len(part) > 512 for part in command):
                raise ValueError("fresh effective command evidence is too large")
        sanitized_units: dict[str, Any] = {}
        for name, identity in units.items():
            if (not isinstance(name, str) or not name or not isinstance(identity, Mapping)
                    or set(identity) - _UNIT_IDENTITY_FIELDS):
                raise ValueError("fresh unit identity evidence contains unsupported fields")
            for field, item in identity.items():
                if field == "main_pid":
                    if type(item) is not int or item < 0:
                        raise ValueError("fresh unit identity PID is malformed")
                elif field == "daemon_reload_required":
                    if type(item) is not bool:
                        raise ValueError("fresh unit reload evidence is malformed")
                elif not isinstance(item, str) or not item or len(item) > 512:
                    raise ValueError("fresh unit identity evidence is malformed")
            sanitized_units[name] = dict(identity)
        redacted_commands = _redact_command_text({
            name: list(command) for name, command in commands.items()})
        _validate_unit_identities(sanitized_units)
        _validate_commands(redacted_commands)
        _validate_record_values(sanitized_units)
        return {"unit_identities": sanitized_units,
                "effective_commands": redacted_commands}
