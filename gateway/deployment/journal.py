"""Durable, typed deployment transaction journal.

The journal is deliberately independent of systemd and runtime controls. A
controller records intent and observations here before performing external
actions, then reconciles those actions from authoritative evidence.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import uuid
from typing import Any, Iterator, Mapping

from gateway.deployment.locking import deployment_execution_lock


class DeploymentState(str, Enum):
    PREFLIGHT = "PREFLIGHT"
    STAGED = "STAGED"
    CHECKPOINTED = "CHECKPOINTED"
    DRAINING = "DRAINING"
    DRAINED = "DRAINED"
    ACTIVATING = "ACTIVATING"
    VERIFYING = "VERIFYING"
    ACTIVATION_AUTHORIZED = "ACTIVATION_AUTHORIZED"
    ACTIVE = "ACTIVE"
    ROLLING_BACK = "ROLLING_BACK"
    RECOVERY_REQUIRED = "RECOVERY_REQUIRED"
    SUPERSEDED = "SUPERSEDED"


_TRANSITIONS = {
    DeploymentState.PREFLIGHT: {DeploymentState.STAGED,
                                DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.STAGED: {DeploymentState.CHECKPOINTED,
                             DeploymentState.DRAINING,
                             DeploymentState.ROLLING_BACK,
                             DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.CHECKPOINTED: {DeploymentState.DRAINING,
                                   DeploymentState.ROLLING_BACK,
                                   DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.DRAINING: {DeploymentState.DRAINED,
                               DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.DRAINED: {DeploymentState.ACTIVATING,
                              DeploymentState.ROLLING_BACK,
                              DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.ACTIVATING: {DeploymentState.VERIFYING,
                                 DeploymentState.ROLLING_BACK,
                                 DeploymentState.RECOVERY_REQUIRED},
    # ACTIVE remains accepted here when validating older journals; new
    # transitions are guarded below and must persist the authorization step.
    DeploymentState.VERIFYING: {DeploymentState.ACTIVATION_AUTHORIZED,
                                DeploymentState.ACTIVE,
                                DeploymentState.ROLLING_BACK,
                                DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.ACTIVATION_AUTHORIZED: {
        DeploymentState.ACTIVE, DeploymentState.ROLLING_BACK,
        DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.ACTIVE: set(),
    DeploymentState.ROLLING_BACK: {DeploymentState.ROLLING_BACK,
                                   DeploymentState.ACTIVE,
                                   DeploymentState.RECOVERY_REQUIRED},
    DeploymentState.RECOVERY_REQUIRED: {DeploymentState.ROLLING_BACK,
                                        DeploymentState.RECOVERY_REQUIRED,
                                        DeploymentState.SUPERSEDED},
    DeploymentState.SUPERSEDED: set(),
}

_SNAPSHOT_FIELDS = {
    "candidate_release_identity",
    "previous_active_release",
    "unit_identities",
    "effective_commands",
    "pre_activation_unit_identities",
    "pre_activation_effective_commands",
    "configuration_checks",
    "credential_presence_checks",
    "preflight_runtime_evidence",
    "rollback_checkpoint",
    "drain_state",
    "ingress_fence_state",
    "drain_fence_evidence",
    "candidate_permit",
    "activation_result",
    "rollback_result",
    "rollback_paused_evidence",
}
_SECRET_KEY_NAME = r"(?:api|client|provider|gateway|status)[_-]?key"
_SENSITIVE_NAME = (r"(?:" + _SECRET_KEY_NAME +
                   r"|access[_-]?token|refresh[_-]?token|token|password|secret|"
                   r"credential|authorization)")
_SENSITIVE_VALUE = re.compile(
    r"(?i)(?:\bbearer\s+\S+|" + _SENSITIVE_NAME + r"\s*(?:=|:)\s*\S+)"
)
_SENSITIVE_ARGUMENT = re.compile(
    r"(?i)(--?(?:" + _SECRET_KEY_NAME + r"|access[_-]?token|refresh[_-]?token|"
    r"token|password|secret|credential|authorization))(?:\s+|=)"
    r"(?!(?:--?)(?:" + _SECRET_KEY_NAME + r"|access[_-]?token|refresh[_-]?token|"
    r"token|password|secret|credential|authorization)(?:\s|=))"
    r"(\"[^\"]*\"|'[^']*'|[^\s]+)"
)
_SENSITIVE_FLAG = re.compile(
    r"(?i)--?(?:" + _SECRET_KEY_NAME + r"|access[_-]?token|refresh[_-]?token|"
    r"token|password|secret|credential|authorization)"
)
_IDENTITY_FIELDS = {
    "release_id", "commit", "source_commit", "artifact_digest", "verified",
    "release_root", "manifest_path",
}
_RESULT_FIELDS = {"verified", "release_id", "reason_code", "return_code",
                  "unit_state", "evidence_id"}
_UNIT_IDENTITY_FIELDS = {"unit", "scope", "user", "group", "main_pid",
                         "active_state", "sub_state", "fragment_path",
                         "daemon_reload_required"}
_SAFE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,160}$")
_SAFE_PATH = re.compile(r"^[A-Za-z0-9._/:@+-]{1,512}$")
_COMMIT = re.compile(r"^(?:[a-fA-F0-9]{40}|[a-fA-F0-9]{64})$")
_TYPED_RECORD_FIELDS = {
    "journal_version", "transaction_id", "revision", "state", "events",
    "operation",
    "candidate_release_identity", "previous_active_release", "unit_identities",
    "effective_commands", "pre_activation_unit_identities",
    "pre_activation_effective_commands", "configuration_checks",
    "credential_presence_checks",
    "drain_state", "ingress_fence_state", "activation_result", "rollback_result",
    "rollback_checkpoint", "drain_fence_evidence", "candidate_permit",
    "preflight_runtime_evidence", "rollback_paused_evidence",
    "reconciliation",
}


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@contextmanager
def _journal_lock(target: Path) -> Iterator[None]:
    target.parent.mkdir(parents=True, exist_ok=True)
    lock_path = target.with_name(target.name + ".lock")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _write_unlocked(target: Path, transaction: dict) -> None:
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=target.name + ".", dir=target.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(transaction, handle, sort_keys=True, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _write_bytes_unlocked(target: Path, raw: bytes) -> None:
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=target.name + ".", dir=target.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        directory_fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def write_transaction(path: str | os.PathLike[str], transaction: dict) -> None:
    """Atomically persist a legacy checkpoint under the interprocess lock.

    Typed journals can only be advanced through ``transition_transaction``;
    this compatibility writer must not replace or bypass them.
    """
    target = Path(path)
    with _journal_lock(target):
        _validate_record_values(transaction)
        if target.exists():
            current = load_transaction(target)
            if current.get("journal_version") == 1:
                raise ValueError("typed deployment journals require a validated state transition")
            if current.get("state") == DeploymentState.SUPERSEDED.value:
                raise ValueError(
                    "superseded legacy deployment journals are terminal")
        _write_unlocked(target, transaction)


def load_transaction(path: str | os.PathLike[str]) -> dict[str, Any]:
    """Read and validate the top-level shape of a transaction journal."""
    with Path(path).open(encoding="utf-8") as handle:
        value = json.load(handle)
    if not isinstance(value, dict):
        raise ValueError("deployment journal must contain a JSON object")
    if "journal_version" in value:
        _validate_typed_record(value)
    return value


def transaction_history(record: Mapping[str, Any]) -> dict[str, Any]:
    """Return the bounded, credential-free operator view of a transaction."""
    candidate = record.get("candidate_release_identity") or record.get("candidate")
    previous = record.get("previous_active_release") or record.get("previous")
    events = record.get("events")
    outcome = record.get("activation_result") or record.get("rollback_result")
    if not isinstance(outcome, Mapping):
        outcome = {}
    if not isinstance(events, list):
        stage = record.get("stage")
        events = ([{"sequence": 0, "state": str(stage), "at": None}]
                  if stage else [])
    clean_events = []
    for item in events:
        if not isinstance(item, Mapping):
            continue
        state = item.get("state")
        clean_events.append({
            "sequence": (item.get("sequence") if type(item.get("sequence")) is int
                         else None),
            "state": (state if isinstance(state, str) and _SAFE_ID.fullmatch(state)
                      else "unknown"),
            "at": (item.get("at") if isinstance(item.get("at"), str)
                   and len(item.get("at")) <= 40 else None),
        })
    current_state = record.get("state", record.get("stage", "unknown"))
    reconciliation = record.get("reconciliation")
    candidate_id = candidate.get("release_id") if isinstance(candidate, Mapping) else None
    previous_id = previous.get("release_id") if isinstance(previous, Mapping) else None
    return {
        "transaction_id": (record.get("transaction_id")
                           if isinstance(record.get("transaction_id"), str)
                           and _SAFE_ID.fullmatch(record.get("transaction_id")) else None),
        "state": (current_state if isinstance(current_state, str)
                  and _SAFE_ID.fullmatch(current_state) else "unknown"),
        "operation": (record.get("operation", "upgrade")
                      if record.get("operation", "upgrade") in {"upgrade", "rollback"}
                      else "unknown"),
        "candidate_release_id": (candidate_id if isinstance(candidate_id, str)
                                 and _SAFE_ID.fullmatch(candidate_id) else None),
        "previous_release_id": (previous_id if isinstance(previous_id, str)
                                and _SAFE_ID.fullmatch(previous_id) else None),
        "revision": (record.get("revision") if type(record.get("revision")) is int
                     else None),
        "reconciliation": ({
            "disposition": "SUPERSEDED",
            "original_sha256": reconciliation.get("original_sha256"),
            "original_revision": reconciliation.get("original_revision"),
            "operator_id": reconciliation.get("operator_id"),
            "approval_ref": reconciliation.get("approval_ref"),
            "reason": reconciliation.get("reason"),
        } if isinstance(reconciliation, Mapping)
            and reconciliation.get("disposition") == "SUPERSEDED" else None),
        "outcome": {
            key: outcome.get(key)
            for key in ("verified", "release_id", "reason_code", "return_code", "unit_state")
            if key in outcome and (
                (key in {"verified", "return_code"} and
                 (type(outcome[key]) is bool if key == "verified" else
                  type(outcome[key]) is int)) or
                (key in {"release_id"} and isinstance(outcome[key], str)
                 and _SAFE_ID.fullmatch(outcome[key])) or
                (key == "reason_code" and isinstance(outcome[key], str)
                 and re.fullmatch(r"[a-z][a-z0-9_]{0,63}", outcome[key])) or
                (key == "unit_state" and outcome[key] in {
                    "active", "inactive", "failed", "activating", "deactivating", "unknown"})
            )
        },
        "events": clean_events,
    }


def list_transaction_history(path: str | os.PathLike[str]) -> list[dict[str, Any]]:
    """Return safe views for archived transactions followed by the current one."""
    target = Path(path)
    archive_dir = target.parent / (target.name + ".history")
    records = []
    if archive_dir.exists():
        for archived in sorted(archive_dir.glob("*.json")):
            records.append(transaction_history(load_transaction(archived)))
    if target.exists():
        records.append(transaction_history(load_transaction(target)))
    return sorted(
        records,
        key=lambda view: (
            view["events"][-1]["at"] if view["events"] and
            isinstance(view["events"][-1].get("at"), str) else "",
            view["transaction_id"] or "",
        ),
    )


def _event(state: DeploymentState, sequence: int) -> dict[str, Any]:
    return {"sequence": sequence, "state": state.value, "at": _utc_now()}


def _redact_command_text(value: Any) -> Any:
    if isinstance(value, str):
        value = re.sub(r"(?i)\bbearer\s+\S+", "Bearer <redacted>", value)
        value = re.sub(
            r"(?i)((?:api[_-]?key|access[_-]?token|refresh[_-]?token|token|password|"
            r"secret|credential|authorization)\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|\S+)",
            r"\1<redacted>", value,
        )
        return _SENSITIVE_ARGUMENT.sub(r"\1 <redacted>", value)
    if isinstance(value, Mapping):
        return {key: _redact_command_text(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        result = []
        index = 0
        values = list(value)
        while index < len(values):
            item = values[index]
            if (isinstance(item, str) and _SENSITIVE_FLAG.fullmatch(item)
                    and index + 1 < len(values)
                    and not (isinstance(values[index + 1], str)
                             and _SENSITIVE_FLAG.fullmatch(values[index + 1]))):
                result.extend([item, "<redacted>"])
                index += 2
                continue
            result.append(_redact_command_text(item))
            index += 1
        return result
    return value


def _validate_release_identity(value: Any, *, required: bool) -> None:
    if value is None and not required:
        return
    if not isinstance(value, Mapping) or not isinstance(value.get("release_id"), str) \
            or not value.get("release_id"):
        raise ValueError("release identity must include a non-empty release_id")
    if set(value) - _IDENTITY_FIELDS:
        raise ValueError("release identity contains unsupported fields")
    if not _SAFE_ID.fullmatch(value["release_id"]):
        raise ValueError("release identity contains an invalid release_id")
    for field in ("commit", "source_commit"):
        if field in value and (not isinstance(value[field], str)
                               or not _COMMIT.fullmatch(value[field])):
            raise ValueError(f"release identity {field} must be a full commit hash")
    if "artifact_digest" in value and (not isinstance(value["artifact_digest"], str)
                                       or not _COMMIT.fullmatch(value["artifact_digest"])):
        raise ValueError("release identity artifact_digest must be a full digest")
    if "verified" in value and type(value["verified"]) is not bool:
        raise ValueError("release identity verified field must be boolean")
    for field in ("release_root", "manifest_path"):
        if field in value and (not isinstance(value[field], str)
                               or not _SAFE_PATH.fullmatch(value[field])):
            raise ValueError(f"release identity {field} must be a safe path")


def _validate_staged_candidate_identity(value: Any) -> None:
    """Require the full deployed identity before the journal can cut over."""
    _validate_release_identity(value, required=True)
    required = ("release_id", "commit", "artifact_digest", "release_root")
    if (not isinstance(value, Mapping) or value.get("verified") is not True
            or any(not isinstance(value.get(field), str) or not value.get(field)
                   for field in required)):
        raise ValueError(
            "staged candidate must pin release_id, commit, artifact_digest, and release_root")


def _validate_checks(value: Any) -> None:
    allowed_text = {"PASS", "FAIL", "UNKNOWN", "CONFIGURED", "NOT_CONFIGURED",
                    "AVAILABLE", "UNAVAILABLE", "VERIFIED", "UNVERIFIED"}
    if not isinstance(value, Mapping) or any(
            type(item) is not bool and
            (not isinstance(item, str) or item not in allowed_text)
            for item in value.values()):
        raise ValueError("configuration checks must use booleans or bounded status values")


def _validate_result(value: Any) -> None:
    if value is None:
        return
    if not isinstance(value, Mapping) or set(value) - _RESULT_FIELDS:
        raise ValueError("deployment result contains unsupported fields")
    if "verified" in value and type(value["verified"]) is not bool:
        raise ValueError("deployment result verification must be boolean")
    for field in ("release_id", "evidence_id"):
        if field in value and (not isinstance(value[field], str)
                               or not _SAFE_ID.fullmatch(value[field])):
            raise ValueError("deployment result identifiers must use safe tokens")
    if "reason_code" in value and (not isinstance(value["reason_code"], str)
                                    or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}",
                                                        value["reason_code"])):
        raise ValueError("deployment result reason_code must be a bounded code")
    if "unit_state" in value and value["unit_state"] not in {
            "active", "inactive", "failed", "activating", "deactivating", "unknown"}:
        raise ValueError("deployment result unit_state is unsupported")
    if "return_code" in value and type(value["return_code"]) is not int:
        raise ValueError("deployment result return code must be an integer")


def _validate_candidate_permit(value: Any) -> None:
    if value is None:
        return
    if (not isinstance(value, Mapping)
            or set(value) != {"verified", "evidence_id"}
            or value.get("verified") is not True
            or not isinstance(value.get("evidence_id"), str)
            or not _SAFE_ID.fullmatch(value["evidence_id"])):
        raise ValueError("candidate activation permit is not verified")


def _validate_rollback_checkpoint(value: Any) -> None:
    if value is None:
        return
    required = {"verified", "release_identity", "evidence_id", "recovery_reference"}
    if not isinstance(value, Mapping) or set(value) != required:
        raise ValueError("rollback checkpoint has an unsupported shape")
    if value.get("verified") is not True:
        raise ValueError("rollback checkpoint must be verified")
    _validate_release_identity(value.get("release_identity"), required=True)
    if (not isinstance(value.get("evidence_id"), str)
            or not _SAFE_ID.fullmatch(value["evidence_id"])):
        raise ValueError("rollback checkpoint evidence ID is invalid")
    reference = value.get("recovery_reference")
    if not isinstance(reference, str) or not _SAFE_PATH.fullmatch(reference):
        raise ValueError("rollback checkpoint reference must be a safe path")


def _validate_reconciliation(value: Any, record: Mapping[str, Any]) -> None:
    required = {
        "schema", "disposition", "original_sha256", "original_revision",
        "operator_id", "approval_ref", "reason", "evidence_sha256",
        "current_unit", "current_release", "candidate_overrides",
        "configuration", "rollback",
    }
    if not isinstance(value, Mapping) or set(value) != required:
        raise ValueError("supersession reconciliation has an unsupported shape")
    if value.get("schema") != 1 or value.get("disposition") != "SUPERSEDED":
        raise ValueError("supersession reconciliation schema is unsupported")
    if (not isinstance(value.get("original_sha256"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", value["original_sha256"])):
        raise ValueError("supersession original journal hash is invalid")
    if (type(value.get("original_revision")) is not int
            or value["original_revision"] != record.get("revision", 0) - 1):
        raise ValueError("supersession original revision is invalid")
    for field in ("operator_id", "approval_ref"):
        if not isinstance(value.get(field), str) or not _SAFE_ID.fullmatch(value[field]):
            raise ValueError(f"supersession {field} is invalid")
    reason = value.get("reason")
    if (not isinstance(reason, str) or not 12 <= len(reason) <= 512
            or _SENSITIVE_VALUE.search(reason)):
        raise ValueError("supersession reason must be bounded and content-free")
    if (not isinstance(value.get("evidence_sha256"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", value["evidence_sha256"])):
        raise ValueError("supersession evidence hash is invalid")

    unit = value.get("current_unit")
    if (not isinstance(unit, Mapping)
            or set(unit) != {"unit", "main_pid", "executable", "active_state"}
            or not isinstance(unit.get("unit"), str)
            or not _SAFE_ID.fullmatch(unit["unit"])
            or type(unit.get("main_pid")) is not int or unit["main_pid"] <= 0
            or not isinstance(unit.get("executable"), str)
            or not _SAFE_PATH.fullmatch(unit["executable"])
            or unit.get("active_state") != "active"):
        raise ValueError("supersession current unit identity is invalid")
    release = value.get("current_release")
    if (not isinstance(release, Mapping)
            or set(release) != {"release_id", "commit", "artifact_digest", "verified", "pid"}
            or not isinstance(release.get("release_id"), str)
            or not _SAFE_ID.fullmatch(release["release_id"])
            or not isinstance(release.get("commit"), str)
            or not _COMMIT.fullmatch(release["commit"])
            or not isinstance(release.get("artifact_digest"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", release["artifact_digest"])
            or release.get("verified") is not True
            or release.get("pid") != unit.get("main_pid")):
        raise ValueError("supersession current release identity is invalid")
    candidate = record.get("candidate_release_identity") or {}
    previous = record.get("previous_active_release") or {}
    if release.get("release_id") == candidate.get("release_id"):
        raise ValueError("candidate release is still serving; supersession is unsafe")
    previous_unit = record.get("unit_identities", {}).get(unit.get("unit"), {})
    if (previous_unit.get("main_pid") == unit.get("main_pid")
            and previous.get("release_id") == release.get("release_id")):
        raise ValueError("recorded previous release remains live; use existing recovery")

    overrides = value.get("candidate_overrides")
    if (not isinstance(overrides, Mapping)
            or set(overrides) != {"checked", "inspected_paths", "active_paths"}
            or overrides.get("checked") is not True
            or not isinstance(overrides.get("inspected_paths"), list)
            or not overrides["inspected_paths"]
            or any(not isinstance(item, str) or not _SAFE_PATH.fullmatch(item)
                   for item in overrides["inspected_paths"])
            or overrides.get("active_paths") != []):
        raise ValueError("candidate override state is not positively clear")

    configuration = value.get("configuration")
    if (not isinstance(configuration, Mapping)
            or set(configuration) != {"verified", "digest", "live_routes", "configured_routes"}
            or configuration.get("verified") is not True
            or not isinstance(configuration.get("digest"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", configuration["digest"])):
        raise ValueError("supersession configuration evidence is invalid")
    live_routes, configured_routes = (configuration.get("live_routes"),
                                      configuration.get("configured_routes"))
    if (not isinstance(live_routes, list) or not live_routes
            or not all(isinstance(item, str) and _SAFE_ID.fullmatch(item)
                       for item in live_routes)
            or len(live_routes) != len(set(live_routes))
            or not isinstance(configured_routes, list)
            or not all(isinstance(item, str) and _SAFE_ID.fullmatch(item)
                       for item in configured_routes)
            or set(live_routes) != set(configured_routes)
            or len(live_routes) != len(configured_routes)):
        raise ValueError("live route inventory does not match verified configuration")

    rollback = value.get("rollback")
    checkpoint = record.get("rollback_checkpoint")
    rollback_identity = checkpoint.get("release_identity") if isinstance(checkpoint, Mapping) else None
    if (not isinstance(rollback, Mapping)
            or set(rollback) != {"verified", "recoverable", "release_id", "commit", "artifact_digest", "recovery_reference"}
            or rollback.get("verified") is not True
            or rollback.get("recoverable") is not True
            or not isinstance(rollback.get("release_id"), str)
            or not _SAFE_ID.fullmatch(rollback["release_id"])
            or not isinstance(rollback.get("commit"), str)
            or not _COMMIT.fullmatch(rollback["commit"])
            or not isinstance(rollback.get("artifact_digest"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", rollback["artifact_digest"])
            or not isinstance(rollback.get("recovery_reference"), str)
            or not _SAFE_PATH.fullmatch(rollback["recovery_reference"])
            or not isinstance(rollback_identity, Mapping)
            or any(rollback.get(field) != rollback_identity.get(identity_field)
                   for field, identity_field in (("release_id", "release_id"),
                                                 ("commit", "commit"),
                                                 ("artifact_digest", "artifact_digest")))
            or rollback.get("recovery_reference") != checkpoint.get("recovery_reference")
            or rollback.get("release_id") == release.get("release_id")):
        raise ValueError("independent rollback material is not verified and recoverable")


def _validate_drain_fence_evidence(value: Any) -> None:
    required = {
        "evidence_version", "fence_owner", "control_peer_pid",
        "runtime_generation", "serving_authority", "active", "queued",
        "route_count", "authority_instance_id", "authority_epoch",
        "policy_revision", "policy_fingerprint",
    }
    if not isinstance(value, Mapping) or set(value) != required:
        raise ValueError("drain fence evidence has an unsupported shape")
    if type(value.get("evidence_version")) is not int or value.get(
            "evidence_version") != 1:
        raise ValueError("drain fence evidence version is unsupported")
    if value.get("fence_owner") != "gateway_admission":
        raise ValueError("drain fence evidence owner is invalid")
    for field in ("control_peer_pid", "runtime_generation", "active", "queued",
                  "route_count"):
        number = value.get(field)
        minimum = 1 if field in {"control_peer_pid", "route_count"} else 0
        if type(number) is not int or number < minimum:
            raise ValueError(f"drain fence evidence {field} is invalid")
    authority = value.get("serving_authority")
    if not isinstance(authority, str) or authority not in {"python", "shadow", "go"}:
        raise ValueError("drain fence evidence authority is invalid")
    _validate_authority_identity(value, authority, "drain fence evidence")


def _validate_authority_identity(value: Mapping[str, Any], authority: str,
                                 label: str) -> None:
    instance = value.get("authority_instance_id")
    epoch = value.get("authority_epoch")
    revision = value.get("policy_revision")
    fingerprint = value.get("policy_fingerprint")
    if authority == "go":
        if (not isinstance(instance, str) or not _SAFE_ID.fullmatch(instance)
                or type(epoch) is not int or epoch <= 0
                or type(revision) is not int or revision < 0
                or not isinstance(fingerprint, str)
                or not _SAFE_ID.fullmatch(fingerprint)):
            raise ValueError(f"{label} Go authority identity is invalid")
    elif any(item is not None for item in (instance, epoch, revision, fingerprint)):
        raise ValueError(f"{label} has unexpected Go authority identity")


def _validate_preflight_runtime_evidence(value: Any) -> None:
    required = {
        "evidence_version", "runtime_generation", "serving_authority",
        "authority_instance_id", "authority_epoch", "policy_revision",
        "policy_fingerprint",
    }
    if not isinstance(value, Mapping) or set(value) != required:
        raise ValueError("preflight runtime evidence has an unsupported shape")
    if type(value.get("evidence_version")) is not int or value.get(
            "evidence_version") != 1:
        raise ValueError("preflight runtime evidence version is unsupported")
    generation = value.get("runtime_generation")
    if type(generation) is not int or generation < 0:
        raise ValueError("preflight runtime generation is invalid")
    authority = value.get("serving_authority")
    if not isinstance(authority, str) or authority not in {"python", "shadow", "go"}:
        raise ValueError("preflight runtime authority is invalid")
    _validate_authority_identity(value, authority, "preflight runtime evidence")


def _validate_unit_identities(value: Any) -> None:
    if not isinstance(value, Mapping):
        raise ValueError("unit identities must be an object")
    for unit_name, identity in value.items():
        if not isinstance(unit_name, str) or not _SAFE_ID.fullmatch(unit_name):
            raise ValueError("unit identity name is invalid")
        if not isinstance(identity, Mapping) or set(identity) - _UNIT_IDENTITY_FIELDS:
            raise ValueError("unit identity contains unsupported fields")
        for field, item in identity.items():
            if field == "main_pid":
                if type(item) is not int or item < 0:
                    raise ValueError("unit MainPID must be a non-negative integer")
            elif field == "scope":
                if not isinstance(item, str) or item not in {"user", "system"}:
                    raise ValueError("unit identity scope must be user or system")
            elif field == "daemon_reload_required":
                if type(item) is not bool:
                    raise ValueError("unit daemon reload state must be boolean")
            elif not isinstance(item, str) or not _SAFE_PATH.fullmatch(item):
                raise ValueError("unit identity values must be bounded identifiers or paths")


def _validate_commands(value: Any) -> None:
    if not isinstance(value, Mapping):
        raise ValueError("effective commands must be an object")
    for unit_name, command in value.items():
        if not isinstance(unit_name, str) or not _SAFE_ID.fullmatch(unit_name):
            raise ValueError("effective command unit name is invalid")
        if isinstance(command, str):
            continue
        if isinstance(command, list) and all(isinstance(arg, str) for arg in command):
            continue
        raise ValueError("effective commands must be command strings or argv lists")


def _validate_typed_record(record: Mapping[str, Any]) -> None:
    """Fail closed on malformed or partially edited typed journals."""
    if record.get("journal_version") != 1:
        raise ValueError("deployment journal version is unsupported")
    if record.get("operation", "upgrade") not in {"upgrade", "rollback"}:
        raise ValueError("deployment journal operation is invalid")
    unknown_fields = set(record) - _TYPED_RECORD_FIELDS
    if unknown_fields:
        raise ValueError("deployment journal contains unsupported fields")
    transaction_id = record.get("transaction_id")
    try:
        uuid.UUID(hex=transaction_id)
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("deployment journal transaction ID is invalid") from exc
    revision = record.get("revision")
    if type(revision) is not int or revision < 0:
        raise ValueError("deployment journal revision is invalid")
    try:
        state = DeploymentState(record.get("state"))
    except (ValueError, TypeError) as exc:
        raise ValueError("deployment journal state is invalid") from exc
    events = record.get("events")
    if not isinstance(events, list) or len(events) != revision + 1:
        raise ValueError("deployment journal transition history is incomplete")
    event_states = []
    for index, event in enumerate(events):
        if (not isinstance(event, Mapping)
                or set(event) != {"sequence", "state", "at"}
                or type(event.get("sequence")) is not int
                or event.get("sequence") != index
                or not isinstance(event.get("at"), str)):
            raise ValueError("deployment journal transition event is malformed")
        try:
            event_state = DeploymentState(event.get("state"))
            datetime.fromisoformat(event["at"])
        except (ValueError, TypeError) as exc:
            raise ValueError("deployment journal transition event is malformed") from exc
        if index == 0 and event_state != DeploymentState.PREFLIGHT:
            raise ValueError("deployment journal history must start at PREFLIGHT")
        if index and event_state not in _TRANSITIONS[event_states[-1]]:
            raise ValueError("deployment journal history contains an invalid transition")
        event_states.append(event_state)
    if event_states[-1] != state:
        raise ValueError("deployment journal state does not match its transition history")
    reconciliation = record.get("reconciliation")
    if state == DeploymentState.SUPERSEDED:
        if (len(event_states) < 2
                or event_states[-2] != DeploymentState.RECOVERY_REQUIRED):
            raise ValueError("superseded disposition must follow RECOVERY_REQUIRED")
        _validate_reconciliation(reconciliation, record)
    elif reconciliation is not None:
        raise ValueError("supersession evidence is only valid in SUPERSEDED state")
    _validate_release_identity(record.get("candidate_release_identity"), required=True)
    if any(event_state in {
            DeploymentState.STAGED, DeploymentState.DRAINING,
        DeploymentState.CHECKPOINTED,
            DeploymentState.DRAINED, DeploymentState.ACTIVATING,
            DeploymentState.VERIFYING, DeploymentState.ACTIVATION_AUTHORIZED,
    } for event_state in event_states):
        _validate_staged_candidate_identity(
            record.get("candidate_release_identity"))
    _validate_release_identity(record.get("previous_active_release"), required=False)
    _validate_unit_identities(record.get("unit_identities"))
    _validate_commands(record.get("effective_commands"))
    pre_units = record.get("pre_activation_unit_identities")
    pre_commands = record.get("pre_activation_effective_commands")
    if (pre_units is None) != (pre_commands is None):
        raise ValueError("pre-activation unit snapshots must be recorded together")
    if pre_units is not None:
        _validate_unit_identities(pre_units)
        _validate_commands(pre_commands)
    _validate_checks(record.get("configuration_checks"))
    _validate_result(record.get("activation_result"))
    _validate_result(record.get("rollback_result"))
    _validate_result(record.get("rollback_paused_evidence"))
    permit = record.get("candidate_permit")
    _validate_candidate_permit(permit)
    _validate_rollback_checkpoint(record.get("rollback_checkpoint"))
    evidence = record.get("drain_fence_evidence")
    if evidence is not None:
        _validate_drain_fence_evidence(evidence)
    runtime_evidence = record.get("preflight_runtime_evidence")
    if runtime_evidence is not None:
        _validate_preflight_runtime_evidence(runtime_evidence)
    checks = record.get("credential_presence_checks")
    if not isinstance(checks, Mapping) or any(type(value) is not bool
                                               for value in checks.values()):
        raise ValueError("credential checks must record presence as booleans only")
    for field in ("drain_state", "ingress_fence_state"):
        if record.get(field) not in {"not_started", "requested", "confirmed",
                                     "restored", "unknown"}:
            raise ValueError(f"deployment journal {field} is invalid")
    _validate_record_values(record)
    cutover_started = any(event["state"] in {
        DeploymentState.CHECKPOINTED.value, DeploymentState.DRAINING.value,
        DeploymentState.DRAINED.value,
        DeploymentState.ACTIVATING.value, DeploymentState.VERIFYING.value,
        DeploymentState.ACTIVATION_AUTHORIZED.value,
    } for event in events)
    if cutover_started:
        checkpoint = record.get("rollback_checkpoint")
        previous = record.get("previous_active_release")
        checkpoint_identity = (checkpoint.get("release_identity")
                              if isinstance(checkpoint, Mapping) else None)
        if (not isinstance(checkpoint, Mapping)
                or checkpoint.get("verified") is not True
                or not isinstance(previous, Mapping)
                or previous.get("verified") is not True
                or not isinstance(checkpoint_identity, Mapping)
                or any(checkpoint_identity.get(field) != previous.get(field)
                       for field in ("release_id", "commit", "artifact_digest"))
                or (record.get("configuration_checks") or {}).get(
                    "rollback_checkpoint") != "VERIFIED"):
            raise ValueError(
                "deployment cutover requires a verified rollback checkpoint for the previous release")
    if state in {DeploymentState.STAGED, DeploymentState.CHECKPOINTED,
                 DeploymentState.DRAINING,
                 DeploymentState.DRAINED, DeploymentState.ACTIVATING,
                 DeploymentState.VERIFYING,
                 DeploymentState.ACTIVATION_AUTHORIZED} and \
            record["candidate_release_identity"].get("verified") is not True:
        raise ValueError("deployment journal advanced without a verified candidate")
    if state == DeploymentState.ACTIVATION_AUTHORIZED and not (
            isinstance(permit, Mapping) and permit.get("verified") is True):
        raise ValueError("activation authorization state requires a verified candidate permit")
    activation = record.get("activation_result")
    rollback = record.get("rollback_result")
    if state == DeploymentState.ACTIVE:
        activation_ok = isinstance(activation, Mapping) and activation.get("verified") is True
        rollback_ok = isinstance(rollback, Mapping) and rollback.get("verified") is True
        if activation_ok == rollback_ok:
            raise ValueError("ACTIVE journal needs exactly one verified outcome")
        if activation_ok and activation.get("release_id") != record[
                "candidate_release_identity"].get("release_id"):
            raise ValueError("active candidate result does not match its release identity")
        if activation_ok and record["candidate_release_identity"].get("verified") is not True:
            raise ValueError("active candidate outcome requires a verified candidate")
        if rollback_ok and (not isinstance(record.get("previous_active_release"), Mapping)
                            or rollback.get("release_id") != record[
                                "previous_active_release"].get("release_id")):
            raise ValueError("active rollback result does not match the previous release")
        if rollback_ok and record["previous_active_release"].get("verified") is not True:
            raise ValueError("active rollback outcome requires a verified previous release")
        predecessor = event_states[-2] if len(event_states) > 1 else None
        if predecessor in {DeploymentState.VERIFYING,
                           DeploymentState.ACTIVATION_AUTHORIZED} and not activation_ok:
            raise ValueError("candidate verification can complete only with the candidate activation result")
        if (predecessor == DeploymentState.ACTIVATION_AUTHORIZED
                and not isinstance(permit, Mapping)):
            raise ValueError("authorized activation requires its persisted candidate permit")
        if predecessor == DeploymentState.ROLLING_BACK and not rollback_ok:
            raise ValueError("ROLLING_BACK can complete only with the previous release result")
        rollback_has_pause_barrier = (
            "rollback_paused_evidence" in record
            or DeploymentState.CHECKPOINTED in event_states
            or event_states.count(DeploymentState.ROLLING_BACK) > 1)
        if (predecessor == DeploymentState.ROLLING_BACK
                and rollback_has_pause_barrier and not (
                isinstance(record.get("rollback_paused_evidence"), Mapping)
                and record["rollback_paused_evidence"].get("verified") is True
                and record["rollback_paused_evidence"].get("release_id") ==
                record["previous_active_release"].get("release_id"))):
            raise ValueError("rollback resume requires persisted paused-release evidence")


def _verify_superseded_archive(target: Path, record: Mapping[str, Any]) -> None:
    disposition = record.get("reconciliation") or {}
    digest = disposition.get("original_sha256")
    transaction_id = record.get("transaction_id")
    if not isinstance(digest, str) or not isinstance(transaction_id, str):
        raise ValueError("superseded journal has no original archive identity")
    archive = target.parent / (target.name + ".history") / (
        transaction_id + ".pre-superseded." + digest + ".json")
    try:
        mode = archive.lstat().st_mode
        raw = archive.read_bytes()
    except OSError as exc:
        raise ValueError("superseded journal original archive is missing") from exc
    if not stat.S_ISREG(mode) or hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("superseded journal original archive failed verification")


def _validate_legacy_disposition_schema(disposition: Any,
                                        original_sha256: str) -> None:
    required = {
        "schema", "disposition", "source_format", "original_sha256",
        "original_stage", "operator_id", "approval_ref", "reason",
        "evidence_sha256", "evidence",
    }
    if (not isinstance(disposition, Mapping) or set(disposition) != required
            or type(disposition.get("schema")) is not int
            or disposition.get("schema") != 1
            or disposition.get("disposition") != "SUPERSEDED"
            or disposition.get("source_format") != "legacy-stage-v1"
            or disposition.get("original_sha256") != original_sha256
            or disposition.get("original_stage") != "candidate_override_written"):
        raise ValueError("legacy supersession provenance is invalid")
    for field in ("operator_id", "approval_ref"):
        if (not isinstance(disposition.get(field), str)
                or not _SAFE_ID.fullmatch(disposition[field])):
            raise ValueError(f"legacy supersession {field} is invalid")
    reason = disposition.get("reason")
    if (not isinstance(reason, str) or not 12 <= len(reason) <= 512
            or _SENSITIVE_VALUE.search(reason)):
        raise ValueError("legacy supersession reason is invalid")
    evidence = disposition.get("evidence")
    if not isinstance(evidence, Mapping) or set(evidence) != {
            "current_unit", "current_release", "candidate_overrides",
            "configuration", "rollback"}:
        raise ValueError("legacy supersession evidence has an unsupported shape")
    try:
        canonical = json.dumps(evidence, sort_keys=True, separators=(",", ":"),
                              ensure_ascii=True).encode("ascii")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise ValueError("legacy supersession evidence is invalid") from exc
    evidence_digest = disposition.get("evidence_sha256")
    if (not isinstance(evidence_digest, str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", evidence_digest)
            or hashlib.sha256(canonical).hexdigest() != evidence_digest):
        raise ValueError("legacy supersession evidence hash is invalid")


def _verify_legacy_superseded_archive(target: Path,
                                      record: Mapping[str, Any]) -> None:
    disposition = record.get("reconciliation")
    if (record.get("state") != DeploymentState.SUPERSEDED.value
            or not isinstance(disposition, Mapping)):
        raise ValueError("legacy journal has no verified terminal disposition")
    digest = disposition.get("original_sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[a-fA-F0-9]{64}", digest):
        raise ValueError("legacy supersession hash is invalid")
    _validate_legacy_disposition_schema(disposition, digest)
    archive = target.parent / (target.name + ".history") / (
        "legacy-original." + digest + ".json")
    try:
        mode = archive.lstat().st_mode
        raw = archive.read_bytes()
    except OSError as exc:
        raise ValueError("legacy journal original archive is missing") from exc
    if not stat.S_ISREG(mode) or hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("legacy journal original archive failed verification")
    try:
        original = json.loads(raw)
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError("legacy journal archive is not valid JSON") from exc
    original_candidate = original.get("candidate") if isinstance(original, dict) else None
    if (not isinstance(original, dict)
            or "journal_version" in original
            or original.get("stage") != "candidate_override_written"
            or original.get("candidate_override_written") is not True
            or original.get("candidate_started") is not False
            or original.get("activation_authorized") is not False
            or (not isinstance(original_candidate, Mapping))
            or original_candidate.get("pid") is not None
            or original.get("recovery_action") is not None):
        raise ValueError("archived legacy journal is not an unstarted override checkpoint")
    expected = dict(original)
    expected["state"] = DeploymentState.SUPERSEDED.value
    expected["reconciliation"] = dict(disposition)
    if dict(record) != expected:
        raise ValueError("legacy superseded journal differs from its archived source")


def reconcile_legacy_stage_transaction(
    path: str | os.PathLike[str], *,
    expected_sha256: str,
    expected_stage: str,
    reconciliation: Mapping[str, Any],
) -> dict[str, Any]:
    """Archive and terminally mark a pre-activation legacy checkpoint.

    Compatibility semantics and host evidence are validated by
    ``ops.deployment_recovery``. This journal-owned persistence boundary
    supplies the shared execution/journal locks, exact-byte archive, CAS,
    and retry-safe atomic write.
    """
    target = Path(path)
    if (not isinstance(expected_sha256, str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", expected_sha256)):
        raise ValueError("legacy journal hash is invalid")
    expected_sha256 = expected_sha256.lower()
    if expected_stage != "candidate_override_written":
        raise ValueError("only the pre-activation override stage is reconcilable")
    if not isinstance(reconciliation, Mapping):
        raise ValueError("legacy reconciliation must be an object")
    _validate_legacy_disposition_schema(reconciliation, expected_sha256)

    with deployment_execution_lock(target), _journal_lock(target):
        if not stat.S_ISREG(target.lstat().st_mode):
            raise ValueError("deployment transaction path must be a regular file")
        raw = target.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        current = load_transaction(target)
        if current.get("state") == DeploymentState.SUPERSEDED.value:
            disposition = current.get("reconciliation")
            if (isinstance(disposition, Mapping)
                    and disposition.get("original_sha256") == expected_sha256):
                _verify_legacy_superseded_archive(target, current)
                if dict(disposition) == dict(reconciliation):
                    return current
            raise ValueError("legacy journal was already reconciled differently")
        if digest != expected_sha256:
            raise ValueError("legacy journal hash changed; inspect fresh state")
        if "journal_version" in current:
            raise ValueError("typed journals require typed reconciliation")
        if current.get("stage") != expected_stage:
            raise ValueError("legacy journal stage changed; inspect fresh state")
        current_candidate = current.get("candidate")
        if not isinstance(current_candidate, Mapping):
            raise ValueError("legacy journal candidate identity is malformed")
        if (current.get("candidate_override_written") is not True
                or current.get("candidate_started") is not False
                or current.get("activation_authorized") is not False
                or current_candidate.get("pid") is not None):
            raise ValueError("legacy journal may have started candidate activation")
        if current.get("reconciliation") is not None:
            raise ValueError("legacy journal already has a disposition")

        proposed = dict(current)
        proposed["state"] = DeploymentState.SUPERSEDED.value
        proposed["reconciliation"] = dict(reconciliation)
        _validate_record_values(proposed)

        history_dir = target.parent / (target.name + ".history")
        history_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not stat.S_ISDIR(history_dir.lstat().st_mode):
            raise ValueError("deployment history path must be a real directory")
        archive = history_dir / ("legacy-original." + digest + ".json")
        if os.path.lexists(archive):
            if (not stat.S_ISREG(archive.lstat().st_mode)
                    or archive.read_bytes() != raw):
                raise ValueError("legacy journal archive conflicts with original bytes")
        else:
            _write_bytes_unlocked(archive, raw)
        _write_unlocked(target, proposed)
        _verify_legacy_superseded_archive(target, proposed)
        return proposed


def create_transaction(
    path: str | os.PathLike[str],
    *,
    candidate_release_identity: Mapping[str, Any],
    previous_active_release: Mapping[str, Any] | None,
    unit_identities: Mapping[str, Any],
    effective_commands: Mapping[str, Any],
    configuration_checks: Mapping[str, Any],
    credential_presence_checks: Mapping[str, bool],
    preflight_runtime_evidence: Mapping[str, Any] | None = None,
    operation: str = "upgrade",
) -> dict[str, Any]:
    """Create a stable transaction ID and durably record PREFLIGHT."""
    record: dict[str, Any] = {
        "journal_version": 1,
        "transaction_id": uuid.uuid4().hex,
        "revision": 0,
        "state": DeploymentState.PREFLIGHT.value,
        "operation": operation,
        "candidate_release_identity": _redact_command_text(
            dict(candidate_release_identity)),
        "previous_active_release": (_redact_command_text(dict(previous_active_release))
                                     if previous_active_release is not None else None),
        "unit_identities": _redact_command_text(dict(unit_identities)),
        "effective_commands": _redact_command_text(dict(effective_commands)),
        "pre_activation_unit_identities": _redact_command_text(dict(unit_identities)),
        "pre_activation_effective_commands": _redact_command_text(dict(effective_commands)),
        "configuration_checks": dict(configuration_checks),
        "credential_presence_checks": dict(credential_presence_checks),
        "preflight_runtime_evidence": (
            dict(preflight_runtime_evidence)
            if preflight_runtime_evidence is not None else None),
        "candidate_permit": None,
        "drain_state": "not_started",
        "ingress_fence_state": "not_started",
        "drain_fence_evidence": None,
        "activation_result": None,
        "rollback_result": None,
        "rollback_paused_evidence": None,
        "rollback_checkpoint": None,
        "reconciliation": None,
        "events": [_event(DeploymentState.PREFLIGHT, 0)],
    }
    _validate_typed_record(record)
    target = Path(path)
    with _journal_lock(target):
        if target.exists():
            previous = load_transaction(target)
            archive_dir = target.parent / (target.name + ".history")
            if previous.get("journal_version") == 1:
                if previous.get("state") not in {
                        DeploymentState.ACTIVE.value,
                        DeploymentState.SUPERSEDED.value}:
                    raise FileExistsError(
                        "an unfinished deployment transaction exists; reconcile it before creating another")
                if previous.get("state") == DeploymentState.SUPERSEDED.value:
                    _verify_superseded_archive(target, previous)
                archive_path = archive_dir / (previous["transaction_id"] + ".json")
                archive_dir.mkdir(parents=True, exist_ok=True)
                if archive_path.exists():
                    if load_transaction(archive_path) != previous:
                        raise FileExistsError(
                            "deployment transaction archive identity conflicts")
                else:
                    _write_unlocked(archive_path, previous)
            else:
                _verify_legacy_superseded_archive(target, previous)
                archive_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                if not stat.S_ISDIR(archive_dir.lstat().st_mode):
                    raise ValueError("deployment history path must be a real directory")
                disposition = previous["reconciliation"]
                archive_path = archive_dir / (
                    "legacy-superseded." + disposition["original_sha256"] + ".json")
                raw_previous = target.read_bytes()
                if os.path.lexists(archive_path):
                    if (not stat.S_ISREG(archive_path.lstat().st_mode)
                            or archive_path.read_bytes() != raw_previous):
                        raise FileExistsError(
                            "legacy superseded transaction archive identity conflicts")
                else:
                    _write_bytes_unlocked(archive_path, raw_previous)
        _write_unlocked(target, record)
    return record


def _validate_record_values(value: Any, path: str = "journal") -> None:
    if isinstance(value, Mapping):
        for key, nested in value.items():
            if not isinstance(key, str):
                raise ValueError(f"{path} contains a non-string field name")
            lowered = key.lower()
            if (any(marker in lowered for marker in
                    ("secret", "password", "authorization", "credential", "token", "api_key"))
                    and not lowered.endswith(("_configured", "_present", "_fingerprint"))
                    and key != "credential_presence_checks"):
                raise ValueError("deployment journal field name is secret-bearing")
            _validate_record_values(nested, f"{path}.{key}")
        return
    if isinstance(value, (list, tuple)):
        for index, nested in enumerate(value):
            _validate_record_values(nested, f"{path}[{index}]")
        return
    if isinstance(value, str) and _SENSITIVE_VALUE.search(value):
        raise ValueError("deployment journal contains secret-like text")
    if value is not None and not isinstance(value, (str, int, float, bool)):
        raise ValueError("deployment journal contains an unsupported value")


def _validate_snapshot_updates(record: Mapping[str, Any], updates: Mapping[str, Any]) -> None:
    unknown = set(updates) - _SNAPSHOT_FIELDS
    if unknown:
        raise ValueError("unsupported deployment journal fields: " +
                         ", ".join(sorted(unknown)))
    checks = record.get("credential_presence_checks", {})
    if not isinstance(checks, Mapping) or any(type(value) is not bool
                                               for value in checks.values()):
        raise ValueError("credential checks must record presence as booleans only")
    for field in ("configuration_checks", "unit_identities", "effective_commands"):
        if not isinstance(record.get(field), Mapping):
            raise ValueError(f"{field} must be an object")
    for field in ("pre_activation_unit_identities",
                  "pre_activation_effective_commands"):
        if field in record and not isinstance(record[field], Mapping):
            raise ValueError(f"{field} must be an object")
    for field in updates:
        if field == "credential_presence_checks":
            value = updates[field]
            if (not isinstance(value, Mapping)
                    or any(type(item) is not bool for item in value.values())):
                raise ValueError("credential checks must record presence as booleans only")
        elif field in {"unit_identities", "effective_commands",
                       "pre_activation_unit_identities",
                       "pre_activation_effective_commands",
                       "configuration_checks", "candidate_release_identity",
                       "previous_active_release", "candidate_permit"}:
            value = updates[field]
            if value is not None and not isinstance(value, Mapping):
                raise ValueError(f"{field} must be an object")
        elif field in {"drain_state", "ingress_fence_state"} and updates[field] not in {
                "not_started", "requested", "confirmed", "restored", "unknown"}:
            raise ValueError(f"{field} is invalid")
        elif field == "drain_fence_evidence":
            _validate_drain_fence_evidence(updates[field])
        elif field == "rollback_paused_evidence":
            _validate_result(updates[field])
        elif field == "preflight_runtime_evidence":
            _validate_preflight_runtime_evidence(updates[field])
    if "candidate_release_identity" in updates:
        _validate_release_identity(updates["candidate_release_identity"], required=True)
    if "previous_active_release" in updates:
        _validate_release_identity(updates["previous_active_release"], required=False)
    if "configuration_checks" in updates:
        _validate_checks(updates["configuration_checks"])
    if "unit_identities" in updates:
        _validate_unit_identities(updates["unit_identities"])
    if "effective_commands" in updates:
        _validate_commands(updates["effective_commands"])
    if "pre_activation_unit_identities" in updates:
        _validate_unit_identities(updates["pre_activation_unit_identities"])
    if "pre_activation_effective_commands" in updates:
        _validate_commands(updates["pre_activation_effective_commands"])
    for field in ("activation_result", "rollback_result"):
        if field in updates:
            _validate_result(updates[field])
    if "candidate_permit" in updates:
        _validate_candidate_permit(updates["candidate_permit"])
    if "rollback_checkpoint" in updates:
        _validate_rollback_checkpoint(updates["rollback_checkpoint"])


def transition_transaction(
    path: str | os.PathLike[str],
    state: DeploymentState | str,
    *,
    updates: Mapping[str, Any] | None = None,
    expected_revision: int,
) -> dict[str, Any]:
    """Validate and fsync a transition before the caller performs its action."""
    target_state = DeploymentState(state)
    if target_state == DeploymentState.SUPERSEDED:
        raise ValueError("use reconcile_superseded_transaction for terminal disposition")
    record = load_transaction(path)
    if record.get("journal_version") != 1:
        raise ValueError("deployment journal does not use the typed transaction schema")
    current = DeploymentState(record["state"])
    revision = record.get("revision")
    if type(revision) is not int or revision < 0:
        raise ValueError("deployment journal revision is invalid")
    if revision != expected_revision:
        raise ValueError("deployment journal revision changed; reconcile before continuing")
    if target_state not in _TRANSITIONS[current]:
        raise ValueError(f"invalid deployment transition: {current.value} -> {target_state.value}")
    changes = dict(updates or {})
    changes = _redact_command_text(changes)
    for field in ("pre_activation_unit_identities",
                  "pre_activation_effective_commands"):
        if field in changes and changes[field] != record.get(field):
            raise ValueError(f"{field} is immutable after transaction creation")
    if (current == DeploymentState.VERIFYING
            and target_state == DeploymentState.ACTIVE):
        raise ValueError("candidate authorization must be journaled before activation")
    paused_evidence = record.get("rollback_paused_evidence")
    if (current == DeploymentState.ROLLING_BACK
            and target_state == DeploymentState.ACTIVE
            and (not isinstance(paused_evidence, Mapping)
                 or paused_evidence.get("verified") is not True)):
        raise ValueError("rollback resume requires persisted paused-release evidence")
    if "candidate_permit" in changes:
        if (current != DeploymentState.VERIFYING
                or target_state != DeploymentState.ACTIVATION_AUTHORIZED
                or record.get("candidate_permit") is not None):
            raise ValueError("candidate permit can only be recorded once before resume")
    elif target_state == DeploymentState.ACTIVATION_AUTHORIZED:
        raise ValueError("activation authorization state requires a candidate permit")
    if "candidate_release_identity" in changes and current != DeploymentState.PREFLIGHT:
        raise ValueError("candidate release identity is immutable after staging")
    if "previous_active_release" in changes:
        raise ValueError("previous active release identity is immutable")
    _validate_snapshot_updates(record, changes)
    _validate_record_values(changes)
    if (target_state == DeploymentState.DRAINED
            and "drain_fence_evidence" not in changes):
        raise ValueError("DRAINED requires verified drain fence evidence")
    if target_state == DeploymentState.DRAINED and (
            changes.get("drain_state") != "confirmed"
            or changes.get("ingress_fence_state") != "confirmed"):
        raise ValueError("DRAINED requires confirmed drain and ingress fence states")
    if "drain_fence_evidence" in changes:
        units = changes.get("unit_identities", record.get("unit_identities"))
        gateway = (units.get("fi-gateway.service")
                   if isinstance(units, Mapping) else None)
        gateway_pid = gateway.get("main_pid") if isinstance(gateway, Mapping) else None
        if changes["drain_fence_evidence"].get("control_peer_pid") != gateway_pid:
            raise ValueError("drain fence PID does not match the journaled gateway unit")
    if target_state == DeploymentState.DRAINED:
        observed = changes["drain_fence_evidence"]
        planned = record.get("preflight_runtime_evidence")
        if not isinstance(planned, Mapping):
            raise ValueError("DRAINED requires preflight runtime identity evidence")
        if any(observed.get(field) != planned.get(field) for field in (
                "runtime_generation", "serving_authority", "authority_instance_id",
                "authority_epoch", "policy_revision", "policy_fingerprint")):
            raise ValueError("drain fence runtime identity changed since preflight")
    if target_state == DeploymentState.STAGED:
        candidate = changes.get("candidate_release_identity",
                                record.get("candidate_release_identity"))
        _validate_staged_candidate_identity(candidate)
    if target_state == DeploymentState.ACTIVE:
        activation = changes.get("activation_result", record.get("activation_result"))
        rollback = changes.get("rollback_result", record.get("rollback_result"))
        activation_verified = isinstance(activation, Mapping) and activation.get("verified") is True
        rollback_verified = isinstance(rollback, Mapping) and rollback.get("verified") is True
        if activation_verified == rollback_verified:
            raise ValueError("ACTIVE requires exactly one verified activation or rollback result")
        candidate = record.get("candidate_release_identity")
        previous = record.get("previous_active_release")
        if current == DeploymentState.ROLLING_BACK and not rollback_verified:
            raise ValueError("rollback completion requires a verified rollback result")
        if current == DeploymentState.VERIFYING and not activation_verified:
            raise ValueError("candidate activation requires a verified activation result")
        candidate_after_update = changes.get("candidate_release_identity", candidate)
        if (activation_verified and activation.get("release_id") !=
                candidate_after_update.get("release_id")):
            raise ValueError("verified activation identity does not match the candidate")
        if rollback_verified and (not isinstance(previous, Mapping)
                                  or rollback.get("release_id") != previous.get("release_id")):
            raise ValueError("verified rollback identity does not match the previous release")
    record.update(changes)
    record["state"] = target_state.value
    record["revision"] = revision + 1
    record["events"] = [*record.get("events", []), _event(target_state, revision + 1)]
    _validate_typed_record(record)
    with _journal_lock(Path(path)):
        latest = load_transaction(path)
        if latest.get("revision") != revision or latest.get("state") != current.value:
            raise ValueError("deployment journal revision changed; reconcile before continuing")
        _write_unlocked(Path(path), record)
    return record


def reconcile_superseded_transaction(
    path: str | os.PathLike[str], *,
    expected_sha256: str,
    expected_revision: int,
    evidence: Mapping[str, Any],
    reason: str,
    operator_id: str,
    approval_ref: str,
    authorized: bool,
) -> dict[str, Any]:
    """Terminally disposition a stale recovery journal with pinned evidence.

    The original raw journal is durably archived before the SUPERSEDED
    transition is written. A retry after interruption is safe and idempotent.
    """
    target = Path(path)
    if not authorized:
        raise PermissionError("operator authorization is required")
    if type(expected_revision) is not int or expected_revision < 0:
        raise ValueError("expected journal revision is invalid")
    if not isinstance(expected_sha256, str) or not re.fullmatch(
            r"[a-fA-F0-9]{64}", expected_sha256):
        raise ValueError("expected journal hash is invalid")
    try:
        canonical_evidence = json.dumps(
            evidence, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    except (TypeError, ValueError) as exc:
        raise ValueError("supersession evidence is not canonical JSON") from exc
    evidence_digest = hashlib.sha256(canonical_evidence.encode("ascii")).hexdigest()

    with deployment_execution_lock(target), _journal_lock(target):
        if not stat.S_ISREG(target.lstat().st_mode):
            raise ValueError("deployment transaction path must be a regular file")
        raw = target.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        current = load_transaction(target)
        if current.get("state") == DeploymentState.SUPERSEDED.value:
            disposition = current.get("reconciliation") or {}
            if (disposition.get("original_sha256") == expected_sha256
                    and disposition.get("original_revision") == expected_revision
                    and disposition.get("evidence_sha256") == evidence_digest
                    and disposition.get("operator_id") == operator_id
                    and disposition.get("approval_ref") == approval_ref
                    and disposition.get("reason") == reason):
                _verify_superseded_archive(target, current)
                return current
            raise ValueError("journal was already reconciled with different evidence")
        if digest != expected_sha256:
            raise ValueError("deployment journal hash changed; reconcile again from fresh evidence")
        if current.get("revision") != expected_revision:
            raise ValueError("deployment journal revision changed; reconcile again from fresh evidence")
        if current.get("state") != DeploymentState.RECOVERY_REQUIRED.value:
            raise ValueError("only RECOVERY_REQUIRED journals can be superseded")
        if any(event.get("state") in {
                DeploymentState.ACTIVATING.value,
                DeploymentState.VERIFYING.value,
                DeploymentState.ACTIVATION_AUTHORIZED.value,
                DeploymentState.ACTIVE.value,
        } for event in current.get("events", [])):
            raise ValueError("candidate activation was attempted; use the existing recovery path")
        if not isinstance(evidence, Mapping):
            raise ValueError("supersession evidence must be an object")
        evidence_fields = {
            "current_unit", "current_release", "candidate_overrides",
            "configuration", "rollback",
        }
        if set(evidence) != evidence_fields:
            raise ValueError(
                "supersession evidence must contain only verified host-state sections")
        if not isinstance(reason, str) or len(reason.strip()) < 12 or len(reason) > 512:
            raise ValueError("a bounded operator reconciliation reason is required")
        if not isinstance(operator_id, str) or not _SAFE_ID.fullmatch(operator_id):
            raise ValueError("operator identity is invalid")
        if not isinstance(approval_ref, str) or not _SAFE_ID.fullmatch(approval_ref):
            raise ValueError("operator authorization reference is invalid")

        reconciliation = {
            "schema": 1,
            "disposition": "SUPERSEDED",
            "original_sha256": digest,
            "original_revision": expected_revision,
            "operator_id": operator_id,
            "approval_ref": approval_ref,
            "reason": reason.strip(),
            "evidence_sha256": evidence_digest,
            **dict(evidence),
        }
        proposed = dict(current)
        proposed["reconciliation"] = reconciliation
        proposed["state"] = DeploymentState.SUPERSEDED.value
        proposed["revision"] = expected_revision + 1
        proposed["events"] = [
            *current.get("events", []),
            _event(DeploymentState.SUPERSEDED, expected_revision + 1),
        ]
        _validate_typed_record(proposed)

        history_dir = target.parent / (target.name + ".history")
        history_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not stat.S_ISDIR(history_dir.lstat().st_mode):
            raise ValueError("deployment history path must be a real directory")
        original_archive = history_dir / (
            current["transaction_id"] + ".pre-superseded." + digest + ".json")
        if original_archive.exists():
            if (not stat.S_ISREG(original_archive.lstat().st_mode)
                    or original_archive.read_bytes() != raw):
                raise ValueError("original deployment archive conflicts with journal bytes")
        else:
            _write_bytes_unlocked(original_archive, raw)
        _write_unlocked(target, proposed)
        return proposed
