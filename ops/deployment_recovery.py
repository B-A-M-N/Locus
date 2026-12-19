#!/usr/bin/env python3
"""Durable cutover checkpoints and fail-closed interrupted-deploy recovery.

This module does not own runtime admission state. It records deployment intent
and evaluates observations from systemd and the authenticated control plane.
Only a separately verified previous process may be resumed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from gateway.deployment.journal import (
    reconcile_legacy_stage_transaction as _persist_legacy_disposition,
    write_transaction,
)
from gateway.deployment.activation import (
    candidate_dropin as _candidate_dropin,
    write_candidate_dropin as _write_candidate_dropin,
)


def _atomic_symlink(path: Path, target: str | None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix="." + path.name + ".locus-",
                                         dir=path.parent)
    os.close(fd)
    temporary = Path(temporary_name)
    try:
        temporary.unlink()
        if target is not None:
            os.symlink(target, temporary)
            os.replace(temporary, path)
        else:
            path.unlink(missing_ok=True)
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)


def validate_cli_promotion(release_root: str | os.PathLike[str], evidence: dict) -> dict:
    """Fail closed unless staged CLI, gateway, dashboard, and units agree."""
    root = Path(release_root).resolve()
    from gateway.runtime.deployment_identity import (
        verified_release_artifacts, verified_release_identity)
    # The candidate must PROVE its own contents: the manifest is
    # verified against the deployed artifacts it names, so a candidate
    # whose files do not match its manifest cannot be promoted.
    manifest = verified_release_identity(root)
    release_id = manifest.get("release_id")
    if (not release_id or manifest.get("console_scripts_verified") is not True
            or not {"locus", "locus-dashboard"}.issubset(
                set(manifest.get("console_scripts") or ()))):
        artifacts = verified_release_artifacts(root)
        raise ValueError(
            "candidate console scripts are not verified: %s"
            % ("; ".join(artifacts.get("problems") or
                         ["the release manifest is missing or invalid"])))
    scripts = root / "venv" / "bin"
    for name in ("locus", "locus-dashboard"):
        candidate_script = scripts / name
        if not candidate_script.is_file() or not os.access(candidate_script, os.X_OK):
            raise ValueError("candidate console script is missing or not executable: " + name)
    gateway = evidence.get("gateway") or {}
    dashboard = evidence.get("dashboard") or {}
    units = evidence.get("units") or {}
    if gateway.get("release_id") != release_id:
        raise ValueError("authenticated gateway receipt does not match candidate")
    if gateway.get("readiness_status") != 200 or gateway.get("publication_complete") is not True:
        raise ValueError("candidate gateway is not confirmed ready and published")
    if dashboard.get("release_id") != release_id:
        raise ValueError("dashboard release does not match candidate")
    gateway_command = units.get("gateway_exec_start")
    dashboard_command = units.get("dashboard_exec_start")
    try:
        gateway_argv = shlex.split(gateway_command) if isinstance(gateway_command, str) else []
        dashboard_argv = shlex.split(dashboard_command) if isinstance(dashboard_command, str) else []
    except ValueError as exc:
        raise ValueError("active unit command is malformed") from exc
    expected_python = str(root / "venv" / "bin" / "python")
    expected_launcher = str(root / "ops" / "launch_locus.py")
    expected_dashboard = str(root / "venv" / "bin" / "locus-dashboard")
    if expected_python not in gateway_argv or expected_launcher not in gateway_argv:
        raise ValueError("active gateway unit does not execute the candidate release")
    if not dashboard_argv or dashboard_argv[0] != expected_dashboard:
        raise ValueError("active dashboard unit does not execute the candidate release")
    return {"release_id": release_id, "release_root": str(root)}


def verify_cli_from_path(link_path, expected_target) -> dict:
    """Resolve and execute the promoted CLI from a fresh minimal shell PATH."""
    link = Path(os.path.abspath(os.fspath(link_path)))
    expected = Path(expected_target).resolve(strict=False)
    # The global promotion owns the `locus` link; the dashboard entry point
    # remains in the immutable candidate venv. Verify both through a fresh
    # shell with the promoted command taking precedence.
    path = str(link.parent) + os.pathsep + str(expected.parent) + os.pathsep + os.defpath
    with tempfile.TemporaryDirectory(prefix="locus-cli-path-check-") as cwd:
        env = {"PATH": path, "HOME": cwd, "LC_ALL": "C"}
        result = subprocess.run(
            ["/bin/sh", "-c", "command -v locus && command -v locus-dashboard && "
             "locus --help && locus dashboard --help && locus-dashboard --help"],
            cwd=cwd, env=env, check=False, capture_output=True, text=True,
            timeout=10,
        )
    lines = result.stdout.splitlines()
    if result.returncode != 0 or len(lines) < 2:
        raise ValueError("fresh PATH shell could not execute locus help commands")
    resolved = Path(lines[0]).resolve(strict=False)
    expected_dashboard = expected.with_name("locus-dashboard")
    resolved_dashboard = Path(lines[1]).resolve(strict=False)
    if resolved != expected or resolved_dashboard != expected_dashboard:
        raise ValueError("fresh PATH shell resolved a different Locus console script")
    return {"path_verified": True, "resolved_executable": str(resolved),
            "resolved_dashboard_executable": str(resolved_dashboard)}


def promote_cli_link(release_root, evidence: dict, link_path, transaction_path) -> dict:
    """Atomically promote the global CLI link after release alignment checks."""
    verified = validate_cli_promotion(release_root, evidence)
    link = Path(link_path)
    if os.path.lexists(link) and not link.is_symlink():
        raise ValueError("global CLI link path exists and is not a symlink")
    previous = os.readlink(link) if link.is_symlink() else None
    candidate = str(Path(release_root).resolve() / "venv" / "bin" / "locus")
    if not Path(candidate).is_file():
        raise ValueError("candidate locus console script is missing")
    transaction = {
        "schema_version": 1, "operation": "global_cli_promotion",
        "state": "prepared", "link": str(link),
        "previous_target": previous, "candidate_target": candidate,
        **verified,
    }
    write_transaction(transaction_path, transaction)
    try:
        _atomic_symlink(link, candidate)
        path_evidence = verify_cli_from_path(link, candidate)
        transaction.update(path_evidence)
        transaction["state"] = "promoted"
        write_transaction(transaction_path, transaction)
    except Exception:
        current = os.readlink(link) if link.is_symlink() else None
        if current == candidate:
            _atomic_symlink(link, previous)
            transaction["state"] = "rolled_back"
        elif current == previous:
            transaction["state"] = "rolled_back"
        else:
            # Another actor changed the link during this transaction. Leave
            # it untouched and preserve enough evidence for reconciliation.
            transaction["state"] = "reconcile_required"
        try:
            write_transaction(transaction_path, transaction)
        except Exception:
            pass
        raise
    return transaction


def restore_cli_link(transaction_path) -> dict:
    """Reconcile an interrupted promotion or restore an active promotion.

    Only recorded old/candidate targets are eligible. Any third target is
    treated as a concurrent actor's change and is never overwritten.
    """
    path = Path(transaction_path)
    transaction = json.loads(path.read_text(encoding="utf-8"))
    if (transaction.get("operation") != "global_cli_promotion"
            or transaction.get("state") not in {"promoted", "prepared", "reconcile_required"}):
        raise ValueError("no recoverable CLI promotion is available to restore")
    link = Path(transaction["link"])
    current = os.readlink(link) if link.is_symlink() else None
    previous = transaction.get("previous_target")
    candidate = transaction.get("candidate_target")
    if current == previous:
        transaction["state"] = "restored"
        write_transaction(path, transaction)
        return transaction
    if current != candidate:
        raise ValueError("global CLI link changed after promotion; refusing to overwrite it")
    _atomic_symlink(link, previous)
    transaction["state"] = "restored"
    write_transaction(path, transaction)
    return transaction


def candidate_dropin(
    release_root: str, *, credential_directives: tuple[str, ...] = (),
) -> str:
    """Compatibility wrapper for the package-owned override renderer."""
    return _candidate_dropin(
        release_root, credential_directives=credential_directives)


def write_candidate_dropin(path: str | os.PathLike[str], release_root: str) -> None:
    """Compatibility wrapper for the package-owned atomic publisher."""
    _write_candidate_dropin(path, release_root)


#: Deployment transaction stages in mandatory activation order. A
#: candidate that has started must verify its protected paused start,
#: be authorized against an approved release manifest, and be observed
#: SERVING (global admission open, every route accepting) before the
#: deployment may be marked complete. A deployment is never marked
#: successful while global admission remains paused.
STAGES = (
    "prepared",
    "drained",
    "candidate_override_written",
    "candidate_started",
    "paused_verified",
    "activation_authorized",
    "serving_verified",
    "complete",
)
_STAGE_INDEX = {name: index for index, name in enumerate(STAGES)}
_SAFE_TOKEN = re.compile(r"^[A-Za-z0-9._:-]{1,160}$")
_SAFE_UNIT_NAME = re.compile(r"^[A-Za-z0-9@._:-]{1,160}$")
_SAFE_ABSOLUTE_PATH = re.compile(r"^/[A-Za-z0-9._/:@+-]{1,511}$")
_FULL_COMMIT = re.compile(r"^(?:[a-fA-F0-9]{40}|[a-fA-F0-9]{64})$")
_SENSITIVE_REASON = re.compile(
    r"(?i)(?:\bbearer\s+\S+|(?:api[_-]?key|token|password|secret|credential)"
    r"\s*(?:=|:)\s*\S+)"
)


def reconcile_legacy_checkpoint(
    path: str | os.PathLike[str], *,
    expected_sha256: str,
    expected_stage: str,
    evidence: dict[str, Any],
    reason: str,
    operator_id: str,
    approval_ref: str,
    authorized: bool,
) -> dict[str, Any]:
    """Disposition only an unstarted legacy override checkpoint.

    The host-state evidence is intentionally explicit and content-free. The
    journal owner then performs hash-pinned archival and the terminal write.
    """
    target = Path(path)
    if not authorized:
        raise PermissionError("operator authorization is required")
    if expected_stage != "candidate_override_written":
        raise ValueError("only candidate_override_written is reconcilable")
    if not isinstance(expected_sha256, str) or not re.fullmatch(
            r"[a-fA-F0-9]{64}", expected_sha256):
        raise ValueError("expected legacy journal hash is invalid")
    expected_sha256 = expected_sha256.lower()
    if (not isinstance(reason, str) or not 12 <= len(reason.strip()) <= 512
            or _SENSITIVE_REASON.search(reason)):
        raise ValueError("reconciliation reason must be bounded and content-free")
    for name, value in (("operator_id", operator_id),
                        ("approval_ref", approval_ref)):
        if not isinstance(value, str) or not _SAFE_TOKEN.fullmatch(value):
            raise ValueError(f"{name} is invalid")

    transaction = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(transaction, dict) or "journal_version" in transaction:
        raise ValueError("legacy reconciliation accepts only compatibility journals")
    existing_disposition = transaction.get("reconciliation") or {}
    retry = (transaction.get("state") == "SUPERSEDED"
             and isinstance(existing_disposition, dict)
             and existing_disposition.get("source_format") == "legacy-stage-v1"
             and existing_disposition.get("original_sha256") == expected_sha256)
    if not retry and hashlib.sha256(target.read_bytes()).hexdigest() != expected_sha256:
        raise ValueError("legacy journal hash changed; inspect fresh state")
    if transaction.get("stage") != expected_stage:
        raise ValueError("legacy journal stage changed; inspect fresh state")
    candidate = transaction.get("candidate")
    if not isinstance(candidate, dict):
        raise ValueError("legacy journal candidate identity is malformed")
    if (transaction.get("candidate_override_written") is not True
            or transaction.get("candidate_started") is not False
            or transaction.get("activation_authorized") is not False
            or candidate.get("pid") is not None
            or transaction.get("recovery_action") is not None):
        raise ValueError("legacy journal may have attempted candidate activation")
    if transaction.get("reconciliation") is not None and not retry:
        raise ValueError("legacy journal already has a disposition")

    fields = {
        "current_unit", "current_release", "candidate_overrides",
        "configuration", "rollback",
    }
    if not isinstance(evidence, dict) or set(evidence) != fields:
        raise ValueError("reconciliation evidence has an unsupported shape")
    unit = evidence["current_unit"]
    release = evidence["current_release"]
    overrides = evidence["candidate_overrides"]
    configuration = evidence["configuration"]
    rollback = evidence["rollback"]
    if (not isinstance(unit, dict)
            or set(unit) != {"unit", "main_pid", "executable", "active_state"}
            or not isinstance(unit.get("unit"), str)
            or not _SAFE_UNIT_NAME.fullmatch(unit["unit"])
            or type(unit.get("main_pid")) is not int or unit["main_pid"] <= 0
            or not isinstance(unit.get("executable"), str)
            or not _SAFE_ABSOLUTE_PATH.fullmatch(unit["executable"])
            or unit.get("active_state") != "active"):
        raise ValueError("current serving unit evidence is incomplete")
    if (not isinstance(release, dict)
            or set(release) != {"release_id", "commit", "artifact_digest",
                                "verified", "pid"}
            or not isinstance(release.get("release_id"), str)
            or not _SAFE_TOKEN.fullmatch(release["release_id"])
            or not isinstance(release.get("commit"), str)
            or not _FULL_COMMIT.fullmatch(release["commit"])
            or not isinstance(release.get("artifact_digest"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", release["artifact_digest"])
            or release.get("verified") is not True
            or release.get("pid") != unit["main_pid"]):
        raise ValueError("current release identity is not verified")
    previous = transaction.get("previous")
    if previous is None:
        previous = {}
    if not isinstance(previous, dict):
        raise ValueError("legacy journal previous identity is malformed")
    if (release.get("release_id") == candidate.get("release_id")
            or (previous.get("pid") == unit.get("main_pid")
                and previous.get("release_id") == release.get("release_id"))):
        raise ValueError("current release still matches the candidate or previous runtime")
    if (not isinstance(overrides, dict)
            or set(overrides) != {"checked", "inspected_paths", "active_paths"}
            or overrides.get("checked") is not True
            or not isinstance(overrides.get("inspected_paths"), list)
            or not overrides["inspected_paths"]
            or any(not isinstance(item, str)
                   or not _SAFE_ABSOLUTE_PATH.fullmatch(item)
                   for item in overrides["inspected_paths"])
            or overrides.get("active_paths") != []):
        raise ValueError("candidate overrides are not positively confirmed absent")
    if (not isinstance(configuration, dict)
            or set(configuration) != {"verified", "digest", "live_routes",
                                      "configured_routes"}
            or configuration.get("verified") is not True
            or not isinstance(configuration.get("digest"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", configuration["digest"])):
        raise ValueError("serving configuration evidence is incomplete")
    expected_routes = transaction.get("expected_routes")
    live_routes = configuration.get("live_routes")
    configured_routes = configuration.get("configured_routes")
    if (not isinstance(expected_routes, list) or not expected_routes
            or not all(isinstance(item, str) and _SAFE_TOKEN.fullmatch(item)
                       for item in expected_routes)
            or len(expected_routes) != len(set(expected_routes))
            or not isinstance(live_routes, list)
            or not isinstance(configured_routes, list)
            or not all(isinstance(item, str) and _SAFE_TOKEN.fullmatch(item)
                       for item in live_routes + configured_routes)
            or set(live_routes) != set(configured_routes)
            or len(live_routes) != len(configured_routes)
            or set(live_routes) != set(expected_routes)
            or len(live_routes) != len(expected_routes)):
        raise ValueError("live, configured, and journaled route inventories differ")
    if (not isinstance(rollback, dict)
            or set(rollback) != {"verified", "recoverable", "release_id", "commit",
                                "artifact_digest", "recovery_reference"}
            or rollback.get("verified") is not True
            or rollback.get("recoverable") is not True
            or not isinstance(rollback.get("release_id"), str)
            or not _SAFE_TOKEN.fullmatch(rollback["release_id"])
            or rollback.get("release_id") in {
                release["release_id"], candidate.get("release_id")}
            or not isinstance(rollback.get("commit"), str)
            or not _FULL_COMMIT.fullmatch(rollback["commit"])
            or not isinstance(rollback.get("artifact_digest"), str)
            or not re.fullmatch(r"[a-fA-F0-9]{64}", rollback["artifact_digest"])
            or not isinstance(rollback.get("recovery_reference"), str)
            or not _SAFE_ABSOLUTE_PATH.fullmatch(rollback["recovery_reference"])):
        raise ValueError("independent rollback material is not verified and recoverable")
    if (rollback["commit"] == release["commit"]
            or rollback["artifact_digest"] == release["artifact_digest"]
            or any(candidate.get(field) == rollback.get(field)
                   for field in ("commit", "artifact_digest")
                   if candidate.get(field) is not None)):
        raise ValueError("rollback artifacts are not independent of the serving/candidate release")

    canonical_evidence = json.dumps(
        evidence, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    reconciliation = {
        "schema": 1,
        "disposition": "SUPERSEDED",
        "source_format": "legacy-stage-v1",
        "original_sha256": expected_sha256,
        "original_stage": expected_stage,
        "operator_id": operator_id,
        "approval_ref": approval_ref,
        "reason": reason.strip(),
        "evidence_sha256": hashlib.sha256(
            canonical_evidence.encode("ascii")).hexdigest(),
        "evidence": evidence,
    }
    return _persist_legacy_disposition(
        target, expected_sha256=expected_sha256,
        expected_stage=expected_stage, reconciliation=reconciliation)


def _cumulative_stage_flags(stage: str) -> dict:
    index = _STAGE_INDEX[stage]
    return {
        "candidate_override_written": index >= _STAGE_INDEX["candidate_override_written"],
        "candidate_started": index >= _STAGE_INDEX["candidate_started"],
        "paused_verified": index >= _STAGE_INDEX["paused_verified"],
        "activation_authorized": index >= _STAGE_INDEX["activation_authorized"],
        "serving_verified": index >= _STAGE_INDEX["serving_verified"],
    }


def activation_decision(transaction: dict, observed: dict) -> dict[str, Any]:
    """Return serving only when the activated candidate is verified live.

    Every gate is content-free: exact candidate PID, release identity,
    route set, runtime generation, and an OPEN global admission switch
    (never paused). Missing or contradictory evidence blocks -- the
    deployment stays pending and traffic stays paused.
    """
    if transaction.get("state") == "SUPERSEDED":
        return {"action": "blocked",
                "reasons": ["transaction has a terminal superseded disposition"]}
    reasons = []
    candidate = transaction.get("candidate") or {}
    expected_routes = transaction.get("expected_routes")
    observed_routes = observed.get("controllers")

    if transaction.get("activation_authorized") is not True:
        reasons.append(
            "activation was never authorized against an approved release "
            "manifest")
    candidate_release = str(candidate.get("release_id") or "")
    if not candidate_release or candidate_release == "unknown":
        reasons.append("candidate release identity is incomplete")
    candidate_pid = candidate.get("pid")
    if not isinstance(candidate_pid, int) or candidate_pid <= 0:
        reasons.append("candidate PID was never recorded")
    elif observed.get("main_pid") != candidate_pid:
        reasons.append("running process does not match the recorded candidate PID")
    receipt = observed.get("deployment_receipt") or {}
    if candidate_release and receipt.get("release_id") != candidate_release:
        reasons.append("startup receipt release does not match the candidate")
    if isinstance(candidate_pid, int) and candidate_pid > 0 and (
            receipt.get("pid") != candidate_pid):
        reasons.append("startup receipt PID does not match the running process")
    if not isinstance(expected_routes, list) or not expected_routes:
        reasons.append("expected route set is missing")
    if not isinstance(observed_routes, dict):
        reasons.append("live controller set is unavailable")
        observed_routes = {}
    if set(observed_routes) != set(expected_routes or []):
        reasons.append("live controller set does not match the recorded route set")
    for name in expected_routes or []:
        route = observed_routes.get(name)
        if not isinstance(route, dict):
            reasons.append(f"route {name} status is unavailable")
            continue
        if route.get("draining") is not False:
            reasons.append(f"route {name} is still draining")
        if route.get("shutting_down") is not False:
            reasons.append(f"route {name} shutdown state is uncertain")
    if observed.get("global_admission_draining") is not False:
        reasons.append("global admission is still paused; the deployment is not serving")
    expected_generation = transaction.get("expected_runtime_generation")
    if isinstance(expected_generation, int) and (
            observed.get("runtime_generation") != expected_generation):
        reasons.append("runtime generation does not match the recorded expectation")
    if observed.get("shutdown_complete") is not False:
        reasons.append("process shutdown state is uncertain")
    return {
        "action": "blocked" if reasons else "serving",
        "reasons": reasons,
    }


def verify_activation_live(transaction: dict, read_unit, read_argv,
                           control_request, *, apply: bool = False,
                           write_txn=None, transaction_path="") -> dict[str, Any]:
    """Observe fresh state and verify the candidate is serving.

    On a blocked observation the transaction records a persistent
    ``recovery_action`` (the pending activation is never silently
    abandoned); on verified serving with ``apply`` the transaction
    advances to ``serving_verified``. Traffic is never resumed here:
    this function only VERIFIES a resume that the operator performed.
    """
    if transaction.get("state") == "SUPERSEDED":
        return {"action": "blocked", "applied": False,
                "reasons": ["transaction has a terminal superseded disposition"]}
    if write_txn is None:
        write_txn = write_transaction
    if not transaction_path:
        raise ValueError("a transaction path is required to persist activation evidence")
    raw_unit = read_unit()
    try:
        unit = dict(line.split("=", 1) for line in raw_unit.splitlines()
                    if "=" in line)
        pid = int(unit.get("MainPID", "0"))
    except (TypeError, ValueError):
        unit, pid = {}, 0
    active = unit.get("ActiveState") == "active"
    try:
        argv = read_argv(pid) if pid > 0 else []
    except (OSError, ValueError):
        argv = []
    try:
        status = control_request("status", expected_pid=pid) if active else {}
    except Exception:
        status = {}
    observed = {
        "active_state": unit.get("ActiveState", "unknown"),
        "main_pid": pid,
        "executable": argv[0] if argv else "",
        "deployment_receipt": status.get("deployment_receipt"),
        "controllers": status.get("controllers"),
        "global_admission_draining": status.get("global_admission_draining"),
        "runtime_generation": status.get("runtime_generation"),
        "shutdown_complete": False if active else True,
    }
    decision = activation_decision(transaction, observed)
    decision["observed"] = {
        "active_state": observed["active_state"],
        "main_pid": pid,
        "receipt_release_id": (observed.get("deployment_receipt") or {}).get(
            "release_id"),
        "global_admission_draining": observed["global_admission_draining"],
        "runtime_generation": observed["runtime_generation"],
        "routes": sorted((observed.get("controllers") or {}).keys()),
    }
    if decision["action"] == "serving":
        if not apply:
            decision["applied"] = False
            return decision
        updated = dict(transaction)
        updated.update(_cumulative_stage_flags("serving_verified"))
        updated["stage"] = "serving_verified"
        updated["activation_stage"] = "serving_verified"
        updated["activation_updated"] = time.time()
        updated["serving_evidence"] = {
            "verified_pid": pid,
            "release_id": (observed.get("deployment_receipt") or {}).get(
                "release_id") or "",
            "runtime_generation": observed.get("runtime_generation"),
        }
        updated.pop("recovery_action", None)
        write_txn(transaction_path, updated)
        decision["applied"] = True
        return decision
    if apply:
        # Persist the pending recovery action so an interrupted activation
        # stays visible instead of being silently abandoned. Traffic
        # remains paused; this never resumes or reconfigures anything.
        marker = {
            "action": "activation_blocked",
            "stage": transaction.get("stage"),
            "reasons": [str(reason)[:256] for reason in decision["reasons"][:16]],
            "observed_at": time.time(),
        }
        try:
            updated = dict(transaction)
            updated["recovery_action"] = marker
            write_txn(transaction_path, updated)
            decision["recovery_action_recorded"] = True
        except Exception:
            decision["recovery_action_recorded"] = False
    else:
        decision["applied"] = False
    return decision


def recovery_decision(transaction: dict, observed: dict) -> dict[str, Any]:
    """Return resume_previous only when every cutover recovery gate matches."""
    reasons = []
    if transaction.get("state") == "SUPERSEDED":
        return {"action": "blocked",
                "reasons": ["transaction has a terminal superseded disposition"]}
    previous = transaction.get("previous") or {}
    expected_routes = transaction.get("expected_routes")
    observed_routes = observed.get("controllers")

    if transaction.get("stage") not in {"drained", "candidate_override_written"}:
        reasons.append("transaction stage is not a recoverable pre-activation stage")
    if not transaction.get("candidate_override_written"):
        reasons.append("candidate override write is not recorded")
    if transaction.get("candidate_started"):
        reasons.append("candidate may have started; previous-runtime recovery is unsafe")
    if not previous.get("pid") or not previous.get("executable") or not previous.get("release_id"):
        reasons.append("previous runtime identity is incomplete")
    if previous.get("release_id") == "unknown":
        reasons.append("recorded previous release identity is unknown")
    if observed.get("main_pid") != previous.get("pid"):
        reasons.append("systemd PID does not match the recorded previous process")
    if observed.get("executable") != previous.get("executable"):
        reasons.append("running executable does not match the recorded previous release")
    receipt = observed.get("deployment_receipt") or {}
    if not previous.get("release_id") or receipt.get("release_id") != previous.get("release_id"):
        reasons.append("startup receipt identity is missing or changed")
    if receipt.get("pid") != previous.get("pid"):
        reasons.append("startup receipt PID does not match the recorded process")
    if not isinstance(expected_routes, list) or not expected_routes:
        reasons.append("expected route set is missing")
    if not isinstance(observed_routes, dict):
        reasons.append("live controller set is unavailable")
        observed_routes = {}
    if set(observed_routes) != set(expected_routes or []):
        reasons.append("live controller set does not match the recorded route set")
    for name in expected_routes or []:
        route = observed_routes.get(name)
        if not isinstance(route, dict):
            reasons.append(f"route {name} status is unavailable")
            continue
        if route.get("draining") is not True:
            reasons.append(f"route {name} is not confirmed drained")
        if route.get("shutting_down") is not False:
            reasons.append(f"route {name} shutdown state is uncertain")
        if route.get("active_upstream") != 0 or route.get("queued") != 0:
            reasons.append(f"route {name} has unsettled work")
    if observed.get("shutdown_complete") is not False:
        reasons.append("process shutdown state is uncertain")
    return {
        "action": "blocked" if reasons else "resume_previous",
        "reasons": reasons,
    }


def reconcile_live(transaction: dict, read_unit, read_argv, control_request,
                   *, apply: bool = False) -> dict[str, Any]:
    """Read fresh unit/process/control state and optionally resume the old PID.

    Dependencies are injected so the decision and apply gate are deterministic
    in tests. ``control_request`` must be the authenticated local control CLI.
    """
    raw_unit = read_unit()
    try:
        unit = dict(line.split("=", 1) for line in raw_unit.splitlines()
                    if "=" in line)
        pid = int(unit.get("MainPID", "0"))
    except (TypeError, ValueError):
        unit, pid = {}, 0
    active = unit.get("ActiveState") == "active"
    try:
        argv = read_argv(pid) if pid > 0 else []
    except (OSError, ValueError):
        argv = []
    try:
        status = control_request("status", expected_pid=pid) if active else {}
    except Exception:
        status = {}
    observed = {
        "main_pid": pid,
        "executable": argv[0] if argv else "",
        "deployment_receipt": status.get("deployment_receipt"),
        "controllers": status.get("controllers"),
        "shutdown_complete": False if active else True,
    }
    decision = recovery_decision(transaction, observed)
    decision["observed"] = {
        "active_state": unit.get("ActiveState", "unknown"),
        "main_pid": pid,
        "executable_matches": bool(argv and argv[0] ==
                                     (transaction.get("previous") or {}).get("executable")),
        "receipt_release_id": ((status.get("deployment_receipt") or {}).get(
            "release_id")),
        "routes": sorted((status.get("controllers") or {}).keys()),
    }
    if decision["action"] != "resume_previous" or not apply:
        decision["applied"] = False
        return decision

    try:
        control_request("undrain", expected_pid=pid)
        after = control_request("status", expected_pid=pid)
    except Exception as exc:
        decision.update(action="blocked", applied=False,
                        reasons=[f"authenticated resume/status failed: {type(exc).__name__}"])
        return decision
    routes = after.get("controllers")
    expected = transaction.get("expected_routes") or []
    failures = []
    if not isinstance(routes, dict) or set(routes) != set(expected):
        failures.append("post-resume controller set changed")
    else:
        for name in expected:
            route = routes.get(name) or {}
            if route.get("draining") is not False or route.get("shutting_down") is not False:
                failures.append(f"route {name} did not confirm resumed state")
    receipt_after = after.get("deployment_receipt") or {}
    if receipt_after.get("pid") != pid or receipt_after.get("release_id") != (
            transaction.get("previous") or {}).get("release_id"):
        failures.append("post-resume process identity changed")
    decision["applied"] = not failures
    if failures:
        # Best-effort close admission again if the postcondition was not
        # observed. Report the failed verification even if the drain call works.
        # The re-pause is rollback protection, and the provenance says so.
        try:
            control_request("drain", {
                "reason_code": "rollback_protection",
            }, expected_pid=pid)
        except Exception:
            pass
        decision.update(action="blocked", reasons=failures)
    else:
        decision["action"] = "previous_resumed"
        decision["reasons"] = []
    return decision


def _systemd_and_proc_observation():
    result = subprocess.run(
        ["systemctl", "--user", "show", "fi-gateway.service", "--no-pager",
         "-p", "MainPID", "-p", "ActiveState"],
        check=True, capture_output=True, text=True, timeout=5)

    def read_argv(pid: int) -> list[str]:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        return [item.decode("utf-8", "replace") for item in raw.split(b"\0")
                if item]

    return result.stdout, read_argv


def _live_control_request(command: str, arguments: dict | None = None, *,
                          expected_pid: int = 0) -> dict:
    from gateway.runtime.operator_cli import _control_request
    return _control_request(command, arguments,
                            expected_peer_pid=expected_pid)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    checkpoint = commands.add_parser("checkpoint")
    checkpoint.add_argument("--path", required=True)
    checkpoint.add_argument("--stage", required=True, choices=STAGES)
    checkpoint.add_argument("--previous-pid", required=True, type=int)
    checkpoint.add_argument("--previous-executable", required=True)
    checkpoint.add_argument("--previous-release-id", required=True)
    checkpoint.add_argument("--candidate-release-id", required=True)
    checkpoint.add_argument("--candidate-pid", type=int, default=0,
                            help="actual PID of the started candidate "
                                 "process (recorded at candidate_started or later)")
    checkpoint.add_argument("--runtime-generation", type=int, default=None,
                            help="expected runtime generation of the candidate")
    checkpoint.add_argument("--approved-manifest", default="",
                            help="approved release manifest JSON; required for "
                                 "the activation_authorized stage")
    checkpoint.add_argument("--approval-state", default="approved",
                            choices=("approved", "pending", "revoked"))
    checkpoint.add_argument("--expected-route", action="append", required=True)
    dropin = commands.add_parser("write-candidate-dropin")
    dropin.add_argument("--path", required=True)
    dropin.add_argument("--release-root", required=True)
    decide = commands.add_parser("decide")
    decide.add_argument("--transaction", required=True)
    decide.add_argument("--observation", required=True)
    recover = commands.add_parser("recover-previous")
    recover.add_argument("--transaction", required=True)
    recover.add_argument("--apply", action="store_true",
                         help="resume only after fresh live evidence passes every gate")
    verify = commands.add_parser("verify-activation")
    verify.add_argument("--transaction", required=True)
    verify.add_argument("--apply", action="store_true",
                        help="advance the transaction to serving_verified when "
                             "fresh live evidence confirms the candidate is serving")
    legacy_reconcile = commands.add_parser("reconcile-legacy")
    legacy_reconcile.add_argument("--transaction", required=True)
    legacy_reconcile.add_argument("--expected-sha256", required=True)
    legacy_reconcile.add_argument(
        "--expected-stage", required=True,
        choices=("candidate_override_written",))
    legacy_reconcile.add_argument("--evidence", required=True,
                                  help="content-free verified host-state evidence JSON")
    legacy_reconcile.add_argument("--reason", required=True)
    legacy_reconcile.add_argument("--operator-id", required=True)
    legacy_reconcile.add_argument("--approval-ref", required=True)
    legacy_reconcile.add_argument(
        "--authorize", action="store_true", required=True,
        help="confirm the separately granted operator authorization")
    promote_cli = commands.add_parser("promote-cli-link")
    promote_cli.add_argument("--release-root", required=True)
    promote_cli.add_argument("--evidence", required=True,
                             help="sanitized authenticated status and unit ExecStart JSON")
    promote_cli.add_argument("--link", required=True)
    promote_cli.add_argument("--transaction", required=True)
    restore_cli = commands.add_parser("restore-cli-link")
    restore_cli.add_argument("--transaction", required=True)
    args = parser.parse_args(argv)
    if args.command == "checkpoint":
        # The route inventory is derived once from authenticated live
        # status at the prepared stage and must remain identical through
        # every later checkpoint in the transaction. A mismatch fails
        # closed and leaves the previous checkpoint untouched.
        target = Path(args.path)
        existing: dict = {}
        if target.exists():
            try:
                existing = json.loads(target.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                print("checkpoint route validation failed: existing "
                      "transaction is unreadable", file=sys.stderr)
                return 1
            if existing.get("state") == "SUPERSEDED":
                print("checkpoint refused: legacy transaction has a terminal "
                      "superseded disposition", file=sys.stderr)
                return 1
            previous_routes = existing.get("expected_routes")
            if (not isinstance(previous_routes, list)
                    or set(previous_routes) != set(args.expected_route)
                    or len(previous_routes) != len(args.expected_route)):
                print("checkpoint route validation failed: expected routes "
                      "must match the prepared route inventory exactly",
                      file=sys.stderr)
                return 1
            previous_candidate = dict(existing.get("candidate") or {})
            if (existing.get("previous") != {
                    "pid": args.previous_pid,
                    "executable": args.previous_executable,
                    "release_id": args.previous_release_id}
                    or previous_candidate.get("release_id") != args.candidate_release_id):
                print("checkpoint identity validation failed: previous and "
                      "candidate identity must not change mid-transaction",
                      file=sys.stderr)
                return 1
            # Activation stages move FORWARD only: a transaction may not
            # regress to an earlier verified state.
            existing_stage = str(existing.get("stage") or "")
            if existing_stage in _STAGE_INDEX and args.stage in _STAGE_INDEX:
                if _STAGE_INDEX[args.stage] < _STAGE_INDEX[existing_stage]:
                    print("checkpoint stage validation failed: activation "
                          "stage %r cannot move backwards to %r" % (
                              existing_stage, args.stage), file=sys.stderr)
                    return 1
            recorded_pid = previous_candidate.get("pid")
            if isinstance(recorded_pid, int) and recorded_pid > 0 and (
                    args.candidate_pid not in (0, recorded_pid)):
                print("checkpoint identity validation failed: candidate PID "
                      "must not change mid-transaction", file=sys.stderr)
                return 1
            recorded_generation = existing.get("expected_runtime_generation")
            if (isinstance(recorded_generation, int)
                    and args.runtime_generation is not None
                    and args.runtime_generation != recorded_generation):
                print("checkpoint validation failed: expected runtime "
                      "generation must not change mid-transaction",
                      file=sys.stderr)
                return 1
            if args.stage == "complete" and (
                    existing.get("serving_verified") is not True):
                print("checkpoint rejected: a deployment is not complete "
                      "until serving has been verified against fresh live "
                      "evidence (verify-activation)", file=sys.stderr)
                return 1
        approval: dict = {}
        if args.stage == "activation_authorized":
            if not args.approved_manifest:
                print("checkpoint rejected: activation_authorized requires "
                      "--approved-manifest", file=sys.stderr)
                return 1
            try:
                manifest = json.loads(
                    Path(args.approved_manifest).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                print("checkpoint rejected: approved manifest is unreadable",
                      file=sys.stderr)
                return 1
            if not isinstance(manifest, dict) or (
                    str(manifest.get("release_id") or "")
                    != args.candidate_release_id):
                print("checkpoint rejected: approved manifest does not "
                      "describe the candidate release", file=sys.stderr)
                return 1
            approval = {
                "state": args.approval_state,
                "manifest_path": str(args.approved_manifest),
                "release_id": str(manifest.get("release_id") or ""),
                "source_commit": str(manifest.get("source_commit") or "")[:64],
            }
        now = time.time()
        record = {
            "stage": args.stage,
            **_cumulative_stage_flags(args.stage),
            "previous": {
                "pid": args.previous_pid,
                "executable": args.previous_executable,
                "release_id": args.previous_release_id,
            },
            "candidate": {
                "release_id": args.candidate_release_id,
                **({"pid": args.candidate_pid}
                   if args.candidate_pid > 0 else {}),
            },
            "expected_routes": args.expected_route,
            "activation_stage": args.stage,
            "activation_updated": now,
        }
        if args.runtime_generation is not None:
            record["expected_runtime_generation"] = args.runtime_generation
        if approval:
            record["approval"] = approval
        if existing.get("activation_since"):
            record["activation_since"] = existing["activation_since"]
        else:
            record["activation_since"] = now
        # A forward stage write supersedes any stale recovery marker.
        record.pop("recovery_action", None)
        write_transaction(args.path, record)
        return 0
    if args.command == "write-candidate-dropin":
        write_candidate_dropin(args.path, args.release_root)
        return 0
    if args.command == "promote-cli-link":
        try:
            evidence = json.loads(Path(args.evidence).read_text(encoding="utf-8"))
            receipt = promote_cli_link(args.release_root, evidence, args.link,
                                       args.transaction)
        except (OSError, ValueError) as exc:
            print("CLI promotion rejected: %s" % exc, file=sys.stderr)
            return 1
        print(json.dumps(receipt, indent=2, sort_keys=True))
        return 0
    if args.command == "restore-cli-link":
        try:
            receipt = restore_cli_link(args.transaction)
        except (OSError, ValueError) as exc:
            print("CLI restoration rejected: %s" % exc, file=sys.stderr)
            return 1
        print(json.dumps(receipt, indent=2, sort_keys=True))
        return 0
    if args.command == "reconcile-legacy":
        try:
            evidence = json.loads(Path(args.evidence).read_text(encoding="utf-8"))
            receipt = reconcile_legacy_checkpoint(
                args.transaction,
                expected_sha256=args.expected_sha256,
                expected_stage=args.expected_stage,
                evidence=evidence,
                reason=args.reason,
                operator_id=args.operator_id,
                approval_ref=args.approval_ref,
                authorized=args.authorize,
            )
        except (OSError, ValueError, PermissionError) as exc:
            print("legacy reconciliation refused: %s" % exc, file=sys.stderr)
            return 1
        print(json.dumps({
            "state": receipt.get("state"),
            "stage": receipt.get("stage"),
            "reconciliation": receipt.get("reconciliation"),
        }, indent=2, sort_keys=True))
        return 0
    with open(args.transaction, encoding="utf-8") as handle:
        transaction = json.load(handle)
    if args.command == "recover-previous":
        raw_unit, read_argv = _systemd_and_proc_observation()
        decision = reconcile_live(
            transaction, lambda: raw_unit, read_argv, _live_control_request,
            apply=args.apply)
        print(json.dumps(decision, indent=2, sort_keys=True))
        return 0 if decision["action"] in {"resume_previous", "previous_resumed"} else 1
    if args.command == "verify-activation":
        raw_unit, read_argv = _systemd_and_proc_observation()
        decision = verify_activation_live(
            transaction, lambda: raw_unit, read_argv, _live_control_request,
            apply=args.apply, transaction_path=args.transaction)
        print(json.dumps(decision, indent=2, sort_keys=True))
        return 0 if decision["action"] == "serving" else 1
    with open(args.observation, encoding="utf-8") as handle:
        observed = json.load(handle)
    decision = recovery_decision(transaction, observed)
    print(json.dumps(decision, indent=2, sort_keys=True))
    return 0 if decision["action"] == "resume_previous" else 1


if __name__ == "__main__":
    raise SystemExit(main())
