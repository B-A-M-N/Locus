#!/usr/bin/env python3
"""Trusted, root-owned, stdlib-only privileged executor for Locus deployment plans.

Addresses LOC-D01..D03, LOC-D12..D14, and LOC-R01..R15, LOC-R17:
- Single bounded privileged entry point (`/usr/local/sbin/locus-deploy`).
- Strictly Python stdlib ONLY: never imports candidate checkout code as root.
- Mandatory `--expect-plan-sha256` + strict phase-specific typed plan schema
  with unknown-field rejection and trusted hardcoded destination constants.
- Never copies a user-owned venv or executes candidate `venv/bin/python` as
  root. Constructs `venv/` freshly at the final `/usr/local/share/locus/applications/<id>`
  path from hash-verified wheels, computes & verifies `execution_environment_digest`
  (interpreter target, site-packages, console script shebangs, no symlinks),
  and verifies console scripts under non-root service identities.
- Durable, resumable cutover transaction journal under `/var/lib/locus-deploy/`
  mapping to Locus's typed deployment states, recording intent before every
  external mutation and reconciling safely on resume/retry.
- Real writer quiescence observation (authenticated ingress fence + active/queued
  zero verification + `check=True` stop + cgroup/PID/listener verification).
- Probationary `start` (paused) -> full canonical readiness predicate (`HTTP 200`,
  `admission.state == ready`, `go_authority` serving/available/non-blocking/
  non-draining/non-recovery-pending + matching authority instance/epoch/policy)
  -> `enable` ONLY after all predicates pass; full failure containment & rollback.
- Observed (never synthesized) legacy reconciliation evidence from authenticated
  running-gateway status.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass, field
import fcntl
import grp
import hashlib
import http.client
import json
import os
from pathlib import Path
import pwd
import re
import secrets
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Iterator, Mapping

PLAN_SCHEMA = 2
ARTIFACT_IDENTITY_ALGORITHM = "locus-deployed-artifacts-v1"
EXECUTION_ENV_ALGORITHM = "locus-execution-env-v1"
DEPLOYED_ASSET_ROOTS = ("gateway", "ops")
DEPLOYED_ASSET_FILES = ("locus_gateway.py", "fi_gateway.py")
DEPLOYED_ASSET_EXECUTABLES = ("bin/concurrencyd",)
NON_DEPLOYED_DIRS = frozenset({
    ".git", ".qualification", "__pycache__", ".venv", "build", "dist", "venv", "wheels",
})
RELEASE_MANIFEST_NAME = "release_manifest.json"
EXECUTION_ENV_NAME = "execution_environment.json"
MAX_MANIFEST_BYTES = 1024 * 1024

# Trusted fixed installation constants (LOC-R02) — never plan-controlled.
TRUSTED_APP_PARENT = Path("/usr/local/share/locus/applications")
TRUSTED_DEPLOY_STATE_DIR = Path("/var/lib/locus-deploy")
TRUSTED_LOCK_FILE = TRUSTED_DEPLOY_STATE_DIR / "execution.lock"
TRUSTED_RECEIPTS_DIR = TRUSTED_DEPLOY_STATE_DIR / "receipts"
TRUSTED_CUTOVER_JOURNAL = TRUSTED_DEPLOY_STATE_DIR / "cutover-transaction.json"
TRUSTED_STATUS_PROJECTION = Path("/usr/local/share/locus/deployment-status.json")
TRUSTED_ACTIVE_RELEASE_DESCRIPTOR = Path("/usr/local/share/locus/active-release.json")
TRUSTED_CANONICAL_CLI_LAUNCHER = Path("/usr/local/bin/locus")
TRUSTED_OPERATOR_SOCKET_DIR = Path("/run/locus-operator")
TRUSTED_SYSTEMD_DIR = Path("/etc/systemd/system")
TRUSTED_RUNTIME_SYSTEMD_DIR = Path("/run/systemd/system")
TRUSTED_CONFIG_DIR = Path("/etc/locus")
TRUSTED_CRED_DIR = Path("/etc/locus/credentials")
TRUSTED_GW_STATE_DIR = Path("/var/lib/locus-gateway")
TRUSTED_DASH_STATE_DIR = Path("/var/lib/locus-dashboard")
TRUSTED_LOG_DIR = Path("/var/log/locus")
TRUSTED_SNAPSHOT_PARENT = Path("/var/lib/locus-gateway-migration-snapshots")
def _select_trusted_system_python() -> Path:
    """Prefer a trusted system Python 3.11+ (with stdlib tomllib) outside /home."""
    for candidate in (
        Path("/usr/bin/python3.13"),
        Path("/usr/bin/python3.12"),
        Path("/usr/bin/python3.11"),
        Path("/usr/bin/python3"),
    ):
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    return Path("/usr/bin/python3")


TRUSTED_SYSTEM_PYTHON = _select_trusted_system_python()
TRUSTED_AUTHORITY_CURRENT = Path("/usr/local/share/locus/current")
TRUSTED_AUTHORITY_STATE_DIR = Path("/var/lib/locus-concurrency")

TRUSTED_PROVIDER_CREDENTIALS: Mapping[str, str] = {
    "freeinference": "freeinference-production-api-key",
    "staging": "freeinference-staging-api-key",
    "jev": "jev-api-key",
    "openrouter": "openrouter-api-key",
    "nvidia-nim": "nvidia-nim-api-key",
    "freetheai": "freetheai-api-key",
    "meta": "meta-api-key",
    "opencode-go": "opencode-go-api-key",
    "opencode-zen": "opencode-zen-api-key",
}

ALLOWED_PRODUCTION_ENV_KEYS = frozenset({
    "LOCUS_BUDGET_MODE",
    "LOCUS_ACCOUNTING_MODE",
    "LOCUS_LEDGER_PATH",
    "LOCUS_PRICES_PATH",
    "LOCUS_PROCESS_COUNT",
    "LOCUS_BATCH_ENABLED",
    "LOCUS_BATCH_NATIVE_PROVIDERS",
    "LOCUS_BATCH_PROVIDER_PROFILES",
    "LOCUS_BATCH_BUDGET_USD",
    "LOCUS_CONFIG_RELOAD",
    "LOCUS_MAX_PER_CLIENT",
    "LOCUS_MAX_CONCURRENT_GLOBAL",
    "LOCUS_MAX_CONCURRENT_PER_CLIENT",
    "LOCUS_MAX_CONCURRENT_PER_MODEL",
    "LOCUS_MAX_QUEUE_SIZE",
    "LOCUS_MAX_QUEUED_PER_CLIENT",
    "LOCUS_MAX_QUEUE_WAIT_SECONDS",
})

_HEX64 = re.compile(r"^[a-f0-9]{64}$")
_HEX40 = re.compile(r"^[a-f0-9]{40}$")
_SAFE_RELEASE_ID = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$")
_SAFE_USER = re.compile(r"^[a-z_][a-z0-9_-]{0,31}$")
_SAFE_ENV_VAL = re.compile(r"^[^\r\n\0]{0,512}$")

TRUSTED_TRANSACTIONS_DIR = TRUSTED_DEPLOY_STATE_DIR / "transactions"
TRUSTED_CURRENT_TRANSACTION = TRUSTED_DEPLOY_STATE_DIR / "current-transaction.json"
TRUSTED_UNIT_ARCHIVE_DIR = TRUSTED_DEPLOY_STATE_DIR / "unit-archives"
TRUSTED_TMPFILES_DIR = Path("/etc/tmpfiles.d")

QUALIFICATION_PLAN_KEYS = frozenset({
    "schema",
    "phase",
    "created_unix",
    "operator_user",
    "release_id",
    "source_commit",
    "artifact_identity",
    "staged_source",
    "authority_binary",
    "host_baseline",
    # LOC-R35-03 (follow-up): Phase 1 is executable and MUST pin the
    # reviewed executor identity — no legacy exemption for new plans.
    "executor_digest",
})

QUALIFICATION_PLAN_OPTIONAL_KEYS = frozenset({
    "qualification_mode",
    "unit_template_baselines",
    "operator_provisioning",
})

CUTOVER_PLAN_KEYS = frozenset({
    "schema",
    "phase",
    "created_unix",
    "operator_user",
    "release_id",
    "source_commit",
    "artifact_identity",
    "staged_source",
    "configured_routes",
    "production_env",
    "policy_diff",
    "state_inventory",
    "domain_classification",
    "rollback_release",
    "rollback_qualification_receipt",
    "legacy_journal_sha256",
    "host_baseline",
    "rollback_policy",
    # LOC-R35-03 (follow-up): mandatory executor identity pin.
    "executor_digest",
})

CUTOVER_PLAN_OPTIONAL_KEYS = frozenset({
    "operation",
    "expected_capacity_policy",
    "expected_policy_fingerprint",
    "cli_protocol_version",
    "unit_template_baselines",
    "operator_provisioning",
    "route_discovery_source",
    "credential_source",
    "recovery_profile",
})

UPGRADE_PLAN_KEYS = frozenset({
    "schema",
    "phase",
    "operation",
    "created_unix",
    "operator_user",
    "previous_release_id",
    "release_id",
    "source_commit",
    "artifact_identity",
    "cli_protocol_version",
    "staged_source",
    "configured_routes",
    "production_env",
    "policy_diff",
    "requires_legacy_state_migration",
    "requires_legacy_reconciliation",
    "rollback_release",
    "rollback_qualification_receipt",
    "host_baseline",
    "rollback_policy",
    # LOC-R35-03 (follow-up): mandatory executor identity pin.
    "executor_digest",
})

UPGRADE_PLAN_OPTIONAL_KEYS = frozenset({
    "expected_capacity_policy",
    "expected_policy_fingerprint",
    "unit_template_baselines",
    "operator_provisioning",
    "route_discovery_source",
    "credential_source",
    "recovery_profile",
})

CLI_UPGRADE_PLAN_KEYS = frozenset({
    "schema",
    "phase",
    "operation",
    "created_unix",
    "operator_user",
    "release_id",
    "source_commit",
    "artifact_identity",
    "staged_source",
    "cli_protocol_version",
    "serving_release_id",
    "host_baseline",
    # LOC-R35-03 (follow-up): mandatory executor identity pin.
    "executor_digest",
})

CLI_UPGRADE_PLAN_OPTIONAL_KEYS = frozenset({
    "planning_only",
    "executable_by_locus_deploy",
})

# Durable checkpoints mapped to DeploymentState vocabulary (LOC-R04).
CUTOVER_STAGES = (
    "PLAN_VERIFIED",
    "CANDIDATE_QUALIFIED",
    "ROLLBACK_VERIFIED",
    "ACCOUNTING_PREFLIGHT",
    "INGRESS_FENCED",
    "WRITERS_QUIESCED",
    "STATE_SNAPSHOT_VERIFIED",
    "STATE_MIGRATED",
    "AUTHORITY_VERIFIED",
    "CANDIDATE_STARTED_PAUSED",
    "CANDIDATE_VERIFIED",
    "ACTIVATION_AUTHORIZED",
    "ACTIVATED",
    "LEGACY_RECONCILED",
    "COMPLETE",
)

STAGE_TO_DEPLOYMENT_STATE = {
    "PLAN_VERIFIED": "PREFLIGHT",
    "CANDIDATE_QUALIFIED": "STAGED",
    "ROLLBACK_VERIFIED": "CHECKPOINTED",
    "ACCOUNTING_PREFLIGHT": "CHECKPOINTED",
    "INGRESS_FENCED": "DRAINING",
    "WRITERS_QUIESCED": "DRAINING",
    "STATE_SNAPSHOT_VERIFIED": "DRAINING",
    "STATE_MIGRATED": "DRAINING",
    "AUTHORITY_VERIFIED": "DRAINING",
    "CANDIDATE_STARTED_PAUSED": "ACTIVATING_PAUSED",
    "CANDIDATE_VERIFIED": "ACTIVATED_PAUSED",
    "ACTIVATION_AUTHORIZED": "ACTIVATION_AUTHORIZED",
    "ACTIVATED": "SERVING",
    "LEGACY_RECONCILED": "SERVING",
    "COMPLETE": "COMPLETE",
}


class DeployExecutorError(RuntimeError):
    """Fail-closed privileged deployment error."""


class RollbackVerificationError(DeployExecutorError):
    """Raised when operational rollback verification fails (LOC-R20-04)."""


@dataclass(frozen=True)
class UnitReplacementReceipt:
    """Durable receipt for an authorized managed systemd unit replacement (LOC-R20-02)."""

    unit_name: str
    destination: str
    action: str
    previous_sha256: str | None
    installed_sha256: str
    archive_path: str | None
    transaction_id: str | None
    replaced_unix: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "unit_name": self.unit_name,
            "destination": self.destination,
            "action": self.action,
            "previous_sha256": self.previous_sha256,
            "installed_sha256": self.installed_sha256,
            "archive_path": self.archive_path,
            "transaction_id": self.transaction_id,
            "replaced_unix": self.replaced_unix,
        }


@dataclass(frozen=True)
class StatePreservationReceipt:
    """Structured multi-domain state-preservation receipt for operational rollback (LOC-R20-06, LOC-R21-04/06)."""

    transaction_id: str
    source_release_id: str
    destination_release_id: str
    verified_domains: tuple[str, ...]
    schema_compatibility_verified: bool
    accounting_continuity_verified: bool
    authority_recovery_verified: bool
    required_domains_verified: bool = True
    forward_snapshot_dir: str | None = None
    domain_details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "transaction_id": self.transaction_id,
            "source_release_id": self.source_release_id,
            "destination_release_id": self.destination_release_id,
            "verified_domains": list(self.verified_domains),
            "schema_compatibility_verified": self.schema_compatibility_verified,
            "accounting_continuity_verified": self.accounting_continuity_verified,
            "authority_recovery_verified": self.authority_recovery_verified,
            "required_domains_verified": self.required_domains_verified,
            "forward_snapshot_dir": self.forward_snapshot_dir,
            "domain_details": dict(self.domain_details),
        }


@contextmanager
def _execution_lock(lock_path: Path = TRUSTED_LOCK_FILE) -> Iterator[None]:
    """Serialize privileged deployments under one fixed root-owned lock (LOC-R02)."""
    lock_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if os.geteuid() == 0:
        os.chown(lock_path.parent, 0, 0)
        os.chmod(lock_path.parent, 0o700)
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _write_json_atomic(path: Path, payload: Mapping[str, Any], *, mode: int = 0o600) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-json-", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        encoded = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
        with os.fdopen(tmp_fd, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        if os.geteuid() == 0:
            os.chown(tmp_path, 0, 0, follow_symlinks=False)
        os.rename(tmp_path, path)
        dir_fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _write_text_atomic(path: Path, content: str, *, mode: int, uid: int = 0, gid: int = 0) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-cfg-", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(tmp_fd, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        if os.geteuid() == 0:
            os.chown(tmp_path, uid, gid, follow_symlinks=False)
        os.rename(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _deployed_artifacts_inventory(root: Path, *, reject_unsafe: bool = True) -> dict[str, str]:
    """Compute deployed-asset inventory using pure stdlib, rejecting symlinks/special files (LOC-R01)."""
    inventory: dict[str, str] = {}

    def _record(relative: str) -> None:
        path = root / relative
        try:
            info = path.lstat()
        except FileNotFoundError:
            return
        if stat.S_ISLNK(info.st_mode):
            if reject_unsafe:
                raise DeployExecutorError(f"candidate artifact is a symbolic link: {relative}")
            return
        if not stat.S_ISREG(info.st_mode):
            if reject_unsafe:
                raise DeployExecutorError(f"candidate artifact is a special file: {relative}")
            return
        inventory[relative] = _sha256_file(path)

    for rel in DEPLOYED_ASSET_FILES:
        _record(rel)
    for directory in DEPLOYED_ASSET_ROOTS:
        base_dir = root / directory
        if base_dir.is_symlink():
            raise DeployExecutorError(f"candidate root directory is a symlink: {directory}")
        if not base_dir.is_dir():
            continue
        for current, dirs, files in os.walk(base_dir, followlinks=False):
            kept_dirs = []
            for dname in sorted(dirs):
                if dname in NON_DEPLOYED_DIRS:
                    continue
                dpath = Path(current) / dname
                if dpath.is_symlink():
                    raise DeployExecutorError(f"candidate contains symlink directory: {dpath.relative_to(root)}")
                kept_dirs.append(dname)
            dirs[:] = kept_dirs
            for name in sorted(files):
                p = Path(current) / name
                info = p.lstat()
                if stat.S_ISLNK(info.st_mode):
                    raise DeployExecutorError(f"candidate contains symlink file: {p.relative_to(root)}")
                if not stat.S_ISREG(info.st_mode):
                    raise DeployExecutorError(f"candidate contains special file: {p.relative_to(root)}")
                if p.suffix in (".pyc", ".pyo"):
                    continue
                inventory[p.relative_to(root).as_posix()] = _sha256_file(p)
    for rel in DEPLOYED_ASSET_EXECUTABLES:
        _record(rel)
    return inventory


def _compute_artifact_digest(inventory: Mapping[str, str], source_commit: str) -> str:
    digest = hashlib.sha256()
    digest.update(ARTIFACT_IDENTITY_ALGORITHM.encode("utf-8"))
    digest.update(b"\0")
    digest.update(str(source_commit or "").encode("utf-8"))
    digest.update(b"\0")
    for path in sorted(inventory):
        digest.update(path.encode("utf-8"))
        digest.update(b"\0")
        digest.update(str(inventory[path]).encode("ascii", "replace"))
        digest.update(b"\0")
    return digest.hexdigest()


def verify_release_root_independently(
    root: Path,
    *,
    expected_release_id: str,
    expected_commit: str,
    expected_artifact_identity: str,
) -> dict[str, Any]:
    """Independently verify a release without executing its code (LOC-D02, LOC-R01)."""
    if not _SAFE_RELEASE_ID.fullmatch(expected_release_id):
        raise DeployExecutorError("invalid release_id")
    if not _HEX40.fullmatch(expected_commit.lower()):
        raise DeployExecutorError("invalid expected_commit")
    if not _HEX64.fullmatch(expected_artifact_identity.lower()):
        raise DeployExecutorError("invalid expected_artifact_identity")
    if root.is_symlink() or not root.is_dir():
        raise DeployExecutorError(f"release root is missing or unsafe: {root}")
    manifest_path = root / RELEASE_MANIFEST_NAME
    try:
        info = manifest_path.lstat()
    except OSError as exc:
        raise DeployExecutorError(f"release manifest missing in {root}") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_size > MAX_MANIFEST_BYTES:
        raise DeployExecutorError(f"release manifest is unsafe in {root}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise DeployExecutorError(f"release manifest is unreadable in {root}") from exc
    if not isinstance(manifest, dict):
        raise DeployExecutorError("release manifest must be a JSON object")

    if manifest.get("release_id") != expected_release_id:
        raise DeployExecutorError(
            f"release_id mismatch: manifest={manifest.get('release_id')!r} expected={expected_release_id!r}"
        )
    if manifest.get("source_commit") != expected_commit:
        raise DeployExecutorError(
            f"source_commit mismatch: manifest={manifest.get('source_commit')!r} expected={expected_commit!r}"
        )
    raw_files = manifest.get("files")
    if not isinstance(raw_files, list) or not raw_files:
        raise DeployExecutorError("release manifest has no files inventory")
    recorded_inventory: dict[str, str] = {}
    for entry in raw_files:
        if not isinstance(entry, dict):
            raise DeployExecutorError("release manifest file entry is not an object")
        rel = entry.get("path")
        digest = entry.get("sha256")
        if not isinstance(rel, str) or not rel or not isinstance(digest, str) or not _HEX64.fullmatch(digest):
            raise DeployExecutorError("release manifest file entry is incomplete or invalid")
        if rel in recorded_inventory:
            raise DeployExecutorError(f"release manifest has duplicate file entry: {rel}")
        recorded_inventory[rel] = digest

    actual_inventory = _deployed_artifacts_inventory(root, reject_unsafe=True)
    if actual_inventory != recorded_inventory:
        missing = sorted(set(recorded_inventory) - set(actual_inventory))[:5]
        extra = sorted(set(actual_inventory) - set(recorded_inventory))[:5]
        changed = sorted(
            k for k in set(recorded_inventory) & set(actual_inventory)
            if actual_inventory[k] != recorded_inventory[k]
        )[:5]
        raise DeployExecutorError(
            f"release artifact inventory mismatch (missing={missing}, extra={extra}, changed={changed})"
        )
    recomputed = _compute_artifact_digest(actual_inventory, expected_commit)
    if recomputed != manifest.get("artifact_identity") or recomputed != expected_artifact_identity.lower():
        raise DeployExecutorError(
            f"release artifact_identity mismatch: recomputed={recomputed} expected={expected_artifact_identity}"
        )
    return {
        "verified": True,
        "release_id": expected_release_id,
        "source_commit": expected_commit,
        "artifact_identity": recomputed,
        "artifact_count": len(actual_inventory),
        "gateway_wheel_sha256": str(manifest.get("gateway_wheel_sha256") or ""),
        "runaway_guard_wheel_sha256": str(manifest.get("runaway_guard_wheel_sha256") or ""),
    }


def compute_execution_environment_digest(
    venv_dir: Path,
    *,
    expected_final_root: Path,
    allowed_python_prefixes: tuple[str, ...] = ("/usr/bin/", "/usr/local/bin/"),
) -> dict[str, Any]:
    """Compute and validate the full executable environment digest (LOC-R01, LOC-R11).

    Covers interpreter symlink target, console script shebangs bound to the
    final installation path, installed site-packages files & modes, and
    rejects unexpected symlinks or special files inside the venv.
    """
    if venv_dir.is_symlink() or not venv_dir.is_dir():
        raise DeployExecutorError(f"execution environment missing or unsafe: {venv_dir}")
    bin_dir = venv_dir / "bin"
    py_path = bin_dir / "python"
    if not py_path.exists():
        raise DeployExecutorError("venv/bin/python is missing")
    resolved_py = os.path.realpath(py_path)
    if not any(resolved_py.startswith(p) for p in allowed_python_prefixes):
        raise DeployExecutorError(
            f"venv interpreter resolves outside trusted system prefixes: {resolved_py}"
        )
    if not os.path.isfile(resolved_py) or not os.access(resolved_py, os.X_OK):
        raise DeployExecutorError(f"resolved interpreter is not executable: {resolved_py}")

    expected_shebang = f"#!{expected_final_root}/venv/bin/python"
    console_digests: dict[str, str] = {}
    for script_name in ("locus", "locus-dashboard"):
        spath = bin_dir / script_name
        info = spath.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise DeployExecutorError(f"console script {script_name} must be a regular file")
        if not (stat.S_IMODE(info.st_mode) & 0o111):
            raise DeployExecutorError(f"console script {script_name} is not executable")
        first_line = spath.read_text(encoding="utf-8", errors="replace").splitlines()[0].strip()
        if not first_line.startswith(expected_shebang):
            raise DeployExecutorError(
                f"console script {script_name} shebang {first_line!r} is not bound to "
                f"final path {expected_shebang!r} (relocated venv detected)"
            )
        console_digests[script_name] = _sha256_file(spath)

    # Walk site-packages strictly, rejecting symlinks, special files, and unexpected executables.
    site_packages_candidates = list((venv_dir / "lib").glob("python*/site-packages"))
    if not site_packages_candidates:
        raise DeployExecutorError("venv has no site-packages directory")
    sp_root = site_packages_candidates[0]
    sp_inventory: dict[str, str] = {}
    for current, dirs, files in os.walk(sp_root, followlinks=False):
        dirs[:] = sorted(d for d in dirs if d != "__pycache__")
        for dname in dirs:
            dpath = Path(current) / dname
            if dpath.is_symlink():
                raise DeployExecutorError(f"venv site-packages contains symlink dir: {dpath.relative_to(venv_dir)}")
        for fname in sorted(files):
            fpath = Path(current) / fname
            info = fpath.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise DeployExecutorError(f"venv site-packages contains symlink file: {fpath.relative_to(venv_dir)}")
            if not stat.S_ISREG(info.st_mode):
                raise DeployExecutorError(f"venv site-packages contains special file: {fpath.relative_to(venv_dir)}")
            if fpath.suffix in (".pyc", ".pyo"):
                continue
            rel = fpath.relative_to(venv_dir).as_posix()
            sp_inventory[rel] = f"{_sha256_file(fpath)}:{oct(stat.S_IMODE(info.st_mode))}"

    # Reject unexpected symlinks in bin/ (only standard python/python3/python3.X symlinks allowed).
    allowed_bin_symlinks = {"python", "python3"}
    for entry in sorted(bin_dir.iterdir()):
        info = entry.lstat()
        if stat.S_ISLNK(info.st_mode):
            if entry.name in allowed_bin_symlinks or re.fullmatch(r"python3\.\d+", entry.name):
                target = os.path.realpath(entry)
                if target != resolved_py:
                    raise DeployExecutorError(
                        f"venv/bin/{entry.name} symlink target {target} differs from {resolved_py}"
                    )
            else:
                raise DeployExecutorError(f"unexpected symlink in venv/bin: {entry.name}")
        elif not stat.S_ISREG(info.st_mode):
            raise DeployExecutorError(f"special file in venv/bin: {entry.name}")

    digest = hashlib.sha256()
    digest.update(EXECUTION_ENV_ALGORITHM.encode("utf-8"))
    digest.update(b"\0")
    digest.update(resolved_py.encode("utf-8"))
    digest.update(b"\0")
    digest.update(_sha256_file(Path(resolved_py)).encode("ascii"))
    digest.update(b"\0")
    for k in sorted(console_digests):
        digest.update(f"bin/{k}\0{console_digests[k]}\0".encode("utf-8"))
    for k in sorted(sp_inventory):
        digest.update(f"{k}\0{sp_inventory[k]}\0".encode("utf-8"))

    return {
        "algorithm": EXECUTION_ENV_ALGORITHM,
        "interpreter_real_path": resolved_py,
        "interpreter_sha256": _sha256_file(Path(resolved_py)),
        "console_scripts": console_digests,
        "site_packages_file_count": len(sp_inventory),
        "execution_environment_digest": digest.hexdigest(),
    }


def verify_execution_environment(
    release_root: Path,
    *,
    allowed_python_prefixes: tuple[str, ...] = ("/usr/bin/", "/usr/local/bin/"),
) -> dict[str, Any]:
    """Recompute and verify execution_environment.json at the final release path (LOC-R01, R11)."""
    meta_path = release_root / EXECUTION_ENV_NAME
    if meta_path.is_symlink() or not meta_path.is_file():
        raise DeployExecutorError(f"{EXECUTION_ENV_NAME} missing in {release_root}")
    recorded = json.loads(meta_path.read_text(encoding="utf-8"))
    actual = compute_execution_environment_digest(
        release_root / "venv",
        expected_final_root=release_root,
        allowed_python_prefixes=allowed_python_prefixes,
    )
    if actual["execution_environment_digest"] != recorded.get("execution_environment_digest"):
        raise DeployExecutorError(
            "execution environment digest mismatch (dependency or interpreter modified)"
        )
    return actual


def _verify_root_owned_not_writable(root: Path) -> None:
    for current, dirs, files in os.walk(root, followlinks=False):
        cpath = Path(current)
        for entry in [cpath, *(cpath / d for d in dirs), *(cpath / f for f in files)]:
            info = entry.lstat()
            if info.st_uid != 0 or info.st_gid != 0:
                raise DeployExecutorError(f"artifact not owned by root:root: {entry}")
            if not stat.S_ISLNK(info.st_mode) and (stat.S_IMODE(info.st_mode) & 0o022):
                raise DeployExecutorError(f"artifact is group/world writable: {entry}")


def _find_verified_wheels(source_root: Path, gateway_sha: str, guard_sha: str) -> tuple[Path, Path]:
    """Locate and hash-verify the two wheel files inside the staged bundle (LOC-R01)."""
    wheels_dir = source_root / "wheels"
    if wheels_dir.is_symlink() or not wheels_dir.is_dir():
        raise DeployExecutorError(f"staged bundle is missing hash-verified wheels/ directory: {wheels_dir}")
    gw_wheel: Path | None = None
    guard_wheel: Path | None = None
    for item in sorted(wheels_dir.iterdir()):
        info = item.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise DeployExecutorError(f"unsafe entry in wheels/: {item.name}")
        digest = _sha256_file(item)
        if digest == gateway_sha:
            gw_wheel = item
        elif digest == guard_sha:
            guard_wheel = item
    if gw_wheel is None or guard_wheel is None:
        raise DeployExecutorError("hash-pinned gateway or runaway_guard wheel not found in wheels/")
    return gw_wheel, guard_wheel


def _build_final_venv(
    final_dest: Path,
    gw_wheel: Path,
    guard_wheel: Path,
    *,
    system_python: Path = TRUSTED_SYSTEM_PYTHON,
    verify_service_users: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Construct a fresh non-relocated venv at final_dest from hash-verified wheels (LOC-R01, R11)."""
    venv_dir = final_dest / "venv"
    if venv_dir.exists() or venv_dir.is_symlink():
        raise DeployExecutorError(f"refusing to overwrite existing venv at {venv_dir}")
    subprocess.run(
        [str(system_python), "-m", "venv", str(venv_dir)],
        check=True, capture_output=True, text=True, timeout=60,
    )
    venv_py = venv_dir / "bin" / "python"
    subprocess.run(
        [
            str(venv_py), "-m", "pip", "install", "--quiet",
            "--no-index", "--no-deps", "--no-build-isolation",
            "--disable-pip-version-check",
            str(guard_wheel), str(gw_wheel),
        ],
        check=True, capture_output=True, text=True, timeout=120,
    )
    # Harden venv ownership and permissions.
    for current, dirs, files in os.walk(venv_dir, followlinks=False):
        cpath = Path(current)
        for entry in [cpath, *(cpath / d for d in dirs), *(cpath / f for f in files)]:
            info = entry.lstat()
            if os.geteuid() == 0:
                os.chown(entry, 0, 0, follow_symlinks=False)
            if not stat.S_ISLNK(info.st_mode):
                os.chmod(entry, stat.S_IMODE(info.st_mode) & ~0o022)

    env_meta = compute_execution_environment_digest(
        venv_dir, expected_final_root=final_dest
    )
    _write_json_atomic(final_dest / EXECUTION_ENV_NAME, env_meta, mode=0o644)

    # Verify entry points AND stdlib tomllib at the FINAL path under non-root service identities (LOC-R11, LOC-R18-04).
    for svc_user in verify_service_users:
        subprocess.run(
            [
                "runuser", "-u", svc_user, "--",
                "/usr/bin/env", "HOME=/nonexistent", "PYTHONNOUSERSITE=1",
                str(venv_dir / "bin" / "python"), "-c", "import tomllib, gateway",
            ],
            check=True, capture_output=True, text=True, timeout=15,
        )
        for script_name in ("locus", "locus-dashboard"):
            subprocess.run(
                [
                    "runuser", "-u", svc_user, "--",
                    "/usr/bin/env", "HOME=/nonexistent", "PYTHONNOUSERSITE=1",
                    str(venv_dir / "bin" / script_name), "--help",
                ],
                check=True, capture_output=True, text=True, timeout=15,
            )
    return env_meta


def install_or_reuse_application(
    *,
    source_root: Path,
    app_parent: Path,
    release_id: str,
    expected_commit: str,
    expected_artifact_identity: str,
    require_root_ownership: bool = True,
    build_venv: bool = True,
    system_python: Path = TRUSTED_SYSTEM_PYTHON,
    verify_service_users: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Idempotently install or reuse an immutable release with final-path venv (LOC-R01, R03, R11)."""
    dest = app_parent / release_id
    if app_parent.is_dir():
        for leftover in app_parent.glob(f".{release_id}.stage.*"):
            if leftover.is_dir() and not leftover.is_symlink():
                shutil.rmtree(leftover, ignore_errors=True)

    if dest.exists() or dest.is_symlink():
        if dest.is_symlink() or not dest.is_dir():
            raise DeployExecutorError(f"existing destination has unsafe file type: {dest}")
        verified = verify_release_root_independently(
            dest,
            expected_release_id=release_id,
            expected_commit=expected_commit,
            expected_artifact_identity=expected_artifact_identity,
        )
        env_meta = verify_execution_environment(dest) if build_venv else {}
        if require_root_ownership and os.geteuid() == 0:
            _verify_root_owned_not_writable(dest)
        return {
            "action": "reused",
            "destination": str(dest),
            "verification": verified,
            "execution_environment": env_meta,
        }

    # Verify candidate source independently WITHOUT executing its Python.
    src_verified = verify_release_root_independently(
        source_root,
        expected_release_id=release_id,
        expected_commit=expected_commit,
        expected_artifact_identity=expected_artifact_identity,
    )
    gw_wheel = guard_wheel = None
    if build_venv:
        gw_wheel, guard_wheel = _find_verified_wheels(
            source_root,
            src_verified["gateway_wheel_sha256"],
            src_verified["runaway_guard_wheel_sha256"],
        )

    app_parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(prefix=f".{release_id}.stage.", dir=app_parent))
    try:
        # Copy ONLY non-venv candidate assets (NEVER copy user-owned venv!).
        def _ignore(_dir: str, names: list[str]) -> set[str]:
            return {n for n in names if n in ("venv", ".venv", "__pycache__")}

        shutil.copytree(source_root, tmp_dir, symlinks=False, ignore=_ignore, dirs_exist_ok=True)
        for current, dirs, files in os.walk(tmp_dir, followlinks=False):
            cpath = Path(current)
            for entry in [cpath, *(cpath / d for d in dirs), *(cpath / f for f in files)]:
                info = entry.lstat()
                if require_root_ownership and os.geteuid() == 0:
                    os.chown(entry, 0, 0, follow_symlinks=False)
                if not stat.S_ISLNK(info.st_mode):
                    os.chmod(entry, stat.S_IMODE(info.st_mode) & ~0o022)
        verified = verify_release_root_independently(
            tmp_dir,
            expected_release_id=release_id,
            expected_commit=expected_commit,
            expected_artifact_identity=expected_artifact_identity,
        )
        if require_root_ownership and os.geteuid() == 0:
            _verify_root_owned_not_writable(tmp_dir)
        os.rename(tmp_dir, dest)
        tmp_dir = None  # type: ignore[assignment]

        env_meta: dict[str, Any] = {}
        if build_venv and gw_wheel is not None and guard_wheel is not None:
            # Re-verify wheels from inside the root-owned final destination!
            final_gw, final_guard = _find_verified_wheels(
                dest,
                src_verified["gateway_wheel_sha256"],
                src_verified["runaway_guard_wheel_sha256"],
            )
            env_meta = _build_final_venv(
                dest,
                final_gw,
                final_guard,
                system_python=system_python,
                verify_service_users=verify_service_users,
            )
        return {
            "action": "installed",
            "destination": str(dest),
            "verification": verified,
            "execution_environment": env_meta,
        }
    finally:
        if tmp_dir is not None and tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)


def install_or_reuse_file(
    *,
    source: Path,
    destination: Path,
    mode: int,
    owner_uid: int = 0,
    owner_gid: int = 0,
) -> str:
    """Idempotently install or reuse a file, validating bytes AND owner/group/mode (LOC-R13)."""
    if source.is_symlink() or not source.is_file():
        raise DeployExecutorError(f"source file missing or unsafe: {source}")
    expected_bytes = source.read_bytes()
    if destination.exists() or destination.is_symlink():
        info = destination.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise DeployExecutorError(f"existing destination has unsafe type: {destination}")
        if destination.read_bytes() != expected_bytes:
            raise DeployExecutorError(
                f"conflicting file already exists at {destination}; inspect before proceeding"
            )
        actual_mode = stat.S_IMODE(info.st_mode)
        if actual_mode != mode:
            raise DeployExecutorError(
                f"reused file {destination} has mode {oct(actual_mode)}, expected {oct(mode)}"
            )
        if os.geteuid() == 0 and (info.st_uid != owner_uid or info.st_gid != owner_gid):
            raise DeployExecutorError(
                f"reused file {destination} owned by {info.st_uid}:{info.st_gid}, "
                f"expected {owner_uid}:{owner_gid}"
            )
        return "reused"
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-file-", dir=destination.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(tmp_fd, "wb") as handle:
            handle.write(expected_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        if os.geteuid() == 0:
            os.chown(tmp_path, owner_uid, owner_gid, follow_symlinks=False)
        os.rename(tmp_path, destination)
        return "installed"
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def replace_managed_unit(
    *,
    source: Path,
    destination: Path,
    expected_previous_sha256: str | None,
    approved_candidate_sha256: str,
    transaction: Any = None,
    archive_dir: Path = TRUSTED_UNIT_ARCHIVE_DIR,
    mode: int = 0o644,
    owner_uid: int = 0,
    owner_gid: int = 0,
) -> UnitReplacementReceipt:
    """Authorized, digest-pinned replacement for managed systemd unit templates (LOC-R20-02).

    Preserves strict conflict protection on ``install_or_reuse_file()`` for
    immutable artifacts/credentials while enabling safe managed template
    upgrades with previous-template baseline verification, archiving,
    atomic replacement, durable receipt persistence, and interrupted-op
    reconciliation.
    """
    if not approved_candidate_sha256 or not _HEX64.fullmatch(approved_candidate_sha256.lower()):
        raise DeployExecutorError("approved_candidate_sha256 must be a 64-hex SHA-256")
    cand_sha_expected = approved_candidate_sha256.lower()
    if source.is_symlink() or not source.is_file():
        raise DeployExecutorError(f"managed unit candidate source missing or unsafe: {source}")
    cand_bytes = source.read_bytes()
    cand_sha_actual = hashlib.sha256(cand_bytes).hexdigest()
    if cand_sha_actual != cand_sha_expected:
        raise DeployExecutorError(
            f"managed unit candidate {source} sha256 {cand_sha_actual} != approved {cand_sha_expected}"
        )

    tx_id: str | None = None
    if transaction is not None and isinstance(getattr(transaction, "data", None), dict):
        tx_id = str(transaction.data.get("transaction_id") or transaction.data.get("plan_sha256") or "") or None

    now = int(time.time())
    if destination.exists() or destination.is_symlink():
        info = destination.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise DeployExecutorError(f"existing managed unit destination has unsafe type: {destination}")
        prev_bytes = destination.read_bytes()
        prev_sha_actual = hashlib.sha256(prev_bytes).hexdigest()
        if prev_sha_actual == cand_sha_expected:
            actual_mode = stat.S_IMODE(info.st_mode)
            if actual_mode != mode:
                raise DeployExecutorError(
                    f"reused managed unit {destination} has mode {oct(actual_mode)}, expected {oct(mode)}"
                )
            if os.geteuid() == 0 and (info.st_uid != owner_uid or info.st_gid != owner_gid):
                raise DeployExecutorError(
                    f"reused managed unit {destination} owned by {info.st_uid}:{info.st_gid}, "
                    f"expected {owner_uid}:{owner_gid}"
                )
            receipt = UnitReplacementReceipt(
                unit_name=destination.name,
                destination=str(destination),
                action="reused",
                previous_sha256=prev_sha_actual,
                installed_sha256=cand_sha_expected,
                archive_path=None,
                transaction_id=tx_id,
                replaced_unix=now,
            )
            if transaction is not None and hasattr(transaction, "record_unit_replacement"):
                transaction.record_unit_replacement(receipt.to_dict())
            return receipt

        if not expected_previous_sha256 or not _HEX64.fullmatch(expected_previous_sha256.lower()):
            raise DeployExecutorError(
                f"conflicting managed unit at {destination} without approved expected_previous_sha256 baseline"
            )
        if prev_sha_actual != expected_previous_sha256.lower():
            raise DeployExecutorError(
                f"installed managed unit {destination} sha256 {prev_sha_actual} != "
                f"expected baseline {expected_previous_sha256.lower()}; inspect drift before replacing"
            )

        # Archive previous template before replacing so rollback can restore it.
        archive_dir.mkdir(parents=True, exist_ok=True)
        if os.geteuid() == 0:
            os.chmod(archive_dir, 0o700)
        archive_path = archive_dir / f"{destination.name}.{prev_sha_actual[:12]}.prev"
        if not archive_path.exists():
            arch_fd, arch_tmp = tempfile.mkstemp(prefix=".locus-unit-arch-", dir=archive_dir)
            arch_tmp_path = Path(arch_tmp)
            try:
                with os.fdopen(arch_fd, "wb") as handle:
                    handle.write(prev_bytes)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.chmod(arch_tmp_path, 0o600)
                if os.geteuid() == 0:
                    os.chown(arch_tmp_path, 0, 0, follow_symlinks=False)
                os.replace(arch_tmp_path, archive_path)
            except Exception:
                arch_tmp_path.unlink(missing_ok=True)
                raise

        if transaction is not None and hasattr(transaction, "record_pending_unit_replacement"):
            transaction.record_pending_unit_replacement({
                "unit_name": destination.name,
                "destination": str(destination),
                "expected_previous_sha256": prev_sha_actual,
                "approved_candidate_sha256": cand_sha_expected,
                "archive_path": str(archive_path),
            })

        tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-unit-", dir=destination.parent)
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(tmp_fd, "wb") as handle:
                handle.write(cand_bytes)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(tmp_path, mode)
            if os.geteuid() == 0:
                os.chown(tmp_path, owner_uid, owner_gid, follow_symlinks=False)
            os.replace(tmp_path, destination)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

        receipt = UnitReplacementReceipt(
            unit_name=destination.name,
            destination=str(destination),
            action="replaced",
            previous_sha256=prev_sha_actual,
            installed_sha256=cand_sha_expected,
            archive_path=str(archive_path),
            transaction_id=tx_id,
            replaced_unix=now,
        )
        if transaction is not None and hasattr(transaction, "record_unit_replacement"):
            transaction.record_unit_replacement(receipt.to_dict())
        return receipt

    # Destination does not yet exist: install atomically.
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-unit-", dir=destination.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(tmp_fd, "wb") as handle:
            handle.write(cand_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        if os.geteuid() == 0:
            os.chown(tmp_path, owner_uid, owner_gid, follow_symlinks=False)
        os.replace(tmp_path, destination)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise

    receipt = UnitReplacementReceipt(
        unit_name=destination.name,
        destination=str(destination),
        action="installed",
        previous_sha256=None,
        installed_sha256=cand_sha_expected,
        archive_path=None,
        transaction_id=tx_id,
        replaced_unix=now,
    )
    if transaction is not None and hasattr(transaction, "record_unit_replacement"):
        transaction.record_unit_replacement(receipt.to_dict())
    return receipt


def restore_managed_unit_from_receipt(
    receipt: Mapping[str, Any],
    *,
    mode: int = 0o644,
    owner_uid: int = 0,
    owner_gid: int = 0,
) -> UnitReplacementReceipt:
    """Restore a previously archived managed systemd unit during rollback (LOC-R20-02)."""
    dest = Path(str(receipt["destination"]))
    archive_raw = receipt.get("archive_path")
    prev_sha = str(receipt.get("previous_sha256") or "").lower()
    if not archive_raw or not _HEX64.fullmatch(prev_sha):
        raise DeployExecutorError(f"cannot restore managed unit {dest}: missing archive_path or previous_sha256")
    archive_path = Path(str(archive_raw))
    if archive_path.is_symlink() or not archive_path.is_file():
        raise DeployExecutorError(f"archived previous unit missing or unsafe: {archive_path}")
    prev_bytes = archive_path.read_bytes()
    actual_sha = hashlib.sha256(prev_bytes).hexdigest()
    if actual_sha != prev_sha:
        raise DeployExecutorError(
            f"archived unit {archive_path} sha256 {actual_sha} != expected previous {prev_sha}"
        )
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-unit-restore-", dir=dest.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(tmp_fd, "wb") as handle:
            handle.write(prev_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        if os.geteuid() == 0:
            os.chown(tmp_path, owner_uid, owner_gid, follow_symlinks=False)
        os.replace(tmp_path, dest)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return UnitReplacementReceipt(
        unit_name=dest.name,
        destination=str(dest),
        action="restored",
        previous_sha256=str(receipt.get("installed_sha256") or "") or None,
        installed_sha256=prev_sha,
        archive_path=str(archive_path),
        transaction_id=str(receipt.get("transaction_id") or "") or None,
        replaced_unix=int(time.time()),
    )


def verify_system_credential_inventory(
    configured_routes: list[str],
    *,
    cred_dir: Path = TRUSTED_CRED_DIR,
    require_root_owned: bool = True,
) -> dict[str, str]:
    """Verify required provider credentials exist in the canonical system credential inventory (LOC-R20-14).

    Used by system-service upgrades so legacy user-home credentials are never
    implicitly re-imported.
    """
    if not configured_routes:
        raise DeployExecutorError("configured_routes must be non-empty when verifying system credentials")
    verified: dict[str, str] = {}
    for route in sorted(set(configured_routes)):
        cred_name = TRUSTED_PROVIDER_CREDENTIALS.get(route)
        if cred_name is None:
            raise DeployExecutorError(f"route {route!r} not in trusted credential registry")
        cred_path = cred_dir / cred_name
        try:
            info = cred_path.lstat()
        except OSError as exc:
            raise DeployExecutorError(
                f"required system provider credential missing at {cred_path} for route {route!r}"
            ) from exc
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise DeployExecutorError(f"system provider credential has unsafe type: {cred_path}")
        actual_mode = stat.S_IMODE(info.st_mode)
        if actual_mode & 0o077:
            raise DeployExecutorError(
                f"system provider credential {cred_path} has overly permissive mode {oct(actual_mode)}"
            )
        if require_root_owned and os.geteuid() == 0 and (info.st_uid != 0 or info.st_gid != 0):
            raise DeployExecutorError(
                f"system provider credential {cred_path} owned by {info.st_uid}:{info.st_gid}, expected 0:0"
            )
        if info.st_size <= 0:
            raise DeployExecutorError(f"system provider credential {cred_path} is empty")
        verified[cred_name] = "verified_system_inventory"
    return verified


def provision_human_operator_access(
    *,
    operator_user: str,
    installed_app: Path,
    operator_group: str = "locus-operators",
    tmpfiles_dest: Path = TRUSTED_TMPFILES_DIR / "locus-operator.conf",
    operator_socket_dir: Path = TRUSTED_OPERATOR_SOCKET_DIR,
    gateway_unit_path: Path | None = None,
    run_checked_fn: Callable[[list[str]], str] | None = None,
    ensure_group_fn: Callable[[str], str] | None = None,
    ensure_dir_fn: Callable[..., str] | None = None,
    check_user_in_group_fn: Callable[[str, str], bool] | None = None,
    process_groups: set[int] | None = None,
    group_gid: int | None = None,
    verify_access_fn: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Provision human-operator group, tmpfiles, and runtime socket dir idempotently (LOC-R20-12, LOC-R23)."""
    runner = run_checked_fn or _run_checked
    group_ensurer = ensure_group_fn or _ensure_group
    dir_ensurer = ensure_dir_fn or _ensure_directory

    group_action = group_ensurer(operator_group)

    resolved_gid = group_gid
    if resolved_gid is None:
        try:
            resolved_gid = grp.getgrnam(operator_group).gr_gid
        except KeyError:
            resolved_gid = None

    def _default_in_group(user: str, group: str) -> bool:
        try:
            g = grp.getgrnam(group)
            u = pwd.getpwnam(user)
            return u.pw_gid == g.gr_gid or user in g.gr_mem
        except KeyError:
            return False

    in_group_checker = check_user_in_group_fn or _default_in_group
    was_member = in_group_checker(operator_user, operator_group)
    membership_added = False
    if not was_member:
        runner(["usermod", "-aG", operator_group, operator_user])
        membership_added = True

    tmpfiles_src = installed_app / "ops" / "systemd" / "locus-operator.tmpfiles.conf"
    if not tmpfiles_src.is_file() or tmpfiles_src.is_symlink():
        raise DeployExecutorError(f"missing operator tmpfiles config in release: {tmpfiles_src}")
    tmpfiles_action = replace_managed_unit(
        source=tmpfiles_src,
        destination=tmpfiles_dest,
        expected_previous_sha256=(
            _sha256_file(tmpfiles_dest) if tmpfiles_dest.is_file() and not tmpfiles_dest.is_symlink() else None
        ),
        approved_candidate_sha256=_sha256_file(tmpfiles_src),
        mode=0o644,
    ).action

    dir_action = dir_ensurer(
        operator_socket_dir,
        user="locus-gateway",
        group=operator_group,
        mode=0o2750,
    )

    # Verify candidate systemd sandbox permits access to the operator socket directory.
    unit_file = gateway_unit_path or (installed_app / "ops" / "systemd" / "locus-gateway@.service")
    if not unit_file.is_file() or unit_file.is_symlink():
        raise DeployExecutorError(f"gateway unit template missing for sandbox verification: {unit_file}")
    unit_text = unit_file.read_text(encoding="utf-8")
    sandbox_permits_operator_dir = (
        (str(operator_socket_dir) in unit_text or str(TRUSTED_OPERATOR_SOCKET_DIR) in unit_text)
        and "ReadWritePaths=" in unit_text
    )
    if not sandbox_permits_operator_dir:
        raise DeployExecutorError(
            f"gateway unit template {unit_file} ReadWritePaths does not permit {operator_socket_dir}"
        )

    # LOC-R23: Distinguish account authorization from running-process supplementary groups.
    membership_outcome = (
        "OPERATOR_MEMBERSHIP_ADDED" if membership_added else "OPERATOR_ALREADY_AUTHORIZED"
    )
    session_has_group: bool | None = None
    if process_groups is not None and resolved_gid is not None:
        session_has_group = resolved_gid in process_groups

    login_refresh_required = bool(membership_added or (session_has_group is False))
    access_verified = False
    if not login_refresh_required:
        if verify_access_fn is not None:
            access_verified = bool(verify_access_fn())
        elif session_has_group is True:
            access_verified = True

    if access_verified:
        operator_access_outcome = "OPERATOR_ACCESS_VERIFIED"
    elif login_refresh_required:
        operator_access_outcome = "LOGIN_SESSION_REFRESH_REQUIRED"
    else:
        operator_access_outcome = "OPERATOR_ALREADY_AUTHORIZED"

    if membership_added:
        login_note = (
            f"User {operator_user} was newly added to group {operator_group}. "
            "Log out and back in once so new terminals inherit the group permanently "
            "(new terminal windows opened from an existing desktop session can inherit stale credentials; "
            f"for the current shell only, run 'newgrp {operator_group}')."
        )
    elif session_has_group is False:
        login_note = (
            f"User {operator_user} is already authorized in group {operator_group}, "
            "but the current process session lacks that supplementary group. "
            "Log out and back in once to refresh session credentials permanently "
            f"(for the current shell only, run 'newgrp {operator_group}')."
        )
    else:
        login_note = f"User {operator_user} is already authorized in group {operator_group}."

    return {
        "provisioned": True,
        "operator_user": operator_user,
        "operator_group": operator_group,
        "operator_group_gid": resolved_gid,
        "group_action": group_action,
        "group_membership_added": membership_added,
        "membership_outcome": membership_outcome,
        "operator_access_outcome": operator_access_outcome,
        "session_has_group": session_has_group,
        "tmpfiles_path": str(tmpfiles_dest),
        "tmpfiles_action": tmpfiles_action,
        "operator_socket_dir": str(operator_socket_dir),
        "operator_socket_dir_mode": "0o2750",
        "operator_socket_dir_action": dir_action,
        "sandbox_permits_operator_dir": sandbox_permits_operator_dir,
        "login_session_refresh_required": login_refresh_required,
        "login_session_note": login_note,
    }


def verify_plan_integrity(plan_path: Path, expected_plan_sha256: str) -> dict[str, Any]:
    """Strict, phase-specific plan validation with mandatory SHA-256 pinning (LOC-R02, LOC-R20-01/03)."""
    if not expected_plan_sha256 or not _HEX64.fullmatch(expected_plan_sha256.lower()):
        raise DeployExecutorError("--expect-plan-sha256 is mandatory and must be a 64-hex SHA-256")
    if plan_path.is_symlink() or not plan_path.is_file():
        raise DeployExecutorError(f"plan file missing or unsafe: {plan_path}")
    raw = plan_path.read_bytes()
    actual_sha = hashlib.sha256(raw).hexdigest()
    if actual_sha != expected_plan_sha256.lower():
        raise DeployExecutorError(
            f"plan sha256 mismatch: actual={actual_sha} expected={expected_plan_sha256}"
        )
    try:
        plan = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise DeployExecutorError("plan file is not valid JSON") from exc
    if not isinstance(plan, dict) or plan.get("schema") != PLAN_SCHEMA:
        raise DeployExecutorError(f"unsupported deployment plan schema (expected {PLAN_SCHEMA})")
    phase = plan.get("phase")
    if phase == "qualification":
        unknown = set(plan) - (QUALIFICATION_PLAN_KEYS | QUALIFICATION_PLAN_OPTIONAL_KEYS)
        missing = QUALIFICATION_PLAN_KEYS - set(plan)
    elif phase == "cutover":
        unknown = set(plan) - (CUTOVER_PLAN_KEYS | CUTOVER_PLAN_OPTIONAL_KEYS)
        missing = CUTOVER_PLAN_KEYS - set(plan)
    elif phase == "upgrade":
        unknown = set(plan) - (UPGRADE_PLAN_KEYS | UPGRADE_PLAN_OPTIONAL_KEYS)
        missing = UPGRADE_PLAN_KEYS - set(plan)
    elif phase == "cli_upgrade":
        unknown = set(plan) - (CLI_UPGRADE_PLAN_KEYS | CLI_UPGRADE_PLAN_OPTIONAL_KEYS)
        missing = CLI_UPGRADE_PLAN_KEYS - set(plan)
    elif phase == "authority_upgrade":
        raise DeployExecutorError(
            "phase 'authority_upgrade' is planning-only and not executable via locus-deploy apply (LOC-R20-03)"
        )
    else:
        raise DeployExecutorError(f"unsupported deployment phase: {phase!r}")
    if unknown:
        raise DeployExecutorError(f"plan contains unknown fields: {sorted(unknown)}")
    if missing:
        raise DeployExecutorError(f"plan missing required fields: {sorted(missing)}")

    if not isinstance(plan.get("operator_user"), str) or not _SAFE_USER.fullmatch(plan["operator_user"]):
        raise DeployExecutorError("plan operator_user is invalid")
    if not isinstance(plan.get("release_id"), str) or not _SAFE_RELEASE_ID.fullmatch(plan["release_id"]):
        raise DeployExecutorError("plan release_id is invalid")
    if not isinstance(plan.get("source_commit"), str) or not _HEX40.fullmatch(plan["source_commit"].lower()):
        raise DeployExecutorError("plan source_commit is invalid")
    if not isinstance(plan.get("artifact_identity"), str) or not _HEX64.fullmatch(plan["artifact_identity"].lower()):
        raise DeployExecutorError("plan artifact_identity is invalid")
    if not isinstance(plan.get("staged_source"), str) or not os.path.isabs(plan["staged_source"]):
        raise DeployExecutorError("plan staged_source must be an absolute path")

    # LOC-R35-03 (follow-up): every executable plan MUST pin a valid
    # 64-hex reviewed-executor digest. The running executor's identity is
    # asserted against this pin at dispatch time (apply/resume).
    if phase in {"qualification", "cutover", "upgrade", "cli_upgrade"}:
        pinned_exec = plan.get("executor_digest")
        if not isinstance(pinned_exec, str) or not _HEX64.fullmatch(pinned_exec.lower()):
            raise DeployExecutorError(
                f"{phase} plan must pin a valid 64-hex executor_digest "
                "(LOC-R35-03): a plan without a reviewed-executor identity "
                "is not executable"
            )

    if phase in {"cutover", "upgrade"}:
        # LOC-R20-01: Enforce identical non-empty route & credential mapping validation for both cutover and upgrade.
        routes = plan.get("configured_routes")
        if not isinstance(routes, list) or not routes:
            raise DeployExecutorError(f"{phase} plan must declare non-empty configured_routes")
        for r in routes:
            if not isinstance(r, str) or r not in TRUSTED_PROVIDER_CREDENTIALS:
                raise DeployExecutorError(f"{phase} plan route not in trusted credential registry: {r!r}")
        prod_env = plan.get("production_env")
        if not isinstance(prod_env, dict):
            raise DeployExecutorError(f"{phase} plan production_env must be an object")
        for k, v in prod_env.items():
            if k not in ALLOWED_PRODUCTION_ENV_KEYS:
                raise DeployExecutorError(f"{phase} plan production_env contains disallowed key: {k!r}")
            if not isinstance(v, str) or not _SAFE_ENV_VAL.fullmatch(v):
                raise DeployExecutorError(f"{phase} plan production_env value invalid for {k!r}")

    if phase == "cutover":
        inv = plan.get("state_inventory")
        if not isinstance(inv, list) or not inv:
            raise DeployExecutorError("cutover plan state_inventory must be non-empty (LOC-R10)")
        if not isinstance(plan.get("legacy_journal_sha256"), str) or not _HEX64.fullmatch(plan["legacy_journal_sha256"].lower()):
            raise DeployExecutorError("cutover plan legacy_journal_sha256 is invalid")

    if phase == "upgrade":
        prev_rel = plan.get("previous_release_id")
        if not isinstance(prev_rel, str) or not _SAFE_RELEASE_ID.fullmatch(prev_rel):
            raise DeployExecutorError("upgrade plan previous_release_id is invalid")
        if prev_rel == plan["release_id"]:
            raise DeployExecutorError("upgrade plan release_id must differ from previous_release_id")
        if plan.get("requires_legacy_state_migration") is not False:
            raise DeployExecutorError("upgrade plan must not request legacy state migration")
        if plan.get("requires_legacy_reconciliation") is not False:
            raise DeployExecutorError("upgrade plan must not request legacy reconciliation")

    plan["_plan_sha256"] = actual_sha
    return plan


def render_typed_credentials_dropin(configured_routes: list[str]) -> str:
    """Render 10-provider-credentials.conf inside the executor from trusted constants (LOC-R02)."""
    lines = ["# Generated by locus-deploy from verified routes (LOC-D14, LOC-R02).", "[Service]"]
    seen: set[str] = set()
    for route in sorted(set(configured_routes)):
        cred = TRUSTED_PROVIDER_CREDENTIALS.get(route)
        if cred is None:
            raise DeployExecutorError(f"route {route!r} not in trusted credential registry")
        if cred not in seen:
            lines.append(f"LoadCredential={cred}:{TRUSTED_CRED_DIR / cred}")
            seen.add(cred)
    return "\n".join(lines) + "\n"


def render_typed_production_env_dropin(production_env: Mapping[str, str]) -> str:
    """Render 20-production-env.conf inside the executor from validated keys (LOC-R02, R12)."""
    lines = ["# Generated by locus-deploy from validated production env (LOC-R02, R12).", "[Service]"]
    for k in sorted(production_env):
        if k not in ALLOWED_PRODUCTION_ENV_KEYS:
            raise DeployExecutorError(f"disallowed production env key: {k!r}")
        v = str(production_env[k])
        if not _SAFE_ENV_VAL.fullmatch(v):
            raise DeployExecutorError(f"unsafe production env value for {k!r}")
        if any(ch in v for ch in (" ", "{", "}", '"', "\\")):
            escaped = v.replace("\\", "\\\\").replace('"', '\\"')
            lines.append(f'Environment="{k}={escaped}"')
        else:
            lines.append(f"Environment={k}={v}")
    return "\n".join(lines) + "\n"


@dataclass(frozen=True)
class ControlExecutionProfile:
    """Typed, explicit operator-control execution profile (LOC-R18-07)."""

    service_user: str
    application_root: Path
    state_directory: Path
    control_socket: Path
    expected_release_id: str


def verify_candidate_policy_binding(
    *,
    approved_plan: Mapping[str, Any],
    candidate_readiness: Mapping[str, Any],
    candidate_status: Mapping[str, Any],
    authority_observation: Mapping[str, Any],
    broker_observation: Mapping[str, Any],
    allow_draining: bool = False,
) -> dict[str, Any]:
    """Establish 3-way policy agreement AND approved-policy binding (LOC-R18-01, LOC-R19-06).

    Explicitly distinguishes:
    - ``POLICY_AGREEMENT_VERIFIED``: independent 3-way agreement across running
      gateway, worker authority, and broker with zero fallback copying.
    - ``APPROVED_POLICY_BINDING_VERIFIED``: the agreed policy is bound to the
      approved plan's effective configuration, durable overrides/adaptive
      layers, and matching gateway publication generation.
    """
    go_auth = candidate_readiness.get("go_authority")
    if not isinstance(go_auth, Mapping):
        raise DeployExecutorError("candidate readiness missing go_authority section")
    if go_auth.get("mode") != "go" or go_auth.get("serving") is not True:
        raise DeployExecutorError("candidate is not serving in Go capacity mode")
    if go_auth.get("available") is not True:
        raise DeployExecutorError("candidate Go authority is unavailable")
    if go_auth.get("recovery_pending") is not False:
        raise DeployExecutorError("candidate Go authority is recovery_pending")
    if go_auth.get("blocking") is not False:
        reasons = [str(r) for r in (go_auth.get("reasons") or []) if str(r)]
        only_draining = (
            allow_draining
            and go_auth.get("draining") is True
            and set(reasons) == {"go_authority_draining"}
        )
        if not only_draining:
            raise DeployExecutorError(
                f"candidate Go authority is blocking (reasons={reasons!r})"
            )
    if not allow_draining and go_auth.get("draining") is not False:
        raise DeployExecutorError("candidate Go authority is draining")

    gw_inst = str(go_auth.get("authority_instance_id") or "").strip()
    gw_epoch = go_auth.get("authority_epoch")
    gw_rev = go_auth.get("policy_revision")
    gw_fp = str(go_auth.get("policy_fingerprint") or "").lower()

    wk_inst = str(authority_observation.get("authority_instance_id") or "").strip()
    wk_epoch = authority_observation.get("epoch")
    wk_rev = authority_observation.get("policy_revision")
    wk_fp = str(authority_observation.get("policy_fingerprint") or "").lower()

    # LOC-R19-06: Reject missing broker identity fields rather than copying worker values!
    br_detail = (
        broker_observation.get("detail")
        if isinstance(broker_observation.get("detail"), Mapping)
        else broker_observation
    )
    if not isinstance(br_detail, Mapping):
        raise DeployExecutorError("broker observation is missing or malformed")
    br_inst_raw = br_detail.get("authority_instance_id")
    if br_inst_raw is None:
        br_inst_raw = br_detail.get("instance_id")
    if not isinstance(br_inst_raw, str) or not br_inst_raw.strip():
        raise DeployExecutorError("broker observation missing independent authority_instance_id")
    br_inst = br_inst_raw.strip()

    if "epoch" in br_detail:
        br_epoch = br_detail.get("epoch")
    elif "authority_epoch" in br_detail:
        br_epoch = br_detail.get("authority_epoch")
    else:
        raise DeployExecutorError("broker observation missing independent authority_epoch")
    br_rev = br_detail.get("policy_revision")
    br_fp = str(br_detail.get("policy_fingerprint") or "").lower()

    if not gw_inst or gw_inst != wk_inst or gw_inst != br_inst:
        raise DeployExecutorError(
            f"authority_instance_id mismatch: gateway={gw_inst!r} worker={wk_inst!r} broker={br_inst!r}"
        )
    if type(gw_epoch) is not int or gw_epoch <= 0 or gw_epoch != wk_epoch or gw_epoch != br_epoch:
        raise DeployExecutorError(
            f"authority_epoch mismatch: gateway={gw_epoch!r} worker={wk_epoch!r} broker={br_epoch!r}"
        )
    if type(gw_rev) is not int or gw_rev <= 0 or gw_rev != wk_rev or gw_rev != br_rev:
        raise DeployExecutorError(
            f"policy_revision mismatch: gateway={gw_rev!r} worker={wk_rev!r} broker={br_rev!r}"
        )
    if not _HEX64.fullmatch(gw_fp) or gw_fp != wk_fp or gw_fp != br_fp:
        raise DeployExecutorError(
            f"policy_fingerprint mismatch: gateway={gw_fp!r} worker={wk_fp!r} broker={br_fp!r}"
        )

    policy_agreement_verified = True

    # LOC-R19-06: Compare gateway publication receipt generation with running generation.
    pub = candidate_readiness.get("runtime_publication") or {}
    if pub and pub.get("ready") is not True:
        raise DeployExecutorError(f"candidate runtime publication incomplete: {pub}")
    status_pub = candidate_status.get("runtime_publication")
    status_pub_gen = status_pub.get("generation") if isinstance(status_pub, Mapping) else None
    status_rt_gen = candidate_status.get("runtime_generation")
    if type(status_rt_gen) is not int or status_rt_gen < 1:
        status_rt_gen = status_pub_gen
    if type(status_rt_gen) is not int or status_rt_gen < 1:
        cfg_gen = candidate_status.get("generation")
        status_rt_gen = cfg_gen if (type(cfg_gen) is int and cfg_gen >= 1) else None
    pub_gen = pub.get("generation") if isinstance(pub, Mapping) else None
    if type(status_rt_gen) is int and type(pub_gen) is int and status_rt_gen != pub_gen:
        raise DeployExecutorError(
            f"gateway publication generation mismatch: publication={pub_gen} running={status_rt_gen}"
        )
    gen = status_rt_gen if type(status_rt_gen) is int else pub_gen
    if type(gen) is not int or gen < 1:
        raise DeployExecutorError(f"invalid candidate runtime generation: {gen!r}")

    # Check gateway's own Go publication receipt if present in status.
    cap_auth = candidate_status.get("capacity_authority")
    go_section = cap_auth.get("go") if isinstance(cap_auth, Mapping) else None
    go_receipt = go_section.get("receipt") if isinstance(go_section, Mapping) else None
    if isinstance(go_receipt, Mapping):
        rec_gen = go_receipt.get("generation")
        if type(rec_gen) is int and rec_gen != gen:
            raise DeployExecutorError(
                f"gateway Go publication receipt generation {rec_gen} != running generation {gen}"
            )
        rec_fp = str(go_receipt.get("policy_fingerprint") or "").lower()
        if rec_fp and rec_fp != gw_fp:
            raise DeployExecutorError(
                f"gateway Go publication receipt fingerprint {rec_fp!r} != live {gw_fp!r}"
            )

    # Validate durable overrides / adaptive-policy layers when reported.
    if isinstance(go_section, Mapping) and "target_overrides" in go_section:
        overrides = go_section.get("target_overrides")
        if overrides is not None and not isinstance(overrides, (list, dict)):
            raise DeployExecutorError("malformed target_overrides layer in candidate status")

    # Bind expected capacity-policy semantics to the approved plan (LOC-R20-08: fail closed when approval evidence is absent!).
    if not isinstance(approved_plan, Mapping):
        raise DeployExecutorError("approved_plan is required for approved-policy binding")

    affirmative_checks: list[str] = []
    physical_concurrency_checks: list[str] = []
    accounting_mode_checks: list[str] = []

    expected_fp = str(approved_plan.get("expected_policy_fingerprint") or "").strip().lower()
    if expected_fp:
        if not _HEX64.fullmatch(expected_fp):
            raise DeployExecutorError("approved_plan expected_policy_fingerprint is malformed")
        if gw_fp != expected_fp:
            raise DeployExecutorError(
                f"published policy_fingerprint {gw_fp!r} != approved {expected_fp!r}"
            )
        affirmative_checks.append("expected_policy_fingerprint")
        physical_concurrency_checks.append("expected_policy_fingerprint")

    expected_policy = approved_plan.get("expected_capacity_policy")
    if isinstance(expected_policy, Mapping) and expected_policy:
        observed_policy = (
            candidate_status.get("capacity_policy")
            or (go_receipt.get("policy") if isinstance(go_receipt, Mapping) else None)
            or authority_observation.get("policy")
        )
        if not isinstance(observed_policy, Mapping):
            acct_sec = candidate_status.get("accounting")
            if isinstance(acct_sec, Mapping) and acct_sec.get("available") is True:
                observed_policy = {
                    "budget_mode": str(acct_sec.get("budget_mode") or ""),
                    "accounting_mode": str(acct_sec.get("accounting_mode") or ""),
                }
        if not isinstance(observed_policy, Mapping):
            raise DeployExecutorError(
                "approved_plan specifies expected_capacity_policy but candidate did not report policy semantics"
            )
        # Check optional approved fingerprint embedded in expected_capacity_policy.
        emb_fp = str(expected_policy.get("approved_policy_fingerprint") or "").strip().lower()
        if emb_fp:
            if not _HEX64.fullmatch(emb_fp):
                raise DeployExecutorError("expected_capacity_policy approved_policy_fingerprint is malformed")
            if gw_fp != emb_fp:
                raise DeployExecutorError(
                    f"published policy_fingerprint {gw_fp!r} != approved {emb_fp!r}"
                )
            affirmative_checks.append("expected_capacity_policy.approved_policy_fingerprint")
            physical_concurrency_checks.append("expected_capacity_policy.approved_policy_fingerprint")

        # Validate adaptive bounds where limits may legitimately evolve within permitted bounds.
        adaptive_bounds = expected_policy.get("adaptive_bounds")
        if isinstance(adaptive_bounds, Mapping) and adaptive_bounds:
            obs_adaptive = observed_policy.get("adaptive_limits") or candidate_status.get("effective_capacity_limits") or {}
            if not isinstance(obs_adaptive, Mapping):
                raise DeployExecutorError("approved adaptive_bounds declared but candidate did not report adaptive limits")
            for k, bounds in adaptive_bounds.items():
                if not isinstance(bounds, Mapping):
                    continue
                if k not in obs_adaptive:
                    raise DeployExecutorError(f"missing observed adaptive limit for {k!r}")
                val = obs_adaptive[k]
                if "min" in bounds and val < bounds["min"]:
                    raise DeployExecutorError(f"adaptive limit {k}={val} below approved min {bounds['min']}")
                if "max" in bounds and val > bounds["max"]:
                    raise DeployExecutorError(f"adaptive limit {k}={val} above approved max {bounds['max']}")
            affirmative_checks.append("expected_capacity_policy.adaptive_bounds")
            physical_concurrency_checks.append("expected_capacity_policy.adaptive_bounds")

        # Compare remaining concrete expected_capacity_policy keys.
        skip_meta = {"schema_version", "policy_spec_sha256", "approved_policy_fingerprint", "adaptive_bounds"}
        checked_limits = 0
        checked_other = 0
        for key, expected_val in expected_policy.items():
            if key in skip_meta:
                continue
            if key == "limits" and isinstance(expected_val, Mapping):
                if not expected_val:
                    continue
                obs_limits = (
                    observed_policy.get("limits")
                    if isinstance(observed_policy.get("limits"), Mapping)
                    else candidate_status.get("effective_capacity_limits")
                )
                if not isinstance(obs_limits, Mapping):
                    raise DeployExecutorError("approved capacity policy limits declared but candidate did not report limits")
                for lk, lv in expected_val.items():
                    if obs_limits.get(lk) != lv:
                        raise DeployExecutorError(
                            f"approved capacity limit mismatch for {lk!r}: "
                            f"observed={obs_limits.get(lk)!r} expected={lv!r}"
                        )
                    checked_limits += 1
            else:
                if observed_policy.get(key) != expected_val:
                    raise DeployExecutorError(
                        f"approved capacity policy mismatch for {key!r}: "
                        f"observed={observed_policy.get(key)!r} expected={expected_val!r}"
                    )
                if key in {"budget_mode", "accounting_mode"}:
                    accounting_mode_checks.append(key)
                else:
                    checked_other += 1
        if checked_limits > 0:
            affirmative_checks.append("expected_capacity_policy.limits")
            physical_concurrency_checks.append("expected_capacity_policy.limits")
        if checked_other > 0:
            affirmative_checks.append("expected_capacity_policy")
            physical_concurrency_checks.append("expected_capacity_policy")
        if accounting_mode_checks:
            affirmative_checks.append("accounting_budget_modes")

    approved_env = approved_plan.get("production_env")
    if isinstance(approved_env, Mapping):
        env_to_limit_key = {
            "LOCUS_MAX_CONCURRENT_GLOBAL": "max_concurrent_global",
            "LOCUS_MAX_CONCURRENT_PER_CLIENT": "max_concurrent_per_client",
            "LOCUS_MAX_CONCURRENT_PER_MODEL": "max_concurrent_per_model",
            "LOCUS_MAX_QUEUE_SIZE": "max_queue_size",
            "LOCUS_MAX_QUEUED_PER_CLIENT": "max_queued_per_client",
        }
        declared_env_limits = [k for k in env_to_limit_key if k in approved_env]
        if declared_env_limits:
            observed_limits = candidate_status.get("effective_capacity_limits")
            if not isinstance(observed_limits, Mapping):
                raise DeployExecutorError(
                    "approved_plan production_env declares capacity limits but candidate did not report effective_capacity_limits"
                )
            for env_key in declared_env_limits:
                limit_key = env_to_limit_key[env_key]
                if limit_key not in observed_limits:
                    raise DeployExecutorError(
                        f"candidate effective_capacity_limits missing approved limit {limit_key!r}"
                    )
                try:
                    exp_int = int(approved_env[env_key])
                except (TypeError, ValueError) as exc:
                    raise DeployExecutorError(
                        f"approved_plan {env_key} is not an integer"
                    ) from exc
                if observed_limits.get(limit_key) != exp_int:
                    raise DeployExecutorError(
                        f"approved policy limit mismatch for {env_key}: "
                        f"observed={observed_limits.get(limit_key)!r} expected={exp_int!r}"
                    )
            affirmative_checks.append("production_env_limits")
            physical_concurrency_checks.append("production_env_limits")

    if not affirmative_checks:
        raise DeployExecutorError(
            "approved capacity-policy evidence is missing: approved_plan must supply "
            "expected_policy_fingerprint, expected_capacity_policy, or approved production_env limits (LOC-R20-08)"
        )
    if not physical_concurrency_checks:
        raise DeployExecutorError(
            "approved physical concurrency policy coverage is missing: accounting/budget mode "
            "agreement alone cannot verify concurrency limits or policy fingerprint (LOC-R21-07)"
        )

    approved_policy_binding_verified = True

    return {
        "verified": True,
        "POLICY_AGREEMENT_VERIFIED": policy_agreement_verified,
        "APPROVED_POLICY_BINDING_VERIFIED": approved_policy_binding_verified,
        "affirmative_policy_checks": affirmative_checks,
        "policy_coverage": {
            "physical_concurrency_verified": True,
            "physical_concurrency_checks": physical_concurrency_checks,
            "accounting_mode_verified": bool(accounting_mode_checks),
            "accounting_mode_checks": accounting_mode_checks,
        },
        "authority_instance_id": gw_inst,
        "authority_epoch": gw_epoch,
        "policy_revision": gw_rev,
        "policy_fingerprint": gw_fp,
        "runtime_generation": gen,
        "three_way_agreement": True,
    }


def check_paused_candidate_readiness(
    status_payload: Mapping[str, Any],
    readiness_payload: Mapping[str, Any],
    *,
    approved_plan: Mapping[str, Any],
    authority_observation: Mapping[str, Any],
    broker_observation: Mapping[str, Any],
) -> dict[str, Any]:
    """Paused-candidate readiness predicate: structurally healthy, 3-way policy bound, intentionally fenced (LOC-R18-05)."""
    if status_payload.get("draining") is not True:
        raise DeployExecutorError("paused candidate is not admission-fenced (draining != True)")
    policy_binding = verify_candidate_policy_binding(
        approved_plan=approved_plan,
        candidate_readiness=readiness_payload,
        candidate_status=status_payload,
        authority_observation=authority_observation,
        broker_observation=broker_observation,
        allow_draining=True,
    )
    return {
        "paused_ready": True,
        "draining": True,
        "policy_binding": policy_binding,
    }


def check_canonical_readiness_predicate(
    http_status: int,
    payload: Mapping[str, Any],
    *,
    expected_authority: Mapping[str, Any],
) -> dict[str, Any]:
    """Canonical production serving readiness predicate (LOC-R06, LOC-R18-05)."""
    if http_status != 200:
        raise DeployExecutorError(f"readiness HTTP status is {http_status}, expected 200")
    adm = payload.get("admission")
    go_auth = payload.get("go_authority")
    if not isinstance(adm, Mapping) or not isinstance(go_auth, Mapping):
        raise DeployExecutorError("readiness payload missing admission or go_authority sections")
    if adm.get("state") != "ready":
        raise DeployExecutorError(f"admission state is {adm.get('state')!r}, expected 'ready'")
    if go_auth.get("mode") != "go":
        raise DeployExecutorError(f"go_authority mode is {go_auth.get('mode')!r}, expected 'go'")
    if go_auth.get("serving") is not True:
        raise DeployExecutorError("go_authority.serving is not True")
    if go_auth.get("available") is not True:
        raise DeployExecutorError("go_authority.available is not True")
    if go_auth.get("blocking") is not False:
        raise DeployExecutorError(f"go_authority.blocking is {go_auth.get('blocking')!r}, expected False")
    if go_auth.get("recovery_pending") is not False:
        raise DeployExecutorError("go_authority.recovery_pending is not False")
    if go_auth.get("draining") is not False:
        raise DeployExecutorError("go_authority.draining is not False")

    exp_inst = str(expected_authority.get("authority_instance_id") or "")
    act_inst = str(go_auth.get("authority_instance_id") or "")
    if not exp_inst or act_inst != exp_inst:
        raise DeployExecutorError(
            f"readiness authority_instance_id {act_inst!r} != verified {exp_inst!r}"
        )
    exp_epoch = expected_authority.get("authority_epoch", expected_authority.get("epoch"))
    if go_auth.get("authority_epoch") != exp_epoch:
        raise DeployExecutorError(
            f"readiness authority_epoch {go_auth.get('authority_epoch')!r} != verified {exp_epoch!r}"
        )
    if go_auth.get("policy_revision") != expected_authority.get("policy_revision"):
        raise DeployExecutorError(
            f"readiness policy_revision {go_auth.get('policy_revision')!r} != verified {expected_authority.get('policy_revision')!r}"
        )
    if str(go_auth.get("policy_fingerprint") or "").lower() != str(expected_authority.get("policy_fingerprint") or "").lower():
        raise DeployExecutorError("readiness policy_fingerprint disagrees with verified authority")

    return {
        "ready": True,
        "http_status": http_status,
        "admission_state": adm["state"],
        "authority_instance_id": act_inst,
        "authority_epoch": go_auth["authority_epoch"],
        "policy_revision": go_auth["policy_revision"],
        "policy_fingerprint": str(go_auth.get("policy_fingerprint") or "").lower(),
    }


# Domain-specific mode masks (bits that MUST be 0) and expected SQLite tables (LOC-R20-15).
_MIGRATION_DOMAIN_FORBIDDEN_MODE_BITS: Mapping[str, int] = {
    "client_credentials": 0o077,
    "client_keys": 0o077,
    "credential_store": 0o077,
    "operator": 0o077,
    "accounting": 0o027,
    "batch": 0o027,
    "dashboard_admin": 0o027,
    "dashboard_telemetry": 0o027,
    "gateway_config": 0o022,
    "request_log": 0o022,
    "deployment": 0o027,
}

_MIGRATION_DOMAIN_EXPECTED_TABLES: Mapping[str, frozenset[str]] = {
    "accounting": frozenset({"usage_events", "requests", "ledger", "ledger_events", "settlements"}),
    "batch": frozenset({"batch_jobs", "jobs", "batch_items"}),
    "client_keys": frozenset({"client_keys", "keys", "api_keys"}),
    "dashboard_admin": frozenset({"admin_users", "admins", "users", "sessions"}),
    "dashboard_telemetry": frozenset({"requests", "attempts", "telemetry_events", "request_records"}),
}


def verify_migrated_state_integrity(
    *,
    expected_plan_sha256: str,
    expected_snapshot_dir: str | None,
    state_inventory: list[Mapping[str, Any]],
    destination_roots: Mapping[str, Path],
    migration_receipt_path: Path | None = None,
    competing_legacy_writer_active: bool = False,
    expected_release_id: str | None = None,
    expected_domain_owners: Mapping[str, tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Verify complete transaction-bound migrated state (LOC-R19-07, LOC-R20-15).

    Enforces:
    - No competing legacy writer is active.
    - Complete migration receipt bound to ``expected_plan_sha256``, optional
      ``expected_release_id``, and ``expected_snapshot_dir``, plus inventory identity.
    - Canonical destination containment (rejecting path traversal outside root).
    - Domain-specific permissible modes (e.g. no group/world access on credentials;
      no group/world write on databases/configs) and optional owner UID/GID verification.
    - SQLite ``PRAGMA integrity_check`` + non-empty schema + expected domain tables.
    """
    problems: list[str] = []
    if competing_legacy_writer_active:
        problems.append("competing_legacy_writer_active")

    inv_canonical = json.dumps(
        sorted(
            (str(e.get("domain") or ""), str(e.get("kind") or "file"), str(e.get("relative_path") or ""))
            for e in state_inventory
        ),
        separators=(",", ":"),
    ).encode("utf-8")
    expected_inventory_sha256 = hashlib.sha256(inv_canonical).hexdigest()

    receipt_verified = False
    if migration_receipt_path is not None:
        try:
            info = migration_receipt_path.lstat()
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
                problems.append("migration_receipt_unsafe_type")
            elif stat.S_IMODE(info.st_mode) & 0o022:
                problems.append("migration_receipt_unsafe_permissions")
            else:
                rec = json.loads(migration_receipt_path.read_text(encoding="utf-8"))
                if not isinstance(rec, dict) or rec.get("complete") is not True:
                    problems.append("migration_receipt_incomplete")
                elif rec.get("plan_sha256") != expected_plan_sha256:
                    problems.append("migration_receipt_plan_mismatch")
                elif expected_release_id and rec.get("release_id") and rec.get("release_id") != expected_release_id:
                    problems.append("migration_receipt_release_mismatch")
                elif expected_snapshot_dir and rec.get("snapshot_dir") != expected_snapshot_dir:
                    problems.append("migration_receipt_snapshot_mismatch")
                elif rec.get("inventory_sha256") and str(rec.get("inventory_sha256")).lower() != expected_inventory_sha256:
                    problems.append("migration_receipt_inventory_mismatch")
                else:
                    receipt_verified = True
        except (OSError, ValueError):
            problems.append("migration_receipt_missing_or_unreadable")
    else:
        problems.append("migration_receipt_missing")

    verified_domains: list[str] = []
    sqlite_checked: list[str] = []
    domain_to_root_key = {
        "gateway_config": "config",
        "dashboard_admin": "dashboard",
        "dashboard_telemetry": "dashboard",
        "request_log": "log",
    }

    for entry in state_inventory:
        domain = str(entry.get("domain") or "")
        kind = str(entry.get("kind") or "file")
        rel = str(entry.get("relative_path") or "")
        if not domain or not rel:
            problems.append(f"malformed_inventory_entry:{domain}")
            continue
        root_key = domain_to_root_key.get(domain, "gateway")
        base = destination_roots.get(root_key)
        if base is None:
            problems.append(f"missing_destination_root:{domain}")
            continue
        dest = base / rel
        # Canonical destination containment check (reject .. traversal).
        try:
            resolved_base = base.resolve(strict=False)
            resolved_dest = dest.resolve(strict=False)
            resolved_dest.relative_to(resolved_base)
        except (OSError, ValueError):
            problems.append(f"destination_escapes_root:{domain}:{rel}")
            continue
        try:
            info = dest.lstat()
        except OSError:
            problems.append(f"missing_destination:{domain}:{rel}")
            continue
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            problems.append(f"unsafe_destination_type:{domain}:{rel}")
            continue
        actual_mode = stat.S_IMODE(info.st_mode)
        forbidden_bits = _MIGRATION_DOMAIN_FORBIDDEN_MODE_BITS.get(domain, 0o022)
        if actual_mode & forbidden_bits:
            problems.append(f"unsafe_destination_mode:{domain}:{rel}:{oct(actual_mode)}")
            continue
        if expected_domain_owners and domain in expected_domain_owners:
            exp_uid, exp_gid = expected_domain_owners[domain]
            if info.st_uid != exp_uid or info.st_gid != exp_gid:
                problems.append(
                    f"unsafe_destination_owner:{domain}:{rel}:{info.st_uid}:{info.st_gid}!={exp_uid}:{exp_gid}"
                )
                continue
        if kind == "sqlite":
            try:
                conn = sqlite3.connect(f"file:{dest}?mode=ro", uri=True)
                try:
                    check_row = conn.execute("PRAGMA integrity_check").fetchone()
                    if not check_row or str(check_row[0]).lower() != "ok":
                        problems.append(f"sqlite_integrity_failed:{domain}:{rel}")
                        continue
                    table_rows = conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                    table_names = {str(r[0]) for r in table_rows if r and r[0]}
                    if not table_names:
                        problems.append(f"sqlite_empty_schema:{domain}:{rel}")
                        continue
                    expected_tables = _MIGRATION_DOMAIN_EXPECTED_TABLES.get(domain)
                    if expected_tables and not (table_names & expected_tables):
                        problems.append(f"sqlite_schema_incompatible:{domain}:{rel}")
                        continue
                finally:
                    conn.close()
                sqlite_checked.append(f"{domain}/{rel}")
            except sqlite3.Error:
                problems.append(f"sqlite_unreadable:{domain}:{rel}")
                continue
        verified_domains.append(domain)

    return {
        "verified": len(problems) == 0 and receipt_verified and len(state_inventory) > 0,
        "receipt_verified": receipt_verified,
        "inventory_sha256": expected_inventory_sha256,
        "verified_domains": sorted(set(verified_domains)),
        "sqlite_checked": sqlite_checked,
        "problems": problems,
    }


def reconcile_cutover_resume(
    plan: Mapping[str, Any],
    journal_data: Mapping[str, Any],
    host_observations: Mapping[str, Any],
) -> dict[str, Any]:
    """Reconcile historical journal checkpoints against live host state on resume (LOC-R18-02, R18-06, R18-12, LOC-R19-07, LOC-R20-15).

    Preserves immutable historical milestones (WRITERS_QUIESCED, STATE_SNAPSHOT_VERIFIED,
    STATE_MIGRATED) ONLY when backed by complete transaction-bound migration evidence,
    reconciles BOTH previously-completed and missing STATE_MIGRATED checkpoints against
    current verification evidence, and invalidates live-process checkpoints whenever the
    candidate process is stopped or its incarnation changed.
    """
    completed = list(journal_data.get("completed_stages") or [])
    invalidated: list[str] = []
    auto_reconciled: list[str] = []
    rejected_auto_reconciliations: dict[str, str] = {}

    is_upgrade = plan.get("phase") == "upgrade"
    mig_evidence = host_observations.get("migrated_state_verification")

    # LOC-R20-15: Reconcile PREVIOUSLY completed STATE_MIGRATED checkpoints against current evidence too!
    if not is_upgrade and "STATE_MIGRATED" in completed and isinstance(mig_evidence, Mapping):
        if mig_evidence.get("verified") is not True or mig_evidence.get("receipt_verified") is not True:
            completed.remove("STATE_MIGRATED")
            invalidated.append("STATE_MIGRATED")
            rejected_auto_reconciliations["STATE_MIGRATED"] = (
                ",".join(str(p) for p in (mig_evidence.get("problems") or ())) or "completed_migration_verification_failed"
            )
    elif not is_upgrade and "STATE_MIGRATED" not in completed:
        if isinstance(mig_evidence, Mapping):
            if mig_evidence.get("verified") is True and mig_evidence.get("receipt_verified") is True:
                completed.append("STATE_MIGRATED")
                auto_reconciled.append("STATE_MIGRATED")
            else:
                rejected_auto_reconciliations["STATE_MIGRATED"] = (
                    ",".join(str(p) for p in (mig_evidence.get("problems") or ())) or "incomplete_migration_evidence"
                )
        elif host_observations.get("migrated_state_present") is True:
            # Explicit LOC-R19-07 guard: bare 3-file presence without receipt is insufficient.
            rejected_auto_reconciliations["STATE_MIGRATED"] = "missing_complete_migration_receipt"

    if "LEGACY_RECONCILED" not in completed and host_observations.get("legacy_tx_superseded") is True:
        expected_ref = f"cutover-{plan.get('release_id', '')}"
        expected_plan_sha = str(plan.get("_plan_sha256") or journal_data.get("plan_sha256") or "")
        observed_ref = str(host_observations.get("legacy_tx_superseded_by") or "").strip()
        if observed_ref and observed_ref in {expected_ref, expected_plan_sha}:
            completed.append("LEGACY_RECONCILED")
            auto_reconciled.append("LEGACY_RECONCILED")
        else:
            rejected_auto_reconciliations["LEGACY_RECONCILED"] = (
                f"superseding_transaction_mismatch:{observed_ref or 'missing'}"
            )

    # Live-process prerequisites MUST be refreshed if candidate is not currently active!
    cand_active = bool(host_observations.get("candidate_gateway_active"))
    cand_pid = int(host_observations.get("candidate_gateway_pid") or 0)
    recorded_pid = int((journal_data.get("receipts", {}).get("CANDIDATE_VERIFIED") or {}).get("main_pid") or 0)

    if not cand_active or (recorded_pid > 0 and cand_pid != recorded_pid):
        for live_stage in ("CANDIDATE_STARTED_PAUSED", "CANDIDATE_VERIFIED", "ACTIVATED"):
            if live_stage in completed:
                completed.remove(live_stage)
                invalidated.append(live_stage)

    # Authority observation must be refreshed if authority is not currently active.
    if not host_observations.get("authority_active"):
        if "AUTHORITY_VERIFIED" in completed:
            completed.remove("AUTHORITY_VERIFIED")
            invalidated.append("AUTHORITY_VERIFIED")

    earliest_next = next((s for s in CUTOVER_STAGES if s not in completed), "COMPLETE")
    pending_stage = journal_data.get("pending_stage")
    disruptive_stages = {
        "INGRESS_FENCED", "WRITERS_QUIESCED", "STATE_SNAPSHOT_VERIFIED",
        "STATE_MIGRATED", "AUTHORITY_VERIFIED", "CANDIDATE_STARTED_PAUSED",
        "CANDIDATE_VERIFIED", "ACTIVATION_AUTHORIZED", "ACTIVATED",
    }
    disruptive_reconciliation = {
        "pending_stage": pending_stage,
        "interrupted_during_disruptive_stage": pending_stage in disruptive_stages,
        "interrupted_during_rollback": bool(journal_data.get("recovery_in_progress")),
        "unit_replacements_recorded": sorted((journal_data.get("unit_replacements") or {}).keys()),
        "pending_unit_replacement": journal_data.get("pending_unit_replacement"),
        "traffic_exposure": classify_candidate_traffic_exposure(journal_data),
        "previous_gateway_active": bool(host_observations.get("previous_gateway_active", False)),
        "candidate_gateway_active": cand_active,
    }
    return {
        "effective_completed_stages": completed,
        "invalidated_stages": invalidated,
        "auto_reconciled_stages": auto_reconciled,
        "rejected_auto_reconciliations": rejected_auto_reconciliations,
        "earliest_next_stage": earliest_next,
        "disruptive_reconciliation": disruptive_reconciliation,
        "host_observations": dict(host_observations),
    }


def classify_cutover_failure(stage: str, error_message: str) -> dict[str, str]:
    """Classify a cutover failure for retry vs recovery vs fence (LOC-R18-03, R18-16)."""
    msg = error_message.lower()
    if any(tok in msg for tok in ("policy_revision", "timeout", "temporarily", "connection refused")):
        return {"failure_code": "STALE_OR_TRANSIENT_OBSERVATION", "retry_class": "RECONCILE_AND_RETRY"}
    if any(tok in msg for tok in ("fingerprint", "mismatch", "tamper", "symlink", "unauthorized")):
        return {"failure_code": "SAFETY_INVARIANT_VIOLATION", "retry_class": "UNSAFE_FENCE"}
    return {"failure_code": f"{stage}_FAILED", "retry_class": "RECOVERABLE"}


def build_recovery_report(
    *,
    failed_stage: str,
    error_message: str,
    journal_data: Mapping[str, Any],
    rollback_detail: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Structured, sanitized recovery report emitted on failure (LOC-R18-16)."""
    cls = classify_cutover_failure(failed_stage, error_message)
    rb = rollback_detail or {}
    return {
        "result": "RECOVERY_REQUIRED",
        "failed_stage": failed_stage,
        "failure_code": cls["failure_code"],
        "retry_class": cls["retry_class"],
        "error": error_message[:300],
        "completed_stages": list(journal_data.get("completed_stages") or []),
        "gateway_serving": False,
        "dashboard_serving": False,
        "state_migration_preserved": "STATE_MIGRATED" in (journal_data.get("completed_stages") or []),
        "preserved_snapshot": (journal_data.get("receipts", {}).get("STATE_SNAPSHOT_VERIFIED") or {}).get("snapshot_dir"),
        "rollback_verified": bool(rb.get("restored")),
        "fenced_verified": bool(rb.get("fenced")),
        "additional_authorization_required": cls["retry_class"] == "UNSAFE_FENCE",
    }


def _run_checked(argv: list[str], *, timeout: float = 30.0, env: dict[str, str] | None = None) -> str:
    proc = subprocess.run(argv, check=True, capture_output=True, text=True, timeout=timeout, env=env)
    return proc.stdout.strip()


def _trusted_python_env(installed_app: Path) -> dict[str, str]:
    """Clean environment for running verified operator modules under system /usr/bin/python3 (LOC-R01)."""
    return {
        "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "HOME": "/nonexistent",
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": str(installed_app),
    }


def _projection_path_for_journal(journal_path: Path) -> Path:
    if journal_path == TRUSTED_CUTOVER_JOURNAL:
        return TRUSTED_STATUS_PROJECTION
    return journal_path.parent / "status-projection.json"


def write_sanitized_status_projection(
    journal_data: Mapping[str, Any],
    projection_path: Path,
) -> dict[str, Any]:
    """Publish a sanitized, nonsecret transaction-status projection for unprivileged inspection (LOC-R19-04, LOC-R20-13).

    Never silently swallows OSError: returns structured publication status so callers
    can distinguish publication failures from stale observations.
    """
    completed = list(journal_data.get("completed_stages") or [])
    projection = {
        "schema_version": 1,
        "transaction_id": journal_data.get("transaction_id"),
        "plan_sha256": journal_data.get("plan_sha256"),
        "release_id": journal_data.get("release_id"),
        "previous_release_id": journal_data.get("previous_release_id"),
        "operation": journal_data.get("operation", "cutover"),
        "state": journal_data.get("state"),
        "stage": journal_data.get("stage"),
        "completed_stages": completed,
        "legacy_reconciled": "LEGACY_RECONCILED" in completed,
        "updated_unix": journal_data.get("updated_unix", int(time.time())),
        "published_unix": int(time.time()),
    }
    try:
        _write_json_atomic(projection_path, projection, mode=0o644)
        return {"published": True, "path": str(projection_path), "error": None}
    except OSError as exc:
        return {"published": False, "path": str(projection_path), "error": f"{type(exc).__name__}: {exc}"}


def _transaction_history_path(journal_path: Path, transaction_id: str) -> Path:
    return journal_path.parent / "transactions" / f"{transaction_id}.json"


def _current_transaction_pointer_path(journal_path: Path) -> Path:
    return journal_path.parent / "current-transaction.json"


@dataclass
class CutoverTransactionJournal:
    """Durable, resumable cutover transaction journal mapped to DeploymentState (LOC-R04, LOC-R20-13).

    Preserves every terminal deployment journal immutably under
    ``<dir>/transactions/<transaction-id>.json`` while maintaining
    ``<dir>/current-transaction.json`` and the legacy ``journal_path`` pointer
    for backward compatibility.
    """

    path: Path
    data: dict[str, Any] = field(default_factory=dict)
    transaction_path: Path | None = None

    def _persist(self) -> None:
        tx_id = str(self.data.get("transaction_id") or "")
        tx_path = self.transaction_path or (
            _transaction_history_path(self.path, tx_id) if tx_id else None
        )
        proj_res = write_sanitized_status_projection(
            self.data, _projection_path_for_journal(self.path)
        )
        self.data["last_projection_publication"] = proj_res
        _write_json_atomic(self.path, self.data, mode=0o600)
        if tx_path is not None:
            _write_json_atomic(tx_path, self.data, mode=0o600)
            _write_json_atomic(
                _current_transaction_pointer_path(self.path),
                {
                    "schema_version": 1,
                    "transaction_id": tx_id,
                    "transaction_path": str(tx_path),
                    "plan_sha256": self.data.get("plan_sha256"),
                    "release_id": self.data.get("release_id"),
                    "state": self.data.get("state"),
                    "updated_unix": self.data.get("updated_unix"),
                },
                mode=0o600,
            )

    @classmethod
    def open_or_create(cls, path: Path, plan: Mapping[str, Any], boot_id: str) -> "CutoverTransactionJournal":
        plan_sha = str(plan["_plan_sha256"])
        new_tx_id = f"{plan['release_id']}-{plan_sha[:12]}"
        if path.is_file():
            existing = json.loads(path.read_text(encoding="utf-8"))
            existing_tx_id = str(
                existing.get("transaction_id")
                or f"{existing.get('release_id', 'unknown')}-{str(existing.get('plan_sha256') or '0')[:12]}"
            )
            existing_tx_path = _transaction_history_path(path, existing_tx_id)
            if existing.get("state") == "COMPLETE" and existing.get("plan_sha256") == plan_sha:
                if not existing_tx_path.exists():
                    _write_json_atomic(existing_tx_path, existing, mode=0o600)
                return cls(path=path, data=existing, transaction_path=existing_tx_path)
            if existing.get("state") not in {"COMPLETE", "ROLLED_BACK", "SUPERSEDED"}:
                if existing.get("plan_sha256") != plan_sha:
                    raise DeployExecutorError(
                        "an unfinished cutover transaction exists for a DIFFERENT plan "
                        f"({existing.get('plan_sha256')}); resume or roll back that transaction first"
                    )
                return cls(path=path, data=existing, transaction_path=existing_tx_path)
            # Terminal prior journal for a DIFFERENT plan: preserve it immutably in transactions/
            # before opening the new transaction (LOC-R20-13)!
            if not existing_tx_path.exists():
                _write_json_atomic(existing_tx_path, existing, mode=0o600)

        tx_path = _transaction_history_path(path, new_tx_id)
        record = {
            "journal_version": 2,
            "transaction_id": new_tx_id,
            "transaction_path": str(tx_path),
            "plan_sha256": plan_sha,
            "operation": plan.get("operation", plan.get("phase", "cutover")),
            "release_id": plan["release_id"],
            "previous_release_id": plan.get("previous_release_id"),
            "source_commit": plan["source_commit"],
            "artifact_identity": plan["artifact_identity"],
            "boot_id": boot_id,
            "state": "PREFLIGHT",
            "stage": "PLAN_VERIFIED",
            "revision": 1,
            "completed_stages": [],
            "pending_stage": None,
            "receipts": {},
            "unit_replacements": {},
            "pending_unit_replacement": None,
            "rollback_reference": plan["rollback_release"],
            "updated_unix": int(time.time()),
        }
        journal = cls(path=path, data=record, transaction_path=tx_path)
        journal._persist()
        return journal

    def has_completed(self, stage: str) -> bool:
        return stage in self.data.get("completed_stages", [])

    def record_pending_unit_replacement(self, intent: Mapping[str, Any]) -> None:
        self.data["pending_unit_replacement"] = dict(intent)
        self.data["revision"] = int(self.data.get("revision", 0)) + 1
        self.data["updated_unix"] = int(time.time())
        self._persist()

    def record_unit_replacement(self, receipt: Mapping[str, Any]) -> None:
        unit_name = str(receipt.get("unit_name") or "unknown")
        self.data.setdefault("unit_replacements", {})[unit_name] = dict(receipt)
        self.data["pending_unit_replacement"] = None
        self.data["revision"] = int(self.data.get("revision", 0)) + 1
        self.data["updated_unix"] = int(time.time())
        self._persist()

    def record_admission_open_intent(self) -> None:
        """Persist admission-opening intent BEFORE submitting resume RPC (LOC-R21-05)."""
        self.data["admission_open_intent_persisted"] = True
        self.data["admission_open_intent_unix"] = int(time.time())
        self.data["revision"] = int(self.data.get("revision", 0)) + 1
        self.data["updated_unix"] = int(time.time())
        self._persist()

    def record_admission_opened(self) -> None:
        """Record observed post-resume admission opening (LOC-R21-05)."""
        self.data["admission_opened_observed"] = True
        self.data["revision"] = int(self.data.get("revision", 0)) + 1
        self.data["updated_unix"] = int(time.time())
        self._persist()

    def begin_stage(self, stage: str) -> None:
        self.data["pending_stage"] = stage
        self.data["stage"] = stage
        self.data["state"] = STAGE_TO_DEPLOYMENT_STATE.get(stage, self.data["state"])
        self.data["revision"] = int(self.data.get("revision", 0)) + 1
        self.data["updated_unix"] = int(time.time())
        self._persist()

    def complete_stage(self, stage: str, receipt: Any = None) -> None:
        completed = list(self.data.get("completed_stages", []))
        if stage not in completed:
            completed.append(stage)
        self.data["completed_stages"] = completed
        self.data["pending_stage"] = None
        self.data["stage"] = stage
        self.data["state"] = STAGE_TO_DEPLOYMENT_STATE.get(stage, self.data["state"])
        if receipt is not None:
            self.data.setdefault("receipts", {})[stage] = receipt
        self.data["revision"] = int(self.data.get("revision", 0)) + 1
        self.data["updated_unix"] = int(time.time())
        self._persist()

    def mark_failed(self, reason: str, *, rolled_back: bool = False, detail: Any = None) -> None:
        self.data["state"] = "ROLLED_BACK" if rolled_back else "FAILED"
        self.data["failure_reason"] = reason
        if detail is not None:
            self.data["rollback_receipt"] = detail
        self.data["revision"] = int(self.data.get("revision", 0)) + 1
        self.data["updated_unix"] = int(time.time())
        self._persist()


@dataclass
class CutoverHostOps:
    """Injectable host boundary for deterministic cutover & interruption testing (LOC-R16)."""

    boot_id: Callable[[], str]
    install_app: Callable[[Mapping[str, Any]], dict[str, Any]]
    verify_qualification: Callable[[Mapping[str, Any], dict[str, Any]], dict[str, Any]]
    verify_rollback_release: Callable[[Mapping[str, Any]], dict[str, Any]]
    install_units_and_creds: Callable[[Mapping[str, Any], Path], dict[str, Any]]
    fence_legacy_ingress: Callable[[Mapping[str, Any]], dict[str, Any]]
    quiesce_legacy_writers: Callable[[Mapping[str, Any]], dict[str, Any]]
    snapshot_state: Callable[[Mapping[str, Any], Path, dict[str, Any]], dict[str, Any]]
    migrate_state: Callable[[Mapping[str, Any], Path, dict[str, Any], dict[str, Any]], dict[str, Any]]
    start_and_verify_authority: Callable[[Path], dict[str, Any]]
    start_candidate_paused: Callable[[Mapping[str, Any]], dict[str, Any]]
    verify_candidate_paused: Callable[[Mapping[str, Any], dict[str, Any]], dict[str, Any]]
    resume_and_verify_candidate: Callable[[Mapping[str, Any], dict[str, Any]], dict[str, Any]]
    enable_candidate_units: Callable[[Mapping[str, Any]], dict[str, Any]]
    reconcile_legacy_tx: Callable[[Mapping[str, Any], Path, dict[str, Any]], dict[str, Any]]
    rollback_on_failure: Callable[[Mapping[str, Any], dict[str, Any], str], dict[str, Any]]
    observe_host_for_resume: Callable[[Mapping[str, Any]], dict[str, Any]] | None = None
    observe_live_authority: Callable[[Path], dict[str, Any]] | None = None
    verify_dashboard: Callable[[Mapping[str, Any]], dict[str, Any]] | None = None
    # LOC-R35-001: injectable runner for the service-identity accounting
    # preflight. Real deployments leave it None (subprocess.run as root);
    # test/fixture environments inject a runner that simulates the
    # service-identity execution. When it is None AND the executor lacks
    # root, the preflight reports verdict=blocked (never coherent).
    accounting_preflight_runner: Callable[..., subprocess.CompletedProcess] | None = None


def run_cutover_transaction(
    plan: Mapping[str, Any],
    *,
    journal_path: Path,
    ops: CutoverHostOps,
    lock_path: Path = TRUSTED_LOCK_FILE,
) -> dict[str, Any]:
    """Execute or resume a durable, host-reconciled Phase 2 cutover transaction (LOC-R04, R05, R18-01..R18-12)."""
    with _execution_lock(lock_path):
        boot = ops.boot_id()
        journal = CutoverTransactionJournal.open_or_create(journal_path, plan, boot)
        if journal.data.get("state") == "COMPLETE":
            return dict(journal.data)

        # Mandatory resume reconciliation pass against live host state (LOC-R18-02, R18-06, R18-12).
        if journal.data.get("completed_stages") and ops.observe_host_for_resume is not None:
            host_obs = ops.observe_host_for_resume(plan)
            rec = reconcile_cutover_resume(plan, journal.data, host_obs)
            journal.data["completed_stages"] = rec["effective_completed_stages"]
            journal.data["last_resume_reconciliation"] = rec
            _write_json_atomic(journal.path, journal.data, mode=0o600)
        elif not journal.data.get("completed_stages") and ops.observe_host_for_resume is not None:
            # Fresh-cutover baseline precondition check (LOC-R18-11).
            host_obs = ops.observe_host_for_resume(plan)
            baseline = plan.get("host_baseline") if isinstance(plan.get("host_baseline"), Mapping) else {}
            expected_boot = str(baseline.get("boot_id") or "").strip()
            if expected_boot and boot and boot != expected_boot:
                raise DeployExecutorError(
                    f"host_baseline boot_id drift on fresh cutover: observed={boot} expected={expected_boot}"
                )
            if host_obs.get("candidate_gateway_active") is True:
                raise DeployExecutorError(
                    "host_baseline violated on fresh cutover: candidate gateway is already active"
                )
            journal.data["baseline_verification"] = {
                "verified": True,
                "boot_id": boot,
                "candidate_gateway_active": False,
            }
            _write_json_atomic(journal.path, journal.data, mode=0o600)

        disruptive_stages = {
            "INGRESS_FENCED", "WRITERS_QUIESCED", "STATE_SNAPSHOT_VERIFIED",
            "STATE_MIGRATED", "AUTHORITY_VERIFIED", "CANDIDATE_STARTED_PAUSED",
            "CANDIDATE_VERIFIED", "ACTIVATION_AUTHORIZED", "ACTIVATED",
        }
        # LOC-R21-10: Derive disruptive_started from BOTH completed stages and persisted pending/interrupted intent.
        disruptive_started = (
            journal.has_completed("INGRESS_FENCED")
            or journal.data.get("pending_stage") in disruptive_stages
            or journal.data.get("admission_open_intent_persisted") is True
            or journal.data.get("recovery_in_progress") is True
            or bool(journal.data.get("unit_replacements"))
        )
        current_stage = "PLAN_VERIFIED"
        try:
            # 1. PLAN_VERIFIED + app installation
            current_stage = "PLAN_VERIFIED"
            if not journal.has_completed("PLAN_VERIFIED"):
                journal.begin_stage("PLAN_VERIFIED")
                app_res = ops.install_app(plan)
                journal.complete_stage("PLAN_VERIFIED", app_res)
            else:
                app_res = journal.data["receipts"]["PLAN_VERIFIED"]
            installed_app = Path(app_res["destination"])

            # 2. CANDIDATE_QUALIFIED (LOC-R08)
            current_stage = "CANDIDATE_QUALIFIED"
            if not journal.has_completed("CANDIDATE_QUALIFIED"):
                journal.begin_stage("CANDIDATE_QUALIFIED")
                qual_res = ops.verify_qualification(plan, app_res)
                journal.complete_stage("CANDIDATE_QUALIFIED", qual_res)

            # 3. ROLLBACK_VERIFIED (LOC-R15)
            current_stage = "ROLLBACK_VERIFIED"
            if not journal.has_completed("ROLLBACK_VERIFIED"):
                journal.begin_stage("ROLLBACK_VERIFIED")
                rb_res = ops.verify_rollback_release(plan)
                journal.complete_stage("ROLLBACK_VERIFIED", rb_res)

            # Prepare units & credentials (non-disruptive, disabled)
            ops.install_units_and_creds(plan, installed_app)

            # 3b. ACCOUNTING_PREFLIGHT (LOC-R35-001): affirmative, service-identity
            # accounting coherence BEFORE any disruption. Refuses the transaction
            # when the candidate's effective production configuration cannot be
            # served coherently (unreadable pricing, inaccessible ledger,
            # incoherent modes). Never opens a competing writable production
            # ledger: the preflight opens the ledger READ-ONLY under the
            # service identity.
            current_stage = "ACCOUNTING_PREFLIGHT"
            if not journal.has_completed("ACCOUNTING_PREFLIGHT"):
                journal.begin_stage("ACCOUNTING_PREFLIGHT")
                ap_res = run_accounting_preflight(
                    plan, installed_app,
                    run_fn=ops.accounting_preflight_runner,
                )
                if ap_res.get("verdict") != "coherent":
                    raise DeployExecutorError(
                        "accounting preflight verdict="
                        f"{ap_res.get('verdict')!r}: "
                        + "; ".join(str(p) for p in (ap_res.get("problems") or ()))
                    )
                journal.complete_stage("ACCOUNTING_PREFLIGHT", ap_res)

            # 4. INGRESS_FENCED (LOC-R03)
            current_stage = "INGRESS_FENCED"
            if not journal.has_completed("INGRESS_FENCED"):
                journal.begin_stage("INGRESS_FENCED")
                disruptive_started = True
                fence_res = ops.fence_legacy_ingress(plan)
                journal.complete_stage("INGRESS_FENCED", fence_res)

            # 5. WRITERS_QUIESCED (LOC-R03)
            current_stage = "WRITERS_QUIESCED"
            if not journal.has_completed("WRITERS_QUIESCED"):
                journal.begin_stage("WRITERS_QUIESCED")
                q_res = ops.quiesce_legacy_writers(plan)
                journal.complete_stage("WRITERS_QUIESCED", q_res)
            else:
                q_res = journal.data["receipts"]["WRITERS_QUIESCED"]

            is_upgrade = plan.get("phase") == "upgrade"

            # 6. STATE_SNAPSHOT_VERIFIED (LOC-D08, R03)
            current_stage = "STATE_SNAPSHOT_VERIFIED"
            if not journal.has_completed("STATE_SNAPSHOT_VERIFIED"):
                journal.begin_stage("STATE_SNAPSHOT_VERIFIED")
                if is_upgrade:
                    snap_res = {"skipped": "system_service_upgrade_preserves_live_state"}
                else:
                    snap_res = ops.snapshot_state(plan, installed_app, q_res)
                journal.complete_stage("STATE_SNAPSHOT_VERIFIED", snap_res)
            else:
                snap_res = journal.data["receipts"]["STATE_SNAPSHOT_VERIFIED"]

            # 7. STATE_MIGRATED (LOC-D08, LOC-R19-05)
            current_stage = "STATE_MIGRATED"
            if not journal.has_completed("STATE_MIGRATED"):
                journal.begin_stage("STATE_MIGRATED")
                if is_upgrade:
                    mig_res = {"skipped": "system_service_upgrade_no_legacy_migration"}
                else:
                    mig_res = ops.migrate_state(plan, installed_app, q_res, snap_res)
                journal.complete_stage("STATE_MIGRATED", mig_res)

            # 8. AUTHORITY_VERIFIED — historical bootstrap receipt (LOC-R18-01)
            current_stage = "AUTHORITY_VERIFIED"
            if not journal.has_completed("AUTHORITY_VERIFIED"):
                journal.begin_stage("AUTHORITY_VERIFIED")
                auth_bootstrap = ops.start_and_verify_authority(installed_app)
                journal.complete_stage("AUTHORITY_VERIFIED", auth_bootstrap)
            else:
                auth_bootstrap = journal.data["receipts"]["AUTHORITY_VERIFIED"]

            # 9. CANDIDATE_STARTED_PAUSED (LOC-R05, R18-05 — start WITH probationary fence!)
            current_stage = "CANDIDATE_STARTED_PAUSED"
            if not journal.has_completed("CANDIDATE_STARTED_PAUSED"):
                journal.begin_stage("CANDIDATE_STARTED_PAUSED")
                start_res = ops.start_candidate_paused(plan)
                journal.complete_stage("CANDIDATE_STARTED_PAUSED", start_res)

            # 10. CANDIDATE_VERIFIED — fresh post-startup identity + dashboard + 3-way policy binding (LOC-R18-01, R18-08, R18-09)
            current_stage = "CANDIDATE_VERIFIED"
            if not journal.has_completed("CANDIDATE_VERIFIED"):
                journal.begin_stage("CANDIDATE_VERIFIED")
                for attempt in range(2):
                    live_auth = (
                        ops.observe_live_authority(installed_app)
                        if ops.observe_live_authority is not None
                        else auth_bootstrap
                    )
                    try:
                        cand_obs = ops.verify_candidate_paused(plan, live_auth)
                        break
                    except Exception as exc:
                        cls = classify_cutover_failure("CANDIDATE_VERIFIED", str(exc))
                        if attempt == 0 and cls.get("retry_class") == "RECONCILE_AND_RETRY":
                            continue
                        raise
                if ops.verify_dashboard is not None:
                    dash_obs = ops.verify_dashboard(plan)
                    cand_obs = {**cand_obs, "dashboard": dash_obs}
                journal.complete_stage("CANDIDATE_VERIFIED", cand_obs)
            else:
                cand_obs = journal.data["receipts"]["CANDIDATE_VERIFIED"]
                live_auth = (
                    ops.observe_live_authority(installed_app)
                    if ops.observe_live_authority is not None
                    else auth_bootstrap
                )

            # 11. ACTIVATION_AUTHORIZED
            current_stage = "ACTIVATION_AUTHORIZED"
            if not journal.has_completed("ACTIVATION_AUTHORIZED"):
                journal.begin_stage("ACTIVATION_AUTHORIZED")
                journal.complete_stage("ACTIVATION_AUTHORIZED", {
                    "authorized": True,
                    "plan_sha256": plan["_plan_sha256"],
                    "release_id": plan["release_id"],
                })

            # 12. ACTIVATED — persist admission-opening intent BEFORE resume, verify serving readiness, THEN enable (LOC-R18-01, R18-05, LOC-R21-05)
            current_stage = "ACTIVATED"
            if not journal.has_completed("ACTIVATED"):
                journal.begin_stage("ACTIVATED")
                journal.record_admission_open_intent()
                for attempt in range(2):
                    fresh_auth = (
                        ops.observe_live_authority(installed_app)
                        if ops.observe_live_authority is not None
                        else live_auth
                    )
                    try:
                        ready_res = ops.resume_and_verify_candidate(plan, fresh_auth)
                        journal.record_admission_opened()
                        break
                    except Exception as exc:
                        cls = classify_cutover_failure("ACTIVATED", str(exc))
                        if attempt == 0 and cls.get("retry_class") == "RECONCILE_AND_RETRY":
                            continue
                        raise
                enable_res = ops.enable_candidate_units(plan)
                journal.complete_stage("ACTIVATED", {
                    "readiness": ready_res,
                    "enabled": enable_res,
                    "serving_authority_observation": fresh_auth,
                })

            # 13. LEGACY_RECONCILED (LOC-R07, LOC-R19-05 — skipped for system-service upgrades)
            current_stage = "LEGACY_RECONCILED"
            if not journal.has_completed("LEGACY_RECONCILED"):
                journal.begin_stage("LEGACY_RECONCILED")
                if is_upgrade:
                    rec_res = {"skipped": "legacy_migration_already_complete"}
                else:
                    rec_res = ops.reconcile_legacy_tx(plan, installed_app, cand_obs)
                journal.complete_stage("LEGACY_RECONCILED", rec_res)

            # 14. COMPLETE
            current_stage = "COMPLETE"
            journal.begin_stage("COMPLETE")
            journal.complete_stage("COMPLETE", {"completed_unix": int(time.time())})
            return dict(journal.data)
        except Exception as exc:
            # Persist failure intent BEFORE calling recovery handler (LOC-R18-12).
            journal.data["recovery_in_progress"] = True
            journal.data["failed_stage"] = current_stage
            _write_json_atomic(journal.path, journal.data, mode=0o600)
            rb_detail: dict[str, Any] = {}
            if disruptive_started:
                try:
                    rb_detail = ops.rollback_on_failure(plan, dict(journal.data), str(exc))
                except Exception as rb_exc:
                    rb_detail = {"restored": False, "fenced": False, "rollback_error": str(rb_exc)}
            report = build_recovery_report(
                failed_stage=current_stage,
                error_message=str(exc),
                journal_data=journal.data,
                rollback_detail=rb_detail,
            )
            journal.data["recovery_in_progress"] = False
            journal.data["recovery_report"] = report
            journal.mark_failed(
                str(exc),
                rolled_back=bool(rb_detail.get("restored")),
                detail=rb_detail,
            )
            raise DeployExecutorError(
                f"{exc} | recovery_report={json.dumps(report, sort_keys=True)}"
            ) from exc


# ---------------------------------------------------------------------------
# Real system host-ops helpers for Phase 1 & Phase 2
# ---------------------------------------------------------------------------

def _ensure_group(name: str) -> str:
    try:
        grp.getgrnam(name)
        return "reused"
    except KeyError:
        _run_checked(["groupadd", "--system", name])
        return "created"


def _ensure_system_user(name: str, primary_group: str, supplementary_groups: list[str]) -> str:
    action = "reused"
    try:
        pwd.getpwnam(name)
    except KeyError:
        _run_checked([
            "useradd", "--system",
            "--gid", primary_group,
            "--home-dir", "/nonexistent",
            "--no-create-home",
            "--shell", "/usr/sbin/nologin",
            name,
        ])
        action = "created"
    if supplementary_groups:
        _run_checked(["usermod", "-aG", ",".join(supplementary_groups), name])
    return action


def _ensure_directory(path: Path, *, user: str, group: str, mode: int) -> str:
    uid = pwd.getpwnam(user).pw_uid
    gid = grp.getgrnam(group).gr_gid
    if path.is_symlink():
        raise DeployExecutorError(f"directory path is a symlink: {path}")
    action = "reused" if path.is_dir() else "created"
    path.mkdir(mode=mode, parents=True, exist_ok=True)
    os.chown(path, uid, gid, follow_symlinks=False)
    os.chmod(path, mode)
    return action


def _capture_user_unit_snapshot(operator_user: str, unit: str) -> dict[str, str]:
    out = _run_checked([
        "systemctl", f"--machine={operator_user}@.host", "--user",
        "show", unit,
        "-p", "ActiveState", "-p", "SubState", "-p", "MainPID",
        "-p", "ControlGroup", "-p", "FragmentPath", "-p", "DropInPaths", "-p", "ExecStart",
    ])
    props: dict[str, str] = {}
    for line in out.splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            props[k] = v
    return props


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _port_is_listening(port: int) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(0.3)
    try:
        return sock.connect_ex(("127.0.0.1", port)) == 0
    finally:
        sock.close()


def _cgroup_pids(cgroup_rel: str) -> list[int]:
    if not cgroup_rel:
        return []
    procs = Path("/sys/fs/cgroup") / cgroup_rel.lstrip("/") / "cgroup.procs"
    if not procs.is_file():
        return []
    result = []
    for line in procs.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = line.strip()
        if s.isdigit():
            result.append(int(s))
    return result


def _authenticated_gateway_get(port: int, path: str, status_secret_path: Path) -> tuple[int, dict[str, Any]]:
    secret = status_secret_path.read_text(encoding="utf-8").strip()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
    try:
        conn.request("GET", path, headers={"X-Locus-Gateway-Status-Key": secret})
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8", errors="replace")
        data = json.loads(raw) if raw.strip().startswith("{") else {}
        return resp.status, data
    finally:
        conn.close()


def _send_control_rpc(
    control_socket: Path,
    status_secret_path: Path,
    command: str,
    arguments: Mapping[str, Any] | None = None,
    *,
    timeout_s: float = 5.0,
) -> dict[str, Any]:
    """Send an authenticated JSON command directly over the local Unix control socket (stdlib only)."""
    token = status_secret_path.read_text(encoding="utf-8").strip()
    if not token:
        raise DeployExecutorError(f"status secret is empty: {status_secret_path}")
    payload = json.dumps(
        {"token": token, "command": command, "arguments": dict(arguments or {})},
        separators=(",", ":"),
    ).encode("utf-8") + b"\n"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout_s)
        client.connect(str(control_socket))
        client.sendall(payload)
        chunks = bytearray()
        while len(chunks) <= 65536:
            part = client.recv(min(4096, 65537 - len(chunks)))
            if not part:
                break
            chunks.extend(part)
            try:
                parsed = json.loads(chunks.decode("utf-8"))
                if isinstance(parsed, dict):
                    return parsed
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
    raise DeployExecutorError(f"invalid control socket response for {command!r}")


def _control_socket_command(
    installed_app: Path,
    service_user: str,
    control_socket: Path,
    command: str,
    *,
    state_dir: Path | None = None,
    extra_args: tuple[str, ...] = (),
) -> str:
    """Invoke `locus pause|resume` over the authenticated local control socket."""
    cmd = [
        "runuser", "-u", service_user, "--",
        "/usr/bin/env",
        "HOME=/nonexistent",
        "PYTHONNOUSERSITE=1",
        f"LOCUS_CONTROL_SOCKET={control_socket}",
    ]
    if state_dir is not None:
        cmd.append(f"LOCUS_STATE_DIR={state_dir}")
    cmd.extend([str(installed_app / "venv/bin/locus"), command, *extra_args])
    return _run_checked(cmd, timeout=15.0)


def execute_cli_upgrade_phase(
    plan: Mapping[str, Any],
    *,
    launcher_dest: Path = TRUSTED_CANONICAL_CLI_LAUNCHER,
    app_parent: Path = TRUSTED_APP_PARENT,
    require_root: bool = True,
) -> dict[str, Any]:
    """Execute an approved cli_upgrade plan (LOC-R20-03, LOC-R20-11)."""
    if require_root and os.geteuid() != 0:
        raise DeployExecutorError("cli_upgrade requires root privileges")
    staged_source = Path(plan["staged_source"])
    release_id = str(plan["release_id"])
    source_commit = str(plan["source_commit"])
    artifact_identity = str(plan["artifact_identity"])
    verified = verify_release_root_independently(
        staged_source,
        expected_release_id=release_id,
        expected_commit=source_commit,
        expected_artifact_identity=artifact_identity,
    )
    launcher_src = staged_source / "ops" / "locus_cli_launcher.py"
    if launcher_src.is_symlink() or not launcher_src.is_file():
        raise DeployExecutorError(f"canonical CLI launcher missing from staged candidate: {launcher_src}")
    launcher_bytes = launcher_src.read_bytes()
    launcher_sha = hashlib.sha256(launcher_bytes).hexdigest()
    launcher_dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-cli-", dir=launcher_dest.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(tmp_fd, "wb") as handle:
            handle.write(launcher_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, 0o755)
        if os.geteuid() == 0:
            os.chown(tmp_path, 0, 0, follow_symlinks=False)
        os.replace(tmp_path, launcher_dest)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return {
        "schema": PLAN_SCHEMA,
        "phase": "cli_upgrade",
        "plan_sha256": plan["_plan_sha256"],
        "release_id": release_id,
        "launcher_path": str(launcher_dest),
        "launcher_sha256": launcher_sha,
        "artifact_verification": verified,
        "completed_unix": int(time.time()),
    }


def run_accounting_preflight(
    plan: Mapping[str, Any],
    installed_app: Path,
    *,
    run_fn: Callable[..., subprocess.CompletedProcess] | None = None,
) -> dict[str, Any]:
    """Affirmative service-identity accounting preflight (LOC-R35-001).

    Runs the repository's accounting preflight AS THE GATEWAY SERVICE
    IDENTITY (``runuser -u locus-gateway``) with the effective production
    environment the approved plan declares, so the verdict describes what
    the CANDIDATE will actually read — not what a root or operator shell
    can see.

    Guarantees:
    - The ledger is opened READ-ONLY (``mode=ro``); no competing writable
      production ledger instance is ever created.
    - No credential VALUES enter the receipt: only file digests, modes,
      and the preflight's own bounded verdict fields.
    - The receipt is bound to the candidate artifact identity, plan
      digest, effective-config digest, and the execution (service)
      identity.

    ``run_fn`` is injectable for tests. When the real runner cannot
    execute the service-identity context (no root, no runuser), the
    verdict is explicitly ``blocked`` — never silently ``coherent``.
    """
    plan_sha = str(plan.get("_plan_sha256") or "")
    artifact_identity = str(plan.get("artifact_identity") or "")
    release_id = str(plan.get("release_id") or "")

    # Effective production environment: the plan's production_env is the
    # operator-reviewed, plan-bound copy of the serving unit's environment.
    prod_env = plan.get("production_env") if isinstance(plan.get("production_env"), Mapping) else {}
    env: dict[str, str] = {
        "PATH": "/usr/sbin:/usr/bin:/sbin:/bin",
        "HOME": "/nonexistent",
        "PYTHONNOUSERSITE": "1",
        "PYTHONPATH": str(installed_app),
    }
    for key, value in prod_env.items():
        name = str(key)
        if not name.startswith("LOCUS_"):
            continue
        # Credential VALUES never enter a plan or a preflight environment:
        # the plan's production_env carries only policy variables. Refuse
        # to forward anything that names a credential.
        if any(token in name for token in ("KEY", "TOKEN", "SECRET", "CREDENTIAL")):
            continue
        env[name] = str(value)

    preflight_script = installed_app / "ops" / "accounting_policy_preflight.py"
    if not preflight_script.is_file():
        raise DeployExecutorError(
            f"accounting preflight script missing from the candidate: {preflight_script}")

    prices_path = str(prod_env.get("LOCUS_PRICES_PATH") or "")
    ledger_path = str(prod_env.get("LOCUS_LEDGER_PATH") or "")

    # The effective-config digest: the candidate's gateway.toml when present
    # and readable IN THE SERVICE CONTEXT. An unprivileged caller cannot stat
    # the 0700 config directory at all: that is expected and NOT a refusal —
    # the SERVICE-IDENTITY access probes below are the affirmative evidence.
    # The digest is recorded only when this process can read the file.
    effective_config_digest = ""
    try:
        cfg_path = TRUSTED_CONFIG_DIR / "gateway.toml"
        if cfg_path.is_file() and not cfg_path.is_symlink():
            effective_config_digest = _sha256_file(cfg_path)
    except OSError:
        effective_config_digest = ""

    argv = [
        "runuser", "-u", "locus-gateway", "--",
        "/usr/bin/env", f"PYTHONPATH={installed_app}", "HOME=/nonexistent",
        "PYTHONNOUSERSITE=1",
    ]
    for name, value in sorted(env.items()):
        if name.startswith("LOCUS_"):
            argv.append(f"{name}={value}")
    argv.extend([str(_candidate_python(installed_app)), str(preflight_script), "--json"])

    _run = run_fn or subprocess.run
    try:
        proc = _run(argv, capture_output=True, text=True, timeout=120, check=False)
    except subprocess.TimeoutExpired as exc:
        return _preflight_receipt(
            release_id, artifact_identity, plan_sha, effective_config_digest,
            verdict="refused", problems=(f"preflight timed out: {exc}",),
            prices_path=prices_path, ledger_path=ledger_path,
        )
    except (OSError, PermissionError) as exc:
        # runuser unavailable or the caller lacks root: the affirmative
        # service-identity check CANNOT run. This is BLOCKED, never a pass.
        return _preflight_receipt(
            release_id=release_id,
            artifact_identity=artifact_identity,
            plan_sha256=plan_sha,
            effective_config_digest=effective_config_digest,
            verdict="blocked",
            problems=(
                f"service-identity preflight could not execute: {exc}; "
                "the affirmative accounting check requires the executor to "
                "run as root with runuser available",
            ),
            prices_path=prices_path,
            ledger_path=ledger_path,
        )
    stdout = proc.stdout.strip()
    try:
        report = json.loads(stdout) if stdout else {}
    except ValueError:
        report = {}
    verdict = str(report.get("verdict") or ("refused" if proc.returncode != 0 else ""))
    problems = tuple(str(p) for p in (report.get("problems") or ()))
    if not verdict:
        problems = problems or (f"preflight produced no verdict (rc={proc.returncode})",)
        verdict = "refused"

    # Affirmative access checks under the service identity: the preflight
    # verdict alone says "coherent"; these prove the SERVICE identity can
    # actually read the required private state (fail-closed either way).
    ledger_access_verified = False
    pricing_access_verified = False
    access_problems: list[str] = []

    if ledger_path and prod_env.get("LOCUS_ACCOUNTING_MODE") in ("durable", "sqlite"):
        probe = (
            "import sqlite3, sys, json; \n"
            "try:\n"
            "    c = sqlite3.connect('file:' + sys.argv[1] + '?mode=ro', uri=True)\n"
            "    names = [r[0] for r in c.execute(\"SELECT name FROM sqlite_master WHERE type='table'\").fetchall()]\n"
            "    c.close()\n"
            "    print(json.dumps({'ok': True, 'tables': len(names)}))\n"
            "except Exception as exc:\n"
            "    print(json.dumps({'ok': False, 'error': type(exc).__name__}))\n"
        )
        access_argv = [
            "runuser", "-u", "locus-gateway", "--",
            "/usr/bin/env", "HOME=/nonexistent", "PYTHONNOUSERSITE=1",
            str(_candidate_python(installed_app)), "-c", probe, ledger_path,
        ]
        try:
            acc = _run(access_argv, capture_output=True, text=True, timeout=30, check=False)
            payload = json.loads(acc.stdout.strip() or "{}")
            ledger_access_verified = payload.get("ok") is True
            if not ledger_access_verified:
                access_problems.append(
                    f"service identity cannot read the ledger read-only: {payload.get('error')}")
        except (subprocess.TimeoutExpired, ValueError) as exc:
            access_problems.append(f"ledger access probe failed: {exc}")
    else:
        # Memory accounting has no on-disk ledger to verify.
        ledger_access_verified = True

    if prices_path:
        probe = (
            "import sys, os, json\n"
            "print(json.dumps({'ok': os.access(sys.argv[1], os.R_OK)}))\n"
        )
        access_argv = [
            "runuser", "-u", "locus-gateway", "--",
            "/usr/bin/env", "HOME=/nonexistent", "PYTHONNOUSERSITE=1",
            "/usr/bin/python3", "-c", probe, prices_path,
        ]
        try:
            acc = _run(access_argv, capture_output=True, text=True, timeout=30, check=False)
            payload = json.loads(acc.stdout.strip() or "{}")
            pricing_access_verified = payload.get("ok") is True
            if not pricing_access_verified:
                access_problems.append(
                    f"service identity cannot read the price file: {prices_path}")
        except (subprocess.TimeoutExpired, ValueError) as exc:
            access_problems.append(f"pricing access probe failed: {exc}")
    elif str(prod_env.get("LOCUS_BUDGET_MODE") or "").lower() != "enforce":
        # No price source configured and the deployment does not enforce
        # spending: pricing access is not required (same classification the
        # preflight itself applies).
        pricing_access_verified = True

    problems = tuple(problems) + tuple(access_problems)
    if verdict == "coherent" and access_problems:
        verdict = "refused"

    authorities_distinct = str(prod_env.get("LOCUS_LEDGER_PATH") or "") != "/var/lib/locus-concurrency"
    accounting_mode = str(prod_env.get("LOCUS_ACCOUNTING_MODE") or report.get("accounting", {}).get("mode") or "")
    budget_mode = str(prod_env.get("LOCUS_BUDGET_MODE") or report.get("accounting", {}).get("budget_mode") or "")

    return _preflight_receipt(
        release_id=release_id,
        artifact_identity=artifact_identity,
        plan_sha256=plan_sha,
        effective_config_digest=effective_config_digest,
        verdict=verdict,
        problems=problems,
        prices_path=prices_path,
        ledger_path=ledger_path,
        accounting_mode=accounting_mode,
        budget_mode=budget_mode,
        ledger_access_verified=ledger_access_verified,
        pricing_access_verified=pricing_access_verified,
        authorities_distinct=authorities_distinct,
    )


def _preflight_receipt(
    *,
    release_id: str,
    artifact_identity: str,
    plan_sha256: str,
    effective_config_digest: str,
    verdict: str,
    problems: tuple[str, ...],
    prices_path: str = "",
    ledger_path: str = "",
    accounting_mode: str = "",
    budget_mode: str = "",
    ledger_access_verified: bool = False,
    pricing_access_verified: bool = False,
    authorities_distinct: bool = True,
) -> dict[str, Any]:
    """Typed accounting-preflight receipt (LOC-R35-001). No secret values."""
    return {
        "schema_version": 1,
        "receipt_type": "accounting-preflight",
        "candidate_release_id": release_id,
        "artifact_identity": artifact_identity,
        "plan_sha256": plan_sha256,
        "effective_config_digest": effective_config_digest,
        "execution_identity": "locus-gateway (runuser)",
        "accounting_mode": accounting_mode,
        "budget_mode": budget_mode,
        "ledger_path": ledger_path,
        "ledger_access_verified": ledger_access_verified,
        "prices_path": prices_path,
        "pricing_access_verified": pricing_access_verified,
        "authorities_distinct": authorities_distinct,
        "verdict": verdict,
        "problems": list(problems),
    }


def _candidate_python(installed_app: Path) -> str:
    py = installed_app / "venv" / "bin" / "python"
    if py.is_file():
        return str(py)
    return "/usr/bin/python3"


def execute_qualification_phase(plan: Mapping[str, Any]) -> dict[str, Any]:
    """Execute Phase 1: isolated qualification + production preparation (LOC-D01..D03, D12, R01, R08, R11, R14, R20-02/03/12)."""
    if os.geteuid() != 0:
        raise DeployExecutorError("apply requires root privileges")

    operator_user = str(plan["operator_user"])
    release_id = str(plan["release_id"])
    source_commit = str(plan["source_commit"])
    artifact_identity = str(plan["artifact_identity"])
    staged_source = Path(plan["staged_source"])
    authority_binary = Path(plan["authority_binary"])
    qual_mode = str(plan.get("qualification_mode") or "initial_host_provisioning")
    is_app_only_qual = qual_mode == "application_qualification"

    def _capture_active_system_units() -> dict[str, str]:
        baseline = plan.get("host_baseline") if isinstance(plan.get("host_baseline"), Mapping) else {}
        units_to_watch = ["locus-concurrencyd.service", "locus-operator-broker.service"]
        for k in ("active_system_gateway_unit", "active_system_dashboard_unit"):
            u = baseline.get(k)
            if isinstance(u, str) and u:
                units_to_watch.append(u)
        snap: dict[str, str] = {}
        for u in units_to_watch:
            res = subprocess.run(
                ["systemctl", "show", u, "-p", "ActiveState", "-p", "MainPID"],
                capture_output=True, text=True, check=False, timeout=10,
            )
            snap[u] = res.stdout.strip()
        return snap

    with _execution_lock(TRUSTED_LOCK_FILE):
        if is_app_only_qual:
            prod_before = _capture_active_system_units()
        else:
            prod_before = {
                u: _capture_user_unit_snapshot(operator_user, u)
                for u in ("fi-gateway.service", "locus-dashboard.service")
            }

        identities = {
            "group:locus-logs": _ensure_group("locus-logs"),
            "group:locus-dashboard": _ensure_group("locus-dashboard"),
            "user:locus-dashboard": _ensure_system_user(
                "locus-dashboard", "locus-dashboard", ["locus-logs"]),
        }
        _run_checked(["usermod", "-aG", "locus-logs", "locus-gateway"])
        identities["user:locus-gateway:group:locus-logs"] = "ensured"

        directories = {
            str(TRUSTED_DEPLOY_STATE_DIR): _ensure_directory(
                TRUSTED_DEPLOY_STATE_DIR, user="root", group="root", mode=0o700),
            str(TRUSTED_RECEIPTS_DIR): _ensure_directory(
                TRUSTED_RECEIPTS_DIR, user="root", group="root", mode=0o700),
            str(TRUSTED_CONFIG_DIR): _ensure_directory(
                TRUSTED_CONFIG_DIR, user="root", group="locus-gateway", mode=0o750),
            str(TRUSTED_CRED_DIR): _ensure_directory(
                TRUSTED_CRED_DIR, user="root", group="root", mode=0o700),
            str(TRUSTED_GW_STATE_DIR): _ensure_directory(
                TRUSTED_GW_STATE_DIR, user="locus-gateway", group="locus-gateway", mode=0o700),
            str(TRUSTED_DASH_STATE_DIR): _ensure_directory(
                TRUSTED_DASH_STATE_DIR, user="locus-dashboard", group="locus-dashboard", mode=0o700),
            str(TRUSTED_LOG_DIR): _ensure_directory(
                TRUSTED_LOG_DIR, user="locus-gateway", group="locus-logs", mode=0o750),
        }

        app_result = install_or_reuse_application(
            source_root=staged_source,
            app_parent=TRUSTED_APP_PARENT,
            release_id=release_id,
            expected_commit=source_commit,
            expected_artifact_identity=artifact_identity,
            require_root_ownership=True,
            build_venv=True,
            verify_service_users=("locus-gateway", "locus-dashboard"),
        )
        installed_app = Path(app_result["destination"])

        # LOC-R20-12: Provision human-operator group, tmpfiles, and runtime directory during preparation.
        op_prov_cfg = plan.get("operator_provisioning") if isinstance(plan.get("operator_provisioning"), Mapping) else {}
        op_provisioning = provision_human_operator_access(
            operator_user=str(op_prov_cfg.get("operator_user") or operator_user),
            installed_app=installed_app,
            operator_group=str(op_prov_cfg.get("operator_group") or "locus-operators"),
        )

        # Install or replace managed systemd templates from the verified installed release (LOC-R02, LOC-R20-02).
        baselines = plan.get("unit_template_baselines") if isinstance(plan.get("unit_template_baselines"), Mapping) else {}
        units: dict[str, Any] = {}
        for unit_name in ("locus-gateway@.service", "locus-dashboard@.service"):
            src_unit = installed_app / "ops/systemd" / unit_name
            dst_unit = TRUSTED_SYSTEMD_DIR / unit_name
            b_info = baselines.get(unit_name) if isinstance(baselines.get(unit_name), Mapping) else None
            if b_info and b_info.get("approved_candidate_sha256"):
                rec = replace_managed_unit(
                    source=src_unit,
                    destination=dst_unit,
                    expected_previous_sha256=b_info.get("expected_previous_sha256"),
                    approved_candidate_sha256=str(b_info["approved_candidate_sha256"]),
                    mode=0o644,
                )
                units[unit_name] = rec.to_dict()
            else:
                units[unit_name] = install_or_reuse_file(
                    source=src_unit,
                    destination=dst_unit,
                    mode=0o644,
                )

        temp_unit_dest = TRUSTED_RUNTIME_SYSTEMD_DIR / "locus-gateway-qualification@.service"
        root_receipt_path = TRUSTED_RECEIPTS_DIR / f"system-go-qualification-{release_id}.json"

        # Outer try/finally guarantees temporary unit cleanup even on failure (LOC-R14).
        try:
            units["locus-gateway-qualification@.service"] = install_or_reuse_file(
                source=installed_app / "ops/systemd/locus-gateway-qualification@.service",
                destination=temp_unit_dest,
                mode=0o644,
            )
            qual_conf = Path("/etc/locus-gateway-qualification") / release_id
            qual_cred_dir = qual_conf / "credentials"
            qual_cred_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            os.chown(qual_conf, 0, 0)
            os.chown(qual_cred_dir, 0, 0)
            key_path = qual_cred_dir / "provider-key"
            if not key_path.exists():
                fd = os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
                with os.fdopen(fd, "w", encoding="ascii") as out:
                    out.write("synthetic-" + secrets.token_urlsafe(32) + "\n")
                os.chown(key_path, 0, 0)
            env_path = qual_conf / "runtime.env"
            if not env_path.exists():
                fd = os.open(env_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "w", encoding="ascii") as out:
                    out.write(
                        "LOCUS_CAPACITY_MODE=go\n"
                        "LOCUS_PROVIDER_ID=freeinference\n"
                        "LOCUS_UPSTREAM=http://127.0.0.1:18771\n"
                        "LOCUS_UPSTREAMS=\n"
                        "LOCUS_ENVIRONMENT_PROVIDERS=\n"
                        "LOCUS_ALLOW_LOOPBACK_HTTP=1\n"
                        "LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH=1\n"
                        f"LOCUS_STATUS_API_KEY={secrets.token_urlsafe(32)}\n"
                    )
                os.chown(env_path, 0, 0)

            _run_checked(["systemctl", "daemon-reload"])

            # Run under trusted system /usr/bin/python3 with verified installed PYTHONPATH (LOC-R01).
            qual_out = _run_checked(
                [
                    str(TRUSTED_SYSTEM_PYTHON),
                    str(installed_app / "ops/qualify_system_go.py"),
                    "run-private-go",
                    "--release-id", release_id,
                    "--app-root", str(installed_app),
                    "--authority-binary", str(authority_binary),
                    "--report", str(root_receipt_path),
                ],
                timeout=120.0,
                env=_trusted_python_env(installed_app),
            )
            qual_receipt = json.loads(qual_out)
        finally:
            try:
                temp_unit_dest.unlink(missing_ok=True)
            finally:
                subprocess.run(["systemctl", "daemon-reload"], check=False, capture_output=True)

        if is_app_only_qual:
            prod_after = _capture_active_system_units()
        else:
            prod_after = {
                u: _capture_user_unit_snapshot(operator_user, u)
                for u in ("fi-gateway.service", "locus-dashboard.service")
            }
        if prod_before != prod_after:
            raise DeployExecutorError(
                "production services changed unexpectedly during qualification phase"
            )

        return {
            "schema": PLAN_SCHEMA,
            "phase": "qualification",
            "qualification_mode": qual_mode,
            "plan_sha256": plan["_plan_sha256"],
            "release_id": release_id,
            "identities": identities,
            "directories": directories,
            "operator_provisioning": op_provisioning,
            "application": app_result,
            "units": units,
            "qualification": qual_receipt,
            "receipt_stored_at": str(root_receipt_path),
            "production_untouched": True,
            "completed_unix": int(time.time()),
        }


def _publish_active_release_descriptor(
    *,
    release_id: str,
    application_root: Path,
    source_commit: str,
    artifact_identity: str,
    gateway_service_uid: int | None = None,
    descriptor_path: Path = TRUSTED_ACTIVE_RELEASE_DESCRIPTOR,
    operator_control_socket: Path = Path("/run/locus-operator/control.sock"),
    cli_protocol_version: int = 2,
) -> Path:
    """Atomically write the root-controlled active-application descriptor (LOC-R19-02)."""
    payload = {
        "schema_version": 1,
        "deployment_mode": "system_service",
        "release_id": release_id,
        "application_root": str(application_root),
        "source_commit": source_commit,
        "artifact_identity": artifact_identity.lower(),
        "cli_protocol_version": int(cli_protocol_version),
        "operator_control_socket": str(operator_control_socket),
        "gateway_service_uid": gateway_service_uid,
        "updated_unix": int(time.time()),
    }
    _write_json_atomic(descriptor_path, payload, mode=0o644)
    return descriptor_path


RECOVERABLE_JOURNAL_STATES = frozenset({
    "PREFLIGHT", "STAGED", "CHECKPOINTED", "DRAINING",
    "ACTIVATING_PAUSED", "ACTIVATED_PAUSED", "RECOVERY_REQUIRED",
})


def assert_recovery_preconditions(
    plan: Mapping[str, Any],
    journal_data: Mapping[str, Any],
    *,
    host_observations: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Verify an existing transaction is recoverable BEFORE resuming it (LOC-R35-002).

    Refuses to resume when:
    - the journal does not belong to the approved plan (digest mismatch),
    - the recorded candidate/rollback identities disagree with the plan,
    - the journal state is terminal (COMPLETE/ROLLED_BACK/SUPERSEDED) — a
      completed historical transaction must never be replayed as though it
      were an interrupted upgrade, or
    - the journal is missing entirely (nothing to recover).

    When host observations are supplied, an activation-intent journal whose
    candidate is NOT the active serving release additionally requires the
    caller to pass ``expect_resume_forward=False`` semantics upstream: this
    helper only REPORTS the mismatch (``forward_resume_matches_host``) so the
    operator decision (resume forward vs roll back) stays explicit.
    """
    plan_sha = str(plan.get("_plan_sha256") or "")
    release_id = str(plan.get("release_id") or "")
    problems: list[str] = []

    journal_plan_sha = str(journal_data.get("plan_sha256") or "")
    if journal_plan_sha and plan_sha and journal_plan_sha != plan_sha:
        problems.append(
            f"journal belongs to a DIFFERENT plan ({journal_plan_sha[:12]}); "
            "refusing to resume under this plan"
        )
    journal_release = str(journal_data.get("release_id") or "")
    if journal_release and release_id and journal_release != release_id:
        problems.append(
            f"journal candidate release {journal_release!r} != plan release {release_id!r}"
        )
    rb_ref = journal_data.get("rollback_reference")
    plan_rb = plan.get("rollback_release")
    if isinstance(rb_ref, Mapping) and isinstance(plan_rb, Mapping):
        if str(rb_ref.get("release_id") or "") != str(plan_rb.get("release_id") or ""):
            problems.append(
                "journal rollback target "
                f"{rb_ref.get('release_id')!r} != plan rollback target "
                f"{plan_rb.get('release_id')!r}"
            )

    state = str(journal_data.get("state") or "")
    if state in {"COMPLETE", "ROLLED_BACK", "SUPERSEDED"}:
        problems.append(
            f"journal is terminal (state={state}): a completed historical "
            "transaction is not an interrupted upgrade and must not be replayed"
        )
    if not journal_data:
        problems.append("no existing transaction journal: nothing to recover")

    forward_resume_matches_host = None
    if host_observations is not None:
        cand_active = bool(host_observations.get("candidate_gateway_active"))
        traffic = classify_candidate_traffic_exposure(journal_data)
        intent_exists = (
            "ACTIVATION_AUTHORIZED" in (journal_data.get("completed_stages") or [])
            or traffic != "TRAFFIC_NOT_POSSIBLE"
        )
        if intent_exists:
            forward_resume_matches_host = cand_active

    return {
        "recoverable": not problems,
        "problems": problems,
        "journal_state": state,
        "journal_transaction_id": str(journal_data.get("transaction_id") or ""),
        "traffic_exposure": classify_candidate_traffic_exposure(journal_data),
        "forward_resume_matches_host": forward_resume_matches_host,
    }


def classify_candidate_traffic_exposure(journal_data: Mapping[str, Any]) -> str:
    """Classify whether candidate may have accepted traffic (LOC-R21-05).

    Distinguishes:
    - ``TRAFFIC_OBSERVED``: activation completed or admission opening was observed.
    - ``TRAFFIC_MAY_HAVE_OCCURRED``: admission-opening intent was persisted,
      activation was authorized, or executor was interrupted mid-ACTIVATED.
    - ``TRAFFIC_NOT_POSSIBLE``: candidate never reached activation authorization
      or admission opening.
    """
    completed = set(journal_data.get("completed_stages") or [])
    state = str(journal_data.get("state") or "")
    if (
        "ACTIVATED" in completed
        or state in {"ACTIVATED", "SERVING", "COMPLETE"}
        or journal_data.get("admission_opened_observed") is True
    ):
        return "TRAFFIC_OBSERVED"
    if (
        journal_data.get("admission_open_intent_persisted") is True
        or journal_data.get("pending_stage") == "ACTIVATED"
        or "ACTIVATION_AUTHORIZED" in completed
        or state == "ACTIVATION_AUTHORIZED"
    ):
        return "TRAFFIC_MAY_HAVE_OCCURRED"
    return "TRAFFIC_NOT_POSSIBLE"


def build_rollback_verification_plan(plan: Mapping[str, Any]) -> dict[str, Any]:
    """Build the rollback verification plan from the previous release's approved recovery profile (LOC-R21-09)."""
    rb_meta = plan.get("rollback_release") if isinstance(plan.get("rollback_release"), Mapping) else {}
    recovery = plan.get("recovery_profile") if isinstance(plan.get("recovery_profile"), Mapping) else None
    if recovery is not None:
        rb_plan: dict[str, Any] = {
            **plan,
            "release_id": str(recovery.get("release_id") or rb_meta.get("release_id") or ""),
            "source_commit": str(recovery.get("source_commit") or rb_meta.get("commit") or ""),
            "artifact_identity": str(recovery.get("artifact_identity") or rb_meta.get("artifact_digest") or ""),
            "configured_routes": list(recovery.get("configured_routes") or plan.get("configured_routes") or []),
            "production_env": dict(recovery.get("production_env") or plan.get("production_env") or {}),
        }
        if recovery.get("expected_capacity_policy") is not None:
            rb_plan["expected_capacity_policy"] = dict(recovery["expected_capacity_policy"])
        return rb_plan
    return {
        **plan,
        "release_id": str(rb_meta.get("release_id") or ""),
        "source_commit": str(rb_meta.get("commit") or plan.get("source_commit") or ""),
        "artifact_identity": str(rb_meta.get("artifact_digest") or ""),
    }


def capture_and_verify_forward_state(
    *,
    transaction_id: str,
    source_release_id: str,
    destination_release_id: str,
    gateway_state_dir: Path = TRUSTED_GW_STATE_DIR,
    dashboard_state_dir: Path = TRUSTED_DASH_STATE_DIR,
    config_dir: Path = TRUSTED_CONFIG_DIR,
    authority_state_dir: Path = TRUSTED_AUTHORITY_STATE_DIR,
    snapshot_parent: Path = TRUSTED_SNAPSHOT_PARENT,
    authority_observation: Mapping[str, Any] | None = None,
    broker_observation: Mapping[str, Any] | None = None,
    required_domains: tuple[str, ...] = (
        "accounting",
        "client_credentials",
        "configuration",
        "dashboard_state",
        "authority_liabilities",
    ),
) -> StatePreservationReceipt:
    """Capture and verify all authoritative durable state domains forward for rollback (LOC-R20-06, LOC-R21-06).

    - Verifies the backed-up SQLite files themselves (integrity + expected domain tables).
    - Preserves the live Go authority WAL in place and requires independent
      authority/broker observation (never treating directory existence alone as proof
      of authority recovery).
    """
    snap_dir = snapshot_parent / f"rollback-forward-{int(time.time())}-{secrets.token_hex(4)}"
    snap_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(snap_dir, 0o700)

    verified_domains: list[str] = []
    domain_details: dict[str, Any] = {}
    accounting_ok = False
    schema_ok = True
    authority_ok = False

    def _verify_sqlite(path: Path, domain: str, *, backup_name: str | None = None, schema_key: str | None = None) -> bool:
        if path.is_symlink() or not path.is_file():
            return False
        expected_tables = _MIGRATION_DOMAIN_EXPECTED_TABLES.get(schema_key or domain)
        src_conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            chk = src_conn.execute("PRAGMA integrity_check").fetchone()
            if not chk or str(chk[0]).lower() != "ok":
                domain_details[domain] = {"status": "integrity_failed", "path": str(path)}
                return False
            tables = {
                str(r[0])
                for r in src_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                if r and r[0]
            }
            if not tables:
                domain_details[domain] = {"status": "empty_schema", "path": str(path)}
                return False
            if expected_tables and not (tables & expected_tables):
                domain_details[domain] = {
                    "status": "schema_incompatible",
                    "path": str(path),
                    "tables": sorted(tables),
                }
                return False
            if backup_name:
                dst = snap_dir / backup_name
                dst_conn = sqlite3.connect(str(dst))
                try:
                    src_conn.backup(dst_conn)
                finally:
                    dst_conn.close()
                os.chmod(dst, 0o600)
                # LOC-R21-06: Independently verify the BACKUP file itself!
                bk_conn = sqlite3.connect(f"file:{dst}?mode=ro", uri=True)
                try:
                    bk_chk = bk_conn.execute("PRAGMA integrity_check").fetchone()
                    if not bk_chk or str(bk_chk[0]).lower() != "ok":
                        domain_details[domain] = {"status": "backup_integrity_failed", "backup": str(dst)}
                        return False
                    bk_tables = {
                        str(r[0])
                        for r in bk_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                        if r and r[0]
                    }
                    if expected_tables and not (bk_tables & expected_tables):
                        domain_details[domain] = {"status": "backup_schema_incompatible", "backup": str(dst)}
                        return False
                finally:
                    bk_conn.close()
                domain_details[domain] = {
                    "status": "backed_up_and_verified",
                    "path": str(path),
                    "backup": str(dst),
                    "backup_verified": True,
                    "tables": sorted(tables),
                }
            else:
                domain_details[domain] = {
                    "status": "verified_in_place",
                    "path": str(path),
                    "tables": sorted(tables),
                }
            return True
        finally:
            src_conn.close()

    # 1. Accounting ledger (mandatory SQLite backup + backup verification + expected schema).
    ledger_src = gateway_state_dir / "ledger.sqlite3"
    if ledger_src.exists():
        if _verify_sqlite(ledger_src, "accounting", backup_name="ledger.sqlite3", schema_key="accounting"):
            verified_domains.append("accounting")
            accounting_ok = True
        else:
            schema_ok = False
    else:
        domain_details["accounting"] = {"status": "absent", "path": str(ledger_src)}

    # 2. Client identities & credentials.
    client_key_candidates = (
        gateway_state_dir / "client_keys.sqlite3",
        gateway_state_dir / "client_keys.json",
    )
    cred_verified = False
    for ck in client_key_candidates:
        if ck.exists():
            if ck.suffix == ".sqlite3":
                if _verify_sqlite(ck, "client_credentials", backup_name=ck.name, schema_key="client_keys"):
                    cred_verified = True
                else:
                    schema_ok = False
            elif not ck.is_symlink() and ck.is_file():
                json.loads(ck.read_text(encoding="utf-8"))
                domain_details["client_credentials"] = {"status": "verified_in_place", "path": str(ck)}
                cred_verified = True
    if cred_verified:
        verified_domains.append("client_credentials")
    else:
        domain_details["client_credentials"] = {"status": "verified_absent"}
        verified_domains.append("client_credentials")

    # 3. Batch jobs.
    batch_db = gateway_state_dir / "batch_jobs.sqlite3"
    if batch_db.exists():
        if _verify_sqlite(batch_db, "batch", backup_name="batch_jobs.sqlite3", schema_key="batch"):
            verified_domains.append("batch")
        else:
            schema_ok = False
    else:
        domain_details["batch"] = {"status": "verified_absent"}
        verified_domains.append("batch")

    # 4. Configuration and overrides.
    cfg_file = config_dir / "gateway.toml"
    if cfg_file.is_file() and not cfg_file.is_symlink():
        domain_details["configuration"] = {
            "status": "verified_in_place",
            "path": str(cfg_file),
            "sha256": _sha256_file(cfg_file),
        }
        verified_domains.append("configuration")
    else:
        domain_details["configuration"] = {"status": "missing", "path": str(cfg_file)}

    # 5. Dashboard durable state.
    dash_checked = False
    if dashboard_state_dir.is_dir() and not dashboard_state_dir.is_symlink():
        dash_ok = True
        for db_name, sk in (
            ("admin.sqlite3", "dashboard_admin"),
            ("telemetry.sqlite3", "dashboard_telemetry"),
            ("dashboard_telemetry.sqlite3", "dashboard_telemetry"),
        ):
            p = dashboard_state_dir / db_name
            if p.exists():
                if not _verify_sqlite(p, f"dashboard:{db_name}", schema_key=sk):
                    dash_ok = False
                    schema_ok = False
                else:
                    dash_checked = True
        if dash_ok:
            if not dash_checked:
                domain_details["dashboard_state"] = {"status": "verified_directory", "path": str(dashboard_state_dir)}
            verified_domains.append("dashboard_state")
    else:
        domain_details["dashboard_state"] = {"status": "absent", "path": str(dashboard_state_dir)}

    # 6. Authority durable state / liabilities (LOC-R21-06: WAL preserved in place AND
    #    independent authority/broker recovery observation required; dir listing alone is NOT proof!).
    if authority_state_dir.is_dir() and not authority_state_dir.is_symlink():
        wal_entries = [p.name for p in sorted(authority_state_dir.iterdir()) if not p.is_symlink()]
        if isinstance(authority_observation, Mapping):
            auth_healthy = (
                authority_observation.get("ok") is True
                or authority_observation.get("ready") is True
            )
            auth_epoch = authority_observation.get("epoch", authority_observation.get("authority_epoch"))
            rec_pending = authority_observation.get("recovery_pending", False)
            broker_match = True
            if isinstance(broker_observation, Mapping):
                b_det = (
                    broker_observation.get("detail")
                    if isinstance(broker_observation.get("detail"), Mapping)
                    else broker_observation
                )
                b_fp = str(b_det.get("policy_fingerprint") or "").lower()
                a_fp = str(authority_observation.get("policy_fingerprint") or "").lower()
                if a_fp and b_fp and a_fp != b_fp:
                    broker_match = False
            if auth_healthy and rec_pending is False and isinstance(auth_epoch, int) and auth_epoch > 0 and broker_match:
                authority_ok = True
                domain_details["authority_liabilities"] = {
                    "status": "durable_wal_preserved_and_authority_verified",
                    "path": str(authority_state_dir),
                    "entries": wal_entries,
                    "authority_epoch": auth_epoch,
                    "recovery_pending": False,
                }
                verified_domains.append("authority_liabilities")
            else:
                domain_details["authority_liabilities"] = {
                    "status": "authority_observation_unhealthy_or_mismatched",
                    "path": str(authority_state_dir),
                    "entries": wal_entries,
                }
        else:
            domain_details["authority_liabilities"] = {
                "status": "authority_observation_missing",
                "path": str(authority_state_dir),
                "entries": wal_entries,
            }
    else:
        domain_details["authority_liabilities"] = {"status": "absent", "path": str(authority_state_dir)}

    req_domains_ok = (
        set(required_domains).issubset(set(verified_domains))
        and accounting_ok
        and schema_ok
        and authority_ok
    )
    return StatePreservationReceipt(
        transaction_id=transaction_id,
        source_release_id=source_release_id,
        destination_release_id=destination_release_id,
        verified_domains=tuple(sorted(set(verified_domains))),
        schema_compatibility_verified=schema_ok,
        accounting_continuity_verified=accounting_ok,
        authority_recovery_verified=authority_ok,
        required_domains_verified=req_domains_ok,
        forward_snapshot_dir=str(snap_dir),
        domain_details=domain_details,
    )


def verify_rollback_qualification_gate(plan: Mapping[str, Any]) -> dict[str, Any]:
    """Enforce operational rollback qualification before cutover or upgrade (LOC-R20-07)."""
    rb = plan.get("rollback_release")
    rb_qual = plan.get("rollback_qualification_receipt")
    if not isinstance(rb, Mapping) or not rb.get("release_id"):
        raise DeployExecutorError("rollback_release metadata is missing (LOC-R15, LOC-R20-07)")
    if not isinstance(rb_qual, Mapping):
        raise DeployExecutorError("rollback qualification receipt is missing (LOC-R15, LOC-R20-07)")
    if rb_qual.get("passed") is not True or rb_qual.get("state_preserving_verified") is not True:
        raise DeployExecutorError("rollback qualification receipt is missing or failed (LOC-R15)")
    # LOC-R35-005 (follow-up): bind the receipt to the plan's release pair.
    # Wrong candidate/rollback IDs or a false outer summary never qualify.
    if rb_qual.get("rollback_release_id") is not None and \
            str(rb_qual["rollback_release_id"]) != str(rb["release_id"]):
        raise DeployExecutorError(
            "rollback qualification receipt rollback_release_id "
            f"{rb_qual['rollback_release_id']!r} does not match the plan's "
            f"rollback release {rb['release_id']!r} (LOC-R35-005)"
        )
    for outer_key in ("rollback_artifact_digest", "rollback_execution_environment_digest"):
        if rb_qual.get(outer_key) is not None and not (
            isinstance(rb_qual[outer_key], str) and _HEX64.fullmatch(rb_qual[outer_key].lower())
        ):
            raise DeployExecutorError(
                f"rollback qualification receipt {outer_key} is not a 64-hex digest (LOC-R35-005)"
            )
    # LOC-R35-005 (delta): the OUTER summary must agree with the verified
    # inner evidence. An outer digest that differs from the rollback
    # release's own artifact identity, or from the embedded rehearsal's
    # bound rollback digest, is a contradiction that would let a forged
    # outer summary qualify unrelated bytes.
    outer_rb_digest = rb_qual.get("rollback_artifact_digest")
    if outer_rb_digest is not None:
        if rb.get("artifact_digest") and outer_rb_digest.lower() != str(
            rb["artifact_digest"]
        ).lower():
            raise DeployExecutorError(
                "rollback qualification receipt rollback_artifact_digest "
                f"{outer_rb_digest!r} does not match the rollback release "
                f"artifact_digest {rb['artifact_digest']!r} (LOC-R35-005)"
            )
        if isinstance(rb_qual.get("rehearsal_receipt"), Mapping):
            inner = rb_qual["rehearsal_receipt"].get("rollback_artifact_digest")
            if isinstance(inner, str) and inner.lower() != outer_rb_digest.lower():
                raise DeployExecutorError(
                    "rollback qualification receipt outer rollback_artifact_digest "
                    f"{outer_rb_digest!r} contradicts the embedded rehearsal receipt "
                    f"rollback_artifact_digest {inner!r} (LOC-R35-005)"
                )
    # The embedded release-pair rehearsal receipt must be schema>=2 with
    # operational_rollback_verified=true (actual isolated rehearsal exercising
    # real gateway/dashboard readiness, authority protocol, and accounting
    # continuity). Compatibility-only receipts qualify the artifact as a
    # rollback TARGET; they do not satisfy this gate.
    rehearsal = rb_qual.get("rehearsal_receipt")
    rehearsal_ok = False
    if isinstance(rehearsal, Mapping):
        if rehearsal.get("operational_rollback_verified") is True:
            # LOC-R35-005 (follow-up): a receipt CLAIMING operational scope
            # must carry a complete affirmative summary. These strict checks
            # apply only to operational claims; compatibility receipts are
            # rejected below as COMPATIBILITY-ONLY.
            if rehearsal.get("passed") is not True:
                raise DeployExecutorError(
                    "embedded rehearsal receipt passed is not true (LOC-R35-005)"
                )
            if rehearsal.get("authority_protocol_verified") is not True:
                raise DeployExecutorError(
                    "embedded rehearsal receipt authority_protocol_verified is not true "
                    "(LOC-R35-005)"
                )
            # LOC-R35-005 (finding 04): the supported schema is the exact
            # integer 2. String "2", float 2.5 and bool values are coercible
            # fakes and must never satisfy an operational claim. An absent
            # schema defaults to 1 (compatibility-only, rejected below).
            raw_schema = rehearsal.get("schema_version")
            if raw_schema is not None and (
                isinstance(raw_schema, bool) or not isinstance(raw_schema, int) or raw_schema != 2
            ):
                raise DeployExecutorError(
                    f"embedded rehearsal receipt schema_version {raw_schema!r} is not "
                    "the exact integer 2 (LOC-R35-005)"
                )
            # LOC-R35-005 (finding 04): bind the receipt to BOTH releases and
            # BOTH artifacts. IDs and digests are REQUIRED on operational
            # receipts — absence is a rejection, not an unknown.
            cand = rehearsal.get("candidate_release_id")
            plan_cand = plan.get("release_id")
            if not cand:
                raise DeployExecutorError(
                    "embedded rehearsal receipt candidate_release_id is missing "
                    "(LOC-R35-005)"
                )
            if plan_cand and str(cand) != str(plan_cand):
                raise DeployExecutorError(
                    f"embedded rehearsal receipt candidate_release_id {cand!r} does not "
                    f"match the plan's release {plan_cand!r} (LOC-R35-005)"
                )
            rrb = rehearsal.get("rollback_release_id")
            if not rrb:
                raise DeployExecutorError(
                    "embedded rehearsal receipt rollback_release_id is missing "
                    "(LOC-R35-005)"
                )
            if str(rrb) != str(rb["release_id"]):
                raise DeployExecutorError(
                    f"embedded rehearsal receipt rollback_release_id {rrb!r} does not "
                    f"match the plan's rollback release {rb['release_id']!r} (LOC-R35-005)"
                )
            cand_digest = rehearsal.get("candidate_artifact_digest")
            if not isinstance(cand_digest, str) or not _HEX64.fullmatch(cand_digest.lower()):
                raise DeployExecutorError(
                    "embedded rehearsal receipt candidate_artifact_digest is missing "
                    "or not a 64-hex digest (LOC-R35-005)"
                )
            if plan.get("artifact_identity") and cand_digest.lower() != str(
                plan["artifact_identity"]
            ).lower():
                raise DeployExecutorError(
                    "embedded rehearsal receipt candidate_artifact_digest does not "
                    f"match the plan's artifact_identity {plan['artifact_identity']!r} "
                    "(LOC-R35-005)"
                )
            rb_digest = rehearsal.get("rollback_artifact_digest")
            if not isinstance(rb_digest, str) or not _HEX64.fullmatch(rb_digest.lower()):
                raise DeployExecutorError(
                    "embedded rehearsal receipt rollback_artifact_digest is missing "
                    "or not a 64-hex digest (LOC-R35-005)"
                )
            if rb.get("artifact_digest") and rb_digest.lower() != str(
                rb["artifact_digest"]
            ).lower():
                raise DeployExecutorError(
                    "embedded rehearsal receipt rollback_artifact_digest does not "
                    f"match the rollback release artifact_digest {rb['artifact_digest']!r} "
                    "(LOC-R35-005)"
                )
            env_digest = rehearsal.get("rollback_execution_environment_digest")
            if rb.get("execution_environment_digest"):
                if not isinstance(env_digest, str) or not _HEX64.fullmatch(env_digest.lower()):
                    raise DeployExecutorError(
                        "embedded rehearsal receipt rollback_execution_environment_digest "
                        "is missing or not a 64-hex digest (LOC-R35-005)"
                    )
                if env_digest.lower() != str(rb["execution_environment_digest"]).lower():
                    raise DeployExecutorError(
                        "embedded rehearsal receipt rollback_execution_environment_digest "
                        f"{env_digest!r} does not match the rollback release execution "
                        f"environment digest {rb['execution_environment_digest']!r} "
                        "(LOC-R35-005)"
                    )
            elif env_digest is not None and (
                not isinstance(env_digest, str) or not _HEX64.fullmatch(env_digest.lower())
            ):
                raise DeployExecutorError(
                    "embedded rehearsal receipt rollback_execution_environment_digest "
                    "is not a 64-hex digest (LOC-R35-005)"
                )
            # LOC-R35-005 (finding 04): operational isolation must be affirmatively
            # demonstrated — private ports, sockets, state dir and synthetic
            # credentials, with zero production authority or ledger contact.
            isolation = rehearsal.get("isolation")
            if not isinstance(isolation, Mapping):
                raise DeployExecutorError(
                    "embedded operational rehearsal receipt is missing the isolation "
                    "record (LOC-R35-005)"
                )
            for iso_flag in ("private_ports", "private_sockets", "private_state_dir",
                             "synthetic_credentials_only"):
                if isolation.get(iso_flag) is not True:
                    raise DeployExecutorError(
                        f"embedded operational rehearsal receipt isolation {iso_flag} "
                        "is not true (LOC-R35-005)"
                    )
            for prod_flag in ("production_authority_touched", "production_ledger_touched"):
                if isolation.get(prod_flag) is not False:
                    raise DeployExecutorError(
                        f"embedded operational rehearsal receipt isolation {prod_flag} "
                        "is not false (LOC-R35-005)"
                    )
        # The supported schema must be a LITERAL integer 2 in the ORIGINAL
        # receipt. A planner-added internal field (e.g.
        # ``_rehearsal_schema_version``) is derived evidence, never canonical
        # input: an original receipt that lacks schema_version is a
        # compatibility-only receipt, not an operational one (LOC-R35-005).
        rv_raw = rehearsal.get("schema_version")
        if isinstance(rv_raw, bool) or not isinstance(rv_raw, int) or rv_raw != 2:
            rv = 1
        else:
            rv = rv_raw
        rehearsal_ok = rv >= 2 and rehearsal.get("operational_rollback_verified") is True
        if rehearsal_ok:
            # LOC-R35-005 (follow-up): the standalone executor derives the
            # operational verdict independently — every operational predicate,
            # the compatibility booleans, accounting continuity and the
            # operational scope marker must be explicitly True. A False or
            # absent observation anywhere makes the receipt ineligible, and
            # the exact supported schema is required (not just >= 2).
            gate_booleans = (
                "state_schema_compatible",
                "authority_protocol_compatible",
                "post_rollback_gateway_ready",
                "post_rollback_dashboard_ready",
                "post_rollback_serving_observed",
                "candidate_gateway_ready_observed",
                "candidate_dashboard_ready_observed",
                "candidate_fenced_observed",
                "artifact_compatibility_verified",
                "import_compatibility_verified",
                "ledger_open_compatibility_verified",
                "accounting_continuity_verified",
            )
            contradiction = [
                k for k in gate_booleans
                if rehearsal.get(k) is not True
            ]
            scope_ok = rehearsal.get("rehearsal_scope") == "operational"
            if rv != 2:
                rehearsal_ok = False
            if contradiction or not scope_ok:
                raise DeployExecutorError(
                    "rollback rehearsal receipt is contradictory: operational_rollback_verified=true "
                    f"but unverified operational observations present: {contradiction}"
                    f"{'' if scope_ok else '; rehearsal_scope is not operational'} "
                    "(LOC-R35-005)"
                )
            # An operational approval is only meaningful for a bounded time
            # after the actual rehearsal. Reject missing, stale, or future
            # ``rehearsed_unix`` timestamps: a receipt whose rehearsal time
            # is unknown cannot be age-bound, and a future-dated one is
            # forged (LOC-R35-005). Allowance: 30 days of rehearsal
            # validity with a 10-minute clock-skew tolerance.
            REHEARSAL_MAX_AGE_S = 30 * 24 * 3600
            REHEARSAL_CLOCK_SKEW_S = 600
            rehearsed = rehearsal.get("rehearsed_unix")
            if isinstance(rehearsed, bool) or not isinstance(rehearsed, int):
                raise DeployExecutorError(
                    "embedded operational rehearsal receipt is missing a "
                    "rehearsed_unix timestamp; the rehearsal age cannot be "
                    "verified (LOC-R35-005)"
                )
            now_unix = int(time.time())
            if rehearsed > now_unix + REHEARSAL_CLOCK_SKEW_S:
                raise DeployExecutorError(
                    f"embedded operational rehearsal receipt is dated in the "
                    f"future (rehearsed_unix={rehearsed}); refusing an "
                    "unreliable operational approval (LOC-R35-005)"
                )
            if now_unix - rehearsed > REHEARSAL_MAX_AGE_S:
                raise DeployExecutorError(
                    "embedded operational rehearsal receipt is stale: "
                    f"rehearsed_unix={rehearsed} is older than the "
                    f"{REHEARSAL_MAX_AGE_S}s operational-rehearsal validity "
                    "window (LOC-R35-005)"
                )
    if not rehearsal_ok:
        raise DeployExecutorError(
            "rollback qualification is COMPATIBILITY-ONLY: the embedded release-pair "
            "rehearsal receipt does not demonstrate actual operational rollback "
            "(schema>=2 with operational_rollback_verified=true required; LOC-R35-004/005). "
            "Run the strengthened isolated release-pair rehearsal before cutover."
        )
    if rb_qual.get("rollback_release_operationally_qualified") is not True:
        raise DeployExecutorError(
            "rollback release is NOT operationally qualified "
            "(rollback_release_operationally_qualified != True; LOC-R20-07)"
        )
    if plan.get("phase") == "upgrade":
        prev_rel = plan.get("previous_release_id")
        if prev_rel and rb.get("release_id") != prev_rel:
            raise DeployExecutorError(
                f"upgrade rollback target {rb.get('release_id')!r} does not match "
                f"previous serving release {prev_rel!r} (LOC-R20-07)"
            )
    return {
        "gate_passed": True,
        "rollback_release_id": str(rb["release_id"]),
        "rollback_release_operationally_qualified": True,
    }


def _is_verified_artifact_or_check(result: Any) -> bool:
    """Adapt artifact-verification and check results to a strict boolean contract (LOC-R20-04)."""
    if not isinstance(result, Mapping):
        return False
    if "verified" in result:
        return result.get("verified") is True
    if result.get("state") == "verified":
        return True
    if result.get("artifact_identity") and not result.get("problems"):
        return True
    return False


def execute_operational_rollback(
    *,
    plan: Mapping[str, Any],
    journal_data: Mapping[str, Any],
    reason: str,
    fence_candidate_fn: Callable[[], bool],
    verify_rollback_target_fn: Callable[[Mapping[str, Any]], dict[str, Any]],
    capture_post_cutover_state_fn: Callable[[], Any] | None = None,
    restore_units_fn: Callable[[Mapping[str, Any]], dict[str, Any]] | None = None,
    start_rollback_services_fn: Callable[[str], dict[str, Any]],
    verify_restored_gateway_fn: Callable[[str], dict[str, Any]],
    verify_restored_dashboard_fn: Callable[[str], dict[str, Any]],
    resume_rollback_gateway_fn: Callable[[str], dict[str, Any]] | None = None,
    enable_rollback_services_fn: Callable[[str], dict[str, Any]] | None = None,
    publish_active_descriptor_fn: Callable[[Mapping[str, Any]], None] | None = None,
    inspect_failure_state_fn: Callable[[str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Execute verified, state-preserving operational rollback (LOC-R19-08, LOC-R20-04/05/06).

    Recovery ordering:
    1. Fence and quiesce failed candidate.
    2. Capture and verify current authoritative state (never assuming preservation without evidence).
    3. Verify rollback release compatibility and execution environment.
    4. Restore approved previous service configuration when replaced.
    5. Start rollback services paused and disabled for boot.
    6. Verify identity, policy, state, and dashboard operation (requiring explicit verified=True).
    7. Authorize and resume admission.
    8. Verify serving readiness, then enable services.
    9. Publish restored active-release descriptor.
    """
    traffic_exposure = classify_candidate_traffic_exposure(journal_data)
    accepted_traffic = traffic_exposure != "TRAFFIC_NOT_POSSIBLE"
    preserved_snapshot = (
        journal_data.get("receipts", {}).get("STATE_SNAPSHOT_VERIFIED") or {}
    ).get("snapshot_dir")

    fenced = bool(fence_candidate_fn())
    rollback_meta = plan.get("rollback_release")
    if not fenced:
        return {
            "restored": False,
            "fenced": False,
            "gateway_port_unbound": False,
            "candidate_accepted_traffic": accepted_traffic,
            "traffic_exposure": traffic_exposure,
            "rollback_mode": "fence_failed",
            "reason": reason,
            "preserved_snapshot": preserved_snapshot,
        }

    if not isinstance(rollback_meta, Mapping) or not rollback_meta.get("release_id"):
        return {
            "restored": False,
            "fenced": True,
            "gateway_port_unbound": True,
            "candidate_accepted_traffic": accepted_traffic,
            "traffic_exposure": traffic_exposure,
            "rollback_mode": "fence_only_no_rollback_release",
            "reason": reason,
            "preserved_snapshot": preserved_snapshot,
        }

    rollback_id = str(rollback_meta["release_id"])
    # LOC-R20-04 & LOC-R21-04: All preservation claims default to False until independently established,
    # and state preservation is an ENFORCEABLE GATE whenever traffic may have occurred!
    forward_capture: dict[str, Any] = {
        "performed": False,
        "preserves_post_cutover_usage": False,
        "preserves_client_credentials": False,
        "preserves_authority_liabilities": False,
        "schema_compatibility_verified": False,
        "accounting_continuity_verified": False,
        "authority_recovery_verified": False,
        "required_domains_verified": False,
        "verified_domains": [],
    }
    rollback_services_started = False
    restored_units: dict[str, Any] = {}
    try:
        # 2. Capture and verify current authoritative state forward (MANDATORY GATE when traffic may have occurred).
        if accepted_traffic:
            if capture_post_cutover_state_fn is None:
                forward_capture["capture_omitted"] = True
                raise RollbackVerificationError(
                    f"state preservation capture is required when traffic exposure is {traffic_exposure} (LOC-R21-04)"
                )
            raw_cap = capture_post_cutover_state_fn()
            cap = raw_cap.to_dict() if isinstance(raw_cap, StatePreservationReceipt) else dict(raw_cap or {})
            verified_domains = list(cap.get("verified_domains") or [])
            acct_ok = bool(cap.get("accounting_continuity_verified"))
            schema_ok = bool(cap.get("schema_compatibility_verified"))
            auth_ok = bool(cap.get("authority_recovery_verified"))
            req_ok = cap.get("required_domains_verified")
            if req_ok is None:
                req_ok = acct_ok and schema_ok and auth_ok
            creds_ok = "client_credentials" in verified_domains and schema_ok
            forward_capture = {
                **cap,
                "performed": True,
                "verified_domains": verified_domains,
                "schema_compatibility_verified": schema_ok,
                "accounting_continuity_verified": acct_ok,
                "authority_recovery_verified": auth_ok,
                "required_domains_verified": bool(req_ok),
                "preserves_post_cutover_usage": acct_ok and schema_ok,
                "preserves_client_credentials": creds_ok,
                "preserves_authority_liabilities": auth_ok,
            }
            if not req_ok:
                raise RollbackVerificationError(
                    "required durable state domains are unverified (LOC-R21-04)"
                )
            if not schema_ok:
                raise RollbackVerificationError(
                    "rollback state schema compatibility is unverified (LOC-R21-04)"
                )
            if not acct_ok:
                raise RollbackVerificationError(
                    "accounting continuity is unverified (LOC-R21-04)"
                )
            if not auth_ok:
                raise RollbackVerificationError(
                    "authority recovery is unverified (LOC-R21-04)"
                )

        # 3. Verify rollback target explicitly (LOC-R20-04).
        target_verification = verify_rollback_target_fn(rollback_meta)
        if not _is_verified_artifact_or_check(target_verification):
            raise RollbackVerificationError("rollback target is not verified")

        # 4. Restore approved previous service templates if replaced.
        if restore_units_fn is not None:
            restored_units = restore_units_fn(journal_data)

        # 5. Start rollback services (paused and disabled in real adapter).
        start_res = start_rollback_services_fn(rollback_id)
        rollback_services_started = True

        # 6. Explicitly validate restored gateway and dashboard verification results (LOC-R20-04).
        gw_verified = verify_restored_gateway_fn(rollback_id)
        if not isinstance(gw_verified, Mapping) or gw_verified.get("verified") is not True:
            raise RollbackVerificationError("restored gateway verification failed")

        dash_verified = verify_restored_dashboard_fn(rollback_id)
        if not isinstance(dash_verified, Mapping) or dash_verified.get("verified") is not True:
            raise RollbackVerificationError("restored dashboard verification failed")

        # 7. Authorize and resume admission when paused-start adapter is wired (LOC-R20-05).
        resume_res: dict[str, Any] | None = None
        if resume_rollback_gateway_fn is not None:
            resume_res = resume_rollback_gateway_fn(rollback_id)
            if not isinstance(resume_res, Mapping) or resume_res.get("ready") is not True:
                raise RollbackVerificationError("restored gateway serving readiness failed after resume")

        # 8. Enable rollback services ONLY after full verification & serving readiness pass (LOC-R20-05).
        enable_res: dict[str, Any] | None = None
        if enable_rollback_services_fn is not None:
            enable_res = enable_rollback_services_fn(rollback_id)

        # 9. Publish restored active-release descriptor (failure here must NOT return restored=True!).
        if publish_active_descriptor_fn is not None:
            publish_active_descriptor_fn(rollback_meta)

        return {
            "restored": True,
            "fenced": True,
            "gateway_port_unbound": False,
            "restored_release_id": rollback_id,
            "candidate_accepted_traffic": accepted_traffic,
            "rollback_mode": (
                "state_preserving_operational_rollback"
                if accepted_traffic
                else "pre_activation_operational_rollback"
            ),
            "forward_state_preservation": forward_capture,
            "rollback_target_verification": target_verification,
            "restored_units": restored_units,
            "restored_services": start_res,
            "restored_gateway_verification": gw_verified,
            "restored_dashboard_verification": dash_verified,
            "restored_resume_readiness": resume_res,
            "restored_enabled_services": enable_res,
            "reason": reason,
            "preserved_snapshot": preserved_snapshot,
        }
    except Exception as exc:
        # LOC-R20-05: Inspect actual host state on failure before claiming fenced/unbound!
        observed_fenced = not rollback_services_started
        observed_unbound = not rollback_services_started
        failure_state: dict[str, Any] | None = None
        if inspect_failure_state_fn is not None:
            try:
                failure_state = inspect_failure_state_fn(rollback_id)
                observed_fenced = bool(failure_state.get("fenced"))
                observed_unbound = bool(failure_state.get("gateway_port_unbound"))
            except Exception as insp_exc:
                failure_state = {"inspection_error": str(insp_exc)}
                observed_fenced = False
                observed_unbound = False
        return {
            "restored": False,
            "fenced": observed_fenced,
            "gateway_port_unbound": observed_unbound,
            "rollback_services_were_started": rollback_services_started,
            "failure_host_state": failure_state,
            "attempted_rollback_release_id": rollback_id,
            "candidate_accepted_traffic": accepted_traffic,
            "rollback_mode": "rollback_restoration_failed_fenced" if observed_fenced else "rollback_restoration_failed_unverified_host_state",
            "forward_state_preservation": forward_capture,
            "restoration_error": str(exc)[:300],
            "reason": reason,
            "preserved_snapshot": preserved_snapshot,
        }


def inspect_deployment_status(
    *,
    journal_path: Path = TRUSTED_CUTOVER_JOURNAL,
    descriptor_path: Path = TRUSTED_ACTIVE_RELEASE_DESCRIPTOR,
    observe_live_fn: Callable[[], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Read-only status separating historical transaction record from live serving state (LOC-R19-09)."""
    historical: dict[str, Any] = {"present": False, "state": "NONE"}
    if journal_path.is_file() and not journal_path.is_symlink():
        try:
            jdata = json.loads(journal_path.read_text(encoding="utf-8"))
            historical = {
                "present": True,
                "path": str(journal_path),
                "state": jdata.get("state"),
                "stage": jdata.get("stage"),
                "operation": jdata.get("operation", "cutover"),
                "release_id": jdata.get("release_id"),
                "previous_release_id": jdata.get("previous_release_id"),
                "plan_sha256": jdata.get("plan_sha256"),
                "completed_stages": list(jdata.get("completed_stages") or []),
                "updated_unix": jdata.get("updated_unix"),
                "immutable_terminal": jdata.get("state") in {"COMPLETE", "ROLLED_BACK", "SUPERSEDED"},
            }
        except (OSError, ValueError) as exc:
            historical = {"present": True, "state": "UNREADABLE", "error": type(exc).__name__}

    if observe_live_fn is not None:
        current_serving = observe_live_fn()
    else:
        current_serving = _observe_live_serving_state(
            release_id=historical.get("release_id"),
            descriptor_path=descriptor_path,
        )
    return {
        "schema_version": 1,
        "observed_unix": int(time.time()),
        "historical_transaction": historical,
        "current_serving_state": current_serving,
    }


def _observe_live_serving_state(
    *,
    release_id: str | None = None,
    descriptor_path: Path = TRUSTED_ACTIVE_RELEASE_DESCRIPTOR,
) -> dict[str, Any]:
    """Read-only live operational observation (never mutates journal or services)."""
    active_release: str | None = release_id
    descriptor_present = False
    if descriptor_path.is_file() and not descriptor_path.is_symlink():
        try:
            desc = json.loads(descriptor_path.read_text(encoding="utf-8"))
            if isinstance(desc, dict) and desc.get("release_id"):
                descriptor_present = True
                active_release = str(desc["release_id"])
        except (OSError, ValueError):
            pass

    def _unit_active(unit: str) -> str:
        res = subprocess.run(
            ["systemctl", "is-active", unit],
            capture_output=True, text=True, check=False, timeout=5,
        )
        return res.stdout.strip() or "unknown"

    gw_unit = f"locus-gateway@{active_release}.service" if active_release else None
    dash_unit = f"locus-dashboard@{active_release}.service" if active_release else None
    units = {
        "locus-concurrencyd.service": _unit_active("locus-concurrencyd.service"),
        "locus-operator-broker.service": _unit_active("locus-operator-broker.service"),
    }
    if gw_unit:
        units[gw_unit] = _unit_active(gw_unit)
    if dash_unit:
        units[dash_unit] = _unit_active(dash_unit)

    readiness_http = None
    readiness_ok = False
    admission_state = "unknown"
    go_available = None
    try:
        conn = http.client.HTTPConnection("127.0.0.1", 18769, timeout=2.0)
        try:
            conn.request("GET", "/__locus_gateway_readiness")
            resp = conn.getresponse()
            readiness_http = resp.status
            body = json.loads(resp.read().decode("utf-8", errors="replace"))
            admission_state = str((body.get("admission") or {}).get("state") or "unknown")
            go_sec = body.get("go_authority") or {}
            go_available = go_sec.get("available")
            readiness_ok = (
                resp.status == 200
                and admission_state == "ready"
                and go_sec.get("available") is True
                and go_sec.get("blocking") is False
            )
        finally:
            conn.close()
    except Exception:
        readiness_ok = False

    dashboard_http = None
    dashboard_ok = False
    try:
        conn = http.client.HTTPConnection("127.0.0.1", 18800, timeout=2.0)
        try:
            conn.request("GET", "/")
            resp = conn.getresponse()
            resp.read()
            dashboard_http = resp.status
            dashboard_ok = resp.status in (200, 302)
        finally:
            conn.close()
    except Exception:
        dashboard_ok = False

    all_units_active = bool(units) and all(v == "active" for v in units.values())
    operational = all_units_active and readiness_ok and dashboard_ok
    return {
        "operational": operational,
        "active_release_id": active_release,
        "active_release_descriptor_present": descriptor_present,
        "units": units,
        "gateway_readiness_http": readiness_http,
        "gateway_admission_state": admission_state,
        "go_authority_available": go_available,
        "gateway_readiness_ok": readiness_ok,
        "dashboard_http": dashboard_http,
        "dashboard_ok": dashboard_ok,
        "operator_socket_present": (TRUSTED_OPERATOR_SOCKET_DIR / "control.sock").exists(),
    }


def verify_live_deployment(
    *,
    journal_path: Path = TRUSTED_CUTOVER_JOURNAL,
    descriptor_path: Path = TRUSTED_ACTIVE_RELEASE_DESCRIPTOR,
    expect_release_id: str | None = None,
    observe_live_fn: Callable[[], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Fresh read-only live verification; NEVER treats a COMPLETE journal as proof of health (LOC-R19-09)."""
    status = inspect_deployment_status(
        journal_path=journal_path,
        descriptor_path=descriptor_path,
        observe_live_fn=observe_live_fn,
    )
    live = status["current_serving_state"]
    problems: list[str] = []
    if live.get("operational") is not True:
        problems.append("live_serving_state_not_operational")
    if live.get("gateway_readiness_ok") is not True:
        problems.append("gateway_readiness_failed")
    if live.get("dashboard_ok") is not True:
        problems.append("dashboard_health_failed")
    if expect_release_id and live.get("active_release_id") != expect_release_id:
        problems.append(
            f"active_release_mismatch:{live.get('active_release_id')}!={expect_release_id}"
        )
    return {
        **status,
        "verified": len(problems) == 0,
        "problems": problems,
    }


def build_real_cutover_host_ops() -> CutoverHostOps:
    """Wire CutoverHostOps to real systemd, filesystem, and authenticated control boundaries."""

    def _boot_id() -> str:
        return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()

    def _install_app(plan: Mapping[str, Any]) -> dict[str, Any]:
        return install_or_reuse_application(
            source_root=Path(plan["staged_source"]),
            app_parent=TRUSTED_APP_PARENT,
            release_id=str(plan["release_id"]),
            expected_commit=str(plan["source_commit"]),
            expected_artifact_identity=str(plan["artifact_identity"]),
            require_root_ownership=True,
            build_venv=True,
            verify_service_users=("locus-gateway", "locus-dashboard"),
        )

    def _verify_qualification(plan: Mapping[str, Any], app_res: dict[str, Any]) -> dict[str, Any]:
        release_id = str(plan["release_id"])
        installed_app = Path(app_res["destination"])
        receipt_path = TRUSTED_RECEIPTS_DIR / f"system-go-qualification-{release_id}.json"
        if not receipt_path.is_file():
            raise DeployExecutorError(
                f"root-owned Phase 1 qualification receipt missing at {receipt_path}; "
                "run Phase 1 qualification first"
            )
        gw_uid = pwd.getpwnam("locus-gateway").pw_uid
        env_digest = str((app_res.get("execution_environment") or {}).get("execution_environment_digest") or "")
        code = (
            "import json, pathlib; "
            "from ops.qualify_system_go import validate_qualification_receipt; "
            f"r = json.loads(pathlib.Path({str(receipt_path)!r}).read_text()); "
            f"out = validate_qualification_receipt(r, expected_release_id={release_id!r}, "
            f"expected_commit={str(plan['source_commit'])!r}, "
            f"expected_artifact_digest={str(plan['artifact_identity'])!r}, "
            f"expected_env_digest={env_digest!r}, expected_service_uid={gw_uid!r}); "
            "print(json.dumps(out, sort_keys=True))"
        )
        out = _run_checked(
            [str(TRUSTED_SYSTEM_PYTHON), "-c", code],
            timeout=15.0,
            env=_trusted_python_env(installed_app),
        )
        return json.loads(out)

    def _verify_rollback_release(plan: Mapping[str, Any]) -> dict[str, Any]:
        gate = verify_rollback_qualification_gate(plan)
        rb = plan["rollback_release"]
        rb_root = Path(rb["recovery_reference"])
        verified = verify_release_root_independently(
            rb_root,
            expected_release_id=str(rb["release_id"]),
            expected_commit=str(rb["commit"]),
            expected_artifact_identity=str(rb["artifact_digest"]),
        )
        return {"verified": True, "qualification_gate": gate, "rollback_release": rb, "artifact_check": verified}

    def _install_units_and_creds(plan: Mapping[str, Any], installed_app: Path) -> dict[str, Any]:
        # LOC-R20-02: Authorized digest-pinned managed unit replacement (preserving strict install_or_reuse_file).
        baselines = plan.get("unit_template_baselines") if isinstance(plan.get("unit_template_baselines"), Mapping) else {}
        unit_receipts: dict[str, Any] = {}
        for unit_name in ("locus-gateway@.service", "locus-dashboard@.service"):
            src_unit = installed_app / "ops/systemd" / unit_name
            dst_unit = TRUSTED_SYSTEMD_DIR / unit_name
            b_info = baselines.get(unit_name) if isinstance(baselines.get(unit_name), Mapping) else None
            if b_info and b_info.get("approved_candidate_sha256"):
                rec = replace_managed_unit(
                    source=src_unit,
                    destination=dst_unit,
                    expected_previous_sha256=b_info.get("expected_previous_sha256"),
                    approved_candidate_sha256=str(b_info["approved_candidate_sha256"]),
                    mode=0o644,
                )
                unit_receipts[unit_name] = rec.to_dict()
            else:
                unit_receipts[unit_name] = install_or_reuse_file(
                    source=src_unit,
                    destination=dst_unit,
                    mode=0o644,
                )

        # LOC-R20-12: Provision human-operator group, tmpfiles, and runtime dir before fencing.
        op_prov_cfg = plan.get("operator_provisioning") if isinstance(plan.get("operator_provisioning"), Mapping) else {}
        op_provisioning = provision_human_operator_access(
            operator_user=str(op_prov_cfg.get("operator_user") or plan["operator_user"]),
            installed_app=installed_app,
            operator_group=str(op_prov_cfg.get("operator_group") or "locus-operators"),
        )

        # LOC-R20-14: For system-service upgrades, preserve canonical root-owned system credentials;
        # NEVER re-import obsolete user-home credentials!
        if plan.get("phase") == "upgrade":
            cred_actions = verify_system_credential_inventory(
                list(plan["configured_routes"]),
                cred_dir=TRUSTED_CRED_DIR,
                require_root_owned=True,
            )
        else:
            op_home = Path(pwd.getpwnam(str(plan["operator_user"])).pw_dir)
            cred_src_dir = op_home / ".config/locus/credentials"
            cred_actions = {}
            for route in sorted(set(plan["configured_routes"])):
                cred_name = TRUSTED_PROVIDER_CREDENTIALS[route]
                cred_actions[cred_name] = install_or_reuse_file(
                    source=cred_src_dir / cred_name,
                    destination=TRUSTED_CRED_DIR / cred_name,
                    mode=0o400,
                    owner_uid=0,
                    owner_gid=0,
                )
        gw_unit = f"locus-gateway@{plan['release_id']}.service"
        dropin_dir = TRUSTED_SYSTEMD_DIR / f"{gw_unit}.d"
        _write_text_atomic(
            dropin_dir / "10-provider-credentials.conf",
            render_typed_credentials_dropin(list(plan["configured_routes"])),
            mode=0o644,
        )
        _write_text_atomic(
            dropin_dir / "20-production-env.conf",
            render_typed_production_env_dropin(plan["production_env"]),
            mode=0o644,
        )
        return {
            "units": unit_receipts,
            "credentials": cred_actions,
            "operator_provisioning": op_provisioning,
        }

    def _fence_legacy_ingress(plan: Mapping[str, Any]) -> dict[str, Any]:
        installed_app = TRUSTED_APP_PARENT / str(plan["release_id"])
        if plan.get("phase") == "upgrade":
            # LOC-R19-05: System-service upgrade fences the active system gateway directly.
            secret_path = TRUSTED_GW_STATE_DIR / "status_secret"
            if not secret_path.is_file():
                raise DeployExecutorError("system status_secret unavailable; cannot fence ingress")
            sys_sock = Path("/run/locus-gateway/control.sock")
            st0, body0 = _authenticated_gateway_get(18769, "/__locus_gateway_status", secret_path)
            if st0 != 200:
                raise DeployExecutorError(f"authenticated status failed during upgrade fence (HTTP {st0})")
            if body0.get("draining") is not True:
                _control_socket_command(
                    installed_app, "locus-gateway", sys_sock, "pause",
                    state_dir=TRUSTED_GW_STATE_DIR,
                )
        else:
            op_user = str(plan["operator_user"])
            op_home = Path(pwd.getpwnam(op_user).pw_dir)
            secret_path = op_home / ".local/state/locus/status_secret"
            if not secret_path.is_file():
                raise DeployExecutorError("legacy status_secret unavailable; cannot fence ingress")
            legacy_sock = op_home / ".local/state/locus/control.sock"
            st0, body0 = _authenticated_gateway_get(18769, "/__locus_gateway_status", secret_path)
            if st0 != 200:
                raise DeployExecutorError(f"authenticated status failed during fence (HTTP {st0})")
            if body0.get("draining") is not True:
                _control_socket_command(installed_app, op_user, legacy_sock, "pause")
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            st, body = _authenticated_gateway_get(18769, "/__locus_gateway_status", secret_path)
            if st != 200:
                raise DeployExecutorError(f"authenticated status failed during fence (HTTP {st})")
            draining = body.get("draining")
            active = body.get("gateway_wide_active")
            queued = body.get("queued")
            if draining is True and active == 0 and queued == 0:
                return {"fenced": True, "active": 0, "queued": 0, "state": "draining"}
            time.sleep(0.25)
        raise DeployExecutorError("active gateway did not drain to active=0, queued=0 within 30s")

    def _quiesce_legacy_writers(plan: Mapping[str, Any]) -> dict[str, Any]:
        if plan.get("phase") == "upgrade":
            # LOC-R19-05: Stop & disable the previous system-service release cleanly.
            prev_rel = str(plan["previous_release_id"])
            prev_gw = f"locus-gateway@{prev_rel}.service"
            prev_dash = f"locus-dashboard@{prev_rel}.service"
            _run_checked(["systemctl", "stop", prev_dash, prev_gw], timeout=60.0)
            _run_checked(["systemctl", "disable", prev_dash, prev_gw], timeout=30.0)
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                if not _port_is_listening(18769):
                    break
                time.sleep(0.2)
            else:
                raise DeployExecutorError("previous system gateway port 18769 did not quiesce")
            return {
                "schema": 1,
                "previous_release_id": prev_rel,
                "stopped_units": [prev_gw, prev_dash],
                "writers_stopped": True,
                "ingress_fenced": True,
                "active_requests": 0,
                "queued_requests": 0,
                "captured_unix": int(time.time()),
            }

        op_user = str(plan["operator_user"])
        op_home = Path(pwd.getpwnam(op_user).pw_dir)
        user_sc = ["systemctl", f"--machine={op_user}@.host", "--user"]
        legacy_pids: list[int] = []
        cgroups: list[str] = []
        for u in ("fi-gateway.service", "locus-dashboard.service"):
            snap = _capture_user_unit_snapshot(op_user, u)
            pid = int(snap.get("MainPID") or "0")
            if pid > 0:
                legacy_pids.append(pid)
            if snap.get("ControlGroup"):
                cgroups.append(snap["ControlGroup"])

        # check=True: stop/disable failure MUST abort migration (LOC-R03)!
        _run_checked(user_sc + ["stop", "fi-gateway.service", "locus-dashboard.service"], timeout=60.0)
        _run_checked(user_sc + ["disable", "fi-gateway.service", "locus-dashboard.service"], timeout=30.0)

        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            alive = [p for p in legacy_pids if _pid_alive(p)]
            cg_alive = [p for cg in cgroups for p in _cgroup_pids(cg)]
            if not alive and not cg_alive and not _port_is_listening(18769):
                break
            time.sleep(0.2)
        else:
            raise DeployExecutorError("legacy writer processes or port 18769 did not quiesce")

        # Archive and remove surviving 30-candidate.conf.
        dropin_30 = op_home / ".config/systemd/user/fi-gateway.service.d/30-candidate.conf"
        TRUSTED_SNAPSHOT_PARENT.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chown(TRUSTED_SNAPSHOT_PARENT, 0, 0)
        if dropin_30.is_file():
            shutil.copy2(dropin_30, TRUSTED_SNAPSHOT_PARENT / f"30-candidate.conf.archived-{int(time.time())}")
            dropin_30.unlink()
            _run_checked(user_sc + ["daemon-reload"], timeout=15.0)

        legacy_journal = op_home / ".local/state/locus/deployment-transaction.json"
        return {
            "schema": 1,
            "journal_sha256": _sha256_file(legacy_journal),
            "expected_pids": sorted(set(legacy_pids)),
            "live_writer_pids": [],
            "writers_stopped": True,
            "ingress_fenced": True,
            "active_requests": 0,
            "queued_requests": 0,
            "background_workers_stopped": True,
            "captured_unix": int(time.time()),
        }

    def _snapshot_state(plan: Mapping[str, Any], installed_app: Path, q_receipt: dict[str, Any]) -> dict[str, Any]:
        op_home = Path(pwd.getpwnam(str(plan["operator_user"])).pw_dir)
        legacy_journal = op_home / ".local/state/locus/deployment-transaction.json"
        snap_dir = TRUSTED_SNAPSHOT_PARENT / f"{plan['release_id']}-{int(time.time())}"
        work_dir = Path(tempfile.mkdtemp(prefix="locus-snap-", dir="/run"))
        os.chmod(work_dir, 0o700)
        try:
            inv_file = work_dir / "inventory.json"
            inv_file.write_text(json.dumps(plan["state_inventory"], sort_keys=True), encoding="utf-8")
            q_file = work_dir / "quiescence.json"
            q_file.write_text(json.dumps(q_receipt, sort_keys=True), encoding="utf-8")
            _run_checked(
                [
                    str(TRUSTED_SYSTEM_PYTHON),
                    str(installed_app / "ops/migrate_locus_state.py"),
                    "prepare",
                    "--inventory", str(inv_file),
                    "--snapshot", str(snap_dir),
                    "--journal", str(legacy_journal),
                    "--quiescence-receipt", str(q_file),
                    "--require-quiescence-receipt",
                ],
                timeout=300.0,
                env=_trusted_python_env(installed_app),
            )
            return {"snapshot_dir": str(snap_dir), "verified": True}
        finally:
            shutil.rmtree(work_dir, ignore_errors=True)

    def _migrate_state(plan: Mapping[str, Any], installed_app: Path, q_receipt: dict[str, Any], snap_res: dict[str, Any]) -> dict[str, Any]:
        op_home = Path(pwd.getpwnam(str(plan["operator_user"])).pw_dir)
        legacy_journal = op_home / ".local/state/locus/deployment-transaction.json"
        work_dir = Path(tempfile.mkdtemp(prefix="locus-mig-", dir="/run"))
        os.chmod(work_dir, 0o700)
        try:
            q_file = work_dir / "quiescence.json"
            q_file.write_text(json.dumps(q_receipt, sort_keys=True), encoding="utf-8")
            out = _run_checked(
                [
                    str(TRUSTED_SYSTEM_PYTHON),
                    str(installed_app / "ops/migrate_locus_state.py"),
                    "apply-destinations",
                    "--snapshot", str(snap_res["snapshot_dir"]),
                    "--journal", str(legacy_journal),
                    "--quiescence-receipt", str(q_file),
                    "--require-quiescence-receipt",
                    "--gateway-state-dir", str(TRUSTED_GW_STATE_DIR),
                    "--dashboard-state-dir", str(TRUSTED_DASH_STATE_DIR),
                    "--config-dir", str(TRUSTED_CONFIG_DIR),
                    "--log-dir", str(TRUSTED_LOG_DIR),
                    "--ledger-path", str(TRUSTED_GW_STATE_DIR / "ledger.sqlite3"),
                    "--apply-ownership",
                ],
                timeout=300.0,
                env=_trusted_python_env(installed_app),
            )
            result = json.loads(out)
            # LOC-R19-07: Persist complete transaction-bound migration receipt for resume reconciliation.
            mig_receipt_path = TRUSTED_RECEIPTS_DIR / f"migration-{plan['release_id']}.json"
            _write_json_atomic(
                mig_receipt_path,
                {
                    "complete": True,
                    "plan_sha256": str(plan.get("_plan_sha256") or ""),
                    "release_id": str(plan["release_id"]),
                    "snapshot_dir": str(snap_res["snapshot_dir"]),
                    "completed_unix": int(time.time()),
                },
                mode=0o600,
            )
            return result
        finally:
            shutil.rmtree(work_dir, ignore_errors=True)

    def _observe_authority_state(
        installed_app: Path,
        *,
        require_zero_liabilities: bool = True,
        allow_draining: bool = False,
    ) -> dict[str, Any]:
        """Strictly read-only observation of worker authority, broker, and durable state (LOC-R18-01)."""
        rpc_code = (
            "import json; "
            "from gateway.runtime.go_capacity_authority import GoCapacityAuthority; "
            "from gateway.runtime.operator_broker import OperatorBrokerClient; "
            "h = GoCapacityAuthority(socket_path='/run/locus-concurrency/concurrency.sock', timeout_s=3.0)._rpc('GetHealth', {}); "
            "b = OperatorBrokerClient(socket_path='/run/locus-operator-broker/broker.sock', timeout_s=5.0).authority_snapshot(); "
            "print(json.dumps({'health': h, 'broker': b}, sort_keys=True))"
        )
        rpc_out = _run_checked(
            [
                "runuser", "-u", "locus-gateway", "--",
                "/usr/bin/env", "HOME=/nonexistent", "PYTHONNOUSERSITE=1",
                f"PYTHONPATH={installed_app}",
                str(TRUSTED_SYSTEM_PYTHON), "-c", rpc_code,
            ],
            timeout=15.0,
        )
        raw_obs = json.loads(rpc_out)
        if not require_zero_liabilities or allow_draining:
            # Fenced pre-activation (allow_draining=True, zero liabilities enforced) or
            # post-resume serving observation (require_zero_liabilities=False, draining=False enforced).
            h = raw_obs.get("health") or {}
            b = raw_obs.get("broker") or {}
            b_det = b.get("detail") if isinstance(b.get("detail"), Mapping) else b
            if h.get("ok") is not True or h.get("recovery_pending") is not False:
                raise DeployExecutorError("authority health is not ready (ok!=True or recovery_pending!=False)")
            if not allow_draining and h.get("draining") is not False:
                raise DeployExecutorError("authority health is draining")
            if require_zero_liabilities:
                liabilities = {k: h.get(k) for k in ("active", "queued", "retained", "uncertain")}
                if any(type(v) is not int or v != 0 for v in liabilities.values()):
                    raise DeployExecutorError(f"installed authority has non-zero liabilities: {liabilities}")
                if not TRUSTED_AUTHORITY_STATE_DIR.is_dir() or TRUSTED_AUTHORITY_STATE_DIR.is_symlink():
                    raise DeployExecutorError("authority durable state directory missing or unsafe")
            inst = str(h.get("authority_instance_id") or h.get("instance_id") or "").strip()
            epoch = h.get("epoch", h.get("authority_epoch"))
            rev = h.get("policy_revision")
            fp = str(h.get("policy_fingerprint") or "").lower()
            b_inst = str(b_det.get("authority_instance_id") or b_det.get("instance_id") or "").strip()
            b_epoch = b_det.get("epoch", b_det.get("authority_epoch"))
            b_rev = b_det.get("policy_revision")
            b_fp = str(b_det.get("policy_fingerprint") or "").lower()
            if not inst or type(epoch) is not int or epoch <= 0 or type(rev) is not int or rev <= 0:
                raise DeployExecutorError("authority live metadata invalid")
            if not _HEX64.fullmatch(fp) or b_rev != rev or b_fp != fp:
                raise DeployExecutorError("broker disagrees with live authority policy")
            if b_inst and b_inst != inst:
                raise DeployExecutorError(f"broker instance {b_inst!r} != authority {inst!r}")
            if b_epoch is not None and b_epoch != epoch:
                raise DeployExecutorError(f"broker epoch {b_epoch!r} != authority {epoch!r}")
            return {
                "ready": True,
                "authority_instance_id": inst,
                "epoch": epoch,
                "policy_revision": rev,
                "policy_fingerprint": fp,
                "draining": bool(h.get("draining")),
                "broker_agreed": True,
                "broker_raw": b,
            }
        verify_code = (
            "import json, sys; "
            "from ops.qualify_system_go import verify_installed_authority_readiness; "
            "obs = json.loads(sys.argv[1]); "
            f"res = verify_installed_authority_readiness(release_dir={str(TRUSTED_AUTHORITY_CURRENT)!r}, "
            f"state_dir={str(TRUSTED_AUTHORITY_STATE_DIR)!r}, "
            "authority_health=obs['health'], broker_snapshot=obs['broker']); "
            "print(json.dumps(res, sort_keys=True))"
        )
        out = _run_checked(
            [str(TRUSTED_SYSTEM_PYTHON), "-c", verify_code, rpc_out],
            timeout=15.0,
            env=_trusted_python_env(installed_app),
        )
        verified = json.loads(out)
        verified["broker_raw"] = raw_obs.get("broker") or {}
        return verified

    def _start_and_verify_authority(installed_app: Path) -> dict[str, Any]:
        _run_checked(["systemctl", "daemon-reload"])
        _run_checked(["systemctl", "start", "locus-concurrencyd.service", "locus-operator-broker.service"])
        for sock_p in (
            Path("/run/locus-concurrency/concurrency.sock"),
            Path("/run/locus-concurrency/operator.sock"),
            Path("/run/locus-operator-broker/broker.sock"),
        ):
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not sock_p.exists():
                time.sleep(0.1)
            if not sock_p.exists():
                raise DeployExecutorError(f"authority/broker socket missing: {sock_p}")
        return _observe_authority_state(installed_app, require_zero_liabilities=True, allow_draining=True)

    def _observe_host_for_resume(plan: Mapping[str, Any]) -> dict[str, Any]:
        gw_unit = f"locus-gateway@{plan['release_id']}.service"
        op_home = Path(pwd.getpwnam(str(plan["operator_user"])).pw_dir)
        legacy_journal = op_home / ".local/state/locus/deployment-transaction.json"
        gw_state = subprocess.run(
            ["systemctl", "is-active", gw_unit], capture_output=True, text=True, check=False,
        ).stdout.strip()
        gw_pid_raw = subprocess.run(
            ["systemctl", "show", gw_unit, "-p", "MainPID", "--value"],
            capture_output=True, text=True, check=False,
        ).stdout.strip()
        auth_state = subprocess.run(
            ["systemctl", "is-active", "locus-concurrencyd.service"],
            capture_output=True, text=True, check=False,
        ).stdout.strip()
        op_user = str(plan["operator_user"])
        legacy_gw_active = subprocess.run(
            ["systemctl", f"--machine={op_user}@.host", "--user", "is-active", "fi-gateway.service"],
            capture_output=True, text=True, check=False,
        ).stdout.strip() == "active"
        legacy_superseded = False
        legacy_superseded_by = ""
        if legacy_journal.is_file():
            try:
                lj = json.loads(legacy_journal.read_text(encoding="utf-8"))
                legacy_superseded = lj.get("state") == "SUPERSEDED"
                legacy_superseded_by = str(
                    lj.get("approval_ref") or lj.get("superseded_by") or ""
                ).strip()
            except Exception:
                pass
        mig_receipt = TRUSTED_DEPLOY_STATE_DIR / "receipts" / f"migration-{plan['release_id']}.json"
        mig_verification = verify_migrated_state_integrity(
            expected_plan_sha256=str(plan.get("_plan_sha256") or ""),
            expected_snapshot_dir=None,
            state_inventory=list(plan.get("state_inventory") or []),
            destination_roots={
                "gateway": TRUSTED_GW_STATE_DIR,
                "config": TRUSTED_CONFIG_DIR,
                "dashboard": TRUSTED_DASH_STATE_DIR,
                "log": TRUSTED_LOG_DIR,
            },
            migration_receipt_path=mig_receipt,
            competing_legacy_writer_active=legacy_gw_active,
        )
        return {
            "boot_id": _boot_id(),
            "candidate_gateway_active": gw_state == "active",
            "candidate_gateway_pid": int(gw_pid_raw) if gw_pid_raw.isdigit() else 0,
            "authority_active": auth_state == "active",
            "migrated_state_present": bool(mig_verification.get("verified")),
            "migrated_state_verification": mig_verification,
            "legacy_tx_superseded": legacy_superseded,
            "legacy_tx_superseded_by": legacy_superseded_by,
        }

    def _start_candidate_paused(plan: Mapping[str, Any]) -> dict[str, Any]:
        """Start candidate strictly under probationary admission fence; NEVER mutate venv (LOC-R18-04, R18-05)."""
        gw_unit = f"locus-gateway@{plan['release_id']}.service"
        dash_unit = f"locus-dashboard@{plan['release_id']}.service"
        paused_dropin = TRUSTED_RUNTIME_SYSTEMD_DIR / f"{gw_unit}.d" / "90-probationary-paused.conf"
        _write_text_atomic(paused_dropin, "[Service]\nEnvironment=LOCUS_START_PAUSED=1\n", mode=0o644)
        _run_checked(["systemctl", "daemon-reload"])
        _run_checked(["systemctl", "start", gw_unit, dash_unit])
        return {"gateway_unit": gw_unit, "dashboard_unit": dash_unit, "paused_dropin": str(paused_dropin)}

    def _verify_candidate_paused(plan: Mapping[str, Any], auth_res: dict[str, Any]) -> dict[str, Any]:
        """Verify complete runtime identity + fresh 3-way policy binding while fenced (LOC-R18-01, R18-05, R18-08)."""
        secret_path = TRUSTED_GW_STATE_DIR / "status_secret"
        installed_app = TRUSTED_APP_PARENT / str(plan["release_id"])
        gw_uid_expected = pwd.getpwnam("locus-gateway").pw_uid
        deadline = time.monotonic() + 20.0
        last_err = "no response"
        while time.monotonic() < deadline:
            try:
                st, body = _authenticated_gateway_get(18769, "/__locus_gateway_status", secret_path)
                if st == 200 and body.get("deployment"):
                    dep = body["deployment"]
                    gw_unit = f"locus-gateway@{plan['release_id']}.service"
                    main_pid = int(_run_checked(["systemctl", "show", gw_unit, "-p", "MainPID", "--value"]))
                    if main_pid <= 0:
                        raise DeployExecutorError("candidate gateway MainPID is 0")
                    exe = os.path.realpath(f"/proc/{main_pid}/exe")
                    proc_status = Path(f"/proc/{main_pid}/status").read_text(encoding="utf-8")
                    uid_line = next(line for line in proc_status.splitlines() if line.startswith("Uid:"))
                    actual_uid = int(uid_line.split()[1])
                    if actual_uid != gw_uid_expected:
                        raise DeployExecutorError(f"gateway UID {actual_uid} != expected {gw_uid_expected}")
                    if dep.get("release_id") != plan["release_id"]:
                        raise DeployExecutorError("running gateway release_id mismatch")
                    if dep.get("deployed_commit") != plan["source_commit"]:
                        raise DeployExecutorError("running gateway deployed_commit mismatch")
                    if dep.get("artifact_identity") != plan["artifact_identity"]:
                        raise DeployExecutorError("running gateway artifact_identity mismatch")
                    raw_routes = body.get("route_environments")
                    live_routes = (
                        sorted(raw_routes) if isinstance(raw_routes, list)
                        else sorted(raw_routes.keys()) if isinstance(raw_routes, dict)
                        else []
                    )
                    if set(live_routes) != set(plan["configured_routes"]):
                        raise DeployExecutorError(
                            f"observed live routes {live_routes} != configured {plan['configured_routes']}"
                        )
                    # Fetch readiness & fresh live authority/broker state for 3-way policy binding (LOC-R18-01)!
                    conn = http.client.HTTPConnection("127.0.0.1", 18769, timeout=2.0)
                    try:
                        conn.request("GET", "/__locus_gateway_readiness")
                        r_resp = conn.getresponse()
                        r_raw = r_resp.read().decode("utf-8", errors="replace")
                        r_payload = json.loads(r_raw) if r_raw.strip().startswith("{") else {}
                    finally:
                        conn.close()
                    fresh_auth = _observe_authority_state(
                        installed_app, require_zero_liabilities=True, allow_draining=True
                    )
                    paused_check = check_paused_candidate_readiness(
                        body,
                        r_payload,
                        approved_plan=plan,
                        authority_observation=fresh_auth,
                        broker_observation=fresh_auth.get("broker_raw") or fresh_auth,
                    )
                    return {
                        "unit": gw_unit,
                        "main_pid": main_pid,
                        "service_uid": actual_uid,
                        "executable": exe,
                        "release_id": dep.get("release_id"),
                        "commit": dep.get("deployed_commit"),
                        "artifact_digest": dep.get("artifact_identity"),
                        "live_routes": live_routes,
                        "config_digest": _sha256_file(TRUSTED_CONFIG_DIR / "gateway.toml"),
                        "paused_readiness": paused_check,
                    }
            except Exception as exc:
                last_err = str(exc)
            time.sleep(0.25)
        raise DeployExecutorError(f"paused candidate gateway verification failed: {last_err}")

    def _verify_dashboard_operational(plan: Mapping[str, Any]) -> dict[str, Any]:
        """Independently verify dashboard service identity, release, HTTP response, and data dependencies (LOC-R18-09, LOC-R19-12)."""
        dash_unit = f"locus-dashboard@{plan['release_id']}.service"
        dash_uid_expected = pwd.getpwnam("locus-dashboard").pw_uid
        log_source = TRUSTED_LOG_DIR / "gateway-requests.jsonl"
        deadline = time.monotonic() + 15.0
        last_err = "no response"
        while time.monotonic() < deadline:
            try:
                active = _run_checked(["systemctl", "is-active", dash_unit])
                if active != "active":
                    raise DeployExecutorError(f"dashboard unit state is {active!r}")
                main_pid = int(_run_checked(["systemctl", "show", dash_unit, "-p", "MainPID", "--value"]))
                proc_status = Path(f"/proc/{main_pid}/status").read_text(encoding="utf-8")
                uid_line = next(line for line in proc_status.splitlines() if line.startswith("Uid:"))
                actual_uid = int(uid_line.split()[1])
                if actual_uid != dash_uid_expected:
                    raise DeployExecutorError(f"dashboard UID {actual_uid} != expected {dash_uid_expected}")
                cmdline = Path(f"/proc/{main_pid}/cmdline").read_bytes().decode("utf-8", errors="replace")
                if str(plan["release_id"]) not in cmdline:
                    raise DeployExecutorError("dashboard process cmdline does not match candidate release_id")
                conn = http.client.HTTPConnection("127.0.0.1", 18800, timeout=2.0)
                try:
                    conn.request("GET", "/")
                    resp = conn.getresponse()
                    resp.read()
                    if resp.status not in (200, 302):
                        raise DeployExecutorError(f"dashboard HTTP status {resp.status}")
                    dash_rel_hdr = str(resp.getheader("X-Locus-Release-ID") or "").strip()
                    dash_art_hdr = str(resp.getheader("X-Locus-Artifact-Identity") or "").strip()
                    if dash_rel_hdr and dash_rel_hdr != str(plan["release_id"]):
                        raise DeployExecutorError(
                            f"dashboard X-Locus-Release-ID {dash_rel_hdr!r} != {plan['release_id']!r}"
                        )
                    if dash_art_hdr and dash_art_hdr.lower() != str(plan["artifact_identity"]).lower():
                        raise DeployExecutorError("dashboard X-Locus-Artifact-Identity mismatch")
                finally:
                    conn.close()
                # LOC-R19-12: Read-only verification of dashboard data dependencies
                # (authenticated gateway status reachability + sanitized request-log source).
                gw_status_ok = False
                gw_st, gw_body = _authenticated_gateway_get(
                    18769, "/__locus_gateway_status", TRUSTED_GW_STATE_DIR / "status_secret"
                )
                if gw_st == 200 and isinstance(gw_body, dict) and gw_body.get("deployment"):
                    gw_status_ok = True
                if not gw_status_ok:
                    raise DeployExecutorError(
                        f"dashboard data dependency check failed: gateway status returned HTTP {gw_st}"
                    )
                log_accessible = False
                log_check = subprocess.run(
                    ["runuser", "-u", "locus-dashboard", "--", "test", "-r", str(log_source)],
                    capture_output=True, text=True, check=False, timeout=5,
                )
                log_accessible = (
                    log_check.returncode == 0
                    and log_source.is_file()
                    and not log_source.is_symlink()
                )
                return {
                    "verified": True,
                    "unit": dash_unit,
                    "main_pid": main_pid,
                    "service_uid": actual_uid,
                    "http_status": resp.status,
                    "release_header": dash_rel_hdr or None,
                    "artifact_header": dash_art_hdr or None,
                    "data_dependencies": {
                        "gateway_status_accessible": gw_status_ok,
                        "request_log_path": str(log_source),
                        "request_log_accessible": log_accessible,
                    },
                }
            except Exception as exc:
                last_err = str(exc)
            time.sleep(0.25)
        raise DeployExecutorError(f"dashboard verification failed: {last_err}")

    def _resume_and_verify_candidate(plan: Mapping[str, Any], auth_res: dict[str, Any]) -> dict[str, Any]:
        """Resume admission via typed ControlExecutionProfile, verify serving readiness, THEN remove fence (LOC-R18-01, R18-05, R18-07, LOC-R19-06, LOC-R19-10)."""
        gw_unit = f"locus-gateway@{plan['release_id']}.service"
        installed_app = TRUSTED_APP_PARENT / str(plan["release_id"])
        profile = ControlExecutionProfile(
            service_user="locus-gateway",
            application_root=installed_app,
            state_directory=TRUSTED_GW_STATE_DIR,
            control_socket=Path("/run/locus-gateway/control.sock"),
            expected_release_id=str(plan["release_id"]),
        )
        deadline_sock = time.monotonic() + 15.0
        while time.monotonic() < deadline_sock and not profile.control_socket.exists():
            time.sleep(0.1)
        # LOC-R19-10: Use typed JSON CLI result + stable mutation ID instead of
        # stdout-scraping ("already active") or direct-RPC workarounds.
        stable_action_id = f"cutover-{str(plan.get('_plan_sha256') or secrets.token_hex(6))[:12]}"
        cli_out = _control_socket_command(
            profile.application_root,
            profile.service_user,
            profile.control_socket,
            "resume",
            state_dir=profile.state_directory,
            extra_args=("--json", "--action-id", stable_action_id),
        )
        try:
            typed_resume = json.loads(cli_out)
        except ValueError as exc:
            raise DeployExecutorError(
                f"locus resume --json returned non-JSON output: {cli_out[:200]!r}"
            ) from exc
        if not isinstance(typed_resume, dict) or typed_resume.get("ok") is not True:
            raise DeployExecutorError(f"typed locus resume failed: {typed_resume}")
        if typed_resume.get("drain_state") != "accepting":
            raise DeployExecutorError(
                f"typed locus resume did not confirm accepting drain_state: {typed_resume}"
            )
        # Poll canonical readiness against FRESH live authority/broker observation (LOC-R18-01, LOC-R19-06)!
        deadline = time.monotonic() + 20.0
        last_err = ""
        while time.monotonic() < deadline:
            conn = http.client.HTTPConnection("127.0.0.1", 18769, timeout=2.0)
            try:
                conn.request("GET", "/__locus_gateway_readiness")
                resp = conn.getresponse()
                raw = resp.read().decode("utf-8", errors="replace")
                payload = json.loads(raw) if raw.strip().startswith("{") else {}
                fresh_auth = _observe_authority_state(installed_app, require_zero_liabilities=False)
                checked = check_canonical_readiness_predicate(
                    resp.status, payload, expected_authority=fresh_auth
                )
                # LOC-R21-08: Verify approved-policy binding AGAIN after activation against the final serving generation!
                st_code, serving_status = _authenticated_gateway_get(
                    18769, "/__locus_gateway_status", TRUSTED_GW_STATE_DIR / "status_secret"
                )
                if st_code != 200 or not isinstance(serving_status, dict):
                    raise DeployExecutorError(f"post-activation authenticated status failed (HTTP {st_code})")
                post_resume_policy = verify_candidate_policy_binding(
                    approved_plan=plan,
                    candidate_readiness=payload,
                    candidate_status=serving_status,
                    authority_observation=fresh_auth,
                    broker_observation=fresh_auth.get("broker_raw") or fresh_auth,
                    allow_draining=False,
                )
                # ONLY remove probationary paused drop-in AFTER full serving readiness + policy binding pass (LOC-R18-05, LOC-R21-08)!
                paused_dropin = TRUSTED_RUNTIME_SYSTEMD_DIR / f"{gw_unit}.d" / "90-probationary-paused.conf"
                paused_dropin.unlink(missing_ok=True)
                _run_checked(["systemctl", "daemon-reload"])
                # Publish root-controlled active-release descriptor and canonical CLI launcher (LOC-R19-02).
                gw_uid = pwd.getpwnam("locus-gateway").pw_uid
                _publish_active_release_descriptor(
                    release_id=str(plan["release_id"]),
                    application_root=installed_app,
                    source_commit=str(plan["source_commit"]),
                    artifact_identity=str(plan["artifact_identity"]),
                    gateway_service_uid=gw_uid,
                )
                launcher_src = installed_app / "ops/locus_cli_launcher.py"
                if launcher_src.is_file() and not launcher_src.is_symlink():
                    _write_text_atomic(
                        TRUSTED_CANONICAL_CLI_LAUNCHER,
                        launcher_src.read_text(encoding="utf-8"),
                        mode=0o755,
                    )
                checked["typed_resume_result"] = typed_resume
                checked["post_resume_policy_binding"] = post_resume_policy
                checked["post_resume_authority_observation"] = {
                    "authority_instance_id": fresh_auth.get("authority_instance_id"),
                    "epoch": fresh_auth.get("epoch"),
                    "policy_revision": fresh_auth.get("policy_revision"),
                    "policy_fingerprint": fresh_auth.get("policy_fingerprint"),
                }
                return checked
            except Exception as exc:
                last_err = str(exc)
            finally:
                conn.close()
            time.sleep(0.25)
        raise DeployExecutorError(f"candidate readiness predicate failed: {last_err}")

    def _enable_candidate_units(plan: Mapping[str, Any]) -> dict[str, Any]:
        gw_unit = f"locus-gateway@{plan['release_id']}.service"
        dash_unit = f"locus-dashboard@{plan['release_id']}.service"
        _run_checked(["systemctl", "enable", "locus-concurrencyd.service", "locus-operator-broker.service", gw_unit, dash_unit])
        return {"enabled_units": ["locus-concurrencyd.service", "locus-operator-broker.service", gw_unit, dash_unit]}

    def _reconcile_legacy_tx(plan: Mapping[str, Any], installed_app: Path, cand_obs: dict[str, Any]) -> dict[str, Any]:
        op_user = str(plan["operator_user"])
        op_home = Path(pwd.getpwnam(op_user).pw_dir)
        legacy_journal = op_home / ".local/state/locus/deployment-transaction.json"
        dropin_30 = op_home / ".config/systemd/user/fi-gateway.service.d/30-candidate.conf"
        evidence = {
            "current_unit": {
                "unit": cand_obs["unit"],
                "main_pid": cand_obs["main_pid"],
                "executable": cand_obs["executable"],
                "active_state": "active",
            },
            "current_release": {
                "release_id": cand_obs["release_id"],
                "commit": cand_obs["commit"],
                "artifact_digest": cand_obs["artifact_digest"],
                "verified": True,
                "pid": cand_obs["main_pid"],
            },
            "candidate_overrides": {
                "checked": True,
                "inspected_paths": [str(dropin_30)],
                "active_paths": [str(dropin_30)] if dropin_30.exists() else [],
            },
            "configuration": {
                "verified": True,
                "digest": cand_obs["config_digest"],
                "live_routes": cand_obs["live_routes"],
                "configured_routes": list(plan["configured_routes"]),
            },
            "rollback": plan["rollback_release"],
        }
        work_dir = Path(tempfile.mkdtemp(prefix="locus-rec-", dir="/run"))
        os.chmod(work_dir, 0o700)
        try:
            ev_file = work_dir / "evidence.json"
            ev_file.write_text(json.dumps(evidence, sort_keys=True), encoding="utf-8")
            out = _run_checked(
                [
                    str(TRUSTED_SYSTEM_PYTHON),
                    str(installed_app / "ops/deployment_recovery.py"),
                    "reconcile-legacy",
                    "--transaction", str(legacy_journal),
                    "--expected-sha256", str(plan["legacy_journal_sha256"]),
                    "--expected-stage", "candidate_override_written",
                    "--evidence", str(ev_file),
                    "--reason", f"Superseded by verified system-service cutover to {plan['release_id']}",
                    "--operator-id", op_user,
                    "--approval-ref", f"cutover-{plan['release_id']}",
                    "--authorize",
                ],
                timeout=30.0,
                env=_trusted_python_env(installed_app),
            )
            return json.loads(out)
        finally:
            shutil.rmtree(work_dir, ignore_errors=True)

    def _rollback_on_failure(plan: Mapping[str, Any], journal_data: dict[str, Any], reason: str) -> dict[str, Any]:
        gw_unit = f"locus-gateway@{plan['release_id']}.service"
        dash_unit = f"locus-dashboard@{plan['release_id']}.service"

        def _fence_candidate() -> bool:
            subprocess.run(["systemctl", "stop", dash_unit, gw_unit], check=False, capture_output=True, timeout=30)
            subprocess.run(["systemctl", "disable", dash_unit, gw_unit], check=False, capture_output=True, timeout=15)
            paused_dropin = TRUSTED_RUNTIME_SYSTEMD_DIR / f"{gw_unit}.d" / "90-probationary-paused.conf"
            paused_dropin.unlink(missing_ok=True)
            subprocess.run(["systemctl", "daemon-reload"], check=False, capture_output=True, timeout=15)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", 18769), timeout=0.3):
                        time.sleep(0.2)
                except OSError:
                    return True
            return False

        def _verify_rb_target(rb_meta: Mapping[str, Any]) -> dict[str, Any]:
            rb_root = TRUSTED_APP_PARENT / str(rb_meta["release_id"])
            res = verify_release_root_independently(
                rb_root,
                expected_release_id=str(rb_meta["release_id"]),
                expected_commit=str(rb_meta["commit"]),
                expected_artifact_identity=str(rb_meta["artifact_digest"]),
            )
            return {"verified": True, **res}

        def _capture_forward() -> StatePreservationReceipt:
            rb_meta = plan.get("rollback_release") or {}
            rb_app = TRUSTED_APP_PARENT / str(rb_meta.get("release_id") or "")
            auth_obs: dict[str, Any] | None = None
            broker_obs: dict[str, Any] | None = None
            if rb_app.is_dir():
                try:
                    auth_obs = _observe_authority_state(
                        rb_app, require_zero_liabilities=False, allow_draining=True
                    )
                    broker_obs = auth_obs.get("broker_raw") or auth_obs
                except Exception:
                    auth_obs = None
                    broker_obs = None
            return capture_and_verify_forward_state(
                transaction_id=str(journal_data.get("transaction_id") or plan.get("_plan_sha256") or "rollback"),
                source_release_id=str(plan.get("release_id") or ""),
                destination_release_id=str(rb_meta.get("release_id") or ""),
                authority_observation=auth_obs,
                broker_observation=broker_obs,
            )

        def _restore_rb_units(jdata: Mapping[str, Any]) -> dict[str, Any]:
            restored: dict[str, Any] = {}
            repls = jdata.get("unit_replacements")
            if isinstance(repls, Mapping):
                for unit_name, rec in repls.items():
                    if isinstance(rec, Mapping) and rec.get("action") == "replaced" and rec.get("archive_path"):
                        r = restore_managed_unit_from_receipt(rec)
                        restored[unit_name] = r.to_dict()
            if restored:
                _run_checked(["systemctl", "daemon-reload"])
            return restored

        def _start_rb_paused(rb_id: str) -> dict[str, Any]:
            # LOC-R20-05: Start rollback services PAUSED and DISABLED for boot!
            rb_gw = f"locus-gateway@{rb_id}.service"
            rb_dash = f"locus-dashboard@{rb_id}.service"
            paused_dropin = TRUSTED_RUNTIME_SYSTEMD_DIR / f"{rb_gw}.d" / "90-probationary-paused.conf"
            _write_text_atomic(paused_dropin, "[Service]\nEnvironment=LOCUS_START_PAUSED=1\n", mode=0o644)
            _run_checked(["systemctl", "daemon-reload"])
            _run_checked(["systemctl", "start", rb_gw, rb_dash])
            return {
                "gateway_unit": rb_gw,
                "dashboard_unit": rb_dash,
                "started_paused": True,
                "enabled": False,
                "paused_dropin": str(paused_dropin),
            }

        # LOC-R21-09: Consume previous release's approved recovery profile rather than candidate plan expectations!
        rb_verification_plan = build_rollback_verification_plan(plan)

        def _verify_rb_gw_paused(rb_id: str) -> dict[str, Any]:
            obs = _verify_candidate_paused(rb_verification_plan, {})
            return {"verified": True, **obs}

        def _verify_rb_dash(rb_id: str) -> dict[str, Any]:
            return _verify_dashboard_operational(rb_verification_plan)

        def _resume_rb_gw(rb_id: str) -> dict[str, Any]:
            return _resume_and_verify_candidate(rb_verification_plan, {})

        def _enable_rb_services(rb_id: str) -> dict[str, Any]:
            rb_gw = f"locus-gateway@{rb_id}.service"
            rb_dash = f"locus-dashboard@{rb_id}.service"
            _run_checked(["systemctl", "enable", rb_gw, rb_dash])
            return {"enabled_units": [rb_gw, rb_dash]}

        def _publish_rb_desc(rb_meta: Mapping[str, Any]) -> None:
            gw_uid = pwd.getpwnam("locus-gateway").pw_uid
            _publish_active_release_descriptor(
                release_id=str(rb_meta["release_id"]),
                application_root=TRUSTED_APP_PARENT / str(rb_meta["release_id"]),
                source_commit=str(rb_meta["commit"]),
                artifact_identity=str(rb_meta["artifact_digest"]),
                gateway_service_uid=gw_uid,
            )

        def _inspect_failure_state(rb_id: str) -> dict[str, Any]:
            # LOC-R20-05: Stop partially started rollback services and observe actual port/unit state!
            rb_gw = f"locus-gateway@{rb_id}.service"
            rb_dash = f"locus-dashboard@{rb_id}.service"
            subprocess.run(["systemctl", "stop", rb_dash, rb_gw], check=False, capture_output=True, timeout=30)
            subprocess.run(["systemctl", "disable", rb_dash, rb_gw], check=False, capture_output=True, timeout=15)
            paused_dropin = TRUSTED_RUNTIME_SYSTEMD_DIR / f"{rb_gw}.d" / "90-probationary-paused.conf"
            paused_dropin.unlink(missing_ok=True)
            subprocess.run(["systemctl", "daemon-reload"], check=False, capture_output=True, timeout=15)
            port_unbound = not _port_is_listening(18769)
            gw_active = subprocess.run(
                ["systemctl", "is-active", rb_gw], capture_output=True, text=True, check=False, timeout=5
            ).stdout.strip()
            dash_active = subprocess.run(
                ["systemctl", "is-active", rb_dash], capture_output=True, text=True, check=False, timeout=5
            ).stdout.strip()
            return {
                "fenced": port_unbound and gw_active != "active" and dash_active != "active",
                "gateway_port_unbound": port_unbound,
                "rollback_gateway_state": gw_active,
                "rollback_dashboard_state": dash_active,
            }

        res = execute_operational_rollback(
            plan=plan,
            journal_data=journal_data,
            reason=reason,
            fence_candidate_fn=_fence_candidate,
            verify_rollback_target_fn=_verify_rb_target,
            capture_post_cutover_state_fn=_capture_forward,
            restore_units_fn=_restore_rb_units,
            start_rollback_services_fn=_start_rb_paused,
            verify_restored_gateway_fn=_verify_rb_gw_paused,
            verify_restored_dashboard_fn=_verify_rb_dash,
            resume_rollback_gateway_fn=_resume_rb_gw,
            enable_rollback_services_fn=_enable_rb_services,
            publish_active_descriptor_fn=_publish_rb_desc,
            inspect_failure_state_fn=_inspect_failure_state,
        )
        res["stopped_and_disabled_candidate"] = [gw_unit, dash_unit]
        return res

    return CutoverHostOps(
        boot_id=_boot_id,
        install_app=_install_app,
        verify_qualification=_verify_qualification,
        verify_rollback_release=_verify_rollback_release,
        install_units_and_creds=_install_units_and_creds,
        fence_legacy_ingress=_fence_legacy_ingress,
        quiesce_legacy_writers=_quiesce_legacy_writers,
        snapshot_state=_snapshot_state,
        migrate_state=_migrate_state,
        start_and_verify_authority=_start_and_verify_authority,
        start_candidate_paused=_start_candidate_paused,
        verify_candidate_paused=_verify_candidate_paused,
        resume_and_verify_candidate=_resume_and_verify_candidate,
        enable_candidate_units=_enable_candidate_units,
        reconcile_legacy_tx=_reconcile_legacy_tx,
        rollback_on_failure=_rollback_on_failure,
        observe_host_for_resume=_observe_host_for_resume,
        observe_live_authority=lambda app: _observe_authority_state(
            app, require_zero_liabilities=True, allow_draining=True
        ),
        verify_dashboard=_verify_dashboard_operational,
    )


def _assert_recovery_preconditions(plan: Mapping[str, Any], *, journal_path: Path) -> None:
    """Load the existing journal and refuse non-recoverable resume intents (LOC-R35-002)."""
    if not journal_path.is_file():
        raise DeployExecutorError(
            f"no existing transaction journal at {journal_path}: nothing to recover; "
            "use 'apply' to start the approved transaction"
        )
    journal_data = json.loads(journal_path.read_text(encoding="utf-8"))
    pre = assert_recovery_preconditions(plan, journal_data)
    if not pre["recoverable"]:
        raise DeployExecutorError(
            "recover-and-resume refused: " + "; ".join(pre["problems"])
        )
    if pre["forward_resume_matches_host"] is False:
        raise DeployExecutorError(
            "journal shows activation intent but the candidate is NOT the active "
            "serving release; forward resume would not match host state. Choose "
            "explicitly: roll back (operational rollback) or re-verify host state."
        )


def _assert_running_executor_matches_plan(plan: dict[str, Any]) -> None:
    """LOC-R35-05: the running executor must match the plan's executor_digest pin.

    Shared by apply/resume, preflight-accounting and recover-and-resume so the
    comparison and messages stay identical across every host-changing entry
    point: a plan may only be executed, preflighted or resumed by the exact
    reviewed executor it pins — never an older installed copy or mutable
    user-writable source with the expected filename.
    """
    # LOC-R35-003: the privileged executor is a verified deployment
    # artifact. Every executable plan MUST pin the reviewed executor
    # identity (verify_plan_integrity enforces the field); the
    # running executor must match it.
    pinned = str(plan.get("executor_digest") or "").strip().lower()
    running = _sha256_file(Path(__file__).resolve())
    if not pinned:
        raise DeployExecutorError(
            "plan has no executor_digest pin: refusing to execute "
            "unapproved deployment tooling (LOC-R35-03)"
        )
    if running != pinned:
        raise DeployExecutorError(
            "executor digest mismatch: the approved plan pins "
            f"{pinned[:16]}… but the executing executor is "
            f"{running[:16]}…; install the reviewed executor first "
            "(install-executor with --expect-executor-sha256)"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    # Separate initial executor installation from ordinary apply (LOC-R02, R17).
    ie_p = sub.add_parser("install-executor", help="install/update /usr/local/sbin/locus-deploy (root:root 0755)")
    ie_p.add_argument(
        "--expect-executor-sha256",
        help="mandatory SHA-256 the executor source must match before install (LOC-R35-003)",
    )

    insp = sub.add_parser("inspect", help="inspect and validate a deployment plan without mutating host")
    insp.add_argument("--plan", required=True)
    insp.add_argument("--expect-plan-sha256", required=True)

    apply_p = sub.add_parser("apply", help="execute an approved, SHA-256-pinned Locus deployment plan")
    apply_p.add_argument("--plan", required=True)
    apply_p.add_argument("--expect-plan-sha256", required=True, help="mandatory SHA-256 of the approved plan")
    apply_p.add_argument("--receipt", default=None)

    apf_p = sub.add_parser(
        "preflight-accounting",
        help="affirmative service-identity accounting preflight (LOC-R35-001); read-only, no disruption",
    )
    apf_p.add_argument("--plan", required=True)
    apf_p.add_argument("--expect-plan-sha256", required=True)
    apf_p.add_argument("--receipt", default=None)

    resume_p = sub.add_parser("resume", help="resume an interrupted cutover transaction")
    resume_p.add_argument("--plan", required=True)
    resume_p.add_argument("--expect-plan-sha256", required=True)
    resume_p.add_argument("--journal", default=str(TRUSTED_CUTOVER_JOURNAL))

    # Consolidated executor-update + recovery/resume bound to executor, plan, and release (LOC-R18-15).
    rec_p = sub.add_parser(
        "recover-and-resume",
        help="atomically install verified executor and reconcile/resume an approved cutover transaction",
    )
    rec_p.add_argument("--expect-executor-sha256", required=True)
    rec_p.add_argument("--plan", required=True)
    rec_p.add_argument("--expect-plan-sha256", required=True)
    rec_p.add_argument("--expect-release-id", required=True)
    rec_p.add_argument("--journal", default=str(TRUSTED_CUTOVER_JOURNAL))

    # Read-only terminal status & live operational verification (LOC-R19-09).
    stat_p = sub.add_parser(
        "status",
        help="report immutable historical deployment transaction separately from current serving state",
    )
    stat_p.add_argument("--journal", default=str(TRUSTED_CUTOVER_JOURNAL))
    stat_p.add_argument("--descriptor", default=str(TRUSTED_ACTIVE_RELEASE_DESCRIPTOR))

    ver_p = sub.add_parser(
        "verify",
        help="run fresh read-only live operational health verification",
    )
    ver_p.add_argument("--journal", default=str(TRUSTED_CUTOVER_JOURNAL))
    ver_p.add_argument("--descriptor", default=str(TRUSTED_ACTIVE_RELEASE_DESCRIPTOR))
    ver_p.add_argument("--expect-release-id", default=None)

    args = parser.parse_args(argv)
    try:
        if args.command == "status":
            report = inspect_deployment_status(
                journal_path=Path(args.journal),
                descriptor_path=Path(args.descriptor),
            )
            print(json.dumps(report, indent=2, sort_keys=True))
            return 0

        if args.command == "verify":
            report = verify_live_deployment(
                journal_path=Path(args.journal),
                descriptor_path=Path(args.descriptor),
                expect_release_id=args.expect_release_id,
            )
            print(json.dumps(report, indent=2, sort_keys=True))
            return 0 if report.get("verified") is True else 2
        if args.command in {"install-executor", "recover-and-resume"}:
            if os.geteuid() != 0:
                raise DeployExecutorError(f"{args.command} requires root")
            self_path = Path(__file__).resolve()
            self_sha = _sha256_file(self_path)
            if args.command == "install-executor":
                # LOC-R35-003: the install must verify the reviewed source
                # digest BEFORE replacing the trusted binary.
                if not getattr(args, "expect_executor_sha256", None):
                    raise DeployExecutorError(
                        "install-executor requires --expect-executor-sha256 "
                        "(the reviewed executor digest from the approved package)"
                    )
            if getattr(args, "expect_executor_sha256", None):
                if self_sha != args.expect_executor_sha256.lower():
                    raise DeployExecutorError(
                        f"executor sha256 mismatch: actual={self_sha} expected={args.expect_executor_sha256}"
                    )
            if args.command == "recover-and-resume":
                plan = verify_plan_integrity(Path(args.plan), args.expect_plan_sha256)
                # LOC-R35-002: ordinary application upgrades run through the same
                # canonical transaction driver with phase=upgrade; recovery must
                # accept them, not just legacy phase=cutover plans.
                if plan["phase"] not in {"cutover", "upgrade"}:
                    raise DeployExecutorError(
                        f"unsupported recovery plan phase: {plan['phase']!r}"
                    )
                if plan["release_id"] != args.expect_release_id:
                    raise DeployExecutorError("recover-and-resume plan/release mismatch")
                # LOC-R35-05: recovery must execute only with the approved
                # executor matching the plan it resumes. This pin check is
                # independent of --expect-executor-sha256 (which governs the
                # reinstall of the target binary) and never replaces it.
                _assert_running_executor_matches_plan(plan)
                _assert_recovery_preconditions(plan, journal_path=Path(args.journal))
            target = Path("/usr/local/sbin/locus-deploy")
            # LOC-R35-05: read the approved installer payload ONCE from the
            # trusted location, hash those exact bytes, and install the same
            # bytes object — never a second read that could observe different
            # content than the digest verified above.
            payload = self_path.read_bytes()
            payload_sha = hashlib.sha256(payload).hexdigest()
            if payload_sha != self_sha:
                raise DeployExecutorError(
                    "installer payload changed while it was being read: "
                    f"hashed={self_sha} re-read={payload_sha}"
                )
            tmp_fd, tmp_name = tempfile.mkstemp(prefix=".locus-deploy-", dir=target.parent)
            tmp_path = Path(tmp_name)
            try:
                with os.fdopen(tmp_fd, "wb") as out:
                    out.write(payload)
                    out.flush()
                    os.fsync(out.fileno())
                os.chown(tmp_path, 0, 0)
                os.chmod(tmp_path, 0o755)
                if _sha256_file(tmp_path) != payload_sha:
                    raise DeployExecutorError(
                        "temporary installer copy failed post-write verification"
                    )
                os.rename(tmp_path, target)
                # Verify the installed result after the atomic replace.
                if _sha256_file(target) != payload_sha:
                    raise DeployExecutorError(
                        "installed executor failed post-install verification"
                    )
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise
            if args.command == "install-executor":
                print(json.dumps({"installed": str(target), "sha256": _sha256_file(target)}, sort_keys=True))
                return 0
            receipt = run_cutover_transaction(
                plan,
                journal_path=Path(args.journal),
                ops=build_real_cutover_host_ops(),
            )
            print(json.dumps({
                "executor_installed_sha256": _sha256_file(target),
                "cutover_receipt": receipt,
            }, indent=2, sort_keys=True))
            return 0

        if args.command == "inspect":
            plan = verify_plan_integrity(Path(args.plan), args.expect_plan_sha256)
            print(json.dumps({
                "valid": True,
                "phase": plan["phase"],
                "release_id": plan["release_id"],
                "source_commit": plan["source_commit"],
                "artifact_identity": plan["artifact_identity"],
                "plan_sha256": plan["_plan_sha256"],
            }, indent=2, sort_keys=True))
            return 0

        if args.command == "preflight-accounting":
            plan = verify_plan_integrity(Path(args.plan), args.expect_plan_sha256)
            installed_app = TRUSTED_APP_PARENT / str(plan["release_id"])
            # LOC-R35-05: accounting preflight produces trusted evidence about
            # host state; it must only run under the executor the plan pins.
            _assert_running_executor_matches_plan(plan)
            # UPGRADE.md contract (post-merge review, P1): accounting
            # preflight evidence is promised only for the EXACT Phase 2
            # plan, AFTER the rollback qualification gate verifies. The
            # standalone preflight command previously checked the executor
            # identity alone, contradicting the documented ordering —
            # a missing, expired or contradictory rollback receipt could
            # yield preflight evidence for a plan that can never be
            # applied. Every rejection below happens BEFORE the candidate
            # is read and BEFORE any receipt is written: a refused
            # preflight produces NO receipt and runs no accounting
            # subprocess.
            if plan["phase"] not in {"cutover", "upgrade"}:
                raise DeployExecutorError(
                    "accounting preflight requires a Phase 2 plan "
                    f"(cutover or upgrade); got phase {plan['phase']!r} "
                    "(UPGRADE.md: preflight runs on the exact Phase 2 plan)"
                )
            verify_rollback_qualification_gate(plan)
            if not installed_app.is_dir():
                raise DeployExecutorError(
                    f"candidate application is not installed: {installed_app}; "
                    "run the Phase 1 plan first"
                )
            receipt = run_accounting_preflight(plan, installed_app)
            if getattr(args, "receipt", None):
                _write_json_atomic(Path(args.receipt), receipt, mode=0o600)
            print(json.dumps(receipt, indent=2, sort_keys=True))
            return 0 if receipt.get("verdict") == "coherent" else 2

        if args.command in {"apply", "resume"}:
            plan = verify_plan_integrity(Path(args.plan), args.expect_plan_sha256)
            # LOC-R35-05: identical running-vs-pinned comparison for every
            # host-changing entry point, via the shared helper.
            _assert_running_executor_matches_plan(plan)
            if plan["phase"] == "qualification":
                receipt = execute_qualification_phase(plan)
            elif plan["phase"] == "cli_upgrade":
                receipt = execute_cli_upgrade_phase(plan)
            elif plan["phase"] in {"cutover", "upgrade"}:
                journal = Path(getattr(args, "journal", str(TRUSTED_CUTOVER_JOURNAL)))
                receipt = run_cutover_transaction(
                    plan,
                    journal_path=journal,
                    ops=build_real_cutover_host_ops(),
                )
            else:
                raise DeployExecutorError(f"unsupported phase: {plan['phase']!r}")
            if getattr(args, "receipt", None):
                _write_json_atomic(Path(args.receipt), receipt, mode=0o600)
            print(json.dumps(receipt, indent=2, sort_keys=True))
            return 0
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or "").strip()
        msg = f"{exc}" + (f" ({detail})" if detail else "")
        print(f"locus-deploy refused: {msg}", file=sys.stderr)
        return 2
    except (DeployExecutorError, OSError, subprocess.SubprocessError, ValueError) as exc:
        print(f"locus-deploy refused: {exc}", file=sys.stderr)
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
