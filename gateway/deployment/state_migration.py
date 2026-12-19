"""Verified, non-destructive snapshots for Locus durable state migration.

This module copies explicitly inventoried state files into a fresh snapshot.
SQLite sources use SQLite's online backup API so committed WAL state is
included. Other files require writers to be quiesced. A snapshot is immutable
input to a later deployment decision; this module never replaces a live path.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import pwd
import grp
import re
import shlex
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import time
from typing import Any, Callable, Iterable, Mapping

from gateway import config, config_file, environment
from gateway.batch import store as batch_store
from gateway.control import admin_accounts
from gateway.credentials import runtime_store
from gateway import dashboard_index as _dashboard_index
from gateway.state_paths import launcher_state_dir, locus_state_paths


_DOMAIN = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_MANIFEST = "migration_manifest.json"
_MANIFEST_SCHEMA = 1
_QUIESCENCE_SCHEMA = 1
_HEX64 = re.compile(r"^[a-f0-9]{64}$")

#: Non-secret configuration keys read from an effective service environment
#: when constructing a migration inventory (LOC-D11). Secret-bearing keys are
#: deliberately excluded and never read.
_EFFECTIVE_ENV_KEYS = frozenset({
    "LOCUS_STATE_DIR",
    "LOCUS_CONFIG_DIR",
    "LOCUS_CONFIG_FILE",
    "LOCUS_LEDGER_PATH",
    "LOCUS_PRICES_PATH",
    "LOCUS_LOG_FILE",
    "LOCUS_CREDENTIAL_HEALTH_FILE",
    "LOCUS_CREDENTIAL_MANAGER",
    "LOCUS_CREDENTIAL_STORE_DIR",
    "LOCUS_CLIENT_KEY_STORE_PATH",
    "LOCUS_DASHBOARD_ADMIN_PATH",
    "LOCUS_DASHBOARD_INDEX_PATH",
    "LOCUS_BATCH_DB_PATH",
    "FI_GW_STATE_DIR",
    "FI_GW_CONFIG_FILE",
    "FI_GW_LEDGER_PATH",
    "FI_GW_PRICES_PATH",
    "FI_GW_LOG_FILE",
    "FI_GW_CREDENTIAL_HEALTH_FILE",
    "FI_GW_CREDENTIAL_MANAGER",
    "FI_GW_CREDENTIAL_STORE_DIR",
    "FI_GW_CLIENT_KEY_STORE_PATH",
})

#: Domains whose durable state is monotonic / authoritative once the candidate
#: accepts traffic. Pre-cutover snapshots of these domains must never overwrite
#: newer post-candidate state on rollback (LOC-D10).
_STATE_PRESERVING_ROLLBACK_DOMAINS = frozenset({
    "accounting",
    "batch",
    "client_keys",
    "client_key_revocations",
    "credential_health",
    "credential_store",
    "dashboard_admin",
    "operator",
})


class StateMigrationError(ValueError):
    """A bounded state snapshot or verification failure."""


def _safe_relative(value: Any) -> str:
    if not isinstance(value, str) or not value or "\\" in value:
        raise StateMigrationError("migration artifact path is invalid")
    path = PurePosixPath(value)
    if (path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts)
            or path.as_posix() != value):
        raise StateMigrationError("migration artifact path must be normalized and relative")
    return value


def _regular_nofollow(path: Path, label: str) -> os.stat_result:
    try:
        info = path.lstat()
    except OSError as exc:
        raise StateMigrationError(f"{label} is unavailable") from exc
    if not stat.S_ISREG(info.st_mode):
        raise StateMigrationError(f"{label} must be a regular file")
    return info


def _reject_symlink_components(path: Path, label: str) -> None:
    absolute = Path(os.path.abspath(path))
    current = Path(absolute.anchor)
    for part in absolute.parts[1:]:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise StateMigrationError(f"{label} path is unavailable") from exc
        if stat.S_ISLNK(info.st_mode):
            raise StateMigrationError(f"{label} path contains a symbolic link")


def _snapshot_artifact(root: Path, relative: str) -> Path:
    path = root
    parts = PurePosixPath(relative).parts
    for index, part in enumerate(parts):
        path = path / part
        try:
            info = path.lstat()
        except OSError as exc:
            raise StateMigrationError("snapshot artifact is unavailable") from exc
        if stat.S_ISLNK(info.st_mode):
            raise StateMigrationError("snapshot contains a symbolic link")
        if index < len(parts) - 1:
            if not stat.S_ISDIR(info.st_mode):
                raise StateMigrationError("snapshot artifact parent is unsafe")
        elif not stat.S_ISREG(info.st_mode):
            raise StateMigrationError("snapshot artifact must be a regular file")
    return path


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _sqlite_metadata(path: Path) -> dict[str, Any]:
    uri = path.resolve().as_uri() + "?mode=ro"
    try:
        connection = sqlite3.connect(uri, uri=True, timeout=5.0)
        try:
            result = connection.execute("PRAGMA integrity_check").fetchone()
            if not result or result[0] != "ok":
                raise StateMigrationError("SQLite snapshot failed integrity_check")
            names = [row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            tables = {}
            for name in names:
                escaped = name.replace('"', '""')
                count = connection.execute(
                    f'SELECT COUNT(*) FROM "{escaped}"').fetchone()[0]
                tables[name] = int(count)
            return {"integrity": "ok", "tables": tables}
        finally:
            connection.close()
    except sqlite3.Error as exc:
        raise StateMigrationError("SQLite snapshot could not be verified") from exc


def _backup_sqlite(source: Path, destination: Path) -> dict[str, Any]:
    _reject_symlink_components(source, "SQLite source")
    _regular_nofollow(source, "SQLite source")
    source_uri = source.resolve().as_uri() + "?mode=ro"
    reader = writer = None
    try:
        reader = sqlite3.connect(source_uri, uri=True, timeout=10.0)
        writer = sqlite3.connect(destination, timeout=10.0)
        reader.backup(writer, pages=256, sleep=0.01)
        writer.commit()
    except sqlite3.Error as exc:
        raise StateMigrationError("SQLite backup failed") from exc
    finally:
        if reader is not None:
            reader.close()
        if writer is not None:
            writer.close()
    # Keep the snapshot self-contained. SQLite backup captures committed WAL
    # state; normalizing only the destination to rollback-journal mode avoids
    # transient -wal/-shm sidecars appearing during later verification.
    try:
        finalized = sqlite3.connect(destination, timeout=5.0)
        try:
            finalized.execute("PRAGMA journal_mode=DELETE")
        finally:
            finalized.close()
    except sqlite3.Error as exc:
        raise StateMigrationError("SQLite snapshot finalization failed") from exc
    os.chmod(destination, 0o600)
    return _sqlite_metadata(destination)


def _copy_quiesced_file(source: Path, destination: Path) -> None:
    _reject_symlink_components(source, "state source")
    before = _regular_nofollow(source, "state source")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        source_fd = os.open(source, flags)
    except OSError as exc:
        raise StateMigrationError("state source could not be opened safely") from exc
    try:
        opened = os.fstat(source_fd)
        if (not stat.S_ISREG(opened.st_mode)
                or (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)):
            raise StateMigrationError("state source changed during verification")
        out_fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            while True:
                block = os.read(source_fd, 1024 * 1024)
                if not block:
                    break
                view = memoryview(block)
                while view:
                    written = os.write(out_fd, view)
                    view = view[written:]
            os.fsync(out_fd)
        finally:
            os.close(out_fd)
        after = os.fstat(source_fd)
        if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
                != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)):
            destination.unlink(missing_ok=True)
            raise StateMigrationError("state source changed during copy")
    finally:
        os.close(source_fd)


def inventory_state_sources(sources: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Validate explicit source entries and return content-free metadata."""
    rows = []
    seen = set()
    for item in sources:
        if not isinstance(item, Mapping):
            raise StateMigrationError("state inventory entry must be an object")
        domain = item.get("domain")
        kind = item.get("kind")
        source = item.get("source")
        relative = _safe_relative(item.get("relative_path"))
        if not isinstance(domain, str) or not _DOMAIN.fullmatch(domain):
            raise StateMigrationError("state inventory domain is invalid")
        if not isinstance(kind, str) or kind not in {"sqlite", "file"}:
            raise StateMigrationError("state inventory kind must be sqlite or file")
        if not isinstance(source, str) or not Path(source).is_absolute():
            raise StateMigrationError("state inventory source must be absolute")
        key = (domain, relative)
        if key in seen:
            raise StateMigrationError("state inventory contains a duplicate destination")
        seen.add(key)
        source_path = Path(source)
        _reject_symlink_components(source_path, "state source")
        info = _regular_nofollow(source_path, "state source")
        rows.append({
            "domain": domain,
            "kind": kind,
            "source": str(source_path),
            "relative_path": relative,
            "source_bytes": int(info.st_size),
            "source_mode": stat.S_IMODE(info.st_mode),
        })
    if not rows:
        raise StateMigrationError("state inventory is empty")
    return sorted(rows, key=lambda row: (row["domain"], row["relative_path"]))


def parse_effective_env_file(path: str | os.PathLike[str]) -> dict[str, str]:
    """Read only non-secret path/mode configuration keys from an env file."""
    env_path = Path(path).expanduser()
    _reject_symlink_components(env_path, "environment file")
    _regular_nofollow(env_path, "environment file")
    values: dict[str, str] = {}
    try:
        text = env_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise StateMigrationError("environment file is unreadable") from exc
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        key = key.strip()
        if key not in _EFFECTIVE_ENV_KEYS:
            continue
        value = raw_value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def read_systemd_unit_environment(
    unit: str, *, scope: str = "user",
) -> dict[str, str]:
    """Read non-secret effective configuration bindings from a systemd unit."""
    if scope not in {"user", "system"}:
        raise StateMigrationError("systemd scope must be user or system")
    if not isinstance(unit, str) or not re.fullmatch(r"[A-Za-z0-9@._:-]{1,128}", unit):
        raise StateMigrationError("systemd unit name is invalid")
    cmd = ["systemctl"]
    if scope == "user":
        cmd.append("--user")
    cmd.extend(["show", unit, "-p", "Environment", "-p", "EnvironmentFiles"])
    try:
        proc = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as exc:
        raise StateMigrationError(
            f"failed to inspect systemd unit {unit} ({scope})") from exc
    result: dict[str, str] = {}
    env_files: list[str] = []
    for line in proc.stdout.splitlines():
        if line.startswith(("EnvironmentFiles=", "EnvironmentFile=")):
            raw = line.split("=", 1)[1].strip()
            for token in shlex.split(raw):
                cleaned = token.lstrip("-")
                if cleaned.startswith("(") or cleaned.endswith(")"):
                    continue
                if cleaned.startswith("/"):
                    env_files.append(cleaned)
        elif line.startswith("Environment="):
            raw = line.split("=", 1)[1].strip()
            for token in shlex.split(raw):
                if "=" not in token:
                    continue
                key, value = token.split("=", 1)
                if key in _EFFECTIVE_ENV_KEYS:
                    result[key] = value
    merged: dict[str, str] = {}
    for file_path in env_files:
        candidate = Path(file_path)
        if candidate.exists():
            merged.update(parse_effective_env_file(candidate))
    merged.update(result)
    return merged


def build_quiescence_receipt(
    *,
    journal_sha256: str,
    expected_pids: Iterable[int],
    live_writer_pids: Iterable[int],
    ingress_fenced: bool,
    active_requests: int,
    queued_requests: int,
    background_workers_stopped: bool,
    captured_unix: int | None = None,
) -> dict[str, Any]:
    """Construct a transaction-bound writer-quiescence receipt (LOC-D09)."""
    expected = sorted({int(pid) for pid in expected_pids})
    live = sorted({int(pid) for pid in live_writer_pids})
    receipt = {
        "schema": _QUIESCENCE_SCHEMA,
        "journal_sha256": str(journal_sha256).lower(),
        "expected_pids": expected,
        "live_writer_pids": live,
        "writers_stopped": len(live) == 0,
        "ingress_fenced": bool(ingress_fenced),
        "active_requests": int(active_requests),
        "queued_requests": int(queued_requests),
        "background_workers_stopped": bool(background_workers_stopped),
        "captured_unix": int(time.time() if captured_unix is None else captured_unix),
    }
    return verify_quiescence_receipt(receipt)


def verify_quiescence_receipt(
    receipt: Mapping[str, Any], *,
    expected_journal_sha256: str | None = None,
    max_age_s: float = 600.0,
    now: float | None = None,
) -> dict[str, Any]:
    """Validate a transaction-bound writer-quiescence receipt (LOC-D09)."""
    if not isinstance(receipt, Mapping):
        raise StateMigrationError("quiescence receipt must be an object")
    required_keys = {
        "schema", "journal_sha256", "expected_pids", "live_writer_pids",
        "writers_stopped", "ingress_fenced", "active_requests",
        "queued_requests", "background_workers_stopped", "captured_unix",
    }
    if set(receipt) != required_keys:
        raise StateMigrationError("quiescence receipt has an unsupported schema")
    if receipt.get("schema") != _QUIESCENCE_SCHEMA:
        raise StateMigrationError("quiescence receipt schema version is invalid")
    journal_hash = receipt.get("journal_sha256")
    if not isinstance(journal_hash, str) or not _HEX64.fullmatch(journal_hash):
        raise StateMigrationError("quiescence receipt journal_sha256 is invalid")
    if expected_journal_sha256 is not None:
        if journal_hash != str(expected_journal_sha256).lower():
            raise StateMigrationError("quiescence receipt does not match deployment journal")
    expected_pids = receipt.get("expected_pids")
    live_pids = receipt.get("live_writer_pids")
    if (not isinstance(expected_pids, list)
            or any(type(p) is not int or p <= 0 for p in expected_pids)):
        raise StateMigrationError("quiescence receipt expected_pids is invalid")
    if (not isinstance(live_pids, list)
            or any(type(p) is not int or p <= 0 for p in live_pids)):
        raise StateMigrationError("quiescence receipt live_writer_pids is invalid")
    if live_pids or receipt.get("writers_stopped") is not True:
        raise StateMigrationError("production writers are not verified stopped")
    if receipt.get("ingress_fenced") is not True:
        raise StateMigrationError("ingress fence is not verified active")
    if type(receipt.get("active_requests")) is not int or receipt["active_requests"] != 0:
        raise StateMigrationError("active requests are not drained to zero")
    if type(receipt.get("queued_requests")) is not int or receipt["queued_requests"] != 0:
        raise StateMigrationError("queued requests are not drained to zero")
    if receipt.get("background_workers_stopped") is not True:
        raise StateMigrationError("background workers are not verified stopped")
    captured = receipt.get("captured_unix")
    if type(captured) is not int or captured <= 0:
        raise StateMigrationError("quiescence receipt timestamp is invalid")
    current = time.time() if now is None else float(now)
    if captured > current + 60.0 or (current - captured) > float(max_age_s):
        raise StateMigrationError("quiescence receipt is stale or from the future")
    return dict(receipt)


def _check_quiescence(
    *,
    writers_quiesced: bool,
    quiescence_receipt: Mapping[str, Any] | None,
    require_quiescence_receipt: bool,
    expected_journal_sha256: str | None = None,
    operation: str,
) -> dict[str, Any] | None:
    if quiescence_receipt is not None:
        return verify_quiescence_receipt(
            quiescence_receipt, expected_journal_sha256=expected_journal_sha256)
    if require_quiescence_receipt:
        raise StateMigrationError(
            f"{operation} requires a verified transaction-bound quiescence receipt")
    if not writers_quiesced:
        raise StateMigrationError(f"{operation} requires quiesced writers")
    return None


def _effective_env_lookup(effective: Mapping[str, str], suffix: str) -> str:
    for prefix in ("LOCUS_", "FI_GW_"):
        key = prefix + suffix
        if key in effective:
            return str(effective[key]).strip()
    return (environment.gateway_env(suffix, "") or "").strip()


def discover_state_sources(
    *,
    config_path: str | os.PathLike[str] | None = None,
    effective_env: Mapping[str, str] | None = None,
    env_file: str | os.PathLike[str] | None = None,
    systemd_unit: str | None = None,
    systemd_scope: str = "user",
) -> list[dict[str, str]]:
    """Discover existing durable state through its current path owners.

    This is an inventory aid, not a second persistence registry: default
    paths come from each store's existing resolver, while configured paths
    come from the effective serving configuration/environment (from a live
    systemd unit, EnvironmentFile, or explicit effective_env mapping rather
    than relying only on the invoking operator shell). Secret values are
    never read or returned. Caller-delivered systemd credentials are
    intentionally outside this file-state migration and must stay on their
    credential-delivery path.

    Missing configured durable sources are refused instead of silently
    omitted from a migration inventory.
    """
    merged_env: dict[str, str] = {}
    if systemd_unit:
        merged_env.update(
            read_systemd_unit_environment(systemd_unit, scope=systemd_scope))
    if env_file is not None:
        merged_env.update(parse_effective_env_file(env_file))
    if effective_env is not None:
        for key, value in effective_env.items():
            if key in _EFFECTIVE_ENV_KEYS:
                merged_env[str(key)] = str(value)

    env_state_dir = _effective_env_lookup(merged_env, "STATE_DIR")
    paths = locus_state_paths()
    state = (
        Path(env_state_dir).expanduser() if env_state_dir
        else paths.state_dir
    )
    launcher_state = (
        Path(env_state_dir).expanduser() if env_state_dir
        else launcher_state_dir()
    )
    env_config = _effective_env_lookup(merged_env, "CONFIG_FILE")
    selected_config = str(config_path or env_config).strip()
    if selected_config:
        config_path_obj = Path(selected_config).expanduser()
        try:
            effective_config = config_file.build_config_from_file(
                str(config_path_obj))
        except Exception as exc:
            raise StateMigrationError(
                "effective gateway configuration could not be inventoried") from exc
    else:
        effective_config = config.GatewayConfig.from_env()

    rows: list[dict[str, str]] = []
    seen_sources: set[str] = set()

    def add(domain: str, source: str | os.PathLike[str], kind: str,
            *, required: bool = False) -> None:
        path = Path(source).expanduser()
        if not path.exists() and not path.is_symlink():
            if required:
                raise StateMigrationError(
                    "a configured durable state source is missing")
            return
        canonical = os.path.abspath(os.fspath(path))
        if canonical in seen_sources:
            return
        rows.append({
            "domain": domain,
            "kind": kind,
            "source": canonical,
            "relative_path": path.name,
        })
        seen_sources.add(canonical)

    def add_directory(domain: str, directory: Path) -> None:
        if not directory.exists() and not directory.is_symlink():
            return
        if directory.is_symlink() or not directory.is_dir():
            raise StateMigrationError(
                "a durable state directory is not a real directory")
        for current, directories, files in os.walk(directory, followlinks=False):
            current_path = Path(current)
            for name in list(directories):
                item = current_path / name
                if item.is_symlink():
                    raise StateMigrationError(
                        "a durable state directory contains a symbolic link")
            for name in files:
                item = current_path / name
                if (name.endswith(".lock")
                        or name.endswith(("-wal", "-shm", "-journal"))):
                    if name.endswith(("-wal", "-shm", "-journal")):
                        database = current_path / name.rsplit("-", 1)[0]
                        if not database.is_file() or database.is_symlink():
                            raise StateMigrationError(
                                "a SQLite sidecar has no safe database owner")
                    continue
                relative = item.relative_to(directory).as_posix()
                if item.is_symlink() or not item.is_file():
                    raise StateMigrationError(
                        "a durable state directory contains an unsafe file")
                canonical = os.path.abspath(os.fspath(item))
                if canonical in seen_sources:
                    continue
                rows.append({
                    "domain": domain,
                    "kind": "sqlite" if item.suffix.lower() in {
                        ".db", ".sqlite", ".sqlite3"} else "file",
                    "source": canonical,
                    "relative_path": relative,
                })
                seen_sources.add(canonical)

    # The config itself is state needed to reproduce the effective route and
    # policy selection; the migration tool copies bytes into its protected,
    # digest-verified snapshot and never prints the contents.
    if selected_config:
        add("gateway_config", selected_config, "file", required=True)

    prices_path = _effective_env_lookup(merged_env, "PRICES_PATH")
    if prices_path:
        add("gateway_config", prices_path, "file", required=True)

    # The launcher owns its two compatibility credentials and may select an
    # existing legacy .fi-gateway directory for an interactive install.
    add("client_credentials", launcher_state / "client_secret", "file")
    add("operator", launcher_state / "status_secret", "file")
    add("deployment", state / "deployment-transaction.json", "file")
    history = state / "deployment-transaction.json.history"
    if history.exists() or history.is_symlink():
        if history.is_symlink() or not history.is_dir():
            raise StateMigrationError(
                "deployment history is not a real directory")
        for item in sorted(history.iterdir()):
            add("deployment", item, "file")
    add("operator", state / "operational-audit.jsonl", "file")

    batch_path = _effective_env_lookup(merged_env, "BATCH_DB_PATH")
    add("batch", batch_path or batch_store.default_job_store_path(), "sqlite",
        required=bool(batch_path))

    admin_override = _effective_env_lookup(merged_env, "DASHBOARD_ADMIN_PATH")
    admin_path = Path(admin_override or admin_accounts.default_admin_path())
    add("dashboard_admin", admin_path, "file", required=bool(admin_override))
    add("dashboard_admin", str(admin_path) + ".audit.jsonl", "file")

    index_override = _effective_env_lookup(merged_env, "DASHBOARD_INDEX_PATH")
    add("dashboard_telemetry",
        index_override or _dashboard_index.default_index_path(),
        "sqlite", required=bool(index_override))
    log_override = _effective_env_lookup(merged_env, "LOG_FILE")
    add("request_log", log_override or _dashboard_index.default_log_path(),
        "file", required=bool(log_override))

    ledger_path = _effective_env_lookup(merged_env, "LEDGER_PATH")
    if ledger_path:
        add("accounting", ledger_path, "sqlite", required=True)

    health_path = _effective_env_lookup(merged_env, "CREDENTIAL_HEALTH_FILE")
    if health_path:
        add("credential_health", health_path, "file", required=True)

    key_store = (
        _effective_env_lookup(merged_env, "CLIENT_KEY_STORE_PATH")
        or str(getattr(effective_config, "client_key_store_path", "") or "").strip()
    )
    if key_store:
        key_path = Path(key_store).expanduser()
        kind = ("sqlite" if key_path.suffix.lower() in {
            ".db", ".sqlite", ".sqlite3"} else "file")
        add("client_keys", key_path, kind, required=True)
        revocation = Path(str(key_path) + ".revocations")
        add("client_key_revocations", revocation, "file")

    manager_enabled = (
        _effective_env_lookup(merged_env, "CREDENTIAL_MANAGER") or "0"
    ).strip().lower()
    if manager_enabled in {"1", "true", "yes", "on"}:
        configured_store = _effective_env_lookup(merged_env, "CREDENTIAL_STORE_DIR")
        store_dir = (Path(configured_store).expanduser() if configured_store
                     else runtime_store._default_store_directory())
        add_directory("credential_store", store_dir)

    # Treat a configured status/application credential as opaque delivery
    # material. Its value is never read into the inventory or emitted.
    if not rows:
        raise StateMigrationError("no durable state sources were discovered")
    return inventory_state_sources(rows)


def prepare_state_snapshot(
    sources: Iterable[Mapping[str, Any]], snapshot_path: str | os.PathLike[str], *,
    writers_quiesced: bool = False,
    quiescence_receipt: Mapping[str, Any] | None = None,
    require_quiescence_receipt: bool = False,
    expected_journal_sha256: str | None = None,
) -> dict[str, Any]:
    """Create and verify a fresh snapshot directory; never overwrite one."""
    inventory = inventory_state_sources(sources)
    target = Path(snapshot_path)
    if target.exists() or target.is_symlink():
        raise StateMigrationError("snapshot destination already exists")
    if not target.parent.is_dir() or target.parent.is_symlink():
        raise StateMigrationError("snapshot parent must be an existing real directory")
    verified_receipt = None
    needs_quiescence = (
        require_quiescence_receipt
        or quiescence_receipt is not None
        or any(row["kind"] == "file" for row in inventory)
    )
    if needs_quiescence:
        verified_receipt = _check_quiescence(
            writers_quiesced=writers_quiesced,
            quiescence_receipt=quiescence_receipt,
            require_quiescence_receipt=require_quiescence_receipt,
            expected_journal_sha256=expected_journal_sha256,
            operation="non-SQLite state snapshot",
        )
    effective_quiesced = bool(writers_quiesced or verified_receipt is not None)

    staging = Path(tempfile.mkdtemp(prefix=".locus-state-snapshot-",
                                    dir=target.parent))
    try:
        artifacts = []
        for row in inventory:
            relative = PurePosixPath(row["domain"]) / row["relative_path"]
            output = staging.joinpath(*relative.parts)
            output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            if row["kind"] == "sqlite":
                database = _backup_sqlite(Path(row["source"]), output)
            else:
                _copy_quiesced_file(Path(row["source"]), output)
                database = None
            os.chmod(output, 0o600)
            artifact = {
                "domain": row["domain"],
                "kind": row["kind"],
                "source": row["source"],
                "relative_path": relative.as_posix(),
                "bytes": output.stat().st_size,
                "sha256": _sha256(output),
            }
            if database is not None:
                artifact["sqlite"] = database
            artifacts.append(artifact)
        manifest: dict[str, Any] = {
            "schema": _MANIFEST_SCHEMA,
            "created_unix": int(time.time()),
            "writers_quiesced": effective_quiesced,
            "artifacts": artifacts,
        }
        if verified_receipt is not None:
            manifest["quiescence_receipt"] = verified_receipt
        manifest_path = staging / _MANIFEST
        with manifest_path.open("x", encoding="utf-8") as handle:
            json.dump(manifest, handle, sort_keys=True, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        verify_state_snapshot(staging)
        os.rename(staging, target)
        parent_fd = os.open(target.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
        return manifest
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def verify_state_snapshot(snapshot_path: str | os.PathLike[str]) -> dict[str, Any]:
    """Verify every artifact's identity, type, digest, and SQLite contents."""
    root = Path(snapshot_path)
    if root.is_symlink() or not root.is_dir():
        raise StateMigrationError("snapshot must be a real directory")
    if stat.S_IMODE(root.lstat().st_mode) & 0o022:
        raise StateMigrationError("snapshot root is writable by group or others")
    manifest_path = root / _MANIFEST
    _regular_nofollow(manifest_path, "migration manifest")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise StateMigrationError("migration manifest is unreadable") from exc
    allowed_top_keys = {
        "schema", "created_unix", "writers_quiesced", "artifacts",
    }
    if "quiescence_receipt" in manifest:
        allowed_top_keys.add("quiescence_receipt")
    if (not isinstance(manifest, dict)
            or set(manifest) != allowed_top_keys
            or manifest.get("schema") != _MANIFEST_SCHEMA
            or type(manifest.get("created_unix")) is not int
            or type(manifest.get("writers_quiesced")) is not bool
            or not isinstance(manifest.get("artifacts"), list)
            or not manifest["artifacts"]):
        raise StateMigrationError("migration manifest schema is invalid")
    if "quiescence_receipt" in manifest:
        # Validate structure/values without rejecting historical snapshots
        # for age during later verification or rollback inspection.
        verify_quiescence_receipt(
            manifest["quiescence_receipt"],
            max_age_s=10 * 365 * 24 * 3600,
        )
    seen = set()
    expected_files = {_MANIFEST}
    for artifact in manifest["artifacts"]:
        if not isinstance(artifact, dict):
            raise StateMigrationError("migration artifact record is invalid")
        relative = _safe_relative(artifact.get("relative_path"))
        kind = artifact.get("kind")
        expected_fields = {
            "domain", "kind", "source", "relative_path", "bytes", "sha256",
        }
        if kind == "sqlite":
            expected_fields.add("sqlite")
        if (set(artifact) != expected_fields
                or not isinstance(artifact.get("domain"), str)
                or not _DOMAIN.fullmatch(artifact["domain"])
                or not relative.startswith(artifact["domain"] + "/")
                or not isinstance(artifact.get("source"), str)
                or not Path(artifact["source"]).is_absolute()
                or type(artifact.get("bytes")) is not int
                or artifact["bytes"] < 0
                or not isinstance(artifact.get("sha256"), str)
                or not re.fullmatch(r"[a-f0-9]{64}", artifact["sha256"])):
            raise StateMigrationError("migration artifact metadata is invalid")
        path = _snapshot_artifact(root, relative)
        info = path.lstat()
        if stat.S_IMODE(info.st_mode) & 0o022:
            raise StateMigrationError("snapshot artifact is writable by group or others")
        if (relative in seen or info.st_size != artifact.get("bytes")
                or _sha256(path) != artifact.get("sha256")):
            raise StateMigrationError("snapshot artifact identity verification failed")
        seen.add(relative)
        expected_files.add(relative)
        if artifact.get("kind") == "sqlite":
            metadata = _sqlite_metadata(path)
            if metadata != artifact.get("sqlite"):
                raise StateMigrationError("SQLite snapshot contents changed")
        elif artifact.get("kind") != "file":
            raise StateMigrationError("snapshot artifact kind is invalid")
    actual_files = set()
    for current, directories, files in os.walk(root, followlinks=False):
        current_path = Path(current)
        for name in directories:
            if (current_path / name).is_symlink():
                raise StateMigrationError("snapshot contains a symbolic link")
        for name in files:
            file_path = current_path / name
            if file_path.is_symlink():
                raise StateMigrationError("snapshot contains a symbolic link")
            actual_files.add(file_path.relative_to(root).as_posix())
    if actual_files != expected_files:
        raise StateMigrationError("snapshot contains missing or unmanifested files")
    return manifest


def apply_state_snapshot(
    snapshot_path: str | os.PathLike[str], destination: str | os.PathLike[str], *,
    writers_quiesced: bool = False,
    quiescence_receipt: Mapping[str, Any] | None = None,
    require_quiescence_receipt: bool = False,
    expected_journal_sha256: str | None = None,
    owner: tuple[int, int] | None = None,
) -> Path:
    """Copy a verified snapshot into a new root, preserving rollback evidence.

    ``owner`` optionally sets the numeric service UID/GID on the new tree.
    Ownership can only be changed by root; the existing snapshot is untouched.
    """
    _check_quiescence(
        writers_quiesced=writers_quiesced,
        quiescence_receipt=quiescence_receipt,
        require_quiescence_receipt=require_quiescence_receipt,
        expected_journal_sha256=expected_journal_sha256,
        operation="applying migrated state",
    )
    snapshot = Path(snapshot_path)
    destination_path = Path(destination)
    verify_state_snapshot(snapshot)
    if destination_path.exists() or destination_path.is_symlink():
        raise StateMigrationError("state destination already exists")
    if (not destination_path.parent.is_dir()
            or destination_path.parent.is_symlink()):
        raise StateMigrationError("state destination parent must be an existing real directory")
    staging_parent = Path(tempfile.mkdtemp(
        prefix=".locus-state-apply-", dir=destination_path.parent))
    staged = staging_parent / "state"
    try:
        shutil.copytree(snapshot, staged, symlinks=True)
        _set_state_owner(staged, owner)
        # Verify the copied tree before publishing it. The source snapshot is
        # retained unchanged as the rollback source if the candidate later
        # writes to this new state root.
        verify_state_snapshot(staged)
        os.rename(staged, destination_path)
        parent_fd = os.open(destination_path.parent,
                            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
        verify_state_snapshot(destination_path)
    finally:
        shutil.rmtree(staging_parent, ignore_errors=True)
    return destination_path


def restore_state_snapshot(
    snapshot_path: str | os.PathLike[str], destination: str | os.PathLike[str], *,
    writers_quiesced: bool = False,
    quiescence_receipt: Mapping[str, Any] | None = None,
    require_quiescence_receipt: bool = False,
    expected_journal_sha256: str | None = None,
    owner: tuple[int, int] | None = None,
) -> Path:
    """Restore a snapshot into a new root, preserving every existing path."""
    _check_quiescence(
        writers_quiesced=writers_quiesced,
        quiescence_receipt=quiescence_receipt,
        require_quiescence_receipt=require_quiescence_receipt,
        expected_journal_sha256=expected_journal_sha256,
        operation="restoring migrated state",
    )
    source = Path(snapshot_path)
    verify_state_snapshot(source)
    target = Path(destination)
    if target.exists() or target.is_symlink():
        raise StateMigrationError("restore destination already exists")
    if not target.parent.is_dir() or target.parent.is_symlink():
        raise StateMigrationError("restore parent must be an existing real directory")
    staging = Path(tempfile.mkdtemp(prefix=".locus-state-restore-",
                                    dir=target.parent))
    try:
        for child in source.iterdir():
            if child.is_symlink():
                raise StateMigrationError("snapshot contains a symbolic link")
            target_child = staging / child.name
            if child.is_dir():
                shutil.copytree(child, target_child, symlinks=True)
            elif child.is_file():
                shutil.copyfile(child, target_child)
                os.chmod(target_child, 0o600)
            else:
                raise StateMigrationError("snapshot contains an unsupported entry")
        _set_state_owner(staging, owner)
        verify_state_snapshot(staging)
        os.rename(staging, target)
        parent_fd = os.open(target.parent,
                            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
        verify_state_snapshot(target)
        return target
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def _resolve_system_owner(user: str, group: str) -> tuple[int, int]:
    try:
        uid = pwd.getpwnam(user).pw_uid
        gid = grp.getgrnam(group).gr_gid
    except KeyError as exc:
        raise StateMigrationError(
            f"service account or group is not provisioned: {user}:{group}") from exc
    return uid, gid


def build_destination_plan(
    manifest: Mapping[str, Any],
    *,
    gateway_state_dir: str | os.PathLike[str] = "/var/lib/locus-gateway",
    dashboard_state_dir: str | os.PathLike[str] = "/var/lib/locus-dashboard",
    config_dir: str | os.PathLike[str] = "/etc/locus",
    log_dir: str | os.PathLike[str] = "/var/log/locus",
    ledger_path: str | os.PathLike[str] | None = None,
    client_key_store_path: str | os.PathLike[str] | None = None,
    gateway_user: str = "locus-gateway",
    gateway_group: str = "locus-gateway",
    dashboard_user: str = "locus-dashboard",
    dashboard_group: str = "locus-dashboard",
    log_group: str = "locus-logs",
    config_user: str = "root",
) -> list[dict[str, Any]]:
    """Map domain-grouped snapshot artifacts to canonical service paths (LOC-D08).

    Every artifact receives an explicit destination path, owner user/group,
    permission mode, and state-owner contract name. The snapshot itself is
    never modified and remains independent rollback material.
    """
    gw_state = Path(gateway_state_dir)
    dash_state = Path(dashboard_state_dir)
    cfg_dir = Path(config_dir)
    logs_dir = Path(log_dir)
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise StateMigrationError("migration manifest has no artifacts to map")

    entries: list[dict[str, Any]] = []
    seen_destinations: set[str] = set()

    for artifact in artifacts:
        if not isinstance(artifact, Mapping):
            raise StateMigrationError("migration artifact entry is invalid")
        domain = str(artifact.get("domain", ""))
        rel = _safe_relative(artifact.get("relative_path"))
        kind = str(artifact.get("kind", ""))
        sha256 = str(artifact.get("sha256", ""))
        parts = PurePosixPath(rel).parts
        if len(parts) < 2 or parts[0] != domain:
            raise StateMigrationError("snapshot relative_path does not match domain")
        inner = PurePosixPath(*parts[1:])
        leaf = inner.name

        if domain == "operator":
            dest = gw_state / inner
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = (
                "operator_status_credential" if leaf == "status_secret"
                else "operational_audit_log"
            )
        elif domain == "client_credentials":
            dest = gw_state / inner
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "client_credential_default"
        elif domain == "gateway_config":
            if leaf.endswith(".toml"):
                dest = cfg_dir / "gateway.toml"
                owner_contract = "gateway_configuration"
            else:
                dest = cfg_dir / inner
                owner_contract = "gateway_pricing_catalog"
            user, group, mode = config_user, gateway_group, 0o640
        elif domain == "accounting":
            dest = Path(ledger_path) if ledger_path else (gw_state / leaf)
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "accounting_ledger"
        elif domain == "batch":
            dest = gw_state / inner
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "batch_job_store"
        elif domain == "client_keys":
            dest = (Path(client_key_store_path) if client_key_store_path
                    else (gw_state / leaf))
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "client_key_store"
        elif domain == "client_key_revocations":
            dest = (Path(str(client_key_store_path) + ".revocations")
                    if client_key_store_path else (gw_state / leaf))
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "client_key_revocations"
        elif domain == "credential_health":
            dest = gw_state / inner
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "credential_health"
        elif domain == "credential_store":
            dest = gw_state / "credentials" / inner
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "managed_credential_store"
        elif domain == "deployment":
            if leaf == "deployment-transaction.json":
                dest = gw_state / leaf
            else:
                dest = gw_state / "deployment-transaction.json.history" / inner
            user, group, mode = gateway_user, gateway_group, 0o600
            owner_contract = "deployment_journal"
        elif domain == "dashboard_admin":
            dest = dash_state / inner
            user, group, mode = dashboard_user, dashboard_group, 0o600
            owner_contract = "dashboard_admin_store"
        elif domain == "dashboard_telemetry":
            dest = dash_state / inner
            user, group, mode = dashboard_user, dashboard_group, 0o600
            owner_contract = "dashboard_telemetry_index"
        elif domain == "request_log":
            dest = logs_dir / "gateway-requests.jsonl"
            user, group, mode = gateway_user, log_group, 0o640
            owner_contract = "sanitized_request_log"
        else:
            raise StateMigrationError(
                f"unmapped state migration domain: {domain}")

        dest_str = os.path.abspath(os.fspath(dest))
        if dest_str in seen_destinations:
            raise StateMigrationError(
                f"duplicate migration destination path: {dest_str}")
        seen_destinations.add(dest_str)
        entry: dict[str, Any] = {
            "domain": domain,
            "kind": kind,
            "source_relative": rel,
            "destination": dest_str,
            "owner_user": user,
            "owner_group": group,
            "mode": mode,
            "state_owner": owner_contract,
            "sha256": sha256,
        }
        if "sqlite" in artifact:
            entry["sqlite"] = artifact["sqlite"]
        entries.append(entry)
    return entries


def apply_state_to_destinations(
    snapshot_path: str | os.PathLike[str],
    destination_plan: Iterable[Mapping[str, Any]],
    *,
    writers_quiesced: bool = False,
    quiescence_receipt: Mapping[str, Any] | None = None,
    require_quiescence_receipt: bool = False,
    expected_journal_sha256: str | None = None,
    resolve_owner: Callable[[str, str], tuple[int, int]] | None = None,
    apply_ownership: bool = False,
    reuse_identical: bool = True,
) -> dict[str, Any]:
    """Publish verified snapshot artifacts to their canonical service paths (LOC-D08).

    Preserves the source snapshot intact as rollback material. Refuses to
    overwrite conflicting destinations; identical verified destinations can be
    reused idempotently when ``reuse_identical`` is True.
    """
    verified_receipt = _check_quiescence(
        writers_quiesced=writers_quiesced,
        quiescence_receipt=quiescence_receipt,
        require_quiescence_receipt=require_quiescence_receipt,
        expected_journal_sha256=expected_journal_sha256,
        operation="applying migrated state to service destinations",
    )
    snapshot = Path(snapshot_path)
    manifest = verify_state_snapshot(snapshot)
    artifacts_by_rel = {
        item["relative_path"]: item for item in manifest["artifacts"]
    }
    plan_items = list(destination_plan)
    if not plan_items:
        raise StateMigrationError("destination plan is empty")

    owner_resolver = resolve_owner or _resolve_system_owner
    results: list[dict[str, Any]] = []

    for item in plan_items:
        rel = _safe_relative(item.get("source_relative"))
        if rel not in artifacts_by_rel:
            raise StateMigrationError(
                f"destination plan references unmanifested artifact: {rel}")
        artifact = artifacts_by_rel[rel]
        if item.get("sha256") != artifact["sha256"]:
            raise StateMigrationError(
                f"destination plan digest mismatch for {rel}")
        dest_raw = item.get("destination")
        if not isinstance(dest_raw, str) or not Path(dest_raw).is_absolute():
            raise StateMigrationError("destination path must be absolute")
        dest = Path(dest_raw)
        _reject_symlink_components(dest, "destination")
        mode = int(item.get("mode", 0o600))
        if mode & 0o022:
            raise StateMigrationError(
                "destination mode must not grant group or world write")

        src_file = _snapshot_artifact(snapshot, rel)
        owner_pair: tuple[int, int] | None = None
        if apply_ownership:
            owner_pair = owner_resolver(
                str(item["owner_user"]), str(item["owner_group"]))

        action = "installed"
        if dest.exists() or dest.is_symlink():
            if dest.is_symlink() or not dest.is_file():
                raise StateMigrationError(
                    f"destination exists with unsafe file type: {dest}")
            if reuse_identical and _sha256(dest) == artifact["sha256"]:
                if artifact["kind"] == "sqlite":
                    if _sqlite_metadata(dest) != artifact["sqlite"]:
                        raise StateMigrationError(
                            f"existing SQLite destination failed parity check: {dest}")
                action = "reused"
            else:
                raise StateMigrationError(
                    f"conflicting state file already exists at {dest}")
        else:
            dest.parent.mkdir(parents=True, exist_ok=True)
            tmp_fd, tmp_name = tempfile.mkstemp(
                prefix=".locus-migrate-", dir=dest.parent)
            tmp_path = Path(tmp_name)
            try:
                with os.fdopen(tmp_fd, "wb") as out_handle:
                    with src_file.open("rb") as in_handle:
                        shutil.copyfileobj(in_handle, out_handle, length=1024 * 1024)
                    out_handle.flush()
                    os.fsync(out_handle.fileno())
                os.chmod(tmp_path, mode)
                if owner_pair is not None:
                    uid, gid = owner_pair
                    if os.geteuid() != 0 and (uid, gid) != (os.geteuid(), os.getegid()):
                        raise StateMigrationError(
                            "changing destination ownership requires root privileges")
                    os.chown(tmp_path, uid, gid, follow_symlinks=False)
                if _sha256(tmp_path) != artifact["sha256"]:
                    raise StateMigrationError(
                        f"copied destination digest mismatch for {dest}")
                if artifact["kind"] == "sqlite":
                    if _sqlite_metadata(tmp_path) != artifact["sqlite"]:
                        raise StateMigrationError(
                            f"copied SQLite destination failed integrity check: {dest}")
                os.rename(tmp_path, dest)
                parent_fd = os.open(
                    dest.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                try:
                    os.fsync(parent_fd)
                finally:
                    os.close(parent_fd)
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise

        results.append({
            "domain": artifact["domain"],
            "source_relative": rel,
            "destination": str(dest),
            "state_owner": str(item.get("state_owner", "")),
            "owner_user": str(item.get("owner_user", "")),
            "owner_group": str(item.get("owner_group", "")),
            "mode": oct(mode),
            "sha256": artifact["sha256"],
            "action": action,
        })

    return {
        "schema": _MANIFEST_SCHEMA,
        "snapshot_path": str(snapshot),
        "snapshot_preserved": True,
        "quiescence_verified": verified_receipt is not None,
        "applied_count": len(results),
        "destinations": results,
    }


def execute_state_preserving_rollback(
    *,
    candidate_state_sources: Iterable[Mapping[str, Any]],
    rollback_snapshot_path: str | os.PathLike[str],
    rollback_destination_plan_factory: Callable[[Mapping[str, Any]], list[dict[str, Any]]],
    pre_cutover_snapshot_path: str | os.PathLike[str],
    quiescence_receipt: Mapping[str, Any],
    expected_journal_sha256: str | None = None,
    resolve_owner: Callable[[str, str], tuple[int, int]] | None = None,
    apply_ownership: bool = False,
) -> dict[str, Any]:
    """Roll back to a prior release while preserving post-cutover durable writes (LOC-D10).

    Never overwrites newer accounting, application-key, or authorization state
    with the pre-cutover snapshot. Instead:
    1. Verifies the candidate is quiesced (stopped & drained).
    2. Verifies the pre-cutover snapshot remains intact as forensic evidence.
    3. Captures a fresh verified post-candidate snapshot of the live state.
    4. Publishes that post-candidate snapshot to the rollback release's
       canonical destinations so all newly written durable records survive.
    """
    verified_receipt = verify_quiescence_receipt(
        quiescence_receipt, expected_journal_sha256=expected_journal_sha256)
    pre_manifest = verify_state_snapshot(pre_cutover_snapshot_path)
    post_manifest = prepare_state_snapshot(
        candidate_state_sources,
        rollback_snapshot_path,
        quiescence_receipt=verified_receipt,
        require_quiescence_receipt=True,
        expected_journal_sha256=expected_journal_sha256,
    )

    pre_sqlite_counts: dict[str, dict[str, int]] = {}
    for art in pre_manifest["artifacts"]:
        if art.get("kind") == "sqlite" and art.get("domain") in _STATE_PRESERVING_ROLLBACK_DOMAINS:
            pre_sqlite_counts[art["relative_path"]] = dict(art["sqlite"]["tables"])

    preserved_deltas: dict[str, dict[str, dict[str, int]]] = {}
    for art in post_manifest["artifacts"]:
        rel = art["relative_path"]
        if art.get("kind") == "sqlite" and rel in pre_sqlite_counts:
            before_tables = pre_sqlite_counts[rel]
            after_tables = dict(art["sqlite"]["tables"])
            table_deltas: dict[str, dict[str, int]] = {}
            for table, before_count in before_tables.items():
                after_count = int(after_tables.get(table, 0))
                if after_count < before_count:
                    raise StateMigrationError(
                        f"post-candidate SQLite table {rel}:{table} shrank "
                        f"({before_count} -> {after_count}); refusing rollback overwrite"
                    )
                table_deltas[table] = {
                    "before": before_count,
                    "after": after_count,
                    "preserved_new_rows": after_count - before_count,
                }
            preserved_deltas[rel] = table_deltas

    destination_plan = rollback_destination_plan_factory(post_manifest)
    apply_receipt = apply_state_to_destinations(
        rollback_snapshot_path,
        destination_plan,
        quiescence_receipt=verified_receipt,
        require_quiescence_receipt=True,
        expected_journal_sha256=expected_journal_sha256,
        resolve_owner=resolve_owner,
        apply_ownership=apply_ownership,
        reuse_identical=True,
    )

    return {
        "schema": _MANIFEST_SCHEMA,
        "rollback_mode": "state_preserving_forward_capture",
        "pre_cutover_snapshot_preserved": True,
        "pre_cutover_snapshot_path": str(pre_cutover_snapshot_path),
        "post_candidate_snapshot_path": str(rollback_snapshot_path),
        "quiescence_receipt": verified_receipt,
        "preserved_sqlite_deltas": preserved_deltas,
        "apply_receipt": apply_receipt,
    }


def _set_state_owner(root: Path, owner: tuple[int, int] | None) -> None:
    """Set ownership on a newly created tree without following symlinks."""
    if owner is None:
        return
    if (not isinstance(owner, tuple) or len(owner) != 2
            or any(type(value) is not int or value < 0 for value in owner)):
        raise StateMigrationError("state owner must be a numeric UID/GID pair")
    uid, gid = owner
    if os.geteuid() != 0 and (uid, gid) != (os.geteuid(), os.getegid()):
        raise StateMigrationError(
            "changing state ownership requires root privileges")
    entries = [root]
    for current, directories, files in os.walk(root, followlinks=False):
        current_path = Path(current)
        entries.extend(current_path / name for name in directories)
        entries.extend(current_path / name for name in files)
    for entry in entries:
        if entry.is_symlink():
            raise StateMigrationError("state ownership refuses symbolic links")
        os.chown(entry, uid, gid, follow_symlinks=False)


__all__ = [
    "StateMigrationError",
    "parse_effective_env_file",
    "read_systemd_unit_environment",
    "build_quiescence_receipt",
    "verify_quiescence_receipt",
    "inventory_state_sources",
    "discover_state_sources",
    "prepare_state_snapshot",
    "verify_state_snapshot",
    "apply_state_snapshot",
    "restore_state_snapshot",
    "build_destination_plan",
    "apply_state_to_destinations",
    "execute_state_preserving_rollback",
]
