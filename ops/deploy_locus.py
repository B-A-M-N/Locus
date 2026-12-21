#!/usr/bin/env python3
"""Unprivileged deployment planner, host baseline collector, and legacy precheck.

Addresses LOC-D01, LOC-D02, LOC-D04, LOC-D11, LOC-D14, LOC-D15, LOC-R02,
LOC-R10, LOC-R12, LOC-R15, LOC-R17:
- Emits strict schema-v2 plans with typed fields only (no raw unit directives
  or arbitrary privileged destination paths).
- Fails closed on any state-discovery error (LOC-R10) and explicitly classifies
  every expected durable-state domain.
- Derives effective production environment directly from the serving unit
  without imposing hardcoded policy values, and records an explicit policy_diff
  (LOC-R12).
- Qualifies the rollback release as an executable, state-preserving recovery
  target before permitting cutover planning (LOC-R15).
"""
from __future__ import annotations

import argparse
import getpass
import hashlib
import json
import os
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
import shutil
import signal
import contextlib
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Mapping

ROOT = Path(__file__).resolve().parents[1]

# LOC-R35-005 (finding 04): a bound artifact digest is always a 64-hex string.
_REHEARSAL_HEX64 = re.compile(r"^[a-f0-9]{64}$")


def _rehearsal_amount_matches(raw: Any, expected: Decimal) -> bool:
    """Compare a ledger amount cell (str/Decimal) with the expected price."""
    try:
        return Decimal(str(raw)) == expected
    except (InvalidOperation, ValueError):
        return False


_REHEARSAL_EXPECTED_INPUT_TOKENS = 2
_REHEARSAL_EXPECTED_OUTPUT_TOKENS = 2


def _validate_rehearsal_settlement_row(
    row: Mapping[str, Any],
    expected_amount: Decimal,
    label: str,
) -> None:
    """One settlement validator for BOTH rehearsal rows (finding 02).

    Applies identical strict checks to the candidate and the post-rollback
    settlement: distinct nonempty attempt id, expected provider, account,
    model, exact price version, priced=true, wasted=false, expected
    input/output usage and exact decimal cost. The restored row is never
    held to weaker checks than the candidate.
    """
    if not str(row.get("attempt_id") or "").strip():
        raise ValueError(f"{label} settlement has an empty attempt id: {row}")
    if row.get("provider") != "rehearsal":
        raise ValueError(
            f"{label} settlement provider mismatch: {row.get('provider')!r}"
        )
    # The rehearsal gateway serves the environment named after its provider
    # (LOCUS_PROVIDER_ID=rehearsal; the environment IS the account family),
    # so the ledger account must be exactly "rehearsal".
    if row.get("account") != "rehearsal":
        raise ValueError(
            f"{label} settlement account mismatch: {row.get('account')!r}"
        )
    if row.get("model") != "post-cutover-rehearsal":
        raise ValueError(
            f"{label} settlement model mismatch: {row.get('model')!r}"
        )
    if row.get("price_version") != "rehearsal-1":
        raise ValueError(
            f"{label} settlement price_version mismatch: {row.get('price_version')!r}"
        )
    if int(row.get("priced") or 0) != 1:
        raise ValueError(f"{label} settlement is not priced: {row}")
    if int(row.get("wasted") or 0) != 0:
        raise ValueError(f"{label} settlement is wasted: {row}")
    if row.get("cost") is None or not _rehearsal_amount_matches(
        row["cost"], expected_amount
    ):
        raise ValueError(
            f"{label} settlement amount not verified: cost={row.get('cost')}"
        )
    # Expected usage: (2 input + 2 output) tokens at 0.25/token = 1.0.
    detail = row.get("usage_detail")
    if not isinstance(detail, str) or not detail.strip():
        raise ValueError(
            f"{label} settlement carries no usage detail; token usage "
            f"cannot be verified: {row}"
        )
    try:
        tokens = decode_usage_detail(detail)
    except ValueError as exc:
        raise ValueError(
            f"{label} settlement usage detail is unreadable: {exc}: {row}"
        ) from exc
    input_tc = tokens.get("input_tokens")
    output_tc = tokens.get("output_tokens")
    for name, tc, expected in (
        ("input_tokens", input_tc, _REHEARSAL_EXPECTED_INPUT_TOKENS),
        ("output_tokens", output_tc, _REHEARSAL_EXPECTED_OUTPUT_TOKENS),
    ):
        if tc is None or int(tc.value) != expected:
            raise ValueError(
                f"{label} settlement {name} mismatch: "
                f"expected {expected}, got {getattr(tc, 'value', None)}"
            )


if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.accounting.usage import decode_usage_detail
from gateway.control.active_release import (
    CLI_PROTOCOL_VERSION,
    SUPPORTED_CLI_PROTOCOL_VERSIONS,
    cli_protocol_compatible,
    read_active_release_descriptor,
)
from gateway.deployment.service_profile import (
    PROVIDER_CREDENTIAL_NAMES,
    required_provider_credentials,
)
from gateway.deployment.state_migration import (
    build_destination_plan,
    build_quiescence_receipt,
    discover_state_sources,
    execute_state_preserving_rollback,
    prepare_state_snapshot,
    read_systemd_unit_environment,
)
from gateway.runtime.deployment_identity import verified_release_artifacts

PLAN_SCHEMA = 2
DEFAULT_DEPLOY_STATUS_PROJECTION = Path("/usr/local/share/locus/deployment-status.json")

EXPECTED_STATE_DOMAINS = (
    "accounting",
    "gateway_config",
    "client_credentials",
    "operator",
    "batch",
    "dashboard_admin",
    "dashboard_telemetry",
    "request_log",
    "deployment",
    "client_keys",
    "credential_store",
)

OPTIONAL_STATE_DOMAINS = frozenset({
    "client_keys",
    "credential_store",
    "credential_health",
    "client_key_revocations",
})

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


def _run_ro(argv: list[str], *, timeout: float = 10.0) -> tuple[int, str]:
    try:
        proc = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, check=False)
        return proc.returncode, proc.stdout.strip()
    except OSError:
        return 127, ""


def _deploy_status_projection_path() -> Path:
    override = (os.environ.get("LOCUS_DEPLOY_STATUS_PROJECTION") or "").strip()
    return Path(override) if override else DEFAULT_DEPLOY_STATUS_PROJECTION


def inspect_transaction_journal(tx_path: Path) -> dict[str, Any]:
    """Classify a transaction journal without conflating unreadable with missing (LOC-R19-04).

    Distinct statuses:
    - ``missing``: file does not exist
    - ``unsafe_type``: symlink or non-regular file
    - ``unreadable``: exists but invoking user lacks read permission
    - ``malformed``: readable but invalid UTF-8 / JSON / non-object
    - ``superseded``: valid JSON with terminal ``SUPERSEDED`` state
    - ``readable``: valid JSON in any other state
    """
    try:
        info = tx_path.lstat()
    except FileNotFoundError:
        return {"present": False, "readable": False, "status": "missing", "path": str(tx_path)}
    except PermissionError:
        return {
            "present": True,
            "readable": False,
            "status": "unreadable",
            "path": str(tx_path),
            "error": "parent_directory_permission_denied",
        }
    except OSError as exc:
        return {
            "present": False,
            "readable": False,
            "status": "unreadable",
            "path": str(tx_path),
            "error": type(exc).__name__,
        }

    owner_uid = info.st_uid
    mode_oct = oct(stat.S_IMODE(info.st_mode))
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return {
            "present": True,
            "readable": False,
            "status": "unsafe_type",
            "path": str(tx_path),
            "owner_uid": owner_uid,
            "mode": mode_oct,
        }

    try:
        raw = tx_path.read_bytes()
    except PermissionError:
        return {
            "present": True,
            "readable": False,
            "status": "unreadable",
            "path": str(tx_path),
            "owner_uid": owner_uid,
            "mode": mode_oct,
            "error": "permission_denied",
        }
    except OSError as exc:
        return {
            "present": True,
            "readable": False,
            "status": "unreadable",
            "path": str(tx_path),
            "owner_uid": owner_uid,
            "mode": mode_oct,
            "error": type(exc).__name__,
        }

    try:
        tx_data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {
            "present": True,
            "readable": True,
            "status": "malformed",
            "path": str(tx_path),
            "owner_uid": owner_uid,
            "mode": mode_oct,
            "sha256": hashlib.sha256(raw).hexdigest(),
        }

    if not isinstance(tx_data, dict):
        return {
            "present": True,
            "readable": True,
            "status": "malformed",
            "path": str(tx_path),
            "owner_uid": owner_uid,
            "mode": mode_oct,
            "sha256": hashlib.sha256(raw).hexdigest(),
        }

    state_val = str(tx_data.get("state") or "")
    is_superseded = state_val == "SUPERSEDED"
    result: dict[str, Any] = {
        "present": True,
        "readable": True,
        "status": "superseded" if is_superseded else "readable",
        "path": str(tx_path),
        "owner_uid": owner_uid,
        "mode": mode_oct,
        "sha256": hashlib.sha256(raw).hexdigest(),
        "state": state_val or None,
        "stage": tx_data.get("stage"),
        "candidate_release_id": (tx_data.get("candidate") or {}).get("release_id")
        if isinstance(tx_data.get("candidate"), dict) else None,
        "candidate_override_written": tx_data.get("candidate_override_written"),
        "candidate_started": tx_data.get("candidate_started"),
        "activation_authorized": tx_data.get("activation_authorized"),
        "expected_routes": tx_data.get("expected_routes"),
    }
    if is_superseded:
        result["superseded_by"] = tx_data.get("superseded_by") or tx_data.get("approval_ref")
    return result


def read_privileged_status_projection(path: Path | None = None) -> dict[str, Any]:
    """Read the sanitized nonsecret deployment status projection for unprivileged callers."""
    target = path or _deploy_status_projection_path()
    try:
        info = target.lstat()
    except FileNotFoundError:
        return {"present": False, "status": "missing", "path": str(target)}
    except PermissionError:
        return {"present": True, "status": "unreadable", "path": str(target)}
    except OSError:
        return {"present": False, "status": "unreadable", "path": str(target)}
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return {"present": True, "status": "unsafe_type", "path": str(target)}
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"present": True, "status": "malformed", "path": str(target)}
    if not isinstance(data, dict):
        return {"present": True, "status": "malformed", "path": str(target)}
    return {"present": True, "status": "readable", "path": str(target), **data}


def _discover_active_system_template_units(prefix: str) -> list[str]:
    """Discover active or loaded templated system units (e.g. locus-gateway@*.service)."""
    rc, out = _run_ro([
        "systemctl", "list-units", "--type=service", "--all",
        "--no-legend", "--no-pager", f"{prefix}@*.service",
    ])
    if rc != 0 or not out:
        return []
    units: list[str] = []
    for line in out.splitlines():
        parts = line.split()
        if not parts:
            continue
        unit_name = parts[0].lstrip("●").strip()
        if unit_name.startswith(f"{prefix}@") and unit_name.endswith(".service"):
            units.append(unit_name)
    return sorted(set(units))


def collect_host_baseline(
    *,
    legacy_tx_path: Path | None = None,
    projection_path: Path | None = None,
    descriptor_path: Path | None = None,
) -> dict[str, Any]:
    """Capture fresh, content-free serving host baseline (LOC-D04, LOC-R19-04, LOC-R19-05)."""
    boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()
    _, boot_since = _run_ro(["uptime", "-s"])

    def _unit_props(unit: str, scope: str) -> dict[str, str]:
        cmd = ["systemctl"]
        if scope == "user":
            cmd.append("--user")
        cmd.extend([
            "show", unit,
            "-p", "LoadState", "-p", "ActiveState", "-p", "SubState",
            "-p", "UnitFileState", "-p", "MainPID", "-p", "ExecMainStartTimestamp",
            "-p", "DropInPaths", "-p", "Environment",
        ])
        rc, out = _run_ro(cmd)
        if rc != 0:
            return {"error": f"systemctl exited {rc}"}
        props: dict[str, str] = {}
        for line in out.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                if k == "Environment":
                    safe_tokens = [
                        tok for tok in v.split()
                        if not any(s in tok.split("=", 1)[0].upper()
                                   for s in ("KEY", "SECRET", "TOKEN", "PASS"))
                    ]
                    props[k] = " ".join(safe_tokens)
                else:
                    props[k] = v
        return props

    # System-service native discovery (LOC-R19-05).
    descriptor, descriptor_reason = read_active_release_descriptor(descriptor_path)
    authority_unit = _unit_props("locus-concurrencyd.service", "system")
    broker_unit = _unit_props("locus-operator-broker.service", "system")
    system_gw_units = _discover_active_system_template_units("locus-gateway")
    system_dash_units = _discover_active_system_template_units("locus-dashboard")
    if descriptor is not None:
        desc_gw = f"locus-gateway@{descriptor.release_id}.service"
        desc_dash = f"locus-dashboard@{descriptor.release_id}.service"
        if desc_gw not in system_gw_units:
            system_gw_units.append(desc_gw)
        if desc_dash not in system_dash_units:
            system_dash_units.append(desc_dash)

    system_services: dict[str, dict[str, str]] = {
        "locus-concurrencyd.service": authority_unit,
        "locus-operator-broker.service": broker_unit,
    }
    active_system_gateway_unit: str | None = None
    active_system_dashboard_unit: str | None = None
    active_system_release_id: str | None = descriptor.release_id if descriptor else None
    for unit in system_gw_units:
        props = _unit_props(unit, "system")
        system_services[unit] = props
        if props.get("ActiveState") == "active" and active_system_gateway_unit is None:
            active_system_gateway_unit = unit
            if active_system_release_id is None:
                active_system_release_id = unit[len("locus-gateway@"):-len(".service")]
    for unit in system_dash_units:
        props = _unit_props(unit, "system")
        system_services[unit] = props
        if props.get("ActiveState") == "active" and active_system_dashboard_unit is None:
            active_system_dashboard_unit = unit

    # Legacy user-service discovery (retained for initial migration & diagnostics).
    gateway_unit = _unit_props("fi-gateway.service", "user")
    dashboard_unit = _unit_props("locus-dashboard.service", "user")

    current_authority_link = Path("/usr/local/share/locus/current")
    authority_release = (
        current_authority_link.resolve().name if current_authority_link.exists() else None
    )

    tx_path = legacy_tx_path or (Path.home() / ".local/state/locus/deployment-transaction.json")
    tx_info = inspect_transaction_journal(tx_path)
    projection_info = read_privileged_status_projection(projection_path)

    dropin_30 = Path.home() / ".config/systemd/user/fi-gateway.service.d/30-candidate.conf"
    start_paused_from_override = False
    try:
        if dropin_30.is_file() and not dropin_30.is_symlink():
            start_paused_from_override = "LOCUS_START_PAUSED=1" in dropin_30.read_text(encoding="utf-8")
    except OSError:
        start_paused_from_override = False

    if active_system_gateway_unit is not None or descriptor is not None:
        deployment_layout = "system_service"
    elif gateway_unit.get("ActiveState") == "active":
        deployment_layout = "legacy_user_service"
    else:
        deployment_layout = "unconfigured"

    return {
        "schema": 1,
        "captured_unix": int(time.time()),
        "boot_id": boot_id,
        "boot_since": boot_since,
        "deployment_layout": deployment_layout,
        "active_system_gateway_unit": active_system_gateway_unit,
        "active_system_dashboard_unit": active_system_dashboard_unit,
        "active_release_id": active_system_release_id,
        "active_release_descriptor": (
            {"present": True, **descriptor.to_dict()}
            if descriptor is not None
            else {"present": False, "reason": descriptor_reason}
        ),
        "privileged_transaction_projection": projection_info,
        "user_services": {
            "fi-gateway.service": gateway_unit,
            "locus-dashboard.service": dashboard_unit,
        },
        "system_services": system_services,
        "authority_release": authority_release,
        "qualification_unit_present": Path(
            "/run/systemd/system/locus-gateway-qualification@.service"
        ).exists(),
        "legacy_transaction": tx_info,
        "drain_root_cause": (
            "surviving_30_candidate_conf_start_paused_on_reboot"
            if start_paused_from_override else "none"
        ),
        "surviving_candidate_override": str(dropin_30) if dropin_30.is_file() else None,
        "missing_production_paths": [
            p for p in ("/etc/locus", "/var/lib/locus-gateway", "/var/lib/locus-dashboard", "/var/log/locus")
            if not Path(p).exists()
        ],
    }


def check_legacy_reconciliation_readiness(
    *,
    legacy_tx_path: Path | None = None,
    projection_path: Path | None = None,
    descriptor_path: Path | None = None,
) -> dict[str, Any]:
    """Read-only precheck for LOC-D15 / LOC-R19-04 legacy transaction reconciliation."""
    baseline = collect_host_baseline(
        legacy_tx_path=legacy_tx_path,
        projection_path=projection_path,
        descriptor_path=descriptor_path,
    )
    tx = baseline["legacy_transaction"]
    proj = baseline["privileged_transaction_projection"]
    surviving = baseline["surviving_candidate_override"]
    blockers: list[str] = []

    already_reconciled = (
        tx.get("status") == "superseded"
        or (
            proj.get("status") == "readable"
            and proj.get("legacy_reconciled") is True
        )
        or (
            baseline.get("deployment_layout") == "system_service"
            and tx.get("status") == "unreadable"
            and tx.get("owner_uid") == 0
        )
    )
    if already_reconciled:
        return {
            "schema": 1,
            "checked_unix": int(time.time()),
            "deployment_layout": baseline["deployment_layout"],
            "legacy_transaction": tx,
            "privileged_transaction_projection": proj,
            "surviving_candidate_override": surviving,
            "already_reconciled": True,
            "reconcile_legacy_ready_now": False,
            "blockers": [],
            "recommended_action": (
                "Legacy migration is already complete; use 'deploy_locus.py plan --phase upgrade' "
                "for subsequent system-service application upgrades."
            ),
        }

    tx_status = tx.get("status")
    if tx_status == "missing":
        blockers.append("legacy_transaction_missing")
    elif tx_status == "unreadable":
        blockers.append("legacy_transaction_unreadable")
    elif tx_status in {"malformed", "unsafe_type"}:
        blockers.append(f"legacy_transaction_{tx_status}")
    if surviving:
        blockers.append(f"candidate_override_still_active:{surviving}")
    return {
        "schema": 1,
        "checked_unix": int(time.time()),
        "deployment_layout": baseline["deployment_layout"],
        "legacy_transaction": tx,
        "privileged_transaction_projection": proj,
        "surviving_candidate_override": surviving,
        "already_reconciled": False,
        "reconcile_legacy_ready_now": len(blockers) == 0,
        "blockers": blockers,
        "recommended_action": (
            "Remove surviving 30-candidate.conf during authorized Phase 2 cutover "
            "before executing ops/deployment_recovery.py reconcile-legacy"
            if surviving else "Ready for authorized ops/deployment_recovery.py reconcile-legacy"
        ),
    }


def extract_effective_production_env(
    *,
    systemd_unit_env: Mapping[str, str],
    gateway_env_path: Path | None = None,
) -> tuple[dict[str, str], dict[str, Any]]:
    """Derive effective production env & semantic policy_diff from actual serving state (LOC-R12).

    Never injects arbitrary hardcoded admission limits; preserves actual serving
    values and translates only filesystem paths to their canonical system roots.
    """
    before: dict[str, str] = {}
    if gateway_env_path is not None and gateway_env_path.is_file() and not gateway_env_path.is_symlink():
        for raw in gateway_env_path.read_text(encoding="utf-8").splitlines():
            s = raw.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            k, v = s.split("=", 1)
            k = k.strip()
            v = v.strip()
            if k in ALLOWED_PRODUCTION_ENV_KEYS:
                if len(v) >= 2 and v[0] == v[-1] and v[0] in {"'", '"'}:
                    v = v[1:-1]
                before[k] = v

    # Live systemd Environment= overrides EnvironmentFile=.
    for k, v in systemd_unit_env.items():
        if k in ALLOWED_PRODUCTION_ENV_KEYS:
            before[k] = str(v)

    after = dict(before)
    # Translate only filesystem path locations to canonical system service roots.
    path_translations = {
        "LOCUS_LEDGER_PATH": "/var/lib/locus-gateway/ledger.sqlite3",
        "LOCUS_PRICES_PATH": "/etc/locus/prices.json",
    }
    for k, canonical_path in path_translations.items():
        if k in before:
            after[k] = canonical_path

    changed: dict[str, dict[str, str]] = {}
    for k in sorted(set(before) | set(after)):
        if before.get(k) != after.get(k):
            changed[k] = {"before": before.get(k, ""), "after": after.get(k, "")}

    policy_diff = {
        "preserved_keys": sorted(k for k in after if k not in changed),
        "translated_path_keys": sorted(changed),
        "changes": changed,
        "unintended_policy_drift": False,
    }
    return after, policy_diff


def _sha256_file_ro(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _parse_load_credential_routes(dropin_path: Path) -> list[str]:
    """Reverse-map LoadCredential= directives in a drop-in to canonical route names."""
    try:
        if dropin_path.is_symlink() or not dropin_path.is_file():
            return []
        text = dropin_path.read_text(encoding="utf-8")
    except OSError:
        return []
    cred_to_routes: dict[str, list[str]] = {}
    for route, cred in PROVIDER_CREDENTIAL_NAMES.items():
        cred_to_routes.setdefault(cred, []).append(route)
    found: set[str] = set()
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("LoadCredential="):
            spec = line[len("LoadCredential="):].strip()
            cred_name = spec.split(":", 1)[0].strip()
            for r in cred_to_routes.get(cred_name, ()):
                found.add(r)
    return sorted(found)


def _parse_config_toml_routes(config_path: Path) -> list[str]:
    """Extract configured provider/environment routes from gateway.toml (stdlib tomllib)."""
    try:
        if config_path.is_symlink() or not config_path.is_file():
            return []
        import tomllib
        data = tomllib.loads(config_path.read_text(encoding="utf-8"))
    except (ImportError, OSError, ValueError):
        return []
    if not isinstance(data, dict):
        return []
    found: set[str] = set()
    for section_key in ("environments", "providers", "routes"):
        sec = data.get(section_key)
        if isinstance(sec, Mapping):
            for key, val in sec.items():
                name = str(key).strip()
                if name in PROVIDER_CREDENTIAL_NAMES:
                    if isinstance(val, Mapping) and val.get("enabled") is False:
                        continue
                    found.add(name)
    # Also inspect top-level models table if routes are referenced there.
    models = data.get("models")
    if isinstance(models, Mapping):
        for val in models.values():
            if isinstance(val, Mapping):
                for rk in ("environment", "provider", "route"):
                    cand = str(val.get(rk) or "").strip()
                    if cand in PROVIDER_CREDENTIAL_NAMES:
                        found.add(cand)
    return sorted(found)


def discover_serving_configured_routes(
    *,
    active_release_id: str | None = None,
    config_path: Path | None = None,
    systemd_dir: Path = Path("/etc/systemd/system"),
    status_payload: Mapping[str, Any] | None = None,
    baseline: Mapping[str, Any] | None = None,
) -> tuple[list[str], str]:
    """Discover the current effective serving provider route inventory (LOC-R20-01).

    Never hardcodes a static route list and refuses empty discovery.
    Returns ``(sorted_routes, source_label)``.
    """
    candidates: list[tuple[list[str], str]] = []

    if isinstance(status_payload, Mapping):
        raw_routes = (
            status_payload.get("route_environments")
            or status_payload.get("configured_routes")
            or status_payload.get("routes")
        )
        if isinstance(raw_routes, Mapping):
            r_list = sorted(str(k).strip() for k in raw_routes.keys() if str(k).strip())
        elif isinstance(raw_routes, list):
            r_list = sorted(str(r).strip() for r in raw_routes if str(r).strip())
        else:
            r_list = []
        if r_list:
            candidates.append((r_list, "serving_gateway_status"))

    cfg_target = config_path or Path("/etc/locus/gateway.toml")
    toml_routes = _parse_config_toml_routes(cfg_target)
    if toml_routes:
        candidates.append((toml_routes, f"system_config:{cfg_target}"))

    if active_release_id:
        dropin_path = (
            systemd_dir
            / f"locus-gateway@{active_release_id}.service.d"
            / "10-provider-credentials.conf"
        )
        dropin_routes = _parse_load_credential_routes(dropin_path)
        if dropin_routes:
            candidates.append((dropin_routes, f"systemd_dropin:{dropin_path}"))

    if isinstance(baseline, Mapping):
        leg_tx = baseline.get("legacy_transaction")
        if isinstance(leg_tx, Mapping):
            exp = leg_tx.get("expected_routes")
            if isinstance(exp, list) and exp:
                candidates.append(
                    (sorted(str(r).strip() for r in exp if str(r).strip()), "legacy_transaction_expected_routes")
                )

    for routes, source in candidates:
        if routes:
            required_provider_credentials(routes)
            return routes, source

    raise ValueError(
        "cannot discover effective configured routes from serving gateway, "
        f"{cfg_target}, or active systemd drop-in; refusing to generate an empty-route upgrade plan"
    )


def _parse_production_env_dropin(dropin_path: Path) -> dict[str, str]:
    """Parse Environment= lines from a systemd 20-production-env.conf drop-in."""
    if not dropin_path.is_file() or dropin_path.is_symlink():
        return {}
    result: dict[str, str] = {}
    for raw in dropin_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or not line.startswith("Environment="):
            continue
        spec = line[len("Environment="):].strip()
        if len(spec) >= 2 and spec[0] == spec[-1] and spec[0] in {'"', "'"}:
            spec = spec[1:-1]
        if "=" not in spec:
            continue
        k, v = spec.split("=", 1)
        k = k.strip()
        if k in ALLOWED_PRODUCTION_ENV_KEYS:
            result[k] = v.replace('\\"', '"').replace("\\\\", "\\")
    return result


def read_effective_system_unit_env(
    unit: str,
    *,
    systemd_dir: Path = Path("/etc/systemd/system"),
    injected_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Read effective production env for an active system unit, failing closed (LOC-R20-14)."""
    if injected_env is not None:
        return {str(k): str(v) for k, v in injected_env.items()}
    dropin_env = _parse_production_env_dropin(
        systemd_dir / f"{unit}.d" / "20-production-env.conf"
    )
    sys_err: Exception | None = None
    live_env: dict[str, str] = {}
    try:
        live_env = read_systemd_unit_environment(unit, scope="system")
    except Exception as exc:
        sys_err = exc
    merged = {**dropin_env, **live_env}
    if not merged and sys_err is not None:
        raise ValueError(
            f"cannot read effective production environment for {unit}: {sys_err}"
        ) from sys_err
    return merged


def derive_expected_capacity_policy(
    prod_env: Mapping[str, str],
    *,
    approved_policy_fingerprint: str | None = None,
    adaptive_bounds: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct canonical expected capacity-policy semantics from effective config (LOC-R20-08)."""
    policy: dict[str, Any] = {
        "schema_version": 1,
        "budget_mode": str(prod_env.get("LOCUS_BUDGET_MODE") or "observe"),
        "accounting_mode": str(prod_env.get("LOCUS_ACCOUNTING_MODE") or "observe"),
        "limits": {},
        "adaptive_bounds": dict(adaptive_bounds or {}),
    }
    int_keys = (
        ("LOCUS_MAX_CONCURRENT_GLOBAL", "max_concurrent_global"),
        ("LOCUS_MAX_CONCURRENT_PER_CLIENT", "max_concurrent_per_client"),
        ("LOCUS_MAX_CONCURRENT_PER_MODEL", "max_concurrent_per_model"),
        ("LOCUS_MAX_QUEUE_SIZE", "max_queue_size"),
        ("LOCUS_MAX_QUEUED_PER_CLIENT", "max_queued_per_client"),
    )
    for env_k, pol_k in int_keys:
        if env_k in prod_env and str(prod_env[env_k]).strip():
            policy["limits"][pol_k] = int(str(prod_env[env_k]).strip())
    if "LOCUS_MAX_QUEUE_WAIT_SECONDS" in prod_env and str(prod_env["LOCUS_MAX_QUEUE_WAIT_SECONDS"]).strip():
        policy["limits"]["max_queue_wait_seconds"] = float(str(prod_env["LOCUS_MAX_QUEUE_WAIT_SECONDS"]).strip())
    canonical = json.dumps(policy, sort_keys=True, separators=(",", ":")).encode("utf-8")
    policy["policy_spec_sha256"] = hashlib.sha256(canonical).hexdigest()
    if approved_policy_fingerprint:
        policy["approved_policy_fingerprint"] = approved_policy_fingerprint.strip().lower()
    return policy


def collect_unit_template_baselines(
    staged_source: Path,
    *,
    systemd_dir: Path = Path("/etc/systemd/system"),
) -> dict[str, dict[str, Any]]:
    """Record installed previous SHA-256 and approved candidate SHA-256 for managed unit templates (LOC-R20-02)."""
    baselines: dict[str, dict[str, Any]] = {}
    for unit_name in ("locus-gateway@.service", "locus-dashboard@.service"):
        cand_path = staged_source / "ops" / "systemd" / unit_name
        if not cand_path.is_file() or cand_path.is_symlink():
            raise ValueError(f"staged candidate missing managed unit template: {cand_path}")
        cand_sha = _sha256_file_ro(cand_path)
        installed_path = systemd_dir / unit_name
        prev_sha: str | None = None
        if installed_path.exists() or installed_path.is_symlink():
            if installed_path.is_symlink() or not installed_path.is_file():
                raise ValueError(f"installed unit template has unsafe type: {installed_path}")
            prev_sha = _sha256_file_ro(installed_path)
        baselines[unit_name] = {
            "expected_previous_sha256": prev_sha,
            "approved_candidate_sha256": cand_sha,
            "changed": prev_sha is not None and prev_sha != cand_sha,
        }
    return baselines


def classify_state_domains(discovered_sources: list[dict[str, Any]]) -> dict[str, str]:
    """Explicitly classify every expected durable-state domain (LOC-R10)."""
    present_domains = {str(row["domain"]) for row in discovered_sources}
    classification: dict[str, str] = {}
    for domain in EXPECTED_STATE_DOMAINS:
        if domain in present_domains:
            classification[domain] = "present"
        elif domain in OPTIONAL_STATE_DOMAINS:
            classification[domain] = "optional_absent"
        else:
            classification[domain] = "verified_absent"
    return classification


def validate_rollback_rehearsal_receipt(
    rehearsal: Mapping[str, Any],
    *,
    expected_candidate_release_id: str,
    expected_rollback_release_id: str,
    expected_rollback_artifact_digest: str,
    expected_rollback_exec_env_digest: str | None = None,
    expected_candidate_artifact_digest: str | None = None,
    require_operational: bool = False,
) -> dict[str, Any]:
    """Validate an explicit release-pair rollback rehearsal receipt (LOC-R21-03, LOC-R35-004/005).

    Version contract:
    - schema_version 1 (historical, compatibility-only): accepted ONLY as
      compatibility evidence. It must NOT satisfy an operational rollback gate.
    - schema_version 2: compatibility fields asserted true; operational fields
      (state_schema_compatible, authority_protocol_compatible,
      post_rollback_gateway_ready, post_rollback_dashboard_ready) are accepted
      only when explicitly True — None/absent means NOT exercised.
    - require_operational=True demands schema_version >= 2 AND every
      operational predicate explicitly True AND operational_rollback_verified.
    """
    if not isinstance(rehearsal, Mapping):
        raise ValueError("rollback rehearsal receipt must be an object")
    if rehearsal.get("passed") is not True:
        raise ValueError("rollback rehearsal receipt did not pass")
    raw_schema = rehearsal.get("schema_version")
    if isinstance(raw_schema, bool) or not isinstance(raw_schema, int):
        raise ValueError("rollback rehearsal schema_version must be an integer")
    schema_version = raw_schema
    if schema_version not in (1, 2):
        raise ValueError(f"unsupported rollback rehearsal schema_version: {schema_version}")
    if str(rehearsal.get("candidate_release_id") or "") != expected_candidate_release_id:
        raise ValueError("rollback rehearsal candidate_release_id mismatch")
    if str(rehearsal.get("rollback_release_id") or "") != expected_rollback_release_id:
        raise ValueError("rollback rehearsal rollback_release_id mismatch")
    if str(rehearsal.get("rollback_artifact_digest") or "").lower() != expected_rollback_artifact_digest.lower():
        raise ValueError("rollback rehearsal rollback_artifact_digest mismatch")
    if expected_rollback_exec_env_digest and str(rehearsal.get("rollback_execution_environment_digest") or "") != expected_rollback_exec_env_digest:
        raise ValueError("rollback rehearsal execution_environment_digest mismatch")
    if expected_candidate_artifact_digest is not None:
        # LOC-R35-005 (finding 04): bind the receipt to the candidate's
        # independently verified staged artifact identity.
        cand_digest = rehearsal.get("candidate_artifact_digest")
        if not isinstance(cand_digest, str) or not _REHEARSAL_HEX64.fullmatch(
            cand_digest.lower()
        ):
            raise ValueError(
                "rollback rehearsal candidate_artifact_digest must be a 64-hex digest"
            )
        if cand_digest.lower() != expected_candidate_artifact_digest.lower():
            raise ValueError(
                "rollback rehearsal candidate_artifact_digest does not match the "
                "candidate's verified artifact identity"
            )

    # LOC-R35-005: an operational gate must NEVER be satisfied by a
    # compatibility-only receipt, whatever boolean fields it happens to carry.
    if require_operational:
        if schema_version < 2:
            raise ValueError(
                "operational rollback requires schema_version >= 2 rehearsal "
                "receipt; a compatibility-only (v1) receipt does not qualify"
            )
        if rehearsal.get("operational_rollback_verified") is not True:
            raise ValueError(
                "operational rollback requires operational_rollback_verified=true "
                "from an actual isolated release-pair rehearsal"
            )
        # LOC-R35-005 (finding 04): operational scope must affirmatively
        # demonstrate rehearsal isolation — private ports, sockets, state
        # directory and synthetic credentials, with zero production contact.
        isolation = rehearsal.get("isolation")
        if not isinstance(isolation, Mapping):
            raise ValueError(
                "operational rollback requires the rehearsal isolation record "
                "(private ports, sockets, state directory and synthetic credentials)"
            )
        for iso_flag in ("private_ports", "private_sockets", "private_state_dir",
                         "synthetic_credentials_only"):
            if isolation.get(iso_flag) is not True:
                raise ValueError(
                    f"operational rollback requires rehearsal isolation flag "
                    f"{iso_flag}=true"
                )
        for prod_flag in ("production_authority_touched", "production_ledger_touched"):
            if isolation.get(prod_flag) is not False:
                raise ValueError(
                    f"operational rollback requires rehearsal isolation flag "
                    f"{prod_flag}=false"
                )
    compatibility_booleans = (
        "artifact_compatibility_verified",
        "import_compatibility_verified",
        "ledger_open_compatibility_verified",
    )
    operational_booleans = (
        "state_schema_compatible",
        "authority_protocol_compatible",
        "post_rollback_gateway_ready",
        "post_rollback_dashboard_ready",
        "post_rollback_serving_observed",
        "candidate_gateway_ready_observed",
        "candidate_dashboard_ready_observed",
        "candidate_fenced_observed",
    )
    if schema_version >= 2:
        missing_compat = [k for k in compatibility_booleans if rehearsal.get(k) is not True]
        if missing_compat:
            raise ValueError(
                f"rollback rehearsal receipt missing verified compatibility predicates: {missing_compat}"
            )
        # Operational predicates must be explicitly True when claimed; None/absent
        # is tolerated only when the receipt does not claim operational scope.
        claims_operational = any(rehearsal.get(k) is True for k in operational_booleans)
        if claims_operational and require_operational:
            missing_op = [k for k in operational_booleans if rehearsal.get(k) is not True]
            if missing_op:
                raise ValueError(
                    f"receipt claims operational scope but lacks verified predicates: {missing_op}"
                )
        if require_operational:
            if rehearsal.get("accounting_continuity_verified") is not True:
                raise ValueError(
                    "operational rollback requires accounting_continuity_verified=true; "
                    "a receipt with unverified accounting continuity does not qualify"
                )
            missing_op = [k for k in operational_booleans if rehearsal.get(k) is not True]
            if missing_op:
                raise ValueError(
                    f"operational rollback requires verified operational predicates, "
                    f"missing/unverified: {missing_op}"
                )
    else:
        # Historical v1 contract (unchanged for legacy evidence compatibility).
        legacy_booleans = (
            "state_schema_compatible",
            "authority_protocol_compatible",
            "post_rollback_gateway_ready",
            "post_rollback_dashboard_ready",
            "accounting_continuity_verified",
        )
        missing = [k for k in legacy_booleans if rehearsal.get(k) is not True]
        if missing:
            raise ValueError(f"rollback rehearsal receipt missing required verified predicates: {missing}")
    out = dict(rehearsal)
    out["_rehearsal_schema_version"] = schema_version
    # LOC-R35-005 (follow-up): the operational verdict is DERIVED from the
    # complete receipt evidence, never from the summary boolean alone. Every
    # operational predicate, the compatibility booleans, accounting continuity
    # and the operational scope marker must be explicitly True.
    # The derived verdict is STRICT and independent of require_operational:
    # the caller's flag only chooses whether an ineligible result is returned
    # as inspection evidence or raises. The verdict itself must reflect the
    # complete receipt evidence, including the isolation record (zero
    # production contact) and the OBSERVED protocol verification — a
    # receipt whose observation fields contradict its operational summary
    # never qualifies (LOC-R35-005).
    gate_booleans = compatibility_booleans + operational_booleans + (
        "accounting_continuity_verified",
        "operational_rollback_verified",
        "authority_protocol_verified",
    )
    strict_ok = (
        schema_version >= 2
        and rehearsal.get("rehearsal_scope") == "operational"
        and all(rehearsal.get(k) is True for k in gate_booleans)
    )
    isolation = rehearsal.get("isolation")
    isolation_ok = isinstance(isolation, Mapping) and all(
        isolation.get(flag) is True
        for flag in ("private_ports", "private_sockets", "private_state_dir",
                     "synthetic_credentials_only")
    ) and all(
        isolation.get(flag) is False
        for flag in ("production_authority_touched", "production_ledger_touched")
    )
    # Planner/executor PARITY (review round 2, item 5): the rehearsal age
    # bound the executor enforces applies to the planner's derived verdict
    # too. The same 30-day validity window and 10-minute clock-skew
    # allowance are defined once here and re-checked by the executor; a
    # receipt whose timestamp is missing, future-dated, or stale fails the
    # operational gate in BOTH components before any privileged effect.
    REHEARSAL_MAX_AGE_S = 30 * 24 * 3600
    REHEARSAL_CLOCK_SKEW_S = 600
    rehearsed = rehearsal.get("rehearsed_unix")
    if isinstance(rehearsed, bool) or not isinstance(rehearsed, int):
        timestamp_ok = False
    else:
        now_unix = int(time.time())
        timestamp_ok = (
            rehearsed <= now_unix + REHEARSAL_CLOCK_SKEW_S
            and now_unix - rehearsed <= REHEARSAL_MAX_AGE_S
        )
    out["_satisfies_operational_gate"] = bool(
        strict_ok and isolation_ok and timestamp_ok
    )
    return out


def qualify_rollback_release(
    *,
    exclude_release_ids: set[str],
    exclude_commits: set[str],
    exclude_digests: set[str],
    app_parent: Path = Path("/usr/local/share/locus/applications"),
    preferred_release_id: str | None = None,
    candidate_release_id: str | None = None,
    candidate_artifact_identity: str | None = None,
    rehearsal_receipt: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Qualify an independent rollback release separating artifact, algorithm, and operational evidence (LOC-R15, LOC-R20-07, LOC-R21-03)."""
    if not app_parent.is_dir():
        raise ValueError(f"application root does not exist: {app_parent}")

    def _inspect_candidate(candidate_dir: Path) -> dict[str, Any] | None:
        if candidate_dir.is_symlink() or not candidate_dir.is_dir():
            return None
        verified = verified_release_artifacts(candidate_dir)
        if verified.get("state") != "verified":
            return None
        manifest_path = candidate_dir / "release_manifest.json"
        if not manifest_path.is_file():
            return None
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        rel_id = str(manifest.get("release_id") or "")
        commit = str(manifest.get("source_commit") or "")
        digest = str(verified.get("artifact_identity") or "")
        if (rel_id in exclude_release_ids or commit in exclude_commits
                or digest in exclude_digests):
            return None
        py = candidate_dir / "venv/bin/python"
        if not py.is_file() or not os.access(py, os.X_OK):
            return None
        exec_env_digest: str | None = None
        exec_env_path = candidate_dir / "execution_environment.json"
        if exec_env_path.is_file() and not exec_env_path.is_symlink():
            try:
                ee_data = json.loads(exec_env_path.read_text(encoding="utf-8"))
                if isinstance(ee_data, dict):
                    exec_env_digest = str(ee_data.get("execution_environment_digest") or "") or None
            except (OSError, ValueError):
                exec_env_digest = None
        return {
            "verified": True,
            "recoverable": True,
            "release_id": rel_id,
            "commit": commit,
            "artifact_digest": digest,
            "execution_environment_digest": exec_env_digest,
            "recovery_reference": str(candidate_dir.resolve()),
        }

    selected: dict[str, Any] | None = None
    if preferred_release_id:
        pref_dir = app_parent / preferred_release_id
        selected = _inspect_candidate(pref_dir)
        if selected is None:
            raise ValueError(
                f"preferred serving rollback release {preferred_release_id!r} under {app_parent} "
                "is missing, unverified, or not executable"
            )
    else:
        for candidate_dir in sorted(app_parent.iterdir(), reverse=True):
            selected = _inspect_candidate(candidate_dir)
            if selected is not None:
                break
    if selected is None:
        raise ValueError(f"no qualified independent rollback release found under {app_parent}")

    # Exercise synthetic state-preserving algorithm check (establishes algorithm only, NOT operational compatibility).
    with tempfile.TemporaryDirectory(prefix="locus-rollback-qual-") as tmp:
        root = Path(tmp)
        pre_ledger = root / "pre_ledger.sqlite3"
        c = sqlite3.connect(pre_ledger)
        c.execute("CREATE TABLE usage_events (id INTEGER PRIMARY KEY, req TEXT)")
        c.execute("INSERT INTO usage_events (req) VALUES ('pre-1')")
        c.commit()
        c.close()

        jhash = "a" * 64
        q = build_quiescence_receipt(
            journal_sha256=jhash, expected_pids=[1], live_writer_pids=[],
            ingress_fenced=True, active_requests=0, queued_requests=0,
            background_workers_stopped=True,
        )
        pre_snap = root / "pre_snap"
        prepare_state_snapshot(
            [{"domain": "accounting", "kind": "sqlite", "source": str(pre_ledger), "relative_path": "ledger.sqlite3"}],
            pre_snap, quiescence_receipt=q, require_quiescence_receipt=True, expected_journal_sha256=jhash,
        )
        cand_ledger = root / "cand_ledger.sqlite3"
        c2 = sqlite3.connect(cand_ledger)
        c2.execute("CREATE TABLE usage_events (id INTEGER PRIMARY KEY, req TEXT)")
        c2.execute("INSERT INTO usage_events (req) VALUES ('pre-1'), ('post-cutover-2')")
        c2.commit()
        c2.close()

        rb_dest = root / "rb_gw"
        rb_res = execute_state_preserving_rollback(
            candidate_state_sources=[
                {"domain": "accounting", "kind": "sqlite", "source": str(cand_ledger), "relative_path": "ledger.sqlite3"},
            ],
            rollback_snapshot_path=root / "post_snap",
            rollback_destination_plan_factory=lambda m: build_destination_plan(m, gateway_state_dir=rb_dest),
            pre_cutover_snapshot_path=pre_snap,
            quiescence_receipt=q,
            expected_journal_sha256=jhash,
        )
        preserved = rb_res["preserved_sqlite_deltas"]["accounting/ledger.sqlite3"]["usage_events"]["preserved_new_rows"]
        if preserved != 1:
            raise ValueError("synthetic rollback algorithm check failed to preserve post-cutover row")

    bound_to_serving = bool(preferred_release_id and preferred_release_id == selected["release_id"])
    validated_rehearsal: dict[str, Any] | None = None
    if rehearsal_receipt is not None:
        if not candidate_release_id:
            raise ValueError("candidate_release_id is required when validating a rollback rehearsal receipt")
        validated_rehearsal = validate_rollback_rehearsal_receipt(
            rehearsal_receipt,
            expected_candidate_release_id=candidate_release_id,
            expected_rollback_release_id=selected["release_id"],
            expected_rollback_artifact_digest=selected["artifact_digest"],
            expected_rollback_exec_env_digest=selected.get("execution_environment_digest"),
            expected_candidate_artifact_digest=candidate_artifact_identity,
        )

    # LOC-R21-03: Operational qualification requires actual release-pair rehearsal evidence,
    # NEVER merely artifact existence + execution-env digest + synthetic SQLite exercise!
    # LOC-R35-005: operational qualification requires a schema>=2 receipt whose
    # operational_rollback_verified is True (actual isolated release-pair
    # rehearsal). Compatibility-only receipts (v1, or v2 with
    # operational_rollback_verified != True) qualify the artifact as a recovery
    # TARGET but do not satisfy the operational rollback gate.
    op_qualified = bool(
        validated_rehearsal is not None
        and validated_rehearsal.get("_satisfies_operational_gate") is True
    )
    receipt = {
        "passed": True,
        "ROLLBACK_ARTIFACT_VERIFIED": bool(selected["verified"] and selected["recoverable"]),
        "STATE_PRESERVATION_ALGORITHM_VERIFIED": bool(preserved == 1),
        "ROLLBACK_RELEASE_OPERATIONALLY_QUALIFIED": op_qualified,
        "rollback_release_id": selected["release_id"],
        "bound_to_previous_serving_release": bound_to_serving,
        "rollback_artifact_digest": selected["artifact_digest"],
        "rollback_execution_environment_digest": selected.get("execution_environment_digest"),
        "authority_protocol_compatible": (
            bool(validated_rehearsal.get("authority_protocol_compatible"))
            if validated_rehearsal is not None
            else None
        ),
        "state_schema_compatible": (
            bool(validated_rehearsal.get("state_schema_compatible"))
            if validated_rehearsal is not None
            else None
        ),
        "state_migration_algorithm_verified": True,
        "state_preserving_verified": True,
        "rollback_release_operationally_qualified": op_qualified,
        "rehearsal_receipt": validated_rehearsal,
        "synthetic_new_rows_preserved": 1,
        "qualified_unix": int(time.time()),
    }
    return selected, receipt


def build_qualification_plan(
    *,
    staged_source: Path,
    authority_binary: Path | None = None,
    operator_user: str | None = None,
    systemd_dir: Path = Path("/etc/systemd/system"),
    descriptor_path: Path | None = None,
    projection_path: Path | None = None,
    legacy_tx_path: Path | None = None,
) -> dict[str, Any]:
    """Build a strict schema-v2 Phase 1 qualification & preparation plan (LOC-R02, LOC-R20-03)."""
    verified = verified_release_artifacts(staged_source)
    if verified.get("state") != "verified":
        raise ValueError(
            f"staged candidate at {staged_source} failed artifact verification: "
            f"{verified.get('problems')}"
        )
    manifest = json.loads((staged_source / "release_manifest.json").read_text(encoding="utf-8"))
    release_id = str(manifest["release_id"])
    source_commit = str(manifest["source_commit"])
    artifact_identity = str(verified["artifact_identity"])

    if authority_binary is None:
        current_bin = Path("/usr/local/share/locus/current/bin/concurrencyd")
        if current_bin.is_file():
            authority_binary = current_bin.resolve()
        else:
            raise ValueError("authority binary not found; specify --authority-binary")

    baseline = collect_host_baseline(
        legacy_tx_path=legacy_tx_path,
        projection_path=projection_path,
        descriptor_path=descriptor_path,
    )
    qual_mode = (
        "application_qualification"
        if baseline.get("deployment_layout") == "system_service"
        else "initial_host_provisioning"
    )
    template_baselines: dict[str, Any] = {}
    if (staged_source / "ops/systemd/locus-gateway@.service").is_file() and (
        staged_source / "ops/systemd/locus-dashboard@.service"
    ).is_file():
        template_baselines = collect_unit_template_baselines(
            staged_source, systemd_dir=systemd_dir
        )

    op_user = operator_user or getpass.getuser()
    return {
        "schema": PLAN_SCHEMA,
        "phase": "qualification",
        "qualification_mode": qual_mode,
        "created_unix": int(time.time()),
        "operator_user": op_user,
        "release_id": release_id,
        "source_commit": source_commit,
        "artifact_identity": artifact_identity,
        "staged_source": str(staged_source.resolve()),
        "authority_binary": str(authority_binary),
        "unit_template_baselines": template_baselines,
        "operator_provisioning": {
            "operator_user": op_user,
            "operator_group": "locus-operators",
            "operator_control_socket": "/run/locus-operator/control.sock",
            "default_permissions": ["observe", "operate"],
        },
        "host_baseline": baseline,
        # LOC-R35-03: Phase 1 is executable (it may install application files
        # and provision operator access), so it carries the same mandatory
        # reviewed-executor digest binding as Phase 2.
        "executor_digest": _reviewed_executor_digest(required=True),
    }


def build_cutover_plan(
    *,
    staged_source: Path,
    configured_routes: list[str] | None = None,
    systemd_unit: str = "fi-gateway.service",
    systemd_scope: str = "user",
    expected_policy_fingerprint: str | None = None,
    systemd_dir: Path = Path("/etc/systemd/system"),
) -> dict[str, Any]:
    """Build a strict schema-v2 Phase 2 cutover plan, failing closed on any discovery error (LOC-R10, R12, R15, R20-08)."""
    verified = verified_release_artifacts(staged_source)
    if verified.get("state") != "verified":
        raise ValueError(f"staged candidate failed verification: {verified.get('problems')}")
    manifest = json.loads((staged_source / "release_manifest.json").read_text(encoding="utf-8"))
    release_id = str(manifest["release_id"])
    source_commit = str(manifest["source_commit"])
    artifact_identity = str(verified["artifact_identity"])

    baseline = collect_host_baseline()
    routes = configured_routes or list(
        (baseline["legacy_transaction"].get("expected_routes") or [])
    )
    if not routes:
        raise ValueError("no configured routes available for cutover plan")
    # Validate all routes against the canonical credential registry.
    required_provider_credentials(routes)

    # LOC-R10: Fail closed — NEVER swallow state discovery exceptions!
    effective_unit_env = read_systemd_unit_environment(systemd_unit, scope=systemd_scope)
    discovered_sources = discover_state_sources(effective_env=effective_unit_env)
    if not discovered_sources:
        raise ValueError("state discovery returned empty inventory")
    domain_classification = classify_state_domains(discovered_sources)

    # LOC-R12: Preserve actual production policy with explicit before/after diff.
    prod_env, policy_diff = extract_effective_production_env(
        systemd_unit_env=effective_unit_env,
        gateway_env_path=Path.home() / ".config/locus/gateway.env",
    )
    expected_capacity_policy = derive_expected_capacity_policy(
        prod_env, approved_policy_fingerprint=expected_policy_fingerprint
    )

    legacy_tx = baseline["legacy_transaction"]
    if not legacy_tx.get("present") or not legacy_tx.get("sha256"):
        raise ValueError("legacy deployment transaction is missing or unreadable")

    # LOC-R15: Qualify rollback release as an executable, state-preserving recovery target.
    rollback_release, rollback_qual_receipt = qualify_rollback_release(
        exclude_release_ids={release_id, str(legacy_tx.get("candidate_release_id") or "")},
        exclude_commits={source_commit},
        exclude_digests={artifact_identity},
        candidate_artifact_identity=artifact_identity,
    )

    plan: dict[str, Any] = {
        "schema": PLAN_SCHEMA,
        "phase": "cutover",
        "operation": "initial_legacy_migration",
        "created_unix": int(time.time()),
        "operator_user": getpass.getuser(),
        "release_id": release_id,
        "source_commit": source_commit,
        "artifact_identity": artifact_identity,
        "staged_source": str(staged_source.resolve()),
        "configured_routes": routes,
        "production_env": prod_env,
        "expected_capacity_policy": expected_capacity_policy,
        "policy_diff": policy_diff,
        "state_inventory": [
            {k: row[k] for k in ("domain", "kind", "source", "relative_path")}
            for row in discovered_sources
        ],
        "domain_classification": domain_classification,
        "rollback_release": rollback_release,
        "rollback_qualification_receipt": rollback_qual_receipt,
        "legacy_journal_sha256": str(legacy_tx["sha256"]),
        "host_baseline": baseline,
        "rollback_policy": "state_preserving_forward_capture",
        # LOC-R35-03 (follow-up): every executable plan pins the reviewed
        # executor identity — the legacy cutover phase included.
        "executor_digest": _reviewed_executor_digest(required=True),
    }
    if expected_policy_fingerprint:
        plan["expected_policy_fingerprint"] = expected_policy_fingerprint.strip().lower()
    return plan


def build_upgrade_plan(
    *,
    staged_source: Path,
    configured_routes: list[str] | None = None,
    active_release_id: str | None = None,
    app_parent: Path = Path("/usr/local/share/locus/applications"),
    descriptor_path: Path | None = None,
    projection_path: Path | None = None,
    legacy_tx_path: Path | None = None,
    config_path: Path | None = None,
    systemd_dir: Path = Path("/etc/systemd/system"),
    systemd_unit_env: Mapping[str, str] | None = None,
    status_payload: Mapping[str, Any] | None = None,
    expected_policy_fingerprint: str | None = None,
    operator_group: str = "locus-operators",
    rollback_rehearsal_receipt: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a system-service native application upgrade plan (LOC-R19-05, LOC-R20-01/02/07/08/12/14).

    - Discovers and preserves the current effective serving provider route inventory;
      refuses empty route plans.
    - Reads effective production configuration fail-closed (never silently substituting {}).
    - Preserves canonical root-owned system credentials (never re-reading user-home creds).
    - Records managed systemd unit template baselines for digest-approved replacement.
    - Binds rollback target to the verified current serving application.
    - Emits canonical expected_capacity_policy for affirmative approved-policy binding.
    """
    verified = verified_release_artifacts(staged_source)
    if verified.get("state") != "verified":
        raise ValueError(f"staged candidate failed verification: {verified.get('problems')}")
    manifest = json.loads((staged_source / "release_manifest.json").read_text(encoding="utf-8"))
    release_id = str(manifest["release_id"])
    source_commit = str(manifest["source_commit"])
    artifact_identity = str(verified["artifact_identity"])
    cli_proto = int(manifest.get("cli_protocol_version", CLI_PROTOCOL_VERSION))
    if not cli_protocol_compatible(cli_proto):
        raise ValueError(
            f"candidate cli_protocol_version={cli_proto} is incompatible with "
            f"supported versions {SUPPORTED_CLI_PROTOCOL_VERSIONS}"
        )

    baseline = collect_host_baseline(
        legacy_tx_path=legacy_tx_path,
        projection_path=projection_path,
        descriptor_path=descriptor_path,
    )
    current_release = active_release_id or baseline.get("active_release_id")
    if not current_release:
        raise ValueError(
            "no active system-service release discovered; run initial legacy migration "
            "(--phase cutover) or specify --active-release-id"
        )
    if current_release == release_id:
        raise ValueError(f"candidate release {release_id} is already the active release")

    # LOC-R20-14: Fail closed on effective production environment discovery (no {} fallback).
    gw_unit = f"locus-gateway@{current_release}.service"
    effective_unit_env = read_effective_system_unit_env(
        gw_unit,
        systemd_dir=systemd_dir,
        injected_env=systemd_unit_env,
    )
    prod_env, policy_diff = extract_effective_production_env(
        systemd_unit_env=effective_unit_env,
        gateway_env_path=None,
    )

    # LOC-R20-01: Discover and validate effective configured routes; refuse empty inventory.
    if configured_routes is not None:
        routes = sorted({str(r).strip() for r in configured_routes if str(r).strip()})
        route_source = "explicit_approved_override"
        if not routes:
            raise ValueError("configured_routes cannot be empty for upgrade plan")
        required_provider_credentials(routes)
    else:
        routes, route_source = discover_serving_configured_routes(
            active_release_id=current_release,
            config_path=config_path,
            systemd_dir=systemd_dir,
            status_payload=status_payload,
            baseline=baseline,
        )

    # LOC-R20-08: Canonical expected capacity-policy specification.
    expected_capacity_policy = derive_expected_capacity_policy(
        prod_env,
        approved_policy_fingerprint=expected_policy_fingerprint,
    )

    # LOC-R20-02: Managed unit template baselines (installed previous vs approved candidate).
    template_baselines: dict[str, Any] = {}
    if (staged_source / "ops/systemd/locus-gateway@.service").is_file() and (
        staged_source / "ops/systemd/locus-dashboard@.service"
    ).is_file():
        template_baselines = collect_unit_template_baselines(
            staged_source, systemd_dir=systemd_dir
        )

    # LOC-R20-07 & LOC-R21-03: Default rollback target is the verified current serving application;
    # operational qualification requires explicit release-pair rehearsal evidence.
    rollback_release, rollback_qual_receipt = qualify_rollback_release(
        exclude_release_ids={release_id},
        exclude_commits={source_commit},
        exclude_digests={artifact_identity},
        app_parent=app_parent,
        preferred_release_id=current_release if (app_parent / current_release).is_dir() else None,
        candidate_release_id=release_id,
        candidate_artifact_identity=artifact_identity,
        rehearsal_receipt=rollback_rehearsal_receipt,
    )

    # LOC-R21-09: Persist an explicitly approved recovery profile for the previous serving release
    # so rollback verifies against the previous release's configuration rather than candidate expectations.
    # LOC-R35-03: a failed lookup of the PREVIOUS release's routes must FAIL
    # the plan, never silently substitute the candidate's routes — the
    # recovery profile would then describe an environment that never served.
    try:
        previous_routes, _ = discover_serving_configured_routes(
            active_release_id=current_release,
            config_path=config_path,
            systemd_dir=systemd_dir,
            status_payload=status_payload,
            baseline=baseline,
        )
    except ValueError as exc:
        raise ValueError(
            f"cannot plan ordinary upgrade: previous release {current_release} "
            f"routes could not be read ({exc}); refuse to substitute candidate routes"
        ) from exc
    if not previous_routes:
        raise ValueError(
            f"cannot plan ordinary upgrade: previous release {current_release} "
            "has no discoverable configured routes"
        )
    recovery_profile = {
        "schema_version": 1,
        "release_id": rollback_release["release_id"],
        "source_commit": rollback_release["commit"],
        "artifact_identity": rollback_release["artifact_digest"],
        "execution_environment_digest": rollback_release.get("execution_environment_digest"),
        "configured_routes": previous_routes,
        "production_env": prod_env,
        "expected_capacity_policy": expected_capacity_policy,
        "unit_template_digests": {
            unit_name: info.get("expected_previous_sha256")
            for unit_name, info in template_baselines.items()
        },
    }

    op_user = getpass.getuser()
    plan: dict[str, Any] = {
        "schema": PLAN_SCHEMA,
        "phase": "upgrade",
        "operation": "application_upgrade",
        "created_unix": int(time.time()),
        "operator_user": op_user,
        "previous_release_id": current_release,
        "release_id": release_id,
        "source_commit": source_commit,
        "artifact_identity": artifact_identity,
        "cli_protocol_version": cli_proto,
        "staged_source": str(staged_source.resolve()),
        "configured_routes": routes,
        "route_discovery_source": route_source,
        "credential_source": "system_credential_inventory",
        "production_env": prod_env,
        "expected_capacity_policy": expected_capacity_policy,
        "policy_diff": policy_diff,
        "unit_template_baselines": template_baselines,
        "operator_provisioning": {
            "operator_user": op_user,
            "operator_group": operator_group,
            "operator_control_socket": "/run/locus-operator/control.sock",
            "default_permissions": ["observe", "operate"],
        },
        "requires_legacy_state_migration": False,
        "requires_legacy_reconciliation": False,
        "rollback_release": rollback_release,
        "rollback_qualification_receipt": rollback_qual_receipt,
        "recovery_profile": recovery_profile,
        "host_baseline": baseline,
        "rollback_policy": "state_preserving_forward_capture",
    }
    if expected_policy_fingerprint:
        plan["expected_policy_fingerprint"] = expected_policy_fingerprint.strip().lower()
    # LOC-R35-003: bind the reviewed privileged-executor digest into the
    # approved package. The digest is MANDATORY for ordinary upgrades and
    # must be 64 hex digits: an unpinned or malformed digest fails the plan
    # rather than shipping an executable plan without an authority binding.
    plan["executor_digest"] = _reviewed_executor_digest(required=True)
    return plan


def _reviewed_executor_digest(required: bool = False) -> str:
    """SHA-256 of the reviewed privileged executor (LOC-R35-003).

    Resolution order (first digest found wins):
    1. ``LOCUS_REVIEWED_EXECUTOR_SHA256`` — operator-pinned, e.g. recorded
       from the reviewed source at approval time.
    2. ``ops/locus_deploy_executor.py`` in this repository — the reviewed
       source itself. The executor install path verifies the digest before
       installing, and the executor refuses to apply a digest-pinned plan
       under a different binary, so running mutable source as root never
       happens silently.

    When ``required`` is true the digest must resolve AND be 64 hex digits;
    otherwise the plan builder raises. A pinned value that is present but
    malformed is always an error — never silently ignored.
    """
    import hashlib as _hashlib

    def _valid(digest: str) -> bool:
        return len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)

    pinned = os.environ.get("LOCUS_REVIEWED_EXECUTOR_SHA256", "").strip().lower()
    if pinned and not _valid(pinned):
        raise ValueError(
            "LOCUS_REVIEWED_EXECUTOR_SHA256 is set but is not 64 hex digits: "
            f"{pinned[:16]!r}..."
        )
    if pinned:
        return pinned
    reviewed = Path(__file__).resolve().parent / "locus_deploy_executor.py"
    if reviewed.is_file():
        h = _hashlib.sha256()
        with reviewed.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                h.update(chunk)
        digest = h.hexdigest()
        if _valid(digest):
            return digest
    if required:
        raise ValueError(
            "reviewed executor digest unavailable: set LOCUS_REVIEWED_EXECUTOR_SHA256 "
            "to the approved executor SHA-256 before building an executable plan"
        )
    return ""


def build_authority_upgrade_plan(
    *,
    authority_binary: Path,
    operator_user: str | None = None,
    descriptor_path: Path | None = None,
    projection_path: Path | None = None,
    legacy_tx_path: Path | None = None,
) -> dict[str, Any]:
    """Build a planning-only authority upgrade plan preserving durable authority state (LOC-R19-05, LOC-R20-03)."""
    resolved = authority_binary.resolve(strict=True)
    if not resolved.is_file() or not os.access(resolved, os.X_OK):
        raise ValueError(f"authority binary is not executable: {resolved}")
    baseline = collect_host_baseline(
        legacy_tx_path=legacy_tx_path,
        projection_path=projection_path,
        descriptor_path=descriptor_path,
    )
    return {
        "schema": PLAN_SCHEMA,
        "phase": "authority_upgrade",
        "operation": "authority_upgrade",
        "planning_only": True,
        "executable_by_locus_deploy": False,
        "created_unix": int(time.time()),
        "operator_user": operator_user or getpass.getuser(),
        "authority_binary": str(resolved),
        "authority_binary_sha256": hashlib.sha256(resolved.read_bytes()).hexdigest(),
        "preserve_authority_durable_state": True,
        "active_release_id": baseline.get("active_release_id"),
        "host_baseline": baseline,
    }


def build_cli_upgrade_plan(
    *,
    staged_source: Path,
    descriptor_path: Path | None = None,
    projection_path: Path | None = None,
    legacy_tx_path: Path | None = None,
) -> dict[str, Any]:
    """Build an executable operator CLI launcher upgrade plan verifying serving compatibility (LOC-R19-02, LOC-R20-03)."""
    verified = verified_release_artifacts(staged_source)
    if verified.get("state") != "verified":
        raise ValueError(f"staged candidate failed verification: {verified.get('problems')}")
    manifest = json.loads((staged_source / "release_manifest.json").read_text(encoding="utf-8"))
    cli_proto = int(manifest.get("cli_protocol_version", CLI_PROTOCOL_VERSION))
    if not cli_protocol_compatible(cli_proto):
        raise ValueError(f"unsupported cli_protocol_version: {cli_proto}")
    baseline = collect_host_baseline(
        legacy_tx_path=legacy_tx_path,
        projection_path=projection_path,
        descriptor_path=descriptor_path,
    )
    return {
        "schema": PLAN_SCHEMA,
        "phase": "cli_upgrade",
        "operation": "operator_cli_upgrade",
        "planning_only": False,
        "executable_by_locus_deploy": True,
        "created_unix": int(time.time()),
        "operator_user": getpass.getuser(),
        "release_id": str(manifest["release_id"]),
        "source_commit": str(manifest["source_commit"]),
        "artifact_identity": str(verified["artifact_identity"]),
        "staged_source": str(staged_source.resolve()),
        "cli_protocol_version": cli_proto,
        "serving_release_id": baseline.get("active_release_id"),
        "host_baseline": baseline,
        # LOC-R35-03 (follow-up): every executable plan pins the reviewed
        # executor identity — the CLI upgrade phase included.
        "executor_digest": _reviewed_executor_digest(required=True),
    }


def _rehearsal_free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _rehearsal_wait_port(port: int, deadline_s: float = 45.0) -> bool:
    deadline = time.time() + deadline_s
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def _rehearsal_http_status(url: str, timeout: float = 5.0) -> int:
    import urllib.request
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return int(resp.status)
    except urllib.error.HTTPError as exc:
        return int(exc.code)
    except Exception:
        return 0


def _rehearsal_wait_health(port: int, deadline_s: float = 45.0,
                          proc: "subprocess.Popen | None" = None) -> bool:
    """Wait for gateway liveness; abort early if the child process dies.

    LOC-R35-02: a gateway that exits during startup must fail the wait
    immediately (with the child reaped for the caller's bounded diagnostics)
    instead of spinning the full deadline against a port that will never
    answer.
    """
    deadline = time.time() + deadline_s
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            return False
        if _rehearsal_http_status(f"http://127.0.0.1:{port}/__locus_gateway_liveness") == 200:
            return True
        time.sleep(0.2)
    return False


def _rehearsal_bounded_output(proc: "subprocess.Popen", limit: int = 2000,
                              deadline_seconds: float = 1.0) -> str:
    """Read up to ``limit`` chars from a child's stdout WITHOUT blocking forever.

    LOC-R35-02 (follow-up): a child that is alive but silent (writes nothing
    and never exits) must not block the rehearsal past the deadline. Output is
    drained through a background reader thread so the pipe never fills and the
    parent never blocks on an open pipe; the child is terminated once the
    deadline or limit is reached, and it is always reaped before return.
    """
    import threading
    stream = proc.stdout
    if stream is None:
        return ""
    chunks: list[str] = []
    reader_done = threading.Event()

    def _drain() -> None:
        try:
            while True:
                line = stream.readline()
                if not line:
                    break
                chunks.append(line)
                if sum(len(c) for c in chunks) >= limit:
                    break
        except (OSError, ValueError):
            pass
        finally:
            reader_done.set()

    reader = threading.Thread(target=_drain, daemon=True)
    reader.start()
    try:
        if not reader_done.wait(timeout=deadline_seconds):
            # Deadline reached: stop collecting. The child is still alive;
            # the caller's cleanup reaps it. Never block on join().
            pass
    finally:
        if proc.poll() is None:
            proc.kill()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        try:
            stream.close()
        except OSError:
            pass
    buffered = "".join(chunks)
    return buffered[-limit:]


_SETTLE_READER_REQUIRED_COLUMNS = (
    "logical_id", "attempt_id", "provider", "account", "model",
    "price_version", "priced", "wasted", "cost", "usage_detail",
)

# Embedded read-only settlement reader (LOC-R35-02 finding 02). Executed by
# release venv Pythons via ``python -c`` against the preserved ledger. It must
# never initialize or migrate the database: the file is opened in SQLite
# read-only mode and the documented ``spend_entries`` schema is selected
# explicitly (no sqlite_master table scanning, so an ``attempt_lifecycle``
# decoy with a matching logical_id can never be misread as the ledger).
SETTLE_READER_CODE = (
    "import json, sqlite3, sys\n"
    "path = sys.argv[1]\n"
    "REQUIRED = ('logical_id', 'attempt_id', 'provider', 'account', 'model',\n"
    "            'price_version', 'priced', 'wasted', 'cost', 'usage_detail')\n"
    "def fail(msg):\n"
    "    print(json.dumps({'error': msg}))\n"
    "    sys.exit(2)\n"
    "try:\n"
    "    c = sqlite3.connect('file:' + path + '?mode=ro', uri=True)\n"
    "except sqlite3.Error as exc:\n"
    "    fail('cannot open ledger read-only: %s' % exc)\n"
    "try:\n"
    "    cols = [r[1] for r in c.execute('PRAGMA table_info(spend_entries)')]\n"
    "    if not cols:\n"
    "        fail('spend_entries table missing')\n"
    "    missing = [col for col in REQUIRED if col not in cols]\n"
    "    if missing:\n"
    "        fail('spend_entries missing required columns: %s' % ','.join(missing))\n"
    "    names = ','.join(REQUIRED)\n"
    "    rows = [dict(zip(REQUIRED, r)) for r in c.execute(\n"
    "        'SELECT ' + names + ' FROM spend_entries')]\n"
    "    amounts = [r['cost'] for r in rows\n"
    "               if r['priced'] == 1 and r['wasted'] == 0]\n"
    "    print(json.dumps({'rows': rows, 'amounts': amounts}))\n"
    "finally:\n"
    "    c.close()\n"
)


def _rehearsal_terminate_child(proc: "subprocess.Popen") -> None:
    """SIGTERM -> bounded wait -> kill -> wait; ALWAYS reap (finding 03)."""
    if proc.poll() is not None:
        return
    try:
        proc.send_signal(signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=15)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        proc.kill()
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        # Last-resort reap attempt; never leave the child unreaped silently.
        pass


def _rehearsal_shutdown_upstream(server: Any) -> None:
    """Shut down a STARTED upstream server; close its socket either way."""
    try:
        server.shutdown()
    finally:
        server.server_close()


def _rehearsal_extract_settlement_rows(
    ledger_data: Mapping[str, Any],
    logical_id: str | None = None,
) -> list[dict[str, Any]]:
    """Rehearsal settlement rows from a reader payload (finding 02).

    The reader emits full named-column dicts; the correlation identity is the
    row's ``logical_id`` field (never positional column zero, which for the
    documented schema is the logical id but which table-scan readers could
    reorder). When ``logical_id`` is given, only rows for that captured
    gateway correlation identity are returned.
    """
    rows = [r for r in (ledger_data.get("rows") or [])
            if isinstance(r, dict)
            and (logical_id is None or r.get("logical_id") == logical_id)]
    return rows


def run_operational_release_pair_rollback_rehearsal(
    *,
    candidate_dir: Path,
    rollback_dir: Path,
    output_path: Path | None = None,
) -> dict[str, Any]:
    """Execute a genuinely operational isolated release-pair rollback rehearsal (LOC-R35-004).

    Everything runs in a private temporary environment: private TCP ports,
    private unix sockets, a private state directory, synthetic credentials,
    and a privately built Go authority binary (never the production
    authority, ledger, ports, or credentials).

    Phases:
    1. Build the real Go authority from the repository source tree and start
       it on private sockets (durable WAL in the scratch dir).
    2. Start the ACTUAL candidate gateway + dashboard processes (release
       venv Python, release launcher) pointed at that authority.
    3. Wait for liveness AND readiness (200) — real process readiness, not
       module imports.
    4. Execute a REAL accounting reservation + settlement against the
       candidate's own SQLite ledger through the gateway admission stack.
    5. Fence + quiesce the candidate (SIGTERM, observe exit) with forward
       state PRESERVED on disk (no snapshot restore).
    6. Start the ACTUAL previous-release gateway + dashboard against the
       SAME preserved forward state and authority.
    7. Require the previous release to reach liveness 200 + readiness 200
       serving with admission ready — an actual operational rollback.
    8. Verify the post-cutover accounting record written by the candidate is
       still readable by the previous release's ledger (continuity).
    9. Execute a synthetic request against the rolled-back gateway and
       observe a terminal HTTP response (serving behavior).

    The receipt asserts operational predicates ONLY from these observations.
    """
    cand_ver = verified_release_artifacts(candidate_dir)
    if cand_ver.get("state") != "verified":
        raise ValueError(f"candidate release failed verification: {cand_ver.get('problems')}")
    rb_ver = verified_release_artifacts(rollback_dir)
    if rb_ver.get("state") != "verified":
        raise ValueError(f"rollback release failed verification: {rb_ver.get('problems')}")

    cand_manifest = json.loads((candidate_dir / "release_manifest.json").read_text(encoding="utf-8"))
    rb_manifest = json.loads((rollback_dir / "release_manifest.json").read_text(encoding="utf-8"))
    cand_rel = str(cand_manifest["release_id"])
    rb_rel = str(rb_manifest["release_id"])
    rb_digest = str(rb_ver["artifact_identity"])

    rb_exec_env_digest: str | None = None
    ee_path = rollback_dir / "execution_environment.json"
    if ee_path.is_file() and not ee_path.is_symlink():
        ee_data = json.loads(ee_path.read_text(encoding="utf-8"))
        if isinstance(ee_data, dict):
            rb_exec_env_digest = str(ee_data.get("execution_environment_digest") or "") or None

    cand_python = candidate_dir / "venv" / "bin" / "python"
    rb_python = rollback_dir / "venv" / "bin" / "python"
    cand_launcher = candidate_dir / "ops" / "launch_locus.py"
    rb_launcher = rollback_dir / "ops" / "launch_locus.py"
    for py, label in ((cand_python, "candidate"), (rb_python, "rollback")):
        if not py.is_file() or not os.access(py, os.X_OK):
            raise ValueError(f"{label} release venv Python missing: {py}")
    for launcher, label in ((cand_launcher, "candidate"), (rb_launcher, "rollback")):
        if not launcher.is_file():
            raise ValueError(f"{label} release launcher missing: {launcher}")

    # Resolve the Go toolchain the same way capacity qualification does.
    go_bin = shutil.which("go")
    if not go_bin:
        for candidate in ("/usr/local/go/bin/go", os.path.expanduser("~/go/bin/go")):
            if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
                go_bin = candidate
                break
    if not go_bin:
        raise ValueError("Go toolchain unavailable: the operational rollback "
                         "rehearsal requires a real Go authority (LOC-R35-004)")
    repo_src = Path(__file__).resolve().parent.parent / "concurrency"
    if not (repo_src / "cmd" / "concurrencyd").is_dir():
        raise ValueError(f"Go authority source tree missing: {repo_src}")

    stack = contextlib.ExitStack()
    cleanup_errors: list[BaseException] = []

    def _register_cleanup(callback, *args, **kwargs) -> None:
        def _safe() -> None:
            try:
                callback(*args, **kwargs)
            except BaseException as exc:  # noqa: BLE001 - collected, not masked
                cleanup_errors.append(exc)
        stack.callback(_safe)

    # Contexts unwind in REVERSE registration order. The scratch
    # TemporaryDirectory must be registered FIRST (so it unwinds LAST):
    # children are stopped while the ledger, sockets and logs they are
    # writing still exist, and the scratch state survives until shutdown
    # completes (finding 03).
    with tempfile.TemporaryDirectory(
        prefix="locus-op-rollback-rehearsal-"
    ) as tmp, stack:
        root = Path(tmp)
        os.chmod(root, 0o700)
        state_dir = root / "authority-state"
        state_dir.mkdir()
        os.chmod(state_dir, 0o700)
        os.chmod(root, 0o700)
        worker_sock = str(root / "authority.sock")
        operator_sock = str(root / "authority-op.sock")
        ledger_path = root / "ledger.sqlite3"
        gw_port = _rehearsal_free_port()
        dash_port = _rehearsal_free_port()

        # 1. Build + start the REAL Go authority (private WAL, private sockets).
        build = subprocess.run(
            [go_bin, "build", "-o", str(root / "concurrencyd"), "./cmd/concurrencyd"],
            cwd=repo_src, capture_output=True, text=True, timeout=600,
            env={**os.environ, "GOCACHE": str(root / "gocache")},
        )
        if build.returncode != 0:
            raise ValueError(f"Go authority build failed: {build.stderr.strip()[:300]}")
        auth = subprocess.Popen(
            [
                str(root / "concurrencyd"),
                "--durable", "--state-dir", str(state_dir),
                "--ledger-path", str(state_dir / "authority-wal"),
                # Single-socket mode: no separate operator socket, so policy
                # publication is served on the worker socket and authorized
                # for the shared rehearsal UID by --allow-inferred-operators.
                # (A separate operator socket requires the operator broker;
                # the scratch environment deliberately runs without one.)
                "--socket", worker_sock,
                "--gateway-capacity", "8", "--allow-inferred-operators",
            ],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        _register_cleanup(_rehearsal_terminate_child, auth)
        auth_deadline = time.time() + 30
        auth_ready = False
        while time.time() < auth_deadline:
            if auth.poll() is not None:
                break
            try:
                socket.socket(socket.AF_UNIX).connect(worker_sock) if False else None
                s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                s.settimeout(0.5)
                s.connect(worker_sock)
                s.close()
                auth_ready = True
                break
            except OSError:
                time.sleep(0.1)
        if not auth_ready:
            out = _rehearsal_bounded_output(auth)
            raise ValueError(f"Go authority never listened: {out[-300:]}")

        # 1b. Private deterministic upstream (LOC-R35-02 follow-up, item 5):
        # the serving evidence below must be a REAL chat completion with
        # known usage settled at a KNOWN price -- not a liveness GET and
        # not an unpriced ledger write.
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        rehearsal_hits = {"n": 0}

        class _RehearsalUpstreamHandler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):  # noqa: A002
                return

            def do_POST(self):  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                if length:
                    self.rfile.read(length)
                rehearsal_hits["n"] += 1
                body = json.dumps({
                    "id": "chatcmpl-rehearsal",
                    "object": "chat.completion",
                    "choices": [{
                        "index": 0,
                        "message": {"role": "assistant",
                                    "content": "rehearsal-serving-ok"},
                        "finish_reason": "stop",
                    }],
                    "usage": {"prompt_tokens": 2, "completion_tokens": 2,
                              "total_tokens": 4},
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        upstream_port = _rehearsal_free_port()
        upstream_srv = ThreadingHTTPServer(("127.0.0.1", upstream_port),
                                           _RehearsalUpstreamHandler)
        # The LISTENING SOCKET is closed on creation, before the server can
        # even be started: a failure between socket bind and thread start
        # must never leak the bound port (finding 03).
        _register_cleanup(upstream_srv.server_close)
        upstream_thread = threading.Thread(
            target=upstream_srv.serve_forever, daemon=True)
        upstream_thread.start()
        # Shutdown is registered only AFTER a successful thread start:
        # never call shutdown() on a server whose loop was never entered.
        _register_cleanup(_rehearsal_shutdown_upstream, upstream_srv)

        # Fixed test price catalog: the rehearsal model has one known
        # price so settlement proves a PRICED request, not an unpriced
        # observation row.
        prices_file = root / "rehearsal-prices.json"
        rehearsal_rate = "0.25"
        prices_file.write_text(json.dumps({
            "provider": "rehearsal",
            "version": "rehearsal-1",
            "currency": "USD",
            "rates": {
                "post-cutover-rehearsal": {
                    "input_rate": rehearsal_rate,
                    "output_rate": rehearsal_rate,
                },
            },
        }), encoding="utf-8")

        synth_env = {
            # Each route gets a DISTINCT synthetic key: the gateway's
            # credential-isolation invariant rejects two identities
            # resolving to the same upstream key unless a shared policy
            # explicitly allows the pair, and the rehearsal must exercise
            # the same fail-closed default production runs under.
            "LOCUS_API_KEY": "synthetic-local-key",
            "LOCUS_FREETHEAI_API_KEY": "synthetic-freetheai-key",
            "LOCUS_JEV_API_KEY": "synthetic-jev-key-alpha",
            "LOCUS_META_API_KEY": "synthetic-meta-key",
            "LOCUS_NVIDIA_NIM_API_KEY": "synthetic-nim-key",
            "LOCUS_OPENROUTER_API_KEY": "synthetic-openrouter-key",
            "LOCUS_STAGING_API_KEY": "synthetic-staging-key",
        }

        def gateway_env(release_dir: Path) -> dict[str, str]:
            env = {
                "PATH": "/usr/bin:/bin",
                "HOME": str(root),
                "PYTHONDONTWRITEBYTECODE": "1",
                "LOCUS_BIND": "127.0.0.1",
                "LOCUS_PORT": str(gw_port),
                "LOCUS_LOG_FILE": str(root / "requests.jsonl"),
                "LOCUS_STATUS_API_KEY": "synthetic-status-key",
                "LOCUS_CONTROL_SOCKET": str(root / "c.sock"),
                "LOCUS_CAPACITY_MODE": "go",
                "LOCUS_CAPACITY_SOCKET": worker_sock,
                # Deterministic private upstream + fixed price catalog so
                # the serving evidence is a real PRICED completion with
                # known usage (LOC-R35-02 follow-up).
                "LOCUS_PROVIDER_ID": "rehearsal",
                "LOCUS_UPSTREAM": f"http://127.0.0.1:{upstream_port}",
                "LOCUS_ALLOW_LOOPBACK_HTTP": "1",
                "LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH": "1",
                "LOCUS_PRICES_PATH": str(prices_file),
                # Single-identity rehearsal mode: gateway and sidecar run
                # under the SAME unprivileged UID on a private socket
                # directory, so direct operator publication on the worker
                # socket is authorized by --allow-inferred-operators. No
                # separate operator socket (that would require the operator
                # broker) and no broker in this scratch environment.
                # Production keeps split_identity + operator broker.
                "LOCUS_OPERATOR_IDENTITY_MODE": "single_identity",
                "LOCUS_ACCOUNTING_MODE": "durable",
                "LOCUS_LEDGER_PATH": str(ledger_path),
                "LOCUS_BATCH_ENABLED": "0",
                "LOCUS_PROVIDER_PROBE_INTERVAL_SECONDS": "0",
                "PYTHONPATH": str(release_dir),
            }
            env.update(synth_env)
            return env

        def dashboard_env() -> dict[str, str]:
            return {
                "PATH": "/usr/bin:/bin",
                "HOME": str(root),
                "PYTHONDONTWRITEBYTECODE": "1",
                "LOCUS_STATE_DIR": str(root / "dash-state"),
                "LOCUS_DASHBOARD_GATEWAY": f"http://127.0.0.1:{gw_port}",
                "LOCUS_DASHBOARD_LOG_FILE": str(root / "requests.jsonl"),
            }

        # 2. Start the ACTUAL candidate gateway + dashboard.
        # Opt-in launcher-side diagnostic module (LOC-R35 finding 03: the
        # monkey-patch diagnostic is OFF by default in acceptance mode; it is
        # written into the private scratch dir, never into either release,
        # and only when LOCUS_REHEARSAL_PUBLISH_DIAGNOSTICS=1).
        cand_env = gateway_env(candidate_dir)
        diag_dir = root / "diag"
        if os.environ.get("LOCUS_REHEARSAL_PUBLISH_DIAGNOSTICS") == "1":
            diag_dir.mkdir()
            (diag_dir / "sitecustomize.py").write_text(
                "import traceback\n"
                "import gateway.runtime.generation_publication as _gp\n"
                "_orig = _gp.publish_go_policy_for_generation\n"
                "def _wrapped(*a, **k):\n"
                "    try:\n"
                "        return _orig(*a, **k)\n"
                "    except Exception as _e:\n"
                "        print('PUBLISH-FAIL:', type(_e).__name__, str(_e)[:400], flush=True)\n"
                "        raise\n"
                "_gp.publish_go_policy_for_generation = _wrapped\n",
                encoding="utf-8",
            )
            cand_env["PYTHONPATH"] = cand_env.get("PYTHONPATH", "") + os.pathsep + str(diag_dir)
        cand_gw = subprocess.Popen(
            [str(cand_python), str(cand_launcher), "--port", str(gw_port)],
            cwd=candidate_dir, env=cand_env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        _register_cleanup(_rehearsal_terminate_child, cand_gw)
        dash_script = candidate_dir / "venv" / "bin" / "locus-dashboard"
        dash = subprocess.Popen(
            [str(dash_script), "--bind", "127.0.0.1", "--port", str(dash_port),
             "--gateway", f"http://127.0.0.1:{gw_port}"],
            cwd=candidate_dir, env=dashboard_env(),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        _register_cleanup(_rehearsal_terminate_child, dash)
        candidate_ready = _rehearsal_wait_health(gw_port, proc=cand_gw)
        dash_ready = _rehearsal_wait_port(dash_port)
        ready_status = _rehearsal_http_status(f"http://127.0.0.1:{gw_port}/__locus_gateway_readiness")
        if not candidate_ready or not dash_ready or ready_status != 200:
            gw_out = _rehearsal_bounded_output(cand_gw)
            raise ValueError(
                "candidate did not reach operational readiness: "
                f"liveness={candidate_ready} dashboard={dash_ready} "
                f"readiness_status={ready_status} output={gw_out[-2000:]}"
            )
        candidate_gateway_ready_observed = True
        candidate_dashboard_ready_observed = dash_ready

        # 4. REAL priced settlement through the candidate gateway
        #    (LOC-R35-02 follow-up): an actual authorized chat completion
        #    against the deterministic upstream, with known usage settled
        #    at the known rehearsal price through the production path.
        req_body = json.dumps({
            "model": "post-cutover-rehearsal",
            "messages": [{"role": "user", "content": "rehearsal-ping"}],
            "stream": False,
        })

        def _send_rehearsal_completion() -> tuple[int, str, str]:
            import http.client
            conn = http.client.HTTPConnection("127.0.0.1", gw_port, timeout=15.0)
            try:
                conn.request(
                    "POST", "/v1/chat/completions", body=req_body,
                    headers={"Content-Type": "application/json"},
                )
                resp = conn.getresponse()
                payload = resp.read().decode("utf-8", errors="replace")
                # The gateway stamps each completion with the one authoritative
                # internal logical-request id; capture it so the ledger reader
                # results correlate to THESE requests (finding 02: distinct
                # correlation identities, taken from the gateway's own result).
                return resp.status, payload, str(
                    resp.getheader("X-Locus-Gateway-Request-ID") or "")
            finally:
                conn.close()

        cand_status, cand_payload, cand_logical_id = _send_rehearsal_completion()
        if cand_status != 200:
            gw_out = _rehearsal_bounded_output(cand_gw)
            raise ValueError(
                "candidate synthetic completion failed: "
                f"HTTP {cand_status} {cand_payload[-300:]} output={gw_out[-500:]}"
            )
        try:
            cand_completion = json.loads(cand_payload)
        except ValueError as exc:
            raise ValueError(
                f"candidate completion response was not valid JSON: {exc}"
            ) from exc
        if cand_completion.get("choices", [{}])[0].get("message", {}).get("content") \
                != "rehearsal-serving-ok":
            raise ValueError(
                "candidate completion returned unexpected content: "
                f"{cand_payload[-300:]}"
            )
        if rehearsal_hits["n"] != 1:
            raise ValueError(
                "candidate completion did not reach the deterministic "
                f"upstream (hits={rehearsal_hits['n']})"
            )
        if not cand_logical_id:
            raise ValueError(
                "candidate completion response carried no "
                "X-Locus-Gateway-Request-ID correlation identity"
            )

        # One priced settled ledger entry with the exact expected amount:
        # (2 input + 2 output) tokens x 0.25 = 1.0.
        expected_amount = Decimal("1.0")
        # One reader (finding 02): the candidate-side check uses the
        # canonical SETTLE_READER_CODE constant — the identical read-only
        # query the rollback side runs — never a drifting inline copy.
        cand_check = subprocess.run(
            [str(cand_python), "-c", SETTLE_READER_CODE, str(ledger_path)],
            capture_output=True, text=True, timeout=60, env=gateway_env(candidate_dir),
            check=False,
        )
        if cand_check.returncode != 0:
            raise ValueError(
                "candidate ledger settlement check failed: "
                f"{(cand_check.stderr or cand_check.stdout).strip()[-300:]}"
            )
        cand_ledger = json.loads(cand_check.stdout.strip() or "{}")
        if cand_ledger.get("error"):
            raise ValueError(
                f"candidate settlement reader rejected the ledger schema: "
                f"{cand_ledger['error']}"
            )
        rehearsal_rows = _rehearsal_extract_settlement_rows(cand_ledger, cand_logical_id)
        if len(rehearsal_rows) != 1:
            raise ValueError(
                "expected exactly one priced rehearsal settlement, found "
                f"{len(rehearsal_rows)}: {cand_ledger.get('rows')}"
            )
        cand_row = rehearsal_rows[0]
        if int(cand_row.get("priced") or 0) != 1 or int(cand_row.get("wasted") or 0) != 0:
            raise ValueError(
                f"rehearsal settlement is not a priced, non-wasted entry: {cand_row}"
            )
        if cand_row.get("provider") != "rehearsal" \
                or cand_row.get("model") != "post-cutover-rehearsal":
            raise ValueError(
                "rehearsal settlement provider/model mismatch: "
                f"provider={cand_row.get('provider')} model={cand_row.get('model')}"
            )
        if cand_row.get("cost") is None:
            raise ValueError(f"rehearsal settlement has a null cost: {cand_row}")
        if not _rehearsal_amount_matches(cand_row["cost"], expected_amount):
            raise ValueError(
                f"priced settlement amount not verified: cost={cand_row['cost']}"
            )
        settlement_done = True

        # Real Go authority protocol exchange through the candidate's client
        # (separate from ledger writes; judged on its own result): an
        # actual Acquire -> wait_grant -> Release round trip.
        probe_script = root / "authority_probe.py"
        probe_script.write_text(
            "import sys\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "from gateway.runtime.capacity_registry import shared_go_authority\n"
            "from gateway.runtime.capacity_authority import CapacityRequest\n"
            "auth = shared_go_authority(socket_path=sys.argv[2])\n"
            "req = CapacityRequest(\n"
            "    logical_request_id='rehearsal-probe-1',\n"
            "    attempt_id='rehearsal-probe-a1', client_id='probe',\n"
            "    provider_id='rehearsal', environment='rehearsal',\n"
            "    model_id='probe-model', workload_class='foreground')\n"
            "res = auth.acquire(req)\n"
            "# A directly ADMITTED verdict with a reservation id is the\n"
            "# completed grant (wait_grant is for queued tickets only;\n"
            "# passing a non-GoTicket AcquireResult raises ownership_mismatch).\n"
            "if res.verdict == 'admitted':\n"
            "    if res.ticket is not None:\n"
            "        auth.wait_grant(res.ticket, timeout_s=5.0)\n"
            "    auth.release(res.ticket)\n"
            "    print('EXCHANGE-OK')\n"
            "else:\n"
            "    print('EXCHANGE-' + res.verdict + ':' + res.reason[:80])\n"
            "    sys.exit(1)\n",
            encoding="utf-8",
        )
        probe = subprocess.run(
            [str(cand_python), str(probe_script), str(candidate_dir), worker_sock],
            capture_output=True, text=True, timeout=60, env=gateway_env(candidate_dir),
            check=False,
        )
        authority_exchange_observed = (
            probe.returncode == 0 and "EXCHANGE-OK" in probe.stdout
        )
        if not authority_exchange_observed:
            raise ValueError(
                "Go authority protocol exchange failed: "
                f"{(probe.stderr or probe.stdout).strip()[-300:]}"
            )

        # 5. Fence + quiesce the candidate: SIGTERM, observe exit. Forward
        #    state (the ledger, authority WAL) stays on disk untouched.
        # LOC-R35-02: "fenced" means the candidate actually EXITED, not
        # merely that SIGTERM was delivered. A hung gateway that ignored
        # the signal would silently read as unfenced here.
        cand_gw.send_signal(signal.SIGTERM)
        try:
            cand_gw.wait(timeout=30)
        except subprocess.TimeoutExpired:
            cand_gw.kill()
            cand_gw.wait(timeout=10)
        dash.send_signal(signal.SIGTERM)
        try:
            dash.wait(timeout=15)
        except subprocess.TimeoutExpired:
            dash.kill()
            dash.wait(timeout=10)
        candidate_fenced_observed = (
            cand_gw.poll() is not None and cand_gw.returncode is not None
        )

        # 6. Start the ACTUAL previous-release gateway + dashboard against
        #    the SAME preserved forward state and the SAME authority.
        rb_gw = subprocess.Popen(
            [str(rb_python), str(rb_launcher), "--port", str(gw_port)],
            cwd=rollback_dir, env=gateway_env(rollback_dir),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        _register_cleanup(_rehearsal_terminate_child, rb_gw)
        rb_dash_script = rollback_dir / "venv" / "bin" / "locus-dashboard"
        rb_dash = subprocess.Popen(
            [str(rb_dash_script), "--bind", "127.0.0.1", "--port", str(dash_port),
             "--gateway", f"http://127.0.0.1:{gw_port}"],
            cwd=rollback_dir, env=dashboard_env(),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        _register_cleanup(_rehearsal_terminate_child, rb_dash)
        rb_ready = _rehearsal_wait_health(gw_port, proc=rb_gw)
        rb_dash_ready = _rehearsal_wait_port(dash_port)
        rb_ready_status = _rehearsal_http_status(f"http://127.0.0.1:{gw_port}/__locus_gateway_readiness")
        if not rb_ready or not rb_dash_ready or rb_ready_status != 200:
            # Bounded drain (LOC-R35-02): never an unbounded read on a
            # still-running child; the helper terminates on EOF-on-buffer.
            rb_gw_out = _rehearsal_bounded_output(rb_gw)
            raise ValueError(
                "rollback release did not reach operational readiness against "
                f"preserved forward state: liveness={rb_ready} dashboard={rb_dash_ready} "
                f"readiness_status={rb_ready_status} output={rb_gw_out[-500:]}"
            )
        post_rollback_gateway_ready_observed = True
        post_rollback_dashboard_ready_observed = rb_dash_ready

        # 8. The previous release's ledger reads the post-cutover record.
        # One reader (finding 02): the restored release's Python runs the
        # SAME canonical read-only SETTLE_READER_CODE against the preserved
        # ledger — never a separate script that opens a WRITABLE ledger
        # connection and table-scans for any table containing a model
        # column. The candidate's exact original row must still be present,
        # byte-identical, through a read-only connection before restored
        # traffic.
        rb_check2_pre = subprocess.run(
            [str(rb_python), "-c", SETTLE_READER_CODE, str(ledger_path)],
            capture_output=True, text=True, timeout=60,
            env={"PATH": "/usr/bin:/bin", "HOME": str(root)},
            check=False,
        )
        if rb_check2_pre.returncode != 0:
            raise ValueError(
                "previous release could not read preserved forward state "
                f"read-only: {(rb_check2_pre.stderr or rb_check2_pre.stdout).strip()[-300:]}"
            )
        rb_obs_pre = json.loads(rb_check2_pre.stdout.strip() or "{}")
        if rb_obs_pre.get("error"):
            raise ValueError(
                "previous release settlement reader rejected the preserved "
                f"ledger schema: {rb_obs_pre['error']}"
            )
        accounting_continuity = any(
            r.get("model") == "post-cutover-rehearsal"
            for r in (rb_obs_pre.get("rows") or [])
        )
        if not accounting_continuity:
            raise ValueError("post-cutover accounting record not preserved across rollback")

        # 9. REAL served completion through the rolled-back gateway
        #    (LOC-R35-02 follow-up): a second priced request through the
        #    restored release, proving serving behavior — not a liveness
        #    GET. The upstream hit count confirms the request actually
        #    traversed the gateway to the deterministic upstream.
        hits_before_rb = rehearsal_hits["n"]
        rb_status, rb_payload, rb_logical_id = _send_rehearsal_completion()
        if rb_status != 200:
            rb_gw_out = _rehearsal_bounded_output(rb_gw)
            raise ValueError(
                "rolled-back release synthetic completion failed: "
                f"HTTP {rb_status} {rb_payload[-300:]} output={rb_gw_out[-500:]}"
            )
        try:
            rb_completion = json.loads(rb_payload)
        except ValueError as exc:
            raise ValueError(
                f"rolled-back completion response was not valid JSON: {exc}"
            ) from exc
        if rb_completion.get("choices", [{}])[0].get("message", {}).get("content") \
                != "rehearsal-serving-ok":
            raise ValueError(
                "rolled-back completion returned unexpected content: "
                f"{rb_payload[-300:]}"
            )
        post_rollback_serving_observed = (
            rehearsal_hits["n"] == hits_before_rb + 1
        )
        if not post_rollback_serving_observed:
            raise ValueError(
                "rolled-back request did not reach the deterministic upstream "
                f"(hits before={hits_before_rb}, after={rehearsal_hits['n']})"
            )
        if not rb_logical_id:
            raise ValueError(
                "rolled-back completion response carried no "
                "X-Locus-Gateway-Request-ID correlation identity"
            )
        if rb_logical_id == cand_logical_id:
            raise ValueError(
                "restored serving request reused the candidate's correlation "
                f"identity ({cand_logical_id}); distinct identities required"
            )
        # The second settlement must also be priced: two distinct rows now.
        # A nonzero reader exit must RAISE, never silently skip validation
        # (finding 02).
        rb_check2 = subprocess.run(
            [str(rb_python), "-c", SETTLE_READER_CODE, str(ledger_path)],
            capture_output=True, text=True, timeout=60,
            env={"PATH": "/usr/bin:/bin", "HOME": str(root)},
            check=False,
        )
        if rb_check2.returncode != 0:
            raise ValueError(
                "post-rollback ledger settlement check failed: "
                f"{(rb_check2.stderr or rb_check2.stdout).strip()[-300:]}"
            )
        rb_ledger2 = json.loads(rb_check2.stdout.strip() or "{}")
        if rb_ledger2.get("error"):
            raise ValueError(
                "post-rollback settlement reader rejected the ledger schema: "
                f"{rb_ledger2['error']}"
            )
        rb_rows = _rehearsal_extract_settlement_rows(rb_ledger2, rb_logical_id)
        if len(rb_rows) != 1:
            raise ValueError(
                "expected exactly one additional distinct matching settlement "
                f"after the restored serving request, found {len(rb_rows)}: "
                f"{rb_ledger2.get('rows')}"
            )
        # The candidate's row must still be present and UNCHANGED after the
        # rollback (verified independently of the new row above).
        cand_rows_after = _rehearsal_extract_settlement_rows(
            rb_ledger2, cand_logical_id)
        if len(cand_rows_after) != 1 or cand_rows_after[0] != cand_row:
            raise ValueError(
                "candidate settlement row changed across rollback: "
                f"before={cand_row} after={cand_rows_after}"
            )
        all_rows = _rehearsal_extract_settlement_rows(rb_ledger2)
        if len(all_rows) != 2:
            raise ValueError(
                "expected exactly two distinct settled rehearsal entries in the "
                f"preserved ledger, found {len(all_rows)}: {rb_ledger2.get('rows')}"
            )
        rb_row = rb_rows[0]
        # One settlement validator (finding 02): BOTH rows must pass the
        # identical strict checks — distinct nonempty attempt ids, expected
        # provider/account/model, exact price version, priced=true,
        # wasted=false, expected input/output usage and exact decimal cost.
        # The restored row is never held to weaker checks than the candidate.
        _validate_rehearsal_settlement_row(cand_row, expected_amount, "candidate")
        _validate_rehearsal_settlement_row(rb_row, expected_amount, "post-rollback")
        if not str(rb_row.get("attempt_id") or "").strip() \
                or rb_row.get("attempt_id") == cand_row.get("attempt_id"):
            raise ValueError(
                "candidate and post-rollback settlements must carry distinct "
                f"nonempty attempt ids: {cand_row.get('attempt_id')!r} vs "
                f"{rb_row.get('attempt_id')!r}"
            )

        # A final wait timeout IS a cleanup failure (finding 03): record it
        # in cleanup_errors instead of silently moving past a wedged child.
        for child, grace, label in (
            (rb_gw, 30, "rolled-back gateway"),
            (rb_dash, 15, "rolled-back dashboard"),
        ):
            try:
                child.send_signal(signal.SIGTERM)
                child.wait(timeout=grace)
            except subprocess.TimeoutExpired:
                child.kill()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    pass
                cleanup_errors.append(
                    ValueError(
                        f"{label} did not terminate within its {grace}s "
                        "drain deadline after SIGTERM"
                    )
                )
            except OSError as exc:
                cleanup_errors.append(
                    ValueError(f"{label} termination failed: {exc}")
                )

    if cleanup_errors:
        # Cleanup failures must not mask the original error (finding 03):
        # they are raised only when the rehearsal body itself succeeded.
        raise ValueError(
            "rehearsal cleanup failed: "
            + "; ".join(repr(e) for e in cleanup_errors)
        ) from cleanup_errors[0]

    receipt = {
        "schema_version": 2,
        "passed": True,
        "rehearsal_scope": "operational",
        "candidate_release_id": cand_rel,
        "candidate_artifact_digest": str(cand_ver["artifact_identity"]),
        "rollback_release_id": rb_rel,
        "rollback_artifact_digest": rb_digest,
        "rollback_execution_environment_digest": rb_exec_env_digest,
        # Compatibility observations (also established by this rehearsal):
        "artifact_compatibility_verified": True,
        "import_compatibility_verified": True,
        "ledger_open_compatibility_verified": True,
        # Operational observations (each exercised, each judged on its own result):
        "authority_protocol_verified": bool(authority_exchange_observed),
        "authority_protocol_compatible": bool(authority_exchange_observed),
        "state_schema_compatible": bool(rb_ready and accounting_continuity),
        "accounting_continuity_verified": bool(accounting_continuity and settlement_done),
        "candidate_gateway_ready_observed": bool(candidate_gateway_ready_observed),
        "candidate_dashboard_ready_observed": bool(candidate_dashboard_ready_observed),
        "candidate_fenced_observed": bool(candidate_fenced_observed),
        "post_rollback_gateway_ready": bool(post_rollback_gateway_ready_observed),
        "post_rollback_dashboard_ready": bool(post_rollback_dashboard_ready_observed),
        "post_rollback_serving_observed": bool(post_rollback_serving_observed),
        "operational_rollback_verified": bool(
            candidate_fenced_observed and post_rollback_gateway_ready_observed
            and post_rollback_dashboard_ready_observed
            and accounting_continuity and post_rollback_serving_observed
        ),
        "isolation": {
            "private_ports": True,
            "private_sockets": True,
            "private_state_dir": True,
            "synthetic_credentials_only": True,
            "production_authority_touched": False,
            "production_ledger_touched": False,
        },
        "rehearsed_unix": int(time.time()),
    }
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return receipt


def run_release_pair_rollback_rehearsal(
    *,
    candidate_dir: Path,
    rollback_dir: Path,
    output_path: Path | None = None,
) -> dict[str, Any]:
    """Execute an isolated release-pair rollback rehearsal (LOC-R21-03).

    Verifies both release artifacts, exercises state-preserving rollback with a
    real post-cutover accounting write, and executes the actual rollback
    application's venv Python to verify it can load the gateway/dashboard
    modules and open the post-cutover SQLite ledger cleanly.
    """
    cand_ver = verified_release_artifacts(candidate_dir)
    if cand_ver.get("state") != "verified":
        raise ValueError(f"candidate release failed verification: {cand_ver.get('problems')}")
    rb_ver = verified_release_artifacts(rollback_dir)
    if rb_ver.get("state") != "verified":
        raise ValueError(f"rollback release failed verification: {rb_ver.get('problems')}")

    cand_manifest = json.loads((candidate_dir / "release_manifest.json").read_text(encoding="utf-8"))
    rb_manifest = json.loads((rollback_dir / "release_manifest.json").read_text(encoding="utf-8"))
    cand_rel = str(cand_manifest["release_id"])
    rb_rel = str(rb_manifest["release_id"])
    rb_digest = str(rb_ver["artifact_identity"])

    rb_exec_env_digest: str | None = None
    ee_path = rollback_dir / "execution_environment.json"
    if ee_path.is_file() and not ee_path.is_symlink():
        ee_data = json.loads(ee_path.read_text(encoding="utf-8"))
        if isinstance(ee_data, dict):
            rb_exec_env_digest = str(ee_data.get("execution_environment_digest") or "") or None

    rb_python = rollback_dir / "venv" / "bin" / "python"
    if not rb_python.is_file() or not os.access(rb_python, os.X_OK):
        raise ValueError(f"rollback release Python executable missing: {rb_python}")

    with tempfile.TemporaryDirectory(prefix="locus-pair-rehearsal-") as tmp:
        root = Path(tmp)
        ledger_path = root / "ledger.sqlite3"
        # Initialize ledger schema and insert a post-cutover row using candidate's SQLite ledger.
        cand_py = candidate_dir / "venv" / "bin" / "python"
        writer_py = str(cand_py) if (cand_py.is_file() and os.access(cand_py, os.X_OK)) else sys.executable
        init_code = (
            "import sqlite3, sys; "
            "from gateway.accounting.sqlite_ledger import SqliteSpendLedger; "
            "l = SqliteSpendLedger(sys.argv[1]); "
            "l.close(); "
            "c = sqlite3.connect(sys.argv[1]); "
            "c.execute('CREATE TABLE IF NOT EXISTS usage_events (id INTEGER PRIMARY KEY, req TEXT)'); "
            "c.execute(\"INSERT INTO usage_events (req) VALUES ('post-cutover-rehearsal')\"); "
            "c.commit(); c.close()"
        )
        init_env = {
            "PATH": "/usr/bin:/bin",
            "HOME": "/nonexistent",
            "PYTHONNOUSERSITE": "1",
            "PYTHONPATH": str(candidate_dir.resolve()),
        }
        proc_init = subprocess.run(
            [writer_py, "-c", init_code, str(ledger_path)],
            capture_output=True, text=True, timeout=30.0, env=init_env, check=False,
        )
        if proc_init.returncode != 0:
            raise ValueError(f"candidate ledger rehearsal initialization failed: {proc_init.stderr.strip()}")

        # Now execute the ACTUAL rollback application's venv Python to verify it can import
        # gateway + dashboard + Go authority client AND open/read the post-cutover ledger!
        rb_check_code = (
            "import json, sqlite3, sys; "
            "from gateway.accounting.sqlite_ledger import SqliteSpendLedger; "
            "from gateway.runtime import serving_readiness; "
            "from gateway import dashboard; "
            "l = SqliteSpendLedger(sys.argv[1]); "
            "l.close(); "
            "c = sqlite3.connect(sys.argv[1]); "
            "rows = c.execute('SELECT req FROM usage_events').fetchall(); "
            "c.close(); "
            "print(json.dumps({'rows': [r[0] for r in rows], 'gateway_ok': True, 'dashboard_ok': True}))"
        )
        rb_env = {
            "PATH": "/usr/bin:/bin",
            "HOME": "/nonexistent",
            "PYTHONNOUSERSITE": "1",
            "PYTHONPATH": str(rollback_dir.resolve()),
        }
        proc_rb = subprocess.run(
            [str(rb_python), "-c", rb_check_code, str(ledger_path)],
            capture_output=True, text=True, timeout=30.0, env=rb_env, check=False,
        )
        if proc_rb.returncode != 0:
            raise ValueError(f"rollback application rehearsal check failed: {proc_rb.stderr.strip()}")
        rb_obs = json.loads(proc_rb.stdout.strip())
        if "post-cutover-rehearsal" not in (rb_obs.get("rows") or []):
            raise ValueError("rollback application did not preserve post-cutover rehearsal row")

    receipt = {
        # LOC-R35-004: this receipt records ONLY what this rehearsal actually
        # exercises: artifact verification, module-import compatibility, and
        # post-cutover ledger open/read continuity. It does NOT start real
        # gateway/dashboard processes, does NOT negotiate the Go authority
        # protocol, and does NOT exercise complete production-state schema
        # compatibility. Those are recorded as explicit false/None so downstream
        # gates cannot mistake compatibility evidence for operational evidence.
        "schema_version": 2,
        "passed": True,
        "candidate_release_id": cand_rel,
        "candidate_artifact_digest": str(cand_ver["artifact_identity"]),
        "rollback_release_id": rb_rel,
        "rollback_artifact_digest": rb_digest,
        "rollback_execution_environment_digest": rb_exec_env_digest,
        # Compatibility observations (exercised here):
        "artifact_compatibility_verified": True,
        "import_compatibility_verified": True,
        "ledger_open_compatibility_verified": True,
        "accounting_continuity_verified": "post-cutover-rehearsal" in (rb_obs.get("rows") or []),
        # Operational observations (NOT exercised by this rehearsal):
        "state_schema_compatible": None,
        "authority_protocol_compatible": None,
        "post_rollback_gateway_ready": None,
        "post_rollback_dashboard_ready": None,
        "operational_rollback_verified": False,
        # Legacy field names retained for historical receipt consumers; each
        # now carries only the scope actually demonstrated:
        "rehearsal_scope": "compatibility_only",
        "rehearsed_unix": int(time.time()),
    }
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return receipt


def inspect_recovery_state(
    *,
    descriptor_path: Path | None = None,
    projection_path: Path | None = None,
    legacy_tx_path: Path | None = None,
) -> dict[str, Any]:
    """Resolve existing transaction projection and actual host state for recovery (LOC-R19-05)."""
    baseline = collect_host_baseline(
        legacy_tx_path=legacy_tx_path,
        projection_path=projection_path,
        descriptor_path=descriptor_path,
    )
    proj = baseline["privileged_transaction_projection"]
    return {
        "schema": 1,
        "checked_unix": int(time.time()),
        "deployment_layout": baseline["deployment_layout"],
        "active_release_id": baseline["active_release_id"],
        "active_system_gateway_unit": baseline["active_system_gateway_unit"],
        "active_system_dashboard_unit": baseline["active_system_dashboard_unit"],
        "privileged_transaction_projection": proj,
        "legacy_transaction": baseline["legacy_transaction"],
        "recovery_needed": (
            proj.get("status") == "readable"
            and proj.get("state") not in {None, "COMPLETE"}
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    base_p = sub.add_parser("baseline", help="capture fresh host state baseline (LOC-D04)")
    base_p.add_argument("--output", default=None)

    leg_p = sub.add_parser("legacy-precheck", help="read-only legacy reconciliation precheck (LOC-D15)")
    leg_p.add_argument("--output", default=None)

    plan_p = sub.add_parser("plan", help="prepare a reviewed schema-v2 deployment plan unprivileged")
    plan_p.add_argument(
        "--phase", required=True,
        choices=("qualification", "cutover", "upgrade", "authority-upgrade", "cli-upgrade"),
    )
    plan_p.add_argument("--staged", default=None, help="path to staged candidate directory")
    plan_p.add_argument("--authority-binary", default=None)
    plan_p.add_argument("--active-release-id", default=None)
    plan_p.add_argument("--routes", default=None, help="explicit comma-separated provider route override")
    plan_p.add_argument("--config", default=None, help="canonical gateway.toml path for route discovery")
    plan_p.add_argument("--systemd-dir", default="/etc/systemd/system", help="systemd unit directory")
    plan_p.add_argument("--app-parent", default="/usr/local/share/locus/applications", help="installed applications directory")
    plan_p.add_argument("--descriptor", default=None, help="active-release descriptor path")
    plan_p.add_argument("--expected-policy-fingerprint", default=None, help="optional approved 64-hex Go policy fingerprint")
    plan_p.add_argument("--rollback-rehearsal", default=None, help="path to verified release-pair rollback rehearsal receipt JSON")
    plan_p.add_argument("--output", required=True, help="output path for the JSON plan")

    rec_p = sub.add_parser("recovery-inspect", help="inspect existing transaction projection and live host state")
    rec_p.add_argument("--output", default=None)

    reh_p = sub.add_parser("rehearse-rollback", help="run isolated release-pair rollback rehearsal (LOC-R21-03)")
    reh_p.add_argument("--candidate", required=True, help="staged candidate directory")
    reh_p.add_argument("--rollback", required=True, help="installed rollback release directory")
    reh_p.add_argument("--output", required=True, help="output path for rehearsal receipt JSON")
    reh_p.add_argument(
        "--operational", action="store_true",
        help="run the strengthened OPERATIONAL rehearsal (real processes, real Go "
             "authority, real accounting, forward-state-preserving rollback; LOC-R35-004). "
             "Default is the compatibility-only rehearsal (LOC-R21-03).",
    )

    insp_p = sub.add_parser("inspect", help="validate and summarize a deployment plan unprivileged (LOC-R17)")
    insp_p.add_argument("--plan", required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "baseline":
            data = collect_host_baseline()
            text = json.dumps(data, indent=2, sort_keys=True) + "\n"
            if args.output:
                Path(args.output).parent.mkdir(parents=True, exist_ok=True)
                Path(args.output).write_text(text, encoding="utf-8")
            print(text, end="")
            return 0
        if args.command == "legacy-precheck":
            data = check_legacy_reconciliation_readiness()
            text = json.dumps(data, indent=2, sort_keys=True) + "\n"
            if args.output:
                Path(args.output).parent.mkdir(parents=True, exist_ok=True)
                Path(args.output).write_text(text, encoding="utf-8")
            print(text, end="")
            return 0
        if args.command == "inspect":
            from ops.locus_deploy_executor import verify_plan_integrity
            p = Path(args.plan)
            sha = hashlib.sha256(p.read_bytes()).hexdigest()
            loaded = verify_plan_integrity(p, sha)
            print(json.dumps({
                "valid": True,
                "phase": loaded["phase"],
                "release_id": loaded["release_id"],
                "source_commit": loaded["source_commit"],
                "artifact_identity": loaded["artifact_identity"],
                "plan_sha256": sha,
            }, indent=2, sort_keys=True))
            return 0
        if args.command == "recovery-inspect":
            data = inspect_recovery_state()
            text = json.dumps(data, indent=2, sort_keys=True) + "\n"
            if args.output:
                Path(args.output).parent.mkdir(parents=True, exist_ok=True)
                Path(args.output).write_text(text, encoding="utf-8")
            print(text, end="")
            return 0
        if args.command == "rehearse-rollback":
            rehearsal_fn = (
                run_operational_release_pair_rollback_rehearsal
                if args.operational
                else run_release_pair_rollback_rehearsal
            )
            receipt = rehearsal_fn(
                candidate_dir=Path(args.candidate),
                rollback_dir=Path(args.rollback),
                output_path=Path(args.output),
            )
            print(json.dumps(receipt, indent=2, sort_keys=True))
            return 0
        if args.command == "plan":
            explicit_routes = (
                [r.strip() for r in args.routes.split(",") if r.strip()]
                if args.routes is not None
                else None
            )
            systemd_dir = Path(args.systemd_dir)
            app_parent = Path(args.app_parent)
            descriptor_path = Path(args.descriptor) if args.descriptor else None
            config_path = Path(args.config) if args.config else None

            if args.phase == "authority-upgrade":
                if not args.authority_binary:
                    raise ValueError("--authority-binary is required for authority-upgrade")
                plan = build_authority_upgrade_plan(
                    authority_binary=Path(args.authority_binary),
                    descriptor_path=descriptor_path,
                )
            else:
                if not args.staged:
                    raise ValueError(f"--staged is required for phase {args.phase}")
                staged = Path(args.staged)
                if args.phase == "qualification":
                    plan = build_qualification_plan(
                        staged_source=staged,
                        authority_binary=Path(args.authority_binary) if args.authority_binary else None,
                        systemd_dir=systemd_dir,
                        descriptor_path=descriptor_path,
                    )
                elif args.phase == "cutover":
                    plan = build_cutover_plan(
                        staged_source=staged,
                        configured_routes=explicit_routes,
                        expected_policy_fingerprint=args.expected_policy_fingerprint,
                        systemd_dir=systemd_dir,
                    )
                elif args.phase == "upgrade":
                    rehearsal_data = (
                        json.loads(Path(args.rollback_rehearsal).read_text(encoding="utf-8"))
                        if args.rollback_rehearsal
                        else None
                    )
                    plan = build_upgrade_plan(
                        staged_source=staged,
                        configured_routes=explicit_routes,
                        active_release_id=args.active_release_id,
                        app_parent=app_parent,
                        descriptor_path=descriptor_path,
                        config_path=config_path,
                        systemd_dir=systemd_dir,
                        expected_policy_fingerprint=args.expected_policy_fingerprint,
                        rollback_rehearsal_receipt=rehearsal_data,
                    )
                else:
                    plan = build_cli_upgrade_plan(
                        staged_source=staged,
                        descriptor_path=descriptor_path,
                    )
            out_path = Path(args.output).resolve()
            out_path.parent.mkdir(parents=True, exist_ok=True)
            encoded = (json.dumps(plan, indent=2, sort_keys=True) + "\n").encode("utf-8")
            out_path.write_bytes(encoded)
            plan_sha = hashlib.sha256(encoded).hexdigest()
            print(f"plan written: {out_path}")
            print(f"phase: {plan['phase']}")
            if "release_id" in plan:
                print(f"release_id: {plan['release_id']}")
            print(f"plan_sha256: {plan_sha}")
            if plan.get("planning_only") is True:
                print("mode: planning_only (not executable via locus-deploy apply)")
            else:
                print(f"authorized command: sudo /usr/local/sbin/locus-deploy apply --plan {out_path} --expect-plan-sha256 {plan_sha}")
            return 0
    except Exception as exc:
        print(f"deploy_locus failed: {exc}", file=sys.stderr)
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
