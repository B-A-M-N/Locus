"""Bounded status projections shared by authenticated operator surfaces."""

from __future__ import annotations

import os
import math
import re
from collections.abc import Mapping
from typing import Any, Dict, Iterable

from gateway.runtime.feature_status import build_feature_status
from gateway.router.affinity import default_locality_store
from gateway.runtime.publication_results import publication_status_projection
from gateway.runtime.concurrency_mirror import get_mirror

from gateway.observability.health import operational_health_snapshot

_ENVIRONMENT_STATUS_FIELDS = (
    "environment", "provider_id", "provider_ids", "endpoint_id",
    "account", "model", "resolved_model", "models",
    "active_upstream", "queued", "max_concurrent_global",
    "max_concurrent_per_client", "max_concurrent_per_credential",
    "max_concurrent_per_model", "model_max_concurrent",
    "health_state", "availability_state", "draining", "shutting_down",
    "cooldown", "cooldown_remaining_seconds", "last_rejection_reason",
    "last_upstream_status", "last_attempt", "last_429_time",
    "consecutive_429s", "recent_429_count", "recent_5xx_count",
    "total_429s", "total_5xxs", "total_transport_errors",
    "recent_transport_error_count", "recent_5xx_models",
    "recent_5xx_unattributed_count", "upstream_failure_category",
    "circuit_state", "account_rate_limit", "model_rate_limits",
    "model_capacity", "client_totals", "active_by_client",
    "active_by_model", "active_by_priority", "queued_by_client",
    "queued_by_model", "shared_budget", "client_identity",
    "effective_max_concurrent", "effective_queue_wait_seconds",
    "rate_limit_scope_source", "request_log_source",
)

_ENVIRONMENT_MODEL_INVENTORY_CAP = 64

_ENVIRONMENT_MAP_CAPS = {
    "model_capacity": 64,
    "model_rate_limits": 64,
    "client_totals": 64,
    "active_by_client": 64,
    "active_by_model": 64,
    "active_by_priority": 64,
    "queued_by_client": 64,
    "queued_by_model": 64,
}

_STATUS_SETTING_NAMES = (
    "max_concurrent_global", "max_concurrent_per_client",
    "max_concurrent_per_credential",
    "max_concurrent_per_model", "model_max_concurrent",
    "max_queue_wait_seconds", "circuit_breaker_threshold",
    "max_retries_small", "max_retries_medium",
    "max_retries_large", "max_retries_very_large",
    "provider_limits", "client_permissions", "client_quotas",
    "priority_clients", "environment_providers", "routing_policy",
    "routing_mode", "client_key_max_age_seconds",
    "client_key_renew_before_seconds", "credential_rotation_policies",
    "declared_models", "declared_providers", "declared_accounts",
    "batch_enabled", "batch_execution_mode", "batch_max_job_size",
    "batch_max_active_jobs", "batch_scheduling_priority",
    "batch_budget_usd", "batch_retention_seconds",
    "batch_client_permissions", "batch_provider_permissions",
)

_CREDENTIAL_LIST_LIMIT = 128


def credential_status_projection(snapshot: Any) -> Dict[str, Any]:
    """Project managed-credential evidence onto a bounded secret-free view."""
    raw_rows = snapshot.get("credentials") if isinstance(snapshot, dict) else None
    if not isinstance(raw_rows, list):
        raise ValueError("managed credential status is unavailable")

    from gateway.credentials.store import (
        STATUS_ACTIVE, STATUS_EXPIRED, STATUS_INACTIVE,
        STATUS_QUARANTINED, STATUS_REVOKED,
    )
    valid_statuses = {
        STATUS_ACTIVE, STATUS_EXPIRED, STATUS_INACTIVE,
        STATUS_QUARANTINED, STATUS_REVOKED,
    }
    rows = []
    for row in raw_rows[:_CREDENTIAL_LIST_LIMIT]:
        if not isinstance(row, dict):
            continue

        def identifier(name: str) -> str:
            value = row.get(name)
            return value[:96] if isinstance(value, str) else ""

        version = row.get("version")
        if isinstance(version, bool) or not isinstance(version, (int, str)):
            version = None
        elif isinstance(version, str):
            version = version[:32]
        status = row.get("status")
        if status not in valid_statuses:
            status = "unknown"
        fingerprint = row.get("fingerprint")
        if (not isinstance(fingerprint, str)
                or not re.fullmatch(r"[0-9a-fA-F]{12,64}", fingerprint)):
            fingerprint = None
        numeric = {}
        for name in ("created_at", "expires_at"):
            value = row.get(name)
            numeric[name] = (
                float(value) if isinstance(value, (int, float))
                and not isinstance(value, bool) and math.isfinite(value)
                else None)
        inflight = row.get("inflight")
        if (isinstance(inflight, bool) or not isinstance(inflight, int)
                or inflight < 0):
            inflight = None
        expired_now = row.get("expired_now")
        if not isinstance(expired_now, bool):
            expired_now = None
        rows.append({
            "credential_id": identifier("credential_id"),
            "provider": identifier("provider"),
            "account": identifier("account"),
            "version": version,
            "status": status,
            **numeric,
            "expired_now": expired_now,
            "fingerprint": fingerprint.lower() if fingerprint else None,
            "inflight": inflight,
        })
    return {"available": True, "credentials": rows,
            "total": len(raw_rows),
            "truncated": len(raw_rows) > _CREDENTIAL_LIST_LIMIT}


def jsonable_control_value(value: Any) -> Any:
    """Recursively convert mappings and sequences to JSON-ready shapes."""
    if isinstance(value, Mapping):
        return {str(key): jsonable_control_value(item)
                for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [jsonable_control_value(item) for item in value]
    return value


def editable_settings_status(config: Any,
                             restart_required_fields: Iterable[str]) -> Dict[str, Any]:
    """Project the explicit, credential-free settings view for operator status."""
    restart_required = set(restart_required_fields)
    log_path = str(getattr(config, "log_file", "") or "").strip()
    return {
        "settings": {
            name: jsonable_control_value(getattr(config, name))
            for name in _STATUS_SETTING_NAMES
        },
        "setting_mutability": {
            name: ("restart_required" if name in restart_required
                   else "hot_reloadable")
            for name in _STATUS_SETTING_NAMES
        },
        "restart_required_settings": sorted(restart_required),
        "request_log_source": {
            "configured": bool(log_path),
            "path": os.path.abspath(os.path.expanduser(log_path))
            if log_path else "",
        },
    }


def bounded_environment_status(status: Any) -> Dict[str, Any]:
    """Project one controller's status onto the bounded route view.

    Top-level aggregates are emitted once by the status endpoint. Per-route
    maps are capped so the authenticated response stays bounded as the number
    of clients, models, or circuits grows.
    """
    if not isinstance(status, Mapping):
        return {}
    bounded = {
        name: jsonable_control_value(status[name])
        for name in _ENVIRONMENT_STATUS_FIELDS if name in status
    }
    for name, cap in _ENVIRONMENT_MAP_CAPS.items():
        value = bounded.get(name)
        if isinstance(value, Mapping) and len(value) > cap:
            kept = dict(list(value.items())[:cap])
            kept["__truncated__"] = len(value) - cap
            bounded[name] = kept
    models = bounded.get("models")
    if isinstance(models, (list, tuple, set)):
        # Bounded, string-only executable model inventory. Non-string
        # entries and over-cap tails are dropped, never fabricated.
        kept = [m for m in models if isinstance(m, str)][:_ENVIRONMENT_MODEL_INVENTORY_CAP]
        bounded["models"] = kept
    else:
        bounded.pop("models", None)
    return bounded


def shadow_comparison_status(mode: Any, mirror: Any = None,
                             qualification_baseline: Any = None
                             ) -> Dict[str, Any]:
    """Return bounded shadow evidence and optional window qualification.

    The mirror owns its counters and preview transport. This projection is
    diagnostic only: it never promotes Python admission readiness or treats
    an empty/unverified window as qualification success. Process-lifetime
    counters remain diagnostic; readiness requires explicit snapshots from
    the same mirror process before and after a qualification window.
    """
    execution_authority = "go" if str(mode or "") == "go" else "python"
    enabled = str(mode or "") == "shadow"
    snapshot = None
    qualification_window = None
    try:
        if mirror is None:
            mirror = get_mirror()
        enabled = enabled and bool(mirror.enabled)
        counts = dict(mirror.parity_summary()) if enabled else {}
        epoch = int(mirror.believed_epoch) if enabled else None
        revision = int(mirror.believed_policy_revision) if enabled else None
        if enabled and callable(getattr(mirror, "counter_snapshot", None)):
            snapshot = mirror.counter_snapshot()
            if (qualification_baseline is not None and callable(
                    getattr(mirror, "qualification_window", None))):
                qualification_window = mirror.qualification_window(
                    qualification_baseline)
    except Exception:
        enabled, counts, epoch, revision = False, {}, None, None
        snapshot, qualification_window = None, None
    if "diagnostic_records_evicted" not in counts:
        # Read status providers from the previous schema without confusing
        # ring eviction with observations lost before they were counted.
        counts["diagnostic_records_evicted"] = counts.get("dropped_records", 0)
    names = ("observed", "preview_responses", "transport_failures",
             "protocol_failures", "comparable", "matched", "mismatched",
             "unverified", "policy_skew", "state_incomparable",
             "observations_dropped", "diagnostic_records_evicted")
    comparison = {name: max(0, int(counts.get(name, 0) or 0))
                  for name in names}
    comparison["dropped_records"] = comparison["diagnostic_records_evicted"]
    return {
        "execution_authority": execution_authority,
        "shadow_enabled": enabled,
        "authority_epoch": epoch,
        "authority_policy_revision": revision,
        "counter_snapshot": snapshot,
        "qualification_window": qualification_window,
        # Transport integration and policy/occupancy parity are separate
        # claims. A successful preview RPC over incomparable state is useful
        # integration evidence, but it is not a parity result.
        "preview_integration_ready": bool(
            qualification_window
            and qualification_window.get("preview_integration_ready")),
        "decision_parity_ready": bool(
            qualification_window
            and qualification_window.get("decision_parity_ready")),
        # A process-lifetime tally is useful diagnostics, but qualification
        # is valid only for explicit before/after snapshots from one process.
        "qualification_ready": bool(
            qualification_window
            and qualification_window.get("decision_parity_ready")),
        "comparison": comparison,
    }


def accounting_status(generation: Any) -> Dict[str, Any]:
    """Project effective accounting posture from the serving generation."""
    try:
        service = getattr(generation, "accounting_service", None)
        if service is None:
            return {"available": False, "reason": "no accounting service"}
        guard = getattr(service, "guard", None)
        liabilities = []
        degraded = False
        if guard is not None:
            if hasattr(guard, "outstanding_liabilities"):
                liabilities = guard.outstanding_liabilities()
            degraded = getattr(guard, "degraded", False)
            if callable(degraded):
                degraded = degraded()
        return {
            "available": True,
            "accounting_mode": str(getattr(service, "accounting_mode", "") or ""),
            "budget_mode": str(getattr(service, "budget_mode", "") or ""),
            "price_version": str(getattr(service, "price_version", "") or ""),
            "degraded": bool(degraded),
            "durable_ledger_health": service.durability_health(),
            "unresolved_liabilities": {
                "count": len(liabilities),
                "items": liabilities,
            },
        }
    except Exception as exc:
        return {"available": False, "reason": type(exc).__name__}


def build_control_status(
    base_status: Dict[str, Any],
    *,
    active_config: Any,
    active_generation: Any,
    application: Any,
    admission_controllers: Any,
    server: Any,
    batch_service: Any,
    restart_required_fields: Iterable[str],
    health_service: Any,
    operational_views: Any,
    log_degraded: bool,
    deployment_receipt: Any,
    runtime: Any = None,
) -> Dict[str, Any]:
    """Compose the authenticated operator status read model.

    This is a projection over the passed live owners. It makes no policy
    decisions or mutations; source services still own their read APIs.
    """
    from gateway.batch.status import batch_policy_status
    from gateway.runtime.server import runtime_capacity_snapshot
    from gateway.security.identity import client_identity_snapshot

    status = dict(base_status)
    controllers = admission_controllers or {}
    status["client_identity"] = client_identity_snapshot(
        active_config, controllers)
    status["security"] = {
        "profile": str(getattr(
            active_config, "security_profile", "unknown") or "unknown"),
        "client_identity_mode": str(getattr(
            active_config, "client_identity_mode", "unknown") or "unknown"),
        "legacy_credential_passthrough": bool(getattr(
            active_config, "allow_legacy_credential_passthrough", False)),
    }
    status.update(editable_settings_status(
        active_config, restart_required_fields))
    if runtime is not None:
        publication_failure = getattr(runtime, "publication_failure", None)
        publication_effects = getattr(runtime, "publication_effects", None)
        # Production Runtime exposes typed tuple snapshots. Do not serialize
        # arbitrary compatibility/test mirrors as if they proved a clean
        # publication state.
        if (isinstance(publication_failure, tuple)
                and isinstance(publication_effects, tuple)):
            runtime_generation = getattr(
                getattr(runtime, "generation", None), "generation", 0)
            status["runtime_publication"] = publication_status_projection(
                runtime_generation, publication_failure, publication_effects)
    status["batch_policy"] = batch_policy_status(
        active_config, active_generation, batch_service)
    status["feature_status"] = build_feature_status(
        active_config=active_config,
        active_generation=active_generation,
        batch_policy=status["batch_policy"],
        qualification_evidence=status.get("qualification_evidence"),
    )
    status["provider_ids"] = sorted({
        str(getattr(controller, "shared_provider_id",
                    getattr(controller, "_provider_id", "")))
        for controller in controllers.values()
        if getattr(controller, "shared_provider_id",
                   getattr(controller, "_provider_id", ""))
    })
    # The pinned generation object owns the authoritative serving
    # generation; config alone may lag it (LOC-R35 finding 06).
    gen_obj = getattr(active_generation, "generation", None)
    status["generation"] = (
        int(gen_obj)
        if isinstance(gen_obj, int) and not isinstance(gen_obj, bool)
        else int(getattr(active_config, "generation", 0) or 0)
    )
    route_environments = sorted(
        {str(getattr(active_config, "provider_id", ""))}
        | set((getattr(active_config, "upstreams", {}) or {}).keys()))
    status["route_environments"] = route_environments
    from gateway.credentials import route_state
    status["disabled_routes"] = route_state.disabled_snapshot()
    status["route_policies"] = {
        name: route_state.route_status(name) for name in route_environments
    }
    status["telemetry_logging_degraded"] = bool(log_degraded)
    try:
        status["cache_intelligence"] = default_locality_store().metrics_snapshot()
    except Exception:
        status["cache_intelligence"] = {"available": False}
    try:
        from gateway.providers.connection_pool import _DIRECT_CONNECTION_POOL
        status["upstream_connection_pool"] = _DIRECT_CONNECTION_POOL.stats()
    except Exception:
        status["upstream_connection_pool"] = {"available": False}
    try:
        serving_runtime = getattr(application, "runtime", None)
        serving_generation = getattr(serving_runtime, "generation", None)
        if serving_generation is None:
            status["upstream_transport_policy"] = {"available": False}
        else:
            tp_proj = {
                "connection_reuse_enabled_globally": bool(getattr(
                    serving_generation,
                    "transport_allow_connection_reuse", False)),
                "connection_reuse_providers": list(getattr(
                    serving_generation,
                    "transport_connection_reuse_providers", ()) or ()),
            }
            if hasattr(serving_generation, "transport_backend"):
                tp_proj["backend"] = str(getattr(
                    serving_generation, "transport_backend", "python") or "python")
            status["upstream_transport_policy"] = tp_proj
    except Exception:
        status["upstream_transport_policy"] = {"available": False}
    if deployment_receipt:
        status["deployment"] = dict(deployment_receipt)
    status["accounting"] = accounting_status(active_generation)
    environments: Dict[str, Any] = {}
    for name, controller in controllers.items():
        try:
            environments[name] = bounded_environment_status(
                controller.get_status())
        except Exception:
            continue
    if not environments:
        # LOC-R35-008: with no environment snapshot, do NOT insert the whole
        # status into its own environments map (circular reference breaks
        # JSON encoding). Project an empty map with an explicit availability
        # marker instead.
        status["environments_availability"] = "unavailable_no_controllers"
        status["environments"] = {}
    else:
        status["environments"] = environments
    status["runtime_capacity"] = runtime_capacity_snapshot(
        server, controllers)
    status["operational_health"] = operational_health_snapshot(
        health_service, controllers)
    status["provider_readiness"] = status["operational_health"]["readiness"]
    if operational_views is not None:
        try:
            status["operational_views"] = operational_views.snapshot()
        except Exception:
            status["operational_views"] = {"error": "views_unavailable"}
    return status
