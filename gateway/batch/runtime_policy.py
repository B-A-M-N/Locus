"""Canonical projection from gateway config to batch runtime settings."""

from __future__ import annotations

from typing import Any, Dict


def _strict_int(value: Any, name: str) -> int:
    """Reject bool/string/float coercion for integer batch limits."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"batch config {name!r} must be an int, got {value!r}")
    return value


def _strict_float(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"batch config {name!r} must be a number, got {value!r}")
    return float(value)


def batch_runtime_policy(config: Any) -> Dict[str, Any]:
    """Normalize the active config into the shared batch runtime contract."""
    def get(name: str, default: Any) -> Any:
        return getattr(config, name, default) if config is not None else default

    return {
        "enabled": bool(get("batch_enabled", False)),
        "mode": str(get("batch_execution_mode", "provider_default")),
        "max_job_size": _strict_int(get("batch_max_job_size", 1000), "batch_max_job_size"),
        "max_active_jobs": _strict_int(get("batch_max_active_jobs", 4), "batch_max_active_jobs"),
        "scheduling_priority": _strict_int(get("batch_scheduling_priority", 2), "batch_scheduling_priority"),
        "budget_usd": _strict_float(get("batch_budget_usd", 0.0), "batch_budget_usd"),
        "retention_seconds": _strict_float(get("batch_retention_seconds", 0.0), "batch_retention_seconds"),
        "client_permissions": dict(get("batch_client_permissions", {}) or {}),
        "provider_permissions": dict(get("batch_provider_permissions", {}) or {}),
        "native_providers": tuple(get("batch_native_providers", ()) or ()),
        "max_total_payload_bytes": _strict_int(
            get("batch_max_total_payload_bytes", 16 * 1024 * 1024),
            "batch_max_total_payload_bytes"),
        "staging_retention_seconds": _strict_float(
            get("batch_staging_retention_seconds", 86400.0),
            "batch_staging_retention_seconds"),
        "foreground_headroom_enabled": bool(
            get("batch_foreground_headroom_enabled", False)),
        "foreground_headroom_reserve": _strict_int(
            get("batch_foreground_headroom_reserve", 1),
            "batch_foreground_headroom_reserve"),
        "provider_profiles": dict(get("batch_provider_profiles", {}) or {}),
        "supervisor_max_concurrent_polls": _strict_int(
            get("batch_supervisor_max_concurrent_polls", 10),
            "batch_supervisor_max_concurrent_polls"),
        "supervisor_base_backoff": _strict_float(
            get("batch_supervisor_base_backoff_seconds", 1.0),
            "batch_supervisor_base_backoff_seconds"),
        "supervisor_max_backoff": _strict_float(
            get("batch_supervisor_max_backoff_seconds", 60.0),
            "batch_supervisor_max_backoff_seconds"),
        "supervisor_scan_interval_seconds": _strict_float(
            get("batch_supervisor_scan_interval_seconds", 5.0),
            "batch_supervisor_scan_interval_seconds"),
    }
