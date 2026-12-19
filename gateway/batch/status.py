"""Read-only operator status projection for batch policy and activity."""
from __future__ import annotations

from typing import Any, Dict


def batch_policy_status(config: Any, generation: Any, service: Any) -> Dict[str, Any]:
    """Project effective batch policy and current activity for operator status.

    Configuration and the pinned generation determine policy/capability facts;
    the existing batch service remains the owner of job and queue state.
    """
    from gateway.providers.capabilities import native_batch_mode
    from gateway.router.adapter_selection import select_adapter_for_target
    from gateway.providers.types import FEATURE_NATIVE_BATCH

    per_provider: Dict[str, Any] = {}
    if getattr(config, "batch_enabled", False):
        environments = {
            str(env): str(prov) for env, prov in
            (getattr(config, "environment_providers", {}) or {}).items()}
        provider_ids = {str(getattr(config, "provider_id", ""))}
        provider_ids.update(environments.values())
        # Use the shared selector against this exact generation: the status
        # reports the adapter this deployment would bind for each target.
        for provider in sorted(item for item in provider_ids if item):
            environment = next(
                (env for env, prov in environments.items()
                 if prov == provider), "")
            try:
                adapter = select_adapter_for_target(
                    generation, provider, environment)
                caps = adapter.capabilities() if adapter is not None else None
                if caps is None:
                    raise LookupError("no bound adapter")
                per_provider[provider] = {
                    "native_batch": bool(caps.has_feature(FEATURE_NATIVE_BATCH)),
                    "mode": native_batch_mode(caps),
                }
            except Exception:
                per_provider[provider] = {
                    "native_batch": False, "mode": "gateway_managed"}

    active_jobs = None
    queue_depth = None
    if service is not None and getattr(service, "store", None) is not None:
        try:
            active_jobs = service.active_job_count()
            from gateway.batch.job import BatchJobState
            queue_depth = service.store.count_jobs_in_states(
                [BatchJobState.QUEUED, BatchJobState.PENDING])
        except Exception:
            # An unavailable batch store is UNKNOWN, not zero (LOC-R35-008):
            # zero would understate in-flight work.
            active_jobs = None
            queue_depth = None

    profiles = {}
    for provider, profile in (
            getattr(config, "batch_provider_profiles", {}) or {}).items():
        profiles[provider] = {
            "max_active_jobs": profile.max_active_jobs,
            "max_background_inflight": profile.max_background_inflight,
            "foreground_reserve": profile.foreground_reserve,
            "max_requests_per_batch": profile.max_requests_per_batch,
            "max_payload_bytes": profile.max_payload_bytes,
        }

    return {
        "enabled": bool(getattr(config, "batch_enabled", False)),
        "active_jobs": active_jobs,
        "queue_depth": queue_depth,
        "enforcement": {
            "batch_enabled": "local",
            "batch_execution_mode": "local",
            "batch_max_job_size": "local",
            "batch_max_active_jobs": "local",
            "batch_scheduling_priority": "local",
            "batch_budget_usd": "local",
            "batch_retention_seconds": "local",
            "batch_client_permissions": "local",
            "batch_provider_permissions": "local",
        },
        "provider_modes": per_provider,
        "provider_profiles": profiles,
        "supervisor": {
            "max_concurrent_polls": getattr(
                config, "batch_supervisor_max_concurrent_polls", 10),
            "base_backoff_seconds": getattr(
                config, "batch_supervisor_base_backoff_seconds", 1.0),
            "max_backoff_seconds": getattr(
                config, "batch_supervisor_max_backoff_seconds", 60.0),
            "scan_interval_seconds": getattr(
                config, "batch_supervisor_scan_interval_seconds", 5.0),
        },
    }
