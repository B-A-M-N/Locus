"""Dashboard settings and policy validation/proxy orchestration."""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Callable, Dict


_RELOADABLE_SETTINGS = {
    "max_concurrent_per_client",
    "max_concurrent_per_credential",
    "max_concurrent_per_model", "model_max_concurrent",
    "max_queue_wait_seconds", "circuit_breaker_threshold",
    "max_retries_small", "max_retries_medium",
    "max_retries_large", "max_retries_very_large", "provider_limits",
    "client_permissions", "client_quotas", "priority_clients",
    "client_key_max_age_seconds", "client_key_renew_before_seconds",
    "credential_rotation_policies",
    "environment_providers", "routing_policy", "routing_mode", "declared_models",
    "declared_providers", "declared_accounts",
    "batch_enabled", "batch_execution_mode",
    "batch_max_job_size", "batch_max_active_jobs",
    "batch_scheduling_priority", "batch_budget_usd",
    "batch_retention_seconds", "batch_native_providers",
    "batch_max_total_payload_bytes", "batch_staging_retention_seconds",
    "batch_foreground_headroom_enabled", "batch_foreground_headroom_reserve",
    "batch_client_permissions", "batch_provider_permissions",
}


def _valid_provider_limits(value: Any) -> bool:
    if not isinstance(value, dict) or len(value) > 64:
        return False
    for name, limit in value.items():
        if (not isinstance(name, str)
                or not name
                or len(name) > 96
                or not all(ch in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-"
                           for ch in name)
                or isinstance(limit, bool)
                or not isinstance(limit, int)
                or not 0 <= limit <= 512):
            return False
    return True


@dataclass(frozen=True)
class DashboardSettingsResponse:
    status: int
    body: bytes
    content_type: str = "application/json; charset=utf-8"


class DashboardSettingsController:
    """Own settings/policy mutation validation after handler boundary gates."""

    def __init__(self, *, proxy: Callable, audit: Callable,
                 actor: str) -> None:
        self._proxy = proxy
        self._audit = audit
        self._actor = actor

    def post(self, path: str, data: Dict[str, Any]):
        if path not in ("/api/settings", "/api/policies"):
            return None
        if set(data) - {"config", "expected_generation"}:
            raise ValueError("invalid policy request")
        generation = data.get("expected_generation")
        if (isinstance(generation, bool) or not isinstance(generation, int)
                or generation < 0):
            raise ValueError("expected_generation must be a non-negative integer")
        config = data.get("config", {})
        if not isinstance(config, dict) or set(config) - _RELOADABLE_SETTINGS:
            raise ValueError("unsupported setting")
        if not config:
            raise ValueError("choose at least one setting")
        if ("provider_limits" in config
                and not _valid_provider_limits(config["provider_limits"])):
            raise ValueError(
                "provider limits must map provider names to integers from 0 to 512")

        # The browser sends only edited provider keys. Rebuild the replacement
        # map from the authenticated active generation, then let the gateway
        # enforce the generation precondition again at publication time.
        if "provider_limits" in config:
            status_code, status_body = self._proxy(
                "GET", "/__locus_gateway_status")
            try:
                active = json.loads(status_body) if status_code == 200 else {}
            except (ValueError, TypeError):
                active = {}
            settings = active.get("settings") if isinstance(active, dict) else None
            current = settings.get("provider_limits") if isinstance(settings, dict) else None
            if active.get("generation") != generation or not isinstance(current, dict):
                body = json.dumps({
                    "error": {
                        "code": "generation_conflict",
                        "message": "Active policy changed or provider limits are unavailable. Refresh before applying edits.",
                        "status": 409,
                    }}, separators=(",", ":")).encode()
                return DashboardSettingsResponse(409, body)
            config["provider_limits"] = {
                **current, **config["provider_limits"]}

        payload = json.dumps(data, separators=(",", ":")).encode()
        status, body = self._proxy(
            "POST", "/__locus_gateway_reload", payload)
        self._audit(
            "settings_change", actor=self._actor,
            outcome="success" if status < 400 else "failure",
            target=",".join(sorted(config))[:96])
        return DashboardSettingsResponse(status, body)
