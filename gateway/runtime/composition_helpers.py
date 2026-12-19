"""Controller construction owned by the runtime composition root."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Dict, Mapping

from gateway.admission import AdmissionController
from gateway.config import (
    RouteContext,
    _validate_environment_config,
    environment_overrides,
    resolve_environments,
)


def build_controllers_for_config(config: Any) -> Dict[str, AdmissionController]:
    """One controller per environment, each with its effective config."""
    controllers: Dict[str, AdmissionController] = {}
    for name, upstream in resolve_environments(config).items():
        route = RouteContext(
            environment=name, upstream_root=upstream, forwarded_path="/"
        )
        overrides = environment_overrides(name, config)
        environment_config = replace(config, **overrides) if overrides else config
        _validate_environment_config(environment_config, name)
        controller = AdmissionController(environment_config, route=route)
        # Environment names are route aliases, not provider identities.
        # Shared budgets and provider ceilings must combine aliases such as
        # production/staging or Jev/OpenRouter when they use one provider.
        controller.shared_provider_id = (
            config.environment_providers.get(name, config.provider_id) or name)
        controller.account = name
        controllers[name] = controller
    return controllers


def shared_admission_policy_config(config: Any) -> Any:
    """Return the canonical compiler's effective config for Python admission."""
    from gateway.physical_capacity_policy import compile_physical_capacity_policy

    return compile_physical_capacity_policy(config).config


EFFECTIVE_CONFIG_MANIFEST_VERSION = 1

#: Declared-table keys whose values are secret references or secret
#: material and must never appear in a fingerprint manifest. Matching is
#: case-insensitive; ``credential_id`` is intentionally NOT listed — it is
#: a nonsecret reference the release receipt is required to capture.
_SECRET_DECLARATION_KEYS = frozenset({
    "secret",
    "api_key",
    "apikey",
    "token",
    "password",
    "passwd",
    "private_key",
    "client_secret",
    "access_token",
    "refresh_token",
})


def _scrub_declared(value: Any) -> Any:
    """Recursively copy declared-table data minus secret material.

    Every Mapping is handled, not just ``dict``: the installed configuration
    is deeply frozen, so a nested table such as ``client_quotas`` arrives as
    a ``MappingProxyType`` -- a Mapping that is NOT a dict. Copying only
    ``dict`` would leave those proxies in the manifest, and the startup
    receipt would fail to serialize them.
    """
    if isinstance(value, Mapping):
        scrubbed = {}
        for key, item in value.items():
            lowered = str(key).lower()
            if ("secret" in lowered or "token" in lowered
                    or "passwd" in lowered or lowered in _SECRET_DECLARATION_KEYS):
                scrubbed[str(key)] = "[redacted]"
            else:
                scrubbed[str(key)] = _scrub_declared(item)
        return scrubbed
    if isinstance(value, (list, tuple)):
        return [_scrub_declared(item) for item in value]
    return value


def effective_config_manifest(config: Any,
                              controllers: Dict[str, AdmissionController]
                              ) -> Dict[str, Any]:
    """Canonical nonsecret effective-configuration manifest (P1-11).

    The deployment receipt's ``config_fingerprint`` used to cover only
    admission limits, so two deployments with identical limits but
    different routing, identity, security, retry, or transport settings
    reported the same fingerprint. This manifest captures every
    nonsecret effective setting that distinguishes one deployment from
    another: listener, routes, admission, identity/security policy,
    governor/circuit/retry tuning, transport budgets, and declared
    provider/account/model bindings (credential references only — raw
    secrets are scrubbed and gateway credentials never appear).
    """
    return {
        "manifest_version": EFFECTIVE_CONFIG_MANIFEST_VERSION,
        "listener": {
            "port": getattr(config, "port", None),
            "bind": getattr(config, "bind", None),
        },
        "routes": {
            "routing_mode": getattr(config, "routing_mode", "provider_routes"),
            "provider_id": getattr(config, "provider_id", None),
            "upstream": getattr(config, "upstream", None),
            "upstreams": dict(getattr(config, "upstreams", {})),
            "environment_providers": dict(
                getattr(config, "environment_providers", {})),
            "declared_providers": _scrub_declared(
                list(getattr(config, "declared_providers", ()))),
            "declared_accounts": _scrub_declared(
                list(getattr(config, "declared_accounts", ()))),
            "declared_models": _scrub_declared(
                list(getattr(config, "declared_models", ()))),
        },
        "admission": {
            "max_concurrent_global": getattr(
                config, "max_concurrent_global", None),
            "max_concurrent_per_client": getattr(
                config, "max_concurrent_per_client", None),
            "max_concurrent_per_credential": getattr(
                config, "max_concurrent_per_credential", None),
            "max_concurrent_per_model": getattr(
                config, "max_concurrent_per_model", None),
            "model_max_concurrent": getattr(
                config, "model_max_concurrent", None),
            "degraded_max_concurrent": getattr(
                config, "degraded_max_concurrent", None),
            "cooldown_max_concurrent": getattr(
                config, "cooldown_max_concurrent", None),
            "max_queue_size": getattr(config, "max_queue_size", None),
            "max_queue_wait_seconds": getattr(
                config, "max_queue_wait_seconds", None),
            "max_queued_per_client": getattr(
                config, "max_queued_per_client", None),
            "provider_limits": dict(getattr(config, "provider_limits", {})),
            "client_quotas": _scrub_declared(
                dict(getattr(config, "client_quotas", {}))),
            "credential_rotation_policies": _scrub_declared(
                dict(getattr(config, "credential_rotation_policies", {}))),
            "installed_scopes": admission_policy_snapshot(controllers),
        },
        "identity_security": {
            "client_identity_mode": getattr(
                config, "client_identity_mode", None),
            "priority_clients": list(getattr(config, "priority_clients", ())),
            "client_permissions": _scrub_declared(
                dict(getattr(config, "client_permissions", {}))),
            "allow_legacy_credential_passthrough": getattr(
                config, "allow_legacy_credential_passthrough", None),
            "status_auth_configured": bool(
                getattr(config, "status_api_key", "")),
            "max_client_history": getattr(config, "max_client_history", None),
            "fuse_enabled": getattr(config, "fuse_enabled", None),
        },
        "governor_circuit_retry": {
            "cooldown_base_seconds": getattr(
                config, "cooldown_base_seconds", None),
            "cooldown_max_seconds": getattr(
                config, "cooldown_max_seconds", None),
            "cooldown_multiplier": getattr(
                config, "cooldown_multiplier", None),
            "cooldown_jitter": getattr(config, "cooldown_jitter", None),
            "rate_limit_streak_reset_seconds": getattr(
                config, "rate_limit_streak_reset_seconds", None),
            "circuit_breaker_threshold": getattr(
                config, "circuit_breaker_threshold", None),
            "circuit_breaker_window_seconds": getattr(
                config, "circuit_breaker_window_seconds", None),
            "long_failure_window_seconds": getattr(
                config, "long_failure_window_seconds", None),
            "long_failure_threshold": getattr(
                config, "long_failure_threshold", None),
            "circuit_breaker_recovery_seconds": getattr(
                config, "circuit_breaker_recovery_seconds", None),
            "circuit_breaker_max_recovery_seconds": getattr(
                config, "circuit_breaker_max_recovery_seconds", None),
            "circuit_breaker_probe_max": getattr(
                config, "circuit_breaker_probe_max", None),
            "circuit_breaker_max_open_cycles": getattr(
                config, "circuit_breaker_max_open_cycles", None),
            "adaptive_probe_concurrency": getattr(
                config, "adaptive_probe_concurrency", None),
            "adaptive_recovery_step": getattr(
                config, "adaptive_recovery_step", None),
            "adaptive_recovery_interval_seconds": getattr(
                config, "adaptive_recovery_interval_seconds", None),
            "latency_baseline_window": getattr(
                config, "latency_baseline_window", None),
            "latency_baseline_min_samples": getattr(
                config, "latency_baseline_min_samples", None),
            "latency_contraction_ratio": getattr(
                config, "latency_contraction_ratio", None),
            "latency_contraction_ratio_by_model": dict(
                getattr(config, "latency_contraction_ratio_by_model", {})
                or {}),
            "latency_contraction_hold_seconds": getattr(
                config, "latency_contraction_hold_seconds", None),
            "environment_degradation_min_models": getattr(
                config, "environment_degradation_min_models", None),
        },
        "transport": {
            "upstream_timeout": getattr(config, "upstream_timeout", None),
            "connect_timeout": getattr(config, "connect_timeout", None),
            "response_header_timeout": getattr(
                config, "response_header_timeout", None),
            "first_byte_timeout": getattr(config, "first_byte_timeout", None),
            "read_idle_timeout": getattr(config, "read_idle_timeout", None),
            "stream_overall_timeout": getattr(
                config, "stream_overall_timeout", None),
            "client_timeout": getattr(config, "client_timeout", None),
            "request_header_timeout": getattr(
                config, "request_header_timeout", None),
            "request_body_timeout": getattr(
                config, "request_body_timeout", None),
            "downstream_write_timeout": getattr(
                config, "downstream_write_timeout", None),
            "max_inbound_connections": getattr(
                config, "max_inbound_connections", None),
            "max_body_size": getattr(config, "max_body_size", None),
            "sse_read_size": getattr(config, "sse_read_size", None),
            "max_sse_event_size": getattr(config, "max_sse_event_size", None),
            "max_usage_json_bytes": getattr(
                config, "max_usage_json_bytes", None),
            "default_max_output_tokens": getattr(
                config, "default_max_output_tokens", None),
        },
    }


def fingerprint_manifest(manifest: Dict[str, Any]) -> str:
    """Deterministic sha256 over the canonical manifest JSON."""
    import hashlib
    import json

    try:
        canonical = json.dumps(manifest, sort_keys=True, default=str)
    except Exception:
        canonical = repr(sorted(str(manifest)))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def admission_policy_snapshot(controllers: Dict[str, AdmissionController]) -> dict:
    """Serialize installed route/provider/account quota scopes.

    Configured provider values and the cap actually installed in the shared
    budget are deliberately separate: multi-provider fairness may tighten the
    latter below the former. No credential values or credential identifiers
    are included.
    """
    result = {}
    for name, controller in controllers.items():
        config = controller.config
        budget = controller.shared_budget
        provider = (getattr(controller, "shared_provider_id", "")
                    or getattr(controller, "_provider_id", ""))
        account = getattr(controller, "account", name)
        raw_provider_limits = dict(getattr(config, "provider_limits", {}) or {})
        applicable_provider_limits = {
            key: value for key, value in raw_provider_limits.items()
            if key.casefold() in {provider.casefold(), name.casefold()}
        }
        from gateway.physical_capacity_policy import account_capacity_limit
        configured_account_limit = account_capacity_limit(
            config, provider, account)
        result[name] = {
            "provider_identity": provider,
            "account_identity": account,
            "environment_global": controller.config.max_concurrent_global,
            "environment_client": controller.config.max_concurrent_per_client,
            "environment_credential": getattr(
                controller.config, "max_concurrent_per_credential", None),
            "model_initial": controller.config.max_concurrent_per_model,
            "model_ceiling": controller.config.model_max_concurrent,
            "configured_provider_limits": applicable_provider_limits,
            "effective_provider_limit": (
                budget.provider_capacity(provider)["effective_limit"]
                if budget is not None else None),
            "provider_limit_enforced": bool(
                budget is not None
                and budget.effective_provider_limit(provider) > 0),
            "configured_account_limit": configured_account_limit,
            "effective_account_limit": (
                budget.effective_account_limit(account, provider)
                if budget is not None else None),
            "client_quotas": _scrub_declared(
                getattr(config, "client_quotas", {}) or {}),
            "shared_global": (budget.config.max_concurrent_global
                              if budget is not None else None),
            "shared_client": (budget.config.max_concurrent_per_client
                              if budget is not None else None),
            "shared_credential": (getattr(
                budget.config,
                "max_concurrent_per_credential", None)
                if budget is not None else None),
        }
    return result
