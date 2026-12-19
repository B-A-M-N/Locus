"""Whole-configuration invariants and validation errors."""
from __future__ import annotations

import ipaddress
import math
import os
import re
from pathlib import Path
from dataclasses import fields, replace
from collections.abc import Mapping
from typing import Any, Dict, List
from urllib.parse import urlsplit

from gateway.routing import endpoint_id_from_url, validate_route_identities
from gateway.environment import gateway_env
from gateway.config_clients import (
    ClientCredential, INTEGER_QUOTA_KEYS, KNOWN_QUOTA_KEYS, _is_known_permission,
    _permission_token_error, _valid_client_name,
)
from gateway.config_routes import (
    environment_overrides,
    resolve_environments,
    validate_environment_namespaces,
)
from gateway.credentials.rotation_policy import RotationPolicy
from gateway.credentials.providers import build_provider_credential_registry
from gateway.security.secrets import validate_credential_secret
from gateway.security.source_attribution import parse_trusted_proxy_cidrs
from gateway.deployment.service_profile import validate_service_profile


def validate_gateway_config(config: GatewayConfig) -> str:
    """Validate the single configured route before opening the listener."""
    for item in fields(config):
        value = getattr(config, item.name)
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"{item.name} must be finite")
    if not (1 <= config.port <= 65535):
        raise ValueError("gateway port must be between 1 and 65535")
    if config.bind not in {"127.0.0.1", "::1", "localhost"}:
        raise ValueError("non-loopback gateway binding requires an explicitly authenticated deployment")
    if config.deployment_profile not in {"local", "service"}:
        raise ValueError("LOCUS_DEPLOYMENT_PROFILE must be 'local' or 'service'")
    if not config.provider_id.strip():
        raise ValueError("LOCUS_PROVIDER_ID must be nonempty")
    if config.client_identity_mode not in {"cooperative", "authenticated"}:
        raise ValueError(
            "LOCUS_CLIENT_IDENTITY_MODE must be 'cooperative' or 'authenticated'"
        )
    if config.client_key_mode not in {
            "unified", "provider_isolated", "hybrid"}:
        raise ValueError(
            "LOCUS_CLIENT_KEY_MODE must be 'unified', "
            "'provider_isolated', or 'hybrid'")
    if config.security_profile not in {"compatibility", "hardened"}:
        raise ValueError(
            "LOCUS_SECURITY_PROFILE must be 'compatibility' or 'hardened'")
    if config.client_identity_mode == "authenticated" \
            and not config.client_credentials and not config.client_key_store_path:
        raise ValueError(
            "authenticated identity mode requires LOCUS_CLIENT_CREDENTIALS "
            "or LOCUS_CLIENT_KEY_STORE"
        )
    if config.client_key_store_path:
        if not isinstance(config.client_key_store_path, str):
            raise ValueError("LOCUS_CLIENT_KEY_STORE must be a filesystem path")
        if not config.production_environments:
            raise ValueError(
                "LOCUS_PRODUCTION_ENVIRONMENTS is required when "
                "LOCUS_CLIENT_KEY_STORE is configured")
        if not isinstance(config.production_environments, (tuple, list)) \
                or any(not isinstance(name, str) or not name
                       for name in config.production_environments):
            raise ValueError(
                "LOCUS_PRODUCTION_ENVIRONMENTS must be a list of route names")
        if not Path(config.client_key_store_path).expanduser().is_absolute():
            raise ValueError("LOCUS_CLIENT_KEY_STORE must be an absolute path")
        if len(set(config.production_environments)) != len(config.production_environments):
            raise ValueError("LOCUS_PRODUCTION_ENVIRONMENTS contains duplicates")
        unknown_production = sorted(
            set(config.production_environments) - set(resolve_environments(config)))
        if unknown_production:
            raise ValueError(
                "LOCUS_PRODUCTION_ENVIRONMENTS contains unknown routes: "
                + ", ".join(unknown_production))
        if any(name.lower() == "staging"
               for name in config.production_environments):
            raise ValueError(
                "staging cannot be included in LOCUS_PRODUCTION_ENVIRONMENTS")
        unauthenticated = sorted(
            name for name in resolve_environments(config)
            if getattr(replace(config, **environment_overrides(name, config)),
                       "client_identity_mode", "cooperative") != "authenticated")
        if unauthenticated:
            raise ValueError(
                "LOCUS_CLIENT_KEY_STORE requires authenticated client identity "
                "on every route (" + ", ".join(unauthenticated) + ")")
    if config.security_profile == "hardened":
        if config.client_identity_mode != "authenticated":
            raise ValueError(
                "hardened security profile requires "
                "LOCUS_CLIENT_IDENTITY_MODE=authenticated")
        if not config.client_credentials and not config.client_key_store_path:
            raise ValueError(
                "hardened security profile requires configured client credentials "
                "or LOCUS_CLIENT_KEY_STORE")
        unauthenticated = sorted(
            name for name in resolve_environments(config)
            if getattr(replace(config, **environment_overrides(name, config)),
                       "client_identity_mode", "cooperative") != "authenticated")
        if unauthenticated:
            raise ValueError(
                "hardened security profile requires authenticated client "
                "identity on every route (" + ", ".join(unauthenticated) + ")")
        if config.allow_legacy_credential_passthrough:
            raise ValueError(
                "hardened security profile forbids legacy client-credential passthrough")
        for credential in config.client_credentials:
            grants = set(config.client_permissions.get(credential.name, ()))
            missing = []
            if "traffic:use" not in grants and "*" not in grants:
                missing.append("traffic:use")
            for prefix in ("provider:", "account:", "model:"):
                scoped = {item for item in grants if item.startswith(prefix)}
                if not scoped or prefix + "*" in scoped:
                    missing.append(prefix[:-1])
            if "*" in grants:
                missing.append("no wildcard grant")
            if missing:
                raise ValueError(
                    "hardened security profile requires explicit traffic and "
                    "provider/account/model grants for client "
                    f"{credential.name!r}; missing or broad: "
                    + ", ".join(missing))
    # Every credential must carry a valid client name, and no two credentials
    # may claim the same name: the name IS the identity the credential
    # resolves to, so a duplicate makes one identity unreachable and
    # ambiguous, and an invalid name would become a caller-controlled
    # identity string.
    credential_names: set = set()
    secret_owners: Dict[str, str] = {}
    for credential in config.client_credentials or ():
        if not isinstance(credential, ClientCredential):
            raise ValueError("client credentials must be ClientCredential entries")
        if not credential.name or not _valid_client_name(credential.name):
            raise ValueError(f"invalid client name {credential.name!r}")
        if credential.name in credential_names:
            raise ValueError(
                f"duplicate client credential name {credential.name!r}"
            )
        credential_names.add(credential.name)
        # A REAL credential secret must meet the minimum length from the
        # short-credential compatibility policy documented on
        # `gateway.security.secrets.MIN_REDACTABLE_SECRET_LENGTH`: shorter
        # unmarked values cannot be protected by value-based redaction, so
        # they fail closed here. Short values explicitly marked as
        # test/placeholder (a TEST_CREDENTIAL_SECRET_PREFIXES prefix) pass
        # for offline tests and local bring-up.
        try:
            validate_credential_secret(
                credential.secret, field=f"client {credential.name!r}"
            )
        except ValueError as exc:
            raise ValueError(str(exc)) from None
        # A credential SECRET is owned by exactly one client identity. Two
        # clients sharing one secret would let the second client present the
        # credential of the first client and launder that identity, so the
        # same secret claimed by two owners is a validation failure.
        owner = secret_owners.get(credential.secret)
        if owner is not None:
            raise ValueError(
                f"credential secret for client {credential.name!r} is already "
                f"owned by client {owner!r} (duplicate credential ownership)"
            )
        secret_owners[credential.secret] = credential.name
    if any(name not in credential_names for name in config.priority_clients):
        raise ValueError("LOCUS_PRIORITY_CLIENTS must name configured client credentials")
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}", name)
           for name in config.priority_clients):
        raise ValueError("LOCUS_PRIORITY_CLIENTS contains an invalid client name")
    for grant_name in config.client_permissions:
        if not grant_name or not _valid_client_name(grant_name):
            raise ValueError(f"invalid client name {grant_name!r}")
        for token in config.client_permissions[grant_name]:
            if not _is_known_permission(token):
                raise ValueError(_permission_token_error(token))
    for quota_name in config.client_quotas:
        if not quota_name or not _valid_client_name(quota_name):
            raise ValueError(f"invalid client name {quota_name!r}")
        # An unknown quota key would silently grant nothing, and a negative
        # limit would silently invert a limit the operator believed was
        # active. Both fail closed here, in EVERY identity mode.
        grant = config.client_quotas[quota_name] or {}
        if not isinstance(grant, Mapping):
            raise ValueError(
                f"quota grant for client {quota_name!r} must be a mapping")
        for quota_key, quota_value in grant.items():
            if quota_key not in KNOWN_QUOTA_KEYS:
                raise ValueError(f"unknown quota key {quota_key!r}")
            if isinstance(quota_value, bool) or not isinstance(
                quota_value, (int, float)
            ):
                raise ValueError(f"quota {quota_key!r} value must be a number")
            if quota_key in INTEGER_QUOTA_KEYS and (
                    not isinstance(quota_value, int)):
                raise ValueError(f"quota {quota_key!r} value must be an integer")
            if not math.isfinite(float(quota_value)):
                raise ValueError(f"quota {quota_key!r} value must be finite")
            if quota_value < 0:
                raise ValueError(f"quota {quota_key!r} must not be negative")
        if (float(grant.get("max_input_tokens_per_request", 0) or 0) > 0
                and config.client_identity_mode != "authenticated"):
            raise ValueError(
                "max_input_tokens_per_request requires authenticated client identity")
    capacity_scopes = set()
    for record in getattr(config, "account_capacity_limits", ()) or ():
        if (not isinstance(record, Mapping)
                or set(record) != {
                    "provider", "account", "max_concurrent_requests"}):
            raise ValueError(
                "account capacity limits need provider, account, and "
                "max_concurrent_requests")
        provider = record.get("provider")
        account = record.get("account")
        limit = record.get("max_concurrent_requests")
        if (not isinstance(provider, str) or not provider.strip()
                or not isinstance(account, str) or not account.strip()
                or isinstance(limit, bool) or not isinstance(limit, int)
                or limit <= 0):
            raise ValueError(
                "account capacity limits require nonempty provider/account "
                "and a positive integer concurrency limit")
        identity = (provider, account)
        if identity in capacity_scopes:
            raise ValueError("duplicate provider/account capacity limit")
        capacity_scopes.add(identity)
    if config.batch_enabled:
        if config.batch_execution_mode not in {
                "provider_default", "native", "gateway_managed"}:
            raise ValueError(
                "LOCUS_BATCH_EXECUTION_MODE must be 'provider_default', "
                "'native', or 'gateway_managed'")
        if isinstance(config.batch_max_job_size, bool) \
                or not isinstance(config.batch_max_job_size, int) \
                or config.batch_max_job_size < 1:
            raise ValueError(
                "LOCUS_BATCH_MAX_JOB_SIZE must be a positive integer")
        if isinstance(config.batch_max_active_jobs, bool) \
                or not isinstance(config.batch_max_active_jobs, int) \
                or config.batch_max_active_jobs < 0:
            raise ValueError(
                "LOCUS_BATCH_MAX_ACTIVE_JOBS must be a non-negative integer")
        if isinstance(config.batch_scheduling_priority, bool) \
                or not isinstance(config.batch_scheduling_priority, int) \
                or not 0 <= config.batch_scheduling_priority <= 3:
            raise ValueError(
                "LOCUS_BATCH_SCHEDULING_PRIORITY must be an integer from 0 to 3")
        if not math.isfinite(float(config.batch_budget_usd)) \
                or config.batch_budget_usd < 0:
            raise ValueError("LOCUS_BATCH_BUDGET_USD must be non-negative")
        if config.batch_budget_usd > 0:
            budget_mode = (gateway_env("LOCUS_BUDGET_MODE", "observe") or "").strip().lower()
            if budget_mode != "enforce":
                raise ValueError(
                    "LOCUS_BATCH_BUDGET_USD requires LOCUS_BUDGET_MODE=enforce: "
                    "batch budget enforcement is not implemented in observe mode")
            acct_mode = (gateway_env("LOCUS_ACCOUNTING_MODE", "memory") or "").strip().lower()
            if acct_mode not in ("durable", "sqlite"):
                raise ValueError(
                    "LOCUS_BATCH_BUDGET_USD requires durable accounting storage: "
                    "set LOCUS_ACCOUNTING_MODE=durable (or sqlite) with LOCUS_LEDGER_PATH")
            ledger_path = (gateway_env("LOCUS_LEDGER_PATH", "") or "").strip()
            if not ledger_path:
                raise ValueError(
                    "LOCUS_BATCH_BUDGET_USD requires LOCUS_LEDGER_PATH for durable accounting storage")
            prices_path = (gateway_env("LOCUS_PRICES_PATH", "") or "").strip()
            if not prices_path:
                raise ValueError(
                    "LOCUS_BATCH_BUDGET_USD requires LOCUS_PRICES_PATH: "
                    "enforced spending needs a validated price file")
            if not os.path.isfile(prices_path):
                raise ValueError(
                    f"LOCUS_BATCH_BUDGET_USD requires a valid price file, but {prices_path!r} does not exist")
            raw_proc = (gateway_env("LOCUS_PROCESS_COUNT", "1") or "").strip()
            try:
                proc_count = int(raw_proc) if raw_proc else 1
            except (ValueError, TypeError):
                proc_count = 1
            if proc_count > 1:
                raise ValueError(
                    f"LOCUS_BATCH_BUDGET_USD with LOCUS_PROCESS_COUNT={proc_count}: "
                    "enforced budgets cannot share an accounting domain across processes")
        if not math.isfinite(float(config.batch_retention_seconds)) \
                or config.batch_retention_seconds < 0:
            raise ValueError(
                "LOCUS_BATCH_RETENTION_SECONDS must be non-negative")
        for _key, _flag in (dict(config.batch_client_permissions).items()
                            | dict(config.batch_provider_permissions).items()):
            if _flag not in ("allow", "deny"):
                raise ValueError(
                    f"batch permission flag for {_key!r} must be 'allow' or 'deny'")
        _native = getattr(config, "batch_native_providers", ()) or ()
        if not isinstance(_native, (tuple, list, frozenset, set)):
            raise ValueError("LOCUS_BATCH_NATIVE_PROVIDERS must be a list of provider names")
        _seen = set()
        for _name in _native:
            if not isinstance(_name, str) or not _name.strip() or len(_name) > 96:
                raise ValueError("each LOCUS_BATCH_NATIVE_PROVIDERS entry must be a provider name <= 96 chars")
            _norm = _name.strip().lower()
            if _norm in _seen:
                raise ValueError(f"duplicate LOCUS_BATCH_NATIVE_PROVIDERS entry {_name!r}")
            _seen.add(_norm)
        _hr = getattr(config, "batch_foreground_headroom_reserve", 1)
        if isinstance(_hr, bool) or not isinstance(_hr, int) or _hr < 1:
            raise ValueError(
                "LOCUS_BATCH_FOREGROUND_HEADROOM_RESERVE must be a positive integer")
        _cap = getattr(config, "batch_max_total_payload_bytes", 16 * 1024 * 1024)
        if isinstance(_cap, bool) or not isinstance(_cap, int) or _cap < 1:
            raise ValueError("LOCUS_BATCH_MAX_TOTAL_PAYLOAD_BYTES must be a positive integer")
        _ttl = getattr(config, "batch_staging_retention_seconds", 86400.0)
        if isinstance(_ttl, bool) or not math.isfinite(float(_ttl)) or float(_ttl) <= 0:
            raise ValueError("LOCUS_BATCH_STAGING_RETENTION_SECONDS must be positive")
        _profiles = getattr(config, "batch_provider_profiles", {}) or {}
        if not isinstance(_profiles, dict):
            raise ValueError("LOCUS_BATCH_PROVIDER_PROFILES must be a dictionary")
        for _pname, _prof in _profiles.items():
            if not isinstance(_pname, str) or not _pname.strip():
                raise ValueError("batch provider profile name must be a non-empty string")
            if getattr(_prof, "max_active_jobs", None) is not None and (
                    isinstance(_prof.max_active_jobs, bool)
                    or not isinstance(_prof.max_active_jobs, int)
                    or _prof.max_active_jobs < 0):
                raise ValueError(f"max_active_jobs for {_pname!r} must be non-negative integer")
            if getattr(_prof, "max_background_inflight", None) is not None and (
                    isinstance(_prof.max_background_inflight, bool)
                    or not isinstance(_prof.max_background_inflight, int)
                    or _prof.max_background_inflight < 1):
                raise ValueError(f"max_background_inflight for {_pname!r} must be positive integer")
            if getattr(_prof, "foreground_reserve", None) is not None and (
                    isinstance(_prof.foreground_reserve, bool)
                    or not isinstance(_prof.foreground_reserve, int)
                    or _prof.foreground_reserve < 0):
                raise ValueError(f"foreground_reserve for {_pname!r} must be non-negative integer")
            if getattr(_prof, "max_requests_per_batch", None) is not None and (
                    isinstance(_prof.max_requests_per_batch, bool)
                    or not isinstance(_prof.max_requests_per_batch, int)
                    or _prof.max_requests_per_batch < 1):
                raise ValueError(f"max_requests_per_batch for {_pname!r} must be positive integer")
            if getattr(_prof, "max_payload_bytes", None) is not None and (
                    isinstance(_prof.max_payload_bytes, bool)
                    or not isinstance(_prof.max_payload_bytes, int)
                    or _prof.max_payload_bytes < 1):
                raise ValueError(f"max_payload_bytes for {_pname!r} must be positive integer")
        _sup_polls = getattr(config, "batch_supervisor_max_concurrent_polls", 10)
        if isinstance(_sup_polls, bool) or not isinstance(_sup_polls, int) or _sup_polls < 1:
            raise ValueError("LOCUS_BATCH_SUPERVISOR_MAX_CONCURRENT_POLLS must be a positive integer")
        _sup_base = getattr(config, "batch_supervisor_base_backoff_seconds", 1.0)
        if isinstance(_sup_base, bool) or not math.isfinite(float(_sup_base)) or float(_sup_base) <= 0:
            raise ValueError("LOCUS_BATCH_SUPERVISOR_BASE_BACKOFF_SECONDS must be positive")
        _sup_max = getattr(config, "batch_supervisor_max_backoff_seconds", 60.0)
        if isinstance(_sup_max, bool) or not math.isfinite(float(_sup_max)) or float(_sup_max) < float(_sup_base):
            raise ValueError("LOCUS_BATCH_SUPERVISOR_MAX_BACKOFF_SECONDS must be >= base backoff")
        _sup_scan = getattr(config, "batch_supervisor_scan_interval_seconds", 5.0)
        if isinstance(_sup_scan, bool) or not math.isfinite(float(_sup_scan)) or float(_sup_scan) <= 0:
            raise ValueError("LOCUS_BATCH_SUPERVISOR_SCAN_INTERVAL_SECONDS must be positive")
    if config.client_quotas or config.client_permissions:
        # Per-client grants are enforced only for authenticated principals:
        # cooperative labels always receive the default grants, so a grant
        # under cooperative identity claims a limit that label rotation
        # evades. Mirror the max_input_tokens_per_day rule: every
        # effective route must select authenticated identity.
        insecure = sorted(
            name for name in resolve_environments(config)
            if getattr(replace(config, **environment_overrides(name, config)),
                       "client_identity_mode", "cooperative") != "authenticated")
        if insecure:
            raise ValueError(
                "per-client permissions/quotas require authenticated client "
                "identity on every route; cooperative identity receives "
                "only the default grants (" + ", ".join(insecure) + ")")
    if config.client_identity_mode == "authenticated":
        for grant_name in config.client_permissions:
            if grant_name not in credential_names and not config.client_key_store_path:
                raise ValueError(
                    f"LOCUS_CLIENT_PERMISSIONS names unknown client {grant_name!r}"
                )
        for quota_name in config.client_quotas:
            if quota_name not in credential_names and not config.client_key_store_path:
                raise ValueError(
                    f"LOCUS_CLIENT_QUOTAS names unknown client {quota_name!r}"
                )
    for provider_name, provider_limit in (
            config.provider_limits or {}).items():
        if not provider_name or not _valid_client_name(provider_name):
            raise ValueError(
                f"invalid provider name {provider_name!r} in limits")
        if isinstance(provider_limit, bool) or not isinstance(
                provider_limit, int):
            raise ValueError(
                f"provider limit for {provider_name!r} must be an integer")
        if provider_limit < 0:
            raise ValueError(
                f"provider limit for {provider_name!r} must not be negative")
    if config.max_concurrent_global <= 0:
        raise ValueError("global concurrency must be positive")
    if config.max_concurrent_per_client <= 0:
        raise ValueError("per-client concurrency must be positive")
    if config.max_concurrent_per_credential <= 0:
        raise ValueError("per-credential concurrency must be positive")
    if config.max_queue_size < 0:
        raise ValueError("maximum queue size must not be negative")
    if config.max_body_size <= 0:
        raise ValueError("maximum request body size must be positive")
    if config.input_guard_mode not in {"observe", "enforce"}:
        raise ValueError("LOCUS_INPUT_GUARD_MODE must be 'observe' or 'enforce'")
    if getattr(config, "direct_model_mode", "strict") not in {
            "strict", "provider_passthrough"}:
        raise ValueError(
            "LOCUS_DIRECT_MODEL_MODE must be 'strict' or "
            "'provider_passthrough'")
    if getattr(config, "routing_mode", "provider_routes") not in {
            "provider_routes", "unified"}:
        raise ValueError(
            "LOCUS_ROUTING_MODE must be 'provider_routes' or 'unified'")
    key_max_age = getattr(config, "client_key_max_age_seconds", None)
    key_renew_before = getattr(config, "client_key_renew_before_seconds", 0)
    if key_max_age is not None and (
            isinstance(key_max_age, bool) or not isinstance(key_max_age, int)
            or key_max_age <= 0):
        raise ValueError("LOCUS_CLIENT_KEY_MAX_AGE_SECONDS must be positive")
    if (isinstance(key_renew_before, bool)
            or not isinstance(key_renew_before, int) or key_renew_before < 0):
        raise ValueError(
            "LOCUS_CLIENT_KEY_RENEW_BEFORE_SECONDS must be non-negative")
    if key_max_age is None and key_renew_before:
        raise ValueError(
            "client key renew-before requires a maximum key age")
    if key_max_age is not None and key_renew_before >= key_max_age:
        raise ValueError(
            "client key renew-before must be less than maximum key age")
    rotation_policies = getattr(config, "credential_rotation_policies", {}) or {}
    if not isinstance(rotation_policies, Mapping):
        raise ValueError("credential_rotation_policies must be a mapping")
    credential_adapters = build_provider_credential_registry()
    for target, raw_policy in rotation_policies.items():
        if not isinstance(target, str) or not target:
            raise ValueError("credential rotation policy key must be non-empty")
        if target != "default" and "/" not in target:
            raise ValueError(
                "credential rotation policy key must be default, provider/*, or provider/account")
        policy = RotationPolicy.from_mapping(raw_policy)
        provider = target.split("/", 1)[0] if target != "default" else ""
        if policy.auto_create and (
                not provider or not credential_adapters.adapter_for(provider).supports_create()):
            raise ValueError(
                f"credential rotation auto_create is unsupported for {provider or 'default'}")
        if policy.require_provider_revocation and (
                not provider or not credential_adapters.adapter_for(provider).supports_revoke()):
            raise ValueError(
                f"required provider revocation is unsupported for {provider or 'default'}")
    for field_name in ("input_warn_tokens", "input_hard_limit_tokens"):
        value = getattr(config, field_name)
        if isinstance(value, bool) or value < 0:
            raise ValueError(f"{field_name} must not be negative")
    if config.request_cost_warn_usd < 0:
        raise ValueError("LOCUS_REQUEST_COST_WARN_USD must not be negative")
    if config.default_max_output_tokens < 0:
        raise ValueError(
            "default maximum output tokens must not be negative")
    if config.stream_response_profile not in {"long_running", "interactive"}:
        raise ValueError(
            "LOCUS_STREAM_RESPONSE_PROFILE must be 'long_running' or 'interactive'")
    if config.interactive_max_uncommitted_seconds not in {15, 30, 45, 15.0, 30.0, 45.0}:
        raise ValueError(
            "LOCUS_INTERACTIVE_MAX_UNCOMMITTED_SECONDS must be 15, 30, or 45")
    if (isinstance(config.interactive_default_max_output_tokens, bool)
            or config.interactive_default_max_output_tokens <= 0):
        raise ValueError(
            "LOCUS_INTERACTIVE_DEFAULT_MAX_OUTPUT_TOKENS must be positive")
    if config.circuit_breaker_threshold <= 0:
        raise ValueError("circuit breaker threshold must be positive")
    if config.circuit_breaker_window_seconds <= 0:
        raise ValueError("circuit breaker window must be positive")
    if config.long_failure_window_seconds <= 0 or config.long_failure_threshold <= 0:
        raise ValueError("long failure window and threshold must be positive")
    if config.circuit_breaker_recovery_seconds < 0:
        raise ValueError("circuit breaker recovery must not be negative")
    if config.circuit_breaker_max_recovery_seconds < config.circuit_breaker_recovery_seconds:
        raise ValueError("circuit breaker max recovery must cover the base recovery")
    if config.circuit_breaker_max_open_cycles <= 0:
        raise ValueError("circuit breaker max open cycles must be positive")
    if config.circuit_breaker_probe_max <= 0:
        raise ValueError("circuit breaker probe limit must be positive")
    if getattr(config, "adaptive_capacity_mode", "shadow") not in {"shadow", "enforce", "disabled"}:
        raise ValueError("adaptive capacity mode must be 'shadow', 'enforce', or 'disabled'")
    _capacity_authority_mode = getattr(
        config, "capacity_authority_mode", None)
    if (_capacity_authority_mode is not None
            and _capacity_authority_mode not in {"python", "shadow", "go"}):
        raise ValueError(
            "LOCUS_CAPACITY_MODE must be 'python', 'shadow', or 'go'")
    if getattr(config, "max_concurrent_background", None) is not None and config.max_concurrent_background <= 0:
        raise ValueError("max background concurrency must be positive")
    if getattr(config, "foreground_reserve", None) is not None:
        if (
            isinstance(config.foreground_reserve, bool)
            or not isinstance(config.foreground_reserve, int)
            or config.foreground_reserve < 0
        ):
            raise ValueError("foreground_reserve must be a non-negative integer")
        if config.foreground_reserve >= config.max_concurrent_global:
            raise ValueError(
                f"foreground_reserve ({config.foreground_reserve}) cannot equal or exceed "
                f"max_concurrent_global ({config.max_concurrent_global})"
            )
    if config.max_concurrent_per_model < 0:
        raise ValueError("per-model concurrency must not be negative")
    if config.model_max_concurrent < 0:
        raise ValueError("model concurrency ceiling must not be negative")
    if config.model_max_concurrent and config.model_max_concurrent < config.max_concurrent_per_model:
        raise ValueError("model concurrency ceiling must cover the initial per-model limit")
    if config.retry_base_seconds < 0 or config.retry_max_seconds < config.retry_base_seconds:
        raise ValueError("retry backoff bounds are invalid")
    if config.retry_jitter < 0:
        raise ValueError("retry jitter must not be negative")
    if config.retry_total_seconds <= 0:
        raise ValueError("retry total budget must be positive")
    if not (0 < config.small_threshold < config.medium_threshold < config.large_threshold):
        raise ValueError("request size thresholds must be positive and strictly increasing")
    if config.chars_per_token <= 0:
        raise ValueError("characters per token must be positive")
    if config.stub_retry_budget <= 0 or config.fuse_max_attempts <= 0:
        raise ValueError("stub and fuse attempt budgets must be positive")
    if config.fuse_wasted_token_budget <= 0 or config.fuse_backstop_token_budget <= 0:
        raise ValueError("fuse token budgets must be positive")
    if config.fuse_reset_seconds <= 0:
        raise ValueError("fuse reset seconds must be positive")
    for name in (
        "max_retries_small", "max_retries_medium", "max_retries_large",
        "max_retries_very_large",
    ):
        if getattr(config, name) < 0:
            raise ValueError(f"{name} must not be negative")
    if config.latency_baseline_window <= 0:
        raise ValueError("latency baseline window must be positive")
    if not 1 <= config.latency_baseline_min_samples <= config.latency_baseline_window:
        raise ValueError("latency baseline minimum samples must fit within its window")
    per_model_ratios = getattr(
        config, "latency_contraction_ratio_by_model", {}) or {}
    if not isinstance(per_model_ratios, Mapping):
        raise ValueError(
            "latency_contraction_ratio_by_model must be a model->ratio map")
    for model_name, ratio in per_model_ratios.items():
        if not isinstance(model_name, str) or not model_name.strip():
            raise ValueError(
                "latency_contraction_ratio_by_model model names "
                "must be nonempty strings")
        # Declared type is Dict[str, float]: programmatic bool/str/None are
        # rejected here for consistency with TOML coercion (config_file.py)
        # and the env parser (config_clients.py), which already produce
        # real floats. bool is an int subclass, so reject it explicitly.
        if isinstance(ratio, bool) or not isinstance(ratio, (int, float)):
            raise ValueError(
                f"latency ratio for {model_name!r} is not a number")
        value = float(ratio)
        if not math.isfinite(value) or value <= 0:
            raise ValueError(
                f"latency ratio for {model_name!r} must be positive "
                "and finite")
    for name in (
        "retry_base_seconds", "retry_max_seconds", "retry_jitter",
        "retry_total_seconds", "latency_contraction_ratio",
        "latency_contraction_hold_seconds", "cooldown_base_seconds",
        "cooldown_max_seconds", "cooldown_multiplier", "cooldown_jitter",
    ):
        if not math.isfinite(float(getattr(config, name))):
            raise ValueError(f"{name} must be finite")
    for name in (
        "upstream_timeout", "client_timeout", "connect_timeout",
        "response_header_timeout", "first_byte_timeout", "read_idle_timeout", "stream_overall_timeout",
    ):
        if getattr(config, name) <= 0:
            raise ValueError(f"{name} must be positive")
    if not 1 <= config.sse_read_size <= 16 * 1024:
        raise ValueError("SSE read size must be between 1 and 16384 bytes")
    if config.max_sse_event_size <= 0:
        raise ValueError("maximum SSE event size must be positive")
    if config.max_usage_json_bytes <= 0:
        raise ValueError("maximum usage JSON size must be positive")
    if config.request_body_timeout <= 0:
        raise ValueError("request body timeout must be positive")
    if config.request_header_timeout <= 0:
        raise ValueError("request header timeout must be positive")
    try:
        canonical_proxies = parse_trusted_proxy_cidrs(
            ",".join(config.trusted_proxy_cidrs))
    except (TypeError, ValueError) as exc:
        raise ValueError("LOCUS_TRUSTED_PROXY_CIDRS is invalid") from exc
    if canonical_proxies != tuple(config.trusted_proxy_cidrs):
        raise ValueError("LOCUS_TRUSTED_PROXY_CIDRS must contain canonical networks")
    if config.max_inbound_connections <= 0:
        raise ValueError("maximum inbound connections must be positive")
    endpoint = endpoint_id_from_url(config.upstream)
    # Every configured environment must be a distinct credential-free identity,
    # so two environments can never share circuit state.
    envs = resolve_environments(config)
    # Distinct names must not collapse onto one environment-variable
    # credential/control namespace (checked before any credential resolution).
    validate_environment_namespaces(
        [*envs, *(config.environment_providers or {}),
         *(config.production_environments or ())])
    # A non-empty environment->provider binding must be COMPLETE: a half-mapped
    # deployment would silently send an unmapped environment's requests with
    # the primary provider identity and credential (e.g. an OpenRouter
    # environment billed to the FreeInference key).
    if config.environment_providers:
        for name in envs:
            if name not in config.environment_providers:
                raise ValueError(
                    f"LOCUS_ENVIRONMENT_PROVIDERS omits configured environment "
                    f"{name!r}; every environment must be mapped when the "
                    "binding table is non-empty"
                )
        # Validate provider identities before a config is installed or
        # reloaded. Unknown mappings must never inherit the process-wide
        # adapter or the primary provider's credentials.
        from gateway.providers.base import UnknownProviderError
        from gateway.providers.registry import resolve_name

        for environment, provider in config.environment_providers.items():
            try:
                resolve_name(provider)
            except UnknownProviderError as exc:
                raise ValueError(
                    f"LOCUS_ENVIRONMENT_PROVIDERS maps {environment!r} to "
                    f"unknown provider {provider!r}"
                ) from exc
    for name, upstream in envs.items():
        parsed = urlsplit(upstream)
        scoped_key = gateway_env(
            f"LOCUS_{name.upper().replace('-', '_')}_API_KEY", "") or ""
        if name == config.provider_id:
            scoped_key = scoped_key or gateway_env("API_KEY", "") or ""
        host = (parsed.hostname or "").lower()
        loopback = host == "localhost"
        try:
            loopback = loopback or ipaddress.ip_address(host).is_loopback
        except ValueError:
            pass
        if (parsed.scheme == "http" and scoped_key and not loopback
                and not config.allow_insecure_upstream_auth):
            raise ValueError(
                f"environment={name} sends an upstream API key over cleartext HTTP; "
                "set LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH=1 only if explicitly intended"
            )
    validate_route_identities([
        {"model": "__catalog__", "provider": name, "endpoint": endpoint_id_from_url(url)}
        for name, url in envs.items()
    ])
    validate_service_profile(config)
    return endpoint


class ConfigValidationError(ValueError):
    """A candidate configuration snapshot failed validation.

    The previous valid generation remains active. ``reasons`` lists every
    independent validation failure found in the candidate; the exception
    message carries them but never carries secret values (see
    :func:`validate_secret_reference` for how literal secrets are rejected
    before they ever enter a configuration object).
    """

    def __init__(self, reasons: List[str]) -> None:
        self.reasons = list(reasons)
        joined = "; ".join(self.reasons) if self.reasons else "invalid configuration"
        super().__init__(f"configuration validation failed: {joined}")
