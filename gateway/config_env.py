"""Environment-backed GatewayConfig construction."""
from __future__ import annotations

from gateway.environment import gateway_env


def _parse_allow_deny(raw: str) -> dict:
    """Parse ``name:allow,name:deny`` into a name->flag map.

    Unknown flag spellings are rejected so a typo cannot silently default to
    the permissive "allow". Names tolerate the same broad charset as client
    labels; empty entries are dropped.
    """
    result: dict = {}
    for token in (raw or "").split(","):
        token = token.strip()
        if not token:
            continue
        if ":" not in token:
            raise ValueError(
                "each batch permission entry must be written as name:allow or "
                f"name:deny (got {token!r})")
        name, _, flag = token.partition(":")
        name = name.strip()
        flag = flag.strip().lower()
        if not name or flag not in ("allow", "deny"):
            raise ValueError(
                "each batch permission entry must be written as name:allow or "
                f"name:deny (got {token!r})")
        result[name] = flag
    return result


def gateway_config_from_env(config_type, max_queue_wait_seconds: float):
    """Build a config snapshot from the normalized LOCUS_* environment."""
    from gateway.environment import normalize_gateway_environment
    from gateway.config_clients import (
        parse_client_credentials, parse_client_permissions,
        parse_client_quotas, parse_provider_limits,
    )
    from gateway.config_routes import parse_environment_providers, parse_upstream_spec
    from gateway.security.source_attribution import parse_trusted_proxy_cidrs
    normalize_gateway_environment()
    # Resolve each setting without materializing aliases in os.environ. That
    # prevents a removed legacy credential from leaving a stale LOCUS_* copy.
    return config_type(
        port=int(gateway_env("LOCUS_PORT", "18769")),
        bind=gateway_env("LOCUS_BIND", "127.0.0.1"),
        trusted_proxy_cidrs=parse_trusted_proxy_cidrs(
            gateway_env("LOCUS_TRUSTED_PROXY_CIDRS", "")),
        upstream=gateway_env("LOCUS_UPSTREAM", "https://freeinference.org"),
        provider_id=gateway_env("LOCUS_PROVIDER_ID", "freeinference"),
        upstreams=parse_upstream_spec(gateway_env("LOCUS_UPSTREAMS", "")),
        environment_providers=parse_environment_providers(
            gateway_env("LOCUS_ENVIRONMENT_PROVIDERS", "")
        ),
        max_concurrent_global=int(gateway_env("LOCUS_MAX_CONCURRENT", "256")),
        max_concurrent_per_client=int(gateway_env("LOCUS_MAX_PER_CLIENT", "64")),
        max_concurrent_per_credential=int(gateway_env(
            "LOCUS_MAX_PER_CREDENTIAL", "64")),
        max_concurrent_per_model=int(gateway_env("LOCUS_MAX_PER_MODEL", "32")),
        model_max_concurrent=int(gateway_env("LOCUS_MODEL_CEILING", "128")),
        degraded_max_concurrent=int(gateway_env("LOCUS_DEGRADED_MAX", "2")),
        # `LOCUS_COOLDOWN_MAX` historically meant the cooldown *duration* in
        # seconds (README). It must not also set concurrency: the two are
        # independent parameters, and sharing a name meant setting one
        # silently rewrote the other. Concurrency has its own variable, and
        # the duration accepts an explicit spelling for new deployments.
        cooldown_max_concurrent=int(
            gateway_env("LOCUS_COOLDOWN_MAX_CONCURRENT", "1")),
        max_queue_size=int(gateway_env("LOCUS_MAX_QUEUE", "64")),
        max_queued_per_client=int(
            gateway_env("LOCUS_MAX_QUEUED_PER_CLIENT", "16")
        ),
        max_client_history=int(gateway_env("LOCUS_MAX_CLIENT_HISTORY", "256")),
        client_identity_mode=gateway_env(
            "LOCUS_CLIENT_IDENTITY_MODE", "cooperative"
        ),
        security_profile=gateway_env(
            "LOCUS_SECURITY_PROFILE", "compatibility").strip().lower(),
        allow_unverified_credential_rotation=(
            gateway_env("LOCUS_ALLOW_UNVERIFIED_CREDENTIAL_ROTATION", "0") == "1"),
        client_credentials=parse_client_credentials(
            gateway_env("LOCUS_CLIENT_CREDENTIALS", "")
        ),
        client_key_store_path=gateway_env("LOCUS_CLIENT_KEY_STORE", "").strip(),
        production_environments=tuple(
            item.strip() for item in gateway_env(
                "LOCUS_PRODUCTION_ENVIRONMENTS", "").split(",")
            if item.strip()
        ),
        priority_clients=tuple(
            item.strip() for item in gateway_env("LOCUS_PRIORITY_CLIENTS", "").split(",")
            if item.strip()
        ),
        client_permissions=parse_client_permissions(
            gateway_env("LOCUS_CLIENT_PERMISSIONS", "")
        ),
        client_quotas=parse_client_quotas(
            gateway_env("LOCUS_CLIENT_QUOTAS", "")
        ),
        provider_limits=parse_provider_limits(
            gateway_env("LOCUS_PROVIDER_LIMITS", "")
        ),
        status_api_key=gateway_env("LOCUS_STATUS_API_KEY", ""),
        max_queue_wait_seconds=float(gateway_env(
                "LOCUS_MAX_QUEUE_WAIT", str(max_queue_wait_seconds))),
        cooldown_base_seconds=float(gateway_env("LOCUS_COOLDOWN_BASE", "5")),
        cooldown_max_seconds=float(gateway_env(
            "LOCUS_COOLDOWN_MAX_SECONDS",
            gateway_env("LOCUS_COOLDOWN_MAX", "120"))),
        cooldown_multiplier=float(gateway_env("LOCUS_COOLDOWN_MULT", "2")),
        cooldown_jitter=float(gateway_env("LOCUS_COOLDOWN_JITTER", "0.1")),
        rate_limit_streak_reset_seconds=float(
            gateway_env("LOCUS_429_STREAK_RESET", "300")),
        latency_baseline_window=int(gateway_env("LOCUS_LATENCY_WINDOW", "32")),
        latency_baseline_min_samples=int(
            gateway_env("LOCUS_LATENCY_MIN_SAMPLES", "8")),
        latency_contraction_ratio=float(
            gateway_env("LOCUS_LATENCY_RATIO", "2.0")),
        latency_contraction_hold_seconds=float(
            gateway_env("LOCUS_LATENCY_HOLD", "10")),
        environment_degradation_min_models=int(
            gateway_env("LOCUS_DEGRADE_MIN_MODELS", "2")),
        circuit_breaker_threshold=int(gateway_env("LOCUS_CB_THRESHOLD", "3")),
        circuit_breaker_window_seconds=float(gateway_env("LOCUS_CB_WINDOW", "10")),
        long_failure_window_seconds=float(gateway_env("LOCUS_LONG_FAILURE_WINDOW", "180")),
        long_failure_threshold=int(gateway_env("LOCUS_LONG_FAILURE_THRESHOLD", "2")),
        circuit_breaker_recovery_seconds=float(gateway_env("LOCUS_CB_RECOVERY", "30")),
        circuit_breaker_max_recovery_seconds=float(gateway_env("LOCUS_CB_MAX_RECOVERY", "300")),
        circuit_breaker_probe_max=int(gateway_env("LOCUS_CB_PROBE_MAX", "1")),
        circuit_breaker_max_open_cycles=int(
            gateway_env("LOCUS_CB_MAX_OPEN_CYCLES", "3")),
        retry_base_seconds=float(gateway_env("LOCUS_RETRY_BASE", "1")),
        retry_max_seconds=float(gateway_env("LOCUS_RETRY_MAX", "30")),
        retry_jitter=float(gateway_env("LOCUS_RETRY_JITTER", "0.1")),
        retry_total_seconds=float(gateway_env("LOCUS_RETRY_TOTAL", "600")),
        max_retries_small=int(gateway_env("LOCUS_MAX_RETRIES_SMALL", "4")),
        max_retries_medium=int(gateway_env("LOCUS_MAX_RETRIES_MEDIUM", "3")),
        max_retries_large=int(gateway_env("LOCUS_MAX_RETRIES_LARGE", "0")),
        max_retries_very_large=int(
            gateway_env("LOCUS_MAX_RETRIES_VERY_LARGE", "0")),
        max_body_size=int(gateway_env("LOCUS_MAX_BODY", str(64 * 1024 * 1024))),
        input_guard_mode=gateway_env("LOCUS_INPUT_GUARD_MODE", "observe").strip().lower(),
        input_warn_tokens=int(gateway_env("LOCUS_INPUT_WARN_TOKENS", "0")),
        input_hard_limit_tokens=int(gateway_env("LOCUS_INPUT_HARD_LIMIT_TOKENS", "0")),
        request_cost_warn_usd=float(gateway_env("LOCUS_REQUEST_COST_WARN_USD", "0")),
        default_max_output_tokens=int(
            gateway_env("LOCUS_DEFAULT_MAX_OUTPUT_TOKENS", "0")),
        allow_legacy_credential_passthrough=(
            gateway_env(
                "LOCUS_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH", "0") == "1"),
        batch_enabled=gateway_env("LOCUS_BATCH_ENABLED", "0") == "1",
        batch_execution_mode=gateway_env(
            "LOCUS_BATCH_EXECUTION_MODE", "provider_default").strip().lower(),
        batch_max_job_size=int(
            gateway_env("LOCUS_BATCH_MAX_JOB_SIZE", "1000")),
        batch_max_active_jobs=int(
            gateway_env("LOCUS_BATCH_MAX_ACTIVE_JOBS", "4")),
        batch_scheduling_priority=int(
            gateway_env("LOCUS_BATCH_SCHEDULING_PRIORITY", "2")),
        batch_budget_usd=float(gateway_env("LOCUS_BATCH_BUDGET_USD", "0")),
        batch_retention_seconds=float(
            gateway_env("LOCUS_BATCH_RETENTION_SECONDS", "0")),
        batch_client_permissions=_parse_allow_deny(
            gateway_env("LOCUS_BATCH_CLIENT_PERMISSIONS", "")),
        batch_provider_permissions=_parse_allow_deny(
            gateway_env("LOCUS_BATCH_PROVIDER_PERMISSIONS", "")),
        request_header_timeout=float(gateway_env("LOCUS_REQUEST_HEADER_TIMEOUT", "15")),
        request_body_timeout=float(gateway_env("LOCUS_REQUEST_BODY_TIMEOUT", "120")),
        downstream_write_timeout=float(gateway_env("LOCUS_DOWNSTREAM_WRITE_TIMEOUT", "30")),
        max_inbound_connections=int(gateway_env("LOCUS_MAX_INBOUND_CONNECTIONS", "128")),
        upstream_timeout=float(gateway_env("LOCUS_TIMEOUT", "600")),
        client_timeout=float(gateway_env("LOCUS_CLIENT_TIMEOUT", "150")),
        connect_timeout=float(gateway_env("LOCUS_CONNECT_TIMEOUT", "30")),
        response_header_timeout=float(gateway_env("LOCUS_RESPONSE_HEADER_TIMEOUT", "30")),
        first_byte_timeout=float(gateway_env("LOCUS_FIRST_BYTE_TIMEOUT", "30")),
        read_idle_timeout=float(gateway_env("LOCUS_READ_IDLE_TIMEOUT", "150")),
        stream_overall_timeout=float(gateway_env("LOCUS_STREAM_TIMEOUT", "600")),
        stream_response_profile=gateway_env(
            "LOCUS_STREAM_RESPONSE_PROFILE", "long_running").strip().lower(),
        interactive_max_uncommitted_seconds=float(gateway_env(
            "LOCUS_INTERACTIVE_MAX_UNCOMMITTED_SECONDS", "30")),
        interactive_default_max_output_tokens=int(gateway_env(
            "LOCUS_INTERACTIVE_DEFAULT_MAX_OUTPUT_TOKENS", "1024")),
        sse_read_size=int(gateway_env("LOCUS_SSE_READ_SIZE", str(16 * 1024))),
        max_sse_event_size=int(gateway_env("LOCUS_MAX_SSE_EVENT_SIZE", str(1024 * 1024))),
        max_usage_json_bytes=int(gateway_env("LOCUS_MAX_USAGE_JSON_BYTES", str(4 * 1024 * 1024))),
        stub_detection_enabled=gateway_env("LOCUS_STUB_DETECT", "1") == "1",
        stub_phrase_detection_enabled=gateway_env("LOCUS_STUB_PHRASES", "1") == "1",
        stub_empty_detection_enabled=gateway_env("LOCUS_STUB_EMPTY", "1") == "1",
        stub_min_text_chars=int(gateway_env("LOCUS_STUB_MIN_CHARS", "1")),
        stub_large_prompt_tokens=int(gateway_env("LOCUS_STUB_LARGE_PROMPT", "32000")),
        stub_retry_budget=int(gateway_env("LOCUS_STUB_RETRY_BUDGET", "1")),
        fuse_enabled=gateway_env("LOCUS_FUSE", "1") == "1",
        fuse_wasted_token_budget=int(gateway_env("LOCUS_FUSE_WASTED_TOKENS", "4000000")),
        fuse_reset_seconds=float(gateway_env("LOCUS_FUSE_RESET", "900")),
        fuse_backstop_token_budget=int(gateway_env("LOCUS_FUSE_BACKSTOP_TOKENS", "2000000")),
        fuse_large_prompt_tokens=int(gateway_env("LOCUS_FUSE_LARGE_PROMPT", "32000")),
        fuse_max_attempts=int(gateway_env("LOCUS_FUSE_MAX_ATTEMPTS", "12")),
        log_file=gateway_env("LOCUS_LOG_FILE", ""),
        log_enabled=gateway_env("LOCUS_LOG_ENABLED", "1") == "1",
        allow_insecure_upstream_auth=(
            gateway_env("LOCUS_ALLOW_INSECURE_UPSTREAM_AUTH", "0") == "1"
        ),
    )
