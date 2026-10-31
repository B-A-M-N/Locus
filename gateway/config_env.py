"""Environment-backed GatewayConfig construction."""
from __future__ import annotations

import os


def gateway_config_from_env(config_type, max_queue_wait_seconds: float):
    """Build a config snapshot from the normalized FI_GW_* environment."""
    from gateway.environment import normalize_gateway_environment
    from gateway.config_clients import (
        parse_client_credentials, parse_client_permissions,
        parse_client_quotas, parse_provider_limits,
    )
    from gateway.config_routes import parse_environment_providers, parse_upstream_spec
    normalize_gateway_environment()
    return config_type(
        port=int(os.environ.get("FI_GW_PORT", "18769")),
        bind=os.environ.get("FI_GW_BIND", "127.0.0.1"),
        upstream=os.environ.get("FI_GW_UPSTREAM", "https://freeinference.org"),
        provider_id=os.environ.get("FI_GW_PROVIDER_ID", "freeinference"),
        upstreams=parse_upstream_spec(os.environ.get("FI_GW_UPSTREAMS", "")),
        environment_providers=parse_environment_providers(
            os.environ.get("FI_GW_ENVIRONMENT_PROVIDERS", "")
        ),
        max_concurrent_global=int(os.environ.get("FI_GW_MAX_CONCURRENT", "256")),
        max_concurrent_per_client=int(os.environ.get("FI_GW_MAX_PER_CLIENT", "64")),
        max_concurrent_per_credential=int(os.environ.get(
            "FI_GW_MAX_PER_CREDENTIAL", "64")),
        max_concurrent_per_model=int(os.environ.get("FI_GW_MAX_PER_MODEL", "32")),
        model_max_concurrent=int(os.environ.get("FI_GW_MODEL_CEILING", "128")),
        degraded_max_concurrent=int(os.environ.get("FI_GW_DEGRADED_MAX", "2")),
        # `FI_GW_COOLDOWN_MAX` historically meant the cooldown *duration* in
        # seconds (README). It must not also set concurrency: the two are
        # independent parameters, and sharing a name meant setting one
        # silently rewrote the other. Concurrency has its own variable, and
        # the duration accepts an explicit spelling for new deployments.
        cooldown_max_concurrent=int(
            os.environ.get("FI_GW_COOLDOWN_MAX_CONCURRENT", "1")),
        max_queue_size=int(os.environ.get("FI_GW_MAX_QUEUE", "64")),
        max_queued_per_client=int(
            os.environ.get("FI_GW_MAX_QUEUED_PER_CLIENT", "16")
        ),
        max_client_history=int(os.environ.get("FI_GW_MAX_CLIENT_HISTORY", "256")),
        client_identity_mode=os.environ.get(
            "FI_GW_CLIENT_IDENTITY_MODE", "cooperative"
        ),
        client_credentials=parse_client_credentials(
            os.environ.get("FI_GW_CLIENT_CREDENTIALS", "")
        ),
        priority_clients=tuple(
            item.strip() for item in os.environ.get("FI_GW_PRIORITY_CLIENTS", "").split(",")
            if item.strip()
        ),
        client_permissions=parse_client_permissions(
            os.environ.get("FI_GW_CLIENT_PERMISSIONS", "")
        ),
        client_quotas=parse_client_quotas(
            os.environ.get("FI_GW_CLIENT_QUOTAS", "")
        ),
        provider_limits=parse_provider_limits(
            os.environ.get("FI_GW_PROVIDER_LIMITS", "")
        ),
        status_api_key=os.environ.get("FI_GW_STATUS_API_KEY", ""),
        max_queue_wait_seconds=float(os.environ.get(
                "FI_GW_MAX_QUEUE_WAIT", str(max_queue_wait_seconds))),
        cooldown_base_seconds=float(os.environ.get("FI_GW_COOLDOWN_BASE", "5")),
        cooldown_max_seconds=float(os.environ.get(
            "FI_GW_COOLDOWN_MAX_SECONDS",
            os.environ.get("FI_GW_COOLDOWN_MAX", "120"))),
        cooldown_multiplier=float(os.environ.get("FI_GW_COOLDOWN_MULT", "2")),
        cooldown_jitter=float(os.environ.get("FI_GW_COOLDOWN_JITTER", "0.1")),
        rate_limit_streak_reset_seconds=float(
            os.environ.get("FI_GW_429_STREAK_RESET", "300")),
        latency_baseline_window=int(os.environ.get("FI_GW_LATENCY_WINDOW", "32")),
        latency_baseline_min_samples=int(
            os.environ.get("FI_GW_LATENCY_MIN_SAMPLES", "8")),
        latency_contraction_ratio=float(
            os.environ.get("FI_GW_LATENCY_RATIO", "2.0")),
        latency_contraction_hold_seconds=float(
            os.environ.get("FI_GW_LATENCY_HOLD", "10")),
        environment_degradation_min_models=int(
            os.environ.get("FI_GW_DEGRADE_MIN_MODELS", "2")),
        circuit_breaker_threshold=int(os.environ.get("FI_GW_CB_THRESHOLD", "3")),
        circuit_breaker_window_seconds=float(os.environ.get("FI_GW_CB_WINDOW", "10")),
        long_failure_window_seconds=float(os.environ.get("FI_GW_LONG_FAILURE_WINDOW", "180")),
        long_failure_threshold=int(os.environ.get("FI_GW_LONG_FAILURE_THRESHOLD", "2")),
        circuit_breaker_recovery_seconds=float(os.environ.get("FI_GW_CB_RECOVERY", "30")),
        circuit_breaker_max_recovery_seconds=float(os.environ.get("FI_GW_CB_MAX_RECOVERY", "300")),
        circuit_breaker_probe_max=int(os.environ.get("FI_GW_CB_PROBE_MAX", "1")),
        circuit_breaker_max_open_cycles=int(
            os.environ.get("FI_GW_CB_MAX_OPEN_CYCLES", "3")),
        retry_base_seconds=float(os.environ.get("FI_GW_RETRY_BASE", "1")),
        retry_max_seconds=float(os.environ.get("FI_GW_RETRY_MAX", "30")),
        retry_jitter=float(os.environ.get("FI_GW_RETRY_JITTER", "0.1")),
        retry_total_seconds=float(os.environ.get("FI_GW_RETRY_TOTAL", "600")),
        max_retries_small=int(os.environ.get("FI_GW_MAX_RETRIES_SMALL", "4")),
        max_retries_medium=int(os.environ.get("FI_GW_MAX_RETRIES_MEDIUM", "3")),
        max_retries_large=int(os.environ.get("FI_GW_MAX_RETRIES_LARGE", "0")),
        max_retries_very_large=int(
            os.environ.get("FI_GW_MAX_RETRIES_VERY_LARGE", "0")),
        max_body_size=int(os.environ.get("FI_GW_MAX_BODY", str(64 * 1024 * 1024))),
        default_max_output_tokens=int(
            os.environ.get("FI_GW_DEFAULT_MAX_OUTPUT_TOKENS", "0")),
        allow_legacy_credential_passthrough=(
            os.environ.get(
                "FI_GW_ALLOW_LEGACY_CREDENTIAL_PASSTHROUGH", "0") == "1"),
        request_header_timeout=float(os.environ.get("FI_GW_REQUEST_HEADER_TIMEOUT", "15")),
        request_body_timeout=float(os.environ.get("FI_GW_REQUEST_BODY_TIMEOUT", "120")),
        max_inbound_connections=int(os.environ.get("FI_GW_MAX_INBOUND_CONNECTIONS", "128")),
        upstream_timeout=float(os.environ.get("FI_GW_TIMEOUT", "600")),
        client_timeout=float(os.environ.get("FI_GW_CLIENT_TIMEOUT", "150")),
        connect_timeout=float(os.environ.get("FI_GW_CONNECT_TIMEOUT", "30")),
        response_header_timeout=float(os.environ.get("FI_GW_RESPONSE_HEADER_TIMEOUT", "30")),
        first_byte_timeout=float(os.environ.get("FI_GW_FIRST_BYTE_TIMEOUT", "30")),
        read_idle_timeout=float(os.environ.get("FI_GW_READ_IDLE_TIMEOUT", "150")),
        stream_overall_timeout=float(os.environ.get("FI_GW_STREAM_TIMEOUT", "600")),
        stream_response_profile=os.environ.get(
            "FI_GW_STREAM_RESPONSE_PROFILE", "long_running").strip().lower(),
        interactive_max_uncommitted_seconds=float(os.environ.get(
            "FI_GW_INTERACTIVE_MAX_UNCOMMITTED_SECONDS", "30")),
        interactive_default_max_output_tokens=int(os.environ.get(
            "FI_GW_INTERACTIVE_DEFAULT_MAX_OUTPUT_TOKENS", "1024")),
        sse_read_size=int(os.environ.get("FI_GW_SSE_READ_SIZE", str(16 * 1024))),
        max_sse_event_size=int(os.environ.get("FI_GW_MAX_SSE_EVENT_SIZE", str(1024 * 1024))),
        max_usage_json_bytes=int(os.environ.get("FI_GW_MAX_USAGE_JSON_BYTES", str(4 * 1024 * 1024))),
        stub_detection_enabled=os.environ.get("FI_GW_STUB_DETECT", "1") == "1",
        stub_phrase_detection_enabled=os.environ.get("FI_GW_STUB_PHRASES", "1") == "1",
        stub_empty_detection_enabled=os.environ.get("FI_GW_STUB_EMPTY", "1") == "1",
        stub_min_text_chars=int(os.environ.get("FI_GW_STUB_MIN_CHARS", "1")),
        stub_large_prompt_tokens=int(os.environ.get("FI_GW_STUB_LARGE_PROMPT", "32000")),
        stub_retry_budget=int(os.environ.get("FI_GW_STUB_RETRY_BUDGET", "2")),
        fuse_enabled=os.environ.get("FI_GW_FUSE", "1") == "1",
        fuse_wasted_token_budget=int(os.environ.get("FI_GW_FUSE_WASTED_TOKENS", "4000000")),
        fuse_reset_seconds=float(os.environ.get("FI_GW_FUSE_RESET", "900")),
        fuse_backstop_token_budget=int(os.environ.get("FI_GW_FUSE_BACKSTOP_TOKENS", "2000000")),
        fuse_large_prompt_tokens=int(os.environ.get("FI_GW_FUSE_LARGE_PROMPT", "32000")),
        fuse_max_attempts=int(os.environ.get("FI_GW_FUSE_MAX_ATTEMPTS", "12")),
        log_file=os.environ.get("FI_GW_LOG_FILE", ""),
        log_enabled=os.environ.get("FI_GW_LOG_ENABLED", "1") == "1",
        allow_insecure_upstream_auth=(
            os.environ.get("FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH", "0") == "1"
        ),
    )
