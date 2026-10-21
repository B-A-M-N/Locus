#!/usr/bin/env python3
"""
fi_gateway.py — Universal local FreeInference gateway.

This is the single enforcement point for all local AI client traffic to
FreeInference. Every physical FI request from this machine should pass
through this gateway.

Architecture:
    Claude Code ──┐
    Codex ────────┤
    OpenCode ─────┤──→ FI Gateway (127.0.0.1:18769) ──→ FreeInference
    other ────────┘

The gateway provides:
    - Global admission control (one shared inflight budget)
    - Account-wide 429 cooldown (one client's 429 affects all)
    - 5xx circuit-breaking (degraded state reduces concurrency)
    - Fair queueing between clients
    - Adaptive backpressure and paced recovery
    - Full observability

API dialects supported:
    - OpenAI-compatible: POST /v1/chat/completions
    - Anthropic-compatible: POST /v1/messages
    - Models listing: GET /v1/models (both dialects)

Usage:
    python3 fi_gateway.py [--port 18769] [--upstream https://freeinference.org]
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import http.client
import json
import os
import random
import re
import select
import socket
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
import zlib
from collections import OrderedDict, defaultdict, deque
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Iterator, List, Optional, Tuple
from urllib.parse import urlsplit


# ActiveTab gives model requests 30 seconds end to end. Keep gateway admission
# below that deadline so clients receive an actionable gateway result before
# their own timer expires. This applies only to queue admission; upstream
# generation and visual streams retain their independent longer deadlines.
ACTIVE_CLIENT_DEADLINE_SECONDS = 30.0
QUEUE_DEADLINE_MARGIN_SECONDS = 5.0
MAX_GATEWAY_QUEUE_WAIT_SECONDS = (
    ACTIVE_CLIENT_DEADLINE_SECONDS - QUEUE_DEADLINE_MARGIN_SECONDS
)


# --- shared runaway/no-progress guard -------------------------------------
# Classification, fingerprinting, retry policy and the wasted-work fuse live in
# the reusable `runaway_guard` package. This gateway is a thin consumer: it owns
# transport, request lifecycle, retry execution, 503 serialization and logging,
# and delegates every "is this real work?" decision to the shared core.
#
# Resolved by path so the gateway keeps working when the package is present in
# a sibling checkout but not installed.
def _load_runaway_guard():
    import importlib
    import importlib.util
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.environ.get("RUNAWAY_GUARD_HOME", ""),
        os.path.join(os.path.dirname(here), "runaway_guard"),
        here,
    ]
    for candidate in candidates:
        if not candidate:
            continue
        init = os.path.join(candidate, "runaway_guard", "__init__.py")
        if not os.path.isfile(init):
            init = os.path.join(candidate, "__init__.py")
            if not os.path.isfile(init):
                continue
            spec = importlib.util.spec_from_file_location(
                "runaway_guard", init,
                submodule_search_locations=[candidate])
        else:
            spec = importlib.util.spec_from_file_location(
                "runaway_guard", init,
                submodule_search_locations=[os.path.dirname(init)])
        if spec is None or spec.loader is None:
            continue
        module = importlib.util.module_from_spec(spec)
        sys.modules["runaway_guard"] = module
        try:
            spec.loader.exec_module(module)
        except Exception:
            sys.modules.pop("runaway_guard", None)
            continue
        return module
    return None


_RG = _load_runaway_guard()
_GuardBridge = None
if _RG is not None:
    # Subpackages are not attributes of the package until imported explicitly.
    import importlib as _importlib
    try:
        _rg_core = _importlib.import_module("runaway_guard.core")
        _rg_compat = _importlib.import_module("runaway_guard.compat")
        _GuardBridge = _rg_compat.GuardBridge
        _GuardConfig = _rg_core.GuardConfig
        _NoProgressBudget = _rg_core.NoProgressBudget
        _RetryPolicy = _rg_core.RetryPolicy
        _Effect = _rg_core.Effect
    except Exception:
        # The shared guard is optional. Without it the gateway keeps its
        # pre-existing behaviour rather than refusing to start.
        _RG = None
        _GuardBridge = None

#: True when the reusable guard is active. When False the gateway falls back to
#: its legacy inline classification path.
GUARD_ENABLED = _GuardBridge is not None


# ===========================================================================
# Configuration
# ===========================================================================


def parse_upstream_spec(spec: str) -> Dict[str, str]:
    """Parse ``name=url,name=url`` into an ordered route table.

    Malformed entries are dropped rather than failing startup: a bad route name
    simply never becomes selectable, and the primary upstream keeps serving.
    Blank names and URLs are rejected, and duplicate names keep the first
    value so the table stays deterministic.
    """
    routes: Dict[str, str] = {}
    for chunk in (spec or "").split(","):
        chunk = chunk.strip()
        if not chunk or "=" not in chunk:
            continue
        name, _, url = chunk.partition("=")
        name = name.strip()
        url = url.strip().rstrip("/")
        if not name or not url:
            continue
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", name):
            continue
        if name not in routes:
            routes[name] = url
    return routes


@dataclass(frozen=True)
class ClientCredential:
    """One operator-managed client credential for authenticated identity mode."""

    name: str
    secret: str


#: Header carrying the gateway client credential. Distinct from the FI upstream
#: API key, and stripped before the request is forwarded upstream.
GATEWAY_CREDENTIAL_HEADER = "X-FI-Gateway-Credential"


def parse_client_credentials(raw: str) -> Tuple[ClientCredential, ...]:
    """Parse comma-separated ``name:secret`` pairs.

    Raises ``ValueError`` on a malformed entry so a typo in the operator
    configuration fails at startup instead of silently disabling authentication.
    """
    credentials: List[ClientCredential] = []
    seen_names = set()
    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue
        name, separator, secret = entry.partition(":")
        name = name.strip()
        if not separator or not name or not secret:
            raise ValueError(
                "FI_GW_CLIENT_CREDENTIALS entries must be 'name:secret' pairs"
            )
        if name in seen_names:
            raise ValueError(f"duplicate client credential name {name!r}")
        seen_names.add(name)
        credentials.append(ClientCredential(name=name, secret=secret))
    return tuple(credentials)


@dataclass
class GatewayConfig:
    """All limits configurable via environment variables (FI_GW_* prefix)."""

    # --- Network ---
    port: int = 18769
    bind: str = "127.0.0.1"
    upstream: str = "https://freeinference.org"
    provider_id: str = "freeinference"
    #: Secondary environments served by this listener, mapping an environment
    #: name to its upstream base URL. Configured via ``FI_GW_UPSTREAMS`` as
    #: ``name=url,name=url``; an environment called ``staging`` is then reachable
    #: under ``/staging/v1/...`` while the primary stays on ``/v1/...``.
    #: The environment is selected ONLY by path prefix, never by request header
    #: or body, so a client cannot relabel a request into another environment.
    #: Each environment owns its own AdmissionController, so a 429, a degraded
    #: 5xx streak, or an open circuit in one environment cannot throttle or open
    #: circuits against another.
    upstreams: Dict[str, str] = field(default_factory=dict)

    # --- Concurrency ---
    max_concurrent_global: int = 8
    max_concurrent_per_client: int = 4
    # FI is treated as one-request-at-a-time per model initially. The
    # controller may grow this toward model_max_concurrent (or the global
    # ceiling when that is zero) after stable upstream signals.
    max_concurrent_per_model: int = 1
    model_max_concurrent: int = 0
    degraded_max_concurrent: int = 2
    cooldown_max_concurrent: int = 1

    # --- Queue ---
    max_queue_size: int = 64
    max_queue_wait_seconds: float = MAX_GATEWAY_QUEUE_WAIT_SECONDS
    #: Queued tickets one client may hold. Independent of
    #: ``max_concurrent_per_client``: a client with nothing in flight can
    #: otherwise occupy most of the shared queue and starve the rest.
    #:
    #: These are COOPERATIVE fairness limits, not process isolation: the label is
    #: caller-supplied, so a client can mint a new identity per request and take a
    #: fresh budget. The enforced protection against that is the global and
    #: per-model concurrency and queue limits.
    max_queued_per_client: int = 16
    #: Identity mode. ``cooperative`` (default) validates the caller's label and
    #: uses it as a grouping hint among cooperating local clients. ``authenticated``
    #: discards the caller's label and resolves identity from a gateway credential
    #: verified server-side, so a caller cannot mint a new identity by changing
    #: its label. A missing or invalid credential is rejected rather than falling
    #: back to cooperative mode.
    client_identity_mode: str = "cooperative"
    #: Operator-managed ``name:secret`` pairs, separate from the FI upstream key.
    #: Never logged, and stripped before forwarding upstream.
    client_credentials: Tuple[ClientCredential, ...] = ()
    #: Bound on the historical per-client request-total dictionary. Statistics
    #: may be evicted to honour this; active admission state never is.
    max_client_history: int = 256

    # --- 429 cooldown ---
    cooldown_base_seconds: float = 5.0
    cooldown_max_seconds: float = 120.0
    cooldown_multiplier: float = 2.0
    cooldown_jitter: float = 0.1
    rate_limit_streak_reset_seconds: float = 300.0

    # --- 5xx circuit-breaking ---
    circuit_breaker_threshold: int = 3
    circuit_breaker_window_seconds: float = 10.0
    long_failure_window_seconds: float = 180.0
    long_failure_threshold: int = 2
    circuit_breaker_recovery_seconds: float = 30.0
    circuit_breaker_max_recovery_seconds: float = 300.0
    circuit_breaker_probe_max: int = 1
    #: After this many OPEN->HALF_OPEN->OPEN cycles with no intervening success,
    #: the breaker is force-closed and given one clean probe. Without it a
    #: breaker whose probes keep failing oscillates indefinitely and the
    #: gateway never returns to serving a model that has in fact recovered.
    circuit_breaker_max_open_cycles: int = 3

    # --- Adaptive backpressure ---
    adaptive_probe_concurrency: int = 1
    adaptive_recovery_step: int = 1
    adaptive_recovery_interval_seconds: float = 5.0
    #: Latency-driven contraction compares the EWMA against a rolling median of
    #: recent samples instead of the first sample ever observed. A fixed
    #: first-sample baseline treats a legitimately heavier workload as
    #: anomalous, and -- while the measured latency still included the gateway
    #: queue wait -- let queue congestion halve the very limit that caused it.
    #: The minimum sample count keeps an early outlier from deciding alone.
    latency_baseline_window: int = 32
    latency_baseline_min_samples: int = 8
    latency_contraction_ratio: float = 2.0
    #: Minimum seconds between latency-triggered contractions of one model.
    #: Without a hold-down, a heavy-tailed latency distribution re-triggers the
    #: contraction on nearly every completion and the limit cannot settle.
    latency_contraction_hold_seconds: float = 10.0
    #: A single model's 5xx streak must not degrade the whole environment.
    #: Environment-wide degradation requires failures spanning at least this
    #: many distinct models (or unattributed failures reaching the breaker
    #: threshold), so one unhealthy route cannot remove capacity from the rest.
    environment_degradation_min_models: int = 2

    # --- Request limits ---
    max_body_size: int = 64 * 1024 * 1024  # 64 MiB
    # ``upstream_timeout`` is the hard lifecycle deadline. The narrower
    # deadlines preserve healthy long streams while bounding stalls.
    upstream_timeout: float = 600.0
    # Healthy long generations can be silent for >30s while the provider works.
    # Keep this above FI's observed ~125s shared disconnect boundary so the
    # gateway does not preempt a healthy slow stream.
    client_timeout: float = 150.0  # compatibility alias: read-idle timeout
    connect_timeout: float = 30.0
    response_header_timeout: float = 30.0
    first_byte_timeout: float = 30.0
    read_idle_timeout: float = 150.0
    stream_overall_timeout: float = 600.0
    sse_read_size: int = 16 * 1024

    # --- Retry budgets by size ---
    chars_per_token: float = 3.5
    small_threshold: int = 16_000
    medium_threshold: int = 64_000
    large_threshold: int = 128_000
    max_retries_small: int = 4
    max_retries_medium: int = 3
    max_retries_large: int = 2
    max_retries_very_large: int = 1
    retry_base_seconds: float = 1.0
    retry_max_seconds: float = 30.0
    retry_jitter: float = 0.1
    retry_total_seconds: float = 60.0

    # --- Stub / warmup detection (provider semantic failures) ---
    # A provider may return a well-formed terminal event whose assistant output
    # carries no real work (e.g. "the model is starting up"). Such a response is
    # structurally valid, so transport-level SSE validation cannot catch it.
    # These knobs classify it as a transient provider failure instead.
    stub_detection_enabled: bool = True
    # Provider-specific warmup phrase matching. Separately toggleable from the
    # generic structural detector below so phrase lists can be retired without
    # losing the unknown-phrasing backstop.
    stub_phrase_detection_enabled: bool = True
    # Generic no-progress detector: a large prompt answered with no usable
    # assistant text. This is the provider-agnostic tier -- it catches future
    # stub phrasings nobody has enumerated, and is what the runaway fuse
    # ultimately bills against.
    stub_empty_detection_enabled: bool = True
    stub_min_text_chars: int = 1
    stub_large_prompt_tokens: int = 32_000
    stub_retry_budget: int = 2

    # --- Runaway-token fuse ---
    # Counts input tokens only on attempts classified as transient/no-progress,
    # reset whenever real progress is observed. Deliberately NOT keyed on
    # cumulative session usage: a long productive session may legitimately
    # accumulate a very large total.
    fuse_enabled: bool = True
    fuse_wasted_token_budget: int = 4_000_000
    fuse_reset_seconds: float = 900.0
    # Backstop tier. A recognised stub is already bounded by stub_retry_budget
    # at 2-3 attempts, so this much smaller budget only has to catch cases the
    # classifier missed. Keeping it near the size of a few large prompts means
    # an unrecognised pathology is stopped quickly rather than after megabytes.
    fuse_backstop_token_budget: int = 2_000_000
    # The fuse's own no-progress signal is always on by design; this only
    # controls the token threshold it uses.
    fuse_large_prompt_tokens: int = 32_000
    #: Maximum consecutive non-progressing provider attempts before the shared
    #: guard's last-resort fuse trips. Kept well above stub_retry_budget so the
    #: classifier/retry path is the primary control and the fuse is a backstop.
    fuse_max_attempts: int = 12

    # --- Logging ---
    log_file: str = ""
    log_enabled: bool = True

    @classmethod
    def from_env(cls) -> "GatewayConfig":
        return cls(
            port=int(os.environ.get("FI_GW_PORT", "18769")),
            bind=os.environ.get("FI_GW_BIND", "127.0.0.1"),
            upstream=os.environ.get("FI_GW_UPSTREAM", "https://freeinference.org"),
            provider_id=os.environ.get("FI_GW_PROVIDER_ID", "freeinference"),
            upstreams=parse_upstream_spec(os.environ.get("FI_GW_UPSTREAMS", "")),
            max_concurrent_global=int(os.environ.get("FI_GW_MAX_CONCURRENT", "8")),
            max_concurrent_per_client=int(os.environ.get("FI_GW_MAX_PER_CLIENT", "4")),
            max_concurrent_per_model=int(os.environ.get("FI_GW_MAX_PER_MODEL", "1")),
            model_max_concurrent=int(os.environ.get("FI_GW_MODEL_CEILING", "0")),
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
            max_queue_wait_seconds=float(os.environ.get(
                "FI_GW_MAX_QUEUE_WAIT", str(MAX_GATEWAY_QUEUE_WAIT_SECONDS))),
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
            retry_total_seconds=float(os.environ.get("FI_GW_RETRY_TOTAL", "60")),
            max_body_size=int(os.environ.get("FI_GW_MAX_BODY", str(64 * 1024 * 1024))),
            upstream_timeout=float(os.environ.get("FI_GW_TIMEOUT", "600")),
            client_timeout=float(os.environ.get("FI_GW_CLIENT_TIMEOUT", "150")),
            connect_timeout=float(os.environ.get("FI_GW_CONNECT_TIMEOUT", "30")),
            response_header_timeout=float(os.environ.get("FI_GW_RESPONSE_HEADER_TIMEOUT", "30")),
            first_byte_timeout=float(os.environ.get("FI_GW_FIRST_BYTE_TIMEOUT", "30")),
            read_idle_timeout=float(os.environ.get("FI_GW_READ_IDLE_TIMEOUT", "150")),
            stream_overall_timeout=float(os.environ.get("FI_GW_STREAM_TIMEOUT", "600")),
            sse_read_size=int(os.environ.get("FI_GW_SSE_READ_SIZE", str(16 * 1024))),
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
        )


def _guard_budget(config: GatewayConfig):
    """Translate gateway config into the shared guard's wasted-work budget."""
    if _NoProgressBudget is None:
        return None
    return _NoProgressBudget(
        max_wasted_input_tokens=config.fuse_backstop_token_budget,
        max_no_progress_attempts=config.fuse_max_attempts,
        reset_after_seconds=config.fuse_reset_seconds,
    )


def validate_gateway_config(config: GatewayConfig) -> str:
    """Validate the single configured route before opening the listener."""
    if not (1 <= config.port <= 65535):
        raise ValueError("gateway port must be between 1 and 65535")
    if config.bind not in {"127.0.0.1", "::1", "localhost"}:
        raise ValueError("non-loopback gateway binding requires an explicitly authenticated deployment")
    if not config.provider_id.strip():
        raise ValueError("FI_GW_PROVIDER_ID must be nonempty")
    if config.client_identity_mode not in {"cooperative", "authenticated"}:
        raise ValueError(
            "FI_GW_CLIENT_IDENTITY_MODE must be 'cooperative' or 'authenticated'"
        )
    if config.client_identity_mode == "authenticated" and not config.client_credentials:
        raise ValueError(
            "authenticated identity mode requires FI_GW_CLIENT_CREDENTIALS"
        )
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
    for name in (
        "upstream_timeout", "client_timeout", "connect_timeout",
        "response_header_timeout", "first_byte_timeout", "read_idle_timeout", "stream_overall_timeout",
    ):
        if getattr(config, name) <= 0:
            raise ValueError(f"{name} must be positive")
    if config.sse_read_size <= 0:
        raise ValueError("SSE read size must be positive")
    endpoint = endpoint_id_from_url(config.upstream)
    # Every configured environment must be a distinct credential-free identity,
    # so two environments can never share circuit state.
    envs = resolve_environments(config)
    validate_route_identities([
        {"model": "__catalog__", "provider": name, "endpoint": endpoint_id_from_url(url)}
        for name, url in envs.items()
    ])
    return endpoint


@dataclass(frozen=True)
class RouteContext:
    """Immutable result of resolving a request's environment.

    Resolved exactly once at request entry, before any forwarding or retry
    work, so no retry, failover, or streaming handler can reinterpret the
    destination or substitute another environment.

    ``forwarded_path`` is the upstream path with the local environment prefix
    removed, so the same model ID is valid in either environment and the
    environment is chosen only by the local path prefix.
    """

    environment: str
    upstream_root: str
    forwarded_path: str

    def __post_init__(self) -> None:
        # Derive the credential-free endpoint identity here so logs and
        # circuits never see a credential-bearing URL.
        object.__setattr__(self, "endpoint", endpoint_id_from_url(self.upstream_root))

    endpoint: str = ""


#: Local path prefix that selects the primary environment. Requests under this
#: prefix keep exactly their previous target and authentication behaviour.
PRIMARY_PREFIX = "/v1"
#: Local path prefix for the Anthropic-compatible surface of the primary
#: environment, preserved so existing clients are unaffected.
PRIMARY_ANTHROPIC_PREFIX = "/anthropic/v1"


def parse_upstream_spec(spec: str) -> Dict[str, str]:
    """Parse ``name=url,name=url`` into an ordered environment table.

    Malformed entries are dropped rather than failing startup: a bad name
    simply never becomes selectable, and the primary environment keeps serving.
    Blank names and URLs are rejected, and duplicate names keep the first value
    so the table stays deterministic.
    """
    routes: Dict[str, str] = {}
    for chunk in (spec or "").split(","):
        chunk = chunk.strip()
        if not chunk or "=" not in chunk:
            continue
        name, _, url = chunk.partition("=")
        name = name.strip()
        url = url.strip().rstrip("/")
        if not name or not url:
            continue
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", name):
            continue
        if name not in routes:
            routes[name] = url
    return routes


def resolve_environments(config: GatewayConfig) -> Dict[str, str]:
    """Environment table: the primary environment plus every configured extra.

    The primary environment is always present under ``provider_id``, so a
    single-upstream deployment is unchanged. A secondary name colliding with
    ``provider_id`` is skipped so one env edit cannot silently redirect the
    primary environment.
    """
    envs: Dict[str, str] = {config.provider_id: config.upstream}
    for name, upstream in (config.upstreams or {}).items():
        if name == config.provider_id:
            continue
        envs[name] = upstream
    return envs


#: Per-environment limit overrides. Each entry maps an ``FI_GW_<NAME>_<SUFFIX>``
#: variable to the GatewayConfig field it overrides. Environments otherwise share
#: one GatewayConfig object (see the controller loop in ``main``), so a slower
#: upstream gets exactly the same slots as a fast one -- two endpoints with one
#: scheduler policy. These overrides give an environment its own policy without a
#: second config object or a second process.
ENVIRONMENT_SETTING_SUFFIXES: Dict[str, str] = {
    "MAX_CONCURRENT": "max_concurrent_global",
    "MAX_PER_MODEL": "max_concurrent_per_model",
    "MODEL_CEILING": "model_max_concurrent",
    "MAX_QUEUE_WAIT": "max_queue_wait_seconds",
    "DEGRADED_MAX": "degraded_max_concurrent",
    "COOLDOWN_MAX_CONCURRENT": "cooldown_max_concurrent",
    "COOLDOWN_MAX_SECONDS": "cooldown_max_seconds",
    "LATENCY_RATIO": "latency_contraction_ratio",
    "LATENCY_HOLD": "latency_contraction_hold_seconds",
    "DEGRADE_MIN_MODELS": "environment_degradation_min_models",
    "MAX_QUEUED_PER_CLIENT": "max_queued_per_client",
    "MAX_CLIENT_HISTORY": "max_client_history",
    "CLIENT_IDENTITY_MODE": "client_identity_mode",
}


def environment_overrides(name: str, config: GatewayConfig) -> Dict[str, Any]:
    """Overrides for one environment, read from ``FI_GW_<NAME>_<SETTING>``.

    ``<NAME>`` is the environment name uppercased with hyphens replaced by
    underscores (environment names may contain hyphens, env var names cannot).
    A variable that is unset or empty is ignored, so an environment with no
    settings inherits the shared config unchanged. The type is taken from the
    existing field value, so an unparseable value is dropped rather than
    crashing startup.
    """
    prefix = f"FI_GW_{name.upper().replace('-', '_')}_"
    overrides: Dict[str, Any] = {}
    for suffix, field_name in ENVIRONMENT_SETTING_SUFFIXES.items():
        raw = os.environ.get(prefix + suffix)
        if raw is None or raw == "":
            continue
        current = getattr(config, field_name)
        if isinstance(current, bool):
            continue
        if isinstance(current, int):
            try:
                value: Any = int(raw)
            except ValueError:
                continue
        elif isinstance(current, float):
            try:
                value = float(raw)
            except ValueError:
                continue
        else:
            value = raw
        overrides[field_name] = value
    return overrides


def _validate_environment_config(config: GatewayConfig, environment: str) -> None:
    """Validate one environment's effective configuration before it is installed.

    ``environment_overrides`` applies ``dataclasses.replace`` AFTER the base
    config has been validated, so an override that parses but is out of range --
    a negative queue allowance, a zero ceiling -- would otherwise be installed
    silently and surface only as surprising runtime behaviour. Every rejection
    names the environment and the field.
    """
    checks = (
        ("max_concurrent_global", lambda v: v >= 1),
        ("max_concurrent_per_model", lambda v: v >= 0),
        ("model_max_concurrent", lambda v: v >= 0),
        ("degraded_max_concurrent", lambda v: v >= 0),
        ("cooldown_max_concurrent", lambda v: v >= 0),
        ("max_queue_size", lambda v: v >= 1),
        ("max_queued_per_client", lambda v: v >= 1),
        ("max_client_history", lambda v: v >= 1),
        ("client_identity_mode", lambda v: v in {"cooperative", "authenticated"}),
        ("max_queue_wait_seconds", lambda v: v > 0),
        ("latency_contraction_ratio", lambda v: v > 0),
        ("latency_contraction_hold_seconds", lambda v: v >= 0),
    )
    for field, allowed in checks:
        value = getattr(config, field)
        if not allowed(value):
            raise ValueError(
                f"environment={environment} {field}={value!r} is outside the allowed range"
            )


def build_controllers(config: GatewayConfig) -> Dict[str, AdmissionController]:
    """One controller per environment, each carrying that environment's own config.

    Environments share a single GatewayConfig by default, which gives them
    separate circuits, cooldowns and rate-limit state but ONE concurrency policy.
    ``FI_GW_<NAME>_<SETTING>`` overrides give an environment its own limits;
    only the variables actually set are overridden, so an environment with no
    settings behaves exactly as before.
    """
    controllers: Dict[str, AdmissionController] = {}
    for name, upstream in resolve_environments(config).items():
        route = RouteContext(
            environment=name, upstream_root=upstream, forwarded_path="/"
        )
        overrides = environment_overrides(name, config)
        environment_config = replace(config, **overrides) if overrides else config
        # The base config was validated before this point; an override can still
        # have moved a limit out of range, so validate the effective config too.
        _validate_environment_config(environment_config, name)
        controllers[name] = AdmissionController(environment_config, route=route)
        print(
            f"[fi-gateway] environment={name} endpoint={route.endpoint}"
            + (f" overrides={overrides}" if overrides else ""),
            file=sys.stderr,
        )
    return controllers


class RouteResolutionError(ValueError):
    """Raised when the requested environment is unknown or not configured."""

    def __init__(self, environment: str, reason: str = "unknown environment"):
        self.environment = environment
        self.reason = reason
        super().__init__(f"{reason}: {environment!r}")


def resolve_route(path: str, config: GatewayConfig) -> RouteContext:
    """Resolve the environment for one local request path.

    Selection is by explicit local path prefix only. A path naming an
    environment that is not configured raises RouteResolutionError so the
    request fails locally; it is never forwarded to another environment. A
    path with no environment prefix belongs to the primary environment and is
    forwarded unchanged, preserving existing production clients exactly.
    """
    # Match on the pathname, but carry the original query text through as an
    # opaque suffix. Parsing and rebuilding a query changes valid request
    # targets (duplicate keys, blank values, escapes, ordering, and bare '?').
    request_target = path or ""
    pathname, separator, raw_query = request_target.partition("?")
    query_suffix = f"?{raw_query}" if separator else ""
    environments = resolve_environments(config)

    # Environment prefixes are only recognised when followed by /v1, so a
    # configured environment can never shadow the primary /v1 or /anthropic
    # surfaces by matching a longer unrelated path.
    for name in config.upstreams or {}:
        if name == config.provider_id:
            continue
        for prefix in (f"/{name}/v1", f"/{name}/anthropic/v1"):
            if pathname == prefix or pathname.startswith(prefix + "/"):
                forwarded = pathname[len(f"/{name}"):] or "/"
                return RouteContext(
                    environment=name,
                    upstream_root=environments[name],
                    forwarded_path=(forwarded or "/") + query_suffix,
                )

    if pathname in (PRIMARY_PREFIX, PRIMARY_ANTHROPIC_PREFIX) or pathname.startswith(
        PRIMARY_PREFIX + "/"
    ) or pathname.startswith(PRIMARY_ANTHROPIC_PREFIX + "/") or pathname.startswith("/anthropic/"):
        return RouteContext(
            environment=config.provider_id,
            upstream_root=config.upstream,
            forwarded_path=request_target,
        )

    # An explicit but unrecognised environment prefix fails locally rather than
    # falling back to the primary environment: silently serving a staging
    # request from production (or vice versa) is a cross-environment leak.
    candidate = pathname.strip("/").split("/", 1)[0]
    if candidate and candidate not in environments and not pathname.startswith("/__fi_gateway"):
        if len(candidate) <= 64 and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", candidate):
            known = sorted(environments)
            raise RouteResolutionError(
                candidate,
                f"unknown environment {candidate!r} (configured: {', '.join(known)})",
            )

    return RouteContext(
        environment=config.provider_id,
        upstream_root=config.upstream,
        forwarded_path=request_target,
    )


# ===========================================================================
# Token estimation
# ===========================================================================


# The FI API validator does not accept the ECMAScript-style Unicode property
# escapes that Claude Code includes in a few tool schemas (for example,
# ``\\p{Cc}``). Remove only those unsupported escapes while preserving the
# surrounding schema constraints so edit tools remain usable upstream.
UNSUPPORTED_UNICODE_PROPERTY = re.compile(r"\\[pP]\{[^{}]+\}")


def sanitize_unsupported_schema_patterns(body: bytes) -> "Tuple[bytes, int]":
    """Make tool-schema regex patterns compatible with the FI API validator."""
    try:
        request = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return body, 0

    if not isinstance(request, dict):
        return body, 0

    changed = 0

    def visit(value):
        nonlocal changed
        if isinstance(value, dict):
            pattern = value.get("pattern")
            if isinstance(pattern, str):
                sanitized = UNSUPPORTED_UNICODE_PROPERTY.sub("", pattern)
                if sanitized != pattern:
                    value["pattern"] = sanitized
                    changed += 1
            for item in value.values():
                visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    visit(request)
    if not changed:
        return body, 0
    try:
        return json.dumps(request, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), changed
    except (TypeError, ValueError):
        return body, 0


# ---------------------------------------------------------------------------
# Stable route identity and failure classification
# ---------------------------------------------------------------------------


def canonical_model_id(model: Any) -> str:
    """Resolve only the known client context decoration at the gateway edge.

    The canonical model ID is otherwise opaque. In particular, do not split,
    replace, or derive it from a provider/URL suffix: ``glm-5.3-flash`` and
    ``glm-5.3-flashstream`` are distinct IDs and must remain so.
    """
    if not isinstance(model, str):
        return ""
    model = model.strip()
    if not model:
        return ""
    decorated = re.match(r"^(.*)\[([^\[\]\r\n]{1,32})\]$", model)
    return decorated.group(1) or model if decorated else model


def endpoint_id_from_url(url: str) -> str:
    """Return a non-secret endpoint identity suitable for logs and breakers."""
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("upstream must be an HTTP(S) URL with a hostname")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("credential-bearing upstream URLs are not allowed")
    host = parsed.hostname.lower()
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = parsed.port
    default_port = 443 if parsed.scheme == "https" else 80
    port_part = f":{port}" if port and port != default_port else ""
    path = parsed.path.rstrip("/") or "/"
    return f"{parsed.scheme}://{host}{port_part}{path}"


def build_circuit_id(model_id: str, provider_id: str, endpoint_id: str) -> str:
    """Build a collision-resistant, credential-free structured circuit ID."""
    values = (model_id, provider_id, endpoint_id)
    if any(not isinstance(value, str) or not value.strip() for value in values):
        raise ValueError("model, provider, and endpoint IDs must be nonempty")
    return json.dumps(
        {"endpoint": endpoint_id, "model": model_id, "provider": provider_id},
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    )


def validate_route_identities(routes) -> List[str]:
    """Reject duplicate structured route identities before serving traffic."""
    identities = []
    seen = set()
    for route in routes:
        circuit_id = build_circuit_id(
            route["model"], route["provider"], route["endpoint"]
        )
        if circuit_id in seen:
            raise ValueError(f"duplicate circuit identity for route {circuit_id}")
        seen.add(circuit_id)
        identities.append(circuit_id)
    return identities


#: Body markers identifying an edge/WAF rejection rather than a provider
#: authentication failure. Cloudflare emits 403 with "error code: 1010" (its
#: browser-integrity/bot block) for requests it refuses at the edge, *before*
#: the origin ever evaluates the credential. Reading that as an authentication
#: failure is doubly wrong: it reports a valid key as invalid, and an auth
#: failure is charged against provider health, so a few blocked client requests
#: can open circuits against a perfectly healthy upstream.
EDGE_REJECTION_MARKERS: Tuple[str, ...] = (
    "error code: 1010",
    "error code: 1020",
    "error code: 1006",
    "cf-error",
    "cloudflare",
    "attention required",
    "just a moment",
    "access denied",
    "request blocked",
    "bot management",
    "captcha",
    "are you a robot",
)


def classify_failure(
    status: int,
    detail: str = "",
    headers: Optional[Dict[str, str]] = None,
) -> str:
    """
    Classify an upstream result without treating every error as outage.

    Separates three conditions that all arrive as HTTP 403 but need different
    handling: ``edge_rejection`` (a WAF refused us; our credential is fine and
    the *client* is at fault), ``authentication`` (the provider evaluated our
    credential and refused it), and ``rate_limited`` (throttling).
    """
    lowered = (detail or "").lower()
    normalized = {str(k).lower(): str(v) for k, v in (headers or {}).items()}

    if status in (401, 403):
        for marker in EDGE_REJECTION_MARKERS:
            if marker in lowered:
                return "edge_rejection"
        if "cf-ray" in normalized or "cf-mitigated" in normalized:
            return "edge_rejection"
        if normalized.get("server", "").lower().startswith("cloudflare"):
            return "edge_rejection"

    if status == 429 or "rate limit" in lowered or "too many requests" in lowered:
        return "rate_limited"
    if status in (401, 403) or "authentication" in lowered or "unauthorized" in lowered:
        return "authentication"
    if (
        "allcircuitsopenerror" in lowered
        or "all provider circuits" in lowered
        or "keypoolexhausted" in lowered
    ):
        return "provider_route_exhausted"
    if status == 404 and ("model" in lowered or "not found" in lowered):
        return "model_unavailable"
    if status in (500, 502, 503, 504):
        return "upstream_5xx"
    if status == 408 or "timeout" in lowered or "timed out" in lowered:
        return "timeout"
    if "ssl" in lowered or "tls" in lowered:
        return "tls"
    if "connection reset" in lowered or "broken pipe" in lowered:
        return "connection"
    if status == 0:
        return "transport"
    if 400 <= status < 500:
        return "client_request"
    return ""


def retry_after_seconds(value: Optional[str], now: Optional[float] = None) -> Optional[float]:
    """Parse both Retry-After delta-seconds and HTTP-date forms."""
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            date = date.astimezone()
        return max(0.0, date.timestamp() - (time.time() if now is None else now))
    except (TypeError, ValueError, OverflowError):
        return None


def rate_limit_scope(headers: Dict[str, str]) -> str:
    """Return provider-declared scope, preserving unknown when not supplied."""
    normalized = {str(k).lower(): v for k, v in headers.items()}
    declared = (normalized.get("x-ratelimit-scope") or normalized.get("ratelimit-scope") or "").lower()
    if declared in {"model", "route", "per-model", "model-scoped"}:
        return "model"
    if declared in {"account", "global", "account-wide", "provider"}:
        return "account"
    return "unknown"


def rate_limit_scope_source(headers: Dict[str, str], body_scope: str = "") -> str:
    """Describe whether the provider explicitly identified throttle scope."""
    if rate_limit_scope(headers) != "unknown":
        return "header"
    if body_scope in {"account", "model"}:
        return "body"
    return "unknown"


def _safe_provider_identifier(value: Any, limit: int = 96) -> str:
    """Keep only short, structured provider codes suitable for diagnostics."""
    if not isinstance(value, str):
        return ""
    value = value.strip()
    if not value or len(value) > limit or not re.fullmatch(r"[A-Za-z0-9_.:-]+", value):
        return ""
    return value


def safe_rate_limit_metadata(headers: Dict[str, str], error_body: bytes) -> Dict[str, Any]:
    """Extract allowlisted error fields without retaining provider prose/body."""
    payload: Dict[str, Any] = {}
    try:
        decoded = json.loads(error_body[:65_536].decode("utf-8", errors="strict"))
        if isinstance(decoded, dict):
            payload = decoded
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        pass
    error = payload.get("error")
    if not isinstance(error, dict):
        error = {}
    body_scope = (error.get("scope") or payload.get("scope") or "")
    body_scope = body_scope.lower() if isinstance(body_scope, str) else ""
    if body_scope in {"global", "account-wide", "provider"}:
        body_scope = "account"
    if body_scope in {"route", "per-model", "model-scoped"}:
        body_scope = "model"
    if body_scope not in {"account", "model"}:
        body_scope = ""
    request_id = ""
    normalized = {str(key).lower(): value for key, value in headers.items()}
    for key in ("x-request-id", "x-upstream-request-id", "request-id"):
        request_id = _safe_provider_identifier(normalized.get(key, ""), 160)
        if request_id:
            break
    scope = rate_limit_scope(headers)
    if scope == "unknown" and body_scope:
        scope = body_scope
    return {
        "provider_error_code": _safe_provider_identifier(
            error.get("code") or payload.get("code")),
        "provider_error_type": _safe_provider_identifier(
            error.get("type") or payload.get("type")),
        "upstream_request_id": request_id,
        "rate_limit_scope": scope,
        "rate_limit_scope_source": rate_limit_scope_source(headers, body_scope),
    }


def retry_after_from_headers(headers: Dict[str, str]) -> Optional[str]:
    """Case-insensitively derive delay from Retry-After or reset metadata."""
    normalized = {str(key).lower(): value for key, value in headers.items()}
    retry_after = normalized.get("retry-after")
    if retry_after:
        return retry_after
    reset = normalized.get("x-ratelimit-reset")
    if not reset:
        return None
    try:
        value = float(reset)
    except (TypeError, ValueError):
        return None
    # Providers commonly send either an epoch timestamp or a relative delay.
    delay = value - time.time() if value > time.time() else value
    return str(max(0.0, delay))
def join_upstream_url(base: str, path: str) -> str:
    """Join a configured base and request path without duplicating /anthropic."""
    base = base.rstrip("/")
    if base.endswith("/anthropic") and path.startswith("/anthropic/"):
        path = path[len("/anthropic"):]
    return base + path


class RouteCircuit:
    """State for one model/provider/endpoint route.

    The admission controller owns the lock around this object. 429 and
    authentication failures are deliberately not passed here; they have
    separate suppression/error semantics.
    """

    def __init__(self, config: "GatewayConfig", circuit_id: str, model: str,
                 provider: str, endpoint: str, clock=None):
        self.config = config
        self.circuit_id = circuit_id
        self.model = model
        self.provider = provider
        self.endpoint = endpoint
        self._clock = clock or time.monotonic
        self.state = "CLOSED"
        self.failures: deque = deque()
        self.long_failures: deque = deque()
        self.opened_at = 0.0
        self.next_probe_at = 0.0
        self.half_open_at = 0.0
        self.half_open_probes = 0
        self.open_count = 0
        self.last_failure_category = ""
        self.last_failure_status = 0
        self.last_failure_at = 0.0
        self.last_success_at = 0.0
        self.previous_state = ""
        self.last_transition_at = 0.0
        self.last_transition_reason = ""

    def _transition(self, state: str, now: float, reason: str):
        if self.state != state:
            self.previous_state = self.state
            self.state = state
            self.last_transition_at = now
            self.last_transition_reason = reason

    def _prune(self, now: float):
        cutoff = now - self.config.circuit_breaker_window_seconds
        while self.failures and self.failures[0] <= cutoff:
            self.failures.popleft()
        long_cutoff = now - self.config.long_failure_window_seconds
        while self.long_failures and self.long_failures[0] <= long_cutoff:
            self.long_failures.popleft()

    def can_attempt(self, now: float) -> bool:
        self._prune(now)
        if self.state == "OPEN":
            if now < self.next_probe_at:
                return False
            # Flapping guard. A breaker that has opened and re-opened this many
            # times with no success in between is not converging -- it is
            # oscillating, and each cycle keeps the route unavailable. Force it
            # closed and hand out one clean probe so a genuinely recovered
            # provider can serve traffic again. Real failures will re-open it
            # immediately, which is correct and self-limiting.
            if self.open_count >= self.config.circuit_breaker_max_open_cycles:
                self._transition(
                    "CLOSED", now,
                    f"force_closed_after_{self.open_count}_open_cycles",
                )
                self.half_open_probes = 0
                self.failures.clear()
                self.long_failures.clear()
                self.open_count = 0
                return True
            self._transition("HALF_OPEN", now, "cooldown_elapsed")
            self.half_open_at = now
            self.half_open_probes = 0
        if self.state == "HALF_OPEN":
            return self.half_open_probes < self.config.circuit_breaker_probe_max
        return True

    def begin_attempt(self, now: float):
        if self.state == "HALF_OPEN":
            self.half_open_probes += 1
            return True
        return False

    def release_probe(self, now: float):
        """Release a half-open slot when its owning request reaches any outcome."""
        if self.state == "HALF_OPEN" and self.half_open_probes > 0:
            self.half_open_probes -= 1
            self.last_transition_reason = "probe_released"
            self.last_transition_at = now

    def cancel_attempt(self, now: float):
        """Compatibility alias for releasing a cancelled half-open probe."""
        self.release_probe(now)

    def record_success(self, now: float):
        self.last_success_at = now
        self.failures.clear()
        self.long_failures.clear()
        if self.state == "HALF_OPEN":
            self._transition("CLOSED", now, "probe_success")
            self.half_open_probes = 0
            self.open_count = 0

    def record_failure(self, category: str, status: int, now: float):
        if category not in {"upstream_5xx", "connection", "timeout", "tls", "transport"}:
            return
        self.last_failure_category = category
        self.last_failure_status = status
        self.last_failure_at = now
        # Requests admitted before the threshold can finish concurrently;
        # they must not reset the cooldown or amplify the reopen backoff.
        if self.state == "OPEN":
            return
        if self.state == "HALF_OPEN":
            self._open(now)
            return
        self._prune(now)
        self.failures.append(now)
        self.long_failures.append(now)
        if (
            len(self.failures) >= self.config.circuit_breaker_threshold
            or len(self.long_failures) >= self.config.long_failure_threshold
        ):
            self._open(now)

    def _open(self, now: float):
        self._transition("OPEN", now, "failure_threshold_or_probe_failure")
        self.opened_at = now
        self.open_count += 1
        base = self.config.circuit_breaker_recovery_seconds
        duration = min(
            self.config.circuit_breaker_max_recovery_seconds,
            base * (2 ** min(self.open_count - 1, 3)),
        )
        self.next_probe_at = now + max(0.0, duration)
        self.half_open_probes = 0

    def snapshot(self) -> Dict[str, Any]:
        now = self._clock()
        self._prune(now)
        return {
            "circuit_id": self.circuit_id,
            "model": self.model,
            "provider": self.provider,
            "endpoint_id": self.endpoint,
            "state": self.state,
            "previous_state": self.previous_state,
            "last_transition_at": self.last_transition_at,
            "last_transition_reason": self.last_transition_reason,
            "failure_count": len(self.failures),
            "last_failure_category": self.last_failure_category,
            "last_failure_status": self.last_failure_status,
            "last_failure_at": self.last_failure_at,
            "opened_at": self.opened_at,
            "half_open_at": self.half_open_at,
            "half_open_probes": self.half_open_probes,
            "next_probe_at": self.next_probe_at,
            "last_success_at": self.last_success_at,
            "open_count": self.open_count,
            "breaker_threshold": self.config.circuit_breaker_threshold,
            "recovery_seconds": self.config.circuit_breaker_recovery_seconds,
        }


def estimate_tokens(body: bytes, chars_per_token: float = 3.5) -> int:
    """Conservatively estimate request tokens from the full serialized body.

    Tool schemas and Responses API items add substantial syntax that a
    hand-picked ``system``/``messages`` traversal omits. Retry admission must
    be based on the actual wire payload, so retain the content estimate only
    as a floor and apply a 2x safety margin to serialized JSON size.
    """
    chars_per_token = max(0.5, float(chars_per_token))
    serialized_estimate = int(len(body) / (chars_per_token / 2.0))
    try:
        req = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return max(1, serialized_estimate)
    if not isinstance(req, dict):
        return max(1, serialized_estimate)

    total_chars = 0
    system = req.get("system")
    if isinstance(system, str):
        total_chars += len(system)
    elif isinstance(system, list):
        for block in system:
            if isinstance(block, dict) and "text" in block:
                total_chars += len(block["text"])

    messages = req.get("messages", [])
    if isinstance(messages, list):
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            content = msg.get("content")
            if isinstance(content, str):
                total_chars += len(content)
            elif isinstance(content, list):
                for block in content:
                    if isinstance(block, dict) and "text" in block:
                        total_chars += len(block["text"])
    input_items = req.get("input", [])
    if isinstance(input_items, list):
        for item in input_items:
            if isinstance(item, str):
                total_chars += len(item)
            elif isinstance(item, dict):
                content = item.get("content")
                if isinstance(content, str):
                    total_chars += len(content)
                elif isinstance(content, list):
                    for block in content:
                        if isinstance(block, dict) and "text" in block:
                            total_chars += len(block["text"])

    content_estimate = int(total_chars / chars_per_token)
    return max(1, content_estimate, serialized_estimate)


def estimate_serialized_input_tokens(body: bytes, chars_per_token: float = 3.5) -> int:
    """Uncalibrated actual-input estimate; distinct from the 2x admission cost."""
    if not body:
        return 0
    chars_per_token = max(0.5, float(chars_per_token))
    return max(1, int(len(body) / chars_per_token))


#: Cache-token field names in descending order of authority. ``cached_tokens`` is
#: the OpenAI/Anthropic flat form, ``prompt_cache_hit_tokens`` is DeepSeek's native
#: counter, and the nested ``*_tokens_details.cached_tokens`` forms are what the
#: Responses API emits. A parser that knows only one of these records a real cache
#: hit as "unobservable".
CACHE_TOKEN_FIELDS: Tuple[str, ...] = (
    "cached_tokens",
    "cache_read_tokens",
    "cache_read_input_tokens",
    "prompt_cache_hit_tokens",
    "input_tokens_details.cached_tokens",
    "prompt_tokens_details.cached_tokens",
)


@dataclass(frozen=True)
class CacheEvidence:
    """Cache-token evidence extracted from one upstream usage block.

    ``authoritative`` is ``None`` when nothing may be published as a cache count:
    either the backend reported no measurement, or the reported counters
    contradict each other. ``raw`` preserves whichever count was reported first
    so a contradiction stays diagnosable instead of being silently resolved by
    whichever field happened to come first.
    """

    authoritative: Optional[int]
    anomaly: str = ""
    raw: Optional[int] = None


def _cache_evidence(usage: dict) -> CacheEvidence:
    """Cached-token evidence from an upstream usage block.

    ``authoritative`` is the first reported count, unless two authoritative
    fields disagree -- then no count is authoritative, because publishing either
    one would present contradictory evidence as a clean cache hit. ``raw`` keeps
    the first count for diagnostics either way.

    An absent measurement is ``CacheEvidence(None)``, deliberately distinct from
    a measured miss ``CacheEvidence(0)``: collapsing the two would make a backend
    that cannot be observed look like one that measured nothing.

    Field names, in descending order of authority: ``cached_tokens`` is the
    OpenAI/Anthropic flat form, ``prompt_cache_hit_tokens`` is DeepSeek's native
    counter, and the nested ``*_tokens_details.cached_tokens`` forms are what the
    Responses API emits. Knowing only one of these records a real cache hit as
    "unobservable".
    """
    reported: List[int] = []
    for field in CACHE_TOKEN_FIELDS:
        if "." in field:
            parent, _, child = field.partition(".")
            node = usage.get(parent)
            value = node.get(child) if isinstance(node, dict) else None
        else:
            value = usage.get(field)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            reported.append(value)
    if not reported:
        return CacheEvidence(authoritative=None)
    if len(set(reported)) > 1:
        # Contradictory counters: keep the first for diagnostics, publish nothing.
        return CacheEvidence(authoritative=None, anomaly="cache_fields_disagree",
                             raw=reported[0])
    return CacheEvidence(authoritative=reported[0])


def _cache_usage_anomaly(cached_tokens: int, total_tokens: int) -> str:
    """Anomaly reason for a cached/total pair, or ``""`` when the counts are usable.

    ``cached_tokens`` is the persisted count (-1 when unreported). Only the
    relationship between the two is checked here; field disagreement is detected
    during extraction.

    Some providers account cache reads separately from uncached input, so the raw
    input counter is not always a total-input denominator. That is a documented
    provider semantic, not a gateway guess -- callers that know the provider's
    accounting should pass its total.
    """
    if cached_tokens < 0:
        return ""
    if total_tokens <= 0:
        return "total_input_unavailable"
    if cached_tokens > total_tokens:
        return "cached_exceeds_total_input"
    return ""


def _cache_ratio(cached_tokens: Optional[int], total_tokens: int) -> float:
    """Fraction of the input served from cache, or -1.0 when unavailable.

    -1.0 covers both "the backend reported no cache tokens" and "the reported
    counters are not usable" -- for example more cached tokens than total input.
    Clamping an incompatible pair to 1.0 would record a fabricated 100% hit, so
    it is reported as unavailable instead and the caller records the anomaly.
    """
    if (
        cached_tokens is None
        or cached_tokens < 0
        or total_tokens <= 0
        or cached_tokens > total_tokens
    ):
        return -1.0
    return cached_tokens / total_tokens


def _provider_usage(chunk: bytes, is_sse: bool) -> Dict[str, Any]:
    """Read only numeric usage counters from one JSON body or SSE event."""
    try:
        payload = (
            _parse_sse_event(chunk)["json"] if is_sse
            else json.loads(chunk.decode("utf-8", errors="strict"))
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
        return {}
    if not isinstance(payload, dict):
        return {}
    candidates = [payload]
    for key in ("response", "data"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            candidates.append(nested)
    usage = next((node.get("usage") for node in candidates
                  if isinstance(node.get("usage"), dict)), None)
    if not isinstance(usage, dict):
        return {}
    input_tokens = usage.get("input_tokens", usage.get("prompt_tokens"))
    output_tokens = usage.get("output_tokens", usage.get("completion_tokens"))
    result = {}
    if isinstance(input_tokens, int) and not isinstance(input_tokens, bool) and input_tokens >= 0:
        result["actual_input_tokens"] = input_tokens
    if isinstance(output_tokens, int) and not isinstance(output_tokens, bool) and output_tokens >= 0:
        result["actual_output_tokens"] = output_tokens
    evidence = _cache_evidence(usage)
    if evidence.authoritative is not None:
        result["cached_input_tokens"] = evidence.authoritative
    if evidence.raw is not None and evidence.raw != evidence.authoritative:
        result["raw_cached_input_tokens"] = evidence.raw
    if evidence.anomaly:
        result["cache_usage_anomaly"] = evidence.anomaly
    return result


def classify_request_size(estimated_tokens: int, config: GatewayConfig) -> str:
    if estimated_tokens < config.small_threshold:
        return "small"
    elif estimated_tokens < config.medium_threshold:
        return "medium"
    elif estimated_tokens < config.large_threshold:
        return "large"
    return "very-large"


def max_retries_for_size(size_bucket: str, config: GatewayConfig) -> int:
    mapping = {
        "small": config.max_retries_small,
        "medium": config.max_retries_medium,
        "large": config.max_retries_large,
        "very-large": config.max_retries_very_large,
    }
    return mapping.get(size_bucket, config.max_retries_medium)


def classify_request_kind(body: bytes, explicit_intent: str = "") -> str:
    """Classify trusted client intent before falling back to request shape.

    Model identity is not a reliable proxy for foreground/background work. The
    caller may provide an explicit trusted intent; otherwise requests are
    conservative unknown/P1 rather than promoted by a hardcoded model list.
    """
    intent = (explicit_intent or "").strip().lower()
    if intent in {"primary", "foreground", "interactive", "p0"}:
        return "primary"
    if intent in {"classifier", "background", "p2"}:
        return "classifier"
    if intent in {"compaction", "p1"}:
        return "unknown"
    try:
        req = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return "unknown"
    return "unknown" if isinstance(req, dict) else "unknown"


def kind_to_priority(kind: str) -> int:
    """Lower number = higher priority."""
    mapping = {
        "primary": 0,
        "unknown": 1,
        "classifier": 2,
    }
    return mapping.get(kind, 1)


# ===========================================================================
# Structured log entry
# ===========================================================================


@dataclass
class RequestLogEntry:
    """One physical HTTP attempt to FreeInference."""
    request_id: str = ""
    logical_request_id: str = ""
    incoming_request_id: str = ""
    monotonic_started: float = 0.0
    monotonic_completed: float = 0.0
    timestamp_started: float = 0.0
    timestamp_completed: float = 0.0
    duration_ms: float = 0.0
    admission_state: str = ""
    admission_wait_ms: float = 0.0
    #: Upstream service time for the final physical attempt, measured from the
    #: monotonic per-attempt start. Deliberately separate from ``duration_ms``
    #: (whole logical request) and ``admission_wait_ms`` (queue) so a slow
    #: request can be attributed to the provider or to the gateway's own queue.
    upstream_service_ms: float = 0.0
    stream_requested: bool = False
    client: str = ""
    session_id: str = ""
    endpoint: str = ""
    model: str = ""
    resolved_model: str = ""
    # Served-backend identity, propagated from HI's sanitized response headers
    # (X-FI-Served-*). ``model``/``resolved_model`` are what the CLIENT asked
    # for; these name the endpoint/provider that actually served the request.
    # Empty when the upstream did not emit them (e.g. a non-HI upstream) — never
    # inferred from owned_by or the route label.
    served_model: str = ""
    served_endpoint_id: str = ""
    served_provider: str = ""
    http_status: int = 0
    upstream_status: int = 0
    downstream_status: int = 0
    last_upstream_status: int = 0
    gateway_error_code: str = ""
    upstream_failure_category: str = ""
    rate_limit_scope: str = ""
    rate_limit_scope_source: str = ""
    retry_not_before: str = ""
    retry_admission_reason: str = ""
    remaining_retry_budget_ms: int = 0
    physical_attempt_count: int = 0
    estimated_tokens_basis: str = "serialized_json_bytes_conservative_estimate"
    provider_error_code: str = ""
    provider_error_type: str = ""
    request_fingerprint: str = ""
    repeated_submission_count: int = 0
    seconds_since_previous_identical_request: float = -1.0
    attempt: int = 1
    request_body_size: int = 0
    wire_payload_bytes: int = 0
    estimated_input_tokens: int = 0
    estimated_actual_input_tokens: int = 0
    raw_estimated_input_tokens: int = 0
    conservative_admission_cost: int = 0
    actual_input_tokens: int = -1
    actual_output_tokens: int = -1
    token_estimator_calibration_samples: int = 0
    actual_token_estimate_basis: str = "serialized_bytes_fallback"
    request_kind: str = ""
    request_priority: int = 1
    request_size_bucket: str = ""
    active_upstream_count: int = 0
    queue_depth: int = 0
    rate_limit_headers: Dict[str, str] = field(default_factory=dict)
    retry_after: str = ""
    error: str = ""
    failure_category: str = ""
    circuit_id: str = ""
    circuit_state: str = ""
    provider_id: str = ""
    endpoint_id: str = ""
    is_retry: bool = False
    header_latency_ms: float = 0.0
    first_event_latency_ms: float = 0.0
    last_event_at: float = 0.0
    upstream_bytes: int = 0
    downstream_bytes: int = 0
    terminal_event_present: Optional[bool] = None
    headers_committed: bool = False
    body_finished: bool = False
    cancellation_cause: str = ""
    upstream_outcome: str = ""
    downstream_outcome: str = ""
    retry_budget_exhausted: bool = False
    upstream_request_id: str = ""
    timeout_phase: str = ""
    retry_decision: str = ""
    final_gateway_outcome: str = ""
    physical_attempts: List[Dict[str, Any]] = field(default_factory=list)
    # Provider semantic-outcome telemetry. Recorded separately from model
    # context so cache collapse / warmup storms are diagnosable without ever
    # injecting diagnostic text into the transcript.
    stub_reason: str = ""
    stub_text: str = ""
    # Shared-guard decision fields. Populated when runaway_guard is active.
    guard_disposition: str = ""
    guard_detector: str = ""
    guard_fingerprint: str = ""
    guard_reason: str = ""
    cached_input_tokens: int = -1
    raw_cached_input_tokens: int = -1
    output_tokens: int = -1
    cache_ratio: float = -1.0
    cache_usage_anomaly: str = ""
    fuse_wasted_tokens: int = 0
    fuse_tripped: bool = False


# ===========================================================================
# Admission controller (shared state)
# ===========================================================================


@dataclass
class RateLimitState:
    """Bounded per-scope state for one account or model throttle."""
    failure_streak: int = 0
    last_failure_at: float = 0.0
    not_before: float = 0.0
    scope_source: str = "unknown"
    reason: str = ""


class AdmissionController:
    """
    Global admission controller shared across all clients.
    
    Thread-safe. All state protected by a single lock + condition variable.
    """

    def __init__(self, config: GatewayConfig, clock=None, route: Optional[RouteContext] = None):
        self.config = config
        self._clock = clock or time.monotonic
        #: The environment this controller governs. A listener serving several
        #: environments builds one controller each, so a 429, a degraded 5xx
        #: streak, or an open circuit in one environment cannot throttle or
        #: open circuits against another.
        self.route = route or RouteContext(
            environment=config.provider_id,
            upstream_root=config.upstream,
            forwarded_path="/",
        )

        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._shutdown = False

        # Concurrency tracking
        self._active_count = 0
        self._active_by_client: Dict[str, int] = defaultdict(int)
        self._active_by_priority: Dict[int, int] = defaultdict(int)
        self._active_by_model: Dict[str, int] = defaultdict(int)
        self._model_limits: Dict[str, int] = {}
        self._model_paused_until: Dict[str, float] = {}
        self._model_pause_reason: Dict[str, str] = {}
        self._model_successes: Dict[str, int] = defaultdict(int)
        self._model_ewma_latency: Dict[str, float] = {}
        self._model_latency_baseline: Dict[str, float] = {}
        #: Bounded rolling window of upstream service-time samples per model,
        #: used to derive the contraction baseline.
        self._model_latency_samples: Dict[str, deque] = {}
        #: Count of latency-triggered contractions, per model. Observable so a
        #: test (or an operator) can tell "the limit never moved" from "it moved
        #: and came back"; without it the contraction is invisible in telemetry.
        self._latency_contractions: Dict[str, int] = defaultdict(int)
        #: Last latency-triggered contraction time per model, for the hold-down.
        #: ``-inf`` means "never", so the first contraction is never blocked by
        #: the hold-down regardless of where the clock starts.
        self._model_last_contraction: Dict[str, float] = defaultdict(
            lambda: float("-inf")
        )
        #: Whether each model's latency sample is normalised to seconds per
        #: output token, so the exposed EWMA and baseline are interpretable.
        self._model_latency_basis: Dict[str, str] = {}
        self._model_last_recovery: Dict[str, float] = defaultdict(float)

        # Health state is account/admission pressure. Per-route availability
        # lives in ``_circuits`` and deliberately does not conflate 429/auth
        # with infrastructure failure.
        self._health_state = "healthy"
        self._degraded_since = 0.0

        self._endpoint_id = self.route.endpoint
        self._provider_id = self.route.environment
        self._circuits: Dict[str, RouteCircuit] = {}
        self._last_rejection_reason = ""

        # 5xx circuit-breaking
        self._5xx_timestamps: List[float] = []
        #: 5xx timestamps split by model (and the unattributed remainder) so
        #: environment-wide degradation can require evidence of breadth rather
        #: than reacting to one model's streak.
        self._recent_5xx_by_model: Dict[str, List[float]] = defaultdict(list)
        self._recent_5xx_unattributed: List[float] = []

        # 429 cooldown is tracked independently by declared scope. Unknown
        # provider scope is enforced account-wide but stays labelled unknown.
        self._account_rate_limit = RateLimitState()
        self._model_rate_limits: OrderedDict[str, RateLimitState] = OrderedDict()
        self._max_model_rate_limit_states = 64
        self._last_attempt_diagnostics: Dict[str, Any] = {}
        self._token_calibration: Dict[str, Dict[str, float]] = {}
        self._request_fingerprint_key = os.urandom(32)
        self._recent_large_requests: OrderedDict[str, Dict[str, Any]] = OrderedDict()
        self._last_large_request_diagnostic: Dict[str, Any] = {}

        # Queue
        self._queue: deque = deque()  # (event, client, priority, model)

        # Stats
        self._total_requests = 0
        self._total_429s = 0
        self._total_5xxs = 0
        self._total_transport_errors = 0
        self._last_429_time = 0.0
        self._last_retry_after = ""

        # Sliding windows
        self._recent_5xx_window: List[float] = []
        self._recent_429_window: List[float] = []
        self._recent_transport_error_window: List[float] = []
        self._recent_request_times: List[float] = []

        # Per-client tracking
        self._client_inflight: Dict[str, int] = defaultdict(int)
        #: Queued tickets per client, maintained alongside ``_queue`` so the
        #: admission guard does not have to scan the deque on every request.
        self._client_queued: Dict[str, int] = defaultdict(int)
        #: Historical request totals per client. Statistics, not admission state,
        #: so they may be evicted once the dictionary reaches ``max_client_history``.
        self._client_total: Dict[str, int] = defaultdict(int)
        #: Releases that matched no outstanding admission. Non-zero means the
        #: release accounting has a caller bug, which must not be hidden by
        #: clamping a counter to zero.
        self._accounting_anomalies: int = 0

        # Adaptive recovery
        self._last_recovery_attempt = 0.0
        self._fair_cursor: Dict[int, str] = {}

    # ---- internal helpers ----

    def _is_in_cooldown(self) -> bool:
        return self._clock() < self._account_rate_limit.not_before

    def _cooldown_remaining(self) -> float:
        return max(0.0, self._account_rate_limit.not_before - self._clock())

    def _prune_windows(self):
        now = self._clock()
        cutoff = now - self.config.circuit_breaker_window_seconds
        self._recent_5xx_window = [t for t in self._recent_5xx_window if t > cutoff]
        self._recent_429_window = [t for t in self._recent_429_window if t > cutoff]
        self._recent_transport_error_window = [t for t in self._recent_transport_error_window if t > cutoff]
        self._recent_request_times = [t for t in self._recent_request_times if t > now - 60.0]
        for model_key, failures in list(self._recent_5xx_by_model.items()):
            pruned = [t for t in failures if t > cutoff]
            if pruned:
                self._recent_5xx_by_model[model_key] = pruned
            else:
                del self._recent_5xx_by_model[model_key]
        self._recent_5xx_unattributed = [
            t for t in self._recent_5xx_unattributed if t > cutoff
        ]

    def _route(self, model: str) -> RouteCircuit:
        canonical = canonical_model_id(model) or "__unknown__"
        circuit_id = build_circuit_id(
            canonical, self._provider_id, self._endpoint_id
        )
        route = self._circuits.get(circuit_id)
        if route is None:
            route = RouteCircuit(
                self.config, circuit_id, canonical,
                self._provider_id, self._endpoint_id, clock=self._clock,
            )
            self._circuits[circuit_id] = route
        return route

    def _model_key(self, model: str) -> str:
        return canonical_model_id(model) or "__unknown__"

    def _model_limit(self, model: str) -> int:
        key = self._model_key(model)
        if key not in self._model_limits:
            configured = self.config.max_concurrent_per_model
            self._model_limits[key] = max(
                1, configured or self.config.max_concurrent_global
            )
        return self._model_limits[key]

    def _any_circuit(self, state: str) -> bool:
        return any(route.state == state for route in self._circuits.values())

    def _effective_max_concurrent(self) -> int:
        if self._is_in_cooldown():
            return self.config.cooldown_max_concurrent
        elif self._health_state == "degraded":
            return self.config.degraded_max_concurrent
        return self.config.max_concurrent_global

    def _is_recovery_probe(self, model: str) -> bool:
        """
        Whether this request may serve as the circuit's own recovery probe.

        A HALF_OPEN circuit exists precisely to let one request through so it can
        earn a success and close. If ordinary capacity and degraded-state rules
        also reject that request, the breaker becomes unable to recover: it can
        never observe the success required to close it. That is self-defeating,
        and it is how this gateway ended up permanently degraded against a
        provider that was answering in well under a second.

        Recognizes both an already-HALF_OPEN circuit and an OPEN one whose
        recovery window has elapsed. The second case is the common one: the
        window elapsing does not by itself flip the state, so the very first
        caller after it arrives would otherwise be judged as ordinary traffic
        and rejected for capacity -- exactly when recovery is possible.
        """
        if not model:
            return False
        route = self._route(model)
        if route.state == "HALF_OPEN":
            return True
        if route.state != "OPEN":
            return False
        # Probe-ready if the window has elapsed and a probe slot is free. Both
        # checks are side-effect free apart from can_attempt()'s transition,
        # which is idempotent for an already-transitioned circuit.
        now = self._clock()
        return route.next_probe_at <= now and route.half_open_probes < (
            self.config.circuit_breaker_probe_max
        )

    def _admission_failure_reason(self, client: str, priority: int, model: str = "") -> str:
        now = self._clock()
        route = self._route(model)
        if not route.can_attempt(now):
            return "provider_circuit_open"
        # A probing circuit is exempt from the generic capacity and degraded
        # rejections below, but NOT from correctness limits: an explicit model
        # pause or an account-level cooldown still applies to it.
        if self._is_recovery_probe(model):
            if self._model_paused_until.get(self._model_key(model), 0.0) > now:
                return "model_paused"
            if self._is_in_cooldown():
                return "rate_limit_backoff"
            return ""
        model_key = self._model_key(model)
        if self._model_paused_until.get(model_key, 0.0) > now:
            return "model_paused"
        if self._is_in_cooldown():
            return "rate_limit_backoff"
        if self._health_state == "rate_limited":
            return "rate_limit_backoff" if priority > 0 else "admission_capacity"
        if self._health_state == "degraded" and priority >= 2:
            return "admission_capacity"
        max_conc = self._effective_max_concurrent()
        if model and self._active_by_model[model_key] >= min(max_conc, self._model_limit(model)):
            return "model_capacity"
        if self._active_count >= max_conc or self._client_inflight.get(client, 0) >= self.config.max_concurrent_per_client:
            return "admission_capacity"
        return ""

    def _wall_time_for_deadline(self, deadline: float) -> str:
        if deadline <= 0:
            return ""
        remaining = max(0.0, deadline - self._clock())
        return datetime.fromtimestamp(time.time() + remaining).astimezone().isoformat()

    def retry_readiness(self, client: str, priority: int, model: str = "",
                        retry_deadline: Optional[float] = None) -> Dict[str, Any]:
        """Return the earliest known retry time and the current admission cause."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            reason = self._admission_failure_reason(client, priority, model)
            route = self._route(model)
            model_key = self._model_key(model)
            model_pause_until = self._model_paused_until.get(model_key, 0.0)
            model_pause_reason = self._model_pause_reason.get(model_key, "")
            known_cooldown = False
            not_before = now
            cooldown_not_before = now
            circuit_not_before = now
            scope = ""
            scope_source = ""
            if self._account_rate_limit.not_before > now:
                cooldown_not_before = max(cooldown_not_before, self._account_rate_limit.not_before)
                not_before = max(not_before, self._account_rate_limit.not_before)
                scope = "unknown" if self._account_rate_limit.scope_source == "unknown" else "account"
                scope_source = self._account_rate_limit.scope_source
                known_cooldown = True
            if model_pause_until > now:
                if model_pause_reason == "429":
                    cooldown_not_before = max(cooldown_not_before, model_pause_until)
                not_before = max(not_before, model_pause_until)
                if model_pause_reason == "429":
                    state = self._model_rate_limits.get(model_key)
                    scope = "model"
                    scope_source = state.scope_source if state else "header"
                    known_cooldown = True
            if reason == "provider_circuit_open":
                circuit_not_before = max(circuit_not_before, route.next_probe_at)
                not_before = max(not_before, route.next_probe_at)
            retry_after = max(0.0, not_before - now)
            return {
                "rejection_reason": reason,
                "retry_admission_reason": reason or "ready",
                "retry_after_seconds": retry_after if known_cooldown or reason == "provider_circuit_open" else 0.0,
                "retry_not_before_monotonic": not_before,
                "cooldown_not_before_monotonic": cooldown_not_before,
                "circuit_not_before_monotonic": circuit_not_before,
                "retry_not_before": self._wall_time_for_deadline(not_before) if not_before > now else "",
                "rate_limit_scope": scope,
                "rate_limit_scope_source": scope_source,
                "rate_limit_reason": (
                    model_pause_reason if model_pause_reason == "429"
                    else self._account_rate_limit.reason if known_cooldown else ""
                ),
                "known_cooldown": known_cooldown,
                "remaining_retry_budget_ms": (
                    max(0, int((retry_deadline - now) * 1000))
                    if retry_deadline is not None else None
                ),
                "cooldown_exceeds_retry_budget": bool(
                    known_cooldown and retry_deadline is not None
                    and cooldown_not_before >= retry_deadline
                ),
                "model_pause_remaining_seconds": max(0.0, model_pause_until - now),
                "model_pause_reason": model_pause_reason,
            }

    def admission_diagnostic(self, client: str, priority: int, model: str = "") -> Dict[str, Any]:
        """Backward-compatible request-local admission diagnostic."""
        return self.retry_readiness(client, priority, model)

    def record_attempt_diagnostics(self, diagnostics: Dict[str, Any]):
        """Save allowlisted, payload-free last-upstream fields for /status."""
        allowed = {
            "last_upstream_status", "upstream_request_id", "rate_limit_scope",
            "rate_limit_scope_source", "retry_not_before", "retry_admission_reason",
            "physical_attempt_count", "estimated_tokens_basis", "provider_error_code",
            "provider_error_type", "retry_after_seconds", "remaining_retry_budget_ms",
            "upstream_failure_category", "gateway_error_code",
            "actual_token_estimate_basis", "actual_input_tokens", "actual_output_tokens",
            "cached_input_tokens", "raw_cached_input_tokens", "cache_ratio",
            "cache_usage_anomaly",
            "wire_payload_bytes",
        }
        with self._condition:
            self._last_attempt_diagnostics = {
                key: value for key, value in diagnostics.items() if key in allowed
            }

    def estimate_actual_tokens(self, model: str, body: bytes,
                               chars_per_token: float = 3.5) -> Dict[str, Any]:
        raw_estimate = estimate_serialized_input_tokens(body, chars_per_token)
        model_key = self._model_key(model)
        with self._condition:
            state = self._token_calibration.get(model_key, {})
            ratio = float(state.get("ratio", 1.0))
            samples = int(state.get("samples", 0))
            estimate = max(1, int(round(raw_estimate * ratio))) if raw_estimate else 0
            return {
                "raw_estimate": raw_estimate,
                "estimated_input_tokens": estimate,
                "calibration_ratio": ratio,
                "calibration_samples": samples,
                "basis": "provider_usage_calibrated" if samples else "serialized_bytes_fallback",
            }

    def record_token_usage(self, model: str, raw_estimate: int, actual_input_tokens: int):
        """Calibrate a model's byte estimate from successful provider usage."""
        if raw_estimate <= 0 or actual_input_tokens <= 0:
            return
        ratio = max(0.1, min(8.0, actual_input_tokens / raw_estimate))
        model_key = self._model_key(model)
        with self._condition:
            state = self._token_calibration.get(model_key)
            if state is None:
                state = {"ratio": ratio, "samples": 1, "last_actual_input_tokens": actual_input_tokens}
            else:
                state["ratio"] = 0.2 * ratio + 0.8 * float(state["ratio"])
                state["samples"] = int(state["samples"]) + 1
                state["last_actual_input_tokens"] = actual_input_tokens
            self._token_calibration[model_key] = state

    def record_large_request(self, method: str, path: str, model: str, body: bytes,
                             estimated_tokens: int,
                             incoming_request_id: str = "") -> Dict[str, Any]:
        """Correlate repeated large submissions with a process-keyed fingerprint."""
        if estimated_tokens < self.config.small_threshold:
            return {}
        material = b"\0".join((method.encode(), path.encode(), model.encode(), body))
        fingerprint = hmac.new(
            self._request_fingerprint_key, material, hashlib.sha256
        ).hexdigest()[:20]
        now = self._clock()
        with self._condition:
            stale = [
                key for key, entry in self._recent_large_requests.items()
                if now - entry["last_seen"] > 900.0
            ]
            for key in stale:
                self._recent_large_requests.pop(key, None)
            prior = self._recent_large_requests.pop(fingerprint, None)
            if prior is None:
                count = 1
                previous_seconds = -1.0
                first_seen = now
            else:
                count = int(prior["count"]) + 1
                previous_seconds = max(0.0, now - float(prior["last_seen"]))
                first_seen = float(prior["first_seen"])
            self._recent_large_requests[fingerprint] = {
                "count": count,
                "first_seen": first_seen,
                "last_seen": now,
            }
            while len(self._recent_large_requests) > 512:
                self._recent_large_requests.popitem(last=False)
            self._last_large_request_diagnostic = {
                "fingerprint": fingerprint,
                "model": self._model_key(model),
                "request_path": path[:128],
                "estimated_tokens": estimated_tokens,
                "repeat_count": count,
                "repeated": count > 1,
                "previous_request_seconds_ago": previous_seconds,
                "incoming_request_id": _safe_provider_identifier(incoming_request_id, 160),
            }
            return {
                "fingerprint": fingerprint,
                "repeat_count": count,
                "repeated": count > 1,
                "previous_request_seconds_ago": previous_seconds,
            }

    def _can_admit(self, client: str, priority: int, model: str = "") -> bool:
        reason = self._admission_failure_reason(client, priority, model)
        if reason:
            self._last_rejection_reason = reason
            return False
        return True

    def _update_health_state(self):
        """Auto-transition health state based on conditions."""
        now = self._clock()
        for route in self._circuits.values():
            route.can_attempt(now)  # also performs OPEN -> HALF_OPEN transition
        if self._health_state == "rate_limited" and not self._is_in_cooldown():
            if len(self._recent_5xx_window) >= self.config.circuit_breaker_threshold:
                self._health_state = "degraded"
                self._degraded_since = self._clock()
            else:
                self._health_state = "healthy"
        elif self._health_state == "degraded":
            elapsed = self._clock() - self._degraded_since
            if elapsed > self.config.circuit_breaker_recovery_seconds:
                if len(self._recent_5xx_window) == 0 and not self._any_circuit("OPEN"):
                    self._health_state = "healthy"

    # ---- public API ----

    def request_admission(self, client: str, priority: int = 1,
                          timeout: float = 120.0, model: str = "",
                          wait_for_cooldown: bool = False,
                          result_diagnostic: Optional[Dict[str, Any]] = None
                          ) -> Optional[threading.Event]:
        """Reserve a slot or enqueue a cancellable admission ticket.

        Unlike :meth:`acquire`, this returns immediately after queue insertion
        so the HTTP handler can log that transition before waiting.
        """
        deadline = self._clock() + max(0.0, timeout)
        entry = threading.Event()
        entry._admission_deadline = deadline
        entry._admission_state = "requesting"
        entry._rejection_reason = ""
        entry._was_queued = False
        entry._queued_monotonic = 0.0
        entry._queued_timestamp = 0.0
        entry._queue_entry = None
        entry._client = client
        entry._priority = priority
        entry._model = model
        entry._recovery_probe = False

        with self._condition:
            self._last_rejection_reason = ""
            if result_diagnostic is not None:
                result_diagnostic.clear()

            def reject(reason: str):
                self._last_rejection_reason = reason
                entry._admission_state = "rejected"
                entry._rejection_reason = reason
                if result_diagnostic is not None:
                    result_diagnostic["rejection_reason"] = reason
                return None

            self._prune_windows()
            self._update_health_state()

            # Terminal-state guard: a closed controller must not accept new work.
            # Without this, a request arriving between close() and the listener
            # stopping would be admitted or enqueued into a controller whose
            # queue is never drained again.
            if self._shutdown:
                return reject("controller_shutdown")

            initial_reason = self._admission_failure_reason(client, priority, model)
            if initial_reason in {"rate_limit_backoff", "model_paused"} and not wait_for_cooldown:
                # New client submissions fail fast during known throttles.
                # Only the gateway-owned retry path opts into waiting, and it
                # supplies that logical request's bounded retry deadline.
                return reject(initial_reason)

            # Fast path: admit immediately when no already-eligible waiter has
            # precedence. A waiter blocked on model A must not stall healthy
            # model B, but equal-priority eligible work still gets the queue's
            # fair turn.
            eligible_queued = [
                item for item in self._queue
                if self._can_admit(item[1], item[2], item[3])
            ]
            can_admit_now = self._can_admit(client, priority, model)
            queued_priority = min((item[2] for item in eligible_queued), default=None)
            if (
                can_admit_now
                and (queued_priority is None or priority < queued_priority)
            ):
                self._admit(client, priority, model, entry)
                entry._admission_state = "admitted"
                entry.set()
                if result_diagnostic is not None:
                    result_diagnostic["admitted"] = True
                return entry

            # An OPEN circuit whose recovery window has NOT yet elapsed fails
            # fast for every caller. A probe-ready caller is allowed through
            # so recovery remains possible.
            route = self._route(model)
            if route.state == "OPEN" and not route.can_attempt(self._clock()):
                if not model or route.next_probe_at - self._clock() > timeout:
                    return reject("provider_circuit_open")

            # During rate_limited/degraded, P2 is rejected immediately.
            if priority >= 2 and self._health_state in ("rate_limited", "degraded"):
                return reject(
                    "rate_limit_backoff" if self._health_state == "rate_limited"
                    else "admission_capacity"
                )

            if self._client_inflight.get(client, 0) >= self.config.max_concurrent_per_client:
                return reject("admission_capacity")
            if len(self._queue) >= self.config.max_queue_size:
                return reject("admission_capacity")
            if self._client_queued[client] >= self.config.max_queued_per_client:
                return reject("admission_capacity")

            queue_entry = (entry, client, priority, model)
            entry._admission_state = "queued"
            entry._was_queued = True
            entry._queued_monotonic = self._clock()
            entry._queued_timestamp = time.time()
            entry._queue_entry = queue_entry
            self._queue.append(queue_entry)
            self._client_queued[client] += 1
            return entry

    def _release_queued_slot(self, client: str) -> None:
        """Return one per-client queue slot, clamped so a double-release cannot go negative.

        The entry is dropped once it reaches zero: without that, the dictionary
        keeps one key per client identifier ever seen, so a long-running process
        accumulates identity state without bound.
        """
        if self._client_queued.get(client, 0) > 0:
            self._client_queued[client] -= 1
        if self._client_queued.get(client, 0) == 0:
            self._client_queued.pop(client, None)

    def _dequeue(self, entry: threading.Event) -> bool:
        """Remove a queued entry and release its per-client slot exactly once.

        Must be called with ``self._condition`` held. Centralising removal here
        is what keeps the per-client queued counter from leaking: every path
        that takes a ticket out of the queue -- admission, timeout,
        cancellation, disconnect, shutdown -- goes through this one function, so
        no exit path can forget to release.
        """
        queue_entry = getattr(entry, "_queue_entry", None)
        if queue_entry is None:
            return False
        client = queue_entry[1]
        try:
            self._queue.remove(queue_entry)
        except ValueError:
            return False
        entry._queue_entry = None
        self._release_queued_slot(client)
        return True

    def wait_for_admission(self, entry: threading.Event,
                           timeout: Optional[float] = None,
                           cancel_check=None,
                           result_diagnostic: Optional[Dict[str, Any]] = None) -> bool:
        """Wait for a ticket, removing it if cancelled or timed out."""
        if entry is None:
            return False
        deadline = getattr(entry, "_admission_deadline", self._clock())
        if timeout is not None:
            deadline = min(deadline, self._clock() + max(0.0, timeout))
        diagnostic = result_diagnostic

        def set_rejection(reason: str):
            # Shutdown gets its own state rather than the generic "rejected":
            # a set Event means admitted, and a shutdown rejection must be
            # distinguishable from an ordinary capacity rejection by anything
            # reading the ticket afterwards.
            if reason == "client_disconnected":
                entry._admission_state = "client_disconnected"
            elif reason == "controller_shutdown":
                entry._admission_state = "controller_shutdown"
            elif reason == "admission_timeout":
                entry._admission_state = "timed_out"
            else:
                entry._admission_state = "rejected"
            entry._rejection_reason = reason
            if diagnostic is not None:
                diagnostic["rejection_reason"] = reason

        with self._condition:
            while True:
                if cancel_check is not None:
                    try:
                        cancelled = bool(cancel_check())
                    except Exception:
                        cancelled = False
                    if cancelled:
                        if entry.is_set():
                            return True
                        self._dequeue(entry)
                        set_rejection("client_disconnected")
                        self._try_admit_next()
                        self._condition.notify_all()
                        return False

                if entry.is_set():
                    entry._admission_state = "admitted"
                    if diagnostic is not None:
                        diagnostic["admitted"] = True
                    return True
                if self._shutdown:
                    self._dequeue(entry)
                    set_rejection("controller_shutdown")
                    self._try_admit_next()
                    return False

                remaining = deadline - self._clock()
                if remaining <= 0:
                    self._dequeue(entry)
                    reason = self._admission_failure_reason(
                        getattr(entry, "_client", ""),
                        getattr(entry, "_priority", 1),
                        getattr(entry, "_model", ""),
                    )
                    set_rejection(reason or "admission_timeout")
                    self._try_admit_next()
                    self._condition.notify_all()
                    return False

                wake_for = min(remaining, 0.1 if cancel_check is not None else 1.0)
                client = getattr(entry, "_client", "")
                priority = getattr(entry, "_priority", 1)
                model = getattr(entry, "_model", "")
                route = self._route(model)
                now = self._clock()
                if route.state == "OPEN" and route.next_probe_at > now:
                    wake_for = min(wake_for, route.next_probe_at - now)
                model_key = self._model_key(model)
                paused_until = self._model_paused_until.get(model_key, 0.0)
                if paused_until > now:
                    wake_for = min(wake_for, paused_until - now)
                account_not_before = self._account_rate_limit.not_before
                if account_not_before > now:
                    wake_for = min(wake_for, account_not_before - now)
                self._condition.wait(timeout=max(0.001, wake_for))
                self._update_health_state()
                self._try_admit_next()

    def acquire(self, client: str, priority: int = 1, timeout: float = 120.0,
                model: str = "", wait_for_cooldown: bool = False,
                result_diagnostic: Optional[Dict[str, Any]] = None) -> Optional[threading.Event]:
        """Request admission and wait, preserving the original blocking API."""
        entry = self.request_admission(
            client=client, priority=priority, timeout=timeout, model=model,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
        )
        if entry is None:
            return None
        if self.wait_for_admission(
                entry, timeout=timeout, result_diagnostic=result_diagnostic):
            return entry
        return None

    def _admit(self, client: str, priority: int, model: str = "", entry=None):
        self._active_count += 1
        self._active_by_priority[priority] += 1
        self._client_inflight[client] += 1
        self._record_client_total(client)
        canonical = self._model_key(model)
        self._active_by_model[canonical] += 1
        recovery_probe = self._route(model).begin_attempt(self._clock())
        if entry is not None:
            entry._recovery_probe = recovery_probe
        self._total_requests += 1
        self._recent_request_times.append(self._clock())
        if entry is not None:
            entry._admission_state = "admitted"
            entry._admitted_monotonic = self._clock()
            entry._client = client
            entry._priority = priority
            entry._model = model

    def release(self, client: str, priority: int = 1, model: str = "",
                cancelled: bool = False, ticket=None):
        """Release request capacity and its owned half-open probe slot.

        A ticket grants once-only release ownership. Releasing the same ticket
        twice would otherwise decrement shared counters that were only ever
        incremented once, so the second call is counted as an accounting error
        and returns without touching capacity. The flag lives on the ticket
        itself, so it is collected with it rather than accumulating here.
        """
        with self._condition:
            if ticket is not None:
                if getattr(ticket, "_released", False):
                    self._accounting_anomalies += 1
                    return
                ticket._released = True
                if getattr(ticket, "_recovery_probe", False):
                    self._route(model).release_probe(self._clock())
                    ticket._recovery_probe = False
            self._active_count = max(0, self._active_count - 1)
            self._active_by_priority[priority] = max(0, self._active_by_priority[priority] - 1)
            # Prune the identity when its last admitted request completes, so the
            # dictionary cannot grow one entry per client ever seen. Reading a
            # defaultdict key inserts it, so the lookup above must stay .get().
            current_inflight = self._client_inflight.get(client, 0)
            if current_inflight > 1:
                self._client_inflight[client] = current_inflight - 1
            elif current_inflight == 1:
                self._client_inflight.pop(client, None)
            else:
                # A release with no matching admission is an accounting error.
                # Count it rather than silently creating a zero-valued key.
                self._accounting_anomalies += 1
            canonical = self._model_key(model)
            self._active_by_model[canonical] = max(0, self._active_by_model[canonical] - 1)
            self._try_admit_next()

    #: Aggregate bucket for client identities evicted from ``_client_total``.
    OTHER_CLIENT = "__other__"

    def _record_client_total(self, client: str) -> None:
        """Record one historical request for a client, keeping the dict bounded.

        Historical totals are statistics rather than admission state, so they may
        be evicted once the dictionary reaches ``max_client_history``; evicted
        identities are folded into an aggregate bucket so the recorded totals
        still reconcile. Global request totals (``_total_requests``) stay exact.
        """
        history = self._client_total
        if client not in history and len(history) >= self.config.max_client_history:
            victim = next((key for key in history if key != self.OTHER_CLIENT), None)
            if victim is not None:
                history[self.OTHER_CLIENT] = (
                    history.get(self.OTHER_CLIENT, 0) + history.pop(victim)
                )
        history[client] = history.get(client, 0) + 1

    def _try_admit_next(self):
        """Try to admit the next queued request."""
        if not self._queue:
            return

        # Find the highest-priority eligible class, then rotate clients within
        # that class so one busy terminal cannot monopolize the model queue.
        eligible = [
            (i, item) for i, item in enumerate(self._queue)
            if self._can_admit(item[1], item[2], item[3])
        ]
        if not eligible:
            return
        best_priority = min(item[1][2] for item in eligible)
        candidates = [(i, item) for i, item in eligible if item[2] == best_priority]
        clients = []
        for _, item in candidates:
            if item[1] not in clients:
                clients.append(item[1])
        cursor = self._fair_cursor.get(best_priority, "")
        if cursor in clients:
            start = (clients.index(cursor) + 1) % len(clients)
            clients = clients[start:] + clients[:start]
        selected_client = clients[0]
        best_idx, _ = next((i, item) for i, item in candidates
                           if item[1] == selected_client)
        self._fair_cursor[best_priority] = selected_client

        if best_idx < 0:
            return

        entry, client, priority, model = self._queue[best_idx]
        # Route through _dequeue() so admission shares one removal authority with
        # timeout/cancellation/shutdown; _dequeue() releases the per-client slot.
        self._dequeue(entry)
        self._admit(client, priority, model, entry)
        entry.set()

    def _bounded_model_rate_state(self, model_key: str) -> RateLimitState:
        state = self._model_rate_limits.pop(model_key, None)
        if state is None:
            state = RateLimitState()
        self._model_rate_limits[model_key] = state
        while len(self._model_rate_limits) > self._max_model_rate_limit_states:
            self._model_rate_limits.popitem(last=False)
        return state

    def _rate_limit_duration(self, state: RateLimitState, now: float,
                             retry_after: Optional[str]) -> float:
        reset_after = max(0.0, self.config.rate_limit_streak_reset_seconds)
        if state.last_failure_at and now - state.last_failure_at >= reset_after:
            state.failure_streak = 0
        state.failure_streak += 1
        state.last_failure_at = now
        parsed_retry_after = retry_after_seconds(retry_after)
        if parsed_retry_after is not None:
            # Retry-After is provider evidence. Do not apply negative jitter
            # that could send another request before the provider permits it.
            return min(self.config.cooldown_max_seconds, parsed_retry_after)
        base = self.config.cooldown_base_seconds * (
            self.config.cooldown_multiplier ** (state.failure_streak - 1)
        )
        jitter = base * self.config.cooldown_jitter * (2 * random.random() - 1)
        return min(self.config.cooldown_max_seconds, max(0.0, base + jitter))

    def report_429(self, retry_after: Optional[str] = None, model: str = "",
                   scope: str = "unknown", scope_source: str = "unknown"):
        """Record a scoped 429; unknown scope is conservatively account-wide."""
        with self._condition:
            now = self._clock()
            effective_scope = scope if scope in {"account", "model"} else "unknown"
            if effective_scope == "model" and not model:
                # The provider declared model scope, but this request has no
                # model key. Enforce conservatively without claiming an
                # account-wide provider limit.
                effective_scope = "unknown"
                scope_source = "unknown"
            if effective_scope == "model" and model:
                model_key = self._model_key(model)
                state = self._bounded_model_rate_state(model_key)
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = scope_source if scope_source in {"header", "body"} else "unknown"
                state.reason = "upstream_429"
                self._model_paused_until[model_key] = max(
                    self._model_paused_until.get(model_key, 0.0), state.not_before
                )
                self._model_pause_reason[model_key] = "429"
                # A paused route returns through one controlled probe, even
                # if it had previously grown beyond one concurrent request.
                self._model_limits[model_key] = 1
            else:
                state = self._account_rate_limit
                duration = self._rate_limit_duration(state, now, retry_after)
                state.not_before = max(state.not_before, now + duration)
                state.scope_source = scope_source if scope_source in {"header", "body"} else "unknown"
                state.reason = "upstream_429"
                self._health_state = "rate_limited"
            self._last_429_time = now
            self._last_retry_after = retry_after or ""
            self._total_429s += 1
            self._recent_429_window.append(now)
            self._condition.notify_all()

    def report_5xx(self, status: int = 503, model: str = ""):
        """Report a 5xx error. May trigger degraded state."""
        with self._condition:
            now = self._clock()
            self._5xx_timestamps.append(now)
            self._recent_5xx_window.append(now)
            self._total_5xxs += 1
            self._prune_windows()
            self._route(model).record_failure(
                "upstream_5xx", status, now
            )
            if model:
                model_key = self._model_key(model)
                self._model_limits[model_key] = 1
                self._model_successes[model_key] = 0
                self._recent_5xx_by_model[model_key].append(now)
            else:
                self._recent_5xx_unattributed.append(now)

            # Degrade the whole environment only on evidence that the failure is
            # broader than one model. A single model's streak is already
            # contained by that model's own limit and its own circuit; degrading
            # every other model to ``degraded_max_concurrent`` because one route
            # is unhealthy removes capacity that was never in question. The
            # bounded environment-wide cap still applies once breadth is
            # established, so a genuinely upstream-wide outage is still bounded.
            models_failing = sum(
                1 for failures in self._recent_5xx_by_model.values() if failures
            )
            if (self._health_state == "healthy" and (
                    models_failing >= max(1, self.config.environment_degradation_min_models)
                    or len(self._recent_5xx_unattributed)
                    >= self.config.circuit_breaker_threshold)):
                self._health_state = "degraded"
                self._degraded_since = self._clock()

            self._condition.notify_all()

    def report_transport_error(self, error_type: str = "unknown", model: str = ""):
        """Report a transport/TLS error."""
        with self._condition:
            lowered = (error_type or "").lower()
            if model and (
                "keypoolexhausted" in lowered
                or "allcircuitsopen" in lowered
                or "all provider circuits" in lowered
            ):
                model_key = self._model_key(model)
                duration = self.config.circuit_breaker_recovery_seconds
                self._model_paused_until[model_key] = max(
                    self._model_paused_until.get(model_key, 0.0),
                    self._clock() + duration,
                )
                self._model_pause_reason[model_key] = "provider_route_exhausted"
                self._model_limits[model_key] = 1
            self._total_transport_errors += 1
            self._recent_transport_error_window.append(self._clock())
            self._prune_windows()
            category = classify_failure(0, error_type)
            self._route(model).record_failure(category, 0, self._clock())
            if model:
                model_key = self._model_key(model)
                self._model_limits[model_key] = (
                    1 if category == "provider_route_exhausted"
                    else max(1, self._model_limit(model) // 2)
                )
                self._model_successes[model_key] = 0
            if self._route(model).state == "OPEN":
                self._health_state = "degraded"
                self._degraded_since = self._degraded_since or self._clock()
            self._condition.notify_all()

    def report_success(self, model: str = "", latency_seconds: Optional[float] = None,
                       output_tokens: Optional[int] = None):
        """Report a successful response.

        ``latency_seconds`` is upstream service time, with the gateway queue wait
        excluded. When ``output_tokens`` is known, the sample is normalised to
        seconds per generated token, because raw duration cannot distinguish a
        60s generation that produced 2700 tokens from a 30s stall that produced
        50. Without a token count the raw duration is used.
        """
        with self._condition:
            now = self._clock()
            reset_after = max(0.0, self.config.rate_limit_streak_reset_seconds)
            account_state = self._account_rate_limit
            if account_state.last_failure_at and now >= account_state.not_before:
                if now - account_state.last_failure_at >= reset_after:
                    account_state.failure_streak = 0
                else:
                    account_state.failure_streak = max(0, account_state.failure_streak - 1)
            model_key = self._model_key(model)
            model_state = self._model_rate_limits.get(model_key)
            if model_state and model_state.last_failure_at and now >= model_state.not_before:
                if now - model_state.last_failure_at >= reset_after:
                    model_state.failure_streak = 0
                else:
                    model_state.failure_streak = max(0, model_state.failure_streak - 1)
            self._route(model).record_success(now)
            if model:
                contract = False
                if latency_seconds is not None and latency_seconds >= 0:
                    latency = float(latency_seconds)
                    if output_tokens and int(output_tokens) > 0 and latency > 0:
                        latency /= float(output_tokens)
                        self._model_latency_basis[model_key] = (
                            "seconds_per_output_token"
                        )
                    else:
                        self._model_latency_basis[model_key] = "service_seconds"
                    previous = self._model_ewma_latency.get(model_key)
                    alpha = 0.2
                    self._model_ewma_latency[model_key] = (
                        latency if previous is None else alpha * latency + (1 - alpha) * previous
                    )
                    # Baseline = rolling median of recent samples, not the first
                    # sample ever observed. The sample itself must already be
                    # upstream service time (see the report_success call site):
                    # if it included the gateway queue wait, congestion would
                    # inflate the EWMA, contract the limit, deepen the queue, and
                    # never recover.
                    samples = self._model_latency_samples.setdefault(
                        model_key,
                        deque(maxlen=max(1, self.config.latency_baseline_window)),
                    )
                    samples.append(latency)
                    ordered = sorted(samples)
                    baseline = ordered[len(ordered) // 2]
                    self._model_latency_baseline[model_key] = baseline
                    contract = (
                        len(samples) >= max(1, self.config.latency_baseline_min_samples)
                        and baseline > 0
                        and self._model_ewma_latency[model_key]
                        > baseline * self.config.latency_contraction_ratio
                        and now - self._model_last_contraction[model_key]
                        >= self.config.latency_contraction_hold_seconds
                    )
                    if contract:
                        # Halve the limit, but do NOT zero the success counter.
                        # Zeroing made the growth gate (>=3 successes)
                        # unreachable while the EWMA stayed above 2x baseline,
                        # so a heavy-tailed latency distribution pinned the
                        # limit at 1 against a ceiling of 8 and never recovered.
                        self._model_limits[model_key] = max(1, self._model_limit(model) // 2)
                        self._model_last_contraction[model_key] = now
                        self._latency_contractions[model_key] += 1
                self._model_successes[model_key] += 1
                if (
                    # One capacity transition per observation: a request that
                    # just contracted must not also grow the limit.
                    not contract
                    and self._model_successes[model_key] >= 3
                    and now - self._model_last_recovery[model_key]
                    >= self.config.adaptive_recovery_interval_seconds
                ):
                    ceiling = self.config.model_max_concurrent or self.config.max_concurrent_global
                    self._model_limits[model_key] = min(
                        ceiling,
                        self._model_limit(model) + max(1, self.config.adaptive_recovery_step),
                    )
                    self._model_successes[model_key] = 0
                    self._model_last_recovery[model_key] = now
            if not self._any_circuit("OPEN") and not self._any_circuit("HALF_OPEN") and not self._is_in_cooldown():
                self._health_state = "healthy"
                self._recent_5xx_window.clear()
            self._update_health_state()
            self._condition.notify_all()

    def close(self):
        """Shut down the admission controller and release every queued ticket."""
        with self._condition:
            self._shutdown = True
            # Drain the queue so tickets with no active waiter do not keep their
            # per-client slot allocated, and so a waiter that wakes observes a
            # shutdown rejection rather than a stale admission. Entries are not
            # set(): a set event means "admitted", and a shutdown rejection must
            # never be misread as success. The waiter sees _shutdown and returns
            # False; its _dequeue() then finds _queue_entry already cleared, so
            # no slot is released twice.
            while self._queue:
                entry = self._queue[0][0]
                self._dequeue(entry)
                entry._admission_state = "controller_shutdown"
            self._condition.notify_all()

    def get_status(self) -> Dict[str, Any]:
        """Diagnostic snapshot."""
        with self._condition:
            self._prune_windows()
            self._update_health_state()
            now = self._clock()
            account_state = self._account_rate_limit
            last_attempt = dict(self._last_attempt_diagnostics)
            last_large_request = dict(self._last_large_request_diagnostic)
            large_state = self._recent_large_requests.get(
                last_large_request.get("fingerprint", "")
            )
            if large_state:
                last_large_request["last_seen_age_seconds"] = max(
                    0.0, now - float(large_state["last_seen"])
                )
            account_scope = (
                "unknown" if account_state.scope_source == "unknown" else "account"
            )
            return {
                "health_state": self._health_state,
                "active_upstream": self._active_count,
                "max_concurrent_global": self.config.max_concurrent_global,
                "max_queue_wait_seconds": self.config.max_queue_wait_seconds,
                "effective_queue_wait_seconds": min(
                    max(0.0, self.config.max_queue_wait_seconds),
                    MAX_GATEWAY_QUEUE_WAIT_SECONDS,
                ),
                "effective_max_concurrent": self._effective_max_concurrent(),
                "active_by_priority": dict(self._active_by_priority),
                "active_by_client": dict(self._client_inflight),
                "accounting_anomalies": self._accounting_anomalies,
                "active_by_model": dict(self._active_by_model),
                "queued": len(self._queue),
                "queued_by_client": {
                    client: count for client, count in self._client_queued.items() if count
                },
                "queued_by_model": {
                    canonical_model_id(item[3]) or "__unknown__": sum(
                        1 for queued in self._queue
                        if (canonical_model_id(queued[3]) or "__unknown__")
                        == (canonical_model_id(item[3]) or "__unknown__")
                    )
                    for item in self._queue
                },
                "cooldown": "yes" if self._is_in_cooldown() else "no",
                "cooldown_remaining_seconds": round(self._cooldown_remaining(), 1),
                "consecutive_429s": account_state.failure_streak,
                "account_rate_limit": {
                    "active": account_state.not_before > now,
                    "scope": account_scope,
                    "scope_source": account_state.scope_source,
                    "failure_streak": account_state.failure_streak,
                    "last_failure_age_seconds": (
                        max(0.0, now - account_state.last_failure_at)
                        if account_state.last_failure_at else None
                    ),
                    "not_before": self._wall_time_for_deadline(account_state.not_before),
                    "remaining_seconds": max(0.0, account_state.not_before - now),
                    "reason": account_state.reason,
                },
                "model_rate_limits": {
                    model: {
                        "active": state.not_before > now,
                        "scope": "model",
                        "scope_source": state.scope_source,
                        "failure_streak": state.failure_streak,
                        "last_failure_age_seconds": max(0.0, now - state.last_failure_at),
                        "not_before": self._wall_time_for_deadline(state.not_before),
                        "remaining_seconds": max(0.0, state.not_before - now),
                        "reason": state.reason,
                    }
                    for model, state in self._model_rate_limits.items()
                },
                "last_upstream_status": last_attempt.get("last_upstream_status", 0),
                "upstream_failure_category": last_attempt.get("upstream_failure_category", ""),
                "upstream_request_id": last_attempt.get("upstream_request_id", ""),
                "rate_limit_scope_source": last_attempt.get("rate_limit_scope_source", ""),
                "retry_not_before": last_attempt.get("retry_not_before", ""),
                "retry_admission_reason": last_attempt.get("retry_admission_reason", ""),
                "remaining_retry_budget_ms": last_attempt.get("remaining_retry_budget_ms"),
                "physical_attempt_count": last_attempt.get("physical_attempt_count", 0),
                "estimated_tokens_basis": last_attempt.get("estimated_tokens_basis", ""),
                "actual_token_estimate_basis": last_attempt.get("actual_token_estimate_basis", ""),
                "actual_input_tokens": last_attempt.get("actual_input_tokens", -1),
                "actual_output_tokens": last_attempt.get("actual_output_tokens", -1),
                "cached_input_tokens": last_attempt.get("cached_input_tokens", -1),
                "raw_cached_input_tokens": last_attempt.get(
                    "raw_cached_input_tokens", -1
                ),
                "cache_ratio": last_attempt.get("cache_ratio", -1.0),
                "cache_usage_anomaly": last_attempt.get("cache_usage_anomaly", ""),
                "wire_payload_bytes": last_attempt.get("wire_payload_bytes", 0),
                "gateway_error_code": last_attempt.get("gateway_error_code", ""),
                "last_attempt": last_attempt,
                "last_large_request": last_large_request,
                "token_estimator_calibration": {
                    model: {
                        "ratio": round(float(state["ratio"]), 4),
                        "samples": int(state["samples"]),
                        "basis": "provider_usage",
                    }
                    for model, state in self._token_calibration.items()
                },
                "total_requests": self._total_requests,
                "total_429s": self._total_429s,
                "total_5xxs": self._total_5xxs,
                "total_transport_errors": self._total_transport_errors,
                "recent_5xx_count": len(self._recent_5xx_window),
                "recent_429_count": len(self._recent_429_window),
                "recent_transport_error_count": len(self._recent_transport_error_window),
                "recent_5xx_models": sorted(
                    model for model, failures in self._recent_5xx_by_model.items() if failures
                ),
                "recent_5xx_unattributed_count": len(self._recent_5xx_unattributed),
                "requests_last_60s": len(self._recent_request_times),
                "circuit_breaker_threshold": self.config.circuit_breaker_threshold,
                "last_429_time": self._last_429_time,
                "last_retry_after": self._last_retry_after,
                "client_totals": dict(self._client_total),
                "provider_id": self._provider_id,
                "endpoint_id": self._endpoint_id,
                "environment": self.route.environment,
                "availability_state": (
                    "OPEN" if self._any_circuit("OPEN") else
                    "HALF_OPEN" if self._any_circuit("HALF_OPEN") else "CLOSED"
                ),
                "last_rejection_reason": self._last_rejection_reason,
                "model_capacity": {
                    model: {
                        "active": self._active_by_model.get(model, 0),
                        "concurrency_limit": limit,
                        "ceiling": self.config.model_max_concurrent or self.config.max_concurrent_global,
                        "paused": self._model_paused_until.get(model, 0.0) > self._clock(),
                        "paused_remaining_seconds": max(
                            0.0, self._model_paused_until.get(model, 0.0) - self._clock()
                        ),
                        "pause_reason": self._model_pause_reason.get(model, ""),
                        "latency_ewma_seconds": self._model_ewma_latency.get(model),
                        "latency_baseline_seconds": self._model_latency_baseline.get(model),
                        "latency_basis": self._model_latency_basis.get(
                            model, "service_seconds"
                        ),
                        "latency_baseline_basis": "rolling_median",
                        "latency_samples": len(self._model_latency_samples.get(model, ())),
                        "latency_contractions": self._latency_contractions.get(model, 0),
                    }
                    for model, limit in self._model_limits.items()
                },
                "circuits": [route.snapshot() for route in self._circuits.values()],
            }




# ===========================================================================
# Streaming helpers
# ===========================================================================


def _iter_bytes(data: bytes):
    """Yield a single bytes object (small buffered error bodies)."""
    if data:
        yield data


def _transport_socket(resp):
    """Return http.client's owned socket used to read the upstream body."""
    fp = getattr(resp, "fp", None)
    if fp is None:
        return None
    raw = getattr(fp, "raw", None)
    sock = getattr(raw, "_sock", None)
    if sock is None:
        # Some Python builds expose the SocketIO through a private owner.
        owner = getattr(fp, "raw", None)
        sock = getattr(owner, "_sock", None)
    return sock


def _set_transport_timeout(resp, timeout: float):
    """Apply a socket deadline to http.client's owned transport.

    http.client does not expose the socket publicly, but its concrete
    ``HTTPResponse.fp`` is a SocketIO with an owned ``raw._sock``. Failure to
    locate or configure that socket is fatal rather than silently ignored.
    """
    if timeout <= 0:
        raise TimeoutError("upstream stream deadline exceeded")
    sock = _transport_socket(resp)
    if sock is None:
        return None
    settimeout = getattr(sock, "settimeout", None)
    if not callable(settimeout):
        raise RuntimeError("streaming transport does not expose an enforceable socket timeout")
    settimeout(timeout)
    return sock


class DownstreamClientDisconnected(ConnectionError):
    """Raised while reading upstream data after the downstream has closed."""


def _iter_read(resp, chunk_size: int = 16 * 1024, deadline: Optional[float] = None,
              first_byte_timeout: Optional[float] = None,
              read_idle_timeout: Optional[float] = None,
              disconnect_check=None):
    """Yield transport chunks while enforcing deadlines and caller cancellation."""
    first = True
    phase_deadline = None
    while True:
        now = time.monotonic()
        if deadline is not None:
            remaining = deadline - now
            if remaining <= 0:
                raise TimeoutError("stream overall deadline exceeded")
        else:
            remaining = None
        phase_timeout = first_byte_timeout if first else read_idle_timeout
        if phase_deadline is None and phase_timeout is not None:
            phase_deadline = now + max(0.0, phase_timeout)
        phase_remaining = (
            max(0.0, phase_deadline - now) if phase_deadline is not None else None
        )
        if phase_remaining is not None and phase_remaining <= 0:
            raise TimeoutError(
                "upstream first-byte timeout" if first else "upstream read-idle timeout"
            )
        active_limits = [value for value in (remaining, phase_remaining) if value is not None]
        active = min(active_limits) if active_limits else None
        socket_timeout = active
        if socket_timeout is not None:
            transport = _set_transport_timeout(resp, max(0.001, socket_timeout))
        else:
            transport = _transport_socket(resp)
        if disconnect_check is not None and transport is not None:
            # Poll readiness before reading so downstream cancellation remains
            # responsive without triggering SocketIO's irreversible
            # "cannot read from timed out object" state. A short socket timeout
            # on each read is unsafe: Python marks the buffered stream unusable
            # after the first timeout. Keep the socket deadline at the full
            # phase/overall limit and use select only while no upstream bytes
            # are ready.
            pending = getattr(transport, "pending", None)
            has_pending = callable(pending) and pending() > 0
            if not has_pending:
                poll_interval = 0.25
                poll_timeout = min(active, poll_interval) if active is not None else poll_interval
                try:
                    readable, _, _ = select.select([transport], [], [], poll_timeout)
                except (OSError, ValueError):
                    readable = [transport]
                if not readable:
                    try:
                        if disconnect_check():
                            raise DownstreamClientDisconnected(
                                "downstream client disconnected while awaiting upstream data"
                            )
                    except DownstreamClientDisconnected:
                        raise
                    except Exception:
                        pass
                    now = time.monotonic()
                    if deadline is not None and now >= deadline:
                        raise TimeoutError("stream overall deadline exceeded")
                    if phase_deadline is not None and now >= phase_deadline:
                        raise TimeoutError(
                            "upstream first-byte timeout" if first
                            else "upstream read-idle timeout"
                        )
                    continue
        read1 = getattr(resp, "read1", None)
        if not callable(read1):
            raise RuntimeError("streaming transport does not expose read1()")
        try:
            chunk = read1(min(max(1, chunk_size), 16 * 1024))
        except TimeoutError as exc:
            if disconnect_check is not None:
                try:
                    if disconnect_check():
                        raise DownstreamClientDisconnected(
                            "downstream client disconnected while awaiting upstream data"
                        ) from exc
                except DownstreamClientDisconnected:
                    raise
                except Exception:
                    pass
                now = time.monotonic()
                if deadline is not None and now >= deadline:
                    raise TimeoutError("stream overall deadline exceeded") from exc
                if phase_deadline is not None and now >= phase_deadline:
                    raise TimeoutError(
                        "upstream first-byte timeout" if first
                        else "upstream read-idle timeout"
                    ) from exc
                continue
            raise TimeoutError(
                "upstream first-byte timeout" if first else "upstream read-idle timeout"
            ) from exc
        except http.client.IncompleteRead as exc:
            if exc.partial:
                first = False
                yield bytes(exc.partial)
            raise
        if not chunk:
            return
        first = False
        phase_deadline = (
            time.monotonic() + max(0.0, read_idle_timeout)
            if read_idle_timeout is not None else None
        )
        yield chunk


def _parse_sse_event(event: bytes) -> Dict[str, Any]:
    event_type = ""
    data_lines: List[str] = []
    for raw_line in event.replace(b"\r\n", b"\n").split(b"\n"):
        line = raw_line.decode("utf-8", errors="replace")
        if not line or line.startswith(":"):
            continue
        field, separator, value = line.partition(":")
        if not separator:
            value = ""
        elif value.startswith(" "):
            value = value[1:]
        if field == "event":
            event_type = value
        elif field == "data":
            data_lines.append(value)
    data = "\n".join(data_lines)
    parsed: Any = data
    if data and data != "[DONE]":
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError:
            pass
    return {"event": event_type, "data": data, "json": parsed}


def _sse_terminal_result(event: bytes, endpoint: str) -> Tuple[Optional[str], Optional[str]]:
    parsed = _parse_sse_event(event)
    names = {parsed["event"]} if parsed["event"] else set()
    payload = parsed["json"]
    if isinstance(payload, dict):
        kind = payload.get("type") or payload.get("event")
        if kind:
            names.add(str(kind))
        response = payload.get("response")
        if isinstance(response, dict) and (response.get("status") or response.get("type")):
            names.add(str(response.get("status") or response.get("type")))
    short = {name.split(".", 1)[-1] for name in names}
    failed = bool({"failed", "error"} & short)
    completed = bool({"completed", "complete"} & short)
    if "/v1/messages" in endpoint:
        completed = completed or "message_stop" in names
        failed = failed or "error" in names
    if "/v1/chat/completions" in endpoint:
        completed = completed or parsed["data"] == "[DONE]" or (
            isinstance(payload, dict) and payload.get("finish_reason") is not None
        )
        failed = failed or isinstance(payload, dict) and payload.get("error") is not None
    return ("completed" if completed else None, "failed" if failed else None)


def _extract_output_text(payload: Any) -> str:
    """
    Assistant-visible text for a provider payload.

    Delegates to the shared adapter so gateway and library cannot drift on how
    provider output is located.
    """
    if _RG is not None:
        from runaway_guard.adapters.sse import extract_output_text as _extract
        return _extract(payload)
    texts: List[str] = []

    def walk(node: Any, depth: int = 0) -> None:
        if depth > 8:
            return
        if isinstance(node, str):
            texts.append(node)
            return
        if isinstance(node, list):
            for item in node:
                walk(item, depth + 1)
            return
        if not isinstance(node, dict):
            return
        direct = node.get("output_text")
        if isinstance(direct, str):
            texts.append(direct)
        for key in ("content", "output"):
            content = node.get(key)
            if isinstance(content, str) and content:
                texts.append(content)
            if isinstance(content, list):
                for block in content:
                    if isinstance(block, dict):
                        value = block.get("text")
                        if isinstance(value, str):
                            texts.append(value)
                    elif isinstance(block, str):
                        texts.append(block)
        for key in ("delta", "message", "response", "choices", "items"):
            if key in node:
                walk(node[key], depth + 1)

    walk(payload)
    return "\n".join(texts)


def _legacy_non_progressing(event: bytes, config: "GatewayConfig") -> bool:
    """
    Fallback no-progress probe used only when the shared guard is unavailable.

    Kept minimal on purpose: the reusable package is the authority, and this
    exists so the gateway is never left unprotected if it cannot be imported.
    """
    try:
        parsed = _parse_sse_event(event)
    except Exception:
        return False
    payload = parsed["json"]
    if not isinstance(payload, dict):
        return False
    if _extract_output_text(payload).strip():
        return False
    response = payload.get("response")
    usage = payload.get("usage")
    if not isinstance(usage, dict) and isinstance(response, dict):
        usage = response.get("usage")
    if isinstance(usage, dict):
        out = usage.get("output_tokens")
        if isinstance(out, (int, float)) and out > 0:
            return False
    return True


def _legacy_classify_terminal(event: bytes, endpoint: str,
                             config: "GatewayConfig",
                             input_tokens: int) -> Optional[str]:
    """Fallback terminal classifier used only when the shared guard is absent."""
    parsed = _parse_sse_event(event)
    completed, failed = _sse_terminal_result(event, endpoint)
    if not completed or failed:
        return None
    payload = parsed["json"]
    if not isinstance(payload, dict):
        return None
    text = _extract_output_text(payload).strip()
    lowered = text.lower()
    if getattr(config, "stub_phrase_detection_enabled", True):
        for phrase in ("the model is starting up", "model is starting up",
                       "model is warming up", "warming up the model",
                       "model is loading, please wait",
                       "loading the model, please wait"):
            if phrase in lowered:
                return "model_warming"
    if not getattr(config, "stub_empty_detection_enabled", True):
        return None
    if input_tokens >= getattr(config, "stub_large_prompt_tokens", 32_000) and not text:
        return "empty_completion"
    return None


def _make_guard_bridge(logical_request_id: str):
    """
    Build a shared-guard bridge for one logical request, or None when the
    package is unavailable.

    The bridge owns classification, fingerprint memory and the wasted-work
    fuse. The gateway owns everything else.
    """
    if _GuardBridge is None:
        return None
    config = GatewayHandler.config
    try:
        bridge_config = _GuardConfig(
            retry=_RetryPolicy(
                transient_attempts=config.stub_retry_budget,
                provider_error_attempts=config.stub_retry_budget,
                backoff_base_seconds=config.retry_base_seconds,
                backoff_max_seconds=config.retry_max_seconds,
            ),
            budget=_guard_budget(config),
            large_prompt_tokens=config.stub_large_prompt_tokens,
            detect_empty_completions=config.stub_empty_detection_enabled,
        )
        if not config.stub_phrase_detection_enabled:
            from dataclasses import replace as _replace
            bridge_config = _replace(bridge_config, transient_phrases=())
        return _GuardBridge(bridge_config, logical_request_id=logical_request_id)
    except Exception:
        return None


def _iter_sse_events(chunks):
    """Yield complete events immediately; discard incomplete terminal data."""
    pending = bytearray()
    for chunk in chunks:
        pending.extend(chunk)
        while True:
            boundary = pending.find(b"\n\n")
            crlf_boundary = pending.find(b"\r\n\r\n")
            if crlf_boundary >= 0 and (boundary < 0 or crlf_boundary < boundary):
                boundary, separator_size = crlf_boundary, 4
            elif boundary >= 0:
                separator_size = 2
            else:
                break
            event = bytes(pending[:boundary + separator_size])
            del pending[:boundary + separator_size]
            if event:
                yield event
    # Any remaining bytes are incomplete framing and are intentionally dropped.

def _upstream_body(resp, encoding: str, expected_length: Optional[int] = None,
                   buffer_until_complete: bool = False,
                   stream_deadline: Optional[float] = None,
                   first_byte_timeout: Optional[float] = None,
                   read_idle_timeout: Optional[float] = None,
                   sse_aware: bool = False, disconnect_check=None,
):
    """Yield body chunks, validating completion before buffered responses."""
    bytes_read = 0
    buffered = []

    def read_chunks():
        nonlocal bytes_read
        chunks = _iter_read(
            resp, 16 * 1024, stream_deadline,
            first_byte_timeout, read_idle_timeout, disconnect_check,
        )
        if sse_aware:
            chunks = _iter_sse_events(chunks)
        for chunk in chunks:
            bytes_read += len(chunk)
            yield chunk

    def validate_length():
        if expected_length is not None and bytes_read != expected_length:
            raise ValueError(
                f"response body length mismatch: expected {expected_length}, "
                f"received {bytes_read}"
            )

    try:
        if encoding in ("gzip", "x-gzip"):
            d = zlib.decompressobj(16 + zlib.MAX_WBITS)  # gzip wrapper
            for chunk in read_chunks():
                out = d.decompress(chunk)
                if out:
                    if buffer_until_complete:
                        buffered.append(out)
                    else:
                        yield out
            if not d.eof:
                raise ValueError("incomplete gzip response body")
            validate_length()
            tail = d.flush()
            if tail:
                if buffer_until_complete:
                    buffered.append(tail)
                else:
                    yield tail
        elif encoding == "deflate":
            d = zlib.decompressobj()  # zlib wrapper
            for chunk in read_chunks():
                out = d.decompress(chunk)
                if out:
                    if buffer_until_complete:
                        buffered.append(out)
                    else:
                        yield out
            if not d.eof:
                raise ValueError("incomplete deflate response body")
            validate_length()
            tail = d.flush()
            if tail:
                if buffer_until_complete:
                    buffered.append(tail)
                else:
                    yield tail
        else:
            for chunk in read_chunks():
                if buffer_until_complete:
                    buffered.append(chunk)
                else:
                    yield chunk
            validate_length()
        if buffer_until_complete:
            payload = b"".join(buffered)
            if payload:
                yield payload
    finally:
        try:
            resp.close()
        except Exception:
            pass


# ===========================================================================
# Gateway handler
# ===========================================================================


#: Client label constraints for cooperative identity mode. The label is
#: caller-supplied, so it identifies a cooperating local client -- it does not
#: authenticate one. Validated rather than truncated: truncation collapsed two
#: labels sharing a prefix into a single fairness bucket.
MAX_CLIENT_LABEL_BYTES = 64
CLIENT_LABEL_PATTERN = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")


class ClientIdentityError(ValueError):
    """Raised when a caller-supplied client label cannot be used as an identity."""


def _validate_client_label(label: str) -> str:
    """Validate a caller-supplied client label for cooperative identity mode.

    Returns the label unchanged, or raises :class:`ClientIdentityError`. The check
    is deliberately conservative: a label that cannot be represented safely is a
    client error, not a silent identity collision.
    """
    if not label:
        raise ClientIdentityError("client label must not be empty")
    encoded_length = len(label.encode("utf-8", errors="replace"))
    if encoded_length > MAX_CLIENT_LABEL_BYTES:
        raise ClientIdentityError(
            f"client label exceeds {MAX_CLIENT_LABEL_BYTES} UTF-8 bytes"
        )
    if not CLIENT_LABEL_PATTERN.match(label):
        raise ClientIdentityError(
            "client label may contain only letters, digits, '.', '_' and '-', "
            "must start with a letter or digit, and be at most "
            f"{MAX_CLIENT_LABEL_BYTES} characters"
        )
    return label


class GatewayHandler(BaseHTTPRequestHandler):
    """HTTP handler for the FI gateway."""

    # Class-level references (set by main())
    #: Primary upstream's controller, kept for backwards compatibility and
    #: for the status endpoint. Request handling uses _ctl() instead.
    admission_controller: AdmissionController = None
    config: GatewayConfig = None
    #: One controller per upstream, keyed by route name. Single-upstream
    #: deployments have exactly one entry under ``provider_id``.
    admission_controllers: Dict[str, AdmissionController] = {}
    #: Environment table keyed by environment name. Set by main().
    environments: Dict[str, str] = {}
    #: The route selected for the request currently being served. Set in
    #: _proxy() before any controller or upstream access; threading means each
    #: handler instance serves exactly one request at a time.
    active_route: Optional[RouteContext] = None
    #: Set when _select_route() could not resolve an environment, so the
    #: request fails locally instead of reaching any upstream.
    route_error: Optional[RouteResolutionError] = None
    #: Shared-guard bridge for the logical request currently in flight. Created
    #: once per logical request so transient retries keep the same logical turn
    #: and share fingerprint/fuse state.
    guard_bridge = None
    log_file_handle = None
    log_lock = threading.Lock()

    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        """Suppress default logging."""
        pass

    # ---- routing ----

    @property
    def route(self) -> RouteContext:
        """The route this request was assigned, defaulting to the primary."""
        if self.active_route is not None:
            return self.active_route
        return RouteContext(
            environment=self.config.provider_id,
            upstream_root=self.config.upstream,
            forwarded_path=self.path,
        )

    def _select_route(self) -> Optional[RouteContext]:
        """Resolve this request's environment, or None when it is unknown.

        Selection is by local path prefix only: an explicit environment prefix
        that is not configured returns None so the caller fails locally. No
        request header influences this, so a client cannot relabel a request
        into another environment.
        """
        try:
            route = resolve_route(self.path, self.config)
        except RouteResolutionError as exc:
            self.route_error = exc
            return None
        self.active_route = route
        return route

    def _send_route_error(self) -> None:
        """Reject a request whose environment is not configured.

        Answered locally with no upstream call and no credential evaluation,
        so an unknown environment can never be served by another environment.
        """
        error = self.route_error or RouteResolutionError(
            "", "unknown environment (unresolved)"
        )
        body = json.dumps(
            {
                "error": {
                    "type": "invalid_request_error",
                    "code": "unknown_environment",
                    "message": (
                        f"Unknown FreeInference environment "
                        f"{error.environment!r}. Configure it with FI_GW_UPSTREAMS "
                        f"or remove the environment prefix from the request path."
                    ),
                }
            }
        ).encode("utf-8")
        try:
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            # Client already went away; nothing further to report.
            pass

    def _controller_for_route(self, route: RouteContext) -> AdmissionController:
        """Admission controller owning this environment's budget and circuits."""
        return self.admission_controllers.get(route.environment) or self.controller

    def _ctl(self) -> AdmissionController:
        """Admission controller for the request being served.

        Resolved per request from active_route, which _select_route() sets
        before any controller access. Falls back to the primary controller so
        a route-less call path still has a valid, primary-scoped controller
        rather than None.
        """
        route = self.active_route
        if route is not None:
            controller = self.admission_controllers.get(route.environment)
            if controller is not None:
                return controller
        if len(self.admission_controllers) == 1:
            return next(iter(self.admission_controllers.values()))
        primary = self.admission_controllers.get(self.config.provider_id)
        if primary is not None:
            return primary
        if self.admission_controller is not None:
            return self.admission_controller
        raise RuntimeError("no admission controller configured")

    def do_GET(self):
        if not self._is_origin_form_target():
            self._send_invalid_target()
            return
        path = self.path.split("?", 1)[0]
        if path == "/__fi_gateway_status":
            self._handle_status()
        elif path == "/__fi_gateway_health":
            self._handle_health()
        elif self._is_proxy_path(path):
            self._proxy(method="GET")
        else:
            self.send_error(404, "not found")

    def do_POST(self):
        if not self._is_origin_form_target():
            self._send_invalid_target()
            return
        path = self.path.split("?", 1)[0]
        if self._is_proxy_path(path):
            self._proxy(method="POST")
        else:
            self.send_error(404, "not found")

    def _is_origin_form_target(self) -> bool:
        """Reject absolute-form and authority-form targets before routing."""
        return self.path.startswith("/") and not self.path.startswith("//")

    def _send_invalid_target(self) -> None:
        """Return a local error without reflecting an untrusted request target."""
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": "invalid_request_target",
                "message": "Only origin-form request targets are accepted.",
            }
        }).encode("utf-8")
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True

    def _send_client_error(self, status: int, code: str, message: str) -> None:
        """Send a JSON error response for a request the gateway itself rejects."""
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": code,
                "message": message,
            }
        }).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            # Client already went away; nothing further to report.
            pass
        self.close_connection = True

    def _is_proxy_path(self, path: str) -> bool:
        """True for any path this gateway proxies: primary or an environment.

        Accepts the primary surfaces (/v1..., /anthropic/v1...) and any
        ``/<segment>/v1...`` shape, where ``<segment>`` names an environment.
        An explicitly named but unconfigured environment therefore reaches
        _proxy() and is rejected there with a local configuration error naming
        the available environments, instead of masquerading as a 404 or being
        served by the primary environment.
        """
        for surface in ("/v1", "/anthropic/v1"):
            if path == surface or path.startswith(surface + "/"):
                return True
        # ``/<segment>/v1`` or ``/<segment>/anthropic/v1`` asks for an
        # environment; whether it exists is decided in _proxy(), not here.
        segments = [seg for seg in path.split("/") if seg]
        if len(segments) >= 2 and re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", segments[0]
        ):
            if segments[1] == "v1" or segments[1] == "anthropic":
                return True
        return False

    def _handle_status(self):
        """Diagnostics for every environment, not only the primary one.

        The primary environment's fields stay at the top level so existing
        consumers keep working; ``environments`` adds the per-environment view,
        so a staging 429, degraded streak, or open circuit is diagnosable
        without changing production's numbers.
        """
        status = dict(self.admission_controller.get_status())
        environments: Dict[str, Any] = {}
        for name, controller in (self.admission_controllers or {}).items():
            try:
                environments[name] = controller.get_status()
            except Exception:
                continue
        if not environments:
            environments[status.get("environment", "primary")] = status
        status["environments"] = environments
        body = json.dumps(status, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _handle_health(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(b"ok")))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(b"ok")

    # ---- proxy logic ----

    def _resolve_authenticated_client(self) -> Optional[str]:
        """Resolve the trusted client identity from the gateway credential.

        Returns the configured client name, or ``None`` when the credential is
        absent or does not match. Comparison is constant-time, and the caller's
        claimed identity is discarded, so rotating labels cannot change the
        allowance a request consumes.
        """
        presented = self.headers.get(GATEWAY_CREDENTIAL_HEADER, "")
        if not presented:
            return None
        for credential in self.config.client_credentials:
            if hmac.compare_digest(presented, credential.secret):
                return credential.name
        return None

    def _identify_client(self) -> str:
        if self.config.client_identity_mode == "authenticated":
            trusted = self._resolve_authenticated_client()
            if trusted is None:
                # Never fall back to cooperative mode: that would let a caller
                # opt out of authentication simply by omitting the credential.
                raise ClientIdentityError(
                    "a valid gateway client credential is required when "
                    "client_identity_mode is 'authenticated'"
                )
            return trusted
        explicit = self.headers.get("X-FI-Local-Client", "").strip()
        if explicit:
            # Validated, never truncated: truncation collapsed two labels sharing
            # a 64-character prefix into one fairness bucket. An unusable label is
            # a client error, reported before admission.
            return _validate_client_label(explicit)
        # Classify from the environment-resolved upstream path, so the same
        # surface reached through an environment prefix (/staging/v1/responses)
        # is identified exactly like the primary one. ``self.route`` is resolved
        # once at request entry; matching on the raw local path left every
        # /<environment>/v1/... request classified as "unknown", which silently
        # disabled per-client attribution for that environment.
        path = (self.route.forwarded_path or self.path).split("?", 1)[0]
        if path.startswith("/anthropic/") or path == "/v1/messages":
            return "claude"
        if path == "/v1/responses":
            return "codex"
        if path == "/v1/chat/completions":
            return "openai-compatible"
        return "unknown"

    def _send_stream_response(self, status: int, headers: Dict[str, str], body_iter,
                              endpoint: str = "", expect_sse_terminal: bool = False,
                              estimated_input_tokens: int = 0):
        stub_input_tokens = max(0, int(estimated_input_tokens or 0))
        metrics = {
            "headers_committed": False, "body_finished": False, "bytes_sent": 0,
            "first_event_latency_ms": 0.0, "last_event_at": 0.0,
            "terminal_event_present": None, "terminal_failure": False,
            "cancellation_cause": "", "stub_reason": "", "stub_text": "",
            "suppressed_terminal": False, "pre_commit_no_progress": False,
            # Shared-guard telemetry (see runaway_guard.compat).
            "guard_disposition": "", "guard_detector": "", "guard_fingerprint": "",
            "guard_tripped": False, "guard_retry": False,
            "guard_wasted_tokens": 0, "guard_reason": "",
            "actual_input_tokens": -1, "actual_output_tokens": -1,
            "cached_input_tokens": -1, "raw_cached_input_tokens": -1,
            "cache_usage_anomaly": "",
        }
        stream_error = None
        client_disconnected = False
        started = time.monotonic()

        def note_stub(chunk: bytes, reason: str):
            metrics["stub_reason"] = reason
            metrics["stub_text"] = _extract_output_text(
                _parse_sse_event(chunk)["json"]).strip()[:200]

        def classify(chunk: bytes) -> Optional[str]:
            """
            Ask the shared guard whether this terminal event represents real
            work. Returns a no-progress reason, or None to forward it.

            When the reusable package is unavailable this falls back to the
            legacy inline behaviour so the gateway still protects itself.
            """
            if not expect_sse_terminal:
                return None
            bridge = getattr(self, "guard_bridge", None)
            if bridge is not None:
                verdict = bridge.classify(
                    chunk, input_tokens=stub_input_tokens,
                    http_status=status or None, endpoint=endpoint)
                metrics["guard_disposition"] = verdict.disposition
                metrics["guard_detector"] = verdict.detector
                metrics["guard_fingerprint"] = verdict.fingerprint
                metrics["guard_tripped"] = verdict.tripped
                metrics["guard_retry"] = verdict.retry
                metrics["guard_wasted_tokens"] = verdict.wasted_tokens
                if verdict.tripped:
                    metrics["guard_reason"] = verdict.reason
                return verdict.reason if verdict.is_no_progress else None
            return _legacy_classify_terminal(chunk, endpoint, self.config,
                                             stub_input_tokens)

        def write_chunk(chunk: bytes):
            usage = _provider_usage(chunk, expect_sse_terminal)
            if "actual_input_tokens" in usage:
                metrics["actual_input_tokens"] = usage["actual_input_tokens"]
            if "actual_output_tokens" in usage:
                metrics["actual_output_tokens"] = usage["actual_output_tokens"]
            if "cached_input_tokens" in usage:
                metrics["cached_input_tokens"] = usage["cached_input_tokens"]
            if "raw_cached_input_tokens" in usage:
                metrics["raw_cached_input_tokens"] = usage["raw_cached_input_tokens"]
            if usage.get("cache_usage_anomaly"):
                metrics["cache_usage_anomaly"] = usage["cache_usage_anomaly"]
            self.wfile.write(("%X\r\n" % len(chunk)).encode("ascii"))
            self.wfile.write(chunk)
            self.wfile.write(b"\r\n")
            self.wfile.flush()
            metrics["bytes_sent"] += len(chunk)
            if metrics["first_event_latency_ms"] == 0:
                metrics["first_event_latency_ms"] = (time.monotonic() - started) * 1000
            metrics["last_event_at"] = time.time()
            if expect_sse_terminal:
                completed, failed = _sse_terminal_result(chunk, endpoint)
                if completed:
                    metrics["terminal_event_present"] = True
                if failed:
                    metrics["terminal_failure"] = True

        def write_terminal(chunk: bytes):
            """Classify a terminal event *before* forwarding it.

            A stub must never reach the client: a forwarded
            ``response.completed`` is indistinguishable from real work, and the
            Codex goal loop treats it as a successful turn and continues. When
            headers are already committed the terminal event is suppressed so
            the client observes a truncated stream (a failure) rather than a
            success it would act on.
            """
            reason = classify(chunk)
            if not reason:
                write_chunk(chunk)
                return
            note_stub(chunk, reason)
            metrics["suppressed_terminal"] = True
            metrics["pre_commit_no_progress"] = True
            raise RuntimeError(
                f"upstream returned non-progressing completion ({reason})")

        try:
            first_chunk = None
            if not expect_sse_terminal:
                try:
                    first_chunk = next(body_iter, None)
                except Exception as exc:
                    stream_error = exc
            else:
                # Pre-commit gate. Providers commonly answer a warmup stub as a
                # single terminal event, so classify the first chunk BEFORE any
                # header is sent. This keeps headers_committed False, which is
                # what makes a same-logical-turn retry possible.
                try:
                    first_chunk = next(body_iter, None)
                except Exception as exc:
                    stream_error = exc
                if stream_error is None and first_chunk is not None:
                    pre_reason = classify(first_chunk)
                    bridge_probe = getattr(self, "guard_bridge", None)
                    probe_reason = None
                    if bridge_probe is not None:
                        probe = bridge_probe.classify(
                            first_chunk, input_tokens=stub_input_tokens,
                            http_status=status or None, endpoint=endpoint)
                        probe_reason = probe.reason if probe.is_no_progress else None
                    # The shared guard is the authority. The legacy probe may only
                    # speak when the guard is unavailable, and only for a
                    # *terminal* event.
                    #
                    # This guard exists precisely because the legacy probe was
                    # wrong: applied to the first chunk of a normal stream it
                    # sees an event that legitimately carries no assistant text
                    # yet (`response.created`) and concluded the whole response
                    # was empty, withholding every healthy request. The guard
                    # classifies that same chunk as VALID; that verdict must not
                    # be discarded by a weaker signal.
                    legacy_may_speak = (
                        bridge_probe is None
                        and _sse_terminal_result(first_chunk, endpoint)[0] is not None
                    )
                    if (
                        not pre_reason
                        and probe_reason is None
                        and legacy_may_speak
                        and _legacy_non_progressing(first_chunk, self.config)
                    ):
                        # Unrecognised no-progress shape: withhold the
                        # completion (the client must not act on it) but leave
                        # stub_reason empty so the fuse tier, not the stub tier,
                        # is what bounds it.
                        metrics["pre_commit_no_progress"] = True
                        metrics["stub_text"] = _extract_output_text(
                            _parse_sse_event(first_chunk)["json"]).strip()[:200]
                        stream_error = RuntimeError(
                            "upstream returned a non-progressing completion")
                        first_chunk = None
                    elif pre_reason:
                        note_stub(first_chunk, pre_reason)
                        metrics["pre_commit_no_progress"] = True
                        stream_error = RuntimeError(
                            "upstream returned non-progressing completion "
                            f"({pre_reason})")
                        first_chunk = None
            if stream_error is None:
                try:
                    self.send_response(status if status > 0 else 502)
                    for key, value in headers.items():
                        if key.lower() in (
                            "connection", "transfer-encoding", "content-length", "content-encoding"
                        ):
                            continue
                        self.send_header(key, value)
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    metrics["headers_committed"] = True
                    if first_chunk:
                        try:
                            if expect_sse_terminal and _sse_terminal_result(
                                    first_chunk, endpoint)[0]:
                                write_terminal(first_chunk)
                            else:
                                write_chunk(first_chunk)
                        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                            client_disconnected = True
                            metrics["cancellation_cause"] = "client_disconnected"
                    if not client_disconnected:
                        try:
                            for chunk in body_iter:
                                if not chunk:
                                    continue
                                if expect_sse_terminal and _sse_terminal_result(
                                        chunk, endpoint)[0]:
                                    write_terminal(chunk)
                                else:
                                    write_chunk(chunk)
                            # A stub detected mid-stream already raised in
                            # write_terminal; reaching here means the stream
                            # was clean.
                            if expect_sse_terminal:
                                if metrics["terminal_failure"]:
                                    raise RuntimeError("upstream SSE terminal failure event received")
                                if not metrics["terminal_event_present"]:
                                    raise RuntimeError("HTTP body ended without required SSE terminal event")
                            self.wfile.write(b"0\r\n\r\n")
                            self.wfile.flush()
                            metrics["body_finished"] = True
                        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                            client_disconnected = True
                            metrics["cancellation_cause"] = "client_disconnected"
                        except Exception as exc:
                            stream_error = exc
                            metrics["cancellation_cause"] = type(exc).__name__
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    client_disconnected = True
                    metrics["cancellation_cause"] = "client_disconnected"
                except Exception as exc:
                    stream_error = exc
                    metrics["cancellation_cause"] = type(exc).__name__
        finally:
            try:
                close = getattr(body_iter, "close", None)
                if close:
                    close()
            except Exception:
                pass
            self.close_connection = True
        if isinstance(stream_error, DownstreamClientDisconnected):
            client_disconnected = True
            metrics["cancellation_cause"] = "client_disconnected"
        return metrics, stream_error, client_disconnected

    def _gateway_response_headers(self, model: str, attempt: int) -> Dict[str, str]:
        """Expose safe control-plane metadata without changing provider JSON."""
        # The controller for THIS request's environment: reading the primary
        # controller here reported production's state on staging responses.
        status = self._ctl().get_status()
        model_status = status.get("model_capacity", {}).get(model, {})
        safe_model = re.sub(r"[^A-Za-z0-9._:-]", "_", model)[:128]
        return {
            "X-FI-Gateway-State": str(status.get("health_state", "unknown")),
            "X-FI-Gateway-Model": safe_model or "unknown",
            "X-FI-Gateway-Attempt": str(max(1, attempt)),
            "X-FI-Gateway-Retry-Count": str(max(0, attempt - 1)),
            "X-FI-Gateway-Queue-Depth": str(status.get("queued", 0)),
            "X-FI-Gateway-Model-Active": str(model_status.get("active", 0)),
            "X-FI-Gateway-Model-Limit": str(model_status.get("concurrency_limit", 0)),
            "X-FI-Gateway-Request-ID": getattr(self, "_gateway_request_id", ""),
        }

    def _retry_delay(self, attempt: int, retry_after: Optional[str]) -> float:
        """Return bounded exponential backoff with small release jitter."""
        advertised = retry_after_seconds(retry_after)
        base = (
            advertised
            if advertised is not None
            else self.config.retry_base_seconds * (2 ** max(0, attempt))
        )
        base = min(self.config.retry_max_seconds, max(0.0, base))
        jitter = base * self.config.retry_jitter * (2 * random.random() - 1)
        return min(self.config.retry_max_seconds, max(0.0, base + jitter))

    @staticmethod
    def _retryable_failure(status: int, category: str) -> bool:
        """
        Whether a failed attempt is worth repeating.

        ``edge_rejection`` is deliberately excluded. A WAF/CDN refusal is
        deterministic for this client, so an immediate retry only repeats the
        same blocked request -- and would keep an upstream circuit open against
        a provider that is actually healthy. The caller should fix its client
        identity rather than hammer the edge.
        """
        if category in {"edge_rejection", "upstream_redirect_rejected"}:
            return False
        return status == 429 or category in {
            "provider_route_exhausted", "upstream_5xx", "timeout", "tls",
            "connection", "transport",
        }

    def _new_guard_bridge(self, logical_request_id: str):
        """One bridge per logical request: retries share logical-turn state."""
        bridge = _make_guard_bridge(logical_request_id)
        self.guard_bridge = bridge
        return bridge

    def _proxy(self, method: str):
        # Environment is resolved exactly once, before anything is forwarded,
        # and is bound to this request for every retry and streaming attempt.
        # An unknown environment fails here locally: no upstream is contacted,
        # so a staging request can never be served from production.
        route = self._select_route()
        if route is None:
            self._send_route_error()
            return
        self.active_route = route
        # Bodyless requests (notably GET /v1/models) do not require or expect
        # Content-Length. Only body-bearing methods go through _read_body().
        body = b"" if method in {"GET", "HEAD", "DELETE"} else self._read_body()
        if body is None:
            return
        body, sanitized_patterns = sanitize_unsupported_schema_patterns(body)

        # Identify client. In cooperative mode the label is caller-supplied, so it
        # is validated rather than trusted: an unusable label is a client error,
        # reported before admission or any upstream I/O.
        try:
            client = self._identify_client()
        except ClientIdentityError as exc:
            self._send_client_error(400, "invalid_client_identity", str(exc))
            return
        session_id = self.headers.get("X-FI-Local-Session", "")
        raw_model = self._extract_model(body)
        route_model = canonical_model_id(raw_model)

        # Estimate tokens and classify
        est_tokens = estimate_tokens(body, self.config.chars_per_token)
        actual_token_estimate = self._ctl().estimate_actual_tokens(
            route_model, body, self.config.chars_per_token
        )
        incoming_request_id = _safe_provider_identifier((
            self.headers.get("X-Request-ID")
            or self.headers.get("X-Client-Request-ID")
            or ""
        ), 160)
        large_request_diagnostic = self._ctl().record_large_request(
            method,
            self.path.split("?", 1)[0],
            route_model,
            body,
            est_tokens,
            incoming_request_id,
        )
        size_bucket = classify_request_size(est_tokens, self.config)
        request_kind = classify_request_kind(
            body, self.headers.get("X-FI-Request-Intent", "")
        )
        priority = kind_to_priority(request_kind)

        # Build a payload-free request record before admission so queued and
        # rejected requests have the same correlation identity as upstream work.
        request_id = hashlib.sha256(
            f"{time.time()}{random.random()}".encode()
        ).hexdigest()[:12]
        self._gateway_request_id = request_id
        logical_monotonic_started = time.monotonic()
        log_entry = RequestLogEntry(
            request_id=request_id,
            logical_request_id=request_id,
            incoming_request_id=incoming_request_id,
            monotonic_started=logical_monotonic_started,
            timestamp_started=time.time(),
            client=client,
            session_id=session_id,
            endpoint=self.path.split("?", 1)[0],
            model=raw_model,
            resolved_model=route_model,
            provider_id=self._ctl()._provider_id,
            endpoint_id=self._ctl()._endpoint_id,
            request_body_size=len(body),
            wire_payload_bytes=len(body),
            estimated_input_tokens=est_tokens,
            estimated_actual_input_tokens=actual_token_estimate["estimated_input_tokens"],
            raw_estimated_input_tokens=actual_token_estimate["raw_estimate"],
            conservative_admission_cost=est_tokens,
            token_estimator_calibration_samples=actual_token_estimate["calibration_samples"],
            actual_token_estimate_basis=actual_token_estimate["basis"],
            estimated_tokens_basis="serialized_json_bytes_conservative_estimate",
            request_fingerprint=large_request_diagnostic.get("fingerprint", ""),
            repeated_submission_count=large_request_diagnostic.get("repeat_count", 0),
            seconds_since_previous_identical_request=large_request_diagnostic.get(
                "previous_request_seconds_ago", -1.0
            ),
            request_kind=request_kind,
            request_priority=priority,
            request_size_bucket=size_bucket,
            stream_requested=self._extract_stream_requested(body),
            active_upstream_count=self._ctl().get_status()["active_upstream"],
            queue_depth=self._ctl().get_status()["queued"],
        )
        route = self._ctl()._route(route_model)
        log_entry.circuit_id = route.circuit_id
        log_entry.circuit_state = route.state

        admission_result: Dict[str, Any] = {}
        admission_budget = self._effective_queue_wait_seconds()
        admission_event = self._admit_request(
            log_entry,
            client,
            priority,
            route_model,
            timeout=admission_budget,
            result_diagnostic=admission_result,
        )
        if admission_event is None:
            reason = admission_result.get("rejection_reason", "")
            if reason == "client_disconnected":
                log_entry.cancellation_cause = "client_disconnected"
                log_entry.downstream_outcome = "disconnected"
                log_entry.downstream_status = 499
                log_entry.http_status = 499
                log_entry.gateway_error_code = "CLIENT_DISCONNECTED_BEFORE_ADMISSION"
                log_entry.error = "client disconnected while waiting for admission"
                log_entry.final_gateway_outcome = "client_disconnected"
                self.close_connection = True
                self._complete_request_log(log_entry)
                return

            # Rejected — use request-local diagnostics, not shared mutable status.
            status = self._ctl().get_status()
            diagnostic = self._ctl().admission_diagnostic(
                client, priority, route_model
            )
            diagnostic.update(admission_result)
            reason = diagnostic.get("rejection_reason", "")
            rate_limited = reason == "rate_limit_backoff"
            circuit_open = reason == "provider_circuit_open"
            model_paused = reason == "model_paused"
            retry_after = max(1, int(float(diagnostic.get("retry_after_seconds", 0)) + 0.999))
            model_rate_limited = model_paused and diagnostic.get("model_pause_reason") == "429"
            upstream_rate_limited = rate_limited or model_rate_limited
            if circuit_open:
                error_message = "the requested provider route is temporarily unavailable"
                error_code = "ALL_PROVIDER_CIRCUITS_OPEN"
            elif rate_limited:
                error_message = "upstream rate limit cooldown is active"
                error_code = "UPSTREAM_RATE_LIMITED_COOLDOWN"
            elif model_rate_limited:
                error_message = "upstream model rate limit cooldown is active"
                error_code = "UPSTREAM_MODEL_RATE_LIMITED_COOLDOWN"
            elif model_paused:
                error_message = "model capacity is paused"
                error_code = "MODEL_CAPACITY_PAUSED"
            elif reason == "admission_timeout":
                error_message = "gateway queue wait exceeded its request budget"
                error_code = "GATEWAY_QUEUE_TIMEOUT"
            else:
                error_message = "gateway at capacity"
                error_code = "GATEWAY_AT_CAPACITY"
            downstream_status = 429 if upstream_rate_limited else 503
            log_entry.http_status = downstream_status
            log_entry.downstream_status = downstream_status
            log_entry.gateway_error_code = error_code
            log_entry.retry_admission_reason = reason
            log_entry.error = error_message
            log_entry.failure_category = "gateway_capacity"
            log_entry.final_gateway_outcome = error_code
            resp_body = json.dumps({
                "error": error_message,
                "error_code": error_code,
                "model": route_model,
                "provider": self._ctl()._provider_id,
                "endpoint_id": self._ctl()._endpoint_id,
                "retry_after_seconds": retry_after,
                "gateway_state": status["health_state"],
                "upstream_status": 429 if upstream_rate_limited else None,
                "downstream_status": downstream_status,
                "gateway_error_code": error_code,
                "rate_limit_scope": diagnostic.get("rate_limit_scope", ""),
                "rate_limit_scope_source": diagnostic.get("rate_limit_scope_source", ""),
                "retry_not_before": diagnostic.get("retry_not_before", ""),
                "retry_admission_reason": diagnostic.get("retry_admission_reason", reason),
                "request_fingerprint": large_request_diagnostic.get("fingerprint", ""),
                "repeated_submission_count": large_request_diagnostic.get("repeat_count", 0),
                "incoming_request_id": _safe_provider_identifier(incoming_request_id, 160),
            }).encode("utf-8")
            self._ctl().record_attempt_diagnostics({
                "last_upstream_status": status.get("last_upstream_status", 0),
                "upstream_request_id": status.get("upstream_request_id", ""),
                "rate_limit_scope": diagnostic.get("rate_limit_scope", ""),
                "rate_limit_scope_source": diagnostic.get("rate_limit_scope_source", ""),
                "retry_not_before": diagnostic.get("retry_not_before", ""),
                "retry_admission_reason": diagnostic.get("retry_admission_reason", reason),
                "physical_attempt_count": status.get("physical_attempt_count", 0),
                "estimated_tokens_basis": status.get("estimated_tokens_basis", ""),
                "provider_error_code": status.get("last_attempt", {}).get(
                    "provider_error_code", ""
                ),
                "provider_error_type": status.get("last_attempt", {}).get(
                    "provider_error_type", ""
                ),
                "remaining_retry_budget_ms": None,
                "upstream_failure_category": "rate_limited" if upstream_rate_limited else "",
                "gateway_error_code": error_code,
            })
            try:
                self.send_response(downstream_status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", str(retry_after))
                for key, value in self._gateway_response_headers(route_model, 1).items():
                    self.send_header(key, value)
                self.send_header("Connection", "close")
                self.send_header("Content-Length", str(len(resp_body)))
                self.end_headers()
                self.wfile.write(resp_body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                log_entry.cancellation_cause = "client_disconnected"
                log_entry.downstream_outcome = "disconnected"
            finally:
                self.close_connection = True
                self._complete_request_log(log_entry)
            return

        # One shared-guard bridge per logical request: retries share its state.
        self._new_guard_bridge(request_id)

        # Forward to upstream. Retries are owned here so a logical client
        # request cannot multiply through independent client/SDK retry loops.
        started = False
        admitted = True
        client_disconnected = False
        active_priority = priority
        attempt = 0
        max_retries = max_retries_for_size(size_bucket, self.config)
        retry_started = time.monotonic()
        attempt_started = time.monotonic()
        try:
            while True:
                attempt_started = time.monotonic()
                resp_status, resp_headers, body_iter, error = self._forward(method, body)
                known_categories = {
                    "rate_limited", "authentication", "provider_route_exhausted",
                    "model_unavailable", "upstream_5xx", "timeout", "tls",
                    "connection", "transport", "client_request",
                    "upstream_redirect_rejected",
                }
                failure_category = (
                    error if error in known_categories
                    else classify_failure(resp_status, error)
                )
                retry_after = retry_after_from_headers(resp_headers)
                provider_metadata: Dict[str, Any] = {}
                downstream_status = resp_status
                if failure_category == "upstream_redirect_rejected":
                    # The upstream redirect is diagnostic input only. Do not
                    # expose its Location or body, and never follow it with the
                    # gateway's credentials. Keep the selected endpoint and
                    # actual redirect status in the attempt log.
                    resp_headers = {"content-type": "application/json"}
                    downstream_status = 502
                    redirect_body = json.dumps({
                        "error": {
                            "type": "upstream_error",
                            "code": "upstream_redirect_rejected",
                            "message": "Upstream redirect rejected by gateway.",
                        },
                        "error_code": "upstream_redirect_rejected",
                        "gateway_error_code": "upstream_redirect_rejected",
                        "upstream_status": resp_status,
                        "downstream_status": 502,
                        "upstream_failure_category": "upstream_redirect_rejected",
                    }).encode("utf-8")
                    body_iter = _iter_bytes(redirect_body)
                if resp_status == 429:
                    # _forward has already bounded the HTTPError body to 64 KiB.
                    # Consume/replay that small buffer so diagnostics never keep
                    # arbitrary provider text and the final 429 remains intact.
                    error_body = b"".join(body_iter)[:65_536]
                    body_iter = _iter_bytes(error_body)
                    provider_metadata = safe_rate_limit_metadata(resp_headers, error_body)

                if resp_status == 429:
                    self._ctl().report_429(
                        retry_after=retry_after, model=route_model,
                        scope=provider_metadata.get("rate_limit_scope", "unknown"),
                        scope_source=provider_metadata.get("rate_limit_scope_source", "unknown"),
                    )
                elif (resp_status in (500, 502, 503, 504)
                      and failure_category == "upstream_5xx"):
                    self._ctl().report_5xx(
                        status=resp_status, model=route_model
                    )
                elif failure_category == "provider_route_exhausted":
                    self._ctl().report_transport_error(
                        error, model=route_model
                    )
                elif resp_status == 0:
                    self._ctl().report_transport_error(
                        error, model=route_model
                    )

                attempt_log = {
                    "attempt": attempt + 1,
                    "request_id": f"{request_id}-a{attempt + 1}",
                    "http_status": resp_status,
                    "upstream_status": resp_status,
                    "downstream_status": None,
                    "gateway_error_code": "",
                    "upstream_failure_category": failure_category,
                    "error": error,
                    "upstream_request_id": provider_metadata.get(
                        "upstream_request_id", _safe_provider_identifier(resp_headers.get("x-request-id", ""), 160)
                    ),
                    "rate_limit_scope": provider_metadata.get("rate_limit_scope", ""),
                    "rate_limit_scope_source": provider_metadata.get("rate_limit_scope_source", ""),
                    "provider_error_code": provider_metadata.get("provider_error_code", ""),
                    "provider_error_type": provider_metadata.get("provider_error_type", ""),
                    "retry_after_seconds": retry_after_seconds(retry_after),
                    "retry_decision": "pending" if resp_status == 429 else "not_applicable",
                    "body_committed": False,
                    "headers_committed": False,
                    "body_finished": False,
                    "upstream_bytes": 0,
                    "downstream_bytes": 0,
                    "terminal_event_present": None,
                    "cancellation_cause": "",
                }
                log_entry.physical_attempts.append(attempt_log)
                log_entry.physical_attempt_count = len(log_entry.physical_attempts)
                log_entry.request_id = attempt_log["request_id"]
                log_entry.upstream_status = resp_status
                log_entry.last_upstream_status = resp_status
                log_entry.upstream_failure_category = failure_category
                if resp_status == 429:
                    log_entry.rate_limit_scope = provider_metadata.get("rate_limit_scope", "unknown")
                    log_entry.rate_limit_scope_source = provider_metadata.get("rate_limit_scope_source", "unknown")
                    log_entry.provider_error_code = provider_metadata.get("provider_error_code", "")
                    log_entry.provider_error_type = provider_metadata.get("provider_error_type", "")
                    log_entry.upstream_request_id = attempt_log["upstream_request_id"]
                    for header_name in (
                        "retry-after", "x-ratelimit-limit", "x-ratelimit-remaining",
                        "x-ratelimit-reset", "x-ratelimit-scope",
                    ):
                        if header_name in resp_headers:
                            log_entry.rate_limit_headers[header_name] = str(resp_headers[header_name])[:160]
                    readiness = self._ctl().retry_readiness(
                        client, 1, route_model, retry_started + self.config.retry_total_seconds
                    )
                    log_entry.retry_not_before = readiness.get("retry_not_before", "")
                    log_entry.retry_admission_reason = readiness.get("retry_admission_reason", "")
                    self._ctl().record_attempt_diagnostics({
                        "last_upstream_status": resp_status,
                        "upstream_request_id": log_entry.upstream_request_id,
                        "rate_limit_scope": log_entry.rate_limit_scope,
                        "rate_limit_scope_source": log_entry.rate_limit_scope_source,
                        "retry_not_before": log_entry.retry_not_before,
                        "retry_admission_reason": log_entry.retry_admission_reason,
                        "physical_attempt_count": log_entry.physical_attempt_count,
                        "estimated_tokens_basis": log_entry.estimated_tokens_basis,
                        "provider_error_code": log_entry.provider_error_code,
                        "provider_error_type": log_entry.provider_error_type,
                        "retry_after_seconds": attempt_log["retry_after_seconds"],
                        "remaining_retry_budget_ms": readiness.get(
                            "remaining_retry_budget_ms"
                        ),
                        "upstream_failure_category": failure_category,
                    })
                else:
                    log_entry.upstream_request_id = _safe_provider_identifier(
                        resp_headers.get("x-request-id", ""), 160
                    )
                    self._ctl().record_attempt_diagnostics({
                        "last_upstream_status": resp_status,
                        "upstream_request_id": log_entry.upstream_request_id,
                        "rate_limit_scope": "",
                        "rate_limit_scope_source": "",
                        "retry_not_before": "",
                        "retry_admission_reason": "",
                        "physical_attempt_count": log_entry.physical_attempt_count,
                        "estimated_tokens_basis": log_entry.estimated_tokens_basis,
                        "provider_error_code": "",
                        "provider_error_type": "",
                        "retry_after_seconds": None,
                        "remaining_retry_budget_ms": None,
                        "upstream_failure_category": failure_category,
                    })
                log_entry.header_latency_ms = (time.monotonic() - attempt_started) * 1000
                retryable = self._retryable_failure(resp_status, failure_category)
                retry_deadline = retry_started + self.config.retry_total_seconds
                retry_time_remaining = retry_deadline - time.monotonic()
                if (resp_status == 429 and retryable and attempt < max_retries
                        and retry_time_remaining > 0):
                    # Drain the short error body so the urllib response is
                    # closed before the next physical attempt is admitted.
                    for _ in body_iter:
                        pass
                    self._ctl().release(
                        client, active_priority, route_model, ticket=admission_event
                    )
                    admitted = False
                    readiness = self._ctl().retry_readiness(
                        client, 1, route_model, retry_deadline
                    )
                    remaining = retry_deadline - time.monotonic()
                    log_entry.remaining_retry_budget_ms = max(0, int(remaining * 1000))
                    log_entry.retry_admission_reason = readiness.get(
                        "retry_admission_reason", "unknown"
                    )
                    log_entry.retry_not_before = readiness.get("retry_not_before", "")

                    def send_retry_failure(status_code: int, gateway_code: str,
                                           message: str, diagnostic: Dict[str, Any]):
                        log_entry.http_status = status_code
                        log_entry.downstream_status = status_code
                        log_entry.gateway_error_code = gateway_code
                        attempt_log["downstream_status"] = status_code
                        attempt_log["gateway_error_code"] = gateway_code
                        log_entry.retry_admission_reason = diagnostic.get(
                            "admission_attempt_rejection_reason",
                            diagnostic.get("retry_admission_reason", diagnostic.get("rejection_reason", "")),
                        )
                        log_entry.retry_not_before = diagnostic.get("retry_not_before", "")
                        log_entry.remaining_retry_budget_ms = max(
                            0, int((retry_deadline - time.monotonic()) * 1000)
                        )
                        log_entry.error = message
                        log_entry.retry_decision = diagnostic.get(
                            "retry_decision", "admission_unavailable"
                        )
                        log_entry.final_gateway_outcome = gateway_code.lower()
                        log_entry.failure_category = (
                            "rate_limited" if status_code == 429 else "gateway_capacity"
                        )
                        error_payload = {
                            "error": message,
                            "error_code": gateway_code,
                            "gateway_error_code": gateway_code,
                            "upstream_status": 429,
                            "downstream_status": status_code,
                            "upstream_failure_category": "rate_limited",
                            "rate_limit_scope": diagnostic.get(
                                "rate_limit_scope", log_entry.rate_limit_scope
                            ),
                            "rate_limit_scope_source": diagnostic.get(
                                "rate_limit_scope_source", log_entry.rate_limit_scope_source
                            ),
                            "retry_not_before": diagnostic.get(
                                "retry_not_before", log_entry.retry_not_before
                            ),
                            "retry_admission_reason": log_entry.retry_admission_reason,
                            "remaining_retry_budget_ms": log_entry.remaining_retry_budget_ms,
                            "retry_after_seconds": max(
                                1, int(float(diagnostic.get("retry_after_seconds", 0)) + 0.999)
                            ),
                            "upstream_request_id": log_entry.upstream_request_id,
                            "provider_error_code": log_entry.provider_error_code,
                            "provider_error_type": log_entry.provider_error_type,
                            "model": route_model,
                        }
                        gateway_body = json.dumps(error_payload).encode("utf-8")
                        response_headers = {
                            "Content-Type": "application/json",
                            **self._gateway_response_headers(route_model, attempt + 1),
                        }
                        if status_code == 429:
                            response_headers["Retry-After"] = str(error_payload["retry_after_seconds"])
                        self._ctl().record_attempt_diagnostics({
                            "last_upstream_status": log_entry.last_upstream_status,
                            "upstream_request_id": log_entry.upstream_request_id,
                            "rate_limit_scope": log_entry.rate_limit_scope,
                            "rate_limit_scope_source": log_entry.rate_limit_scope_source,
                            "retry_not_before": log_entry.retry_not_before,
                            "retry_admission_reason": log_entry.retry_admission_reason,
                            "physical_attempt_count": log_entry.physical_attempt_count,
                            "estimated_tokens_basis": log_entry.estimated_tokens_basis,
                            "provider_error_code": log_entry.provider_error_code,
                            "provider_error_type": log_entry.provider_error_type,
                            "retry_after_seconds": diagnostic.get("retry_after_seconds"),
                            "remaining_retry_budget_ms": log_entry.remaining_retry_budget_ms,
                            "upstream_failure_category": log_entry.upstream_failure_category,
                            "gateway_error_code": gateway_code,
                        })
                        self._send_stream_response(
                            status_code, response_headers, _iter_bytes(gateway_body)
                        )

                    if readiness.get("cooldown_exceeds_retry_budget"):
                        attempt_log["retry_decision"] = "cooldown_exceeds_budget"
                        log_entry.retry_decision = "cooldown_exceeds_budget"
                        started = True
                        send_retry_failure(
                            429,
                            "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
                            "upstream rate limit cooldown exceeds this request's retry budget",
                            {**readiness, "retry_decision": "cooldown_exceeds_budget"},
                        )
                        break
                    if remaining <= 0:
                        attempt_log["retry_decision"] = "retry_budget_exhausted"
                        log_entry.retry_budget_exhausted = True
                        log_entry.retry_decision = "retry_budget_exhausted"
                        started = True
                        send_retry_failure(
                            429,
                            "GATEWAY_RETRY_BUDGET_EXHAUSTED",
                            "upstream returned 429 and the retry budget is exhausted",
                            {**readiness, "retry_decision": "retry_budget_exhausted"},
                        )
                        break
                    # The controller's condition wait schedules the retry at
                    # the known monotonic cooldown deadline. No second sleep is
                    # needed, and its timeout is this request's remaining budget.
                    admission_result: Dict[str, Any] = {}
                    admission_event = self._admit_request(
                        log_entry,
                        client=client,
                        # Fresh requests retain preference, but retries age
                        # into P1 so they cannot starve indefinitely.
                        priority=1, model=route_model,
                        timeout=max(0.001, min(
                            self._effective_queue_wait_seconds(),
                            remaining,
                        )),
                        attempt=attempt + 2,
                        wait_for_cooldown=True,
                        result_diagnostic=admission_result,
                    )
                    if admission_event is None:
                        if admission_result.get("rejection_reason") == "client_disconnected":
                            client_disconnected = True
                            log_entry.cancellation_cause = "client_disconnected"
                            log_entry.downstream_outcome = "disconnected"
                            log_entry.final_gateway_outcome = "client_disconnected"
                            log_entry.retry_decision = "cancelled_client_disconnected"
                            attempt_log["retry_decision"] = log_entry.retry_decision
                            break
                        diagnostic = self._ctl().retry_readiness(
                            client, 1, route_model, retry_deadline
                        )
                        direct_reason = admission_result.get("rejection_reason", "")
                        diagnostic["admission_attempt_rejection_reason"] = direct_reason
                        capacity_reasons = {
                            "admission_capacity", "model_capacity", "provider_circuit_open",
                        }
                        if (diagnostic.get("cooldown_exceeds_retry_budget")
                                and direct_reason not in capacity_reasons):
                            code = "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN"
                            message = "upstream rate limit cooldown exceeds this request's retry budget"
                            downstream_status = 429
                            decision = "cooldown_exceeds_budget"
                        else:
                            timed_out = (
                                time.monotonic() >= retry_deadline
                                or direct_reason == "admission_timeout"
                            )
                            diagnostic["retry_decision"] = (
                                "admission_capacity_timeout" if timed_out
                                else "admission_rejected"
                            )
                            code = (
                                "GATEWAY_RETRY_ADMISSION_TIMEOUT"
                                if timed_out
                                else "GATEWAY_RETRY_ADMISSION_REJECTED"
                            )
                            message = "gateway could not admit a retry within the available capacity"
                            downstream_status = 503
                            decision = diagnostic["retry_decision"]
                        diagnostic["retry_decision"] = decision
                        attempt_log["retry_decision"] = decision
                        log_entry.retry_decision = decision
                        log_entry.retry_budget_exhausted = (
                            diagnostic.get("retry_decision") == "admission_capacity_timeout"
                        )
                        started = True
                        send_retry_failure(downstream_status, code, message, diagnostic)
                        break
                    admitted = True
                    active_priority = 1
                    attempt += 1
                    log_entry.is_retry = True
                    attempt_log["retry_decision"] = "admitted"
                    log_entry.retry_decision = "admitted"
                    continue

                if retryable and attempt < max_retries and retry_time_remaining > 0:
                    # Non-429 transient errors retain bounded exponential
                    # backoff. 429 cooldown scheduling is handled above from
                    # the controller's authoritative monotonic deadline.
                    for _ in body_iter:
                        pass
                    self._ctl().release(
                        client, active_priority, route_model, ticket=admission_event
                    )
                    admitted = False
                    time.sleep(min(self._retry_delay(attempt, retry_after), retry_time_remaining))
                    admission_result: Dict[str, Any] = {}
                    if time.monotonic() >= retry_deadline:
                        log_entry.retry_budget_exhausted = True
                        log_entry.retry_decision = "retry_budget_exhausted"
                        admission_event = None
                    else:
                        admission_result: Dict[str, Any] = {}
                        admission_event = self._admit_request(
                            log_entry,
                            client=client,
                            priority=1,
                            timeout=max(0.001, min(
                                self._effective_queue_wait_seconds(),
                                retry_deadline - time.monotonic(),
                            )),
                            model=route_model,
                            attempt=attempt + 2,
                            result_diagnostic=admission_result,
                        )
                    if admission_event is None:
                        if admission_result.get("rejection_reason") == "client_disconnected":
                            client_disconnected = True
                            log_entry.cancellation_cause = "client_disconnected"
                            log_entry.downstream_outcome = "disconnected"
                            log_entry.final_gateway_outcome = "client_disconnected"
                            log_entry.retry_decision = "cancelled_client_disconnected"
                            break
                        diagnostic = self._ctl().retry_readiness(
                            client, 1, route_model, retry_deadline
                        )
                        log_entry.retry_admission_reason = diagnostic.get(
                            "retry_admission_reason", diagnostic.get("rejection_reason", "")
                        )
                        log_entry.remaining_retry_budget_ms = max(
                            0, int((retry_deadline - time.monotonic()) * 1000)
                        )
                        gateway_body = json.dumps({
                            "error": "gateway retry admission timeout",
                            "error_code": "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                            "gateway_error_code": "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                            "upstream_status": resp_status,
                            "downstream_status": 503,
                            "upstream_failure_category": failure_category,
                            "retry_admission_reason": log_entry.retry_admission_reason,
                            "remaining_retry_budget_ms": log_entry.remaining_retry_budget_ms,
                            "physical_attempt_count": log_entry.physical_attempt_count,
                            "model": route_model,
                        }).encode("utf-8")
                        log_entry.http_status = 503
                        log_entry.downstream_status = 503
                        log_entry.gateway_error_code = "GATEWAY_RETRY_ADMISSION_TIMEOUT"
                        log_entry.error = "retry admission timeout"
                        log_entry.failure_category = "gateway_capacity"
                        started = True
                        gateway_headers = self._gateway_response_headers(route_model, attempt + 1)
                        self._send_stream_response(
                            503,
                            {"Content-Type": "application/json", **gateway_headers},
                            _iter_bytes(gateway_body),
                        )
                        break
                    admitted = True
                    active_priority = 1
                    attempt += 1
                    log_entry.is_retry = True
                    continue

                # Final response: once headers are committed, relay its body
                # unchanged to preserve SSE and other streaming protocols.
                if resp_status == 429 and retryable and attempt < max_retries:
                    log_entry.retry_budget_exhausted = retry_time_remaining <= 0
                    log_entry.retry_decision = (
                        "retry_budget_exhausted" if retry_time_remaining <= 0
                        else "retry_not_scheduled"
                    )
                    attempt_log["retry_decision"] = log_entry.retry_decision
                log_entry.attempt = attempt + 1
                log_entry.http_status = downstream_status
                log_entry.downstream_status = downstream_status
                log_entry.upstream_status = resp_status
                attempt_log["downstream_status"] = downstream_status
                # Keep physical-attempt header latency independent of the
                # logical request's queued/retried elapsed time.
                log_entry.header_latency_ms = (time.monotonic() - attempt_started) * 1000
                log_entry.error = error
                log_entry.failure_category = failure_category
                if failure_category == "upstream_redirect_rejected":
                    log_entry.gateway_error_code = "upstream_redirect_rejected"
                    log_entry.final_gateway_outcome = "upstream_redirect_rejected"
                    attempt_log["gateway_error_code"] = "upstream_redirect_rejected"
                log_entry.circuit_state = route.state
                for h in ["retry-after", "x-ratelimit-limit", "x-ratelimit-remaining",
                          "x-ratelimit-reset", "x-ratelimit-scope", "x-request-id"]:
                    if h in resp_headers:
                        log_entry.rate_limit_headers[h] = str(resp_headers[h])[:160]
                log_entry.upstream_request_id = _safe_provider_identifier(
                    resp_headers.get("x-request-id", ""), 160
                )
                # Propagate HI's served-backend identity (sanitized headers).
                # Additive: ``model``/``resolved_model`` are untouched; these are
                # the endpoint/provider that actually served. Empty if absent.
                log_entry.served_model = resp_headers.get("x-fi-served-model", "")
                log_entry.served_endpoint_id = resp_headers.get("x-fi-served-endpoint", "")
                log_entry.served_provider = resp_headers.get("x-fi-served-provider", "")

                started = True
                response_headers = dict(resp_headers)
                response_headers.update(
                    self._gateway_response_headers(route_model, attempt + 1)
                )
                content_type = (resp_headers.get("content-type") or "").lower()
                is_sse = "text/event-stream" in content_type
                stream_metrics, stream_error, client_disconnected = (
                    self._send_stream_response(
                        downstream_status, response_headers, body_iter,
                        self.path.split("?", 1)[0], is_sse,
                        estimated_input_tokens=log_entry.estimated_input_tokens,
                    )
                )
                bytes_sent = stream_metrics["bytes_sent"]
                log_entry.first_event_latency_ms = stream_metrics["first_event_latency_ms"]
                log_entry.last_event_at = stream_metrics["last_event_at"]
                log_entry.downstream_bytes = bytes_sent
                log_entry.terminal_event_present = stream_metrics["terminal_event_present"]
                log_entry.actual_input_tokens = int(
                    stream_metrics.get("actual_input_tokens", -1)
                )
                log_entry.actual_output_tokens = int(
                    stream_metrics.get("actual_output_tokens", -1)
                )
                # Legacy duplicate of actual_output_tokens. Kept populated so a
                # consumer reading this field gets the real count rather than the
                # -1 default it carried for the lifetime of the field.
                log_entry.output_tokens = log_entry.actual_output_tokens
                log_entry.cached_input_tokens = int(
                    stream_metrics.get("cached_input_tokens", -1)
                )
                log_entry.raw_cached_input_tokens = int(
                    stream_metrics.get("raw_cached_input_tokens", -1)
                )
                log_entry.cache_ratio = _cache_ratio(
                    log_entry.cached_input_tokens, log_entry.actual_input_tokens
                )
                log_entry.cache_usage_anomaly = (
                    _cache_usage_anomaly(
                        log_entry.cached_input_tokens, log_entry.actual_input_tokens
                    )
                    or stream_metrics.get("cache_usage_anomaly", "")
                )
                self._ctl().record_attempt_diagnostics({
                    "last_upstream_status": resp_status,
                    "upstream_request_id": attempt_log.get("upstream_request_id", ""),
                    "rate_limit_scope": attempt_log.get("rate_limit_scope", ""),
                    "rate_limit_scope_source": attempt_log.get("rate_limit_scope_source", ""),
                    "retry_not_before": log_entry.retry_not_before,
                    "retry_admission_reason": log_entry.retry_admission_reason,
                    "physical_attempt_count": log_entry.physical_attempt_count,
                    "estimated_tokens_basis": log_entry.estimated_tokens_basis,
                    "provider_error_code": attempt_log.get("provider_error_code", ""),
                    "provider_error_type": attempt_log.get("provider_error_type", ""),
                    "retry_after_seconds": attempt_log.get("retry_after_seconds"),
                    "remaining_retry_budget_ms": log_entry.remaining_retry_budget_ms or None,
                    "upstream_failure_category": failure_category,
                    "actual_token_estimate_basis": log_entry.actual_token_estimate_basis,
                    "actual_input_tokens": log_entry.actual_input_tokens,
                    "actual_output_tokens": log_entry.actual_output_tokens,
                    "cached_input_tokens": log_entry.cached_input_tokens,
                    "raw_cached_input_tokens": log_entry.raw_cached_input_tokens,
                    "cache_ratio": log_entry.cache_ratio,
                    "cache_usage_anomaly": log_entry.cache_usage_anomaly,
                    "wire_payload_bytes": log_entry.wire_payload_bytes,
                })
                log_entry.headers_committed = stream_metrics["headers_committed"]
                log_entry.body_finished = stream_metrics["body_finished"]
                log_entry.cancellation_cause = stream_metrics["cancellation_cause"]
                log_entry.stub_reason = stream_metrics.get("stub_reason", "")
                log_entry.stub_text = stream_metrics.get("stub_text", "")
                log_entry.guard_disposition = stream_metrics.get("guard_disposition", "")
                log_entry.guard_detector = stream_metrics.get("guard_detector", "")
                log_entry.guard_fingerprint = stream_metrics.get("guard_fingerprint", "")
                log_entry.guard_reason = stream_metrics.get("guard_reason", "")
                log_entry.downstream_outcome = (
                    "disconnected" if client_disconnected else
                    "finished" if stream_metrics["body_finished"] else "interrupted"
                )
                log_entry.upstream_bytes = bytes_sent
                attempt_log.update({
                    "stub_reason": log_entry.stub_reason,
                    "guard_disposition": log_entry.guard_disposition,
                    "guard_detector": log_entry.guard_detector,
                    "guard_fingerprint": log_entry.guard_fingerprint,
                    "headers_committed": log_entry.headers_committed,
                    "body_committed": log_entry.downstream_bytes > 0,
                    "body_finished": log_entry.body_finished,
                    "upstream_bytes": log_entry.upstream_bytes,
                    "downstream_bytes": log_entry.downstream_bytes,
                    "terminal_event_present": log_entry.terminal_event_present,
                    "cancellation_cause": log_entry.cancellation_cause,
                })
                if stream_error is not None:
                    # A response can have a valid HTTP status and still fail
                    # while its body is being read or decoded. Count that as
                    # an upstream transport failure; otherwise the adaptive
                    # controller would incorrectly learn from a partial 200.
                    error_detail = (
                        "downstream client disconnected"
                        if client_disconnected else f"response body: {stream_error}"
                    )
                    failure_category = (
                        "client_disconnected" if client_disconnected
                        else classify_failure(0, error_detail)
                    )
                    log_entry.error = error_detail
                    log_entry.failure_category = failure_category
                    # A non-progressing completion is a provider semantic
                    # failure, not a transport fault: charge it to the runaway
                    # fuse so a warmup/empty storm stays bounded instead of
                    # billing the same large context indefinitely. Progress
                    # elsewhere resets the budget, and a cache miss alone never
                    # contributes.
                    # Tier 1 (normal control): a classified stub. Bound
                    # same-turn retries tightly -- a warmup notice deserves one
                    # or two fresh provider attempts, not the full size-based
                    # budget. Counted on the logical request so every attempt
                    # shares the same allowance.
                    #
                    # Tier 2 (backstop): an unclassified non-progressing
                    # completion. The fuse must still charge here, otherwise
                    # disabling or missing the classifier removes the only
                    # remaining bound. This is why the condition is not simply
                    # `if log_entry.stub_reason`.
                    # Tier 2 (independent backstop). Any completed-but-unusable
                    # provider attempt charges the fuse, whether or not the
                    # classifier recognised it. Gating the fuse on
                    # `stub_reason` would make the backstop unreachable the
                    # moment detection is disabled or a novel no-op appears --
                    # exactly the case the backstop exists for.
                    #
                    # `pre_commit_no_progress` is set only when a *successful*
                    # upstream terminal event was withheld from the client for
                    # being non-progressing, so ordinary transport faults do
                    # not charge this budget.
                    if log_entry.stub_reason or stream_metrics.get(
                            "pre_commit_no_progress"):
                        # Bound same-turn stub retries tightly: a warmup notice
                        # deserves one or two fresh provider attempts, not the
                        # full size-based budget. Counted on the logical request
                        # so every attempt shares the same allowance.
                        stub_retry_budget = max(
                            0, int(getattr(self.config, "stub_retry_budget", 2)))
                        prior_stubs = sum(
                            1 for a in (log_entry.physical_attempts or [])
                            if a.get("stub_reason"))
                        if prior_stubs >= stub_retry_budget:
                            log_entry.retry_decision = "stub_budget_exhausted"
                        bridge = getattr(self, "guard_bridge", None)
                        if bridge is not None and getattr(self.config, "fuse_enabled", True):
                            # The shared guard charged this attempt during
                            # classification; read its state instead of
                            # re-implementing the accounting here.
                            tripped = bool(stream_metrics.get("guard_tripped"))
                            log_entry.fuse_wasted_tokens = int(
                                stream_metrics.get("guard_wasted_tokens") or 0)
                            log_entry.fuse_tripped = tripped
                            fuse_reason = (stream_metrics.get("guard_reason")
                                           or "runaway_no_progress")
                            if tripped:
                                log_entry.retry_decision = "fuse_tripped"
                                log_entry.final_gateway_outcome = "suspended_runaway"
                                log_entry.http_status = 503
                                log_entry.error = fuse_reason
                                log_entry.failure_category = "provider_stub_runaway"
                                gateway_body = json.dumps({
                                    "error": fuse_reason,
                                    "error_code": "GATEWAY_RUNAWAY_NO_PROGRESS",
                                    "model": route_model,
                                    "wasted_input_tokens": log_entry.fuse_wasted_tokens,
                                }).encode("utf-8")
                                started = True
                                self._send_stream_response(
                                    503,
                                    {"Content-Type": "application/json",
                                     **self._gateway_response_headers(
                                         route_model, attempt + 1)},
                                    _iter_bytes(gateway_body),
                                )
                                break
                    log_entry.timeout_phase = (
                        "first_byte" if "first-byte" in error_detail else
                        "read_idle" if "read-idle" in error_detail else
                        "overall" if "overall deadline" in error_detail else
                        "connect" if resp_status == 0 and "timed out" in error_detail.lower() else ""
                    )
                    if client_disconnected:
                        log_entry.retry_decision = "cancelled_client_disconnected"
                    elif log_entry.retry_decision != "stub_budget_exhausted":
                        log_entry.retry_decision = (
                            "retry_eligible" if attempt < max_retries else "exhausted")
                    if not client_disconnected:
                        self._ctl().report_transport_error(
                            error_detail, model=route_model
                        )
                    log_entry.circuit_state = route.state
                    log_entry.upstream_outcome = "interrupted"
                    log_entry.final_gateway_outcome = (
                        "client_disconnected" if client_disconnected else
                        "interrupted_after_commit" if stream_metrics["headers_committed"] else "gateway_error"
                    )
                    attempt_log["error"] = error_detail

                    # Headers have not been committed when bytes_sent == 0,
                    # so a clean retry is safe. Once a stream has emitted
                    # bytes, replaying it could duplicate generated tokens;
                    # let the client reconnect instead.
                    stub_budget_spent = bool(log_entry.stub_reason) and (
                        sum(1 for a in (log_entry.physical_attempts or [])
                            if a.get("stub_reason")) >= max(
                                1, int(getattr(self.config, "stub_retry_budget", 2))))
                    if stub_budget_spent and not client_disconnected:
                        # The classifier and its bounded retries contained the
                        # provider failure. Fail the logical request loudly
                        # instead of handing the client a generic 502, so Codex
                        # stops rather than starting another root turn.
                        log_entry.http_status = 503
                        log_entry.retry_decision = "stub_budget_exhausted"
                        log_entry.failure_category = "provider_stub"
                        log_entry.upstream_outcome = "stub_budget_exhausted"
                        log_entry.final_gateway_outcome = "stub_budget_exhausted"
                        log_entry.error = (
                            f"provider returned {log_entry.stub_reason} "
                            f"{max(1, int(getattr(self.config, 'stub_retry_budget', 2)))} "
                            "times; refusing further attempts")
                        started = True
                        self._send_stream_response(
                            503,
                            {"Content-Type": "application/json",
                             **self._gateway_response_headers(route_model, attempt + 1)},
                            _iter_bytes(json.dumps({
                                "error": log_entry.error,
                                "error_code": "GATEWAY_PROVIDER_STUB",
                                "model": route_model,
                                "stub_reason": log_entry.stub_reason,
                            }).encode("utf-8")),
                        )
                        break
                    if (
                        not client_disconnected
                        and not stream_metrics["headers_committed"]
                        and not stub_budget_spent
                        and self._retryable_failure(0, failure_category)
                        and attempt < max_retries
                        and self.config.retry_total_seconds - (
                            time.monotonic() - retry_started
                        ) > 0
                    ):
                        self._ctl().release(
                            client, active_priority, route_model,
                            ticket=admission_event,
                        )
                        admitted = False
                        time.sleep(self._retry_delay(attempt, None))
                        if time.monotonic() - retry_started >= self.config.retry_total_seconds:
                            log_entry.retry_budget_exhausted = True
                            admission_event = None
                            admission_result = {"rejection_reason": "admission_timeout"}
                        else:
                            admission_result: Dict[str, Any] = {}
                            admission_event = self._admit_request(
                                log_entry,
                                client=client,
                                priority=2,
                                timeout=self._effective_queue_wait_seconds(),
                                model=route_model,
                                attempt=attempt + 2,
                                result_diagnostic=admission_result,
                            )
                        if admission_event is None:
                            if admission_result.get("rejection_reason") == "client_disconnected":
                                client_disconnected = True
                                log_entry.cancellation_cause = "client_disconnected"
                                log_entry.downstream_outcome = "disconnected"
                                log_entry.final_gateway_outcome = "client_disconnected"
                                log_entry.retry_decision = "cancelled_client_disconnected"
                                break
                            gateway_body = json.dumps({
                                "error": "gateway retry admission timeout",
                                "error_code": "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                                "model": route_model,
                            }).encode("utf-8")
                            log_entry.http_status = 503
                            log_entry.error = "retry admission timeout"
                            log_entry.failure_category = "gateway_capacity"
                            started = True
                            gateway_headers = self._gateway_response_headers(
                                route_model, attempt + 1
                            )
                            self._send_stream_response(
                                503,
                                {"Content-Type": "application/json", **gateway_headers},
                                _iter_bytes(gateway_body),
                            )
                            break
                        admitted = True
                        active_priority = 2
                        attempt += 1
                        log_entry.is_retry = True
                        continue

                    if not client_disconnected and not stream_metrics["headers_committed"]:
                        # No response headers were sent, so finish with a
                        # useful gateway error rather than leaving the client
                        # waiting on a dead stream.
                        gateway_body = json.dumps({
                            "error": "upstream response body failed",
                            "error_code": "UPSTREAM_RESPONSE_BODY_ERROR",
                            "model": route_model,
                            "attempt": attempt + 1,
                        }).encode("utf-8")
                        log_entry.http_status = 502
                        self._send_stream_response(
                            502,
                            {
                                "Content-Type": "application/json",
                                **self._gateway_response_headers(
                                    route_model, attempt + 1
                                ),
                            },
                            _iter_bytes(gateway_body),
                        )
                elif stream_metrics["body_finished"] and 200 <= resp_status < 300:
                    # Only a fully consumed response is a success signal.
                    # Upstream service time only: ``attempt_started`` is the
                    # monotonic start of this physical attempt, so this excludes
                    # the admission/queue wait and any retry backoff. Passing
                    # total logical-request time here made queue congestion
                    # inflate the latency the controller used to decide whether
                    # to shrink the model's concurrency.
                    log_entry.upstream_service_ms = max(
                        0.0, (time.monotonic() - attempt_started) * 1000
                    )
                    self._ctl().report_success(
                        model=route_model,
                        latency_seconds=max(0.0, time.monotonic() - attempt_started),
                        output_tokens=(
                            log_entry.actual_output_tokens
                            if log_entry.actual_output_tokens
                            and log_entry.actual_output_tokens > 0
                            else None
                        ),
                    )
                    if log_entry.actual_input_tokens > 0:
                        self._ctl().record_token_usage(
                            route_model,
                            log_entry.raw_estimated_input_tokens,
                            log_entry.actual_input_tokens,
                        )
                    # Real work happened: clear any accumulated wasted-token
                    # streak so a productive session is never suspended.
                    bridge = getattr(self, "guard_bridge", None)
                    if bridge is not None:
                        if not log_entry.stub_reason:
                            # Genuine work forwarded downstream: clear the
                            # no-progress/wasted accounting in the shared guard.
                            bridge.note_progress("downstream completion")
                        stats = bridge.stats()
                        log_entry.fuse_wasted_tokens = int(
                            stats.get("fuse", {}).get(
                                "wasted_input_tokens_since_progress", 0))
                    log_entry.circuit_state = route.state
                    log_entry.upstream_outcome = "completed"
                    log_entry.final_gateway_outcome = "success"
                    attempt_log["error"] = ""
                break

        except Exception as e:
            log_entry.error = str(e)
            log_entry.http_status = 0
            if not client_disconnected:
                self._ctl().report_transport_error(
                    str(type(e).__name__), model=route_model
                )
            if not started:
                self.send_error(502, "upstream request failed")
        finally:
            self._complete_request_log(log_entry)
            if admitted:
                self._ctl().release(
                    client, active_priority, route_model,
                    cancelled=log_entry.cancellation_cause == "client_disconnected",
                    ticket=admission_event,
                )

    def _forward(self, method: str, body: bytes):
        """Forward one physical request and return an incremental body iterator."""
        route = self.route
        upstream_url = join_upstream_url(
            route.upstream_root, route.forwarded_path or self.path
        )
        headers = {}
        # Only gateway-local client decoration is stripped. The environment is
        # selected by the local path prefix and is deliberately NOT accepted
        # from any header, so no request header can relabel a request into
        # another environment.
        for key, value in self.headers.items():
            lower = key.lower()
            if (
                lower.startswith("x-fi-local-")
                or lower == GATEWAY_CREDENTIAL_HEADER.lower()
                or lower in (
                    "connection", "transfer-encoding", "content-length", "host", "accept-encoding"
                )
            ):
                continue
            headers[key] = value
        headers["Content-Length"] = str(len(body))
        headers["Accept-Encoding"] = "identity"
        headers["Connection"] = "close"
        request = urllib.request.Request(
            upstream_url, data=body, method=method, headers=headers
        )
        class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
            """Prevent credentials from crossing the selected route boundary."""

            def redirect_request(self, req, fp, code, msg, hdrs, newurl):
                return None

        opener = urllib.request.build_opener(NoRedirectHandler())
        try:
            response = opener.open(
                request, timeout=min(
                    self.config.connect_timeout,
                    self.config.response_header_timeout,
                    self.config.upstream_timeout,
                )
            )
        except urllib.error.HTTPError as exc:
            if 300 <= exc.code < 400:
                # Do not read an upstream redirect body or retain its Location.
                # Its only effect is the bounded diagnostic status returned
                # to _proxy; no second request is made.
                exc.close()
                return exc.code, {}, _iter_bytes(b""), "upstream_redirect_rejected"
            raw = exc.read(65_536) if exc.fp else b""
            normalized = {str(k).lower(): v for k, v in (exc.headers or {}).items()}
            detail = raw[:8192].decode("utf-8", errors="replace")
            exc.close()
            # Headers matter: a WAF refusal is a 403 that never reached the
            # provider's credential check.
            return (
                exc.code,
                normalized,
                _iter_bytes(raw),
                classify_failure(exc.code, detail, normalized),
            )
        except Exception as exc:
            return 0, {}, _iter_bytes(b""), str(exc)

        status = response.status
        if 300 <= status < 400:
            try:
                response.close()
            except Exception:
                pass
            return status, {}, _iter_bytes(b""), "upstream_redirect_rejected"
        normalized = {str(k).lower(): v for k, v in response.headers.items()}
        encoding = (normalized.get("content-encoding") or "").lower()
        content_type = (normalized.get("content-type") or "").lower()
        try:
            expected_length = int(normalized.get("content-length", ""))
        except (TypeError, ValueError):
            expected_length = None
        for key in ("content-length", "transfer-encoding", "connection"):
            normalized.pop(key, None)
        if encoding not in ("", "identity"):
            # We request identity, but never claim to decode unsupported encodings.
            normalized["content-encoding"] = encoding
            return status, normalized, response, "unsupported_content_encoding"
        normalized.pop("content-encoding", None)
        is_sse = "text/event-stream" in content_type
        overall = min(self.config.stream_overall_timeout, self.config.upstream_timeout)
        return status, normalized, _upstream_body(
            response,
            encoding,
            expected_length,
            buffer_until_complete=(
                expected_length is not None
                and expected_length <= self.config.max_body_size
                and not is_sse
            ),
            stream_deadline=time.monotonic() + (overall if is_sse else self.config.upstream_timeout),
            first_byte_timeout=self.config.first_byte_timeout if is_sse else None,
            read_idle_timeout=(self.config.read_idle_timeout or self.config.client_timeout) if is_sse else None,
            sse_aware=is_sse,
            disconnect_check=self._client_is_disconnected,
        ), ""

    def _read_body(self) -> Optional[bytes]:
        transfer_encoding = self.headers.get("Transfer-Encoding", "").strip().lower()
        if transfer_encoding:
            self.close_connection = True
            self.send_error(400, "chunked request bodies are not supported")
            return None
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            self.close_connection = True
            self.send_error(411, "Content-Length required")
            return None
        try:
            length = int(raw_length)
        except (TypeError, ValueError):
            self.close_connection = True
            self.send_error(400, "invalid Content-Length")
            return None
        if length < 0:
            self.close_connection = True
            self.send_error(400, "invalid Content-Length")
            return None
        if length > self.config.max_body_size:
            self.close_connection = True
            self.send_error(413, "request body too large")
            return None
        body = self.rfile.read(length) if length else b""
        if len(body) != length:
            self.close_connection = True
            return None
        return body

    def _extract_model(self, body: bytes) -> str:
        try:
            request = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return ""
        model = request.get("model") if isinstance(request, dict) else ""
        return model if isinstance(model, str) else ""

    @staticmethod
    def _extract_stream_requested(body: bytes) -> bool:
        """Return only the stream flag; never retain or log visual input data."""
        try:
            request = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return False
        return isinstance(request, dict) and request.get("stream") is True

    def _client_is_disconnected(self) -> bool:
        """Check for a closed downstream socket without consuming request data."""
        connection = getattr(self, "connection", None)
        if connection is None:
            return True
        try:
            readable, _, _ = select.select([connection], [], [], 0)
            if not readable:
                return False
            try:
                return connection.recv(1, socket.MSG_PEEK) == b""
            except (BlockingIOError, InterruptedError):
                return False
        except (OSError, ValueError):
            return True

    def _effective_queue_wait_seconds(self, requested: Optional[float] = None) -> float:
        """Keep queue admission inside ActiveTab's client-side deadline."""
        configured = max(0.0, float(self.config.max_queue_wait_seconds))
        budget = min(configured, MAX_GATEWAY_QUEUE_WAIT_SECONDS)
        if requested is not None:
            budget = min(budget, max(0.0, float(requested)))
        return budget

    def _log_admission_event(self, entry: RequestLogEntry,
                             ticket: threading.Event, attempt: int,
                             timeout: float):
        """Persist a payload-free queue-entry record before the wait begins."""
        if not getattr(ticket, "_was_queued", False):
            return
        status = self._ctl().get_status()
        queued_at = float(getattr(ticket, "_queued_timestamp", time.time()))
        record = {
            "event_type": "admission_queued" if attempt <= 1 else "retry_admission_queued",
            "request_id": entry.request_id,
            "logical_request_id": entry.logical_request_id,
            "incoming_request_id": entry.incoming_request_id,
            "attempt": attempt,
            "timestamp": datetime.fromtimestamp(queued_at).astimezone().isoformat(),
            "client": entry.client,
            "endpoint": entry.endpoint,
            "model": entry.resolved_model,
            "provider_id": entry.provider_id,
            "endpoint_id": entry.endpoint_id,
            "request_kind": entry.request_kind,
            "request_priority": entry.request_priority,
            "request_size_bucket": entry.request_size_bucket,
            "stream_requested": entry.stream_requested,
            "queue_depth": status.get("queued", 0),
            "active_upstream_count": status.get("active_upstream", 0),
            "queue_wait_budget_seconds": round(max(0.0, timeout), 3),
        }
        if not self.log_file_handle or not self.config.log_enabled:
            return
        try:
            with self.log_lock:
                self.log_file_handle.write(json.dumps(record) + "\n")
        except Exception:
            pass

    def _admit_request(self, entry: RequestLogEntry, client: str,
                       priority: int, model: str, timeout: float,
                       attempt: int = 1, wait_for_cooldown: bool = False,
                       result_diagnostic: Optional[Dict[str, Any]] = None
                       ) -> Optional[threading.Event]:
        """Queue, log, wait, and withdraw admission if the caller disconnects."""
        controller = self._ctl()
        budget = self._effective_queue_wait_seconds(timeout)
        wait_started = time.monotonic()
        ticket = controller.request_admission(
            client=client,
            priority=priority,
            timeout=budget,
            model=model,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
        )
        if ticket is None:
            return None
        if getattr(ticket, "_was_queued", False):
            if attempt <= 1:
                entry.admission_state = "queued"
            entry.queue_depth = controller.get_status().get("queued", 0)
            self._log_admission_event(entry, ticket, attempt, budget)

        admitted = controller.wait_for_admission(
            ticket,
            timeout=budget,
            cancel_check=self._client_is_disconnected,
            result_diagnostic=result_diagnostic,
        )
        entry.admission_wait_ms += max(0.0, time.monotonic() - wait_started) * 1000
        if not admitted:
            if attempt <= 1:
                entry.admission_state = ticket._admission_state
            if result_diagnostic is not None:
                entry.retry_admission_reason = result_diagnostic.get(
                    "rejection_reason", "")
            return None

        # The ticket can win the release/disconnect race. Account for the
        # admission and release it before any upstream bytes are sent.
        if self._client_is_disconnected():
            controller.release(
                client, priority, model, cancelled=True, ticket=ticket
            )
            ticket._admission_state = "client_disconnected"
            ticket._rejection_reason = "client_disconnected"
            if result_diagnostic is not None:
                result_diagnostic["rejection_reason"] = "client_disconnected"
            if attempt <= 1:
                entry.admission_state = "client_disconnected"
            return None

        if attempt <= 1:
            entry.admission_state = "admitted"
        return ticket

    def _complete_request_log(self, entry: RequestLogEntry):
        """Finalize once, including requests rejected or cancelled in the queue."""
        if entry.timestamp_completed:
            return
        entry.monotonic_completed = time.monotonic()
        entry.timestamp_completed = time.time()
        entry.duration_ms = max(
            0.0, (entry.monotonic_completed - entry.monotonic_started) * 1000
        )
        self._log_request(entry)

    def _log_request(self, entry: RequestLogEntry):
        if not self.log_file_handle or not self.config.log_enabled:
            return
        try:
            with self.log_lock:
                self.log_file_handle.write(json.dumps(asdict(entry)) + "\n")
        except Exception:
            pass


# ===========================================================================
# Main
# ===========================================================================


def main():
    parser = argparse.ArgumentParser(description="FreeInference local gateway")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--bind", default=None)
    parser.add_argument("--upstream", default=None)
    parser.add_argument("--log-file", default=None)
    args = parser.parse_args()

    config = GatewayConfig.from_env()
    if args.port is not None:
        config.port = args.port
    if args.bind is not None:
        config.bind = args.bind
    if args.upstream is not None:
        config.upstream = args.upstream
    if args.log_file is not None:
        config.log_file = args.log_file
    if not config.log_file:
        config.log_file = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "fi-gateway-log.jsonl"
        )

    try:
        endpoint_id = validate_gateway_config(config)
    except ValueError as exc:
        parser.error(str(exc))
    print(
        f"[fi-gateway] provider={config.provider_id} endpoint={endpoint_id}",
        file=sys.stderr,
    )
    controllers = build_controllers(config)
    GatewayHandler.environments = resolve_environments(config)
    GatewayHandler.admission_controllers = controllers
    GatewayHandler.admission_controller = controllers.get(config.provider_id)
    GatewayHandler.config = config
    # The shared guard supplies classification, fingerprinting and the
    # wasted-work fuse. Bridges are created per logical request in _proxy().
    if config.log_enabled and config.log_file:
        try:
            GatewayHandler.log_file_handle = open(config.log_file, "a", buffering=1)
        except OSError:
            pass
    server = ThreadingHTTPServer((config.bind, config.port), GatewayHandler)
    server.daemon_threads = True
    print(f"FI Gateway listening on {config.bind}:{config.port}")
    print(f"Upstream: {config.upstream}")
    print(f"Log: {config.log_file}")
    print(f"Status: http://{config.bind}:{config.port}/__fi_gateway_status")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        for controller in controllers.values():
            controller.close()
        if GatewayHandler.log_file_handle:
            GatewayHandler.log_file_handle.close()


if __name__ == "__main__":
    main()
