"""Locus configuration, environment resolution, and route selection.

Extracted from ``fi_gateway.py``. Owns the :class:`GatewayConfig` data model,
per-environment resolution and overrides, request-path route resolution, and
startup config validation. Pure route/identity helpers live in
:mod:`gateway.routing`; this module imports from it (one direction, no cycle).
"""
from __future__ import annotations

import os
import ipaddress
import math
import re
import threading
from dataclasses import dataclass, field, fields, replace
from typing import Any, Dict, List, Mapping, Tuple
from urllib.parse import urlsplit

from gateway.routing import endpoint_id_from_url, validate_route_identities

# ActiveTab gives model requests 30 seconds end to end. Keep gateway admission
# below that deadline so clients receive an actionable gateway result before
# their own timer expires. This applies only to queue admission; upstream
# generation and visual streams retain their independent longer deadlines.
ACTIVE_CLIENT_DEADLINE_SECONDS = 30.0
QUEUE_DEADLINE_MARGIN_SECONDS = 5.0
MAX_GATEWAY_QUEUE_WAIT_SECONDS = (
    ACTIVE_CLIENT_DEADLINE_SECONDS - QUEUE_DEADLINE_MARGIN_SECONDS
)


@dataclass(frozen=True)
class ClientCredential:
    """One operator-managed client credential for authenticated identity mode.

    ``secret`` is excluded from ``repr()`` (and therefore from ``str()``): a
    configuration object is routinely printed in diagnostics, status payloads
    and exception messages, and a client credential must never appear there.
    The secret stays available as an attribute for the authentication path.
    """

    name: str
    secret: str = field(repr=False)


#: Header carrying the gateway client credential. Distinct from the FI upstream
#: API key, and stripped before the request is forwarded upstream.
GATEWAY_CREDENTIAL_HEADER = "X-FI-Gateway-Credential"
GATEWAY_STATUS_HEADER = "X-FI-Gateway-Status-Key"

#: Permission names the gateway understands. Scoped permissions use the
#: ``provider:``/``account:``/``model:`` prefixes. Kept here (rather than
#: imported) so this module stays dependency-free; ``gateway.security`` owns
#: the same vocabulary.
KNOWN_PERMISSION_NAMES: Tuple[str, ...] = (
    "*",
    "traffic:use",
    "diagnostics:read",
    "credentials:manage",
    "admin:reload",
)
PERMISSION_SCOPE_PREFIXES: Tuple[str, ...] = ("provider:", "account:", "model:")

#: Quota keys the gateway understands. Must stay identical to
#: ``gateway.security.principal.QUOTA_KEYS``; this module validates operator
#: input against the list without importing it.
KNOWN_QUOTA_KEYS: Tuple[str, ...] = (
    "max_concurrent_requests",
    "max_requests_per_minute",
    "max_daily_spend_usd",
    "max_monthly_spend_usd",
    "max_input_tokens_per_day",
)
#: Quota keys that must be whole numbers.
INTEGER_QUOTA_KEYS: Tuple[str, ...] = (
    "max_concurrent_requests",
    "max_requests_per_minute",
    "max_input_tokens_per_day",
)

#: Shared client-name pattern for grants and credentials.
CLIENT_NAME_PATTERN = r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}"


def _valid_client_name(name: str) -> bool:
    return bool(re.fullmatch(CLIENT_NAME_PATTERN, name))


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
        if not _valid_client_name(name):
            raise ValueError(f"invalid client name {name!r}")
        seen_names.add(name)
        credentials.append(ClientCredential(name=name, secret=secret))
    return tuple(credentials)


def _permission_token_error(token: str) -> str:
    return f"unknown permission {token!r}"


def _is_known_permission(token: str) -> bool:
    if token in KNOWN_PERMISSION_NAMES:
        return True
    for prefix in PERMISSION_SCOPE_PREFIXES:
        if token.startswith(prefix) and len(token) > len(prefix):
            return True
    return False


def parse_client_permissions(raw: str) -> Dict[str, Tuple[str, ...]]:
    """Parse ``FI_GW_CLIENT_PERMISSIONS`` into per-client permission grants.

    Format: ``name:perm,perm;other:perm``. A malformed entry raises
    ``ValueError`` so a typo fails at startup instead of silently granting
    nothing (or silently granting everything) at request time.
    """
    grants: Dict[str, Tuple[str, ...]] = {}
    for segment in (raw or "").split(";"):
        segment = segment.strip()
        if not segment:
            continue
        name, separator, token_spec = segment.partition(":")
        name = name.strip()
        if not separator:
            raise ValueError(
                f"FI_GW_CLIENT_PERMISSIONS entry {segment!r} must be 'name:perm,perm'"
            )
        if not name or not _valid_client_name(name):
            raise ValueError(f"invalid client name {name!r}")
        if name in grants:
            raise ValueError(f"duplicate client name {name!r}")
        tokens = []
        for token in token_spec.split(","):
            token = token.strip()
            if not token:
                continue
            if not _is_known_permission(token):
                raise ValueError(_permission_token_error(token))
            tokens.append(token)
        grants[name] = tuple(sorted(set(tokens)))
    return grants


def parse_provider_limits(raw: str) -> Dict[str, int]:
    """Parse ``FI_GW_PROVIDER_LIMITS`` into per-provider concurrency caps.

    Format: ``name=int,name=int`` (e.g. ``meta=8,openrouter=4``). A
    malformed entry, an unknown name shape, a duplicate, or a negative
    value raises ``ValueError`` so a typo fails at startup instead of
    silently disabling a limit the operator believed was active.
    Explicit entries set a provider ceiling. Multi-provider shared budgets
    also derive a fair default ceiling for providers absent from the map.
    """
    limits: Dict[str, int] = {}
    for segment in (raw or "").split(","):
        segment = segment.strip()
        if not segment:
            continue
        name, eq, value_text = segment.partition("=")
        name = name.strip()
        value_text = value_text.strip()
        if not eq or not name or not value_text:
            raise ValueError(
                f"FI_GW_PROVIDER_LIMITS entry {segment!r} must be 'name=int'"
            )
        if not _valid_client_name(name):
            raise ValueError(f"invalid provider name {name!r}")
        if name in limits:
            raise ValueError(f"duplicate provider name {name!r}")
        try:
            value = int(value_text)
        except ValueError:
            raise ValueError(
                f"provider limit for {name!r} is not an integer"
            ) from None
        if value < 0:
            raise ValueError(
                f"provider limit for {name!r} must not be negative")
        limits[name] = value
    return limits


def parse_client_quotas(raw: str) -> Dict[str, Dict[str, float]]:
    """Parse ``FI_GW_CLIENT_QUOTAS`` into per-client numeric quota grants.

    Format: ``name:key=value,key=value``. A malformed entry, an unknown key
    or a negative value raises ``ValueError`` so a typo fails at startup
    instead of silently disabling a limit the operator believed was active.
    """
    quotas: Dict[str, Dict[str, float]] = {}
    for segment in (raw or "").split(";"):
        segment = segment.strip()
        if not segment:
            continue
        name, separator, assign_spec = segment.partition(":")
        name = name.strip()
        if not separator:
            raise ValueError(
                f"FI_GW_CLIENT_QUOTAS entry {segment!r} must be 'name:key=value'"
            )
        if not name or not _valid_client_name(name):
            raise ValueError(f"invalid client name {name!r}")
        if name in quotas:
            raise ValueError(f"duplicate client name {name!r}")
        values: Dict[str, float] = {}
        for assignment in assign_spec.split(","):
            assignment = assignment.strip()
            if not assignment:
                continue
            key, eq, value_text = assignment.partition("=")
            key = key.strip()
            value_text = value_text.strip()
            if not eq or not key or not value_text:
                raise ValueError(
                    f"FI_GW_CLIENT_QUOTAS assignment {assignment!r} must be 'key=value'"
                )
            if key not in KNOWN_QUOTA_KEYS:
                raise ValueError(f"unknown quota key {key!r}")
            try:
                if key in INTEGER_QUOTA_KEYS:
                    value: float = int(value_text)
                else:
                    value = float(value_text)
            except ValueError:
                raise ValueError(
                    f"quota {key!r} value {value_text!r} is not a number"
                ) from None
            if value < 0:
                raise ValueError(f"quota {key!r} must not be negative")
            values[key] = value
        quotas[name] = values
    return quotas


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
    #: 5xx streak, or an open circuit in one environment cannot alter another
    #: environment's route health. Multi-route generations still share the
    #: gateway-wide concurrency budget.
    upstreams: Dict[str, str] = field(default_factory=dict)
    #: environment name -> provider name. The provider that owns the
    #: route's credential, auth scheme and terminal vocabulary.
    environment_providers: Dict[str, str] = field(default_factory=dict)

    # --- Concurrency ---
    max_concurrent_global: int = 256
    max_concurrent_per_client: int = 64
    # Authenticated upstream identities share one bound even when a client
    # fans requests across models or provider routes. Defaults to the same
    # useful parallelism as one client, with an independent operator knob.
    max_concurrent_per_credential: int = 64
    # Start each model with room for parallel requests; the controller may
    # grow this toward model_max_concurrent (or the global ceiling when that
    # is zero) after stable upstream signals.
    max_concurrent_per_model: int = 32
    model_max_concurrent: int = 128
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
    priority_clients: Tuple[str, ...] = ()
    #: Per-client permission grants, parsed from ``FI_GW_CLIENT_PERMISSIONS``.
    #: Format: ``name:perm,perm;other:perm``. Stored as plain tuples so this
    #: module stays free of any gateway.security dependency; the resolver
    #: converts them into a permission set.
    client_permissions: Dict[str, Tuple[str, ...]] = field(default_factory=dict)
    #: Per-client quota grants, parsed from ``FI_GW_CLIENT_QUOTAS``.
    #: Format: ``name:key=value,key=value``. Values are numeric; zero or an
    #: absent key means unlimited.
    client_quotas: Dict[str, Dict[str, float]] = field(default_factory=dict)
    #: Per-provider concurrency caps, parsed from ``FI_GW_PROVIDER_LIMITS``.
    #: Format: ``name=int``. Zero or an absent provider means tracked but
    #: not independently limited. Each upstream gets its own enforceable
    #: ceiling instead of sharing one global number.
    provider_limits: Dict[str, int] = field(default_factory=dict)
    #: Validated declarative catalog from a configuration file: the raw
    #: ``[[providers]]`` / ``[[accounts]]`` / ``[[models]]`` tables, kept
    #: as data (not just validated-then-dropped) so the composition root
    #: can compile them into executable bindings per generation. Tuples
    #: of plain mappings; :func:`freeze_config` deep-freezes them on
    #: install. Empty when configured from the environment alone.
    declared_providers: Tuple[Mapping[str, Any], ...] = ()
    declared_accounts: Tuple[Mapping[str, Any], ...] = ()
    declared_models: Tuple[Mapping[str, Any], ...] = ()
    #: The status credential. Excluded from ``repr()``/``str()`` for the same
    #: reason as :attr:`ClientCredential.secret`: the configuration object is
    #: printed in diagnostics and must not carry the credential.
    status_api_key: str = field(default="", repr=False)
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
    #: Operator-configured default ceiling for output-token exposure used
    #: in enforced-spending preflight when the request declares no output
    #: cap and the adapter declares no model maximum (C1-04). Zero (the
    #: default) means unset: unbounded output exposure is then denied
    #: before dispatch under enforced spending, and keeps the legacy
    #: input-estimate fallback in observation-only mode.
    default_max_output_tokens: int = 0
    #: Explicit opt-in to the legacy client-credential passthrough when a
    #: credential manager is configured but holds no assignable key for
    #: the executable target (C1-05). False (the default) is managed-only:
    #: the request fails closed with a typed local failure and zero
    #: upstream calls. True reproduces the historical silent downgrade
    #: and must be a deliberate operator decision.
    allow_legacy_credential_passthrough: bool = False
    request_header_timeout: float = 15.0
    request_body_timeout: float = 120.0
    max_inbound_connections: int = 128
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
    max_sse_event_size: int = 1024 * 1024
    max_usage_json_bytes: int = 4 * 1024 * 1024

    # --- Retry budgets by size ---
    chars_per_token: float = 3.5
    small_threshold: int = 16_000
    medium_threshold: int = 64_000
    large_threshold: int = 128_000
    max_retries_small: int = 4
    max_retries_medium: int = 3
    # Large prompts are expensive to replay and are the main source of retry
    # amplification during gateway overload. Keep their default retry budget
    # at zero; operators may raise it explicitly when their upstream supports
    # safe, affordable replay.
    max_retries_large: int = 0
    max_retries_very_large: int = 0
    retry_base_seconds: float = 1.0
    retry_max_seconds: float = 30.0
    retry_jitter: float = 0.1
    # One absolute logical-request budget, anchored before initial admission;
    # it bounds initial queue time, each provider attempt, retry backoff, and
    # retry re-admission rather than restarting after the first failure.
    # Match the hard upstream lifecycle bound so long generations are not
    # truncated by a retry-only budget. Retry count and each retry delay stay
    # bounded independently.
    retry_total_seconds: float = 600.0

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
    allow_insecure_upstream_auth: bool = False

    # --- Configuration generation ---
    #: Opaque, monotonically increasing identifier of the configuration
    #: generation this object represents. In-flight requests record it at
    #: acceptance time so they stay pinned to the configuration they were
    #: admitted under even across a hot reload. It is assigned by
    #: :class:`ConfigManager` when a new candidate snapshot is installed
    #: (initially generation 1) and is NOT copied by ``dataclasses.replace``:
    #: a ``replace()`` produces an environment override of the SAME
    #: generation, so an in-flight request admitted under generation N may
    #: legitimately resolve its route with any ``replace()``-derived variant
    #: of generation N. Only an explicit reload through :class:`ConfigManager`
    #: mints a new generation.
    generation: int = 0

    @classmethod
    def from_env(cls) -> "GatewayConfig":
        from gateway.environment import normalize_gateway_environment
        normalize_gateway_environment()
        return cls(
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


class FrozenGatewayConfig(GatewayConfig):
    """Write-protected installed configuration snapshot.

    Produced only by :func:`freeze_config`. Attribute assignment and
    deletion raise :class:`TypeError`, so no holder of an installed
    policy can rewrite limits, permissions, upstream mappings, or
    scalar fields mid-generation. Equality is field-wise against any
    :class:`GatewayConfig`, so a sealed snapshot still compares equal
    to the candidate it was built from. Construction itself is allowed
    (the dataclass ``__init__`` runs unsealed); the seal engages when
    :func:`freeze_config` finishes. Like the mutable base, instances
    are unhashable.
    """

    def __setattr__(self, name: str, value: Any) -> None:
        if self.__dict__.get("_sealed", False):
            raise TypeError(
                f"{type(self).__name__} is immutable: cannot set {name!r} "
                "on an installed configuration snapshot")
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        raise TypeError(
            f"{type(self).__name__} is immutable: cannot delete {name!r} "
            "on an installed configuration snapshot")

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, GatewayConfig):
            return all(
                getattr(self, item.name) == getattr(other, item.name)
                for item in fields(self)
            )
        return NotImplemented


def freeze_config(config: GatewayConfig) -> FrozenGatewayConfig:
    """Return an installed copy with every mapping deeply frozen.

    ``RuntimeGeneration`` wraps its binding maps in ``MappingProxyType``,
    but the installed ``GatewayConfig`` itself stayed mutable: any holder
    of the object could rewrite limits, permissions, or upstream
    mappings mid-generation. The composition root installs only this
    frozen copy, so reload-sensitive policy cannot drift after
    publication. Scalars and domain objects (credentials) are shared by
    reference; mappings become read-only proxies (recursively, including
    through tuples -- declarative catalog tuples previously kept mutable
    dicts inside); lists become tuples of frozen items; sets become
    frozen sets of frozen items. The caller's original object is never
    mutated, so a rejected candidate's source config stays usable for
    retry. Idempotent: freezing an already-frozen snapshot reseals it.
    """
    from types import MappingProxyType

    def _freeze(value):
        if isinstance(value, Mapping):
            return MappingProxyType(
                {key: _freeze(item) for key, item in value.items()})
        if isinstance(value, (list, tuple)):
            if hasattr(value, "_fields"):
                return value
            return tuple(_freeze(item) for item in value)
        if isinstance(value, (set, frozenset)):
            return frozenset(_freeze(item) for item in value)
        return value

    sealed = FrozenGatewayConfig(
        **{item.name: _freeze(getattr(config, item.name))
           for item in fields(config)}
    )
    object.__setattr__(sealed, "_sealed", True)
    return sealed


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
        from gateway.security.secrets import validate_credential_secret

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
        raise ValueError("FI_GW_PRIORITY_CLIENTS must name configured client credentials")
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}", name)
           for name in config.priority_clients):
        raise ValueError("FI_GW_PRIORITY_CLIENTS contains an invalid client name")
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
            if not math.isfinite(float(quota_value)):
                raise ValueError(f"quota {quota_key!r} value must be finite")
            if quota_value < 0:
                raise ValueError(f"quota {quota_key!r} must not be negative")
    if config.client_identity_mode == "authenticated":
        for grant_name in config.client_permissions:
            if grant_name not in credential_names:
                raise ValueError(
                    f"FI_GW_CLIENT_PERMISSIONS names unknown client {grant_name!r}"
                )
        for quota_name in config.client_quotas:
            if quota_name not in credential_names:
                raise ValueError(
                    f"FI_GW_CLIENT_QUOTAS names unknown client {quota_name!r}"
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
    if config.default_max_output_tokens < 0:
        raise ValueError(
            "default maximum output tokens must not be negative")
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
    if config.max_inbound_connections <= 0:
        raise ValueError("maximum inbound connections must be positive")
    endpoint = endpoint_id_from_url(config.upstream)
    # Every configured environment must be a distinct credential-free identity,
    # so two environments can never share circuit state.
    envs = resolve_environments(config)
    # A non-empty environment->provider binding must be COMPLETE: a half-mapped
    # deployment would silently send an unmapped environment's requests with
    # the primary provider identity and credential (e.g. an OpenRouter
    # environment billed to the FreeInference key).
    if config.environment_providers:
        for name in envs:
            if name not in config.environment_providers:
                raise ValueError(
                    f"FI_GW_ENVIRONMENT_PROVIDERS omits configured environment "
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
                    f"FI_GW_ENVIRONMENT_PROVIDERS maps {environment!r} to "
                    f"unknown provider {provider!r}"
                ) from exc
    for name, upstream in envs.items():
        parsed = urlsplit(upstream)
        scoped_key = os.environ.get(
            f"FI_GW_{name.upper().replace('-', '_')}_API_KEY", ""
        )
        if name == config.provider_id:
            scoped_key = scoped_key or os.environ.get("FI_GW_API_KEY", "")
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
                "set FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH=1 only if explicitly intended"
            )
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


#: Name pattern for a secondary environment route.
ROUTE_NAME_PATTERN = r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}"


def parse_upstream_spec(spec: str) -> Dict[str, str]:
    """Parse ``name=url,name=url`` into an ordered environment table, fail-closed.

    Audit requirement: malformed routes must fail validation rather than being
    silently ignored. A route entry that is malformed in any way raises
    ``ValueError`` naming the offending entry:

    - a nonblank chunk without ``=`` (no separator),
    - a blank route name,
    - a name not matching ``[A-Za-z0-9][A-Za-z0-9._-]{0,63}``,
    - a blank URL after trimming,
    - a URL that is not a credential-free HTTP(S) URL with a hostname,
    - a duplicate route name (the first value no longer silently wins).

    An explicitly empty or blank spec (or blank chunks, e.g. a trailing
    comma) still yields an empty/partial table without raising, so a
    deployment with no secondary environments behaves exactly as before.
    """
    routes: Dict[str, str] = {}
    seen_names: set = set()
    for chunk in (spec or "").split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        name, separator, url = chunk.partition("=")
        name = name.strip()
        url = url.strip().rstrip("/")
        if not separator:
            raise ValueError(
                f"FI_GW_UPSTREAMS entry {chunk!r} must be 'name=url'"
            )
        if not name:
            raise ValueError("FI_GW_UPSTREAMS entry has a blank route name")
        if not re.fullmatch(ROUTE_NAME_PATTERN, name):
            raise ValueError(
                f"FI_GW_UPSTREAMS route name {name!r} is invalid "
                f"(must match {ROUTE_NAME_PATTERN})"
            )
        if not url:
            raise ValueError(f"FI_GW_UPSTREAMS route {name!r} has a blank URL")
        if name in seen_names:
            raise ValueError(f"duplicate FI_GW_UPSTREAMS route name {name!r}")
        seen_names.add(name)
        try:
            endpoint_id_from_url(url)
        except ValueError as error:
            raise ValueError(
                f"FI_GW_UPSTREAMS route {name!r} has an invalid URL: {error}"
            ) from None
        routes[name] = url
    return routes


#: Provider-name pattern for an environment->provider binding. Same shape as
#: the upstream-spec route-name check: a conservative identifier, so a value
#: here can never smuggle whitespace or shell/URL syntax into adapter binding.
PROVIDER_NAME_PATTERN = r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}"


def parse_environment_providers(spec: str) -> Dict[str, str]:
    """Parse ``name=provider,name=provider`` into an ordered binding table.

    Mirrors :func:`parse_upstream_spec`: malformed configuration must FAIL
    VALIDATION, never be silently dropped. A malformed entry raises
    ``ValueError`` naming the offending entry:

    - a nonblank chunk without ``=`` (no separator),
    - a blank environment name or blank provider value,
    - a name or provider not matching ``PROVIDER_NAME_PATTERN``,
    - a duplicate environment name (the first value no longer silently wins).

    An explicitly empty or blank spec (or blank chunks, e.g. a trailing
    comma) still yields an empty/partial table without raising, so a
    deployment with no provider rebinding behaves exactly as before. The
    returned mapping preserves insertion order. The provider NAME is resolved
    against the provider registry later, at adapter-binding time, where an
    unknown name raises loudly; this module deliberately does not import the
    provider package (layering: config must not depend on providers).
    """
    bindings: Dict[str, str] = {}
    seen_names: set = set()
    for chunk in (spec or "").split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        name, separator, provider = chunk.partition("=")
        name = name.strip()
        provider = provider.strip()
        if not separator:
            raise ValueError(
                f"FI_GW_ENVIRONMENT_PROVIDERS entry {chunk!r} must be 'name=provider'"
            )
        if not name:
            raise ValueError(
                "FI_GW_ENVIRONMENT_PROVIDERS entry has a blank environment name"
            )
        if not re.fullmatch(ROUTE_NAME_PATTERN, name):
            raise ValueError(
                f"FI_GW_ENVIRONMENT_PROVIDERS environment name {name!r} is invalid "
                f"(must match {ROUTE_NAME_PATTERN})"
            )
        if not provider:
            raise ValueError(
                f"FI_GW_ENVIRONMENT_PROVIDERS environment {name!r} has a blank provider"
            )
        if not re.fullmatch(PROVIDER_NAME_PATTERN, provider):
            raise ValueError(
                f"FI_GW_ENVIRONMENT_PROVIDERS provider name {provider!r} is invalid "
                f"(must match {PROVIDER_NAME_PATTERN})"
            )
        if name in seen_names:
            raise ValueError(
                f"duplicate FI_GW_ENVIRONMENT_PROVIDERS environment name {name!r}"
            )
        seen_names.add(name)
        bindings[name] = provider
    return bindings


def provider_for_environment(config: GatewayConfig, environment: str) -> str:
    """The provider identity that owns one route environment.

    An explicit environment_providers mapping wins; otherwise the
    environment belongs to the gateway's primary provider
    (config.provider_id), which is the pre-existing behaviour.
    """
    if config.environment_providers:
        from gateway.providers.registry import resolve_name

        return resolve_name(config.environment_providers[environment])
    return config.provider_id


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
    "MAX_PER_CLIENT": "max_concurrent_per_client",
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
    # Cross-field: an environment switched to authenticated identity must have a
    # credential set to verify against. The base config is validated separately
    # in validate_gateway_config(), but an environment-level CLIENT_IDENTITY_MODE
    # override can flip a single environment to authenticated even when the base
    # is cooperative with no credentials -- which would otherwise reject every
    # request at runtime with no credential ever accepted.
    if (
        config.client_identity_mode == "authenticated"
        and not config.client_credentials
    ):
        raise ValueError(
            f"environment={environment} client_identity_mode='authenticated' "
            "requires FI_GW_CLIENT_CREDENTIALS"
        )


class RouteProviderConfigError(ValueError):
    """A route environment names a provider that is not configured.

    Raised when the per-environment provider binding table omits an
    environment that a request selected. This is a GATEWAY configuration
    defect, not a client error.

    It lives here (not in ``gateway.security``) because ``gateway.config``
    must not import ``gateway.security`` -- that dependency direction is
    fixed. The security layer's ``PrincipalError`` subclass of the same
    name is what the HTTP layer catches; the two are related by intent,
    not by inheritance, precisely so this module stays independent.
    """

    status = 500
    code = "gateway_configuration_error"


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
        if pathname == f"/{name}/api/alpha/decisions":
            return RouteContext(
                environment=name,
                upstream_root=environments[name],
                forwarded_path="/api/alpha/decisions" + query_suffix,
            )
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


# ---------------------------------------------------------------------------
# Hot reload: validated candidate snapshots installed atomically (Phase 5b)
# ---------------------------------------------------------------------------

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


class GenerationConflict(ValueError):
    """An administrative update named a stale expected generation.

    Raised when ``expected_generation`` does not match the active
    generation: another reload won the race and the loser must rebase, so
    two concurrent reloads can never interleave into a mixed generation.
    Carries no secret material.
    """

    status = 409
    code = "generation_conflict"

    def __init__(self, expected: int, actual: int) -> None:
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"generation conflict: expected {expected}, "
            f"active generation is {actual}"
        )


class ConfigFileError(ValueError):
    """A structured configuration file could not be read or parsed.

    Raised for an unreadable path, invalid TOML syntax, an unknown top-level
    table or key, a value of the wrong type, or a secret field carrying a
    literal value instead of a reference. Never echoes a secret value.
    """


#: Field names in the structured config file that hold secret REFERENCES.
#: A value here must be a reference (``ref:ENV_NAME``, ``env:ENV_NAME`` or
#: ``file:/path``) -- never a literal secret. A bare value with no scheme is
#: rejected so a pasted literal secret can never be silently stored and
#: later echoed in an error, a log line, or a status output.
SECRET_REFERENCE_SCHEMES = ("ref:", "env:", "file:")


def validate_secret_reference(field_name: str, value: Any) -> str:
    """Validate one secret reference; return the reference string.

    Raises ``ConfigFileError`` when the value is a literal secret (no
    reference scheme) so a literal never enters the configuration object and
    therefore can never be echoed by errors, repr, or status output.
    """
    if not isinstance(value, str) or not value:
        raise ConfigFileError(
            f"config file field {field_name!r} must be a nonempty secret reference "
            f"(one of the schemes: "
            f"{', '.join(s.rstrip(':') for s in SECRET_REFERENCE_SCHEMES)})"
        )
    if not value.startswith(SECRET_REFERENCE_SCHEMES):
        raise ConfigFileError(
            f"config file field {field_name!r} must be a secret REFERENCE "
            f"(ref:NAME, env:NAME or file:/path), not a literal value"
        )
    return value


def resolve_secret_reference(reference: str) -> str:
    """Resolve a secret reference to its value from the environment or a file.

    ``env:NAME`` / ``ref:NAME`` read ``os.environ[NAME]``; ``file:/path`` reads
    the first line of the file, trimmed. An unresolvable reference yields an
    empty secret, which downstream validation rejects. The reference itself
    (not the value) is the only thing ever carried in configuration state.
    """
    if reference.startswith("env:") or reference.startswith("ref:"):
        return os.environ.get(reference.partition(":")[2], "")
    if reference.startswith("file:"):
        try:
            with open(reference.partition(":")[2], "r", encoding="utf-8") as handle:
                return handle.readline().strip()
        except OSError:
            return ""
    raise ConfigFileError(f"unsupported secret reference scheme in {reference!r}")


# Structured config file schema (TOML via stdlib tomllib).
#
# Precedence rule: an explicitly present FILE value OVERRIDES the
# environment for the keys it sets; keys absent from the file fall back to
# the FI_GW_* environment variables and their defaults. A deployment with no
# config file behaves exactly as today (env-only). Secret fields in the file
# hold REFERENCES which are resolved from the environment or files at load
# time.
#
# Schema:
#   [gateway]      optional scalars mapping onto GatewayConfig fields
#                  (key = field name; value coerced to the field type)
#   [[providers]]  name = "...", url = "..."         (name must be unique)
#   [[accounts]]   name = "...", upstream = "..."    (secondary environments;
#                  maps onto ``upstreams``; name must be unique)
#   [[models]]     id = "...", provider = "..."      (provider must reference
#                  a declared provider)
#   [policies]     policy scalars keyed by GatewayConfig field name
#   [secrets]      name = reference string (ref:/env:/file:); a literal here
#                  is rejected before it can be stored or echoed
#
# Unknown tables and unknown [gateway]/[policies] keys are rejected loudly.

_BOOL_FIELD_NAMES = frozenset({
    "stub_detection_enabled", "stub_phrase_detection_enabled",
    "stub_empty_detection_enabled", "fuse_enabled", "log_enabled",
    "allow_insecure_upstream_auth",
})


def _coerce_config_value(field_name: str, value: Any) -> Any:
    """Coerce one file value to its GatewayConfig field type, fail-closed."""
    try:
        default = getattr(GatewayConfig(), field_name)
    except AttributeError:
        raise ConfigFileError(f"unknown configuration key {field_name!r}") from None
    if field_name in _BOOL_FIELD_NAMES or isinstance(default, bool):
        if not isinstance(value, bool):
            raise ConfigFileError(f"config key {field_name!r} must be a boolean")
        return value
    if isinstance(value, bool):
        raise ConfigFileError(f"config key {field_name!r} must be numeric or a string")
    if isinstance(default, int):
        if not isinstance(value, int):
            raise ConfigFileError(f"config key {field_name!r} must be an integer")
        return value
    if isinstance(default, float):
        if not isinstance(value, (int, float)):
            raise ConfigFileError(f"config key {field_name!r} must be a number")
        return float(value)
    if isinstance(default, str):
        if not isinstance(value, str):
            raise ConfigFileError(f"config key {field_name!r} must be a string")
        return value
    raise ConfigFileError(f"config key {field_name!r} has an unsupported type")


class ConfigSnapshot:
    """An immutable installed configuration plus its generation.

    Readers take ``snapshot.config`` ONCE and use that object for the whole
    request, which pins the request to the generation it was accepted under
    even across a hot reload.
    """

    __slots__ = ("generation", "config", "source")

    def __init__(self, generation: int, config: GatewayConfig,
                 source: str = "") -> None:
        self.generation = generation
        self.config = config
        self.source = source

    def __repr__(self) -> str:  # never expose credentials
        return (
            f"ConfigSnapshot(generation={self.generation!r}, "
            f"source={self.source!r}, provider_id={self.config.provider_id!r})"
        )


class ConfigManager:
    """Thread-safe holder of the active configuration generation.

    ``install(candidate)`` validates the COMPLETE candidate snapshot first;
    only if validation passes is the new snapshot published by a single
    atomic attribute assignment under a lock, so no reader can ever observe
    a half-installed configuration. On a validation failure the previous
    valid generation stays active and unchanged and
    :class:`ConfigValidationError` is raised.
    """

    def __init__(self, config: GatewayConfig, source: str = "initial") -> None:
        reasons = _collect_validation_reasons(config)
        if reasons:
            raise ConfigValidationError(reasons)
        self._lock = threading.Lock()
        self._snapshot = ConfigSnapshot(generation=1, config=config, source=source)
        self._next_generation = 1

    @property
    def snapshot(self) -> ConfigSnapshot:
        """The currently active snapshot (atomic reference read)."""
        return self._snapshot

    @property
    def generation(self) -> int:
        return self._snapshot.generation

    @property
    def config(self) -> GatewayConfig:
        return self._snapshot.config

    def install(self, candidate: GatewayConfig, source: str = "",
                expected_generation: int | None = None) -> int:
        """Validate ``candidate`` completely, then install it atomically.

        Returns the new generation. Raises ``ConfigValidationError`` and
        leaves the previous generation active when validation fails. A
        candidate identical in content to the active config still receives a
        NEW generation: installing is a reload event.

        ``expected_generation`` is the caller's precondition: when given
        and not equal to the active generation, ``GenerationConflict`` is
        raised and nothing is installed, so conflicting concurrent
        administrative updates cannot interleave.
        """
        with self._lock:
            if (expected_generation is not None
                    and expected_generation != self._snapshot.generation):
                raise GenerationConflict(
                    expected_generation, self._snapshot.generation)
            reasons = _collect_validation_reasons(candidate)
            if reasons:
                raise ConfigValidationError(reasons)
            self._next_generation += 1
            # The installed object carries the generation it was installed
            # under, but the caller's candidate is never mutated: stamp a
            # sealed frozen copy instead, so a rejected caller's object
            # stays reusable and no alias can rewrite installed policy.
            installed = freeze_config(
                replace(candidate, generation=self._next_generation))
            new_snapshot = ConfigSnapshot(
                generation=self._next_generation, config=installed, source=source
            )
            # Single attribute swap: the only publication point.
            self._snapshot = new_snapshot
            return self._snapshot.generation

    def reload_from_env(self) -> int:
        """Reload the configuration from FI_GW_* environment variables."""
        return self.install(GatewayConfig.from_env(), source="env")

    def reload_from_file(self, path: str) -> int:
        """Reload the configuration from a structured TOML file path."""
        return self.install(build_config_from_file(path), source=f"file:{path}")


def _collect_validation_reasons(config: GatewayConfig) -> List[str]:
    """Run every validation check and collect ALL failures.

    Reuses :func:`validate_gateway_config` (no duplicated checks) plus the
    fail-closed route parsing above and the duplicate-credential-ownership
    rule. Returns the list of independent failure messages; a secret value
    is never included in a reason string.
    """
    reasons: List[str] = []
    # Re-validate the parsed route table strictly (defence in depth for
    # candidates built programmatically rather than via parse_upstream_spec).
    try:
        parse_upstream_spec(",".join(
            f"{name}={url}" for name, url in (config.upstreams or {}).items()
        ))
    except ValueError as error:
        reasons.append(str(error))
    # Duplicate credential ownership: a credential secret is owned by
    # exactly one client identity. Two clients sharing one secret would let
    # the second client launder the first client's identity, so the same
    # secret value claimed by two owners is a validation failure.
    seen_secret_owners: Dict[str, str] = {}
    for credential in config.client_credentials or ():
        owner = seen_secret_owners.get(credential.secret)
        if owner is not None:
            reasons.append(
                f"credential secret for client {credential.name!r} is already "
                f"owned by client {owner!r} (duplicate credential ownership)"
            )
        else:
            seen_secret_owners[credential.secret] = credential.name
    # The duplicate credential NAME and the negative quota limit are enforced
    # by validate_gateway_config below (which every startup path also runs),
    # so they are not repeated here.
    try:
        validate_gateway_config(config)
    except ValueError as error:
        reasons.append(str(error))
    return reasons


def build_config_from_file(path: str) -> GatewayConfig:
    """Build a candidate ``GatewayConfig`` from a structured TOML file.

    Precedence: a key present in the file OVERRIDES the environment; keys
    absent from the file fall back to the FI_GW_* environment variables and
    their defaults, so a deployment with no config file behaves exactly as
    today. Secret fields hold references (never literal values).

    Raises ``ConfigFileError`` on an unreadable path, invalid TOML, an
    unknown table or key, a wrong-typed value, or a literal where a secret
    reference is expected.
    """
    if not path:
        raise ConfigFileError("configuration file path must not be empty")
    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python < 3.11
        import tomli as tomllib  # type: ignore
    try:
        with open(path, "rb") as handle:
            document = tomllib.load(handle)
    except OSError as error:
        raise ConfigFileError(
            f"cannot read configuration file {path!r}: {error}"
        ) from None
    except tomllib.TOMLDecodeError as error:
        raise ConfigFileError(
            f"configuration file {path!r} is not valid TOML: {error}"
        ) from None
    if not isinstance(document, dict):
        raise ConfigFileError(
            f"configuration file {path!r} must contain a TOML table"
        )

    known_tables = {"gateway", "policies", "secrets", "providers",
                    "accounts", "models"}
    for key in document:
        if key not in known_tables:
            raise ConfigFileError(f"unknown configuration table {key!r}")

    # --- Base values from the file ---
    file_overrides: Dict[str, Any] = {}
    gateway_table = document.get("gateway", {})
    if not isinstance(gateway_table, dict):
        raise ConfigFileError("[gateway] must be a table")
    for key, value in gateway_table.items():
        file_overrides[key] = _coerce_config_value(key, value)

    policies_table = document.get("policies", {})
    if not isinstance(policies_table, dict):
        raise ConfigFileError("[policies] must be a table")
    for key, value in policies_table.items():
        if key in file_overrides:
            raise ConfigFileError(
                f"key {key!r} defined in both [gateway] and [policies]"
            )
        file_overrides[key] = _coerce_config_value(key, value)

    providers = document.get("providers", [])
    accounts = document.get("accounts", [])
    models = document.get("models", [])
    if not isinstance(providers, list) or not isinstance(accounts, list) \
            or not isinstance(models, list):
        raise ConfigFileError(
            "[[providers]], [[accounts]] and [[models]] must be arrays of tables"
        )

    provider_names: set = set()
    for provider in providers:
        if (not isinstance(provider, dict)
                or not isinstance(provider.get("name"), str)
                or not provider["name"].strip()):
            raise ConfigFileError(
                "[[providers]] entries need a nonempty string 'name'"
            )
        if provider["name"] in provider_names:
            raise ConfigFileError(f"duplicate provider name {provider['name']!r}")
        provider_names.add(provider["name"])
        url = provider.get("url", "")
        if not isinstance(url, str) or not url:
            raise ConfigFileError(
                f"provider {provider['name']!r} needs a nonempty string 'url'"
            )
        try:
            endpoint_id_from_url(url)
        except ValueError as error:
            raise ConfigFileError(
                f"provider {provider['name']!r} has an invalid URL: {error}"
            ) from None

    route_names: set = set()
    routes: Dict[str, str] = {}
    for account in accounts:
        if not isinstance(account, dict):
            raise ConfigFileError("[[accounts]] entries must be tables")
        name = account.get("name")
        upstream = account.get("upstream", account.get("url", ""))
        if not isinstance(name, str) or not name.strip():
            raise ConfigFileError(
                "[[accounts]] entries need a nonempty string 'name'"
            )
        if not isinstance(upstream, str) or not upstream.strip():
            raise ConfigFileError(
                f"account {name!r} needs a nonempty string 'upstream'"
            )
        try:
            parsed_routes = parse_upstream_spec(f"{name}={upstream}")
        except ValueError as error:
            raise ConfigFileError(str(error)) from None
        if name in route_names:
            raise ConfigFileError(f"duplicate account name {name!r}")
        route_names.add(name)
        routes.update(parsed_routes)

    model_ids: set = set()
    for model in models:
        if (not isinstance(model, dict)
                or not isinstance(model.get("id"), str)
                or not model["id"].strip()):
            raise ConfigFileError(
                "[[models]] entries need a nonempty string 'id'"
            )
        if model["id"] in model_ids:
            raise ConfigFileError(f"duplicate model id {model['id']!r}")
        model_ids.add(model["id"])
        provider = model.get("provider")
        if provider is not None:
            if not isinstance(provider, str) or not provider.strip():
                raise ConfigFileError(
                    f"model {model['id']!r} 'provider' must be a nonempty string"
                )
            if provider not in provider_names:
                raise ConfigFileError(
                    f"model {model['id']!r} references unknown provider "
                    f"{provider!r}"
                )

    # --- Secrets: references only, never literal values ---
    secrets_table = document.get("secrets", {})
    if not isinstance(secrets_table, dict):
        raise ConfigFileError("[secrets] must be a table")
    for field_name, reference in secrets_table.items():
        validate_secret_reference(f"secrets.{field_name}", reference)
        resolve_secret_reference(reference)  # must resolve to a value

    # --- File is the base, environment overrides it ---
    candidate = GatewayConfig.from_env()
    # Keep the validated declarations as data: provider/model catalog
    # compilation belongs to the composition root (per generation), not
    # to the file parser -- but the parser must not drop them either.
    candidate.declared_providers = tuple(dict(p) for p in providers)
    candidate.declared_accounts = tuple(dict(a) for a in accounts)
    candidate.declared_models = tuple(dict(m) for m in models)
    for key, value in file_overrides.items():
        setattr(candidate, key, value)
    # File-declared accounts win over same-name env routes, matching the
    # file-overrides-environment precedence rule.
    candidate.upstreams.update(routes)
    return candidate


_MODEL_SPEC_STR_KEYS = (
    "provider",
    "account",
    "upstream_model_id",
    "environment",
    "upstream_root",
    "forwarded_path",
    "credential_id",
    "equivalent_group",
    "model_family",
)


def declared_model_specs(config: GatewayConfig) -> List[Dict[str, Any]]:
    """Translate preserved ``[[models]]`` declarations into spec data.

    Returns plain dicts keyed by :class:`ModelSpec` field names, ready
    for :class:`ModelRegistry` construction by the composition root.
    Parsing/validation of the declarations lives here with the file
    parser; building executable components does not.

    ``id`` and ``provider`` were validated at load; optional keys keep
    their declared value when they have the right type and fall back to
    an empty default otherwise. A wrong-typed optional key raises
    :class:`ConfigFileError` instead of silently compiling a broken
    spec: the file is the operator's explicit intent, and a misshapen
    entry must fail at startup, never route half-configured.
    """
    specs: List[Dict[str, Any]] = []
    for entry in getattr(config, "declared_models", None) or ():
        if not isinstance(entry, Mapping):
            raise ConfigFileError(
                "declared [[models]] entries must be tables")
        model_id = entry.get("id")
        if not isinstance(model_id, str) or not model_id.strip():
            raise ConfigFileError(
                "declared [[models]] entries need a nonempty 'id'")
        spec: Dict[str, Any] = {"model_id": model_id}
        for key in _MODEL_SPEC_STR_KEYS:
            value = entry.get(key, "")
            if value is None:
                value = ""
            if not isinstance(value, str):
                raise ConfigFileError(
                    f"declared model {model_id!r} key {key!r} "
                    "must be a string")
            spec[key] = value
        if not spec["provider"]:
            spec["provider"] = config.provider_id
        if not spec["upstream_model_id"]:
            spec["upstream_model_id"] = model_id
        aliases = entry.get("aliases", ())
        if isinstance(aliases, str):
            aliases = (aliases,)
        if not isinstance(aliases, (list, tuple)) or any(
                not isinstance(a, str) for a in aliases):
            raise ConfigFileError(
                f"declared model {model_id!r} 'aliases' must be a "
                "string or list of strings")
        spec["aliases"] = tuple(aliases)
        capabilities = entry.get("capabilities", {})
        if not isinstance(capabilities, Mapping):
            raise ConfigFileError(
                f"declared model {model_id!r} 'capabilities' must be "
                "a table")
        spec["capabilities"] = dict(capabilities)
        specs.append(spec)
    return specs


def load_initial_config(path: str = "") -> GatewayConfig:
    """Load the startup configuration: optional file base, then env overrides.

    An empty ``path`` means env-only and behaves exactly as today. The
    integration wave calls this at startup and wraps the result in
    :class:`ConfigManager`.
    """
    if not path:
        return GatewayConfig.from_env()
    return build_config_from_file(path)

# ---------------------------------------------------------------------------
# Per-route provider identity
# ---------------------------------------------------------------------------
#
# The provider identity owning ONE route environment. This belongs here
# because it is a property of the CONFIGURATION: with a binding table each
# environment names its own provider, and that identity drives credential
# selection and provider scope authorization on the request path.

def route_provider(config: GatewayConfig, environment: str) -> str:
    """The provider identity owning ONE route environment, fail-closed.

    Live-path wrapper around ``gateway.config.provider_for_environment``:
    with no binding table this is exactly ``config.provider_id``
    (byte-for-byte legacy), and with a table it is the environment's own
    provider — the identity used for credential selection and provider
    scope authorization on this request. A bare KeyError (unreachable via
    validated startup configuration) becomes
    :class:`RouteProviderConfigError` instead of a raw traceback.
    """
    try:
        return provider_for_environment(config, environment)
    except KeyError:
        mapped = ", ".join(
            sorted(getattr(config, "environment_providers", {}) or {})
        )
        raise RouteProviderConfigError(
            f"environment {environment!r} has no provider binding: "
            "FI_GW_ENVIRONMENT_PROVIDERS must map every configured "
            f"environment (mapped: {mapped})"
        ) from None

# ---------------------------------------------------------------------------
# Runtime generation helpers
# ---------------------------------------------------------------------------
#
# The ACTIVE configuration generation for a handler, and the candidate an
# environment rebuild produces. Both belong to the configuration owner: the
# generation is what the runtime pins per request, and the candidate is what
# gets validated before publication.

def active_generation_config(handler) -> GatewayConfig:
    """The ACTIVE configuration generation for `handler` (module helper).

    Shared by the control-plane handlers and ``GatewayHandler._active_config``.
    Module-level (attribute-based, not method-based) so test doubles that
    invoke the control-plane handlers without the full class API resolve the
    same semantics: the ConfigManager's current snapshot when the reload
    opt-in is configured, otherwise the handler's own ``config``.
    """
    manager = getattr(handler, "config_manager", None)
    if manager is not None:
        try:
            return manager.snapshot.config
        except Exception:
            pass  # a broken manager must not break the control plane
    return handler.config


def env_rebuild_candidate(previous_key: str) -> GatewayConfig:
    """Rebuild the configuration from the FI_GW_* environment for install.

    Mirrors :meth:`ConfigManager.reload_from_env` (the same ``from_env``
    source, validated by ``install`` at publication) with one operator-facing
    addition: an env rebuild that does NOT set FI_GW_STATUS_API_KEY would
    install an empty control credential and fail closed, locking the operator
    out of the very control plane the rebuild was authorized through. When
    the previous generation carried a non-empty credential and the rebuild
    produced an empty one, the credential active at the moment of the rebuild
    is carried over. An operator can still rotate or clear the credential
    EXPLICITLY through a body candidate that names ``status_api_key``.
    """
    candidate = GatewayConfig.from_env()
    if previous_key and not candidate.status_api_key:
        candidate = replace(candidate, status_api_key=previous_key)
    return candidate
