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



# Route topology and request-path selection are separated from the config model.
from gateway.config_routes import (
    ENVIRONMENT_SETTING_SUFFIXES, PRIMARY_ANTHROPIC_PREFIX, PRIMARY_PREFIX,
    PROVIDER_NAME_PATTERN, ROUTE_NAME_PATTERN, RouteContext,
    RouteResolutionError, RouteProviderConfigError, _validate_environment_config,
    environment_overrides, parse_environment_providers, parse_upstream_spec,
    provider_for_environment, resolve_environments, resolve_route,
)

# Structured file configuration is an independent parser/validation subsystem.
from gateway.config_file import (
    SECRET_REFERENCE_SCHEMES, _BOOL_FIELD_NAMES, _MODEL_SPEC_STR_KEYS,
    _coerce_config_value, _collect_validation_reasons,
    build_config_from_file, declared_model_specs, load_initial_config,
    resolve_secret_reference, validate_secret_reference,
)
