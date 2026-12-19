"""Locus configuration, environment resolution, and route selection.

Extracted from the original gateway monolith. Owns the :class:`GatewayConfig` data model,
per-environment resolution and overrides, request-path route resolution, and
startup config validation. Pure route/identity helpers live in
:mod:`gateway.routing`; this module imports from it (one direction, no cycle).
"""
from __future__ import annotations

import os
import ipaddress
import math
import re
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
class ProviderBatchProfile:
    """Per-provider dynamic batch throughput optimization knobs."""
    max_active_jobs: Optional[int] = None
    max_background_inflight: Optional[int] = None
    foreground_reserve: Optional[int] = None
    max_requests_per_batch: Optional[int] = None
    max_payload_bytes: Optional[int] = None


@dataclass
class GatewayConfig:
    """Gateway settings read from canonical LOCUS_* variables."""

    # --- Network ---
    port: int = 18769
    bind: str = "127.0.0.1"
    #: Networks allowed to supply a validated X-Forwarded-For chain. Empty
    #: means forwarding headers are never trusted.
    trusted_proxy_cidrs: Tuple[str, ...] = ()
    upstream: str = "https://freeinference.org"
    provider_id: str = "freeinference"
    #: Secondary environments served by this listener, mapping an environment
    #: name to its upstream base URL. Configured via ``LOCUS_UPSTREAMS`` as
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
    #: Application-key issuance policy. All modes use the same identity and
    #: authorization path; this controls whether keys inherit full principal
    #: grants, isolate one provider, or add per-key restrictions.
    client_key_mode: str = "hybrid"
    #: Compatibility preserves the existing local identity policy. Hardened
    #: requires authenticated clients and explicit provider/account/model
    #: grants on every configured credential.
    security_profile: str = "compatibility"
    #: In the hardened profile, replacing a managed credential whose provider
    #: cannot validate keys is denied unless this explicit operator policy is
    #: enabled. Compatibility profile retains the historical honest warning.
    allow_unverified_credential_rotation: bool = False
    #: Durable operator policy keyed by provider/account, provider/*, or
    #: default. Parsing and lifecycle semantics live in rotation_policy.py.
    credential_rotation_policies: Dict[str, Mapping[str, Any]] = field(default_factory=dict)
    #: Operator-managed ``name:secret`` pairs, separate from the FreeInference upstream key.
    #: Never logged, and stripped before forwarding upstream.
    client_credentials: Tuple[ClientCredential, ...] = ()
    #: Optional verifier-only store for dashboard-issued application keys.
    #: Empty disables Locus key issuance; configured keys authenticate through
    #: the same principal resolver as static client credentials.
    client_key_store_path: str = ""
    #: Optional application-key expiry lifecycle. New keys are marked due at
    #: expires_at - renew_before; plaintext is still delivered once only.
    client_key_max_age_seconds: Optional[int] = None
    client_key_renew_before_seconds: int = 0
    #: Explicit production environment inventory for application-key scopes.
    #: Empty is fail-closed when client key management is enabled.
    production_environments: Tuple[str, ...] = ()
    priority_clients: Tuple[str, ...] = ()
    #: Per-client permission grants, parsed from ``LOCUS_CLIENT_PERMISSIONS``.
    #: Format: ``name:perm,perm;other:perm``. Stored as plain tuples so this
    #: module stays free of any gateway.security dependency; the resolver
    #: converts them into a permission set.
    client_permissions: Dict[str, Tuple[str, ...]] = field(default_factory=dict)
    #: Per-client quota grants, parsed from ``LOCUS_CLIENT_QUOTAS``.
    #: Format: ``name:key=value,key=value``. Values are numeric; zero or an
    #: absent key means unlimited.
    client_quotas: Dict[str, Dict[str, float]] = field(default_factory=dict)
    #: Operator-owned physical concurrency limits for exact provider/account
    #: scopes. This is distinct from client quotas and provider entitlements.
    #: Configured by LOCUS_ACCOUNT_CAPACITY_LIMITS JSON or repeated TOML
    #: ``[[account_capacity_limits]]`` records. Records use
    #: ``{provider, account, max_concurrent_requests}``; absence means no
    #: configured account ceiling, not a verified unlimited allowance.
    account_capacity_limits: Tuple[Mapping[str, Any], ...] = ()
    #: Per-provider concurrency caps, parsed from ``LOCUS_PROVIDER_LIMITS``.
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
    #: Declarative router policy compiled with the model catalog. Empty by
    #: default so existing deployments keep their historical routing order.
    routing_policy: Mapping[str, Any] = field(default_factory=dict)
    #: ``provider_routes`` binds an inbound environment to its provider route;
    #: ``unified`` treats /v1 as a neutral frontdoor and relies on the exact
    #: model registry target plus caller authorization for provider selection.
    routing_mode: str = "provider_routes"
    #: Optional deployment contract. ``service`` keeps the listener private and
    #: requires a separately authenticated TLS ingress allowlist.
    deployment_profile: str = "local"
    external_ingress_url: str = ""
    external_ingress_authentication: str = ""
    external_ingress_public_routes: Tuple[str, ...] = ()
    #: Explicit-model routing mode. ``strict`` keeps the historical
    #: registry-only behavior: an explicitly named model must be declared
    #: in ``[[models]]``. ``provider_passthrough`` lets an explicitly named
    #: model that is NOT a declared alias and NOT in the registry bind to
    #: its selected, authorized inbound provider without a ``[[models]]``
    #: declaration. Never inferred from registry population; explicit only.
    direct_model_mode: str = "strict"
    #: The status credential. Excluded from ``repr()``/``str()`` for the same
    #: reason as :attr:`ClientCredential.secret`: the configuration object is
    #: printed in diagnostics and must not carry the credential.
    status_api_key: str = field(default="", repr=False)
    #: Bound on the historical per-client request-total dictionary. Statistics
    #: may be evicted to honour this; active admission state never is.
    max_client_history: int = 256

    # --- Batch inference (LOCUS_BATCH_*) ---
    #: Master switch. Batch inference is DISABLED by default; the /v1/batches
    #: surface and the gateway-managed executor only function when an operator
    #: explicitly enables this. There is no implicit enablement anywhere.
    batch_enabled: bool = False
    #: Default execution mode for a submission that does not declare one.
    #: ``provider_default`` resolves to the provider's declared capability
    #: (native when declared, else gateway-managed); ``native`` requires a
    #: provider-declared native batch API; ``gateway_managed`` always runs
    #: through the gateway's existing inference path under admission control.
    batch_execution_mode: str = "provider_default"
    #: Hard ceiling on the number of requests a single batch job may carry.
    batch_max_job_size: int = 1000
    #: Ceiling on the number of jobs that may be simultaneously active
    #: (pending, queued, running, or uncertain). Zero means unlimited.
    batch_max_active_jobs: int = 4
    #: Admission priority the gateway-managed executor uses per request so
    #: batch work competes for the shared bounded admission at background
    #: priority and cannot starve interactive traffic (0=primary, 2=background).
    batch_scheduling_priority: int = 2
    #: Optional operator budget in USD for submitted batch jobs. Zero means
    #: unset (unbounded). Enforced locally as a spend ceiling; billed cost is
    #: only ever booked against a real price.
    batch_budget_usd: float = 0.0
    #: Seconds to retain a terminal (completed/cancelled/failed) job before a
    #: list/operator read prunes it. Zero keeps terminal jobs indefinitely.
    batch_retention_seconds: float = 0.0
    #: Per-client batch allow/deny grants keyed by client identity. A value of
    #: ``"deny"`` rejects a client's submissions even when batch is enabled;
    #: ``"allow"`` (and an absent entry) permit it. This is a batch-specific
    #: gate layered on the shared traffic/provider/account scope checks.
    batch_client_permissions: Dict[str, str] = field(default_factory=dict)
    #: Per-provider batch allow/deny grants keyed by provider name. A ``"deny"``
    #: rejects submissions against that provider; ``"allow"``/absent permit it.
    batch_provider_permissions: Dict[str, str] = field(default_factory=dict)
    #: Operator allowlist of providers permitted to use native batch
    #: delegation. Capability (FEATURE_NATIVE_BATCH) alone never activates
    #: native traffic: ``provider_default`` resolves native only when the
    #: provider both declares it AND appears here. Empty (default) means
    #: native is never auto-selected and explicit native fails closed.
    batch_native_providers: Tuple[str, ...] = ()
    #: Total serialized payload cap in bytes for one batch job's staged
    #: requests (not only per-request). Zero/negative is invalid when
    #: batch is enabled; staging is bounded by construction.
    batch_max_total_payload_bytes: int = 16 * 1024 * 1024
    #: Seconds a staged payload is retained for restart resume before it
    #: expires and is deleted. Must be positive when batch is enabled.
    batch_staging_retention_seconds: float = 86400.0
    #: Opt-in foreground headroom reservation for native batch submission.
    #: Disabled by default; when enabled, native submission is refused
    #: unless a foreground admission slot is provably free (see
    #: gateway.batch.headroom). Background/gateway-managed work is
    #: unaffected.
    batch_foreground_headroom_enabled: bool = False
    #: Admission slots kept free for foreground traffic when headroom is
    #: enabled. Must be a positive int when headroom is enabled.
    batch_foreground_headroom_reserve: int = 1
    #: Per-provider batch profile configurations (throughput, inflight, reserves, batch limits).
    batch_provider_profiles: Dict[str, ProviderBatchProfile] = field(default_factory=dict)
    #: Native batch supervisor configuration
    batch_supervisor_max_concurrent_polls: int = 10
    batch_supervisor_base_backoff_seconds: float = 1.0
    batch_supervisor_max_backoff_seconds: float = 60.0
    batch_supervisor_scan_interval_seconds: float = 5.0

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
    adaptive_capacity_mode: str = "shadow"
    #: Physical admission authority selected for this installed generation.
    #: None preserves environment selection for explicitly constructed legacy
    #: configs; environment-built configs always snapshot a concrete value.
    capacity_authority_mode: Optional[str] = None
    max_concurrent_background: Optional[int] = None
    foreground_reserve: Optional[int] = None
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
    #: Per-model override for latency contraction ratio, parsed from
    #: LOCUS_LATENCY_RATIO_PER_MODEL as model=ratio pairs. Models absent
    #: from the map use latency_contraction_ratio. Keys are canonical
    #: model ids (as resolved by canonical_model_id); values must be > 0.
    latency_contraction_ratio_by_model: Dict[str, float] = field(default_factory=dict)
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
    #: Per-request input guard. A zero token value leaves that bound unset;
    #: mode selects whether configured bounds only warn or reject pre-dispatch.
    input_guard_mode: str = "observe"
    input_warn_tokens: int = 0
    input_hard_limit_tokens: int = 0
    #: Investigative signal threshold; it never blocks inference.
    request_cost_warn_usd: float = 0.0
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
    #: Maximum time a downstream socket write may block. Applied only while
    #: writing a response chunk, then restored before upstream work resumes.
    downstream_write_timeout: float = 30.0
    max_inbound_connections: int = 128
    # ``upstream_timeout`` is the hard lifecycle deadline. The narrower
    # deadlines preserve healthy long streams while bounding stalls.
    upstream_timeout: float = 600.0
    # Healthy long generations can be silent for >30s while the provider works.
    # Keep this above FreeInference's observed ~125s shared disconnect boundary so the
    # gateway does not preempt a healthy slow stream.
    client_timeout: float = 150.0  # compatibility alias: read-idle timeout
    connect_timeout: float = 30.0
    response_header_timeout: float = 30.0
    first_byte_timeout: float = 30.0
    read_idle_timeout: float = 150.0
    stream_overall_timeout: float = 600.0
    #: Default stream lifecycle remains long-running. The interactive
    #: profile is an explicit operator opt-in with an independent precommit
    #: no-answer deadline; transport-idle and total lifecycle limits remain
    #: separate controls.
    stream_response_profile: str = "long_running"
    interactive_max_uncommitted_seconds: float = 30.0
    interactive_default_max_output_tokens: int = 1024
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
    # Match the hard upstream lifecycle bound so healthy long generations
    # retain their full deadline. Retry count and each retry delay stay bounded
    # independently.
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
    # A single detected no-progress attempt is enough to stop the default
    # FreeInference warmup path; completed inference is not replayed.
    stub_retry_budget: int = 1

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
    log_retention_days: int = 14
    log_max_bytes: int = 0
    allow_insecure_upstream_auth: bool = False

    # --- Transport backend (LOC-R26) ---
    #: Generation-pinned transport backend: ``python`` (default), ``vector``, or ``shadow``.
    transport_backend: str = "python"
    vector_transport_socket: str = ""
    vector_transport_expected_uid: Optional[int] = None

    # --- Cache optimization & preservation (LOC-R29 / R30-006 / R32-013) ---
    #: Rollout mode: ``disabled``, ``observe`` (default), ``advisory``, or ``active``.
    cache_optimization_mode: str = "observe"
    cache_optimization_objective: str = "balanced"
    cache_preservation_enabled: bool = False
    #: Typed model-specific adaptive operating envelopes keyed by canonical target_key.
    adaptive_target_profiles: Dict[str, Any] = field(default_factory=dict)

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
        from gateway.config_env import gateway_config_from_env
        return gateway_config_from_env(cls, MAX_GATEWAY_QUEUE_WAIT_SECONDS)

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

    def _freeze(value: Any) -> Any:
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








class ConfigFileError(ValueError):
    """A structured configuration file could not be read or parsed.

    Raised for an unreadable path, invalid TOML syntax, an unknown top-level
    table or key, a value of the wrong type, or a secret field carrying a
    literal value instead of a reference. Never echoes a secret value.
    """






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
            "LOCUS_ENVIRONMENT_PROVIDERS (legacy alias: "
            "FI_GW_ENVIRONMENT_PROVIDERS) must map every configured "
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
    A serving application owns the active generation; the handler manager is
    consulted only for startup/CLI calls before serving and direct legacy
    fixtures. Module-level (attribute-based, not method-based) so test doubles
    that invoke control-plane handlers without the full class API resolve the
    same semantics.
    """
    application = getattr(
        getattr(handler, "server", None), "application", None)
    generation = getattr(application, "generation", None)
    config = getattr(generation, "config", None)
    if config is not None:
        return config
    runtime = getattr(application, "runtime", None)
    manager = (getattr(runtime, "manager", None) if runtime is not None
               else getattr(handler, "config_manager", None))
    if manager is not None:
        try:
            return manager.snapshot.config
        except Exception:
            pass  # a broken manager must not break the control plane
    return handler.config


def env_rebuild_candidate(previous_key: str) -> GatewayConfig:
    """Rebuild the configuration from the LOCUS_* environment for install.

    Mirrors :meth:`ConfigManager.reload_from_env` (the same ``from_env``
    source, validated by ``install`` at publication) with one operator-facing
    addition: an env rebuild that does NOT set LOCUS_STATUS_API_KEY would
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




# Client grants, credentials, quotas, and operator parsing rules.
from gateway.config_clients import (
    CLIENT_NAME_PATTERN, INTEGER_QUOTA_KEYS, KNOWN_PERMISSION_NAMES,
    KNOWN_QUOTA_KEYS, PERMISSION_SCOPE_PREFIXES, GATEWAY_CREDENTIAL_HEADER,
    LEGACY_GATEWAY_CREDENTIAL_HEADER,
    GATEWAY_STATUS_HEADER, LEGACY_GATEWAY_STATUS_HEADER, ClientCredential,
    _is_known_permission, _permission_token_error, _valid_client_name,
    parse_client_credentials, parse_client_permissions, parse_client_quotas,
    parse_latency_ratio_per_model, parse_provider_limits,
)

# Route topology and request-path selection are separated from the config model.
from gateway.config_routes import (
    ENVIRONMENT_SETTING_SUFFIXES, PRIMARY_ANTHROPIC_PREFIX, PRIMARY_PREFIX,
    PROVIDER_NAME_PATTERN, ROUTE_NAME_PATTERN, EnvironmentOverrideError,
    RouteContext,
    RouteResolutionError, RouteProviderConfigError, _validate_environment_config,
    environment_overrides, parse_environment_providers, parse_upstream_spec,
    provider_for_environment, resolve_environments, resolve_route,
)

# Whole-config validation owns the cross-field invariants.
from gateway.config_validation import ConfigValidationError, validate_gateway_config

# Structured file configuration is an independent parser/validation subsystem.
from gateway.config_file import (
    SECRET_REFERENCE_SCHEMES, _BOOL_FIELD_NAMES, _MODEL_SPEC_STR_KEYS,
    _coerce_config_value, _collect_validation_reasons,
    build_config_from_file, declared_model_specs, load_initial_config,
    resolve_secret_reference, validate_secret_reference,
)


# Generation publication remains available from the historical config module.
from gateway.config_generation import (
    ConfigManager, ConfigSnapshot, GenerationConflict,
)
