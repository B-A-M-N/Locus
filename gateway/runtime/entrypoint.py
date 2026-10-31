#!/usr/bin/env python3
"""
fi_gateway.py — Universal local FreeInference gateway.

This is the single enforcement point for all local AI client traffic to
FreeInference. Every physical FI request from this machine should pass
through this gateway.

Architecture:
    Claude Code ──┐
    Codex ────────┤
    OpenCode ─────┤──→ Locus (127.0.0.1:18769) ─────────→ FreeInference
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
import logging
import os
import random
import re
import select
import signal
import socket
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request
import zlib
from collections.abc import Mapping
from collections import OrderedDict, defaultdict, deque
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Iterator, List, Optional, Tuple
from urllib.parse import urlsplit

from gateway.guard import (
    GUARD_ENABLED,
    GuardUnavailableError,
    _GuardBridge,
    _RG,
    _load_runaway_guard,
    ensure_guard_available,
)
from gateway import guard as _guard_mod
_GuardConfig = getattr(_guard_mod, "_GuardConfig", None)
_NoProgressBudget = getattr(_guard_mod, "_NoProgressBudget", None)
_RetryPolicy = getattr(_guard_mod, "_RetryPolicy", None)
_Effect = getattr(_guard_mod, "_Effect", None)

from gateway.transport import (
    DownstreamClientDisconnected,
    OutcomeEvidence,
    _AccountedRawShim,
    _AccountedUpstreamReader,
    _BufferedSocketReadiness,
    _install_accounted_upstream_reader,
    _iter_bytes,
    _iter_read,
    _set_transport_timeout,
    _transport_socket,
    classify_url_error_reason,
)
from gateway.streaming import (
    StreamDiagnostics,
    StreamResponseWriter,
    _classify_terminal,
    _resolve_route_adapter,
    JSONUsageCollector,
    _extract_output_text,
    _iter_sse_events,
    _legacy_classify_terminal,
    _legacy_non_progressing,
    _parse_sse_event,
    _provider_usage,
    _sse_has_assistant_output,
    _sse_terminal_result,
    _upstream_body,
)

from gateway.retries import (
    classify_request_kind,
    classify_request_size,
    kind_to_priority,
    max_retries_for_size,
)

from gateway.lifecycle import (
    LifecycleCoordinator,
    ExecutionOutcome,
    LogicalRequest,
    RequestState,
    RetryDecision,
    retry_delay,
    retryable_failure,
)

from gateway.config import (
    ConfigFileError,
    ConfigValidationError,
    GenerationConflict,
    build_config_from_file,
    RouteProviderConfigError,
    active_generation_config,
    env_rebuild_candidate,
    route_provider,
    ClientCredential,
    ConfigManager,
    GATEWAY_CREDENTIAL_HEADER,
    GATEWAY_STATUS_HEADER,
    GatewayConfig,
    MAX_GATEWAY_QUEUE_WAIT_SECONDS,
    RouteContext,
    RouteResolutionError,
    _validate_environment_config,
    environment_overrides,
    provider_for_environment,
    resolve_environments,
    resolve_route,
    validate_gateway_config,
)

# Backward-compatible alias: this was a module-level private helper in
# fi_gateway.py before the per-route provider identity moved to
# gateway.config.
_route_provider = route_provider
from gateway.admission import (
    AdmissionCoordinator,
    AdmissionController,
    RouteCircuit,
    SharedAdmissionBudget,
)
from gateway.credentials.manager import CredentialLease, CredentialManager
from gateway.runtime.context import RequestResources
from gateway.credentials.resolution import (
    ManagedCredentialUnavailable,
    resolve_managed_credential,
    resolve_upstream_credential,
    route_account_identity,
)
# Backward-compatible alias: this was a module-level private helper in
# fi_gateway.py before credential resolution moved to gateway.credentials.
_route_account_identity = route_account_identity
from gateway.router import (
    CrossEnvironmentFallbackDenied,
    NotPermittedError,
    RoutingError,
    UnknownRequestModelError,
)
from gateway.router.execution import (
    apply_target_model,
    request_requirements,
    resolve_executable_target,
)
from gateway.providers.binding import bind_provider_adapters
from gateway.providers import (
    ProviderAdapter,
    ProviderUnavailableError,
    UnknownProviderError,
    capabilities_for,
    get,
)
from gateway.observability.logentry import (
    MAX_LOG_FIELD_LENGTH,
    RequestLogEntry,
    bounded_log_field,
    counting_body_iter,
)
# Backward-compatible aliases: these names were module-level in
# fi_gateway.py before the log record moved to gateway.observability.logentry.
_bounded_log_field = bounded_log_field
_counting_body_iter = counting_body_iter
from gateway.observability.health import (
    ProviderHealthReporter,
    seed_provider_health,
    HEALTHY,
    ROLE_CORE,
    ROLE_OPTIONAL,
    UNREADY,
    HealthService,
)

# Backward-compatible alias: this was a module-level helper in fi_gateway.py
# before readiness seeding moved to gateway.observability.health.
_seed_health_providers = seed_provider_health
from gateway.observability.views import OperationalViews
from gateway.observability.audit import OperationalAuditLog
from gateway.observability.logging import WatchedLogFile as _RuntimeWatchedLogFile
from gateway.runtime.composition import (
    rebuild_runtime_bindings,
    restart_required_changes,
)
from gateway.runtime.server import (
    BoundedThreadingHTTPServer as _RuntimeBoundedServer,
)
from gateway.runtime import coordinator as _runtime_coordinator_mod
from gateway.runtime import http as _runtime_http_mod

logger = logging.getLogger("locus")


def _log_unsupported_http_method(method: str, request_target: str) -> None:
    """Emit one bounded JSON diagnostic for a method rejected at the edge."""
    raw_method = str(method or "")[:32].upper()
    safe_method = "".join(
        char if char.isascii() and (
            char.isalnum() or char in "!#$%&'*+-.^_`|~"
        ) else "?"
        for char in raw_method
    )
    pathname = str(request_target or "").split("?", 1)[0]
    safe_route = "".join(
        char if char.isascii() and (char.isalnum() or char in "/._:-") else "?"
        for char in pathname
    )[:160]
    logger.warning("%s", json.dumps({
        "event": "unsupported_http_method",
        "method": safe_method or "UNKNOWN",
        "route": safe_route or "/",
        "status": 501,
        # Retain a human-searchable summary for existing log queries while
        # keeping the record itself valid structured JSON.
        "summary": (
            f"method={safe_method or 'UNKNOWN'} "
            f"route={safe_route or '/'} status=501"
        ),
    }, separators=(",", ":")))


# --- shared runaway/no-progress guard -------------------------------------
# Classification, fingerprinting, retry policy and the wasted-work fuse live in
# the reusable `runaway_guard` package. This gateway is a thin consumer: it owns
# transport, request lifecycle, retry execution, 503 serialization and logging,
# and delegates every "is this real work?" decision to the shared core.
#
# Resolved by path so the gateway keeps working when the package is present in
# a sibling checkout but not installed.


def _guard_budget(config: GatewayConfig):
    """Translate gateway config into the shared guard's wasted-work budget."""
    if _NoProgressBudget is None:
        return None
    return _NoProgressBudget(
        max_wasted_input_tokens=config.fuse_backstop_token_budget,
        max_no_progress_attempts=config.fuse_max_attempts,
        reset_after_seconds=config.fuse_reset_seconds,
    )


def build_controllers(
    config: GatewayConfig,
    *,
    shared_budget: SharedAdmissionBudget | None = None,
    account: str = "",
) -> Dict[str, AdmissionController]:
    """One controller per environment, each carrying that environment's own config.

    Environments share a single GatewayConfig by default, which gives them
    separate circuits, cooldowns and rate-limit state but ONE concurrency policy.
    ``FI_GW_<NAME>_<SETTING>`` overrides give an environment its own limits;
    only the variables actually set are overridden, so an environment with no
    settings behaves exactly as before.

    ``shared_budget`` opts every controller into ONE gateway-wide concurrency
    budget (SharedAdmissionBudget.from_config). When omitted — the default —
    each controller enforces its own ``max_concurrent_global`` exactly as
    before, so an unconfigured deployment is behaviourally unchanged.

    ``account`` names the upstream account identity every controller serves
    (the account family; here the environment names it). Empty means the
    controllers carry no account identity, matching the previous behaviour.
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
        controllers[name] = AdmissionController(
            environment_config,
            route=route,
            shared_budget=shared_budget,
            account=account,
        )
        print(
            f"[fi-gateway] environment={name} endpoint={route.endpoint}"
            + (f" overrides={overrides}" if overrides else ""),
            file=sys.stderr,
        )
    return controllers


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
    # Claude Code's server-side auto-mode review is an open protocol field.
    # Keep the entire request byte-for-byte intact when it is present; even a
    # well-intended schema cleanup must not mutate opaque classifier payloads.
    if "safeguards" in request:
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


# Route identity, failure classification, and rate-limit parsing moved to
# gateway.routing; re-exported so call sites and `from fi_gateway import ...`
# keep working during the decomposition.
from gateway.routing import (
    EDGE_REJECTION_MARKERS,
    build_circuit_id,
    canonical_model_id,
    classify_failure,
    endpoint_id_from_url,
    join_upstream_url,
    rate_limit_scope,
    rate_limit_scope_source,
    retry_after_from_headers,
    retry_after_seconds,
    safe_rate_limit_metadata,
    _safe_provider_identifier,
    validate_route_identities,
)





# Token accounting and cache normalization moved to gateway.usage; re-exported
# so existing call sites (AdmissionController, GatewayHandler) and the test
# surface `from fi_gateway import ...` keep working during the decomposition.
from gateway.usage import (
    CACHE_TOKEN_FIELDS,
    CacheEvidence,
    _cache_evidence,
    _cache_ratio,
    _cache_usage_anomaly,
    estimate_serialized_input_tokens,
    estimate_tokens,
)

# Client identity, authorization and outbound hygiene. The Principal is the
# single fact object for "who is calling": stable identity, credential id,
# permissions, quotas and audit metadata. The outbound header builder is
# deny-by-default, so a client can never assert gateway control-plane
# identity (notably the status credential) to an upstream.
from gateway.security import (
    AuthenticationFailed,
    ClientIdentityError,
    RequestIdentity,
    RouteProviderUnconfigured,
    AuthorizationDenied,
    Principal,
    PrincipalError,
    PrincipalResolver,
    QuotaExceeded,
    build_outbound_headers,
    credential_fingerprint,
)
from gateway.security.client_labels import (
    CLIENT_LABEL_PATTERN,
    MAX_CLIENT_LABEL_BYTES,
    _validate_client_label,
)
from gateway.security.secrets import redact_header_values, redact_stream







# ===========================================================================
# Structured log entry
# ===========================================================================

#: The log-entry fields ``endpoint``, ``model`` and ``resolved_model`` carry
#: CLIENT-SUPPLIED strings (the request path and the body's model id). A
#: single 1 MiB model id is written twice into the JSONL line, so unbounded
#: values turn one request into megabytes of disk. Values at or below this
#: length are kept verbatim; longer ones are folded to the SAME bounded
#: shape the admission controller already uses for its model-state key
#: (``gateway/admission.py``): <first 64>#<sha256 hex[:32]>. The hash (not a
#: plain truncation) keeps two different long ids from collapsing onto one
#: log key. Routing, admission keying and the upstream body still see the
#: ORIGINAL value -- this bound applies to the log record only.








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


def _startup_build_identity() -> Tuple[str, str]:
    """Return the deployed commit and deterministic source-tree identity."""
    import subprocess

    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    commit = os.environ.get("FI_GW_BUILD_COMMIT", "").strip()
    if not commit:
        try:
            commit = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=root,
                check=True, capture_output=True, text=True, timeout=2,
            ).stdout.strip()
        except Exception:
            commit = "unknown"
    digest = hashlib.sha256()
    source_paths = [os.path.join(root, "fi_gateway.py")]
    gateway_root = os.path.join(root, "gateway")
    for current, _dirs, files in os.walk(gateway_root):
        for filename in files:
            if filename.endswith(".py"):
                source_paths.append(os.path.join(current, filename))
    for path in sorted(source_paths):
        relative = os.path.relpath(path, root).replace(os.sep, "/")
        try:
            with open(path, "rb") as source_file:
                content = source_file.read()
        except OSError:
            content = b"<unreadable>"
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(content)
        digest.update(b"\0")
    return commit, digest.hexdigest()


def _dependency_revision() -> str:
    """Best-effort pinned guard dependency revision (no credentials)."""
    try:
        from importlib.metadata import version as _dist_version
        for _name in ("runaway-guard", "runaway_guard"):
            try:
                return str(_dist_version(_name))
            except Exception:
                continue
    except Exception:
        pass
    try:
        import runaway_guard as _rg  # type: ignore
        ver = str(getattr(_rg, "__version__", "") or "").strip()
        if ver:
            return ver
    except Exception:
        pass
    return "unavailable"


def _build_deployment_receipt(
    *,
    commit: str,
    code_identity: str,
    config_fingerprint: str,
    release_id: str = "",
    guard_source: str = "",
    guard_digest: "str | None" = None,
) -> Dict[str, Any]:
    """Immutable startup receipt pinning the running artifact."""
    rid = (release_id or os.environ.get("FI_GW_RELEASE_ID", "") or "").strip()
    if not rid:
        rid = (commit or "")[:12] if commit and commit != "unknown" else "unknown"
    return {
        "deployed_commit": commit,
        "release_id": rid,
        "code_identity": code_identity,
        "config_fingerprint": config_fingerprint,
        "dependency_revision": _dependency_revision(),
        "guard_source": guard_source,
        "guard_digest": guard_digest,
        "pid": os.getpid(),
        "startup_time": time.time(),
    }


    # Any remaining bytes are incomplete framing and are intentionally dropped.



# ===========================================================================
# Gateway handler
# ===========================================================================
















# Ownership moved: BoundedThreadingHTTPServer lives in
# gateway.runtime.server; WatchedLogFile lives in
# gateway.observability.logging. Backward-compatible names are kept here so
# `from fi_gateway import ...` keeps working during the migration.
BoundedThreadingHTTPServer = _RuntimeBoundedServer
WatchedLogFile = _RuntimeWatchedLogFile


class GatewayHandler(AdmissionCoordinator, LifecycleCoordinator,
                   StreamResponseWriter, RequestIdentity,
                   ProviderHealthReporter, BaseHTTPRequestHandler):
    """HTTP handler for Locus."""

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
    log_degraded = False
    log_failure_reported = False
    #: Resolver that turns a validated credential -- or a cooperative label --
    #: into a Principal carrying permissions, quotas and audit metadata.
    #: Rebound by main() from the effective configuration. The default grants
    #: traffic access with no quotas, which preserves the pre-Principal
    #: behaviour for an unconfigured deployment.
    principal_resolver: PrincipalResolver = PrincipalResolver()
    #: OPT-IN managed upstream credentials. When None (the default), the
    #: gateway resolves upstream keys from environment variables exactly as
    #: before (resolve_upstream_credential). When set, the ACTIVE credential
    #: record for the route's EXACT (provider, account) is selected, bracketed
    #: with acquire()/release(), and its real secret forwarded upstream.
    credential_manager: Optional[CredentialManager] = None
    #: OPT-IN model router (gateway.router.Router). When None (the default),
    #: model resolution is unchanged. When set, a request naming a model must
    #: resolve through it or FAIL LOUDLY — the live path never silently
    #: substitutes a different model (conservative fallback stays opt-in).
    model_router: Optional[object] = None
    #: Authoritative runtime (gateway.runtime.composition.Runtime) attached
    #: by main() / reload publication. When None (tests, pre-runtime
    #: wiring), reload paths adopt the current handler bindings once and
    #: then use the single publication API.
    runtime: Optional[object] = None
    #: Enforced-budget accounting service of the active generation (or None
    #: when accounting is not enabled). Mirrored by the publish boundary;
    #: the live forwarding path does not consult it yet (Wave E).
    accounting_service: Optional[object] = None
    #: Dispatched-but-unsettled attempt IDs carried by the active
    #: generation for crash-recovery reconciliation.
    uncertain_attempts: tuple = ()
    #: OPT-IN provider adapter (gateway.providers.ProviderAdapter). When None
    #: (the default), the outbound auth scheme is the historical Bearer and
    #: behaviour is byte-for-byte unchanged. When set, the ADAPTER owns the
    #: outbound credential scheme: build_outbound_headers receives
    #: ``adapter.capabilities().auth_scheme.value`` ("bearer" | "x-api-key" |
    #: "none"), so a provider expecting X-Api-Key gets its credential there
    #: and a local engine gets no credential header at all. Only the SCHEME
    #: crosses the boundary — header hygiene stays in build_outbound_headers
    #: (deny-by-default), so pass-through mode (no managed key -> the client
    #: credential IS the upstream credential) is preserved exactly.
    provider_adapter: Optional[ProviderAdapter] = None

    #: OPT-IN adapter-owned stream terminal detection. When False (the
    #: default) the legacy ``_sse_terminal_result`` classifies terminal SSE
    #: frames exactly as before. When True AND a provider_adapter with a
    #: ``terminal_result`` method is configured, the terminal DECISION is
    #: delegated to the adapter while the gateway keeps iterating raw bytes
    #: (the runaway-guard stub-suppression path needs the raw frame).
    adapter_terminal_detection: bool = False

    #: OPT-IN per-environment provider adapters, keyed by route environment.
    #: Built ONCE at startup by _bind_provider_adapter_from_env from
    #: FI_GW_ENVIRONMENT_PROVIDERS: every environment whose bound provider is
    #: a REGISTERED provider name maps to the shared registry adapter
    #: instance. Environments with an unregistered provider (and deployments
    #: with no binding table) have no entry and fall through to the global
    #: ``provider_adapter`` (or legacy behaviour). Read per request ONLY via
    #: ``_route_adapter()`` — never mutated on the request path, so
    #: concurrent requests to different environments cannot flip each
    #: other's adapter.
    environment_adapters: Optional[Dict[str, ProviderAdapter]] = None

    #: Lifecycle v2 (resolved once in main()): UNCERTAIN-instead-of-replay
    #: is the DEFAULT -- the physical-attempt loop drives a
    #: gateway.lifecycle.LogicalRequest (one per logical request,
    #: begin_attempt() per physical attempt, mark_transport_unknown()
    #: when the upstream outcome is unobservable, evaluate_retry() for
    #: every retry decision, commit_output() when client-visible output
    #: is committed). Set FI_GW_LEGACY_UNKNOWN_RETRY=1 (or an explicit
    #: FI_GW_LIFECYCLE_V2=false) for the legacy UNKNOWN-retry contract,
    #: with the documented double-execution risk. The FI stub retry
    #: budget (config.stub_retry_budget) stays gateway-side:
    #: lifecycle.py does not model it.
    lifecycle_v2: bool = True

    #: Installed gateway.runtime.Runtime (Wave 1+: set by composition-aware
    #: startup). When None the handler uses legacy class attributes.
    runtime = None
    #: Immutable deployment receipt pinned at startup (Gate 1). Never
    #: mutated per request. No credentials: commit, release ID, config
    #: fingerprint, dependency revision, PID, startup time.
    deployment_receipt: Optional[Dict[str, Any]] = None
    #: Route-provider lookup owned by gateway.config; indirection point so
    #: gateway.runtime.coordinator can resolve the plan without importing
    #: fi_gateway as an implementation dependency.
    _route_provider_fn = staticmethod(_route_provider)
    #: OPT-IN operational views (gateway.observability.views.OperationalViews).
    #: When None (the default) nothing is recorded and the status payload has
    #: no ``operational_views`` key. When set, the live path feeds it:
    #: record_provider_result on upstream success/failure, set_route_capacity
    #: from the admission controller status, record_client_request per
    #: completed request, record_stream_opened/closed around each stream, and
    #: record_error on failures. No cost is recorded (the gateway has no cost
    #: data source) and no credential status is invented.
    operational_views: Optional[object] = None
    #: OPT-IN distinct liveness/readiness (gateway.observability.health.
    #: HealthService). When None (the default) the new /__fi_gateway_liveness
    #: and /__fi_gateway_readiness endpoints report structural defaults and
    #: the plain-text health endpoint is exactly as before.
    health_service: Optional[object] = None
    #: OPT-IN configuration generation management (gateway.config.ConfigManager
    #: + SIGHUP + POST admin reload). When None (the default) the startup
    #: config stays the only generation and nothing changes. When set, every
    #: request takes ONE snapshot at acceptance and is served entirely under
    #: that generation; an authenticated reload installs a new generation
    #: atomically; an invalid candidate leaves the previous one active.
    config_manager: Optional[object] = None
    #: OPT-IN audit log for configuration changes (B5); None until the
    #: FI_GW_CONFIG_RELOAD opt-in wires it in main().
    operational_audit_log: Optional[object] = None

    @classmethod
    def _report_log_failure(cls, exc: Exception):
        cls.log_degraded = True
        if not cls.log_failure_reported:
            print(
                f"[fi-gateway] telemetry logging degraded ({type(exc).__name__})",
                file=sys.stderr,
            )
            cls.log_failure_reported = True

    protocol_version = "HTTP/1.1"

    def handle_one_request(self):
        """Apply one aggregate deadline to the request line and all headers."""
        timed_out = threading.Event()

        def interrupt_header_read():
            timed_out.set()
            try:
                self.connection.shutdown(socket.SHUT_RD)
            except OSError:
                pass

        deadline = max(0.1, float(self.config.request_header_timeout))
        timer = threading.Timer(deadline, interrupt_header_read)
        timer.daemon = True
        timer.start()
        request_method = None
        # Safe defaults so stdlib send_error -> send_response -> log_request
        # can never raise AttributeError before parse_request() has run (the
        # 414 branch below relies on the same invariant).
        self.requestline = ""
        self.request_version = ""
        self.command = ""
        try:
            self.raw_requestline = self.rfile.readline(65537)
            if len(self.raw_requestline) > 65536:
                self.requestline = ""
                self.request_version = ""
                self.command = ""
                self.send_error(414)
                return
            if not self.raw_requestline:
                self.close_connection = True
                if timed_out.is_set():
                    try:
                        self.send_error(408, "request header deadline exceeded")
                    except OSError:
                        pass
                return
            if not self.parse_request():
                return
            if timed_out.is_set():
                self.close_connection = True
                self.send_error(408, "request header deadline exceeded")
                return
            method_name = "do_" + self.command
            if not hasattr(self, method_name):
                # Unsupported methods are rejected before their do_* handler
                # could enforce the origin-form boundary. Keep that boundary
                # authoritative for every HTTP method.
                if not self._is_origin_form_target():
                    self._send_invalid_target()
                    return
                _log_unsupported_http_method(self.command, self.path)
                self._send_unsupported_method()
                return
            request_method = getattr(self, method_name)
        except TimeoutError as exc:
            self.close_connection = True
            if timed_out.is_set():
                try:
                    self.send_error(408, "request header deadline exceeded")
                except OSError:
                    pass
            else:
                # The socket read timed out before the aggregate timer fired:
                # the header deadline still expired, so answer 408 rather
                # than only logging and closing silently.
                self.send_error(408, "request header deadline exceeded")
            return
        finally:
            timer.cancel()
        if timed_out.is_set():
            self.close_connection = True
            try:
                self.send_error(408, "request header deadline exceeded")
            except OSError:
                pass
            return
        try:
            request_method()
            self.wfile.flush()
        except TimeoutError as exc:
            self.log_error("Request timed out: %r", exc)
            self.close_connection = True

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

    def _active_config(self) -> GatewayConfig:
        """The ACTIVE configuration generation.

        Control-plane handlers are fresh instances that never pass through
        _proxy()'s per-request generation pinning, so their ``self.config``
        would resolve to the STARTUP class attribute even after a reload.
        This accessor follows the ConfigManager's current snapshot when the
        reload opt-in is configured, and falls back to ``self.config``
        otherwise (opt-in off -> byte-for-byte the previous behaviour).
        NEVER call this inside _proxy()'s data path: an in-flight request
        must stay pinned to the generation it was accepted under.
        """
        return active_generation_config(self)

    def do_GET(self):
        if not self._is_origin_form_target():
            self._send_invalid_target()
            return
        path = self.path.split("?", 1)[0]
        if path == "/__fi_gateway_status":
            self._handle_status()
        elif path == "/__fi_gateway_health":
            self._handle_health()
        elif path == "/__fi_gateway_liveness":
            self._handle_liveness()
        elif path == "/__fi_gateway_readiness":
            self._handle_readiness()
        elif path == "/muse-code/models":
            self._handle_muse_catalog()
        elif self._is_proxy_path(path):
            self._proxy(method="GET")
        else:
            self.send_error(404, "not found")

    def do_POST(self):
        if not self._is_origin_form_target():
            self._send_invalid_target()
            return
        path = self.path.split("?", 1)[0]
        if path == "/responses":
            # Muse's endpoint transport uses the origin path for Responses,
            # while this gateway's public OpenAI-compatible surface is /v1.
            # Canonicalize at the edge so every existing auth, model routing,
            # session, accounting, and receipt stage remains shared.
            query = self.path[len(path):]
            self.path = "/v1/responses" + query
            self._proxy(method="POST")
        elif self._is_proxy_path(path):
            self._proxy(method="POST")
        elif path == "/__fi_gateway_reload":
            self._handle_reload()
        else:
            self.send_error(404, "not found")

    def _handle_muse_catalog(self):
        """Serve Muse's origin-root catalog from the executable model registry.

        The request uses the normal request coordinator for authentication,
        environment selection, provider/account authorization, and rate limits.
        A model appears only when the same router can currently resolve it for
        this principal and environment. Muse-specific metadata is copied only
        from the registered model's verified capability metadata; context
        limits are also taken from the registry's capability record.
        """
        from gateway.runtime.coordinator import RequestCoordinator

        coordinator = RequestCoordinator(self)
        generation = coordinator.prepare_request()
        # The catalog is deliberately at the origin root, outside /v1. Route
        # resolution treats unknown first path segments as environment names,
        # so bind this local compatibility surface to the primary /v1 route
        # while the coordinator resolves authentication and authorization.
        original_path = self.path
        self.path = "/v1/models"
        try:
            plan = coordinator.resolve_plan(generation)
        finally:
            self.path = original_path
        if isinstance(plan, tuple):
            if plan[0] == "route_error":
                self._send_route_error()
            else:
                _, status, code, message = plan
                self._send_client_error(status, code, message)
            return

        router = getattr(generation, "model_router", None)
        if router is None:
            self._send_client_error(
                503, "gateway_model_catalog_unavailable",
                "Muse model discovery requires a configured model registry.",
            )
            return

        permissions = plan.principal.permissions
        scoped = any(
            token.startswith(("provider:", "account:", "model:"))
            for token in permissions
        )
        if not scoped:
            permissions = None

        from gateway.router.errors import RoutingError
        from gateway.security.auth import PrincipalError

        data = []
        for spec in router.catalog():
            try:
                decision = router.resolve(spec.model_id, permissions=permissions)
            except (RoutingError, PrincipalError):
                # Unknown/unhealthy/not-permitted entries are not visible.
                continue
            target = decision.target
            if target.environment and target.environment != plan.route.environment:
                continue
            try:
                self._authorize_model(plan.principal, "", spec.model_id, "GET")
            except PrincipalError:
                continue

            registered = spec.capabilities.metadata
            muse = registered.get("muse-code", {})
            muse = dict(muse) if isinstance(muse, Mapping) else {}
            if muse.get("is_hidden", registered.get("is_hidden", False)):
                continue
            if "release_date" not in muse and isinstance(registered.get("release_date"), str):
                muse["release_date"] = registered["release_date"]
            limits = muse.get("limit", {})
            limits = dict(limits) if isinstance(limits, Mapping) else {}
            if spec.capabilities.context_window is not None:
                limits.setdefault("context", spec.capabilities.context_window)
            for key in ("output", "max_output_tokens", "output_limit"):
                value = registered.get(key)
                if isinstance(value, int) and not isinstance(value, bool) and value > 0:
                    limits.setdefault("output", value)
            if limits:
                muse["limit"] = limits
            muse["is_hidden"] = False
            data.append({
                "id": spec.model_id,
                "object": "model",
                "metadata": {"muse-code": muse},
            })

        body = json.dumps(
            {"object": "list", "data": data}, separators=(",", ":")
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _is_origin_form_target(self) -> bool:
        """Reject absolute-form and authority-form request targets.

        ``self.path`` correctly rejects absolute-form targets (e.g.
        ``http://evil.invalid/x``), which do not start with "/" at all. It
        CANNOT reject authority-form targets: CPython's stdlib
        ``BaseHTTPRequestHandler.parse_request`` normalizes a leading ``//``
        to a single ``/`` BEFORE the handler runs (gh-87389), so a
        protocol-relative target such as ``//evil.invalid/x`` reaches this
        method already rewritten to ``/evil.invalid/x``. The raw request
        line is therefore inspected instead: it still carries the original
        target. A leading ``//`` (authority-form) or a scheme separator
        ``://`` (absolute-form) is rejected; a ``//`` that appears only
        mid-path (e.g. ``/v1/models//x``) is not a target-form violation
        and is accepted. An ``OPTIONS *`` target is also accepted.
        """
        if not self.path.startswith("/") or self.path.startswith("//"):
            return False
        # Defensive: requestline has the form "METHOD TARGET HTTP/x.y"; a
        # missing or odd request line falls back to the self.path check.
        parts = getattr(self, "requestline", "").split()
        if len(parts) >= 2:
            raw_target = parts[1]
            if raw_target.startswith("//") or "://" in raw_target:
                return False
        return True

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

    def _send_unsupported_method(self) -> None:
        """Reject an unsupported method without reflecting request data.

        Close the connection because the body, if any, is intentionally left
        unread. This prevents those bytes from being parsed as another request.
        """
        body = json.dumps({
            "error": {
                "type": "invalid_request_error",
                "code": "unsupported_http_method",
                "error_code": "unsupported_http_method",
                "message": "This HTTP method is not supported by the gateway.",
            }
        }, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        try:
            self.send_response(501)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except (OSError, TimeoutError):
            # The peer may have closed while the local rejection was sent.
            pass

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
            # Jev uses a typed, non-v1 Decisions endpoint. Keep this exact
            # shape behind the same configured-environment routing checks as
            # the versioned provider surfaces; resolve_route() strips the
            # environment prefix and binds its adapter and credential.
            if segments[1:] == ["api", "alpha", "decisions"]:
                return True
        return False

    def _handle_status(self):
        """Diagnostics for every environment, not only the primary one.

        The primary environment's fields stay at the top level so existing
        consumers keep working; ``environments`` adds the per-environment view,
        so a staging 429, degraded streak, or open circuit is diagnosable
        without changing production's numbers.
        """
        # Detailed status (per-client activity, quotas, deployment
        # metadata, per-environment diagnostics) ALWAYS requires the
        # status credential, regardless of the ordinary client-identity
        # mode: loopback binding is not authentication. Trivial
        # liveness/readiness probes stay open on their own endpoints
        # (/__fi_gateway_health, /__fi_gateway_liveness,
        # /__fi_gateway_readiness).
        if not self._authorize_control_endpoint():
            self._send_client_error(401, "gateway_authentication_required",
                                    "A valid status credential is required.")
            return
        status = dict(self.admission_controller.get_status())
        active_config = self._active_config()
        # The dashboard needs an editable view of operational settings. Keep
        # this an explicit allowlist so credentials and internal paths never
        # enter the public status document.
        setting_names = (
            "max_concurrent_global", "max_concurrent_per_client",
            "max_concurrent_per_credential",
            "max_concurrent_per_model", "model_max_concurrent",
            "max_queue_wait_seconds", "circuit_breaker_threshold",
            "max_retries_small", "max_retries_medium",
            "max_retries_large", "max_retries_very_large",
            "provider_limits",
        )
        status["settings"] = {
            name: (dict(getattr(active_config, name))
                   if name == "provider_limits" else getattr(active_config, name))
            for name in setting_names
        }
        status["provider_ids"] = sorted({
            str(getattr(controller, "shared_provider_id",
                        getattr(controller, "_provider_id", "")))
            for controller in (self.admission_controllers or {}).values()
            if getattr(controller, "shared_provider_id",
                       getattr(controller, "_provider_id", ""))
        })
        status["generation"] = getattr(active_config, "generation", 0)
        status["telemetry_logging_degraded"] = bool(self.log_degraded)
        try:
            _receipt = dict(
                getattr(self, "deployment_receipt", None)
                or getattr(type(self), "deployment_receipt", None)
                or {})
        except Exception:
            _receipt = {}
        if _receipt:
            status["deployment"] = _receipt
        environments: Dict[str, Any] = {}
        for name, controller in (self.admission_controllers or {}).items():
            try:
                environments[name] = controller.get_status()
            except Exception:
                continue
        if not environments:
            environments[status.get("environment", "primary")] = status
        status["environments"] = environments
        # OPT-IN operational views: an ADDITIONAL sub-object behind the SAME
        # auth gate (or absent entirely when the views are unconfigured).
        views = getattr(self, "operational_views", None)
        if views is not None:
            try:
                status["operational_views"] = views.snapshot()
            except Exception:
                status["operational_views"] = {"error": "views_unavailable"}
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

    def _authorize_control_endpoint(self) -> bool:
        """The status credential gate, shared by the new control endpoints.

        UNCONDITIONALLY authenticated (unlike _handle_status, which gates only
        when some environment is in authenticated identity mode): a mutating
        or diagnostic control endpoint must never be answerable without the
        credential, whatever the identity mode.
        """
        presented = self.headers.get(GATEWAY_STATUS_HEADER, "")
        status_secret = active_generation_config(self).status_api_key
        return bool(
            presented and status_secret
            and hmac.compare_digest(presented, status_secret)
        )

    def _handle_liveness(self):
        """Distinct PROCESS-liveness probe (OPT-IN health service).

        Plain-text "ok"/"unready" so probe scripts stay trivial; a dead
        upstream says nothing about process liveness.
        """
        health = getattr(self, "health_service", None)
        payload = health.liveness() if health is not None else {
            "status": "healthy", "process_alive": True}
        body = str(payload.get("status", "healthy")).encode("ascii")
        self.send_response(200 if payload.get("process_alive", True) else 503)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _handle_readiness(self):
        """Distinct SERVING-readiness probe (OPT-IN health service).

        Per-provider-degradable: one failed OPTIONAL provider degrades only
        its route; the gateway is unready only when no CORE provider is
        usable. Unconfigured, reports structurally-derived defaults from the
        live admission controllers without inventing provider health.
        """
        health = getattr(self, "health_service", None)
        if health is not None:
            payload = health.readiness()
        else:
            payload = {"status": "unknown", "ready": False,
                       "core_usable": [], "degraded_providers": []}
        # P1-8: durable credential-health state is part of readiness
        # (see gateway.observability.health.credential_health_readiness
        # for the contract). When durability is opted in and degraded,
        # the gateway is not ready: required exclusions may be unknown.
        from gateway.observability.health import (
            credential_health_readiness)
        _chr = credential_health_readiness()
        payload["credential_health_persistence"] = _chr["section"]
        if _chr["blocks_ready"]:
            payload["ready"] = False
            payload["status"] = "unready"
            payload.setdefault("degraded_reasons", []).append(
                "credential_health_persistence_degraded")
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(200 if payload.get("ready") else 503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _handle_reload(self):
        """Authenticated administrative config reload (OPT-IN config_manager).

        UNCONDITIONALLY requires the status credential — unlike _handle_status,
        which only gates in authenticated identity mode: a mutating control
        action must never be answerable without the credential. The candidate
        is validated COMPLETELY by ConfigManager.install before publication:
        on failure the previous valid generation stays active and unchanged.
        Body: {"config": {...GatewayConfig kwargs...}, "expected_generation":
        N} (both optional; absent config -> rebuild from the current
        FI_GW_* environment; absent expected_generation -> no precondition).
        A body that changes socket binding or worker topology (bind, port,
        max_inbound_connections, request_header_timeout, log_file) is
        rejected: those settings require a restart. Provider bindings,
        client permissions, routing policy and admission limits are rebuilt
        into new runtime objects and published atomically; in-flight
        requests keep their pinned generation and drain on the old objects.
        """
        config_manager = getattr(self, "config_manager", None)
        if config_manager is None:
            self._send_client_error(
                404, "config_reload_unavailable",
                "configuration reload is not enabled on this gateway",
            )
            return
        presented = self.headers.get(GATEWAY_STATUS_HEADER, "")
        status_secret = active_generation_config(self).status_api_key
        if not (
            presented and status_secret
            and hmac.compare_digest(presented, status_secret)
        ):
            self._send_client_error(
                401, "invalid_status_key",
                "a valid X-FI-Gateway-Status-Key is required for reload",
            )
            return
        # Control-plane body discipline lives in gateway/: bounded
        # read with ceiling + deadline, then typed envelope validation.
        # No direct rfile access here -- oversized, truncated, malformed,
        # contradictory, or stalled bodies are rejected before any
        # installation is attempted, leaving the active generation
        # unchanged.
        try:
            raw = _runtime_http_mod.read_control_body(self)
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        try:
            candidate_kwargs, expected_generation = (
                _runtime_http_mod.parse_reload_envelope(raw)
            )
        except _runtime_http_mod.ControlBodyError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        previous_generation = config_manager.generation
        try:
            if candidate_kwargs:
                # Compose on the ACTIVE generation: a body reload must layer
                # onto the currently installed config, never onto the stale
                # startup one (consecutive reloads would otherwise revert
                # each other).
                candidate = replace(active_generation_config(self), **{
                    k: v for k, v in candidate_kwargs.items()
                    if k != "generation"
                })
                candidate.generation = 0
            else:
                # Env rebuild. The credential that authorised THIS reload is
                # the one active at this moment; _env_rebuild_candidate
                # carries it over when the environment does not mention
                # FI_GW_STATUS_API_KEY (an empty key would fail closed and
                # lock the operator out of the control plane).
                candidate = env_rebuild_candidate(status_secret)
            # Restart-required settings are rejected before anything is
            # built or installed: changing them needs a new listener.
            restart_blocked = restart_required_changes(
                active_generation_config(self), candidate)
            if restart_blocked:
                self._send_client_error(
                    400, "restart_required",
                    "reload changes restart-required settings "
                    f"({', '.join(sorted(restart_blocked))}); restart the "
                    f"gateway; generation {previous_generation} remains active",
                )
                return
            # Prepare the complete executable generation BEFORE publication:
            # an invalid adapter, provider or policy binding rejects the
            # reload here, with the previous generation fully active. The
            # runtime is the single publication authority: preparation and
            # installation share one lock, so the manager and the runtime
            # can never publish independently (no mixed generations).
            handler_cls = type(self)
            runtime = getattr(handler_cls, "runtime", None)
            if runtime is None or getattr(runtime, "manager", None) is not config_manager:
                # Handler wired without the composition root (legacy
                # fixtures, pre-runtime startup): adopt the current
                # bindings once, then use the same publication API.
                from gateway.runtime.composition import (
                    adopt_handler_runtime)
                runtime = adopt_handler_runtime(
                    handler_cls, config_manager,
                    getattr(handler_cls, "operational_audit_log", None))
                handler_cls.runtime = runtime
            prepared = runtime.prepare_generation(
                candidate, source="admin-reload")
            installed = runtime.install_generation(
                prepared, expected=expected_generation)
            new_generation = installed.generation
        except GenerationConflict as exc:
            self._send_client_error(409, exc.code, str(exc))
            return
        except Exception as exc:
            # ConfigValidationError (or any candidate-construction failure):
            # the PREVIOUS generation stays active and unchanged.
            self._send_client_error(
                400, "config_reload_rejected",
                f"configuration rejected; generation {previous_generation} "
                f"remains active ({exc})",
            )
            return
        # Publish the installed generation through the single boundary.
        # In-flight requests pinned the previous generation (config snapshot
        # plus instance-level binding references) and drain on the old
        # objects.
        from gateway.runtime.composition import publish_runtime_to_handler
        publish_runtime_to_handler(runtime, handler_cls)
        audit_log = getattr(self, "operational_audit_log", None)
        if audit_log is not None:
            try:
                audit_log.record_configuration_change(
                    actor="admin-reload",
                    target="gateway.config",
                    detail={
                        "previous_generation": previous_generation,
                        "new_generation": new_generation,
                        "source": installed.source,
                    },
                )
            except Exception:
                pass
        # The publish boundary above already moved every handler attribute
        # (including config) to the newly active generation, so the control
        # plane can never observe a stale startup config. In-flight requests
        # are unaffected: they pinned their generation per request in
        # _proxy() as an INSTANCE attribute, which shadows this class
        # attribute for the duration of that request.
        body = json.dumps({
            "ok": True,
            "generation": new_generation,
            "previous_generation": previous_generation,
        }).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    # ---- proxy logic ----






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
        """Delegates to gateway.lifecycle.retry_delay (single policy owner)."""
        return retry_delay(self.config, attempt, retry_after)


    @staticmethod
    def _retryable_failure(status: int, category: str) -> bool:
        """Delegates to gateway.lifecycle.retryable_failure (single policy owner)."""
        return retryable_failure(status, category)



    def _new_guard_bridge(self, logical_request_id: str):
        """One bridge per logical request: retries share logical-turn state."""
        bridge = _make_guard_bridge(logical_request_id)
        self.guard_bridge = bridge
        return bridge

    # ---- lifecycle v2 (OPT-IN via FI_GW_LIFECYCLE_V2) -----------------------





    def _proxy(self, method: str):
        # Stages 1-2 run through the request coordinator: pin one runtime
        # generation at acceptance, then resolve the inbound route and
        # authenticate/authorize before any body bytes are read. The stage
        # contract mirrors the inline code it replaces (same calls, same
        # order, same error mapping); only the orchestration site moved.
        from gateway.runtime.coordinator import RequestCoordinator
        _coordinator = RequestCoordinator(self)
        _generation = _coordinator.prepare_request()
        _resolved = _coordinator.resolve_plan(_generation)
        if isinstance(_resolved, tuple):
            if _resolved[0] == "route_error":
                self._send_route_error()
                return
            _, _status, _code, _message = _resolved
            self._send_client_error(_status, _code, _message)
            return
        _plan = _resolved
        route = _plan.route
        route_provider = _plan.route_provider
        principal = _plan.principal
        # The stable identity string used for admission, fairness and logs.
        client = principal.name
        # The upstream credential is resolved and acquired AFTER validation
        # and admission (see below): acquiring here leaked the in-flight
        # reference on every early return (invalid body, denied model,
        # routing failure, admission rejection) before the settling
        # cleanup ran.
        # Bodyless requests (notably GET /v1/models) do not require or expect
        # Content-Length. Only body-bearing methods go through _read_body().
        body = b"" if method in {"GET", "HEAD", "DELETE"} else self._read_body()
        if body is None:
            return
        request_has_safeguards = False
        if body:
            try:
                request_payload = json.loads(body)
                request_has_safeguards = (
                    isinstance(request_payload, dict)
                    and "safeguards" in request_payload
                )
            except (json.JSONDecodeError, UnicodeDecodeError):
                pass
        body, sanitized_patterns = sanitize_unsupported_schema_patterns(body)
        session_id = _safe_provider_identifier(
            self.headers.get("X-FI-Local-Session", "")
            or self.headers.get("X-Session-Id", ""),
            128,
        )
        raw_model = self._extract_model(body)
        route_model = canonical_model_id(raw_model)
        # Model scope, executable routing, and target binding run through
        # the coordinator: a denied or unroutable request fails here,
        # before admission, without consuming a queue slot or contacting
        # the upstream. The bound plan carries the validated target every
        # downstream stage reads from.
        _bound = _coordinator.bind_executable_plan(
            _plan, body, raw_model, route_model, method)
        if _bound[0] != "ok":
            _, _status, _code, _message = _bound
            self._send_client_error(_status, _code, _message)
            return
        _, _plan, body, route_model, route_model_resolved = _bound
        # Bridge for the downstream readers below (credential selection,
        # destination, logging): they consume the bound target until the
        # execution stages own them.
        self._executable_target = _plan.target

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
            client=client,
        )
        size_bucket = classify_request_size(est_tokens, self.config)
        priority = self._request_priority(body, client)
        request_kind = {0: "primary", 1: "unknown", 2: "classifier"}.get(
            priority, "unknown"
        )

        # One authoritative internal logical-request ID: the plan already
        # carries it (generated once at accept time), so logs, coordinator
        # state, dispatch markers, physical attempt IDs and telemetry all
        # share it. The inbound client header stays separate correlation
        # in incoming_request_id. Generating a second ID here used to
        # split headers-phase and terminal observations across two IDs.
        request_id = _plan.logical_request_id
        self._gateway_request_id = request_id
        logical_monotonic_started = time.monotonic()
        log_entry = RequestLogEntry(
            request_id=request_id,
            logical_request_id=request_id,
            incoming_request_id=incoming_request_id,
            monotonic_started=logical_monotonic_started,
            timestamp_started=time.time(),
            client=client,
            credential_id=principal.credential_id,
            client_identity_mode=principal.identity_mode,
            session_id=session_id,
            runtime_generation=int(
                getattr(_plan.generation, "generation", 0) or 0),
            build_commit=str(getattr(self, "build_commit", "") or ""),
            code_identity=str(getattr(self, "code_identity", "") or ""),
            endpoint=_bounded_log_field(self.path.split("?", 1)[0]),
            model=_bounded_log_field(raw_model),
            resolved_model=_bounded_log_field(route_model_resolved),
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

        # Retrying the same large body after an upstream timeout or 5xx must
        # not make the gateway repeat the expensive dispatch. The controller
        # shares this bounded cooldown across caller identities so changing a
        # client label cannot bypass it.
        duplicate_retry_after = self._ctl().large_request_retry_after(
            client, log_entry.request_fingerprint)
        if duplicate_retry_after > 0:
            message = (
                "an identical large request recently failed upstream; "
                "retry after the advertised cooldown or revise the request"
            )
            log_entry.http_status = 503
            log_entry.downstream_status = 503
            log_entry.gateway_error_code = "GATEWAY_REPEAT_FAILURE_BACKOFF"
            log_entry.failure_category = "gateway_capacity"
            log_entry.final_gateway_outcome = "repeat_failure_backoff"
            log_entry.admission_state = "rejected"
            log_entry.downstream_outcome = "rejected"
            log_entry.error = message
            log_entry.retry_admission_reason = "repeated_large_request_failure"
            response_body = json.dumps({
                "error": message,
                "error_code": "GATEWAY_REPEAT_FAILURE_BACKOFF",
                "gateway_error_code": "GATEWAY_REPEAT_FAILURE_BACKOFF",
                "model": route_model,
                "request_fingerprint": log_entry.request_fingerprint,
                "retry_after_seconds": duplicate_retry_after,
            }).encode("utf-8")
            try:
                self.send_response(503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", str(duplicate_retry_after))
                for key, value in self._gateway_response_headers(route_model, 1).items():
                    self.send_header(key, value)
                self.send_header("Connection", "close")
                self.send_header("Content-Length", str(len(response_body)))
                self.end_headers()
                self.wfile.write(response_body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                log_entry.cancellation_cause = "client_disconnected"
                log_entry.downstream_outcome = "disconnected"
            finally:
                self.close_connection = True
                self._complete_request_log(log_entry)
            return

        # Admission runs through the coordinator: the controller ticket
        # is acquired here (after routing, before any credential is held)
        # and a denial arrives as a typed rejection with the exact legacy
        # status/code/message mapping. Response serialization below reads
        # the rejection fields; only the call site moved.
        admission_result: Dict[str, Any] = {}
        admission_budget = self._effective_queue_wait_seconds()
        _credential_identity, _credential_selection = (
            _coordinator.select_credential_for_admission(_plan))
        _admission = _coordinator.acquire_admission(
            _plan,
            client=client,
            priority=priority,
            route_model=route_model,
            timeout_s=admission_budget,
            log_entry=log_entry,
            result_diagnostic=admission_result,
            credential_identity=_credential_identity,
        )
        if _admission[0] != "admitted":
            _rejection = _admission[1]
            if _admission[0] == "disconnected":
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

            # Rejected — the mapping arrived with the rejection; rebind
            # the locals the response tail below reads. Controller status
            # and request-local diagnostics come from the frozen
            # rejection, never from shared mutable status.
            reason = _rejection.reason
            status = _rejection.controller_status
            diagnostic = dict(_rejection.diagnostic)
            retry_after = _rejection.retry_after
            upstream_rate_limited = _rejection.upstream_rate_limited
            error_message = _rejection.error_message
            error_code = _rejection.error_code
            downstream_status = _rejection.downstream_status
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

        admission_event = _admission[1]
        # Request-owned admission ticket (P0-1/P0-2): the holder tracks the
        # currently held physical ticket across the initial admission, the
        # coordinator retry loop (release before wait, re-admit after),
        # and the request finally. Direct re-admit parity: at most one
        # physical ticket per logical request at a time.
        admission_holder = _coordinator.AdmissionHolder(
            self, client=client, route_model=route_model,
            priority=priority)
        admission_holder.attach(admission_event)

        # C1-01: one cleanup scope owns everything acquired after
        # admission -- the holder, the request scope, the credential
        # lease and the log. Every failure below settles through
        # settle_delegation (holder released, scope closed, log
        # completed exactly once); only the response mapping differs.
        # Resolve and acquire the upstream credential once for this
        # logical request, AFTER validation and admission, and preserve
        # it across every retry and streaming attempt (see below).
        # Credential selection follows the bound executable target
        # through the coordinator: the target's actual provider/account
        # when a router decided, the route-derived identity otherwise.
        # Leases register with the request scope immediately.
        # C1-05: passthrough only through explicit validated policy.
        # The default (None) keeps the coordinator's fail-closed rule:
        # a configured manager with no assignable key raises a typed
        # local failure with zero upstream calls instead of silently
        # forwarding the client's credential as a substitute.
        # allow_legacy_credential_passthrough=True is the deliberate
        # operator opt-in to the historical silent downgrade.
        request_resources = None
        try:
            request_resources = _coordinator.reserve_resources(_plan)
            if getattr(self.config,
                       "allow_legacy_credential_passthrough", False):
                _credential_policy = True
            else:
                _credential_policy = None
            try:
                _credential_binding = _coordinator.acquire_credential(
                    _plan, request_resources,
                    allow_passthrough=_credential_policy,
                    selected_credential=_credential_selection)
            except ManagedCredentialUnavailable as exc:
                # Typed local failure: record the gateway error, send
                # it, then settle (release holder, close scope,
                # complete log) and return without dispatching.
                log_entry.http_status = exc.status
                log_entry.downstream_status = exc.status
                log_entry.gateway_error_code = exc.code
                log_entry.error = str(exc)
                log_entry.failure_category = "gateway_identity"
                log_entry.final_gateway_outcome = exc.code
                self._send_client_error(exc.status, exc.code, str(exc))
                _coordinator.settle_delegation(
                    admission_holder, request_resources, log_entry)
                return
            credential_lease = _credential_binding.lease
            credential_record = (
                credential_lease.record
                if credential_lease is not None else None)
            upstream_api_key = _credential_binding.secret
            # Collect, once per logical request, every secret VALUE that
            # could be echoed back by the upstream and cross the
            # gateway->client boundary in a response header or body:
            #   1. the managed upstream credential used for THIS request
            #      (the critical one);
            #   2. in pass-through mode (no managed key) the client's own
            #      Authorization / X-Api-Key values, which
            #      build_outbound_headers forwards upstream AS the
            #      upstream credential;
            #   3. defense in depth: the gateway's own configured secrets
            #      (client credential secrets and the status API key),
            #      which a hostile or misbehaving upstream could learn
            #      and echo.
            # Invariant: a value sent upstream must never reappear
            # downstream. Redaction is DOWNSTREAM-ONLY — what is sent
            # upstream is untouched.
            downstream_secrets = self._collect_downstream_secrets(
                upstream_api_key,
            )
            # One shared-guard bridge per logical request: retries share
            # its state.
            self._new_guard_bridge(request_id)

            # The gateway.runtime.http executor owns the attempt loop for
            # adapter-translated traffic and verbatim passthrough for
            # everything else (still inside the single C1-01 cleanup
            # scope opened after admission).
            _runtime_http_mod.execute_coordinator_request(
                self, _coordinator, _plan, request_resources,
                _credential_binding, method=method, body=body,
                route_model=route_model,
                route_model_resolved=route_model_resolved,
                downstream_secrets=downstream_secrets,
                log_entry=log_entry, request_id=request_id,
                client=client, est_tokens=est_tokens,
                size_bucket=size_bucket,
                admission_holder=admission_holder,
            )
        except Exception:
            _coordinator.settle_delegation(
                admission_holder, request_resources, log_entry)
            raise
        _coordinator.settle_delegation(
            admission_holder, request_resources, log_entry)
        return

    def _collect_downstream_secrets(self, upstream_api_key: str) -> Tuple[str, ...]:
        """Collect the secret VALUES that must not cross the client boundary.

        See ``gateway.security.secrets`` for why value-based redaction is
        required: the upstream can echo a credential the gateway sent it,
        under an arbitrary header name or inside a body. Only values this
        request actually sent upstream (plus the gateway's own configured
        secrets as defense in depth) are collected — never the client's
        unforwarded input. Empty values are ignored by the redaction
        helpers.
        """
        secrets: List[str] = [upstream_api_key]
        if not upstream_api_key:
            # Pass-through mode: the client's own credential headers ARE the
            # upstream credential (build_outbound_headers keeps them only
            # when no managed key is set), so they can be echoed too. Both
            # the raw header value and, for "scheme credentials" shaped
            # values (RFC 9110), the bare credentials part are collected —
            # an upstream that echoes the token omits the scheme.
            for header_name in ("Authorization", "X-Api-Key"):
                value = self.headers.get(header_name, "")
                secrets.append(value)
                parts = value.split(" ", 1)
                if len(parts) == 2 and parts[0] and parts[1]:
                    secrets.append(parts[1])
        for credential in self.config.client_credentials:
            secrets.append(credential.secret)
        secrets.append(self.config.status_api_key)
        return tuple(secrets)


    def _route_adapter(self) -> Optional[ProviderAdapter]:
        """The provider adapter for THIS request's route environment.

        Resolution order: the per-environment map
        (``GatewayHandler.environment_adapters``, built once at startup from
        FI_GW_ENVIRONMENT_PROVIDERS), then the global
        FI_GW_PROVIDER_ADAPTER binding, then None. Never raises: a missing
        route (test doubles, control-plane paths) falls through to the
        global binding via the module-level ``_resolve_route_adapter``.
        """
        return _resolve_route_adapter(self)

    def _outbound_auth_scheme(self) -> str:
        """The outbound credential scheme for this request's provider.

        OPT-IN: with no adapter bound for the request's route (the default)
        this returns the historical "bearer" and build_outbound_headers
        behaves exactly as before. When an adapter IS bound — globally via
        FI_GW_PROVIDER_ADAPTER, or for the route's own environment via
        FI_GW_ENVIRONMENT_PROVIDERS (``_route_adapter``) — the ADAPTER owns
        the scheme (gateway.providers.base.AuthScheme -> plain string,
        because gateway.security is a leaf and must not import the provider
        package). A bound adapter whose capabilities() raises is a
        FAIL-CLOSED configuration/provider defect: substituting the historical
        default for a configured provider is unsafe, so
        ProviderUnavailableError is raised instead of downgrading the
        credential (see below). With no adapter bound (the explicitly
        configured legacy passthrough route) the historical default is
        retained."""
        adapter = _resolve_route_adapter(self)
        if adapter is None:
            return "bearer"
        try:
            scheme = adapter.capabilities().auth_scheme
        except Exception as exc:
            raise ProviderUnavailableError(
                f"provider adapter {type(adapter).__name__} cannot supply "
                f"its auth scheme ({type(exc).__name__}); refusing to "
                f"substitute a default scheme for a configured provider"
            ) from exc
        value = getattr(scheme, "value", scheme)
        if not value:
            raise ProviderUnavailableError(
                f"provider adapter {type(adapter).__name__} declares no "
                f"auth scheme; refusing to substitute a default scheme "
                f"for a configured provider"
            )
        return str(value)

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
        body_parts = []
        remaining = length
        deadline = time.monotonic() + self.config.request_body_timeout
        try:
            while remaining:
                time_left = deadline - time.monotonic()
                if time_left <= 0:
                    raise TimeoutError("request body deadline exceeded")
                self.connection.settimeout(time_left)
                # read1 returns available bytes without waiting to fill the
                # requested length, allowing the aggregate deadline to be
                # rechecked between slow upload fragments.
                read1 = getattr(self.rfile, "read1", self.rfile.read)
                chunk = read1(remaining)
                if not chunk:
                    self.close_connection = True
                    return None
                body_parts.append(chunk)
                remaining -= len(chunk)
        except (TimeoutError, socket.timeout):
            self.close_connection = True
            try:
                self.send_error(408, "request body read timeout")
            except (OSError, ValueError):
                pass
            return None
        finally:
            try:
                self.connection.settimeout(self.config.request_header_timeout)
            except OSError:
                pass
        body = b"".join(body_parts)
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
            except OSError:
                # Reset or otherwise failed peer: the client is gone,
                # not merely busy. (An RST surfaces here as
                # ConnectionResetError, not as empty bytes.)
                return True
        except (OSError, ValueError):
            return True




    def _complete_request_log(self, entry: RequestLogEntry):
        """Finalize once, including requests rejected or cancelled in the queue."""
        if entry.timestamp_completed:
            return
        ctl = self._ctl()
        if entry.request_fingerprint:
            if 200 <= int(entry.downstream_status or 0) < 300:
                ctl.clear_large_request_failure(
                    entry.client, entry.request_fingerprint)
            elif (
                entry.request_size_bucket in {"large", "very-large"}
                and int(entry.physical_attempt_count or 0) > 0
                and int(entry.downstream_status or 0) in {502, 503, 504}
                and entry.gateway_error_code != "GATEWAY_REPEAT_FAILURE_BACKOFF"
            ):
                ctl.record_large_request_failure(
                    entry.client, entry.request_fingerprint)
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
            from gateway.observability.redaction import (
                sanitize_log_record as _sanitize_log_record,
            )
            payload = _sanitize_log_record(asdict(entry))
            with self.log_lock:
                self.log_file_handle.write(json.dumps(payload) + "\n")
            self.log_degraded = False
        except Exception as exc:
            self._report_log_failure(exc)


# ===========================================================================
# Main
# ===========================================================================


def build_reload_candidate(previous_key: str):
    """Compatibility delegate: reload-source logic lives in
    :func:`gateway.runtime.composition.build_reload_candidate`."""
    from gateway.runtime.composition import (
        build_reload_candidate as _build_candidate,
    )
    return _build_candidate(
        previous_key,
        getattr(GatewayHandler, "startup_config_source", None))


def _reload_config_from_env():
    """Reload the active configuration generation from its startup source.

    Shared by the SIGHUP signal worker in main(). The candidate comes
    from :func:`build_reload_candidate` (TOML startup re-reads the file
    with saved CLI flags on top; otherwise the FI_GW_* environment).
    On success the GatewayHandler class attributes are rebound to the
    newly active generation, so the control plane can never observe a
    stale startup generation. A rejected candidate raises
    ConfigValidationError and the previous generation stays active and
    unchanged (the caller logs and keeps running). Like the admin
    endpoint, the full executable bindings are prepared before
    publication and in-flight requests keep their pinned generation.
    Returns ``(previous_generation, new_generation)``, or None when no
    ConfigManager is configured.
    """
    manager = GatewayHandler.config_manager
    if manager is None:
        return None
    previous = manager.generation
    previous_key = manager.snapshot.config.status_api_key
    # Same source as startup, with the control credential carried over
    # when the rebuild does not mention FI_GW_STATUS_API_KEY.
    candidate = build_reload_candidate(previous_key)
    # Same single publication API as the admin endpoint: prepare the full
    # executable generation, then install it with the previously observed
    # generation as precondition, so a concurrent admin reload that won the
    # race surfaces as GenerationConflict instead of being overwritten.
    from gateway.runtime.composition import (
        adopt_handler_runtime, publish_runtime_to_handler)
    runtime = getattr(GatewayHandler, "runtime", None)
    if runtime is None or getattr(runtime, "manager", None) is not manager:
        runtime = adopt_handler_runtime(
            GatewayHandler, manager,
            getattr(GatewayHandler, "operational_audit_log", None))
        GatewayHandler.runtime = runtime
    try:
        prepared = runtime.prepare_generation(candidate, source="env")
    except ConfigValidationError:
        raise
    except Exception as exc:
        # A candidate whose executable bindings cannot be constructed
        # (per-environment limits, unknown adapter) is a validation
        # failure: nothing is installed and the previous generation stays
        # active, exactly as with a rejected config value.
        raise ConfigValidationError([str(exc)]) from exc
    installed = runtime.install_generation(prepared, expected=previous)
    new_generation = installed.generation
    # Publish through the single boundary: fresh control-plane handler
    # instances resolve self.config through the class, so it must track the
    # active generation. In-flight requests pinned their generation in
    # _proxy() as an INSTANCE attribute (config snapshot plus binding
    # references) and are untouched by this publication.
    publish_runtime_to_handler(runtime, GatewayHandler)
    audit_log = GatewayHandler.operational_audit_log
    if audit_log is not None:
        try:
            audit_log.record_configuration_change(
                actor="sighup", target="gateway.config",
                detail={
                    "previous_generation": previous,
                    "new_generation": new_generation,
                    "source": (
                        getattr(
                            GatewayHandler,
                            "startup_config_source", None) or {}
                    ).get("kind", "env"),
                },
            )
        except Exception:
            pass
    return previous, new_generation




def _bind_provider_adapter_from_env(handler=GatewayHandler) -> None:
    """Backward-compatible wrapper: see gateway.providers.binding."""
    bind_provider_adapters(handler, getattr(handler, "config", None))


def _stop_receipt(already: bool, drained: bool,
                  grace_seconds: float) -> Dict[str, Any]:
    """Build the operator-stop reply from the drain outcome.

    ``shutdown_complete`` is true only when every admitted request
    drained within the bound; a partial drain reports
    ``incomplete_drain`` so the operator can distinguish it from a
    completed stop even if the control socket disappears. Never
    reports completed shutdown with outstanding workers.
    """
    grace = float(grace_seconds)
    if already:
        return {"stop_requested": True, "already": True,
                "grace_seconds": grace}
    return {"stop_requested": True, "already": False,
            "drained": bool(drained),
            "shutdown_complete": bool(drained),
            "incomplete_drain": not drained,
            "grace_seconds": grace}


def default_request_log_path(home: Optional[str] = None,
                             repo_root: Optional[str] = None) -> str:
    """Choose the Locus log path while retaining an existing FI log in place."""
    home = os.path.expanduser("~") if home is None else home
    repo_root = (
        os.path.dirname(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))))
        if repo_root is None else repo_root)
    legacy_candidates = (
        os.path.join(repo_root, "fi-gateway-log.jsonl"),
        os.path.join(home, ".fi-gateway", "gateway-requests.jsonl"),
    )
    for candidate in legacy_candidates:
        if os.path.exists(candidate):
            return candidate
    return os.path.join(
        home, ".local", "state", "locus", "gateway-requests.jsonl")


def main():
    parser = argparse.ArgumentParser(description="FreeInference local gateway")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--bind", default=None)
    parser.add_argument("--upstream", default=None)
    parser.add_argument("--log-file", default=None)
    parser.add_argument("--config", default=None,
                        help="TOML configuration file; keys present in the "
                        "file override FI_GW_* environment variables, and "
                        "explicit CLI flags override the file")
    args = parser.parse_args()

    if args.config is not None:
        # TOML/file configuration path: the file supplies the base
        # policy (validated declared providers/accounts/models included)
        # and generation construction below compiles it exactly like an
        # env-built config. CLI flags applied next keep overriding.
        try:
            config = build_config_from_file(args.config)
        except ConfigFileError as exc:
            parser.error(str(exc))
    else:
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
        config.log_file = default_request_log_path()
        os.makedirs(os.path.dirname(config.log_file), mode=0o700, exist_ok=True)
    # C2-03: remember how this process was configured so a SIGHUP reload
    # rebuilds from the same source (see gateway.runtime.composition).
    from gateway.runtime.composition import (
        record_startup_source as _record_startup_source,
    )
    GatewayHandler.startup_config_source = _record_startup_source(
        kind="toml" if args.config is not None else "env",
        path=args.config,
        cli={
            key: value for key, value in (
                ("port", args.port), ("bind", args.bind),
                ("upstream", args.upstream),
                ("log_file", args.log_file),
            ) if value is not None
        },
    )

    try:
        endpoint_id = validate_gateway_config(config)
    except ValueError as exc:
        parser.error(str(exc))
    # NOTE: a binding-table provider that is NOT a registered adapter name is
    # deliberately NOT a startup failure (_bind_provider_adapter_from_env
    # logs it and leaves that route on the legacy scheme/terminal rule); only
    # an unknown FI_GW_PROVIDER_ADAPTER fails startup below.
    if config.fuse_enabled and not GUARD_ENABLED:
        parser.error(
            "FI_GW_FUSE is enabled but runaway_guard is unavailable; install it "
            "or explicitly disable the fuse"
        )
    try:
        _guard_record = ensure_guard_available()
    except GuardUnavailableError as exc:
        parser.error(str(exc))
    print(
        f"[fi-gateway] guard source={_guard_record.get('source')} "
        f"digest={(_guard_record.get('digest') or 'none')[:12]}",
        file=sys.stderr,
    )
    print(
        f"[fi-gateway] provider={config.provider_id} endpoint={endpoint_id}",
        file=sys.stderr,
    )
    # Single composition root: every executable binding (controllers,
    # environments, principal resolver, model router, provider adapters,
    # accounting service, shared admission budget, operational views) is
    # built by build_runtime() and mirrored onto the handler through the
    # one publish boundary. The request path reads the same values from
    # the same objects the inline construction produced; only the
    # construction site moved. An unknown configured adapter still fails
    # loudly at startup.
    from gateway.runtime.composition import (
        build_runtime, publish_runtime_to_handler)
    try:
        _runtime = build_runtime(config, source="startup")
    except UnknownProviderError as exc:
        parser.error(str(exc))
    publish_runtime_to_handler(_runtime, GatewayHandler)
    build_commit, code_identity = _startup_build_identity()
    GatewayHandler.build_commit = build_commit
    GatewayHandler.code_identity = code_identity
    from gateway.runtime.composition_helpers import (
        admission_policy_snapshot, effective_config_manifest,
        fingerprint_manifest)
    _admission_limits = admission_policy_snapshot(_runtime.generation.controllers)
    _config_manifest = effective_config_manifest(
        config, _runtime.generation.controllers)
    _config_manifest["runtime_generation"] = int(
        getattr(_runtime.generation, "generation", 0) or 0)
    _config_fingerprint = fingerprint_manifest(_config_manifest)
    _receipt = _build_deployment_receipt(
        commit=build_commit,
        code_identity=code_identity,
        config_fingerprint=_config_fingerprint,
        guard_source=str(_guard_record.get("source") or ""),
        guard_digest=_guard_record.get("digest"),
    )
    GatewayHandler.deployment_receipt = dict(_receipt)
    startup_record = {
        "admission_limits": _admission_limits,
        "config_manifest": _config_manifest,
        "event": "gateway_startup",
        "deployed_commit": build_commit,
        "code_identity": code_identity,
        "config_fingerprint": _config_fingerprint,
        "release_id": _receipt["release_id"],
        "dependency_revision": _receipt["dependency_revision"],
        "guard_source": _receipt["guard_source"],
        "guard_digest": _receipt["guard_digest"],
        "pid": _receipt["pid"],
        "startup_time": _receipt["startup_time"],
        "runtime_generation": int(
            getattr(_runtime.generation, "generation", 0) or 0),
        "shared_admission": any(
            getattr(controller, "shared_budget", None) is not None
            for controller in getattr(
                _runtime.generation, "controllers", {}).values()
        ),
    }
    print(json.dumps(startup_record, sort_keys=True), file=sys.stderr)
    credential_receiver = None
    credential_socket = os.environ.get("FI_GW_CREDENTIAL_SOCKET", "").strip()
    if credential_socket:
        if GatewayHandler.credential_manager is None:
            parser.error(
                "FI_GW_CREDENTIAL_SOCKET requires FI_GW_CREDENTIAL_MANAGER=1"
            )
        raw_uids = os.environ.get("FI_GW_CREDENTIAL_UIDS", "").strip()
        try:
            allowed_uids = {
                int(item.strip(), 10) for item in raw_uids.split(",")
                if item.strip()
            }
            if not allowed_uids or any(uid < 0 for uid in allowed_uids):
                raise ValueError("empty or negative UID list")
            from gateway.credentials.recipient import CredentialRecipient

            credential_receiver = CredentialRecipient(
                GatewayHandler.credential_manager,
                credential_socket,
                allowed_uids,
            )
        except Exception as exc:
            parser.error(
                "unable to start the credential recipient socket "
                f"({type(exc).__name__})"
            )
    # OPT-IN configuration generation management (FI_GW_CONFIG_RELOAD):
    # the runtime owns the ConfigManager and audit log (or None when the
    # flag is off, mirrored above). SIGHUP triggers an env-based reload,
    # and POST /__fi_gateway_reload performs the authenticated
    # administrative reload. Unset -> None: the startup config is the only
    # generation and none of the reload machinery runs.
    if GatewayHandler.config_manager is not None:
        def _on_sighup(signum, frame):
            # Signal handlers may only do async-safe work: hand the reload to
            # a short-lived worker thread so the accept loop never blocks and
            # a reload failure can never kill the process.
            def _worker():
                try:
                    result = _reload_config_from_env()
                    if result is None:
                        return
                    previous, new_generation = result
                    print(
                        f"[fi-gateway] SIGHUP: configuration generation "
                        f"{previous} -> {new_generation}",
                        file=sys.stderr,
                    )
                except Exception as exc:
                    print(
                        f"[fi-gateway] SIGHUP reload rejected; previous "
                        f"generation remains active ({exc})",
                        file=sys.stderr,
                    )
            threading.Thread(target=_worker, name="sighup-reload",
                             daemon=True).start()

        if hasattr(signal, "SIGHUP"):
            signal.signal(signal.SIGHUP, _on_sighup)
    # The shared guard supplies classification, fingerprinting and the
    # wasted-work fuse. Bridges are created per logical request in _proxy().
    if config.log_enabled and config.log_file:
        try:
            GatewayHandler.log_file_handle = WatchedLogFile(config.log_file)
        except OSError as exc:
            parser.error(f"unable to initialize required gateway telemetry log ({type(exc).__name__})")
    server = BoundedThreadingHTTPServer(
        (config.bind, config.port), GatewayHandler,
        max_workers=config.max_inbound_connections,
        header_timeout=config.request_header_timeout,
    )
    print(f"Locus listening on {config.bind}:{config.port}")
    print(f"Upstream: {config.upstream}")
    print(f"Log: {config.log_file}")
    print(f"Status: http://{config.bind}:{config.port}/__fi_gateway_status")
    # Local operator control plane (Unix socket): status, graceful
    # drain, stop, and immediate route disable/enable. Same operator
    # credential as the HTTP admin surface; without it the control
    # listener stays down (fail-closed, never unauthenticated).
    control_server = None
    control_token = (
        getattr(config, "status_api_key", "") or "").strip()
    if control_token:
        from gateway.control.handlers import (
            ControlHandlers, default_socket_path)
        from gateway.control.server import ControlError, ControlServer

        def _control_controllers():
            try:
                return dict(
                    getattr(GatewayHandler, "admission_controllers", None)
                    or {})
            except Exception:
                return {}

        def _control_snapshot(controller):
            try:
                snapshot = controller.get_status()
            except Exception as exc:
                return {"error": type(exc).__name__}
            return {
                "draining": bool(snapshot.get("draining", False)),
                "active_upstream": snapshot.get("active_upstream", 0),
                "queued": snapshot.get("queued", 0),
            }

        def _control_status():
            receipt = dict(
                getattr(GatewayHandler, "deployment_receipt", None) or {})
            started = receipt.get("startup_time") or time.time()
            try:
                uptime = max(0.0, time.time() - float(started))
            except (TypeError, ValueError):
                uptime = 0.0
            return {
                "deployment_receipt": receipt,
                "uptime_seconds": round(uptime, 3),
                "controllers": {
                    name: _control_snapshot(controller)
                    for name, controller in
                    _control_controllers().items()
                },
            }

        def _control_drain():
            from gateway.admission import set_gateway_draining
            try:
                was_global = set_gateway_draining(True)
            except Exception:
                was_global = False
            per = {}
            for name, controller in _control_controllers().items():
                try:
                    was = controller.set_draining(True)
                except Exception as exc:
                    per[str(name)] = {"error": type(exc).__name__}
                    continue
                state = _control_snapshot(controller)
                state["was_draining"] = bool(was)
                per[str(name)] = state
            return {"draining": True, "was_draining": bool(was_global),
                    "controllers": per}

        def _control_undrain():
            from gateway.admission import set_gateway_draining
            try:
                was_global = set_gateway_draining(False)
            except Exception:
                was_global = True
            per = {}
            for name, controller in _control_controllers().items():
                try:
                    was = controller.set_draining(False)
                except Exception as exc:
                    per[str(name)] = {"error": type(exc).__name__}
                    continue
                state = _control_snapshot(controller)
                state["was_draining"] = bool(was)
                per[str(name)] = state
            return {"draining": False, "was_draining": bool(was_global),
                    "controllers": per}

        _stop_requested = threading.Event()
        # Gateway-wide shutdown signal: set by the stop transaction
        # (via shutdown_runtime) and observed by in-flight request
        # retry/backoff waits through the runtime object, so parked
        # waits abort promptly on operator stop -- not only on
        # downstream disconnect. Lives on the Runtime instance (which
        # survives generation replacement) rather than on any single
        # generation's bindings.
        _shutdown_signal = threading.Event()

        def _control_stop(grace_s):
            # One shutdown authority: the existing lifecycle-aware
            # shutdown transaction in gateway.runtime.server (close
            # admission, cancel waits, close listener, bounded drain,
            # reconcile uncertain spend, close ledger). Runs on the
            # control thread -- never the serve_forever thread -- and
            # returns the true outcome: requested / drained /
            # shutdown_complete / incomplete_drain. Repeated calls
            # are idempotent: the first request owns the transaction.
            # shutdown_complete is True only when every admitted
            # request drained; otherwise incomplete_drain reports the
            # partial outcome and exclusive ledger ownership is kept.
            from gateway.runtime.server import shutdown_runtime
            try:
                grace = max(0.0, float(grace_s))
            except (TypeError, ValueError):
                grace = 30.0
            if _stop_requested.is_set():
                return _stop_receipt(True, False, grace)
            _stop_requested.set()
            live_runtime = getattr(GatewayHandler, "runtime", None)
            if live_runtime is not None:
                existing = getattr(
                    live_runtime, "shutdown_signal", None)
                if isinstance(existing, threading.Event):
                    signal = existing
                else:
                    try:
                        live_runtime.shutdown_signal = _shutdown_signal
                    except Exception:
                        pass
                    signal = _shutdown_signal
            else:
                signal = _shutdown_signal
            try:
                drained = bool(shutdown_runtime(
                    server,
                    timeout=grace,
                    controllers=list(_control_controllers().values()),
                    runtime=live_runtime,
                    cancel_event=signal,
                ))
            except Exception:
                drained = False
            return _stop_receipt(False, drained, grace)

        # Closed route identity: the control plane only administers
        # environments this deployment defines (plus managed-only
        # routes such as jev, always administrable). Unknown names
        # are refused instead of silently accepted.
        try:
            from gateway.credentials.route_state import (
                sync_known_environments)
            from gateway.credentials.resolution import (
                MANAGED_ONLY_ENVIRONMENTS)
            _known_routes = set(
                _control_controllers().keys()) | set(
                MANAGED_ONLY_ENVIRONMENTS)
            _provider_primary = (
                getattr(config, "provider_id", "") or "").strip()
            if _provider_primary:
                _known_routes.add(_provider_primary)
            sync_known_environments(_known_routes)
        except Exception:
            pass
        control_server = ControlServer(
            default_socket_path(), control_token, ControlHandlers(
                status_fn=_control_status,
                drain_fn=_control_drain,
                undrain_fn=_control_undrain,
                stop_fn=_control_stop,
            ))
        try:
            bound = control_server.start()
        except ControlError as exc:
            parser.error(
                "unable to start operator control socket "
                f"({exc.code}: {exc.detail})")
        print(f"Control: {bound}")
    else:
        print("Control: disabled (FI_GW_STATUS_API_KEY is not set)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        if control_server is not None:
            try:
                control_server.stop()
            except Exception:
                pass
        if credential_receiver is not None:
            credential_receiver.close()
        credential_manager = getattr(GatewayHandler, "credential_manager", None)
        if credential_manager is not None:
            try:
                credential_manager.close()
            except Exception as exc:
                print(
                    f"[fi-gateway] credential store close failed ({type(exc).__name__})",
                    file=sys.stderr,
                )
        for controller in (
                getattr(GatewayHandler, "admission_controllers", None)
                or {}).values():
            controller.close()
        if GatewayHandler.log_file_handle:
            GatewayHandler.log_file_handle.close()


if __name__ == "__main__":
    main()
