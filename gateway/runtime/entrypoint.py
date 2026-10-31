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
from gateway.runtime.handler_control import GatewayControlMixin
from gateway.runtime.handler_request import GatewayRequestMixin
from gateway.runtime.handler_logging import GatewayLoggingMixin
from gateway.runtime.handler_proxy import GatewayProxyMixin
from gateway.runtime.schema import (
    UNSUPPORTED_UNICODE_PROPERTY, sanitize_unsupported_schema_patterns,
)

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


class GatewayHandler(GatewayProxyMixin, GatewayRequestMixin, GatewayControlMixin, GatewayLoggingMixin, AdmissionCoordinator, LifecycleCoordinator,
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





















    # ---- proxy logic ----












    def _new_guard_bridge(self, logical_request_id: str):
        """One bridge per logical request: retries share logical-turn state."""
        bridge = _make_guard_bridge(logical_request_id)
        self.guard_bridge = bridge
        return bridge

    # ---- lifecycle v2 (OPT-IN via FI_GW_LIFECYCLE_V2) -----------------------




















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
