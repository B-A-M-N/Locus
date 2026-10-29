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
from collections import OrderedDict, defaultdict, deque
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Iterator, List, Optional, Tuple
from urllib.parse import urlsplit

from gateway.guard import (
    GUARD_ENABLED,
    _GuardBridge,
    _RG,
    _load_runaway_guard,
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
    ConfigValidationError,
    GenerationConflict,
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

logger = logging.getLogger("fi_gateway")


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


    # Any remaining bytes are incomplete framing and are intentionally dropped.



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






















# Ownership moved: BoundedThreadingHTTPServer lives in
# gateway.runtime.server; WatchedLogFile lives in
# gateway.observability.logging. Backward-compatible names are kept here so
# `from fi_gateway import ...` keeps working during the migration.
BoundedThreadingHTTPServer = _RuntimeBoundedServer
WatchedLogFile = _RuntimeWatchedLogFile


class GatewayHandler(AdmissionCoordinator, LifecycleCoordinator,
                   StreamResponseWriter, RequestIdentity,
                   ProviderHealthReporter, BaseHTTPRequestHandler):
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

    #: OPT-IN lifecycle v2 (env switch FI_GW_LIFECYCLE_V2, resolved once in
    #: main()). When False (the default) the existing retry branches are the
    #: code path that executes, byte-for-byte. When True, the physical-attempt
    #: loop drives a gateway.lifecycle.LogicalRequest: one per logical
    #: request, begin_attempt() per physical attempt, mark_transport_unknown()
    #: when the upstream outcome is unobservable (UNCERTAIN, never replayed),
    #: evaluate_retry() for every retry decision, commit_output() when
    #: client-visible output is committed. The FI stub retry budget
    #: (config.stub_retry_budget) stays gateway-side: lifecycle.py does not
    #: model it.
    lifecycle_v2: bool = False

    #: Installed gateway.runtime.Runtime (Wave 1+: set by composition-aware
    #: startup). When None the handler uses legacy class attributes.
    runtime = None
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
                self.send_error(501, "Unsupported method (%r)" % self.command)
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
        elif path == "/__fi_gateway_reload":
            self._handle_reload()
        else:
            self.send_error(404, "not found")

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
        controller_configs = [
            controller.config
            for controller in (self.admission_controllers or {}).values()
        ] + [active_generation_config(self)]
        if any(item.client_identity_mode == "authenticated" for item in controller_configs):
            presented = self.headers.get(GATEWAY_STATUS_HEADER, "")
            status_secret = active_generation_config(self).status_api_key
            authorized = bool(
                presented and status_secret
                and hmac.compare_digest(presented, status_secret)
            )
            if not authorized:
                self._send_client_error(401, "gateway_authentication_required",
                                        "A valid status credential is required.")
                return
        status = dict(self.admission_controller.get_status())
        status["telemetry_logging_degraded"] = bool(self.log_degraded)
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
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        candidate_kwargs: Dict[str, Any] = {}
        expected_generation: Optional[int] = None
        if raw.strip():
            try:
                parsed = json.loads(raw.decode("utf-8"))
                if not isinstance(parsed, dict):
                    raise ValueError("reload body must be a JSON object")
                candidate_kwargs = parsed.get("config") or {}
                if not isinstance(candidate_kwargs, dict):
                    raise ValueError("'config' must be a JSON object")
                expected_raw = parsed.get("expected_generation")
                if expected_raw is not None:
                    if (isinstance(expected_raw, bool)
                            or not isinstance(expected_raw, int)
                            or expected_raw < 1):
                        raise ValueError(
                            "'expected_generation' must be a positive integer")
                    expected_generation = expected_raw
            except (ValueError, UnicodeDecodeError) as exc:
                self._send_client_error(
                    400, "invalid_reload_payload", str(exc))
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
            # reload here, with the previous generation fully active.
            prepared_bindings = rebuild_runtime_bindings(
                candidate, previous=type(self))
            new_generation = config_manager.install(
                candidate, source="admin-reload",
                expected_generation=expected_generation)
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
        # Publish the prepared bindings with the installed config. In-flight
        # requests pinned the previous generation (config snapshot plus
        # instance-level binding references) and drain on the old objects.
        handler_cls = type(self)
        handler_cls.environments = prepared_bindings["environments"]
        handler_cls.admission_controllers = prepared_bindings["controllers"]
        handler_cls.admission_controller = prepared_bindings[
            "admission_controller"]
        handler_cls.principal_resolver = prepared_bindings[
            "principal_resolver"]
        handler_cls.environment_adapters = prepared_bindings[
            "environment_adapters"]
        handler_cls.provider_adapter = prepared_bindings["provider_adapter"]
        handler_cls.adapter_terminal_detection = prepared_bindings[
            "adapter_terminal_detection"]
        audit_log = getattr(self, "operational_audit_log", None)
        if audit_log is not None:
            try:
                audit_log.record_configuration_change(
                    actor="admin-reload",
                    target="gateway.config",
                    detail={
                        "previous_generation": previous_generation,
                        "new_generation": new_generation,
                        "source": config_manager.snapshot.source,
                    },
                )
            except Exception:
                pass
        # The class attribute follows the newly active generation, so the
        # control plane can never observe a stale startup config. In-flight
        # requests are unaffected: they pinned their generation per request
        # in _proxy() as an INSTANCE attribute, which shadows this class
        # attribute for the duration of that request.
        type(self).config = config_manager.snapshot.config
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
        # Environment is resolved exactly once, before anything is forwarded,
        # and is bound to this request for every retry and streaming attempt.
        # An unknown environment fails here locally: no upstream is contacted,
        # so a staging request can never be served from production.
        # OPT-IN generation pinning (FI_GW_CONFIG_RELOAD): take ONE config
        # snapshot per request at acceptance. Every read in this request goes
        # through the pinned generation, so a mid-flight reload can never mix
        # two configurations inside one logical request.
        pinned_manager = getattr(self, "config_manager", None)
        if pinned_manager is not None:
            try:
                pinned_snapshot = pinned_manager.snapshot
                self.config = pinned_snapshot.config
            except Exception:
                pass  # pinning must never block request acceptance
        # Snapshot every mutable runtime binding onto this instance so a
        # mid-flight reload can never mix two generations inside one
        # logical request. Handler instances serve exactly one request, so
        # instance shadowing IS request scoping: later class-attribute
        # swaps (reload) are invisible here, while fresh instances keep
        # reading the active class attributes.
        for _binding_name in (
            "environments",
            "admission_controllers",
            "admission_controller",
            "principal_resolver",
            "credential_manager",
            "model_router",
            "provider_adapter",
            "environment_adapters",
            "operational_views",
            "health_service",
        ):
            try:
                setattr(self, _binding_name, getattr(self, _binding_name))
            except AttributeError:
                pass
        route = self._select_route()
        if route is None:
            self._send_route_error()
            return
        self.active_route = route
        # The provider identity owning this request's route environment,
        # resolved ONCE per logical request and used for credential selection
        # below. Adapter binding is decided per request by _route_adapter()
        # from the startup-built environment map — shared class state is
        # never mutated on the request path.
        try:
            route_provider = _route_provider(self.config, route.environment)
        except (RouteProviderConfigError, RouteProviderUnconfigured) as exc:
            # A non-empty binding table that omits this environment is a
            # gateway configuration defect, not a client error: fail closed
            # with a clear 500 that names the environment and the mapping.
            # Both the config-owned error and the security-layer
            # translation are accepted here.
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        # ---- identity and authorization, before any request bytes are read ----
        # An unauthenticated or unauthorized caller must not be able to make
        # the gateway buffer a 64 MiB body: authenticate and authorize first,
        # then read the body inside the already-authorized budget.
        try:
            principal = self._identify_client()
        except ClientIdentityError as exc:
            self._send_client_error(400, "invalid_client_identity", str(exc))
            return
        except PrincipalError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
        # The stable identity string used for admission, fairness and logs.
        client = principal.name
        try:
            self.principal_resolver.authorize(principal)
            self._authorize_destination(principal, route)
            self.principal_resolver.check_rate_limit(principal)
        except PrincipalError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return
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
            self.headers.get("X-FI-Local-Session", ""), 128
        )
        raw_model = self._extract_model(body)
        route_model = canonical_model_id(raw_model)
        # Model scope is enforced here, after the body is read but BEFORE
        # admission: a denied request must not consume a queue slot or
        # contact the upstream.
        try:
            self._authorize_model(principal, raw_model, route_model, method)
        except PrincipalError as exc:
            self._send_client_error(exc.status, exc.code, str(exc))
            return

        # OPT-IN router resolution: when a model router is configured, the
        # requested model must resolve through it or the request FAILS
        # LOUDLY. The RoutingDecision is captured (never discarded) and
        # becomes the executable target: its provider/account select the
        # credential, its upstream root selects the destination, and its
        # upstream model id is what the body carries. An explicit model
        # request is never silently served by a different model: the router
        # only substitutes through an explicitly permitted fallback or a
        # declared equivalent_group, and the live path does not enable
        # fallback at all — resolve() either returns the requested model's
        # own target or raises. Unconfigured (router None), this is a no-op
        # and model handling is unchanged.
        self._executable_target = None
        if self.model_router is not None and route_model:
            # Scope families with NO grants are unrestricted in the gateway's
            # own authorization model, so a principal holding no scope token
            # at all resolves without a permission filter; a scoped principal
            # is filtered exactly as the router enforces it.
            permissions = (
                principal.permissions
                if any(
                    token.startswith(("provider:", "account:", "model:"))
                    for token in principal.permissions
                )
                else None
            )
            # Request capabilities and context travel into routing alongside
            # permissions, so a tools/structured-output/streaming request
            # cannot land on a target that lacks them.
            req_features, _ = request_requirements(body)
            try:
                executable_decision = resolve_executable_target(
                    router=self.model_router,
                    requested_model=route_model,
                    permissions=permissions,
                    inbound_environment=route.environment,
                    required_features=req_features,
                    context_tokens=estimate_tokens(
                        body, self.config.chars_per_token),
                )
            except CrossEnvironmentFallbackDenied as exc:
                # Model equivalence alone never authorizes changing
                # credential accounts or security domains: zero upstream
                # calls, fail closed at the boundary.
                self._send_client_error(403, "cross_environment_fallback_denied",
                                        str(exc))
                return
            except AuthorizationDenied as exc:
                self._send_client_error(exc.status, exc.code, str(exc))
                return
            except (UnknownRequestModelError, NotPermittedError) as exc:
                self._send_client_error(404, "model_not_routed", str(exc))
                return
            except RoutingError as exc:
                self._send_client_error(503, "model_unroutable", str(exc))
                return
            self._executable_target = executable_decision.target
            # The outbound request carries the target's upstream model id;
            # requested (route_model as received), resolved (served id) and
            # actually-served (backend headers) stay distinct in the log.
            if executable_decision.target.model_id:
                body, _ = apply_target_model(
                    body, executable_decision.target.model_id)
                route_model = executable_decision.target.model_id
            route_model_resolved = executable_decision.served_model
        else:
            route_model_resolved = route_model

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
        priority = self._request_priority(body, client)
        request_kind = {0: "primary", 1: "unknown", 2: "classifier"}.get(
            priority, "unknown"
        )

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
            credential_id=principal.credential_id,
            client_identity_mode=principal.identity_mode,
            session_id=session_id,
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

        # Resolve and acquire the upstream credential once for this logical
        # request, AFTER validation and admission, and preserve it across
        # every retry and streaming attempt. Never re-read per attempt: that
        # would let a request whose environment is fixed at selection use a
        # different key later.
        #
        # With a credential manager configured, the record for the route's
        # EXACT (provider, account) is leased atomically (select + pin +
        # secret under one lock) and its real secret forwarded; the lease is
        # registered with the request resource scope immediately below, so
        # its lifetime ends in scope cleanup — the logical-request finally —
        # never in a retry, admission or HTTP error branch. Acquiring here
        # (after every early return) closes the previous leak where an
        # invalid body, denied model, routing failure or admission rejection
        # returned before the settling cleanup ran.
        #
        # The account family names the upstream account (e.g. "production");
        # selection uses the route's exact provider and account identities
        # with no cross-identity fallback. ARGUMENT 2 is the route's own
        # provider (with a binding table it can differ from the global
        # provider id, and selecting on the global id would pick another
        # provider's key or silently fall back to pass-through). The LAST
        # argument stays config.provider_id: it names the PRIMARY
        # environment — the only identity allowed the FI_GW_API_KEY alias —
        # never a route provider, so a secondary environment can never
        # inherit the primary secret through the alias.
        request_resources = RequestResources()
        credential_manager = self.credential_manager
        credential_lease: Optional[CredentialLease] = None
        credential_record = None
        upstream_api_key = ""
        # The executable routing target (when a router decided) selects the
        # credential identity: its actual provider/account, not the
        # preliminary environment route's. Without a router the environment
        # route selects, exactly as before.
        executable_target = getattr(self, "_executable_target", None)
        if executable_target is not None:
            lease_provider = executable_target.provider
            lease_account = executable_target.account
        else:
            lease_provider = route_provider
            lease_account = _route_account_identity(
                self.active_route.environment)
        if credential_manager is None:
            _, upstream_api_key = resolve_managed_credential(
                None,
                lease_provider,
                lease_account,
                self.active_route.environment,
                self.config.provider_id,
            )
        else:
            credential_lease = credential_manager.lease_for_target(
                lease_provider,
                lease_account,
            )
            if credential_lease is not None:
                credential_record = credential_lease.record
                upstream_api_key = credential_lease.secret().reveal()
            # No assignable version: fall back to passthrough exactly as
            # before (a managed-only environment fails closed through
            # resolve_credential_binding in the runtime path).
            if credential_lease is not None:
                request_resources.register_lease(credential_lease)
        # Collect, once per logical request, every secret VALUE that could be
        # echoed back by the upstream and cross the gateway->client boundary
        # in a response header or body:
        #   1. the managed upstream credential used for THIS request (the
        #      critical one);
        #   2. in pass-through mode (no managed key) the client's own
        #      Authorization / X-Api-Key values, which build_outbound_headers
        #      forwards upstream AS the upstream credential;
        #   3. defense in depth: the gateway's own configured secrets (client
        #      credential secrets and the status API key), which a hostile or
        #      misbehaving upstream could learn and echo.
        # Invariant: a value sent upstream must never reappear downstream.
        # Redaction is DOWNSTREAM-ONLY — what is sent upstream is untouched.
        downstream_secrets = self._collect_downstream_secrets(
            upstream_api_key,
        )
        # One shared-guard bridge per logical request: retries share its state.
        self._new_guard_bridge(request_id)

        # OPT-IN lifecycle v2 (FI_GW_LIFECYCLE_V2): one LogicalRequest owns
        # the logical-request state machine for this request. Unset -> None
        # and every existing retry branch executes byte-for-byte as before.
        logical = None
        if self.lifecycle_v2:
            logical = self._lifecycle_begin_logical(
                request_id, route, principal, credential_record
            )
        self._logical_request = logical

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
        attempt_log = None
        upstream_byte_counter = None
        try:
            while True:
                if attempt_log is not None and upstream_byte_counter is not None:
                    # Flush the PREVIOUS attempt's upstream byte count exactly
                    # once, before the next _forward installs a fresh counter.
                    attempt_log["upstream_bytes"] = upstream_byte_counter[0]
                    upstream_byte_counter = None
                attempt_started = time.monotonic()
                # OPT-IN lifecycle v2: one PhysicalAttempt per physical try.
                lifecycle_attempt = (
                    logical.begin_attempt() if logical is not None else None
                )
                # Stable physical-attempt identity shared by telemetry,
                # accounting and lifecycle for this try.
                physical_attempt_id = "%s#a%d" % (request_id, attempt + 1)
                resp_status, resp_headers, body_iter, error = self._forward(
                    method, body, upstream_api_key
                )
                # OPT-IN operational views: the upstream response HEADERS
                # were accepted. A 2xx here is ACCEPTED, not completed --
                # the body may still truncate -- so this reports phase
                # "headers"; the per-attempt completion/failure sites below
                # report phase "completed" for the same attempt id, and the
                # views deduplicate them into exactly one request record.
                if resp_status:
                    headers_views = getattr(
                        self, "operational_views", None)
                    if headers_views is not None:
                        headers_views.record_provider_result(
                            self.route.environment,
                            ok=(200 <= resp_status < 300),
                            error=(None if 200 <= resp_status < 300
                                   else (error or "upstream_error")),
                            attempt_id=physical_attempt_id,
                            phase="headers",
                        )
                # Independent upstream-byte counter: wrap the raw iterator
                # BEFORE the redaction choke point so the count reflects what
                # the upstream actually sent (redaction rewrites secret bytes
                # to "[redacted]", changing lengths). One counter per physical
                # attempt; a retry gets a fresh one with its next _forward.
                upstream_byte_counter = [0]
                body_iter = _counting_body_iter(body_iter, upstream_byte_counter)
                # ---- secret-redaction choke point (P0) ----
                # Everything the upstream returned first becomes visible
                # HERE, before any consumer (log fields, provider metadata,
                # 429 diagnostics, the downstream response) can observe it.
                # An upstream may echo the credential the gateway sent it in
                # a response header or body; that value must never cross the
                # gateway->client boundary. Headers keep their names and
                # shape; bodies are wrapped so every byte forwarded —
                # including the 429 join at `error_body` below and the
                # streaming path — is redacted with a sliding window that
                # catches secrets split across chunk boundaries. Outbound
                # (upstream-bound) bytes are not touched: redaction is
                # downstream-only.
                if downstream_secrets:
                    resp_headers = redact_header_values(
                        resp_headers, downstream_secrets
                    )
                    body_iter = redact_stream(body_iter, downstream_secrets)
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
                # OPT-IN operational views: one provider-result record per
                # physical attempt (success = a usable upstream response),
                # keyed by the ROUTE ENVIRONMENT so several providers behind
                # one gateway are attributed to their own identity (the
                # health service and admission controllers are
                # environment-keyed too).
                # Per-attempt record site (pre-relay): headers were already
                # reported above, so this refines the same attempt id with
                # the status-based outcome. A 2xx here is NOT a success
                # verdict -- the body may still truncate; only the fully
                # consumed path below reports success, and every relay
                # failure exit reports its own completed failure.
                views = getattr(self, "operational_views", None)
                if views is not None:
                    views.record_provider_result(
                        self.route.environment,
                        ok=(resp_status >= 200 and resp_status < 300),
                        error=None if resp_status else (error or "transport"),
                        attempt_id=physical_attempt_id,
                        phase="completed",
                    )
                # OPT-IN health service: the same outcome drives readiness
                # (429 excluded: a throttle is not an outage).
                self._report_provider_health(self.route.environment, resp_status)
                retry_after = retry_after_from_headers(resp_headers)
                provider_metadata: Dict[str, Any] = {}
                downstream_status = resp_status if resp_status > 0 else 502
                if resp_status <= 0:
                    # Preserve upstream_status=0 as transport evidence while
                    # giving the client and request record a real gateway code.
                    resp_headers = {"content-type": "application/json"}
                    error_body = json.dumps({
                        "error": {
                            "type": "upstream_error",
                            "code": "upstream_transport_error",
                            "message": "Gateway could not obtain an upstream response.",
                        },
                        "error_code": "UPSTREAM_TRANSPORT_ERROR",
                        "upstream_status": 0,
                        "downstream_status": 502,
                        "upstream_failure_category": failure_category,
                    }).encode("utf-8")
                    body_iter = _iter_bytes(error_body)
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
                # ---- OPT-IN lifecycle v2: transport-failure outcome gate ----
                # When the switch is on and the request was sent but its
                # outcome was never observed, the logical request terminates
                # UNCERTAIN and is NOT replayed — regardless of which retry
                # branch would otherwise fire. A definitively NOT_SENT
                # transport failure keeps the existing branches (retry-safe).
                if (logical is not None and resp_status == 0
                        and lifecycle_attempt is not None
                        and not lifecycle_attempt.cancelled):
                    outcome, uncertain = self._lifecycle_transport_outcome(
                        logical, attempt_log
                    )
                    logical.complete_attempt(
                        lifecycle_attempt,
                        status=resp_status,
                        outcome_category=failure_category or "transport",
                        execution_outcome=outcome,
                    )
                    if uncertain:
                        self._lifecycle_finalize_uncertain(
                            logical, lifecycle_attempt, attempt_log,
                            log_entry, route_model, error,
                        )
                        break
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
                log_entry.logical_status = downstream_status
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
                elif resp_status <= 0:
                    log_entry.gateway_error_code = "UPSTREAM_TRANSPORT_ERROR"
                    log_entry.final_gateway_outcome = "upstream_transport_error"
                    attempt_log["gateway_error_code"] = "UPSTREAM_TRANSPORT_ERROR"
                log_entry.circuit_state = route.state
                # OPT-IN operational views: failures are recorded per
                # attempt (category from the failure classification).
                if views is not None and (resp_status <= 0 or resp_status >= 400):
                    views.record_error(
                        failure_category or "upstream_error",
                        log_entry.error or f"upstream status {resp_status}",
                        provider=self.route.environment,
                        client=client,
                        detail={"http_status": resp_status},
                    )
                for h in ["retry-after", "x-ratelimit-limit",
                          "x-ratelimit-remaining", "x-ratelimit-reset",
                          "x-ratelimit-scope", "x-request-id"]:
                    if h in resp_headers:
                        log_entry.rate_limit_headers[h] = str(resp_headers[h])[:160]
                log_entry.upstream_request_id = _safe_provider_identifier(
                    resp_headers.get("x-request-id", ""), 160
                )
                # Propagate HI's served-backend identity (sanitized headers).
                # Additive: ``model``/``resolved_model`` are untouched; these are
                # the endpoint/provider that actually served. Empty if absent.
                log_entry.served_model = _safe_provider_identifier(
                    resp_headers.get("x-fi-served-model", ""), 160
                )
                log_entry.served_endpoint_id = _safe_provider_identifier(
                    resp_headers.get("x-fi-served-endpoint", ""), 160
                )
                log_entry.served_provider = _safe_provider_identifier(
                    resp_headers.get("x-fi-served-provider", ""), 160
                )

                started = True
                # OPT-IN operational views: the stream open/close window.
                views = getattr(self, "operational_views", None)
                stream_view_id = ""
                if views is not None:
                    stream_view_id = f"{request_id}-s{attempt + 1}"
                    relay_route = self.active_route or route
                    views.record_stream_opened(
                        stream_view_id, client, relay_route.environment)
                response_headers = dict(resp_headers)
                # Cookie hygiene: an upstream Set-Cookie must never reach the
                # client, or any provider could drop cookies into the client's
                # origin. Strip at the copy so the value is not even handed to
                # the downstream sender; headers the gateway itself generates
                # (merged just below) are unaffected.
                response_headers.pop("set-cookie", None)
                response_headers.pop("set-cookie2", None)
                response_headers.update(
                    self._gateway_response_headers(route_model, attempt + 1)
                )
                content_type = (resp_headers.get("content-type") or "").lower()
                is_sse = "text/event-stream" in content_type
                stream_metrics, stream_error, client_disconnected = (
                    self._send_stream_response(
                        downstream_status, response_headers, body_iter,
                        self.path.split("?", 1)[0],
                        is_sse and not request_has_safeguards,
                        estimated_input_tokens=log_entry.estimated_input_tokens,
                    )
                )
                bytes_sent = stream_metrics["bytes_sent"]
                # OPT-IN lifecycle v2: client-visible output is now committed
                # — automatic replay is refused from here on (ReplayBlocked).
                if logical is not None and stream_metrics["headers_committed"]:
                    try:
                        logical.commit_output("response headers committed")
                    except Exception:
                        pass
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
                log_entry.usage_observation = stream_metrics.get("usage_observation", "")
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
                # OPT-IN operational views: close the stream window opened above.
                if views is not None and stream_view_id:
                    views.record_stream_closed(stream_view_id)
                log_entry.body_finished = stream_metrics["body_finished"]
                log_entry.cancellation_cause = stream_metrics["cancellation_cause"]
                log_entry.stream_diagnostics = stream_metrics.get("stream_diagnostics", {})
                log_entry.stub_reason = stream_metrics.get("stub_reason", "")
                log_entry.stub_text_length = stream_metrics.get("stub_text_length", 0)
                log_entry.guard_disposition = stream_metrics.get("guard_disposition", "")
                log_entry.guard_detector = stream_metrics.get("guard_detector", "")
                log_entry.guard_fingerprint = stream_metrics.get("guard_fingerprint", "")
                log_entry.guard_reason = stream_metrics.get("guard_reason", "")
                log_entry.downstream_outcome = (
                    "disconnected" if client_disconnected else
                    "finished" if stream_metrics["body_finished"] else "interrupted"
                )
                if upstream_byte_counter is not None:
                    log_entry.upstream_bytes = upstream_byte_counter[0]
                    attempt_log["upstream_bytes"] = upstream_byte_counter[0]
                    upstream_byte_counter = None
                attempt_log.update({
                    "stub_reason": log_entry.stub_reason,
                    "guard_disposition": log_entry.guard_disposition,
                    "guard_detector": log_entry.guard_detector,
                    "guard_fingerprint": log_entry.guard_fingerprint,
                    "headers_committed": log_entry.headers_committed,
                    "body_committed": log_entry.downstream_bytes > 0,
                    "body_finished": log_entry.body_finished,
                    "upstream_bytes": attempt_log["upstream_bytes"],
                    "downstream_bytes": log_entry.downstream_bytes,
                    "terminal_event_present": log_entry.terminal_event_present,
                    "cancellation_cause": log_entry.cancellation_cause,
                    "stream_diagnostics": log_entry.stream_diagnostics,
                    "usage_observation": log_entry.usage_observation,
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

                    # OPT-IN operational views: the response body failed
                    # after the headers were accepted. The headers report
                    # above counted this attempt as ACCEPTED, not completed;
                    # without this completed failure the truncation would
                    # stand as a success. A retry starts a NEW physical
                    # attempt id, so reporting now is exact whether or not
                    # the loop continues.
                    relay_views = getattr(self, "operational_views", None)
                    if relay_views is not None:
                        relay_views.record_provider_result(
                            self.route.environment,
                            False,
                            error=(error_detail or "upstream_body_failed"),
                            attempt_id=physical_attempt_id,
                            phase="completed",
                        )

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
                        log_entry.logical_status = 503
                        log_entry.retry_decision = "stub_budget_exhausted"
                        log_entry.failure_category = "provider_stub"
                        log_entry.upstream_outcome = "stub_budget_exhausted"
                        log_entry.final_gateway_outcome = "stub_budget_exhausted"
                        log_entry.error = (
                            f"provider returned {log_entry.stub_reason} "
                            f"{max(1, int(getattr(self.config, 'stub_retry_budget', 2)))} "
                            "times; refusing further attempts")
                        if not stream_metrics["headers_committed"]:
                            log_entry.http_status = 503
                            log_entry.downstream_status = 503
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
                    # OPT-IN operational views: upstream success recorded,
                    # keyed by the route environment (see the failure branch).
                    views = getattr(self, "operational_views", None)
                    if views is not None:
                        views.record_provider_result(
                            self.route.environment, True,
                            attempt_id=physical_attempt_id,
                            phase="completed",
                        )
                    self._report_provider_health(self.route.environment, resp_status)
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
            # Flush the FINAL attempt's upstream byte count exactly once (the
            # streaming path already wrote it, so only assign when not already
            # recorded this iteration), then derive the logical request total
            # as the sum over all physical attempts.
            if attempt_log is not None and upstream_byte_counter is not None:
                attempt_log["upstream_bytes"] = upstream_byte_counter[0]
                upstream_byte_counter = None
            # OPT-IN lifecycle v2: record the terminal outcome EXACTLY ONCE
            # (lifecycle raises on a second terminal transition).
            if logical is not None:
                self._lifecycle_record_terminal(
                    logical, log_entry, client_disconnected, started
                )
            # OPT-IN operational views: one per-request usage record and one
            # route-capacity observation per logical request.
            views = getattr(self, "operational_views", None)
            if views is not None:
                views.record_client_request(
                    client,
                    tokens=max(0, int(log_entry.actual_output_tokens or 0)),
                )
                try:
                    status_snapshot = self._ctl().get_status()
                    capacity_route = getattr(self, "active_route", None) or route
                    views.set_route_capacity(
                        getattr(capacity_route, "environment", ""),
                        int(status_snapshot.get("active_upstream", 0)),
                        int(status_snapshot.get("active_upstream", 0)),
                        int(status_snapshot.get("max_concurrent_global", 0)),
                    )
                except Exception:
                    pass
            log_entry.upstream_bytes = sum(
                int(a.get("upstream_bytes") or 0)
                for a in (log_entry.physical_attempts or [])
            )
            self._complete_request_log(log_entry)
            if admitted:
                self._ctl().release(
                    client, active_priority, route_model,
                    cancelled=log_entry.cancellation_cause == "client_disconnected",
                    ticket=admission_event,
                )
            # Scope-owned resources (the credential lease, ...) settle
            # exactly once with the logical request — success, failure,
            # cancellation or disconnect — never per physical attempt, so
            # retries keep the version they were assigned. The lease
            # release is idempotent, so scope exit and this close agree.
            request_resources.close()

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

    def _terminal_result(self, chunk: bytes, endpoint: str):
        """GatewayHandler entry point for the module-level terminal decision."""
        return _classify_terminal(self, chunk, endpoint)

    def _forward(self, method: str, body: bytes, upstream_api_key: str = ""):
        """Forward one physical request and return an incremental body iterator.

        ``upstream_api_key`` is the credential resolved once for the whole
        logical request (see ``_proxy``) and preserved across every retry and
        streaming attempt, so the upstream identity cannot drift between attempts
        or be re-read from the environment mid-request.
        """
        route = self.route
        self._current_stream_diagnostics = None
        self._forward_outcome_phase = ""  # "" on a completed HTTP exchange
        # An executable routing decision selects the actual destination:
        # the target's upstream root, not the preliminary environment
        # route's. Without a router the environment route selects, exactly
        # as before.
        executable_target = getattr(self, "_executable_target", None)
        if executable_target is not None and executable_target.upstream_root:
            upstream_url = join_upstream_url(
                executable_target.upstream_root,
                executable_target.forwarded_path
                or route.forwarded_path or self.path,
            )
        else:
            upstream_url = join_upstream_url(
                route.upstream_root, route.forwarded_path or self.path
            )
        # Deny-by-default outbound headers: only explicitly allowlisted client
        # headers cross the gateway->upstream boundary. This is what keeps a
        # client from relaying the gateway's own control headers (the status
        # credential, the gateway credential, the request-intent control
        # header) or hop-by-hop/proxy/cookie metadata to an upstream. The
        # environment is selected by the local path prefix and is deliberately
        # NOT accepted from any header, so no request header can relabel a
        # request into another environment.
        headers = build_outbound_headers(
            dict(self.headers.items()),
            upstream_api_key=upstream_api_key,
            body_length=len(body),
            auth_scheme=self._outbound_auth_scheme(),
        )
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
        except urllib.error.URLError as exc:
            # Only pre-dispatch failures (DNS, refused/unreachable network)
            # prove NOT_SENT. A timeout, reset, broken pipe or TLS failure
            # may strike after bytes were transmitted, so the evidence is
            # UNKNOWN and the lifecycle must refuse to replay it.
            reason = getattr(exc, "reason", exc)
            if classify_url_error_reason(reason) is OutcomeEvidence.NOT_SENT:
                self._forward_outcome_phase = "not_sent"
            else:
                self._forward_outcome_phase = "unknown"
            return 0, {}, _iter_bytes(b""), str(reason)
        except Exception as exc:
            # Sent or at least dispatched into the socket layer; whether the
            # provider executed it is unobservable here. The caller (with the
            # lifecycle-v2 opt-in) records UNKNOWN and refuses to replay.
            self._forward_outcome_phase = "unknown"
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
        diagnostics = StreamDiagnostics(time.monotonic()) if is_sse else None
        self._current_stream_diagnostics = diagnostics
        # Swap in a reader whose over-read bytes stay visible to the
        # transport readiness poll; without this the select()-gated relay
        # can sit on an empty kernel buffer while decoded body bytes are
        # already buffered, delaying the first downstream write until more
        # upstream bytes arrive (whole-body buffering of the response).
        response = _install_accounted_upstream_reader(response)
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
            sse_read_size=self.config.sse_read_size,
            max_sse_event_size=self.config.max_sse_event_size,
            raw_chunk_observer=(diagnostics.observe_raw_chunk if diagnostics else None),
            sse_frame_observer=(diagnostics.observe_sse_frame if diagnostics else None),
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
        except (OSError, ValueError):
            return True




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
            self.log_degraded = False
        except Exception as exc:
            self._report_log_failure(exc)


# ===========================================================================
# Main
# ===========================================================================


def _reload_config_from_env():
    """Reload the active configuration generation from the FI_GW_* environment.

    Shared by the SIGHUP signal worker in main(). On success the
    GatewayHandler class attributes are rebound to the newly active
    generation, so the control plane can never observe a stale startup
    generation. An invalid environment raises ConfigValidationError and the
    previous generation stays active and unchanged (the caller logs and keeps
    running). Like the admin endpoint, the full executable bindings are
    prepared before publication and in-flight requests keep their pinned
    generation. Returns ``(previous_generation, new_generation)``, or None
    when no ConfigManager is configured.
    """
    manager = GatewayHandler.config_manager
    if manager is None:
        return None
    previous = manager.generation
    previous_key = manager.snapshot.config.status_api_key
    # Same source as reload_from_env(), with the control credential carried
    # over when the environment does not mention FI_GW_STATUS_API_KEY.
    candidate = env_rebuild_candidate(previous_key)
    try:
        prepared_bindings = rebuild_runtime_bindings(
            candidate, previous=GatewayHandler)
    except ConfigValidationError:
        raise
    except Exception as exc:
        # A candidate whose executable bindings cannot be constructed
        # (per-environment limits, unknown adapter) is a validation
        # failure: nothing is installed and the previous generation stays
        # active, exactly as with a rejected config value.
        raise ConfigValidationError([str(exc)]) from exc
    new_generation = manager.install(candidate, source="env")
    # Class-attribute rebind: fresh control-plane handler instances resolve
    # self.config through the class, so it must track the active generation.
    # In-flight requests pinned their generation in _proxy() as an INSTANCE
    # attribute (config snapshot plus binding references) and are untouched
    # by this rebinding.
    GatewayHandler.config = manager.snapshot.config
    GatewayHandler.environments = prepared_bindings["environments"]
    GatewayHandler.admission_controllers = prepared_bindings["controllers"]
    GatewayHandler.admission_controller = prepared_bindings[
        "admission_controller"]
    GatewayHandler.principal_resolver = prepared_bindings[
        "principal_resolver"]
    GatewayHandler.environment_adapters = prepared_bindings[
        "environment_adapters"]
    GatewayHandler.provider_adapter = prepared_bindings["provider_adapter"]
    GatewayHandler.adapter_terminal_detection = prepared_bindings[
        "adapter_terminal_detection"]
    audit_log = GatewayHandler.operational_audit_log
    if audit_log is not None:
        try:
            audit_log.record_configuration_change(
                actor="sighup", target="gateway.config",
                detail={
                    "previous_generation": previous,
                    "new_generation": new_generation,
                    "source": "env",
                },
            )
        except Exception:
            pass
    return previous, new_generation




def _bind_provider_adapter_from_env(handler=GatewayHandler) -> None:
    """Backward-compatible wrapper: see gateway.providers.binding."""
    bind_provider_adapters(handler, getattr(handler, "config", None))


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
    # NOTE: a binding-table provider that is NOT a registered adapter name is
    # deliberately NOT a startup failure (_bind_provider_adapter_from_env
    # logs it and leaves that route on the legacy scheme/terminal rule); only
    # an unknown FI_GW_PROVIDER_ADAPTER fails startup below.
    if config.fuse_enabled and not GUARD_ENABLED:
        parser.error(
            "FI_GW_FUSE is enabled but runaway_guard is unavailable; install it "
            "or explicitly disable the fuse"
        )
    print(
        f"[fi-gateway] provider={config.provider_id} endpoint={endpoint_id}",
        file=sys.stderr,
    )
    controllers = build_controllers(config)
    # Opt-in gateway-wide shared admission budget. The default environment
    # variable keeps the previous per-controller behaviour; setting it makes
    # every controller reserve from ONE process-wide budget, so N environments
    # can no longer collectively admit more than the gateway-wide ceiling.
    shared_budget = None
    if os.environ.get("FI_GW_SHARED_ADMISSION", "").strip().lower() in (
        "1", "true", "yes", "on"
    ):
        shared_budget = SharedAdmissionBudget.from_config(config)
        for name, controller in controllers.items():
            controller.shared_budget = shared_budget
            controller.account = controller.account or name
    GatewayHandler.environments = resolve_environments(config)
    GatewayHandler.admission_controllers = controllers
    GatewayHandler.admission_controller = controllers.get(config.provider_id)
    GatewayHandler.config = config
    GatewayHandler.credential_manager = None  # opt-in; env-var path unchanged
    GatewayHandler.model_router = None  # opt-in; model resolution unchanged
    GatewayHandler.provider_adapter = None  # opt-in; outbound Bearer unchanged
    GatewayHandler.environment_adapters = None  # opt-in; per-route adapters
    GatewayHandler.adapter_terminal_detection = False  # opt-in; legacy classifier
    # OPT-IN provider adapter (FI_GW_PROVIDER_ADAPTER): bind the adapter from
    # the provider registry. Unset leaves the two defaults above untouched
    # (byte-for-byte unchanged); an unknown name fails loudly at startup.
    try:
        _bind_provider_adapter_from_env()
    except UnknownProviderError as exc:
        parser.error(str(exc))
    # OPT-IN lifecycle v2 (FI_GW_LIFECYCLE_V2): UNCERTAIN-instead-of-replay.
    # Unset/off keeps the existing retry branches as the executed code path.
    GatewayHandler.lifecycle_v2 = os.environ.get(
        "FI_GW_LIFECYCLE_V2", "").strip().lower() in ("1", "true", "yes", "on")
    # OPT-IN operational views + distinct liveness/readiness
    # (FI_GW_OPERATIONAL_VIEWS). Unset -> None: nothing is recorded and the
    # new endpoints report structural defaults.
    if os.environ.get("FI_GW_OPERATIONAL_VIEWS", "").strip().lower() in (
        "1", "true", "yes", "on"
    ):
        GatewayHandler.operational_views = OperationalViews()
        GatewayHandler.health_service = HealthService()
        # Readiness must be meaningful BEFORE any traffic: seed every
        # configured environment (primary = CORE, others = OPTIONAL) as
        # usable so a healthy gateway reports ready immediately.
        seed_provider_health(
            GatewayHandler.health_service,
            resolve_environments(config),
            config.provider_id,
        )
    else:
        GatewayHandler.operational_views = None
        GatewayHandler.health_service = None
    # OPT-IN configuration generation management (FI_GW_CONFIG_RELOAD):
    # a ConfigManager owns the active generation, SIGHUP triggers an
    # env-based reload, and POST /__fi_gateway_reload performs the
    # authenticated administrative reload. Unset -> None: the startup
    # config is the only generation and none of the reload machinery runs.
    GatewayHandler.config_manager = None
    GatewayHandler.operational_audit_log = None
    if os.environ.get("FI_GW_CONFIG_RELOAD", "").strip().lower() in (
        "1", "true", "yes", "on"
    ):
        GatewayHandler.config_manager = ConfigManager(config, source="startup")
        GatewayHandler.operational_audit_log = OperationalAuditLog()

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
    # Principal resolver: per-client permission and quota grants from the
    # effective configuration. Unconfigured clients fall back to the
    # resolver defaults (traffic access, no quotas).
    GatewayHandler.principal_resolver = PrincipalResolver(
        permissions_by_client=config.client_permissions,
        quotas_by_client=config.client_quotas,
    )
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
