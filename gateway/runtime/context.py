"""gateway.runtime.context — pinned generation, plan, and scoped resources.

Ownership: the runtime coordinates; domain modules own decisions.
This module owns request-scoped ownership only.
"""

from __future__ import annotations

import contextlib
import threading
import uuid
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Dict, Optional

from gateway.security.endpoint_policy import EndpointPolicy


@dataclass(frozen=True)
class RuntimeGeneration:
    """One consistent set of resolved runtime bindings.

    Immutable snapshot: configuration plus the components built from it.
    ``generation`` is the ConfigManager generation number (0 when no
    manager is configured). ``components`` holds already-constructed
    objects (controllers, resolver, adapters, views, ...). Durable
    services (credential store rows, ledger DB) are referenced, never
    copied: a generation owns configured bindings and policy snapshots,
    not independent copies of persistent subsystems.
    """

    generation: int
    config: Any
    environments: Dict[str, str] = field(default_factory=dict)
    controllers: Dict[str, Any] = field(default_factory=dict)
    principal_resolver: Any = None
    credential_manager: Any = None
    model_router: Any = None
    provider_adapter: Any = None
    environment_adapters: Dict[str, Any] = field(default_factory=dict)
    # Adapters for file-declared [[providers]], keyed by provider name.
    # Installed per generation (never inherited), so removing a provider
    # from configuration removes its binding. Executable targets resolve
    # their adapter through this map instead of re-deriving it.
    provider_adapters: Dict[str, Any] = field(default_factory=dict)
    operational_views: Any = None
    health_service: Any = None
    shared_budget: Any = None
    accounting_service: Any = None
    uncertain_attempts: Any = ()
    # Active generation number this candidate was prepared against (set by
    # Runtime.prepare_generation). install_generation rejects a candidate
    # whose base no longer matches the active generation, so two
    # concurrent reloads cannot silently publish a stale derivation --
    # the loser gets GenerationConflict instead of overwriting the winner.
    base_generation: Any = None
    adapter_terminal_detection: bool = False
    lifecycle_v2: bool = False
    # P1-02: immutable generation-owned transport policy. Frozen at
    # build time from the explicit operator opt-ins, pinned per request
    # for the whole physical attempt. Unrelated environment changes
    # cannot silently alter permissions for in-flight requests.
    transport_allow_loopback_plaintext: bool = False
    transport_allow_insecure_auth: bool = False
    transport_allow_connection_reuse: bool = False
    transport_connection_reuse_providers: tuple[str, ...] = ()
    #: Generation-pinned transport backend ("python" | "vector" | "shadow").
    #: Frozen at generation build time so in-flight requests never switch
    #: transport backends across a configuration reload.
    transport_backend: str = "python"
    vector_transport_socket: str = ""
    vector_transport_expected_uid: Optional[int] = None
    #: Generation-pinned cache optimization mode ("disabled"|"observe"|"advisory"|"active").
    cache_optimization_mode: str = "observe"
    cache_optimization_objective: str = "balanced"
    cache_preservation_enabled: bool = False
    #: Optional bounded CachePreservationController pinned to this generation (LOC-R32-006).
    preservation_controller: Any = None
    # OPT-IN coordinator-executed transport (FI_GW_COORDINATOR_EXECUTE):
    # one physical attempt goes through the bound provider adapter
    # (adapter-owned serialization + isolated transport) instead of the
    # legacy bare-urllib construction. Retry loop, relay, and settlement
    # stay legacy until the next slice.
    coordinator_execute: bool = False
    #: Trusted batch executor authority (BatchExecutorAuthority), installed
    #: only when native batch providers are operator-allowlisted. None
    #: (default) means native batch dispatch is off.
    batch_executor_authority: Any = None
    source: str = ""
    #: The PHYSICAL capacity authority mode this generation was prepared
    #: against ("python" | "go" | "shadow").
    #:
    #: This is an IMMUTABLE, GENERATION-OWNED binding, frozen at build
    #: time from the resolved configuration. It is the mode the
    #: INSTALLED generation serves under.
    #:
    #: The native batch path must be admitted by the SAME authority
    #: that enforces the gateway's physical ceilings. Resolving the mode
    #: from the process's CURRENT global configuration would let a
    #: configuration reload change the authority under a generation that
    #: was already serving -- two schedulers, only one of them
    #: authoritative. Pinning it to the generation makes the mismatch
    #: DETECTABLE instead.
    #:
    #: Empty means "not pinned": the generation was built without an
    #: explicit mode, and the mode-owning component must resolve it.
    capacity_mode: str = ""

    def route_adapter(self, environment: str = "") -> Any:
        """Return the provider adapter bound to this generation and route."""
        if environment:
            adapter = self.environment_adapters.get(environment)
            if adapter is not None:
                return adapter
        return self.provider_adapter

    def __post_init__(self) -> None:
        # Frozen dataclass stops field reassignment, not in-place mutation
        # of the nested binding maps. Proxy them so a published generation
        # can never gain, lose, or swap components. (Controllers and the
        # config object itself stay live domain objects; the generation
        # owns the installed SET, not their internals.)
        object.__setattr__(
            self, "environments",
            MappingProxyType(dict(self.environments or {})))
        object.__setattr__(
            self, "controllers",
            MappingProxyType(dict(self.controllers or {})))
        object.__setattr__(
            self, "environment_adapters",
            MappingProxyType(dict(self.environment_adapters or {})))
        object.__setattr__(
            self, "provider_adapters",
            MappingProxyType(dict(self.provider_adapters or {})))
        object.__setattr__(
            self, "uncertain_attempts",
            tuple(self.uncertain_attempts or ()))
        object.__setattr__(
            self, "transport_connection_reuse_providers",
            tuple(sorted({
                str(value).strip().casefold()
                for value in (self.transport_connection_reuse_providers or ())
                if str(value).strip()
            })))


@dataclass(frozen=True)
class RequestPlan:
    """Immutable per-request execution decision.

    Built once by the coordinator before any resource is acquired:
    authorized principal, inbound route, selected executable target,
    model translation, and execution constraints.
    """

    logical_request_id: str
    generation: RuntimeGeneration
    route: Any
    principal: Any
    # Request-pinned authorization intersection for the authenticated
    # principal and, when present, the verified application-key restrictions.
    access_policy: Any = None
    route_provider: str = ""
    route_model: str = ""
    target_provider: str = ""
    target_model: str = ""
    upstream_model_id: str = ""
    stream_requested: bool = False
    # Validated executable target (RouteTarget) once routing has run.
    # Stored as one immutable value, not duplicated fields: credential,
    # budget and execution stages must all read the SAME target.
    target: Any = None
    context_capacity: str = "not_checked"
    context_requirement: Any = None
    # Client-supplied session identifier (header/body) for cache affinity.
    # Empty means "no session supplied": routing and provider dispatch
    # behave as if affinity is off for this request. Never authorization.
    session_id: str = ""
    # Cache-affinity outcome from the binding decision (observability only).
    affinity_action: str = ""
    affinity_detail: str = ""
    # Frozen successful-affinity write candidate. Binding prepares this
    # value, but the store is updated only after validated execution settles.
    affinity_candidate: Any = None
    # LOC-R29-A03: immutable request-pinned context characterization and
    # cache prediction fields. Reloads cannot mutate these mid-request.
    context_lineage: Any = None
    prefix_characterization: Any = None
    cache_prediction: Any = None
    cache_policy_revision: Optional[int] = None
    cache_observation_candidate: Any = None
    is_metadata: bool = False
    # Endpoint policy resolved after canonical route resolution.
    # Carries dispatch/credential/accounting policy for provider dispatch.
    endpoint_policy: Optional[EndpointPolicy] = None


@dataclass(frozen=True)
class AdmissionRejection:
    """Typed admission denial, computed once at the rejection point.

    Carries the exact legacy status/code/message mapping plus the
    request-local diagnostics the response body and the controller's
    attempt diagnostics both read from. Immutable: the mapping is a
    pure function of the controller diagnostic snapshot.
    """

    reason: str = ""
    downstream_status: int = 503
    error_code: str = "GATEWAY_AT_CAPACITY"
    error_message: str = "gateway at capacity"
    retry_after: int = 1
    upstream_rate_limited: bool = False
    diagnostic: Any = None
    controller_status: Any = None


class RequestResources:
    """Scoped ownership of acquired resources for one logical request.

    Uses an ExitStack so every acquired lease / reservation / ticket is
    released exactly once however the request settles (success, error,
    early return, disconnect, cancellation). Threaded synchronous
    server: no async cleanup needed.
    """

    def __init__(self) -> None:
        self._stack = contextlib.ExitStack()
        self._lock = threading.Lock()
        self._closed = False
        self.leases: list = []
        self.reservations: list = []
        self.tickets: list = []
        self.notes: Dict[str, Any] = {}
        #: Release failures observed during scope cleanup. Entries are
        #: ``(resource_kind, detail)`` strings -- never credential values
        #: or prompt content. A non-empty list after ``close()`` means a
        #: resource whose release could NOT be confirmed.
        self.release_errors: list = []

    def __enter__(self) -> "RequestResources":
        self._stack.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        # No new registrations once unwinding starts: anything
        # registered during cleanup would leak by definition.
        with self._lock:
            self._closed = True
        return self._stack.__exit__(exc_type, exc, tb)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._stack.close()

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError(
                "cannot register on closed RequestResources: the "
                "request scope already ended; the resource would leak")

    def _record_release(self, kind: str, release: Any) -> None:
        try:
            release()
        except Exception as exc:
            # Never swallow silently: record which KIND failed with a
            # truncated, secret-free detail so operators can see an
            # unconfirmed release. Cleanup itself continues LIFO.
            self.release_errors.append(
                (kind, "%s: %s" % (type(exc).__name__, str(exc)[:200])))

    def register(self, cm: Any) -> Any:
        """Enter any context manager; released at scope exit."""
        with self._lock:
            self._check_open()
            return self._stack.enter_context(cm)

    def register_callback(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        """Register a cleanup callback run LIFO at scope exit."""
        with self._lock:
            self._check_open()
            return self._stack.callback(fn, *args, **kwargs)

    def register_lease(self, lease: Any) -> Any:
        """Register a CredentialLease; released in scope cleanup."""
        with self._lock:
            self._check_open()
            self.leases.append(lease)
            self._stack.callback(
                self._record_release, "credential-lease",
                lease.release)
            return lease

    def register_reservation(self, reservation: Any) -> Any:
        """Register a BudgetReservation; released in scope cleanup.

        Explicit ownership for preflight holds: the hold frees at scope
        exit even when the terminal settlement path is bypassed
        (cancellation, disconnect, unexpected error). Release is
        idempotent, so an explicit ``settle`` beforehand is safe.
        """
        with self._lock:
            self._check_open()
            self.reservations.append(reservation)
            self._stack.enter_context(reservation)
            return reservation

    def register_budget_ownership(
        self, reservation: Any, service: Any
    ) -> "BudgetOwnership":
        """Own one preflight reservation with dispatch-aware cleanup.

        Returns a handle the coordinator drives (``mark_dispatched`` /
        ``mark_settled``). Scope exit settles through the accounting
        service instead of blindly releasing the hold:

        - never dispatched: ``CONFIRMED_NOT_EXECUTED`` (nothing moved);
        - dispatched but unsettled (crash between dispatch and
          settlement): ``UNCERTAIN_EXECUTION`` (conservative liability,
          fail-closed);
        - settled by the coordinator: no-op (idempotent; a retained
          uncertain liability is never released here).

        Cleanup failures are recorded via ``_record_release`` and never
        raised, so one bad settlement cannot mask the request outcome.
        """
        ownership = BudgetOwnership(reservation, service)
        with self._lock:
            self._check_open()
            self.reservations.append(reservation)
            self._stack.callback(
                self._record_release, "budget-ownership",
                ownership.cleanup)
            return ownership


class BudgetOwnership:
    """Explicit owner for one preflight monetary reservation.

    State model (P0-03):

    - ``PRE_DISPATCH``: the hold exists but no physical attempt could
      have dispatched. Scope cleanup proves non-execution.
    - ``DISPATCH_POSSIBLE``: at least one physical attempt dispatched
      (or may have). Scope cleanup retains uncertain liability.
    - ``SETTLED``: the coordinator settled through the accounting
      service (release or retained liability, both durable). Scope
      cleanup is a no-op.

    All transitions are idempotent and thread-safe; repeated cleanup
    can never release a retained uncertain liability.
    """

    PRE_DISPATCH = "pre_dispatch"
    DISPATCH_POSSIBLE = "dispatch_possible"
    SETTLED = "settled"

    def __init__(self, reservation: Any, service: Any) -> None:
        self._reservation = reservation
        self._service = service
        self._lock = threading.Lock()
        self._dispatched = False
        self._settled = False

    @property
    def state(self) -> str:
        """Current ownership state (one of the class constants)."""
        with self._lock:
            if self._settled:
                return self.SETTLED
            if self._dispatched:
                return self.DISPATCH_POSSIBLE
            return self.PRE_DISPATCH

    @property
    def reservation(self) -> Any:
        """The owned preflight reservation."""
        return self._reservation

    def mark_dispatched(self) -> None:
        """Record that dispatch became possible (idempotent)."""
        with self._lock:
            self._dispatched = True

    def mark_settled(self) -> None:
        """Record coordinator settlement (idempotent)."""
        with self._lock:
            self._settled = True

    def cleanup(self) -> None:
        """Scope-exit settlement. Never releases blindly.

        Never dispatched: prove non-execution. Dispatched but
        unsettled: retain uncertain liability (fail-closed). Already
        settled: no-op. Idempotent: a second call after settlement is
        a no-op even when the first cleanup settled.
        """
        with self._lock:
            if self._settled:
                return
            self._settled = True
            dispatched = self._dispatched
        if dispatched:
            self._service.settle(
                self._reservation, "uncertain_execution")
        else:
            self._service.settle(
                self._reservation, "confirmed_not_executed")

def _close_quietly(handle: Any) -> None:
    """Best-effort handle release that never masks the original error."""
    close = getattr(handle, "close", None)
    if callable(close):
        try:
            close()
        except Exception:
            pass


def discard_candidate_handles(
    credential_manager: Any = None,
    accounting_service: Any = None,
    *,
    active: Any = None,
) -> None:
    """Roll back handles acquired for an unpublished candidate.

    Closes ONLY objects the candidate owns solely: a credential
    manager (or accounting ledger) that ``is`` the active
    generation's object is reused infrastructure and is never
    touched. Everything else -- fresh credential stores, freshly
    opened ledgers -- is closed best-effort so a rejected reload
    leaks no connection or ownership claim. Guards, budgets, and
    reservations are shared live state, never closed here.
    """
    active_credential_manager = getattr(active, "credential_manager", None)
    if (credential_manager is not None
            and credential_manager is not active_credential_manager):
        _close_quietly(credential_manager)
    active_service = getattr(active, "accounting_service", None)
    active_ledger = getattr(active_service, "ledger", None)
    if (accounting_service is not None
            and accounting_service is not active_service):
        ledger = getattr(accounting_service, "ledger", None)
        if ledger is not None and ledger is not active_ledger:
            _close_quietly(ledger)


def discard_generation(candidate: Any, active: Any = None) -> None:
    """Dispose a prepared generation that will never be published.

    Stale-conflict losers and manager-rejected candidates die here:
    their solely-owned handles close (see
    :func:`discard_candidate_handles`) while the installed generation
    keeps everything it owned. Published generations are NEVER
    retired here -- requests pin their own generation reference and
    drain naturally, so ``install_generation`` must not close the
    superseded generation's resources underneath live work.
    """
    if candidate is None or candidate is active:
        return
    discard_candidate_handles(
        getattr(candidate, "credential_manager", None),
        getattr(candidate, "accounting_service", None),
        active=active,
    )


def new_logical_request_id() -> str:
    return uuid.uuid4().hex[:16]
