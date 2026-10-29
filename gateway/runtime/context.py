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
    # OPT-IN coordinator-executed transport (FI_GW_COORDINATOR_EXECUTE):
    # one physical attempt goes through the bound provider adapter
    # (adapter-owned serialization + isolated transport) instead of the
    # legacy bare-urllib construction. Retry loop, relay, and settlement
    # stay legacy until the next slice.
    coordinator_execute: bool = False
    source: str = ""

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

    def new_attempt_id(self) -> str:
        return uuid.uuid4().hex[:16]


def new_logical_request_id() -> str:
    return uuid.uuid4().hex[:16]
