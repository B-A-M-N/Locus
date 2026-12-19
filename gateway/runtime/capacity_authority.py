"""Capacity-authority interface (Slice authority-interface).

One Python admission interface behind which two authorities hide:

* :class:`PythonCapacityAuthority` in ``python_capacity_authority.py`` wraps
  the existing local admission path (``handler._admit_request`` /
  ``controller.release``). Zero behavior change; the default execution
  authority. This module retains a lazy compatibility export.
* :class:`GoCapacityAuthority` (in ``go_capacity_client.py``) — talks
  to the Go reservation sidecar over the Unix socket. Fail-closed. The
  operator role lives in ``go_operator_client.py``.

Mode selection (``python`` / ``shadow`` / ``go``) is validated and snapshotted
into the installed runtime generation. Requests use that generation's mode;
the first :func:`resolve_capacity_mode` call for a logical request id then
sticks for its lifetime, including across generation swaps. No mid-request
switching.

``shadow`` means: execute via Python, mirror the verdict to the sidecar
for comparison only (see ``gateway/runtime/concurrency_mirror.py``, which
stays diagnostics-only and never alters a decision).

Configuration (all optional, ``LOCUS_`` prefix):
  LOCUS_CAPACITY_MODE            default mode: python|shadow|go (py default)
  LOCUS_CAPACITY_SOCKET          Go sidecar Unix socket path (go mode)
  LOCUS_CAPACITY_TIMEOUT_S       per-RPC timeout seconds (default 0.25)
"""

from __future__ import annotations

import os
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from gateway.runtime.go_protocol import (
    GONE_SETTLED_CODES,
    OUTCOMES,
)

MODE_ENV = "LOCUS_CAPACITY_MODE"
SOCKET_ENV = "LOCUS_CAPACITY_SOCKET"
TIMEOUT_ENV = "LOCUS_CAPACITY_TIMEOUT_S"

MODE_PYTHON = "python"
MODE_SHADOW = "shadow"
MODE_GO = "go"

_VALID_MODES = (MODE_PYTHON, MODE_SHADOW, MODE_GO)


def go_mode_required(config: Any = None) -> bool:
    """The ONE predicate: is the Go authority the configured default mode?

    Every consumer of this decision (drain fan-out, override publication,
    any future one) asks here instead of re-deriving the rule; a change
    to how the default mode is determined cannot drift across copies.
    Unreadable configuration fails closed to False: the Go plane is
    never assumed on a broken lookup.
    """
    try:
        return configured_default_mode(config) == MODE_GO
    except Exception:
        return False

DEFAULT_TIMEOUT_S = 0.25


def gateway_worker_id() -> str:
    """Stable identity for this gateway process as a capacity worker.

    Distinct from client_id: two gateway processes serving the same
    client must not become the same reservation owner. The sidecar
    additionally binds mutations to the Unix peer (uid, pid); this id
    names the worker in the request identity itself.
    """
    try:
        return "gw-pid-%d" % os.getpid()
    except Exception:
        return "gw-unknown"


class CapacityAuthorityError(Exception):
    """Fail-closed authority failure.

    Raised (never swallowed into an unverified success) when the
    authority cannot prove the outcome: transport failure, timeout,
    version mismatch, ownership mismatch, or an ambiguous release
    whose commit status is unknown.
    """

    def __init__(self, code: str, reason: str = "") -> None:
        super().__init__("%s: %s" % (code, reason))
        self.code = code
        self.reason = reason


class UncertainCapacityAuthorityError(CapacityAuthorityError):
    """An authority operation whose COMMIT STATUS is unknown.

    Subclass of :class:`CapacityAuthorityError`, so every existing
    fail-closed handler still catches it. The distinction it carries:
    the operation was ISSUED and the failure was an unexpected one
    (transport dropped mid-operation, untyped client exception) -- the
    sidecar may have COMMITTED before its acknowledgment was lost. An
    uncertain outcome must never be rolled back (that would destroy an
    override the authority may be enforcing) and never claimed as
    applied: the caller reconciles the durable intent against the
    installed policy instead.
    """

    #: True so callers can distinguish uncertainty from rejection
    #: without an isinstance chain.
    uncertain = True


@dataclass
class CapacityRequest:
    """One admission request. Field names match RequestIdentity (§2)."""

    logical_request_id: str = ""
    attempt_id: str = ""
    attempt_kind: str = "initial"  # initial | retry
    client_id: str = ""
    provider_id: str = ""
    account_id: str = ""
    environment: str = ""
    model_id: str = ""
    target_id: str = ""
    workload_class: str = "foreground"  # foreground | background
    priority: int = 1
    deadline_unix_nano: int = 0
    runtime_generation: int = 0
    policy_generation: int = 0
    idempotency_key: str = ""
    lease_ttl_ms: int = 60000
    # Opaque credential-capacity scope for the Go wire (bucket name or
    # credential-set fingerprint — NEVER secret material). Populated
    # from the local credential slot identity, never the raw key.
    credential_scope: str = ""
    # Authenticated gateway-worker identity (distinct from client_id:
    # different gateway processes serving the same client must not
    # become the same reservation owner). Empty = client is worker.
    worker_id: str = ""
    # ---- local-path-only fidelity (never on the wire) ----
    # These ride the request so PythonAuthority.acquire can call the
    # real ``handler._admit_request`` with the exact kwargs the
    # coordinator passes today. They are deliberately EXCLUDED from
    # identity_fields(): opaque objects must not leak into the Go wire
    # body or the mirror feed. ``credential_id`` stays local-only: the
    # wire carries only ``credential_scope`` (wired as credential_id),
    # the opaque capacity bucket — never secret material.
    credential_id: str = ""
    endpoint: str = ""
    attempt: int = 1  # 1-based physical attempt (initial == 1)
    wait_for_cooldown: bool = False
    # Request-owned logical-request ticket (SharedAdmissionBudget).
    # Passed as ``logical=`` so the shared decide counts exactly one
    # RPM unit per logical request across initial + retry attempts.
    logical_ticket: Any = field(default=None, compare=False, repr=False)
    # RequestLogEntry: carries queue-entry evidence (entered_queue,
    # admission_state, waits). Required for real request-path use.
    log_entry: Any = field(default=None, compare=False, repr=False)
    # Caller-owned dict the admission path fills with the typed
    # rejection/admission diagnostic (rejection_reason,
    # retry_admission_reason, retry_after_seconds, ...).
    result_diagnostic: Optional[Dict[str, Any]] = field(
        default=None, compare=False, repr=False)

    def identity_fields(self) -> Dict[str, Any]:
        return {
            "logical_request_id": self.logical_request_id,
            "attempt_id": self.attempt_id,
            "attempt_kind": self.attempt_kind,
            "client_id": self.client_id,
            "provider_id": self.provider_id,
            "account_id": self.account_id,
            "environment": self.environment,
            "model_id": self.model_id,
            "target_id": self.target_id,
            "workload_class": self.workload_class,
            "priority": self.priority,
            "deadline_unix_nano": self.deadline_unix_nano,
            "runtime_generation": self.runtime_generation,
            "policy_generation": self.policy_generation,
            "idempotency_key": self.idempotency_key,
            "credential_id": self.credential_scope,
            "worker_id": self.worker_id,
        }


@dataclass(frozen=True)
class CapacityBinding:
    """Immutable physical capacity identity for one logical request.

    Pinned once from the validated request plan (via the initial
    ``CapacityRequest``) and stored on the admission holder. Every
    physical attempt — initial and retry — is built from this binding;
    only attempt-specific fields (attempt id/kind, priority, deadline,
    idempotency key, worker identity, and attempt context) may change.
    Retries therefore cannot drift to a different provider, account,
    environment, model, target, endpoint, or credential scope — in
    particular never back to the inbound route alias — and never lose
    the generation pin.
    """

    provider_id: str = ""
    account_id: str = ""
    environment: str = ""
    model_id: str = ""
    target_id: str = ""
    endpoint: str = ""
    credential_scope: str = ""
    client_id: str = ""
    workload_class: str = "foreground"
    runtime_generation: int = 0

    @classmethod
    def from_request(cls, request: "CapacityRequest") -> "CapacityBinding":
        """Pin the binding from a validated admission request."""
        return cls(
            provider_id=str(getattr(request, "provider_id", "") or ""),
            account_id=str(getattr(request, "account_id", "") or ""),
            environment=str(getattr(request, "environment", "") or ""),
            model_id=str(getattr(request, "model_id", "") or ""),
            target_id=str(getattr(request, "target_id", "") or ""),
            endpoint=str(getattr(request, "endpoint", "") or ""),
            credential_scope=str(
                getattr(request, "credential_scope", "") or ""),
            client_id=str(getattr(request, "client_id", "") or ""),
            workload_class=str(
                getattr(request, "workload_class", "") or "foreground"),
            runtime_generation=int(
                getattr(request, "runtime_generation", 0) or 0),
        )

    def _attempt_request(
            self, *, logical_request_id: str, attempt_id: str,
            attempt_kind: str, priority: int,
            deadline_unix_nano: int, idempotency_key: str,
            worker_id: str, attempt: int,
            wait_for_cooldown: bool = False,
            logical_ticket: Any = None, log_entry: Any = None,
            result_diagnostic: Any = None) -> "CapacityRequest":
        return CapacityRequest(
            logical_request_id=logical_request_id,
            attempt_id=attempt_id,
            attempt_kind=attempt_kind,
            client_id=self.client_id,
            provider_id=self.provider_id,
            account_id=self.account_id,
            environment=self.environment,
            model_id=self.model_id,
            target_id=self.target_id,
            workload_class=self.workload_class,
            priority=priority,
            deadline_unix_nano=deadline_unix_nano,
            runtime_generation=self.runtime_generation,
            idempotency_key=idempotency_key,
            credential_id=self.credential_scope,
            credential_scope=self.credential_scope,
            worker_id=worker_id,
            endpoint=self.endpoint,
            attempt=attempt,
            wait_for_cooldown=bool(wait_for_cooldown),
            logical_ticket=logical_ticket,
            log_entry=log_entry,
            result_diagnostic=result_diagnostic,
        )

    def initial_request(
            self, *, logical_request_id: str, worker_id: str,
            priority: int, deadline_unix_nano: int,
            idempotency_key: str, logical_ticket: Any = None,
            log_entry: Any = None,
            result_diagnostic: Any = None) -> "CapacityRequest":
        """Build the first physical attempt from the pinned binding."""
        return self._attempt_request(
            logical_request_id=logical_request_id, attempt_id="a1",
            attempt_kind="initial", priority=priority,
            deadline_unix_nano=deadline_unix_nano,
            idempotency_key=idempotency_key, worker_id=worker_id,
            attempt=1, wait_for_cooldown=False,
            logical_ticket=logical_ticket,
            log_entry=log_entry, result_diagnostic=result_diagnostic)

    def retry_request(
            self, *, logical_request_id: str, attempt: int,
            worker_id: str, priority: int,
            deadline_unix_nano: int, idempotency_key: str,
            wait_for_cooldown: bool = False,
            logical_ticket: Any = None, log_entry: Any = None,
            result_diagnostic: Any = None) -> "CapacityRequest":
        """Build a retry physical attempt from the pinned binding.

        Only attempt identity, priority, deadline, and attempt context
        change. Every capacity-scope field is the pinned value.
        """
        return self._attempt_request(
            logical_request_id=logical_request_id,
            attempt_id="a%d" % int(attempt or 1),
            attempt_kind="retry", priority=priority,
            deadline_unix_nano=deadline_unix_nano,
            idempotency_key=idempotency_key, worker_id=worker_id,
            attempt=int(attempt or 1),
            wait_for_cooldown=wait_for_cooldown,
            logical_ticket=logical_ticket, log_entry=log_entry,
            result_diagnostic=result_diagnostic)

    def matches(self, request: "CapacityRequest") -> bool:
        """True when the request carries exactly this binding."""
        try:
            return self == CapacityBinding.from_request(request)
        except Exception:
            return False


@dataclass
class AcquireResult:
    """Typed acquire outcome. ``ticket`` is opaque to callers."""

    verdict: str = "rejected"  # admitted | queued | rejected
    reason: str = ""
    ticket: Any = None
    reservation_id: str = ""
    queue_token: str = ""
    queue_position: int = -1
    epoch: int = 0


@dataclass
class ReleaseResult:
    settled: bool = False
    duplicate: bool = False


@dataclass
class RenewResult:
    ok: bool = False
    lease_deadline_unix_nano: int = 0
    note: str = ""


@dataclass
class CancelResult:
    removed: int = 0


@dataclass
class AuthoritySnapshot:
    mode: str = MODE_PYTHON
    believed_epoch: int = 0
    detail: Dict[str, Any] = field(default_factory=dict)


#: The outcomes ``cancel_ticket`` reports. This is the SEAM's own
#: vocabulary -- the authority interface's contract, not the wire's --
#: so it is owned here. ("cancelled" also happens to be a wire value;
#: the two are separate contracts and are named separately.)
CANCEL_RESULT_CANCELLED = "cancelled"
CANCEL_RESULT_GONE = "gone"
CANCEL_RESULT_GRANTED = "granted"


class CapacityAuthority(ABC):
    """Single admission interface. Fail-closed: ambiguous ⇒ raise."""

    mode: str = MODE_PYTHON

    @abstractmethod
    def acquire(self, request: CapacityRequest,
                timeout_s: float = 0.0) -> AcquireResult:
        ...

    @abstractmethod
    def wait_grant(self, ticket: Any,
                   timeout_s: float = 0.0,
                   cancel_check: Any = None) -> bool:
        ...

    @abstractmethod
    def cancel(self, request: CapacityRequest,
               queue_token: str = "",
               ticket: Any = None) -> CancelResult:
        ...

    def cancel_ticket(self, request: CapacityRequest,
                      ticket: Any) -> str:
        """Cancel one queued ticket and reconcile a promotion race.

        Returns "cancelled", "gone", or "granted" (caller owns the
        grant). Base default: cancel by ticket, mapping the outcome.
        """
        try:
            self.cancel(request, ticket=ticket)
            return CANCEL_RESULT_CANCELLED
        except CapacityAuthorityError as exc:
            if exc.code in GONE_TICKET_CODES:
                return CANCEL_RESULT_GONE
            raise

    @abstractmethod
    def release(self, ticket: Any, *,
                outcome: str = "succeeded") -> ReleaseResult:
        ...

    @abstractmethod
    def renew(self, ticket: Any,
              additional_ttl_ms: int = 60000) -> RenewResult:
        ...

    @abstractmethod
    def snapshot(self) -> AuthoritySnapshot:
        ...


# ---- mode pinning (per logical request lifetime) ----

_pin_lock = threading.Lock()
_pinned_modes: Dict[str, str] = {}
_default_mode: str = MODE_PYTHON
# Bound on live pins: the holder owns pin lifetime (attach → close at
# terminal settlement) and this dict is only the lookup, but a dropped
# holder (fallback path never calling close) must not grow it without
# bound. Overflow refuses the new registration fail-closed
# (authority_registry_full) instead of evicting a live owner's pin:
# an evicted pin would silently re-author a live request under a
# different authority.
MAX_PINNED_MODES = 4096




def capacity_authority_for(handler: Any,
                           logical_request_id: str = "",
                           mode: Optional[str] = None,
                           *,
                           socket_path: Optional[str] = None,
                           timeout_s: Optional[float] = None,
                           ) -> CapacityAuthority:
    """Return the authority for one logical request (mode pinned).

    Default is the local Python path (zero behavior change); ``go``
    returns the shared sidecar client for the socket domain (see
    ``shared_go_authority``), ``shadow`` executes locally (the
    diagnostics-only mirror in ``concurrency_mirror`` compares votes).
    The mode pins per logical request id: no mid-request switching
    across reload/generation swap.

    Explicit Go mode NEVER silently falls back to Python: when the
    sidecar is unreachable the shared-client probe raises
    CapacityAuthorityError("socket_down", ...) here, at selection
    time, and every later RPC failure also raises.

    The factory lives with the seam it selects from, so every consumer
    (the request path, the batch headroom guard) depends on the
    authority interface rather than on the coordinator that first needed
    it.

    The GO client is the RUNTIME's client: the composition created it
    and the runtime carries it, so the request path is handed the same
    client the runtime publishes with instead of looking one up.
    """
    pinned = resolve_capacity_mode(logical_request_id or "",
                                   default=mode)
    if pinned == MODE_GO:
        application = getattr(
            getattr(handler, "server", None), "application", None)
        if application is None:
            runtime = getattr(handler, "runtime", None)
        else:
            # An attached application is the authority boundary. If its
            # runtime is absent, never consult a potentially stale handler
            # mirror; the shared Go client below remains the only fallback.
            runtime = getattr(application, "runtime", None)
        client = getattr(runtime, "go_capacity_client", None)
        if client is not None:
            return client
        from gateway.runtime.capacity_registry import shared_go_authority
        return shared_go_authority(socket_path=socket_path,
                                   timeout_s=timeout_s)
    # MODE_SHADOW executes locally; mirroring stays diagnostics-only.
    _ = MODE_SHADOW
    from gateway.runtime.python_capacity_authority import PythonCapacityAuthority
    return PythonCapacityAuthority(handler)

def go_authority_snapshot(runtime: Any = None) -> Dict[str, Any]:
    """The live sidecar's snapshot detail.

    The runtime owns the authority client, so the runtime reads it and
    hands the observability package a reader. Raises when the sidecar
    cannot be reached; the caller degrades that to an unknown, blocking
    readiness section.
    """
    client = getattr(runtime, "go_capacity_client", None)
    if client is None:
        raise CapacityAuthorityError(
            "socket_down", "no capacity authority client is available")
    return dict(getattr(client.snapshot(), "detail", None) or {})


def go_authority_recovery_report(runtime: Any = None
                                 ) -> Optional[Dict[str, Any]]:
    """The startup liability recovery report, when there is one.

    A retained liability is one the new process could not prove is
    gone: it is restored into live ownership, and an operator must be
    able to see that the journal still holds unresolved liability.

    The report comes from the runtime's own client, so the reader
    cannot read a DIFFERENT authority's recovery state.
    """
    client = getattr(runtime, "go_capacity_client", None)
    if client is None:
        return None
    report = getattr(client, "_liability_recovery_report", None)
    return report if isinstance(report, dict) else None

def configured_default_mode(config: Any = None) -> str:
    """Return the configured mode, preferring an installed config snapshot.

    An explicitly set but unknown value raises instead of silently
    selecting a different scheduler: a misspelled authoritative mode
    must fail validation, not run the wrong authority. Environment access is
    retained for legacy callers that have no configuration snapshot.
    """
    if config is not None:
        configured = getattr(config, "capacity_authority_mode", None)
        if configured is not None:
            mode = str(configured).strip().lower()
            if mode not in _VALID_MODES:
                raise ValueError(
                    "invalid configured capacity mode %r: expected one of %s" %
                    (configured, sorted(_VALID_MODES)))
            return mode
    try:
        raw = os.environ.get(MODE_ENV, None)
    except Exception:
        return MODE_PYTHON
    if raw is None or not raw.strip():
        return MODE_PYTHON
    mode = raw.strip().lower()
    if mode not in _VALID_MODES:
        raise ValueError(
            "invalid %s=%r: expected one of %s" % (
                MODE_ENV, raw, sorted(_VALID_MODES)))
    return mode


def resolve_capacity_mode(logical_request_id: str = "",
                          default: Optional[str] = None) -> str:
    """Pin and return this logical request's authority mode.

    The first call for a logical id records the mode; every later call
    returns the pinned value even if env/generation changed, so a
    request never switches authority mid-lifetime. Empty ids (no
    logical scope) always return the current default without pinning.
    """
    if not logical_request_id:
        mode = default or configured_default_mode()
        if mode not in _VALID_MODES:
            raise ValueError(
                "invalid capacity mode %r: expected one of %s" % (
                    mode, sorted(_VALID_MODES)))
        return mode
    with _pin_lock:
        pinned = _pinned_modes.get(logical_request_id)
        if pinned is not None:
            return pinned
        mode = default or configured_default_mode()
        if mode not in _VALID_MODES:
            raise ValueError(
                "invalid capacity mode %r: expected one of %s" % (
                    mode, sorted(_VALID_MODES)))
        if len(_pinned_modes) >= MAX_PINNED_MODES:
            # Never evict a live owner's pin to make room: refuse the
            # new registration instead of silently re-authoring an
            # active request under a different authority.
            raise CapacityAuthorityError(
                "authority_registry_full",
                "too many pinned authority modes; "
                "release settled requests first")
        _pinned_modes[logical_request_id] = mode
        return mode


def pinned_capacity_mode(logical_request_id: str) -> Optional[str]:
    """Currently pinned mode for a logical id, or None."""
    with _pin_lock:
        return _pinned_modes.get(logical_request_id)


def release_pinned_mode(logical_request_id: str) -> None:
    """Drop the pin at logical-request settlement. Never raises."""
    if not logical_request_id:
        return
    try:
        with _pin_lock:
            _pinned_modes.pop(logical_request_id, None)
    except Exception:
        pass


def reset_pinned_modes() -> None:
    """Test-only: clear all pins."""
    with _pin_lock:
        _pinned_modes.clear()


#: The rejections that prove a ticket is GONE: the wire's "already
#: settled" vocabulary (one owner, in ``gateway/runtime/go_protocol.py``)
#: plus this seam's own local "unknown_ticket". The batch package reads
#: this set through the seam -- it may depend on the authority
#: INTERFACE, not on the wire module -- so the two answer "is this
#: cancellation proven terminal?" with one answer.
GONE_TICKET_CODES = frozenset(GONE_SETTLED_CODES) | {"unknown_ticket"}


def _is_go_ticket(ticket: Any) -> bool:
    """Whether this handle was issued by the Go sidecar client.

    Lazy import: the client modules import this module at load
    time, so an eager import would cycle.
    """
    try:
        from gateway.runtime.go_capacity_types import GoTicket
    except Exception:
        return False
    return isinstance(ticket, GoTicket)




def __getattr__(name: str) -> Any:
    """Preserve the historical adapter import without owning its implementation."""
    if name == "PythonCapacityAuthority":
        from gateway.runtime.python_capacity_authority import PythonCapacityAuthority
        return PythonCapacityAuthority
    raise AttributeError(name)
