"""Request-scoped admission ticket ownership."""
from __future__ import annotations

import inspect
import threading
import time
from typing import Any, Optional

from gateway.runtime.capacity_authority import (
    CapacityAuthority,
    CapacityAuthorityError,
    capacity_authority_for,  # noqa: F401 - re-exported for existing importers
    gateway_worker_id,
    release_pinned_mode,
    resolve_capacity_mode,
)
from gateway.runtime.go_protocol import OUTCOMES
from gateway.runtime.concurrency_mirror import get_mirror, note_python_decision
from gateway.go_lease_supervisor import (
    GoLeaseSupervisor as _GoLeaseSupervisor,
)


def _accepts_park_bounds(hook: Any) -> bool:
    """Whether a retry-transition hook can receive the park bounds.

    The transition hook is duck-typed: the server's wrapper accepts
    ``cancel_check`` and ``retry_deadline_s``, but a handler (or a test
    double) may define a no-argument hook.  Inspect the signature rather
    than guessing, so an existing no-arg hook keeps working and a
    bounds-aware hook receives them.

    A hook whose signature cannot be inspected (a C builtin, or a
    ``**kwargs``-less callable with an opaque signature) is treated as
    NOT accepting the bounds: the server's wrapper is the only hook in
    production, and it accepts them.
    """
    try:
        signature = inspect.signature(hook)
    except (TypeError, ValueError):
        return False
    for parameter in signature.parameters.values():
        if parameter.kind is inspect.Parameter.VAR_KEYWORD:
            return True
        if parameter.name in ("cancel_check", "retry_deadline_s"):
            if parameter.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD,
                                  inspect.Parameter.KEYWORD_ONLY):
                return True
    return False


class AdmissionHolder:
    """Owns one logical request's current admission ticket.

    Tracks the live ticket, the priority it was admitted with, and
    release status. Shared by the accept path (initial attach), the
    coordinator retry loop (release before wait, re-admit after),
    and the request finally (release whatever is still held).
    """

    #: Retry priority: fresh requests keep preference, retries age
    #: into P1 so they cannot starve indefinitely (legacy parity).
    RETRY_PRIORITY = 1

    def __init__(self, handler: Any, *, client: str,
                 route_model: str, priority: int,
                 capacity_mode: str = "python",
                 logical_request_id: str = "",
                 admission_controller: Any = None) -> None:
        self._handler = handler
        self._pinned_controller = admission_controller
        self.client = client
        self.route_model = route_model
        self.priority = priority
        # Authority mode pinned for this logical request's lifetime.
        # The holder owns the pin: attach() pins it (explicit value
        # wins, else the pinned default), close_logical() releases it
        # at terminal settlement. A reload/generation swap mid-request
        # can never switch the execution authority underneath it —
        # reacquire() refuses on divergence instead.
        self.capacity_mode = capacity_mode or "python"
        # Logical request id this holder's pin belongs to. Recorded at
        # attach from the request-owned logical ticket; empty on the
        # legacy path (no shared budget, per-attempt counting).
        # The plan owns this identity even when shared admission is disabled
        # and its optional logical-budget ticket is absent. The authority pin
        # is still request-scoped and must be released at terminal settlement.
        self.logical_request_id = str(logical_request_id or "")
        self.provider: Optional[str] = None
        self.account: Optional[str] = None
        self.credential_identity = ""
        self.ticket: Any = None
        self.released = True
        # Request-owned logical-request ticket (one RPM unit per
        # logical request). Picked up from the initial admission
        # event; retried re-admissions pass the SAME ticket so the
        # shared budget never counts another unit. None on the
        # legacy path (no shared budget), where per-attempt
        # counting is unchanged.
        self.logical_ticket: Any = None
        # P1-02: unconfirmed-release diagnostics. ``release_error``
        # keeps the most recent controller failure (None after a
        # confirmed release); ``release_attempts`` counts every
        # controller call so operators can tell an idempotent
        # already-released no-op (no new attempt) from a retried
        # failure.
        self.release_attempts = 0
        self.release_error: Any = None
        # Retry-budget slot held for the CURRENT physical attempt,
        # or None. Only retry attempts hold one (recorded via
        # ``note_retry_slot`` after the coordinator binds a
        # re-admitted attempt to the shared retry budget); original
        # attempts never do. Released exactly once alongside the
        # ticket in ``release``/``close_logical``.
        self._retry_budget_provider: Any = None
        # Immutable capacity binding pinned from the initial grant
        # request at attach (first wins). Every retry physical
        # attempt is built from this binding; a missing binding
        # refuses re-admission fail-closed. ``bound_policy_revision``
        # records the grant's policy generation for publication
        # divergence checks.
        self.capacity_binding: Any = None
        # Shadow mode keeps the same immutable destination binding for
        # initial and retry observations; it never owns admission state.
        self.shadow_capacity_request: Any = None
        # D-2: request-owned half-open circuit probe claim. Taken by
        # the Go admission path before the sidecar acquire (the health
        # gate is read-only and never consumes a probe slot), adopted
        # here from the ticket, and released EXACTLY ONCE on a terminal
        # path. None on the Python path, where the physical reservation
        # path owns the claim instead.
        self.circuit_probe_claim: Any = None
        self.bound_policy_revision: int = 0
        # Lease supervision (Go mode). A Go reservation's lease is the
        # authority's record that the permit is still held. The default
        # lease is short (60s) and a streaming request can outlive it,
        # so a request-owned supervisor renews the lease while the work
        # is executable. The supervisor is owned by THIS holder and is
        # stopped at terminal settlement, so it can never race a later
        # renewal against a released grant.
        self._lease_supervisor: Any = None
        self._lease_uncertain: bool = False
        self._lease_renewals: int = 0

    @property
    def held(self) -> bool:
        return self.ticket is not None and not self.released

    def controller(self) -> Any:
        """The live admission controller (capacity is live state)."""
        if self._pinned_controller is not None:
            return self._pinned_controller
        return self._handler._ctl()

    def queue_wait_s(self) -> float:
        """Configured queue-wait bound for re-admission timeouts."""
        if self._pinned_controller is not None:
            return self._handler._effective_queue_wait_seconds(
                controller=self._pinned_controller)
        return self._handler._effective_queue_wait_seconds()

    def attach(self, ticket: Any,
               capacity_mode: Optional[str] = None) -> None:
        """Take ownership of an already-acquired ticket.

        ``capacity_mode`` pins this logical request's execution
        authority explicitly (the plan/authority path passes it);
        when absent the mode resolves from the current default and
        pins on first use. Either way the mode is recorded on the
        holder AND pinned in the registry, and close_logical()
        releases that pin at terminal settlement — the module-global
        dict is only the lookup, never the lifetime owner.
        """
        self.ticket = ticket
        self.released = False
        # Adopt the request-owned half-open probe claim (Go mode). The
        # ticket carries it from the admission path; the holder becomes
        # its single owner and releases it at terminal settlement.
        try:
            _claim = getattr(ticket, "_circuit_probe_claim", None)
        except Exception:
            _claim = None
        if _claim is not None:
            self.circuit_probe_claim = _claim
        try:
            carried = getattr(ticket, "_logical_ticket", None)
        except Exception:
            carried = None
        logical_id = ""
        try:
            logical_id = str(getattr(carried, "request_id", "") or
                             getattr(carried, "logical_request_id", "")
                             or "")
        except Exception:
            logical_id = ""
        # A ticket that carries no budget metadata (e.g. a GoTicket,
        # whose identity lives in the sidecar) must not wipe the
        # holder's request-pinned values: keep existing fields unless
        # the ticket supplies non-empty ones.
        if logical_id:
            self.logical_request_id = logical_id
        # First pin wins: if a pin already exists for this logical id
        # (e.g. the authority selected the mode at acquire time), the
        # holder follows it so the request can never run under two
        # authorities. An explicit mode — or the holder's own
        # construction-time mode from the plan — seeds the pin when
        # absent.
        seed = (capacity_mode if capacity_mode is not None
                else (self.capacity_mode or None))
        try:
            self.capacity_mode = resolve_capacity_mode(
                logical_id, default=seed)
        except Exception:
            if seed is not None:
                self.capacity_mode = seed
            else:
                self.capacity_mode = "python"
        if carried is not None:
            self.logical_ticket = carried
        _provider = getattr(ticket, "_budget_provider", None)
        if _provider is not None:
            self.provider = _provider
        _account = getattr(ticket, "_budget_account", None)
        if _account is not None:
            self.account = _account
        _credential = getattr(ticket, "_budget_credential", "")
        if _credential:
            self.credential_identity = _credential
        _target_key = getattr(ticket, "_budget_target_key", None)
        if _target_key is not None:
            self.target_key = _target_key
        _endpoint = getattr(ticket, "_budget_endpoint", None)
        if _endpoint is not None:
            self.endpoint = _endpoint
        # Go-issued tickets carry the pinned grant request instead of
        # budget metadata: adopt the request's immutable identity so
        # retry reacquire runs under the same scopes and close
        # releases the right mode pin. Existing (non-empty) holder
        # values still win — a ticket never overwrites pinned state
        # with blanks.
        try:
            _grant = getattr(ticket, "_grant_request", None)
        except Exception:
            _grant = None
        if _grant is not None:
            try:
                _gid = str(getattr(_grant, "logical_request_id",
                                   "") or "")
            except Exception:
                _gid = ""
            if _gid and not self.logical_request_id:
                self.logical_request_id = _gid
            for _attr, _field in (
                    ("provider", "provider_id"),
                    ("account", "account_id"),
                    ("credential_identity", "credential_scope")):
                try:
                    _val = str(getattr(_grant, _field, "") or "")
                except Exception:
                    _val = ""
                if _val and not getattr(self, _attr, ""):
                    setattr(self, _attr, _val)
        # Pin the immutable capacity binding from the initial grant
        # request (first wins): every later physical attempt is built
        # from this binding, never re-derived from route state.
        if _grant is not None and self.capacity_binding is None:
            try:
                from gateway.runtime.capacity_authority import (
                    CapacityBinding as _CapacityBinding,
                )
                self.capacity_binding = _CapacityBinding.from_request(
                    _grant)
                try:
                    self.bound_policy_revision = int(
                        getattr(_grant, "policy_generation", 0) or 0)
                except (TypeError, ValueError):
                    pass
            except Exception:
                pass
        if self.capacity_mode == "shadow":
            try:
                _shadow_binding = getattr(
                    ticket, "_shadow_capacity_binding", None)
                if _shadow_binding is not None:
                    self.capacity_binding = _shadow_binding
            except Exception:
                pass
        # Start lease supervision for an EXECUTABLE Go reservation. A
        # queued ticket holds no lease to renew, and the Python path has
        # no Go lease at all.
        self._maybe_start_lease_supervisor(ticket)

    def _maybe_start_lease_supervisor(self, ticket: Any) -> None:
        """Start the lease supervisor for an executable Go reservation.

        Only a Go-mode holder with an ADMITTED reservation (one that
        names a reservation id) can have a lease to renew. A queued
        ticket is not executable and holds no lease.
        """
        try:
            if str(self.capacity_mode or "") != "go":
                return
            reservation_id = str(getattr(ticket, "reservation_id", "") or "")
            if not reservation_id:
                return
            authority = getattr(ticket, "_authority", None)
            if authority is None:
                return
            renew = getattr(authority, "renew", None)
            if not callable(renew):
                return
            interval_s = 20.0
            try:
                lease_ms = int(getattr(ticket, "lease_ttl_ms", 0) or 0)
            except (TypeError, ValueError):
                lease_ms = 0
            if lease_ms > 0:
                # Renew well before the deadline, with margin for IPC
                # latency and clock skew.
                interval_s = max(1.0, (lease_ms / 1000.0) / 3.0)
            supervisor = _GoLeaseSupervisor(
                self, authority, ticket, interval_s=interval_s,
                additional_ttl_ms=(lease_ms or 60000))
            self._lease_supervisor = supervisor
            supervisor.start()
        except Exception:
            # A supervision fault never fails the admission: the
            # request proceeds and its settlement stays authoritative.
            self._lease_supervisor = None

    def stop_lease_supervisor(self) -> None:
        """Stop lease supervision. Idempotent.

        Called at terminal settlement so a renewal can never race a
        released grant.

        The uncertainty an ambiguous renewal observed is RETAINED on
        the holder: discarding the supervisor must not discard the
        fact that the lease's health became unknown. A renewal still
        in flight after the bounded wait also makes the lease
        uncertain, and the holder waits (bounded) for it so the
        settlement path does not release a grant while a renewal RPC
        is still running against it.
        """
        supervisor = self._lease_supervisor
        self._lease_supervisor = None
        if supervisor is None:
            return
        try:
            supervisor.stop()
        except Exception:
            self._lease_uncertain = True
            return
        try:
            if supervisor.uncertain:
                self._lease_uncertain = True
        except Exception:
            self._lease_uncertain = True
        try:
            # Do not release the grant while a renewal RPC is still in
            # flight against it.
            settled = supervisor.wait_for_renewal(
                timeout_s=float(getattr(supervisor, "_join_timeout_s", 2.0)))
        except Exception:
            self._lease_uncertain = True
            return
        if not settled:
            # The bounded wait TIMED OUT with a renewal still in
            # flight. The lease's health is unknown: the renewal may
            # still be running against a grant that is about to be
            # released. The uncertainty is RETAINED on the holder --
            # a bounded wait that merely timed out never establishes
            # synchronization.
            self._lease_uncertain = True

    @property
    def lease_uncertain(self) -> bool:
        """Whether the Go lease's health is no longer confidently known.

        A failed renewal is ambiguous: the lease may or may not have
        been extended. This never means the upstream work stopped.
        """
        supervisor = self._lease_supervisor
        if supervisor is not None:
            try:
                if supervisor.uncertain:
                    return True
            except Exception:
                pass
        return bool(self._lease_uncertain)

    def acquire_execution_for_retry(self, *, cancel_check: Any = None,
                                      deadline_s: Any = None
                                      ) -> Optional[str]:
        """Take the local execution slot for a re-admitted Go retry.

        The retry thread parked in the ingress pool during backoff
        (``release(transition=True)``); the fresh Go grant alone does
        not authorize dispatch. This runs the shared grant handoff
        (``_on_admission_granted``): release ingress, acquire a bounded
        execution slot, and only then allow transport dispatch.

        Returns None when the slot is held. On any failure the fresh
        grant is settled (cancelled when the client is gone, else
        failed) and the reason is returned — the caller must abandon
        without dispatch. Never acquires a second slot: the retry
        holds no execution slot at this point by construction.
        """
        if getattr(self, "capacity_mode", "python") != "go":
            return None
        # Stop lease supervision FIRST: a renewal must never race the
        # release of the grant it renews.
        self.stop_lease_supervisor()
        if not self.held:
            return "no_grant_held"
        from gateway.runtime.capacity_authority import _is_go_ticket
        try:
            _go_held = _is_go_ticket(self.ticket)
        except Exception:
            _go_held = False
        if not _go_held:
            return "not_a_go_grant"
        hook = getattr(self._handler, "_on_admission_granted", None)
        if not callable(hook):
            try:
                self.release(cancelled=False, transition=False,
                             outcome="failed")
            except Exception:
                pass
            return "execution_handoff_unavailable"
        try:
            hook(cancel_check=cancel_check, deadline_s=deadline_s)
        except Exception as exc:
            _reason = str(getattr(exc, "reason", "") or "")
            try:
                from gateway.runtime.server import ExecutionHandoffError
                _typed = isinstance(exc, ExecutionHandoffError)
            except Exception:
                _typed = False
            _cancelled = (
                _reason == "client_disconnected"
                or "disconnect" in type(exc).__name__.lower())
            try:
                self.release(cancelled=_cancelled,
                             transition=False,
                             outcome=("cancelled" if _cancelled
                                      else "failed"))
            except Exception:
                pass
            if _cancelled:
                return "client_disconnected"
            if _typed and _reason:
                return _reason
            return "execution_capacity"
        return None

    def release_circuit_probe_claim(self) -> None:
        """Release this holder's half-open probe claim exactly once.

        The claim is request-owned: the Go admission path took it
        before the sidecar acquire, the holder adopted it at attach,
        and the holder releases it here. Every terminal path (dispatch
        result, admission failure, cancellation, timeout, settlement)
        routes through it, so the circuit's single half-open probe slot
        is never stranded and never double-released.
        """
        claim = getattr(self, "circuit_probe_claim", None)
        if claim is None:
            return
        self.circuit_probe_claim = None
        try:
            controller = self.controller()
        except Exception:
            return
        try:
            controller.release_circuit_probe(claim)
        except Exception:
            pass

    def go_dispatch_health_reason(self) -> str:
        """Health-only recheck for the final send boundary (Go mode only).

        Returns ``""`` in Python mode (the legacy controller path owns
        that decision) and the provider-health refusal otherwise. Never
        raises; a gate fault fails closed as
        ``provider_health_unavailable``. Never consults capacity.

        The identity checked here is the PINNED executable one, taken
        from the immutable ``CapacityBinding`` — never the inbound
        route alias. The initial Go admission already gates on the
        resolved executable identity (``target_model`` /
        ``target_provider`` / ``target_account`` / ``target_endpoint``
        / ``target_k``); deriving this second check from
        ``self.route_model`` could resolve a DIFFERENT circuit when the
        caller-facing alias differs from the executable model, so the
        two checks would disagree about the same physical target. A
        request with no pinned binding cannot name its physical
        identity at all and fails closed.
        """
        if getattr(self, "capacity_mode", "python") != "go":
            return ""
        try:
            controller = self.controller()
        except Exception:
            return "provider_health_unavailable"
        binding = getattr(self, "capacity_binding", None)
        if binding is None:
            # No pinned identity: the gate cannot resolve the physical
            # target. Fail closed rather than checking the alias.
            return "provider_health_unavailable"
        try:
            return controller.provider_health_gate(
                getattr(self, "client", "") or "",
                int(getattr(self, "priority", 1) or 1),
                str(getattr(binding, "model_id", "") or ""),
                provider=str(getattr(binding, "provider_id", "") or ""),
                account=str(getattr(binding, "account_id", "") or ""),
                endpoint=str(getattr(binding, "endpoint", "") or ""),
                target_key=str(getattr(binding, "target_id", "") or ""),
                probe_claim=getattr(self, "circuit_probe_claim", None),
                ) or ""
        except Exception:
            return "provider_health_unavailable"

    def release(self, *, cancelled: bool = False,
                transition: bool = True,
                cancel_check: Any = None,
                retry_deadline_s: Any = None,
                outcome: Any = None) -> None:
        """Release the held ticket; optionally run the retry transition.

        Two independent concerns.  Concern A -- the admission-ticket
        release -- is idempotent and fail-closed and always runs: the
        holder is marked released only after the controller confirms the
        release.  A controller failure keeps the ticket attached
        (``held`` stays True) and raises after recording ``release_error``.

        Concern B -- the retry worker transition -- runs only when
        ``transition`` is True (the retry path, before a backoff/cooldown
        wait): it releases the execution slot and re-acquires an ingress
        slot (bounded, shutdown-aware) so the thread parks in the ingress
        pool during the wait.  Final settlement calls this with
        ``transition=False`` so it NEVER re-acquires ingress capacity and
        can never block on it -- the worker slot, if any, is balanced by
        the terminal execution cleanup, not here.

        ``cancel_check`` and ``retry_deadline_s`` bound that ingress
        park.  The retry caller owns both (it already consults them for
        the backoff and the re-admission), so passing them here lets the
        park end promptly on client cancellation or an exhausted retry
        budget instead of waiting out the pool.  Both are optional: when
        they are absent the server's transition hook falls back to the
        handler's own disconnect probe, and shutdown still bounds the
        park.

        The two concerns are independently correct: a transition fault
        after the ticket release propagates (observable -- defect 5) while
        the ticket release has already committed exactly once; it is never
        swallowed and never undoes that committed release.  When the
        handler class was not wrapped (unit tests without
        ``BoundedThreadingHTTPServer``), ``_on_admission_released`` is
        absent and concern B is a no-op.
        """
        if not self.held:
            return
        self.release_attempts += 1
        if self.capacity_mode == "go":
            # Authoritative-go path: the held ticket is a GoTicket issued
            # by the sidecar; settle it through the pinned authority, never
            # the Python controller (one authority owns the grant).
            from gateway.runtime.capacity_authority import _is_go_ticket
            if not _is_go_ticket(self.ticket):
                raise CapacityAuthorityError(
                    "ownership_mismatch",
                    "go mode holds a non-Go ticket")
            authority = capacity_authority_for(
                self._handler,
                logical_request_id=self.logical_request_id,
                mode="go")
            if outcome is None:
                outcome = "cancelled" if cancelled else "succeeded"
            if outcome not in OUTCOMES:
                raise CapacityAuthorityError(
                    "invalid_request",
                    "bad release outcome %r" % (outcome,))
            authority.release(self.ticket, outcome=outcome)
            self.released = True
            self.release_error = None
            # Terminal settlement of the physical attempt: the
            # request's half-open probe claim ends with it, exactly
            # once, so the circuit's single probe slot is not
            # stranded by a settled request.
            self.release_circuit_probe_claim()
            # Concern B still applies in go mode: the execution slot
            # belongs to the local worker pool, not the authority.
            # Fall through to the retry worker transition below; final
            # settlement (transition=False) returns there. The Python
            # retry-budget slot is never acquired in go mode, so there
            # is nothing to return here.
            if not transition:
                return
            release_hook = getattr(self._handler,
                                   "_on_admission_released", None)
            if callable(release_hook):
                if _accepts_park_bounds(release_hook):
                    release_hook(cancel_check=cancel_check,
                                 retry_deadline_s=retry_deadline_s)
                else:
                    release_hook()
            return
        try:
            self.controller().release(
                self.client, self.priority, self.route_model,
                cancelled=cancelled, ticket=self.ticket)
        except Exception as exc:
            self.release_error = exc
            raise
        self.released = True
        self.release_error = None
        self._release_retry_slot()
        if not transition:
            return
        # Retry worker transition.  The ticket is already released exactly
        # once; a fault here is observable and any held slot is balanced by
        # the terminal execution cleanup.  Never swallowed.
        release_hook = getattr(self._handler, "_on_admission_released", None)
        if callable(release_hook):
            # The hook is duck-typed: the server's transition wrapper
            # accepts the park bounds, but a handler may define a
            # no-argument hook.  Pass the bounds only when the hook can
            # take them, so an existing no-arg hook keeps working.
            if _accepts_park_bounds(release_hook):
                release_hook(cancel_check=cancel_check,
                             retry_deadline_s=retry_deadline_s)
            else:
                release_hook()

    def note_retry_slot(self, provider: str) -> None:
        """Record one held retry-budget slot for the current attempt.

        Called by the coordinator right after the shared budget grants
        the slot for a re-admitted retry. Exactly-once per attempt:
        the slot is released alongside the ticket (see
        ``_release_retry_slot``). If a stale record is somehow still
        present, its slot is returned first so the budget stays
        balanced.
        """
        previous = self._retry_budget_provider
        self._retry_budget_provider = provider or ""
        if previous is not None:
            self._return_retry_slot(previous)

    def _release_retry_slot(self) -> None:
        """Return any held retry-budget slot. Never raises."""
        previous = self._retry_budget_provider
        self._retry_budget_provider = None
        if previous is None:
            return
        self._return_retry_slot(previous)

    def _return_retry_slot(self, provider: str) -> None:
        """Best-effort slot return to the shared budget. Never raises.

        A budget that cannot be reached leaks the slot in the safe
        (fail-closed) direction: fewer retries, while the minimum
        concurrency floor still preserves progress. The holder flag
        is already cleared by the caller, so accounting stays
        exactly-once from this side.
        """
        try:
            budget = getattr(self.controller(), "shared_budget", None)
        except Exception:
            budget = None
        if budget is None:
            return
        release = getattr(budget, "release_retry_slot", None)
        if not callable(release):
            return
        try:
            release(provider)
        except Exception:
            pass

    def stash_stranded_shared(self) -> bool:
        """Keep a still-charged shared reservation reachable for reclaim.

        Terminal-settlement use only: when the final ticket release
        faults BEFORE the shared budget commits, the local counters
        are already rolled back but the gateway-wide slot stays
        charged, and the ticket handle lives only on this holder --
        which the caller drops after the propagating failure. Hand
        the reservation to the controller's stranded stash (a
        reachable owner holding NO capacity accounting of its own) so
        the next ``_admit`` drain or ``reconcile_shared_reservations``
        re-releases it through the budget's own exactly-once path.
        The budget's ``_released`` guard keeps a later retry of this
        holder safe: whichever path commits first wins, the other is
        a no-op. Never raises; returns whether anything was stashed.
        """
        ticket = self.ticket
        if ticket is None or getattr(ticket, "_released", False):
            return False
        reservation = getattr(ticket, "_shared_reservation", None)
        if reservation is None or getattr(reservation, "_released", False):
            return False
        try:
            controller = self.controller()
        except Exception:
            return False
        stash = getattr(controller, "_stash_stranded_shared", None)
        if not callable(stash):
            return False
        try:
            stash(reservation)
        except Exception:
            return False
        return True

    def close_logical(self) -> None:
        """Close the request-owned logical ticket, if any.

        Called once when the logical request finally settles
        (see ``settle_delegation``): marks the ticket closed on
        the shared budget that issued it. Never raises; physical
        capacity was already released and log completion must
        not depend on this bookkeeping.

        Terminal settlement also releases this holder's authority-mode
        pin: the holder owns the pin lifetime (attach → close), so a
        settled request stops occupying the pin registry.
        """
        ticket = self.logical_ticket
        self.logical_ticket = None
        # The request settled: stop lease supervision so no renewal can
        # race the released grant.
        self.stop_lease_supervisor()
        self._release_retry_slot()
        # The logical request has settled: any half-open probe claim
        # this holder still owns is released exactly once. This is the
        # backstop for paths that settle without a physical release
        # (rejected admission, client disconnect before dispatch).
        self.release_circuit_probe_claim()
        try:
            if ticket is None:
                return
            try:
                budget = getattr(
                    self.controller(), "shared_budget", None)
            except Exception:
                budget = None
            if budget is None:
                return
            try:
                budget.complete_logical_request(ticket)
            except Exception:
                pass
        finally:
            try:
                if self.logical_request_id:
                    release_pinned_mode(self.logical_request_id)
            except Exception:
                pass
            self.logical_request_id = ""

    def reacquire(self, *, timeout_s: float,
                  wait_for_cooldown: bool, attempt: int,
                  log_entry: Any = None,
                  cancel_check: Any = None,
                  result_diagnostic: Any = None) -> Any:
        """Re-enter admission for a retry at the retry priority.

        Returns the new ticket, or None when re-admission fails
        (diagnostic carries the typed reason). On success the holder
        owns the new ticket; on failure the old (released) ticket
        stays released -- no phantom ownership.
        """
        if result_diagnostic is None:
            result_diagnostic = {}
        # Fail closed on a mid-request authority switch: the mode pinned
        # at attach must still be the mode now (e.g. across a config
        # reload or generation swap). resolve returns the pin, so any
        # divergence here means the pin was lost — refuse re-admission
        # rather than executing under a different authority.
        try:
            derived = str(
                getattr(self.logical_ticket, "request_id", "") or
                getattr(self.logical_ticket, "logical_request_id",
                        "") or "")
            pinned_now = resolve_capacity_mode(
                self.logical_request_id or derived)
            if getattr(self, "capacity_mode", pinned_now) != pinned_now:
                result_diagnostic["rejection_reason"] = \
                    "authority_mode_changed"
                return None
        except Exception:
            pass
        admit_kwargs = {
            "timeout": timeout_s,
            "attempt": attempt,
            "wait_for_cooldown": wait_for_cooldown,
            "result_diagnostic": result_diagnostic,
            "logical": self.logical_ticket,
            "provider": self.provider,
            "account": self.account,
            "credential": self.credential_identity,
        }
        try:
            import inspect
            sig = inspect.signature(self._handler._admit_request)
            has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
            if (self._pinned_controller is not None
                    and (has_varkw or "controller" in sig.parameters)):
                admit_kwargs["controller"] = self._pinned_controller
            if (has_varkw or "target_key" in sig.parameters) and self.target_key:
                admit_kwargs["target_key"] = self.target_key
            if (has_varkw or "endpoint" in sig.parameters) and self.endpoint:
                admit_kwargs["endpoint"] = self.endpoint
        except Exception:
            pass
        if self.capacity_mode == "shadow" and self.capacity_binding is not None:
            try:
                import time as _time
                try:
                    effective_timeout = (
                        self._handler._effective_queue_wait_seconds(
                            timeout_s, controller=self._pinned_controller))
                except (AttributeError, TypeError, ValueError):
                    effective_timeout = float(timeout_s or 0.0)
                effective_timeout = max(0.0, float(effective_timeout))
                admit_kwargs["timeout"] = effective_timeout
                deadline = 0
                if effective_timeout > 0:
                    deadline = (_time.time_ns()
                                + int(effective_timeout * 1_000_000_000))
                self.shadow_capacity_request = (
                    self.capacity_binding.retry_request(
                        logical_request_id=self.logical_request_id,
                        attempt=int(attempt or 1),
                        worker_id=gateway_worker_id(),
                        priority=self.RETRY_PRIORITY,
                        deadline_unix_nano=deadline,
                        idempotency_key="py-%s-a%d" % (
                            self.logical_request_id, int(attempt or 1)),
                        wait_for_cooldown=bool(wait_for_cooldown),
                        logical_ticket=self.logical_ticket,
                        log_entry=log_entry,
                        result_diagnostic=result_diagnostic))
            except Exception:
                self.shadow_capacity_request = None
            def observe_retry(receipt):
                request = self.shadow_capacity_request
                if request is not None:
                    note_python_decision(
                        get_mirror(), request.identity_fields(),
                        receipt.verdict, receipt.reason,
                        state_comparable=bool(getattr(
                            self, "shadow_state_comparable", False)),
                        decision_context={
                            "queued": receipt.queued,
                            "queue_entered_at_monotonic": (
                                receipt.queue_entered_at_monotonic),
                            "effective_deadline_monotonic_s": (
                                receipt.effective_deadline_monotonic_s),
                            "runtime_generation": receipt.runtime_generation,
                            "capacity_snapshot": dict(
                                receipt.capacity_snapshot),
                        })
            try:
                import inspect
                sig = inspect.signature(self._handler._admit_request)
                has_varkw = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD
                    for p in sig.parameters.values())
                if has_varkw or "decision_observer" in sig.parameters:
                    admit_kwargs["decision_observer"] = observe_retry
            except Exception:
                pass
        if self.capacity_mode == "go":
            # Authoritative-go retry: re-acquire as a new physical
            # attempt under the same logical request, built STRICTLY
            # from the pinned capacity binding — never re-derived from
            # route state (no route_model fallback, no blank
            # environment/target/generation). No Python retry-budget
            # slot — Go enforces retry capacity at admission.
            # Fail-closed: a missing binding, a binding/identity
            # mismatch, any fault, or a non-grant returns None with
            # the diagnostic; the caller abandons the retry.
            import time as _time
            try:
                _timeout_f = max(0.001, float(timeout_s or 0.0))
            except (TypeError, ValueError):
                _timeout_f = 0.001
            _binding = self.capacity_binding
            if _binding is None:
                result_diagnostic["rejection_reason"] = (
                    "capacity_binding_missing")
                return None
            # Pinned-identity validation: the holder's request-carried
            # scopes must equal the binding's. A divergence means the
            # held state no longer describes the pinned destination
            # (e.g. a ticket swap) — refuse rather than charge the
            # wrong scope.
            for _held, _bound in (
                    (self.provider, _binding.provider_id),
                    (self.account, _binding.account_id),
                    (self.credential_identity,
                     _binding.credential_scope)):
                if _held and _bound and str(_held) != str(_bound):
                    result_diagnostic["rejection_reason"] = (
                        "capacity_binding_mismatch")
                    return None
            _deadline_nano = 0
            if _timeout_f > 0:
                try:
                    _deadline_nano = (_time.time_ns()
                                      + int(_timeout_f * 1_000_000_000))
                except Exception:
                    _deadline_nano = 0
            _retry_request = _binding.retry_request(
                logical_request_id=self.logical_request_id,
                attempt=int(attempt or 1),
                worker_id=gateway_worker_id(),
                priority=self.RETRY_PRIORITY,
                deadline_unix_nano=_deadline_nano,
                idempotency_key="go-%s-a%d" % (self.logical_request_id,
                                               int(attempt or 1)),
                wait_for_cooldown=bool(wait_for_cooldown),
                logical_ticket=self.logical_ticket,
                log_entry=log_entry,
                result_diagnostic=result_diagnostic,
            )
            try:
                _authority = capacity_authority_for(
                    self._handler,
                    logical_request_id=self.logical_request_id,
                    mode="go")
                _acquired = _authority.acquire(_retry_request,
                                               timeout_s=_timeout_f)
            except CapacityAuthorityError as exc:
                result_diagnostic["rejection_reason"] = exc.code
                result_diagnostic["go_reason"] = str(exc)[:256]
                return None
            if _acquired.verdict == "queued":
                try:
                    _granted = _authority.wait_grant(
                        _acquired.ticket, timeout_s=_timeout_f,
                        cancel_check=cancel_check)
                except CapacityAuthorityError as exc:
                    # The wait proved nothing (lost response, unknown
                    # queue outcome, or caller cancellation): reconcile
                    # the exact ticket instead of abandoning a
                    # potential reservation. cancel_ticket never hands
                    # back an executable grant — a promotion that won
                    # the race is settled inside that call.
                    try:
                        _failure_ticket = getattr(
                            exc, "ticket", None) or _acquired.ticket
                        _cancel_state = _authority.cancel_ticket(
                            _retry_request, _failure_ticket)
                    except Exception:
                        _cancel_state = "unknown"
                    if _cancel_state in ("unreconciled", "unknown"):
                        result_diagnostic["go_cancel_state"] = (
                            _cancel_state)
                    result_diagnostic["rejection_reason"] = exc.code
                    result_diagnostic["go_reason"] = str(exc)[:256]
                    return None
                if _granted:
                    _ticket = _acquired.ticket
                    try:
                        _ticket._logical_ticket = self.logical_ticket
                    except Exception:
                        pass
                    # The retry's grant is a NEW physical reservation: it
                    # needs its own lease supervision, exactly like the
                    # initial grant. Without this, a long-running
                    # retried stream outlives its Go lease even though
                    # the original attempt was supervised.
                    try:
                        _ticket._authority = _authority
                    except Exception:
                        pass
                    self.ticket = _ticket
                    self.priority = self.RETRY_PRIORITY
                    self.released = False
                    self._maybe_start_lease_supervisor(_ticket)
                    return _ticket
                try:
                    _cancel_state = _authority.cancel_ticket(
                        _retry_request, _acquired.ticket)
                except Exception:
                    _cancel_state = "unknown"
                # cancel_ticket never returns an executable grant: a
                # promotion that wins the race is settled internally.
                # "unreconciled"/"unknown" means the ticket may still
                # be live server-side — record it, never claim clean.
                if _cancel_state in ("unreconciled", "unknown"):
                    result_diagnostic["go_cancel_state"] = _cancel_state
                result_diagnostic["rejection_reason"] = (
                    "admission_timeout")
                return None
            if _acquired.verdict not in ("admitted", "queued"):
                result_diagnostic["rejection_reason"] = str(
                    _acquired.reason or _acquired.verdict
                    or "admission_rejected")
                return None
            _ticket = _acquired.ticket
            try:
                _ticket._logical_ticket = self.logical_ticket
            except Exception:
                pass
            # The retry's grant is a NEW physical reservation: attach
            # its owning authority and start lease supervision for it.
            try:
                _ticket._authority = _authority
            except Exception:
                pass
            self.ticket = _ticket
            self.priority = self.RETRY_PRIORITY
            self.released = False
            # Start lease supervision for this new physical
            # reservation: a long-running retried stream must not
            # outlive its Go lease.
            self._maybe_start_lease_supervisor(_ticket)
            return _ticket
        event = self._handler._admit_request(
            log_entry, self.client, self.RETRY_PRIORITY,
            self.route_model, **admit_kwargs)
        # Stage B shadow: mirror the re-admission verdict to the Go
        # sidecar (vote only; never alters this decision). Fail-open:
        # any mirror fault is swallowed so admission is unaffected.
        if event is not None:
            self.ticket = event
            self.priority = self.RETRY_PRIORITY
            self.released = False
        return event
