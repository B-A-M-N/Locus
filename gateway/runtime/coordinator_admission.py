"""Request-scoped admission ticket ownership."""
from __future__ import annotations

import inspect
from typing import Any, Optional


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
                 route_model: str, priority: int) -> None:
        self._handler = handler
        self.client = client
        self.route_model = route_model
        self.priority = priority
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

    @property
    def held(self) -> bool:
        return self.ticket is not None and not self.released

    def controller(self) -> Any:
        """The live admission controller (capacity is live state)."""
        return self._handler._ctl()

    def queue_wait_s(self) -> float:
        """Configured queue-wait bound for re-admission timeouts."""
        return self._handler._effective_queue_wait_seconds()

    def attach(self, ticket: Any) -> None:
        """Take ownership of an already-acquired ticket."""
        self.ticket = ticket
        self.released = False
        try:
            carried = getattr(ticket, "_logical_ticket", None)
        except Exception:
            carried = None
        if carried is not None:
            self.logical_ticket = carried
        self.provider = getattr(ticket, "_budget_provider", None)
        self.account = getattr(ticket, "_budget_account", None)
        self.credential_identity = getattr(
            ticket, "_budget_credential", "")

    def release(self, *, cancelled: bool = False,
                transition: bool = True,
                cancel_check: Any = None,
                retry_deadline_s: Any = None) -> None:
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
        try:
            self._handler._ctl().release(
                self.client, self.priority, self.route_model,
                cancelled=cancelled, ticket=self.ticket)
        except Exception as exc:
            self.release_error = exc
            raise
        self.released = True
        self.release_error = None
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
        """
        ticket = self.logical_ticket
        self.logical_ticket = None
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

    def reacquire(self, *, timeout_s: float,
                  wait_for_cooldown: bool, attempt: int,
                  log_entry: Any = None,
                  result_diagnostic: Any = None) -> Any:
        """Re-enter admission for a retry at the retry priority.

        Returns the new ticket, or None when re-admission fails
        (diagnostic carries the typed reason). On success the holder
        owns the new ticket; on failure the old (released) ticket
        stays released -- no phantom ownership.
        """
        if result_diagnostic is None:
            result_diagnostic = {}
        event = self._handler._admit_request(
            log_entry, self.client, self.RETRY_PRIORITY,
            self.route_model, timeout=timeout_s, attempt=attempt,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
            logical=self.logical_ticket,
            provider=self.provider,
            account=self.account,
            credential=self.credential_identity)
        if event is not None:
            self.ticket = event
            self.priority = self.RETRY_PRIORITY
            self.released = False
        return event
