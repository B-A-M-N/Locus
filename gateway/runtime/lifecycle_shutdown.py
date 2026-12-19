"""The runtime's shutdown sequence.

Shutdown is a RUNTIME-LIFECYCLE responsibility, not a transport one: the
order (stop admitting, ask parked work to cancel, stop accepting,
bounded drain, settle accounting, reconcile what is still outstanding,
close the ledger) is the gateway's, and the HTTP server is only one of
the things it stops.

This module owns that sequence. ``gateway/runtime/server.py`` re-exports
``shutdown_runtime`` for callers that already import it from there, and
the control plane calls the owner directly: a control-plane action that
shuts the gateway down should not have to reach into the transport
module to do it.

The behaviour is unchanged by the move. What changes is who owns it.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any


def _iter_controllers(controllers: Any) -> list:
    """Normalize the ``controllers`` argument to a list."""
    if controllers is None:
        return []
    if isinstance(controllers, Mapping):
        return list(controllers.values())
    if isinstance(controllers, (list, tuple, set, frozenset)):
        return list(controllers)
    return [controllers]


def _close_admission_first(controllers: Any) -> None:
    """Stop new admission before the socket stops accepting.

    Each controller's ``close()`` wakes queued waiters with a shutdown
    rejection (never a fake admission), so work queued behind the
    drain point fails fast instead of leaking in mid-shutdown. Close
    errors never mask the shutdown itself: a controller that is
    already closed (or whose close raises) is skipped.
    """
    for controller in _iter_controllers(controllers):
        close = getattr(controller, "close", None)
        if not callable(close):
            continue
        try:
            close()
        except Exception:
            pass


def _request_cancellation(cancel_event: Any) -> None:
    """Ask remaining work to cancel (retry backoff / cooldown waits).

    The coordinator's retry path polls a cancel flag in slices, so
    setting the event here lets parked retries abort promptly instead
    of sleeping out their whole budget. Best-effort: an event without
    ``set()`` (or one whose set raises) is ignored.
    """
    if cancel_event is None:
        return
    setter = getattr(cancel_event, "set", None)
    if not callable(setter):
        return
    try:
        setter()
    except Exception:
        pass


def _reconcile_outstanding(service: Any, ledger: Any) -> list:
    """Durably mark outstanding dispatches uncertain; return them.

    Prefers the accounting service (its reconcile delegates to the
    ledger) and falls back to the raw ledger. Objects without
    lifecycle tracking contribute nothing. Errors propagate -- a
    shutdown that cannot persist cleanly must be loud, like a
    ledger-close failure.
    """
    marked: list = []
    seen: list = []
    targets = []
    if service is not None:
        targets.append(service)
        underlying = getattr(service, "ledger", None)
        if underlying is not None:
            seen.append(underlying)
    if ledger is not None and not any(ledger is obj for obj in seen):
        targets.append(ledger)
    for target in targets:
        reconcile = getattr(target, "reconcile_unsettled", None)
        if callable(reconcile):
            marked.extend(reconcile() or [])
    return marked


def _is_live_exclusive_holder(ledger: Any) -> bool:
    """True when ``ledger`` holds a live exclusive file claim.

    Such a handle owns single-process enforcement for its database
    file: closing it deletes the claim row and lets another process
    take over while this process's workers may still execute.
    """
    try:
        if getattr(ledger, "_closed", True):
            return False
        if getattr(ledger, "_conn", None) is None:
            return False
        if getattr(ledger, "_exclusive_key", None) is None:
            return False
        if getattr(ledger, "_claim_token", None) is None:
            return False
    except Exception:
        return False
    return True


def _inflight_count(server: Any) -> int:
    """Authoritative count of accepted-but-unsettled handlers.

    Prefers ``inflight_requests`` (the total spanning acceptance through
    terminal cleanup) so the drain never ignores an admitted execution
    that has released its ingress slot.  Falls back to ``active_requests``
    so callers passing a mock/duck-typed server still drain.
    """
    inflight = getattr(server, "inflight_requests", None)
    if inflight is None:
        inflight = getattr(server, "active_requests", 0) or 0
    try:
        return max(0, int(inflight or 0))
    except Exception:
        return 0


def shutdown_runtime(
    server: ThreadingHTTPServer,
    *,
    timeout: float = 30.0,
    ledger: Any = None,
    poll_interval: float = 0.02,
    controllers: Any = (),
    cancel_event: Any = None,
    accounting_service: Any = None,
    runtime: Any = None,
    health_service: Any = None,
    handler: Any = None,
    supervisor: Any = None,
) -> bool:
    """Stop accepting, bounded-drain active requests, settle accounting.

    Must be called from a thread other than the one running
    ``serve_forever`` (that call blocks until the loop observes the
    shutdown flag). Steps, in order:

    1. Close ``controllers`` (and, via ``runtime``, the active
       generation's admission controllers): no new work is admitted.
    2. Set ``cancel_event`` when given: parked retry backoff and
       cooldown waits abort promptly.
    3. ``server.shutdown()`` + ``server_close()``: the socket stops
       accepting; already-admitted requests keep their worker slots.
    4. Bounded drain on the authoritative accepted-but-unsettled count
       (``server.inflight_requests`` spanning acceptance through terminal
       cleanup, so an admitted execution that released its ingress slot
       is still waited for).
    5. ``reconcile_unsettled()`` on the accounting service (or the
       raw ledger): every still-``dispatched`` attempt becomes
       ``uncertain`` durably -- explicitly flagged for operator
       review, never silently released as if no spending occurred.
       A worker that later finishes still settles normally: recording
       its spend entry resolves ``uncertain`` to ``completed``.
    6. Close the ledger -- EXCEPT a live exclusive holder when the
       drain failed (step 4 timed out): the claim is retained so no
       second process can split enforcement while uncontrolled
       workers may still execute. The handle stays open; the owning
       process (whose workers are daemon threads) must exit to fence
       them, and the next owner takes over the stale claim.

    Returns True when every admitted request finished within
    ``timeout`` seconds, False on timeout (or when exclusive
    ownership was retained). Either way the listening socket is
    closed. Ledger-close and reconcile errors propagate -- a shutdown
    that cannot persist cleanly must be loud. ``runtime`` (a
    :class:`gateway.runtime.composition.Runtime`) supplies the
    generation's controllers and accounting service when the caller
    does not pass them explicitly; explicit arguments always win.
    """
    if runtime is not None:
        generation = getattr(runtime, "generation", None)
        if not controllers and generation is not None:
            derived = getattr(generation, "controllers", None)
            if derived:
                controllers = derived
        if accounting_service is None and generation is not None:
            accounting_service = getattr(
                generation, "accounting_service", None)
        if ledger is None and accounting_service is not None:
            ledger = getattr(accounting_service, "ledger", None)
        if health_service is None and generation is not None:
            health_service = getattr(generation, "health_service", None)
    # Fail liveness before closing admission so orchestrators stop routing
    # in while the bounded drain runs. Best-effort: never fail shutdown.
    try:
        marker = getattr(health_service, "report_process_stopping", None)
        if callable(marker):
            marker()
    except Exception:
        pass
    # HealthService is the shared authority when configured. Otherwise the
    # server event backs both the handler and the fast accept-loop response.
    stopping_state = getattr(server, "_stopping", None)
    if callable(getattr(stopping_state, "set", None)):
        stopping_state.set()
    _close_admission_first(controllers)
    _request_cancellation(cancel_event)
    deadline = time.monotonic() + max(0.0, float(timeout))
    try:
        server.shutdown()
    finally:
        try:
            server.server_close()
        except Exception:
            pass
    drained = True
    active = _inflight_count(server)
    while active > 0:
        if time.monotonic() >= deadline:
            drained = False
            break
        time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))
        active = _inflight_count(server)
    marked = _reconcile_outstanding(accounting_service, ledger)
    _ = marked
    # Worker-shutdown handoff for Go capacity liabilities. With no
    # recovery sink and no LOCUS_LIABILITY_LEDGER_PATH configured this
    # retains everything locally (returns 0) rather than dropping
    # ownership into a temporary dict; with the ledger configured it
    # fsyncs records before clearing. Best-effort and non-blocking:
    # no IPC, never fails shutdown.
    try:
        from gateway.runtime.go_capacity_client import (
            transfer_shared_liabilities_to_recovery as _transfer_liab)
        _transferred = _transfer_liab()
    except Exception:
        _transferred = 0
    _ = _transferred

    rem_budget = max(0.0, deadline - time.monotonic())
    batch_owner = getattr(runtime, "batch_runtime_owner", None)
    if supervisor is not None and hasattr(supervisor, "stop"):
        # Preserve caller override semantics for isolated lifecycle owners.
        try:
            supervisor.stop(timeout=min(rem_budget, 5.0))
        except Exception:
            pass
    elif batch_owner is not None:
        try:
            batch_owner.shutdown(timeout=min(rem_budget, 5.0))
        except Exception:
            pass

    underlying = None
    if accounting_service is not None:
        underlying = getattr(accounting_service, "ledger", None)
    ledgers: list = []
    for candidate in (ledger, underlying):
        if candidate is None:
            continue
        if any(candidate is seen for seen in ledgers):
            continue
        ledgers.append(candidate)
    for candidate in ledgers:
        if not drained and _is_live_exclusive_holder(candidate):
            # Undrained exclusive owner: retain the claim (see policy
            # in the module docstring). The marker flip above already
            # landed durably; closing now would hand a second process
            # an enforceable claim while our workers still run.
            continue
        close = getattr(candidate, "close", None)
        if callable(close):
            close()
    return drained
