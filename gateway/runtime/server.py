"""gateway.runtime.server — bounded HTTP server and composed shutdown.

Owner of socket binding and worker topology (restart-required settings),
plus the shutdown transaction the cutover calls: stop admission, ask
remaining work to cancel, give active requests a bounded drain
opportunity, durably mark outstanding dispatches uncertain, then close
sockets and the durable ledger.

Ordering matters. New admission stops first (admission controllers are
closed before the listening socket), then cancellation is requested so
work parked in cancel-aware retry backoff or cooldown waits wakes
promptly instead of sleeping out its budget. The bounded drain follows:
closing the ledger only after the drain means an old-generation request
still holding a reference never loses its storage mid-flight.

Exclusive-ownership policy (P1-05): an exclusive SQLite ledger claim is
released only when the drain succeeded. When the bounded wait expires
with workers still active, those uncontrolled workers may still
execute upstream calls, so the claim row is RETAINED -- the handle
stays open and shutdown returns False. Otherwise a second process
could take over the claim and two coordinators would enforce budgets
from split in-process state. The fence is the owning process itself:
server workers are daemon threads, so process exit terminates them;
the next owner takes over the stale claim and reconciles the leftover
``dispatched`` markers to ``uncertain`` through the normal recovery
path. Non-exclusive handles keep the legacy behavior (close even when
undrained) because they carry no ownership to relinquish -- a stuck
request then fails loudly on its next ledger access instead of
hanging. Either way the boolean stays honest: True only when every
admitted request finished within the budget.
"""

from __future__ import annotations

import time
from http.server import ThreadingHTTPServer
from typing import Any, Iterable, Optional


class BoundedThreadingHTTPServer(ThreadingHTTPServer):
    """Cap request workers before parsing headers or reading request bodies."""

    daemon_threads = True

    def __init__(self, server_address, handler_class, *, max_workers: int,
                 header_timeout: float = 15.0):
        import threading
        # Keep accepted socket backlog bounded but large enough to absorb a
        # short burst while the fixed worker pool drains. The stdlib default
        # backlog of five caused connection resets before gateway admission
        # could apply its own queue and deadline policy.
        worker_limit = max(1, int(max_workers))
        self._worker_limit = worker_limit
        self.request_queue_size = max(128, min(2048, worker_limit * 2))
        self._worker_slots = threading.BoundedSemaphore(
            worker_limit)
        self._header_timeout = max(0.1, float(header_timeout))
        self._stopping = threading.Event()
        self._active_lock = threading.Lock()
        self._active_requests = 0
        self._waiting_for_worker = 0
        super().__init__(server_address, handler_class)

    @property
    def active_requests(self) -> int:
        """Requests currently holding a worker slot (admitted, unfinished)."""
        with self._active_lock:
            return self._active_requests

    @property
    def worker_pool_snapshot(self) -> dict:
        """Bounded, content-free snapshot of accepted HTTP worker use."""
        with self._active_lock:
            active = self._active_requests
            waiting = self._waiting_for_worker
        return {
            "available": True,
            "limit": self._worker_limit,
            "active": active,
            "waiting_for_worker": waiting,
            "saturated": active >= self._worker_limit,
        }

    def process_request(self, request, client_address):
        # Do not create unbounded request threads or immediately reset a
        # burst of otherwise healthy clients. The serve loop waits in short,
        # interruptible slices for a worker; excess sockets stay in the
        # kernel's bounded listen backlog until capacity opens.
        acquired = False
        waiting = False
        try:
            while not self._stopping.is_set():
                if self._worker_slots.acquire(timeout=0.1):
                    acquired = True
                    break
                if not waiting:
                    with self._active_lock:
                        self._waiting_for_worker += 1
                    waiting = True
        finally:
            if waiting:
                with self._active_lock:
                    self._waiting_for_worker -= 1
        if not acquired:
            request.close()
            return
        with self._active_lock:
            self._active_requests += 1
        try:
            request.settimeout(self._header_timeout)
            super().process_request(request, client_address)
        except Exception:
            with self._active_lock:
                self._active_requests -= 1
            self._worker_slots.release()
            raise
    def shutdown(self):
        # Wake a serve loop waiting for a worker slot before asking the
        # stdlib loop to stop. Active workers remain daemonized and are
        # drained by shutdown_runtime's existing bounded lifecycle.
        self._stopping.set()
        return super().shutdown()

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self._active_lock:
                self._active_requests -= 1
            self._worker_slots.release()


def runtime_capacity_snapshot(server: Any, controllers: Any) -> dict:
    """Join bounded HTTP worker occupancy with admission-owned counters.

    The server owns worker counts; admission controllers own queued and
    admitted upstream work. This function only projects those existing
    authorities and does not make an admission or scheduling decision.
    """
    worker_snapshot = getattr(server, "worker_pool_snapshot", None)
    if callable(worker_snapshot):
        try:
            workers = dict(worker_snapshot())
        except Exception:
            workers = {"available": False}
    elif isinstance(worker_snapshot, dict):
        workers = dict(worker_snapshot)
    else:
        workers = {"available": False}

    if isinstance(controllers, dict):
        entries = list(controllers.items())
    else:
        entries = list(enumerate(controllers or ()))
    active = 0
    queued = 0
    rejection_by_route = {}
    rejection_scope_by_route = {}
    limits_by_route = {}
    active_by_client_by_route = {}
    queued_by_client_by_route = {}
    model_capacity_by_route = {}
    admission_state_by_route = {}
    shared_budgets = {}
    available_routes = 0
    for name, controller in entries:
        try:
            snapshot = controller.get_status()
        except Exception:
            continue
        available_routes += 1
        active += max(0, int(snapshot.get("active_upstream", 0) or 0))
        queued += max(0, int(snapshot.get("queued", 0) or 0))
        reason = str(snapshot.get("last_rejection_reason", "") or "")
        if reason:
            rejection_by_route[str(name)] = reason[:96]
            rejection_scope_by_route[str(name)] = {
                "gateway_capacity": "gateway",
                "provider_capacity": "provider",
                "client_capacity": "client",
                "client_rate_limit": "client",
                "client_spend_limit": "client",
                "account_capacity": "account",
                "credential_capacity": "credential",
                "model_capacity": "model",
                "gateway_queue_full": "queue",
                "client_queue_full": "client_queue",
                "gateway_draining": "lifecycle",
                "controller_shutdown": "lifecycle",
            }.get(reason, "unknown")
        active_by_client_by_route[str(name)] = dict(
            snapshot.get("active_by_client", {}))
        queued_by_client_by_route[str(name)] = dict(
            snapshot.get("queued_by_client", {}))
        model_capacity_by_route[str(name)] = dict(
            snapshot.get("model_capacity", {}))
        admission_state_by_route[str(name)] = {
            "draining": bool(snapshot.get("draining", False)),
            "shutting_down": bool(snapshot.get("shutting_down", False)),
        }
        config = getattr(controller, "config", None)
        budget = getattr(controller, "shared_budget", None)
        if budget is not None:
            shared_budgets[id(budget)] = budget
        budget_config = getattr(budget, "config", None)
        if config is not None:
            provider = (getattr(controller, "shared_provider_id", "")
                        or getattr(controller, "_provider_id", ""))
            account = getattr(controller, "account", str(name))
            provider_limit_effective = (
                budget.effective_provider_limit(provider)
                if budget is not None else None)
            configured_provider_limits = {
                key: value for key, value in
                (getattr(config, "provider_limits", {}) or {}).items()
                if key.casefold() in {provider.casefold(), str(name).casefold()}
            }
            account_limit_effective = (
                budget.effective_account_limit(account)
                if budget is not None else None)
            limits_by_route[str(name)] = {
                "provider_identity": provider,
                "account_identity": account,
                "route_global": getattr(config, "max_concurrent_global", None),
                "route_client": getattr(config, "max_concurrent_per_client", None),
                "route_credential": getattr(
                    config, "max_concurrent_per_credential", None),
                "route_model": getattr(config, "max_concurrent_per_model", None),
                "model_ceiling": getattr(config, "model_max_concurrent", None),
                "provider_limits": dict(
                    getattr(config, "provider_limits", {}) or {}),
                "configured_provider_limits": configured_provider_limits,
                "effective_provider_limit": provider_limit_effective,
                "provider_limit_enforced": bool(
                    provider_limit_effective is not None
                    and provider_limit_effective > 0),
                "configured_account_limit": int(
                    (getattr(config, "client_quotas", {}) or {})
                    .get(account, {}).get("max_concurrent_requests", 0) or 0),
                "effective_account_limit": account_limit_effective,
                "client_quotas": dict(
                    getattr(config, "client_quotas", {}) or {}),
                "queue_size": getattr(config, "max_queue_size", None),
                "queued_per_client": getattr(
                    config, "max_queued_per_client", None),
                "queue_wait_seconds": getattr(
                    config, "max_queue_wait_seconds", None),
                "shared_global": getattr(
                    budget_config, "max_concurrent_global", None),
                "shared_client": getattr(
                    budget_config, "max_concurrent_per_client", None),
                "shared_credential": getattr(
                    budget_config, "max_concurrent_per_credential", None),
            }
    shared_admission = None
    if len(shared_budgets) == 1:
        shared_admission = next(iter(shared_budgets.values())).snapshot()
    elif shared_budgets:
        shared_admission = {
            "available": False,
            "reason": "multiple independent shared budgets are installed",
        }
    return {
        "worker_pool": workers,
        "admission_snapshot_available": bool(entries)
        and available_routes == len(entries),
        "available_admission_routes": available_routes,
        "admitted_inflight_streams": active,
        "workers_waiting_for_admission": queued,
        "admission_queue_depth": queued,
        "last_rejection_by_route": rejection_by_route,
        "last_rejection_scope_by_route": rejection_scope_by_route,
        "admission_state_by_route": admission_state_by_route,
        "active_by_client_by_route": active_by_client_by_route,
        "queued_by_client_by_route": queued_by_client_by_route,
        "model_capacity_by_route": model_capacity_by_route,
        "shared_admission": shared_admission,
        "admission_limits_by_route": limits_by_route,
    }


def _iter_controllers(controllers: Any) -> list:
    """Normalize the ``controllers`` argument to a list."""
    if controllers is None:
        return []
    if isinstance(controllers, dict):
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
    4. Bounded drain on ``server.active_requests``.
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
    active = getattr(server, "active_requests", 0) or 0
    while active > 0:
        if time.monotonic() >= deadline:
            drained = False
            break
        time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))
        active = getattr(server, "active_requests", 0) or 0
    marked = _reconcile_outstanding(accounting_service, ledger)
    _ = marked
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
