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
    """Separate bounded ingress from scarce execution workers.

    Owner of socket binding and worker topology (restart-required
    settings).  Ingress threads handle connection acceptance, header
    parsing, and admission waiting.  Execution workers handle requests
    that have been admitted and are dispatching to a provider.

    An admission WAIT does not consume an execution worker, so an
    eligible request on a different provider can proceed while another
    request waits for capacity on its own provider.  The handler class
    is wrapped with execution-slot transition hooks: when admission is
    granted the thread releases its ingress slot and acquires an
    execution slot; when admission is released for retry the thread
    releases the execution slot and re-acquires an ingress slot.

    The ingress pool is the same size as the execution pool, so
    non-admission handlers (control endpoints, health checks) see the
    same concurrency bound as before.  Admission-using handlers free
    their ingress slot once admitted, making room for another request
    to enter and reach admission on a different provider.
    """

    daemon_threads = True

    def __init__(self, server_address, handler_class, *, max_workers: int,
                 header_timeout: float = 15.0):
        import threading
        # Keep accepted socket backlog bounded but large enough to absorb a
        # short burst while the ingress pool drains.
        worker_limit = max(1, int(max_workers))
        # Ingress pool matches the execution pool.  Admission-granted
        # threads release their ingress slot, so the pool is not
        # monopolised by admission-waiting requests on one provider.
        ingress_limit = worker_limit
        self._worker_limit = worker_limit
        self._ingress_limit = ingress_limit
        self.request_queue_size = max(128, min(2048, ingress_limit * 2))
        self._ingress_slots = threading.BoundedSemaphore(ingress_limit)
        self._execution_slots = threading.BoundedSemaphore(worker_limit)
        self._header_timeout = max(0.1, float(header_timeout))
        self._stopping = threading.Event()
        self._active_lock = threading.Lock()
        # All handler threads holding an ingress slot (admitted or
        # waiting for admission).  Used by shutdown_runtime's bounded
        # drain to wait for every in-flight connection, including
        # admission-waiting ones.
        self._active_requests = 0
        # Threads holding execution slots (past admission, dispatching).
        self._executing_requests = 0
        # Threads waiting for an execution slot.
        self._waiting_for_worker = 0
        # Threads waiting for an ingress slot.
        self._ingress_waiting = 0
        # Per-thread slot state (threading.local so each handler
        # thread's state is isolated from the serve loop).
        self._slot_state = threading.local()

        # Wrap the handler so admission grant/release transitions the
        # request between the ingress and execution pools.  The hooks
        # are opt-in: handlers without the server wrapper (unit tests
        # that bypass BoundedThreadingHTTPServer) simply lack the
        # methods and AdmissionCoordinator._admit_request skips them.
        wrapped = self._wrap_handler_class(handler_class)
        super().__init__(server_address, wrapped)

    def _wrap_handler_class(self, handler_class):
        """Return a subclass with execution-slot transition hooks.

        ``_on_admission_granted`` is called from
        :meth:`AdmissionCoordinator._admit_request` after admission
        succeeds; ``_on_admission_released`` is called from
        :meth:`AdmissionHolder.release` before a retry wait.  They
        manage the execution pool so admission-waiting threads do not
        consume execution workers.
        """
        server = self

        class _ExecutionTransitionHandler(handler_class):
            def _on_admission_granted(self):
                """Release ingress slot and acquire an execution slot.

                Called after admission succeeds.  The thread
                transitions from the ingress pool (where it waited
                for admission) to the execution pool (where it will
                dispatch to a provider).  Releasing the ingress slot
                makes room for another request to enter and reach
                admission on a different provider.
                """
                acquired = False
                waiting = False
                try:
                    while not server._stopping.is_set():
                        if server._execution_slots.acquire(timeout=0.1):
                            acquired = True
                            break
                        if not waiting:
                            with server._active_lock:
                                server._waiting_for_worker += 1
                            waiting = True
                finally:
                    if waiting:
                        with server._active_lock:
                            server._waiting_for_worker -= 1
                if not acquired:
                    raise RuntimeError(
                        "server shutting down: no execution slot")
                # Transition: release ingress, hold execution.
                state = server._slot_state
                if getattr(state, 'ingress_held', False):
                    server._ingress_slots.release()
                    with server._active_lock:
                        server._active_requests -= 1
                    state.ingress_held = False
                with server._active_lock:
                    server._executing_requests += 1
                state.execution_held = True

            def _on_admission_released(self):
                """Release execution slot and re-acquire ingress for retry.

                Called from AdmissionHolder.release before a retry
                backoff/cooldown wait.  The thread transitions back
                to the ingress pool so the execution slot is available
                for other admitted requests while this one waits.
                """
                state = server._slot_state
                if getattr(state, 'execution_held', False):
                    with server._active_lock:
                        server._executing_requests -= 1
                    server._execution_slots.release()
                    state.execution_held = False
                    # Re-acquire ingress for the retry wait.
                    server._ingress_slots.acquire()
                    with server._active_lock:
                        server._active_requests += 1
                    state.ingress_held = True

        return _ExecutionTransitionHandler

    @property
    def active_requests(self) -> int:
        """Requests currently holding an ingress slot (admitted or waiting).

        Used by shutdown_runtime's bounded drain to wait for every
        in-flight connection, including admission-waiting ones.
        """
        with self._active_lock:
            return self._active_requests

    @property
    def worker_pool_snapshot(self) -> dict:
        """Bounded, content-free snapshot of execution worker pool use.

        ``active`` counts requests past admission and holding an
        execution slot (dispatching to a provider), not all handler
        threads.  ``waiting_for_worker`` counts threads that have been
        admitted but are waiting for an execution slot to open.
        """
        with self._active_lock:
            active = self._executing_requests
            waiting = self._waiting_for_worker
        return {
            "available": True,
            "limit": self._worker_limit,
            "active": active,
            "waiting_for_worker": waiting,
            "saturated": active >= self._worker_limit,
        }

    def process_request(self, request, client_address):
        # Acquire an ingress slot (bounded, larger than execution).
        # Admission-waiting requests hold ingress slots, NOT execution
        # slots, so an eligible request on a different provider can
        # proceed while another request waits for its own provider's
        # capacity.  Excess sockets stay in the kernel's bounded listen
        # backlog until an ingress slot opens.
        acquired = False
        waiting = False
        try:
            while not self._stopping.is_set():
                if self._ingress_slots.acquire(timeout=0.1):
                    acquired = True
                    break
                if not waiting:
                    with self._active_lock:
                        self._ingress_waiting += 1
                    waiting = True
        finally:
            if waiting:
                with self._active_lock:
                    self._ingress_waiting -= 1
        if not acquired:
            request.close()
            return
        with self._active_lock:
            self._active_requests += 1
        import threading
        t = threading.Thread(
            target=self._process_request_thread,
            args=(request, client_address),
            name="admission-worker",
            daemon=self.daemon_threads)
        t.start()

    def _process_request_thread(self, request, client_address):
        state = self._slot_state
        state.execution_held = False
        state.ingress_held = True  # acquired in process_request
        try:
            request.settimeout(self._header_timeout)
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            # Release the execution slot if the handler acquired one
            # via _on_admission_granted and did not release it (e.g.
            # the handler finished normally without retrying).
            if getattr(state, 'execution_held', False):
                with self._active_lock:
                    self._executing_requests -= 1
                self._execution_slots.release()
                state.execution_held = False
            # Release the ingress slot if still held (admission was
            # rejected or the handler never called _on_admission_granted).
            if getattr(state, 'ingress_held', False):
                with self._active_lock:
                    self._active_requests -= 1
                self._ingress_slots.release()
                state.ingress_held = False
            self.shutdown_request(request)

    def shutdown(self):
        # Wake a serve loop waiting for an ingress slot before asking the
        # stdlib loop to stop. Active workers remain daemonized and are
        # drained by shutdown_runtime's existing bounded lifecycle.
        self._stopping.set()
        return super().shutdown()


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
