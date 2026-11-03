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

The drain authority is the authoritative in-flight counter
(``inflight_requests``), which spans acceptance through terminal
cleanup -- NOT the ingress-slot occupancy counter (``active_requests``).
An admitted request releases its ingress slot when it takes an execution
slot, so draining on ingress would let shutdown complete while an
admitted execution is still doing upstream work. Draining on the total
unfinished count keeps the bounded drain honest and preserves exclusive
ledger ownership when a bounded shutdown expires with workers still
active.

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
from typing import Any, Iterable, Mapping, Optional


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
        # waiting for admission).  Capacity telemetry only -- this is
        # NOT the drain authority (see ``_inflight_requests``).
        self._active_requests = 0
        # Threads holding execution slots (past admission, dispatching).
        self._executing_requests = 0
        # AUTHORITATIVE in-flight counter: every handler accepted by
        # ``process_request`` and not yet terminally cleaned up in
        # ``_process_request_thread``.  Established at acceptance and
        # released exactly once at terminal cleanup, independent of the
        # ingress/execution slot transitions, so an admitted execution
        # that released its ingress slot is still counted.  Shutdown's
        # bounded drain waits on THIS, never on ingress occupancy.
        self._inflight_requests = 0
        # Retry worker transitions that could not park in the ingress
        # pool because the server was stopping (observable degradation,
        # never a swallowed fault nor a blocked settle).
        self._retry_ingress_unparked = 0
        # Retry worker transitions that ended the ingress park WITHOUT a
        # slot for a request-level reason: the client disconnected while
        # parked (cancelled), or the request's retry deadline passed
        # while parked (deadline exceeded). Kept separate from
        # ``_retry_ingress_unparked`` so the shutdown bucket keeps its
        # exact meaning (server stopping). Like the shutdown bucket,
        # these count observable degradations only: the execution slot
        # was already released exactly once, no ingress slot is held,
        # and the request stays tracked by the authoritative inflight
        # counter until terminal cleanup.
        self._retry_ingress_cancelled = 0
        self._retry_ingress_deadline_exceeded = 0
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

    def _acquire_execution_bounded(self):
        """Acquire an execution slot, bounded and shutdown-aware.

        Returns True when acquired.  Loops in short timed slices and
        yields to ``_stopping`` so a thread parked waiting for an
        execution worker wakes promptly when the server begins
        stopping.  ``_waiting_for_worker`` is maintained so the
        operator snapshot stays truthful.
        """
        acquired = False
        waiting = False
        try:
            while not self._stopping.is_set():
                if self._execution_slots.acquire(timeout=0.1):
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
        return acquired

    def _acquire_ingress_bounded(self, cancel_check=None, deadline_s=None):
        """Acquire an ingress slot, bounded and shutdown-aware.

        Returns (acquired, stopped).  ``acquired`` is True when an
        ingress slot was taken; ``stopped`` records whether the server
        was stopping when the wait ended (so a retry that could not park
        in the ingress pool is observable rather than silently dropped).
        Like the execution acquisition, this never blocks forever: each
        slice has a timeout and the loop yields to ``_stopping``.  A
        genuine fault from the semaphore propagates (never swallowed).

        ``cancel_check`` is an optional zero-argument callable reporting
        client cancellation (the retry worker passes the handler's own
        disconnect probe); ``deadline_s`` is an optional
        ``time.monotonic`` timestamp bounding the park at the request's
        retry deadline.  Either one ends the park WITHOUT a slot so a
        disconnected or out-of-budget retry never waits out the pool.
        A ``cancel_check`` that raises is read as not-cancelled (the
        shutdown and deadline bounds still hold); the caller re-derives
        the abort reason for its observable telemetry.
        """
        acquired = False
        waiting = False
        try:
            while not self._stopping.is_set():
                if cancel_check is not None:
                    try:
                        cancelled = bool(cancel_check())
                    except Exception:
                        cancelled = False
                    if cancelled:
                        break
                if deadline_s is not None and time.monotonic() >= deadline_s:
                    break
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
        return acquired, self._stopping.is_set()

    def _wrap_handler_class(self, handler_class):
        """Return a subclass with execution-slot transition hooks.

        ``_on_admission_granted`` is called from
        :meth:`AdmissionCoordinator._admit_request` after admission
        succeeds; ``_on_admission_released`` is the retry worker
        transition (called only by the retry path, via
        :meth:`AdmissionHolder.release` with ``transition=True``).  They
        manage the execution pool so admission-waiting threads do not
        consume execution workers.

        The two hooks touch ONLY the ingress/execution pool counters --
        never ``_inflight_requests``, which the terminal cleanup owns so
        that an admitted execution stays counted for the shutdown drain
        until it has terminally settled.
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
                if not server._acquire_execution_bounded():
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

            def _on_admission_released(self, cancel_check=None,
                                       retry_deadline_s=None):
                """Retry worker transition: release execution and bounded
                re-acquire ingress for the retry wait.

                Called from the RETRY path only (``AdmissionHolder.
                release(transition=True)``) before a retry
                backoff/cooldown wait; final settlement calls with
                ``transition=False`` and never reaches here.  The
                execution slot is released exactly once, then a
                BOUNDED, shutdown-aware ingress slot is re-acquired so
                the thread parks in the ingress pool during the wait.
                If the server is stopping and no ingress slot can be
                taken, the transition degrades observably (recorded on
                the server) instead of blocking forever -- the request
                remains tracked by the authoritative inflight counter
                and the retry abort path observes the stop.

                The park is also cancellation- and deadline-aware: when
                no explicit ``cancel_check`` is passed, the handler's
                own ``_client_is_disconnected`` probe is used (this hook
                runs on the retry worker thread, which IS the handler,
                so its disconnect signal is directly reachable here --
                the same signal the admission queue waits on).  An
                explicit ``cancel_check`` (zero-argument callable) and
                ``retry_deadline_s`` (``time.monotonic`` timestamp, the
                request's retry budget) may be plumbed by the retry
                caller.  A park that ends WITHOUT a slot for a
                request-level reason degrades observably into its own
                counters (``_retry_ingress_cancelled`` /
                ``_retry_ingress_deadline_exceeded``) without touching
                the shutdown bucket's meaning: still exactly-once
                execution release, no phantom ingress slot, inflight
                untouched.  A genuine semaphore fault propagates; the
                execution release has already committed exactly once.
                """
                state = server._slot_state
                # Exactly-once execution slot release.
                if getattr(state, 'execution_held', False):
                    with server._active_lock:
                        server._executing_requests -= 1
                    server._execution_slots.release()
                    state.execution_held = False
                if cancel_check is None:
                    probe = getattr(self, "_client_is_disconnected", None)
                    if callable(probe):
                        cancel_check = probe
                acquired, stopped = server._acquire_ingress_bounded(
                    cancel_check=cancel_check, deadline_s=retry_deadline_s)
                if acquired:
                    with server._active_lock:
                        server._active_requests += 1
                    state.ingress_held = True
                else:
                    state.ingress_held = False
                    if stopped:
                        # Shutdown refused the park: observable telemetry,
                        # never a swallowed fault or a blocked settle.
                        with server._active_lock:
                            server._retry_ingress_unparked += 1
                    else:
                        # Request-level abort: re-derive which bound fired
                        # so the degradation lands in the right bucket.
                        # (``stopped`` is False here, so shutdown did not.)
                        if cancel_check is not None:
                            try:
                                aborted = bool(cancel_check())
                            except Exception:
                                aborted = False
                        else:
                            aborted = False
                        with server._active_lock:
                            if aborted:
                                server._retry_ingress_cancelled += 1
                            else:
                                server._retry_ingress_deadline_exceeded += 1

        return _ExecutionTransitionHandler

    @property
    def active_requests(self) -> int:
        """Requests currently holding an ingress slot (admitted or waiting).

        This is INGRESS capacity telemetry only.  Shutdown's bounded
        drain does NOT wait on this (an admitted execution has released
        its ingress slot); it waits on :attr:`inflight_requests`.
        """
        with self._active_lock:
            return self._active_requests

    @property
    def inflight_requests(self) -> int:
        """AUTHORITATIVE count of accepted-but-unsettled handlers.

        Spans acceptance (``process_request``) through terminal cleanup
        (``_process_request_thread`` finally), so every accepted handler
        that has not yet terminally settled -- including an admitted
        execution that no longer holds an ingress slot -- is counted.
        ``shutdown_runtime``'s bounded drain waits on this total, not on
        ingress occupancy.
        """
        with self._active_lock:
            return self._inflight_requests

    @property
    def worker_pool_snapshot(self) -> dict:
        """Bounded, content-free snapshot of worker pool use.

        ``active`` counts requests past admission and holding an
        execution slot (dispatching to a provider).  ``inflight`` is the
        authoritative total of accepted-but-unsettled handlers, kept
        alongside the separate ingress/execution counters for capacity
        telemetry.  ``waiting_for_worker`` counts threads that have been
        admitted but are waiting for an execution slot.
        """
        with self._active_lock:
            active = self._executing_requests
            waiting = self._waiting_for_worker
            inflight = self._inflight_requests
        return {
            "available": True,
            "limit": self._worker_limit,
            "active": active,
            "waiting_for_worker": waiting,
            "inflight": inflight,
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
            # AUTHORITATIVE in-flight count, established at acceptance:
            # decremented exactly once by terminal cleanup in
            # ``_process_request_thread``.  This keeps an admitted
            # execution counted for the shutdown drain even after it
            # releases its ingress slot.
            self._inflight_requests += 1
        import threading
        try:
            t = threading.Thread(
                target=self._process_request_thread,
                args=(request, client_address),
                name="admission-worker",
                daemon=self.daemon_threads)
            t.start()
        except Exception:
            # Could not start the handler thread: undo the acceptance
            # accounting and the ingress hold so nothing leaks, then
            # drop the connection.
            with self._active_lock:
                self._active_requests -= 1
                self._inflight_requests -= 1
            self._ingress_slots.release()
            self.handle_error(request, client_address)
            request.close()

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
            # Terminal execution cleanup is the sole authority over the
            # inflight counter: whatever slots were (or were not)
            # transitioned, this handler is now terminally settled and
            # every accepted handler is decremented exactly once here.
            with self._active_lock:
                self._inflight_requests -= 1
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

    if isinstance(controllers, Mapping):
        entries = list(controllers.items())
    elif controllers is None:
        entries = []
    else:
        entries = list(enumerate(controllers))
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
    active = _inflight_count(server)
    while active > 0:
        if time.monotonic() >= deadline:
            drained = False
            break
        time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))
        active = _inflight_count(server)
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
