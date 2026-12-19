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
from enum import Enum
from typing import Any, Iterable, Mapping, Optional

# The shutdown sequence has its own owner: gateway/runtime/
# lifecycle_shutdown.py. The transport module re-exports it so existing
# callers keep working; there is still exactly one implementation.
from gateway.runtime.lifecycle_shutdown import (  # noqa: F401
    _close_admission_first,
    _inflight_count,
    _is_live_exclusive_holder,
    _iter_controllers,
    _reconcile_outstanding,
    _request_cancellation,
    shutdown_runtime,
)


class ExecutionSlotOutcome(str, Enum):
    ACQUIRED = "acquired"
    DEADLINE_EXCEEDED = "execution_deadline_exceeded"
    CLIENT_DISCONNECTED = "client_disconnected"
    SERVER_SHUTTING_DOWN = "server_shutting_down"


class ExecutionHandoffError(RuntimeError):
    def __init__(self, outcome: ExecutionSlotOutcome):
        self.reason = outcome.value
        super().__init__(self.reason)


class BoundedThreadingHTTPServer(ThreadingHTTPServer):
    """Separate bounded ingress from scarce execution workers.

    Owner of socket binding and worker topology (restart-required
    settings). Ingress slots bound request parsing before a request enters
    its admission queue. Execution slots bound requests that are admitted
    and dispatching to a provider. Accepted handler threads have a separate
    hard ceiling.

    An admission WAIT does not consume an execution worker or retain an
    ingress slot. A queued handler parks in its controller's bounded
    admission queue, leaving ingress available to requests for other
    providers. The handler class is wrapped with hooks that release
    ingress on queue entry, acquire execution after admission, and reverse
    the transition for retry.

    The ingress pool is the same size as the execution pool. Liveness and
    status handlers bypass ingress when a bounded handler slot is available;
    the global handler ceiling still bounds all accepted requests.
    """

    daemon_threads = True
    _FAST_LIVENESS_PATHS = frozenset({
        "/__locus_gateway_health", "/__locus_gateway_liveness",
        "/__fi_gateway_health", "/__fi_gateway_liveness",
    })

    def __init__(self, server_address, handler_class, *, max_workers: int,
                 header_timeout: float = 15.0):
        import threading
        # Keep accepted socket backlog bounded but large enough to absorb a
        # short burst while handlers drain.
        worker_limit = max(1, int(max_workers))
        # Ingress pool matches the execution pool. Queued admission handlers
        # release ingress before they park, so one provider's queue cannot
        # monopolise request parsing capacity.
        ingress_limit = worker_limit
        self._worker_limit = worker_limit
        self._ingress_limit = ingress_limit
        # Normal request handlers are bounded independently from the single
        # control-plane handler. A global waiter budget leaves one normal
        # handler permit available for a provider with immediate capacity;
        # per-controller limits additionally prevent one route from claiming
        # that entire budget repeatedly.
        self._control_handler_limit = 1
        # One normal handler remains available after every execution slot and
        # the total admission-waiter budget are occupied.
        self._normal_handler_limit = ingress_limit + worker_limit + 1
        self._handler_limit = self._normal_handler_limit + self._control_handler_limit
        self._handler_slots = threading.BoundedSemaphore(self._normal_handler_limit)
        self._control_handler_slots = threading.BoundedSemaphore(
            self._control_handler_limit)
        self._admission_waiter_limit = max(
            1, self._normal_handler_limit - worker_limit - 1)
        self._admission_waiter_limit_global = max(
            1, self._normal_handler_limit - worker_limit - 1)
        self._admission_waiters = {}
        self.request_queue_size = max(128, min(2048, ingress_limit * 2))
        self._ingress_slots = threading.BoundedSemaphore(ingress_limit)
        self._execution_slots = threading.BoundedSemaphore(worker_limit)
        self._header_timeout = max(0.1, float(header_timeout))
        self._control_header_timeout = min(1.0, self._header_timeout)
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
        self._handler_count = 0
        self._control_handler_count = 0
        self._overload_rejections = 0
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
        # Request-entry delay telemetry:
        self._last_request_entry_delay_ms = 0.0
        self._max_request_entry_delay_ms = 0.0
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

    def _acquire_execution_bounded(self, cancel_check=None, deadline_s=None):
        """Acquire execution capacity before the end-to-end admission deadline.

        ``deadline_s`` is an absolute ``time.monotonic`` deadline measured
        from the start of admission, so queueing and this handoff share one
        request budget. An acquired semaphore is checked again before it is
        committed to the handler; if cancellation, shutdown, or expiry raced
        the acquire, the slot is returned immediately.
        """
        waiting = False

        def abort_reason():
            if self._stopping.is_set():
                return ExecutionSlotOutcome.SERVER_SHUTTING_DOWN
            if cancel_check is not None:
                try:
                    if bool(cancel_check()):
                        return ExecutionSlotOutcome.CLIENT_DISCONNECTED
                except Exception:
                    pass
            if deadline_s is not None and time.monotonic() >= deadline_s:
                return ExecutionSlotOutcome.DEADLINE_EXCEEDED
            return None

        try:
            while True:
                reason = abort_reason()
                if reason is not None:
                    return reason
                if self._execution_slots.acquire(blocking=False):
                    reason = abort_reason()
                    if reason is not None:
                        self._execution_slots.release()
                        return reason
                    return ExecutionSlotOutcome.ACQUIRED
                timeout = 0.1
                if deadline_s is not None:
                    remaining = deadline_s - time.monotonic()
                    if remaining <= 0:
                        return ExecutionSlotOutcome.DEADLINE_EXCEEDED
                    timeout = min(timeout, remaining)
                if self._execution_slots.acquire(timeout=timeout):
                    reason = abort_reason()
                    if reason is not None:
                        self._execution_slots.release()
                        return reason
                    return ExecutionSlotOutcome.ACQUIRED
                if not waiting:
                    with self._active_lock:
                        self._waiting_for_worker += 1
                    waiting = True
        finally:
            if waiting:
                with self._active_lock:
                    self._waiting_for_worker -= 1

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
                    cancelled = False
                    if cancel_check is not None:
                        try:
                            cancelled = bool(cancel_check())
                        except Exception:
                            cancelled = False
                    expired = (
                        deadline_s is not None
                        and time.monotonic() >= deadline_s
                    )
                    if (self._stopping.is_set() or cancelled or expired):
                        self._ingress_slots.release()
                        break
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

        ``_on_admission_wait`` is called when a request enters its
        admission queue (Python tickets via
        :meth:`AdmissionCoordinator._admit_request`, Go queue entries
        via the proxy's authority-neutral handoff); ``_on_admission_granted``
        is the single shared grant handoff for BOTH authorities (called
        from ``_admit_request`` for Python reservations and from the
        proxy handoff for Go grants); ``_on_admission_released`` is the
        retry worker transition (called only by the retry path, via
        :meth:`AdmissionHolder.release` with ``transition=True``).  They
        manage the ingress/execution pool transitions so admission-waiting
        threads do not consume execution workers.

        The hooks touch ONLY the ingress/execution pool counters --
        never ``_inflight_requests``, which the terminal cleanup owns so
        that an admitted execution stays counted for the shutdown drain
        until it has terminally settled.
        """
        server = self

        class _ExecutionTransitionHandler(handler_class):
            def parse_request(self):
                # If the accept-loop peek ran before the request line arrived,
                # this bounded handler already has the line but BaseHTTPRequestHandler
                # would wait for the full headers before dispatching do_GET.
                # Answer the health path here so the fallback preserves the same
                # fast behavior without making the accept loop wait longer.
                path = server._get_path_from_request_line(
                    getattr(self, "raw_requestline", b""))
                if path in server._FAST_LIVENESS_PATHS:
                    self.close_connection = True
                    server._send_fast_liveness_response(
                        self.request, path=path, shutdown=False)
                    return False
                result = super().parse_request()
                state = server._slot_state
                timer = getattr(state, "control_header_timer", None)
                if timer is not None:
                    timer.cancel()
                    state.control_header_timer = None
                    state.control_headers_complete = bool(result)
                return result

            def _release_ingress_slot(self):
                state = server._slot_state
                if getattr(state, "ingress_held", False):
                    server._ingress_slots.release()
                    with server._active_lock:
                        server._active_requests -= 1
                    state.ingress_held = False

            def _on_admission_wait(self, *, controller, ticket):
                """Reserve bounded per-controller wait capacity, then free ingress.

                Authority-neutral queue entry: Python ``threading.Event``
                tickets (``is_set`` polled) and Go reservation handles
                (granted verdict + reservation id) share it.  A ``None``
                ticket parks unconditionally -- the Go handoff registers
                the waiter BEFORE the sidecar queue wait, when no ticket
                exists yet.
                """
                state = server._slot_state
                is_set = getattr(ticket, "is_set", None)
                if callable(is_set):
                    try:
                        granted = bool(is_set())
                    except Exception:
                        granted = False
                    if granted:
                        self._release_ingress_slot()
                        return True
                elif (getattr(ticket, "verdict", "") == "admitted"
                        and getattr(ticket, "reservation_id", "")):
                    # An already-granted Go reservation holds no queue
                    # place: skip the waiter, just free ingress.
                    self._release_ingress_slot()
                    return True
                with server._active_lock:
                    waiting = server._admission_waiters.get(controller, 0)
                    total_waiting = sum(server._admission_waiters.values())
                    if (waiting >= server._admission_waiter_limit
                            or total_waiting >= server._admission_waiter_limit_global):
                        return False
                    server._admission_waiters[controller] = waiting + 1
                    state.admission_wait_controller = controller
                self._release_ingress_slot()
                return True

            def _on_admission_wait_finished(self):
                """Release one parked-handler permit exactly once."""
                state = server._slot_state
                controller = getattr(state, "admission_wait_controller", None)
                if controller is None:
                    return
                with server._active_lock:
                    waiting = server._admission_waiters.get(controller, 0)
                    if waiting <= 1:
                        server._admission_waiters.pop(controller, None)
                    else:
                        server._admission_waiters[controller] = waiting - 1
                    state.admission_wait_controller = None

            def _on_admission_granted(self, cancel_check=None, deadline_s=None):
                """Release ingress slot and acquire an execution slot.

                The single shared grant handoff for both reservation
                authorities: the Python admission path calls it from
                ``_admit_request``; the proxy's Go handoff calls it for
                sidecar grants with the same cancellation/deadline
                ownership.  Called after admission succeeds.  The thread
                transitions from the ingress pool (where it waited
                for admission) to the execution pool (where it will
                dispatch to a provider).  Releasing the ingress slot
                BEFORE waiting for execution makes room for another
                request to enter and reach admission on a different provider.
                """
                state = server._slot_state
                # Immediate admissions still hold ingress here. Queued
                # admissions released it when they entered the wait.
                self._release_ingress_slot()

                if cancel_check is None:
                    probe = getattr(self, "_client_is_disconnected", None)
                    if callable(probe):
                        cancel_check = probe

                outcome = server._acquire_execution_bounded(
                    cancel_check=cancel_check, deadline_s=deadline_s)
                if outcome is not ExecutionSlotOutcome.ACQUIRED:
                    raise ExecutionHandoffError(outcome)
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
        """Requests holding an ingress slot during request preparation.

        Queued admission waits release ingress. This is ingress capacity
        telemetry only. Shutdown's bounded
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
            handlers = self._handler_count
            control_handlers = self._control_handler_count
            waiting_admission_handlers = sum(self._admission_waiters.values())
            overload_rejections = self._overload_rejections
            active_ingress = self._active_requests
            waiting_ingress = self._ingress_waiting
            last_entry_delay_ms = getattr(self, "_last_request_entry_delay_ms", 0.0)
            max_entry_delay_ms = getattr(self, "_max_request_entry_delay_ms", 0.0)
        return {
            "available": True,
            "limit": self._worker_limit,
            "active": active,
            "waiting_for_worker": waiting,
            "execution_wait": waiting,
            "inflight": inflight,
            "handlers": handlers,
            "handler_limit": self._handler_limit,
            "control_handlers": control_handlers,
            "control_handler_limit": self._control_handler_limit,
            "waiting_admission_handlers": waiting_admission_handlers,
            "admission_waiter_limit_per_controller": self._admission_waiter_limit,
            "admission_waiter_limit_global": self._admission_waiter_limit_global,
            "normal_handler_headroom": max(
                0, self._normal_handler_limit - self._worker_limit
                - sum(self._admission_waiters.values())),
            "overload_rejections": overload_rejections,
            "saturated": active >= self._worker_limit,
            "active_ingress": active_ingress,
            "waiting_ingress": waiting_ingress,
            "ingress_limit": self._ingress_limit,
            "ingress_saturated": active_ingress >= self._ingress_limit,
            # Starts at accept(); kernel listen-backlog time is excluded.
            "entry_delay_scope": "accept_to_handler_start",
            "last_accept_to_handler_start_ms": last_entry_delay_ms,
            "max_accept_to_handler_start_ms": max_entry_delay_ms,
        }

    def _peek_get_path(self, request) -> str:
        """Return a complete, valid GET request-line path using a bounded peek."""
        try:
            import socket
            import selectors
            # A newly accepted TCP connection can become readable a moment
            # after accept(). Give the request line a tiny bounded grace; this
            # never waits for headers and the socket read itself remains peek-only.
            # DefaultSelector uses epoll/poll on supported Unix systems and
            # therefore remains valid when earlier tests or the host process
            # have open descriptors above select(2)'s FD_SETSIZE.
            with selectors.DefaultSelector() as selector:
                selector.register(request, selectors.EVENT_READ)
                if not selector.select(0.002):
                    return ""
            peeked = request.recv(256, socket.MSG_PEEK | socket.MSG_DONTWAIT)
            if not peeked or b"\r\n" not in peeked:
                return ""
            return self._get_path_from_request_line(
                peeked.split(b"\r\n", 1)[0] + b"\r\n")
        except Exception:
            return ""

    @staticmethod
    def _get_path_from_request_line(request_line: bytes) -> str:
        """Parse only a complete, valid GET request line; never read headers."""
        if not isinstance(request_line, bytes) or not request_line.endswith(b"\r\n"):
            return ""
        parts = request_line[:-2].split(b" ")
        if (len(parts) != 3 or parts[0] != b"GET"
                or parts[2] not in (b"HTTP/1.0", b"HTTP/1.1")):
            return ""
        try:
            return parts[1].split(b"?", 1)[0].decode("ascii", errors="strict")
        except UnicodeDecodeError:
            return ""

    def _is_control_request(self, request) -> bool:
        """Classify detailed status/readiness requests with a bounded peek."""
        path = self._peek_get_path(request)
        return path in {
                "/__locus_gateway_status", "/__locus_gateway_readiness",
                "/__fi_gateway_status", "/__fi_gateway_readiness",
            }

    def _is_fast_liveness_request(self, request) -> bool:
        return self._peek_get_path(request) in {
                "/__locus_gateway_health",
                "/__locus_gateway_liveness", "/__fi_gateway_health",
                "/__fi_gateway_liveness",
            }

    def _send_fast_liveness_response(
            self, request, *, path: Optional[str] = None,
            shutdown: bool = True) -> None:
        path = self._peek_get_path(request) if path is None else path
        is_liveness = "liveness" in path
        application = getattr(self, "application", None)
        generation = getattr(application, "generation", None)
        if generation is not None:
            health = getattr(generation, "health_service", None)
        else:
            health = getattr(self.RequestHandlerClass, "health_service", None)
        try:
            state = health.liveness() if health is not None else {
                "status": "unready" if self._stopping.is_set() else "healthy",
                "process_alive": not self._stopping.is_set(),
            }
            process_alive = bool(state.get("process_alive", False))
        except Exception:
            # If the authoritative health snapshot is unavailable, do not
            # claim process liveness from an independent shadow flag.
            state = {"status": "unready", "process_alive": False}
            process_alive = False
        body = (b"ok" if "health" in path else
                str(state.get("status", "unready")).encode("ascii", errors="ignore")[:32])
        status = (b"503 Service Unavailable"
                  if is_liveness and not process_alive else b"200 OK")
        payload = (
            b"HTTP/1.1 " + status + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n"
            b"Connection: close\r\n\r\n" + body
        )
        try:
            # sendall handles short writes; a small timeout keeps this
            # accept-loop fast path bounded if the peer stops reading.
            request.settimeout(0.05)
            request.sendall(payload)
        except OSError:
            pass
        finally:
            if shutdown:
                self.shutdown_request(request)

    def _send_overload_response(self, request) -> None:
        """Try one nonblocking 503 write; never stall the accept loop."""
        try:
            request.setblocking(False)
            request.send(
                b"HTTP/1.1 503 Service Unavailable\r\n"
                b"Connection: close\r\nContent-Length: 0\r\n\r\n"
            )
        except OSError:
            pass

    def process_request(self, request, client_address):
        """Accept connection and dispatch to worker thread immediately.

        The accept loop must never block on ingress semaphore acquisition,
        which would prevent new incoming connections (such as health/status
        checks and independent providers) from being accepted off the kernel
        TCP listen backlog.
        """
        if self._is_fast_liveness_request(request):
            self._send_fast_liveness_response(request)
            return
        is_control = self._is_control_request(request)
        handler_slots = (
            self._control_handler_slots if is_control else self._handler_slots)
        if not handler_slots.acquire(blocking=False):
            # Fail fast when the bounded handler budget is exhausted.  Do not
            # leave the connection in the listen backlog until client timeout.
            with self._active_lock:
                self._overload_rejections += 1
            self._send_overload_response(request)
            self.shutdown_request(request)
            return
        accept_time = time.monotonic()
        with self._active_lock:
            self._inflight_requests += 1
            self._handler_count += 1
            if is_control:
                self._control_handler_count += 1
        import threading
        try:
            t = threading.Thread(
                target=self._process_request_thread,
                args=(request, client_address, accept_time, is_control),
                name="admission-worker",
                daemon=self.daemon_threads)
            t.start()
        except Exception:
            with self._active_lock:
                self._inflight_requests -= 1
                self._handler_count -= 1
                if is_control:
                    self._control_handler_count -= 1
            handler_slots.release()
            self.handle_error(request, client_address)
            request.close()

    def _process_request_thread(self, request, client_address, accept_time=None,
                               is_control=False):
        state = self._slot_state
        state.execution_held = False
        state.ingress_held = False
        state.control_header_timer = None
        state.control_headers_complete = False

        try:
            request.settimeout(
                self._control_header_timeout if is_control else self._header_timeout)
            if is_control:
                import threading
                timer = threading.Timer(
                    self._control_header_timeout,
                    self._expire_control_headers,
                    args=(request, state),
                )
                timer.daemon = True
                state.control_header_timer = timer
                timer.start()

            # Complete health/status request lines use their own bounded
            # control slots. All other requests must acquire parsing ingress
            # immediately; a slow header cannot accumulate handler waiters.
            if not is_control:
                if not self._ingress_slots.acquire(blocking=False):
                    with self._active_lock:
                        self._overload_rejections += 1
                    self._send_overload_response(request)
                    return
                state.ingress_held = True
                with self._active_lock:
                    self._active_requests += 1

            if accept_time is not None:
                delay_ms = max(0.0, (time.monotonic() - accept_time) * 1000.0)
                with self._active_lock:
                    self._last_request_entry_delay_ms = delay_ms
                    if delay_ms > self._max_request_entry_delay_ms:
                        self._max_request_entry_delay_ms = delay_ms

            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            timer = getattr(state, "control_header_timer", None)
            if timer is not None:
                timer.cancel()
                state.control_header_timer = None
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
                self._handler_count -= 1
                if is_control:
                    self._control_handler_count -= 1
            if is_control:
                self._control_handler_slots.release()
            else:
                self._handler_slots.release()
            self.shutdown_request(request)

    def _expire_control_headers(self, request, state) -> None:
        """Interrupt a status/readiness handler that has not completed headers."""
        if getattr(state, "control_headers_complete", False):
            return
        try:
            import socket
            request.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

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
            provider_capacity = (
                budget.provider_capacity(provider)
                if budget is not None else None)
            provider_limit_effective = (
                provider_capacity["effective_limit"]
                if provider_capacity is not None else None)
            configured_provider_limits = {
                key: value for key, value in
                (getattr(config, "provider_limits", {}) or {}).items()
                if key.casefold() in {provider.casefold(), str(name).casefold()}
            }
            account_limit_effective = (
                budget.effective_account_limit(account, provider)
                if budget is not None else None)
            from gateway.physical_capacity_policy import account_capacity_limit
            account_limit_configured = account_capacity_limit(
                config, provider, account)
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
                    provider_capacity is not None
                    and provider_capacity["configured_limit"] is not None),
                "provider_active": (
                    provider_capacity["active"]
                    if provider_capacity is not None else None),
                "provider_remaining": (
                    provider_capacity["remaining"]
                    if provider_capacity is not None else None),
                "configured_account_limit": account_limit_configured,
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
