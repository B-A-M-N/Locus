"""Opt-in foreground headroom guard for native batch submission.

Disabled by default; only consulted when an executor is constructed
with ``require_foreground_headroom=True`` AND this guard wired to the
EXISTING admission controller (no parallel admission accounting).

Semantics: ``reserve`` admission slots are kept free for foreground
traffic. A background batch submission is admitted only if the
remaining capacity AFTER its acquisition still covers ``reserve``.
The reserve is enforced inside the shared admission authority: the
permit holds the background submission's OWN admission reservation
(acquired at background priority -- never a priority-0 ticket, which
would occupy the very slot the reserve protects), and the
post-acquisition remaining-capacity condition is evaluated while
holding the authority's reservation lock, so concurrent background
handoffs cannot both slip past the gate. A contender that would
violate the reserve hands its reservation straight back and fails
closed typed.

The old ``check()`` remains a priority-0 foreground probe ("could
foreground proceed right now?") that releases immediately; it never
authorizes a submit. For submission handoffs executors must
``acquire()`` a permit -- a HELD reservation spanning the provider
submission handoff -- and release it as soon as the provider outcome
is determined, on every path. The permit covers the handoff only: it
is never held for the whole remote batch lifetime (the remote job is
tracked by the existing batch supervisor).

In ``go`` capacity mode the guard takes a go-authoritative path
instead of the Python-only reservation above: ``acquire()`` admits
the background submission through the pinned Go authority (via
``gateway.runtime.capacity_authority.capacity_authority_for``)
and returns a :class:`GoHeadroomPermit` holding that Go-side
reservation across the provider handoff. The Go permit is released
(settling the Go reservation) as soon as the provider handoff
outcome is determined, on every completion/failure path. The
Python-mode path is unchanged.
"""
from __future__ import annotations

import threading
from typing import Any, Optional

from gateway.batch.native_common import (
    BatchHeadroomNotConfigured, BatchHeadroomUnavailable,
)
from gateway.runtime.capacity_authority import GONE_TICKET_CODES


class HeadroomPermit:
    """A held admission reservation spanning a batch-submission handoff.

    Issued by :meth:`ForegroundHeadroomGuard.acquire` from the EXISTING
    admission controller (the shared admission authority): the wrapped
    ticket is the background submission's own admitted reservation, so
    while the permit is held no other contender can take that slot, and
    the foreground reserve the gate enforced remains intact.

    Release exactly once via :meth:`release`, which calls the
    controller BEFORE marking itself released: a release failure
    propagates and the permit stays unreleased (retryable) instead of
    reporting success while capacity may still be occupied. Supports
    ``with`` blocks. The permit covers the submission handoff only --
    executors must release it as soon as the provider submit outcome is
    determined, on every completion/failure path.
    """

    def __init__(self, controller: Any, ticket: Any, *, client: str,
                 priority: int = 2, model: str = "") -> None:
        self._controller = controller
        self._ticket = ticket
        self._client = client
        self._priority = priority
        self._model = model
        self._lock = threading.Lock()
        self._released = False

    @property
    def ticket(self) -> Any:
        return self._ticket

    @property
    def client(self) -> str:
        return self._client

    @property
    def released(self) -> bool:
        with self._lock:
            return self._released

    def release(self) -> None:
        """Release the held reservation exactly once.

        The controller is called first; only a successful release marks
        this permit released. A failure raises (and leaves the permit
        unreleased so the caller can retry) rather than reporting
        success while capacity may still be occupied. A second release
        after a successful one is a no-op that never touches capacity.
        """
        with self._lock:
            if self._released:
                return
            try:
                self._controller.release(
                    self._client, self._priority, self._model,
                    ticket=self._ticket)
            except Exception:
                raise
            self._released = True

    def close(self) -> None:
        self.release()

    def __enter__(self) -> "HeadroomPermit":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release()

    def __bool__(self) -> bool:
        return not self.released


class GoHeadroomPermit:
    """A held Go-authority background reservation spanning a handoff.

    Issued by :meth:`ForegroundHeadroomGuard.acquire` in ``go``
    capacity mode from the pinned Go authority (via
    ``gateway.runtime.capacity_authority.capacity_authority_for``):
    the wrapped ticket is the background submission's own Go-side
    reservation, so while the permit is held no other contender can
    take that slot. Covers the provider submission handoff only --
    executors must release it as soon as the provider submit outcome
    is determined, on every completion/failure path (the existing
    executor ``finally`` already releases whatever permit
    ``_acquire_headroom`` returned, so no executor change is needed).

    Release exactly once via :meth:`release`, which calls the
    authority BEFORE marking itself released: a release failure
    propagates and the permit stays unreleased (retryable) instead of
    reporting success while capacity may still be occupied. Supports
    ``with`` blocks.
    """

    def __init__(self, authority: Any, ticket: Any, *, client: str,
                 priority: int = 2, model: str = "") -> None:
        self._authority = authority
        self._ticket = ticket
        self._client = client
        self._priority = priority
        self._model = model
        self._lock = threading.Lock()
        self._released = False

    @property
    def ticket(self) -> Any:
        return self._ticket

    @property
    def client(self) -> Any:
        return self._client

    @property
    def released(self) -> bool:
        with self._lock:
            return self._released

    def release(self, outcome: str = "succeeded") -> None:
        """Settle the Go reservation exactly once.

        The authority is called first; only a confirmed settle marks
        this permit released. A failure raises (and leaves the permit
        unreleased so the caller can retry) rather than reporting
        success while capacity may still be occupied. A second release
        after a successful one is a no-op that never touches capacity.
        """
        with self._lock:
            if self._released:
                return
            try:
                self._authority.release(self._ticket, outcome=outcome)
            except Exception:
                raise
            self._released = True

    def close(self) -> None:
        self.release()

    def __enter__(self) -> "GoHeadroomPermit":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.release()

    def __bool__(self) -> bool:
        return not self.released


class ForegroundHeadroomGuard:
    """Hold a background submission slot only if the reserve survives it."""

    def __init__(self, admission_controller: Any = None, *,
                 reserve: int = 1, enabled: bool = False,
                 probe_timeout: float = 0.25,
                 probe_client: str = "__batch_headroom__",
                 submit_priority: int = 2,
                 capacity_mode: str = "python",
                 authority_factory: Any = None) -> None:
        if isinstance(reserve, bool) or not isinstance(reserve, int) or reserve < 1:
            raise ValueError("headroom reserve must be a positive int")
        if (isinstance(submit_priority, bool)
                or not isinstance(submit_priority, int)
                or submit_priority < 1):
            raise ValueError(
                "headroom submit priority must be a positive int "
                "(background batch work: 2=background)")
        self.admission_controller = admission_controller
        self.reserve = int(reserve)
        self.enabled = bool(enabled)
        self.probe_timeout = max(0.0, float(probe_timeout))
        self.probe_client = probe_client
        #: Priority of the background submission's own reservation
        #: (2=background per the admission contracts). Never 0: the
        #: permit must not occupy the foreground slot it protects.
        self.submit_priority = int(submit_priority)
        #: Capacity mode for the background submission handoff: ``go``
        #: admits through the pinned Go authority (go-authoritative
        #: path); anything else uses the Python-only reservation above.
        #: Per-request overrides win: an explicit ``acquire()`` kwarg
        #: first, then a ``capacity_mode`` attribute on the record,
        #: then this default. ``shadow`` executes locally, so it stays
        #: on the Python path like the coordinator does.
        self.capacity_mode = str(capacity_mode or "python")
        #: Factory for the Go authority
        #: ``(handler, logical_request_id, mode) -> authority``.
        #: Defaults to
        #: ``gateway.runtime.capacity_authority.capacity_authority_for``
        #: (lazy import: that module owns the pinned-authority registry).
        #: Tests inject a fake here; production passes nothing.
        self._authority_factory = authority_factory
        # Serialises this instance's fail-fast pre-check with its probe
        # request (kept adjacent under one fast, non-blocking section).
        # Correctness across threads/instances does NOT rely on this
        # lock: contenders serialize on the shared admission authority
        # (the post-acquisition gate below runs under the authority's
        # reservation lock), so separate guard instances sharing one
        # controller cannot both slip past the reserve. The blocking
        # admission wait runs OUTSIDE this lock so a slow probe never
        # head-of-line-blocks another contender's fail-fast refusal.
        # Lock order is guard -> controller, never the reverse (neither
        # authority calls back into the guard), so no inversion occurs.
        self._check_lock = threading.Lock()

    def _require_controller(self) -> Any:
        controller = self.admission_controller
        if controller is None:
            raise BatchHeadroomNotConfigured(
                "foreground headroom reservation is required but no "
                "admission controller (existing authority) is wired; "
                "failing closed")
        return controller

    def _reservation_lock(self, controller: Any) -> Any:
        """The authority's reservation lock for the post-acquisition gate."""
        condition = getattr(controller, "_condition", None)
        if condition is not None:
            return condition
        return self._check_lock

    def _authoritative_counts(self) -> tuple[int, int]:
        """Return the (active, capacity) the admission path enforces.

        When the wired controller shares a gateway-wide budget, the
        controller-local counter understates saturation caused by
        sibling environments: the budget's gateway-wide active count
        and limit are authoritative. Otherwise the controller's own
        counter and limit apply. Each value is read under exactly one
        authority's lock (never nested), matching the existing
        controller-then-budget order discipline by not nesting at all.
        """
        controller = self.admission_controller
        if controller is None:
            raise BatchHeadroomNotConfigured(
                "foreground headroom reservation is required but no "
                "admission controller (existing authority) is wired; "
                "failing closed")
        config = getattr(controller, "config", None)
        capacity = getattr(config, "max_concurrent_global", None)
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise BatchHeadroomNotConfigured(
                "admission controller exposes no usable "
                "max_concurrent_global; cannot prove foreground headroom")
        budget = getattr(controller, "shared_budget", None)
        if budget is not None:
            try:
                active = int(budget.gateway_active)
            except Exception:
                active = None
            if isinstance(active, bool) or not isinstance(active, int):
                raise BatchHeadroomNotConfigured(
                    "shared admission budget exposes no active count; "
                    "cannot prove foreground headroom")
            try:
                budget_capacity = int(
                    getattr(getattr(budget, "config", None),
                            "max_concurrent_global", capacity))
            except Exception:
                budget_capacity = capacity
            if (not isinstance(budget_capacity, bool)
                    and isinstance(budget_capacity, int)
                    and budget_capacity >= 1):
                capacity = budget_capacity
            return active, capacity
        condition = getattr(controller, "_condition", None)
        if condition is not None:
            with condition:
                active = getattr(controller, "_active_count", None)
        else:
            active = getattr(controller, "_active_count", None)
        if isinstance(active, bool) or not isinstance(active, int):
            raise BatchHeadroomNotConfigured(
                "admission controller exposes no active count; cannot "
                "prove foreground headroom")
        return active, capacity

    def _precheck(self) -> tuple[Any, int, int]:
        """Fail fast on the authoritative count. Returns (controller, active, capacity)."""
        controller = self._require_controller()
        active, capacity = self._authoritative_counts()
        # Fail fast on the authoritative count: when sibling
        # environments hold the gateway-wide slots, the local counter
        # understates saturation and only this check refuses without
        # burning the probe timeout queued behind unavailable capacity.
        # Boundary: ``active == capacity - reserve`` still proceeds --
        # exactly ``reserve`` slots remain, so the post-acquisition
        # gate below decides.
        if active > capacity - self.reserve:
            raise BatchHeadroomUnavailable(
                f"foreground headroom unavailable: active={active}, "
                f"capacity={capacity}, reserved-for-foreground={self.reserve}")
        return controller, active, capacity

    def _settle_faulted_wait(self, controller: Any, entry: Any,
                             priority: int) -> None:
        """Withdraw a ticket whose admission wait faulted. Best-effort."""
        try:
            if entry.is_set():
                if not getattr(entry, "_released", False):
                    controller.release(
                        self.probe_client, priority, "", ticket=entry)
            else:
                controller.reject_queued(entry, "handler_capacity")
                if (entry.is_set()
                        and not getattr(entry, "_released", False)):
                    # Granted in the withdraw race: it now owns a
                    # reservation, so release it exactly once.
                    controller.release(
                        self.probe_client, priority, "", ticket=entry)
        except Exception:
            pass

    def _admit_probe(self, priority: int) -> tuple[Any, Any]:
        """Pre-check, request, and wait an admission ticket at ``priority``.

        Returns the (controller, admitted entry). Raises typed
        fail-closed errors when the probe is not admitted, the wait
        faults (settling the ticket first), or the wait times out.
        """
        with self._check_lock:
            controller, _active, _capacity = self._precheck()
            # The probe request stays adjacent to the pre-check under
            # the guard lock; the blocking wait below runs outside it
            # so contenders meet on the shared authority, not here.
            entry = controller.request_admission(
                self.probe_client, priority=priority,
                timeout=self.probe_timeout, model="")
            if entry is None:
                raise BatchHeadroomUnavailable(
                    "foreground headroom probe was not admitted")
        try:
            admitted = controller.wait_for_admission(
                entry, timeout=self.probe_timeout)
        except Exception as exc:
            # The wait itself faulted before a verdict: settle the ticket
            # through the controller's exactly-once path, then fail
            # closed. A granted ticket owns a reservation and must be
            # released; a still-queued one must be withdrawn so it cannot
            # leak its per-client slot. Either step is best-effort here
            # because this handler is already reporting the wait fault.
            self._settle_faulted_wait(controller, entry, priority)
            raise BatchHeadroomUnavailable(
                f"foreground headroom probe failed: {exc}") from exc
        if not admitted:
            raise BatchHeadroomUnavailable(
                "foreground headroom probe timed out under load")
        return controller, entry

    def _is_go_mode(self, record: Any,
                    capacity_mode: Optional[str]) -> bool:
        """Whether this handoff takes the go-authoritative path.

        Explicit kwarg wins, then the record's ``capacity_mode``
        attribute (the request's pinned mode), then the guard default.
        """
        mode = capacity_mode
        if mode is None and record is not None:
            try:
                mode = getattr(record, "capacity_mode", None)
            except Exception:
                mode = None
        if mode is None:
            mode = self.capacity_mode
        try:
            return str(mode).strip().lower() == "go"
        except Exception:
            return False

    def _go_authority_factory(self, override: Any = None) -> Any:
        if override is not None:
            return override
        if self._authority_factory is not None:
            return self._authority_factory
        from gateway.runtime.capacity_authority import (
            capacity_authority_for,
        )
        return capacity_authority_for

    def _cancel_go_ticket(self, authority: Any, request: Any,
                          ticket: Any) -> str:
        """Withdraw a queued Go ticket that will never grant.

        Returns a TYPED cancellation outcome so the caller never reports
        a successful withdrawal it cannot prove:

        - ``withdrawn``: the queue entry was provably withdrawn; nothing
          will execute.
        - ``already_terminal``: the ticket was already cancelled,
          expired, or settled; nothing is held.
        - ``promotion_won``: the ticket was promoted to a live grant
          before the cancellation landed. The grant was settled by the
          authority's own cancel path, so nothing remains executable.
        - ``unreconciled``: the outcome is NOT proven. The ticket may
          still promote and execute. The caller must treat it as
          possibly live and must not claim it was withdrawn.

        The Go authority's ``cancel_ticket`` already reconciles the
        exact ticket and returns ``cancelled``/``gone``/``unreconciled``;
        this method maps those onto the typed vocabulary and NEVER
        reports success merely because the call returned or raised.
        """
        cancel_ticket = getattr(authority, "cancel_ticket", None)
        try:
            if callable(cancel_ticket):
                outcome = cancel_ticket(request, ticket)
            else:
                authority.cancel(request, ticket=ticket)
                outcome = "cancelled"
        except Exception as exc:
            # The cancellation is not proven. A fault never means
            # "withdrawn": an uncancelled entry can promote after the
            # request was already rejected.
            code = str(getattr(exc, "code", "") or "")
            if code in GONE_TICKET_CODES:
                return "already_terminal"
            return "unreconciled"
        text = str(outcome or "").strip().lower()
        if text in ("cancelled", "canceled", "withdrawn"):
            return "withdrawn"
        if text == "gone":
            return "already_terminal"
        if text in ("unreconciled", "unknown", "queued"):
            return "unreconciled"
        if text == "promotion_won":
            return "promotion_won"
        # An unrecognised outcome is not proof of withdrawal.
        return "unreconciled"

    def _batch_capacity_context(self, record: Any) -> Any:
        """Build the immutable physical capacity context for one job.

        The Go authority enforces SCOPED concurrency limits, so the
        permit must carry the COMPLETE executable identity: the
        provider/account/environment, the resolved executable model, the
        canonical target, the endpoint, and the outbound
        credential-capacity scope. A permit missing any of those is not
        a physical scope at all -- it would be admitted against an
        unscoped ceiling.

        The context is built ONCE, from the already-resolved job
        selection, and is immutable: the permit may not drift to another
        provider, account, model, target, or credential scope.

        Raises :class:`BatchHeadroomNotConfigured` when the scope is
        incomplete, so an unscoped permit is never admitted.
        """
        from gateway.runtime.capacity_authority import CapacityBinding

        job_id = str(getattr(record, "job_id", "") or "")

        def _field(name: str) -> str:
            try:
                return str(getattr(record, name, "") or "")
            except Exception:
                return ""

        provider = _field("provider")
        account = _field("account")
        environment = _field("environment")
        model = _field("model")
        target_id = _field("target_id")
        endpoint = _field("endpoint")
        credential_scope = _field("credential_scope")
        client = _field("client") or self.probe_client
        runtime_generation = 0
        try:
            runtime_generation = int(
                getattr(record, "runtime_generation", 0) or 0)
        except (TypeError, ValueError):
            runtime_generation = 0

        # A native batch job may declare SEVERAL executable models. One
        # model-scoped permit cannot represent independent per-model
        # ceilings, so the scope must be unambiguous: exactly one
        # executable model is admissible. Anything else is refused
        # explicitly instead of being charged to an arbitrary model.
        models = []
        try:
            raw_models = getattr(record, "models", None)
        except Exception:
            raw_models = None
        if raw_models:
            try:
                models = [str(m or "").strip()
                          for m in raw_models if str(m or "").strip()]
            except Exception:
                models = []
        if not models and model:
            models = [model]
        distinct = sorted(set(models))
        if len(distinct) > 1:
            raise BatchHeadroomNotConfigured(
                "native batch job %r declares multiple executable models "
                "(%s); a single model-scoped capacity permit cannot "
                "represent independent per-model ceilings, so the "
                "submission is refused rather than charged to an "
                "arbitrary model"
                % (job_id, ", ".join(distinct)))
        model = distinct[0] if distinct else ""

        missing = [name for name, value in (
            ("provider", provider), ("model", model),
            ("target_id", target_id)) if not value]
        if missing:
            raise BatchHeadroomNotConfigured(
                "native batch job %r has an incomplete executable "
                "capacity scope (missing: %s); the Go authority enforces "
                "scoped limits, so an unscoped permit is never admitted"
                % (job_id, ", ".join(missing)))

        return CapacityBinding(
            provider_id=provider,
            account_id=account,
            environment=environment,
            model_id=model,
            target_id=target_id,
            endpoint=endpoint,
            credential_scope=credential_scope,
            client_id=client,
            workload_class="background",
            runtime_generation=runtime_generation,
        )

    def _acquire_go(self, record: Any,
                    authority_factory: Any = None) -> "GoHeadroomPermit":
        """Admit the background submission via the pinned Go authority.

        Builds ONE background-priority :class:`CapacityRequest` from
        the job's immutable capacity context (the complete executable
        identity: provider, account, environment, model, target,
        endpoint, credential scope) and admits it through the authority
        pinned for this job's logical id (``batch-<job_id>``: no
        mid-handoff authority switch). ``admitted`` returns a held
        :class:`GoHeadroomPermit`; a ``queued`` verdict waits bounded
        for the grant and cancels the exact ticket when it does not
        grant, so a timed-out contender never leaks a promotable
        queue entry. Every other outcome fails closed typed.
        """
        from gateway.runtime.capacity_authority import gateway_worker_id
        job_id = ""
        try:
            job_id = str(getattr(record, "job_id", "") or "")
        except Exception:
            job_id = ""
        if not job_id:
            raise BatchHeadroomNotConfigured(
                "foreground headroom reservation is required in go "
                "capacity mode but the record carries no job id to pin "
                "the Go authority; failing closed")
        try:
            client = str(getattr(record, "client", "") or self.probe_client)
        except Exception:
            client = self.probe_client
        binding = self._batch_capacity_context(record)
        logical_id = "batch-%s" % job_id
        request = binding.initial_request(
            logical_request_id=logical_id,
            priority=self.submit_priority,
            deadline_unix_nano=0,
            idempotency_key="go-batch-%s" % job_id,
            worker_id=gateway_worker_id(),
        )
        factory = self._go_authority_factory(authority_factory)
        try:
            authority = factory(None, logical_id, mode="go")
        except Exception as exc:
            raise BatchHeadroomUnavailable(
                "foreground headroom Go authority unavailable for "
                f"batch job {job_id!r}: {exc}") from exc
        try:
            acquired = authority.acquire(
                request, timeout_s=self.probe_timeout)
        except Exception as exc:
            raise BatchHeadroomUnavailable(
                "foreground headroom Go acquire failed for batch job "
                f"{job_id!r}: {exc}") from exc
        verdict = str(getattr(acquired, "verdict", "") or "")
        ticket = getattr(acquired, "ticket", None)
        if verdict == "admitted" and ticket is not None:
            return GoHeadroomPermit(
                authority, ticket, client=client,
                priority=self.submit_priority, model="")
        if verdict == "queued" and ticket is not None:
            try:
                granted = authority.wait_grant(
                    ticket, timeout_s=self.probe_timeout)
            except Exception as exc:
                outcome = self._cancel_go_ticket(authority, request, ticket)
                raise BatchHeadroomUnavailable(
                    "foreground headroom Go wait failed for batch job "
                    f"{job_id!r}: {exc} (cancellation outcome: "
                    f"{outcome})") from exc
            if granted:
                return GoHeadroomPermit(
                    authority, ticket, client=client,
                    priority=self.submit_priority, model="")
            outcome = self._cancel_go_ticket(authority, request, ticket)
            # Report the cancellation outcome honestly: an unproven
            # cancellation is NOT a withdrawn queue entry, and an
            # uncancelled entry can promote after the request was
            # already rejected.
            raise BatchHeadroomUnavailable(
                "foreground headroom Go queue wait timed out for batch "
                f"job {job_id!r}; cancellation outcome: {outcome}")
        reason = str(getattr(acquired, "reason", "") or verdict
                     or "admission_rejected")
        raise BatchHeadroomUnavailable(
            "foreground headroom unavailable in go capacity mode for "
            f"batch job {job_id!r}: {reason}")

    def acquire(self, record: Any = None, *, capacity_mode: Optional[str] = None,
                authority_factory: Any = None) -> Optional[Any]:
        """Hold this background submission's slot across its handoff.

        Admits the submission at background priority from the shared
        admission authority, then enforces the reserve as a
        post-acquisition condition under the authority's reservation
        lock: only if the remaining capacity AFTER this acquisition
        still covers ``reserve`` is a :class:`HeadroomPermit` returned.
        Otherwise the reservation is handed straight back and a typed
        fail-closed error is raised -- the reserved slot is never
        occupied by the batch handoff itself.

        In ``go`` capacity mode (explicit kwarg, else the record's
        ``capacity_mode`` attribute, else the guard default) the
        submission is admitted through the pinned Go authority instead
        and a :class:`GoHeadroomPermit` is returned; the Go side owns
        headroom enforcement. The Python-mode path below it is
        unchanged.

        Returns ``None`` when the guard is disabled (no-op). Raises
        typed fail-closed errors when headroom is unavailable. The
        caller must release the permit as soon as the provider submit
        outcome is determined, on every path.
        """
        if not self.enabled:
            return None
        if self._is_go_mode(record, capacity_mode):
            return self._acquire_go(record, authority_factory)
        controller, entry = self._admit_probe(self.submit_priority)
        # Post-acquisition reserve gate: evaluated while holding the
        # authority's reservation lock so concurrent background
        # handoffs decide on the same atomic state. The conditional
        # release below runs OUTSIDE that lock through the controller's
        # canonical release path (which takes locks in the existing
        # controller-then-budget order), so no new lock order is
        # introduced. Safety does not depend on release atomicity: a
        # keeper verified remaining >= reserve with its own ticket
        # counted, and the authority caps total active at capacity, so
        # two keepers cannot coexist.
        with self._reservation_lock(controller):
            active, capacity = self._authoritative_counts()
            keep = not (active > capacity - self.reserve)
        if not keep:
            try:
                controller.release(
                    self.probe_client, self.submit_priority, "",
                    ticket=entry)
            except Exception as exc:
                raise BatchHeadroomUnavailable(
                    "foreground headroom reserve would be violated "
                    f"(active={active}, capacity={capacity}, "
                    f"reserved-for-foreground={self.reserve}) and the "
                    f"over-reserve reservation could not be released: "
                    f"{exc}") from exc
            raise BatchHeadroomUnavailable(
                "foreground headroom reserve would be violated: "
                f"active={active}, capacity={capacity}, "
                f"reserved-for-foreground={self.reserve}")
        return HeadroomPermit(
            controller, entry, client=self.probe_client,
            priority=self.submit_priority, model="")

    def check(self, record: Any = None) -> None:
        """Raise unless a foreground slot is provably available right now.

        No-op when disabled (the default). Fails closed typed when
        headroom is required but no controller/capacity is available.
        This is a priority-0 foreground probe that is released
        immediately: it answers "could foreground proceed?" while
        :meth:`acquire` answers "may this background submission
        proceed?" -- at the reserve boundary the probe passes and the
        background handoff is refused. For submission handoffs prefer
        ``acquire``, which holds the proven slot across the handoff
        instead of releasing it before the submit.
        """
        if not self.enabled:
            return
        _controller, entry = self._admit_probe(0)
        try:
            return None
        finally:
            try:
                _controller.release(
                    self.probe_client, 0, "", ticket=entry)
            except Exception:
                pass

    def __call__(self, record: Any = None) -> None:
        return self.check(record)


__all__ = ["ForegroundHeadroomGuard", "GoHeadroomPermit", "HeadroomPermit"]
