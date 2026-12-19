"""Local Python implementation of the capacity-authority adapter."""
from __future__ import annotations

import time
from typing import Any, Dict

from gateway.runtime.capacity_authority import (
    MODE_PYTHON,
    OUTCOMES,
    AcquireResult,
    AuthoritySnapshot,
    CancelResult,
    CapacityAuthority,
    CapacityAuthorityError,
    CapacityRequest,
    ReleaseResult,
    RenewResult,
    _is_go_ticket,
)

# Terminal admission states that mean "no execution permit", even when
# observed on a set Event (e.g. a granted ticket released by the
# release/disconnect race keeps is_set() true with state
# client_disconnected). Anything else on a set ticket counts as granted.
_TERMINAL_DENY_STATES = frozenset({
    "rejected",
    "timed_out",
    "client_disconnected",
    "controller_shutdown",
    "gateway_draining",
})


class PythonCapacityAuthority(CapacityAuthority):
    """Execution authority delegating to the live local admission path.

    Zero behavior change: ``acquire`` calls ``handler._admit_request``
    with the same kwargs the coordinator passes today; ``release``
    performs the exact controller release the holder performs; the
    mirror is never consulted for decisions.
    """

    mode = MODE_PYTHON

    def __init__(self, handler: Any) -> None:
        self._handler = handler

    def _controller(self) -> Any:
        return self._handler._ctl()

    def acquire(self, request: CapacityRequest,
                timeout_s: float = 0.0) -> AcquireResult:
        """Admit through the live local path with coordinator parity.

        Calls ``handler._admit_request`` with the exact kwargs the
        coordinator passes today: the real log entry (queue-entry
        evidence), the request-owned logical ticket (one RPM unit per
        logical request), the retry attempt identity (attempt +
        wait_for_cooldown), the full pinned provider/account/
        credential/target identity, and the caller-owned result
        diagnostic (real admission diagnostics flow back to the
        caller, not into a discarded stub dict). The queue wait is
        capped by the request's wall-clock deadline when one is set.
        Cancellation propagation and the server's admission hooks
        (_on_admission_wait/_on_admission_granted) run inside the real
        method, unchanged.
        """
        try:
            budget = max(0.0, float(timeout_s or 0.0))
        except (TypeError, ValueError):
            budget = 0.0
        if request.deadline_unix_nano:
            # The wall-clock deadline only ever CAPS the queue wait
            # (a min), never extends it: timeout_s=0 still means "no
            # wait" even with a generous deadline attached.
            try:
                remaining = (int(request.deadline_unix_nano)
                             - time.time_ns()) / 1e9
                budget = max(0.0, min(budget, remaining))
            except (TypeError, ValueError, OverflowError):
                pass
        try:
            attempt = max(1, int(request.attempt or 1))
        except (TypeError, ValueError):
            attempt = 1
        diagnostic = request.result_diagnostic
        if diagnostic is None:
            diagnostic = {}
        kwargs: Dict[str, Any] = {
            "timeout": budget,
            "attempt": attempt,
            "wait_for_cooldown": bool(request.wait_for_cooldown),
            "result_diagnostic": diagnostic,
            "logical": request.logical_ticket,
            "provider": request.provider_id or None,
            "account": request.account_id or None,
            "credential": request.credential_id or None,
        }
        try:
            import inspect as _inspect
            sig = _inspect.signature(self._handler._admit_request)
            has_varkw = any(
                p.kind == _inspect.Parameter.VAR_KEYWORD
                for p in sig.parameters.values())
            if (has_varkw or "target_key" in sig.parameters
                    ) and request.target_id:
                kwargs["target_key"] = request.target_id
            if (has_varkw or "endpoint" in sig.parameters
                    ) and request.endpoint:
                kwargs["endpoint"] = request.endpoint
        except Exception:
            pass
        try:
            ticket = self._handler._admit_request(
                request.log_entry, request.client_id or "unknown",
                request.priority, request.model_id or "",
                **kwargs)
        except CapacityAuthorityError:
            raise
        except Exception as exc:
            raise CapacityAuthorityError("admit_failed",
                                         str(exc)[:200])
        if ticket is None:
            reason = str(diagnostic.get("rejection_reason",
                                        "admission_rejected"))
            return AcquireResult(verdict="rejected", reason=reason,
                                 ticket=None)
        # A live-but-ungranted Event is still queued: the caller must
        # wait_grant. A granted Event (is_set, no deny state) is
        # admitted — including when it was queued on the way there.
        # Non-Event handles (test doubles) keep the legacy signal.
        is_set = getattr(ticket, "is_set", None)
        if callable(is_set):
            try:
                granted = bool(is_set())
            except Exception as exc:
                raise CapacityAuthorityError("wait_failed",
                                             str(exc)[:200])
            if not granted:
                state = str(getattr(ticket, "_admission_state", "")
                            or "")
                reason = str(getattr(ticket, "_rejection_reason", "")
                             or diagnostic.get("rejection_reason",
                                               "") or state
                             or "queued")
                return AcquireResult(verdict="queued", reason=reason,
                                     ticket=ticket)
            if not self._ticket_granted(ticket):
                reason = str(getattr(ticket, "_rejection_reason", "")
                             or diagnostic.get("rejection_reason",
                                               "") or "admission_rejected")
                return AcquireResult(verdict="rejected", reason=reason,
                                     ticket=None)
            return AcquireResult(verdict="admitted", reason="admitted",
                                 ticket=ticket)
        try:
            queued = bool(getattr(ticket, "_was_queued", False))
        except Exception:
            queued = False
        if queued:
            return AcquireResult(verdict="queued", reason="queued",
                                 ticket=ticket)
        return AcquireResult(verdict="admitted", reason="admitted",
                             ticket=ticket)

    @staticmethod
    def _ticket_granted(ticket: Any) -> bool:
        """True only if the ticket holds a live execution permit.

        Inspects the terminal admission state: a set Event alone is
        NOT admission (the release/disconnect race leaves granted-then-
        released tickets set with a deny state).
        """
        try:
            if getattr(ticket, "_cancelled", False):
                return False
            state = str(getattr(ticket, "_admission_state", "")
                        or "admitted")
        except Exception as exc:
            raise CapacityAuthorityError("wait_failed",
                                         str(exc)[:200])
        return state not in _TERMINAL_DENY_STATES

    def wait_grant(self, ticket: Any, timeout_s: float = 0.0,
                     cancel_check: Any = None) -> bool:
        """Wait for a queued ticket; True only on a live permit.

        A set Event is inspected, not trusted: terminal deny states
        (rejected/timed_out/disconnect/shutdown/drain) and the
        cancelled flag mean False even when is_set() is true. A real
        wait delegates to the controller's wait_for_admission (real
        cancellation propagation, drain/shutdown handling); a zero
        timeout only polls and never dequeues or mutates the ticket.
        An explicit ``cancel_check`` wins over the handler-derived
        one; a firing check aborts the wait fail-closed instead of
        sleeping out the timeout.
        """
        if ticket is None:
            return False
        if _is_go_ticket(ticket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Python-issued ticket")
        if callable(cancel_check):
            try:
                if bool(cancel_check()):
                    raise CapacityAuthorityError(
                        "client_disconnected",
                        "wait aborted: caller cancelled")
            except CapacityAuthorityError:
                raise
            except Exception:
                pass
        try:
            timeout = max(0.0, float(timeout_s or 0.0))
        except (TypeError, ValueError):
            timeout = 0.0
        is_set = getattr(ticket, "is_set", None)
        if not callable(is_set):
            # Non-Event handle (test double): already-granted permit.
            return True
        try:
            if is_set():
                return self._ticket_granted(ticket)
        except CapacityAuthorityError:
            raise
        except Exception as exc:
            raise CapacityAuthorityError("wait_failed",
                                         str(exc)[:200])
        if timeout <= 0:
            # Poll only: never dequeue or mutate on a zero wait.
            return False
        try:
            controller = self._controller()
        except Exception:
            controller = None
        waiter = getattr(controller, "wait_for_admission", None)
        if callable(waiter):
            if not callable(cancel_check):
                cancel_check = getattr(self._handler,
                                       "_client_is_disconnected", None)
                if not callable(cancel_check):
                    cancel_check = None
            try:
                granted = bool(waiter(
                    ticket, timeout=timeout,
                    cancel_check=cancel_check,
                    result_diagnostic={}))
            except CapacityAuthorityError:
                raise
            except Exception as exc:
                raise CapacityAuthorityError("wait_failed",
                                             str(exc)[:200])
            # Trust but verify: the controller reported admission;
            # the ticket state must agree it holds a live permit.
            return granted and self._ticket_granted(ticket)
        wait = getattr(ticket, "wait", None)
        if not callable(wait):
            return True
        try:
            wait(timeout)
        except Exception as exc:
            raise CapacityAuthorityError("wait_failed",
                                         str(exc)[:200])
        try:
            if not is_set():
                return False
            return self._ticket_granted(ticket)
        except CapacityAuthorityError:
            raise
        except Exception as exc:
            raise CapacityAuthorityError("wait_failed",
                                         str(exc)[:200])

    def cancel(self, request: CapacityRequest,
               queue_token: str = "",
               ticket: Any = None) -> CancelResult:
        """Withdraw the actual queued ticket object.

        The ticket object is required: the local controller indexes
        queued work by entry object, so a token string can never
        identify it (a token-only cancel would be a no-op masquerading
        as cancellation and is refused fail-closed). An already-granted
        ticket is not withdrawable — it settles via release — so that
        case honestly reports removed=0.
        """
        if ticket is not None and _is_go_ticket(ticket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Python-issued ticket")
        if ticket is None:
            raise CapacityAuthorityError(
                "invalid_ticket",
                "python cancel requires the live ticket object")
        try:
            controller = self._controller()
            reject = getattr(controller, "reject_queued", None)
            if not callable(reject):
                raise CapacityAuthorityError(
                    "cancel_failed",
                    "controller has no queue withdrawal")
            # Withdraw-on-disconnect parity: the legacy race in
            # _admit_request withdraws queued tickets as
            # client_disconnected so downstream accounting treats the
            # abandon as a disconnect, not a capacity signal.
            removed = 1 if reject(ticket,
                                  "client_disconnected") else 0
            return CancelResult(removed=removed)
        except CapacityAuthorityError:
            raise
        except Exception as exc:
            raise CapacityAuthorityError("cancel_failed",
                                         str(exc)[:200])

    def release(self, ticket: Any, *,
                outcome: str = "succeeded") -> ReleaseResult:
        """Exactly the controller release the holder performs today.

        Identity comes from the ticket's admit-time record
        (``_client``/``_priority``/``_model``, the same fields the
        controller itself prefers) with the legacy ``_budget_*``
        fallback, so the release lands on the same counters the
        admission charged. ``duplicate`` reports whether the ticket
        was already released before this call (second release on one
        ticket), mirroring the Go authority's duplicate flag.
        """
        if ticket is None:
            return ReleaseResult(settled=True, duplicate=True)
        if _is_go_ticket(ticket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Python-issued ticket")
        if outcome not in OUTCOMES:
            raise CapacityAuthorityError("invalid_request",
                                         "bad outcome %r" % (outcome,))
        try:
            duplicate = bool(getattr(ticket, "_released", False))
        except Exception:
            duplicate = False
        try:
            controller = self._controller()
            client = (getattr(ticket, "_client", None)
                      or getattr(ticket, "_budget_client", None)
                      or "")
            priority = getattr(ticket, "_priority", None)
            if priority is None:
                priority = getattr(ticket, "_budget_priority", 1)
            try:
                priority = int(priority)
            except (TypeError, ValueError):
                priority = 1
            model = (getattr(ticket, "_model", None)
                     or getattr(ticket, "_budget_model", None)
                     or "")
            controller.release(client, priority, model,
                               cancelled=(outcome == "cancelled"),
                               ticket=ticket)
        except CapacityAuthorityError:
            raise
        except Exception as exc:
            raise CapacityAuthorityError("release_failed",
                                         str(exc)[:200])
        return ReleaseResult(settled=True, duplicate=duplicate)

    def renew(self, ticket: Any,
              additional_ttl_ms: int = 60000) -> RenewResult:
        """Local path has no leases; renewal is a no-op success."""
        if ticket is None:
            raise CapacityAuthorityError("not_found",
                                         "no ticket to renew")
        if _is_go_ticket(ticket):
            raise CapacityAuthorityError("ownership_mismatch",
                                         "not a Python-issued ticket")
        return RenewResult(ok=True, note="no-lease-local-path")

    def snapshot(self) -> AuthoritySnapshot:
        try:
            status = dict(self._controller().get_status())
        except Exception:
            status = {}
        return AuthoritySnapshot(mode=self.mode, detail=status)
