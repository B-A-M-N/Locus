"""Initial admission orchestration for Go capacity authority mode."""
from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Callable, Literal, Mapping, Optional

from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityBinding,
    gateway_worker_id,
)
from gateway.runtime.coordinator_support import map_admission_rejection


@dataclass(frozen=True)
class GoInitialAdmissionContext:
    """Pinned, already-resolved inputs for one initial Go admission."""

    client: str
    priority: int
    timeout_s: float
    logical_request_id: str
    logical_ticket: Any
    provider_id: str
    account_id: str
    environment: str
    model_id: str
    target_id: str
    endpoint: str
    credential_scope: str
    runtime_generation: int
    idempotency_key: str
    log_entry: Any
    diagnostics: Mapping[str, Any]
    cancel_check: Any = None
    controller: Any = None


@dataclass(frozen=True)
class GoInitialAdmissionResult:
    """Typed outcome adapted to the coordinator's existing tuple contract."""

    disposition: Literal["admitted", "disconnected", "rejected"]
    value: Any = None
    diagnostics: Mapping[str, Any] = field(
        default_factory=lambda: MappingProxyType({}))

    def as_legacy_tuple(self) -> tuple[str, Any]:
        return self.disposition, self.value


class CoordinatorGoAdmission:
    """Own Go health gating, probe claim, acquire, wait, and handoff policy.

    The authority factory is injected by the caller. That keeps the established
    ``coordinator_admission.capacity_authority_for`` patch point and leaves the
    sidecar authority, ticket, and admission holder as their own state owners.
    """

    def __init__(self, handler: Any,
                 authority_factory: Callable[..., Any]) -> None:
        self._handler = handler
        self._authority_factory = authority_factory

    def admit(self, context: GoInitialAdmissionContext) -> GoInitialAdmissionResult:
        diagnostic = dict(context.diagnostics or {})
        handler = self._handler
        controller = context.controller
        if controller is None:
            controller = handler._ctl()
        try:
            priority = int(context.priority)
        except (TypeError, ValueError):
            priority = 1

        try:
            health_reason = controller.provider_health_gate(
                context.client, priority, context.model_id,
                provider=context.provider_id or None,
                account=context.account_id or None,
                endpoint=context.endpoint or None,
                target_key=context.target_id or None,
            )
        except Exception as exc:
            health_reason = "provider_health_unavailable"
            diagnostic["health_gate_error"] = (
                "%s: %s" % (type(exc).__name__, exc))[:256]
        if health_reason:
            diagnostic["rejection_reason"] = health_reason
            diagnostic["retry_admission_reason"] = health_reason
            return self._reject(diagnostic, controller)

        try:
            probe_claim = controller.claim_circuit_probe(
                context.model_id,
                provider=context.provider_id or "",
                account=context.account_id or "",
                endpoint=context.endpoint or "",
                target_key=context.target_id or "",
            )
        except Exception as exc:
            probe_claim = None
            diagnostic["probe_claim_error"] = (
                "%s: %s" % (type(exc).__name__, exc))[:256]
        if probe_claim is not None and not probe_claim.claimed:
            reason = probe_claim.reason or "provider_circuit_open"
            diagnostic["rejection_reason"] = reason
            diagnostic["retry_admission_reason"] = reason
            return self._reject(diagnostic, controller)
        if probe_claim is None:
            reason = "provider_health_unavailable"
            diagnostic["rejection_reason"] = reason
            diagnostic["retry_admission_reason"] = reason
            return self._reject(diagnostic, controller)

        def release_probe_claim() -> None:
            try:
                controller.release_circuit_probe(probe_claim)
            except Exception:
                pass

        try:
            timeout = max(0.0, float(context.timeout_s or 0.0))
        except (TypeError, ValueError):
            timeout = 0.0
        deadline_unix_nano = 0
        if timeout > 0:
            try:
                import time
                deadline_unix_nano = time.time_ns() + int(timeout * 1_000_000_000)
            except Exception:
                deadline_unix_nano = 0
        idempotency_key = str(context.idempotency_key or "")
        if not idempotency_key:
            idempotency_key = "go-%s-a1" % context.logical_request_id

        binding = CapacityBinding(
            provider_id=context.provider_id,
            account_id=context.account_id,
            environment=context.environment,
            model_id=context.model_id,
            target_id=context.target_id,
            endpoint=context.endpoint,
            credential_scope=context.credential_scope,
            client_id=context.client,
            workload_class=("foreground" if priority <= 1 else "background"),
            runtime_generation=context.runtime_generation,
        )
        request = binding.initial_request(
            logical_request_id=context.logical_request_id,
            worker_id=gateway_worker_id(),
            priority=priority,
            deadline_unix_nano=deadline_unix_nano,
            idempotency_key=idempotency_key,
            logical_ticket=context.logical_ticket,
            log_entry=context.log_entry,
            result_diagnostic=diagnostic,
        )
        try:
            authority = self._authority_factory(
                handler, context.logical_request_id, mode="go")
            acquired = authority.acquire(request, timeout_s=timeout)
        except Exception:
            release_probe_claim()
            raise
        self._bind_ticket(acquired.ticket, request, authority)

        if acquired.verdict == "admitted":
            self._handoff_probe_claim(acquired.ticket, probe_claim,
                                      context.logical_ticket,
                                      release_probe_claim)
            return self._result("admitted", acquired.ticket, diagnostic)

        reason = str(acquired.reason or acquired.verdict or "admission_rejected")
        if acquired.verdict == "queued":
            try:
                granted = authority.wait_grant(
                    acquired.ticket, timeout_s=timeout,
                    cancel_check=context.cancel_check)
            except CapacityAuthorityError as exc:
                try:
                    failure_ticket = getattr(exc, "ticket", None) or acquired.ticket
                    cancel_state = authority.cancel_ticket(request, failure_ticket)
                except Exception:
                    cancel_state = "unknown"
                release_probe_claim()
                if cancel_state in ("unreconciled", "unknown"):
                    diagnostic["go_cancel_state"] = cancel_state
                reason = str(exc.code or "admission_rejected")
                diagnostic["rejection_reason"] = reason
                diagnostic["retry_admission_reason"] = reason
                diagnostic["go_verdict"] = str(acquired.verdict)
                diagnostic["go_reason"] = str(exc)[:256]
                if reason == "client_disconnected":
                    return self._result("disconnected", None, diagnostic)
                return self._reject(diagnostic, controller)
            if granted:
                self._handoff_probe_claim(acquired.ticket, probe_claim,
                                          context.logical_ticket,
                                          release_probe_claim)
                return self._result("admitted", acquired.ticket, diagnostic)
            try:
                cancel_state = authority.cancel_ticket(request, acquired.ticket)
            except Exception:
                cancel_state = "unknown"
            release_probe_claim()
            if cancel_state in ("unreconciled", "unknown"):
                diagnostic["go_cancel_state"] = cancel_state
            reason = "admission_timeout"
        else:
            # A direct non-queued refusal has no future handoff path. Return
            # the half-open probe slot immediately so a later request can retry.
            release_probe_claim()

        diagnostic["rejection_reason"] = reason
        diagnostic["retry_admission_reason"] = reason
        diagnostic["go_verdict"] = str(acquired.verdict)
        diagnostic["go_reason"] = str(acquired.reason or "")
        return self._reject(diagnostic, controller)

    @staticmethod
    def _bind_ticket(ticket: Any, request: Any, authority: Any) -> None:
        try:
            ticket._grant_request = request
        except Exception:
            pass
        try:
            ticket._authority = authority
        except Exception:
            pass

    @staticmethod
    def _handoff_probe_claim(ticket: Any, claim: Any, logical_ticket: Any,
                             release: Callable[[], None]) -> None:
        try:
            ticket._logical_ticket = logical_ticket
        except Exception:
            pass
        try:
            ticket._circuit_probe_claim = claim
        except Exception:
            release()

    def _reject(self, diagnostic: dict[str, Any],
                controller: Any = None) -> GoInitialAdmissionResult:
        try:
            owner = controller if controller is not None else self._handler._ctl()
            status = dict(owner.get_status())
        except Exception:
            status = {}
        rejection = map_admission_rejection(dict(diagnostic), status)
        return self._result("rejected", rejection, diagnostic)

    @staticmethod
    def _result(disposition: Literal["admitted", "disconnected", "rejected"],
                value: Any, diagnostic: Mapping[str, Any]
                ) -> GoInitialAdmissionResult:
        return GoInitialAdmissionResult(
            disposition=disposition,
            value=value,
            diagnostics=MappingProxyType(dict(diagnostic)),
        )
