from __future__ import annotations

import time
from dataclasses import dataclass, replace
from typing import Any, Optional

from gateway.runtime.context import (
    RequestPlan, RequestResources, RuntimeGeneration, new_logical_request_id,
)
from gateway.runtime.coordinator_support import *  # shared protocol helpers
from gateway.runtime.coordinator_support import _attempt_category

class CoordinatorCredentialsMixin:
    _CAPACITY_REASONS = frozenset({
        "admission_capacity", "model_capacity", "credential_capacity",
        "provider_circuit_open",
    })
    _RETRY_DECISION_FOR_ABANDON_CODE = {
        "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN": "cooldown_exceeds_budget",
        "GATEWAY_RETRY_BUDGET_EXHAUSTED": "retry_budget_exhausted",
        "GATEWAY_RETRY_ADMISSION_TIMEOUT": "admission_capacity_timeout",
        "GATEWAY_RETRY_ADMISSION_REJECTED": "admission_rejected",
    }

    def acquire_credential(self, plan: RequestPlan,
                           resources: RequestResources,
                           allow_passthrough: Any = None,
                           selected_credential: Any = None) -> Any:
        """Atomically lease the plan's executable credential into scope.

        Uses the EXECUTABLE target (``plan.target``) when routing has
        bound one -- provider AND account come from the target, never
        from the inbound route alone -- and falls back to the
        route-derived identity only for pre-routing plans. Uses
        ``lease_for_target`` (select + pin + secret under one lock) and
        registers the lease with ``resources`` immediately, so its
        lifetime ends in resource-scope cleanup -- never in a retry or
        error branch. Returns the ``CredentialBinding``.

        Passthrough policy: ``None`` (default) keeps the historical
        fallback only when no credential manager is configured; a
        configured manager with no assignable credential fails closed
        (typed local failure, zero upstream calls) instead of silently
        downgrading. Pass ``True`` explicitly only to reproduce the
        legacy inline fallback during migration; the managed-only policy
        decision itself belongs to validated configuration (P1-02).
        """
        from gateway.credentials.resolution import (
            credential_identity_for,
            ManagedCredentialUnavailable,
            resolve_credential_binding,
            route_account_identity,
        )
        from gateway.credentials.health import default_registry

        generation = plan.generation
        route = getattr(plan, "route", None)
        environment = getattr(route, "environment", "") or ""
        target = getattr(plan, "target", None)
        if target is not None and getattr(target, "provider", ""):
            provider = target.provider
            account = (getattr(target, "account", "")
                       or route_account_identity(environment))
        else:
            provider = (getattr(plan, "route_provider", "")
                        or getattr(plan, "target_provider", ""))
            account = route_account_identity(environment)
        manager = getattr(generation, "credential_manager", None)
        if allow_passthrough is None:
            allow_passthrough = manager is None
        # Fail fast on an exhausted/invalid credential: zero upstream
        # contact. The resolution layer re-checks after lease selection;
        # this pre-check covers the env-var path before any dispatch.
        if manager is None:
            try:
                _identity = credential_identity_for(
                    environment,
                    getattr(getattr(generation, "config", None),
                            "provider_id", ""))
                _ok, _state, _detail = default_registry().dispatchable(
                    _identity)
                if not _ok:
                    raise ManagedCredentialUnavailable(
                        f"credential {_identity} is {_state}: {_detail}"
                    )
            except ManagedCredentialUnavailable:
                raise
            except Exception as exc:
                # Health-lookup FAILURE (not an unobserved identity,
                # which returns ok=True): managed-only routes fail
                # closed on unknown health; other environments follow
                # the explicit degraded-operation policy (proceed
                # without health evidence -- the resolution layer
                # re-checks after lease selection).
                from gateway.credentials.resolution import (
                    MANAGED_ONLY_ENVIRONMENTS as _STRICT_ENVS)
                if environment in _STRICT_ENVS:
                    raise ManagedCredentialUnavailable(
                        "credential health unknown for environment "
                        "%r, failing closed: %s" % (
                            environment, type(exc).__name__)) from exc
                pass
        if manager is not None:
            from gateway.credentials.resolution import CredentialBinding
            select = getattr(manager, "select", None)
            lease_selected = getattr(manager, "_lease_for_selection", None)
            if not callable(select) or not callable(lease_selected):
                # Compatibility for credential-manager implementations that
                # expose only the established atomic lease_for_target API.
                # The live CredentialManager supports selection/revalidation;
                # this path also keeps explicit passthrough policy intact.
                binding = resolve_credential_binding(
                    manager, provider, account, environment,
                    getattr(getattr(generation, "config", None),
                            "provider_id", ""),
                    allow_passthrough=allow_passthrough,
                )
            else:
                if selected_credential is None:
                    # Direct coordinator callers (for example administrative
                    # probes) may not have an admission step. Select now; the
                    # request path passes its pre-admission selection explicitly
                    # and revalidates that exact version after waiting.
                    selected_credential = select(provider, account)
                if selected_credential is None:
                    # Preserve the configured passthrough policy when no
                    # managed credential is assignable; normal production
                    # requests still fail closed unless explicitly enabled.
                    binding = resolve_credential_binding(
                        manager, provider, account, environment,
                        getattr(getattr(generation, "config", None),
                                "provider_id", ""),
                        allow_passthrough=allow_passthrough,
                    )
                else:
                    lease = lease_selected(selected_credential)
                    if lease is None:
                        raise ManagedCredentialUnavailable(
                            "selected credential changed or became unavailable while "
                            "waiting for admission"
                        )
                    identity = selected_credential.credential_id
                    try:
                        _ok, _state, _detail = default_registry().dispatchable(
                            identity,
                            credential_version=selected_credential.version)
                    except Exception:
                        lease.release()
                        raise ManagedCredentialUnavailable(
                            "credential health could not be checked"
                        )
                    if not _ok:
                        lease.release()
                        raise ManagedCredentialUnavailable(
                            f"credential {identity} is {_state}: {_detail}"
                        )
                    try:
                        secret = lease.secret().reveal()
                    except Exception:
                        lease.release()
                        raise
                    binding = CredentialBinding(
                        mode="managed", lease=lease, secret=secret,
                        credential_health_identity=identity)
        else:
            binding = resolve_credential_binding(
                manager,
                provider,
                account,
                environment,
                getattr(getattr(generation, "config", None),
                        "provider_id", ""),
                allow_passthrough=allow_passthrough,
            )
        if binding.lease is not None:
            try:
                resources.register_lease(binding.lease)
            except Exception:
                # The scope was already closed (or registration itself
                # broke): the live lease must not escape unowned. Release
                # is idempotent, so scope cleanup stays safe too.
                binding.lease.release()
                raise
        return binding


    def select_credential_for_admission(self, plan: RequestPlan) -> tuple[str, Any]:
        """Select a stable credential identity without acquiring a lease.

        This runs before admission so queued requests own no secret or lease.
        The returned managed record is only a nonsecret selection token; the
        exact version is revalidated and leased after admission.
        """
        from gateway.credentials.resolution import (
            credential_identity_for, route_account_identity,
        )
        generation = plan.generation
        route = getattr(plan, "route", None)
        environment = getattr(route, "environment", "") or ""
        target = getattr(plan, "target", None)
        if target is not None and getattr(target, "provider", ""):
            provider = target.provider
            account = (getattr(target, "account", "")
                       or route_account_identity(environment))
        else:
            provider = (getattr(plan, "route_provider", "")
                        or getattr(plan, "target_provider", ""))
            account = route_account_identity(environment)
        manager = getattr(generation, "credential_manager", None)
        if manager is not None:
            record = manager.select(provider, account)
            return (getattr(record, "credential_id", "") if record else "",
                    record)
        provider_id = getattr(getattr(generation, "config", None),
                              "provider_id", "")
        return credential_identity_for(environment, provider_id), None


    def bind_executable_plan(self, plan: RequestPlan, body: bytes,
                             raw_model: Any, route_model: str,
                             method: str) -> Any:
        """Enforce model scope, resolve the executable target, bind it.

        Runs after the body is read but before admission: a denied or
        unroutable request must not consume a queue slot or contact the
        upstream. Returns ``("ok", new_plan, new_body, new_route_model,
        served_model)`` or ``("error", status, code, message)`` with the
        legacy path's exact mapping. The plan is immutable: binding
        returns a NEW plan, the inbound plan is untouched.
        """
        from gateway.security.auth import PrincipalError

        handler = self.handler
        try:
            handler._authorize_model(
                plan.principal, raw_model, route_model, method)
        except PrincipalError as exc:
            return ("error", exc.status, exc.code, str(exc))
        router = getattr(handler, "model_router", None)
        if router is None or not route_model:
            return ("ok", plan, body, route_model, route_model)
        permissions = (
            plan.principal.permissions
            if any(
                token.startswith(("provider:", "account:", "model:"))
                for token in plan.principal.permissions
            )
            else None
        )
        from gateway.router.execution import (
            apply_target_model,
            request_requirements,
        )
        from gateway.usage import estimate_tokens

        req_features, _ = request_requirements(body)
        routed = self.resolve_execution(
            router=router,
            requested_model=route_model,
            permissions=permissions,
            inbound_environment=getattr(plan.route, "environment", ""),
            required_features=req_features,
            context_tokens=estimate_tokens(
                body, handler.config.chars_per_token),
        )
        if routed[0] != "ok":
            _, status, code, message = routed
            return ("error", status, code, message)
        decision = routed[1]
        bound = self.bind_executable_target(plan, decision)
        target_model_id = getattr(decision.target, "model_id", "") or ""
        if target_model_id:
            body, _ = apply_target_model(body, target_model_id)
            route_model = target_model_id
        return ("ok", bound, body, route_model, decision.served_model)


    def acquire_admission(self, plan: RequestPlan, *, client: str,
                          priority: int, route_model: str,
                          timeout_s: float, log_entry: Any = None,
                          result_diagnostic: Any = None,
                          credential_identity: str = "") -> Any:
        """Admit the request through the generation's controller.

        Returns ``("admitted", event)`` on success, ``("disconnected",
        None)`` when the caller went away while queued, or
        ``("rejected", AdmissionRejection)`` carrying the exact legacy
        status/code/message mapping. The controller mechanics stay in
        the admission owner; only the call sequencing and the rejection
        contract move here. Admission happens AFTER routing/identity
        (a denied request must not consume a queue slot) and BEFORE
        credential acquisition (no lease is held while queued).
        """
        handler = self.handler
        if result_diagnostic is None:
            result_diagnostic = {}
        # One RPM unit per logical request: begin the request-owned
        # ticket here (after routing/identity, before any credential
        # is held) so the initial admission and every retry re-admit
        # share it. The shared decide skips RPM counting for ticketed
        # attempts; without a budget there is no RPM to count and the
        # legacy path is unchanged. A refused begin maps exactly like
        # the controller's own fail-fast RPM probe (same reason, same
        # retry hint keys), so callers cannot distinguish the two.
        logical = None
        try:
            controller = handler._ctl()
        except Exception:
            controller = None
        budget = getattr(controller, "shared_budget", None) \
            if controller is not None else None
        target = getattr(plan, "target", None)
        target_provider = getattr(target, "provider", "") or None
        target_account = getattr(target, "account", "") or None
        target_model = (
            getattr(target, "model_id", "")
            or getattr(plan, "target_model", "")
            or route_model
        )
        if budget is not None:
            try:
                logical = budget.begin_logical_request(
                    client,
                    provider=(target_provider or getattr(
                        controller, "shared_provider_id",
                        getattr(controller, "_provider_id", ""))),
                    model=target_model,
                    account=(target_account or getattr(
                        controller, "account", "")),
                )
            except Exception:
                logical = None
            if logical is None:
                reason = getattr(
                    budget, "last_rejection_reason", "") or \
                    "client_rate_limit"
                try:
                    retry_after = float(
                        controller._capacity_retry_after_seconds())
                except Exception:
                    retry_after = 0.0
                result_diagnostic["rejection_reason"] = reason
                result_diagnostic["retry_admission_reason"] = reason
                result_diagnostic["retry_after_seconds"] = retry_after
                diagnostic = controller.admission_diagnostic(
                    client, priority, route_model)
                diagnostic.update(result_diagnostic)
                return ("rejected", map_admission_rejection(
                    diagnostic, controller.get_status()))
        admission_kwargs = {
            "timeout": timeout_s,
            "result_diagnostic": result_diagnostic,
            "logical": logical,
            "provider": target_provider,
            "account": target_account,
        }
        if credential_identity:
            admission_kwargs["credential"] = credential_identity
        event = handler._admit_request(
            log_entry, client, priority, target_model, **admission_kwargs)
        if event is not None:
            try:
                event._logical_ticket = logical
            except Exception:
                pass
            return ("admitted", event)
        reason = result_diagnostic.get("rejection_reason", "")
        if reason == "client_disconnected":
            return ("disconnected", None)
        controller = handler._ctl()
        diagnostic = controller.admission_diagnostic(
            client, priority, route_model)
        diagnostic.update(result_diagnostic)
        return ("rejected", map_admission_rejection(
            diagnostic, controller.get_status()))


    def _reenter_for_retry(self, *, logical: Any, physical_number: int,
                           result: Any, retry_wait: Any,
                           cancel_check: Any, admission: Any,
                           retry_deadline_s: Any,
                           log_entry: Any = None) -> Any:
        """Release-then-wait-then-readmit for one retry.

        Releases the current physical ticket BEFORE any wait (never
        hold capacity through backoff/cooldown), then:

        * HTTP 429: no sleep; re-enter admission with
          ``wait_for_cooldown=True`` so the controller schedules the
          retry at its authoritative cooldown deadline, bounded by the
          remaining retry budget.
        * other transients: cancel-aware bounded exponential backoff,
          then re-admit (no cooldown wait).

        Returns None when the next attempt may dispatch, else the
        terminal ``(outcome, reason)``: ``"cancelled"`` on client
        disconnect, ``"abandoned"`` with a ``GATEWAY_RETRY_*`` code
        when re-admission fails. No new physical attempt is created on
        any failure path. Lifecycle records the wait (QUEUED), the
        re-admission (ADMITTED), the abandonment (REJECTED), or the
        cancellation -- never a fabricated provider failure.
        """
        handler = admission._handler
        status = int(getattr(result, "status", 0) or 0)
        is_429 = (status == 429)
        queue_wait = admission.queue_wait_s()
        if retry_deadline_s is not None:
            remaining = retry_deadline_s - time.monotonic()
        else:
            remaining = None

        def _cancelled(reason: str) -> Any:
            logical.cancel(reason)
            return ("cancelled", reason)

        def _abandoned(code: str, message: str,
                       diagnostic: Any) -> Any:
            reason = "%s: %s" % (code, message)
            try:
                logical.transition(RequestState.REJECTED, reason)
            except Exception:
                pass
            # Legacy per-attempt vocabulary: the deleted loop named
            # the retry decision independently of the gateway error
            # code. An explicit diagnostic decision (admission
            # timeout/rejection sites) wins; otherwise map the code.
            _decision = None
            try:
                _decision = diagnostic.get("retry_decision")
            except Exception:
                _decision = None
            if not _decision:
                _decision = self._RETRY_DECISION_FOR_ABANDON_CODE.get(
                    code, "admission_unavailable")
            return ("abandoned", "%s [retry_decision=%s]"
                    % (reason, _decision))

        # 429 pre-checks mirror the legacy loop: a cooldown that
        # outruns the budget, or no budget left at all, abandons before
        # any wait. Non-429 failures skip straight to ticket release.
        if is_429:
            if cancel_check is not None and cancel_check():
                return _cancelled("cancel requested before retry wait")
            readiness = admission.controller().retry_readiness(
                admission.client, admission.RETRY_PRIORITY,
                admission.route_model, retry_deadline_s)
            if readiness.get("cooldown_exceeds_retry_budget"):
                return _abandoned(
                    "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
                    "upstream rate limit cooldown exceeds this "
                    "request's retry budget", readiness)
            if remaining is not None and remaining <= 0:
                return _abandoned(
                    "GATEWAY_RETRY_BUDGET_EXHAUSTED",
                    "upstream returned 429 and the retry budget is "
                    "exhausted", readiness)

        # The upstream attempt is over: release BEFORE the wait so the
        # slot is usable by other requests during backoff/cooldown.
        admission.release()
        try:
            logical.transition(
                RequestState.QUEUED,
                "attempt %d failed: retry admission wait"
                % physical_number)
        except Exception:
            pass

        if not is_429:
            # Bounded exponential backoff (legacy _retry_delay shape),
            # slept in slices so cancellation lands during the wait
            # instead of after it.
            wait_s = 0.0
            if retry_wait is not None:
                try:
                    wait_s = (retry_wait(physical_number, None)
                              if callable(retry_wait) else retry_wait)
                except Exception:
                    wait_s = 0.0
            wait_s = max(0.0, float(wait_s or 0.0))
            if remaining is not None:
                wait_s = min(wait_s, max(0.0, remaining))
            end = time.monotonic() + wait_s
            while True:
                if cancel_check is not None and cancel_check():
                    return _cancelled(
                        "cancel requested during retry backoff")
                now = time.monotonic()
                if now >= end:
                    break
                time.sleep(min(0.05, end - now))
            if retry_deadline_s is not None and (
                    time.monotonic() >= retry_deadline_s):
                return _abandoned(
                    "GATEWAY_RETRY_BUDGET_EXHAUSTED",
                    "retry budget exhausted during backoff", {})

        # Re-enter admission at the retry priority, bounded by both the
        # remaining logical retry budget and the configured queue wait.
        if remaining is not None:
            remaining = retry_deadline_s - time.monotonic()
            timeout_s = max(0.001, min(queue_wait, remaining))
        else:
            timeout_s = max(0.001, queue_wait)
        diagnostic: Any = {}
        event = admission.reacquire(
            timeout_s=timeout_s,
            wait_for_cooldown=is_429,
            attempt=physical_number + 1,
            log_entry=log_entry,
            result_diagnostic=diagnostic)
        if event is None:
            if diagnostic.get("rejection_reason") == "client_disconnected":
                return _cancelled(
                    "client disconnected during retry admission wait")
            if is_429:
                readiness = admission.controller().retry_readiness(
                    admission.client, admission.RETRY_PRIORITY,
                    admission.route_model, retry_deadline_s)
                direct = diagnostic.get("rejection_reason", "")
                readiness["admission_attempt_rejection_reason"] = direct
                if (readiness.get("cooldown_exceeds_retry_budget")
                        and direct not in self._CAPACITY_REASONS):
                    return _abandoned(
                        "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN",
                        "upstream rate limit cooldown exceeds this "
                        "request's retry budget", readiness)
                timed_out = (
                    retry_deadline_s is not None
                    and time.monotonic() >= retry_deadline_s
                ) or direct == "admission_timeout"
                if timed_out:
                    readiness["retry_decision"] = (
                        "admission_capacity_timeout")
                    return _abandoned(
                        "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                        "gateway could not admit a retry within the "
                        "available capacity", readiness)
                readiness["retry_decision"] = "admission_rejected"
                return _abandoned(
                    "GATEWAY_RETRY_ADMISSION_REJECTED",
                    "gateway could not admit a retry within the "
                    "available capacity", readiness)
            return _abandoned(
                "GATEWAY_RETRY_ADMISSION_TIMEOUT",
                "gateway retry admission timeout", diagnostic)
        try:
            logical.transition(
                RequestState.ADMITTED,
                "retry re-admitted at priority %d"
                % admission.RETRY_PRIORITY)
        except Exception:
            pass
        return None


    def decide_after_failure(self, logical: Any, attempt: Any, *,
                             idempotent: bool = True,
                             provider_supports_retry: bool = True,
                             policy: str = "default",
                             max_attempts: int = 3,
                             lifecycle_v2: bool = True) -> Any:
        """Lifecycle-authorized verdict for one failed physical attempt.

        The coordinator executes only attempts the ``LogicalRequest``
        authorizes. C2-01: non-replay of uncertain execution is the
        DEFAULT -- an UNKNOWN outcome terminates the logical request
        as UNCERTAIN (exactly once, via the lifecycle) instead of
        replaying. Pass ``lifecycle_v2=False`` only behind the explicit
        legacy compatibility policy (``FI_GW_LEGACY_UNKNOWN_RETRY``):
        UNKNOWN then retries per the legacy transient contract, with
        the documented double-execution risk. A refused decision or an
        exhausted budget refuses the retry. Returns ``("retry",
        decision)``, ``("uncertain", decision)`` or ``("refuse",
        decision)`` -- never a bare bool.
        """
        from gateway.lifecycle import RetryDecision

        decision = logical.evaluate_retry(
            attempt,
            idempotent=idempotent,
            provider_supports_retry=provider_supports_retry,
            policy=policy,
            max_attempts=max_attempts,
            # v2 ON (uncertain, never replay unobserved dispatches) is the
            # default; v2 OFF is the explicit legacy replay contract.
            retry_unknown=not lifecycle_v2,
        )
        if decision.action == RetryDecision.UNCERTAIN_OUTCOME:
            if logical.terminal_recorded:
                # The terminal outcome was already recorded exactly once;
                # a second terminal transition would raise, so refuse.
                return ("refuse", decision)
            logical.mark_transport_unknown(attempt, decision.reason)
            return ("uncertain", decision)
        if not decision.allowed:
            return ("refuse", decision)
        return ("retry", decision)
