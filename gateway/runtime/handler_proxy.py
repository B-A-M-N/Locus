"""Provider forwarding and request transport methods for the HTTP handler."""
from __future__ import annotations

import re
import inspect
import time
from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import urlsplit

from gateway.lifecycle import retry_delay, retryable_failure
from gateway.input_policy import evaluate_input_policy
from gateway.runtime.capacity_authority import (
    _is_go_ticket,
    configured_default_mode,
    pinned_capacity_mode,
    release_pinned_mode,
)
from gateway.runtime.coordinator_support import map_admission_rejection
from gateway.runtime.server import ExecutionHandoffError
from gateway.observability.logentry import (
    RequestLogEntry,
    bounded_log_field as _bounded_log_field,
    client_correlation_id,
)
from gateway.routing import _safe_provider_identifier
from gateway.retries import classify_request_size
from gateway.runtime.proxy_request import (
    PreparedProxyRequest,
    ProxyRequestBodyUnavailable,
    ProxyRequestRejected,
    prepare_proxy_request,
)
from gateway.runtime.proxy_execution import execute_admitted_proxy_request
from gateway.usage import estimate_tokens

from gateway.runtime.proxy_admission import ProxyAdmissionResponseMixin


from gateway.runtime.proxy_transport import ProxyTransportMixin


class GatewayProxyMixin(ProxyAdmissionResponseMixin, ProxyTransportMixin):
    def _gateway_response_headers(self, model: str, attempt: int,
                                  request_id: str = "", *,
                                  controller: Any = None
                                  ) -> Dict[str, str]:
        """Expose safe control-plane metadata without changing provider JSON.

        The logical request id arrives EXPLICITLY from the caller's own
        scope (log entry or stream context); the facade carries no
        per-request identity attribute for it.
        """
        # The controller for THIS request's environment: reading the primary
        # controller here reported production's state on staging responses.
        owner = controller if controller is not None else self._ctl()
        status = owner.get_status()
        model_status = status.get("model_capacity", {}).get(model, {})
        safe_model = re.sub(r"[^A-Za-z0-9._:-]", "_", model)[:128]
        return {
            "X-Locus-Gateway-State": str(status.get("health_state", "unknown")),
            "X-Locus-Gateway-Model": safe_model or "unknown",
            "X-Locus-Gateway-Attempt": str(max(1, attempt)),
            "X-Locus-Gateway-Retry-Count": str(max(0, attempt - 1)),
            "X-Locus-Gateway-Queue-Depth": str(status.get("queued", 0)),
            "X-Locus-Gateway-Model-Active": str(model_status.get("active", 0)),
            "X-Locus-Gateway-Model-Limit": str(model_status.get("concurrency_limit", 0)),
            "X-Locus-Gateway-Request-ID": request_id or "",
        }


    def _retry_delay(self, attempt: int, retry_after: Optional[str], *,
                     config: Any = None) -> float:
        """Delegates to gateway.lifecycle.retry_delay (single policy owner)."""
        return retry_delay(
            config if config is not None else self.config,
            attempt, retry_after)


    @staticmethod
    def _retryable_failure(status: int, category: str) -> bool:
        """Delegates to gateway.lifecycle.retryable_failure (single policy owner)."""
        return retryable_failure(status, category)


    def _complete_go_grant_handoff(
        self,
        admission_holder: Any,
        admission_event: Any,
        log_entry: Any,
        *,
        grant_hook: Any,
        admission_started: float,
        admission_budget: float,
        admission_result: Dict[str, Any],
        route_model: str,
        large_request_diagnostic: Any,
        incoming_request_id: str,
        controller: Any,
        config: Any,
    ) -> bool:
        """Run the shared grant handoff for one Go reservation.

        Finishes queue-wait accounting on the log entry, takes a local
        execution slot through the server's ``_on_admission_granted``
        hook (the same transition the Python admission path performs),
        and only then authorizes dispatch. Returns True when the
        request may dispatch.

        A failed handoff settles the Go grant through the holder
        BEFORE the terminal rejection is sent, so no reservation leaks:
        exactly the settlement the Python path performs for its ticket
        when execution capacity is unavailable. Returns False after
        sending the terminal response. The disconnect race that wins
        between grant and handoff is settled as cancelled with the
        same 499 mapping the pre-admission disconnect path uses.
        """
        elapsed_ms = max(
            0.0,
            (self._proxy_admission_return_monotonic - admission_started)
            * 1000.0)
        log_entry.admission_wait_ms = (
            float(getattr(log_entry, "admission_wait_ms", 0.0) or 0.0)
            + elapsed_ms)
        # Positive queue evidence only: a queued-then-granted ticket
        # keeps the queue position from the Acquire response (promotion
        # clears the token, not the position), while an immediate admit
        # carries neither a token nor a position. Never infer queueing
        # from elapsed time alone.
        try:
            _queued = bool(getattr(admission_event, "queue_token", "")) or (
                int(getattr(admission_event, "queue_position", -1) or -1)
                >= 0)
        except (TypeError, ValueError):
            _queued = False
        if _queued:
            log_entry.entered_queue = True
            log_entry.queue_wait_ms = (
                float(getattr(log_entry, "queue_wait_ms", 0.0) or 0.0)
                + elapsed_ms)
        log_entry.admission_state = "admitted"

        def _settle_grant(*, cancelled: bool, outcome: str) -> str:
            """Release the Go grant; return "" or a settlement error."""
            try:
                admission_holder.release(
                    cancelled=cancelled, transition=False,
                    outcome=outcome)
            except Exception as exc:
                return "%s: %s" % (type(exc).__name__, str(exc)[:200])
            return ""

        disconnect_probe = getattr(
            self, "_client_is_disconnected", None)
        try:
            _disconnected = (
                bool(disconnect_probe()) if callable(disconnect_probe)
                else False)
        except Exception:
            _disconnected = False
        if _disconnected:
            _settle_error = _settle_grant(
                cancelled=True, outcome="cancelled")
            try:
                admission_holder.close_logical()
            except Exception:
                pass
            if _settle_error:
                admission_result["grant_settlement_error"] = _settle_error
            log_entry.cancellation_cause = "client_disconnected"
            log_entry.downstream_outcome = "disconnected"
            log_entry.downstream_status = 499
            log_entry.http_status = 499
            log_entry.gateway_error_code = (
                "CLIENT_DISCONNECTED_BEFORE_ADMISSION")
            log_entry.error = (
                "client disconnected while waiting for admission")
            log_entry.final_gateway_outcome = "client_disconnected"
            self.close_connection = True
            self._complete_request_log(
                log_entry, controller=controller, config=config)
            return False

        try:
            grant_hook(
                cancel_check=(
                    disconnect_probe
                    if callable(disconnect_probe) else None),
                deadline_s=admission_started + admission_budget)
        except ExecutionHandoffError as exc:
            reason = str(getattr(exc, "reason", "execution_capacity"))
            if reason not in {
                "client_disconnected", "execution_deadline_exceeded",
                "server_shutting_down",
            }:
                reason = "execution_capacity"
            _settle_error = _settle_grant(
                cancelled=(reason == "client_disconnected"),
                outcome=("cancelled"
                         if reason == "client_disconnected" else "failed"))
            try:
                admission_holder.close_logical()
            except Exception:
                pass
            admission_result["rejection_reason"] = reason
            log_entry.admission_state = reason
            if _settle_error:
                admission_result["grant_settlement_error"] = _settle_error
                try:
                    _diagnostics = dict(
                        getattr(log_entry, "stream_diagnostics", None)
                        or {})
                except Exception:
                    _diagnostics = {}
                _diagnostics["grant_settlement_error"] = (
                    _settle_error[:200])
                try:
                    log_entry.stream_diagnostics = _diagnostics
                except Exception:
                    pass
            try:
                _status = dict(controller.get_status())
            except Exception:
                _status = {}
            self._respond_admission_rejection(
                map_admission_rejection(
                    dict(admission_result), _status),
                route_model=route_model,
                large_request_diagnostic=large_request_diagnostic,
                incoming_request_id=incoming_request_id,
                log_entry=log_entry,
                controller=controller,
                config=config,
            )
            return False
        except Exception as exc:
            # An unexpected transition failure (not a typed handoff
            # refusal) is equally terminal: the grant was issued but
            # dispatch was never authorized, so settle it failed and
            # reject without dispatch. Never leak the reservation.
            _settle_error = _settle_grant(
                cancelled=False, outcome="failed")
            try:
                admission_holder.close_logical()
            except Exception:
                pass
            admission_result["rejection_reason"] = "execution_capacity"
            log_entry.admission_state = "execution_capacity"
            _unexpected = "%s: %s" % (type(exc).__name__,
                                      str(exc)[:200])
            if _settle_error:
                admission_result["grant_settlement_error"] = (
                    _settle_error)
                _unexpected += "; settle %s" % _settle_error[:100]
            admission_result["handoff_exception"] = _unexpected[:300]
            try:
                _status = dict(controller.get_status())
            except Exception:
                _status = {}
            self._respond_admission_rejection(
                map_admission_rejection(
                    dict(admission_result), _status),
                route_model=route_model,
                large_request_diagnostic=large_request_diagnostic,
                incoming_request_id=incoming_request_id,
                log_entry=log_entry,
                controller=controller,
                config=config,
            )
            return False
        return True


    def _proxy(self, method: str, *, pre_resolved=None):
        if pre_resolved is None:
            # Start the request-path diagnostic before routing, authorization,
            # body preparation, and admission. HTTPAttemptObserver records the
            # elapsed time at the first provider-send boundary.
            self._proxy_entry_monotonic = time.monotonic()
            self._proxy_entry_to_admission_ms = None
            self._proxy_admission_return_monotonic = 0.0

            # Stages 1-2 run through the request coordinator: pin one runtime
            # generation at acceptance, then resolve the inbound route and
            # authenticate/authorize before any body bytes are read.
            _coordinator = self._new_request_coordinator()
            _generation = _coordinator.prepare_request()
            _resolved = _coordinator.resolve_plan(_generation, method)
            if isinstance(_resolved, tuple):
                if _resolved[0] == "route_error":
                    self._send_route_error()
                    return
                _, _status, _code, _message, *_metadata = _resolved
                _headers = _metadata[0] if _metadata else None
                self._send_client_error(_status, _code, _message,
                                        extra_headers=_headers)
                return
            _plan = _resolved
        else:
            # Scoped model-list dispatch already resolved identity to decide
            # whether to project a local catalog. Reuse that same pinned plan
            # for the native passthrough to keep request accounting single.
            _coordinator, _generation, _plan = pre_resolved
        try:
            request_controller = (
                _coordinator.admission_controller_for_plan(_plan))
        except RuntimeError:
            self._send_client_error(
                503, "admission_controller_unavailable",
                "the pinned runtime generation has no admission controller")
            return
        route = _plan.route
        route_provider = _plan.route_provider
        principal = _plan.principal
        # The stable identity string used for admission, fairness and logs.
        client = principal.name

        # Endpoint policy is already resolved and stored on the plan
        _endpoint_policy = _plan.endpoint_policy
        if _endpoint_policy is None:
            # Should not happen: resolve_plan returns route_error for unknown endpoints
            self._send_client_error(404, "NOT_FOUND",
                f"Endpoint {self.path!r} not found")
            return

        # The upstream credential is resolved and acquired AFTER validation
        # and admission (see below): acquiring here leaked the in-flight
        # reference on every early return (invalid body, denied model,
        # routing failure, admission rejection) before the settling
        # cleanup ran.
        prepared = prepare_proxy_request(self, _coordinator, _plan, method)
        if isinstance(prepared, ProxyRequestBodyUnavailable):
            return
        # Model scope, executable routing, and target binding run through
        # the coordinator: a denied or unroutable request fails here,
        # before admission, without consuming a queue slot or contacting
        # the upstream. The bound plan carries the validated target every
        # downstream stage reads from.
        if isinstance(prepared, ProxyRequestRejected):
            self._send_client_error(
                prepared.status, prepared.code, prepared.message)
            return
        assert isinstance(prepared, PreparedProxyRequest)
        _plan = prepared.plan
        body = prepared.body
        request_has_safeguards = prepared.request_has_safeguards
        session_id = prepared.session_id
        raw_model = prepared.raw_model
        route_model = prepared.route_model
        route_model_resolved = prepared.route_model_resolved
        request_config = _plan.generation.config

        # Estimate tokens and classify
        est_tokens = estimate_tokens(body, request_config.chars_per_token)
        model_metadata = {}
        model_router = getattr(_plan.generation, "model_router", None)
        target_model = getattr(
            getattr(_plan, "target", None), "registry_model", "") or ""
        if model_router is not None and target_model:
            for spec in model_router.catalog():
                if getattr(spec, "model_id", "") == target_model:
                    metadata = getattr(
                        getattr(spec, "capabilities", None), "metadata", {})
                    if isinstance(metadata, Mapping):
                        model_metadata = metadata
                    break
        input_policy = evaluate_input_policy(
            config=request_config,
            principal=principal,
            model_metadata=model_metadata,
            estimated_tokens=est_tokens,
        )
        actual_token_estimate = request_controller.estimate_actual_tokens(
            route_model, body, request_config.chars_per_token
        )
        incoming_request_id = _safe_provider_identifier((
            self.headers.get("X-Request-ID")
            or self.headers.get("X-Client-Request-ID")
            or ""
        ), 160)
        large_request_diagnostic = request_controller.record_large_request(
            method,
            self.path.split("?", 1)[0],
            route_model,
            body,
            est_tokens,
            incoming_request_id,
            client=client,
        )
        size_bucket = classify_request_size(est_tokens, request_config)
        from gateway.security.source_attribution import source_attribution
        try:
            raw_peer = self.client_address
            forwarded_values = self.headers.get_all("X-Forwarded-For", []) or []
            forwarded_for = (forwarded_values[0] if len(forwarded_values) == 1
                             else "\n".join(forwarded_values))
            attribution = source_attribution(
                raw_peer[0], raw_peer[1],
                forwarded_for=forwarded_for,
                trusted_proxy_cidrs=getattr(
                    request_config, "trusted_proxy_cidrs", ()),
            )
        except (AttributeError, IndexError, TypeError, ValueError):
            attribution = source_attribution(None, None)
        try:
            destination_host = (
                urlsplit(_plan.route.upstream_root).hostname or "")
        except (AttributeError, TypeError, ValueError):
            destination_host = ""
        priority = self._request_priority(
            body, client, config=request_config)
        request_kind = {0: "primary", 1: "unknown", 2: "classifier"}.get(
            priority, "unknown"
        )

        # One authoritative internal logical-request ID: the plan already
        # carries it (generated once at accept time), so logs, coordinator
        # state, dispatch markers, physical attempt IDs and telemetry all
        # share it. The inbound client header stays separate correlation
        # in incoming_request_id. Generating a second ID here used to
        # split headers-phase and terminal observations across two IDs.
        request_id = _plan.logical_request_id
        logical_monotonic_started = time.monotonic()
        resolved_key_id = getattr(
            getattr(self, "_resolved_client_key", None), "key_id", "")
        client_key_id = (
            resolved_key_id if isinstance(resolved_key_id, str)
            and re.fullmatch(r"[0-9a-f]{32}", resolved_key_id) else "")
        log_entry = RequestLogEntry(
            request_id=request_id,
            logical_request_id=request_id,
            incoming_request_id=incoming_request_id,
            monotonic_started=logical_monotonic_started,
            timestamp_started=time.time(),
            client=client,
            **attribution,
            provider_destination_host=destination_host[:253],
            credential_id=principal.credential_id,
            client_key_id=client_key_id,
            client_identity_mode=principal.identity_mode,
            # These headers are optional client-asserted observability labels.
            # They are deliberately not passed into identity, routing,
            # admission, or authorization decisions.
            muse_instance_id=client_correlation_id(
                self.headers.get("X-Muse-Instance-ID", "")),
            muse_session_id=client_correlation_id(
                self.headers.get("X-Muse-Session-ID", "")),
            muse_thread_id=client_correlation_id(
                self.headers.get("X-Muse-Thread-ID", "")),
            muse_turn_id=client_correlation_id(
                self.headers.get("X-Muse-Turn-ID", "")),
            muse_request_kind=(
                self.headers.get("X-Muse-Request-Kind", "").strip().lower()
                if self.headers.get("X-Muse-Request-Kind", "").strip().lower()
                in {"user_turn", "continuation", "tool_recovery", "subagent"}
                else ""),
            session_id=session_id,
            affinity_action=str(getattr(_plan, "affinity_action", "") or ""),
            affinity_detail=str(getattr(_plan, "affinity_detail", "") or ""),
            runtime_generation=int(
                getattr(_plan.generation, "generation", 0) or 0),
            lifecycle_v2=bool(getattr(_plan.generation, "lifecycle_v2", False)),
            build_commit=str(getattr(self, "build_commit", "") or ""),
            code_identity=str(getattr(self, "code_identity", "") or ""),
            endpoint=_bounded_log_field(self.path.split("?", 1)[0]),
            model=_bounded_log_field(raw_model),
            resolved_model=_bounded_log_field(route_model_resolved),
            provider_id=request_controller._provider_id,
            endpoint_id=request_controller._endpoint_id,
            request_body_size=len(body),
            wire_payload_bytes=len(body),
            estimated_input_tokens=est_tokens,
            estimated_actual_input_tokens=actual_token_estimate["estimated_input_tokens"],
            raw_estimated_input_tokens=actual_token_estimate["raw_estimate"],
            conservative_admission_cost=est_tokens,
            token_estimator_calibration_samples=actual_token_estimate["calibration_samples"],
            actual_token_estimate_basis=actual_token_estimate["basis"],
            input_policy_mode=input_policy.mode,
            input_policy_state=(
                "exceeded_enforced" if input_policy.reject else
                "exceeded_observed" if input_policy.hard_limit_exceeded else
                ("warning" if input_policy.warning_exceeded else "within_limit")
            ),
            input_policy_limit=input_policy.hard_limit,
            input_policy_limit_source=input_policy.limit_source,
            input_policy_estimate_basis=input_policy.estimate_basis,
            context_capacity=getattr(_plan, "context_capacity", "unknown"),
            context_prompt_estimate=getattr(
                getattr(_plan, "context_requirement", None),
                "estimated_input_tokens", -1),
            context_prompt_upper_bound=getattr(
                getattr(_plan, "context_requirement", None),
                "estimated_input_upper_bound", -1),
            context_reserved_output_tokens=getattr(
                getattr(_plan, "context_requirement", None),
                "reserved_output_tokens", -1),
            context_estimation_basis=getattr(
                getattr(_plan, "context_requirement", None),
                "estimation_basis", ""),
            estimated_tokens_basis="serialized_json_bytes_conservative_estimate",
            request_fingerprint=large_request_diagnostic.get("fingerprint", ""),
            repeated_submission_count=large_request_diagnostic.get("repeat_count", 0),
            seconds_since_previous_identical_request=large_request_diagnostic.get(
                "previous_request_seconds_ago", -1.0
            ),
            request_kind=request_kind,
            request_priority=priority,
            request_size_bucket=size_bucket,
            stream_requested=self._extract_stream_requested(body),
            active_upstream_count=request_controller.get_status()["active_upstream"],
            queue_depth=request_controller.get_status()["queued"],
        )
        if input_policy.reject:
            log_entry.http_status = 413
            log_entry.downstream_status = 413
            log_entry.gateway_error_code = "input_token_policy_exceeded"
            log_entry.failure_category = "gateway_input_policy"
            log_entry.final_gateway_outcome = "input_token_policy_exceeded"
            log_entry.error = (
                f"estimate={input_policy.estimate_tokens};"
                f"limit={input_policy.hard_limit};"
                f"basis={input_policy.estimate_basis};"
                f"source={input_policy.limit_source}")
            self._complete_request_log(
                log_entry, controller=request_controller,
                config=request_config)
            self._send_client_error(
                413,
                "input_token_policy_exceeded",
                "request input estimate of "
                f"{input_policy.estimate_tokens} tokens "
                f"({input_policy.estimate_basis}) exceeds effective limit "
                f"{input_policy.hard_limit} tokens "
                f"({input_policy.limit_source})",
            )
            return
        route = request_controller._route(route_model)
        log_entry.circuit_id = route.circuit_id
        log_entry.circuit_state = route.state

        # Retrying the same large body after an upstream timeout or 5xx must
        # not make the gateway repeat the expensive dispatch. The controller
        # shares this bounded cooldown across caller identities so changing a
        # client label cannot bypass it.
        duplicate_retry_after = request_controller.large_request_retry_after(
            client, log_entry.request_fingerprint)
        if duplicate_retry_after > 0:
            self._respond_duplicate_large_request(
                route_model, log_entry, duplicate_retry_after,
                controller=request_controller, config=request_config)
            return

        # Admission runs through the coordinator: the controller ticket
        # is acquired here (after routing, before any credential is held)
        # and a denial arrives as a typed rejection with the exact legacy
        # status/code/message mapping. Response serialization below reads
        # the rejection fields; only the call site moved.
        admission_result: Dict[str, Any] = {}
        try:
            _budget_signature = inspect.signature(
                self._effective_queue_wait_seconds)
            _budget_accepts_controller = (
                "controller" in _budget_signature.parameters
                or any(
                    parameter.kind is inspect.Parameter.VAR_KEYWORD
                    for parameter in _budget_signature.parameters.values()))
        except (TypeError, ValueError):
            _budget_accepts_controller = False
        if _budget_accepts_controller:
            admission_budget = self._effective_queue_wait_seconds(
                controller=request_controller)
        else:
            # Direct, pre-application test fixtures retain their legacy
            # zero-argument helper binding during migration.
            admission_budget = self._effective_queue_wait_seconds()
        _credential_identity, _credential_selection = (
            _coordinator.select_credential_for_admission(_plan))
        # Authority-neutral ingress/execution handoff. The Python path
        # parks inside _admit_request (only when actually queued); the Go
        # path parks here around the coordinator call, because the
        # sidecar queue wait happens inside it. Both authorities then
        # share one grant handoff (_on_admission_granted): queue entry
        # registers a bounded parked waiter and releases ingress with
        # cancellation/deadline ownership, the grant finishes queue-wait
        # accounting, takes a local execution slot, and only then
        # authorizes dispatch. Only the reservation authority differs,
        # never the pool transitions.
        _go_handoff = False
        _go_parked = False
        _go_wait_hook = getattr(self, "_on_admission_wait", None)
        _go_wait_done_hook = getattr(
            self, "_on_admission_wait_finished", None)
        _go_grant_hook = getattr(self, "_on_admission_granted", None)
        _mode = None
        try:
            # Observe the pinned mode without creating a pin: the
            # coordinator pins this logical id at acquire time, and the
            # holder owns pin lifetime (attach -> close) afterwards. A
            # check that pinned here would leak one registry entry per
            # request that the holder (keyed by its own, empty logical
            # id) could never release.
            _lid = getattr(_plan, "logical_request_id", "") or ""
            _pinned = pinned_capacity_mode(_lid)
            _generation = getattr(_plan, "generation", None)
            _generation_mode = str(
                getattr(_generation, "capacity_mode", "") or "")
            _mode = (_pinned if _pinned is not None
                     else (_generation_mode or configured_default_mode(
                         getattr(_generation, "config", None))))
            _go_handoff = (
                _mode == "go"
                and callable(_go_wait_hook)
                and callable(_go_wait_done_hook)
                and callable(_go_grant_hook))
        except Exception:
            _go_handoff = False
        if _go_handoff and callable(_go_wait_hook):
            # Bounded parked waiter BEFORE the sidecar queue wait (no
            # ticket exists yet). A saturated pool rejects here without
            # touching the authority: fail-closed, no phantom grant.
            _go_parked = bool(_go_wait_hook(
                controller=request_controller, ticket=None))
            if not _go_parked:
                admission_result.update({
                    "rejection_reason": "handler_capacity",
                    "retry_admission_reason": "admission_capacity",
                    "retry_after_seconds": 1,
                })
                log_entry.admission_state = "rejected"
                log_entry.admission_denied = True
                log_entry.queue_rejection_reason = "handler_capacity"
                try:
                    _park_status = dict(request_controller.get_status())
                except Exception:
                    _park_status = {}
                self._respond_admission_rejection(
                    map_admission_rejection(
                        dict(admission_result), _park_status),
                    route_model=route_model,
                    large_request_diagnostic=large_request_diagnostic,
                    incoming_request_id=incoming_request_id,
                    log_entry=log_entry,
                    controller=request_controller,
                    config=request_config,
                )
                return
        admission_started = time.monotonic()
        self._proxy_entry_to_admission_ms = max(
            0.0, admission_started - self._proxy_entry_monotonic) * 1000.0
        try:
            _admission = _coordinator.acquire_admission(
                _plan,
                client=client,
                priority=priority,
                route_model=route_model,
                timeout_s=admission_budget,
                log_entry=log_entry,
                result_diagnostic=admission_result,
                credential_identity=_credential_identity,
                cancel_check=getattr(
                    self, "_client_is_disconnected", None),
            )
            self._proxy_admission_return_monotonic = time.monotonic()
        except Exception:
            # No AdmissionHolder owns the request yet. The coordinator pins
            # the authority mode before it asks admission; if that operation
            # fails, release the provisional pin here.
            release_pinned_mode(_lid)
            raise
        finally:
            if _go_parked and callable(_go_wait_done_hook):
                _go_wait_done_hook()
        if _admission[0] != "admitted":
            # A denial or disconnect returns before the holder is created,
            # so the handler remains the owner of the provisional pin.
            release_pinned_mode(_lid)
            _rejection = _admission[1]
            if _admission[0] == "disconnected":
                log_entry.cancellation_cause = "client_disconnected"
                log_entry.downstream_outcome = "disconnected"
                log_entry.downstream_status = 499
                log_entry.http_status = 499
                log_entry.gateway_error_code = "CLIENT_DISCONNECTED_BEFORE_ADMISSION"
                log_entry.error = "client disconnected while waiting for admission"
                log_entry.final_gateway_outcome = "client_disconnected"
                self.close_connection = True
                self._complete_request_log(
                    log_entry, controller=request_controller,
                    config=request_config)
                return

            self._respond_admission_rejection(
                _rejection,
                route_model=route_model,
                large_request_diagnostic=large_request_diagnostic,
                incoming_request_id=incoming_request_id,
                log_entry=log_entry,
                controller=request_controller,
                config=request_config,
            )
            return

        admission_event = _admission[1]
        # Request-owned admission ticket (P0-1/P0-2): the holder tracks the
        # currently held physical ticket across the initial admission, the
        # coordinator retry loop (release before wait, re-admit after),
        # and the request finally. Direct re-admit parity: at most one
        # physical ticket per logical request at a time.
        #
        # The holder's authority follows the TICKET, never the pool
        # transitions: a Go-issued reservation settles through the pinned
        # Go authority (attach cannot derive it -- neither ticket flavor
        # carries the plan's logical id, so the pin lookup would fall
        # back to the construction default). An explicit "go" here is
        # what the retry path already requires of its holders.
        admission_holder = _coordinator.AdmissionHolder(
            self, client=client, route_model=route_model,
            priority=priority,
            capacity_mode=("go" if _is_go_ticket(admission_event)
                           else (_mode or "python")),
            logical_request_id=_lid,
            admission_controller=request_controller)
        admission_holder.attach(admission_event)
        _go_ticket = _is_go_ticket(admission_event)
        if _go_ticket or _mode == "go":
            # P0-M: a Go reservation must never dispatch without the
            # local execution-worker transition, and the serving mode
            # must never silently substitute another authority. A Go
            # ticket without a ready handoff (missing hooks, or a
            # discovery fault above), or any mode/ticket divergence,
            # is terminal: settle the held grant and reject without
            # dispatch. The Python path is untouched.
            _handoff_ready = (
                bool(_go_handoff)
                and callable(_go_grant_hook)
                and _go_ticket
                and _mode == "go")
            if not _handoff_ready:
                try:
                    _diag_reason = (
                        "execution_handoff_unavailable"
                        if _go_ticket and _mode == "go"
                        else "authority_mode_mismatch")
                    admission_holder.release(
                        cancelled=False, transition=False,
                        outcome="failed")
                except Exception as exc:
                    admission_result["grant_settlement_error"] = (
                        "%s: %s" % (type(exc).__name__,
                                    str(exc)[:200]))
                try:
                    admission_holder.close_logical()
                except Exception:
                    pass
                admission_result.update({
                    "rejection_reason": _diag_reason,
                    "retry_admission_reason": "admission_capacity",
                    "retry_after_seconds": 1,
                })
                log_entry.admission_state = "rejected"
                log_entry.admission_denied = True
                log_entry.queue_rejection_reason = _diag_reason
                try:
                    _handoff_status = dict(request_controller.get_status())
                except Exception:
                    _handoff_status = {}
                self._respond_admission_rejection(
                    map_admission_rejection(
                        dict(admission_result), _handoff_status),
                    route_model=route_model,
                    large_request_diagnostic=large_request_diagnostic,
                    incoming_request_id=incoming_request_id,
                    log_entry=log_entry,
                    controller=request_controller,
                    config=request_config,
                )
                return
        if (_go_handoff and callable(_go_grant_hook)
                and _is_go_ticket(admission_event)):
            # Go grant handoff: the shared ingress->execution transition
            # the production Go path previously skipped. The grant
            # finishes queue-wait accounting, takes a local execution
            # slot, and only then authorizes dispatch; a failed handoff
            # settles the grant before the terminal rejection. Retry
            # (holder release + reacquire through the pinned authority)
            # and completion (reservation + slot exactly once) ride the
            # same holder/terminal-cleanup paths as the Python authority.
            if not self._complete_go_grant_handoff(
                admission_holder,
                admission_event,
                log_entry,
                grant_hook=_go_grant_hook,
                admission_started=admission_started,
                admission_budget=admission_budget,
                admission_result=admission_result,
                route_model=route_model,
                large_request_diagnostic=large_request_diagnostic,
                incoming_request_id=incoming_request_id,
                controller=request_controller,
                config=request_config,
            ):
                return

        execute_admitted_proxy_request(
            self, _coordinator, _plan,
            selected_credential=_credential_selection,
            method=method, body=body,
            route_model=route_model,
            route_model_resolved=route_model_resolved,
            log_entry=log_entry, request_id=request_id,
            client=client, est_tokens=est_tokens,
            size_bucket=size_bucket,
            admission_holder=admission_holder,
            new_guard_bridge=lambda: self._new_guard_bridge(
                request_id, _plan.generation.config),
        )
