"""Provider forwarding and request transport methods for the HTTP handler."""
from __future__ import annotations

import re
import time
from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import urlsplit

from gateway.lifecycle import retry_delay, retryable_failure
from gateway.input_policy import evaluate_input_policy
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
    def _gateway_response_headers(self, model: str, attempt: int) -> Dict[str, str]:
        """Expose safe control-plane metadata without changing provider JSON."""
        # The controller for THIS request's environment: reading the primary
        # controller here reported production's state on staging responses.
        status = self._ctl().get_status()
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
            "X-Locus-Gateway-Request-ID": getattr(self, "_gateway_request_id", ""),
        }


    def _retry_delay(self, attempt: int, retry_after: Optional[str]) -> float:
        """Delegates to gateway.lifecycle.retry_delay (single policy owner)."""
        return retry_delay(self.config, attempt, retry_after)


    @staticmethod
    def _retryable_failure(status: int, category: str) -> bool:
        """Delegates to gateway.lifecycle.retryable_failure (single policy owner)."""
        return retryable_failure(status, category)


    def _proxy(self, method: str):
        # Start the request-path diagnostic before routing, authorization,
        # body preparation, and admission. HTTPAttemptObserver records the
        # elapsed time at the first provider-send boundary.
        self._proxy_entry_monotonic = time.monotonic()
        self._proxy_entry_to_admission_ms = None
        self._proxy_admission_return_monotonic = 0.0
        # Stages 1-2 run through the request coordinator: pin one runtime
        # generation at acceptance, then resolve the inbound route and
        # authenticate/authorize before any body bytes are read. The stage
        # contract mirrors the inline code it replaces (same calls, same
        # order, same error mapping); only the orchestration site moved.
        from gateway.runtime.coordinator import RequestCoordinator
        _coordinator = RequestCoordinator(self)
        _generation = _coordinator.prepare_request()
        _resolved = _coordinator.resolve_plan(_generation)
        if isinstance(_resolved, tuple):
            if _resolved[0] == "route_error":
                self._send_route_error()
                return
            _, _status, _code, _message = _resolved
            self._send_client_error(_status, _code, _message)
            return
        _plan = _resolved
        route = _plan.route
        route_provider = _plan.route_provider
        principal = _plan.principal
        # The stable identity string used for admission, fairness and logs.
        client = principal.name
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
        # Bridge for the downstream readers below (credential selection,
        # destination, logging): they consume the bound target until the
        # execution stages own them.
        self._executable_target = _plan.target

        # Estimate tokens and classify
        est_tokens = estimate_tokens(body, self.config.chars_per_token)
        model_metadata = {}
        model_router = getattr(self, "model_router", None)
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
            config=self.config,
            principal=principal,
            model_metadata=model_metadata,
            estimated_tokens=est_tokens,
        )
        actual_token_estimate = self._ctl().estimate_actual_tokens(
            route_model, body, self.config.chars_per_token
        )
        incoming_request_id = _safe_provider_identifier((
            self.headers.get("X-Request-ID")
            or self.headers.get("X-Client-Request-ID")
            or ""
        ), 160)
        large_request_diagnostic = self._ctl().record_large_request(
            method,
            self.path.split("?", 1)[0],
            route_model,
            body,
            est_tokens,
            incoming_request_id,
            client=client,
        )
        size_bucket = classify_request_size(est_tokens, self.config)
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
                    self.config, "trusted_proxy_cidrs", ()),
            )
        except (AttributeError, IndexError, TypeError, ValueError):
            attribution = source_attribution(None, None)
        try:
            selected_route = getattr(self, "active_route", None) or self.route
            destination_host = urlsplit(selected_route.upstream_root).hostname or ""
        except (AttributeError, TypeError, ValueError):
            destination_host = ""
        priority = self._request_priority(body, client)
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
        self._gateway_request_id = request_id
        logical_monotonic_started = time.monotonic()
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
            runtime_generation=int(
                getattr(_plan.generation, "generation", 0) or 0),
            lifecycle_v2=bool(getattr(_plan.generation, "lifecycle_v2", False)),
            build_commit=str(getattr(self, "build_commit", "") or ""),
            code_identity=str(getattr(self, "code_identity", "") or ""),
            endpoint=_bounded_log_field(self.path.split("?", 1)[0]),
            model=_bounded_log_field(raw_model),
            resolved_model=_bounded_log_field(route_model_resolved),
            provider_id=self._ctl()._provider_id,
            endpoint_id=self._ctl()._endpoint_id,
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
            active_upstream_count=self._ctl().get_status()["active_upstream"],
            queue_depth=self._ctl().get_status()["queued"],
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
            self._complete_request_log(log_entry)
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
        route = self._ctl()._route(route_model)
        log_entry.circuit_id = route.circuit_id
        log_entry.circuit_state = route.state

        # Retrying the same large body after an upstream timeout or 5xx must
        # not make the gateway repeat the expensive dispatch. The controller
        # shares this bounded cooldown across caller identities so changing a
        # client label cannot bypass it.
        duplicate_retry_after = self._ctl().large_request_retry_after(
            client, log_entry.request_fingerprint)
        if duplicate_retry_after > 0:
            self._respond_duplicate_large_request(
                route_model, log_entry, duplicate_retry_after)
            return

        # Admission runs through the coordinator: the controller ticket
        # is acquired here (after routing, before any credential is held)
        # and a denial arrives as a typed rejection with the exact legacy
        # status/code/message mapping. Response serialization below reads
        # the rejection fields; only the call site moved.
        admission_result: Dict[str, Any] = {}
        admission_budget = self._effective_queue_wait_seconds()
        _credential_identity, _credential_selection = (
            _coordinator.select_credential_for_admission(_plan))
        admission_started = time.monotonic()
        self._proxy_entry_to_admission_ms = max(
            0.0, admission_started - self._proxy_entry_monotonic) * 1000.0
        _admission = _coordinator.acquire_admission(
            _plan,
            client=client,
            priority=priority,
            route_model=route_model,
            timeout_s=admission_budget,
            log_entry=log_entry,
            result_diagnostic=admission_result,
            credential_identity=_credential_identity,
        )
        self._proxy_admission_return_monotonic = time.monotonic()
        if _admission[0] != "admitted":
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
                self._complete_request_log(log_entry)
                return

            self._respond_admission_rejection(
                _rejection,
                route_model=route_model,
                large_request_diagnostic=large_request_diagnostic,
                incoming_request_id=incoming_request_id,
                log_entry=log_entry,
            )
            return

        admission_event = _admission[1]
        # Request-owned admission ticket (P0-1/P0-2): the holder tracks the
        # currently held physical ticket across the initial admission, the
        # coordinator retry loop (release before wait, re-admit after),
        # and the request finally. Direct re-admit parity: at most one
        # physical ticket per logical request at a time.
        admission_holder = _coordinator.AdmissionHolder(
            self, client=client, route_model=route_model,
            priority=priority)
        admission_holder.attach(admission_event)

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
            new_guard_bridge=lambda: self._new_guard_bridge(request_id),
        )
