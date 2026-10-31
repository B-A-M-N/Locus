"""Provider forwarding and request transport methods for the HTTP handler."""
from __future__ import annotations

import json
import re
import time
from typing import Any, Dict, List, Optional, Tuple

from gateway.credentials.resolution import ManagedCredentialUnavailable
from gateway.lifecycle import retry_delay, retryable_failure
from gateway.observability.logentry import RequestLogEntry, bounded_log_field as _bounded_log_field
from gateway.routing import _safe_provider_identifier, canonical_model_id
from gateway.retries import classify_request_size
from gateway.runtime import http as _runtime_http_mod
from gateway.runtime.schema import sanitize_unsupported_schema_patterns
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
            "X-FI-Gateway-State": str(status.get("health_state", "unknown")),
            "X-FI-Gateway-Model": safe_model or "unknown",
            "X-FI-Gateway-Attempt": str(max(1, attempt)),
            "X-FI-Gateway-Retry-Count": str(max(0, attempt - 1)),
            "X-FI-Gateway-Queue-Depth": str(status.get("queued", 0)),
            "X-FI-Gateway-Model-Active": str(model_status.get("active", 0)),
            "X-FI-Gateway-Model-Limit": str(model_status.get("concurrency_limit", 0)),
            "X-FI-Gateway-Request-ID": getattr(self, "_gateway_request_id", ""),
        }


    def _retry_delay(self, attempt: int, retry_after: Optional[str]) -> float:
        """Delegates to gateway.lifecycle.retry_delay (single policy owner)."""
        return retry_delay(self.config, attempt, retry_after)


    @staticmethod
    def _retryable_failure(status: int, category: str) -> bool:
        """Delegates to gateway.lifecycle.retryable_failure (single policy owner)."""
        return retryable_failure(status, category)


    def _proxy(self, method: str):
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
        # Bodyless requests (notably GET /v1/models) do not require or expect
        # Content-Length. Only body-bearing methods go through _read_body().
        body = b"" if method in {"GET", "HEAD", "DELETE"} else self._read_body()
        if body is None:
            return
        request_has_safeguards = False
        if body:
            try:
                request_payload = json.loads(body)
                request_has_safeguards = (
                    isinstance(request_payload, dict)
                    and "safeguards" in request_payload
                )
            except (json.JSONDecodeError, UnicodeDecodeError):
                pass
        body, sanitized_patterns = sanitize_unsupported_schema_patterns(body)
        session_id = _safe_provider_identifier(
            self.headers.get("X-FI-Local-Session", "")
            or self.headers.get("X-Session-Id", ""),
            128,
        )
        raw_model = self._extract_model(body)
        route_model = canonical_model_id(raw_model)
        # Model scope, executable routing, and target binding run through
        # the coordinator: a denied or unroutable request fails here,
        # before admission, without consuming a queue slot or contacting
        # the upstream. The bound plan carries the validated target every
        # downstream stage reads from.
        _bound = _coordinator.bind_executable_plan(
            _plan, body, raw_model, route_model, method)
        if _bound[0] != "ok":
            _, _status, _code, _message = _bound
            self._send_client_error(_status, _code, _message)
            return
        _, _plan, body, route_model, route_model_resolved = _bound
        # Bridge for the downstream readers below (credential selection,
        # destination, logging): they consume the bound target until the
        # execution stages own them.
        self._executable_target = _plan.target

        # Estimate tokens and classify
        est_tokens = estimate_tokens(body, self.config.chars_per_token)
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
            credential_id=principal.credential_id,
            client_identity_mode=principal.identity_mode,
            session_id=session_id,
            runtime_generation=int(
                getattr(_plan.generation, "generation", 0) or 0),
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

        # C1-01: one cleanup scope owns everything acquired after
        # admission -- the holder, the request scope, the credential
        # lease and the log. Every failure below settles through
        # settle_delegation (holder released, scope closed, log
        # completed exactly once); only the response mapping differs.
        # Resolve and acquire the upstream credential once for this
        # logical request, AFTER validation and admission, and preserve
        # it across every retry and streaming attempt (see below).
        # Credential selection follows the bound executable target
        # through the coordinator: the target's actual provider/account
        # when a router decided, the route-derived identity otherwise.
        # Leases register with the request scope immediately.
        # C1-05: passthrough only through explicit validated policy.
        # The default (None) keeps the coordinator's fail-closed rule:
        # a configured manager with no assignable key raises a typed
        # local failure with zero upstream calls instead of silently
        # forwarding the client's credential as a substitute.
        # allow_legacy_credential_passthrough=True is the deliberate
        # operator opt-in to the historical silent downgrade.
        request_resources = None
        try:
            request_resources = _coordinator.reserve_resources(_plan)
            if getattr(self.config,
                       "allow_legacy_credential_passthrough", False):
                _credential_policy = True
            else:
                _credential_policy = None
            try:
                _credential_binding = _coordinator.acquire_credential(
                    _plan, request_resources,
                    allow_passthrough=_credential_policy,
                    selected_credential=_credential_selection)
            except ManagedCredentialUnavailable as exc:
                # Typed local failure: record the gateway error, send
                # it, then settle (release holder, close scope,
                # complete log) and return without dispatching.
                log_entry.http_status = exc.status
                log_entry.downstream_status = exc.status
                log_entry.gateway_error_code = exc.code
                log_entry.error = str(exc)
                log_entry.failure_category = "gateway_identity"
                log_entry.final_gateway_outcome = exc.code
                self._send_client_error(exc.status, exc.code, str(exc))
                _coordinator.settle_delegation(
                    admission_holder, request_resources, log_entry)
                return
            credential_lease = _credential_binding.lease
            credential_record = (
                credential_lease.record
                if credential_lease is not None else None)
            upstream_api_key = _credential_binding.secret
            # Collect, once per logical request, every secret VALUE that
            # could be echoed back by the upstream and cross the
            # gateway->client boundary in a response header or body:
            #   1. the managed upstream credential used for THIS request
            #      (the critical one);
            #   2. in pass-through mode (no managed key) the client's own
            #      Authorization / X-Api-Key values, which
            #      build_outbound_headers forwards upstream AS the
            #      upstream credential;
            #   3. defense in depth: the gateway's own configured secrets
            #      (client credential secrets and the status API key),
            #      which a hostile or misbehaving upstream could learn
            #      and echo.
            # Invariant: a value sent upstream must never reappear
            # downstream. Redaction is DOWNSTREAM-ONLY — what is sent
            # upstream is untouched.
            downstream_secrets = self._collect_downstream_secrets(
                upstream_api_key,
            )
            # One shared-guard bridge per logical request: retries share
            # its state.
            self._new_guard_bridge(request_id)

            # The gateway.runtime.http executor owns the attempt loop for
            # adapter-translated traffic and verbatim passthrough for
            # everything else (still inside the single C1-01 cleanup
            # scope opened after admission).
            _runtime_http_mod.execute_coordinator_request(
                self, _coordinator, _plan, request_resources,
                _credential_binding, method=method, body=body,
                route_model=route_model,
                route_model_resolved=route_model_resolved,
                downstream_secrets=downstream_secrets,
                log_entry=log_entry, request_id=request_id,
                client=client, est_tokens=est_tokens,
                size_bucket=size_bucket,
                admission_holder=admission_holder,
            )
        except Exception:
            _coordinator.settle_delegation(
                admission_holder, request_resources, log_entry)
            raise
        _coordinator.settle_delegation(
            admission_holder, request_resources, log_entry)
        return
