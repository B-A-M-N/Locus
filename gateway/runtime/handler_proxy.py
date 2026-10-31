"""Provider forwarding and request transport methods for the HTTP handler."""
from __future__ import annotations

import json
import re
import select
import socket
import time
from typing import Any, Dict, List, Optional, Tuple

from gateway.credentials.resolution import ManagedCredentialUnavailable
from gateway.lifecycle import retry_delay, retryable_failure
from gateway.observability.logentry import RequestLogEntry, bounded_log_field as _bounded_log_field
from gateway.providers import ProviderAdapter, ProviderUnavailableError
from gateway.routing import _safe_provider_identifier, canonical_model_id
from gateway.streaming import _resolve_route_adapter
from gateway.retries import classify_request_size
from gateway.runtime import http as _runtime_http_mod
from gateway.runtime.schema import sanitize_unsupported_schema_patterns
from gateway.usage import estimate_tokens

class GatewayProxyMixin:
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
            message = (
                "an identical large request recently failed upstream; "
                "retry after the advertised cooldown or revise the request"
            )
            log_entry.http_status = 503
            log_entry.downstream_status = 503
            log_entry.gateway_error_code = "GATEWAY_REPEAT_FAILURE_BACKOFF"
            log_entry.failure_category = "gateway_capacity"
            log_entry.final_gateway_outcome = "repeat_failure_backoff"
            log_entry.admission_state = "rejected"
            log_entry.downstream_outcome = "rejected"
            log_entry.error = message
            log_entry.retry_admission_reason = "repeated_large_request_failure"
            response_body = json.dumps({
                "error": message,
                "error_code": "GATEWAY_REPEAT_FAILURE_BACKOFF",
                "gateway_error_code": "GATEWAY_REPEAT_FAILURE_BACKOFF",
                "model": route_model,
                "request_fingerprint": log_entry.request_fingerprint,
                "retry_after_seconds": duplicate_retry_after,
            }).encode("utf-8")
            try:
                self.send_response(503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", str(duplicate_retry_after))
                for key, value in self._gateway_response_headers(route_model, 1).items():
                    self.send_header(key, value)
                self.send_header("Connection", "close")
                self.send_header("Content-Length", str(len(response_body)))
                self.end_headers()
                self.wfile.write(response_body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                log_entry.cancellation_cause = "client_disconnected"
                log_entry.downstream_outcome = "disconnected"
            finally:
                self.close_connection = True
                self._complete_request_log(log_entry)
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

            # Rejected — the mapping arrived with the rejection; rebind
            # the locals the response tail below reads. Controller status
            # and request-local diagnostics come from the frozen
            # rejection, never from shared mutable status.
            reason = _rejection.reason
            status = _rejection.controller_status
            diagnostic = dict(_rejection.diagnostic)
            retry_after = _rejection.retry_after
            upstream_rate_limited = _rejection.upstream_rate_limited
            error_message = _rejection.error_message
            error_code = _rejection.error_code
            downstream_status = _rejection.downstream_status
            log_entry.http_status = downstream_status
            log_entry.downstream_status = downstream_status
            log_entry.gateway_error_code = error_code
            log_entry.retry_admission_reason = reason
            log_entry.error = error_message
            log_entry.failure_category = "gateway_capacity"
            log_entry.final_gateway_outcome = error_code
            resp_body = json.dumps({
                "error": error_message,
                "error_code": error_code,
                "model": route_model,
                "provider": self._ctl()._provider_id,
                "endpoint_id": self._ctl()._endpoint_id,
                "retry_after_seconds": retry_after,
                "gateway_state": status["health_state"],
                "upstream_status": 429 if upstream_rate_limited else None,
                "downstream_status": downstream_status,
                "gateway_error_code": error_code,
                "rate_limit_scope": diagnostic.get("rate_limit_scope", ""),
                "rate_limit_scope_source": diagnostic.get("rate_limit_scope_source", ""),
                "retry_not_before": diagnostic.get("retry_not_before", ""),
                "retry_admission_reason": diagnostic.get("retry_admission_reason", reason),
                "request_fingerprint": large_request_diagnostic.get("fingerprint", ""),
                "repeated_submission_count": large_request_diagnostic.get("repeat_count", 0),
                "incoming_request_id": _safe_provider_identifier(incoming_request_id, 160),
            }).encode("utf-8")
            self._ctl().record_attempt_diagnostics({
                "last_upstream_status": status.get("last_upstream_status", 0),
                "upstream_request_id": status.get("upstream_request_id", ""),
                "rate_limit_scope": diagnostic.get("rate_limit_scope", ""),
                "rate_limit_scope_source": diagnostic.get("rate_limit_scope_source", ""),
                "retry_not_before": diagnostic.get("retry_not_before", ""),
                "retry_admission_reason": diagnostic.get("retry_admission_reason", reason),
                "physical_attempt_count": status.get("physical_attempt_count", 0),
                "estimated_tokens_basis": status.get("estimated_tokens_basis", ""),
                "provider_error_code": status.get("last_attempt", {}).get(
                    "provider_error_code", ""
                ),
                "provider_error_type": status.get("last_attempt", {}).get(
                    "provider_error_type", ""
                ),
                "remaining_retry_budget_ms": None,
                "upstream_failure_category": "rate_limited" if upstream_rate_limited else "",
                "gateway_error_code": error_code,
            })
            try:
                self.send_response(downstream_status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", str(retry_after))
                for key, value in self._gateway_response_headers(route_model, 1).items():
                    self.send_header(key, value)
                self.send_header("Connection", "close")
                self.send_header("Content-Length", str(len(resp_body)))
                self.end_headers()
                self.wfile.write(resp_body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                log_entry.cancellation_cause = "client_disconnected"
                log_entry.downstream_outcome = "disconnected"
            finally:
                self.close_connection = True
                self._complete_request_log(log_entry)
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


    def _collect_downstream_secrets(self, upstream_api_key: str) -> Tuple[str, ...]:
        """Collect the secret VALUES that must not cross the client boundary.

        See ``gateway.security.secrets`` for why value-based redaction is
        required: the upstream can echo a credential the gateway sent it,
        under an arbitrary header name or inside a body. Only values this
        request actually sent upstream (plus the gateway's own configured
        secrets as defense in depth) are collected — never the client's
        unforwarded input. Empty values are ignored by the redaction
        helpers.
        """
        secrets: List[str] = [upstream_api_key]
        if not upstream_api_key:
            # Pass-through mode: the client's own credential headers ARE the
            # upstream credential (build_outbound_headers keeps them only
            # when no managed key is set), so they can be echoed too. Both
            # the raw header value and, for "scheme credentials" shaped
            # values (RFC 9110), the bare credentials part are collected —
            # an upstream that echoes the token omits the scheme.
            for header_name in ("Authorization", "X-Api-Key"):
                value = self.headers.get(header_name, "")
                secrets.append(value)
                parts = value.split(" ", 1)
                if len(parts) == 2 and parts[0] and parts[1]:
                    secrets.append(parts[1])
        for credential in self.config.client_credentials:
            secrets.append(credential.secret)
        secrets.append(self.config.status_api_key)
        return tuple(secrets)


    def _route_adapter(self) -> Optional[ProviderAdapter]:
        """The provider adapter for THIS request's route environment.

        Resolution order: the per-environment map
        (``GatewayHandler.environment_adapters``, built once at startup from
        FI_GW_ENVIRONMENT_PROVIDERS), then the global
        FI_GW_PROVIDER_ADAPTER binding, then None. Never raises: a missing
        route (test doubles, control-plane paths) falls through to the
        global binding via the module-level ``_resolve_route_adapter``.
        """
        return _resolve_route_adapter(self)


    def _outbound_auth_scheme(self) -> str:
        """The outbound credential scheme for this request's provider.

        OPT-IN: with no adapter bound for the request's route (the default)
        this returns the historical "bearer" and build_outbound_headers
        behaves exactly as before. When an adapter IS bound — globally via
        FI_GW_PROVIDER_ADAPTER, or for the route's own environment via
        FI_GW_ENVIRONMENT_PROVIDERS (``_route_adapter``) — the ADAPTER owns
        the scheme (gateway.providers.base.AuthScheme -> plain string,
        because gateway.security is a leaf and must not import the provider
        package). A bound adapter whose capabilities() raises is a
        FAIL-CLOSED configuration/provider defect: substituting the historical
        default for a configured provider is unsafe, so
        ProviderUnavailableError is raised instead of downgrading the
        credential (see below). With no adapter bound (the explicitly
        configured legacy passthrough route) the historical default is
        retained."""
        adapter = _resolve_route_adapter(self)
        if adapter is None:
            return "bearer"
        try:
            scheme = adapter.capabilities().auth_scheme
        except Exception as exc:
            raise ProviderUnavailableError(
                f"provider adapter {type(adapter).__name__} cannot supply "
                f"its auth scheme ({type(exc).__name__}); refusing to "
                f"substitute a default scheme for a configured provider"
            ) from exc
        value = getattr(scheme, "value", scheme)
        if not value:
            raise ProviderUnavailableError(
                f"provider adapter {type(adapter).__name__} declares no "
                f"auth scheme; refusing to substitute a default scheme "
                f"for a configured provider"
            )
        return str(value)


    def _read_body(self) -> Optional[bytes]:
        transfer_encoding = self.headers.get("Transfer-Encoding", "").strip().lower()
        if transfer_encoding:
            self.close_connection = True
            self.send_error(400, "chunked request bodies are not supported")
            return None
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            self.close_connection = True
            self.send_error(411, "Content-Length required")
            return None
        try:
            length = int(raw_length)
        except (TypeError, ValueError):
            self.close_connection = True
            self.send_error(400, "invalid Content-Length")
            return None
        if length < 0:
            self.close_connection = True
            self.send_error(400, "invalid Content-Length")
            return None
        if length > self.config.max_body_size:
            self.close_connection = True
            self.send_error(413, "request body too large")
            return None
        body_parts = []
        remaining = length
        deadline = time.monotonic() + self.config.request_body_timeout
        try:
            while remaining:
                time_left = deadline - time.monotonic()
                if time_left <= 0:
                    raise TimeoutError("request body deadline exceeded")
                self.connection.settimeout(time_left)
                # read1 returns available bytes without waiting to fill the
                # requested length, allowing the aggregate deadline to be
                # rechecked between slow upload fragments.
                read1 = getattr(self.rfile, "read1", self.rfile.read)
                chunk = read1(remaining)
                if not chunk:
                    self.close_connection = True
                    return None
                body_parts.append(chunk)
                remaining -= len(chunk)
        except (TimeoutError, socket.timeout):
            self.close_connection = True
            try:
                self.send_error(408, "request body read timeout")
            except (OSError, ValueError):
                pass
            return None
        finally:
            try:
                self.connection.settimeout(self.config.request_header_timeout)
            except OSError:
                pass
        body = b"".join(body_parts)
        if len(body) != length:
            self.close_connection = True
            return None
        return body


    def _extract_model(self, body: bytes) -> str:
        try:
            request = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return ""
        model = request.get("model") if isinstance(request, dict) else ""
        return model if isinstance(model, str) else ""


    @staticmethod
    def _extract_stream_requested(body: bytes) -> bool:
        """Return only the stream flag; never retain or log visual input data."""
        try:
            request = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return False
        return isinstance(request, dict) and request.get("stream") is True


    def _client_is_disconnected(self) -> bool:
        """Check for a closed downstream socket without consuming request data."""
        connection = getattr(self, "connection", None)
        if connection is None:
            return True
        try:
            readable, _, _ = select.select([connection], [], [], 0)
            if not readable:
                return False
            try:
                return connection.recv(1, socket.MSG_PEEK) == b""
            except (BlockingIOError, InterruptedError):
                return False
            except OSError:
                # Reset or otherwise failed peer: the client is gone,
                # not merely busy. (An RST surfaces here as
                # ConnectionResetError, not as empty bytes.)
                return True
        except (OSError, ValueError):
            return True
