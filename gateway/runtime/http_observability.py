"""Attempt and provider health observations for coordinator HTTP execution."""
from __future__ import annotations

from typing import Any, Dict


class HTTPAttemptObserver:
    """Record request-attempt telemetry without owning delivery decisions."""

    def __init__(self, *, handler: Any, environment: str, views: Any,
                 state: Dict[str, Any], request_id: str, route_model: str,
                 log_entry: Any, client: str, observe: Any,
                 controller: Any = None) -> None:
        self.handler = handler
        self.environment = environment
        self.views = views
        self.state = state
        self.request_id = request_id
        self.route_model = route_model
        self.log_entry = log_entry
        self.client = client
        self._observe = observe
        self.controller = controller

    def _admission_controller(self) -> Any:
        if self.controller is not None:
            return self.controller
        return self.handler._ctl()

    def attempt_start(self) -> None:
        state = self.state
        import time
        started = time.monotonic()
        state["attempt_started_monotonic"] = started
        if state.get("proxy_entry_to_first_attempt_start_ms") is None:
            proxy_entry = float(getattr(
                self.handler, "_proxy_entry_monotonic", 0.0) or 0.0)
            if proxy_entry > 0:
                elapsed_ms = max(0.0, started - proxy_entry) * 1000.0
                state["proxy_entry_to_first_attempt_start_ms"] = elapsed_ms
                self.log_entry.proxy_entry_to_first_attempt_start_ms = elapsed_ms
                pre_admission_ms = getattr(
                    self.handler, "_proxy_entry_to_admission_ms", None)
                if isinstance(pre_admission_ms, (int, float)) and not isinstance(
                        pre_admission_ms, bool):
                    self.log_entry.proxy_entry_to_admission_ms = max(
                        0.0, float(pre_admission_ms))
                admission_return = float(getattr(
                    self.handler, "_proxy_admission_return_monotonic",
                    0.0) or 0.0)
                if admission_return > 0:
                    self.log_entry.admission_return_to_first_attempt_start_ms = (
                        max(0.0, started - admission_return) * 1000.0)
        state["header_latency_ms"] = 0.0
        state["first_event_latency_ms"] = 0.0
        state["stream_chunk_count"] = 0
        state["last_stream_chunk_monotonic"] = 0.0
        state["upstream_wait_poll_mode"] = "unknown"
        state["upstream_wait_poll_count"] = 0
        state["downstream_disconnect_detected_by_wait_poll"] = False
        state["downstream_disconnect_detected_monotonic"] = None
        state["downstream_disconnect_probe_failed"] = False

    def observe_upstream_completion(self, attempt_id: str,
                                    result: Any) -> bool:
        """Record the upstream terminal observation for one attempt."""
        from gateway.streaming import is_local_precommit_failure
        if is_local_precommit_failure(getattr(result, "guard_verdict", None)):
            return False
        status = int(result.status or 0)
        upstream_ok = (result.error is None and 200 <= status < 300
                       and not result.terminal_incomplete)
        kind = getattr(getattr(result, "error", None), "kind", None)
        kind_name = getattr(kind, "value", "") or ""
        if kind_name in ("incomplete_response", "client_disconnected"):
            if kind_name == "client_disconnected":
                self._observe(self.handler._report_provider_health,
                              self.environment, status)
            return False
        if not upstream_ok and self.views is not None:
            completed_ok = (200 <= status < 300
                            and not result.terminal_incomplete)
            self._observe(
                self.views.record_provider_result,
                self.environment,
                ok=completed_ok,
                error=(None if completed_ok
                       else (kind.name if kind is not None
                             else "upstream_error")),
                attempt_id=attempt_id,
                phase="completed",
            )
        if not upstream_ok:
            self._observe(self.handler._report_provider_health,
                          self.environment, status)
        return upstream_ok

    def observe_delivery_completion(self, attempt_id: str,
                                    result: Any) -> None:
        """Record delivery only after downstream writes have settled."""
        state = self.state
        write_failed = bool(state["write_failed"])
        downstream_gone = bool(state["downstream_disconnected"])
        status = int(result.status or 0)
        if not write_failed and downstream_gone:
            return
        if self.views is not None:
            self._observe(
                self.views.record_provider_result,
                self.environment,
                ok=(not write_failed),
                error=(None if not write_failed
                       else "downstream_delivery_failed"),
                attempt_id=attempt_id,
                phase="completed",
            )
        if not write_failed:
            self._observe(self.handler._report_provider_health,
                          self.environment, status)

    def propagate_upstream_identity(self, result: Any) -> Dict[str, Any]:
        """Copy sanitized upstream IDs and rate-limit scope to the log."""
        try:
            from gateway.routing import (
                _safe_provider_identifier, safe_rate_limit_metadata,
            )
            headers = dict(getattr(result, "headers", None) or {})
            lowered = {str(key).lower(): value for key, value in headers.items()}
            request_id = lowered.get("x-request-id", "")
            if request_id:
                self.log_entry.upstream_request_id = (
                    _safe_provider_identifier(request_id, 160))
            for field, header in (
                    ("served_model", "x-locus-served-model"),
                    ("served_endpoint_id", "x-locus-served-endpoint"),
                    ("served_provider", "x-locus-served-provider")):
                legacy_header = header.replace("x-locus-", "x-fi-", 1)
                value = lowered.get(header, lowered.get(legacy_header, ""))
                if value:
                    setattr(self.log_entry, field,
                            _safe_provider_identifier(value, 160))
            metadata = safe_rate_limit_metadata(
                headers, bytes(getattr(result, "body", None) or b""))
            self.log_entry.rate_limit_scope = str(
                metadata.get("rate_limit_scope", "unknown"))
            self.log_entry.rate_limit_scope_source = str(
                metadata.get("rate_limit_scope_source", "unknown"))
            return metadata
        except Exception:
            return {}

    def controller_reports(self, result: Any) -> None:
        """Feed upstream outcomes into admission and circuit accounting."""
        from gateway.streaming import is_local_precommit_failure
        if is_local_precommit_failure(getattr(result, "guard_verdict", None)):
            return
        if (getattr(getattr(getattr(result, "error", None), "kind", None),
                    "value", "") == "incomplete_response"):
            return
        status = int(result.status or 0)
        headers = dict(result.headers or {})
        disp_target = (
            getattr(self.log_entry, "_pinned_dispatch_target_key", None)
            or getattr(self.log_entry, "dispatch_target_key", None)
        )
        dispatch_start = (
            getattr(result, "dispatch_start_monotonic", None)
            or getattr(self.log_entry, "dispatch_start_monotonic", None)
        )
        dispatch_end = (
            getattr(result, "dispatch_end_monotonic", None)
            or getattr(self.log_entry, "dispatch_end_monotonic", None)
        )
        try:
            from gateway.admission_route_state import normalize_workload_class
            workload_class = normalize_workload_class(
                request_kind=getattr(self.log_entry, "request_kind", ""),
                stream_requested=bool(getattr(self.log_entry, "stream_requested", False)),
                priority=int(getattr(self.log_entry, "request_priority", 1)),
            )
        except Exception:
            workload_class = "default"
        evidence = {
            "provider": (getattr(self.log_entry, "served_provider", "")
                         or getattr(self.log_entry, "provider_id", "")),
            "account": getattr(self.log_entry, "account", ""),
            "environment": self.environment,
            "endpoint": (getattr(self.log_entry, "endpoint", "")
                         or getattr(self.log_entry, "endpoint_id", "")
                         or getattr(self.log_entry, "path", "")),
            "workload_class": workload_class,
            "admission_concurrency": getattr(self.log_entry, "admission_concurrency", None),
            "dispatch_concurrency": (
                getattr(result, "dispatch_concurrency", None)
                if getattr(result, "dispatch_concurrency", None) is not None
                else getattr(self.log_entry, "dispatch_concurrency", None)
            ),
            "dispatch_start_time": dispatch_start,
            "dispatch_end_time": dispatch_end,
            "queue_wait_ms": getattr(self.log_entry, "queue_wait_ms", None),
        }
        if status == 429:
            try:
                from gateway.routing import safe_rate_limit_metadata
                metadata = safe_rate_limit_metadata(
                    headers, bytes(result.body or b""))
            except Exception:
                metadata = {}
            from gateway.routing import retry_after_from_headers
            self._admission_controller().report_429(
                retry_after=retry_after_from_headers(headers),
                model=self.route_model,
                scope=metadata.get("rate_limit_scope", "unknown"),
                scope_source=metadata.get(
                    "rate_limit_scope_source", "unknown"),
                target_key=disp_target,
                **evidence,
            )
        elif status in (500, 502, 503, 504):
            from gateway.routing import classify_failure
            detail = (result.error.message if result is not None
                      and result.error is not None else "")
            if classify_failure(status, detail) == "upstream_5xx":
                self._admission_controller().report_5xx(
                    status=status, model=self.route_model,
                    target_key=disp_target, **evidence)
        elif status == 0:
            self._admission_controller().report_transport_error(
                (result.error.message if result.error is not None
                 else "transport"), model=self.route_model,
                target_key=disp_target, **evidence)
        elif 200 <= status < 300 and (
                getattr(result, "terminal_incomplete", False)
                or getattr(result, "error", None) is not None):
            state = self.state
            if not state.get("downstream_disconnected"):
                try:
                    client_gone = bool(
                        self.handler._client_is_disconnected())
                except Exception:
                    client_gone = False
                if not client_gone:
                    self._admission_controller().report_transport_error(
                        (result.error.message if result.error is not None
                         else "truncated response body"),
                        model=self.route_model, target_key=disp_target,
                        **evidence)
