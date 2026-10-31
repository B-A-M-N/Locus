"""Attempt and provider health observations for coordinator HTTP execution."""
from __future__ import annotations

from typing import Any, Dict


class HTTPAttemptObserver:
    """Record request-attempt telemetry without owning delivery decisions."""

    def __init__(self, *, handler: Any, environment: str, views: Any,
                 state: Dict[str, Any], request_id: str, route_model: str,
                 log_entry: Any, client: str, observe: Any) -> None:
        self.handler = handler
        self.environment = environment
        self.views = views
        self.state = state
        self.request_id = request_id
        self.route_model = route_model
        self.log_entry = log_entry
        self.client = client
        self._observe = observe

    def attempt_start(self) -> None:
        state = self.state
        import time
        state["attempt_started_monotonic"] = time.monotonic()
        state["header_latency_ms"] = 0.0
        state["first_event_latency_ms"] = 0.0
        state["stream_chunk_count"] = 0
        state["last_stream_chunk_monotonic"] = 0.0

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
                    ("served_model", "x-fi-served-model"),
                    ("served_endpoint_id", "x-fi-served-endpoint"),
                    ("served_provider", "x-fi-served-provider")):
                value = lowered.get(header, "")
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
        if status == 429:
            try:
                from gateway.routing import safe_rate_limit_metadata
                metadata = safe_rate_limit_metadata(
                    headers, bytes(result.body or b""))
            except Exception:
                metadata = {}
            from gateway.routing import retry_after_from_headers
            self.handler._ctl().report_429(
                retry_after=retry_after_from_headers(headers),
                model=self.route_model,
                scope=metadata.get("rate_limit_scope", "unknown"),
                scope_source=metadata.get(
                    "rate_limit_scope_source", "unknown"),
            )
        elif status in (500, 502, 503, 504):
            from gateway.routing import classify_failure
            detail = (result.error.message if result is not None
                      and result.error is not None else "")
            if classify_failure(status, detail) == "upstream_5xx":
                self.handler._ctl().report_5xx(
                    status=status, model=self.route_model)
        elif status == 0:
            self.handler._ctl().report_transport_error(
                (result.error.message if result.error is not None
                 else "transport"), model=self.route_model)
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
                    self.handler._ctl().report_transport_error(
                        (result.error.message if result.error is not None
                         else "truncated response body"),
                        model=self.route_model)
