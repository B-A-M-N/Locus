"""Request log finalization and persistence."""
from __future__ import annotations

import json
import time
from dataclasses import asdict
from typing import Any

from gateway.observability.logging import (
    report_telemetry_log_success,
    request_log_sink_for_handler,
)
from gateway.observability.logentry import RequestLogEntry, delivery_evidence

class GatewayLoggingMixin:
    def _request_log_config(self, config: Any = None) -> Any:
        """Resolve logging policy from the request's pinned generation."""
        if config is not None:
            return config
        application = getattr(
            getattr(self, "server", None), "application", None)
        runtime = getattr(application, "runtime", None)
        if runtime is not None:
            generation = (getattr(self, "_request_generation", None)
                          or getattr(runtime, "generation", None))
            return getattr(generation, "config", None)
        return getattr(self, "config", None)

    def _complete_request_log(self, entry: RequestLogEntry, *,
                              controller: Any = None,
                              config: Any = None):
        """Finalize once, including requests rejected or cancelled in the queue."""
        if entry.timestamp_completed:
            return
        ctl = controller if controller is not None else self._ctl()
        if entry.request_fingerprint:
            downstream_status = int(entry.downstream_status or 0)
            if (200 <= downstream_status < 300
                    and entry.final_gateway_outcome == "success"):
                # Only a proven complete success clears the duplicate
                # cooldown. A 2xx whose delivery was cut (client gone
                # mid-stream) never proved the request completed end to
                # end, so it must keep any recorded failure state.
                ctl.clear_large_request_failure(
                    entry.client, entry.request_fingerprint)
            elif (
                entry.request_size_bucket in {"large", "very-large"}
                and int(entry.physical_attempt_count or 0) > 0
                and downstream_status in {502, 503, 504}
                and entry.gateway_error_code != "GATEWAY_REPEAT_FAILURE_BACKOFF"
            ):
                # A 502/503/504 with attempts is not by itself proof the
                # failure was upstream-caused: a downstream delivery loss
                # or client disconnect can wear the same status. The
                # controller classifies the terminal evidence and records
                # a cooldown only for upstream-execution failures.
                ctl.record_large_request_failure(
                    entry.client, entry.request_fingerprint,
                    final_gateway_outcome=entry.final_gateway_outcome,
                    downstream_outcome=entry.downstream_outcome,
                    cancellation_cause=entry.cancellation_cause,
                    upstream_failure_category=entry.upstream_failure_category,
                    failure_category=entry.failure_category,
                    gateway_error_code=entry.gateway_error_code)
        entry.monotonic_completed = time.monotonic()
        entry.timestamp_completed = time.time()
        entry.duration_ms = max(
            0.0, (entry.monotonic_completed - entry.monotonic_started) * 1000
        )
        entry.delivery_evidence = delivery_evidence(entry)
        self._log_request(entry, config=config)


    def _log_request(self, entry: RequestLogEntry, *, config: Any = None):
        sink = request_log_sink_for_handler(self)
        config = GatewayLoggingMixin._request_log_config(self, config)
        if not sink or config is None or not config.log_enabled:
            return
        try:
            from gateway.observability.redaction import (
                sanitize_log_record as _sanitize_log_record,
            )
            payload = _sanitize_log_record(asdict(entry))
            with self.log_lock:
                sink.write(json.dumps(payload) + "\n")
            report_telemetry_log_success(sink)
            self.log_degraded = False
        except Exception as exc:
            self._report_log_failure(exc)
