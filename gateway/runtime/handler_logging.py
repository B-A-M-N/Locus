"""Request log finalization and persistence."""
from __future__ import annotations

import json
import time
from dataclasses import asdict
from typing import Any

from gateway.observability.logentry import RequestLogEntry, delivery_evidence

class GatewayLoggingMixin:
    def _complete_request_log(self, entry: RequestLogEntry):
        """Finalize once, including requests rejected or cancelled in the queue."""
        if entry.timestamp_completed:
            return
        ctl = self._ctl()
        if entry.request_fingerprint:
            if 200 <= int(entry.downstream_status or 0) < 300:
                ctl.clear_large_request_failure(
                    entry.client, entry.request_fingerprint)
            elif (
                entry.request_size_bucket in {"large", "very-large"}
                and int(entry.physical_attempt_count or 0) > 0
                and int(entry.downstream_status or 0) in {502, 503, 504}
                and entry.gateway_error_code != "GATEWAY_REPEAT_FAILURE_BACKOFF"
            ):
                ctl.record_large_request_failure(
                    entry.client, entry.request_fingerprint)
        entry.monotonic_completed = time.monotonic()
        entry.timestamp_completed = time.time()
        entry.duration_ms = max(
            0.0, (entry.monotonic_completed - entry.monotonic_started) * 1000
        )
        entry.delivery_evidence = delivery_evidence(entry)
        self._log_request(entry)


    def _log_request(self, entry: RequestLogEntry):
        if not self.log_file_handle or not self.config.log_enabled:
            return
        try:
            from gateway.observability.redaction import (
                sanitize_log_record as _sanitize_log_record,
            )
            payload = _sanitize_log_record(asdict(entry))
            with self.log_lock:
                self.log_file_handle.write(json.dumps(payload) + "\n")
            self.log_degraded = False
        except Exception as exc:
            self._report_log_failure(exc)
