"""Select the dashboard's index for the gateway's active request log."""
from __future__ import annotations

import hashlib
import os
import threading
from typing import Any


class DashboardTelemetrySource:
    """Own the active telemetry object and gateway-source match evidence."""

    def __init__(self, telemetry: Any = None) -> None:
        self._telemetry = telemetry
        self._lock = threading.RLock()

    @property
    def current(self) -> Any:
        with self._lock:
            return self._telemetry

    def select(self, status: Any) -> bool:
        """Select the configured gateway log, preserving legacy-source policy."""
        from gateway.dashboard_data import DashboardData
        from gateway.dashboard_index import (
            SQLiteTelemetryIndex, default_index_path,
        )

        source = (status.get("request_log_source")
                  if isinstance(status, dict) else None)
        with self._lock:
            if not isinstance(source, dict) or not source.get("configured"):
                if self._telemetry is not None:
                    # Older gateways do not report their source. Keep the
                    # explicitly selected dashboard source with unknown proof.
                    self._telemetry.index.gateway_source_match = None
                return False
            path = source.get("path")
            if not isinstance(path, str) or not os.path.isabs(path):
                if self._telemetry is not None:
                    self._telemetry.index.gateway_source_match = None
                return False
            path = os.path.abspath(os.path.expanduser(path))
            if self._telemetry is None:
                return False
            if os.path.abspath(self._telemetry.index.log_path) != path:
                source_ref = hashlib.sha256(path.encode("utf-8")).hexdigest()[:16]
                self._telemetry = DashboardData(SQLiteTelemetryIndex(
                    log_path=path,
                    database_path=default_index_path() + "." + source_ref,
                ))
            self._telemetry.index.gateway_source_match = True
            return True
