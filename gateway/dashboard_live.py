"""Shared bounded publisher for authenticated dashboard live snapshots."""
from __future__ import annotations

import threading
import time
import uuid
from typing import Any, Callable, Dict, Optional


class DashboardLivePublisher:
    """Publish one bounded latest snapshot to all dashboard subscribers.

    Subscribers share a single poller and read the latest value; there are no
    per-client queues that can grow when a browser is slow or disconnected.
    """

    def __init__(self, snapshot: Callable[[], Dict[str, Any]], *,
                 interval: float = 2.0, max_clients: int = 32) -> None:
        self._snapshot = snapshot
        self.epoch = uuid.uuid4().hex
        self._interval = max(0.25, float(interval))
        self._max_clients = max(1, int(max_clients))
        self._condition = threading.Condition()
        self._refresh_lock = threading.Lock()
        self._latest: Optional[Dict[str, Any]] = None
        self._sequence = 0
        self._clients = 0
        self._started = False
        self._closed = False
        self._thread: Optional[threading.Thread] = None

    @property
    def client_count(self) -> int:
        with self._condition:
            return self._clients

    def start(self) -> None:
        with self._condition:
            if self._closed or self._started:
                return
            self._started = True
            self._thread = threading.Thread(
                target=self._run, name="locus-dashboard-live", daemon=True)
            self._thread.start()

    def refresh_once(self) -> Dict[str, Any]:
        """Build a current snapshot for the polling fallback or first event."""
        with self._refresh_lock:
            try:
                value = self._snapshot()
                if not isinstance(value, dict):
                    value = {"dashboard_connected": True,
                             "gateway_connected": False,
                             "telemetry_current": False}
            except Exception:
                value = {"dashboard_connected": True,
                         "gateway_connected": False,
                         "telemetry_current": False,
                         "error": "live_snapshot_unavailable"}
            return self._publish(value)

    def _publish(self, value: Dict[str, Any]) -> Dict[str, Any]:
        with self._condition:
            self._sequence += 1
            current = dict(value)
            current["sequence"] = self._sequence
            current["publisher_id"] = self.epoch
            current.setdefault("generated_at", time.time())
            self._latest = current
            self._condition.notify_all()
            return dict(current)

    def _run(self) -> None:
        while True:
            with self._condition:
                if self._closed:
                    return
            self.refresh_once()
            with self._condition:
                if self._condition.wait_for(
                        lambda: self._closed, timeout=self._interval):
                    return

    def subscribe(self) -> bool:
        with self._condition:
            if self._closed or self._clients >= self._max_clients:
                return False
            self._clients += 1
            return True

    def unsubscribe(self) -> None:
        with self._condition:
            self._clients = max(0, self._clients - 1)

    def latest_after(self, sequence: int, timeout: float = 15.0):
        with self._condition:
            changed = self._condition.wait_for(
                lambda: self._closed or (self._latest is not None
                                         and self._sequence > sequence),
                timeout=max(0.0, timeout))
            if self._closed:
                return None
            if not changed:
                return {}
            return dict(self._latest or {})

    def close(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()
        thread = self._thread
        if thread and thread is not threading.current_thread():
            thread.join(timeout=2.0)
