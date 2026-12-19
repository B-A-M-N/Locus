"""gateway.observability.logging — telemetry log persistence.

Owner of WatchedLogFile (rotation-aware JSONL append) and degraded-logging
diagnostics. Mandatory audit persistence is distinct from optional request
telemetry: an audit failure must never read as a successful authorization
or configuration change.
"""

from __future__ import annotations

import os
import threading
import time as _time


class TelemetryLogHealth:
    """Thread-safe process-level state for the shared request-log sink."""

    def __init__(self):
        self._lock = threading.Lock()
        self._degraded = False

    def report_failure(self) -> None:
        with self._lock:
            self._degraded = True

    def report_success(self) -> None:
        with self._lock:
            self._degraded = False

    def is_degraded(self) -> bool:
        with self._lock:
            return self._degraded


class WatchedLogFile:
    """Append JSONL and reopen after external rename-and-create rotation.

    Supports optional size-based rotation (``max_bytes > 0``) and bounded
    age-based retention pruning (``retention_days > 0``) without creating a
    second telemetry database (Section 7 telemetry retention).
    """

    def __init__(self, path: str, *, max_bytes: int = 0, retention_days: int = 14):
        self.path = os.path.abspath(path)
        self.max_bytes = max(0, int(max_bytes or 0))
        self.retention_days = max(0, int(retention_days or 0))
        self._handle = open(self.path, "a", buffering=1)
        self._health = TelemetryLogHealth()
        self._write_lock = threading.RLock()

    def report_failure(self) -> None:
        self._health.report_failure()

    def report_success(self) -> None:
        self._health.report_success()

    def is_degraded(self) -> bool:
        return self._health.is_degraded()

    def prune_rotated_logs(self, *, now_unix: float | None = None) -> int:
        """Delete rotated sibling log files older than ``retention_days``."""
        if self.retention_days <= 0:
            return 0
        now = _time.time() if now_unix is None else float(now_unix)
        cutoff = now - (self.retention_days * 86400.0)
        parent = os.path.dirname(self.path)
        prefix = os.path.basename(self.path) + "."
        removed = 0
        try:
            entries = os.listdir(parent)
        except OSError:
            return 0
        for name in entries:
            if not name.startswith(prefix):
                continue
            candidate = os.path.join(parent, name)
            try:
                if os.path.islink(candidate) or not os.path.isfile(candidate):
                    continue
                if os.stat(candidate).st_mtime < cutoff:
                    os.unlink(candidate)
                    removed += 1
            except OSError:
                continue
        return removed

    def _rotate_if_needed_locked(self) -> None:
        if self.max_bytes <= 0:
            return
        try:
            size = os.fstat(self._handle.fileno()).st_size
        except OSError:
            return
        if size < self.max_bytes:
            return
        suffix = str(int(_time.time()))
        rotated = f"{self.path}.{suffix}"
        try:
            self._handle.flush()
            os.replace(self.path, rotated)
            replacement = open(self.path, "a", buffering=1)
            old, self._handle = self._handle, replacement
            old.close()
            self.prune_rotated_logs()
        except OSError:
            pass

    def write(self, text: str) -> int:
        with self._write_lock:
            current = os.stat(self.path)
            opened = os.fstat(self._handle.fileno())
            if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
                replacement = open(self.path, "a", buffering=1)
                old, self._handle = self._handle, replacement
                old.close()
            written = self._handle.write(text)
            self._handle.flush()
            self._rotate_if_needed_locked()
            return written

    def flush(self):
        with self._write_lock:
            self._handle.flush()

    def close(self):
        with self._write_lock:
            self._handle.close()


def request_log_sink_for_handler(handler):
    """Resolve the process request-log sink from the serving runtime.

    Handler fields remain a fallback for directly constructed legacy fixtures
    that are not attached to a serving application.
    """
    application = getattr(
        getattr(handler, "server", None), "application", None)
    if application is not None:
        runtime = getattr(application, "runtime", None)
        if runtime is not None:
            return getattr(runtime, "request_log_sink", None)
        # Legacy serving fixtures can attach an application shell without a
        # runtime. Do not let a stale handler runtime re-enter that path.
        if getattr(handler, "runtime", None) is not None:
            return None
    return getattr(handler, "log_file_handle", None)


def telemetry_logging_degraded(sink, fallback: bool = False) -> bool:
    """Read sink-wide health; use handler state for legacy test sinks."""
    observe = getattr(sink, "is_degraded", None)
    if callable(observe):
        try:
            return bool(observe())
        except Exception:
            return bool(fallback)
    return bool(fallback)


def report_telemetry_log_failure(sink) -> None:
    report = getattr(sink, "report_failure", None)
    if callable(report):
        report()


def report_telemetry_log_success(sink) -> None:
    report = getattr(sink, "report_success", None)
    if callable(report):
        report()
