"""gateway.observability.logging — telemetry log persistence.

Owner of WatchedLogFile (rotation-aware JSONL append) and degraded-logging
diagnostics. Mandatory audit persistence is distinct from optional request
telemetry: an audit failure must never read as a successful authorization
or configuration change.
"""

from __future__ import annotations

import os


class WatchedLogFile:
    """Append JSONL and reopen after external rename-and-create rotation."""

    def __init__(self, path: str):
        self.path = os.path.abspath(path)
        self._handle = open(self.path, "a", buffering=1)

    def write(self, text: str) -> int:
        current = os.stat(self.path)
        opened = os.fstat(self._handle.fileno())
        if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
            replacement = open(self.path, "a", buffering=1)
            old, self._handle = self._handle, replacement
            old.close()
        written = self._handle.write(text)
        self._handle.flush()
        return written

    def flush(self):
        self._handle.flush()

    def close(self):
        self._handle.close()
