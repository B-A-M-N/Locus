"""Pure HTTP result guards: terminal predicates, lossy observe, shutdown probe.

Zero gateway imports. Extracted from gateway.runtime.http so the facade
keeps only orchestration; callers keep importing these names from
gateway.runtime.http (re-exported there).
"""

from __future__ import annotations

import threading
from typing import Any


def _terminal_event_present(result: Any) -> bool:
    """Whether an adapter reported a real provider terminal frame.

    ``terminal_incomplete`` describes inference success, not whether a
    terminal frame was present. Responses ``response.incomplete`` is a
    present terminal with an unsuccessful inference outcome.
    """
    for event in getattr(result, "events", None) or ():
        if (getattr(getattr(event, "kind", None), "name", "") == "TERMINAL"
                and bool(getattr(event, "terminal_kind", ""))):
            return True
    return False


def _upstream_body_finished(result: Any) -> bool:
    """Whether the upstream body reached EOF or an explicit terminal frame."""
    if not int(getattr(result, "status", 0) or 0):
        return False
    return (not bool(getattr(result, "terminal_incomplete", False))
            or _terminal_event_present(result))


def _observe(report: Any, *args: Any, **kwargs: Any) -> None:
    """Emit one telemetry observation, best-effort.

    An observation failure (a views/health sink raising) must never
    fail the request it observes: telemetry is lossy by design,
    delivery is not.
    """
    try:
        report(*args, **kwargs)
    except Exception:
        pass


def _gateway_shutdown_set(handler: Any) -> bool:
    """True when the installed runtime carries a set shutdown signal.

    The operator stop transaction sets this event; request
    retry/backoff waits observe it so parked waits abort promptly.
    Only a real ``threading.Event`` counts: mock/fake runtimes in
    tests (whose attributes auto-materialize) must never read as a
    shutdown in progress. When a serving application is attached, its
    runtime is authoritative; a missing signal must not fall back to a
    stale handler mirror. Directly constructed legacy fixtures without an
    attached application retain the handler fallback. Never raises.
    """
    try:
        server = getattr(handler, "server", None)
        # ``Mock`` fabricates arbitrary attributes on access. Looking in the
        # server's instance dictionary distinguishes an actually attached
        # application from those implicit test doubles while matching the
        # production assignment in runtime.serve.
        application = (vars(server).get("application")
                       if server is not None else None)
        if application is not None:
            runtime = getattr(application, "runtime", None)
            signal = getattr(runtime, "shutdown_signal", None)
        else:
            runtime = getattr(handler, "runtime", None)
            signal = getattr(runtime, "shutdown_signal", None)
    except Exception:
        return False
    return (isinstance(signal, threading.Event)
            and signal.is_set())


__all__ = [
    "_terminal_event_present",
    "_upstream_body_finished",
    "_observe",
    "_gateway_shutdown_set",
]
