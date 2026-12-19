"""Per-test timing, phase, and deadline evidence for ops/qualify.py."""
from __future__ import annotations

import json
import faulthandler
import os
import signal
import sys
import threading
import time
import traceback


_LOCK = threading.Lock()
_PATH = ""
_SESSION_START = 0.0
_CURRENT = {"nodeid": "", "phase": "collect"}
_COMPLETED = 0
_TIMED_OUT = False
_OUTCOMES = {}

_PROTOCOL_SLOW_FILES = {
    "test_gateway_runtime_streaming.py",
    "test_gateway_slow_consumer.py",
    "test_gateway_completion_disconnect.py",
    "test_gateway_runtime_shutdown.py",
    "test_gateway_responses_incomplete.py",
    "test_precommit_failclosed.py",
    "test_gateway_integration_phase25.py",
}
DEFAULT_TEST_TIMEOUT_SECONDS = 120
SLOW_TEST_TIMEOUT_SECONDS = 300


def pytest_configure(config):
    if hasattr(signal, "SIGUSR1"):
        faulthandler.register(signal.SIGUSR1, file=sys.stderr,
                              all_threads=True, chain=False)


def _write(event: dict) -> None:
    if not _PATH:
        return
    event.setdefault("elapsed_seconds", time.monotonic() - _SESSION_START)
    with _LOCK:
        with open(_PATH, "a", encoding="utf-8") as stream:
            stream.write(json.dumps(event, sort_keys=True) + "\n")


def _alarm(_signum, frame):
    global _TIMED_OUT
    _TIMED_OUT = True
    stack = "".join(traceback.format_stack(frame))
    message = (
        "QUALIFY_TEST_TIMEOUT: %s phase=%s elapsed>=%.0fs\n%s"
        % (_CURRENT["nodeid"], _CURRENT["phase"], _CURRENT["timeout"], stack)
    )
    _write({
        "type": "timeout", "nodeid": _CURRENT["nodeid"],
        "phase": _CURRENT["phase"], "timeout_seconds": _CURRENT["timeout"],
        "stack": stack,
    })
    sys.stderr.write(message)
    sys.stderr.flush()
    raise TimeoutError(message)


def pytest_sessionstart(session):
    global _PATH, _SESSION_START
    _PATH = os.environ.get("LOCUS_QUALIFY_TIMING_FILE", "")
    _SESSION_START = time.monotonic()
    _write({"type": "session_start", "pytest_version": session.config.getini("minversion")})


def pytest_runtest_logstart(nodeid, location):
    global _CURRENT, _TIMED_OUT
    filename = location[0].rsplit("/", 1)[-1]
    timeout = (SLOW_TEST_TIMEOUT_SECONDS if filename in _PROTOCOL_SLOW_FILES
               else DEFAULT_TEST_TIMEOUT_SECONDS)
    _TIMED_OUT = False
    _CURRENT = {"nodeid": nodeid, "phase": "setup", "timeout": timeout}
    os.environ["LOCUS_QUALIFY_CURRENT_TEST"] = nodeid
    _write({"type": "test_start", "nodeid": nodeid,
            "timeout_seconds": timeout, "completed": _COMPLETED,
            "started_monotonic": time.monotonic()})
    if hasattr(signal, "SIGALRM"):
        signal.signal(signal.SIGALRM, _alarm)
        signal.setitimer(signal.ITIMER_REAL, timeout)
    faulthandler.dump_traceback_later(timeout, repeat=False, file=sys.stderr)


def pytest_runtest_setup(item):
    _CURRENT["phase"] = "setup"


def pytest_runtest_call(item):
    _CURRENT["phase"] = "call"


def pytest_runtest_teardown(item, nextitem):
    _CURRENT["phase"] = "teardown"


def _skip_reason(report) -> str:
    longrepr = getattr(report, "longrepr", "")
    # Pytest's setup-skip representation is commonly (path, line, reason).
    # Stringifying that tuple preserves the diagnostic but makes exact
    # classification brittle and adds machine-specific absolute paths.
    if isinstance(longrepr, tuple) and len(longrepr) >= 3:
        reason = str(longrepr[-1])
    else:
        reason = getattr(report, "longreprtext", "") or str(longrepr)
        reason = reason.splitlines()[-1] if reason else ""
    return reason[:240] if reason else "unspecified skip reason"


def pytest_runtest_logreport(report):
    global _COMPLETED
    current = _OUTCOMES.setdefault(report.nodeid, {"failed": False,
                                                   "skipped": False,
                                                   "skip_reason": ""})
    current["failed"] |= report.outcome == "failed"
    # An XFAIL is an EXPECTED failure: the test ran and produced its
    # documented outcome, so it is evidence, not a skip. Pytest reports
    # the call phase of an xfail test with outcome "skipped" and
    # wasxfail set; counting it as a skip would make a designed xfail
    # an unexplained (required) skip that can never pass a gate.
    if report.outcome == "skipped" and not getattr(report, "wasxfail", False):
        current["skipped"] = True
        if not current["skip_reason"]:
            current["skip_reason"] = _skip_reason(report)
    _write({"type": "phase", "nodeid": report.nodeid, "phase": report.when,
            "duration_seconds": report.duration, "outcome": report.outcome})
    if report.when == "teardown":
        _COMPLETED += 1
        outcome = ("timed_out" if _TIMED_OUT else
                   "failed" if current["failed"] else
                   "skipped" if current["skipped"] else "passed")
        event = {"type": "test_complete", "nodeid": report.nodeid,
                 "outcome": outcome, "completed": _COMPLETED}
        if outcome == "skipped":
            event["skip_reason"] = current["skip_reason"] or "unspecified skip reason"
        _write(event)
        _OUTCOMES.pop(report.nodeid, None)
        faulthandler.cancel_dump_traceback_later()
        if hasattr(signal, "SIGALRM"):
            signal.setitimer(signal.ITIMER_REAL, 0)


def pytest_sessionfinish(session, exitstatus):
    faulthandler.cancel_dump_traceback_later()
    _write({"type": "session_finish", "exit_status": int(exitstatus),
            "completed": _COMPLETED, "timed_out": _TIMED_OUT})
    os.environ.pop("LOCUS_QUALIFY_CURRENT_TEST", None)

