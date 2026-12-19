"""Regression: CLI must propagate exit status (not swallow failures)."""

import os
import subprocess
import sys

import pytest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
UNREACHABLE_ENV = {
    **os.environ,
    "LOCUS_CONTROL_SOCKET": "/tmp/locus_unreachable_control_test.sock",
    # Hermetic on hosted runners: without an ambient status key the CLI
    # stops at "operator access is not configured" before it ever attempts
    # the connection this test exercises.
    "LOCUS_STATUS_API_KEY": "unreachable-probe-key-000000000000",
}

# The fix must make status exit nonzero when the control service is unreachable.
def test_locus_gateway_cli_exits_nonzero_on_connection_failure():
    r = subprocess.run(
        [sys.executable, f"{REPO}/locus_gateway.py", "status"],
        env=UNREACHABLE_ENV,
        capture_output=True, text=True, timeout=30,
    )
    assert "Can't reach the Locus control service" in (r.stdout + r.stderr), r
    assert r.returncode != 0, r


def test_entrypoint_module_exits_nonzero_on_connection_failure():
    r = subprocess.run(
        [sys.executable, "-m", "gateway.runtime.entrypoint", "status"],
        env=UNREACHABLE_ENV,
        capture_output=True, text=True, timeout=30,
    )
    assert "Can't reach the Locus control service" in (r.stdout + r.stderr), r
    assert r.returncode != 0, r
