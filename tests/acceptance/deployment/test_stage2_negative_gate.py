"""Stage 2 provisioning must not perform a service start/stop gate.

The fail-closed execution qualification is performed in isolated Stage 3.
Stage 2 has authorization only to install immutable artifacts and service
configuration, so even a start-then-stop negative gate is outside its scope.
"""
from __future__ import annotations

import os
import re

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
SCRIPT = os.path.join(ROOT, "ops", "provision_stage2_authority.sh")


def test_stage_two_contains_no_service_start_or_stop_command():
    with open(SCRIPT, "r", encoding="utf-8") as handle:
        source = handle.read()
    executable = "\n".join(
        line for line in source.splitlines()
        if line.strip() and not line.lstrip().startswith("#"))
    assert not re.search(r"\bsystemctl\s+(start|stop)\b", executable)
    assert "the Go authority and broker remain stopped" in source
