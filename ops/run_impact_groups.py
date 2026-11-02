#!/usr/bin/env python3
"""Run every declared impact-group pytest command for real and report counts.

ops/test_impact.py PRINTS the commands; this executes them, because a
printed command is not evidence that the suite passed.
"""
from __future__ import annotations

import subprocess
import sys
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import importlib.util

spec = importlib.util.spec_from_file_location(
    "test_impact_mod", ROOT / "ops" / "test_impact.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

groups = sys.argv[1:] or [
    "admission", "coordinator", "http_delivery", "precommit", "routing",
    "security", "transport_security", "accounting", "handler_scope",
    "publication", "provider_health", "dashboard_telemetry", "imports",
    "acceptance", "packaging",
]

failed = []
for name in groups:
    item = mod.GROUPS.get(name)
    if item is None:
        print("=== %s: UNKNOWN GROUP" % name)
        failed.append(name)
        continue
    tests = list(item.get("tests", ()))
    commands = list(item.get("commands", ()))
    if not tests and not commands:
        print("=== %s: no commands declared" % name)
        continue
    for command in commands:
        proc = subprocess.run(command, shell=True, cwd=str(ROOT),
                              capture_output=True, text=True, timeout=900)
        if proc.returncode != 0:
            failed.append("%s:%s" % (name, command))
            print("=== %s: FAIL rc=%d %s" % (name, proc.returncode, command))
            print((proc.stdout or "")[-1500:])
            print((proc.stderr or "")[-800:])
        else:
            summary = ""
            for line in (proc.stdout or "").splitlines():
                if "passed" in line or "failed" in line:
                    summary = line.strip()
            print("=== %s: PASS %s" % (name, summary or command))
    if tests:
        cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"] + tests
        proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True,
                              text=True, timeout=1800)
        summary = ""
        for line in (proc.stdout or "").splitlines():
            if "passed" in line or "failed" in line or "error" in line.lower():
                summary = line.strip()
        if proc.returncode != 0:
            failed.append(name)
            print("=== %s: FAIL rc=%d %s" % (name, proc.returncode, summary))
            for line in (proc.stdout or "").splitlines():
                if line.startswith("FAILED") or line.startswith("ERROR"):
                    print("   %s" % line)
        else:
            print("=== %s: PASS %s" % (name, summary))

print("IMPACT-RESULT: %s" % ("FAIL " + ",".join(failed) if failed else "ALL PASS"))
raise SystemExit(1 if failed else 0)
