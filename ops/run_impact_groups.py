#!/usr/bin/env python3
"""Run every declared impact-group pytest command for real and report counts.

ops/test_impact.py PRINTS the commands; this executes them, because a
printed command is not evidence that the suite passed.
"""
from __future__ import annotations

import subprocess
import sys
import os
import pathlib
import tempfile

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
    # All commands in one group share the wheels and smoke environment.
    with tempfile.TemporaryDirectory(prefix="locus-build-") as build_dir:
        cmd_env = dict(os.environ)
        cmd_env.setdefault("LOCUS_BUILD_DIR", build_dir)
        cmd_env.setdefault("RUNAWAY_GUARD_SOURCE", str(ROOT.parent / "runaway_guard"))
        # Credential isolation (LOC-R35-13): on PR runs the trusted
        # provision-guard job does not execute, so the private mirror
        # sibling may be absent. A group command that builds from the
        # guard source cannot run there; it is enforced on the trusted
        # post-merge run where the sibling always exists.
        guard_source = cmd_env["RUNAWAY_GUARD_SOURCE"]
        guard_available = os.path.isdir(os.path.join(guard_source, "runaway_guard"))
        if (name == "packaging" and not guard_available
                and cmd_env.get("LOCUS_PUBLIC_CHECKS") != "1"):
            print("=== packaging: FAIL missing guard in a complete build")
            failed.append(name)
            continue
        for command in commands:
            guard_wheel_needed = ("runaway_guard-0.1.0-py3-none-any.whl" in command
                                  or "smoke_installed" in command)
            if not guard_available and ("RUNAWAY_GUARD_SOURCE" in command
                                        or guard_wheel_needed):
                print("=== %s: SKIP (runaway_guard sibling not provisioned on "
                      "this run; enforced on the trusted post-merge run) %s"
                      % (name, command[:120]))
                continue
            proc = subprocess.run(command, shell=True, cwd=str(ROOT),
                                  capture_output=True, text=True, timeout=900,
                                  env=cmd_env)
            if proc.returncode != 0:
                failed.append("%s:%s" % (name, command))
                print("=== %s: FAIL rc=%d %s" % (name, proc.returncode, command))
                print((proc.stdout or "")[-1500:])
                print((proc.stderr or "")[-800:])
            else:
                if name == "packaging" and "smoke_installed" in command:
                    print("INSTALLED_SMOKE_OK")
                summary = ""
                for line in (proc.stdout or "").splitlines():
                    if "passed" in line or "failed" in line:
                        summary = line.strip()
                print("=== %s: PASS %s" % (name, summary or command))
    if tests:
        cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"] + tests
        env = dict(os.environ)
        # The credential receiver socket refuses to bind under a parent
        # whose ownership or mode is untrusted. The host's TMPDIR can sit
        # under such a directory, which fails those tests for an
        # environment reason rather than a product defect. Use a private
        # temp root so the ancestor chain is trusted by construction.
        # Mode 0711 (not 0700): unlistable and unwritable by others, but
        # traversable, so distinct-uid probe subprocesses can reach the
        # per-test directories created for them.
        # The basetemp is SHORT on purpose: AF_UNIX socket paths must fit
        # in 108 bytes and pytest nests
        # basetemp/pytest-of-<user>/pytest-<n>/<test_name><n>/ under it,
        # so a default basetemp pushes the deepest test sockets past the
        # limit (LOC-R35-14 follow-up: observed on hosted runners).
        trusted = tempfile.mkdtemp(prefix="lt-")
        try:
            os.chmod(trusted, 0o711)
            env["TMPDIR"] = trusted
            cmd = cmd + ["--basetemp=" + trusted + "/pt"]
            proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True,
                                  text=True, timeout=1800, env=env)
        finally:
            import shutil
            shutil.rmtree(trusted, ignore_errors=True)
        summary = ""
        for line in (proc.stdout or "").splitlines():
            if "passed" in line or "failed" in line or "error" in line.lower():
                summary = line.strip()
        if proc.returncode != 0:
            failed.append(name)
            print("=== %s: FAIL rc=%d %s" % (name, proc.returncode, summary))
            for line in (proc.stdout or "").splitlines():
                # FAILED/ERROR summary lines plus the short-assert detail
                # lines pytest emits directly beneath them, so a failing
                # subprocess test shows its own diagnostic (e.g. the
                # launcher's stderr tail) without a verbose rerun.
                if (line.startswith("FAILED") or line.startswith("ERROR")
                        or line.lstrip().startswith(("E   ", "E  ", "E "))
                        or line.startswith(">")):
                    print("   %s" % line[:400])
        else:
            print("=== %s: PASS %s" % (name, summary))

print("IMPACT-RESULT: %s" % ("FAIL " + ",".join(failed) if failed else "ALL PASS"))
raise SystemExit(1 if failed else 0)
