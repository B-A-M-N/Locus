#!/usr/bin/env python3
"""run_all — run every verify/check_*.py as an isolated subprocess.

Each check runs in its own interpreter so gateway class-attribute mutations,
environment pins and server state can never leak between checks. The runner
forwards each child's stdout, prints a per-check summary plus a total, and
exits 0 only when every check exited 0. Exit 1 if any check failed; exit 2 on
runner-level usage errors (missing/unreadable check files).
"""

import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

#: Per-check wall-clock budget. A check that hangs is killed and reported FAIL.
CHECK_TIMEOUT_SECONDS = 240


def discover_checks():
    checks = []
    for name in sorted(os.listdir(HERE)):
        if name.startswith("check_") and name.endswith(".py"):
            checks.append(os.path.join(HERE, name))
    return checks


def main():
    if not os.environ.get("PYTHONDONTWRITEBYTECODE"):
        os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    checks = discover_checks()
    if not checks:
        print("RUN_ALL: no check_*.py files found in %s" % HERE)
        return 2
    results = []  # (name, exit_code, elapsed)
    for path in checks:
        name = os.path.basename(path)[: -len(".py")]
        started = time.monotonic()
        sys.stdout.write("----- %s -----\n" % name)
        sys.stdout.flush()
        try:
            proc = subprocess.run(
                [sys.executable, path],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=CHECK_TIMEOUT_SECONDS,
                cwd=REPO_ROOT,
            )
            elapsed = time.monotonic() - started
            output = proc.stdout.decode("utf-8", errors="replace")
            sys.stdout.write(output)
            if not output.endswith("\n"):
                sys.stdout.write("\n")
            results.append((name, proc.returncode, elapsed))
        except subprocess.TimeoutExpired:
            elapsed = time.monotonic() - started
            sys.stdout.write(
                "CHECK %s: FAIL (timeout after %ds)\n"
                % (name, CHECK_TIMEOUT_SECONDS)
            )
            results.append((name, 1, elapsed))
        except OSError as exc:
            elapsed = time.monotonic() - started
            sys.stdout.write(
                "CHECK %s: FAIL (runner error: %s: %s)\n"
                % (name, type(exc).__name__, exc)
            )
            results.append((name, 2, elapsed))
    print()
    print("==== run_all summary ====")
    any_failed = False
    for name, code, elapsed in results:
        verdict = "PASS" if code == 0 else "FAIL"
        if code != 0:
            any_failed = True
        print("  %-38s %-5s exit=%d (%.1fs)" % (name, verdict, code, elapsed))
    total = len(results)
    passed = sum(1 for _n, code, _e in results if code == 0)
    print(
        "RUN_ALL: %d/%d checks passed (%d failed)"
        % (passed, total, total - passed)
    )
    return 0 if not any_failed else 1


if __name__ == "__main__":
    sys.exit(main())
