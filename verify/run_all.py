#!/usr/bin/env python3
"""run_all — run every verify/check_*.py as an isolated subprocess.

Each check runs in its own interpreter so gateway class-attribute mutations,
environment pins and server state can never leak between checks. The runner
forwards each child's stdout, prints a per-check summary plus a total, and
exits 0 only when every check exited 0. Exit 1 if any check failed; exit 2 on
runner-level usage errors (missing/unreadable check files).
"""

import argparse
import concurrent.futures
import json
import os
import signal
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

#: Per-check wall-clock budget. A check that hangs is killed and reported FAIL.
CHECK_TIMEOUT_SECONDS = 240
DEFAULT_JOBS = 2
MAX_JOBS = 4


def discover_checks():
    checks = []
    for name in sorted(os.listdir(HERE)):
        if name.startswith("check_") and name.endswith(".py"):
            checks.append(os.path.join(HERE, name))
    return checks


def _run_check(path):
    name = os.path.basename(path)[: -len(".py")]
    started = time.monotonic()
    proc = subprocess.Popen(
        [sys.executable, path],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        cwd=REPO_ROOT,
        start_new_session=True,
    )
    timed_out = False
    try:
        output, _ = proc.communicate(timeout=CHECK_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            output, _ = proc.communicate(timeout=3)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            output, _ = proc.communicate()
    elapsed = time.monotonic() - started
    return {
        "name": name,
        "exit_code": 124 if timed_out else proc.returncode,
        "elapsed_seconds": elapsed,
        "timed_out": timed_out,
        "output": output.decode("utf-8", errors="replace"),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=DEFAULT_JOBS,
                        help="bounded concurrent standalone checks (1-4)")
    parser.add_argument("--json-report", help="write structured per-check evidence")
    args = parser.parse_args(argv)
    if not 1 <= args.jobs <= MAX_JOBS:
        parser.error("--jobs must be between 1 and %d" % MAX_JOBS)
    if not os.environ.get("PYTHONDONTWRITEBYTECODE"):
        os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    checks = discover_checks()
    if not checks:
        print("RUN_ALL: no check_*.py files found in %s" % HERE)
        return 2
    for path in checks:
        print("QUEUED %s" % os.path.basename(path)[:-3])
    started_all = time.monotonic()
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {pool.submit(_run_check, path): path for path in checks}
        for future in concurrent.futures.as_completed(futures):
            path = futures[future]
            try:
                results.append(future.result())
            except OSError as exc:
                results.append({
                    "name": os.path.basename(path)[:-3],
                    "exit_code": 2,
                    "elapsed_seconds": 0.0,
                    "timed_out": False,
                    "output": "runner error: %s: %s" % (type(exc).__name__, exc),
                })
    results.sort(key=lambda item: item["name"])
    total_elapsed = time.monotonic() - started_all
    for item in results:
        print("----- %s -----" % item["name"])
        output = item["output"]
        if item["timed_out"]:
            print("CHECK %s: FAIL (timeout after %ds; process group terminated)"
                  % (item["name"], CHECK_TIMEOUT_SECONDS))
        if output:
            sys.stdout.write(output)
            if not output.endswith("\n"):
                print()
    print()
    print("==== run_all summary ====")
    any_failed = False
    for item in results:
        code = item["exit_code"]
        verdict = "PASS" if code == 0 and not item["timed_out"] else "FAIL"
        if verdict != "PASS":
            any_failed = True
        print("  %-38s %-5s exit=%d (%.1fs)" % (
            item["name"], verdict, code, item["elapsed_seconds"]))
    total = len(results)
    passed = sum(1 for item in results
                 if item["exit_code"] == 0 and not item["timed_out"])
    print(
        "RUN_ALL: %d/%d checks passed (%d failed)"
        % (passed, total, total - passed)
    )
    print("RUN_ALL_WALL_SECONDS: %.3f (jobs=%d)" % (total_elapsed, args.jobs))
    if args.json_report:
        report_parent = os.path.dirname(os.path.abspath(args.json_report))
        os.makedirs(report_parent, exist_ok=True)
        report = {
            "schema_version": 1,
            "jobs": args.jobs,
            "wall_seconds": total_elapsed,
            "checks": [{key: value for key, value in item.items()
                        if key != "output"} for item in results],
            "passed": passed,
            "failed": total - passed,
        }
        with open(args.json_report, "w", encoding="utf-8") as stream:
            json.dump(report, stream, sort_keys=True, indent=2)
            stream.write("\n")
    return 0 if not any_failed else 1


if __name__ == "__main__":
    sys.exit(main())
