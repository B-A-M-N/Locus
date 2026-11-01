#!/usr/bin/env python3
"""Small test-impact manifest for Locus refactoring work.

This maps responsibility changes to existing focused tests. It is a selection
aid, not a test runner or a claim that a listed test passed.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]

GROUPS = {
    "coordinator": {
        "gate": "B + focused high-risk verification",
        "focus": "attempt dispatch, replay prevention, retry, and settlement",
        "tests": (
            "test_gateway_runtime_coordinator_execute.py",
            "test_gateway_runtime_execute_live.py",
            "test_gateway_runtime_coordinator_guard.py",
        ),
    },
    "http_delivery": {
        "gate": "B + focused high-risk verification",
        "focus": "stream transport, response delivery, and SSE semantics",
        "tests": (
            "test_gateway_runtime_streaming.py",
            "test_sse_unification.py",
            "test_gateway_runtime_coordinator_execute.py",
        ),
    },
    "precommit": {
        "gate": "B + focused high-risk verification",
        "focus": "precommit races, commitment, and accounting outcomes",
        "tests": (
            "test_precommit_gate_race.py",
            "test_precommit_accounting.py",
            "test_precommit_failclosed.py",
            "test_precommit_semantic_stream.py",
        ),
    },
    "handler_scope": {
        "gate": "B + focused high-risk verification",
        "focus": "persistent request isolation, identity, and authorization",
        "tests": (
            "test_gateway_handler_request_scope.py",
            "test_security_integration.py",
        ),
    },
    "admission": {
        "gate": "B + focused high-risk verification",
        "focus": "hierarchical counters, fairness, deadlines, and rollback",
        "tests": (
            "test_gateway_admission_hierarchy.py",
            "test_queue_fairness.py",
            "test_gateway_admission_deadlines.py",
        ),
    },
    "publication": {
        "gate": "B + focused high-risk verification",
        "focus": "atomic generation install, serialized registry effects, and durable-health readiness",
        "tests": (
            "test_gateway_runtime_composition.py",
            "test_gateway_runtime_reload.py",
            "test_credential_health_persistence.py",
        ),
    },
    "transport_security": {
        "gate": "B + focused high-risk verification",
        "focus": "generation-pinned outbound policy, fail-closed pinning, and connection reuse isolation",
        "tests": (
            "test_gateway_runtime_coordinator_execute.py",
            "test_gateway_transport_security.py",
            "test_gateway_transport_keepalive.py",
        ),
    },
    "dashboard_telemetry": {
        "gate": "B — dashboard read model, cache evidence, and browser boundary",
        "focus": "bounded history indexing, provider-correct cache metrics, dashboard data endpoints, and settings origin checks",
        "tests": (
            "test_dashboard_telemetry.py",
            "test_cache_states.py",
            "test_cache_states_http.py",
            "test_gateway_observability.py",
            "test_gateway_dashboard.py",
            "test_locus_gateway_integration.py",
            "test_gateway_packaging.py",
        ),
        "commands": (
            "python3 -m compileall -q gateway fi_gateway.py",
            "node --check gateway/dashboard.js",
            "git diff --check",
        ),
    },
    "imports": {
        "gate": "A — fast",
        "focus": "syntax, import integrity, duplicate policy authorities",
        "commands": (
            "python3 -m compileall -q gateway fi_gateway.py",
            "git diff --check",
            "python3 verify/check_no_duplicate_authority.py",
        ),
    },
    "packaging": {
        "gate": "C — when installed paths or release behavior change",
        "focus": "declared dependencies, wheel contents, installed imports",
        "tests": ("test_gateway_packaging.py",),
        "commands": (
            "python3 -m pip wheel . --no-deps --no-build-isolation -w /tmp/locus-wheels",
            "python3 -m venv .venv-smoke",
            ".venv-smoke/bin/pip install --force-reinstall /tmp/locus-wheels/locus_gateway-1.0.0-py3-none-any.whl",
            ".venv-smoke/bin/python ops/smoke_installed.py --wheel /tmp/locus-wheels/locus_gateway-1.0.0-py3-none-any.whl",
        ),
    },
    "full": {
        "gate": "C — completed refactoring wave / pre-merge / pre-deployment",
        "focus": "repository regression, acceptance contracts, and diff integrity",
        "commands": (
            "python3 -m pytest -q",
            "python3 verify/run_all.py",
            "git diff --check",
        ),
    },
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", nargs="?", choices=sorted(GROUPS))
    parser.add_argument("--list", action="store_true", help="list impact groups")
    parser.add_argument("--check", action="store_true", help="verify listed test paths exist")
    args = parser.parse_args(argv)

    if args.check and args.group is None:
        missing = [
            f"{name}: {path}"
            for name, item in GROUPS.items()
            for path in item.get("tests", ())
            if not (ROOT / path).is_file()
        ]
        if missing:
            for path in missing:
                print(f"missing: {path}", file=sys.stderr)
            return 1
        total = sum(len(item.get("tests", ())) for item in GROUPS.values())
        print(f"all {total} manifest test references exist")
        return 0

    if args.list or args.group is None:
        for name, item in GROUPS.items():
            print(f"{name}\t{item['gate']}\t{item['focus']}")
        if args.group is None and not args.list:
            return 0
        if args.group is None:
            return 0

    name = args.group
    item = GROUPS[name]
    missing = [path for path in item.get("tests", ()) if not (ROOT / path).is_file()]
    if args.check:
        if missing:
            for path in missing:
                print(f"missing: {path}", file=sys.stderr)
            return 1
        print(f"{name}: all {len(item.get('tests', ()))} test paths exist")
        return 0

    print(f"# {name} — {item['gate']}: {item['focus']}")
    if missing:
        for path in missing:
            print(f"# MISSING TEST: {path}", file=sys.stderr)
        return 1
    tests = item.get("tests", ())
    if tests:
        print("python3 -m pytest -q " + " ".join(tests))
    for command in item.get("commands", ()):
        print(command)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
