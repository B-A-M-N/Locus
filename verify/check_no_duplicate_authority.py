#!/usr/bin/env python3
"""Check that named gateway policies have one source owner.

This inventory is deliberately maintained in Locus source and does not read
the archived monolith. The archive is historical material, not a policy
oracle for the decomposed runtime.
"""
from __future__ import annotations

import ast
import collections
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE = os.path.join(ROOT, "gateway")

AUTHORITATIVE_SYMBOLS = {
    "normalize_gateway_environment": "gateway/environment.py",
    "evaluate_retry_policy": "gateway/lifecycle_retry_policy.py",
    "validate_gateway_config": "gateway/config_validation.py",
    "resolve_route": "gateway/config_routes.py",
    "resolve_upstream_credential": "gateway/credentials/credential_environment.py",
    "validate_credential_isolation": "gateway/credentials/credential_isolation.py",
    "shutdown_runtime": "gateway/runtime/lifecycle_shutdown.py",
    # The authority plane's split: each role and each state owner has
    # exactly one defining module. The compatibility shim
    # (go_capacity_authority.py) re-exports them and defines nothing.
    "GoCapacityAuthority": "gateway/runtime/go_capacity_client.py",
    "GoOperatorAuthority": "gateway/runtime/go_operator_client.py",
    "AuthorityConnection": "gateway/runtime/go_capacity_transport.py",
    "CapacityTransport": "gateway/runtime/go_capacity_transport.py",
    "LiabilityStore": "gateway/runtime/go_liability_state.py",
    "GoTicket": "gateway/runtime/go_capacity_types.py",
    "shared_go_authority": "gateway/runtime/capacity_registry.py",
    "shared_go_operator_authority": "gateway/runtime/capacity_registry.py",
    "persist_operator_overrides": "gateway/runtime/capacity_overrides.py",
    "load_operator_overrides": "gateway/runtime/capacity_overrides.py",
}

def _top_level_definitions(path: str) -> set[str]:
    with open(path, "r", encoding="utf-8") as source:
        tree = ast.parse(source.read(), filename=path)
    return {
        node.name for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef))
    }


def main() -> int:
    definitions: dict[str, list[str]] = collections.defaultdict(list)
    parse_errors = []
    for base, _dirs, files in os.walk(PACKAGE):
        for filename in files:
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            try:
                names = _top_level_definitions(path)
            except (OSError, SyntaxError) as exc:
                parse_errors.append("%s: %s" % (relative, exc))
                continue
            for name in names & AUTHORITATIVE_SYMBOLS.keys():
                definitions[name].append(relative)

    missing = sorted(name for name in AUTHORITATIVE_SYMBOLS
                     if AUTHORITATIVE_SYMBOLS[name] not in definitions[name])
    duplicates = [(name, sorted(paths)) for name, paths in sorted(definitions.items())
                  if len(paths) > 1]

    if parse_errors or missing or duplicates:
        print("CHECK duplicate-authority: FAIL")
        for item in parse_errors:
            print("  parse error: %s" % item)
        for name in missing:
            print("  missing former launcher definition: %s" % name)
        for name, paths in duplicates:
            print("  duplicate %s: %s" % (name, ", ".join(paths)))
        return 1

    print("CHECK duplicate-authority: PASS (%d named policy owners, no copies)"
          % len(AUTHORITATIVE_SYMBOLS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
