#!/usr/bin/env python3
"""Fail when a former launcher definition is copied into multiple modules."""
from __future__ import annotations

import ast
import collections
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ARCHIVE = os.path.join(ROOT, "ARCHIVE", "fi_gateway.py")
PACKAGE = os.path.join(ROOT, "gateway")

# These are separate executable entrypoints with distinct argv/contracts,
# not duplicate implementations of the old gateway entrypoint.
INTENTIONAL_DISTINCT_ENTRYPOINTS = {"main": {
    "gateway/dashboard.py",
    "gateway/runtime/entrypoint.py",
}}


def _top_level_definitions(path: str) -> set[str]:
    with open(path, "r", encoding="utf-8") as source:
        tree = ast.parse(source.read(), filename=path)
    return {
        node.name for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef))
    }


def main() -> int:
    try:
        legacy_names = _top_level_definitions(ARCHIVE)
    except (OSError, SyntaxError) as exc:
        print("CHECK duplicate-authority: FAIL (cannot read archive: %s)" % exc)
        return 2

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
            for name in names & legacy_names:
                definitions[name].append(relative)

    missing = sorted(name for name in legacy_names if not definitions[name])
    duplicates = []
    for name, paths in sorted(definitions.items()):
        if len(paths) <= 1:
            continue
        if set(paths) == INTENTIONAL_DISTINCT_ENTRYPOINTS.get(name):
            continue
        duplicates.append((name, sorted(paths)))

    if parse_errors or missing or duplicates:
        print("CHECK duplicate-authority: FAIL")
        for item in parse_errors:
            print("  parse error: %s" % item)
        for name in missing:
            print("  missing former launcher definition: %s" % name)
        for name, paths in duplicates:
            print("  duplicate %s: %s" % (name, ", ".join(paths)))
        return 1

    print("CHECK duplicate-authority: PASS (%d former definitions, no copies)"
          % len(legacy_names))
    return 0


if __name__ == "__main__":
    sys.exit(main())
