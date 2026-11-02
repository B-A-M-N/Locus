#!/usr/bin/env python3
"""Check that every gateway setting is documented for the operator.

A setting that the gateway reads but that no operator-facing document
mentions is a real discovery gap: the operator cannot know it exists.
This check is read-only -- it makes no network call, reads no credential,
and writes nothing.

Tooling settings (read only by this repository's own harnesses under
``ops/``, ``verify/`` and ``benchmarks/``) are reported as informational
and do not fail the check.
"""
from __future__ import annotations

import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKER = os.path.join(ROOT, "ops", "verify_documentation.py")


def _load_checker():
    spec = importlib.util.spec_from_file_location(
        "verify_documentation", CHECKER)
    if spec is None or spec.loader is None:
        raise ImportError("cannot load %s" % CHECKER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main() -> int:
    checker = _load_checker()
    undocumented_gateway, undocumented_tooling = checker.analyze()

    if undocumented_gateway:
        print("CHECK configuration-documentation: FAIL")
        for name, readers in undocumented_gateway.items():
            print("  undocumented gateway setting: %s (%s)"
                  % (name, ", ".join(readers)))
        return 1

    print("CHECK configuration-documentation: PASS "
          "(no undocumented gateway settings; %d tooling-only setting(s) "
          "informational)" % len(undocumented_tooling))
    return 0


if __name__ == "__main__":
    sys.exit(main())
