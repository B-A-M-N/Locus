#!/usr/bin/env python3
"""Check that the ownership documents still cover the authority plane.

``docs/ARCHITECTURE.md`` and ``docs/runtime-ownership.md`` describe the
components and the state owners of the gateway. The capacity authority
plane (the Go sidecar, the worker and operator clients, the broker, the
liability journal, the shadow mirror) is a second implementation of the
same admission contract, so it belongs in both documents: an operator
reading the architecture must be able to see that a second authority
exists, and an owner changing one of these components must be able to
find which state it owns.

Every component listed below must be named in both documents. Adding a
component to the gateway without recording its owner fails here.
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ARCHITECTURE = os.path.join(ROOT, "docs", "architecture", "ARCHITECTURE.md")
OWNERSHIP = os.path.join(ROOT, "docs", "architecture", "runtime-ownership.md")

#: (component, the file that owns it). Each must appear in both
#: documents.
REQUIRED_COMPONENTS = (
    ("the capacity authority seam", "gateway/runtime/capacity_authority.py"),
    ("the Go authority client", "gateway/runtime/go_capacity_client.py"),
    ("the Go operator client", "gateway/runtime/go_operator_client.py"),
    ("the authority client registry", "gateway/runtime/capacity_registry.py"),
    ("the operator override store", "gateway/runtime/capacity_overrides.py"),
    ("the wire protocol owner", "gateway/runtime/go_protocol.py"),
    ("the wire protocol manifest", "concurrency/protocol_manifest.json"),
    ("the Go sidecar", "concurrency/"),
    ("the operator broker", "gateway/runtime/operator_broker.py"),
    ("the liability journal", "gateway/runtime/go_liability_journal.py"),
    ("the shadow mirror", "gateway/runtime/concurrency_mirror.py"),
    ("the shutdown sequence", "gateway/runtime/lifecycle_shutdown.py"),
    ("the administrator account", "gateway/control/admin_accounts.py"),
)


def _read(path: str) -> str:
    with open(path, "r", encoding="utf-8") as handle:
        return handle.read()


def main() -> int:
    missing: list[str] = []
    for label, path in (("docs/ARCHITECTURE.md", ARCHITECTURE),
                        ("docs/runtime-ownership.md", OWNERSHIP)):
        try:
            text = _read(path)
        except OSError as exc:
            print("CHECK ownership-map-complete: FAIL")
            print("  cannot read %s: %s" % (path, exc))
            return 1
        for component, owner in REQUIRED_COMPONENTS:
            if owner not in text:
                missing.append("%s does not record %s (%s)"
                               % (label, component, owner))

    if missing:
        print("CHECK ownership-map-complete: FAIL")
        for item in missing:
            print("  %s" % item)
        return 1

    print("CHECK ownership-map-complete: PASS (%d components documented)"
          % len(REQUIRED_COMPONENTS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
