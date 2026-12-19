#!/usr/bin/env python3
"""Check the package dependency direction.

The gateway's packages have a direction: the request path depends on the
adapters, the routing and the credentials; the credentials depend on the
security package's leaf utilities; the control plane and the runtime do
not depend on the dashboard. A dependency that runs the other way is how
a cycle appears, and a cycle is how an import inside a function
appears.

Three rules are checked here:

  A. the control plane does not import the dashboard. The operator CLI
     manages the same administrator account the dashboard logs in with,
     and both use ``gateway/control/admin_accounts.py`` for it.
  B. the runtime does not import the dashboard, except at the composition
     root (``gateway/runtime/entrypoint.py``), which is where the
     process wires the operator surfaces together.
  C. the credentials package does not import the security package at run
     time. The security package verifies credentials; the reverse edge
     closes a cycle. ``gateway.security.secrets`` and
     ``gateway.security.private_files`` are stdlib-only leaf utilities
     (no gateway imports) and stay allowed.
"""
from __future__ import annotations

import ast
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE = os.path.join(ROOT, "gateway")

#: package directory -> (forbidden import prefixes, allowed exceptions)
FORBIDDEN = {
    "control": (("gateway.dashboard",), ()),
    "runtime": (("gateway.dashboard",), ()),
    # The observability package reports; it does not reach into the
    # runtime. The runtime hands it the readers it needs.
    "observability": (("gateway.runtime",), ()),
    # The batch package may use the capacity-authority seam (the
    # interface and its data types) and the pinned-generation type it
    # validates an executor authority against; it may not reach into a
    # coordinator mixin for them.
    "batch": (("gateway.runtime",),
              ("gateway.runtime.capacity_authority",
               "gateway.runtime.context")),
}

#: The composition root wires the operator surfaces together; it is
#: allowed to name the dashboard.
ALLOWED = {
    os.path.join("gateway", "runtime", "entrypoint.py"),
}

#: Leaf utilities that carry no gateway dependency of their own.
ALLOWED_SECURITY_MODULES = {
    "gateway.security.secrets",
    "gateway.security.private_files",
}


def _imported_modules(tree: ast.AST) -> list[str]:
    """The modules imported at RUN time.

    Imports inside an ``if TYPE_CHECKING:`` block are annotations, not
    dependencies: they never execute, so they cannot close a cycle.
    """
    typing_only: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.If) and "TYPE_CHECKING" in ast.dump(node.test):
            for child in ast.walk(node):
                typing_only.add(id(child))
    modules: list[str] = []
    for node in ast.walk(tree):
        if id(node) in typing_only:
            continue
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:  # a relative import stays inside the package
                continue
            if node.module:
                modules.append(node.module)
    return modules


def _matches(module: str, prefix: str) -> bool:
    """Whether the module is the named package or one of its modules.

    ``gateway.dashboard`` covers ``gateway.dashboard_auth`` as well: the
    dashboard is one surface, whatever module of it is imported.
    """
    return (module == prefix
            or module.startswith(prefix + ".")
            or module.startswith(prefix + "_"))


def main() -> int:
    violations: list[str] = []
    parse_errors: list[str] = []

    for base, dirs, files in os.walk(PACKAGE):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        relative_dir = os.path.relpath(base, ROOT).replace(os.sep, "/")
        for filename in sorted(files):
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            try:
                with open(path, "r", encoding="utf-8") as source:
                    tree = ast.parse(source.read(), filename=path)
            except (OSError, SyntaxError) as exc:
                parse_errors.append("%s: %s" % (relative, exc))
                continue

            for module in _imported_modules(tree):
                if module in ALLOWED_SECURITY_MODULES:
                    continue
                if relative_dir.startswith("gateway/credentials"):
                    if _matches(module, "gateway.security"):
                        violations.append(
                            "%s imports %s at run time" % (relative, module))
                    continue
                for package, (prefixes, exceptions) in FORBIDDEN.items():
                    if not relative_dir.startswith("gateway/" + package):
                        continue
                    if relative in ALLOWED:
                        continue
                    for prefix in prefixes:
                        if not _matches(module, prefix):
                            continue
                        if any(_matches(module, allowed)
                               for allowed in exceptions):
                            continue
                        violations.append(
                            "%s imports %s" % (relative, module))

    if parse_errors or violations:
        print("CHECK import-direction: FAIL")
        for item in parse_errors:
            print("  parse error: %s" % item)
        for item in violations:
            print("  %s" % item)
        return 1

    print("CHECK import-direction: PASS (packages depend downwards)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
