#!/usr/bin/env python3
"""Check that the adapter binding has exactly one owner.

``gateway/router/AGENTS.md`` states that the executable adapter is
resolved once per request by
``gateway/router/adapter_selection.py::select_adapter_for_target``, and
that "neither may reconstruct the provider/environment order on its own,
because those mappings can drift between validation and dispatch".

Two rules are checked here:

  A. the routing package does not import the provider package. A
     provider's request-shape semantics belong to its adapter, and the
     router asks the BOUND adapter; a provider NAME never decides.
  B. no module outside ``gateway/providers/`` resolves an adapter
     through the process-global provider registry. A global adapter is
     not the deployment's binding: using it lets a path execute against
     a provider the active generation never bound, and lets the
     operator's view report capabilities the executor would not use.
"""
from __future__ import annotations

import ast
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE = os.path.join(ROOT, "gateway")
ROUTER = os.path.join(PACKAGE, "router")
PROVIDERS = os.path.join(PACKAGE, "providers")


def _imports_providers(tree: ast.AST) -> bool:
    """Whether the module imports ``gateway.providers`` (directly)."""
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.module == "gateway.providers":
                return True
            if node.module and node.module.startswith("gateway.providers."):
                return True
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "gateway.providers" or alias.name.startswith(
                        "gateway.providers."):
                    return True
    return False


def _uses_global_registry(tree: ast.AST) -> bool:
    """Whether the module resolves an adapter through the global registry."""
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.module == "gateway.providers" and any(
                    alias.name == "get" for alias in node.names):
                return True
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name != "gateway.providers":
                    continue
                bound = alias.asname or "gateway"
                for call in ast.walk(tree):
                    if not isinstance(call, ast.Call):
                        continue
                    func = call.func
                    if (isinstance(func, ast.Attribute)
                            and func.attr == "get"
                            and isinstance(func.value, ast.Name)
                            and func.value.id == bound):
                        return True
    return False


def _reads_the_binding_map(tree: ast.AST) -> bool:
    """Whether the module reads the generation's provider binding itself.

    ``getattr(generation, "provider_adapters")`` outside the selector is
    the reconstruction the router contract forbids: the binding map is
    the selector's input, and reading it anywhere else is how a path
    ends up with a different adapter than dispatch would use.
    """
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (isinstance(func, ast.Name) and func.id == "getattr"):
            continue
        if len(node.args) >= 2 and isinstance(node.args[1], ast.Constant):
            if node.args[1].value == "provider_adapters":
                return True
    return False


def main() -> int:
    router_violations: list[str] = []
    registry_violations: list[str] = []
    binding_violations: list[str] = []
    parse_errors: list[str] = []

    for base, dirs, files in os.walk(PACKAGE):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        base_abs = os.path.abspath(base)
        in_providers = base_abs == PROVIDERS or base_abs.startswith(
            PROVIDERS + os.sep)
        in_router = base_abs == ROUTER or base_abs.startswith(ROUTER + os.sep)
        for filename in sorted(files):
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            if in_providers:
                continue
            try:
                with open(path, "r", encoding="utf-8") as source:
                    tree = ast.parse(source.read(), filename=path)
            except (OSError, SyntaxError) as exc:
                parse_errors.append("%s: %s" % (relative, exc))
                continue
            if in_router and _imports_providers(tree):
                router_violations.append(relative)
            if _uses_global_registry(tree):
                registry_violations.append(relative)
            if (not in_router
                    and relative != "gateway/router/adapter_selection.py"
                    and _reads_the_binding_map(tree)):
                binding_violations.append(relative)

    if parse_errors or router_violations or registry_violations or binding_violations:
        print("CHECK adapter-binding-owner: FAIL")
        for item in parse_errors:
            print("  parse error: %s" % item)
        for item in router_violations:
            print("  the routing package imports the provider package: %s"
                  % item)
        for item in registry_violations:
            print("  an adapter is resolved through the global registry: %s"
                  % item)
        for item in binding_violations:
            print("  the generation's provider binding is read outside the "
                  "selector: %s" % item)
        return 1

    print("CHECK adapter-binding-owner: PASS "
          "(one adapter owner: the shared selector)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
