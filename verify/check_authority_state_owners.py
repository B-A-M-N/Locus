#!/usr/bin/env python3
"""Ratchet: the authority plane's module-level STATE has one owner.

The capacity-authority plane used to carry its client registry, its
override persistence and its wire contract in one module. A
module-level registry is a process-wide state owner: two modules
holding the same state is a second owner, and a new registry is a new
owner that nobody reviews.

This check pins the plane's remaining module-level state:

  A. every named registry is defined in exactly ONE module, and that
     module is its owner. A second definition is a second owner.
  B. the number of module-level mutable globals in the plane may not
     GROW. A new one is a new state owner; it must be removed, or the
     owner must be named here with its reason.
  C. the plane's module-level imports may not form a CYCLE. A cycle
     between two owners is a dependency neither of them can see: it
     is broken at run time with a deferred import ("a module-level
     import would close a cycle"), which hides the direction from
     every reader of the imports.

The budget is a ratchet: it may be lowered when the count drops, and
never raised to make a check pass.
"""
from __future__ import annotations

import ast
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

#: The modules that make up the capacity-authority plane.
PLANE = (
    "gateway/runtime/capacity_registry.py",
    "gateway/runtime/capacity_authority.py",
    "gateway/runtime/capacity_overrides.py",
    "gateway/runtime/go_capacity_client.py",
    "gateway/runtime/go_operator_client.py",
    "gateway/runtime/go_capacity_transport.py",
    "gateway/runtime/go_liability_state.py",
    "gateway/runtime/go_capacity_types.py",
    "gateway/runtime/go_protocol.py",
    "gateway/runtime/go_liability_journal.py",
    "gateway/runtime/go_capacity_authority.py",
    "gateway/runtime/operator_broker.py",
    "gateway/runtime/operator_control.py",
)

#: The named state owner -> the module that owns it.
OWNERS = {
    "_DOMAIN_CLIENTS": "gateway/runtime/capacity_registry.py",
    "_pinned_modes": "gateway/runtime/capacity_authority.py",
}

#: The maximum number of module-level mutable globals the plane may
#: hold. Lower it when the count drops.
MAX_MODULE_STATE = 2

#: The names that are exported for compatibility and must not be
#: redefined: a re-definition is a second owner.
_MUTABLE_CALLS = ("dict", "list", "set", "defaultdict", "OrderedDict",
                  "Counter", "WeakValueDictionary")


def module_state(tree: ast.AST) -> list:
    """The module-level mutable globals of one module."""
    names = []
    for node in getattr(tree, "body", []):
        targets = []
        value = None
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        for target in targets:
            if not isinstance(target, ast.Name):
                continue
            mutable = isinstance(value, (ast.Dict, ast.List, ast.Set,
                                         ast.DictComp, ast.ListComp,
                                         ast.SetComp))
            if not mutable and isinstance(value, ast.Call):
                func = value.func
                name = getattr(func, "id", None) or getattr(func, "attr", None)
                mutable = name in _MUTABLE_CALLS
            if mutable:
                names.append(target.id)
    return names


def module_imports(tree: ast.AST) -> set:
    """The modules this module imports at MODULE level.

    An import inside a FUNCTION is not a module-level dependency: it is
    the deliberate, visible break of a cycle (and the deferred-import
    ratchet counts it separately). A class body's imports DO run at
    import time, so they count.
    """
    names = set()

    def collect(node):
        if isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                names.add(node.module)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name)

    for node in getattr(tree, "body", []):
        collect(node)
        if isinstance(node, ast.ClassDef):
            for inner in node.body:
                collect(inner)
    return names


def import_cycles(graph: dict) -> list:
    """The cycles in the module-level import graph."""
    cycles = []
    state = {}

    def walk(node, path):
        state[node] = "open"
        for nxt in sorted(graph.get(node, ())):
            if state.get(nxt) == "open":
                cycles.append(path + [nxt])
            elif nxt not in state:
                walk(nxt, path + [nxt])
        state[node] = "closed"

    for node in sorted(graph):
        if node not in state:
            walk(node, [node])
    return cycles


def main() -> int:
    violations = []
    defined = {}
    total = 0
    graph = {}

    for relative in PLANE:
        path = os.path.join(ROOT, relative)
        if not os.path.exists(path):
            violations.append("%s: the plane's module is missing" % relative)
            continue
        try:
            with open(path, "r", encoding="utf-8") as source:
                tree = ast.parse(source.read(), filename=path)
        except (OSError, SyntaxError) as exc:
            violations.append("%s: %s" % (relative, exc))
            continue
        for name in module_state(tree):
            total += 1
            defined.setdefault(name, []).append(relative)
        # The module-level import graph of the plane, restricted to the
        # plane itself: a cycle between two owners is a dependency
        # neither can see.
        dotted = relative[:-3].replace("/", ".")
        edges = set()
        for imported in module_imports(tree):
            for other in PLANE:
                if imported == other[:-3].replace("/", "."):
                    edges.add(other)
        graph[relative] = edges

    for name, owners in sorted(defined.items()):
        if len(owners) > 1:
            violations.append(
                "%s is defined in %d modules (%s): a state owner is not "
                "shared" % (name, len(owners), ", ".join(sorted(owners))))
        expected = OWNERS.get(name)
        if expected is not None and owners[0] != expected:
            violations.append(
                "%s is owned by %s, not %s"
                % (name, owners[0], expected))

    for name, owner in sorted(OWNERS.items()):
        if name not in defined:
            violations.append(
                "%s is not defined in its owner %s: the owner moved and the "
                "check was not updated" % (name, owner))

    if total > MAX_MODULE_STATE:
        violations.append(
            "the plane holds %d module-level mutable globals, over the "
            "budget of %d: a new one is a new state owner"
            % (total, MAX_MODULE_STATE))

    for cycle in import_cycles(graph):
        violations.append(
            "the plane's module-level imports form a cycle: %s. A cycle "
            "between owners is broken at run time with a deferred import, "
            "which hides the direction from every reader of the imports."
            % " -> ".join(cycle))

    if violations:
        print("CHECK authority-state-owners: FAIL")
        for item in violations:
            print("  %s" % item)
        return 1

    print("CHECK authority-state-owners: PASS (%d module-level state "
          "owners, budget %d)" % (total, MAX_MODULE_STATE))
    return 0


if __name__ == "__main__":
    sys.exit(main())
