#!/usr/bin/env python3
"""Ratchet: the gateway's DEFERRED (function-level) imports may not grow.

A deferred import is a cycle being broken at run time: the module graph
has a cycle, and the import is moved inside the function that needs it.
It is a legitimate, narrow tool -- ``gateway/runtime/go_liability_journal.py``
uses it for exactly one reason -- but each one is a place where the
dependency direction is decided at the call site instead of at the
package boundary, and the direction is then invisible to a reader of the
imports.

This check is a RATCHET, not a cleanup: it records the current count and
fails when the count GROWS. A cycle that is broken properly (by moving a
name to the module that owns it, or by moving the code) REDUCES the
count and passes. A new cycle-broken import fails the check until the
owner is fixed.

The budget is deliberately generous: it is a growth alarm, not a style
rule.
"""
from __future__ import annotations

import ast
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE = os.path.join(ROOT, "gateway")

#: The maximum number of function-level imports the gateway package may
#: contain. Lower this when the count drops; never raise it to make a
#: check pass.
MAX_DEFERRED_IMPORTS = 672


def deferred_imports(tree: ast.AST) -> int:
    """Count each import statement in a function body once.

    Walking each function subtree independently double-counted imports in
    nested functions. Visit the module once and track function-body depth so
    the result is a count of statements, not the number of enclosing scopes.
    Defaults, decorators, and annotations are evaluated outside the function
    body and therefore are not deferred imports.
    """
    class FunctionBodyImports(ast.NodeVisitor):
        def __init__(self) -> None:
            self.count = 0
            self.function_depth = 0

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self._visit_function(node)

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self._visit_function(node)

        def _visit_function(self, node: ast.FunctionDef) -> None:
            # These expressions execute in the containing scope, not in the
            # function body.
            for expression in (*node.decorator_list, *node.args.defaults,
                               *node.args.kw_defaults):
                if expression is not None:
                    self.visit(expression)
            self.function_depth += 1
            for statement in node.body:
                self.visit(statement)
            self.function_depth -= 1

        def visit_Import(self, node: ast.Import) -> None:
            if self.function_depth:
                self.count += 1

        def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
            if self.function_depth:
                self.count += 1

    visitor = FunctionBodyImports()
    visitor.visit(tree)
    return visitor.count


def main() -> int:
    total = 0
    per_file = []
    parse_errors = []
    for base, dirs, files in os.walk(PACKAGE):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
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
            count = deferred_imports(tree)
            if count:
                per_file.append((relative, count))
                total += count

    if parse_errors:
        print("CHECK deferred-imports: FAIL")
        for item in parse_errors:
            print("  parse error: %s" % item)
        return 1

    if total > MAX_DEFERRED_IMPORTS:
        print("CHECK deferred-imports: FAIL")
        print("  %d deferred imports exceed the budget of %d."
              % (total, MAX_DEFERRED_IMPORTS))
        for relative, count in sorted(per_file, key=lambda item: -item[1])[:10]:
            print("    %s: %d" % (relative, count))
        print("  Break the cycle at its owner instead of deferring the")
        print("  import; every removed import raises the headroom.")
        return 1

    print("CHECK deferred-imports: PASS (%d deferred imports, budget %d)"
          % (total, MAX_DEFERRED_IMPORTS))
    return 0


if __name__ == "__main__":
    sys.exit(main())
