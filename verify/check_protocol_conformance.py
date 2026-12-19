#!/usr/bin/env python3
"""Check that the Go capacity wire protocol has ONE description.

The wire contract between the gateway and the Go capacity authority used
to be written down three times: in ``concurrency/protocol.go`` (the
sidecar), in ``gateway/runtime/go_capacity_authority.py`` (the client),
and in ``gateway/runtime/concurrency_mirror.py`` (the shadow client) --
plus a copy in the tests. Two copies of a protocol name are two
contracts: an operation renamed on one side only fails at run time, in a
deployment, against a live authority.

The contract now lives in ``concurrency/protocol_manifest.json``. The Go
side asserts itself against it (``concurrency/protocol_manifest_test.go``);
this check asserts the Python owner (``gateway/runtime/go_protocol.py``)
against the same file, and that no other production module re-declares a
wire operation name.
"""
from __future__ import annotations

import ast
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE = os.path.join(ROOT, "gateway")
MANIFEST = os.path.join(ROOT, "concurrency", "protocol_manifest.json")
OWNER = os.path.join("gateway", "runtime", "go_protocol.py")

#: The owner's classification sets that classify WIRE error codes. The
#: owner's other sets classify operation names or the client's own
#: transport faults, which are not wire codes and are not the subject of
#: the manifest.
ERROR_CLASSIFICATION_SETS = (
    "GONE_SETTLED_CODES",
    "GONE_CANCEL_CODES",
    "_GONE_OBSERVE_CODES",
    "_OBSERVE_UNKNOWN_CODES",
)


def _load_manifest() -> dict:
    with open(MANIFEST, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _owner_values() -> dict:
    """The owner's exported constants, by name.

    Every UPPERCASE name is returned, including the private
    classification sets: those sets name wire codes too, so they are
    part of the contract this check asserts.
    """
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "locus_go_protocol", os.path.join(ROOT, OWNER))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return {
        name: getattr(module, name)
        for name in dir(module)
        if name.isupper()
    }


def _redeclared_operations(manifest: dict) -> list[str]:
    """Production modules that assign a wire operation name themselves."""
    wire_names = set(manifest["ops"].values())
    violations: list[str] = []
    for base, dirs, files in os.walk(PACKAGE):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for filename in sorted(files):
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            if relative == OWNER:
                continue
            try:
                with open(path, "r", encoding="utf-8") as source:
                    tree = ast.parse(source.read(), filename=path)
            except (OSError, SyntaxError) as exc:
                violations.append("%s: cannot be read (%s)" % (relative, exc))
                continue
            for node in ast.walk(tree):
                targets = []
                value = None
                if isinstance(node, ast.Assign):
                    targets = node.targets
                    value = node.value
                elif isinstance(node, ast.AnnAssign) and node.value is not None:
                    targets = [node.target]
                    value = node.value
                if value is None or not isinstance(value, ast.Constant):
                    continue
                if not isinstance(value.value, str):
                    continue
                if value.value not in wire_names:
                    continue
                for target in targets:
                    if isinstance(target, ast.Name):
                        violations.append("%s: %s = %r" % (
                            relative, target.id, value.value))
    return violations


def _collection_strings(node: ast.AST) -> list:
    """The string elements of a literal collection, or [] when it is not one.

    A tuple/list/set literal, or a ``frozenset({...})`` call, holding
    only string constants.
    """
    if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
        elements = node.elts
    elif (isinstance(node, ast.Call)
          and getattr(getattr(node, "func", None), "id", None) == "frozenset"
          and node.args
          and isinstance(node.args[0], (ast.Tuple, ast.List, ast.Set))):
        elements = node.args[0].elts
    else:
        return []
    values = []
    for element in elements:
        if not (isinstance(element, ast.Constant)
                and isinstance(element.value, str)):
            return []
        values.append(element.value)
    return values


def _redeclared_vocabularies(manifest: dict) -> list[str]:
    """Production modules that re-declare a wire vocabulary of their own.

    A vocabulary is a CONTRACT. Two descriptions of the release-outcome
    set, or of the "already settled" rejection set, are two contracts:
    they can drift apart silently, and the two subsystems that consult
    them then answer the same question differently. Only the owner may
    declare one.
    """
    outcome_values = set(manifest["vocabularies"]["outcomes"].values())
    gone_declared = {"NOT_FOUND", "ALREADY_RELEASED"}
    violations: list[str] = []
    for base, dirs, files in os.walk(PACKAGE):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for filename in sorted(files):
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            if relative == OWNER:
                continue
            try:
                with open(path, "r", encoding="utf-8") as source:
                    tree = ast.parse(source.read(), filename=path)
            except (OSError, SyntaxError) as exc:
                violations.append("%s: cannot be read (%s)" % (relative, exc))
                continue
            for node in ast.walk(tree):
                # The vocabulary may be re-declared as an assignment OR
                # written inline at the point of use; both are a second
                # description of the contract.
                values = _collection_strings(node)
                if not values:
                    continue
                label = "a literal"
                if isinstance(node, (ast.Assign, ast.AnnAssign)):
                    targets = [target.id
                               for target in getattr(node, "targets", [])
                               if isinstance(target, ast.Name)]
                    if targets:
                        label = targets[0]
                if set(values) == outcome_values:
                    violations.append(
                        "%s:%d %s re-declares the release-outcome vocabulary"
                        % (relative, node.lineno, label))
                elif gone_declared.issubset(set(values)):
                    violations.append(
                        "%s:%d %s re-declares the already-settled vocabulary"
                        % (relative, node.lineno, label))
    return violations


def _retyped_wire_codes(manifest: dict) -> list[str]:
    """Wire-aware modules that spell a wire code themselves.

    A module that already depends on the wire owner must use the
    owner's constant. Re-typing the code works until someone fixes a
    typo in one copy: the comparison then silently never matches, and
    a stale-generation rejection stops triggering the heal path it is
    supposed to trigger. A module that does NOT depend on the owner
    (an HTTP error code that merely reads the same) is left alone.
    """
    codes = set(manifest["vocabularies"]["error_codes"].values())
    violations: list[str] = []
    for base, dirs, files in os.walk(PACKAGE):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for filename in sorted(files):
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            if relative == OWNER:
                continue
            try:
                with open(path, "r", encoding="utf-8") as source:
                    text = source.read()
                    tree = ast.parse(text, filename=path)
            except (OSError, SyntaxError) as exc:
                violations.append("%s: cannot be read (%s)" % (relative, exc))
                continue
            if "go_protocol" not in text:
                continue
            for node in ast.walk(tree):
                if not (isinstance(node, ast.Constant)
                        and isinstance(node.value, str)
                        and node.value in codes):
                    continue
                violations.append(
                    "%s:%d re-types the wire code %r; use the owner's "
                    "constant" % (relative, node.lineno, node.value))
    return violations


def main() -> int:
    try:
        manifest = _load_manifest()
    except (OSError, ValueError) as exc:
        print("CHECK protocol-conformance: FAIL")
        print("  cannot read %s: %s" % (MANIFEST, exc))
        return 1

    try:
        owner = _owner_values()
    except Exception as exc:  # noqa: BLE001 - reported, not raised
        print("CHECK protocol-conformance: FAIL")
        print("  cannot import %s: %s" % (OWNER, exc))
        return 1

    failures: list[str] = []

    if owner.get("PROTOCOL_VERSION") != manifest["protocol_version"]:
        failures.append("PROTOCOL_VERSION %r != manifest %r" % (
            owner.get("PROTOCOL_VERSION"), manifest["protocol_version"]))
    supported = tuple(owner.get("SUPPORTED_PROTOCOL_VERSIONS", ()))
    if list(supported) != list(manifest["supported_versions"]):
        failures.append("SUPPORTED_PROTOCOL_VERSIONS %r != manifest %r" % (
            supported, manifest["supported_versions"]))
    if owner.get("MAX_FRAME_BYTES") != manifest["max_frame_bytes"]:
        failures.append("MAX_FRAME_BYTES %r != manifest %r" % (
            owner.get("MAX_FRAME_BYTES"), manifest["max_frame_bytes"]))

    manifest_ops = set(manifest["ops"].values())
    owner_ops = set(owner.get("OPERATIONS", ()))
    if owner_ops != manifest_ops:
        failures.append("operations differ: only in the owner: %s; "
                        "only in the manifest: %s" % (
                            sorted(owner_ops - manifest_ops),
                            sorted(manifest_ops - owner_ops)))

    manifest_statuses = set(manifest["op_statuses"].values())
    owner_statuses = set(owner.get("OP_STATUSES", ()))
    if owner_statuses != manifest_statuses:
        failures.append("operation statuses differ: %s vs %s" % (
            sorted(owner_statuses), sorted(manifest_statuses)))

    manifest_errors = set(manifest["vocabularies"]["error_codes"].values())
    owner_errors = set(owner.get("ERROR_CODES", ()))
    if owner_errors != manifest_errors:
        failures.append("error codes differ: only in the owner: %s; "
                        "only in the manifest: %s" % (
                            sorted(owner_errors - manifest_errors),
                            sorted(manifest_errors - owner_errors)))

    manifest_tickets = list(manifest["vocabularies"]["ticket_states"])
    owner_tickets = list(owner.get("TICKET_STATUSES", ()))
    if owner_tickets != manifest_tickets:
        failures.append("ticket statuses differ: %s vs %s" % (
            owner_tickets, manifest_tickets))

    manifest_grants = set(manifest["vocabularies"]["grant_verdicts"].values())
    owner_grant = owner.get("GRANT_UNAVAILABLE")
    if owner_grant not in manifest_grants:
        failures.append("grant verdict %r is not in the manifest" % owner_grant)

    manifest_outcomes = set(manifest["vocabularies"]["outcomes"].values())
    owner_outcomes = set(owner.get("OUTCOMES", ()))
    if owner_outcomes != manifest_outcomes:
        failures.append("release outcomes differ: only in the owner: %s; "
                        "only in the manifest: %s" % (
                            sorted(owner_outcomes - manifest_outcomes),
                            sorted(manifest_outcomes - owner_outcomes)))

    # Every vocabulary the owner declares must be the manifest's. The
    # Go side asserts itself against the manifest for all of them
    # (concurrency/protocol_manifest_test.go); this is the Python side
    # of the same contract.
    for name, manifest_key in (
            ("TICKET_STATES", "ticket_states"),
            ("DECISIONS", "decisions"),
            ("GRANT_VERDICTS", "grant_verdicts")):
        declared = manifest["vocabularies"][manifest_key]
        expected = set(declared.values()) if isinstance(declared, dict) \
            else set(declared)
        actual = set(owner.get(name, ()))
        if actual != expected:
            failures.append(
                "%s differ: only in the owner: %s; only in the manifest: %s"
                % (name, sorted(actual - expected), sorted(expected - actual)))

    # Every code the owner classifies must be a code the sidecar can
    # actually send, or an explicitly reserved one. An undeclared name
    # in a classification set is a claim about the wire that the
    # manifest does not support.
    reserved = set(owner.get("RESERVED_ERROR_CODES", ()))
    classified = set()
    for name in ERROR_CLASSIFICATION_SETS:
        value = owner.get(name)
        if not isinstance(value, frozenset):
            failures.append("the owner has no %s classification set" % name)
            continue
        classified.update(v for v in value if isinstance(v, str))
    undeclared = sorted(classified - manifest_errors - reserved)
    if undeclared:
        failures.append(
            "the owner classifies codes that are not on the wire and not "
            "reserved: %s" % undeclared)

    for violation in _redeclared_vocabularies(manifest):
        failures.append(violation)

    for violation in _retyped_wire_codes(manifest):
        failures.append(violation)

    for violation in _redeclared_operations(manifest):
        failures.append("a wire operation name is declared outside the "
                        "owner: %s" % violation)

    if failures:
        print("CHECK protocol-conformance: FAIL")
        for item in failures:
            print("  %s" % item)
        return 1

    print("CHECK protocol-conformance: PASS (%d operations, one owner)"
          % len(manifest_ops))
    return 0


if __name__ == "__main__":
    sys.exit(main())
