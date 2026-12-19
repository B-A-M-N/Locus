"""The capacity plane's boundaries: roles, imports and state ownership.

The capacity plane used to be ONE authority object that owned the wire,
the admission protocol, the liability registry and -- through
inheritance -- the operator role as well. It also had a module cycle
between the client and the durable journal, broken at run time with a
deferred import and a reach into the client's private attributes.

These tests pin the boundaries that replaced it:

* the operator role exposes NO worker-role admission operation, and the
  worker role keeps every one of its own;
* the plane's modules import each other ACYCLICALLY -- module-level
  AND deferred imports, because a deferred import is a cycle broken at
  run time;
* the journal restores a recovered liability through the client's
  PUBLIC CONTRACT and finds the owning client through the registry's
  PUBLIC LOOKUP: no module reaches into another module's state.
"""

from __future__ import annotations

import ast
import json
import os

import gateway.runtime.go_capacity_authority as gca
from gateway.runtime import go_liability_journal as glj
from gateway.runtime.go_capacity_client import GoCapacityAuthority
from gateway.runtime.go_operator_client import GoOperatorAuthority

from tests.integration.authority.test_go_authority_client_slice_b import FakeTransport

#: The modules that make up the capacity-client plane.
PLANE = (
    "gateway/runtime/capacity_registry.py",
    "gateway/runtime/go_capacity_client.py",
    "gateway/runtime/go_capacity_transport.py",
    "gateway/runtime/go_liability_state.py",
    "gateway/runtime/go_liability_journal.py",
    "gateway/runtime/go_operator_client.py",
    "gateway/runtime/go_capacity_types.py",
    "gateway/runtime/go_protocol.py",
    "gateway/runtime/go_capacity_authority.py",
)

#: The worker-role admission operations. The operator role must have
#: NONE of them: it holds no admission handles and performs no
#: admission.
WORKER_OPERATIONS = (
    "acquire",
    "release",
    "renew",
    "cancel",
    "cancel_ticket",
    "wait_grant",
    "observe_ticket",
    "preview",
    "claim_recovery",
    "_stash_unresolved",
    "transfer_unresolved_to",
)


def _plane_imports(relative: str) -> set:
    """Every module this file imports -- module-level AND deferred.

    A deferred import is a cycle broken at run time, so it counts as
    a dependency edge here.
    """
    path = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")), relative)
    with open(path, "r", encoding="utf-8") as source:
        tree = ast.parse(source.read(), filename=path)
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                names.add(node.module)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name)
    return names


def _find_cycle(graph: dict):
    """The first cycle in the graph, or None."""
    state = {}

    def walk(node, path):
        state[node] = "open"
        for nxt in sorted(graph.get(node, ())):
            if state.get(nxt) == "open":
                return path + [nxt]
            if nxt not in state:
                found = walk(nxt, path + [nxt])
                if found:
                    return found
        state[node] = "closed"
        return None

    for node in sorted(graph):
        if node not in state:
            found = walk(node, [node])
            if found:
                return found
    return None


def test_the_operator_role_exposes_no_worker_operation():
    """The operator client cannot perform an admission operation.

    The role split is a property of the TYPES, not of the caller: the
    operator role used to inherit the whole worker client, so it
    exposed acquire, release, renew, cancel and wait as well.
    """
    for name in WORKER_OPERATIONS:
        assert not hasattr(GoOperatorAuthority, name), name
        assert hasattr(GoCapacityAuthority, name), name


def test_the_operator_role_holds_no_admission_state():
    """The operator client owns no admission handle, ever."""
    operator = GoOperatorAuthority(socket_path="/tmp/no-sidecar.sock")
    for name in ("_live", "_pending", "_liabilities", "liabilities"):
        assert not hasattr(operator, name), name
    assert operator.owns_capacity() is False


def test_the_worker_role_keeps_its_admission_protocol():
    """The extraction of the wire did not take the admission away."""
    for name in WORKER_OPERATIONS:
        assert hasattr(GoCapacityAuthority, name), name


def test_pending_acquire_map_is_private_to_its_coordinator():
    worker = GoCapacityAuthority(socket_path="/tmp/no-sidecar.sock")
    assert not hasattr(worker, "_pending")
    assert not hasattr(worker._acquire_coordination, "pending")


def test_the_capacity_plane_imports_acyclically():
    """No two owners of the plane import each other, directly or not.

    A cycle between two owners is a dependency neither of them can
    see: it is broken at run time with a deferred import, which hides
    the direction from every reader of the imports.
    """
    graph = {}
    for relative in PLANE:
        imported = _plane_imports(relative)
        graph[relative] = {
            other for other in PLANE
            if other[:-3].replace("/", ".") in imported
        }
    cycle = _find_cycle(graph)
    assert cycle is None, (
        "the capacity plane's imports form a cycle: %s"
        % " -> ".join(cycle or []))


def test_the_composition_boundary_selects_the_role_explicitly(monkeypatch):
    """The serving path and the publication path resolve DIFFERENT roles.

    The compatibility shim exports both role classes, so the role a
    caller gets is decided where the client is CREATED. The
    composition decides it: the worker seam resolves the worker role
    and the operator seam resolves the operator role, from two
    different registry factories. A seam that resolved "the authority"
    would hand the serving process the operator role.
    """
    from gateway.runtime import capacity_registry, composition_go

    worker_client = object()
    operator_client = object()
    monkeypatch.setattr(capacity_registry, "shared_go_authority",
                        lambda *a, **k: worker_client)
    monkeypatch.setattr(capacity_registry, "shared_go_operator_authority",
                        lambda *a, **k: operator_client)

    assert composition_go._serving_go_client() is worker_client
    assert composition_go._operator_go_client() is operator_client
    # The worker seam is the one the runtime serves with, and the
    # operator seam is the one the runtime publishes with: they are
    # not the same seam.
    assert (composition_go._serving_go_client
            is not composition_go._operator_go_client)


def test_the_journal_does_not_reach_into_the_clients_state():
    """The journal speaks the client's contract, not its attributes."""
    path = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                        "gateway/runtime/go_liability_journal.py")
    with open(path, "r", encoding="utf-8") as source:
        text = source.read()
    for forbidden in ("._unresolved", "._lock", "._live", "._pending"):
        assert forbidden not in text, forbidden


def test_the_journal_finds_the_owning_client_through_the_registry(
        tmp_path, monkeypatch):
    """A recovered liability is restored into the client's own store.

    The journal asks the registry which client owns the socket domain
    and then asks THAT client to take the record back. It never looks
    inside another module's state, and it never guesses.
    """
    go = FakeTransport({})
    domain = go.socket_path
    ledger = tmp_path / "liabilities.jsonl"
    record = {
        "key": "L-plane:a1",
        "logical_request_id": "L-plane",
        "attempt_id": "a1",
        "reservation_id": "rsv-plane",
        "epoch": 3,
        "queue_token": "",
        "op_id": "op-plane",
        "fingerprint": "fp-plane",
        "socket_domain": domain,
        "authority_instance_id": "inst-plane",
        "reason": "queue_outcome_unknown",
    }
    ledger.write_text(json.dumps(record) + "\n", encoding="utf-8")
    monkeypatch.setenv(gca.LIABILITY_LEDGER_ENV, str(ledger))

    asked = []

    def _authority_for_domain(socket_path, role="worker"):
        asked.append((socket_path, role))
        return go

    monkeypatch.setattr(glj, "authority_for_domain", _authority_for_domain)

    old_clients = dict(gca._DOMAIN_CLIENTS)
    try:
        report = gca.recover_liabilities_from_ledger(authority=None)
    finally:
        gca._DOMAIN_CLIENTS.clear()
        gca._DOMAIN_CLIENTS.update(old_clients)

    # The journal asked the registry for the WORKER client that owns
    # this socket domain.
    assert asked == [(domain, "worker")]
    # And the liability landed in that client's own store.
    assert report["read"] == 1
    assert go.unresolved_liability_count() == 1
    restored = go.liability_snapshot()[0]
    assert restored["key"] == "L-plane:a1"
    assert restored["reservation_id"] == "rsv-plane"
