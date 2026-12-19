"""The capacity wire vocabulary has ONE owner.

The release-outcome vocabulary and the "already settled" rejection
vocabulary are CONTRACTS shared by the Python admission seam
(``gateway/runtime/capacity_authority.py``), the Go client
(``gateway/runtime/go_capacity_client.py``) and the batch headroom guard
(``gateway/batch/headroom.py``). Two descriptions of one contract drift
apart silently, and then the same call succeeds in one authority mode
and fails in the other, and a cancellation that is provably terminal is
reported as unreconciled.

These tests pin the single owner, the agreement with the wire manifest,
and the behavioral consequence for both authorities. They are synthetic:
the Go side is a scripted transport, not a socket.
"""

from __future__ import annotations

import ast
import glob
import json
import os
from typing import Any, Dict, List

import pytest

from gateway.batch import headroom as headroom_module
from gateway.runtime import capacity_authority as seam_module
from gateway.runtime import go_protocol
from gateway.runtime.capacity_authority import (
    CapacityAuthorityError,
    CapacityRequest,
    PythonCapacityAuthority,
)
from gateway.runtime.go_capacity_client import GoCapacityAuthority
from gateway.runtime.go_capacity_types import GoTicket

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
MANIFEST = os.path.join(ROOT, "concurrency", "protocol_manifest.json")


def _manifest() -> dict:
    with open(MANIFEST, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _collection_strings(node: ast.AST) -> list:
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


class FakeTransport(GoCapacityAuthority):
    """GoCapacityAuthority with a scripted _rpc (no sockets)."""

    def __init__(self, response: Any = None) -> None:
        super().__init__(socket_path="/tmp/no-such-sidecar.sock")
        self.calls: List[tuple] = []
        self.response = response

    def _rpc(self, op: str, body: Dict[str, Any],
             timeout_s: Any = None) -> Dict[str, Any]:
        self.calls.append((op, dict(body)))
        if self.response is not None:
            return dict(self.response)
        resp = {"reservation_id": body.get("reservation_id", "")}
        return resp


class _StubController:
    def __init__(self) -> None:
        self.released: List[dict] = []

    def release(self, client, priority, model, cancelled=False, ticket=None):
        self.released.append({"client": client, "cancelled": cancelled})


class _StubHandler:
    def __init__(self, controller: _StubController) -> None:
        self._controller = controller

    def _ctl(self):
        return self._controller


class _StubTicket:
    """A ticket the Python authority issued (not a Go ticket)."""

    _client = "cli"
    _priority = 1
    _model = "m"
    _released = False


def _go_ticket() -> GoTicket:
    return GoTicket(logical_request_id="L-1", reservation_id="rsv-1",
                    epoch=1, queue_token="tok-1", queue_position=0,
                    verdict="granted", attempt_id="a1", idempotency_key="k1")


def _request() -> CapacityRequest:
    return CapacityRequest(
        logical_request_id="L-1", attempt_id="a1",
        attempt_kind="initial", client_id="cli", provider_id="prov",
        model_id="m", workload_class="foreground", priority=1,
        runtime_generation=1, policy_generation=1, idempotency_key="k1")


def test_the_release_outcome_vocabulary_matches_the_wire_manifest():
    manifest = _manifest()
    declared = set(manifest["vocabularies"]["outcomes"].values())
    assert set(go_protocol.OUTCOMES) == declared
    # The owner is the manifest's Python side: the two sides must spell
    # the same outcomes.
    for name, value in manifest["vocabularies"]["outcomes"].items():
        assert value in go_protocol.OUTCOMES, name


def test_every_owner_vocabulary_matches_the_wire_manifest():
    """The Python owner asserts itself against the manifest, as the Go
    side does for every vocabulary."""
    manifest = _manifest()
    vocabularies = manifest["vocabularies"]
    assert set(go_protocol.TICKET_STATES) == set(vocabularies["ticket_states"])
    assert set(go_protocol.DECISIONS) == set(
        vocabularies["decisions"].values())
    assert set(go_protocol.GRANT_VERDICTS) == set(
        vocabularies["grant_verdicts"].values())
    assert set(go_protocol.OUTCOMES) == set(
        vocabularies["outcomes"].values())


def test_the_seam_owns_its_own_cancel_result_vocabulary():
    """The seam's cancel results are the INTERFACE's contract, not the
    wire's, so they are owned by the seam."""
    assert seam_module.CANCEL_RESULT_CANCELLED == "cancelled"
    assert seam_module.CANCEL_RESULT_GONE == "gone"
    assert seam_module.CANCEL_RESULT_GRANTED == "granted"
    # The base implementation reports the seam's own names.
    class _Stub(GoCapacityAuthority):
        def _rpc(self, op, body, timeout_s=None):
            raise AssertionError("no RPC expected")

    seam = _Stub(socket_path="/tmp/no-such-sidecar.sock")
    ticket = GoTicket(logical_request_id="L-1", reservation_id="rsv-1",
                      epoch=1, queue_token="tok-1", queue_position=0,
                      verdict="queued", attempt_id="a1", idempotency_key="k1")
    # The cancel path fails closed when the entry cannot be cancelled;
    # a gone rejection is reported with the seam's own name.
    from gateway.runtime.capacity_authority import CapacityAuthorityError
    seam._rpc = lambda op, body, timeout_s=None: (_ for _ in ()).throw(
        CapacityAuthorityError("NOT_FOUND", "gone"))
    assert seam.cancel_ticket(_request(), ticket) == (
        seam_module.CANCEL_RESULT_GONE)


def test_the_seam_uses_the_owners_outcome_vocabulary():
    # The seam does not describe the vocabulary again: it USES the
    # owner's, so the two authority modes cannot disagree about which
    # outcomes are legal.
    assert seam_module.OUTCOMES is go_protocol.OUTCOMES


def test_the_batch_guard_uses_the_seams_gone_vocabulary():
    # The batch package depends on the authority INTERFACE, not on the
    # wire module, so it reads the shared vocabulary through the seam.
    assert headroom_module.GONE_TICKET_CODES is seam_module.GONE_TICKET_CODES
    assert seam_module.GONE_TICKET_CODES >= go_protocol.GONE_SETTLED_CODES


def test_no_second_module_declares_a_wire_vocabulary():
    """A second copy of a contract is a second contract."""
    manifest = _manifest()
    outcome_values = set(manifest["vocabularies"]["outcomes"].values())
    gone_declared = {"NOT_FOUND", "ALREADY_RELEASED"}
    package = os.path.join(ROOT, "gateway")
    violations = []
    for base, dirs, files in os.walk(package):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for filename in sorted(files):
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            if relative == "gateway/runtime/go_protocol.py":
                continue
            with open(path, "r", encoding="utf-8") as handle:
                tree = ast.parse(handle.read(), filename=path)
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
    assert violations == []


def test_no_wire_aware_module_retypes_a_wire_code():
    """A wire-aware module must use the owner's constant.

    Re-typing the code works until someone fixes a typo in one copy:
    the comparison then silently never matches, and a stale-generation
    rejection stops triggering the heal path it is supposed to trigger.
    A module that does not depend on the wire owner (an HTTP error code
    that merely reads the same) is left alone.
    """
    manifest = _manifest()
    codes = set(manifest["vocabularies"]["error_codes"].values())
    package = os.path.join(ROOT, "gateway")
    violations = []
    for base, dirs, files in os.walk(package):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for filename in sorted(files):
            if not filename.endswith(".py"):
                continue
            path = os.path.join(base, filename)
            relative = os.path.relpath(path, ROOT).replace(os.sep, "/")
            if relative == "gateway/runtime/go_protocol.py":
                continue
            with open(path, "r", encoding="utf-8") as handle:
                text = handle.read()
                tree = ast.parse(text, filename=path)
            if "go_protocol" not in text:
                continue
            for node in ast.walk(tree):
                if (isinstance(node, ast.Constant)
                        and isinstance(node.value, str)
                        and node.value in codes):
                    violations.append(
                        "%s:%d re-types the wire code %r"
                        % (relative, node.lineno, node.value))
    assert violations == []


def test_both_authorities_accept_exactly_the_owners_outcomes():
    """The same outcome set is legal in BOTH authority modes."""
    controller = _StubController()
    seam = PythonCapacityAuthority(_StubHandler(controller))
    ticket = _StubTicket()

    with pytest.raises(CapacityAuthorityError) as excinfo:
        seam.release(ticket, outcome="definitely-not-an-outcome")
    assert excinfo.value.code == "invalid_request"

    go = FakeTransport()
    with pytest.raises(CapacityAuthorityError) as excinfo:
        go.release(_go_ticket(), outcome="definitely-not-an-outcome")
    assert excinfo.value.code == "invalid_request"
    # A rejected outcome never reaches the wire.
    assert go.calls == []

    # Every outcome the owner declares is accepted by the seam.
    for outcome in go_protocol.OUTCOMES:
        seam.release(ticket, outcome=outcome)
    assert len(controller.released) == len(go_protocol.OUTCOMES)


# ---------------------------------------------------------------------------
# The observation body: the shape the authority actually sends
# ---------------------------------------------------------------------------

def _go_observation_fields() -> List[str]:
    """The exported field names of the Go ``Observation`` struct.

    The struct has no JSON tags, so the wire carries Go's own field
    names. Reading the source here keeps the Python reader and the
    authority's answer in ONE contract: a rename on the Go side breaks
    this test instead of silently making every permit unreadable.
    """
    source = ""
    start = -1
    for path in sorted(glob.glob(os.path.join(ROOT, "concurrency", "*.go"))):
        with open(path, "r", encoding="utf-8") as fh:
            candidate = fh.read()
        candidate_start = candidate.find("type Observation struct {")
        if candidate_start != -1:
            source, start = candidate, candidate_start
            break
    assert start != -1, "the authority's observation struct must exist"
    end = source.find("\n}", start)
    body = source[start:end]
    names: List[str] = []
    for line in body.splitlines()[1:]:
        line = line.strip()
        if not line or line.startswith("//"):
            continue
        parts = line.split()
        if len(parts) >= 2 and parts[0][:1].isupper():
            names.append(parts[0])
    return names


def test_the_client_reads_the_observation_shape_the_authority_sends():
    """The authority's answer about ONE permit must be readable.

    The client classifies the observation body into "admitted" (still
    held) or "gone" (settled). If it cannot read the body, every
    settled permit stays outstanding forever: the release path cannot
    confirm a duplicate settlement, and the durable liability journal
    never discharges a liability.
    """
    from gateway.runtime.go_capacity_types import _classify_observe

    fields = _go_observation_fields()
    assert "Released" in fields, fields
    assert "Found" in fields, fields

    # The body exactly as the authority sends it.
    settled = {name: None for name in fields}
    settled["Found"] = True
    settled["Released"] = True
    settled["Outcome"] = "succeeded"
    assert _classify_observe(settled) == "gone"

    live = {name: None for name in fields}
    live["Found"] = True
    live["Released"] = False
    assert _classify_observe(live) == "admitted"

    absent = {name: None for name in fields}
    absent["Found"] = False
    absent["Released"] = False
    assert _classify_observe(absent) == "gone"


def test_the_documented_observation_spelling_is_read_too():
    """The contract's lowercase spelling means the same thing.

    The owning contract documents the flags as ``released`` and
    ``found``; the authority currently sends Go's own names. Both are
    read, so the client is correct against either spelling.
    """
    from gateway.runtime.go_capacity_types import _classify_observe

    assert _classify_observe({"found": True, "released": True}) == "gone"
    assert _classify_observe({"found": True, "released": False}) == "admitted"
    assert _classify_observe({"found": False, "released": False}) == "gone"


def test_an_unreadable_observation_body_still_proves_nothing():
    """A body with no state report keeps the old, conservative answer.

    The classification never claims a settlement it cannot read.
    """
    from gateway.runtime.go_capacity_types import _classify_observe

    assert _classify_observe({}) == "queued"
    assert _classify_observe({"unrelated": 1}) == "queued"
    assert _classify_observe({"status": "unknown"}) == "queued"


def test_unknown_observation_cannot_confirm_reservation_settlement():
    go = FakeTransport({"status": "unknown"})
    assert go._verify_settled(_go_ticket()) is False


def test_a_settled_permit_is_verifiable_through_the_observation():
    """The release path can now confirm a duplicate settlement.

    The authority answers a settled permit with ``Released: true``.
    Before the observation body was read, the client could never
    confirm that, so a release that lost its reply raised instead of
    reporting the settlement it had already made.
    """
    go = FakeTransport({"Found": True, "Released": True,
                         "Outcome": "succeeded"})
    ticket = _go_ticket()
    assert go._verify_settled(ticket) is True
