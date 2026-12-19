"""The shadow mirror must send the PUBLISHED policy revision.

The Go authority fences a request whose ``policy_generation`` is not the
revision it has published. The shadow mirror used to put the authority
EPOCH in that field, which worked only while the epoch and the revision
moved together. They do not: a policy publication advances the revision
alone, and an authority replacement advances the epoch alone.

Three counters, three lifecycles (GO-DISC-04):

  * the authority epoch fences the authority and its reservations;
  * the policy revision is what the authority has PUBLISHED and fences
    every request against it;
  * the runtime generation belongs to the gateway's runtime publication
    and is opaque to the authority.

These tests drive a REAL sidecar and assert the mapping:

  * the mirror sends the published revision, never the epoch, the
    runtime generation, or the caller's own field;
  * an authority epoch advance with an UNCHANGED policy revision keeps
    the shadow comparison alive;
  * a genuine policy revision change is reported as an explicit
    incomparable state (never as a verdict match, never silently
    dropped) and the comparison resumes afterwards;
  * a revision that cannot be learned is reported explicitly.
"""
from __future__ import annotations

import os
import subprocess
import threading
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest

from gateway.runtime import concurrency_mirror
from gateway.runtime.concurrency_mirror import (
    COMPARISON_COMPARED,
    COMPARISON_NO_GO_VOTE,
    COMPARISON_POLICY_REVISION_UNKNOWN,
    COMPARISON_POLICY_SKEW,
    ConcurrencyMirror,
)

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
CONCURRENCY_DIR = os.path.join(REPO_ROOT, "concurrency")

#: The daemon refuses to bind without an explicit operator
#: authorization policy (production security default). These tests run
#: the sidecar under a single test UID, so they pass the explicit
#: test-only opt-in. This does NOT relax the production default.
TEST_ONLY_OPERATOR_ARGS = ["--allow-inferred-operators"]

_binary_path: Optional[str] = None
_binary_lock = threading.Lock()


def sidecar_binary(tmp_factory) -> str:
    """Build concurrencyd once per session. Never raises test-side."""
    global _binary_path
    with _binary_lock:
        if _binary_path and os.path.exists(_binary_path):
            return _binary_path
        out = os.path.join(str(tmp_factory.getbasetemp()), "concurrencyd")
        proc = subprocess.run(
            ["go", "build", "-o", out, "./cmd/concurrencyd"],
            cwd=CONCURRENCY_DIR, capture_output=True, text=True, timeout=600)
        assert proc.returncode == 0, "go build concurrencyd failed:\n%s" % (
            proc.stderr[-2000:])
        _binary_path = out
        return out


class Authority:
    """A live concurrencyd with a worker socket and an operator socket."""

    def __init__(self, binary: str, root: str, *args: str) -> None:
        self.worker_sock = os.path.join(root, "worker.sock")
        self.operator_sock = os.path.join(root, "operator.sock")
        self.proc = subprocess.Popen(
            [binary, "--socket", self.worker_sock,
             "--operator-socket", self.operator_sock]
            + TEST_ONLY_OPERATOR_ARGS + list(args),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self._wait_ready()

    def _wait_ready(self) -> None:
        probe = ConcurrencyMirror(socket_path=self.worker_sock, timeout_s=0.2)
        deadline = time.time() + 15.0
        last = "not-started"
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError("concurrencyd exited rc=%s"
                                     % self.proc.returncode)
            ok, body, err = probe._rpc("GetHealth", {}, "ready")
            if ok and isinstance(body, dict):
                return
            last = err
            time.sleep(0.05)
        raise AssertionError("sidecar not ready: %s" % last)

    def stop(self) -> None:
        try:
            self.proc.terminate()
            self.proc.wait(timeout=5)
        except Exception:
            try:
                self.proc.kill()
            except Exception:
                pass

    # ---- operator plane ----

    def operator_op(self, op: str, body: Dict[str, Any]) -> Dict[str, Any]:
        """Run one operator op on the operator socket."""
        client = ConcurrencyMirror(socket_path=self.operator_sock, timeout_s=2.0)
        ok, resp, err = client._rpc(op, body, "test-%s" % op.lower())
        assert ok, "operator op %s failed: %s" % (op, err)
        return resp

    def recover_authority(self, epoch: int) -> None:
        """Advance the authority epoch WITHOUT touching the revision."""
        self.operator_op("RecoverAuthority", {"epoch": epoch})

    def publish_policy(self, revision: int) -> None:
        """Advance the published policy revision WITHOUT the epoch."""
        self.operator_op("PublishPolicy", {"revision": revision})

    def installed_revision(self) -> int:
        client = ConcurrencyMirror(socket_path=self.worker_sock, timeout_s=2.0)
        ok, resp, err = client._rpc("GetCapacity", {}, "test-capacity")
        assert ok, "GetCapacity failed: %s" % err
        return int(resp.get("policy_revision", 0) or 0)

    def authority_epoch(self) -> int:
        client = ConcurrencyMirror(socket_path=self.worker_sock, timeout_s=2.0)
        ok, resp, err = client._rpc("GetHealth", {}, "test-health")
        assert ok, "GetHealth failed: %s" % err
        return int(resp.get("authority_epoch", 0) or 0)


@pytest.fixture()
def authority(tmp_path, tmp_path_factory):
    binary = sidecar_binary(tmp_path_factory)
    root = str(tmp_path)
    auth = Authority(binary, root, "--gateway-capacity", "4",
                     "--foreground-reserve", "1", "--max-queue-depth", "64")
    try:
        yield auth
    finally:
        auth.stop()


def _holder(name: str = "mirror-c"):
    """The admission holder carries the canonical pinned capacity request."""
    from gateway.runtime.capacity_authority import CapacityBinding
    binding = CapacityBinding(
        provider_id="prov-a", account_id="acct-a", environment="prod",
        model_id="m", target_id="target-a", credential_scope="slot-7",
        client_id=name, runtime_generation=7)
    request = binding.initial_request(
        logical_request_id="logical-%s" % name,
        worker_id="worker-test", priority=1,
        deadline_unix_nano=time.time_ns() + 30_000_000_000,
        idempotency_key="request-%s" % name)
    return SimpleNamespace(client=name, provider="prov-a", account="acct-a",
                           route_model="m", target_key="target-a", priority=1,
                           capacity_mode="shadow",
                           shadow_state_comparable=True,
                           shadow_capacity_request=request)


def _mirror_decision(mirror: ConcurrencyMirror, name: str = "mirror-c"):
    """Mirror one decision through the PRODUCTION hook path.

    ``note_reacquire_decision`` is the hook the coordinator calls: it
    builds the identity the mirror sends. The identity is where the
    epoch used to leak into the policy revision, so the regression runs
    through this path rather than around it.
    """
    ticket = SimpleNamespace()  # a live ticket classifies as "admitted"
    outcome = concurrency_mirror.note_reacquire_decision(
        _holder(name), ticket, 1, {"rejection_reason": ""}, mirror=mirror)
    assert outcome is not None, "the hook did not mirror the decision"
    return outcome


def _identity(name: str = "wire-c") -> Dict[str, Any]:
    return {
        "logical_request_id": "pr-%s" % name,
        "attempt_id": "att-%s" % name,
        "attempt_kind": "initial",
        "client_id": name,
        "provider_id": "prov-a",
        "account_id": "acct-a",
        "environment": "",
        "model_id": "m",
        "target_id": "",
        "workload_class": "foreground",
        "priority": 1,
        "deadline_unix_nano": 0,
        "runtime_generation": 1,
        "policy_generation": 1,
        "idempotency_key": "idem-%s" % name,
    }


def test_the_mirror_sends_the_published_revision_not_the_callers_field(
        authority):
    """The mirror owns the wire's policy_generation.

    The authority fences the request against the revision it has
    published. A caller that puts anything else in the identity's
    policy_generation field (the old hook put the authority EPOCH
    there) must not decide what the authority sees.
    """
    mirror = ConcurrencyMirror(socket_path=authority.worker_sock, timeout_s=2.0)
    revision = authority.installed_revision()
    assert revision > 0, "the sidecar has no published revision"

    identity = _identity("caller-lies")
    identity["policy_generation"] = 999999
    outcome = mirror.observe(identity, "admitted", "")

    assert outcome.sent_policy_generation == revision, outcome.as_dict()
    assert outcome.comparison_state == COMPARISON_COMPARED, outcome.as_dict()
    assert outcome.go_verdict == "admitted", outcome.as_dict()
    assert outcome.match, outcome.as_dict()


def test_the_hook_sends_the_published_revision_not_the_epoch(authority):
    """The production hook path carries the published revision.

    The hook is where the epoch used to be written into the policy
    revision field. The revision the mirror sends is the one the
    authority published.
    """
    mirror = ConcurrencyMirror(socket_path=authority.worker_sock, timeout_s=2.0)
    revision = authority.installed_revision()
    outcome = _mirror_decision(mirror)
    assert outcome.sent_policy_generation == revision, outcome.as_dict()
    assert outcome.comparison_state == COMPARISON_COMPARED, outcome.as_dict()
    assert outcome.match, outcome.as_dict()


def test_an_authority_epoch_advance_with_an_unchanged_revision_keeps_comparing(
        authority):
    """The epoch advances; the published revision does not.

    RecoverAuthority fences the authority epoch and leaves the policy
    revision alone. The shadow comparison must keep comparing: the
    revision the mirror sends is the published one, not the epoch the
    authority now reports.
    """
    mirror = ConcurrencyMirror(socket_path=authority.worker_sock, timeout_s=2.0)
    revision = authority.installed_revision()
    first = _mirror_decision(mirror, "epoch-a")
    assert first.comparison_state == COMPARISON_COMPARED, first.as_dict()

    authority.recover_authority(2)
    assert authority.installed_revision() == revision, (
        "the epoch advance must not move the published revision")
    assert authority.authority_epoch() == 2

    # The mirror learns the authority's epoch from the vote it receives:
    # the authority owns its epoch. The revision it sends does not move.
    second = _mirror_decision(mirror, "epoch-b")
    assert second.comparison_state == COMPARISON_COMPARED, second.as_dict()
    assert second.match, second.as_dict()
    assert second.sent_policy_generation == revision, second.as_dict()
    assert second.authority_epoch == 2, second.as_dict()

    # A third decision must still compare: a mapping that derived the
    # revision from the epoch would now send 2 and be fenced.
    third = _mirror_decision(mirror, "epoch-c")
    assert third.comparison_state == COMPARISON_COMPARED, third.as_dict()
    assert third.match, third.as_dict()
    assert third.sent_policy_generation == revision, third.as_dict()


def test_a_genuine_policy_revision_change_is_reported_and_comparing_resumes(
        authority):
    """The revision moves alone: the skew is explicit, then it resumes.

    A policy publication advances the revision without the epoch. The
    mirror's cached revision is then stale and the authority fences the
    request. That decision is NOT comparable (it was decided under
    another policy), so the mirror says so instead of reporting a
    verdict mismatch or a match. The next decision compares again.
    """
    mirror = ConcurrencyMirror(socket_path=authority.worker_sock, timeout_s=2.0)
    revision = authority.installed_revision()
    first = _mirror_decision(mirror, "rev-a")
    assert first.comparison_state == COMPARISON_COMPARED, first.as_dict()

    authority.publish_policy(revision + 1)
    assert authority.installed_revision() == revision + 1
    assert authority.authority_epoch() == first.authority_epoch, (
        "a policy publication must not move the authority epoch")

    skewed = _mirror_decision(mirror, "rev-b")
    assert skewed.comparison_state == COMPARISON_POLICY_SKEW, skewed.as_dict()
    assert skewed.verified is False, skewed.as_dict()
    assert skewed.match is False, skewed.as_dict()
    assert "STALE_GENERATION" in skewed.go_reason, skewed.as_dict()
    assert skewed.sent_policy_generation == revision, skewed.as_dict()
    assert mirror.believed_policy_revision == revision + 1, (
        "the mirror must learn the revision the authority published")

    resumed = _mirror_decision(mirror, "rev-c")
    assert resumed.comparison_state == COMPARISON_COMPARED, resumed.as_dict()
    assert resumed.match, resumed.as_dict()
    assert resumed.sent_policy_generation == revision + 1, resumed.as_dict()

    summary = mirror.parity_summary()
    assert summary["policy_skew"] == 1, summary
    assert summary["mismatched"] == 0, (
        "a policy skew is not a verdict mismatch: %s" % summary)


def test_a_pinned_stale_revision_reaches_the_fence_and_is_not_healed(
        authority):
    """A deliberate pin is sent as-is and never healed.

    Pinning is the probe: a stale pin must reach the authority's fence
    so the divergence stays observable. The pin is not the mirror's own
    stamp, so the refusal is a real answer to the question the caller
    asked and it compares: the difference is a finding, not an
    environmental skew. The pin is never healed.
    """
    mirror = ConcurrencyMirror(socket_path=authority.worker_sock, timeout_s=2.0)
    revision = authority.installed_revision()
    assert _mirror_decision(mirror, "pin-a").comparison_state == (
        COMPARISON_COMPARED)

    authority.publish_policy(revision + 1)
    pinned = mirror.observe(_identity("pin-b"), "admitted", "",
                            policy_revision=revision)
    assert pinned.sent_policy_generation == revision, pinned.as_dict()
    assert pinned.comparison_state == COMPARISON_POLICY_SKEW, pinned.as_dict()
    assert pinned.verified is False, pinned.as_dict()
    assert pinned.match is False, pinned.as_dict()
    assert pinned.preview_response_valid, pinned.as_dict()
    assert pinned.policy_revision == revision + 1, pinned.as_dict()
    # The pin was never healed into the learned revision.
    assert mirror.believed_policy_revision == revision + 1


def test_an_unlearnable_revision_is_reported_explicitly(tmp_path):
    """No revision and no vote: the state says so, it is not a match."""
    mirror = ConcurrencyMirror(
        socket_path=str(tmp_path / "absent.sock"), timeout_s=0.2)
    outcome = mirror.observe(_identity("no-authority"), "admitted", "")
    assert outcome.verified is False
    assert outcome.go_verdict is None
    assert outcome.comparison_state == COMPARISON_POLICY_REVISION_UNKNOWN, (
        outcome.as_dict())
    assert outcome.sent_policy_generation == 0
    summary = mirror.parity_summary()
    assert summary["policy_revision_unknown"] == 1, summary
    assert summary["matched"] == 0, summary


def test_the_runtime_generation_is_neither_the_epoch_nor_the_revision(
        authority):
    """The three counters stay distinct.

    The runtime generation belongs to the gateway's runtime publication.
    It is opaque to the authority: it is carried for correlation and
    never sent as the policy revision.
    """
    mirror = ConcurrencyMirror(socket_path=authority.worker_sock, timeout_s=2.0)
    revision = authority.installed_revision()
    mirror.note_runtime_generation(7)
    assert mirror.believed_runtime_generation == 7
    assert mirror.believed_policy_revision != 7
    assert mirror.believed_epoch != 7 or mirror.believed_epoch == 1

    outcome = _mirror_decision(mirror, "runtime-a")
    assert outcome.sent_policy_generation == revision, outcome.as_dict()
    assert outcome.comparison_state == COMPARISON_COMPARED, outcome.as_dict()

    record = concurrency_mirror.build_mirror_record(
        _identity("runtime-b"), "admitted", "", 1, mirror.believed_epoch,
        revision)
    assert record["runtime_generation"] == 1
    assert record["policy_generation"] == revision
    assert record["believed_policy_revision"] == revision


def test_a_disabled_mirror_reports_no_vote():
    mirror = ConcurrencyMirror(socket_path="")
    outcome = mirror.observe(_identity("disabled"), "admitted", "")
    assert outcome.verified is False
    assert outcome.go_verdict is None
    assert outcome.comparison_state == COMPARISON_NO_GO_VOTE
