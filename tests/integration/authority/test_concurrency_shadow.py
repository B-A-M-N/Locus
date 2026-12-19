"""Stage B shadow integration: Go votes, Python executes.

Starts a real ``concurrencyd`` sidecar on a test socket, drives synthetic
admission workloads through the real Python coordinator path
(AdmissionController.request_admission / AdmissionCoordinator._admit_request
/ ForegroundHeadroomGuard.acquire / SharedAdmissionBudget.acquire_retry_slot),
mirrors every Python decision to the sidecar via PreviewAcquire, and asserts
verdict parity.

Conventions:
  * Every mirrored decision is logged to the mirror's bounded compare log.
    Passing scenarios require match on every verified decision.
  * Each investigated mismatch is either fixed in the mapping or filed as a
    GO-DISC entry: a ``@pytest.mark.xfail(strict=True)`` parity test that
    FAILS while the discrepancy exists (visible, never masked) and turns
    XPASS — failing the suite — the day the discrepancy is fixed.
  * Mirror transport failures must NEVER alter the Python decision
    (fail-open observability only).

Scenarios: saturation (+queue-full, +promotion), foreground-during-background
(global reserve queueing), retry storms, drain, generation change, coordinator
end-to-end, shadow-never-alters-python, mirror unit behavior.
"""



from __future__ import annotations

import json
import os
import socket
import struct
import subprocess
import threading
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest

from gateway.admission import (
    AdmissionController,
    AdmissionCoordinator,
    SharedAdmissionBudget,
)
from gateway.config import GatewayConfig
from gateway.observability.logentry import RequestLogEntry
from gateway.runtime import concurrency_mirror
from gateway.runtime.concurrency_mirror import ConcurrencyMirror
from gateway.runtime.composition_helpers import shared_admission_policy_config

#: The daemon refuses to bind without an explicit operator
#: authorization policy (production security default). These tests
#: run the sidecar under a single test UID, so they pass the explicit
#: test-only opt-in. This does NOT relax the production default: a
#: real deployment must name its operator service identities via
#: --operator-uids (or configure distinct --worker-uids).
TEST_ONLY_OPERATOR_ARGS = ["--allow-inferred-operators"]

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
CONCURRENCY_DIR = os.path.join(REPO_ROOT, "concurrency")

#: Per-scenario tally for the closing report. (scenario, total, matched,
#: mismatched, unverified). xfail discrepancy scenarios are tallied
#: separately under their GO-DISC id and excluded from parity asserts.
TALLY: List[tuple] = []


# ---------------------------------------------------------------------------
# Sidecar lifecycle
# ---------------------------------------------------------------------------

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
            cwd=CONCURRENCY_DIR, capture_output=True, text=True, timeout=300)
        assert proc.returncode == 0, "go build concurrencyd failed:\n%s" % (
            proc.stderr[-2000:])
        _binary_path = out
        return out


class Sidecar:
    """A live concurrencyd on a private test socket."""

    def __init__(self, binary: str, sock: str, args: List[str]) -> None:
        self.sock = sock
        self.proc = subprocess.Popen(
            [binary, "--socket", sock] + TEST_ONLY_OPERATOR_ARGS
            + args,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self._wait_ready()

    def _wait_ready(self) -> None:
        probe = ConcurrencyMirror(socket_path=self.sock, timeout_s=0.2)
        deadline = time.time() + 10.0
        last = "not-started"
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(
                    "concurrencyd exited rc=%s" % self.proc.returncode)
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


@pytest.fixture()
def sidecar_factory(request, tmp_path_factory):
    """Factory fixture: start_sidecar(*args) -> (Sidecar, ConcurrencyMirror)."""
    binary = sidecar_binary(tmp_path_factory)
    started: List[Sidecar] = []
    counter = {"n": 0}

    def start(*args: str):
        counter["n"] += 1
        sock = os.path.join(
            str(tmp_path_factory.mktemp("shadow-%d" % counter["n"])),
            "sidecar.sock")
        sc = Sidecar(binary, sock, list(args))
        started.append(sc)
        mirror = ConcurrencyMirror(socket_path=sock, timeout_s=1.0)
        return sc, mirror

    yield start
    for sc in started:
        sc.stop()


# ---------------------------------------------------------------------------
# Python-side harness: the real coordinator path
# ---------------------------------------------------------------------------

def make_config(**overrides) -> GatewayConfig:
    defaults = dict(
        max_concurrent_global=8,
        max_concurrent_per_client=64,
        max_concurrent_per_model=64,
        max_queue_size=64,
        max_queued_per_client=64,
        max_client_history=64,
    )
    defaults.update(overrides)
    return GatewayConfig(**defaults)


class CoordinatorHost(AdmissionCoordinator):
    """Minimal host: drives the REAL _admit_request coordinator path."""

    def __init__(self, controller):
        self._controller = controller
        self.config = controller.config
        self.log_file_handle = None
        self.log_lock = threading.Lock()

    def _ctl(self):
        return self._controller

    def _client_is_disconnected(self):
        return False

    def _report_log_failure(self, exc):
        pass


class ShadowPair:
    """One Python controller + one sidecar, kept in lockstep.

    decide() runs the real Python acquire decision, mirrors it (preview),
    and — only on verdict match — commits the outcome to the sidecar so
    subsequent previews vote against matching state. Any mismatch raises
    immediately: mismatches are never silently absorbed.
    """

    def __init__(self, controller: AdmissionController,
                 mirror: ConcurrencyMirror, tag: str) -> None:
        self.controller = controller
        self.mirror = mirror
        self.tag = tag
        self.host = CoordinatorHost(controller)
        self._n = 0
        #: held state for cleanup: list of (kind, py_ticket, go_handle, ctx)
        self.held: List[tuple] = []
        self.retry_slots: List[str] = []

    def _identity(self, client: str, priority: int, model: str,
                  provider: str, account: str, attempt_kind: str,
                  attempt: int) -> Dict[str, Any]:
        self._n += 1
        return {
            "logical_request_id": "shadow-%s-%d" % (self.tag, self._n),
            "attempt_id": "att-%s-%d" % (self.tag, self._n),
            "attempt_kind": attempt_kind,
            "client_id": client,
            "provider_id": provider,
            "account_id": account,
            "environment": "",
            "model_id": model or "m",
            "target_id": "",
            "workload_class": "background" if priority >= 2 else "foreground",
            "priority": priority,
            "deadline_unix_nano": 0,
            "runtime_generation": self.mirror.believed_runtime_generation,
            "policy_generation": self.mirror.believed_policy_revision,
            "idempotency_key": "key-%s-%d" % (self.tag, self._n),
        }

    def decide(self, client: str = "c", priority: int = 1, model: str = "m",
               provider: str = "prov-a", account: str = "acct-a",
               attempt_kind: str = "initial", commit: bool = True):
        """Real Python decision + shadow mirror. Returns (ticket, outcome)."""
        diag: Dict[str, Any] = {}
        ticket = self.controller.request_admission(
            client, priority, timeout=30.0, model=model,
            result_diagnostic=diag, provider=provider, account=account,
            runtime_generation=self.mirror.believed_runtime_generation)
        verdict, reason = concurrency_mirror.classify_python_ticket(
            ticket, diag)
        identity = self._identity(client, priority, model, provider,
                                  account, attempt_kind, 1)
        outcome = self.mirror.observe(identity, verdict, reason)
        assert outcome.verified, (
            "mirror unverified (go=%s) at seq %d" % (
                outcome.go_reason, outcome.sequence))
        if outcome.go_verdict != verdict:
            raise AssertionError(
                "VERDICT MISMATCH seq=%d python=%s(%s) go=%s(%s) identity=%s"
                % (outcome.sequence, verdict, reason, outcome.go_verdict,
                   outcome.go_reason, identity))
        if commit and verdict in ("admitted", "queued"):
            handle = self.mirror.track_admitted(identity)
            assert handle, "sidecar commit failed at seq %d" % (
                outcome.sequence)
            self.held.append((verdict, ticket, handle,
                              (client, priority, model, identity)))
        return ticket, outcome

    def release_admitted(self, index: int = 0):
        """Release a held admitted ticket on both sides."""
        verdict, ticket, handle, ctx = self.held.pop(index)
        assert verdict == "admitted", verdict
        client, priority, model = ctx[0], ctx[1], ctx[2]
        self.controller.release(client, priority, model, ticket=ticket)
        assert self.mirror.track_released(handle), "go release failed"

    def queued_tickets(self):
        return [(t, h, c) for (v, t, h, c) in self.held if v == "queued"]

    def wait_promoted(self, ticket, timeout: float = 5.0) -> bool:
        return bool(self.controller.wait_for_admission(ticket,
                                                      timeout=timeout))

    def go_state(self) -> Dict[str, Any]:
        ok, body, _ = self.mirror._rpc("GetCapacity", {}, "cap")
        assert ok and isinstance(body, dict)
        return body

    def go_queue(self) -> Dict[str, Any]:
        ok, body, _ = self.mirror._rpc("GetQueueState", {}, "q")
        assert ok and isinstance(body, dict)
        return body


def tally(mirror: ConcurrencyMirror, scenario: str) -> Dict[str, int]:
    """The parity counters of the mirror's compare log.

    The summary also carries the incomparable-state counters (a policy
    skew, an unknown revision); those are inspected where they matter
    rather than folded into the parity projection.
    """
    summary = mirror.parity_summary()
    TALLY.append((scenario, summary["total"], summary["matched"],
                  summary["mismatched"], summary["unverified"]))
    return {key: summary[key] for key in
            ("total", "matched", "mismatched", "unverified")}


# ---------------------------------------------------------------------------
# Scenario 1: saturation, queue-full, promotion
# ---------------------------------------------------------------------------

def test_saturation_queue_full_and_promotion(sidecar_factory):
    _, mirror = sidecar_factory(
        "--gateway-capacity", "4", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "4",
        "--per-client-queue", "4")
    ctrl = AdmissionController(make_config(
        max_concurrent_global=4, max_queue_size=4, max_queued_per_client=4))
    pair = ShadowPair(ctrl, mirror, "sat")

    admitted = [pair.decide(client="sat-c")[0] for _ in range(4)]
    queued = []
    positions = []
    for _ in range(4):
        ticket, outcome = pair.decide(client="sat-c")
        queued.append(ticket)
        positions.append(outcome.go_queue_position)
        assert outcome.python_verdict == "queued"
    assert positions == [0, 1, 2, 3], positions

    # 9th: both queues full -> both reject.
    ticket, outcome = pair.decide(client="sat-c")
    assert ticket is None and outcome.python_verdict == "rejected"
    assert outcome.go_verdict == "rejected", outcome.as_dict()

    # Release one: both sides promote the head.
    pair.release_admitted(0)
    assert pair.wait_promoted(queued[0]), "python did not promote head"
    # The promoted ticket is now admitted on both sides. The sidecar
    # issued a NEW reservation id at promotion; resolve it by the logical
    # request id the mirror committed and flip the held entry (do NOT
    # release it here — that would promote the next entry on both sides).
    for i, (v, t, h, c) in enumerate(list(pair.held)):
        if t is queued[0]:
            resolved = mirror.track_resolve(
                c[3]["logical_request_id"])
            assert resolved is not None, "resolve promoted reservation"
            pair.held[i] = ("admitted", t, resolved[0], c[:3] + (
                dict(c[3], go_epoch=resolved[1]),))
            break
    else:
        raise AssertionError("promoted ticket missing from held state")
    qs = pair.go_queue()
    depths = [len(v) for v in qs["providers"].values()]
    assert sum(depths) == 3, qs
    assert pair.controller.get_status()["queued"] == 3
    # Withdraw the rest on both sides; both must return to idle.
    for (v, t, h, c) in list(pair.held):
        if v == "queued":
            assert ctrl.reject_queued(t, "test_cleanup")
            assert mirror.track_cancel(queue_token=h)
    for (v, t, h, c) in list(pair.held):
        if v == "admitted":
            ctrl.release(c[0], c[1], c[2], ticket=t)
            assert mirror.track_released(h)
    pair.held.clear()
    assert ctrl.get_status()["queued"] == 0
    assert pair.go_state()["gateway_active"] == 0
    assert pair.go_queue()["providers"] in ({}, {"prov-a": []})

    summary = tally(mirror, "saturation")
    assert summary == {"total": 9, "matched": 9, "mismatched": 0,
                       "unverified": 0}, summary


# ---------------------------------------------------------------------------
# Scenario 2: foreground-during-background through the headroom reserve
# ---------------------------------------------------------------------------

def test_foreground_during_background_headroom(sidecar_factory):
    _, mirror = sidecar_factory(
        "--gateway-capacity", "4", "--foreground-reserve", "1",
        "--provider-cap", "0", "--max-queue-depth", "64",
        "--per-client-queue", "64")
    config = shared_admission_policy_config(make_config(
        max_concurrent_global=4, foreground_reserve=1))
    ctrl = AdmissionController(
        config, shared_budget=SharedAdmissionBudget.from_config(config))
    pair = ShadowPair(ctrl, mirror, "bg")
    for i in range(3):
        ticket, outcome = pair.decide(
            client="bg-c-%d" % i, priority=2)
        assert ticket is not None, "background %d refused early" % i
        assert outcome.match, outcome.as_dict()

    # The fourth background request waits in the bounded queue while the
    # global reserve is occupied. Foreground traffic can still use it.
    queued, outcome = pair.decide(client="bg-queued", priority=2)
    assert outcome.match, outcome.as_dict()
    assert queued is not None and outcome.python_verdict == "queued"
    foreground, outcome = pair.decide(client="fg-c", priority=1)
    assert foreground is not None and outcome.match

    assert ctrl.reject_queued(queued, "test_cleanup")
    queued_handle = next(
        handle for verdict, ticket, handle, _ in pair.held
        if verdict == "queued" and ticket is queued)
    assert mirror.track_cancel(queue_token=queued_handle)
    for verdict, ticket, handle, context in list(pair.held):
        if verdict == "admitted":
            ctrl.release(context[0], context[1], context[2], ticket=ticket)
            assert mirror.track_released(handle)

    summary = tally(mirror, "foreground-during-background")
    assert summary["mismatched"] == 0, summary
    assert summary["unverified"] == 0, summary


# ---------------------------------------------------------------------------
# Scenario 3: retry storms under the shared retry budget
# ---------------------------------------------------------------------------

def test_retry_storm_parity(sidecar_factory):
    _, mirror = sidecar_factory(
        "--gateway-capacity", "64", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "64")
    config = make_config(max_concurrent_global=64)
    budget = SharedAdmissionBudget.from_config(config)
    ctrl = AdmissionController(config, shared_budget=budget)
    pair = ShadowPair(ctrl, mirror, "retry")

    # Phase A: 10 initial admissions (retry allowance floor binds: 3).
    for _ in range(10):
        pair.decide(client="storm-c", provider="prov-a")

    # Phase B: retries bind the budget AFTER admission, exactly as the
    # coordinator does (_admit_retry_under_budget -> acquire_retry_slot).
    granted = 0
    for i in range(4):
        diag: Dict[str, Any] = {}
        ticket = ctrl.request_admission(
            "storm-c", 1, timeout=30.0, model="m",
            result_diagnostic=diag, provider="prov-a", account="acct-a")
        assert ticket is not None and ticket.is_set()
        slot = budget.acquire_retry_slot("prov-a")
        ident = pair._identity("storm-c", 1, "m", "prov-a", "acct-a",
                               "retry", i)
        if slot:
            granted += 1
            outcome = mirror.observe(ident, "admitted", "retry-slot")
            assert outcome.match, outcome.as_dict()
            handle = mirror.track_admitted(ident)
            assert handle
            pair.held.append(("admitted", ticket, handle,
                              ("storm-c", 1, "m")))
            pair.retry_slots.append("prov-a")
        else:
            ctrl.release("storm-c", 1, "m", ticket=ticket)
            outcome = mirror.observe(ident, "rejected",
                                     "retry_budget_exhausted")
            assert outcome.match, outcome.as_dict()
            assert outcome.go_reason == "RETRY_BUDGET_EXHAUSTED"
    assert granted == 3, granted

    # Phase C: storm — 20 more denied retries change nothing on either side.
    before = pair.go_state()
    for i in range(20):
        diag = {}
        ticket = ctrl.request_admission(
            "storm-c", 1, timeout=30.0, model="m",
            result_diagnostic=diag, provider="prov-a", account="acct-a")
        assert ticket is not None
        assert not budget.acquire_retry_slot("prov-a")
        ctrl.release("storm-c", 1, "m", ticket=ticket)
        ident = pair._identity("storm-c", 1, "m", "prov-a", "acct-a",
                               "retry", 100 + i)
        outcome = mirror.observe(ident, "rejected",
                                 "retry_budget_exhausted")
        assert outcome.match, outcome.as_dict()
    after = pair.go_state()
    assert after["gateway_active"] == before["gateway_active"]
    assert after["retry_held_gateway"] == 3, after

    # Cleanup: release retry slots exactly once, then all tickets.
    for prov in pair.retry_slots:
        budget.release_retry_slot(prov)
    pair.retry_slots.clear()
    for (v, t, h, c) in list(pair.held):
        ctrl.release(c[0], c[1], c[2], ticket=t)
        assert mirror.track_released(h)
    pair.held.clear()
    assert pair.go_state()["gateway_active"] == 0

    summary = tally(mirror, "retry-storm")
    assert summary["total"] == 10 + 4 + 20, summary
    assert summary["mismatched"] == 0 and summary["unverified"] == 0, summary


# ---------------------------------------------------------------------------
# Scenario 4: drain
# ---------------------------------------------------------------------------

def test_drain_parity(sidecar_factory):
    _, mirror = sidecar_factory(
        "--gateway-capacity", "4", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "4")
    ctrl = AdmissionController(make_config(max_concurrent_global=4))
    pair = ShadowPair(ctrl, mirror, "drain")

    pair.decide(client="drain-c")
    ctrl.set_draining(True)
    assert mirror.track_drain(True)
    ticket, outcome = pair.decide(client="drain-c")
    assert ticket is None and outcome.python_verdict == "rejected"
    assert outcome.go_verdict == "rejected", outcome.as_dict()
    assert outcome.go_reason == "DRAINING", outcome.as_dict()

    ctrl.set_draining(False)
    assert mirror.track_drain(False)
    ticket, outcome = pair.decide(client="drain-c")
    assert ticket is not None and outcome.match

    for (v, t, h, c) in list(pair.held):
        ctrl.release(c[0], c[1], c[2], ticket=t)
        assert mirror.track_released(h)
    pair.held.clear()

    summary = tally(mirror, "drain")
    assert summary["total"] == 3 and summary["mismatched"] == 0 \
        and summary["unverified"] == 0, summary


# ---------------------------------------------------------------------------
# Scenario 5: generation change
# ---------------------------------------------------------------------------

def test_generation_change_parity(sidecar_factory):
    _, mirror = sidecar_factory(
        "--gateway-capacity", "4", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "4")
    ctrl = AdmissionController(make_config(max_concurrent_global=4))
    pair = ShadowPair(ctrl, mirror, "gen")

    pair.decide(client="gen-c")
    pair.decide(client="gen-c")
    assert mirror.track_generation(2)
    mirror.note_runtime_generation(2)
    assert mirror.believed_epoch == 2

    # New epoch on both sides: parity holds.
    with ctrl._condition:
        ctrl._runtime_generation = 2
    ticket, outcome = pair.decide(client="gen-c")
    assert ticket is not None and outcome.match
    assert outcome.authority_epoch == 2, outcome.as_dict()

    # Python refuses the stale runtime generation. The sidecar's generation
    # update also advances its policy revision, so the pinned preview is a
    # valid but policy-skewed response, not parity evidence.
    stale = pair._identity("gen-c", 1, "m", "prov-a", "acct-a",
                           "initial", 99)
    stale["runtime_generation"] = 1
    stale["policy_generation"] = 1
    stale_diagnostic = {}
    stale_ticket = ctrl.request_admission(
        "gen-c", 1, timeout=30.0, model="m", provider="prov-a",
        account="acct-a", result_diagnostic=stale_diagnostic,
        runtime_generation=stale["runtime_generation"])
    assert stale_ticket is None
    assert stale_diagnostic["rejection_reason"] == "stale_runtime_generation"
    stale_outcome = mirror.observe(
        stale, "rejected", "stale_runtime_generation", policy_revision=1)
    assert stale_outcome.preview_response_valid, stale_outcome.as_dict()
    assert stale_outcome.comparison_state == concurrency_mirror.COMPARISON_POLICY_SKEW
    assert stale_outcome.match is False

    # An authority-epoch rollover fences stale Go handles. This is distinct
    # from the runtime-generation request check above; the Python tickets
    # remain owned by the controller that admitted them and are released
    # through that same owner.
    old_handles = [h for (v, t, h, c) in pair.held[:2]]
    assert mirror.track_released(old_handles[0], epoch=1) is False
    pair.controller.release("gen-c", 1, "m",
                            ticket=pair.held[0][1])  # succeeds: no fence

    summary = tally(mirror, "generation")
    assert summary["mismatched"] == 0, summary
    assert summary["unverified"] == 1, summary
    assert mirror.parity_summary()["policy_skew"] == 1


# ---------------------------------------------------------------------------
# Scenario 6: the real coordinator path end-to-end + hook integration
# ---------------------------------------------------------------------------

def test_coordinator_path_end_to_end(sidecar_factory):
    _, mirror = sidecar_factory(
        "--gateway-capacity", "2", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "2")
    ctrl = AdmissionController(make_config(
        max_concurrent_global=2, max_queue_size=2, max_queued_per_client=2))
    host = CoordinatorHost(ctrl)

    def entry():
        return RequestLogEntry()

    # Fast admit through _admit_request.
    fast = host._admit_request(entry(), "e2e-c", 1, "m", 5.0,
                               provider="prov-a")
    assert fast is not None
    # Second admit fills the controller (cap 2).
    second = host._admit_request(entry(), "e2e-c", 1, "m", 5.0,
                                 provider="prov-a")
    assert second is not None
    # Fast reject at saturation (short budget, no waiting).
    diag: Dict[str, Any] = {}
    assert host._admit_request(entry(), "e2e-c", 1, "m", 0.05,
                               provider="prov-a",
                               result_diagnostic=diag) is None

    # Queued then promoted via a releaser thread: the full coordinator
    # wait path.
    victim = ctrl.request_admission(
        "e2e-c", 1, timeout=30.0, model="m",
        result_diagnostic={}, provider="prov-a", account="acct-a")
    assert victim is not None and not victim.is_set()

    def releaser():
        time.sleep(0.2)
        ctrl.release("e2e-c", 1, "m", ticket=fast)
        time.sleep(0.2)
        ctrl.release("e2e-c", 1, "m", ticket=second)

    thread = threading.Thread(target=releaser, daemon=True)
    thread.start()
    got = host._admit_request(entry(), "e2e-c", 1, "m", 10.0,
                              provider="prov-a")
    thread.join(timeout=15)
    assert got is not None, "queued coordinator request never promoted"

    # Hook integration: note_reacquire_decision emits the fast ticket's
    # verdict to a live mirror without touching it, landing in the log.
    from gateway.runtime.capacity_authority import CapacityBinding
    holder = SimpleNamespace(client="hook-c", provider="prov-a",
                             account="acct-a", route_model="m",
                             target_key="", priority=1,
                             capacity_mode="shadow",
                             shadow_state_comparable=True)
    holder.shadow_capacity_request = CapacityBinding(
        provider_id="prov-a", account_id="acct-a", model_id="m",
        client_id="hook-c", runtime_generation=7).initial_request(
                logical_request_id="logical-hook-c", worker_id="worker-test",
                priority=1,
                deadline_unix_nano=time.time_ns() + 30_000_000_000,
                idempotency_key="hook-a1")
    out = concurrency_mirror.note_reacquire_decision(
        holder, fast, 1, {"rejection_reason": ""}, mirror=mirror)
    assert out is not None and out.verified and out.match, (
        out.as_dict() if out else None)
    # The queued-then-promoted decision classifies as queued (the
    # decision), even though the outcome admitted.
    assert concurrency_mirror.classify_python_ticket(
        got, {})[0] == "queued"
    tally(mirror, "coordinator-e2e")


# ---------------------------------------------------------------------------
# Scenario 7: the shadow never alters the Python decision
# ---------------------------------------------------------------------------

def test_shadow_failure_never_alters_python_decision():
    ctrl = AdmissionController(make_config(
        max_concurrent_global=1, max_queue_size=1, max_queued_per_client=1))
    dead = ConcurrencyMirror(socket_path="/nonexistent/shadow-fail.sock",
                             timeout_s=0.1)
    diag: Dict[str, Any] = {}
    t1 = ctrl.request_admission("fail-c", 1, timeout=5.0, model="m",
                                result_diagnostic=diag, provider="p")
    v1, _ = concurrency_mirror.classify_python_ticket(t1, diag)
    o1 = dead.observe({"logical_request_id": "x", "attempt_id": "a",
                       "attempt_kind": "initial", "client_id": "fail-c",
                       "provider_id": "p", "account_id": "", "environment": "",
                       "model_id": "m", "target_id": "", "workload_class":
                       "foreground", "priority": 1, "deadline_unix_nano": 0,
                       "runtime_generation": 1, "policy_generation": 1,
                       "idempotency_key": "k1"}, v1, "")
    t2 = ctrl.request_admission("fail-c", 1, timeout=5.0, model="m",
                                result_diagnostic={},
                                provider="p")
    v2, _ = concurrency_mirror.classify_python_ticket(t2, {})
    o2 = dead.observe({"logical_request_id": "y", "attempt_id": "b",
                       "attempt_kind": "initial", "client_id": "fail-c",
                       "provider_id": "p", "account_id": "", "environment": "",
                       "model_id": "m", "target_id": "", "workload_class":
                       "foreground", "priority": 1, "deadline_unix_nano": 0,
                       "runtime_generation": 1, "policy_generation": 1,
                       "idempotency_key": "k2"}, v2, "")
    assert (v1, v2) == ("admitted", "queued")
    assert not o1.verified and o1.go_verdict is None
    assert not o2.verified and o2.go_verdict is None
    assert dead.parity_summary()["unverified"] == 2
    ctrl.release("fail-c", 1, "m", ticket=t1)
    tally(dead, "fail-open")


# ---------------------------------------------------------------------------
# Mirror unit behavior (no sidecar)
# ---------------------------------------------------------------------------

def test_mirror_record_field_names():
    record = concurrency_mirror.build_mirror_record(
        {"logical_request_id": "lr", "attempt_id": "a",
         "attempt_kind": "retry", "client_id": "c", "provider_id": "p",
         "account_id": "ac", "environment": "e", "model_id": "m",
         "target_id": "t", "workload_class": "background", "priority": 2,
         "deadline_unix_nano": 0, "runtime_generation": 3,
         "policy_generation": 3, "idempotency_key": "k"},
        "queued", "admission_capacity", 7, 3)
    for field in concurrency_mirror.IDENTITY_FIELDS:
        assert field in record, field
    assert record["python_verdict"] == "queued"
    assert record["sequence"] == 7 and record["believed_epoch"] == 3
    # The record carries the published policy revision beside the epoch:
    # the two are different counters.
    assert record["believed_policy_revision"] == 3


class _RecordingMirror(ConcurrencyMirror):
    """A mirror that records the identity it was asked to observe."""

    def __init__(self) -> None:
        super().__init__(
            socket_path="/nonexistent/shadow-runtime-generation.sock",
            timeout_s=0.05)
        self.identities: List[Dict[str, Any]] = []

    def observe(self, identity, python_verdict, python_reason="", **kwargs):
        self.identities.append(dict(identity))
        return super().observe(identity, python_verdict, python_reason, **kwargs)


def _published_runtime(generation: int) -> SimpleNamespace:
    """A minimal runtime, as the publication seam sees it."""
    return SimpleNamespace(
        generation=SimpleNamespace(
            generation=generation,
            config=SimpleNamespace(batch_provider_profiles={}),
            environments={},
            controllers={},
            principal_resolver=None,
            credential_manager=None,
            model_router=None,
            provider_adapter=None,
            environment_adapters={},
            adapter_terminal_detection=False,
            operational_views=None,
            health_service=None,
            lifecycle_v2=False,
            accounting_service=None,
            uncertain_attempts=None,
        ),
        manager=None,
        audit_log=None,
    )


def test_the_gateway_reports_its_runtime_generation_to_the_mirror(monkeypatch):
    """The mirror's opaque tag is the gateway's runtime generation.

    The runtime generation belongs to the gateway's runtime publication:
    the gateway owns the number and reports it when it publishes, so the
    mirror's opaque correlation tag is the REAL generation instead of
    "unknown" (0). The tag stays opaque — the authority never compares
    it — so this changes what the tag SAYS, never what the authority
    does.
    """
    from gateway.runtime.publication import publish_runtime_to_handler
    from gateway.runtime.generation_publication import (
        GenerationPublicationCoordinator,
    )
    from gateway.runtime.publication_plan import GenerationPublicationPlan

    mirror = _RecordingMirror()
    monkeypatch.setattr(concurrency_mirror, "_mirror_singleton", mirror)

    # Nothing has been published yet: the tag is UNKNOWN, not invented.
    assert mirror.believed_runtime_generation == 0

    runtime = _published_runtime(7)
    publish_runtime_to_handler(runtime, SimpleNamespace())
    # Compatibility projection does not publish generation authority state.
    assert mirror.believed_runtime_generation == 0

    class RouteState:
        def sync_known_environments(self, routes):
            return {"known": set(routes)}

        def known_environments(self):
            return set()

    coordinator = GenerationPublicationCoordinator(runtime)
    coordinator.publish_generation_effects(
        runtime.generation,
        GenerationPublicationPlan(
            go_policy_required=False,
            previous_controllers={},
            external_credentials={},
            activate_health=lambda: (True, None, "ok"),
            route_state=RouteState(),
            known_routes=frozenset(),
            batch_provider_profiles={},
        ),
    )
    assert mirror.believed_runtime_generation == 7

    # The shadow hook carries that generation on the wire.
    from gateway.runtime.capacity_authority import CapacityBinding
    holder = SimpleNamespace(client="c", route_model="m", priority=1,
                              provider="p", account="a", target_key="t",
                              capacity_mode="shadow",
                              shadow_state_comparable=True)
    holder.shadow_capacity_request = CapacityBinding(
        provider_id="p", account_id="a", model_id="m", target_id="t",
        client_id="c", runtime_generation=7).initial_request(
            logical_request_id="logical-c", worker_id="worker-test",
            priority=1,
            deadline_unix_nano=time.time_ns() + 30_000_000_000,
            idempotency_key="c-a1")
    concurrency_mirror.note_reacquire_decision(holder, object(), 1, {})
    assert len(mirror.identities) == 1
    assert mirror.identities[0]["runtime_generation"] == 7


def test_mirror_compare_log_bounded():
    mirror = ConcurrencyMirror(socket_path="", max_log=3)
    for i in range(5):
        mirror.observe({"logical_request_id": "l%d" % i}, "admitted", "")
    assert len(mirror.compare_log()) == 3
    assert [r["sequence"] for r in mirror.compare_log()] == [3, 4, 5]


def test_mirror_counts_are_cumulative_and_report_eviction_and_incomparability():
    mirror = ConcurrencyMirror(socket_path="/nonexistent.sock", max_log=2)
    def vote(op, body, operation_id, **kwargs):
        if op == concurrency_mirror.OP_GET_CAPACITY:
            return True, {"policy_revision": 1}, ""
        return True, {"decision": "admitted", "reason": "", "epoch": 1,
                      "policy_revision": 1}, ""
    mirror._rpc = vote
    identity = {"logical_request_id": "logical", "attempt_id": "a1"}
    mirror.observe(identity, "admitted", "", state_comparable=False)
    mirror.observe(identity, "queued", "", state_comparable=False)
    mirror.observe(identity, "rejected", "", state_comparable=False)
    summary = mirror.parity_summary()
    assert summary["observed"] == summary["total"] == 3
    assert summary["unverified"] == 3
    assert summary["state_incomparable"] == 3
    assert summary["preview_responses"] == 3
    assert summary["comparable"] == 0
    assert summary["transport_failures"] == 0
    assert summary["protocol_failures"] == 0
    assert summary["diagnostic_records_evicted"] == 1
    assert summary["dropped_records"] == 1
    assert len(mirror.compare_log()) == 2


def test_shadow_qualification_window_ignores_diagnostic_ring_eviction():
    from gateway.runtime.operator_status import shadow_comparison_status

    mirror = ConcurrencyMirror(socket_path="/fake.sock", max_log=1)

    def vote(op, body, operation_id, **kwargs):
        if op == concurrency_mirror.OP_GET_CAPACITY:
            return True, {"policy_revision": 1}, ""
        return True, {"decision": "admitted", "reason": "admitted",
                      "epoch": 1, "policy_revision": 1}, ""

    mirror._rpc = vote
    baseline = mirror.counter_snapshot()
    identity = {"logical_request_id": "window", "attempt_id": "a1"}
    mirror.observe(identity, "admitted", "", state_comparable=True)
    mirror.observe(identity, "admitted", "", state_comparable=True)

    status = shadow_comparison_status(
        "shadow", mirror, qualification_baseline=baseline)
    window = status["qualification_window"]
    assert status["preview_integration_ready"] is True
    assert status["decision_parity_ready"] is True
    assert status["qualification_ready"] is True
    assert window["preview_integration_ready"] is True
    assert window["decision_parity_ready"] is True
    assert window["counters"]["matched"] == 2
    assert window["counters"]["diagnostic_records_evicted"] == 1


def test_shadow_qualification_window_refuses_a_restarted_mirror():
    from gateway.runtime.operator_status import shadow_comparison_status

    baseline = ConcurrencyMirror(socket_path="/fake.sock").counter_snapshot()
    replacement = ConcurrencyMirror(socket_path="/fake.sock")
    window = replacement.qualification_window(baseline)
    status = shadow_comparison_status(
        "shadow", replacement, qualification_baseline=baseline)
    assert window["valid"] is False
    assert window["reason"] == "mirror_process_changed"
    assert status["qualification_ready"] is False
    assert status["preview_integration_ready"] is False
    assert status["decision_parity_ready"] is False


@pytest.mark.parametrize("configured", ["nan", "inf", "0", "-1"])
def test_shadow_timeout_configuration_rejects_nonfinite_or_nonpositive(
        monkeypatch, configured):
    monkeypatch.setenv("LOCUS_CONCURRENCY_SHADOW_TIMEOUT_S", configured)
    mirror = ConcurrencyMirror(socket_path="/unused.sock")
    assert mirror._timeout_s == concurrency_mirror.DEFAULT_TIMEOUT_S


def test_environment_mirror_reloads_when_shadow_configuration_changes(monkeypatch):
    monkeypatch.setattr(concurrency_mirror, "_mirror_singleton", None)
    monkeypatch.setenv("LOCUS_CONCURRENCY_SHADOW_SOCKET", "/run/a.sock")
    monkeypatch.setenv("LOCUS_CONCURRENCY_SHADOW_TIMEOUT_S", "0.2")
    monkeypatch.setenv("LOCUS_CONCURRENCY_SHADOW_MAXLOG", "4")
    original = concurrency_mirror.get_mirror()
    assert original._socket_path == "/run/a.sock"
    assert original._max_log == 4

    monkeypatch.setenv("LOCUS_CONCURRENCY_SHADOW_SOCKET", "/run/b.sock")
    monkeypatch.setenv("LOCUS_CONCURRENCY_SHADOW_TIMEOUT_S", "0.4")
    monkeypatch.setenv("LOCUS_CONCURRENCY_SHADOW_MAXLOG", "8")
    reloaded = concurrency_mirror.get_mirror()
    assert reloaded is not original
    assert reloaded._socket_path == "/run/b.sock"
    assert reloaded._timeout_s == 0.4
    assert reloaded._max_log == 8


def test_shadow_observation_deadline_covers_revision_lookup_and_preview(
        tmp_path):
    sock_path = str(tmp_path / "slow-preview.sock")
    ready = threading.Event()
    server_errors = []

    def serve():
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            server.bind(sock_path)
            server.listen(2)
            server.settimeout(2)
            ready.set()
            for index in range(2):
                conn, _ = server.accept()
                with conn:
                    conn.settimeout(2)
                    header = conn.recv(4)
                    if len(header) != 4:
                        return
                    (size,) = struct.unpack(">I", header)
                    payload = b""
                    while len(payload) < size:
                        part = conn.recv(size - len(payload))
                        if not part:
                            return
                        payload += part
                    request = json.loads(payload.decode("utf-8"))
                    time.sleep(0.14 if index == 0 else 0.35)
                    body = ({"policy_revision": 1} if index == 0 else {
                        "decision": "admitted", "reason": "admitted",
                        "epoch": 1, "policy_revision": 1})
                    response = json.dumps({
                        "v": 1, "op": request["op"], "id": request["id"],
                        "ok": True, "body": body,
                    }).encode("utf-8")
                    try:
                        conn.sendall(struct.pack(">I", len(response)) + response)
                    except OSError:
                        pass
        except Exception as exc:
            server_errors.append(type(exc).__name__)
        finally:
            server.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert ready.wait(timeout=2)
    mirror = ConcurrencyMirror(socket_path=sock_path, timeout_s=0.2)
    started = time.monotonic()
    outcome = mirror.observe(
        {"logical_request_id": "bounded", "attempt_id": "a1"},
        "admitted", "")
    elapsed = time.monotonic() - started
    thread.join(timeout=1)

    assert elapsed < 0.32, elapsed
    assert outcome.preview_error == "timeout"
    summary = mirror.parity_summary()
    assert summary["transport_failures"] == 1
    assert summary["preview_responses"] == 0
    assert server_errors == []


def test_shadow_status_projection_rejects_empty_or_unverified_windows():
    from gateway.runtime.operator_status import shadow_comparison_status

    mirror = ConcurrencyMirror(socket_path="/nonexistent.sock", max_log=2)
    empty = shadow_comparison_status("shadow", mirror)
    assert empty["execution_authority"] == "python"
    assert empty["shadow_enabled"] is True
    assert empty["qualification_ready"] is False
    assert empty["preview_integration_ready"] is False
    assert empty["decision_parity_ready"] is False
    baseline = mirror.counter_snapshot()

    def preview(op, body, operation_id, **kwargs):
        if op == concurrency_mirror.OP_GET_CAPACITY:
            return True, {"policy_revision": 1}, ""
        return True, {"decision": "admitted", "reason": "admitted",
                      "epoch": 1, "policy_revision": 1}, ""

    mirror._rpc = preview
    mirror.observe({"logical_request_id": "l", "attempt_id": "a1"},
                   "admitted", "", state_comparable=False)
    unverified = shadow_comparison_status(
        "shadow", mirror, qualification_baseline=baseline)
    assert unverified["comparison"]["observed"] == 1
    assert unverified["comparison"]["unverified"] == 1
    assert unverified["qualification_ready"] is False
    assert unverified["preview_integration_ready"] is True
    assert unverified["decision_parity_ready"] is False
    assert unverified["comparison"]["transport_failures"] == 0


@pytest.mark.parametrize(
    ("ticket", "reason", "expected"),
    [(SimpleNamespace(_was_queued=False), "", "admitted"),
     (SimpleNamespace(_was_queued=True), "", "queued"),
     (None, "admission_capacity", "rejected")],
)
def test_initial_python_shadow_admission_observes_actual_decision(
        monkeypatch, ticket, reason, expected):
    from gateway.runtime.coordinator_credentials import (
        CoordinatorCredentialsMixin,
    )

    class CaptureMirror:
        enabled = True
        def __init__(self):
            self.observations = []
        def observe(self, identity, verdict, explanation, **kwargs):
            self.observations.append((dict(identity), verdict, kwargs))
            return None

    mirror = CaptureMirror()
    monkeypatch.setattr(concurrency_mirror, "_mirror_singleton", mirror)
    controller = SimpleNamespace(
        shared_budget=None,
        admission_diagnostic=lambda *args: {},
        get_status=lambda: {})
    event = ticket
    class Handler:
        def _ctl(self):
            return controller
        def _effective_queue_wait_seconds(self, requested, *, controller=None):
            return min(float(requested), 0.1)
        def _admit_request(self, *args, **kwargs):
            if event is None:
                kwargs["result_diagnostic"]["rejection_reason"] = reason
            observer = kwargs.get("decision_observer")
            if observer is not None:
                observer(SimpleNamespace(
                    verdict=expected, reason=reason,
                    queued=expected == "queued",
                    queue_entered_at_monotonic=1.0,
                    effective_deadline_monotonic_s=2.0,
                    runtime_generation=19,
                    capacity_snapshot={"active_upstream": 0, "queued": 0},
                ))
            return event

    host = SimpleNamespace(handler=Handler())
    generation = SimpleNamespace(
        generation=19, capacity_mode="shadow", config=SimpleNamespace())
    target = SimpleNamespace(
        provider="provider-x", account="account-y", environment="staging",
        model_id="executable-model", target_id="target-z",
        forwarded_path="/v1/chat/completions", endpoint="chat",
    )
    plan = SimpleNamespace(
        logical_request_id="logical-unique-1", generation=generation,
        route=SimpleNamespace(environment="staging", idempotency_key="idem"),
        target=target, target_model="executable-model",
        idempotency_key="idem", route_provider="provider-x")
    diagnostic = {}
    result = CoordinatorCredentialsMixin.acquire_admission(
        host, plan, client="same-client", priority=1,
        route_model="route-alias", timeout_s=5,
        log_entry=object(), result_diagnostic=diagnostic,
        credential_identity="opaque-slot-fingerprint")

    assert result[0] == ("rejected" if expected == "rejected" else "admitted")
    assert len(mirror.observations) == 1
    identity, verdict, kwargs = mirror.observations[0]
    assert verdict == expected
    assert identity["logical_request_id"] == "logical-unique-1"
    assert identity["attempt_id"] == "a1"
    assert identity["provider_id"] == "provider-x"
    assert identity["account_id"] == "account-y"
    assert identity["environment"] == "staging"
    assert identity["model_id"] == "executable-model"
    assert identity["target_id"]
    assert identity["credential_id"] == "opaque-slot-fingerprint"
    assert identity["worker_id"].startswith("gw-pid-")
    assert 0 < identity["deadline_unix_nano"] - time.time_ns() < 200_000_000
    assert kwargs["state_comparable"] is False
    context = kwargs["decision_context"]
    assert context["queued"] is (expected == "queued")
    assert context["runtime_generation"] == 19
    assert context["capacity_snapshot"]["active_upstream"] == 0


@pytest.mark.parametrize(
    ("queue_outcome", "admitted"),
    [("promoted", True), ("timed_out", False), ("cancelled", False)],
)
def test_initial_shadow_receipt_precedes_queue_lifecycle_outcome(
        queue_outcome, admitted):
    """Shadow records the initial queue decision before wait changes it."""
    from gateway.admission_coordinator import AdmissionCoordinator

    events = []
    decision_snapshot = {
        "active_upstream": 4,
        "queued": 2,
        "max_concurrent_global": 4,
    }
    ticket = SimpleNamespace(
        _was_queued=True,
        _queued_monotonic=time.monotonic(),
        _runtime_generation=23,
        _decision_capacity_snapshot=decision_snapshot,
        _admission_state="queued",
        _rejection_reason="",
        _released=False,
        is_set=lambda: True,
    )

    class Controller:
        _clock = staticmethod(time.monotonic)

        def request_admission(self, **kwargs):
            events.append("decision")
            assert kwargs["capture_decision_snapshot"] is True
            return ticket

        def get_status(self):
            return {"queued": 2, "active_upstream": 4}

        def wait_for_admission(self, received, **kwargs):
            assert received is ticket
            events.append("wait")
            ticket._admission_state = queue_outcome
            ticket._rejection_reason = (
                "admission_timeout" if queue_outcome == "timed_out"
                else "client_disconnected" if queue_outcome == "cancelled"
                else "")
            return admitted

    controller = Controller()

    class Host(AdmissionCoordinator):
        log_file_handle = None
        config = SimpleNamespace(log_enabled=False)

        def _log_admission_event(self, *args, **kwargs):
            return None

        def _effective_queue_wait_seconds(self, requested, *, controller=None):
            return float(requested)

        def _client_is_disconnected(self):
            return queue_outcome == "cancelled"

    receipt_list = []

    def observe(receipt):
        events.append("observe")
        receipt_list.append(receipt)

    entry = SimpleNamespace(
        entered_queue=False,
        queue_wait_ms=0.0,
        admission_wait_ms=0.0,
        admission_denied=False,
        admission_state="",
        queue_rejection_reason="",
        retry_admission_reason="",
    )
    AdmissionCoordinator._admit_request(
        Host(), entry, "client", 1, "model", timeout=1.0,
        result_diagnostic={}, controller=controller,
        decision_observer=observe,
    )

    assert events == ["decision", "observe", "wait"]
    assert len(receipt_list) == 1
    receipt = receipt_list[0]
    assert receipt.verdict == "queued"
    assert receipt.queued is True
    assert receipt.runtime_generation == 23
    assert dict(receipt.capacity_snapshot) == decision_snapshot
    assert receipt.reason == ""
    assert ticket._admission_state == queue_outcome


def test_shadow_retry_reuses_pinned_identity_and_distinct_attempt(monkeypatch):
    from gateway.runtime.capacity_authority import CapacityBinding
    from gateway.runtime.coordinator_admission import AdmissionHolder

    class CaptureMirror:
        enabled = True
        def __init__(self):
            self.observations = []
        def observe(self, identity, verdict, explanation, **kwargs):
            self.observations.append((dict(identity), verdict, kwargs))
            return None

    mirror = CaptureMirror()
    monkeypatch.setattr(concurrency_mirror, "_mirror_singleton", mirror)
    binding = CapacityBinding(
        provider_id="provider-x", account_id="account-y",
        environment="staging", model_id="executable-model",
        target_id="target-z", endpoint="/v1/chat/completions",
        credential_scope="opaque-slot", client_id="same-client",
        runtime_generation=19)
    initial = SimpleNamespace(_shadow_capacity_binding=binding,
                              _was_queued=False)
    def admit_retry(*args, **kwargs):
        ticket = SimpleNamespace(_was_queued=True)
        observer = kwargs.get("decision_observer")
        if observer is not None:
            observer(SimpleNamespace(
                verdict="queued", reason="", queued=True,
                queue_entered_at_monotonic=1.0,
                effective_deadline_monotonic_s=2.0,
                runtime_generation=19,
                capacity_snapshot={"active_upstream": 0, "queued": 1},
            ))
        return ticket

    class RetryHandler:
        _admit_request = staticmethod(admit_retry)
        def _effective_queue_wait_seconds(self, requested, *, controller=None):
            return min(float(requested), 0.1)

    handler = RetryHandler()
    holder = AdmissionHolder(
        handler, client="same-client", route_model="route-alias", priority=1,
        capacity_mode="shadow", logical_request_id="logical-unique-1")
    holder.attach(initial)
    holder.provider = "provider-x"
    holder.account = "account-y"
    holder.credential_identity = "opaque-slot"
    holder.target_key = "target-z"
    holder.endpoint = "/v1/chat/completions"
    result = holder.reacquire(timeout_s=5, wait_for_cooldown=False,
                              attempt=2, log_entry=object(),
                              result_diagnostic={})

    assert result is not None
    assert len(mirror.observations) == 1
    identity, verdict, kwargs = mirror.observations[0]
    assert verdict == "queued"
    assert identity["logical_request_id"] == "logical-unique-1"
    assert identity["attempt_id"] == "a2"
    assert identity["attempt_kind"] == "retry"
    assert 0 < identity["deadline_unix_nano"] - time.time_ns() < 200_000_000
    assert identity["provider_id"] == "provider-x"
    assert identity["account_id"] == "account-y"
    assert identity["environment"] == "staging"
    assert identity["model_id"] == "executable-model"
    assert identity["credential_id"] == "opaque-slot"
    assert identity["worker_id"].startswith("gw-pid-")
    assert kwargs["state_comparable"] is False
    assert kwargs["decision_context"]["queued"] is True


def test_shadow_decision_context_is_content_free_and_allowlisted():
    identity = {"logical_request_id": "logical", "attempt_id": "a1"}
    mirror = ConcurrencyMirror(socket_path="")
    mirror._socket_path = "/missing"
    outcome = concurrency_mirror.note_python_decision(
        mirror, identity, "admitted", decision_context={
            "queued": False,
            "queue_entered_at_monotonic": 3.0,
            "runtime_generation": 7,
            "capacity_snapshot": {"active_upstream": 2,
                                  "client": "secret-like-value"},
            "prompt": "must never enter diagnostics",
        })
    assert outcome is not None
    context = outcome.as_dict()["python_decision_context"]
    assert context == {
        "queued": False,
        "queue_entered_at_monotonic": 3.0,
        "runtime_generation": 7,
        "capacity_snapshot": {"active_upstream": 2},
    }


def test_mirror_version_mismatch_is_unverified(tmp_path):
    sock = str(tmp_path / "badver.sock")
    ready = threading.Event()

    def serve():
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            srv.bind(sock)
            srv.listen(4)
            srv.settimeout(5)
            ready.set()
            # The mirror asks for the published policy revision before it
            # votes, so the fake serves every connection it accepts.
            for _ in range(4):
                try:
                    conn, _ = srv.accept()
                except socket.timeout:
                    return
                with conn:
                    conn.settimeout(5)
                    hdr = conn.recv(4)
                    if len(hdr) < 4:
                        return
                    (n,) = struct.unpack(">I", hdr)
                    body = b""
                    while len(body) < n:
                        chunk = conn.recv(n - len(body))
                        if not chunk:
                            break
                        body += chunk
                    req = json.loads(body.decode("utf-8"))
                    resp = {"v": 99, "op": req.get("op"), "id": req.get("id"),
                            "ok": True, "body": {"decision": "admitted"}}
                    payload = json.dumps(resp).encode()
                    conn.sendall(struct.pack(">I", len(payload)) + payload)
        finally:
            try:
                srv.close()
            except Exception:
                pass

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert ready.wait(timeout=5)
    mirror = ConcurrencyMirror(socket_path=sock, timeout_s=2.0)
    outcome = mirror.observe({"logical_request_id": "v"}, "admitted", "")
    thread.join(timeout=5)
    assert not outcome.verified and outcome.go_verdict is None
    assert outcome.go_reason == "version_mismatch"


def test_mirror_disabled_is_noop():
    mirror = ConcurrencyMirror(socket_path="")
    assert not mirror.enabled
    outcome = mirror.observe({"logical_request_id": "d"}, "admitted", "")
    assert not outcome.verified and outcome.go_verdict is None
    assert mirror.track_admitted({}) is None
    assert mirror.track_drain(True) is False


# ---------------------------------------------------------------------------
# Filed discrepancies: xfail parity tests (fail while the gap exists)
# ---------------------------------------------------------------------------

def _retry_pair(sidecar_factory, tag: str, gw_cap: int):
    _, mirror = sidecar_factory(
        "--gateway-capacity", str(gw_cap), "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "64",
        "--per-client-queue", "64")
    config = make_config(max_concurrent_global=gw_cap)
    budget = SharedAdmissionBudget.from_config(config)
    ctrl = AdmissionController(config, shared_budget=budget)
    return ShadowPair(ctrl, mirror, tag), budget


def test_go_disc_01_retry_allowance_truncates_both_sides(sidecar_factory):
    """GO-DISC-01 (resolved): both sides truncate the scaled retry budget.

    Python used ceil (4 slots at 16 actives) while Go truncated (3).
    The formula is now truncation on both sides, so the 4th retry slot
    is refused by Python and by Go: verdicts agree.
    """
    pair, budget = _retry_pair(sidecar_factory, "disc01", 64)
    for _ in range(16):
        pair.decide(client="d1-c", provider="prov-a")
    for _ in range(3):
        assert budget.acquire_retry_slot("prov-a")
        ident = pair._identity("d1-c", 1, "m", "prov-a", "acct-a",
                               "retry", 0)
        assert pair.mirror.track_admitted(ident)
    # Truncated allowance at 16 actives is 3: the 4th slot is refused.
    assert budget.acquire_retry_slot("prov-a") is False
    ident = pair._identity("d1-c", 1, "m", "prov-a", "acct-a", "retry", 1)
    outcome = pair.mirror.observe(ident, "rejected", "retry-slot")
    TALLY.append(("GO-DISC-01", 1, int(outcome.match),
                  int(not outcome.match), 0))
    assert outcome.match, outcome.as_dict()


def test_go_disc_02_no_gateway_retry_gate_either_side(sidecar_factory):
    """GO-DISC-02 (resolved): neither side gates retries at gateway scope;
    both enforce provider-scoped retry budgets only. With two loaded
    providers the next retry is admitted on the provider that still has
    room, on both sides: verdicts agree.

    A bounded global retry share remains DEFERRED pending measurement
    (it must not suppress unrelated healthy traffic).
    """
    pair, budget = _retry_pair(sidecar_factory, "disc02", 64)
    for _ in range(12):
        pair.decide(client="d2-c", provider="prov-a")
    for _ in range(8):
        pair.decide(client="d2-c", provider="prov-b")
    for _ in range(3):
        assert budget.acquire_retry_slot("prov-a")
        ident = pair._identity("d2-c", 1, "m", "prov-a", "acct-a",
                               "retry", 0)
        assert pair.mirror.track_admitted(ident)
    assert budget.acquire_retry_slot("prov-b")
    ident = pair._identity("d2-c", 1, "m", "prov-b", "acct-a", "retry", 0)
    assert pair.mirror.track_admitted(ident)
    # Both sides enforce provider-scoped retry budgets only: prov-b still
    # has room, so the next retry is admitted by Python and by Go.
    assert budget.acquire_retry_slot("prov-b") is True
    ident = pair._identity("d2-c", 1, "m", "prov-b", "acct-a", "retry", 1)
    outcome = pair.mirror.observe(ident, "admitted", "retry-slot")
    TALLY.append(("GO-DISC-02", 1, int(outcome.match),
                  int(not outcome.match), 0))
    assert outcome.match, outcome.as_dict()


def test_go_disc_04_stale_generation_fencing(sidecar_factory):
    """GO-DISC-04 (resolved): both authorities fence stale generations."""
    _, mirror = sidecar_factory("--gateway-capacity", "4")
    ctrl = AdmissionController(make_config(max_concurrent_global=4))
    pair = ShadowPair(ctrl, mirror, "disc04")
    assert mirror.track_generation(2)
    mirror.note_runtime_generation(2)
    with ctrl._condition:
        ctrl._runtime_generation = 2
    stale = pair._identity("d4-c", 1, "m", "prov-a", "acct-a",
                           "initial", 1)
    stale["runtime_generation"] = 1
    stale["policy_generation"] = 1
    # The stale policy stamp is PINNED to expose the authority's installed
    # revision. Python's stale runtime fence is outside Go's opaque runtime
    # generation contract, so this vote cannot be claimed as parity.
    diagnostics = {}
    ticket = ctrl.request_admission(
        "d4-c", 1, timeout=30, model="m", provider="prov-a",
        account="acct-a", result_diagnostic=diagnostics,
        runtime_generation=stale["runtime_generation"])
    assert ticket is None
    assert diagnostics["rejection_reason"] == "stale_runtime_generation"
    outcome = mirror.observe(stale, "rejected", "stale_runtime_generation",
                              policy_revision=1)
    TALLY.append(("GO-DISC-04", 1, 0, 0, 1))
    assert outcome.preview_response_valid, outcome.as_dict()
    assert outcome.comparison_state == concurrency_mirror.COMPARISON_POLICY_SKEW
    assert outcome.match is False


def test_immediate_admission_and_release_parity(sidecar_factory):
    """LOC-D06: immediate admission and exact settlement back to idle."""
    _, mirror = sidecar_factory(
        "--gateway-capacity", "6", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "4")
    ctrl = AdmissionController(make_config(max_concurrent_global=6, max_queue_size=4))
    pair = ShadowPair(ctrl, mirror, "imm")

    for client, prov in (("c1", "prov-a"), ("c2", "prov-b"), ("c3", "prov-a")):
        ticket, outcome = pair.decide(client=client, provider=prov)
        assert ticket is not None
        assert outcome.python_verdict == "admitted"
        assert outcome.go_verdict == "admitted"
        assert outcome.match, outcome.as_dict()

    assert pair.go_state()["gateway_active"] == 3
    for _ in range(3):
        pair.release_admitted(0)
    assert ctrl.get_status()["queued"] == 0
    assert pair.go_state()["gateway_active"] == 0

    summary = tally(mirror, "immediate_admission")
    assert summary == {"total": 3, "matched": 3, "mismatched": 0, "unverified": 0}, summary


def test_queued_cancellation_and_remaining_promotion_parity(sidecar_factory):
    """LOC-D06: cancelling a queued request keeps Python and Go queue depth & promotion aligned."""
    _, mirror = sidecar_factory(
        "--gateway-capacity", "2", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "4",
        "--per-client-queue", "4")
    ctrl = AdmissionController(make_config(
        max_concurrent_global=2, max_queue_size=4, max_queued_per_client=4))
    pair = ShadowPair(ctrl, mirror, "cancel")

    # Fill capacity (2 admitted).
    for _ in range(2):
        ticket, outcome = pair.decide(client="can-c")
        assert ticket is not None and outcome.match and outcome.python_verdict == "admitted"

    # Queue 3 requests.
    queued_tickets = []
    for pos in range(3):
        ticket, outcome = pair.decide(client="can-c")
        assert ticket is not None and outcome.match and outcome.python_verdict == "queued"
        assert outcome.go_queue_position == pos
        queued_tickets.append(ticket)

    # Cancel the middle queued ticket (index 1 of queued) on both sides.
    mid_ticket = queued_tickets[1]
    for i, (v, t, h, c) in enumerate(list(pair.held)):
        if v == "queued" and t is mid_ticket:
            assert ctrl.reject_queued(t, "client_cancelled")
            assert mirror.track_cancel(queue_token=h)
            pair.held.pop(i)
            break
    else:
        raise AssertionError("middle queued ticket missing")

    # Both sides must now have queue depth 2.
    assert ctrl.get_status()["queued"] == 2
    assert sum(len(v) for v in pair.go_queue()["providers"].values()) == 2

    # Release one admitted slot: head (queued_tickets[0]) promotes on both sides.
    pair.release_admitted(0)
    assert pair.wait_promoted(queued_tickets[0]), "head did not promote after middle cancel"
    for i, (v, t, h, c) in enumerate(list(pair.held)):
        if t is queued_tickets[0]:
            resolved = mirror.track_resolve(c[3]["logical_request_id"])
            assert resolved is not None
            pair.held[i] = ("admitted", t, resolved[0], c[:3] + (
                dict(c[3], go_epoch=resolved[1]),))
            break
    assert ctrl.get_status()["queued"] == 1
    assert sum(len(v) for v in pair.go_queue()["providers"].values()) == 1

    # Clean up remaining queued + admitted back to zero.
    for (v, t, h, c) in list(pair.held):
        if v == "queued":
            assert ctrl.reject_queued(t, "test_cleanup")
            assert mirror.track_cancel(queue_token=h)
    for (v, t, h, c) in list(pair.held):
        if v == "admitted":
            ctrl.release(c[0], c[1], c[2], ticket=t)
            assert mirror.track_released(h)
    pair.held.clear()
    assert ctrl.get_status()["queued"] == 0
    assert pair.go_state()["gateway_active"] == 0

    summary = tally(mirror, "queued_cancellation")
    assert summary == {"total": 5, "matched": 5, "mismatched": 0, "unverified": 0}, summary


def test_capacity_contraction_parity(sidecar_factory):
    """LOC-D06: contracting capacity below active count holds new work until active < new cap."""
    from gateway.runtime.go_operator_client import GoOperatorAuthority

    sc, mirror = sidecar_factory(
        "--gateway-capacity", "4", "--foreground-reserve", "0",
        "--provider-cap", "0", "--max-queue-depth", "4",
        "--per-client-queue", "4")
    ctrl = AdmissionController(make_config(
        max_concurrent_global=4, max_queue_size=4, max_queued_per_client=4))
    pair = ShadowPair(ctrl, mirror, "contract")

    # Admit 4 requests under initial capacity 4.
    for _ in range(4):
        ticket, outcome = pair.decide(client="con-c")
        assert ticket is not None and outcome.match and outcome.python_verdict == "admitted"
    assert pair.go_state()["gateway_active"] == 4

    # Contract capacity to 2 on both Python and Go.
    with ctrl._condition:
        ctrl.config = make_config(
            max_concurrent_global=2, max_queue_size=4, max_queued_per_client=4)
    op = GoOperatorAuthority(socket_path=sc.sock, timeout_s=2.0)
    published = op.publish_snapshot_policy({
        "gateway_capacity": 2,
        "foreground_reserve": 0,
        "max_concurrent_background": 0,
        "provider_caps": {},
        "account_caps": {},
        "model_caps": {},
        "credential_caps": {},
        "target_caps": {},
        "client_caps": {},
        "default_provider_cap": 0,
        "default_model_cap": 0,
        "default_credential_cap": 0,
        "default_client_cap": 0,
        "max_queue_depth": 4,
        "per_client_queue_limit": 4,
        "max_queued_total": 64,
        "max_partitions": 64,
        "aging_step": 30_000_000_000,
        "tombstone_ttl": 300_000_000_000,
        "retry_percent": 20.0,
        "retry_min_floor": 3,
        "max_deadline_ahead": 600_000_000_000,
    })
    new_rev = int(published["policy_revision"])
    mirror._policy_revision = new_rev

    # 5th request must queue on both sides (4 active >= 2 contracted cap).
    q_ticket, q_outcome = pair.decide(client="con-c")
    assert q_ticket is not None
    assert q_outcome.python_verdict == "queued"
    assert q_outcome.go_verdict == "queued"
    assert q_outcome.match, q_outcome.as_dict()

    # Releasing 2 slots drops active 4 -> 2, still at cap (2 == 2): must NOT promote yet.
    pair.release_admitted(0)
    pair.release_admitted(0)
    assert ctrl.get_status()["queued"] == 1
    assert pair.go_state()["gateway_active"] == 2
    assert sum(len(v) for v in pair.go_queue()["providers"].values()) == 1

    # Releasing 1 more slot drops active 2 -> 1 (< 2): head promotes on both sides!
    pair.release_admitted(0)
    assert pair.wait_promoted(q_ticket), "head did not promote once active dropped below contracted cap"
    for i, (v, t, h, c) in enumerate(list(pair.held)):
        if t is q_ticket:
            resolved = mirror.track_resolve(c[3]["logical_request_id"])
            assert resolved is not None
            pair.held[i] = ("admitted", t, resolved[0], c[:3] + (
                dict(c[3], go_epoch=resolved[1]),))
            break
    assert ctrl.get_status()["queued"] == 0
    assert pair.go_state()["gateway_active"] == 2

    # Release all remaining admitted slots back to idle.
    for (v, t, h, c) in list(pair.held):
        if v == "admitted":
            ctrl.release(c[0], c[1], c[2], ticket=t)
            assert mirror.track_released(h)
    pair.held.clear()
    assert pair.go_state()["gateway_active"] == 0

    summary = tally(mirror, "capacity_contraction")
    assert summary == {"total": 5, "matched": 5, "mismatched": 0, "unverified": 0}, summary


def test_zz_shadow_summary():
    """Closing tally: every scenario's pass counts in one place."""
    total = matched = mismatched = unverified = 0
    lines = []
    for scenario, t, m, mm, u in TALLY:
        total += t
        matched += m
        mismatched += mm
        unverified += u
        lines.append("  %-32s total=%-4d matched=%-4d mismatched=%-3d "
                     "unverified=%-3d" % (scenario, t, m, mm, u))
    print("\nSHADOW PARITY TALLY\n" + "\n".join(lines) +
          "\n  TOTAL mirrored=%d matched=%d mismatched(filed)=%d "
          "unverified=%d" % (total, matched, mismatched, unverified))
    filed = sum(1 for s, _, _, _, _ in TALLY if s.startswith("GO-DISC"))
    assert filed == 3, TALLY
