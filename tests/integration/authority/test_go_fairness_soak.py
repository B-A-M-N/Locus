"""Multi-provider fairness soak against a live concurrencyd sidecar.

Real sidecar IPC only (real GoCapacityAuthority + real Unix-socket
sidecar built from ./concurrency). No stubs, no synthetic authority.

Setup: sidecar ``--gateway-capacity 64 --provider-cap 2`` so provider
A scopes and provider B scopes each admit at most 2 concurrent grants.
Account/model/credential scopes are composite per provider in the
engine (GO-DISC-02): ``(prov-a, acct-a, m-a, cred-a)`` and
``(prov-b, acct-b, m-b, cred-b)`` never share a limit.

Phase 1: saturate A with 2 long-held grants; a 3rd A acquire queues
(proves A is full) and is then cancelled.
Phase 2: B still admits 2 concurrent grants (no cross-provider
starvation / head-of-line blocking).
Phase 3: two threads race the SAME immutable attempt (same logical
request id + idempotency key + attempt id) on a fresh provider-C
scope through one shared client: exactly one live grant between them
(the loser replays the live handle, never a second permit; the
server dedupes the triple onto one reservation).
Phase 4: release everything; sidecar reports active==0 and queued==0.
"""


from __future__ import annotations

import os
import subprocess
import tempfile
import threading
import time
import uuid

import pytest

from gateway.runtime.capacity_authority import CapacityRequest
from gateway.runtime.go_capacity_authority import GoCapacityAuthority

#: The daemon refuses to bind without an explicit operator
#: authorization policy (production security default). These tests
#: run the sidecar under a single test UID, so they pass the explicit
#: test-only opt-in. This does NOT relax the production default: a
#: real deployment must name its operator service identities via
#: --operator-uids (or configure distinct --worker-uids).
TEST_ONLY_OPERATOR_ARGS = ["--allow-inferred-operators"]

CONCURRENCY_DIR = os.path.join(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")),
                               "concurrency")

_binary_path = None
_binary_lock = threading.Lock()


def _binary(tmp_factory) -> str:
    global _binary_path
    with _binary_lock:
        if _binary_path and os.path.exists(_binary_path):
            return _binary_path
        out = os.path.join(str(tmp_factory.getbasetemp()), "concurrencyd")
        proc = subprocess.run(
            ["go", "build", "-o", out, "./cmd/concurrencyd"],
            cwd=CONCURRENCY_DIR, capture_output=True, text=True,
            timeout=300)
        assert proc.returncode == 0, \
            "go build concurrencyd failed:\n%s" % proc.stderr[-2000:]
        _binary_path = out
        return out


class _LiveSidecar:
    def __init__(self, binary: str, sock: str, args):
        # Unix socket paths are capped (~107 bytes on Linux); bind
        # through a short hashed dir derived from the requested path.
        import hashlib as _hl
        short = os.path.join(
            tempfile.gettempdir(),
            "locus-%s" % _hl.sha1(
                sock.encode()).hexdigest()[:12])
        os.makedirs(short, exist_ok=True)
        sock = os.path.join(short, os.path.basename(sock))
        try:
            if os.path.exists(sock):
                os.unlink(sock)
        except OSError:
            pass
        self.sock = sock
        self.proc = subprocess.Popen(
            [binary, "--socket", sock] + TEST_ONLY_OPERATOR_ARGS
            + list(args),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self._wait_ready()

    def _wait_ready(self) -> None:
        probe = GoCapacityAuthority(socket_path=self.sock, timeout_s=0.2)
        deadline = time.time() + 10.0
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(
                    "concurrencyd exited rc=%s" % self.proc.returncode)
            try:
                probe.snapshot()
                return
            except Exception:
                time.sleep(0.05)
        raise AssertionError("sidecar not ready")

    def stop(self) -> None:
        try:
            self.proc.terminate()
            self.proc.wait(timeout=5)
        except Exception:
            try:
                self.proc.kill()
            except Exception:
                pass


def _req(provider: str, logical: str, attempt: str = "a1",
         client: str = "fair-c") -> CapacityRequest:
    tag = provider.rsplit("-", 1)[-1]
    return CapacityRequest(
        logical_request_id=logical,
        attempt_id=attempt,
        attempt_kind="initial",
        client_id=client,
        provider_id=provider,
        account_id="acct-%s" % tag,
        environment="",
        model_id="m-%s" % tag,
        workload_class="foreground",
        priority=1,
        idempotency_key="k-%s-%s" % (logical, attempt),
        credential_scope="cred-%s" % tag,
    )


def _active_queued(go: GoCapacityAuthority):
    snap = go.snapshot().detail
    return int(snap.get("active", -1)), int(snap.get("queued", -1))


def test_go_fairness_soak_no_starvation_single_permit(
        tmp_path_factory, tmp_path):
    """A-full must not starve B; a raced immutable attempt grants once."""
    t_all = time.monotonic()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "fair-soak.sock")
    sidecar = _LiveSidecar(binary, sock, [
        "--gateway-capacity", "64", "--provider-cap", "2"])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        run = uuid.uuid4().hex[:8]

        # -- Phase 1: saturate provider A (2 long-held grants) --
        t0 = time.monotonic()
        a1 = go.acquire(_req("prov-a", "fair-%s-a1" % run))
        assert a1.verdict == "admitted", a1
        a2 = go.acquire(_req("prov-a", "fair-%s-a2" % run))
        assert a2.verdict == "admitted", a2
        assert a1.reservation_id and a2.reservation_id
        assert a1.reservation_id != a2.reservation_id
        # A is full: a 3rd A acquire queues instead of admitting.
        a3_req = _req("prov-a", "fair-%s-a3" % run)
        a3 = go.acquire(a3_req)
        assert a3.verdict == "queued", a3
        assert a3.queue_token
        active, queued = _active_queued(go)
        assert (active, queued) == (2, 1), (active, queued)
        d1 = time.monotonic() - t0

        # -- Phase 2: provider B admits 2 concurrent grants anyway --
        t0 = time.monotonic()
        b1 = go.acquire(_req("prov-b", "fair-%s-b1" % run))
        assert b1.verdict == "admitted", b1
        b2 = go.acquire(_req("prov-b", "fair-%s-b2" % run))
        assert b2.verdict == "admitted", b2
        assert b1.reservation_id != b2.reservation_id
        active, queued = _active_queued(go)
        assert (active, queued) == (4, 1), (active, queued)
        d2 = time.monotonic() - t0

        # Withdraw the phase-1 A waiter: queue returns to zero while
        # the 4 long-held grants stay live.
        out = go.cancel(a3_req, ticket=a3.ticket)
        assert out.removed == 1, out
        active, queued = _active_queued(go)
        assert (active, queued) == (4, 0), (active, queued)

        # -- Phase 3: two threads race one immutable attempt --
        # Fresh provider-C scope (free capacity) through the ONE shared
        # client, so the live-handle map covers the race: exactly one
        # live grant between the threads.
        t0 = time.monotonic()
        race_logical = "fair-%s-race" % run
        gate = threading.Barrier(2)
        results = {}

        def _race(i: int):
            try:
                gate.wait(timeout=10)
                results[i] = ("ok", go.acquire(
                    _req("prov-c", race_logical, attempt="a1")))
            except Exception as exc:  # noqa: BLE001 - recorded, asserted below
                results[i] = ("err", exc)

        threads = [threading.Thread(target=_race, args=(i,), daemon=True)
                   for i in (0, 1)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        assert len(results) == 2, results
        assert all(v[0] == "ok" for v in results.values()), results
        rsv_ids = {v[1].reservation_id for v in results.values()}
        assert rsv_ids != {""}, results
        assert len(rsv_ids) == 1, \
            "raced attempt took %d permits, want exactly 1" % len(rsv_ids)
        for _, res in results.values():
            assert res.verdict == "admitted", res
        active, queued = _active_queued(go)
        assert (active, queued) == (5, 0), (active, queued)
        d3 = time.monotonic() - t0

        # -- Phase 4: release everything; sidecar drains to zero --
        t0 = time.monotonic()
        seen = set()
        for res in (a1, a2, b1, b2,
                    results[0][1], results[1][1]):
            rid = res.reservation_id
            if rid in seen:
                continue  # racer loser shares the one live ticket
            seen.add(rid)
            out = go.release(res.ticket)
            assert out.settled, (rid, out)
        assert len(seen) == 5, seen  # 2A + 2B + 1 raced grant
        deadline = time.monotonic() + 5.0
        active, queued = _active_queued(go)
        while (active, queued) != (0, 0) and time.monotonic() < deadline:
            time.sleep(0.05)
            active, queued = _active_queued(go)
        assert (active, queued) == (0, 0), (active, queued)
        d4 = time.monotonic() - t0

        print("\n[fairness-soak] phase1 A-saturate: 2 admitted + "
              "1 queued in %.3fs" % d1)
        print("[fairness-soak] phase2 B-independent: 2 admitted "
              "in %.3fs" % d2)
        print("[fairness-soak] phase3 race: 1 reservation %s shared "
              "by 2 threads in %.3fs" % (next(iter(rsv_ids))[:16], d3))
        print("[fairness-soak] phase4 drain: active=0 queued=0 "
              "in %.3fs (total %.3fs)"
              % (d4, time.monotonic() - t_all))
    finally:
        sidecar.stop()
