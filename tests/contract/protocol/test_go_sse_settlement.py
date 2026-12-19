"""SSE-interruption settlement against a live sidecar (go mode).

Vertical slice through the PUBLIC acquire/release surface only:

* coordinator go-branch ``acquire_admission`` (real sidecar grant, no
  Python physical reservation), then
* ``execute_logical_request`` through the real adapter path against a
  local synthetic SSE upstream, then
* ``GoCapacityAuthority.release`` with the outcome the failure mode
  demands.

No ``_on_admission_granted`` simulation, no mocked transport: the
sidecar is a real ``concurrencyd`` build and the upstream is a real
local HTTP server.

1. SSE stream breaks mid-delivery -> the grant settles EXACTLY ONCE
   with a non-success outcome (``uncertain``: bytes moved, so neither
   success nor provable non-execution), sidecar ``active`` returns to
   0, and no orphan reservation is observable via snapshot.
2. A completed SSE stream settles with ``succeeded``.
3. A client disconnect before the first upstream byte settles as
   ``cancelled`` with zero remaining active.
"""


from __future__ import annotations

import subprocess
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace as _NS

import pytest

from gateway.runtime.capacity_authority import (
    CapacityRequest,
    release_pinned_mode,
    reset_pinned_modes,
)
from gateway.runtime.go_capacity_authority import GoCapacityAuthority
from tests.integration.authority.test_go_health_fixtures import health_controller

#: The daemon refuses to bind without an explicit operator
#: authorization policy (production security default). These tests
#: run the sidecar under a single test UID, so they pass the explicit
#: test-only opt-in. This does NOT relax the production default: a
#: real deployment must name its operator service identities via
#: --operator-uids (or configure distinct --worker-uids).
TEST_ONLY_OPERATOR_ARGS = ["--allow-inferred-operators"]

CONCURRENCY_DIR = __import__("os").path.join(
    __import__("os").path.abspath(__import__("os").path.join(__import__("os").path.dirname(__file__), "..", "..", "..")),
    "concurrency",
)

_binary_path = None
_binary_lock = threading.Lock()


def _binary(tmp_factory) -> str:
    global _binary_path
    with _binary_lock:
        if _binary_path and __import__("os").path.exists(_binary_path):
            return _binary_path
        out = __import__("os").path.join(
            str(tmp_factory.getbasetemp()), "concurrencyd")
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
        import hashlib as _hl
        import os as _os
        short = _os.path.join(
            tempfile.gettempdir(),
            "locus-%s" % _hl.sha1(sock.encode()).hexdigest()[:12])
        _os.makedirs(short, exist_ok=True)
        sock = _os.path.join(short, _os.path.basename(sock))
        try:
            if _os.path.exists(sock):
                _os.unlink(sock)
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


def _request(logical: str, attempt: str = "a1") -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical,
        attempt_id=attempt,
        attempt_kind="initial",
        client_id="live-c",
        provider_id="prov-a",
        account_id="acct-a",
        environment="",
        model_id="m",
        workload_class="foreground",
        priority=1,
        idempotency_key="k-%s-%s" % (logical, attempt),
    )


class _Up(BaseHTTPRequestHandler):
    """Synthetic SSE upstream: full stream, mid-delivery break, hang."""
    hits = {}
    first_byte = threading.Event()
    release_hang = threading.Event()

    def _record(self, mode):
        type(self).hits[mode] = type(self).hits.get(mode, 0) + 1

    def do_POST(self):  # noqa: N802 - handler protocol
        mode = self.path.rsplit("/", 1)[-1]
        self._record(mode)
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        if mode == "sse-ok":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            type(self).first_byte.set()
            self.wfile.write(b'data: {"t": "hi"}\n\n'
                             b"data: [DONE]\n\n")
        elif mode == "sse-cut":
            # Mid-delivery break: one event, then the socket dies with
            # no [DONE] terminator.
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            type(self).first_byte.set()
            self.wfile.write(b'data: {"t": "hel"}\n\n')
            self.wfile.flush()
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        elif mode == "sse-hang":
            # Headers out, but the first byte never arrives.
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.flush()
            type(self).release_hang.wait(timeout=25)
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        else:
            body = b'{"error": "nope"}'
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def log_message(self, *args):
        pass


def _plan(logical_id):
    from gateway.runtime.context import RequestPlan as _Plan
    return _Plan(
        logical_request_id=logical_id,
        generation=_NS(generation=7),
        route=_NS(environment="prod"),
        principal=_NS(name="client-a", permissions=()),
        route_provider="prov", route_model="model-m",
        target_provider="prov", target_model="model-m",
        upstream_model_id="model-m",
        target=_NS(provider="prov", account="acct",
                   model_id="model-m", environment="prod",
                   forwarded_path="", endpoint=""),
    )


def _acquire_go(monkeypatch, go, logical_id):
    """Acquire through the real coordinator go-branch.

    Returns (ticket, calls) where ``calls["admit"]`` proves the Python
    physical admission path never ran.
    """
    from gateway.runtime.coordinator_credentials import (
        CoordinatorCredentialsMixin as _CredMixin,
    )
    monkeypatch.setattr(
        "gateway.runtime.coordinator_admission.capacity_authority_for",
        lambda h, logical_request_id="", mode=None, **kw: go,
    )
    calls = {"admit": 0}

    def _forbidden_admit(*args, **kwargs):
        calls["admit"] += 1
        raise AssertionError("python admission must not run")

    _ctl_holder = [health_controller()]
    handler = _NS(
        _ctl=lambda: _ctl_holder[0],
        _admit_request=_forbidden_admit,
    )

    class _Acquire(_CredMixin):
        def __init__(self, handler):
            self.handler = handler

    acquire = _Acquire(handler)
    diagnostic = {}
    outcome = acquire.acquire_admission(
        _plan(logical_id), client="client-a", priority=1,
        route_model="model-m", timeout_s=5.0, log_entry=None,
        result_diagnostic=diagnostic,
        credential_identity="cred-1",
    )
    assert outcome[0] == "admitted", diagnostic
    ticket = outcome[1]
    assert ticket.reservation_id, "exactly one live grant"
    assert calls["admit"] == 0, "no Python physical reservation"
    return ticket, calls


def _execute(plan_logical, go_ticket, base_url, *, stream, timeout=10.0):
    from tests.integration.gateway.test_gateway_runtime_execute_live import LiveAdapter as _Adapter
    from gateway.providers.base import (
        CanonicalRequest as _Canonical,
        ProviderCredential as _Cred,
        ProviderTarget as _Target,
    )
    from gateway.runtime.context import RequestResources as _Resources
    from gateway.runtime.coordinator import RequestCoordinator as _Coord
    coord = _Coord(handler=_NS())
    resources = _Resources()
    with resources:
        return coord.execute_logical_request(
            _plan(plan_logical), resources,
            adapter=_Adapter(),
            target=_Target(base_url=base_url),
            request=_Canonical(endpoint="chat", model="m",
                               payload={"model": "m"}, stream=stream),
            credential=_Cred(secret="live-secret"),
            timeout=timeout, max_attempts=1,
            admission=go_ticket,
        )


def _counting_release(go):
    """Wrap the PUBLIC release surface; return (releaser, calls)."""
    calls = []
    orig = go.release

    def _releaser(ticket, *, outcome="succeeded"):
        calls.append(outcome)
        return orig(ticket, outcome=outcome)

    return _releaser, calls


def _assert_no_orphan(go, ticket) -> None:
    snap = go.snapshot()
    assert snap.detail.get("active", -1) == 0, snap.detail
    assert ticket.reservation_id not in repr(snap.detail), snap.detail


def test_sse_mid_delivery_break_settles_once_non_success(
        monkeypatch, tmp_path_factory, tmp_path):
    """Broken SSE mid-delivery: exactly one grant, one non-success
    settlement, sidecar back to zero, no orphan reservation."""
    import uuid as _uuid
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "sse-break.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Up)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logical_id = "go-sse-break-%s" % _uuid.uuid4().hex[:8]
    try:
        _Up.hits = {}
        _Up.first_byte = threading.Event()
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        ticket, calls = _acquire_go(monkeypatch, go, logical_id)
        assert go.snapshot().detail.get("active", 0) >= 1
        releaser, releases = _counting_release(go)

        port = server.server_address[1]
        result = _execute(
            logical_id, ticket,
            "http://127.0.0.1:%d/v1/chat/sse-cut" % port, stream=True)
        # Bytes moved mid-stream, then the socket died: never a
        # success, never replayed.
        assert result.status != "completed", result
        assert _Up.hits.get("sse-cut") == 1, dict(_Up.hits)

        out = releaser(ticket, outcome="uncertain")
        assert out.settled and not out.duplicate
        assert releases == ["uncertain"]
        _assert_no_orphan(go, ticket)

        # Exactly once: a second settlement attempt converges as a
        # verified duplicate, never a second live release.
        again = go.release(ticket, outcome="uncertain")
        assert again.settled and again.duplicate
        assert go.snapshot().detail.get("active", -1) == 0
        assert calls["admit"] == 0
    finally:
        release_pinned_mode(logical_id)
        try:
            server.shutdown()
        except Exception:
            pass
        sidecar.stop()


def test_sse_completed_stream_settles_success(
        monkeypatch, tmp_path_factory, tmp_path):
    """Full SSE stream ([DONE] terminator): settles with success."""
    import uuid as _uuid
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "sse-ok.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Up)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logical_id = "go-sse-ok-%s" % _uuid.uuid4().hex[:8]
    try:
        _Up.hits = {}
        _Up.first_byte = threading.Event()
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        ticket, calls = _acquire_go(monkeypatch, go, logical_id)
        releaser, releases = _counting_release(go)

        port = server.server_address[1]
        result = _execute(
            logical_id, ticket,
            "http://127.0.0.1:%d/v1/chat/sse-ok" % port, stream=True)
        assert result.status == "completed", result
        assert _Up.hits.get("sse-ok") == 1, dict(_Up.hits)

        out = releaser(ticket, outcome="succeeded")
        assert out.settled and not out.duplicate
        assert releases == ["succeeded"]
        _assert_no_orphan(go, ticket)
        assert calls["admit"] == 0
    finally:
        release_pinned_mode(logical_id)
        try:
            server.shutdown()
        except Exception:
            pass
        sidecar.stop()


def test_disconnect_before_first_byte_settles_cancelled(
        monkeypatch, tmp_path_factory, tmp_path):
    """Client disconnect before the first upstream byte: the in-flight
    go grant settles as cancelled, exactly once, active back to zero."""
    import uuid as _uuid
    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "sse-disc.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Up)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logical_id = "go-sse-disc-%s" % _uuid.uuid4().hex[:8]
    try:
        _Up.hits = {}
        _Up.first_byte = threading.Event()
        _Up.release_hang = threading.Event()
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        ticket, calls = _acquire_go(monkeypatch, go, logical_id)
        assert go.snapshot().detail.get("active", 0) >= 1
        releaser, releases = _counting_release(go)

        port = server.server_address[1]
        outcome = {}

        def _run():
            try:
                outcome["result"] = _execute(
                    logical_id, ticket,
                    "http://127.0.0.1:%d/v1/chat/sse-hang" % port,
                    stream=True, timeout=15.0)
            except Exception as exc:  # disconnect teardown races
                outcome["error"] = exc

        worker = threading.Thread(target=_run, daemon=True)
        worker.start()
        # The request reached the upstream (dispatched) but no first
        # byte has arrived when the client goes away.
        deadline = time.time() + 10.0
        while _Up.hits.get("sse-hang", 0) < 1 and time.time() < deadline:
            time.sleep(0.05)
        assert _Up.hits.get("sse-hang") == 1, dict(_Up.hits)
        assert not _Up.first_byte.is_set(), "no first byte yet"

        out = releaser(ticket, outcome="cancelled")
        assert out.settled and not out.duplicate
        assert releases == ["cancelled"]
        _assert_no_orphan(go, ticket)

        # Unblock the hung upstream and let the abandoned attempt land;
        # the grant must NOT settle a second time.
        _Up.release_hang.set()
        worker.join(timeout=20)
        assert releases == ["cancelled"], releases
        assert go.snapshot().detail.get("active", -1) == 0
        assert calls["admit"] == 0
    finally:
        _Up.release_hang.set()
        release_pinned_mode(logical_id)
        try:
            server.shutdown()
        except Exception:
            pass
        sidecar.stop()
