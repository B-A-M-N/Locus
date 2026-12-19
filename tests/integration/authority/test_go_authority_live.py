"""Live milestone: one request through the real sidecar (no mocks).

Builds concurrencyd, starts it on a private socket, and drives the
real GoCapacityAuthority through acquire -> wait_grant -> release for
both the admitted fast path and the queued-then-promoted path. No
synthetic upstreams, no provider traffic — only the capacity plane.
"""


from __future__ import annotations

import os
import subprocess
import tempfile
import threading
import time

import pytest

from gateway.runtime.capacity_authority import CapacityRequest
from gateway.runtime.go_capacity_authority import GoCapacityAuthority
from gateway.runtime.go_operator_client import GoOperatorAuthority


def _operator_client(worker_client):
    """The OPERATOR-role client for the same sidecar.

    The drain is an operator-role operation: the worker role never
    performs it.
    """
    return GoOperatorAuthority(
        socket_path=getattr(worker_client, "socket_path", "") or "",
        timeout_s=getattr(worker_client, "_timeout_s", 2.0))


def test_the_worker_role_exposes_no_operator_operation():
    """The worker client cannot perform the authority's own mutations.

    The role split is a property of the client, not of the caller:
    the worker role has no drain, no policy publication and no
    recovery reconcile, so no code path can reach them by accident.
    """
    for name in ("set_drain", "publish_policy", "prepare_policy",
                 "activate_policy", "publish_snapshot_policy",
                 "reconcile"):
        assert not hasattr(GoCapacityAuthority, name), name
        assert hasattr(GoOperatorAuthority, name), name
from tests.integration.authority.test_go_health_fixtures import health_controller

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
        # Unix socket paths are capped (~107 bytes on Linux); pytest
        # tmp dirs named after long tests can exceed that. Always bind
        # through a short hashed dir derived deterministically from
        # the requested path, so a restart on the same requested path
        # reuses the same bound socket. Clients must dial sidecar.sock
        # (connect() enforces the length before resolving symlinks, so
        # a symlink at the long path does NOT help). The snapshot file
        # path is unaffected (regular files have no such limit).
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
        dbg = os.environ.get("LIVE_SIDECAR_DEBUG", "")
        if dbg:
            self._dbg = open(dbg, "ab")
            self.proc = subprocess.Popen(
                [binary, "--socket", sock] + TEST_ONLY_OPERATOR_ARGS
                + list(args),
                stdout=self._dbg, stderr=subprocess.STDOUT)
        else:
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


def test_live_single_request_admit_release(tmp_path_factory, tmp_path):
    """Admitted fast path: acquire -> release, counters return to zero."""
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live1.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "2"])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        acquired = go.acquire(_request("live-admit-1"))
        assert acquired.verdict == "admitted", acquired
        assert acquired.ticket.reservation_id
        snap = go.snapshot()
        assert snap.detail, "snapshot carries sidecar state"
        out = go.release(acquired.ticket)
        assert out.settled and not out.duplicate
        snap2 = go.snapshot()
        assert snap2.detail, "post-release snapshot readable"
    finally:
        sidecar.stop()


def test_live_queued_promote_release(tmp_path_factory, tmp_path):
    """Queued path: fill the slot, queue, release holder, wait_grant
    observes the promotion, then release settles. No orphan remains."""
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live2.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "1"])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        holder = go.acquire(_request("live-holder-1"))
        assert holder.verdict == "admitted", holder
        waiter = go.acquire(_request("live-waiter-1"))
        assert waiter.verdict == "queued", waiter
        assert waiter.queue_token
        out = go.release(holder.ticket)
        assert out.settled
        assert go.wait_grant(waiter.ticket, timeout_s=5.0) is True
        assert waiter.ticket.reservation_id
        out2 = go.release(waiter.ticket)
        assert out2.settled
    finally:
        sidecar.stop()


def test_live_delayed_grant_beyond_ipc_timeout(tmp_path_factory, tmp_path):
    """A queue wait longer than the default 0.25s IPC timeout still
    grants normally: per-hold socket timeout covers the hold, and the
    server carries the true request deadline (no short-poll expiry)."""
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live3.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "1"])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock)  # default 0.25s timeout
        assert go._timeout_s == 0.25
        holder = go.acquire(_request("live-hold-1"))
        assert holder.verdict == "admitted", holder
        waiter = go.acquire(_request("live-wait-1"))
        assert waiter.verdict == "queued", waiter

        def _release_later():
            time.sleep(1.0)
            go.release(holder.ticket)

        t = threading.Thread(target=_release_later, daemon=True)
        t.start()
        assert go.wait_grant(waiter.ticket, timeout_s=10.0) is True
        assert waiter.ticket.reservation_id
        t.join(timeout=10)
        out = go.release(waiter.ticket)
        assert out.settled
    finally:
        sidecar.stop()


def test_live_coordinator_go_branch_single_request(monkeypatch,
                                                   tmp_path_factory,
                                                   tmp_path):
    """Milestone: the real coordinator go-branch against a live sidecar.

    acquire_admission (go mode) -> exactly one Go grant, no Python
    physical reservation (legacy admit raises if touched), then
    authority release -> sidecar active returns to zero.
    """
    _ctl_holder = [health_controller()]

    import uuid as _uuid
    from types import SimpleNamespace as _NS

    from gateway.runtime.capacity_authority import (
        release_pinned_mode,
        reset_pinned_modes,
    )
    from gateway.runtime.coordinator_credentials import (
        CoordinatorCredentialsMixin,
    )

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pinned_modes()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-coord.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    logical_id = "go-live-%s" % _uuid.uuid4().hex[:8]
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: go,
        )
        calls = {"admit": 0}

        def _forbidden_admit(*args, **kwargs):
            calls["admit"] += 1
            raise AssertionError("python admission must not run")

        handler = _NS(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=_forbidden_admit,
        )

        class _Coord(CoordinatorCredentialsMixin):
            def __init__(self, handler):
                self.handler = handler

        target = _NS(provider="prov", account="acct",
                     model_id="model-m", environment="prod",
                     forwarded_path="", endpoint="")
        plan = _NS(
            logical_request_id=logical_id,
            generation=_NS(generation=7),
            route=_NS(environment="prod"),
            route_provider="", target_provider="",
            target_model="", upstream_model_id="",
            route_model="model-m", target=target,
        )
        coord = _Coord(handler)
        diagnostic = {}
        outcome = coord.acquire_admission(
            plan, client="client-a", priority=1,
            route_model="model-m", timeout_s=5.0, log_entry=None,
            result_diagnostic=diagnostic,
            credential_identity="cred-1",
        )
        assert outcome[0] == "admitted", diagnostic
        ticket = outcome[1]
        assert ticket.reservation_id, "exactly one live grant"
        assert calls["admit"] == 0, "no Python physical reservation"
        snap = go.snapshot()
        assert snap.detail.get("active", 0) >= 1, snap.detail
        out = go.release(ticket, outcome="succeeded")
        assert out.settled
        snap2 = go.snapshot()
        assert snap2.detail.get("active", -1) == 0, snap2.detail
    finally:
        release_pinned_mode(logical_id)
        sidecar.stop()


def test_live_grant_execute_stream_settle(monkeypatch, tmp_path_factory,
                                          tmp_path):
    """Single-request vertical slice: coordinator go-branch acquire from
    a live sidecar -> execute against a local synthetic upstream
    (buffered + SSE) via the real adapter path -> release. Exactly one
    upstream hit per mode, one Go grant, zero Python reservations,
    sidecar back to zero."""
    _ctl_holder = [health_controller()]

    import json as _json
    from http.server import BaseHTTPRequestHandler as _Base, \
        HTTPServer as _HTTPServer
    from types import SimpleNamespace as _NS

    from tests.integration.gateway.test_gateway_runtime_execute_live import LiveAdapter as _Adapter
    from gateway.providers.base import (
        CanonicalRequest as _Canonical,
        ProviderCredential as _Cred,
        ProviderTarget as _Target,
    )
    from gateway.runtime.context import (
        RequestPlan as _Plan,
        RequestResources as _Resources,
    )
    from gateway.runtime.coordinator import RequestCoordinator as _Coord
    from gateway.runtime.capacity_authority import (
        release_pinned_mode as _release_pin,
        reset_pinned_modes as _reset_pins,
    )

    class _Up(_Base):
        hits = {}

        def _json(self, status, obj):
            body = _json.dumps(obj).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):  # noqa: N802 - handler protocol
            mode = self.path.rsplit("/", 1)[-1]
            type(self).hits[mode] = type(self).hits.get(mode, 0) + 1
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            if mode == "ok":
                self._json(200, {"ok": True})
            elif mode == "sse-ok":
                self.send_response(200)
                self.send_header("Content-Type",
                                 "text/event-stream")
                self.end_headers()
                self.wfile.write(b'data: {"t": "hi"}\n\n'
                                 b"data: [DONE]\n\n")
            else:
                self._json(404, {"error": "nope"})

        def log_message(self, *args):
            pass

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _reset_pins()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-exec.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    server = _HTTPServer(("127.0.0.1", 0), _Up)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    import uuid as _uuid
    logical_id = "go-exec-%s" % _uuid.uuid4().hex[:8]
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: go,
        )
        calls = {"admit": 0}

        def _forbidden_admit(*args, **kwargs):
            calls["admit"] += 1
            raise AssertionError("python admission must not run")

        handler = _NS(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=_forbidden_admit,
        )
        from gateway.runtime.coordinator_credentials import (
            CoordinatorCredentialsMixin as _CredMixin,
        )

        class _Acquire(_CredMixin):
            def __init__(self, handler):
                self.handler = handler

        acquire = _Acquire(handler)
        port = server.server_address[1]
        coord = _Coord(handler=_NS())
        for mode, stream in (("ok", False), ("sse-ok", True)):
            plan = _Plan(
                logical_request_id="%s-%s" % (logical_id, mode),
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
            diagnostic = {}
            outcome = acquire.acquire_admission(
                plan, client="client-a", priority=1,
                route_model="model-m", timeout_s=5.0, log_entry=None,
                result_diagnostic=diagnostic,
                credential_identity="cred-1",
            )
            assert outcome[0] == "admitted", diagnostic
            ticket = outcome[1]
            assert ticket.reservation_id
            resources = _Resources()
            with resources:
                result = coord.execute_logical_request(
                    plan, resources,
                    adapter=_Adapter(),
                    target=_Target(
                        base_url="http://127.0.0.1:%d/v1/chat/%s"
                                 % (port, mode)),
                    request=_Canonical(
                        endpoint="chat", model="m",
                        payload={"model": "m"}, stream=stream),
                    credential=_Cred(secret="live-secret"),
                    timeout=10.0, max_attempts=1,
                    admission=ticket,
                )
            assert result.status == "completed", result
            assert _Up.hits.get(mode) == 1, dict(_Up.hits)
            out = go.release(ticket, outcome="succeeded")
            assert out.settled
        assert calls["admit"] == 0, "no Python physical reservation"
        assert go.snapshot().detail.get("active", -1) == 0
    finally:
        _release_pin(logical_id)
        try:
            server.shutdown()
        except Exception:
            pass
        sidecar.stop()


def test_live_bounded_http_go_grant_execute_release(monkeypatch,
                                                    tmp_path_factory,
                                                    tmp_path):

    _ctl_holder = [health_controller()]
    """Bounded-HTTP ingress slice: a real POST through
    BoundedThreadingHTTPServer runs coordinator go-branch acquire
    against a live sidecar, transitions ingress->execution via the
    server hook, executes against a synthetic upstream, releases.
    One grant, one upstream hit, HTTP 200, sidecar back to zero,
    zero Python physical reservations. A failed execution handoff
    releases the Go grant instead of leaking it."""
    import http.client as _httpc
    import json as _json
    from http.server import BaseHTTPRequestHandler as _Base, \
        HTTPServer as _HTTPServer
    from types import SimpleNamespace as _NS
    import uuid as _uuid

    from tests.integration.gateway.test_gateway_runtime_execute_live import LiveAdapter as _Adapter
    from gateway.providers.base import (
        CanonicalRequest as _Canonical,
        ProviderCredential as _Cred,
        ProviderTarget as _Target,
    )
    from gateway.runtime.context import (
        RequestPlan as _Plan,
        RequestResources as _Resources,
    )
    from gateway.runtime.coordinator import RequestCoordinator as _Coord
    from gateway.runtime.server import (
        BoundedThreadingHTTPServer as _Bounded,
        ExecutionHandoffError as _HandoffError,
    )

    class _Up(_Base):
        hits = 0

        def do_POST(self):  # noqa: N802 - handler protocol
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            type(self).hits += 1
            body = _json.dumps({"ok": True}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    upstream = _HTTPServer(("127.0.0.1", 0), _Up)
    _threading = threading.Thread(target=upstream.serve_forever,
                                  daemon=True)
    _threading.start()
    up_port = upstream.server_address[1]

    from gateway.runtime.coordinator_credentials import (
        CoordinatorCredentialsMixin as _CredMixin,
    )

    class _Acquire(_CredMixin):
        def __init__(self, handler):
            self.handler = handler

    state = {"admit": 0}

    class _Handler(_Base):
        def do_POST(self):  # noqa: N802 - handler protocol
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            logical_id = "go-http-%s" % _uuid.uuid4().hex[:8]
            plan = _Plan(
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
            diagnostic = {}
            outcome = _Acquire(self.server.go_handler).acquire_admission(
                plan, client="client-a", priority=1,
                route_model="model-m", timeout_s=5.0, log_entry=None,
                result_diagnostic=diagnostic,
                credential_identity="cred-1",
            )
            if outcome[0] != "admitted":
                self.send_response(503)
                self.end_headers()
                return
            ticket = outcome[1]
            try:
                self._on_admission_granted()
            except _HandoffError:
                try:
                    self.server.go_client.release(ticket,
                                                  outcome="cancelled")
                except Exception:
                    pass
                self.send_response(503)
                self.end_headers()
                return
            try:
                coord = _Coord(handler=_NS())
                resources = _Resources()
                with resources:
                    result = coord.execute_logical_request(
                        plan, resources,
                        adapter=_Adapter(),
                        target=_Target(
                            base_url="http://127.0.0.1:%d/v1/chat/ok"
                                     % up_port),
                        request=_Canonical(
                            endpoint="chat", model="m",
                            payload={"model": "m"}),
                        credential=_Cred(secret="live-secret"),
                        timeout=10.0, max_attempts=1,
                        admission=ticket,
                    )
                ok = (result.status == "completed")
            finally:
                try:
                    self.server.go_client.release(
                        ticket, outcome="succeeded" if ok else "failed")
                except Exception:
                    ok = False
            self.send_response(200 if ok else 502)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"ok":%s}' % (b"true" if ok else b"false"))

        def log_message(self, *args):
            pass

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    reset_pins_for_http = __import__(
        "gateway.runtime.capacity_authority",
        fromlist=["reset_pinned_modes"]).reset_pinned_modes
    reset_pins_for_http()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-http.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    server = _Bounded(("127.0.0.1", 0), _Handler, max_workers=2,
                      header_timeout=5.0)
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        server.go_client = go
        server.go_handler = _NS(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=lambda *a, **k: (_ for _ in ()).throw(
                AssertionError("python admission must not run")),
        )
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: go,
        )
        thread = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": 0.02},
                                  daemon=True)
        thread.start()
        port = server.server_address[1]
        conn = _httpc.HTTPConnection("127.0.0.1", port, timeout=15)
        conn.request("POST", "/v1/chat/completions",
                     body=_json.dumps({"model": "m"}).encode(),
                     headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        body = resp.read()
        conn.close()
        assert resp.status == 200, (resp.status, body)
        assert _Up.hits == 1, _Up.hits
        assert go.snapshot().detail.get("active", -1) == 0
        assert state["admit"] == 0
    finally:
        try:
            server.shutdown()
        except Exception:
            pass
        try:
            server.server_close()
        except Exception:
            pass
        try:
            upstream.shutdown()
        except Exception:
            pass
        sidecar.stop()


def _post_bounded(port, payload, timeout=15.0):
    import http.client as _httpc
    import json as _json
    conn = _httpc.HTTPConnection("127.0.0.1", port, timeout=timeout)
    conn.request("POST", "/v1/chat/completions",
                 body=_json.dumps(payload).encode(),
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    body = resp.read()
    conn.close()
    return resp.status, body


def test_live_bounded_http_queued_promote_and_cancel(
        monkeypatch, tmp_path_factory, tmp_path):
    """Queued admission at HTTP scope: capacity 1, A holds the grant
    (handler sleep), B queues then promotes when A releases — both
    HTTP 200 with one upstream hit each. Then the cancel case: B with
    a short admission timeout is rejected 503 with its exact ticket
    cancelled, and a follow-up admits immediately (no orphaned
    promotion consumes the slot)."""
    _ctl_holder = [health_controller()]

    import json as _json
    import time as _time
    from http.server import BaseHTTPRequestHandler as _Base, \
        HTTPServer as _HTTPServer
    from types import SimpleNamespace as _NS
    import uuid as _uuid

    from tests.integration.gateway.test_gateway_runtime_execute_live import LiveAdapter as _Adapter
    from gateway.providers.base import (
        CanonicalRequest as _Canonical,
        ProviderCredential as _Cred,
        ProviderTarget as _Target,
    )
    from gateway.runtime.context import (
        RequestPlan as _Plan,
        RequestResources as _Resources,
    )
    from gateway.runtime.coordinator import RequestCoordinator as _Coord
    from gateway.runtime.server import (
        BoundedThreadingHTTPServer as _Bounded,
    )

    class _Up(_Base):
        hits = 0

        def do_POST(self):  # noqa: N802 - handler protocol
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            type(self).hits += 1
            body = _json.dumps({"ok": True}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    upstream = _HTTPServer(("127.0.0.1", 0), _Up)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    up_port = upstream.server_address[1]
    up_base = "http://127.0.0.1:%d/v1/chat/ok" % up_port

    from gateway.runtime.coordinator_credentials import (
        CoordinatorCredentialsMixin as _CredMixin,
    )

    class _Acquire(_CredMixin):
        def __init__(self, handler):
            self.handler = handler

    class _Handler(_Base):
        def do_POST(self):  # noqa: N802 - handler protocol
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b"{}"
            try:
                params = _json.loads(raw.decode() or "{}")
            except Exception:
                params = {}
            hold = float(params.get("hold", 0) or 0)
            timeout = float(params.get("timeout", 10) or 10)
            logical_id = "go-q-%s" % _uuid.uuid4().hex[:8]
            plan = _Plan(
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
            diagnostic = {}
            outcome = _Acquire(self.server.go_handler).acquire_admission(
                plan, client="client-a", priority=1,
                route_model="model-m", timeout_s=timeout, log_entry=None,
                result_diagnostic=diagnostic,
                credential_identity="cred-1",
            )
            if outcome[0] != "admitted":
                self.send_response(503)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"error":"admission_timeout"}')
                return
            ticket = outcome[1]
            try:
                self._on_admission_granted()
            except Exception:
                try:
                    self.server.go_client.release(ticket,
                                                  outcome="cancelled")
                except Exception:
                    pass
                self.send_response(503)
                self.end_headers()
                return
            ok = False
            try:
                if hold > 0:
                    _time.sleep(hold)
                coord = _Coord(handler=_NS())
                resources = _Resources()
                with resources:
                    result = coord.execute_logical_request(
                        plan, resources,
                        adapter=_Adapter(),
                        target=_Target(base_url=up_base),
                        request=_Canonical(
                            endpoint="chat", model="m",
                            payload={"model": "m"}),
                        credential=_Cred(secret="live-secret"),
                        timeout=10.0, max_attempts=1,
                        admission=ticket,
                    )
                ok = (result.status == "completed")
            finally:
                try:
                    self.server.go_client.release(
                        ticket, outcome="succeeded" if ok else "failed")
                except Exception:
                    ok = False
            self.send_response(200 if ok else 502)
            self.end_headers()

        def log_message(self, *args):
            pass

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    __import__("gateway.runtime.capacity_authority",
               fromlist=["reset_pinned_modes"]).reset_pinned_modes()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-q.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "1"])
    server = _Bounded(("127.0.0.1", 0), _Handler, max_workers=4,
                      header_timeout=5.0)
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        server.go_client = go
        server.go_handler = _NS(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=lambda *a, **k: (_ for _ in ()).throw(
                AssertionError("python admission must not run")),
        )
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: go,
        )
        threading.Thread(target=server.serve_forever,
                         kwargs={"poll_interval": 0.02},
                         daemon=True).start()
        port = server.server_address[1]

        # Case 1: A holds 1.5s, B queues then promotes. Both 200.
        results = {}
        t_a = threading.Thread(
            target=lambda: results.update(
                a=_post_bounded(port, {"hold": 1.5, "timeout": 10})),
            daemon=True)
        t_a.start()
        _time.sleep(0.3)  # let A take the single slot
        t_b = threading.Thread(
            target=lambda: results.update(
                b=_post_bounded(port, {"hold": 0, "timeout": 10})),
            daemon=True)
        t_b.start()
        t_a.join(timeout=20)
        t_b.join(timeout=20)
        assert results["a"][0] == 200, results["a"]
        assert results["b"][0] == 200, results["b"]
        assert _Up.hits == 2, _Up.hits

        # Case 2: A holds 2s, B allows 0.5s -> 503 with ticket
        # cancelled; follow-up admits immediately (no orphan).
        results2 = {}
        t_a2 = threading.Thread(
            target=lambda: results2.update(
                a=_post_bounded(port, {"hold": 2.0, "timeout": 10})),
            daemon=True)
        t_a2.start()
        _time.sleep(0.3)
        t_b2 = threading.Thread(
            target=lambda: results2.update(
                b=_post_bounded(port, {"hold": 0, "timeout": 0.5},
                                timeout=10)),
            daemon=True)
        t_b2.start()
        t_a2.join(timeout=20)
        t_b2.join(timeout=20)
        assert results2["a"][0] == 200, results2["a"]
        assert results2["b"][0] == 503, results2["b"]
        snap = go.snapshot().detail
        assert snap.get("active", -1) == 0, snap
        assert snap.get("queued", -1) == 0, snap
        st, _ = _post_bounded(port, {"hold": 0, "timeout": 5})
        assert st == 200, st
    finally:
        try:
            server.shutdown()
        except Exception:
            pass
        try:
            server.server_close()
        except Exception:
            pass
        try:
            upstream.shutdown()
        except Exception:
            pass
        sidecar.stop()


def test_live_go_retry_same_authority(monkeypatch, tmp_path_factory,
                                      tmp_path):
    """Retry under one authority (live): initial acquire -> holder
    release with the retry worker transition -> reacquire attempt 2
    through the same Go authority. Two distinct reservations, zero
    Python physical admissions, transition hook runs."""
    _ctl_holder = [health_controller()]

    import uuid as _uuid
    from types import SimpleNamespace as _NS

    from gateway.runtime.capacity_authority import (
        release_pinned_mode as _release_pin,
        reset_pinned_modes as _reset_pins,
    )
    from gateway.runtime.coordinator_admission import (
        AdmissionHolder as _Holder,
    )
    from gateway.runtime.coordinator_credentials import (
        CoordinatorCredentialsMixin as _CredMixin,
    )

    class _Acquire(_CredMixin):
        def __init__(self, handler):
            self.handler = handler

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    _reset_pins()
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-retry.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    logical_id = "go-retry-%s" % _uuid.uuid4().hex[:8]
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        monkeypatch.setattr(
            "gateway.runtime.coordinator_admission.capacity_authority_for",
            lambda h, logical_request_id="", mode=None, **kw: go,
        )
        transitions = []

        def _forbidden_admit(*args, **kwargs):
            raise AssertionError("python admission must not run")

        handler = _NS(
            _ctl=lambda: _ctl_holder[0],
            _admit_request=_forbidden_admit,
            _on_admission_released=lambda **kw: transitions.append(kw),
        )

        def _plan():
            return _NS(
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

        diagnostic = {}
        outcome = _Acquire(handler).acquire_admission(
            _plan(), client="client-a", priority=1,
            route_model="model-m", timeout_s=5.0, log_entry=None,
            result_diagnostic=diagnostic,
            credential_identity="cred-1",
        )
        assert outcome[0] == "admitted", diagnostic
        first = outcome[1].reservation_id
        assert first

        holder = _Holder(handler, client="client-a",
                         route_model="model-m", priority=1,
                         capacity_mode="go")
        # No manual identity seeding: attach must adopt the pinned
        # grant request's immutable identity (logical id, provider /
        # account / credential scope) from the Go ticket itself.
        holder.attach(outcome[1])
        assert holder.logical_request_id == logical_id, \
            holder.logical_request_id
        assert holder.provider == "prov", holder.provider
        assert holder.account == "acct", holder.account
        assert holder.credential_identity == "cred-1", \
            holder.credential_identity
        holder.release(transition=True)
        assert transitions, "retry worker transition must run in go mode"

        second_ticket = holder.reacquire(timeout_s=5.0,
                                         wait_for_cooldown=False,
                                         attempt=2)
        assert second_ticket is not None
        assert second_ticket.reservation_id
        assert second_ticket.reservation_id != first, \
            "retry must hold a new physical grant"
        out = go.release(second_ticket, outcome="succeeded")
        assert out.settled
        assert go.snapshot().detail.get("active", -1) == 0
    finally:
        _release_pin(logical_id)
        sidecar.stop()


def test_live_cross_process_release_denied(tmp_path_factory, tmp_path):
    """Two gateway processes share one sidecar: the holder's grant
    cannot be released by another worker knowing its ID (different
    pid -> PEER_DENIED, slot stays held); the owner releases cleanly
    and capacity returns to zero."""
    import subprocess as _sp
    import sys as _sys

    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-xproc.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    try:
        child_src = (
            "import sys;"
            "sys.path.insert(0, '.');"
            "from gateway.runtime.go_capacity_authority import "
            "GoCapacityAuthority;"
            "from gateway.runtime.capacity_authority import "
            "CapacityRequest;"
            "go = GoCapacityAuthority(socket_path=sys.argv[1], "
            "timeout_s=2.0);"
            "req = CapacityRequest(logical_request_id='xproc-child', "
            "attempt_id='a1', attempt_kind='initial', client_id='c', "
            "provider_id='p', account_id='a', model_id='m', "
            "workload_class='foreground', priority=1, "
            "idempotency_key='xproc-k1');"
            "acq = go.acquire(req);"
            "assert acq.verdict == 'admitted', acq;"
            "print('%s %d' % (acq.ticket.reservation_id, "
            "acq.ticket.epoch), flush=True);"
            "assert sys.stdin.readline().strip() == 'release';"
            "out = go.release(acq.ticket, outcome='succeeded');"
            "print('settled=%s' % out.settled, flush=True)"
        )
        child = _sp.Popen(
            [_sys.executable, "-c", child_src, sidecar.sock],
            # Run from the checkout root (resolved, not a hardcoded host
            # path): the child imports gateway modules for the Go authority
            # binding.
            cwd=CONCURRENCY_DIR.rsplit(os.sep + "concurrency", 1)[0],
            stdin=_sp.PIPE, stdout=_sp.PIPE, stderr=_sp.STDOUT,
            text=True)
        try:
            line = child.stdout.readline().strip()
            rsv, epoch = line.split()
            epoch = int(epoch)
            assert rsv
            from gateway.runtime.go_capacity_authority import GoTicket
            from gateway.runtime.capacity_authority import (
                CapacityAuthorityError,
            )
            go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
            foreign = GoTicket(
                logical_request_id="xproc-parent",
                reservation_id=rsv, epoch=epoch,
                verdict="admitted", attempt_id="a1")
            try:
                go.release(foreign, outcome="cancelled")
                raise AssertionError(
                    "cross-worker release must be denied")
            except CapacityAuthorityError as exc:
                assert exc.code == "PEER_DENIED", exc.code
            # Slot still held by the owner, not settled.
            assert go.snapshot().detail.get("active", -1) == 1
            child.stdin.write("release\n")
            child.stdin.flush()
            tail = child.stdout.read()
            assert "settled=True" in tail, tail
            rc = child.wait(timeout=10)
            assert rc == 0
            assert go.snapshot().detail.get("active", -1) == 0
        finally:
            try:
                child.kill()
            except Exception:
                pass
    finally:
        sidecar.stop()


def test_live_sidecar_restart_recovery_gated(tmp_path_factory,
                                             tmp_path):
    """Restart with permits held: SIGTERM exports a snapshot; the
    restarted sidecar restores it, refuses new grants with
    RECOVERY_PENDING (no reset-to-zero over-admission), then lowers
    the gate on operator reconcile and the pre-restart owner
    releases its restored grant. Capacity returns to zero."""
    import os as _os
    import signal as _signal

    from gateway.runtime.capacity_authority import CapacityRequest

    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-restart.sock")
    snap = str(tmp_path / "live-restart.json")
    sidecar = _LiveSidecar(
        binary, sock,
        ["--gateway-capacity", "2", "--snapshot-path", snap])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)
        req = CapacityRequest(
            logical_request_id="go-restart-1", attempt_id="a1",
            attempt_kind="initial", client_id="c", provider_id="p",
            account_id="a", model_id="m", workload_class="foreground",
            priority=1, idempotency_key="restart-k1")
        acq = go.acquire(req)
        assert acq.verdict == "admitted", acq
        rsv = acq.ticket.reservation_id
        assert rsv
        assert _os.path.exists(snap) or True  # exported on SIGTERM

        sidecar.proc.send_signal(_signal.SIGTERM)
        assert sidecar.proc.wait(timeout=10) is not None
        assert _os.path.exists(snap), "shutdown must export a snapshot"
        assert _os.path.getsize(snap) > 2, "snapshot must carry state"

        sidecar2 = _LiveSidecar(
            binary, sock,
            ["--gateway-capacity", "2", "--snapshot-path", snap])
        try:
            go2 = GoCapacityAuthority(socket_path=sidecar2.sock, timeout_s=2.0)
            health = go2.snapshot().detail
            assert health.get("recovery_pending") is True, health
            # New grants refused while the gate is raised: no
            # reset-to-zero over-admission.
            req2 = CapacityRequest(
                logical_request_id="go-restart-2", attempt_id="a1",
                attempt_kind="initial", client_id="c",
                provider_id="p", account_id="a", model_id="m",
                workload_class="foreground", priority=1,
                idempotency_key="restart-k2")
            pre = go2.acquire(req2)
            assert pre.verdict == "rejected", pre
            assert pre.reason == "RECOVERY_PENDING", pre
            # Operator reconcile lowers the gate and transfers the
            # restored grant's ownership to the reconciling worker.
            rep = _operator_client(go2).reconcile([rsv])
            assert int(rep.get("confirmed", 0)) == 1, rep
            acq3 = go2.acquire(req2)
            assert acq3.verdict == "admitted", acq3
            out3 = go2.release(acq3.ticket, outcome="cancelled")
            assert out3.settled
            # The pre-restart owner releases its restored grant
            # (verbatim granting epoch) after the transfer.
            old = GoCapacityAuthority(socket_path=sidecar2.sock,
                                      timeout_s=2.0)
            out = old.release(acq.ticket, outcome="succeeded")
            assert out.settled, out
            assert go2.snapshot().detail.get("active", -1) == 0
        finally:
            sidecar2.stop()
    finally:
        try:
            sidecar.proc.kill()
        except Exception:
            pass


def test_live_operator_drain_and_publish(tmp_path_factory, tmp_path):
    """Operator path (live): drain pauses new grants while old
    grants stay releasable; undrain resumes; publishing a new
    policy revision drops stale queued entries, keeps an old
    admitted grant releasable, and a hand-stamped stale acquire
    fails STALE_GENERATION without consuming capacity."""
    from gateway.runtime.capacity_authority import CapacityRequest

    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "live-ops.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "1"])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)

        def _req(logical, key):
            return CapacityRequest(
                logical_request_id=logical, attempt_id="a1",
                attempt_kind="initial", client_id="c",
                provider_id="p", account_id="a", model_id="m",
                workload_class="foreground", priority=1,
                idempotency_key=key)

        rev0 = go.snapshot().detail.get("policy_revision")
        assert rev0 == 1, rev0

        a = go.acquire(_req("go-ops-a", "ops-ka"))
        assert a.verdict == "admitted", a
        b = go.acquire(_req("go-ops-b", "ops-kb"))
        assert b.verdict == "queued", b

        # Drain: new grants stop, old grant releases fine.
        assert _operator_client(go).set_drain(True).get("draining") is True
        c = go.acquire(_req("go-ops-c", "ops-kc"))
        assert c.verdict == "rejected" and c.reason == "DRAINING", c
        out_a = go.release(a.ticket, outcome="succeeded")
        assert out_a.settled
        assert _operator_client(go).set_drain(False).get("draining") is False

        # Re-queue behind a fresh holder, then publish rev+1: the
        # stale queued entry is dropped and reported.
        a2 = go.acquire(_req("go-ops-a2", "ops-ka2"))
        assert a2.verdict == "admitted", a2
        b2 = go.acquire(_req("go-ops-b2", "ops-kb2"))
        assert b2.verdict == "queued", b2
        pub = _operator_client(go).publish_policy(int(rev0) + 1)
        assert int(pub.get("policy_revision", 0)) == int(rev0) + 1, pub
        assert int(pub.get("dropped", 0)) >= 1, pub
        # Old admitted grant stays releasable across publication.
        out_a2 = go.release(a2.ticket, outcome="succeeded")
        assert out_a2.settled
        # A hand-stamped stale acquire fails without consuming.
        stale_req = _req("go-ops-stale", "ops-stale")
        stale_body = stale_req.identity_fields()
        stale_body["lease_ttl_ms"] = 60000
        stale_body["policy_generation"] = int(rev0)
        raw = go._rpc("Acquire", stale_body)
        assert raw.get("decision") == "rejected", raw
        assert raw.get("reason") == "STALE_GENERATION", raw
        assert go.snapshot().detail.get("active", -1) == 0
        # Decreasing revisions are refused.
        try:
            _operator_client(go).publish_policy(int(rev0))
            raise AssertionError("non-increasing publish must fail")
        except Exception as exc:
            assert getattr(exc, "code", "") == "STALE_GENERATION", exc
    finally:
        sidecar.stop()


def _request_with_deadline(logical: str, deadline_s: float) -> CapacityRequest:
    return CapacityRequest(
        logical_request_id=logical,
        attempt_id="a1",
        attempt_kind="initial",
        client_id="live-c",
        provider_id="prov-a",
        account_id="acct-a",
        environment="",
        model_id="m",
        workload_class="foreground",
        priority=1,
        idempotency_key="k-%s-a1" % logical,
        deadline_unix_nano=time.time_ns() + int(deadline_s * 1e9),
    )


def test_live_queue_true_deadline_multi_hold_promotes(
        tmp_path_factory, tmp_path):
    """A queued ticket carrying a true request deadline past the
    server's single-hold cap still promotes: per-hold wait deadlines
    are capped at the hold end (so the server never rejects them) and
    holds re-issue until the overall timeout, while only the ticket's
    own deadline terminates the entry. Pre-fix the first hold carried
    the 45s true deadline and the server rejected it outright."""
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "livehold.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "1"])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock)
        holder = go.acquire(_request("live-hold-true"))
        assert holder.verdict == "admitted", holder
        waiter = go.acquire(_request_with_deadline("live-wait-true", 45.0))
        assert waiter.verdict == "queued", waiter

        def _release_later():
            time.sleep(26.0)
            go.release(holder.ticket)

        t = threading.Thread(target=_release_later, daemon=True)
        t.start()
        # Promotion lands in the second hold (holds are capped at 25s):
        # success here proves holds re-issue instead of failing once.
        assert go.wait_grant(waiter.ticket, timeout_s=40.0) is True
        assert waiter.ticket.reservation_id
        t.join(timeout=10)
        out = go.release(waiter.ticket)
        assert out.settled
        health = go.snapshot().detail
        assert int(health.get("active", 0) or 0) == 0, health
        assert int(health.get("queued", 0) or 0) == 0, health
    finally:
        sidecar.stop()


def test_live_poll_expiry_ticket_stays_queued(tmp_path_factory, tmp_path):
    """A wait that exhausts its poll budget leaves the ticket live: the
    waiter observes queued (not gone), an explicit cancel then ends it,
    and everything drains. Pre-fix the expired hold terminated the
    entry server-side."""
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "livepoll.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "1"])
    try:
        go = GoCapacityAuthority(socket_path=sidecar.sock)
        holder = go.acquire(_request("live-hold-poll"))
        assert holder.verdict == "admitted", holder
        waiter = go.acquire(_request("live-wait-poll"))
        assert waiter.verdict == "queued", waiter
        assert go.wait_grant(waiter.ticket, timeout_s=1.0) is False
        seen = go.observe_ticket(ticket=waiter.ticket)
        assert seen.status == "queued", seen
        assert go.cancel_ticket(_request("live-wait-poll"),
                                waiter.ticket) == "cancelled"
        out = go.release(holder.ticket)
        assert out.settled
        health = go.snapshot().detail
        assert int(health.get("active", 0) or 0) == 0, health
        assert int(health.get("queued", 0) or 0) == 0, health
    finally:
        sidecar.stop()
