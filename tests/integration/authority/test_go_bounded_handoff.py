#!/usr/bin/env python3
"""Go admission through the real bounded HTTP lifecycle (no manual grants).

Production go-mode obtains a Go reservation without the
ingress-to-execution transition the Python path performs: the reservation
was held while the handler kept its ingress slot, never took an
execution slot, and tests called ``_on_admission_granted`` by hand.
These tests drive a genuine ``GatewayHandler`` through a real
``BoundedThreadingHTTPServer`` in go mode and prove the production path
now runs the one authority-neutral handoff:

* queue entry registers a bounded parked waiter and releases ingress,
* the grant finishes queue-wait accounting, takes a local execution
  slot, and only then authorizes dispatch,
* a failed handoff settles the grant before the terminal rejection,
* completion releases reservation plus slot exactly once, including
  broken streams.

No test in this file calls ``_on_admission_granted`` (or any transition
hook) directly: the counting wrappers below only observe the production
hooks firing. Synthetic loopback upstreams only; the only live traffic
is the capacity plane to a real sidecar on a private socket.
"""
from __future__ import annotations

import http.client
import json
import socket
import threading
import time

import pytest

from http.server import BaseHTTPRequestHandler, HTTPServer

from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    build_controllers,
)
from gateway.config import resolve_environments
from gateway.runtime.capacity_authority import (
    release_pinned_mode,
    reset_pinned_modes,
)
from gateway.runtime.go_capacity_authority import GoCapacityAuthority
from gateway.runtime.server import BoundedThreadingHTTPServer
from tests.integration.authority.test_go_authority_live import _LiveSidecar, _binary


class _Upstream(BaseHTTPRequestHandler):
    """Counting buffered-JSON upstream (one hit per dispatched request)."""

    hits = 0

    def do_POST(self):  # noqa: N802 - handler protocol
        length = int(self.headers.get("Content-Length", 0) or 0)
        if length:
            self.rfile.read(length)
        type(self).hits += 1
        body = json.dumps({"ok": True}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def _gateway_fixture(monkeypatch, tmp_path_factory, tmp_path, *,
                     gateway_capacity=4, max_workers=2,
                     max_queue_wait_seconds=None,
                     upstream_handler=None):
    """Start a live sidecar, a counting upstream, and a bounded gateway.

    Returns (sidecar, upstream, server, port, namespace) where the
    namespace carries the counting wrappers' record lists.
    """
    from tests.integration.gateway.test_locus_gateway_integration import (
        MockUpstreamHandler,
        SSEMockUpstreamHandler,
    )
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "handoff.sock")
    sidecar = _LiveSidecar(
        binary, sock, ["--gateway-capacity", str(gateway_capacity)])
    go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)

    upstream = HTTPServer(
        ("127.0.0.1", 0), upstream_handler or _Upstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()

    saved = {
        name: getattr(GatewayHandler, name, None)
        for name in (
            "config", "admission_controller", "admission_controllers",
            "environments", "credential_manager", "model_router",
            "provider_adapter", "environment_adapters",
            "principal_resolver", "operational_views", "health_service",
            "config_manager", "log_file_handle", "runtime",
        )
    }
    kwargs = dict(
        upstream=f"http://127.0.0.1:{upstream.server_address[1]}",
        log_enabled=False,
        max_retries_small=0,
    )
    if max_queue_wait_seconds is not None:
        kwargs["max_queue_wait_seconds"] = max_queue_wait_seconds
    config = GatewayConfig(**kwargs)
    controllers = build_controllers(config)
    from gateway.credentials.manager import CredentialManager
    manager = CredentialManager()
    manager.register("freeinference", "freeinference",
                     "managed-secret-handoff-001", actor="op")
    GatewayHandler.config = config
    GatewayHandler.admission_controller = next(iter(controllers.values()))
    GatewayHandler.admission_controllers = controllers
    GatewayHandler.environments = resolve_environments(config)
    GatewayHandler.credential_manager = manager
    GatewayHandler.model_router = None
    GatewayHandler.provider_adapter = None
    GatewayHandler.environment_adapters = None
    GatewayHandler.operational_views = None
    GatewayHandler.health_service = None
    GatewayHandler.config_manager = None
    GatewayHandler.log_file_handle = None
    GatewayHandler.runtime = None
    from gateway.security import PrincipalResolver
    GatewayHandler.principal_resolver = PrincipalResolver()

    server = BoundedThreadingHTTPServer(
        ("127.0.0.1", 0), GatewayHandler, max_workers=max_workers,
        header_timeout=5.0)
    threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.02}, daemon=True).start()

    from types import SimpleNamespace
    ns = SimpleNamespace(
        acquires=[], releases=[], grants=[],
        mock_upstream=MockUpstreamHandler, sse_upstream=SSEMockUpstreamHandler,
    )

    real_acquire = GoCapacityAuthority.acquire

    def _counting_acquire(self, request, timeout_s=0.0):
        out = real_acquire(self, request, timeout_s=timeout_s)
        ns.acquires.append((
            request.logical_request_id, out.verdict,
            bool(getattr(out.ticket, "reservation_id", ""))))
        return out

    real_release = GoCapacityAuthority.release

    def _counting_release(self, ticket, *, outcome="succeeded"):
        out = real_release(self, ticket, outcome=outcome)
        ns.releases.append((
            getattr(ticket, "reservation_id", ""), outcome, out.settled))
        return out

    monkeypatch.setattr(
        GoCapacityAuthority, "acquire", _counting_acquire)
    monkeypatch.setattr(
        GoCapacityAuthority, "release", _counting_release)

    real_grant = server.RequestHandlerClass._on_admission_granted

    def _counting_grant(self, *args, **kwargs):
        ns.grants.append(1)
        return real_grant(self, *args, **kwargs)

    monkeypatch.setattr(
        server.RequestHandlerClass, "_on_admission_granted", _counting_grant)

    monkeypatch.setenv("LOCUS_CAPACITY_MODE", "go")
    monkeypatch.setenv("LOCUS_CAPACITY_SOCKET", sidecar.sock)
    reset_pinned_modes()

    def _teardown():
        for controller in controllers.values():
            try:
                controller.close()
            except Exception:
                pass
        for name, value in saved.items():
            try:
                setattr(GatewayHandler, name, value)
            except Exception:
                pass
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
        reset_pinned_modes()

    return sidecar, upstream, server, go, ns, _teardown


def _wait_until(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return bool(predicate())


def _post(port, payload, timeout=15.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    conn.request(
        "POST", "/v1/chat/completions",
        body=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json",
                 "X-FI-Local-Client": "handoff-test"})
    try:
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def test_go_grant_runs_bounded_handoff_end_to_end(
        monkeypatch, tmp_path_factory, tmp_path):
    """One go-mode request: exactly one Go grant, one dispatch, and the
    production grant hook (never a manual call) moves ingress to
    execution. Completion releases the reservation and the slot exactly
    once: sidecar and server pools return to zero."""
    sidecar, upstream, server, go, ns, teardown = _gateway_fixture(
        monkeypatch, tmp_path_factory, tmp_path,
        gateway_capacity=4, max_workers=2)
    _Upstream.hits = 0
    try:
        # Raw socket held open until the server-side settle completes:
        # http.client auto-closes `Connection: close` responses once
        # the body lands, which can win the race with the gateway's
        # post-delivery disconnect probe and flip the (shared,
        # authority-neutral) settle outcome to "cancelled". Holding
        # the socket makes the clean-delivery release deterministic.
        port = server.server_address[1]
        sock = socket.create_connection(("127.0.0.1", port), timeout=15)
        try:
            payload = json.dumps(
                {"model": "handoff-model",
                 "messages": [{"role": "user",
                               "content": "ping"}]}).encode()
            sock.sendall(
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: 127.0.0.1:" + str(port).encode() + b"\r\n"
                b"Content-Type: application/json\r\n"
                b"X-FI-Local-Client: handoff-test\r\n"
                b"Content-Length: " + str(len(payload)).encode()
                + b"\r\nConnection: keep-alive\r\n\r\n" + payload)
            received = b""
            deadline = time.monotonic() + 15.0
            while (b'{"ok": true}' not in received
                    and time.monotonic() < deadline):
                chunk = sock.recv(4096)
                if not chunk:
                    break
                received += chunk
            assert received.startswith(b"HTTP/1.1 200 "), received[:120]
            assert b'{"ok": true}' in received
            assert _Upstream.hits == 1, _Upstream.hits
            # Exactly one sidecar grant, taken through the real RPC
            # path, and the shared grant hook fired exactly once from
            # production code (this file never invokes it).
            assert len(ns.acquires) == 1, ns.acquires
            assert ns.acquires[0][1] == "admitted", ns.acquires
            assert ns.acquires[0][2] is True
            assert len(ns.grants) == 1, ns.grants
            # Completion settled the reservation exactly once.
            assert _wait_until(lambda: len(ns.releases) == 1), ns.releases
            assert len(ns.releases) == 1, ns.releases
            assert ns.releases[0][1] == "succeeded", ns.releases
            assert ns.releases[0][2] is True
        finally:
            sock.close()
        assert _wait_until(
            lambda: go.snapshot().detail.get("active", -1) == 0), \
            go.snapshot().detail
        assert _wait_until(
            lambda: go.snapshot().detail.get("queued", -1) == 0), \
            go.snapshot().detail
        snap = server.worker_pool_snapshot
        assert _wait_until(
            lambda: server.worker_pool_snapshot["active"] == 0), snap
        assert _wait_until(
            lambda: server.worker_pool_snapshot["inflight"] == 0)
        assert _wait_until(
            lambda: server.worker_pool_snapshot["active_ingress"] == 0)
        assert server.worker_pool_snapshot[
            "waiting_admission_handlers"] == 0
    finally:
        teardown()


def test_go_failed_handoff_settles_grant_before_rejection(
        monkeypatch, tmp_path_factory, tmp_path):
    """When the execution slot cannot be taken before the shared
    admission deadline, the Go grant is settled before the terminal
    rejection: one grant, one settlement, no dispatch, 503, and every
    pool returns to zero."""
    sidecar, upstream, server, go, ns, teardown = _gateway_fixture(
        monkeypatch, tmp_path_factory, tmp_path,
        gateway_capacity=4, max_workers=1, max_queue_wait_seconds=1.0)
    _Upstream.hits = 0
    # Occupy the only execution slot: the request's grant handoff must
    # fail at the deadline instead of dispatching.
    assert server._execution_slots.acquire(blocking=False) is True
    try:
        status, body = _post(
            server.server_address[1],
            {"model": "handoff-model",
             "messages": [{"role": "user", "content": "ping"}]},
            timeout=15.0)
        assert status == 503, (status, body)
        assert b"GATEWAY_AT_CAPACITY" in body, body
        assert _Upstream.hits == 0, _Upstream.hits
        # One sidecar grant, one production grant-hook attempt, one
        # settlement (failed: the deadline fired, the client did not go
        # away).
        assert len(ns.acquires) == 1, ns.acquires
        assert ns.acquires[0][1] == "admitted", ns.acquires
        assert len(ns.grants) == 1, ns.grants
        assert len(ns.releases) == 1, ns.releases
        assert ns.releases[0][1] == "failed", ns.releases
        assert ns.releases[0][2] is True
        assert _wait_until(
            lambda: go.snapshot().detail.get("active", -1) == 0), \
            go.snapshot().detail
        assert _wait_until(
            lambda: server.worker_pool_snapshot["active"] == 0)
        assert _wait_until(
            lambda: server.worker_pool_snapshot["inflight"] == 0)
        assert _wait_until(
            lambda: server.worker_pool_snapshot["active_ingress"] == 0)
    finally:
        try:
            server._execution_slots.release()
        except Exception:
            pass
        teardown()


def test_go_broken_stream_releases_grant_exactly_once(
        monkeypatch, tmp_path_factory, tmp_path):
    """A downstream that breaks mid-stream still settles the Go grant
    exactly once: one grant, one dispatch, one settlement, and the
    sidecar plus server pools drain to zero."""
    from tests.integration.gateway.test_locus_gateway_integration import SSEMockUpstreamHandler

    class _CountingSSE(SSEMockUpstreamHandler):
        hits = 0

        def do_POST(self):  # noqa: N802 - handler protocol
            type(self).hits += 1
            super().do_POST()

    _CountingSSE.hits = 0
    sidecar, upstream, server, go, ns, teardown = _gateway_fixture(
        monkeypatch, tmp_path_factory, tmp_path,
        gateway_capacity=4, max_workers=2,
        upstream_handler=_CountingSSE)
    SSEMockUpstreamHandler.interrupt = False
    SSEMockUpstreamHandler.omit_terminal = False
    SSEMockUpstreamHandler.event_delay = 0.3
    try:
        port = server.server_address[1]
        sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        try:
            payload = json.dumps(
                {"model": "deepseek-v4-flash", "input": "x"}).encode()
            sock.sendall(
                b"POST /v1/responses HTTP/1.1\r\n"
                b"Host: 127.0.0.1:" + str(port).encode()
                + b"\r\n"
                b"Content-Type: application/json\r\n"
                b"X-FI-Local-Client: handoff-test\r\n"
                b"Content-Length: " + str(len(payload)).encode()
                + b"\r\nConnection: close\r\n\r\n" + payload)
            received = b""
            deadline = time.monotonic() + 10.0
            while b"data:" not in received and time.monotonic() < deadline:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                received += chunk
            assert b"data:" in received, received[:200]
        finally:
            # Abrupt RST mid-stream: the next downstream write fails and
            # the handler must settle the grant exactly once.
            try:
                sock.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER,
                    b"\x01\x00\x00\x00\x00\x00\x00\x00")
            except OSError:
                pass
            sock.close()
        assert _wait_until(lambda: len(ns.releases) == 1, timeout=20.0), \
            ns.releases
        assert _CountingSSE.hits == 1, _CountingSSE.hits
        assert _wait_until(
            lambda: go.snapshot().detail.get("active", -1) == 0,
            timeout=20.0), go.snapshot().detail
        assert _wait_until(
            lambda: server.worker_pool_snapshot["inflight"] == 0,
            timeout=20.0)
        assert _wait_until(
            lambda: server.worker_pool_snapshot["active"] == 0,
            timeout=20.0)
        assert len(ns.acquires) == 1, ns.acquires
    finally:
        SSEMockUpstreamHandler.event_delay = 0.02
        teardown()
