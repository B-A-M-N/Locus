#!/usr/bin/env python3
"""Go execution-handoff fail-closed (P0-M), live bounded handler.

A Go reservation must never dispatch without the local
execution-worker transition. Uses the real ``BoundedThreadingHTTPServer``
(handler wrapper), a live sidecar, and a counting stub adapter:

* missing ``_on_admission_granted`` hook -> terminal rejection, the
  Go grant settled ``failed``, zero provider sends;
* raising grant hook -> same settlement, rejection without dispatch.

Synthetic loopback only. No billable traffic.
"""
from __future__ import annotations

import json
import socket
import threading
import time
from types import SimpleNamespace

import pytest

from http.server import BaseHTTPRequestHandler, HTTPServer

from fi_gateway import (
    GatewayConfig,
    GatewayHandler,
    build_controllers,
)
from gateway.config import resolve_environments
from gateway.runtime.capacity_authority import (
    reset_pinned_modes,
)
from gateway.runtime.go_capacity_authority import GoCapacityAuthority
from gateway.runtime.server import BoundedThreadingHTTPServer
from tests.integration.gateway.test_gateway_runtime_execute_live import LiveAdapter
from tests.integration.authority.test_go_authority_live import _LiveSidecar, _binary


class _CountingUpstream(BaseHTTPRequestHandler):
    hits_200 = 0

    def do_POST(self):  # noqa: N802 - handler protocol
        length = int(self.headers.get("Content-Length", 0) or 0)
        if length:
            self.rfile.read(length)
        type(self).hits_200 += 1
        body = json.dumps({"ok": True}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class _StubSuccessAdapter(LiveAdapter):
    name = "stub-handoff"
    sends = 0

    def send(self, request, *, timeout=60.0):
        type(self).sends += 1
        return super().send(request, timeout=timeout)


def _wait_until(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return bool(predicate())


def _fixture(monkeypatch, tmp_path_factory, tmp_path, capacity=4,
             max_workers=2, execution_slots=None):
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "handoff.sock")
    sidecar = _LiveSidecar(binary, sock,
                           ["--gateway-capacity", str(capacity)])
    upstream = HTTPServer(("127.0.0.1", 0), _CountingUpstream)
    threading.Thread(target=upstream.serve_forever,
                     daemon=True).start()
    _CountingUpstream.hits_200 = 0
    _StubSuccessAdapter.sends = 0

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
    config = GatewayConfig(
        upstream=f"http://127.0.0.1:{upstream.server_address[1]}",
        log_enabled=False,
        max_retries_small=3,
        retry_base_seconds=0.01,
        retry_max_seconds=0.05,
        retry_jitter=0.0,
    )
    controllers = build_controllers(config)
    from gateway.credentials.manager import CredentialManager
    manager = CredentialManager()
    manager.register("freeinference", "freeinference",
                     "managed-secret-handoff", actor="op")
    GatewayHandler.config = config
    GatewayHandler.admission_controller = next(iter(controllers.values()))
    GatewayHandler.admission_controllers = controllers
    GatewayHandler.environments = resolve_environments(config)
    GatewayHandler.credential_manager = manager
    GatewayHandler.model_router = None
    GatewayHandler.provider_adapter = _StubSuccessAdapter()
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
    if execution_slots is not None:
        # Constrain the execution pool independently of the handler
        # topology: several admitted requests contend for fewer
        # execution slots, forcing real overlap at dispatch.
        import threading as _threading
        server._execution_slots = _threading.BoundedSemaphore(
            execution_slots)
    threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.02}, daemon=True).start()

    ns = SimpleNamespace(acquires=[], releases=[])
    real_acquire = GoCapacityAuthority.acquire
    real_release = GoCapacityAuthority.release

    def _counting_acquire(self, request, timeout_s=0.0):
        out = real_acquire(self, request, timeout_s=timeout_s)
        ns.acquires.append(out.verdict)
        return out

    def _counting_release(self, ticket, *, outcome="succeeded"):
        out = real_release(self, ticket, outcome=outcome)
        ns.releases.append((outcome, out.settled))
        return out

    monkeypatch.setattr(GoCapacityAuthority, "acquire",
                        _counting_acquire)
    monkeypatch.setattr(GoCapacityAuthority, "release",
                        _counting_release)
    ns.grants = []
    try:
        _real_grant = server.RequestHandlerClass._on_admission_granted

        def _counting_grant(self, *args, **kwargs):
            ns.grants.append(1)
            return _real_grant(self, *args, **kwargs)

        monkeypatch.setattr(
            server.RequestHandlerClass, "_on_admission_granted",
            _counting_grant)
    except AttributeError:
        pass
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

    return server, upstream, sidecar, ns, _teardown


def _post_once(server):
    port = server.server_address[1]
    sock_conn = socket.create_connection(("127.0.0.1", port),
                                         timeout=15)
    try:
        payload = json.dumps(
            {"model": "handoff-model",
             "messages": [{"role": "user",
                           "content": "ping"}]}).encode()
        sock_conn.sendall(
            b"POST /v1/chat/completions HTTP/1.1\r\n"
            b"Host: 127.0.0.1:" + str(port).encode() + b"\r\n"
            b"Content-Type: application/json\r\n"
            b"X-FI-Local-Client: handoff-test\r\n"
            b"Content-Length: " + str(len(payload)).encode()
            + b"\r\nConnection: close\r\n\r\n" + payload)
        received = b""
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            try:
                chunk = sock_conn.recv(4096)
            except socket.timeout:
                break
            if not chunk:
                break
            received += chunk
    finally:
        sock_conn.close()
    return received


def test_go_handoff_missing_hook_rejects_without_dispatch(
        monkeypatch, tmp_path_factory, tmp_path):
    server, upstream, sidecar, ns, teardown = _fixture(
        monkeypatch, tmp_path_factory, tmp_path)
    try:
        # The wrapped handler loses its execution-handoff hook: the
        # Go grant must settle failed, never dispatch.
        monkeypatch.setattr(server.RequestHandlerClass,
                            "_on_admission_granted", None,
                            raising=False)
        received = _post_once(server)
        assert received.startswith(b"HTTP/1.1 503 "), received[:120]
        assert _wait_until(lambda: len(ns.releases) == 1), ns.releases
        assert ns.acquires == ["admitted"], ns.acquires
        assert ns.releases == [("failed", True)], ns.releases
        assert _StubSuccessAdapter.sends == 0, _StubSuccessAdapter.sends
        assert _CountingUpstream.hits_200 == 0
    finally:
        teardown()


def test_go_handoff_hook_failure_settles_failed(
        monkeypatch, tmp_path_factory, tmp_path):
    server, upstream, sidecar, ns, teardown = _fixture(
        monkeypatch, tmp_path_factory, tmp_path)
    try:
        def _boom(self, *args, **kwargs):
            raise RuntimeError("boom-transition")

        monkeypatch.setattr(server.RequestHandlerClass,
                            "_on_admission_granted", _boom,
                            raising=False)
        received = _post_once(server)
        assert received.startswith(b"HTTP/1.1 503 "), received[:120]
        assert _wait_until(lambda: len(ns.releases) == 1), ns.releases
        assert ns.acquires == ["admitted"], ns.acquires
        assert ns.releases == [("failed", True)], ns.releases
        assert _StubSuccessAdapter.sends == 0, _StubSuccessAdapter.sends
        assert _CountingUpstream.hits_200 == 0
    finally:
        teardown()


_LIVE_SERVER = None
_CONC = {"cur": 0, "max": 0}


class _StubFlakySoak(LiveAdapter):
    """Refuses the first send of each request, then succeeds; records
    peak concurrent dispatch and the server's live execution count."""

    name = "stub-soak"
    sends = 0
    refused = 0
    fail_first = 0
    exec_peak = 0

    def send(self, request, *, timeout=60.0):
        type(self).sends += 1
        if type(self).sends <= type(self).fail_first:
            import urllib.error as _urlerr
            type(self).refused += 1
            err = _urlerr.URLError(
                ConnectionRefusedError(111, "Connection refused"))
            setattr(err, "_gw_transport_diagnostic",
                    {"phase": "connect_tls", "category": "refused",
                     "reused": False})
            raise err
        cur = _CONC["cur"] + 1
        _CONC["cur"] = cur
        if cur > _CONC["max"]:
            _CONC["max"] = cur
        try:
            srv = _LIVE_SERVER
            if srv is not None:
                try:
                    held = int(srv._executing_requests)
                except Exception:
                    held = -1
                if held > type(self).exec_peak:
                    type(self).exec_peak = held
            time.sleep(0.05)
            return super().send(request, timeout=timeout)
        finally:
            _CONC["cur"] -= 1


def test_go_retry_concurrent_bounded_execution(
        monkeypatch, tmp_path_factory, tmp_path):
    """Two execution workers, several concurrent Go retries: dispatch
    concurrency never exceeds the execution pool, and the production
    grant hook runs twice per two-attempt request.

    Three concurrent requests (not four): the sidecar's per-provider
    retry budget (floor 3 at default flags) legitimately refuses a
    fourth simultaneous retry, and this test must not fight that
    isolation — it proves the execution bound, not retry-budget
    exhaustion.
    """
    global _LIVE_SERVER
    server, upstream, sidecar, ns, teardown = _fixture(
        monkeypatch, tmp_path_factory, tmp_path, capacity=8,
        max_workers=4, execution_slots=2)
    try:
        # Swap the stub adapter for the flaky soak variant: the first
        # three sends die pre-dispatch (one per request), forcing one
        # retry per request.
        from fi_gateway import GatewayHandler as _GH
        _GH.provider_adapter = _StubFlakySoak()
        _StubFlakySoak.sends = 0
        _StubFlakySoak.refused = 0
        _StubFlakySoak.fail_first = 3
        _StubFlakySoak.exec_peak = 0
        _CONC["cur"] = 0
        _CONC["max"] = 0
        _LIVE_SERVER = server

        errors = []
        statuses = []

        def _one(idx):
            try:
                received = _post_once(server)
                statuses.append(received[:2000])
            except Exception as exc:  # noqa: BLE001 - record, assert later
                errors.append(repr(exc)[:200])

        threads = [threading.Thread(target=_one, args=(i,))
                   for i in range(3)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)
        assert not errors, errors
        assert len(statuses) == 3, statuses
        assert all(s.startswith(b"HTTP/1.1 200") for s in statuses), \
            statuses
        # Three requests x two attempts: the production execution
        # handoff ran twice per request, and no dispatch ever
        # exceeded the 2-worker execution pool.
        assert _StubFlakySoak.sends == 6, _StubFlakySoak.sends
        assert _StubFlakySoak.refused == 3, _StubFlakySoak.refused
        assert len(ns.grants) == 6, ns.grants
        assert _StubFlakySoak.exec_peak <= 2, \
            _StubFlakySoak.exec_peak
        assert _CONC["max"] <= 2, _CONC["max"]
    finally:
        _LIVE_SERVER = None
        teardown()
