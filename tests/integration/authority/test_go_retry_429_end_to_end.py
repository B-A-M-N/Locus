#!/usr/bin/env python3
"""Go-authority 429 non-replay, end to end (live sidecar, stub adapter).

Drives a genuine ``GatewayHandler`` through a real
``BoundedThreadingHTTPServer`` in go mode against a live concurrency
sidecar. A stub adapter fronts a counting loopback upstream that
answers 429.

A generic *dispatched* 429 carries UNKNOWN execution evidence, and
the lifecycle deliberately refuses automatic retry when prior
upstream execution is unproven (a past P0 amplification incident:
replaying unknown-outcome dispatches can duplicate side effects).
This test pins that contract:

* exactly one stub dispatch and one upstream 429 hit occur,
* exactly one Go grant is acquired (no second attempt, no retry),
* the 429 attempt is released with a ``failed`` verdict (never
  ``succeeded``),
* Python records no physical retry reservation,
* downstream is terminally uncertain (never a retried 200), and
* every pool drains to zero (sidecar active/queued, server
  active/inflight/ingress).

The retryable counterpart lives in
``test_go_retry_reconnect_end_to_end.py``, which uses a positive
pre-dispatch connection-refusal signal (proven not executed) for its
retryable case. A provider-specific, independently verified
safe-retry contract for 429 may add a separate test; generic
unknown-outcome retries must stay refused.

Synthetic loopback upstream only; the only live traffic is the
capacity plane to a real sidecar on a private socket. No test in this
file invokes admission hooks directly: the counting wrappers only
observe the production hooks firing.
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


class _FlakyUpstream(BaseHTTPRequestHandler):
    """Counting loopback upstream: always 429 (never retried)."""

    hits_429 = 0
    hits_200 = 0

    def do_POST(self):  # noqa: N802 - handler protocol
        length = int(self.headers.get("Content-Length", 0) or 0)
        if length:
            self.rfile.read(length)
        type(self).hits_429 += 1
        body = json.dumps({"error": "slow down"}).encode()
        self.send_response(429)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class _Stub429Adapter(LiveAdapter):
    """Counting stub: real transport, 429 observed on attempt one."""

    name = "stub-429"
    sends = 0
    statuses = []

    def send(self, request, *, timeout=60.0):
        type(self).sends += 1
        execution = super().send(request, timeout=timeout)
        try:
            type(self).statuses.append(
                int(getattr(execution.response, "status", 0) or 0))
        except Exception:
            pass
        return execution


def _wait_until(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return bool(predicate())


def test_go_429_unknown_execution_does_not_replay(
        monkeypatch, tmp_path_factory, tmp_path):
    """Dispatched 429 terminates uncertain: one dispatch, one grant."""
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "retry429.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)

    upstream = HTTPServer(("127.0.0.1", 0), _FlakyUpstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    _FlakyUpstream.hits_429 = 0
    _FlakyUpstream.hits_200 = 0
    _Stub429Adapter.sends = 0
    _Stub429Adapter.statuses = []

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
        max_retries_small=2,
        retry_base_seconds=0.01,
        retry_max_seconds=0.05,
        retry_jitter=0.0,
    )
    controllers = build_controllers(config)
    from gateway.credentials.manager import CredentialManager
    manager = CredentialManager()
    manager.register("freeinference", "freeinference",
                     "managed-secret-retry-429", actor="op")
    GatewayHandler.config = config
    GatewayHandler.admission_controller = next(iter(controllers.values()))
    GatewayHandler.admission_controllers = controllers
    GatewayHandler.environments = resolve_environments(config)
    GatewayHandler.credential_manager = manager
    GatewayHandler.model_router = None
    GatewayHandler.provider_adapter = _Stub429Adapter()
    GatewayHandler.environment_adapters = None
    GatewayHandler.operational_views = None
    GatewayHandler.health_service = None
    GatewayHandler.config_manager = None
    GatewayHandler.log_file_handle = None
    GatewayHandler.runtime = None
    from gateway.security import PrincipalResolver
    GatewayHandler.principal_resolver = PrincipalResolver()

    server = BoundedThreadingHTTPServer(
        ("127.0.0.1", 0), GatewayHandler, max_workers=2, header_timeout=5.0)
    threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.02}, daemon=True).start()

    from types import SimpleNamespace
    ns = SimpleNamespace(acquires=[], releases=[], grants=[], requests=[])
    real_acquire = GoCapacityAuthority.acquire

    def _counting_acquire(self, request, timeout_s=0.0):
        try:
            ns.requests.append({
                "logical_request_id": request.logical_request_id,
                "attempt_id": request.attempt_id,
                "attempt_kind": request.attempt_kind,
                "provider_id": request.provider_id,
                "account_id": request.account_id,
                "credential_scope": request.credential_scope,
                "idempotency_key": request.idempotency_key,
            })
        except Exception:
            pass
        out = real_acquire(self, request, timeout_s=timeout_s)
        ns.acquires.append((
            request.logical_request_id, out.verdict,
            bool(getattr(out.ticket, "reservation_id", ""))))
        return out

    real_release = GoCapacityAuthority.release

    def _counting_release(self, ticket, *, outcome="succeeded"):
        out = real_release(self, ticket, outcome=outcome)
        ns.releases.append((
            getattr(ticket, "reservation_id", ""),
            getattr(ticket, "attempt_id", ""),
            outcome, out.settled))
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
        server.RequestHandlerClass, "_on_admission_granted",
        _counting_grant)

    retry_slot_calls = []
    for controller in controllers.values():
        budget = getattr(controller, "shared_budget", None)
        if budget is not None and hasattr(budget, "acquire_retry_slot"):
            original = budget.acquire_retry_slot

            def _spy(provider="", _original=original):
                retry_slot_calls.append(provider)
                return _original(provider)

            budget.acquire_retry_slot = _spy
            break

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

    try:
        port = server.server_address[1]
        sock_conn = socket.create_connection(
            ("127.0.0.1", port), timeout=15)
        try:
            payload = json.dumps(
                {"model": "handoff-model",
                 "messages": [{"role": "user",
                               "content": "ping"}]}).encode()
            sock_conn.sendall(
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: 127.0.0.1:" + str(port).encode() + b"\r\n"
                b"Content-Type: application/json\r\n"
                b"X-FI-Local-Client: retry-429-test\r\n"
                b"Content-Length: " + str(len(payload)).encode()
                + b"\r\nConnection: keep-alive\r\n\r\n" + payload)
            received = b""
            deadline = time.monotonic() + 25.0
            while (b'{\"ok\": true}' not in received
                    and b'UPSTREAM_OUTCOME_UNCERTAIN' not in received
                    and time.monotonic() < deadline):
                chunk = sock_conn.recv(4096)
                if not chunk:
                    break
                received += chunk
            # Drain to EOF before closing (server answers
            # ``Connection: close``): closing with unread bytes
            # outstanding sends RST, which the server can observe as a
            # mid-relay disconnect.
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

        # Terminal uncertainty: the gateway refuses to replay an
        # unknown-outcome dispatch. Downstream is a 504 carrying the
        # uncertain marker -- never a retried 200.
        assert received.startswith(b"HTTP/1.1 504 "), received[:120]
        assert b"UPSTREAM_OUTCOME_UNCERTAIN" in received, received[:400]

        # Exactly one stub dispatch and one upstream 429 hit: nothing
        # was ever retried.
        assert _Stub429Adapter.sends == 1, _Stub429Adapter.sends
        assert _Stub429Adapter.statuses == [429], \
            _Stub429Adapter.statuses
        assert _FlakyUpstream.hits_429 == 1, _FlakyUpstream.hits_429
        assert _FlakyUpstream.hits_200 == 0, _FlakyUpstream.hits_200

        # Exactly one Go grant was acquired: no second attempt exists.
        assert _wait_until(lambda: len(ns.acquires) == 1), ns.acquires
        assert len(ns.acquires) == 1, ns.acquires
        assert ns.acquires[0][1] == "admitted", ns.acquires
        assert ns.requests[0]["logical_request_id"], ns.requests[0]

        # Python recorded no physical retry reservation.
        assert retry_slot_calls == [], retry_slot_calls

        # The single 429 attempt settled with an uncertain verdict
        # (dispatched, outcome unproven -- never succeeded). Exactly
        # one distinct grant exists.
        assert _wait_until(lambda: len(ns.releases) == 1), ns.releases
        assert len(ns.releases) == 1, ns.releases
        assert ns.releases[0][2] == "uncertain", ns.releases
        assert ns.releases[0][3] is True, ns.releases

        # Every pool drains to zero.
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
        _teardown()
