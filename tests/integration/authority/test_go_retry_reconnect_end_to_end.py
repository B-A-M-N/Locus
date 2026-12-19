#!/usr/bin/env python3
"""Go-authority retry, end to end (live sidecar, stub adapter).

Drives a genuine ``GatewayHandler`` through a real
``BoundedThreadingHTTPServer`` in go mode against a live concurrency
sidecar. The stub adapter's first dispatch dies pre-dispatch
(connection refused: positively not sent), the second dispatches
cleanly. A generic dispatched 429 is deliberately NOT replayed --
generic 429 evidence is UNKNOWN and lifecycle v2 terminates UNKNOWN
as UNCERTAIN (a past P0 amplification incident) -- so the retryable
failure used here is the pre-dispatch transport failure, which is
proven not executed and therefore safe to retry.

Acceptance contract under test:

* the refused first attempt is released with a ``failed`` verdict
  (never ``succeeded``),
* attempt two acquires a second Go grant under the identical provider,
  account, and credential scope as attempt one,
* Python records no physical retry reservation for the go-mode retry
  (Go owns the retry budget),
* exactly one upstream success dispatch occurs (downstream 200),
* every pool drains to zero (sidecar active/queued, server
  active/inflight/ingress).

Synthetic loopback only: refused connection plus a counting loopback
upstream; the only live traffic is the capacity plane to a real
sidecar on a private socket. No test in this file invokes admission
hooks directly: the counting wrappers only observe the production
hooks firing.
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
    """Counting loopback upstream: always 200 (the first attempt never
    reaches it -- it dies pre-dispatch in the stub adapter)."""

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


class _StubRefusedAdapter(LiveAdapter):
    """Counting stub: the first send dies pre-dispatch (connection
    refused: positively not sent), later sends dispatch for real."""

    name = "stub-refused"
    sends = 0
    refused = 0

    def send(self, request, *, timeout=60.0):
        type(self).sends += 1
        if type(self).sends == 1:
            import urllib.error as _urlerr

            type(self).refused += 1
            err = _urlerr.URLError(
                ConnectionRefusedError(111, "Connection refused"))
            # Synthetic positive proof of non-dispatch: the stub opened
            # no socket. "connect_tls" is the transport vocabulary for
            # "the failure was reported before request bytes could be
            # written", which classifies this as NOT_SENT (never
            # UNKNOWN), making the retry provably safe.
            setattr(err, "_gw_transport_diagnostic",
                    {"phase": "connect_tls", "category": "refused",
                     "reused": False})
            raise err
        execution = super().send(request, timeout=timeout)
        return execution


def _wait_until(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return bool(predicate())


def test_go_retry_second_grant_identical_scope(
        monkeypatch, tmp_path_factory, tmp_path):
    """Refused then success: attempt two re-enters under the identical Go
    scope with no Python retry slot, and everything settles."""
    binary = _binary(tmp_path_factory)
    sock = str(tmp_path / "retryrec.sock")
    sidecar = _LiveSidecar(binary, sock, ["--gateway-capacity", "4"])
    go = GoCapacityAuthority(socket_path=sidecar.sock, timeout_s=2.0)

    upstream = HTTPServer(("127.0.0.1", 0), _FlakyUpstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    _FlakyUpstream.hits_200 = 0
    _StubRefusedAdapter.sends = 0
    _StubRefusedAdapter.refused = 0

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
                     "managed-secret-retry-rec", actor="op")
    GatewayHandler.config = config
    GatewayHandler.admission_controller = next(iter(controllers.values()))
    GatewayHandler.admission_controllers = controllers
    GatewayHandler.environments = resolve_environments(config)
    GatewayHandler.credential_manager = manager
    GatewayHandler.model_router = None
    GatewayHandler.provider_adapter = _StubRefusedAdapter()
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
                "environment": request.environment,
                "model_id": request.model_id,
                "target_id": request.target_id,
                "endpoint": request.endpoint,
                "runtime_generation": request.runtime_generation,
                "client_id": request.client_id,
                "workload_class": request.workload_class,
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
                b"X-FI-Local-Client: retry-rec-test\r\n"
                b"Content-Length: " + str(len(payload)).encode()
                + b"\r\nConnection: keep-alive\r\n\r\n" + payload)
            received = b""
            deadline = time.monotonic() + 25.0
            while (b'{\"ok\": true}' not in received
                    and time.monotonic() < deadline):
                chunk = sock_conn.recv(4096)
                if not chunk:
                    break
                received += chunk
            # Drain to EOF before closing: the server answers
            # ``Connection: close``, so EOF follows the response.
            # Closing with unread bytes outstanding sends RST, which
            # the server can observe as a mid-relay disconnect and
            # (correctly, from its evidence) downgrade the settlement.
            # Draining first exercises the intended orderly-close path.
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

        assert received.startswith(b"HTTP/1.1 200 "), received[:120]
        assert b'{\"ok\": true}' in received, received[:300]

        # Exactly two stub sends: the first refused pre-dispatch, the
        # second dispatched for real; the loopback upstream saw exactly
        # one success hit.
        assert _StubRefusedAdapter.sends == 2, _StubRefusedAdapter.sends
        assert _StubRefusedAdapter.refused == 1, _StubRefusedAdapter.refused
        assert _FlakyUpstream.hits_200 == 1, _FlakyUpstream.hits_200

        # Attempt two acquired a second Go grant under the identical
        # provider/account/credential scope as attempt one.
        assert _wait_until(lambda: len(ns.acquires) == 2), ns.acquires
        assert len(ns.acquires) == 2, ns.acquires
        assert [verdict for _, verdict, _ in ns.acquires] == [
            "admitted", "admitted"], ns.acquires
        first, second = ns.requests[0], ns.requests[1]
        assert first["logical_request_id"], first
        assert (second["logical_request_id"]
                == first["logical_request_id"]), (first, second)
        assert second["attempt_id"] != first["attempt_id"], (
            first, second)
        # Full capacity-binding equality: the retry runs under the
        # identical physical identity — never the inbound route alias,
        # never blanked environment/target pins. Endpoint and
        # runtime generation are unset in this fixture, so they assert
        # equality only (the unit tests pin non-trivial values).
        for key in ("provider_id", "account_id", "credential_scope",
                    "environment", "model_id", "target_id",
                    "client_id", "workload_class"):
            assert second[key] == first[key] and first[key] not in (
                "", 0, None), (key, first, second)
        for key in ("endpoint", "runtime_generation"):
            assert second[key] == first[key], (key, first, second)

        # Python recorded no physical retry reservation for the go-mode
        # retry: Go owns the retry budget.
        assert retry_slot_calls == [], retry_slot_calls

        # The failed first attempt settled with a failed verdict (never
        # succeeded); the retry settled succeeded. Distinct grants.
        assert _wait_until(lambda: len(ns.releases) == 2), ns.releases
        assert len(ns.releases) == 2, ns.releases
        assert ns.releases[0][2] == "failed", ns.releases
        assert ns.releases[0][3] is True, ns.releases
        assert ns.releases[1][2] == "succeeded", ns.releases
        assert ns.releases[1][3] is True, ns.releases
        assert ns.releases[0][0] != ns.releases[1][0], ns.releases
        assert all(outcome != "succeeded" or rid == ns.releases[1][0]
                   for rid, _, outcome, _ in ns.releases), ns.releases
        # P0-B: both physical attempts ran through the production
        # execution handoff — two grants, two execution-slot
        # transitions. Terminal zero counters alone prove nothing.
        assert len(ns.grants) == 2, ns.grants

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
