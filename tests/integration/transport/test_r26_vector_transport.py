"""LOC-R26 tests: generation-pinned transport seam, managed Vector IPC, and differential parity."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
import time
import pytest

from gateway.config import GatewayConfig
from gateway.providers.base import (
    PreDispatchValidationError,
    ProviderRequest,
    TransportPolicy,
)
from gateway.providers.transport_backend import (
    IsolatedConnectionPool,
    IsolatedConnectionPoolKey,
    ManagedTransportAttempt,
    PythonTransportBackend,
    ShadowTransportBackend,
    TransportExecutionContext,
    VectorManagedTransportBackend,
    VectorTransportUncertainError,
    select_transport_backend,
)
from gateway.providers.transport_send import ProviderSendMixin
from gateway.providers.vector_ipc_worker import ManagedVectorIPCWorker
from gateway.runtime.context import RuntimeGeneration


class _LocalTestAdapter(ProviderSendMixin):
    name = "synthetic-r26"

    def transport_policy(self) -> TransportPolicy:
        return TransportPolicy(allow_http=True, follow_redirects=False, use_environment_proxies=False)


class _ProtocolHandler(BaseHTTPRequestHandler):
    # Explicit HTTP/1.1 keep-alive: the pool-isolation test depends on
    # resp.will_close being False so an idle connection is re-pooled; never
    # leave that to a handler default.
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args) -> None:
        return

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length else b"{}"
        req_obj = json.loads(raw.decode("utf-8"))

        if self.path == "/v1/chat/completions" and req_obj.get("stream"):
            frames = (
                b'data: {"choices":[{"delta":{"content":"hello","tool_calls":[{"id":"c1","function":{"name":"f","arguments":"{}"}}]}}]}\n\n'
                b"data: [DONE]\n\n"
            )
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(frames)))
            self.end_headers()
            self.wfile.write(frames)
            return

        if self.path == "/v1/messages":
            payload = json.dumps({
                "id": "msg_1",
                "type": "message",
                "content": [{"type": "tool_use", "id": "tu_1", "name": "lookup", "input": {"k": "v"}}],
                "stop_reason": "tool_use",
            }).encode("utf-8")
        elif self.path == "/v1/responses":
            payload = json.dumps({
                "id": "resp_1",
                "status": "completed",
                "output": [{"type": "reasoning", "summary": "2+2=4"}],
            }).encode("utf-8")
        elif self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "https://evil.example/leak")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        else:
            payload = json.dumps({
                "id": "chatcmpl-1",
                "choices": [{
                    "message": {
                        "role": "assistant",
                        "reasoning_content": "step",
                        "content": '{"ok":true}',
                    },
                    "finish_reason": "stop",
                }],
            }).encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


@pytest.fixture()
def synthetic_http_server():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _ProtocolHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        srv.shutdown()
        srv.server_close()


def _ctx(attempt_id: str = "att-1", *, stream: bool = False, allow_http: bool = True, cred_ver: str = "v1", deadline_offset: float = 10.0, synthetic_comparison: bool = False):
    return TransportExecutionContext(
        attempt=ManagedTransportAttempt(
            logical_request_id="req-1",
            attempt_id=attempt_id,
            runtime_generation=5,
            provider="openai",
            account="acct-a",
            model="gpt-4o",
            credential_version=cred_ver,
            deadline_monotonic=time.monotonic() + deadline_offset,
            max_response_bytes=1024 * 1024,
            max_stream_bytes=4 * 1024 * 1024,
        ),
        transport_policy=TransportPolicy(allow_http=allow_http, follow_redirects=False, use_environment_proxies=False),
        timeout_seconds=10.0,
        stream=stream,
        synthetic_comparison=synthetic_comparison,
    )


def test_r26_differential_protocol_parity_python_vs_managed_vector(tmp_path: Path, synthetic_http_server: str):
    sock_path = str(tmp_path / "vector.sock")
    worker = ManagedVectorIPCWorker(sock_path)
    worker.start()
    try:
        py_be = PythonTransportBackend(_LocalTestAdapter())
        vec_be = VectorManagedTransportBackend(socket_path=sock_path)

        for path, payload in (
            ("/v1/chat/completions", {"model": "gpt-4o", "messages": []}),
            ("/v1/messages", {"model": "claude-3-7-sonnet", "messages": []}),
            ("/v1/responses", {"model": "o3-mini", "input": "hi"}),
            ("/redirect", {}),
        ):
            req = ProviderRequest(
                method="POST",
                url=f"{synthetic_http_server}{path}",
                headers={"Content-Type": "application/json"},
                body=json.dumps(payload).encode("utf-8"),
            )
            py_ex = py_be.execute(req, context=_ctx(f"py-{path}"))
            vec_ex = vec_be.execute(req, context=_ctx(f"vec-{path}"))
            assert py_ex.response.status == vec_ex.response.status
            py_body = py_ex.response.body or (py_ex.response.stream.read() if py_ex.response.stream is not None else b"")
            assert py_body == vec_ex.response.body
            assert "location" not in vec_ex.response.headers

        # Streaming SSE differential parity
        stream_req = ProviderRequest(
            method="POST",
            url=f"{synthetic_http_server}/v1/chat/completions",
            headers={"Content-Type": "application/json"},
            body=json.dumps({"model": "gpt-4o", "stream": True}).encode("utf-8"),
        )
        vec_stream_ex = vec_be.execute(stream_req, context=_ctx("vec-stream", stream=True))
        assert vec_stream_ex.response.status == 200
        streamed = vec_stream_ex.response.stream.read(8192)
        assert b"[DONE]" in streamed
        assert b"tool_calls" in streamed
        vec_stream_ex.response.stream.close()
    finally:
        worker.stop()


def test_r26_peer_uid_mismatch_and_expired_deadline_rejected_pre_dispatch(tmp_path: Path, synthetic_http_server: str):
    sock_path = str(tmp_path / "vector-uid.sock")
    worker = ManagedVectorIPCWorker(sock_path)
    worker.start()
    try:
        # Wrong expected UID fails pre-dispatch (NOT_SENT)
        bad_uid_be = VectorManagedTransportBackend(socket_path=sock_path, expected_uid=os.getuid() + 99999)
        req = ProviderRequest(method="POST", url=f"{synthetic_http_server}/v1/chat/completions", headers={}, body=b"{}")
        with pytest.raises(PreDispatchValidationError, match="peer UID mismatch"):
            bad_uid_be.execute(req, context=_ctx("uid-fail"))
        assert len(worker.executed_attempts) == 0

        # Expired deadline fails pre-dispatch
        good_be = VectorManagedTransportBackend(socket_path=sock_path)
        with pytest.raises(PreDispatchValidationError, match="deadline expired"):
            good_be.execute(req, context=_ctx("expired", deadline_offset=-1.0))
        assert len(worker.executed_attempts) == 0

        # Plain-text HTTP forbidden when policy allow_http=False
        with pytest.raises(PreDispatchValidationError, match="plain-text HTTP"):
            good_be.execute(req, context=_ctx("no-http", allow_http=False))
        assert len(worker.executed_attempts) == 0
    finally:
        worker.stop()


def test_r26_ipc_drop_after_dispatch_preserves_uncertain_outcome(tmp_path: Path, synthetic_http_server: str):
    sock_path = str(tmp_path / "vector-drop.sock")
    worker = ManagedVectorIPCWorker(sock_path, inject_drop_after_dispatch=True)
    worker.start()
    try:
        vec_be = VectorManagedTransportBackend(socket_path=sock_path)
        req = ProviderRequest(method="POST", url=f"{synthetic_http_server}/v1/chat/completions", headers={}, body=b"{}")
        with pytest.raises(VectorTransportUncertainError, match="outcome unknown"):
            vec_be.execute(req, context=_ctx("drop-1"))
        # Worker executed it once and NEVER retried or fell back.
        assert len(worker.executed_attempts) == 1
    finally:
        worker.stop()


def test_r26_connection_pool_isolation_and_credential_drain(tmp_path: Path, synthetic_http_server: str):
    sock_path = str(tmp_path / "vector-pool.sock")
    pool = IsolatedConnectionPool()
    worker = ManagedVectorIPCWorker(sock_path, pool=pool)
    worker.start()
    try:
        vec_be = VectorManagedTransportBackend(socket_path=sock_path)
        req = ProviderRequest(method="POST", url=f"{synthetic_http_server}/v1/chat/completions", headers={}, body=b"{}")

        # 1st request with credential v1 -> miss
        ex1 = vec_be.execute(req, context=_ctx("p1", cred_ver="v1"))
        assert ex1.response.transport_timings["connection_reused"] is False
        # 2nd request with same credential v1 -> reuse hit
        ex2 = vec_be.execute(req, context=_ctx("p2", cred_ver="v1"))
        assert ex2.response.transport_timings["connection_reused"] is True
        # 3rd request with rotated credential v2 -> MUST NOT reuse v1 socket!
        ex3 = vec_be.execute(req, context=_ctx("p3", cred_ver="v2"))
        assert ex3.response.transport_timings["connection_reused"] is False

        # Draining credential v1 closes only v1 idle sockets. The worker
        # releases each connection on its own thread AFTER the response
        # frame reaches the client, so under runner load the v2 idle entry
        # can land seconds after execute() returns. Wait bounded for the
        # v2 release specifically: poll the pool's credential-scoped
        # buckets until a live v2 socket is idle (a total-count wait can
        # be satisfied by the wrong entry or expire on a starved worker
        # thread; both produced intermittent hosted-CI failures).
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            idle = pool.stats()["idle_connections"]
            if idle >= 1 and any(
                key.credential_version == "v2" and bucket
                for key, bucket in list(pool._pools.items())
            ):
                break
            time.sleep(0.05)
        drained = pool.drain_credential(provider="openai", account="acct-a", credential_version="v1")
        assert drained == 1
        assert pool.stats()["idle_connections"] == 1
    finally:
        worker.stop()


def test_r26_shadow_backend_never_sends_two_live_requests(tmp_path: Path, synthetic_http_server: str):
    sock_path = str(tmp_path / "vector-shadow.sock")
    worker = ManagedVectorIPCWorker(sock_path)
    worker.start()
    try:
        shadow = select_transport_backend("shadow", adapter=_LocalTestAdapter(), vector_socket=sock_path)
        assert isinstance(shadow, ShadowTransportBackend)
        req = ProviderRequest(method="POST", url=f"{synthetic_http_server}/v1/chat/completions", headers={}, body=b"{}")

        # Live request (synthetic_comparison=False): shadow worker MUST NOT receive a second request.
        ex_live = shadow.execute(req, context=_ctx("live-1", synthetic_comparison=False))
        assert ex_live.response.status == 200
        assert len(worker.executed_attempts) == 0

        # Explicit synthetic comparison: shadow compares content-free status & latency.
        ex_syn = shadow.execute(req, context=_ctx("syn-1", synthetic_comparison=True))
        assert ex_syn.response.status == 200
        assert len(worker.executed_attempts) == 1
        assert shadow.comparisons[0]["status_match"] is True
    finally:
        worker.stop()


def test_r26_http2_never_inferred_and_generation_defaults_to_python():
    cfg = GatewayConfig()
    assert cfg.transport_backend == "python"
    gen = RuntimeGeneration(generation=1, config=cfg)
    assert gen.transport_backend == "python"

    vec = VectorManagedTransportBackend(
        socket_path="/tmp/unused.sock",
        qualified_http2_origins=frozenset({"https://api.openai.com:443"}),
    )
    caps = vec.capabilities()
    assert caps.http2_qualified_for("https://api.openai.com:443") is True
    assert caps.http2_qualified_for("https://unqualified.example:443") is False


# ---------------------------------------------------------------------------
# LOC finding 10: strict chunk payload validation at the reader boundary.
# ---------------------------------------------------------------------------

@pytest.fixture
def _reader_pair():
    import socket

    from gateway.providers.transport_backend import _IPCStreamReader, send_ipc_frame

    a, b = socket.socketpair()
    a.settimeout(0.3)
    reader = _IPCStreamReader(a, 4096)
    yield a, b, reader, send_ipc_frame
    for s in (a, b):
        try:
            s.close()
        except OSError:
            pass


@pytest.mark.parametrize("payload", ["!!!", "", "x", "eA==extra", "!!!!", "  eA==  "])
def test_r26_ipc_malformed_chunk_raises_uncertain_and_closes(_reader_pair, payload):
    import socket

    a, b, reader, send = _reader_pair
    send(b, {"type": "chunk", "data_b64": payload})
    send(b, {"type": "chunk", "data_b64": "eA=="})
    with pytest.raises(VectorTransportUncertainError):
        reader.read(1024)
    assert a.fileno() == -1
    # The valid chunk after the malformed one must NOT be delivered: the
    # reader is closed, so no further read returns any buffered data.
    assert reader._closed and not reader._buf


def test_r26_ipc_nonstring_data_b64_raises_uncertain_and_closes(_reader_pair):
    a, b, reader, send = _reader_pair
    send(b, {"type": "chunk", "data_b64": 120})
    with pytest.raises(VectorTransportUncertainError):
        reader.read(1024)
    assert a.fileno() == -1


def test_r26_ipc_cumulative_stream_limit_raises_uncertain_and_closes(_reader_pair):
    a, b, reader, send = _reader_pair
    send(b, {"type": "chunk", "data_b64": "eHh4eHh4eHg="})  # 8 bytes
    assert reader.read(1024) == b"xxxxxxxx"
    # 8 + 12 > max_stream_bytes(16 for this reader) -> uncertain + close.
    reader._max_stream_bytes = 16
    send(b, {"type": "chunk", "data_b64": "eHh4eHh4eHh4"})
    with pytest.raises(VectorTransportUncertainError):
        reader.read(1024)
    assert a.fileno() == -1


def test_r26_ipc_end_frame_is_clean_eof(_reader_pair):
    a, b, reader, send = _reader_pair
    send(b, {"type": "chunk", "data_b64": "eA=="})
    assert reader.read(1024) == b"x"
    send(b, {"type": "end"})
    assert reader.read(1024) == b""
    assert a.fileno() == -1
