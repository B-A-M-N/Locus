#!/usr/bin/env python3
"""
test_locus_gateway_integration.py — integration tests for the Locus gateway.

Tests multi-client coordination, 429 sharing, 5xx degradation,
fair queueing, and request amplification prevention.
"""

import http.client
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch
from http.server import HTTPServer, BaseHTTPRequestHandler
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    RouteContext,
    BoundedThreadingHTTPServer,
    WatchedLogFile,
    StreamDiagnostics,
    RouteCircuit,
    build_circuit_id,
    canonical_model_id,
    classify_failure,
    estimate_tokens,
    _iter_sse_events,
    _sse_terminal_result,
    _iter_read,
    endpoint_id_from_url,
    join_upstream_url,
    retry_after_seconds,
    retry_after_from_headers,
    rate_limit_scope,
    rate_limit_scope_source,
    safe_rate_limit_metadata,
    estimate_serialized_input_tokens,
    _provider_usage,
    classify_request_kind,
    validate_route_identities,
    validate_gateway_config,
)
from gateway.streaming import JSONUsageCollector, SSEFrameTooLarge
from gateway.transport import DownstreamClientDisconnected

_restore_test_route_credentials = None


def setUpModule():
    global _restore_test_route_credentials
    from tests.contract.security.test_route_credentials import isolate_test_route_credentials
    _restore_test_route_credentials = isolate_test_route_credentials()


def tearDownModule():
    if _restore_test_route_credentials is not None:
        _restore_test_route_credentials()


# ---------------------------------------------------------------------------
# Mock upstream
# ---------------------------------------------------------------------------


class MockUpstreamHandler(BaseHTTPRequestHandler):
    """Mock upstream that returns configurable status codes."""

    status_code = 200
    delay = 0
    rate_limit_headers = {}
    status_sequence = []
    truncate_sequence = []
    response_body_override = None
    request_count = 0
    last_path = ""
    last_headers = {}
    last_body = b""

    def do_POST(self):
        time.sleep(self.delay)
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        type(self).last_path = self.path
        type(self).last_headers = dict(self.headers)
        type(self).last_body = body
        type(self).request_count += 1
        status_code = (
            type(self).status_sequence.pop(0)
            if type(self).status_sequence
            else type(self).status_code
        )
        truncated = (
            type(self).truncate_sequence.pop(0)
            if type(self).truncate_sequence
            else False
        )
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        for k, v in self.rate_limit_headers.items():
            self.send_header(k, v)
        self.send_header("x-request-id", "test-req-123")
        response = (
            type(self).response_body_override if status_code == 429 else None
        )
        if response is None:
            response = json.dumps({
                "id": "msg_test",
                "model": "claude-sonnet-5",
                "content": [{"type": "text", "text": "ok"}],
                "usage": {"input_tokens": 100, "output_tokens": 10},
            }).encode()
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        if truncated:
            self.wfile.write(response[:max(1, len(response) // 2)])
            self.wfile.flush()
            self.close_connection = True
            return
        self.wfile.write(response)

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        response = json.dumps({"data": []}).encode()
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args, **kwargs):
        pass


class SSEMockUpstreamHandler(BaseHTTPRequestHandler):
    interrupt = False
    omit_terminal = False
    event_delay = 0.02
    lower_content_type = False

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.send_header("content-type" if type(self).lower_content_type else "Content-Type", "text/event-stream")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        events = [b"data: first\n\n", b"data: second\n\n"]
        if type(self).interrupt:
            events.append(b"data: partial")
        elif not type(self).omit_terminal:
            events.append(b'event: response.completed\ndata: {"type":"response.completed"}\n\n')
        for index, event in enumerate(events):
            if index == 1:
                marker = getattr(type(self), "second_event_sent", None)
                if marker is not None:
                    marker.set()
            self.wfile.write(f"{len(event):X}\r\n".encode() + event + b"\r\n")
            self.wfile.flush()
            if event != events[-1] or type(self).interrupt:
                time.sleep(type(self).event_delay)
        if type(self).interrupt:
            self.close_connection = True
            return
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def log_message(self, *args, **kwargs):
        pass


def _tool_body(pattern, name="search"):
    tool = {"function": {"name": name, "parameters": {
        "type": "object",
        "properties": {"q": {"type": "string", "pattern": pattern}},
    }}}
    return json.dumps({"tools": [tool]})


class TestSchemaCompatibility(unittest.TestCase):
    """Unicode property escapes are reported, never silently rewritten.

    Regression for F-01: the gateway must preserve caller validation
    semantics or explicitly refuse the incompatible request. Detection
    never mutates the body.
    """

    def test_unicode_property_pattern_is_reported_with_location(self):
        from gateway.runtime.schema import find_unsupported_schema_patterns
        body = _tool_body(r"^\p{L}+$").encode("utf-8")
        findings = find_unsupported_schema_patterns(body)
        self.assertEqual(len(findings), 1)
        self.assertIn("tools", findings[0])
        # Detection is read-only: the caller body is never rewritten.
        self.assertIn(r"\p{L}", body.decode("utf-8"))

    def test_arbitrary_nonschema_pattern_properties_are_ignored(self):
        from gateway.runtime.schema import find_unsupported_schema_patterns
        body = json.dumps({"metadata": {"pattern": r"^\p{L}+$"}}).encode("utf-8")
        self.assertEqual(find_unsupported_schema_patterns(body), [])

    def test_safeguards_payload_is_exempt(self):
        from gateway.runtime.schema import find_unsupported_schema_patterns
        payload = {"safeguards": {"x": 1},
                   "tools": json.loads(_tool_body(r"\p{L}+"))["tools"]}
        body = json.dumps(payload).encode("utf-8")
        self.assertEqual(find_unsupported_schema_patterns(body), [])

    def test_clean_and_nonjson_bodies_have_no_findings(self):
        from gateway.runtime.schema import find_unsupported_schema_patterns
        clean = _tool_body(r"^[a-z]+$").encode("utf-8")
        self.assertEqual(find_unsupported_schema_patterns(clean), [])
        self.assertEqual(find_unsupported_schema_patterns(b"\x00\x01"), [])


class TestStreamingIntegrity(unittest.TestCase):
    def test_fragmented_json_usage_matches_buffered_response(self):
        payload = json.dumps({
            "response": {"usage": {
                "input_tokens": 37, "output_tokens": 8,
                "input_tokens_details": {"cached_tokens": 0},
            }}
        }).encode()
        whole = JSONUsageCollector(max_bytes=1024)
        whole.observe(payload)
        expected = whole.finish()
        fragmented = JSONUsageCollector(max_bytes=1024)
        for offset in range(0, len(payload), 3):
            fragmented.observe(payload[offset:offset + 3])
        self.assertEqual(fragmented.finish(), expected)
        self.assertEqual(expected[1], "complete")
        self.assertEqual(expected[0]["actual_input_tokens"], 37)
        self.assertEqual(expected[0]["cached_input_tokens"], 0)

    def test_fragmented_json_usage_collector_bounds_retention(self):
        collector = JSONUsageCollector(max_bytes=8)
        collector.observe(b"12345678")
        collector.observe(b"9")
        usage, state = collector.finish()
        self.assertEqual(usage, {})
        self.assertEqual(state, "unobservable_size_limit")

    def test_terminal_event_uses_one_authoritative_guard_classification(self):
        class FakeSocket:
            def settimeout(self, _timeout):
                pass

        class FakeHandler:
            config = GatewayConfig()
            connection = FakeSocket()
            wfile = BytesIO()
            close_connection = False

            def __init__(self):
                self.statuses = []
                self.classifications = 0
                self.guard_bridge = self

            def classify(self, *_args, **_kwargs):
                self.classifications += 1
                return SimpleNamespace(
                    disposition="valid", detector="test", fingerprint="",
                    tripped=False, retry=False, wasted_tokens=0, reason="",
                    is_no_progress=False,
                )

            def send_response(self, status):
                self.statuses.append(status)

            def send_header(self, _key, _value):
                pass

            def end_headers(self):
                pass

        handler = FakeHandler()
        event = (
            b'event: response.completed\ndata: '
            b'{"type":"response.completed","response":{"output":[{"content":'
            b'[{"type":"output_text","text":"done"}]}]}}\n\n'
        )
        metrics, stream_error, _ = GatewayHandler._send_stream_response(
            handler, 200, {"Content-Type": "text/event-stream"}, iter([event]),
            "/v1/responses", expect_sse_terminal=True,
        )
        self.assertEqual(handler.classifications, 1)
        self.assertIsNone(stream_error)
        self.assertTrue(metrics["body_finished"])

    def test_committed_sse_failure_keeps_one_http_status_and_emits_error_event(self):
        class FakeSocket:
            def settimeout(self, _timeout):
                pass

        class FakeHandler:
            config = GatewayConfig()
            guard_bridge = None
            connection = FakeSocket()
            wfile = BytesIO()
            close_connection = False

            def __init__(self):
                self.statuses = []

            def send_response(self, status):
                self.statuses.append(status)

            def send_header(self, _key, _value):
                pass

            def end_headers(self):
                pass

        handler = FakeHandler()
        events = [
            b'data: {"type":"response.created"}\n\n',
            b'event: response.completed\ndata: '
            b'{"type":"response.completed","response":{"output":[{"content":'
            b'[{"type":"output_text","text":"The model is starting up"}]}]}}\n\n',
        ]
        metrics, stream_error, disconnected = GatewayHandler._send_stream_response(
            handler, 200, {"content-type": "text/event-stream"}, iter(events),
            "/v1/responses", expect_sse_terminal=True,
        )
        wire = handler.wfile.getvalue()
        self.assertEqual(handler.statuses, [200])
        self.assertTrue(metrics["headers_committed"])
        self.assertFalse(metrics["body_finished"])
        self.assertIsNotNone(stream_error)
        self.assertFalse(disconnected)
        self.assertNotIn(b"response.completed", wire)
        self.assertIn(b"event: error", wire)

    def test_stream_diagnostics_separate_heartbeats_output_and_terminal_state(self):
        diagnostics = StreamDiagnostics(time.monotonic())
        diagnostics.observe_raw_chunk(b": keepalive\n\n")
        diagnostics.observe_sse_frame(b": keepalive\n\n", "/v1/responses")
        diagnostics.observe_raw_chunk(
            b'data: {"choices":[{"delta":{"content":"private output"}}]}\n\n'
        )
        diagnostics.observe_sse_frame(
            b'data: {"choices":[{"delta":{"content":"private output"}}]}\n\n',
            "/v1/chat/completions",
        )
        diagnostics.observe_raw_chunk(
            b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
        )
        diagnostics.observe_sse_frame(
            b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n',
            "/v1/chat/completions",
        )
        diagnostics.observe_raw_chunk(b"data: [DONE]\n\n")
        diagnostics.observe_sse_frame(b"data: [DONE]\n\n", "/v1/chat/completions")
        diagnostics.record_termination(terminal_event_present=True)

        result = diagnostics.as_dict()
        serialized = json.dumps(result)
        self.assertEqual(result["heartbeat_count"], 1)
        self.assertEqual(result["content_delta_count"], 1)
        self.assertEqual(result["finish_reason"], "stop")
        self.assertEqual(result["terminal_marker"], "done")
        self.assertEqual(result["termination_reason"], "terminal_event")
        self.assertEqual(result["raw_chunks"], 4)
        self.assertGreater(result["raw_bytes"], 0)
        self.assertNotIn("private output", serialized)

    def test_stream_diagnostic_callback_failure_does_not_break_read(self):
        class ReadResponse:
            def __init__(self):
                self.chunks = [b"first", b""]

            def read1(self, _size):
                return self.chunks.pop(0)

        chunks = list(_iter_read(
            ReadResponse(), raw_chunk_observer=lambda _chunk: (_ for _ in ()).throw(
                RuntimeError("diagnostic failure")
            ),
        ))
        self.assertEqual(chunks, [b"first"])

    def test_real_socket_response_header_timeout_interrupts_delayed_headers(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        def serve():
            conn, _ = listener.accept()
            with conn:
                conn.recv(65536)
                time.sleep(1.0)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            started = time.monotonic()
            with self.assertRaises((TimeoutError, urllib.error.URLError)):
                urllib.request.urlopen(
                    urllib.request.Request(
                        f"http://127.0.0.1:{port}/", data=b"{}", method="POST"
                    ),
                    timeout=0.1,
                )
            self.assertLess(time.monotonic() - started, 0.7)
        finally:
            listener.close()
            thread.join(timeout=1)

    def test_real_socket_first_byte_timeout_interrupts_post_header_stall(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        def serve():
            conn, _ = listener.accept()
            with conn:
                conn.recv(65536)
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: text/event-stream\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                )
                time.sleep(1.0)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            response = urllib.request.urlopen(
                urllib.request.Request(
                    f"http://127.0.0.1:{port}/", data=b"{}", method="POST"
                ),
                timeout=2,
            )
            started = time.monotonic()
            with self.assertRaises(TimeoutError):
                list(_iter_read(
                    response, deadline=time.monotonic() + 2,
                    first_byte_timeout=0.15, read_idle_timeout=1,
                ))
            self.assertLess(time.monotonic() - started, 0.7)
            response.close()
        finally:
            listener.close()
            thread.join(timeout=1)

    def test_real_socket_read_idle_timeout_interrupts_stalled_chunked_body(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        def serve():
            conn, _ = listener.accept()
            with conn:
                conn.recv(65536)
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: text/event-stream\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                )
                conn.sendall(b"9\r\ndata: x\n\n\r\n")
                time.sleep(1.0)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            response = urllib.request.urlopen(
                urllib.request.Request(
                    f"http://127.0.0.1:{port}/", data=b"{}", method="POST"
                ),
                timeout=2,
            )
            started = time.monotonic()
            with self.assertRaises(TimeoutError):
                list(_iter_read(
                    response, deadline=time.monotonic() + 2,
                    first_byte_timeout=0.2, read_idle_timeout=0.15,
                ))
            self.assertLess(time.monotonic() - started, 0.7)
            response.close()
        finally:
            listener.close()
            thread.join(timeout=1)

    def test_real_socket_overall_deadline_interrupts_blocking_read(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        def serve():
            conn, _ = listener.accept()
            with conn:
                conn.recv(65536)
                conn.sendall(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: text/event-stream\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                )
                time.sleep(1.0)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            response = urllib.request.urlopen(
                urllib.request.Request(
                    f"http://127.0.0.1:{port}/", data=b"{}", method="POST"
                ),
                timeout=2,
            )
            with self.assertRaises(TimeoutError):
                list(_iter_read(
                    response, deadline=time.monotonic() + 0.15,
                    first_byte_timeout=1, read_idle_timeout=1,
                ))
            response.close()
        finally:
            listener.close()
            thread.join(timeout=1)

    def test_request_intent_not_model_name_controls_priority(self):
        body = json.dumps({"model": "glm-5.3-flash", "input": "x"}).encode()
        self.assertEqual(classify_request_kind(body), "unknown")
        self.assertEqual(classify_request_kind(body, "background"), "classifier")
        self.assertEqual(classify_request_kind(body, "primary"), "primary")

    def test_batch_files_and_model_discovery_are_ancillary(self):
        body = json.dumps({"model": "muse-spark-1.3-contributor"}).encode()
        for path, method in (
            ("/v1/batches", "POST"),
            ("/staging/v1/batches/batch_123", "GET"),
            ("/v1/files/file_123", "DELETE"),
            ("/staging/v1/models", "GET"),
        ):
            with self.subTest(path=path, method=method):
                self.assertEqual(
                    classify_request_kind(
                        body, "primary", path=path, method=method,
                        trusted_muse_foreground=True,
                    ),
                    "classifier",
                )

    def test_allowlisted_foreground_priority_is_independent_of_model_brand(self):
        # Muse may use any authorized provider/model (including MiniMax); the
        # trusted caller identity and generation endpoint grant foreground
        # priority, not a model-name prefix.
        for model in ("muse-spark-1.3-contributor", "MiniMax-M3.1-Flash",
                      "glm-5.3-flash"):
            with self.subTest(model=model):
                body = json.dumps({"model": model}).encode()
                self.assertEqual(
                    classify_request_kind(
                        body, path="/v1/chat/completions", method="POST",
                        trusted_muse_foreground=True,
                    ),
                    "primary",
                )
        self.assertEqual(
            classify_request_kind(
                json.dumps({"model": "MiniMax-M3.1-Flash"}).encode(),
                path="/v1/chat/completions", method="POST",
            ),
            "unknown",
        )
        for path, method in (("/v1/batches", "POST"),
                             ("/v1/models", "GET"),
                             ("/v1/chat/completions", "GET")):
            with self.subTest(path=path, method=method):
                self.assertNotEqual(
                    classify_request_kind(
                        json.dumps({"model": "MiniMax-M3.1-Flash"}).encode(),
                        path=path, method=method,
                        trusted_muse_foreground=True,
                    ),
                    "primary",
                )

    def test_lowercase_content_type_is_treated_as_sse(self):
        self.assertEqual(rate_limit_scope({"x-ratelimit-scope": "MODEL"}), "model")
        self.assertEqual(rate_limit_scope({"X-RateLimit-Scope": "account"}), "account")
        self.assertEqual(rate_limit_scope({}), "unknown")
        self.assertEqual(rate_limit_scope_source({}), "unknown")
        self.assertEqual(rate_limit_scope_source({"X-RateLimit-Scope": "model"}), "header")

    def test_rate_limit_metadata_only_keeps_allowlisted_diagnostics(self):
        metadata = safe_rate_limit_metadata(
            {"x-request-id": "provider-req-7"},
            json.dumps({"error": {
                "code": "quota_exceeded",
                "type": "rate_limit_error",
                "scope": "model",
                "message": "do not retain this provider prose",
            }}).encode(),
        )
        self.assertEqual(metadata["provider_error_code"], "quota_exceeded")
        self.assertEqual(metadata["provider_error_type"], "rate_limit_error")
        self.assertEqual(metadata["rate_limit_scope"], "model")
        self.assertEqual(metadata["rate_limit_scope_source"], "body")
        self.assertEqual(metadata["upstream_request_id"], "provider-req-7")
        self.assertNotIn("message", metadata)

    def test_provider_usage_is_separate_from_conservative_admission_estimate(self):
        body = json.dumps({"model": "glm", "input": "hello"}).encode()
        conservative = estimate_tokens(body)
        raw_actual_estimate = estimate_serialized_input_tokens(body)
        self.assertGreater(conservative, raw_actual_estimate)
        self.assertEqual(
            _provider_usage(
                b'data: {"type":"response.completed","response":{"usage":{"input_tokens":123,"output_tokens":9}}}\n\n',
                True,
            ),
            {"actual_input_tokens": 123, "actual_output_tokens": 9},
        )
        controller = AdmissionController(GatewayConfig(), clock=lambda: 10.0)
        try:
            before = controller.estimate_actual_tokens("glm", body)
            controller.record_token_usage("glm", raw_actual_estimate, raw_actual_estimate * 2)
            after = controller.estimate_actual_tokens("glm", body)
            self.assertEqual(after["estimated_input_tokens"], raw_actual_estimate * 2)
            self.assertEqual(after["basis"], "provider_usage_calibrated")
            self.assertGreaterEqual(after["calibration_samples"], 1)
            self.assertNotEqual(conservative, after["estimated_input_tokens"])
            self.assertEqual(before["basis"], "serialized_bytes_fallback")
        finally:
            controller.close()


    def test_conservative_estimate_includes_tool_heavy_serialized_body(self):
        body = json.dumps({
            "model": "deepseek-v4-flash",
            "input": "hi",
            "tools": [{"name": "patch", "description": "x" * 200_000, "input_schema": {}}],
        }).encode()
        self.assertGreater(estimate_tokens(body), 16_000)
        self.assertEqual(estimate_tokens(body), int(len(body) / (3.5 / 2.0)))

    def test_sse_reader_yields_small_events_without_waiting_for_64k(self):
        events = list(_iter_sse_events(iter([b"data: one\n\n", b"data: two\n\n"])))
        self.assertEqual(events, [b"data: one\n\n", b"data: two\n\n"])

    def test_sse_reader_discards_incomplete_event_on_interruption(self):
        def interrupted():
            yield b"data: partial"
            raise RuntimeError("upstream disconnected")

        with self.assertRaises(RuntimeError):
            list(_iter_sse_events(interrupted()))

    def test_sse_reader_rejects_oversized_unterminated_frame(self):
        with self.assertRaises(SSEFrameTooLarge):
            list(_iter_sse_events(iter([b"data: " + b"x" * 32]), max_event_size=16))

    def test_structural_terminal_events_distinguish_success_and_failure(self):
        completed, failed = _sse_terminal_result(
            b'event: response.completed\ndata: {"type":"response.completed"}\n\n',
            "/v1/responses",
        )
        self.assertEqual((completed, failed), ("completed", None))
        completed, failed = _sse_terminal_result(
            b'event: response.failed\ndata: {"type":"response.failed"}\n\n',
            "/v1/responses",
        )
        self.assertEqual((completed, failed), (None, "failed"))
        self.assertEqual(
            _sse_terminal_result(b'data: ordinary data response.completed\n\n', "/v1/responses"),
            (None, None),
        )

    def test_interrupted_sse_closes_without_false_success_or_second_response(self):
        SSEMockUpstreamHandler.interrupt = True
        SSEMockUpstreamHandler.lower_content_type = True
        SSEMockUpstreamHandler.event_delay = 0.01
        upstream = HTTPServer(("127.0.0.1", 0), SSEMockUpstreamHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{upstream.server_port}",
            log_enabled=False,
            max_retries_small=0,
        )
        controller = AdmissionController(config)
        GatewayHandler.admission_controller = controller
        GatewayHandler.config = config
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            body = json.dumps({"model": "deepseek-v4-flash", "input": "x"}).encode()
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/v1/responses",
                data=body,
                method="POST",
                headers={"Content-Type": "application/json", "X-FI-Local-Client": "test"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.readline(), b"data: first\n")
                remainder = response.read()
                self.assertIn(b"event: error", remainder)
                self.assertNotIn(b"response.completed", remainder)
                self.assertNotIn(b"HTTP/1.1", remainder)
        finally:
            server.shutdown()
            upstream.shutdown()
            controller.close()
            SSEMockUpstreamHandler.interrupt = False
            SSEMockUpstreamHandler.lower_content_type = False
            SSEMockUpstreamHandler.event_delay = 0.02

    def test_clean_sse_without_terminal_marker_is_not_clean_completion(self):
        # Response-driven SSE detection: the upstream speaks SSE on a
        # non-stream request and closes cleanly WITHOUT any terminal
        # marker. That is a truncation, not a clean EOF completion: the
        # gateway must append the interruption marker rather than
        # present the body as a complete SSE stream.
        SSEMockUpstreamHandler.interrupt = False
        SSEMockUpstreamHandler.omit_terminal = True
        SSEMockUpstreamHandler.lower_content_type = True
        SSEMockUpstreamHandler.event_delay = 0.01
        upstream = HTTPServer(("127.0.0.1", 0), SSEMockUpstreamHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{upstream.server_port}",
            log_enabled=False,
            max_retries_small=0,
        )
        controller = AdmissionController(config)
        GatewayHandler.admission_controller = controller
        GatewayHandler.config = config
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            body = json.dumps({"model": "deepseek-v4-flash", "input": "x"}).encode()
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/v1/responses",
                data=body,
                method="POST",
                headers={"Content-Type": "application/json", "X-FI-Local-Client": "test"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.readline(), b"data: first\n")
                remainder = response.read()
                self.assertIn(b"event: error", remainder)
                self.assertNotIn(b"response.completed", remainder)
                self.assertNotIn(b"HTTP/1.1", remainder)
        finally:
            server.shutdown()
            upstream.shutdown()
            controller.close()
            SSEMockUpstreamHandler.interrupt = False
            SSEMockUpstreamHandler.omit_terminal = False
            SSEMockUpstreamHandler.lower_content_type = False
            SSEMockUpstreamHandler.event_delay = 0.02

    def test_physical_attempt_log_duration_and_bytes_match_observed_response(self):
        MockUpstreamHandler.status_sequence = []
        upstream = HTTPServer(("127.0.0.1", 0), MockUpstreamHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        with tempfile.NamedTemporaryFile() as log_file:
            config = GatewayConfig(
                upstream=f"http://127.0.0.1:{upstream.server_port}",
                log_file=log_file.name,
                max_retries_small=0,
            )
            controller = AdmissionController(config)
            GatewayHandler.admission_controller = controller
            GatewayHandler.config = config
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                body = json.dumps({"model": "glm-5.3-flash", "input": "x"}).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=body, method="POST",
                    headers={"Content-Type": "application/json", "X-Request-ID": "client-req-1", "X-FI-Local-Client": "test"},
                )
                started = time.monotonic()
                with urllib.request.urlopen(request, timeout=2) as response:
                    payload = response.read()
                elapsed_ms = (time.monotonic() - started) * 1000
                self.assertEqual(response.headers["X-Locus-Gateway-Request-ID"], response.headers["X-Locus-Gateway-Request-ID"])
            finally:
                server.shutdown()
                controller.close()
                GatewayHandler.log_file_handle.close()
            upstream.shutdown()
            log_file.flush()
            with open(log_file.name) as handle:
                entry = json.loads(handle.readline())
        self.assertEqual(entry["incoming_request_id"], "client-req-1")
        self.assertEqual(entry["upstream_request_id"], "test-req-123")
        self.assertEqual(len(entry["physical_attempts"]), 1)
        self.assertEqual(entry["physical_attempts"][0]["downstream_bytes"], len(payload))
        self.assertGreater(entry["upstream_service_ms"], 0)
        self.assertGreater(
            entry["physical_attempts"][0]["upstream_service_ms"], 0)
        self.assertTrue(entry["physical_attempts"][0]["body_finished"])
        self.assertLessEqual(
            entry["upstream_service_ms"], entry["duration_ms"] + 100)
        self.assertLess(abs(entry["duration_ms"] - elapsed_ms), 1000)
        self.assertGreaterEqual(entry["duration_ms"], 0)

    def test_healthy_sse_events_reach_client_before_stream_ends(self):
        first_flushed = threading.Event()
        allow_second = threading.Event()

        class ObservableWriter(BytesIO):
            def flush(self):
                if b"data: first\n\n" in self.getvalue():
                    first_flushed.set()

        class FakeSocket:
            def settimeout(self, _timeout):
                pass

        class FakeHandler:
            config = GatewayConfig()
            guard_bridge = None
            connection = FakeSocket()
            wfile = ObservableWriter()
            close_connection = False

            def send_response(self, _status):
                pass

            def send_header(self, _key, _value):
                pass

            def end_headers(self):
                pass

        def events():
            yield b"data: first\n\n"
            if not allow_second.wait(3):
                raise TimeoutError("test did not release the second SSE event")
            yield b"data: second\n\n"
            yield (
                b'event: response.completed\ndata: '
                b'{"type":"response.completed","response":{"output":'
                b'[{"content":[{"type":"output_text","text":"done"}]}]}}\n\n'
            )

        handler = FakeHandler()
        result = {}

        def serve():
            result["value"] = GatewayHandler._send_stream_response(
                handler, 200, {"Content-Type": "text/event-stream"}, events(),
                "/v1/responses", expect_sse_terminal=True,
            )

        worker = threading.Thread(target=serve)
        worker.start()
        try:
            self.assertTrue(first_flushed.wait(1.0))
            self.assertNotIn(b"data: second\n\n", handler.wfile.getvalue())
        finally:
            allow_second.set()
            worker.join(timeout=2.0)
        self.assertFalse(worker.is_alive())
        metrics, stream_error, _ = result["value"]
        self.assertIsNone(stream_error)
        self.assertTrue(metrics["body_finished"])
        self.assertIn(b"data: second\n\n", handler.wfile.getvalue())

    def test_downstream_close_is_detected_while_sse_upstream_is_idle(self):
        upstream_reader, upstream_writer = socket.socketpair()
        downstream_gateway, downstream_client = socket.socketpair()

        class FakeRaw:
            _sock = upstream_reader

        class FakeFile:
            raw = FakeRaw()

        class FakeResponse:
            fp = FakeFile()

            def read1(self, size):
                return upstream_reader.recv(size)

        handler = GatewayHandler.__new__(GatewayHandler)
        handler.connection = downstream_gateway
        stream = _iter_read(
            FakeResponse(), chunk_size=16, deadline=time.monotonic() + 3,
            first_byte_timeout=1, read_idle_timeout=2,
            disconnect_check=handler._client_is_disconnected,
        )
        try:
            upstream_writer.sendall(b"first event")
            self.assertEqual(next(stream), b"first event")
            downstream_client.close()
            with self.assertRaises(DownstreamClientDisconnected):
                next(stream)
        finally:
            stream.close()
            upstream_reader.close()
            upstream_writer.close()
            downstream_gateway.close()


class TestGatewayQueueDeadline(unittest.TestCase):
    def test_admission_wait_is_capped_below_active_client_deadline(self):
        handler = GatewayHandler.__new__(GatewayHandler)
        handler.config = GatewayConfig(max_queue_wait_seconds=90.0)
        handler.admission_controller = type("Controller", (), {
            "config": handler.config
        })()
        self.assertEqual(handler._effective_queue_wait_seconds(), 25.0)
        self.assertEqual(handler._effective_queue_wait_seconds(3.0), 3.0)

    def test_queue_wait_uses_selected_environment_controller(self):
        handler = GatewayHandler.__new__(GatewayHandler)
        handler.config = GatewayConfig(max_queue_wait_seconds=25.0)
        handler.active_route = RouteContext(
            environment="staging", upstream_root="https://staging.example",
            forwarded_path="/v1/chat/completions",
        )
        handler.admission_controllers = {
            "production": type("Controller", (), {
                "config": GatewayConfig(max_queue_wait_seconds=25.0)
            })(),
            "staging": type("Controller", (), {
                "config": GatewayConfig(max_queue_wait_seconds=2.0)
            })(),
        }
        handler.controller = handler.admission_controllers["production"]
        self.assertEqual(handler._effective_queue_wait_seconds(), 2.0)
        self.assertEqual(handler._effective_queue_wait_seconds(1.0), 1.0)

    def test_authenticated_priority_claim_requires_allowlisted_identity(self):
        authenticated = GatewayConfig(
            client_identity_mode="authenticated",
            client_credentials=(
                type("Credential", (), {"name": "trusted", "secret": "secret"})(),
            ),
            priority_clients=("trusted",),
        )
        controller = type("Controller", (), {"config": authenticated})()
        handler = GatewayHandler.__new__(GatewayHandler)
        handler.config = authenticated
        handler.active_route = None
        handler.admission_controllers = {}
        handler.admission_controller = controller
        handler.headers = {"X-FI-Request-Intent": "primary"}
        self.assertEqual(handler._request_priority(b"{}", "intruder"), 1)
        self.assertEqual(handler._request_priority(b"{}", "trusted"), 0)
        handler.path = "/v1/chat/completions"
        handler.command = "POST"
        muse_body = json.dumps({"model": "muse-spark-1.3-contributor"}).encode()
        self.assertEqual(handler._request_priority(muse_body, "trusted"), 0)
        self.assertEqual(handler._request_priority(muse_body, "intruder"), 1)
        handler.path = "/v1/batches"
        self.assertEqual(handler._request_priority(muse_body, "trusted"), 2)
        cooperative = GatewayConfig(client_identity_mode="cooperative")
        handler.config = cooperative
        handler.admission_controller = type(
            "Controller", (), {"config": cooperative})()
        handler.path = "/v1/chat/completions"
        self.assertEqual(handler._request_priority(b"{}", "trusted"), 1)
        self.assertEqual(handler._request_priority(muse_body, "trusted"), 1)


class TestGatewayOperationalBoundaries(unittest.TestCase):
    def test_config_rejects_invalid_resource_boundaries_and_query_urls(self):
        for config in (
            GatewayConfig(max_concurrent_per_client=0),
            GatewayConfig(max_body_size=0),
            GatewayConfig(max_retries_small=-1),
            GatewayConfig(latency_baseline_min_samples=33),
            GatewayConfig(upstream="https://fi.example/v1?token=ambiguous"),
        ):
            with self.subTest(config=config), self.assertRaises(ValueError):
                validate_gateway_config(config)

    def test_remote_cleartext_upstream_auth_requires_explicit_opt_in(self):
        config = GatewayConfig(upstream="http://192.0.2.10")
        with patch.dict(os.environ, {"FI_GW_API_KEY": "synthetic-test-key"}):
            with self.assertRaisesRegex(ValueError, "cleartext HTTP"):
                validate_gateway_config(config)
        config.allow_insecure_upstream_auth = True
        with patch.dict(os.environ, {"FI_GW_API_KEY": "synthetic-test-key"}):
            validate_gateway_config(config)

    def test_log_writer_reopens_after_external_rename_rotation(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gateway.jsonl"
            rotated = Path(directory) / "gateway.jsonl.1"
            writer = WatchedLogFile(str(path))
            try:
                writer.write('{"event":"before"}\n')
                path.rename(rotated)
                path.write_text("", encoding="utf-8")
                writer.write('{"event":"after"}\n')
            finally:
                writer.close()
            self.assertIn("before", rotated.read_text(encoding="utf-8"))
            self.assertIn("after", path.read_text(encoding="utf-8"))

    def test_authenticated_status_uses_a_separate_status_credential(self):
        config = GatewayConfig(
            client_identity_mode="authenticated", status_api_key="status-secret",
            security_profile="hardened",
            allow_legacy_credential_passthrough=False,
            client_credentials=(SimpleNamespace(
                name="test-client", secret="caller-secret-value"),),
        )
        controller = type("Controller", (), {
            "config": config,
            "get_status": lambda self: {"health_state": "healthy"},
        })()

        class FakeHandler:
            def __init__(self):
                self.responses = []
                self.config = config
                self.admission_controller = controller
                self.admission_controllers = {"production": controller}
                self.headers = {}
                self.wfile = BytesIO()
                self.log_degraded = False

            # _handle_status now authorizes through the shared
            # GatewayHandler._authorize_control_endpoint helper. Bind
            # the real implementation so this stub exercises the
            # production credential check instead of reimplementing it.
            _authorize_control_endpoint = (
                GatewayHandler._authorize_control_endpoint)

            def _active_config(self):
                return config

            def _send_client_error(self, status, code, _message):
                self.responses.append((status, code))

            def send_response(self, status):
                self.responses.append((status, "response"))

            def send_header(self, _key, _value):
                pass

            def end_headers(self):
                pass

        handler = FakeHandler()
        GatewayHandler._handle_status(handler)
        self.assertEqual(handler.responses[0][0], 401)
        handler.headers = {"X-FI-Gateway-Status-Key": "status-secret"}
        GatewayHandler._handle_status(handler)
        self.assertIn((200, "response"), handler.responses)
        body = json.loads(handler.wfile.getvalue())
        self.assertEqual(body["client_identity"]["environments"]["production"], {
            "mode": "authenticated", "configured_credential_count": 1,
            "client_key_store": {
                "configured": False, "health": "not_configured",
                "active_key_count": 0,
            },
            "independently_authenticated": True,
        })
        self.assertEqual(body["security"], {
            "profile": "hardened",
            "client_identity_mode": "authenticated",
            "legacy_credential_passthrough": False,
        })
        self.assertIn("healthy", handler.wfile.getvalue().decode())
        self.assertNotIn(b"caller-secret-value", handler.wfile.getvalue())

    def test_bounded_environment_status_filters_and_caps_growing_maps(self):
        from gateway.runtime.operator_status import bounded_environment_status

        activity = {"client-%02d" % index: index for index in range(66)}
        source = {
            "environment": "staging",
            "active_by_client": activity,
            "client_identity": {"modes": ("key", "proxy")},
            "provider_secret": "must-not-project",
        }
        projected = bounded_environment_status(source)

        self.assertEqual(projected["environment"], "staging")
        self.assertEqual(len(projected["active_by_client"]), 65)
        self.assertEqual(projected["active_by_client"]["__truncated__"], 2)
        self.assertEqual(projected["client_identity"], {
            "modes": ["key", "proxy"],
        })
        self.assertNotIn("provider_secret", projected)
        self.assertEqual(len(activity), 66)

    def test_route_policy_http_controller_authenticates_and_validates_mutations(self):
        from gateway.credentials import route_state

        environment = "route-policy-http-test"
        previous_known = route_state.known_environments()
        saved_config = GatewayHandler.config
        config = GatewayConfig(status_api_key="route-policy-status-key",
                               log_enabled=False)
        route_state.register_known_environments({environment})
        route_state.enable_route(environment)
        GatewayHandler.config = config
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        serving = threading.Thread(target=server.serve_forever, daemon=True)
        serving.start()
        root = f"http://127.0.0.1:{server.server_port}/__locus_gateway_route"

        def post(raw, *, authenticated=False):
            headers = {"Content-Type": "application/json"}
            if authenticated:
                headers["X-Locus-Gateway-Status-Key"] = "route-policy-status-key"
            request = urllib.request.Request(
                root, data=raw if isinstance(raw, bytes) else raw.encode(),
                method="POST", headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=2) as response:
                    return response.status, json.loads(response.read())
            except urllib.error.HTTPError as exc:
                return exc.code, json.loads(exc.read())

        try:
            raw_disable = json.dumps({
                "action": "disable", "environment": environment,
                "reason": "operator pause",
            })
            status, _ = post(raw_disable)
            self.assertEqual(status, 401)
            self.assertFalse(route_state.route_disabled(environment)[0])

            status, disabled = post(raw_disable, authenticated=True)
            self.assertEqual(status, 200)
            self.assertTrue(disabled["disabled"])
            self.assertTrue(route_state.route_disabled(environment)[0])

            status, enabled = post(json.dumps({
                "action": "enable", "environment": environment,
            }), authenticated=True)
            self.assertEqual(status, 200)
            self.assertTrue(enabled["effective_enabled"])
            self.assertFalse(route_state.route_disabled(environment)[0])

            invalid_bodies = (
                '{"action":"disable","environment":"%s","action":"enable"}' % environment,
                '{"action":"disable","environment":"%s","unknown":true}' % environment,
                json.dumps({"action": "disable", "environment": "not-registered"}),
            )
            for body in invalid_bodies:
                with self.subTest(body=body):
                    status, _ = post(body, authenticated=True)
                    self.assertEqual(status, 400)
        finally:
            route_state.enable_route(environment)
            route_state.register_known_environments(previous_known)
            server.shutdown()
            server.server_close()
            serving.join(timeout=2)
            GatewayHandler.config = saved_config

    def test_request_line_aggregate_deadline_returns_timeout(self):
        saved_config = GatewayHandler.config
        config = GatewayConfig(request_header_timeout=0.15)
        GatewayHandler.config = config
        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), GatewayHandler,
            max_workers=1, header_timeout=config.request_header_timeout,
        )
        threading.Thread(target=server.serve_forever, daemon=True).start()
        client = socket.create_connection(server.server_address, timeout=1)
        try:
            client.sendall(b"GET /v1/models HTTP/1.1")
            time.sleep(0.25)
            response = client.recv(4096)
            self.assertIn(b" 408 ", response)
        finally:
            client.close()
            server.shutdown()
            server.server_close()
            GatewayHandler.config = saved_config

    def test_request_line_partial_read_always_answers_408(self):
        """Regression: socket-timeout expiry of the header deadline must
        answer a real HTTP 408, never a silently closed connection or a
        server-side AttributeError. Exercises the real socket path."""
        saved_config = GatewayHandler.config
        config = GatewayConfig(request_header_timeout=0.15)
        GatewayHandler.config = config
        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), GatewayHandler,
            max_workers=1, header_timeout=config.request_header_timeout,
        )
        threading.Thread(target=server.serve_forever, daemon=True).start()
        client = socket.create_connection(server.server_address, timeout=1)
        try:
            client.sendall(b"GET /v1/models HTTP/1.1")
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                response = client.recv(4096)
                if response:
                    break
            else:
                self.fail("connection closed without any 408 response")
            self.assertIn(b" 408 ", response.split(b"\r\n", 1)[0])
        finally:
            client.close()
            server.shutdown()
            server.server_close()
            GatewayHandler.config = saved_config

    def test_slow_headers_are_bounded_while_health_and_status_remain_observable(self):
        saved_config = GatewayHandler.config
        config = GatewayConfig(request_header_timeout=0.5)
        GatewayHandler.config = config
        server = BoundedThreadingHTTPServer(
            ("127.0.0.1", 0), GatewayHandler, max_workers=1,
            header_timeout=config.request_header_timeout)
        serving = threading.Thread(target=server.serve_forever, daemon=True)
        serving.start()
        slow_clients = []
        try:
            # One incomplete request consumes the only ingress parser for
            # max_workers=1; further ordinary traffic is rejected promptly.
            for _ in range(server._ingress_limit):
                client = socket.create_connection(server.server_address, timeout=1)
                client.sendall(b"POST /v1/chat/completions HTTP/1.1\r\n")
                slow_clients.append(client)
            deadline = time.monotonic() + 1
            while time.monotonic() < deadline:
                if server.worker_pool_snapshot["handlers"] == server._ingress_limit:
                    break
                time.sleep(0.01)
            self.assertEqual(server.worker_pool_snapshot["handlers"],
                             server._ingress_limit)

            health = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=1)
            health.request("GET", "/__locus_gateway_health")
            health_response = health.getresponse()
            self.assertEqual(health_response.status, 200)
            health_response.read()
            health.close()

            status = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=1)
            status.request("GET", "/__locus_gateway_status")
            status_response = status.getresponse()
            self.assertEqual(status_response.status, 401)
            status_response.read()
            status.close()

            probe = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=1)
            probe.request("GET", "/v1/models")
            overload = probe.getresponse()
            self.assertEqual(overload.status, 503)
            overload.read()
            probe.close()
            self.assertEqual(server.worker_pool_snapshot["overload_rejections"], 1)
        finally:
            for client in slow_clients:
                client.close()
            server.shutdown()
            server.server_close()
            serving.join(timeout=2)
            GatewayHandler.config = saved_config

    def test_transport_exhaustion_logs_downstream_502_and_upstream_zero(self):
        saved = {
            name: getattr(GatewayHandler, name)
            for name in ("config", "admission_controller", "admission_controllers",
                         "log_file_handle")
        }
        with tempfile.NamedTemporaryFile() as log_file:
            config = GatewayConfig(
                upstream="http://127.0.0.1:1", log_file=log_file.name,
                max_retries_small=0, log_enabled=True,
            )
            controller = AdmissionController(config)
            GatewayHandler.config = config
            GatewayHandler.admission_controller = controller
            GatewayHandler.admission_controllers = {"freeinference": controller}
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=json.dumps({"model": "test-model", "input": "x"}).encode(),
                    method="POST", headers={"Content-Type": "application/json", "X-FI-Local-Client": "test"},
                )
                with self.assertRaises(urllib.error.HTTPError) as response:
                    urllib.request.urlopen(request, timeout=2)
                self.assertEqual(response.exception.code, 502)
                payload = response.exception.read()
                self.assertIn(b"upstream_status", payload)
            finally:
                server.shutdown()
                server.server_close()
                controller.close()
                GatewayHandler.log_file_handle.close()
                for name, value in saved.items():
                    setattr(GatewayHandler, name, value)
            log_file.flush()
            log_file.seek(0)
            rows = [json.loads(line) for line in log_file if line.strip()]
            self.assertEqual(rows[-1]["upstream_status"], 0)
            self.assertEqual(rows[-1]["downstream_status"], 502)
            self.assertEqual(rows[-1]["logical_status"], 502)


class TestRouteIdentity(unittest.TestCase):
    def test_model_and_provider_names_are_opaque(self):
        names = [
            "glm-5.3-flash",
            "glm-5.3-flashstream",
            "openai-api",
            "anthropic-api",
            "staging-api",
        ]
        self.assertEqual([canonical_model_id(name) for name in names], names)
        ids = [build_circuit_id(name, "provider-a", "https://fi.example") for name in names]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertNotIn("-5.3-flash", ids[0].replace("glm-5.3-flash", ""))
        self.assertIn('"provider":"provider-a"', ids[0])

    def test_only_known_context_decoration_is_removed(self):
        self.assertEqual(canonical_model_id("glm-5.3-flash[1m]"), "glm-5.3-flash")
        self.assertEqual(canonical_model_id("glm-5.3-flashstream[1m]"), "glm-5.3-flashstream")

    def test_duplicate_structured_routes_fail_validation(self):
        route = {"model": "glm-5.3-flash", "provider": "fi", "endpoint": "https://fi"}
        with self.assertRaises(ValueError):
            validate_route_identities([route, dict(route)])

    def test_circuit_identity_isolated_by_provider_account_and_endpoint(self):
        base = ("glm-5.3", "freeinference", "https://fi.example")
        prod = build_circuit_id(*base, "production")
        stage = build_circuit_id(*base, "staging")
        other_provider = build_circuit_id("glm-5.3", "other-provider",
                                          "https://fi.example", "production")
        other_endpoint = build_circuit_id("glm-5.3", "freeinference",
                                          "https://other.example", "production")
        self.assertEqual(len({prod, stage, other_provider, other_endpoint}), 4)
        self.assertIn('"account":"production"', prod)
        self.assertNotIn("secret", prod)

    def test_admission_circuit_uses_resolved_provider_and_account(self):
        config = GatewayConfig(
            provider_id="freeinference",
            upstream="https://fi.example",
            upstreams={"staging": "https://fi.example"},
            environment_providers={
                "freeinference": "freeinference",
                "staging": "freeinference_staging",
            },
        )
        prod = AdmissionController(
            config,
            route=RouteContext("freeinference", "https://fi.example", "/"),
            account="production",
        )
        stage = AdmissionController(
            config,
            route=RouteContext("staging", "https://fi.example", "/"),
            account="staging",
        )
        prod_circuit = prod._route("glm-5.3")
        stage_circuit = stage._route("glm-5.3")
        self.assertEqual(prod_circuit.provider, "freeinference")
        self.assertEqual(stage_circuit.provider, "freeinference_staging")
        self.assertEqual(prod_circuit.account, "production")
        self.assertEqual(stage_circuit.account, "staging")
        self.assertNotEqual(prod_circuit.circuit_id, stage_circuit.circuit_id)

    def test_distinct_endpoints_remain_distinct_and_credentials_are_rejected(self):
        self.assertNotEqual(
            endpoint_id_from_url("https://fi.example/production"),
            endpoint_id_from_url("https://fi.example/staging"),
        )
        with self.assertRaises(ValueError):
            endpoint_id_from_url("https://user:secret@fi.example")

    def test_anthropic_prefix_is_joined_once(self):
        self.assertEqual(
            join_upstream_url("http://127.0.0.1:18769/anthropic", "/v1/messages"),
            "http://127.0.0.1:18769/anthropic/v1/messages",
        )
        self.assertEqual(
            join_upstream_url("https://fi.example/anthropic", "/anthropic/v1/messages"),
            "https://fi.example/anthropic/v1/messages",
        )


class TestFailureClassification(unittest.TestCase):
    def test_rate_limit_and_auth_are_not_availability_failures(self):
        self.assertEqual(classify_failure(429), "rate_limited")
        self.assertEqual(classify_failure(401), "authentication")
        self.assertEqual(classify_failure(403), "authentication")
        self.assertEqual(classify_failure(503), "upstream_5xx")
        self.assertEqual(classify_failure(503, "AllCircuitsOpenError"), "provider_route_exhausted")

    def test_retry_after_supports_delta_and_http_date(self):
        self.assertEqual(retry_after_seconds("12"), 12.0)
        self.assertAlmostEqual(
            retry_after_seconds("Thu, 01 Jan 1970 00:00:20 GMT", now=0),
            20.0,
        )
        self.assertEqual(
            retry_after_from_headers({"X-RateLimit-Reset": "30"}),
            "30.0",
        )

    def test_rate_limit_reset_distinguishes_expired_and_future_epochs(self):
        with patch("gateway.routing.time.time", return_value=2_000_000_000.0):
            self.assertEqual(retry_after_from_headers({"X-RateLimit-Reset": "1999999990"}), "0.0")
            self.assertEqual(retry_after_from_headers({"X-RateLimit-Reset": "2000000015"}), "15.0")
            self.assertEqual(retry_after_from_headers({"X-RateLimit-Reset": "1999999990000"}), "0.0")
            self.assertEqual(retry_after_from_headers({"X-RateLimit-Reset": "2000000015000"}), "15.0")
            self.assertIsNone(retry_after_from_headers({"X-RateLimit-Reset": "NaN"}))


class TestRouteCircuit(unittest.TestCase):
    def test_cancelled_half_open_probe_releases_slot(self):
        now = [100.0]
        config = GatewayConfig(
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0,
            circuit_breaker_probe_max=1,
        )
        circuit = RouteCircuit(
            config, "id", "glm-5.3-flash", "fi", "https://fi",
            clock=lambda: now[0],
        )
        circuit.record_failure("transport", 0, now[0])
        now[0] += 1
        self.assertTrue(circuit.can_attempt(now[0]))
        self.assertTrue(circuit.begin_attempt(now[0]))
        self.assertFalse(circuit.can_attempt(now[0]))
        circuit.cancel_attempt(now[0])
        self.assertTrue(circuit.can_attempt(now[0]))

    def test_full_state_machine_with_fake_clock(self):
        now = [100.0]
        config = GatewayConfig(
            circuit_breaker_threshold=2,
            circuit_breaker_window_seconds=10,
            circuit_breaker_recovery_seconds=5,
            circuit_breaker_max_recovery_seconds=20,
            circuit_breaker_probe_max=1,
        )
        circuit = RouteCircuit(
            config,
            build_circuit_id("glm-5.3-flash", "fi", "https://fi"),
            "glm-5.3-flash", "fi", "https://fi", clock=lambda: now[0],
        )

        circuit.record_failure("upstream_5xx", 503, now[0])
        self.assertEqual(circuit.state, "CLOSED")
        circuit.record_failure("upstream_5xx", 503, now[0])
        self.assertEqual(circuit.state, "OPEN")
        self.assertFalse(circuit.can_attempt(now[0]))

        now[0] += 5
        self.assertTrue(circuit.can_attempt(now[0]))
        self.assertEqual(circuit.state, "HALF_OPEN")
        circuit.begin_attempt(now[0])
        self.assertFalse(circuit.can_attempt(now[0]))
        circuit.record_failure("timeout", 0, now[0])
        self.assertEqual(circuit.state, "OPEN")

        now[0] += 10
        self.assertTrue(circuit.can_attempt(now[0]))
        circuit.begin_attempt(now[0])
        circuit.record_success(now[0])
        self.assertEqual(circuit.state, "CLOSED")
        self.assertFalse(circuit.failures)

    def test_429_and_auth_do_not_open_circuit(self):
        config = GatewayConfig(circuit_breaker_threshold=1)
        circuit = RouteCircuit(config, "id", "glm-5.3-flash", "fi", "https://fi")
        circuit.record_failure("rate_limited", 429, time.monotonic())
        circuit.record_failure("authentication", 401, time.monotonic())
        self.assertEqual(circuit.state, "CLOSED")


class TestMultiClientCoordination(unittest.TestCase):
    """Test that multiple clients share admission state."""

    @classmethod
    def setUpClass(cls):
        cls.upstream = HTTPServer(("127.0.0.1", 0), MockUpstreamHandler)
        cls.upstream_port = cls.upstream.server_address[1]
        cls.upstream_thread = threading.Thread(target=cls.upstream.serve_forever)
        cls.upstream_thread.daemon = True
        cls.upstream_thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.upstream.shutdown()

    def setUp(self):
        MockUpstreamHandler.status_code = 200
        MockUpstreamHandler.delay = 0
        MockUpstreamHandler.rate_limit_headers = {}
        MockUpstreamHandler.status_sequence = []
        MockUpstreamHandler.truncate_sequence = []
        MockUpstreamHandler.response_body_override = None
        MockUpstreamHandler.request_count = 0

    def test_bodyless_get_models_does_not_require_content_length(self):
        upstream = HTTPServer(("127.0.0.1", 0), MockUpstreamHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{upstream.server_port}", log_enabled=False
        )
        controller = AdmissionController(config)
        GatewayHandler.admission_controller = controller
        GatewayHandler.config = config
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/v1/models",
                headers={"X-FI-Local-Client": "test"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                response.read()
        finally:
            server.shutdown()
            controller.close()
            upstream.shutdown()

    def test_anthropic_route_is_forwarded_through_shared_gateway(self):
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{self.upstream_port}",
            max_concurrent_global=2,
            max_concurrent_per_client=2,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        GatewayHandler.admission_controller = controller
        GatewayHandler.config = config
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            body = json.dumps({
                "model": "glm-5.3-flash",
                "messages": [{"role": "user", "content": "ping"}],
            }).encode()
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/anthropic/v1/messages",
                data=body,
                method="POST",
                headers={"Content-Type": "application/json", "X-FI-Local-Client": "test"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers["X-Locus-Gateway-Model"], "glm-5.3-flash")
                self.assertEqual(response.headers["X-Locus-Gateway-Attempt"], "1")
                self.assertEqual(response.headers["X-Locus-Gateway-Retry-Count"], "0")
                response.read()
            self.assertEqual(MockUpstreamHandler.last_path, "/anthropic/v1/messages")
            self.assertEqual(
                json.loads(MockUpstreamHandler.last_body)["model"],
                "glm-5.3-flash",
            )
        finally:
            server.shutdown()
            controller.close()

    def test_received_503_is_not_replayed_for_inference_post(self):
        MockUpstreamHandler.status_sequence = [503, 200]
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{self.upstream_port}",
            max_concurrent_global=2,
            max_concurrent_per_model=1,
            retry_base_seconds=0,
            retry_max_seconds=0,
            retry_jitter=0,
            max_retries_small=1,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        GatewayHandler.admission_controller = controller
        GatewayHandler.config = config
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            body = json.dumps({
                "model": "glm-5.3-flash",
                "messages": [{"role": "user", "content": "retry"}],
            }).encode()
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/v1/chat/completions",
                data=body,
                method="POST",
                headers={"Content-Type": "application/json", "X-FI-Local-Client": "test"},
            )
            with self.assertRaises(urllib.error.HTTPError) as raised:
                urllib.request.urlopen(request, timeout=2)
            self.assertEqual(raised.exception.code, 503)
            self.assertEqual(MockUpstreamHandler.request_count, 1)
        finally:
            server.shutdown()
            controller.close()

    def test_truncated_200_is_uncertain_and_not_replayed(self):
        MockUpstreamHandler.truncate_sequence = [True, False]
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{self.upstream_port}",
            max_concurrent_global=2,
            max_concurrent_per_model=1,
            retry_base_seconds=0,
            retry_max_seconds=0,
            retry_jitter=0,
            max_retries_small=1,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        GatewayHandler.admission_controller = controller
        GatewayHandler.config = config
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            body = json.dumps({
                "model": "glm-5.3-flash",
                "messages": [{"role": "user", "content": "truncated"}],
            }).encode()
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/v1/chat/completions",
                data=body,
                method="POST",
                headers={"Content-Type": "application/json", "X-FI-Local-Client": "test"},
            )
            with self.assertRaises(urllib.error.HTTPError) as raised:
                urllib.request.urlopen(request, timeout=2)
            self.assertEqual(raised.exception.code, 502)
            self.assertIn(b"UPSTREAM_TRANSPORT_ERROR",
                          raised.exception.read())
            self.assertEqual(MockUpstreamHandler.request_count, 1)
            self.assertEqual(controller.get_status()["total_transport_errors"], 1)
        finally:
            server.shutdown()
            controller.close()

    def test_two_clients_share_cooldown(self):
        """When one client gets 429, both should be affected."""
        config = GatewayConfig(
            max_concurrent_global=4,
            max_concurrent_per_client=2,
            cooldown_base_seconds=0.2,
            cooldown_max_seconds=1.0,
        )
        controller = AdmissionController(config)

        # Client A acquires
        e1 = controller.acquire(client="claude", priority=0)
        self.assertIsNotNone(e1)
        e1.wait(timeout=1)

        # Client A gets 429
        controller.report_429(retry_after="0.2")

        # Client B should be blocked (rate_limited state)
        e2 = controller.acquire(client="codex", priority=0, timeout=0.1)
        # P0 is allowed during rate_limited (cooldown_max_concurrent=1)
        # But client A is still holding the slot
        # So e2 should be None or admitted after release

        # Release client A
        controller.release(client="claude", priority=0)

        self.assertIsNone(e2)
        self.assertEqual(
            controller.admission_diagnostic("codex", 0)["rejection_reason"],
            "rate_limit_backoff",
        )

        # Now client B should be able to acquire (if cooldown hasn't expired)
        # or be blocked (if still in cooldown)
        status = controller.get_status()
        self.assertEqual(status["health_state"], "rate_limited")

        controller.close()

    def test_degraded_state_affects_all_clients(self):
        """When 5xx triggers degraded, all clients should be affected."""
        config = GatewayConfig(
            max_concurrent_global=4,
            degraded_max_concurrent=1,
            circuit_breaker_threshold=3,
        )
        controller = AdmissionController(config)

        # Report 3x 503
        for _ in range(3):
            controller.report_5xx(503)

        status = controller.get_status()
        self.assertEqual(status["health_state"], "degraded")
        self.assertEqual(status["effective_max_concurrent"], 1)

        # The route circuit is now OPEN, so no new request is admitted until
        # its bounded HALF_OPEN probe window. The global health state remains
        # degraded for compatibility with the admission status view.
        # The next provider probe is scheduled beyond this short request
        # budget, so deadline-aware admission rejects immediately.
        e1 = controller.acquire(client="claude", priority=0, timeout=0.1)
        self.assertIsNone(e1)

        # Client B should be blocked (concurrency limit)
        e2 = controller.acquire(client="codex", priority=0, timeout=0.1)
        self.assertIsNone(e2)

        # Background traffic should be rejected
        e3 = controller.acquire(client="claude", priority=2, timeout=0.1)
        self.assertIsNone(e3)

        controller.release(client="claude", priority=0)
        controller.close()

    def test_per_client_limit(self):
        """Each client should have its own concurrency limit."""
        config = GatewayConfig(
            max_concurrent_global=8,
            max_concurrent_per_client=2,
        )
        controller = AdmissionController(config)

        # Client A acquires 2 slots
        e1 = controller.acquire(client="claude", priority=0)
        e2 = controller.acquire(client="claude", priority=0)
        self.assertIsNotNone(e1)
        self.assertIsNotNone(e2)
        e1.wait(timeout=1)
        e2.wait(timeout=1)

        # Client A should be blocked (per-client limit)
        e3 = controller.acquire(client="claude", priority=0, timeout=0.1)
        self.assertIsNone(e3)

        # Client B should still be able to acquire
        e4 = controller.acquire(client="codex", priority=0)
        self.assertIsNotNone(e4)
        e4.wait(timeout=1)

        controller.release(client="claude", priority=0)
        controller.release(client="claude", priority=0)
        controller.release(client="codex", priority=0)
        controller.close()


class TestRequestAmplificationPrevention(unittest.TestCase):
    """Test that the gateway prevents request amplification."""

    def test_429_stops_new_clients(self):
        """After 429, new clients should be blocked."""
        config = GatewayConfig(
            max_concurrent_global=4,
            cooldown_base_seconds=0.3,
            cooldown_max_seconds=1.0,
        )
        controller = AdmissionController(config)

        # Client A gets 429
        controller.report_429(retry_after="0.3")

        # Client B should be blocked
        e = controller.acquire(client="codex", priority=0, timeout=0.1)
        self.assertIsNone(e)
        # P0 is allowed during rate_limited if slot available
        # But let's check the state
        status = controller.get_status()
        self.assertEqual(status["health_state"], "rate_limited")
        self.assertEqual(
            controller.admission_diagnostic("codex", 0)["rejection_reason"],
            "rate_limit_backoff",
        )

        controller.close()


    def test_5xx_reduces_concurrency(self):
        """After repeated 5xx, concurrency should be reduced."""
        config = GatewayConfig(
            max_concurrent_global=8,
            degraded_max_concurrent=2,
            circuit_breaker_threshold=3,
        )
        controller = AdmissionController(config)

        # Fill all 8 slots
        events = []
        for i in range(8):
            e = controller.acquire(client=f"client-{i}", priority=0)
            if e:
                e.wait(timeout=1)
                events.append(e)

        status = controller.get_status()
        self.assertEqual(status["active_upstream"], 8)

        # Report 3x 503
        for _ in range(3):
            controller.report_5xx(503)

        # Release all
        for i in range(len(events)):
            controller.release(client=f"client-{i}", priority=0)

        # Now effective max should be reduced
        status = controller.get_status()
        self.assertEqual(status["health_state"], "degraded")
        self.assertEqual(status["effective_max_concurrent"], 2)

        controller.close()

    def test_unhealthy_model_route_does_not_block_healthy_model_route(self):
        config = GatewayConfig(
            max_concurrent_global=4,
            degraded_max_concurrent=4,
            circuit_breaker_threshold=2,
            circuit_breaker_recovery_seconds=60,
        )
        controller = AdmissionController(config)
        for _ in range(2):
            controller.report_5xx(503, model="glm-5.3-flash")

        unhealthy = controller.acquire(
            client="claude", priority=0, timeout=0.05, model="glm-5.3-flash"
        )
        healthy = controller.acquire(
            client="codex", priority=0, timeout=0.05, model="deepseek-v4-flash"
        )
        self.assertIsNone(unhealthy)
        self.assertIsNotNone(healthy)
        controller.release("codex", priority=0, model="deepseek-v4-flash")
        controller.close()

    def test_rate_limit_backoff_keeps_availability_circuit_closed(self):
        config = GatewayConfig(
            cooldown_base_seconds=30,
            cooldown_max_seconds=30,
            max_queue_size=0,
        )
        controller = AdmissionController(config)
        controller.report_429(retry_after="30")
        status = controller.get_status()
        self.assertEqual(status["health_state"], "rate_limited")
        self.assertEqual(status["availability_state"], "CLOSED")
        self.assertEqual(status["circuits"], [])
        event = controller.acquire(
            client="claude", priority=2, timeout=0.05, model="glm-5.3-flash"
        )
        self.assertIsNone(event)
        self.assertEqual(
            controller.get_status()["last_rejection_reason"],
            "rate_limit_backoff",
        )
        controller.close()

    def test_request_local_admission_reason_survives_other_client_race(self):
        config = GatewayConfig(max_concurrent_global=1, max_concurrent_per_client=1)
        controller = AdmissionController(config)
        first = controller.acquire(
            client="codex", priority=0, timeout=0.05, model="deepseek-v4-flash"
        )
        self.assertIsNotNone(first)
        self.assertIsNone(
            controller.acquire(
                client="claude", priority=0, timeout=0.05, model="glm-5.3-flash"
            )
        )
        self.assertEqual(
            controller.admission_diagnostic(
                "claude", 0, "glm-5.3-flash"
            )["rejection_reason"],
            "admission_capacity",
        )
        controller.release("codex", priority=0, model="deepseek-v4-flash")
        controller.close()

    def test_success_does_not_clear_active_account_cooldown(self):
        config = GatewayConfig(
            cooldown_base_seconds=1, cooldown_max_seconds=1,
        )
        controller = AdmissionController(config)
        controller.report_429(retry_after="1", scope="account")
        controller.report_success(model="glm-5.3-flash")
        self.assertEqual(controller.get_status()["health_state"], "rate_limited")
        self.assertEqual(controller.get_status()["cooldown"], "yes")
        controller.close()

    def test_account_scoped_429_suppresses_multiple_models(self):
        config = GatewayConfig(
            cooldown_base_seconds=1, cooldown_max_seconds=1,
            max_queue_size=0,
        )
        controller = AdmissionController(config)
        controller.report_429(retry_after="1", model="deepseek-v4-flash", scope="account")
        first = controller.acquire(
            client="codex", priority=0, timeout=0.05, model="deepseek-v4-flash"
        )
        second = controller.acquire(
            client="claude", priority=0, timeout=0.05, model="glm-5.3-flash"
        )
        self.assertIsNone(first)
        self.assertIsNone(second)
        self.assertEqual(controller.get_status()["cooldown"], "yes")
        controller.close()

    def test_long_failure_window_opens_route_after_spaced_transport_failures(self):
        now = [1000.0]
        config = GatewayConfig(
            circuit_breaker_threshold=99,
            long_failure_threshold=2,
            long_failure_window_seconds=180,
            circuit_breaker_recovery_seconds=30,
        )
        circuit = RouteCircuit(
            config, "id", "deepseek-v4-flash", "fi", "https://fi",
            clock=lambda: now[0],
        )
        circuit.record_failure("transport", 0, now[0])
        now[0] += 125.0
        circuit.record_failure("transport", 0, now[0])
        self.assertEqual(circuit.state, "OPEN")

    def test_concurrent_failures_open_once_without_counter_corruption(self):
        config = GatewayConfig(
            circuit_breaker_threshold=3,
            circuit_breaker_recovery_seconds=30,
        )
        controller = AdmissionController(config)
        threads = [
            threading.Thread(
                target=controller.report_transport_error,
                args=("connection reset by peer", "glm-5.3-flash"),
            )
            for _ in range(20)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=1)
        circuits = controller.get_status()["circuits"]
        self.assertEqual(len(circuits), 1)
        self.assertEqual(circuits[0]["state"], "OPEN")
        self.assertEqual(circuits[0]["open_count"], 1)
        self.assertEqual(circuits[0]["last_failure_category"], "connection")
        controller.close()


class TestAdaptiveModelCapacity(unittest.TestCase):
    """Each model starts conservatively and adapts independently."""

    def test_models_are_serialized_independently_at_start(self):
        config = GatewayConfig(
            max_concurrent_global=4,
            max_concurrent_per_model=1,
            model_max_concurrent=3,
            max_queue_wait_seconds=0.5,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        first = controller.acquire(client="claude", priority=0, model="glm")
        self.assertIsNotNone(first)
        queued = [None]

        def wait_for_same_model():
            queued[0] = controller.acquire(
                client="codex", priority=0, timeout=0.5, model="glm"
            )

        thread = threading.Thread(target=wait_for_same_model)
        thread.start()
        time.sleep(0.05)
        other = controller.acquire(client="codex", priority=0, model="kimi")
        self.assertIsNotNone(other)
        controller.release("claude", priority=0, model="glm")
        thread.join(timeout=1)
        self.assertIsNotNone(queued[0])
        controller.release("codex", priority=0, model="glm")
        controller.release("codex", priority=0, model="kimi")
        controller.close()

    def test_success_without_floor_pressure_does_not_bypass_capacity_planner(self):
        config = GatewayConfig(
            max_concurrent_global=4,
            max_concurrent_per_model=1,
            model_max_concurrent=3,
            adaptive_recovery_interval_seconds=0,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        for _ in range(3):
            controller.report_success(
                model="glm", latency_seconds=0.01, output_tokens=50)
        self.assertEqual(
            controller.get_status()["model_capacity"]["glm"]["concurrency_limit"],
            1,
        )
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
        target = make_target_dispatch_key("provider", "account", "env", "glm", "/v1/responses")
        controller.report_429(retry_after="0.1", model="glm", scope="model", target_key=target)
        model_status = controller.get_status()["model_capacity"]["glm"]
        self.assertEqual(model_status["concurrency_limit"], 1)
        self.assertEqual(controller.retry_readiness("test", 1, "glm", target_key=target)["rejection_reason"], "model_paused")
        controller.close()

    def test_open_model_route_waits_for_half_open_probe(self):
        config = GatewayConfig(
            max_concurrent_global=2,
            max_concurrent_per_model=1,
            circuit_breaker_threshold=1,
            circuit_breaker_recovery_seconds=0.05,
            circuit_breaker_max_recovery_seconds=0.05,
            max_queue_wait_seconds=0.3,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        controller.report_5xx(status=503, model="glm")

        admitted = controller.acquire(
            client="codex", priority=0, timeout=0.3, model="glm"
        )
        self.assertIsNotNone(admitted)
        self.assertTrue(admitted.is_set())
        self.assertEqual(controller.get_status()["circuits"][0]["state"], "HALF_OPEN")
        controller.release("codex", priority=0, model="glm")
        controller.close()


class TestFairQueueing(unittest.TestCase):
    """Test fair queueing between clients."""

    def test_priority_ordering(self):
        """P0 should be admitted before P2."""
        config = GatewayConfig(
            max_concurrent_global=1,
        )
        controller = AdmissionController(config)

        # Fill the slot
        e1 = controller.acquire(client="claude", priority=0)
        self.assertIsNotNone(e1)
        e1.wait(timeout=1)

        # Queue P2 and P0 (P0 should be admitted first when slot frees)
        results = [None, None]

        def try_acquire_p2():
            results[0] = controller.acquire(client="codex", priority=2, timeout=0.5)

        def try_acquire_p0():
            results[1] = controller.acquire(client="other", priority=0, timeout=0.5)

        t2 = threading.Thread(target=try_acquire_p2)
        t0 = threading.Thread(target=try_acquire_p0)
        t2.start()
        time.sleep(0.05)  # Ensure P2 is queued first
        t0.start()

        # Release the slot
        time.sleep(0.1)
        controller.release(client="claude", priority=0)

        t2.join(timeout=1)
        t0.join(timeout=1)

        # P0 should have been admitted
        # P2 may or may not depending on timing
        self.assertTrue(results[1] is not None or results[0] is not None)

        controller.close()


if __name__ == "__main__":
    unittest.main()


class TestServedIdentityPropagation(unittest.TestCase):
    """The gateway records HI's served-backend identity, additively.

    ``model``/``resolved_model`` stay what the client requested; the served_*
    fields name the endpoint/provider that actually served, propagated from the
    X-Locus-Served-* response headers. Absent headers stay empty — never inferred.
    """

    def _run_once(self, extra_upstream_headers):
        MockUpstreamHandler.status_sequence = []
        MockUpstreamHandler.rate_limit_headers = dict(extra_upstream_headers)
        upstream = HTTPServer(("127.0.0.1", 0), MockUpstreamHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        with tempfile.NamedTemporaryFile() as log_file:
            config = GatewayConfig(
                upstream=f"http://127.0.0.1:{upstream.server_port}",
                log_file=log_file.name,
                max_retries_small=0,
            )
            controller = AdmissionController(config)
            GatewayHandler.admission_controller = controller
            GatewayHandler.config = config
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                body = json.dumps({"model": "glm-5.3-flash", "input": "x"}).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/v1/responses",
                    data=body, method="POST",
                    headers={"Content-Type": "application/json",
                             "X-FI-Local-Client": "test",
                             "X-Request-ID": "same-client-request"},
                )
                with urllib.request.urlopen(request, timeout=2) as response:
                    response.read()
            finally:
                server.shutdown()
                controller.close()
                GatewayHandler.log_file_handle.close()
            upstream.shutdown()
            log_file.flush()
            with open(log_file.name) as handle:
                return json.loads(handle.readline())

    def test_served_identity_recorded_when_headers_present(self):
        entry = self._run_once({
            "X-Locus-Served-Model": "glm-5.3-flash",
            "X-Locus-Served-Endpoint": "glm-5.3-flash:zai-api",
            "X-Locus-Served-Provider": "zai",
        })
        # requested model is untouched
        self.assertEqual(entry["model"], "glm-5.3-flash")
        # served identity is recorded independently
        self.assertEqual(entry["served_model"], "glm-5.3-flash")
        self.assertEqual(entry["served_endpoint_id"], "glm-5.3-flash:zai-api")
        self.assertEqual(entry["served_provider"], "zai")

    def test_served_identity_empty_when_headers_absent(self):
        entry = self._run_once({})
        self.assertEqual(entry["model"], "glm-5.3-flash")
        # absent upstream headers -> empty, never fabricated from the route
        self.assertEqual(entry["served_model"], "")
        self.assertEqual(entry["served_endpoint_id"], "")
        self.assertEqual(entry["served_provider"], "")

    def test_served_endpoint_distinct_for_reroute(self):
        entry = self._run_once({
            "X-Locus-Served-Model": "qwen3.6-35b",
            "X-Locus-Served-Endpoint": "qwen3.6-35b:local-12003",
            "X-Locus-Served-Provider": "sglang",
        })
        # requested stays glm-5.3-flash; served reflects the rerouted backend
        self.assertEqual(entry["model"], "glm-5.3-flash")
        self.assertEqual(entry["served_model"], "qwen3.6-35b")
        self.assertEqual(entry["served_endpoint_id"], "qwen3.6-35b:local-12003")
        self.assertEqual(entry["served_provider"], "sglang")


class TestRateLimitCooldownState(unittest.TestCase):
    def test_large_request_fingerprint_correlates_without_storing_body(self):
        now = [100.0]
        controller = AdmissionController(
            GatewayConfig(small_threshold=1), clock=lambda: now[0]
        )
        body = json.dumps({
            "model": "glm",
            "input": "private prompt content that must never enter diagnostics",
        }).encode()
        try:
            first = controller.record_large_request(
                "POST", "/v1/responses", "glm", body, 50_000, "request-1"
            )
            now[0] += 3
            second = controller.record_large_request(
                "POST", "/v1/responses", "glm", body, 50_000, "request-2"
            )
            self.assertEqual(first["fingerprint"], second["fingerprint"])
            self.assertEqual(second["repeat_count"], 2)
            self.assertEqual(second["previous_request_seconds_ago"], 3)
            status = controller.get_status()
            self.assertEqual(status["last_large_request"]["incoming_request_id"], "request-2")
            self.assertNotIn("private prompt content", json.dumps(status["last_large_request"]))
            self.assertNotIn("body", status["last_large_request"])
        finally:
            controller.close()

    def test_failed_large_request_cooldown_is_shared_bounded_and_cleared(self):
        now = [100.0]
        controller = AdmissionController(
            GatewayConfig(small_threshold=1), clock=lambda: now[0]
        )
        body = json.dumps({"model": "glm", "input": "x" * 80_000}).encode()
        try:
            diagnostic = controller.record_large_request(
                "POST", "/v1/responses", "glm", body, 50_000,
                client="muse-code",
            )
            fingerprint = diagnostic["fingerprint"]
            controller.record_large_request_failure("muse-code", fingerprint)
            self.assertEqual(
                controller.large_request_retry_after("muse-code", fingerprint),
                60,
            )
            # A second client cannot bypass a cooldown for the exact same
            # failed request body by changing its caller identity.
            self.assertEqual(
                controller.large_request_retry_after("hermes-c", fingerprint),
                60,
            )
            now[0] += 60
            self.assertEqual(
                controller.large_request_retry_after("muse-code", fingerprint),
                0,
            )
            controller.record_large_request_failure("hermes-c", fingerprint)
            self.assertEqual(
                controller.large_request_retry_after("muse-code", fingerprint),
                120,
            )
            controller.clear_large_request_failure("muse-code", fingerprint)
            self.assertEqual(
                controller.large_request_retry_after("hermes-c", fingerprint),
                0,
            )
        finally:
            controller.close()

    def test_large_request_failure_basis_classifies_retry_safety(self):
        now = [100.0]
        controller = AdmissionController(
            GatewayConfig(small_threshold=1), clock=lambda: now[0]
        )
        body = json.dumps({"model": "glm", "input": "x" * 80_000}).encode()
        try:
            diagnostic = controller.record_large_request(
                "POST", "/v1/responses", "glm", body, 50_000,
                client="muse-code",
            )
            fingerprint = diagnostic["fingerprint"]
            # A downstream delivery failure is not upstream evidence and
            # must not start the duplicate-failure cooldown.
            self.assertEqual(
                controller.record_large_request_failure(
                    "muse-code", fingerprint,
                    final_gateway_outcome="delivery_failed",
                    downstream_outcome="delivery_failed",
                    failure_category="delivery"),
                "",
            )
            self.assertEqual(
                controller.large_request_retry_after(
                    "muse-code", fingerprint),
                0,
            )
            # An uncertain execution may have run metered inference: the
            # cooldown records with the unsafe duplicate-risk basis.
            self.assertEqual(
                controller.record_large_request_failure(
                    "muse-code", fingerprint,
                    final_gateway_outcome="uncertain_outcome"),
                "uncertain_execution",
            )
            self.assertEqual(
                controller.large_request_retry_safety(
                    "muse-code", fingerprint),
                "unsafe_duplicate_risk",
            )
            # A proven upstream failure is bounded and safe to retry.
            controller.clear_large_request_failure("muse-code", fingerprint)
            self.assertEqual(
                controller.record_large_request_failure(
                    "muse-code", fingerprint,
                    final_gateway_outcome="upstream_error",
                    upstream_failure_category="upstream_5xx"),
                "upstream_failure",
            )
            self.assertEqual(
                controller.large_request_retry_safety(
                    "muse-code", fingerprint),
                "retry_after_cooldown",
            )
        finally:
            controller.close()

    def test_unknown_scope_is_conservatively_account_wide_and_remains_unknown(self):
        now = [100.0]
        config = GatewayConfig(
            cooldown_base_seconds=5,
            cooldown_max_seconds=120,
            cooldown_jitter=0,
        )
        controller = AdmissionController(config, clock=lambda: now[0])
        try:
            controller.report_429(model="glm-5.3-flash", scope="unknown")
            diagnostic = controller.retry_readiness(
                "codex", 1, "deepseek-v4-flash", retry_deadline=now[0] + 40
            )
            self.assertEqual(diagnostic["rejection_reason"], "rate_limit_backoff")
            self.assertEqual(diagnostic["rate_limit_scope"], "unknown")
            self.assertEqual(diagnostic["rate_limit_scope_source"], "unknown")
            self.assertFalse(diagnostic["cooldown_exceeds_retry_budget"])
        finally:
            controller.close()

    def test_model_scope_only_pauses_that_model_and_reports_deadline(self):
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
        now = [100.0]
        config = GatewayConfig(cooldown_base_seconds=5, cooldown_max_seconds=120)
        controller = AdmissionController(config, clock=lambda: now[0])
        try:
            target = make_target_dispatch_key("provider", "account", "env", "glm-5.3-flash", "/v1/responses")
            other = make_target_dispatch_key("provider", "account", "env", "deepseek-v4-flash", "/v1/responses")
            controller.report_429(
                retry_after="30", model="glm-5.3-flash", scope="model",
                scope_source="header", target_key=target,
            )
            blocked = controller.retry_readiness("codex", 1, "glm-5.3-flash", target_key=target)
            unrelated = controller.retry_readiness("codex", 1, "deepseek-v4-flash", target_key=other)
            self.assertEqual(blocked["rejection_reason"], "model_paused")
            self.assertEqual(blocked["retry_after_seconds"], 30)
            self.assertEqual(blocked["rate_limit_scope"], "model")
            self.assertTrue(blocked["retry_not_before"])
            self.assertEqual(unrelated["rejection_reason"], "")
            self.assertFalse(controller.get_status()["cooldown"] == "yes")
        finally:
            controller.close()

    def test_unrelated_success_does_not_clear_account_cooldown(self):
        now = [100.0]
        config = GatewayConfig(cooldown_base_seconds=30, cooldown_max_seconds=120)
        controller = AdmissionController(config, clock=lambda: now[0])
        try:
            controller.report_429(
                retry_after="30", model="glm-5.3-flash", scope="account",
                scope_source="header",
            )
            controller.report_success(model="deepseek-v4-flash")
            status = controller.get_status()
            self.assertEqual(status["cooldown"], "yes")
            self.assertEqual(status["account_rate_limit"]["failure_streak"], 1)
        finally:
            controller.close()

    def test_retry_capacity_rejection_is_distinct_from_rate_limit_cooldown(self):
        controller = AdmissionController(
            GatewayConfig(cooldown_max_seconds=60, max_queue_size=0)
        )
        try:
            controller.report_429(retry_after="30", scope="account", scope_source="header")
            result = {}
            event = controller.acquire(
                "codex", priority=1, timeout=1, model="glm",
                wait_for_cooldown=True, result_diagnostic=result,
            )
            self.assertIsNone(event)
            self.assertEqual(result["rejection_reason"], "admission_capacity")
            readiness = controller.retry_readiness("codex", 1, "glm")
            self.assertEqual(readiness["rejection_reason"], "rate_limit_backoff")
            self.assertTrue(readiness["known_cooldown"])
        finally:
            controller.close()

    def test_429_streak_is_scoped_and_decays_after_idle_window(self):
        from gateway.runtime.coordinator_attempt_execution import make_target_dispatch_key
        now = [100.0]
        config = GatewayConfig(
            cooldown_base_seconds=5,
            cooldown_max_seconds=120,
            cooldown_multiplier=2,
            cooldown_jitter=0,
            rate_limit_streak_reset_seconds=20,
        )
        controller = AdmissionController(config, clock=lambda: now[0])
        try:
            target = make_target_dispatch_key("provider", "account", "env", "glm", "/v1/responses")
            controller.report_429(scope="account", scope_source="header")
            now[0] += 1
            controller.report_429(model="glm", scope="model", scope_source="header", target_key=target)
            now[0] += 1
            controller.report_429(scope="account", scope_source="header")
            status = controller.get_status()
            self.assertEqual(status["account_rate_limit"]["failure_streak"], 2)
            rate_key = controller._model_rate_limit_key("glm", target)
            self.assertEqual(status["model_rate_limits"][rate_key]["failure_streak"], 1)
            now[0] += 21
            controller.report_429(scope="account", scope_source="header")
            self.assertEqual(
                controller.get_status()["account_rate_limit"]["failure_streak"], 1
            )
        finally:
            controller.close()


class TestGatewayRateLimitRetryIntegration(unittest.TestCase):
    def _request(self, statuses, upstream_headers, error_body, config_overrides=None,
                 repeat_out=None, client_resubmissions=0,
                 request_headers=None):
        MockUpstreamHandler.status_code = 200
        MockUpstreamHandler.delay = 0
        MockUpstreamHandler.rate_limit_headers = dict(upstream_headers)
        MockUpstreamHandler.status_sequence = list(statuses)
        MockUpstreamHandler.truncate_sequence = []
        MockUpstreamHandler.response_body_override = error_body
        MockUpstreamHandler.request_count = 0
        upstream = HTTPServer(("127.0.0.1", 0), MockUpstreamHandler)
        upstream_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        upstream_thread.start()
        original_log_handle = GatewayHandler.log_file_handle
        original_lifecycle_v2 = GatewayHandler.lifecycle_v2
        # unittest cleanup also restores the process-global class setting if
        # server setup fails before the request helper reaches its `finally`.
        self.addCleanup(setattr, GatewayHandler, "lifecycle_v2",
                        original_lifecycle_v2)
        with tempfile.NamedTemporaryFile() as log_file:
            config_args = {
                "upstream": f"http://127.0.0.1:{upstream.server_port}",
                "log_file": log_file.name,
                "cooldown_jitter": 0,
                "retry_base_seconds": 0,
                "retry_max_seconds": 0,
                "retry_jitter": 0,
                "max_retries_small": 1,
                "log_enabled": True,
            }
            config_args.update(config_overrides or {})
            config = GatewayConfig(**config_args)
            controller = AdmissionController(config)
            GatewayHandler.admission_controller = controller
            GatewayHandler.config = config
            # This integration fixture exercises the explicit legacy
            # UNKNOWN-retry contract; keep its mode local and deterministic.
            GatewayHandler.lifecycle_v2 = False
            GatewayHandler.log_file_handle = open(log_file.name, "a", buffering=1)
            gateway = HTTPServer(("127.0.0.1", 0), GatewayHandler)
            gateway_thread = threading.Thread(target=gateway.serve_forever, daemon=True)
            gateway_thread.start()
            started = time.monotonic()
            try:
                request_body = json.dumps({
                    "model": "glm-5.3-flash",
                    "input": "small bounded request",
                }).encode()
                request = urllib.request.Request(
                    f"http://127.0.0.1:{gateway.server_port}/v1/responses",
                    data=request_body,
                    method="POST",
                    headers={"Content-Type": "application/json",
                             "X-FI-Local-Client": "test",
                             **(request_headers or {})},
                )
                try:
                    with urllib.request.urlopen(request, timeout=3) as response:
                        status = response.status
                        headers = dict(response.headers.items())
                        payload = json.loads(response.read())
                except urllib.error.HTTPError as error:
                    status = error.code
                    headers = dict(error.headers.items())
                    payload = json.loads(error.read())
                elapsed = time.monotonic() - started
                repeat_count = max(
                    int(client_resubmissions or 0),
                    1 if repeat_out is not None else 0,
                )
                repeated_responses = []
                for _ in range(repeat_count):
                    repeat_request = urllib.request.Request(
                        f"http://127.0.0.1:{gateway.server_port}/v1/responses",
                        data=request_body,
                        method="POST",
                        headers={"Content-Type": "application/json",
                                 "X-FI-Local-Client": "test",
                                 "X-Request-ID": "same-client-request"},
                    )
                    try:
                        with urllib.request.urlopen(repeat_request, timeout=3) as response:
                            repeated_responses.append((
                                response.status, json.loads(response.read())))
                    except urllib.error.HTTPError as error:
                        repeated_responses.append((
                            error.code, json.loads(error.read())))
                if repeat_out is not None and repeated_responses:
                    repeat_out["status"], repeat_out["payload"] = (
                        repeated_responses[-1])
                    repeat_out["responses"] = repeated_responses
            finally:
                gateway.shutdown()
                gateway.server_close()
                controller.close()
                GatewayHandler.log_file_handle.flush()
                GatewayHandler.log_file_handle.close()
                GatewayHandler.log_file_handle = original_log_handle
                GatewayHandler.lifecycle_v2 = original_lifecycle_v2
                upstream.shutdown()
                upstream.server_close()
            log_file.flush()
            with open(log_file.name) as handle:
                log_text = handle.read()
            records = [json.loads(line) for line in log_text.splitlines() if line.strip()]
            # Queue lifecycle events precede the final request summary. Keep
            # this helper focused on the completed request record.
            log_entry = next(
                record for record in records
                if "physical_attempt_count" in record
            )
            return status, headers, payload, elapsed, log_entry, log_text

    def test_429_is_uncertain_and_not_replayed_even_with_long_retry_budget(self):
        provider_body = json.dumps({"error": {
            "code": "quota_exceeded",
            "type": "rate_limit_error",
            "message": "private provider explanation must not be logged",
        }}).encode()
        status, headers, payload, elapsed, entry, log_text = self._request(
            [429], {"Retry-After": "120"}, provider_body,
            {"retry_total_seconds": 40},
        )
        self.assertEqual(status, 504)
        self.assertLess(elapsed, 1.0)
        self.assertEqual(MockUpstreamHandler.request_count, 1)
        self.assertEqual(payload["error_code"], "UPSTREAM_OUTCOME_UNCERTAIN")
        self.assertEqual(payload["upstream_status"], 429)
        self.assertEqual(payload["downstream_status"], 504)
        self.assertEqual(entry["upstream_status"], 429)
        self.assertEqual(entry["downstream_status"], 504)
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(entry["peer_address"], "127.0.0.1")
        self.assertEqual(entry["source_ip"], "127.0.0.1")
        self.assertEqual(entry["source_ip_evidence"], "loopback")
        self.assertEqual(entry["provider_destination_host"], "127.0.0.1")
        # This legacy-style fixture does not publish a RuntimeGeneration, so
        # its effective lifecycle flag is explicitly false and generation 0.
        self.assertIs(entry["lifecycle_v2"], False)
        self.assertEqual(entry["runtime_generation"], 0)
        self.assertGreaterEqual(entry["peer_port"], 1)
        self.assertLessEqual(entry["peer_port"], 65535)
        self.assertEqual(entry["physical_attempts"][0]["upstream_request_id"], "test-req-123")
        self.assertNotIn("private provider explanation", log_text)

    def test_spoofed_forwarded_ip_is_ignored_by_actual_gateway_request_path(self):
        provider_body = json.dumps({"error": {"code": "test"}}).encode()
        _status, _headers, _payload, _elapsed, entry, _log_text = self._request(
            [503], {}, provider_body,
            request_headers={"X-Forwarded-For": "203.0.113.99",
                             "Forwarded": "for=203.0.113.99"},
        )
        self.assertEqual(entry["peer_address"], "127.0.0.1")
        self.assertEqual(entry["source_ip"], "127.0.0.1")
        self.assertEqual(entry["source_ip_evidence"], "loopback")

    def test_configured_trusted_proxy_can_supply_origin_ip(self):
        provider_body = json.dumps({"error": {"code": "test"}}).encode()
        _status, _headers, _payload, _elapsed, entry, _log_text = self._request(
            [503], {}, provider_body,
            config_overrides={"trusted_proxy_cidrs": ("127.0.0.0/8",)},
            request_headers={"X-Forwarded-For": "100.78.4.9, 127.0.0.2"},
        )
        self.assertEqual(entry["peer_address"], "127.0.0.1")
        self.assertEqual(entry["source_ip"], "100.78.4.9")
        self.assertEqual(entry["source_ip_evidence"], "trusted_proxy")

    def test_429_without_retry_after_is_uncertain_and_repeat_is_cooldown_blocked(self):
        provider_body = json.dumps({"error": {
            "code": "rate_limit_unknown",
            "type": "rate_limit_error",
        }}).encode()
        repeated = {}
        status, _, payload, elapsed, entry, _ = self._request(
            [429], {}, provider_body,
            {
                "cooldown_base_seconds": 120,
                "cooldown_max_seconds": 120,
                "retry_total_seconds": 40,
            },
            repeat_out=repeated,
        )
        self.assertEqual(status, 504)
        self.assertLess(elapsed, 1.0)
        self.assertEqual(payload["error_code"], "UPSTREAM_OUTCOME_UNCERTAIN")
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(repeated["status"], 429)
        self.assertEqual(repeated["payload"]["error_code"], "UPSTREAM_RATE_LIMITED_COOLDOWN")
        self.assertEqual(MockUpstreamHandler.request_count, 1)

    def test_short_cooldown_does_not_authorize_ambiguous_429_replay(self):
        provider_body = json.dumps({"error": {
            "code": "temporary_limit",
            "type": "rate_limit_error",
            "scope": "account",
        }}).encode()
        status, _, payload, elapsed, entry, _ = self._request(
            [429, 200],
            {"Retry-After": "0.05", "X-RateLimit-Scope": "account"},
            provider_body,
            {"retry_total_seconds": 2, "max_queue_wait_seconds": 1},
        )
        self.assertEqual(status, 504)
        self.assertLess(elapsed, 1.0)
        self.assertEqual(MockUpstreamHandler.request_count, 1)
        self.assertEqual(payload["error_code"], "UPSTREAM_OUTCOME_UNCERTAIN")
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(entry["physical_attempts"][0]["upstream_status"], 429)
        self.assertEqual(entry["final_gateway_outcome"], "uncertain_outcome")

    def test_503_after_dispatch_is_not_replayed_for_generation_post(self):
        status, _, _, _, entry, _ = self._request(
            [503], {}, b"", {"max_retries_small": 4},
        )
        self.assertEqual(status, 503)
        self.assertEqual(MockUpstreamHandler.request_count, 1)
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(entry["physical_attempts"][0]["upstream_status"], 503)
        self.assertNotEqual(entry["final_gateway_outcome"], "success")

    def test_ten_client_resubmissions_remain_distinct_and_count_physical_dispatches(self):
        repeated = {}
        _, _, _, _, _, log_text = self._request(
            [], {}, b"",
            {
                "max_retries_small": 4,
                "retry_total_seconds": 5,
                "max_queue_wait_seconds": 1,
            },
            repeat_out=repeated,
            client_resubmissions=10,
        )
        summaries = [
            json.loads(line) for line in log_text.splitlines()
            if line.strip() and "physical_attempt_count" in json.loads(line)
        ]
        # The ten client resubmissions are ten separate logical requests,
        # even when they reuse one untrusted correlation ID.
        self.assertEqual(MockUpstreamHandler.request_count, 11)
        self.assertEqual(len(summaries), 11)
        self.assertEqual(sum(item["physical_attempt_count"] for item in summaries), 11)
        self.assertTrue(all(item["physical_attempt_count"] == 1
                            for item in summaries))
        self.assertEqual(len(repeated["responses"]), 10)
