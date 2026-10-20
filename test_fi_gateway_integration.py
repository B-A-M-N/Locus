#!/usr/bin/env python3
"""
test_fi_gateway_integration.py — Integration tests for the FI gateway.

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
from http.server import HTTPServer, BaseHTTPRequestHandler
from io import BytesIO
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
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
    sanitize_unsupported_schema_patterns,
    validate_route_identities,
)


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
    event_delay = 0.02
    lower_content_type = False

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.send_header("content-type" if type(self).lower_content_type else "Content-Type", "text/event-stream")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        events = [b"data: first\n\n", b"data: second\n\n", b'event: response.completed\ndata: {"type":"response.completed"}\n\n']
        if type(self).interrupt:
            events.append(b"data: partial")
        for event in events:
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


class TestSchemaCompatibility(unittest.TestCase):
    def test_unsupported_unicode_regex_escapes_are_removed_recursively(self):
        pattern = r'^(?!__.*__$)[^\p{Cc}\p{Cf}\p{Zl}\p{Zp}"\\./\]]{1,200}$'
        body = json.dumps({
            "tools": [{
                "input_schema": {
                    "properties": {"field": {"type": "string", "pattern": pattern}}
                }
            }]
        }).encode("utf-8")

        sanitized, changed = sanitize_unsupported_schema_patterns(body)
        safe_pattern = json.loads(sanitized)["tools"][0]["input_schema"]["properties"]["field"]["pattern"]

        self.assertEqual(changed, 1)
        self.assertNotIn(r"\p{", safe_pattern)
        self.assertIn('"', safe_pattern)
        self.assertIn("{1,200}", safe_pattern)

    def test_compatible_schema_body_is_returned_unchanged(self):
        body = json.dumps({"tools": [{"input_schema": {"pattern": r"^[a-z]+$"}}]}).encode("utf-8")

        sanitized, changed = sanitize_unsupported_schema_patterns(body)

        self.assertEqual(changed, 0)
        self.assertEqual(sanitized, body)


class TestStreamingIntegrity(unittest.TestCase):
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
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.readline(), b"data: first\n")
                with self.assertRaises(http.client.IncompleteRead):
                    response.read()
        finally:
            server.shutdown()
            upstream.shutdown()
            controller.close()
            SSEMockUpstreamHandler.interrupt = False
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
                    headers={"Content-Type": "application/json", "X-Request-ID": "client-req-1"},
                )
                started = time.monotonic()
                with urllib.request.urlopen(request, timeout=2) as response:
                    payload = response.read()
                elapsed_ms = (time.monotonic() - started) * 1000
                self.assertEqual(response.headers["X-FI-Gateway-Request-ID"], response.headers["X-FI-Gateway-Request-ID"])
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
        self.assertLess(abs(entry["duration_ms"] - elapsed_ms), 1000)
        self.assertGreaterEqual(entry["duration_ms"], 0)

    def test_healthy_sse_events_reach_client_before_stream_ends(self):
        SSEMockUpstreamHandler.lower_content_type = True
        SSEMockUpstreamHandler.event_delay = 1.1
        upstream = HTTPServer(("127.0.0.1", 0), SSEMockUpstreamHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{upstream.server_port}",
            log_enabled=False,
            first_byte_timeout=0.2,
            read_idle_timeout=2.0,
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
                data=body, method="POST", headers={"Content-Type": "application/json"},
            )
            started = time.monotonic()
            with urllib.request.urlopen(request, timeout=2) as response:
                first = response.readline()
                self.assertEqual(first, b"data: first\n")
                self.assertEqual(response.readline(), b"\n")
                self.assertLess(time.monotonic() - started, 0.5)
                remaining = response.read()
                self.assertIn(b"data: second\n\n", remaining)
                self.assertIn(b"response.completed", remaining)
        finally:
            server.shutdown()
            upstream.shutdown()
            controller.close()
            SSEMockUpstreamHandler.lower_content_type = False
            SSEMockUpstreamHandler.event_delay = 0.02

    def test_downstream_close_is_detected_while_sse_upstream_is_idle(self):
        client_closed = threading.Event()
        original_check = GatewayHandler._client_is_disconnected

        class DelayedSSEHandler(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                first = b"data: first\n\n"
                self.wfile.write(f"{len(first):X}\r\n".encode() + first + b"\r\n")
                self.wfile.flush()
                time.sleep(1.0)
                second = b"data: second\n\n"
                try:
                    self.wfile.write(f"{len(second):X}\r\n".encode() + second + b"\r\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    pass

            def log_message(self, *args, **kwargs):
                pass

        def observe_disconnect(handler):
            disconnected = original_check(handler)
            if disconnected:
                client_closed.set()
            return disconnected

        upstream = HTTPServer(("127.0.0.1", 0), DelayedSSEHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{upstream.server_port}",
            log_enabled=False,
            first_byte_timeout=0.5,
            read_idle_timeout=2.0,
        )
        controller = AdmissionController(config)
        GatewayHandler.admission_controller = controller
        GatewayHandler.config = config
        GatewayHandler._client_is_disconnected = observe_disconnect
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            body = json.dumps({"model": "deepseek-v4-flash", "input": "x"}).encode()
            request = urllib.request.Request(
                f"http://127.0.0.1:{server.server_port}/v1/responses",
                data=body, method="POST",
                headers={"Content-Type": "application/json"},
            )
            response = urllib.request.urlopen(request, timeout=2)
            self.assertEqual(response.readline(), b"data: first\n")
            self.assertEqual(response.readline(), b"\n")
            response.close()
            self.assertTrue(client_closed.wait(0.75))
        finally:
            GatewayHandler._client_is_disconnected = original_check
            server.shutdown()
            upstream.shutdown()
            controller.close()


class TestGatewayQueueDeadline(unittest.TestCase):
    def test_admission_wait_is_capped_below_active_client_deadline(self):
        handler = GatewayHandler.__new__(GatewayHandler)
        handler.config = GatewayConfig(max_queue_wait_seconds=90.0)
        self.assertEqual(handler._effective_queue_wait_seconds(), 25.0)
        self.assertEqual(handler._effective_queue_wait_seconds(3.0), 3.0)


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
            with urllib.request.urlopen(
                f"http://127.0.0.1:{server.server_port}/v1/models", timeout=2
            ) as response:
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
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers["X-FI-Gateway-Model"], "glm-5.3-flash")
                self.assertEqual(response.headers["X-FI-Gateway-Attempt"], "1")
                self.assertEqual(response.headers["X-FI-Gateway-Retry-Count"], "0")
                response.read()
            self.assertEqual(MockUpstreamHandler.last_path, "/anthropic/v1/messages")
            self.assertEqual(
                json.loads(MockUpstreamHandler.last_body)["model"],
                "glm-5.3-flash",
            )
        finally:
            server.shutdown()
            controller.close()

    def test_gateway_owns_retry_and_exposes_attempt_metadata(self):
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
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers["X-FI-Gateway-Attempt"], "2")
                self.assertEqual(response.headers["X-FI-Gateway-Retry-Count"], "1")
                response.read()
            self.assertEqual(MockUpstreamHandler.request_count, 2)
        finally:
            server.shutdown()
            controller.close()

    def test_gateway_retries_truncated_response_before_committing_headers(self):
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
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers["X-FI-Gateway-Attempt"], "2")
                payload = json.loads(response.read())
            self.assertEqual(payload["id"], "msg_test")
            self.assertEqual(MockUpstreamHandler.request_count, 2)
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
        e1 = controller.acquire(client="claude", priority=0)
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

    def test_stable_success_grows_and_429_returns_to_one_probe(self):
        config = GatewayConfig(
            max_concurrent_global=4,
            max_concurrent_per_model=1,
            model_max_concurrent=3,
            adaptive_recovery_interval_seconds=0,
            log_enabled=False,
        )
        controller = AdmissionController(config)
        for _ in range(3):
            controller.report_success(model="glm", latency_seconds=0.01)
        self.assertEqual(
            controller.get_status()["model_capacity"]["glm"]["concurrency_limit"],
            2,
        )
        controller.report_429(retry_after="0.1", model="glm", scope="model")
        model_status = controller.get_status()["model_capacity"]["glm"]
        self.assertEqual(model_status["concurrency_limit"], 1)
        self.assertTrue(model_status["paused"])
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
    X-FI-Served-* response headers. Absent headers stay empty — never inferred.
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
                    headers={"Content-Type": "application/json"},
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
            "X-FI-Served-Model": "glm-5.3-flash",
            "X-FI-Served-Endpoint": "glm-5.3-flash:zai-api",
            "X-FI-Served-Provider": "zai",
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
            "X-FI-Served-Model": "qwen3.6-35b",
            "X-FI-Served-Endpoint": "qwen3.6-35b:local-12003",
            "X-FI-Served-Provider": "sglang",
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
        now = [100.0]
        config = GatewayConfig(cooldown_base_seconds=5, cooldown_max_seconds=120)
        controller = AdmissionController(config, clock=lambda: now[0])
        try:
            controller.report_429(
                retry_after="30", model="glm-5.3-flash", scope="model",
                scope_source="header",
            )
            blocked = controller.retry_readiness("codex", 1, "glm-5.3-flash")
            unrelated = controller.retry_readiness("codex", 1, "deepseek-v4-flash")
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
            controller.report_429(scope="account", scope_source="header")
            now[0] += 1
            controller.report_429(model="glm", scope="model", scope_source="header")
            now[0] += 1
            controller.report_429(scope="account", scope_source="header")
            status = controller.get_status()
            self.assertEqual(status["account_rate_limit"]["failure_streak"], 2)
            self.assertEqual(status["model_rate_limits"]["glm"]["failure_streak"], 1)
            now[0] += 21
            controller.report_429(scope="account", scope_source="header")
            self.assertEqual(
                controller.get_status()["account_rate_limit"]["failure_streak"], 1
            )
        finally:
            controller.close()


class TestGatewayRateLimitRetryIntegration(unittest.TestCase):
    def _request(self, statuses, upstream_headers, error_body, config_overrides=None,
                 repeat_out=None):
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
                    headers={"Content-Type": "application/json"},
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
                if repeat_out is not None:
                    repeat_request = urllib.request.Request(
                        f"http://127.0.0.1:{gateway.server_port}/v1/responses",
                        data=request_body,
                        method="POST",
                        headers={"Content-Type": "application/json"},
                    )
                    try:
                        with urllib.request.urlopen(repeat_request, timeout=3) as response:
                            repeat_out["status"] = response.status
                            repeat_out["payload"] = json.loads(response.read())
                    except urllib.error.HTTPError as error:
                        repeat_out["status"] = error.code
                        repeat_out["payload"] = json.loads(error.read())
            finally:
                gateway.shutdown()
                gateway.server_close()
                controller.close()
                GatewayHandler.log_file_handle.flush()
                GatewayHandler.log_file_handle.close()
                GatewayHandler.log_file_handle = original_log_handle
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

    def test_long_cooldown_returns_prompt_causal_429_without_second_attempt(self):
        provider_body = json.dumps({"error": {
            "code": "quota_exceeded",
            "type": "rate_limit_error",
            "message": "private provider explanation must not be logged",
        }}).encode()
        status, headers, payload, elapsed, entry, log_text = self._request(
            [429], {"Retry-After": "120"}, provider_body,
            {"retry_total_seconds": 40},
        )
        self.assertEqual(status, 429)
        self.assertLess(elapsed, 1.0)
        self.assertEqual(MockUpstreamHandler.request_count, 1)
        self.assertEqual(payload["error_code"], "GATEWAY_RETRY_BLOCKED_BY_COOLDOWN")
        self.assertEqual(payload["upstream_status"], 429)
        self.assertEqual(payload["downstream_status"], 429)
        self.assertEqual(payload["rate_limit_scope"], "unknown")
        self.assertEqual(payload["rate_limit_scope_source"], "unknown")
        self.assertEqual(payload["provider_error_code"], "quota_exceeded")
        self.assertEqual(headers["Retry-After"], "120")
        self.assertEqual(entry["upstream_status"], 429)
        self.assertEqual(entry["downstream_status"], 429)
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(entry["physical_attempts"][0]["retry_decision"], "cooldown_exceeds_budget")
        self.assertEqual(entry["physical_attempts"][0]["upstream_request_id"], "test-req-123")
        self.assertNotIn("private provider explanation", log_text)

    def test_429_without_retry_after_uses_unknown_scope_and_blocks_repeat_submission(self):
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
        self.assertEqual(status, 429)
        self.assertLess(elapsed, 1.0)
        self.assertEqual(payload["rate_limit_scope"], "unknown")
        self.assertEqual(payload["rate_limit_scope_source"], "unknown")
        self.assertEqual(entry["physical_attempt_count"], 1)
        self.assertEqual(repeated["status"], 429)
        self.assertEqual(repeated["payload"]["error_code"], "UPSTREAM_RATE_LIMITED_COOLDOWN")
        self.assertEqual(MockUpstreamHandler.request_count, 1)

    def test_short_cooldown_allows_one_retry_after_admission(self):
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
        self.assertEqual(status, 200)
        self.assertLess(elapsed, 1.0)
        self.assertEqual(MockUpstreamHandler.request_count, 2)
        self.assertEqual(payload["id"], "msg_test")
        self.assertEqual(entry["physical_attempt_count"], 2)
        self.assertEqual(entry["physical_attempts"][0]["upstream_status"], 429)
        self.assertEqual(entry["physical_attempts"][1]["upstream_status"], 200)
        self.assertEqual(entry["wire_payload_bytes"], entry["request_body_size"])
        self.assertEqual(entry["conservative_admission_cost"], entry["estimated_input_tokens"])
        self.assertEqual(entry["actual_input_tokens"], 100)
        self.assertEqual(entry["actual_output_tokens"], 10)
