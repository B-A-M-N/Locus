"""Local qualification for the bounded single-request comparison helper."""
from __future__ import annotations

import http.server
import io
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "benchmarks"))
from compare_fi_latency import (
    _attach_gateway_evidence, measure, run_qualification, _print_samples,
)


class _State:
    def __init__(self):
        self.lock = threading.Lock()
        self.requests = []
        self.include_terminal = True
        self.include_semantic_output = True
        self.terminal_style = "done"
        self.chunk_delay_seconds = 0.0


class _Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        return

    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(size))
        with self.server.state.lock:
            self.server.state.requests.append({
                "path": self.path,
                "body": body,
                "auth": self.headers.get("Authorization"),
                "client_key": self.headers.get("X-Locus-Gateway-Credential"),
                "local_client": self.headers.get("X-Locus-Local-Client"),
                "request_id": self.headers.get("X-Request-ID"),
            })
        response = b""
        if self.server.state.include_semantic_output:
            response += b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
        if self.server.state.include_terminal:
            if self.server.state.terminal_style == "finish_reason":
                response += (
                    b'data: {"choices":[{"delta":{},'
                    b'"finish_reason":"stop"}]}\n\n')
            else:
                response += b"data: [DONE]\n\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        if self.server.state.chunk_delay_seconds:
            split = max(1, len(response) // 2)
            self.wfile.write(response[:split])
            self.wfile.flush()
            time.sleep(self.server.state.chunk_delay_seconds)
            response = response[split:]
        self.wfile.write(response)
        self.wfile.flush()


class _Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.state = _State()


class CompareFILatencyTests(unittest.TestCase):
    def test_qualification_alternates_bounded_pairs_for_both_cases(self):
        server = _Server()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        base = f"http://127.0.0.1:{server.server_port}"
        samples = run_qualification(
            direct_url=base, gateway_url=base,
            direct_key="dummy-upstream-key",
            gateway_key="dummy-client-key", model="mock-model",
            cases=[
                {"name": "short", "prompt": "brief answer",
                 "output_tokens": 8},
                {"name": "stream", "prompt": "normal stream",
                 "output_tokens": 32},
            ],
            pairs=2, timeout_seconds=5)

        self.assertEqual(len(samples), 4)
        self.assertEqual(
            ["direct" if row["auth"] else "locus"
             for row in server.state.requests],
            ["direct", "locus", "locus", "direct",
             "locus", "direct", "direct", "locus"],
        )
        self.assertEqual(
            [(sample["case"], sample["pair"], sample["order"])
             for sample in samples],
            [("short", 1, "direct_first"),
             ("short", 2, "locus_first"),
             ("stream", 1, "locus_first"),
             ("stream", 2, "direct_first")],
        )
        for pair_index in range(0, len(server.state.requests), 2):
            first = server.state.requests[pair_index]
            second = server.state.requests[pair_index + 1]
            self.assertEqual(first["body"], second["body"])
            self.assertTrue(first["request_id"])
            self.assertTrue(second["request_id"])
        serialized = json.dumps(samples)
        self.assertNotIn("dummy-upstream-key", serialized)
        self.assertNotIn("dummy-client-key", serialized)
        self.assertTrue(all(
            sample["direct"]["complete"] and sample["locus"]["complete"]
            for sample in samples))
        output = io.StringIO()
        with redirect_stdout(output):
            _print_samples(samples)
        self.assertIn("Headers→byte", output.getvalue())
        self.assertIn(samples[0]["locus_request_id"], output.getvalue())

    def test_qualification_rejects_over_eight_before_any_dispatch(self):
        server = _Server()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        base = f"http://127.0.0.1:{server.server_port}"
        with self.assertRaisesRegex(ValueError, "pairs must be between 1 and 2"):
            run_qualification(
                direct_url=base, gateway_url=base, direct_key="dummy",
                gateway_key="dummy", model="m", cases=[
                    {"name": "short", "prompt": "x", "output_tokens": 1},
                    {"name": "stream", "prompt": "x", "output_tokens": 1},
                ], pairs=3, timeout_seconds=1)
        with self.assertRaisesRegex(ValueError, "cannot exceed 8"):
            run_qualification(
                direct_url=base, gateway_url=base, direct_key="dummy",
                gateway_key="dummy", model="m", cases=[
                    {"name": str(i), "prompt": "x", "output_tokens": 1}
                    for i in range(3)
                ], pairs=2, timeout_seconds=1)
        self.assertEqual(server.state.requests, [])

    def test_cli_rejects_more_than_two_pairs_before_loading_credentials(self):
        result = subprocess.run(
            [sys.executable,
             str(Path(__file__).resolve().parents[3] / "benchmarks" /
                 "compare_fi_latency.py"), "--pairs", "3"],
            capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 2)
        self.assertIn("maximum 8 requests", result.stderr)
        self.assertNotIn("Missing direct FI credential", result.stderr)

    def test_direct_and_gateway_measurements_send_matching_generation_settings(self):
        server = _Server()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        base = f"http://127.0.0.1:{server.server_port}"
        direct = measure(
            base, api_key="dummy-upstream-key", model="mock-model",
            prompt="short prompt", output_tokens=8)
        gateway = measure(
            base, api_key="", gateway_key="dummy-client-key",
            model="mock-model", prompt="short prompt", output_tokens=8,
            gateway_client_label="locus-latency-test",
            request_id="locus-latency-test")

        self.assertEqual(direct["status"], 200)
        self.assertEqual(gateway["status"], 200)
        self.assertEqual(
            direct["upstream_credential_fingerprint"],
            __import__("hashlib").sha256(
                b"dummy-upstream-key").hexdigest()[:12])
        self.assertEqual(gateway["upstream_credential_fingerprint"], "")
        self.assertEqual(direct["provider_reported_model"], "")
        self.assertEqual(gateway["provider_reported_model"], "")
        self.assertTrue(direct["complete"])
        self.assertTrue(gateway["complete"])
        self.assertTrue(direct["terminal_event_present"])
        self.assertTrue(gateway["terminal_event_present"])
        self.assertIsNotNone(direct["first_byte_ms"])
        self.assertIsNotNone(direct["first_output_ms"])
        self.assertIsNotNone(gateway["first_output_ms"])
        self.assertEqual(
            direct["headers_to_first_byte_ms"],
            direct["first_byte_ms"] - direct["dispatch_to_headers_ms"])
        self.assertEqual(
            direct["first_byte_to_output_ms"],
            direct["first_output_ms"] - direct["first_byte_ms"])
        for result in (direct, gateway):
            self.assertIsNotNone(result["connect_setup_ms"])
            self.assertIsNotNone(result["request_write_ms"])
            self.assertIsNotNone(result["response_headers_wait_ms"])
            self.assertIsNotNone(result["dispatch_to_headers_ms"])
        self.assertEqual(len(server.state.requests), 2)
        first, second = server.state.requests
        self.assertEqual(first["body"], second["body"])
        self.assertEqual(first["path"], "/v1/chat/completions")
        self.assertEqual(second["path"], first["path"])
        self.assertEqual(first["auth"], "Bearer dummy-upstream-key")
        self.assertIsNone(first["local_client"])
        self.assertEqual(second["client_key"], "dummy-client-key")
        self.assertEqual(second["local_client"], "locus-latency-test")
        self.assertEqual(second["request_id"], "locus-latency-test")
        self.assertNotIn("ok", direct)
        self.assertNotIn("ok", gateway)

    def test_provider_identity_is_read_from_allowlisted_headers_and_sse(self):
        class IdentityHandler(_Handler):
            def do_POST(self):
                size = int(self.headers.get("Content-Length", "0"))
                self.rfile.read(size)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("X-Locus-Served-Model", "header-model")
                self.send_header("X-Locus-Served-Provider", "freeinference")
                self.send_header("X-Locus-Served-Endpoint", "fi-account-a")
                payload = (
                    b'data: {"choices":[{"delta":{"content":"ok"}}],'
                    b'"model":"sse-model","provider":"sse-provider",'
                    b'"endpoint_id":"sse-endpoint"}\n\n'
                    b"data: [DONE]\n\n")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                self.wfile.flush()

        class IdentityServer(_Server):
            def __init__(self):
                http.server.ThreadingHTTPServer.__init__(
                    self, ("127.0.0.1", 0), IdentityHandler)
                self.state = _State()

        server = IdentityServer()
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        result = measure(
            f"http://127.0.0.1:{server.server_port}", api_key="dummy-key",
            model="requested-model", prompt="short prompt", output_tokens=8)

        self.assertTrue(result["complete"])
        # Explicit served-identity response headers take precedence over SSE.
        self.assertEqual(result["provider_reported_model"], "header-model")
        self.assertEqual(result["provider_reported_provider"], "freeinference")
        self.assertEqual(result["provider_reported_endpoint"], "fi-account-a")

    def test_gateway_log_correlates_phases_and_rejects_identity_mismatch(self):
        fingerprint = "a" * 12
        row = {
            "incoming_request_id": "pair-locus",
            "admission_wait_ms": 4,
            "physical_attempts": [{
                "provider": "freeinference", "account": "fi-prod",
                "served_model": "requested-model",
                "served_provider": "freeinference",
                "upstream_credential_fingerprint": fingerprint,
                "transport_connect_setup_ms": 3,
                "first_upstream_byte_latency_ms": 20,
                "first_answer_or_tool_latency_ms": 25,
                "precommit_hold_ms": 6,
                "downstream_write_block_ms": 0,
                "prompt": "MUST NOT BE COPIED",
                "api_key": "MUST NOT BE COPIED",
            }],
        }
        sample = {
            "locus_request_id": "pair-locus",
            "direct": {
                "upstream_credential_fingerprint": fingerprint,
                "provider_reported_model": "requested-model",
                "provider_reported_provider": "freeinference",
            },
            "locus": {
                "provider_reported_model": "requested-model",
                "provider_reported_provider": "freeinference",
            },
        }
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as stream:
            stream.write(json.dumps(row) + "\n")
            stream.flush()
            _attach_gateway_evidence([sample], stream.name, "requested-model")

        self.assertEqual(sample["gateway_evidence_status"], "MATCHED")
        self.assertEqual(sample["route_equivalence"], "PASS")
        self.assertEqual(sample["gateway_phases"]["admission_wait_ms"], 4)
        self.assertEqual(
            sample["gateway_phases"]["transport_connect_setup_ms"], 3)
        self.assertNotIn("MUST NOT BE COPIED", json.dumps(sample))

        sample["direct"]["upstream_credential_fingerprint"] = "b" * 12
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as stream:
            stream.write(json.dumps(row) + "\n")
            stream.flush()
            _attach_gateway_evidence([sample], stream.name, "requested-model")
        self.assertEqual(sample["route_equivalence"], "INVALID")

    def test_missing_route_identity_is_inconclusive_not_invalid(self):
        sample = {
            "locus_request_id": "pair-locus",
            "direct": {"provider_reported_model": "requested-model"},
            "locus": {"provider_reported_model": "requested-model"},
        }
        with tempfile.NamedTemporaryFile("w", encoding="utf-8") as stream:
            stream.write(json.dumps({
                "incoming_request_id": "pair-locus",
                "physical_attempts": [{"provider": "freeinference"}],
            }) + "\n")
            stream.flush()
            _attach_gateway_evidence([sample], stream.name, "requested-model")
        self.assertEqual(sample["route_equivalence"], "INCONCLUSIVE")

    def test_2xx_without_terminal_event_is_incomplete(self):
        server = _Server()
        server.state.include_terminal = False
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        result = measure(
            f"http://127.0.0.1:{server.server_port}",
            api_key="dummy-key", model="mock-model", prompt="short prompt",
            output_tokens=8)

        self.assertEqual(result["status"], 200)
        self.assertFalse(result["terminal_event_present"])
        self.assertFalse(result["complete"])

    def test_2xx_terminal_without_semantic_output_is_incomplete(self):
        server = _Server()
        server.state.include_semantic_output = False
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        result = measure(
            f"http://127.0.0.1:{server.server_port}",
            api_key="dummy-key", model="mock-model", prompt="short prompt",
            output_tokens=8)

        self.assertEqual(result["status"], 200)
        self.assertTrue(result["terminal_event_present"])
        self.assertIsNone(result["first_output_ms"])
        self.assertFalse(result["complete"])

    def test_finish_reason_is_a_valid_terminal(self):
        server = _Server()
        server.state.terminal_style = "finish_reason"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        result = measure(
            f"http://127.0.0.1:{server.server_port}",
            api_key="dummy-key", model="mock-model", prompt="short prompt",
            output_tokens=8)

        self.assertEqual(result["status"], 200)
        self.assertTrue(result["terminal_event_present"])
        self.assertTrue(result["complete"])

    def test_streaming_request_obeys_absolute_deadline(self):
        server = _Server()
        server.state.chunk_delay_seconds = 0.3
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            thread.join(2)

        self.addCleanup(close_server)
        started = time.monotonic()
        result = measure(
            f"http://127.0.0.1:{server.server_port}",
            api_key="dummy-key", model="mock-model", prompt="short prompt",
            output_tokens=8, timeout_seconds=0.12)

        self.assertEqual(result["status"], 200)
        self.assertFalse(result["complete"])
        self.assertEqual(result["error"], "TimeoutError")
        self.assertLess(time.monotonic() - started, 0.25)


if __name__ == "__main__":
    unittest.main()
