"""Regression coverage for explicit OpenAI Responses incomplete terminals."""

import json
import unittest
import io
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock

from gateway.providers.base import ProviderErrorKind, StreamEventKind
from gateway.providers.openai import OpenAIAdapter


class OpenAIResponsesIncompleteTests(unittest.TestCase):
    def test_max_output_tokens_is_an_incomplete_terminal(self):
        adapter = OpenAIAdapter()
        wire = b"".join([
            b"event: response.created\ndata: {\"type\":\"response.created\"}\n\n",
            b"event: response.in_progress\ndata: {\"type\":\"response.in_progress\"}\n\n",
            b"event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\"}\n\n",
            b"event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\"}\n\n",
            b"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"usage\":{\"input_tokens\":2,\"output_tokens\":64}}}\n\n",
            b"data: [DONE]\n\n",
        ])

        events = list(adapter.interpret_stream([wire]))
        terminals = [event for event in events
                     if event.kind is StreamEventKind.TERMINAL]
        self.assertEqual(len(terminals), 1)
        self.assertTrue(terminals[0].incomplete)
        self.assertEqual(terminals[0].terminal_kind, "response.incomplete")
        self.assertEqual(terminals[0].detail, "max_output_tokens")

    def test_typed_category_is_non_replay_class(self):
        from gateway.runtime.coordinator import _attempt_category
        from gateway.providers.execution import AttemptResult
        from gateway.providers.base import ProviderError, ProviderTarget

        result = AttemptResult(
            adapter_name="openai", target=ProviderTarget("https://example.test"),
            request=None, status=200, error=ProviderError(
                kind=ProviderErrorKind.INCOMPLETE_RESPONSE,
                message="upstream response incomplete: max_output_tokens"),
            terminal_incomplete=True,
        )
        self.assertEqual(_attempt_category(result), "incomplete_response")

    def test_unknown_incomplete_reason_is_bounded_and_whitelisted(self):
        terminal = [event for event in OpenAIAdapter().interpret_stream([
            b'event: response.incomplete\ndata: {"type":"response.incomplete","response":{"incomplete_details":{"reason":"secret-provider-text"}}}\n\n'
        ]) if event.kind is StreamEventKind.TERMINAL]
        self.assertEqual(len(terminal), 1)
        self.assertEqual(terminal[0].detail, "unknown")

    def test_response_failed_remains_a_terminal_failure(self):
        terminal = [event for event in OpenAIAdapter().interpret_stream([
            b'event: response.failed\ndata: {"type":"response.failed","response":{"status":"failed"}}\n\n'
            b'data: [DONE]\n\n'
        ]) if event.kind is StreamEventKind.TERMINAL]
        self.assertEqual(len(terminal), 1)
        self.assertTrue(terminal[0].incomplete)
        self.assertEqual(terminal[0].terminal_kind, "response.failed")


class ResponsesHandlerIntegrationTests(unittest.TestCase):
    """Exercise response.incomplete through the real handler and relay."""

    def setUp(self):
        from tests.contract.security.test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())

    @classmethod
    def setUpClass(cls):
        class Upstream(BaseHTTPRequestHandler):
            hits = 0
            mode = "incomplete"

            def do_POST(self):  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                self.rfile.read(length)
                type(self).hits += 1
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                if type(self).mode == "complete":
                    events = [
                        ("response.created", {"type": "response.created"}),
                        ("response.in_progress", {"type": "response.in_progress"}),
                        ("response.output_item.added", {"type": "response.output_item.added"}),
                        ("response.output_item.done", {"type": "response.output_item.done"}),
                        ("response.completed", {"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 2, "output_tokens": 64}}}),
                    ]
                else:
                    events = [
                        ("response.created", {"type": "response.created"}),
                        ("response.in_progress", {"type": "response.in_progress"}),
                        ("response.output_item.added", {"type": "response.output_item.added"}),
                        ("response.output_item.done", {"type": "response.output_item.done"}),
                        ("response.incomplete", {"type": "response.incomplete", "response": {"status": "incomplete", "incomplete_details": {"reason": "max_output_tokens"}, "usage": {"input_tokens": 2, "output_tokens": 64}}}),
                    ]
                for event, payload in events:
                    self.wfile.write(("event: %s\ndata: %s\n\n" % (
                        event, json.dumps(payload))).encode())
                self.wfile.flush()

            def log_message(self, *args):
                pass

        cls.upstream = HTTPServer(("127.0.0.1", 0), Upstream)
        cls.handler = Upstream
        thread = threading.Thread(target=cls.upstream.serve_forever, daemon=True)
        thread.start()
        cls.url = "http://127.0.0.1:%d" % cls.upstream.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.upstream.shutdown()
        cls.upstream.server_close()

    def test_incomplete_response_does_not_complete_or_penalize_health(self):
        import dataclasses
        import fi_gateway
        from fi_gateway import GatewayHandler
        from gateway.providers.openai import OpenAIAdapter
        from gateway.providers.base import TransportPolicy
        from gateway.runtime.composition import build_runtime, publish_runtime_to_handler, Runtime
        from tests.integration.gateway.test_gateway_runtime_cutover_live import LiveCutoverAdapter

        self.handler.hits = 0
        self.handler.mode = "incomplete"
        from tests.integration.gateway.test_gateway_runtime_cutover_live import _PUBLISHED_ATTRS
        saved_attrs = {name: getattr(GatewayHandler, name, None)
                       for name in _PUBLISHED_ATTRS}
        for name, value in saved_attrs.items():
            self.addCleanup(setattr, GatewayHandler, name, value)

        class LoopbackResponsesAdapter(LiveCutoverAdapter):
            def capabilities(self):
                return OpenAIAdapter().capabilities()

            def interpret_stream(self, chunks):
                yield from OpenAIAdapter().interpret_stream(chunks)

            def stream_terminal_kinds(self):
                return OpenAIAdapter().stream_terminal_kinds()

            def transport_policy(self):
                return TransportPolicy(allow_http=True)

        config = fi_gateway.GatewayConfig(
            upstream=self.url, log_enabled=False,
            long_failure_threshold=1, circuit_breaker_threshold=1,
            max_retries_small=4)
        runtime = build_runtime(config, source="test")
        adapter = LoopbackResponsesAdapter()
        generation = dataclasses.replace(
            runtime.generation, provider_adapter=adapter,
            environment_adapters={
                key: adapter for key in
                (runtime.generation.environment_adapters or {})})
        published_runtime = Runtime(
            generation=generation, manager=runtime.manager,
            audit_log=runtime.audit_log)
        publish_runtime_to_handler(published_runtime, GatewayHandler)
        for controller in (getattr(GatewayHandler, "admission_controllers", {}) or {}).values():
            self.addCleanup(controller.close)
        GatewayHandler.log_file_handle = io.StringIO()
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        from gateway.runtime.application import GatewayApplication
        server.application = GatewayApplication(runtime=published_runtime)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        completed_logs = []
        original_complete_log = GatewayHandler._complete_request_log
        self.addCleanup(setattr, GatewayHandler, "_complete_request_log",
                        original_complete_log)
        GatewayHandler._complete_request_log = lambda self, entry, **kwargs: (
            completed_logs.append(entry), original_complete_log(self, entry))[1]
        import urllib.request
        request = urllib.request.Request(
            "http://127.0.0.1:%d/responses" % server.server_address[1],
            data=json.dumps({"model": "m", "input": "hello",
                             "stream": True}).encode(),
            headers={"Content-Type": "application/json",
                     "X-FI-Local-Client": "test"}, method="POST")
        try:
            response = urllib.request.urlopen(request, timeout=10)
            status, body = response.status, response.read()
        except urllib.error.HTTPError as error:
            status, body = error.code, error.read()
        self.assertEqual(status, 200, body.decode("utf-8", "replace")
                         + " / logs=" + repr([(getattr(item, "error", ""),
                                               getattr(item, "gateway_error_code", ""))
                                              for item in completed_logs]))
        self.assertIn(b"response.incomplete", body)
        self.assertEqual(self.handler.hits, 1)
        self.assertEqual(len(completed_logs), 1)
        entry = completed_logs[0]
        self.assertEqual(entry.gateway_error_code,
                         "UPSTREAM_RESPONSE_INCOMPLETE")
        self.assertEqual(entry.failure_category, "incomplete_response")
        self.assertEqual(entry.physical_attempt_count, 1)
        self.assertEqual(entry.http_status, 200)
        self.assertTrue(entry.terminal_event_present)
        self.assertTrue(entry.body_finished)
        self.assertEqual(entry.final_gateway_outcome, "upstream_incomplete")
        self.assertEqual(entry.upstream_outcome, "incomplete")
        self.assertEqual(entry.retry_decision, "no_retry_incomplete")
        self.assertEqual(entry.actual_output_tokens, 64)
        # The request was executed once and remained incomplete. Its
        # circuit threshold is one: no terminal health failure is allowed
        # to open the circuit on a successful HTTP 200.
        for controller in (getattr(GatewayHandler, "admission_controllers", {}) or {}).values():
            status_view = controller.get_status()
            self.assertNotIn("OPEN", str(status_view.get("health_state", "")).upper())
            self.assertEqual(status_view.get("active_upstream"), 0)
            self.assertEqual(status_view.get("queued"), 0)
            self.assertEqual(status_view.get("accounting_anomalies"), 0)

        self.handler.mode = "complete"
        complete_request = urllib.request.Request(
            request.full_url,
            data=json.dumps({"model": "m", "input": "hello",
                             "stream": True}).encode(),
            headers={"Content-Type": "application/json",
                     "X-FI-Local-Client": "test"}, method="POST")
        complete_response = urllib.request.urlopen(
            complete_request, timeout=10)
        complete_status = complete_response.status
        complete_body = complete_response.read()
        self.assertEqual(complete_status, 200)
        self.assertIn(b"response.completed", complete_body)
        self.assertEqual(self.handler.hits, 2)
        self.assertEqual(len(completed_logs), 2)
        self.assertEqual(completed_logs[1].final_gateway_outcome, "success")
        self.assertTrue(completed_logs[1].terminal_event_present)

    def test_completed_responses_terminal_remains_complete(self):
        adapter = OpenAIAdapter()
        events = list(adapter.interpret_stream([
            b'event: response.completed\ndata: {"type":"response.completed","response":{"status":"completed"}}\n\n'
        ]))
        terminal = [event for event in events
                    if event.kind is StreamEventKind.TERMINAL]
        self.assertEqual(len(terminal), 1)
        self.assertFalse(terminal[0].incomplete)


if __name__ == "__main__":
    unittest.main()
