"""Wave 6 R9/R10: SSE integrity, disconnects, timeouts, truncation.

Proves through the real gateway: streamed events arrive intact and in
order; a mid-stream downstream disconnect terminates the relay without a
replay and without leaking the credential lease; an idle upstream fails
closed with exactly one dispatch; a truncated SSE stream after commit
delivers the prefix and never replays.
"""

from __future__ import annotations

import http.client
import json
import os
import select
import socket
import struct
import threading
import time
import unittest
import sys
from unittest import mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "benchmarks"))

from verify._harness import running_upstream
from compare_fi_latency import measure as measure_fi_latency
from tests.integration.gateway.test_gateway_integration_phase25 import (
    CLIENT_SECRET,
    GatewayFixture,
    _AUTH,
    _base_config,
    _controllers_for,
)

from fi_gateway import GatewayHandler
from gateway.credentials.manager import CredentialManager


UPSTREAM_SECRET = "upstream-secret-r9-stream-001"
ENV = "freeinference"

EVENTS = [
    b'event: message_start\ndata: {"type":"message_start"}\n\n',
    b'event: content_block_delta\ndata: {"delta":{"text":"hel"}}\n\n',
    b'event: content_block_delta\ndata: {"delta":{"text":"lo"}}\n\n',
    b'event: message_stop\ndata: {"type":"message_stop"}\n\n',
]


def sse_responder(hit, handler):
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Cache-Control", "no-cache")
    handler.end_headers()
    for event in EVENTS:
        handler.wfile.write(event)
    handler.wfile.flush()
    return None


def _gateway_release_state(gateway) -> str:
    """Content-free state of the resources a streamed request still holds.

    Counts, booleans and pool positions only: never a secret, never a
    prompt, never response content. This is the teardown's answer to
    "which resource remains active".
    """
    server = getattr(gateway, "server", None)
    if server is None:
        return "server=stopped"
    thread = getattr(gateway, "_thread", None)
    try:
        snapshot = dict(server.worker_pool_snapshot)
    except Exception:
        snapshot = {}
    return "server_thread_alive=%s worker_pool=%r" % (
        bool(thread.is_alive()) if thread else "unknown",
        {key: snapshot.get(key) for key in (
            "active", "inflight", "waiting_for_worker", "active_ingress",
            "waiting_ingress", "saturated", "overload_rejections")})


class LiveStreamingTests(unittest.TestCase):
    def _start(self, upstream, *, adapter=None,
               adapter_terminal_detection=False, **config_overrides):
        config = _base_config(upstream.url, **_AUTH, **config_overrides)
        controllers = _controllers_for(config, {ENV: upstream.url})
        self.manager = CredentialManager()
        self.record = self.manager.register(
            ENV, ENV, UPSTREAM_SECRET, actor="op")
        gateway = GatewayFixture(
            config, controllers=controllers, manager=self.manager,
            adapter=adapter,
            adapter_terminal_detection=adapter_terminal_detection).start()
        self.addCleanup(gateway.stop)
        self.gateway = gateway
        return gateway

    def tearDown(self):
        if not hasattr(self, "manager"):
            return
        # The gateway fixture is STILL RUNNING here (cleanups run after
        # tearDown), so a handler that is settling can still release its
        # lease. A bounded settle window removes the observation race
        # without weakening the assertion: a lease still held after the
        # window fails, and the failure reports WHAT is still held.
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if self.manager.inflight_count(
                    self.record.credential_id, self.record.version) == 0:
                return
            time.sleep(0.01)
        inflight = self.manager.inflight_count(
            self.record.credential_id, self.record.version)
        raise AssertionError(
            "credential lease not released: inflight=%d credential=%s "
            "version=%d after %.2fs; %s"
            % (inflight, self.record.credential_id, self.record.version, 2.0,
               _gateway_release_state(getattr(self, "gateway", None))))

    def _stream_body(self):
        return json.dumps(
            {"model": "m", "messages": [{"role": "user", "content": "hi"}],
             "stream": True}).encode()

    def test_sse_events_arrive_intact_and_in_order(self):
        with running_upstream(sse_responder) as upstream:
            gateway = self._start(upstream)
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 200, body[:300])
            positions = [body.index(event) for event in EVENTS]
            self.assertEqual(positions, sorted(positions))
            for event in EVENTS:
                self.assertIn(event, body)
            self.assertEqual(upstream.hit_count(), 1)

    def test_muse_correlation_headers_are_log_only_and_bounded(self):
        with running_upstream(sse_responder) as upstream:
            gateway = self._start(upstream)
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body(),
                {"X-Muse-Instance-ID": "instance-1",
                 "X-Muse-Session-ID": "01ABCDEF-1234",
                 "X-Muse-Thread-ID": "thread-1",
                 "X-Muse-Turn-ID": "turn-2",
                 "X-Muse-Request-Kind": "continuation",
                 "X-Request-ID": "muse-correlation"})
            self.assertEqual(status, 200, body[:300])
            row = next(x for x in gateway.log_entries()
                       if x.get("incoming_request_id") == "muse-correlation")
            self.assertEqual(row["muse_instance_id"], "instance-1")
            self.assertEqual(row["muse_session_id"], "01ABCDEF-1234")
            self.assertEqual(row["muse_thread_id"], "thread-1")
            self.assertEqual(row["muse_turn_id"], "turn-2")
            self.assertEqual(row["muse_request_kind"], "continuation")
            self.assertEqual(row["client_identity_mode"], "authenticated")
            self.assertNotEqual(row["muse_session_id"], row["credential_id"])

    def test_sse_terminal_seen_then_downstream_rst_is_not_end_to_end_success(self):
        release_upstream = threading.Event()

        def completed_then_hold(_hit, handler):
            events = [
                ("response.created", {"type": "response.created",
                                      "response": {"id": "r", "status": "in_progress"}}),
                ("response.output_text.delta", {
                    "type": "response.output_text.delta", "output_index": 0,
                    "content_index": 0, "delta": "OK"}),
                ("response.completed", {"type": "response.completed",
                                        "response": {"id": "r", "status": "completed",
                                                     "output": []}}),
            ]
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            for name, event in events:
                handler.wfile.write(
                    b"event: " + name.encode() + b"\n"
                    b"data: " + json.dumps(event, separators=(",", ":")).encode()
                    + b"\n\n")
            handler.wfile.flush()
            release_upstream.wait(timeout=8)
            return None

        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(completed_then_hold) as upstream:
                from gateway.providers.freeinference import FreeInferenceAdapter
                gateway = self._start(
                    upstream, adapter=FreeInferenceAdapter(),
                    adapter_terminal_detection=True)
                conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=5)
                body = json.dumps({
                    "model": "MiniMax-M3.1-Flash", "input": "Reply OK.",
                    "stream": True,
                }).encode()
                conn.request("POST", "/v1/responses", body=body, headers={
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "X-Request-ID": "terminal-client-rst",
                })
                sock = conn.sock
                response = conn.getresponse()
                self.assertEqual(response.status, 200)
                received = b""
                deadline = time.monotonic() + 5
                while b"event: response.completed" not in received:
                    if time.monotonic() >= deadline:
                        self.fail("terminal SSE event was not delivered")
                    chunk = response.read1(4096)
                    if not chunk:
                        self.fail("stream ended before terminal event")
                    received += chunk
                self.assertIn(b"event: response.completed", received)
                self.assertIsNotNone(sock)
                sock.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                sock.close()
                conn.close()
                release_upstream.set()
                entries = []
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    entries = [x for x in gateway.log_entries()
                               if x.get("incoming_request_id") == "terminal-client-rst"]
                    if entries:
                        break
                    time.sleep(0.05)
                self.assertEqual(len(entries), 1)
                row = entries[0]
                self.assertTrue(row["terminal_event_present"])
                self.assertIn(
                    row["final_gateway_outcome"], {"success", "client_disconnected"})
                if row["final_gateway_outcome"] == "client_disconnected":
                    self.assertEqual(row["downstream_outcome"], "disconnected")
                    self.assertEqual(
                        row["delivery_evidence"],
                        "upstream_terminal_seen_downstream_disconnected")
                else:
                    self.assertEqual(
                        row["delivery_evidence"],
                        "upstream_terminal_and_gateway_write_complete")
                self.assertNotIn("end_to_end", row["delivery_evidence"])

    def test_structured_openai_tool_call_survives_gateway_stream(self):
        """Structured tool calls are relayed; textual markup is never parsed."""
        tool_delta_name = {
            "id": "chatcmpl-tool-1",
            "choices": [{
                "index": 0,
                "delta": {"tool_calls": [{
                    "index": 0,
                    "id": "call_write_todos_1",
                    "type": "function",
                    "function": {
                        "name": "write_",
                        "arguments": '{"todos":['
                    },
                }]},
                "finish_reason": None,
            }],
        }
        tool_terminal = {
            "id": "chatcmpl-tool-1",
            "choices": [{"index": 0, "delta": {},
                         "finish_reason": "tool_calls"}],
        }
        tool_delta_arguments = {
            "id": "chatcmpl-tool-1",
            "choices": [{
                "index": 0,
                "delta": {"tool_calls": [{
                    "index": 0,
                    "function": {
                        "name": "todos",
                        "arguments": '{"content":"inspect"}]}'
                    },
                }]},
                "finish_reason": None,
            }],
        }
        frames = [
            b"data: " + json.dumps(event, separators=(",", ":"))
            .encode() + b"\n\n"
            for event in (tool_delta_name, tool_delta_arguments, tool_terminal)
        ] + [b"data: [DONE]\n\n"]

        def structured_tool_sse(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            for frame_number, frame in enumerate(frames):
                for offset in range(0, len(frame), 11):
                    handler.wfile.write(frame[offset:offset + 11])
                    handler.wfile.flush()
                if frame_number == 0:
                    # Give precommit time to receive the first structured
                    # tool delta before arguments and terminal are available.
                    time.sleep(0.25)
            return None

        request_tools = [{
            "type": "function",
            "function": {
                "name": "write_todos",
                "description": "Write the task checklist",
                "parameters": {"type": "object", "properties": {
                    "todos": {"type": "array"}}, "required": ["todos"]},
            },
        }]
        with mock.patch.dict(os.environ, {
                "FI_GW_PRECOMMIT_BEST_EFFORT": "0"}), \
                running_upstream(structured_tool_sse) as upstream:
            gateway = self._start(upstream)
            payload = json.loads(self._stream_body())
            payload["model"] = "MiniMax-M3.1-Flash"
            payload["tools"] = request_tools
            payload["tool_choice"] = "auto"
            status, _headers, body = gateway.post(
                "/v1/chat/completions", json.dumps(payload).encode(),
                {"Accept": "text/event-stream"})

            self.assertEqual(status, 200, body[:500])
            upstream_hit = upstream.hits.snapshot()[0]
            sent_payload = json.loads(upstream_hit["body"])
            self.assertEqual(sent_payload["tools"], request_tools)
            self.assertEqual(sent_payload["tool_choice"], "auto")
            self.assertIn(b'"tool_calls"', body)
            self.assertIn(b'"name":"write_"', body)
            self.assertIn(b'"name":"todos"', body)
            self.assertIn(b'"arguments":"{\\"todos\\":["', body)
            self.assertIn(
                b'"arguments":"{\\"content\\":\\"inspect\\"}]}"', body)
            self.assertIn(b'"finish_reason":"tool_calls"', body)
            self.assertIn(b"data: [DONE]", body)
            self.assertTrue(all(frame in body for frame in frames))
            row = gateway.log_entries()[0]
            self.assertEqual(
                row["stream_diagnostics"]["tool_event_count"], 2)
            self.assertLess(row["physical_attempts"][0]["precommit_hold_ms"],
                            1000)  # load-tolerant; gate limits are structural

    def test_tool_call_delta_without_terminal_is_not_complete(self):
        frame = (
            b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,'
            b'"id":"call-1","type":"function","function":'
            b'{"name":"write_todos","arguments":"{}"}}]},'
            b'"finish_reason":null}]}\n\n')

        def tool_delta_then_disconnect(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(frame)
            handler.wfile.flush()
            handler.close_connection = True
            try:
                handler.connection.shutdown(2)
            except OSError:
                pass

        with running_upstream(tool_delta_then_disconnect) as upstream:
            gateway = self._start(upstream)
            payload = json.loads(self._stream_body())
            payload["tools"] = [{
                "type": "function", "function": {
                    "name": "write_todos", "parameters": {"type": "object"},
                },
            }]
            status, _headers, body = gateway.post(
                "/v1/chat/completions", json.dumps(payload).encode(),
                {"Accept": "text/event-stream",
                 "X-Request-ID": "tool-without-terminal"})
            self.assertEqual(status, 200, body[:500])
            self.assertIn(b'"tool_calls"', body)
            self.assertNotIn(b"[DONE]", body)
            row = next(item for item in gateway.log_entries()
                       if item.get("incoming_request_id")
                       == "tool-without-terminal")
            self.assertEqual(
                row["stream_diagnostics"]["tool_event_count"], 1)
            self.assertFalse(row["terminal_event_present"])
            self.assertNotEqual(row["final_gateway_outcome"], "success")
            self.assertEqual(upstream.hit_count(), 1)

    def test_textual_tool_markup_is_not_structured_tool_evidence(self):
        """Markup emitted as answer text must never become a tool call."""
        from gateway.streaming_semantics import _payload_has_tool

        payload = {"choices": [{"delta": {
            "content": "<minimax><tool_call>write_todos({})</tool_call></minimax>"
        }}]}
        self.assertFalse(_payload_has_tool(payload))

        from gateway.providers.base import StreamEventKind
        from gateway.providers.freeinference import FreeInferenceAdapter
        events = list(FreeInferenceAdapter().interpret_stream([
            b"data: " + json.dumps(payload).encode() + b"\n\n",
            b"data: [DONE]\n\n",
        ]))
        self.assertIn(StreamEventKind.TEXT_DELTA,
                      [event.kind for event in events])
        self.assertNotIn(StreamEventKind.TOOL_CALL_DELTA,
                         [event.kind for event in events])

    def test_textual_tool_markup_is_relayed_as_text_without_tool_event(self):
        markup = (
            "<minimax><tool_call>write_todos({})</tool_call></minimax>")

        def textual_markup_sse(_hit, handler):
            events = [
                {"choices": [{"delta": {"content": markup},
                              "finish_reason": None}]},
                {"choices": [{"delta": {}, "finish_reason": "stop"}]},
            ]
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            for event in events:
                handler.wfile.write(
                    b"data: " + json.dumps(event, separators=(",", ":"))
                    .encode() + b"\n\n")
                if not event.get("choices", [{}])[0].get("finish_reason"):
                    time.sleep(0.25)
            handler.wfile.write(b"data: [DONE]\n\n")
            handler.wfile.flush()
            return None

        with mock.patch.dict(os.environ, {
                "FI_GW_PRECOMMIT_BEST_EFFORT": "0"}), \
                running_upstream(textual_markup_sse) as upstream:
            gateway = self._start(upstream)
            payload = json.loads(self._stream_body())
            payload["model"] = "MiniMax-M3.1-Flash"
            status, _headers, body = gateway.post(
                "/v1/chat/completions", json.dumps(payload).encode(),
                {"Accept": "text/event-stream"})

            self.assertEqual(status, 200, body[:500])
            self.assertIn(markup.encode(), body)
            self.assertIn(b"data: [DONE]", body)
            row = gateway.log_entries()[0]
            self.assertEqual(
                row["stream_diagnostics"]["tool_event_count"], 0)
            self.assertGreater(
                row["physical_attempts"][0]["precommit_hold_ms"], 150)

    def test_responses_stream_records_semantic_text_tool_and_terminal(self):
        """Current Responses path correlates output and terminal evidence."""
        def responses_sse(hit, handler):
            request = json.loads(hit["body"])
            if request.get("tools"):
                semantic = {
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {
                        "id": "fc_1", "type": "function_call",
                        "name": "write_todos",
                        "arguments": ""
                    },
                }
                semantic_type = semantic["type"]
                semantic_events = [
                    (semantic_type, semantic),
                    ("response.function_call_arguments.delta", {
                        "type": "response.function_call_arguments.delta",
                        "item_id": "fc_1", "delta": '{"todos":[',
                    }),
                    ("response.function_call_arguments.delta", {
                        "type": "response.function_call_arguments.delta",
                        "item_id": "fc_1",
                        "delta": '{"content":"inspect"}]}',
                    }),
                ]
            else:
                semantic = {
                    "type": "response.output_text.delta",
                    "output_index": 0, "content_index": 0,
                    "delta": "OK",
                }
                semantic_type = semantic["type"]
                semantic_events = [(semantic_type, semantic)]
            events = [
                ("response.created", {
                    "type": "response.created",
                    "response": {"id": "resp_local", "status": "in_progress"},
                }),
                *semantic_events,
                ("response.completed", {
                    "type": "response.completed",
                    "response": {"id": "resp_local", "status": "completed",
                                  "output": []},
                }),
            ]
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            frames = [
                b"event: " + event_type.encode() + b"\n"
                b"data: " + json.dumps(event, separators=(",", ":"))
                .encode() + b"\n\n"
                for event_type, event in events
            ]
            for frame in frames:
                for offset in range(0, len(frame), 13):
                    handler.wfile.write(frame[offset:offset + 13])
                    handler.wfile.flush()
            handler.wfile.flush()
            return None

        tool_spec = [{
            "type": "function",
            "name": "write_todos",
            "description": "Write a todo list",
            "parameters": {"type": "object", "properties": {
                "todos": {"type": "array"}}},
        }]
        with mock.patch.dict(os.environ, {"FI_GW_ALLOW_LOOPBACK_HTTP": "1"}):
            with running_upstream(responses_sse) as upstream:
                from gateway.providers.freeinference import FreeInferenceAdapter
                gateway = self._start(
                    upstream, adapter=FreeInferenceAdapter(),
                    adapter_terminal_detection=True)
                common = {"model": "MiniMax-M3.1-Flash", "stream": True,
                          "input": "run tool or answer", "max_output_tokens": 32}
                for request_id, tools in (("response-text", None),
                                          ("response-tool", tool_spec)):
                    payload = dict(common)
                    if tools:
                        payload["tools"] = tools
                    status, _headers, body = gateway.post(
                        "/v1/responses", json.dumps(payload).encode(),
                        {"Accept": "text/event-stream",
                         "X-Request-ID": request_id})
                    self.assertEqual(
                        status, 200,
                        {"body": body[:400], "upstream_hits": upstream.hit_count(),
                         "log": [{key: row.get(key) for key in (
                             "http_status", "gateway_error_code", "failure_category",
                             "upstream_status", "transport_diagnostic",
                             "final_gateway_outcome")}
                             for row in gateway.log_entries()]})
                    self.assertIn(b"event: response.completed", body)
                    row = next(
                        row for row in gateway.log_entries()
                        if row.get("incoming_request_id") == request_id)
                    attempt = row["physical_attempts"][0]
                    self.assertIsNotNone(
                        attempt["first_answer_or_tool_latency_ms"],
                        {"attempt": {key: attempt.get(key) for key in (
                            "provider", "adapter", "terminal_event_present",
                            "body_finished", "first_answer_or_tool_latency_ms")},
                         "stream": row.get("stream_diagnostics")})
                    self.assertTrue(
                        attempt["terminal_event_present"],
                        {"attempt": {key: attempt.get(key) for key in (
                            "provider", "upstream_status", "terminal_event_present",
                            "body_finished", "error", "first_answer_or_tool_latency_ms")},
                         "stream": row.get("stream_diagnostics")})
                    self.assertTrue(attempt["body_finished"])
                    if tools:
                        self.assertEqual(
                            row["stream_diagnostics"]["tool_event_count"], 3)
                        self.assertIn(b"write_todos", body)
                        self.assertIn(
                            b"response.function_call_arguments.delta", body)
                        self.assertIn(b'{\\"todos\\":[', body)
                        self.assertIn(
                            b'{\\"content\\":\\"inspect\\"}]}', body)
                        self.assertEqual(
                            json.loads(upstream.hits.snapshot()[-1]["body"])["tools"],
                            tools)
                    else:
                        self.assertGreaterEqual(
                            row["stream_diagnostics"]["semantic_event_count"], 1)
                        self.assertIn(b'"delta":"OK"', body)

    def test_latency_helper_compares_direct_mock_with_real_locus_handler(self):
        def chat_sse(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n"
            )
            handler.wfile.flush()
            return None

        with running_upstream(chat_sse) as upstream:
            gateway = self._start(upstream)
            common = {
                "model": "m", "prompt": "hi", "output_tokens": 8,
            }
            direct = measure_fi_latency(
                upstream.url, api_key="dummy-upstream-key", **common)
            through_locus = measure_fi_latency(
                gateway.url, api_key="", gateway_key=CLIENT_SECRET,
                request_id="latency-qualification", **common)
            self.assertEqual(direct["status"], 200)
            self.assertEqual(through_locus["status"], 200)
            self.assertIsNotNone(direct["first_output_ms"])
            self.assertIsNotNone(through_locus["first_output_ms"])
            self.assertEqual(upstream.hit_count(), 2)
            attempts = gateway.log_entries()[0]["physical_attempts"]
            self.assertEqual(len(attempts), 1)
            attempt = attempts[0]
            from gateway.security.secrets import credential_fingerprint
            from gateway.observability.logentry import opaque_credential_reference
            self.assertEqual(attempt["upstream_credential_mode"], "managed")
            self.assertEqual(
                attempt["upstream_credential_reference"],
                opaque_credential_reference(self.record.credential_id))
            self.assertEqual(
                attempt["upstream_credential_version_reference"],
                opaque_credential_reference(
                    self.record.credential_id, self.record.version))
            self.assertEqual(
                attempt["upstream_credential_fingerprint"],
                credential_fingerprint(UPSTREAM_SECRET))
            self.assertNotIn("credential_id", attempt)
            self.assertEqual(attempt["served_model"], "")
            for field in (
                    "header_latency_ms", "first_upstream_byte_latency_ms",
                    "first_answer_or_tool_latency_ms",
                    "first_downstream_commit_latency_ms", "precommit_hold_ms",
                    "gateway_parse_cpu_ms", "downstream_write_block_ms"):
                self.assertIsNotNone(attempt[field], field)
                self.assertGreaterEqual(attempt[field], 0, field)
            for field in (
                    "transport_connect_setup_ms",
                    "transport_request_write_ms",
                    "transport_response_headers_wait_ms"):
                self.assertIsNotNone(attempt[field], field)
                self.assertGreaterEqual(attempt[field], 0, field)
            self.assertFalse(attempt["transport_connection_reused"])
            measured_transport = sum(
                attempt[field] for field in (
                    "transport_connect_setup_ms",
                    "transport_request_write_ms",
                    "transport_response_headers_wait_ms"))
            self.assertLessEqual(
                measured_transport, attempt["header_latency_ms"] + 5.0)
            self.assertLessEqual(
                attempt["first_upstream_byte_latency_ms"],
                attempt["first_answer_or_tool_latency_ms"])
            self.assertLessEqual(
                attempt["first_answer_or_tool_latency_ms"],
                attempt["first_downstream_commit_latency_ms"])
            self.assertAlmostEqual(
                attempt["semantic_output_to_commit_ms"],
                attempt["first_downstream_commit_latency_ms"]
                - attempt["first_answer_or_tool_latency_ms"],
                delta=0.001)

    def test_precommit_delay_is_measured_after_short_answer_before_terminal(self):
        """Expose legitimate short-answer hold time on the real HTTP path."""
        terminal_delay = 0.25
        # The upstream holds the terminal for a quarter second. The
        # client must not see the ANSWER before that: the hold is
        # measured from the client's own clock, so it does not depend on
        # how the gateway happened to be scheduled.
        hold_floor_ms = terminal_delay * 1000 - 50

        def short_answer_then_terminal(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n')
            handler.wfile.flush()
            time.sleep(terminal_delay)
            handler.wfile.write(
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n")
            handler.wfile.flush()

        with running_upstream(short_answer_then_terminal) as upstream:
            gateway = self._start(upstream)
            measured = measure_fi_latency(
                gateway.url, api_key="", gateway_key=CLIENT_SECRET,
                request_id="precommit-short-answer", model="m", prompt="hi",
                output_tokens=8)
            attempt = gateway.log_entries()[0]["physical_attempts"][0]

            self.assertEqual(measured["status"], 200, measured)
            self.assertIsNotNone(measured["first_output_ms"])
            # The provider exposes the short answer before terminal; strict
            # precommit holds it until terminal. This is an observed Locus
            # delay, distinct from provider generation time.
            #
            # The hold is asserted where it is LOAD-ROBUST: the CLIENT
            # sees no answer before the terminal arrives, and the
            # downstream commit cannot precede it either. The gateway's
            # OWN upstream timings are stamped when the relay loop
            # processes a chunk, so a relay that is descheduled
            # compresses (or stretches) the observed gap: those fields
            # are evidence of what the relay SAW, not a contract, and
            # they are checked for consistency rather than for a
            # particular duration.
            self.assertGreaterEqual(
                measured["first_output_ms"], hold_floor_ms, measured)
            self.assertGreaterEqual(
                attempt["first_downstream_commit_latency_ms"],
                hold_floor_ms, attempt)
            self.assertAlmostEqual(
                attempt["semantic_output_to_commit_ms"],
                attempt["first_downstream_commit_latency_ms"]
                - attempt["first_answer_or_tool_latency_ms"],
                delta=0.001)
            for field in ("semantic_output_to_commit_ms",
                          "upstream_body_stream_ms",
                          "max_upstream_chunk_gap_ms",
                          "precommit_hold_ms"):
                self.assertIsNotNone(attempt[field], field)
                self.assertGreaterEqual(attempt[field], 0.0, field)

    def test_precommit_keeps_clean_prefix_held_for_late_stub_evidence(self):
        """A clear first delta cannot rule out a later warmup placeholder."""
        def clean_prefix_then_stub(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"ok "}}]}\n\n')
            handler.wfile.flush()
            time.sleep(0.05)
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":'
                b'"The model is warming up, please wait"}}]}\n\n'
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n")
            handler.wfile.flush()

        with running_upstream(clean_prefix_then_stub) as upstream:
            gateway = self._start(upstream)
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())

            self.assertEqual(status, 503, body[:500])
            self.assertNotIn(b'"content":"ok "', body)
            self.assertNotIn(b"The model is warming up", body)
            self.assertEqual(upstream.hit_count(), 1)

    def test_slow_provider_stream_does_not_stall_other_provider(self):
        """A held SSE on FI must not block OpenRouter's independent slot."""
        from concurrent.futures import ThreadPoolExecutor
        from unittest import mock

        from gateway.admission import SharedAdmissionBudget
        from gateway.credentials.manager import MemoryCredentialStore
        from gateway.providers.binding import bind_provider_adapters
        from gateway.runtime.composition_helpers import (
            build_controllers_for_config, shared_admission_policy_config,
        )

        slow_started = threading.Event()
        release_slow = threading.Event()

        def slow_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n')
            handler.wfile.flush()
            slow_started.set()
            release_slow.wait(timeout=8)
            handler.wfile.write(
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b'data: [DONE]\n\n')
            handler.wfile.flush()
            return None

        fast_body = json.dumps({
            "choices": [{"message": {"role": "assistant", "content": "fast"},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1},
        }).encode()

        def fast_provider(_hit, _handler):
            return (200, {"Content-Type": "application/json",
                          "Content-Length": str(len(fast_body))}, fast_body)

        with running_upstream(slow_provider) as slow_upstream, \
                running_upstream(fast_provider) as fast_upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            config = _base_config(
                slow_upstream.url,
                upstreams={"openrouter": fast_upstream.url},
                **_AUTH,
                max_concurrent_global=2,
                provider_limits={"freeinference": 1, "openrouter": 1},
                environment_providers={
                    "freeinference": "freeinference",
                    "openrouter": "openrouter",
                },
            )
            controllers = build_controllers_for_config(config)
            budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = budget
                budget.register_controller(controller)
            manager = CredentialManager(store=MemoryCredentialStore())
            self.record = manager.register(
                "freeinference", "freeinference", "slow-provider-key")
            self.fast_record = manager.register(
                "openrouter", "openrouter", "fast-provider-key")
            # Keep the shared class teardown assertion active for this
            # multi-provider case as well.
            self.manager = manager
            gateway = GatewayFixture(
                config, controllers=controllers, manager=manager).start()
            self.addCleanup(gateway.stop)
            bind_provider_adapters(GatewayHandler, config)

            slow_payload = self._stream_body()
            fast_payload = json.dumps({
                "model": "m", "messages": [{"role": "user", "content": "hi"}],
            }).encode()
            with ThreadPoolExecutor(max_workers=2) as pool:
                slow_future = pool.submit(
                    gateway.post, "/v1/chat/completions", slow_payload,
                    {"Accept": "text/event-stream"}, 8.0)
                if not slow_started.wait(timeout=3):
                    status, _headers, body = slow_future.result(timeout=6)
                    self.fail(
                        "slow provider never entered its stream: "
                        "status=%s body=%r" % (status, body[:500]))
                fast_future = pool.submit(
                    gateway.post, "/openrouter/v1/chat/completions",
                    fast_payload, None, 3.0)
                fast_status, _headers, fast_response = fast_future.result(timeout=3)
                self.assertEqual(fast_status, 200, fast_response[:300])
                self.assertFalse(slow_future.done(),
                                 "slow stream should still hold its provider slot")
                release_slow.set()
                slow_status, _slow_headers, slow_response = slow_future.result(timeout=5)
                self.assertEqual(slow_status, 200, slow_response[:300])
            self.assertEqual(slow_upstream.hit_count(), 1)
            self.assertEqual(fast_upstream.hit_count(), 1)
            for controller in controllers.values():
                self.assertEqual(controller.get_status()["active_upstream"], 0)
            for record in (self.record, self.fast_record):
                self.assertEqual(manager.inflight_count(
                    record.credential_id, record.version), 0)

    def test_provider_admission_waiters_do_not_block_other_routes(self):
        """A queued route-A waiter must not block a healthy provider B.

        Provider B has free provider, client, and gateway capacity. One active
        A request holds an execution slot and one A admission waiter releases
        ingress; B must reach admission and complete while A is held. This
        guards the bounded ingress/execution split and prevents one provider's
        admission queue from holding up another route.
        """
        from concurrent.futures import ThreadPoolExecutor
        from unittest import mock

        from gateway.admission import SharedAdmissionBudget
        from gateway.credentials.manager import MemoryCredentialStore
        from gateway.providers.binding import bind_provider_adapters
        from gateway.runtime.composition_helpers import (
            build_controllers_for_config, shared_admission_policy_config,
        )

        slow_started = threading.Event()
        release_slow = threading.Event()

        def slow_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n')
            handler.wfile.flush()
            slow_started.set()
            release_slow.wait(timeout=8)
            handler.wfile.write(
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n")
            handler.wfile.flush()
            return None

        def fast_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"fast"}}]}\n\n'
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n")
            handler.wfile.flush()
            return None

        def stream_fast(gateway, body):
            conn = http.client.HTTPConnection(
                "127.0.0.1", gateway.port, timeout=5)
            started = time.monotonic()
            result = {"status": None, "first_output_ms": None,
                      "total_ms": None, "body": bytearray()}
            conn.request(
                "POST", "/openrouter/v1/chat/completions", body=body,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "text/event-stream",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "X-Request-ID": "fast-b1",
                },
            )
            try:
                response = conn.getresponse()
                result["status"] = response.status
                while True:
                    chunk = response.read1(4096)
                    if not chunk:
                        break
                    result["body"].extend(chunk)
                    if (result["first_output_ms"] is None
                            and b'"content":"fast"' in result["body"]):
                        result["first_output_ms"] = (
                            time.monotonic() - started) * 1000
                result["total_ms"] = (time.monotonic() - started) * 1000
                return result
            finally:
                conn.close()

        with running_upstream(slow_provider) as slow_upstream, \
                running_upstream(fast_provider) as fast_upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            config = _base_config(
                slow_upstream.url,
                upstreams={"openrouter": fast_upstream.url},
                **_AUTH,
                max_concurrent_global=3,
                max_concurrent_per_client=4,
                max_inbound_connections=2,
                max_queue_wait_seconds=1.2,
                provider_limits={"freeinference": 1, "openrouter": 1},
                environment_providers={
                    "freeinference": "freeinference",
                    "openrouter": "openrouter",
                },
            )
            controllers = build_controllers_for_config(config)
            budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = budget
                budget.register_controller(controller)
            manager = CredentialManager(store=MemoryCredentialStore())
            self.record = manager.register(
                "freeinference", "freeinference", "slow-provider-key")
            self.fast_record = manager.register(
                "openrouter", "openrouter", "fast-provider-key")
            self.manager = manager
            gateway = GatewayFixture(
                config, controllers=controllers, manager=manager,
                max_workers=2).start()
            self.addCleanup(gateway.stop)
            self.addCleanup(release_slow.set)
            bind_provider_adapters(GatewayHandler, config)

            slow_payload = self._stream_body()
            fast_payload = json.dumps({
                "model": "m", "messages": [{"role": "user", "content": "hi"}],
            }).encode()
            with ThreadPoolExecutor(max_workers=3) as pool:
                slow_future = pool.submit(
                    gateway.post, "/v1/chat/completions", slow_payload,
                    {"Accept": "text/event-stream", "X-Request-ID": "slow-a1"},
                    6.0)
                self.assertTrue(slow_started.wait(timeout=3))

                queued_a = pool.submit(
                    gateway.post, "/v1/chat/completions", slow_payload,
                    {"Accept": "text/event-stream", "X-Request-ID": "slow-a2"},
                    5.0)
                queued_deadline = time.monotonic() + 2.0
                while (controllers["freeinference"].get_status()["queued"] < 1
                       and time.monotonic() < queued_deadline):
                    time.sleep(0.005)
                self.assertEqual(
                    controllers["freeinference"].get_status()["queued"], 1)
                # The queued A waiter has released its INGRESS slot while it
                # waits on the provider controller.
                ingress_deadline = time.monotonic() + 1
                while (gateway.server.active_requests and
                       time.monotonic() < ingress_deadline):
                    time.sleep(0.005)
                self.assertEqual(gateway.server.active_requests, 0)
                from gateway.runtime.server import runtime_capacity_snapshot
                capacity = runtime_capacity_snapshot(
                    gateway.server, controllers)
                worker_pool = capacity["worker_pool"]
                # One request is executing and one handler is parked in A's
                # admission queue. The handler ceiling covers both pools.
                self.assertEqual(worker_pool["available"], True)
                self.assertEqual(worker_pool["limit"], 2)
                self.assertEqual(worker_pool["active"], 1)
                self.assertEqual(worker_pool["waiting_for_worker"], 0)
                self.assertEqual(worker_pool["saturated"], False)
                self.assertEqual(worker_pool["inflight"], 2)
                self.assertEqual(worker_pool["active_ingress"], 0)
                self.assertEqual(worker_pool["handlers"], 2)
                self.assertEqual(worker_pool["overload_rejections"], 0)
                self.assertEqual(
                    capacity["workers_waiting_for_admission"], 1)
                self.assertEqual(
                    capacity["admitted_inflight_streams"], 1)
                self.assertEqual(capacity["admission_queue_depth"], 1)
                route_limits = capacity["admission_limits_by_route"][
                    "freeinference"]
                self.assertEqual(route_limits["route_global"], 3)
                self.assertEqual(route_limits["route_client"], 4)
                self.assertEqual(route_limits["queue_size"], 64)
                self.assertEqual(route_limits["queued_per_client"], 16)
                self.assertEqual(route_limits["shared_global"], 3)
                # The shared gateway, B provider, caller, and B credential
                # all have spare capacity here. Only HTTP workers are full.
                self.assertEqual(
                    budget.snapshot()["gateway_wide"]["active"], 1)
                self.assertEqual(
                    budget.snapshot()["active_by_provider"],
                    {"freeinference": 1})
                self.assertEqual(
                    budget._provider_limit_locked("freeinference"), 1)
                self.assertEqual(
                    budget.snapshot()["active_by_provider"].get(
                        "openrouter", 0), 0)

                # Isolation proof: B (openrouter, free capacity) reaches
                # admission and executes even though A is held. A's queued
                # waiter released ingress, so it cannot hold up B before its
                # route-specific admission decision.
                fast_result = pool.submit(stream_fast, gateway, fast_payload)
                fast_res = fast_result.result(timeout=4)
                self.assertEqual(fast_res["status"], 200, fast_res["body"][:300])
                self.assertIn(b'"content":"fast"', fast_res["body"])
                self.assertIsNotNone(fast_res["first_output_ms"])
                # B completed while A was still held (A1 dispatching and A2
                # still admission-waiting). The operator counters remain
                # truthful and mutually consistent:
                after_b = runtime_capacity_snapshot(gateway.server, controllers)
                self.assertEqual(after_b["worker_pool"]["active"], 1)
                self.assertEqual(after_b["worker_pool"]["saturated"], False)
                self.assertEqual(
                    after_b["workers_waiting_for_admission"], 1)
                self.assertEqual(
                    after_b["admitted_inflight_streams"], 1)
                self.assertEqual(after_b["admission_queue_depth"], 1)
                self.assertFalse(slow_future.done())
                self.assertEqual(
                    controllers["freeinference"].get_status()["queued"], 1)
                self.assertEqual(fast_upstream.hit_count(), 1)

                # Release provider A. Its queued request can then dispatch.
                release_slow.set()
                slow_status, _slow_headers, slow_response = slow_future.result(
                    timeout=4)
                self.assertEqual(slow_status, 200, slow_response[:300])
                queued_status, _headers, queued_body = queued_a.result(timeout=4)
                self.assertEqual(queued_status, 200, queued_body[:300])
                self.assertEqual(slow_upstream.hit_count(), 2)
                self.assertEqual(fast_upstream.hit_count(), 1)

                rows = gateway.log_entries()
                fast_row = next(
                    row for row in rows
                    if row.get("incoming_request_id") == "fast-b1")
                self.assertLess(fast_row["admission_wait_ms"], 1000)  # load-tolerant

            # An account-scoped FI throttle is owned by route A's controller.
            # Route B remains healthy and dispatchable through the same shared
            # server, admission budget, and credential manager.
            controllers["freeinference"].report_429(
                retry_after="30", model="m", scope="account",
                scope_source="header")
            self.assertEqual(
                controllers["freeinference"].get_status()["health_state"],
                "rate_limited")
            self.assertEqual(
                controllers["openrouter"].get_status()["health_state"],
                "healthy")

            fast_after_throttle, _headers, body_after_throttle = gateway.post(
                "/openrouter/v1/chat/completions", fast_payload,
                {"Accept": "text/event-stream",
                 "X-Request-ID": "fast-b-after-a-429"}, 3.0)
            self.assertEqual(fast_after_throttle, 200, body_after_throttle[:300])

            self.assertEqual(slow_upstream.hit_count(), 2)
            self.assertEqual(fast_upstream.hit_count(), 2)
            self.assertEqual(
                budget.snapshot()["gateway_wide"]["active"], 0)
            for controller in controllers.values():
                self.assertEqual(controller.get_status()["active_upstream"], 0)
            for record in (self.record, self.fast_record):
                self.assertEqual(manager.inflight_count(
                    record.credential_id, record.version), 0)

    def test_recorded_admission_limits_fit_source_worker_pool(self):
        """At 24/4/8 limits, one A admission waiter leaves workers for B.

        The two-worker reproducer proves the failure mechanism. This composed
        check uses the recorded global/client/model limits, the source default
        128-worker ceiling, and a slow A stream plus its queued follower to
        qualify a representative low-load mixed-provider case. Under the
        corrected two-pool contract, ``worker_pool_snapshot.active`` counts
        only the ADMITTED request in execution (1), never the admission waiter.
        """
        from concurrent.futures import ThreadPoolExecutor
        from unittest import mock

        from gateway.admission import SharedAdmissionBudget
        from gateway.credentials.manager import MemoryCredentialStore
        from gateway.providers.binding import bind_provider_adapters
        from gateway.runtime.composition_helpers import (
            build_controllers_for_config, shared_admission_policy_config,
        )

        slow_started = threading.Event()
        release_slow = threading.Event()

        def slow_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"slow"}}]}\n\n')
            handler.wfile.flush()
            slow_started.set()
            release_slow.wait(timeout=30)
            handler.wfile.write(
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n")
            handler.wfile.flush()
            return None

        def fast_provider(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content":"fast"}}]}\n\n'
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n")
            handler.wfile.flush()
            return None

        with running_upstream(slow_provider) as slow_upstream, \
                running_upstream(fast_provider) as fast_upstream, \
                mock.patch.dict(os.environ, {
                    "FI_GW_PROVIDER_ADAPTER": "",
                    "FI_GW_SHARED_ADMISSION": "1",
                    "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                    "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                }):
            config = _base_config(
                slow_upstream.url,
                upstreams={"openrouter": fast_upstream.url},
                **_AUTH,
                max_concurrent_global=24,
                max_concurrent_per_client=4,
                max_concurrent_per_model=8,
                max_inbound_connections=128,
                max_queue_size=64,
                max_queued_per_client=16,
                max_queue_wait_seconds=5,
                provider_limits={"freeinference": 1, "openrouter": 1},
                # The A follower queues behind a HELD slow stream, so its
                # relay lives past the shared fixture's ONE-second
                # end-to-end deadline: at it, the deadline timer fires
                # mid-relay and shuts the upstream socket down, which
                # reads back as a clean end of stream and settles the
                # attempt as an uncertain upstream outcome. The deadline
                # must cover the queue wait (a configured 5 s) plus the
                # stream; the queue-visibility, two-pool and fairness
                # assertions are unchanged.
                retry_total_seconds=60,
                environment_providers={
                    "freeinference": "freeinference",
                    "openrouter": "openrouter",
                },
            )
            controllers = build_controllers_for_config(config)
            budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(config))
            for controller in controllers.values():
                controller.shared_budget = budget
                budget.register_controller(controller)
            manager = CredentialManager(store=MemoryCredentialStore())
            self.record = manager.register(
                "freeinference", "freeinference", "slow-provider-key")
            self.fast_record = manager.register(
                "openrouter", "openrouter", "fast-provider-key")
            self.manager = manager
            gateway = GatewayFixture(
                config, controllers=controllers, manager=manager,
                max_workers=128).start()
            self.addCleanup(gateway.stop)
            self.addCleanup(release_slow.set)
            bind_provider_adapters(GatewayHandler, config)
            slow_payload = self._stream_body()
            fast_payload = json.dumps({
                "model": "m", "messages": [{"role": "user", "content": "hi"}],
            }).encode()

            with ThreadPoolExecutor(max_workers=3) as pool:
                try:
                    slow = pool.submit(
                        gateway.post, "/v1/chat/completions", slow_payload,
                        {"Accept": "text/event-stream"}, 30.0)
                    # The client deadlines below are SCHEDULING windows, not
                    # assertions: each one is measured from the POST's start,
                    # so it must cover the admission queue wait (bounded by
                    # max_queue_wait_seconds=5, a configured assertion) plus
                    # the stream itself. On an oversubscribed machine a short
                    # client deadline fires first, the client DISCONNECTS, and
                    # the gateway then correctly refuses to claim an upstream
                    # outcome it can no longer deliver -- which used to be
                    # reported as an unexplained 504 UPSTREAM_OUTCOME_UNCERTAIN
                    # after an upstream 200. The assertions that MEAN
                    # something -- the queue visibility, the two-pool active
                    # count, the recorded limits, and B completing while A's
                    # waiter quota is full -- keep theirs.
                    self.assertTrue(slow_started.wait(timeout=10))
                    queued = pool.submit(
                        gateway.post, "/v1/chat/completions", slow_payload,
                        {"Accept": "text/event-stream"}, 30.0)
                    deadline = time.monotonic() + 2
                    while (controllers["freeinference"].get_status()["queued"] < 1
                           and time.monotonic() < deadline):
                        time.sleep(0.005)
                    self.assertEqual(
                        controllers["freeinference"].get_status()["queued"], 1)
                    capacity = gateway.server.worker_pool_snapshot
                    self.assertEqual(capacity["limit"], 128)
                    # ``active`` counts EXECUTION slots only: the admitted A
                    # request holds one; the queued A follower holds neither
                    # ingress nor execution capacity.
                    self.assertEqual(capacity["active"], 1)
                    self.assertLess(capacity["active"], capacity["limit"])
                    from gateway.runtime.server import runtime_capacity_snapshot
                    capacity_status = runtime_capacity_snapshot(
                        gateway.server, controllers)
                    limits = capacity_status[
                        "admission_limits_by_route"]["freeinference"]
                    self.assertEqual(limits["route_global"], 24)
                    self.assertEqual(limits["route_client"], 4)
                    self.assertEqual(limits["route_model"], 8)
                    self.assertEqual(limits["queue_size"], 64)

                    fast = pool.submit(
                        gateway.post, "/openrouter/v1/chat/completions",
                        fast_payload, {"Accept": "text/event-stream"}, 15.0)
                    fast_status, _headers, fast_body = fast.result(timeout=15)
                    self.assertEqual(fast_status, 200, fast_body[:300])
                    self.assertIn(b'"content":"fast"', fast_body)
                    self.assertFalse(slow.done())
                    release_slow.set()
                    slow_status, _headers, slow_body = slow.result(timeout=30)
                    self.assertEqual(slow_status, 200, slow_body[:300])
                    queued_status, _headers, queued_body = queued.result(timeout=30)
                    self.assertEqual(queued_status, 200, queued_body[:300])
                finally:
                    release_slow.set()
                self.assertEqual(slow_upstream.hit_count(), 2)
            self.assertEqual(fast_upstream.hit_count(), 1)
            worker_deadline = time.monotonic() + 1
            while (gateway.server.active_requests
                   and time.monotonic() < worker_deadline):
                time.sleep(0.005)
            self.assertEqual(gateway.server.active_requests, 0)
            for controller in controllers.values():
                self.assertEqual(controller.get_status()["active_upstream"], 0)

    def test_downstream_disconnect_terminates_without_replay(self):
        # Best-effort precommit forwarding is explicitly opted in here:
        # this test's purpose is disconnect-without-replay (leases,
        # no second dispatch, probe liveness), not stall suppression.
        # The fail-closed default would withhold the unclassified
        # message_start prefix until the stall deadline and terminate
        # 504 pre-commit instead of relaying 200 + prefix promptly.
        # P0-01.4 documents this trade-off; the opt-in selects the
        # legitimate-slow-stream policy for this fixture only.
        import os as _os
        from unittest import mock as _mock
        release = threading.Event()

        def slow_responder(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(EVENTS[0])
            handler.wfile.flush()
            release.wait(timeout=15)
            handler.wfile.write(EVENTS[1])
            handler.wfile.flush()
            return None

        with _mock.patch.dict(
                _os.environ, {"FI_GW_PRECOMMIT_BEST_EFFORT": "1"}), _mock.patch(
                    "gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05):
            with running_upstream(slow_responder) as upstream:
                gateway = self._start(upstream)
                conn = http.client.HTTPConnection(
                    "127.0.0.1", gateway.port, timeout=10)
                conn.request(
                    "POST", "/v1/chat/completions",
                    body=self._stream_body(),
                    headers={"Content-Type": "application/json",
                             "X-FI-Gateway-Credential": CLIENT_SECRET,
                             "Accept": "text/event-stream"},
                )
                response = conn.getresponse()
                self.assertEqual(response.status, 200)
                first = response.read(len(EVENTS[0]))
                self.assertEqual(first, EVENTS[0])
                conn.close()  # downstream goes away mid-stream
                release.set()
                time.sleep(1.0)  # let the relay observe the disconnect
                # The gateway is alive, the upstream saw exactly one
                # dispatch (no replay of the half-delivered stream),
                # leases balanced.
                status, _, body = gateway.post(
                    "/v1/chat/completions",
                    json.dumps(
                        {"model": "m", "messages": []}).encode())
                self.assertEqual(status, 200, body[:200])
                self.assertEqual(
                    upstream.hit_count(), 2)  # 1 stream + 1 probe

    def test_idle_upstream_is_cancelled_promptly_after_client_disconnect(self):
        """A downstream close must interrupt a blocked upstream stream read."""
        import os as _os
        from unittest import mock as _mock

        first = (
            b"event: response.output_text.delta\n"
            b'data: {"type":"response.output_text.delta","delta":"prefix"}\n\n'
        )
        incomplete = (
            b"event: response.output_text.delta\n"
            b'data: {"type":"response.output_text.delta","delta":"still'
        )
        delivered = first + incomplete
        upstream_started = threading.Event()
        upstream_closed = threading.Event()
        upstream_closed_at = []
        release_upstream = threading.Event()

        def first_then_idle(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(delivered)
            handler.wfile.flush()
            upstream_started.set()
            deadline = time.monotonic() + 5
            while not release_upstream.is_set() and time.monotonic() < deadline:
                try:
                    readable, _, _ = select.select(
                        [handler.connection], [], [], 0.05)
                    if readable and handler.connection.recv(
                            1, socket.MSG_PEEK) == b"":
                        upstream_closed_at.append(time.monotonic())
                        upstream_closed.set()
                        return
                except OSError:
                    upstream_closed_at.append(time.monotonic())
                    upstream_closed.set()
                    return

        with _mock.patch.dict(
                _os.environ, {"FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                             "FI_GW_ALLOW_LOOPBACK_HTTP": "1"}), \
                _mock.patch("gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05):
            with running_upstream(first_then_idle) as upstream:
                from gateway.providers.freeinference import FreeInferenceAdapter
                gateway = self._start(
                    upstream, adapter=FreeInferenceAdapter(),
                    adapter_terminal_detection=True,
                    retry_total_seconds=10.0)
                conn = http.client.HTTPConnection(
                    "127.0.0.1", gateway.port, timeout=5)
                body = json.dumps({
                    "model": "MiniMax-M3.1-Flash",
                    "input": "Reply OK.", "stream": True,
                }).encode()
                conn.request(
                    "POST", "/v1/responses",
                    body=body,
                    headers={"Content-Type": "application/json",
                             "X-FI-Gateway-Credential": CLIENT_SECRET,
                             "Accept": "text/event-stream",
                             "X-Request-ID": "idle-disconnect-cancel"},
                )
                response = conn.getresponse()
                self.assertEqual(response.status, 200)
                self.assertTrue(upstream_started.wait(timeout=2))
                time.sleep(0.25)

                disconnected_at = time.monotonic()
                response.close()
                conn.close()
                row = None
                deadline = disconnected_at + 2
                while time.monotonic() < deadline:
                    rows = [x for x in gateway.log_entries()
                            if x.get("incoming_request_id")
                            == "idle-disconnect-cancel"]
                    if rows:
                        row = rows[0]
                        break
                    time.sleep(0.02)
                settled_at = time.monotonic()
                elapsed = settled_at - disconnected_at
                release_upstream.set()

                self.assertIsNotNone(row, "request did not settle after disconnect")
                self.assertLess(elapsed, 5.0)
                self.assertEqual(row.get("final_gateway_outcome"),
                                 "uncertain_outcome")
                self.assertEqual(row.get("cancellation_cause"),
                                 "client_disconnected")
                attempt = row["physical_attempts"][0]
                self.assertEqual(attempt.get("upstream_wait_poll_mode"),
                                 "selectable")
                self.assertGreater(attempt.get("upstream_wait_poll_count", 0), 0)
                self.assertTrue(
                    attempt.get("downstream_disconnect_detected_by_wait_poll"))
                self.assertGreaterEqual(
                    attempt.get("downstream_disconnect_detected_after_attempt_ms"),
                    0)
                self.assertGreaterEqual(
                    attempt.get("disconnect_to_attempt_result_ms"), 0)
                self.assertFalse(row.get("terminal_event_present"))
                self.assertGreaterEqual(row.get("upstream_bytes", 0), len(first))
                self.assertEqual(upstream.hit_count(), 1)
                self.assertTrue(upstream_closed.wait(timeout=1.0))
                self.assertEqual(len(upstream_closed_at), 1)
                self.assertLess(upstream_closed_at[0] - disconnected_at, 5.0)
                self.assertGreaterEqual(upstream_closed_at[0], disconnected_at)
                self.assertLessEqual(upstream_closed_at[0], settled_at)
                self.assertGreaterEqual(
                    settled_at - upstream_closed_at[0], 0.0)
                self.assertEqual(
                    gateway.controllers[ENV].get_status()["active_upstream"], 0)
                self.assertEqual(
                    self.manager.inflight_count(
                        self.record.credential_id, self.record.version), 0)

    def test_active_upstream_stream_is_cancelled_promptly_after_tcp_close(self):
        """A real TCP close also stops an actively producing upstream stream."""
        import os as _os
        from unittest import mock as _mock

        started = threading.Event()
        allow_output = threading.Event()
        upstream_closed = threading.Event()
        upstream_closed_at = []
        created = (
            b"event: response.created\n"
            b'data: {"type":"response.created","response":'
            b'{"id":"active-cancel","status":"in_progress"}}\n\n')

        def active_upstream(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(created)
            handler.wfile.flush()
            started.set()
            allow_output.wait(timeout=2)
            for index in range(200):
                frame = (
                    b"event: response.output_text.delta\n"
                    b'data: {"type":"response.output_text.delta",'
                    b'"delta":"chunk-%d"}\n\n' % index)
                try:
                    handler.wfile.write(frame)
                    handler.wfile.flush()
                except OSError:
                    upstream_closed_at.append(time.monotonic())
                    upstream_closed.set()
                    return
                try:
                    readable, _, _ = select.select(
                        [handler.connection], [], [], 0.02)
                    if readable and handler.connection.recv(
                            1, socket.MSG_PEEK) == b"":
                        upstream_closed_at.append(time.monotonic())
                        upstream_closed.set()
                        return
                except OSError:
                    upstream_closed_at.append(time.monotonic())
                    upstream_closed.set()
                    return

        with _mock.patch.dict(_os.environ, {
                "FI_GW_ALLOW_LOOPBACK_HTTP": "1",
                "FI_GW_PRECOMMIT_BEST_EFFORT": "0"}), \
                running_upstream(active_upstream) as upstream:
            from gateway.providers.freeinference import FreeInferenceAdapter
            gateway = self._start(
                upstream, adapter=FreeInferenceAdapter(),
                adapter_terminal_detection=True)
            conn = http.client.HTTPConnection(
                "127.0.0.1", gateway.port, timeout=5)
            conn.request(
                "POST", "/v1/responses",
                body=json.dumps({
                    "model": "MiniMax-M3.1-Flash", "input": "Reply OK.",
                    "stream": True,
                }).encode(),
                headers={"Content-Type": "application/json",
                         "X-FI-Gateway-Credential": CLIENT_SECRET,
                         "Accept": "text/event-stream",
                         "X-Request-ID": "active-stream-cancel"},
            )
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            received = bytearray()
            deadline = time.monotonic() + 2
            while b"event: response.created" not in received:
                self.assertLess(time.monotonic(), deadline)
                part = response.read1(4096)
                self.assertTrue(part, "stream ended before response.created")
                received.extend(part)
            self.assertTrue(started.wait(timeout=1))

            disconnected_at = time.monotonic()
            response.close()
            conn.close()
            allow_output.set()

            self.assertTrue(upstream_closed.wait(timeout=1.5))
            row = None
            settle_deadline = disconnected_at + 2
            while time.monotonic() < settle_deadline:
                rows = [item for item in gateway.log_entries()
                        if item.get("incoming_request_id")
                        == "active-stream-cancel"]
                if rows:
                    row = rows[0]
                    break
                time.sleep(0.01)
            settled_at = time.monotonic()

            self.assertIsNotNone(row)
            self.assertLess(upstream_closed_at[0] - disconnected_at, 5.0)
            self.assertLess(settled_at - disconnected_at, 5.0)
            self.assertEqual(row["final_gateway_outcome"], "uncertain_outcome")
            self.assertEqual(row["cancellation_cause"], "client_disconnected")
            self.assertFalse(row["terminal_event_present"])
            self.assertEqual(upstream.hit_count(), 1)
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)

    def test_app_stop_without_tcp_close_is_not_visible_to_gateway(self):
        """Stopping client reads is not a cancellation signal to Locus."""
        import os as _os
        from unittest import mock as _mock

        upstream_started = threading.Event()
        upstream_closed = threading.Event()
        upstream_closed_at = []
        release_upstream = threading.Event()

        def idle_upstream(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b"event: response.output_text.delta\n"
                b'data: {"type":"response.output_text.delta","delta":"prefix"}\n\n'
                b"event: response.output_text.delta\n"
                b'data: {"type":"response.output_text.delta","delta":"still'
            )
            handler.wfile.flush()
            upstream_started.set()
            deadline = time.monotonic() + 5
            while not release_upstream.is_set() and time.monotonic() < deadline:
                try:
                    readable, _, _ = select.select(
                        [handler.connection], [], [], 0.05)
                    if readable and handler.connection.recv(
                            1, socket.MSG_PEEK) == b"":
                        upstream_closed_at.append(time.monotonic())
                        upstream_closed.set()
                        return
                except OSError:
                    upstream_closed_at.append(time.monotonic())
                    upstream_closed.set()
                    return

        with mock.patch.dict(os.environ, {
                "FI_GW_PRECOMMIT_BEST_EFFORT": "1",
                "FI_GW_ALLOW_LOOPBACK_HTTP": "1"}), \
                mock.patch("gateway.runtime.http.PRECOMMIT_HOLD_GRACE_S", 0.05):
            with running_upstream(idle_upstream) as upstream:
                from gateway.providers.freeinference import FreeInferenceAdapter
                gateway = self._start(
                    upstream, adapter=FreeInferenceAdapter(),
                    adapter_terminal_detection=True,
                    retry_total_seconds=10.0)
                conn = http.client.HTTPConnection(
                    "127.0.0.1", gateway.port, timeout=5)
                conn.request(
                    "POST", "/v1/responses",
                    body=json.dumps({
                        "model": "MiniMax-M3.1-Flash",
                        "input": "Reply OK.", "stream": True,
                    }).encode(),
                    headers={"Content-Type": "application/json",
                             "X-FI-Gateway-Credential": CLIENT_SECRET,
                             "Accept": "text/event-stream",
                             "X-Request-ID": "app-stop-open-socket"},
                )
                response = conn.getresponse()
                self.assertEqual(response.status, 200)
                self.assertTrue(upstream_started.wait(timeout=2))

                # Simulate application cancellation by no longer reading,
                # while retaining the TCP response socket. The gateway has
                # no protocol signal that lets it distinguish this from a
                # slow consumer, so the physical attempt remains active.
                app_stop_at = time.monotonic()
                time.sleep(0.5)
                self.assertFalse(upstream_closed.is_set())
                self.assertEqual(
                    gateway.controllers[ENV].get_status()["active_upstream"], 1)
                self.assertFalse(any(
                    row.get("incoming_request_id") == "app-stop-open-socket"
                    for row in gateway.log_entries()))

                cancelled_at = time.monotonic()
                response.close()
                conn.close()
                row = None
                deadline = cancelled_at + 2
                while time.monotonic() < deadline:
                    rows = [item for item in gateway.log_entries()
                            if item.get("incoming_request_id")
                            == "app-stop-open-socket"]
                    if rows:
                        row = rows[0]
                        break
                    time.sleep(0.02)
                elapsed = time.monotonic() - cancelled_at
                release_upstream.set()

                self.assertIsNotNone(row)
                self.assertLess(elapsed, 5.0)
                self.assertEqual(row.get("final_gateway_outcome"),
                                 "uncertain_outcome")
                self.assertEqual(row.get("cancellation_cause"),
                                 "client_disconnected")
                self.assertTrue(upstream_closed.wait(timeout=1.0))
                settled_at = time.monotonic()
                self.assertEqual(len(upstream_closed_at), 1)
                self.assertGreater(upstream_closed_at[0] - app_stop_at, 0.4)
                self.assertLess(upstream_closed_at[0] - cancelled_at, 5.0)
                self.assertGreaterEqual(upstream_closed_at[0], cancelled_at)
                self.assertLessEqual(upstream_closed_at[0], settled_at)
                self.assertEqual(upstream.hit_count(), 1)
                self.assertEqual(
                    gateway.controllers[ENV].get_status()["active_upstream"], 0)

    def test_idle_upstream_fails_closed_with_one_dispatch(self):
        def stall(hit, handler):
            time.sleep(10)

        with running_upstream(stall) as upstream:
            gateway = self._start(upstream, response_header_timeout=2.0)
            status, _, _ = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertIn(status, (502, 503, 504))
            self.assertEqual(upstream.hit_count(), 1)

    def test_first_byte_timeout_after_headers_is_not_clean_completion(self):
        def headers_then_stall(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            time.sleep(1.0)

        with running_upstream(headers_then_stall) as upstream:
            gateway = self._start(
                upstream, response_header_timeout=2.0,
                first_byte_timeout=0.2, read_idle_timeout=1.0,
            )
            started = time.monotonic()
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            elapsed = time.monotonic() - started

            self.assertEqual(status, 504, body[:500])
            self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
            self.assertGreaterEqual(elapsed, 0.15)
            self.assertLess(elapsed, 6.0)
            self.assertEqual(upstream.hit_count(), 1)
            # The 504 can reach the client just before coordinator settlement
            # closes the admission ticket and writes the completed request
            # record. The record is emitted after cleanup, so wait on that
            # lifecycle signal before asserting the active slot was released.
            rows = gateway.wait_for_log_entries(count=1, timeout=1.0,
                                                settle=0.0)
            self.assertTrue(rows, "timed-out request did not settle/log")
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)

    def test_read_idle_timeout_after_first_sse_event_is_incomplete(self):
        first = b'data: {"choices":[{"delta":{"content":"prefix"}}]}\n\n'

        def first_event_then_stall(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(first)
            handler.wfile.flush()
            time.sleep(1.0)

        with running_upstream(first_event_then_stall) as upstream:
            gateway = self._start(
                upstream, response_header_timeout=2.0,
                first_byte_timeout=1.0, read_idle_timeout=0.2,
            )
            started = time.monotonic()
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            elapsed = time.monotonic() - started

            # The already committed prefix remains a 200 stream. The
            # read-idle timeout must terminate it as incomplete rather
            # than waiting for the upstream or fabricating [DONE].
            self.assertEqual(status, 200, body[:500])
            self.assertIn(b'"content":"prefix"', body)
            self.assertIn(b"upstream_stream_interrupted", body)
            self.assertNotIn(b"[DONE]", body)
            self.assertGreaterEqual(elapsed, 0.15)
            self.assertLess(elapsed, 2.5)
            self.assertEqual(upstream.hit_count(), 1)
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)

    def test_truncated_sse_after_commit_delivers_prefix_no_replay(self):
        def truncate(hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(EVENTS[0] + EVENTS[1])
            handler.wfile.flush()
            handler.close_connection = True
            try:
                handler.connection.shutdown(2)  # socket.SHUT_RDWR
            except OSError:
                pass
            return None

        with running_upstream(truncate) as upstream:
            gateway = self._start(upstream)
            status, _, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            # Headers committed: the client owns the prefix it received.
            self.assertEqual(status, 200)
            self.assertIn(b'"text":"hel"', body)
            self.assertNotIn(b"message_stop", body)
            self.assertEqual(upstream.hit_count(), 1)

    def test_partial_sse_frame_reset_emits_incomplete_terminal(self):
        complete = (
            b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n')
        partial = (
            b'data: {"choices":[{"delta":{"content":"unfinished"}}]')

        def partial_reset(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(complete)
            handler.wfile.flush()
            handler.wfile.write(partial)
            handler.wfile.flush()
            handler.close_connection = True
            try:
                handler.connection.shutdown(2)
            except OSError:
                pass
            return None

        with running_upstream(partial_reset) as upstream:
            gateway = self._start(upstream)
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())

            self.assertEqual(status, 200)
            self.assertIn(b'"content":"answer"', body)
            self.assertIn(b"upstream_stream_interrupted", body)
            self.assertNotIn(b'"content":"unfinished"', body)
            self.assertIn(
                b'{"choices":[{"delta":{"content":"answer"}}]}\n\n'
                b'event: error\n',
                body,
            )
            self.assertNotIn(b"[DONE]", body)
            self.assertEqual(upstream.hit_count(), 1)
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)

    def test_oversized_unterminated_sse_event_fails_without_unbounded_relay(self):
        oversized = b"data: " + (b"x" * (1024 * 1024 + 32))

        def oversized_event(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(oversized)
            handler.wfile.flush()

        with running_upstream(oversized_event) as upstream:
            gateway = self._start(upstream)
            started = time.monotonic()
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            elapsed = time.monotonic() - started

            # The parser's existing one-MiB frame bound must stop this
            # malformed event. Since the wire writer commits only complete
            # SSE frames, the oversized unterminated body must not leak to
            # the client or be mistaken for a clean terminal.
            self.assertTrue(
                status >= 400 or b"upstream_stream_interrupted" in body,
                (status, body[:500]),
            )
            self.assertNotIn(b"[DONE]", body)
            self.assertNotIn(b"x" * 4096, body)
            self.assertLess(elapsed, 10.0)
            self.assertEqual(upstream.hit_count(), 1)
            # The 504 can reach the client just before coordinator settlement
            # closes the admission ticket and writes the completed request
            # record. The record is emitted after cleanup, so wait on that
            # lifecycle signal before asserting the active slot was released.
            # This is the same sync applied to the sibling precommit test
            # and to the first-byte-timeout test.
            rows = gateway.wait_for_log_entries(count=1, timeout=1.0,
                                                settle=0.0)
            self.assertTrue(rows, "oversized event rejection did not settle/log")
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)

    def test_precommit_withholds_prefix_before_following_oversized_frame(self):
        prefix = b'data: {"choices":[{"delta":{"content":"kept"}}]}\n\n'
        oversized = b"data: " + (b"x" * (1024 * 1024 + 32))

        def prefix_then_oversized(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(prefix + oversized)
            handler.wfile.flush()

        with running_upstream(prefix_then_oversized) as upstream:
            gateway = self._start(upstream)
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())

            # Both frames arrived before downstream headers committed, so
            # precommit inspection rejects the response as unknown and
            # withholds even the otherwise valid prefix. The bad tail must
            # never leak or be followed by a fabricated successful terminal.
            self.assertEqual(status, 504, body[:500])
            self.assertIn(b"GATEWAY_PRECOMMIT_FAILED", body)
            self.assertNotIn(b'"content":"kept"', body)
            self.assertNotIn(b"x" * 4096, body)
            self.assertEqual(upstream.hit_count(), 1)
            # Request delivery may finish just before coordinator settlement
            # closes the admission ticket. The completed log row is emitted
            # after cleanup and is the lifecycle completion signal here.
            rows = gateway.wait_for_log_entries(count=1, timeout=1.0,
                                                settle=0.0)
            self.assertTrue(rows, "precommit rejection did not settle/log")
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)

    def test_downstream_cancel_racing_sse_completion_settles_once(self):
        race = threading.Barrier(3)
        terminal_write_finished = threading.Event()
        first = (
            b'data: {"choices":[{"delta":{"content":"race"}}]}\n\n')

        def complete_at_race(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(first)
            handler.wfile.flush()
            race.wait(timeout=3)
            try:
                handler.wfile.write(b"data: [DONE]\n\n")
                handler.wfile.flush()
            except OSError:
                pass
            finally:
                terminal_write_finished.set()
            return None

        with running_upstream(complete_at_race) as upstream:
            gateway = self._start(upstream)
            conn = http.client.HTTPConnection(
                "127.0.0.1", gateway.port, timeout=5)
            conn.request(
                "POST", "/v1/chat/completions",
                body=self._stream_body(),
                headers={
                    "Content-Type": "application/json",
                    "X-FI-Gateway-Credential": CLIENT_SECRET,
                    "Accept": "text/event-stream",
                },
            )
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.read(len(first)), first)

            closer = threading.Thread(target=lambda: (race.wait(timeout=3),
                                                       conn.close()))
            closer.start()
            race.wait(timeout=3)
            closer.join(timeout=3)
            self.assertFalse(closer.is_alive())
            self.assertTrue(terminal_write_finished.wait(timeout=3))

            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                rows = gateway.log_entries()
                if rows and rows[-1].get("monotonic_completed"):
                    break
                time.sleep(0.01)
            rows = gateway.log_entries()
            self.assertEqual(len(rows), 1)
            self.assertTrue(rows[0].get("final_gateway_outcome"))
            self.assertEqual(upstream.hit_count(), 1)
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)
            self.assertEqual(
                self.manager.inflight_count(
                    self.record.credential_id, self.record.version), 0)

    def test_malformed_sse_data_is_rejected_before_clean_terminal(self):
        def malformed(_hit, handler):
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.end_headers()
            handler.wfile.write(
                b'data: {"choices":[{"delta":{"content": nope}}]}\n\n'
                b'data: [DONE]\n\n'
            )
            handler.wfile.flush()
            return None

        with running_upstream(malformed) as upstream:
            gateway = self._start(upstream)
            status, _headers, body = gateway.post(
                "/v1/chat/completions", self._stream_body())
            self.assertEqual(status, 504, body[:500])
            self.assertEqual(upstream.hit_count(), 1)
            # The response body can reach the client just before the
            # coordinator's finally block releases the reservation. Assert
            # bounded eventual cleanup, not a scheduler-dependent instant.
            release_deadline = time.monotonic() + 1.0
            while (gateway.controllers[ENV].get_status()["active_upstream"]
                   and time.monotonic() < release_deadline):
                time.sleep(0.001)
            self.assertEqual(
                gateway.controllers[ENV].get_status()["active_upstream"], 0)


if __name__ == "__main__":
    unittest.main()
