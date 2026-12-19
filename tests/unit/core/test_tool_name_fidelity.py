"""Regression tests for the confirmed tool-name translation defects.

Covers:
- precommit release path delivers canonical (not alias) names;
- OpenAI Responses SSE ``item`` / ``response.output`` shapes;
- typeless flattened namespace tools are aliased upstream;
- byte fidelity outside the exact tool-name token;
- nested chat.completions ``function.name`` aliasing;
- lookalike (non-tool) name fields are never rewritten;
- streaming carry/flush and per-attempt translator reset.
"""
from __future__ import annotations

import json
import threading
import unittest
from types import SimpleNamespace

from gateway.providers.base import CanonicalRequest, ProviderCredential, ProviderTarget
from gateway.providers.freeinference import FIConfig, FreeInferenceAdapter
from gateway.providers.tool_name_buffered import translate_buffered_body
from gateway.providers.tool_name_streaming import (
    StreamingToolNameTranslator,
    streaming_translator_for,
)
from gateway.providers.tool_names import ToolNameTranslator
from gateway.runtime.http_attempt_headers import (
    HeaderPhaseContext,
    report_attempt_headers,
)
from gateway.runtime.http_attempt_state import HTTPAttemptState
from gateway.runtime.http_precommit import PrecommitContext, PrecommitController
from gateway.runtime.http_precommit_gate import PrecommitGate

TARGET = ProviderTarget(base_url="https://upstream.example")
CREDENTIAL = ProviderCredential(secret="test-fake-upstream-key")


def _translator(*canonicals: str) -> ToolNameTranslator:
    translator = ToolNameTranslator()
    for name in canonicals:
        translator.add_canonical(name)
    return translator


def _adapter_request(payload):
    adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
    request = adapter.build_request(
        CanonicalRequest(endpoint="chat", payload=payload), TARGET, CREDENTIAL)
    return adapter, json.loads(request.body)


class _FakeWire:
    def __init__(self):
        self.headers = []
        self.writes = []

    def send_stream_headers(self, status):
        self.headers.append(status)

    def write_stream_bytes(self, data):
        self.writes.append(bytes(data))
        return True

    def body(self):
        return b"".join(self.writes)


class _FakeRedactor:
    def feed(self, data):
        return data

    def flush(self):
        return b""


class PrecommitReleaseTranslationTests(unittest.TestCase):
    """DEFECT 1: held bytes must be translated when the gate releases."""

    def _controller(self, adapter, held_chunk):
        gate = PrecommitGate(window=1 << 20, generation=3)
        state = {
            "gate_lock": threading.Lock(),
            "precommit_gate": gate,
            "precommit_held": gate.buffer,
            "precommit_released": False,
            "precommit_generation": 3,
            "headers_sent": False,
            "headers_status": 200,
            "first_upstream_byte_monotonic": None,
            "precommit_hold_ms": None,
            "precommit_scanned_frames": None,
            "precommit_scan_terminal": None,
            "precommit_scan_progress": False,
            "precommit_error": "",
            "_tool_name_stream_translator": None,
        }
        wire = _FakeWire()
        context = PrecommitContext(
            handler=SimpleNamespace(_route_adapter=lambda: adapter),
            wire_writer=wire,
            body=b"",
            intent=None,
            route_model="test-model",
            downstream_secrets=[],
            client="test-client",
            environment="test",
            request_id="req-1",
            views=None,
            redact_header_values=lambda headers, _secrets: headers,
            redactor=_FakeRedactor(),
            state=state,
            observe=lambda *a, **k: None,
        )
        controller = PrecommitController(context)
        gate.append_chunk(held_chunk)
        return controller, wire, state

    def test_released_held_window_carries_canonical_names(self):
        adapter, upstream = _adapter_request({
            "model": "m",
            "tools": [{"type": "function", "name": "muse.write_file"}],
        })
        self.assertEqual(upstream["tools"][0]["name"], "muse_write_file")
        # The frame carrying the tool-call evidence is inside the held window.
        held = (
            b'data: {"type":"response.output_item.added","item":'
            b'{"type":"function_call","name":"muse_write_file"}}\n\n'
            b'data: {"type":"response.completed","response":{"output":'
            b'[{"type":"function_call","name":"muse_write_file"}]}}\n\n'
        )
        controller, wire, state = self._controller(adapter, held)
        self.assertTrue(controller.release_precommit_live())
        delivered = wire.body()
        self.assertNotIn(b'muse_write_file"', delivered)
        self.assertEqual(delivered.count(b'"name":"muse.write_file"'), 2)

    def test_post_release_tail_is_not_translated_twice(self):
        adapter, _ = _adapter_request({
            "model": "m",
            "tools": [{"type": "function", "name": "muse.write_file"}],
        })
        # First frame is held; the second arrives after release.
        first = (b'data: {"output":[{"type":"function_call",'
                 b'"name":"muse_write_file"}]}\n\n')
        second = (b'data: {"output":[{"type":"function_call",'
                  b'"name":"muse_write_file"}]}\n\n')
        controller, wire, state = self._controller(adapter, first)
        self.assertTrue(controller.release_precommit_live())
        # The live relay path uses the same request-scoped translator.
        translator = streaming_translator_for(adapter, state)
        self.assertIsNotNone(translator)
        wire.write_stream_bytes(translator.feed(second))
        tail = translator.flush()
        if tail:
            wire.write_stream_bytes(tail)
        delivered = wire.body()
        self.assertEqual(delivered.count(b'"name":"muse.write.file"'), 0)
        self.assertEqual(
            delivered.count(b'"name":"muse.write_file"'), 2)

    def test_split_frame_across_release_is_translated_once(self):
        adapter, _ = _adapter_request({
            "model": "m",
            "tools": [{"type": "function", "name": "muse.write_file"}],
        })
        head = b'data: {"output":[{"type":"function_call","name":"muse_wri'
        rest = b'te_file"}]}\n\n'
        controller, wire, state = self._controller(adapter, head)
        self.assertTrue(controller.release_precommit_live())
        # The held window held a partial frame: nothing may be emitted yet.
        self.assertEqual(wire.body(), b"")
        translator = streaming_translator_for(adapter, state)
        wire.write_stream_bytes(translator.feed(rest))
        self.assertEqual(
            wire.body(),
            b'data: {"output":[{"type":"function_call",'
            b'"name":"muse.write_file"}]}\n\n')


class ResponsesEventShapeTests(unittest.TestCase):
    """DEFECT 2: Responses SSE ``item`` and ``response.output`` shapes."""

    def setUp(self):
        self.stream = StreamingToolNameTranslator(_translator("muse.write_file"))

    def test_output_item_added_translates_item_name(self):
        chunk = (b'event: response.output_item.added\n'
                 b'data: {"type":"response.output_item.added","output_index":0,'
                 b'"item":{"type":"function_call","id":"fc_1",'
                 b'"name":"muse_write_file","arguments":""}}\n\n')
        result = self.stream.feed(chunk)
        self.assertIn(b'"name":"muse.write_file"', result)
        self.assertNotIn(b"muse_write_file", result)

    def test_response_completed_translates_nested_output(self):
        chunk = (b'event: response.completed\n'
                 b'data: {"type":"response.completed","response":'
                 b'{"output":[{"type":"function_call",'
                 b'"name":"muse_write_file"}]}}\n\n')
        result = self.stream.feed(chunk)
        self.assertIn(b'"name":"muse.write_file"', result)
        self.assertNotIn(b"muse_write_file", result)

    def test_buffered_response_body_with_nested_response_output(self):
        body = (b'{"type":"response.completed","response":{"output":'
                b'[{"type":"function_call","name":"muse_write_file"}]}}')
        self.assertEqual(
            translate_buffered_body(body, self.stream.name_translator),
            body.replace(b'"muse_write_file"', b'"muse.write_file"'))


class TypelessNamespaceToolTests(unittest.TestCase):
    """DEFECT 3: typeless flattened tools must be aliased."""

    def test_typeless_dotted_tool_is_aliased_upstream(self):
        payload = {
            "model": "m",
            "tools": [{"name": "muse.write_file", "description": "W.",
                       "parameters": {"type": "object", "properties": {}}}],
        }
        adapter, upstream = _adapter_request(payload)
        self.assertEqual(upstream["tools"][0]["name"], "muse_write_file")
        self.assertNotIn(".", upstream["tools"][0]["name"])
        translator = adapter.current_tool_name_translator()
        self.assertIsNotNone(translator)
        self.assertTrue(translator.has_translations())
        self.assertEqual(
            translator.get_canonical(upstream["tools"][0]["name"]),
            "muse.write_file")
        # Only the name changed; the rest of the definition is intact.
        self.assertEqual(
            upstream["tools"][0]["parameters"], payload["tools"][0]["parameters"])

    def test_legal_typeless_tool_is_left_alone(self):
        payload = {"model": "m", "tools": [{"name": "write_file"}]}
        adapter, upstream = _adapter_request(payload)
        self.assertEqual(upstream["tools"], payload["tools"])
        self.assertIsNone(adapter.current_tool_name_translator())

    def test_builtin_tool_container_is_not_aliased(self):
        payload = {
            "model": "m",
            "tools": [
                {"type": "function", "name": "muse.write_file"},
                {"type": "web_search", "name": "web_search_preview"},
            ],
        }
        _adapter, upstream = _adapter_request(payload)
        self.assertEqual(
            upstream["tools"][1],
            {"type": "web_search", "name": "web_search_preview"})

    def test_flattened_typeless_namespace_tool_reaches_upstream_legal(self):
        from gateway.providers.freeinference import flatten_namespace_tools

        flattened = flatten_namespace_tools([{
            "type": "namespace", "name": "muse",
            "tools": [{"name": "write_file", "description": "W."}],
        }])
        self.assertNotIn("type", flattened[0])
        _adapter, upstream = _adapter_request(
            {"model": "m", "tools": flattened})
        name = upstream["tools"][0]["name"]
        self.assertNotIn(".", name)
        self.assertEqual(name, "muse_write_file")

    def test_collision_still_raises_before_dispatch(self):
        from gateway.providers.base import AdapterCapabilitiesError

        payload = {
            "model": "m",
            "tools": [
                {"name": "muse.write_file"},
                {"name": "muse_write_file"},
            ],
        }
        adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                CanonicalRequest(endpoint="chat", payload=payload),
                TARGET, CREDENTIAL)
        self.assertIn("muse_write_file", str(ctx.exception))


class ByteFidelityTests(unittest.TestCase):
    """DEFECT 4: only the tool-name token may change."""

    def setUp(self):
        self.translator = _translator("muse.write_file")

    def test_buffered_body_preserves_formatting_and_non_ascii(self):
        body = (
            '{\n'
            '  "output": [\n'
            '    {\n'
            '      "type": "function_call",\n'
            '      "name": "muse_write_file",\n'
            '      "arguments": "{\\"q\\": \\"café\\"}"\n'
            '    }\n'
            '  ],\n'
            '  "note": "café ☕"\n'
            '}\n'
        ).encode("utf-8")
        expected = body.replace(b'"muse_write_file"', b'"muse.write_file"')
        result = translate_buffered_body(body, self.translator)
        self.assertEqual(result, expected)
        self.assertNotEqual(result, body)
        # Non-ASCII stays raw UTF-8; no \u escapes appear.
        self.assertIn("café ☕".encode("utf-8"), result)
        self.assertNotIn(b"\\u00e9", result)
        # Indentation and trailing newline survive.
        self.assertIn(b'\n      "name": "muse.write_file",\n', result)
        self.assertTrue(result.endswith(b"}\n"))

    def test_buffered_body_already_canonical_is_byte_identical(self):
        body = ('{ "output": [ { "type": "function_call", '
                '"name": "muse.write_file" } ] }').encode()
        self.assertEqual(translate_buffered_body(body, self.translator), body)

    def test_sse_frame_preserves_id_comment_retry_and_crlf(self):
        frame = (
            b"id: evt_42\r\n"
            b": keepalive\r\n"
            b"event: response.output_item.added\r\n"
            b"retry: 5000\r\n"
            b'data: {"type":"response.output_item.added","item":'
            b'{"type":"function_call","name":"muse_write_file",'
            b'"arguments":"{\\"q\\":\\"caf\\u00e9\\"}"}}\r\n'
            b"\r\n"
        )
        expected = frame.replace(b'"muse_write_file"', b'"muse.write_file"')
        stream = StreamingToolNameTranslator(self.translator)
        result = stream.feed(frame)
        self.assertEqual(result, expected)
        for marker in (b"id: evt_42\r\n", b": keepalive\r\n",
                       b"event: response.output_item.added\r\n",
                       b"retry: 5000\r\n", b"\r\n\r\n",
                       b'\\u00e9', b"arguments"):
            self.assertIn(marker, result)

    def test_multi_data_line_frame_keeps_framing(self):
        frame = (
            b'event: response.output_item.added\n'
            b'data: {"type":"response.output_item.added","item":\n'
            b'data: {"type":"function_call","name":"muse_write_file"}}\n'
            b"\n"
        )
        expected = frame.replace(b'"muse_write_file"', b'"muse.write_file"')
        stream = StreamingToolNameTranslator(self.translator)
        self.assertEqual(stream.feed(frame), expected)
        self.assertEqual(stream.feed(frame).count(b"\ndata: "), 2)

    def test_non_json_frame_is_byte_identical(self):
        frame = b": ping\n\n"
        stream = StreamingToolNameTranslator(self.translator)
        self.assertEqual(stream.feed(frame), frame)

    def test_raw_non_ascii_bytes_in_sse_arguments_preserved(self):
        frame = (b'event: response.output_item.added\n'
                 b'data: {"type":"response.output_item.added","item":'
                 b'{"type":"function_call","name":"muse_write_file",'
                 b'"arguments":"caf\xc3\xa9 \xe2\x98\x95"}}\n\n')
        expected = frame.replace(b'"muse_write_file"', b'"muse.write_file"')
        stream = StreamingToolNameTranslator(self.translator)
        self.assertEqual(stream.feed(frame), expected)
        self.assertIn("café ☕".encode("utf-8"), stream.feed(frame))


class NestedChatFunctionNameTests(unittest.TestCase):
    """DEFECT 5: chat.completions nests the name under function."""

    def test_nested_function_name_is_aliased_upstream(self):
        payload = {
            "model": "m",
            "tools": [{
                "type": "function",
                "function": {"name": "muse.write_file",
                             "parameters": {"type": "object"}},
            }],
        }
        adapter, upstream = _adapter_request(payload)
        self.assertEqual(
            upstream["tools"][0]["function"]["name"], "muse_write_file")
        self.assertNotIn(".", upstream["tools"][0]["function"]["name"])
        translator = adapter.current_tool_name_translator()
        self.assertEqual(
            translator.get_canonical("muse_write_file"), "muse.write_file")

    def test_response_side_maps_alias_back_for_nested_call(self):
        translator = _translator("muse.write_file")
        body = (b'{"choices":[{"message":{"tool_calls":'
                b'[{"type":"function","function":'
                b'{"name":"muse_write_file","arguments":"{}"}}]}}]}')
        self.assertEqual(
            translate_buffered_body(body, translator),
            body.replace(b'"muse_write_file"', b'"muse.write_file"'))


class LookalikeNameTests(unittest.TestCase):
    """DEFECT 6: only genuine tool-function names are rewritten."""

    def setUp(self):
        self.translator = _translator("muse.write_file")

    def test_buffered_message_item_named_like_alias_is_untouched(self):
        body = (b'{"output":[{"type":"message","name":"muse_write_file",'
                b'"content":[]}]}')
        self.assertEqual(translate_buffered_body(body, self.translator), body)

    def test_buffered_text_block_named_like_alias_is_untouched(self):
        body = (b'{"content":[{"type":"text","name":"muse_write_file",'
                b'"text":"hi"}]}')
        self.assertEqual(translate_buffered_body(body, self.translator), body)

    def test_stream_message_item_named_like_alias_is_untouched(self):
        stream = StreamingToolNameTranslator(self.translator)
        chunk = (b'data: {"type":"response.output_item.added","item":'
                 b'{"type":"message","name":"muse_write_file"}}\n\n')
        self.assertEqual(stream.feed(chunk), chunk)

    def test_anthropic_text_block_named_like_alias_is_untouched(self):
        stream = StreamingToolNameTranslator(self.translator)
        chunk = (b'data: {"content_block":{"type":"text",'
                 b'"name":"muse_write_file"}}\n\n')
        self.assertEqual(stream.feed(chunk), chunk)

    def test_user_message_display_name_is_not_aliased(self):
        payload = {
            "model": "m",
            "tools": [{"type": "function", "name": "muse.write_file"}],
            "messages": [
                {"role": "user", "name": "muse.write_file", "content": "hi"},
                {"role": "tool", "tool_call_id": "c1",
                 "name": "muse.write_file", "content": "ok"},
            ],
        }
        _adapter, upstream = _adapter_request(payload)
        self.assertEqual(upstream["messages"][0]["name"], "muse.write_file")
        self.assertEqual(upstream["messages"][1]["name"], "muse_write_file")


class StreamingCarryAndResetTests(unittest.TestCase):
    """Carry flush and per-attempt reset."""

    def test_typed_attempt_state_owns_and_resets_stream_translator(self):
        translator = _translator("muse.write_file")
        adapter = SimpleNamespace(
            current_tool_name_translator=lambda: translator)
        state = HTTPAttemptState()

        carried = streaming_translator_for(adapter, state)
        self.assertIs(state.tool_name_stream_translator(), carried)
        self.assertIs(state.stream._tool_name_stream_translator, carried)
        self.assertIs(
            state._owner("_tool_name_stream_translator"), state.stream)

        report_attempt_headers(
            HeaderPhaseContext(
                state=state, views=None, environment="test", request_id="r",
                observe=lambda *args, **kwargs: None),
            200, {"content-type": "text/event-stream"})

        self.assertIsNone(state.tool_name_stream_translator())
        self.assertIn("_tool_name_stream_translator", state)

    def test_flush_translates_complete_trailing_json(self):
        translator = _translator("muse.write_file")
        stream = StreamingToolNameTranslator(translator)
        tail = (b'event: response.output_item.added\n'
                b'data: {"type":"response.output_item.added","item":'
                b'{"type":"function_call","name":"muse_write_file"}}')
        self.assertEqual(stream.feed(tail), b"")
        self.assertEqual(
            stream.flush(),
            tail.replace(b'"muse_write_file"', b'"muse.write_file"'))

    def test_flush_leaves_split_token_alone(self):
        translator = _translator("muse.write_file")
        stream = StreamingToolNameTranslator(translator)
        tail = b'data: {"item":{"type":"function_call","name":"muse_wri'
        self.assertEqual(stream.feed(tail), b"")
        self.assertEqual(stream.flush(), tail)

    def test_new_attempt_resets_request_scoped_translator(self):
        translator = _translator("muse.write_file")
        stream = StreamingToolNameTranslator(translator)
        stream.feed(b'data: {"output":[{"type":"function_call",')
        state = {
            "gate_lock": threading.Lock(),
            "headers": {"content-type": "text/event-stream"},
            "attempt_no": 0,
            "headers_status": 200,
            "_tool_name_stream_translator": stream,
            "precommit_generation": 0,
        }
        context = HeaderPhaseContext(
            state=state, views=None, environment="test",
            request_id="req", observe=lambda *a, **k: None)
        report_attempt_headers(context, 200, {"content-type": "text/event-stream"})
        self.assertIsNone(state["_tool_name_stream_translator"])


class InvalidLeadingCharacterTests(unittest.TestCase):
    """Leading digits/underscores/hyphens must be prefixed, round-tripped."""

    def test_flat_and_nested_leading_names_are_prefixed_upstream(self):
        payload = {
            "model": "m",
            "tools": [
                {"type": "function", "name": "9tool"},
                {"type": "function",
                 "function": {"name": "_bad.name",
                              "parameters": {"type": "object"}}},
            ],
            "tool_choice": {"type": "function", "name": "9tool"},
            "messages": [
                {"role": "tool", "tool_call_id": "c1",
                 "name": "9tool", "content": "ok"},
            ],
            "input": [{"type": "function_call", "name": "9tool",
                       "arguments": "{}"}],
        }
        _adapter, upstream = _adapter_request(payload)
        self.assertEqual(upstream["tools"][0]["name"], "t_9tool")
        self.assertEqual(
            upstream["tools"][1]["function"]["name"], "t__bad_name")
        self.assertEqual(upstream["tool_choice"]["name"], "t_9tool")
        self.assertEqual(upstream["messages"][0]["name"], "t_9tool")
        self.assertEqual(upstream["input"][0]["name"], "t_9tool")

    def test_buffered_and_streaming_round_trip_leading_alias(self):
        translator = _translator("9tool")
        body = (b'{"choices":[{"message":{"tool_calls":'
                b'[{"type":"function","function":'
                b'{"name":"t_9tool","arguments":"{}"}}]}}]}')
        self.assertEqual(
            translate_buffered_body(body, translator),
            body.replace(b'"t_9tool"', b'"9tool"'))
        stream = StreamingToolNameTranslator(translator)
        chunk = (b'data: {"type":"response.output_item.added","item":'
                 b'{"type":"function_call","name":"t_9tool"}}\n\n')
        self.assertIn(b'"name":"9tool"', stream.feed(chunk))

    def test_empty_tool_name_is_refused_pre_dispatch(self):
        from gateway.providers.base import AdapterCapabilitiesError
        adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
        with self.assertRaises(AdapterCapabilitiesError):
            adapter.build_request(
                CanonicalRequest(endpoint="chat", payload={
                    "model": "m",
                    "tools": [{"type": "function", "name": ""}]}),
                TARGET, CREDENTIAL)


class EnvVarTests(unittest.TestCase):
    """DEFECT 7: the effective env name is the canonical LOCUS_* one."""

    def test_registry_reads_the_canonical_name(self):
        from gateway.environment import gateway_env

        class _Env(dict):
            pass

        self.assertEqual(
            gateway_env("LOCUS_FREEINFERENCE_TOOL_NAME_TRANSLATION", "",
                        _Env(LOCUS_FREEINFERENCE_TOOL_NAME_TRANSLATION="1")),
            "1")
        # The bare literal is not the variable that works.
        self.assertEqual(
            gateway_env("FREEINFERENCE_TOOL_NAME_TRANSLATION", "",
                        _Env(FREEINFERENCE_TOOL_NAME_TRANSLATION="1")),
            "")

    def test_source_uses_the_canonical_literal(self):
        import inspect

        from gateway.providers import registry

        source = inspect.getsource(registry)
        self.assertIn(
            '_stripped_env("LOCUS_FREEINFERENCE_TOOL_NAME_TRANSLATION")',
            source)
        self.assertNotIn(
            '_stripped_env("FREEINFERENCE_TOOL_NAME_TRANSLATION")', source)


if __name__ == "__main__":
    unittest.main()
