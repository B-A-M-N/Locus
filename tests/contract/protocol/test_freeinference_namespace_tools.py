"""Regression tests for FreeInference namespace tool flattening.

The FreeInference upstream does not implement the OpenAI-Responses
``namespace`` tool container: a request forwarded verbatim leaves the model
with no usable tool binding. The FreeInference adapter therefore flattens
namespace containers into dotted flat function tools before serialization,
and refuses (pre-dispatch, no upstream socket) duplicate final names and
non-function inner entries instead of silently converting them.
"""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway.providers.base import (
    AdapterCapabilitiesError,
    CanonicalRequest,
    ProviderCredential,
    ProviderTarget,
)
from gateway.providers.freeinference import (
    FreeInferenceAdapter,
    flatten_namespace_tools,
)
from gateway.providers.meta import MetaAdapter


TARGET = ProviderTarget(base_url="https://upstream.example")
# Obviously fake placeholder: build_request never sends, but the FI bearer
# scheme refuses pre-dispatch (P0-02) when no secret is present at all.
FAKE_CREDENTIAL = ProviderCredential(secret="test-fake-upstream-key")


def _request(endpoint, payload, **overrides):
    defaults = dict(endpoint=endpoint, model="test-model", payload=payload)
    defaults.update(overrides)
    return CanonicalRequest(**defaults)


NAMESPACE_BODY = {
    "model": "test-model",
    "input": "write a file",
    "tools": [
        {
            "type": "namespace",
            "name": "muse",
            "description": "Muse Code tool set.",
            "tools": [
                {
                    "type": "function",
                    "name": "write_file",
                    "description": "Write a file.",
                    "parameters": {"type": "object", "properties": {}},
                    "strict": False,
                },
                {
                    "type": "function",
                    "name": "read_file",
                    "description": "Read a file.",
                    "parameters": {"type": "object", "properties": {}},
                    "strict": True,
                },
            ],
        }
    ],
}


class NamespaceFlattenUnitTests(unittest.TestCase):
    def test_single_namespace_flattens_with_inner_fields_preserved(self):
        out = flatten_namespace_tools(NAMESPACE_BODY["tools"])
        self.assertEqual(len(out), 2)
        self.assertEqual(out[0]["name"], "muse.write_file")
        self.assertEqual(out[1]["name"], "muse.read_file")
        for tool in out:
            self.assertEqual(tool["type"], "function")
        self.assertEqual(out[0]["description"], "Write a file.")
        self.assertEqual(
            out[0]["parameters"], {"type": "object", "properties": {}}
        )
        self.assertFalse(out[0]["strict"])
        self.assertTrue(out[1]["strict"])
        # The container's own fields must not leak into the flat tools.
        self.assertNotIn("Muse Code tool set.", json.dumps(out))

    def test_tool_order_preserved_with_interleaved_flat_tools(self):
        tools = [
            {"type": "function", "name": "flat_first"},
            NAMESPACE_BODY["tools"][0],
            {"type": "function", "name": "flat_last"},
        ]
        out = flatten_namespace_tools(tools)
        self.assertEqual(
            [t["name"] for t in out],
            ["flat_first", "muse.write_file", "muse.read_file", "flat_last"],
        )
        self.assertEqual(out[0], {"type": "function", "name": "flat_first"})
        self.assertEqual(out[-1], {"type": "function", "name": "flat_last"})

    def test_flat_tools_pass_through_unchanged(self):
        tools = [
            {"type": "function", "name": "a", "description": "A."},
            {"type": "function", "name": "b"},
        ]
        out = flatten_namespace_tools(tools)
        self.assertEqual(out, tools)
        adapter = FreeInferenceAdapter()
        req = adapter.build_request(
            _request("responses", {"model": "test-model", "tools": tools}),
            TARGET,
            FAKE_CREDENTIAL,
        )
        self.assertEqual(json.loads(req.body)["tools"], tools)

    def test_nested_namespaces_join_every_segment(self):
        tools = [
            {
                "type": "namespace",
                "name": "outer",
                "tools": [
                    {
                        "type": "namespace",
                        "name": "inner",
                        "tools": [
                            {"type": "function", "name": "do_it"},
                        ],
                    }
                ],
            }
        ]
        out = flatten_namespace_tools(tools)
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["name"], "outer.inner.do_it")
        self.assertEqual(out[0]["type"], "function")

    def test_empty_namespace_contributes_nothing(self):
        for empty in ([], None):
            tools = [
                {"type": "function", "name": "keep"},
                {"type": "namespace", "name": "void", "tools": empty},
            ]
            if empty is None:
                del tools[1]["tools"]
            out = flatten_namespace_tools(tools)
            self.assertEqual(out, [{"type": "function", "name": "keep"}])
        # A body with ONLY an empty namespace flattens to no tools.
        out = flatten_namespace_tools(
            [{"type": "namespace", "name": "void", "tools": []}]
        )
        self.assertEqual(out, [])

    def test_duplicate_final_name_is_refused_naming_the_duplicate(self):
        tools = [
            {"type": "function", "name": "muse.write_file"},
            NAMESPACE_BODY["tools"][0],
        ]
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            flatten_namespace_tools(tools)
        self.assertIn("muse.write_file", str(ctx.exception))
        adapter = FreeInferenceAdapter()
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                _request("responses", {"model": "test-model", "tools": tools}),
                TARGET,
                FAKE_CREDENTIAL,
            )
        self.assertIn("muse.write_file", str(ctx.exception))

    def test_duplicate_across_two_namespaces_is_refused(self):
        tools = [
            {"type": "namespace", "name": "muse",
             "tools": [{"type": "function", "name": "write_file"}]},
            {"type": "namespace", "name": "muse",
             "tools": [{"type": "function", "name": "write_file"}]},
        ]
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            flatten_namespace_tools(tools)
        self.assertIn("muse.write_file", str(ctx.exception))

    def test_non_function_inner_tool_is_refused_naming_the_type(self):
        tools = [
            {
                "type": "namespace",
                "name": "muse",
                "tools": [{"type": "web_search", "name": "search"}],
            }
        ]
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            flatten_namespace_tools(tools)
        self.assertIn("web_search", str(ctx.exception))
        adapter = FreeInferenceAdapter()
        with self.assertRaises(AdapterCapabilitiesError) as ctx:
            adapter.build_request(
                _request("responses", {"model": "test-model", "tools": tools}),
                TARGET,
                FAKE_CREDENTIAL,
            )
        self.assertIn("web_search", str(ctx.exception))

    def test_typeless_inner_tool_is_treated_as_function(self):
        tools = [
            {
                "type": "namespace",
                "name": "muse",
                "tools": [{"name": "write_file", "description": "W."}],
            }
        ]
        out = flatten_namespace_tools(tools)
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["name"], "muse.write_file")
        self.assertEqual(out[0]["description"], "W.")
        self.assertNotIn("type", out[0])

    def test_chat_completion_and_responses_endpoints_translate(self):
        from gateway.providers.freeinference import FIConfig
        adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
        for endpoint, path in (
            ("chat", "/v1/chat/completions"),
            ("completion", "/v1/chat/completions"),
            ("responses", "/v1/responses"),
        ):
            req = adapter.build_request(
                _request(endpoint, dict(NAMESPACE_BODY)), TARGET, FAKE_CREDENTIAL
            )
            self.assertEqual(req.url, "https://upstream.example" + path)
            tools = json.loads(req.body)["tools"]
            self.assertEqual(
                [t["name"] for t in tools],
                ["muse_write_file", "muse_read_file"],
            )
            self.assertTrue(
                all(t["type"] == "function" for t in tools)
            )

    def test_messages_endpoint_leaves_namespace_tools_untouched(self):
        adapter = FreeInferenceAdapter()
        payload = dict(NAMESPACE_BODY)
        payload["messages"] = [{"role": "user", "content": "hi"}]
        req = adapter.build_request(
            _request("messages", payload), TARGET, FAKE_CREDENTIAL
        )
        self.assertEqual(req.url, "https://upstream.example/v1/messages")
        self.assertEqual(json.loads(req.body)["tools"], NAMESPACE_BODY["tools"])

    def test_meta_adapter_is_unaffected(self):
        import gateway.providers.meta as meta_module

        self.assertFalse(hasattr(meta_module, "flatten_namespace_tools"))
        adapter = MetaAdapter()
        payload = dict(NAMESPACE_BODY)
        payload["messages"] = [{"role": "user", "content": "hi"}]
        req = adapter.build_request(
            _request("chat", payload), TARGET, FAKE_CREDENTIAL
        )
        # Byte-affecting FI behaviour must not leak: namespace container
        # forwarded verbatim by the Meta adapter.
        self.assertEqual(json.loads(req.body)["tools"], NAMESPACE_BODY["tools"])


# ---------------------------------------------------------------------------
# Integration: the REAL gateway request path with a loopback upstream.
# Mirrors the loopback fixture pattern of test_gateway_boundary_fixes.py /
# test_gateway_integration_phase25.py (in-process GatewayHandler + recording
# origin); no live provider, no external network.
# ---------------------------------------------------------------------------

CLIENT_SECRET = "ci-secret-namespace-integration"

# The mock upstream receives the aliased name (muse_write_file) and echoes
# it back. The test verifies the client receives the canonical name
# (muse.write_file) after reverse translation.
UPSTREAM_RESPONSE_BODY = json.dumps({
    "id": "resp_ns_1",
    "object": "response",
    "status": "completed",
    "model": "test-model",
    "output": [
        {
            "type": "function_call",
            "call_id": "call_1",
            "name": "muse_write_file",  # Aliased name from upstream
            "arguments": '{"path": "notes.txt"}',
        }
    ],
    "usage": {"input_tokens": 12, "output_tokens": 7},
}).encode()

# The client should receive the canonical name
CLIENT_EXPECTED_BODY = json.dumps({
    "id": "resp_ns_1",
    "object": "response",
    "status": "completed",
    "model": "test-model",
    "output": [
        {
            "type": "function_call",
            "call_id": "call_1",
            "name": "muse.write_file",  # Canonical name restored
            "arguments": '{"path": "notes.txt"}',
        }
    ],
    "usage": {"input_tokens": 12, "output_tokens": 7},
}).encode()


def _scrub_managed_credential_env():
    managed = {
        name for name in os.environ
        if (name == "LOCUS_API_KEY"
            or (name.startswith("LOCUS_") and name.endswith("_API_KEY"))
            or name == "FI_GW_API_KEY"
            or (name.startswith("FI_GW_") and name.endswith("_API_KEY"))
            or name == "FI_GATEWAY_API_KEY"
            or (name.startswith("FI_GATEWAY_") and name.endswith("_API_KEY")))
    }
    saved = {name: os.environ[name] for name in managed}
    for name in managed:
        os.environ.pop(name, None)

    def restore():
        for name in tuple(os.environ):
            if (name == "LOCUS_API_KEY"
                    or (name.startswith("LOCUS_") and name.endswith("_API_KEY"))
                    or name == "FI_GW_API_KEY"
                    or (name.startswith("FI_GW_") and name.endswith("_API_KEY"))
                    or name == "FI_GATEWAY_API_KEY"
                    or (name.startswith("FI_GATEWAY_")
                        and name.endswith("_API_KEY"))):
                os.environ.pop(name, None)
        for name, value in saved.items():
            os.environ[name] = value

    return restore


class _OriginState:
    def __init__(self):
        self.lock = threading.Lock()
        self.hits = []

    def record(self, hit):
        with self.lock:
            self.hits.append(hit)

    def snapshot(self):
        with self.lock:
            return list(self.hits)


def _origin_handler(state):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _respond(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length) if length else b""
            state.record({
                "method": self.command,
                "path": self.path,
                "headers": {k.lower(): v for k, v in self.headers.items()},
                "body": body,
            })
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(UPSTREAM_RESPONSE_BODY)))
            self.end_headers()
            self.wfile.write(UPSTREAM_RESPONSE_BODY)

        do_GET = _respond
        do_POST = _respond

    return Handler


class LeadingCharacterNamespaceTests(unittest.TestCase):
    """Namespace flattening plus leading-character translation round-trip."""

    def test_leading_digit_namespace_segment_is_prefixed(self):
        from gateway.providers.freeinference import FIConfig
        adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
        tools = [{
            "type": "namespace", "name": "9ns",
            "tools": [{"type": "function", "name": "tool"}],
        }]
        flattened = flatten_namespace_tools(tools)
        self.assertEqual(flattened[0]["name"], "9ns.tool")
        req = adapter.build_request(
            _request("chat", {"model": "test-model", "tools": tools}),
            TARGET, FAKE_CREDENTIAL)
        upstream = json.loads(req.body)["tools"]
        self.assertEqual(upstream[0]["name"], "t_9ns_tool")
        translator = adapter.current_tool_name_translator()
        self.assertIsNotNone(translator)
        self.assertEqual(
            translator.get_canonical("t_9ns_tool"), "9ns.tool")

    def test_flat_leading_digit_tool_round_trips(self):
        from gateway.providers.freeinference import FIConfig
        adapter = FreeInferenceAdapter(FIConfig(translate_tool_names=True))
        req = adapter.build_request(
            _request("chat", {"model": "test-model", "tools": [
                {"type": "function", "name": "9tool"}]}),
            TARGET, FAKE_CREDENTIAL)
        self.assertEqual(json.loads(req.body)["tools"][0]["name"], "t_9tool")


class GatewayNamespaceTests(unittest.TestCase):
    def setUp(self):
        self.addCleanup(_scrub_managed_credential_env())
        os.environ["LOCUS_API_KEY"] = "test-namespace-route-key"
        from verify._harness import (
            http_request,
            pin_loopback_env,
            pinned_env,
            start_test_server,
        )
        self.http_request = http_request
        env = pin_loopback_env()
        env.__enter__()
        self.addCleanup(lambda: env.__exit__(None, None, None))
        explicit_loopback = pinned_env({"FI_GW_ALLOW_LOOPBACK_HTTP": "1"})
        explicit_loopback.__enter__()
        self.addCleanup(
            lambda: explicit_loopback.__exit__(None, None, None))

        self.state = _OriginState()
        self.origin = ThreadingHTTPServer(
            ("127.0.0.1", 0), _origin_handler(self.state))
        self.origin.daemon_threads = True
        self.origin_thread = start_test_server(self.origin, "ns-origin")
        self.origin_url = "http://127.0.0.1:%d" % self.origin.server_port

        from fi_gateway import GatewayHandler
        from gateway.admission import AdmissionController
        from gateway.config import ClientCredential, GatewayConfig, RouteContext
        from gateway.credentials import route_state
        from gateway.providers.freeinference import FIConfig
        from gateway.security import PrincipalResolver
        from tests.support.gateway_test_support import (
            bind_gateway_handler,
            restore_gateway_handler,
        )

        self.handler = GatewayHandler
        self.config = GatewayConfig(
            upstream=self.origin_url,
            max_concurrent_global=8,
            max_retries_small=0,
            retry_base_seconds=0,
            retry_max_seconds=0,
            retry_jitter=0,
            retry_total_seconds=1,
            client_identity_mode="authenticated",
            client_credentials=(ClientCredential("ci", CLIENT_SECRET),),
            allow_legacy_credential_passthrough=True,
        )
        route = RouteContext("freeinference", self.origin_url, "/")
        self.controller = AdmissionController(
            self.config, route=route, account="freeinference")
        route_state.sync_known_environments(
            {"freeinference": self.origin_url})
        self.addCleanup(
            lambda: route_state.sync_known_environments(()))
        self.log_file = tempfile.NamedTemporaryFile(
            prefix="fi-ns-gw-log-", suffix=".jsonl", delete=False,
            # Text mode: the gateway writes str log lines (json.dumps +
            # newline). The binary default would raise TypeError on every
            # request and trip the process-global degraded-logging flags.
            mode="w",
        )
        self.addCleanup(self._close_log)
        self.saved = bind_gateway_handler(
            GatewayHandler,
            config=self.config,
            controllers={"freeinference": self.controller},
            log_file=self.log_file,
            adapter=FreeInferenceAdapter(FIConfig(
                translate_tool_names=True)),
        )
        self.handler.principal_resolver = PrincipalResolver(
            permissions_by_client=self.config.client_permissions,
            quotas_by_client=self.config.client_quotas,
        )
        self.addCleanup(
            lambda: restore_gateway_handler(GatewayHandler, self.saved))
        self.gateway = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.gateway.daemon_threads = True
        self.gateway_thread = start_test_server(self.gateway, "ns-gateway")
        self.addCleanup(self._stop_gateway)

    def _close_log(self):
        try:
            self.log_file.close()
        except Exception:
            pass
        try:
            os.unlink(self.log_file.name)
        except OSError:
            pass

    def _stop_gateway(self):
        self.gateway.shutdown()
        self.gateway.server_close()
        self.gateway_thread.join(timeout=5)
        self.origin.shutdown()
        self.origin.server_close()
        self.origin_thread.join(timeout=5)
        self.controller.close()

    @property
    def base(self):
        return "http://127.0.0.1:%d" % self.gateway.server_port

    def post(self, path, payload):
        return self.http_request(
            self.base + path,
            method="POST",
            body=json.dumps(payload).encode(),
            headers={
                "Content-Type": "application/json",
                "X-FI-Gateway-Credential": CLIENT_SECRET,
            },
            timeout=10.0,
        )

    def test_namespaced_tools_arrive_flat_and_response_returns_unchanged(self):
        status, _headers, body = self.post("/v1/responses", NAMESPACE_BODY)
        self.assertEqual(status, 200)
        # The client receives the canonical dotted name after reverse translation
        self.assertEqual(json.loads(body), json.loads(CLIENT_EXPECTED_BODY))
        hits = self.state.snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["path"], "/v1/responses")
        upstream_tools = json.loads(hits[0]["body"])["tools"]
        # The upstream received provider-legal aliases (no dots)
        self.assertEqual(
            [t["name"] for t in upstream_tools],
            ["muse_write_file", "muse_read_file"],
        )
        self.assertTrue(
            all(t.get("type") == "function" for t in upstream_tools)
        )
        self.assertFalse(
            any(t.get("type") == "namespace" for t in upstream_tools)
        )
        # Inner fields survive the gateway round trip.
        self.assertEqual(upstream_tools[0]["description"], "Write a file.")
        self.assertEqual(
            upstream_tools[0]["parameters"],
            {"type": "object", "properties": {}},
        )
        self.assertFalse(upstream_tools[0]["strict"])

    def test_flat_tools_are_forwarded_without_rewrite(self):
        tools = [
            {"type": "function", "name": "muse.write_file",
             "description": "Write a file."},
            {"type": "function", "name": "other"},
        ]
        payload = {"model": "test-model", "input": "hi", "tools": tools}
        status, _headers, body = self.post("/v1/responses", payload)
        self.assertEqual(status, 200)
        # The client receives the canonical name (the upstream echoes alias)
        self.assertEqual(json.loads(body), json.loads(CLIENT_EXPECTED_BODY))
        hits = self.state.snapshot()
        self.assertEqual(len(hits), 1)
        # The upstream received aliases (muse.write_file -> muse_write_file)
        upstream_tools = json.loads(hits[0]["body"])["tools"]
        self.assertEqual(
            [t["name"] for t in upstream_tools],
            ["muse_write_file", "other"],
        )

    def test_duplicate_name_is_refused_without_upstream_dispatch(self):
        payload = {
            "model": "test-model",
            "input": "hi",
            "tools": [
                {"type": "function", "name": "muse.write_file"},
                NAMESPACE_BODY["tools"][0],
            ],
        }
        status, _headers, body = self.post("/v1/responses", payload)
        # Observed gateway envelope for the typed pre-dispatch refusal
        # (AdapterCapabilitiesError -> capability_error, NOT_SENT).
        self.assertEqual(status, 502)
        envelope = json.loads(body)
        self.assertEqual(
            envelope.get("upstream_failure_category"), "capability_error"
        )
        # No upstream socket was opened for the refused request.
        self.assertEqual(self.state.snapshot(), [])

    def test_non_function_inner_tool_is_refused_without_upstream_dispatch(self):
        payload = {
            "model": "test-model",
            "input": "hi",
            "tools": [
                {
                    "type": "namespace",
                    "name": "muse",
                    "tools": [{"type": "web_search", "name": "search"}],
                }
            ],
        }
        status, _headers, body = self.post("/v1/responses", payload)
        self.assertEqual(status, 502)
        envelope = json.loads(body)
        self.assertEqual(
            envelope.get("upstream_failure_category"), "capability_error"
        )
        self.assertEqual(self.state.snapshot(), [])


if __name__ == "__main__":
    unittest.main()
