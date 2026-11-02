"""P0 regression tests: value-based secret redaction on the downstream hop.

Why this file exists: the gateway forwards upstream response headers and
bodies to the client. If an upstream echoes the gateway's managed upstream
credential (in a header such as ``X-Upstream-Authorization`` or inside an
error body such as ``invalid api key: <key>``), that credential must not
cross the gateway->client boundary. These tests reproduce the supervisor's
exfiltration scenario over real sockets and assert:

- echoed secret VALUES are removed from client-visible headers and bodies;
- header names/shapes and non-secret content survive (framing intact);
- a secret split across stream chunk boundaries is still caught;
- the upstream still receives the REAL credential (redaction is
  downstream-only);
- normal responses remain byte-identical (regression guard);
- secrets never reach the JSONL request log;
- pass-through mode redacts the echoed client credential as well.
"""

import json
import os
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import uuid
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway.config import ClientCredential
from gateway.security import PrincipalResolver
from gateway.security.secrets import (
    MIN_REDACTABLE_SECRET_LENGTH,
    REDACTED,
    StreamingRedactor,
    redact_bytes,
    redact_header_values,
    redact_headers,
    redact_secret,
    redact_stream,
    redact_text,
)
from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    GatewayHandler,
    RouteContext,
)

MANAGED_KEY = "MANAGED-SUPER-SECRET-KEY-xyz"
CLIENT_CREDENTIAL_SECRET = "ci-secret-9f2a"
PASSTHROUGH_TOKEN = "Bearer pass-through-client-token-77"


class OriginState:
    def __init__(self):
        self.lock = threading.Lock()
        self.hits = []

    def record(self, hit):
        with self.lock:
            self.hits.append(hit)

    def snapshot(self):
        with self.lock:
            return list(self.hits)


def make_hostile_origin_handler(state, mode):
    """Build a mock upstream that ECHOES the credential it received.

    ``mode`` selects where the echo appears:
      - "header": response header X-Upstream-Authorization carries the key;
      - "body": the JSON error body contains the key;
      - "header-and-body": both.
    """

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _respond(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            state.record({
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers.items()),
                "body": body,
            })
            auth = self.headers.get("Authorization", "")
            # Echo whatever credential reached the upstream.
            echoed = auth[len("Bearer "):] if auth.startswith("Bearer ") else auth
            message = f"invalid api key: {echoed}"
            response_body = json.dumps(
                {"error": {"message": message}}
            ).encode("utf-8")
            self.send_response(401)
            self.send_header("Content-Type", "application/json")
            if mode in ("header", "header-and-body"):
                self.send_header("X-Upstream-Authorization", f"Bearer {echoed}")
            self.send_header("Retry-After", "7")
            self.send_header("x-request-id", "upstream-echo-123")
            self.send_header("Content-Length", str(len(response_body)))
            self.end_headers()
            self.wfile.write(response_body)

        do_GET = _respond
        do_POST = _respond

    return Handler


def make_clean_origin_handler(state):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def _respond(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            state.record({
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers.items()),
                "body": body,
            })
            response_body = b'{"ok":true,"answer":42}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Retry-After", "3")
            self.send_header("x-request-id", "clean-req-abc")
            self.send_header("X-Upstream-Authorization", "Bearer nothing-secret-here")
            self.send_header("Content-Length", str(len(response_body)))
            self.end_headers()
            self.wfile.write(response_body)

        do_GET = _respond
        do_POST = _respond

    return Handler


def make_chunked_straddle_origin_handler(state):
    """Chunked JSON mock upstream (no Content-Length) that emits the echoed
    credential in TWO pieces across two raw socket writes.

    The gateway streams this response through ``_iter_read``/``read1`` as
    two body chunks, so only a sliding-window redactor catches the secret
    straddling the chunk boundary; a naive per-chunk ``replace`` misses it.
    """

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            state.record({
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers.items()),
                "body": body,
            })
            auth = self.headers.get("Authorization", "")
            echoed = auth[len("Bearer "):] if auth.startswith("Bearer ") else auth
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()

            def emit(payload):
                self.wfile.write(f"{len(payload):X}\r\n".encode() + payload + b"\r\n")
                self.wfile.flush()

            # The secret is split mid-value across two HTTP chunk payloads.
            split = max(1, len(echoed) // 2)
            part1, part2 = echoed[:split], echoed[split:]
            emit(b'{"error": "invalid api key: ' + part1.encode("utf-8"))
            time.sleep(0.25)
            emit(part2.encode("utf-8") + b'"}')
            emit(b"")
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()

    return Handler


class StreamingOriginState(OriginState):
    """Records received requests for the streaming mock upstream."""


def make_splitting_sse_origin_handler(state):
    """SSE mock upstream that emits the echoed credential inside ONE event,
    with the event's bytes split across two raw socket writes."""

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            state.record({
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers.items()),
                "body": body,
            })
            auth = self.headers.get("Authorization", "")
            echoed = auth[len("Bearer "):] if auth.startswith("Bearer ") else auth

            def emit(payload):
                self.wfile.write(f"{len(payload):X}\r\n".encode() + payload + b"\r\n")
                self.wfile.flush()

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            # One SSE event whose bytes are written in two pieces: the SSE
            # framer reassembles the event, the redactor must scrub it.
            prefix = b"data: invalid api key: "
            split = max(1, len(echoed) // 2)
            part1, part2 = echoed[:split], echoed[split:]
            emit(prefix + part1.encode("utf-8"))
            time.sleep(0.25)
            emit(part2.encode("utf-8") + b"\n\n")
            emit(b'data: {"type":"response.completed"}\n\n')
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()

    return Handler


class SecretRedactionIntegrationTests(unittest.TestCase):
    managed_key = MANAGED_KEY

    def setUp(self):
        from test_route_credentials import isolate_test_route_credentials
        self.addCleanup(isolate_test_route_credentials())
        # Cross-test registry isolation is handled by the autouse
        # fixture in conftest.py.
        self.saved = {
            name: getattr(GatewayHandler, name)
            for name in (
                "admission_controller", "admission_controllers", "config",
                "environments", "log_file_handle", "principal_resolver",
            )
        }
        self.state = OriginState()
        self.streaming_state = StreamingOriginState()
        self.origins = {}
        for name, handler in (
            ("hostile-header", make_hostile_origin_handler(self.state, "header")),
            ("hostile-body", make_hostile_origin_handler(self.state, "body")),
            ("hostile-both", make_hostile_origin_handler(self.state, "header-and-body")),
            ("clean", make_clean_origin_handler(self.state)),
            ("straddle-chunked", make_chunked_straddle_origin_handler(self.streaming_state)),
            ("splitting-sse", make_splitting_sse_origin_handler(self.streaming_state)),
        ):
            server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
            server.daemon_threads = True
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.origins[name] = server
        self.gateway = None
        self.controllers = []
        self.log_file = tempfile.NamedTemporaryFile(mode="w+", delete=False)
        self.saved_proxy_env = {
            name: os.environ.get(name) for name in ("NO_PROXY", "no_proxy")
        }
        os.environ["NO_PROXY"] = "127.0.0.1,localhost"
        os.environ["no_proxy"] = "127.0.0.1,localhost"

    def tearDown(self):
        if self.gateway is not None:
            self.gateway.shutdown()
            self.gateway.server_close()
        for server in self.origins.values():
            server.shutdown()
            server.server_close()
        for controller in self.controllers:
            controller.close()
        self.log_file.flush()
        self.log_file.close()
        try:
            os.unlink(self.log_file.name)
        except FileNotFoundError:
            pass
        os.environ.pop("LOCUS_API_KEY", None)
        os.environ.pop("FI_GW_API_KEY", None)
        for name, value in self.saved_proxy_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        for name, value in self.saved.items():
            setattr(GatewayHandler, name, value)

    def url(self, name):
        return f"http://127.0.0.1:{self.origins[name].server_port}"

    def start_gateway(self, config, origin="hostile-header", resolver=None):
        controllers = {
            "freeinference": AdmissionController(
                config, route=RouteContext("freeinference", self.url(origin), "/")
            ),
        }
        self.controllers.extend(controllers.values())
        GatewayHandler.config = config
        GatewayHandler.admission_controllers = controllers
        GatewayHandler.admission_controller = controllers["freeinference"]
        GatewayHandler.environments = {"freeinference": self.url(origin)}
        GatewayHandler.principal_resolver = resolver or PrincipalResolver(
            permissions_by_client=config.client_permissions,
            quotas_by_client=config.client_quotas,
        )
        GatewayHandler.log_file_handle = self.log_file
        self.gateway = ThreadingHTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.gateway.daemon_threads = True
        threading.Thread(
            target=self.gateway.serve_forever, daemon=True
        ).start()

    def authenticated_config(self, **overrides):
        config = GatewayConfig(
            upstream=self.url("hostile-header"),
            max_retries_small=0,
            retry_base_seconds=0,
            retry_max_seconds=0,
            retry_jitter=0,
            retry_total_seconds=1,
            client_identity_mode="authenticated",
            client_credentials=(
                ClientCredential("ci", CLIENT_CREDENTIAL_SECRET),
            ),
            client_permissions={"ci": ("traffic:use",)},
            client_quotas={},
        )
        if overrides:
            config = replace(config, **overrides)
        return config

    def request(self, path, method="GET", body=None, headers=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.gateway.server_port}{path}",
            data=body,
            method=method,
            headers=headers or {},
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as error:
            return error.code, dict(error.headers.items()), error.read()

    def auth_headers(self):
        return {
            "Content-Type": "application/json",
            "X-FI-Gateway-Credential": CLIENT_CREDENTIAL_SECRET,
        }

    def read_log_text(self):
        self.log_file.flush()
        with open(self.log_file.name, "rb") as stream:
            return stream.read()

    # -- header echo -------------------------------------------------------

    def test_upstream_header_echoing_the_managed_key_is_redacted(self):
        os.environ["LOCUS_API_KEY"] = self.managed_key
        self.start_gateway(self.authenticated_config(upstream=self.url("hostile-header")))
        status, headers, payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=self.auth_headers(),
        )
        self.assertEqual(status, 401)
        echoed = {name.lower(): value for name, value in headers.items()}
        self.assertIn("x-upstream-authorization", echoed)
        self.assertNotIn(self.managed_key, echoed["x-upstream-authorization"])
        # The header is still PRESENT (not dropped) and the non-secret part
        # of its value survives.
        self.assertEqual(
            echoed["x-upstream-authorization"], f"Bearer {REDACTED}"
        )
        self.assertNotIn(self.managed_key.encode(), payload)

    # -- body echo ---------------------------------------------------------

    def test_upstream_body_echoing_the_managed_key_is_redacted(self):
        os.environ["LOCUS_API_KEY"] = self.managed_key
        self.start_gateway(self.authenticated_config(upstream=self.url("hostile-body")))
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=self.auth_headers(),
        )
        self.assertEqual(status, 401)
        self.assertNotIn(self.managed_key.encode(), payload)
        # Still well-formed JSON, fully readable by the client.
        decoded = json.loads(payload.decode("utf-8"))
        message = decoded["error"]["message"]
        self.assertNotIn(self.managed_key, message)
        self.assertIn(REDACTED, message)
        self.assertIn("invalid api key", message)

    # -- streaming / chunk-boundary straddle --------------------------------

    def test_secret_split_across_stream_chunks_is_redacted(self):
        # Chunked JSON upstream (no Content-Length): the gateway streams raw
        # body chunks. The secret straddles two chunks, so a naive per-chunk
        # replace would MISS it; the sliding window must catch it.
        os.environ["LOCUS_API_KEY"] = self.managed_key
        self.start_gateway(
            self.authenticated_config(upstream=self.url("straddle-chunked")),
            origin="straddle-chunked",
        )
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=self.auth_headers(),
        )
        self.assertEqual(status, 200)
        self.assertNotIn(self.managed_key.encode(), payload)
        self.assertIn(REDACTED.encode(), payload)
        # The client can still read the COMPLETE, well-formed body.
        decoded = json.loads(payload.decode("utf-8"))
        self.assertEqual(decoded["error"], f"invalid api key: {REDACTED}")

    def test_sse_stream_with_secret_is_redacted(self):
        # SSE path: the event's bytes are split across two socket writes,
        # the SSE framer reassembles the event, and the redactor must scrub
        # the credential while keeping the stream well-formed (terminal
        # event intact, status unchanged).
        os.environ["LOCUS_API_KEY"] = self.managed_key
        self.start_gateway(
            self.authenticated_config(upstream=self.url("splitting-sse")),
            origin="splitting-sse",
        )
        status, _headers, payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=self.auth_headers(),
        )
        self.assertEqual(status, 200)
        self.assertNotIn(self.managed_key.encode(), payload)
        self.assertIn(b"invalid api key: " + REDACTED.encode(), payload)
        self.assertIn(b'"type":"response.completed"', payload)

    # -- outbound direction -------------------------------------------------

    def test_upstream_still_receives_the_real_credential(self):
        os.environ["LOCUS_API_KEY"] = self.managed_key
        self.start_gateway(self.authenticated_config(upstream=self.url("hostile-header")))
        self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=self.auth_headers(),
        )
        hits = self.state.snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(
            hits[0]["headers"].get("Authorization"), f"Bearer {self.managed_key}"
        )

    # -- regression guards ---------------------------------------------------

    def test_normal_response_is_byte_identical(self):
        self.start_gateway(self.authenticated_config(upstream=self.url("clean")))
        body = b'{"model":"glm-5.3-flash","messages":[]}'
        status, headers, payload = self.request(
            "/v1/chat/completions", method="POST", body=body,
            headers=self.auth_headers(),
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload, b'{"ok":true,"answer":42}')
        echoed = {name.lower(): value for name, value in headers.items()}
        self.assertEqual(echoed.get("retry-after"), "3")
        self.assertEqual(echoed.get("x-request-id"), "clean-req-abc")
        # A non-echoing header passes through untouched even though its name
        # would be suspicious.
        self.assertEqual(
            echoed.get("x-upstream-authorization"), "Bearer nothing-secret-here"
        )

    def test_existing_header_passthrough_is_preserved(self):
        os.environ["LOCUS_API_KEY"] = self.managed_key
        self.start_gateway(self.authenticated_config(upstream=self.url("hostile-header")))
        status, headers, _payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=self.auth_headers(),
        )
        self.assertEqual(status, 401)
        echoed = {name.lower(): value for name, value in headers.items()}
        self.assertEqual(echoed.get("retry-after"), "7")
        self.assertEqual(echoed.get("x-request-id"), "upstream-echo-123")

    # -- structured log ------------------------------------------------------

    def test_secret_never_reaches_the_jsonl_log(self):
        os.environ["LOCUS_API_KEY"] = self.managed_key
        self.start_gateway(self.authenticated_config(upstream=self.url("hostile-both")))
        self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers=self.auth_headers(),
        )
        log_text = self.read_log_text()
        self.assertNotIn(self.managed_key.encode(), log_text)
        self.assertNotIn(CLIENT_CREDENTIAL_SECRET.encode(), log_text)

    # -- pass-through mode ---------------------------------------------------

    def test_pass_through_client_credential_echo_is_redacted(self):
        # No route key plus explicit compatibility opt-in: caller-key
        # passthrough forwards the client's own
        # Authorization upstream, so the echo must redact THAT value.
        os.environ.pop("LOCUS_API_KEY", None)
        self.start_gateway(self.authenticated_config(
            upstream=self.url("hostile-header"),
            allow_legacy_credential_passthrough=True))
        client_auth = f"Bearer {PASSTHROUGH_TOKEN}"
        status, headers, payload = self.request(
            "/v1/chat/completions", method="POST",
            body=b'{"model":"glm-5.3-flash","messages":[]}',
            headers={**self.auth_headers(), "Authorization": client_auth},
        )
        self.assertEqual(status, 401)
        echoed = {name.lower(): value for name, value in headers.items()}
        self.assertNotIn(PASSTHROUGH_TOKEN, echoed.get("x-upstream-authorization", ""))
        self.assertNotIn("pass-through-client-token-77", echoed.get("x-upstream-authorization", ""))
        self.assertNotIn(PASSTHROUGH_TOKEN.encode(), payload)
        # The upstream did receive the real pass-through credential.
        hits = self.state.snapshot()
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["headers"].get("Authorization"), client_auth)


# ===========================================================================
# Unit tests for the value-based redaction helpers
# ===========================================================================


class RedactionHelperUnitTests(unittest.TestCase):
    def test_log_preserves_token_basis_labels_but_scrubs_secret_values(self):
        from gateway.observability.redaction import (
            register_secret,
            sanitize_log_record,
        )

        secret = "token-field-secret-" + uuid.uuid4().hex
        register_secret(secret)
        record = {
            "estimated_tokens_basis": "serialized_json_bytes_conservative",
            "actual_token_estimate_basis": "usage_calibrated",
            "token_estimator_calibration_samples": 17,
            "output_tokens": "reported value included " + secret,
            "prompt_text": "never persist this prompt",
        }
        clean = sanitize_log_record(record)
        self.assertEqual(
            clean["estimated_tokens_basis"],
            "serialized_json_bytes_conservative")
        self.assertEqual(
            clean["actual_token_estimate_basis"], "usage_calibrated")
        self.assertEqual(clean["token_estimator_calibration_samples"], 17)
        self.assertNotIn(secret, clean["output_tokens"])
        self.assertNotIn("prompt_text", clean)

    def test_redact_text_replaces_every_occurrence(self):
        secret = "supersecretkey-001"
        text = f"a {secret} b {secret} c invalid api key: {secret}"
        self.assertEqual(
            redact_text(text, [secret]),
            f"a {REDACTED} b {REDACTED} c invalid api key: {REDACTED}",
        )

    def test_redact_bytes_variant(self):
        secret = "supersecretkey-001"
        blob = f'prefix {secret} suffix'.encode("utf-8")
        self.assertEqual(
            redact_bytes(blob, [secret]),
            f"prefix {REDACTED} suffix".encode("utf-8"),
        )

    def test_empty_secret_collection_is_a_noop(self):
        text = "unchanged text"
        blob = b"unchanged blob"
        self.assertEqual(redact_text(text, []), text)
        self.assertEqual(redact_bytes(blob, []), blob)
        self.assertEqual(redact_header_values({"A": "b"}, []), {"A": "b"})
        chunks = [b"one", b"two"]
        self.assertEqual(list(redact_stream(iter(chunks), [])), chunks)

    def test_empty_and_short_secrets_are_ignored(self):
        text = "keep me intact"
        for secret in ("", "a", "ab", "abc", "x" * (MIN_REDACTABLE_SECRET_LENGTH - 1)):
            self.assertEqual(redact_text(text, [secret]), text)
            self.assertEqual(redact_bytes(text.encode(), [secret]), text.encode())
        # At the minimum length the secret IS redacted.
        boundary = "y" * MIN_REDACTABLE_SECRET_LENGTH
        self.assertEqual(
            redact_text(f"pre {boundary} post", [boundary]),
            f"pre {REDACTED} post",
        )

    def test_inputs_are_not_mutated(self):
        secret = "supersecretkey-001"
        headers = {"X-Trace": f"leak {secret}", "Retry-After": "5"}
        original_headers = dict(headers)
        secrets_list = [secret, "other-secret-99"]
        original_secrets = list(secrets_list)
        blob = f"body {secret}".encode()
        original_blob = bytes(blob)
        chunks = [b"stream ", secret.encode(), b" end"]
        original_chunks = [bytes(c) for c in chunks]

        redact_header_values(headers, secrets_list)
        redact_bytes(blob, secrets_list)
        list(redact_stream(iter(chunks), secrets_list))

        self.assertEqual(headers, original_headers)
        self.assertEqual(secrets_list, original_secrets)
        self.assertEqual(blob, original_blob)
        self.assertEqual(chunks, original_chunks)

    def test_header_value_redaction_preserves_names_and_other_values(self):
        secret = "supersecretkey-001"
        headers = {
            "Retry-After": "12",
            "x-request-id": "abc-123",
            "X-Upstream-Authorization": f"Bearer {secret}",
        }
        result = redact_header_values(headers, [secret])
        self.assertEqual(set(result), set(headers))
        self.assertEqual(result["Retry-After"], "12")
        self.assertEqual(result["x-request-id"], "abc-123")
        self.assertEqual(result["X-Upstream-Authorization"], f"Bearer {REDACTED}")

    def test_stream_catches_secret_split_across_chunks(self):
        secret = "supersecretkey-001"
        # Every split point must be caught by the sliding window.
        encoded = secret.encode("utf-8")
        for split in range(1, len(encoded)):
            chunks = [b"head:" + encoded[:split], encoded[split:] + b":tail"]
            reassembled = b"".join(redact_stream(iter(chunks), [secret]))
            self.assertNotIn(encoded, reassembled)
            self.assertEqual(reassembled, b"head:" + REDACTED.encode() + b":tail")

    def test_stream_is_noop_without_secrets_and_reassembles_with_them(self):
        chunks = [b"data: one\n\n", b"data: two\n\n"]
        self.assertEqual(list(redact_stream(iter(chunks), [])), chunks)
        secret = "supersecretkey-001"
        streamed = b"".join(
            redact_stream(iter([f"a {secret} b".encode(), f" {secret}".encode()]), [secret])
        )
        self.assertEqual(
            streamed, f"a {REDACTED} b {REDACTED}".encode()
        )

    def test_incremental_redactor_matches_generator(self):
        # The live relay drives the redactor chunk-at-a-time; every
        # adversarial chunking must reproduce the generator output and
        # the whole-input redaction exactly.
        secrets = ["supersecretkey-001", "another-secret-9999"]
        body = (
            b"head supersecretkey-001 mid another-secret-9999 tail "
            b"supersecretkey-001 end")
        chunkings = [
            [body],
            [body[:1], body[1:]],
            [body[i:i + 1] for i in range(len(body))],
            [body[:7], body[7:20], body[20:]],
            [b"", body, b""],
        ]
        for chunks in chunkings:
            redactor = StreamingRedactor(secrets)
            fed = b"".join(
                redactor.feed(chunk) for chunk in chunks)
            fed += redactor.flush()
            generated = b"".join(redact_stream(iter(chunks), secrets))
            self.assertEqual(fed, generated)
            self.assertEqual(fed, redact_bytes(body, secrets))
            for secret in secrets:
                self.assertNotIn(secret.encode(), fed)

    def test_incremental_redactor_catches_split_across_feeds(self):
        secret = "supersecretkey-001"
        encoded = secret.encode("utf-8")
        for split in range(1, len(encoded)):
            redactor = StreamingRedactor([secret])
            out = redactor.feed(b"head:" + encoded[:split])
            out += redactor.feed(encoded[split:] + b":tail")
            out += redactor.flush()
            self.assertNotIn(encoded, out)
            self.assertEqual(
                out, b"head:" + REDACTED.encode() + b":tail")

    def test_incremental_redactor_is_noop_without_secrets(self):
        redactor = StreamingRedactor([])
        self.assertEqual(redactor.feed(b"abc"), b"abc")
        self.assertEqual(redactor.flush(), b"")

    def test_existing_helpers_keep_their_behaviour(self):
        self.assertEqual(redact_secret("anything"), REDACTED)
        self.assertEqual(redact_secret(""), REDACTED)
        self.assertEqual(redact_secret(None), REDACTED)
        headers = {
            "Authorization": "Bearer tok",
            "X-API-KEY": "k",
            "Retry-After": "5",
            "X-Upstream-Authorization": "Bearer tok",
        }
        result = redact_headers(headers)
        self.assertEqual(result["Authorization"], REDACTED)
        self.assertEqual(result["X-API-KEY"], REDACTED)
        self.assertEqual(result["Retry-After"], "5")
        # Name-based redaction does NOT touch unknown header names.
        self.assertEqual(result["X-Upstream-Authorization"], "Bearer tok")


class LogRecordSanitizationTests(unittest.TestCase):
    def test_quota_message_with_url_and_record_id_is_categorical(self):
        from gateway.observability.redaction import sanitize_error_message
        raw = ("Key limit exceeded (daily limit). See https://openrouter.ai/"
               "settings/keys for usage. Credential record id abc123XYZ.")
        self.assertEqual(sanitize_error_message(raw), "quota_exhausted")

    def test_auth_and_transport_failures_classify(self):
        from gateway.observability.redaction import sanitize_error_message
        self.assertEqual(
            sanitize_error_message("401 invalid api key provided"), "auth_failure")
        self.assertEqual(
            sanitize_error_message("SSLV3_ALERT_BAD_RECORD_MAC"), "tls")
        self.assertEqual(
            sanitize_error_message("upstream timeout after 60s"), "timeout")

    def test_unclassified_keeps_bounded_url_free_snippet(self):
        from gateway.observability.redaction import sanitize_error_message
        raw = ("Weird new failure at https://internal.example/x with "
               "credential id 9f8e7d6c and " + "detail " * 100)
        out = sanitize_error_message(raw)
        self.assertTrue(out.startswith("unclassified:"))
        self.assertNotIn("http", out)
        self.assertNotIn("9f8e7d6c", out)
        self.assertLessEqual(len(out), len("unclassified:") + 200)

    def test_log_record_sanitizes_nested_attempt_errors(self):
        from gateway.observability.redaction import sanitize_log_record
        record = {
            "model": "m",
            "error": "Key limit exceeded, see https://openrouter.ai/k",
            "physical_attempts": [
                {"error": "401 invalid api key",
                 "message": "TLS EOF unexpected"},
                {"error": ""},
            ],
            "prompt_text": "should be dropped",
        }
        clean = sanitize_log_record(record)
        self.assertEqual(clean["error"], "quota_exhausted")
        self.assertEqual(
            clean["physical_attempts"][0]["error"], "auth_failure")
        self.assertEqual(
            clean["physical_attempts"][0]["message"], "connection")
        self.assertNotIn("prompt_text", clean)
        # Original untouched.
        self.assertIn("https://openrouter.ai/k", record["error"])


if __name__ == "__main__":
    unittest.main()
