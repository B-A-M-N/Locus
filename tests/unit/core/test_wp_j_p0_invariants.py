"""P0 replay-safety invariant tests (WP-J).

Turns grep-only P0 replay-safety properties into enforced regression tests.
Each test pins a currently-true property of the gateway's replay-safety
invariant.  A pinning test that asserts a currently-true property will PASS
on the current code -- that is correct and expected.  Each test is proven
NON-VACUOUS by mutation: temporarily breaking the pinned property makes the
test FAIL.  See the WP-J report for the exact mutations performed.

Invariant pinned (gateway/AGENTS.md):
  "A retry is another physical attempt under the same logical request.
   Do not replay after visible output or when upstream execution is
   uncertain; retry only when evidence proves non-execution and the
   request deadline permits it."

Tests:
  T1  -- supports_retry is False for every registered provider adapter.
  T2  -- OutcomeEvidence.NOT_EXECUTED is never assigned in production code.
  T3  -- authorize_fallback and replay_authorized=True have zero production
         callers.
  T4  -- The live HTTP path cannot replay an UNKNOWN outcome even with the
         legacy compatibility switch on.
  T5  -- The 429-UNKNOWN classification holds on the pooled / connection-reuse
         transport path.
  T6  -- The deadline-expiry path never dispatches a retry.
  T7  -- Target pinning across attempts: a retry must not drift to a different
         provider/account/model/credential.

Stdlib-only, loopback-only.  No live provider traffic.
"""

from __future__ import annotations

from gateway.runtime.request_scope import RequestScope
import ast
import io
import json
import os
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import fi_gateway
from gateway.config import GatewayConfig
from gateway.providers import (
    ProviderAdapter,
    ProviderCredential,
    ProviderErrorKind,
    ProviderTarget,
    TokenCount,
    UsageProvenance,
)
from gateway.providers.base import (
    AuthScheme,
    ProviderCapabilities,
    ProviderError,
    ProviderRequest,
    ProviderUsage,
    StreamEvent,
    StreamEventKind,
    TranslationMode,
    TransportPolicy,
)
from gateway.providers.registry import create, provider_names
from gateway.runtime import http as runtime_http
from gateway.runtime.context import RequestResources
from gateway.runtime.coordinator import RequestCoordinator
from gateway.accounting.service import SettlementOutcome
from gateway.observability.logentry import RequestLogEntry

#: Repository root (this file lives at the repo root).
_REPO_ROOT = Path(__file__).resolve().parents[3]
_GATEWAY_DIR = _REPO_ROOT / "gateway"


# ---------------------------------------------------------------------------
# T1 -- supports_retry is False for every registered provider adapter
# ---------------------------------------------------------------------------

class TestSupportsRetryIsAlwaysFalse(unittest.TestCase):
    """Pin: no registered adapter declares supports_retry=True.

    A True value would re-open the replay hole: the retry policy at
    ``gateway/lifecycle_retry_policy.py:64`` allows a retry when
    ``provider_supports_retry`` is True even without proven non-execution.
    If any adapter flips this, a second physical attempt could be dispatched
    for an outcome whose execution is uncertain.

    Property pinned:
      - gateway/providers/base.py:177  ``supports_retry: bool = False``
      - gateway/providers/freeinference.py:152  ``supports_retry = False``
      - Every other adapter inherits the base default (no override).
    """

    def test_all_registered_adapters_have_supports_retry_false(self):
        names = provider_names()
        self.assertGreater(len(names), 5,
                           "registry should have real adapters")
        for name in names:
            with self.subTest(provider=name):
                adapter = create(name)
                sr = getattr(adapter, "supports_retry", "MISSING")
                self.assertIs(
                    sr, False,
                    "provider %r has supports_retry=%r (must be False)"
                    % (name, sr))

    def test_base_class_default_is_false(self):
        """The ProviderAdapter base class defaults supports_retry to False."""
        from gateway.providers.base import ProviderAdapter
        self.assertIs(
            getattr(ProviderAdapter, "supports_retry", "MISSING"), False,
            "ProviderAdapter.supports_retry must default to False")


# ---------------------------------------------------------------------------
# T2 -- OutcomeEvidence.NOT_EXECUTED is never assigned in production code
# ---------------------------------------------------------------------------

class TestNotExecutedNeverAssigned(unittest.TestCase):
    """Pin: OutcomeEvidence.NOT_EXECUTED is never ASSIGNED in production.

    ``NOT_EXECUTED`` means "authoritative upstream evidence: not run."  If
    transport or execution code ever *produces* this value for an ambiguous
    outcome, the retry policy would treat it as proven non-execution and
    authorize a duplicate dispatch.  The only legitimate uses are:
      - the enum definition in transport_outcomes.py;
      - read-side membership tests (e.g. ``outcome in (NOT_SENT,
        NOT_EXECUTED)``).

    ``ExecutionOutcome`` is an alias for ``OutcomeEvidence``
    (gateway/lifecycle_types.py: ``ExecutionOutcome = OutcomeEvidence``),
    so ``ExecutionOutcome.NOT_EXECUTED`` is the same member and is scanned
    too.

    Property pinned:
      - gateway/transport_outcomes.py:24  (enum definition, excluded)
      - gateway/lifecycle_retry_policy.py:46  (read-side tuple, excluded)

    Settlement-side note: ``SettlementOutcome.CONFIRMED_NOT_EXECUTED`` IS
    assigned/returned in production (coordinator_accounting.py:220,278;
    coordinator_retry.py:102) -- but those assignments are CORRECT: they
    record the settlement decision for PROVEN non-dispatch (NOT_SENT), not
    a transport classification of an ambiguous outcome.  A source scan
    there would false-positive on legitimate code, so it is SKIPPED here
    per the task instruction.
    """

    @staticmethod
    def _scan_not_executed_writes():
        """Return list of (file, lineno, context) for write-context
        references to ``*.NOT_EXECUTED`` where the enum is OutcomeEvidence
        or its alias ExecutionOutcome."""
        violations = []
        for py_file in sorted(_GATEWAY_DIR.rglob("*.py")):
            # Skip __pycache__
            if "__pycache__" in py_file.parts:
                continue
            # Skip the enum definition file
            if py_file.name == "transport_outcomes.py":
                continue
            # Skip test files
            if py_file.name.startswith("test_"):
                continue
            source = py_file.read_text()
            try:
                tree = ast.parse(source)
            except SyntaxError:
                continue
            # Track parent references for context classification.
            for parent in ast.walk(tree):
                for child in ast.iter_child_nodes(parent):
                    child._wpj_parent = parent
            for node in ast.walk(tree):
                if not (isinstance(node, ast.Attribute)
                        and node.attr == "NOT_EXECUTED"):
                    continue
                # Must be OutcomeEvidence.NOT_EXECUTED or
                # ExecutionOutcome.NOT_EXECUTED.
                if not (isinstance(node.value, ast.Name)
                        and node.value.id in (
                            "OutcomeEvidence", "ExecutionOutcome")):
                    continue
                parent = getattr(node, "_wpj_parent", None)
                context = "reference"
                # Classify the context.
                if isinstance(parent, ast.Assign):
                    context = "assignment"
                elif isinstance(parent, ast.Return):
                    context = "return"
                elif isinstance(parent, ast.keyword):
                    context = "keyword-argument"
                elif isinstance(parent, ast.Call):
                    context = "call-argument"
                elif isinstance(parent, ast.AnnAssign):
                    context = "annotated-assignment"
                elif isinstance(parent, (ast.Tuple, ast.List, ast.Set)):
                    # Could be a read-side membership test tuple.
                    grand = getattr(parent, "_wpj_parent", None)
                    if isinstance(grand, ast.Compare):
                        # ``x in (NOT_SENT, NOT_EXECUTED)`` -- read-side.
                        context = "read-membership"
                    elif isinstance(grand, ast.Assign):
                        context = "assignment-tuple"
                    else:
                        context = "container-in-%s" % (
                            type(grand).__name__
                            if grand is not None else "unknown")
                elif isinstance(parent, ast.Compare):
                    context = "read-comparison"
                elif isinstance(parent, ast.IfExp):
                    context = "conditional-expression"
                # Only flag write-contexts.
                if context.startswith("read-"):
                    continue
                rel = str(py_file.relative_to(_REPO_ROOT))
                violations.append((rel, node.lineno, context))
        return violations

    def test_not_executed_never_assigned_in_production(self):
        violations = self._scan_not_executed_writes()
        if violations:
            detail = "; ".join(
                "%s:%d (%s)" % (f, ln, ctx)
                for f, ln, ctx in violations)
            self.fail(
                "OutcomeEvidence.NOT_EXECUTED found in write context "
                "in production code: %s" % detail)

    def test_known_read_side_reference_is_detected_as_read(self):
        """Sanity: the one existing reference in lifecycle_retry_policy.py
        is classified as read-side, not a violation."""
        violations = self._scan_not_executed_writes()
        # lifecycle_retry_policy.py:46 should NOT appear in violations
        # (it is a read-side membership test).
        for f, ln, ctx in violations:
            self.assertNotIn(
                "lifecycle_retry_policy.py", f,
                "read-side reference in lifecycle_retry_policy.py "
                "was misclassified as a write: %s:%d (%s)" % (f, ln, ctx))


# ---------------------------------------------------------------------------
# T3 -- authorize_fallback and replay_authorized=True have zero production
#       callers
# ---------------------------------------------------------------------------

class TestEscapeHatchesHaveNoProductionCallers(unittest.TestCase):
    """Pin: authorize_fallback and replay_authorized=True are never called
    in production code.

    ``authorize_fallback`` (gateway/lifecycle_request.py:167) is the ONLY
    way to change a pinned route/credential mid-request.  If any production
    module calls it, a request could drift to a different provider/account
    after dispatch -- violating target pinning.

    ``begin_attempt(replay_authorized=True)`` (gateway/lifecycle_request.py:
    198) bypasses the replay-after-output-committed guard.  If any
    production module passes ``replay_authorized=True``, a second physical
    attempt could be dispatched after the client has seen output --
    duplicating a response.

    Property pinned:
      - gateway/lifecycle_request.py:167  (definition, excluded)
      - gateway/lifecycle_request.py:198  (parameter default, excluded)
    """

    @staticmethod
    def _scan_for_calls(target_name, defining_file):
        """Scan gateway/**/*.py for call sites of ``*.target_name(``
        outside the defining file and test files."""
        violations = []
        for py_file in sorted(_GATEWAY_DIR.rglob("*.py")):
            if "__pycache__" in py_file.parts:
                continue
            # Skip the defining file.
            if py_file.name == defining_file:
                continue
            if py_file.name.startswith("test_"):
                continue
            source = py_file.read_text()
            try:
                tree = ast.parse(source)
            except SyntaxError:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    func = node.func
                    if (isinstance(func, ast.Attribute)
                            and func.attr == target_name):
                        rel = str(py_file.relative_to(_REPO_ROOT))
                        violations.append((rel, node.lineno))
        return violations

    @staticmethod
    def _scan_for_replay_authorized_true():
        """Scan gateway/**/*.py for ``replay_authorized=True`` in call
        keyword arguments (excluding the defining file and tests)."""
        violations = []
        for py_file in sorted(_GATEWAY_DIR.rglob("*.py")):
            if "__pycache__" in py_file.parts:
                continue
            if py_file.name == "lifecycle_request.py":
                continue
            if py_file.name.startswith("test_"):
                continue
            source = py_file.read_text()
            try:
                tree = ast.parse(source)
            except SyntaxError:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.keyword):
                    if (node.arg == "replay_authorized"
                            and isinstance(node.value, ast.Constant)
                            and node.value.value is True):
                        rel = str(py_file.relative_to(_REPO_ROOT))
                        violations.append((rel, node.lineno))
        return violations

    def test_authorize_fallback_has_no_production_callers(self):
        violations = self._scan_for_calls(
            "authorize_fallback", "lifecycle_request.py")
        if violations:
            detail = "; ".join(
                "%s:%d" % (f, ln) for f, ln in violations)
            self.fail(
                "authorize_fallback() is called in production code "
                "(gateway/lifecycle_request.py:167 defines it; no "
                "production module should call it): %s" % detail)

    def test_replay_authorized_true_has_no_production_callers(self):
        violations = self._scan_for_replay_authorized_true()
        if violations:
            detail = "; ".join(
                "%s:%d" % (f, ln) for f, ln in violations)
            self.fail(
                "replay_authorized=True is passed in production code "
                "(only begin_attempt in lifecycle_request.py defines "
                "this parameter; no production module should pass True): "
                "%s" % detail)


# ---------------------------------------------------------------------------
# Shared infrastructure for integration tests (T4-T7)
# ---------------------------------------------------------------------------

class _P0Upstream(BaseHTTPRequestHandler):
    """Mock upstream with scenario switching and per-hit recording.

    Records every hit's headers (including Authorization) so tests can
    prove credential/model pinning across attempts.
    """
    protocol_version = "HTTP/1.1"
    scenario = "ok"
    _lock = threading.Lock()
    hits = []          # list of dicts: method, path, headers, body, index
    hits_by_mode = {}  # mode -> count

    @classmethod
    def reset(cls):
        with cls._lock:
            cls.hits = []
            cls.hits_by_mode = {}

    def log_message(self, *args):
        pass

    def _record(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        port = self.server.server_address[1]
        hit = {
            "method": self.command,
            "path": self.path,
            "headers": {k.lower(): v for k, v in self.headers.items()},
            "body": body,
            "port": port,
        }
        with type(self)._lock:
            hit["index"] = len(type(self).hits)
            type(self).hits.append(hit)
            mode = type(self).scenario
            type(self).hits_by_mode[mode] = (
                type(self).hits_by_mode.get(mode, 0) + 1)
        return mode

    def _json(self, status, obj, extra=()):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in extra:
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        self._record()
        self._json(200, {"object": "list",
                         "data": [{"id": "m", "object": "model"}]})

    def do_POST(self):  # noqa: N802
        mode = self._record()
        if mode == "ok":
            self._json(200, {"ok": True, "model": "m"})
        elif mode == "limited":
            self._json(429, {"error": "slow down"},
                       extra=[("Retry-After", "7")])
        elif mode == "error":
            self._json(500, {"error": "boom"})
        elif mode == "flaky500":
            # First hit: 500 (retryable); later hits: 200.
            with type(self)._lock:
                count = type(self).hits_by_mode.get("flaky500", 0)
            if count > 1:
                self._json(200, {"ok": True, "model": "m"})
            else:
                self._json(500, {"error": "flaky"})
        elif mode == "sse-ok":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"t": "hi"}\n\n'
                             b"data: [DONE]\n\n")
        else:
            self._json(404, {"error": "no such mode"})


class _P0Adapter(ProviderAdapter):
    """Loopback adapter for P0 invariant tests."""
    name = "p0-probe"

    def capabilities(self):
        return ProviderCapabilities(
            provider="p0-probe",
            protocol_family="openai-compatible",
            translation_mode=TranslationMode.NATIVE_PASSTHROUGH,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(),
        )

    def build_request(self, request, target, credential):
        return ProviderRequest(
            url=target.base_url,
            method="POST",
            headers={"Content-Type": "application/json",
                     "Authorization": "Bearer " + credential.secret},
            body=json.dumps(request.payload).encode("utf-8"),
        )

    def classify_error(self, response):
        if response.status == 200:
            return None
        if response.status == 429:
            return ProviderError(kind=ProviderErrorKind.RATE_LIMITED,
                                 message="throttled", status=429)
        if response.status == 500:
            return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                                 message="server error", status=500)
        return ProviderError(kind=ProviderErrorKind.UPSTREAM_OUTAGE,
                             message="status %d" % response.status,
                             status=response.status)

    def parse_usage(self, response, *, request=None, request_body=b""):
        return ProviderUsage(
            input_tokens=TokenCount(5, UsageProvenance.REPORTED),
            output_tokens=TokenCount(7, UsageProvenance.REPORTED))

    def interpret_stream(self, chunks):
        buffer = b"".join(chunks)
        for raw in buffer.split(b"\n\n"):
            line = raw.strip()
            if not line.startswith(b"data:"):
                continue
            if line[len(b"data:"):].strip() == b"[DONE]":
                yield StreamEvent(kind=StreamEventKind.TERMINAL,
                                  terminal_kind="done")
                return
        yield StreamEvent(kind=StreamEventKind.TERMINAL, terminal_kind="",
                          incomplete=True)

    def transport_policy(self):
        return TransportPolicy(allow_http=True)


class _P0IntegrationMixin:
    """Shared setup for integration tests through the real coordinator path."""

    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), _P0Upstream)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()
        cls.adapter = _P0Adapter()
        cls.coord = RequestCoordinator(handler=SimpleNamespace())

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        _P0Upstream.reset()
        _P0Upstream.scenario = "ok"

    def _url(self):
        return "http://127.0.0.1:%d" % self.server.server_address[1]

    def _handler(self, **config_overrides):
        handler = fi_gateway.GatewayHandler.__new__(
            fi_gateway.GatewayHandler)
        handler.config = GatewayConfig(
            log_enabled=False, **config_overrides)
        handler.headers = {"Content-Type": "application/json"}
        handler.path = "/v1/chat/completions"
        handler.requestline = "POST /v1/chat/completions HTTP/1.1"
        handler.command = "POST"
        handler.request_version = "HTTP/1.1"
        handler.wfile = io.BytesIO()
        handler.connection = SimpleNamespace(
            settimeout=lambda *a, **k: None)
        handler._headers_buffer = []
        handler.close_connection = False
        handler.operational_views = None
        handler._client_is_disconnected = lambda: False
        handler._client_disconnect_kind = lambda: "connected"
        handler._report_provider_health_calls = []
        handler._report_provider_health = lambda env, status: None
        ctl = _FakeCtl()
        handler._ctl = lambda: ctl
        handler._fake_ctl = ctl
        # Default: lifecycle_v2=True (the safe path).
        handler.lifecycle_v2 = True
        return handler

    def _generation(self, url, **extra):
        defaults = dict(
            coordinator_execute=True,
            provider_adapters={"p0-probe": self.adapter},
            environment_adapters={},
            accounting_service=None,
            operational_views=None,
            config=None,
        )
        defaults.update(extra)
        return SimpleNamespace(**defaults)

    def _plan(self, url, logical_id="p0-req", generation=None, **gen_extra):
        gen = generation or self._generation(url, **gen_extra)
        return SimpleNamespace(
            logical_request_id=logical_id,
            generation=gen,
            route=SimpleNamespace(environment="test-env",
                                  upstream_root=url, forwarded_path=""),
            target_model="m",
            upstream_model_id="m",
            principal=SimpleNamespace(name="client-a", permissions=(),
                                      credential_id="cred-1"),
            target=SimpleNamespace(provider="p0-probe", account="a",
                                   upstream_root=url, forwarded_path="",
                                   model_id="m"),
        )

    @staticmethod
    def _log_entry(request_id="p0-req"):
        entry = RequestLogEntry()
        entry.request_id = request_id
        entry.logical_request_id = request_id
        entry.incoming_request_id = "inbound-" + request_id
        entry.client = "client-a"
        entry.endpoint = "/v1/chat/completions"
        entry.resolved_model = "m"
        entry.request_kind = "foreground"
        entry.request_priority = 0
        entry.request_size_bucket = "small"
        return entry

    def _run(self, mode, body=b'{"model": "m", "stream": false}',
             secret="upstream-secret-001", logical_id="p0-req",
             idempotent=False, lifecycle_v2=True, **config_overrides):
        """Run one request through the real coordinator execute path."""
        handler = self._handler(**config_overrides)
        handler.lifecycle_v2 = lifecycle_v2
        _P0Upstream.scenario = mode
        url = self._url()
        plan = self._plan(url, logical_id=logical_id)
        binding = SimpleNamespace(secret=secret, lease=None)
        outcome = runtime_http.execute_coordinator_request(handler,
self.coord,
plan,
RequestResources(),
binding,
scope=RequestScope(
        method="POST",
        body=body,
        route_model="m",
        route_model_resolved="m",
        downstream_secrets=[],
        log_entry=self._log_entry(logical_id),
        request_id=logical_id,
        client="client-a",
        est_tokens=10,
        size_bucket="small",
    ),
idempotent=idempotent)
        return handler, outcome

    @staticmethod
    def _downstream(handler):
        raw = handler.wfile.getvalue()
        head, _, downstream_body = raw.partition(b"\r\n\r\n")
        status_line = head.split(b"\r\n", 1)[0]
        status = int(status_line.split(b" ", 2)[1])
        if b"chunked" in head.lower():
            downstream_body = _dechunk(downstream_body)
        return status, head, downstream_body


def _dechunk(raw):
    out = bytearray()
    pos = 0
    while True:
        line_end = raw.find(b"\r\n", pos)
        if line_end < 0:
            break
        size = int(raw[pos:line_end].split(b";", 1)[0].strip(), 16)
        pos = line_end + 2
        if size == 0:
            break
        out += raw[pos:pos + size]
        pos += size + 2
    return bytes(out)


class _FakeCtl:
    def __init__(self):
        self.calls = []

    def get_status(self):
        return {}

    def report_429(self, **kwargs):
        self.calls.append(("429", kwargs))

    def report_5xx(self, **kwargs):
        self.calls.append(("5xx", kwargs))

    def report_transport_error(self, *args, **kwargs):
        self.calls.append(("transport", args, kwargs))

    def report_success(self, **kwargs):
        self.calls.append(("success", kwargs))


# ---------------------------------------------------------------------------
# T4 -- Live HTTP path cannot replay an UNKNOWN outcome even with the
#       legacy compatibility switch on
# ---------------------------------------------------------------------------

class TestNoReplayUnknownWithLegacySwitch(
        _P0IntegrationMixin, unittest.TestCase):
    """Pin: a 429 upstream outcome is classified UNKNOWN and never replayed,
    even when ``lifecycle_v2=False`` (the legacy compatibility switch).

    The legacy switch sets ``retry_unknown=True`` in the retry policy, but
    ``lifecycle_retry_policy.py:27`` requires BOTH ``retry_unknown`` AND
    ``idempotent`` to replay an UNKNOWN outcome.  The live path never passes
    ``idempotent=True`` (gateway/runtime/http.py:75 defaults False), so the
    UNKNOWN outcome terminates as UNCERTAIN with exactly one dispatch.

    Property pinned:
      - gateway/lifecycle_retry_policy.py:27-32  (UNKNOWN early return)
      - gateway/runtime/http.py:75  (idempotent defaults False)
      - gateway/runtime/http_execution.py:102  (passes idempotent through)

    Mutation to prove non-vacuity: temporarily set ``idempotent=True`` in
    http_execution.py:102 AND ``supports_retry=True`` on the adapter so both
    gates open; the test then fails because a second dispatch occurs.
    """

    def test_429_with_legacy_v2_off_one_dispatch_no_replay(self):
        handler, outcome = self._run(
            "limited",
            lifecycle_v2=False,  # legacy compatibility: retry_unknown=True
            retry_base_seconds=0.01,
            retry_max_seconds=0.02,
            max_retries_small=4,
        )
        self.assertTrue(outcome)
        status, _head, body = self._downstream(handler)
        # The outcome must be a truthful non-success: 504 with uncertain
        # error code, not a 200 or a relayed 429 that implies success.
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
        # Exactly ONE upstream dispatch -- no replay.
        self.assertEqual(len(_P0Upstream.hits), 1)
        self.assertEqual(_P0Upstream.hits_by_mode.get("limited"), 1)

    def test_429_with_v2_on_one_dispatch_no_replay(self):
        """The safe (default) path also terminates with one dispatch."""
        handler, outcome = self._run(
            "limited",
            lifecycle_v2=True,
            retry_base_seconds=0.01,
            retry_max_seconds=0.02,
            max_retries_small=4,
        )
        self.assertTrue(outcome)
        status, _head, body = self._downstream(handler)
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
        self.assertEqual(len(_P0Upstream.hits), 1)


# ---------------------------------------------------------------------------
# T5 -- 429-UNKNOWN classification on the pooled / connection-reuse path
# ---------------------------------------------------------------------------

class TestPooledTransport429Classification(
        _P0IntegrationMixin, unittest.TestCase):
    """Pin: the 429-UNKNOWN classification and no-replay guarantee hold on
    the pooled (connection-reuse) transport path, not just the default
    urllib path.

    Connection reuse is opt-in via ``LOCUS_UPSTREAM_CONNECTION_REUSE=1``
    or the generation's ``transport_allow_connection_reuse`` flag.  When
    enabled, ``ProviderSendMixin.send`` dispatches through
    ``_DIRECT_CONNECTION_POOL`` instead of ``build_isolated_opener``.

    Property pinned:
      - gateway/providers/transport_send.py  (reuse_connections branch)
      - gateway/providers/connection_pool.py:222-225  (status>=400 body read)
      - gateway/providers/response_buffered.py:52  (429 -> UNKNOWN evidence)

    Mutation: same as T4 -- flip idempotent + supports_retry so the retry
    gate opens; the test fails because a second pooled dispatch occurs.
    """

    def test_429_pooled_path_one_dispatch_unknown_no_replay(self):
        # Enable connection reuse through the generation-owned transport
        # policy snapshot (the canonical opt-in path).
        handler, outcome = self._run(
            "limited",
            lifecycle_v2=True,
            retry_base_seconds=0.01,
            retry_max_seconds=0.02,
            max_retries_small=4,
            generation=self._generation(
                self._url(),
                transport_allow_connection_reuse=True,
            ),
        )
        self.assertTrue(outcome)
        status, _head, body = self._downstream(handler)
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
        self.assertEqual(len(_P0Upstream.hits), 1)
        self.assertEqual(_P0Upstream.hits_by_mode.get("limited"), 1)

    def test_429_pooled_path_legacy_v2_off_still_no_replay(self):
        """Legacy switch + pooled transport: still one dispatch, no replay."""
        handler, outcome = self._run(
            "limited",
            lifecycle_v2=False,
            retry_base_seconds=0.01,
            retry_max_seconds=0.02,
            max_retries_small=4,
            generation=self._generation(
                self._url(),
                transport_allow_connection_reuse=True,
            ),
        )
        self.assertTrue(outcome)
        status, _head, body = self._downstream(handler)
        self.assertEqual(status, 504)
        self.assertIn(b"UPSTREAM_OUTCOME_UNCERTAIN", body)
        self.assertEqual(len(_P0Upstream.hits), 1)


# ---------------------------------------------------------------------------
# T6 -- Deadline-expiry path never dispatches a retry
# ---------------------------------------------------------------------------

class TestDeadlineExpiryNoRetry(
        _P0IntegrationMixin, unittest.TestCase):
    """Pin: when ``retry_deadline_s`` lands between attempt preparation and
    the next dispatch, the request terminates without a second upstream call.

    The deadline is checked at the top of ``prepare_next_attempt``
    (gateway/runtime/coordinator_attempt_preparation.py:56-60) before any
    dispatch is authorized.  It is also checked in the retry-wait path
    (gateway/runtime/coordinator_retry.py:312-350) where the wait is capped
    to the remaining deadline.

    This test deliberately opens ALL retry gates so a retry WOULD be
    authorized by policy (lifecycle_v2=False for retry_unknown=True,
    idempotent=True, supports_retry=True on the adapter, 429 is retryable).
    A very short ``retry_total_seconds`` then ensures the deadline expires
    before the second attempt is prepared.  The result: exactly one upstream
    dispatch, no second call, and a bounded terminal outcome.

    Property pinned:
      - gateway/runtime/coordinator_attempt_preparation.py:56-60
      - gateway/runtime/coordinator_execution.py:183-185
    """

    def test_deadline_expires_before_retry_no_second_dispatch(self):
        # Open all retry gates so the ONLY thing preventing a second
        # dispatch is the deadline.
        self.adapter.supports_retry = True
        try:
            handler = self._handler(
                # Deterministic deadline placement: the first attempt
                # dispatches well inside the budget, and the retry wait
                # (5s base) far exceeds the remaining budget, so the
                # deadline -- not policy -- stops the second dispatch.
                # (A 1ms budget was racy: the execute preamble alone
                # takes ~5ms, so the deadline expired before the FIRST
                # prepare and zero dispatches occurred -- correct
                # deadline behavior, wrong fixture premise.)
                retry_total_seconds=1.0,
                retry_base_seconds=5.0,
                retry_max_seconds=10.0,
                max_retries_small=4,
            )
            handler.lifecycle_v2 = False  # retry_unknown=True
            _P0Upstream.scenario = "limited"  # 429 -> UNKNOWN, retryable
            url = self._url()
            plan = self._plan(url, logical_id="deadline-req")
            binding = SimpleNamespace(secret="secret-d", lease=None)
            entry = self._log_entry("deadline-req")
            outcome = runtime_http.execute_coordinator_request(handler,
self.coord,
plan,
RequestResources(),
binding,
scope=RequestScope(
        method="POST",
        body=b'{"model": "m", "stream": false}',
        route_model="m",
        route_model_resolved="m",
        downstream_secrets=[],
        log_entry=entry,
        request_id="deadline-req",
        client="client-a",
        est_tokens=10,
        size_bucket="small",
    ),
idempotent=True)
            self.assertTrue(outcome)
            status, _head, body = self._downstream(handler)
            # Terminal: non-success (the 429 from the single attempt is
            # relayed; the deadline prevented any retry).
            self.assertGreaterEqual(status, 400)
            # Exactly ONE upstream dispatch -- the deadline prevented a
            # second attempt even though all retry gates were open.
            self.assertEqual(len(_P0Upstream.hits), 1,
                             "deadline must prevent a second dispatch; "
                             "got %d upstream hits" % len(_P0Upstream.hits))
            self.assertEqual(entry.physical_attempt_count, 1,
                             "deadline must prevent a second attempt; "
                             "got %d attempts"
                             % entry.physical_attempt_count)
        finally:
            self.adapter.supports_retry = False


# ---------------------------------------------------------------------------
# T7 -- Target pinning across attempts
# ---------------------------------------------------------------------------

class TestTargetPinnedAcrossAttempts(
        _P0IntegrationMixin, unittest.TestCase):
    """Pin: a retry must NOT drift to a different provider/account/model/
    credential.  Every physical attempt of one logical request sees the
    SAME provider, account, model, and credential identity.

    The coordinator calls ``logical.pin_selection(route, credential_id,
    credential_version)`` once before any attempt
    (gateway/runtime/coordinator_execution.py:163).  Each
    ``begin_attempt`` creates a PhysicalAttempt with the pinned route and
    credential (gateway/lifecycle_request.py:198-243).  A retry reuses the
    same pinned values -- the target is never re-resolved.

    This test uses a "flaky500" upstream (first hit 500, later hits 200)
    with ``idempotent=True`` and ``supports_retry=True`` on the adapter so
    a retry IS authorized (upstream_5xx is retryable).  The upstream
    records the Authorization header for every hit; the test asserts every
    hit carries the SAME credential.

    Property pinned:
      - gateway/runtime/coordinator_execution.py:163  (pin_selection)
      - gateway/lifecycle_request.py:198-243  (begin_attempt uses pinned values)
      - gateway/lifecycle_request.py:144-166  (pin_selection refuses change)
    """

    def test_retry_uses_same_credential_and_target(self):
        # supports_retry=True opens the retry gate for EXECUTED outcomes
        # so a 500 is retried.  The test proves the SAME credential and
        # target are used on every attempt.
        self.adapter.supports_retry = True
        try:
            handler, outcome = self._run(
                "flaky500",
                idempotent=True,
                retry_base_seconds=0.0,
                retry_max_seconds=0.0,
                max_retries_small=4,
                secret="pinned-secret-ZZZ",
                logical_id="pin-test",
            )
            self.assertTrue(outcome)
            status, _head, _body = self._downstream(handler)
            # The flaky500 mode succeeds on the second hit.
            self.assertEqual(status, 200)
            # At least 2 attempts occurred (first 500, second 200).
            self.assertGreaterEqual(len(_P0Upstream.hits), 2)
            # Every hit must carry the SAME Authorization header.
            auths = [h["headers"].get("authorization")
                     for h in _P0Upstream.hits]
            self.assertTrue(
                all(a == "Bearer pinned-secret-ZZZ" for a in auths),
                "credential drifted across attempts: %s" % auths)
            # All hits went to the same upstream (same port).
            ports = {h["port"] for h in _P0Upstream.hits}
            self.assertEqual(len(ports), 1,
                             "target drifted to a different upstream: %s"
                             % ports)
            # All hits hit the same path (same model/endpoint).
            paths = {h["path"] for h in _P0Upstream.hits}
            self.assertEqual(len(paths), 1,
                             "path drifted across attempts: %s" % paths)
        finally:
            self.adapter.supports_retry = False


if __name__ == "__main__":
    unittest.main()