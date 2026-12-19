"""Provider contract + error-taxonomy verification (P1).

Comparative references (NOT dependencies): LiteLLM exception mapping
(401 AuthenticationError, 429 RateLimitError incl. vendor-vs-gateway
cause, 503 ServiceUnavailable, >=500 InternalServerError) and Bifrost
retries-and-fallbacks (failure classes: credential/quota permanent
per-key, rate_limit rotate-with-backoff, transient 5xx/network same-key,
caller_fault never retried, cancelled 499 no fallback, Retry-After
honored as a hint).

What this file pins, by class:

- permanent capability incompatibility -> 422
  ``model_requirements_unsatisfied``, never a retryable 503
  (``routing_http_status``; pre-dispatch refusal carries NOT_SENT
  evidence and zero upstream calls);
- auth/permission failures (401, Anthropic permission_error) ->
  AUTH_FAILURE, never retried as transients;
- account throttling (402, billing/insufficient_quota/credit-balance/
  spend-limit, OpenRouter/FI key-limit 403) -> QUOTA_EXHAUSTED with
  credential-suppression semantics, never the rate-limit cooldown path;
- target rate limiting (429 + Retry-After preserved) -> RATE_LIMITED;
- transient upstream errors (529/overloaded -> OVERLOAD; other 5xx ->
  UPSTREAM_OUTAGE; status-0 transport failure -> UPSTREAM_OUTAGE with
  UNKNOWN-or-worse evidence, never confused with a provider 5xx);
- malformed/incomplete SSE -> terminal-incomplete with typed errors,
  never relayed as success;
- provider-reported usage/completion (REPORTED provenance; explicit
  ``response.incomplete`` -> INCOMPLETE_RESPONSE, never replayed);
- client disconnects -> CLIENT_DISCONNECTED, never a provider-health
  signal and never replayed;
- per provider/account/endpoint identity preserved across attempts.

Loopback upstreams exercise the real ``execute_attempt`` boundary;
pure-unit probes cover the classification matrix exhaustively.
"""

from __future__ import annotations

import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

from gateway.lifecycle_retry import retryable_failure
from gateway.lifecycle_retry_policy import evaluate_retry_policy
from gateway.lifecycle_types import ExecutionOutcome
from gateway.providers.anthropic import AnthropicAdapter
from gateway.providers.attempt_result import AttemptResult
from gateway.providers.base import (
    AdapterCapabilitiesError,
    CanonicalRequest,
    ProviderCredential,
    ProviderError,
    ProviderErrorKind,
    ProviderRequest,
    ProviderResponse,
    ProviderTarget,
    UsageProvenance,
)
from gateway.providers.execution import execute_attempt
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.providers.openai import OpenAIAdapter
from gateway.providers.openai_compatible import OpenAICompatibleAdapter
from gateway.providers.openrouter import OpenRouterAdapter
from gateway.router.errors import (
    AllUnhealthyError,
    CrossEnvironmentFallbackDenied,
    NoCapabilityMatchError,
    NotPermittedError,
    RoutingError,
    UnknownRequestModelError,
)
from gateway.router.execution import routing_http_status
from gateway.runtime.coordinator_failure import classify_failed_attempt
from gateway.runtime.coordinator_support import (
    _attempt_category,
    physical_attempt_id,
)
from gateway.transport import OutcomeEvidence


# The dispatch boundary lives in gateway.runtime.coordinator_dispatch;
# resolve it defensively so a future move fails loudly here, not silently.
try:  # canonical location
    from gateway.runtime.coordinator_dispatch import invoke_attempt as _invoke_attempt
except Exception:  # pragma: no cover - import contract
    _invoke_attempt = None


def _json_response(status, payload, headers=None):
    body = json.dumps(payload).encode("utf-8")
    return ProviderResponse(status=status, headers=headers or {}, body=body)


def _chat_payload(stream=False):
    payload = {"model": "m", "messages": [{"role": "user", "content": "hi"}]}
    if stream:
        payload["stream"] = True
    return payload


def _result(kind, status=0, evidence=OutcomeEvidence.UNKNOWN,
            terminal_incomplete=False):
    return AttemptResult(
        adapter_name="probe",
        target=ProviderTarget(base_url="http://127.0.0.1:9",
                              provider="probe", account="a"),
        request=None,
        status=status,
        error=(ProviderError(kind=kind, message="probe", status=status)
               if kind is not None else None),
        evidence=evidence,
        terminal_incomplete=terminal_incomplete,
    )


class TestRoutingHttpStatus(unittest.TestCase):
    """routing_http_status: permanent mismatch is 422, never retryable 503."""

    def test_capability_mismatch_is_422_never_503(self):
        status, code = routing_http_status(NoCapabilityMatchError("no tools"))
        self.assertEqual(status, 422)
        self.assertEqual(code, "model_requirements_unsatisfied")

    def test_unknown_and_unpermitted_are_404(self):
        for exc in (UnknownRequestModelError("x"), NotPermittedError("x")):
            status, code = routing_http_status(exc)
            self.assertEqual(status, 404)
            self.assertEqual(code, "model_not_routed")

    def test_health_failures_stay_retryable_503(self):
        for exc in (RoutingError("x"), AllUnhealthyError("x")):
            status, code = routing_http_status(exc)
            self.assertEqual(status, 503)
            self.assertEqual(code, "model_unroutable")

    def test_environment_boundary_is_403(self):
        status, code = routing_http_status(
            CrossEnvironmentFallbackDenied("escapes staging"))
        self.assertEqual(status, 403)
        self.assertEqual(code, "cross_environment_fallback_denied")

    def test_capability_category_never_retryable(self):
        result = _result(ProviderErrorKind.CAPABILITY_ERROR,
                         evidence=OutcomeEvidence.NOT_SENT)
        category = _attempt_category(result)
        self.assertEqual(category, "capability_error")
        self.assertFalse(retryable_failure(0, category))
        # Even a (hypothetical) 429 transport alongside a capability
        # refusal must not flip the refusal into a retryable rate limit:
        # the refused attempt has status 0.
        self.assertEqual(int(result.status or 0), 0)


ADAPTERS = {
    "freeinference": FreeInferenceAdapter(),
    "openai": OpenAIAdapter(),
    "anthropic": AnthropicAdapter(),
    "openai_compatible": OpenAICompatibleAdapter(),
    "openrouter": OpenRouterAdapter(),
}

# Protocol-neutral signals: every adapter must agree on these.
CONSENSUS_CASES = [
    ("auth_401", 401,
     {"error": {"message": "bad key", "code": "invalid_api_key"}},
     ProviderErrorKind.AUTH_FAILURE),
    ("rate_429", 429,
     {"error": {"message": "slow down", "code": "rate_limit"}},
     ProviderErrorKind.RATE_LIMITED),
    ("quota_402", 402,
     {"error": {"message": "billing", "code": "billing_error"}},
     ProviderErrorKind.QUOTA_EXHAUSTED),
    ("quota_429_insufficient", 429,
     {"error": {"message": "You exceeded your current quota",
                "code": "insufficient_quota"}},
     ProviderErrorKind.QUOTA_EXHAUSTED),
    ("quota_400_credit", 400,
     {"error": {"type": "invalid_request_error",
                "message": "credit balance is too low"}},
     ProviderErrorKind.QUOTA_EXHAUSTED),
    ("quota_429_spend", 429,
     {"error": {"type": "billing_error",
                "message": "spend limit reached"}},
     ProviderErrorKind.QUOTA_EXHAUSTED),
    ("overload_529_worded", 529,
     {"error": {"message": "overloaded", "code": "x"}},
     ProviderErrorKind.OVERLOAD),
    ("overload_529_bare", 529,
     {"error": {"message": "busy", "code": "x"}},
     ProviderErrorKind.OVERLOAD),
    ("outage_500_first_party", 500,
     {"error": {"message": "internal error", "code": "api_error"}},
     ProviderErrorKind.UPSTREAM_OUTAGE),
    ("invalid_400", 400,
     {"error": {"message": "bad request", "code": "invalid_request"}},
     ProviderErrorKind.INVALID_REQUEST),
]

# Key/account exhaustion expressed as a 403 (OpenRouter documents
# "Key limit exceeded (daily limit)"; FI mirrors it). The OpenAI and
# Anthropic protocols never emit this envelope, so only the
# FI + OpenAI-compatible family (incl. OpenRouter/Meta/NIM) is pinned.
KEY_LIMIT_403 = ("keylimit_403", 403,
                 {"error": {"message": "Key limit exceeded (daily limit).",
                            "code": "403"}},
                 ProviderErrorKind.QUOTA_EXHAUSTED)
KEY_LIMIT_ADAPTERS = ("freeinference", "openai_compatible", "openrouter")


class TestAdapterErrorKinds(unittest.TestCase):
    """Every adapter normalizes the shared signals into the shared kinds."""

    def test_consensus_matrix(self):
        failures = []
        for name, adapter in ADAPTERS.items():
            for label, status, payload, want in CONSENSUS_CASES:
                if (label == "outage_500_first_party"
                        and name in ("openai_compatible", "openrouter")):
                    # Accepted family variance, pinned by
                    # test_gateway_providers_meta.py::TestMetaErrorClassification::
                    # test_5xx_overload: the OpenAI-compatible family
                    # folds every 5xx into OVERLOAD (Bifrost-parity
                    # "transient"); first-party adapters split
                    # 529/overloaded (OVERLOAD) from other 5xx
                    # (UPSTREAM_OUTAGE). Both stay retryable transients.
                    continue
                error = adapter.classify_error(
                    _json_response(status, payload,
                                   {"Content-Type": "application/json"}))
                got = error.kind if error is not None else None
                if got != want:
                    failures.append("%s/%s: got %s want %s"
                                    % (name, label, got, want))
        self.assertEqual(failures, [])

    def test_compat_family_5xx_is_overload(self):
        # Companion to the carve-out above: pin the compat-family
        # behavior (and its existing pinned test) explicitly.
        for name in ("openai_compatible", "openrouter"):
            error = ADAPTERS[name].classify_error(_json_response(
                500, {"error": {"message": "internal error",
                                "code": "api_error"}}))
            self.assertEqual(error.kind, ProviderErrorKind.OVERLOAD, name)
            bare_529 = ADAPTERS[name].classify_error(_json_response(
                529, {"error": {"message": "busy", "code": "x"}}))
            self.assertEqual(bare_529.kind, ProviderErrorKind.OVERLOAD,
                             name)

    def test_key_limit_403_is_quota_not_client_error(self):
        label, status, payload, want = KEY_LIMIT_403
        for name in KEY_LIMIT_ADAPTERS:
            error = ADAPTERS[name].classify_error(
                _json_response(status, payload,
                               {"Content-Type": "application/json"}))
            self.assertIsNotNone(error, name)
            self.assertEqual(error.kind, want, "%s/%s" % (name, label))

    def test_anthropic_permission_error_is_auth(self):
        error = ADAPTERS["anthropic"].classify_error(_json_response(
            403, {"error": {"type": "permission_error",
                            "message": "denied"}}))
        self.assertEqual(error.kind, ProviderErrorKind.AUTH_FAILURE)

    def test_freeinference_edge_rejection_markers(self):
        adapter = ADAPTERS["freeinference"]
        error = adapter.classify_error(ProviderResponse(
            status=403, headers={"server": "cloudflare"}, body=b"blocked"))
        self.assertEqual(error.kind, ProviderErrorKind.EDGE_REJECTION)
        error = adapter.classify_error(ProviderResponse(
            status=401, headers={"CF-Ray": "abc"}, body=b"blocked"))
        self.assertEqual(error.kind, ProviderErrorKind.EDGE_REJECTION)
        # A plain 403 without edge markers is a client error, not edge.
        error = adapter.classify_error(_json_response(
            403, {"error": {"message": "forbidden", "code": "x"}}))
        self.assertEqual(error.kind, ProviderErrorKind.INVALID_REQUEST)

    def test_401_beats_body_footnote_everywhere(self):
        # Bifrost parity: an explicit 401 is a credential rejection
        # whatever the body says (quota wording must not launder it).
        for name, adapter in ADAPTERS.items():
            error = adapter.classify_error(_json_response(
                401, {"error": {"message": "credit balance is too low",
                                "code": "billing_error"}}))
            self.assertEqual(
                error.kind, ProviderErrorKind.AUTH_FAILURE,
                "%s: 401 with quota wording" % name)

    def test_429_preserves_retry_after(self):
        for name in ("freeinference", "openai_compatible", "openrouter",
                     "openai", "anthropic"):
            error = ADAPTERS[name].classify_error(_json_response(
                429, {"error": {"message": "slow", "code": "rate_limit"}},
                {"Content-Type": "application/json", "Retry-After": "7"}))
            self.assertEqual(error.kind, ProviderErrorKind.RATE_LIMITED, name)
            self.assertEqual(error.retry_after, 7.0, name)

    def test_200_shape_violations_are_protocol_violations(self):
        for name, adapter in ADAPTERS.items():
            error = adapter.classify_error(ProviderResponse(
                status=200, headers={"Content-Type": "application/json"},
                body=b"not json{{"))
            self.assertIsNotNone(error, name)
            self.assertEqual(error.kind,
                             ProviderErrorKind.PROTOCOL_VIOLATION, name)


class TestRetrySafety(unittest.TestCase):
    """Retry policy: only known-transients replay; spend and
    uncertainty never do."""

    def _decide(self, status, category, outcome, **kwargs):
        params = dict(attempt=SimpleNamespace(), status=status,
                      category=category, outcome=outcome,
                      state=SimpleNamespace(is_terminal=False),
                      output_committed=False, attempts_so_far=1,
                      idempotent=True, provider_supports_retry=False,
                      policy="default", max_attempts=3, retry_unknown=False)
        params.update(kwargs)
        return evaluate_retry_policy(**params)

    def test_transient_5xx_and_transport_are_retryable_when_supported(self):
        for category in ("upstream_5xx", "transport", "rate_limited",
                         "provider_route_exhausted", "connection",
                         "timeout", "tls"):
            decision = self._decide(
                500 if category != "rate_limited" else 429, category,
                ExecutionOutcome.EXECUTED, provider_supports_retry=True)
            self.assertTrue(decision.allowed, category)

    def test_permanent_classes_never_retry(self):
        for kind, category in [
                (ProviderErrorKind.AUTH_FAILURE, "authentication"),
                (ProviderErrorKind.QUOTA_EXHAUSTED, "quota_exhausted"),
                (ProviderErrorKind.INVALID_REQUEST, "client_error"),
                (ProviderErrorKind.CAPABILITY_ERROR, "capability_error"),
                (ProviderErrorKind.ROUTE_DISABLED, "route_disabled"),
                (ProviderErrorKind.CREDENTIAL_UNAVAILABLE,
                 "credential_unavailable"),
                (ProviderErrorKind.EDGE_REJECTION, "edge_rejection"),
                (ProviderErrorKind.CLIENT_DISCONNECTED,
                 "client_disconnected"),
                (ProviderErrorKind.INCOMPLETE_RESPONSE,
                 "incomplete_response")]:
            result = _result(kind, evidence=OutcomeEvidence.NOT_SENT
                             if kind in (ProviderErrorKind.CAPABILITY_ERROR,
                                         ProviderErrorKind.ROUTE_DISABLED,
                                         ProviderErrorKind
                                         .CREDENTIAL_UNAVAILABLE)
                             else OutcomeEvidence.EXECUTED)
            self.assertEqual(_attempt_category(result), category,
                             kind.value)
            self.assertFalse(
                retryable_failure(int(result.status or 0), category),
                "%s must not be transient" % kind.value)
            decision = self._decide(int(result.status or 0), category,
                                    result.evidence,
                                    provider_supports_retry=True)
            self.assertFalse(decision.allowed,
                             "%s must not replay" % kind.value)

    def test_executed_attempts_never_replay_without_adapter_support(self):
        # The fail-closed default: no adapter declares supports_retry,
        # so an EXECUTED/UNKNOWN attempt is refused even when the
        # failure looks transient.
        self.assertFalse(ADAPTERS["openai_compatible"].supports_retry)
        decision = self._decide(500, "upstream_5xx",
                                ExecutionOutcome.EXECUTED)
        self.assertFalse(decision.allowed)

    def test_unknown_outcome_terminates_uncertain(self):
        decision = self._decide(0, "transport", ExecutionOutcome.UNKNOWN)
        self.assertEqual(decision.action,
                         "uncertain_outcome")

    def test_incomplete_response_never_replays(self):
        failure = classify_failed_attempt(
            logical=SimpleNamespace(
                transition=lambda *a, **k: None),
            physical=SimpleNamespace(number=1),
            result=_result(ProviderErrorKind.INCOMPLETE_RESPONSE,
                           status=200,
                           evidence=OutcomeEvidence.EXECUTED,
                           terminal_incomplete=True),
            delivery_error="", output_committed=None,
            guard_fuse_enabled=False, stub_strikes=0, stub_retry_budget=0,
            decide_after_failure=lambda *a, **k: ("retry", None),
            idempotent=True, provider_supports_retry=True, policy="default",
            max_attempts=3, lifecycle_v2=True, log_entry=None)
        self.assertEqual(failure.terminal_disposition, "failed")

    def test_client_disconnect_is_not_provider_health(self):
        result = _result(ProviderErrorKind.CLIENT_DISCONNECTED,
                         status=200, evidence=OutcomeEvidence.UNKNOWN)
        self.assertEqual(_attempt_category(result), "client_disconnected")
        self.assertFalse(retryable_failure(200, "client_disconnected"))


class TaxonomyLoopbackHandler(BaseHTTPRequestHandler):
    """Loopback upstream with one scenario per test."""

    scenario = "ok"

    def _read_body(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            length = 0
        if length:
            self.rfile.read(length)

    def _json(self, status, obj, extra=()):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in extra:
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # noqa: N802 - handler protocol
        self._read_body()
        mode = type(self).scenario
        if mode == "ok_reported":
            self._json(200, {"choices": [{"message": {"content": "hi"},
                                          "finish_reason": "stop"}],
                             "usage": {"prompt_tokens": 5,
                                       "completion_tokens": 7}})
        elif mode == "ok_estimated":
            self._json(200, {"choices": [{"message": {"content": "hi"},
                                          "finish_reason": "stop"}]})
        elif mode == "err_401":
            self._json(401, {"error": {"message": "bad key",
                                       "code": "invalid_api_key"}})
        elif mode == "err_429":
            self._json(429, {"error": {"message": "slow",
                                       "code": "rate_limit"}},
                       extra=[("Retry-After", "7")])
        elif mode == "err_403_keylimit":
            self._json(403, {"error": {
                "message": "Key limit exceeded (daily limit).",
                "code": "403"}})
        elif mode == "err_500":
            self._json(500, {"error": {"message": "boom", "code": "x"}})
        elif mode == "err_529":
            self._json(529, {"error": {"message": "overloaded",
                                       "code": "x"}})
        elif mode == "sse_ok":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'
                             b"data: [DONE]\n\n")
        elif mode == "sse_cut":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"hel"}}]}\n\n')
            self.wfile.flush()
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
        elif mode == "sse_garbage":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b"this is not sse at all\n")
        else:
            self._json(404, {"error": "no such scenario"})

    def log_message(self, *args):  # noqa: ANN - stdlib signature
        pass


class LoopbackTaxonomyTests(unittest.TestCase):
    """Real execute_attempt boundary against loopback upstreams."""

    @classmethod
    def setUpClass(cls):
        old = os.environ.get("LOCUS_ALLOW_LOOPBACK_HTTP")
        os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = "1"
        cls._old_loopback = old
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0),
                                         TaxonomyLoopbackHandler)
        thread = threading.Thread(target=cls.server.serve_forever)
        thread.daemon = True
        thread.start()
        cls.url = "http://127.0.0.1:%d" % cls.server.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        if cls._old_loopback is None:
            os.environ.pop("LOCUS_ALLOW_LOOPBACK_HTTP", None)
        else:
            os.environ["LOCUS_ALLOW_LOOPBACK_HTTP"] = cls._old_loopback

    def _attempt(self, adapter, scenario, stream=False, status_url=None):
        TaxonomyLoopbackHandler.scenario = scenario
        target = ProviderTarget(base_url=status_url or self.url,
                                provider="probe", account="acct-1")
        credential = ProviderCredential(secret="upstream-secret",
                                        provider="probe", account="acct-1")
        return execute_attempt(
            adapter=adapter, target=target,
            request=CanonicalRequest(endpoint="chat", model="m",
                                     stream=stream,
                                     payload=_chat_payload(stream)),
            credential=credential, timeout=15.0)

    def test_2xx_reported_usage_is_reported(self):
        result = self._attempt(OpenAICompatibleAdapter(), "ok_reported")
        self.assertIsNone(result.error)
        self.assertEqual(int(result.status or 0), 200)
        self.assertEqual(result.usage.input_tokens.value, 5)
        self.assertIs(result.usage.input_tokens.provenance,
                      UsageProvenance.REPORTED)
        self.assertEqual(result.usage.output_tokens.value, 7)

    def test_2xx_without_usage_is_estimated(self):
        result = self._attempt(OpenAICompatibleAdapter(), "ok_estimated")
        self.assertIsNone(result.error)
        self.assertIs(result.usage.input_tokens.provenance,
                      UsageProvenance.ESTIMATED)

    def test_401_is_auth_failure_executed(self):
        result = self._attempt(OpenAICompatibleAdapter(), "err_401")
        self.assertEqual(result.error.kind, ProviderErrorKind.AUTH_FAILURE)
        self.assertEqual(int(result.status or 0), 401)
        self.assertIs(result.evidence, OutcomeEvidence.EXECUTED)
        self.assertFalse(retryable_failure(
            401, _attempt_category(result)))

    def test_429_is_rate_limited_with_retry_after(self):
        result = self._attempt(OpenAICompatibleAdapter(), "err_429")
        self.assertEqual(result.error.kind, ProviderErrorKind.RATE_LIMITED)
        self.assertEqual(result.error.retry_after, 7.0)
        # A bare 429 proves nothing about execution: replay needs an
        # adapter-specific guarantee, so evidence stays UNKNOWN.
        self.assertIs(result.evidence, OutcomeEvidence.UNKNOWN)

    def test_403_key_limit_is_quota_via_openrouter(self):
        result = self._attempt(OpenRouterAdapter(), "err_403_keylimit")
        self.assertEqual(result.error.kind,
                         ProviderErrorKind.QUOTA_EXHAUSTED)

    def test_403_key_limit_is_quota_via_freeinference(self):
        result = self._attempt(FreeInferenceAdapter(), "err_403_keylimit")
        self.assertEqual(result.error.kind,
                         ProviderErrorKind.QUOTA_EXHAUSTED)

    def test_500_is_outage_executed_relay(self):
        result = self._attempt(FreeInferenceAdapter(), "err_500")
        self.assertEqual(result.error.kind,
                         ProviderErrorKind.UPSTREAM_OUTAGE)
        self.assertEqual(int(result.status or 0), 500)
        self.assertIs(result.evidence, OutcomeEvidence.EXECUTED)

    def test_529_is_overload_not_outage(self):
        result = self._attempt(OpenAICompatibleAdapter(), "err_529")
        self.assertEqual(result.error.kind, ProviderErrorKind.OVERLOAD)

    def test_status_zero_is_transport_uncertainty_not_provider_5xx(self):
        refused = self._attempt(OpenAICompatibleAdapter(), "ok_reported",
                                status_url="http://127.0.0.1:1")
        self.assertEqual(int(refused.status or 0), 0)
        self.assertEqual(refused.error.kind,
                         ProviderErrorKind.UPSTREAM_OUTAGE)
        # Transport uncertainty: the provider never answered, so this
        # must never read as an executed provider 5xx.
        self.assertIsNot(refused.evidence, OutcomeEvidence.EXECUTED)
        outage = self._attempt(OpenAICompatibleAdapter(), "err_500")
        self.assertEqual(int(outage.status or 0), 500)
        self.assertIs(outage.evidence, OutcomeEvidence.EXECUTED)

    def test_truncated_sse_is_incomplete_never_success(self):
        result = self._attempt(OpenAICompatibleAdapter(), "sse_cut",
                               stream=True)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertIsNot(result.evidence, OutcomeEvidence.EXECUTED)

    def test_garbage_sse_is_protocol_violation(self):
        result = self._attempt(OpenAICompatibleAdapter(), "sse_garbage",
                               stream=True)
        self.assertTrue(result.terminal_incomplete)
        self.assertIsNotNone(result.error)
        self.assertEqual(result.error.kind,
                         ProviderErrorKind.PROTOCOL_VIOLATION)

    def test_clean_sse_completes(self):
        result = self._attempt(OpenAICompatibleAdapter(), "sse_ok",
                               stream=True)
        self.assertFalse(result.terminal_incomplete)
        self.assertIsNone(result.error)

    def test_identity_survives_attempt(self):
        result = self._attempt(OpenAICompatibleAdapter(), "ok_reported")
        self.assertEqual(result.target.provider, "probe")
        self.assertEqual(result.target.account, "acct-1")
        self.assertEqual(result.request.connection_scope,
                         ("probe", "acct-1"))
        self.assertEqual(physical_attempt_id("req-1", 1), "req-1#a1")
        self.assertEqual(physical_attempt_id("req-1", 2), "req-1#a2")

    def test_capability_refusal_sends_nothing_and_never_retries(self):
        self.assertIsNotNone(_invoke_attempt)
        TaxonomyLoopbackHandler.scenario = "ok_reported"
        hits_before = 0  # execute_attempt is bypassed: refusal precedes send
        target = ProviderTarget(base_url=self.url, provider="probe",
                                account="acct-1")
        credential = ProviderCredential(secret="s", provider="probe",
                                        account="acct-1")
        sends = []

        class NoTools(OpenAICompatibleAdapter):
            name = "notools-probe"

            def capabilities(self):
                caps = super().capabilities()
                import dataclasses
                return dataclasses.replace(caps, features=frozenset())

            def send(self, *args, **kwargs):
                sends.append((args, kwargs))
                return super().send(*args, **kwargs)

        result = _invoke_attempt(
            run_attempt=lambda **kwargs: execute_attempt(**kwargs),
            adapter=NoTools(), target=target,
            request=CanonicalRequest(endpoint="chat", model="m",
                                     payload=_chat_payload()),
            credential=credential, required_features=("tools",),
            timeout=5.0, deadline_monotonic=None, max_body_bytes=None,
            max_stream_bytes=None, adapter_terminal_detection=False,
            adapter_name="notools-probe")
        self.assertEqual(result.error.kind,
                         ProviderErrorKind.CAPABILITY_ERROR)
        self.assertIs(result.evidence, OutcomeEvidence.NOT_SENT)
        self.assertEqual(sends, [])
        self.assertEqual(hits_before, 0)
        self.assertFalse(retryable_failure(
            int(result.status or 0), _attempt_category(result)))


if __name__ == "__main__":
    unittest.main()
