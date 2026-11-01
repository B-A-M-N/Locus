"""P0-08 transport-security survey: failing-first tests (NO implementation).

Scope: transport fail-closed behaviour for the adapter-selected executor
path. These tests assert the DESIRED P0-08 contract; they FAIL on the
current tree because the enforcement does not exist yet. No production
code is changed by this file.

Code paths under survey (branch feat/security-principal):

* ``gateway/providers/base.py`` -- ``TransportPolicy`` (frozen policy),
  ``NoRedirectHandler`` / ``build_isolated_opener`` (no proxies, no
  redirect following), ``ProviderAdapter.send`` (pre-dispatch scheme /
  hostname / credential-URL / plaintext-HTTP validation).
* ``gateway/providers/passthrough.py`` -- ``PassthroughAdapter`` whose
  ``transport_policy()`` returns ``allow_http=True`` (plaintext-capable).
* ``gateway/providers/execution.py`` -- ``forward_via_adapter``: returns
  ``None`` for a missing adapter (caller falls back to the legacy
  construction) and for plaintext HTTP the adapter policy refuses.
* ``gateway/runtime/http.py`` -- ``execute_coordinator_request``: adapter
  lookup, then UNCONDITIONAL ``PassthroughAdapter`` fallback for every
  non-translatable shape (missing adapter, unmapped endpoint, ...).
* ``gateway/providers/binding.py`` -- ``bind_provider_adapters`` (strict
  startup binding, legacy passthrough only via explicit opt-in).
* ``gateway/config.py`` -- install-time refusal of cleartext HTTP + scoped
  secret without ``FI_GW_ALLOW_INSECURE_UPSTREAM_AUTH=1``; binding-table
  completeness so an unmapped environment cannot inherit another
  identity's credential.
* ``gateway/routing.py`` -- ``join_upstream_url`` (pure concatenation, no
  destination validation).
* ``gateway/streaming.py`` -- ``normalize_upstream_open`` (drops redirect
  bodies AND the Location header; the ``ProviderAdapter.send`` path that
  P0-08 must cover does NOT do the second half).
* ``gateway/credentials/*`` -- ``CredentialManager.select`` never crosses
  providers/accounts, but the selected SECRET travels onward as a bare
  string: no adapter checks the secret against its ``ProviderTarget``.

Each test below is independent, stdlib-only (+ repo imports), and touches
no network: dispatch is observed through a mocked opener, and every other
case fails before any socket could open.
"""

from __future__ import annotations

import unittest
import urllib.error
import urllib.request
from unittest import mock

from gateway.providers.base import (
    AuthScheme,
    PreDispatchValidationError,
    ProviderAdapter,
    ProviderCapabilities,
    ProviderCredential,
    ProviderRequest,
    ProviderTarget,
    TranslationMode,
    TransportPolicy,
)
from gateway.providers.execution import forward_via_adapter
from gateway.providers.passthrough import (
    PassthroughAdapter,
    passthrough_request,
)
from gateway.routing import join_upstream_url


class _StrictHttpsAdapter(ProviderAdapter):
    """Minimal HTTPS-only adapter: plaintext must never be dispatched."""

    name = "survey-strict-https"

    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(
            provider=self.name,
            protocol_family="survey",
            translation_mode=TranslationMode.TRANSLATED,
            auth_scheme=AuthScheme.BEARER,
            features=frozenset(),
        )

    def transport_policy(self) -> TransportPolicy:
        return TransportPolicy()  # allow_http=False: HTTPS required.

    def build_request(self, request, target, credential) -> ProviderRequest:
        raise AssertionError("refused destination must never be serialized")

    def classify_error(self, response):
        return None

    def parse_usage(self, response, *, request=None, request_body=b""):
        return None

    def interpret_stream(self, chunks):
        if False:  # pragma: no cover - never reached; refused earlier.
            yield None


class _FakeResponse:
    """Minimal stand-in for the opener's HTTP response (no socket)."""

    def __init__(self, status: int, headers: dict):
        self.status = status
        self.headers = dict(headers)


# ---------------------------------------------------------------------------
# (1) An HTTPS-required route with a missing adapter must fail closed,
#     never fall back to a plaintext-capable path.
# ---------------------------------------------------------------------------


class TestMissingAdapterFailClosed(unittest.TestCase):
    def test_missing_adapter_is_a_refusal_not_a_legacy_fallback(self):
        """adapter=None must refuse (not_sent), not return None.

        ``None`` means "caller falls back to the legacy construction",
        i.e. the request still goes out without any adapter-owned
        transport policy. Fail-closed means the bridge itself reports
        ``adapter_refused`` / ``not_sent`` with zero upstream contact.
        """
        result = forward_via_adapter(
            adapter=None,
            base_url="https://upstream.example.test",
            raw_path="/v1/chat/completions",
            method="POST",
            body=b'{"model":"m","messages":[]}',
            model="m",
            client_headers={},
            credential_secret="",
        )
        self.assertIsNotNone(
            result,
            "missing adapter must fail closed, never fall back to legacy",
        )
        _status, _headers, _body_iter, error, outcome_phase, _diag = result
        self.assertEqual(error, "adapter_refused")
        self.assertEqual(outcome_phase, "not_sent")

    def test_https_only_adapter_refuses_plaintext_without_fallback(self):
        """An HTTPS-only route over http:// must refuse, not return None.

        ``None`` today silently re-enters the legacy path, which can emit
        the request (and its credential) as cleartext. The desired
        contract: the bridge reports ``adapter_refused`` / ``not_sent``.
        """
        result = forward_via_adapter(
            adapter=_StrictHttpsAdapter(),
            base_url="http://upstream.example.test/v1",
            raw_path="/v1/chat/completions",
            method="POST",
            body=b'{"model":"m","messages":[]}',
            model="m",
            client_headers={},
            credential_secret="",
        )
        self.assertIsNotNone(
            result,
            "plaintext to an HTTPS-required route must fail closed",
        )
        _status, _headers, _body_iter, error, outcome_phase, _diag = result
        self.assertEqual(error, "adapter_refused")
        self.assertEqual(outcome_phase, "not_sent")


# ---------------------------------------------------------------------------
# (2) HTTP upstream + managed secret requires explicit opt-in, else refused.
# ---------------------------------------------------------------------------


class TestHttpManagedSecretRequiresOptIn(unittest.TestCase):
    def test_managed_secret_over_plaintext_http_is_refused(self):
        """A managed secret must never be dispatched over cleartext HTTP.

        The plaintext-capable passthrough adapter currently sends it
        (only the loopback carve-out is legitimate); without an explicit
        operator opt-in the dispatch must raise pre-dispatch with zero
        upstream contact. The mocked opener proves a socket WOULD have
        opened: that is the leak under test.
        """
        adapter = PassthroughAdapter()
        request = ProviderRequest(
            url="http://192.0.2.10/v1/chat/completions",
            method="POST",
            headers={"authorization": "Bearer [REDACTED]"},
            body=b"{}",
        )
        with mock.patch(
            "gateway.providers.base.build_isolated_opener"
        ) as opener_factory:
            opener_factory.return_value.open.return_value = _FakeResponse(
                200, {"content-type": "application/json"}
            )
            with self.assertRaises(PreDispatchValidationError):
                adapter.send(request)
            opener_factory.return_value.open.assert_not_called()


# ---------------------------------------------------------------------------
# (3) Malformed destinations are rejected at construction, not at dispatch.
# ---------------------------------------------------------------------------


class TestDestinationValidation(unittest.TestCase):
    def test_non_http_scheme_destination_rejected_at_join(self):
        with self.assertRaises(ValueError):
            join_upstream_url("ftp://evil.example.test/x", "/v1/chat")

    def test_credential_bearing_destination_rejected_at_join(self):
        with self.assertRaises(ValueError):
            join_upstream_url(
                "https://user:secret@example.test/", "/v1/chat"
            )

    def test_absolute_url_request_path_rejected_at_join(self):
        with self.assertRaises(ValueError):
            join_upstream_url(
                "https://ok.example.test", "http://evil.example.test/steal"
            )


# ---------------------------------------------------------------------------
# (4) Redirects are refused AND their Location is dropped at transport.
# ---------------------------------------------------------------------------


class TestRedirectsRefused(unittest.TestCase):
    def test_redirect_response_drops_location_at_transport(self):
        """A 3xx must surface with no Location for downstream relay.

        ``normalize_upstream_open`` already drops redirect bodies AND
        Location; ``ProviderAdapter.send`` keeps the Location header on
        the response, leaving it available for a downstream relay across
        a route boundary (credentials must not cross a route via 30x).
        """
        adapter = PassthroughAdapter()
        request = ProviderRequest(
            url="https://upstream.example.test/v1/chat",
            method="POST",
            headers={"authorization": "Bearer [REDACTED]"},
            body=b"{}",
        )
        with mock.patch(
            "gateway.providers.base.build_isolated_opener"
        ) as opener_factory:
            opener_factory.return_value.open.return_value = _FakeResponse(
                302,
                {
                    "location": "https://evil.example.test/steal",
                    "content-type": "text/plain",
                },
            )
            execution = adapter.send(request)
        self.assertNotIn("location", execution.response.headers)


# ---------------------------------------------------------------------------
# (5) Cross-provider/account credential substitution is impossible.
# ---------------------------------------------------------------------------


class TestCredentialSubstitutionImpossible(unittest.TestCase):
    def test_foreign_account_secret_rejected_for_target(self):
        """A secret selected for one identity must not serialize for another.

        The credential manager never crosses providers/accounts, but the
        secret then travels as a bare string and NO adapter checks it
        against its ``ProviderTarget`` -- today ANY secret is injected
        for ANY (provider, account). The desired contract: serialization
        refuses a credential that is not bound to the target identity.
        """
        adapter = PassthroughAdapter()
        canonical = passthrough_request(
            method="POST",
            url="https://upstream.example.test/v1/chat",
            client_headers={},
            body=b"{}",
        )
        target = ProviderTarget(
            base_url="https://upstream.example.test",
            provider="openai",
            account="billing-prod",
        )
        foreign = ProviderCredential(secret="managed-secret-for-OTHER-account")
        with self.assertRaises(PreDispatchValidationError):
            adapter.build_request(canonical, target, foreign)


class TestProviderOwnedPassthroughHeaders(unittest.TestCase):
    def test_provider_headers_win_while_body_path_and_identity_are_preserved(self):
        body = b'{"requests":[{"custom_id":"one"}]}'
        canonical = passthrough_request(
            method="POST",
            url="https://upstream.example.test/v1/batches",
            client_headers={
                "Authorization": "Bearer client-token-001",
                "User-Agent": "Python-urllib/3",
                "Idempotency-Key": "orx-workunit-7-attempt-1",
            },
            body=body,
            provider_headers={"User-Agent": "Locus/1.0 (BAMNLABS GATEWAY)"},
        )
        target = ProviderTarget(
            base_url="https://upstream.example.test",
            provider="freeinference",
            account="internal",
        )
        credential = ProviderCredential(
            secret="managed-fi-key-001",
            provider="freeinference",
            account="internal",
        )

        request = PassthroughAdapter().build_request(
            canonical, target, credential,
        )

        self.assertEqual(request.method, "POST")
        self.assertEqual(request.url, "https://upstream.example.test/v1/batches")
        self.assertEqual(request.body, body)
        self.assertEqual(
            request.headers["User-Agent"],
            "Locus/1.0 (BAMNLABS GATEWAY)",
        )
        self.assertEqual(request.headers["Idempotency-Key"], "orx-workunit-7-attempt-1")
        self.assertEqual(request.headers["Authorization"], "Bearer managed-fi-key-001")


class TestEmptySecretRefusedBeforeSocket(unittest.TestCase):
    """P0-02: an empty managed secret never satisfies a secret scheme.

    No managed secret + no client credential -> typed pre-dispatch
    refusal with zero upstream contact. An explicit client
    credential still passes through as the upstream identity.
    """

    def test_empty_bearer_secret_is_adapter_refused_not_sent(self):
        from gateway.providers.meta import MetaAdapter
        # https:// on a dead port: any socket attempt would surface
        # as a URLError, never adapter_refused -- so adapter_refused
        # proves refusal happened before serialization, let alone
        # the wire.
        result = forward_via_adapter(
            adapter=MetaAdapter(),
            base_url="https://127.0.0.1:9/v1",
            raw_path="/v1/chat/completions",
            method="POST",
            body=b'{"model": "m", "messages": []}',
            model="m",
            client_headers={},
            credential_secret="",
        )
        self.assertIsNotNone(result)
        _status, _headers, _body_iter, error, outcome_phase, _diag = (
            result
        )
        self.assertEqual(error, "adapter_refused")
        self.assertEqual(outcome_phase, "not_sent")

    def test_client_credential_passthrough_still_attempts_socket(self):
        from gateway.providers.meta import MetaAdapter
        # Same adapter and dead port, but the caller supplies its own
        # credential: the request must get PAST serialization (no
        # adapter_refused) and fail only at the unreachable socket.
        result = forward_via_adapter(
            adapter=MetaAdapter(),
            base_url="https://127.0.0.1:9/v1",
            raw_path="/v1/chat/completions",
            method="POST",
            body=b'{"model": "m", "messages": []}',
            model="m",
            client_headers={"Authorization": "Bearer client-token-001"},
            credential_secret="",
        )
        self.assertIsNotNone(result)
        _status, _headers, _body_iter, error, outcome_phase, _diag = (
            result
        )
        self.assertNotEqual(error, "adapter_refused")


if __name__ == "__main__":
    unittest.main()


class TestPassthroughParseUsage(unittest.TestCase):
    """P0-01: read-only usage extraction on the verbatim path.

    Forwarding stays byte-for-byte (no body rewrite); a recognized
    JSON usage block is preserved as REPORTED counts with
    ``gateway/usage.py`` cache semantics. Anything unrecognized stays
    absent so enforced spend stays fail-closed.
    """

    def _usage(self, body: bytes):
        from gateway.providers.passthrough import PassthroughAdapter
        response = _FakeResponse(200, {})
        response.body = body
        return PassthroughAdapter().parse_usage(response)

    @staticmethod
    def _value(usage, name):
        token = getattr(usage, name, None)
        return getattr(token, "value", None)

    def test_complete_usage_with_measured_hit(self):
        import json
        usage = self._usage(json.dumps({"usage": {
            "input_tokens": 241678,
            "input_tokens_details": {"cached_tokens": 241000},
            "cache_read_reported": True,
            "output_tokens": 164,
            "total_tokens": 241842}}).encode())
        self.assertIsNotNone(usage)
        self.assertEqual(self._value(usage, "input_tokens"), 241678)
        self.assertEqual(self._value(usage, "output_tokens"), 164)
        self.assertEqual(self._value(usage, "cached_input_tokens"), 241000)

    def test_measured_miss_reports_zero(self):
        import json
        usage = self._usage(json.dumps({"usage": {
            "input_tokens": 100,
            "input_tokens_details": {"cached_tokens": 0},
            "cache_read_reported": True,
            "output_tokens": 5}}).encode())
        self.assertEqual(self._value(usage, "cached_input_tokens"), 0)

    def test_unreported_cache_stays_absent(self):
        import json
        usage = self._usage(json.dumps({"usage": {
            "input_tokens": 100,
            "output_tokens": 5,
            "cache_read_reported": False}}).encode())
        self.assertIsNotNone(usage)
        self.assertEqual(self._value(usage, "input_tokens"), 100)
        self.assertIsNone(getattr(usage, "cached_input_tokens", None))

    def test_partial_usage_preserves_present_counts(self):
        import json
        usage = self._usage(
            json.dumps({"usage": {"prompt_tokens": 7}}).encode())
        self.assertIsNotNone(usage)
        self.assertEqual(self._value(usage, "input_tokens"), 7)
        self.assertIsNone(getattr(usage, "output_tokens", None))

    def test_conflicting_cache_counters_stay_unknown(self):
        import json
        usage = self._usage(json.dumps({"usage": {
            "input_tokens": 50, "output_tokens": 5,
            "cached_tokens": 5,
            "prompt_cache_hit_tokens": 7}}).encode())
        self.assertIsNotNone(usage)
        self.assertEqual(self._value(usage, "input_tokens"), 50)
        self.assertIsNone(getattr(usage, "cached_input_tokens", None))

    def test_unrelated_payload_is_not_usage(self):
        import json
        self.assertIsNone(
            self._usage(json.dumps({"ok": True}).encode()))

    def test_malformed_json_stays_absent(self):
        self.assertIsNone(self._usage(b'{"usage": {"input_tokens":'))
        self.assertIsNone(self._usage(b"\x00\x01not json"))

    def test_oversize_body_is_not_scanned(self):
        from gateway.providers.passthrough import _MAX_USAGE_SCAN_BYTES
        self.assertIsNone(self._usage(
            b'{"usage": {"input_tokens": 1}}' + b" " * _MAX_USAGE_SCAN_BYTES))


# ---------------------------------------------------------------------------
# Timed HTTPS opener must survive interpreter attribute removals (3.12+
# dropped HTTPSHandler._check_hostname): only genuine transport errors may
# surface, never an AttributeError from handler construction.
# ---------------------------------------------------------------------------

class TestTimedHttpsOpenerCompat(unittest.TestCase):
    def test_timed_https_open_reaches_socket_layer(self):
        from gateway.providers.transport_policy import build_isolated_opener
        opener = build_isolated_opener(transport_timings={})
        request = urllib.request.Request("https://127.0.0.1:9/v1")
        with self.assertRaises(urllib.error.URLError):
            opener.open(request, timeout=5)
