"""Explicit client-label identity (X-FI-Local-Client) on the live request path.

Regression test for the gateway-identity fix: ``gateway/security/identity.py``
called ``_validate_client_label`` without defining or importing it, so any
request carrying an explicit client label raised ``NameError`` instead of a
400 ``invalid_client_identity``. The validator now lives in
``gateway.security.identity`` and ``fi_gateway`` re-exports it.

Covers, with synthetic requests through the real ``GatewayHandler``:
- a valid explicit label passes (200, exactly one upstream request);
- an overlong label is rejected with exactly 400 invalid_client_identity;
- an illegal-character label is rejected with exactly 400
  invalid_client_identity;
- rejected labels cause ZERO upstream requests;
- the empty-label branch is unit-covered (on the wire an empty header falls
  back to the path-default label, so ``_validate_client_label('')`` is only
  reachable directly).
"""

from __future__ import annotations

import json
import unittest

import fi_gateway
from gateway.config import GatewayConfig
from gateway.security.identity import (
    CLIENT_LABEL_PATTERN,
    MAX_CLIENT_LABEL_BYTES,
    ClientIdentityError,
    _validate_client_label,
)
from tests.unit.routing.test_locus_gateway_provider_routing import ProviderRoutingTestCase
from gateway.security.auth import PrincipalResolver, QuotaExceeded
from gateway.security import credential_fingerprint
from verify._harness import http_request, running_upstream

REQUEST_BODY = b'{"model":"code-fast","messages":[]}'
CHAT_ENDPOINT = "/v1/chat/completions"

VALID_LABELS = ("codex", "claude", "a", "A0", "a.b_c-d", "x" * 64)


def _cooperative_config(upstream_url):
    return GatewayConfig(
        provider_id="freeinference",
        upstream=upstream_url,
        max_retries_small=0,
        retry_base_seconds=0,
        retry_max_seconds=0,
        retry_jitter=0,
        retry_total_seconds=1,
    )


def _post_label(gateway, label, body=REQUEST_BODY):
    headers = {
        "Content-Type": "application/json",
        "X-FI-Local-Client": label,
    }
    return http_request(gateway.url + CHAT_ENDPOINT, method="POST",
                        body=body, headers=headers)


def _error_code(raw_body):
    try:
        return json.loads(raw_body.decode("utf-8"))["error"]["code"]
    except Exception:
        return None


class TestValidatorLivesInSecurityIdentity(unittest.TestCase):
    def test_validator_moved_into_gateway_security_identity(self):
        self.assertIs(fi_gateway.ClientIdentityError, ClientIdentityError)
        self.assertIs(fi_gateway._validate_client_label, _validate_client_label)
        self.assertEqual(fi_gateway.MAX_CLIENT_LABEL_BYTES,
                         MAX_CLIENT_LABEL_BYTES)
        self.assertIs(fi_gateway.CLIENT_LABEL_PATTERN, CLIENT_LABEL_PATTERN)
        self.assertEqual(MAX_CLIENT_LABEL_BYTES, 64)

    def test_valid_labels_pass(self):
        for label in VALID_LABELS:
            with self.subTest(label=label[:12]):
                self.assertEqual(_validate_client_label(label), label)

    def test_empty_label_rejected(self):
        with self.assertRaises(ClientIdentityError):
            _validate_client_label("")

    def test_overlong_label_rejected(self):
        with self.assertRaises(ClientIdentityError):
            _validate_client_label("x" * 65)

    def test_illegal_char_labels_rejected(self):
        for label in ("-bad", ".bad", "has space", "semi;colon", "a/b",
                      "caf\xc3\xa9"):
            with self.subTest(label=label):
                with self.assertRaises(ClientIdentityError):
                    _validate_client_label(label)


class TestExplicitClientLabelRequestPath(ProviderRoutingTestCase):
    def test_missing_label_is_rejected_without_protocol_fallback(self):
        with running_upstream() as upstream:
            harness = self._start(_cooperative_config(upstream.url))
            status, _headers, raw = http_request(
                harness.url + CHAT_ENDPOINT,
                method="POST",
                body=REQUEST_BODY,
                headers={
                    "Content-Type": "application/json",
                    "X-FI-Local-Client": "",
                },
            )
            self.assertEqual(status, 400)
            self.assertEqual(_error_code(raw), "invalid_client_identity")
            self.assertEqual(upstream.hits.snapshot(), [])

    def test_valid_explicit_label_passes(self):
        with running_upstream() as upstream:
            harness = self._start(_cooperative_config(upstream.url))
            status, _headers, _body = _post_label(harness, "codex")
            self.assertEqual(status, 200)
            self.assertEqual(len(upstream.hits.snapshot()), 1)

    def test_overlong_label_rejected_without_upstream_contact(self):
        with running_upstream() as upstream:
            harness = self._start(_cooperative_config(upstream.url))
            status, _headers, raw = _post_label(harness, "x" * 65)
            self.assertEqual(status, 400)
            self.assertEqual(_error_code(raw), "invalid_client_identity")
            self.assertEqual(upstream.hits.snapshot(), [])

    def test_illegal_char_label_rejected_without_upstream_contact(self):
        with running_upstream() as upstream:
            harness = self._start(_cooperative_config(upstream.url))
            for label in ("-bad", "has space"):
                with self.subTest(label=label):
                    before = len(upstream.hits.snapshot())
                    status, _headers, raw = _post_label(harness, label)
                    self.assertEqual(status, 400)
                    self.assertEqual(_error_code(raw),
                                     "invalid_client_identity")
                    self.assertEqual(len(upstream.hits.snapshot()), before)


class TestClientLabelAuthzSeparation(unittest.TestCase):
    """Client labels are NOT authentication (gateway §6 re-review).

    A caller-supplied ``X-FI-Local-Client`` label resolves through
    ``PrincipalResolver.resolve_cooperative``, which must never yield
    another client's authorization, quotas, or accounting identity:
    - two different labels get distinct identities with the DEFAULT
      (non-elevated) permissions;
    - a label that spells a configured credential name still gets the
      defaults -- never that credential's grants, quota, or fingerprint;
    - a label never yields ``authenticated=True`` or a non-empty
      credential id;
    - per-label rate-limit windows and audit entries are isolated.
    """

    def _resolver(self, **kwargs):
        kwargs.setdefault("default_permissions", ("traffic:use",))
        return PrincipalResolver(
            permissions_by_client={
                "alice": ("traffic:use", "model:allowed-model"),
            },
            quotas_by_client={
                "alice": {"max_requests_per_minute": 5},
            },
            **kwargs,
        )

    def test_two_labels_get_distinct_identities_with_default_permissions(self):
        resolver = self._resolver()
        first = resolver.resolve_cooperative("alice", source="client_label")
        second = resolver.resolve_cooperative("bob", source="client_label")
        self.assertNotEqual(first.identity, second.identity)
        self.assertEqual(set(first.permissions), {"traffic:use"})
        self.assertEqual(set(second.permissions), {"traffic:use"})
        for principal in (first, second):
            with self.subTest(label=principal.identity):
                self.assertFalse(principal.authenticated)
                self.assertEqual(principal.identity_mode, "cooperative")
                self.assertEqual(principal.credential_id, "")

    def test_label_does_not_obtain_configured_clients_grants(self):
        resolver = self._resolver()
        labelled = resolver.resolve_cooperative("alice", source="client_label")
        fingerprint = credential_fingerprint("alice-secret")
        authed = resolver.resolve_authenticated("alice", fingerprint)
        # Same spelling, different identity objects: the label did not
        # inherit the configured client's scoped grant, quota, or id.
        self.assertNotIn("model:allowed-model", labelled.permissions)
        self.assertIn("model:allowed-model", authed.permissions)
        self.assertEqual(labelled.quotas.max_requests_per_minute, 0)
        self.assertEqual(authed.quotas.max_requests_per_minute, 5)
        self.assertTrue(authed.authenticated)
        self.assertEqual(authed.credential_id, fingerprint)
        self.assertFalse(labelled.authenticated)
        self.assertEqual(labelled.credential_id, "")

    def test_label_cannot_spoof_authenticated_principal(self):
        resolver = self._resolver()
        labelled = resolver.resolve_cooperative("mallory", source="client_label")
        self.assertFalse(labelled.authenticated)
        self.assertEqual(labelled.credential_id, "")
        self.assertEqual(labelled.audit.authenticated, False)
        self.assertEqual(labelled.audit.credential_id, "")
        self.assertEqual(labelled.audit.identity_mode, "cooperative")

    def test_rate_limit_windows_are_per_label(self):
        now = [1000.0]
        resolver = self._resolver(
            default_quotas={"max_requests_per_minute": 2},
            now=lambda: now[0],
        )
        # Exhaust alice's own window: resolve+check per request, as the
        # live path does (resolve registers, check enforces). Limit 2
        # permits exactly 2 requests; the 3rd raises.
        for _ in range(2):
            resolver.check_rate_limit(
                resolver.resolve_cooperative("alice", source="client_label")
            )
        with self.assertRaises(QuotaExceeded):
            resolver.check_rate_limit(
                resolver.resolve_cooperative("alice", source="client_label")
            )
        # Bob's window is untouched by alice's flood.
        resolver.check_rate_limit(
            resolver.resolve_cooperative("bob", source="client_label")
        )
        self.assertIsNot(
            resolver._audit["alice"], resolver._audit["bob"]
        )

    def test_audit_entries_are_per_label(self):
        resolver = self._resolver()
        resolver.resolve_cooperative("alice", source="client_label")
        resolver.resolve_cooperative("alice", source="client_label")
        resolver.resolve_cooperative("bob", source="client_label")
        self.assertEqual(resolver._audit["alice"].request_count, 2)
        self.assertEqual(resolver._audit["bob"].request_count, 1)


if __name__ == "__main__":
    unittest.main()
