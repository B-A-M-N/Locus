#!/usr/bin/env python3
"""Authenticated client identity as an explicit opt-in.

Cooperative mode (the default) groups cooperating local clients by a validated
label. Authenticated mode discards the label and resolves identity from a
gateway credential verified server-side, so rotating labels cannot take a fresh
allowance. A missing or invalid credential must be rejected, never treated as a
fallback to cooperative mode.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import (
    ClientIdentityError,
    GatewayConfig,
    GatewayHandler,
    parse_client_credentials,
    validate_gateway_config,
)

CREDENTIALS = "codex:secret-abc,claude:secret-xyz"
COOPERATIVE = GatewayConfig()
AUTHENTICATED = GatewayConfig(
    client_identity_mode="authenticated",
    client_credentials=parse_client_credentials(CREDENTIALS),
)


class _FakeRoute:
    forwarded_path = "/v1/chat/completions"


class _FakeHandler(GatewayHandler):
    """A GatewayHandler that skips BaseHTTPRequestHandler's socket setup.

    ``route`` is a read-only property that falls back to ``active_route``, so
    that is what a test doubles up.
    """

    def __init__(self, config, headers):
        self.config = config
        self.headers = headers
        self.active_route = _FakeRoute()
        self.path = "/v1/chat/completions"


def identify(config, headers):
    """Call the real ``_identify_client`` on a handler-shaped instance."""
    return _FakeHandler(config, headers)._identify_client()


class TestCredentialParsing(unittest.TestCase):
    def test_valid_pairs(self):
        parsed = parse_client_credentials("codex:abc, claude:xyz")
        self.assertEqual([c.name for c in parsed], ["codex", "claude"])

    def test_empty_string_is_no_credentials(self):
        self.assertEqual(parse_client_credentials(""), ())

    def test_malformed_entry_is_rejected(self):
        for bad in ("no-separator", ":nosecret", "noname:"):
            with self.assertRaises(ValueError):
                parse_client_credentials(bad)

    def test_duplicate_names_are_rejected(self):
        with self.assertRaises(ValueError):
            parse_client_credentials("codex:a,codex:b")


class TestAuthenticatedIdentity(unittest.TestCase):
    def test_credential_resolves_the_configured_name(self):
        self.assertEqual(
            identify(AUTHENTICATED, {"X-FI-Gateway-Credential": "secret-abc"}), "codex"
        )

    def test_caller_label_is_discarded(self):
        """Rotating labels must not change which allowance is consumed."""
        for i in range(10):
            self.assertEqual(
                identify(AUTHENTICATED, {
                    "X-FI-Gateway-Credential": "secret-abc",
                    "X-FI-Local-Client": f"rotating-{i}",
                }),
                "codex",
            )

    def test_missing_credential_is_rejected_not_fell_back(self):
        with self.assertRaises(ClientIdentityError):
            identify(AUTHENTICATED, {"X-FI-Local-Client": "codex"})

    def test_invalid_credential_is_rejected(self):
        with self.assertRaises(ClientIdentityError):
            identify(AUTHENTICATED, {"X-FI-Gateway-Credential": "wrong-secret"})

    def test_cooperative_mode_still_uses_the_label(self):
        self.assertEqual(identify(COOPERATIVE, {"X-FI-Local-Client": "codex"}), "codex")


class TestIdentityConfigValidation(unittest.TestCase):
    def test_default_mode_is_cooperative(self):
        self.assertEqual(GatewayConfig().client_identity_mode, "cooperative")

    def test_unknown_mode_is_rejected(self):
        with self.assertRaises(ValueError):
            validate_gateway_config(
                GatewayConfig(client_identity_mode="trust-me")
            )

    def test_authenticated_mode_requires_credentials(self):
        with self.assertRaises(ValueError):
            validate_gateway_config(
                GatewayConfig(client_identity_mode="authenticated")
            )

    def test_authenticated_mode_with_credentials_is_valid(self):
        validate_gateway_config(AUTHENTICATED)


if __name__ == "__main__":
    unittest.main()
