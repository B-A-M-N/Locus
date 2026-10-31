"""Production urllib transport diagnostics stay bounded and secret-free."""

from __future__ import annotations

import socket
import unittest
import urllib.error
from unittest import mock

from gateway.providers.base import (
    CanonicalRequest,
    ProviderCredential,
    ProviderTarget,
)
from gateway.providers.execution import execute_attempt
from gateway.providers.freeinference import FreeInferenceAdapter
from gateway.transport import OutcomeEvidence


class TestUrllibTransportDiagnostics(unittest.TestCase):
    def test_header_timeout_has_safe_unknown_phase_and_uncertain_outcome(self):
        timeout = socket.timeout("timed out for https://secret.invalid/token")
        request = CanonicalRequest(
            endpoint="chat",
            model="test-model",
            payload={"model": "test-model", "messages": []},
        )

        for failure in (urllib.error.URLError(timeout), timeout):
            opener = mock.Mock()
            opener.open.side_effect = failure
            with mock.patch(
                    "gateway.providers.base.build_isolated_opener",
                    return_value=opener):
                result = execute_attempt(
                    adapter=FreeInferenceAdapter(),
                    target=ProviderTarget(
                        base_url="https://secret.invalid",
                        provider="freeinference"),
                    request=request,
                    credential=ProviderCredential(secret="top-secret-key"),
                    timeout=0.01,
                )

            self.assertEqual(result.status, 0)
            self.assertEqual(result.evidence, OutcomeEvidence.UNKNOWN)
            self.assertEqual(result.transport_diagnostic, {
                "phase": "unknown",
                "category": "timeout",
                "reused": False,
            })
            self.assertNotIn("secret.invalid", repr(result.transport_diagnostic))
            self.assertNotIn("top-secret-key", repr(result.transport_diagnostic))
            self.assertEqual(opener.open.call_count, 1)


if __name__ == "__main__":
    unittest.main()
