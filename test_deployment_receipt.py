"""Gate 1: deployment receipt pins the running artifact (no credentials)."""

from __future__ import annotations

import inspect
import unittest

from gateway.runtime import entrypoint as _ep


class DeploymentReceiptTests(unittest.TestCase):
    def test_receipt_has_required_fields_and_no_secrets(self):
        receipt = _ep._build_deployment_receipt(
            commit="abc123def456",
            code_identity="deadbeef",
            config_fingerprint="feedface",
            release_id="candidate-1",
        )
        for key in ("deployed_commit", "release_id", "code_identity",
                    "config_fingerprint", "dependency_revision", "pid",
                    "startup_time"):
            self.assertIn(key, receipt)
        blob = repr(receipt).lower()
        self.assertNotIn("secret", blob)
        self.assertNotIn("api_key", blob)
        self.assertNotIn("bearer", blob)
        self.assertEqual(receipt["release_id"], "candidate-1")

    def test_release_id_falls_back_to_commit_prefix(self):
        receipt = _ep._build_deployment_receipt(
            commit="63956f5abc",
            code_identity="x",
            config_fingerprint="y",
        )
        self.assertTrue(receipt["release_id"].startswith("63956f5"))

    def test_status_exposes_deployment_receipt(self):
        src = inspect.getsource(_ep.GatewayHandler._handle_status)
        self.assertIn("deployment", src)
        self.assertIn("deployment_receipt", src)


if __name__ == "__main__":
    unittest.main()
