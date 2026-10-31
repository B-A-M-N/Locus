"""Guard artifact digest pin (P1-14 release hardening).

A release can pin the qualified installed guard build via
``FI_GW_GUARD_DIGEST``. Startup (``ensure_guard_available``) must refuse
to run when the pin is set but the loaded guard artifact does not hash
to exactly that value — or when no guard artifact is loaded at all.
"""
import os
import unittest


class GuardDigestPinTest(unittest.TestCase):
    def setUp(self):
        self._saved = os.environ.get("FI_GW_GUARD_DIGEST")

    def tearDown(self):
        if self._saved is None:
            os.environ.pop("FI_GW_GUARD_DIGEST", None)
        else:
            os.environ["FI_GW_GUARD_DIGEST"] = self._saved

    def test_status_carries_digest_field(self):
        import gateway.guard as guard

        status = guard.guard_status()
        self.assertIn("digest", status)
        if guard.GUARD_ENABLED:
            self.assertTrue(status["digest"],
                            f"enabled guard must hash: {status['source']}")
        else:
            self.assertIsNone(status["digest"])

    def test_matching_pin_passes_through(self):
        import gateway.guard as guard

        if not guard.GUARD_ENABLED:
            self.skipTest("no guard artifact loaded in this environment")
        actual = guard.guard_source_digest()
        self.assertTrue(actual)
        os.environ["FI_GW_GUARD_DIGEST"] = actual
        status = guard.ensure_guard_available(required=False)
        self.assertTrue(status["enabled"])
        self.assertEqual(status["digest"], actual)

    def test_mismatched_pin_refuses(self):
        import gateway.guard as guard

        if not guard.GUARD_ENABLED:
            self.skipTest("no guard artifact loaded in this environment")
        os.environ["FI_GW_GUARD_DIGEST"] = "0" * 64
        with self.assertRaises(guard.GuardUnavailableError):
            guard.ensure_guard_available(required=False)

    def test_pin_without_guard_refuses(self):
        import gateway.guard as guard

        saved = guard.GUARD_ENABLED
        guard.GUARD_ENABLED = False
        try:
            os.environ["FI_GW_GUARD_DIGEST"] = "a" * 64
            with self.assertRaises(guard.GuardUnavailableError):
                guard.ensure_guard_available(required=False)
        finally:
            guard.GUARD_ENABLED = saved

    def test_no_pin_preserves_optional_fallback(self):
        import gateway.guard as guard

        os.environ.pop("FI_GW_GUARD_DIGEST", None)
        saved = guard.GUARD_ENABLED
        guard.GUARD_ENABLED = False
        try:
            status = guard.ensure_guard_available(required=False)
            self.assertFalse(status["enabled"])
            self.assertTrue(status["degraded"])
        finally:
            guard.GUARD_ENABLED = saved

    def test_receipt_records_guard_identity(self):
        from gateway.runtime import entrypoint as _ep

        receipt = _ep._build_deployment_receipt(
            commit="abc123",
            code_identity="id",
            config_fingerprint="fp",
            guard_source="installed:/opt/guard",
            guard_digest="d" * 64,
        )
        self.assertEqual(receipt["guard_source"], "installed:/opt/guard")
        self.assertEqual(receipt["guard_digest"], "d" * 64)


if __name__ == "__main__":
    unittest.main()
