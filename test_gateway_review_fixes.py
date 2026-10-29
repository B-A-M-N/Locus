"""Regression tests for the defects found by the independent review.

Three defects are covered:

1. ``gateway/observability/views.py::provider_health_view`` returned the raw
   upstream error string while every sibling view scrubbed it, so a provider
   that echoed a credential back in its error message leaked that credential
   through an independently queryable view.

2. ``gateway/admission.py::SharedAdmissionBudget.reserve`` rolled back a
   failed reservation with the wrong arithmetic: it decremented counters that
   had never been incremented (raising KeyError and masking the original
   error) and left the levels it HAD taken in place (leaking capacity slots
   for ever).  The rollback now unwinds exactly the levels that were taken.

3. ``gateway/credentials/manager.py::CredentialManager.revoke`` resolved the
   provider adapter ONCE from an arbitrary version of the credential id and
   reused it for every version, so a credential id holding versions from more
   than one provider had one provider key revoked at ANOTHER provider.  The
   adapter is now resolved per record.
"""

from __future__ import annotations

import unittest

from gateway.admission import SharedAdmissionBudget
from gateway.config import GatewayConfig
from gateway.credentials import (
    CredentialManager,
    MemoryCredentialStore,
    ProviderCredentialAdapter,
    ProviderOperationOutcome,
    ProviderRegistry,
)
from gateway.observability import OperationalViews
from gateway.observability.redaction import register_secret

SYNTHETIC_SECRET = "synthetic-provider-key-abcdef123456"


def _config() -> GatewayConfig:
    return GatewayConfig(
        max_concurrent_global=8,
        max_concurrent_per_client=4,
        max_concurrent_per_model=8,
        max_queue_size=256,
        max_queued_per_client=256,
        max_client_history=64,
    )


class _RecordingAdapter(ProviderCredentialAdapter):
    """Adapter that records which provider a revoke was issued at."""

    def __init__(self, provider_id: str) -> None:
        self.provider_id = provider_id
        self.revoke_calls: list = []

    def supports_revoke(self) -> bool:
        return True

    def revoke(self, record, secret):
        self.revoke_calls.append(record)
        return ProviderOperationOutcome(
            performed=True, detail="revoked at " + self.provider_id
        )


class ProviderHealthViewScrubTests(unittest.TestCase):
    """A provider error can carry a credential the provider echoed back."""

    def _views_with_secret_error(self):
        views = OperationalViews()
        register_secret(SYNTHETIC_SECRET)
        views.record_provider_result(
            "openai",
            ok=False,
            error="upstream rejected key " + SYNTHETIC_SECRET + " (401 invalid api key)",
        )
        return views

    def test_provider_health_view_scrubs_a_registered_secret(self):
        views = self._views_with_secret_error()
        health = views.provider_health_view()
        self.assertNotIn(SYNTHETIC_SECRET, repr(health))
        self.assertIn("[redacted]", health["providers"][0]["last_error"])

    def test_every_view_scrubs_the_same_secret(self):
        views = self._views_with_secret_error()
        for name, payload in (
            ("provider_health_view", views.provider_health_view()),
            ("errors_view", views.errors_view()),
            ("snapshot", views.snapshot()),
            ("credential_status_view", views.credential_status_view()),
        ):
            self.assertNotIn(SYNTHETIC_SECRET, repr(payload), name)

    def test_a_healthy_provider_reports_no_error(self):
        views = OperationalViews()
        views.record_provider_result("openai", ok=True, error=None)
        health = views.provider_health_view()
        self.assertIsNone(health["providers"][0]["last_error"])


class AdmissionRollbackTests(unittest.TestCase):
    """A refused reservation must leave NO capacity slot behind."""

    INJECT_POINTS = (
        "clock",
        "touch_provider",
        "touch_client",
        "touch_account",
        "touch_model",
    )

    def _budget_with_failure_at(self, inject):
        budget = SharedAdmissionBudget.from_config(_config())
        if inject == "clock":
            def boom():
                raise RuntimeError("injected clock failure")
            budget._clock = boom
        else:
            def boom(key):
                raise RuntimeError("injected " + inject + " failure")
            setattr(budget, "_" + inject, boom)
        return budget

    def _assert_no_concurrency_slot_leaked(self, budget):
        # No CONCURRENCY slot may survive a failed reservation.
        self.assertEqual(budget._gateway_active, 0)
        self.assertEqual(budget._active_by_client, {})
        self.assertEqual(budget._active_by_provider, {})
        self.assertEqual(budget._active_by_account, {})
        self.assertEqual(budget._active_by_model, {})
        self.assertEqual(budget._logical_active, 0)

    def _assert_nothing_leaked(self, budget):
        # A failed reservation must leave NO trace: no concurrency slot, no
        # rate-limit sample and no lifetime counter.  (A SUCCESSFUL
        # reservation legitimately keeps its rate-limit sample and its
        # lifetime counter, because the request really happened.)
        self._assert_no_concurrency_slot_leaked(budget)
        self.assertEqual(budget._logical_requests_total, 0)
        for window in budget._client_rpm.values():
            self.assertEqual(len(window), 0)

    def test_rollback_is_exact_at_every_injection_point(self):
        for inject in self.INJECT_POINTS:
            with self.subTest(inject=inject):
                budget = self._budget_with_failure_at(inject)
                with self.assertRaises(RuntimeError):
                    budget.reserve(
                        client="c1", provider="p1", model="m1", account="a1"
                    )
                self._assert_nothing_leaked(budget)

    def test_the_rollback_does_not_mask_the_original_error(self):
        # The pre-fix rollback raised KeyError from a counter that had never
        # been incremented, which hid the real failure.
        budget = self._budget_with_failure_at("touch_client")
        with self.assertRaises(RuntimeError) as caught:
            budget.reserve(client="c1", provider="p1", model="m1", account="a1")
        self.assertIn("injected touch_client failure", str(caught.exception))

    def test_a_successful_reservation_is_unaffected(self):
        budget = SharedAdmissionBudget.from_config(_config())
        ticket = budget.reserve(
            client="c1", provider="p1", model="m1", account="a1")
        self.assertIsNotNone(ticket)
        self.assertEqual(budget._gateway_active, 1)
        budget.release(ticket)
        self._assert_no_concurrency_slot_leaked(budget)
        # The request really happened, so its quota units are kept.
        self.assertEqual(budget._logical_requests_total, 1)
        self.assertEqual(
            sum(len(w) for w in budget._client_rpm.values()), 1)

    def test_a_reservation_after_a_failed_one_still_succeeds(self):
        budget = self._budget_with_failure_at("touch_client")
        with self.assertRaises(RuntimeError):
            budget.reserve(client="c1", provider="p1", model="m1", account="a1")
        # Restore the helper and prove the budget is still usable.
        budget._touch_client = lambda key: None
        ticket = budget.reserve(
            client="c1", provider="p1", model="m1", account="a1")
        self.assertIsNotNone(ticket)
        budget.release(ticket)
        self._assert_no_concurrency_slot_leaked(budget)


class CredentialRevokeProviderIsolationTests(unittest.TestCase):
    """A credential version must be revoked at ITS OWN provider."""

    def _manager(self):
        registry = ProviderRegistry()
        alpha = _RecordingAdapter("alpha")
        beta = _RecordingAdapter("beta")
        registry.register_adapter(alpha)
        registry.register_adapter(beta)
        manager = CredentialManager(MemoryCredentialStore(), registry)
        return manager, alpha, beta

    def test_each_version_is_revoked_at_its_own_provider(self):
        manager, alpha, beta = self._manager()
        alpha_record = manager.register(
            "alpha", "acct", "sk-alpha-secret-000000", actor="op")
        beta_record = manager.register(
            "beta", "acct", "sk-beta-secret-000000", actor="op")
        # A credential id that holds versions from two providers is not
        # reachable through the public API, but the manager must still be
        # correct if one ever appears (a restored or imported store).
        manager._records[alpha_record.credential_id][2] = beta_record

        manager.revoke(alpha_record.credential_id, actor="op")

        self.assertEqual(len(alpha.revoke_calls), 1)
        self.assertEqual(len(beta.revoke_calls), 1)
        self.assertEqual(alpha.revoke_calls[0].provider, "alpha")
        self.assertEqual(beta.revoke_calls[0].provider, "beta")

    def test_a_single_provider_credential_still_revokes_once(self):
        manager, alpha, beta = self._manager()
        record = manager.register(
            "alpha", "acct", "sk-alpha-secret-000000", actor="op")
        manager.revoke(record.credential_id, actor="op")
        self.assertEqual(len(alpha.revoke_calls), 1)
        self.assertEqual(len(beta.revoke_calls), 0)


if __name__ == "__main__":
    unittest.main()
