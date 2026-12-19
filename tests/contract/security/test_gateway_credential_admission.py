"""Focused regressions for shared per-credential admission accounting."""

from types import SimpleNamespace
import threading
import unittest

from gateway.admission import (
    AdmissionController,
    AdmissionCoordinator,
    SharedAdmissionBudget,
)
from gateway.config import GatewayConfig
from gateway.credentials.manager import CredentialManager


class CredentialAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.config = GatewayConfig(
            max_concurrent_global=12,
            max_concurrent_per_client=8,
            max_concurrent_per_credential=1,
            max_concurrent_per_model=12,
            max_queue_size=16,
            max_queued_per_client=16,
        )
        self.budget = SharedAdmissionBudget.from_config(self.config)

    def test_cap_is_shared_across_clients_and_released_once(self):
        first = self.budget.decide(
            "client-a", "provider-a", "model", account="account-a",
            credential="logical-credential-id",
        )
        self.assertIsNotNone(first.reservation)

        refused = self.budget.decide(
            "client-b", "provider-a", "model", account="account-a",
            credential="logical-credential-id",
        )
        self.assertIsNone(refused.reservation)
        self.assertEqual(refused.rejection_reason, "credential_capacity")
        self.assertEqual(refused.rejection_scope, "provider_credential")

        # Releasing the same logical ticket twice must not create capacity.
        self.budget.release(first.reservation)
        self.budget.release(first.reservation)
        admitted = self.budget.decide(
            "client-b", "provider-a", "model", account="account-a",
            credential="logical-credential-id",
        )
        self.assertIsNotNone(admitted.reservation)
        self.assertEqual(self.budget.accounting_anomalies, 1)
        self.budget.release(admitted.reservation)

    def test_logical_id_aggregates_versions_but_scope_is_provider_account(self):
        # The admission API receives the logical ID, never a version-specific
        # identity, so rotated versions collide on the same live cap.
        old_version = self.budget.decide(
            "a", "provider-a", "m", account="account-a",
            credential="same-logical-id",
        )
        rotated_version = self.budget.decide(
            "b", "provider-a", "m", account="account-a",
            credential="same-logical-id",
        )
        self.assertEqual(rotated_version.rejection_reason, "credential_capacity")

        other_provider = self.budget.decide(
            "b", "provider-b", "m", account="account-a",
            credential="same-logical-id",
        )
        other_account = self.budget.decide(
            "c", "provider-a", "m", account="account-b",
            credential="same-logical-id",
        )
        self.assertIsNotNone(other_provider.reservation)
        self.assertIsNotNone(other_account.reservation)
        self.budget.release(old_version.reservation)
        self.budget.release(other_provider.reservation)
        self.budget.release(other_account.reservation)

    def test_controller_queue_propagates_credential_scope(self):
        controller = AdmissionController(
            self.config, shared_budget=self.budget)
        controller.shared_provider_id = "provider-a"
        controller.account = "account-a"
        first = controller.request_admission(
            "client-a", model="model", provider="provider-a",
            account="account-a", credential="logical-id")
        self.assertTrue(controller.wait_for_admission(first, timeout=0.01))

        queued = controller.request_admission(
            "client-b", model="model", provider="provider-a",
            account="account-a", credential="logical-id")
        self.assertTrue(queued._was_queued)
        self.assertEqual(queued._budget_credential, "logical-id")
        self.assertFalse(queued.is_set())

        controller.release("client-a", model="model", ticket=first)
        self.assertTrue(controller.wait_for_admission(queued, timeout=0.1))
        self.assertEqual(self.budget.snapshot()["active_credential_scopes"], 1)
        controller.release("client-b", model="model", ticket=queued)
        self.assertEqual(self.budget.snapshot()["active_credential_scopes"], 0)

    def test_credential_key_is_not_returned_in_budget_snapshot(self):
        ticket = self.budget.decide(
            "client", "provider-a", "model", account="account-a",
            credential="private-credential-id",
        )
        snapshot = self.budget.snapshot()
        rendered = repr(snapshot)
        self.assertNotIn("private-credential-id", rendered)
        self.assertEqual(snapshot["active_credential_scopes"], 1)
        self.budget.release(ticket.reservation)

    def test_rotation_between_selection_and_lease_continues_in_lineage(self):
        """F04: a same-lineage rotation continues a queued request.

        Admission was charged to the logical credential id, which the
        rotation does not change: the post-admission lease carries the
        CURRENT version. A different lineage still fails closed -- see
        the runtime-context binding regressions.
        """
        manager = CredentialManager()
        selected, _ = manager.install_active(
            "provider-a", "account-a", "first-secret", actor="test")
        rotated, changed = manager.install_active(
            "provider-a", "account-a", "second-secret", actor="test")
        self.assertTrue(changed)
        self.assertEqual(selected.credential_id, rotated.credential_id)
        self.assertEqual(rotated.version, selected.version + 1)
        lease = manager._lease_for_selection(selected)
        self.assertIsNotNone(lease)
        self.assertEqual(
            manager.inflight_count(selected.credential_id, rotated.version), 1)
        self.assertEqual(
            lease.record.credential_id, selected.credential_id)
        self.assertEqual(lease.record.version, rotated.version)
        self.assertEqual(lease.secret().reveal(), "second-secret")
        lease.release()
        self.assertEqual(
            manager.inflight_count(selected.credential_id, rotated.version), 0)

    def test_retry_reason_preserves_scoped_reason(self):
        class Controller:
            def request_admission(inner_self, **kwargs):
                inner_self.kwargs = kwargs
                event = threading.Event()
                event._admission_state = "timed_out"
                return event

            def wait_for_admission(inner_self, event, **kwargs):
                kwargs["result_diagnostic"].update({
                    "rejection_reason": "admission_timeout",
                    "retry_admission_reason": "model_capacity",
                })
                return False

        class Handler(AdmissionCoordinator):
            def __init__(inner_self):
                inner_self.controller = Controller()

            def _ctl(inner_self):
                return inner_self.controller

            def _effective_queue_wait_seconds(
                    inner_self, timeout, *, controller=None):
                return timeout

            def _client_is_disconnected(inner_self):
                return False

        handler = Handler()
        entry = SimpleNamespace(admission_wait_ms=0, admission_state="")
        diagnostic = {}
        self.assertIsNone(handler._admit_request(
            entry, "client", 1, "model", timeout=0.01,
            result_diagnostic=diagnostic, credential="credential-id",
        ))
        self.assertEqual(entry.retry_admission_reason, "model_capacity")
        self.assertEqual(
            handler.controller.kwargs["credential"], "credential-id")


if __name__ == "__main__":
    unittest.main()
