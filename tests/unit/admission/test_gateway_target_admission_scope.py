"""Admission must reserve the validated model target's capacity scopes."""

from dataclasses import replace
from types import SimpleNamespace
import unittest

from gateway.admission import (
    AdmissionController,
    SharedAdmissionBudget,
)
from gateway.config import GatewayConfig
from gateway.runtime.coordinator import RequestCoordinator
from gateway.runtime.context import AdmissionRejection
from gateway.router.policy import RouteTarget


class _TargetAdmissionHandler:
    def __init__(self, controller):
        self.controller = controller
        self.scopes = []

    def _ctl(self):
        return self.controller

    def _effective_queue_wait_seconds(self, requested=None):
        return 0.01 if requested is None else max(0.0, float(requested))

    def _admit_request(self, entry, client, priority, model, timeout,
                       attempt=1, wait_for_cooldown=False,
                       result_diagnostic=None, logical=None,
                       provider=None, account=None, credential=""):
        self.scopes.append((provider, account, model, attempt))
        ticket = self.controller.request_admission(
            client=client,
            priority=priority,
            timeout=timeout,
            model=model,
            wait_for_cooldown=wait_for_cooldown,
            result_diagnostic=result_diagnostic,
            logical=logical,
            provider=provider,
            account=account,
            credential=credential,
        )
        if ticket is None:
            return None
        if self.controller.wait_for_admission(
                ticket, timeout=timeout, result_diagnostic=result_diagnostic):
            return ticket
        return None


class TargetAdmissionScopeTests(unittest.TestCase):
    def setUp(self):
        self.config = GatewayConfig(
            provider_id="inbound-provider",
            max_concurrent_global=8,
            max_concurrent_per_client=8,
            max_concurrent_per_model=8,
            model_max_concurrent=8,
            max_queue_size=16,
            max_queued_per_client=16,
            provider_limits={"provider-a": 2, "provider-b": 1},
            client_quotas={
                "account-a1": {"max_concurrent_requests": 1},
                "account-a2": {"max_concurrent_requests": 1},
                "account-b1": {"max_concurrent_requests": 1},
            },
        )
        self.budget = SharedAdmissionBudget.from_config(self.config)
        self.controller = AdmissionController(self.config)
        self.controller.shared_budget = self.budget
        self.controller.shared_provider_id = "inbound-provider"
        self.controller.account = "inbound-account"
        self.handler = _TargetAdmissionHandler(self.controller)
        self.coordinator = RequestCoordinator(self.handler)

    @staticmethod
    def _plan(provider, account, model):
        target = RouteTarget(
            provider=provider,
            account=account,
            model_id=model,
            environment="inbound-route",
            upstream_root="https://upstream.invalid",
            forwarded_path="/v1",
        )
        return SimpleNamespace(
            target=target,
            target_model="served-alias",
        )

    def _admit_target(self, provider, account, model, *, timeout=0.02):
        return self.coordinator.acquire_admission(
            self._plan(provider, account, model),
            client="client-1",
            priority=1,
            route_model="requested-alias",
            timeout_s=timeout,
            result_diagnostic={},
        )

    def _release(self, ticket, model, priority=1):
        self.controller.release(
            "client-1", priority, model, ticket=ticket)

    def test_initial_admission_uses_each_concrete_target_scope(self):
        kind_a, ticket_a = self._admit_target(
            "provider-a", "account-a1", "shared-model-name")
        kind_b, ticket_b = self._admit_target(
            "provider-b", "account-b1", "shared-model-name")

        self.assertEqual(kind_a, "admitted")
        self.assertEqual(kind_b, "admitted")
        self.assertEqual(
            self.handler.scopes,
            [("provider-a", "account-a1", "shared-model-name", 1),
             ("provider-b", "account-b1", "shared-model-name", 1)],
        )
        snapshot = self.budget.snapshot()
        self.assertEqual(snapshot["gateway_wide"]["active"], 2)
        self.assertEqual(snapshot["active_by_provider"], {
            "provider-a": 1, "provider-b": 1,
        })
        self.assertEqual(snapshot["active_by_account"], {
            self.budget._account_key("provider-a", "account-a1"): 1,
            self.budget._account_key("provider-b", "account-b1"): 1,
        })
        self.assertIn(self.budget._scoped_model_key(
            "provider-a", "account-a1", "shared-model-name"),
            snapshot["active_by_model"])
        self.assertIn(self.budget._scoped_model_key(
            "provider-b", "account-b1", "shared-model-name"),
            snapshot["active_by_model"])

        self._release(ticket_a, "shared-model-name")
        self._release(ticket_b, "shared-model-name")
        after = self.budget.snapshot()
        self.assertEqual(after["gateway_wide"]["active"], 0)
        self.assertEqual(after["active_by_provider"], {})
        self.assertEqual(after["active_by_account"], {})
        self.assertEqual(after["active_by_model"], {})
        self.assertEqual(after["accounting_anomalies"], 0)

    def test_retry_readmission_preserves_provider_account_and_model(self):
        kind, ticket = self._admit_target(
            "provider-a", "account-a1", "upstream-model-a")
        self.assertEqual(kind, "admitted")
        holder = RequestCoordinator.AdmissionHolder(
            self.handler,
            client="client-1",
            route_model="upstream-model-a",
            priority=1,
        )
        holder.attach(ticket)
        holder.release()

        retry = holder.reacquire(
            timeout_s=0.02,
            wait_for_cooldown=False,
            attempt=2,
            log_entry=None,
            result_diagnostic={},
        )

        self.assertIsNotNone(retry)
        self.assertEqual(self.handler.scopes[-1], (
            "provider-a", "account-a1", "upstream-model-a", 2))
        snapshot = self.budget.snapshot()
        self.assertEqual(snapshot["active_by_provider"], {"provider-a": 1})
        self.assertEqual(snapshot["active_by_account"], {
            self.budget._account_key("provider-a", "account-a1"): 1})
        self.assertEqual(snapshot["gateway_wide"]["active"], 1)
        self.assertEqual(snapshot["accounting_anomalies"], 0)

        holder.attach(retry)
        holder.release()
        holder.close_logical()
        self.assertEqual(self.budget.snapshot()["gateway_wide"]["active"], 0)
        self.assertEqual(self.budget.snapshot()["accounting_anomalies"], 0)

    def test_provider_and_account_caps_refuse_only_the_matching_target(self):
        kind_a1, ticket_a1 = self._admit_target(
            "provider-a", "account-a1", "model-a1")
        self.assertEqual(kind_a1, "admitted")

        # Same provider, distinct account and model: it uses the second
        # provider-a slot and does not inherit account-a1's limit.
        kind_a2, ticket_a2 = self._admit_target(
            "provider-a", "account-a2", "model-a2")
        self.assertEqual(kind_a2, "admitted")

        # Another provider remains available while provider-a is full.
        kind_b, ticket_b = self._admit_target(
            "provider-b", "account-b1", "model-b")
        self.assertEqual(kind_b, "admitted")

        # A third provider-a reservation is refused by provider capacity.
        kind_a3, ticket_a3 = self._admit_target(
            "provider-a", "account-a3", "model-a3", timeout=0.02)
        self.assertEqual(kind_a3, "rejected")
        self.assertIsInstance(ticket_a3, AdmissionRejection)
        self.assertEqual(
            ticket_a3.diagnostic.get("retry_admission_reason"),
            "admission_capacity",
        )

        # Reusing account-a1 on a different model is refused by that
        # account's own cap even though provider-a has an open slot.
        self._release(ticket_a2, "model-a2")
        kind_same_account, ticket_same_account = self._admit_target(
            "provider-a", "account-a1", "model-a4", timeout=0.02)
        self.assertEqual(kind_same_account, "rejected")
        self.assertIsInstance(ticket_same_account, AdmissionRejection)
        self.assertEqual(
            ticket_same_account.diagnostic.get("retry_admission_reason"),
            "admission_capacity",
        )

        self._release(ticket_a1, "model-a1")
        self._release(ticket_b, "model-b")
        snapshot = self.budget.snapshot()
        self.assertEqual(snapshot["gateway_wide"]["active"], 0)
        self.assertEqual(snapshot["active_by_provider"], {})
        self.assertEqual(snapshot["active_by_account"], {})
        self.assertEqual(snapshot["accounting_anomalies"], 0)

    def test_same_account_label_has_independent_provider_capacity(self):
        self.config = GatewayConfig(
            max_concurrent_global=8,
            max_concurrent_per_client=8,
            account_capacity_limits=(
                {"provider": "provider-a", "account": "shared",
                 "max_concurrent_requests": 1},
                {"provider": "provider-b", "account": "shared",
                 "max_concurrent_requests": 1},
            ),
        )
        self.budget = SharedAdmissionBudget.from_config(self.config)
        self.controller = AdmissionController(self.config)
        self.controller.shared_budget = self.budget
        self.controller.shared_provider_id = "inbound-provider"
        self.controller.account = "inbound-account"
        self.handler = _TargetAdmissionHandler(self.controller)
        self.coordinator = RequestCoordinator(self.handler)

        kind_a, ticket_a = self._admit_target(
            "provider-a", "shared", "model-a")
        kind_b, ticket_b = self._admit_target(
            "provider-b", "shared", "model-b")
        kind_a_full, ticket_a_full = self._admit_target(
            "provider-a", "shared", "model-a-2", timeout=0.02)

        self.assertEqual(kind_a, "admitted")
        self.assertEqual(kind_b, "admitted")
        self.assertEqual(kind_a_full, "rejected")
        self.assertIsInstance(ticket_a_full, AdmissionRejection)
        snapshot = self.budget.snapshot()
        self.assertEqual(snapshot["active_by_account"], {
            self.budget._account_key("provider-a", "shared"): 1,
            self.budget._account_key("provider-b", "shared"): 1,
        })

        self._release(ticket_a, "model-a")
        self._release(ticket_b, "model-b")

    def test_account_limit_contraction_preserves_and_honors_live_reservations(self):
        config = GatewayConfig(
            max_concurrent_global=8,
            max_concurrent_per_client=8,
            account_capacity_limits=(
                {"provider": "provider-a", "account": "shared",
                 "max_concurrent_requests": 2},
            ),
        )
        budget = SharedAdmissionBudget.from_config(config)
        self.config = config
        self.budget = budget
        self.controller = AdmissionController(config)
        self.controller.shared_budget = budget
        self.controller.shared_provider_id = "inbound-provider"
        self.handler = _TargetAdmissionHandler(self.controller)
        self.coordinator = RequestCoordinator(self.handler)

        kind_a, ticket_a = self._admit_target(
            "provider-a", "shared", "model-a")
        kind_b, ticket_b = self._admit_target(
            "provider-a", "shared", "model-b")
        self.assertEqual((kind_a, kind_b), ("admitted", "admitted"))

        contracted_config = replace(
            config,
            account_capacity_limits=(
                {"provider": "provider-a", "account": "shared",
                 "max_concurrent_requests": 1},
            ),
        )
        contracted = budget.with_policy(contracted_config)
        account_key = budget._account_key("provider-a", "shared")
        self.assertEqual(contracted.snapshot()["active_by_account"], {
            account_key: 2})
        self.assertEqual(contracted.probe(
            "client-1", "provider-a", "model-c", account="shared"),
            "account_capacity")

        self._release(ticket_a, "model-a")
        self.assertEqual(contracted.snapshot()["active_by_account"], {
            account_key: 1})
        self.assertEqual(contracted.probe(
            "client-1", "provider-a", "model-c", account="shared"),
            "account_capacity")

        self._release(ticket_b, "model-b")
        self.assertEqual(contracted.snapshot()["active_by_account"], {})
        self.assertEqual(contracted.probe(
            "client-1", "provider-a", "model-c", account="shared"), "")


if __name__ == "__main__":
    unittest.main()
