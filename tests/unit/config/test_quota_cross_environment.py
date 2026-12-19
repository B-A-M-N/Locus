"""P1: cross-environment quota proof — one client, two routes, one aggregate."""

from __future__ import annotations

import unittest

from gateway.admission import SharedAdmissionBudget
from gateway.config import GatewayConfig


class CrossEnvironmentQuotaTests(unittest.TestCase):
    def test_client_allowance_is_gateway_wide_across_routes(self):
        config = GatewayConfig(
            max_concurrent_global=24,
            max_concurrent_per_client=4,
        )
        budget = SharedAdmissionBudget.from_config(config)
        meta_held = []
        for i in range(4):
            ticket = budget.reserve("client-x", provider="meta", model=f"m{i}")
            self.assertIsNotNone(ticket)
            meta_held.append(ticket)
        # The meta scope is full for this label...
        self.assertIsNone(
            budget.reserve("client-x", provider="meta", model="m4"))
        # Switching route cannot mint another four shared slots.
        self.assertIsNone(
            budget.reserve("client-x", provider="staging", model="s0"))
        budget.release(meta_held.pop())
        staging_ticket = budget.reserve(
            "client-x", provider="staging", model="s0")
        self.assertIsNotNone(staging_ticket)
        self.assertIsNone(
            budget.reserve("client-x", provider="staging", model="s1"))
        # Logical and physical attempts reconcile at the boundary.
        snap = budget.snapshot()
        self.assertEqual(snap["logical_requests_total"], 5)
        self.assertEqual(snap["physical_attempts_total"], 5)
        # A freed shared client slot can be used from another route.
        budget.release(meta_held.pop())
        replacement = budget.reserve("client-x", provider="meta", model="m4")
        self.assertIsNotNone(replacement)
        self.assertIsNone(
            budget.reserve("client-x", provider="staging", model="s1"))
        for ticket in meta_held + [staging_ticket]:
            budget.release(ticket)
        budget.release(replacement)

    def test_global_bucket_binds_across_clients(self):
        config = GatewayConfig(
            max_concurrent_global=2,
            max_concurrent_per_client=16,
        )
        budget = SharedAdmissionBudget.from_config(config)
        first = budget.reserve("alice", provider="meta", model="m")
        second = budget.reserve("bob", provider="staging", model="s")
        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertIsNone(budget.reserve("carol", provider="meta", model="m"))


if __name__ == "__main__":
    unittest.main()
