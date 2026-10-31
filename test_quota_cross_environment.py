"""P1: cross-environment quota proof — one client, two routes, one aggregate."""

from __future__ import annotations

import unittest

from gateway.admission import SharedAdmissionBudget
from gateway.config import GatewayConfig


class CrossEnvironmentQuotaTests(unittest.TestCase):
    def test_client_allowance_is_route_specific(self):
        # Contract change (free-threading isolation review): the shared
        # budget keys client occupancy by (provider, account, client),
        # so one label holds a separate allowance on each route and
        # Meta calls cannot consume the staging allowance (or reverse).
        # Same-label abuse across routes stays bounded by the
        # gateway-wide cap; a single-route flood is still refused with
        # that route's own reason.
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
        # ...but the staging scope has its own allowance.
        staging_held = []
        for i in range(4):
            ticket = budget.reserve(
                "client-x", provider="staging", model=f"s{i}")
            self.assertIsNotNone(ticket)
            staging_held.append(ticket)
        self.assertIsNone(
            budget.reserve("client-x", provider="staging", model="s4"))
        # Logical and physical attempts reconcile at the boundary.
        snap = budget.snapshot()
        self.assertEqual(snap["logical_requests_total"], 8)
        self.assertEqual(snap["physical_attempts_total"], 8)
        # Release frees only the scope it belonged to.
        budget.release(meta_held.pop())
        self.assertIsNotNone(
            budget.reserve("client-x", provider="meta", model="m4"))
        self.assertIsNone(
            budget.reserve("client-x", provider="staging", model="s4"))
        for ticket in meta_held + staging_held:
            budget.release(ticket)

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
