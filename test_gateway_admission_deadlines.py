"""Deterministic regressions for queued admission deadline ownership."""

from __future__ import annotations

import threading
import time
import unittest

from gateway.admission import AdmissionController, SharedAdmissionBudget
from gateway.config import GatewayConfig
from gateway.runtime.composition_helpers import (
    build_controllers_for_config,
    shared_admission_policy_config,
)


def config(**overrides):
    values = dict(
        max_concurrent_global=4,
        max_concurrent_per_client=4,
        max_concurrent_per_model=4,
        max_queue_size=4,
        max_queued_per_client=2,
        max_queue_wait_seconds=3,
        max_client_history=32,
    )
    values.update(overrides)
    return GatewayConfig(**values)


class AdmissionDeadlineTests(unittest.TestCase):
    def test_logical_admission_skips_its_already_consumed_rpm_unit(self):
        cfg = config(client_quotas={
            "alice": {"max_requests_per_minute": 1},
        })
        budget = SharedAdmissionBudget.from_config(cfg)
        controller = AdmissionController(cfg, shared_budget=budget)
        logical = budget.begin_logical_request(
            "alice", "freeinference", "model")
        self.assertIsNotNone(logical)

        ticket = controller.request_admission(
            "alice", model="model", timeout=0, logical=logical)

        self.assertIsNotNone(ticket)
        self.assertTrue(controller.wait_for_admission(ticket, timeout=0))
        controller.release("alice", model="model", ticket=ticket)
        budget.complete_logical_request(logical)

    def test_queued_logical_timeout_reports_capacity_not_rpm(self):
        cfg = config(
            max_concurrent_global=1,
            client_quotas={"alice": {"max_requests_per_minute": 1}},
        )
        budget = SharedAdmissionBudget.from_config(cfg)
        controller = AdmissionController(cfg, shared_budget=budget)
        occupied = controller.acquire("occupant", model="held", timeout=0)
        self.assertIsNotNone(occupied)
        logical = budget.begin_logical_request(
            "alice", "freeinference", "model")
        self.assertIsNotNone(logical)
        diagnostic = {}

        queued = controller.request_admission(
            "alice", model="model", timeout=1, logical=logical,
            result_diagnostic=diagnostic)
        self.assertIsNotNone(queued)
        self.assertFalse(controller.wait_for_admission(
            queued, timeout=0, result_diagnostic=diagnostic))

        self.assertEqual(diagnostic["rejection_reason"], "admission_timeout")
        self.assertEqual(
            diagnostic["retry_admission_reason"], "admission_capacity")
        controller.release("occupant", model="held", ticket=occupied)
        budget.complete_logical_request(logical)

    def test_drain_rejects_queued_work_with_authoritative_diagnostics(self):
        cfg = config(max_concurrent_global=1, max_queue_size=2)
        budget = SharedAdmissionBudget.from_config(cfg)
        controller = AdmissionController(cfg, shared_budget=budget)
        occupied = controller.acquire("occupant", model="held", timeout=0)
        self.assertIsNotNone(occupied)
        diagnostic = {}
        queued = controller.request_admission(
            "queued-client", model="model", timeout=5,
            result_diagnostic=diagnostic)
        self.assertIsNotNone(queued)
        result = {}
        finished = threading.Event()

        def wait_for_ticket():
            result["admitted"] = controller.wait_for_admission(
                queued, timeout=5, result_diagnostic=result)
            finished.set()

        waiter = threading.Thread(target=wait_for_ticket)
        waiter.start()
        deadline = time.monotonic() + 1
        while controller.get_status()["queued"] != 1 and time.monotonic() < deadline:
            time.sleep(0.005)
        self.assertEqual(controller.get_status()["queued"], 1)

        controller.set_draining(True)
        self.assertTrue(finished.wait(1), "drain did not wake queued admission")
        waiter.join(1)
        self.assertFalse(waiter.is_alive())
        self.assertFalse(result["admitted"])
        self.assertEqual(result["rejection_reason"], "gateway_draining")
        self.assertEqual(
            result["retry_admission_reason"], "gateway_draining")
        self.assertEqual(controller.get_status()["queued"], 0)
        controller.release("occupant", model="held", ticket=occupied)
        self.assertEqual(
            budget.snapshot()["gateway_wide"]["active"], 0)
        controller.close()

    def test_shutdown_rejection_sets_request_specific_retry_reason(self):
        controller = AdmissionController(config())
        controller.close()
        diagnostic = {}
        self.assertIsNone(controller.request_admission(
            "client", result_diagnostic=diagnostic))
        self.assertEqual(diagnostic["rejection_reason"], "controller_shutdown")
        self.assertEqual(
            diagnostic["retry_admission_reason"], "controller_shutdown")

    def test_shared_policy_scopes_provider_caps_by_provider_not_route_alias(self):
        cfg = config(
            max_concurrent_global=8,
            upstreams={"production": "https://fi.invalid",
                       "staging": "https://stage.invalid"},
            environment_providers={
                "freeinference": "freeinference",
                "production": "openrouter",
                "staging": "openrouter",
            },
        )
        policy = shared_admission_policy_config(cfg)
        controllers = build_controllers_for_config(cfg)
        self.assertEqual(policy.provider_limits["openrouter"], 7)
        self.assertEqual(
            controllers["production"].shared_provider_id, "openrouter")
        self.assertEqual(
            controllers["staging"].shared_provider_id, "openrouter")

    def test_shared_policy_reserves_capacity_for_each_distinct_provider(self):
        cfg = config(
            max_concurrent_global=8,
            upstreams={"meta": "https://meta.invalid",
                       "hermes": "https://hermes.invalid"},
            environment_providers={
                "freeinference": "freeinference",
                "meta": "meta",
                "hermes": "anthropic",
            },
        )
        policy = shared_admission_policy_config(cfg)
        self.assertEqual(policy.provider_limits["freeinference"], 6)
        self.assertEqual(policy.provider_limits["meta"], 6)
        self.assertEqual(policy.provider_limits["anthropic"], 6)

    def test_freeinference_staging_gets_its_own_provider_capacity(self):
        cfg = config(
            max_concurrent_global=8,
            upstreams={"staging": "https://staging.freeinference.org"},
            environment_providers={
                "freeinference": "freeinference",
                "staging": "freeinference_staging",
            },
        )
        policy = shared_admission_policy_config(cfg)
        controllers = build_controllers_for_config(cfg)
        self.assertEqual(
            controllers["freeinference"].shared_provider_id, "freeinference")
        self.assertEqual(
            controllers["staging"].shared_provider_id,
            "freeinference_staging")
        self.assertEqual(policy.provider_limits["freeinference"], 7)
        self.assertEqual(policy.provider_limits["freeinference_staging"], 7)

    def test_saturated_provider_leaves_a_slot_for_another_provider(self):
        cfg = config(
            provider_id="meta",
            max_concurrent_global=4,
            max_concurrent_per_client=4,
            max_concurrent_per_model=4,
            upstreams={"hermes": "https://hermes.invalid"},
            environment_providers={"meta": "meta", "hermes": "anthropic"},
        )
        controllers = build_controllers_for_config(cfg)
        budget = SharedAdmissionBudget.from_config(
            shared_admission_policy_config(cfg))
        for controller in controllers.values():
            controller.shared_budget = budget
            budget.register_controller(controller)
        meta_tickets = [
            controllers["meta"].acquire(f"c{i}", model=f"m{i}")
            for i in range(3)
        ]
        self.assertTrue(all(meta_tickets))
        self.assertIsNone(
            controllers["meta"].acquire("c4", model="m4", timeout=0))
        # The fourth gateway slot remains usable by the independent provider.
        hermes_ticket = controllers["hermes"].acquire(
            "other", model="m", timeout=0)
        self.assertIsNotNone(hermes_ticket)
        controllers["hermes"].release("other", model="m", ticket=hermes_ticket)
        for i, ticket in enumerate(meta_tickets):
            controllers["meta"].release(f"c{i}", model=f"m{i}", ticket=ticket)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(budget.accounting_anomalies, 0)

    def test_scoped_max16_shared_budget_preserves_local_caps_and_global24(self):
        import os

        old_meta = os.environ.get("FI_GW_META_MAX_PER_CLIENT")
        old_hermes = os.environ.get("FI_GW_HERMES_MAX_PER_CLIENT")
        os.environ["FI_GW_META_MAX_PER_CLIENT"] = "16"
        os.environ["FI_GW_HERMES_MAX_PER_CLIENT"] = "4"
        try:
            cfg = config(
                max_concurrent_global=24,
                max_concurrent_per_client=4,
                upstreams={"meta": "https://meta.invalid", "hermes": "https://hermes.invalid"},
            )
            controllers = build_controllers_for_config(cfg)
            policy = shared_admission_policy_config(cfg)
            budget = SharedAdmissionBudget.from_config(policy)
            for controller in controllers.values():
                controller.shared_budget = budget
                budget.register_controller(controller)

            self.assertEqual(policy.max_concurrent_global, 24)
            self.assertEqual(policy.max_concurrent_per_client, 16)
            self.assertEqual(controllers["meta"].config.max_concurrent_per_client, 16)
            self.assertEqual(controllers["hermes"].config.max_concurrent_per_client, 4)

            # Hermes still enforces its own narrower local client cap even
            # though the shared cross-environment allowance is sixteen.
            hermes_tickets = [
                controllers["hermes"].acquire("same-client", model=f"h{i}")
                for i in range(4)
            ]
            self.assertTrue(all(hermes_tickets))
            self.assertIsNone(
                controllers["hermes"].acquire("same-client", model="h4", timeout=0)
            )
            for i, ticket in enumerate(hermes_tickets):
                controllers["hermes"].release(
                    "same-client", model=f"h{i}", ticket=ticket,
                )

            # The shared client allowance is global across routes: the
            # meta and Hermes calls consume the same 16-slot budget.
            tickets = []
            for i in range(12):
                tickets.append(controllers["meta"].acquire(
                    "same-client", model=f"m{i}"))
            for i in range(4):
                tickets.append(controllers["hermes"].acquire(
                    "same-client", model=f"x{i}"))
            self.assertTrue(all(tickets))
            self.assertEqual(budget.gateway_active, 16)
            self.assertEqual(budget.gateway_active, 16)
            self.assertIsNone(controllers["meta"].acquire(
                "same-client", model="m-denied", timeout=0))
            for i, ticket in enumerate(tickets[:12]):
                controllers["meta"].release(
                    "same-client", model=f"m{i}", ticket=ticket)
            for i, ticket in enumerate(tickets[12:16]):
                controllers["hermes"].release(
                    "same-client", model=f"x{i}", ticket=ticket)
            self.assertEqual(budget.gateway_active, 0)
            self.assertEqual(budget.accounting_anomalies, 0)
        finally:
            if old_meta is None:
                os.environ.pop("FI_GW_META_MAX_PER_CLIENT", None)
            else:
                os.environ["FI_GW_META_MAX_PER_CLIENT"] = old_meta
            if old_hermes is None:
                os.environ.pop("FI_GW_HERMES_MAX_PER_CLIENT", None)
            else:
                os.environ["FI_GW_HERMES_MAX_PER_CLIENT"] = old_hermes

    def test_reload_policy_view_keeps_live_reservations_and_changes_ceiling(self):
        import os

        previous = os.environ.get("FI_GW_META_MAX_PER_CLIENT")
        try:
            os.environ["FI_GW_META_MAX_PER_CLIENT"] = "4"
            cfg = config(
                max_concurrent_global=24,
                max_concurrent_per_client=4,
                upstreams={"meta": "https://meta.invalid"},
            )
            old_budget = SharedAdmissionBudget.from_config(
                shared_admission_policy_config(cfg))
            old_controller = build_controllers_for_config(cfg)["meta"]
            old_controller.shared_budget = old_budget
            old_budget.register_controller(old_controller)
            old_tickets = [
                old_controller.acquire("same-client", model=f"old{i}")
                for i in range(4)
            ]
            self.assertTrue(all(old_tickets))

            os.environ["FI_GW_META_MAX_PER_CLIENT"] = "16"
            new_policy = shared_admission_policy_config(cfg)
            new_budget = old_budget.with_policy(new_policy)
            new_controller = build_controllers_for_config(cfg)["meta"]
            new_controller.shared_budget = new_budget
            new_budget.register_controller(new_controller)

            self.assertIs(new_budget._lock, old_budget._lock)
            self.assertEqual(new_budget.gateway_active, 4)
            self.assertEqual(old_budget.config.max_concurrent_per_client, 4)
            self.assertEqual(new_budget.config.max_concurrent_per_client, 16)
            new_tickets = [
                new_controller.acquire("same-client", model=f"new{i}")
                for i in range(12)
            ]
            self.assertTrue(all(new_tickets))
            self.assertEqual(new_budget.gateway_active, 16)
            self.assertIsNone(new_controller.acquire(
                "same-client", model="new-over", timeout=0))
            for i, ticket in enumerate(old_tickets):
                old_controller.release("same-client", model=f"old{i}", ticket=ticket)
            for i, ticket in enumerate(new_tickets):
                new_controller.release("same-client", model=f"new{i}", ticket=ticket)
            self.assertEqual(new_budget.gateway_active, 0)
            self.assertEqual(new_budget.accounting_anomalies, 0)
        finally:
            if previous is None:
                os.environ.pop("FI_GW_META_MAX_PER_CLIENT", None)
            else:
                os.environ["FI_GW_META_MAX_PER_CLIENT"] = previous

    def test_release_discards_expired_ticket_without_reserving(self):
        now = [100.0]
        cfg = config(max_concurrent_global=1)
        budget = SharedAdmissionBudget.from_config(cfg, clock=lambda: now[0])
        owner = AdmissionController(cfg, shared_budget=budget, clock=lambda: now[0])
        waiter = AdmissionController(cfg, shared_budget=budget, clock=lambda: now[0])
        active = owner.acquire("owner", model="m")
        queued = waiter.request_admission("waiter", model="m", timeout=2)
        self.assertFalse(queued.is_set())
        self.assertEqual(waiter._client_queued["waiter"], 1)

        now[0] = 103.0
        owner.release("owner", model="m", ticket=active)

        self.assertFalse(queued.is_set())
        self.assertEqual(queued._admission_state, "timed_out")
        self.assertEqual(queued._rejection_reason, "admission_timeout")
        self.assertFalse(waiter._queue)
        self.assertNotIn("waiter", waiter._client_queued)
        self.assertEqual(waiter._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)
        diagnostic = {}
        self.assertFalse(waiter.wait_for_admission(
            queued, timeout=0, result_diagnostic=diagnostic,
        ))
        self.assertEqual(diagnostic["rejection_reason"], "admission_timeout")
        self.assertEqual(diagnostic["retry_admission_reason"], "admission_capacity")
        self.assertGreaterEqual(diagnostic["retry_after_seconds"], 1)
        self.assertLessEqual(diagnostic["retry_after_seconds"], 60)

    def test_cancelled_ticket_is_removed_before_shared_release_callback(self):
        cfg = config(max_concurrent_global=1)
        budget = SharedAdmissionBudget.from_config(cfg)
        owner = AdmissionController(cfg, shared_budget=budget)
        waiter = AdmissionController(cfg, shared_budget=budget)
        active = owner.acquire("owner", model="m")
        queued = waiter.request_admission("waiter", model="m", timeout=5)
        cancel = threading.Event()
        waiter_thread_result = []
        thread = threading.Thread(target=lambda: waiter_thread_result.append(
            waiter.wait_for_admission(
                queued, cancel_check=cancel.is_set,
            )
        ))
        thread.start()
        deadline = time.monotonic() + 1
        while getattr(queued, "_cancel_check", None) is None and time.monotonic() < deadline:
            time.sleep(0.001)
        self.assertIsNotNone(queued._cancel_check)

        cancel.set()
        owner.release("owner", model="m", ticket=active)
        thread.join(1)

        self.assertFalse(thread.is_alive())
        self.assertEqual(waiter_thread_result, [False])
        self.assertFalse(queued.is_set())
        self.assertEqual(queued._admission_state, "client_disconnected")
        self.assertFalse(waiter._queue)
        self.assertNotIn("waiter", waiter._client_queued)
        self.assertEqual(waiter._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(waiter._accounting_anomalies, 0)

    def test_controller_close_rejects_waiters_without_releasing_active_work(self):
        cfg = config(max_concurrent_global=1)
        budget = SharedAdmissionBudget.from_config(cfg)
        controller = AdmissionController(cfg, shared_budget=budget)
        active = controller.acquire("active", model="m", timeout=0)
        queued = controller.request_admission(
            "queued", model="m", timeout=5)
        self.assertIsNotNone(active)
        self.assertIsNotNone(queued)

        result = []
        waiter = threading.Thread(target=lambda: result.append(
            controller.wait_for_admission(queued, timeout=5)))
        waiter.start()
        deadline = time.monotonic() + 1
        while queued._admission_state != "queued" and time.monotonic() < deadline:
            time.sleep(0.001)
        self.assertEqual(queued._admission_state, "queued")

        controller.close()
        waiter.join(timeout=1)
        self.assertFalse(waiter.is_alive())
        self.assertEqual(result, [False])
        self.assertFalse(queued.is_set())
        self.assertEqual(queued._admission_state, "controller_shutdown")
        self.assertFalse(controller._queue)
        self.assertNotIn("queued", controller._client_queued)
        # Shutdown rejects queued work but does not revoke an in-flight ticket.
        self.assertEqual(controller._active_count, 1)
        self.assertEqual(budget.gateway_active, 1)

        controller.release("active", model="m", ticket=active)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(controller._accounting_anomalies, 0)

    def test_shared_release_gives_peer_controller_first_claim(self):
        cfg = config(max_concurrent_global=1)
        budget = SharedAdmissionBudget.from_config(cfg)
        releasing = AdmissionController(cfg, shared_budget=budget)
        peer = AdmissionController(cfg, shared_budget=budget)
        active = releasing.acquire("owner", model="m")
        own_waiter = releasing.request_admission("own", model="m", timeout=5)
        peer_waiter = peer.request_admission("peer", model="m", timeout=5)

        releasing.release("owner", model="m", ticket=active)

        self.assertTrue(peer_waiter.is_set())
        self.assertFalse(own_waiter.is_set())
        self.assertEqual(budget.gateway_active, 1)
        peer.release("peer", model="m", ticket=peer_waiter)
        self.assertTrue(own_waiter.is_set())
        releasing.release("own", model="m", ticket=own_waiter)
        self.assertEqual(budget.gateway_active, 0)

    def test_shared_release_rotation_gives_each_peer_a_turn_across_policy_views(self):
        cfg = config(max_concurrent_global=1)
        budget = SharedAdmissionBudget.from_config(cfg)
        reload_view = budget.with_policy(cfg)
        owner = AdmissionController(cfg, shared_budget=budget)
        peers = [
            AdmissionController(cfg, shared_budget=reload_view)
            for _ in range(3)
        ]
        for controller in (owner, *peers):
            budget.register_controller(controller)

        active = owner.acquire("owner", model="m")
        queued = [
            controller.request_admission(f"peer-{i}", model="m", timeout=10)
            for i, controller in enumerate(peers)
        ]
        for ticket in queued:
            self.assertFalse(ticket.is_set())

        served = []
        releaser = owner
        ticket_to_release = active
        for _ in range(3):
            releaser.release(
                "owner" if releaser is owner else f"peer-{peers.index(releaser)}",
                model="m", ticket=ticket_to_release,
            )
            ready = [
                i for i, ticket in enumerate(queued)
                if ticket.is_set() and i not in served
            ]
            self.assertEqual(len(ready), 1)
            index = ready[0]
            self.assertNotIn(index, served)
            served.append(index)
            releaser = peers[index]
            ticket_to_release = queued[index]

        releaser.release(
            f"peer-{peers.index(releaser)}", model="m", ticket=ticket_to_release,
        )
        self.assertEqual(set(served), {0, 1, 2})
        self.assertEqual(budget.gateway_active, 0)
        self.assertEqual(reload_view.gateway_active, 0)
        self.assertEqual(budget.accounting_anomalies, 0)

    def test_queue_full_has_bounded_retry_guidance_and_no_ticket_leak(self):
        cfg = config(max_concurrent_global=1, max_queue_size=1,
                     max_queued_per_client=1)
        controller = AdmissionController(cfg)
        active = controller.acquire("active", model="m")
        queued = controller.request_admission("queued", model="m", timeout=5)
        diagnostic = {}
        rejected = controller.request_admission(
            "third", model="m", timeout=5, result_diagnostic=diagnostic,
        )

        self.assertIsNone(rejected)
        self.assertEqual(diagnostic["retry_admission_reason"], "gateway_queue_full")
        self.assertGreaterEqual(diagnostic["retry_after_seconds"], 1)
        self.assertLessEqual(diagnostic["retry_after_seconds"], 60)
        self.assertEqual(controller._client_queued, {"queued": 1})
        controller.release("active", model="m", ticket=active)
        self.assertTrue(queued.is_set())
        controller.release("queued", model="m", ticket=queued)
        self.assertFalse(controller._client_queued)
        self.assertEqual(controller._active_count, 0)
        self.assertEqual(controller._accounting_anomalies, 0)


if __name__ == "__main__":
    unittest.main()
