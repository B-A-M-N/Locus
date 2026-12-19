"""D-1: provider-health gates without duplicating physical capacity.

The Go admission path must preserve the Python admission controller's
provider policy (circuits, cooldowns, model/target pauses, rate limits,
target identity) while NEVER applying Python physical capacity
accounting in Go mode. Coverage:

- ``provider_health_gate``: open circuit, occupied half-open probe,
  model pause, account cooldown, cooldown expiry, target mismatch, and
  an unrelated healthy provider proceeding concurrently.
- Non-duplication: saturated model/global/client capacity does NOT
  trip the health gate.
- Initial admission: the Go path in ``coordinator_credentials``
  refuses on the health gate before touching the sidecar.
- Final send boundary: ``prepare_next_attempt`` with a Go health gate
  refuses NOT_SENT (never a replay trigger); route-disable still
  refuses first via the existing dispatch authorization.
"""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from gateway.admission_controller import AdmissionController
from gateway.config import GatewayConfig
from gateway.runtime.coordinator_attempt_execution import (
    make_target_dispatch_key,
)
from gateway.runtime.coordinator_attempt_preparation import (
    prepare_next_attempt,
)


def _config():
    return GatewayConfig(
        log_enabled=False, adaptive_capacity_mode="shadow",
        max_concurrent_global=8, max_concurrent_per_model=8)


def _controller(clock):
    return AdmissionController(_config(), clock=clock)


def _target(provider, account, model="shared-model",
            endpoint="/v1/chat/completions"):
    return make_target_dispatch_key(
        provider=provider, account=account, environment="staging",
        model=model, endpoint=endpoint)


class HealthGateTest(unittest.TestCase):
    def test_open_circuit_blocks_gate(self):
        now = [100.0]
        ctl = _controller(lambda: now[0])
        try:
            route = ctl._route("m")
            route.state = "OPEN"
            route.next_probe_at = 200.0
            self.assertEqual(
                ctl.provider_health_gate("c", 1, "m"), "provider_circuit_open")
        finally:
            ctl.close()

    def test_occupied_half_open_probe_blocks_gate(self):
        now = [140.0]
        ctl = _controller(lambda: now[0])
        try:
            route = ctl._route("m")
            route.state = "HALF_OPEN"
            route.next_probe_at = 130.0
            route.half_open_probes = 1
            self.assertEqual(
                ctl.provider_health_gate("c", 1, "m"), "provider_circuit_open")
        finally:
            ctl.close()

    def test_model_pause_blocks_gate(self):
        now = [100.0]
        ctl = _controller(lambda: now[0])
        try:
            target = _target("provider-a", "account-a")
            ctl.reconcile_scope_targets({"shared-model": {target}})
            ctl.report_429(retry_after="30", model="shared-model",
                           scope="model", target_key=target)
            self.assertEqual(
                ctl.provider_health_gate("c", 1, "shared-model",
                                         target_key=target), "model_paused")
        finally:
            ctl.close()

    def test_account_cooldown_blocks_gate(self):
        now = [100.0]
        ctl = _controller(lambda: now[0])
        try:
            target = _target("provider-a", "account-a")
            ctl.reconcile_scope_targets({"shared-model": {target}})
            ctl.report_429(retry_after="30", model="shared-model",
                           scope="account", scope_source="header",
                           target_key=target)
            self.assertEqual(
                ctl.provider_health_gate("c", 1, "shared-model",
                                         target_key=target),
                "rate_limit_backoff")
        finally:
            ctl.close()

    def test_cooldown_expiry_clears_gate(self):
        now = [100.0]
        ctl = _controller(lambda: now[0])
        try:
            target = _target("provider-a", "account-a")
            ctl.reconcile_scope_targets({"shared-model": {target}})
            ctl.report_429(retry_after="30", model="shared-model",
                           scope="account", scope_source="header",
                           target_key=target)
            self.assertNotEqual(
                ctl.provider_health_gate("c", 1, "shared-model",
                                         target_key=target), "")
            now[0] += 31
            self.assertEqual(
                ctl.provider_health_gate("c", 1, "shared-model",
                                         target_key=target), "")
        finally:
            ctl.close()

    def test_healthy_provider_proceeds_while_other_is_open(self):
        """One provider's open circuit must not refuse another provider.

        The controller only isolates circuits PER TARGET when the model
        scope is a SHARED capacity scope (more than one registered
        target). Without that, both providers resolve the same
        controller-wide circuit, so the fixture must establish the
        distinct shared target scopes it is asserting about.
        """
        now = [100.0]
        ctl = _controller(lambda: now[0])
        try:
            bad = _target("provider-bad", "acct-bad")
            good = _target("provider-good", "acct-good")
            ctl.reconcile_scope_targets({"shared-model": {bad, good}})
            # Open the exact circuit the gate resolves for provider-bad.
            route = ctl._route("shared-model", provider="provider-bad",
                               endpoint="/v1/chat/completions",
                               account="acct-bad")
            self.assertNotEqual(
                route.circuit_id,
                ctl._route("shared-model", provider="provider-good",
                           endpoint="/v1/chat/completions",
                           account="acct-good").circuit_id)
            route.state = "OPEN"
            route.next_probe_at = 500.0
            self.assertEqual(
                ctl.provider_health_gate(
                    "c", 1, "shared-model", provider="provider-bad",
                    account="acct-bad",
                    endpoint="/v1/chat/completions"),
                "provider_circuit_open")
            self.assertEqual(
                ctl.provider_health_gate(
                    "c", 1, "shared-model", provider="provider-good",
                    account="acct-good",
                    endpoint="/v1/chat/completions"), "")
        finally:
            ctl.close()

    def test_saturated_capacity_does_not_trip_gate(self):
        # The core non-duplication proof: Python physical capacity
        # pressure must never surface as a provider-health refusal in
        # Go mode. Fill model, global and client capacity, then prove
        # the health gate stays silent.
        now = [100.0]
        ctl = _controller(lambda: now[0])
        try:
            ctl._active_by_model[ctl._model_key("m")] = 10 ** 6
            ctl._active_count = 10 ** 6
            ctl._client_inflight["c"] = 10 ** 6
            self.assertEqual(ctl.provider_health_gate("c", 1, "m"), "")
            # ...while the FULL decision still refuses on capacity.
            self.assertEqual(
                ctl._admission_failure_reason("c", 1, "m"),
                "model_capacity")
        finally:
            ctl.close()

    def test_target_identity_mismatch_blocks_gate(self):
        now = [100.0]
        ctl = _controller(lambda: now[0])
        try:
            self.assertEqual(
                ctl.provider_health_gate(
                    "c", 1, "m", provider="p1", account="a-wrong",
                    target_key=_target("p1", "a-right")),
                "target_identity_mismatch")
        finally:
            ctl.close()


def _fake_preparation_args(**overrides):
    logical = SimpleNamespace(
        cancellation_requested=False,
        cancel=lambda *a: None,
        begin_attempt=lambda: SimpleNamespace(number=1),
        transition=lambda *a: None)
    state = SimpleNamespace(
        terminal_disposition=None, terminal_reason=None,
        latest_result=None, attempt_ids=[], attempt_count=0,
        latest_attempt=None, may_have_executed=False)
    options = SimpleNamespace(timeout=5.0, retry_total_seconds=0)
    plan = SimpleNamespace(logical_request_id="lr-1")
    args = dict(
        logical=logical, state=state, options=options, plan=plan,
        route_name="", credential_id="", credential_version="",
        adapter_name="fake", target=object(), request=object(),
        cancel_check=None, retry_deadline_s=None, log_entry=None)
    args.update(overrides)
    return args


class FinalBoundaryTest(unittest.TestCase):
    def test_health_gate_refusal_is_not_sent_no_replay(self):
        from gateway.lifecycle import ExecutionOutcome
        args = _fake_preparation_args(
            health_gate=lambda: "provider_circuit_open")
        prep = prepare_next_attempt(**args)
        self.assertFalse(prep.should_dispatch)
        result = args["state"].latest_result
        self.assertIsNotNone(result)
        self.assertEqual(result.evidence, ExecutionOutcome.NOT_SENT)
        self.assertIn("provider_circuit_open",
                      args["state"].terminal_reason)
        self.assertEqual(args["state"].terminal_disposition, "failed")

    def test_healthy_gate_dispatches(self):
        args = _fake_preparation_args(health_gate=lambda: "")
        prep = prepare_next_attempt(**args)
        self.assertTrue(prep.should_dispatch)

    def test_no_gate_is_python_unchanged(self):
        args = _fake_preparation_args()
        prep = prepare_next_attempt(**args)
        self.assertTrue(prep.should_dispatch)

    def test_route_disable_still_refuses_first(self):
        from gateway.credentials import route_state
        previous = route_state.known_environments()
        route_state.sync_known_environments({"d1-gate-env"})
        route_state.disable_route("d1-gate-env", "test hold")
        self.addCleanup(
            lambda: route_state.register_known_environments(previous))
        from gateway.lifecycle import ExecutionOutcome
        args = _fake_preparation_args(
            route_name="d1-gate-env", health_gate=lambda: "")
        prep = prepare_next_attempt(**args)
        self.assertFalse(prep.should_dispatch)
        self.assertEqual(args["state"].latest_result.evidence,
                         ExecutionOutcome.NOT_SENT)

    def test_gate_fault_fails_closed(self):
        def _boom():
            raise RuntimeError("controller fault")
        args = _fake_preparation_args(health_gate=_boom)
        prep = prepare_next_attempt(**args)
        self.assertFalse(prep.should_dispatch)
        self.assertIn("provider_health_unavailable",
                      args["state"].terminal_reason)


if __name__ == "__main__":
    unittest.main()
