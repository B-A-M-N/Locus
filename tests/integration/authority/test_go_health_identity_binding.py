"""D-1 regression: the final Go dispatch-health recheck must use the
PINNED executable identity, never the inbound route alias.

The Go admission path evaluates provider health twice:

* initial admission (``coordinator_credentials``) uses the resolved
  executable identity (``target_model`` / ``target_provider`` /
  ``target_account`` / ``target_endpoint`` / ``target_k``); and
* the final send boundary (``AdmissionHolder.go_dispatch_health_reason``)
  re-checks health just before dispatch.

The second check used to pass the holder's inbound ``route_model``
(the caller-facing alias). When the alias differs from the executable
model, the two checks can resolve DIFFERENT circuits: the final gate
may query the wrong circuit state, or reject a valid pinned target for
an identity mismatch.

Both checks must resolve the same physical target and the same health
state. The final check must build its identity from the immutable
``CapacityBinding`` already pinned on the admission holder.
"""

from __future__ import annotations

import unittest

from gateway.admission_controller import AdmissionController
from gateway.config import GatewayConfig
from gateway.runtime.capacity_authority import CapacityBinding
from gateway.runtime.coordinator_admission import AdmissionHolder


def _config():
    return GatewayConfig(
        log_enabled=False, adaptive_capacity_mode="shadow",
        max_concurrent_global=8, max_concurrent_per_model=8)


def _target_key(provider, account, model, endpoint,
                environment="staging"):
    from gateway.runtime.coordinator_attempt_execution import (
        make_target_dispatch_key,
    )
    return make_target_dispatch_key(
        provider=provider, account=account, environment=environment,
        model=model, endpoint=endpoint)


def _binding(model_id, provider_id="prov-a", account_id="acct-a",
             endpoint="/v1/chat/completions", target_id=None):
    """A pinned binding whose target key matches its own fields.

    Production builds the binding from the resolved executable
    identity, so ``target_id`` is the serialized target identity of
    (provider, account, environment, model, endpoint).
    """
    if target_id is None:
        target_id = _target_key(provider_id, account_id, model_id, endpoint)
    return CapacityBinding(
        provider_id=provider_id, account_id=account_id,
        environment="staging", model_id=model_id, target_id=target_id,
        endpoint=endpoint, credential_scope="cred-a", client_id="client-1",
        workload_class="foreground", runtime_generation=7)


class _Handler:
    """Minimal handler exposing only ``_ctl()``."""

    def __init__(self, ctl):
        self._controller = ctl

    def _ctl(self):
        return self._controller


def _holder(ctl, *, route_model, binding, mode="go"):
    handler = _Handler(ctl)
    holder = AdmissionHolder(handler, client="client-1",
                             route_model=route_model, priority=1,
                             capacity_mode=mode)
    holder.capacity_binding = binding
    return holder


class HealthIdentityBindingTest(unittest.TestCase):
    def setUp(self):
        self.now = [100.0]
        self.ctl = AdmissionController(_config(), clock=lambda: self.now[0])
        self.addCleanup(self.ctl.close)

    def test_final_gate_uses_bound_executable_model_not_alias(self):
        """The alias/executable divergence must not change the verdict."""
        exe = self.ctl._route("physical-model", provider="prov-a",
                              endpoint="/v1/chat/completions",
                              account="acct-a")
        exe.state = "OPEN"
        exe.next_probe_at = 500.0
        alias = self.ctl._route("user-alias", provider="prov-a",
                                endpoint="/v1/chat/completions",
                                account="acct-a")
        self.assertNotEqual(exe.circuit_id, alias.circuit_id)

        holder = _holder(self.ctl, route_model="user-alias",
                         binding=_binding("physical-model"))
        # The gate must consult the executable circuit and refuse.
        self.assertEqual(
            holder.go_dispatch_health_reason(),
            "provider_circuit_open")

    def test_final_gate_resolves_same_circuit_as_initial_admission(self):
        """Initial admission and the final recheck must agree."""
        holder = _holder(self.ctl, route_model="user-alias",
                         binding=_binding("physical-model"))
        final = holder.go_dispatch_health_reason()
        initial = self.ctl.provider_health_gate(
            "client-1", 1, "physical-model", provider="prov-a",
            account="acct-a", endpoint="/v1/chat/completions")
        self.assertEqual(final, initial)

    def test_final_gate_ignores_alias_circuit_state(self):
        """An OPEN inbound-alias circuit must not refuse a pinned target."""
        alias = self.ctl._route("user-alias", provider="prov-a",
                                endpoint="/v1/chat/completions",
                                account="acct-a")
        alias.state = "OPEN"
        alias.next_probe_at = 500.0

        holder = _holder(self.ctl, route_model="user-alias",
                         binding=_binding("physical-model"))
        self.assertEqual(holder.go_dispatch_health_reason(), "")

    def test_python_mode_holder_is_unchanged(self):
        """The gate is Go-mode only; Python mode returns ""."""
        holder = _holder(self.ctl, route_model="physical-model",
                         binding=None, mode="python")
        self.assertEqual(holder.go_dispatch_health_reason(), "")

    def test_missing_binding_fails_closed(self):
        """Go mode with no pinned binding cannot derive an identity."""
        holder = _holder(self.ctl, route_model="physical-model",
                         binding=None)
        self.assertEqual(holder.go_dispatch_health_reason(),
                         "provider_health_unavailable")


if __name__ == "__main__":
    unittest.main()
