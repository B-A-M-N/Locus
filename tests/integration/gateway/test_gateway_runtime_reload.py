"""Wave 2 R8: generation consistency and reload transactions.

Covers: expected-generation preconditions (manager + runtime), invalid
reloads leaving the previous generation active, restart-required
rejection, dependent rebuilds (resolver/controllers/adapters) on reload,
and shared-budget inheritance across controller rebuilds.
"""

import unittest
from pathlib import Path
import sys
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from gateway.config import (
    ClientCredential,
    ConfigManager,
    ConfigValidationError,
    GatewayConfig,
    GenerationConflict,
)
from gateway.runtime.composition import (
    RESTART_REQUIRED_FIELDS,
    build_runtime,
    rebuild_runtime_bindings,
    restart_required_changes,
)


def _base_config(**overrides):
    kwargs = dict(
        port=18769,
        bind="127.0.0.1",
        upstream="https://freeinference.org",
        provider_id="freeinference",
        status_api_key="s3cret-status-key",
        client_credentials=(ClientCredential("ci", "secret-one"),),
    )
    kwargs.update(overrides)
    return GatewayConfig(**kwargs)


class ExpectedGenerationTests(unittest.TestCase):
    def test_install_without_expected_always_publishes(self):
        manager = ConfigManager(_base_config(), source="test")
        first = manager.generation
        manager.install(_base_config(), source="test")
        self.assertEqual(manager.generation, first + 1)

    def test_matching_expected_installs(self):
        manager = ConfigManager(_base_config(), source="test")
        current = manager.generation
        new_generation = manager.install(
            _base_config(), source="test", expected_generation=current)
        self.assertEqual(new_generation, current + 1)

    def test_stale_expected_raises_and_keeps_previous(self):
        manager = ConfigManager(_base_config(), source="test")
        before = manager.snapshot
        with self.assertRaises(GenerationConflict) as ctx:
            manager.install(
                _base_config(), source="test", expected_generation=before.generation + 99)
        self.assertEqual(ctx.exception.code, "generation_conflict")
        self.assertIs(manager.snapshot, before)
        self.assertEqual(manager.generation, before.generation)

    def test_invalid_candidate_with_expected_keeps_previous(self):
        manager = ConfigManager(_base_config(), source="test")
        before = manager.snapshot
        with self.assertRaises(ConfigValidationError):
            manager.install(
                _base_config(port=-1), source="test",
                expected_generation=before.generation)
        self.assertIs(manager.snapshot, before)


class RestartRequiredTests(unittest.TestCase):
    def test_no_changes_means_reloadable(self):
        config = _base_config()
        self.assertEqual(restart_required_changes(config, config), [])
        for field in ("bind", "port", "max_inbound_connections",
                      "request_header_timeout", "log_file",
                      "client_key_store_path", "production_environments"):
            self.assertIn(field, RESTART_REQUIRED_FIELDS)

    def test_socket_and_topology_fields_require_restart(self):
        old = _base_config()
        for field, value in (
            ("bind", "0.0.0.0"),
            ("port", 18770),
            ("max_inbound_connections", 64),
            ("request_header_timeout", 5.0),
            ("log_file", "/tmp/other.log"),
        ):
            with self.subTest(field=field):
                new = _base_config(**{field: value})
                self.assertEqual(restart_required_changes(old, new), [field])

    def test_policy_fields_stay_hot_reloadable(self):
        old = _base_config()
        new = _base_config(max_concurrent_global=4)
        self.assertEqual(restart_required_changes(old, new), [])


class RebuildBindingsTests(unittest.TestCase):
    def test_rebuild_constructs_all_bindings(self):
        config = _base_config()
        bindings = rebuild_runtime_bindings(config)
        self.assertIn("freeinference", bindings["environments"])
        self.assertIn("freeinference", bindings["controllers"])
        self.assertIsNotNone(bindings["principal_resolver"])
        # Failure to build anything publishes nothing: unknown global
        # adapter names fail the build instead of half-installing.
        import os

        os.environ["FI_GW_PROVIDER_ADAPTER"] = "definitely-not-a-provider-xyz"
        try:
            with self.assertRaises(Exception):
                rebuild_runtime_bindings(config)
        finally:
            os.environ.pop("FI_GW_PROVIDER_ADAPTER", None)

    def test_rebuild_inherits_shared_budget(self):
        import os

        os.environ["FI_GW_SHARED_ADMISSION"] = "1"
        try:
            config = _base_config()
            first = rebuild_runtime_bindings(config)
            budgets = {
                id(controller.shared_budget)
                for controller in first["controllers"].values()
            }
            self.assertEqual(len(budgets), 1)
            budget = next(iter(first["controllers"].values())).shared_budget
            previous = SimpleNamespace(
                controllers=first["controllers"],
                admission_controllers=first["controllers"],
            )
            second = rebuild_runtime_bindings(config, previous=previous)
            for controller in second["controllers"].values():
                view = controller.shared_budget
                # New policy VIEW, not the active object: preparation must
                # never mutate live state. The view shares the live
                # counters and enforces the same policy snapshot.
                self.assertIsNot(view, budget)
                self.assertEqual(
                    view.config.max_concurrent_global,
                    budget.config.max_concurrent_global)
            # Live counters are shared: a hold on the active budget is
            # visible through the rebuilt view (no reset on reload).
            ticket = budget.reserve("client-1", provider="p", model="m")
            self.assertIsNotNone(ticket)
            try:
                for controller in second["controllers"].values():
                    self.assertEqual(
                        controller.shared_budget._gateway_active, 1)
            finally:
                budget.release(ticket)
        finally:
            os.environ.pop("FI_GW_SHARED_ADMISSION", None)

    def test_rebuild_applies_permission_changes(self):
        new = _base_config(
            client_permissions={"ci": ("traffic",)},
        )
        bindings = rebuild_runtime_bindings(new, previous=None)
        # The resolver is constructed from the new policy snapshot.
        self.assertIsNotNone(bindings["principal_resolver"])


class RuntimeInstallGuardTests(unittest.TestCase):
    def test_runtime_install_honours_expected_generation(self):
        runtime = build_runtime(_base_config(), source="test")
        before = runtime.generation
        with self.assertRaises(GenerationConflict):
            runtime.install_generation(
                runtime.prepare_generation(_base_config(), source="test2"),
                expected=before.generation + 99,
            )
        self.assertIs(runtime.generation, before)

    def test_runtime_install_publishes_prepared(self):
        runtime = build_runtime(_base_config(), source="test")
        before = runtime.generation
        prepared = runtime.prepare_generation(_base_config(), source="test2")
        # prepare() numbers the candidate after the active generation...
        self.assertEqual(prepared.generation, before.generation + 1)
        installed = runtime.install_generation(
            prepared, expected=before.generation)
        # The published reference carries the authoritative install number
        # (from the manager transaction) with the prepared bindings; it is
        # a re-stamp, not necessarily the identical prepared object.
        self.assertEqual(installed.generation, before.generation + 1)
        # Frozen maps are re-wrapped on re-stamp: equal content, same
        # underlying components; non-map fields keep their identity.
        self.assertEqual(installed.controllers, prepared.controllers)
        self.assertEqual(installed.environments, prepared.environments)
        self.assertIs(installed.principal_resolver,
                      prepared.principal_resolver)
        self.assertIs(runtime.generation, installed)


class PinnedGenerationSurvivesReloadTests(unittest.TestCase):
    """An in-flight request keeps its generation across a reload.

    ``prepare_request`` shadows the active generation's bindings onto
    the handler instance; publishing a new generation afterwards must
    not retarget the already-pinned request, while a request prepared
    after the swap must observe the new generation.
    """

    def _generation(self, tag, manager):
        return SimpleNamespace(
            config=SimpleNamespace(provider_id="freeinference"),
            controllers={},
            credential_manager=SimpleNamespace(tag="mgr-%s" % tag),
            accounting_service=SimpleNamespace(tag="acct-%s" % tag),
            model_router=SimpleNamespace(tag="router-%s" % tag),
        )

    def test_pinned_bindings_survive_generation_swap(self):
        from gateway.runtime.coordinator import RequestCoordinator
        manager = object()
        handler = SimpleNamespace(config_manager=manager)
        runtime = SimpleNamespace(
            generation=self._generation("gen1", manager),
            manager=manager,
        )
        handler.runtime = runtime
        coord = RequestCoordinator(handler=handler)
        pinned_gen1 = coord.prepare_request()
        self.assertIs(pinned_gen1, runtime.generation)
        # Credential leasing reads the pinned generation directly. The
        # mutable handler mirror is no longer part of this production binding.
        self.assertFalse(hasattr(handler, "credential_manager"))
        # Reload publishes gen2 on the shared runtime...
        gen2 = self._generation("gen2", manager)
        runtime.generation = gen2
        # ...but the in-flight request still reads gen1's bindings.
        self.assertEqual(pinned_gen1.credential_manager.tag, "mgr-gen1")
        self.assertFalse(hasattr(handler, "credential_manager"))
        self.assertEqual(handler.accounting_service.tag, "acct-gen1")
        self.assertEqual(handler.model_router.tag, "router-gen1")
        # A request prepared after the swap pins gen2.
        handler2 = SimpleNamespace(
            config_manager=manager, runtime=runtime)
        coord2 = RequestCoordinator(handler=handler2)
        pinned_gen2 = coord2.prepare_request()
        self.assertIs(pinned_gen2, gen2)
        self.assertFalse(hasattr(handler2, "credential_manager"))
        self.assertEqual(pinned_gen2.credential_manager.tag, "mgr-gen2")
        self.assertEqual(handler2.accounting_service.tag, "acct-gen2")


if __name__ == "__main__":
    unittest.main()
