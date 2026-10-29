"""Wave 2 R3: atomic credential leasing and scoped release.

Covers: lease_for_target atomicity, binding contract (managed vs
passthrough vs managed-only failure), coordinator registration, and the
live-path leak fix (early returns after validation/admission must not
hold in-flight references; successful requests release exactly once).
"""

import json
import threading
import unittest
import urllib.request
from http.server import HTTPServer
from pathlib import Path
from types import SimpleNamespace
import sys

sys.path.insert(0, str(Path(__file__).parent))

import fi_gateway
from fi_gateway import GatewayConfig, GatewayHandler
from gateway.credentials.manager import CredentialManager
from gateway.credentials.resolution import (
    CredentialBinding,
    ManagedCredentialUnavailable,
    resolve_credential_binding,
)
from gateway.runtime.context import RequestResources
from gateway.runtime.coordinator import RequestCoordinator


SECRET_A = "managed-secret-alpha-001"
SECRET_B = "managed-secret-beta-002"


class LeaseForTargetTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()

    def test_lease_returns_record_and_secret_atomically(self):
        record = self.manager.register("openai", "main", SECRET_A, actor="op")
        lease = self.manager.lease_for_target("openai", "main")
        self.assertIsNotNone(lease)
        self.assertEqual(lease.record, record)
        self.assertEqual(lease.secret().reveal(), SECRET_A)
        self.assertEqual(
            self.manager.inflight_count(record.credential_id, record.version), 1)
        lease.release()
        self.assertEqual(
            self.manager.inflight_count(record.credential_id, record.version), 0)

    def test_lease_none_when_no_assignable_version(self):
        self.assertIsNone(self.manager.lease_for_target("openai", "main"))
        self.manager.register("openai", "main", SECRET_A, actor="op")
        self.manager.revoke(
            self.manager.select("openai", "main").credential_id, actor="op")
        self.assertIsNone(self.manager.lease_for_target("openai", "main"))

    def test_lease_selects_newest_after_rotation(self):
        self.manager.register("openai", "main", SECRET_A, actor="op")
        self.manager.rotate("openai", "main", SECRET_B, actor="op")
        lease = self.manager.lease_for_target("openai", "main")
        self.assertIsNotNone(lease)
        self.assertEqual(lease.record.version, 2)
        self.assertEqual(lease.secret().reveal(), SECRET_B)
        lease.release()
        self.assertEqual(self.manager.inflight_count(
            lease.record.credential_id, 2), 0)

    def test_release_is_idempotent_and_context_managed(self):
        self.manager.register("openai", "main", SECRET_A, actor="op")
        lease = self.manager.lease_for_target("openai", "main")
        key = (lease.record.credential_id, lease.record.version)
        with lease:
            self.assertEqual(self.manager.inflight_count(*key), 1)
        self.assertEqual(self.manager.inflight_count(*key), 0)
        lease.release()  # second close releases nothing
        self.assertEqual(self.manager.inflight_count(*key), 0)

    def test_concurrent_leases_stay_balanced(self):
        self.manager.register("openai", "main", SECRET_A, actor="op")
        errors = []

        def worker():
            try:
                for _ in range(25):
                    lease = self.manager.lease_for_target("openai", "main")
                    if lease is not None:
                        assert lease.secret().reveal() == SECRET_A
                        lease.release()
            except Exception as exc:  # pragma: no cover - must not happen
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        record = self.manager.select("openai", "main")
        self.assertEqual(
            self.manager.inflight_count(record.credential_id, record.version), 0)


class CredentialBindingTests(unittest.TestCase):
    def setUp(self):
        self.manager = CredentialManager()

    def test_managed_binding_carries_live_lease(self):
        self.manager.register("openai", "main", SECRET_A, actor="op")
        binding = resolve_credential_binding(
            self.manager, "openai", "main", "production", "production")
        self.assertIsInstance(binding, CredentialBinding)
        self.assertEqual(binding.mode, "managed")
        self.assertIsNotNone(binding.lease)
        self.assertEqual(binding.secret, SECRET_A)
        binding.lease.release()

    def test_empty_manager_falls_back_to_passthrough(self):
        binding = resolve_credential_binding(
            self.manager, "openai", "main", "production", "production")
        self.assertEqual(binding.mode, "passthrough")
        self.assertIsNone(binding.lease)

    def test_managed_only_fails_closed(self):
        with self.assertRaises(ManagedCredentialUnavailable) as ctx:
            resolve_credential_binding(
                self.manager, "openai", "main", "production", "production",
                allow_passthrough=False)
        self.assertEqual(ctx.exception.code, "credential_unavailable")
        with self.assertRaises(ManagedCredentialUnavailable):
            resolve_credential_binding(
                None, "openai", "main", "production", "production",
                allow_passthrough=False)

    def test_no_manager_uses_environment_path(self):
        binding = resolve_credential_binding(
            None, "openai", "main", "production", "production")
        self.assertEqual(binding.mode, "passthrough")
        self.assertIsNone(binding.lease)


class CoordinatorAcquireTests(unittest.TestCase):
    def test_acquire_registers_lease_with_resources(self):
        manager = CredentialManager()
        manager.register("openai", "main", SECRET_A, actor="op")
        generation = SimpleNamespace(
            credential_manager=manager,
            config=SimpleNamespace(provider_id="production"),
        )
        plan = SimpleNamespace(
            generation=generation,
            route=SimpleNamespace(environment="main"),
            route_provider="openai",
            target_provider="",
        )
        handler = SimpleNamespace()
        coordinator = RequestCoordinator(handler)
        resources = RequestResources()
        with resources:
            binding = coordinator.acquire_credential(plan, resources)
            self.assertEqual(binding.mode, "managed")
            record = binding.lease.record
            self.assertEqual(
                manager.inflight_count(record.credential_id, record.version), 1)
        self.assertEqual(
            manager.inflight_count(record.credential_id, record.version), 0)

    def test_acquire_prefers_executable_target_over_route(self):
        # Same environment, two provider accounts: the bound executable
        # target -- not the inbound route -- selects the credential.
        manager = CredentialManager()
        manager.register("openai", "main", SECRET_A, actor="op")
        manager.register("openai", "other", SECRET_B, actor="op")
        generation = SimpleNamespace(
            credential_manager=manager,
            config=SimpleNamespace(provider_id="production"),
        )
        plan = SimpleNamespace(
            generation=generation,
            route=SimpleNamespace(environment="main"),
            route_provider="openai",
            target_provider="",
            target=SimpleNamespace(provider="openai", account="other"),
        )
        coordinator = RequestCoordinator(SimpleNamespace())
        resources = RequestResources()
        with resources:
            binding = coordinator.acquire_credential(plan, resources)
            self.assertEqual(binding.mode, "managed")
            self.assertEqual(binding.secret, SECRET_B)
            self.assertEqual(binding.lease.record.account, "other")
        self.assertEqual(manager.inflight_count(
            binding.lease.record.credential_id,
            binding.lease.record.version), 0)

    def test_acquire_managed_absent_fails_closed(self):
        # Manager configured but nothing assignable for the target: typed
        # local failure, no lease, zero upstream calls possible.
        manager = CredentialManager()
        generation = SimpleNamespace(
            credential_manager=manager,
            config=SimpleNamespace(provider_id="production"),
        )
        plan = SimpleNamespace(
            generation=generation,
            route=SimpleNamespace(environment="main"),
            route_provider="openai",
            target_provider="",
            target=SimpleNamespace(provider="openai", account="main"),
        )
        coordinator = RequestCoordinator(SimpleNamespace())
        with self.assertRaises(ManagedCredentialUnavailable):
            with RequestResources() as resources:
                coordinator.acquire_credential(plan, resources)

    def test_acquire_without_manager_keeps_passthrough(self):
        generation = SimpleNamespace(
            credential_manager=None,
            config=SimpleNamespace(provider_id="production"),
        )
        plan = SimpleNamespace(
            generation=generation,
            route=SimpleNamespace(environment="main"),
            route_provider="openai",
            target_provider="",
        )
        coordinator = RequestCoordinator(SimpleNamespace())
        with RequestResources() as resources:
            binding = coordinator.acquire_credential(plan, resources)
            self.assertEqual(binding.mode, "passthrough")
            self.assertIsNone(binding.lease)


class LivePathLeaseTests(unittest.TestCase):
    """Early returns must not leak; settled requests release exactly once."""

    @classmethod
    def setUpClass(cls):
        from test_fi_gateway_integration import MockUpstreamHandler

        cls.upstream = HTTPServer(("127.0.0.1", 0), MockUpstreamHandler)
        cls.upstream_port = cls.upstream.server_address[1]
        thread = threading.Thread(target=cls.upstream.serve_forever)
        thread.daemon = True
        thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.upstream.shutdown()

    def setUp(self):
        from test_fi_gateway_integration import MockUpstreamHandler

        MockUpstreamHandler.status_code = 200
        MockUpstreamHandler.request_count = 0
        self.saved = {
            name: getattr(GatewayHandler, name, None)
            for name in (
                "config", "admission_controller", "admission_controllers",
                "environments", "credential_manager", "model_router",
                "provider_adapter", "environment_adapters",
                "principal_resolver", "operational_views", "health_service",
                "config_manager", "log_file_handle", "runtime",
            )
        }
        self.manager = CredentialManager()
        self.record = self.manager.register(
            "freeinference", "freeinference", SECRET_A, actor="op")
        config = GatewayConfig(
            upstream=f"http://127.0.0.1:{self.upstream_port}",
            log_enabled=False,
        )
        from fi_gateway import AdmissionController, build_controllers
        from gateway.config import resolve_environments

        controllers = build_controllers(config)
        GatewayHandler.config = config
        GatewayHandler.admission_controller = controllers.get("freeinference")
        GatewayHandler.admission_controllers = controllers
        GatewayHandler.environments = resolve_environments(config)
        GatewayHandler.credential_manager = self.manager
        GatewayHandler.model_router = None
        GatewayHandler.provider_adapter = None
        GatewayHandler.environment_adapters = None
        GatewayHandler.operational_views = None
        GatewayHandler.health_service = None
        GatewayHandler.config_manager = None
        GatewayHandler.log_file_handle = None
        GatewayHandler.runtime = None
        from gateway.security import PrincipalResolver

        GatewayHandler.principal_resolver = PrincipalResolver()
        server = HTTPServer(("127.0.0.1", 0), GatewayHandler)
        self.server = server
        self.port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()

    def tearDown(self):
        self.server.shutdown()
        for controller in GatewayHandler.admission_controllers.values():
            try:
                controller.close()
            except Exception:
                pass
        for name, value in self.saved.items():
            try:
                setattr(GatewayHandler, name, value)
            except Exception:
                pass

    def _post(self, body: bytes):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/v1/chat/completions",
            data=body, method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def _inflight_total(self):
        return sum(
            self.manager.inflight_count(
                record.credential_id, record.version)
            for records in self.manager._records.values()
            for record in records.values()
        )

    def test_tolerated_body_still_settles_with_no_lease_held(self):
        # A garbage body is tolerated end-to-end (empty model id); the
        # request runs the full path and must still release exactly once.
        status, _ = self._post(b"not json{{{")
        self.assertEqual(status, 200)
        self.assertEqual(self._inflight_total(), 0)

    def test_router_denial_holds_no_lease_and_no_upstream_call(self):
        # Model routing failure returns before admission (and therefore
        # before acquisition). The old pre-validation acquire() leaked here.
        from test_fi_gateway_integration import MockUpstreamHandler
        from gateway.router import NotPermittedError

        class DenyRouter:
            def resolve(self, *args, **kwargs):
                raise NotPermittedError("model not permitted for principal")

        GatewayHandler.model_router = DenyRouter()
        try:
            body = json.dumps({
                "model": "test-model",
                "messages": [{"role": "user", "content": "ping"}],
            }).encode()
            status, _ = self._post(body)
            self.assertEqual(status, 404)
        finally:
            GatewayHandler.model_router = None
        self.assertEqual(self._inflight_total(), 0)
        self.assertEqual(MockUpstreamHandler.request_count, 0)

    def test_successful_request_releases_exactly_once(self):
        body = json.dumps({
            "model": "test-model",
            "messages": [{"role": "user", "content": "ping"}],
        }).encode()
        status, _ = self._post(body)
        self.assertEqual(status, 200)
        self.assertEqual(self._inflight_total(), 0)


if __name__ == "__main__":
    unittest.main()


class CoordinatorAcquireFaultTests(unittest.TestCase):
    def _managed(self):
        manager = CredentialManager()
        manager.register("openai", "main", SECRET_A, actor="op")
        generation = SimpleNamespace(
            credential_manager=manager,
            config=SimpleNamespace(provider_id="production"),
        )
        plan = SimpleNamespace(
            generation=generation,
            route=SimpleNamespace(environment="main"),
            route_provider="openai",
            target_provider="",
        )
        return manager, plan, RequestCoordinator(SimpleNamespace())

    def test_closed_scope_releases_lease_without_leak(self):
        from gateway.runtime.context import RequestResources
        manager, plan, coordinator = self._managed()
        record = manager.select("openai", "main")
        resources = RequestResources()
        resources.close()
        with self.assertRaises(RuntimeError):
            coordinator.acquire_credential(plan, resources)
        self.assertEqual(
            manager.inflight_count(record.credential_id, record.version), 0)

    def test_store_failure_during_lease_leaves_zero_inflight(self):
        from gateway.credentials.store import MemoryCredentialStore
        from gateway.runtime.context import RequestResources
        manager, plan, coordinator = self._managed()

        real_get = MemoryCredentialStore.get_secret
        def _boom(self, ref):
            raise RuntimeError("store unavailable")
        MemoryCredentialStore.get_secret = _boom
        try:
            with self.assertRaises(RuntimeError):
                with RequestResources() as resources:
                    coordinator.acquire_credential(plan, resources)
        finally:
            MemoryCredentialStore.get_secret = real_get
        record = manager.select("openai", "main")
        self.assertEqual(
            manager.inflight_count(record.credential_id, record.version), 0)
