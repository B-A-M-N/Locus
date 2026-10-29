"""Wave 1: runtime context — pinning, plans, scoped resource cleanup."""

import fi_gateway
from gateway.config import GatewayConfig
from gateway.runtime.context import (
    RequestPlan,
    RequestResources,
    RuntimeGeneration,
    new_logical_request_id,
)
from gateway.runtime.coordinator import RequestCoordinator


def _minimal_config(**overrides):
    from gateway.config import ClientCredential

    kwargs = dict(
        upstream="http://127.0.0.1:9",
        provider_id="test",
        status_api_key="s",
        client_credentials=(ClientCredential("ci", "secret-one"),),
    )
    kwargs.update(overrides)
    return GatewayConfig(**kwargs)


def test_generations_are_immutable_snapshots():
    config = _minimal_config()
    gen = RuntimeGeneration(generation=1, config=config)
    try:
        gen.generation = 2  # type: ignore[misc]
    except Exception:
        pass
    else:
        raise AssertionError("RuntimeGeneration must be frozen")
    assert gen.generation == 1


def test_logical_request_ids_are_unique():
    assert new_logical_request_id() != new_logical_request_id()


def test_resources_release_lease_exactly_once():
    released = []

    class FakeLease:
        def __init__(self):
            self.count = 0

        def release(self):
            self.count += 1
            released.append(1)

    resources = RequestResources()
    lease = FakeLease()
    with resources:
        resources.register_lease(lease)
    assert lease.count == 1
    # Idempotent scope exit: closing again must not double-release.
    resources.close()
    assert lease.count == 1


def test_coordinator_prepare_pins_generation_without_runtime():
    handler = fi_gateway.GatewayHandler.__new__(fi_gateway.GatewayHandler)
    handler.config = _minimal_config()
    handler.environments = {"primary": "http://127.0.0.1:9"}
    handler.admission_controllers = {}
    handler.config_manager = None
    handler.runtime = None
    handler.credential_manager = None
    handler.model_router = None
    handler.provider_adapter = None
    handler.environment_adapters = None
    handler.operational_views = None
    handler.health_service = None
    coord = RequestCoordinator(handler)
    gen = coord.prepare_request()
    # Pinned snapshot: equal in value, but never the live mutable object.
    assert gen.config == handler.config
    assert gen.config is not handler.config
    assert gen.source == "legacy-handler"


def test_control_body_bounds():
    from gateway.runtime.http import (
        CONTROL_BODY_MAX_BYTES,
        ControlBodyError,
        read_control_body,
    )

    class FakeRFile:
        def read(self, n):
            return b"x" * n

    class FakeHandler:
        headers = {"Content-Length": "-3"}
        rfile = FakeRFile()
        connection = None
        config = None

    try:
        read_control_body(FakeHandler())
    except ControlBodyError as exc:
        assert exc.status == 400
    else:
        raise AssertionError("negative length must be rejected")

    class BigHandler(FakeHandler):
        headers = {"Content-Length": str(CONTROL_BODY_MAX_BYTES + 1)}

    try:
        read_control_body(BigHandler())
    except ControlBodyError as exc:
        assert exc.status == 413
    else:
        raise AssertionError("oversize control body must be rejected")


def test_resources_reject_registration_after_close():
    from gateway.runtime.context import RequestResources

    with RequestResources() as resources:
        pass
    import pytest

    with pytest.raises(RuntimeError):
        resources.register_lease(_FakeLease())
    with pytest.raises(RuntimeError):
        resources.register_reservation(_FakeHold())
    assert resources.release_errors == []


def test_lease_release_failure_is_recorded_not_swallowed():
    from gateway.runtime.context import RequestResources

    class _BadLease:
        released = False

        def release(self):
            type(self).released = True
            raise OSError("revocation endpoint down")

    with RequestResources() as resources:
        resources.register_lease(_BadLease())
    assert _BadLease.released
    # One unconfirmed release, identified by kind -- never silent.
    assert len(resources.release_errors) == 1
    kind, detail = resources.release_errors[0]
    assert kind == "credential-lease"
    assert "OSError" in detail


class _FakeLease:
    released = False

    def release(self):
        type(self).released = True


class _FakeHold:
    def __init__(self):
        self.released = False

    def release(self):
        self.released = True

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()
        return False
