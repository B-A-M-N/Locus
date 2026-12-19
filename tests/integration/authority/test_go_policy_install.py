"""C-2: Go policy publication as a required runtime-generation effect.

Install ordering under test: validate generation, prepare Go policy,
dispatch barrier raised, CAS activate, readback + verify, publish ready
generation. The Python runtime generation, Go policy revision, and Go
authority epoch remain three distinct identifiers in the receipt. Any
failure keeps the dispatch barrier raised (or refuses startup).
"""

import os

import pytest

from gateway.config import GatewayConfig
from gateway.runtime import composition as comp
from gateway.runtime import composition_go as comp_go
from gateway.runtime.composition import (
    RuntimePublicationError,
    build_runtime,
)

# The client seams are owned by ``composition_go``: the publication
# path resolves them in that module's scope. They are replaced HERE,
# on the owner, so the double actually reaches the call site.

MODE_ENV = "LOCUS_CAPACITY_MODE"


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


class _FakeGoClient:
    """Sidecar double: scripted publish receipt + health readback."""

    def __init__(self, receipt=None, health=None, error=None):
        self.snapshots = []
        self._receipt = dict(receipt or {
            "policy_revision": 7, "fingerprint": "fp-seven",
            "dropped": 0})
        self._health = dict(health if health is not None else {
            "policy_revision": 7, "policy_fingerprint": "fp-seven",
            "authority_epoch": 3})
        self._error = error

    def publish_snapshot_policy(self, snapshot):
        self.snapshots.append(snapshot)
        if self._error is not None:
            raise self._error
        return dict(self._receipt)

    def snapshot(self):
        from types import SimpleNamespace
        return SimpleNamespace(detail=dict(self._health))


def _go_env(monkeypatch):
    monkeypatch.setenv(MODE_ENV, "go")
    monkeypatch.setenv("LOCUS_OPERATOR_IDENTITY_MODE", "single_identity")


def _python_env(monkeypatch):
    monkeypatch.delenv(MODE_ENV, raising=False)


def _install_second(runtime, monkeypatch, **overrides):
    base = runtime.generation.generation
    prepared = runtime.prepare_generation(
        _minimal_config(**overrides), source="test-c2")
    return runtime.install_generation(prepared, expected=base)


def test_go_install_publishes_snapshot_and_records_receipt(monkeypatch):
    from unittest.mock import patch
    _go_env(monkeypatch)
    fake = _FakeGoClient()
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        runtime = build_runtime(
            _minimal_config(max_concurrent_global=8), source="test")
        installed = _install_second(
            runtime, monkeypatch, max_concurrent_global=4)
    assert len(fake.snapshots) == 2  # startup + reload installs
    fake.snapshots.pop(0)
    assert len(fake.snapshots) == 1
    # The published snapshot derives from the INSTALLED config.
    assert fake.snapshots[0]["gateway_capacity"] == 4
    assert fake.snapshots[0]["default_client_cap"] == 64
    assert fake.snapshots[0]["default_model_cap"] == 32
    assert fake.snapshots[0]["default_credential_cap"] == 64
    assert fake.snapshots[0]["provider_caps"] == {}
    # Three distinct identifiers, no conflation.
    receipt = runtime._go_policy_receipt
    assert receipt == {"runtime_generation": installed.generation,
                       "policy_revision": 7, "fingerprint": "fp-seven",
                       "dropped": 0, "authority_epoch": 3}
    assert runtime._publication_failure == ()


def _python_built_runtime():
    return build_runtime(_minimal_config(max_concurrent_global=8),
                         source="test")


def test_go_install_prepare_rejection_blocks_dispatch(monkeypatch):
    from unittest.mock import patch

    from gateway.runtime.capacity_authority import CapacityAuthorityError
    runtime = _python_built_runtime()
    assert runtime._go_policy_receipt is None
    _go_env(monkeypatch)
    fake = _FakeGoClient(error=CapacityAuthorityError(
        "policy_rejected", "snapshot invalid"))
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        with pytest.raises(RuntimePublicationError):
            _install_second(runtime, monkeypatch, max_concurrent_global=4)
    assert "go_policy_publication" in runtime._publication_failure
    assert runtime._go_policy_receipt is None


def test_go_install_sidecar_down_blocks_dispatch(monkeypatch):
    from unittest.mock import patch

    from gateway.runtime.capacity_authority import CapacityAuthorityError
    runtime = _python_built_runtime()
    _go_env(monkeypatch)

    def _down():
        raise CapacityAuthorityError("socket_down", "no sidecar")

    with patch.object(comp_go, "_serving_go_client", side_effect=_down), \
         patch.object(comp_go, "_operator_go_client", side_effect=_down):
        with pytest.raises(RuntimePublicationError):
            _install_second(runtime, monkeypatch, max_concurrent_global=4)
    assert "go_policy_publication" in runtime._publication_failure
    assert runtime._go_policy_receipt is None


def test_go_install_readback_mismatch_blocks_dispatch(monkeypatch):
    from unittest.mock import patch
    runtime = _python_built_runtime()
    _go_env(monkeypatch)
    # Activation reports r7, but the sidecar still serves r5.
    fake = _FakeGoClient(health={"policy_revision": 5,
                                 "policy_fingerprint": "fp-old",
                                 "authority_epoch": 3})
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        with pytest.raises(RuntimePublicationError):
            _install_second(runtime, monkeypatch, max_concurrent_global=4)
    assert "go_policy_publication" in runtime._publication_failure
    assert runtime._go_policy_receipt is None


def test_python_install_never_touches_sidecar(monkeypatch):
    from unittest.mock import patch
    _python_env(monkeypatch)

    def _exploding():
        raise AssertionError("sidecar must not be resolved in python mode")

    runtime = build_runtime(_minimal_config(max_concurrent_global=8),
                            source="test")
    with patch.object(comp_go, "_serving_go_client", side_effect=_exploding), \
         patch.object(comp_go, "_operator_go_client", side_effect=_exploding):
        installed = _install_second(
            runtime, monkeypatch, max_concurrent_global=4)
    assert installed.generation > 1
    assert runtime._publication_failure == ()
    assert runtime._go_policy_receipt is None


def test_go_install_publishes_background_ceiling(monkeypatch):
    from unittest.mock import patch

    runtime = _python_built_runtime()
    _go_env(monkeypatch)
    fake = _FakeGoClient()
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        _install_second(runtime, monkeypatch, max_concurrent_global=4,
                        max_concurrent_background=2)
    assert fake.snapshots[-1]["max_concurrent_background"] == 2


def test_python_install_allows_background_ceiling(monkeypatch):
    from unittest.mock import patch
    _python_env(monkeypatch)
    runtime = build_runtime(_minimal_config(max_concurrent_global=8),
                            source="test")
    with patch.object(comp_go, "_serving_go_client") as factory:
        installed = _install_second(runtime, monkeypatch,
                                    max_concurrent_global=4,
                                    max_concurrent_background=2)
    factory.assert_not_called()
    assert installed.generation > 1
    assert runtime._publication_failure == ()


def test_go_startup_publishes_before_serving(monkeypatch):
    from unittest.mock import patch
    _go_env(monkeypatch)
    fake = _FakeGoClient()
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        runtime = build_runtime(_minimal_config(), source="test")
    assert len(fake.snapshots) == 1
    assert runtime._go_policy_receipt["runtime_generation"] == (
        runtime.generation.generation)
    assert runtime._go_policy_receipt["policy_revision"] == 7


def test_go_startup_refuses_without_policy(monkeypatch):
    from unittest.mock import patch

    from gateway.runtime.capacity_authority import CapacityAuthorityError
    _go_env(monkeypatch)
    fake = _FakeGoClient(error=CapacityAuthorityError(
        "socket_down", "no sidecar"))
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        with pytest.raises(RuntimePublicationError) as raised:
            build_runtime(_minimal_config(), source="test")
    assert raised.value.effects == ("go_policy_publication",)
    assert raised.value.outcomes[0].effect == "go_policy_publication"
    assert raised.value.outcomes[0].status == "failed"
    assert raised.value.outcomes[0].failure_code == "effect_error"


def test_publish_helper_includes_background_ceiling_directly(monkeypatch):
    from unittest.mock import patch
    _go_env(monkeypatch)
    fake = _FakeGoClient()
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        comp.publish_go_policy_for_generation(
            _minimal_config(max_concurrent_background=1), 1,
            client=fake, operator_client=fake)
    assert fake.snapshots[-1]["max_concurrent_background"] == 1


def test_receipt_names_three_distinct_identifiers(monkeypatch):
    from unittest.mock import patch
    _go_env(monkeypatch)
    fake = _FakeGoClient(
        receipt={"policy_revision": 11, "fingerprint": "fp-eleven",
                 "dropped": 2},
        health={"policy_revision": 11, "policy_fingerprint": "fp-eleven",
                "authority_epoch": 9})
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        receipt = comp.publish_go_policy_for_generation(
            _minimal_config(), 41)
    assert receipt["runtime_generation"] == 41
    assert receipt["policy_revision"] == 11
    assert receipt["authority_epoch"] == 9
    assert receipt["runtime_generation"] != receipt["policy_revision"]


def test_install_layers_active_overrides_and_prunes_expired(monkeypatch):
    import time as _time
    from unittest.mock import patch
    _go_env(monkeypatch)
    fake = _FakeGoClient()
    with patch.object(comp_go, "_serving_go_client", return_value=fake), \
         patch.object(comp_go, "_operator_go_client", return_value=fake):
        runtime = build_runtime(
            _minimal_config(max_concurrent_global=8), source="test")
        now = _time.time()
        runtime._go_target_overrides = {
            "openai:a:staging:m:v1": {
                "limit": 2, "expires_at": now + 600,
                "target_key": "openai:a:staging:m:v1",
                "model": "m", "reason": "probe"},
            "openai:a:staging:m:v2": {
                "limit": 1, "expires_at": now - 5,
                "target_key": "openai:a:staging:m:v2",
                "model": "m", "reason": "stale"},
        }
        _install_second(runtime, monkeypatch, max_concurrent_global=4)
    assert len(fake.snapshots) == 2  # startup + reload installs
    assert fake.snapshots[1]["target_caps"] == {
        "openai:a:staging:m:v1": 2}
    # The expired entry was pruned from the record, not carried.
    assert set(runtime._go_target_overrides) == {"openai:a:staging:m:v1"}
