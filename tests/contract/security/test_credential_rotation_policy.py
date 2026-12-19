"""Provider/account lifecycle policy remains explicit and fail closed."""

from types import SimpleNamespace

import pytest

from gateway.credentials.rotation_policy import RotationPolicy, rotation_policy_for


def test_policy_resolves_exact_account_then_provider_then_default():
    config = SimpleNamespace(credential_rotation_policies={
        "default": {"max_age_seconds": 900},
        "openrouter/*": {"max_age_seconds": 600},
        "openrouter/team": {"max_age_seconds": 300},
    })

    assert rotation_policy_for(config, "openrouter", "team").max_age_seconds == 300
    assert rotation_policy_for(config, "openrouter", "other").max_age_seconds == 600
    assert rotation_policy_for(config, "anthropic", "team").max_age_seconds == 900


@pytest.mark.parametrize("values", [
    {"max_age_seconds": 0},
    {"renew_before_expiry_seconds": 1},
    {"max_age_seconds": 100, "renew_before_expiry_seconds": 100},
    {"validation_timeout_seconds": 61},
    {"drain_timeout_seconds": 301},
    {"retired_secret_retention_seconds": -1},
    {"require_validation": "yes"},
    {"unsupported": True},
])
def test_policy_rejects_invalid_values(values):
    with pytest.raises(ValueError):
        RotationPolicy.from_mapping(values)


def test_retired_secret_purge_honors_durable_policy_deadline():
    from gateway.credentials.manager import CredentialManager
    from gateway.credentials.store import MemoryCredentialStore

    clock = [100.0]
    manager = CredentialManager(MemoryCredentialStore(), now=lambda: clock[0])
    original = manager.register("openrouter", "primary", "old-secret")
    outcome = manager.rotate(
        "openrouter", "primary", "new-secret",
        retired_secret_retention_seconds=60)

    assert outcome.success
    assert outcome.retired.retention_until == 160.0
    assert manager.purge(original.credential_id) == 0
    clock[0] = 160.0
    assert manager.purge(original.credential_id) == 1
