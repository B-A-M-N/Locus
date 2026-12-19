from __future__ import annotations

from types import SimpleNamespace

import pytest

from gateway.batch.runtime_policy import batch_runtime_policy


def test_batch_runtime_policy_defaults_and_normalizes_collections():
    assert batch_runtime_policy(None) == {
        "enabled": False,
        "mode": "provider_default",
        "max_job_size": 1000,
        "max_active_jobs": 4,
        "scheduling_priority": 2,
        "budget_usd": 0.0,
        "retention_seconds": 0.0,
        "client_permissions": {},
        "provider_permissions": {},
        "native_providers": (),
        "max_total_payload_bytes": 16 * 1024 * 1024,
        "staging_retention_seconds": 86400.0,
        "foreground_headroom_enabled": False,
        "foreground_headroom_reserve": 1,
        "provider_profiles": {},
        "supervisor_max_concurrent_polls": 10,
        "supervisor_base_backoff": 1.0,
        "supervisor_max_backoff": 60.0,
        "supervisor_scan_interval_seconds": 5.0,
    }

    permissions = {"client-a": ["provider-a"]}
    profiles = {"provider-a": object()}
    projected = batch_runtime_policy(SimpleNamespace(
        batch_client_permissions=permissions,
        batch_native_providers=["provider-a"],
        batch_provider_profiles=profiles,
    ))
    assert projected["client_permissions"] == permissions
    assert projected["client_permissions"] is not permissions
    assert projected["native_providers"] == ("provider-a",)
    assert projected["provider_profiles"] == profiles
    assert projected["provider_profiles"] is not profiles


@pytest.mark.parametrize("value", [True, "12", 12.0])
@pytest.mark.parametrize("name", [
    "batch_max_job_size",
    "batch_max_active_jobs",
    "batch_scheduling_priority",
    "batch_max_total_payload_bytes",
    "batch_foreground_headroom_reserve",
    "batch_supervisor_max_concurrent_polls",
])
def test_batch_runtime_policy_rejects_non_integer_values(name, value):
    with pytest.raises(ValueError, match=name):
        batch_runtime_policy(SimpleNamespace(**{name: value}))


@pytest.mark.parametrize("value", [True, "1.5"])
@pytest.mark.parametrize("name", [
    "batch_budget_usd",
    "batch_retention_seconds",
    "batch_staging_retention_seconds",
    "batch_supervisor_base_backoff_seconds",
    "batch_supervisor_max_backoff_seconds",
    "batch_supervisor_scan_interval_seconds",
])
def test_batch_runtime_policy_rejects_invalid_numeric_values(name, value):
    with pytest.raises(ValueError, match=name):
        batch_runtime_policy(SimpleNamespace(**{name: value}))
