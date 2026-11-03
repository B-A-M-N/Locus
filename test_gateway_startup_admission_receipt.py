"""Deployment receipts prove installed scopes without re-reading the environment."""
import json
import os
from unittest import mock

from gateway.config import GatewayConfig
from gateway.runtime.composition import build_generation
from gateway.runtime.composition_helpers import admission_policy_snapshot


def test_installed_scopes_survive_environment_changes_and_exclude_secrets():
    config = GatewayConfig(
        upstream='http://127.0.0.1:9',
        upstreams={'meta': 'http://127.0.0.1:10', 'staging': 'http://127.0.0.1:11'},
        environment_providers={
            'meta': 'meta_model_api',
            'staging': 'freeinference_staging',
        },
        provider_limits={
            'freeinference': 96,
            'meta_model_api': 96,
            'freeinference_staging': 96,
        },
        max_concurrent_global=24, max_concurrent_per_client=4,
        max_concurrent_per_model=8, model_max_concurrent=8,
        status_api_key='private-receipt-secret',
    )
    with mock.patch.dict(os.environ, {
        'FI_GW_SHARED_ADMISSION': '1', 'FI_GW_META_MAX_PER_CLIENT': '16',
        'FI_GW_ACCOUNTING_MODE': 'disabled',
    }, clear=True):
        generation = build_generation(config, generation_number=1, source='test')
    # Read actual installed controller objects after scoped environment is gone.
    receipt = admission_policy_snapshot(generation.controllers)
    assert receipt['meta']['environment_client'] == 16
    assert receipt['staging']['environment_client'] == 4
    assert all(row['shared_global'] == 24 for row in receipt.values())
    assert all(row['shared_client'] == 16 for row in receipt.values())
    assert all(row['model_ceiling'] == 8 for row in receipt.values())
    assert receipt['meta']['provider_identity'] == 'meta_model_api'
    assert receipt['meta']['account_identity'] == 'meta'
    assert receipt['meta']['configured_provider_limits'] == {
        'meta_model_api': 96,
    }
    # Three provider identities share 24 slots. The fairness policy installs
    # a 22-slot cap per provider despite the raw configured value of 96.
    assert receipt['meta']['effective_provider_limit'] == 22
    assert receipt['meta']['provider_limit_enforced'] is True
    assert receipt['meta']['configured_account_limit'] == 0
    assert receipt['meta']['effective_account_limit'] == 0
    assert 'private-receipt-secret' not in json.dumps(receipt)


def test_unshared_budget_is_explicitly_absent():
    from gateway.admission import AdmissionController
    controller = AdmissionController(GatewayConfig())
    row = admission_policy_snapshot({'standalone': controller})['standalone']
    assert row['shared_global'] is None
    assert row['shared_client'] is None
    assert row['effective_provider_limit'] is None
    assert row['effective_account_limit'] is None


def test_runtime_capacity_reports_installed_policy_and_unavailable_routes():
    from gateway.runtime.server import runtime_capacity_snapshot
    from gateway.admission import AdmissionController

    controller = AdmissionController(GatewayConfig(
        provider_id='provider-a',
        provider_limits={'provider-a': 3},
    ))
    controller.shared_provider_id = 'provider-a'
    controller.account = 'account-a'
    capacity = runtime_capacity_snapshot(None, {'route-a': controller})
    assert capacity['admission_snapshot_available'] is True
    assert capacity['available_admission_routes'] == 1
    assert capacity['admission_limits_by_route']['route-a'][
        'provider_identity'] == 'provider-a'
    assert capacity['admission_limits_by_route']['route-a'][
        'provider_limit_enforced'] is False
    assert capacity['admission_state_by_route']['route-a'] == {
        'draining': False,
        'shutting_down': False,
    }
    unavailable = runtime_capacity_snapshot(None, {})
    assert unavailable['admission_snapshot_available'] is False
    assert unavailable['available_admission_routes'] == 0


def test_runtime_capacity_accepts_the_published_mapping_proxy_controllers():
    """A published generation exposes controllers as a MappingProxyType.

    RuntimeGeneration.__post_init__ proxies the controller map so a
    published generation cannot gain, lose, or swap components. The
    capacity projection must read that shape, not only a plain dict:
    otherwise every route silently disappears from the capacity view and
    the dashboard reports the admission snapshot as unavailable while the
    gateway is in fact admitting work.
    """
    from types import MappingProxyType
    from gateway.runtime.server import runtime_capacity_snapshot
    from gateway.admission import AdmissionController

    controller = AdmissionController(GatewayConfig(
        provider_id='provider-a',
        provider_limits={'provider-a': 3},
    ))
    controller.shared_provider_id = 'provider-a'
    controller.account = 'account-a'
    published = MappingProxyType({'route-a': controller})
    capacity = runtime_capacity_snapshot(None, published)
    assert capacity['admission_snapshot_available'] is True
    assert capacity['available_admission_routes'] == 1
    assert capacity['admission_limits_by_route']['route-a'][
        'provider_identity'] == 'provider-a'
    assert capacity['admission_state_by_route']['route-a'] == {
        'draining': False,
        'shutting_down': False,
    }
