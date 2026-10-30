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
    assert 'private-receipt-secret' not in json.dumps(receipt)


def test_unshared_budget_is_explicitly_absent():
    from gateway.admission import AdmissionController
    controller = AdmissionController(GatewayConfig())
    row = admission_policy_snapshot({'standalone': controller})['standalone']
    assert row['shared_global'] is None
    assert row['shared_client'] is None
