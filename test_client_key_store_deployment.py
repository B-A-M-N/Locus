"""Regression tests for the key-store-only deployment path.

A deployment that authenticates callers with Locus-issued application keys
configures LOCUS_CLIENT_KEY_STORE instead of LOCUS_CLIENT_CREDENTIALS. Two
defects used to stop that deployment from starting at all.
"""
import json
import tempfile
from pathlib import Path

import pytest

from gateway.config import GatewayConfig
from gateway.config_routes import _validate_environment_config
from gateway.runtime.composition_helpers import (
    _scrub_declared,
    effective_config_manifest,
)


def _config(**overrides):
    values = {
        "client_identity_mode": "authenticated",
        "client_key_store_path": "/tmp/locus-test-keys.json",
        "production_environments": ("freeinference",),
        "client_permissions": {
            "muse": ("traffic:use", "provider:freeinference",
                     "account:freeinference", "model:code-fast"),
        },
        "client_quotas": {"muse": {"max_concurrent_requests": 4}},
        "environment_providers": {"freeinference": "freeinference"},
        "provider_id": "freeinference",
    }
    values.update(overrides)
    return GatewayConfig(**values)


def test_environment_validation_accepts_the_client_key_store_as_a_credential():
    """A key-store-only deployment must start.

    The base validation already accepts LOCUS_CLIENT_KEY_STORE instead of
    LOCUS_CLIENT_CREDENTIALS, so per-environment validation must accept it
    too; otherwise the documented application-key deployment refuses to run.
    """
    _validate_environment_config(_config(), "freeinference")


def test_environment_validation_still_refuses_authenticated_mode_with_no_credential():
    config = _config(client_key_store_path="", client_credentials=())
    with pytest.raises(ValueError, match="LOCUS_CLIENT_CREDENTIALS"):
        _validate_environment_config(config, "freeinference")


def test_scrubber_handles_frozen_mappings_not_just_dicts():
    """The installed configuration is deeply frozen.

    A nested table arrives as a MappingProxyType, which is a Mapping but NOT
    a dict. Copying only dict would leave the proxy in the manifest and the
    startup receipt would fail to serialize it.
    """
    from types import MappingProxyType

    frozen = MappingProxyType({
        "muse": MappingProxyType({"max_concurrent_requests": 4}),
    })
    scrubbed = _scrub_declared(frozen)
    assert scrubbed == {"muse": {"max_concurrent_requests": 4}}
    json.dumps(scrubbed, sort_keys=True)


def test_effective_config_manifest_serializes_with_client_quotas():
    """The manifest must survive the JSON round trip the receipt performs.

    The deployment receipt is printed with json.dumps; a frozen client_quotas
    table previously made that fail with "Object of type mappingproxy is not
    JSON serializable" and stopped the gateway at startup. The installed
    configuration is the frozen copy, so the test must use that shape.
    """
    from gateway.config import freeze_config

    manifest = effective_config_manifest(freeze_config(_config()), {})
    encoded = json.dumps(manifest, sort_keys=True)
    decoded = json.loads(encoded)
    assert decoded["identity_security"]["client_permissions"]["muse"]
    assert decoded["admission"]["client_quotas"]["muse"] == {
        "max_concurrent_requests": 4}


def test_admission_policy_snapshot_serializes_with_client_quotas():
    """A controller whose client quotas are set must serialize.

    The admission snapshot is part of the deployment receipt. A non-empty
    client_quotas table arrives frozen, so the snapshot must copy it the
    same way the configuration manifest does.
    """
    from gateway.admission import AdmissionController
    from gateway.runtime.composition_helpers import admission_policy_snapshot

    from gateway.config import freeze_config

    controller = AdmissionController(freeze_config(GatewayConfig(
        provider_id='freeinference',
        client_quotas={'muse': {'max_concurrent_requests': 4}},
    )))
    snapshot = admission_policy_snapshot({'freeinference': controller})
    encoded = json.dumps(snapshot, sort_keys=True)
    assert 'freeinference' in json.loads(encoded)
