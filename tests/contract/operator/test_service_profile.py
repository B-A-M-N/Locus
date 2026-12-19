from types import SimpleNamespace

import pytest

from gateway.deployment.service_profile import validate_service_profile


def valid_service_config(**overrides):
    values = dict(
        deployment_profile="service", bind="127.0.0.1",
        security_profile="hardened", client_identity_mode="authenticated",
        client_key_store_path="/var/lib/locus/client-keys.sqlite3",
        status_api_key="configured", trusted_proxy_cidrs=("10.0.0.0/8",),
        external_ingress_url="https://gateway.example.test",
        external_ingress_authentication="oidc",
        external_ingress_public_routes=("/v1/*", "/anthropic/*"),
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def test_service_profile_accepts_private_gateway_and_inference_only_ingress():
    validate_service_profile(valid_service_config())


@pytest.mark.parametrize("override, message", [
    ({"bind": "0.0.0.0"}, "loopback"),
    ({"security_profile": "compatibility"}, "hardened"),
    ({"client_identity_mode": "cooperative"}, "authenticated client"),
    ({"client_key_store_path": ""}, "CLIENT_KEY_STORE"),
    ({"status_api_key": ""}, "STATUS_API_KEY"),
    ({"trusted_proxy_cidrs": ()}, "trusted proxy"),
    ({"external_ingress_url": "http://gateway.example.test"}, "HTTPS"),
    ({"external_ingress_authentication": ""}, "authenticated external ingress"),
    ({"external_ingress_authentication": "Bearer secret-material"},
     "authenticated external ingress"),
    ({"external_ingress_public_routes": ("/v1/*", "/__locus_gateway_status")},
     "only /v1/*"),
])
def test_service_profile_fails_closed(override, message):
    with pytest.raises(ValueError, match=message):
        validate_service_profile(valid_service_config(**override))
