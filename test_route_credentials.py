"""Hermetic synthetic route keys for loopback gateway integration tests."""

import os


def isolate_test_route_credentials(*, install=True, route_credentials=None):
    """Install benign route-owned keys and return an exact env restorer.

    Gateway integration tests should exercise the normal route-key path and
    never inherit a workstation credential. Tests specifically covering
    caller-key passthrough must clear these keys and opt in in their config.
    """
    def is_route_key(name):
        return (
            name == "LOCUS_API_KEY"
            or (name.startswith("LOCUS_") and name.endswith("_API_KEY"))
            or name == "FI_GW_API_KEY"
            or (name.startswith("FI_GW_") and name.endswith("_API_KEY"))
            or name == "FI_GATEWAY_API_KEY"
            or (name.startswith("FI_GATEWAY_") and name.endswith("_API_KEY"))
        )

    if not install:
        # Explicit compatibility-mode scenarios own their environment and
        # must be able to set a test-only legacy alias themselves.
        return lambda: None

    saved = {name: value for name, value in os.environ.items()
             if is_route_key(name)}
    for name in tuple(os.environ):
        if is_route_key(name):
            os.environ.pop(name, None)
    if install:
        defaults = {
            "LOCUS_API_KEY": "locus-test-production-route-key",
            "LOCUS_STAGING_API_KEY": "locus-test-staging-route-key",
            "LOCUS_OPENROUTER_API_KEY": "locus-test-openrouter-route-key",
            "LOCUS_JEV_API_KEY": "locus-test-jev-route-key",
        }
        defaults.update(route_credentials or {})
        os.environ.update(defaults)

    def restore():
        for name in tuple(os.environ):
            if is_route_key(name):
                os.environ.pop(name, None)
        os.environ.update(saved)

    return restore
