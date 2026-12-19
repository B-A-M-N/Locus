"""Shared pytest fixtures for the FI gateway suite.

The credential-health registry is a process-global singleton. Without
isolation, a test that deliberately provokes a 401/429/403 quarantines
the shared managed identity and every later test in the same process
fails with a credential-blocked 500 — even though each test spins its
own gateway. Reset before and after every test so each test observes a
fresh process view. Tests that assert suppression *within* one test
(exhaust then re-dispatch) are unaffected: the reset happens at test
boundaries, never between calls.
"""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _isolate_credential_health_registry():
    try:
        from gateway.credentials.health import default_registry
    except Exception:
        yield
        return
    default_registry().reset()
    yield
    default_registry().reset()


@pytest.fixture(autouse=True)
def _isolate_route_disable_registry():
    # The operator route-disable registry is also process-global.
    # Snapshot and restore it around every test so a test that
    # registers environments or disables routes cannot change what
    # later tests consider a known/enabled route. Private access is
    # deliberate: this is test-boundary isolation, not production
    # API (production mutates only via disable/enable/register).
    try:
        from gateway.credentials import route_state
    except Exception:
        yield
        return
    with route_state._lock:
        snap = (route_state._known, dict(route_state._disabled),
                dict(route_state._versions))
    yield
    with route_state._lock:
        route_state._known = snap[0]
        route_state._disabled.clear()
        route_state._disabled.update(snap[1])
        route_state._versions.clear()
        route_state._versions.update(snap[2])
