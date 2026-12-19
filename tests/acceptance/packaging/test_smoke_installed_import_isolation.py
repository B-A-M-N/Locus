"""Reproduce the sys.path pollution that loading ops/smoke_installed.py causes.

``ops/smoke_installed.py`` removes the repository root from ``sys.path`` at import
time so its ``import gateway`` resolves to the installed wheel rather than the
checkout.  ``test_wp_l_guard_pin.py`` loads that module in-process, so the surgery
leaks into the rest of the pytest session: a later sibling test that imports
``gateway`` from the repository root can no longer resolve it.

This test loads the smoke module the same way the guard-pin test does and asserts
that ``sys.path`` is left exactly as it was found.
"""
from __future__ import annotations

import importlib.util
import os
import sys
import sysconfig
import types

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
SMOKE_PATH = os.path.join(REPO_ROOT, "ops", "smoke_installed.py")


def _stub_modules():
    def _make(name, attrs):
        m = types.ModuleType(name)
        m.__path__ = []
        for k, v in attrs.items():
            setattr(m, k, v)
        return m

    purelib = sysconfig.get_paths()["purelib"]
    gateway = types.ModuleType("gateway")
    gateway.__file__ = os.path.join(purelib, "gateway", "__init__.py")
    return {
        "gateway": gateway,
        "gateway.guard": _make("gateway.guard", {"GUARD_ENABLED": True, "_RG_SOURCE": "checkout:/x"}),
        "gateway.config": _make("gateway.config", {"ClientCredential": object, "GatewayConfig": object,
                                                    "RouteContext": object}),
        "gateway.admission": _make("gateway.admission", {"AdmissionController": object}),
        "gateway.credentials": _make("gateway.credentials", {}),
        "gateway.credentials.manager": _make("gateway.credentials.manager", {"CredentialManager": object}),
        "gateway.credentials.store": _make("gateway.credentials.store", {"MemoryCredentialStore": object}),
        "gateway.security": _make("gateway.security", {"PrincipalResolver": object}),
        "locus_gateway": _make("locus_gateway", {"GatewayHandler": object}),
    }


def test_loading_smoke_installed_preserves_sys_path():
    """Loading ops/smoke_installed.py must not mutate the importing process's sys.path."""
    before = list(sys.path)
    stubs = _stub_modules()
    saved = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        spec = importlib.util.spec_from_file_location("smoke_pollution_probe", SMOKE_PATH)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        sys.modules["smoke_pollution_probe"] = module
        spec.loader.exec_module(module)
    finally:
        for name, mod in saved.items():
            if mod is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = mod
        sys.modules.pop("smoke_pollution_probe", None)

    removed = [p for p in before if p not in sys.path]
    assert not removed, (
        "loading ops/smoke_installed.py removed %r from sys.path; a later sibling "
        "test importing from the repository root can no longer resolve it" % (removed,)
    )
    assert REPO_ROOT in sys.path, "the repository root must remain importable"
