"""Import integrity: every gateway module must import standalone, in any order.

Regression test for the P0 circular-import defect where
``gateway.config`` (module level) re-exported names from
``gateway.config_routes`` while ``gateway.config_routes`` (module level)
imported ``GatewayConfig`` from ``gateway.config``. Whichever module was
imported first won: importing ``gateway.config_routes`` first crashed with
``ImportError: ... ENVIRONMENT_SETTING_SUFFIXES ... partially initialized
module`` before the listener ever bound, so ``ops/launch_locus.py`` could
not start the gateway at all.

Each module is imported in a FRESH subprocess (one module per subprocess)
so module-level state from a previously imported module cannot mask a
cycle. No server is started, no port is bound, and no credential is read
or printed here.
"""

from __future__ import annotations

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]


def discover_gateway_modules() -> list[str]:
    """Find every importable module under gateway/ by filesystem walk.

    Filesystem-based (no imports), so discovery itself cannot mask a cycle.
    """
    gateway_dir = REPO_ROOT / "gateway"
    modules = ["gateway"]
    for path in sorted(gateway_dir.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        relative = path.relative_to(REPO_ROOT).with_suffix("")
        module = ".".join(relative.parts)
        if module.endswith(".__init__"):
            module = module[: -len(".__init__")]
        if module != "gateway":
            modules.append(module)
    return sorted(set(modules))


def run_fresh(import_statements: str) -> subprocess.CompletedProcess[str]:
    """Import the given statements in a fresh interpreter rooted at the repo."""
    return subprocess.run(
        [sys.executable, "-c", import_statements],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_every_gateway_module_imports_standalone():
    modules = discover_gateway_modules()
    assert len(modules) > 10, f"expected many gateway modules, found {modules}"
    # Subprocesses are independent; run them concurrently to keep the
    # sweep fast. Results are sorted before asserting, so output order
    # is deterministic regardless of completion order.
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = pool.map(
            lambda module: (module, run_fresh(f"import {module}")),
            modules,
        )
        failures = [
            f"{module}:\n{proc.stderr.strip()}"
            for module, proc in results
            if proc.returncode != 0
        ]
    failures.sort()
    assert not failures, (
        f"{len(failures)} gateway module(s) failed standalone import:\n"
        + "\n---\n".join(failures)
    )


def test_config_routes_first_import_order():
    """The previously-broken order: config_routes before config must work."""
    proc = run_fresh("import gateway.config_routes")
    assert proc.returncode == 0, proc.stderr.strip()


def test_config_first_import_order():
    """The historically-lucky order must keep working."""
    proc = run_fresh("import gateway.config\nimport gateway.config_routes")
    assert proc.returncode == 0, proc.stderr.strip()


def test_launcher_startup_import_sequence():
    """Mimic ops/launch_locus.py startup imports without starting a server.

    The launcher bootstraps the repo onto sys.path, then imports
    ``gateway.environment`` before ``gateway.config_routes``. Only pure
    parse functions are called with literal inputs: no port bind, no
    credential read, no secret output.
    """
    script = (
        "import sys; sys.path.insert(0, %r)\n"
        "from gateway.environment import gateway_env\n"
        "from gateway.config_routes import "
        "parse_environment_providers, parse_upstream_spec\n"
        "assert parse_upstream_spec('') == {}\n"
        "assert parse_environment_providers('') == {}\n"
    ) % str(REPO_ROOT)
    proc = run_fresh(script)
    assert proc.returncode == 0, proc.stderr.strip()


def test_config_reexport_surface_intact():
    """gateway.config must keep re-exporting the config_routes surface."""
    expected = [
        "ENVIRONMENT_SETTING_SUFFIXES",
        "PRIMARY_ANTHROPIC_PREFIX",
        "PRIMARY_PREFIX",
        "PROVIDER_NAME_PATTERN",
        "ROUTE_NAME_PATTERN",
        "EnvironmentOverrideError",
        "RouteContext",
        "RouteProviderConfigError",
        "RouteResolutionError",
        "_validate_environment_config",
        "environment_overrides",
        "parse_environment_providers",
        "parse_upstream_spec",
        "provider_for_environment",
        "resolve_environments",
        "resolve_route",
    ]
    script = (
        "import gateway.config as c\n"
        f"missing = [n for n in {expected!r} if not hasattr(c, n)]\n"
        "assert not missing, missing\n"
    )
    proc = run_fresh(script)
    assert proc.returncode == 0, proc.stderr.strip()
