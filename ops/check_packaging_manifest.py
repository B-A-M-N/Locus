#!/usr/bin/env python3
"""Fast packaging manifest check; performs no build or installation."""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main() -> int:
    try:
        import tomllib
    except ImportError:  # pragma: no cover - Python 3.9/3.10
        try:
            import tomli as tomllib
        except ImportError:
            print("PACKAGING_MANIFEST: BLOCKED (tomli required on Python <3.11)")
            return 2
    with open(os.path.join(ROOT, "pyproject.toml"), "rb") as stream:
        manifest = tomllib.load(stream)
    project = manifest.get("project", {})
    tools = manifest.get("tool", {}).get("setuptools", {})
    packages = set(tools.get("packages", ()))
    expected = {"gateway"}
    gateway_dir = os.path.join(ROOT, "gateway")
    for name in os.listdir(gateway_dir):
        if os.path.isfile(os.path.join(gateway_dir, name, "__init__.py")):
            expected.add("gateway." + name)
    errors = []
    if packages != expected:
        errors.append("explicit package list does not match gateway package tree")
    modules = set(tools.get("py-modules", ()))
    if modules != {"locus_gateway", "fi_gateway"}:
        errors.append("locus_gateway and the fi_gateway compatibility module must be declared")
    if "verify" in packages or "tests" in packages:
        errors.append("verification code must stay out of the installed wheel")
    if project.get("dependencies") != []:
        errors.append("gateway core dependencies must remain empty")
    if not project.get("version") or not project.get("requires-python"):
        errors.append("project release metadata is incomplete")
    package_data = set(manifest.get("tool", {}).get("setuptools", {})
                       .get("package-data", {}).get("gateway", ()))
    required_assets = {"dashboard.html", "dashboard.css", "dashboard.js",
                        "dashboard_modules/*.js"}
    if not required_assets.issubset(package_data):
        errors.append("dashboard runtime assets are missing from package data")
    if errors:
        for error in errors:
            print("PACKAGING_MANIFEST: FAIL: " + error)
        return 1
    print("PACKAGING_MANIFEST: PASS (%d packages, %d runtime assets)" % (
        len(packages), len(package_data)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
