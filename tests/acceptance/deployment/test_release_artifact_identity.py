"""The deployed-artifact identity: a release must prove its own contents.

The Python code digest covers the gateway's Python sources only. A
release also ships the dashboard's JavaScript, CSS and HTML, the unit
definitions and the Go sidecar executable, so the release identity has to
cover those as well -- otherwise a tampered dashboard asset or a replaced
sidecar binary would still report a clean release name.

These cases tamper with ONE artifact at a time and require the release
integrity gate to fail closed for each of them, while an untouched
release still passes.
"""
from __future__ import annotations

import json
import os
import pathlib
import shutil
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if os.path.join(ROOT, "ops") not in sys.path:
    sys.path.insert(0, os.path.join(ROOT, "ops"))

import stage_release  # noqa: E402

from gateway.runtime.deployment_identity import (  # noqa: E402
    artifact_digest,
    deployed_artifacts,
    verified_release_artifacts,
    verified_release_identity,
)

_SOURCE_COMMIT = "b4ca6d75e2be55824304f1528697ae6a71793bdb"


def _write(root: pathlib.Path, relative: str, content: str) -> pathlib.Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def _release_root(tmp_path: pathlib.Path) -> pathlib.Path:
    """A synthetic release tree with every kind of deployed asset."""
    root = tmp_path / "release"
    _write(root, "gateway/__init__.py", "# gateway\n")
    # Staging evaluates identity with the candidate tree first on sys.path.
    # Keep this fixture's runtime package intentionally minimal while carrying
    # the candidate implementation and its direct environment dependency.
    _write(root, "gateway/runtime/__init__.py", "# candidate runtime package\n")
    _write(root, "gateway/runtime/app.py", "# runtime\n")
    (root / "gateway/runtime/deployment_identity.py").parent.mkdir(
        parents=True, exist_ok=True)
    shutil.copy2(
        pathlib.Path(ROOT) / "gateway/runtime/deployment_identity.py",
        root / "gateway/runtime/deployment_identity.py")
    shutil.copy2(
        pathlib.Path(ROOT) / "gateway/environment.py",
        root / "gateway/environment.py")
    _write(root, "gateway/dashboard.js", "// dashboard entry\n")
    _write(root, "gateway/dashboard.css", "body { color: #111; }\n")
    _write(root, "gateway/dashboard.html", "<title>Locus</title>\n")
    _write(root, "gateway/dashboard_modules/panel.js", "// panel\n")
    _write(root, "ops/launch_locus.py", "# launcher\n")
    _write(root, "ops/systemd/locus-concurrencyd.service", "[Service]\n")
    _write(root, "locus_gateway.py", "# entry\n")
    _write(root, "fi_gateway.py", "# compat\n")
    binary = _write(root, "bin/concurrencyd", "#!/bin/true\n")
    binary.chmod(0o755)
    return root


def _manifest(root: pathlib.Path, *, commit: str = _SOURCE_COMMIT) -> dict:
    """The manifest a staged release carries for this tree."""
    inventory = deployed_artifacts(root)
    return {
        "schema_version": 1,
        "source_commit": commit,
        "release_id": "locus-%s" % commit[:12],
        "code_identity": "d" * 64,
        "source_identity": "e" * 64,
        "console_scripts_verified": True,
        "console_scripts": ["locus", "locus-dashboard"],
        "files": [{"path": path, "sha256": digest}
                  for path, digest in sorted(inventory.items())],
        "artifact_identity": artifact_digest(inventory, source_commit=commit),
    }


def _write_manifest(root: pathlib.Path, manifest: dict) -> None:
    (root / "release_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def test_the_inventory_covers_the_assets_the_code_digest_never_did(
        tmp_path):
    """The dashboard assets, the units and the executable are all named."""
    root = _release_root(tmp_path)
    inventory = deployed_artifacts(root)
    for expected in ("gateway/dashboard.js", "gateway/dashboard.css",
                     "gateway/dashboard.html",
                     "gateway/dashboard_modules/panel.js",
                     "ops/systemd/locus-concurrencyd.service",
                     "locus_gateway.py", "bin/concurrencyd"):
        assert expected in inventory, sorted(inventory)
    # The venv is installed, not deployed source.
    _write(root, "venv/pyvenv.cfg", "home = /usr\n")
    assert "venv/pyvenv.cfg" not in deployed_artifacts(root)


def test_an_untouched_release_verifies(tmp_path):
    """Unchanged artifacts still pass: the gate is not vacuous."""
    root = _release_root(tmp_path)
    _write_manifest(root, _manifest(root))
    result = verified_release_artifacts(root)
    assert result["state"] == "verified", result
    assert result["verified"] is True, result
    assert result["problems"] == [], result
    assert verified_release_identity(root).get("release_id")


@pytest.mark.parametrize("relative", [
    "gateway/dashboard.js",
    "gateway/dashboard_modules/panel.js",
    "gateway/dashboard.css",
    "gateway/dashboard.html",
    "gateway/runtime/app.py",
    "locus_gateway.py",
    "ops/systemd/locus-concurrencyd.service",
    "bin/concurrencyd",
])
def test_tampering_with_one_artifact_invalidates_the_release(
        tmp_path, relative):
    """Every deployed asset is covered by the integrity gate."""
    root = _release_root(tmp_path)
    _write_manifest(root, _manifest(root))
    path = root / relative
    path.write_text(path.read_text(encoding="utf-8") + "\n// tampered\n",
                    encoding="utf-8")
    result = verified_release_artifacts(root)
    assert result["state"] == "failed", result
    assert result["verified"] is False, result
    assert any(relative in problem for problem in result["problems"]), result
    # The identity is withheld: the release may not name itself.
    assert verified_release_identity(root) == {}


def test_a_removed_artifact_invalidates_the_release(tmp_path):
    """A missing deployed asset is a failure, not a smaller release."""
    root = _release_root(tmp_path)
    _write_manifest(root, _manifest(root))
    (root / "gateway/dashboard.js").unlink()
    result = verified_release_artifacts(root)
    assert result["state"] == "failed", result
    assert verified_release_identity(root) == {}


def test_a_rewritten_digest_invalidates_the_release(tmp_path):
    """A manifest that claims a different digest does not verify."""
    root = _release_root(tmp_path)
    manifest = _manifest(root)
    for entry in manifest["files"]:
        if entry["path"] == "gateway/dashboard.js":
            entry["sha256"] = "0" * 64
    _write_manifest(root, manifest)
    result = verified_release_artifacts(root)
    assert result["state"] == "failed", result
    assert verified_release_identity(root) == {}


def test_a_rewritten_subject_commit_invalidates_the_release(tmp_path):
    """The subject commit is bound into the identity, not a comment."""
    root = _release_root(tmp_path)
    manifest = _manifest(root)
    manifest["source_commit"] = "f" * 40
    _write_manifest(root, manifest)
    result = verified_release_artifacts(root)
    assert result["state"] == "failed", result
    assert verified_release_identity(root) == {}


def test_a_manifest_without_an_inventory_is_unverified_not_verified(
        tmp_path):
    """An older manifest declares no inventory: that is an ABSENCE."""
    root = _release_root(tmp_path)
    manifest = _manifest(root)
    manifest.pop("files")
    manifest.pop("artifact_identity")
    _write_manifest(root, manifest)
    result = verified_release_artifacts(root)
    assert result["state"] == "unverified", result
    assert result["verified"] is False, result
    assert verified_release_identity(root) == {}


def test_the_staged_manifest_verifies_against_its_own_tree(tmp_path):
    """What the staging tool writes is what the runtime verifies."""
    root = _release_root(tmp_path)
    staged = stage_release.deployed_artifact_inventory(root, _SOURCE_COMMIT)
    manifest = _manifest(root)
    manifest["files"] = staged["files"]
    manifest["artifact_identity"] = staged["artifact_identity"]
    _write_manifest(root, manifest)
    result = verified_release_artifacts(root)
    assert result["state"] == "verified", result
    assert result["artifact_identity"] == staged["artifact_identity"], result
