"""The release installer must be able to stage WITHOUT activating.

The installer's header claimed a staging mode existed for inspection
and did not activate a production release. It did not: the script had
no such flag, so every run staged AND activated -- it created the
active-release link, replaced the sidecar binary path, and installed
the units. A release candidate could therefore not be prepared and
inspected without changing the running deployment.

These tests EXECUTE THE REAL INSTALLER against temporary paths: the
system paths are redirected into a temporary directory, and the
commands that need privilege (the root check, the ownership, the
service manager) are shimmed. The assertions are about the OBSERVABLE
state of the active paths, not about an error string.

The legacy installer is covered here too: it must refuse to replace
a RELEASE-MANAGED link, and it must still migrate a LEGACY install.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import textwrap

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
RELEASE_INSTALLER = os.path.join(ROOT, "ops", "install_locus_release.sh")
LEGACY_INSTALLER = os.path.join(ROOT, "ops", "install_concurrencyd.sh")


# ---- the shims ---------------------------------------------------------

def _shim(dirname: str, name: str, body: str) -> str:
    path = os.path.join(dirname, name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("#!/bin/sh\n" + body)
    os.chmod(path, 0o755)
    return path


def _privilege_shims(dirname: str) -> None:
    """Shims for the commands the installer needs privilege to run.

    The installer checks that it runs as root, chowns the release to
    root, and reloads the service manager. None of those are what is
    under test, and none of them are available to an unprivileged
    test run, so they are replaced by no-ops.
    """
    _shim(dirname, "id", 'echo 0\n')
    _shim(dirname, "chown", "exit 0\n")
    _shim(dirname, "chmod", "exec /bin/chmod \"$@\"\n")
    _shim(dirname, "systemctl", "exit 0\n")
    _shim(dirname, "stat", '''
if [ "$1" = "-c" ] && [ "$2" = "%u" ]; then
    echo 0
else
    exec /usr/bin/stat "$@"
fi
''')


def _installer_copy(tmp_path, name: str = "install_locus_release.sh") -> str:
    """A copy of the shipped installer with its system paths redirected.

    The redirect is a REPLACEMENT of the assignments, not a wrapper:
    the installer still runs its own logic, and the paths it writes to
    are the temporary ones.
    """
    with open(RELEASE_INSTALLER, "r", encoding="utf-8") as fh:
        src = fh.read()
    work = tmp_path / "installer"
    work.mkdir(parents=True, exist_ok=True)
    prefix = work / "prefix"
    bindir = work / "bin"
    units = work / "units"
    for d in (prefix, bindir, units):
        d.mkdir(parents=True, exist_ok=True)

    subs = {
        "ROOT=$(CDPATH= cd -- \"$(dirname -- \"$0\")/..\" && pwd)":
            "ROOT=%s" % ROOT,
        "PREFIX=/usr/local/share/locus": "PREFIX=%s" % prefix,
        "BIN=/usr/local/bin/concurrencyd": "BIN=%s" % (bindir / "concurrencyd"),
        "UNIT_DST_DIR=/etc/systemd/system": "UNIT_DST_DIR=%s" % units,
        "STAGE_PREFIX=/usr/local/share/locus/staged":
            "STAGE_PREFIX=%s" % (work / "staged"),
    }
    for old, new in subs.items():
        assert old in src, "the installer no longer assigns %r" % old
        src = src.replace(old, new, 1)

    path = str(work / name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(src)
    os.chmod(path, 0o755)
    return path


def _run_installer(tmp_path, args, *, staged_prefix=None):
    """Run the real installer against temporary paths."""
    script = _installer_copy(tmp_path)
    shims = tmp_path / "shims"
    shims.mkdir(parents=True, exist_ok=True)
    _privilege_shims(str(shims))

    env = dict(os.environ)
    env["PATH"] = str(shims) + os.pathsep + env.get("PATH", "")
    env["GOCACHE"] = str(tmp_path / "gocache")
    env["GOCACHE"] = os.path.join(str(tmp_path), "gocache")
    proc = subprocess.run(["sh", script] + list(args), capture_output=True,
                          text=True, check=False, env=env)
    work = tmp_path / "installer"
    return {
        "proc": proc,
        "prefix": work / "prefix",
        "current": work / "prefix" / "current",
        "releases": work / "prefix" / "releases",
        "bin": work / "bin" / "concurrencyd",
        "units": work / "units",
        "staged": work / "staged",
    }


# ---- the staging mode --------------------------------------------------

def test_the_staging_mode_activates_nothing(tmp_path):
    """--stage-only stages and verifies a release and activates nothing.

    The active-release link, the sidecar binary path, and the units
    are the three things the running deployment reads. None of them
    may change in a staging run.
    """
    state = _run_installer(tmp_path, ["--stage-only"])
    proc = state["proc"]
    assert proc.returncode == 0, proc.stdout + proc.stderr

    # The release IS staged, and it is complete: code, the sidecar
    # executable, and the manifest that covers both.
    staged = state["staged"] / "releases"
    releases = sorted(p for p in staged.iterdir() if p.is_dir())
    assert len(releases) == 1, "expected exactly one staged release: %s" % releases
    release = releases[0]
    manifest = release / "release_manifest.json"
    assert manifest.is_file(), "the staged release must carry its manifest"
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    assert payload.get("release_id") == release.name
    paths = {entry["path"] for entry in payload["files"]}
    assert "bin/concurrencyd" in paths, (
        "the sidecar executable is part of the release; staged paths: %s"
        % sorted(paths))
    assert (release / "bin" / "concurrencyd").is_file()
    browser_bridge = {
        "ops/browser_credential_bridge/background.js",
        "ops/browser_credential_bridge/content.js",
        "ops/browser_credential_bridge/manifest.json",
    }
    assert browser_bridge <= paths, (
        "the dashboard's provider-key native bridge must ship in the release; "
        "missing: %s" % sorted(browser_bridge - paths))
    assert all((release / path).is_file() for path in browser_bridge)

    # And NOTHING active was touched.
    assert not state["current"].exists() and not state["current"].is_symlink(), (
        "a staging run must not create the active-release link")
    assert not state["bin"].exists() and not state["bin"].is_symlink(), (
        "a staging run must not touch the sidecar binary path")
    assert not state["releases"].exists(), (
        "a staging run must not publish into the active releases tree")
    assert not list(state["units"].iterdir()), (
        "a staging run must not install any unit")


def test_the_staging_mode_is_reachable_and_activates_nothing_else(tmp_path):
    """Without the flag the installer DOES activate; with it, it does not.

    This is the control: it proves the staging assertions above can
    see an activation, and that the mode is what makes the
    difference.
    """
    state = _run_installer(tmp_path, [])
    proc = state["proc"]
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert state["current"].is_symlink(), (
        "the default run activates the release through the `current` link")
    assert state["bin"].is_symlink(), (
        "the default run publishes the sidecar binary path")
    assert state["releases"].is_dir()


def test_the_staging_mode_refuses_the_units(tmp_path):
    """--stage-only and --unit together are refused.

    Installing the units is a live-deployment touch, and a staging
    run exists precisely to avoid those.
    """
    state = _run_installer(tmp_path, ["--stage-only", "--unit"])
    proc = state["proc"]
    assert proc.returncode == 2, proc.stdout + proc.stderr
    assert "--stage-only" in proc.stderr
    assert not state["current"].exists() and not state["current"].is_symlink()


def test_the_staging_mode_rejects_an_unknown_flag(tmp_path):
    """An unknown flag is refused, not ignored."""
    state = _run_installer(tmp_path, ["--stage-only", "--no-such-flag"])
    assert state["proc"].returncode == 2, state["proc"].stdout


def test_manifest_covered_units_can_be_installed_without_activation(tmp_path):
    """Provisioning can install verified units while `current` stays absent."""
    staged = _run_installer(tmp_path, ["--stage-only"])
    assert staged["proc"].returncode == 0, staged["proc"].stdout + staged["proc"].stderr
    releases = sorted((staged["staged"] / "releases").iterdir())
    assert len(releases) == 1
    release = releases[0]
    manifest = json.loads((release / "release_manifest.json").read_text())
    paths = {entry["path"] for entry in manifest["files"]}
    unit_paths = {
        "ops/systemd/locus-concurrencyd.service",
        "ops/systemd/locus-operator-broker.service",
    }
    assert unit_paths <= paths

    installed = _run_installer(tmp_path, [
        "--install-staged-units", "--release-root", str(release)])
    assert installed["proc"].returncode == 0, (
        installed["proc"].stdout + installed["proc"].stderr)
    for name in ("locus-concurrencyd.service", "locus-operator-broker.service"):
        assert (installed["units"] / name).read_bytes() == (
            release / "ops" / "systemd" / name).read_bytes()
    assert not installed["current"].exists()
    assert not installed["bin"].exists()


def _activation_test_state(tmp_path):
    _installer_copy(tmp_path)
    work = tmp_path / "installer"
    state = {
        "current": work / "prefix" / "current",
        "releases": work / "prefix" / "releases",
        "bin": work / "bin" / "concurrencyd",
        "units": work / "units",
    }
    state["releases"].mkdir(parents=True, exist_ok=True)
    return state


def _make_installed_release(state):
    installed = state["releases"] / "pending"
    artifacts = {
        "bin/concurrencyd": ("#!/bin/sh\nexit 0\n", 0o755),
        "ops/systemd/locus-concurrencyd.service": ("[Service]\n", 0o644),
        "ops/systemd/locus-operator-broker.service": ("[Service]\n", 0o644),
        "ops/run_operator_broker.py": ("#!/usr/bin/env python3\n", 0o644),
    }
    files = []
    for relative, (content, mode) in artifacts.items():
        path = installed / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        path.chmod(mode)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        files.append({"path": relative, "sha256": digest})
    digest_lines = "".join(
        "%s  %s\n" % (item["sha256"], item["path"])
        for item in sorted(files, key=lambda item: item["path"]))
    release_id = hashlib.sha256(digest_lines.encode()).hexdigest()[:16]
    installed.rename(state["releases"] / release_id)
    installed = state["releases"] / release_id
    manifest = {
        "schema": "locus-service-release",
        "release_id": release_id,
        "source_digest": "0" * 64,
        "files": sorted(files, key=lambda item: item["path"]),
    }
    file_lines = ",\n".join(
        '    {"path": "%s", "sha256": "%s"}'
        % (item["path"], item["sha256"])
        for item in manifest["files"])
    manifest_text = (
        '{\n  "schema": "locus-service-release",\n'
        f'  "release_id": "{release_id}",\n'
        f'  "source_digest": "{manifest["source_digest"]}",\n'
        '  "files": [\n' + file_lines + '\n  ]\n}\n')
    (installed / "release_manifest.json").write_text(manifest_text, encoding="utf-8")
    (installed / "release_manifest.json").chmod(0o644)
    for directory, _subdirs, _files in os.walk(installed):
        os.chmod(directory, 0o755)
    return release_id, installed


def test_existing_release_activation_pins_and_verifies_exact_identity(tmp_path):
    state = _activation_test_state(tmp_path)
    release_id, installed = _make_installed_release(state)

    activated = _run_installer(tmp_path, ["--activate-existing", release_id])
    assert activated["proc"].returncode == 0, (
        activated["proc"].stdout + activated["proc"].stderr)
    assert "verified existing release identity: " + release_id in activated["proc"].stdout
    assert os.readlink(activated["current"]) == "releases/" + release_id
    assert os.readlink(activated["bin"]) == str(activated["current"]) + "/bin/concurrencyd"
    assert not list(activated["units"].iterdir()), "activation-only mode installs no units"
    assert installed.is_dir(), "the existing release remains intact"


def test_existing_release_activation_refuses_corrupt_content_before_link_changes(tmp_path):
    state = _activation_test_state(tmp_path)
    release_id, installed = _make_installed_release(state)
    (installed / "bin" / "concurrencyd").write_bytes(b"corrupted")

    refused = _run_installer(tmp_path, ["--activate-existing", release_id])
    assert refused["proc"].returncode != 0
    assert "does not match its manifest" in refused["proc"].stderr
    assert not refused["current"].exists() and not refused["current"].is_symlink()
    assert not refused["bin"].exists() and not refused["bin"].is_symlink()


def test_existing_release_activation_rejects_explicit_empty_id(tmp_path):
    state = _activation_test_state(tmp_path)
    refused = _run_installer(tmp_path, ["--activate-existing="])
    assert refused["proc"].returncode == 2
    assert "16-character lowercase hex" in refused["proc"].stderr
    assert not state["current"].exists()
    assert not state["bin"].exists()


def test_existing_release_activation_rejects_staging_prefix_option(tmp_path):
    refused = _run_installer(
        tmp_path, ["--activate-existing=0123456789abcdef",
                   "--stage-prefix", str(tmp_path / "other-stage")])
    assert refused["proc"].returncode == 2
    assert "cannot be combined" in refused["proc"].stderr


@pytest.mark.parametrize("damage", ["missing-unit", "unexpected-symlink", "writable"])
def test_existing_release_activation_rejects_unsafe_or_incomplete_tree(
        tmp_path, damage):
    state = _activation_test_state(tmp_path)
    release_id, installed = _make_installed_release(state)
    if damage == "missing-unit":
        (installed / "ops/systemd/locus-concurrencyd.service").unlink()
    elif damage == "unexpected-symlink":
        target = installed / "ops/run_operator_broker.py"
        target.unlink()
        target.symlink_to("/bin/true")
    else:
        (installed / "ops/run_operator_broker.py").chmod(0o666)

    refused = _run_installer(tmp_path, ["--activate-existing", release_id])
    assert refused["proc"].returncode != 0
    assert not state["current"].exists()
    assert not state["bin"].exists()


def test_unit_only_install_refuses_different_host_unit_before_writing(tmp_path):
    staged = _run_installer(tmp_path, ["--stage-only"])
    assert staged["proc"].returncode == 0, staged["proc"].stderr
    release = next((staged["staged"] / "releases").iterdir())
    (staged["units"] / "locus-concurrencyd.service").write_text(
        "# unrelated host unit\n", encoding="utf-8")

    attempted = _run_installer(tmp_path, [
        "--install-staged-units", "--release-root", str(release)])
    assert attempted["proc"].returncode != 0
    assert "refusing to replace it" in attempted["proc"].stderr
    assert not (staged["units"] / "locus-operator-broker.service").exists()
    assert not staged["current"].exists()
    assert not staged["bin"].exists()


# ---- the legacy installer ----------------------------------------------

def _legacy_guard_source() -> str:
    """The REAL path-ownership guard, extracted from the shipped script."""
    with open(LEGACY_INSTALLER, "r", encoding="utf-8") as fh:
        src = fh.read()
    start = src.index("binary_path_is_release_managed() {")
    end = src.index("# The build cache must be writable")
    return src[start:end]


def _legacy_harness(tmp_path):
    """The real guard, run against temporary paths."""
    work = tmp_path / "legacy"
    work.mkdir(parents=True, exist_ok=True)
    binpath = work / "concurrencyd"
    release = work / "share" / "locus"
    (release / "current" / "bin").mkdir(parents=True, exist_ok=True)
    (release / "current" / "bin" / "concurrencyd").write_text("#!/bin/sh\n",
                                                             encoding="utf-8")
    script = work / "guard.sh"
    with open(script, "w", encoding="utf-8") as fh:
        fh.write(textwrap.dedent("""\
            #!/bin/sh
            set -eu
            BIN=%(bin)s
            RELEASE_PREFIX=%(prefix)s
            %(code)s
            if ! guard_binary_path; then
                echo "GUARD=refused"
                exit 1
            fi
            echo "GUARD=allowed"
            """) % {
            "bin": binpath,
            "prefix": release,
            "code": _legacy_guard_source(),
        })
    os.chmod(script, 0o755)
    return {"script": script, "bin": binpath, "release": release}


def _run_guard(harness):
    proc = subprocess.run(["sh", harness["script"]], capture_output=True,
                          text=True, check=False)
    return proc


def test_the_legacy_installer_refuses_a_release_managed_link(tmp_path):
    """A link that resolves through the active release is refused.

    Replacing it with a real file would take the sidecar out of the
    release that was verified, and the next activation would find a
    path it does not own.
    """
    h = _legacy_harness(tmp_path)
    os.symlink(str(h["release"] / "current" / "bin" / "concurrencyd"),
               str(h["bin"]))
    proc = _run_guard(h)
    assert proc.returncode != 0, proc.stdout
    assert "GUARD=refused" in proc.stdout
    assert "install_locus_release.sh" in proc.stderr, (
        "the refusal must name the owner of the path: %s" % proc.stderr)
    # The link is untouched.
    assert h["bin"].is_symlink(), "the release-managed link must survive"
    assert os.readlink(str(h["bin"])).endswith("current/bin/concurrencyd")


def test_the_legacy_installer_refuses_a_relative_release_managed_link(tmp_path):
    """A link written RELATIVE to the release is recognized too."""
    h = _legacy_harness(tmp_path)
    os.symlink("share/locus/current/bin/concurrencyd", str(h["bin"]))
    proc = _run_guard(h)
    assert proc.returncode != 0, proc.stdout
    assert "GUARD=refused" in proc.stdout


def test_the_legacy_installer_refuses_an_unmanaged_link(tmp_path):
    """A link this installer does not own is refused as well."""
    h = _legacy_harness(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.write_text("#!/bin/sh\n", encoding="utf-8")
    os.symlink(str(elsewhere), str(h["bin"]))
    proc = _run_guard(h)
    assert proc.returncode != 0, proc.stdout
    assert "GUARD=refused" in proc.stdout


def test_the_legacy_installer_still_migrates_a_legacy_install(tmp_path):
    """A real executable at the path is still migrated."""
    h = _legacy_harness(tmp_path)
    h["bin"].write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    os.chmod(str(h["bin"]), 0o755)
    proc = _run_guard(h)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "GUARD=allowed" in proc.stdout


def test_the_legacy_installer_preserves_the_executable_it_replaces(tmp_path):
    """The legacy executable is preserved before it is replaced.

    The migration is reversible: the previous executable is rollback
    material, not something to be overwritten in place.
    """
    src = open(LEGACY_INSTALLER, "r", encoding="utf-8").read()
    assert "LEGACY_BACKUP" in src, (
        "the legacy installer must preserve the executable it replaces")
    assert "cp -p" in src, (
        "the preserved copy must keep the original's mode")
    match = re.search(r"LEGACY_BACKUP=\"\$LEGACY_DIR/(concurrencyd[^\"]*)\"", src)
    assert match, "the preserved copy must have a name of its own"
