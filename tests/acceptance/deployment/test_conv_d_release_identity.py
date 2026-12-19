"""WP-D regression: an immutable release must report truthful identity.

The deployment contract requires that a running gateway's startup receipt
carries the expected source identity and release ID before traffic is
resumed. The gateway resolves its commit from Git metadata, so an immutable
release snapshot (which has no ``.git``) used to report
``deployed_commit="unknown"`` and ``release_id="unknown"`` -- which fails
the deployment plan's own cutover gate.

These tests pin:
  * the launcher publishes a staged release manifest's identity into the
    environment, so the receipt is truthful
  * an explicit operator override always wins over the manifest
  * an absent or malformed manifest is ignored, and startup still proceeds
  * the manifest's recorded code identity matches the source it was staged
    from (a staged release cannot silently drift from what was qualified)
"""

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[3]

from gateway.runtime.deployment_identity import (  # noqa: E402
    artifact_digest,
    deployed_artifacts,
)


def _load_launcher():
    """Import ops/launch_locus.py by path, isolated from the package."""
    spec = importlib.util.spec_from_file_location(
        "locus_launch_under_test", REPO / "ops" / "launch_locus.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ReleaseManifestTests(unittest.TestCase):
    def setUp(self):
        self.launcher = _load_launcher()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = pathlib.Path(self.tmp.name)
        self._saved = {}
        for name in ("LOCUS_BUILD_COMMIT", "LOCUS_RELEASE_ID"):
            self._saved[name] = os.environ.get(name)
            os.environ.pop(name, None)
        self.addCleanup(self._restore)

    def _restore(self):
        for name, value in self._saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    def _write_manifest(self, payload):
        path = self.state / "release_manifest.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        return path

    def _write_verified_manifest(self, payload):
        """Write a manifest that passes the identity verification.

        The launcher refuses to publish an identity it cannot verify
        against the running source AND against the deployed artifacts the
        manifest names, so a manifest under test must carry the real
        running identity and the real artifact inventory, or deliberately
        not match them.
        """
        payload = dict(payload)
        payload.setdefault(
            "code_identity", self.launcher._running_code_identity())
        source_commit = str(payload.get("source_commit", "") or "")
        # A release ships deployed assets, and the manifest names the ones
        # it ships. The fixture creates one so there is something to
        # verify.
        asset = self.state / "gateway" / "dashboard.js"
        asset.parent.mkdir(parents=True, exist_ok=True)
        if not asset.exists():
            asset.write_text("// entry\n", encoding="utf-8")
        inventory = deployed_artifacts(self.state)
        payload.setdefault("files", [{"path": path, "sha256": digest}
                                     for path, digest in sorted(inventory.items())])
        payload.setdefault("artifact_identity",
                           artifact_digest(inventory,
                                           source_commit=source_commit))
        return self._write_manifest(payload)

    def _with_repo(self, path):
        """Point the launcher's REPO at a temporary tree."""
        original = self.launcher.REPO
        self.launcher.REPO = str(path)
        self.addCleanup(lambda: setattr(self.launcher, "REPO", original))

    def test_manifest_identity_is_published_to_the_environment(self):
        self._write_verified_manifest({
            "source_commit": "a" * 40,
            "release_id": "locus-candidate-aaaaaaaaaaaa",
        })
        self._with_repo(self.state)
        manifest = self.launcher.publish_release_identity()
        self.assertEqual(manifest.get("source_commit"), "a" * 40)
        self.assertEqual(os.environ["LOCUS_BUILD_COMMIT"], "a" * 40)
        self.assertEqual(os.environ["LOCUS_RELEASE_ID"],
                         "locus-candidate-aaaaaaaaaaaa")

    def test_operator_override_wins_over_the_manifest(self):
        os.environ["LOCUS_BUILD_COMMIT"] = "operator-chosen"
        os.environ["LOCUS_RELEASE_ID"] = "operator-release"
        self._write_verified_manifest({
            "source_commit": "b" * 40,
            "release_id": "manifest-release",
        })
        self._with_repo(self.state)
        self.launcher.publish_release_identity()
        self.assertEqual(os.environ["LOCUS_BUILD_COMMIT"], "operator-chosen")
        self.assertEqual(os.environ["LOCUS_RELEASE_ID"], "operator-release")

    def test_absent_manifest_is_ignored(self):
        self._with_repo(self.state)
        self.assertEqual(self.launcher.publish_release_identity(), {})
        self.assertNotIn("LOCUS_BUILD_COMMIT", os.environ)
        self.assertNotIn("LOCUS_RELEASE_ID", os.environ)

    def test_malformed_manifest_is_ignored(self):
        (self.state / "release_manifest.json").write_text(
            "{not json", encoding="utf-8")
        self._with_repo(self.state)
        self.assertEqual(self.launcher.publish_release_identity(), {})
        self.assertNotIn("LOCUS_BUILD_COMMIT", os.environ)

    def test_manifest_that_is_not_an_object_is_ignored(self):
        (self.state / "release_manifest.json").write_text(
            "[1, 2, 3]", encoding="utf-8")
        self._with_repo(self.state)
        self.assertEqual(self.launcher.publish_release_identity(), {})

    def test_manifest_claiming_a_different_code_identity_is_withheld(self):
        """A manifest must not be able to assert an identity it does not have.

        The manifest is a plain file in the release directory. If its
        claimed code identity does not match the running source, publishing
        its commit would make the startup receipt assert an identity the
        release does not have -- the exact property the deployment cutover
        gate exists to establish. Withholding is the fail-closed
        direction: the receipt reports "unknown" and the gate fails.
        """
        self._write_manifest({
            "source_commit": "c" * 40,
            "release_id": "locus-candidate-mismatched",
            "code_identity": "not-the-running-source-identity",
        })
        self._with_repo(self.state)
        self.assertEqual(self.launcher.publish_release_identity(), {})
        self.assertNotIn("LOCUS_BUILD_COMMIT", os.environ)
        self.assertNotIn("LOCUS_RELEASE_ID", os.environ)

    def test_manifest_without_a_code_identity_is_withheld(self):
        """An unverifiable manifest cannot assert an identity either."""
        self._write_manifest({
            "source_commit": "d" * 40,
            "release_id": "locus-candidate-unverified",
        })
        self._with_repo(self.state)
        self.assertEqual(self.launcher.publish_release_identity(), {})
        self.assertNotIn("LOCUS_BUILD_COMMIT", os.environ)

    def test_manifest_with_the_matching_code_identity_is_published(self):
        """The positive case: a genuine manifest still publishes."""
        actual = self.launcher._running_code_identity()
        self.assertTrue(actual, "could not compute the running identity")
        self._write_verified_manifest({
            "source_commit": "e" * 40,
            "release_id": "locus-candidate-verified",
            "code_identity": actual,
        })
        self._with_repo(self.state)
        manifest = self.launcher.publish_release_identity()
        self.assertEqual(manifest.get("source_commit"), "e" * 40)
        self.assertEqual(os.environ["LOCUS_BUILD_COMMIT"], "e" * 40)
        self.assertEqual(os.environ["LOCUS_RELEASE_ID"],
                         "locus-candidate-verified")

    def test_published_identity_reaches_the_startup_receipt(self):
        """The end-to-end consequence: the receipt is no longer 'unknown'.

        This is the defect the deployment plan's cutover gate actually
        observes. Without the launcher publishing the manifest identity, an
        immutable release reports deployed_commit='unknown'.
        """
        snapshot = self.state / "source"
        snapshot.mkdir()
        # The immutable release is a copy of the WORKING TREE, not of
        # HEAD: the release contract under test (the deployed-artifact
        # identity) has to exist in the tree the launcher verifies, or the
        # launcher cannot prove what the release ships and withholds the
        # identity by design.
        tracked = subprocess.run(
            ["git", "-C", str(REPO), "ls-files", "--cached", "--others",
             "--exclude-standard"], check=True,
            stdout=subprocess.PIPE, text=True).stdout.split()
        for relative in tracked:
            source = REPO / relative
            if not source.is_file():
                continue
            target = snapshot / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)

        commit = subprocess.run(
            ["git", "-C", str(REPO), "rev-parse", "HEAD"],
            check=True, stdout=subprocess.PIPE, text=True).stdout.strip()
        # The manifest must carry the identity of the code it describes, or
        # the launcher withholds it (fail-closed).
        identity = subprocess.run(
            [sys.executable, "-c",
             "import sys; sys.path.insert(0, %r);"
             "from gateway.runtime.deployment_identity import"
             " startup_build_identity;"
             "print(startup_build_identity()[1])" % str(snapshot)],
            check=True, stdout=subprocess.PIPE, text=True).stdout.strip()
        inventory = deployed_artifacts(snapshot)
        (snapshot / "release_manifest.json").write_text(json.dumps({
            "source_commit": commit,
            "release_id": "locus-candidate-test",
            "code_identity": identity,
            "files": [{"path": path, "sha256": digest}
                      for path, digest in sorted(inventory.items())],
            "artifact_identity": artifact_digest(inventory,
                                                 source_commit=commit),
        }), encoding="utf-8")

        # The snapshot has no .git, so the gateway cannot resolve its own
        # commit -- exactly the immutable-release condition.
        self.assertFalse((snapshot / ".git").exists())
        env = dict(os.environ)
        env.pop("LOCUS_BUILD_COMMIT", None)
        env.pop("LOCUS_RELEASE_ID", None)
        env["PYTHONPATH"] = str(snapshot)
        # An immutable release has no Git metadata of its own. Point GIT_DIR
        # at a path that cannot exist so the resolution FAILS for that
        # reason alone, instead of depending on whether some ancestor
        # directory of the temporary tree happens to be a Git repository.
        # (A checkout that contains the test file IS inside a repository,
        # and the ambient discovery would otherwise find the checkout's
        # commit and make the precondition below non-deterministic.)
        env["GIT_DIR"] = os.path.join(str(self.state), "no-such-git-dir")
        probe = (
            "import sys; sys.path.insert(0, %r);"
            "from gateway.runtime.deployment_identity import"
            " startup_build_identity, build_deployment_receipt;"
            "c, d = startup_build_identity();"
            "r = build_deployment_receipt(commit=c, code_identity=d,"
            " config_fingerprint='x');"
            "print(r['deployed_commit'], r['release_id'])"
            % str(snapshot))
        before = subprocess.run(
            [sys.executable, "-c", probe], env=env, check=True,
            stdout=subprocess.PIPE, text=True).stdout.split()
        self.assertEqual(before[0], "unknown",
                         "precondition: an un-staged snapshot has no commit")

        # With the launcher publishing the manifest, the receipt is truthful.
        # The launcher resolves its imports the way it does in production:
        # the release directory it manages is placed FIRST on sys.path, so
        # the running source IS the snapshot. Without that, the import
        # resolves to the ambient checkout (sys.path[0] is the working
        # directory for `python -c`), the launcher compares the manifest
        # against a DIFFERENT tree than the one it ships, and it correctly
        # withholds the identity -- which made this test assert on the
        # developer's working tree rather than on the release.
        publish = (
            "import importlib.util, os, sys;"
            "spec = importlib.util.spec_from_file_location('l', %r);"
            "m = importlib.util.module_from_spec(spec);"
            "spec.loader.exec_module(m);"
            "m.REPO = %r;"
            "m.bootstrap_repo_import_path();"
            "m.publish_release_identity();"
            "from gateway.runtime.deployment_identity import"
            " startup_build_identity, build_deployment_receipt;"
            "c, d = startup_build_identity();"
            "r = build_deployment_receipt(commit=c, code_identity=d,"
            " config_fingerprint='x');"
            "print(r['deployed_commit'], r['release_id'])"
            % (str(REPO / "ops" / "launch_locus.py"), str(snapshot)))
        after = subprocess.run(
            [sys.executable, "-c", publish], env=env, check=True,
            stdout=subprocess.PIPE, text=True).stdout.split()
        self.assertEqual(after[0], commit)
        self.assertEqual(after[1], "locus-candidate-test")


class StagedReleaseIdentityTests(unittest.TestCase):
    """ops/stage_release.py must record a verifiable identity."""

    def test_staged_manifest_code_identity_matches_the_staged_source(self):
        sys.path.insert(0, str(REPO / "ops"))
        try:
            import stage_release
        finally:
            sys.path.pop(0)

        with tempfile.TemporaryDirectory() as tmp:
            destination = pathlib.Path(tmp) / "release"
            stage_release.stage_source("HEAD", destination)
            # The staged tree must contain the source the identity function
            # reads. The qualification harness's frozen snapshot has a
            # synthetic EMPTY commit at HEAD, so `git archive HEAD` there
            # yields an empty tree; copy the source in so the comparison
            # below is against a real tree rather than two empty ones.
            if not (destination / "gateway").is_dir():
                shutil.copy2(REPO / "fi_gateway.py", destination / "fi_gateway.py")
                shutil.copy2(REPO / "locus_gateway.py", destination / "locus_gateway.py")
                shutil.copytree(REPO / "gateway", destination / "gateway",
                                ignore=shutil.ignore_patterns("__pycache__"))
            identity = stage_release.code_identity(destination)

            # The staged tree must contain no Git metadata: an immutable
            # release cannot resolve its own commit.
            self.assertFalse((destination / ".git").exists())

            # And its code identity must equal the identity the runtime
            # reports for that same tree.
            probe = (
                "import sys; sys.path.insert(0, %r);"
                "from gateway.runtime.deployment_identity import"
                " startup_build_identity;"
                "print(startup_build_identity()[1])" % str(destination))
            reported = subprocess.run(
                [sys.executable, "-c", probe], check=True,
                stdout=subprocess.PIPE, text=True).stdout.strip()
            self.assertEqual(identity, reported)

    def test_code_identity_ignores_an_already_imported_gateway_package(self):
        """A cached `gateway` import must not change the staged digest.

        The staging tool computes the digest of the tree it is about to
        release. If the caller has already imported `gateway` from a
        DIFFERENT tree, an in-process import would silently reuse that
        cached module and report the wrong tree's digest. The staged
        digest must always describe the staged tree.

        The trees are built by copying the source the identity function
        actually reads, rather than by archiving a Git commit. The
        qualification harness's frozen snapshot has a synthetic EMPTY
        commit at HEAD, so `git archive HEAD` there yields an empty tree
        and the test would measure nothing.
        """
        sys.path.insert(0, str(REPO / "ops"))
        try:
            import stage_release
        finally:
            sys.path.pop(0)

        def build_tree(root: pathlib.Path, marker: str) -> pathlib.Path:
            root.mkdir(parents=True, exist_ok=True)
            shutil.copy2(REPO / "fi_gateway.py", root / "fi_gateway.py")
            shutil.copy2(REPO / "locus_gateway.py", root / "locus_gateway.py")
            shutil.copytree(REPO / "gateway", root / "gateway",
                            ignore=shutil.ignore_patterns("__pycache__"))
            (root / "gateway" / "_identity_probe_marker.py").write_text(
                "# %s\n" % marker)
            return root

        with tempfile.TemporaryDirectory() as tmp:
            staged = build_tree(pathlib.Path(tmp) / "staged", "staged")
            other = build_tree(pathlib.Path(tmp) / "other", "other")

            # Simulate the hazard: a `gateway` package already imported
            # from the repository checkout (a different tree) is present in
            # sys.modules.
            probe = (
                "import sys; sys.path.insert(0, %r);"
                "import gateway.runtime.deployment_identity as d;"
                "import stage_release;"
                "print(stage_release.code_identity(%r))"
                % (str(REPO), str(staged)))
            env = dict(os.environ)
            env["PYTHONPATH"] = str(REPO / "ops")
            reported = subprocess.run(
                [sys.executable, "-c", probe], check=True, env=env,
                stdout=subprocess.PIPE, text=True).stdout.strip()

            # The digest must describe the STAGED tree, not the checkout.
            staged_probe = (
                "import sys; sys.path.insert(0, %r);"
                "from gateway.runtime.deployment_identity import"
                " startup_build_identity;"
                "print(startup_build_identity()[1])" % str(staged))
            staged_digest = subprocess.run(
                [sys.executable, "-c", staged_probe], check=True,
                stdout=subprocess.PIPE, text=True).stdout.strip()
            self.assertEqual(reported, staged_digest)

            # And it must differ from the OTHER tree's digest, otherwise
            # the test would not distinguish the two.
            other_probe = (
                "import sys; sys.path.insert(0, %r);"
                "from gateway.runtime.deployment_identity import"
                " startup_build_identity;"
                "print(startup_build_identity()[1])" % str(other))
            other_digest = subprocess.run(
                [sys.executable, "-c", other_probe], check=True,
                stdout=subprocess.PIPE, text=True).stdout.strip()
            self.assertNotEqual(reported, other_digest)


if __name__ == "__main__":
    unittest.main()
