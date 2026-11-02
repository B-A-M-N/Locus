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
import subprocess
import sys
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parent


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

    def _with_repo(self, path):
        """Point the launcher's REPO at a temporary tree."""
        original = self.launcher.REPO
        self.launcher.REPO = str(path)
        self.addCleanup(lambda: setattr(self.launcher, "REPO", original))

    def test_manifest_identity_is_published_to_the_environment(self):
        self._write_manifest({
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
        self._write_manifest({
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

    def test_published_identity_reaches_the_startup_receipt(self):
        """The end-to-end consequence: the receipt is no longer 'unknown'.

        This is the defect the deployment plan's cutover gate actually
        observes. Without the launcher publishing the manifest identity, an
        immutable release reports deployed_commit='unknown'.
        """
        snapshot = self.state / "source"
        snapshot.mkdir()
        archive = subprocess.run(
            ["git", "archive", "--format=tar", "HEAD"],
            cwd=str(REPO), check=True, stdout=subprocess.PIPE).stdout
        with tempfile.TemporaryDirectory() as tmp:
            tar_path = pathlib.Path(tmp) / "s.tar"
            tar_path.write_bytes(archive)
            subprocess.run(["tar", "-xf", str(tar_path), "-C", str(snapshot)],
                           check=True)

        commit = subprocess.run(
            ["git", "-C", str(REPO), "rev-parse", "HEAD"],
            check=True, stdout=subprocess.PIPE, text=True).stdout.strip()
        (snapshot / "release_manifest.json").write_text(json.dumps({
            "source_commit": commit,
            "release_id": "locus-candidate-test",
        }), encoding="utf-8")

        # The snapshot has no .git, so the gateway cannot resolve its own
        # commit -- exactly the immutable-release condition.
        self.assertFalse((snapshot / ".git").exists())
        env = dict(os.environ)
        env.pop("LOCUS_BUILD_COMMIT", None)
        env.pop("LOCUS_RELEASE_ID", None)
        env["PYTHONPATH"] = str(snapshot)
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
        publish = (
            "import importlib.util, os, sys;"
            "spec = importlib.util.spec_from_file_location('l', %r);"
            "m = importlib.util.module_from_spec(spec);"
            "spec.loader.exec_module(m);"
            "m.REPO = %r;"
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


if __name__ == "__main__":
    unittest.main()
