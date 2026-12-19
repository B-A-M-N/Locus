"""Regression coverage for the configuration drift check.

The check must FAIL when a gateway setting is read but never documented,
and must PASS when the same setting is documented. A check that cannot
detect drift is worse than no check.
"""

import importlib.util
import pathlib
import shutil
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[3]


def _load_checker():
    spec = importlib.util.spec_from_file_location(
        "verify_documentation", REPO / "ops" / "verify_documentation.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ConfigurationDriftTests(unittest.TestCase):
    """The drift check reads the real tree; these tests use a scratch copy."""

    def setUp(self):
        self.state = pathlib.Path(tempfile.mkdtemp(prefix="locus-drift-"))
        self.addCleanup(shutil.rmtree, self.state, ignore_errors=True)
        self.scratch = self.state / "repo"
        (self.scratch / "ops").mkdir(parents=True)
        (self.scratch / "gateway").mkdir(parents=True)
        (self.scratch / "README.md").write_text(
            "# scratch\n\n| `LOCUS_DOCUMENTED_ONE` | 1 | documented |\n")
        shutil.copy2(REPO / "ops" / "verify_documentation.py",
                     self.scratch / "ops" / "verify_documentation.py")

    def _run_check(self):
        module = _load_checker()
        module.REPO = self.scratch
        undocumented_gateway, undocumented_tooling = module.analyze()
        return undocumented_gateway, undocumented_tooling

    def test_undocumented_gateway_setting_is_detected(self):
        (self.scratch / "gateway" / "reader.py").write_text(
            "import os\n"
            "def value():\n"
            "    return os.environ.get('LOCUS_UNDOCUMENTED_SETTING', '')\n")
        undocumented_gateway, _ = self._run_check()
        self.assertIn("LOCUS_UNDOCUMENTED_SETTING", undocumented_gateway)

    def test_documented_gateway_setting_is_not_reported(self):
        (self.scratch / "gateway" / "reader.py").write_text(
            "import os\n"
            "def value():\n"
            "    return os.environ.get('LOCUS_DOCUMENTED_ONE', '')\n")
        undocumented_gateway, _ = self._run_check()
        self.assertNotIn("LOCUS_DOCUMENTED_ONE", undocumented_gateway)

    def test_legacy_alias_counts_as_documented_via_canonical_name(self):
        """A legacy alias accepted by the canonical-first resolver is fine."""
        (self.scratch / "gateway" / "reader.py").write_text(
            "import os\n"
            "def value():\n"
            "    return os.environ.get('FI_GW_DOCUMENTED_ONE', '')\n")
        undocumented_gateway, _ = self._run_check()
        self.assertNotIn("FI_GW_DOCUMENTED_ONE", undocumented_gateway)

    def test_tooling_settings_are_informational_not_gateway_defects(self):
        """A setting read only by the repo's own harness is not a defect."""
        (self.scratch / "ops" / "harness.py").write_text(
            "import os\n"
            "def value():\n"
            "    return os.environ.get('LOCUS_HARNESS_ONLY', '')\n")
        undocumented_gateway, undocumented_tooling = self._run_check()
        self.assertNotIn("LOCUS_HARNESS_ONLY", undocumented_gateway)
        self.assertIn("LOCUS_HARNESS_ONLY", undocumented_tooling)

    def test_resolver_reads_are_detected(self):
        """`gateway_env()` is the PRIMARY reader and must be scanned.

        The gateway reads most of its settings through `gateway_env()`,
        which accepts a bare SUFFIX that resolves to `LOCUS_<SUFFIX>`.
        A check that only scanned raw `os.environ` reads would report
        "no undocumented gateway settings" while the majority of the
        gateway's settings were invisible to it.
        """
        (self.scratch / "gateway" / "reader.py").write_text(
            "from gateway.environment import gateway_env\n"
            "def value():\n"
            "    return gateway_env('UNDOCUMENTED_VIA_RESOLVER', '')\n")
        undocumented_gateway, _ = self._run_check()
        self.assertIn("LOCUS_UNDOCUMENTED_VIA_RESOLVER", undocumented_gateway)

    def test_resolver_read_with_a_full_canonical_name_is_detected(self):
        (self.scratch / "gateway" / "reader.py").write_text(
            "from gateway.environment import gateway_env\n"
            "def value():\n"
            "    return gateway_env('LOCUS_FULL_NAME_SETTING', '')\n")
        undocumented_gateway, _ = self._run_check()
        self.assertIn("LOCUS_FULL_NAME_SETTING", undocumented_gateway)

    def test_resolver_read_is_not_reported_twice(self):
        """A setting read by both a raw and a resolver read is one setting."""
        (self.scratch / "gateway" / "reader.py").write_text(
            "import os\n"
            "from gateway.environment import gateway_env\n"
            "def a():\n"
            "    return os.environ.get('LOCUS_SHARED_READ', '')\n"
            "def b():\n"
            "    return gateway_env('SHARED_READ', '')\n")
        undocumented_gateway, _ = self._run_check()
        self.assertEqual(list(undocumented_gateway), ["LOCUS_SHARED_READ"])

    def test_test_files_are_not_scanned(self):
        """Test-only reads must not create a documentation obligation."""
        (self.scratch / "gateway" / "test_reader.py").write_text(
            "import os\n"
            "def value():\n"
            "    return os.environ.get('LOCUS_TEST_ONLY_SETTING', '')\n")
        undocumented_gateway, _ = self._run_check()
        self.assertNotIn("LOCUS_TEST_ONLY_SETTING", undocumented_gateway)


class RealTreeTests(unittest.TestCase):
    """The repository's own settings must be documented."""

    def test_current_tree_has_no_undocumented_gateway_settings(self):
        module = _load_checker()
        undocumented_gateway, _ = module.analyze()
        self.assertEqual(
            undocumented_gateway, {},
            "gateway settings are read but never documented: %s"
            % sorted(undocumented_gateway))

    def test_documented_default_matches_the_code_default(self):
        """A documented default must be the default the code applies.

        The drift check only proves a setting is MENTIONED. It cannot
        tell that the documented default is the real one. A README that
        claims `LOCUS_PROVIDER_LIMITS` defaults to
        `freeinference=96,...` while the code reads it with a default of
        "" is a false claim that misleads an operator sizing their
        provider ceilings.
        """
        module = _load_checker()
        readme = (REPO / "README.md").read_text(errors="replace")
        code_defaults = module.code_defaults()

        checked = 0
        mismatches = []
        for name, code_default in sorted(code_defaults.items()):
            documented = module.documented_default(readme, name)
            if documented is None:
                continue
            checked += 1
            if not module.defaults_agree(documented, code_default):
                mismatches.append((name, documented, code_default))

        self.assertGreater(checked, 40, "too few settings checked to be useful")
        self.assertEqual(
            mismatches, [],
            "README documents a default the code does not apply: %s"
            % mismatches)

    def test_an_inherited_default_is_not_documented_as_unset(self):
        """A setting that inherits another setting's default has a value.

        ``LOCUS_COOLDOWN_MAX_SECONDS`` is read as
        ``gateway_env("LOCUS_COOLDOWN_MAX_SECONDS",
        gateway_env("LOCUS_COOLDOWN_MAX", "120"))``. When it is unset the
        code applies 120 -- the parent's default -- so documenting it as
        "(unset)" states the opposite of what an operator would get.
        """
        module = _load_checker()
        readme = (REPO / "README.md").read_text(errors="replace")
        defaults = module.code_defaults()

        self.assertIn("LOCUS_COOLDOWN_MAX_SECONDS", defaults)
        self.assertEqual(defaults["LOCUS_COOLDOWN_MAX_SECONDS"], "120")

        documented = module.documented_default(
            readme, "LOCUS_COOLDOWN_MAX_SECONDS")
        self.assertIsNotNone(documented)
        self.assertTrue(
            module.defaults_agree(
                documented, defaults["LOCUS_COOLDOWN_MAX_SECONDS"]),
            "LOCUS_COOLDOWN_MAX_SECONDS is documented as %r but the code "
            "applies %r" % (documented, defaults["LOCUS_COOLDOWN_MAX_SECONDS"]))


if __name__ == "__main__":
    unittest.main()
