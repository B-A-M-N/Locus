"""Packaging contract tests for the Locus Gateway release.

These tests hold the distribution honest:

  * the gateway core imports only the standard library, and every
    third-party import in the shipped code is LAZY, so importing locus_gateway
    works on a bare CPython install;
  * the manifest ships every gateway subpackage and neither the acceptance
    harness nor the top-level test modules;
  * every third-party import is covered by an EXACT pin in the lock file;
  * the runaway_guard source dependency is pinned by version AND commit and
    can be built into a byte-reproducible wheel;
  * gateway/guard.py finds an INSTALLED runaway_guard distribution while
    keeping the local checkout candidates ahead of it.
"""

from __future__ import annotations

import ast
import hashlib
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
MANIFEST = os.path.join(REPO_ROOT, "pyproject.toml")
LOCK = os.path.join(REPO_ROOT, "requirements-lock.txt")
WHEEL_BUILDER = os.path.join(REPO_ROOT, "ops", "build_runaway_guard_wheel.py")
GUARD_MODULE = os.path.join(REPO_ROOT, "gateway", "guard.py")

LOCAL_PACKAGES = frozenset({"locus_gateway", "fi_gateway", "gateway"})

#: Third-party distributions the lock file may cover with a source pin
#: instead of an index pin.
SOURCE_DEPENDENCIES = frozenset({"runaway_guard"})


def _read(path):
    with io.open(path, encoding="utf-8") as handle:
        return handle.read()


def _tomllib():
    try:
        import tomllib
    except ImportError:  # pragma: no cover - Python below 3.11
        import tomli as tomllib
    return tomllib


def _shipped_sources():
    """Every python file that the distribution ships."""
    paths = [os.path.join(REPO_ROOT, "locus_gateway.py"),
             os.path.join(REPO_ROOT, "fi_gateway.py")]
    gateway = os.path.join(REPO_ROOT, "gateway")
    for current, dirnames, filenames in os.walk(gateway):
        dirnames[:] = [d for d in dirnames if d != "__pycache__"]
        for filename in filenames:
            if filename.endswith(".py"):
                paths.append(os.path.join(current, filename))
    return sorted(paths)


#: Modules that joined the standard library AFTER the oldest supported
#: interpreter (CPython 3.9).  Between 3.9 and 3.13 the only new
#: top-level standard-library module is tomllib (added in 3.11); it must
#: never be treated as a third-party dependency on an older interpreter.
_LATER_STDLIB_MODULES = frozenset({"tomllib"})


def _stdlib_directory_modules():
    # Fallback for CPython 3.9, where sys.stdlib_module_names does not
    # exist (it was added in 3.10).  Names the top-level modules and
    # packages this interpreter ships in its standard library directory.
    stdlib_dir = os.path.dirname(os.path.abspath(os.__file__))
    if not os.path.isdir(stdlib_dir):
        return set()
    names = set()
    for entry in os.listdir(stdlib_dir):
        if entry.endswith('.py'):
            names.add(entry[:-3])
            continue
        candidate = os.path.join(stdlib_dir, entry)
        if os.path.isdir(candidate) and os.path.isfile(
            os.path.join(candidate, '__init__.py')
        ):
            names.add(entry)
    return names


def _stdlib_module_names():
    # Every module name that is standard library on ANY supported
    # interpreter.  sys.stdlib_module_names is interpreter-relative: it
    # lists tomllib on 3.11+ but not on 3.10, so trusting it alone makes
    # the lock-file coverage check demand a pin for a standard-library
    # module on an older interpreter.  A module counts as third-party
    # only when it is absent from the union below.
    names = set(_LATER_STDLIB_MODULES)
    interpreter_names = getattr(sys, 'stdlib_module_names', None)
    if interpreter_names:
        names.update(interpreter_names)
    else:
        names.update(_stdlib_directory_modules())
    return names


def _third_party_imports(path):
    """Return (eager, lazy) top-level third-party module names.

    eager names are imported at module import time, lazy names are imported
    from inside a function or a conditional block.
    """
    stdlib = _stdlib_module_names()
    eager = set()
    lazy = set()

    def top_name(node):
        if isinstance(node, ast.Import):
            return node.names[0].name.split(".")[0]
        if isinstance(node, ast.ImportFrom):
            if node.level:
                return None
            return (node.module or "").split(".")[0]
        return None

    tree = ast.parse(_read(path), filename=path)
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        name = top_name(node)
        if not name or name in stdlib or name in LOCAL_PACKAGES:
            continue
        parent_is_module_body = any(
            node is child for parent in tree.body for child in getattr(parent, "body", [])
        )
        if parent_is_module_body:
            eager.add(name)
        else:
            lazy.add(name)
    return eager, lazy


def _lock_pins():
    """Return the exact index pins from the lock file."""
    pins = {}
    for line in _read(LOCK).splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = re.fullmatch(r"([A-Za-z0-9_.\-]+)==([0-9][A-Za-z0-9_.\-]*)", stripped)
        if match:
            pins[match.group(1)] = match.group(2)
    return pins


def _source_dependency_pins():
    """Return the source dependency pins recorded in the lock file."""
    text = _read(LOCK)
    index = text.find("SOURCE dependency")
    assert index >= 0, "the lock file has no source dependency block"
    block = text[index:]
    found = {}
    name_match = re.search(
        r"^#\s+([A-Za-z0-9_.\-]+)\s+([0-9][A-Za-z0-9_.\-]*)\s+is a shared local project",
        block, re.M)
    assert name_match is not None, "the source dependency block names no package"
    name = name_match.group(1)
    version = name_match.group(2)
    commit_match = re.search(r"^#\s+commit:\s+([0-9a-f]{40})\s*$", block, re.M)
    assert commit_match is not None, "the source dependency block records no commit"
    found[name] = {"version": version, "commit": commit_match.group(1)}
    return found


def _make_minimal_guard_package(root, marker):
    """Create a minimal runaway_guard package that the gateway can load."""
    package = os.path.join(root, "runaway_guard")
    os.makedirs(os.path.join(package, "core"))
    with io.open(os.path.join(package, "__init__.py"), "w", encoding="utf-8") as handle:
        handle.write("__version__ = '0.1.0'\nMARKER = " + repr(marker) + "\n")
    with io.open(os.path.join(package, "core", "__init__.py"), "w", encoding="utf-8") as handle:
        handle.write(
            "class GuardConfig: pass\n"
            "class NoProgressBudget: pass\n"
            "class RetryPolicy: pass\n"
            "class Effect: pass\n"
        )
    with io.open(os.path.join(package, "compat.py"), "w", encoding="utf-8") as handle:
        handle.write("class GuardBridge: pass\n")
    return package


class ManifestTests(unittest.TestCase):
    def setUp(self):
        tomllib = _tomllib()
        self.manifest = tomllib.loads(_read(MANIFEST))
        self.project = self.manifest["project"]
        self.setuptools = self.manifest["tool"]["setuptools"]

    def test_manifest_parses_and_declares_metadata(self):
        self.assertEqual(self.project["name"], "locus-gateway")
        self.assertIn("locus", self.project.get("scripts", {}))
        self.assertTrue(self.project["version"])
        self.assertTrue(self.project["requires-python"])
        self.assertEqual(self.project["readme"], "README.md")

    def test_core_dependencies_are_empty(self):
        # The core is standard library only: a deployment needs no
        # third-party distribution to import and run the gateway.
        self.assertEqual(self.project["dependencies"], [])

    def test_every_gateway_subpackage_is_shipped(self):
        gateway = os.path.join(REPO_ROOT, "gateway")
        expected = {"gateway"}
        for name in os.listdir(gateway):
            if os.path.isfile(os.path.join(gateway, name, "__init__.py")):
                expected.add("gateway." + name)
        self.assertEqual(set(self.setuptools["packages"]), expected)

    def test_harness_and_tests_are_not_shipped(self):
        self.assertNotIn("verify", self.setuptools["packages"])
        self.assertNotIn("verify", self.setuptools.get("py-modules", []))
        self.assertEqual(self.setuptools.get("py-modules"),
                         ["locus_gateway", "fi_gateway"])
        for name in self.setuptools.get("py-modules", []):
            self.assertFalse(name.startswith("test_"))

    def test_console_scripts_use_locus_with_fi_compatibility_alias(self):
        self.assertEqual(self.project["scripts"]["locus"], "gateway.runtime.entrypoint:main")
        self.assertEqual(self.project["scripts"]["fi-gateway"], "gateway.runtime.entrypoint:main")

    def test_home_shim_bootstraps_gateway_imports_from_external_cwd(self):
        script = os.path.join(REPO_ROOT, "ops", "launch_locus.py")
        program = (
            "import runpy, sys;"
            " ns=runpy.run_path(sys.argv[1]);"
            " ns['bootstrap_repo_import_path']();"
            " ns['configure_provider_limit_defaults']();"
            " from gateway.environment import gateway_env;"
            " assert gateway_env('PROVIDER_LIMITS') == ns['DEFAULT_PROVIDER_LIMITS']"
        )
        env = dict(os.environ)
        env.pop("PYTHONPATH", None)
        for name in ("LOCUS_PROVIDER_LIMITS", "FI_GW_PROVIDER_LIMITS",
                     "FI_GATEWAY_PROVIDER_LIMITS"):
            env.pop(name, None)
        with tempfile.TemporaryDirectory() as external_cwd:
            result = subprocess.run(
                [sys.executable, "-c", program, script], cwd=external_cwd,
                env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_extras_are_version_pinned(self):
        extras = self.project["optional-dependencies"]
        self.assertIn("credentials", extras)
        self.assertIn("toml", extras)
        for name, requirements in extras.items():
            if name == "all":
                continue
            for requirement in requirements:
                self.assertIn("==", requirement, requirement)


class LockFileTests(unittest.TestCase):
    def test_every_requirement_is_an_exact_pin(self):
        for line in _read(LOCK).splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            self.assertRegex(
                stripped,
                r"^[A-Za-z0-9_.\-]+==[0-9][A-Za-z0-9_.\-]*$",
                "requirement is not an exact pin: " + stripped,
            )

    def test_source_dependency_is_pinned_by_version_and_commit(self):
        deps = _source_dependency_pins()
        self.assertIn("runaway_guard", deps)
        record = deps["runaway_guard"]
        self.assertEqual(record["version"], "0.1.0")
        self.assertRegex(record["commit"], r"^[0-9a-f]{40}$")

    def test_manifest_records_the_same_source_dependency_pin(self):
        deps = _source_dependency_pins()["runaway_guard"]
        tool = self._manifest_tool_section()
        self.assertEqual(tool["runaway_guard-version"], deps["version"])
        self.assertEqual(tool["runaway_guard-commit"], deps["commit"])

    def _manifest_tool_section(self):
        tomllib = _tomllib()
        manifest = tomllib.loads(_read(MANIFEST))
        return manifest["tool"]["locus"]

    def test_every_third_party_import_is_covered(self):
        pins = _lock_pins()
        source = _source_dependency_pins()
        covered = set(pins) | set(source)
        for path in _shipped_sources():
            eager, lazy = _third_party_imports(path)
            for name in sorted(eager | lazy):
                self.assertIn(
                    name, covered,
                    "third-party import " + name + " in " +
                    os.path.relpath(path, REPO_ROOT) + " is not pinned",
                )

    def test_standard_library_modules_are_not_third_party(self):
        # The scanner must not depend on the running interpreter's own
        # view of the standard library.  sys.stdlib_module_names lists
        # tomllib on 3.11+ but not on 3.10, and it does not exist at all
        # on 3.9, so a scanner that trusted it alone would demand a
        # lock-file pin for a standard-library module.
        stdlib = _stdlib_module_names()
        self.assertIn('tomllib', stdlib)
        for name in ('ast', 'json', 'os', 'sys'):
            self.assertIn(name, stdlib)
        eager, lazy = _third_party_imports(
            os.path.join(REPO_ROOT, 'gateway', 'config.py')
        )
        self.assertNotIn('tomllib', eager | lazy)
        # TOML parsing lives in config_file.py; its compatibility import is
        # lazy so bare-CPython imports of gateway.config stay dependency-free.
        config_file_eager, config_file_lazy = _third_party_imports(
            os.path.join(REPO_ROOT, 'gateway', 'config_file.py')
        )
        self.assertNotIn('tomli', config_file_eager)
        self.assertIn('tomli', config_file_lazy)

    def test_third_party_imports_are_all_lazy(self):
        # A module level third-party import would break the standard
        # library only promise of the core.
        for path in _shipped_sources():
            eager, _ = _third_party_imports(path)
            self.assertEqual(
                eager, set(),
                "eager third-party import in " + os.path.relpath(path, REPO_ROOT),
            )

    def test_source_dependencies_are_the_declared_ones(self):
        deps = _source_dependency_pins()
        self.assertEqual(set(deps), set(SOURCE_DEPENDENCIES))


class GuardDiscoveryTests(unittest.TestCase):
    """gateway/guard.py must find an installed distribution, last."""

    def _isolated_tree(self, root):
        tree = os.path.join(root, "tree")
        package = os.path.join(tree, "gateway")
        os.makedirs(package)
        # A REGULAR package: without __init__.py the directory would be
        # only a namespace portion and the repository package would win.
        with io.open(os.path.join(package, "__init__.py"), "w", encoding="utf-8") as handle:
            handle.write("")
        shutil.copy(GUARD_MODULE, os.path.join(package, "guard.py"))
        return tree

    def _probe(self, tree, site_packages):
        env = dict(os.environ)
        env["PYTHONPATH"] = site_packages
        env["RUNAWAY_GUARD_HOME"] = ""
        env.pop("PYTHONDONTWRITEBYTECODE", None)
        program = (
            "import sys; sys.path.insert(0, sys.argv[1]);"
            " from gateway import guard;"
            " print(guard._RG_SOURCE);"
            " print(getattr(guard._RG, '__file__', ''));"
            " print(guard.GUARD_ENABLED)"
        )
        result = subprocess.run(
            [sys.executable, "-c", program, tree],
            env=env, capture_output=True, text=True, timeout=180,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = result.stdout.strip().splitlines()
        return {
            "source": lines[0] if lines else "",
            "file": lines[1] if len(lines) > 1 else "",
            "enabled": bool(lines[2]) if len(lines) > 2 else False,
        }

    def test_installed_distribution_is_found_when_no_checkout_exists(self):
        with tempfile.TemporaryDirectory() as root:
            tree = self._isolated_tree(root)
            site = os.path.join(root, "site-packages")
            _make_minimal_guard_package(site, "installed")
            result = self._probe(tree, site)
            self.assertTrue(result["enabled"], result)
            self.assertTrue(result["source"].startswith("installed:"), result)
            self.assertIn("site-packages", result["file"], result)

    def test_checkout_candidates_take_precedence_over_the_installed_copy(self):
        with tempfile.TemporaryDirectory() as root:
            tree = self._isolated_tree(root)
            site = os.path.join(root, "site-packages")
            _make_minimal_guard_package(site, "installed")
            # A sibling checkout next to the tree: the second candidate.
            sibling = os.path.join(root, "runaway_guard")
            _make_minimal_guard_package(sibling, "checkout")
            result = self._probe(tree, site)
            self.assertTrue(result["enabled"], result)
            self.assertTrue(result["source"].startswith("checkout:"), result)
            # The sibling checkout won, not the installed copy.
            self.assertTrue(result["file"].startswith(os.path.join(root, "runaway_guard")),
                            result)
            self.assertNotIn("site-packages", result["file"], result)

    def test_repository_copy_still_resolves_the_local_checkout(self):
        # The ordinary development arrangement must keep working.
        sys.path.insert(0, REPO_ROOT)
        try:
            from gateway import guard  # noqa: PLC0415 - deliberate late import
        finally:
            sys.path.remove(REPO_ROOT)
        if guard._RG is None:
            self.skipTest("no runaway_guard checkout is available on this host")
        self.assertTrue(guard._RG_SOURCE.startswith("checkout:"), guard._RG_SOURCE)


class WheelBuilderTests(unittest.TestCase):
    """The source dependency must be buildable into a reproducible wheel."""

    def _build(self, source, outdir, commit="", expect_failure=False):
        command = [
            sys.executable, WHEEL_BUILDER,
            "--source", source,
            "--outdir", outdir,
        ]
        if commit:
            command += ["--commit", commit]
        result = subprocess.run(
            command, capture_output=True, text=True, cwd=REPO_ROOT, timeout=300)
        if expect_failure:
            self.assertNotEqual(result.returncode, 0, result.stdout)
            return result
        self.assertEqual(result.returncode, 0, result.stderr)
        return result

    def test_wheel_is_reproducible_and_well_formed(self):
        with tempfile.TemporaryDirectory() as root:
            source = os.path.join(root, "checkout")
            os.makedirs(source)
            _make_minimal_guard_package(source, "reproducible")
            first = os.path.join(root, "out1")
            second = os.path.join(root, "out2")
            self._build(source, first)
            self._build(source, second)
            wheel = os.path.join(first, "runaway_guard-0.1.0-py3-none-any.whl")
            twin = os.path.join(second, "runaway_guard-0.1.0-py3-none-any.whl")
            self.assertTrue(os.path.isfile(wheel))
            self.assertTrue(os.path.isfile(twin))
            with open(wheel, "rb") as handle:
                digest = hashlib.sha256(handle.read()).hexdigest()
            with open(twin, "rb") as handle:
                twin_digest = hashlib.sha256(handle.read()).hexdigest()
            self.assertEqual(digest, twin_digest, "the wheel is not reproducible")

            with zipfile.ZipFile(wheel) as archive:
                names = archive.namelist()
                self.assertIn("runaway_guard/__init__.py", names)
                self.assertIn("runaway_guard-0.1.0.dist-info/METADATA", names)
                self.assertIn("runaway_guard-0.1.0.dist-info/WHEEL", names)
                self.assertIn("runaway_guard-0.1.0.dist-info/RECORD", names)
                for name in names:
                    self.assertNotIn("__pycache__", name)
                metadata = archive.read(
                    "runaway_guard-0.1.0.dist-info/METADATA").decode("utf-8")
                self.assertIn("Name: runaway_guard", metadata)
                self.assertIn("Version: 0.1.0", metadata)

    def test_wheel_installs_and_the_gateway_finds_it(self):
        with tempfile.TemporaryDirectory() as root:
            source = os.path.join(root, "checkout")
            os.makedirs(source)
            _make_minimal_guard_package(source, "installed-from-wheel")
            outdir = os.path.join(root, "dist")
            self._build(source, outdir)
            wheel = os.path.join(outdir, "runaway_guard-0.1.0-py3-none-any.whl")

            # Unpack the wheel the way an installer would lay it out.
            site = os.path.join(root, "site-packages")
            os.makedirs(site)
            with zipfile.ZipFile(wheel) as archive:
                archive.extractall(site)

            tree = os.path.join(root, "tree")
            package = os.path.join(tree, "gateway")
            os.makedirs(package)
            with io.open(os.path.join(package, "__init__.py"), "w", encoding="utf-8") as handle:
                handle.write("")
            shutil.copy(GUARD_MODULE, os.path.join(package, "guard.py"))

            env = dict(os.environ)
            env["PYTHONPATH"] = site
            env["RUNAWAY_GUARD_HOME"] = ""
            env.pop("PYTHONDONTWRITEBYTECODE", None)
            program = (
                "import sys; sys.path.insert(0, sys.argv[1]);"
                " from gateway import guard;"
                " print(guard._RG_SOURCE);"
                " print(getattr(guard._RG, 'MARKER', ''));"
                " print(guard.GUARD_ENABLED)"
            )
            result = subprocess.run(
                [sys.executable, "-c", program, tree],
                env=env, capture_output=True, text=True, timeout=180)
            self.assertEqual(result.returncode, 0, result.stderr)
            lines = result.stdout.strip().splitlines()
            self.assertTrue(lines[0].startswith("installed:"), result.stdout)
            self.assertEqual(lines[1], "installed-from-wheel", result.stdout)
            self.assertEqual(lines[2], "True", result.stdout)

    def _builder(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "fi_gateway_wheel_builder", WHEEL_BUILDER)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def test_commit_pin_is_verified_against_the_checkout_head(self):
        # The verification logic is exercised directly so the test does not
        # depend on the host git configuration or on any operator identity.
        builder = self._builder()
        head = "b" * 40
        original = builder.head_commit
        builder.head_commit = lambda source: head
        try:
            with tempfile.TemporaryDirectory() as root:
                source = os.path.join(root, "checkout")
                os.makedirs(source)
                _make_minimal_guard_package(source, "pinned")
                # A matching pin builds.
                path, digest = builder.build_wheel(
                    source, os.path.join(root, "out"), commit=head)
                self.assertTrue(os.path.isfile(path))
                self.assertRegex(digest, r"^[0-9a-f]{64}$")
                # A mismatching pin is refused and names both commits.
                with self.assertRaises(SystemExit) as caught:
                    builder.build_wheel(
                        source, os.path.join(root, "out2"), commit="0" * 40)
                message = str(caught.exception)
                self.assertIn("does not match the pinned commit", message)
                self.assertIn(head, message)
        finally:
            builder.head_commit = original

    def test_an_unverifiable_pin_fails_closed_unless_escaped(self):
        builder = self._builder()
        original = builder.head_commit
        builder.head_commit = lambda source: None
        try:
            with tempfile.TemporaryDirectory() as root:
                source = os.path.join(root, "checkout")
                os.makedirs(source)
                _make_minimal_guard_package(source, "unverifiable")
                with self.assertRaises(SystemExit) as caught:
                    builder.build_wheel(
                        source, os.path.join(root, "out"), commit="a" * 40)
                self.assertIn("cannot be verified", str(caught.exception))
                # The explicit escape hatch builds it anyway.
                path, digest = builder.build_wheel(
                    source, os.path.join(root, "out2"), commit="a" * 40,
                    allow_unverifiable_commit=True)
                self.assertTrue(os.path.isfile(path))
        finally:
            builder.head_commit = original

    def test_head_commit_reads_a_real_checkout(self):
        builder = self._builder()
        head = builder.head_commit(REPO_ROOT)
        if head is None:
            self.skipTest("this repository has no readable git HEAD")
        self.assertRegex(head, r"^[0-9a-f]{40}$")


    def test_a_source_without_the_package_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            empty = os.path.join(root, "empty")
            os.makedirs(empty)
            result = self._build(empty, os.path.join(root, "out"),
                                 expect_failure=True)
            self.assertIn("runaway_guard", (result.stderr + result.stdout))


if __name__ == "__main__":
    unittest.main()
