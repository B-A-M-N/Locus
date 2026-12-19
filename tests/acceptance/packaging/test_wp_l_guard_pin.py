"""WP-L regression: installed runaway_guard pin must survive a benign
source-checkout discovery while still hard-failing on a genuine mismatch.

The ``pinned-runaway-guard-installed`` smoke check (ops/smoke_installed.py::
``check_runaway_guard``) exists to prove that the INSTALLED guarded wheel is the
pinned commit and that the gateway runs that guard. Historically it asserted
that the LOADED runaway_guard module file *path* equals the installed
distribution's path. In the candidate qualification the harness runs the smoke
with ``RUNAWAY_GUARD_HOME`` set and with the frozen snapshot sitting as a sibling
of the unpacked guard wheel source, so ``gateway/guard.py`` resolves the guard to
a source checkout instead of the venv site-packages copy. That difference in
file *path* is a discovery-precedence fact of guard.py -- not a packaging
defect -- so it must not fail the gate.

The check now compares IDENTITY (version + byte-identical source tree), not just
the file path, and only fails loudly when the loaded guard's version or source
tree genuinely differs from the installed distribution. These cases prove:

  * a benign source-checkout discovery (same version + same tree) is reported
    honestly as a PASS, not a hard failure;          (fails on the pre-fix code)
  * a genuine version or source mismatch still hard-fails and is reported with
    the loaded-vs-installed divergence.

This is a FAST test: it loads the real smoke module under stubbed package
imports and drives ``check_runaway_guard`` directly -- no wheel build, no
venv, no installed runaway_guard distribution required.
"""
import importlib.util
import os
import sys
import sysconfig
import tempfile
import types
import unittest
from unittest import mock


def _fake_package_dir(sources):
    """Write {rel_path: bytes} into a throwaway dir; return the dir path."""
    d = tempfile.mkdtemp(prefix="rg-pin-")
    for rel, data in sources.items():
        full = os.path.join(d, rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "wb") as fh:
            fh.write(data)
    return d


_SOURCE = {
    "runaway_guard/__init__.py": b"__version__ = '0.1.0'\n",
    "runaway_guard/core/__init__.py": b"# core\n",
    "runaway_guard/core/fuse.py": b"def fuse():\n    return 0\n",
}
# A *different* guard (different version and different tree bytes).
_MISMATCH_SOURCE = {
    "runaway_guard/__init__.py": b"__version__ = '0.9.0'\n",
    "runaway_guard/core/__init__.py": b"# core v2\n",
    "runaway_guard/core/fuse.py": b"def fuse():\n    return 99\n",
}


def _load_smoke(guard_source="checkout:/src/runaway_guard"):
    """Import the real ops/smoke_installed.py under stubbed package imports.

    The smoke hard-refuses to run unless the ``gateway`` it imports resolves to
    the active interpreter's site-packages, so we fabricate a ``gateway``
    package whose ``__file__`` lives inside the real purelib and stub the rest
    of the gateway surface it pulls in. This lets the regression exercise the
    actual ``check_runaway_guard`` without a wheel being installed.
    """
    purelib = sysconfig.get_paths()["purelib"]

    def _make(name, attrs):
        m = types.ModuleType(name)
        m.__path__ = []
        for k, v in attrs.items():
            setattr(m, k, v)
        return m

    gateway = types.ModuleType("gateway")
    gateway.__file__ = os.path.join(purelib, "gateway", "__init__.py")
    guard = _make("gateway.guard", {"GUARD_ENABLED": True,
                                    "_RG_SOURCE": guard_source})
    config = _make("gateway.config", {"ClientCredential": object,
                                      "GatewayConfig": object,
                                      "RouteContext": object})
    admission = _make("gateway.admission", {"AdmissionController": object})
    mgr = _make("gateway.credentials.manager", {"CredentialManager": object})
    store = _make("gateway.credentials.store",
                  {"MemoryCredentialStore": object})
    sec = _make("gateway.security", {"PrincipalResolver": object})
    locus = _make("locus_gateway", {"GatewayHandler": object})

    stub_modules = {
        "gateway": gateway,
        "gateway.guard": guard,
        "gateway.config": config,
        "gateway.admission": admission,
        "gateway.credentials": _make("gateway.credentials", {}),
        "gateway.credentials.manager": mgr,
        "gateway.credentials.store": store,
        "gateway.security": sec,
        "locus_gateway": locus,
    }
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
    smoke_path = os.path.join(repo_root, "ops", "smoke_installed.py")

    saved = {}
    for name, mod in stub_modules.items():
        saved[name] = sys.modules.get(name)
        sys.modules[name] = mod
    try:
        spec = importlib.util.spec_from_file_location(
            "wp_l_smoke_under_test", smoke_path)
        if spec is None or spec.loader is None:
            raise ImportError("could not load %s" % smoke_path)
        smoke = importlib.util.module_from_spec(spec)
        sys.modules["wp_l_smoke_under_test"] = smoke
        spec.loader.exec_module(smoke)
        return smoke
    finally:
        for name, mod in stub_modules.items():
            if saved[name] is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = saved[name]


class _FakeDistribution:
    def __init__(self, version, init_path, commit):
        self.version = version
        self._init_path = init_path
        self.metadata = {"Source-Commit": commit}

    def locate_file(self, rel):
        assert rel == "runaway_guard/__init__.py"
        return self._init_path


class RunawayGuardPinTest(unittest.TestCase):
    def setUp(self):
        self.smoke = _load_smoke()
        self.addCleanup(self._cleanup)

    def _cleanup(self):
        pass

    def _run_check(self, installed_dir, loaded_file, loaded_dir,
                   loaded_version="0.1.0", commit="a" * 40, guard_source="checkout:/src/runaway_guard"):
        smoke = self.smoke
        installed_init = os.path.join(installed_dir, "runaway_guard",
                                      "__init__.py")
        fake_dist = _FakeDistribution("0.1.0", installed_init, commit)
        if loaded_dir is None:
            loaded = types.SimpleNamespace(__file__=loaded_file,
                                           __version__=loaded_version)
        else:
            loaded = types.SimpleNamespace(__file__=loaded_file,
                                           __version__=loaded_version)
        smoke.RESULTS.clear()
        with mock.patch("importlib.metadata.distribution",
                        return_value=fake_dist), \
                mock.patch.dict(sys.modules, {"runaway_guard": loaded}), \
                mock.patch.object(smoke, "GUARD_ENABLED", True), \
                mock.patch.object(smoke, "_RG_SOURCE", guard_source):
            ok = smoke.check_runaway_guard(expected_commit=commit)
        result = smoke.RESULTS[-1]
        return ok, result

    def test_installed_copy_path_match_passes(self):
        """The deployment contract: loaded module path == installed path."""
        installed = _fake_package_dir(_SOURCE)
        committed = os.path.join(installed, "runaway_guard", "__init__.py")
        ok, result = self._run_check(installed, committed, None)
        self.assertTrue(ok)
        self.assertTrue(result[1])
        self.assertIn("path match", result[2])

    def test_benign_checkout_discovery_is_honest_pass(self):
        """Different copy (source checkout via RUNAWAY_GUARD_HOME/sibling) but
        same version and byte-identical source tree must PASS, not hard-fail,
        and the report must name the discovery source."""
        installed = _fake_package_dir(_SOURCE)
        loaded_dir = _fake_package_dir(_SOURCE)   # same bytes, different path
        loaded_file = os.path.join(loaded_dir, "runaway_guard", "__init__.py")
        ok, result = self._run_check(
            installed, loaded_file, loaded_dir,
            guard_source="checkout:/opt/runaway_guard")
        self.assertTrue(
            ok, "benign source-checkout discovery must not hard-fail")
        self.assertTrue(result[1])
        self.assertIn("DIFFERENT COPY", result[2])
        self.assertIn("checkout:/opt/runaway_guard", result[2])
        self.assertIn("byte-identical", result[2])

    def test_genuine_version_mismatch_still_hard_fails(self):
        """Loaded guard at a different VERSION must fail loudly with the
        loaded-vs-installed divergence named."""
        installed = _fake_package_dir(_SOURCE)
        loaded_dir = _fake_package_dir(_SOURCE)   # loaded tree == installed
        loaded_file = os.path.join(loaded_dir, "runaway_guard", "__init__.py")
        ok, result = self._run_check(
            installed, loaded_file, loaded_dir, loaded_version="0.9.0",
            guard_source="checkout:/opt/runaway_guard")
        self.assertFalse(ok)
        self.assertFalse(result[1])
        self.assertIn("loaded=%r installed=%r" % ("0.9.0", "0.1.0"), result[2])

    def test_genuine_source_mismatch_still_hard_fails(self):
        """Loaded guard at a different COMMIT (different source tree) must fail
        loudly even when the version string happens to match."""
        installed = _fake_package_dir(_SOURCE)
        loaded_dir = _fake_package_dir(_MISMATCH_SOURCE)  # different code
        loaded_file = os.path.join(loaded_dir, "runaway_guard", "__init__.py")
        ok, result = self._run_check(
            installed, loaded_file, loaded_dir, loaded_version="0.1.0",
            guard_source="checkout:/opt/runaway_guard")
        self.assertFalse(ok)
        self.assertFalse(result[1])
        self.assertIn("source tree differs", result[2])

    def test_wrong_installed_commit_still_hard_fails(self):
        """The INSTALLED distribution itself must be the pinned commit."""
        installed = _fake_package_dir(_SOURCE)
        committed = os.path.join(installed, "runaway_guard", "__init__.py")
        smoke = self.smoke
        fake_dist = _FakeDistribution("0.1.0", committed, "b" * 40)
        loaded = types.SimpleNamespace(__file__=committed, __version__="0.1.0")
        smoke.RESULTS.clear()
        with mock.patch("importlib.metadata.distribution",
                        return_value=fake_dist), \
                mock.patch.dict(sys.modules, {"runaway_guard": loaded}), \
                mock.patch.object(smoke, "GUARD_ENABLED", True), \
                mock.patch.object(smoke, "_RG_SOURCE", "installed:" + committed):
            ok = smoke.check_runaway_guard(expected_commit="a" * 40)
        self.assertFalse(ok)
        self.assertIn("does not match the frozen pin", smoke.RESULTS[-1][2])


if __name__ == "__main__":
    unittest.main()
