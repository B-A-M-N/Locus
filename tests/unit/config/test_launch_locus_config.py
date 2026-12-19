"""Launcher config preflight regressions."""

from __future__ import annotations

import importlib.util
import builtins
import os
import sys
import tempfile
import unittest
from unittest import mock


ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def _load_launcher():
    spec = importlib.util.spec_from_file_location(
        "launch_locus_config_test", os.path.join(ROOT, "ops", "launch_locus.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class LauncherConfigPreflightTests(unittest.TestCase):
    def setUp(self):
        self.launcher = _load_launcher()
        self.tempdir = tempfile.TemporaryDirectory(prefix="locus-launch-config-")
        self.addCleanup(self.tempdir.cleanup)
        self.original_path = list(sys.path)
        self.addCleanup(setattr, sys, "path", self.original_path)

    def _write_config(self, name: str, content: str) -> str:
        path = os.path.join(self.tempdir.name, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(content)
        return path

    def _trusted_state_validation(self):
        original = self.launcher._validate_state_path
        return mock.patch.object(
            self.launcher, "_validate_state_path",
            side_effect=lambda path: original(
                path, trusted_root=self.tempdir.name))

    def test_state_directory_supports_private_service_state_override(self):
        state = os.path.join(self.tempdir.name, "service-state")
        os.mkdir(state, 0o750)
        with self._trusted_state_validation(), \
                mock.patch.dict(os.environ, {"LOCUS_STATE_DIR": state},
                                clear=True):
            self.assertEqual(self.launcher.state_directory(), state)
        self.assertEqual(os.stat(state).st_mode & 0o777, 0o700)

    def test_state_directory_override_requires_absolute_path(self):
        with mock.patch.dict(os.environ, {"LOCUS_STATE_DIR": "relative/state"},
                             clear=True):
            with self.assertRaisesRegex(RuntimeError, "absolute path"):
                self.launcher.state_directory()

    def test_state_directory_override_requires_service_managed_parent(self):
        state = os.path.join(self.tempdir.name, "not-created", "state")
        with self._trusted_state_validation(), \
                mock.patch.dict(os.environ, {"LOCUS_STATE_DIR": state},
                                clear=True):
            with self.assertRaisesRegex(RuntimeError, "provision it with the service unit"):
                self.launcher.state_directory()
        self.assertFalse(os.path.exists(os.path.dirname(state)))

    def test_state_directory_read_only_resolution_preserves_legacy_selection(self):
        home = os.path.join(self.tempdir.name, "home")
        os.makedirs(os.path.join(home, ".fi-gateway"))
        state = os.path.join(home, ".local", "state", "locus")
        with mock.patch.dict(os.environ, {"HOME": home}, clear=True):
            self.assertEqual(
                self.launcher.state_directory(create=False),
                os.path.join(home, ".fi-gateway"))
        self.assertFalse(os.path.exists(state))

        with mock.patch.dict(os.environ, {"HOME": home}, clear=True):
            legacy = os.path.join(home, ".fi-gateway")
            os.rmdir(legacy)
            self.assertEqual(self.launcher.state_directory(create=False), state)
        self.assertFalse(os.path.exists(state))

    def test_launcher_initializes_state_with_missing_home_under_service_root(self):
        import gateway.runtime.entrypoint as entrypoint

        state = os.path.join(self.tempdir.name, "service-state")
        os.mkdir(state, 0o700)
        captured = {}

        def gateway_main(args=None):
            captured["args"] = list(args or [])

        absent_home_paths = (
            "/nonexistent/.local/state/locus",
            "/nonexistent/.local/state/fi-gateway/credentials",
            "/nonexistent/.config/locus",
        )
        before = tuple(os.path.exists(path) for path in absent_home_paths)
        with self._trusted_state_validation(), \
                mock.patch.dict(os.environ, {
                    "HOME": "/nonexistent",
                    "LOCUS_STATE_DIR": state,
                    "LOCUS_CONFIG_DIR": os.path.join(self.tempdir.name, "config"),
                    "LOCUS_RUNTIME_DIR": os.path.join(self.tempdir.name, "runtime"),
                }, clear=True), \
                mock.patch.object(self.launcher, "bootstrap_repo_import_path"), \
                mock.patch.object(self.launcher, "publish_release_identity", return_value={}), \
                mock.patch.object(self.launcher, "load_keys", return_value=[]), \
                mock.patch.object(self.launcher, "configure_provider_limit_defaults"), \
                mock.patch.object(self.launcher, "configure_retry_safety_default"), \
                mock.patch.object(self.launcher, "configure_route_defaults"), \
                mock.patch.object(self.launcher, "configured_provider_key_environments",
                                  return_value=([], False)), \
                mock.patch.object(self.launcher.os, "chdir"), \
                mock.patch.object(entrypoint, "main", gateway_main), \
                mock.patch.object(sys, "argv", ["locus"]):
            self.launcher.main()

        self.assertEqual(captured["args"], [])
        self.assertTrue(os.path.isfile(os.path.join(state, "status_secret")))
        self.assertTrue(os.path.isfile(os.path.join(state, "client_secret")))
        self.assertEqual(tuple(os.path.exists(path) for path in absent_home_paths), before)

    def test_state_directory_override_rejects_symlink(self):
        target = os.path.join(self.tempdir.name, "target-state")
        os.mkdir(target, 0o700)
        link = os.path.join(self.tempdir.name, "linked-state")
        os.symlink(target, link)
        with self._trusted_state_validation(), \
                mock.patch.dict(os.environ, {"LOCUS_STATE_DIR": link},
                                clear=True):
            with self.assertRaisesRegex(RuntimeError, "unsafe path component"):
                self.launcher.state_directory()

    def test_state_directory_override_rejects_symlink_parent(self):
        target = os.path.join(self.tempdir.name, "target-parent")
        os.mkdir(target, 0o700)
        link = os.path.join(self.tempdir.name, "linked-parent")
        os.symlink(target, link)
        with self._trusted_state_validation(), \
                mock.patch.dict(os.environ,
                                {"LOCUS_STATE_DIR": os.path.join(link, "state")},
                                clear=True):
            with self.assertRaisesRegex(RuntimeError, "unsafe path component"):
                self.launcher.state_directory()

    def test_state_directory_override_rejects_writable_parent(self):
        parent = os.path.join(self.tempdir.name, "writable-parent")
        os.mkdir(parent, 0o700)
        os.chmod(parent, 0o777)
        try:
            with self._trusted_state_validation(), \
                    mock.patch.dict(os.environ,
                                    {"LOCUS_STATE_DIR": os.path.join(parent, "state")},
                                    clear=True):
                with self.assertRaisesRegex(RuntimeError, "writable parent"):
                    self.launcher.state_directory()
        finally:
            os.chmod(parent, 0o700)

    def test_state_directory_override_rejects_wrong_owner(self):
        state = os.path.join(self.tempdir.name, "wrong-owner")
        os.mkdir(state, 0o700)
        configured_uid = os.geteuid() + 1
        with self._trusted_state_validation(), \
                mock.patch.dict(os.environ, {"LOCUS_STATE_DIR": state},
                                clear=True), \
                mock.patch.object(self.launcher.os, "geteuid",
                                  return_value=configured_uid):
            with self.assertRaisesRegex(RuntimeError, "owned by the service user"):
                self.launcher.state_directory()

    def _run_launcher(self, argv, env):
        """Run launcher main with startup side effects replaced by spies."""
        import gateway.runtime.entrypoint as entrypoint

        captured = {}

        def fake_gateway_main(forwarded_args=None):
            captured["argv"] = list(forwarded_args or [])

        patches = (
            mock.patch.object(self.launcher, "bootstrap_repo_import_path"),
            mock.patch.object(self.launcher, "publish_release_identity",
                              return_value={}),
            mock.patch.object(self.launcher, "load_keys", return_value=[]),
            mock.patch.object(self.launcher, "configure_provider_limit_defaults"),
            mock.patch.object(self.launcher, "configure_retry_safety_default"),
            mock.patch.object(self.launcher, "configure_route_defaults"),
            mock.patch.object(self.launcher,
                              "configured_provider_key_environments",
                              return_value=([], False)),
            mock.patch.object(self.launcher, "state_directory",
                              return_value=self.tempdir.name),
            mock.patch.object(self.launcher, "load_or_create_status_secret"),
            mock.patch.object(self.launcher,
                              "configure_client_credential_default",
                              return_value=False),
            mock.patch.object(self.launcher.os, "chdir"),
            mock.patch.object(entrypoint, "main", fake_gateway_main),
            mock.patch.object(sys, "argv", argv),
            mock.patch.dict(os.environ, env, clear=True),
        )
        from contextlib import ExitStack
        with ExitStack() as stack:
            for patcher in patches:
                stack.enter_context(patcher)
            self.launcher.main()
        return captured["argv"]

    def test_invalid_toml_and_schema_fail_before_launcher_side_effects(self):
        invalid_files = (
            os.path.join(self.tempdir.name, "missing.toml"),
            self._write_config("malformed.toml", "[gateway\nport = \n"),
            self._write_config(
                "unknown-key.toml", "[gateway]\nno_such_key = 1\n"),
            self._write_config("invalid-value.toml", "[gateway]\nport = 0\n"),
        )
        side_effects = (
            "publish_release_identity",
            "load_keys",
            "configure_provider_limit_defaults",
            "configure_retry_safety_default",
            "configure_route_defaults",
            "state_directory",
            "load_or_create_status_secret",
            "configure_client_credential_default",
        )

        for path in invalid_files:
            with self.subTest(path=os.path.basename(path)):
                with mock.patch.dict(os.environ, {}, clear=True), \
                        mock.patch.object(
                            sys, "argv", ["locus", "--config", path]), \
                        mock.patch(
                            "gateway.runtime.entrypoint.main") as gateway_main:
                    spies = [
                        mock.patch.object(self.launcher, name)
                        for name in side_effects
                    ]
                    started = [patcher.start() for patcher in spies]
                    self.addCleanup(
                        lambda patchers=spies: [patcher.stop()
                                                for patcher in patchers])
                    with self.assertRaises(SystemExit) as raised:
                        self.launcher.main()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertNotIn("LOCUS_CLIENT_CREDENTIALS", os.environ)
                    gateway_main.assert_not_called()
                    for name, spy in zip(side_effects, started):
                        with self.subTest(side_effect=name):
                            spy.assert_not_called()

    def test_unreadable_config_fails_before_launcher_side_effects(self):
        path = self._write_config("unreadable.toml", "[gateway]\n")
        side_effects = (
            "publish_release_identity",
            "load_keys",
            "configure_provider_limit_defaults",
            "configure_retry_safety_default",
            "configure_route_defaults",
            "state_directory",
            "load_or_create_status_secret",
            "configure_client_credential_default",
        )
        real_open = builtins.open

        def deny_config_read(target, *args, **kwargs):
            if os.path.abspath(os.fspath(target)) == path and args[:1] == ("rb",):
                raise PermissionError("unreadable test fixture")
            return real_open(target, *args, **kwargs)

        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(sys, "argv", ["locus", "--config", path]), \
                mock.patch("builtins.open", side_effect=deny_config_read), \
                mock.patch("gateway.runtime.entrypoint.main") as gateway_main:
            spies = [mock.patch.object(self.launcher, name)
                     for name in side_effects]
            started = [patcher.start() for patcher in spies]
            self.addCleanup(
                lambda: [patcher.stop() for patcher in spies])
            with self.assertRaises(SystemExit) as raised:
                self.launcher.main()

        self.assertEqual(raised.exception.code, 2)
        gateway_main.assert_not_called()
        for name, spy in zip(side_effects, started):
            with self.subTest(side_effect=name):
                spy.assert_not_called()

    def test_authenticated_config_uses_launcher_default_without_env_leak(self):
        path = self._write_config(
            "authenticated.toml",
            "[gateway]\nclient_identity_mode = 'authenticated'\n",
        )
        with mock.patch.dict(os.environ, {}, clear=True):
            self.launcher.validate_config_file(path)
            self.assertNotIn("LOCUS_CLIENT_CREDENTIALS", os.environ)

    def test_cli_config_is_forwarded_and_overrides_environment(self):
        cli_path = self._write_config(
            "cli.toml", "[gateway]\nclient_identity_mode = 'authenticated'\n")
        env_path = self._write_config(
            "env.toml", "[gateway]\nclient_identity_mode = 'authenticated'\n")
        forwarded = self._run_launcher(
            ["locus", "--config", cli_path],
            {"LOCUS_CONFIG_FILE": env_path},
        )
        self.assertEqual(forwarded, ["--config", os.path.abspath(cli_path)])

    def test_environment_config_is_forwarded_when_cli_is_absent(self):
        env_path = self._write_config(
            "env.toml", "[gateway]\nclient_identity_mode = 'authenticated'\n")
        forwarded = self._run_launcher(
            ["locus"], {"LOCUS_CONFIG_FILE": env_path})
        self.assertEqual(forwarded, ["--config", os.path.abspath(env_path)])

    def test_blank_environment_config_preserves_other_arguments(self):
        forwarded = self._run_launcher(
            ["locus", "--port", "18770"], {"LOCUS_CONFIG_FILE": "  "})
        self.assertEqual(forwarded, ["--port", "18770"])


if __name__ == "__main__":
    unittest.main()
