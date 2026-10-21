#!/usr/bin/env python3
"""Per-environment limit overrides.

Environments otherwise share a single GatewayConfig, so a slower upstream gets
exactly the same slots as a fast one -- two endpoints with one scheduler policy.
``FI_GW_<NAME>_<SETTING>`` gives an environment its own policy. These tests
cover the parsing, the isolation between environments, and the enforcement.
"""

import os
import sys
import unittest
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import (
    AdmissionController,
    GatewayConfig,
    build_controllers,
    environment_overrides,
)

MODEL = "glm-5.3-flash"

WATCHED = (
    "FI_GW_STAGING_MAX_PER_MODEL",
    "FI_GW_STAGING_MAX_CONCURRENT",
    "FI_GW_STAGING_MAX_QUEUE_WAIT",
    "FI_GW_PRODUCTION_MAX_PER_MODEL",
    "FI_GW_MY_ENV_MAX_PER_MODEL",
)


def staging_overrides(**overrides):
    """environment_overrides('staging', ...) with only the watched vars set."""
    saved = {key: os.environ.get(key) for key in WATCHED}
    for key in WATCHED:
        os.environ.pop(key, None)
    os.environ.update(overrides)
    try:
        return environment_overrides("staging", GatewayConfig())
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


class TestEnvironmentOverrides(unittest.TestCase):
    def test_prefixed_variables_map_to_config_fields(self):
        overrides = staging_overrides(
            FI_GW_STAGING_MAX_PER_MODEL="4",
            FI_GW_STAGING_MAX_QUEUE_WAIT="60",
        )
        self.assertEqual(overrides["max_concurrent_per_model"], 4)
        self.assertEqual(overrides["max_queue_wait_seconds"], 60.0)

    def test_unset_and_blank_are_ignored(self):
        self.assertEqual(staging_overrides(), {})
        self.assertEqual(staging_overrides(FI_GW_STAGING_MAX_PER_MODEL=""), {})

    def test_environments_do_not_cross_contaminate(self):
        staging = staging_overrides(FI_GW_STAGING_MAX_PER_MODEL="4")
        self.assertEqual(staging["max_concurrent_per_model"], 4)
        # A variable prefixed for another environment must not reach staging.
        self.assertEqual(
            staging_overrides(FI_GW_PRODUCTION_MAX_PER_MODEL="9"),
            {},
        )

    def test_unparseable_value_is_dropped_not_fatal(self):
        self.assertEqual(staging_overrides(FI_GW_STAGING_MAX_PER_MODEL="many"), {})

    def test_hyphens_in_environment_names_become_underscores(self):
        saved = os.environ.get("FI_GW_MY_ENV_MAX_PER_MODEL")
        os.environ["FI_GW_MY_ENV_MAX_PER_MODEL"] = "3"
        try:
            self.assertEqual(
                environment_overrides("my-env", GatewayConfig())[
                    "max_concurrent_per_model"
                ],
                3,
            )
        finally:
            if saved is None:
                os.environ.pop("FI_GW_MY_ENV_MAX_PER_MODEL", None)
            else:
                os.environ["FI_GW_MY_ENV_MAX_PER_MODEL"] = saved


class TestEnvironmentLimitIsEnforced(unittest.TestCase):
    def test_build_controllers_applies_the_environment_override(self):
        """The real wiring: main() builds controllers through build_controllers."""
        saved = os.environ.get("FI_GW_STAGING_MAX_PER_MODEL")
        os.environ["FI_GW_STAGING_MAX_PER_MODEL"] = "4"
        try:
            config = GatewayConfig(
                upstream="https://production.example",
                upstreams={"staging": "https://staging.example"},
            )
            controllers = build_controllers(config)
        finally:
            if saved is None:
                os.environ.pop("FI_GW_STAGING_MAX_PER_MODEL", None)
            else:
                os.environ["FI_GW_STAGING_MAX_PER_MODEL"] = saved
        try:
            self.assertEqual(
                controllers["staging"].config.max_concurrent_per_model, 4,
                "the staging controller did not receive its own limit",
            )
            self.assertEqual(
                controllers[config.provider_id].config.max_concurrent_per_model,
                config.max_concurrent_per_model,
                "the primary environment was changed by a staging setting",
            )
        finally:
            for controller in controllers.values():
                controller.close()

    def test_an_environment_can_carry_a_higher_per_model_limit(self):
        shared = GatewayConfig(max_concurrent_per_model=1)
        staging_config = replace(shared, max_concurrent_per_model=4)
        default = AdmissionController(shared)
        staging = AdmissionController(staging_config)
        try:
            first = default.acquire(client="c1", priority=1, timeout=0.05, model=MODEL)
            second = default.acquire(client="c2", priority=1, timeout=0.05, model=MODEL)
            self.assertIsNotNone(first)
            self.assertIsNone(second, "the shared config still serializes one model")

            tickets = [
                staging.acquire(client=f"c{i}", priority=1, timeout=0.05, model=MODEL)
                for i in range(4)
            ]
            self.assertTrue(
                all(ticket is not None for ticket in tickets),
                "the environment override did not widen the per-model limit",
            )
            fifth = staging.acquire(client="c9", priority=1, timeout=0.05, model=MODEL)
            self.assertIsNone(fifth)
        finally:
            default.close()
            staging.close()


class TestEnvironmentConfigValidation(unittest.TestCase):
    """Overrides are applied after the base config is validated, so the effective
    config must be validated too -- otherwise a value that parses but is out of
    range is installed silently."""

    def _config(self):
        return GatewayConfig(
            upstream="https://production.example",
            upstreams={"staging": "https://staging.example"},
        )

    def _with_override(self, name, value, fn):
        saved = os.environ.get(name)
        os.environ[name] = value
        try:
            return fn()
        finally:
            if saved is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = saved

    def test_out_of_range_override_is_rejected_and_names_the_field(self):
        def run():
            with self.assertRaises(ValueError) as caught:
                build_controllers(self._config())
            message = str(caught.exception)
            self.assertIn("staging", message)
            self.assertIn("max_queued_per_client", message)

        self._with_override("FI_GW_STAGING_MAX_QUEUED_PER_CLIENT", "-1", run)

    def test_zero_ceiling_is_rejected(self):
        def run():
            with self.assertRaises(ValueError) as caught:
                build_controllers(self._config())
            self.assertIn("max_concurrent_global", str(caught.exception))

        self._with_override("FI_GW_STAGING_MAX_CONCURRENT", "0", run)

    def test_valid_override_is_still_accepted(self):
        def run():
            controllers = build_controllers(self._config())
            for controller in controllers.values():
                controller.close()
            self.assertEqual(
                controllers["staging"].config.max_queued_per_client, 5
            )

        self._with_override("FI_GW_STAGING_MAX_QUEUED_PER_CLIENT", "5", run)


if __name__ == "__main__":
    unittest.main()
