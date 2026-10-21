#!/usr/bin/env python3
"""Independent configuration tests for the cooldown parameters.

`FI_GW_COOLDOWN_MAX` used to be read for BOTH `cooldown_max_concurrent` and
`cooldown_max_seconds`, so setting it to tune one silently rewrote the other.
The README documents it as the cooldown duration in seconds, so that meaning
is preserved and concurrency got its own variable.
"""

import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from fi_gateway import GatewayConfig

KEYS = (
    "FI_GW_COOLDOWN_MAX",
    "FI_GW_COOLDOWN_MAX_CONCURRENT",
    "FI_GW_COOLDOWN_MAX_SECONDS",
)


def from_env_isolated(**overrides):
    """Call GatewayConfig.from_env() with only the cooldown vars controlled."""
    saved = {key: os.environ.get(key) for key in KEYS}
    for key in KEYS:
        os.environ.pop(key, None)
    os.environ.update(overrides)
    try:
        return GatewayConfig.from_env()
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


class TestCooldownEnvIsolation(unittest.TestCase):
    def test_legacy_variable_sets_duration_and_leaves_concurrency_alone(self):
        """Backward compatible: FI_GW_COOLDOWN_MAX is still the duration."""
        config = from_env_isolated(FI_GW_COOLDOWN_MAX="45")
        self.assertEqual(config.cooldown_max_seconds, 45.0)
        self.assertEqual(config.cooldown_max_concurrent, 1)

    def test_concurrency_is_independently_settable(self):
        config = from_env_isolated(
            FI_GW_COOLDOWN_MAX_CONCURRENT="3",
            FI_GW_COOLDOWN_MAX_SECONDS="90",
        )
        self.assertEqual(config.cooldown_max_concurrent, 3)
        self.assertEqual(config.cooldown_max_seconds, 90.0)

    def test_concurrency_does_not_inherit_the_duration_variable(self):
        """The defect: one variable used to drive both parameters."""
        config = from_env_isolated(FI_GW_COOLDOWN_MAX="7")
        self.assertNotEqual(config.cooldown_max_concurrent, 7)

    def test_defaults_when_nothing_is_set(self):
        config = from_env_isolated()
        self.assertEqual(config.cooldown_max_concurrent, 1)
        self.assertEqual(config.cooldown_max_seconds, 120.0)

    def test_explicit_seconds_spelling_wins_over_legacy(self):
        config = from_env_isolated(
            FI_GW_COOLDOWN_MAX="30",
            FI_GW_COOLDOWN_MAX_SECONDS="200",
        )
        self.assertEqual(config.cooldown_max_seconds, 200.0)


if __name__ == "__main__":
    unittest.main()
