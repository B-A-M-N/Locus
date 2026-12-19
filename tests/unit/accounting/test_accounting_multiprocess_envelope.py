"""P4: operating-envelope check for multi-process enforced budgets.

Reservations are coordinated in memory per process. When enforced
budgets are enabled and independent gateway processes would share an
accounting domain, startup must fail closed unless a supported
cross-process reservation authority is configured (none is
implemented yet). Single-process and observe-mode configurations
keep working unchanged.
"""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from gateway.config import GatewayConfig


def _minimal_config(**overrides):
    from gateway.config import ClientCredential

    kwargs = dict(
        upstream="http://127.0.0.1:9",
        provider_id="test",
        status_api_key="s",
        client_credentials=(ClientCredential("ci", "secret-one"),),
    )
    kwargs.update(overrides)
    return GatewayConfig(**kwargs)


def _with_env(**values):
    saved = {}
    for key, value in values.items():
        saved[key] = os.environ.get(key)
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value
    return saved


def _restore_env(saved):
    for key, value in saved.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value


def _write_prices_file(path, payload):
    import json

    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle)
    return path


def _one_dollar_prices():
    return {
        "provider": "openai",
        "version": "2026-01",
        "rates": {"gpt-test": {"input_rate": "0.001",
                               "output_rate": "0.002"}},
    }


class MultiprocessEnvelopeTests(unittest.TestCase):
    def _enforce_env(self, tmp, **extra):
        path = os.path.join(tmp, "prices.json")
        _write_prices_file(path, _one_dollar_prices())
        values = {
            "FI_GW_ACCOUNTING_MODE": "sqlite",
            "FI_GW_LEDGER_PATH": os.path.join(tmp, "spend.db"),
            "FI_GW_BUDGET_MODE": "enforce",
            "FI_GW_PRICES_PATH": path,
            "FI_GW_REQUIRE_PRICING": None,
            "FI_GW_GLOBAL_DAILY_SPEND_USD": "1.00",
            "FI_GW_PROCESS_COUNT": None,
            "FI_GW_RESERVATION_AUTHORITY": None,
        }
        values.update(extra)
        return _with_env(**values)

    def _build(self):
        from gateway.runtime.composition import build_generation

        return build_generation(
            _minimal_config(), generation_number=1, source="test")

    def test_single_process_enforce_still_builds(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            saved = self._enforce_env(tmp)
            try:
                gen = self._build()
                self.assertIsNotNone(gen.accounting_service)
            finally:
                _restore_env(saved)

    def test_multi_process_enforce_rejected_without_authority(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            saved = self._enforce_env(tmp, FI_GW_PROCESS_COUNT="4")
            try:
                import pytest

                with pytest.raises(RuntimeError) as excinfo:
                    self._build()
                message = str(excinfo.value)
                self.assertIn("LOCUS_PROCESS_COUNT=4", message)
                self.assertIn("in memory", message)
                self.assertIn("LOCUS_RESERVATION_AUTHORITY", message)
            finally:
                _restore_env(saved)

    def test_multi_process_enforce_rejected_with_unknown_authority(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            saved = self._enforce_env(
                tmp, FI_GW_PROCESS_COUNT="2",
                FI_GW_RESERVATION_AUTHORITY="redis")
            try:
                import pytest

                with pytest.raises(RuntimeError):
                    self._build()
            finally:
                _restore_env(saved)

    def test_invalid_process_count_rejected(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            for bad in ("many", "0", "-3"):
                saved = self._enforce_env(tmp, FI_GW_PROCESS_COUNT=bad)
                try:
                    import pytest

                    with pytest.raises(RuntimeError):
                        self._build()
                finally:
                    _restore_env(saved)

    def test_multi_process_observe_mode_unaffected(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "prices.json")
            _write_prices_file(path, _one_dollar_prices())
            saved = _with_env(
                FI_GW_ACCOUNTING_MODE="memory",
                FI_GW_LEDGER_PATH=None,
                FI_GW_BUDGET_MODE="observe",
                FI_GW_PRICES_PATH=path,
                FI_GW_REQUIRE_PRICING=None,
                FI_GW_GLOBAL_DAILY_SPEND_USD=None,
                FI_GW_PROCESS_COUNT="8",
                FI_GW_RESERVATION_AUTHORITY=None)
            try:
                gen = self._build()
                self.assertIsNotNone(gen.accounting_service)
            finally:
                _restore_env(saved)


if __name__ == "__main__":
    unittest.main()
