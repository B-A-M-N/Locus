"""The accounting posture preflight: what the deployment WOULD do.

A production deployment needs to know its effective accounting posture
before it serves traffic, not after the first invoice arrives. The
preflight is READ-ONLY and reports the effective modes, the ledger
owner, the price catalog, and the price coverage of every declared
model.

The cases that matter are the REFUSALS. Under ``enforce`` an unpriced
model is denied at runtime, so a route or a model that cannot be priced
is a route or a model that cannot serve -- and the preflight has to say
exactly which one.
"""
from __future__ import annotations

import json
import os
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if os.path.join(ROOT, "ops") not in sys.path:
    sys.path.insert(0, os.path.join(ROOT, "ops"))

import accounting_policy_preflight as preflight  # noqa: E402


_MANAGED_SETTINGS = (
    "LOCUS_ACCOUNTING_MODE", "LOCUS_BUDGET_MODE", "LOCUS_LEDGER_PATH",
    "LOCUS_PRICES_PATH", "LOCUS_PROCESS_COUNT", "LOCUS_REQUIRE_PRICING",
    "LOCUS_CONFIG_FILE", "FI_GW_ACCOUNTING_MODE", "FI_GW_BUDGET_MODE",
    "FI_GW_LEDGER_PATH", "FI_GW_PRICES_PATH", "FI_GW_PROCESS_COUNT",
    "FI_GATEWAY_ACCOUNTING_MODE", "FI_GATEWAY_BUDGET_MODE",
)


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch):
    """The preflight reads the process environment; isolate it."""
    for name in _MANAGED_SETTINGS:
        monkeypatch.delenv(name, raising=False)


def _price_file(tmp_path, provider="freeinference", models=None, version="2026-11"):
    """A valid price file: decimal-string rates, one provider."""
    rates = models if models is not None else {
        "deepseek-v4.1-flash": {"input_rate": "0.000001",
                                 "output_rate": "0.000002"},
    }
    path = tmp_path / ("%s-prices.json" % provider)
    path.write_text(json.dumps({
        "provider": provider, "version": version, "rates": rates,
    }), encoding="utf-8")
    return str(path)


def _config_file(tmp_path, models=(), providers=("freeinference",)):
    """A config file that declares providers and models."""
    lines = []
    for provider in providers:
        lines.append("[[providers]]")
        lines.append('name = "%s"' % provider)
        lines.append('url = "https://%s.invalid"' % provider)
        lines.append("")
    for model in models:
        lines.append("[[models]]")
        lines.append('id = "%s"' % model)
        lines.append('provider = "freeinference"')
        lines.append("")
    path = tmp_path / "locus.toml"
    path.write_text("\n".join(lines), encoding="utf-8")
    return str(path)


def _enforce(monkeypatch, tmp_path, prices_path=None, ledger=None,
             process_count="1"):
    monkeypatch.setenv("LOCUS_BUDGET_MODE", "enforce")
    monkeypatch.setenv("LOCUS_ACCOUNTING_MODE", "durable")
    monkeypatch.setenv("LOCUS_PROCESS_COUNT", process_count)
    if prices_path:
        monkeypatch.setenv("LOCUS_PRICES_PATH", prices_path)
    if ledger:
        monkeypatch.setenv("LOCUS_LEDGER_PATH", ledger)


def test_the_default_posture_is_coherent():
    """The shipped default observes and accounts in memory; nothing refuses."""
    report = preflight.evaluate()
    assert report["accounting"]["mode"] == "memory", report
    assert report["accounting"]["budget_mode"] == "observe", report
    assert report["verdict"] == "coherent", report["problems"]


def test_enforce_without_a_price_file_is_refused(monkeypatch):
    """Enforced spending needs a validated price file."""
    monkeypatch.setenv("LOCUS_BUDGET_MODE", "enforce")
    report = preflight.evaluate()
    assert report["verdict"] == "refused", report
    assert any("LOCUS_PRICES_PATH" in problem
               for problem in report["problems"]), report["problems"]


def test_enforce_with_prices_durable_storage_and_one_process_is_coherent(
        monkeypatch, tmp_path):
    """The complete enforce posture is accepted and reported."""
    prices = _price_file(tmp_path)
    ledger = str(tmp_path / "spend.sqlite3")
    _enforce(monkeypatch, tmp_path, prices_path=prices, ledger=ledger)
    report = preflight.evaluate()
    assert report["verdict"] == "coherent", report["problems"]
    assert report["accounting"]["budget_mode"] == "enforce", report
    assert report["ledger"]["path"] == ledger, report
    assert report["ledger"]["exclusive"] is True, report
    assert report["ledger"]["single_process"] is True, report
    assert report["pricing"]["version"] == "2026-11", report
    assert report["pricing"]["digest"], report


def test_enforce_refuses_a_route_provider_the_catalog_does_not_price(
        monkeypatch, tmp_path):
    """A route whose provider has no price table cannot be served."""
    prices = _price_file(tmp_path, provider="openrouter")
    _enforce(monkeypatch, tmp_path, prices_path=prices,
             ledger=str(tmp_path / "spend.sqlite3"))
    report = preflight.evaluate()
    assert report["verdict"] == "refused", report
    assert any("openrouter" not in problem and "freeinference" in problem
               for problem in report["problems"]), report["problems"]


def test_enforce_refuses_an_unpriced_declared_model(monkeypatch, tmp_path):
    """The model that cannot be priced is named."""
    prices = _price_file(tmp_path, models={
        "other-model": {"input_rate": "0.000001", "output_rate": "0.000002"},
    })
    config = _config_file(tmp_path, models=["unpriced-model"])
    monkeypatch.setenv("LOCUS_CONFIG_FILE", config)
    _enforce(monkeypatch, tmp_path, prices_path=prices,
             ledger=str(tmp_path / "spend.sqlite3"))
    report = preflight.evaluate()
    assert report["verdict"] == "refused", report
    assert any("unpriced-model" in problem
               for problem in report["problems"]), report["problems"]
    coverage = {entry["model"]: entry["status"]
                for entry in report["coverage"]}
    assert coverage.get("unpriced-model") == "unpriced", report["coverage"]


def test_a_free_model_is_not_an_unpriced_model(monkeypatch, tmp_path):
    """A model priced at zero is FREE, which is a different statement."""
    prices = _price_file(tmp_path, models={
        "free-model": {"input_rate": "0", "output_rate": "0"},
    })
    config = _config_file(tmp_path, models=["free-model"])
    monkeypatch.setenv("LOCUS_CONFIG_FILE", config)
    _enforce(monkeypatch, tmp_path, prices_path=prices,
             ledger=str(tmp_path / "spend.sqlite3"))
    report = preflight.evaluate()
    coverage = {entry["model"]: entry["status"]
                for entry in report["coverage"]}
    assert coverage.get("free-model") == "free", report["coverage"]
    assert report["verdict"] == "coherent", report["problems"]


def test_the_monetary_ledger_must_not_be_the_concurrency_wal(
        monkeypatch, tmp_path):
    """The concurrency WAL and the monetary ledger are distinct owners."""
    prices = _price_file(tmp_path)
    _enforce(monkeypatch, tmp_path, prices_path=prices,
             ledger=os.path.join(preflight.GO_STATE_DIR, "wal"))
    report = preflight.evaluate()
    assert report["verdict"] == "refused", report
    assert any("distinct authorities" in problem
               for problem in report["problems"]), report["problems"]


def test_multi_process_enforcement_is_refused(monkeypatch, tmp_path):
    """No cross-process reservation authority exists yet."""
    prices = _price_file(tmp_path)
    _enforce(monkeypatch, tmp_path, prices_path=prices,
             ledger=str(tmp_path / "spend.sqlite3"), process_count="2")
    report = preflight.evaluate()
    assert report["verdict"] == "refused", report
    assert any("LOCUS_PROCESS_COUNT" in problem
               for problem in report["problems"]), report["problems"]


def test_the_cli_exit_code_reflects_the_verdict(monkeypatch, tmp_path):
    """The exit code is the machine-readable verdict."""
    assert preflight.main(["--json"]) == 0
    prices = _price_file(tmp_path)
    _enforce(monkeypatch, tmp_path, prices_path=prices,
             ledger=str(tmp_path / "spend.sqlite3"), process_count="4")
    assert preflight.main([]) == 1
