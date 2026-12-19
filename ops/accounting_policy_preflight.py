#!/usr/bin/env python3
"""Report the EFFECTIVE accounting and spend-enforcement posture.

READ-ONLY. A production deployment needs to know what its accounting WILL
do before it serves traffic, not after the first invoice arrives. This
preflight reads the environment the gateway would start with, the price
file it would load, and the routes it would expose, and it reports:

- the effective ACCOUNTING MODE (disabled / memory / durable / sqlite);
- the effective BUDGET MODE (observe / enforce);
- who owns the MONETARY LEDGER: its path, its exclusivity, and the
  declared process count;
- the pricing table's version and digest;
- the spend-limit coverage: client quotas, input-token caps, batch budget;
- the price coverage of every configured route and declared model.

An UNPRICED model is NOT a free model. A free model has a price entry
whose rates are all zero; an unpriced model has NO entry at all, so its
cost is unknown. Under ``enforce`` an unpriced model is DENIED at
runtime, so a route that cannot be priced is a route that cannot serve.
This preflight REFUSES an ``enforce`` deployment in that state, and says
exactly which route or model is the reason.

The Go concurrency WAL and the monetary ledger are DISTINCT authorities: a
concurrency reservation is not a settled monetary debit. The preflight
reports both and refuses a deployment that points them at one file.

Usage:

    python3 ops/accounting_policy_preflight.py [--json]

Exit codes:

    0  the posture is coherent for the configured mode
    1  the posture is REFUSED (enforce cannot be served safely)
    2  the posture could not be determined (environment or file error)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from typing import Any, Dict, List, Optional, Tuple

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from gateway.environment import gateway_env  # noqa: E402

#: The Go concurrency authority's durable state directory, as the shipped
#: unit installs it. The concurrency WAL and the monetary ledger are
#: distinct authorities and must never be one file.
GO_STATE_DIR = "/var/lib/locus-concurrency"

#: The rate fields that decide whether a priced model costs anything.
_RATE_FIELDS = ("input_rate", "output_rate", "cached_input_rate",
                "cache_write_rate")


def setting(name: str, default: str = "") -> str:
    """One effective setting: canonical first, legacy alias as fallback.

    This is the same resolution the runtime uses, so the preflight reports
    what the gateway would ACTUALLY read rather than what the canonical
    name alone says.
    """
    value = gateway_env(name, default)
    return str(value if value is not None else default).strip()


def effective_modes() -> Dict[str, str]:
    """The accounting and budget modes the runtime would start with."""
    accounting = (setting("LOCUS_ACCOUNTING_MODE", "memory") or "memory").lower()
    budget = (setting("LOCUS_BUDGET_MODE", "observe") or "observe").lower()
    return {"accounting_mode": accounting, "budget_mode": budget}


def declared_process_count() -> Tuple[int, str]:
    """The declared process count, and the problem with it if any."""
    raw = setting("LOCUS_PROCESS_COUNT", "")
    if not raw:
        return 1, ""
    try:
        return int(raw), ""
    except ValueError:
        return -1, "LOCUS_PROCESS_COUNT is not an integer: %r" % raw


def load_prices(path: str) -> Tuple[Any, List[str]]:
    """The loaded price table, and the problems that stopped it."""
    from gateway.accounting.pricing_loader import load_price_table

    try:
        return load_price_table(path), []
    except ValueError as exc:
        return None, [str(exc)]


def prices_digest(path: str) -> str:
    """The content digest of the price file the runtime would load."""
    try:
        with open(path, "rb") as handle:
            return hashlib.sha256(handle.read()).hexdigest()
    except OSError:
        return ""


def classify(result: Any) -> str:
    """``priced``, ``free`` or ``unpriced`` for one lookup result.

    A model with a price entry whose rates are ALL zero is explicitly
    free. A model with no entry is UNPRICED: its cost is unknown, which
    is a different statement.
    """
    if not getattr(result, "priced", False):
        return "unpriced"
    price = getattr(result, "price", None)
    if price is None:
        return "priced"
    for name in _RATE_FIELDS:
        rate = getattr(price, name, None)
        if rate is None or rate != 0:
            return "priced"
    return "free"


def lookup(table: Any, provider: str, model: str) -> Any:
    """Look one model up in the catalog, never guessing a provider."""
    if table is None:
        return None
    if provider and hasattr(table, "lookup_for_provider"):
        return table.lookup_for_provider(provider, model)
    return table.lookup(model)


def provider_priced(table: Any, provider: str) -> bool:
    """Whether the catalog prices this provider at all."""
    if table is None or not provider:
        return False
    providers = getattr(table, "providers", None)
    if providers is not None:
        return provider in providers
    return str(getattr(table, "provider", "") or "") == provider


def catalog_providers(table: Any) -> List[str]:
    """The providers the catalog prices."""
    if table is None:
        return []
    providers = getattr(table, "providers", None)
    if providers is not None:
        return list(providers)
    single = str(getattr(table, "provider", "") or "")
    return [single] if single else []


def catalog_version(table: Any) -> str:
    """The price table's version."""
    if table is None:
        return ""
    version = getattr(table, "version", None)
    if version:
        return str(version)
    tables = getattr(table, "_tables", None)
    if isinstance(tables, dict):
        versions = sorted({str(getattr(item, "version", "") or "")
                           for item in tables.values()})
        return ",".join(version for version in versions if version)
    return ""


def effective_config() -> Tuple[Any, str]:
    """The configuration the gateway would start with.

    The launcher's precedence applies: a configured file is the base and
    the environment overrides what the file does not declare. A deployment
    that declares its models in a file would otherwise look empty here,
    and an empty catalog prices nothing.
    """
    from gateway.config_file import load_initial_config

    try:
        return load_initial_config(setting("LOCUS_CONFIG_FILE", "")), ""
    except Exception as exc:  # a malformed environment is a refusal
        return None, "the configuration could not be built: %s: %s" % (
            type(exc).__name__, exc)


def configured_routes(config: Any) -> List[Dict[str, str]]:
    """The route environments the deployment exposes, with their provider."""
    from gateway.config import route_provider
    from gateway.config_routes import resolve_environments

    routes: List[Dict[str, str]] = []
    for environment in sorted(resolve_environments(config)):
        try:
            provider = route_provider(config, environment)
        except Exception as exc:
            routes.append({"environment": environment, "provider": "",
                           "error": type(exc).__name__})
            continue
        routes.append({"environment": environment, "provider": provider,
                       "error": ""})
    return routes


def declared_models(config: Any) -> List[Dict[str, str]]:
    """The declared model catalog, as (model, provider, account, env)."""
    entries: List[Dict[str, str]] = []
    for entry in getattr(config, "declared_models", None) or ():
        if not isinstance(entry, dict):
            continue
        model = str(entry.get("id") or "").strip()
        if not model:
            continue
        entries.append({
            "model": model,
            "provider": str(entry.get("provider") or "").strip(),
            "account": str(entry.get("account") or "").strip(),
            "environment": str(entry.get("environment") or "").strip(),
        })
    return entries


def route_provider_for(routes: List[Dict[str, str]], environment: str,
                       default: str) -> str:
    """The provider owning one environment, falling back to the primary."""
    for route in routes:
        if route["environment"] == environment and route["provider"]:
            return route["provider"]
    return default


def spend_limits(config: Any) -> Dict[str, Any]:
    """The configured spend limits and where each one is enforced."""
    quotas = dict(getattr(config, "client_quotas", None) or {})
    input_token_limits = {}
    for client, grant in quotas.items():
        if not isinstance(grant, dict):
            continue
        raw = grant.get("max_input_tokens_per_day", 0)
        try:
            value = int(raw or 0)
        except (TypeError, ValueError):
            continue
        if value:
            input_token_limits[str(client)] = value
    return {
        "client_quotas": sorted(quotas),
        "input_token_limits": input_token_limits,
        "batch_budget_usd": float(getattr(config, "batch_budget_usd", 0.0) or 0.0),
    }


def ledger_ownership(path: str, budget: str, count: int) -> Dict[str, Any]:
    """Who owns the monetary ledger, and how it is claimed."""
    owner = {
        "path": path,
        "present": bool(path) and os.path.exists(path),
        "exclusive": budget == "enforce",
        "process_count": count,
        "single_process": count == 1,
    }
    if path and os.path.exists(path):
        try:
            owner["file_mode"] = oct(os.stat(path).st_mode & 0o777)
        except OSError:
            owner["file_mode"] = ""
    else:
        owner["file_mode"] = ""
    return owner


def distinct_authorities(ledger_path: str, go_state_dir: str) -> Tuple[bool, str]:
    """Whether the monetary ledger is distinct from the concurrency WAL."""
    if not ledger_path:
        return True, ""
    resolved = os.path.abspath(ledger_path)
    root = os.path.abspath(go_state_dir)
    if resolved == os.path.join(root, "wal") or resolved.startswith(root + os.sep):
        return False, (
            "the monetary ledger %r lives inside the Go concurrency state "
            "directory %r; the concurrency WAL and the monetary ledger are "
            "distinct authorities" % (ledger_path, go_state_dir))
    return True, ""


def evaluate() -> Dict[str, Any]:
    """The full posture report, with the problems it found."""
    modes = effective_modes()
    budget = modes["budget_mode"]
    accounting = modes["accounting_mode"]
    count, count_problem = declared_process_count()

    config, config_problem = effective_config()
    prices_path = setting("LOCUS_PRICES_PATH", "")
    ledger_path = setting("LOCUS_LEDGER_PATH", "")
    require_pricing = setting("LOCUS_REQUIRE_PRICING", "").lower() in (
        "1", "true", "yes", "on")

    problems: List[str] = []
    if count_problem:
        problems.append(count_problem)
    if config_problem:
        problems.append(config_problem)
    if budget not in ("observe", "enforce"):
        problems.append("unknown LOCUS_BUDGET_MODE=%r; expected 'observe' or "
                        "'enforce'" % budget)
    if accounting not in ("disabled", "off", "none", "memory", "durable",
                          "sqlite"):
        problems.append("unknown LOCUS_ACCOUNTING_MODE=%r" % accounting)

    table = None
    price_problems: List[str] = []
    if prices_path:
        table, price_problems = load_prices(prices_path)
        problems.extend(price_problems)
    elif budget == "enforce":
        problems.append("LOCUS_BUDGET_MODE=enforce requires "
                        "LOCUS_PRICES_PATH: enforced spending needs a "
                        "validated price file")
    elif require_pricing:
        problems.append("LOCUS_REQUIRE_PRICING is set but no price source is "
                        "configured: set LOCUS_PRICES_PATH")

    routes: List[Dict[str, str]] = []
    models: List[Dict[str, str]] = []
    coverage: List[Dict[str, str]] = []
    if config is not None:
        routes = configured_routes(config)
        models = declared_models(config)
        primary_provider = str(getattr(config, "provider_id", "") or "")
        for route in routes:
            if route["error"]:
                problems.append("route environment %r has no provider "
                                "binding: %s" % (route["environment"],
                                                 route["error"]))
        for model in models:
            provider = model["provider"] or route_provider_for(
                routes, model["environment"], primary_provider)
            result = lookup(table, provider, model["model"])
            status = "unpriced" if result is None else classify(result)
            coverage.append({
                "model": model["model"],
                "provider": provider,
                "account": model["account"],
                "environment": model["environment"],
                "status": status,
            })

    # The ENFORCE refusals. Each one is a route or model that could not
    # be served under strict monetary enforcement.
    if budget == "enforce":
        if accounting not in ("durable", "sqlite"):
            problems.append("LOCUS_BUDGET_MODE=enforce requires durable "
                            "accounting storage: set "
                            "LOCUS_ACCOUNTING_MODE=durable (or sqlite)")
        if not ledger_path:
            problems.append("LOCUS_BUDGET_MODE=enforce requires "
                            "LOCUS_LEDGER_PATH: an in-process ledger cannot "
                            "coordinate reservations across restarts")
        if count > 1:
            problems.append("LOCUS_BUDGET_MODE=enforce with "
                            "LOCUS_PROCESS_COUNT=%d is refused: no "
                            "cross-process reservation authority is "
                            "implemented" % count)
        for route in routes:
            if route["provider"] and not provider_priced(table,
                                                         route["provider"]):
                problems.append(
                    "route environment %r serves provider %r, which the "
                    "price catalog does not price: every model on it is "
                    "unpriced and would be denied"
                    % (route["environment"], route["provider"]))
        for entry in coverage:
            if entry["status"] == "unpriced":
                problems.append(
                    "model %r (provider %r) is unpriced: strict enforcement "
                    "would deny it" % (entry["model"], entry["provider"]))

    distinct, distinct_problem = distinct_authorities(
        ledger_path, GO_STATE_DIR)
    if distinct_problem:
        problems.append(distinct_problem)

    ledger = ledger_ownership(ledger_path, budget, count)
    limits = spend_limits(config) if config is not None else {
        "client_quotas": [], "input_token_limits": {},
        "batch_budget_usd": 0.0}

    priced = sum(1 for entry in coverage if entry["status"] == "priced")
    free = sum(1 for entry in coverage if entry["status"] == "free")
    unpriced = sum(1 for entry in coverage if entry["status"] == "unpriced")

    return {
        "accounting": {
            "mode": accounting,
            "budget_mode": budget,
            "service": "disabled" if accounting in ("disabled", "off", "none")
                       else "attached",
            "prices_required": bool(require_pricing),
        },
        "ledger": ledger,
        "pricing": {
            "path": prices_path,
            "version": catalog_version(table),
            "digest": prices_digest(prices_path) if prices_path else "",
            "providers": catalog_providers(table),
        },
        "routes": routes,
        "coverage": coverage,
        "coverage_summary": {"priced": priced, "free": free,
                              "unpriced": unpriced,
                              "declared_models": len(models)},
        "limits": limits,
        "concurrency_authority": {
            "state_dir": GO_STATE_DIR,
            "distinct_from_monetary_ledger": distinct,
        },
        "problems": problems,
        "verdict": "refused" if problems else "coherent",
    }


def render(report: Dict[str, Any]) -> str:
    """The human-readable rendering of the posture report."""
    accounting = report["accounting"]
    lines = [
        "accounting mode:   %s (service %s)"
        % (accounting["mode"], accounting["service"]),
        "budget mode:       %s" % accounting["budget_mode"],
    ]
    ledger = report["ledger"]
    lines.append(
        "monetary ledger:   %s (present=%s exclusive=%s processes=%s mode=%s)"
        % (ledger["path"] or "<unset>", ledger["present"],
           ledger["exclusive"], ledger["process_count"],
           ledger["file_mode"] or "<none>"))
    pricing = report["pricing"]
    lines.append(
        "pricing:           %s (version=%s providers=%s)"
        % (pricing["path"] or "<unset>", pricing["version"] or "<none>",
           ",".join(pricing["providers"]) or "<none>"))
    summary = report["coverage_summary"]
    lines.append(
        "declared models:   %d (priced %d, free %d, unpriced %d)"
        % (summary["declared_models"], summary["priced"], summary["free"],
           summary["unpriced"]))
    limits = report["limits"]
    lines.append(
        "spend limits:      client quotas=%d input-token caps=%d "
        "batch budget=%.6f"
        % (len(limits["client_quotas"]), len(limits["input_token_limits"]),
           limits["batch_budget_usd"]))
    lines.append(
        "concurrency WAL:   %s (distinct from the monetary ledger: %s)"
        % (report["concurrency_authority"]["state_dir"],
           report["concurrency_authority"]["distinct_from_monetary_ledger"]))
    if report["coverage"]:
        lines.append("")
        lines.append("model coverage:")
        for entry in report["coverage"]:
            lines.append("  %-40s %-16s %s"
                         % (entry["model"], entry["provider"] or "-",
                            entry["status"]))
    if report["problems"]:
        lines.append("")
        lines.append("problems:")
        for problem in report["problems"]:
            lines.append("  - %s" % problem)
    lines.append("")
    lines.append("verdict: %s" % report["verdict"])
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Report the effective accounting and spend posture.")
    parser.add_argument("--json", action="store_true",
                        help="emit the machine-readable report")
    arguments = parser.parse_args(argv)
    report = evaluate()
    if arguments.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(render(report))
    return 1 if report["verdict"] == "refused" else 0


if __name__ == "__main__":
    sys.exit(main())
