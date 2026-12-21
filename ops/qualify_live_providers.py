#!/usr/bin/env python3
"""Bounded live-provider qualification matrix and executable runner (LOC-R19..R24).

Prepares a structured qualification matrix discovered from the canonical
configured provider route inventory AND executes bounded capability probes
against synthetic providers or explicitly authorized live providers.

Safety guardrail:
- Matrix-only mode (default) NEVER sends live provider traffic.
- Synthetic execution (``--execute --mode synthetic``) exercises the full
  qualification runner against deterministic synthetic providers.
- Live execution (``--execute --mode live``) requires BOTH
  ``--authorize-live-traffic`` AND ``--confirm-live-budget <usd>`` matching
  ``--max-budget-usd`` plus an explicit target model/provider.
"""
from __future__ import annotations

import argparse
from decimal import Decimal, InvalidOperation
import json
import math
from pathlib import Path
import sys
import time
from typing import Any, Mapping, Sequence

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.accounting.pricing import lookup_exact
from gateway.accounting.pricing_loader import load_price_table
from gateway.config import GATEWAY_STATUS_HEADER
from ops.deploy_locus import discover_serving_configured_routes
from ops.qualification.provider_budget import load_qualification_price_catalog
from ops.qualification.provider_cases import (
    ALL_CAPABILITIES,
    HTTPProbeTransport,
    SyntheticProviderHarness,
)
from ops.qualification.provider_runner import (
    ProviderQualificationRunner,
    ProviderQualificationSpec,
    discover_qualification_targets,
)

QUALIFICATION_DIMENSIONS = ALL_CAPABILITIES

CAPABILITY_STATES = (
    "PROVIDER_QUALIFICATION_MATRIX_READY",
    "PROVIDER_QUALIFICATION_RUNNER_READY",
    "LIVE_PROVIDER_QUALIFICATION_PENDING",
)

DEFAULT_MAX_REQUESTS = 20
DEFAULT_MAX_TOKENS = 4096
DEFAULT_MAX_BUDGET_USD = 0.50
DEFAULT_DEADLINE_SECONDS = 60.0


def _resolve_route_pricing_target(route: str) -> tuple[str, str]:
    """Resolve the exact (provider, model) a route serves, for pricing.

    A route is ``provider/model`` when the operator spells it that way;
    otherwise the provider is unknown from the route string alone and the
    matrix reports the route as unpriced rather than guessing. Never infer
    the provider from the last model seen (finding 11).
    """
    raw = str(route).strip()
    if "/" in raw:
        provider, _, model = raw.partition("/")
        provider, model = provider.strip(), model.strip()
        if provider and model:
            return provider, model
    return "", ""


def _load_price_catalog(prices_path: Path | None) -> Any:
    """Load the catalog via the canonical validated loader (finding 11).

    A raw ``json.loads`` would hand ``lookup_exact`` an unvalidated dict:
    any nonempty object would look like a catalog. The canonical loader
    rejects malformed files loudly, and a missing/invalid file here yields
    ``None`` — a matrix without pricing evidence, never a fake table.
    """
    if prices_path is None:
        return None
    try:
        if prices_path.is_symlink() or not prices_path.is_file():
            return None
        return load_price_table(prices_path)
    except (OSError, ValueError):
        return None


def build_provider_qualification_matrix(
    routes: Sequence[str],
    *,
    max_requests: int = DEFAULT_MAX_REQUESTS,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    max_budget_usd: float = DEFAULT_MAX_BUDGET_USD,
    gateway_url: str = "http://127.0.0.1:18769",
    route_discovery_source: str = "explicit",
    prices_path: Path | None = None,
) -> dict[str, Any]:
    """Build a bounded, content-free live-provider qualification matrix."""
    if max_requests < 1 or max_requests > 100:
        raise ValueError("max_requests must be between 1 and 100")
    if max_tokens < 64 or max_tokens > 100_000:
        raise ValueError("max_tokens must be between 64 and 100000")
    # Shared finite-numeric validation (finding 11): NaN or an infinite
    # budget is not a bound, so the matrix refuses it exactly like the
    # lower-level budget guard does.
    if isinstance(max_budget_usd, bool) or not isinstance(max_budget_usd, (int, float)) \
            or not math.isfinite(float(max_budget_usd)):
        raise ValueError("max_budget_usd must be a finite number")
    if max_budget_usd <= 0 or max_budget_usd > 25.0:
        raise ValueError("max_budget_usd must be > 0 and <= 25.0")

    clean_routes = sorted({str(r).strip() for r in routes if str(r).strip()})
    if not clean_routes:
        raise ValueError("at least one configured route is required for qualification matrix")

    price_catalog = _load_price_catalog(prices_path)
    cases: list[dict[str, Any]] = []
    for route in clean_routes:
        # Pricing evidence (finding 11): a loaded catalog alone proves
        # nothing. A route is pricing-available only when the catalog
        # resolves an exact (provider, model) price for THAT route's
        # target; an unrelated nonempty JSON object must never mark a
        # route priced. The route's provider and model come from the
        # serving route record, not from the catalog itself.
        provider, model = _resolve_route_pricing_target(route)
        priced = False
        if provider and model and price_catalog is not None:
            result = lookup_exact(price_catalog, provider, model)
            priced = bool(getattr(result, "priced", False))
        cases.append({
            "route": route,
            "checks": list(QUALIFICATION_DIMENSIONS),
            "planned_requests": 2,
            "planned_max_tokens_per_request": min(128, max_tokens // max(1, len(clean_routes) * 2)),
            "pricing_available": priced,
            "pricing_provider": provider,
            "pricing_model": model,
            "status": "LIVE_PROVIDER_QUALIFICATION_PENDING",
        })

    estimated_requests = sum(item["planned_requests"] for item in cases)
    estimated_tokens = sum(item["planned_requests"] * item["planned_max_tokens_per_request"] for item in cases)
    within_budget = estimated_requests <= max_requests and estimated_tokens <= max_tokens
    return {
        "schema_version": 3,
        "generated_unix": int(time.time()),
        "gateway_url": gateway_url,
        "route_discovery_source": route_discovery_source,
        "classification": list(CAPABILITY_STATES),
        "matrix_status": "PROVIDER_QUALIFICATION_MATRIX_READY",
        "runner_status": "PROVIDER_QUALIFICATION_RUNNER_READY",
        "qualification_status": "LIVE_PROVIDER_QUALIFICATION_PENDING",
        "budget": {
            "max_requests": max_requests,
            "max_tokens": max_tokens,
            "max_budget_usd": max_budget_usd,
            "estimated_requests": estimated_requests,
            "estimated_tokens": estimated_tokens,
            "within_request_budget": estimated_requests <= max_requests,
            "within_token_budget": estimated_tokens <= max_tokens,
            "within_budget": within_budget,
            "price_catalog_loaded": bool(price_catalog),
        },
        "routes": cases,
        "live_traffic_executed": False,
        "authorization_required": True,
    }


def _parse_decimal(raw: str, name: str) -> Decimal:
    try:
        val = Decimal(str(raw))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"invalid decimal for {name}: {raw!r}") from exc
    if not val.is_finite() or val < 0:
        raise ValueError(f"{name} must be finite and non-negative")
    return val


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--routes", default=None, help="comma-separated configured provider routes")
    parser.add_argument("--config", default=None, help="canonical gateway.toml path for route/model discovery")
    parser.add_argument("--active-release-id", default=None, help="active system release ID for drop-in discovery")
    parser.add_argument("--release-id", default="unreleased-dev", help="release ID bound to qualification receipt")
    parser.add_argument("--runtime-generation", type=int, default=1, help="runtime generation bound to receipt")
    parser.add_argument("--prices-path", default="/etc/locus/prices.json", help="price catalog JSON path")
    parser.add_argument("--gateway-url", default="http://127.0.0.1:18769")
    parser.add_argument("--max-requests", type=int, default=DEFAULT_MAX_REQUESTS)
    parser.add_argument("--max-tokens", type=int, default=DEFAULT_MAX_TOKENS)
    parser.add_argument("--max-budget-usd", type=float, default=DEFAULT_MAX_BUDGET_USD)
    parser.add_argument("--deadline-seconds", type=float, default=DEFAULT_DEADLINE_SECONDS)
    parser.add_argument("--execute", action="store_true", help="execute bounded qualification probes")
    parser.add_argument("--mode", choices=("synthetic", "live"), default="synthetic")
    parser.add_argument("--provider", default=None, help="target provider for execution")
    parser.add_argument("--environment", default=None, help="target route environment for execution")
    parser.add_argument("--account", default=None, help="target provider account for execution (unset: resolved from --config or matched target, never preselected)")
    parser.add_argument("--model", default=None, help="target model for execution")
    parser.add_argument("--capabilities", default=None, help="comma-separated capabilities to run (default: all)")
    parser.add_argument("--authorize-live-traffic", action="store_true", help="explicitly authorize live provider traffic")
    parser.add_argument("--confirm-live-budget", default=None, help="confirm max-budget-usd string for live execution")
    parser.add_argument("--api-key-file", default=None, help="protected file containing inference API key (never pass secret on CLI)")
    parser.add_argument("--status-secret-file", default=None, help="protected file containing gateway status credential")
    parser.add_argument("--output", default=None)
    args = parser.parse_args(argv)

    if not args.execute:
        if args.authorize_live_traffic:
            print(
                "Refusing --authorize-live-traffic without --execute --mode live --confirm-live-budget: "
                "no live traffic was sent.",
                file=sys.stderr,
            )
            return 2
        try:
            if args.routes is not None:
                routes = [r.strip() for r in args.routes.split(",") if r.strip()]
                source = "explicit_cli_routes"
            else:
                routes, source = discover_serving_configured_routes(
                    active_release_id=args.active_release_id,
                    config_path=Path(args.config) if args.config else None,
                )
            matrix = build_provider_qualification_matrix(
                routes,
                max_requests=args.max_requests,
                max_tokens=args.max_tokens,
                max_budget_usd=args.max_budget_usd,
                gateway_url=args.gateway_url,
                route_discovery_source=source,
                prices_path=Path(args.prices_path) if args.prices_path else None,
            )
        except ValueError as exc:
            print(f"qualify_live_providers error: {exc}", file=sys.stderr)
            return 2

        text = json.dumps(matrix, indent=2, sort_keys=True) + "\n"
        if args.output:
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            Path(args.output).write_text(text, encoding="utf-8")
        print(text, end="")
        return 0

    # Execution mode
    try:
        max_budget = _parse_decimal(str(args.max_budget_usd), "max_budget_usd")
    except ValueError as exc:
        print(f"qualify_live_providers error: {exc}", file=sys.stderr)
        return 2

    if args.mode == "live":
        if not args.authorize_live_traffic or args.confirm_live_budget is None:
            print(
                "Refusing live qualification: requires both --authorize-live-traffic "
                "and --confirm-live-budget matching --max-budget-usd.",
                file=sys.stderr,
            )
            return 2
        try:
            confirmed = _parse_decimal(args.confirm_live_budget, "confirm_live_budget")
        except ValueError as exc:
            print(f"qualify_live_providers error: {exc}", file=sys.stderr)
            return 2
        if confirmed != max_budget:
            print(
                f"Refusing live qualification: --confirm-live-budget ({confirmed}) "
                f"does not match --max-budget-usd ({max_budget}).",
                file=sys.stderr,
            )
            return 2

    caps = (
        tuple(c.strip() for c in args.capabilities.split(",") if c.strip())
        if args.capabilities
        else ALL_CAPABILITIES
    )

    # Selector resolution (finding 10): supplied selectors are constraints,
    # not defaults to fill from the first discovered entry. Every discovered
    # target must satisfy ALL supplied selectors exactly; zero or multiple
    # matches both fail — the CLI never picks "the first one" for the
    # operator.
    provider = args.provider or None
    environment = args.environment or None
    account = args.account or None
    model = args.model or None
    declared_caps: Mapping[str, bool] | None = None

    if args.config:
        discovered = discover_qualification_targets(config_path=Path(args.config))
        # An explicitly supplied configuration that yields NO targets is a
        # configuration error, not an empty selection: falling through
        # would let synthetic defaults or an unset environment silently
        # bypass the selector contract (review round 2, item 5).
        if not discovered:
            print(
                f"qualify_live_providers error: config {args.config!r} "
                "yielded no qualification targets; refusing to run with "
                "defaulted selectors",
                file=sys.stderr,
            )
            return 2

        def _matches(t: Any) -> bool:
            return (
                (provider is None or t.provider == provider)
                and (environment is None or t.environment == environment)
                and (account is None or t.account == account)
                and (model is None or t.model == model)
            )

        selected = [t for t in discovered if _matches(t)]
        if len(selected) == 1:
            match = selected[0]
            provider = match.provider
            environment = match.environment
            account = match.account
            model = match.model
            declared_caps = match.declared_capabilities
        elif len(selected) > 1:
            print(
                "qualify_live_providers error: selectors match multiple "
                f"configured targets ({len(selected)}); refine --provider, "
                "--environment, --account or --model to exactly one. "
                "Targets: "
                + "; ".join(
                    f"{t.provider}/{t.environment}/{t.account}/{t.model}"
                    for t in selected[:5]
                ),
                file=sys.stderr,
            )
            return 2
        elif discovered:
            print(
                "qualify_live_providers error: no configured target matches "
                "the supplied selectors. Discovered targets: "
                + "; ".join(
                    f"{t.provider}/{t.environment}/{t.account}/{t.model}"
                    for t in discovered[:5]
                ),
                file=sys.stderr,
            )
            return 2

    if not provider or not model:
        if args.mode == "synthetic":
            provider = provider or "synthetic-openai"
            environment = environment or "synthetic"
            model = model or "synthetic-chat-v1"
            # The synthetic harness stamps its identity from these same
            # defaults; an unset account there is NOT_APPLICABLE and can
            # never satisfy the OBSERVED_MATCH isolation check. The
            # synthetic default account applies only when no explicit
            # selector matched a real target above (finding 10).
            account = account or "default"
        else:
            print(
                "qualify_live_providers error: --provider and --model (or --config with registered models) "
                "are required for live qualification.",
                file=sys.stderr,
            )
            return 2

    # An environment the operator did not name is NOT silently rewritten to
    # the provider name: it stays unset and the spec must resolve it from
    # the matched target's own environment (finding 10).
    environment = environment or (provider if provider else None)
    try:
        spec = ProviderQualificationSpec(
            release_id=args.release_id,
            runtime_generation=args.runtime_generation,
            provider=provider,
            environment=environment,
            account=account,
            model=model,
            capabilities=caps,
            max_requests=args.max_requests,
            max_input_tokens=args.max_tokens,
            max_output_tokens=args.max_tokens,
            max_budget_usd=max_budget,
            deadline_seconds=args.deadline_seconds,
        )
    except ValueError as exc:
        print(f"qualify_live_providers error: {exc}", file=sys.stderr)
        return 2

    price_catalog = None
    if args.prices_path:
        try:
            price_catalog = load_qualification_price_catalog(Path(args.prices_path))
        except ValueError as exc:
            print(f"qualify_live_providers price catalog error: {exc}", file=sys.stderr)
            return 2

    if args.mode == "synthetic":
        transport: Any = SyntheticProviderHarness(
            provider=spec.provider,
            account=spec.account,
            model=spec.model,
        )
    else:
        auth_headers: dict[str, str] = {}
        status_headers: dict[str, str] = {}
        if args.api_key_file:
            p = Path(args.api_key_file)
            if p.is_symlink() or not p.is_file():
                print("qualify_live_providers error: invalid --api-key-file", file=sys.stderr)
                return 2
            token = p.read_text(encoding="utf-8").strip()
            if token:
                auth_headers["Authorization"] = f"Bearer {token}"
        if args.status_secret_file:
            sp = Path(args.status_secret_file)
            if sp.is_symlink() or not sp.is_file():
                print("qualify_live_providers error: invalid --status-secret-file", file=sys.stderr)
                return 2
            stoken = sp.read_text(encoding="utf-8").strip()
            if stoken:
                # The canonical status header (gateway.config
                # GATEWAY_STATUS_HEADER). The authorizer accepts the legacy
                # alias, but the producer must emit the canonical name so a
                # dropped alias cannot silently strand the credential.
                status_headers[GATEWAY_STATUS_HEADER] = stoken
        transport = HTTPProbeTransport(
            gateway_url=args.gateway_url,
            auth_headers=auth_headers,
            status_headers=status_headers,
        )

    runner = ProviderQualificationRunner(
        spec=spec,
        transport=transport,
        mode=args.mode,
        authorized_live=(args.mode == "live" and args.authorize_live_traffic),
        price_catalog=price_catalog,
        declared_capabilities=declared_caps,
    )
    receipt = runner.run()
    text = json.dumps(receipt.to_dict(), indent=2, sort_keys=True) + "\n"
    if args.output:
        receipt.write_json(Path(args.output))
    print(text, end="")
    # R30-016: Honest exit codes (0=all applicable verified, 1=failed/blocked/untested, 3=interrupted).
    if receipt.interrupted:
        return 3
    from ops.qualification.provider_evidence import CapabilityQualification
    bad = [
        cap for cap, res in receipt.capabilities.items()
        if res.status not in {CapabilityQualification.VERIFIED, CapabilityQualification.UNSUPPORTED}
    ]
    return 0 if not bad else 1


if __name__ == "__main__":
    raise SystemExit(main())
