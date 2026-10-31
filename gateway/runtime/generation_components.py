"""Compile policy, routing, provider, and accounting generation components."""
from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any, Dict

def _build_principal_resolver(config: Any) -> Any:
    from gateway.security import PrincipalResolver

    return PrincipalResolver(
        permissions_by_client=getattr(config, "client_permissions", {}),
        quotas_by_client=getattr(config, "client_quotas", {}),
    )


def _shared_admission_requested(config: Any = None) -> bool:
    """Use one gateway budget whenever a generation serves multiple routes.

    The environment switch remains an opt-in for a single-route deployment.
    Multi-route generations always share the configured global ceiling; a
    per-environment copy silently multiplies the advertised gateway limit.
    """
    if os.environ.get("FI_GW_SHARED_ADMISSION", "").strip().lower() in (
        "1", "true", "yes", "on",
    ):
        return True
    if config is not None:
        try:
            from gateway.config import resolve_environments
            return len(resolve_environments(config)) > 1
        except Exception:
            # Candidate validation reports malformed route configuration;
            # do not invent a multi-route topology here.
            return False
    return False


def _operational_views_requested() -> bool:
    return os.environ.get("FI_GW_OPERATIONAL_VIEWS", "").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _accounting_mode() -> str:
    return os.environ.get("FI_GW_ACCOUNTING_MODE", "memory").strip().lower()


def _budget_mode() -> str:
    return os.environ.get("FI_GW_BUDGET_MODE", "observe").strip().lower()


#: Supported cross-process reservation authorities for enforced
#: budgets. Empty: no shared reservation authority is implemented in
#: this release, so any multi-process deployment sharing an
#: accounting domain is rejected under enforce (fail closed).
SUPPORTED_RESERVATION_AUTHORITIES = frozenset()


def _check_multiprocess_envelope(budget: str) -> None:
    """Reject enforced multi-process operation without a shared authority.

    Budget reservations are coordinated in memory per process: two
    independent gateway processes would each admit to the full limit
    against the same accounting domain, even when they share one
    durable spend ledger (whose rows record settled spend, not live
    holds -- SQLite persistence alone is not enforcement). The same
    ledger file opened twice is already refused by the ledger's
    exclusive claim; this envelope covers the rest: separate ledger
    files (or separate hosts) behind one logical limit.

    Operators declare the deployment shape with FI_GW_PROCESS_COUNT
    (default 1). Under FI_GW_BUDGET_MODE=enforce with a count above 1,
    startup fails unless FI_GW_RESERVATION_AUTHORITY names a supported
    cross-process reservation authority -- none is implemented yet,
    so multi-process enforce is rejected with this diagnostic until
    the shared atomic reservation ledger lands (a separate
    architecture migration, explicitly out of scope here). Observe
    mode denies nothing, so process count is irrelevant there; the
    default single-process configuration is unaffected everywhere.
    """
    raw = os.environ.get("FI_GW_PROCESS_COUNT", "").strip()
    if not raw:
        count = 1
    else:
        try:
            count = int(raw)
        except (TypeError, ValueError):
            raise RuntimeError(
                "FI_GW_PROCESS_COUNT=%r is not an integer process "
                "count" % (raw,))
        if count < 1:
            raise RuntimeError(
                "FI_GW_PROCESS_COUNT=%r must be at least 1" % (raw,))
    if count <= 1 or budget != "enforce":
        return None
    authority = os.environ.get(
        "FI_GW_RESERVATION_AUTHORITY", "").strip().lower()
    if authority in SUPPORTED_RESERVATION_AUTHORITIES:
        return None
    raise RuntimeError(
        "FI_GW_BUDGET_MODE=enforce with FI_GW_PROCESS_COUNT=%d: "
        "enforced budgets cannot share an accounting domain across "
        "processes because reservations are coordinated in memory "
        "per process (each process would admit to the full limit). "
        "Set FI_GW_RESERVATION_AUTHORITY to a supported cross-process "
        "reservation authority; none is implemented in this release "
        "(supported: none), so run a single gateway process per "
        "accounting domain. The same ledger file opened by a second "
        "live process is already refused by the ledger exclusive "
        "claim; this envelope covers separate files/hosts behind one "
        "logical limit. Multi-process enforcement needs the shared "
        "atomic reservation ledger (not implemented; out of scope)."
        % (count,))
    return None


def _compile_spend_limits(config: Any, ledger: Any) -> list:
    """Compile enforceable spend limits from actual configuration.

    Per-client daily/monthly USD caps come from ``client_quotas`` (the
    same quota map admission already enforces for concurrency); an
    optional ``FI_GW_GLOBAL_DAILY_SPEND_USD`` env adds a gateway-wide
    daily cap shared across routes. No configured limit means nothing
    to enforce -- the caller must fail closed rather than run an
    "enforce" mode with an empty guard.
    """
    from decimal import Decimal

    from gateway.accounting.budgets import (
        BudgetPeriod,
        BudgetScope,
        _Limit,
    )

    limits = []
    quotas = getattr(config, "client_quotas", None) or {}
    for client, grant in quotas.items():
        # Frozen installed configs expose read-only mappings here, not
        # plain dicts -- accept any Mapping. Anything else is a malformed
        # enforced limit and must raise, never be silently skipped (a
        # skipped client quota is a silently unenforced spending cap).
        if not isinstance(grant, Mapping):
            raise RuntimeError(
                f"client quota for {client!r} must be a mapping of "
                f"quota keys to numbers, got {type(grant).__name__}")
        for key, period in (("max_daily_spend_usd", BudgetPeriod.DAILY),
                            ("max_monthly_spend_usd", BudgetPeriod.MONTHLY)):
            raw = grant.get(key)
            if raw is None:
                continue
            try:
                cap = Decimal(str(raw))
            except Exception as exc:
                raise RuntimeError(
                    f"client quota {key!r} for {client!r} is not a "
                    f"number: {raw!r}") from exc
            if not cap.is_finite():
                raise RuntimeError(
                    f"client quota {key!r} for {client!r} must be "
                    f"finite, got {raw!r}")
            if cap < 0:
                raise RuntimeError(
                    f"client quota {key!r} for {client!r} must be "
                    f"non-negative, got {raw!r}")
            if cap == 0:
                # Documented unlimited semantics: zero means no cap, the
                # same as an absent key. Compiling a zero limit would
                # flip unlimited to deny-all.
                continue
            limits.append(_Limit(
                BudgetScope.CLIENT, period, cap, client_identity=client))
    raw_global = os.environ.get("FI_GW_GLOBAL_DAILY_SPEND_USD", "").strip()
    if raw_global:
        try:
            cap = Decimal(raw_global)
        except Exception as exc:
            raise RuntimeError(
                "FI_GW_GLOBAL_DAILY_SPEND_USD is not a valid decimal: %r"
                % (raw_global,)) from exc
        if cap < 0:
            raise RuntimeError(
                "FI_GW_GLOBAL_DAILY_SPEND_USD must be non-negative")
        limits.append(_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, cap))
    return limits


def _compile_declared_provider_bindings(config: Any) -> Dict[str, Any]:
    """Validate file-declared ``[[providers]]`` and install adapters.

    Every declared provider must resolve through the adapter registry;
    an unregistered name fails generation construction loudly unless
    the explicit legacy-passthrough opt-in
    (``FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH=1``) is set --
    the same rule as the environment binding table, so a typo'd
    provider can never sit silently inert in configuration. Bindings
    are built fresh from the candidate every time and never inherited,
    so removing a provider removes its adapter. Returns
    ``{provider_name: adapter}`` (empty when nothing is declared).
    """
    from gateway.providers import UnknownProviderError
    from gateway.providers.registry import get

    declared = getattr(config, "declared_providers", None) or ()
    bindings: Dict[str, Any] = {}
    if not declared:
        return bindings
    passthrough = os.environ.get(
        "FI_GW_ALLOW_UNREGISTERED_PROVIDER_PASSTHROUGH", "",
    ).strip().lower() in ("1", "true", "yes", "on")
    for entry in declared:
        name = (entry.get("name", "") if isinstance(entry, Mapping)
                else "")
        if not name:
            continue
        try:
            bindings[name] = get(name)
        except UnknownProviderError:
            if passthrough:
                continue
            raise
    return bindings


def _validate_declared_spec_references(config: Any,
                                       environments: Any) -> None:
    """Fail closed on dangling model spec references.

    A declared model naming an account that is neither a declared
    ``[[accounts]]`` entry nor a known route, or an environment that is
    not a known environment, can never execute: the credential lookup
    and the route selection would both miss. Reject the candidate at
    generation construction instead of routing half-configured.
    """
    from gateway.config import declared_model_specs

    declared = getattr(config, "declared_accounts", None) or ()
    account_names = {
        entry.get("name", "") for entry in declared
        if isinstance(entry, Mapping)
    }
    known_accounts = set(account_names) | set(environments or {})
    known_envs = set(environments or {})
    for spec in declared_model_specs(config):
        account = spec.get("account", "")
        if account and account not in known_accounts:
            raise ValueError(
                f"declared model {spec.get('model_id', '')!r} references "
                f"unknown account {account!r}")
        environment = spec.get("environment", "")
        if environment and environment not in known_envs:
            raise ValueError(
                f"declared model {spec.get('model_id', '')!r} references "
                f"unknown environment {environment!r}")


def _build_model_router(config: Any) -> Any:
    """Compile declared ``[[models]]`` into a fresh Router per generation.

    Declarative routing state is rebuilt from the candidate every time:
    the previous generation's router is never inherited, so removing a
    model from the configuration removes it from routing instead of
    leaving a stale executable target behind. No declarations means no
    router (None) -- legacy model resolution is unchanged and stays
    opt-in. A duplicate or misshapen declaration raises instead of
    partially installing.
    """
    from gateway.config import declared_model_specs
    from gateway.models.registry import ModelRegistry
    from gateway.router.policy import RoutingPolicy
    from gateway.router.resolver import Router

    specs = declared_model_specs(config)
    if not specs:
        return None
    return Router(ModelRegistry(specs), RoutingPolicy())


def _accounting_policy_signature(config: Any, ledger_path: Any,
                                   prices_path: Any, prices_digest: Any,
                                   limits: Any) -> Any:
    """Comparable identity of one generation's accounting policy.

    Storage backend, budget mode, ledger location, price content, and
    every compiled monetary limit. Two generations with equal
    signatures enforce identical policy over (possibly) shared state;
    any difference forces a rebuild so new pricing/limits apply to new
    work while outstanding reservations migrate (see below).
    """
    key = []
    for lim in limits:
        key.append((
            lim.scope.name, lim.period.name, str(lim.limit),
            lim.client_identity or "", lim.provider or "",
            lim.account or "",
        ))
    return (ledger_path, prices_path, prices_digest, tuple(sorted(key)))


def _build_accounting_service(config: Any, previous: Any = None) -> Any:
    """Construct (or reuse) the generation's accounting service.

    Storage (``FI_GW_ACCOUNTING_MODE``) and enforcement
    (``FI_GW_BUDGET_MODE``) are independent settings -- ``durable``
    storage is NOT enforcement:

    - ``disabled``: no service; the coordinator skips preflight/record.
    - ``memory`` (default): in-process ledger.
    - ``durable``/``sqlite``: SQLite WAL ledger at ``FI_GW_LEDGER_PATH``
      so spend survives restarts; startup fails loudly when the path is
      missing or unwritable.

    Budget mode:

    - ``observe`` (default): unbounded guard -- every attempt is
      accounted, nothing is denied. A valid price file
      (``FI_GW_PRICES_PATH``), when given, prices actual recorded usage;
      otherwise an empty price table records everything unpriced.
    - ``enforce``: strictly-priced guard compiled from real limits
      (per-client quota caps + optional global daily cap) over a
      validated price file (``FI_GW_PRICES_PATH``) on durable storage.
      Missing prices, missing limits, or non-durable storage raise at
      startup instead of silently running observe-only. Unquantified
      uncertain liabilities deny their scope until reconciled.

    A previous generation's service is reused wholesale only when the
    full policy signature matches (modes, ledger location, price
    content, compiled limits). On any policy change the ledger object
    is preserved when storage is unchanged and the rebuilt guard SHARES
    the previous guard's live reservation state (lock, holds,
    liabilities) from birth -- nothing is repointed, moved, or cleared
    during preparation, so rejecting the candidate changes nothing
    observable. The new pricing/limits govern new work while in-flight
    reservations settle through the shared state. A freshly opened
    ledger is closed again if the candidate fails before publication,
    so a rejected reload never leaks a connection or ownership claim.
    When a durable ledger is freshly opened,
    dispatched-but-unsettled attempts left by a killed process are
    reconciled to UNCERTAIN (returned alongside the service) -- never
    silently released as if no spending occurred.

    Fail-closed: ``FI_GW_REQUIRE_PRICING=1`` demands a validly
    configured price source -- it raises only when pricing is required
    but no usable price file exists, not whenever the flag is set.
    """
    import hashlib

    from gateway.accounting.budgets import BudgetGuard
    from gateway.accounting.pricing import PriceTable
    from gateway.accounting.service import AccountingService

    mode = _accounting_mode()
    if mode in ("disabled", "off", "none"):
        return None, []
    budget = _budget_mode()
    if budget not in ("observe", "enforce"):
        raise RuntimeError(
            f"unknown FI_GW_BUDGET_MODE={budget!r}; expected 'observe' "
            "or 'enforce'")

    require_pricing = os.environ.get(
        "FI_GW_REQUIRE_PRICING", "").strip().lower() in (
        "1", "true", "yes", "on",
    )
    prices_path = os.environ.get("FI_GW_PRICES_PATH", "").strip() or None
    prices_digest = None
    prices: Any = None
    if prices_path is not None:
        from gateway.accounting.pricing import load_price_table

        try:
            with open(prices_path, "rb") as handle:
                prices_digest = hashlib.sha256(handle.read()).hexdigest()
        except OSError as exc:
            raise RuntimeError(
                "cannot read price file %r: %s" % (prices_path, exc)
            ) from exc
        try:
            prices = load_price_table(prices_path)
        except ValueError as exc:
            raise RuntimeError(
                "invalid price file %r: %s" % (prices_path, exc)) from exc
    elif budget == "enforce":
        raise RuntimeError(
            "FI_GW_BUDGET_MODE=enforce requires FI_GW_PRICES_PATH: "
            "enforced spending needs a validated price file."
        )
    elif require_pricing:
        raise RuntimeError(
            "FI_GW_REQUIRE_PRICING is set but no price source is "
            "configured: set FI_GW_PRICES_PATH to a validated price "
            "file. Pricing is required, but none is validly configured."
        )

    ledger_path = os.environ.get("FI_GW_LEDGER_PATH", "").strip() or None
    if budget == "enforce" and mode not in ("durable", "sqlite"):
        raise RuntimeError(
            "FI_GW_BUDGET_MODE=enforce requires durable accounting "
            "storage: set FI_GW_ACCOUNTING_MODE=durable (or sqlite) "
            "with FI_GW_LEDGER_PATH. In-process ledgers cannot "
            "coordinate reservations across restarts."
        )
    _check_multiprocess_envelope(budget)
    if mode in ("durable", "sqlite") and not ledger_path:
        raise RuntimeError(
            "durable accounting storage requires FI_GW_LEDGER_PATH"
        )

    limits = _compile_spend_limits(config, None) if budget == "enforce" else []
    if budget == "enforce" and not limits:
        raise RuntimeError(
            "FI_GW_BUDGET_MODE=enforce has no configured spend "
            "limits: set per-client max_daily/max_monthly_spend_usd "
            "quotas or FI_GW_GLOBAL_DAILY_SPEND_USD."
        )
    signature = (
        mode, budget,
        _accounting_policy_signature(
            config, ledger_path, prices_path, prices_digest, limits),
    )

    prev_service = getattr(previous, "accounting_service", None)
    if (prev_service is not None
            and getattr(prev_service, "accounting_policy", None)
            == signature):
        return prev_service, []

    # Policy changed (or first build): rebuild guard/prices/service, but
    # keep the ledger object whenever storage is unchanged so spend
    # history, lifecycle markers, and the open connection survive the
    # reload. Outstanding reservations migrate to the new guard; new
    # pricing and limits govern new work.
    prev_ledger = getattr(prev_service, "ledger", None)
    prev_guard = getattr(prev_service, "guard", None)
    prev_signature = getattr(prev_service, "accounting_policy", None)
    # Signature shape: (mode, budget, (ledger_path, prices_path,
    # prices_digest, limits_key)). The ledger object is reusable only
    # when both the mode and the ledger location are unchanged.
    reuse_ledger = (
        prev_ledger is not None
        and isinstance(prev_signature, tuple)
        and len(prev_signature) == 3
        and prev_signature[0] == mode
        and isinstance(prev_signature[2], tuple)
        and prev_signature[2][0] == ledger_path
    )
    fresh_open = False
    if reuse_ledger:
        ledger = prev_ledger
    elif mode in ("durable", "sqlite"):
        from gateway.accounting.ledger import SqliteSpendLedger

        # Spend holds are process-local: enforced multi-process
        # operation would silently split limits, so the exclusive claim
        # fails a second live process closed instead. Observe-mode and
        # memory ledgers are unaffected.
        ledger = SqliteSpendLedger(
            ledger_path, exclusive=(budget == "enforce"))
        fresh_open = True
    elif mode in ("memory", ""):
        from gateway.accounting.ledger import SpendLedger

        ledger = SpendLedger()
    else:
        raise RuntimeError(
            f"unknown FI_GW_ACCOUNTING_MODE={mode!r}; expected 'disabled', "
            "'memory', 'durable', or 'sqlite'"
        )
    shared_state_guard = (
        prev_guard if prev_guard is not None and prev_guard._ledger is ledger
        else None
    )
    try:
        if budget == "enforce":
            if shared_state_guard is not None:
                guard = shared_state_guard.with_policy(
                    tuple(limits), deny_unquantified=True)
            else:
                guard = BudgetGuard(
                    ledger, tuple(limits), deny_unquantified=True)
            service = AccountingService(
                ledger, guard, prices, strict_unpriced=True,
            )
        else:
            if shared_state_guard is not None:
                guard = shared_state_guard.with_policy(
                    BudgetGuard.unbounded_global(ledger)._limits,
                    deny_unquantified=False,
                )
            else:
                guard = BudgetGuard.unbounded_global(ledger)
            table = (prices if prices is not None else PriceTable(
                provider="*", version="empty", rates={}))
            service = AccountingService(
                ledger, guard, table, strict_unpriced=False,
            )
        uncertain: list = []
        if fresh_open:
            uncertain = service.reconcile_unsettled()
    except Exception:
        if fresh_open:
            try:
                ledger.close()
            except Exception:
                pass
        raise
    service.accounting_mode = mode  # type: ignore[attr-defined]
    service.budget_mode = budget  # type: ignore[attr-defined]
    service.accounting_policy = signature  # type: ignore[attr-defined]
    # P0-04: a rebuilt service on the same ledger inherits the
    # previous generation's unresolved degraded/pending state, so a
    # policy reload can neither silently clear degraded admission nor
    # drop an interrupted settlement. Different ledgers share
    # nothing (different books).
    try:
        service.share_recovery_state_with(prev_service)
    except Exception:
        pass
    return service, uncertain


