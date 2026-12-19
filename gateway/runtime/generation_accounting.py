"""Accounting policy compilation for runtime generations."""
from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any


def _gateway_setting(name: str, default: str = "") -> str:
    """Read canonical Locus settings with legacy compatibility fallback.

    Generation builders can call accounting directly, so they must not rely
    on the HTTP config loader first copying LOCUS_* into FI_GW_* aliases.
    """
    canonical = "LOCUS_" + name
    if canonical in os.environ:
        return os.environ[canonical]
    for prefix in ("FI_GW_", "FI_GATEWAY_"):
        legacy = prefix + name
        if legacy in os.environ:
            return os.environ[legacy]
    return default


def _accounting_mode() -> str:
    return _gateway_setting("ACCOUNTING_MODE", "memory").strip().lower()


def _budget_mode() -> str:
    return _gateway_setting("BUDGET_MODE", "observe").strip().lower()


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

    Operators declare the deployment shape with LOCUS_PROCESS_COUNT
    (legacy FI_GW_PROCESS_COUNT; default 1). Under
    LOCUS_BUDGET_MODE=enforce with a count above 1, startup fails unless
    LOCUS_RESERVATION_AUTHORITY names a supported
    cross-process reservation authority -- none is implemented yet,
    so multi-process enforce is rejected with this diagnostic until
    the shared atomic reservation ledger lands (a separate
    architecture migration, explicitly out of scope here). Observe
    mode denies nothing, so process count is irrelevant there; the
    default single-process configuration is unaffected everywhere.
    """
    raw = _gateway_setting("PROCESS_COUNT").strip()
    if not raw:
        count = 1
    else:
        try:
            count = int(raw)
        except (TypeError, ValueError):
            raise RuntimeError(
                "LOCUS_PROCESS_COUNT=%r is not an integer process "
                "count" % (raw,))
        if count < 1:
            raise RuntimeError(
                "LOCUS_PROCESS_COUNT=%r must be at least 1" % (raw,))
    if count <= 1 or budget != "enforce":
        return None
    authority = _gateway_setting("RESERVATION_AUTHORITY").strip().lower()
    if authority in SUPPORTED_RESERVATION_AUTHORITIES:
        return None
    raise RuntimeError(
        "LOCUS_BUDGET_MODE=enforce with LOCUS_PROCESS_COUNT=%d: "
        "enforced budgets cannot share an accounting domain across "
        "processes because reservations are coordinated in memory "
        "per process (each process would admit to the full limit). "
        "Set LOCUS_RESERVATION_AUTHORITY to a supported cross-process "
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
    optional ``LOCUS_GLOBAL_DAILY_SPEND_USD`` env adds a gateway-wide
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
    raw_global = _gateway_setting("GLOBAL_DAILY_SPEND_USD").strip()
    if raw_global:
        try:
            cap = Decimal(raw_global)
        except Exception as exc:
            raise RuntimeError(
                "LOCUS_GLOBAL_DAILY_SPEND_USD is not a valid decimal: %r"
                % (raw_global,)) from exc
        if cap < 0:
            raise RuntimeError(
                "LOCUS_GLOBAL_DAILY_SPEND_USD must be non-negative")
        limits.append(_Limit(BudgetScope.GLOBAL, BudgetPeriod.DAILY, cap))
    batch_budget = getattr(config, "batch_budget_usd", 0.0)
    if not batch_budget:
        raw_batch = _gateway_setting("BATCH_BUDGET_USD").strip()
        if raw_batch:
            try:
                batch_budget = float(raw_batch)
            except Exception:
                pass
    if batch_budget and batch_budget > 0:
        limits.append(_Limit(
            BudgetScope.BATCH,
            BudgetPeriod.DAILY,
            Decimal(str(batch_budget)),
            is_batch=True,
        ))
    return limits


def _compile_input_token_limits(config: Any) -> dict[str, int]:
    """Compile configured daily input-token caps without accepting weak identity."""
    quotas = getattr(config, "client_quotas", None) or {}
    limits: dict[str, int] = {}
    for client, grant in quotas.items():
        if not isinstance(grant, Mapping):
            raise RuntimeError(
                f"client quota for {client!r} must be a mapping of "
                "quota keys to numbers")
        raw = grant.get("max_input_tokens_per_day", 0)
        if raw is None:
            continue
        try:
            value = int(raw)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"max_input_tokens_per_day for {client!r} must be an integer"
            ) from exc
        if isinstance(raw, bool) or value < 0 or str(raw).strip() not in (
                str(value), "+" + str(value)):
            raise RuntimeError(
                f"max_input_tokens_per_day for {client!r} must be a "
                "non-negative integer")
        if value:
            limits[str(client)] = value
    if not limits:
        return limits

    from dataclasses import replace
    from gateway.config_routes import (
        environment_overrides, resolve_environments,
    )
    environments = resolve_environments(config)
    insecure = sorted(
        name for name in environments
        if getattr(replace(config, **environment_overrides(name, config)),
                   "client_identity_mode", "cooperative") != "authenticated")
    if insecure:
        raise RuntimeError(
            "max_input_tokens_per_day requires authenticated client identity "
            "on every route; cooperative identity is caller-selected "
            "(" + ", ".join(insecure) + ")")
    return limits


def _accounting_policy_signature(config: Any, ledger_path: Any,
                                   prices_path: Any, prices_digest: Any,
                                   limits: Any,
                                   input_token_limits: Any = None) -> Any:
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
            lim.account or "", bool(getattr(lim, "is_batch", False)),
        ))
    return (
        ledger_path, prices_path, prices_digest, tuple(sorted(key)),
        tuple(sorted((input_token_limits or {}).items())),
    )


def _build_accounting_service(config: Any, previous: Any = None) -> Any:
    """Construct (or reuse) the generation's accounting service.

    Storage (``LOCUS_ACCOUNTING_MODE``) and enforcement
    (``LOCUS_BUDGET_MODE``) are independent settings -- ``durable``
    storage is NOT enforcement:

    - ``disabled``: no service; the coordinator skips preflight/record.
    - ``memory`` (default): in-process ledger.
    - ``durable``/``sqlite``: SQLite WAL ledger at ``LOCUS_LEDGER_PATH``
      so spend survives restarts; startup fails loudly when the path is
      missing or unwritable.

    Budget mode:

    - ``observe`` (default): unbounded guard -- every attempt is
      accounted, nothing is denied. A valid price file
      (``LOCUS_PRICES_PATH``), when given, prices actual recorded usage;
      otherwise an empty price table records everything unpriced.
    - ``enforce``: strictly-priced guard compiled from real limits
      (per-client quota caps + optional global daily cap) over a
      validated price file (``LOCUS_PRICES_PATH``) on durable storage.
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

    Fail-closed: ``LOCUS_REQUIRE_PRICING=1`` demands a validly
    configured price source -- it raises only when pricing is required
    but no usable price file exists, not whenever the flag is set.
    """
    import hashlib

    from gateway.accounting.budgets import BudgetGuard
    from gateway.accounting.pricing import PriceTable
    from gateway.accounting.service import AccountingService

    mode = _accounting_mode()
    budget = _budget_mode()
    if budget not in ("observe", "enforce"):
        raise RuntimeError(
            f"unknown LOCUS_BUDGET_MODE={budget!r}; expected 'observe' "
            "or 'enforce'")
    input_token_limits = _compile_input_token_limits(config)
    if input_token_limits and mode not in ("durable", "sqlite"):
        raise RuntimeError(
            "max_input_tokens_per_day requires durable accounting: set "
            "LOCUS_ACCOUNTING_MODE=durable with LOCUS_LEDGER_PATH")
    if mode in ("disabled", "off", "none"):
        return None, []

    require_pricing = _gateway_setting(
        "REQUIRE_PRICING").strip().lower() in (
        "1", "true", "yes", "on",
    )
    prices_path = _gateway_setting("PRICES_PATH").strip() or None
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
            "LOCUS_BUDGET_MODE=enforce requires LOCUS_PRICES_PATH: "
            "enforced spending needs a validated price file."
        )
    elif require_pricing:
        raise RuntimeError(
            "LOCUS_REQUIRE_PRICING is set but no price source is "
            "configured: set LOCUS_PRICES_PATH to a validated price "
            "file. Pricing is required, but none is validly configured."
        )

    ledger_path = _gateway_setting("LEDGER_PATH").strip() or None
    if budget == "enforce" and mode not in ("durable", "sqlite"):
        raise RuntimeError(
            "LOCUS_BUDGET_MODE=enforce requires durable accounting "
            "storage: set LOCUS_ACCOUNTING_MODE=durable (or sqlite) "
            "with LOCUS_LEDGER_PATH. In-process ledgers cannot "
            "coordinate reservations across restarts."
        )
    _check_multiprocess_envelope(
        "enforce" if input_token_limits else budget)
    if mode in ("durable", "sqlite") and not ledger_path:
        raise RuntimeError(
            "durable accounting storage requires LOCUS_LEDGER_PATH"
        )

    limits = _compile_spend_limits(config, None) if budget == "enforce" else []
    if budget == "enforce" and not limits:
        raise RuntimeError(
            "LOCUS_BUDGET_MODE=enforce has no configured spend "
            "limits: set per-client max_daily/max_monthly_spend_usd "
            "quotas, LOCUS_GLOBAL_DAILY_SPEND_USD, or LOCUS_BATCH_BUDGET_USD."
        )
    signature = (
        mode, budget,
        _accounting_policy_signature(
            config, ledger_path, prices_path, prices_digest, limits,
            input_token_limits),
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
            ledger_path,
            exclusive=(budget == "enforce" or bool(input_token_limits)))
        fresh_open = True
    elif mode in ("memory", ""):
        from gateway.accounting.ledger import SpendLedger

        ledger = SpendLedger()
    else:
        raise RuntimeError(
            f"unknown LOCUS_ACCOUNTING_MODE={mode!r}; expected 'disabled', "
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
                input_token_limits=input_token_limits,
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
                input_token_limits=input_token_limits,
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
    service.share_input_token_state_with(prev_service)
    return service, uncertain
