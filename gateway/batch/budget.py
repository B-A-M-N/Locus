"""Minimum priced budget reservation/settlement for native batch jobs.

Reuses the EXISTING accounting authority (``gateway.accounting``):
reservation is an atomic ``BudgetGuard.reserve`` against the shared
spend ledger (no second ledger is created here). Settlement follows
the same provenance rule as the batch contract:

- provider usage is KNOWN (integer reported tokens on every settled
  request) -> record the attempt in the existing ledger and release
  the hold; the booked spend is the provider's number.
- otherwise -> retain the estimate as a conservative uncertain
  liability on the guard (``retain_liability``) until an operator
  reconciles it; the hold is released but the liability keeps counting
  against capacity.
- cancel/expire with partial results -> the completed (KNOWN) portion
  is recorded as spent, and the unproven remainder stays retained.

A priced reservation requires a positive integer ``estimate_micros``
(minimum priced: at least one microdollar). ``budget_usd <= 0`` with
no guard means unbounded/no reservation (documented gate); a positive
budget (or an explicitly supplied guard) without a valid estimate
fails closed typed.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
from typing import Any, Dict, Optional, Sequence, Mapping

from gateway.batch.job import JobUsageSummary, UsageProvenance, micros_to_usd
from gateway.batch.native_common import BatchBudgetNotConfigured


def validate_estimate_micros(estimate_micros: Any) -> int:
    """Minimum priced estimate: a positive int of microdollars.

    Bool/str/float/None/zero/negative estimates fail closed: an
    unpriced or zero-priced batch cannot be reserved as if it were
    within budget.
    """
    if isinstance(estimate_micros, bool) or not isinstance(estimate_micros, int):
        raise BatchBudgetNotConfigured(
            f"estimate_micros must be a positive int, got {estimate_micros!r}")
    if estimate_micros <= 0:
        raise BatchBudgetNotConfigured(
            f"estimate_micros must be > 0 (minimum priced reservation), "
            f"got {estimate_micros!r}")
    return int(estimate_micros)


def derive_batch_estimate_micros(
    requests: Any,
    *,
    prices: Any = None,
    accounting_service: Any = None,
    provider: str = "",
    account: str = "",
    client: str = "",
) -> Optional[int]:
    """Derive a conservative priced estimate in microdollars from requests.

    Returns ``None`` when unpriceable (missing pricing table, unknown model,
    or unpriced request). Fails closed -- never guesses or fabricates zero.
    """
    if not requests:
        return None
    if accounting_service is not None and prices is None:
        prices = getattr(accounting_service, "_prices", None)
    if prices is None:
        return None
    from gateway.accounting.pricing import observation_cost
    from gateway.accounting.usage import UsageObservation
    from gateway.providers.types import TokenCount, UsageProvenance as _Prov
    from gateway.usage import estimate_tokens

    total_cost = Decimal("0")
    for req in requests:
        if not isinstance(req, dict):
            continue
        model = str(req.get("model") or "").strip()
        if not model:
            return None
        # Estimate input tokens from serialized payload
        try:
            body = json.dumps(req, separators=(",", ":")).encode("utf-8")
            est_in = int(estimate_tokens(body))
            if est_in <= 0:
                est_in = 1
        except Exception:
            return None
        # Output cap: check max_tokens / max_completion_tokens (must be an explicit positive integer)
        max_out = req.get("max_tokens")
        if max_out is None:
            max_out = req.get("max_completion_tokens")
        if isinstance(max_out, bool) or not isinstance(max_out, int) or max_out <= 0:
            return None
        est_out = max_out
        obs = UsageObservation(
            provider=provider, account=account, model=model,
            route_id="batch", client_identity=client,
            credential_id="", credential_version="", attempt=0, wasted=False,
            timestamp=datetime.now(timezone.utc),
            input_tokens=TokenCount(est_in, _Prov.ESTIMATED),
            output_tokens=TokenCount(est_out, _Prov.ESTIMATED),
        )
        cost = observation_cost(obs, prices)
        if cost is None:
            # Model has no pricing in price table: fail closed
            return None
        total_cost += cost

    micros = int(math.ceil(total_cost * Decimal("1000000")))
    return max(micros, 1)


@dataclass
class BatchBudget:
    """One priced reservation plus its settlement state.

    ``hold`` is the existing ``BudgetHold`` from ``BudgetGuard``;
    ``guard``/``ledger`` are the existing accounting authorities.
    Settlement is idempotent: a second settle is a no-op.
    """

    hold: Any
    guard: Any
    job_id: str
    client: str
    provider: str
    account: str
    model: str
    estimate_micros: int
    amount: Decimal
    ledger: Any = None
    settled: bool = field(default=False)
    outcome: str = ""
    store: Any = None
    accounting_service: Any = None

    # -- settlement helpers -------------------------------------------------

    def _record_single_attempt(
        self,
        *,
        model: str,
        input_tokens: int,
        output_tokens: int,
        attempt_id: str,
    ) -> Optional[Decimal]:
        """Record one attempt and return its Decimal cost, or None if unpriced/failed."""
        if not model or not str(model).strip():
            return None
        if self.ledger is None and self.accounting_service is None:
            return None
        from gateway.accounting.usage import UsageObservation
        from gateway.providers.types import TokenCount, UsageProvenance as _Prov

        observation = UsageObservation(
            provider=self.provider, account=self.account, model=model.strip(),
            route_id="batch", client_identity=self.client,
            credential_id="", credential_version="", attempt=1, wasted=False,
            timestamp=datetime.now(timezone.utc),
            input_tokens=TokenCount(int(input_tokens), _Prov.REPORTED),
            output_tokens=TokenCount(int(output_tokens), _Prov.REPORTED),
        )

        cost = None
        if self.accounting_service is not None and hasattr(self.accounting_service, "record_attempt"):
            try:
                entry = self.accounting_service.record_attempt(
                    observation,
                    attempt_id=attempt_id,
                    logical_id=self.job_id,
                )
                cost = getattr(entry, "cost", None)
                if cost is not None and not isinstance(cost, Decimal):
                    cost = Decimal(str(cost))
            except Exception:
                cost = None
            return cost

        # Direct ledger fallback
        prices = None
        if self.accounting_service is not None:
            prices = getattr(self.accounting_service, "_prices", None)
        if prices is None:
            prices = getattr(self, "prices", None)
        if prices is None and self.guard is not None:
            prices = getattr(self.guard, "_prices", None)

        pricing_configured = (prices is not None)
        version = "provider-reported"

        if prices is not None:
            try:
                from gateway.accounting.pricing import observation_cost, lookup_result
                cost = observation_cost(observation, prices)
                if cost is not None:
                    res = lookup_result(prices, observation)
                    version = getattr(res, "version", "") or "provider-reported"
            except Exception:
                cost = None

        if cost is None and pricing_configured:
            return None

        from gateway.accounting.ledger_types import SpendEntry
        entry = SpendEntry(
            observation=observation, cost=cost, priced=cost is not None,
            price_version=version,
            provider=self.provider,
            account=self.account, model=model.strip(), route_id="batch",
            client_identity=self.client, credential_id="",
            credential_version="", attempt=1, wasted=False,
            recorded_at=datetime.now(timezone.utc),
            attempt_id=attempt_id, logical_id=self.job_id)
        try:
            record = getattr(self.ledger, "record_idempotent", None)
            if callable(record):
                record(entry)
            elif self.ledger is not None and hasattr(self.ledger, "record"):
                self.ledger.record(entry)
        except Exception:
            return None

        if cost is None:
            return Decimal("0")
        return cost

    def _record_attempt(self, *, input_tokens: Optional[int],
                        output_tokens: Optional[int],
                        model: Optional[str] = None) -> Optional[Decimal]:
        """Book a provider-reported attempt into the EXISTING ledger."""
        m = model or self.model
        if not m or input_tokens is None or output_tokens is None:
            return None
        return self._record_single_attempt(
            model=m,
            input_tokens=int(input_tokens),
            output_tokens=int(output_tokens),
            attempt_id=f"batch-{self.job_id}",
        )

    def _retain(self, note: str, amount: Optional[Decimal] = None, status: str = "retained") -> None:
        amt = self.amount if amount is None else amount
        if amt < Decimal("0"):
            amt = Decimal("0")
        if self.guard is not None:
            self.guard.retain_liability(
                reservation_id=str(getattr(self.hold, "reservation_id", "") or self.job_id),
                attempt_id=f"batch-{self.job_id}",
                client_identity=self.client, provider=self.provider,
                account=self.account,
                is_batch=True,
                amount=amt,
                note=note)
        if self.store is not None and hasattr(self.store, "update_budget_reservation"):
            updated = False
            try:
                updated = self.store.update_budget_reservation(
                    self.job_id,
                    status=status,
                    outcome=note,
                    amount_usd=float(amt),
                )
            except Exception as exc:
                if self.guard is not None and hasattr(self.guard, "mark_degraded"):
                    self.guard.mark_degraded({
                        "job_id": self.job_id,
                        "phase": "update_budget_reservation",
                        "error": str(exc),
                    })
                if self.accounting_service is not None and hasattr(self.accounting_service, "_degraded"):
                    self.accounting_service._degraded.append({
                        "phase": "batch_reservation_persistence",
                        "attempt_id": f"batch-{self.job_id}",
                        "error": str(exc),
                    })
                raise

            if not updated:
                err_msg = f"update_budget_reservation returned False for job {self.job_id} (missing reservation row)"
                if self.guard is not None and hasattr(self.guard, "mark_degraded"):
                    self.guard.mark_degraded({
                        "job_id": self.job_id,
                        "phase": "update_budget_reservation_missing_row",
                        "error": err_msg,
                    })
                if self.accounting_service is not None and hasattr(self.accounting_service, "_degraded"):
                    self.accounting_service._degraded.append({
                        "phase": "batch_reservation_persistence_missing_row",
                        "attempt_id": f"batch-{self.job_id}",
                        "error": err_msg,
                    })
                raise RuntimeError(err_msg)

    def settle(self, usage: Optional[JobUsageSummary] = None, *,
               results: Optional[Sequence[Any]] = None,
               terminal: str = "completed") -> str:
        """Settle on provider results and usage.

        Every completed billable request must book a priced amount before exposure
        is released. If any billable request cannot be priced or recorded, exposure
        is retained as an uncertain liability and hold is released.

        Requests that failed without definitive proof of zero usage remain retained
        as uncertain liabilities to avoid leaking budget exposure.
        """
        if self.settled:
            return self.outcome

        # If results not provided directly, try to get from store
        if results is None and self.store is not None and hasattr(self.store, "get_job"):
            try:
                job = self.store.get_job(self.job_id)
                if job is not None and getattr(job, "results", None):
                    results = job.results
            except Exception:
                results = None

        priced_entries: List[Decimal] = []
        settlement_failed = False
        failure_reason = ""
        uncertain_requests = False

        if results:
            for i, r in enumerate(results):
                outcome = getattr(r, "outcome", None)
                if outcome is not None and hasattr(outcome, "value"):
                    outcome = outcome.value
                elif isinstance(r, dict):
                    outcome = r.get("outcome")
                status = getattr(r, "status", None) if not isinstance(r, dict) else r.get("status")

                is_completed = (str(outcome).lower() in ("completed", "succeeded")) or (
                    status is not None and isinstance(status, int) and 200 <= status < 300
                )
                if not is_completed:
                    # Check if request has definitive proof of no billing / 0 tokens
                    r_usage = getattr(r, "usage", None) if not isinstance(r, dict) else r.get("usage")
                    inp = getattr(r_usage, "input_tokens", None) if r_usage else None
                    out = getattr(r_usage, "output_tokens", None) if r_usage else None
                    in_v = getattr(inp, "value", None) if inp is not None else None
                    out_v = getattr(out, "value", None) if out is not None else None

                    in_prov = getattr(inp, "provenance", None) if inp is not None else None
                    if in_prov is not None and hasattr(in_prov, "value"):
                        in_prov = in_prov.value
                    out_prov = getattr(out, "provenance", None) if out is not None else None
                    if out_prov is not None and hasattr(out_prov, "value"):
                        out_prov = out_prov.value

                    proven_zero = (
                        in_v is not None and out_v is not None
                        and not isinstance(in_v, bool) and isinstance(in_v, int) and in_v == 0
                        and not isinstance(out_v, bool) and isinstance(out_v, int) and out_v == 0
                        and str(in_prov).lower() in ("known", "reported")
                        and str(out_prov).lower() in ("known", "reported")
                    )
                    evidence = getattr(r, "evidence", "") if not isinstance(r, dict) else r.get("evidence", "")
                    is_unbilled = str(evidence).lower() in ("confirmed_not_executed", "unbilled")
                    if not (proven_zero or is_unbilled):
                        uncertain_requests = True
                    continue

                r_model = (
                    getattr(r, "model", "")
                    if not isinstance(r, dict)
                    else r.get("model", "")
                ) or self.model
                if not r_model and self.store is not None and hasattr(self.store, "get_job"):
                    try:
                        job = self.store.get_job(self.job_id)
                        idx = getattr(r, "index", i) if not isinstance(r, dict) else r.get("index", i)
                        if job and job.requests and 0 <= idx < len(job.requests):
                            req_item = job.requests[idx]
                            r_model = str(getattr(req_item, "model", "") or (
                                req_item.get("model") if isinstance(req_item, dict) else ""
                            ) or "")
                    except Exception:
                        pass

                r_usage = getattr(r, "usage", None) if not isinstance(r, dict) else r.get("usage")
                inp = getattr(r_usage, "input_tokens", None) if r_usage else None
                out = getattr(r_usage, "output_tokens", None) if r_usage else None

                def _extract_int(tok: Any) -> Optional[int]:
                    if tok is None:
                        return None
                    prov = getattr(tok, "provenance", None)
                    if prov is not None and hasattr(prov, "value"):
                        prov = prov.value
                    if str(prov).lower() not in ("known", "reported"):
                        return None
                    val = getattr(tok, "value", None)
                    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                        return None
                    return val

                in_val = _extract_int(inp)
                out_val = _extract_int(out)

                if not r_model:
                    settlement_failed = True
                    failure_reason = f"missing_model_req_{i}"
                    break
                if in_val is None or out_val is None:
                    settlement_failed = True
                    failure_reason = f"unproven_usage_req_{i}"
                    break

                attempt_id = f"batch-{self.job_id}-{getattr(r, 'index', i) if not isinstance(r, dict) else r.get('index', i)}"
                cost = self._record_single_attempt(
                    model=r_model,
                    input_tokens=in_val,
                    output_tokens=out_val,
                    attempt_id=attempt_id,
                )
                if cost is None:
                    settlement_failed = True
                    failure_reason = f"unpriced_req_{i}_{r_model}"
                    break
                priced_entries.append(cost)
        elif usage is not None:
            inp = usage.input_tokens
            out = usage.output_tokens
            known = (
                inp is not None and out is not None
                and inp.provenance == UsageProvenance.KNOWN and inp.value is not None
                and not isinstance(inp.value, bool) and isinstance(inp.value, int)
                and out.provenance == UsageProvenance.KNOWN and out.value is not None
                and not isinstance(out.value, bool) and isinstance(out.value, int)
            )
            if not known or not self.model:
                settlement_failed = True
                failure_reason = "missing_model_or_unproven_usage"
            else:
                cost = self._record_single_attempt(
                    model=self.model,
                    input_tokens=int(inp.value),
                    output_tokens=int(out.value),
                    attempt_id=f"batch-{self.job_id}",
                )
                if cost is None:
                    settlement_failed = True
                    failure_reason = f"unpriced_model_{self.model}"
                else:
                    priced_entries.append(cost)
        else:
            settlement_failed = True
            failure_reason = "no_results_or_usage"

        if settlement_failed or uncertain_requests:
            total_priced_spend = sum(priced_entries, Decimal("0"))
            retained_amount = max(Decimal("0"), self.amount - total_priced_spend)
            status = "retained_partial" if (priced_entries and not settlement_failed) else "retained"
            note = f"settlement_retained:{failure_reason or 'uncertain_requests'}"
            try:
                self._retain(note, amount=retained_amount, status=status)
            except Exception:
                self.settled = False
                self.outcome = "degraded"
                raise
            if self.hold is not None and hasattr(self.hold, "release"):
                self.hold.release()
            self.settled = True
            self.outcome = status
            return self.outcome

        # All completed requests were successfully priced and recorded (and no uncertain requests)
        if self.store is not None and hasattr(self.store, "update_budget_reservation"):
            updated = False
            try:
                updated = self.store.update_budget_reservation(self.job_id, status="settled", outcome="settled")
            except Exception as exc:
                if self.guard is not None and hasattr(self.guard, "mark_degraded"):
                    self.guard.mark_degraded({
                        "job_id": self.job_id,
                        "phase": "update_budget_reservation_settled",
                        "error": str(exc),
                    })
                if self.accounting_service is not None and hasattr(self.accounting_service, "_degraded"):
                    self.accounting_service._degraded.append({
                        "phase": "batch_reservation_persistence_settled",
                        "attempt_id": f"batch-{self.job_id}",
                        "error": str(exc),
                    })
                self.settled = False
                self.outcome = "degraded"
                raise

            if not updated:
                err_msg = f"update_budget_reservation returned False for job {self.job_id} on settled (missing reservation row)"
                if self.guard is not None and hasattr(self.guard, "mark_degraded"):
                    self.guard.mark_degraded({
                        "job_id": self.job_id,
                        "phase": "update_budget_reservation_settled_missing_row",
                        "error": err_msg,
                    })
                if self.accounting_service is not None and hasattr(self.accounting_service, "_degraded"):
                    self.accounting_service._degraded.append({
                        "phase": "batch_reservation_persistence_settled_missing_row",
                        "attempt_id": f"batch-{self.job_id}",
                        "error": err_msg,
                    })
                self.settled = False
                self.outcome = "degraded"
                raise RuntimeError(err_msg)

        if self.hold is not None and hasattr(self.hold, "release"):
            self.hold.release()
        self.settled, self.outcome = True, "settled"
        return self.outcome

    def settle_partial(self, *, input_tokens: Optional[int],
                       output_tokens: Optional[int],
                       results: Optional[Sequence[Any]] = None,
                       terminal: str = "cancelled") -> Dict[str, Any]:
        """Cancel/expire reconciliation: book the spent (KNOWN) portion.

        The KNOWN portion (completed requests) is recorded in the
        ledger; the unproven remainder of the estimate stays retained
        as liability. Returns a small summary for the result artifact.
        """
        if self.settled:
            return {"outcome": self.outcome}
        known = input_tokens is not None and output_tokens is not None
        priced_entries: List[Decimal] = []
        if results:
            for i, r in enumerate(results):
                status = getattr(r, "status", None) if not isinstance(r, dict) else r.get("status")
                outcome = getattr(r, "outcome", None)
                if outcome is not None and hasattr(outcome, "value"):
                    outcome = outcome.value
                elif isinstance(r, dict):
                    outcome = r.get("outcome")
                is_completed = (str(outcome).lower() in ("completed", "succeeded")) or (
                    status is not None and isinstance(status, int) and 200 <= status < 300
                )
                if not is_completed:
                    continue
                r_model = (getattr(r, "model", "") if not isinstance(r, dict) else r.get("model", "")) or self.model
                r_usage = getattr(r, "usage", None) if not isinstance(r, dict) else r.get("usage")
                inp = getattr(r_usage, "input_tokens", None) if r_usage else None
                out = getattr(r_usage, "output_tokens", None) if r_usage else None
                in_v = getattr(inp, "value", None) if inp is not None else None
                out_v = getattr(out, "value", None) if out is not None else None
                if r_model and in_v is not None and out_v is not None:
                    attempt_id = f"batch-{self.job_id}-{getattr(r, 'index', i) if not isinstance(r, dict) else r.get('index', i)}"
                    cost = self._record_single_attempt(
                        model=r_model, input_tokens=int(in_v), output_tokens=int(out_v),
                        attempt_id=attempt_id)
                    if cost is not None:
                        priced_entries.append(cost)
        elif known and self.model:
            cost = self._record_attempt(input_tokens=int(input_tokens),  # type: ignore[arg-type]
                                        output_tokens=int(output_tokens))  # type: ignore[arg-type]
            if cost is not None:
                priced_entries.append(cost)

        total_priced_spend = sum(priced_entries, Decimal("0"))
        retained_amount = max(Decimal("0"), self.amount - total_priced_spend)
        status = "retained_partial" if priced_entries else "retained"
        try:
            self._retain(terminal, amount=retained_amount, status=status)
        except Exception:
            self.settled = False
            self.outcome = "degraded"
            raise
        if self.hold is not None and hasattr(self.hold, "release"):
            self.hold.release()
        self.settled, self.outcome = True, status
        return {
            "outcome": self.outcome,
            "spent_input_tokens": int(input_tokens) if known else None,
            "spent_output_tokens": int(output_tokens) if known else None,
            "retained_micros": int(retained_amount * 1_000_000),
        }

    def release_unspent(self) -> None:
        """Release with NO liability: proof of non-dispatch only.

        Callers must only use this when the provider provably never
        executed (e.g. a terminal 4xx validation rejection on submit).
        """
        if self.settled:
            return
        if self.store is not None and hasattr(self.store, "update_budget_reservation"):
            updated = False
            try:
                updated = self.store.update_budget_reservation(self.job_id, status="released_unspent", outcome="released_unspent")
            except Exception as exc:
                if self.guard is not None and hasattr(self.guard, "mark_degraded"):
                    self.guard.mark_degraded({
                        "job_id": self.job_id,
                        "phase": "update_budget_reservation_released_unspent",
                        "error": str(exc),
                    })
                if self.accounting_service is not None and hasattr(self.accounting_service, "_degraded"):
                    self.accounting_service._degraded.append({
                        "phase": "batch_reservation_persistence_released_unspent",
                        "attempt_id": f"batch-{self.job_id}",
                        "error": str(exc),
                    })
                self.settled = False
                self.outcome = "degraded"
                raise

            if not updated:
                err_msg = f"update_budget_reservation returned False for job {self.job_id} on released_unspent (missing reservation row)"
                if self.guard is not None and hasattr(self.guard, "mark_degraded"):
                    self.guard.mark_degraded({
                        "job_id": self.job_id,
                        "phase": "update_budget_reservation_released_unspent_missing_row",
                        "error": err_msg,
                    })
                if self.accounting_service is not None and hasattr(self.accounting_service, "_degraded"):
                    self.accounting_service._degraded.append({
                        "phase": "batch_reservation_persistence_released_unspent_missing_row",
                        "attempt_id": f"batch-{self.job_id}",
                        "error": err_msg,
                    })
                self.settled = False
                self.outcome = "degraded"
                raise RuntimeError(err_msg)

        if self.hold is not None and hasattr(self.hold, "release"):
            self.hold.release()
        self.settled, self.outcome = True, "released_unspent"


def reserve_batch_budget(*, job_id: str, client: str, provider: str,
                         account: str, model: str = "",
                         estimate_micros: Any = None,
                         budget_usd: float = 0.0,
                         budget_guard: Any = None,
                         accounting_service: Any = None,
                         store: Any = None,
                         requests: Any = None) -> Optional[BatchBudget]:
    """Atomically reserve ``estimate_micros`` before a native submit.

    Returns ``None`` when no priced budget is in force (``budget_usd``
    <= 0 and no applicable guard limits -- observe mode / unbounded).
    Otherwise a valid positive estimate and an existing
    ``BudgetGuard`` (directly, or via ``accounting_service.guard``)
    are mandatory and the reservation is atomic in the guard.
    ``BudgetExceededError`` from the guard propagates typed.
    """
    if isinstance(budget_usd, bool) or not isinstance(budget_usd, (int, float)):
        raise BatchBudgetNotConfigured(
            f"batch budget must be numeric, got {budget_usd!r}")
    guard = budget_guard
    ledger = None
    if accounting_service is not None:
        guard = guard or getattr(accounting_service, "guard", None)
        ledger = getattr(accounting_service, "ledger", None)

    # Spending is enforced if budget_usd > 0 or if guard has applicable limits for this scope
    applicable_limits = ()
    if guard is not None and hasattr(guard, "_limits_for"):
        try:
            applicable_limits = guard._limits_for(client, provider, account, is_batch=True)
        except Exception:
            applicable_limits = getattr(guard, "_limits", ())
    elif guard is not None and hasattr(guard, "_limits"):
        applicable_limits = getattr(guard, "_limits", ())

    enforced = float(budget_usd) > 0 or len(applicable_limits) > 0
    if not enforced:
        return None

    if guard is None:
        raise BatchBudgetNotConfigured(
            "a priced batch budget is configured but no budget guard "
            "(existing accounting authority) is wired; failing closed")

    # Idempotency replay check: if already reserved in store, reuse existing reservation
    if store is not None and hasattr(store, "get_budget_reservation"):
        existing = store.get_budget_reservation(job_id)
        if existing and existing.get("status") == "reserved":
            res_id = str(existing.get("reservation_id") or job_id)
            created_at_dt = None
            if "created_at" in existing and existing["created_at"]:
                try:
                    created_at_dt = datetime.fromtimestamp(
                        float(existing["created_at"]), timezone.utc)
                except (TypeError, ValueError, OverflowError, OSError):
                    created_at_dt = None
            existing_hold = guard.restore_hold(
                reservation_id=res_id,
                amount=Decimal(str(existing["amount_usd"])),
                client_identity=client,
                provider=provider,
                account=account,
                is_batch=True,
                at=created_at_dt,
            )
            return BatchBudget(
                hold=existing_hold, guard=guard, job_id=job_id, client=client,
                provider=provider, account=account, model=model,
                estimate_micros=int(existing["estimate_micros"]),
                amount=Decimal(str(existing["amount_usd"])),
                ledger=ledger or getattr(guard, "_ledger", None),
                store=store, accounting_service=accounting_service)

    if estimate_micros is None and requests:
        estimate_micros = derive_batch_estimate_micros(
            requests, accounting_service=accounting_service,
            provider=provider, account=account, client=client)

    micros = validate_estimate_micros(estimate_micros)
    amount = micros_to_usd(micros)
    hold = guard.reserve(
        client_identity=client, provider=provider, account=account,
        amount=amount, is_batch=True)
    if ledger is None:
        ledger = getattr(guard, "_ledger", None)
    batch_budget = BatchBudget(
        hold=hold, guard=guard, job_id=job_id, client=client,
        provider=provider, account=account, model=model,
        estimate_micros=micros, amount=amount, ledger=ledger,
        store=store, accounting_service=accounting_service)
    if store is not None and hasattr(store, "record_budget_reservation"):
        res_id = str(getattr(hold, "reservation_id", "") or job_id)
        try:
            store.record_budget_reservation(
                job_id=job_id, reservation_id=res_id,
                client=client, provider=provider, account=account,
                model=model, estimate_micros=micros, amount_usd=str(amount),
                status="reserved")
        except Exception:
            if hasattr(hold, "release"):
                try:
                    hold.release()
                except Exception:
                    pass
            raise
    return batch_budget


__all__ = ["BatchBudget", "reserve_batch_budget", "validate_estimate_micros", "derive_batch_estimate_micros"]
