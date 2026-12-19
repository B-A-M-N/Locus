"""Bounded qualification budget enforcement (LOC-R24-03).

Reuses Locus's existing ``gateway.accounting.pricing`` and ``pricing_loader``
instead of creating a second production billing authority.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math
from pathlib import Path
import time
from typing import Any, Callable

from gateway.accounting.pricing import ModelPrice, NoPrice, PriceTable
from gateway.accounting.pricing_loader import load_price_table


class BudgetExceededError(RuntimeError):
    """Raised when a probe would exceed approved request, token, cost, or time bounds."""


class UnknownPricingBlockedError(RuntimeError):
    """Raised when paid qualification lacks pricing and no explicit max cost is established."""


class InvariantViolationError(RuntimeError):
    """Raised on identity mismatch, duplicate dispatch, accounting inconsistency, or leaked capacity."""


@dataclass(frozen=True)
class BudgetReservation:
    """Pre-dispatch reservation for one bounded qualification probe."""

    reservation_id: int
    estimated_input_tokens: int
    estimated_output_tokens: int
    reserved_cost_usd: Decimal


@dataclass
class QualificationLiability:
    """Tracks reserved, settled, and retained uncertain liability (LOC-R30-013)."""

    reserved_input_tokens: int
    reserved_output_tokens: int
    reserved_cost: Decimal
    execution_state: str = "reserved"  # "reserved" | "settled" | "uncertain" | "released"
    settled_cost: Decimal | None = None
    retained_uncertain_cost: Decimal = Decimal("0")


def estimate_payload_input_tokens(payload: Any, *, chars_per_token: float = 3.5) -> int:
    """Conservative upper-bound input token estimate using Locus's context_requirement (LOC-R32-010).

    Accounts for full serialized payload (including tool definitions/schemas)
    with the existing 2x uncertainty margin, plus conservative reasoning overhead
    when reasoning fields are requested.
    """
    import json as _json
    if payload is None:
        return 16
    try:
        raw = _json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    except (TypeError, ValueError):
        raw = str(payload).encode("utf-8", errors="replace")
    est = max(16, int(len(raw) / max(1.0, float(chars_per_token))) + 16)
    try:
        from gateway.router.execution import context_requirement
        req = context_requirement(raw, chars_per_token)
        if req is not None:
            est = max(est, int(req.estimated_input_upper_bound))
    except Exception:
        pass
    return est


def resolve_model_price(
    price_catalog: Any,
    provider: str,
    model: str,
) -> ModelPrice | None:
    """Resolve exact ``ModelPrice`` for an exact (provider, model) target.

    Never loses the provider dimension: a composite catalog resolves through
    ``lookup_for_provider`` and a single ``PriceTable`` must name the same
    provider, otherwise the model is unpriced for that target. No
    cross-provider fallback and no TypeError-driven dispatch (LOC-R35-009).
    """
    if price_catalog is None:
        return None
    provider_lookup = getattr(price_catalog, "lookup_for_provider", None)
    if callable(provider_lookup):
        res = provider_lookup(provider, model)
        return res.price if getattr(res, "priced", False) else None
    if isinstance(price_catalog, PriceTable):
        if price_catalog.provider != provider:
            return None
        res = price_catalog.lookup(model)
        return res.price if getattr(res, "priced", False) else None
    if isinstance(price_catalog, dict):
        entry = price_catalog.get("providers")
        if isinstance(entry, dict):
            table = entry.get(provider)
            if isinstance(table, PriceTable):
                res = table.lookup(model)
                return res.price if getattr(res, "priced", False) else None
    return None


def load_qualification_price_catalog(prices_path: Path | None) -> Any:
    """Load price catalog via the canonical ``gateway.accounting.pricing_loader``."""
    if prices_path is None:
        return None
    try:
        if prices_path.is_symlink() or not prices_path.is_file():
            return None
        return load_price_table(prices_path)
    except OSError:
        return None


class QualificationBudgetGuard:
    """Enforces immutable request, token, cost, and deadline bounds before dispatch."""

    def __init__(
        self,
        *,
        provider: str,
        model: str,
        max_requests: int,
        max_input_tokens: int,
        max_output_tokens: int,
        max_budget_usd: Decimal,
        deadline_seconds: float,
        mode: str = "synthetic",
        price_catalog: Any = None,
        fallback_max_cost_per_request_usd: Decimal | None = None,
        monotonic_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_requests < 1:
            raise ValueError("max_requests must be >= 1")
        if max_input_tokens < 1 or max_output_tokens < 1:
            raise ValueError("token limits must be >= 1")
        if not isinstance(max_budget_usd, Decimal) or not max_budget_usd.is_finite() or max_budget_usd < 0:
            raise ValueError("max_budget_usd must be a finite non-negative Decimal")
        if (isinstance(deadline_seconds, bool)
                or not isinstance(deadline_seconds, (int, float))
                or not math.isfinite(deadline_seconds)
                or deadline_seconds <= 0):
            raise ValueError("deadline_seconds must be a finite positive number")

        self.provider = provider
        self.model = model
        self.max_requests = int(max_requests)
        self.max_input_tokens = int(max_input_tokens)
        self.max_output_tokens = int(max_output_tokens)
        self.max_budget_usd = max_budget_usd
        self.deadline_seconds = float(deadline_seconds)
        self.mode = str(mode)
        self._clock = monotonic_clock
        self._started_mono = float(self._clock())
        self._deadline_mono = self._started_mono + self.deadline_seconds
        self._model_price: ModelPrice | None = resolve_model_price(price_catalog, provider, model)
        self._fallback_max_cost = fallback_max_cost_per_request_usd

        self._next_reservation_id = 1
        self._active_reservations: dict[int, BudgetReservation] = {}
        self._liabilities: dict[int, QualificationLiability] = {}
        self.reserved_requests = 0
        self.completed_requests = 0
        self.used_input_tokens = 0
        self.used_output_tokens = 0
        self.retained_uncertain_input_tokens = 0
        self.retained_uncertain_output_tokens = 0
        self.spent_usd = Decimal("0")
        self.retained_uncertain_usd = Decimal("0")

    @property
    def pricing_known(self) -> bool:
        return self._model_price is not None

    def check_deadline(self) -> None:
        if self._clock() >= self._deadline_mono:
            raise BudgetExceededError(
                f"qualification deadline exceeded ({self.deadline_seconds:.1f}s)"
            )

    def estimate_cost_usd(self, input_tokens: int, output_tokens: int) -> Decimal:
        if self._model_price is not None:
            # LOC-R32-010: Use maximum applicable input rate (including cache-write
            # surcharge when declared) for conservative pre-dispatch reservation.
            cw_rate = getattr(self._model_price, "cache_write_rate", None)
            max_in_rate = (
                max(self._model_price.input_rate, cw_rate)
                if cw_rate is not None
                else self._model_price.input_rate
            )
            return (
                Decimal(input_tokens) * max_in_rate
                + Decimal(output_tokens) * self._model_price.output_rate
            )
        if self.mode == "synthetic":
            return Decimal("0")
        if self._fallback_max_cost is not None:
            return self._fallback_max_cost
        raise UnknownPricingBlockedError(
            f"unknown pricing for paid qualification of ({self.provider}, {self.model}); "
            "provide a valid price catalog or explicit maximum cost per request"
        )

    def _reserved_input_tokens(self) -> int:
        return sum(r.estimated_input_tokens for r in self._active_reservations.values())

    def _reserved_output_tokens(self) -> int:
        return sum(r.estimated_output_tokens for r in self._active_reservations.values())

    def _reserved_cost_usd(self) -> Decimal:
        total = Decimal("0")
        for r in self._active_reservations.values():
            total += r.reserved_cost_usd
        return total

    def _commit_reservation(
        self,
        estimated_input_tokens: int,
        estimated_output_tokens: int,
        est_cost: Decimal,
    ) -> BudgetReservation:
        rid = self._next_reservation_id
        self._next_reservation_id += 1
        self.reserved_requests += 1
        res = BudgetReservation(
            reservation_id=rid,
            estimated_input_tokens=estimated_input_tokens,
            estimated_output_tokens=estimated_output_tokens,
            reserved_cost_usd=est_cost,
        )
        self._active_reservations[rid] = res
        self._liabilities[rid] = QualificationLiability(
            reserved_input_tokens=estimated_input_tokens,
            reserved_output_tokens=estimated_output_tokens,
            reserved_cost=est_cost,
            execution_state="reserved",
        )
        return res

    def _validate_group_reservation(
        self,
        count: int,
        estimated_input_tokens: int,
        estimated_output_tokens: int,
    ) -> Decimal:
        """Validate one atomic reservation of `count` identical probes.

        Raises WITHOUT holding anything when any bound would be exceeded.
        """
        self.check_deadline()
        if count < 1:
            raise ValueError("reservation count must be >= 1")
        if estimated_input_tokens < 0 or estimated_output_tokens < 0:
            raise ValueError("estimated token counts must be non-negative")
        if self.reserved_requests + count > self.max_requests:
            raise BudgetExceededError(
                f"request budget exhausted ({self.reserved_requests}/{self.max_requests})"
            )
        if (
            self.used_input_tokens
            + self.retained_uncertain_input_tokens
            + self._reserved_input_tokens()
            + count * estimated_input_tokens
            > self.max_input_tokens
        ):
            raise BudgetExceededError(
                f"input token budget exhausted (limit={self.max_input_tokens})"
            )
        if (
            self.used_output_tokens
            + self.retained_uncertain_output_tokens
            + self._reserved_output_tokens()
            + count * estimated_output_tokens
            > self.max_output_tokens
        ):
            raise BudgetExceededError(
                f"output token budget exhausted (limit={self.max_output_tokens})"
            )
        est_cost = self.estimate_cost_usd(estimated_input_tokens, estimated_output_tokens)
        if self.spent_usd + self.retained_uncertain_usd + self._reserved_cost_usd() + count * est_cost > self.max_budget_usd:
            raise BudgetExceededError(
                f"cost budget exhausted (spent={self.spent_usd}, retained={self.retained_uncertain_usd}, "
                f"est={est_cost}, limit={self.max_budget_usd})"
            )
        return est_cost

    def reserve(
        self,
        *,
        estimated_input_tokens: int,
        estimated_output_tokens: int,
    ) -> BudgetReservation:
        """Reserve request, token, and cost budget BEFORE submitting a probe."""
        est_cost = self._validate_group_reservation(
            1, estimated_input_tokens, estimated_output_tokens)
        return self._commit_reservation(
            estimated_input_tokens, estimated_output_tokens, est_cost)

    def reserve_group(
        self,
        count: int,
        *,
        estimated_input_tokens: int,
        estimated_output_tokens: int,
    ) -> list[BudgetReservation]:
        """Atomically reserve `count` identical probes.

        Either every reservation is held on return, or BudgetExceededError
        is raised with NO hold from this call (reserved_requests unchanged).
        A probe group that fails partway must never leak the earlier holds.
        """
        est_cost = self._validate_group_reservation(
            count, estimated_input_tokens, estimated_output_tokens)
        return [
            self._commit_reservation(
                estimated_input_tokens, estimated_output_tokens, est_cost)
            for _ in range(count)
        ]

    def settle(
        self,
        reservation: BudgetReservation,
        *,
        actual_input_tokens: int,
        actual_output_tokens: int,
        actual_cost_usd: Decimal | None = None,
    ) -> Decimal:
        """Reconcile a completed probe against its pre-dispatch reservation."""
        if reservation.reservation_id not in self._active_reservations:
            raise InvariantViolationError(
                f"duplicate or unknown budget settlement for reservation {reservation.reservation_id}"
            )
        if actual_input_tokens < 0 or actual_output_tokens < 0:
            raise InvariantViolationError("negative token usage reported in settlement")
        del self._active_reservations[reservation.reservation_id]
        self.completed_requests += 1
        self.used_input_tokens += actual_input_tokens
        self.used_output_tokens += actual_output_tokens

        if actual_cost_usd is None:
            if self._model_price is not None:
                cost = (
                    Decimal(actual_input_tokens) * self._model_price.input_rate
                    + Decimal(actual_output_tokens) * self._model_price.output_rate
                )
            elif self.mode == "synthetic":
                cost = Decimal("0")
            else:
                cost = reservation.reserved_cost_usd
        else:
            if actual_cost_usd < 0:
                raise InvariantViolationError("negative cost reported in settlement")
            cost = actual_cost_usd

        self.spent_usd += cost
        liab = self._liabilities.get(reservation.reservation_id)
        if liab is not None:
            liab.execution_state = "settled"
            liab.settled_cost = cost
        if self.used_input_tokens + self.retained_uncertain_input_tokens > self.max_input_tokens:
            raise BudgetExceededError(
                f"settled input tokens ({self.used_input_tokens} + retained "
                f"{self.retained_uncertain_input_tokens}) exceeded limit ({self.max_input_tokens})"
            )
        if self.used_output_tokens + self.retained_uncertain_output_tokens > self.max_output_tokens:
            raise BudgetExceededError(
                f"settled output tokens ({self.used_output_tokens} + retained "
                f"{self.retained_uncertain_output_tokens}) exceeded limit ({self.max_output_tokens})"
            )
        if self.spent_usd + self.retained_uncertain_usd > self.max_budget_usd:
            raise BudgetExceededError(
                f"settled cost ({self.spent_usd} + retained {self.retained_uncertain_usd}) "
                f"exceeded approved budget ({self.max_budget_usd})"
            )
        return cost

    def retain_uncertain(self, reservation: BudgetReservation) -> None:
        """Retain reserved cost AND token liability when execution outcome is uncertain (R31-012)."""
        res = self._active_reservations.pop(reservation.reservation_id, None)
        if res is not None:
            self.retained_uncertain_usd += res.reserved_cost_usd
            self.retained_uncertain_input_tokens += res.estimated_input_tokens
            self.retained_uncertain_output_tokens += res.estimated_output_tokens
            liab = self._liabilities.get(reservation.reservation_id)
            if liab is not None:
                liab.execution_state = "uncertain"
                liab.retained_uncertain_cost = res.reserved_cost_usd

    def release_unsettled(self, reservation: BudgetReservation) -> None:
        """Release an active reservation ONLY when dispatch aborted before send."""
        self._active_reservations.pop(reservation.reservation_id, None)
        liab = self._liabilities.get(reservation.reservation_id)
        if liab is not None:
            liab.execution_state = "released"

    def summary(self) -> dict[str, Any]:
        return {
            "max_requests": self.max_requests,
            "reserved_requests": self.reserved_requests,
            "completed_requests": self.completed_requests,
            "remaining_requests": max(0, self.max_requests - self.reserved_requests),
            "max_input_tokens": self.max_input_tokens,
            "used_input_tokens": self.used_input_tokens,
            "retained_uncertain_input_tokens": self.retained_uncertain_input_tokens,
            "max_output_tokens": self.max_output_tokens,
            "used_output_tokens": self.used_output_tokens,
            "retained_uncertain_output_tokens": self.retained_uncertain_output_tokens,
            "max_budget_usd": str(self.max_budget_usd),
            "spent_usd": str(self.spent_usd),
            "retained_uncertain_usd": str(self.retained_uncertain_usd),
            "pricing_known": self.pricing_known,
            "active_unreconciled_reservations": len(self._active_reservations),
            "deadline_seconds": self.deadline_seconds,
            "elapsed_seconds": round(max(0.0, self._clock() - self._started_mono), 3),
        }
