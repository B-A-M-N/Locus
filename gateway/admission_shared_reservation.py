"""Atomic mutation and rollback for shared hierarchical reservations."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any

from gateway.admission_shared_index import MAX_BUDGET_RPM_SAMPLES


@dataclass(frozen=True)
class AdmissionReservationKeys:
    """Canonical counter keys computed before a reservation is attempted."""

    client: str
    provider: str
    account: str
    model: str
    credential: str
    is_background: bool = False


def acquire_hierarchy(
    budget: Any,
    keys: AdmissionReservationKeys,
    logical: Any = None,
) -> None:
    """Acquire every budget level under the caller-held lock, or roll back.

    Acquisition order is gateway → provider → client → account → credential
    → logical-attempt/RPM → model → logical totals. Each marker is recorded
    immediately after its counter changes and before any fallible touch hook.
    If a later mutation fails, only acquired levels are unwound in the
    established legacy order and the original exception propagates.
    """
    taken = set()
    budget._gateway_active += 1
    taken.add("gateway")
    if keys.is_background:
        budget._background_active = getattr(budget, "_background_active", 0) + 1
        taken.add("background")
    try:
        budget._active_by_provider[keys.provider] = (
            budget._active_by_provider.get(keys.provider, 0) + 1)
        taken.add("provider")
        budget._touch_provider(keys.provider)

        budget._active_by_client[keys.client] = (
            budget._active_by_client.get(keys.client, 0) + 1)
        taken.add("client")
        budget._touch_client(keys.client)

        budget._active_by_account[keys.account] = (
            budget._active_by_account.get(keys.account, 0) + 1)
        taken.add("account")
        budget._touch_account(keys.account)

        if keys.credential:
            budget._active_by_credential[keys.credential] = (
                budget._active_by_credential.get(keys.credential, 0) + 1)
            taken.add("credential")
            budget._touch_credential(keys.credential)

        if logical is not None:
            # The logical request consumed its one RPM unit at begin time;
            # this physical attempt only observes.
            logical.attempts += 1
            taken.add("logical_attempt")
        else:
            window = budget._client_rpm.setdefault(
                keys.client, deque(maxlen=MAX_BUDGET_RPM_SAMPLES))
            window.append(budget._clock())
            taken.add("rpm")

        budget._active_by_model[keys.model] = (
            budget._active_by_model.get(keys.model, 0) + 1)
        taken.add("model")
        budget._touch_model(keys.model)

        budget._logical_requests_total += 1
        taken.add("logical_total")
        budget._logical_active += 1
        taken.add("logical_active")
        # Retries re-enter reserve(), so every admitted physical attempt is
        # visible in the production attempt counter.
        budget._physical_attempts_total += 1
        taken.add("physical_total")
    except Exception:
        # Preserve the legacy unwind order exactly. Only unwind marked
        # mutations so a fault cannot decrement a level never acquired.
        if "model" in taken:
            budget._rollback_counter(budget._active_by_model, keys.model)
        if "logical_attempt" in taken and logical is not None:
            logical.attempts = max(0, logical.attempts - 1)
        if "rpm" in taken:
            rpm_window = budget._client_rpm.get(keys.client)
            if rpm_window:
                try:
                    rpm_window.pop()
                except IndexError:
                    pass
                if not rpm_window:
                    budget._client_rpm.pop(keys.client, None)
        if "credential" in taken:
            budget._rollback_counter(
                budget._active_by_credential, keys.credential)
        if "account" in taken:
            budget._rollback_counter(budget._active_by_account, keys.account)
        if "client" in taken:
            budget._rollback_counter(budget._active_by_client, keys.client)
        if "provider" in taken:
            budget._rollback_counter(
                budget._active_by_provider, keys.provider)
        if "gateway" in taken:
            budget._gateway_active = max(0, budget._gateway_active - 1)
        if "background" in taken:
            budget._background_active = max(0, getattr(budget, "_background_active", 0) - 1)
        if "logical_active" in taken:
            budget._logical_active = max(0, budget._logical_active - 1)
        if "logical_total" in taken:
            budget._logical_requests_total = max(
                0, budget._logical_requests_total - 1)
        if "physical_total" in taken:
            budget._physical_attempts_total = max(
                0, budget._physical_attempts_total - 1)
        raise
