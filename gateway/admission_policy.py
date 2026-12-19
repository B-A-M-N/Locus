"""Pure eligibility evaluation for a captured shared-budget snapshot."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AdmissionPolicySnapshot:
    """Immutable counters and limits observed under the budget lock."""

    gateway_active: int
    gateway_limit: int
    provider_active: int
    provider_limit: int
    client_active: int
    client_limit: int
    client_rpm_count: int
    client_rpm_limit: int
    client_spend: float
    client_spend_limit: float
    account_active: int
    account_limit: int
    credential_active: int
    credential_limit: int
    has_credential: bool
    skip_rpm_count: bool = False
    background_active: int = 0
    background_limit: int = 0
    foreground_reserve: int = 0
    is_background: bool = False


def evaluate_admission_policy(snapshot: AdmissionPolicySnapshot) -> str:
    """Return the first failed hierarchical limit in established order."""
    if snapshot.gateway_active >= snapshot.gateway_limit:
        return "gateway_capacity"
    if snapshot.is_background:
        if (snapshot.background_limit > 0
                and snapshot.background_active >= snapshot.background_limit):
            return "background_capacity"
        if (snapshot.foreground_reserve > 0
                and (snapshot.gateway_limit - snapshot.gateway_active) <= snapshot.foreground_reserve):
            return "gateway_capacity"
    if (snapshot.provider_limit > 0
            and snapshot.provider_active >= snapshot.provider_limit):
        return "provider_capacity"
    if snapshot.client_active >= snapshot.client_limit:
        return "client_capacity"
    if (snapshot.client_rpm_limit
            and not snapshot.skip_rpm_count
            and snapshot.client_rpm_count >= snapshot.client_rpm_limit):
        return "client_rate_limit"
    if (snapshot.client_spend_limit > 0
            and snapshot.client_spend >= snapshot.client_spend_limit):
        return "client_spend_limit"
    if (snapshot.account_limit > 0
            and snapshot.account_active >= snapshot.account_limit):
        return "account_capacity"
    if (snapshot.has_credential
            and snapshot.credential_active >= snapshot.credential_limit):
        return "credential_capacity"
    return ""


__all__ = ["AdmissionPolicySnapshot", "evaluate_admission_policy"]
