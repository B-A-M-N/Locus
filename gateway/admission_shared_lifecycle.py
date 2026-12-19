"""Reservation release, logical accounting, and shared-budget snapshots."""
from __future__ import annotations

from collections import deque
from typing import Any, Dict, List, Optional

from gateway.admission_shared_index import (
    MAX_BUDGET_RPM_SAMPLES, MAX_BUDGET_CLIENT_KEY_LENGTH,
    MAX_BUDGET_TRACKED_ACCOUNTS, MAX_BUDGET_TRACKED_CLIENTS,
    MAX_BUDGET_TRACKED_MODELS, MAX_BUDGET_TRACKED_PROVIDERS,
)
from gateway.admission_shared_types import (
    AdmissionDecision, LogicalRequestTicket, SharedReservation,
)


class SharedAdmissionLifecycleMixin:
    def release(self, reservation: "SharedReservation") -> None:
        """Release a reservation EXACTLY ONCE.

        A second release of the same ticket is counted in
        :attr:`accounting_anomalies` and touches no capacity, mirroring
        ``AdmissionController.release``'s ticket-once guard.
        """
        if reservation is None:
            with self._lock:
                self.accounting_anomalies += 1
            return
        with self._lock:
            if getattr(reservation, "_released", False):
                self.accounting_anomalies += 1
                return
            dimensions = (
                (self._active_by_model, reservation.model_key),
                (self._active_by_client, reservation.client_key),
                (self._active_by_account, reservation.account_key),
                (self._active_by_provider, reservation.provider_key),
                (self._active_by_credential, reservation.credential_key),
            )
            # Save exact pre-state so an interrupted update does not leave a
            # partially released hierarchy that a retry would decrement twice.
            prior = [(table, key, key in table, table.get(key))
                     for table, key in dimensions if key]
            gateway_active = self._gateway_active
            logical_active = self._logical_active
            background_active = getattr(self, "_background_active", 0)
            anomalies = self.accounting_anomalies
            try:
                self._gateway_active = max(0, self._gateway_active - 1)
                if getattr(reservation, "is_background", False):
                    self._background_active = max(0, getattr(self, "_background_active", 0) - 1)
                for table, key, _, _ in prior:
                    count = table.get(key, 0)
                    if count > 1:
                        table[key] = count - 1
                    elif count == 1:
                        table.pop(key, None)
                    else:
                        # A release with no matching reservation is an
                        # accounting error; count it rather than clamping.
                        self.accounting_anomalies += 1
                self._logical_active = max(0, self._logical_active - 1)
            except Exception:
                # The rollback must not itself fail. An exception here
                # would leave the hierarchy PARTIALLY released -- the
                # gateway-wide slot freed while the dimension counters
                # stay held -- which both leaks capacity and
                # under-counts the gateway-wide ceiling, so the next
                # request is admitted past the configured limit. Each
                # restore is guarded on its own, and the scalar restore
                # always runs.
                failed_restores = 0
                try:
                    for table, key, existed, value in prior:
                        try:
                            if existed:
                                table[key] = value
                            else:
                                table.pop(key, None)
                        except Exception:
                            failed_restores += 1
                finally:
                    self._gateway_active = gateway_active
                    self._logical_active = logical_active
                    self._background_active = background_active
                    # A restore that could not be applied is an
                    # accounting divergence: report it rather than
                    # letting it pass silently.
                    self.accounting_anomalies = anomalies + failed_restores
                raise
            # This is the commit marker consumed by the controller when
            # handling a post-commit notification exception.
            reservation._released = True

    def begin_logical_request(self, client: str, provider: str = "",
                              model: str = "",
                              account: str = "") -> Optional["LogicalRequestTicket"]:
        """Open ONE logical client request for quota/spend accounting.

        A logical request is counted once no matter how many physical provider
        attempts (retries) it makes. Returns a ticket, or ``None`` when a
        configured per-client rate-limit or spend quota refuses it.

        Quota/limit lookups and the RPM sliding window use the bare client
        identity across routes, so one client cannot multiply its allowance
        by switching provider/account. Spend is global per client as well.
        """
        quota_key = self._client_key(client)
        window_key = quota_key
        with self._lock:
            rpm = self._client_rpm_limit_locked(quota_key)
            if rpm and self._client_rpm_count_locked(window_key) >= rpm:
                self._last_rejection_reason = "client_rate_limit"
                return None
            if self._client_over_spend_locked(quota_key):
                self._last_rejection_reason = "client_spend_limit"
                return None
            # The logical request itself is the rpm quota unit: record it in
            # the sliding window here. Physical attempts are recorded via
            # record_physical_attempt() and deliberately do NOT consume rpm
            # units -- retries must not evade or amplify the quota.
            window = self._client_rpm.setdefault(
                window_key, deque(maxlen=MAX_BUDGET_RPM_SAMPLES)
            )
            window.append(self._clock())
            return LogicalRequestTicket(
                client_key=quota_key,
                provider_key=self._provider_key(provider),
                model_key=self._model_key(model),
            )

    def record_physical_attempt(self, ticket: "LogicalRequestTicket") -> int:
        """Record one physical provider attempt for a logical request.

        Retries must not evade quotas or undercount costs: the logical request
        stays a single quota unit while each physical attempt is separately
        visible. Returns the attempt number (1-based).
        """
        if ticket is None:
            with self._lock:
                self.accounting_anomalies += 1
            return 0
        with self._lock:
            ticket.attempts += 1
            self._physical_attempts_total += 1
            return ticket.attempts

    def record_usage(self, ticket: "LogicalRequestTicket",
                     estimated_input_tokens: int = 0,
                     output_tokens: int = 0,
                     estimated_cost_usd: float = 0.0) -> None:
        """Accrue token/spend accounting against ONE logical request.

        Estimated input tokens and output-token reservations are counted once
        per logical request (not per attempt), and any estimated cost accrues
        toward the client's configured spending limit.
        """
        if ticket is None:
            with self._lock:
                self.accounting_anomalies += 1
            return
        with self._lock:
            self._estimated_input_tokens_total += max(0, int(estimated_input_tokens))
            self._output_token_reservations_total += max(0, int(output_tokens))
            spend = max(0.0, float(estimated_cost_usd))
            self._estimated_spend_usd_total += spend
            self._client_spend_usd[ticket.client_key] = (
                self._client_spend_usd.get(ticket.client_key, 0.0) + spend
            )

    def complete_logical_request(self, ticket: "LogicalRequestTicket") -> None:
        """Close a logical request once, when its final attempt settles."""
        if ticket is None:
            return
        with self._lock:
            ticket.closed = True

    def snapshot(self) -> Dict[str, Any]:
        """Diagnostic snapshot; the gateway-wide figure here is authoritative."""
        with self._lock:
            configured_provider_names = set(self.config.provider_limits or {})
            configured_provider_names.update(self._active_by_provider)
            provider_capacity = {}
            for name in configured_provider_names:
                key = self._provider_key(name)
                configured = self._provider_limit_locked(key)
                effective = min(
                    max(1, int(self.config.max_concurrent_global)),
                    configured if configured > 0 else max(1, int(self.config.max_concurrent_global)),
                )
                active = int(self._active_by_provider.get(key, 0) or 0)
                provider_capacity[str(name)] = {
                    "configured_limit": configured or None,
                    "effective_limit": effective,
                    "active": active,
                    "remaining": max(0, effective - active),
                }
            return {
                "gateway_wide": {
                    "active": self._gateway_active,
                    "limit": self.config.max_concurrent_global,
                },
                "active_by_provider": dict(self._active_by_provider),
                "provider_capacity": provider_capacity,
                "active_by_client": dict(self._active_by_client),
                "active_by_account": dict(self._active_by_account),
                "active_by_model": dict(self._active_by_model),
                # Credential keys are intentionally not returned: even
                # stable IDs are identity data and must not leak in metrics.
                "active_credential_scopes": sum(
                    1 for count in self._active_by_credential.values()
                    if count
                ),
                "tracked_clients": len(self._client_lru),
                "tracked_accounts": len(self._account_lru),
                "tracked_models": len(self._model_lru),
                "accounting_anomalies": self.accounting_anomalies,
                "wake_failures": int(
                    self._shared_counters.get("wake_failures", 0)),
                "logical_requests_total": self._logical_requests_total,
                "logical_active": self._logical_active,
                "physical_attempts_total": self._physical_attempts_total,
                "estimated_input_tokens_total":
                    self._estimated_input_tokens_total,
                "output_token_reservations_total":
                    self._output_token_reservations_total,
                "estimated_spend_usd_total": round(
                    self._estimated_spend_usd_total, 6
                ),
                "last_rejection_reason": self._last_rejection_reason,
                "hierarchy_levels": {
                    "gateway_wide": "enforced",
                    "provider": (
                        "enforced for configured provider_limits; tracked "
                        "otherwise"
                    ),
                    "client": "enforced",
                    "account": (
                        "represented: enforced when a max_concurrent_requests "
                        "quota names the account in client_quotas; tracked "
                        "(atomically reserved/released, not independently "
                        "limited) otherwise. Account identity is plumbed in "
                        "by the caller from RouteTarget.account / "
                        "ModelSpec.account."
                    ),
                    "credential": "enforced per selected logical credential; "
                                  "rotated versions share one scope",
                    "model_route": "tracked; enforced per-model ceilings "
                                   "remain in AdmissionController",
                },
                "limits": {
                    "max_tracked_clients": MAX_BUDGET_TRACKED_CLIENTS,
                    "max_tracked_providers": MAX_BUDGET_TRACKED_PROVIDERS,
                    "max_tracked_accounts": MAX_BUDGET_TRACKED_ACCOUNTS,
                    "max_tracked_models": MAX_BUDGET_TRACKED_MODELS,
                    "max_client_key_length": MAX_BUDGET_CLIENT_KEY_LENGTH,
                    "provider_limits_configured": dict(
                        self.config.provider_limits or {}),
                    "client_quotas": dict(
                        self.config.client_quotas or {}),
                    "credential_concurrency": getattr(
                        self.config, "max_concurrent_per_credential", None),
                },
            }

    @property
    def gateway_active(self) -> int:
        """Current gateway-wide concurrent reservations (lock-protected read)."""
        with self._lock:
            return self._gateway_active
