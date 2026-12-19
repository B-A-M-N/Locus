"""Hierarchical capacity checks and atomic admission decisions."""
from __future__ import annotations

from typing import Dict, Optional

from gateway.admission_shared_reservation import (
    AdmissionReservationKeys,
    acquire_hierarchy,
)
from gateway.admission_policy import (
    AdmissionPolicySnapshot,
    evaluate_admission_policy,
)


class SharedAdmissionPolicyMixin:
    """Probe scope limits and atomically reserve/reconcile all levels."""

    def probe(self, client: str, provider: str = "", model: str = "",
              account: str = "", credential: str = "",
              skip_rpm_count: bool = False,
              is_background: bool = False) -> str:
        """Check whether a reservation would succeed.

        Returns "" when a reservation would succeed, otherwise the rejection
        reason ("gateway_capacity", "provider_capacity", "client_capacity",
        "client_rate_limit", "client_spend_limit", "account_capacity", or
        "background_capacity").
        Side-effect-free with respect to CAPACITY -- it reserves nothing and
        changes no counter -- but a non-empty result is recorded in
        ``_last_rejection_reason`` so the budget's diagnostic does not claim
        no refusal happened when it just refused someone. A successful probe
        resets that field to "".
        """
        with self._lock:
            reason = self._probe_locked(client, provider, model, account,
                                       skip_rpm_count=skip_rpm_count,
                                       credential=credential,
                                       is_background=is_background)
            self._last_rejection_reason = reason
            return reason

    def _probe_locked(self, client: str, provider: str, model: str,
                      account: str = "",
                      skip_rpm_count: bool = False,
                      credential: str = "",
                      is_background: bool = False) -> str:
        provider_key = self._provider_key(provider)
        quota_key = self._client_key(client)
        account_key = self._account_key(provider, account)
        rpm_limit = self._client_rpm_limit_locked(quota_key)
        rpm_window = self._client_rpm.get(quota_key) or ()
        rpm_cutoff = self._clock() - 60.0
        rpm_count = sum(timestamp > rpm_cutoff for timestamp in rpm_window)
        has_credential = bool(credential)
        credential_key = (
            self._credential_key(provider, account, credential)
            if has_credential else "")
        if has_credential:
            credential_limit = max(1, int(getattr(
                self.config, "max_concurrent_per_credential",
                self.config.max_concurrent_per_client) or
                self.config.max_concurrent_per_client))
        else:
            credential_limit = 0

        fg_reserve = 0
        if getattr(self.config, "batch_foreground_headroom_enabled", False):
            fg_reserve = max(fg_reserve, int(getattr(self.config, "batch_foreground_headroom_reserve", 1)))
        if getattr(self.config, "foreground_reserve", None) is not None:
            fg_reserve = max(fg_reserve, int(self.config.foreground_reserve or 0))
        bg_limit = int(getattr(self.config, "max_concurrent_background", 0) or 0)
        bg_active = int(getattr(self, "_background_active", 0))

        snapshot = AdmissionPolicySnapshot(
            gateway_active=self._gateway_active,
            gateway_limit=self.config.max_concurrent_global,
            provider_active=self._active_by_provider.get(provider_key, 0),
            provider_limit=self._provider_limit_locked(provider_key),
            client_active=self._active_by_client.get(quota_key, 0),
            client_limit=self._client_limit_locked(quota_key),
            client_rpm_count=rpm_count,
            client_rpm_limit=rpm_limit,
            client_spend=self._client_spend_usd.get(quota_key, 0.0),
            client_spend_limit=self._client_spend_limit_locked(quota_key),
            account_active=self._active_by_account.get(account_key, 0),
            account_limit=self._account_limit_locked(provider, account),
            credential_active=self._active_by_credential.get(
                credential_key, 0) if has_credential else 0,
            credential_limit=credential_limit,
            has_credential=has_credential,
            skip_rpm_count=skip_rpm_count,
            background_active=bg_active,
            background_limit=bg_limit,
            foreground_reserve=fg_reserve,
            is_background=bool(is_background),
        )
        reason = evaluate_admission_policy(snapshot)

        # Preserve the old lazy expiry point: the legacy check cleaned the RPM
        # deque only after gateway/provider/client concurrency checks passed,
        # and only when RPM enforcement applied.
        if (rpm_limit and not skip_rpm_count
                and reason not in {
                    "gateway_capacity", "provider_capacity",
                    "client_capacity",
                }):
            self._client_rpm_count_locked(quota_key)
        return reason

    def _provider_limit_locked(self, provider_key: str) -> int:
        """Per-provider concurrency cap, or 0 when TRACKED-only.

        Read from the explicit ``provider_limits`` map keyed by provider
        name (``LOCUS_PROVIDER_LIMITS``). No entry for the provider means
        the level is tracked but not independently limited, preserving
        the historical behavior for unconfigured upstreams.
        """
        for name, limit in (self.config.provider_limits or {}).items():
            if self._provider_key(name) == provider_key:
                return max(0, int(limit))
        return 0

    def effective_provider_limit(self, provider: str) -> int:
        """Return the installed shared provider cap; zero means tracked-only."""
        with self._lock:
            return self._provider_limit_locked(self._provider_key(provider))

    def provider_capacity(self, provider: str) -> Dict[str, Optional[int]]:
        """Return authoritative provider ceiling and currently available slots.

        The effective ceiling includes the shared gateway ceiling. A configured
        provider limit larger than gateway capacity therefore cannot advertise
        more usable slots than the gateway can dispatch.
        """
        with self._lock:
            key = self._provider_key(provider)
            configured = self._provider_limit_locked(key)
            ceiling = min(
                max(1, int(self.config.max_concurrent_global)),
                configured if configured > 0 else max(1, int(self.config.max_concurrent_global)),
            )
            active = int(self._active_by_provider.get(key, 0) or 0)
            return {
                "configured_limit": configured or None,
                "effective_limit": ceiling,
                "active": active,
                "remaining": max(0, ceiling - active),
            }

    def effective_account_limit(self, account: str, provider: str = "") -> int:
        """Return the installed account cap; zero means tracked-only."""
        with self._lock:
            return self._account_limit_locked(provider, account)

    def effective_client_limit(self, client: str) -> int:
        """Return the installed gateway-wide client concurrency cap."""
        with self._lock:
            return self._client_limit_locked(self._client_key(client))

    def _account_limit_locked(self, provider: str, account: str) -> int:
        """Exact provider/account concurrency limit; zero is tracked-only."""
        from gateway.physical_capacity_policy import account_capacity_limit

        return account_capacity_limit(self.config, provider, account)

    def _client_limit_locked(self, client_key: str) -> int:
        # Per-client quota override (configured spending/quota grants) wins
        # over the base per-client concurrency when it is tighter.
        limit = self.config.max_concurrent_per_client
        for name, quotas in self.config.client_quotas.items():
            if self._client_key(name) == client_key:
                override = int(quotas.get("max_concurrent_requests") or 0)
                if override > 0:
                    limit = min(limit, override) if limit > 0 else override
                break
        return max(1, limit)

    def _client_rpm_limit_locked(self, client_key: str) -> int:
        for name, quotas in self.config.client_quotas.items():
            if self._client_key(name) == client_key:
                return max(0, int(quotas.get("max_requests_per_minute") or 0))
        return 0

    def _client_spend_limit_locked(self, client_key: str) -> float:
        for name, quotas in self.config.client_quotas.items():
            if self._client_key(name) == client_key:
                daily = float(quotas.get("max_daily_spend_usd") or 0.0)
                monthly = float(quotas.get("max_monthly_spend_usd") or 0.0)
                return min(v for v in (daily, monthly) if v > 0) if (
                    daily > 0 or monthly > 0
                ) else 0.0
        return 0.0

    def _client_rpm_count_locked(self, client_key: str) -> int:
        window = self._client_rpm.get(client_key)
        if not window:
            return 0
        cutoff = self._clock() - 60.0
        while window and window[0] <= cutoff:
            window.popleft()
        return len(window)

    def _client_over_spend_locked(self, client_key: str) -> bool:
        limit = self._client_spend_limit_locked(client_key)
        if limit <= 0:
            return False
        return self._client_spend_usd.get(client_key, 0.0) >= limit

    # ---- atomic hierarchical reservation --------------------------------

    #: Rejection reason to the budget level that produced it. Used to
    #: fill :class:`AdmissionDecision` without re-deriving scope.
    _REJECTION_SCOPES = {
        "gateway_capacity": "gateway",
        "provider_capacity": "provider",
        "client_capacity": "client",
        "client_rate_limit": "client",
        "client_spend_limit": "client",
        "account_capacity": "account",
        "credential_capacity": "provider_credential",
        "background_capacity": "gateway_background",
    }

    def decide(self, client: str, provider: str = "", model: str = "",
               account: str = "",
               logical: Optional["LogicalRequestTicket"] = None,
               credential: str = "",
               is_background: bool = False,
               ) -> "AdmissionDecision":
        """Atomically attempt every applicable budget level, or none.

        Reservation order: gateway-wide -> provider -> client -> account ->
        model (matching the audit's hierarchy). All levels are taken under
        one lock; if any level is unavailable, the levels already taken are
        released in reverse order, so a refused admission never leaves a
        dangling slot at any level.

        Returns an :class:`AdmissionDecision` carrying the
        :class:`SharedReservation` ticket on success (release it exactly
        once via :meth:`release`) or the denial reason and scope on
        refusal. The reason is computed under the same lock as the
        capacity check, so concurrent denials for different scopes always
        observe their own accurate reason.

        When ``logical`` (a ticket from :meth:`begin_logical_request`)
        is provided, the logical request already consumed its one RPM
        quota unit at begin time: this attempt records a physical
        observation against the ticket without consuming another RPM
        unit, so retries never amplify the rate quota. Without a ticket
        (legacy production path) each granted attempt still consumes one
        RPM unit; threading tickets through the coordinator retry path
        is the follow-on that retires that legacy behavior.
        """
        from gateway.admission_shared import AdmissionDecision, SharedReservation

        # Client fairness is gateway-wide: routing one client to several
        # environments must not multiply its shared concurrency allowance.
        client_key = self._client_key(client)
        provider_key = self._provider_key(provider)
        account_key = self._account_key(provider, account)
        model_key = self._scoped_model_key(provider, account, model)
        credential_key = (self._credential_key(provider, account, credential)
                          if credential else "")
        with self._lock:
            reason = self._probe_locked(
                client, provider, model, account,
                skip_rpm_count=logical is not None,
                credential=credential,
                is_background=is_background)
            if reason:
                self._last_rejection_reason = reason
                return AdmissionDecision(
                    reservation=None,
                    rejection_scope=self._REJECTION_SCOPES.get(
                        reason, ""),
                    rejection_reason=reason,
                )
            # The caller holds self._lock from the scope check through this
            # all-or-nothing hierarchy mutation.
            acquire_hierarchy(
                self,
                AdmissionReservationKeys(
                    client=client_key,
                    provider=provider_key,
                    account=account_key,
                    model=model_key,
                    credential=credential_key,
                    is_background=bool(is_background),
                ),
                logical=logical,
            )
            reservation = SharedReservation(
                client_key=client_key,
                provider_key=provider_key,
                account_key=account_key,
                model_key=model_key,
                credential_key=credential_key,
                is_background=bool(is_background),
            )
            self._last_rejection_reason = ""
            return AdmissionDecision(reservation=reservation)

    def reserve(self, client: str, provider: str = "", model: str = "",
                account: str = "",
                logical: Optional["LogicalRequestTicket"] = None,
                credential: str = "",
                is_background: bool = False,
                ) -> Optional["SharedReservation"]:
        """Compatibility wrapper around :meth:`decide`.

        Returns the ticket on success or ``None`` on refusal. New code
        must use :meth:`decide` and read the denial reason from the
        returned decision instead of the shared
        :attr:`last_rejection_reason` diagnostic, which a concurrent
        thread may overwrite between the refusal and the read.
        """
        return self.decide(
            client, provider, model, account=account,
            logical=logical, credential=credential,
            is_background=is_background).reservation

