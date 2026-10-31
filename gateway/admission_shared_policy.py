"""Hierarchical capacity checks and atomic admission decisions."""
from __future__ import annotations

from collections import deque
from typing import Dict, Optional

from gateway.admission_shared_index import MAX_BUDGET_RPM_SAMPLES


class SharedAdmissionPolicyMixin:
    """Probe scope limits and atomically reserve/reconcile all levels."""

    def probe(self, client: str, provider: str = "", model: str = "",
              account: str = "", credential: str = "") -> str:
        """Check whether a reservation would succeed.

        Returns "" when a reservation would succeed, otherwise the rejection
        reason ("gateway_capacity", "provider_capacity", "client_capacity",
        "client_rate_limit", "client_spend_limit" or "account_capacity").
        Side-effect-free with respect to CAPACITY -- it reserves nothing and
        changes no counter -- but a non-empty result is recorded in
        ``_last_rejection_reason`` so the budget's diagnostic does not claim
        no refusal happened when it just refused someone. A successful probe
        resets that field to "".
        """
        with self._lock:
            reason = self._probe_locked(client, provider, model, account,
                                       credential=credential)
            self._last_rejection_reason = reason
            return reason

    def _probe_locked(self, client: str, provider: str, model: str,
                      account: str = "",
                      skip_rpm_count: bool = False,
                      credential: str = "") -> str:
        if self._gateway_active >= self.config.max_concurrent_global:
            return "gateway_capacity"
        provider_key = self._provider_key(provider)
        provider_limit = self._provider_limit_locked(provider_key)
        if provider_limit > 0 and self._active_by_provider.get(
                provider_key, 0) >= provider_limit:
            return "provider_capacity"
        # Quota grants are configured under bare names and apply to every
        # scope that name appears in; occupancy counters are scope-qualified
        # so one identity cannot consume another scope's allowance.
        quota_key = self._client_key(client)
        client_limit = self._client_limit_locked(quota_key)
        if self._active_by_client.get(quota_key, 0) >= client_limit:
            return "client_capacity"
        rpm = self._client_rpm_limit_locked(quota_key)
        if rpm and not skip_rpm_count and self._client_rpm_count_locked(
                quota_key) >= rpm:
            return "client_rate_limit"
        # Spend is global per client identity: one wallet across routes.
        if self._client_over_spend_locked(quota_key):
            return "client_spend_limit"
        account_key = self._account_key(account)
        account_limit = self._account_limit_locked(account_key)
        if account_limit > 0 and self._active_by_account.get(
                account_key, 0) >= account_limit:
            return "account_capacity"
        if credential:
            credential_key = self._credential_key(
                provider, account, credential)
            credential_limit = max(1, int(getattr(
                self.config, "max_concurrent_per_credential",
                self.config.max_concurrent_per_client) or
                self.config.max_concurrent_per_client))
            if self._active_by_credential.get(credential_key, 0) >= credential_limit:
                return "credential_capacity"
        return ""

    def _provider_limit_locked(self, provider_key: str) -> int:
        """Per-provider concurrency cap, or 0 when TRACKED-only.

        Read from the explicit ``provider_limits`` map keyed by provider
        name (``FI_GW_PROVIDER_LIMITS``). No entry for the provider means
        the level is tracked but not independently limited, preserving
        the historical behavior for unconfigured upstreams.
        """
        for name, limit in (self.config.provider_limits or {}).items():
            if self._provider_key(name) == provider_key:
                return max(0, int(limit))
        return 0

    def _account_limit_locked(self, account_key: str) -> int:
        """Per-account concurrency limit, or 0 when TRACKED-only.

        Enforcement is discoverable from the EXISTING ``client_quotas`` map
        using the account name as the quota key (the same
        ``max_concurrent_requests`` key the per-client level reads). No
        configured quota for the account means the level is tracked but not
        independently limited.
        """
        for name, quotas in self.config.client_quotas.items():
            if self._account_key(name) == account_key:
                return max(0, int(quotas.get("max_concurrent_requests") or 0))
        return 0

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
    }

    def decide(self, client: str, provider: str = "", model: str = "",
               account: str = "",
               logical: Optional["LogicalRequestTicket"] = None,
               credential: str = ""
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
        account_key = self._account_key(account)
        model_key = self._scoped_model_key(provider, account, model)
        credential_key = (self._credential_key(provider, account, credential)
                          if credential else "")
        with self._lock:
            reason = self._probe_locked(
                client, provider, model, account,
                skip_rpm_count=logical is not None,
                credential=credential)
            if reason:
                self._last_rejection_reason = reason
                return AdmissionDecision(
                    reservation=None,
                    rejection_scope=self._REJECTION_SCOPES.get(
                        reason, ""),
                    rejection_reason=reason,
                )
            # --- take, in hierarchy order, under one lock ---------------
            self._gateway_active += 1
            taken = set()
            taken.add("gateway")
            try:
                self._active_by_provider[provider_key] = (
                    self._active_by_provider.get(provider_key, 0) + 1
                )
                taken.add("provider")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_provider(provider_key)
                self._active_by_client[client_key] = (
                    self._active_by_client.get(client_key, 0) + 1
                )
                taken.add("client")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_client(client_key)
                self._active_by_account[account_key] = (
                    self._active_by_account.get(account_key, 0) + 1
                )
                taken.add("account")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_account(account_key)
                if credential_key:
                    self._active_by_credential[credential_key] = (
                        self._active_by_credential.get(credential_key, 0) + 1)
                    taken.add("credential")
                    self._touch_credential(credential_key)
                if logical is not None:
                    # The logical request consumed its one RPM unit at
                    # begin time; this physical attempt only observes.
                    logical.attempts += 1
                    taken.add("logical_attempt")
                else:
                    window = self._client_rpm.setdefault(
                        client_key, deque(maxlen=MAX_BUDGET_RPM_SAMPLES)
                    )
                    window.append(self._clock())
                    taken.add("rpm")
                self._active_by_model[model_key] = (
                    self._active_by_model.get(model_key, 0) + 1
                )
                taken.add("model")
                # The marker is recorded BEFORE the touch helper so
                # that a raising helper still unwinds the counter.
                self._touch_model(model_key)
                self._logical_requests_total += 1
                taken.add("logical_total")
                self._logical_active += 1
                taken.add("logical_active")
                # Every successful reserve is one physical execution
                # attempt at the real admission boundary. The ticketed
                # logical-request API (begin/record/complete) is still
                # test-only, so without this the production
                # physical_attempts_total stayed 0 while logical counts
                # grew -- a misleading dashboard. Retries re-enter via
                # reserve(), so each physical attempt stays visible
                # here; per-logical RPM quota split is follow-on work.
                self._physical_attempts_total += 1
                taken.add("physical_total")
            except Exception:
                # Roll back EXACTLY what was taken, in reverse order.
                #
                # Only a level that was actually incremented is
                # unwound.  Decrementing a counter that was never
                # incremented would raise KeyError and mask the
                # original error; leaving a taken counter in place
                # would leak a capacity slot for ever.  Each rollback
                # uses the same safe idiom as release().
                if "model" in taken:
                    self._rollback_counter(self._active_by_model, model_key)
                if "logical_attempt" in taken and logical is not None:
                    logical.attempts = max(0, logical.attempts - 1)
                if "rpm" in taken:
                    rpm_window = self._client_rpm.get(client_key)
                    if rpm_window:
                        try:
                            rpm_window.pop()
                        except IndexError:
                            pass
                        if not rpm_window:
                            self._client_rpm.pop(client_key, None)
                if "account" in taken:
                    self._rollback_counter(self._active_by_account, account_key)
                if "credential" in taken:
                    self._rollback_counter(self._active_by_credential,
                                           credential_key)
                if "client" in taken:
                    self._rollback_counter(self._active_by_client, client_key)
                if "provider" in taken:
                    self._rollback_counter(self._active_by_provider, provider_key)
                if "gateway" in taken:
                    self._gateway_active = max(0, self._gateway_active - 1)
                if "logical_active" in taken:
                    self._logical_active = max(0, self._logical_active - 1)
                if "logical_total" in taken:
                    self._logical_requests_total = max(
                        0, self._logical_requests_total - 1)
                if "physical_total" in taken:
                    self._physical_attempts_total = max(
                        0, self._physical_attempts_total - 1)
                raise
            reservation = SharedReservation(
                client_key=client_key,
                provider_key=provider_key,
                account_key=account_key,
                model_key=model_key,
                credential_key=credential_key,
            )
            self._last_rejection_reason = ""
            return AdmissionDecision(reservation=reservation)

    def reserve(self, client: str, provider: str = "", model: str = "",
                account: str = "",
                logical: Optional["LogicalRequestTicket"] = None,
                credential: str = ""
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
            logical=logical, credential=credential).reservation

