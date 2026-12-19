"""The ONE owner of batch authorization decisions.

Extracted (F04) from gateway.batch.service: the submission and job-access
authorization rules were static/class methods on BatchSubmissionService.
They are now BatchAccessPolicy, which reuses the EXISTING identity/scope
machinery (``gateway.security.Principal`` plus the shared scope policy)
-- there is no second authorization system. Fail-closed is preserved:
missing principal, scope exclusion, or a restricted model/environment is
refused before any durable write.
"""
from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence

from gateway.security.authorization import (
    allows_account_scope, allows_provider_scope, allows_model_scope,
    scope_family_present, PERMISSION_MODEL_PREFIX,
)
from gateway.security.auth import AuthenticationFailed, AuthorizationDenied


class BatchAccessPolicy:
    """Authorization for batch submission and per-job access."""

    @staticmethod
    def authorize_submission(
        principal: Any,
        *,
        provider: str,
        account: str,
        client_key: Optional[Any] = None,
        models: Optional[Sequence[str]] = None,
    ) -> None:
        """Enforce provider/account scope and client key restrictions.

        ``principal`` is the already-resolved ``gateway.security.Principal``
        an HTTP endpoint produces via the existing identity layer.
        ``client_key`` is the verified ``ClientAPIKey`` carrying optional
        individual scope upper bounds (models, providers, accounts).
        Fail closed: a missing principal, or scope exclusion, is refused.
        """
        if principal is None:
            raise AuthenticationFailed(
                "an authorized client identity is required to submit a batch job")
        permissions = getattr(principal, "permissions", None)
        if permissions is None:
            raise AuthenticationFailed(
                "batch submission requires a principal with resolved permissions")
        if not allows_provider_scope(permissions, provider, account):
            raise AuthorizationDenied(
                f"provider '{provider}' is not permitted for batch submission "
                f"by this client")
        if not allows_account_scope(permissions, account):
            raise AuthorizationDenied(
                f"account '{account}' is not permitted for batch submission "
                f"by this client")
        if client_key is not None:
            key_providers = getattr(client_key, "providers", ()) or ()
            if key_providers:
                if provider not in key_providers:
                    raise AuthorizationDenied(
                        f"provider '{provider}' is not permitted for this client key")
            key_accounts = getattr(client_key, "accounts", ()) or ()
            if key_accounts:
                if account not in key_accounts:
                    raise AuthorizationDenied(
                        f"account '{account}' is not permitted for this client key")
        if models is not None:
            if scope_family_present(permissions, PERMISSION_MODEL_PREFIX):
                if not models:
                    raise AuthorizationDenied(
                        "job carries no model; model scope is restricted for this client")
                for m in models:
                    if not m or not allows_model_scope(permissions, m, m):
                        raise AuthorizationDenied(
                            f"model '{m}' is not permitted for batch submission by this client")
            if client_key is not None:
                key_models = getattr(client_key, "models", ()) or ()
                if key_models:
                    if not models:
                        if "*" not in key_models:
                            raise AuthorizationDenied(
                                "job carries no model; model restrictions are configured for this client key")
                    elif "*" not in key_models:
                        for m in models:
                            if not m or m not in key_models:
                                raise AuthorizationDenied(
                                    f"model '{m}' is not permitted for this client key")

    @classmethod
    def authorize_job_access(
        cls,
        principal: Any,
        record: Any,
        *,
        client_key: Optional[Any] = None,
    ) -> None:
        """Revalidate access to an existing batch job for reads and cancellations.

        Verifies that:
        1. Principal identity matches the owning client (record.client == principal.name).
        2. Principal and client_key permit the job's provider and account.
        3. Principal and client_key permit the job's models.
        4. Key-level environment restrictions permit the job's environment.

        Preserves cross-key access for authorized rotation successors whose
        effective scopes permit the job. Raises AuthenticationFailed or
        AuthorizationDenied on failure.
        """
        if principal is None:
            raise AuthenticationFailed("an authorized client identity is required")
        if record is None or getattr(record, "client", None) != getattr(principal, "name", None):
            raise AuthorizationDenied("unauthorized job access")

        models = [
            str(r.get("model") or "")
            for r in getattr(record, "requests", [])
            if isinstance(r, (dict, Mapping))
        ]
        cls.authorize_submission(
            principal,
            provider=record.provider,
            account=record.account,
            client_key=client_key,
            models=models,
        )

        permissions = getattr(principal, "permissions", None)
        rec_env = getattr(record, "environment", "")
        if permissions is not None and rec_env:
            if not allows_account_scope(permissions, rec_env):
                raise AuthorizationDenied(
                    f"environment '{rec_env}' is not permitted for this client")

        if client_key is not None:
            key_envs = getattr(client_key, "environments", ()) or ()
            if key_envs and rec_env and rec_env not in key_envs:
                raise AuthorizationDenied(
                    f"environment '{rec_env}' is not permitted for this client key")
