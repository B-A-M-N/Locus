"""Transport-independent application-key administration operations.

The service coordinates issuance policy with the existing authorization
policy and verifier store. It owns no key state and performs no HTTP I/O.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional, Tuple

from gateway.security.client_key_policy import (
    application_key_grant_error,
    application_key_prerequisite_plan,
    provider_isolated_key_restrictions,
)
from gateway.credentials.client_key_rotation import (
    ClientKeyRotationService,
    RetireApplicationKeyRotation,
    RotateApplicationKey,
)


def build_client_config_guidance(
    config: Any,
    *,
    environments: Tuple[str, ...],
    providers: Tuple[str, ...] = (),
    models: Tuple[str, ...] = (),
) -> dict:
    """Project copy-ready client configuration guidance from actual endpoint contracts (R30-018).

    Handles IPv6 host formatting, external ingress URLs, unified vs provider-scoped
    routing, and emits ONLY dialects supported by the issued environments/providers.
    Never reads or returns plaintext secrets from the verifier store.
    """
    ext_url = str(getattr(config, "external_ingress_url", "") or "").strip().rstrip("/")
    if ext_url:
        base_origin = ext_url
    else:
        host = str(getattr(config, "bind", getattr(config, "host", getattr(config, "listen_host", "127.0.0.1"))) or "127.0.0.1")
        port = int(getattr(config, "port", getattr(config, "listen_port", 18769)) or 18769)
        formatted_host = f"[{host}]" if (":" in host and not host.startswith("[")) else host
        base_origin = f"http://{formatted_host}:{port}"

    key_mode = str(getattr(config, "client_key_mode", "hybrid") or "hybrid")
    routing_mode = str(getattr(config, "routing_mode", "provider_routes") or "provider_routes")
    envs = tuple(environments)
    is_unified = (
        routing_mode == "unified"
        or key_mode == "unified"
        or (key_mode == "hybrid" and len(envs) > 1 and not providers)
    )
    access_workflow = "unified" if is_unified else "provider_scoped"
    if is_unified:
        openai_base_url = f"{base_origin}/v1"
        anthropic_base_url = f"{base_origin}/anthropic"
    elif len(envs) == 1:
        openai_base_url = f"{base_origin}/{envs[0]}/v1"
        anthropic_base_url = f"{base_origin}/{envs[0]}/anthropic"
    else:
        openai_base_url = f"{base_origin}/v1"
        anthropic_base_url = f"{base_origin}/anthropic"

    lower_provs = {str(p).lower() for p in providers} | {str(e).lower() for e in envs}
    supports_anthropic = (not lower_provs) or any("anthropic" in p or "claude" in p for p in lower_provs) or is_unified
    dialects: dict[str, Any] = {
        "openai_compatible": {
            "base_url": openai_base_url,
            "auth_header": "Authorization: Bearer <LOCUS_API_KEY>",
            "alternate_header": "X-Locus-API-Key: <LOCUS_API_KEY>",
        },
    }
    if supports_anthropic:
        dialects["anthropic_messages"] = {
            "base_url": anthropic_base_url,
            "auth_header": "X-Locus-API-Key: <LOCUS_API_KEY>",
        }

    return {
        "access_workflow": access_workflow,
        "client_key_mode": key_mode,
        "routing_mode": routing_mode,
        "base_url": openai_base_url,
        "dialects": dialects,
        "authentication_requirements": {
            "mode": str(getattr(config, "client_identity_mode", "cooperative") or "cooperative"),
            "upstream_secrets_exposed": False,
            "spending_limits_mandatory": False,
        },
        "permitted_environments": list(envs),
        "permitted_providers": list(providers),
        "permitted_models": list(models),
    }


@dataclass(frozen=True)
class CreateApplicationKey:
    """Validated values needed to issue one application credential."""

    name: str
    environments: Tuple[str, ...]
    applications: Optional[Tuple[str, ...]] = None
    allow_multiple: bool = False
    models: Tuple[str, ...] = ()
    providers: Tuple[str, ...] = ()
    accounts: Tuple[str, ...] = ()
    principal_id: Optional[str] = None


@dataclass(frozen=True)
class RevokeApplicationKey:
    """Validated key identity for one revocation operation."""

    name: str
    key_id: Optional[str] = None


class ClientKeyAdministrationService:
    """Apply current grants and issue keys through the canonical store."""

    def __init__(self, config: Any, store: Any, *,
                 rotation_service: Any = None) -> None:
        self.config = config
        self.store = store
        self.rotation = rotation_service or ClientKeyRotationService(
            config, store, validate_restrictions=self._validated_restrictions)

    def create(self, command: CreateApplicationKey):
        """Validate issuance against current policy, then create one key."""
        principal_id = (command.name if command.principal_id is None
                        else command.principal_id)
        applications = (tuple(command.applications)
                        if command.applications is not None
                        else None)
        application_scope = applications or (principal_id,)
        self._validate_principal_and_applications(
            principal_id, applications)
        providers, accounts = self._validated_restrictions(
            principal_id, command.environments, application_scope,
            command.models, command.providers, command.accounts)
        return self.store.create(
            command.name,
            command.environments,
            self.config.production_environments,
            applications=applications,
            allow_multiple=command.allow_multiple,
            models=command.models,
            providers=providers,
            accounts=accounts,
            principal_id=principal_id,
            max_age_seconds=getattr(
                self.config, "client_key_max_age_seconds", None),
            renew_before_seconds=int(getattr(
                self.config, "client_key_renew_before_seconds", 0) or 0),
        )

    def preview_create(self, command: CreateApplicationKey):
        """Validate and describe one issuance without touching key state.

        Creation re-runs this policy against the then-current config, since
        grants may change between preview and confirmation.
        """
        principal_id = (command.name if command.principal_id is None
                        else command.principal_id)
        applications = (tuple(command.applications)
                        if command.applications is not None
                        else None)
        application_scope = applications or (principal_id,)
        self._validate_principal_and_applications(
            principal_id, applications)
        providers, accounts = self._validated_restrictions(
            principal_id, command.environments, application_scope,
            command.models, command.providers, command.accounts)
        permissions = getattr(self.config, "client_permissions", {}) or {}
        quotas = getattr(self.config, "client_quotas", {}) or {}
        return {
            "valid": True,
            "name": command.name,
            "principal_id": principal_id,
            "environments": list(command.environments),
            "applications": list(application_scope),
            "allow_multiple": command.allow_multiple,
            "key_restrictions": {
                "models": list(command.models),
                "providers": list(providers or ()),
                "accounts": list(accounts or ()),
            },
            "principals": [{
                "name": principal_id,
                "permissions": list(permissions.get(principal_id, ()) or ()),
                "quotas": dict(quotas.get(principal_id, {}) or {}),
            }],
            "key_lifetime_seconds": getattr(
                self.config, "client_key_max_age_seconds", None),
            "renew_before_expiry_seconds": int(getattr(
                self.config, "client_key_renew_before_seconds", 0) or 0),
            "client_config_guidance": build_client_config_guidance(
                self.config,
                environments=command.environments,
                providers=tuple(providers or ()),
                models=command.models,
            ),
        }

    def plan_create(self, command: CreateApplicationKey):
        """Return read-only grant/quota prerequisites for key issuance."""
        principal_id = (command.name if command.principal_id is None
                        else command.principal_id)
        applications = (tuple(command.applications)
                        if command.applications is not None else None)
        application_scope = applications or (principal_id,)
        self._validate_principal_and_applications(
            principal_id, applications)
        providers, accounts = provider_isolated_key_restrictions(
            self.config, command.environments,
            command.providers or (), command.accounts or ())
        plan = application_key_prerequisite_plan(
            self.config, principal_id, command.environments,
            application_scope, models=command.models,
            providers=providers or (), accounts=accounts or ())
        plan["name"] = command.name
        plan["allow_multiple"] = command.allow_multiple
        plan["key_restrictions"] = {
            "models": list(command.models),
            "providers": list(providers or ()),
            "accounts": list(accounts or ()),
        }
        permissions = getattr(self.config, "client_permissions", {}) or {}
        current_permissions = set(permissions.get(principal_id, ()) or ())
        additions = set(plan["missing_permissions"])
        additions.update("model:" + model
                         for model in plan["missing_model_grants"])
        generation = getattr(self.config, "generation", None)
        plan["policy_draft"] = {
            "principal_id": principal_id,
            "expected_generation": (
                generation if isinstance(generation, int)
                and not isinstance(generation, bool) else None),
            "add_permissions": sorted(additions),
            "resulting_permissions": sorted(current_permissions | additions),
            "current_quota": dict(
                (getattr(self.config, "client_quotas", {}) or {}).get(
                    principal_id, {}) or {}),
            "quota_requires_operator_choice": principal_id in
                plan["missing_quota_principals"],
            "applied": False,
        }
        return plan

    def rotate(self, command: RotateApplicationKey):
        """Delegate rotation lifecycle to its explicit service owner."""
        return self.rotation.rotate(command)

    def revoke(self, command: RevokeApplicationKey):
        """Revoke through the canonical verifier store."""
        return self.store.revoke(command.name, key_id=command.key_id)

    def retire_rotation(self, command: RetireApplicationKeyRotation):
        """Delegate proof-bound retirement to its lifecycle owner."""
        return self.rotation.retire_rotation(command)

    def _validated_restrictions(self, name, environments, applications,
                                models, providers, accounts):
        providers, accounts = provider_isolated_key_restrictions(
            self.config, environments, providers or (), accounts or ())
        grant_error = application_key_grant_error(
            self.config,
            name,
            environments,
            applications,
            models=models or (),
            providers=providers or (),
            accounts=accounts or (),
        )
        if grant_error:
            raise ValueError(grant_error)
        return providers, accounts

    @staticmethod
    def _validate_principal_and_applications(principal_id, applications):
        from gateway.credentials.client_api_keys import ClientAPIKeyStore
        from gateway.config_clients import _valid_client_name
        if not isinstance(principal_id, str) or not _valid_client_name(principal_id):
            raise ValueError("invalid principal id")
        if applications is None:
            return
        try:
            ClientAPIKeyStore._applications(principal_id, applications)
        except ValueError as exc:
            raise ValueError(str(exc)) from None
