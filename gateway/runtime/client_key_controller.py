"""Authenticated HTTP controller for application key administration.

The controller owns transport parsing and response mapping. Key lifecycle
policy remains in ClientKeyAdministrationService and verifier state remains
in the canonical credential store.
"""

from __future__ import annotations

import json
from typing import Any, Callable

from gateway.runtime import http as _runtime_http_mod


def handle_client_api_keys(
    handler: Any, action: str, *, unique_pairs: Callable
) -> None:
    """Handle one authenticated application-key control operation."""
    if not handler._authorize_control_endpoint():
        handler._send_client_error(
            401,
            "gateway_authentication_required",
            "A valid status credential is required.",
        )
        return
    config = handler._active_config()
    if not getattr(config, "client_key_store_path", ""):
        handler._send_control_json(
            503,
            {
                "available": False,
                "message": "Locus application key storage is not configured.",
                "remediation": "Set LOCUS_CLIENT_KEY_STORE and an explicit LOCUS_PRODUCTION_ENVIRONMENTS inventory, then restart.",
            },
        )
        return
    durability_status = "durable"
    try:
        from gateway.credentials.client_api_keys import client_api_key_store

        store = (None if action in ("plan_create", "preview_create")
                 else client_api_key_store(config.client_key_store_path))
        if action == "list":
            application = getattr(
                getattr(handler, "server", None), "application", None)
            if application is not None:
                generation = getattr(application, "generation", None)
            else:
                generation = getattr(handler, "_request_generation", None)
                if generation is None:
                    generation = getattr(
                        getattr(handler, "runtime", None), "generation", None)
            from gateway.runtime.client_key_targets import client_key_scope_options

            handler._send_control_json(
                200,
                {
                    "available": True,
                    "client_key_mode": str(
                        getattr(config, "client_key_mode", "unknown") or "unknown"
                    ),
                    "production_environments": list(config.production_environments),
                    "scope_options": client_key_scope_options(
                        generation, config.production_environments),
                    "keys": [key.public_dict() for key in store.list_keys()],
                },
            )
            return
        raw = _runtime_http_mod.read_control_body(handler)
        payload = json.loads(raw, object_pairs_hook=unique_pairs)
        if not isinstance(payload, dict):
            raise ValueError("request body must be an object")
        if action in ("create", "preview_create", "plan_create"):
            allowed = {
                "name",
                "principal_id",
                "environments",
                "applications",
                "allow_multiple",
                "models",
                "providers",
                "accounts",
            }
            if set(payload) - allowed or not isinstance(payload.get("name"), str):
                raise ValueError("name and optional environments are required")
            environments = payload.get(
                "environments", list(config.production_environments)
            )
            if not isinstance(environments, list) or any(
                (not isinstance(item, str) for item in environments)
            ):
                raise ValueError("environments must be a list of route names")
            applications = payload.get("applications")
            if applications is not None:
                if (
                    not isinstance(applications, list)
                    or not applications
                    or any((not isinstance(item, str) for item in applications))
                ):
                    raise ValueError("applications must be a list of client names")
                if len(set(applications)) != len(applications):
                    raise ValueError("duplicate application name")
            allow_multiple = payload.get("allow_multiple", False)
            if not isinstance(allow_multiple, bool):
                raise ValueError("allow_multiple must be a boolean")
            models = payload.get("models")
            if models is not None and (
                not isinstance(models, list)
                or any((not isinstance(item, str) for item in models))
            ):
                raise ValueError("models must be a list of strings")
            providers = payload.get("providers")
            if providers is not None and (
                not isinstance(providers, list)
                or any((not isinstance(item, str) for item in providers))
            ):
                raise ValueError("providers must be a list of strings")
            accounts = payload.get("accounts")
            if accounts is not None and (
                not isinstance(accounts, list)
                or any((not isinstance(item, str) for item in accounts))
            ):
                raise ValueError("accounts must be a list of strings")
            name = payload["name"]
            principal_id = payload.get("principal_id", name)
            if not isinstance(principal_id, str) or not principal_id:
                raise ValueError("principal_id must be a string")
            from gateway.runtime.client_key_admin import (
                ClientKeyAdministrationService,
                CreateApplicationKey,
            )

            command = CreateApplicationKey(
                name=name,
                environments=tuple(environments),
                principal_id=principal_id,
                applications=(
                    tuple(applications) if applications is not None else None
                ),
                allow_multiple=allow_multiple,
                models=tuple(models or ()),
                providers=tuple(providers or ()),
                accounts=tuple(accounts or ()),
            )
            if action in ("preview_create", "plan_create"):
                service = ClientKeyAdministrationService(config, None)
                response = (service.plan_create(command)
                            if action == "plan_create"
                            else service.preview_create(command))
                handler._send_control_json(
                    200, response)
                return
            service = ClientKeyAdministrationService(config, store)
            key, secret = service.create(command)
        elif action in ("rotate", "stage_rotate"):
            allowed = {"name", "key_id", "staged", "models", "providers", "accounts"}
            if set(payload) - allowed or not isinstance(payload.get("name"), str):
                raise ValueError("name is required")
            staged = payload.get("staged", False)
            if not isinstance(staged, bool):
                raise ValueError("staged must be a boolean")
            key_id = payload.get("key_id")
            if key_id is not None and (not isinstance(key_id, str)):
                raise ValueError("key_id must be a string")
            models = payload.get("models")
            if models is not None and (
                not isinstance(models, list)
                or any((not isinstance(item, str) for item in models))
            ):
                raise ValueError("models must be a list of strings")
            providers = payload.get("providers")
            if providers is not None and (
                not isinstance(providers, list)
                or any((not isinstance(item, str) for item in providers))
            ):
                raise ValueError("providers must be a list of strings")
            accounts = payload.get("accounts")
            if accounts is not None and (
                not isinstance(accounts, list)
                or any((not isinstance(item, str) for item in accounts))
            ):
                raise ValueError("accounts must be a list of strings")
            from gateway.runtime.client_key_admin import (
                ClientKeyAdministrationService,
                RotateApplicationKey,
            )

            key, secret = ClientKeyAdministrationService(config, store).rotate(
                RotateApplicationKey(
                    name=payload["name"],
                    key_id=key_id,
                    staged=action == "stage_rotate" or staged,
                    models=tuple(models) if models is not None else None,
                    providers=tuple(providers) if providers is not None else None,
                    accounts=tuple(accounts) if accounts is not None else None,
                )
            )
        elif action == "revoke":
            allowed = {"name", "key_id"}
            if set(payload) - allowed or not isinstance(payload.get("name"), str):
                raise ValueError("name is required")
            key_id = payload.get("key_id")
            if key_id is not None and (not isinstance(key_id, str)):
                raise ValueError("key_id must be a string")
            from gateway.runtime.client_key_admin import (
                ClientKeyAdministrationService,
                RevokeApplicationKey,
            )

            key = ClientKeyAdministrationService(config, store).revoke(
                RevokeApplicationKey(payload["name"], key_id)
            )
            handler._send_control_json(200, {"success": True, "key": key.public_dict()})
            return
        elif action == "retire_rotation":
            allowed = {"name", "key_id", "successor_secret"}
            if (
                set(payload) - allowed
                or not isinstance(payload.get("name"), str)
                or (not isinstance(payload.get("key_id"), str))
                or (not isinstance(payload.get("successor_secret"), str))
                or (len(payload["successor_secret"]) > 128)
            ):
                raise ValueError("name, key_id, and successor_secret are required")
            from gateway.runtime.client_key_admin import (
                ClientKeyAdministrationService,
                RetireApplicationKeyRotation,
            )

            key = ClientKeyAdministrationService(config, store).retire_rotation(
                RetireApplicationKeyRotation(
                    payload["name"], payload["key_id"], payload["successor_secret"]
                )
            )
            handler._send_control_json(200, {"success": True, "key": key.public_dict()})
            return
        else:
            handler._send_client_error(404, "not_found", "not found")
            return
    except _runtime_http_mod.ControlBodyError as exc:
        handler._send_client_error(exc.status, exc.code, str(exc))
        return
    except Exception as exc:
        from gateway.credentials.client_api_keys import (
            ClientAPIKeyStoreCommitUncertain,
            ClientAPIKeyStoreUnavailable,
        )

        if isinstance(exc, ClientAPIKeyStoreCommitUncertain):
            if exc.key is not None and exc.secret is not None:
                key, secret = (exc.key, exc.secret)
                durability_status = "uncertain"
            else:
                handler._send_client_error(
                    503,
                    "client_api_key_store_durability_uncertain",
                    "The application-key store write may have committed, but durability is uncertain. Check the key inventory before retrying.",
                )
                return
        if isinstance(exc, ClientAPIKeyStoreUnavailable):
            if durability_status != "uncertain":
                handler._send_client_error(
                    503,
                    "client_api_key_store_unavailable",
                    "Locus application key storage is unavailable.",
                )
                return
        elif not isinstance(exc, ClientAPIKeyStoreCommitUncertain) and isinstance(
            exc, (ValueError, TypeError, json.JSONDecodeError)
        ):
            handler._send_client_error(400, "invalid_client_api_key_request", str(exc))
            return
        elif durability_status != "uncertain":
            handler._send_client_error(
                503,
                "client_api_key_store_unavailable",
                "Locus application key storage is unavailable.",
            )
            return
    # Plaintext is returned once only, after create or rotation succeeds; it
    # is never written to the persistent key metadata.
    from gateway.runtime.client_key_admin import build_client_config_guidance

    key_dict = key.public_dict()
    guidance = build_client_config_guidance(
        config,
        environments=tuple(key_dict.get("environments") or ()),
        providers=tuple(key_dict.get("providers") or ()),
        models=tuple(key_dict.get("models") or ()),
    )
    handler._send_control_json(
        200,
        {
            "success": True,
            "key": key_dict,
            "secret": secret,
            "durability_status": durability_status,
            "client_config_guidance": guidance,
        },
    )
