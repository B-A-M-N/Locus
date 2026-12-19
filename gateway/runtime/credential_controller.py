"""Authenticated HTTP controller for managed credential status and reconciliation.

Credential records and lifecycle transitions remain owned by the active
CredentialManager; this module handles the operator HTTP protocol.
"""

from __future__ import annotations

import json
import time
from typing import Any, Callable

from gateway.runtime import http as _runtime_http_mod


def handle_credentials(
    handler: Any,
    rotate: bool = False,
    create: bool = False,
    reconcile: bool = False,
    *,
    unique_pairs: Callable,
):
    """Expose safe credential metadata and reconcile revocation outcomes.

    Provider secrets are accepted only by the authenticated local Unix
    socket recipient. Creation and rotation are refused before body reads.
    """
    if not handler._authorize_control_endpoint():
        handler._send_client_error(
            401,
            "gateway_authentication_required",
            "A valid status credential is required.",
        )
        return
    if rotate or create:
        handler._send_client_error(
            410,
            "provider_credential_ipc_required",
            "Provider credentials must be handed off through the local credential socket.",
        )
        return
    application = getattr(getattr(handler, "server", None), "application", None)
    runtime = getattr(application, "runtime", None) or getattr(handler, "runtime", None)
    active_generation = getattr(runtime, "generation", None)
    if active_generation is None:
        active_generation = getattr(handler, "generation", None)
    manager = getattr(active_generation, "credential_manager", None)
    if manager is None and runtime is None:
        # Direct legacy fixtures have no runtime generation. Production
        # credential status reads the manager owned by the active one.
        manager = getattr(handler, "credential_manager", None)
    if manager is None:
        handler._send_control_json(
            503,
            {
                "available": False,
                "message": "Managed credential storage is not configured.",
                "remediation": (
                    "Set LOCUS_CREDENTIAL_MANAGER=1 in the gateway service "
                    "environment and restart the gateway to enable managed "
                    "provider credential storage."
                ),
            },
        )
        return
    if not reconcile:
        raw = manager.status()
        credentials = []
        active_config = getattr(active_generation, "config", None)
        if active_config is None and runtime is None:
            get_active_config = getattr(handler, "_active_config", None)
            active_config = (
                get_active_config()
                if callable(get_active_config)
                else getattr(handler, "config", None)
            )
        from gateway.credentials.rotation_policy import rotation_policy_for

        for row in raw.get("credentials", ()):
            safe_row = {
                key: row.get(key)
                for key in (
                    "credential_id",
                    "provider",
                    "account",
                    "version",
                    "status",
                    "fingerprint",
                    "expires_at",
                    "expired_now",
                    "inflight",
                )
            }
            try:
                policy = rotation_policy_for(
                    active_config,
                    str(row.get("provider", "")),
                    str(row.get("account", "")),
                )
                created_at = float(row.get("created_at", 0) or 0)
                expires_at = row.get("expires_at")
                if expires_at is None and policy.max_age_seconds is not None:
                    expires_at = created_at + policy.max_age_seconds
                due_at = (
                    float(expires_at) - policy.renew_before_expiry_seconds
                    if expires_at is not None
                    else None
                )
                safe_row["expires_at"] = expires_at
                safe_row["rotation_due_at"] = due_at
                safe_row["rotation_due"] = bool(
                    due_at is not None
                    and due_at <= time.time()
                    and not row.get("expired_now")
                )
            except (TypeError, ValueError):
                safe_row["rotation_due_at"] = None
                safe_row["rotation_due"] = False
            credentials.append(safe_row)
        configured_providers = {
            str(provider)
            for provider in (
                getattr(active_config, "environment_providers", {}) or {}
            ).values()
            if provider
        }
        primary_provider = str(getattr(active_config, "provider_id", "") or "")
        if primary_provider:
            configured_providers.add(primary_provider)
        providers = sorted(
            configured_providers
            | {row["provider"] for row in credentials if row.get("provider")}
        )
        capabilities = {}
        from gateway.credentials.capability_inventory import (
            project_credential_capabilities,
        )
        from gateway.providers.capabilities import native_batch_mode
        from gateway.providers.types import FEATURE_NATIVE_BATCH

        for provider in providers:
            credential_adapter = manager.provider_adapter(provider)
            inference_caps = None
            try:
                active_config = getattr(active_generation, "config", None)
                environments = {
                    str(env): str(prov)
                    for env, prov in (
                        getattr(active_config, "environment_providers", {}) or {}
                    ).items()
                }
                environment = next(
                    (env for env, prov in environments.items() if prov == provider), ""
                )
                if (
                    not environment
                    and str(getattr(active_config, "provider_id", "") or "") == provider
                ):
                    environment = provider
                from gateway.router.adapter_selection import select_adapter_for_target

                inference_adapter = select_adapter_for_target(
                    active_generation, provider, environment
                )
                inference_caps = (
                    inference_adapter.capabilities()
                    if inference_adapter is not None
                    else None
                )
                route_root = (getattr(active_generation, "environments", {}) or {}).get(
                    environment
                )
                target_capabilities = getattr(
                    inference_adapter, "capabilities_for_target", None
                )
                if route_root and callable(target_capabilities):
                    from gateway.providers.base import ProviderTarget

                    inference_caps = target_capabilities(
                        ProviderTarget(base_url=str(route_root))
                    )
            except Exception:
                inference_caps = None
            capabilities[provider] = {
                "can_validate": bool(credential_adapter.can_validate()),
                "can_create": bool(credential_adapter.can_create()),
                "can_revoke": bool(credential_adapter.can_revoke()),
                "validation_supported": bool(credential_adapter.supports_validate()),
                "revocation_supported": bool(credential_adapter.supports_revoke()),
                "protocols": (
                    list((inference_caps.extras or {}).get("protocols", ()))
                    if inference_caps is not None
                    else []
                ),
                "session_header": (
                    str((inference_caps.extras or {}).get("session_header", ""))
                    if inference_caps is not None
                    else ""
                ),
                "session_header_required": (
                    bool(
                        (inference_caps.extras or {}).get(
                            "session_header_required", False
                        )
                    )
                    if inference_caps is not None
                    else False
                ),
                "profile": (
                    str((inference_caps.extras or {}).get("profile", ""))
                    if inference_caps is not None
                    else ""
                ),
                "native_batch": bool(
                    inference_caps is not None
                    and inference_caps.has_feature(FEATURE_NATIVE_BATCH)
                ),
                "batch_mode": (
                    native_batch_mode(inference_caps)
                    if inference_caps is not None
                    else "gateway_managed"
                ),
            }
        handler._send_control_json(
            200,
            {
                "available": True,
                "credentials": credentials,
                "operations": raw.get("operations", ()),
                "provider_capabilities": capabilities,
                "credential_capability_inventory": (
                    project_credential_capabilities(
                        manager, raw, active_config,
                        environments=(getattr(active_generation,
                                              "environments", {}) or {}).keys(),
                    )
                ),
            },
        )
        return
    try:
        raw = _runtime_http_mod.read_control_body(handler)
        payload = json.loads(raw, object_pairs_hook=unique_pairs)
        if (
            not isinstance(payload, dict)
            or set(payload) != {"operation_id", "outcome"}
            or not isinstance(payload.get("operation_id"), str)
            or not isinstance(payload.get("outcome"), str)
        ):
            raise ValueError("operation_id and outcome are required")
        operation = manager.reconcile_provider_revocation(
            payload["operation_id"], payload["outcome"], actor="dashboard"
        )
    except _runtime_http_mod.ControlBodyError as exc:
        handler._send_client_error(exc.status, exc.code, str(exc))
        return
    except (ValueError, TypeError, json.JSONDecodeError):
        handler._send_client_error(
            400,
            "invalid_credential_reconciliation",
            "operation_id and a valid outcome are required.",
        )
        return
    except Exception:
        handler._send_client_error(
            400,
            "credential_reconciliation_failed",
            "Credential revocation reconciliation was rejected.",
        )
        return
    handler._send_control_json(
        200,
        {
            "success": True,
            "provider_revocation_status": operation["status"],
            "operation": operation,
        },
    )
